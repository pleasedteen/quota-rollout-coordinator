"""Unit tests for the coordinator state machine and service local logic."""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quota_relay.coordinator_store import (  # noqa: E402
    CoordinatorStore, ACTIVE, PAUSED, COMPLETED, ROLLED_BACK,
    IN_FLIGHT,
)
from quota_relay.service_store import ServiceStore  # noqa: E402
from quota_relay.httputil import ApiError  # noqa: E402


class CoordinatorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "coord.db")
        self.c = CoordinatorStore(self.db)
        for name in ("svc-a", "svc-b", "svc-c"):
            self.c.register(name, f"http://x/{name}")
        self.c.assign_initial_quota({"svc-a": 6, "svc-b": 4, "svc-c": 2})

    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()

    def _settle(self, donor, recipient):
        """Drive one handover through: directive -> release -> claim."""
        d = self.c.pull_directives(donor)
        rel = next(r for r in d["releases"])
        # the donor must actually own the slot it surrenders
        owned = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner=?", (donor,)
        ).fetchall()
        slot = owned[0]["slot_id"]
        out = self.c.release_slot(donor, rel["transfer_id"], slot)
        self.assertEqual(out["state"], IN_FLIGHT)
        st = self.c.status()
        self.assertLessEqual(len(st["floating_slots"]), 1)
        slot_id = st["floating_slots"][0]
        d2 = self.c.pull_directives(recipient)
        self.assertTrue(any(c["slot_id"] == slot_id for c in d2["claims"]))
        self.c.claim_slot(recipient, rel["transfer_id"], slot_id)
        return rel["transfer_id"]

    def test_total_quota_fixed(self):
        with self.assertRaises(ApiError):
            self.c.assign_initial_quota({"svc-a": 5, "svc-b": 4, "svc-c": 2})
        self.assertEqual(self.c.total_quota(), 12)

    def test_plan_validation(self):
        with self.assertRaises(ApiError):
            self.c.submit_release("bad", [[{"from": "svc-c", "to": "svc-a",
                                            "amount": 99}]])
        with self.assertRaises(ApiError):
            self.c.submit_release("bad", [[{"from": "svc-a", "to": "svc-a",
                                            "amount": 1}]])

    def test_batches_run_in_order_and_complete(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
            [{"from": "svc-a", "to": "svc-c", "amount": 1},
             {"from": "svc-b", "to": "svc-c", "amount": 1}],
            [{"from": "svc-b", "to": "svc-a", "amount": 1}],
        ])
        self._settle("svc-a", "svc-b")
        self._settle("svc-a", "svc-b")
        st = self.c.status()
        self.assertEqual(st["batches"][0]["done"], 2)
        self._settle("svc-a", "svc-c")
        self._settle("svc-b", "svc-c")
        self._settle("svc-b", "svc-a")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 4, "svc-b": 4, "svc-c": 4})
        self.assertEqual(sum(owners.values()), 12)

    def test_pause_blocks_new_releases_but_settles_released_slot(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
            [{"from": "svc-b", "to": "svc-c", "amount": 1}],
        ])
        self._settle("svc-a", "svc-b")
        d = self.c.pull_directives("svc-a")  # second directive issued
        self.assertEqual(len(d["releases"]), 1)
        self.c.pause()
        self.assertEqual(self.c.release_state(), PAUSED)
        # donor still surrenders the already-issued slot
        rel = d["releases"][0]
        slot = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner='svc-a'").fetchall()[0]["slot_id"]
        self.c.release_slot("svc-a", rel["transfer_id"], slot)
        st = self.c.status()
        self.assertEqual(len(st["floating_slots"]), 1)
        # recipient still claims it: the released slot gets settled
        slot_id = st["floating_slots"][0]
        self.c.claim_slot("svc-b", rel["transfer_id"], slot_id)
        # but no new directive is issued while paused
        d = self.c.pull_directives("svc-b")
        self.assertEqual(d["releases"], [])
        self.c.resume()
        self.assertEqual(self.c.release_state(), ACTIVE)
        self._settle("svc-b", "svc-c")
        self.assertEqual(self.c.status()["release_state"], COMPLETED)

    def test_rollback_restores_baseline(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
            [{"from": "svc-b", "to": "svc-c", "amount": 1}],
        ])
        self._settle("svc-a", "svc-b")
        self._settle("svc-a", "svc-b")
        self.c.pause()  # pause before rollback is the safe path
        out = self.c.rollback()
        self.assertEqual(out["state"], ACTIVE)
        self.assertEqual(out["new_transfers"], 2)
        for _ in range(2):
            self._settle("svc-b", "svc-a")
        st = self.c.status()
        self.assertEqual(st["release_state"], ROLLED_BACK)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 6, "svc-b": 4, "svc-c": 2})

    def test_at_most_one_in_flight(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        d = self.c.pull_directives("svc-a")
        first_id = d["releases"][0]["transfer_id"]
        slot = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner='svc-a'").fetchall()[0]["slot_id"]
        self.c.release_slot("svc-a", first_id, slot)
        st = self.c.status()
        # exactly one ownerless slot, and the second unit stays pending
        self.assertEqual(len(st["floating_slots"]), 1)
        states = {t["transfer_id"]: t["state"] for t in st["transfers"]}
        self.assertEqual(states[first_id], IN_FLIGHT)
        other = [tid for tid in states if tid != first_id]
        self.assertEqual(len(other), 1)
        self.assertEqual(states[other[0]], "pending")
        # after the in-flight one settles, the second unit becomes releasable
        self.c.claim_slot("svc-b", first_id, st["floating_slots"][0])
        d2 = self.c.pull_directives("svc-a")
        self.assertEqual(len(d2["releases"]), 1)
        self.assertEqual(d2["releases"][0]["transfer_id"], other[0])

    def test_persistence_across_reopen(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        self._settle("svc-a", "svc-b")
        self.c.pause()  # one transfer remains pending
        self.c.close()
        reopened = CoordinatorStore(self.db)
        self.assertEqual(reopened.release_state(), PAUSED)
        st = reopened.status()
        self.assertEqual(st["batches"][0]["done"], 1)
        self.assertEqual(st["batches"][0]["total"], 2)
        reopened.close()


class ServiceStoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "svc.db")
        self.s = ServiceStore(self.db, "svc-a", "http://coord")
        for i in range(3):
            self.s.apply_owned_slot(f"s{i}")

    def tearDown(self):
        self.s.close()
        self.tmp.cleanup()

    def test_jobs_occupy_slots_until_complete(self):
        j = self.s.accept_job(duration=10)
        st = self.s.status()
        self.assertEqual(st["occupied"], 1)
        self.assertEqual(st["available_for_jobs"], 2)
        self.s.upsert_directive("release", "t1", {"recipient": "svc-b", "amount": 1})
        slot = self.s.surrender_one("t1")
        self.assertIsNotNone(slot)
        self.assertEqual(self.s.status()["actual_quota"], 2)
        self.s.complete_job(j["job_id"])
        self.assertEqual(self.s.status()["occupied"], 0)

    def test_pending_release_reserves_idle_slots(self):
        self.s.accept_job(duration=10)
        self.s.accept_job(duration=10)
        self.s.accept_job(duration=10)  # all 3 busy
        self.s.upsert_directive("release", "t1", {"recipient": "svc-b", "amount": 1})
        self.assertIsNone(self.s.surrender_one("t1"))  # donor only gives free slots
        with self.assertRaises(ApiError):
            self.s.accept_job()
        jobs = [j["job_id"] for j in self.s.list_jobs() if j["state"] == "active"]
        self.s.complete_job(jobs[0])  # freed slot goes to the handover first
        slot = self.s.surrender_one("t1")
        self.assertIsNotNone(slot)

    def test_offline_work_intake_and_reopen(self):
        j1 = self.s.accept_job(duration=10)
        self.s.close()
        s2 = ServiceStore(self.db, "svc-a", "http://coord")
        st = s2.status()
        self.assertEqual(st["actual_quota"], 3)
        self.assertEqual(st["occupied"], 1)
        s2.complete_job(j1["job_id"])
        self.assertEqual(s2.status()["occupied"], 0)
        s2.close()

    def test_claimed_slot_arrives_idle_and_takes_work(self):
        self.s.upsert_directive("claim", "c1", {"slot_id": "floating-1"})
        self.s.accept_claimed_slot("c1", "floating-1")
        self.assertEqual(self.s.status()["actual_quota"], 4)
        job = self.s.accept_job(duration=10)
        self.assertTrue(job["slot_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)


class RecoverySemanticsTest(unittest.TestCase):
    """The three break classes, at store level, without any sockets."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cdb = os.path.join(self.tmp.name, "coord.db")
        self.c = CoordinatorStore(self.cdb)
        for name in ("svc-a", "svc-b", "svc-c"):
            self.c.register(name, f"http://x/{name}")
        self.c.assign_initial_quota({"svc-a": 6, "svc-b": 4, "svc-c": 2})
        self.a = ServiceStore(os.path.join(self.tmp.name, "a.db"), "svc-a", "http://c")
        self.b = ServiceStore(os.path.join(self.tmp.name, "b.db"), "svc-b", "http://c")
        # initial local slot sets
        data_a = self.c.pull_directives("svc-a")
        data_b = self.c.pull_directives("svc-b")
        self.a.reconcile(set(data_a["granted_slots"]), set())
        self.b.reconcile(set(data_b["granted_slots"]), set())

    def tearDown(self):
        self.a.close()
        self.b.close()
        self.c.close()
        self.tmp.cleanup()

    def _issue(self, batches=None):
        self.c.submit_release("v1", batches or [
            [{"from": "svc-a", "to": "svc-b", "amount": 1}]])
        tid = self.c.status()["transfers"][0]["transfer_id"]
        self.c.pull_directives("svc-a")          # PENDING -> RELEASING
        self.a.upsert_directive("release", tid, {"recipient": "svc-b", "amount": 1})
        return tid

    def test_stale_ownership_never_restores_a_surrendered_slot(self):
        tid = self._issue()
        slot = self.a.surrender_one(tid)
        # the coordinator has NOT booked it; its own view still assigns the slot
        # to svc-a. reconcile must not add it back.
        data = self.c.pull_directives("svc-a")
        self.assertIn(slot, data["granted_slots"])
        self.a.reconcile(set(data["granted_slots"]), self.a.protected_slot_ids())
        self.assertNotIn(slot, [s["slot_id"] for s in self.a.status()["slots"]])
        self.assertEqual(self.a.status()["actual_quota"], 5)

    def test_retry_sends_the_same_slot_once(self):
        tid = self._issue()
        slot = self.a.surrender_one(tid)
        self.assertEqual(self.a.surrender_one(tid), slot)   # idempotent retry
        self.assertEqual(self.a.status()["actual_quota"], 5)
        self.c.release_slot("svc-a", tid, slot)
        self.assertEqual(len(self.c.status()["floating_slots"]), 1)

    def test_surrendered_slot_cannot_take_new_work(self):
        tid = self._issue()
        self.a.surrender_one(tid)
        self.assertEqual(self.a.available_for_jobs(), 5)
        for _ in range(5):
            self.a.accept_job(duration=10)
        with self.assertRaises(ApiError):
            self.a.accept_job(duration=10)

    def test_lost_claim_ack_is_retried_not_dropped(self):
        tid = self._issue()
        slot = self.a.surrender_one(tid)
        self.c.release_slot("svc-a", tid, slot)
        self.b.upsert_directive("claim", tid, {"slot_id": slot})
        # local application happened; the coordinator books it; ack never arrives
        self.b.accept_claimed_slot(tid, slot)
        self.c.claim_slot("svc-b", tid, slot)
        self.assertEqual(self.b.status()["actual_quota"], 5)
        self.assertTrue(self.b.pending_directives("claim"))   # still open
        # reconnect: settled list retires it, no duplicate slot was added
        data = self.c.pull_directives("svc-b")
        self.b.reconcile(set(data["granted_slots"]), self.b.protected_slot_ids())
        for t in data["settled"]:
            self.b.mark_directive(t, "done")
        self.b.ack_claim(tid, slot)
        self.assertFalse(self.b.pending_directives("claim"))
        self.assertEqual(self.b.status()["actual_quota"], 5)
        self.assertEqual([s["slot_id"] for s in self.b.status()["slots"]].count(slot), 1)

    def test_done_directive_is_terminal(self):
        tid = self._issue()
        slot = self.a.surrender_one(tid)
        self.a.mark_directive(tid, "done", slot)
        # a later reopen attempt (rerun of the same directive) must not undo it
        self.a.upsert_directive("release", tid, {"recipient": "svc-b", "amount": 1})
        self.a.mark_directive(tid, "surrendered", slot)
        row = self.a._db.execute(
            "SELECT state FROM directives WHERE transfer_id=?", (tid,)).fetchone()
        self.assertEqual(row["state"], "done")

    def test_midwrite_surrender_rolls_back_exactly(self):
        from quota_relay import faults
        tid = self._issue()
        seen = {}

        def hook(point):
            if point == "svc.surrender.after_slot_removed":
                seen["slot"] = self.a.status()["actual_quota"]
                raise RuntimeError("crash")

        faults.install(hook)
        try:
            with self.assertRaises(RuntimeError):
                self.a.surrender_one(tid)
        finally:
            faults.clear()
        # the delete did not commit: quota intact and directive still pending
        self.assertEqual(self.a.status()["actual_quota"], 6)
        row = self.a._db.execute(
            "SELECT state FROM directives WHERE transfer_id=?", (tid,)).fetchone()
        self.assertEqual(row["state"], "pending")

    def test_midwrite_coordinator_claim_rolls_back_exactly(self):
        from quota_relay import faults
        tid = self._issue()
        slot = self.a.surrender_one(tid)
        self.c.release_slot("svc-a", tid, slot)

        def hook(point):
            if point == "coord.claim.after_slot_inserted":
                raise RuntimeError("crash")

        faults.install(hook)
        try:
            with self.assertRaises(RuntimeError):
                self.c.claim_slot("svc-b", tid, slot)
        finally:
            faults.clear()
        st = self.c.status()
        # exactly one floating slot, transfer still in flight, no double booking
        self.assertEqual(st["floating_slots"], [slot])
        self.assertEqual(st["in_flight"][0]["state"], IN_FLIGHT)
        self.c.claim_slot("svc-b", tid, slot)     # retry settles cleanly
        self.assertEqual(self.c.status()["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in self.c.status()["services"]}
        self.assertEqual(owners, {"svc-a": 5, "svc-b": 5, "svc-c": 2})
