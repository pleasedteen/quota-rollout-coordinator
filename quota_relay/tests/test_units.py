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

    # ------------------------------------------------ same-batch bypass
    def _bypass_plan(self):
        """Batch 0: a->b (will wait), c->d (disjoint), b->c (shares svc-b);
        batch 1: a->b. svc-d starts with 0 slots, it only receives."""
        self.c.register("svc-d", "http://x/svc-d")
        self.c.submit_release("vB", [
            [{"from": "svc-a", "to": "svc-b", "amount": 1},
             {"from": "svc-c", "to": "svc-d", "amount": 1},
             {"from": "svc-b", "to": "svc-c", "amount": 1}],
            [{"from": "svc-a", "to": "svc-b", "amount": 1}],
        ])

    def _states_by_seq(self):
        st = self.c.status()
        return [t["state"] for t in sorted(st["transfers"], key=lambda t: t["seq"])]

    def test_same_batch_bypass_and_shared_order(self):
        self._bypass_plan()
        # svc-a's surrender is issued but its slots stay busy: it never releases
        d = self.c.pull_directives("svc-a")
        self.assertEqual(len(d["releases"]), 1)
        # the disjoint c->d transfer overtakes the waiting a->b one
        tid_bypass = self._settle("svc-c", "svc-d")
        self.assertNotEqual(tid_bypass, d["releases"][0]["transfer_id"])
        self.assertEqual(self._states_by_seq(),
                         ["releasing", "done", "pending", "pending"])
        # b->c shares svc-b with the waiting transfer: plan order keeps it back
        self.assertEqual(self.c.pull_directives("svc-b")["releases"], [])
        # batch 1 stays closed while batch 0 is unfinished
        self.assertEqual(
            [r for r in self.c.pull_directives("svc-a")["releases"]
             if r["transfer_id"] != d["releases"][0]["transfer_id"]], [])
        # once the waiting donor frees a slot, the rest settles in order
        self._settle("svc-a", "svc-b")
        self._settle("svc-b", "svc-c")
        self._settle("svc-a", "svc-b")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 4, "svc-b": 5, "svc-c": 2, "svc-d": 1})
        self.assertEqual(sum(owners.values()), 12)

    def test_at_most_one_floating_slot_with_concurrent_releasing(self):
        self.c.register("svc-d", "http://x/svc-d")
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 1},
             {"from": "svc-c", "to": "svc-d", "amount": 1}],
        ])
        t_a = self.c.pull_directives("svc-a")["releases"][0]["transfer_id"]
        t_c = self.c.pull_directives("svc-c")["releases"][0]["transfer_id"]
        # both directives are now live; the first surrender floats the slot
        slot_c = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner='svc-c'").fetchall()[0]["slot_id"]
        self.c.release_slot("svc-c", t_c, slot_c)
        self.assertEqual(len(self.c.status()["floating_slots"]), 1)
        # a second surrender while one slot is floating is refused and retried
        slot_a = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner='svc-a'").fetchall()[0]["slot_id"]
        with self.assertRaises(ApiError):
            self.c.release_slot("svc-a", t_a, slot_a)
        self.assertEqual(len(self.c.status()["floating_slots"]), 1)
        # after the floating slot is claimed, the waiting surrender goes through
        self.c.claim_slot("svc-d", t_c, slot_c)
        self.c.release_slot("svc-a", t_a, slot_a)
        self.c.claim_slot("svc-b", t_a, slot_a)
        self.assertEqual(self.c.status()["release_state"], COMPLETED)

    def test_bypass_state_survives_reopen_and_settled_not_reissued(self):
        self._bypass_plan()
        self.c.pull_directives("svc-a")          # a->b waits on busy donor
        self._settle("svc-c", "svc-d")           # disjoint transfer bypasses
        self.c.close()
        reopened = CoordinatorStore(self.db)
        self.assertEqual([t["state"] for t in sorted(
            reopened.status()["transfers"], key=lambda t: t["seq"])],
            ["releasing", "done", "pending", "pending"])
        # the settled bypass transfer is never handed out again
        self.assertEqual(reopened.pull_directives("svc-c")["releases"], [])
        self.assertEqual(reopened.pull_directives("svc-d")["claims"], [])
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

    def test_surrendered_slot_not_resurrected_by_reconcile(self):
        self.s.upsert_directive("release", "t1", {"recipient": "svc-b", "amount": 1})
        slot = self.s.surrender_one("t1")
        self.assertIsNotNone(slot)
        self.assertEqual(self.s.status()["actual_quota"], 2)
        # the coordinator has not acked yet, so its authoritative set still
        # contains the surrendered slot; the locked slot must stay out of the
        # local idle pool instead of being resurrected for new jobs
        authoritative = {"s0", "s1", "s2"}
        self.s.reconcile_owned_slots(authoritative, locked={slot})
        self.assertEqual(self.s.status()["actual_quota"], 2)
        self.assertEqual(self.s.available_for_jobs(), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
