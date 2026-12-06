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

    # ------------------------------------------------------------ retargeting
    def _drive_to_inflight(self, donor="svc-a"):
        """Issue the next directive for donor and surrender one owned slot."""
        d = self.c.pull_directives(donor)
        rel = d["releases"][0]
        slot = self.c._db.execute(
            "SELECT slot_id FROM slots WHERE owner=?", (donor,)
        ).fetchall()[0]["slot_id"]
        self.c.release_slot(donor, rel["transfer_id"], slot)
        return rel["transfer_id"], slot

    def test_retarget_preserves_inflight_and_converges_to_new_target(self):
        self.c.submit_release("v-old", [
            [{"from": "svc-a", "to": "svc-b", "amount": 3}],
        ])
        self._settle("svc-a", "svc-b")  # one old transfer fully settled
        t2_id, slot2 = self._drive_to_inflight("svc-a")  # second is floating

        out = self.c.assign_initial_quota(
            {"svc-a": 3, "svc-b": 5, "svc-c": 4}, version="v-new")
        self.assertTrue(out["retargeted"])
        self.assertEqual(out["preserved"], 1)
        self.assertEqual(out["replanned"], 2)
        self.assertEqual(out["target"],
                         {"svc-a": 3, "svc-b": 5, "svc-c": 4})

        st = self.c.status()
        self.assertEqual(st["release_state"], ACTIVE)
        self.assertEqual(st["release"]["version"], "v-new")
        self.assertEqual(st["target"],
                         {"svc-a": 3, "svc-b": 5, "svc-c": 4})
        rows = {t["transfer_id"]: t for t in st["transfers"]}
        # the already-surrendered handover keeps its identity and slot
        self.assertEqual(rows[t2_id]["state"], IN_FLIGHT)
        self.assertEqual(rows[t2_id]["slot_id"], slot2)
        # old pending third unit was recomputed away
        self.assertEqual(len(st["transfers"]), 3)  # 1 carried + 2 new
        self.assertLessEqual(len(st["floating_slots"]), 1)

        # settled first by its original recipient
        self.c.claim_slot("svc-b", t2_id, slot2)
        # residual moves were recomputed from the projected allocation
        self._settle("svc-a", "svc-c")
        self._settle("svc-b", "svc-c")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 3, "svc-b": 5, "svc-c": 4})
        self.assertEqual(sum(owners.values()), 12)
        self.assertEqual(st["floating_slots"], [])

    def test_retarget_recomputes_unsurrendered_releasing(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        d = self.c.pull_directives("svc-a")  # directive issued, no surrender
        old_id = d["releases"][0]["transfer_id"]
        self.assertEqual(
            self.c.status()["transfers"][0]["state"], "releasing")

        out = self.c.retarget({"svc-a": 5, "svc-b": 3, "svc-c": 4},
                              version="v2")
        self.assertEqual(out["cancelled"], 1)
        self.assertEqual(out["preserved"], 0)
        self.assertEqual(out["replanned"], 2)
        ids = {t["transfer_id"] for t in self.c.status()["transfers"]}
        self.assertNotIn(old_id, ids)
        # a late ack for the cancelled directive is a clean 404, and the
        # coordinator-side ownership never changed for the unsurrendered slot
        with self.assertRaises(ApiError) as cm:
            self.c.release_slot("svc-a", old_id, "late-slot")
        self.assertEqual(cm.exception.status, 404)
        self.assertEqual(self.c.owner_counts(),
                         {"svc-a": 6, "svc-b": 4, "svc-c": 2})

        self._settle("svc-a", "svc-c")
        self._settle("svc-b", "svc-c")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 5, "svc-b": 3, "svc-c": 4})

    def test_retarget_requires_same_total(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        with self.assertRaises(ApiError):
            self.c.retarget({"svc-a": 5, "svc-b": 4, "svc-c": 2})  # total 11
        st = self.c.status()
        self.assertEqual(st["release_state"], ACTIVE)
        self.assertEqual(len(st["transfers"]), 2)
        # the rejected retarget must not have replaced the old target vector
        self.assertEqual(st["target"],
                         {"svc-a": 4, "svc-b": 6, "svc-c": 2})

    def test_retarget_while_paused_keeps_paused(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        self.c.pause()
        out = self.c.retarget({"svc-a": 5, "svc-b": 4, "svc-c": 3},
                              version="v-paused")
        self.assertEqual(out["state"], PAUSED)
        d = self.c.pull_directives("svc-a")
        self.assertEqual(d["releases"], [])  # no new issue while paused
        self.assertEqual(d["targets"]["svc-c"], 3)
        self.c.resume()
        self._settle("svc-a", "svc-c")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 5, "svc-b": 4, "svc-c": 3})

    def test_retarget_persists_across_coordinator_reopen(self):
        self.c.submit_release("v-old", [
            [{"from": "svc-a", "to": "svc-b", "amount": 3}],
        ])
        self._settle("svc-a", "svc-b")
        t2_id, slot2 = self._drive_to_inflight("svc-a")
        self.c.retarget({"svc-a": 3, "svc-b": 5, "svc-c": 4}, version="v-last")
        self.c.close()

        reopened = CoordinatorStore(self.db)
        self.assertEqual(reopened.release_state(), ACTIVE)
        st = reopened.status()
        self.assertEqual(st["target"],
                         {"svc-a": 3, "svc-b": 5, "svc-c": 4})
        self.assertEqual(st["release"]["version"], "v-last")
        live = [t for t in st["transfers"] if t["state"] == IN_FLIGHT]
        self.assertEqual(len(live), 1)
        self.assertEqual(live[0]["transfer_id"], t2_id)
        self.assertEqual(live[0]["slot_id"], slot2)

        reopened.claim_slot("svc-b", t2_id, slot2)
        self._settle_reopened(reopened, "svc-a", "svc-c")
        self._settle_reopened(reopened, "svc-b", "svc-c")
        st = reopened.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 3, "svc-b": 5, "svc-c": 4})
        reopened.close()

    @staticmethod
    def _settle_reopened(store: CoordinatorStore, donor: str, recipient: str):
        d = store.pull_directives(donor)
        rel = next(r for r in d["releases"])
        slot = store._db.execute(
            "SELECT slot_id FROM slots WHERE owner=?", (donor,)
        ).fetchall()[0]["slot_id"]
        store.release_slot(donor, rel["transfer_id"], slot)
        slot_id = store.status()["floating_slots"][0]
        store.claim_slot(recipient, rel["transfer_id"], slot_id)

    def test_new_release_after_completion_baselines_actual_allocation(self):
        self.c.submit_release("v1", [
            [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        ])
        self._settle("svc-a", "svc-b")
        self._settle("svc-a", "svc-b")
        self.assertEqual(self.c.status()["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"]
                  for s in self.c.status()["services"]}
        self.assertEqual(owners, {"svc-a": 4, "svc-b": 6, "svc-c": 2})

        # the next publication starts from the actual allocation, no reset
        out = self.c.submit_release("v2-from-actual", [
            [{"from": "svc-a", "to": "svc-c", "amount": 2}],
        ])
        self.assertEqual(out["target"], {"svc-a": 2, "svc-b": 6, "svc-c": 4})
        st = self.c.status()
        self.assertEqual(st["release_state"], ACTIVE)
        self.assertEqual(len(st["transfers"]), 2)  # finished epoch archived
        self.assertEqual(
            self.c._db.execute("SELECT COUNT(*) c FROM transfer_archive")
            .fetchone()["c"], 2)

        self._settle("svc-a", "svc-c")
        self._settle("svc-a", "svc-c")
        st = self.c.status()
        self.assertEqual(st["release_state"], COMPLETED)
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        self.assertEqual(owners, {"svc-a": 2, "svc-b": 6, "svc-c": 4})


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

    def test_target_cap_stops_intake_at_target(self):
        # setUp owns 3 slots and no target has been synced yet
        self.assertEqual(self.s.available_for_jobs(), 3)
        self.s.set_target_quota(3)
        self.assertEqual(self.s.available_for_jobs(), 3)
        for _ in range(3):
            self.s.accept_job(duration=10)
        self.assertEqual(self.s.status()["occupied"], 3)
        self.assertEqual(self.s.available_for_jobs(), 0)
        with self.assertRaises(ApiError):
            self.s.accept_job(duration=10)  # reached target: stop intake
        # clearing the target (coordinator reset) restores slot-only admission
        self.s.set_target_quota(None)
        jobs = [j["job_id"] for j in self.s.list_jobs() if j["state"] == "active"]
        self.s.complete_job(jobs[0])
        self.assertEqual(self.s.available_for_jobs(), 1)

    def test_upscale_uses_slots_only_after_they_arrive(self):
        self.s.set_target_quota(4)  # target above the 3 locally owned slots
        self.assertEqual(self.s.available_for_jobs(), 3)  # actual slots bind
        for _ in range(3):
            self.s.accept_job(duration=10)  # fill all currently owned
        self.assertEqual(self.s.available_for_jobs(), 0)
        # the fourth slot is still in transit: nothing new can be admitted
        with self.assertRaises(ApiError):
            self.s.accept_job(duration=10)
        self.s.upsert_directive("claim", "c-new", {"slot_id": "incoming-1"})
        self.s.accept_claimed_slot("c-new", "incoming-1")
        st = self.s.status()
        self.assertEqual(st["actual_quota"], 4)
        self.assertEqual(st["available_for_jobs"], 1)
        job = self.s.accept_job(duration=10)  # the arrived slot takes work
        self.assertEqual(job["slot_id"], "incoming-1")
        self.assertEqual(self.s.available_for_jobs(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
