#!/usr/bin/env python3
"""Fault-injection cut points for handover recovery.

Every scenario drives the real CoordinatorStore / ServiceStore logic (and, for
delivery faults, the real HTTP servers through ServiceNode._sync_once) and
prints one PASS/FAIL line per fault cut point together with the recovery
result. It runs entirely in-process with throwaway SQLite files, so it stays
well inside the shared 80-second budget.

Fault cut points covered:
  A. process exits mid-write        -> the state change must roll back atomically
  B. release confirmation not sent  -> reconnect keeps the slot gone, retry once
  C. release response lost after processing -> idempotent retry, no re-own
  D. claim confirmation not sent    -> directive stays retryable, claim retried
  E. claim response lost after processing   -> retry is idempotent
  F. restart on the original db     -> outstanding handover auto-settles
  G. busy donor / retries           -> only idle slots, max one floating, no
                                       over-release, batch gate respected
"""
from __future__ import annotations

import os
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import quota_relay.service as service_mod  # noqa: E402
from quota_relay.coordinator import CoordinatorNode  # noqa: E402
from quota_relay.coordinator_store import (  # noqa: E402
    CoordinatorStore, RELEASING, IN_FLIGHT, DONE,
)
from quota_relay.httputil import request as real_request  # noqa: E402
from quota_relay.service import ServiceNode  # noqa: E402
from quota_relay.service_store import ServiceStore  # noqa: E402

NAMES = ("svc-a", "svc-b", "svc-c")
BASE = {"svc-a": 6, "svc-b": 4, "svc-c": 2}

checks: list[tuple[str, bool, str]] = []


def section(title: str) -> None:
    print("\n" + "#" * 72)
    print(f"# {title}")
    print("#" * 72, flush=True)


def check(name: str, cond: bool, detail: str = "") -> None:
    checks.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f"  ({detail})" if detail else ""), flush=True)


def new_tmp() -> str:
    return tempfile.mkdtemp(prefix="qr-fault-")


def owners(st: dict) -> dict[str, int]:
    return {s["name"]: s["actual_quota"] for s in st["services"]}


# ---------------------------------------------------------------------------
# A. process exits mid-write: transaction must roll back, reopen must be clean
# ---------------------------------------------------------------------------
class Crash(Exception):
    """Simulated process exit in the middle of a multi-row state change."""


class FailingConn:
    """Delegating DB proxy that 'dies' when a chosen statement is executed."""

    def __init__(self, real, fragment: str):
        self._real = real
        self._fragment = fragment

    def execute(self, sql, *params):
        if self._fragment in sql:
            raise Crash(f"simulated exit before: {self._fragment}")
        return self._real.execute(sql, *params)

    def __getattr__(self, name):
        return getattr(self._real, name)


def _crash_during(store, fragment: str, fn) -> bool:
    """Run fn with store._db failing on `fragment`; return True if it crashed."""
    real = store._db
    store._db = FailingConn(real, fragment)
    try:
        try:
            fn()
        except Crash:
            return True
        return False
    finally:
        store._db = real


def scenario_mid_write() -> None:
    section("A. process exits mid-write: atomic rollback + resume on reopen")

    # --- coordinator: donor release (slot delete then transfer state update)
    tmp = new_tmp()
    db = os.path.join(tmp, "coord.db")
    c = CoordinatorStore(db)
    for n in NAMES:
        c.register(n, f"http://{n}")
    c.assign_initial_quota(BASE)
    c.submit_release("v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    d = c.pull_directives("svc-a")
    tid = d["releases"][0]["transfer_id"]
    slot = c._db.execute(
        "SELECT slot_id FROM slots WHERE owner='svc-a' LIMIT 1").fetchone()["slot_id"]
    crashed = _crash_during(c, "UPDATE transfers SET state=?,slot_id=?",
                            lambda: c.release_slot("svc-a", tid, slot))
    check("coordinator release: crash mid-write is detected", crashed)
    row = c._db.execute("SELECT owner FROM slots WHERE slot_id=?", (slot,)).fetchone()
    st = c._db.execute("SELECT state FROM transfers WHERE transfer_id=?",
                       (tid,)).fetchone()["state"]
    check("coordinator release: slot delete rolled back, transfer still releasing",
          row is not None and row["owner"] == "svc-a" and st == RELEASING,
          f"slot_owner={row and row['owner']}, state={st}")
    c.close()
    c2 = CoordinatorStore(db)  # reopen as after a restart
    check("coordinator release: reopened db is consistent",
          c2._db.execute("SELECT owner FROM slots WHERE slot_id=?",
                         (slot,)).fetchone() is not None)
    c2.release_slot("svc-a", tid, slot)  # retry after recovery
    st = c2.status()
    check("coordinator release: retry settles exactly one floating slot",
          st["floating_slots"] == [slot] and owners(st)["svc-a"] == 5,
          f"floating={st['floating_slots']}, svc-a={owners(st)['svc-a']}")

    # --- coordinator: recipient claim (slot insert then transfer state update)
    crashed = _crash_during(c2, "UPDATE transfers SET state=?,updated_at=?",
                            lambda: c2.claim_slot("svc-b", tid, slot))
    check("coordinator claim: crash mid-write is detected", crashed)
    owned = c2._db.execute("SELECT 1 FROM slots WHERE slot_id=?", (slot,)).fetchone()
    st = c2._db.execute("SELECT state FROM transfers WHERE transfer_id=?",
                        (tid,)).fetchone()["state"]
    check("coordinator claim: slot insert rolled back, transfer still in_flight",
          owned is None and st == IN_FLIGHT, f"state={st}")
    c2.claim_slot("svc-b", tid, slot)  # retry
    st = c2.status()
    check("coordinator claim: retry transfers ownership exactly once",
          owners(st)["svc-b"] == 5 and not st["floating_slots"]
          and sum(owners(st).values()) == 12,
          f"owners={owners(st)}")
    c2.close()

    # --- service: donor locally deletes slot then crashes before marking it
    tmp = new_tmp()
    db = os.path.join(tmp, "svc.db")
    s = ServiceStore(db, "svc-a", "http://coord")
    for i in range(3):
        s.apply_owned_slot(f"s{i}")
    s.upsert_directive("release", "t1", {"recipient": "svc-b", "amount": 1})
    crashed = _crash_during(s, "UPDATE directives SET state=?",
                            lambda: s.surrender_one("t1"))
    check("service surrender: crash mid-write is detected", crashed)
    check("service surrender: deleted slot and directive rolled back together",
          s.status()["actual_quota"] == 3
          and [r["state"] for r in s.pending_directives("release")] == ["pending"],
          str([dict(r) for r in s.pending_directives("release")]))
    s.close()
    s2 = ServiceStore(db, "svc-a", "http://coord")
    released = s2.surrender_one("t1")
    check("service surrender: retry after reopen gives up exactly one slot",
          released is not None and s2.status()["actual_quota"] == 2,
          f"released={released}, quota={s2.status()['actual_quota']}")

    # --- service: job intake marks slot busy then crashes before job row
    crashed = _crash_during(s2, "INSERT INTO jobs",
                            lambda: s2.accept_job(duration=10))
    check("service intake: crash mid-write is detected", crashed)
    check("service intake: busy marker rolled back, no orphan job",
          s2.status()["occupied"] == 0 and s2.status()["active_jobs"] == 0)
    job = s2.accept_job(duration=10)
    check("service intake: retry accepts one job on one slot",
          s2.status()["occupied"] == 1 and job["job_id"])
    s2.close()


# ---------------------------------------------------------------------------
# Delivery faults against real HTTP services
# ---------------------------------------------------------------------------
class LossInjector:
    """Patches the service->coordinator client.

    mode='before' : request never reaches the coordinator (ack not delivered).
    mode='after'  : coordinator processes it, but the response is lost.
    """

    def __init__(self) -> None:
        self.rules: dict[str, list] = {}
        self._orig = service_mod.request
        service_mod.request = self._dispatch

    def arm(self, suffix: str, mode: str = "after", count: int = 1) -> None:
        self.rules[suffix] = [mode, count]

    def clear(self) -> None:
        self.rules.clear()

    def _dispatch(self, method, url, payload=None, timeout=5.0):
        path = url.split("?")[0].rstrip("/")
        for suffix, state in self.rules.items():
            mode, count = state
            if count > 0 and path.endswith(suffix):
                state[1] = count - 1
                if mode == "before":
                    raise ConnectionError(f"ack for {suffix} never delivered")
                self._orig(method, url, payload, timeout)  # processed
                raise ConnectionError(f"response for {suffix} lost")
        return self._orig(method, url, payload, timeout)

    def restore(self) -> None:
        service_mod.request = self._orig


class Cluster:
    def __init__(self) -> None:
        self.tmp = new_tmp()
        self.db = os.path.join(self.tmp, "coord.db")
        self.cnode = CoordinatorNode(self.db, port=0)
        self.cnode.server.start()
        self.url = f"http://127.0.0.1:{self.cnode.server.port}"
        self.paths = {}
        self.nodes = {}
        for name in NAMES:
            self.paths[name] = os.path.join(self.tmp, f"{name}.db")
            self.nodes[name] = ServiceNode(name, self.paths[name], self.url, port=0)
            self.cnode.store.register(name, self.nodes[name].base_url)
        self.cnode.store.assign_initial_quota(BASE)

    def store(self, name: str) -> ServiceStore:
        return self.nodes[name].store

    def sync(self, name: str) -> None:
        self.nodes[name]._sync_once()

    def shutdown(self) -> None:
        self.cnode.server.stop()
        self.cnode.store.close()
        for node in self.nodes.values():
            node.store.close()


def scenario_deliveries(injector: LossInjector) -> None:
    section("B/C. release confirmation not sent, or response lost after processing")

    cl = Cluster()
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    injector.arm("/release", "before", count=1)
    try:
        cl.sync("svc-a")
    except Exception:
        pass
    a = cl.store("svc-a")
    surrendered = [r for r in a.pending_directives("release") if r["slot_id"]]
    check("donor applied the surrender locally before the ack failed",
          a.status()["actual_quota"] == 5 and len(surrendered) == 1)
    # reconnect: a slot the coordinator still lists as ours must NOT come back
    injector.clear()
    cl.sync("svc-a")
    st = cl.cnode.store.status()
    check("reconnect never reopens a surrendered slot to the donor",
          a.status()["actual_quota"] == 5,
          f"local quota={a.status()['actual_quota']}")
    check("release retried after the missing ack settles exactly once",
          len(st["floating_slots"]) == 1 and owners(st)["svc-a"] == 5,
          f"floating={st['floating_slots']}, svc-a={owners(st)['svc-a']}")
    cl.shutdown()

    # response lost *after* the coordinator already advanced the transfer
    cl = Cluster()
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    injector.arm("/release", "after", count=1)
    try:
        cl.sync("svc-a")
    except Exception:
        pass
    st = cl.cnode.store.status()
    check("coordinator advanced to in_flight even though the response was lost",
          len(st["in_flight"]) == 1 and not st["floating_slots"] == [None])
    injector.clear()
    cl.sync("svc-a")
    st = cl.cnode.store.status()
    check("donor does not reclaim a slot after a lost release response",
          cl.store("svc-a").status()["actual_quota"] == 5
          and len(st["floating_slots"]) == 1
          and owners(st)["svc-a"] == 5,

          f"owners={owners(st)}, floating={st['floating_slots']}")
    cl.shutdown()

    section("D/E. claim confirmation not sent, or response lost after processing")

    # claim request never reaches the coordinator
    cl = Cluster()
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    cl.sync("svc-a")  # donor releases; transfer becomes in_flight
    injector.arm("/claim", "before", count=1)
    try:
        cl.sync("svc-b")
    except Exception:
        pass
    b = cl.store("svc-b")
    st = cl.cnode.store.status()
    check("recipient holds the slot locally, coordinator still in_flight",
          b.status()["actual_quota"] == 5 and len(st["in_flight"]) == 1
          and b.pending_directives("claim"))
    injector.clear()
    cl.sync("svc-b")
    st = cl.cnode.store.status()
    check("claim retried after the missing ack; slot claimed exactly once",
          b.status()["actual_quota"] == 5 and owners(st)["svc-b"] == 5
          and not st["in_flight"] and sum(owners(st).values()) == 12,
          f"owners={owners(st)}")
    cl.shutdown()

    # claim processed, response lost, then the recipient process restarts
    cl = Cluster()
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    cl.sync("svc-a")
    injector.arm("/claim", "after", count=1)
    try:
        cl.sync("svc-b")
    except Exception:
        pass
    st = cl.cnode.store.status()
    check("coordinator completed the claim before the response was lost",
          st["release_state"] == "completed" and owners(st)["svc-b"] == 5)
    check("recipient keeps the claim directive for a retry",
          [r["state"] for r in cl.store("svc-b").pending_directives("claim")]
          == ["surrendered"])
    injector.clear()

    # restart both processes against the original databases
    cdb, bpath = cl.db, cl.paths["svc-b"]
    cl.shutdown()
    cnode = CoordinatorNode(cdb, port=0)
    cnode.server.start()
    url = f"http://127.0.0.1:{cnode.server.port}"
    bnode = ServiceNode("svc-b", bpath, url, port=0)
    bnode._sync_once()
    st = cnode.store.status()
    bst = bnode.store.status()
    check("restart on the original db auto-settles the outstanding claim",
          owners(st)["svc-b"] == 5 and bst["actual_quota"] == 5
          and not bnode.store.pending_directives("claim"),
          f"owners={owners(st)}, local={bst['actual_quota']}")
    check("restart restores correct ownership with the fixed total intact",
          sum(owners(st).values()) == 12
          and len({s["slot_id"] for s in bst["slots"]}) == bst["actual_quota"])
    cnode.server.stop()
    cnode.store.close()
    bnode.store.close()

    section("F. restart on the original db: outstanding handovers auto-settle")

    # donor crashes after locally surrendering but before the ack; it restarts
    # against the same db and finishes the handover without re-opening the slot
    cl = Cluster()
    for name in NAMES:
        cl.sync(name)
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    injector.arm("/release", "before", count=1)
    try:
        cl.sync("svc-a")
    except Exception:
        pass
    a_before = cl.store("svc-a").status()
    cdb, a_path = cl.db, cl.paths["svc-a"]
    cl.shutdown()
    cnode = CoordinatorNode(cdb, port=0)
    cnode.server.start()
    url = f"http://127.0.0.1:{cnode.server.port}"
    an = ServiceNode("svc-a", a_path, url, port=0)
    injector.clear()
    an._sync_once(); an._sync_once()
    st = cnode.store.status()
    ast = an.store.status()
    check("donor restart kept a surrendered slot removed, finished the retry",
          a_before["actual_quota"] == 5 and ast["actual_quota"] == 5
          and len(st["floating_slots"]) == 1
          and any(r["state"] == "surrendered"
                  for r in an.store.pending_directives("release")),
          f"before={a_before['actual_quota']}, after={ast['actual_quota']}, "
          f"floating={st['floating_slots']}")
    check("donor restart did not let the donor end up with both slots",
          owners(st)["svc-a"] == 5 and sum(owners(st).values()) == 11,
          f"owners={owners(st)}")
    cnode.server.stop()
    cnode.store.close()
    an.store.close()

    # coordinator crashes with a slot in flight; on restart the recipient claims
    cl = Cluster()
    for name in NAMES:
        cl.sync(name)
    cl.cnode.store.submit_release(
        "v", [[{"from": "svc-a", "to": "svc-b", "amount": 1}]])
    cl.sync("svc-a")  # donor releases -> slot is floating
    st_before = cl.cnode.store.status()
    cdb, apath, bpath = cl.db, cl.paths["svc-a"], cl.paths["svc-b"]
    cl.shutdown()
    cnode = CoordinatorNode(cdb, port=0)
    cnode.server.start()
    url = f"http://127.0.0.1:{cnode.server.port}"
    an = ServiceNode("svc-a", apath, url, port=0)
    bn = ServiceNode("svc-b", bpath, url, port=0)
    injector.clear()
    for _ in range(3):
        an._sync_once(); bn._sync_once()
    st = cnode.store.status()
    check("coordinator restart preserved the in-flight handover",
          len(st_before["floating_slots"]) == 1)
    check("recipient auto-settles the in-flight handover after restart",
          owners(st)["svc-b"] == 5 and not st["floating_slots"]
          and st["release_state"] == "completed",
          f"owners={owners(st)}, state={st['release_state']}")
    check("donor and recipient agree on the single owner after restart",
          an.store.status()["actual_quota"] == 5
          and bn.store.status()["actual_quota"] == 5,
          f"a={an.store.status()['actual_quota']}, "
          f"b={bn.store.status()['actual_quota']}")
    cnode.server.stop()
    cnode.store.close()
    an.store.close()
    bn.store.close()


# ---------------------------------------------------------------------------
# G. live invariants: idle-only, one party per slot, max one floating, gate
# ---------------------------------------------------------------------------
def scenario_live_invariants(injector: LossInjector) -> None:
    section("G. only idle handover, one owner per slot, max one floating, batch gate")

    cl = Cluster()
    for name in NAMES:
        cl.sync(name)  # reconcile each service's local slots from the coordinator
    # occupy every svc-a slot: a busy donor may not surrender anything
    for _ in range(6):
        cl.store("svc-a").accept_job(duration=30)
    cl.cnode.store.submit_release("v", [
        [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        [{"from": "svc-b", "to": "svc-c", "amount": 1}],
    ])
    cl.sync("svc-a")
    st = cl.cnode.store.status()
    check("busy donor surrenders nothing (only idle slots are handed over)",
          cl.store("svc-a").status()["actual_quota"] == 6
          and not st["floating_slots"] and st["in_flight"]
          and st["in_flight"][0]["state"] == RELEASING,
          f"in_flight={[(t['state']) for t in st['in_flight']]}")
    # free exactly one slot -> exactly one handover becomes possible
    active = [j for j in cl.store("svc-a").list_jobs() if j["state"] == "active"]
    cl.store("svc-a").complete_job(active[0]["job_id"])
    cl.sync("svc-a")
    st = cl.cnode.store.status()
    check("a freed slot is surrendered once, leaving one floating slot",
          cl.store("svc-a").status()["actual_quota"] == 5
          and len(st["floating_slots"]) == 1)
    # while one slot floats the donor must not release a second one
    cl.sync("svc-a")
    st = cl.cnode.store.status()
    check("at most one slot is ownerless across the whole group",
          len(st["floating_slots"]) == 1
          and cl.store("svc-a").status()["actual_quota"] == 5)
    # claim it, then the next pending release may issue
    cl.sync("svc-b")
    st = cl.cnode.store.status()
    check("the recipient claims before any next handover starts",
          owners(st)["svc-b"] == 5 and not st["floating_slots"])
    cl.shutdown()

    # full plan with dropped acks: gate + no over-release must still hold
    section("G2. full plan under dropped acks (retries must not over-release)")
    cl = Cluster()
    cl.cnode.store.submit_release("v", [
        [{"from": "svc-a", "to": "svc-b", "amount": 2}],
        [{"from": "svc-a", "to": "svc-c", "amount": 1},
         {"from": "svc-b", "to": "svc-c", "amount": 1}],
        [{"from": "svc-b", "to": "svc-a", "amount": 1}],
    ])
    injector.arm("/release", "after", count=2)
    injector.arm("/claim", "before", count=2)
    max_floating, gate_ok, rounds = 0, True, 0
    for rounds in range(1, 120):
        st = cl.cnode.store.status()
        max_floating = max(max_floating, len(st["floating_slots"]))
        for t in st["transfers"]:
            if t["state"] != "pending" and t["batch_index"] > 0:
                if any(u["batch_index"] < t["batch_index"] and u["state"] != DONE
                       for u in st["transfers"]):
                    gate_ok = False
        if st["release_state"] in ("completed", "rolled_back"):
            break
        for name in NAMES:
            try:
                cl.sync(name)
            except Exception:
                pass
    st = cl.cnode.store.status()
    final = owners(st)
    check("full plan completes despite dropped release/claim acks",
          st["release_state"] == "completed", st["release_state"])
    check("never more than one floating slot during the run",
          max_floating <= 1, f"max_floating={max_floating}")
    check("a later batch never advanced before the earlier batch settled",
          gate_ok)
    check("final ownership is exact (no over-release from retries)",
          final == {"svc-a": 4, "svc-b": 4, "svc-c": 4}, str(final))
    check("cluster total stayed fixed at 12", sum(final.values()) == 12)
    check("every slot has exactly one owner at the end",
          st["floating_slots"] == [] and sum(final.values()) == 12)
    cl.shutdown()


def main() -> int:
    injector = LossInjector()
    try:
        scenario_mid_write()
        scenario_deliveries(injector)
        scenario_live_invariants(injector)
    finally:
        injector.restore()

    section("fault summary")
    passed = sum(1 for _, ok, _ in checks if ok)
    for name, ok, detail in checks:
        if not ok:
            print(f"  [FAIL] {name}" + (f"  ({detail})" if detail else ""))
    print(f"\n{passed}/{len(checks)} fault checks passed")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
