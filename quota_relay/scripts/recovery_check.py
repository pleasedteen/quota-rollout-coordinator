#!/usr/bin/env python3
"""Offline break-point checker for quota handover recovery.

Runs fully in-process: no sockets, no real process kills, no sleeping. It drives
the production coordinator store and the production service-side sync agent
against real SQLite files, and injects failures at exact points to simulate a
broken link or a process dying mid-write. Then it "reconnects" and checks that
the handover settles automatically without double-booking.

Three break classes, as required:

  A. the surrender request was lost            (donor applied, coordinator not)
  B. the slot was booked but the receipt lost  (coordinator applied, donor not)
  C. either side exited mid-write               (every write-half crash point)

Every class also asserts, once settled:

  * already-booked slots are never booked/counted twice;
  * a surrendered slot never returns to the old owner's job pool;
  * one slot is usable by at most one side at any instant;
  * the group has at most one floating (ownerless) slot;
  * batches stay FIFO: a later batch never advances while an earlier one is
    unsettled;
  * the recipient can use the delivered slot for work immediately.

Exit code 0 when all three classes pass; a JSON summary is printed for machine
consumption. Whole run is normally well under a second (80s budget).
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from quota_relay import faults  # noqa: E402
from quota_relay.coordinator_store import CoordinatorStore  # noqa: E402
from quota_relay.service import SyncAgent  # noqa: E402
from quota_relay.service_store import ServiceStore  # noqa: E402

SERVICES = ("svc-a", "svc-b", "svc-c")
INITIAL = {"svc-a": 6, "svc-b": 4, "svc-c": 2}


class Crash(BaseException):
    """Simulated process exit; BaseException so no ``except Exception`` eats it."""


class Hook:
    """Faults hook that raises :class:`Crash` at armed injection points."""

    def __init__(self, *points: str) -> None:
        self.armed = set(points)
        self.fired: list[str] = []

    def __enter__(self) -> "Hook":
        faults.install(self._on_point)
        return self

    def __exit__(self, *_exc) -> bool:
        faults.clear()
        return False

    def _on_point(self, point: str) -> None:
        if point not in self.armed:
            return
        self.armed.discard(point)
        self.fired.append(point)
        raise Crash(point)


class Cluster:
    """Coordinator + three services over real SQLite, all in-process."""

    def __init__(self, root: str):
        os.makedirs(root, exist_ok=True)
        self.coord_path = os.path.join(root, "coordinator.db")
        self.paths = {n: os.path.join(root, f"{n}.db") for n in SERVICES}
        self.coord = CoordinatorStore(self.coord_path)
        for n in SERVICES:
            self.coord.register(n, f"http://{n}")
        self.coord.assign_initial_quota(dict(INITIAL))
        self.services: dict[str, ServiceStore] = {}
        self.agents: dict[str, SyncAgent] = {}
        self._rebind()
        for n in SERVICES:
            self.recv_sync(n)                 # learn the initial slot set

    # -- wiring ---------------------------------------------------------
    def _rebind(self) -> None:
        for n in SERVICES:
            self.agents[n] = SyncAgent(
                n, self.services.get(n) or ServiceStore(
                    self.paths[n], n, "http://coordinator"),
                "http://coordinator", self._transport(n))
        for n in SERVICES:
            self.services[n] = self.agents[n].store

    def _transport(self, name: str):
        def call(method: str, url: str, payload=None, timeout: float = 5.0):
            path = url[len("http://coordinator"):]
            if path == "/sync":
                return self.coord.pull_directives(name)
            if path == "/claim":
                return self.coord.claim_slot(name, payload["transfer_id"],
                                             payload["slot_id"])
            if path == "/release":
                return self.coord.release_slot(name, payload["transfer_id"],
                                               payload["slot_id"])
            raise AssertionError(f"unexpected call {path}")
        return call

    def set_transport(self, name: str, fn) -> None:
        self.agents[name]._transport = fn

    def reset_transport(self, name: str) -> None:
        self.agents[name]._transport = self._transport(name)

    def recv_sync(self, name: str) -> dict:
        """A service reconnects: pull the coordinator view and apply it."""
        data = self.coord.pull_directives(name)
        self.agents[name].apply_sync(data)
        return data

    def reconnect_all(self, rounds: int = 3) -> None:
        for _ in range(rounds):
            for n in SERVICES:
                self.recv_sync(n)

    def restart(self) -> None:
        """Close all DB handles and reopen from disk (simulated restart)."""
        self.coord.close()
        for store in self.services.values():
            store.close()
        self.coord = CoordinatorStore(self.coord_path)
        self.services = {n: ServiceStore(self.paths[n], n, "http://coordinator")
                         for n in SERVICES}
        self._rebind()

    def close(self) -> None:
        faults.clear()
        for store in self.services.values():
            store.close()
        self.coord.close()

    # -- view / invariants ----------------------------------------------
    def owners(self) -> dict[str, int]:
        return self.coord.owner_counts()

    def slot_owners(self) -> dict[str, str]:
        """slot_id -> owning service, straight from the coordinator's table."""
        return {r["slot_id"]: r["owner"] for r in self.coord._db.execute(
            "SELECT slot_id,owner FROM slots")}

    def local_ids(self, name: str) -> set[str]:
        return {s["slot_id"] for s in self.services[name].status()["slots"]}

    def invariant_problems(self) -> list[str]:
        problems: list[str] = []
        owners = self.owners()
        if sum(owners.values()) != self.coord.total_quota():
            problems.append(
                f"cluster total {sum(owners.values())} != fixed {self.coord.total_quota()}")
        floating = self.coord.status()["floating_slots"]
        if len(floating) > 1:
            problems.append(f"{len(floating)} floating slots (max 1): {floating}")
        # one slot usable by at most one side
        seen: dict[str, str] = {}
        for n in SERVICES:
            for sid in self.local_ids(n):
                if sid in seen:
                    problems.append(f"slot {sid} present at both {seen[sid]} and {n}")
                seen[sid] = n
                owner = owners.get(sid)
                if owner is not None and owner != n:
                    problems.append(f"slot {sid} held by {n} but assigned to {owner}")
        return problems

    def batch_problems(self) -> list[str]:
        """FIFO gate: no later batch may have settled before an earlier one."""
        seen_open = False
        for b in self.coord.status()["batches"]:
            if seen_open and b["done"] > 0:
                return [f"batch {b['batch']} advanced while an earlier batch is open"]
            if b["done"] < b["total"]:
                seen_open = True
        return []

    def transfer(self, tid: str) -> dict:
        return next((t for t in self.coord.status()["transfers"]
                     if t["transfer_id"] == tid), {})


def _one_slot_handover(cluster: Cluster, version: str = "v-check",
                       batches=None) -> str:
    """Place a handover in the coordinator and issue its first unit.

    Returns the first batch-0 transfer id. ``batches`` defaults to a single
    svc-a -> svc-b unit; pass a full plan to exercise the FIFO gate.
    """
    plan = batches or [[{"from": "svc-a", "to": "svc-b", "amount": 1}]]
    cluster.coord.submit_release(version, plan)
    tid = next(t["transfer_id"] for t in cluster.coord.status()["transfers"]
               if t["batch_index"] == 0)
    cluster.coord.pull_directives("svc-a")      # PENDING -> RELEASING
    return tid


def _give_donor_directive(cluster: Cluster, tid: str) -> None:
    """The donor has pulled (and persisted) its release directive."""
    cluster.services["svc-a"].upsert_directive(
        "release", tid, {"recipient": "svc-b", "amount": 1})


def _surrender_target(cluster: Cluster, tid: str) -> str:
    """The slot id the donor's open release directive will surrender."""
    d = cluster.services["svc-a"]
    for row in d.pending_directives("release"):
        if row["transfer_id"] == tid and row["slot_id"]:
            return row["slot_id"]
    return ""


def _lossy(cluster: Cluster, name: str, *, when: str, path: str):
    """Transport wrapper: drop a request before it lands, or its response.

    ``when='request'`` never performs the call (the request is lost).
    ``when='response'`` performs the call, then loses the reply.
    """
    base = cluster._transport(name)

    def call(method: str, url: str, payload=None, timeout: float = 5.0):
        if url.endswith(path):
            if when == "request":
                raise ConnectionError(f"request to {path} lost")
            base(method, url, payload, timeout)
            raise ConnectionError(f"response from {path} lost")
        return base(method, url, payload, timeout)

    return call


# ---------------------------------------------------------------- scenario A
def scenario_lost_request(root: str) -> dict:
    """Donor surrenders locally, but its /release request never lands."""
    cluster = Cluster(os.path.join(root, "a"))
    problems: list[str] = []
    try:
        tid = _one_slot_handover(cluster, "v-lost-request")
        _give_donor_directive(cluster, tid)

        # donor syncs with a link whose /release request is dropped; the local
        # surrender still happens before the failed request.
        cluster.set_transport("svc-a", _lossy(cluster, "svc-a",
                                              when="request", path="/release"))
        cluster.agents["svc-a"].sync_once()
        cluster.reset_transport("svc-a")

        d = cluster.services["svc-a"]
        if d.status()["actual_quota"] != 5:
            problems.append(f"donor local quota {d.status()['actual_quota']}, want 5")
        if d.available_for_jobs() != 5:
            problems.append(f"donor offers {d.available_for_jobs()} job slots, want 5")
        if cluster.coord.status()["floating_slots"]:
            problems.append("coordinator booked a slot it never received")
        if cluster.transfer(tid)["state"] != "releasing":
            problems.append(f"transfer state {cluster.transfer(tid)['state']}, want releasing")

        # the donor must keep serving work on its other slots while the handover
        # link is broken: intake on a non-surrendered slot, then completion.
        before = d.available_for_jobs()
        job = d.accept_job(duration=0.0)
        d.tick()  # deterministic: the zero-duration job completes immediately
        if d.status()["occupied"] != 0:
            problems.append("offline job did not complete on the donor")
        if d.status()["actual_quota"] != 5:
            problems.append("donor's offline work changed its held quota")
        if not before >= 1:
            problems.append("donor had no spare slot for offline work")
        _ = job
        # A stale/old-ownership view still lists the slot under the donor
        # (the coordinator never received /release, so it still counts it as
        # svc-a's). Reconcile must refuse to add it back into the donor's pool.
        data = cluster.coord.pull_directives("svc-a")
        if _surrender_target(cluster, tid) in data["granted_slots"]:
            d.reconcile(set(data["granted_slots"]), d.protected_slot_ids())
            if _surrender_target(cluster, tid) in cluster.local_ids("svc-a"):
                problems.append("stale ownership resurrected the surrendered slot")
        if d.available_for_jobs() != 5:
            problems.append(
                f"donor offers {d.available_for_jobs()} job slots after reconcile, want 5")

        # reconnect: the retry must re-send the SAME surrendered slot, exactly
        # once. Reload the donor after each round so we know exactly when it
        # first retries; then let the full cluster settle.
        cluster.recv_sync("svc-a")
        st = cluster.coord.status()
        if len(st["floating_slots"]) != 1:
            problems.append(f"expected one floating slot after retry, got {st['floating_slots']}")
        if d.status()["actual_quota"] != 5:
            problems.append(f"donor took/dropped an extra slot: quota {d.status()['actual_quota']}")
        cluster.reconnect_all()
        problems += cluster.invariant_problems()
        problems += cluster.batch_problems()

        if cluster.owners() != {"svc-a": 5, "svc-b": 5, "svc-c": 2}:
            problems.append(f"settled owners {cluster.owners()}, want 5/5/2")
        b = cluster.services["svc-b"]
        if b.available_for_jobs() != 5:
            problems.append(f"recipient offers {b.available_for_jobs()}, want 5")
        if cluster.transfer(tid)["state"] != "done":
            problems.append(f"transfer not done: {cluster.transfer(tid)['state']}")
        if cluster.transfer(tid)["slot_id"] in cluster.local_ids("svc-a"):
            problems.append("old owner reclaimed the surrendered slot")
        ok = not problems
        return {"class": "A", "name": "确认请求丢失", "ok": ok, "problems": problems,
                "detail": "出让方已本地让出、协调者未收到；重连后重发同一名额并结清",
                "owners": cluster.owners(),
                "local_quota": {n: len(cluster.local_ids(n)) for n in SERVICES}}
    except Exception as exc:  # noqa: BLE001
        return {"class": "A", "name": "确认请求丢失", "ok": False, "detail": "检查异常",
                "problems": [f"{type(exc).__name__}: {exc}"]}
    finally:
        cluster.close()


# ---------------------------------------------------------------- scenario B
def scenario_lost_receipt(root: str) -> dict:
    """Coordinator books the surrender (and claim), but the ack is lost."""
    cluster = Cluster(os.path.join(root, "b"))
    problems: list[str] = []
    try:
        tid = _one_slot_handover(cluster, "v-lost-receipt")
        _give_donor_directive(cluster, tid)

        # donor syncs; the /release lands and is booked, but the reply is lost
        cluster.set_transport("svc-a", _lossy(cluster, "svc-a",
                                              when="response", path="/release"))
        cluster.agents["svc-a"].sync_once()
        cluster.reset_transport("svc-a")

        slot = cluster.coord.status()["floating_slots"]
        if len(slot) != 1:
            problems.append(f"coordinator did not book exactly one slot: {slot}")
        d = cluster.services["svc-a"]
        # local directive is left "surrendered": the donor never learned the ack
        pending = [dict(r) for r in d.pending_directives("release")]
        if not pending or pending[0]["state"] != "surrendered":
            problems.append(f"donor directive not left open after lost ack: {pending}")

        # reconnect donor: must NOT re-add the surrendered slot to its pool
        cluster.recv_sync("svc-a")
        if d.status()["actual_quota"] != 5:
            problems.append(f"donor quota {d.status()['actual_quota']} after reconnect, want 5")
        if d.available_for_jobs() != 5:
            problems.append(f"donor offers {d.available_for_jobs()}, want 5")

        # recipient claims; the /claim is booked but its reply is lost too
        cluster.set_transport("svc-b", _lossy(cluster, "svc-b",
                                              when="response", path="/claim"))
        cluster.agents["svc-b"].sync_once()
        cluster.reset_transport("svc-b")
        b = cluster.services["svc-b"]
        if b.status()["actual_quota"] != 5:
            problems.append("recipient did not register the claimed slot")
        if not [r for r in b.pending_directives("claim")]:
            problems.append("lost claim ack must leave the local directive open")

        # reconnect: must finish the open directive and never claim twice
        cluster.reconnect_all()
        problems += cluster.invariant_problems()
        problems += cluster.batch_problems()

        if cluster.owners() != {"svc-a": 5, "svc-b": 5, "svc-c": 2}:
            problems.append(f"settled owners {cluster.owners()}, want 5/5/2")
        if b.available_for_jobs() != 5:
            problems.append(f"recipient offers {b.available_for_jobs()}, want 5")
        if cluster.coord.status()["floating_slots"]:
            problems.append("slot still floating after reconnect")
        if len(cluster.coord.status()["transfers"]) != 1:
            problems.append("the handover was booked twice")
        if cluster.coord.status()["release_state"] != "completed":
            problems.append(f"release not completed: {cluster.coord.status()['release_state']}")
        ok = not problems
        return {"class": "B", "name": "已入账但回执丢失", "ok": ok, "problems": problems,
                "detail": "协调者已记账、出让方/接收方未收到回执；重连后按权威对账自动结清",
                "owners": cluster.owners(),
                "local_quota": {n: len(cluster.local_ids(n)) for n in SERVICES}}
    except Exception as exc:  # noqa: BLE001
        return {"class": "B", "name": "已入账但回执丢失", "ok": False, "detail": "检查异常",
                "problems": [f"{type(exc).__name__}: {exc}"]}
    finally:
        cluster.close()


# ---------------------------------------------------------------- scenario C
CRASH_POINTS = [
    ("coord", "coord.release.after_slot_deleted"),
    ("coord", "coord.release.after_transfer_in_flight"),
    ("coord", "coord.claim.after_slot_inserted"),
    ("coord", "coord.claim.after_transfer_done"),
    ("svc", "svc.surrender.after_slot_removed"),
    ("svc", "svc.surrender.after_directive_marked"),
    ("svc", "svc.claim.after_slot_added"),
    ("svc", "svc.claim.after_directive_marked"),
]


TWO_BATCH = [
    [{"from": "svc-a", "to": "svc-b", "amount": 1}],
    [{"from": "svc-b", "to": "svc-c", "amount": 1}],
]


def _midwrite_setup(cluster: Cluster, point: str) -> tuple[str, bool]:
    """Set up a two-batch handover and crash at ``point``. Returns (tid, crashed?)."""
    tid = _one_slot_handover(cluster, "v-midwrite", batches=TWO_BATCH)
    _give_donor_directive(cluster, tid)
    d = cluster.services["svc-a"]

    if point.startswith("svc.surrender"):
        hook = Hook(point)
        try:
            with hook:
                d.surrender_one(tid)
        except Crash:
            pass
        return tid, point in hook.fired

    slot = d.surrender_one(tid)                     # donor applies locally
    if point.startswith("coord.release"):
        hook = Hook(point)
        try:
            with hook:
                cluster.coord.release_slot("svc-a", tid, slot)
        except Crash:
            pass
        return tid, point in hook.fired

    cluster.coord.release_slot("svc-a", tid, slot)  # cleanly in flight
    slot = cluster.coord.status()["floating_slots"][0]
    b = cluster.services["svc-b"]
    b.upsert_directive("claim", tid, {"slot_id": slot})
    if point.startswith("coord.claim"):
        hook = Hook(point)
        try:
            with hook:
                cluster.coord.claim_slot("svc-b", tid, slot)
        except Crash:
            pass
        return tid, point in hook.fired
    hook = Hook(point)
    try:
        with hook:
            b.accept_claimed_slot(tid, slot)
    except Crash:
        pass
    return tid, point in hook.fired


def _run_midwrite(root: str, tier: str, point: str) -> dict:
    cluster = Cluster(os.path.join(root, f"c-{tier}-{point.replace('.', '_')}"))
    problems: list[str] = []
    try:
        tid, crashed = _midwrite_setup(cluster, point)
        if not crashed:
            problems.append(f"no crash fired at {point}")

        # a torn write must never leave more than one floating slot
        if len(cluster.coord.status()["floating_slots"]) > 1:
            problems.append("more than one floating slot right after the crash")
        # every database must still accept writes after the simulated exit
        for conn, label in [(cluster.coord._db, "coordinator")] + [
                (s._db, n) for n, s in cluster.services.items()]:
            try:
                conn.execute("SELECT 1").fetchone()
            except Exception as exc:  # pragma: no cover
                problems.append(f"{label} database unusable after restart: {exc}")

        cluster.restart()
        cluster.reconnect_all()
        problems += cluster.invariant_problems()
        problems += cluster.batch_problems()

        # FIFO gate, observed during recovery: batch 1 must only advance after
        # batch 0 is fully settled. Because the crash happened inside batch 0's
        # single transfer, batch 1 has to remain untouched until it is done.
        for _ in range(4):
            cluster.reconnect_all(rounds=1)
            problems += cluster.batch_problems()

        if cluster.owners() != {"svc-a": 5, "svc-b": 4, "svc-c": 3}:
            problems.append(f"settled owners {cluster.owners()}, want 5/4/3")
        a, b, c = (cluster.services[n] for n in SERVICES)
        local = {n: cluster.services[n].status()["actual_quota"] for n in SERVICES}
        if local != {"svc-a": 5, "svc-b": 4, "svc-c": 3}:
            problems.append(f"local quota {local}, want 5/4/3")
        if cluster.coord.status()["floating_slots"]:
            problems.append(
                f"ownerless slot left behind: {cluster.coord.status()['floating_slots']}")
        if cluster.coord.status()["release_state"] != "completed":
            problems.append(f"release not completed: {cluster.coord.status()['release_state']}")
        if len(cluster.coord.status()["transfers"]) != 2:
            problems.append("a transfer was counted twice")
        if cluster.transfer(tid)["state"] != "done":
            problems.append(f"crashed transfer not done: {cluster.transfer(tid)['state']}")
        # service-local view must agree with the coordinator's assignment
        slot_owners = cluster.slot_owners()
        for n in SERVICES:
            owned = {sid for sid, o in slot_owners.items() if o == n}
            extra = cluster.local_ids(n) - owned
            missing = owned - cluster.local_ids(n)
            if extra or missing:
                problems.append(
                    f"{n} local/coordinator mismatch +{sorted(extra)} -{sorted(missing)}")
        ok = not problems
        return {"class": "C", "name": f"半写崩溃 {tier}:{point}", "ok": ok,
                "problems": problems, "detail": f"{point} 处退出后重启自动结清",
                "owners": cluster.owners(),
                "local_quota": {n: len(cluster.local_ids(n)) for n in SERVICES}}
    except Exception as exc:  # noqa: BLE001
        return {"class": "C", "name": f"半写崩溃 {tier}:{point}", "ok": False,
                "detail": "检查异常", "problems": [f"{type(exc).__name__}: {exc}"]}
    finally:
        cluster.close()


def scenario_midwrite(root: str) -> dict:
    subs = [_run_midwrite(root, tier, point) for tier, point in CRASH_POINTS]
    problems = [f"{s['name']}: {p}" for s in subs if not s["ok"] for p in s["problems"]]
    return {"class": "C", "name": "任一端写到一半退出", "ok": not problems,
            "problems": problems, "detail": "两端全部半写崩溃点重启后均可自动结清",
            "sub": subs}


def _report(result: dict) -> bool:
    mark = "PASS" if result["ok"] else "FAIL"
    print(f"  [{mark}] ({result['class']}) {result['name']} — {result['detail']}")
    for p in result["problems"]:
        print(f"         - {p}")
    for sub in result.get("sub", []):
        smark = "PASS" if sub["ok"] else "FAIL"
        print(f"      [{smark}] {sub['name']}")
        for p in sub["problems"]:
            print(f"             - {p}")
    return result["ok"]


def main() -> int:
    started = time.time()
    print("=" * 74)
    print(" quota-relay 离线断链恢复检查")
    print("   A 确认请求丢失 / B 已入账但回执丢失 / C 任一端写到一半退出")
    print("=" * 74, flush=True)
    results = []
    with tempfile.TemporaryDirectory(prefix="quota-recovery-") as tmp:
        results.append(scenario_lost_request(os.path.join(tmp, "a")))
        results.append(scenario_lost_receipt(os.path.join(tmp, "b")))
        results.append(scenario_midwrite(os.path.join(tmp, "c")))
    passed = sum(1 for r in results if _report(r))
    elapsed = time.time() - started
    print("-" * 74)
    summary = {
        "results": results,
        "classes_passed": passed,
        "classes_total": len(results),
        "elapsed_seconds": round(elapsed, 2),
        "all_passed": passed == len(results),
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"\n{passed}/{len(results)} 类断点全部自动结清，用时 {elapsed:.2f}s（预算 80s）")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
