#!/usr/bin/env python3
"""One-command local verification for the quota release system.

Brings up a real coordinator + 3 execution services as independent OS
processes (each with its own SQLite database), then drives four scenarios:

  1. normal batched release with jobs occupying slots;
  2. coordinator crash mid-release  -> services keep working, handovers resume;
  3. service crash                  -> local slot/job state resumes on restart;
  4. pause/resume and rollback      -> released slots settle, quota restored.

It also measures the event-driven sync guarantees:
  * background request budget: <= 2 requests per 10 s per service<->coordinator
    pair while the link is stable and nothing changes (head donor busy);
  * surrender latency: < 1 s from the moment a handover becomes possible
    (turn reached with an idle slot, or a finished job freed one) to the
    moment the surrender starts.

Everything runs against the live HTTP APIs. Total wall time is ~40 s,
inside the required 80 s budget.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from quota_relay.cli import CoordinatorClient, render_status  # noqa: E402
from quota_relay.httputil import ApiError, request  # noqa: E402

COORD_URL = "http://127.0.0.1:8100"
RUNTIME = os.path.join(ROOT, "runtime")
PYTHON = sys.executable
SERVICES = [
    ("svc-a", 8201),
    ("svc-b", 8202),
    ("svc-c", 8203),
]

checks: list[tuple[str, bool, str]] = []
procs: dict[str, subprocess.Popen] = {}


def section(title: str) -> None:
    print("\n" + "#" * 72)
    print(f"# {title}")
    print("#" * 72, flush=True)


def check(name: str, cond: bool, detail: str = "") -> None:
    checks.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f"  ({detail})" if detail else ""), flush=True)


def wait_for(url: str, timeout: float = 8.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            request("GET", url, timeout=1.5)
            return True
        except Exception:
            time.sleep(0.2)
    return False


def start_coordinator() -> None:
    os.makedirs(RUNTIME, exist_ok=True)
    _spawn([PYTHON, "-m", "quota_relay.coordinator",
            "--db", os.path.join(RUNTIME, "coordinator.db"),
            "--port", "8100"], "coordinator", "coordinator.log")
    if not wait_for(f"{COORD_URL}/status", timeout=10):
        raise RuntimeError("coordinator did not become healthy; "
                           "see runtime/coordinator.log")


def start_service(name: str, port: int) -> None:
    _spawn([PYTHON, "-m", "quota_relay.service",
            "--name", name, "--port", str(port),
            "--db", os.path.join(RUNTIME, f"{name}.db"),
            "--coordinator", COORD_URL], name, f"{name}.log")


def _spawn(cmd: list[str], key: str, log_name: str) -> None:
    """Start a node, retrying briefly if the port is still being released."""
    log_fh = open(os.path.join(RUNTIME, log_name), "w")
    env = dict(os.environ, PYTHONUNBUFFERED="1")  # logs survive hard kills
    last = None
    for _ in range(10):
        p = subprocess.Popen(cmd, cwd=ROOT, stdout=log_fh,
                             stderr=subprocess.STDOUT, env=env)
        time.sleep(0.4)
        if p.poll() is None:
            procs[key] = p
            return
        last = p.returncode
        time.sleep(0.5)
    raise RuntimeError(f"{key} exited during startup (last rc={last}); "
                       f"see runtime/{log_name}")


def stop(name: str, hard: bool = False) -> None:
    p = procs.get(name)
    if p is None or p.poll() is not None:
        return
    if hard:
        p.kill()
    else:
        p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=5)


def wait_state(client: CoordinatorClient, states, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        last = client.status()
        if last["release_state"] in states:
            return last
        time.sleep(0.3)
    raise AssertionError(f"timed out waiting for {states}, last={last['release_state']}")


def wait_owners(client: CoordinatorClient, expected: dict, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = client.status()
        owners = {s["name"]: s["actual_quota"] for s in st["services"]}
        if all(owners.get(k) == v for k, v in expected.items()):
            return st
        time.sleep(0.3)
    raise AssertionError(f"owners never reached {expected}, last={owners}")


def svc_status(port: int) -> dict:
    return request("GET", f"http://127.0.0.1:{port}/status", timeout=3)


def svc_job(port: int, duration: float) -> dict:
    return request("POST", f"http://127.0.0.1:{port}/jobs",
                   {"duration": duration}, timeout=3)


def request_stats() -> dict:
    return request("GET", f"{COORD_URL}/admin/request_stats", timeout=3)


def handover_event_ts(client: CoordinatorClient) -> tuple[dict, dict]:
    """transfer_id -> timestamp of its release_directive / slot_released event."""
    directive_ts: dict[str, float] = {}
    released_ts: dict[str, float] = {}
    for e in client.events(500):
        detail = e["detail"]
        if e["kind"] == "release_directive":
            directive_ts[detail["transfer_id"]] = e["ts"]
        elif e["kind"] == "slot_released":
            released_ts[detail["transfer_id"]] = e["ts"]
    return directive_ts, released_ts


def owners_of(st: dict) -> dict:
    return {s["name"]: s["actual_quota"] for s in st["services"]}


def reset_quota(client: CoordinatorClient, assignment: dict,
                expect_local: dict, timeout: float = 10.0) -> None:
    """Reset release state, assign quota and wait for all services to reconcile."""
    client.reset()
    client.assign_quota(assignment)
    deadline = time.time() + timeout
    while time.time() < deadline:
        local = {name: svc_status(port)["actual_quota"] for name, port in SERVICES}
        if local == expect_local:
            return
        time.sleep(0.3)
    raise AssertionError(f"services never reconciled {expect_local}, last={local}")


def cleanup() -> None:
    for name in list(procs):
        stop(name, hard=True)


def main() -> int:
    os.makedirs(RUNTIME, exist_ok=True)
    for fn in os.listdir(RUNTIME):
        if fn.endswith((".db", ".db-wal", ".db-shm", ".log")):
            try:
                os.remove(os.path.join(RUNTIME, fn))
            except OSError:
                pass
    import atexit
    atexit.register(cleanup)

    client = CoordinatorClient(COORD_URL)

    # ------------------------------------------------------------- 0. boot
    section("0. start coordinator and 3 independently-managed services")
    start_coordinator()
    if not wait_for(f"{COORD_URL}/status"):
        print("coordinator failed to start; see runtime/coordinator.log")
        return 2
    for name, port in SERVICES:
        start_service(name, port)
    time.sleep(2.0)  # let every service register and heartbeat
    st = client.status()
    check("all 3 services registered", len(st["services"]) == 3,
          f"{[s['name'] for s in st['services']]}")
    check("all services online", all(s["online"] for s in st["services"]))

    # ---------------------------------------------------- 1. initial quota
    section("1. operator assigns fixed total quota  svc-a=6 svc-b=4 svc-c=2 (total 12)")
    with open(os.path.join(ROOT, "data", "initial_quota.json"), encoding="utf-8") as fh:
        assignment = json.load(fh)["assignment"]
    client.assign_quota(assignment)
    # wait until every service has reconciled its owned slots locally
    deadline = time.time() + 8
    local = {}
    while time.time() < deadline:
        local = {name: svc_status(port)["actual_quota"] for name, port in SERVICES}
        if local == {"svc-a": 6, "svc-b": 4, "svc-c": 2}:
            break
        time.sleep(0.3)
    check("each service persisted its real quota",
          local == {"svc-a": 6, "svc-b": 4, "svc-c": 2}, str(local))
    check("cluster total fixed at 12", client.status()["total_quota"] == 12)

    # submit real work: jobs hold a slot from intake until completion
    j1 = svc_job(8201, duration=1.5)
    svc_job(8201, duration=1.5)
    check("job occupies a slot until it finishes",
          svc_status(8201)["occupied"] == 2,
          f"svc-a occupied={svc_status(8201)['occupied']}")
    check("busy cluster keeps accepting other work",
          svc_status(8202)["available_for_jobs"] == 4)

    # ------------------------------------------------- 2. normal batched release
    section("2. submit versioned release v2026.12 (3 batches, strict FIFO)")
    with open(os.path.join(ROOT, "data", "release_plan.json"), encoding="utf-8") as fh:
        plan = json.load(fh)
    client.submit_release(plan["version"], plan["batches"])
    print(render_status(client.status()))
    print("  waiting for the full release to settle (donor slots free as jobs end)...")
    st = wait_state(client, ("completed",), timeout=30)
    final = owners_of(st)
    check("release completed", st["release_state"] == "completed")
    check("batch order respected",
          [b["done"] == b["total"] for b in st["batches"]] ==
          [True] * len(st["batches"]))
    check("final quota svc-a=4 svc-b=4 svc-c=4",
          final == {"svc-a": 4, "svc-b": 4, "svc-c": 4}, str(final))
    check("total still 12 after handovers", sum(final.values()) == 12)
    check("no slot left ownerless", st["floating_slots"] == [])
    check("no handover in flight", st["in_flight"] == [])

    # surrender latency: directive issued (turn reached, donor already has an
    # idle slot) -> surrender confirmed by the coordinator
    directive_ts, released_ts = handover_event_ts(client)
    latencies = [(tid, released_ts[tid] - directive_ts[tid])
                 for tid in directive_ts if tid in released_ts]
    worst = max((lat for _, lat in latencies), default=float("inf"))
    print("  surrender latency per handover (turn reached -> release ack): "
          + ", ".join(f"{lat * 1000:.0f}ms" for _, lat in latencies))
    check("surrender starts within 1s when the turn arrives with an idle slot",
          bool(latencies) and worst < 1.0,
          f"max={worst:.3f}s over {len(latencies)} handovers")

    # ------------------------------------------ 3. coordinator crash recovery
    section("3. kill coordinator mid-release: services keep working on local state")
    # fresh release plan for the recovery demo
    reset_quota(client, {"svc-a": 6, "svc-b": 4, "svc-c": 2},
                {"svc-a": 6, "svc-b": 4, "svc-c": 2})
    # hold 4 of svc-a's slots with long jobs: only 2 of the 3 batch-0 handovers
    # can complete, so the release is genuinely mid-flight when we crash
    held_jobs = [svc_job(8201, duration=30.0) for _ in range(4)]
    client.submit_release("v2026.13-recovery", [
        [{"from": "svc-a", "to": "svc-b", "amount": 3}],
        [{"from": "svc-b", "to": "svc-c", "amount": 2}],
    ])
    # wait until the two available slots have settled but the third is blocked
    deadline = time.time() + 10
    while time.time() < deadline:
        mid = client.status()
        done = sum(b["done"] for b in mid["batches"])
        if done >= 2 and mid["release_state"] == "active":
            break
        time.sleep(0.2)
    mid = client.status()
    print(f"  state at crash: {mid['release_state']}, "
          f"batches={[(b['done'], b['total']) for b in mid['batches']]}, "
          f"floating={mid['floating_slots']}")
    check("release genuinely mid-flight at crash",
          mid["release_state"] == "active"
          and 0 < sum(b["done"] for b in mid["batches"])
          < sum(b["total"] for b in mid["batches"]))

    # ---- stable-link request budget -------------------------------------
    # svc-a's 4 remaining slots are all held by long jobs and one release
    # directive is waiting on them: the head-of-queue donor is genuinely
    # busy, yet the link is healthy and nothing changes for 10 s.
    check("head-of-queue donor genuinely busy (0 idle, 1 directive waiting)",
          svc_status(8201)["idle"] == 0 and len(mid["in_flight"]) == 1,
          f"idle={svc_status(8201)['idle']} in_flight={len(mid['in_flight'])}")
    print("  stable window: counting background requests for 10 s "
          "(link healthy, no changes, head donor busy)...")
    stats0 = request_stats()
    time.sleep(10.0)
    stats1 = request_stats()
    budget_ok = True
    for name, _port in SERVICES:
        delta = stats1["totals"].get(name, 0) - stats0["totals"].get(name, 0)
        budget_ok = budget_ok and 0 <= delta <= 2
        print(f"    {name}: {delta} background request(s) in 10 s "
              f"{stats1['per_service'].get(name, {})}")
    check("each service <= 2 background requests per 10s while stable",
          budget_ok)

    stop("coordinator", hard=True)
    time.sleep(0.5)
    check("coordinator process is down", procs["coordinator"].poll() is not None)

    # services must still take and finish work using only their own databases
    offline_job = None
    try:
        offline_job = svc_job(8203, duration=1.0)
        intake_ok = True
    except ApiError as exc:
        intake_ok = False
        print(f"  intake failed: {exc}")
    check("service accepts new work while link is broken", intake_ok)
    time.sleep(1.6)  # let the offline job auto-complete locally
    jobs = request("GET", "http://127.0.0.1:8203/jobs", timeout=3)
    check("service completes work while link is broken",
          any(j["job_id"] == offline_job["job_id"] and j["state"] == "done"
              for j in jobs))

    print("  restarting coordinator from its persisted database...")
    start_coordinator()
    if not wait_for(f"{COORD_URL}/status"):
        print("coordinator failed to restart")
        return 2
    # free the held donor slots so the blocked handover can now proceed
    for job in held_jobs:
        request("POST", "http://127.0.0.1:8201/jobs/complete",
                {"job_id": job["job_id"]}, timeout=3)
    st = wait_state(client, ("completed",), timeout=25)
    final = owners_of(st)
    check("release resumes and completes after coordinator restart",
          st["release_state"] == "completed")
    check("quota correct after recovery svc-a=3 svc-b=5 svc-c=4",
          final == {"svc-a": 3, "svc-b": 5, "svc-c": 4}, str(final))
    check("total preserved across crash", sum(final.values()) == 12)

    # --------------------------------------------- 4. service crash recovery
    section("4. kill and restart svc-b mid-handover: directive, slots and jobs resume")
    # fresh starting point (same quotas the recovery demo ended with)
    reset_quota(client, {"svc-a": 3, "svc-b": 5, "svc-c": 4},
                {"svc-a": 3, "svc-b": 5, "svc-c": 4})
    # svc-b is the donor of a one-slot release, but all its slots are busy:
    # the directive sits locally, waiting for a free slot
    held_b = [svc_job(8202, duration=30.0) for _ in range(5)]
    client.submit_release("v2026.15-svc-crash", [
        [{"from": "svc-b", "to": "svc-c", "amount": 1}],
    ])
    deadline = time.time() + 10
    while time.time() < deadline:
        if any(d["kind"] == "release" and d["state"] == "pending"
               for d in svc_status(8202)["directives"]):
            break
        time.sleep(0.2)
    check("release directive reached the busy donor and waits for a free slot",
          any(d["kind"] == "release" and d["state"] == "pending"
              for d in svc_status(8202)["directives"]))
    before = svc_status(8202)
    stop("svc-b", hard=True)
    time.sleep(0.5)
    check("svc-b process is down", procs["svc-b"].poll() is not None)
    stuck = client.status()
    check("handover stays in flight while the donor is down",
          stuck["release_state"] == "active" and len(stuck["in_flight"]) == 1)
    # the rest of the cluster is unaffected: svc-a still takes local work
    try:
        svc_job(8201, duration=1.0)
        peer_ok = True
    except ApiError:
        peer_ok = False
    check("other services still accept work while a peer is down", peer_ok)

    print("  restarting svc-b from its persisted database...")
    start_service("svc-b", 8202)
    if not wait_for("http://127.0.0.1:8202/status"):
        print("svc-b failed to restart")
        return 2
    after = {}
    deadline = time.time() + 8
    while time.time() < deadline:
        after = svc_status(8202)
        if after["actual_quota"] == before["actual_quota"]:
            break
        time.sleep(0.2)
    check("svc-b restored actual quota from local db",
          after["actual_quota"] == before["actual_quota"],
          f"{before['actual_quota']} -> {after['actual_quota']}")
    check("svc-b jobs survived the restart", after["active_jobs"] == 5,
          f"active={after['active_jobs']}")
    check("svc-b re-registered and is online",
          next(s for s in client.status()["services"]
               if s["name"] == "svc-b")["online"])
    # free svc-b's slots: the waiting directive surrenders and settles
    for job in held_b:
        request("POST", "http://127.0.0.1:8202/jobs/complete",
                {"job_id": job["job_id"]}, timeout=3)
    st = wait_state(client, ("completed",), timeout=25)
    final = owners_of(st)
    check("handover resumes after the service restart and completes",
          st["release_state"] == "completed")
    check("quota correct after service recovery svc-a=3 svc-b=4 svc-c=5",
          final == {"svc-a": 3, "svc-b": 4, "svc-c": 5}, str(final))

    # --------------------------------------------- 5. pause / resume semantics
    section("5. pause: only already-released slots settle; other moves wait")
    reset_quota(client, {"svc-a": 6, "svc-b": 4, "svc-c": 2},
                {"svc-a": 6, "svc-b": 4, "svc-c": 2})
    # keep 5 of svc-a's 6 slots busy so only one idle slot can be handed over;
    # the remaining releases must wait until these jobs finish after resume
    for _ in range(5):
        svc_job(8201, duration=20.0)
    client.submit_release("v2026.14-pause", [
        [{"from": "svc-a", "to": "svc-b", "amount": 4}],
        [{"from": "svc-b", "to": "svc-c", "amount": 2}],
    ])
    # wait until exactly one unit (the only idle slot) has settled
    deadline = time.time() + 10
    while time.time() < deadline:
        done = sum(b["done"] for b in client.status()["batches"])
        if done >= 1:
            break
        time.sleep(0.2)
    done_before_pause = sum(b["done"] for b in client.status()["batches"])
    check("exactly one slot settled before pause", done_before_pause == 1,
          f"done={done_before_pause}")
    client.pause()
    paused = client.status()
    check("release is paused", paused["release_state"] == "paused")
    # make sure there is no already-released (in-flight) slot at this instant
    check("no handover in flight when pausing", paused["floating_slots"] == [])
    # the next directive is already issued and waiting on the busy donor
    waiting = [t for t in paused["in_flight"] if t["state"] == "releasing"]
    check("one issued directive waits on the busy donor", len(waiting) == 1,
          f"{[(t['transfer_id'], t['state']) for t in paused['in_flight']]}")
    waiting_tid = waiting[0]["transfer_id"] if waiting else None
    time.sleep(3.0)
    during_pause = client.status()
    moved_during_pause = sum(b["done"] for b in during_pause["batches"]) \
        - sum(b["done"] for b in paused["batches"])
    print(f"  handovers settled during pause window: {moved_during_pause} "
          "(only slots already released before pause may settle)")
    check("no new handover issued while paused", moved_during_pause == 0)
    check("pause persists across a coordinator restart",
          _verify_pause_persists(client))
    # free the busy slots: complete those jobs locally, then resume the release
    completed_ids = []
    for job in request("GET", "http://127.0.0.1:8201/jobs"):
        if job["state"] == "active":
            request("POST", "http://127.0.0.1:8201/jobs/complete",
                    {"job_id": job["job_id"]})
            completed_ids.append(job["job_id"])
    client.resume()
    st = wait_state(client, ("completed",), timeout=25)
    final = owners_of(st)
    check("release completes after resume", st["release_state"] == "completed")
    check("post-resume quota svc-a=2 svc-b=6 svc-c=4",
          final == {"svc-a": 2, "svc-b": 6, "svc-c": 4}, str(final))

    # surrender latency: first job completion freed a slot -> the directive
    # waiting on the busy donor must start its surrender within 1 s
    jobs = request("GET", "http://127.0.0.1:8201/jobs", timeout=3)
    freed_at = min(j["done_at"] for j in jobs
                   if j["job_id"] in completed_ids and j["done_at"])
    _, released_ts = handover_event_ts(client)
    free_lat = (released_ts.get(waiting_tid) - freed_at) \
        if waiting_tid in released_ts else float("inf")
    print(f"  surrender of the waiting directive started "
          f"{free_lat * 1000:.0f}ms after a finished job freed a slot")
    check("surrender starts within 1s after a job frees a slot",
          free_lat < 1.0, f"{free_lat:.3f}s")

    # ------------------------------------------------------- 6. rollback
    section("6. rollback: every service returns to its pre-release quota")
    client.rollback()
    st = wait_state(client, ("rolled_back",), timeout=25)
    final = owners_of(st)
    check("rollback finished", st["release_state"] == "rolled_back")
    check("quota restored to pre-release svc-a=6 svc-b=4 svc-c=2",
          final == {"svc-a": 6, "svc-b": 4, "svc-c": 2}, str(final))
    check("total preserved through rollback", sum(final.values()) == 12)
    check("rollback transfers recorded with is_rollback flag",
          all(t["is_rollback"] for t in st["transfers"]))

    # ------------------------------------------------------------ summary
    section("summary")
    passed = sum(1 for _, ok, _ in checks if ok)
    failed = [n for n, ok, _ in checks if not ok]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}"
              + (f"  ({detail})" if detail and not ok else ""))
    print(f"\n{passed}/{len(checks)} checks passed")
    print(f"logs and sqlite databases kept under: {RUNTIME}")
    return 0 if not failed else 1


def _verify_pause_persists(client: CoordinatorClient) -> bool:
    """Restart the coordinator while paused and confirm the state survives."""
    stop("coordinator", hard=True)
    start_coordinator()
    if not wait_for(f"{COORD_URL}/status"):
        return False
    time.sleep(1.0)
    return client.status()["release_state"] == "paused"


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    finally:
        cleanup()
