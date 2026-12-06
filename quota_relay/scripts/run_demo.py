#!/usr/bin/env python3
"""One-command local verification for the quota release system.

Brings up a real coordinator + 3 execution services as independent OS
processes (each with its own SQLite database), then drives seven scenarios:

  1. normal batched release with jobs occupying slots;
  2. coordinator crash mid-release  -> services keep working, handovers resume;
  3. service crash                  -> local slot/job state resumes on restart;
  4. pause/resume and rollback      -> released slots settle, quota restored;
  7. mid-flight retarget            -> same-total new target replaces the old
     one; the floating handover settles first, unsurrendered moves recompute,
     coordinator + recipient restarts resume convergence to the last target,
     and the per-target job intake cap is verified.

Everything runs against the live HTTP APIs. Total wall time stays inside the
required 80s budget (measured ~40-50s on the development machine).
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
    last = None
    for _ in range(10):
        p = subprocess.Popen(cmd, cwd=ROOT, stdout=log_fh, stderr=subprocess.STDOUT)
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


def owners_of(st: dict) -> dict:
    return {s["name"]: s["actual_quota"] for s in st["services"]}


def reset_quota(client: CoordinatorClient, assignment: dict,
                expect_local: dict, timeout: float = 12.0) -> None:
    """Reset release state, assign quota and wait for slot-identity reconciliation.

    Count equality alone is insufficient: a previous scenario can end with the
    same per-service counts but different slot ids (reset mints fresh ids).
    Wait until every service's *set of local slot ids* equals the coordinator's
    authoritative ownership, so later jobs bind to slots the coordinator knows.
    """
    client.reset()
    client.assign_quota(assignment)
    deadline = time.time() + timeout
    last_local = {}
    while time.time() < deadline:
        coord = client.status()
        expected_sets: dict[str, set[str]] = {name: set() for name, _ in SERVICES}
        for sl in coord.get("slots", []):
            expected_sets.setdefault(sl["owner"], set()).add(sl["slot_id"])
        last_local = {}
        converged = True
        for name, port in SERVICES:
            st = svc_status(port)
            last_local[name] = st
            local_ids = {s["slot_id"] for s in st.get("slots", [])}
            if st["actual_quota"] != expect_local.get(name) or \
                    local_ids != expected_sets.get(name, set()):
                converged = False
        if converged:
            return
        time.sleep(0.3)
    detail = {n: (s["actual_quota"], sorted(x["slot_id"] for x in s.get("slots", [])))
              for n, s in last_local.items()}
    raise AssertionError(
        f"services never reconciled slot identities to {expect_local}; last={detail}")


# --------------------------------------------- 7. mid-flight target change
RETARGET_TARGET = {"svc-a": 3, "svc-b": 5, "svc-c": 4}
RETARGET_VERSION = "v2026.12-retarget"


def _wait_predicate(predicate, timeout: float = 10.0, interval: float = 0.2):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last


def section_retarget(client: CoordinatorClient) -> None:
    """Change the target while a handover is in flight, then restart both nodes.

    Shape of the deterministic run (cluster total always 12):
      * old plan a->b x3 on top of {a:6,b:4,c:2}; 5 of a's slots are held by
        60s jobs so only one idle slot moves first (1 transfer done);
      * svc-b is killed before the second transfer is surrendered, so that
        transfer becomes a genuine floating IN_FLIGHT slot that retarget must
        carry over and settle first; the third old unit stays PENDING and is
        recomputed away;
      * the operator submits the same-total new target {a:3,b:5,c:4} via the
        ordinary ``quota`` CLI (a JSON file with a version);
      * coordinator is killed/restarted (target + floating handover persist),
        and svc-b is restarted (its long job survives; it claims the slot);
      * the recomputed a->c / b->c moves wait on a's busy jobs, then converge
        to the NEW target; finally the target admission cap is verified.
    """
    section("7. mid-flight retarget: new target wins; in-flight settles; restarts converge")
    reset_quota(client, {"svc-a": 6, "svc-b": 4, "svc-c": 2},
                {"svc-a": 6, "svc-b": 4, "svc-c": 2})

    held_a = [svc_job(8201, duration=60.0) for _ in range(5)]  # 5 of 6 a slots busy
    b_job = svc_job(8202, duration=60.0)                      # survives b restart

    client.submit_release("v2026.12-retarget-old", [
        [{"from": "svc-a", "to": "svc-b", "amount": 3}],
    ])

    # exactly one old unit can settle: the single idle slot on svc-a
    _wait_predicate(lambda: sum(b["done"] for b in client.status()["batches"]) >= 1,
                    timeout=10)
    mid = client.status()
    done_before = sum(b["done"] for b in mid["batches"])
    check("old plan settled exactly one unit before retarget", done_before == 1,
          f"done={done_before}")

    # Stop the recipient: the next surrendered slot stays floating and cannot
    # be claimed until the executor is restarted later.
    stop("svc-b", hard=True)
    time.sleep(0.5)
    check("svc-b stopped to pin the in-flight claim",
          procs["svc-b"].poll() is not None)

    # free one held a slot -> the blocked second transfer surrenders it and
    # becomes IN_FLIGHT (floating, destined to the offline svc-b)
    request("POST", "http://127.0.0.1:8201/jobs/complete",
            {"job_id": held_a[0]["job_id"]}, timeout=3)
    mid = _wait_predicate(lambda: client.status()
                          if len(client.status()["floating_slots"]) == 1 else None,
                          timeout=10)
    check("one slot is floating (in_flight) at retarget time",
          mid is not None and len(mid["floating_slots"]) == 1,
          str(mid["floating_slots"] if mid else None))
    floating_t = next(t for t in mid["in_flight"] if t["state"] == "in_flight")
    preserved_id = floating_t["transfer_id"]
    preserved_slot = floating_t["slot_id"]
    pending_old_ids = {t["transfer_id"] for t in mid["transfers"]
                       if t["state"] == "pending"}
    check("one old unit is still pending and will be recomputed",
          len(pending_old_ids) == 1,
          str([(t["transfer_id"][:12], t["state"]) for t in mid["transfers"]]))
    check("floating handover is svc-a -> svc-b",
          floating_t["donor"] == "svc-a" and floating_t["recipient"] == "svc-b")
    owned_sum = sum(s["actual_quota"] for s in mid["services"])
    check("slot accounting owned + floating = total 12",
          owned_sum + len(mid["floating_slots"]) == 12
          and mid["total_quota"] == 12,
          f"owned={owned_sum} floating={len(mid['floating_slots'])} total={mid['total_quota']}")

    # ---- submit the new target through the ordinary operator quota CLI ----
    target_file = os.path.join(ROOT, "data", "retarget_target.json")
    run = subprocess.run(
        [PYTHON, "-m", "quota_relay.cli", "--url", COORD_URL,
         "quota", target_file],
        cwd=ROOT, capture_output=True, text=True, timeout=15,
    )
    ret: dict = {}
    cli_ok = run.returncode == 0
    if cli_ok:
        try:
            ret = json.loads(run.stdout)
        except json.JSONDecodeError:
            cli_ok = False
    check("'cli quota new-target.json' retargets a live release",
          cli_ok and ret.get("retargeted") is True,
          (run.stderr.strip() or run.stdout.strip())[:300])
    check("retarget keeps total 12, carries 1 in-flight, replans 2 moves",
          ret.get("total") == 12 and ret.get("preserved") == 1
          and ret.get("replanned") == 2 and ret.get("target") == RETARGET_TARGET,
          str(ret))

    st = client.status()
    check("coordinator state now carries the NEW target vector",
          st["target"] == RETARGET_TARGET, str(st.get("target")))
    check("release version switched to the last target version",
          st["release"]["version"] == RETARGET_VERSION,
          st["release"]["version"])
    new_pairs = sorted((t["donor"], t["recipient"])
                       for t in st["transfers"] if t["transfer_id"] != preserved_id)
    check("unsurrendered moves recomputed as a->c and b->c",
          new_pairs == sorted([("svc-a", "svc-c"), ("svc-b", "svc-c")]),
          str(new_pairs))
    kept = next(t for t in st["transfers"] if t["transfer_id"] == preserved_id)
    check("carried handover keeps its transfer id and floating slot",
          kept["state"] == "in_flight" and kept["slot_id"] == preserved_slot)
    check("old pending unit was discarded by the replan",
          all(t["transfer_id"] not in pending_old_ids for t in st["transfers"]))
    check("global at-most-one-floating invariant holds after retarget",
          len(st["floating_slots"]) <= 1)
    check("retarget event appended to the event stream",
          any(e["kind"] == "retarget_submit" for e in client.events(100)))

    # online services already learn the target via /sync; the upscale side
    # must be capped by the slots it actually owns (2), not by target (4)
    c_local = _wait_predicate(lambda: svc_status(8203)
                              if svc_status(8203).get("target_quota") == 4 else None,
                              timeout=5)
    check("upscale svc-c learned target 4", c_local is not None,
          str(c_local.get("target_quota") if c_local else None))
    check("upscale side cannot use slots not yet delivered (actual=2, available=2)",
          c_local is not None and c_local["actual_quota"] == 2
          and c_local["available_for_jobs"] == 2,
          f"actual={c_local['actual_quota']} avail={c_local['available_for_jobs']}")
    check("svc-a learned the new target 3",
          svc_status(8201).get("target_quota") == 3)

    # ---- coordinator restart: last target and the floating handover persist ----
    stop("coordinator", hard=True)
    time.sleep(0.5)
    check("coordinator process is down", procs["coordinator"].poll() is not None)
    offline_job = svc_job(8203, duration=0.8)  # services keep working locally
    time.sleep(1.3)
    c_jobs = request("GET", "http://127.0.0.1:8203/jobs", timeout=3)
    check("work still completes locally across the coordinator restart",
          any(j["job_id"] == offline_job["job_id"] and j["state"] == "done"
              for j in c_jobs))
    start_coordinator()
    if not wait_for(f"{COORD_URL}/status", timeout=10):
        raise RuntimeError("coordinator did not restart during retarget section")
    time.sleep(1.0)  # let the services re-register / re-sync
    st = client.status()
    check("coordinator resumes convergence toward the LAST target",
          st["release_state"] == "active" and st["target"] == RETARGET_TARGET
          and st["release"]["version"] == RETARGET_VERSION,
          f"state={st['release_state']} target={st.get('target')} "
          f"version={st['release']['version']}")
    kept = next(t for t in st["transfers"] if t["transfer_id"] == preserved_id)
    check("carried in-flight handover survived the coordinator restart",
          kept["state"] == "in_flight" and kept["slot_id"] == preserved_slot)
    check("exactly one floating slot remains after coordinator restart",
          len(st["floating_slots"]) == 1)

    # ---- executor restart: persisted job + claim of the held slot ----
    start_service("svc-b", 8202)
    b_local = None
    deadline = time.time() + 12
    while time.time() < deadline:
        b_local = svc_status(8202)
        if b_local.get("target_quota") == 5 and b_local["actual_quota"] == 6:
            break
        time.sleep(0.25)
    check("restarted svc-b restored 6 slots and learned target 5",
          b_local is not None and b_local.get("target_quota") == 5
          and b_local["actual_quota"] == 6,
          str({k: (b_local or {}).get(k)
               for k in ("actual_quota", "target_quota", "active_jobs")}))
    check("svc-b unfinished long job survived the executor restart",
          b_local is not None and b_local["active_jobs"] >= 1)
    b_jobs = request("GET", "http://127.0.0.1:8202/jobs", timeout=3)
    check("restored svc-b job is still active and can finish later",
          any(j["job_id"] == b_job["job_id"] and j["state"] == "active"
              for j in b_jobs))
    deadline = time.time() + 10
    preserved_done = False
    while time.time() < deadline:
        st = client.status()
        p = next(t for t in st["transfers"] if t["transfer_id"] == preserved_id)
        if p["state"] == "done":
            preserved_done = True
            break
        time.sleep(0.2)
    check("carried floating slot is claimed and settled by restarted svc-b",
          preserved_done)

    # The recomputed a->c move is issued next but svc-a still has 4 busy
    # slots: running jobs keep their slots and the handover waits.
    st = client.status()
    n1_id = next(t["transfer_id"] for t in st["transfers"]
                 if t["donor"] == "svc-a" and t["recipient"] == "svc-c")
    n1_state = None
    deadline = time.time() + 6
    while time.time() < deadline:
        n1_state = next(t["state"] for t in client.status()["transfers"]
                        if t["transfer_id"] == n1_id)
        if n1_state == "releasing":
            break
        time.sleep(0.2)
    check("recomputed a->c move stays releasing while a's jobs run",
          n1_state == "releasing", str(n1_state))
    wait_owners(client, {"svc-a": 4, "svc-b": 6, "svc-c": 2}, timeout=5)
    check("ownership unchanged while donor jobs are busy",
          owners_of(client.status()) == {"svc-a": 4, "svc-b": 6, "svc-c": 2},
          str(owners_of(client.status())))

    # Jobs finish (manual completion stands in for their deadline expiring):
    # freed idle slots are handed over and the new plan converges.
    for job in request("GET", "http://127.0.0.1:8201/jobs", timeout=3):
        if job["state"] == "active":
            request("POST", "http://127.0.0.1:8201/jobs/complete",
                    {"job_id": job["job_id"]}, timeout=3)
    st = wait_state(client, ("completed",), timeout=25)
    final = owners_of(st)
    check("retarget converges to the NEW target after both restarts",
          st["release_state"] == "completed" and final == RETARGET_TARGET,
          str(final))
    check("cluster total preserved through retarget", sum(final.values()) == 12)
    check("no floating or in-flight handover remains",
          st["floating_slots"] == [] and st["in_flight"] == [])
    done_kept = next(t for t in st["transfers"] if t["transfer_id"] == preserved_id)
    check("carried handover is recorded done in the final plan",
          done_kept["state"] == "done")

    # every executor holds the last target locally
    for name, port in SERVICES:
        local = svc_status(port)
        check(f"{name} local target matches last target {RETARGET_TARGET[name]}",
              local.get("target_quota") == RETARGET_TARGET[name],
              f"target={local.get('target_quota')} actual={local['actual_quota']}")

    # the job that survived svc-b's restart finishes normally
    request("POST", "http://127.0.0.1:8202/jobs/complete",
            {"job_id": b_job["job_id"]}, timeout=3)
    b_jobs = request("GET", "http://127.0.0.1:8202/jobs", timeout=3)
    check("svc-b's restart-surviving job completes normally",
          any(j["job_id"] == b_job["job_id"] and j["state"] == "done"
              for j in b_jobs))

    # intake gate at the target: svc-a ends with exactly 3 owned idle slots;
    # three jobs fill it to the target and the fourth is rejected 429
    a_st = svc_status(8201)
    check("svc-a admission capacity equals target at convergence",
          a_st["actual_quota"] == 3 and a_st["available_for_jobs"] == 3,
          f"actual={a_st['actual_quota']} avail={a_st['available_for_jobs']}")
    for _ in range(3):
        svc_job(8201, duration=30.0)
    a_st = svc_status(8201)
    check("three jobs bring svc-a to its target (occupied=3, available=0)",
          a_st["occupied"] == 3 and a_st["available_for_jobs"] == 0,
          f"occupied={a_st['occupied']} avail={a_st['available_for_jobs']}")
    rejected_status = None
    try:
        svc_job(8201, duration=30.0)
    except ApiError as exc:
        rejected_status = exc.status
    check("fourth job rejected with 429 once the target is reached",
          rejected_status == 429, f"status={rejected_status}")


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
    section("4. kill and restart svc-b: its slots, jobs and handovers resume")
    before = svc_status(8202)
    stop("svc-b", hard=True)
    time.sleep(0.5)
    check("svc-b process is down", procs["svc-b"].poll() is not None)
    start_service("svc-b", 8202)
    time.sleep(2.0)
    after = svc_status(8202)
    check("svc-b restored actual quota from local db",
          after["actual_quota"] == before["actual_quota"],
          f"{before['actual_quota']} -> {after['actual_quota']}")
    check("svc-b job counts survived restart",
          after["active_jobs"] + after["done_jobs"]
          == before["active_jobs"] + before["done_jobs"])
    check("svc-b re-registered and is online",
          next(s for s in client.status()["services"]
               if s["name"] == "svc-b")["online"])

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
    for job in request("GET", "http://127.0.0.1:8201/jobs"):
        if job["state"] == "active":
            request("POST", "http://127.0.0.1:8201/jobs/complete",
                    {"job_id": job["job_id"]})
    client.resume()
    st = wait_state(client, ("completed",), timeout=25)
    final = owners_of(st)
    check("release completes after resume", st["release_state"] == "completed")
    check("post-resume quota svc-a=2 svc-b=6 svc-c=4",
          final == {"svc-a": 2, "svc-b": 6, "svc-c": 4}, str(final))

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

    # --------------------------------------------- 7. mid-flight retarget
    section_retarget(client)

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
