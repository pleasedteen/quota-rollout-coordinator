"""Execution-service process.

Instead of polling on a fixed interval, the service reacts to wakeups:

  * watcher - holds a long-poll ``/sync`` to the coordinator. The coordinator
              keeps the request open until something changes (or the ~6 s
              long-poll timeout elapses), so a stable, idle link costs at
              most 2 requests per 10 s in both directions;
  * worker  - event-driven handover actuator. It is woken by the watcher
              (new/changed directives) and by local events (a job finished
              and freed a slot), then surrenders idle slots / claims floating
              ones at once — well inside the 1 s surrender-latency budget;
  * ticker  - auto-completes jobs whose duration elapsed. Purely local: it
              never talks to the coordinator.

Job intake only needs the local SQLite database, which is why services keep
accepting and finishing work while the release link is broken.
"""
from __future__ import annotations

import argparse
import signal
import threading
import time

from .httputil import ApiError, HttpServer, request
from .service_store import ServiceStore

# Must match the coordinator's long-poll hold time.
LONG_POLL_TIMEOUT = 6.0
SYNC_TIMEOUT = LONG_POLL_TIMEOUT + 5.0  # client timeout > server hold time
RETRY_DELAY = 0.8    # pause before re-registering/re-syncing after an error
TICK_INTERVAL = 0.2  # local job-expiry granularity (no network traffic)
WORK_BACKSTOP = 2.0  # safety-net wakeup for the worker; costs no requests


class ServiceNode:
    def __init__(self, name: str, db_path: str, coordinator_url: str,
                 host: str = "127.0.0.1", port: int = 0):
        self.name = name
        self.coordinator_url = coordinator_url.rstrip("/")
        self.store = ServiceStore(db_path, name, self.coordinator_url)
        self.host = host
        self._stop = threading.Event()
        self._work_event = threading.Event()
        self.server = HttpServer(host, port, {
            ("GET", "/status"): lambda p: self.store.status(),
            ("GET", "/jobs"): lambda p: self.store.list_jobs(),
            ("POST", "/jobs"): self._submit_job,
            ("POST", "/jobs/complete"): self._complete_job,
        })
        self.port = self.server.port
        self.base_url = f"http://{host}:{self.port}"
        self._watcher = threading.Thread(target=self._watch_loop, name="watcher", daemon=True)
        self._worker = threading.Thread(target=self._work_loop, name="worker", daemon=True)
        self._ticker = threading.Thread(target=self._tick_loop, name="ticker", daemon=True)

    # -------------------------------------------------------------- HTTP API
    def _submit_job(self, p: dict) -> dict:
        duration = float((p or {}).get("duration", 3.0))
        return self.store.accept_job(duration)

    def _complete_job(self, p: dict) -> dict:
        result = self.store.complete_job(p["job_id"])
        # a freed slot may unblock a pending surrender: wake the worker now
        self._work_event.set()
        return result

    # ---------------------------------------------------- watcher: long-poll
    def _watch_loop(self) -> None:
        last_seq = None
        registered = False
        while not self._stop.is_set():
            try:
                if not registered:
                    request("POST", f"{self.coordinator_url}/register",
                            {"name": self.name, "base_url": self.base_url},
                            timeout=3.0)
                    registered = True
                    print(f"[{self.name}] registered with coordinator")
                data = request("POST", f"{self.coordinator_url}/sync",
                               {"name": self.name, "since": last_seq},
                               timeout=SYNC_TIMEOUT)
                last_seq = data.get("seq")
                self._apply_sync(data)
                self._work_event.set()
            except ApiError as exc:
                # Only a 404 on the /sync long-poll means the coordinator does
                # not know us (restarted against a fresh db). Business 404s
                # from /release and /claim are handled in the worker.
                if exc.status == 404 and exc.url.endswith("/sync"):
                    print(f"[{self.name}] unknown to coordinator, re-registering")
                    registered = False
                else:
                    print(f"[{self.name}] sync rejected ({exc.status}): {exc.message}")
                last_seq = None  # force a full snapshot on the next sync
                self._stop.wait(RETRY_DELAY)
            except Exception as exc:
                # connection refused / reset / timeout: coordinator down or
                # restarting; keep serving jobs from local state and retry
                print(f"[{self.name}] coordinator unreachable ({type(exc).__name__}), "
                      "working from local state")
                last_seq = None
                self._stop.wait(RETRY_DELAY)

    def _apply_sync(self, data: dict) -> None:
        # 1) reconcile owned slots against the coordinator's authoritative set;
        #    slots tied to unsettled directives are held out automatically
        self.store.reconcile_owned_slots(set(data.get("granted_slots", [])))

        # 2) persist directives from the coordinator (idempotent; reopens
        #    directives whose acknowledgement was lost)
        for rel in data.get("releases", []):
            self.store.upsert_directive(
                "release", rel["transfer_id"],
                {"recipient": rel["recipient"], "amount": rel["amount"]})
        for cl in data.get("claims", []):
            self.store.upsert_directive(
                "claim", cl["transfer_id"], {"slot_id": cl["slot_id"]})

        # 3) retire directives the coordinator already considers settled
        #    (e.g. ack that was lost, or state after a service restart)
        for transfer_id in data.get("settled", []):
            self.store.mark_directive(transfer_id, "done")

    # --------------------------------------------- worker: handover actuator
    def _work_loop(self) -> None:
        while not self._stop.is_set():
            self._work_event.wait(WORK_BACKSTOP)
            self._work_event.clear()
            if self._stop.is_set():
                break
            try:
                self._do_handovers()
            except Exception as exc:
                # coordinator went away mid-handover; the watcher wakes us
                # again as soon as the link is back
                print(f"[{self.name}] handover interrupted ({type(exc).__name__}), "
                      "will retry when the link is back")

    def _do_handovers(self) -> None:
        # claims first: a freed slot is handed over with priority
        for d in self.store.pending_directives("claim"):
            payload = self.store.directive_payload(d["transfer_id"])
            slot_id = payload["slot_id"]
            if d["state"] == "pending":
                self.store.accept_claimed_slot(d["transfer_id"], slot_id)
            try:
                request("POST", f"{self.coordinator_url}/claim",
                        {"service": self.name, "transfer_id": d["transfer_id"],
                         "slot_id": slot_id}, timeout=3.0)
                self.store.mark_directive(d["transfer_id"], "done")
            except ApiError as exc:
                self._handle_ack_error("claim", d["transfer_id"], exc)

        # releases: only idle slots can be surrendered
        for d in self.store.pending_directives("release"):
            slot_id = self.store.surrender_one(d["transfer_id"])
            if slot_id is None:
                continue  # all slots busy; ticker/completion will re-wake us
            try:
                request("POST", f"{self.coordinator_url}/release",
                        {"service": self.name, "transfer_id": d["transfer_id"],
                         "slot_id": slot_id}, timeout=3.0)
                self.store.mark_directive(d["transfer_id"], "done")
            except ApiError as exc:
                self._handle_ack_error("release", d["transfer_id"], exc)

    def _handle_ack_error(self, kind: str, transfer_id: str, exc: ApiError) -> None:
        """Decide what a failed handover acknowledgement means locally.

        * 404 unknown transfer  -> the coordinator reset/no longer tracks it;
          retire the local directive and let slot reconciliation fix ownership.
        * 409 state conflict    -> the coordinator already advanced the transfer;
          keep the directive until its next sync reports it as settled.
        """
        if exc.status == 404:
            print(f"[{self.name}] {kind} {transfer_id} unknown to coordinator "
                  "(reset?); retiring local directive")
            self.store.mark_directive(transfer_id, "done")
        elif exc.status == 409:
            print(f"[{self.name}] {kind} ack conflict: {exc.message}")
        else:
            raise exc

    # ------------------------------------------------------ ticker: job expiry
    def _tick_loop(self) -> None:
        while not self._stop.is_set():
            try:
                if self.store.tick() > 0:
                    # a finished job freed a slot: maybe a pending surrender
                    # can now start — wake the worker immediately
                    self._work_event.set()
            except Exception as exc:
                print(f"[{self.name}] tick error: {exc}")
            self._stop.wait(TICK_INTERVAL)

    # ------------------------------------------------------------ lifecycle
    def serve(self) -> None:
        self.server.start()
        self._watcher.start()
        self._worker.start()
        self._ticker.start()
        print(f"[service:{self.name}] listening on {self.base_url} "
              f"(coordinator={self.coordinator_url})")
        stop = {"flag": False}

        def _shutdown(*_):
            stop["flag"] = True

        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
        try:
            while not stop["flag"]:
                time.sleep(0.2)
        finally:
            self._stop.set()
            self._work_event.set()
            self.server.stop()
            self.store.close()
            print(f"[service:{self.name}] stopped")


def main() -> None:
    ap = argparse.ArgumentParser(description="Quota execution service")
    ap.add_argument("--name", required=True)
    ap.add_argument("--db", required=True)
    ap.add_argument("--coordinator", default="http://127.0.0.1:8100")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0)
    args = ap.parse_args()
    ServiceNode(args.name, args.db, args.coordinator, args.host, args.port).serve()


if __name__ == "__main__":
    main()
