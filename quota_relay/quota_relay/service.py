"""Execution-service process.

Runs two lightweight loops in background threads:
  * syncer  - registers with the coordinator, pulls handover directives,
              surrenders/claims slots; tolerates coordinator downtime;
  * ticker  - auto-completes jobs whose duration elapsed.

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

SYNC_INTERVAL = 0.25


class ServiceNode:
    def __init__(self, name: str, db_path: str, coordinator_url: str,
                 host: str = "127.0.0.1", port: int = 0):
        self.name = name
        self.coordinator_url = coordinator_url.rstrip("/")
        self.store = ServiceStore(db_path, name, self.coordinator_url)
        self.host = host
        self._stop = threading.Event()
        self.server = HttpServer(host, port, {
            ("GET", "/status"): lambda p: self.store.status(),
            ("GET", "/jobs"): lambda p: self.store.list_jobs(),
            ("POST", "/jobs"): self._submit_job,
            ("POST", "/jobs/complete"): self._complete_job,
        })
        self.port = self.server.port
        self.base_url = f"http://{host}:{self.port}"
        self._syncer = threading.Thread(target=self._sync_loop, name="syncer", daemon=True)
        self._ticker = threading.Thread(target=self._tick_loop, name="ticker", daemon=True)

    # -------------------------------------------------------------- HTTP API
    def _submit_job(self, p: dict) -> dict:
        duration = float((p or {}).get("duration", 3.0))
        return self.store.accept_job(duration)

    def _complete_job(self, p: dict) -> dict:
        return self.store.complete_job(p["job_id"])

    # --------------------------------------------------------- background loops
    def _tick_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.store.tick()
            except Exception as exc:
                print(f"[{self.name}] tick error: {exc}")
            self._stop.wait(SYNC_INTERVAL)

    def _sync_loop(self) -> None:
        registered = False
        while not self._stop.is_set():
            try:
                if not registered:
                    request("POST", f"{self.coordinator_url}/register",
                            {"name": self.name, "base_url": self.base_url})
                    registered = True
                    print(f"[{self.name}] registered with coordinator")
                self._sync_once()
            except ApiError as exc:
                # Only a 404 on the /sync heartbeat means the coordinator does
                # not know us (restarted against a fresh db). Business 404s from
                # /release and /claim are handled inside _sync_once and never
                # reach here.
                if exc.status == 404 and exc.url.endswith("/sync"):
                    print(f"[{self.name}] unknown to coordinator, re-registering")
                    registered = False
                else:
                    print(f"[{self.name}] sync rejected {exc.url} "
                          f"({exc.status}): {exc.message}")
            except Exception as exc:
                # connection refused / timeout: coordinator down or restarting;
                # keep serving jobs from local state and retry with backoff
                print(f"[{self.name}] coordinator unreachable ({type(exc).__name__}), "
                      "working from local state")
                self._stop.wait(0.8)
                continue
            self._stop.wait(SYNC_INTERVAL)

    def _sync_once(self) -> None:
        data = request("POST", f"{self.coordinator_url}/sync",
                       {"name": self.name}, timeout=3.0)

        # 1) reconcile owned slots against the coordinator's authoritative set.
        #    Slots tied to any unfinished local directive are kept even if the
        #    coordinator has already taken ownership (in-flight handover) or has
        #    not yet applied our claim ack. The reserved-set is computed from
        #    both kinds so a locally acquired claim slot is never reaped before
        #    the coordinator confirms it.
        locked = {
            r["slot_id"] for r in
            self.store.pending_directives("release")
            + self.store.pending_directives("claim")
            if r["slot_id"]
        }
        self.store.reconcile_owned_slots(
            set(data.get("granted_slots", [])), locked)

        # 2) persist directives from the coordinator (idempotent)
        for rel in data.get("releases", []):
            self.store.upsert_directive(
                "release", rel["transfer_id"],
                {"recipient": rel["recipient"], "amount": rel["amount"]})
        for cl in data.get("claims", []):
            self.store.upsert_directive(
                "claim", cl["transfer_id"], {"slot_id": cl["slot_id"]})

        # 2b) retire directives the coordinator already considers settled
        #     (e.g. ack that was lost, or state after a service restart)
        for transfer_id in data.get("settled", []):
            self.store.mark_directive(transfer_id, "done")

        # 3) claims first: a freed slot is handed over with priority
        for d in self.store.pending_directives("claim"):
            payload = self.store.directive_payload(d["transfer_id"])
            slot_id = payload["slot_id"]
            self.store.accept_claimed_slot(d["transfer_id"], slot_id)
            try:
                request("POST", f"{self.coordinator_url}/claim",
                        {"service": self.name, "transfer_id": d["transfer_id"],
                         "slot_id": slot_id}, timeout=3.0)
            except ApiError as exc:
                self._handle_ack_error("claim", d["transfer_id"], exc)
            else:
                # only retire the directive once the coordinator confirms the
                # slot is ours; if the response was lost, the next sync sees the
                # transfer still in flight and retries this idempotent claim
                self.store.claim_confirmed(d["transfer_id"])

        # 4) releases: only idle slots can be surrendered
        for d in self.store.pending_directives("release"):
            slot_id = self.store.surrender_one(d["transfer_id"])
            if slot_id is None:
                continue  # all slots busy; retry on next tick
            try:
                request("POST", f"{self.coordinator_url}/release",
                        {"service": self.name, "transfer_id": d["transfer_id"],
                         "slot_id": slot_id}, timeout=3.0)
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

    # ------------------------------------------------------------ lifecycle
    def serve(self) -> None:
        self.server.start()
        self._syncer.start()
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
