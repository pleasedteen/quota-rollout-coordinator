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
from typing import Any, Callable, Optional

from .httputil import ApiError, HttpServer, request
from .service_store import ServiceStore

SYNC_INTERVAL = 0.25

# (method, url, payload, timeout) -> decoded JSON payload
Transport = Callable[[str, str, Optional[dict], float], Any]


def _http_transport(method: str, url: str, payload: Optional[dict],
                    timeout: float) -> Any:
    return request(method, url, payload, timeout=timeout)


class SyncAgent:
    """Service-side release reconciliation, independent of the HTTP server.

    Owns the whole "pull directives, reconcile slots, claim/release" loop. The
    transport is injectable so the same logic can run fully offline against an
    in-process coordinator (used by ``scripts/recovery_check.py``) without
    opening a socket. A transport returns the JSON payload or raises
    :class:`~quota_relay.httputil.ApiError` for HTTP status errors;
    ``ConnectionError`` means the link dropped.
    """

    def __init__(self, name: str, store: ServiceStore, coordinator_url: str,
                 transport: Transport):
        self.name = name
        self.store = store
        self.coordinator_url = coordinator_url.rstrip("/")
        self._transport = transport

    def sync_once(self) -> None:
        data = self._transport(
            "POST", f"{self.coordinator_url}/sync", {"name": self.name}, 3.0)
        self.apply_sync(data)

    # ------------------------------------------------------- testable core
    def apply_sync(self, data: dict) -> None:
        """Apply one coordinator sync payload to local state.

        Order is deliberate: reconcile against the authoritative set, then
        refresh open directives, then settle, then claim (priority), then
        surrender.

        Every local slot mutation is idempotent and driven by the coordinator's
        authoritative view, so a lost request, a lost receipt, or a crash at any
        single write is repaired by the next sync rather than double-booked.
        """
        store = self.store

        # 1) reconcile owned slots against the authoritative set. Slots already
        #    surrendered for an open transfer are protected and are never re-added;
        #    this is what stops a stale/old ownership view from putting a given-up
        #    slot back into the donor's job pool.
        store.reconcile(set(data.get("granted_slots", [])),
                        store.protected_slot_ids())

        # 2) persist directives from the coordinator (idempotent). A directive
        #    that already finished is never reopened.
        for rel in data.get("releases", []):
            store.upsert_directive(
                "release", rel["transfer_id"],
                {"recipient": rel["recipient"], "amount": rel["amount"]})
        for cl in data.get("claims", []):
            store.upsert_directive(
                "claim", cl["transfer_id"], {"slot_id": cl["slot_id"]})

        # 3) retire directives the coordinator already considers settled
        #    (e.g. the ack was lost, or local state is behind after a restart).
        for transfer_id in data.get("settled", []):
            store.mark_directive(transfer_id, "done")

        # 4) claims first: a freed slot is handed over with priority. The local
        #    slot is added before the ack; if the ack is lost the directive
        #    stays open and this step re-runs idempotently next sync.
        for d in store.pending_directives("claim"):
            payload = store.directive_payload(d["transfer_id"])
            slot_id = payload["slot_id"]
            store.accept_claimed_slot(d["transfer_id"], slot_id)
            try:
                self._transport(
                    "POST", f"{self.coordinator_url}/claim",
                    {"service": self.name, "transfer_id": d["transfer_id"],
                     "slot_id": slot_id}, 3.0)
                store.ack_claim(d["transfer_id"], slot_id)
            except ApiError as exc:
                self._handle_ack_error("claim", d["transfer_id"], exc)
            except ConnectionError as exc:
                print(f"[{self.name}] claim ack lost for {d['transfer_id']}: {exc}")

        # 5) releases: only idle slots can be surrendered
        for d in store.pending_directives("release"):
            slot_id = store.surrender_one(d["transfer_id"])
            if slot_id is None:
                continue  # all slots busy; retry on next tick
            try:
                self._transport(
                    "POST", f"{self.coordinator_url}/release",
                    {"service": self.name, "transfer_id": d["transfer_id"],
                     "slot_id": slot_id}, 3.0)
            except ApiError as exc:
                self._handle_ack_error("release", d["transfer_id"], exc)
            except ConnectionError as exc:
                print(f"[{self.name}] release ack lost for {d['transfer_id']}: {exc}")

    def _handle_ack_error(self, kind: str, transfer_id: str, exc: ApiError) -> None:
        """Decide what a failed handover acknowledgement means locally.

        * 404 unknown transfer -> the coordinator reset/no longer tracks it;
          retire the local directive and let slot reconciliation fix ownership.
        * 409 state conflict   -> the coordinator already advanced the transfer;
          keep the directive (it is already applied locally) until the next sync
          reports it settled.
        """
        if exc.status == 404:
            print(f"[{self.name}] {kind} {transfer_id} unknown to coordinator "
                  "(reset?); retiring local directive")
            self.store.retire_directive(transfer_id)
        elif exc.status == 409:
            print(f"[{self.name}] {kind} ack conflict: {exc.message}")
        else:
            raise exc


class ServiceNode:
    def __init__(self, name: str, db_path: str, coordinator_url: str,
                 host: str = "127.0.0.1", port: int = 0):
        self.name = name
        self.coordinator_url = coordinator_url.rstrip("/")
        self.store = ServiceStore(db_path, name, self.coordinator_url)
        self.agent = SyncAgent(name, self.store, self.coordinator_url,
                               _http_transport)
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
        self.agent.sync_once()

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
