"""Coordinator process: HTTP API in front of CoordinatorStore."""
from __future__ import annotations

import argparse
import signal
import threading
import time

from .coordinator_store import CoordinatorStore
from .httputil import HttpServer


class CoordinatorNode:
    def __init__(self, db_path: str, host: str = "127.0.0.1", port: int = 8100):
        self.store = CoordinatorStore(db_path)
        self.host, self.port = host, port
        # Per-service background-request counters. The coordinator never
        # initiates requests towards services, so these counts are the full
        # both-directions traffic of each service<->coordinator pair.
        self._stats_lock = threading.Lock()
        self._request_counts: dict[str, dict[str, int]] = {}
        self.server = HttpServer(host, port, {
            ("POST", "/register"): self._register,
            ("POST", "/sync"): self._sync,
            ("POST", "/release"): self._release,
            ("POST", "/claim"): self._claim,
            ("GET", "/status"): lambda p: self.store.status(),
            ("GET", "/events"): lambda p: self.store.events(int(p.get("limit", 50))),
            ("GET", "/admin/request_stats"): lambda p: self.request_stats(),
            # operator / CLI routes
            ("POST", "/admin/quota"): lambda p: self.store.assign_initial_quota(p["assignment"]),
            ("POST", "/admin/reset"): lambda p: self.store.reset(),
            ("POST", "/admin/release"): lambda p: self.store.submit_release(
                p["version"], p["batches"]),
            ("POST", "/admin/pause"): lambda p: self.store.pause(),
            ("POST", "/admin/resume"): lambda p: self.store.resume(),
            ("POST", "/admin/rollback"): lambda p: self.store.rollback(),
        })

    # ------------------------------------------------------------ request stats
    def _count(self, service: str, path: str) -> None:
        with self._stats_lock:
            per = self._request_counts.setdefault(service, {})
            per[path] = per.get(path, 0) + 1

    def request_stats(self) -> dict:
        with self._stats_lock:
            per_service = {s: dict(paths) for s, paths in self._request_counts.items()}
        return {
            "per_service": per_service,
            "totals": {s: sum(paths.values()) for s, paths in per_service.items()},
        }

    # -------------------------------------------------------------- API routes
    def _register(self, p: dict) -> dict:
        self._count(p["name"], "/register")
        return self.store.register(p["name"], p["base_url"])

    def _sync(self, p: dict) -> dict:
        self._count(p["name"], "/sync")
        return self.store.pull_directives(p["name"], since=p.get("since"))

    def _release(self, p: dict) -> dict:
        self._count(p["service"], "/release")
        return self.store.release_slot(p["service"], p["transfer_id"], p["slot_id"])

    def _claim(self, p: dict) -> dict:
        self._count(p["service"], "/claim")
        return self.store.claim_slot(p["service"], p["transfer_id"], p["slot_id"])

    def serve(self) -> None:
        self.server.start()
        print(f"[coordinator] listening on http://{self.host}:{self.server.port}")
        stop = {"flag": False}

        def _shutdown(*_):
            stop["flag"] = True

        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
        try:
            while not stop["flag"]:
                time.sleep(0.2)
        finally:
            self.server.stop()
            self.store.close()
            print("[coordinator] stopped")


def main() -> None:
    ap = argparse.ArgumentParser(description="Quota release coordinator")
    ap.add_argument("--db", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8100)
    args = ap.parse_args()
    CoordinatorNode(args.db, args.host, args.port).serve()


if __name__ == "__main__":
    main()
