"""Operator CLI and reusable client wrappers.

Usage examples:
  python -m quota_relay.cli status
  python -m quota_relay.cli quota data/initial_quota.json
  python -m quota_relay.cli quota data/retarget_target.json   # mid-flight retarget
  python -m quota_relay.cli retarget data/retarget_target.json # explicit alias
  python -m quota_relay.cli release data/release_plan.json
  python -m quota_relay.cli pause | resume | rollback
  python -m quota_relay.cli events
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any, Optional

from .httputil import ApiError, request


class CoordinatorClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8100"):
        self.base_url = base_url.rstrip("/")

    def call(self, method: str, path: str, payload: Optional[dict] = None) -> Any:
        return request(method, f"{self.base_url}{path}", payload)

    def status(self) -> dict:
        return self.call("GET", "/status")

    def events(self, limit: int = 30) -> list[dict]:
        return self.call("GET", f"/events?limit={limit}")

    def assign_quota(self, assignment: dict[str, int],
                     version: Optional[str] = None) -> dict:
        return self.call("POST", "/admin/quota",
                         {"assignment": assignment, "version": version})

    def retarget(self, assignment: dict[str, int],
                 version: Optional[str] = None) -> dict:
        """Mid-flight target change; the server routes the quota endpoint to
        the retarget state machine whenever a release is active/paused."""
        return self.assign_quota(assignment, version)

    def reset(self) -> dict:
        return self.call("POST", "/admin/reset")

    def submit_release(self, version: str, batches: list) -> dict:
        return self.call("POST", "/admin/release",
                         {"version": version, "batches": batches})

    def pause(self) -> dict:
        return self.call("POST", "/admin/pause")

    def resume(self) -> dict:
        return self.call("POST", "/admin/resume")

    def rollback(self) -> dict:
        return self.call("POST", "/admin/rollback")


def _print(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def render_status(st: dict) -> str:
    lines = []
    rel = st.get("release")
    lines.append("=" * 68)
    lines.append(f"release_state : {st['release_state']}"
                 + (f"  (version={rel['version']})" if rel else ""))
    lines.append(f"total_quota   : {st['total_quota']}")
    if st.get("target"):
        lines.append(f"target        : {json.dumps(st['target'], ensure_ascii=False)}")
    floating = st.get("floating_slots", [])
    lines.append(f"floating slots: {floating if floating else '-'} (max 1 by invariant)")
    lines.append("-" * 68)
    lines.append(f"{'service':<10}{'actual':>7}{'target':>7}{'online':>9}{'last_seen':>20}")
    for s in st["services"]:
        seen = time.strftime("%H:%M:%S", time.localtime(s["last_seen"])) \
            if s["last_seen"] else "-"
        target = s.get("target_quota")
        lines.append(f"{s['name']:<10}{s['actual_quota']:>7}"
                     f"{(target if target is not None else '-'):>7}"
                     f"{('yes' if s['online'] else 'NO'):>9}{seen:>20}")
    lines.append("-" * 68)
    if st["batches"]:
        lines.append("batches:")
        for b in st["batches"]:
            tag = " (rollback)" if b["is_rollback"] else ""
            lines.append(f"  batch {b['batch']}{tag}: {b['done']}/{b['total']} settled")
    lines.append("in-flight handovers:")
    if st["in_flight"]:
        for t in st["in_flight"]:
            lines.append(f"  {t['transfer_id']} {t['donor']} -> {t['recipient']} "
                         f"x{t['amount']} [{t['state']}] slot={t['slot_id']}")
    else:
        lines.append("  -")
    lines.append("=" * 68)
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description="Quota release operator CLI")
    ap.add_argument("--url", default="http://127.0.0.1:8100")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    sub.add_parser("events")
    p_q = sub.add_parser("quota", help="assign initial quota from JSON file; "
                                        "mid-release this submits a same-total retarget")
    p_q.add_argument("file")
    p_rt = sub.add_parser("retarget", help="submit a mid-flight new target JSON file "
                                            "(same total; alias of quota during a release)")
    p_rt.add_argument("file")
    p_r = sub.add_parser("release", help="submit a versioned release plan JSON file")
    p_r.add_argument("file")
    sub.add_parser("pause")
    sub.add_parser("resume")
    sub.add_parser("rollback")
    args = ap.parse_args()

    client = CoordinatorClient(args.url)
    try:
        if args.cmd == "status":
            print(render_status(client.status()))
        elif args.cmd == "events":
            _print(client.events())
        elif args.cmd in ("quota", "retarget"):
            with open(args.file, encoding="utf-8") as fh:
                data = json.load(fh)
            _print(client.assign_quota(data["assignment"], data.get("version")))
        elif args.cmd == "release":
            with open(args.file, encoding="utf-8") as fh:
                data = json.load(fh)
            _print(client.submit_release(data["version"], data["batches"]))
        elif args.cmd == "pause":
            _print(client.pause())
        elif args.cmd == "resume":
            _print(client.resume())
        elif args.cmd == "rollback":
            _print(client.rollback())
    except ApiError as exc:
        print(f"ERROR ({exc.status}): {exc.message}", file=sys.stderr)
        return 1
    except FileNotFoundError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
