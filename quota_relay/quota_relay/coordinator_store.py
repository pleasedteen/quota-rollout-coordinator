"""Coordinator persistence and release state machine.

All coordinator truth lives in one SQLite database (WAL mode). The node keeps
no mutable state in memory, so restarting the coordinator process resumes
exactly from the last committed transaction.

Invariants enforced here:
  * total cluster quota is fixed once assigned; every retarget keeps the same
    total and only changes the per-service target vector;
  * batches are strictly FIFO: a transfer in batch k+1 is never issued while
    batch k still has unfinished transfers;
  * at most one slot globally is in-flight (released by donor, not yet claimed);
  * paused releases only settle already-released slots, no new releases;
  * rollback rebuilds reverse batches from actually completed transfers;
  * a mid-flight retarget settles already-surrendered (in_flight) handovers
    first and recomputes every not-yet-surrendered move from the actual
    allocation projected after those carried handovers.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from typing import Any, Optional

from .httputil import ApiError

# release lifecycle
IDLE = "idle"            # no release submitted
ACTIVE = "active"        # releases/claims being processed (also during rollback)
PAUSED = "paused"        # no new releases; in-flight slot may still settle
ROLLED_BACK = "rolled_back"
COMPLETED = "completed"

# transfer lifecycle
PENDING = "pending"      # waiting for batch gate / donor release
RELEASING = "releasing"  # directive given to donor, slot not yet surrendered
IN_FLIGHT = "in_flight"  # donor surrendered, waiting for recipient claim
DONE = "done"


class CoordinatorStore:
    def __init__(self, db_path: str):
        self._lock = threading.RLock()
        self._db = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=5000")
        self._init_schema()

    # ---------------------------------------------------------------- schema
    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta(
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS services(
                name TEXT PRIMARY KEY,
                base_url TEXT,
                last_seen REAL,
                grant_seq INTEGER NOT NULL DEFAULT 0
            );
            -- authoritative slot ownership: slot_id -> owning service
            CREATE TABLE IF NOT EXISTS slots(
                slot_id TEXT PRIMARY KEY,
                owner TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS transfers(
                transfer_id TEXT PRIMARY KEY,
                item_id TEXT NOT NULL,
                release_id TEXT,
                batch_index INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                donor TEXT NOT NULL,
                recipient TEXT NOT NULL,
                amount INTEGER NOT NULL,
                state TEXT NOT NULL,
                is_rollback INTEGER NOT NULL DEFAULT 0,
                slot_id TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS events(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL NOT NULL,
                kind TEXT NOT NULL,
                detail TEXT NOT NULL
            );
            """
        )

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # ------------------------------------------------------------------ meta
    def _get_meta(self, key: str, default: Any = None) -> Any:
        row = self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def _set_meta(self, key: str, value: Any) -> None:
        self._db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value, ensure_ascii=False)),
        )

    def _event(self, kind: str, detail: dict) -> None:
        self._db.execute(
            "INSERT INTO events(ts,kind,detail) VALUES(?,?,?)",
            (time.time(), kind, json.dumps(detail, ensure_ascii=False)),
        )

    def release_state(self) -> str:
        return self._get_meta("release_state", IDLE)

    def current_release(self) -> Optional[dict]:
        return self._get_meta("current_release")

    def total_quota(self) -> Optional[int]:
        return self._get_meta("total_quota")

    def target_quota(self) -> Optional[dict[str, int]]:
        """Last published/retargeted per-service target vector, if any."""
        return self._get_meta("target_quota")

    # ----------------------------------------------------------- registration
    def register(self, name: str, base_url: str) -> dict:
        with self._lock:
            self._db.execute(
                "INSERT INTO services(name,base_url,last_seen,grant_seq) VALUES(?,?,?,0) "
                "ON CONFLICT(name) DO UPDATE SET base_url=excluded.base_url, "
                "last_seen=excluded.last_seen",
                (name, base_url, time.time()),
            )
            self._event("service_register", {"service": name, "base_url": base_url})
            return {"name": name, "base_url": base_url}

    def heartbeat(self, name: str) -> None:
        with self._lock:
            cur = self._db.execute(
                "UPDATE services SET last_seen=? WHERE name=?", (time.time(), name)
            )
            if cur.rowcount == 0:
                raise ApiError(f"unknown service {name}", status=404)

    # --------------------------------------------------------- initial quota
    def assign_initial_quota(self, assignment: dict[str, int],
                             version: Optional[str] = None) -> dict:
        """Set the fixed total quota and per-service shares / target.

        With no live release this installs the initial slot ownership (the
        operator ``quota`` command). While a release is active or paused the
        same call is an online *retarget*: the total must be unchanged and the
        remaining plan is recomputed toward ``assignment`` via
        :meth:`_retarget_locked`.
        """
        with self._lock:
            state = self.release_state()
            if (state in (ACTIVE, PAUSED)
                    and self.current_release() is not None
                    and not self._get_meta("rollback_mode", False)):
                return self._retarget_locked(assignment, version)
            if state not in (IDLE, ROLLED_BACK):
                raise ApiError(f"cannot assign quota while release state is {state}")
            if not assignment:
                raise ApiError("empty assignment")
            known = {r["name"] for r in self._db.execute("SELECT name FROM services")}
            unknown = set(assignment) - known
            if unknown:
                raise ApiError(f"unknown services: {sorted(unknown)}")
            total = sum(assignment.values())
            if total <= 0 or any(v < 0 for v in assignment.values()):
                raise ApiError("quota amounts must be non-negative with a positive total")
            if self.total_quota() is not None and self.total_quota() != total:
                raise ApiError(
                    f"total quota is fixed at {self.total_quota()}, got {total}"
                )

            self._db.execute("DELETE FROM slots")
            slot_rows = []
            for svc, amount in assignment.items():
                for _ in range(amount):
                    slot_rows.append((f"slot-{uuid.uuid4().hex[:10]}", svc))
            self._db.executemany("INSERT INTO slots(slot_id,owner) VALUES(?,?)", slot_rows)
            self._set_meta("total_quota", total)
            target = {svc: assignment.get(svc, 0) for svc in sorted(known)}
            self._set_meta("target_quota", target)
            self._set_meta(
                "baseline_quota",
                {svc: assignment.get(svc, 0) for svc in known},
            )
            if state == ROLLED_BACK:
                self._set_meta("release_state", IDLE)
            self._event("initial_quota", {"assignment": assignment, "total": total})
            return {"total": total, "assignment": assignment, "target": target}

    # ------------------------------------------------------------- release plan
    def reset(self) -> dict:
        """Operator reset for repeated local runs: clear all release state.

        Service registrations are kept. On their next sync, services retire all
        local directives and reconcile the freshly assigned slot set.
        """
        with self._lock:
            self._db.execute("DELETE FROM transfers")
            self._db.execute("DELETE FROM slots")
            self._db.execute("DROP TABLE IF EXISTS transfer_archive")
            self._db.execute("DELETE FROM meta WHERE key='target_quota'")
            self._set_meta("release_state", IDLE)
            self._set_meta("current_release", None)
            self._set_meta("rollback_mode", False)
            self._event("reset", {})
            return {"state": IDLE}

    def submit_release(self, version: str, batches: list[list[dict]]) -> dict:
        with self._lock:
            if self.total_quota() is None:
                raise ApiError("assign initial quota before submitting a release")
            state = self.release_state()
            # A completed epoch can be followed by another publication whose
            # baseline is the *actual* current ownership (owner_counts below);
            # archive the finished rows so the state machine tracks the new plan.
            if state not in (IDLE, COMPLETED):
                raise ApiError(f"a release already exists (state={state})")
            if not version or not isinstance(version, str):
                raise ApiError("version name required")
            if not batches:
                raise ApiError("at least one batch required")

            known = {r["name"] for r in self._db.execute("SELECT name FROM services")}
            now = time.time()
            release_id = f"rel-{uuid.uuid4().hex[:8]}"
            baseline = self.owner_counts()
            # planned net movement per service, validated against baseline quota
            planned_net: dict[str, int] = {}
            seq = 0
            rows = []
            for bi, batch in enumerate(batches):
                if not batch:
                    raise ApiError(f"batch {bi} is empty")
                for item in batch:
                    donor = item.get("from")
                    recipient = item.get("to")
                    amount = int(item.get("amount", 0))
                    if donor not in known or recipient not in known:
                        raise ApiError(f"unknown service in batch {bi}: {item}")
                    if donor == recipient:
                        raise ApiError(f"self transfer not allowed: {item}")
                    if amount <= 0:
                        raise ApiError(f"amount must be positive: {item}")
                    planned_net[donor] = planned_net.get(donor, 0) - amount
                    planned_net[recipient] = planned_net.get(recipient, 0) + amount
                    # every individual slot is its own handover, so at most one
                    # slot is ever ownerless at a time
                    item_id = f"item-{uuid.uuid4().hex[:8]}"
                    for _ in range(amount):
                        tid = f"t-{uuid.uuid4().hex[:8]}"
                        rows.append(
                            (tid, item_id, release_id, bi, seq, donor, recipient,
                             1, PENDING, 0, None, now, now)
                        )
                        seq += 1
            for svc, net in planned_net.items():
                if baseline.get(svc, 0) + net < 0:
                    raise ApiError(
                        f"plan over-allocates {svc}: baseline {baseline.get(svc,0)}, "
                        f"net {net}"
                    )
            # the plan's final per-service target, derived from the *actual*
            # current ownership (baseline) plus the planned net movement
            targets = {
                svc: baseline.get(svc, 0) + planned_net.get(svc, 0)
                for svc in sorted(known)
            }

            # a completed previous epoch is archived; its transfers are all DONE
            if state == COMPLETED:
                self._archive_transfers_locked()
                self._set_meta("rollback_mode", False)

            self._db.executemany(
                "INSERT INTO transfers(transfer_id,item_id,release_id,batch_index,seq,"
                "donor,recipient,amount,state,is_rollback,slot_id,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            self._set_meta("target_quota", targets)
            self._set_meta(
                "current_release",
                {"release_id": release_id, "version": version,
                 "batches": batches, "baseline": baseline, "target": targets,
                 "submitted_at": now},
            )
            self._set_meta("release_state", ACTIVE)
            self._event("release_submit",
                        {"release_id": release_id, "version": version, "batches": batches,
                         "target": targets})
            return {"release_id": release_id, "version": version,
                    "transfers": len(rows), "target": targets}

    # ------------------------------------------------------------- retargeting
    def retarget(self, assignment: dict[str, int],
                 version: Optional[str] = None) -> dict:
        """Change the final per-service target while a release is in flight.

        Same-total constraint and handover ordering rules are identical to a
        normal release; see :meth:`_retarget_locked` for the recomputation.
        """
        with self._lock:
            return self._retarget_locked(assignment, version)

    def _validate_target_assignment(self, assignment: Any) -> dict[str, int]:
        if not assignment or not isinstance(assignment, dict):
            raise ApiError("target assignment must be a non-empty JSON object")
        known = {r["name"] for r in self._db.execute("SELECT name FROM services")}
        unknown = set(assignment) - known
        if unknown:
            raise ApiError(f"unknown services: {sorted(unknown)}")
        targets: dict[str, int] = {}
        for svc, value in assignment.items():
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ApiError(f"target quota for {svc} must be a non-negative integer")
            targets[svc] = value
        total = self.total_quota()
        if total is None:
            raise ApiError("assign initial quota before changing the target")
        if sum(targets.values()) != total:
            raise ApiError(
                f"new target total {sum(targets.values())} != fixed cluster total {total}"
            )
        # every known service gets an explicit target (default 0) so the sync
        # payload always carries a complete vector
        return {svc: targets.get(svc, 0) for svc in sorted(known)}

    def _archive_transfers_locked(self) -> None:
        """Move the current plan rows into the append-only archive table."""
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS transfer_archive AS SELECT * FROM transfers WHERE 0"
        )
        self._db.execute("INSERT INTO transfer_archive SELECT * FROM transfers")
        self._db.execute("DELETE FROM transfers")

    def _retarget_locked(self, assignment: dict[str, int],
                         version: Optional[str]) -> dict:
        state = self.release_state()
        rel = self.current_release()
        if state not in (ACTIVE, PAUSED) or rel is None:
            raise ApiError(
                f"no active release to retarget (state={state}); submit a release "
                "or assign the initial quota first"
            )
        if self._get_meta("rollback_mode", False):
            raise ApiError("a rollback is in progress; let it settle before retarget")
        targets = self._validate_target_assignment(assignment)

        live = self._db.execute(
            "SELECT * FROM transfers WHERE state IN (?,?) ORDER BY seq, transfer_id",
            (RELEASING, IN_FLIGHT),
        ).fetchall()
        # Already surrendered at the coordinator (slot row deleted, floating):
        # these are committed and settle first under their original terms.
        preserved = [t for t in live if t["state"] == IN_FLIGHT]
        # Issued but never surrendered (the donor still owns the slot and may
        # be waiting for an idle slot): the new target recomputes these.
        cancelled = [t for t in live if t["state"] == RELEASING]

        # Baseline for the recomputation = actual ownership plus the slots that
        # the preserved handovers are about to deliver to their recipients.
        projected = self.owner_counts()
        for t in preserved:
            projected[t["recipient"]] = projected.get(t["recipient"], 0) + 1

        self._archive_transfers_locked()

        now = time.time()
        new_release_id = f"rel-{uuid.uuid4().hex[:8]}"
        new_version = version or f"{rel.get('version') or 'release'}-retarget-{int(now)}"
        rows: list[tuple] = []
        seq = 0
        preserved_ids: list[str] = []

        # Batch 0: carry the committed floating handover(s) over with the very
        # same transfer ids / slot ids so in-flight acks and claims keep working.
        for t in preserved:
            rows.append((
                t["transfer_id"], t["item_id"], new_release_id, 0, seq,
                t["donor"], t["recipient"], 1, IN_FLIGHT, t["is_rollback"],
                t["slot_id"], t["created_at"], now,
            ))
            preserved_ids.append(t["transfer_id"])
            seq += 1

        # Residual delta from projected allocation to the new target, expanded
        # into one-slot handovers so the global at-most-one-floating invariant
        # and the same FIFO/gate machinery keep holding.
        excess = {s: projected.get(s, 0) - targets[s]
                  for s in targets if projected.get(s, 0) > targets[s]}
        deficit = {s: targets[s] - projected.get(s, 0)
                   for s in targets if targets[s] > projected.get(s, 0)}
        d_left = dict(excess)
        r_left = dict(deficit)
        pairs: list[tuple[str, str]] = []
        for donor in sorted(d_left):
            while d_left[donor] > 0:
                recipient = next(r for r in sorted(r_left) if r_left[r] > 0)
                pairs.append((donor, recipient))
                d_left[donor] -= 1
                r_left[recipient] -= 1
        delta_batch = 0 if not preserved else 1
        for donor, recipient in pairs:
            rows.append((
                f"t-{uuid.uuid4().hex[:8]}", f"rt-item-{uuid.uuid4().hex[:8]}",
                new_release_id, delta_batch, seq, donor, recipient, 1, PENDING,
                0, None, now, now,
            ))
            seq += 1

        self._db.executemany(
            "INSERT INTO transfers(transfer_id,item_id,release_id,batch_index,seq,"
            "donor,recipient,amount,state,is_rollback,slot_id,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
        self._set_meta("target_quota", targets)
        self._set_meta("current_release", {
            "release_id": new_release_id,
            "version": new_version,
            "batches": [{"retarget": True, "moves": pairs}],
            "baseline": projected,
            "target": targets,
            "retargeted_from": rel.get("version"),
            "submitted_at": now,
        })
        # Do not silently change the operator's run state: active stays active,
        # paused stays paused (the carried handover still settles either way).
        self._set_meta("release_state", state)
        self._event("retarget_submit", {
            "from_version": rel.get("version"),
            "version": new_version,
            "target": targets,
            "baseline_projected": projected,
            "preserved": len(preserved),
            "cancelled_releasing": len(cancelled),
            "replanned": len(pairs),
            "preserved_transfers": preserved_ids,
            "cancelled_transfers": [t["transfer_id"] for t in cancelled],
        })
        return {
            "retargeted": True,
            "release_id": new_release_id,
            "version": new_version,
            "state": state,
            "target": targets,
            "total": sum(targets.values()),
            "preserved": len(preserved),
            "cancelled": len(cancelled),
            "replanned": len(pairs),
        }

    def pause(self) -> dict:
        with self._lock:
            state = self.release_state()
            if state != ACTIVE:
                raise ApiError(f"cannot pause in state {state}")
            self._set_meta("release_state", PAUSED)
            self._event("release_pause", {"release": self.current_release()["version"]})
            return {"state": PAUSED}

    def resume(self) -> dict:
        with self._lock:
            state = self.release_state()
            if state != PAUSED:
                raise ApiError(f"cannot resume in state {state}")
            self._set_meta("release_state", ACTIVE)
            self._event("release_resume", {"release": self.current_release()["version"]})
            return {"state": ACTIVE}

    def rollback(self) -> dict:
        """Rebuild reverse batches from *completed* transfers and run them back."""
        with self._lock:
            state = self.release_state()
            rel = self.current_release()
            if rel is None:
                raise ApiError("no release to roll back")
            if state not in (PAUSED, ACTIVE, COMPLETED):
                raise ApiError(f"cannot rollback in state {state}")
            in_flight = self._db.execute(
                "SELECT COUNT(*) c FROM transfers WHERE state IN (?,?)",
                (RELEASING, IN_FLIGHT),
            ).fetchone()["c"]
            if in_flight:
                raise ApiError(
                    f"{in_flight} slot(s) still being handed over; pause and let them "
                    "settle before rollback"
                )

            done_rows = self._db.execute(
                "SELECT * FROM transfers WHERE state=? AND is_rollback=0 ORDER BY "
                "batch_index DESC, seq DESC",
                (DONE,),
            ).fetchall()
            if not done_rows:
                # nothing moved: just mark rolled back
                self._set_meta("target_quota", rel.get("baseline"))
                self._set_meta("release_state", ROLLED_BACK)
                self._event("rollback_complete", {"note": "no completed transfers"})
                return {"state": ROLLED_BACK, "new_transfers": 0}

            # archive the original plan rows, then rebuild reversed batches
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS transfer_archive AS SELECT * FROM transfers WHERE 0"
            )
            self._db.execute("INSERT INTO transfer_archive SELECT * FROM transfers")
            self._db.execute("DELETE FROM transfers")

            now = time.time()
            new_rows = []
            # reverse each original batch as one rollback batch, latest batch first;
            # rows that actually moved (state=done) are rebuilt as 1-slot handovers
            per_batch: dict[int, list[sqlite3.Row]] = {}
            for r in done_rows:
                per_batch.setdefault(r["batch_index"], []).append(r)
            seq = 0
            for new_bi, old_bi in enumerate(sorted(per_batch, reverse=True)):
                item_ids: dict[str, str] = {}
                for r in reversed(per_batch[old_bi]):
                    new_item = item_ids.setdefault(
                        r["item_id"], f"rbitem-{uuid.uuid4().hex[:8]}")
                    tid = f"rb-{uuid.uuid4().hex[:8]}"
                    new_rows.append(
                        (tid, new_item, rel["release_id"], new_bi, seq,
                         r["recipient"], r["donor"], 1,
                         PENDING, 1, None, now, now)
                    )
                    seq += 1
            self._db.executemany(
                "INSERT INTO transfers(transfer_id,item_id,release_id,batch_index,seq,"
                "donor,recipient,amount,state,is_rollback,slot_id,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                new_rows,
            )
            self._set_meta("target_quota", rel["baseline"])
            self._set_meta("release_state", ACTIVE)
            self._set_meta("rollback_mode", True)
            self._event("rollback_start",
                        {"release": rel["version"], "new_transfers": len(new_rows)})
            return {"state": ACTIVE, "new_transfers": len(new_rows)}

    # --------------------------------------------------------- service-facing API
    def pull_directives(self, service: str) -> dict:
        """Return what the service must do now: pending releases, in-flight claims."""
        with self._lock:
            self.heartbeat(service)
            state = self.release_state()
            rel = self.current_release()

            releases = [
                dict(r) for r in self._db.execute(
                    "SELECT transfer_id,recipient,amount FROM transfers "
                    "WHERE donor=? AND state=? ORDER BY seq",
                    (service, RELEASING),
                )
            ]
            claims = [
                dict(r) for r in self._db.execute(
                    "SELECT transfer_id,slot_id FROM transfers "
                    "WHERE recipient=? AND state=? ORDER BY seq",
                    (service, IN_FLIGHT),
                )
            ]
            next_pending = self._db.execute(
                "SELECT * FROM transfers WHERE state=? ORDER BY seq LIMIT 1",
                (PENDING,),
            ).fetchone()

            if (
                state == ACTIVE
                and next_pending is not None
                and next_pending["donor"] == service
                and self._batch_unblocked(next_pending["batch_index"])
                and not self._has_live_handover()
            ):
                self._db.execute(
                    "UPDATE transfers SET state=?,updated_at=? WHERE transfer_id=?",
                    (RELEASING, time.time(), next_pending["transfer_id"]),
                )
                self._event("release_directive", {
                    "transfer_id": next_pending["transfer_id"],
                    "donor": service,
                    "recipient": next_pending["recipient"],
                })
                releases.append({
                    "transfer_id": next_pending["transfer_id"],
                    "recipient": next_pending["recipient"],
                    "amount": next_pending["amount"],
                })

            granted_slots = [
                r["slot_id"] for r in self._db.execute(
                    "SELECT slot_id FROM slots WHERE owner=? ORDER BY slot_id",
                    (service,),
                )
            ]
            # transfers this service participated in that are fully settled;
            # the service uses this to retire its local directives after restart
            settled = [
                r["transfer_id"] for r in self._db.execute(
                    "SELECT transfer_id FROM transfers WHERE state=? "
                    "AND (donor=? OR recipient=?)",
                    (DONE, service, service),
                )
            ]
            return {
                "service": service,
                "release_state": state,
                "release_version": rel["version"] if rel else None,
                "targets": self.target_quota(),
                "releases": releases,
                "claims": claims,
                "granted_slots": granted_slots,
                "settled": settled,
            }

    def _has_live_handover(self) -> bool:
        row = self._db.execute(
            "SELECT COUNT(*) c FROM transfers WHERE state IN (?,?)",
            (RELEASING, IN_FLIGHT),
        ).fetchone()
        return row["c"] > 0

    def _batch_unblocked(self, batch_index: int) -> bool:
        row = self._db.execute(
            "SELECT COUNT(*) c FROM transfers WHERE batch_index<? AND state!=?",
            (batch_index, DONE),
        ).fetchone()
        return row["c"] == 0

    def release_slot(self, service: str, transfer_id: str, slot_id: str) -> dict:
        """Donor confirms a free slot has been surrendered."""
        with self._lock:
            t = self._db.execute(
                "SELECT * FROM transfers WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if t is None:
                raise ApiError("unknown transfer", status=404)
            if t["donor"] != service:
                raise ApiError("only the donor may release this slot")
            if t["state"] == IN_FLIGHT:
                return {"ok": True, "state": IN_FLIGHT}  # idempotent retry
            if t["state"] != RELEASING:
                raise ApiError(f"transfer not releasable (state={t['state']})")
            owner = self._db.execute(
                "SELECT owner FROM slots WHERE slot_id=?", (slot_id,)
            ).fetchone()
            if owner is None or owner["owner"] != service:
                raise ApiError(f"slot {slot_id} not owned by {service}")
            # global at-most-one-in-flight guard, excluding this transfer itself
            others = self._db.execute(
                "SELECT COUNT(*) c FROM transfers "
                "WHERE state IN (?,?) AND transfer_id!=?",
                (RELEASING, IN_FLIGHT, transfer_id),
            ).fetchone()["c"]
            if others:
                raise ApiError("another handover is already in progress")
            self._db.execute("DELETE FROM slots WHERE slot_id=?", (slot_id,))
            self._db.execute(
                "UPDATE transfers SET state=?,slot_id=?,updated_at=? WHERE transfer_id=?",
                (IN_FLIGHT, slot_id, time.time(), transfer_id),
            )
            self._event("slot_released",
                        {"transfer_id": transfer_id, "slot_id": slot_id,
                         "donor": service, "recipient": t["recipient"]})
            return {"ok": True, "state": IN_FLIGHT}

    def claim_slot(self, service: str, transfer_id: str, slot_id: str) -> dict:
        """Recipient takes ownership of the floating slot (priority handover)."""
        with self._lock:
            t = self._db.execute(
                "SELECT * FROM transfers WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if t is None:
                raise ApiError("unknown transfer", status=404)
            if t["recipient"] != service:
                raise ApiError("only the recipient may claim this slot")
            if t["state"] == DONE:
                return {"ok": True, "state": DONE}  # idempotent retry
            if t["state"] != IN_FLIGHT:
                raise ApiError(f"transfer not claimable (state={t['state']})")
            if t["slot_id"] != slot_id:
                raise ApiError("slot_id does not match transfer")
            if self._db.execute(
                "SELECT 1 FROM slots WHERE slot_id=?", (slot_id,)
            ).fetchone():
                raise ApiError("slot already owned")
            self._db.execute(
                "INSERT INTO slots(slot_id,owner) VALUES(?,?)", (slot_id, service)
            )
            self._db.execute(
                "UPDATE transfers SET state=?,updated_at=? WHERE transfer_id=?",
                (DONE, time.time(), transfer_id),
            )
            self._event("slot_claimed",
                        {"transfer_id": transfer_id, "slot_id": slot_id,
                         "recipient": service})
            self._maybe_complete()
            return {"ok": True, "state": DONE}

    def _maybe_complete(self) -> None:
        pending = self._db.execute(
            "SELECT COUNT(*) c FROM transfers WHERE state!=?", (DONE,)
        ).fetchone()["c"]
        if pending == 0:
            if self._get_meta("rollback_mode", False):
                target = ROLLED_BACK
                self._set_meta("rollback_mode", False)
            else:
                target = COMPLETED
            self._set_meta("release_state", target)
            self._event(
                "rollback_complete" if target == ROLLED_BACK else "release_complete",
                {"release": self.current_release()["version"]},
            )

    # ---------------------------------------------------------------- views
    def owner_counts(self) -> dict[str, int]:
        return {
            r["owner"]: r["c"]
            for r in self._db.execute(
                "SELECT owner,COUNT(*) c FROM slots GROUP BY owner"
            )
        }

    def status(self) -> dict:
        with self._lock:
            svc_rows = self._db.execute("SELECT * FROM services ORDER BY name").fetchall()
            owners = self.owner_counts()
            transfers = [dict(r) for r in self._db.execute(
                "SELECT transfer_id,item_id,batch_index,seq,donor,recipient,amount,"
                "state,is_rollback,slot_id FROM transfers ORDER BY seq")]
            in_flight = [t for t in transfers if t["state"] in (RELEASING, IN_FLIGHT)]
            batches: dict[int, dict] = {}
            for t in transfers:
                b = batches.setdefault(t["batch_index"], {"batch": t["batch_index"],
                                                          "total": 0, "done": 0,
                                                          "is_rollback": bool(t["is_rollback"])})
                b["total"] += 1
                if t["state"] == DONE:
                    b["done"] += 1
            now = time.time()
            targets = self.target_quota() or {}
            services = []
            for r in svc_rows:
                services.append({
                    "name": r["name"],
                    "base_url": r["base_url"],
                    "actual_quota": owners.get(r["name"], 0),
                    "target_quota": targets.get(r["name"]),
                    "online": (now - (r["last_seen"] or 0)) < 5.0,
                    "last_seen": r["last_seen"],
                })
            rel = self.current_release()
            all_slots = [{"slot_id": r["slot_id"], "owner": r["owner"]}
                         for r in self._db.execute(
                             "SELECT slot_id,owner FROM slots ORDER BY slot_id")]
            return {
                "release_state": self.release_state(),
                "total_quota": self.total_quota(),
                "target": targets or None,
                "slots": all_slots,
                "release": ({"version": rel["version"], "release_id": rel["release_id"],
                             "baseline": rel["baseline"],
                             "target": rel.get("target")} if rel else None),
                "services": services,
                "batches": [batches[k] for k in sorted(batches)],
                "transfers": transfers,
                "in_flight": in_flight,
                "floating_slots": [t["slot_id"] for t in in_flight
                                   if t["state"] == IN_FLIGHT],
            }

    def events(self, limit: int = 50) -> list[dict]:
        rows = self._db.execute(
            "SELECT ts,kind,detail FROM events ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [{"ts": r["ts"], "kind": r["kind"],
                 "detail": json.loads(r["detail"])} for r in reversed(rows)]
