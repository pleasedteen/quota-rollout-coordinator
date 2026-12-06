"""Coordinator persistence and release state machine.

All coordinator truth lives in one SQLite database (WAL mode). The node keeps
no mutable business state in memory, so restarting the coordinator process
resumes exactly from the last committed transaction.

Services synchronize through change-driven long-polling instead of fixed
interval polling: a ``/sync`` request is held until any state mutation bumps
the in-memory change sequence (``_touch``) or the long-poll timeout elapses.
Mutations also proactively advance the release state machine
(``_maybe_advance``), so a donor learns about its turn within milliseconds of
the previous handover settling.

Invariants enforced here:
  * total cluster quota is fixed once assigned;
  * batches are strictly FIFO: a transfer in batch k+1 is never issued while
    batch k still has unfinished transfers;
  * at most one slot globally is in-flight (released by donor, not yet claimed);
  * paused releases only settle already-released slots, no new releases;
  * rollback rebuilds reverse batches from actually completed transfers.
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

# How long a /sync long-poll is held when nothing changes. Steady state is
# then one request per service per period: <= 2 requests per 10 s in both
# directions (the coordinator never initiates requests of its own).
LONG_POLL_TIMEOUT = 6.0


class CoordinatorStore:
    def __init__(self, db_path: str):
        self._lock = threading.RLock()
        # Change-notification machinery: every state mutation bumps _seq and
        # wakes long-polling services waiting on the condition. _waiting holds
        # the names of services with a currently-held /sync (used for liveness).
        self._seq = 0
        self._waiting: set[str] = set()
        self._change = threading.Condition(self._lock)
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

    # ---------------------------------------------------- change notification
    def _touch(self) -> None:
        """Record a state change and wake every long-polling service.

        Must be called with the lock held (every mutator here holds it).
        """
        self._seq += 1
        self._change.notify_all()

    def _maybe_advance(self) -> None:
        """Promote the next pending transfer to RELEASING when the gates allow.

        Called after every state change (and as a backstop on each sync), so a
        donor is told about its turn the moment the previous handover settles
        instead of waiting for its next poll. Advances at most one transfer:
        the global at-most-one-live-handover guard is re-checked every time.
        """
        if self.release_state() != ACTIVE:
            return
        nxt = self._db.execute(
            "SELECT * FROM transfers WHERE state=? ORDER BY seq LIMIT 1",
            (PENDING,),
        ).fetchone()
        if nxt is None:
            return
        if not self._batch_unblocked(nxt["batch_index"]) or self._has_live_handover():
            return
        self._db.execute(
            "UPDATE transfers SET state=?,updated_at=? WHERE transfer_id=?",
            (RELEASING, time.time(), nxt["transfer_id"]),
        )
        self._event("release_directive", {
            "transfer_id": nxt["transfer_id"],
            "donor": nxt["donor"],
            "recipient": nxt["recipient"],
        })
        self._touch()

    def release_state(self) -> str:
        return self._get_meta("release_state", IDLE)

    def current_release(self) -> Optional[dict]:
        return self._get_meta("current_release")

    def total_quota(self) -> Optional[int]:
        return self._get_meta("total_quota")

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
    def assign_initial_quota(self, assignment: dict[str, int]) -> dict:
        """Operator sets the fixed total quota and per-service initial shares."""
        with self._lock:
            state = self.release_state()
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
            self._set_meta(
                "baseline_quota",
                {svc: assignment.get(svc, 0) for svc in known},
            )
            if state == ROLLED_BACK:
                self._set_meta("release_state", IDLE)
            self._event("initial_quota", {"assignment": assignment, "total": total})
            self._touch()
            return {"total": total, "assignment": assignment}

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
            self._set_meta("release_state", IDLE)
            self._set_meta("current_release", None)
            self._set_meta("rollback_mode", False)
            self._event("reset", {})
            self._touch()
            return {"state": IDLE}

    def submit_release(self, version: str, batches: list[list[dict]]) -> dict:
        with self._lock:
            if self.total_quota() is None:
                raise ApiError("assign initial quota before submitting a release")
            if self.release_state() != IDLE:
                raise ApiError(f"a release already exists (state={self.release_state()})")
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

            self._db.executemany(
                "INSERT INTO transfers(transfer_id,item_id,release_id,batch_index,seq,"
                "donor,recipient,amount,state,is_rollback,slot_id,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            self._set_meta(
                "current_release",
                {"release_id": release_id, "version": version,
                 "batches": batches, "baseline": baseline, "submitted_at": now},
            )
            self._set_meta("release_state", ACTIVE)
            self._event("release_submit",
                        {"release_id": release_id, "version": version, "batches": batches})
            self._maybe_advance()
            self._touch()
            return {"release_id": release_id, "version": version, "transfers": len(rows)}

    def pause(self) -> dict:
        with self._lock:
            state = self.release_state()
            if state != ACTIVE:
                raise ApiError(f"cannot pause in state {state}")
            self._set_meta("release_state", PAUSED)
            self._event("release_pause", {"release": self.current_release()["version"]})
            self._touch()
            return {"state": PAUSED}

    def resume(self) -> dict:
        with self._lock:
            state = self.release_state()
            if state != PAUSED:
                raise ApiError(f"cannot resume in state {state}")
            self._set_meta("release_state", ACTIVE)
            self._event("release_resume", {"release": self.current_release()["version"]})
            self._maybe_advance()
            self._touch()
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
                self._set_meta("release_state", ROLLED_BACK)
                self._event("rollback_complete", {"note": "no completed transfers"})
                self._touch()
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
            self._set_meta("release_state", ACTIVE)
            self._set_meta("rollback_mode", True)
            self._event("rollback_start",
                        {"release": rel["version"], "new_transfers": len(new_rows)})
            self._maybe_advance()
            self._touch()
            return {"state": ACTIVE, "new_transfers": len(new_rows)}

    # --------------------------------------------------------- service-facing API
    def pull_directives(self, service: str, since: Optional[int] = None,
                        wait: Optional[float] = None) -> dict:
        """Long-poll sync: held until any state changes or ``wait`` elapses.

        The service passes the ``seq`` of the last payload it saw (``None``
        forces an immediate snapshot, e.g. after a reconnect). While nothing
        changes the request simply waits, so a stable link costs one request
        per long-poll period — at most 2 requests per 10 s in both directions.
        """
        hold = LONG_POLL_TIMEOUT if wait is None else wait
        deadline = time.monotonic() + hold
        with self._change:
            self.heartbeat(service)
            self._maybe_advance()
            if since is None or since != self._seq:
                return self._sync_payload(service)
            self._waiting.add(service)
            try:
                while since == self._seq:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._change.wait(remaining)
            finally:
                self._waiting.discard(service)
            return self._sync_payload(service)

    def _sync_payload(self, service: str) -> dict:
        """Snapshot of everything a service must act on, stamped with ``seq``."""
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
        rel = self.current_release()
        return {
            "service": service,
            "seq": self._seq,
            "release_state": self.release_state(),
            "release_version": rel["version"] if rel else None,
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
            self._touch()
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
            # the settled handover may unblock the next one: tell the next
            # donor immediately (its held /sync returns at once)
            self._maybe_advance()
            self._touch()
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
            services = []
            for r in svc_rows:
                services.append({
                    "name": r["name"],
                    "base_url": r["base_url"],
                    "actual_quota": owners.get(r["name"], 0),
                    # a held long-poll is proof of connectivity; without one,
                    # fall back to heartbeat freshness
                    "online": r["name"] in self._waiting
                    or (now - (r["last_seen"] or 0)) < 5.0,
                    "last_seen": r["last_seen"],
                })
            rel = self.current_release()
            return {
                "release_state": self.release_state(),
                "total_quota": self.total_quota(),
                "release": ({"version": rel["version"], "release_id": rel["release_id"],
                             "baseline": rel["baseline"]} if rel else None),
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
