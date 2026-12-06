"""Execution-service local persistence.

A service owns its slots and jobs in its own SQLite database. When the
coordinator link is down the service keeps accepting and finishing work using
only this database; the background syncer reconciles handover directives when
the coordinator comes back.

Slot rule implemented here:
  * a slot is either ``idle`` or ``busy`` (held by an active job);
  * jobs occupy a slot from acceptance until completion;
  * a donor only surrenders idle slots; enough idle slots are always reserved
    for outstanding release directives, so handover never starves.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from typing import Any, Optional

from . import faults
from .httputil import ApiError
from .sqliteutil import Transaction


class ServiceStore:
    def __init__(self, db_path: str, name: str, coordinator_url: str):
        self.name = name
        self.coordinator_url = coordinator_url
        self._lock = threading.RLock()
        self._db = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=5000")
        self._init_schema()
        self._set_meta("name", name)
        self._set_meta("coordinator_url", coordinator_url)

    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS slots(
                slot_id TEXT PRIMARY KEY,
                status TEXT NOT NULL CHECK(status IN ('idle','busy')),
                grant_seq INTEGER
            );
            CREATE TABLE IF NOT EXISTS jobs(
                job_id TEXT PRIMARY KEY,
                slot_id TEXT NOT NULL,
                duration REAL NOT NULL,
                created_at REAL NOT NULL,
                deadline REAL NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('active','done')),
                done_at REAL
            );
            CREATE TABLE IF NOT EXISTS directives(
                transfer_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL CHECK(kind IN ('release','claim')),
                payload TEXT NOT NULL,
                -- pending: not started; surrendered: local slot released, coordinator
                -- ack pending; done: fully reconciled
                state TEXT NOT NULL CHECK(state IN ('pending','surrendered','done')),
                slot_id TEXT,
                updated_at REAL NOT NULL
            );
            """
        )

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _get_meta(self, key: str, default: Any = None) -> Any:
        row = self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def _set_meta(self, key: str, value: Any) -> None:
        self._db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value, ensure_ascii=False)),
        )

    # ------------------------------------------------------------- coordinator
    def apply_owned_slot(self, slot_id: str) -> None:
        """Reconcile a slot the coordinator says this service owns (idempotent)."""
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                "VALUES(?,'idle',NULL)",
                (slot_id,),
            )

    def reconcile(self, authoritative: set[str], protected: set[str]) -> dict:
        """Converge local slots onto the coordinator's authoritative ownership.

        ``authoritative`` is the set of slots the coordinator currently says this
        service owns. Anything else local is removed *only if idle* (busy slots
        always carry an active job).

        ``protected`` slots are the ones this service surrendered for an
        unfinished transfer. They must NOT be re-added by ``authoritative`` even
        if a stale/old-ownership view still lists them: once given up, a slot
        never returns to the donor's pool. If the coordinator has also stopped
        listing them, a leftover local copy is removed too (it was already
        handed over, so it is never a busy slot).

        Returns a summary the caller can log.
        """
        with self._lock:
            local = {r["slot_id"] for r in
                     self._db.execute("SELECT slot_id FROM slots")}
            added, removed, ignored = [], [], []
            # A surrendered slot must never exist locally again, whatever an
            # older ownership view says. Drop any resurrected copy first.
            for sid in sorted(protected & local):
                self._db.execute("DELETE FROM slots WHERE slot_id=?", (sid,))
                local.discard(sid)
                removed.append(sid)
            for sid in sorted(authoritative - local):
                if sid in protected:
                    ignored.append(sid)
                    continue
                self._db.execute(
                    "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                    "VALUES(?,'idle',NULL)", (sid,))
                added.append(sid)
            for sid in sorted(local - authoritative):
                self._db.execute(
                    "DELETE FROM slots WHERE slot_id=? AND status='idle'", (sid,))
                removed.append(sid)
            return {"added": added, "removed": removed, "ignored": ignored}

    def protected_slot_ids(self) -> set[str]:
        """Slots already surrendered for a release directive that is not settled.

        These ids stay out of the local pool until the coordinator confirms the
        transfer done; they are what stops a stale ownership view from handing
        an already-given-up slot back to the donor.
        """
        return {r["slot_id"] for r in self._db.execute(
            "SELECT slot_id FROM directives WHERE kind='release' "
            "AND state!='done' AND slot_id IS NOT NULL")}

    def directive_payload(self, transfer_id: str) -> dict:
        row = self._db.execute(
            "SELECT payload FROM directives WHERE transfer_id=?", (transfer_id,)
        ).fetchone()
        if row is None:
            raise ApiError(f"unknown directive {transfer_id}", status=404)
        return json.loads(row["payload"])

    def upsert_directive(self, kind: str, transfer_id: str, payload: dict) -> None:
        """Create a directive, or refresh a still-open one.

        A directive that already reached ``done`` is never reopened: a rerun of
        a settled transfer is already reflected in the authoritative slot set,
        and reopening it would make the service surrender/claim twice.
        """
        with self._lock:
            self._db.execute(
                "INSERT INTO directives(transfer_id,kind,payload,state,updated_at) "
                "VALUES(?,?,?,'pending',?) "
                "ON CONFLICT(transfer_id) DO UPDATE SET payload=excluded.payload "
                "WHERE directives.state!='done'",
                (transfer_id, kind, json.dumps(payload, ensure_ascii=False), time.time()),
            )

    def pending_directives(self, kind: str) -> list[sqlite3.Row]:
        return list(self._db.execute(
            "SELECT * FROM directives WHERE kind=? AND state!='done' ORDER BY updated_at",
            (kind,),
        ))

    def mark_directive(self, transfer_id: str, state: str, slot_id: Optional[str] = None) -> None:
        with self._lock:
            row = self._db.execute(
                "SELECT state,slot_id FROM directives WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if row is None:
                return
            if row["state"] == "done":
                return
            keep_slot = slot_id if slot_id is not None else row["slot_id"]
            self._db.execute(
                "UPDATE directives SET state=?,slot_id=?,updated_at=? WHERE transfer_id=?",
                (state, keep_slot, time.time(), transfer_id),
            )

    def retire_directive(self, transfer_id: str) -> bool:
        """Drop a directive the coordinator no longer tracks (reset).

        Returns True if the local slot set may now need reconciliation (i.e. a
        surrendered/outstanding slot was cleared). Only open directives are
        removed; settled ones stay as an idempotency marker.
        """
        with self._lock:
            row = self._db.execute(
                "SELECT state FROM directives WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if row is None or row["state"] == "done":
                return False
            self._db.execute("DELETE FROM directives WHERE transfer_id=?", (transfer_id,))
            return True

    # ------------------------------------------------------------ slot handover
    def surrender_one(self, transfer_id: str) -> Optional[str]:
        """Release one idle slot for a release directive. Returns slot_id or None.

        Removing the local slot and marking the directive are one transaction:
        a crash in between cannot orphan a slot outside any directive. If the
        coordinator ack is then lost, the ``surrendered`` directive keeps the
        slot id so the retry re-sends the *same* slot instead of freeing a
        second one.
        """
        with self._lock:
            d = self._db.execute(
                "SELECT * FROM directives WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if d is None or d["kind"] != "release":
                raise ApiError(f"unknown release directive {transfer_id}")
            if d["state"] == "done":
                return d["slot_id"]
            if d["state"] == "surrendered":
                sid = d["slot_id"]
                # a stale old-ownership sync must never resurrect this slot
                if sid:
                    self._db.execute("DELETE FROM slots WHERE slot_id=?", (sid,))
                return sid  # already local-released, retry coordinator ack
            row = self._db.execute(
                "SELECT slot_id FROM slots WHERE status='idle' ORDER BY slot_id LIMIT 1"
            ).fetchone()
            if row is None:
                return None  # no free slot yet; keep working, retry later
            slot_id = row["slot_id"]
            with Transaction(self._db):
                self._db.execute("DELETE FROM slots WHERE slot_id=?", (slot_id,))
                faults.inject("svc.surrender.after_slot_removed")
                self.mark_directive(transfer_id, "surrendered", slot_id)
                faults.inject("svc.surrender.after_directive_marked")
            return slot_id

    def accept_claimed_slot(self, transfer_id: str, slot_id: str) -> None:
        """Register a slot claimed from the coordinator (priority handover).

        Adding the slot and advancing the directive are one transaction, so a
        crash can never add the slot twice. The directive stops at
        ``surrendered`` (meaning "local side applied") and only becomes ``done``
        once the coordinator acknowledges the claim or reports the transfer
        settled. If the ack is LOST, the next sync still sees the claim in the
        coordinator's in-flight list, so this step re-runs idempotently instead
        of forgetting the handover.
        """
        with self._lock:
            d = self._db.execute(
                "SELECT state FROM directives WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if d is not None and d["state"] == "done":
                return  # settlement already durable; nothing to do
            with Transaction(self._db):
                self._db.execute(
                    "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                    "VALUES(?,'idle',NULL)",
                    (slot_id,),
                )
                faults.inject("svc.claim.after_slot_added")
                self.mark_directive(transfer_id, "surrendered", slot_id)
                faults.inject("svc.claim.after_directive_marked")

    def ack_claim(self, transfer_id: str, slot_id: str) -> None:
        """Finish a claim directive after the coordinator confirmed it."""
        self.mark_directive(transfer_id, "done", slot_id)

    # ------------------------------------------------------------------- jobs
    def _count(self, where: str = "1=1", *args: Any) -> int:
        return self._db.execute(
            f"SELECT COUNT(*) c FROM slots WHERE {where}", args
        ).fetchone()["c"]

    def available_for_jobs(self) -> int:
        """Idle slots not promised to a pending release directive."""
        idle_ids = {r["slot_id"] for r in
                    self._db.execute("SELECT slot_id FROM slots WHERE status='idle'")}
        return len(idle_ids - self._reserved_idle_ids())

    def _reserved_idle_ids(self) -> set[str]:
        """Idle slots that an open release directive will use.

        A ``pending`` directive has not picked its slot yet; the service picks
        the lowest-id idle slot at surrender time, so that one is reserved. A
        ``surrendered`` slot is already gone locally but its id stays reserved
        so a resurrected copy can never be handed to a job. Keeping
        reservations stable means a slot promised to a handover is never given
        to a job first, and ``available_for_jobs`` matches what jobs can really
        get.
        """
        reserved: set[str] = set()
        used_ids = {r["slot_id"] for r in self._db.execute(
            "SELECT slot_id FROM directives WHERE kind='release' AND state!='done' "
            "AND slot_id IS NOT NULL")}
        for row in self._db.execute(
            "SELECT state, slot_id FROM directives "
            "WHERE kind='release' AND state!='done' ORDER BY updated_at"
        ):
            if row["state"] == "surrendered" and row["slot_id"]:
                reserved.add(row["slot_id"])
                continue
            rows = self._db.execute(
                "SELECT slot_id FROM slots WHERE status='idle' ORDER BY slot_id"
            ).fetchall()
            candidate = next(
                (r["slot_id"] for r in rows
                 if r["slot_id"] not in reserved and r["slot_id"] not in used_ids),
                None)
            if candidate is not None:
                reserved.add(candidate)
        return reserved

    def accept_job(self, duration: float = 3.0) -> dict:
        with self._lock:
            if self.available_for_jobs() <= 0:
                raise ApiError("no free slot for new work", status=429)
            reserved = self._reserved_idle_ids()
            row = self._db.execute(
                "SELECT slot_id FROM slots WHERE status='idle' ORDER BY slot_id"
            ).fetchall()
            candidates = [r["slot_id"] for r in row if r["slot_id"] not in reserved]
            if not candidates:
                raise ApiError("no free slot for new work", status=429)
            slot_id = candidates[0]
            now = time.time()
            job_id = f"job-{uuid.uuid4().hex[:8]}"
            self._db.execute(
                "UPDATE slots SET status='busy' WHERE slot_id=?", (slot_id,)
            )
            self._db.execute(
                "INSERT INTO jobs(job_id,slot_id,duration,created_at,deadline,state) "
                "VALUES(?,?,?,?,?,'active')",
                (job_id, slot_id, duration, now, now + duration),
            )
            return {"job_id": job_id, "slot_id": slot_id,
                    "duration": duration, "deadline": now + duration}

    def complete_job(self, job_id: str) -> dict:
        with self._lock:
            job = self._db.execute(
                "SELECT * FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
            if job is None:
                raise ApiError("unknown job", status=404)
            if job["state"] == "done":
                return {"job_id": job_id, "state": "done"}
            self._db.execute(
                "UPDATE jobs SET state='done',done_at=? WHERE job_id=?",
                (time.time(), job_id),
            )
            self._db.execute(
                "UPDATE slots SET status='idle' WHERE slot_id=?", (job["slot_id"],)
            )
            return {"job_id": job_id, "state": "done", "slot_id": job["slot_id"]}

    def tick(self) -> int:
        """Auto-complete jobs whose deadline passed. Returns number completed."""
        with self._lock:
            now = time.time()
            rows = self._db.execute(
                "SELECT job_id,slot_id FROM jobs WHERE state='active' AND deadline<=?",
                (now,),
            ).fetchall()
            for r in rows:
                self._db.execute(
                    "UPDATE jobs SET state='done',done_at=? WHERE job_id=?",
                    (now, r["job_id"]),
                )
                self._db.execute(
                    "UPDATE slots SET status='idle' WHERE slot_id=?", (r["slot_id"],)
                )
            return len(rows)

    # ------------------------------------------------------------------ views
    def status(self) -> dict:
        with self._lock:
            total = self._count()
            busy = self._count("status='busy'")
            active_jobs = self._db.execute(
                "SELECT COUNT(*) c FROM jobs WHERE state='active'"
            ).fetchone()["c"]
            done_jobs = self._db.execute(
                "SELECT COUNT(*) c FROM jobs WHERE state='done'"
            ).fetchone()["c"]
            directives = [dict(r) for r in self._db.execute(
                "SELECT transfer_id,kind,state,slot_id FROM directives ORDER BY updated_at"
            )]
            return {
                "service": self.name,
                "coordinator_url": self.coordinator_url,
                "actual_quota": total,
                "occupied": busy,
                "idle": total - busy,
                "available_for_jobs": self.available_for_jobs(),
                "active_jobs": active_jobs,
                "done_jobs": done_jobs,
                "directives": directives,
                "slots": [dict(r) for r in self._db.execute(
                    "SELECT slot_id,status FROM slots ORDER BY slot_id")],
            }

    def list_jobs(self) -> list[dict]:
        return [dict(r) for r in self._db.execute(
            "SELECT job_id,slot_id,state,duration,created_at,deadline,done_at "
            "FROM jobs ORDER BY created_at DESC LIMIT 100")]

