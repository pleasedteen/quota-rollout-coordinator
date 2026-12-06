"""Execution-service local persistence.

A service owns its slots and jobs in its own SQLite database. When the
coordinator link is down the service keeps accepting and finishing work using
only this database; the background syncer reconciles handover directives when
the coordinator comes back.

Slot rule implemented here:
  * a slot is either ``idle`` or ``busy`` (held by an active job);
  * jobs occupy a slot from acceptance until completion;
  * a donor only surrenders idle slots; enough idle slots are always reserved
    for outstanding release directives, so handover never starves;
  * intake is additionally capped by the coordinator-published target quota:
    a service never runs more concurrent jobs than its target, while an
    upscale side can only use slots it actually owns (incoming slots arrive
    via claim and become usable only after they land locally).
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from typing import Any, Optional

from .httputil import ApiError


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

    # ------------------------------------------------------------- target quota
    def set_target_quota(self, target: Optional[int]) -> None:
        """Persist the latest coordinator target for this service.

        ``None`` clears the cap (e.g. after a coordinator reset); the slot
        and directive reservation rules still apply on their own.
        """
        with self._lock:
            if target is None:
                self._db.execute("DELETE FROM meta WHERE key='target_quota'")
            else:
                self._set_meta("target_quota", int(target))

    def target_quota(self) -> Optional[int]:
        value = self._get_meta("target_quota")
        return int(value) if value is not None else None

    # ------------------------------------------------------------- coordinator
    def apply_owned_slot(self, slot_id: str) -> None:
        """Reconcile a slot the coordinator says this service owns (idempotent)."""
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                "VALUES(?,'idle',NULL)",
                (slot_id,),
            )

    def reconcile_owned_slots(self, authoritative: set[str],
                              locked: set[str]) -> None:
        """Make the local slot set match the coordinator's authoritative set.

        ``locked`` slots belong to release directives that have already been
        surrendered locally but are not yet confirmed settled; they must be
        retained until the coordinator reports the transfer as done.
        """
        with self._lock:
            local = {r["slot_id"] for r in
                     self._db.execute("SELECT slot_id FROM slots")}
            for missing in authoritative - local:
                self._db.execute(
                    "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                    "VALUES(?,'idle',NULL)", (missing,))
            for stale in local - authoritative - locked:
                # a stale slot is always idle: busy ones carry active jobs and
                # the coordinator cannot have taken them without a directive
                self._db.execute(
                    "DELETE FROM slots WHERE slot_id=? AND status='idle'",
                    (stale,))

    def directive_payload(self, transfer_id: str) -> dict:
        row = self._db.execute(
            "SELECT payload FROM directives WHERE transfer_id=?", (transfer_id,)
        ).fetchone()
        if row is None:
            raise ApiError(f"unknown directive {transfer_id}", status=404)
        return json.loads(row["payload"])

    def upsert_directive(self, kind: str, transfer_id: str, payload: dict) -> None:
        with self._lock:
            self._db.execute(
                "INSERT INTO directives(transfer_id,kind,payload,state,updated_at) "
                "VALUES(?,?,?,'pending',?) "
                "ON CONFLICT(transfer_id) DO UPDATE SET payload=excluded.payload",
                (transfer_id, kind, json.dumps(payload, ensure_ascii=False), time.time()),
            )

    def pending_directives(self, kind: str) -> list[sqlite3.Row]:
        return list(self._db.execute(
            "SELECT * FROM directives WHERE kind=? AND state!='done' ORDER BY updated_at",
            (kind,),
        ))

    def mark_directive(self, transfer_id: str, state: str, slot_id: Optional[str] = None) -> None:
        self._db.execute(
            "UPDATE directives SET state=?,slot_id=COALESCE(?,slot_id),updated_at=? "
            "WHERE transfer_id=?",
            (state, slot_id, time.time(), transfer_id),
        )

    # ------------------------------------------------------------ slot handover
    def surrender_one(self, transfer_id: str) -> Optional[str]:
        """Release one idle slot for a release directive. Returns slot_id or None."""
        with self._lock:
            d = self._db.execute(
                "SELECT * FROM directives WHERE transfer_id=?", (transfer_id,)
            ).fetchone()
            if d is None or d["kind"] != "release":
                raise ApiError(f"unknown release directive {transfer_id}")
            if d["state"] == "surrendered":
                return d["slot_id"]  # already local-released, retry coordinator ack
            row = self._db.execute(
                "SELECT slot_id FROM slots WHERE status='idle' ORDER BY slot_id LIMIT 1"
            ).fetchone()
            if row is None:
                return None  # no free slot yet; keep working, retry later
            slot_id = row["slot_id"]
            self._db.execute("DELETE FROM slots WHERE slot_id=?", (slot_id,))
            self.mark_directive(transfer_id, "surrendered", slot_id)
            return slot_id

    def accept_claimed_slot(self, transfer_id: str, slot_id: str) -> None:
        """Register a slot claimed from the coordinator (priority handover)."""
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO slots(slot_id,status,grant_seq) "
                "VALUES(?,'idle',NULL)",
                (slot_id,),
            )
            self.mark_directive(transfer_id, "done", slot_id)

    # ------------------------------------------------------------------- jobs
    def _count(self, where: str = "1=1", *args: Any) -> int:
        return self._db.execute(
            f"SELECT COUNT(*) c FROM slots WHERE {where}", args
        ).fetchone()["c"]

    def available_for_jobs(self) -> int:
        """Slots usable for new work right now.

        Three bounds combine:
          * only locally ``idle`` slots exist at all (slots still in transit to
            an upscale service are not here yet, so they cannot be used early);
          * idle slots reserved by an outstanding pending release directive are
            kept for the handover;
          * the published target caps concurrent jobs: once ``busy`` reaches
            the target, intake stops even if extra owned slots exist (this is
            what lets a downscale service drain excess slots without new work
            piling on top).
        """
        idle = self._count("status='idle'")
        reserved = self._db.execute(
            "SELECT COUNT(*) c FROM directives WHERE kind='release' AND state='pending'"
        ).fetchone()["c"]
        available = max(0, idle - reserved)
        target = self.target_quota()
        if target is not None:
            busy = self._count("status='busy'")
            available = min(available, max(0, target - busy))
        return available

    def accept_job(self, duration: float = 3.0) -> dict:
        with self._lock:
            if self.available_for_jobs() <= 0:
                raise ApiError("no free slot for new work", status=429)
            row = self._db.execute(
                "SELECT slot_id FROM slots WHERE status='idle' ORDER BY slot_id LIMIT 1"
            ).fetchone()
            slot_id = row["slot_id"]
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
                "target_quota": self.target_quota(),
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
