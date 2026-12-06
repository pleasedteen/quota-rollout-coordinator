"""Tiny explicit-transaction helper for the manual-mode SQLite connections."""
from __future__ import annotations

import sqlite3


class Transaction:
    """``with Transaction(db):`` commits on success and rolls back on any exit.

    ``BEGIN IMMEDIATE`` takes the write lock up front, so a hook- or signal-
    induced exception leaves the database exactly as it was before the block:
    every logical step that touches two rows either lands completely or not at
    all.
    """

    def __init__(self, db: sqlite3.Connection):
        self._db = db

    def __enter__(self) -> "Transaction":
        self._db.execute("BEGIN IMMEDIATE")
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is None:
            self._db.execute("COMMIT")
        else:
            self._db.execute("ROLLBACK")
        return False
