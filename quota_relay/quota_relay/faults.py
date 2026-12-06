"""Deterministic fault-injection seam used by the offline breakpoint checker.

Production code calls :func:`inject` at the exact statement boundaries where a
process could be killed (between the two writes of a logical handover step).
With no hook installed the call is a no-op, so the normal data path is
unaffected. The checker installs a hook that raises *inside* the surrounding
SQLite transaction, which is exactly what an OS process exit mid-write
produces: the transaction is rolled back and the database keeps its pre-crash
state.
"""
from __future__ import annotations

from typing import Callable, Optional


class FaultInjected(Exception):
    """Raised by a checker-installed hook to simulate a crash mid-write."""


_hook: Optional[Callable[[str], None]] = None


def install(hook: Callable[[str], None]) -> None:
    global _hook
    _hook = hook


def clear() -> None:
    global _hook
    _hook = None


def inject(point: str) -> None:
    """Trigger the installed hook at ``point`` (no-op when none is installed)."""
    if _hook is not None:
        _hook(point)
