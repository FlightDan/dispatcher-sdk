"""In-process host admission for active slots, session writers and memory.

Reservations are explicit declared amounts, not measurements or OS limits.
A yielded execution retains its session and memory until confirmed cleanup.
This primitive has no persistence or cross-process recovery; the host must own
those responsibilities before relying on it across host restarts.
Released invocation identities are retained for the pool's lifetime, so a
long-lived host must account for the resulting unbounded identity storage.

Deadlines are finite absolute ``time.monotonic()`` values. ``active`` is a
host-owned callback indicating whether waiting is still authorized. It is
polled outside the pool lock so storage or authority checks cannot block
unrelated admission and resource cleanup. The original deadline is rechecked
after the callback returns.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import threading
import time
from typing import Callable


class AdmissionError(RuntimeError):
    """Admission cannot be granted or an invalid transition was attempted."""


class AdmissionCancelled(AdmissionError):
    """The waiting execution was cancelled or its deadline expired."""


_UNSET_LIMIT = object()


@dataclass
class _Entry:
    role: str
    session: str | None
    memory: int | None
    state: str  # pending, active, yielded


class AdmissionPool:
    """One host's synchronized admission ledger.

    ``acquire`` claims a unique invocation identity while waiting, and removes
    that pending claim on cancellation or error. ``yield_slot`` only frees its
    active slot; ``resume`` reacquires it without changing the reservation.
    ``release(..., cleanup_confirmed=True)`` is the only resource release.
    Callers must not infer cleanup from cancellation or a vanished process.
    """

    def __init__(self, active_capacity: int = 4, *, role_limits: dict[str, int] | None = None,
                 memory_capacity: int | None = None):
        if type(active_capacity) is not int or active_capacity < 1:
            raise ValueError("active capacity must be a positive integer")
        if memory_capacity is not None and (type(memory_capacity) is not int or memory_capacity < 1):
            raise ValueError("memory capacity must be a positive integer or None")
        if role_limits is None:
            role_limits = {}
        if type(role_limits) is not dict:
            raise ValueError("role limits must be a mapping")
        for role, limit in role_limits.items():
            self._identity(role, "role")
            if type(limit) is not int or limit < 1:
                raise ValueError("role limits must be positive integers")
        self._capacity = active_capacity
        self._role_limits = dict(role_limits)
        self._memory_capacity = memory_capacity
        self._entries: dict[str, _Entry] = {}
        self._released: set[str] = set()
        self._condition = threading.Condition()

    def update_limits(
        self,
        *,
        active_capacity: int | None = None,
        role_limits: dict[str, int] | None = None,
        memory_capacity: int | None | object = _UNSET_LIMIT,
    ) -> None:
        if active_capacity is not None and (type(active_capacity) is not int or active_capacity < 1):
            raise ValueError("active capacity must be a positive integer")
        if memory_capacity is not _UNSET_LIMIT and memory_capacity is not None and (
            type(memory_capacity) is not int or memory_capacity < 1
        ):
            raise ValueError("memory capacity must be a positive integer or None")
        if role_limits is not None:
            if type(role_limits) is not dict:
                raise ValueError("role limits must be a mapping")
            for role, limit in role_limits.items():
                self._identity(role, "role")
                if type(limit) is not int or limit < 1:
                    raise ValueError("role limits must be positive integers")
        with self._condition:
            if active_capacity is not None:
                self._capacity = active_capacity
            if role_limits is not None:
                self._role_limits = dict(role_limits)
            if memory_capacity is not _UNSET_LIMIT:
                self._memory_capacity = memory_capacity
            self._condition.notify_all()

    @staticmethod
    def _identity(value, label):
        if type(value) is not str or not value:
            raise ValueError(f"{label} must be a nonempty string")

    @staticmethod
    def _wait_args(deadline, active):
        if type(deadline) not in (int, float) or not math.isfinite(deadline) or not callable(active):
            raise ValueError("finite monotonic deadline and active callback required")

    def _check_wait(self, deadline: float, active: Callable[[], bool]):
        if time.monotonic() >= deadline or not active():
            raise AdmissionCancelled("admission cancelled or deadline expired")

    def _available(self, entry: _Entry, *, resume: bool):
        entries = self._entries.values()
        running = [e for e in entries if e.state == "active"]
        if len(running) >= self._capacity:
            return False
        if sum(e.role == entry.role for e in running) >= self._role_limits.get(entry.role, self._capacity):
            return False
        if resume:
            return True
        reserved = [e for e in self._entries.values() if e.state in ("active", "yielded", "resuming")]
        if entry.session is not None and any(e.session == entry.session for e in reserved):
            return False
        if self._memory_capacity is not None:
            return sum(e.memory for e in reserved) + entry.memory <= self._memory_capacity
        return True

    def _wait(self, entry, deadline, active, *, resume):
        while True:
            if resume and entry.state == "released":
                raise AdmissionCancelled("admission released during resume")
            # Authority checks may read storage or capture a Kernel budget.
            # Do not retain shared capacity ownership while they wait.
            self._condition.release()
            try:
                self._check_wait(deadline, active)
            finally:
                self._condition.acquire()
            # Cleanup may release a resuming entry while its callback runs.
            if resume and entry.state == "released":
                raise AdmissionCancelled("admission released during resume")
            if time.monotonic() >= deadline:
                raise AdmissionCancelled("admission cancelled or deadline expired")
            if self._available(entry, resume=resume):
                entry.state = "active"
                self._condition.notify_all()
                return
            self._condition.wait(min(0.05, max(0, deadline - time.monotonic())))

    def acquire(self, invocation_id: str, role: str, *, session: str | None = None,
                memory: int | None = None, deadline: float, active: Callable[[], bool]):
        self._identity(invocation_id, "invocation_id")
        self._identity(role, "role")
        if session is not None:
            self._identity(session, "session")
        if memory is not None and (type(memory) is not int or memory < 1):
            raise ValueError("memory reservation must be a positive integer or None")
        if self._memory_capacity is not None and (memory is None or memory > self._memory_capacity):
            raise ValueError("a positive reservation within memory capacity is required")
        self._wait_args(deadline, active)
        with self._condition:
            if invocation_id in self._entries or invocation_id in self._released:
                raise AdmissionError("invocation already has an admission claim")
            entry = _Entry(role, session, memory, "pending")
            self._entries[invocation_id] = entry
            try:
                self._wait(entry, deadline, active, resume=False)
            except BaseException:
                del self._entries[invocation_id]
                self._condition.notify_all()
                raise

    def restore(self, invocation_id: str, role: str, *, session: str | None = None,
                memory: int | None = None):
        """Restore an unproven owner as active, even above current capacity.

        Called before dispatch under exclusive host ownership. Over-capacity
        restoration blocks subsequent admissions until cleanup is proven.
        """
        self._identity(invocation_id, "invocation_id")
        self._identity(role, "role")
        if session is not None:
            self._identity(session, "session")
        if memory is not None and (type(memory) is not int or memory < 1):
            raise ValueError("memory reservation must be a positive integer or None")
        if self._memory_capacity is not None and (memory is None or memory > self._memory_capacity):
            raise ValueError("a positive reservation within memory capacity is required")
        with self._condition:
            if invocation_id in self._entries or invocation_id in self._released:
                raise AdmissionError("invocation already has an admission claim")
            self._entries[invocation_id] = _Entry(role, session, memory, "active")
            self._condition.notify_all()

    def yield_slot(self, invocation_id: str):
        with self._condition:
            entry = self._entries.get(invocation_id)
            if entry is None or entry.state != "active":
                raise AdmissionError("invocation has no active slot")
            entry.state = "yielded"
            self._condition.notify_all()

    def retained_memory_blocks(self, invocation_id: str, waiting_ids: set[str]) -> bool:
        """Whether writers waiting on this pending call prevent its admission.

        Only the caller's proven wait predecessors count. Other live writers
        may still finish and release resources, so they cannot prove a cycle.
        This query neither releases reservations nor cancels accepted work.
        """
        with self._condition:
            entry = self._entries.get(invocation_id)
            if self._memory_capacity is None or entry is None or entry.state != "pending":
                return False
            retained = sum(item.memory for identity, item in self._entries.items()
                if identity in waiting_ids and item.state in ("yielded", "resuming"))
            return retained + entry.memory > self._memory_capacity

    def resume(self, invocation_id: str, *, deadline: float, active: Callable[[], bool]):
        self._wait_args(deadline, active)
        with self._condition:
            entry = self._entries.get(invocation_id)
            if entry is None or entry.state != "yielded":
                raise AdmissionError("invocation has not yielded")
            # One resume waiter per invocation; it still retains all resources.
            entry.state = "resuming"
            try:
                self._wait(entry, deadline, active, resume=True)
            except BaseException:
                if entry.state == "resuming":
                    entry.state = "yielded"
                self._condition.notify_all()
                raise

    def release(self, invocation_id: str, *, cleanup_confirmed: bool):
        with self._condition:
            entry = self._entries.get(invocation_id)
            if entry is None or entry.state not in ("active", "yielded", "resuming"):
                raise AdmissionError("invocation has no releasable reservation")
            if cleanup_confirmed is not True:
                raise AdmissionError("confirmed cleanup is required to release resources")
            entry.state = "released"
            del self._entries[invocation_id]
            self._released.add(invocation_id)
            self._condition.notify_all()
