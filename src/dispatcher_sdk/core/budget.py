"""Hierarchical budget inheritance ledger, memory/concurrency admission, and Resource Meter."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import math
import threading
import time
from typing import Any

import sqlalchemy as sa

from .db import DatabaseManager, sdk_budgets, upsert_row
from .errors import BudgetError


@dataclass(frozen=True, slots=True)
class BudgetSpec:
    seconds: float | None = 3600.0
    agent_calls: int | None = 64
    model_turns: int | None = 128
    tokens: int | None = None
    call_depth: int = 8

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any] | None) -> BudgetSpec:
        if not data:
            return cls()
        sec = data.get("seconds", 3600.0)
        return cls(
            seconds=None if sec is None else float(sec),
            agent_calls=data.get("agent_calls", 64),
            model_turns=data.get("model_turns", 128),
            tokens=data.get("tokens"),
            call_depth=int(data.get("call_depth", 8)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "seconds": self.seconds,
            "agent_calls": self.agent_calls,
            "model_turns": self.model_turns,
            "tokens": self.tokens,
            "call_depth": self.call_depth,
        }


def _min_optional(a: int | float | None, b: int | float | None) -> int | float | None:
    if a is None:
        return b
    if b is None:
        return a
    return a if a <= b else b


class BudgetLedger:
    """Thread-safe + DB-backed hierarchical budget tracker across agent call trees."""

    def __init__(self, db: DatabaseManager) -> None:
        self.db = db

    @contextmanager
    def _tx(self, conn: sa.Connection | None) -> Iterator[sa.Connection]:
        if conn is not None:
            yield conn
        else:
            with self.db.begin() as owned:
                yield owned

    def has_scope(self, scope_id: str) -> bool:
        with self.db.connect() as conn:
            row = conn.execute(
                sa.select(sdk_budgets.c.scope_id).where(sdk_budgets.c.scope_id == scope_id)
            ).first()
            return row is not None

    def initialize_scope(
        self,
        *,
        scope_id: str,
        root_run_id: str,
        configured: BudgetSpec,
        parent_scope_id: str | None = None,
        now: float | None = None,
        conn: sa.Connection | None = None,
        allow_zero_limits: bool = False,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else now
        with self._tx(conn) as tx:
            ex_stmt = sa.select(sdk_budgets).where(sdk_budgets.c.scope_id == scope_id)
            if tx.dialect.name == "postgresql":
                ex_stmt = ex_stmt.with_for_update()
            existing = tx.execute(ex_stmt).mappings().first()
            if existing is not None:
                return self._decode_row(existing)

            effective = configured.to_dict()
            deadline: float | None = None if configured.seconds is None else ts + configured.seconds
            depth_left = int(configured.call_depth)

            if parent_scope_id is not None:
                p_stmt = sa.select(sdk_budgets).where(sdk_budgets.c.scope_id == parent_scope_id)
                if tx.dialect.name == "postgresql":
                    p_stmt = p_stmt.with_for_update()
                prow = tx.execute(p_stmt).mappings().first()
                if prow is None:
                    raise BudgetError(f"parent budget scope {parent_scope_id!r} not found", code="budget_missing_parent")
                p_lim = prow["limits_json"]
                p_used = prow["used_json"]

                p_deadline = p_lim.get("deadline")
                if p_deadline is not None:
                    deadline = p_deadline if deadline is None else min(float(p_deadline), deadline)
                if deadline is not None and deadline <= ts:
                    raise BudgetError("parent deadline already expired", code="budget_deadline_expired")

                p_depth_left = int(p_lim.get("call_depth", 0))
                if p_depth_left <= 0:
                    raise BudgetError("call_depth limit reached", code="budget_call_depth_exceeded")
                depth_left = min(p_depth_left - 1, depth_left)

                for key in ("agent_calls", "model_turns", "tokens"):
                    p_cap = p_lim.get(key)
                    p_u = int(p_used.get(key, 0))
                    p_rem = None if p_cap is None else max(0, int(p_cap) - p_u)
                    effective[key] = _min_optional(p_rem, effective[key])

                if effective["agent_calls"] is not None and int(effective["agent_calls"]) <= 0:
                    raise BudgetError("parent agent_calls budget exhausted", code="budget_agent_calls_exhausted")
                if effective["tokens"] is not None and int(effective["tokens"]) <= 0:
                    raise BudgetError("parent tokens budget exhausted", code="budget_tokens_exhausted")

            if not allow_zero_limits:
                if effective["agent_calls"] is not None and int(effective["agent_calls"]) <= 0:
                    raise BudgetError("agent_calls budget exhausted", code="budget_agent_calls_exhausted")
                if effective["tokens"] is not None and int(effective["tokens"]) <= 0:
                    raise BudgetError("tokens budget exhausted", code="budget_tokens_exhausted")

            limits_payload = {
                "deadline": deadline,
                "seconds": None if deadline is None else max(0.0, deadline - ts),
                "agent_calls": effective["agent_calls"],
                "model_turns": effective["model_turns"],
                "tokens": effective["tokens"],
                "call_depth": depth_left,
            }
            used_payload = {"agent_calls": 0, "model_turns": 0, "tokens": 0}
            reserved_payload = {"agent_calls": 0, "model_turns": 0, "tokens": 0}
            upsert_row(
                tx,
                sdk_budgets,
                values={
                    "scope_id": scope_id,
                    "parent_scope_id": parent_scope_id,
                    "root_run_id": root_run_id,
                    "limits_json": limits_payload,
                    "used_json": used_payload,
                    "reserved_json": reserved_payload,
                    "updated_at": ts,
                },
                conflict_cols=("scope_id",),
                update_cols=(),
            )
            winner = tx.execute(ex_stmt).mappings().one()
            return self._decode_row(winner)

    _TOKEN_BREAKDOWN_KEYS = (
        "input_tokens",
        "output_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
        "reasoning_tokens",
    )

    def charge(
        self,
        scope_id: str,
        *,
        agent_calls: int = 0,
        model_turns: int = 0,
        tokens: int = 0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        reasoning_tokens: int = 0,
        record_actual_on_exceed: bool = False,
        now: float | None = None,
        conn: sa.Connection | None = None,
    ) -> dict[str, Any]:
        """Atomically charge usage up the entire ancestor chain, raising BudgetError if any limit is exceeded."""
        ts = time.time() if now is None else now
        deltas = {"agent_calls": int(agent_calls), "model_turns": int(model_turns), "tokens": int(tokens)}
        breakdown_deltas = {
            "input_tokens": int(input_tokens),
            "output_tokens": int(output_tokens),
            "cache_creation_input_tokens": int(cache_creation_input_tokens),
            "cache_read_input_tokens": int(cache_read_input_tokens),
            "reasoning_tokens": int(reasoning_tokens),
        }
        for k, v in (*deltas.items(), *breakdown_deltas.items()):
            if v < 0:
                raise ValueError(f"negative budget delta for {k}: {v}")
        has_breakdown = any(breakdown_deltas.values())

        exceeded_error: BudgetError | None = None
        with self._tx(conn) as tx:
            chain: list[dict[str, Any]] = []
            cur_id: str | None = scope_id
            while cur_id is not None:
                c_stmt = sa.select(sdk_budgets).where(sdk_budgets.c.scope_id == cur_id)
                if tx.dialect.name == "postgresql":
                    c_stmt = c_stmt.with_for_update()
                row = tx.execute(c_stmt).mappings().first()
                if row is None:
                    raise BudgetError(f"unknown budget scope {cur_id!r}", code="budget_missing_scope")
                chain.append(self._decode_row(row))
                cur_id = row["parent_scope_id"]

            for item in chain:
                lim = item["limits"]
                used = item["used"]
                deadline = lim.get("deadline")
                if deadline is not None and ts >= float(deadline):
                    exceeded_error = BudgetError("execution budget deadline exceeded", code="budget_deadline_expired")
                    break
                for key, delta in deltas.items():
                    if delta <= 0:
                        continue
                    cap = lim.get(key)
                    if cap is not None and int(used.get(key, 0)) + delta > int(cap):
                        exceeded_error = BudgetError(
                            f"{key} budget exceeded in scope {item['scope_id']!r}: "
                            f"{int(used.get(key, 0)) + delta} > {cap}",
                            code=f"budget_{key}_exhausted",
                        )
                        break
                if exceeded_error is not None:
                    break

            if exceeded_error is not None and not record_actual_on_exceed:
                raise exceeded_error

            for item in chain:
                used = dict(item["used"])
                for key, delta in deltas.items():
                    used[key] = int(used.get(key, 0)) + delta
                if has_breakdown or any(k in used for k in self._TOKEN_BREAKDOWN_KEYS):
                    for key, delta in breakdown_deltas.items():
                        used[key] = int(used.get(key, 0)) + delta
                tx.execute(
                    sa.update(sdk_budgets)
                    .where(sdk_budgets.c.scope_id == item["scope_id"])
                    .values(used_json=used, updated_at=ts)
                )
                item["used"] = used
            res_scope = chain[0]
        if exceeded_error is not None:
            raise exceeded_error
        return res_scope

    def refund(
        self,
        scope_id: str,
        *,
        agent_calls: int = 0,
        model_turns: int = 0,
        tokens: int = 0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        reasoning_tokens: int = 0,
        now: float | None = None,
        conn: sa.Connection | None = None,
    ) -> None:
        """Atomically refund previously charged usage deltas up the ancestor chain."""
        ts = time.time() if now is None else now
        deltas = {"agent_calls": int(agent_calls), "model_turns": int(model_turns), "tokens": int(tokens)}
        breakdown_deltas = {
            "input_tokens": int(input_tokens),
            "output_tokens": int(output_tokens),
            "cache_creation_input_tokens": int(cache_creation_input_tokens),
            "cache_read_input_tokens": int(cache_read_input_tokens),
            "reasoning_tokens": int(reasoning_tokens),
        }
        for k, v in (*deltas.items(), *breakdown_deltas.items()):
            if v < 0:
                raise ValueError(f"negative budget refund delta for {k}: {v}")
        if not any(deltas.values()) and not any(breakdown_deltas.values()):
            return
        with self._tx(conn) as tx:
            chain: list[dict[str, Any]] = []
            cur_id: str | None = scope_id
            while cur_id is not None:
                c_stmt = sa.select(sdk_budgets).where(sdk_budgets.c.scope_id == cur_id)
                if tx.dialect.name == "postgresql":
                    c_stmt = c_stmt.with_for_update()
                row = tx.execute(c_stmt).mappings().first()
                if row is None:
                    break
                chain.append(self._decode_row(row))
                cur_id = row["parent_scope_id"]
            for item in chain:
                used = dict(item["used"])
                for key, delta in deltas.items():
                    used[key] = max(0, int(used.get(key, 0)) - delta)
                for key, delta in breakdown_deltas.items():
                    if delta > 0 and key in used:
                        used[key] = max(0, int(used.get(key, 0)) - delta)
                tx.execute(
                    sa.update(sdk_budgets)
                    .where(sdk_budgets.c.scope_id == item["scope_id"])
                    .values(used_json=used, updated_at=ts)
                )

    def snapshot(self, scope_id: str, *, now: float | None = None) -> dict[str, Any]:
        ts = time.time() if now is None else now
        with self.db.connect() as conn:
            row = conn.execute(sa.select(sdk_budgets).where(sdk_budgets.c.scope_id == scope_id)).mappings().first()
            if row is None:
                raise KeyError(scope_id)
            decoded = self._decode_row(row)
        lim = decoded["limits"]
        deadline = lim.get("deadline")
        budget_left = None if deadline is None else max(0.0, float(deadline) - ts)
        decoded["budget_left_seconds"] = budget_left
        return decoded

    @staticmethod
    def format_resource_meter(
        snapshot: Mapping[str, Any],
        *,
        context_tokens: int | None = None,
        context_limit: int | None = None,
    ) -> str:
        """Render the single-line Resource Meter injected into BashHarness turns."""
        lim = snapshot["limits"]
        used = snapshot["used"]
        parts: list[str] = []
        if context_tokens is not None or lim.get("tokens") is not None:
            ctx_used = context_tokens if context_tokens is not None else int(used.get("tokens", 0))
            ctx_cap = context_limit if context_limit is not None else lim.get("tokens")
            if ctx_cap is not None:
                parts.append(f"context: {_fmt_k(ctx_used)}/{_fmt_k(int(ctx_cap))}")
            else:
                parts.append(f"context: {_fmt_k(ctx_used)}")
        t_used = int(used.get("model_turns", 0))
        t_cap = lim.get("model_turns")
        parts.append(f"turns: {t_used}/{t_cap}" if t_cap is not None else f"turns: {t_used}")
        a_used = int(used.get("agent_calls", 0))
        a_cap = lim.get("agent_calls")
        parts.append(f"agent_calls: {a_used}/{a_cap}" if a_cap is not None else f"agent_calls: {a_used}")
        left = snapshot.get("budget_left_seconds")
        if left is not None:
            parts.append(f"budget_left: {int(math.ceil(float(left)))}s")
        return "[" + " | ".join(parts) + "]"

    @staticmethod
    def _decode_row(row: Any) -> dict[str, Any]:
        return {
            "scope_id": str(row["scope_id"]),
            "parent_scope_id": row["parent_scope_id"],
            "root_run_id": str(row["root_run_id"]),
            "limits": row["limits_json"],
            "used": row["used_json"],
            "reserved": row["reserved_json"],
        }


def _fmt_k(val: int) -> str:
    if val >= 1000:
        return f"{val // 1000}k"
    return str(val)


class AdmissionController:
    """In-process memory reservation pool, concurrency slot pool, and wait-cycle deadlock guard."""

    def __init__(
        self,
        *,
        memory_capacity_bytes: int | None = None,
        app_concurrency: int = 4,
        role_concurrency: Mapping[str, int] | None = None,
    ) -> None:
        self.memory_capacity_bytes = memory_capacity_bytes
        self.app_concurrency = max(1, int(app_concurrency))
        self.role_concurrency: dict[str, int] = {
            str(k): max(1, int(v)) for k, v in (role_concurrency or {}).items()
        }
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._memory_reservations: dict[str, int] = {}
        self._active_slots: set[str] = set()
        self._slot_roles: dict[str, str] = {}
        self._waiting_edges: dict[str, set[str]] = {}

    def notify_all(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def reserve_memory(
        self,
        owner_id: str,
        reservation_bytes: int | None,
        *,
        ancestor_ids: tuple[str, ...] = (),
        timeout: float = 5.0,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        if self.memory_capacity_bytes is None or reservation_bytes is None:
            return
        if reservation_bytes > self.memory_capacity_bytes:
            raise BudgetError("memory reservation exceeds application capacity", code="agent_memory_exceeded")
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            if cancel_check is not None and cancel_check():
                raise RuntimeError("invocation cancelled")
            with self._cond:
                used = sum(self._memory_reservations.values())
                if used + reservation_bytes <= self.memory_capacity_bytes:
                    self._memory_reservations[owner_id] = reservation_bytes
                    return
                ancestor_used = sum(self._memory_reservations.get(aid, 0) for aid in ancestor_ids)
                if ancestor_used + reservation_bytes > self.memory_capacity_bytes:
                    raise BudgetError(
                        "retained ancestor memory reservations prevent child admission",
                        code="agent_memory_deadlock",
                    )
                rem = deadline - time.monotonic()
                if rem <= 0:
                    raise BudgetError("timed out waiting for memory reservation", code="agent_memory_timeout")
                self._cond.wait(timeout=min(0.02, rem))

    def release_memory(self, owner_id: str) -> None:
        with self._cond:
            if owner_id in self._memory_reservations:
                del self._memory_reservations[owner_id]
                self._cond.notify_all()

    def acquire_slot(
        self,
        owner_id: str,
        *,
        role: str | None = None,
        timeout: float | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        while True:
            if cancel_check is not None and cancel_check():
                raise RuntimeError("invocation cancelled")
            with self._cond:
                if owner_id in self._active_slots:
                    return
                app_ok = len(self._active_slots) < self.app_concurrency
                role_cap = None if role is None else self.role_concurrency.get(role)
                role_ok = (
                    True
                    if role_cap is None
                    else (sum(1 for r in self._slot_roles.values() if r == role) < role_cap)
                )
                if app_ok and role_ok:
                    self._active_slots.add(owner_id)
                    if role is not None:
                        self._slot_roles[owner_id] = role
                    return
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise BudgetError("timed out waiting for concurrency slot", code="agent_concurrency_timeout")
                    wait_t = min(0.02, rem)
                else:
                    wait_t = 0.02
                self._cond.wait(timeout=wait_t)

    def release_slot(self, owner_id: str) -> None:
        with self._cond:
            removed = owner_id in self._active_slots
            self._active_slots.discard(owner_id)
            self._slot_roles.pop(owner_id, None)
            if removed:
                self._cond.notify_all()

    def admit(
        self,
        owner_id: str,
        *,
        role: str | None = None,
        reservation_bytes: int | None = None,
        ancestor_ids: tuple[str, ...] = (),
        timeout: float | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        """Atomically acquire concurrency slot and memory reservation without hoarding either."""
        need_mem = self.memory_capacity_bytes is not None and reservation_bytes is not None
        if need_mem:
            assert self.memory_capacity_bytes is not None and reservation_bytes is not None
            if reservation_bytes > self.memory_capacity_bytes:
                raise BudgetError("memory reservation exceeds application capacity", code="agent_memory_exceeded")
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        while True:
            if cancel_check is not None and cancel_check():
                raise RuntimeError("invocation cancelled")
            with self._cond:
                slot_held = owner_id in self._active_slots
                app_ok = slot_held or (len(self._active_slots) < self.app_concurrency)
                role_cap = None if role is None else self.role_concurrency.get(role)
                role_ok = (
                    True
                    if (slot_held or role_cap is None)
                    else (sum(1 for r in self._slot_roles.values() if r == role) < role_cap)
                )
                mem_ok = True
                if need_mem and owner_id not in self._memory_reservations:
                    assert self.memory_capacity_bytes is not None and reservation_bytes is not None
                    used = sum(self._memory_reservations.values())
                    if used + reservation_bytes > self.memory_capacity_bytes:
                        ancestor_used = sum(self._memory_reservations.get(aid, 0) for aid in ancestor_ids)
                        if ancestor_used + reservation_bytes > self.memory_capacity_bytes:
                            raise BudgetError(
                                "retained ancestor memory reservations prevent child admission",
                                code="agent_memory_deadlock",
                            )
                        mem_ok = False
                if app_ok and role_ok and mem_ok:
                    if not slot_held:
                        self._active_slots.add(owner_id)
                        if role is not None:
                            self._slot_roles[owner_id] = role
                    if need_mem and owner_id not in self._memory_reservations:
                        assert reservation_bytes is not None
                        self._memory_reservations[owner_id] = reservation_bytes
                    return
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        if not (app_ok and role_ok):
                            raise BudgetError("timed out waiting for concurrency slot", code="agent_concurrency_timeout")
                        raise BudgetError("timed out waiting for memory reservation", code="agent_memory_timeout")
                    wait_t = min(0.02, rem)
                else:
                    wait_t = 0.02
                self._cond.wait(timeout=wait_t)

    def has_slot(self, owner_id: str) -> bool:
        with self._lock:
            return owner_id in self._active_slots

    def register_wait(self, waiter_id: str, target_id: str) -> None:
        with self._lock:
            if waiter_id == target_id or self._reaches(target_id, waiter_id):
                raise BudgetError(
                    f"wait cycle detected between {waiter_id!r} and {target_id!r}",
                    code="agent_wait_cycle",
                )
            self._waiting_edges.setdefault(waiter_id, set()).add(target_id)

    def clear_wait(self, waiter_id: str, target_id: str) -> None:
        with self._lock:
            if waiter_id in self._waiting_edges:
                self._waiting_edges[waiter_id].discard(target_id)
                if not self._waiting_edges[waiter_id]:
                    del self._waiting_edges[waiter_id]

    def _reaches(self, start: str, goal: str) -> bool:
        visited: set[str] = set()
        stack = [start]
        while stack:
            cur = stack.pop()
            if cur == goal:
                return True
            if cur in visited:
                continue
            visited.add(cur)
            stack.extend(self._waiting_edges.get(cur, ()))
        return False


__all__ = [
    "AdmissionController",
    "BudgetLedger",
    "BudgetSpec",
]
