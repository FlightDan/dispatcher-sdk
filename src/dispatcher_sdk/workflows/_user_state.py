"""User-declared transactional state/counters and inline branch fault capture."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from copy import deepcopy
import time
from typing import TYPE_CHECKING, Any, Generic, TypeVar

import sqlalchemy as sa

from ..core.db import upsert_row, wf_effects, wf_tickets
from ._store_ops import _check_handle_limit, _json_dumps
from ._triad_codec import Ticket, _SuspendWorkflow
from .contracts import ContractError, Snapshot, WorkflowExecutionError, validate_schema

if TYPE_CHECKING:
    from ._dsl import WorkflowContext
    from .store import WorkflowStore

T = TypeVar("T")


class TicketFaultError(WorkflowExecutionError):
    """Structured branch fault surfaced inline on ``Snapshot.fault`` or raised when unchecked."""

    def __init__(
        self,
        message: str,
        *,
        ticket_id: str,
        role: str,
        instance_key: str | None = None,
        rev: int = 1,
        attempt: int = 1,
        error: Mapping[str, Any] | None = None,
        dirty_paths: Sequence[str] = (),
        last_head_sha: str | None = None,
    ) -> None:
        err_doc = dict(error or {})
        err_type = str(err_doc.get("error_type") or err_doc.get("type") or "TicketFaultError")
        details = err_doc.get("details") if isinstance(err_doc.get("details"), dict) else None
        super().__init__(message, ticket_id=ticket_id, error_type=err_type, details=details)
        self.ticket_id: str = ticket_id
        self.role = role
        self.instance_key = instance_key
        self.rev = int(rev)
        self.attempt = int(attempt)
        self.error = err_doc
        self.dirty_paths = tuple(str(p) for p in dirty_paths)
        self.last_head_sha = last_head_sha


class SnapshotBatch(list[Snapshot[T]], Generic[T]):
    """Ordered ``ctx.all(...)`` result list carrying batch ``.ok`` / ``.fault`` status."""

    def __init__(self, items: Iterable[Snapshot[T]] = (), *, fault: TicketFaultError | None = None) -> None:
        super().__init__(items)
        self._fault = fault

    @property
    def ok(self) -> bool:
        return self._fault is None

    @property
    def fault(self) -> TicketFaultError | None:
        return self._fault


def _state_effect_key(ctx: WorkflowContext, name: str, *, reset_on_reopen: bool) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ContractError("state variable name must be a non-empty string")
    scope = f"e{ctx.reopen_epoch}" if reset_on_reopen else "global"
    return f"__state__:{scope}:{ctx.scope_path}:{name}"


class DurableVar(Generic[T]):
    """Replay-safe transactional state cell persisted to ``wf_effects`` on causal commit."""

    def __init__(self, ctx: WorkflowContext, name: str, initial: T, *, reset_on_reopen: bool = False) -> None:
        self._ctx = ctx
        self.name = name
        self.reset_on_reopen = bool(reset_on_reopen)
        self._initial = deepcopy(validate_schema(initial, None, path=f"state.{name}.initial"))
        self._key = _state_effect_key(ctx, name, reset_on_reopen=self.reset_on_reopen)
        _check_handle_limit(_json_dumps(self._initial), f"state.{name}")

    @property
    def value(self) -> T:
        return self.get()

    def get(self) -> T:
        overlay = self._ctx._state_overlay
        if self._key in overlay:
            return deepcopy(overlay[self._key])
        found, committed = self._ctx.engine.store.get_effect(self._ctx.run_id, self._key)
        if found:
            return deepcopy(committed)
        return deepcopy(self._initial)

    def set(self, value: T) -> T:
        validated = validate_schema(value, None, path=f"state.{self.name}")
        _check_handle_limit(_json_dumps(validated), f"state.{self.name}")
        self._ctx._state_overlay[self._key] = deepcopy(validated)
        return deepcopy(validated)

    def reset(self) -> T:
        return self.set(deepcopy(self._initial))

    def __repr__(self) -> str:
        return f"DurableVar({self.name!r}, value={self.get()!r}, reset_on_reopen={self.reset_on_reopen})"


class DurableCounter(DurableVar[int]):
    """Replay-safe transactional integer counter supporting ``+=`` and numeric comparisons."""

    def __init__(self, ctx: WorkflowContext, name: str, initial: int = 0, *, reset_on_reopen: bool = False) -> None:
        if not isinstance(initial, int) or isinstance(initial, bool):
            raise ContractError(f"counter {name!r} initial value must be int, got {type(initial).__name__}")
        super().__init__(ctx, name, int(initial), reset_on_reopen=reset_on_reopen)

    def get(self) -> int:
        val = super().get()
        if not isinstance(val, int) or isinstance(val, bool):
            raise ContractError(f"counter {self.name!r} holds non-int value {val!r}")
        return int(val)

    def inc(self, delta: int = 1) -> int:
        if not isinstance(delta, int) or isinstance(delta, bool):
            raise ContractError(f"counter delta must be int, got {type(delta).__name__}")
        return self.set(self.get() + int(delta))

    def __iadd__(self, delta: int) -> DurableCounter:  # type: ignore[misc]
        self.inc(delta)
        return self

    def __isub__(self, delta: int) -> DurableCounter:  # type: ignore[misc]
        if not isinstance(delta, int) or isinstance(delta, bool):
            raise ContractError(f"counter delta must be int, got {type(delta).__name__}")
        self.inc(-int(delta))
        return self

    def __int__(self) -> int:
        return self.get()

    def __index__(self) -> int:
        return self.get()

    def __bool__(self) -> bool:
        return self.get() != 0

    def _cmp_val(self, other: object) -> int | None:
        if isinstance(other, DurableCounter):
            return other.get()
        if isinstance(other, int) and not isinstance(other, bool):
            return int(other)
        return None

    def __add__(self, other: int | DurableCounter) -> int:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() + rhs

    def __radd__(self, other: int | DurableCounter) -> int:
        return self.__add__(other)

    def __sub__(self, other: int | DurableCounter) -> int:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() - rhs

    def __rsub__(self, other: int | DurableCounter) -> int:
        lhs = self._cmp_val(other)
        return NotImplemented if lhs is None else lhs - self.get()

    def __eq__(self, other: object) -> bool:
        rhs = self._cmp_val(other)
        return self.get() == rhs if rhs is not None else False

    def __lt__(self, other: int | DurableCounter) -> bool:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() < rhs

    def __le__(self, other: int | DurableCounter) -> bool:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() <= rhs

    def __gt__(self, other: int | DurableCounter) -> bool:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() > rhs

    def __ge__(self, other: int | DurableCounter) -> bool:
        rhs = self._cmp_val(other)
        return NotImplemented if rhs is None else self.get() >= rhs

    def __repr__(self) -> str:
        return f"DurableCounter({self.name!r}, value={self.get()}, reset_on_reopen={self.reset_on_reopen})"


def flush_state_overlay(conn: sa.Connection, ctx: WorkflowContext) -> None:
    """Persist pending in-memory ``ctx._state_overlay`` updates inside the active DB transaction."""
    overlay = ctx._state_overlay
    if not overlay:
        return
    now = time.time()
    for ek, val in list(overlay.items()):
        upsert_row(
            conn,
            wf_effects,
            values={"run_id": ctx.run_id, "effect_key": ek, "value_json": _json_dumps(val), "created_at": now},
            conflict_cols=["run_id", "effect_key"],
            update_cols=["value_json"],
        )
    after_commit = getattr(ctx.engine.store._local, "after_commit", None)
    if isinstance(after_commit, list):
        after_commit.append(overlay.clear)
    else:
        overlay.clear()


def _mark_ticket_inline_fault(store: WorkflowStore, run_id: str, row: Mapping[str, Any]) -> dict[str, Any]:
    payload = row.get("payload")
    if isinstance(payload, Mapping) and not payload.get("_sdk_inline_fault"):
        new_payload = {**payload, "_sdk_inline_fault": True}
        with store.run_transaction(run_id) as conn:
            conn.execute(
                sa.update(wf_tickets)
                .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == row["ticket_id"])
                .values(payload_json=new_payload, updated_at=time.time())
            )
        return {**row, "payload": new_payload}
    return dict(row)


def ticket_fault_from_row(row: Mapping[str, Any]) -> TicketFaultError:
    err = dict(row.get("error") or {})
    tid = str(row["ticket_id"])
    msg = str(err.get("message") or f"ticket {tid} faulted")
    dirty = tuple(str(p) for p in (err.get("dirty_paths") or ()))
    attempt = int(err.get("attempt") or 1)
    return TicketFaultError(
        msg,
        ticket_id=tid,
        role=str(row["role"]),
        instance_key=row.get("instance_key"),
        rev=int(row["current_rev"]),
        attempt=attempt,
        error=err,
        dirty_paths=dirty,
        last_head_sha=row.get("last_head_sha"),
    )


def resolve_single_ticket(ctx: WorkflowContext, ticket: Ticket[Any]) -> Snapshot[Any]:
    store = ctx.engine.store
    row = store.get_ticket(ctx.run_id, ticket.ticket_id)
    if row is not None and ctx._inline_faults_depth > 0 and row["state"] in ("pending", "running", "invalidated"):
        row = _mark_ticket_inline_fault(store, ctx.run_id, row)
    if row is not None and row["state"] == "faulted" and int(row["current_rev"]) == int(ticket.rev):
        fault_err = ticket_fault_from_row(row)
        if ctx._inline_faults_depth > 0:
            return Snapshot(
                ticket_id=ticket.ticket_id,
                rev=ticket.rev,
                role=str(row["role"]),
                instance_key=row.get("instance_key"),
                data=None,
                fault=fault_err,
            )
        raise fault_err
    if row is None or row["settled_rev"] < ticket.rev or row["state"] != "settled":
        ctx._suspended_in_pass = True
        raise _SuspendWorkflow([ticket.ticket_id])
    snap_row = store.get_snapshot(ctx.run_id, ticket.ticket_id, ticket.rev)
    if snap_row is None:
        ctx._suspended_in_pass = True
        raise _SuspendWorkflow([ticket.ticket_id])
    pair = (ticket.ticket_id, int(ticket.rev))
    if pair not in ctx._resolved_lineage:
        ctx._resolved_lineage.append(pair)
    if row["settled_rev"] == ticket.rev and row["current_rev"] == ticket.rev:
        store.record_trace(
            ctx.run_id,
            "ticket_cache_hit",
            ticket_id=ticket.ticket_id,
            rev=ticket.rev,
            payload={"role": row["role"], "instance_key": row["instance_key"]},
        )
    return ctx.engine._hydrate_snapshot(snap_row)


def resolve_ticket_batch(ctx: WorkflowContext, tickets: Sequence[Ticket[Any]]) -> SnapshotBatch[Any]:
    store = ctx.engine.store
    rows: list[tuple[Ticket[Any], dict[str, Any] | None]] = []
    for t in tickets:
        row = store.get_ticket(ctx.run_id, t.ticket_id)
        if row is not None and ctx._inline_faults_depth > 0 and row["state"] in ("pending", "running", "invalidated"):
            row = _mark_ticket_inline_fault(store, ctx.run_id, row)
        rows.append((t, row))

    in_flight = [
        t.ticket_id
        for t, r in rows
        if r is not None and r["state"] in ("running", "supervising") and int(r["current_rev"]) == int(t.rev)
    ]
    if in_flight:
        unsettled = [
            t.ticket_id
            for t, r in rows
            if r is None or (r["state"] != "faulted" and (r["state"] != "settled" or r["settled_rev"] < t.rev))
        ]
        ctx._suspended_in_pass = True
        raise _SuspendWorkflow(unsettled or in_flight)

    if ctx._inline_faults_depth > 0:
        for t, r in rows:
            if r is not None and r["state"] == "faulted" and int(r["current_rev"]) == int(t.rev):
                return SnapshotBatch((), fault=ticket_fault_from_row(r))

    missing: list[str] = []
    results: list[Snapshot[Any]] = []
    for t, _ in rows:
        try:
            results.append(resolve_single_ticket(ctx, t))
        except _SuspendWorkflow as susp:
            missing.extend(susp.waiting_ticket_ids)
    if missing:
        ctx._suspended_in_pass = True
        raise _SuspendWorkflow(missing)
    return SnapshotBatch(results, fault=None)


__all__ = [
    "DurableCounter", "DurableVar", "SnapshotBatch", "TicketFaultError",
    "flush_state_overlay", "resolve_single_ticket", "resolve_ticket_batch",
    "ticket_fault_from_row",
]
