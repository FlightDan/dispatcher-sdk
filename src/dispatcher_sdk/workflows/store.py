"""SQLAlchemy Core workflow store backed by single-DB DatabaseManager (SQLite or PostgreSQL)."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
import json
import threading
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import (
    DatabaseManager,
    upsert_row,
    validate_column_value,
    wf_effects,
    wf_runs,
    wf_snapshots,
    wf_tickets,
    wf_waits,
)
from ..core.errors import canonical_json
from ._run_lease import DriverLease, LeaseLostError
from ._store_ops import WorkflowStoreOps, _json_dumps
from .contracts import ContractError, WorkflowError, WorkflowExecutionError

WORKFLOW_SCHEMA_VERSION = 2


class WorkflowStore(WorkflowStoreOps):
    """Thread-safe, dialect-portable persistence for reactive tickets, snapshots, loops, and decisions."""

    def __init__(self, db: DatabaseManager) -> None:
        self.db = db
        self._local = threading.local()
        self._write_lock = threading.RLock()
        self._driver: ContextVar[DriverLease | None] = ContextVar("workflow_driver", default=None)

    @contextmanager
    def using_lease(self, lease: DriverLease) -> Iterator[None]:
        token = self._driver.set(lease)
        try:
            yield
        finally:
            self._driver.reset(token)

    def current_driver_epoch(self, run_id: str) -> int:
        lease = self._driver.get()
        return lease.driver_epoch if lease is not None and lease.run_id == run_id else 0

    def lock_run(self, conn: sa.Connection, run_id: str, *, control: bool = False) -> Any:
        lease = None if control else self._driver.get()
        stmt = sa.select(wf_runs).where(wf_runs.c.run_id == run_id)
        if lease is not None and lease.run_id == run_id:
            stmt = stmt.where(
                wf_runs.c.driver_owner == lease.owner_id,
                wf_runs.c.driver_epoch == lease.driver_epoch,
                wf_runs.c.reopen_epoch == lease.reopen_epoch,
                wf_runs.c.status.in_(("running", "waiting")),
            )
        if conn.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        row = conn.execute(stmt).mappings().first()
        if row is None and lease is not None and lease.run_id == run_id:
            lease.cancel_event.set()
            raise LeaseLostError(f"workflow driver lost ownership of {run_id!r}")
        return row

    @contextmanager
    def run_transaction(self, run_id: str, *, control: bool = False) -> Iterator[sa.Connection]:
        with self.transaction() as conn:
            self.lock_run(conn, run_id, control=control)
            yield conn

    @contextmanager
    def transaction(self, *, read_only: bool = False) -> Iterator[sa.Connection]:
        nested = getattr(self._local, "tx_conn", None)
        nested_ro = getattr(self._local, "tx_ro", None)
        if nested is not None:
            if not read_only and nested_ro:
                raise WorkflowError("cannot open a write transaction inside a read-only transaction")
            yield nested
            return
        if read_only:
            with self.db.connect() as conn:
                self._local.tx_conn = conn
                self._local.tx_ro = True
                try:
                    yield conn
                finally:
                    self._local.tx_conn = None
                    self._local.tx_ro = None
            return
        after_commit: list[Callable[[], None]] = []
        with self._write_lock, self.db.begin() as conn:
            self._local.after_commit = after_commit
            self._local.tx_conn = conn
            self._local.tx_ro = False
            pending_trace: list[tuple[str, str, str | None, int | None, dict[str, Any] | None]] = []
            self._local.pending_trace = pending_trace
            try:
                yield conn
                for run_id, event_type, ticket_id, rev, payload in pending_trace:
                    self._append_trace(conn, run_id, event_type, ticket_id=ticket_id, rev=rev, payload=payload)
            finally:
                self._local.after_commit = None
                self._local.pending_trace = None
                self._local.tx_conn = None
                self._local.tx_ro = None

        for notify in after_commit:
            notify()

    def _trace(
        self, conn: sa.Connection, run_id: str, event_type: str, *,
        ticket_id: str | None = None, rev: int | None = None, payload: dict[str, Any] | None = None,
    ) -> None:
        self._local.pending_trace.append((run_id, event_type, ticket_id, rev, payload))

    @staticmethod
    def _decode_run(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "workflow_name": str(row["workflow_name"]),
            "status": str(row["status"]),
            "request": row["request_json"],
            "result": row["result_json"],
            "error": row["error_json"],
            "parked_report": row["parked_report_json"],
            "revision": int(row["revision"]),
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
        }

    def create_or_get_run(self, run_id: str, workflow_name: str, request_obj: Any) -> dict[str, Any]:
        now = time.time()
        req_canon = canonical_json(request_obj)
        validate_column_value(wf_runs.c.request_json, request_obj)
        with self.transaction() as conn:
            upsert_row(
                conn, wf_runs, conflict_cols=("run_id",), update_cols=(),
                values={
                    "run_id": run_id, "workflow_name": workflow_name, "status": "running",
                    "request_json": request_obj, "revision": 0, "created_at": now, "updated_at": now,
                },
            )
            row = conn.execute(sa.select(wf_runs).where(wf_runs.c.run_id == run_id)).mappings().one()
            if row["workflow_name"] != workflow_name or canonical_json(row["request_json"]) != req_canon:
                raise ContractError(f"workflow run_id {run_id!r} already exists with different parameters")
            return self._decode_run(row)

    def get_run(self, run_id: str) -> dict[str, Any]:
        with self.transaction(read_only=True) as conn:
            row = conn.execute(sa.select(wf_runs).where(wf_runs.c.run_id == run_id)).mappings().first()
            if row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            return self._decode_run(row)

    def run_snapshot(self, run_id: str) -> tuple[dict[str, Any], dict[str, int], list[str]]:
        items = sa.union_all(
            sa.select(sa.literal("ticket").label("kind"), wf_tickets.c.state.label("item"),
                      sa.func.count().label("n"), sa.cast(sa.literal(0.0), sa.Float()).label("created"))
            .where(wf_tickets.c.run_id == run_id).group_by(wf_tickets.c.state),
            sa.select(sa.literal("wait"), wf_waits.c.wait_key, sa.literal(1), wf_waits.c.created_at)
            .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open"),
        ).subquery()
        stmt = (
            sa.select(wf_runs, items.c.kind, items.c.item, items.c.n)
            .select_from(wf_runs.outerjoin(items, sa.true()))
            .where(wf_runs.c.run_id == run_id)
            .order_by(items.c.kind, items.c.created, items.c.item)
        )
        with self.transaction(read_only=True) as conn:
            rows = conn.execute(stmt).mappings().all()
        if not rows:
            raise KeyError(f"unknown workflow run {run_id!r}")
        counts = {str(row["item"]): int(row["n"]) for row in rows if row["kind"] == "ticket"}
        waits = [str(row["item"]) for row in rows if row["kind"] == "wait"]
        return self._decode_run(rows[0]), counts, waits

    def update_run_status(
        self,
        run_id: str,
        status: str,
        *,
        result: Any = None,
        error: dict[str, Any] | None = None,
        parked_report: dict[str, Any] | None = None,
        allowed_from: Sequence[str] | None = ("running", "waiting"),
        replay_error: bool = False,
    ) -> bool:
        now = time.time()
        with self.run_transaction(run_id) as conn:
            stmt = sa.update(wf_runs).where(wf_runs.c.run_id == run_id)
            if allowed_from is not None:
                stmt = stmt.where(wf_runs.c.status.in_(tuple(allowed_from)))
            res = conn.execute(
                stmt.values(
                    status=status,
                    result_json=result,
                    error_json=error,
                    parked_report_json=parked_report,
                    revision=wf_runs.c.revision + 1,
                    updated_at=now,
                )
            )
            changed = int(res.rowcount or 0) > 0
            if changed and status in ("succeeded", "cancelled"):
                conn.execute(
                    sa.update(wf_waits)
                    .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open")
                    .values(state="released", released_at=now)
                )
            if changed and status in ("succeeded", "failed", "parked_action_required", "cancelled"):
                if replay_error:
                    self._trace(conn, run_id, "replay_error", payload=error)
                self._trace(conn, run_id, "run_finished", payload={**(error or {}), "status": status})
            return changed

    def expire_run(self, run_id: str) -> None:
        error = {"type": "DeadlineExceeded", "message": "workflow deadline exceeded"}
        with self.run_transaction(run_id) as conn:
            if self.update_run_status(run_id, "failed", error=error):
                self._finish_active_tickets(conn, run_id, "failed", error, time.time())

    def increment_assignments(self, run_id: str) -> int:
        key = "__assignments_count__"
        with self.run_transaction(run_id) as conn:
            row = (
                conn.execute(
                    sa.select(wf_effects.c.value_json).where(
                        wf_effects.c.run_id == run_id,
                        wf_effects.c.effect_key == key,
                    )
                )
                .mappings()
                .first()
            )
            next_val = (int(json.loads(row["value_json"])) if row is not None else 0) + 1
            upsert_row(
                conn,
                wf_effects,
                values={
                    "run_id": run_id,
                    "effect_key": key,
                    "value_json": _json_dumps(next_val),
                    "created_at": time.time(),
                },
                conflict_cols=["run_id", "effect_key"],
                update_cols=["value_json"],
            )
            return next_val

    @staticmethod
    def _decode_ticket(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "ticket_id": str(row["ticket_id"]),
            "scope_path": str(row["scope_path"]),
            "role": str(row["role"]),
            "instance_key": row["instance_key"],
            "kind": str(row["kind"]),
            "reworkable": bool(row["reworkable"]),
            "owner_loop_key": row["owner_loop_key"],
            "current_rev": int(row["current_rev"]),
            "settled_rev": int(row["settled_rev"]),
            "state": str(row["state"]),
            "input_digest": str(row["input_digest"]),
            "input_lineage": [tuple(x) for x in row["input_lineage_json"]],
            "payload": row["payload_json"],
            "rework_feedback": row["rework_feedback_json"],
            "last_session_id": row["last_session_id"],
            "last_invocation_id": row["last_invocation_id"],
            "last_head_sha": row["last_head_sha"],
            "error": row["error_json"],
            "updated_at": float(row["updated_at"]),
        }

    def get_ticket(self, run_id: str, ticket_id: str) -> dict[str, Any] | None:
        with self.transaction(read_only=True) as conn:
            row = (
                conn.execute(
                    sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                )
                .mappings()
                .first()
            )
            return None if row is None else self._decode_ticket(row)

    def list_tickets(self, run_id: str) -> list[dict[str, Any]]:
        with self.transaction(read_only=True) as conn:
            rows = (
                conn.execute(
                    sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id).order_by(wf_tickets.c.ticket_id)
                )
                .mappings()
                .all()
            )
            return [self._decode_ticket(r) for r in rows]

    def register_or_invalidate_ticket(
        self,
        *,
        run_id: str,
        ticket_id: str,
        scope_path: str,
        role: str,
        instance_key: str | None,
        kind: str,
        reworkable: bool,
        owner_loop_key: str | None,
        input_digest: str,
        input_lineage: list[list[Any]],
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        now = time.time()
        lineage_list = [[str(tid), int(r)] for tid, r in input_lineage]
        with self.run_transaction(run_id) as conn:
            row = (
                conn.execute(
                    sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                )
                .mappings()
                .first()
            )
            if row is None:
                conn.execute(
                    sa.insert(wf_tickets).values(
                        run_id=run_id,
                        ticket_id=ticket_id,
                        scope_path=scope_path,
                        role=role,
                        instance_key=instance_key,
                        kind=kind,
                        reworkable=1 if reworkable else 0,
                        owner_loop_key=owner_loop_key,
                        current_rev=1,
                        settled_rev=0,
                        state="pending",
                        input_digest=input_digest,
                        input_lineage_json=lineage_list,
                        payload_json=payload,
                        rework_feedback_json=None,
                        last_session_id=None,
                        last_invocation_id=None,
                        last_head_sha=None,
                        error_json=None,
                        updated_at=now,
                    )
                )
                self._trace(
                    conn,
                    run_id,
                    "ticket_created",
                    ticket_id=ticket_id,
                    rev=1,
                    payload={"role": role, "instance_key": instance_key, "kind": kind, "reworkable": reworkable, "input_lineage": input_lineage},
                )
                created = (
                    conn.execute(
                        sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                    )
                    .mappings()
                    .one()
                )
                return self._decode_ticket(created), "created"

            existing = self._decode_ticket(row)
            if existing["state"] == "invalidated":
                conn.execute(
                    sa.update(wf_tickets)
                    .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                    .values(
                        state="pending",
                        input_digest=input_digest,
                        input_lineage_json=lineage_list,
                        payload_json=payload,
                        owner_loop_key=owner_loop_key,
                        error_json=None,
                        updated_at=now,
                    )
                )
                updated = (
                    conn.execute(
                        sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                    )
                    .mappings()
                    .one()
                )
                return self._decode_ticket(updated), "pending"

            if existing["input_digest"] == input_digest:
                if existing["state"] == "settled" and existing["settled_rev"] == existing["current_rev"]:
                    return existing, "cache_hit"
                return existing, "pending"

            if existing["state"] in ("settled", "failed", "parked") or existing["settled_rev"] >= existing["current_rev"]:
                new_rev = max(existing["current_rev"], existing["settled_rev"]) + 1
                conn.execute(
                    sa.update(wf_tickets)
                    .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                    .values(
                        current_rev=new_rev,
                        state="pending",
                        input_digest=input_digest,
                        input_lineage_json=lineage_list,
                        payload_json=payload,
                        error_json=None,
                        owner_loop_key=owner_loop_key,
                        updated_at=now,
                    )
                )
                self._trace(
                    conn,
                    run_id,
                    "ticket_invalidated",
                    ticket_id=ticket_id,
                    rev=new_rev,
                    payload={"role": role, "instance_key": instance_key, "from_rev": existing["current_rev"], "to_rev": new_rev, "reason": "upstream_lineage_changed", "input_lineage": input_lineage},
                )
                updated = (
                    conn.execute(
                        sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                    )
                    .mappings()
                    .one()
                )
                return self._decode_ticket(updated), "invalidated"

            if existing["state"] in ("running", "waiting"):
                return existing, existing["state"]

            conn.execute(
                sa.update(wf_tickets)
                .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                .values(
                    input_digest=input_digest,
                    input_lineage_json=lineage_list,
                    payload_json=payload,
                    owner_loop_key=owner_loop_key,
                    updated_at=now,
                )
            )
            updated = (
                conn.execute(
                    sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
                )
                .mappings()
                .one()
            )
            return self._decode_ticket(updated), "pending"

    def claim_ticket_for_execution(self, run_id: str, ticket_id: str, expected_rev: int) -> bool:
        with self.run_transaction(run_id) as conn:
            run_st = conn.execute(sa.select(wf_runs.c.status).where(wf_runs.c.run_id == run_id)).scalar_one_or_none()
            if run_st != "running":
                return False
            res = conn.execute(
                sa.update(wf_tickets)
                .where(
                    wf_tickets.c.run_id == run_id,
                    wf_tickets.c.ticket_id == ticket_id,
                    wf_tickets.c.state == "pending",
                    wf_tickets.c.current_rev == int(expected_rev),
                )
                .values(state="running", updated_at=time.time())
            )
            return int(res.rowcount or 0) == 1

    def set_ticket_state(
        self,
        run_id: str,
        ticket_id: str,
        state: str,
        *,
        error: dict[str, Any] | None = None,
        expected_rev: int | None = None,
    ) -> None:
        with self.run_transaction(run_id) as conn:
            run_st = conn.execute(sa.select(wf_runs.c.status).where(wf_runs.c.run_id == run_id)).scalar_one_or_none()
            if run_st == "cancelled":
                return
            stmt = sa.update(wf_tickets).where(
                wf_tickets.c.run_id == run_id,
                wf_tickets.c.ticket_id == ticket_id,
                wf_tickets.c.state != "cancelled",
            )
            if expected_rev is not None:
                stmt = stmt.where(wf_tickets.c.current_rev == int(expected_rev))
            conn.execute(
                stmt.values(state=state, error_json=error, updated_at=time.time())
            )

    def settle_ticket(
        self,
        *,
        run_id: str,
        ticket_id: str,
        rev: int,
        role: str,
        instance_key: str | None,
        input_digest: str,
        input_lineage: Sequence[tuple[str, int]],
        data: Any,
        artifacts: dict[str, dict[str, Any]],
        git_commit: dict[str, Any] | None,
        session_id: str | None,
        invocation_id: str | None,
        waived: bool = False,
        allow_cancelled_ticket: bool = False,
    ) -> dict[str, Any]:
        now = time.time()
        head_sha = None if git_commit is None else git_commit.get("head_sha")
        with self.run_transaction(run_id) as conn:
            run_st = conn.execute(sa.select(wf_runs.c.status).where(wf_runs.c.run_id == run_id)).scalar_one_or_none()
            if run_st == "cancelled":
                raise WorkflowExecutionError("workflow cancelled", ticket_id=ticket_id, error_type="Cancelled")
            t_stmt = sa.select(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
            if conn.dialect.name == "postgresql":
                t_stmt = t_stmt.with_for_update()
            row = conn.execute(t_stmt).mappings().first()
            if row is None:
                raise KeyError(f"unknown ticket {ticket_id!r}")
            if str(row["state"]) == "cancelled" and not allow_cancelled_ticket:
                raise WorkflowExecutionError("workflow cancelled", ticket_id=ticket_id, error_type="Cancelled")
            lineage_list = [[str(tid), int(r)] for tid, r in input_lineage]
            validate_column_value(wf_snapshots.c.data_json, data)
            validate_column_value(wf_snapshots.c.artifacts_json, artifacts)
            values = {
                "run_id": run_id,
                "ticket_id": ticket_id,
                "rev": rev,
                "role": role,
                "instance_key": instance_key,
                "input_digest": input_digest,
                "input_lineage_json": lineage_list,
                "data_json": data,
                "artifacts_json": artifacts,
                "git_commit_json": git_commit,
                "session_id": session_id,
                "invocation_id": invocation_id,
                "waived": 1 if waived else 0,
                "created_at": now,
            }
            snap_stmt = sa.select(wf_snapshots).where(
                wf_snapshots.c.run_id == run_id, wf_snapshots.c.ticket_id == ticket_id, wf_snapshots.c.rev == rev
            )
            existing = conn.execute(snap_stmt).mappings().first()
            if existing is not None:
                json_fields = {"input_lineage_json", "data_json", "artifacts_json", "git_commit_json"}
                previous = {
                    key: _json_dumps(existing[key]) if key in json_fields and existing[key] is not None else existing[key]
                    for key in values if key != "created_at"
                }
                current = {
                    key: _json_dumps(values[key]) if key in json_fields and values[key] is not None else values[key]
                    for key in previous
                }
                if any(current[key] != value for key, value in previous.items()):
                    raise ContractError(f"conflicting settlement for immutable snapshot {ticket_id} v{rev}")
                return self._decode_snapshot(existing)

            if int(row["current_rev"]) != rev:
                raise ContractError(f"stale settlement for {ticket_id} v{rev} (current_rev={row['current_rev']})")

            conn.execute(sa.insert(wf_snapshots).values(**values))
            update_where = [
                wf_tickets.c.run_id == run_id,
                wf_tickets.c.ticket_id == ticket_id,
                wf_tickets.c.current_rev == rev,
            ]
            if not allow_cancelled_ticket:
                update_where.append(wf_tickets.c.state != "cancelled")
            res = conn.execute(
                sa.update(wf_tickets)
                .where(*update_where)
                .values(
                    settled_rev=rev,
                    state="settled",
                    error_json=None,
                    last_session_id=session_id if session_id is not None else wf_tickets.c.last_session_id,
                    last_invocation_id=invocation_id if invocation_id is not None else wf_tickets.c.last_invocation_id,
                    last_head_sha=head_sha if head_sha is not None else wf_tickets.c.last_head_sha,
                    updated_at=now,
                )
            )
            if int(res.rowcount or 0) != 1:
                raise WorkflowExecutionError("ticket state changed concurrently during settlement", ticket_id=ticket_id)
            conn.execute(
                sa.delete(wf_effects).where(
                    wf_effects.c.run_id == run_id,
                    wf_effects.c.effect_key == f"__attempt__:{ticket_id}",
                )
            )
            self._trace(
                conn,
                run_id,
                "ticket_settled",
                ticket_id=ticket_id,
                rev=rev,
                payload={"role": role, "instance_key": instance_key, "artifacts": sorted(artifacts.keys()), "git_commit": git_commit, "session_id": session_id, "invocation_id": invocation_id, "waived": waived, "input_lineage": lineage_list},
            )
            snap_row = (
                conn.execute(
                    sa.select(wf_snapshots).where(
                        wf_snapshots.c.run_id == run_id, wf_snapshots.c.ticket_id == ticket_id, wf_snapshots.c.rev == rev
                    )
                )
                .mappings()
                .one()
            )
            return self._decode_snapshot(snap_row)

    @staticmethod
    def _decode_snapshot(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "ticket_id": str(row["ticket_id"]),
            "rev": int(row["rev"]),
            "role": str(row["role"]),
            "instance_key": row["instance_key"],
            "input_digest": str(row["input_digest"]),
            "input_lineage": [(str(x[0]), int(x[1])) for x in row["input_lineage_json"]],
            "data": row["data_json"],
            "artifacts": row["artifacts_json"],
            "git_commit": row["git_commit_json"],
            "session_id": row["session_id"],
            "invocation_id": row["invocation_id"],
            "waived": bool(row["waived"]),
            "created_at": float(row["created_at"]),
        }

    def get_snapshot(self, run_id: str, ticket_id: str, rev: int | None = None) -> dict[str, Any] | None:
        with self.transaction(read_only=True) as conn:
            stmt = sa.select(wf_snapshots).where(
                wf_snapshots.c.run_id == run_id, wf_snapshots.c.ticket_id == ticket_id
            )
            if rev is None:
                stmt = stmt.order_by(wf_snapshots.c.rev.desc()).limit(1)
            else:
                stmt = stmt.where(wf_snapshots.c.rev == rev)
            row = conn.execute(stmt).mappings().first()
            return None if row is None else self._decode_snapshot(row)


__all__ = ["WORKFLOW_SCHEMA_VERSION", "WorkflowStore", "_json_dumps"]
