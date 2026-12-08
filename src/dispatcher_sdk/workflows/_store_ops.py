"""Mixin containing effect, wait, converge loop, decision, and trace operations for WorkflowStore."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import AbstractContextManager
import json
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import (
    DatabaseManager,
    upsert_row,
    wf_converge_loops,
    wf_decisions,
    wf_effects,
    wf_runs,
    wf_snapshots,
    wf_tickets,
    wf_trace,
    wf_waits,
)
from ..core.errors import MAX_DB_HANDLE_BYTES, canonical_json
from ..core.machines import TicketLineageMachine
from .contracts import ContractError

_UNSET: Any = object()


def _check_handle_limit(raw_json: str, label: str) -> None:
    size = len(raw_json.encode("utf-8"))
    if size >= MAX_DB_HANDLE_BYTES:
        raise ContractError(
            f"{label} exceeds <16 KiB database handle limit ({size} >= {MAX_DB_HANDLE_BYTES}); "
            "offload large payloads to CAS ArtifactHandle or bare Git"
        )


def _json_dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class WorkflowStoreOps:
    """Mixin implementing loop, decision, wait, effect, attempt, and trace queries over WorkflowStore."""

    db: DatabaseManager

    def transaction(self, *, read_only: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def run_transaction(self, run_id: str, *, control: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def get_effect(self, run_id: str, effect_key: str) -> tuple[bool, Any]:
        with self.transaction(read_only=True) as conn:
            row = (
                conn.execute(
                    sa.select(wf_effects.c.value_json).where(
                        wf_effects.c.run_id == run_id, wf_effects.c.effect_key == effect_key
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return False, None
            return True, json.loads(row["value_json"])

    def put_effect(self, run_id: str, effect_key: str, value: Any) -> Any:
        encoded = _json_dumps(value)
        _check_handle_limit(encoded, f"effect value ({effect_key})")
        with self.run_transaction(run_id) as conn:
            existing = (
                conn.execute(
                    sa.select(wf_effects.c.value_json).where(
                        wf_effects.c.run_id == run_id, wf_effects.c.effect_key == effect_key
                    )
                )
                .mappings()
                .first()
            )
            if existing is not None:
                return json.loads(existing["value_json"])
            conn.execute(
                sa.insert(wf_effects).values(
                    run_id=run_id, effect_key=effect_key, value_json=encoded, created_at=time.time()
                )
            )
            return value

    def open_wait(self, run_id: str, wait_key: str, payload: Any = None) -> None:
        payload_json = _json_dumps(payload)
        _check_handle_limit(payload_json, f"wait payload ({wait_key})")
        with self.run_transaction(run_id) as conn:
            upsert_row(
                conn,
                wf_waits,
                values={
                    "run_id": run_id,
                    "wait_key": wait_key,
                    "state": "open",
                    "payload_json": payload_json,
                    "created_at": time.time(),
                    "released_at": None,
                },
                conflict_cols=["run_id", "wait_key"],
                update_cols=["state", "payload_json", "released_at"],
            )

    def release_wait(self, run_id: str, wait_key: str, payload: Any = None) -> bool:
        from ._run_lease import release_wait_atomic

        return release_wait_atomic(self, run_id, wait_key, payload=payload)

    def get_wait(self, run_id: str, wait_key: str) -> dict[str, Any] | None:
        with self.transaction(read_only=True) as conn:
            row = (
                conn.execute(
                    sa.select(wf_waits).where(wf_waits.c.run_id == run_id, wf_waits.c.wait_key == wait_key)
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            return {
                "run_id": str(row["run_id"]),
                "wait_key": str(row["wait_key"]),
                "state": str(row["state"]),
                "payload": None if row["payload_json"] is None else json.loads(row["payload_json"]),
                "created_at": float(row["created_at"]),
                "released_at": row["released_at"],
            }

    def list_open_waits(self, run_id: str) -> list[dict[str, Any]]:
        with self.transaction(read_only=True) as conn:
            rows = (
                conn.execute(
                    sa.select(wf_waits)
                    .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open")
                    .order_by(wf_waits.c.created_at)
                )
                .mappings()
                .all()
            )
            return [
                {
                    "run_id": str(row["run_id"]),
                    "wait_key": str(row["wait_key"]),
                    "state": str(row["state"]),
                    "payload": None if row["payload_json"] is None else json.loads(row["payload_json"]),
                    "created_at": float(row["created_at"]),
                    "released_at": row["released_at"],
                }
                for row in rows
            ]

    @staticmethod
    def _decode_loop(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "loop_key": str(row["loop_key"]),
            "current_round": int(row["current_round"]),
            "max_rounds": row["max_rounds"],
            "stagnant_rounds": int(row["stagnant_rounds"]),
            "best_metric": None if row["best_metric_json"] is None else json.loads(row["best_metric_json"]),
            "target_rework_counts": json.loads(row["target_rework_counts_json"]),
            "state": str(row["state"]),
            "converged_round": row["converged_round"],
            "converged_input_digest": row["input_digest"],
            "input_digest": row["input_digest"],
            "tripped_reason": row["tripped_reason"],
            "blocker_report": None if row["blocker_report_json"] is None else json.loads(row["blocker_report_json"]),
        }

    def get_or_create_loop(self, run_id: str, loop_key: str, *, max_rounds: int | None = None) -> dict[str, Any]:
        with self.run_transaction(run_id) as conn:
            row = (
                conn.execute(
                    sa.select(wf_converge_loops).where(
                        wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                conn.execute(
                    sa.insert(wf_converge_loops).values(
                        run_id=run_id,
                        loop_key=loop_key,
                        current_round=1,
                        max_rounds=max_rounds,
                        state="active",
                        converged_round=None,
                        input_digest=None,
                        stagnant_rounds=0,
                        best_metric_json=None,
                        target_rework_counts_json="{}",
                        tripped_reason=None,
                        blocker_report_json=None,
                    )
                )
                row = (
                    conn.execute(
                        sa.select(wf_converge_loops).where(
                            wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key
                        )
                    )
                    .mappings()
                    .one()
                )
            return self._decode_loop(row)

    def mark_loop_converged(
        self, run_id: str, loop_key: str, converged_round: int, *, input_digest: str | None = None
    ) -> None:
        with self.run_transaction(run_id) as conn:
            conn.execute(
                sa.update(wf_converge_loops)
                .where(
                    wf_converge_loops.c.run_id == run_id,
                    wf_converge_loops.c.loop_key == loop_key,
                    wf_converge_loops.c.state == "active",
                )
                .values(
                    state="converged",
                    converged_round=int(converged_round),
                    input_digest=(input_digest if input_digest is not None else wf_converge_loops.c.input_digest),
                )
            )

    def reopen_loop(self, run_id: str, loop_key: str, *, force_bump: bool = False, control: bool = False) -> int:
        with self.run_transaction(run_id, control=control) as conn:
            row = (
                conn.execute(
                    sa.select(
                        wf_converge_loops.c.current_round,
                        wf_converge_loops.c.converged_round,
                        wf_converge_loops.c.state,
                    ).where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key)
                )
                .mappings()
                .first()
            )
            if row is None:
                return 1
            cur_r = int(row["current_round"])
            if row["state"] == "converged" or force_bump:
                new_r = max(cur_r, int(row["converged_round"] or cur_r)) + 1
                conn.execute(
                    sa.update(wf_converge_loops)
                    .where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key)
                    .values(state="active", current_round=new_r, converged_round=None, input_digest=None)
                )
                return new_r
            return cur_r

    def get_reopen_epoch(self, run_id: str) -> int:
        with self.transaction(read_only=True) as conn:
            return int(conn.execute(
                sa.select(wf_runs.c.reopen_epoch).where(wf_runs.c.run_id == run_id)
            ).scalar_one_or_none() or 0)

    def _read_ticket_attempt_scope(self, conn: sa.Connection, run_id: str, ticket_id: str) -> tuple[int, int]:
        t_row = conn.execute(
            sa.select(wf_tickets.c.settled_rev).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == ticket_id)
        ).first()
        settled_rev = int(t_row[0]) if t_row is not None else 0
        reopen_epoch = int(conn.execute(
            sa.select(wf_runs.c.reopen_epoch).where(wf_runs.c.run_id == run_id)
        ).scalar_one_or_none() or 0)
        return settled_rev, reopen_epoch

    @staticmethod
    def _decode_scoped_attempt(raw_json: str | None, settled_rev: int, reopen_epoch: int) -> int:
        if not raw_json:
            return 0
        val = json.loads(raw_json)
        if isinstance(val, dict):
            if int(val.get("settled_rev", -1)) == settled_rev and int(val.get("reopen_epoch", -1)) == reopen_epoch:
                return int(val.get("count") or 0)
            return 0
        if isinstance(val, (int, float)) and not isinstance(val, bool) and settled_rev == 0 and reopen_epoch == 0:
            return int(val)
        return 0

    def get_ticket_attempts(self, run_id: str, ticket_id: str) -> int:
        key = f"__attempt__:{ticket_id}"
        with self.transaction(read_only=True) as conn:
            settled_rev, reopen_epoch = self._read_ticket_attempt_scope(conn, run_id, ticket_id)
            row = conn.execute(
                sa.select(wf_effects.c.value_json).where(wf_effects.c.run_id == run_id, wf_effects.c.effect_key == key)
            ).first()
            return self._decode_scoped_attempt(row[0] if row is not None else None, settled_rev, reopen_epoch)

    def increment_ticket_attempt(self, run_id: str, ticket_id: str) -> int:
        key = f"__attempt__:{ticket_id}"
        with self.run_transaction(run_id) as conn:
            settled_rev, reopen_epoch = self._read_ticket_attempt_scope(conn, run_id, ticket_id)
            row = conn.execute(
                sa.select(wf_effects.c.value_json).where(wf_effects.c.run_id == run_id, wf_effects.c.effect_key == key)
            ).first()
            cur_val = self._decode_scoped_attempt(row[0] if row is not None else None, settled_rev, reopen_epoch)
            next_val = cur_val + 1
            upsert_row(
                conn,
                wf_effects,
                values={
                    "run_id": run_id,
                    "effect_key": key,
                    "value_json": _json_dumps(
                        {"count": next_val, "settled_rev": settled_rev, "reopen_epoch": reopen_epoch}
                    ),
                    "created_at": time.time(),
                },
                conflict_cols=["run_id", "effect_key"],
                update_cols=["value_json"],
            )
            return next_val

    def unblock_waiting_tickets(self, run_id: str, wait_key: str) -> int:
        now = time.time()
        unblocked = 0
        with self.run_transaction(run_id) as conn:
            rows = (
                conn.execute(
                    sa.select(
                        wf_tickets.c.ticket_id,
                        wf_tickets.c.kind,
                        wf_tickets.c.current_rev,
                        wf_tickets.c.settled_rev,
                        wf_tickets.c.error_json,
                    ).where(wf_tickets.c.run_id == run_id, wf_tickets.c.state == "waiting")
                )
                .mappings()
                .all()
            )
            for r in rows:
                err = json.loads(r["error_json"]) if r["error_json"] else {}
                if err.get("wait_key") != wait_key:
                    continue
                values: dict[str, Any] = {"state": "pending", "error_json": None, "updated_at": now}
                if r["kind"] == "decision":
                    values["current_rev"] = max(int(r["current_rev"]), int(r["settled_rev"])) + 1
                conn.execute(
                    sa.update(wf_tickets)
                    .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == r["ticket_id"])
                    .values(**values)
                )
                unblocked += 1
            conn.execute(
                sa.update(wf_runs)
                .where(wf_runs.c.run_id == run_id, wf_runs.c.status == "waiting")
                .values(status="running", updated_at=now)
            )
        return unblocked

    def count_supervisor_retries(self, run_id: str, ticket_id: str) -> int:
        with self.transaction(read_only=True) as conn:
            settled_rev, reopen_epoch = self._read_ticket_attempt_scope(conn, run_id, ticket_id)
            prefix = f"sup:{ticket_id}:v" if reopen_epoch == 0 else f"sup:{ticket_id}:e{reopen_epoch}:"
            clauses = [
                wf_decisions.c.run_id == run_id,
                wf_decisions.c.source_kind == "supervisor",
                wf_decisions.c.reviewer_ticket_id == f"supervisor:{ticket_id}",
                wf_decisions.c.action.in_(["retry", "rework", "ok"]),
                wf_decisions.c.applied == 1,
                wf_decisions.c.decision_key.startswith(prefix, autoescape=True),
            ]
            if settled_rev > 0:
                clauses.append(sa.or_(wf_decisions.c.round_num.is_(None), wf_decisions.c.round_num > settled_rev))
            count = conn.execute(sa.select(sa.func.count()).select_from(wf_decisions).where(*clauses)).scalar_one()
            return int(count or 0)

    @staticmethod
    def _decode_decision(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "decision_key": str(row["decision_key"]),
            "source_kind": str(row["source_kind"]),
            "loop_key": row["loop_key"],
            "round_num": row["round_num"],
            "reviewer_ticket_id": str(row["reviewer_ticket_id"]),
            "action": str(row["action"]),
            "target_ticket_id": row["target_ticket_id"],
            "instructions": row["instructions"],
            "wait_key": row["wait_key"],
            "waive_fallback": None if row["waive_fallback_json"] is None else json.loads(row["waive_fallback_json"]),
            "report": None if row["report_json"] is None else json.loads(row["report_json"]),
            "reason": row["reason"],
            "progress_metric": None if row["progress_metric_json"] is None else json.loads(row["progress_metric_json"]),
            "data": None if row["data_json"] is None else json.loads(row["data_json"]),
            "allowed_targets": json.loads(row["allowed_targets_json"]),
            "applied": bool(row["applied"]),
            "created_at": float(row["created_at"]),
        }

    def get_decision(self, run_id: str, decision_key: str) -> dict[str, Any] | None:
        with self.transaction(read_only=True) as conn:
            row = (
                conn.execute(
                    sa.select(wf_decisions).where(
                        wf_decisions.c.run_id == run_id, wf_decisions.c.decision_key == decision_key
                    )
                )
                .mappings()
                .first()
            )
            return None if row is None else self._decode_decision(row)

    def list_decisions(self, run_id: str) -> list[dict[str, Any]]:
        with self.transaction(read_only=True) as conn:
            rows = (
                conn.execute(
                    sa.select(wf_decisions)
                    .where(wf_decisions.c.run_id == run_id)
                    .order_by(wf_decisions.c.created_at.asc())
                )
                .mappings()
                .all()
            )
            return [self._decode_decision(row) for row in rows]

    def _trace(
        self, conn: sa.Connection, run_id: str, event_type: str, *,
        ticket_id: str | None = None, rev: int | None = None, payload: dict[str, Any] | None = None,
    ) -> None:
        raise NotImplementedError

    def _append_trace(
        self,
        conn: sa.Connection,
        run_id: str,
        event_type: str,
        *,
        ticket_id: str | None = None,
        rev: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        max_seq: Any = conn.execute(
            sa.select(sa.func.coalesce(sa.func.max(wf_trace.c.seq), 0)).where(wf_trace.c.run_id == run_id)
        ).scalar_one()
        conn.execute(
            sa.insert(wf_trace).values(
                run_id=run_id,
                seq=int(max_seq) + 1,
                event_type=event_type,
                ticket_id=ticket_id,
                rev=rev,
                payload_json=_json_dumps(payload or {}),
                created_at=time.time(),
            )
        )

    def record_trace(
        self,
        run_id: str,
        event_type: str,
        *,
        ticket_id: str | None = None,
        rev: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        with self.run_transaction(run_id) as conn:
            self._trace(conn, run_id, event_type, ticket_id=ticket_id, rev=rev, payload=payload)

    def trace_events(self, run_id: str) -> list[dict[str, Any]]:
        with self.transaction(read_only=True) as conn:
            rows = (
                conn.execute(sa.select(wf_trace).where(wf_trace.c.run_id == run_id).order_by(wf_trace.c.seq.asc()))
                .mappings()
                .all()
            )
            return [
                {
                    "seq": int(r["seq"]),
                    "run_id": str(r["run_id"]),
                    "event_type": str(r["event_type"]),
                    "ticket_id": r["ticket_id"],
                    "rev": r["rev"],
                    "payload": json.loads(r["payload_json"]),
                    "created_at": float(r["created_at"]),
                }
                for r in rows
            ]

    def get_run(self, run_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def list_tickets(self, run_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError

    def reopen_run(
        self,
        run_id: str,
        *,
        reason: str = "reopened",
        request_obj: Any = _UNSET,
        reset_stage: str | None = None,
    ) -> dict[str, Any]:
        from ._run_lease import clear_run_lease_record, signal_superseded_drivers

        now = time.time()
        req_canon: str | None = None
        if request_obj is not _UNSET:
            req_canon = canonical_json(request_obj)
            _check_handle_limit(req_canon, "workflow request")
        with self.run_transaction(run_id, control=True) as conn:
            run_row = conn.execute(sa.select(wf_runs).where(wf_runs.c.run_id == run_id)).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            if str(run_row["status"]) == "succeeded" and not reset_stage:
                raise ContractError("succeeded workflow run cannot be reopened")
            next_epoch = int(run_row["reopen_epoch"]) + 1
            run_values: dict[str, Any] = {
                "status": "running",
                "result_json": None,
                "driver_owner": None,
                "reopen_epoch": next_epoch,
                "error_json": None,
                "parked_report_json": None,
                "revision": wf_runs.c.revision + 1,
                "updated_at": now,
            }
            if req_canon is not None:
                run_values["request_json"] = req_canon
            conn.execute(sa.update(wf_runs).where(wf_runs.c.run_id == run_id).values(**run_values))
            conn.execute(
                sa.update(wf_converge_loops)
                .where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.state == "tripped")
                .values(state="active", stagnant_rounds=0, tripped_reason=None, blocker_report_json=None)
            )
            conn.execute(
                sa.update(wf_waits)
                .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open")
                .values(state="released", released_at=now)
            )
            tickets = self.list_tickets(run_id)
            by_id = {t["ticket_id"]: t for t in tickets}
            invalidated_revs: dict[str, int] = {}
            if reset_stage:
                for tid, trow in by_id.items():
                    if trow["role"] == reset_stage or tid == reset_stage:
                        for dep_tid, next_rev in TicketLineageMachine.compute_rework_invalidation(by_id, tid).items():
                            invalidated_revs[dep_tid] = max(invalidated_revs.get(dep_tid, 0), next_rev)
            for tid, trow in by_id.items():
                if tid in invalidated_revs:
                    next_state = "pending" if (trow["role"] == reset_stage or tid == reset_stage) else "invalidated"
                    conn.execute(
                        sa.update(wf_tickets)
                        .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == tid)
                        .values(current_rev=invalidated_revs[tid], state=next_state, error_json=None, updated_at=now)
                    )
                elif trow["state"] in ("failed", "parked", "running", "supervising", "waiting", "cancelled"):
                    cur_rev = int(trow["current_rev"])
                    set_rev = int(trow["settled_rev"])
                    if trow["state"] in ("failed", "parked", "cancelled"):
                        next_rev = max(cur_rev, set_rev) + 1
                    else:
                        next_rev = max(cur_rev, set_rev + 1) if set_rev >= cur_rev else cur_rev
                    conn.execute(
                        sa.update(wf_tickets)
                        .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == tid)
                        .values(current_rev=next_rev, state="pending", error_json=None, updated_at=now)
                    )
            reopen_loops = {
                str(by_id[tid]["owner_loop_key"]) for tid in invalidated_revs if by_id[tid].get("owner_loop_key")
            }
            for lk in sorted(reopen_loops):
                self.reopen_loop(run_id, lk, control=True)
            clear_run_lease_record(conn, run_id)
            upsert_row(
                conn,
                wf_effects,
                values={
                    "run_id": run_id,
                    "effect_key": "__reopen_epoch__",
                    "value_json": _json_dumps(next_epoch),
                    "created_at": now,
                },
                conflict_cols=["run_id", "effect_key"],
                update_cols=["value_json"],
            )
            conn.execute(
                sa.delete(wf_effects).where(
                    wf_effects.c.run_id == run_id,
                    wf_effects.c.effect_key.like("__attempt__:%"),
                )
            )
            self._trace(conn, run_id, "run_reopened", payload={"reason": reason, "reset_stage": reset_stage})
            reopened = self.get_run(run_id)
        signal_superseded_drivers(self.db.target.url, run_id, next_epoch)
        return reopened

    @staticmethod
    def _finish_active_tickets(conn: sa.Connection, run_id: str, state: str, err_doc: dict[str, Any], now: float) -> None:
        conn.execute(
            sa.update(wf_waits)
            .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open")
            .values(state="released", released_at=now)
        )
        conn.execute(
            sa.update(wf_tickets)
            .where(
                wf_tickets.c.run_id == run_id,
                wf_tickets.c.state.in_(["pending", "running", "waiting", "supervising"]),
            )
            .values(state=state, error_json=_json_dumps(err_doc), updated_at=now)
        )

    def cancel_run(self, run_id: str, *, reason: str = "cancelled") -> dict[str, Any]:
        now = time.time()
        with self.run_transaction(run_id, control=True) as conn:
            r_stmt = sa.select(wf_runs).where(wf_runs.c.run_id == run_id)
            if conn.dialect.name == "postgresql":
                r_stmt = r_stmt.with_for_update()
            run_row = conn.execute(r_stmt).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            if str(run_row["status"]) in ("succeeded", "failed", "cancelled"):
                return self.get_run(run_id)
            err_doc = {"type": "Cancelled", "message": reason}
            conn.execute(
                sa.update(wf_runs)
                .where(wf_runs.c.run_id == run_id)
                .values(status="cancelled", error_json=_json_dumps(err_doc), revision=wf_runs.c.revision + 1, updated_at=now)
            )
            self._finish_active_tickets(conn, run_id, "cancelled", err_doc, now)
            self._trace(conn, run_id, "run_cancelled", payload={"reason": reason})
            return self.get_run(run_id)

    def live_blob_digests(self) -> set[str]:
        digests: set[str] = set()
        with self.transaction(read_only=True) as conn:
            for row in conn.execute(sa.select(wf_snapshots.c.artifacts_json)).all():
                artifacts = json.loads(row[0])
                if isinstance(artifacts, dict):
                    for item in artifacts.values():
                        if isinstance(item, dict) and isinstance(item.get("sha256"), str):
                            digests.add(item["sha256"])
        return digests


__all__ = ["WorkflowStoreOps", "_json_dumps"]
