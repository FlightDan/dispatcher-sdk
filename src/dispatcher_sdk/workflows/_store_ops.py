"""Mixin containing effect, wait, converge loop, decision, and trace operations for WorkflowStore."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
import json
import time
from typing import Any

import sqlalchemy as sa

from ..core._tables import wf_effect_claims
from ..core.db import (
    DatabaseManager, sdk_kv_meta, upsert_row, wf_converge_loops,
    wf_decisions, wf_effects, wf_runs, wf_tickets, wf_trace, wf_waits,
)
from ..core.errors import MAX_DB_HANDLE_BYTES, RecoveryRequiredError
from ..recovery import RecoveryOutcome
from ._store_control import _UNSET, WorkflowControlOps, _json_dumps
from .contracts import ContractError


def _check_handle_limit(raw_json: str, label: str) -> None:
    size = len(raw_json.encode("utf-8"))
    if size >= MAX_DB_HANDLE_BYTES:
        raise ContractError(
            f"{label} exceeds <16 KiB database handle limit ({size} >= {MAX_DB_HANDLE_BYTES}); "
            "offload large payloads to CAS ArtifactHandle or bare Git"
        )


class WorkflowStoreOps(WorkflowControlOps):
    """Mixin implementing loop, decision, wait, effect, attempt, and trace queries over WorkflowStore."""

    db: DatabaseManager
    _local: Any

    def transaction(self, *, read_only: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def run_transaction(self, run_id: str, *, control: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def get_effect(self, run_id: str, effect_key: str) -> tuple[bool, Any]:
        with self.transaction(read_only=True) as conn:
            row = conn.execute(
                sa.select(wf_effects.c.value_json).where(wf_effects.c.run_id == run_id, wf_effects.c.effect_key == effect_key)
            ).mappings().first()
            return (False, None) if row is None else (True, json.loads(row["value_json"]))

    def put_effect(self, run_id: str, effect_key: str, value: Any) -> Any:
        encoded = _json_dumps(value)
        _check_handle_limit(encoded, f"effect value ({effect_key})")
        with self.run_transaction(run_id) as conn:
            existing = conn.execute(
                sa.select(wf_effects.c.value_json).where(wf_effects.c.run_id == run_id, wf_effects.c.effect_key == effect_key)
            ).mappings().first()
            if existing is not None:
                return json.loads(existing["value_json"])
            conn.execute(sa.insert(wf_effects).values(run_id=run_id, effect_key=effect_key, value_json=encoded, created_at=time.time()))
            return value

    def claim_effect(self, run_id: str, key: str, owner: str) -> tuple[str, Any]:
        with self.run_transaction(run_id) as conn:
            found, value = self.get_effect(run_id, key)
            if found:
                return "completed", value
            row = conn.execute(sa.select(wf_effect_claims).where(
                wf_effect_claims.c.run_id == run_id, wf_effect_claims.c.effect_key == key,
            )).mappings().first()
            if row is not None:
                if row["error"] is not None:
                    raise ContractError(row["error"])
                return "pending", row["owner"]
            conn.execute(sa.insert(wf_effect_claims).values(run_id=run_id, effect_key=key, owner=owner))
            legacy_epoch = conn.scalar(sa.select(sdk_kv_meta.c.v).where(
                sdk_kv_meta.c.namespace == "legacy_effect_run", sdk_kv_meta.c.k == run_id))
            if legacy_epoch is not None and int(legacy_epoch) == conn.scalar(
                sa.select(wf_runs.c.reopen_epoch).where(wf_runs.c.run_id == run_id)
            ):
                return "pending", owner
            return "claimed", None

    def reclaim_effect(self, run_id: str, key: str, observed: str, owner: str) -> None:
        with self.run_transaction(run_id) as conn:
            changed = conn.execute(sa.update(wf_effect_claims).where(
                wf_effect_claims.c.run_id == run_id, wf_effect_claims.c.effect_key == key,
                wf_effect_claims.c.owner == observed, wf_effect_claims.c.error.is_(None),
            ).values(owner=owner))
            if changed.rowcount != 1:
                raise RecoveryRequiredError("effect owner changed during reconciliation", intent_key=key)

    def finish_effect(self, run_id: str, key: str, outcome: RecoveryOutcome, *, owner: str | None = None) -> Any:
        with self.run_transaction(run_id) as conn:
            match = [wf_effect_claims.c.run_id == run_id, wf_effect_claims.c.effect_key == key,
                     wf_effect_claims.c.error.is_(None)]
            if owner is not None:
                match.append(wf_effect_claims.c.owner == owner)
            if outcome.status == "succeeded":
                changed = conn.execute(sa.delete(wf_effect_claims).where(*match))
                if changed.rowcount == 1:
                    return self.put_effect(run_id, key, outcome.result)
            elif outcome.status == "failed":
                changed = conn.execute(sa.update(wf_effect_claims).where(*match).values(
                    error=outcome.error or "external effect failed"))
                if changed.rowcount == 1:
                    return None
            raise RecoveryRequiredError("effect claim changed or outcome is unconfirmed", intent_key=key)

    def open_wait(self, run_id: str, wait_key: str, payload: Any = None) -> None:
        with self.run_transaction(run_id) as conn:
            upsert_row(
                conn, wf_waits,
                values={"run_id": run_id, "wait_key": wait_key, "state": "open", "payload_json": payload, "created_at": time.time(), "released_at": None},
                conflict_cols=["run_id", "wait_key"], update_cols=["state", "payload_json", "released_at"],
            )

    def release_wait(self, run_id: str, wait_key: str, payload: Any = None) -> bool:
        from ._run_lease import release_wait_atomic

        return release_wait_atomic(self, run_id, wait_key, payload=payload)

    @staticmethod
    def _decode_wait(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]), "wait_key": str(row["wait_key"]), "state": str(row["state"]),
            "payload": row["payload_json"], "created_at": float(row["created_at"]), "released_at": row["released_at"],
        }

    def get_wait(self, run_id: str, wait_key: str) -> dict[str, Any] | None:
        with self.transaction(read_only=True) as conn:
            row = conn.execute(
                sa.select(wf_waits).where(wf_waits.c.run_id == run_id, wf_waits.c.wait_key == wait_key)
            ).mappings().first()
            return None if row is None else self._decode_wait(row)

    def list_open_waits(self, run_id: str) -> list[dict[str, Any]]:
        with self.transaction(read_only=True) as conn:
            rows = conn.execute(
                sa.select(wf_waits).where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open").order_by(wf_waits.c.created_at)
            ).mappings().all()
            return [self._decode_wait(row) for row in rows]

    @staticmethod
    def _decode_loop(row: Any) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]), "loop_key": str(row["loop_key"]),
            "current_round": int(row["current_round"]), "max_rounds": row["max_rounds"],
            "stagnant_rounds": int(row["stagnant_rounds"]), "best_metric": row["best_metric_json"],
            "target_rework_counts": row["target_rework_counts_json"], "state": str(row["state"]),
            "converged_round": row["converged_round"], "converged_input_digest": row["input_digest"],
            "input_digest": row["input_digest"], "tripped_reason": row["tripped_reason"],
            "blocker_report": row["blocker_report_json"],
        }

    def get_or_create_loop(self, run_id: str, loop_key: str, *, max_rounds: int | None = None) -> dict[str, Any]:
        return self._load_loop(run_id, loop_key, max_rounds=max_rounds)

    def _load_loop(
        self, run_id: str, loop_key: str, *, max_rounds: int | None = None, declare_unbounded: bool = False,
    ) -> dict[str, Any]:
        with self.run_transaction(run_id) as conn:
            row: sa.RowMapping | dict[str, Any] | None = (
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
                        target_rework_counts_json={},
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
            elif declare_unbounded and row["max_rounds"] is not None:
                conn.execute(sa.update(wf_converge_loops).where(
                    wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key,
                ).values(max_rounds=None))
                row = dict(row, max_rounds=None)
            elif max_rounds is not None and (row["max_rounds"] is None or int(max_rounds) > int(row["max_rounds"])):
                conn.execute(
                    sa.update(wf_converge_loops)
                    .where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key)
                    .values(max_rounds=int(max_rounds))
                )
                row = dict(row, max_rounds=int(max_rounds))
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
                err = r["error_json"] or {}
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

    def count_supervisor_retries(
        self, run_id: str, ticket_id: str, *, actions: Sequence[str] = ("retry", "rework", "ok")
    ) -> int:
        action_list = list(actions)
        if not action_list:
            return 0
        with self.transaction(read_only=True) as conn:
            settled_rev, reopen_epoch = self._read_ticket_attempt_scope(conn, run_id, ticket_id)
            prefix = f"sup:{ticket_id}:v" if reopen_epoch == 0 else f"sup:{ticket_id}:e{reopen_epoch}:"
            clauses = [
                wf_decisions.c.run_id == run_id,
                wf_decisions.c.source_kind == "supervisor",
                wf_decisions.c.reviewer_ticket_id == f"supervisor:{ticket_id}",
                wf_decisions.c.action.in_(action_list),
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
            "waive_fallback": row["waive_fallback_json"],
            "report": row["report_json"],
            "reason": row["reason"],
            "progress_metric": row["progress_metric_json"],
            "data": row["data_json"],
            "allowed_targets": row["allowed_targets_json"],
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
                payload_json=payload or {},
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
                    "payload": r["payload_json"],
                    "created_at": float(r["created_at"]),
                }
                for r in rows
            ]

    def get_run(self, run_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def list_tickets(self, run_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError



__all__ = ["WorkflowStoreOps", "_UNSET", "_check_handle_limit", "_json_dumps"]
