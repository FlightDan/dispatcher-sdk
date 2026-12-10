"""Run lifecycle control operations (reopen, cancel, notifications, blob retention) for WorkflowStore."""

from __future__ import annotations

from contextlib import AbstractContextManager
import json
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import (
    DatabaseManager,
    sdk_invocations,
    sdk_mailbox,
    upsert_row,
    wf_converge_loops,
    wf_decisions,
    wf_effects,
    wf_runs,
    wf_snapshots,
    wf_tickets,
    wf_waits,
)
from ..core.machines import TicketLineageMachine
from .contracts import ContractError

_UNSET: Any = object()


def _json_dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class WorkflowControlOps:
    """Mixin implementing run-level reopen, cancellation, notification delivery, and blob retention."""

    db: DatabaseManager
    _local: Any

    def transaction(self, *, read_only: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def run_transaction(self, run_id: str, *, control: bool = False) -> AbstractContextManager[sa.Connection]:
        raise NotImplementedError

    def _trace(
        self,
        conn: sa.Connection,
        run_id: str,
        event_type: str,
        *,
        ticket_id: str | None = None,
        rev: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        raise NotImplementedError

    def get_run(self, run_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def list_tickets(self, run_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError

    def reopen_loop(self, run_id: str, loop_key: str, *, force_bump: bool = False, control: bool = False) -> int:
        raise NotImplementedError

    def reopen_run(
        self,
        run_id: str,
        *,
        reason: str = "reopened",
        request_obj: Any = _UNSET,
        reset_stage: str | None = None,
        allow_cancelled: bool = False,
    ) -> dict[str, Any]:
        return self._reopen(
            run_id,
            reason=reason,
            request_obj=request_obj,
            reset_stage=reset_stage,
            allow_cancelled=allow_cancelled,
            release_open_waits=True,
        )

    def _reopen(
        self,
        run_id: str,
        *,
        reason: str,
        request_obj: Any,
        reset_stage: str | None,
        allow_cancelled: bool,
        release_open_waits: bool,
    ) -> dict[str, Any]:
        from ._run_lease import clear_run_lease_record, signal_superseded_drivers

        now = time.time()
        with self.run_transaction(run_id, control=True) as conn:
            run_row = conn.execute(sa.select(wf_runs).where(wf_runs.c.run_id == run_id)).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            if str(run_row["status"]) == "cancelled" and not allow_cancelled:
                raise ContractError("cancelled workflow run cannot be reopened")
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
            if request_obj is not _UNSET:
                run_values["request_json"] = request_obj
            conn.execute(sa.update(wf_runs).where(wf_runs.c.run_id == run_id).values(**run_values))
            loop_rows = (
                conn.execute(
                    sa.select(
                        wf_converge_loops.c.loop_key,
                        wf_converge_loops.c.current_round,
                        wf_converge_loops.c.max_rounds,
                    ).where(
                        wf_converge_loops.c.run_id == run_id,
                        wf_converge_loops.c.state.in_(("tripped", "active")),
                    )
                )
                .mappings()
                .all()
            )
            for loop_r in loop_rows:
                new_max = loop_r["max_rounds"]
                if release_open_waits and new_max is not None:
                    headroom = max(1, min(15, int(new_max) - 1))
                    new_max = max(int(new_max), int(loop_r["current_round"]) + headroom)
                conn.execute(
                    sa.update(wf_converge_loops)
                    .where(
                        wf_converge_loops.c.run_id == run_id,
                        wf_converge_loops.c.loop_key == loop_r["loop_key"],
                    )
                    .values(
                        state="active",
                        max_rounds=new_max,
                        stagnant_rounds=0,
                        target_rework_counts_json={},
                        tripped_reason=None,
                        blocker_report_json=None,
                    )
                )
            conn.execute(sa.delete(wf_decisions).where(wf_decisions.c.run_id == run_id, wf_decisions.c.applied == 0))
            if release_open_waits:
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
            self._local.after_commit.append(lambda: signal_superseded_drivers(self.db.target.url, run_id, next_epoch))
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
            .values(state=state, error_json=err_doc, updated_at=now)
        )

    def cancel_run(self, run_id: str, *, reason: str = "cancelled") -> dict[str, Any]:
        from ._run_lease import signal_superseded_drivers

        now = time.time()
        with self.run_transaction(run_id, control=True) as conn:
            r_stmt = sa.select(wf_runs).where(wf_runs.c.run_id == run_id)
            if conn.dialect.name == "postgresql":
                r_stmt = r_stmt.with_for_update()
            run_row = conn.execute(r_stmt).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            if str(run_row["status"]) in ("succeeded", "cancelled"):
                return self.get_run(run_id)
            err_doc = {"type": "Cancelled", "message": reason}
            res = conn.execute(
                sa.update(wf_runs)
                .where(wf_runs.c.run_id == run_id, wf_runs.c.status.notin_(("succeeded", "cancelled")))
                .values(status="cancelled", error_json=err_doc, revision=wf_runs.c.revision + 1, updated_at=now)
            )
            if int(res.rowcount or 0) > 0:
                self._finish_active_tickets(conn, run_id, "cancelled", err_doc, now)
                conn.execute(
                    sa.update(sdk_invocations)
                    .where(sdk_invocations.c.run_id == run_id, sdk_invocations.c.state.in_(["queued", "running"]))
                    .values(cancel_requested=1, updated_at=now)
                )
                self._trace(conn, run_id, "run_cancelled", payload={"reason": reason})
                after_commit = getattr(self._local, "after_commit", None)
                if after_commit is not None:
                    next_epoch = int(run_row["reopen_epoch"]) + 1
                    after_commit.append(lambda: signal_superseded_drivers(self.db.target.url, run_id, next_epoch))
            return self.get_run(run_id)

    def deliver_notifications(
        self,
        run_id: str,
        callback: Any,
        *,
        target_key: str = "stall_notification",
        limit: int = 32,
        blobs: Any = None,
    ) -> int:
        from .contracts import ArtifactHandle

        delivered = 0
        with self.transaction() as wconn:
            rows = (
                wconn.execute(
                    sa.select(sdk_mailbox)
                    .where(
                        sdk_mailbox.c.state == "pending",
                        sdk_mailbox.c.target_key == target_key,
                        sdk_mailbox.c.run_id == run_id,
                    )
                    .order_by(sdk_mailbox.c.created_at.asc())
                    .limit(max(1, int(limit)))
                )
                .mappings()
                .all()
            )
            for r in rows:
                raw_p = r["payload_json"]
                payload = json.loads(raw_p) if isinstance(raw_p, str) else raw_p
                if isinstance(payload, dict) and blobs is not None:
                    blob_ref = payload.get("_sdk_blob") or payload.get("_modport_blob")
                    if blob_ref is not None:
                        payload = ArtifactHandle.from_dict(blob_ref, blob_store=blobs).read_json()
                try:
                    callback(dict(payload) if isinstance(payload, dict) else {"payload": payload})
                except Exception:
                    continue
                wconn.execute(
                    sa.update(sdk_mailbox)
                    .where(
                        sdk_mailbox.c.msg_id == r["msg_id"],
                        sdk_mailbox.c.target_key == target_key,
                        sdk_mailbox.c.run_id == run_id,
                    )
                    .values(state="delivered")
                )
                delivered += 1
        return delivered

    def live_blob_digests(self) -> set[str]:
        digests: set[str] = set()
        with self.transaction(read_only=True) as conn:
            for row in conn.execute(sa.select(wf_snapshots.c.artifacts_json)).all():
                artifacts = row[0]
                if isinstance(artifacts, dict):
                    for item in artifacts.values():
                        if isinstance(item, dict) and isinstance(item.get("sha256"), str):
                            digests.add(item["sha256"])
        return digests
