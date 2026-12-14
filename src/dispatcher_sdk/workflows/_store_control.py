"""Run lifecycle control operations (reopen, cancel, notifications, blob retention) for WorkflowStore."""

from __future__ import annotations

from contextlib import AbstractContextManager
from collections.abc import Callable, Mapping, Sequence
from uuid import uuid4

from ..core._tables import run_cancel_targets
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


def artifact_digests(value: Any) -> set[str]:
    digests: set[str] = set()
    def visit(value: Any) -> None:
        if isinstance(value, dict):
            digest = value.get("sha256")
            if isinstance(digest, str):
                digests.add(digest)
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)
    visit(value)
    return digests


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
        max_rounds_delta: int | Mapping[str, int] = 0,
        release_waits: bool | Sequence[str] | None = None,
    ) -> dict[str, Any]:
        return self._reopen(
            run_id,
            reason=reason,
            request_obj=request_obj,
            reset_stage=reset_stage,
            allow_cancelled=allow_cancelled,
            release_waits=release_waits,
            max_rounds_delta=max_rounds_delta,
        )

    def _reopen(
        self,
        run_id: str,
        *,
        reason: str,
        request_obj: Any,
        reset_stage: str | None,
        allow_cancelled: bool,
        release_waits: bool | Sequence[str] | None = None,
        release_open_waits: bool | None = None,
        max_rounds_delta: int | Mapping[str, int] = 0,
    ) -> dict[str, Any]:
        from ._reopen import reset_reopen_scope
        from ._run_lease import clear_run_lease_record, signal_superseded_drivers

        if release_waits is None and release_open_waits is not None:
            release_waits = release_open_waits

        now = time.time()
        with self.run_transaction(run_id, control=True) as conn:
            run_row = conn.execute(sa.select(wf_runs).where(wf_runs.c.run_id == run_id)).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            parked = run_row["parked_report_json"] or {}
            if run_row["status"] == "parked_action_required" and parked.get("type") in (
                "RecoveryRequiredError", "InvocationCleanupPending",
            ):
                raise ContractError("resume the parked operation with run() to preserve its execution identity")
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
            reset_reopen_scope(self, conn, run_id, reset_stage, max_rounds_delta, release_waits, now)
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
                wf_tickets.c.state.in_(["pending", "running", "waiting", "supervising", "faulted"]),
            )
            .values(state=state, error_json=err_doc, updated_at=now)
        )

    def cancel_run(self, run_id: str, *, reason: str = "cancelled",
                   notify: Callable[[Sequence[str]], None] | None = None) -> dict[str, Any]:
        from ._run_lease import signal_superseded_drivers

        now = time.time()
        with self.run_transaction(run_id, control=True) as conn:
            r_stmt = sa.select(wf_runs).where(wf_runs.c.run_id == run_id)
            if conn.dialect.name == "postgresql":
                r_stmt = r_stmt.with_for_update()
            run_row = conn.execute(r_stmt).mappings().first()
            if run_row is None:
                raise KeyError(f"unknown workflow run {run_id!r}")
            epoch = int(run_row["reopen_epoch"])
            def dispatch_targets() -> None:
                if notify:
                    with self.db.connect() as reader:
                        ids: list[str] = list(reader.scalars(sa.select(run_cancel_targets.c.invocation_id).where(
                            run_cancel_targets.c.run_id == run_id, run_cancel_targets.c.reopen_epoch == epoch,
                        )))
                    notify(ids)
            if run_row["status"] == "cancelled":
                self._local.after_commit.append(dispatch_targets)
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
                active = sdk_invocations.c.state.in_(("queued", "running"))
                tree = sa.select(sdk_invocations.c.invocation_id).where(
                    sdk_invocations.c.run_id == run_id, active).cte("cancel_tree", recursive=True)
                tree = tree.union(sa.select(sdk_invocations.c.invocation_id).join(
                    tree, sdk_invocations.c.parent_invocation_id == tree.c.invocation_id))
                ids: list[str] = list(conn.execute(sa.select(sdk_invocations.c.invocation_id).where(
                    sdk_invocations.c.invocation_id.in_(sa.select(tree.c.invocation_id)), active,
                ).order_by(sdk_invocations.c.invocation_id).with_for_update()).scalars())
                if ids:
                    conn.execute(sa.insert(run_cancel_targets), [
                        {"run_id": run_id, "reopen_epoch": epoch, "invocation_id": iid} for iid in ids
                    ])
                conn.execute(
                    sa.update(sdk_invocations)
                    .where(sdk_invocations.c.invocation_id.in_(ids))
                    .values(cancel_requested=1, updated_at=now)
                )
                self._trace(conn, run_id, "run_cancelled", payload={"reason": reason})
                after_commit = getattr(self._local, "after_commit", None)
                if after_commit is not None:
                    next_epoch = int(run_row["reopen_epoch"]) + 1
                    after_commit.append(lambda: signal_superseded_drivers(self.db.target.url, run_id, next_epoch))
                    after_commit.append(dispatch_targets)
            return self.get_run(run_id)

    def deliver_notifications(
        self,
        run_id: str,
        callback: Any,
        *,
        target_key: str = "stall_notification",
        limit: int = 32,
        blobs: Any = None,
        with_message_id: bool = False,
    ) -> int:
        from .contracts import ArtifactHandle

        from ..agents._execution_owner import invocation_execution_owner
        from ..core.errors import WorkspaceBusyError

        if getattr(self._local, "tx_conn", None) is not None:
            raise ContractError("notification delivery requires its own transaction boundary")
        eligible = (sdk_mailbox.c.state.in_(("pending", "delivering")),
                    sdk_mailbox.c.target_key == target_key, sdk_mailbox.c.run_id == run_id)
        with self.transaction(read_only=True) as conn:
            ids: list[str] = list(conn.scalars(sa.select(sdk_mailbox.c.msg_id).where(*eligible)
                                    .order_by(sdk_mailbox.c.created_at).limit(max(1, int(limit)))))
        delivered = 0
        for msg_id in ids:
            token = uuid4().hex
            try:
                with invocation_execution_owner(self.db, "mailbox-delivery:" + msg_id):
                    with self.transaction() as conn:
                        row = conn.execute(sa.select(sdk_mailbox).where(*eligible, sdk_mailbox.c.msg_id == msg_id)
                                           .with_for_update()).mappings().first()
                        if row is None:
                            continue
                        conn.execute(sa.update(sdk_mailbox).where(sdk_mailbox.c.msg_id == msg_id)
                                     .values(state="delivering", claim_token=token))
                    match = (sdk_mailbox.c.msg_id == msg_id, sdk_mailbox.c.claim_token == token)
                    try:
                        raw = row["payload_json"]
                        payload = json.loads(raw) if isinstance(raw, str) else raw
                        if isinstance(payload, dict) and blobs is not None:
                            ref = payload.get("_sdk_blob") or payload.get("_modport_blob")
                            if ref is not None:
                                payload = ArtifactHandle.from_dict(ref, blob_store=blobs).read_json()
                        body = dict(payload) if isinstance(payload, dict) else {"payload": payload}
                        if with_message_id:
                            callback(msg_id, body)
                        else:
                            callback(body)
                    except Exception:
                        with self.transaction() as conn:
                            conn.execute(sa.update(sdk_mailbox).where(*match).values(state="pending", claim_token=None))
                        continue
                    with self.transaction() as conn:
                        ack = conn.execute(sa.update(sdk_mailbox).where(*match).values(state="delivered", claim_token=None))
                        delivered += int(ack.rowcount == 1)
            except WorkspaceBusyError:
                continue
        return delivered

    def live_blob_digests(self) -> set[str]:
        from ..core._tables import metadata

        digests: set[str] = set()
        with self.db.connect() as conn:
            if conn.dialect.name == "sqlite":
                conn.exec_driver_sql("BEGIN")
            else:
                conn.execution_options(isolation_level="REPEATABLE READ")
            for table in metadata.sorted_tables:
                cols = [col for col in table.c if col.name.endswith("_json")]
                if not cols:
                    continue
                for row in conn.execute(sa.select(*cols)):
                    for value in row:
                        if isinstance(value, str) and value.lstrip().startswith(("{", "[")):
                            try:
                                value = json.loads(value)
                            except ValueError:
                                continue
                        digests.update(artifact_digests(value))
        return digests
