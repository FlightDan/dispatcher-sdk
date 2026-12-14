"""Startup and restart reconciliation for interrupted workflow tickets and invocations."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import sqlalchemy as sa

from ..core.db import sdk_invocations

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def reconcile_interrupted_tickets(engine: WorkflowEngine, run_id: str) -> None:
    with engine.store.run_transaction(run_id) as conn:
        run_state = engine.store.get_run(run_id)
        if run_state["status"] not in ("running", "waiting"):
            return
        if run_state["status"] == "waiting" and not engine.store.list_open_waits(run_id):
            engine.store.update_run_status(run_id, "running")
        active: list[str] = list(conn.scalars(sa.select(sdk_invocations.c.invocation_id).where(
            sdk_invocations.c.run_id == run_id, sdk_invocations.c.state.in_(("queued", "running")),
        ).with_for_update()))
        if active:
            conn.execute(sa.update(sdk_invocations).where(sdk_invocations.c.invocation_id.in_(active))
                         .values(cancel_requested=1, updated_at=time.time()))
    if engine.agent_app is not None:
        for iid in active:
            engine.agent_app._signal_cancel(iid)
    with engine.store.run_transaction(run_id) as conn:
        remaining: list[str] = list(conn.scalars(sa.select(sdk_invocations.c.invocation_id).where(
            sdk_invocations.c.run_id == run_id,
            sdk_invocations.c.state.in_(("queued", "running", "recovery_required")),
        )))
        if remaining:
            engine.store.update_run_status(run_id, "parked_action_required", parked_report={
                "type": "InvocationCleanupPending", "invocation_ids": remaining,
            })
            return
        for row in engine.store.list_tickets(run_id):
            if row["state"] in ("running", "supervising"):
                engine.store.set_ticket_state(run_id, row["ticket_id"], "pending")
                engine.store.record_trace(
                    run_id,
                    "ticket_crash_recovered",
                    ticket_id=row["ticket_id"],
                    rev=int(row["current_rev"]),
                    payload={"previous_state": row["state"]},
                )


__all__ = ["reconcile_interrupted_tickets"]
