"""Recovery resolution, cascading invocation termination, and CLI/process cleanup helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
from pathlib import Path
import time
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa

from ..core.db import (
    DatabaseManager,
    sdk_intents,
    sdk_invocations,
    wf_runs,
    wf_tickets,
    wf_trace,
    wf_waits,
)
from ..core.errors import assert_db_handle_size
from .host_services import pack_invocation_output

if TYPE_CHECKING:
    from .app import AgentApp

TERMINAL_INVOCATION_STATES = ("succeeded", "failed", "cancelled", "resolved_succeeded", "resolved_failed")
_ACTIVE_CANCELABLE_STATES = ("queued", "running")


def resolve_invocation_recovery(
    db: DatabaseManager,
    state_dir: Path,
    *,
    intent_key: str,
    resolution: str,
    result: Any = None,
    error: str | None = None,
    has_result: bool = True,
    on_terminal: Callable[[str, str, Any, Mapping[str, Any] | None], None] | None = None,
) -> dict[str, Any]:
    """Resolve one intent and transition its invocation atomically only after all blocked intents resolve."""
    now = time.time()
    with db.begin() as conn:
        seed_stmt = sa.select(sdk_intents.c.invocation_id).where(sdk_intents.c.intent_key == intent_key)
        if conn.dialect.name == "postgresql":
            seed_stmt = seed_stmt.with_for_update()
        seed_row = conn.execute(seed_stmt).first()
        if seed_row is None:
            raise KeyError(intent_key)
        target_inv_id = str(seed_row[0])
        inv_stmt = sa.select(sdk_invocations.c.state).where(sdk_invocations.c.invocation_id == target_inv_id)
        if conn.dialect.name == "postgresql":
            inv_stmt = inv_stmt.with_for_update()
        conn.execute(inv_stmt).first()

        rec = db.resolve_intent(intent_key, resolution=resolution, result=result, error=error, conn=conn)
        all_intents = conn.execute(
            sa.select(sdk_intents.c.intent_key, sdk_intents.c.state, sdk_intents.c.error_json)
            .where(sdk_intents.c.invocation_id == rec.invocation_id)
            .order_by(sdk_intents.c.created_at.asc(), sdk_intents.c.intent_key.asc())
        ).mappings().all()
        remaining = [r for r in all_intents if r["state"] in ("performing", "indeterminate", "recovery_required")]
        if remaining:
            next_ik = str(remaining[0]["intent_key"])
            conn.execute(
                sa.update(sdk_invocations)
                .where(
                    sdk_invocations.c.invocation_id == rec.invocation_id,
                    sdk_invocations.c.state.notin_(TERMINAL_INVOCATION_STATES),
                )
                .values(
                    state="recovery_required",
                    error_json=json.dumps(
                        {
                            "type": "RecoveryRequiredError",
                            "message": f"intent {next_ik!r} still requires recovery",
                            "intent_key": next_ik,
                        },
                        ensure_ascii=False,
                    ),
                    updated_at=now,
                )
            )
            return {"intent_key": rec.intent_key, "invocation_id": rec.invocation_id, "state": rec.state}

        failed_rows = [r for r in all_intents if r["state"] == "resolved_failed"]
        if failed_rows:
            err_msg = error
            if not err_msg and failed_rows[0]["error_json"]:
                try:
                    err_msg = str(json.loads(failed_rows[0]["error_json"]).get("message") or "failed")
                except Exception:
                    err_msg = "failed"
            err_doc = {"message": err_msg or "failed"}
            conn.execute(
                sa.update(sdk_invocations)
                .where(
                    sdk_invocations.c.invocation_id == rec.invocation_id,
                    sdk_invocations.c.state.notin_(TERMINAL_INVOCATION_STATES),
                )
                .values(state="resolved_failed", error_json=json.dumps(err_doc, ensure_ascii=False), updated_at=now)
            )
        else:
            values: dict[str, Any] = {"state": "resolved_succeeded", "error_json": None, "updated_at": now}
            if has_result:
                out_json = pack_invocation_output(state_dir, rec.invocation_id, result)
                assert_db_handle_size(out_json, label=f"invocation output ({rec.invocation_id})")
                values["output_json"] = out_json
            conn.execute(
                sa.update(sdk_invocations)
                .where(
                    sdk_invocations.c.invocation_id == rec.invocation_id,
                    sdk_invocations.c.state.notin_(TERMINAL_INVOCATION_STATES),
                )
                .values(**values)
            )
    _ = on_terminal
    return {"intent_key": rec.intent_key, "invocation_id": rec.invocation_id, "state": rec.state}


def _expand_invocation_targets(
    rows: list[Any],
    *,
    invocation_id: str | None,
    run_id: str | None,
    agent: str | None,
    all_active: bool,
) -> tuple[list[str], list[str], list[str], dict[str, str]]:
    children_by_parent: dict[str, list[str]] = {}
    state_by_id: dict[str, str] = {}
    seeds: list[str] = []
    for row in rows:
        iid = str(row["invocation_id"])
        st = str(row["state"])
        state_by_id[iid] = st
        pid = row["parent_invocation_id"]
        if pid:
            children_by_parent.setdefault(str(pid), []).append(iid)
        if invocation_id is not None:
            if iid == invocation_id:
                seeds.append(iid)
        elif st in _ACTIVE_CANCELABLE_STATES:
            if run_id is not None and str(row["run_id"]) != run_id:
                continue
            if agent is not None and str(row["agent"]) != agent:
                continue
            if all_active or run_id is not None or agent is not None:
                seeds.append(iid)

    matched: list[str] = []
    seen: set[str] = set()
    stack = list(seeds)
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        st = state_by_id.get(cur, "")
        if cur == invocation_id or st in _ACTIVE_CANCELABLE_STATES:
            matched.append(cur)
        stack.extend(children_by_parent.get(cur, ()))

    queued_ids = [iid for iid in matched if state_by_id.get(iid) == "queued"]
    running_ids = [iid for iid in matched if state_by_id.get(iid) == "running"]
    return matched, queued_ids, running_ids, state_by_id


def terminate_app_tasks(
    app: AgentApp,
    *,
    invocation_id: str | None = None,
    run_id: str | None = None,
    agent: str | None = None,
    all_active: bool = False,
    reason: str = "terminated",
    wait: bool = True,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Force-terminate queued/running invocation subtrees in an active AgentApp."""
    if not any((invocation_id is not None, run_id is not None, agent is not None, all_active)):
        raise ValueError("at least one of invocation_id, run_id, agent, or all_active=True is required")
    if agent is not None and agent not in app._agents:
        raise KeyError(f"unknown agent {agent!r}")

    from ._lifecycle import dispatch_state_triggers, persist_state_triggers

    now = time.time()
    err_json = json.dumps({"type": "Cancelled", "message": reason}, ensure_ascii=False)
    with app.db.begin() as conn:
        stmt = sa.select(
            sdk_invocations.c.invocation_id,
            sdk_invocations.c.agent,
            sdk_invocations.c.run_id,
            sdk_invocations.c.parent_invocation_id,
            sdk_invocations.c.state,
        )
        if conn.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        rows = conn.execute(stmt).mappings().all()
        if invocation_id is not None and not any(str(r["invocation_id"]) == invocation_id for r in rows):
            raise KeyError(invocation_id)
        matched_ids, queued_ids, running_ids, _ = _expand_invocation_targets(
            list(rows),
            invocation_id=invocation_id,
            run_id=run_id,
            agent=agent,
            all_active=all_active,
        )
        cancelled_queued: list[str] = []
        for qid in queued_ids:
            res = conn.execute(
                sa.update(sdk_invocations)
                .where(sdk_invocations.c.invocation_id == qid, sdk_invocations.c.state == "queued")
                .values(state="cancelled", cancel_requested=1, error_json=err_json, updated_at=now)
            )
            if int(res.rowcount or 0) > 0:
                cancelled_queued.append(qid)
                persist_state_triggers(app, conn, qid, "cancelled")
        if running_ids:
            conn.execute(
                sa.update(sdk_invocations)
                .where(sdk_invocations.c.invocation_id.in_(running_ids), sdk_invocations.c.state == "running")
                .values(cancel_requested=1, updated_at=now)
            )

    active_targets = [*queued_ids, *running_ids]
    for tid in active_targets:
        app._signal_cancel(tid)
    for qid in cancelled_queued:
        dispatch_state_triggers(app, qid)

    if wait and active_targets:
        dl = time.monotonic() + max(0.0, float(timeout))
        while time.monotonic() < dl:
            with app.db.connect() as conn:
                still = conn.execute(
                    sa.select(sdk_invocations.c.invocation_id).where(
                        sdk_invocations.c.invocation_id.in_(active_targets),
                        sdk_invocations.c.state.in_(_ACTIVE_CANCELABLE_STATES),
                    )
                ).all()
            if not still:
                break
            time.sleep(0.02)
        for tid in active_targets:
            rem = dl - time.monotonic()
            if rem > 0:
                app._drain_wf_handle(tid, timeout=min(1.0, rem))

    final_states: dict[str, str] = {}
    if matched_ids:
        with app.db.connect() as conn:
            for r in conn.execute(
                sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.state).where(
                    sdk_invocations.c.invocation_id.in_(matched_ids)
                )
            ).all():
                final_states[str(r[0])] = str(r[1])
    still_active = [iid for iid in matched_ids if final_states.get(iid) in _ACTIVE_CANCELABLE_STATES]
    return {
        "ok": len(still_active) == 0,
        "reason": reason,
        "matched_invocations": matched_ids,
        "terminated_invocations": [iid for iid in matched_ids if final_states.get(iid) not in _ACTIVE_CANCELABLE_STATES],
        "still_active": still_active,
        "states": final_states,
    }


def terminate_store_tasks(
    db: DatabaseManager,
    *,
    invocation_id: str | None = None,
    run_id: str | None = None,
    agent: str | None = None,
    all_active: bool = False,
    reason: str = "force_terminated",
    wait: bool = False,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Force-terminate persisted invocations and workflow runs via DatabaseManager (CLI/external cleanup)."""
    if not any((invocation_id is not None, run_id is not None, agent is not None, all_active)):
        raise ValueError("at least one of invocation_id, run_id, agent, or all_active=True is required")

    now = time.time()
    err_doc = {"type": "Cancelled", "message": reason}
    err_json = json.dumps(err_doc, ensure_ascii=False)
    cancelled_runs: list[str] = []
    with db.begin() as conn:
        run_rows: list[Any] = []
        if run_id is not None or all_active:
            r_stmt = sa.select(wf_runs.c.run_id, wf_runs.c.status).order_by(wf_runs.c.run_id)
            if run_id is not None:
                r_stmt = r_stmt.where(wf_runs.c.run_id == run_id)
            if conn.dialect.name == "postgresql":
                r_stmt = r_stmt.with_for_update()
            run_rows = list(conn.execute(r_stmt).mappings().all())

        inv_stmt = sa.select(
            sdk_invocations.c.invocation_id,
            sdk_invocations.c.agent,
            sdk_invocations.c.run_id,
            sdk_invocations.c.parent_invocation_id,
            sdk_invocations.c.state,
        )
        if conn.dialect.name == "postgresql":
            inv_stmt = inv_stmt.with_for_update()
        rows = conn.execute(inv_stmt).mappings().all()
        if invocation_id is not None and not any(str(r["invocation_id"]) == invocation_id for r in rows):
            raise KeyError(invocation_id)

        if run_id is not None and not any(str(r["run_id"]) == run_id for r in rows) and not run_rows:
            raise KeyError(f"unknown run_id {run_id!r}")

        matched_ids, queued_ids, running_ids, _ = _expand_invocation_targets(
            list(rows),
            invocation_id=invocation_id,
            run_id=run_id,
            agent=agent,
            all_active=all_active,
        )
        if queued_ids:
            conn.execute(
                sa.update(sdk_invocations)
                .where(sdk_invocations.c.invocation_id.in_(queued_ids), sdk_invocations.c.state == "queued")
                .values(state="cancelled", cancel_requested=1, error_json=err_json, updated_at=now)
            )
        if running_ids:
            conn.execute(
                sa.update(sdk_invocations)
                .where(sdk_invocations.c.invocation_id.in_(running_ids), sdk_invocations.c.state == "running")
                .values(cancel_requested=1, updated_at=now)
            )

        for rrow in run_rows:
            rid = str(rrow["run_id"])
            if str(rrow["status"]) in ("running", "waiting", "parked_action_required"):
                res_run = conn.execute(
                    sa.update(wf_runs)
                    .where(
                        wf_runs.c.run_id == rid,
                        wf_runs.c.status.in_(("running", "waiting", "parked_action_required")),
                    )
                    .values(
                        status="cancelled",
                        error_json=err_json,
                        revision=wf_runs.c.revision + 1,
                        updated_at=now,
                    )
                )
                if int(res_run.rowcount or 0) > 0:
                    cancelled_runs.append(rid)
                    conn.execute(
                        sa.update(wf_waits)
                        .where(wf_waits.c.run_id == rid, wf_waits.c.state == "open")
                        .values(state="released", released_at=now)
                    )
                    conn.execute(
                        sa.update(wf_tickets)
                        .where(
                            wf_tickets.c.run_id == rid,
                            wf_tickets.c.state.in_(("pending", "running", "waiting", "supervising")),
                        )
                        .values(state="cancelled", error_json=err_json, updated_at=now)
                    )
                    max_seq_stmt: Any = sa.select(sa.func.coalesce(sa.func.max(wf_trace.c.seq), 0)).where(
                        wf_trace.c.run_id == rid
                    )
                    max_seq = int(conn.execute(max_seq_stmt).scalar_one() or 0)
                    conn.execute(
                        sa.insert(wf_trace).values(
                            run_id=rid,
                            seq=max_seq + 1,
                            event_type="run_cancelled",
                            ticket_id=None,
                            rev=None,
                            payload_json=json.dumps({"reason": reason}, ensure_ascii=False),
                            created_at=now,
                        )
                    )

    active_targets = [*queued_ids, *running_ids]
    if wait and active_targets:
        dl = time.monotonic() + max(0.0, float(timeout))
        while time.monotonic() < dl:
            with db.connect() as conn:
                still = conn.execute(
                    sa.select(sdk_invocations.c.invocation_id).where(
                        sdk_invocations.c.invocation_id.in_(active_targets),
                        sdk_invocations.c.state.in_(_ACTIVE_CANCELABLE_STATES),
                    )
                ).all()
            if not still:
                break
            time.sleep(0.02)

    final_states: dict[str, str] = {}
    if matched_ids:
        with db.connect() as conn:
            for r in conn.execute(
                sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.state).where(
                    sdk_invocations.c.invocation_id.in_(matched_ids)
                )
            ).all():
                final_states[str(r[0])] = str(r[1])
    still_active = [iid for iid in matched_ids if final_states.get(iid) in _ACTIVE_CANCELABLE_STATES]
    return {
        "ok": len(still_active) == 0,
        "reason": reason,
        "matched_invocations": matched_ids,
        "terminated_invocations": [iid for iid in matched_ids if final_states.get(iid) not in _ACTIVE_CANCELABLE_STATES],
        "cancelled_workflow_runs": cancelled_runs,
        "still_active": still_active,
        "states": final_states,
    }


def child_cancel_invocation(
    app: AgentApp,
    *,
    role: str,
    caller_invocation_id: str,
    target_invocation_id: str,
) -> dict[str, Any]:
    """Authorize and force-terminate a child or explicitly cancel-permitted invocation."""
    from .permissions import check_access

    app.permissions.assert_allowed(role)
    target_row = app.get_invocation(target_invocation_id)
    if target_row is None:
        raise KeyError(target_invocation_id)
    target_agent = str(target_row["agent"])
    target_cfg = app._agents.get(target_agent)
    if target_cfg is None:
        raise PermissionError(f"unknown target agent {target_agent!r}")
    is_descendant = caller_invocation_id in app._ancestor_ids(target_invocation_id)
    if is_descendant:
        access_cfg = target_cfg.get("access", {})
        if not any(
            "*" in access_cfg.get(act, ()) or role in access_cfg.get(act, ())
            for act in ("invoke", "send", "cancel")
        ):
            raise PermissionError(f"agent {role!r} lacks cancel permission on {target_agent!r}")
    else:
        check_access(target_cfg, action="cancel", caller_agent=role, target_agent=target_agent)
    app.terminate(invocation_id=target_invocation_id, reason=f"cancelled by {role}", wait=False)
    return {"invocation_id": target_invocation_id, "cancelled": True}


__all__ = [
    "TERMINAL_INVOCATION_STATES",
    "child_cancel_invocation",
    "resolve_invocation_recovery",
    "terminate_app_tasks",
    "terminate_store_tasks",
]
