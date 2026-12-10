"""Branch-scoped fault supervision, periodic supervision, and crash reconciliation for WorkflowEngine."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import inspect
import json
import time
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from ..agents._termination import terminate_store_tasks
from ..agents.bash_harness import rollback_invocation_session
from ..agents.ports import RuntimeRequest
from ..core.db import sdk_invocations
from ._definitions import definitions_for
from ..core.errors import digest
from ._dsl import Role, StepHandle, SubworkflowDefinition, WorkflowDefinition, _run_awaitable_sync
from ._escalation_audit import (
    _can_invoke_supervisor_obj,
    _compact_supervisor_payload,
    _enrich_incident,
    _is_budget_fault,
    maybe_run_escalation_audit,
)
from ._runtime_bridge import DirectWorkflowHostPort
from .contracts import CircuitBreakerTrippedError, ContractError, Decision, SchemaValidationError, WorkflowExecutionError
from .convergence import apply_unified_decision, collect_reachable_rework_targets, resolve_rework_targets

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def invoke_supervisor(
    engine: WorkflowEngine,
    supervisor_obj: Any,
    incident: Mapping[str, Any],
    *,
    allowed_targets: Sequence[Mapping[str, Any]],
    deadline: float | None = None,
    cancel_check: Callable[[], bool] | None = None,
) -> Decision:
    payload = {**incident, "allowed_rework_targets": list(allowed_targets)}
    decision_ctx = {
        "kind": str(incident.get("kind") or "supervision"),
        "ticket_id": incident.get("ticket_id"),
        "allowed_rework_targets": list(allowed_targets),
    }
    run_id_str = str(incident.get("run_id") or "")
    is_role_sup = isinstance(supervisor_obj, Role)
    if isinstance(supervisor_obj, (Role, StepHandle)):
        fn = engine.handlers.get(supervisor_obj.name)
        if fn is not None:
            if is_role_sup and run_id_str:
                engine._charge_run_role_budget(run_id_str)
            raw = fn(payload)
        elif engine.agent_app is not None:
            rem = None if deadline is None else max(0.05, deadline - time.time())
            compact_payload = _compact_supervisor_payload(payload)
            role_sess_mode = getattr(supervisor_obj, "session_mode", None)
            app_agents = getattr(engine.agent_app, "_agents", None)
            cfg_sess_mode = (
                (app_agents.get(supervisor_obj.name) or {}).get("session_mode")
                if isinstance(app_agents, Mapping)
                else None
            )
            eff_sup_sess_mode = (
                "new"
                if "new" in (role_sess_mode, cfg_sess_mode)
                else (cfg_sess_mode or role_sess_mode)
            )
            inv = engine._invoke_agent(
                run_id_str,
                supervisor_obj.name,
                compact_payload,
                root_run_id=run_id_str or None,
                timeout=rem,
                session_mode=eff_sup_sess_mode,
                metadata={"decision_context": decision_ctx, "_sdk_internal_allow_prompt_file": False},
            )
            dl_wait = None if rem is None else time.monotonic() + rem
            while True:
                if cancel_check is not None and cancel_check():
                    inv.terminate(reason="workflow_cancelled", wait=True, timeout=5.0)
                    raise WorkflowExecutionError("workflow cancelled", error_type="Cancelled")
                slice_t = 0.05 if dl_wait is None else max(0.01, min(0.05, dl_wait - time.monotonic()))
                try:
                    raw = inv.wait(timeout=slice_t, cancel_on_timeout=False)
                    break
                except TimeoutError:
                    if dl_wait is not None and time.monotonic() >= dl_wait:
                        inv.terminate(reason="supervisor_timeout", wait=True, timeout=5.0)
                        raise
        elif engine._ephemeral_adapter is not None:
            if is_role_sup and run_id_str:
                engine._charge_run_role_budget(run_id_str)
            ws = (
                engine.sdk_dir
                / "workspaces"
                / "supervisor"
                / digest([str(incident["run_id"]), str(incident.get("ticket_id") or ""), uuid4().hex])[:24]
            )
            ws.mkdir(parents=True, exist_ok=True, mode=0o700)
            eff_dl = deadline if deadline is not None else time.time() + 300.0
            hp = DirectWorkflowHostPort(
                invocation_id=f"sup-{uuid4().hex[:8]}",
                agent=supervisor_obj.name,
                run_id=str(incident["run_id"]),
                workspace=ws,
                deadline=eff_dl,
                cancel_check=cancel_check,
            )
            try:
                raw = engine._ephemeral_adapter.execute(
                    RuntimeRequest(
                        hp._invocation_id,
                        supervisor_obj.name,
                        {},
                        "",
                        payload,
                        ws,
                        engine.state_dir,
                        None,
                        hp._deadline,
                        metadata={"decision_context": decision_ctx},
                    ),
                    hp,
                ).output
            finally:
                hp.close()
        else:
            raise WorkflowExecutionError(f"supervisor role {supervisor_obj.name!r} has no configured handler or adapter")
    elif callable(supervisor_obj):
        raw = supervisor_obj(payload)
    else:
        raise ContractError(f"unsupported supervisor {supervisor_obj!r}")
    if inspect.isawaitable(raw):
        raw = _run_awaitable_sync(raw)
    return Decision.coerce(raw)


def maybe_periodic_supervision(
    engine: WorkflowEngine,
    run_id: str,
    wf_def: WorkflowDefinition,
    assignments: int,
) -> None:
    if getattr(engine, "_is_testrun", False):
        return
    sup = wf_def.supervision
    if sup is None or sup.every_assignments is None or assignments % sup.every_assignments != 0:
        return
    if engine.store.get_run(run_id)["status"] != "running":
        return
    tickets = engine.store.list_tickets(run_id)
    tickets_by_id = {t["ticket_id"]: t for t in tickets}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, tickets_by_id.keys())
    allowed_meta = [{"ticket_id": tid, "role": r["role"], "instance_key": r["instance_key"]} for tid, r in allowed_map.items()]
    incident = {
        "kind": "periodic",
        "assignments": assignments,
        "run_id": run_id,
        "tickets": [
            {"ticket_id": t["ticket_id"], "role": t["role"], "rev": t["current_rev"], "state": t["state"]}
            for t in tickets
        ],
    }
    try:
        dec = invoke_supervisor(
            engine,
            sup.supervisor,
            incident,
            allowed_targets=allowed_meta,
            deadline=sup.deadline,
            cancel_check=lambda: engine.store.get_run(run_id)["status"] == "cancelled",
        )
        if dec.action == "wait":
            wk = str(dec.wait_key or "").strip()
            is_internal_target = wk in tickets_by_id or any(
                wk == str(t["role"])
                or (t.get("instance_key") is not None and wk == f"{t['role']}[{t['instance_key']}]")
                or str(t["ticket_id"]).endswith(f"/{wk}")
                for t in tickets
            )
            if is_internal_target:
                dec = Decision.ok(reason=f"coerced internal periodic wait ({wk}) to ok")
        engine.store.record_trace(run_id, "periodic_supervision", payload={"assignments": assignments, "decision": dec.to_dict()})
        if dec.action in ("rework", "wait", "escalate", "abort"):
            apply_unified_decision(
                engine.store,
                run_id=run_id,
                decision_key=f"periodic:{assignments}",
                source_kind="supervisor",
                reviewer_ticket_id="supervisor:periodic",
                decision=dec,
                allowed_target_ids=allowed_map.keys(),
                callables=definitions_for(run_id).callables,
            )
    except Exception as exc:
        engine.store.record_trace(
            run_id,
            "periodic_supervision_error",
            payload={"assignments": assignments, "error": f"{type(exc).__name__}: {exc}"},
        )


def _build_fault_error_dict(exc: BaseException) -> dict[str, Any]:
    err_dict: dict[str, Any] = {"type": type(exc).__name__, "message": str(exc)}
    exc_error_type = getattr(exc, "error_type", None)
    if isinstance(exc_error_type, str) and exc_error_type:
        err_dict["error_type"] = exc_error_type
    exc_code = getattr(exc, "code", None)
    if isinstance(exc_code, str) and exc_code:
        err_dict["code"] = exc_code
    exc_details = getattr(exc, "details", None)
    if isinstance(exc_details, Mapping) and exc_details:
        try:
            safe = json.loads(json.dumps(dict(exc_details), ensure_ascii=False, default=str))
        except Exception:
            safe = {"raw": str(exc_details)}
        if len(json.dumps(safe, ensure_ascii=False).encode("utf-8")) > 8192:
            compact = {
                k: safe[k]
                for k in ("error_code", "receipt_path", "command_id", "detail", "stage_id", "task_id")
                if k in safe
            }
            compact["details_truncated"] = True
            err_dict["details"] = compact
        else:
            err_dict["details"] = safe
    return err_dict


def handle_branch_fault(
    engine: WorkflowEngine,
    run_id: str,
    ticket_row: Mapping[str, Any],
    exc: BaseException,
    wf_def: WorkflowDefinition,
    cancel_check: Callable[[], bool] | None = None,
) -> None:
    if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
        return
    ticket_id = str(ticket_row["ticket_id"])
    sup = wf_def.supervision
    err_dict = _build_fault_error_dict(exc)
    engine.store.record_trace(run_id, "ticket_failed", ticket_id=ticket_id, rev=int(ticket_row["current_rev"]), payload=err_dict)
    if sup is None or _is_budget_fault(exc) or getattr(engine, "_is_testrun", False):
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=err_dict)
        engine.store.update_run_status(run_id, "failed", error={**err_dict, "ticket_id": ticket_id})
        return

    fresh_row = engine.store.get_ticket(run_id, ticket_id) or ticket_row
    if str(fresh_row["state"]) == "cancelled" or engine.store.get_run(run_id)["status"] == "cancelled":
        return
    engine.store.set_ticket_state(run_id, ticket_id, "supervising", error=err_dict)
    engine.store.record_trace(run_id, "supervision_started", ticket_id=ticket_id, rev=int(fresh_row["current_rev"]), payload=err_dict)
    tickets_by_id = {t["ticket_id"]: t for t in engine.store.list_tickets(run_id)}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, [ticket_id])
    allowed_meta = [{"ticket_id": tid, "role": r["role"], "instance_key": r["instance_key"]} for tid, r in allowed_map.items()]
    attempts = engine.store.get_ticket_attempts(run_id, ticket_id)
    reopen_epoch = engine.store.get_reopen_epoch(run_id)
    exc_details = getattr(exc, "details", None)
    dirty_paths = list(
        getattr(exc, "dirty_paths", ())
        or (exc_details.get("dirty_paths") if isinstance(exc_details, Mapping) else ())
        or ()
    )
    incident = {
        "kind": "branch_fault",
        "run_id": run_id,
        "ticket_id": ticket_id,
        "role": fresh_row["role"],
        "instance_key": fresh_row["instance_key"],
        "rev": int(fresh_row["current_rev"]),
        "attempt": attempts,
        "error": err_dict,
        "last_head_sha": fresh_row["last_head_sha"],
        "dirty_paths": dirty_paths,
    }
    eff_cancel = cancel_check or (lambda: engine.store.get_run(run_id)["status"] == "cancelled")
    enriched_incident = _enrich_incident(engine, sup, run_id, incident)
    try:
        dec = invoke_supervisor(
            engine,
            sup.supervisor,
            enriched_incident,
            allowed_targets=allowed_meta,
            deadline=sup.deadline,
            cancel_check=eff_cancel,
        )
        if eff_cancel():
            return
        owner_loop_key = fresh_row.get("owner_loop_key")
        loop_row = engine.store.get_or_create_loop(run_id, owner_loop_key) if owner_loop_key else None
        has_bounded_loop = loop_row is not None and loop_row.get("max_rounds") is not None
        loop_bounded_rework = dec.action == "rework" and has_bounded_loop
        if not loop_bounded_rework and dec.action in ("retry", "rework", "ok") and sup.max_retries is not None:
            counted_actions = ("retry", "ok") if has_bounded_loop else ("retry", "rework", "ok")
            used = engine.store.count_supervisor_retries(run_id, ticket_id, actions=counted_actions)
            if used >= sup.max_retries:
                dec = Decision.escalate(
                    reason=f"supervisor max_retries ({sup.max_retries}) exhausted for {ticket_id}",
                    report={"ticket_id": ticket_id, "role": fresh_row["role"], "retries_used": used, "last_error": err_dict},
                )
                loop_bounded_rework = False
        dec_key = (
            f"sup:{ticket_id}:v{fresh_row['current_rev']}:a{attempts}"
            if reopen_epoch == 0
            else f"sup:{ticket_id}:e{reopen_epoch}:v{fresh_row['current_rev']}:a{attempts}"
        )

        can_audit = (
            _can_invoke_supervisor_obj(engine, sup.escalation_supervisor)
            and bool(allowed_meta)
            and (loop_row is None or not has_bounded_loop or int(loop_row["current_round"]) < int(loop_row["max_rounds"]))
        )
        if can_audit:
            audit_trigger: str | None = None
            if dec.action == "escalate":
                audit_trigger = "pre_park_escalation"
            elif dec.action == "rework":
                try:
                    resolved_targets = resolve_rework_targets(
                        dec,
                        tickets_by_id=tickets_by_id,
                        allowed_target_ids=allowed_map.keys(),
                    )
                    resolved_tids = [tid for tid, _ in resolved_targets]
                except Exception:
                    resolved_tids = []
                all_decs = engine.store.list_decisions(run_id)
                epoch_sup_decs = [
                    d
                    for d in all_decs
                    if d.get("applied")
                    and d.get("reviewer_ticket_id") == f"supervisor:{ticket_id}"
                    and ((f":e{reopen_epoch}:" in d["decision_key"]) if reopen_epoch > 0 else (":e" not in d["decision_key"]))
                ]
                audited_keys = {
                    (ev.get("payload") or {}).get("decision_key")
                    for ev in engine.store.trace_events(run_id)
                    if ev.get("event_type") == "escalation_audit_completed" and ev.get("ticket_id") == ticket_id
                }
                unaudited_reworks: list[dict[str, Any]] = []
                for prev_dec in reversed(epoch_sup_decs):
                    if prev_dec["decision_key"] in audited_keys or prev_dec.get("action") != "rework":
                        break
                    unaudited_reworks.append(prev_dec)
                if resolved_tids and unaudited_reworks:
                    prev_dec = unaudited_reworks[0]
                    raw_prev_data = prev_dec.get("data")
                    prev_data: Mapping[str, Any] = raw_prev_data if isinstance(raw_prev_data, Mapping) else {}
                    prev_tids = [str(x) for x in (prev_data.get("target_ticket_ids") or ())]
                    if not prev_tids and prev_dec.get("target_ticket_id"):
                        prev_tids = [str(prev_dec["target_ticket_id"])]
                    if prev_tids and set(prev_tids) == set(resolved_tids):
                        audit_trigger = "stagnant_duplicate_target"
                if audit_trigger is None and len(unaudited_reworks) >= 2:
                    audit_trigger = "two_round_fault_stagnation"

            if audit_trigger is not None:
                dec = maybe_run_escalation_audit(
                    engine,
                    sup,
                    run_id=run_id,
                    ticket_id=ticket_id,
                    rev=int(fresh_row["current_rev"]),
                    trigger=audit_trigger,
                    decision_key=dec_key,
                    reopen_epoch=reopen_epoch,
                    enriched_incident=enriched_incident,
                    proposed_dec=dec,
                    allowed_meta=allowed_meta,
                    tickets_by_id=tickets_by_id,
                    cancel_check=eff_cancel,
                )
                if eff_cancel():
                    return
                loop_bounded_rework = dec.action == "rework" and has_bounded_loop

        dec_round_num = (
            int(loop_row["current_round"])
            if loop_bounded_rework and loop_row is not None
            else int(fresh_row["current_rev"])
        )
        apply_unified_decision(
            engine.store,
            run_id=run_id,
            decision_key=dec_key,
            source_kind="supervisor",
            reviewer_ticket_id=f"supervisor:{ticket_id}",
            decision=dec,
            allowed_target_ids=allowed_map.keys(),
            loop_key=owner_loop_key,
            round_num=dec_round_num,
            faulted_ticket_id=ticket_id,
            callables=definitions_for(run_id).callables,
        )
    except CircuitBreakerTrippedError:
        return
    except Exception as dec_exc:
        if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
            return
        dec_err = {"type": type(dec_exc).__name__, "message": str(dec_exc), "ticket_id": ticket_id}
        if _is_budget_fault(dec_exc):
            dec_err = {**err_dict, "ticket_id": ticket_id, "supervisor_skipped": str(dec_exc)}
            engine.store.set_ticket_state(run_id, ticket_id, "failed", error=dec_err)
            engine.store.update_run_status(run_id, "failed", error=dec_err)
            return
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=dec_err)
        engine.store.update_run_status(run_id, "failed", error=dec_err)
        raise


def reconcile_interrupted_tickets(engine: WorkflowEngine, run_id: str) -> None:
    should_reconcile_invs = False
    with engine.store.run_transaction(run_id):
        run_state = engine.store.get_run(run_id)
        if run_state["status"] == "waiting" and not engine.store.list_open_waits(run_id):
            engine.store.update_run_status(run_id, "running")
            run_state = engine.store.get_run(run_id)
        if run_state["status"] not in ("running", "waiting"):
            return
        should_reconcile_invs = True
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
    if not should_reconcile_invs:
        return
    with engine.db.connect() as conn:
        active_invs = conn.execute(
            sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.session_id, sdk_invocations.c.state).where(
                sdk_invocations.c.run_id == run_id,
                sdk_invocations.c.state.in_(("queued", "running")),
            )
        ).mappings().all()
    if not active_invs:
        return
    if engine.agent_app is not None:
        with engine.agent_app._lock:
            in_process = set(engine.agent_app._executing_invocations)
        has_live_local = any(str(r["invocation_id"]) in in_process for r in active_invs)
        res = engine.agent_app.terminate(
            run_id=run_id,
            reason="interrupted by workflow driver restart",
            wait=True,
            timeout=5.0 if has_live_local else 0.1,
        )
        for inv_id in res.get("still_active") or ():
            with engine.agent_app._lock:
                still_live = inv_id in engine.agent_app._executing_invocations
            if not still_live:
                engine.agent_app._set_invocation_terminal(
                    inv_id,
                    state="cancelled",
                    error={"type": "Cancelled", "message": "interrupted by workflow driver restart"},
                )
    else:
        err_doc = {"type": "Cancelled", "message": "interrupted by workflow driver restart"}
        for r in active_invs:
            inv_id = str(r["invocation_id"])
            terminate_store_tasks(
                engine.db,
                invocation_id=inv_id,
                reason="interrupted by workflow driver restart",
            )
            with engine.db.begin() as conn:
                conn.execute(
                    sa.update(sdk_invocations)
                    .where(
                        sdk_invocations.c.invocation_id == inv_id,
                        sdk_invocations.c.state.in_(("queued", "running")),
                    )
                    .values(state="cancelled", cancel_requested=1, error_json=err_doc, updated_at=time.time())
                )
    for r in active_invs:
        rollback_invocation_session(
            engine.db,
            session_id=r["session_id"],
            invocation_id=str(r["invocation_id"]),
        )


__all__ = [
    "handle_branch_fault",
    "invoke_supervisor",
    "maybe_periodic_supervision",
    "reconcile_interrupted_tickets",
]
