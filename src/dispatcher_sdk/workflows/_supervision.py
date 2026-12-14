"""Branch-scoped fault supervision, periodic supervision, and crash reconciliation for WorkflowEngine."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import inspect
import json
import time
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from ..agents._execution_owner import invocation_execution_owner
from ..agents.ports import RuntimeRequest
from ..core.errors import BudgetError, RecoveryRequiredError, digest
from ._audit_trigger import choose_escalation_trigger
from ._definitions import definitions_for
from ._incident_payload import _compact_supervisor_payload, compact_details
from ._dsl_core import Role, StepHandle, SubworkflowDefinition, WorkflowDefinition
from ._triad_codec import _run_awaitable_sync
from ._runtime_bridge import DirectWorkflowHostPort
from .contracts import CircuitBreakerTrippedError, ContractError, Decision, SupervisionPolicy, WorkflowExecutionError
from .convergence import apply_unified_decision, collect_reachable_rework_targets, resolve_rework_targets

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def invoke_supervisor(
    engine: WorkflowEngine,
    supervisor_obj: Any,
    incident: Mapping[str, Any],
    *,
    allowed_targets: Sequence[Mapping[str, Any]],
    enriched_keys: Sequence[str] = (),
    deadline: float | None = None,
    cancel_check: Callable[[], bool] | None = None,
) -> Decision:
    payload = {**incident, "allowed_rework_targets": list(allowed_targets)}
    decision_ctx = {
        "kind": str(incident.get("kind") or "supervision"),
        "ticket_id": incident.get("ticket_id"),
        "allowed_rework_targets": list(allowed_targets),
    }
    if decision_ctx["kind"] == "periodic":
        decision_ctx["allowed_wait_keys"] = list(incident.get("allowed_wait_keys") or ())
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
            compact_payload = _compact_supervisor_payload(payload, enriched_keys=enriched_keys)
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
                except Exception as inv_exc:
                    inv_row = engine.agent_app.get_invocation(inv.invocation_id) or {}
                    inv_err = inv_row.get("error") or {}
                    if isinstance(inv_err, Mapping) and inv_err and type(inv_exc).__name__ == "AgentExecutionError":
                        raise WorkflowExecutionError(
                            str(inv_exc),
                            ticket_id=str(incident.get("ticket_id") or "") or None,
                            error_type=str(inv_err.get("error_type") or inv_err.get("type") or type(inv_exc).__name__),
                            details=dict(inv_err),
                        ) from inv_exc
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
                invocation_id=f"sup-{digest([incident, supervisor_obj.name, engine.store.get_reopen_epoch(run_id_str)])[:24]}",
                db=engine.db,
                attempt=max(1, engine.store.current_driver_epoch(run_id_str)),
                reconciler=engine.reconciler,
                agent=supervisor_obj.name,
                run_id=str(incident["run_id"]),
                workspace=ws,
                deadline=eff_dl,
                decision_context=decision_ctx,
                cancel_check=cancel_check,
            )
            try:
                with invocation_execution_owner(engine.db, hp._invocation_id):
                    raw = engine._ephemeral_adapter.execute(
                        RuntimeRequest(
                            hp._invocation_id,
                            supervisor_obj.name,
                            {},
                            "",
                            _compact_supervisor_payload(payload, enriched_keys=enriched_keys),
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
        "allowed_wait_keys": list(sup.allowed_periodic_wait_keys),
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
            if wk not in sup.allowed_periodic_wait_keys:
                raise ContractError(f"periodic wait key {wk!r} is not declared in allowed_wait_keys; submit ok to continue")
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
        if _is_budget_fault(exc) and engine.store.get_run(run_id)["status"] != "cancelled":
            budget_err = {**_build_fault_error_dict(exc), "error_type": "BudgetError"}
            engine.store.update_run_status(run_id, "failed", error=budget_err)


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
        err_dict["details"] = compact_details(safe)
    return err_dict


def _is_budget_fault(exc: BaseException) -> bool:
    if isinstance(exc, BudgetError):
        return True
    if getattr(exc, "error_type", None) == "BudgetError":
        return True
    details = getattr(exc, "details", None)
    code = getattr(exc, "code", None)
    if (not isinstance(code, str) or not code.startswith("budget_")) and isinstance(details, Mapping):
        code = details.get("code")
    if isinstance(code, str) and code.startswith("budget_"):
        return True
    if isinstance(details, Mapping) and (details.get("type") == "BudgetError" or details.get("error_type") == "BudgetError"):
        return True
    return False


def _can_invoke_supervisor_obj(engine: WorkflowEngine, supervisor_obj: Any) -> bool:
    if supervisor_obj is None or getattr(engine, "_is_testrun", False):
        return False
    if isinstance(supervisor_obj, (Role, StepHandle)):
        if supervisor_obj.name in engine.handlers:
            return True
        if engine.agent_app is not None:
            agents_map = getattr(engine.agent_app, "_agents", None)
            return True if agents_map is None else (supervisor_obj.name in agents_map)
        return engine._ephemeral_adapter is not None
    return callable(supervisor_obj)


def _enrich_incident(
    engine: WorkflowEngine,
    sup: SupervisionPolicy | None,
    run_id: str,
    incident: Mapping[str, Any],
) -> tuple[dict[str, Any], list[str]]:
    enriched_keys: list[str] = []
    out = dict(incident)
    try:
        decisions = engine.store.list_decisions(run_id)
    except Exception:
        decisions = []
    if decisions:
        out["last_decisions"] = [
            {
                "decision_key": d["decision_key"],
                "round_num": d["round_num"],
                "reviewer_ticket_id": d["reviewer_ticket_id"],
                "action": d["action"],
                "target_ticket_id": d["target_ticket_id"],
                **({"target_ticket_ids": list(d["data"]["target_ticket_ids"])}
                   if isinstance(d.get("data"), Mapping) and d["data"].get("target_ticket_ids") else {}),
                "applied": d["applied"],
                "reason": (str(d["reason"])[:240] if d.get("reason") else None),
            }
            for d in decisions[-6:]
        ]
    enricher = sup.incident_enricher if sup is not None else None
    if enricher is not None:
        try:
            extra = enricher(engine, run_id, dict(out))
            if isinstance(extra, Mapping):
                for key, val in extra.items():
                    if key not in out:
                        out[key] = val
                        enriched_keys.append(key)
        except Exception as enrich_exc:
            try:
                engine.store.record_trace(
                    run_id,
                    "incident_enricher_error",
                    payload={"error": f"{type(enrich_exc).__name__}: {enrich_exc}"},
                )
            except Exception:
                pass
    return out, enriched_keys


def maybe_run_escalation_audit(
    engine: WorkflowEngine,
    sup: SupervisionPolicy | None,
    *,
    run_id: str,
    ticket_id: str,
    rev: int,
    trigger: str,
    decision_key: str,
    reopen_epoch: int,
    enriched_incident: Mapping[str, Any],
    enriched_keys: Sequence[str] = (),
    proposed_dec: Decision,
    allowed_meta: Sequence[Mapping[str, Any]],
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    cancel_check: Callable[[], bool] | None = None,
) -> Decision:
    if sup is None or not _can_invoke_supervisor_obj(engine, sup.escalation_supervisor):
        return proposed_dec
    if not allowed_meta:
        return proposed_dec
    if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
        return proposed_dec

    audit_incident = {
        **enriched_incident,
        "kind": "escalation_audit",
        "audit_trigger": trigger,
        "proposed_decision": proposed_dec.to_dict(),
    }
    try:
        audit_dec = invoke_supervisor(
            engine,
            sup.escalation_supervisor,
            audit_incident,
            enriched_keys=enriched_keys,
            allowed_targets=allowed_meta,
            deadline=sup.deadline,
            cancel_check=cancel_check,
        )
    except Exception as audit_exc:
        if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
            raise
        if _is_budget_fault(audit_exc):
            raise
        engine.store.record_trace(
            run_id,
            "escalation_audit_error",
            ticket_id=ticket_id,
            rev=rev,
            payload={
                "trigger": trigger,
                "decision_key": decision_key,
                "reopen_epoch": reopen_epoch,
                "error": f"{type(audit_exc).__name__}: {audit_exc}",
            },
        )
        return proposed_dec

    trace_payload: dict[str, Any] = {
        "trigger": trigger,
        "decision_key": decision_key,
        "reopen_epoch": reopen_epoch,
        "proposed": proposed_dec.to_dict(),
        "audited": audit_dec.to_dict(),
    }
    if audit_dec.action == "rework":
        try:
            resolve_rework_targets(
                audit_dec,
                tickets_by_id=tickets_by_id,
                allowed_target_ids=[str(m["ticket_id"]) for m in allowed_meta],
            )
        except Exception as target_exc:
            trace_payload["rejected_invalid_target"] = f"{type(target_exc).__name__}: {target_exc}"
            engine.store.record_trace(
                run_id,
                "escalation_audit_completed",
                ticket_id=ticket_id,
                rev=rev,
                payload=trace_payload,
            )
            return proposed_dec

    engine.store.record_trace(
        run_id,
        "escalation_audit_completed",
        ticket_id=ticket_id,
        rev=rev,
        payload=trace_payload,
    )
    if audit_dec.action == "escalate":
        prop_rep = dict(proposed_dec.report) if isinstance(proposed_dec.report, Mapping) else {}
        aud_rep = dict(audit_dec.report) if isinstance(audit_dec.report, Mapping) else {}
        merged_report = {
            **prop_rep,
            **aud_rep,
            "senior_escalation_audit": {
                "trigger": trigger,
                "proposed_reason": proposed_dec.reason,
                "auditor_reason": audit_dec.reason,
            },
        }
        return Decision.escalate(report=merged_report, reason=audit_dec.reason or proposed_dec.reason)
    return audit_dec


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
    if isinstance(exc, RecoveryRequiredError):
        report = {"type": "RecoveryRequiredError", "key": exc.intent_key, "message": str(exc), "ticket_id": ticket_id}
        if exc.details.get("invocation_id"):
            report["invocation_id"] = exc.details["invocation_id"]
        with engine.store.run_transaction(run_id):
            engine.store.set_ticket_state(run_id, ticket_id, "parked", error=report)
            engine.store.update_run_status(run_id, "parked_action_required", parked_report=report)
        return
    sup = wf_def.supervision
    err_dict = _build_fault_error_dict(exc)
    engine.store.record_trace(run_id, "ticket_failed", ticket_id=ticket_id, rev=int(ticket_row["current_rev"]), payload=err_dict)
    if _is_budget_fault(exc) or getattr(engine, "_is_testrun", False):
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=err_dict)
        engine.store.update_run_status(run_id, "failed", error={**err_dict, "ticket_id": ticket_id})
        return

    fresh_row = engine.store.get_ticket(run_id, ticket_id) or ticket_row
    if str(fresh_row["state"]) == "cancelled" or engine.store.get_run(run_id)["status"] == "cancelled":
        return

    exc_details = getattr(exc, "details", None)
    dirty_paths = list(
        getattr(exc, "dirty_paths", ())
        or (exc_details.get("dirty_paths") if isinstance(exc_details, Mapping) else ())
        or ()
    )
    attempts = engine.store.get_ticket_attempts(run_id, ticket_id)
    fresh_payload = fresh_row.get("payload")
    if isinstance(fresh_payload, Mapping) and fresh_payload.get("_sdk_inline_fault"):
        inline_err = {**err_dict, "attempt": attempts, **({"dirty_paths": dirty_paths} if dirty_paths else {})}
        engine.store.set_ticket_state(
            run_id, ticket_id, "faulted", error=inline_err, expected_rev=int(fresh_row["current_rev"])
        )
        return

    if sup is None:
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=err_dict)
        engine.store.update_run_status(run_id, "failed", error={**err_dict, "ticket_id": ticket_id})
        return

    engine.store.set_ticket_state(run_id, ticket_id, "supervising", error=err_dict)
    engine.store.record_trace(run_id, "supervision_started", ticket_id=ticket_id, rev=int(fresh_row["current_rev"]), payload=err_dict)
    tickets_by_id = {t["ticket_id"]: t for t in engine.store.list_tickets(run_id)}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, [ticket_id])
    allowed_meta = [{"ticket_id": tid, "role": r["role"], "instance_key": r["instance_key"]} for tid, r in allowed_map.items()]
    reopen_epoch = engine.store.get_reopen_epoch(run_id)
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
    enriched_incident, enriched_keys = _enrich_incident(engine, sup, run_id, incident)
    try:
        dec = invoke_supervisor(
            engine,
            sup.supervisor,
            enriched_incident,
            enriched_keys=enriched_keys,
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
            and (
                not has_bounded_loop
                or loop_row is None
                or int(loop_row["current_round"]) < int(loop_row["max_rounds"])
            )
        )
        if can_audit:
            audit_trigger = choose_escalation_trigger(
                engine, sup, run_id=run_id, ticket_id=ticket_id, epoch=reopen_epoch, source_kind="branch_fault",
                decision=dec, tickets_by_id=tickets_by_id, allowed_ids=tuple(allowed_map),
            )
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
                    enriched_incident=enriched_incident, enriched_keys=enriched_keys,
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
        dec_err: dict[str, Any] = {"type": type(dec_exc).__name__, "message": str(dec_exc), "ticket_id": ticket_id}
        if _is_budget_fault(dec_exc):
            budget_err = _build_fault_error_dict(dec_exc)
            dec_err = {
                **budget_err,
                "error_type": "BudgetError",
                "ticket_id": ticket_id,
                "original_error": err_dict,
                "supervisor_skipped": str(dec_exc),
            }
            engine.store.set_ticket_state(run_id, ticket_id, "failed", error=dec_err)
            engine.store.update_run_status(run_id, "failed", error=dec_err)
            return
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=dec_err)
        engine.store.update_run_status(run_id, "failed", error=dec_err)
        raise


from ._reconcile import reconcile_interrupted_tickets


__all__ = [
    "handle_branch_fault",
    "invoke_supervisor",
    "maybe_periodic_supervision",
    "reconcile_interrupted_tickets",
]
