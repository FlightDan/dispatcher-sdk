"""Branch-scoped fault supervision, periodic supervision, and crash reconciliation for WorkflowEngine."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import inspect
import json
import time
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..agents.ports import RuntimeRequest
from ._definitions import definitions_for
from ..core.errors import digest
from ._dsl import Role, StepHandle, SubworkflowDefinition, WorkflowDefinition, _run_awaitable_sync
from ._runtime_bridge import DirectWorkflowHostPort
from .contracts import ContractError, Decision, SchemaValidationError, WorkflowExecutionError
from .convergence import apply_unified_decision, collect_reachable_rework_targets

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
    if isinstance(supervisor_obj, (Role, StepHandle)):
        fn = engine.handlers.get(supervisor_obj.name)
        if fn is not None:
            raw = fn(payload)
        elif engine.agent_app is not None:
            rem = None if deadline is None else max(0.05, deadline - time.time())
            inv = engine._invoke_agent(str(incident["run_id"]), supervisor_obj.name, payload, timeout=rem)
            dl_wait = None if rem is None else time.monotonic() + rem
            while True:
                if cancel_check is not None and cancel_check():
                    inv.cancel()
                    raise WorkflowExecutionError("workflow cancelled", error_type="Cancelled")
                slice_t = 0.05 if dl_wait is None else max(0.01, min(0.05, dl_wait - time.monotonic()))
                try:
                    raw = inv.wait(timeout=slice_t)
                    break
                except TimeoutError:
                    if dl_wait is not None and time.monotonic() >= dl_wait:
                        inv.cancel()
                        raise
        elif engine._ephemeral_adapter is not None:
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
                    RuntimeRequest(hp._invocation_id, supervisor_obj.name, {}, "", payload, ws, engine.state_dir, None, hp._deadline),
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
    if sup is None:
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
    try:
        dec = invoke_supervisor(
            engine,
            sup.supervisor,
            incident,
            allowed_targets=allowed_meta,
            deadline=sup.deadline,
            cancel_check=cancel_check or (lambda: engine.store.get_run(run_id)["status"] == "cancelled"),
        )
        if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
            return
        if dec.action in ("retry", "rework", "ok") and sup.max_retries is not None:
            used = engine.store.count_supervisor_retries(run_id, ticket_id)
            if used >= sup.max_retries:
                dec = Decision.escalate(
                    reason=f"supervisor max_retries ({sup.max_retries}) exhausted for {ticket_id}",
                    report={"ticket_id": ticket_id, "role": fresh_row["role"], "retries_used": used, "last_error": err_dict},
                )
        dec_key = (
            f"sup:{ticket_id}:v{fresh_row['current_rev']}:a{attempts}"
            if reopen_epoch == 0
            else f"sup:{ticket_id}:e{reopen_epoch}:v{fresh_row['current_rev']}:a{attempts}"
        )
        apply_unified_decision(
            engine.store,
            run_id=run_id,
            decision_key=dec_key,
            source_kind="supervisor",
            reviewer_ticket_id=f"supervisor:{ticket_id}",
            decision=dec,
            allowed_target_ids=allowed_map.keys(),
            loop_key=fresh_row.get("owner_loop_key"),
            round_num=int(fresh_row["current_rev"]),
            faulted_ticket_id=ticket_id,
            callables=definitions_for(run_id).callables,
        )
    except Exception as dec_exc:
        if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
            return
        dec_err = {"type": type(dec_exc).__name__, "message": str(dec_exc), "ticket_id": ticket_id}
        engine.store.set_ticket_state(run_id, ticket_id, "failed", error=dec_err)
        engine.store.update_run_status(run_id, "failed", error=dec_err)
        raise


def reconcile_interrupted_tickets(engine: WorkflowEngine, run_id: str) -> None:
    with engine.store.run_transaction(run_id):
        run_state = engine.store.get_run(run_id)
        if run_state["status"] == "waiting" and not engine.store.list_open_waits(run_id):
            engine.store.update_run_status(run_id, "running")
            run_state = engine.store.get_run(run_id)
        if run_state["status"] not in ("running", "waiting"):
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


__all__ = [
    "handle_branch_fault",
    "invoke_supervisor",
    "maybe_periodic_supervision",
    "reconcile_interrupted_tickets",
]
