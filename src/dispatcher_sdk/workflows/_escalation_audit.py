"""Supervision payload compaction, incident enrichment, and senior escalation auditing."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from ..core.errors import BudgetError, MAX_DB_HANDLE_BYTES, canonical_json
from ._definitions import definitions_for
from ._dsl_core import Role, StepHandle
from .contracts import Decision, SupervisionPolicy
from .convergence import resolve_rework_targets

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def _compact_supervisor_payload(payload: dict[str, Any], *, max_bytes: int = MAX_DB_HANDLE_BYTES - 1024) -> dict[str, Any]:
    out = dict(payload)

    def _size(obj: Any) -> int:
        return len(canonical_json(obj).encode("utf-8"))

    if _size(out) <= max_bytes:
        return out
    for key in ("settled_handoffs", "unit_ownership", "last_decisions"):
        if key in out:
            out.pop(key, None)
            if _size(out) <= max_bytes:
                return out
    err = out.get("error")
    if isinstance(err, Mapping):
        err_copy = dict(err)
        msg = str(err_copy.get("message") or "")
        for cap in (3000, 1800, 900, 400):
            if len(msg) > cap:
                err_copy["message"] = msg[:800] + "\n...\n" + msg[-(cap - 400):] if cap >= 1200 else msg[-cap:]
                out["error"] = err_copy
                if _size(out) <= max_bytes:
                    return out
    return out


def _is_budget_fault(exc: BaseException) -> bool:
    if isinstance(exc, BudgetError):
        return True
    if getattr(exc, "error_type", None) == "BudgetError":
        return True
    details = getattr(exc, "details", None)
    code = getattr(exc, "code", None) or (details.get("code") if isinstance(details, Mapping) else None)
    if isinstance(code, str) and code.startswith("budget_"):
        return True
    if isinstance(details, Mapping) and details.get("type") == "BudgetError":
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
) -> dict[str, Any]:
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
        except Exception as enrich_exc:
            try:
                engine.store.record_trace(
                    run_id,
                    "incident_enricher_error",
                    payload={"error": f"{type(enrich_exc).__name__}: {enrich_exc}"},
                )
            except Exception:
                pass
    return out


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
    proposed_dec: Decision,
    allowed_meta: Sequence[Mapping[str, Any]],
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    cancel_check: Callable[[], bool] | None = None,
) -> Decision:
    from ._supervision import invoke_supervisor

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
            allowed_targets=allowed_meta,
            deadline=sup.deadline,
            cancel_check=cancel_check,
        )
    except Exception as audit_exc:
        if (cancel_check is not None and cancel_check()) or engine.store.get_run(run_id)["status"] == "cancelled":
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


def maybe_audit_review_escalation(
    engine: WorkflowEngine,
    *,
    run_id: str,
    ticket_id: str,
    role_name: str,
    instance_key: Any,
    rev: int,
    loop_key: str,
    round_num: int,
    max_rounds: int | None,
    decision_key: str,
    dec: Decision,
    allowed_meta: Sequence[Mapping[str, Any]],
    tickets_by_id: Mapping[str, Mapping[str, Any]],
) -> Decision:
    """Audit a reviewer's `Decision.escalate` via `escalation_supervisor` before parking the run."""
    if (
        dec.action != "escalate"
        or not allowed_meta
        or (max_rounds is not None and round_num >= max_rounds)
        or getattr(engine, "_is_testrun", False)
    ):
        return dec
    sup = definitions_for(run_id).supervision
    if sup is None or sup.escalation_supervisor is None:
        return dec
    review_incident = _enrich_incident(
        engine,
        sup,
        run_id,
        {
            "kind": "review_escalation",
            "run_id": run_id,
            "ticket_id": ticket_id,
            "role": role_name,
            "instance_key": instance_key,
            "rev": int(rev),
            "loop_key": loop_key,
            "round": round_num,
            "max_rounds": max_rounds,
            "error": {"type": "ReviewEscalation", "message": dec.reason or ""},
        },
    )
    store = engine.store
    return maybe_run_escalation_audit(
        engine,
        sup,
        run_id=run_id,
        ticket_id=ticket_id,
        rev=int(rev),
        trigger="pre_park_review_escalation",
        decision_key=decision_key,
        reopen_epoch=store.get_reopen_epoch(run_id),
        enriched_incident=review_incident,
        proposed_dec=dec,
        allowed_meta=allowed_meta,
        tickets_by_id=tickets_by_id,
        cancel_check=lambda: store.get_run(run_id)["status"] == "cancelled",
    )
