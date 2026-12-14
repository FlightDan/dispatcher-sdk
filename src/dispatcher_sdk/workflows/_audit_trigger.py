"""Build the application policy input for optional escalation review."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any

from ._rework_targets import resolve_rework_targets
from .contracts import ContractError, Decision, InvalidReworkTargetError, SupervisionPolicy


def _readonly(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _readonly(item) for key, item in value.items()})
    if isinstance(value, (tuple, list)):
        return tuple(_readonly(item) for item in value)
    return value


def choose_escalation_trigger(
    engine: Any, policy: SupervisionPolicy, *, run_id: str, ticket_id: str, epoch: int,
    source_kind: str, decision: Decision, tickets_by_id: Mapping[str, Mapping[str, Any]], allowed_ids: Sequence[str],
) -> str | None:
    if policy.escalation_trigger is None:
        return "pre_park_escalation" if decision.action == "escalate" else None
    target_ids: list[str] = []
    if decision.action == "rework":
        try:
            targets = resolve_rework_targets(decision, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_ids)
        except InvalidReworkTargetError:
            pass
        else:
            target_ids = [tid for tid, _ in targets]
    epoch_prefix = f"sup:{ticket_id}:" + (f"e{epoch}:" if epoch else "") + "v"
    history = [
        d for d in engine.store.list_decisions(run_id)
        if d["applied"] and d["reviewer_ticket_id"] == f"supervisor:{ticket_id}"
        and d["decision_key"].startswith(epoch_prefix)
    ]
    audited = frozenset(
        ev["payload"]["decision_key"] for ev in engine.store.trace_events(run_id)
        if ev["event_type"] == "escalation_audit_completed" and ev["ticket_id"] == ticket_id
        and (ev.get("payload") or {}).get("reopen_epoch") == epoch and "decision_key" in ev["payload"]
    )
    trigger = policy.escalation_trigger(_readonly({
        "run_id": run_id, "ticket_id": ticket_id, "reopen_epoch": epoch, "source_kind": source_kind,
        "proposed_decision": decision.to_dict(), "resolved_target_ids": target_ids,
        "epoch_supervisor_decisions": history, "audited_decision_keys": audited,
    }))
    if trigger is not None and (not isinstance(trigger, str) or not trigger.strip()):
        raise ContractError("escalation_trigger must return a non-empty string or None")
    return trigger
