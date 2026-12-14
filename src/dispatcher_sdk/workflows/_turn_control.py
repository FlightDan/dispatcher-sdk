"""Turn review verdicts, explicit fault supervision, causal commit, and workflow parking."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
import time
from typing import TYPE_CHECKING, Any, NoReturn

import sqlalchemy as sa

from ..core.db import wf_converge_loops, wf_decisions, wf_tickets
from ..core.errors import digest
from ._definitions import definitions_for
from ._audit_trigger import choose_escalation_trigger
from ._rework_targets import (
    _format_target_candidate,
    collect_reachable_rework_targets,
    resolve_rework_targets,
)
from ._triad_codec import _SuspendWorkflow, _extract_tickets_and_encode
from ._user_state import TicketFaultError, flush_state_overlay
from .contracts import CircuitBreakerTrippedError, ContractError, Decision, Snapshot
from .convergence import apply_unified_decision

if TYPE_CHECKING:
    from ._dsl import ConvergeTurn, WorkflowContext


@dataclass(frozen=True)
class ReviewVerdict:
    """Evaluated reviewer verdict returned by ``await turn.review(...)`` before ``turn.apply(...)``."""

    decision: Decision | None
    decision_key: str
    reviewer_ticket_id: str
    loop_key: str
    round_num: int
    allowed_targets: tuple[dict[str, Any], ...] = ()
    target_ticket_ids: tuple[str, ...] = ()
    target_selectors: tuple[str, ...] = ()
    input_snapshots: tuple[Snapshot[Any], ...] = ()
    fault: TicketFaultError | None = None
    _already_applied: bool = False

    @property
    def ok(self) -> bool:
        return self.fault is None and self.decision is not None and self.decision.action in ("ok", "waive")

    @property
    def is_ok(self) -> bool:
        return self.ok

    @property
    def action(self) -> str:
        return "fault" if (self.fault is not None or self.decision is None) else self.decision.action

    @property
    def reason(self) -> str | None:
        if self.fault is not None:
            return str(self.fault)
        return None if self.decision is None else self.decision.reason

    @property
    def instructions(self) -> str | None:
        return None if self.decision is None else self.decision.instructions

    @property
    def report(self) -> dict[str, Any] | None:
        return None if self.decision is None else self.decision.report

    @property
    def progress_metric(self) -> float | int | None:
        return None if self.decision is None else self.decision.progress_metric


def review_turn(
    turn: ConvergeTurn,
    reviewer: Any,
    *args: Any,
    allow_rework: bool = True,
    allow_audit: bool | None = None,
    progress_metric: float | int | None = None,
    **kwargs: Any,
) -> ReviewVerdict:
    from ._dsl_core import BoundRole, BoundStep, Role, StepHandle

    if isinstance(reviewer, BoundRole):
        role_obj: Role | StepHandle = reviewer.role
        inst_key: str | None = reviewer.instance_key
    elif isinstance(reviewer, BoundStep):
        role_obj = reviewer.step_handle
        inst_key = reviewer.instance_key
    elif isinstance(reviewer, (Role, StepHandle)):
        role_obj = reviewer
        inst_key = None
    else:
        raise ContractError(f"turn.review reviewer must be Role/BoundRole/StepHandle/BoundStep, got {reviewer!r}")

    ctx = turn._ctx
    reviewer_label = f"{role_obj.name}[{inst_key}]" if inst_key is not None else role_obj.name
    dec_ticket_id = ctx._next_ticket_id(role_obj.name, inst_key)
    expected_base = f"{turn.loop_key}/{reviewer_label}"
    suffix = dec_ticket_id[len(expected_base) :] if dec_ticket_id.startswith(expected_base) else ""
    lineage: list[tuple[str, int]] = []
    encoded_args = [_extract_tickets_and_encode(a, lineage=lineage) for a in args]
    encoded_kwargs = {k: _extract_tickets_and_encode(v, lineage=lineage) for k, v in kwargs.items()}
    inputs_digest = digest({
        "role": role_obj.name, "instance_key": inst_key, "args": encoded_args,
        "kwargs": encoded_kwargs, "lineage": [[tid, r] for tid, r in lineage],
    })
    turn._last_inputs_digest = inputs_digest

    store = ctx.engine.store
    tickets_by_id = {r["ticket_id"]: r for r in store.list_tickets(ctx.run_id)}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, [tid for tid, _ in lineage])
    allowed_targets = [
        {
            "ticket_id": tid, "role": r["role"], "instance_key": r["instance_key"],
            "selector": f"{r['role']}[{r['instance_key']}]" if r["instance_key"] else r["role"],
        }
        for tid, r in allowed_map.items()
    ]

    base_key = f"{turn.loop_key}:r{turn.round}:{reviewer_label}{suffix}"
    decision_key = base_key
    existing_dec = store.get_decision(ctx.run_id, decision_key)

    if existing_dec is not None and existing_dec["applied"] and existing_dec["action"] == "wait":
        wait_idx = 0
        while existing_dec is not None and existing_dec["applied"] and existing_dec["action"] == "wait":
            w_key = existing_dec.get("wait_key")
            wait_row = store.get_wait(ctx.run_id, w_key) if w_key else None
            if wait_row is None or wait_row["state"] == "open":
                turn._had_non_ok = True
                ctx._suspended_in_pass = True
                raise _SuspendWorkflow([existing_dec["reviewer_ticket_id"]])
            wait_idx += 1
            decision_key = f"{base_key}:w{wait_idx}"
            existing_dec = store.get_decision(ctx.run_id, decision_key)

    if existing_dec is not None and existing_dec["applied"]:
        if not turn.frozen and existing_dec["action"] in ("ok", "waive"):
            existing_trow = store.get_ticket(ctx.run_id, existing_dec["reviewer_ticket_id"])
            saved_dctx = (existing_trow or {}).get("payload", {}).get("_sdk_decision_context") or {}
            accepts_waiver_lineage = False
            if existing_dec["action"] == "waive":
                found, expected_lineage = store.get_effect(ctx.run_id, f"__waiver_lineage__:{decision_key}")
                accepts_waiver_lineage = found and expected_lineage == [[tid, rev] for tid, rev in lineage]
            if (saved_dctx.get("inputs_digest") is not None
                    and saved_dctx["inputs_digest"] != inputs_digest and not accepts_waiver_lineage):
                turn.round = store.reopen_loop(ctx.run_id, turn.loop_key, force_bump=True)
                turn.converged = False
                decision_key = f"{turn.loop_key}:r{turn.round}:{reviewer_label}{suffix}"
                existing_dec = store.get_decision(ctx.run_id, decision_key)
        if existing_dec is not None and existing_dec["applied"]:
            saved_data = existing_dec.get("data")
            saved_targets = tuple(saved_data.get("target_ticket_ids") or ()) if isinstance(saved_data, Mapping) else ()
            if not saved_targets and existing_dec.get("target_ticket_id"):
                saved_targets = (existing_dec["target_ticket_id"],)
            applied_dec = Decision(
                action=existing_dec["action"], target=existing_dec.get("target_ticket_id"),
                instructions=existing_dec.get("instructions"), wait_key=existing_dec.get("wait_key"),
                fallback_data=existing_dec.get("waive_fallback"), report=existing_dec.get("report"),
                reason=existing_dec.get("reason"), progress_metric=existing_dec.get("progress_metric"),
                data=saved_data, targets=saved_targets or None,
            )
            return ReviewVerdict(
                decision=applied_dec, decision_key=decision_key,
                reviewer_ticket_id=existing_dec["reviewer_ticket_id"],
                loop_key=turn.loop_key, round_num=turn.round,
                allowed_targets=tuple(allowed_targets), target_ticket_ids=saved_targets, _already_applied=True,
            )

    ticket = ctx._spawn_decision_ticket(
        ticket_id=dec_ticket_id, role_obj=role_obj, instance_key=inst_key,
        loop_key=turn.loop_key, round_num=turn.round, max_rounds=turn.max_rounds,
        breaker=turn.circuit_breaker, decision_key=decision_key, inputs_digest=inputs_digest,
        allowed_targets=allowed_targets, lineage=lineage,
        encoded_args=encoded_args, encoded_kwargs=encoded_kwargs, allow_rework=allow_rework,
    )
    snap = ctx._resolve_ticket(ticket)
    if snap.fault is not None:
        return ReviewVerdict(
            decision=None, decision_key=decision_key, reviewer_ticket_id=ticket.ticket_id,
            loop_key=turn.loop_key, round_num=turn.round, allowed_targets=tuple(allowed_targets),
            fault=snap.fault,
        )

    input_snaps = tuple(
        ctx.engine._hydrate_snapshot(s)
        for tid, r in lineage
        if (s := store.get_snapshot(ctx.run_id, tid, r)) is not None
    )
    dec = Decision.coerce(snap.data)
    metric = progress_metric if progress_metric is not None else dec.progress_metric
    if metric is None and turn.circuit_breaker is not None and turn.circuit_breaker.progress_metric is not None:
        metric = turn.circuit_breaker.progress_metric(dec, list(input_snaps))
    if metric is not None and dec.progress_metric is None:
        dec = replace(dec, progress_metric=metric)

    can_audit = (turn.max_rounds is None or turn.round < turn.max_rounds) if allow_audit is None else bool(allow_audit)
    if allowed_targets and can_audit and not getattr(ctx.engine, "_is_testrun", False):
        sup = definitions_for(ctx.run_id).supervision
        if sup is not None and sup.escalation_supervisor is not None:
            audit_key = f"__rev_audit__:e{ctx.reopen_epoch}:{decision_key}:v{ticket.rev}"
            found_aud, cached_aud = store.get_effect(ctx.run_id, audit_key)
            if found_aud:
                dec = Decision.coerce(cached_aud)
            else:
                from ._supervision import _enrich_incident, maybe_run_escalation_audit

                trigger = choose_escalation_trigger(
                    ctx.engine, sup, run_id=ctx.run_id, ticket_id=ticket.ticket_id, epoch=ctx.reopen_epoch,
                    source_kind="review", decision=dec, tickets_by_id=tickets_by_id, allowed_ids=tuple(allowed_map),
                )
                if trigger is not None:
                    review_incident, enriched_keys = _enrich_incident(
                        ctx.engine, sup, ctx.run_id,
                        {
                            "kind": "review_escalation", "run_id": ctx.run_id, "ticket_id": ticket.ticket_id,
                            "role": role_obj.name, "instance_key": inst_key, "rev": int(ticket.rev),
                            "loop_key": turn.loop_key, "round": turn.round, "max_rounds": turn.max_rounds,
                            "error": {"type": "ReviewEscalation", "message": dec.reason or ""},
                        },
                    )
                    dec = maybe_run_escalation_audit(
                        ctx.engine, sup, run_id=ctx.run_id, ticket_id=ticket.ticket_id, rev=int(ticket.rev),
                        trigger=trigger, decision_key=decision_key,
                        reopen_epoch=ctx.reopen_epoch, enriched_incident=review_incident, enriched_keys=enriched_keys, proposed_dec=dec,
                        allowed_meta=allowed_targets, tickets_by_id=tickets_by_id,
                        cancel_check=lambda: store.get_run(ctx.run_id)["status"] == "cancelled",
                    )
                    store.put_effect(ctx.run_id, audit_key, dec.to_dict())

    target_ids: tuple[str, ...] = ()
    target_selectors: tuple[str, ...] = ()
    if dec.action == "rework":
        resolved = resolve_rework_targets(dec, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_map.keys())
        target_ids = tuple(tid for tid, _ in resolved)
        target_selectors = tuple(_format_target_candidate(r) for _, r in resolved)

    return ReviewVerdict(
        decision=dec, decision_key=decision_key, reviewer_ticket_id=ticket.ticket_id,
        loop_key=turn.loop_key, round_num=turn.round, allowed_targets=tuple(allowed_targets),
        target_ticket_ids=target_ids, target_selectors=target_selectors, input_snapshots=input_snaps,
    )


def supervise_fault(
    ctx: WorkflowContext,
    fault: TicketFaultError | None,
    *,
    supervisor: Any = None,
    loop_key: str | None = None,
) -> Decision:
    if fault is None:
        raise ContractError("supervise requires a non-None TicketFaultError")
    sup_policy = definitions_for(ctx.run_id).supervision
    sup_obj = supervisor if supervisor is not None else (sup_policy.supervisor if sup_policy is not None else None)
    if sup_obj is None:
        raise ContractError("no supervisor configured on @workflow(supervision=...) or supervise(..., supervisor=...)")

    store = ctx.engine.store
    epoch = ctx.reopen_epoch
    cache_key = f"__sup_dec__:e{epoch}:{fault.ticket_id}:v{fault.rev}:a{fault.attempt}"
    found_cached, cached_dec = store.get_effect(ctx.run_id, cache_key)
    if found_cached:
        return Decision.coerce(cached_dec)

    from ._supervision import (
        _build_fault_error_dict, _can_invoke_supervisor_obj, _enrich_incident,
        _is_budget_fault, invoke_supervisor, maybe_run_escalation_audit,
    )

    store.set_ticket_state(ctx.run_id, fault.ticket_id, "supervising", error=fault.error, expected_rev=fault.rev)
    store.record_trace(ctx.run_id, "supervision_started", ticket_id=fault.ticket_id, rev=fault.rev, payload=fault.error)
    tickets_by_id = {t["ticket_id"]: t for t in store.list_tickets(ctx.run_id)}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, [fault.ticket_id])
    allowed_meta = [{"ticket_id": tid, "role": r["role"], "instance_key": r["instance_key"]} for tid, r in allowed_map.items()]
    incident = {
        "kind": "branch_fault", "run_id": ctx.run_id, "ticket_id": fault.ticket_id, "role": fault.role,
        "instance_key": fault.instance_key, "rev": fault.rev, "attempt": fault.attempt,
        "error": fault.error, "last_head_sha": fault.last_head_sha, "dirty_paths": list(fault.dirty_paths),
    }
    enriched, enriched_keys = _enrich_incident(ctx.engine, sup_policy, ctx.run_id, incident)
    cancel_fn = lambda: store.get_run(ctx.run_id)["status"] == "cancelled"
    deadline = sup_policy.deadline if sup_policy is not None else None
    try:
        dec = invoke_supervisor(ctx.engine, sup_obj, enriched, allowed_targets=allowed_meta, enriched_keys=enriched_keys, deadline=deadline, cancel_check=cancel_fn)
    except Exception as sup_exc:
        if cancel_fn():
            ctx._suspended_in_pass = True
            raise _SuspendWorkflow() from sup_exc
        if _is_budget_fault(sup_exc):
            budget_err = _build_fault_error_dict(sup_exc)
            err_out = {
                **budget_err,
                "error_type": "BudgetError",
                "ticket_id": fault.ticket_id,
                "original_error": dict(fault.error),
                "supervisor_skipped": str(sup_exc),
            }
            store.set_ticket_state(ctx.run_id, fault.ticket_id, "failed", error=err_out)
            store.update_run_status(ctx.run_id, "failed", error=err_out)
            ctx._suspended_in_pass = True
            raise _SuspendWorkflow() from sup_exc
        err_out = {"type": type(sup_exc).__name__, "message": str(sup_exc), "ticket_id": fault.ticket_id}
        store.set_ticket_state(ctx.run_id, fault.ticket_id, "failed", error=err_out)
        raise

    if cancel_fn():
        ctx._suspended_in_pass = True
        raise _SuspendWorkflow()
    if sup_policy is not None and sup_policy.max_retries is not None and dec.action in ("retry", "rework", "ok"):
        counted = ("retry", "ok") if loop_key is not None else ("retry", "rework", "ok")
        if not (dec.action == "rework" and loop_key is not None):
            used = store.count_supervisor_retries(ctx.run_id, fault.ticket_id, actions=counted)
            if used >= sup_policy.max_retries:
                dec = Decision.escalate(
                    reason=f"supervisor max_retries ({sup_policy.max_retries}) exhausted for {fault.ticket_id}",
                    report={"ticket_id": fault.ticket_id, "role": fault.role, "retries_used": used, "last_error": fault.error},
                )

    dec_key = (
        f"sup:{fault.ticket_id}:v{fault.rev}:a{fault.attempt}"
        if epoch == 0
        else f"sup:{fault.ticket_id}:e{epoch}:v{fault.rev}:a{fault.attempt}"
    )
    if sup_policy is not None and _can_invoke_supervisor_obj(ctx.engine, sup_policy.escalation_supervisor) and allowed_meta:
        audit_trigger = choose_escalation_trigger(
            ctx.engine, sup_policy, run_id=ctx.run_id, ticket_id=fault.ticket_id, epoch=epoch, source_kind="branch_fault",
            decision=dec, tickets_by_id=tickets_by_id, allowed_ids=tuple(allowed_map),
        )
        if audit_trigger is not None:
            dec = maybe_run_escalation_audit(
                ctx.engine, sup_policy, run_id=ctx.run_id, ticket_id=fault.ticket_id, rev=fault.rev,
                trigger=audit_trigger, decision_key=dec_key, reopen_epoch=epoch, enriched_incident=enriched, enriched_keys=enriched_keys,
                proposed_dec=dec, allowed_meta=allowed_meta, tickets_by_id=tickets_by_id, cancel_check=cancel_fn,
            )

    store.put_effect(ctx.run_id, cache_key, dec.to_dict())
    return dec


def apply_decision(
    ctx: WorkflowContext,
    item: ReviewVerdict | Decision,
    *,
    fault: TicketFaultError | None = None,
    turn: ConvergeTurn | None = None,
) -> bool:
    store = ctx.engine.store
    if isinstance(item, ReviewVerdict):
        if item.fault is not None:
            raise item.fault
        if item.decision is None:
            raise ContractError("cannot apply ReviewVerdict without a Decision")
        if item._already_applied:
            if ctx._state_overlay:
                with store.run_transaction(ctx.run_id) as conn:
                    flush_state_overlay(conn, ctx)
            if item.ok:
                if turn is not None:
                    turn._had_ok = True
                return True
            if turn is not None:
                turn._had_non_ok = True
            return False

        tripped = False
        outcome: dict[str, Any] = {}
        with store.run_transaction(ctx.run_id) as conn:
            flush_state_overlay(conn, ctx)
            try:
                outcome = apply_unified_decision(
                    store, run_id=ctx.run_id, decision_key=item.decision_key, source_kind="review",
                    reviewer_ticket_id=item.reviewer_ticket_id, decision=item.decision,
                    allowed_target_ids=[m["ticket_id"] for m in item.allowed_targets],
                    loop_key=item.loop_key, round_num=item.round_num,
                    breaker=turn.circuit_breaker if turn is not None else None,
                    callables=definitions_for(ctx.run_id).callables, mark_converged=False,
                )
            except CircuitBreakerTrippedError:
                tripped = True

        if tripped:
            if turn is not None:
                turn._had_non_ok = True
            ctx._suspended_in_pass = True
            raise _SuspendWorkflow()
        if outcome.get("replacement_rev") is not None:
            ctx._suspended_in_pass = True
            ctx._needs_immediate_replay = True
            raise _SuspendWorkflow()
        if outcome.get("action") in ("ok", "waive"):
            if turn is not None:
                turn._had_ok = True
            return True
        if turn is not None:
            turn._had_non_ok = True
        ctx._suspended_in_pass = True
        if outcome.get("action") == "retry":
            ctx._needs_immediate_replay = True
        raise _SuspendWorkflow()

    if not isinstance(item, Decision):
        raise ContractError(f"apply expected ReviewVerdict or Decision, got {item!r}")
    if fault is None:
        raise ContractError("applying a Decision from supervise() requires fault=<TicketFaultError>")

    epoch = ctx.reopen_epoch
    dec_key = (
        f"sup:{fault.ticket_id}:v{fault.rev}:a{fault.attempt}"
        if epoch == 0
        else f"sup:{fault.ticket_id}:e{epoch}:v{fault.rev}:a{fault.attempt}"
    )
    tickets_by_id = {t["ticket_id"]: t for t in store.list_tickets(ctx.run_id)}
    allowed_map = collect_reachable_rework_targets(tickets_by_id, [fault.ticket_id])
    eff_loop_key = turn.loop_key if turn is not None else ctx.owner_loop_key
    eff_round = turn.round if turn is not None else fault.rev

    tripped = False
    outcome = {}
    with store.run_transaction(ctx.run_id) as conn:
        flush_state_overlay(conn, ctx)
        try:
            outcome = apply_unified_decision(
                store, run_id=ctx.run_id, decision_key=dec_key, source_kind="supervisor",
                reviewer_ticket_id=f"supervisor:{fault.ticket_id}", decision=item,
                allowed_target_ids=allowed_map.keys(), loop_key=eff_loop_key, round_num=eff_round,
                breaker=turn.circuit_breaker if turn is not None else None,
                faulted_ticket_id=fault.ticket_id, callables=definitions_for(ctx.run_id).callables,
                mark_converged=False,
            )
        except CircuitBreakerTrippedError:
            tripped = True

    if turn is not None:
        turn._had_non_ok = True
    ctx._suspended_in_pass = True
    if not tripped and outcome.get("action") in ("retry", "ok", "waive"):
        ctx._needs_immediate_replay = True
    raise _SuspendWorkflow()


def dispatch_fault(
    ctx: WorkflowContext,
    fault: TicketFaultError | None,
    *,
    supervisor: Any = None,
    turn: ConvergeTurn | None = None,
) -> NoReturn:
    eff_loop = turn.loop_key if turn is not None else ctx.owner_loop_key
    dec = supervise_fault(ctx, fault, supervisor=supervisor, loop_key=eff_loop)
    apply_decision(ctx, dec, fault=fault, turn=turn)
    raise _SuspendWorkflow()


def park_workflow(
    ctx: WorkflowContext,
    reason: str,
    *,
    report: Mapping[str, Any] | None = None,
    loop_key: str | None = None,
    round_num: int | None = None,
    decision: ReviewVerdict | Decision | None = None,
    fault: TicketFaultError | None = None,
) -> NoReturn:
    store = ctx.engine.store
    now = time.time()
    park_report = dict(report or {})
    park_report["reason"] = reason
    eff_loop_key = loop_key if loop_key is not None else ctx.owner_loop_key
    if eff_loop_key is not None:
        park_report.setdefault("loop_key", eff_loop_key)
    if round_num is not None:
        park_report.setdefault("round", int(round_num))

    with store.run_transaction(ctx.run_id) as conn:
        flush_state_overlay(conn, ctx)
        if fault is not None:
            park_report.setdefault("ticket_id", fault.ticket_id)
            park_report.setdefault("last_error", fault.error)
            conn.execute(
                sa.update(wf_tickets)
                .where(wf_tickets.c.run_id == ctx.run_id, wf_tickets.c.ticket_id == fault.ticket_id, wf_tickets.c.state != "cancelled")
                .values(state="parked", error_json={**fault.error, "park_reason": reason, "report": park_report}, updated_at=now)
            )
        if decision is not None:
            if isinstance(decision, ReviewVerdict):
                dec = decision.decision
                dec_key = decision.decision_key
                src_kind = "review"
                rev_tid = decision.reviewer_ticket_id
                allowed_ids = [str(m["ticket_id"]) for m in decision.allowed_targets]
                target_tids = list(decision.target_ticket_ids)
            else:
                dec = decision
                dec_key = f"park:{eff_loop_key or ctx.scope_path}:e{ctx.reopen_epoch}:r{round_num or 0}"
                src_kind = "workflow"
                rev_tid = f"supervisor:{fault.ticket_id}" if fault is not None else "workflow:park"
                tickets_by_id = {t["ticket_id"]: t for t in store.list_tickets(ctx.run_id)}
                seed = [fault.ticket_id] if fault is not None else list(tickets_by_id.keys())
                allowed_map = collect_reachable_rework_targets(tickets_by_id, seed)
                allowed_ids = list(allowed_map.keys())
                target_tids = []
                if dec.action == "rework":
                    try:
                        target_tids = [t for t, _ in resolve_rework_targets(dec, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_ids)]
                    except Exception:
                        target_tids = []
            if dec is not None:
                if target_tids:
                    park_report.setdefault("target_ticket_id", target_tids[0])
                    if len(target_tids) > 1:
                        park_report.setdefault("target_ticket_ids", target_tids)
                if dec.instructions:
                    park_report.setdefault("instructions", dec.instructions)
                if store.get_decision(ctx.run_id, dec_key) is None:
                    d_data = dict(dec.data) if isinstance(dec.data, Mapping) else dec.data
                    if len(target_tids) > 1:
                        d_data = {**(dict(d_data) if isinstance(d_data, Mapping) else {}), "target_ticket_ids": target_tids}
                    conn.execute(
                        sa.insert(wf_decisions).values(
                            run_id=ctx.run_id, decision_key=dec_key, source_kind=src_kind,
                            loop_key=eff_loop_key, round_num=round_num, reviewer_ticket_id=rev_tid,
                            action=dec.action, target_ticket_id=target_tids[0] if target_tids else None,
                            instructions=dec.instructions, wait_key=dec.wait_key, waive_fallback_json=dec.fallback_data,
                            report_json=park_report, reason=reason, progress_metric_json=dec.progress_metric,
                            data_json=d_data, allowed_targets_json=allowed_ids, applied=0, created_at=now,
                        )
                    )
        if eff_loop_key is not None:
            loop_row = store.get_or_create_loop(ctx.run_id, eff_loop_key)
            stag = park_report.get("stagnant_rounds")
            trc = park_report.get("target_rework_counts")
            conn.execute(
                sa.update(wf_converge_loops)
                .where(wf_converge_loops.c.run_id == ctx.run_id, wf_converge_loops.c.loop_key == eff_loop_key)
                .values(
                    state="tripped",
                    tripped_reason=reason,
                    blocker_report_json=park_report,
                    stagnant_rounds=int(stag) if isinstance(stag, int) and not isinstance(stag, bool) else int(loop_row.get("stagnant_rounds") or 0),
                    target_rework_counts_json=dict(trc) if isinstance(trc, Mapping) else dict(loop_row.get("target_rework_counts") or {}),
                )
            )
        store._trace(conn, ctx.run_id, "workflow_parked", ticket_id=(fault.ticket_id if fault else None), payload=park_report)
        store.update_run_status(ctx.run_id, "parked_action_required", parked_report=park_report)

    ctx._suspended_in_pass = True
    raise _SuspendWorkflow()


__all__ = [
    "ReviewVerdict", "apply_decision", "dispatch_fault", "park_workflow",
    "review_turn", "supervise_fault",
]
