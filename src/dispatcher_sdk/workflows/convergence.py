"""Converge loop state updates, cross-subworkflow target resolution, and unified Decision handling."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import wf_converge_loops, wf_decisions, wf_tickets
from ..core.errors import canonical_json
from ..core.machines import TicketLineageMachine
from .contracts import (
    CircuitBreakerPolicy,
    CircuitBreakerTrippedError,
    ContractError,
    Decision,
    InvalidReworkTargetError,
    validate_schema,
)
from .store import WorkflowStore, _json_dumps
from ._store_ops import _check_handle_limit


def collect_reachable_rework_targets(
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    seed_ticket_ids: Iterable[str],
) -> dict[str, Mapping[str, Any]]:
    """Collect all reworkable tickets upstream of ``seed_ticket_ids``, spanning settled subworkflows."""
    visited: set[str] = set()
    queue: list[str] = [str(tid) for tid in seed_ticket_ids]
    targets: dict[str, Mapping[str, Any]] = {}

    while queue:
        tid = queue.pop(0)
        if tid in visited:
            continue
        visited.add(tid)
        row = tickets_by_id.get(tid)
        if row is None:
            continue
        if bool(row.get("reworkable")):
            targets[tid] = row

        for dep in row.get("input_lineage") or ():
            dep_id = str(dep[0])
            if dep_id not in visited:
                queue.append(dep_id)

        if row.get("kind") == "subworkflow":
            prefix = f"{tid}/"
            for child_id, child_row in tickets_by_id.items():
                scope = str(child_row.get("scope_path") or "")
                if (scope == tid or scope.startswith(prefix)) and child_id not in visited:
                    queue.append(child_id)

    return targets


def _format_target_candidate(row: Mapping[str, Any]) -> str:
    role = str(row.get("role") or "")
    key = row.get("instance_key")
    return f"{role}[{key}]" if key is not None else role


def resolve_rework_target(
    target: Any,
    *,
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    allowed_target_ids: Iterable[str],
) -> tuple[str, Mapping[str, Any]]:
    """Resolve a Decision rework target (Ticket, BoundRole, Role, ticket_id, or role selector)."""
    allowed = list(dict.fromkeys(str(tid) for tid in allowed_target_ids))
    allowed_set = set(allowed)

    explicit_tid = getattr(target, "ticket_id", None)
    if isinstance(explicit_tid, str) and explicit_tid:
        row = tickets_by_id.get(explicit_tid)
        if row is None:
            raise InvalidReworkTargetError(f"unknown rework target ticket {explicit_tid!r}")
        if explicit_tid not in allowed_set:
            raise InvalidReworkTargetError(
                f"ticket {explicit_tid!r} is not reachable in this converge scope; allowed={allowed!r}"
            )
        if not bool(row.get("reworkable")):
            raise InvalidReworkTargetError(f"ticket {explicit_tid!r} is marked non-reworkable")
        return explicit_tid, row

    role_attr = getattr(target, "role", None)
    if role_attr is not None and hasattr(role_attr, "name"):
        role_name = str(role_attr.name)
        inst_key = getattr(target, "instance_key", None)
    elif hasattr(target, "name") and (hasattr(target, "declared_artifacts") or hasattr(target, "reworkable")):
        role_name = str(target.name)
        inst_key = None
    elif isinstance(target, str):
        s = target.strip()
        if s in tickets_by_id:
            if s not in allowed_set:
                raise InvalidReworkTargetError(f"ticket {s!r} is not reachable in allowed rework targets {allowed!r}")
            row = tickets_by_id[s]
            if not bool(row.get("reworkable")):
                raise InvalidReworkTargetError(f"ticket {s!r} is marked non-reworkable")
            return s, row
        if "[" in s and s.endswith("]"):
            role_name, rest = s.split("[", 1)
            role_name = role_name.strip()
            inst_key = rest[:-1]
        else:
            role_name = s
            inst_key = None
    else:
        raise InvalidReworkTargetError(f"cannot interpret rework target {target!r}")

    matches: list[tuple[str, Mapping[str, Any]]] = []
    for tid in allowed:
        row = tickets_by_id.get(tid)
        if row is None or not bool(row.get("reworkable")):
            continue
        if str(row.get("role")) != role_name:
            continue
        if inst_key is not None and str(row.get("instance_key")) != str(inst_key):
            continue
        matches.append((tid, row))

    if not matches:
        raise InvalidReworkTargetError(
            f"rework target {target!r} matched no reworkable ticket in allowed targets {allowed!r}"
        )
    if len(matches) > 1:
        labels = [f"{tid}({_format_target_candidate(r)})" for tid, r in matches]
        raise InvalidReworkTargetError(
            f"rework target {target!r} is ambiguous across {labels!r}; pass a Ticket or Role[key]"
        )
    return matches[0]


def _apply_loop_breaker(
    conn: sa.Connection,
    store: WorkflowStore,
    *,
    run_id: str,
    loop_key: str,
    next_round: int,
    target_tid: str,
    target_row: Mapping[str, Any],
    reviewer_ticket_id: str,
    decision: Decision,
    breaker: CircuitBreakerPolicy | None,
) -> tuple[CircuitBreakerTrippedError | None, str | None, dict[str, Any] | None]:
    max_rounds = None if breaker is None else breaker.max_rounds
    loop_row = store.get_or_create_loop(run_id, loop_key, max_rounds=max_rounds)
    counts: dict[str, int] = dict(loop_row.get("target_rework_counts") or {})
    new_count = int(counts.get(target_tid, 0)) + 1
    counts[target_tid] = new_count
    verdict = TicketLineageMachine.evaluate_circuit_breaker(
        loop_key=loop_key,
        next_round=next_round,
        new_target_count=new_count,
        stagnant_rounds=int(loop_row.get("stagnant_rounds") or 0),
        best_metric=loop_row.get("best_metric"),
        current_metric=decision.progress_metric,
        metric_goal="minimize" if breaker is None else breaker.metric_goal,
        max_rounds=max_rounds,
        max_rounds_per_target=None if breaker is None else breaker.max_rounds_per_target,
        max_stagnant_rounds=None if breaker is None else breaker.max_stagnant_rounds,
        target_label=_format_target_candidate(target_row),
    )
    if verdict.tripped:
        report = {
            "loop_key": loop_key,
            "round": int(loop_row["current_round"]),
            "next_round": next_round,
            "target_ticket_id": target_tid,
            "target_rework_counts": counts,
            "stagnant_rounds": verdict.next_stagnant,
            "best_metric": verdict.next_best,
            "reason": verdict.reason,
        }
        conn.execute(
            sa.update(wf_converge_loops)
            .where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key)
            .values(
                state="tripped",
                stagnant_rounds=verdict.next_stagnant,
                best_metric_json=(None if verdict.next_best is None else _json_dumps(verdict.next_best)),
                target_rework_counts_json=_json_dumps(counts),
                tripped_reason=verdict.reason,
                blocker_report_json=_json_dumps(report),
            )
        )
        store._trace(conn, run_id, "circuit_breaker_tripped", ticket_id=reviewer_ticket_id, payload=report)
        return CircuitBreakerTrippedError(verdict.reason or "circuit breaker tripped", report=report), verdict.reason, report
    conn.execute(
        sa.update(wf_converge_loops)
        .where(wf_converge_loops.c.run_id == run_id, wf_converge_loops.c.loop_key == loop_key)
        .values(
            state="active",
            current_round=next_round,
            converged_round=None,
            input_digest=None,
            stagnant_rounds=verdict.next_stagnant,
            best_metric_json=(None if verdict.next_best is None else _json_dumps(verdict.next_best)),
            target_rework_counts_json=_json_dumps(counts),
        )
    )
    return None, None, None


def _invalidate_rework_lineage(
    conn: sa.Connection,
    store: WorkflowStore,
    *,
    run_id: str,
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    target_tid: str,
    feedback_obj: dict[str, Any] | None,
    loop_key: str | None,
    now: float,
) -> tuple[dict[str, int], list[str]]:
    invalidation = TicketLineageMachine.compute_rework_invalidation(tickets_by_id, target_tid)
    reopened_loops: list[str] = []
    for tid, next_rev in invalidation.items():
        row = tickets_by_id[tid]
        fb_val = _json_dumps(feedback_obj) if tid == target_tid and feedback_obj is not None else None
        next_state = "pending" if tid == target_tid else "invalidated"
        conn.execute(
            sa.update(wf_tickets)
            .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == tid)
            .values(
                current_rev=next_rev,
                state=next_state,
                rework_feedback_json=fb_val,
                error_json=None,
                updated_at=now,
            )
        )
        owner_lk = row.get("owner_loop_key")
        if owner_lk and owner_lk != loop_key and owner_lk not in reopened_loops:
            reopened_round = store.reopen_loop(run_id, str(owner_lk))
            reopened_loops.append(str(owner_lk))
            store._trace(
                conn,
                run_id,
                "loop_reopened",
                ticket_id=tid,
                payload={"loop_key": owner_lk, "new_round": reopened_round, "trigger_ticket": target_tid},
            )
    return invalidation, reopened_loops


def apply_unified_decision(
    store: WorkflowStore,
    *,
    run_id: str,
    decision_key: str,
    source_kind: str,
    reviewer_ticket_id: str,
    decision: Decision,
    allowed_target_ids: Iterable[str],
    loop_key: str | None = None,
    round_num: int | None = None,
    breaker: CircuitBreakerPolicy | None = None,
    faulted_ticket_id: str | None = None,
    supervisor_artifacts: dict[str, dict[str, Any]] | None = None,
    callables: Mapping[str, Any] | None = None,
    mark_converged: bool = True,
) -> dict[str, Any]:
    """Atomically apply a reviewer or supervisor Decision with CircuitBreaker and rework invalidation."""
    allowed_list = list(dict.fromkeys(str(tid) for tid in allowed_target_ids))
    now = time.time()
    tripped_error: CircuitBreakerTrippedError | None = None
    outcome: dict[str, Any] = {}
    with store.run_transaction(run_id) as conn:
        existing_dec = store.get_decision(run_id, decision_key)
        if existing_dec is not None:
            if not existing_dec["applied"] and existing_dec["action"] in ("rework", "retry") and existing_dec.get("report"):
                raise CircuitBreakerTrippedError(
                    existing_dec.get("reason") or "circuit breaker tripped",
                    report=existing_dec["report"],
                )
            return {"status": "replayed", "decision": existing_dec, "action": existing_dec["action"]}

        tickets = store.list_tickets(run_id)
        tickets_by_id = {row["ticket_id"]: row for row in tickets}

        action = decision.action
        target_tid: str | None = None
        applied = 1
        decision_reason = decision.reason
        decision_report = decision.report

        if action == "ok" and not (source_kind == "supervisor" and faulted_ticket_id is not None):
            if loop_key is not None and mark_converged:
                store.mark_loop_converged(run_id, loop_key, round_num or 1)
            outcome = {"action": "ok", "status": "converged"}

        elif action == "wait":
            assert decision.wait_key is not None
            wait_tid = faulted_ticket_id or reviewer_ticket_id
            store.open_wait(
                run_id,
                decision.wait_key,
                payload={"reason": decision.reason, "reviewer_ticket_id": reviewer_ticket_id},
            )
            if wait_tid in tickets_by_id:
                conn.execute(
                    sa.update(wf_tickets)
                    .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == wait_tid)
                    .values(
                        state="waiting",
                        error_json=_json_dumps({"wait_key": decision.wait_key, "reason": decision.reason}),
                        updated_at=now,
                    )
                )
            store._trace(
                conn,
                run_id,
                "wait_opened",
                ticket_id=wait_tid,
                payload={"wait_key": decision.wait_key, "reason": decision.reason},
            )
            outcome = {"action": "wait", "status": "waiting", "wait_key": decision.wait_key}

        elif action == "rework":
            target_tid, target_row = resolve_rework_target(
                decision.target,
                tickets_by_id=tickets_by_id,
                allowed_target_ids=allowed_list,
            )

            next_round = int(round_num or 1) + 1
            if loop_key is not None:
                tripped_error, trip_reason, trip_report = _apply_loop_breaker(
                    conn,
                    store,
                    run_id=run_id,
                    loop_key=loop_key,
                    next_round=next_round,
                    target_tid=target_tid,
                    target_row=target_row,
                    reviewer_ticket_id=reviewer_ticket_id,
                    decision=decision,
                    breaker=breaker,
                )
                if tripped_error is not None:
                    applied = 0
                    decision_reason = trip_reason
                    decision_report = trip_report

            if tripped_error is None:
                feedback_obj = {
                    "round": next_round if loop_key is not None else int(target_row["current_rev"]),
                    "prior_rev": int(target_row["settled_rev"] or target_row["current_rev"]),
                    "instructions": decision.instructions or "",
                    "reason": decision.reason,
                    "reviewer_ticket_id": reviewer_ticket_id,
                    "supervisor_artifacts": supervisor_artifacts or {},
                }
                invalidation, reopened_loops = _invalidate_rework_lineage(
                    conn,
                    store,
                    run_id=run_id,
                    tickets_by_id=tickets_by_id,
                    target_tid=target_tid,
                    feedback_obj=feedback_obj,
                    loop_key=loop_key,
                    now=now,
                )
                store._trace(
                    conn,
                    run_id,
                    "rework_triggered",
                    ticket_id=target_tid,
                    rev=invalidation[target_tid],
                    payload={
                        "loop_key": loop_key,
                        "reviewer_ticket_id": reviewer_ticket_id,
                        "instructions": decision.instructions,
                        "affected_tickets": sorted(invalidation.keys()),
                        "reopened_loops": reopened_loops,
                    },
                )
                outcome = {
                    "action": "rework",
                    "status": "rework",
                    "target_ticket_id": target_tid,
                    "affected_tickets": sorted(invalidation.keys()),
                    "next_round": next_round,
                }

        elif action in ("retry", "ok"):
            retry_tid = faulted_ticket_id
            if retry_tid is None and decision.target is not None:
                retry_tid, _ = resolve_rework_target(
                    decision.target, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_list
                )
            elif retry_tid is None:
                if len(allowed_list) == 1:
                    retry_tid = allowed_list[0]
                elif len(allowed_list) > 1:
                    raise InvalidReworkTargetError(
                        f"retry decision target is ambiguous across {allowed_list!r}; pass Decision.retry(..., target=...)"
                    )
            if retry_tid is None or retry_tid not in tickets_by_id:
                raise ContractError("retry decision requires a faulted or explicit target ticket")
            target_tid = retry_tid
            row = tickets_by_id[retry_tid]
            if source_kind != "supervisor" and loop_key is not None:
                next_round = int(round_num or 1) + 1
                tripped_error, trip_reason, trip_report = _apply_loop_breaker(
                    conn,
                    store,
                    run_id=run_id,
                    loop_key=loop_key,
                    next_round=next_round,
                    target_tid=retry_tid,
                    target_row=row,
                    reviewer_ticket_id=reviewer_ticket_id,
                    decision=decision,
                    breaker=breaker,
                )
                if tripped_error is not None:
                    applied = 0
                    decision_reason = trip_reason
                    decision_report = trip_report
                else:
                    fb_obj = {
                        "round": next_round,
                        "prior_rev": int(row["settled_rev"] or row["current_rev"]),
                        "instructions": decision.instructions or "",
                        "reason": decision.reason,
                        "reviewer_ticket_id": reviewer_ticket_id,
                        "supervisor_artifacts": supervisor_artifacts or {},
                    }
                    invalidation, reopened_loops = _invalidate_rework_lineage(
                        conn,
                        store,
                        run_id=run_id,
                        tickets_by_id=tickets_by_id,
                        target_tid=retry_tid,
                        feedback_obj=fb_obj,
                        loop_key=loop_key,
                        now=now,
                    )
                    store._trace(
                        conn,
                        run_id,
                        "review_retry",
                        ticket_id=retry_tid,
                        rev=invalidation[retry_tid],
                        payload={
                            "loop_key": loop_key,
                            "instructions": decision.instructions,
                            "reason": decision.reason,
                            "affected_tickets": sorted(invalidation.keys()),
                            "reopened_loops": reopened_loops,
                        },
                    )
                    outcome = {
                        "action": "retry",
                        "status": "retry",
                        "target_ticket_id": retry_tid,
                        "next_rev": invalidation[retry_tid],
                        "next_round": next_round,
                    }
            else:
                fb_obj = {
                    "round": max(int(row["current_rev"]), int(row["settled_rev"])) + 1,
                    "prior_rev": int(row["settled_rev"] or row["current_rev"]),
                    "instructions": decision.instructions or "",
                    "reason": decision.reason,
                    "reviewer_ticket_id": reviewer_ticket_id,
                    "supervisor_artifacts": supervisor_artifacts or {},
                }
                invalidation, _ = _invalidate_rework_lineage(
                    conn,
                    store,
                    run_id=run_id,
                    tickets_by_id=tickets_by_id,
                    target_tid=retry_tid,
                    feedback_obj=fb_obj,
                    loop_key=None if source_kind == "supervisor" else loop_key,
                    now=now,
                )
                next_rev = invalidation[retry_tid]
                store._trace(
                    conn,
                    run_id,
                    "supervisor_retry",
                    ticket_id=retry_tid,
                    rev=next_rev,
                    payload={"instructions": decision.instructions, "reason": decision.reason, "affected_tickets": sorted(invalidation.keys())},
                )
                outcome = {"action": "retry", "status": "retry", "target_ticket_id": retry_tid, "next_rev": next_rev}

        elif action == "waive":
            if decision.target is not None:
                waive_tid, _ = resolve_rework_target(
                    decision.target, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_list
                )
            elif faulted_ticket_id is not None:
                waive_tid = faulted_ticket_id
            elif len(allowed_list) == 1:
                waive_tid = allowed_list[0]
            elif len(allowed_list) > 1:
                raise InvalidReworkTargetError(
                    f"waive decision target is ambiguous across {allowed_list!r}; pass Decision.waive(..., target=...)"
                )
            else:
                waive_tid = reviewer_ticket_id
            target_tid = waive_tid
            waive_row = tickets_by_id.get(waive_tid)
            if waive_row is not None:
                fallback = decision.fallback_data if decision.fallback_data is not None else {}
                target_callable = callables.get(str(waive_row["role"])) if callables is not None else None
                out_schema = (
                    target_callable.output_schema
                    if (target_callable is not None and waive_row.get("kind") != "decision")
                    else None
                )
                fallback = validate_schema(fallback, out_schema, path=f"{waive_row['role']}.output")
                waive_rev = int(waive_row["current_rev"])
                if store.get_snapshot(run_id, waive_tid, waive_rev) is not None:
                    invalidation, _ = _invalidate_rework_lineage(
                        conn, store, run_id=run_id, tickets_by_id=tickets_by_id,
                        target_tid=waive_tid, feedback_obj=None, loop_key=loop_key, now=now,
                    )
                    waive_rev = invalidation[waive_tid]
                    reviewer = tickets_by_id.get(reviewer_ticket_id)
                    if source_kind == "review" and reviewer is not None:
                        expected_lineage = [
                            [tid, invalidation.get(tid, rev)] for tid, rev in reviewer["input_lineage"]
                        ]
                        store.put_effect(run_id, f"__waiver_lineage__:{decision_key}", expected_lineage)
                    outcome["replacement_rev"] = waive_rev
                store.settle_ticket(
                    run_id=run_id,
                    ticket_id=waive_tid,
                    rev=waive_rev,
                    role=str(waive_row["role"]),
                    instance_key=waive_row["instance_key"],
                    input_digest=str(waive_row["input_digest"]),
                    input_lineage=waive_row["input_lineage"],
                    data=fallback,
                    artifacts={},
                    git_commit=None,
                    session_id=waive_row.get("last_session_id"),
                    invocation_id=waive_row.get("last_invocation_id"),
                    waived=True,
                )
                store._trace(
                    conn,
                    run_id,
                    "ticket_waived",
                    ticket_id=waive_tid,
                    rev=waive_rev,
                    payload={"reason": decision.reason, "reviewer_ticket_id": reviewer_ticket_id},
                )
            if loop_key is not None and mark_converged and source_kind != "supervisor":
                store.mark_loop_converged(run_id, loop_key, round_num or 1)
            outcome.update(action="waive", status="waived", target_ticket_id=waive_tid)

        elif action in ("escalate", "abort"):
            subject_tid = faulted_ticket_id or reviewer_ticket_id
            if action == "escalate":
                report = decision.report or {"reason": decision.reason, "ticket_id": subject_tid}
                if subject_tid in tickets_by_id:
                    conn.execute(
                        sa.update(wf_tickets)
                        .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == subject_tid)
                        .values(state="parked", updated_at=now)
                    )
                store.update_run_status(run_id, "parked_action_required", parked_report=report)
            else:
                err_obj = {
                    "type": "WorkflowExecutionError",
                    "message": decision.reason or "workflow aborted",
                    "ticket_id": subject_tid,
                    "report": decision.report,
                }
                if subject_tid in tickets_by_id:
                    conn.execute(
                        sa.update(wf_tickets)
                        .where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == subject_tid)
                        .values(state="failed", error_json=_json_dumps(err_obj), updated_at=now)
                    )
                store.update_run_status(run_id, "failed", error=err_obj)
            outcome = {"action": action, "status": action, "reason": decision.reason, "report": decision.report}

        waive_fallback_json = None if decision.fallback_data is None else canonical_json(decision.fallback_data)
        if waive_fallback_json is not None:
            _check_handle_limit(waive_fallback_json, f"decision waive_fallback ({decision_key})")
        report_json = None if decision_report is None else canonical_json(decision_report)
        if report_json is not None:
            _check_handle_limit(report_json, f"decision report ({decision_key})")
        data_json = None if decision.data is None else canonical_json(decision.data)
        if data_json is not None:
            _check_handle_limit(data_json, f"decision data ({decision_key})")
        conn.execute(
            sa.insert(wf_decisions).values(
                run_id=run_id,
                decision_key=decision_key,
                source_kind=source_kind,
                loop_key=loop_key,
                round_num=round_num,
                reviewer_ticket_id=reviewer_ticket_id,
                action=action,
                target_ticket_id=target_tid,
                instructions=decision.instructions,
                wait_key=decision.wait_key,
                waive_fallback_json=waive_fallback_json,
                report_json=report_json,
                reason=decision_reason,
                progress_metric_json=(
                    None if decision.progress_metric is None else json.dumps(decision.progress_metric)
                ),
                data_json=data_json,
                allowed_targets_json=_json_dumps(allowed_list),
                applied=applied,
                created_at=now,
            )
        )
        if tripped_error is not None:
            store.update_run_status(run_id, "parked_action_required", parked_report=decision_report)
        store._trace(
            conn,
            run_id,
            "decision_recorded",
            ticket_id=reviewer_ticket_id,
            payload={
                "decision_key": decision_key,
                "source_kind": source_kind,
                "action": action,
                "target_ticket_id": target_tid,
                "applied": bool(applied),
            },
        )

    if tripped_error is not None:
        raise tripped_error
    return outcome

__all__ = [
    "apply_unified_decision",
    "collect_reachable_rework_targets",
    "resolve_rework_target",
]
