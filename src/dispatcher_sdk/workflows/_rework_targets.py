"""Target resolution and lineage invalidation helpers for workflow convergence."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

import sqlalchemy as sa

from ..core.db import wf_tickets
from ..core.machines import TicketLineageMachine
from .contracts import Decision, InvalidReworkTargetError
from .store import WorkflowStore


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
        if bool(row.get("reworkable")) and row.get("state") != "invalidated":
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
        if row.get("state") == "invalidated":
            raise InvalidReworkTargetError(f"ticket {explicit_tid!r} is invalidated in the current round")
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
            if row.get("state") == "invalidated":
                raise InvalidReworkTargetError(f"ticket {s!r} is invalidated in the current round")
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
        if row is None or not bool(row.get("reworkable")) or row.get("state") == "invalidated":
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


def resolve_rework_targets(
    decision: Decision,
    *,
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    allowed_target_ids: Iterable[str],
) -> list[tuple[str, Mapping[str, Any]]]:
    """Resolve one or more rework targets from ``decision.targets`` / ``decision.target``."""
    raw_targets = list(decision.targets) if decision.targets else ([decision.target] if decision.target is not None else [])
    if not raw_targets:
        raise InvalidReworkTargetError("rework decision requires a non-empty target")
    resolved: list[tuple[str, Mapping[str, Any]]] = []
    seen: set[str] = set()
    for item in raw_targets:
        tid, row = resolve_rework_target(
            item, tickets_by_id=tickets_by_id, allowed_target_ids=allowed_target_ids
        )
        if tid not in seen:
            seen.add(tid)
            resolved.append((tid, row))
    return resolved


def _invalidate_multi_rework_lineage(
    conn: sa.Connection,
    store: WorkflowStore,
    *,
    run_id: str,
    tickets_by_id: Mapping[str, Mapping[str, Any]],
    feedback_by_target: Mapping[str, dict[str, Any] | None],
    loop_key: str | None,
    now: float,
) -> tuple[dict[str, int], list[str]]:
    per_target = {
        tid: TicketLineageMachine.compute_rework_invalidation(tickets_by_id, tid)
        for tid in feedback_by_target
    }
    invalidation: dict[str, int] = {}
    for inv_map in per_target.values():
        for tid, next_rev in inv_map.items():
            invalidation[tid] = max(invalidation.get(tid, 0), next_rev)
    root_targets = {
        tid
        for tid in feedback_by_target
        if not any(tid in inv_map for other_tid, inv_map in per_target.items() if other_tid != tid)
    }
    reopened_loops: list[str] = []
    for tid, next_rev in invalidation.items():
        row = tickets_by_id[tid]
        fb_val = feedback_by_target.get(tid)
        next_state = "pending" if tid in root_targets else "invalidated"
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
                payload={"loop_key": owner_lk, "new_round": reopened_round, "trigger_ticket": next(iter(feedback_by_target))},
            )
    return invalidation, reopened_loops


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
    return _invalidate_multi_rework_lineage(
        conn,
        store,
        run_id=run_id,
        tickets_by_id=tickets_by_id,
        feedback_by_target={target_tid: feedback_obj},
        loop_key=loop_key,
        now=now,
    )
