"""Transactional ticket, wait and loop scope for an explicit Run reopen."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import sqlalchemy as sa

from ..core.db import wf_converge_loops, wf_decisions, wf_tickets, wf_waits
from ..core.machines import TicketLineageMachine
from .contracts import ContractError


def reset_reopen_scope(
    store: Any, conn: sa.Connection, run_id: str, reset_stage: str | None,
    max_rounds_delta: int | Mapping[str, int], release_waits: bool | Sequence[str] | None, now: float,
) -> None:
    if isinstance(max_rounds_delta, Mapping):
        if any(not isinstance(k, str) or not k for k in max_rounds_delta):
            raise ContractError("max_rounds_delta keys must be loop names")
        deltas = tuple(max_rounds_delta.values())
    else:
        deltas = (max_rounds_delta,)
    if any(type(d) is not int or d < 0 for d in deltas):
        raise ContractError("max_rounds_delta must contain non-negative integers")

    rows = {t["ticket_id"]: t for t in store.list_tickets(run_id)}
    invalidated: dict[str, int] = {}
    if reset_stage is not None:
        for tid, row in rows.items():
            if tid == reset_stage or row["role"] == reset_stage:
                for dep, rev in TicketLineageMachine.compute_rework_invalidation(rows, tid).items():
                    invalidated[dep] = max(invalidated.get(dep, 0), rev)

    related = set(rows) if reset_stage is None else set(invalidated)
    open_keys = {w["wait_key"] for w in store.list_open_waits(run_id)}
    if release_waits is True:
        released = open_keys
    elif release_waits is False:
        released = set()
    elif release_waits is None:
        released = open_keys.intersection(
            (rows[tid].get("error") or {}).get("wait_key") for tid in related if rows[tid]["state"] == "waiting"
        )
    elif isinstance(release_waits, Sequence) and not isinstance(release_waits, (str, bytes)) and all(
        isinstance(key, str) and key for key in release_waits
    ):
        released = open_keys.intersection(release_waits)
    else:
        raise ContractError("release_waits must be a boolean, sequence of wait keys, or None")
    if released:
        conn.execute(sa.update(wf_waits).where(
            wf_waits.c.run_id == run_id, wf_waits.c.state == "open", wf_waits.c.wait_key.in_(released),
        ).values(state="released", released_at=now))

    for tid, row in rows.items():
        state = row["state"]
        wait_key = (row.get("error") or {}).get("wait_key") if state == "waiting" else None
        if wait_key in open_keys and wait_key not in released:
            continue
        if tid in invalidated:
            next_rev = invalidated[tid]
            next_state = "pending" if tid == reset_stage or row["role"] == reset_stage else "invalidated"
        elif tid in related or wait_key in released:
            if state not in ("failed", "parked", "running", "supervising", "waiting", "cancelled"):
                continue
            current, settled = int(row["current_rev"]), int(row["settled_rev"])
            bump = state in ("failed", "parked", "cancelled") or (state == "waiting" and row["kind"] == "decision")
            next_rev = max(current, settled) + 1 if bump else max(current, settled + 1)
            next_state = "pending"
        else:
            continue
        conn.execute(sa.update(wf_tickets).where(wf_tickets.c.run_id == run_id, wf_tickets.c.ticket_id == tid)
                     .values(current_rev=next_rev, state=next_state, error_json=None, updated_at=now))

    loops = wf_converge_loops
    scope = loops.c.state.in_(("active", "tripped"))
    if reset_stage is not None:
        inv_sub_prefixes = tuple(f"{tid}/" for tid in invalidated if rows[tid].get("kind") == "subworkflow")
        loop_keys = {rows[tid]["owner_loop_key"] for tid in invalidated if rows[tid]["owner_loop_key"]}
        if inv_sub_prefixes:
            existing_lks: list[Any] = list(
                conn.execute(sa.select(loops.c.loop_key).where(loops.c.run_id == run_id)).scalars().all()
            )
            for lk_row in existing_lks:
                if str(lk_row).startswith(inv_sub_prefixes):
                    loop_keys.add(str(lk_row))
        scope = loops.c.loop_key.in_(loop_keys)
    for loop in conn.execute(sa.select(loops).where(loops.c.run_id == run_id, scope)).mappings().all():
        key = loop["loop_key"]
        current = int(loop["current_round"])
        if loop["state"] == "converged":
            current = max(current, int(loop["converged_round"] or current)) + 1
        limit = loop["max_rounds"]
        delta = max_rounds_delta.get(key, 0) if isinstance(max_rounds_delta, Mapping) else max_rounds_delta
        if limit is not None and delta:
            limit = max(limit, current + delta)
        conn.execute(sa.update(loops).where(loops.c.run_id == run_id, loops.c.loop_key == key).values(
            current_round=current, state="active", max_rounds=limit, converged_round=None, input_digest=None,
            stagnant_rounds=0, best_metric_json=None, target_rework_counts_json={}, tripped_reason=None, blocker_report_json=None,
        ))
    pending = sa.delete(wf_decisions).where(wf_decisions.c.run_id == run_id, wf_decisions.c.applied == 0)
    if reset_stage is not None:
        pending = pending.where(wf_decisions.c.reviewer_ticket_id.in_(related) | wf_decisions.c.target_ticket_id.in_(related)
                                | wf_decisions.c.loop_key.in_({rows[tid]["owner_loop_key"] for tid in related}))
    conn.execute(pending)
