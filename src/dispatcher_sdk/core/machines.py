"""Zero-I/O pure-function orthogonal state machines and monotonic fencing tokens."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

IntentState = Literal[
    "not_launched",
    "performing",
    "retry_authorized",
    "completed",
    "indeterminate",
    "recovery_required",
    "cancelled_prelaunch",
    "resolved_succeeded",
    "resolved_failed",
]

IntentEvent = Literal[
    "begin_perform",
    "abort_prelaunch",
    "commit_receipt",
    "cancel",
    "crash_or_recheck",
    "require_recovery",
    "resolve_succeeded",
    "resolve_failed",
]

ReapState = Literal["not_spawned", "live", "reaping", "reaped", "unknown_orphan"]

ReapEvent = Literal[
    "spawn_failed_prelaunch",
    "spawned",
    "begin_reap",
    "cancel_or_timeout",
    "reap_confirmed",
    "reap_failed_or_timeout",
    "crash_recheck",
]


@dataclass(frozen=True, slots=True)
class MonotonicFence:
    """Monotonically advancing fencing identity `(invocation_id, attempt, fence)` for CAS guards."""

    invocation_id: str
    attempt: int = 1
    fence: int = 1

    def __post_init__(self) -> None:
        if not isinstance(self.invocation_id, str) or not self.invocation_id.strip():
            raise ValueError("invocation_id must be a non-empty string")
        if type(self.attempt) is not int or self.attempt < 1:
            raise ValueError("attempt must be an integer >= 1")
        if type(self.fence) is not int or self.fence < 1:
            raise ValueError("fence must be an integer >= 1")

    def next_fence(self) -> MonotonicFence:
        return MonotonicFence(self.invocation_id, self.attempt, self.fence + 1)

    def next_attempt(self) -> MonotonicFence:
        return MonotonicFence(self.invocation_id, self.attempt + 1, self.fence + 1)

    def as_tuple(self) -> tuple[str, int, int]:
        return (self.invocation_id, self.attempt, self.fence)

    def is_newer_than(self, other: MonotonicFence) -> bool:
        if self.invocation_id != other.invocation_id:
            raise ValueError("cannot compare fences from different invocations")
        return (self.attempt, self.fence) > (other.attempt, other.fence)


class IntentMachine:
    """Pure-function state machine distinguishing prelaunch failure from indeterminate external effects."""

    TERMINAL_STATES = frozenset({"completed", "cancelled_prelaunch", "resolved_succeeded", "resolved_failed"})
    RECOVERY_STATES = frozenset({"indeterminate", "recovery_required"})

    @staticmethod
    def transition(
        state: IntentState,
        event: IntentEvent,
        *,
        has_receipt: bool = False,
        prelaunch_proven: bool = False,
    ) -> IntentState:
        if state == "not_launched":
            if event == "begin_perform":
                return "performing"
            if event in ("abort_prelaunch", "crash_or_recheck"):
                return "not_launched"
            if event == "cancel":
                return "cancelled_prelaunch"
            raise ValueError(f"invalid IntentMachine transition: ({state!r}, {event!r})")

        if state == "retry_authorized":
            if event == "begin_perform":
                return "performing"
            if event == "crash_or_recheck":
                return state
            raise ValueError(f"invalid IntentMachine transition: ({state!r}, {event!r})")

        if state == "performing":
            if event == "commit_receipt":
                return "completed"
            if event == "abort_prelaunch":
                if not prelaunch_proven:
                    return "indeterminate"
                return "not_launched"
            if event in ("crash_or_recheck", "cancel"):
                if has_receipt:
                    return "completed"
                return "indeterminate"
            raise ValueError(f"invalid IntentMachine transition: ({state!r}, {event!r})")

        if state == "indeterminate":
            if event == "commit_receipt" or (event == "crash_or_recheck" and has_receipt):
                return "completed"
            if event in ("require_recovery", "crash_or_recheck"):
                return "recovery_required"
            if event == "resolve_succeeded":
                return "resolved_succeeded"
            if event == "resolve_failed":
                return "resolved_failed"
            raise ValueError(f"invalid IntentMachine transition: ({state!r}, {event!r})")

        if state == "recovery_required":
            if event == "resolve_succeeded":
                return "resolved_succeeded"
            if event == "resolve_failed":
                return "resolved_failed"
            if event == "crash_or_recheck":
                return "recovery_required"
            raise ValueError(f"invalid IntentMachine transition: ({state!r}, {event!r})")

        if state in IntentMachine.TERMINAL_STATES:
            if event == "crash_or_recheck":
                return state
            raise ValueError(f"terminal IntentMachine state {state!r} rejects event {event!r}")

        raise ValueError(f"unknown IntentState {state!r}")

    @staticmethod
    def can_safely_retry(state: IntentState) -> bool:
        return state in ("not_launched", "retry_authorized")

    @staticmethod
    def requires_recovery(state: IntentState) -> bool:
        return state in IntentMachine.RECOVERY_STATES


class ReapMachine:
    """Pure-function process-tree cleanup & workspace release gate."""

    @staticmethod
    def transition(
        state: ReapState,
        event: ReapEvent,
        *,
        verified_receipt: bool = False,
    ) -> ReapState:
        if state == "not_spawned":
            if event == "spawn_failed_prelaunch":
                return "not_spawned"
            if event == "spawned":
                return "live"
            if event == "crash_recheck":
                return "not_spawned"
            raise ValueError(f"invalid ReapMachine transition: ({state!r}, {event!r})")

        if state == "live":
            if event in ("begin_reap", "cancel_or_timeout"):
                return "reaping"
            if event == "reap_confirmed":
                if not verified_receipt:
                    return "unknown_orphan"
                return "reaped"
            if event == "crash_recheck":
                return "reaped" if verified_receipt else "unknown_orphan"
            if event == "reap_failed_or_timeout":
                return "unknown_orphan"
            raise ValueError(f"invalid ReapMachine transition: ({state!r}, {event!r})")

        if state == "reaping":
            if event == "reap_confirmed":
                return "reaped" if verified_receipt else "unknown_orphan"
            if event in ("reap_failed_or_timeout", "crash_recheck"):
                return "reaped" if verified_receipt else "unknown_orphan"
            if event in ("begin_reap", "cancel_or_timeout"):
                return "reaping"
            raise ValueError(f"invalid ReapMachine transition: ({state!r}, {event!r})")

        if state == "reaped":
            if event == "crash_recheck":
                return "reaped"
            raise ValueError(f"terminal ReapMachine state {state!r} rejects event {event!r}")

        if state == "unknown_orphan":
            if event == "reap_confirmed" and verified_receipt:
                return "reaped"
            if event in ("begin_reap", "cancel_or_timeout"):
                return "reaping"
            if event == "crash_recheck":
                return "reaped" if verified_receipt else "unknown_orphan"
            raise ValueError(f"invalid ReapMachine transition: ({state!r}, {event!r})")

        raise ValueError(f"unknown ReapState {state!r}")

    @staticmethod
    def can_release_workspace(state: ReapState) -> bool:
        return state in ("not_spawned", "reaped")


@dataclass(frozen=True, slots=True)
class BreakerVerdict:
    """Pure reduction result for converge loop CircuitBreaker evaluation."""

    tripped: bool
    reason: str | None
    next_stagnant: int
    next_best: float | int | None


class TicketLineageMachine:
    """Pure-function reducer for reactive Ticket caching, rework invalidation, and CircuitBreaker checks."""

    @staticmethod
    def should_reuse_cache(
        *,
        state: str,
        settled_rev: int,
        current_rev: int,
        settled_digest: str | None,
        new_digest: str,
    ) -> bool:
        return (
            state == "settled"
            and settled_rev > 0
            and settled_rev == current_rev
            and settled_digest is not None
            and settled_digest == new_digest
        )

    @staticmethod
    def compute_rework_invalidation(
        tickets: Mapping[str, Mapping[str, Any]],
        target_ticket_id: str,
    ) -> dict[str, int]:
        """Compute minimum next revisions for target and transitive downstream/enclosing tickets."""
        if target_ticket_id not in tickets:
            raise KeyError(target_ticket_id)
        target = tickets[target_ticket_id]
        t_scope = str(target.get("scope_path") or "")
        updates: dict[str, int] = {
            target_ticket_id: max(int(target["current_rev"]), int(target["settled_rev"])) + 1
        }
        changed = True
        while changed:
            changed = False
            for tid, row in tickets.items():
                if tid in updates:
                    continue
                lineage: Iterable[Sequence[Any]] = row.get("input_lineage") or ()
                if any(str(dep[0]) in updates for dep in lineage):
                    updates[tid] = max(int(row["current_rev"]), int(row["settled_rev"])) + 1
                    changed = True
                    continue
                if row.get("kind") == "subworkflow" and row.get("state") in {
                    "settled",
                    "failed",
                    "parked",
                    "cancelled",
                }:
                    if t_scope == tid or t_scope.startswith(tid + "/"):
                        updates[tid] = max(int(row["current_rev"]), int(row["settled_rev"])) + 1
                        changed = True
                        continue
                row_scope = str(row.get("scope_path") or "")
                if row_scope and any(
                    tickets.get(u_tid, {}).get("kind") == "subworkflow"
                    and not (t_scope == u_tid or t_scope.startswith(u_tid + "/"))
                    and (row_scope == u_tid or row_scope.startswith(u_tid + "/"))
                    for u_tid in tuple(updates)
                ):
                    updates[tid] = max(int(row["current_rev"]), int(row["settled_rev"])) + 1
                    changed = True
        return updates

    @staticmethod
    def evaluate_circuit_breaker(
        *,
        loop_key: str,
        next_round: int,
        new_target_count: int,
        stagnant_rounds: int,
        best_metric: float | int | None,
        current_metric: float | int | None,
        metric_goal: str = "minimize",
        max_rounds: int | None = None,
        max_rounds_per_target: int | None = None,
        max_stagnant_rounds: int | None = None,
        target_label: str = "",
    ) -> BreakerVerdict:
        next_best = best_metric
        next_stagnant = stagnant_rounds
        if current_metric is not None:
            if best_metric is None:
                next_best = current_metric
                next_stagnant = 0
            else:
                improved = (
                    (current_metric < best_metric)
                    if metric_goal == "minimize"
                    else (current_metric > best_metric)
                )
                if improved:
                    next_best = current_metric
                    next_stagnant = 0
                else:
                    next_stagnant = stagnant_rounds + 1
        else:
            next_stagnant = stagnant_rounds + 1

        reason: str | None = None
        if max_rounds is not None and next_round > max_rounds:
            reason = f"max_rounds={max_rounds} exceeded in loop {loop_key!r}"
        elif max_rounds_per_target is not None and (1 + new_target_count) > max_rounds_per_target:
            reason = f"max_rounds_per_target={max_rounds_per_target} exceeded for {target_label!r}"
        elif max_stagnant_rounds is not None and next_stagnant >= max_stagnant_rounds:
            reason = (
                f"max_stagnant_rounds={max_stagnant_rounds} exceeded in loop {loop_key!r} "
                f"(best_metric={next_best!r}, current_metric={current_metric!r})"
            )

        return BreakerVerdict(
            tripped=reason is not None,
            reason=reason,
            next_stagnant=next_stagnant,
            next_best=next_best,
        )


__all__ = [
    "BreakerVerdict",
    "IntentEvent",
    "IntentMachine",
    "IntentState",
    "MonotonicFence",
    "ReapEvent",
    "ReapMachine",
    "ReapState",
    "TicketLineageMachine",
]
