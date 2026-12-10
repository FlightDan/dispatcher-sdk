"""Unified Decision receipts, target normalization, CircuitBreakerPolicy, and SupervisionPolicy."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import math
from typing import Any, Literal

from ._schema import ContractError

VALID_DECISION_ACTIONS = frozenset({"ok", "rework", "retry", "wait", "waive", "escalate", "abort"})


class InvalidReworkTargetError(ContractError):
    """Raised when a decision requests rework on an unreachable, non-reworkable, or unknown target."""


def _stringify_decision_target(target_obj: Any) -> str:
    tid = getattr(target_obj, "ticket_id", None)
    if isinstance(tid, str) and tid:
        return tid
    if getattr(target_obj, "instance_key", None) is not None and hasattr(target_obj, "name"):
        return f"{target_obj.name}[{target_obj.instance_key}]"
    if hasattr(target_obj, "name"):
        return str(target_obj.name)
    return str(target_obj)


def _normalize_decision_targets(target: Any, targets: Sequence[Any] | None = None) -> list[Any]:
    raw_items: list[Any] = []
    for item in (target if isinstance(target, (list, tuple)) else [target]):
        if item is not None:
            raw_items.append(item)
    if targets is not None:
        raw_items.extend(t for t in targets if t is not None)
    out: list[Any] = []
    seen_keys: set[str] = set()
    for item in raw_items:
        if isinstance(item, str):
            item = item.strip()
            if not item:
                continue
        key = _stringify_decision_target(item)
        if key not in seen_keys:
            seen_keys.add(key)
            out.append(item)
    return out


@dataclass(frozen=True, slots=True)
class Decision:
    """Unified decision receipt shared by Reviewer `decide()` and branch-scoped Fault Supervisors."""

    action: Literal["ok", "rework", "retry", "wait", "waive", "escalate", "abort"]
    target: Any = None
    instructions: str | None = None
    wait_key: str | None = None
    fallback_data: Any = None
    report: dict[str, Any] | None = None
    reason: str | None = None
    progress_metric: float | int | None = None
    data: dict[str, Any] | None = None
    targets: tuple[Any, ...] | None = None

    def __post_init__(self) -> None:
        if self.action not in VALID_DECISION_ACTIONS:
            raise ContractError(f"unsupported decision action {self.action!r}")

    @classmethod
    def ok(
        cls,
        reason: str | None = None,
        *,
        data: dict[str, Any] | None = None,
        progress_metric: float | int | None = None,
    ) -> Decision:
        return cls(action="ok", reason=reason, data=data, progress_metric=progress_metric)

    @classmethod
    def rework(
        cls,
        target: Any = None,
        instructions: str = "",
        *,
        targets: Sequence[Any] | None = None,
        progress_metric: float | int | None = None,
        reason: str | None = None,
    ) -> Decision:
        norm = _normalize_decision_targets(target, targets)
        if not norm:
            raise InvalidReworkTargetError("rework decision requires a non-empty target")
        return cls(
            action="rework",
            target=norm[0],
            instructions=instructions,
            progress_metric=progress_metric,
            reason=reason,
            targets=tuple(norm) if len(norm) > 1 else None,
        )

    @classmethod
    def retry(cls, instructions: str = "", *, target: Any = None, reason: str | None = None) -> Decision:
        return cls(action="retry", target=target, instructions=instructions, reason=reason)

    @classmethod
    def wait(cls, wait_key: str, *, reason: str | None = None) -> Decision:
        if not isinstance(wait_key, str) or not wait_key.strip():
            raise ContractError("wait decision requires a non-empty wait_key")
        return cls(action="wait", wait_key=wait_key, reason=reason)

    @classmethod
    def waive(cls, fallback_data: Any = None, *, target: Any = None, reason: str | None = None) -> Decision:
        return cls(action="waive", target=target, fallback_data=fallback_data, reason=reason)

    @classmethod
    def escalate(cls, report: dict[str, Any] | str | None = None, *, reason: str | None = None) -> Decision:
        if isinstance(report, str):
            return cls(action="escalate", report=None, reason=report if reason is None else reason)
        return cls(action="escalate", report=dict(report) if isinstance(report, Mapping) else None, reason=reason)

    @classmethod
    def abort(cls, reason: str = "aborted", *, report: dict[str, Any] | None = None) -> Decision:
        return cls(action="abort", reason=reason, report=report)

    def to_dict(self) -> dict[str, Any]:
        target_val: str | None = _stringify_decision_target(self.target) if self.target is not None else None
        out: dict[str, Any] = {
            "action": self.action,
            "target": target_val,
            "instructions": self.instructions,
            "wait_key": self.wait_key,
            "fallback_data": self.fallback_data,
            "report": self.report,
            "reason": self.reason,
            "progress_metric": self.progress_metric,
            "data": self.data,
        }
        if self.targets is not None:
            out["targets"] = [_stringify_decision_target(t) for t in self.targets]
        return out

    @classmethod
    def coerce(cls, raw: Any) -> Decision:
        from .contracts import Snapshot

        if isinstance(raw, Decision):
            return raw
        if isinstance(raw, Snapshot):
            raw = raw.data
        if isinstance(raw, bool):
            if raw is True:
                return cls.ok()
            raise ContractError("boolean False cannot specify a rework target; return Decision.rework(target, ...)")
        if isinstance(raw, Mapping):
            action = raw.get("action")
            if not isinstance(action, str) or action not in VALID_DECISION_ACTIONS:
                raise ContractError(f"invalid or missing decision action in {raw!r}")
            raw_targets = raw.get("targets")
            if isinstance(raw_targets, (list, tuple)) or isinstance(raw.get("target"), (list, tuple)):
                norm = _normalize_decision_targets(
                    raw.get("target"),
                    raw_targets if isinstance(raw_targets, (list, tuple)) else None,
                )
                primary_target = norm[0] if norm else raw.get("target")
                extra_targets = tuple(norm) if len(norm) > 1 else None
            else:
                primary_target = raw.get("target")
                extra_targets = None
            return cls(
                action=action,  # type: ignore[arg-type]
                target=primary_target,
                instructions=raw.get("instructions"),
                wait_key=raw.get("wait_key"),
                fallback_data=raw.get("fallback_data"),
                report=raw.get("report"),
                reason=raw.get("reason"),
                progress_metric=raw.get("progress_metric"),
                data=raw.get("data"),
                targets=extra_targets,
            )
        raise ContractError(f"cannot coerce {type(raw).__name__} into Decision")


@dataclass(frozen=True, slots=True)
class CircuitBreakerPolicy:
    """Convergence loop safety bounds."""

    max_rounds: int | None = None
    max_stagnant_rounds: int | None = None
    max_rounds_per_target: int | None = None
    metric_goal: Literal["minimize", "maximize"] = "minimize"
    progress_metric: Callable[..., float | int] | None = None

    def __post_init__(self) -> None:
        for name in ("max_rounds", "max_stagnant_rounds", "max_rounds_per_target"):
            val = getattr(self, name)
            if val is not None and (type(val) is not int or val < 1):
                raise ContractError(f"{name} must be a positive integer or None")
        if self.metric_goal not in ("minimize", "maximize"):
            raise ContractError("metric_goal must be 'minimize' or 'maximize'")


@dataclass(frozen=True, slots=True)
class SupervisionPolicy:
    """Branch-scoped fault supervision and periodic inspection policy."""

    supervisor: Any
    every_assignments: int | None = None
    max_retries: int = 1
    deadline: float | None = None
    escalation_supervisor: Any = None
    incident_enricher: Callable[[Any, str, dict[str, Any]], Mapping[str, Any] | None] | None = None

    def __post_init__(self) -> None:
        if self.supervisor is None:
            raise ContractError("SupervisionPolicy requires a supervisor role or callable")
        if self.every_assignments is not None and (
            type(self.every_assignments) is not int or self.every_assignments < 1
        ):
            raise ContractError("every_assignments must be a positive integer or None")
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ContractError("max_retries must be a non-negative integer")
        if self.deadline is not None and (
            type(self.deadline) not in (int, float) or not math.isfinite(self.deadline) or self.deadline <= 0
        ):
            raise ContractError("deadline must be a finite positive timestamp or None")
        if self.incident_enricher is not None and not callable(self.incident_enricher):
            raise ContractError("incident_enricher must be callable or None")
