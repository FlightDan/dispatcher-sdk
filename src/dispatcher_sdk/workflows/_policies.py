"""CircuitBreakerPolicy and SupervisionPolicy value objects for WorkflowEngine."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import math
from typing import Any, Literal

from ._schema import ContractError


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
    escalation_trigger: Callable[[Mapping[str, Any]], str | None] | None = None
    allowed_periodic_wait_keys: tuple[str, ...] = ()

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
        if self.escalation_trigger is not None and not callable(self.escalation_trigger):
            raise ContractError("escalation_trigger must be callable or None")
        keys = self.allowed_periodic_wait_keys
        if not isinstance(keys, Sequence) or isinstance(keys, (str, bytes)) or any(
            not isinstance(key, str) or not key.strip() for key in keys
        ):
            raise ContractError("allowed_periodic_wait_keys requires a sequence of non-empty strings")
        object.__setattr__(self, "allowed_periodic_wait_keys", tuple(keys))
        if self.incident_enricher is not None and not callable(self.incident_enricher):
            raise ContractError("incident_enricher must be callable or None")
