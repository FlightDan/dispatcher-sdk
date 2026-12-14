"""Evidence-based lookup and agent-assisted recovery of external side effects."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Literal

from .core.errors import RecoveryRequiredError, digest

if TYPE_CHECKING:
    from .agents._runtime_support import AgentRoleHandle

_effect_key: ContextVar[str] = ContextVar("sdk_effect_key")


def direct_invocation_id(run_id: str, ticket_id: str, reopen_epoch: int, rev: int) -> str:
    return f"wfadp:{digest([run_id, ticket_id, reopen_epoch, rev])[:16]}"


def current_operation_key() -> str:
    """Return the stable idempotency key inside a WorkflowContext.effect callback."""
    return _effect_key.get()


@dataclass(frozen=True)
class RecoveryOperation:
    kind: Literal["native", "effect"]
    key: str
    run_id: str
    step_key: str
    invocation_id: str | None = None
    prior_receipt: Any = None
    generation: str = ""


@dataclass(frozen=True)
class RetryAuthorization:
    key: str
    generation: str
    basis: Literal["not_executed", "external_idempotency"]


@dataclass(frozen=True)
class RecoveryOutcome:
    status: Literal["succeeded", "failed", "unknown", "retry"]
    result: Any = None
    error: str | None = None


Reconciler = Callable[[RecoveryOperation], RecoveryOutcome]


def verified_retry(outcome: RecoveryOutcome, operation: RecoveryOperation) -> bool:
    proof = outcome.result
    return (outcome.status == "retry" and isinstance(proof, RetryAuthorization)
            and proof.key == operation.key and proof.generation == operation.generation
            and proof.basis in ("not_executed", "external_idempotency"))


def lookup(callback: Reconciler | None, operation: RecoveryOperation) -> RecoveryOutcome:
    if callback is not None:
        try:
            outcome = callback(operation)
        except Exception as exc:
            raise RecoveryRequiredError(f"reconciliation failed for {operation.key!r}: {exc}",
                                        intent_key=operation.key) from exc
        if isinstance(outcome, RecoveryOutcome):
            if outcome.status in ("succeeded", "failed") or verified_retry(outcome, operation):
                return outcome
            if outcome.error:
                raise RecoveryRequiredError(outcome.error, intent_key=operation.key)
    raise RecoveryRequiredError(f"operation {operation.key!r} requires reconciliation", intent_key=operation.key)


@dataclass(frozen=True)
class AgentRecoveryPolicy:
    """Use registered roles to locate evidence. Only the host verifier can authorize an outcome."""

    fallback_agent: AgentRoleHandle
    verify: Callable[[RecoveryOperation, Mapping[str, Any]], RecoveryOutcome]
    original_agent: Callable[[RecoveryOperation], AgentRoleHandle] | None = None
    reconcile: Reconciler | None = None
    timeout: float = 30.0

    def __call__(self, op: RecoveryOperation) -> RecoveryOutcome:
        if self.reconcile is not None:
            try:
                return lookup(self.reconcile, op)
            except RecoveryRequiredError:
                pass
        identity = digest([op.kind, op.key, op.generation])
        def ask(role: AgentRoleHandle, task: str) -> Any:
            inv = role({"task": task, "operation": asdict(op)}, request_id=f"recovery:{identity}:{task}",
                       session_mode="new", timeout=self.timeout)
            return inv.wait(timeout=self.timeout, cancel_on_timeout=False)

        decision = ask(self.fallback_agent, "decide_recovery")
        if isinstance(decision, Mapping) and decision.get("action") == "request_receipt" and self.original_agent:
            decision = ask(self.original_agent(op), "provide_existing_receipt")
        if isinstance(decision, Mapping):
            if decision.get("action") in ("receipt", "retry"):
                return self.verify(op, decision)
            return RecoveryOutcome("unknown", error=str(decision.get("reason") or "recovery agent requested park"))
        return RecoveryOutcome("unknown", error="recovery agent provided no decision")
