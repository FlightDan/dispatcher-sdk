"""Strict execution-kernel v2 public API.

Handlers are bound by portable registry fingerprints, effects require durable
perform claims and explicit uncertainty resolution, and :class:`Event` exposes
the restart-safe global execution-event sequence.
"""

from .context import HandlerContext, HandlerEffects
from .budget import BudgetEnvelope, BudgetClockUnknownError, ExecutionBudget, DeadlineConstraint, ClockCheckpoint
from .children import ChildCalls, HandlerChildren, ChildExecutionError
from .cancellation import (
    CancellationJournal, CancellationReceipt, CancellationJournalPage,
    CANCELLATION_SCHEMA_VERSION, inspect_cancellation_journal,
)
from .contracts import (
    ContractValidationError,
    EffectRecord,
    ExecutionCommandV2,
    ExecutionError,
    ExecutionLease,
    ExecutionResultV2,
    ExecutionSnapshot,
    RetryPolicy,
    SCHEMA_VERSION,
)
from .errors import (
    CASConflictError,
    EffectConflictError,
    EffectClaimConflictError,
    EffectIndeterminateError,
    EffectRecoveryRequiredError,
    ExecutionKernelError,
    ExecutionNotFoundError,
    HandlerContractMismatchError,
    HandlerExecutionError,
    HandlerUnavailableError,
    IdempotencyConflictError,
    InvalidStateTransitionError,
    LifecycleReceiptExpiredError,
    RegistryRevisionMismatchError,
    ResultConflictError,
    StaleFenceError,
    StorageIsolationError,
    BudgetScanContinuation,
)
from .event import Event
from .kernel import Kernel
from .outbox_status import ResultOutboxStatusV2
from .runtime import Handler, InProcessRuntime, Runtime, registry_revision
from ._registry import handler_isolation, handler_revision, sdk_handler
from .sqlite import ExecutionKernel, SQLiteKernel
from .host import RuntimeHost, RuntimeHostError, RuntimeHostHealth, StopPhase, StopReport
from .scripts import ScriptSpec, script_handler, script_handlers
from .sandbox import SandboxHandler, SandboxJournal, sandbox_handlers
from .settlement_migration import copy_rebind_settlement
from .sandbox_contracts import (
    SandboxBackend, SandboxBackendError, SandboxObservation, SandboxOutcomeUnknown,
    SandboxPolicyError, SandboxResourceMissing, SandboxSpec,
)
from .transitions import (
    EXECUTION_STATES,
    TERMINAL_STATES,
    TRANSITION_MATRIX,
    can_transition,
    reduce_state,
)

__all__ = [
    "BudgetEnvelope", "BudgetClockUnknownError", "ExecutionBudget", "DeadlineConstraint", "ClockCheckpoint",
    "ChildCalls", "HandlerChildren", "ChildExecutionError",
    "CancellationJournal", "CancellationReceipt", "CancellationJournalPage",
    "CANCELLATION_SCHEMA_VERSION", "inspect_cancellation_journal",
    "SandboxBackend", "SandboxBackendError", "SandboxHandler", "SandboxJournal",
    "SandboxObservation", "SandboxOutcomeUnknown", "SandboxPolicyError",
    "SandboxResourceMissing", "SandboxSpec", "sandbox_handlers",
    "copy_rebind_settlement",
    "RuntimeHost",
    "RuntimeHostError",
    "RuntimeHostHealth",
    "StopPhase",
    "StopReport",
    "ScriptSpec",
    "script_handler",
    "script_handlers",
    "CASConflictError",
    "ContractValidationError",
    "EffectConflictError",
    "EffectClaimConflictError",
    "EffectIndeterminateError",
    "EffectRecord",
    "EffectRecoveryRequiredError",
    "Event",
    "EXECUTION_STATES",
    "ExecutionCommandV2",
    "ExecutionError",
    "ExecutionKernel",
    "ExecutionKernelError",
    "LifecycleReceiptExpiredError",
    "ExecutionLease",
    "ExecutionNotFoundError",
    "ExecutionResultV2",
    "ExecutionSnapshot",
    "Handler",
    "HandlerContext",
    "HandlerContractMismatchError",
    "HandlerEffects",
    "HandlerExecutionError",
    "HandlerUnavailableError",
    "IdempotencyConflictError",
    "InProcessRuntime",
    "InvalidStateTransitionError",
    "Kernel",
    "RegistryRevisionMismatchError",
    "ResultConflictError",
    "ResultOutboxStatusV2",
    "RetryPolicy",
    "Runtime",
    "SCHEMA_VERSION",
    "SQLiteKernel",
    "StaleFenceError",
    "StorageIsolationError",
    "BudgetScanContinuation",
    "TERMINAL_STATES",
    "TRANSITION_MATRIX",
    "can_transition",
    "reduce_state",
    "registry_revision",
    "handler_revision",
    "sdk_handler",
    "handler_isolation",
]
