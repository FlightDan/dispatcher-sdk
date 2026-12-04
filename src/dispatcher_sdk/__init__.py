"""Standalone orchestration and execution SDK, independent of the host application."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._sqlite_errors import DispatcherError
    from .agents.mount import MountedAgents
    from .agents.supervision import SUPPORTED_ACTIONS, SUPPORTED_METRICS
    from .application import (
        DeploymentMismatchError,
        Dispatcher,
        RecoveryRequiredError,
        SubmissionConflictError,
        Task,
    )
    from .application_budget import ApplicationBudget, BudgetError
    from .durability import Durability
    from .execution_kernel._registry import handler_isolation, sdk_handler
    from .execution_kernel.budget import BudgetEnvelope, DeadlineConstraint, ExecutionBudget
    from .execution_kernel.contracts import RetryPolicy
    from .execution_kernel.errors import HandlerExecutionError
    from .identity import (
        CapabilityVerdict,
        DurabilityObservation,
        HandlerBindingIdentity,
        ModuleIdentity,
        RuntimeIdentityReport,
        StorageIdentity,
        VerdictStatus,
        runtime_identity,
    )
    from .observability import ExecutionActivity, ManagedStallOptions, ObservationOptions, StallPolicy
    from .orchestrator.contracts import (
        MAX_APPLICATION_STATE_BYTES,
        ApplicationStateTooLargeError,
        CommandReceiptExpired,
        EventCursorExpired,
        HistoryExpired,
        RunDisposed,
    )
    from .retention import RetentionPolicy

__all__ = [
    "DispatcherError",
    "Dispatcher", "Task", "DeploymentMismatchError", "RecoveryRequiredError", "SubmissionConflictError",
    "ApplicationBudget", "BudgetError", "Durability", "RetentionPolicy",
    "ApplicationStateTooLargeError", "CommandReceiptExpired", "EventCursorExpired",
    "HistoryExpired", "RunDisposed", "MAX_APPLICATION_STATE_BYTES",
    "RetryPolicy", "HandlerExecutionError",
    "sdk_handler", "handler_isolation", "MountedAgents", "SUPPORTED_METRICS", "SUPPORTED_ACTIONS",
    "ExecutionActivity", "ManagedStallOptions", "ObservationOptions", "StallPolicy",
    "BudgetEnvelope", "ExecutionBudget", "DeadlineConstraint",
    "runtime_identity", "RuntimeIdentityReport", "ModuleIdentity", "StorageIdentity",
    "CapabilityVerdict", "HandlerBindingIdentity", "DurabilityObservation", "VerdictStatus",
]

_LAZY_EXPORTS = {
    "DispatcherError": "._sqlite_errors",
    "Dispatcher": ".application",
    "Task": ".application",
    "DeploymentMismatchError": ".application",
    "RecoveryRequiredError": ".application",
    "SubmissionConflictError": ".application",
    "ApplicationBudget": ".application_budget",
    "BudgetError": ".application_budget",
    "Durability": ".durability",
    "RetentionPolicy": ".retention",
    "ApplicationStateTooLargeError": ".orchestrator.contracts",
    "CommandReceiptExpired": ".orchestrator.contracts",
    "EventCursorExpired": ".orchestrator.contracts",
    "HistoryExpired": ".orchestrator.contracts",
    "RunDisposed": ".orchestrator.contracts",
    "MAX_APPLICATION_STATE_BYTES": ".orchestrator.contracts",
    "RetryPolicy": ".execution_kernel.contracts",
    "HandlerExecutionError": ".execution_kernel.errors",
    "sdk_handler": ".execution_kernel._registry",
    "handler_isolation": ".execution_kernel._registry",
    "MountedAgents": ".agents.mount",
    "SUPPORTED_METRICS": ".agents.supervision",
    "SUPPORTED_ACTIONS": ".agents.supervision",
    "ExecutionActivity": ".observability",
    "ManagedStallOptions": ".observability",
    "ObservationOptions": ".observability",
    "StallPolicy": ".observability",
    "BudgetEnvelope": ".execution_kernel.budget",
    "ExecutionBudget": ".execution_kernel.budget",
    "DeadlineConstraint": ".execution_kernel.budget",
    "runtime_identity": ".identity",
    "RuntimeIdentityReport": ".identity",
    "ModuleIdentity": ".identity",
    "StorageIdentity": ".identity",
    "CapabilityVerdict": ".identity",
    "HandlerBindingIdentity": ".identity",
    "DurabilityObservation": ".identity",
    "VerdictStatus": ".identity",
}


def __getattr__(name: str):
    # Keep the package root inert for Kernel-only consumers. Merely importing
    # dispatcher_sdk must not import the runtime, storage or orchestration stack.
    module = _LAZY_EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from importlib import import_module

    value = getattr(import_module(module, __name__), name)
    globals()[name] = value
    return value
