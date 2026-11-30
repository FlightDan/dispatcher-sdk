"""Standalone orchestration and execution SDK, independent of the host application."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .agents.mount import MountedAgents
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
    )
    from .retention import RetentionPolicy

__all__ = [
    "Dispatcher", "Task", "DeploymentMismatchError", "RecoveryRequiredError", "SubmissionConflictError",
    "ApplicationBudget", "BudgetError", "Durability", "RetentionPolicy",
    "ApplicationStateTooLargeError", "CommandReceiptExpired", "MAX_APPLICATION_STATE_BYTES",
    "sdk_handler", "handler_isolation", "MountedAgents",
    "ExecutionActivity", "ManagedStallOptions", "ObservationOptions", "StallPolicy",
    "BudgetEnvelope", "ExecutionBudget", "DeadlineConstraint",
    "runtime_identity", "RuntimeIdentityReport", "ModuleIdentity", "StorageIdentity",
    "CapabilityVerdict", "HandlerBindingIdentity", "DurabilityObservation", "VerdictStatus",
]

_LAZY_EXPORTS = {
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
    "MAX_APPLICATION_STATE_BYTES": ".orchestrator.contracts",
    "sdk_handler": ".execution_kernel._registry",
    "handler_isolation": ".execution_kernel._registry",
    "MountedAgents": ".agents.mount",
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
