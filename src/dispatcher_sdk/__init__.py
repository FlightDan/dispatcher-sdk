"""dispatcher-sdk 0.9.0.dev2 cleanroom public API surface."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from ._version import __version__

if TYPE_CHECKING:
    from .adapters.callable import CallableAgentAdapter
    from .adapters.headless_cli import HeadlessCLIAdapter
    from .adapters.opensandbox import OpenSandboxBackend, SandboxSpec
    from .agents.app import (
        AgentApp,
        AgentExecutionError,
        AgentRoleHandle,
        AgentRun,
        Invocation,
        open_agents,
    )
    from .agents.bash_harness import BashHarnessAdapter
    from .agents.model_client import (
        ModelClient,
        ModelTurnResponse,
        StdlibSSEClient,
        ToolCallRequest,
    )
    from .agents.ports import (
        AgentRuntimeAdapter,
        HostExecutionPort,
        RuntimeCapabilities,
        RuntimeRequest,
        RuntimeResult,
    )
    from .agents.preflight import DiagnosticItem, PreflightError, preflight_agents
    from .agents.spec import AgentConfigurationError, AgentSpec, ApplicationSpec
    from .config import DatabaseTarget, normalize_database_url, resolve_database_target
    from .recovery import AgentRecoveryPolicy, Reconciler, RecoveryOperation, RecoveryOutcome, RetryAuthorization, current_operation_key
    from .core.budget import BudgetSpec
    from .core.db import DatabaseManager
    from .core.errors import (
        MAX_DB_HANDLE_BYTES,
        AdapterError,
        AdapterUnavailableError,
        AgentConflictError,
        BudgetError,
        DispatcherError,
        PermissionRevokedError,
        RecoveryRequiredError,
        StepTimeoutError,
        SubmissionConflictError,
        WorkspaceBusyError,
    )
    from .core.process_guard import ExecResult, run_supervised_subprocess
    from .workflows._dsl import ConvergeTurn, WorkflowContext
    from .workflows._dsl_core import (
        BoundRole,
        BoundStep,
        Role,
        StepContext,
        StepHandle,
        SubworkflowDefinition,
        WorkflowDefinition,
        step,
        subworkflow,
        workflow,
    )
    from .workflows._triad_codec import Ticket
    from .workflows._turn_control import ReviewVerdict
    from .workflows._user_state import (
        DurableCounter,
        DurableVar,
        SnapshotBatch,
        TicketFaultError,
    )
    from .workflows._runtime_bridge import EphemeralWorkspaceAdapter
    from .workflows.contracts import (
        ArtifactDecl,
        ArtifactHandle,
        ArtifactMap,
        CircuitBreakerPolicy,
        CircuitBreakerTrippedError,
        ContractError,
        Decision,
        DirtyWorkspaceError,
        GitCommitRef,
        GitMergeConflictError,
        InvalidReworkTargetError,
        SchemaValidationError,
        Snapshot,
        SupervisionPolicy,
        TriadBoundaryError,
        UndeclaredArtifactError,
        WorkflowError,
        WorkflowExecutionError,
        compile_schema,
        synthesize_mock,
        validate_schema,
    )
    from .workflows.engine import MAX_WORKFLOW_APP_STATE_BYTES, WorkflowEngine, WorkflowRun
    from .workflows.testrun import (
        HandoffEdge,
        HandoffNode,
        TestrunDiagnostic,
        TestrunResult,
        load_workflow_target,
        roles_from_spec,
        testrun_workflow,
    )
    from .workspace._paths import BuildCacheMount
    from .workspace.blobs import BlobStore
    from .workspace.git_store import GitStore, MergeResult

_SUBMODULES = frozenset({"adapters", "agents", "config", "core", "workflows", "workspace"})

_LAZY_EXPORTS: dict[str, str] = {
    "CallableAgentAdapter": ".adapters.callable",
    "HeadlessCLIAdapter": ".adapters.headless_cli",
    "OpenSandboxBackend": ".adapters.opensandbox",
    "SandboxSpec": ".adapters.opensandbox",
    "AgentApp": ".agents.app",
    "AgentExecutionError": ".agents.app",
    "AgentRoleHandle": ".agents.app",
    "AgentRun": ".agents.app",
    "Invocation": ".agents.app",
    "open_agents": ".agents.app",
    "BashHarnessAdapter": ".agents.bash_harness",
    "ModelClient": ".agents.model_client",
    "ModelTurnResponse": ".agents.model_client",
    "StdlibSSEClient": ".agents.model_client",
    "ToolCallRequest": ".agents.model_client",
    "AgentRuntimeAdapter": ".agents.ports",
    "HostExecutionPort": ".agents.ports",
    "RuntimeCapabilities": ".agents.ports",
    "RuntimeRequest": ".agents.ports",
    "RuntimeResult": ".agents.ports",
    "DiagnosticItem": ".agents.preflight",
    "PreflightError": ".agents.preflight",
    "preflight_agents": ".agents.preflight",
    "AgentConfigurationError": ".agents.spec",
    "AgentSpec": ".agents.spec",
    "ApplicationSpec": ".agents.spec",
    "DatabaseTarget": ".config",
    "normalize_database_url": ".config",
    "resolve_database_target": ".config",
    "BudgetSpec": ".core.budget",
    "AgentRecoveryPolicy": ".recovery",
    "RetryAuthorization": ".recovery",
    "current_operation_key": ".recovery",
    "Reconciler": ".recovery",
    "RecoveryOperation": ".recovery",
    "RecoveryOutcome": ".recovery",
    "DatabaseManager": ".core.db",
    "AdapterError": ".core.errors",
    "AdapterUnavailableError": ".core.errors",
    "AgentConflictError": ".core.errors",
    "BudgetError": ".core.errors",
    "DispatcherError": ".core.errors",
    "MAX_DB_HANDLE_BYTES": ".core.errors",
    "PermissionRevokedError": ".core.errors",
    "RecoveryRequiredError": ".core.errors",
    "StepTimeoutError": ".core.errors",
    "SubmissionConflictError": ".core.errors",
    "WorkspaceBusyError": ".core.errors",
    "ExecResult": ".core.process_guard",
    "run_supervised_subprocess": ".core.process_guard",
    "BuildCacheMount": ".workspace._paths",
    "BlobStore": ".workspace.blobs",
    "GitStore": ".workspace.git_store",
    "MergeResult": ".workspace.git_store",
    "BoundRole": ".workflows._dsl_core",
    "BoundStep": ".workflows._dsl_core",
    "ConvergeTurn": ".workflows._dsl",
    "Role": ".workflows._dsl_core",
    "StepContext": ".workflows._dsl_core",
    "StepHandle": ".workflows._dsl_core",
    "SubworkflowDefinition": ".workflows._dsl_core",
    "Ticket": ".workflows._triad_codec",
    "DurableCounter": ".workflows._user_state",
    "DurableVar": ".workflows._user_state",
    "ReviewVerdict": ".workflows._turn_control",
    "SnapshotBatch": ".workflows._user_state",
    "TicketFaultError": ".workflows._user_state",
    "WorkflowContext": ".workflows._dsl",
    "WorkflowDefinition": ".workflows._dsl_core",
    "step": ".workflows._dsl_core",
    "subworkflow": ".workflows._dsl_core",
    "workflow": ".workflows._dsl_core",
    "EphemeralWorkspaceAdapter": ".workflows._runtime_bridge",
    "ArtifactDecl": ".workflows.contracts",
    "ArtifactHandle": ".workflows.contracts",
    "ArtifactMap": ".workflows.contracts",
    "CircuitBreakerPolicy": ".workflows.contracts",
    "CircuitBreakerTrippedError": ".workflows.contracts",
    "ContractError": ".workflows.contracts",
    "Decision": ".workflows.contracts",
    "DirtyWorkspaceError": ".workflows.contracts",
    "GitCommitRef": ".workflows.contracts",
    "GitMergeConflictError": ".workflows.contracts",
    "InvalidReworkTargetError": ".workflows.contracts",
    "SchemaValidationError": ".workflows.contracts",
    "Snapshot": ".workflows.contracts",
    "SupervisionPolicy": ".workflows.contracts",
    "TriadBoundaryError": ".workflows.contracts",
    "UndeclaredArtifactError": ".workflows.contracts",
    "WorkflowError": ".workflows.contracts",
    "WorkflowExecutionError": ".workflows.contracts",
    "compile_schema": ".workflows.contracts",
    "synthesize_mock": ".workflows.contracts",
    "validate_schema": ".workflows.contracts",
    "MAX_WORKFLOW_APP_STATE_BYTES": ".workflows.engine",
    "WorkflowEngine": ".workflows.engine",
    "WorkflowRun": ".workflows.engine",
    "HandoffEdge": ".workflows.testrun",
    "HandoffNode": ".workflows.testrun",
    "TestrunDiagnostic": ".workflows.testrun",
    "TestrunResult": ".workflows.testrun",
    "load_workflow_target": ".workflows.testrun",
    "roles_from_spec": ".workflows.testrun",
    "testrun_workflow": ".workflows.testrun",
}


def __getattr__(name: str) -> Any:
    mod_path = _LAZY_EXPORTS.get(name)
    if mod_path is not None:
        mod = importlib.import_module(mod_path, __name__)
        val = getattr(mod, name)
        globals()[name] = val
        return val
    if name in _SUBMODULES:
        mod = importlib.import_module(f".{name}", __name__)
        globals()[name] = mod
        return mod
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


__all__ = [
    "MAX_WORKFLOW_APP_STATE_BYTES",
    "AdapterError",
    "AdapterUnavailableError",
    "AgentApp",
    "MAX_DB_HANDLE_BYTES",
    "AgentConfigurationError",
    "AgentConflictError",
    "AgentExecutionError",
    "AgentRoleHandle",
    "AgentRun",
    "AgentRuntimeAdapter",
    "AgentSpec",
    "ApplicationSpec",
    "ArtifactDecl",
    "ArtifactHandle",
    "ArtifactMap",
    "BashHarnessAdapter",
    "BlobStore",
    "BoundRole",
    "BoundStep",
    "BudgetError",
    "BudgetSpec",
    "BuildCacheMount",
    "CallableAgentAdapter",
    "CircuitBreakerPolicy",
    "CircuitBreakerTrippedError",
    "ContractError",
    "ConvergeTurn",
    "DatabaseManager",
    "DatabaseTarget",
    "Decision",
    "DirtyWorkspaceError",
    "DispatcherError",
    "DurableCounter",
    "DurableVar",
    "EphemeralWorkspaceAdapter",
    "ExecResult",
    "GitCommitRef",
    "GitMergeConflictError",
    "GitStore",
    "HandoffEdge",
    "HandoffNode",
    "HeadlessCLIAdapter",
    "HostExecutionPort",
    "InvalidReworkTargetError",
    "Invocation",
    "MergeResult",
    "ModelClient",
    "ModelTurnResponse",
    "OpenSandboxBackend",
    "PermissionRevokedError",
    "DiagnosticItem",
    "PreflightError",
    "RecoveryRequiredError",
    "ReviewVerdict",
    "Role",
    "RuntimeCapabilities",
    "RuntimeRequest",
    "RuntimeResult",
    "SandboxSpec",
    "SchemaValidationError",
    "Snapshot",
    "SnapshotBatch",
    "StdlibSSEClient",
    "StepContext",
    "StepHandle",
    "StepTimeoutError",
    "SubmissionConflictError",
    "SubworkflowDefinition",
    "SupervisionPolicy",
    "TestrunDiagnostic",
    "TestrunResult",
    "Ticket",
    "TicketFaultError",
    "ToolCallRequest",
    "TriadBoundaryError",
    "UndeclaredArtifactError",
    "WorkflowContext",
    "WorkflowDefinition",
    "WorkflowEngine",
    "WorkflowError",
    "WorkflowExecutionError",
    "WorkflowRun",
    "WorkspaceBusyError",
    "__version__",
    "compile_schema",
    "load_workflow_target",
    "normalize_database_url",
    "open_agents",
    "preflight_agents",
    "resolve_database_target",
    "roles_from_spec",
    "run_supervised_subprocess",
    "step",
    "subworkflow",
    "synthesize_mock",
    "testrun_workflow",
    "validate_schema",
    "workflow",
]
