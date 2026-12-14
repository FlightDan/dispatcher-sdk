"""Durable reactive Python workflow runtime: `@workflow`, `Role`, `Ticket`, `Snapshot`, and `testrun`."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..workspace.blobs import BlobStore
    from ..workspace.git_store import BuildCacheMount, GitStore, MergeResult
    from ._dsl import ConvergeTurn, WorkflowContext
    from ._dsl_core import (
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
    from ._triad_codec import Ticket
    from ._turn_control import ReviewVerdict
    from ._user_state import (
        DurableCounter,
        DurableVar,
        SnapshotBatch,
        TicketFaultError,
    )
    from ._runtime_bridge import EphemeralWorkspaceAdapter
    from .contracts import (
        VALID_DECISION_ACTIONS,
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
    from .engine import MAX_WORKFLOW_APP_STATE_BYTES, WorkflowEngine, WorkflowRun
    from .store import WORKFLOW_SCHEMA_VERSION, WorkflowStore
    from .testrun import (
        HandoffEdge,
        HandoffNode,
        TestrunDiagnostic,
        TestrunResult,
        load_workflow_target,
        roles_from_spec,
        testrun_workflow,
    )

_SUBMODULES = frozenset({"contracts", "convergence", "engine", "store", "testrun", "testrun_render"})

_LAZY_EXPORTS: dict[str, str] = {
    "BuildCacheMount": "..workspace._paths",
    "BlobStore": "..workspace.blobs",
    "GitStore": "..workspace.git_store",
    "MergeResult": "..workspace.git_store",
    "BoundRole": "._dsl_core",
    "BoundStep": "._dsl_core",
    "ConvergeTurn": "._dsl",
    "Role": "._dsl_core",
    "StepContext": "._dsl_core",
    "StepHandle": "._dsl_core",
    "SubworkflowDefinition": "._dsl_core",
    "Ticket": "._triad_codec",
    "DurableCounter": "._user_state",
    "DurableVar": "._user_state",
    "ReviewVerdict": "._turn_control",
    "SnapshotBatch": "._user_state",
    "TicketFaultError": "._user_state",
    "WorkflowContext": "._dsl",
    "WorkflowDefinition": "._dsl_core",
    "step": "._dsl_core",
    "subworkflow": "._dsl_core",
    "workflow": "._dsl_core",
    "EphemeralWorkspaceAdapter": "._runtime_bridge",
    "VALID_DECISION_ACTIONS": ".contracts",
    "ArtifactDecl": ".contracts",
    "ArtifactHandle": ".contracts",
    "ArtifactMap": ".contracts",
    "CircuitBreakerPolicy": ".contracts",
    "CircuitBreakerTrippedError": ".contracts",
    "ContractError": ".contracts",
    "Decision": ".contracts",
    "DirtyWorkspaceError": ".contracts",
    "GitCommitRef": ".contracts",
    "GitMergeConflictError": ".contracts",
    "InvalidReworkTargetError": ".contracts",
    "SchemaValidationError": ".contracts",
    "Snapshot": ".contracts",
    "SupervisionPolicy": ".contracts",
    "TriadBoundaryError": ".contracts",
    "UndeclaredArtifactError": ".contracts",
    "WorkflowError": ".contracts",
    "WorkflowExecutionError": ".contracts",
    "compile_schema": ".contracts",
    "synthesize_mock": ".contracts",
    "validate_schema": ".contracts",
    "MAX_WORKFLOW_APP_STATE_BYTES": ".engine",
    "WorkflowEngine": ".engine",
    "WorkflowRun": ".engine",
    "WORKFLOW_SCHEMA_VERSION": ".store",
    "WorkflowStore": ".store",
    "HandoffEdge": ".testrun",
    "HandoffNode": ".testrun",
    "TestrunDiagnostic": ".testrun",
    "TestrunResult": ".testrun",
    "load_workflow_target": ".testrun",
    "roles_from_spec": ".testrun",
    "testrun_workflow": ".testrun",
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
    "VALID_DECISION_ACTIONS",
    "WORKFLOW_SCHEMA_VERSION",
    "ArtifactDecl",
    "ArtifactHandle",
    "ArtifactMap",
    "BlobStore",
    "BoundRole",
    "BoundStep",
    "BuildCacheMount",
    "CircuitBreakerPolicy",
    "CircuitBreakerTrippedError",
    "ContractError",
    "ConvergeTurn",
    "Decision",
    "DirtyWorkspaceError",
    "DurableCounter",
    "DurableVar",
    "EphemeralWorkspaceAdapter",
    "GitCommitRef",
    "GitMergeConflictError",
    "GitStore",
    "HandoffEdge",
    "HandoffNode",
    "InvalidReworkTargetError",
    "MergeResult",
    "ReviewVerdict",
    "Role",
    "SchemaValidationError",
    "Snapshot",
    "SnapshotBatch",
    "StepContext",
    "StepHandle",
    "SubworkflowDefinition",
    "SupervisionPolicy",
    "TestrunDiagnostic",
    "TestrunResult",
    "Ticket",
    "TicketFaultError",
    "TriadBoundaryError",
    "UndeclaredArtifactError",
    "WorkflowContext",
    "WorkflowDefinition",
    "WorkflowEngine",
    "WorkflowError",
    "WorkflowExecutionError",
    "WorkflowRun",
    "WorkflowStore",
    "compile_schema",
    "load_workflow_target",
    "roles_from_spec",
    "step",
    "subworkflow",
    "synthesize_mock",
    "testrun_workflow",
    "validate_schema",
    "workflow",
]
