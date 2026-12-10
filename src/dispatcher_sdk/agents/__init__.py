"""Agent control plane, BashHarness, StdlibSSEClient, bidirectional ports, and preflight."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .app import (
        AgentApp,
        AgentExecutionError,
        AgentRoleHandle,
        AgentRun,
        Invocation,
        open_agents,
    )
    from .bash_harness import BashHarnessAdapter
    from .files import FileTools, validate_shared_roots
    from .host_services import (
        HostToolGateway,
        KnowledgeConflictError,
        KnowledgePermissionError,
        KnowledgeStore,
        MeteredModelProxy,
        ScopedKnowledge,
    )
    from .model_client import (
        ModelClient,
        ModelTurnResponse,
        StdlibSSEClient,
        ToolCallRequest,
        parse_model_spec,
    )
    from .permissions import (
        PermissionJournal,
        PermissionRevokedError,
        authorized_cancel,
        authorized_read_artifacts,
        check_access,
    )
    from .ports import (
        AgentRuntimeAdapter,
        HostExecutionPort,
        RuntimeCapabilities,
        RuntimeRequest,
        RuntimeResult,
    )
    from .preflight import DiagnosticItem, PreflightError, preflight_agents, run_preflight
    from .spec import (
        SUPPORTED_ACTIONS,
        SUPPORTED_METRICS,
        AgentConfigurationError,
        AgentRef,
        AgentSpec,
        ApplicationSpec,
        ArtifactRef,
        agent_defaults,
    )

_SUBMODULES = frozenset(
    {"app", "bash_harness", "cli", "files", "host_services", "model_client", "permissions", "ports", "preflight", "spec"}
)

_LAZY_EXPORTS: dict[str, str] = {
    "AgentApp": ".app",
    "AgentExecutionError": ".app",
    "AgentRoleHandle": ".app",
    "AgentRun": ".app",
    "Invocation": ".app",
    "open_agents": ".app",
    "BashHarnessAdapter": ".bash_harness",
    "FileTools": ".files",
    "validate_shared_roots": ".files",
    "HostToolGateway": ".host_services",
    "KnowledgeConflictError": ".host_services",
    "KnowledgePermissionError": ".host_services",
    "KnowledgeStore": ".host_services",
    "MeteredModelProxy": ".host_services",
    "ScopedKnowledge": ".host_services",
    "ModelClient": ".model_client",
    "ModelTurnResponse": ".model_client",
    "StdlibSSEClient": ".model_client",
    "ToolCallRequest": ".model_client",
    "parse_model_spec": ".model_client",
    "PermissionJournal": ".permissions",
    "PermissionRevokedError": ".permissions",
    "authorized_cancel": ".permissions",
    "authorized_read_artifacts": ".permissions",
    "check_access": ".permissions",
    "AgentRuntimeAdapter": ".ports",
    "HostExecutionPort": ".ports",
    "RuntimeCapabilities": ".ports",
    "RuntimeRequest": ".ports",
    "RuntimeResult": ".ports",
    "DiagnosticItem": ".preflight",
    "PreflightError": ".preflight",
    "preflight_agents": ".preflight",
    "run_preflight": ".preflight",
    "SUPPORTED_ACTIONS": ".spec",
    "SUPPORTED_METRICS": ".spec",
    "AgentConfigurationError": ".spec",
    "AgentRef": ".spec",
    "AgentSpec": ".spec",
    "ApplicationSpec": ".spec",
    "ArtifactRef": ".spec",
    "agent_defaults": ".spec",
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
    "AgentApp",
    "AgentConfigurationError",
    "AgentExecutionError",
    "AgentRef",
    "AgentRoleHandle",
    "AgentRun",
    "AgentRuntimeAdapter",
    "AgentSpec",
    "ApplicationSpec",
    "ArtifactRef",
    "BashHarnessAdapter",
    "DiagnosticItem",
    "FileTools",
    "HostExecutionPort",
    "HostToolGateway",
    "Invocation",
    "KnowledgeConflictError",
    "KnowledgePermissionError",
    "KnowledgeStore",
    "MeteredModelProxy",
    "ModelClient",
    "ModelTurnResponse",
    "PermissionJournal",
    "PermissionRevokedError",
    "PreflightError",
    "RuntimeCapabilities",
    "RuntimeRequest",
    "RuntimeResult",
    "SUPPORTED_ACTIONS",
    "SUPPORTED_METRICS",
    "ScopedKnowledge",
    "StdlibSSEClient",
    "ToolCallRequest",
    "agent_defaults",
    "authorized_cancel",
    "authorized_read_artifacts",
    "check_access",
    "open_agents",
    "parse_model_spec",
    "preflight_agents",
    "run_preflight",
    "validate_shared_roots",
]
