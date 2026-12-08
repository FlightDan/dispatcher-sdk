"""Agent control plane, BashHarness, StdlibSSEClient, bidirectional ports, and preflight."""

from __future__ import annotations

from .app import AgentApp, AgentExecutionError, AgentRoleHandle, AgentRun, Invocation, open_agents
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
from .model_client import ModelClient, ModelTurnResponse, StdlibSSEClient, ToolCallRequest, parse_model_spec
from .permissions import PermissionJournal, PermissionRevokedError, authorized_cancel, authorized_read_artifacts, check_access
from .ports import AgentRuntimeAdapter, HostExecutionPort, RuntimeCapabilities, RuntimeRequest, RuntimeResult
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
