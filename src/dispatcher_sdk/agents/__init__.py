"""Declarative agent control (experimental 0.8.0 API)."""
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .application import AgentApp, AgentExecutionError, AgentHandle, Invocation, AgentRun
    from .host import AgentServer, AgentClient, HostError
    from .mount import MountedAgents
    from .opencode import OpenCodeAdapter

from .permissions import PermissionRevokedError
from .preflight import DiagnosticItem, PreflightError, run_preflight
from .spec import AgentSpec, ApplicationSpec, AgentConfigurationError
from .references import AgentRef, ArtifactRef
from .runtime import RuntimeAdapter, RuntimeRequest, RuntimeResult
from .knowledge import KnowledgeStore, KnowledgeConflictError, KnowledgePermissionError
from .supervision import SUPPORTED_ACTIONS, SUPPORTED_METRICS
from .validation import ValidationResult, ValidationContext, ValidatorRegistry, ValidatorExecutionError
from .services import ServiceError, upgrade_service_store
from .state_inspection import inspect_agent_state_dir, upgrade_agent_state_dir
from .store import upgrade_agent_store
from .capabilities import RuntimeCapabilities, IsolationRequirement, IsolationGrant, CapabilityError, negotiate_isolation

__all__ = ["AgentSpec", "ApplicationSpec", "AgentConfigurationError", "AgentRef", "ArtifactRef",
           "PermissionRevokedError", "AgentApp", "AgentExecutionError", "AgentHandle", "Invocation", "AgentRun",
           "MountedAgents", "OpenCodeAdapter", "PreflightError", "DiagnosticItem", "run_preflight",
           "SUPPORTED_METRICS", "SUPPORTED_ACTIONS",
           "RuntimeAdapter", "RuntimeRequest", "RuntimeResult",
           "KnowledgeStore", "KnowledgeConflictError", "KnowledgePermissionError",
           "ServiceError", "upgrade_service_store", "upgrade_agent_store",
           "inspect_agent_state_dir", "upgrade_agent_state_dir",
           "AgentServer", "AgentClient", "HostError",
           "ValidationResult", "ValidationContext", "ValidatorRegistry", "ValidatorExecutionError",
           "RuntimeCapabilities", "IsolationRequirement", "IsolationGrant", "CapabilityError", "negotiate_isolation"]


def __getattr__(name):
    if name == "MountedAgents":
        from . import mount
        result = getattr(mount, name)
        globals()[name] = result
        return result
    if name == "OpenCodeAdapter":
        from . import opencode
        result = getattr(opencode, name)
        globals()[name] = result
        return result
    if name in {"AgentServer", "AgentClient", "HostError"}:
        from . import host
        result = getattr(host, name)
        globals()[name] = result
        return result
    if name not in {"AgentApp", "AgentExecutionError", "AgentHandle", "Invocation", "AgentRun"}:
        raise AttributeError(name)
    from . import application
    result = getattr(application, name)
    globals()[name] = result
    return result
