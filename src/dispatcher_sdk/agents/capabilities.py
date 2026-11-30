"""Fail-closed runtime isolation negotiation.

``tools`` describes the SDK file-tool boundary only. It makes no claim about
other tools, child processes or operating-system isolation.

No strict backend is implemented or registered in this release. A future
strict backend must be a trusted host-controlled native launcher, bound to the
actual execution, that enforces the requested filesystem policy and controls
process creation and every tool available to that process. Its identity,
platform support and enforcement must be independently verified before it is
registered. An adapter's capability report or a synthetic backend cannot
establish those facts. Until such a backend is integrated, strict always fails
before execution, regardless of claims supplied by an adapter.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping


class CapabilityError(RuntimeError):
    """Isolation requirements cannot be safely fulfilled.

    ``code`` is a stable, non-sensitive reason suitable for reporting to a
    caller. The exception does not include adapter-supplied values.
    """

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class RuntimeCapabilities:
    """Adapter's explicit ability to use the SDK-controlled file tools.

    This report is a necessary compatibility declaration, not evidence of OS
    isolation. Unrecognized keys and versions are rejected.
    """

    sdk_file_tools: bool
    schema_version: int = 1

    def __post_init__(self):
        if type(self.sdk_file_tools) is not bool or type(self.schema_version) is not int or self.schema_version != 1:
            raise CapabilityError("invalid_runtime_capabilities")

    @classmethod
    def from_mapping(cls, report: Mapping) -> RuntimeCapabilities:
        if not isinstance(report, Mapping) or set(report) != {"schema_version", "sdk_file_tools"}:
            raise CapabilityError("invalid_runtime_capabilities")
        return cls(schema_version=report["schema_version"], sdk_file_tools=report["sdk_file_tools"])

    def to_mapping(self) -> dict:
        return {"schema_version": self.schema_version, "sdk_file_tools": self.sdk_file_tools}


@dataclass(frozen=True)
class IsolationRequirement:
    """Required file policy mode, either ``tools`` or ``strict``."""

    mode: str = "tools"

    def __post_init__(self):
        if type(self.mode) is not str or self.mode not in ("tools", "strict"):
            raise CapabilityError("invalid_isolation_requirement")


@dataclass(frozen=True)
class IsolationGrant:
    """Negotiated boundary; this release grants SDK file-tool mode only."""

    mode: str
    guarantee: str


def negotiate_isolation(requirement: IsolationRequirement, capabilities: RuntimeCapabilities) -> IsolationGrant:
    """Validate declarations before launching the actual runtime.

    Callers must fail the invocation on CapabilityError and must bind SDK file
    tools to the runtime using their normal authorization mechanism. A returned
    grant alone neither installs file tools nor constitutes process isolation.
    """
    if type(requirement) is not IsolationRequirement:
        raise CapabilityError("invalid_isolation_requirement")
    if type(capabilities) is not RuntimeCapabilities:
        raise CapabilityError("invalid_runtime_capabilities")
    if requirement.mode == "strict":
        raise CapabilityError("strict_backend_unavailable")
    if not capabilities.sdk_file_tools:
        raise CapabilityError("sdk_file_tools_unavailable")
    return IsolationGrant(mode="tools", guarantee="sdk_file_tools_only")
