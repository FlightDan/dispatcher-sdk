"""Symmetric bidirectional adapter & host execution ports (zero runtime-specific coupling)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol

from ..core.process_guard import ExecResult


@dataclass(frozen=True, slots=True)
class RuntimeCapabilities:
    """Declarative capability matrix advertised by an `AgentRuntimeAdapter`."""

    runtime_name: str
    supports_sessions: bool = True
    supports_cancel_grace: bool = False
    metering_mode: Literal["host", "proxy", "self"] = "host"
    needs_process_guard: bool = True
    supports_shell: bool = True
    supports_tools: bool = True
    technical_retries: str = "verified_prelaunch"


@dataclass(frozen=True, slots=True)
class RuntimeRequest:
    """Normalized execution request handed across `AgentRuntimeAdapter.execute`."""

    invocation_id: str
    agent: str
    config: dict[str, Any]
    prompt: str
    input: Any
    workspace: Path
    state_dir: Path
    session_id: str | None
    deadline: float
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class RuntimeResult:
    """Normalized result returned by any `AgentRuntimeAdapter`."""

    output: Any
    session_id: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class HostExecutionPort(Protocol):
    """Upward host port exposed symmetrically to embedded and external runtime adapters."""

    @property
    def tool_endpoint(self) -> str | None: ...
    @property
    def tool_token(self) -> str | None: ...
    @property
    def proxy_endpoint(self) -> str | None: ...
    @property
    def proxy_token(self) -> str | None: ...

    def cancelled(self) -> bool: ...
    def charge_turn(
        self,
        *,
        tokens: int = 0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        reasoning_tokens: int = 0,
    ) -> None: ...
    def open_llm_proxy(self, upstream_base_url: str, *, api_key: str | None = None) -> str: ...
    def bind_session(self, session_id: str) -> None: ...
    def resource_meter(self, *, context_tokens: int | None = None, context_limit: int | None = None) -> str: ...
    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]: ...
    def exec_supervised(
        self,
        cmd: str | Sequence[str],
        *,
        cwd: Path | None = None,
        timeout: float | None = None,
        env: Mapping[str, str] | None = None,
        shell: bool = False,
    ) -> ExecResult: ...
    def prepare_native(self, step_key: str = "native_exec") -> dict[str, Any]: ...
    def replay_native(self, intent_key: str) -> RuntimeResult | None: ...
    def authorize_native(self, intent_key: str) -> None: ...
    def abort_native_prelaunch(self, intent_key: str, *, prelaunch_proven: bool = True) -> None: ...
    def complete_native(self, intent_key: str, result: Any = None) -> None: ...
    def record_reap_state(self, state: str) -> None: ...
    def emit_telemetry(self, phase: str, details: dict[str, Any] | None = None) -> None: ...


class AgentRuntimeAdapter(Protocol):
    """Downward runtime port implemented by embedded `BashHarness` and pluggable outer adapters."""

    def capabilities(self) -> RuntimeCapabilities: ...
    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[Any]: ...
    def execute(self, request: RuntimeRequest, host_port: HostExecutionPort) -> RuntimeResult: ...


__all__ = [
    "AgentRuntimeAdapter",
    "HostExecutionPort",
    "RuntimeCapabilities",
    "RuntimeRequest",
    "RuntimeResult",
]
