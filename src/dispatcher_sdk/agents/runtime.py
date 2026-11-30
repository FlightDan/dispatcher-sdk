"""Runtime-neutral agent execution contracts."""
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


@dataclass(frozen=True)
class RuntimeRequest:
    invocation_id: str
    agent: str
    config: dict
    prompt: str
    input: Any
    workspace: Path
    state_dir: Path
    session_id: str | None
    deadline: float


@dataclass
class RuntimeResult:
    output: Any
    session_id: str | None
    metadata: dict = field(default_factory=dict)


class RuntimeContext(Protocol):
    """Cooperative ownership contract for an invocation's adapter.

    Register every resource before acquiring or starting its effects; use an
    inert registered owner if construction itself can acquire resources. A
    registered resource's ``cleanup_complete`` must be exactly True only once
    cleanup is terminal, and must remain True thereafter without new effects.
    Registration does not transfer close ownership: the adapter is responsible
    for closing its resources in the correct order. The host waits for their
    cleanup evidence and may time out while that evidence is unavailable.
    Register every producer and child worker before starting it; producers
    register their children before exiting. Supported worker proof requires an
    exact standard ``threading.Thread`` (not a subclass) and a successful join
    of that owner. Unconfirmed startup or cleanup remains unknown.

    Registration may be rejected once invocation ownership is sealed. On
    rejection the adapter must not start the worker or acquire/use the resource.
    Unregistered producers and adapters that do not follow this contract cannot
    receive a quiescence or safe-retry guarantee.
    """
    tool_endpoint: str | None
    tool_token: str | None

    def cancelled(self) -> bool: ...
    def charge_turn(self) -> None: ...
    def bind_session(self, session_id: str) -> None: ...
    def register_resource(self, resource: Any) -> None: ...
    def register_worker(self, worker: Any) -> None: ...
    def prepare_native(self) -> dict: ...
    def authorize_native(self, operation_id: str) -> None: ...
    def abort_native_prelaunch(self, operation_id: str) -> dict: ...
    def complete_native(self, operation_id: str) -> dict: ...


class RuntimeAdapter(Protocol):
    def capabilities(self) -> dict: ...
    def execute(self, request: RuntimeRequest, context: RuntimeContext) -> RuntimeResult: ...
