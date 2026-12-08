"""Pure Python callable/coroutine AgentRuntimeAdapter (first-class runtime & contract test stub)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
import inspect
from typing import Any

from ..agents.ports import HostExecutionPort, RuntimeCapabilities, RuntimeRequest, RuntimeResult
from ..agents.preflight import DiagnosticItem


def _run_sync(awaitable: Any) -> Any:
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(awaitable)
    finally:
        loop.close()


class CallableAgentAdapter:
    """Wrap a Python function/coroutine or `{role_name: callable}` map as an `AgentRuntimeAdapter`."""

    def __init__(
        self,
        handlers: Callable[..., Any] | Mapping[str, Callable[..., Any]],
        *,
        supports_sessions: bool = True,
    ) -> None:
        self._handlers = handlers
        self._supports_sessions = supports_sessions

    def capabilities(self) -> RuntimeCapabilities:
        return RuntimeCapabilities(
            runtime_name="callable",
            supports_sessions=self._supports_sessions,
            supports_cancel_grace=False,
            metering_mode="host",
            needs_process_guard=False,
            supports_shell=False,
            supports_tools=True,
        )

    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[DiagnosticItem]:
        if isinstance(self._handlers, Mapping) and role not in self._handlers:
            return [
                DiagnosticItem(
                    code="CALLABLE_HANDLER_MISSING",
                    severity="error",
                    message=f"no callable handler registered for role {role!r}",
                    path=f"agents.{role}.runtime",
                )
            ]
        return []

    def execute(self, request: RuntimeRequest, host_port: HostExecutionPort) -> RuntimeResult:
        if callable(self._handlers):
            fn = self._handlers
        elif isinstance(self._handlers, Mapping):
            fn = self._handlers[request.agent]
        else:
            raise TypeError("CallableAgentAdapter requires a callable or mapping of callables")

        res = fn(request, host_port)
        if inspect.isawaitable(res):
            res = _run_sync(res)
        if isinstance(res, RuntimeResult):
            return res
        return RuntimeResult(output=res, session_id=request.session_id)


__all__ = ["CallableAgentAdapter"]
