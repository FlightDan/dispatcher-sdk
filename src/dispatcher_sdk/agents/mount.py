"""Single-engine agent mounting onto an outer Orchestrator or Dispatcher."""

from __future__ import annotations

from pathlib import Path
import time
from typing import Any, Mapping

from ..execution_kernel._registry import sdk_handler
from ..orchestrator.contracts import identifier
from ..orchestrator.convenience import _UNSET
from .application import _HOSTS, _HOSTS_LOCK, _TERMINAL, AgentApp, AgentExecutionError, Invocation
from .spec import ApplicationSpec


@sdk_handler(isolation="thread", revision="dispatcher-agents-0.8.0-task-bridge1")
def _execute_agent_task(payload: dict[str, Any], context: Any) -> dict[str, Any]:
    """Run one outer Orchestrator DAG node through a mounted AgentApp."""
    with _HOSTS_LOCK:
        app = _HOSTS.get(payload["host_key"])
    if app is None:
        raise RuntimeError("mounted agent host is unavailable")
    if not app._started:
        app.start()
    invocation = app.invoke(
        payload["agent"],
        payload.get("input"),
        request_id=payload["request_id"],
        session_key=payload.get("session_key"),
        resume_from=payload.get("resume_from"),
    )
    deadline_at = context.command.deadline_at
    last_heartbeat = 0.0
    settled = False
    try:
        while True:
            inv = app.store.get(invocation.invocation_id)
            if inv["state"] in _TERMINAL:
                settled = True
                if inv["state"] == "succeeded":
                    result_val = (inv.get("result") or {}).get("value") or {}
                    return {
                        "invocation_id": inv["invocation_id"],
                        "run_id": inv["run_id"],
                        "agent": inv["agent"],
                        "state": inv["state"],
                        "output": result_val.get("output"),
                        "artifacts": app.store.artifacts(inv["invocation_id"]),
                    }
                raise AgentExecutionError(inv)
            if context.is_cancelled_or_expired_readonly() or (
                deadline_at is not None and time.time() >= deadline_at
            ):
                try:
                    invocation.cancel()
                except Exception:
                    pass
                raise RuntimeError(f"mounted agent task {inv['invocation_id']} cancelled")
            now_m = time.monotonic()
            if context.activity is not None and now_m - last_heartbeat >= 0.2:
                try:
                    context.activity.heartbeat()
                except Exception:
                    pass
                last_heartbeat = now_m
            time.sleep(0.02)
    except BaseException:
        if not settled:
            try:
                invocation.cancel()
            except Exception:
                pass
        raise


class MountedAgents:
    """AgentApp lifecycle mounted onto an outer Orchestrator/RuntimeHost without a second engine."""

    def __init__(
        self,
        spec: ApplicationSpec | Mapping[str, Any],
        *,
        orchestrator: Any,
        runtime_host: Any = None,
        state_dir: str | Path | None = None,
        adapter: Any = None,
        base_dir: str | Path | None = None,
        validators: Any = None,
        shared_roots: Any = None,
        workspace_roots: Any = None,
        workspace_registry: Any = None,
        on_close: Any = None,
    ) -> None:
        app_spec = spec if isinstance(spec, ApplicationSpec) else ApplicationSpec.from_mapping(spec)
        target_dir = (
            Path(orchestrator.db_path).parent / "agents"
            if state_dir is None
            else Path(state_dir)
        )
        self.orchestrator = orchestrator
        self.runtime_host = runtime_host
        self._on_close = on_close
        self.app = AgentApp(
            app_spec,
            state_dir=target_dir,
            adapter=adapter,
            base_dir=base_dir,
            validators=validators,
            shared_roots=shared_roots,
            workspace_roots=workspace_roots,
            workspace_registry=workspace_registry,
            orchestrator=orchestrator,
            runtime_host=runtime_host,
        )
        self.runtime.register_handlers(
            {"agent_task": _execute_agent_task},
            min_thread_workers=max(64, app_spec.to_dict()["defaults"]["concurrency"]["application"] + 16),
            min_child_capacity=max(64, app_spec.to_dict()["defaults"]["concurrency"]["application"] + 16),
        )
        if runtime_host is not None and getattr(runtime_host, "_state", None) == "running":
            self.app.start()

    @property
    def runtime(self) -> Any:
        return self.orchestrator.runtime

    @property
    def state_dir(self) -> Path:
        return self.app.state_dir

    @property
    def store(self) -> Any:
        return self.app.store

    def start(self) -> MountedAgents:
        self.app.start()
        return self

    def agent(self, name: str):
        return self.app.agent(name)

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self.app, name)

    def invoke(
        self,
        name: str,
        input: Any = None,
        *,
        request_id: str | None = None,
        session_key: str | None = None,
        resume_from: str | None = None,
    ) -> Invocation:
        return self.app.invoke(
            name,
            input,
            request_id=request_id,
            session_key=session_key,
            resume_from=resume_from,
        )

    def update_config(self, spec: ApplicationSpec | Mapping[str, Any]) -> str:
        app_spec = spec if isinstance(spec, ApplicationSpec) else ApplicationSpec.from_mapping(spec)
        return self.app.update_config(app_spec)

    def submit_agent_task(
        self,
        run_id: str,
        task_id: str,
        *,
        agent: str,
        input: Any = None,
        request_id: str,
        expected_revision: int,
        timeout_seconds: float = 300.0,
        dependencies: list[str] | None = None,
        watch_target: Any = _UNSET,
        dispatch: bool = True,
        session_key: str | None = None,
        resume_from: str | None = None,
        expected_generation: int | None = None,
    ):
        """Submit an Agent task inside an outer Orchestrator DAG Run."""
        identifier(agent, "agent")
        self.app.spec.agent(agent)
        # Keep replay request_id deterministic so Orchestrator command replay sees identical payload.
        agent_req_id = f"mounted:{run_id}:{task_id}:{request_id}"
        payload = {
            "host_key": self.app.host_key,
            "agent": agent,
            "input": input,
            "request_id": agent_req_id,
            "session_key": session_key,
            "resume_from": resume_from,
        }
        snapshot = self.orchestrator.submit_task(
            run_id,
            task_id,
            request_id=request_id,
            expected_revision=expected_revision,
            handler_id="agent_task",
            payload=payload,
            timeout_seconds=timeout_seconds,
            dependencies=dependencies,
            watch_target=watch_target,
            dispatch=dispatch,
            expected_generation=expected_generation,
        )
        if self.runtime_host is not None:
            self.runtime_host.wake(run_id)
        return snapshot

    def close(self, timeout: float = 10.0) -> None:
        try:
            self.app.close(timeout=timeout)
        finally:
            if callable(self._on_close):
                self._on_close(self)

    def __enter__(self) -> MountedAgents:
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.close()


__all__ = ["MountedAgents"]
