"""Single-engine agent mounting onto an outer Orchestrator or Dispatcher."""

from __future__ import annotations

import os
from pathlib import Path
import threading
import time
from typing import Any, Mapping

from ..execution_kernel._registry import sdk_handler
from ..orchestrator.contracts import identifier
from ..orchestrator.convenience import _UNSET
from .application import _HOSTS, _HOSTS_LOCK, _TERMINAL, AgentApp, AgentExecutionError, Invocation
from .spec import ApplicationSpec


def _drive_controller(app: Any, execution_id: str) -> None:
    try:
        app.runtime.run_once(execution_id=execution_id)
    except Exception:
        pass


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
    last_recover = 0.0
    queued_since: dict[str, float] = {}
    controller_thread: threading.Thread | None = None
    controller_started_for: str | None = None
    hostless = getattr(app, "_shared_runtime_host", None) is None
    cond = getattr(app, "_invocation_wakeup", None)
    try:
        while True:
            seq = None
            if cond is not None:
                with cond:
                    seq = getattr(app, "_invocation_seq", 0)
            if hostless:
                try:
                    app._pump()
                    app.orchestrator.flush()
                except Exception:
                    pass
            inv = app.store.get(invocation.invocation_id)
            if inv["state"] in _TERMINAL:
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
            expired = deadline_at is not None and time.time() >= deadline_at
            runtime = app.runtime
            shared_host = getattr(app, "_shared_runtime_host", None)
            host_stopping = bool(
                getattr(runtime, "_closed", False)
                or getattr(getattr(runtime, "_stop_requested", None), "is_set", lambda: False)()
                or getattr(getattr(runtime, "_stop_event", None), "is_set", lambda: False)()
                or (
                    shared_host is not None
                    and getattr(getattr(shared_host, "_stop_event", None), "is_set", lambda: False)()
                )
            )
            outer_cancelled = False
            if not expired:
                lease = getattr(context, "lease", None)
                if lease is not None and not host_stopping:
                    outer_cancelled = bool(context.is_cancelled_or_expired_readonly())
                elif lease is not None:
                    try:
                        snap = runtime.kernel.get(lease.execution_id)
                        if snap.state in {"cancelling", "cancelled"}:
                            outer_cancelled = True
                    except Exception:
                        pass
            if expired or outer_cancelled:
                try:
                    invocation.cancel()
                except Exception:
                    pass
                raise RuntimeError(f"mounted agent task {inv['invocation_id']} cancelled")
            if host_stopping:
                raise RuntimeError(f"mounted agent task {inv['invocation_id']} interrupted by host shutdown")
            now_m = time.monotonic()
            if context.activity is not None and now_m - last_heartbeat >= 2.0:
                try:
                    context.activity.heartbeat()
                except Exception:
                    pass
                last_heartbeat = now_m
            if app.coordination.enabled(inv["run_id"]):
                ctrl = app.store.controller(inv["run_id"])
                ctrl_cmd = None if ctrl is None else ctrl.get("command")
                ctrl_exec_id = None if not isinstance(ctrl_cmd, dict) else ctrl_cmd.get("execution_id")
                if (
                    ctrl_exec_id
                    and controller_started_for != ctrl_exec_id
                    and (controller_thread is None or not controller_thread.is_alive())
                ):
                    try:
                        ctrl_snap = runtime.kernel.get(ctrl_exec_id)
                        if ctrl_snap.state == "queued":
                            controller_started_for = ctrl_exec_id
                            controller_thread = threading.Thread(
                                target=_drive_controller,
                                args=(app, ctrl_exec_id),
                                daemon=True,
                            )
                            controller_thread.start()
                    except Exception:
                        pass
            try:
                run_rows = app.store.run_rows(inv["run_id"])
            except Exception:
                run_rows = (inv,)
            progressed = False
            needs_reconcile = False
            needs_flush = False
            needs_recover = False
            for row in run_rows:
                if row.get("state") in _TERMINAL:
                    continue
                cmd = row.get("command")
                exec_id = None if not isinstance(cmd, dict) else cmd.get("execution_id")
                if not exec_id:
                    continue
                try:
                    snap = runtime.kernel.get(exec_id)
                except Exception:
                    snap = None
                if snap is None:
                    needs_flush = True
                elif snap.state == "queued":
                    host_saturated = (
                        hostless
                        or shared_host is None
                        or len(getattr(shared_host, "_futures", ()))
                        >= int(getattr(shared_host, "worker_count", 0) or 0)
                        or (now_m - queued_since.setdefault(exec_id, now_m))
                        >= (0.5 if os.name == "nt" else 0.15)
                    )
                    if host_saturated:
                        try:
                            if runtime.run_once(execution_id=exec_id) is not None:
                                progressed = True
                        except Exception:
                            pass
                    elif shared_host is not None:
                        shared_host.wake(inv["run_id"])
                elif snap.result is not None or snap.state in {"cancelled", "recovery_required"}:
                    queued_since.pop(exec_id, None)
                    needs_reconcile = True
                elif snap.state == "running" and snap.result is None:
                    queued_since.pop(exec_id, None)
                    needs_recover = True
            recover_interval = 1.0 if os.name == "nt" else 0.5
            if needs_recover and time.monotonic() - last_recover >= recover_interval:
                last_recover = time.monotonic()
                try:
                    runtime.recover_completions(
                        timeout_seconds=1.0 if os.name == "nt" else 0.25,
                        _exclude_inflight=True,
                    )
                except Exception:
                    pass
            if not hostless and needs_flush:
                try:
                    app.orchestrator.flush()
                except Exception:
                    pass
            if hostless:
                try:
                    app.orchestrator.sync()
                    app._pump()
                except Exception:
                    pass
            elif progressed:
                try:
                    app._reconcile_one(invocation.invocation_id)
                    shared_host = getattr(app, "_shared_runtime_host", None)
                    if shared_host is not None:
                        shared_host.wake(inv["run_id"])
                except Exception:
                    pass
                continue
            elif (
                inv.get("command") is None
                or inv.get("state") in {"accepted", "staged", "admission_pending"}
                or needs_reconcile
            ):
                try:
                    app._reconcile_one(invocation.invocation_id)
                except Exception:
                    pass
            wait_for = 0.01 if hostless or progressed else (0.1 if os.name == "nt" else 0.03)
            if cond is not None and not hostless and not progressed:
                with cond:
                    if getattr(app, "_invocation_seq", 0) == seq:
                        cond.wait(wait_for)
            else:
                time.sleep(wait_for)
    finally:
        if controller_thread is not None and controller_thread.is_alive():
            controller_thread.join(timeout=1.0)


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
        try:
            app_workers = app_spec.to_dict()["defaults"]["concurrency"]["application"]
            host_workers = int(getattr(runtime_host, "worker_count", 0) or 0)
            self.runtime.register_handlers(
                {"agent_task": _execute_agent_task},
                min_thread_workers=max(64, app_workers * 2 + 32, host_workers * 2 + app_workers + 16),
                min_child_capacity=max(64, app_workers * 2 + 32),
            )
            if runtime_host is not None and getattr(runtime_host, "_state", None) == "running":
                self.app.start()
        except BaseException:
            self.app.close()
            raise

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
