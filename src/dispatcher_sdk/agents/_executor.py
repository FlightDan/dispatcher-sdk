"""Invocation execution runner for AgentApp: workspace locks, tool gateway, goal loop, and cleanup."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
from pathlib import Path
import shutil
import threading
import time
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa

from ..core.db import sdk_invocations
from ..core.errors import BudgetError, RecoveryRequiredError, digest
from ..core.machines import ReapState
from ..core.workspace_guard import WorkspaceLockHandle, acquire_workspace_lock
from ._execution_owner import invocation_execution_owner
from ._lifecycle import recover_invocation_intents
from ._runtime_support import (
    AgentExecutionError,
    HostPortImpl,
    _load_prompt_text,
    acquire_session_guard,
    mark_invocation_running,
)
from ._termination import TERMINAL_INVOCATION_STATES, child_cancel_invocation
from .files import FileTools
from .host_services import HostToolGateway, ScopedKnowledge
from .permissions import check_access
from .ports import RuntimeRequest

if TYPE_CHECKING:
    from .app import AgentApp


def _eval_goal_validator(fn: Callable[..., Any], output: Any, req: RuntimeRequest) -> tuple[bool, str | None]:
    try:
        verdict = fn(output, req)
    except TypeError:
        verdict = fn(output)
    if isinstance(verdict, tuple) and len(verdict) == 2:
        return bool(verdict[0]), None if verdict[1] is None else str(verdict[1])
    return bool(verdict), None


def _prepare_workspace(
    app: AgentApp, invocation_id: str, cfg: Mapping[str, Any], metadata: Mapping[str, Any] | None = None
) -> tuple[Path, list[Path], bool]:
    override_ws = (metadata or {}).get("workspace_path")
    if override_ws:
        p = Path(str(override_ws)).resolve()
        if not any(p == r or p.is_relative_to(r) for r in app.workspace_roots):
            raise PermissionError(f"invocation workspace {p} is outside host workspace_roots")
        return p, [p], False
    ws_cfg = cfg.get("workspace") or {}
    mode = ws_cfg.get("mode", "private")
    if mode == "persistent":
        p = Path(ws_cfg["path"]).resolve()
        if not any(p == r or p.is_relative_to(r) for r in app.workspace_roots):
            raise PermissionError(f"persistent workspace {p} is outside host workspace_roots")
        return p, [p], False
    if mode == "shared":
        shared_dirs = [Path(sp).resolve() for sp in (ws_cfg.get("shared") or ())]
        for sp in shared_dirs:
            if not any(sp == r or sp.is_relative_to(r) for r in app.workspace_roots):
                raise PermissionError(f"shared workspace {sp} is outside host workspace_roots")
        priv = app.state_dir / "workspaces" / invocation_id
        priv.mkdir(parents=True, exist_ok=True, mode=0o700)
        return priv, shared_dirs, True
    priv = app.state_dir / "workspaces" / invocation_id
    priv.mkdir(parents=True, exist_ok=True, mode=0o700)
    return priv, [], True


def execute_invocation(app: AgentApp, invocation_id: str) -> Any:
    """Execute one AgentApp invocation and keep ownership through cleanup."""
    with invocation_execution_owner(app.db, invocation_id):
        with app._lock:
            app._executing_invocations.add(invocation_id)
        try:
            return _execute_owned_invocation(app, invocation_id)
        finally:
            with app._lock:
                app._executing_invocations.discard(invocation_id)


def _execute_owned_invocation(app: AgentApp, invocation_id: str) -> Any:
    row = app.get_invocation(invocation_id)
    if row is None:
        raise KeyError(invocation_id)
    if row["state"] in TERMINAL_INVOCATION_STATES:
        return row["output"]
    if row["cancel_requested"] and row["state"] != "queued":
        raise RecoveryRequiredError("interrupted invocation has no confirmed cleanup receipt")
    if row["cancel_requested"]:
        app._set_invocation_terminal(
            invocation_id,
            state="cancelled",
            error={"type": "Cancelled", "message": "cancelled before start"},
        )
        return None
    blocked, _ = recover_invocation_intents(app, invocation_id, owns_execution=True)
    if blocked and app.reconciler is not None:
        from ._native_receipts import reconcile_invocation
        if reconcile_invocation(app, invocation_id, requeue=False):
            blocked = []
    if blocked:
        raise RecoveryRequiredError(
            f"invocation {invocation_id!r} has indeterminate external intent {blocked[0]!r}; manual resolution required",
            intent_key=blocked[0],
        )

    role = row["agent"]
    cfg = app._agents[role]
    input_data = row["input"]
    run_id = row["run_id"]
    deadline = float(row["deadline"])
    session_id = row["session_id"]
    metadata = row["metadata"]

    mem_res = (cfg.get("resources") or {}).get("memory", {}).get("reservation_bytes")
    ancestors = app._ancestor_ids(invocation_id)

    ws_locks: list[WorkspaceLockHandle] = []
    gateway: HostToolGateway | None = None
    cleanup_ws = False
    host_port: HostPortImpl | None = None
    term_state: str | None = None
    term_kwargs: dict[str, Any] = {}
    in_exc = False
    reap_state = "not_spawned"
    cleanup_exc: BaseException | None = None

    try:
        cancel_fn = lambda: app._is_invocation_cancelled(invocation_id)
        with acquire_session_guard(
            app,
            session_id or invocation_id,
            invocation_id=invocation_id,
            ancestors=ancestors,
            deadline=deadline,
            cancel_check=cancel_fn,
        ):
            app.admission.admit(
                invocation_id,
                role=role,
                reservation_bytes=mem_res,
                ancestor_ids=ancestors,
                timeout=max(0.1, deadline - time.time()),
                cancel_check=cancel_fn,
            )
            try:
                mark_invocation_running(app, invocation_id)
                ws_dir, lock_dirs, cleanup_ws = _prepare_workspace(app, invocation_id, cfg, metadata)
                for lock_dir in lock_dirs:
                    ws_locks.append(
                        acquire_workspace_lock(
                            lock_dir,
                            state_dir=app.state_dir,
                            invocation_id=invocation_id,
                            unrecovered_check=app._has_unrecovered_intent,
                            allowed_roots=app.workspace_roots or None,
                        )
                    )

                files_cfg = cfg.get("files") or {}
                file_tools = (
                    FileTools(
                        ws_dir,
                        files_cfg,
                        shared_roots=list(app.shared_roots),
                        writable_roots=list(app.workspace_roots),
                    )
                    if FileTools._supported() and files_cfg.get("mode", "tools") == "tools"
                    else None
                )
                k_policy = cfg.get("knowledge") or {"read": [], "write": []}
                scoped_k = ScopedKnowledge(app.knowledge, k_policy, lambda: not app._is_invocation_cancelled(invocation_id))
                artifacts_out: dict[str, Any] = {}

                def _pub_art(name: str, val: Any) -> dict[str, Any]:
                    artifacts_out[name] = val
                    return {"published": name}

                def _wait_child(
                    target_inv_id: str,
                    tout: float | None,
                    *,
                    is_own_child: bool = True,
                    cancel_on_timeout: bool = False,
                ) -> Any:
                    app.admission.register_wait(invocation_id, target_inv_id)
                    app.admission.release_slot(invocation_id)
                    wait_failed = False
                    eff_dl = min(deadline, time.time() + float(tout)) if tout is not None else deadline
                    try:
                        while True:
                            if app._is_invocation_cancelled(invocation_id):
                                if is_own_child:
                                    app.cancel(target_inv_id)
                                raise RuntimeError("invocation cancelled")
                            rem = eff_dl - time.time()
                            if rem <= 0:
                                if cancel_on_timeout and is_own_child:
                                    app.terminate(
                                        invocation_id=target_inv_id,
                                        reason="wait_timeout",
                                        wait=True,
                                        timeout=2.0,
                                    )
                                raise TimeoutError(f"timed out waiting for invocation {target_inv_id!r}")
                            try:
                                return app.wait(target_inv_id, timeout=min(0.05, rem), cancel_on_timeout=False)
                            except TimeoutError:
                                continue
                    except BaseException:
                        wait_failed = True
                        raise
                    finally:
                        app.admission.clear_wait(invocation_id, target_inv_id)
                        if not (wait_failed and app._is_invocation_cancelled(invocation_id)):
                            if wait_failed and time.time() >= deadline:
                                try:
                                    app.admission.acquire_slot(
                                        invocation_id,
                                        role=role,
                                        timeout=0.05,
                                        cancel_check=cancel_fn,
                                    )
                                except BudgetError:
                                    pass
                            else:
                                app.admission.acquire_slot(
                                    invocation_id,
                                    role=role,
                                    timeout=max(0.5, deadline - time.time()),
                                    cancel_check=cancel_fn,
                                )

                def _child_call(target: str, inp: Any, req_id: str | None, tout: float | None) -> Any:
                    child_req = req_id or f"auto:{digest([invocation_id, target, inp])[:16]}"
                    inv = app.invoke(
                        target,
                        inp,
                        request_id=child_req,
                        caller_agent=role,
                        parent_invocation_id=invocation_id,
                        root_run_id=run_id,
                        timeout=tout,
                    )
                    actual_child = app.get_invocation(inv.invocation_id)
                    is_own = bool(actual_child is not None and actual_child.get("parent_invocation_id") == invocation_id)
                    return _wait_child(inv.invocation_id, tout, is_own_child=is_own, cancel_on_timeout=True)

                def _child_send(target: str, inp: Any, req_id: str | None) -> str:
                    child_req = req_id or f"auto:{digest([invocation_id, target, inp])[:16]}"
                    inv = app.send(
                        target,
                        inp,
                        request_id=child_req,
                        caller_agent=role,
                        parent_invocation_id=invocation_id,
                        root_run_id=run_id,
                    )
                    return inv.invocation_id

                def _child_wait(target_inv_id: str, tout: float | None) -> Any:
                    app.permissions.assert_allowed(role)
                    target_row = app.get_invocation(target_inv_id)
                    if target_row is None:
                        raise KeyError(target_inv_id)
                    target_agent = str(target_row["agent"])
                    target_cfg = app._agents.get(target_agent)
                    if target_cfg is None:
                        raise PermissionError(f"unknown target agent {target_agent!r}")
                    is_own_child = target_row.get("parent_invocation_id") == invocation_id
                    if is_own_child or target_inv_id == invocation_id:
                        access_cfg = target_cfg.get("access", {})
                        if not any(
                            "*" in access_cfg.get(act, ()) or role in access_cfg.get(act, ())
                            for act in ("invoke", "send", "read_artifacts")
                        ):
                            raise PermissionError(
                                f"agent {role!r} lacks access permission to wait on {target_agent!r}"
                            )
                    else:
                        check_access(
                            target_cfg,
                            action="read_artifacts",
                            caller_agent=role,
                            target_agent=target_agent,
                        )
                    return _wait_child(target_inv_id, tout, is_own_child=is_own_child)

                def _child_cancel(target_inv_id: str) -> dict[str, Any]:
                    return child_cancel_invocation(
                        app,
                        role=role,
                        caller_invocation_id=invocation_id,
                        target_invocation_id=target_inv_id,
                    )

                ephem_meta = metadata.get("_sdk_internal_ephemeral") if isinstance(metadata, Mapping) else None
                ephem_declared = (
                    ephem_meta.get("declared_artifacts") or {}
                    if isinstance(ephem_meta, Mapping)
                    else {}
                )
                merged_declared = {**((cfg.get("output") or {}).get("declared") or {}), **ephem_declared}
                all_custom = getattr(app, "_custom_tools", None) or {}
                enabled_names = metadata.get("enabled_tools")
                if enabled_names is not None:
                    allowed_custom = {str(n): all_custom[str(n)] for n in enabled_names if str(n) in all_custom}
                else:
                    allowed_custom = dict(all_custom)
                custom_tool_specs = [
                    {
                        "name": k,
                        "description": str(v.get("description") or k),
                        "parameters": dict(v.get("parameters") or {"type": "object"}),
                    }
                    for k, v in allowed_custom.items()
                ]
                gateway = HostToolGateway(
                    invocation_id=invocation_id,
                    agent=role,
                    run_id=run_id,
                    file_tools=file_tools,
                    scoped_knowledge=scoped_k,
                    declared_artifacts=merged_declared,
                    on_publish_artifact=_pub_art,
                    on_agent_call=_child_call,
                    on_agent_send=_child_send,
                    on_agent_wait=_child_wait,
                    on_agent_cancel=_child_cancel,
                    context_payload={
                        **(metadata.get("decision_context") or {}),
                        "invocation_id": invocation_id,
                        "agent": role,
                        "run_id": run_id,
                        "session_id": session_id,
                        "workspace": str(ws_dir),
                    },
                    custom_tools=allowed_custom,
                    active_check=lambda: not app._is_invocation_cancelled(invocation_id),
                )
                adapter = app._adapter_for(role)
                if adapter.capabilities().needs_process_guard and str((cfg.get("runtime") or {}).get("name")) != "bash":
                    gateway.start_http()

                cancel_ev = app._cancel_events.setdefault(invocation_id, threading.Event())
                host_port = HostPortImpl(
                    app=app,
                    invocation_id=invocation_id,
                    agent=role,
                    run_id=run_id,
                    workspace=ws_dir,
                    budget_scope_id=invocation_id,
                    gateway=gateway,
                    cancel_event=cancel_ev,
                    deadline=deadline,
                    published_artifacts=artifacts_out,
                )

                comp_cfg = cfg.get("completion") or {}
                comp_mode = comp_cfg.get("mode", "response")
                validator_name = comp_cfg.get("validator")
                validator_fn = app._validators.get(validator_name) if validator_name else None
                prompt_text = _load_prompt_text(app.base_dir, cfg)
                goal_round = 0
                goal_feedback: str | None = None

                while True:
                    if app._is_invocation_cancelled(invocation_id):
                        raise RuntimeError("invocation cancelled")
                    if time.time() >= deadline:
                        raise TimeoutError("invocation budget deadline exceeded")
                    req_meta = dict(metadata)
                    req_meta["goal_round"] = goal_round
                    host_port._goal_round = goal_round
                    if goal_feedback is not None:
                        req_meta["goal_feedback"] = goal_feedback
                    if cfg.get("access", {}).get("invoke") or cfg.get("access", {}).get("send") or cfg.get("access", {}).get("cancel"):
                        req_meta["allow_coordination"] = True
                    if custom_tool_specs and "custom_tool_specs" not in req_meta:
                        req_meta["custom_tool_specs"] = custom_tool_specs

                    req = RuntimeRequest(
                        invocation_id=invocation_id,
                        agent=role,
                        config=cfg,
                        prompt=prompt_text,
                        input=input_data,
                        workspace=ws_dir,
                        state_dir=app.state_dir,
                        session_id=session_id,
                        deadline=deadline,
                        metadata=req_meta,
                    )
                    res = adapter.execute(req, host_port)
                    session_id = res.session_id or session_id
                    if comp_mode != "goal":
                        break
                    if validator_fn is None:
                        raise AgentExecutionError(
                            f"goal validator {validator_name!r} is not registered", invocation_id=invocation_id
                        )
                    ok, fb = _eval_goal_validator(validator_fn, res.output, req)
                    if ok:
                        break
                    if app._is_invocation_cancelled(invocation_id):
                        raise RuntimeError("invocation cancelled")
                    if time.time() >= deadline:
                        raise TimeoutError("invocation budget deadline exceeded")
                    goal_feedback = fb or "Output failed host goal validation."
                    goal_round += 1
            finally:
                if host_port is not None:
                    reap_state = host_port.last_reap_state
                    host_port.close()
                    host_port = None
                if gateway is not None:
                    gateway.close()
                    gateway = None
                lock_reap_inner: ReapState = "reaped" if reap_state in ("not_spawned", "reaped") else "unknown_orphan"
                for ws_lock in reversed(ws_locks):
                    try:
                        ws_lock.release(reap_state=lock_reap_inner)
                    except BaseException as exc:
                        if cleanup_exc is None:
                            cleanup_exc = exc
                ws_locks.clear()
                if cleanup_ws:
                    shutil.rmtree(app.state_dir / "workspaces" / invocation_id, ignore_errors=True)
                    cleanup_ws = False
                app.admission.release_slot(invocation_id)
                app.admission.release_memory(invocation_id)

        if app._is_invocation_cancelled(invocation_id):
            raise RuntimeError("invocation cancelled")
        if time.time() >= deadline:
            raise TimeoutError("invocation budget deadline exceeded")

        term_state = "succeeded"
        merged_meta = dict(metadata or {})
        if res.metadata:
            merged_meta.update(res.metadata)
        term_kwargs = {
            "output": res.output,
            "artifacts": artifacts_out,
            "session_id": session_id,
            "metadata": merged_meta,
        }
        return res.output
    except RecoveryRequiredError as exc:
        in_exc = True
        term_state = "recovery_required"
        err_doc: dict[str, Any] = {"type": type(exc).__name__, "message": str(exc)}
        if exc.intent_key:
            err_doc["intent_key"] = exc.intent_key
        term_kwargs = {"error": err_doc}
        raise
    except BaseException as exc:
        in_exc = True
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        term_state = (
            "cancelled"
            if (app._is_invocation_cancelled(invocation_id) or "Cancelled" in type(exc).__name__)
            else "failed"
        )
        err_doc_exc: dict[str, Any] = {"type": type(exc).__name__, "message": str(exc)}
        for attr in ("error_type", "code", "dirty_paths", "details"):
            val = getattr(exc, attr, None)
            if val:
                err_doc_exc[attr] = [str(p) for p in val] if attr == "dirty_paths" else (json.loads(json.dumps(dict(val), ensure_ascii=False, default=str)) if isinstance(val, Mapping) else val)
        term_kwargs = {"error": err_doc_exc}
        raise
    finally:
        if host_port is not None:
            reap_state = host_port.last_reap_state
            host_port.close()
        if gateway is not None:
            gateway.close()
        lock_reap: ReapState = "reaped" if reap_state in ("not_spawned", "reaped") else "unknown_orphan"
        for ws_lock in reversed(ws_locks):
            try:
                ws_lock.release(reap_state=lock_reap)
            except BaseException as exc:
                if cleanup_exc is None:
                    cleanup_exc = exc
        if cleanup_ws:
            shutil.rmtree(app.state_dir / "workspaces" / invocation_id, ignore_errors=True)
        app.admission.release_slot(invocation_id)
        app.admission.release_memory(invocation_id)
        if lock_reap == "unknown_orphan" and term_state == "cancelled":
            term_state = "recovery_required"
            term_kwargs = {"error": {"type": "InvocationCleanupPending", "message": f"process cleanup unconfirmed ({reap_state})",
                                     "cause": term_kwargs.get("error")}}
        if cleanup_exc is not None and term_state == "succeeded":
            term_state = "failed"
            term_kwargs = {"error": {"type": type(cleanup_exc).__name__, "message": str(cleanup_exc)}}
        if term_state is not None and term_state != "recovery_required":
            blocked, _ = recover_invocation_intents(app, invocation_id, owns_execution=True)
            if blocked:
                first_ik = blocked[0]
                prev_msg = str((term_kwargs.get("error") or {}).get("message") or f"intent {first_ik!r} requires recovery")
                term_state = "recovery_required"
                term_kwargs = {
                    "error": {"type": "RecoveryRequiredError", "message": prev_msg, "intent_key": first_ik}
                }
        if term_state is not None:
            app._set_invocation_terminal(invocation_id, state=term_state, **term_kwargs)
        if cleanup_exc is not None and not in_exc:
            raise cleanup_exc


__all__ = ["execute_invocation"]
