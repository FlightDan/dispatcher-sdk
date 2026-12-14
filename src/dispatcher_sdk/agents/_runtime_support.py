"""HostExecutionPort concrete implementation and Invocation/AgentRun handles for AgentApp."""

from __future__ import annotations

from ..recovery import Reconciler

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa

from ..core.budget import BudgetLedger
from ..core.db import sdk_intents, sdk_invocations
from ..core.errors import AdapterError, RecoveryRequiredError
from . import _native_receipts
from .ports import RuntimeResult
from ..core.machines import MonotonicFence
from ..core.process_guard import ExecResult, run_supervised_subprocess
from .host_services import HostToolGateway, MeteredModelProxy, unpack_invocation_output

if TYPE_CHECKING:
    from .app import AgentApp
    from .model_client import ModelClient
    from .ports import AgentRuntimeAdapter


class HostPortImpl:
    """Concrete upward HostExecutionPort bridging runtime adapters to DBOS/Budget/Guard/Tools."""

    def __init__(
        self,
        *,
        app: AgentApp,
        invocation_id: str,
        agent: str,
        run_id: str,
        workspace: Path,
        budget_scope_id: str,
        gateway: HostToolGateway,
        cancel_event: threading.Event,
        deadline: float,
        proxy: MeteredModelProxy | None = None,
        published_artifacts: dict[str, Any] | None = None,
    ) -> None:
        self._app = app
        self._invocation_id = invocation_id
        self._agent = agent
        self._run_id = run_id
        self._workspace = workspace
        self._budget_scope_id = budget_scope_id
        self._gateway = gateway
        self._cancel_event = cancel_event
        self._deadline = deadline
        self._proxy = proxy
        self._proxies: list[MeteredModelProxy] = [proxy] if proxy is not None else []
        self._fence = MonotonicFence(invocation_id, 1, 1)
        self.native_replayed = False
        self._goal_round: int = 0
        self._bound_session_id: str | None = None
        self._reap_lock = threading.Lock()
        self.last_reap_state: str = "not_spawned"
        self.telemetry: list[dict[str, Any]] = []
        self.published_artifacts: dict[str, Any] = published_artifacts if published_artifacts is not None else {}

    @property
    def tool_endpoint(self) -> str | None:
        return self._gateway.endpoint

    @property
    def tool_token(self) -> str | None:
        return self._gateway.token

    @property
    def proxy_endpoint(self) -> str | None:
        return None if self._proxy is None else self._proxy.endpoint

    @property
    def proxy_token(self) -> str | None:
        return None if self._proxy is None else self._proxy.token

    def cancelled(self) -> bool:
        if self._cancel_event.is_set():
            return True
        if self._app._is_invocation_cancelled(self._invocation_id):
            self._cancel_event.set()
            return True
        return False

    def charge_turn(
        self,
        *,
        tokens: int = 0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        reasoning_tokens: int = 0,
    ) -> None:
        has_actual_tokens = any(
            v > 0
            for v in (
                tokens,
                input_tokens,
                output_tokens,
                cache_creation_input_tokens,
                cache_read_input_tokens,
                reasoning_tokens,
            )
        )
        self._app.budget.charge(
            self._budget_scope_id,
            model_turns=1,
            tokens=tokens,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            reasoning_tokens=reasoning_tokens,
            record_actual_on_exceed=has_actual_tokens,
        )

    def open_llm_proxy(self, upstream_base_url: str, *, api_key: str | None = None) -> str:
        proxy = MeteredModelProxy(
            upstream_base_url=upstream_base_url,
            api_key=api_key,
            on_turn=self.charge_turn,
            active_check=lambda: not self.cancelled(),
        )
        endpoint = proxy.start()
        self._proxy = proxy
        self._proxies.append(proxy)
        return endpoint

    def close(self) -> None:
        for proxy in self._proxies:
            proxy.close()
        self._proxies.clear()
        self._proxy = None

    def bind_session(self, session_id: str) -> None:
        self._bound_session_id = session_id
        self._app._update_invocation_session(self._invocation_id, session_id)

    def resource_meter(self, *, context_tokens: int | None = None, context_limit: int | None = None) -> str:
        snap = self._app.budget.snapshot(self._budget_scope_id)
        return BudgetLedger.format_resource_meter(snap, context_tokens=context_tokens, context_limit=context_limit)

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return self._gateway.call_tool(name, arguments)

    def record_reap_state(self, state: str) -> None:
        with self._reap_lock:
            if self.last_reap_state not in ("not_spawned", "reaped"):
                return
            self.last_reap_state = state

    def exec_supervised(
        self,
        cmd: str | Sequence[str],
        *,
        cwd: Path | None = None,
        timeout: float | None = None,
        env: Mapping[str, str] | None = None,
        shell: bool = False,
    ) -> ExecResult:
        rem = max(0.05, self._deadline - time.time())
        effective_timeout = rem if timeout is None else min(float(timeout), rem)
        runner = getattr(self._app, "_exec_runner", None) or run_supervised_subprocess
        res = runner(
            cmd,
            cwd=cwd or self._workspace,
            timeout_seconds=effective_timeout,
            env=env,
            shell=shell,
            cancel_check=self.cancelled,
            receipt_dir=self._app.state_dir / "receipts",
        )
        self.record_reap_state(res.reap_state)
        return res

    def prepare_native(self, step_key: str = "native_exec") -> dict[str, Any]:
        scoped_step = (
            step_key
            if self._goal_round == 0 or step_key.endswith(f":r{self._goal_round}")
            else f"{step_key}:r{self._goal_round}"
        )
        intent_key = f"{self._invocation_id}:{scoped_step}"
        return {
            "intent_key": intent_key,
            "invocation_id": self._invocation_id,
            "attempt": self._fence.attempt,
            "fence": self._fence.fence,
            "receipt_dir": str(self._app.state_dir / "receipts"),
            "step_key": scoped_step,
        }

    def replay_native(self, intent_key: str) -> RuntimeResult | None:
        result = _native_receipts.replay_native(self._app.db, intent_key, self._run_id, self._app.reconciler, self.published_artifacts)
        self.native_replayed = result is not None
        return result

    def authorize_native(self, intent_key: str) -> None:
        step_key = intent_key.split(":", 1)[-1] if ":" in intent_key else "native_exec"
        prior = self._app.db.get_intent(intent_key)
        if prior and prior.state in ("not_launched", "retry_authorized") and prior.invocation_id == self._invocation_id:
            self._fence = MonotonicFence(self._invocation_id, prior.attempt, max(self._fence.fence, prior.fence))
        record = self._app.db.begin_intent(intent_key=intent_key, fence=self._fence, step_key=step_key)
        if record.state == "completed":
            raise RecoveryRequiredError("native operation has already completed", intent_key=intent_key)

    def abort_native_prelaunch(self, intent_key: str, *, prelaunch_proven: bool = True) -> None:
        self._app.db.abort_intent_prelaunch(intent_key, fence=self._fence, prelaunch_proven=prelaunch_proven)

    def complete_native(self, intent_key: str, result: Any = None) -> None:
        self._app.db.commit_intent(intent_key, fence=self._fence, result=_native_receipts.encode(self._app.state_dir, result, artifacts=self.published_artifacts))

    def emit_telemetry(self, phase: str, details: dict[str, Any] | None = None) -> None:
        self.telemetry.append({"phase": phase, "ts": time.time(), "details": dict(details or {})})


class AgentExecutionError(AdapterError):
    """Raised when an invocation fails, cancels, or hits recovery_required."""

    def __init__(
        self,
        message: str,
        *,
        completion_state: str = "failed",
        invocation_id: str | None = None,
        error_type: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        self.completion_state = completion_state
        self.invocation_id = invocation_id
        self.error_type = error_type
        super().__init__(
            message,
            code=completion_state,
            details=dict(details) if isinstance(details, Mapping) else None,
        )


@dataclass
class AgentRun:
    """Handle to a root invocation's run."""

    app: AgentApp
    run_id: str
    root_invocation_id: str

    def wait(
        self,
        timeout: float | None = None,
        *,
        cancel_on_timeout: bool = True,
        terminate_timeout: float | None = None,
    ) -> Any:
        return self.app.wait(
            self.root_invocation_id,
            timeout=timeout,
            cancel_on_timeout=cancel_on_timeout,
            terminate_timeout=terminate_timeout,
        )

    def cancel(self) -> dict[str, Any]:
        return self.app.terminate(run_id=self.run_id, wait=False)

    def terminate(self, *, reason: str = "terminated", wait: bool = True, timeout: float = 10.0) -> dict[str, Any]:
        return self.app.terminate(run_id=self.run_id, reason=reason, wait=wait, timeout=timeout)

    @property
    def invocations(self) -> list[Invocation]:
        return [
            Invocation(app=self.app, invocation_id=row["invocation_id"], request_id=row.get("request_id"), run_id=self.run_id)
            for row in self.app.list_invocations(run_id=self.run_id)
        ]

    @property
    def usage(self) -> dict[str, Any]:
        return self.app.budget.snapshot(self.root_invocation_id)["used"]


@dataclass
class Invocation:
    """Handle to an individual DBOS-backed Agent invocation."""

    app: AgentApp
    invocation_id: str
    request_id: str | None
    run_id: str

    @property
    def run(self) -> AgentRun:
        return AgentRun(app=self.app, run_id=self.run_id, root_invocation_id=self.invocation_id)

    @property
    def snapshot(self) -> dict[str, Any]:
        row = self.app.get_invocation(self.invocation_id)
        if row is None:
            raise KeyError(self.invocation_id)
        return row

    def wait(
        self,
        timeout: float | None = None,
        *,
        cancel_on_timeout: bool = True,
        terminate_timeout: float | None = None,
    ) -> Any:
        return self.app.wait(
            self.invocation_id,
            timeout=timeout,
            cancel_on_timeout=cancel_on_timeout,
            terminate_timeout=terminate_timeout,
        )

    def cancel(self, *, caller_agent: str | None = None) -> None:
        self.app.cancel(self.invocation_id, caller_agent=caller_agent)

    def terminate(self, *, reason: str = "terminated", wait: bool = True, timeout: float = 10.0) -> dict[str, Any]:
        return self.app.terminate(invocation_id=self.invocation_id, reason=reason, wait=wait, timeout=timeout)

    def read_artifacts(self, *, caller_agent: str | None = None) -> dict[str, Any]:
        return self.app.read_artifacts(self.invocation_id, caller_agent=caller_agent)


class AgentRoleHandle:
    """Callable attribute helper (`app.coder(...)`)."""

    def __init__(self, app: AgentApp, role: str) -> None:
        self._app = app
        self._role = role

    def __call__(
        self,
        input_data: Any = "",
        *,
        request_id: str | None = None,
        session_key: str | None = None,
        session_mode: str | None = None,
        resume_from: str | None = None,
        timeout: float | None = None,
    ) -> Invocation:
        return self._app.invoke(
            self._role,
            input_data,
            request_id=request_id,
            session_key=session_key,
            session_mode=session_mode,
            resume_from=resume_from,
            timeout=timeout,
        )


def _load_prompt_text(base_dir: Path, cfg: Mapping[str, Any]) -> str:
    parts: list[str] = []
    for key in ("soul", "prompt"):
        rel = cfg.get(key)
        if rel:
            p = Path(rel)
            if not p.is_absolute():
                p = (base_dir / p).resolve()
            if p.is_file():
                parts.append(p.read_text(encoding="utf-8"))
    inline = cfg.get("prompt_text")
    if isinstance(inline, str) and inline:
        parts.append(inline)
    return "\n\n".join(parts)


def has_unrecovered_intent(app: AgentApp, state_dir: str, inv_id: str) -> bool:
    if Path(state_dir).resolve() == app.state_dir:
        with app.db.connect() as conn:
            inv_state = conn.execute(
                sa.select(sdk_invocations.c.state).where(sdk_invocations.c.invocation_id == inv_id)
            ).scalar_one_or_none()
            if inv_state == "recovery_required":
                return True
            stuck = conn.execute(
                sa.select(sdk_intents.c.intent_key)
                .where(
                    sdk_intents.c.invocation_id == inv_id,
                    sdk_intents.c.state.in_(("performing", "indeterminate", "recovery_required")),
                )
                .limit(1)
            ).first()
            return stuck is not None
    raw_db = Path(state_dir) / "state.sqlite3"
    if raw_db.is_symlink():
        raise PermissionError(f"SQLite state file must be a regular non-symlink file: {raw_db}")
    db_file = raw_db.parent.resolve() / raw_db.name
    for candidate in (db_file, *(db_file.with_name(db_file.name + s) for s in ("-wal", "-shm", "-journal"))):
        if candidate.is_symlink():
            raise PermissionError(f"SQLite state file must be a regular non-symlink file: {candidate}")
    if not db_file.is_file():
        return False
    conn_ro = sqlite3.connect(f"file:{db_file.as_posix()}?mode=ro", uri=True, timeout=1.0)
    try:
        row = conn_ro.execute("SELECT state FROM sdk_invocations WHERE invocation_id = ?", (inv_id,)).fetchone()
        if row and row[0] == "recovery_required":
            return True
        stuck_ro = conn_ro.execute(
            "SELECT 1 FROM sdk_intents WHERE invocation_id = ? AND state IN ('performing','indeterminate','recovery_required') LIMIT 1",
            (inv_id,),
        ).fetchone()
        return stuck_ro is not None
    except sqlite3.Error:
        return False
    finally:
        conn_ro.close()


def decode_invocation(row: Any, *, state_dir: Path | None = None) -> dict[str, Any]:
    inv_id = str(row["invocation_id"])
    return {
        "invocation_id": inv_id,
        "request_id": row["request_id"],
        "run_id": str(row["run_id"]),
        "agent": str(row["agent"]),
        "state": str(row["state"]),
        "parent_invocation_id": row["parent_invocation_id"],
        "session_id": row["session_id"],
        "input": json.loads(row["input_json"]),
        "output": (
            unpack_invocation_output(row["output_json"], state_dir=state_dir, invocation_id=inv_id)
            if row["output_json"]
            else None
        ),
        "artifacts": row["artifacts_json"],
        "error": row["error_json"],
        "metadata": row["metadata_json"],
        "cancel_requested": bool(row["cancel_requested"]),
        "deadline": float(row["deadline"]),
    }


def open_agents(
    *,
    state_dir: str | Path = "./.dispatcher-state",
    database_url: str | None = None,
    reconciler: Reconciler | None = None,
    application_key: str = "",
    workspace_roots: Sequence[str | Path] | None = None,
    shared_roots: Sequence[str | Path] | None = None,
    defaults: Mapping[str, Any] | None = None,
    model_client: ModelClient | None = None,
    adapters: Mapping[str, AgentRuntimeAdapter] | None = None,
    validators: Mapping[str, Callable[..., Any]] | None = None,
    custom_tools: Mapping[str, Mapping[str, Any]] | None = None,
    exec_runner: Callable[..., ExecResult] | None = None,
    **agents: Mapping[str, Any],
) -> AgentApp:
    """Ultra-concise Python entry point constructing an `ApplicationSpec` and opening `AgentApp`."""
    from .app import AgentApp
    from .spec import ApplicationSpec

    spec = ApplicationSpec(agents, defaults=defaults or {})
    return AgentApp(
        spec,
        state_dir=state_dir,
        database_url=database_url,
        application_key=application_key,
        reconciler=reconciler,
        workspace_roots=workspace_roots,
        shared_roots=shared_roots,
        model_client=model_client,
        adapters=adapters,
        validators=validators,
        custom_tools=custom_tools,
        exec_runner=exec_runner,
    )


from ._lifecycle import (
    acquire_session_guard,
    ancestor_ids,
    cancel_invocation_tree,
    dispatch_state_triggers,
    drain_wf_handle,
    finalize_cancelled_if_unstarted,
    mark_invocation_running,
    reconcile_app_startup,
    resolve_instance_key,
    resolve_session_id,
    start_schedule_loop,
)


__all__ = [
    "AgentExecutionError",
    "AgentRoleHandle",
    "AgentRun",
    "HostPortImpl",
    "Invocation",
    "_load_prompt_text",
    "acquire_session_guard",
    "ancestor_ids",
    "cancel_invocation_tree",
    "decode_invocation",
    "dispatch_state_triggers",
    "drain_wf_handle",
    "finalize_cancelled_if_unstarted",
    "has_unrecovered_intent",
    "mark_invocation_running",
    "open_agents",
    "reconcile_app_startup",
    "resolve_instance_key",
    "resolve_session_id",
    "start_schedule_loop",
]
