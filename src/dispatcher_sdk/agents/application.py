"""Agent calls and frozen dependency graphs on the public Orchestrator API."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import sys
import threading
import time
from typing import Any
from uuid import uuid4

from .._sqlite_errors import DispatcherError
from ..application_budget import ApplicationBudget, BudgetError
from ..execution_kernel import (RetryPolicy, ExecutionNotFoundError, EffectRecoveryRequiredError,
                                CASConflictError, InvalidStateTransitionError)
from ..execution_kernel.runtime import _ObservationCleanupPendingError
from ..orchestrator import Orchestrator, OrchestratorHost, RevisionConflict
from .bindings import BindingError, resolve_bindings
from .defaults import agent_defaults
from .files import FileTools, validate_shared_roots
from .knowledge import KnowledgeStore, ScopedKnowledge, KnowledgeConflictError, KnowledgePermissionError
from .native_activity import NativeActivity, inspect_native_activity
from .permissions import PermissionJournal, PermissionRevokedError, permissions_status
from .preflight import DiagnosticItem, PreflightError, run_preflight
from .state_inspection import _PreWorkerCleanupReceipt, validate_state_dir_before_open
from .runtime import RuntimeRequest
from .resource_ownership import ResourceCleanupUnknownError
from .spec import AgentSpec, ApplicationSpec, AgentConfigurationError
from .store import AgentStore, AgentConflictError, encode, _STDLIB_CONNECT
from .task_instances import workspace_binding_matches
from .validation import ValidationContext, ValidatorRegistry, ValidatorExecutionError
from .capabilities import RuntimeCapabilities, IsolationRequirement, negotiate_isolation


def _batch_read_scope(store):
    batch_read = getattr(store, "_batch_read_transaction", None)
    return batch_read() if callable(batch_read) else nullcontext()


def _failure_type(error):
    cls = type(error)
    if cls.__module__ == 'builtins' or cls.__module__.startswith('dispatcher_sdk.'):
        return cls.__name__[:96]
    return 'AdapterError'


def _failure_locations(error):
    """Bounded exception graph; never retain messages, source text or locals."""
    try:
        return _collect_failure_locations(error)
    except Exception:
        # Diagnostics cannot replace the execution or cleanup failure.
        return [{"relation": "runtime", "type": _failure_type(error), "frames": []}]


def _collect_failure_locations(error):
    pending, seen, facts = [("runtime", error)], set(), []
    while pending and len(facts) < 16:
        relation, current = pending.pop(0)
        if not isinstance(current, BaseException) or id(current) in seen:
            continue
        seen.add(id(current))
        frames, frame, visited = [], current.__traceback__, 0
        while frame is not None and visited < 16:
            visited += 1
            filename = Path(frame.tb_frame.f_code.co_filename)
            # Adapter-defined/dynamic filenames can contain private values.
            # Retain locations only within this installed SDK package.
            if filename.is_absolute() and filename.is_relative_to(Path(__file__).parent.parent):
                frames.append({"file": filename.name, "line": frame.tb_lineno})
            frame = frame.tb_next
        facts.append({"relation": relation, "type": _failure_type(current), "frames": frames})
        pending.append(("cause", current.__cause__))
        if not current.__suppress_context__:
            pending.append(("context", current.__context__))
        # SDK cleanup wrappers preserve parallel body and cleanup failures.
        for name in ("body_error", "cleanup_error", "original_error", "close_error"):
            pending.append((name, getattr(current, name, None)))
        errors = getattr(current, "cleanup_errors", ())
        if isinstance(errors, tuple):
            pending.extend(("cleanup_errors", item) for item in errors[:16])
    return facts


class AgentExecutionError(DispatcherError, RuntimeError):
    def __init__(self, snapshot: dict[str, Any], *, completion_state: str | None = None) -> None:
        self.snapshot: dict[str, Any] = (
            snapshot if completion_state is None else {**snapshot, "completion_state": completion_state}
        )
        self.completion_state: str | None = completion_state
        message = (
            "completion was unknown when observed"
            if completion_state == "unknown"
            else f"is {snapshot['state']}"
        )
        super().__init__(f"Agent invocation {snapshot['invocation_id']} {message}")


class UnsupportedAgentConfiguration(AgentConfigurationError):
    pass


class _AgentWaitExpired(TimeoutError):
    """The caller's wait window elapsed without confirmed completion."""


class _ForegroundOwnershipError(RuntimeError):
    pass


class _ContextCloseError(RuntimeError):
    def __init__(self, body_error, close_error, previous_cause):
        super().__init__('application context cleanup failed')
        self.body_error = body_error
        self.close_error = close_error
        self.previous_cause = previous_cause


class _InitializationCleanupError(RuntimeError):
    def __init__(self, original, cleanup, previous_cause, previous_context):
        super().__init__('application initialization cleanup is unconfirmed')
        self.original_error = original
        self.cleanup_error = cleanup
        self.previous_cause = previous_cause
        self.previous_context = previous_context


class _RootSubmissionCleanupError(RuntimeError):
    def __init__(self, body_error, cleanup_error):
        super().__init__('root submission cleanup is unconfirmed')
        self.body_error = body_error
        self.cleanup_error = cleanup_error
        self.body_cause = BaseException.__cause__.__get__(body_error)
        self.body_context = BaseException.__context__.__get__(body_error)


class _ObserverCleanupUnknownError(RuntimeError):
    def __init__(self, body_error, join_error, diagnostic_error=None):
        super().__init__('supervision observer cleanup is unconfirmed')
        self.body_error = body_error
        self.join_error = join_error
        self.diagnostic_error = diagnostic_error
        self.body_cause = None if body_error is None else body_error.__cause__
        self.body_context = None if body_error is None else body_error.__context__


class _InvocationCleanupUnknownError(ResourceCleanupUnknownError):
    def __init__(self, body_error, cleanup_error):
        super().__init__('invocation cleanup is unconfirmed')
        self.body_error = body_error
        self.cleanup_error = cleanup_error
        self.body_cause = body_error.__cause__
        self.cleanup_cause = cleanup_error.__cause__
        self.body_context = body_error.__context__
        self.cleanup_context = cleanup_error.__context__


def _raise_invocation_cleanup(body_error, cleanup_error):
    evidence = _InvocationCleanupUnknownError(body_error, cleanup_error)
    for error in (body_error, cleanup_error):
        if not isinstance(error, Exception):
            raise error.with_traceback(error.__traceback__) from evidence
    raise evidence


def _raise_observer_cleanup(body_error, join_error, diagnostic_error):
    evidence = _ObserverCleanupUnknownError(body_error, join_error, diagnostic_error)
    for error in (body_error, join_error, diagnostic_error):
        if error is not None and not isinstance(error, Exception):
            raise error.with_traceback(error.__traceback__) from evidence
    raise evidence


class _ToolServerStartup:
    """Own an uncertain tool-server acquisition until its exact result is known."""
    def __init__(self):
        self._lock = threading.Lock()
        self._server = None

    def attach(self, server):
        with self._lock:
            if self._server is not None:
                raise RuntimeError('tool server startup already attached')
            self._server = server

    @property
    def cleanup_complete(self):
        with self._lock:
            server = self._server
        return server is not None and server.cleanup_complete

    def attached_server(self):
        with self._lock:
            return self._server

    def close(self):
        from .tools import ToolCleanupUnknownError
        with self._lock:
            server = self._server
        if server is None:
            raise ToolCleanupUnknownError('tool server startup cleanup is unconfirmed')
        server.close()


_TERMINAL = frozenset({"succeeded", "failed", "cancelled", "recovery_required"})


def _instance_binding(row):
    """Logical writable instance; default service sessions retain legacy scope."""
    task, service = row.get("task"), row.get("service")
    return task or (service if service and service.get("instance_id") else None)


def _lock_host_state(state_dir):
    """Acquire the same process-owned lock for execution and explicit upgrades."""
    from ._host_lock import acquire_host_lock
    return acquire_host_lock(state_dir)


def _dependencies(config):
    names = set(config["dependencies"])
    def visit(value):
        if isinstance(value, dict):
            if "ref" in value:
                names.add(value["ref"].split(".", 1)[0])
            else:
                for item in value.values():
                    visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)
    visit(config["inputs"])
    return names


# Trusted, in-process gateway. Only SDK handler execution calls this function;
# model tool arguments cannot select an application or forge a HandlerContext.
class _HostRegistry:
    """Host capabilities are external deployment state, not handler code state."""
    def __init__(self):
        self._hosts = {}

    def get(self, key):
        return self._hosts.get(key)

    def __setitem__(self, key, host):
        self._hosts[key] = host

    def pop(self, key, default=None):
        return self._hosts.pop(key, default)


_HOSTS = _HostRegistry()
_HOSTS_LOCK = threading.RLock()
# Partially initialized owners are not dispatchable hosts. Keep their actual
# resources alive if cleanup cannot be confirmed, until process exit.
_INITIALIZING_APPS = {}
_INITIALIZING_APPS_LOCK = threading.RLock()


def _execute_agent(payload, context):
    with _HOSTS_LOCK:
        app = _HOSTS.get(payload["host_key"])
    if app is None:
        raise RuntimeError("agent host is unavailable")
    return app._execute(payload["invocation_id"], context)


_execute_agent.__execution_kernel_revision__ = "dispatcher-agents-0.8.0.dev1-gateway1"
_execute_agent.__execution_kernel_isolation__ = "thread"


def _execute_controller(payload, context):
    with _HOSTS_LOCK:
        app = _HOSTS.get(payload["host_key"])
    if app is None:
        raise RuntimeError("agent host is unavailable")
    return app.coordination.execute(payload["run_id"], context)


_execute_controller.__execution_kernel_revision__ = "dispatcher-agents-0.8.0.dev1-controller1"
_execute_controller.__execution_kernel_isolation__ = "thread"


@dataclass(frozen=True)
class Invocation:
    app: AgentApp
    invocation_id: str

    def _snapshot(self, *, include_diagnostics: bool = True):
        self.app._reconcile_one(self.invocation_id)
        row = self.app.store.get(self.invocation_id)
        with self.app._lock:
            self.app._ensure_open()
            self.app._advance_run(row["run_id"])
        # Return public facts, not the frozen internal command/host routing.
        result = {key: row[key] for key in (
            "request_id", "invocation_id", "run_id", "agent", "config_version",
            "created", "deadline", "state", "session_id", "result", "cancel_requested",
            "root_invocation_id", "parent_invocation_id", "problem_id", "round", "depth", "input", "bindings")}
        result["permission_revocation"] = row.get("permission_revocation")
        result["service"] = row.get("service")
        result["instance"] = _instance_binding(row)
        if include_diagnostics:
            result["diagnostics"] = self.app.store.diagnostics(self.invocation_id)
        return result

    @property
    def snapshot(self):
        return self._snapshot(include_diagnostics=True)

    @property
    def request_id(self):
        return self.app.store.get(self.invocation_id)["request_id"]

    def observe_native_activity(self, *, timeout: float = .2):
        """Read persisted native phases for the current attempt without advancing it."""
        return inspect_native_activity(self.app, self.invocation_id, timeout)

    @property
    def native_activity(self):
        return self.observe_native_activity()

    @property
    def run(self) -> AgentRun:
        row = self.app.store.get(self.invocation_id)
        return AgentRun(self.app, row["run_id"], row["root_invocation_id"])

    @property
    def state(self):
        return self.snapshot["state"]

    @property
    def artifacts(self):
        if self.state != "succeeded":
            raise AgentExecutionError(self.snapshot)
        return self.app.store.artifacts(self.invocation_id)

    def artifact_history(self, name):
        """Inspect immutable committed versions, including incomplete goals."""
        self.app._ensure_open()
        self.app.store.get(self.invocation_id)
        return self.app.store.artifact_history(self.invocation_id, name)

    def wait(self, timeout=30):
        if type(timeout) not in (int, float) or not 0 < timeout < float("inf"):
            raise ValueError("timeout must be finite and positive")
        end = time.monotonic() + timeout
        next_unknown_probe = 0.0
        cond = getattr(self.app, "_invocation_wakeup", None)
        custom_snapshot = (
            Invocation.__dict__.get("snapshot") is not _DEFAULT_INVOCATION_SNAPSHOT
            or type(self) is not Invocation
        )
        while True:
            seq = None
            if cond is not None:
                with cond:
                    seq = getattr(self.app, "_invocation_seq", 0)
            with self.app._wait_iteration(end), _batch_read_scope(getattr(self.app, "store", None)):
                value = self.snapshot if custom_snapshot else self._snapshot(include_diagnostics=False)
                unknown = None
                if (value["state"] not in _TERMINAL and time.time() >= value["deadline"]
                        and time.monotonic() >= next_unknown_probe):
                    unknown = self.app._unknown_completion(self.invocation_id, end)
                    next_unknown_probe = time.monotonic() + .25
                if (
                    not custom_snapshot
                    and (value["state"] in {"failed", "cancelled", "recovery_required"} or unknown is not None)
                    and "diagnostics" not in value
                ):
                    value["diagnostics"] = self.app.store.diagnostics(self.invocation_id)
            if value["state"] == "succeeded":
                return value["result"]["value"]["output"]
            if value["state"] in {"failed", "cancelled", "recovery_required"}:
                raise AgentExecutionError(value)
            if unknown is not None:
                raise AgentExecutionError({**value, **unknown}, completion_state="unknown")
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise _AgentWaitExpired(f"invocation {self.invocation_id} is not complete")
            if cond is not None:
                with cond:
                    if getattr(self.app, "_invocation_seq", 0) == seq:
                        cond.wait(min(.05, remaining))
            else:
                time.sleep(min(.02, remaining))

    def cancel(self):
        with self.app._lock:
            row = self.app.store.get(self.invocation_id)
            receipt = self.app.orchestrator.get_command_receipt(row["run_id"], "finish:" + row["root_invocation_id"])
            if receipt is not None:
                if self.app.store.plan(row["run_id"]) is not None:
                    self.app.store.close_plan(row["run_id"])
                    notify = getattr(self.app, "_notify_invocation_wakeup", None)
                    if callable(notify):
                        notify()
                return
            self.app.store.cancel(self.invocation_id)
            self.app._reconcile_one(self.invocation_id)
            self.app._advance_run(row["run_id"])
            notify = getattr(self.app, "_notify_invocation_wakeup", None)
            if callable(notify):
                notify()


@dataclass(frozen=True)
class AgentRun:
    app: AgentApp
    run_id: str
    root_invocation_id: str

    def wait(self, timeout=30):
        if type(timeout) not in (int, float) or not 0 < timeout < float("inf"):
            raise ValueError("timeout must be finite and positive")
        end = time.monotonic() + timeout
        next_unknown_probe = 0.0
        unknown_probe_cursor = 0
        while True:
            cond = getattr(self.app, "_invocation_wakeup", None)
            if cond is not None:
                with cond:
                    seq = getattr(self.app, "_invocation_seq", 0)
            else:
                seq = None
            custom_snapshot = (
                AgentRun.__dict__.get("snapshot") is not _DEFAULT_AGENT_RUN_SNAPSHOT
                or type(self) is not AgentRun
                or getattr(self.app, "orchestrator", None) is None
            )
            with self.app._wait_iteration(end), _batch_read_scope(getattr(self.app, "store", None)):
                if (
                    getattr(type(self.app), "_pump", None) is _BASE_APP_PUMP
                    and "_pump" not in vars(self.app)
                ):
                    self.app._pump(_coalesce=True)
                else:
                    self.app._pump()
                if custom_snapshot:
                    snapshot = self.snapshot
                    controller = None
                else:
                    snapshot, controller = self._snapshot_with_controller()
                recovery_required = False
                unknown = None
                if snapshot["state"] not in {"succeeded", "failed", "cancelled", "recovery_required"}:
                    if (
                        type(self.app.store) is AgentStore
                        and "run_rows" not in vars(self.app.store)
                    ):
                        rows = self.app.store._run_wait_rows(self.run_id)
                    else:
                        rows = self.app.store.run_rows(self.run_id)
                    recovery_required = any(row["state"] == "recovery_required" for row in rows)
                    coord = getattr(self.app, "coordination", None)
                    if custom_snapshot and not recovery_required and coord is not None and coord.enabled(self.run_id):
                        controller = coord.snapshot(self.run_id)
                    if (not recovery_required and time.monotonic() >= next_unknown_probe
                            and (controller is None or controller.state != "recovery_required")):
                        probe_deadline = min(end, time.monotonic() + .05)
                        start = unknown_probe_cursor % max(1, len(rows))
                        for offset in range(len(rows)):
                            if time.monotonic() >= probe_deadline:
                                break
                            index = (start + offset) % len(rows)
                            row = rows[index]
                            unknown_probe_cursor = (index + 1) % len(rows)
                            if row["state"] not in _TERMINAL and time.time() >= row["deadline"]:
                                unknown = self.app._unknown_completion(row["invocation_id"], probe_deadline)
                                if unknown is not None:
                                    break
                        next_unknown_probe = time.monotonic() + .25
            if snapshot["state"] == "succeeded":
                remaining = end - time.monotonic()
                if remaining <= 0:
                    raise _AgentWaitExpired(f"agent run {self.run_id} is not complete")
                return Invocation(self.app, self.root_invocation_id).wait(remaining)
            if snapshot["state"] in {"failed", "cancelled", "recovery_required"}:
                raise AgentExecutionError({"invocation_id": self.root_invocation_id, **snapshot})
            if recovery_required:
                raise AgentExecutionError({"invocation_id": self.root_invocation_id, "state": "recovery_required"})
            if controller is not None and controller.state == "recovery_required":
                raise AgentExecutionError({"invocation_id": self.root_invocation_id, "state": "recovery_required",
                                           "controller_execution_id": controller.execution_id})
            if unknown is not None:
                raise AgentExecutionError(unknown, completion_state="unknown")
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise _AgentWaitExpired(f"agent run {self.run_id} is not complete")
            if cond is not None:
                with cond:
                    if getattr(self.app, "_invocation_seq", 0) == seq:
                        cond.wait(min(.05, remaining))
            else:
                time.sleep(min(.02, remaining))

    @property
    def invocations(self) -> tuple[Invocation, ...]:
        return tuple(Invocation(self.app, row["invocation_id"]) for row in self.app.store.run_rows(self.run_id))

    @property
    def usage(self):
        usage = {unit: self.app.budget.inspect(self.run_id, "agents", unit)
                 for unit in ("agent_calls", "model_turns")}
        root = self.app.store.get(self.root_invocation_id)
        if root["config"]["budget"]["tokens"] is not None:
            usage["tokens"] = self.app.budget.inspect(self.run_id, "agents", "tokens")
        return usage

    def _snapshot_with_controller(self):
        value = self.app.orchestrator.get_run(self.run_id)
        controller = None
        if self.app.coordination.enabled(self.run_id):
            controller = self.app.coordination.snapshot(self.run_id)
            if controller is not None:
                value = {**value, "controller_state": controller.state}
                if controller.state == "recovery_required":
                    value["state"] = "recovery_required"
        return value, controller

    @property
    def snapshot(self):
        return self._snapshot_with_controller()[0]


_DEFAULT_INVOCATION_SNAPSHOT = Invocation.snapshot
_DEFAULT_AGENT_RUN_SNAPSHOT = AgentRun.snapshot


@dataclass(frozen=True)
class AgentHandle:
    app: AgentApp
    name: str

    def __call__(self, input=None, *, request_id: str | None = None,
                 session_key: str | None = None, resume_from: str | None = None) -> Invocation:
        return self.app.invoke(self.name, input, request_id=request_id, session_key=session_key,
                               resume_from=resume_from)


def unwrap_adapter(adapter):
    """Unwrap host adapter decorators while preserving exact inner adapter identity."""
    seen = set()
    current = adapter
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        inner = None
        for attr in ("adapter", "inner", "_adapter"):
            candidate = getattr(current, attr, None)
            if candidate is not None and candidate is not current:
                inner = candidate
                break
        if inner is None:
            break
        current = inner
    return current


class _InvocationContext:
    def __init__(self, app, row, kernel_context):
        self.app, self.row, self.kernel_context = app, row, kernel_context
        self.tool_endpoint = self.tool_token = None
        self.native_activity = None
        self.native_tool_names = frozenset()
        self._turn = 0
        self._validation_steps = 0
        self._custom_progress = 0
        self._rework_requested = False
        self._rework_feedback = None
        # Controlled in-invocation step abort used by supervision
        # ``cancel_and_retry``. It refuses further work in the current runtime
        # step without revoking the invocation's own authority.
        self._step_abort = threading.Event()
        self._step_retry_budget = 1
        self._step_retry_reason = None
        self._lock = threading.Lock()
        self.control_lock = threading.Lock()
        self.supervision_stop = threading.Event()
        self.supervision_stop.set()
        self._owned_resources = []
        self._owned_servers = []
        self._owned_workers = []
        self._workers_lock = threading.RLock()
        self._workers_draining = False
        self._workers_sealed = False
        self._workers_late = False
        self._ownership_version = 0
        self._ownership_registration_unknown = False
        self._observer = None
        self._worker_join_errors = {}
        self._worker_observing = set()
        self._runtime_unwound = False
        self._cancel_grace_until = None

    def report_progress(self, value: int | None = None, *, label: str | None = None) -> int:
        """Advance custom monotonic progress observed by configurable supervision metrics."""
        with self._lock:
            if value is None:
                self._custom_progress += 1
            else:
                if type(value) is not int or value < self._custom_progress:
                    raise ValueError("custom_progress must be a non-decreasing integer")
                self._custom_progress = value
            current = self._custom_progress
        if label is not None and self.native_activity is not None:
            try:
                self.native_activity.phase("session", label)
            except Exception:
                pass
        return current

    def pending_guidance(self, *, consume: bool = False) -> list[dict]:
        """Read (and optionally acknowledge) supervision guidance messages for this invocation."""
        return self.app.supervision.pending_guidance(self.row["invocation_id"], consume=consume)

    def _step_retry_available(self):
        with self._lock:
            return self._step_retry_budget > 0 and not self._step_abort.is_set()

    def _abort_step_for_retry(self, reason):
        """Abort only the running step; the bounded retry runs in the same invocation."""
        with self._lock:
            if self._step_retry_budget <= 0:
                return False
            self._step_retry_budget -= 1
            self._step_retry_reason = reason
            self._step_abort.set()
            return True

    def _consume_step_retry(self):
        with self._lock:
            if not self._step_abort.is_set():
                return None
            self._step_abort.clear()
            reason, self._step_retry_reason = self._step_retry_reason, None
            return reason or "supervision requested a retry"

    def _authority_cancelled(self):
        """Like ``cancelled()`` but ignores a controlled supervision step abort."""
        return self.cancelled(_include_step_abort=False)

    def cancelled(self, *, _include_step_abort=True):
        # A host deadline can refuse more work, but cannot authorize a
        # Kernel result or establish durable clock continuity.
        if _include_step_abort and self._step_abort.is_set():
            return True
        if self.app._closing.is_set() or time.time() >= self.row["deadline"]:
            return True
        from .store import AgentStore
        if isinstance(self.app.store, AgentStore):
            revoked = self.app.store.is_cancel_requested(self.row["invocation_id"])
        else:
            current = self.app.store.get(self.row["invocation_id"])
            revoked = current["cancel_requested"] or current["permissions_denied"]
        if self.app._closing.is_set() or revoked:
            return True
        from ..execution_kernel.context import HandlerContext, HandlerEffects
        effects = self.kernel_context.effects
        if isinstance(effects, HandlerEffects):
            if not effects._is_active():
                return True
        else:
            if not effects.is_active():
                return True
        # Lease verification may itself have consumed the remaining window.
        if time.time() >= self.row["deadline"]:
            return True
        readonly_check = getattr(self.kernel_context, "is_cancelled_or_expired_readonly", None)
        if (
            isinstance(self.kernel_context, HandlerContext)
            and readonly_check is not None
            and getattr(type(self.kernel_context), "budget", None) is HandlerContext.budget
        ):
            return readonly_check()
        budget = self.kernel_context.budget
        return (budget.remaining_work_seconds is not None and budget.remaining_work_seconds <= 0)

    def native_startup_cancelled(self):
        # Startup I/O must not wait on an Agent writer or a budget sampler.
        # This observation never grants authority: authorize_native performs
        # the complete durable/SDK checks before the guard receives start.
        if self.app._closing.is_set() or time.time() >= self.row['deadline']:
            return True
        return self.app.store.startup_cancelled(self.row['invocation_id'])

    def charge_turn(self):
        with self._lock:
            if self.cancelled() or time.time() >= self.row["deadline"]:
                raise BudgetError("invocation authority or deadline ended")
            self._turn += 1
            request = f"{self.row['invocation_id']}:{self.kernel_context.lease.fence}:{self._turn}"
            self.app._charge(self.row, "model_turns", request, allow_settled=False)
            return request

    def token_budget_required(self):
        return bool(self.app._token_scopes(self.row))

    def reserve_tokens(self, request_id, amount):
        with self._lock:
            if self.cancelled() or time.time() >= self.row["deadline"]:
                raise BudgetError("invocation authority or deadline ended")
            scopes = self.app._token_scopes(self.row)
            if not scopes:
                raise BudgetError("token budget has no bounded scope")
            receipt = self.app.budget.reserve_group(self.row["run_id"], scopes, "tokens",
                                                    request_id, amount=amount, allow_pending=True)
            if not receipt["spend_authorized"]:
                raise BudgetError("token request already exists; send authority cannot replay")
            return (request_id, tuple(scopes))

    def settle_tokens(self, reservation, actual):
        request_id, scopes = reservation
        return self.app.budget.settle_group(self.row["run_id"], scopes, "tokens",
                                            request_id, actual=actual)

    def bind_session(self, session_id):
        self.app.store.bind_session(self.row["invocation_id"], session_id)
        if self.native_activity is not None:
            self.native_activity.session_id = session_id

    def register_resource(self, resource):
        # Lock order matches retirement: app resource registry, then invocation.
        with self.app._resources_lock, self._workers_lock:
            was_unknown = self._ownership_registration_unknown
            self._ownership_registration_unknown = True
            self._ownership_version += 1
            self._owned_resources.append(resource)
            if self._workers_sealed:
                self._workers_late = True
                raise RuntimeError('invocation resource registration is closed')
            self.app._resources.add(resource)
            self._ownership_registration_unknown = was_unknown

    def _register_server(self, server):
        with self._workers_lock:
            was_unknown = self._ownership_registration_unknown
            self._ownership_registration_unknown = True
            self._ownership_version += 1
            self._owned_servers.append(server)
            if self._workers_sealed:
                self._workers_late = True
                raise RuntimeError('invocation server registration is closed')
            self._ownership_registration_unknown = was_unknown

    def register_resource_before_acquire(self, resource):
        """Retain an acquisition owner before the runtime starts its resource."""
        with self.app._lock:
            if self.app._closing.is_set():
                raise BudgetError("application is closing")
            self.register_resource(resource)

    def cleanup_complete(self):
        # Cooperative adapters register producers and resources before start.
        with self._workers_lock:
            if (not self._workers_draining or self._workers_late
                    or self._ownership_registration_unknown):
                return False
            if self._workers_sealed:
                return not self._worker_observing and not self._worker_join_errors
            workers = tuple(self._owned_workers)
            observer = self._observer
            version = self._ownership_version
        if not (all(self._worker_finished(worker) for worker in workers)
                and (observer is None or self._worker_finished(observer))):
            return False
        # Only inspect resources after the producers in this snapshot exit.
        with self._workers_lock:
            if (self._ownership_version != version or self._workers_late
                    or self._ownership_registration_unknown or self._worker_observing
                    or self._worker_join_errors or self._observer is not observer):
                return False
            resources = tuple(self._owned_resources)
            servers = tuple(self._owned_servers)
        if not (all(getattr(resource, "cleanup_complete", False) is True for resource in resources)
                and all(server.cleanup_complete for server in servers)):
            return False
        with self._workers_lock:
            if (self._ownership_version != version or self._workers_late
                    or self._ownership_registration_unknown or self._worker_observing
                    or self._worker_join_errors or self._observer is not observer):
                return False
            self._workers_sealed = True
            return True

    def register_worker(self, worker):
        """Register each producer and child before starting it.

        Producers must register their children before they exit and must not
        start them if registration is rejected. Unregistered producers are
        outside this cooperative ownership contract.
        """
        with self._workers_lock:
            was_unknown = self._ownership_registration_unknown
            self._ownership_registration_unknown = True
            self._ownership_version += 1
            if self._workers_sealed:
                self._owned_workers.append(worker)
                self._workers_late = True
                raise RuntimeError('invocation worker registration is closed')
            self._owned_workers.append(worker)
            self._ownership_registration_unknown = was_unknown

    def _seal_workers(self):
        # Begin draining; sealing occurs only after every registered producer
        # has exited, while holding the registration lock.
        with self._workers_lock:
            self._workers_draining = True

    def _worker_finished(self, worker, timeout=0):
        """Observe each exact thread once at a time without blocking registration."""
        with self._workers_lock:
            if (self._workers_sealed or type(worker) is not threading.Thread
                    or worker is threading.current_thread()
                    or worker in self._worker_join_errors or worker in self._worker_observing):
                return False
            self._worker_observing.add(worker)
        error = None
        finished = False
        try:
            entered = getattr(worker, '_agent_entered', None)
            if ((entered is None or entered.is_set())
                    and threading.Thread.ident.fget(worker) is not None):
                threading.Thread.join(worker, timeout)
                finished = not threading.Thread.is_alive(worker)
        except BaseException as exc:
            error = exc
        with self._workers_lock:
            if error is not None:
                self._worker_join_errors[worker] = error
            self._worker_observing.remove(worker)
        if error is not None and not isinstance(error, Exception):
            raise error.with_traceback(error.__traceback__)
        return finished and error is None

    def wait_for_cleanup(self, timeout):
        deadline = time.monotonic() + timeout
        with self._workers_lock:
            workers = tuple(self._owned_workers)
        for worker in workers:
            self._worker_finished(worker, max(0, deadline - time.monotonic()))
        return self.cleanup_complete()

    def _native_identity(self, *, require_active):
        lease = self.kernel_context.lease
        if require_active:
            if self.cancelled() or time.time() >= self.row["deadline"]:
                raise PermissionError("native launch authority ended")
            self.app.runtime.kernel.verify(lease)
            effect = self.app.runtime.kernel.get_effect("runtime:" + self.row["invocation_id"])
            if (effect.state != "performing" or effect.execution_id != lease.execution_id
                    or effect.lease_id != lease.lease_id or effect.attempt != lease.attempt
                    or effect.fence != lease.fence or effect.recovery_id is not None):
                raise PermissionError("native launch requires original performing runtime effect")
        return {"invocation_id": self.row["invocation_id"], "execution_id": lease.execution_id,
            "lease_id": lease.lease_id, "attempt": lease.attempt, "fence": lease.fence,
            "effect_id": "runtime:" + self.row["invocation_id"], "deadline": self.row["deadline"]}

    def prepare_native(self):
        with self.app._lock:
            return self.app.native_ownership.prepare(self._native_identity(require_active=True))

    def authorize_native(self, operation_id):
        with self.app._lock:
            self.app.native_ownership.authorize(operation_id, self._native_identity(require_active=True))

    def _authorize_linux_native_guard(self, operation_id):
        with self.app._lock:
            self.app.native_ownership._authorize_linux_guard(operation_id, self._native_identity(require_active=True))

    def abort_native_prelaunch(self, operation_id):
        # No authority is granted; the ledger checks this exact original identity.
        with self.app._lock:
            return self.app.native_ownership.abort_prelaunch(operation_id, self._native_identity(require_active=False))

    def verify_prelaunch_retry(self, operation_id, prior_operations):
        """Prove the original active owner and quiescence before another attempt."""
        return self._verify_prelaunch(operation_id, prior_operations, cancellation=False)

    def _cancelled_native_identity(self):
        current = self.app.store.get(self.row["invocation_id"])
        if (not current["cancel_requested"] or current["permissions_denied"]
                or current["permission_revocation"] is not None or self.app._closing.is_set()
                or time.time() >= self.row["deadline"]):
            raise PermissionError("explicit prelaunch cancellation is not active")
        identity = self._native_identity(require_active=False)
        self.app.runtime.kernel.verify(self.kernel_context.lease)
        effect = self.app.runtime.kernel.get_effect(identity["effect_id"])
        if (effect.state != "performing" or effect.recovery_id is not None
                or any(getattr(effect, key) != identity[key] for key in
                       ("execution_id", "lease_id", "attempt", "fence"))):
            raise PermissionError("prelaunch cancellation identity is not active")
        return identity

    def _record_native_prelaunch_cancel(self):
        # Called only by the SDK adapter before native acquisition. This
        # attestation grants no launch authority and cannot resolve a fenced effect.
        with self.app._lock:
            from .opencode import OpenCodeAdapter
            base_adapter = unwrap_adapter(self.app.adapter)
            if (type(base_adapter) is not OpenCodeAdapter
                    or getattr(base_adapter.execute, "__func__", None) is not OpenCodeAdapter.execute):
                raise PermissionError("prelaunch cancellation requires the SDK OpenCode adapter")
            identity = self._cancelled_native_identity()
            operation = self.app.native_ownership.prepare(identity)
            self.app.native_ownership.abort_prelaunch(operation["operation_id"], identity)
            return operation["operation_id"]

    def _verify_prelaunch_cancel(self, operation_id, prior_operations):
        return self._verify_prelaunch(operation_id, prior_operations, cancellation=True)

    def _verify_prelaunch(self, operation_id, prior_operations, *, cancellation):
        with self.app._lock:
            identity = (self._cancelled_native_identity() if cancellation
                        else self._native_identity(require_active=True))
            with self._workers_lock:
                workers = tuple(self._owned_workers)
                observer = self._observer
                version = self._ownership_version
                uncertain = self._ownership_registration_unknown or self._workers_late
            if (uncertain or not all(self._worker_finished(worker) for worker in workers)
                    or (observer is not None and not self._worker_finished(observer))):
                raise RuntimeError("prelaunch cleanup is unknown")
            with self._workers_lock:
                if (self._ownership_version != version or self._worker_observing
                        or self._worker_join_errors or self._ownership_registration_unknown
                        or self._observer is not observer):
                    raise RuntimeError("prelaunch cleanup is unknown")
                resources, servers = tuple(self._owned_resources), tuple(self._owned_servers)
            if (not all(getattr(resource, "cleanup_complete", False) is True for resource in resources)
                    or not all(server.cleanup_complete for server in servers)):
                raise RuntimeError("prelaunch cleanup is unknown")
            with self._workers_lock:
                if (self._ownership_version != version or self._worker_observing
                        or self._worker_join_errors or self._ownership_registration_unknown
                        or self._workers_late or self._observer is not observer):
                    raise RuntimeError("prelaunch cleanup is unknown")
                # Hold the registration fence through the durable and budget
                # checks so the decision belongs to the observed generation.
                operations = self.app.native_ownership.for_invocation(identity["invocation_id"])
                selected = [op for op in operations if op["operation_id"] == operation_id]
                new_operations = {op["operation_id"] for op in operations} - prior_operations
                if new_operations != {operation_id} or len(selected) != 1 or selected[0]["state"] != "not_launched":
                    raise RuntimeError("prelaunch proof is unknown")
                expected = {"operation_id": operation_id, **identity, "launch": "not_launched"}
                if selected[0].get("receipt") != expected or any(selected[0].get(k) != v for k, v in identity.items()):
                    raise RuntimeError("prelaunch identity differs")
                if any(op["state"] not in {"not_launched", "cleaned"} for op in operations):
                    raise RuntimeError("native cleanup is unknown")
                scopes = (() if cancellation else
                          ("agents", *("invocation:" + item["invocation_id"] for item in self.app._ancestors(self.row))))
                checker = getattr(self.app, "_model_turn_available", None)
                for scope in scopes:
                    available = (
                        checker(self.row["run_id"], scope)
                        if callable(checker)
                        else AgentApp._model_turn_available(self.app, self.row["run_id"], scope)
                    )
                    if not available:
                        raise BudgetError("model turn budget exhausted")
                if (self._ownership_version != version or self._ownership_registration_unknown
                        or self._workers_late or self._worker_join_errors or self._worker_observing
                        or self._observer is not observer):
                    raise RuntimeError("prelaunch cleanup is unknown")

    def complete_native(self, operation_id):
        # Cleanup may finish after cancellation; it grants no new execution
        # authority and never resolves an unknown model outcome.
        saved = self.app.native_ownership.get(operation_id)
        identity = self._native_identity(require_active=False)
        if any(saved[key] != value for key, value in identity.items()):
            raise PermissionError("native cleanup ownership differs")
        return self.app.native_ownership.complete(operation_id)


def _coerce_agent_spec(
    spec: ApplicationSpec | Mapping[str, Any] | Sequence[AgentSpec | str] | None,
    *,
    model: str | None = None,
    allow_internal_calls: bool = False,
) -> ApplicationSpec:
    if model is not None and (type(model) is not str or not model.strip()):
        raise AgentConfigurationError("model must be a non-empty string")
    resolved: ApplicationSpec
    if spec is None:
        defaults = {"runtime": {"model": model}} if model is not None else {}
        resolved = ApplicationSpec({"agent": {}}, defaults=defaults)
    elif isinstance(spec, ApplicationSpec):
        doc = spec.to_dict()
        if model is not None:
            doc["defaults"]["runtime"]["model"] = model
            for cfg in doc["agents"].values():
                if cfg["runtime"]["model"] is None:
                    cfg["runtime"]["model"] = model
        resolved = ApplicationSpec.from_mapping(doc)
    elif isinstance(spec, Mapping):
        if "agents" in spec and isinstance(spec["agents"], Mapping):
            base_spec = ApplicationSpec.from_mapping(spec)
            doc = base_spec.to_dict()
            if model is not None:
                doc["defaults"]["runtime"]["model"] = model
                for cfg in doc["agents"].values():
                    if cfg["runtime"]["model"] is None:
                        cfg["runtime"]["model"] = model
            resolved = ApplicationSpec.from_mapping(doc)
        else:
            defaults = {"runtime": {"model": model}} if model is not None else {}
            resolved = ApplicationSpec(spec, defaults=defaults)
    elif isinstance(spec, Sequence) and not isinstance(spec, (str, bytes, bytearray)):
        if not spec:
            raise AgentConfigurationError("agents sequence must not be empty")
        agents_map: dict[str, AgentSpec | dict[str, Any]] = {}
        for item in spec:
            if isinstance(item, AgentSpec):
                if item.name in agents_map:
                    raise AgentConfigurationError(f"duplicate agent name {item.name!r}")
                agents_map[item.name] = item
            elif isinstance(item, str):
                if item in agents_map:
                    raise AgentConfigurationError(f"duplicate agent name {item!r}")
                agents_map[item] = {}
            else:
                raise AgentConfigurationError("agent sequence entries must be AgentSpec or str")
        defaults = {"runtime": {"model": model}} if model is not None else {}
        resolved = ApplicationSpec(agents_map, defaults=defaults)
    else:
        raise TypeError("spec must be ApplicationSpec, Mapping, sequence of AgentSpec/str, or None")
    if allow_internal_calls:
        resolved = resolved.with_internal_calls()
    return resolved


def _inside_git_repo(directory: Path) -> bool:
    probe = directory.resolve()
    while True:
        if (probe / ".git").exists():
            return True
        if probe == probe.parent:
            return False
        probe = probe.parent


def _ensure_gitignore_entry(parent_dir: Path, entry: str) -> None:
    """Append ``entry`` to ``parent_dir/.gitignore`` when inside a git repo or .gitignore exists."""
    gitignore = parent_dir / ".gitignore"
    if gitignore.is_symlink():
        return
    if not gitignore.is_file() and not _inside_git_repo(parent_dir):
        return
    try:
        existing = gitignore.read_text(encoding="utf-8") if gitignore.is_file() else ""
        stripped = entry.rstrip("/")
        for line in existing.splitlines():
            token = line.strip()
            if token in (entry, stripped, "/" + entry, "/" + stripped):
                return
        prefix = "" if (not existing or existing.endswith("\n")) else "\n"
        with gitignore.open("a", encoding="utf-8") as stream:
            stream.write(f"{prefix}{entry}\n")
    except OSError:
        pass


class AgentApp:
    """Own a local SDK host. Closing it releases the host, not a durable daemon.

    Use ``with AgentApp(spec, state_dir=..., adapter=...)``. The sidecar retains
    frozen invocation intent; the SDK owns every execution and result.
    """
    def __init__(
        self,
        spec: ApplicationSpec | Mapping[str, Any] | Sequence[AgentSpec | str] | None = None,
        *,
        model: str | None = None,
        state_dir: str | Path = "./.dispatcher-state",
        adapter=None,
        base_dir=None,
        validators=None,
        shared_roots=None,
        workspace_roots=None,
        workspace_registry=None,
        preflight: bool | None = None,
        allow_internal_calls: bool = False,
        orchestrator: Orchestrator | None = None,
        runtime_host=None,
    ):
        resolved_spec = _coerce_agent_spec(
            spec, model=model, allow_internal_calls=allow_internal_calls
        )
        if validators is None:
            validators = ValidatorRegistry()
        elif isinstance(validators, dict):
            registry = ValidatorRegistry()
            for name, function in validators.items():
                registry.register(name, function)
            validators = registry
        if not isinstance(validators, ValidatorRegistry):
            raise TypeError("validators must be a ValidatorRegistry or mapping of names to callables")
        raw_sd = Path(state_dir).absolute()
        target_state_dir = raw_sd if raw_sd.is_symlink() else raw_sd.parent.resolve(strict=False) / raw_sd.name
        target_base_dir = Path(base_dir or Path.cwd()).resolve(strict=False)

        # Run side-effect-free preflight BEFORE creating directories, .gitignore,
        # host locks, or SQLite stores. Default on for shorthand AgentApp(model=...)
        # / AgentApp(); default off for explicit AgentApp(spec, ...).
        should_preflight = (spec is None or model is not None) if preflight is None else bool(preflight)
        if should_preflight:
            diagnostics = run_preflight(
                resolved_spec,
                state_dir=target_state_dir,
                base_dir=target_base_dir,
                adapter=adapter,
            )
            if any(item.severity == "error" for item in diagnostics):
                raise PreflightError(diagnostics)

        self.spec = resolved_spec
        self.validators = validators
        self.state_dir = target_state_dir
        self.base_dir = target_base_dir
        existed_before = self.state_dir.exists() or self.state_dir.is_symlink()
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not existed_before and os.name != "nt":
            try:
                os.chmod(self.state_dir, 0o700)
            except OSError:
                pass
        if self.state_dir.is_symlink() or (
            os.name != "nt"
            and (
                self.state_dir.stat().st_uid != os.getuid()
                or (self.state_dir.stat().st_mode & 0o077)
            )
        ):
            raise PermissionError("agent state directory must be host-owned and private (0700)")
        if not existed_before and self.state_dir.name == ".dispatcher-state":
            _ensure_gitignore_entry(self.state_dir.parent, ".dispatcher-state/")
        self._shared_roots = validate_shared_roots(shared_roots, self.state_dir)
        if adapter is None:
            from .opencode import OpenCodeAdapter
            adapter = OpenCodeAdapter()
        self.adapter = adapter
        self._runtime_host_tools_revision = self._read_host_tools_revision()
        self._lock = threading.RLock()
        self._invocation_wakeup = threading.Condition()
        self._invocation_seq = 0
        self._last_idle_pump = None
        self._created_orchestrator_runs = set()
        self._checked_no_finish_receipt = {}
        self._finish_attempted_runs = set()
        self._close_lock = threading.Lock()
        self._closing = threading.Event()
        self._closed = False
        # The late cleanup owner remains exact across bounded close attempts.
        # A published owner is never replaced, even if starting it is uncertain.
        self._late_close_thread = None
        self._late_close_done = threading.Event()
        self._late_close_error = None
        self._late_close_start_error = None
        self._late_close_phase = 'not_started'
        self._foreground_owner = None
        self._started = False
        self._host_start_attempted = False
        self._host_start_error = None
        self._host_start_fence_error = None
        self._active_triggers = {}
        self._triggers_paused = False
        self._tool_servers = set()
        self._tool_servers_lock = threading.Lock()
        # The retained host shutdown owner records every server close attempt;
        # callers can time out without losing its exact result or ownership.
        self._tool_server_close_attempts = {}
        self._resources = set()
        self._resources_lock = threading.Lock()
        self._resource_retirement_lock = threading.RLock()
        self._local_resource_owners = {}
        self._host_lock = None
        self.store = None
        self.budget = None
        self.workspace_ownership = None
        self._workspace_contract = None
        self.host_key = str(self.state_dir)
        self._owns_orchestrator = orchestrator is None
        self._shared_runtime_host = runtime_host
        self._shared_hooks_installed = False
        self._before_close_lock = threading.Lock()
        self._before_close_ran = False
        opened_orchestrator = None
        opening_orchestrator = False
        orchestrator_cleanup_receipt = _PreWorkerCleanupReceipt()
        with _INITIALIZING_APPS_LOCK:
            _INITIALIZING_APPS[id(self)] = self
        try:
            self._acquire_host_lock()
            validate_state_dir_before_open(
                self.state_dir,
                has_external_orchestrator=(orchestrator is not None),
            )
            from . import dependency_startup
            control_path = self.state_dir / "control.sqlite3"
            fresh_control = dependency_startup.preflight(control_path)
            if workspace_roots:
                if workspace_registry is None:
                    raise AgentConfigurationError("writable workspace roots require a host-protected shared registry")
                from .workspace_ownership import WorkspaceOwnership
                self.workspace_ownership = WorkspaceOwnership(workspace_roots=workspace_roots,
                    registry=workspace_registry, state_dir=self.state_dir)
                self._workspace_contract = {"roots": list(self.workspace_ownership.roots),
                                            "registry": str(self.workspace_ownership.registry)}
            elif workspace_registry is not None:
                raise AgentConfigurationError("workspace registry requires explicit writable workspace roots")
            self.store = dependency_startup.open_store(control_path, fresh=fresh_control)
            cold_fast_init = False
            store_pool = getattr(self.store, "_pool", None)
            if (
                fresh_control
                and store_pool is not None
                and getattr(store_pool, "durability", None) == "full"
                and sqlite3.connect is _STDLIB_CONNECT
            ):
                with store_pool._write_lock:
                    with store_pool.writer() as wdb:
                        wdb.execute("PRAGMA synchronous = 1")
                        cold_fast_init = True
            try:
                # Publish neither the epoch nor terminal hooks until the epoch is
                # committed while this host still owns the exclusive OS lock.
                self._dependency_epoch = dependency_startup.activate(self.store)
                self._dependency_owner = uuid4().hex
                self.permissions = PermissionJournal(self.store)
                if not fresh_control:
                    self._check_frozen_command_deadlines()
                with self.store._batch_transaction() as db:
                    from .triggers import TriggerJournal
                    self.triggers = TriggerJournal(self.store)
                    self.store.triggers = self.triggers
                    self._triggers_paused = self.triggers.get_paused(db)
                    from .services import ServiceRegistry
                    self.services = ServiceRegistry(self.store)
                    self.store.services = self.services
                    from .task_instances import TaskRegistry
                    self.task_instances = TaskRegistry(self.store)
                    self.store.task_instances = self.task_instances
                    from .supervision import SupervisionLedger
                    self.supervision = SupervisionLedger(self.store)
                    from .native_ownership import NativeOwnershipLedger
                    self.native_ownership = NativeOwnershipLedger(self.store, self.state_dir / "native-receipts")
                    from .control_operations import initialize_control_operations
                    initialize_control_operations(db)
                    from .resource_ownership import initialize_resource_ownership
                    initialize_resource_ownership(db)
            finally:
                if cold_fast_init:
                    with store_pool._write_lock:
                        with store_pool.writer() as wdb:
                            wdb.execute("PRAGMA synchronous = 2")
                            sync_row = wdb.execute("PRAGMA synchronous").fetchone()
                            if sync_row is None or int(sync_row[0]) != 2:
                                raise RuntimeError(
                                    f"failed to restore PRAGMA synchronous=2 on {control_path}: {sync_row!r}"
                                )
            # A reopened host must not widen an unfinished frozen plan's
            # admission contract or invalidate reservations accepted earlier.
            settings = self.spec.to_dict()
            if not fresh_control:
                for plan in self.store.open_plans():
                    if plan["document"].get("workspace_grants") != self._workspace_contract:
                        raise UnsupportedAgentConfiguration("unfinished plans require their original writable workspace grants and registry")
                    if plan["document"].get("host_tools_revision") != self._runtime_host_tools_revision:
                        raise UnsupportedAgentConfiguration("unfinished plans require their original host tool grants revision")
                    roles = plan["document"].get("roles", plan["document"]["agents"])
                    for role, frozen in roles.items():
                        old = frozen["config"]
                        new = settings["agents"].get(role)
                        if new is None:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                        old_c, new_c = old["concurrency"], new["concurrency"]
                        if new_c["session"] != old_c["session"] or new_c["application"] < old_c["application"]:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                        if old_c["agent"] is None and new_c["agent"] is not None:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                        if old_c["agent"] is not None and new_c["agent"] is not None and new_c["agent"] < old_c["agent"]:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                        old_mem = old["resources"]["memory"]["capacity_bytes"]
                        new_mem = new["resources"]["memory"]["capacity_bytes"]
                        if old_mem is None and new_mem is not None:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                        if old_mem is not None and new_mem is not None and new_mem < old_mem:
                            raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
            # Register effective source contents on a new admission. Restart
            # must still recover frozen requests if a source file was removed.
            self.config_version, self._prompt_sources = None, {}
            self.budget = ApplicationBudget(self.state_dir / "budget.sqlite3")
            self.knowledge_store = KnowledgeStore(self.state_dir / "knowledge.sqlite3", _lazy_create=True)
            if orchestrator is not None:
                if not isinstance(orchestrator, Orchestrator):
                    raise TypeError("orchestrator must be an Orchestrator")
                if getattr(orchestrator, "runtime", None) is None:
                    raise ValueError("shared orchestrator must own or attach a Runtime")
                if str(orchestrator.runtime.kernel.db_path) == ":memory:":
                    raise ValueError("shared orchestrator runtime must use a durable SQLite database")
                app_workers = self.spec.to_dict()["defaults"]["concurrency"]["application"]
                host_workers = int(getattr(runtime_host, "worker_count", 0) or 0)
                orchestrator.runtime.register_handlers(
                    {"agent": _execute_agent, "agent_controller": _execute_controller},
                    enable_managed_delivery=True,
                    min_thread_workers=max(64, app_workers * 2 + 32, host_workers * 2 + app_workers + 16),
                    min_child_capacity=max(64, app_workers * 2 + 32),
                )
                self.orchestrator = orchestrator
                self.runtime = orchestrator.runtime
            else:
                app_workers = self.spec.to_dict()["defaults"]["concurrency"]["application"]
                opening_orchestrator = True
                opened_orchestrator = Orchestrator.open_sqlite(
                    self.state_dir / "execution.sqlite3",
                    {"agent": _execute_agent, "agent_controller": _execute_controller},
                    isolation_mode="thread",
                    max_thread_workers=max(64, app_workers * 2 + 32),
                    child_capacity=max(64, app_workers * 2 + 32),
                    max_child_depth=1,
                    managed_delivery=True,
                    _cleanup_receipt=orchestrator_cleanup_receipt,
                )
                self.orchestrator = opened_orchestrator
                opening_orchestrator = False
                self.runtime = self.orchestrator.runtime
            # Agent completion depends on durable lifecycle and result receipts.
            # A Runtime may retain a degraded storage diagnostic for legacy use,
            # but this host must not accept work it cannot settle durably.
            if not self.runtime.settlement_storage.get("available", False):
                failure, = self.runtime.recover_completions()
                raise RuntimeError(f"Agent completion settlement storage is unavailable: {failure['error']}")
            if self.runtime.allow_children and getattr(self.runtime, "_child_service", None) is None:
                raise RuntimeError("Agent child execution journal is unavailable")
            if os.name != "nt":
                for db_name in (
                    "control.sqlite3",
                    "budget.sqlite3",
                    "knowledge.sqlite3",
                    "execution.sqlite3",
                    "execution.sqlite3.delivery.sqlite3",
                    "execution.sqlite3.settlements.sqlite3",
                    "execution.sqlite3.observations.sqlite3",
                ):
                    db_file = self.state_dir / db_name
                    try:
                        st_db = db_file.lstat()
                        if stat.S_ISREG(st_db.st_mode) and st_db.st_uid == os.getuid():
                            os.chmod(db_file, 0o600)
                    except OSError:
                        pass
            if not fresh_control:
                self._check_legacy_execution_completion()
            settings = self.spec.to_dict()
            self._host_memory_capacity = settings["defaults"]["resources"]["memory"]["capacity_bytes"]
            self._host_role_limits = {role: config["concurrency"]["agent"]
                for role, config in settings["agents"].items() if config["concurrency"]["agent"] is not None}
            from .admission import AdmissionPool
            self.admission = AdmissionPool(settings["defaults"]["concurrency"]["application"],
                role_limits=self._host_role_limits, memory_capacity=self._host_memory_capacity)
            from .control_operations import ControlOperations
            self.control_operations = ControlOperations(
                self.store, self.services, self.runtime.kernel, _initialize_schema=False)
            from .resource_ownership import ResourceOwnershipLedger
            self.resource_ownership = ResourceOwnershipLedger(self.store, self.native_ownership,
                uuid4().hex, {"application": settings["defaults"]["concurrency"]["application"],
                                  "roles": self._host_role_limits, "memory": self._host_memory_capacity},
                declared_roles=frozenset(settings["agents"]), _initialize_schema=False)
            from .coordination import RunCoordination
            self.coordination = RunCoordination(self)
            listeners = getattr(self.store, "_commit_listeners", None)
            if isinstance(listeners, list):
                listeners.append(self._notify_invocation_wakeup)
            # The OS lock excludes the old host. Restore every unproven owner
            # before any worker can dispatch, including closed/unknown plans.
            self.resource_ownership.restore(self.admission, self.runtime.kernel)
            self._reconcile_workspaces()
            self._waiting = {}
            if self._owns_orchestrator:
                self.host = OrchestratorHost(self.orchestrator,
                    worker_count=max(5, self.spec.to_dict()["defaults"]["concurrency"]["application"] + 3),
                    progress_hook=self._pump_host_hook, before_runtime_close=self._before_runtime_close)
            else:
                self.host = None
                if self._shared_runtime_host is not None:
                    self._shared_runtime_host.ensure_worker_capacity(
                        max(5, self.spec.to_dict()["defaults"]["concurrency"]["application"] + 3)
                    )
                    self._shared_runtime_host.add_progress_hook(self._pump_host_hook)
                    self._shared_runtime_host.add_before_runtime_close(self._before_runtime_close_once)
                    self._shared_hooks_installed = True
            with _HOSTS_LOCK:
                _HOSTS[self.host_key] = self
            with _INITIALIZING_APPS_LOCK:
                _INITIALIZING_APPS.pop(id(self), None)
        except BaseException as original:
            try:
                # Registration may have been removed just before an
                # interruption; retain this partial owner during cleanup.
                with _INITIALIZING_APPS_LOCK:
                    _INITIALIZING_APPS[id(self)] = self
                # Do not leave a partially initialized app dispatchable if
                # host registration committed just before an interruption.
                with _HOSTS_LOCK:
                    if _HOSTS.get(self.host_key) is self:
                        _HOSTS.pop(self.host_key)
                if self._shared_hooks_installed and self._shared_runtime_host is not None:
                    self._shared_runtime_host.remove_progress_hook(self._pump_host_hook)
                    self._shared_runtime_host.remove_before_runtime_close(self._before_runtime_close_once)
                if opening_orchestrator and opened_orchestrator is None and not orchestrator_cleanup_receipt.confirmed:
                    raise RuntimeError('orchestrator initialization cleanup is unconfirmed')
                if opened_orchestrator is not None:
                    # Keep the returned resource alive with this retained owner
                    # if closing it fails, even before self.orchestrator existed.
                    self._initialization_orchestrator = opened_orchestrator
                    opened_orchestrator.close()
                if self.store is not None:
                    self.store.close()
                if self.budget is not None:
                    self.budget.close()
                if self.workspace_ownership is not None:
                    self.workspace_ownership.close()
                self._release_host_lock()
                with _INITIALIZING_APPS_LOCK:
                    _INITIALIZING_APPS.pop(id(self), None)
            except BaseException as cleanup:
                priority = (cleanup if not isinstance(cleanup, Exception)
                            and isinstance(original, Exception) else original)
                evidence = _InitializationCleanupError(original, cleanup,
                                                       priority.__cause__, priority.__context__)
                BaseException.__context__.__set__(evidence, None)
                raise priority from evidence
            raise

    def _acquire_host_lock(self):
        # A process-owned OS lock has no stale PID timeout or guessed takeover.
        self._host_lock = _lock_host_state(self.state_dir)

    def _check_frozen_command_deadlines(self):
        # Old experimental candidates staged relative-only commands. Never
        # rewrite their immutable SDK identity or dispatch them with a widened
        # cutoff. Completed replay and ordinary legacy SDK commands are valid.
        for row in self.store.pending():
            if row["command"] is not None and row["command"].get("deadline_at") != row["deadline"]:
                raise UnsupportedAgentConfiguration("unfinished Agent command lacks its exact frozen absolute deadline")
        for plan in self.store.open_plans():
            for row in self.store.run_rows(plan["run_id"]):
                if row["command"] is not None and row["command"].get("deadline_at") != row["deadline"]:
                    raise UnsupportedAgentConfiguration("unfinished Agent command lacks its exact frozen absolute deadline")
            controller = self.store.controller(plan["run_id"])
            if controller is not None and controller["state"] not in _TERMINAL:
                root = self.store.get(plan["root_invocation_id"])
                if controller["command"].get("deadline_at") != root["deadline"]:
                    raise UnsupportedAgentConfiguration("unfinished Agent controller lacks its exact frozen absolute deadline")

    def _check_legacy_execution_completion(self):
        # An Agent terminal projection or closed plan alone cannot prove that
        # an old queued SDK execution has stopped. Inspect exact public SDK
        # facts before registering this host or creating its dispatcher.
        for binding in self.store.frozen_execution_commands():
            command = binding["command"]
            if command.get("deadline_at") == binding["deadline"]:
                continue
            try:
                execution = self.runtime.kernel.get(command["execution_id"])
            except Exception as exc:
                raise UnsupportedAgentConfiguration("legacy Agent command has no proven SDK completion") from exc
            if (execution.command.to_dict() != command or
                    execution.state not in {"succeeded", "failed", "cancelled", "timed_out", "dead"}):
                raise UnsupportedAgentConfiguration("legacy Agent command has no proven SDK completion")

    def _release_host_lock(self):
        if self._host_lock is not None:
            os.close(self._host_lock)
            self._host_lock = None

    def agent(self, name: str) -> AgentHandle:
        self.spec.agent(name)
        return AgentHandle(self, name)

    def permissions_status(self, agent: str) -> dict[str, object]:
        """Inspect the durable host decision for a role, including removed roles."""
        with self._lock:
            self._ensure_open()
            with self.store.transaction(_read_only=True) as db:
                return permissions_status(db, agent)

    def revoke_permissions(self, agent: str, *, request_id: str, reason: str | None = None) -> dict[str, object]:
        """Revoke role invocation authority and its existing delegated subtrees."""
        with self._lock:
            self._ensure_open()
            receipt = self.permissions.decide(agent, action="revoke", request_id=request_id, reason=reason)
            # SDK cancellation and native cleanup are separate from this durable
            # decision. Pending/unknown work retains its original identity.
            self._pump()
            return receipt

    def restore_permissions(self, agent: str, *, request_id: str) -> dict[str, object]:
        """Allow future role admission; cancelled attempts remain revoked."""
        with self._lock:
            self._ensure_open()
            return self.permissions.decide(agent, action="restore", request_id=request_id)

    def service_status(self, name):
        self._ensure_open()
        if self.spec.agent(name).to_dict()["lifetime"] != "service":
            raise AgentConfigurationError("agent is not a service")
        return self.services.service_status(name)

    def stop_service(self, name, *, mode=None):
        """Persistently stop accepting; drain or cancel already accepted work."""
        with self._lock:
            self._ensure_open()
            config = self.spec.agent(name).to_dict()
            if config["lifetime"] != "service":
                raise AgentConfigurationError("agent is not a service")
            self.services.stop(name, mode or config["service_stop"]["mode"])
            self._pump()
            return self.services.service_status(name)

    def resume_service(self, name):
        """Explicitly reopen admission; quarantined sessions stay blocked."""
        with self._lock:
            self._ensure_open()
            if self.spec.agent(name).to_dict()["lifetime"] != "service":
                raise AgentConfigurationError("agent is not a service")
            self.services.resume(name)
            self.start()
            return self.services.service_status(name)

    def update_config(self, spec):
        """Use a frozen new version for future requests; active plans keep theirs."""
        if not isinstance(spec, ApplicationSpec):
            raise TypeError("spec must be ApplicationSpec")
        frozen = ApplicationSpec.from_mapping(spec.to_dict())
        with self._lock:
            self._ensure_open()
            if self._read_host_tools_revision() != self._runtime_host_tools_revision:
                raise UnsupportedAgentConfiguration("host tool grants changed; close and reopen the application")
            old_settings = self.spec.to_dict()
            current = old_settings["defaults"]["concurrency"]["application"]
            settings = frozen.to_dict()
            for plan in self.store.open_plans():
                plan_roles = plan["document"].get("roles", plan["document"]["agents"])
                for role, frozen_role in plan_roles.items():
                    new_role = settings["agents"].get(role)
                    if new_role is None:
                        raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
                    if new_role["concurrency"]["session"] != frozen_role["config"]["concurrency"]["session"]:
                        raise UnsupportedAgentConfiguration("unfinished plans require their original host admission limits")
            new_app = settings["defaults"]["concurrency"]["application"]
            if new_app < current:
                raise UnsupportedAgentConfiguration("shrinking host worker capacity requires closing and reopening the host")
            new_mem = settings["defaults"]["resources"]["memory"]["capacity_bytes"]
            if (self._host_memory_capacity is None and new_mem is not None) or (
                self._host_memory_capacity is not None and new_mem is not None and new_mem < self._host_memory_capacity
            ):
                raise UnsupportedAgentConfiguration("shrinking host resource capacity requires closing and reopening the host")
            role_limits = {
                role: config["concurrency"]["agent"]
                for role, config in settings["agents"].items()
                if config["concurrency"]["agent"] is not None
            }
            for role, old_limit in self._host_role_limits.items():
                if role in settings["agents"]:
                    new_limit = role_limits.get(role)
                    if new_limit is not None and new_limit < old_limit:
                        raise UnsupportedAgentConfiguration("shrinking host role limits requires closing and reopening the host")
            for role, old_cfg in old_settings["agents"].items():
                if role in settings["agents"] and old_cfg["concurrency"]["agent"] is None:
                    if settings["agents"][role]["concurrency"]["agent"] is not None:
                        raise UnsupportedAgentConfiguration("shrinking host role limits requires closing and reopening the host")
            version, sources = self._capture_version(frozen)
            previous = (
                self.spec,
                self.config_version,
                self._prompt_sources,
                self._host_memory_capacity,
                dict(self._host_role_limits),
            )
            try:
                self.spec, self.config_version, self._prompt_sources = frozen, version, sources
                self._host_memory_capacity = new_mem
                self._host_role_limits = role_limits
                self.admission.update_limits(
                    active_capacity=new_app,
                    role_limits=role_limits,
                    memory_capacity=new_mem,
                )
                if new_app > current:
                    rhost = self._runtime_host()
                    if rhost is not None:
                        rhost.ensure_worker_capacity(max(rhost.worker_count, new_app + 2))
                    if getattr(self.runtime, "_needs_thread_pool", False) and callable(
                        getattr(self.runtime, "_ensure_thread_pool", None)
                    ):
                        self.runtime._ensure_thread_pool(min_workers=new_app + 16)
                if self._started:
                    self._activate_triggers()
            except BaseException:
                self.spec, self.config_version, self._prompt_sources, self._host_memory_capacity, self._host_role_limits = previous
                self.admission.update_limits(
                    active_capacity=current,
                    role_limits=previous[4],
                    memory_capacity=previous[3],
                )
                raise
            return version

    def triggers_status(self):
        """Inspect automatic admission independently from accepted requests."""
        with self._lock:
            self._ensure_open()
            with self.store.transaction(_read_only=True) as db:
                occurrences = self.triggers.history(db)
            targets = sorted(role for role, config in self.spec.to_dict()["agents"].items()
                             if config["trigger"]["mode"] in {"schedule", "state"})
            return {"paused": self._triggers_paused, "targets": targets, "occurrences": occurrences}

    def pause_triggers(self):
        """Persistently stop automatic admission without cancelling accepted work."""
        with self._lock:
            self._ensure_open()
            with self.store.transaction() as db:
                self.triggers.set_paused(db, True)
            self._triggers_paused = True
            return self.triggers_status()

    def resume_triggers(self):
        """Explicitly resume future events; original occurrence budgets remain."""
        with self._lock:
            self._ensure_open()
            self.start()
            self.config_version, self._prompt_sources = self._capture_version(self.spec)
            self._activate_triggers()
            with self.store.transaction() as db:
                self.triggers.set_paused(db, False)
            self._triggers_paused = False
            return self.triggers_status()

    def __getattr__(self, name: str) -> AgentHandle:
        if name.startswith("_") or "spec" not in self.__dict__:
            raise AttributeError(name)
        try:
            return self.agent(name)
        except (KeyError, AgentConfigurationError) as exc:
            raise AttributeError(name) from exc

    def _read_host_tools_revision(self):
        revision = getattr(self.adapter, "host_tools_revision", None)
        if revision is not None and (type(revision) is not str or not revision.strip()):
            raise AgentConfigurationError("adapter host_tools_revision must be a nonempty string or null")
        return revision

    def _resolve_workspace(self, config):
        settings = config["workspace"]
        if settings["mode"] == "private":
            if settings != agent_defaults()["workspace"]:
                raise AgentConfigurationError("private workspace does not accept path or shared directories")
            return {"primary": None, "shared": (), "roots": ()}
        if self.workspace_ownership is None:
            raise UnsupportedAgentConfiguration("writable workspaces require explicit host roots and a shared registry")
        # Native commands are outside SDK file grants. Only admit MCP tools
        # that the host separately trusts to preserve workspace ownership.
        tools = config["tools"]
        workspace_mcp = getattr(self.adapter, "allows_workspace_mcp", None)
        if tools["shell"] or (tools["mcp"] and (
                self._read_host_tools_revision() is None
                or not callable(workspace_mcp)
                or workspace_mcp(tools["mcp"]) is not True)):
            raise UnsupportedAgentConfiguration("writable workspaces require explicit host grants for MCP and deny shell")
        return self.workspace_ownership.resolve(settings)

    def _reconcile_workspaces(self):
        if self.workspace_ownership is None:
            return
        from .workspace_ownership import WorkspaceBusyError
        with self._resources_lock:
            # Keep the snapshot and reconciliation atomic with local retirement.
            for pending in self.workspace_ownership.pending_own():
                identity = pending["identity"]
                if identity["invocation_id"] in self._local_resource_owners:
                    continue
                # The exclusive state host lock excludes the old local driver.
                # The original native/effect evidence must independently prove
                # cleanup; an expired deadline or a free OS lock is insufficient.
                try:
                    self.workspace_ownership.reconcile(identity,
                        proof_callback=lambda saved: self.resource_ownership._proof(saved, self.runtime.kernel))
                except WorkspaceBusyError:
                    pass

    def _validate_executable(self, config):
        if self._read_host_tools_revision() != self._runtime_host_tools_revision:
            raise UnsupportedAgentConfiguration("host tool grants changed; close and reopen the application")
        validate = getattr(self.adapter, "validate_configuration", None)
        if callable(validate):
            validate(config)
        defaults = agent_defaults()
        implemented = {"tags", "soul", "prompt", "runtime", "files", "tools", "output", "budget", "concurrency", "resources", "dependencies", "inputs", "trigger", "knowledge", "completion", "access", "lifetime", "instance", "session", "mailbox", "service_stop", "supervision", "recovery", "workspace"}
        for name in defaults:
            if name not in implemented and config[name] != defaults[name]:
                raise UnsupportedAgentConfiguration(f"{name}: executable behavior is not implemented")
        if config["recovery"]["technical_retries"]:
            capabilities = getattr(self.adapter, "capabilities", None)
            report = capabilities() if callable(capabilities) else None
            if not isinstance(report, dict) or report.get("technical_retries") != "verified_native_prelaunch":
                raise UnsupportedAgentConfiguration("adapter lacks verified native prelaunch retries")
        if config["lifetime"] == "task" and config["service_stop"] != defaults["service_stop"]:
            raise UnsupportedAgentConfiguration("service_stop applies only to services")
        if config["instance"]["mode"] != "keyed" and config["instance"]["key"] is not None:
            raise AgentConfigurationError("instance.key applies only to keyed instances")
        if config["lifetime"] == "task":
            if config["session"]["mode"] != "keyed" and config["session"]["key"] is not None:
                raise AgentConfigurationError("task session.key applies only to keyed sessions")
        if config["lifetime"] == "service" or (self.task_instances.enabled(config) and config["session"]["mode"] != "new"):
            capabilities = getattr(self.adapter, "capabilities", None)
            report = capabilities() if callable(capabilities) else None
            if not isinstance(report, dict) or report.get("resume") is not True:
                raise UnsupportedAgentConfiguration("services and continuing task sessions require declared same-session runtime resume support")
        triggers = {"inputs_ready", "call", "schedule", "state"}
        if config["lifetime"] == "service":
            triggers.add("message")
        if config["trigger"]["mode"] not in triggers:
            raise UnsupportedAgentConfiguration("message triggers require a service")
        if (config["concurrency"]["session"] != 1 or config["concurrency"]["application"] !=
                self.spec.to_dict()["defaults"]["concurrency"]["application"]):
            raise UnsupportedAgentConfiguration("concurrency limits must use the configured application limit and one writer per session")
        if config["budget"]["tokens"] is not None:
            from .opencode import OpenCodeAdapter
            if type(unwrap_adapter(self.adapter)) is not OpenCodeAdapter:
                raise UnsupportedAgentConfiguration("token budgets require the SDK-owned OpenCode proxy")
            policy = getattr(self.adapter, "token_budget_policy", None) or getattr(unwrap_adapter(self.adapter), "token_budget_policy", None)
            if not callable(policy):
                raise UnsupportedAgentConfiguration("runtime has no trusted token budget policy")
            from .token_budget import validate_policy
            validate_policy(policy(config))
        if config["files"]["mode"] == "strict":
            # No trusted native backend is registered. Adapter declarations
            # cannot turn this host's tool boundary into process isolation.
            negotiate_isolation(IsolationRequirement("strict"), RuntimeCapabilities(sdk_file_tools=True))
        # The host's roots bound declarations; Agent configuration cannot add
        # host roots or grant access to private Agent control/runtime state.
        workspace = self._resolve_workspace(config)
        FileTools(Path(workspace["primary"] or self.state_dir), config["files"],
                  shared_roots=self._shared_roots, writable_roots=workspace["shared"])
        if not config["runtime"]["model"]:
            raise AgentConfigurationError("runtime.model is required before execution")
        if config["completion"]["mode"] == "goal":
            if not self.validators.contains(config["completion"]["validator"]):
                raise AgentConfigurationError("completion.validator must name a registered host validator")
            capabilities = getattr(self.adapter, "capabilities", None)
            report = capabilities() if callable(capabilities) else None
            if not isinstance(report, dict) or report.get("resume") is not True:
                raise UnsupportedAgentConfiguration("goal completion requires declared same-session runtime resume support")
        try:
            ScopedKnowledge(self.knowledge_store, config["knowledge"], lambda: False)
        except ValueError as exc:
            raise AgentConfigurationError("knowledge: invalid exact namespace grant") from exc

    def _read_prompt_source(self, label, value):
        """Read a soul/prompt file. Relative paths must stay inside ``base_dir``.

        An absolute path is an explicit host declaration and is read as given.
        """
        path = Path(value)
        if path.is_absolute():
            return path.read_text(encoding="utf-8")
        base = self.base_dir.resolve()
        target = (base / path).resolve()
        try:
            target.relative_to(base)
        except ValueError:
            raise AgentConfigurationError(f"{label}: relative path must stay inside base_dir") from None
        return target.read_text(encoding="utf-8")

    def _capture_version(self, spec):
        sources = {}
        for role, config in spec.to_dict()["agents"].items():
            chunks = []
            for field in ("soul", "prompt"):
                if config[field] is not None:
                    chunks.append(self._read_prompt_source(f"agents.{role}.{field}", config[field]))
            sources[role] = "\n\n".join(chunks)
        # Content comparison is performed by the control store. No derived
        # digest is required; edits in place still create a distinct version.
        document = {"application": spec.to_dict(), "prompt_sources": sources,
                    "host_tools_revision": self._runtime_host_tools_revision}
        if self._workspace_contract is not None:
            document["workspace_grants"] = self._workspace_contract
        version = self.store.config(document)
        return version, sources

    def _prompt(self, role, config, input):
        text = self._prompt_sources[role]
        if not text and input in (None, "", {}, []):
            raise AgentConfigurationError("prompt or invocation input must provide task instructions")
        return text

    def _plan(self, name, input):
        """Freeze reachable automatic roles before accepting the external root.

        No source file is consulted while consuming a result. Entry roles without
        dependencies require an explicit host call and cannot start in a loop.
        """
        agents = self.spec.to_dict()["agents"]
        selected = {name}
        while True:
            additions = {role for role, config in agents.items()
                         if role not in selected and config["trigger"]["mode"] == "inputs_ready"
                         and _dependencies(config) & selected}
            if not additions:
                break
            selected.update(additions)
        for role in selected:
            if role != name and agents[role]["lifetime"] == "service":
                raise UnsupportedAgentConfiguration("automatic service dependencies require an explicit keyed service submission")
            missing = _dependencies(agents[role]) - selected
            if missing:
                raise AgentConfigurationError(f"agents.{role}: dependencies outside this root graph: {sorted(missing)}")
        frozen = {}
        for role in sorted(selected):
            config = agents[role]
            self._validate_executable(config)
            frozen[role] = {"config": config, "prompt": self._prompt(role, config, input if role == name else config["inputs"])}
        result = {"root": name, "agents": frozen, "host_tools_revision": self._runtime_host_tools_revision}
        if self._workspace_contract is not None:
            result["workspace_grants"] = self._workspace_contract
        if (any(config["access"][action] for config in agents.values()
                for action in ("invoke", "send", "read_artifacts", "cancel", "resume"))
                or any(config["recovery"]["rework"] is not None for config in agents.values())):
            roles = {}
            for role, config in agents.items():
                self._validate_executable(config)
                roles[role] = {"config": config, "prompt": self._prompt_sources[role]}
            result.update(coordination="children-v1", roles=roles)
        return result

    def _task_backend(self, config):
        adapter = type(self.adapter)
        return encode([config["runtime"]["name"], adapter.__module__, adapter.__qualname__])

    @staticmethod
    def _task_workspace(resolved):
        primary = resolved["primary"]
        if primary is None:
            return None
        try:
            parts = FileTools._parts(str(primary), absolute=True)
            if FileTools._supported():
                fd = FileTools._open_root(parts)
                os.close(fd)
            else:
                probe = Path("/")
                for part in parts:
                    probe = probe / part
                    if stat.S_ISLNK(os.lstat(probe).st_mode):
                        raise UnsupportedAgentConfiguration("workspace path must not contain symlinks")
            canonical_path = str(Path(primary).resolve(strict=True))
        except UnsupportedAgentConfiguration:
            raise
        except (OSError, ValueError) as exc:
            raise UnsupportedAgentConfiguration("workspace path must exist without symlinks") from exc
        if canonical_path != "/" + "/".join(parts):
            raise UnsupportedAgentConfiguration("workspace path must be canonical without symlinks")
        marker = Path(canonical_path) / ".sdk-workspace-id"
        try:
            info = os.lstat(marker)
        except FileNotFoundError:
            ws_id = uuid4().hex
            try:
                mfd = os.open(
                    marker,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600,
                )
            except FileExistsError:
                info = os.lstat(marker)
            else:
                try:
                    os.write(mfd, (ws_id + "\n").encode("ascii"))
                finally:
                    os.close(mfd)
                return {"version": "sdk-workspace-v2", "path": canonical_path, "workspace_id": ws_id}
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise UnsupportedAgentConfiguration("workspace identity marker must be a regular file, not a symlink")
        mfd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            finfo = os.fstat(mfd)
            if not stat.S_ISREG(finfo.st_mode):
                raise UnsupportedAgentConfiguration("workspace identity marker must be a regular file")
            ws_id = os.read(mfd, 128).decode("ascii").strip()
        except UnicodeDecodeError as exc:
            raise UnsupportedAgentConfiguration("invalid workspace identity marker") from exc
        finally:
            os.close(mfd)
        if not ws_id or any(ch not in "0123456789abcdefABCDEF-" for ch in ws_id):
            raise UnsupportedAgentConfiguration("invalid workspace identity marker")
        return {"version": "sdk-workspace-v2", "path": canonical_path, "workspace_id": ws_id}

    @classmethod
    def from_file(
        cls,
        path: str | Path,
        *,
        model: str | None = None,
        state_dir: str | Path = "./.dispatcher-state",
        adapter=None,
        base_dir: str | Path | None = None,
        validators=None,
        shared_roots=None,
        workspace_roots=None,
        workspace_registry=None,
        preflight: bool = True,
        allow_internal_calls: bool = False,
        orchestrator: Orchestrator | None = None,
        runtime_host=None,
    ) -> AgentApp:
        """Load an ApplicationSpec from YAML and construct an AgentApp."""
        file_path = Path(path).absolute()
        spec = ApplicationSpec.from_yaml(file_path)
        return cls(
            spec,
            model=model,
            state_dir=state_dir,
            adapter=adapter,
            base_dir=file_path.parent if base_dir is None else base_dir,
            validators=validators,
            shared_roots=shared_roots,
            workspace_roots=workspace_roots,
            workspace_registry=workspace_registry,
            preflight=preflight,
            allow_internal_calls=allow_internal_calls,
            orchestrator=orchestrator,
            runtime_host=runtime_host,
        )

    from_yaml = from_file

    def preflight(
        self,
        *,
        target_agent: str | None = None,
        check_env: bool = True,
        raise_on_error: bool = True,
    ) -> list[DiagnosticItem]:
        """Run side-effect-free preflight checks for this application."""
        diagnostics = run_preflight(
            self.spec,
            state_dir=self.state_dir,
            base_dir=self.base_dir,
            adapter=self.adapter,
            check_env=check_env,
            check_state_dir=True,
            check_lock=self._host_lock is None,
            target_agent=target_agent,
        )
        if raise_on_error and any(item.severity == "error" for item in diagnostics):
            raise PreflightError(diagnostics)
        return diagnostics

    def _resolve_invoke_target(self, name: Any, input: Any) -> tuple[str, Any]:
        spec = self.__dict__.get("spec")
        if spec is None:
            if not isinstance(name, str):
                raise AgentConfigurationError("agent name must be a string")
            return name, input
        agents = spec.to_dict()["agents"]
        if name is None:
            if len(agents) == 1:
                return next(iter(agents)), input
            raise AgentConfigurationError("agent name is required when multiple agents are configured")
        if input is None and len(agents) == 1 and (not isinstance(name, str) or name not in agents):
            return next(iter(agents)), name
        if not isinstance(name, str):
            raise AgentConfigurationError("agent name must be a string")
        return name, input

    def invoke(self, name: Any = None, input: Any = None, *, request_id: str | None = None,
               session_key: str | None = None, resume_from: str | None = None) -> Invocation:
        name, input = self._resolve_invoke_target(name, input)
        with self._lock:
            self._ensure_open()
            if self._read_host_tools_revision() != self._runtime_host_tools_revision:
                raise UnsupportedAgentConfiguration("host tool grants changed; close and reopen the application")
            if resume_from is not None and (type(resume_from) is not str or not resume_from.strip()):
                raise ValueError("resume_from must be an invocation ID")
            if request_id is not None:
                if type(request_id) is not str or not request_id.strip():
                    raise ValueError("request_id must be a nonempty string")
                if request_id.startswith("agent-trigger:"):
                    raise ValueError("agent-trigger: request IDs are reserved for host trigger occurrences")
                old = self.store.by_request(request_id)
                if old is not None:
                    if (old["agent"] != name or encode(old["input"]) != encode(input)
                            or old["content"].get("resume_from") != resume_from):
                        raise AgentConflictError("request_id already has different invocation content")
                    if old.get("task") is not None:
                        self.task_instances.validate_replay(old, session_key, frozen_epoch=old["task"]["epoch"])
                    else:
                        self.services.validate_replay(old, session_key)
                    self._submit_root(old)
                    self.start()
                    return Invocation(self, old["invocation_id"])
            if self.permissions_status(name)["denied"]:
                raise PermissionRevokedError("agent permissions have been revoked")
            config = self.spec.agent(name).to_dict()
            self._validate_executable(config)
            session_handoff = None
            if resume_from is not None:
                if not self.task_instances.enabled(config) or config["session"]["mode"] == "new":
                    raise UnsupportedAgentConfiguration("session handoff requires a continuing task session")
                session_handoff = (resume_from, self._task_backend(config),
                                   self._task_workspace(self._resolve_workspace(config)))
            self.config_version, self._prompt_sources = self._capture_version(self.spec)
            plan = self._plan(name, input)
            if _dependencies(config):
                raise UnsupportedAgentConfiguration("a host entry must have no unresolved Agent dependencies")
            if self._started:
                self._activate_triggers()
            else:
                # A validated host call explicitly starts this foreground host.
                # Trigger activation precedes the source root acceptance.
                self.start()
            row = self.store.accept(uuid4().hex if request_id is None else request_id, name, self.config_version,
                                    config, input, plan["agents"][name]["prompt"], plan=plan, session_key=session_key,
                                    session_handoff=session_handoff, _commit_gate=self._runtime_host())
            self._submit_root(row)
            self.start()
            return Invocation(self, row["invocation_id"])

    def run_once(
        self,
        name: Any = None,
        input: Any = None,
        *,
        timeout: float = 120.0,
        request_id: str | None = None,
        session_key: str | None = None,
        resume_from: str | None = None,
    ) -> Any:
        """Invoke an agent once and synchronously wait for its output."""
        if type(timeout) not in (int, float) or not 0 < timeout < float("inf"):
            raise ValueError("timeout must be finite and positive")
        return self.invoke(
            name,
            input,
            request_id=request_id,
            session_key=session_key,
            resume_from=resume_from,
        ).wait(timeout=timeout)

    def invocation(self, invocation_id: str) -> Invocation:
        self._ensure_open()
        self.store.get(invocation_id)
        return Invocation(self, invocation_id)

    def run(self, run_id: str) -> AgentRun:
        self._ensure_open()
        plan = self.store.plan(run_id)
        if plan is None:
            raise KeyError(run_id)
        return AgentRun(self, run_id, plan["root_invocation_id"])

    def list_invocations(self, *, agent: str | None = None, run_id: str | None = None,
                         after: str | None = None, limit: int = 50) -> dict:
        """List the host's invocation projections ordered by creation and ID."""
        self._ensure_open()
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        for value in (agent, run_id, after):
            if value is not None and (type(value) is not str or not value.strip()):
                raise ValueError("invocation filters and cursor must be nonempty strings")
        page, next_cursor = self.store.invocation_page(agent=agent, run_id=run_id, after=after, limit=limit)
        configured = self.spec.to_dict()["agents"]
        deadline = time.monotonic() + .1
        with self.runtime.kernel._caller_control_deadline(deadline):
            for row in page:
                row["configured"] = row["agent"] in configured
                row["execution_state"] = None
                if row["execution_id"] is not None:
                    try:
                        row["execution_state"] = self.runtime.kernel.get(row["execution_id"]).state
                    except (ExecutionNotFoundError, TimeoutError):
                        row["execution_state"] = "unknown"
        return {"invocations": page, "next_cursor": next_cursor}

    def _token_scopes(self, row):
        ancestors = self._ancestors(row)
        scopes = (["agents"] if ancestors[-1]["config"]["budget"]["tokens"] is not None else [])
        scopes.extend("invocation:" + item["invocation_id"] for item in reversed(ancestors)
                      if item["config"]["budget"]["tokens"] is not None)
        return scopes

    def _charge(self, row, unit, request_id, *, allow_settled):
        scopes = ["agents", *("invocation:" + item["invocation_id"] for item in reversed(self._ancestors(row)))]
        self.budget._charge_agent_scopes(row["run_id"], scopes, unit, request_id,
                                         allow_settled=allow_settled)

    def _model_turn_available(self, run_id, scope):
        budget = self.budget.inspect(run_id, scope, "model_turns")
        if budget["admission_blocked"]:
            return False
        if "allowance" in budget and budget["allowance"] is None:
            return True
        return (budget["available"] or 0) >= 1

    def _ancestors(self, row):
        """The logical caller chain, including self; Kernel parent is separate."""
        rows, seen = [], set()
        while row is not None:
            if row["invocation_id"] in seen:
                raise RuntimeError("logical invocation ancestry cycle")
            seen.add(row["invocation_id"])
            rows.append(row)
            parent = row["parent_invocation_id"]
            row = None if parent is None else self.store.get(parent)
        return rows

    def _cancel_revoked_unstarted(self, row):
        """Cancel a proven unstarted invocation and its exact mailbox atomically."""
        if row["content"].get("origin") is not None:
            verdict = self.coordination.admission(row)
            if verdict == "pending":
                return
            if verdict != "admitted":
                # An uncertain admission cannot release its mailbox barrier.
                self.store.finish(row["invocation_id"], "recovery_required", {
                    "status": "recovery_required", "value": {"failure": {"code": "admission_unknown"}}})
                return
        identity = row["invocation_id"]
        service, task = row.get("service"), row.get("task")
        active = ((service is not None and service["state"] == "active") or
                  (task is not None and task["state"] == "active"))
        if active:
            # A claim can survive a host crash before command staging. Release
            # only if public SDK records and Agent-owned ledgers all prove no
            # runtime submission or resource ownership for this exact identity.
            try:
                self.runtime.kernel.get("agent:" + identity)
            except ExecutionNotFoundError:
                execution_absent = True
            else:
                execution_absent = False
            try:
                self.runtime.kernel.get_effect("runtime:" + identity)
            except KeyError:
                effect_absent = True
            else:
                effect_absent = False
            receipt_absent = self.orchestrator.get_command_receipt(row["run_id"], "admit:" + identity) is None
            with self._resources_lock:
                local_absent = identity not in self._local_resource_owners
            if not (execution_absent and effect_absent and receipt_absent and local_absent):
                self.store.finish(identity, "recovery_required", {"status": "recovery_required", "value": {
                    "failure": {"code": "unstarted_cleanup_unknown"}}})
                return
        with self.store.transaction() as db:
            table = self.store._table(db, identity)
            current = db.execute(f"SELECT state,command,result FROM {table} WHERE invocation_id=?", (identity,)).fetchone()
            if current["command"] is not None or current["result"] is not None:
                return
            service = self.services.metadata(db, identity)
            task = self.task_instances.metadata(db, identity)
            if active:
                uncertain = (db.execute("SELECT 1 FROM agent_resource_ownership WHERE invocation_id=? LIMIT 1", (identity,)).fetchone()
                    or db.execute("SELECT 1 FROM agent_native_ownership WHERE invocation_id=? LIMIT 1", (identity,)).fetchone())
                if uncertain:
                    result = {"status": "recovery_required", "value": {"failure": {"code": "unstarted_cleanup_unknown"}}}
                    db.execute(f"UPDATE {table} SET state='recovery_required',result=? WHERE invocation_id=?", (encode(result), identity))
                    self.store._record_terminal(db, identity)
                    return
            if service is not None:
                valid = (service["state"] == "queued" and service["owner"] != identity and service["instance_owner"] != identity) or (
                    active and service["state"] == "active" and service["owner"] == identity
                    and (service["instance_id"] is None or service["instance_owner"] == identity)
                    and not service["quarantined"] and not service["instance_quarantined"])
                if not valid:
                    if active:
                        result = {"status": "recovery_required", "value": {"failure": {"code": "unstarted_cleanup_unknown"}}}
                        db.execute(f"UPDATE {table} SET state='recovery_required',result=? WHERE invocation_id=?", (encode(result), identity))
                        self.store._record_terminal(db, identity)
                    return
            if task is not None:
                valid = (task["state"] in ("queued", "unadmitted") and task["owner"] != identity) or (
                    active and task["state"] == "active" and task["owner"] == identity and not task["quarantined"])
                if not valid:
                    if active:
                        result = {"status": "recovery_required", "value": {"failure": {"code": "unstarted_cleanup_unknown"}}}
                        db.execute(f"UPDATE {table} SET state='recovery_required',result=? WHERE invocation_id=?", (encode(result), identity))
                        self.store._record_terminal(db, identity)
                    return
            if service is not None:
                if service["state"] == "active":
                    db.execute("UPDATE agent_service_sessions SET owner=NULL WHERE session_scope_id=? AND owner=?", (service["session_scope_id"], identity))
                    if service["instance_id"] is not None:
                        db.execute("UPDATE agent_service_instances SET owner=NULL WHERE instance_id=? AND owner=?", (service["instance_id"], identity))
                db.execute("UPDATE agent_service_messages SET state='cancelled' WHERE invocation_id=?", (identity,))
            if task is not None:
                if task["state"] == "active":
                    db.execute("UPDATE agent_task_instances SET owner=NULL WHERE instance_id=? AND owner=?", (task["instance_id"], identity))
                db.execute("UPDATE agent_task_messages SET state='cancelled' WHERE invocation_id=?", (identity,))
            result = {"status": "cancelled", "value": {"outcome": "failed", "failure": {"code": "agent_permissions_revoked"}}}
            db.execute(f"UPDATE {table} SET state='cancelled',result=? WHERE invocation_id=?", (encode(result), identity))
            self.store._record_terminal(db, identity)

    def _runtime_host(self):
        return self.host.runtime_host if self.host is not None else self._shared_runtime_host

    def _submit_root(self, row):
        # A replay can submit an already accepted root as well. Keep its
        # submission ordered against host failure without holding the host
        # state lock during SDK or storage calls.
        host_getter = getattr(self, "_runtime_host", None)
        host = host_getter() if callable(host_getter) else getattr(getattr(self, "host", None), "runtime_host", None)
        if host is None:
            return self._submit(row)
        identity = ("submission", row["request_id"], row["invocation_id"])
        attempt = object()
        owner = None
        try:
            try:
                owner = host._begin_root_commit(identity, _attempt=attempt)
            except BaseException as begin_error:
                fence = getattr(host, "_root_commit_begin_failed", None)
                if fence is not None:
                    try:
                        fence(identity, _attempt=attempt)
                    except BaseException as cleanup_error:
                        evidence = _RootSubmissionCleanupError(begin_error, cleanup_error)
                        selected = (cleanup_error if not isinstance(cleanup_error, Exception)
                                    and isinstance(begin_error, Exception) else begin_error)
                        raise selected.with_traceback(selected.__traceback__) from evidence
                raise
            host._ack_root_commit(owner, _attempt=attempt)
            result = self._submit(row)
        except BaseException as body_error:
            if owner is None:
                raise
            try:
                host._end_root_commit(owner, complete=True)
            except BaseException as cleanup_error:
                evidence = _RootSubmissionCleanupError(body_error, cleanup_error)
                selected = (cleanup_error if not isinstance(cleanup_error, Exception)
                            and isinstance(body_error, Exception) else body_error)
                raise selected.with_traceback(selected.__traceback__) from evidence
            raise
        else:
            host._end_root_commit(owner, complete=True)
            return result

    def _submit(self, row):
        row = self.store.get(row["invocation_id"])
        if row["state"] in _TERMINAL:
            return
        root = self.store.get(row["root_invocation_id"])
        if (
            row["state"] == "staged"
            and row["command"] is not None
            and row.get("service") is None
            and row.get("task") is None
            and self.coordination.enabled(row["run_id"])
        ):
            self.coordination.submit_controller(root)
            return
        scopes = []
        for unit in ("agent_calls", "model_turns"):
            scopes.extend([
                {"run_id": row["run_id"], "owner": "agents", "unit": unit,
                 "allowance": root["config"]["budget"][unit], "deadline": root["deadline"]},
                {"run_id": row["run_id"], "owner": "invocation:" + row["invocation_id"], "unit": unit,
                 "allowance": row["config"]["budget"][unit], "deadline": row["deadline"]}])
        for owner, config, deadline in (
                ("agents", root["config"], root["deadline"]),
                ("invocation:" + row["invocation_id"], row["config"], row["deadline"])):
            if config["budget"]["tokens"] is not None:
                scopes.append({"run_id": row["run_id"], "owner": owner, "unit": "tokens",
                               "allowance": config["budget"]["tokens"], "deadline": deadline})
        self.budget._ensure_scopes(scopes)
        fast_orch = self._owns_orchestrator and type(self.orchestrator) is Orchestrator
        if not (
            fast_orch
            and Orchestrator.create_run is _BASE_ORCH_CREATE_RUN
            and "create_run" not in vars(self.orchestrator)
            and row["run_id"] in self._created_orchestrator_runs
        ):
            self.orchestrator.create_run(row["run_id"], command_id="create", input=root["input"],
                definition={"kind": "agent-control-v1", "invocation_id": root["invocation_id"],
                            "config_version": root["config_version"], "deadline": root["deadline"]})
            if fast_orch and len(self._created_orchestrator_runs) < 4096:
                self._created_orchestrator_runs.add(row["run_id"])
        if row["permission_revocation"] is not None and row["command"] is None:
            self._cancel_revoked_unstarted(row)
            return
        if row.get("service") is not None and not self.services.claim(row):
            return
        if row.get("task") is not None:
            if row["state"] == "admission_pending":
                self.coordination.submit(row)
                row = self.store.get(row["invocation_id"])
                if row["state"] != "accepted":
                    return
            authorized = self._task_authorized_nodes()
            from .task_instances import TaskInstanceError
            try:
                if not self.task_instances.claim(row, authorized_nodes=authorized):
                    return
            except TaskInstanceError:
                self.task_instances.discard_unstarted(row, "task_mailbox_rejected", authorized_nodes=authorized)
                return
        if self.coordination.enabled(row["run_id"]):
            if row["cancel_requested"] or time.time() >= row["deadline"]:
                if row["command"] is None:
                    self.store.finish(row["invocation_id"], "cancelled", {"status": "cancelled", "value": None})
                return
            if row["state"] == "admission_pending":
                self.coordination.submit(row)
                row = self.store.get(row["invocation_id"])
                if row["state"] != "accepted":
                    return
            if row["command"] is None:
                if any(not self._model_turn_available(row["run_id"], "invocation:" + item["invocation_id"])
                       for item in self._ancestors(row)):
                    self.store.finish(row["invocation_id"], "failed", {"status": "failed", "value": {
                        "outcome": "failed", "failure": {"code": "model_turn_budget_exhausted"}}})
                    return
                try:
                    self._charge(row, "agent_calls", row["invocation_id"], allow_settled=True)
                except BudgetError:
                    self.store.finish(row["invocation_id"], "failed", {"status": "failed", "value": {
                        "outcome": "failed", "failure": {"code": "agent_call_budget_exhausted"}}})
                    return
            self.coordination.submit(row)
            return
        if row["command"] is None:
            if row["cancel_requested"] or time.time() >= row["deadline"]:
                self.store.finish(row["invocation_id"], "cancelled", {"status": "cancelled", "value": None})
                return
            call_id = row["invocation_id"]
            try:
                self._charge(row, "agent_calls", call_id, allow_settled=True)
            except BudgetError:
                self.store.finish(call_id, "failed", {"status": "failed", "value": {
                    "outcome": "failed", "failure": {"code": "agent_call_budget_exhausted"}}})
                return
            command = self.runtime.command("agent", execution_id="agent:" + call_id,
                idempotency_key="agent:" + call_id, correlation_id=row["run_id"],
                causation_id=(None if row["parent_invocation_id"] is None else "agent:" + row["parent_invocation_id"]),
                payload={"host_key": self.host_key, "invocation_id": call_id},
                timeout_seconds=max(.001, row["deadline"] - time.time()),
                deadline_at=row["deadline"],
                retry_policy=RetryPolicy(max_attempts=1))
            self.store.stage(call_id, command.to_dict(), self.orchestrator.get_run(row["run_id"])["revision"])
            row = self.store.get(call_id)
        admit_id = "admit:" + row["invocation_id"]
        receipt = self.orchestrator.get_command_receipt(row["run_id"], admit_id)
        if receipt is None:
            # A definite revision conflict has no accepted receipt. Preserve the
            # exact execution command; only refresh its unaccepted CAS precondition.
            revision = self.orchestrator.get_run(row["run_id"])["revision"]
            self.store.revise_stage(row["invocation_id"], revision)
            try:
                self.orchestrator.apply_operations(row["run_id"], command_id=admit_id,
                    expected_revision=revision, operations=[
                        {"kind": "add_task", "task_id": row["invocation_id"], "command": row["command"]},
                        {"kind": "dispatch", "task_id": row["invocation_id"]}])
            except RevisionConflict:
                return  # retained staged intent is retried by the next host pump
        self.store.mark_submitted(row["invocation_id"])
        host_getter = getattr(self, "_runtime_host", None)
        host = host_getter() if callable(host_getter) else getattr(getattr(self, "host", None), "runtime_host", None)
        if host is not None:
            host.wake(row["run_id"])

    def _notify_invocation_wakeup(self):
        cond = getattr(self, "_invocation_wakeup", None)
        if cond is not None:
            with cond:
                self._invocation_seq = getattr(self, "_invocation_seq", 0) + 1
                cond.notify_all()
        coord = getattr(self, "coordination", None)
        state_wake = None if coord is None else getattr(coord, "_state_wakeup", None)
        if state_wake is not None:
            state_wake.set()

    def _reconcile_one(self, invocation_id, *, _row=None):
        with self._lock, _batch_read_scope(self.store):
            self._ensure_open()
            row = _row if _row is not None else self.store.get(invocation_id)
            if row["result"] is not None:
                if self.store.plan(row["run_id"]) is None and row["state"] != "recovery_required":
                    if self._finish_sdk(row, row["state"]):
                        self._notify_invocation_wakeup()
                return
            if row["state"] in {"accepted", "staged", "admission_pending"}:
                old_state, old_command = row["state"], row["command"]
                self._submit(row)
                row = self.store.get(invocation_id)
                if row["state"] != old_state or row["command"] != old_command:
                    self._notify_invocation_wakeup()
            if row["command"] is None:
                return
            if self.coordination.enabled(row["run_id"]):
                self._reconcile_child(row)
                return
            try:
                state = self.orchestrator._consume_synchronized_projection(
                    row["command"]["execution_id"], row["command"], row["run_id"], invocation_id)
                if state is None:
                    self.orchestrator.sync_execution(row["command"]["execution_id"])
                    state = self.orchestrator.get_run(row["run_id"])
            except ExecutionNotFoundError:
                # The durable Orchestrator dispatch intent may still be in its
                # outbox. This is pending submission, not a missing result.
                host_getter = getattr(self, "_runtime_host", None)
                host = host_getter() if callable(host_getter) else getattr(getattr(self, "host", None), "runtime_host", None)
                if host is not None:
                    host.wake(row["run_id"])
                return
            attempt = state["tasks"][invocation_id]["attempts"][-1]
            if (attempt["state"] == "cancelled" or
                    (attempt.get("kernel_snapshot") or {}).get("recovery_target_state") == "cancelled"):
                was_cancelled = bool(row["cancel_requested"])
                self.store.cancel(invocation_id)
                row = self.store.get(invocation_id)
                if not was_cancelled and row["cancel_requested"]:
                    self._notify_invocation_wakeup()
            if attempt["state"] == "recovery_required":
                self.store.finish(invocation_id, "recovery_required", {"status": "recovery_required", "value": None})
                self._notify_invocation_wakeup()
                return
            if row["cancel_requested"] and attempt["result"] is None:
                execution = self.runtime.kernel.get(row["command"]["execution_id"])
                if self._cooperative_cancel_pending(row, execution):
                    return
                should_wake = True
                try:
                    self.runtime.cancel(execution.execution_id, expected_revision=execution.revision, reason="agent invocation cancelled")
                    self._notify_invocation_wakeup()
                except EffectRecoveryRequiredError:
                    # Revocation cannot prove that an admitted external effect
                    # did not commit. Preserve the SDK recovery obligation and
                    # let callers inspect durable facts instead of replaying it.
                    self.orchestrator.sync_execution(execution.execution_id)
                    self.store.finish(invocation_id, "recovery_required", {"status": "recovery_required", "value": None})
                    self._notify_invocation_wakeup()
                except InvalidStateTransitionError:
                    should_wake = False
                except CASConflictError:
                    pass  # Re-read this exact execution on the next host pump.
                except (TimeoutError, sqlite3.OperationalError) as exc:
                    from .._sqlite_errors import is_sqlite_contention
                    if not (isinstance(exc, TimeoutError) or is_sqlite_contention(exc)):
                        raise
                    should_wake = False
                if should_wake:
                    host_getter = getattr(self, "_runtime_host", None)
                    host = host_getter() if callable(host_getter) else getattr(getattr(self, "host", None), "runtime_host", None)
                    if host is not None:
                        host.wake(row["run_id"])
                return
            if attempt["result"] is not None:
                result = attempt["result"]
                outcome = result.get("value") or {}
                terminal = ("cancelled" if row["cancel_requested"] or result["status"] == "cancelled" else
                    "succeeded" if result["status"] == "succeeded" and outcome.get("outcome") == "succeeded" else "failed")
                source = {"_observed_result": result} if getattr(self.store, "_terminal_hook", None) is not None else {}
                self.store.finish(invocation_id, terminal, result, **source)
                if self.store.plan(row["run_id"]) is None:
                    self._finish_sdk(row, terminal)
                self._notify_invocation_wakeup()
                if terminal in {"succeeded", "failed", "cancelled"}:
                    self._cleanup_settled_invocation_workdirs(invocation_id=invocation_id)

    def _finish_sdk(self, row, terminal):
        self._finish_attempted_runs.add(row["run_id"])
        self._checked_no_finish_receipt.pop(row["run_id"], None)
        if self.coordination.enabled(row["run_id"]):
            controller = self.coordination.snapshot(row["run_id"])
            if controller is None:
                # A queued request can be cancelled before it is ever admitted
                # to a controller. Prove that boundary instead of inventing a
                # controller completion or waiting forever for a nonexistent one.
                state = self.orchestrator.get_run(row["run_id"])
                untouched = (self.store.controller(row["run_id"]) is None and not state["tasks"]
                    and terminal in {"cancelled", "failed"}
                    and all(item["command"] is None and item["state"] in _TERMINAL
                            for item in self.store.run_rows(row["run_id"])))
                if not untouched:
                    return False
            elif controller.result is None:
                return False
            else:
                result = controller.result.to_dict()
                if result["status"] != "succeeded" or (result.get("value") or {}).get("outcome") != "succeeded":
                    terminal = "cancelled" if result["status"] == "cancelled" or terminal == "cancelled" else "failed"
        command_id = "finish:" + row["root_invocation_id"]
        receipt = self.orchestrator.get_command_receipt(row["run_id"], command_id)
        if receipt is not None:
            if receipt["state"] != terminal:
                raise RuntimeError("SDK terminal receipt differs from agent result")
            return True
        state = self.orchestrator.get_run(row["run_id"])
        try:
            self.orchestrator.apply_operations(row["run_id"], command_id=command_id,
                expected_revision=state["revision"], operations=[{"kind": "finish", "state": terminal}])
        except RevisionConflict:
            return False
        self._notify_invocation_wakeup()
        return True

    def _stage_ready_node(self, db, run_id, *, target, _probe: bool = False):
        """Stage one successor using a caller-owned control transaction.

        No SDK operation may run here: the caller commits this transaction
        before submitting the returned intents. Any exception must escape the
        transaction so that partial node and mailbox writes are rolled back.
        """
        if not db.in_transaction:
            raise ValueError("planner requires an active control transaction")
        plan = self.store._plan(db.execute(
            "SELECT * FROM agent_plans WHERE run_id=?", (run_id,)).fetchone())
        if plan is None or plan["closed"]:
            return {"decision": "plan_closed", "node": None}
        if target not in plan["document"]["agents"] or target == plan["document"]["root"]:
            raise ValueError("target must be a non-root plan agent")
        root = self.store._request(db.execute(
            "SELECT * FROM agent_requests WHERE invocation_id=? AND run_id=?",
            (plan["root_invocation_id"], run_id)).fetchone(), db)
        rows = []
        for table in ("agent_requests", "agent_nodes"):
            rows.extend(self.store._request(row, db) for row in db.execute(
                f"SELECT * FROM {table} WHERE run_id=?", (run_id,)).fetchall())
        rows.sort(key=lambda row: (row["created"], row["invocation_id"]))
        existing = {row["plan_key"]: row for row in rows if row["round"] == 0}
        candidates = []
        for row in rows:
            values = db.execute("""SELECT a.name,a.value,
                COALESCE((SELECT MAX(v.version) FROM agent_artifact_versions v
                          WHERE v.invocation_id=a.invocation_id AND v.name=a.name), 1) AS version
                FROM agent_artifacts a WHERE a.invocation_id=?""",
                (row["invocation_id"],)).fetchall()
            candidates.append({**row,
                "artifacts": {item["name"]: json.loads(item["value"]) for item in values},
                "artifact_versions": {item["name"]: item["version"] for item in values}})
        for role, template in plan["document"]["agents"].items():
            if role != target:
                continue
            key = "role:" + role
            if key in existing:
                return {"decision": "existing", "node": existing[key]}
            failure = None
            inputs, bindings = {}, []
            root_cancelled = bool(root["cancel_requested"]) or root["state"] == "cancelled"
            if root_cancelled or time.time() >= root["deadline"]:
                failure = "root_cancelled_or_expired"
            elif permissions_status(db, role)["denied"]:
                failure = "agent_permissions_revoked"
            else:
                try:
                    inputs, bindings = resolve_bindings(template["config"], candidates,
                        run_id=run_id, problem_id=root["problem_id"], round=0)
                except BindingError as exc:
                    if exc.code == "waiting":
                        return {"decision": "waiting", "node": None}
                    failure = exc.code
            if _probe:
                return {"decision": "needs_stage", "node": None}
            terminal = None if failure is None else {
                "state": "cancelled" if root_cancelled else "failed",
                "result": {"status": "failed", "value": {"outcome": "failed", "failure": {"code": failure}}}}
            node = self.store.node(root, key=key, agent=role, config=template["config"],
                input=inputs, prompt=template["prompt"], bindings=bindings, terminal=terminal, _db=db)
            return {"decision": "staged" if failure is None else "terminal", "node": node}
        raise AssertionError("validated plan target disappeared")

    def _advance_run(self, run_id, *, _plan=None):
        """Consume immutable producer facts and stage successors before submit.

        The host owns this lock. A store transaction records each exact binding
        alongside its successor intent. SDK receipt queries repair the separate
        submission boundary on the next pump after a crash.
        """
        with _batch_read_scope(self.store):
            self._advance_run_in_batch(run_id, _plan=_plan)

    def _advance_run_in_batch(self, run_id, *, _plan=None):
        plan = _plan if _plan is not None else self.store.plan(run_id)
        if plan is None or plan["closed"]:
            return
        root_id = plan["root_invocation_id"]
        orch = self.orchestrator
        fast_orch = self._owns_orchestrator and type(orch) is Orchestrator
        root = None
        if not (fast_orch and Orchestrator.create_run is _BASE_ORCH_CREATE_RUN and "create_run" not in vars(orch) and run_id in self._created_orchestrator_runs):
            root = self.store.get(root_id)
            orch.create_run(root["run_id"], command_id="create", input=root["input"],
                definition={"kind": "agent-control-v1", "invocation_id": root["invocation_id"],
                            "config_version": root["config_version"], "deadline": root["deadline"]})
            if fast_orch and len(self._created_orchestrator_runs) < 4096:
                self._created_orchestrator_runs.add(root["run_id"])
        orch_seq = getattr(orch, "_orch_tx_seq", _MISSING_ORCH_SEQ)
        if (fast_orch and Orchestrator.get_command_receipt is _BASE_ORCH_GET_RECEIPT
                and "get_command_receipt" not in vars(orch)
                and run_id not in self._finish_attempted_runs
                and self._checked_no_finish_receipt.get(run_id, _MISSING_ORCH_SEQ) == orch_seq):
            receipt = None
        else:
            receipt = orch.get_command_receipt(run_id, "finish:" + root_id)
            if (receipt is None and fast_orch and run_id not in self._finish_attempted_runs
                    and orch_seq is not _MISSING_ORCH_SEQ
                    and len(self._checked_no_finish_receipt) < 4096):
                self._checked_no_finish_receipt[run_id] = orch_seq
        if receipt is not None:
            # The SDK receipt is authoritative across the finish/close crash
            # window. Never recompute a competing decision after acceptance.
            if receipt["state"] not in {"succeeded", "failed", "cancelled"}:
                raise RuntimeError("unexpected SDK terminal receipt")
            self.store.close_plan(run_id)
            self._notify_invocation_wakeup()
            return
        mode = "legacy_scan"
        if self.store._dependency_plan_modes:
            from .dependency_delivery import plan_mode
            with self.store.transaction(_read_only=True) as db:
                mode = plan_mode(db, run_id, root_id)["mode"]
        non_root = [
            (role, template) for role, template in plan["document"]["agents"].items()
            if role != plan["document"]["root"]
        ]
        legacy_roles = [
            role for role, template in non_root
            if mode == "legacy_scan" or not _dependencies(template["config"])
        ]
        probed = {}
        if legacy_roles:
            with self.store.transaction(_read_only=True) as db:
                for role in legacy_roles:
                    probed[role] = self._stage_ready_node(db, run_id, target=role, _probe=True)
        for role, template in non_root:
            try:
                if mode == "legacy_scan" or not _dependencies(template["config"]):
                    decision = probed[role]
                    if decision["decision"] == "needs_stage":
                        # A plan-created target with no producers has no result
                        # event to consume. Its stable intent is its bootstrap.
                        with self.store.transaction() as db:
                            decision = self._stage_ready_node(db, run_id, target=role)
                else:
                    from .dependency_wakeup import wake_control_target
                    decision = wake_control_target(self, run_id, role)
            except PermissionError:
                return  # persisted root revocation won admission; re-read next pump
            if decision["decision"] == "staged":
                self._submit(decision["node"])
                self._notify_invocation_wakeup()
            elif decision["decision"] == "terminal":
                self._notify_invocation_wakeup()
        role_keys = {"role:" + role for role in plan["document"]["agents"] if role != plan["document"]["root"]}
        if type(self.store) is AgentStore and "run_rows" not in vars(self.store) and "get" not in vars(self.store):
            root_state, state_rows = self.store._run_row_states(run_id, root_id)
            if root_state is None:
                raise KeyError("unknown invocation")
            if root_state[1]:
                for inv_id, r_state, r_cancel, _ in state_rows:
                    if r_state not in _TERMINAL and not r_cancel:
                        self.store.cancel(inv_id)
                        self._notify_invocation_wakeup()
            if not role_keys <= {r[3] for r in state_rows} or any(r[1] not in _TERMINAL for r in state_rows):
                return
            if any(r[1] == "recovery_required" for r in state_rows):
                return
            terminal = ("cancelled" if root_state[1] or root_state[0] == "cancelled" else
                        "failed" if any(r[1] != "succeeded" for r in state_rows) else "succeeded")
            root_full = self.store.get(root_id)
            if self._finish_sdk(root_full, terminal):
                self.store.close_plan(run_id)
                self._notify_invocation_wakeup()
            return
        root = self.store.get(root_id)
        rows = self.store.run_rows(run_id)
        if root["cancel_requested"]:
            for row in rows:
                if row["state"] not in _TERMINAL and not row["cancel_requested"]:
                    self.store.cancel(row["invocation_id"])
                    self._notify_invocation_wakeup()
        if not role_keys <= {row["plan_key"] for row in rows} or any(row["state"] not in _TERMINAL for row in rows):
            return
        if any(row["state"] == "recovery_required" for row in rows):
            return
        terminal = ("cancelled" if root["cancel_requested"] or root["state"] == "cancelled" else
                    "failed" if any(row["state"] != "succeeded" for row in rows) else "succeeded")
        if self._finish_sdk(root, terminal):
            self.store.close_plan(run_id)
            self._notify_invocation_wakeup()

    def _unknown_completion(self, invocation_id, wait_deadline):
        """Observe an exact late fact; never grant completion or recovery authority."""
        deadline = min(wait_deadline, time.monotonic() + .05)
        try:
            with self.runtime.kernel._caller_control_deadline(deadline), self.store._caller_control_deadline(deadline):
                row = self.store.get(invocation_id)
                if (row["state"] in _TERMINAL or row["cancel_requested"]
                        or time.time() < row["deadline"] or row["command"] is None):
                    return None
                journal = self.runtime._settlement_journal
                if journal is None:
                    return None
                execution_id = row["command"]["execution_id"]
                before = self.runtime.kernel.get(execution_id)
                if before.state != "running" or before.result is not None or before.lease is None:
                    return None
                facts = journal.inspect(execution_id, timeout_seconds=max(.001, deadline - time.monotonic()),
                                        _deadline_at=deadline)
                identity = {"execution_id": execution_id, "attempt": before.attempt, "fence": before.fence}
                matching = any(
                    fact.get("identity") == identity and fact.get("state") == "pending"
                    and not fact.get("truncated") and not fact.get("more") and not fact.get("unknown_reason")
                    and (fact.get("deferred") or {}).get("kind") == "late_thread_fact"
                    and (fact.get("lease") or {}).get("lease_id") == before.lease.lease_id
                    and all((fact.get("lease") or {}).get(key) == value for key, value in identity.items())
                    for fact in facts)
                if not matching or time.monotonic() >= deadline:
                    return None
                after = self.runtime.kernel.get(execution_id)
                current = self.store.get(invocation_id)
                if (after.state != "running" or after.result is not None or after.lease is None
                        or (after.attempt, after.fence, after.lease.lease_id) !=
                           (before.attempt, before.fence, before.lease.lease_id)
                        or current["state"] in _TERMINAL or current["cancel_requested"]
                        or current["command"] != row["command"] or time.monotonic() >= deadline):
                    return None
                return {"invocation_id": invocation_id, "run_id": current["run_id"],
                        "state": current["state"], "execution_state": after.state, **identity}
        except Exception:
            # A missing/incomplete observation says nothing about completion.
            return None

    @contextmanager
    def _wait_iteration(self, deadline):
        """Share a wait's original cutoff with app and Kernel admission."""
        already_owned = self._lock._is_owned()
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _AgentWaitExpired('Agent wait caller deadline elapsed')
            if not already_owned and not self._lock.acquire(
                    timeout=min(remaining, threading.TIMEOUT_MAX)):
                raise _AgentWaitExpired('Agent wait lock admission timed out')
            with self.runtime.kernel._caller_control_deadline(deadline), \
                    self.store._caller_control_deadline(deadline), \
                    self.orchestrator._caller_control_deadline(deadline):
                try:
                    yield
                except Exception as error:
                    from .dependency_host import DependencyDeliveryAttemptError
                    from .store import _CallerStoreDeadlineExpired
                    from ..execution_kernel.errors import _ControlAdmissionTimeout, _TransactionAdmissionDeadlineExceeded
                    from ..orchestrator.store import _CallerOrchestratorDeadlineExpired
                    from .._sqlite_errors import is_sqlite_contention
                    cause = error.__cause__
                    deadline_error = cause if type(error) is DependencyDeliveryAttemptError else error
                    caller_expired = type(deadline_error) in (
                        _CallerStoreDeadlineExpired, _CallerOrchestratorDeadlineExpired)
                    if type(deadline_error) in (_ControlAdmissionTimeout, _TransactionAdmissionDeadlineExceeded):
                        caller_expired = time.monotonic() >= deadline
                    if (caller_expired
                            and (deadline_error.__cause__ is None
                                 or is_sqlite_contention(deadline_error.__cause__))):
                        # Keep the exact claimed delivery and its original
                        # cause. Cleanup/commit uncertainty is not a wait expiry.
                        raise _AgentWaitExpired('Agent wait caller deadline elapsed') from error
                    raise
        finally:
            if not already_owned and self._lock._is_owned():
                self._lock.release()

    def _pump_state_stamp(self):
        store = getattr(self, "store", None)
        orch = getattr(self, "orchestrator", None)
        runtime = getattr(self, "runtime", None)
        kernel = getattr(runtime, "kernel", None)
        with self._resources_lock:
            local_count = len(self._local_resource_owners)
        return (
            getattr(store, "_write_seq", None),
            None if orch is None else getattr(orch, "_orch_tx_seq", 0),
            None if kernel is None else getattr(kernel, "_tx_seq", None),
            getattr(self, "_invocation_seq", 0),
            local_count,
            len(self._active_triggers),
            self._triggers_paused,
        )

    def _pump_host_hook(self):
        if type(self)._pump is _BASE_APP_PUMP and "_pump" not in vars(self):
            return self._pump(_coalesce=True)
        return self._pump()

    def _pump(self, *, _coalesce: bool = False):
        if self._is_closed_or_stopping():
            return False
        # Cleanup may hold the resource registry during durable I/O. Never
        # wait for that owner while retaining the application admission lock.
        # Acquire app first; retirement must not wait for app in reverse order.
        with self._lock:
            if self._is_closed_or_stopping():
                return False
            can_coalesce = (
                _coalesce
                and not self._active_triggers
                and type(self.store) is AgentStore
                and type(self)._pump_with_retirement_admitted is _BASE_APP_PUMP_IMPL
                and "_pump_with_retirement_admitted" not in vars(self)
                and "get" not in vars(self.store)
                and "_reconcile_one" not in vars(self)
                and "_advance_run" not in vars(self)
            )
            if can_coalesce and self._last_idle_pump is not None:
                last_stamp, last_mono, next_due = self._last_idle_pump
                if (
                    last_stamp[0] is not None
                    and last_stamp[1] is not None
                    and last_stamp[2] is not None
                    and self._pump_state_stamp() == last_stamp
                    and (time.monotonic() - last_mono) < 0.15
                    and (next_due is None or time.time() < next_due)
                ):
                    return False
            if not self._resource_retirement_lock.acquire(blocking=False):
                return False
            try:
                stamp_before = self._pump_state_stamp()
                progressed = self._pump_with_retirement_admitted()
                if (
                    not progressed
                    and not self._active_triggers
                    and self._pump_state_stamp() == stamp_before
                ):
                    next_due = getattr(self, "_last_pump_next_deadline", None)
                    self._last_idle_pump = (stamp_before, time.monotonic(), next_due)
                else:
                    self._last_idle_pump = None
                return progressed
            finally:
                self._resource_retirement_lock.release()

    def _pump_with_retirement_admitted(self):
        if self._is_closed_or_stopping():
            return False
        with self._lock, _batch_read_scope(self.store):
            # Close may have begun after the first check while this caller
            # waited for the host lock. Do not start another pump afterward.
            if self._is_closed_or_stopping():
                return False
            with self._resources_lock:
                local_owners = list(self._local_resource_owners.values())
            for identity, context in local_owners:
                self._release_local_resources(identity, context)
            self.resource_ownership.reconcile(self.admission, self.runtime.kernel)
            self._reconcile_workspaces()
            self.coordination.project_controls()
            seq_before = getattr(self.store, "_write_seq", None)
            can_reuse_row = (
                seq_before is not None
                and type(self.store) is AgentStore
                and "get" not in vars(self.store)
                and "_reconcile_one" not in vars(self)
                and type(self)._reconcile_one is _BASE_APP_RECONCILE_ONE
            )
            rows = self.store.pending()
            self._last_pump_next_deadline = min((row["deadline"] for row in rows), default=None)
            for row in rows:
                reusable = can_reuse_row and self.store._write_seq == seq_before
                self._reconcile_one(row["invocation_id"], _row=row if reusable else None)
            plans = self.store.open_plans()
            can_pass_plan = (
                type(self.store) is AgentStore
                and "plan" not in vars(self.store)
                and "_advance_run" not in vars(self)
                and type(self)._advance_run is _BASE_APP_ADVANCE_RUN
            )
            for plan in plans:
                if can_pass_plan:
                    self._advance_run(plan["run_id"], _plan=plan)
                else:
                    self._advance_run(plan["run_id"])
                if self.coordination.enabled(plan["run_id"]):
                    self.coordination.reconcile_controller(plan["run_id"])
            self._settle_services()
            self._settle_task_instances()
            triggered = self._pump_triggers()
            delivered = None
            if self.store._dependency_plan_modes:
                from .dependency_host import deliver_one
                # One bounded delivery per pump lets an unsuccessful lease
                # remain observable while other work advances on later pumps.
                delivered = deliver_one(self, owner=self._dependency_owner, epoch=self._dependency_epoch)
            # Pending inventory is not newly dispatchable work. Submissions
            # wake the host explicitly; reconciliation still runs at every
            # scheduled progress tick even when this hook returns False.
            # Reporting unchanged rows/plans as progress bypasses the normal
            # worker poll interval and causes redundant empty claim attempts.
            if triggered or delivered:
                self._notify_invocation_wakeup()
            return bool(triggered or delivered)

    def _activate_triggers(self):
        """Freeze future event targets under the same host admission lock."""
        targets = {}
        for role, config in self.spec.to_dict()["agents"].items():
            if config["trigger"]["mode"] not in {"schedule", "state"}:
                continue
            self._validate_executable(config)
            if _dependencies(config):
                raise AgentConfigurationError("trigger entries cannot have unresolved Agent dependencies")
            if config["lifetime"] == "task" and (config["instance"]["mode"] == "keyed"
                                                     or config["session"]["mode"] == "keyed"):
                raise AgentConfigurationError("automatic task triggers require per_task/fixed instances and problem/new sessions")
            if config["lifetime"] == "service" and config["session"]["key"] is not None:
                raise AgentConfigurationError("automatic service triggers use trigger.session_key, not an input-field session.key")
            if config["lifetime"] == "service" and config["instance"]["mode"] == "keyed":
                raise AgentConfigurationError("automatic service triggers require per_task or fixed instances")
            # Event input always provides instructions/context even if no
            # prompt file is configured. It never grants access to source data.
            plan = self._plan(role, {"trigger": config["trigger"]["mode"]})
            baseline = []
            if config["trigger"]["mode"] == "state":
                for event in config["trigger"]["events"]:
                    source_role, state = event.rsplit(".", 1)
                    for source in self.store.terminal_roots(source_role):
                        origin = self._trigger_source(source, state)
                        if origin is not None:
                            baseline.append(encode(origin))
            targets[role] = {"config": config, "config_version": self.config_version, "plan": plan,
                             "baseline": baseline}
        if not targets:
            with self.store.transaction(_read_only=True) as db:
                has_current = db.execute("SELECT 1 FROM agent_trigger_current LIMIT 1").fetchone() is not None
            if not has_current:
                self._active_triggers = {}
                return
        with self.store.transaction() as db:
            self.triggers.deactivate_missing(db, targets)
            for role, target in targets.items():
                epoch = self.triggers.install_epoch(db, role, self.config_version, target["config"]["trigger"])
                metadata = self.triggers.get_epoch(db, role, epoch)
                # A baseline is installed once, alongside the new epoch. A
                # restart must still deliver transitions completed while down.
                baseline = target.pop("baseline")
                if target["config"]["trigger"]["mode"] == "state":
                    self.triggers.baseline(db, role, epoch, baseline)
                target.update(epoch=epoch, created=metadata["created"])
        self._active_triggers = targets

    def _trigger_source(self, source, state):
        """Finite root Run events derive from the original public SDK receipt."""
        receipt = self.orchestrator.get_command_receipt(source["run_id"],
            "finish:" + source["invocation_id"])
        if (receipt is None or receipt["run_id"] != source["run_id"] or receipt["state"] != state
                or receipt["definition"].get("invocation_id") != source["invocation_id"]):
            return None
        return {"agent": source["agent"], "run_id": source["run_id"],
            "invocation_id": source["invocation_id"], "generation": receipt["generation"],
            "revision": receipt["revision"], "state": state}

    def _accept_trigger(self, role, target, source_id, payload, *, slot=None):
        """Root intent and event binding commit together, before SDK submission."""
        with self.store.transaction(_read_only=True) as db:
            old = self.triggers.lookup(db, role, target["epoch"], source_id, payload)
        if old is not None:
            return None
        config = target["config"]
        if config["lifetime"] == "service":
            status = self.services.service_status(role)
            if status is not None and not status["accepting"]:
                return None
        from .services import ServiceError
        from .task_instances import TaskInstanceError
        try:
            row = self.store.accept("agent-trigger:" + uuid4().hex, role, target["config_version"],
                config, payload, target["plan"]["agents"][role]["prompt"], plan=target["plan"],
                session_key=config["trigger"]["session_key"],
                trigger={"epoch": target["epoch"], "source_id": source_id, "slot": slot},
                _commit_gate=self._runtime_host())
        except (ServiceError, TaskInstanceError, PermissionRevokedError):
            # A bounded mailbox can refuse an unaccepted event. No root or
            # event binding survives the rolled-back admission transaction.
            return None
        self._submit_root(row)
        return row["invocation_id"]

    def _pump_triggers(self):
        if not self._started or self._triggers_paused or self._closing.is_set():
            return False
        fired = False
        for role, target in self._active_triggers.items():
            policy = target["config"]["trigger"]
            if policy["mode"] == "schedule":
                with self.store.transaction(_read_only=True) as db:
                    slot = self.triggers.due(db, role, target["epoch"])
                if slot is not None:
                    payload = {"trigger": {"mode": "schedule", "scheduled_at": slot,
                        "interval_seconds": policy["interval_seconds"]}}
                    fired = bool(self._accept_trigger(role, target, str(slot), payload, slot=slot)) or fired
                continue
            for event in policy["events"]:
                source_role, state = event.rsplit(".", 1)
                if hasattr(self.store, "state_trigger_candidates"):
                    sources = self.store.state_trigger_candidates(
                        source_role,
                        state,
                        target_role=role,
                        target_epoch=target["epoch"],
                    )
                else:
                    sources = self.store.terminal_roots(source_role)
                for source in sources:
                    origin = self._trigger_source(source, state)
                    if origin is None:
                        continue
                    source_id = encode(origin)
                    with self.store.transaction(_read_only=True) as db:
                        if self.triggers.excluded(db, role, target["epoch"], source_id):
                            continue
                    payload = {"trigger": {"mode": "state", "event": event, "source": origin}}
                    accepted = self._accept_trigger(role, target, source_id, payload)
                    if accepted is not None:
                        fired = True
                        break
                else:
                    continue
                break  # At most one new state occurrence per target per pump.
        return fired

    def _task_authorized_nodes(self):
        """Read original ordinary receipts; a control row never grants authority."""
        authorized = set()
        for item in self.task_instances.pending():
            row = self.store.get(item["invocation_id"])
            if row["content"].get("origin") is not None and self.coordination.admission(row) == "admitted":
                authorized.add(row["invocation_id"])
        return authorized

    def _settle_task_instances(self):
        """Release a task writer after exact execution and local cleanup facts.

        The finite Run may still contain an asynchronous successor waiting for
        this instance. Its parent's exact completed execution, rather than the
        whole Run finish, is therefore the completion boundary here.
        """
        from .native_ownership import NativeCleanupUnknownError
        for item in self.task_instances.pending():
            if item["state"] != "active":
                continue
            row = self.store.get(item["invocation_id"])
            if row["state"] not in _TERMINAL:
                continue
            if row["state"] == "recovery_required":
                self.task_instances.settle(row["invocation_id"], False)
                continue
            command = row["command"]
            if command is not None:
                try:
                    execution = self.runtime.kernel.get(command["execution_id"])
                except ExecutionNotFoundError:
                    continue
                if execution.result is None:
                    continue
            elif row["state"] not in {"cancelled", "failed"}:
                continue
            try:
                effect = self.runtime.kernel.get_effect("runtime:" + row["invocation_id"])
            except KeyError:
                effect = None
            clean = effect is None or (command is not None and effect.execution_id == command["execution_id"]
                and effect.attempt == execution.attempt and effect.fence == execution.fence
                and effect.name == "agent.runtime" and effect.request == {"invocation_id": row["invocation_id"]}
                and effect.state == "committed" and effect.recovery_id is None
                and effect.recovery_decision is None and effect.resolved_at is None
                and effect.indeterminate_at is None)
            if clean:
                with self._resources_lock:
                    clean = row["invocation_id"] not in self._local_resource_owners
                if clean:
                    with self.store.transaction(_read_only=True) as db:
                        clean = db.execute("SELECT 1 FROM agent_resource_ownership WHERE invocation_id=? AND state='reserved'",
                            (row["invocation_id"],)).fetchone() is None
            if clean:
                for operation in self.native_ownership.for_invocation(row["invocation_id"]):
                    try:
                        self.native_ownership.complete(operation["operation_id"])
                    except NativeCleanupUnknownError:
                        clean = False
                        break
            if clean:
                self.task_instances.settle(row["invocation_id"], True)
            elif effect is not None and effect.state != "committed":
                self.task_instances.settle(row["invocation_id"], False)

    def _settle_services(self):
        """Release a FIFO writer using exact ordinary SDK completion facts.

        Unknown native ownership stays quarantined across host restarts. A
        cancellation marker or an Agent-owned terminal row alone is no proof.
        """
        for item in self.services.pending():
            if item["state"] != "active":
                continue
            row = self.store.get(item["invocation_id"])
            if row["state"] == "recovery_required":
                self.services.settle(row["invocation_id"], cleanup_confirmed=False)
                continue
            receipt = self.orchestrator.get_command_receipt(row["run_id"], "finish:" + row["invocation_id"])
            if receipt is None:
                continue
            command = row["command"]
            execution = None
            if command is not None:
                try:
                    execution = self.runtime.kernel.get(command["execution_id"])
                except ExecutionNotFoundError:
                    continue
                if execution.result is None:
                    continue
            try:
                effect = self.runtime.kernel.get_effect("runtime:" + row["invocation_id"])
            except KeyError:
                # No adapter resources can exist before its durable effect.
                # A fully finished Run rules out a future original handler.
                effect = None
            clean = effect is None or (execution is not None
                and effect.execution_id == command["execution_id"]
                and effect.attempt == execution.attempt and effect.fence == execution.fence
                and effect.name == "agent.runtime" and effect.request == {"invocation_id": row["invocation_id"]}
                and effect.state == "committed" and effect.recovery_id is None
                and effect.recovery_decision is None and effect.resolved_at is None
                and effect.indeterminate_at is None)
            if clean:
                with self._resources_lock:
                    clean = row["invocation_id"] not in self._local_resource_owners
                if clean:
                    with self.store.transaction(_read_only=True) as db:
                        clean = db.execute("SELECT 1 FROM agent_resource_ownership WHERE invocation_id=? AND state='reserved'",
                            (row["invocation_id"],)).fetchone() is None
            if clean:
                from .native_ownership import NativeCleanupUnknownError
                for operation in self.native_ownership.for_invocation(row["invocation_id"]):
                    try:
                        self.native_ownership.complete(operation["operation_id"])
                    except NativeCleanupUnknownError:
                        clean = False
                        break
            self.services.settle(row["invocation_id"], cleanup_confirmed=clean)

    def _cooperative_cancel_pending(self, row, snapshot):
        """Let an exact local owner settle; never grant more work or budget."""
        if (not row["cancel_requested"] or row["permissions_denied"]
                or row["permission_revocation"] is not None or self._closing.is_set()
                or time.time() >= row["deadline"] or snapshot.state != "running"
                or snapshot.lease is None):
            return False
        with self._resources_lock:
            owner = self._local_resource_owners.get(row["invocation_id"])
            if owner is None:
                return False
            identity, context = owner
            if (context._runtime_unwound or
                    (identity["execution_id"], identity["attempt"], identity["fence"], identity["lease_id"]) !=
                    (snapshot.execution_id, snapshot.attempt, snapshot.fence, snapshot.lease.lease_id)):
                return False
            now = time.monotonic()
            if context._cancel_grace_until is None:
                context._cancel_grace_until = now + min(
                    row["config"]["recovery"].get("cancel_grace_seconds", 2),
                    max(0, row["deadline"] - time.time()))
            return now < context._cancel_grace_until

    def _reconcile_child(self, row):
        try:
            snapshot = self.runtime.kernel.get(row["command"]["execution_id"])
        except ExecutionNotFoundError:
            if row["cancel_requested"]:
                self.store.finish(row["invocation_id"], "cancelled", {"status": "cancelled", "value": None})
                self._notify_invocation_wakeup()
            return
        if snapshot.state == "cancelled" or snapshot.recovery_target_state == "cancelled":
            was_cancelled = bool(row["cancel_requested"])
            self.store.cancel(row["invocation_id"])
            row = self.store.get(row["invocation_id"])
            if not was_cancelled and row["cancel_requested"]:
                self._notify_invocation_wakeup()
        if snapshot.state == "recovery_required":
            self.store.finish(row["invocation_id"], "recovery_required", {"status": "recovery_required", "value": None})
            self._notify_invocation_wakeup()
            return
        if (row["cancel_requested"] or time.time() >= row["deadline"]) and snapshot.result is None:
            was_cancelled = bool(row["cancel_requested"])
            self.store.cancel(row["invocation_id"])
            if not was_cancelled:
                self._notify_invocation_wakeup()
            if self._cooperative_cancel_pending(row, snapshot):
                return
            try:
                self.runtime.cancel(snapshot.execution_id, expected_revision=snapshot.revision, reason="agent invocation cancelled")
                self._notify_invocation_wakeup()
            except EffectRecoveryRequiredError:
                self.store.finish(row["invocation_id"], "recovery_required", {"status": "recovery_required", "value": None})
                self._notify_invocation_wakeup()
            except (CASConflictError, InvalidStateTransitionError):
                pass  # A completed/revised child is not a controller failure.
            except (TimeoutError, sqlite3.OperationalError) as exc:
                from .._sqlite_errors import is_sqlite_contention
                if not (isinstance(exc, TimeoutError) or is_sqlite_contention(exc)):
                    raise
            return
        if snapshot.result is not None:
            result = snapshot.result.to_dict()
            terminal = ("cancelled" if row["cancel_requested"] or result["status"] == "cancelled" else
                        "succeeded" if result["status"] == "succeeded" and (result.get("value") or {}).get("outcome") == "succeeded" else "failed")
            source = {"_observed_result": result} if getattr(self.store, "_terminal_hook", None) is not None else {}
            self.store.finish(row["invocation_id"], terminal, result, **source)
            self._notify_invocation_wakeup()
            if terminal in {"succeeded", "failed", "cancelled"}:
                self._cleanup_settled_invocation_workdirs(invocation_id=row["invocation_id"])

    _INVOCATION_WORKDIR_KEEP_RECENT = 64

    def _cleanup_settled_invocation_workdirs(
        self,
        *,
        limit: int = 32,
        invocation_id: str | None = None,
        keep_recent: int | None = None,
    ) -> int:
        """Bounded cleanup of settled per_task state_dir/invocations/<id>/ workdirs.

        Retains up to ``keep_recent`` (default ``_INVOCATION_WORKDIR_KEEP_RECENT``)
        most recent invocation directories so callers and audit tools can inspect
        recently finished task workspaces, while preventing unbounded disk growth.
        Only removes a directory once the invocation is terminal (succeeded,
        failed, or cancelled), not a service/instance invocation, has no active
        local resource owner, and all native/resource ownership receipts are
        verified clean/released.
        """
        store = self.__dict__.get("store")
        state_dir = self.__dict__.get("state_dir")
        if store is None or state_dir is None:
            return 0
        invocations_dir = state_dir / "invocations"
        if not invocations_dir.is_dir() or invocations_dir.is_symlink():
            return 0
        try:
            invocations_root = invocations_dir.resolve()
        except OSError:
            return 0
        effective_keep = self._INVOCATION_WORKDIR_KEEP_RECENT if keep_recent is None else max(0, int(keep_recent))
        candidates: list[Path] = []
        max_removals = max(1, int(limit))
        if invocation_id is not None and effective_keep == 0:
            if not invocation_id or "/" in invocation_id or "\\" in invocation_id or invocation_id in {".", ".."}:
                return 0
            candidate = invocations_dir / invocation_id
            if candidate.exists() and not candidate.is_symlink() and candidate.is_dir():
                candidates.append(candidate)
        else:
            entries: list[tuple[float, str, Path]] = []
            try:
                with os.scandir(invocations_dir) as it:
                    for entry in it:
                        try:
                            if not entry.is_symlink() and entry.is_dir(follow_symlinks=False):
                                st = entry.stat(follow_symlinks=False)
                                entries.append((st.st_mtime, entry.name, Path(entry.path)))
                        except OSError:
                            continue
            except OSError:
                return 0
            if effective_keep > 0 and len(entries) <= effective_keep:
                return 0
            entries.sort(key=lambda item: (item[0], item[1]))
            excess = len(entries) - effective_keep if effective_keep > 0 else len(entries)
            max_removals = min(max_removals, excess)
            candidates = [item[2] for item in entries]
        if not candidates or max_removals <= 0:
            return 0
        removed = 0
        try:
            with self.store.transaction(_read_only=True) as db:
                tables = {
                    str(r[0])
                    for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                has_native = "agent_native_ownership" in tables
                has_resource = "agent_resource_ownership" in tables
                for target in candidates:
                    if removed >= max_removals:
                        break
                    inv_id = target.name
                    with self._resources_lock:
                        if inv_id in self._local_resource_owners:
                            continue
                    try:
                        if target.is_symlink() or target.parent.resolve() != invocations_root:
                            continue
                    except OSError:
                        continue
                    try:
                        row = self.store.get(inv_id)
                    except KeyError:
                        continue
                    if row["state"] not in {"succeeded", "failed", "cancelled"}:
                        continue
                    if row.get("service") is not None or _instance_binding(row) is not None:
                        continue
                    if has_native and db.execute(
                        "SELECT 1 FROM agent_native_ownership WHERE invocation_id=? "
                        "AND state NOT IN ('cleaned','not_launched') LIMIT 1",
                        (inv_id,),
                    ).fetchone() is not None:
                        continue
                    if has_resource and db.execute(
                        "SELECT 1 FROM agent_resource_ownership WHERE invocation_id=? "
                        "AND state != 'released' LIMIT 1",
                        (inv_id,),
                    ).fetchone() is not None:
                        continue
                    try:
                        shutil.rmtree(target)
                        removed += 1
                    except OSError:
                        pass
        except Exception:
            pass
        return removed

    def _release_local_resources(self, identity, context):
        with self._resource_retirement_lock:
            released = self._release_local_resources_admitted(identity, context)
        if released:
            self._cleanup_settled_invocation_workdirs(invocation_id=identity["invocation_id"])
        return released

    def _release_local_resources_admitted(self, identity, context):
        from .resource_ownership import ResourceCleanupUnknownError
        if not context._runtime_unwound or not context.cleanup_complete():
            return False
        with self._resources_lock, context._workers_lock:
            invocation_id = identity["invocation_id"]
            if invocation_id not in self._local_resource_owners:
                return True
            if (not context._workers_sealed or context._workers_late
                    or context._ownership_registration_unknown or context._worker_observing or context._worker_join_errors):
                return False
            try:
                proof = getattr(context, "_resource_cleanup_proof", None)
                if proof is None:
                    proof = self.resource_ownership.release(identity, self.runtime.kernel, quiescent=True)
                    context._resource_cleanup_proof = proof
                if getattr(context, "_workspace_reserved", False):
                    self.workspace_ownership.release(identity, proof,
                        verify=lambda saved, receipt: self.resource_ownership._proof(saved, self.runtime.kernel) == receipt)
                    context._workspace_reserved = False
            except ResourceCleanupUnknownError:
                return False
            except Exception as exc:
                # Cleanup diagnostics must not replace the original failure.
                try:
                    self.store.diagnostic(invocation_id, {"phase": "resource_cleanup",
                        "type": type(exc).__name__})
                except Exception:
                    pass
                return False
            self.admission.release(invocation_id, cleanup_confirmed=True)
            del self._local_resource_owners[invocation_id]
            return True

    def _quiescent_unknown_without_native(self, identity, context):
        """Keep the durable reservation when only the business outcome is unknown.

        This does not release the admission or workspace reservation. It only
        allows the fenced host to close storage after all registered local
        producers and resources have positively stopped. Any native operation
        still requires its normal exact cleanup proof.
        """
        if not context._runtime_unwound or not context.cleanup_complete():
            return False
        if not self.resource_ownership.locally_reserved(identity):
            return False
        workspace = getattr(context, '_resolved_workspace', None)
        roots = () if workspace is None else workspace['roots']
        if roots:
            if (not getattr(context, '_workspace_reserved', False)
                    or self.workspace_ownership is None
                    or not self.workspace_ownership.locally_reserved(identity, roots)):
                return False
        if self.native_ownership.for_invocation(identity['invocation_id']):
            return False
        try:
            effect = self.runtime.kernel.get_effect(identity['effect_id'])
        except KeyError:
            return False
        return (effect.state in {'indeterminate', 'prepared', 'performing'}
                and effect.effect_id == identity['effect_id']
                and effect.execution_id == identity['execution_id']
                and effect.lease_id == identity['lease_id']
                and effect.attempt == identity['attempt']
                and effect.fence == identity['fence']
                and effect.name == 'agent.runtime'
                and effect.request == {'invocation_id': identity['invocation_id']})

    def _execute(self, invocation_id, kernel_context):
        row = self.store.get(invocation_id)
        if row["permissions_denied"] or row["permission_revocation"] is not None:
            raise PermissionRevokedError("agent invocation permissions have been revoked")
        plan = self.store.plan(row["run_id"])
        revision = self._read_host_tools_revision()
        if ((plan is not None and plan["document"].get("host_tools_revision") != revision)
                or revision != self._runtime_host_tools_revision):
            raise UnsupportedAgentConfiguration("frozen invocation host tool grants revision differs")
        if plan is not None and plan["document"].get("workspace_grants") != self._workspace_contract:
            raise UnsupportedAgentConfiguration("frozen invocation writable workspace grants differ")
        workspace = self._resolve_workspace(row["config"])
        context = _InvocationContext(self, row, kernel_context)
        session_scope = ((_instance_binding(row) or {}).get("instance_id") or
                         (row.get("service") or {}).get("session_scope_id", invocation_id))
        self.admission.acquire(invocation_id, row["agent"], session=session_scope,
            memory=row["config"]["resources"]["memory"]["reservation_bytes"],
            deadline=time.monotonic() + max(0, row["deadline"] - time.time()),
            active=lambda: not context.cancelled())
        lease = kernel_context.lease
        identity = {"run_id": row["run_id"], "invocation_id": invocation_id,
            "role": row["agent"], "session": session_scope,
            "memory": row["config"]["resources"]["memory"]["reservation_bytes"],
            "execution_id": lease.execution_id, "lease_id": lease.lease_id,
            "attempt": lease.attempt, "fence": lease.fence,
            "effect_id": "runtime:" + invocation_id, "deadline": row["deadline"]}
        try:
            # No adapter side effect can occur until its reservation is durable.
            self.resource_ownership.reserve(identity)
        except BaseException:
            self.admission.release(invocation_id, cleanup_confirmed=True)
            raise
        with self._resources_lock:
            self._local_resource_owners[invocation_id] = (identity, context)
        try:
            context._resolved_workspace = workspace
            if workspace["roots"]:
                self.workspace_ownership.reserve(identity, workspace,
                    active=lambda: not context.cancelled())
                context._workspace_reserved = True
            result = self._execute_runtime(invocation_id, kernel_context, context)
        except BaseException as body_error:
            # Local helpers must all be quiescent before exact native cleanup
            # can free capacity. This does not resolve the business outcome.
            try:
                context._seal_workers()
                context._runtime_unwound = True
                self._release_local_resources(identity, context)
            except BaseException as cleanup_error:
                _raise_invocation_cleanup(body_error, cleanup_error)
            raise
        # Only a settled runtime effect confirms this adapter returned through
        # all cleanup paths. Unknown cleanup conservatively retains ownership.
        context._seal_workers()
        context.wait_for_cleanup(2)
        context._runtime_unwound = True
        if not self._release_local_resources(identity, context):
            from .resource_ownership import ResourceCleanupUnknownError
            raise ResourceCleanupUnknownError("runtime helpers have not confirmed cleanup")
        return result

    def _execute_runtime(self, invocation_id, kernel_context, context):
        from .opencode import OpenCodeAdapter

        row = self.store.get(invocation_id)
        if kernel_context.activity is not None:
            mirror_source = getattr(self.adapter, "activity_mirror", None) or getattr(self, "_activity_mirror", None)
            mirror = mirror_source() if callable(mirror_source) else mirror_source
            context.native_activity = NativeActivity.for_handler(kernel_context.activity, mirror=mirror)
        root = self.state_dir / "invocations" / invocation_id
        if row.get("service") is not None:
            root = self.state_dir / "sessions" / row["service"]["session_scope_id"]
        instance = _instance_binding(row)
        if instance is not None:
            category = "instances" if row.get("task") is not None else "service-instances"
            root = self.state_dir / category / instance["instance_id"]
        resolved = context._resolved_workspace
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        workspace = Path(resolved["primary"]) if resolved["primary"] else root / "workspace"
        runtime_state = root / "runtime"
        if instance is not None:
            runtime_state /= instance["session_scope_id"]
        if row.get("task") is not None and row["config"]["session"]["mode"] != "new":
            backend, work_identity = self._task_backend(row["config"]), self._task_workspace(resolved)
            handoff = self.task_instances.runtime_handoff(instance["session_scope_id"])
            if handoff is not None:
                if handoff["backend"] != backend or not workspace_binding_matches(handoff["workspace"], work_identity):
                    raise UnsupportedAgentConfiguration("session handoff backend or workspace changed")
                old_root = self.state_dir / "instances" / handoff["runtime_instance_id"]
                runtime_state = old_root / "runtime" / handoff["runtime_scope_id"]
                if not runtime_state.is_dir():
                    raise UnsupportedAgentConfiguration("session handoff runtime state is missing")
                if resolved["primary"] is None:
                    workspace = old_root / "workspace"
                    if not workspace.is_dir():
                        raise UnsupportedAgentConfiguration("session handoff workspace is missing")
            self.task_instances.record_runtime_binding(invocation_id, backend, work_identity)
        if resolved["primary"] is None:
            workspace.mkdir(parents=True, exist_ok=True, mode=0o700)
        if row.get("task") is not None and row["config"]["session"]["mode"] != "new":
            runtime_state.mkdir(parents=True, exist_ok=True, mode=0o700)
        files = FileTools(workspace, row["config"]["files"], shared_roots=self._shared_roots,
                          writable_roots=resolved["shared"])
        from .tools import ToolServer, ToolCallError
        knowledge = ScopedKnowledge(self.knowledge_store, row["config"]["knowledge"], lambda: not context.cancelled())
        tools = [
            {"name": "agent_context", "description": "Read your SDK-bound identity and request scope; arguments cannot change them.",
             "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}},
            {"name": "file_read", "description": "Read an allowed UTF-8 workspace or shared input file.",
             "inputSchema": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"], "additionalProperties": False}},
            {"name": "file_list", "description": "List an allowed workspace or shared input directory.",
             "inputSchema": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"], "additionalProperties": False}},
            {"name": "file_write", "description": "Write an allowed UTF-8 workspace file; parent must exist.",
             "inputSchema": {"type": "object", "properties": {"path": {"type": "string"}, "content": {"type": "string"}}, "required": ["path", "content"], "additionalProperties": False}},
            {"name": "artifact_publish", "description": "Commit one declared named output. File outputs snapshot an allowed file.",
             "inputSchema": {"type": "object", "properties": {"name": {"type": "string"}, "value": {}}, "required": ["name", "value"], "additionalProperties": False}},
            {"name": "knowledge_read", "description": "Read a granted knowledge namespace, optionally at an immutable version.",
             "inputSchema": {"type": "object", "properties": {"name": {"type": "string"}, "version": {"type": ["integer", "null"]}}, "required": ["name"], "additionalProperties": False}},
            {"name": "knowledge_write", "description": "Commit using exact expected_version; null is first creation. Conflicts never overwrite history.",
             "inputSchema": {"type": "object", "properties": {"name": {"type": "string"}, "value": {}, "expected_version": {"type": ["integer", "null"]}}, "required": ["name", "value", "expected_version"], "additionalProperties": False}},
        ]
        if self.coordination.enabled(row["run_id"]):
            for name, description in (("agent_call", "Call an allowed declared Agent and wait in this request chain."),
                                      ("agent_send", "Send to an allowed declared Agent in this same request chain.")):
                tools.append({"name": name, "description": description,
                    "inputSchema": {"type": "object", "properties": {"agent": {"type": "string"},
                        "input": {}, "request_id": {"type": "string"}, "timeout_seconds": {"type": "number"}},
                        "required": ["agent", "input"],
                        "additionalProperties": False}})
            tools.append({"name": "agent_wait", "description": "Wait for an admitted invocation; cyclic waits are rejected.",
                "inputSchema": {"type": "object", "properties": {"invocation_id": {"type": "string"}},
                    "required": ["invocation_id"], "additionalProperties": False}})
            for name, target, description in (
                ("agent_cancel", "invocation_id", "Request cancellation of an authorized descendant in this Run. Applied confirms the request, not process cleanup."),
                ("agent_resume", "agent", "Reopen admission globally for an authorized stopped service role. Existing cancelled or quarantined sessions stay unchanged."),
            ):
                tools.append({"name": name, "description": description,
                    "inputSchema": {"type": "object", "properties": {target: {"type": "string"},
                        "request_id": {"type": "string"}}, "required": [target, "request_id"],
                        "additionalProperties": False}})
            group_properties = {"group_id": {"type": "string"}, "agent": {"type": "string"},
                "member_invocation_id": {"type": "string"},
                "input": {}, "request_id": {"type": "string"}}
            for name, fields, description in (
                ("agent_group_open", ("request_id",), "Open an SDK-owned ordered call group."),
                ("agent_group_send", ("group_id", "agent", "input", "request_id"), "Send an allowed role into your open group."),
                ("agent_group_close", ("group_id", "request_id"), "Freeze your group's exact member list; no later additions."),
                ("agent_group_wait", ("group_id",), "Wait for your closed group's exact member results and artifact versions."),
                ("agent_group_call", ("group_id", "agent", "input", "request_id"), "Call an allowed consumer with SDK-bound closed group results."),
                ("agent_group_rework", ("group_id", "review_invocation_id", "request_id"), "Explicitly open a next-round group using an exact completed review and its feedback."),
                ("agent_rework", ("group_id", "review_invocation_id", "member_invocation_id", "request_id"), "Explicitly route an exact prior member using its reviewer's configured recovery.rework role and committed feedback. Returns an open next-round group and its admitted member."),
            ):
                group_properties["review_invocation_id"] = {"type": "string"}
                tools.append({"name": name, "description": description, "inputSchema": {"type": "object",
                    "properties": {field: group_properties[field] for field in fields},
                    "required": list(fields), "additionalProperties": False}})
        context.native_tool_names = frozenset("dispatcher_" + tool["name"] for tool in tools)

        def dispatch_impl(name, arguments, step):
            if context.cancelled():
                raise PermissionError("invocation authority ended")
            if name == "agent_context":
                if arguments:
                    raise ToolCallError("agent_arguments_invalid")
                return {key: row[key] for key in ("agent", "invocation_id", "run_id", "problem_id", "round", "depth")} | {
                    "tags": row["config"]["tags"], "status": self.store.get(invocation_id)["state"],
                    "instance_id": (_instance_binding(row) or {}).get("instance_id", invocation_id),
                    "session_scope_id": (row.get("task") or row.get("service") or {}).get("session_scope_id", invocation_id)}
            if name in {"agent_call", "agent_send", "agent_wait", "agent_cancel", "agent_resume", "agent_rework"} or name.startswith("agent_group_"):
                return self.coordination.tool(context, name, arguments)
            if name == "file_read":
                return files.read(**arguments)
            if name == "file_list":
                return files.list(**arguments)
            if name == "file_write":
                return files.write(**arguments)
            if name in {"knowledge_read", "knowledge_write"}:
                try:
                    # Host cancellation and close take this same lock. A
                    # separately initiated Kernel revocation can still race
                    # an already admitted transaction; cancellation is not a
                    # proof of rollback across these separate stores.
                    with self._lock:
                        result = (knowledge.read(**arguments) if name == "knowledge_read" else knowledge.commit(**arguments))
                        self.store.diagnostic(invocation_id, {"phase": "knowledge", "action": name,
                            "name": result["name"], "version": result["version"]})
                        return result
                except KnowledgePermissionError:
                    raise ToolCallError("knowledge_permission_denied") from None
                except KnowledgeConflictError:
                    raise ToolCallError("knowledge_version_conflict") from None
                except KeyError:
                    raise ToolCallError("knowledge_not_found") from None
            if name == "artifact_publish":
                if set(arguments) != {"name", "value"}:
                    raise ValueError("invalid publish arguments")
                declared = row["config"]["output"]["declared"]
                label = arguments["name"]
                if label not in declared:
                    raise PermissionError("output name is not declared")
                definition = declared[label]
                kind = definition.get("type", "value") if isinstance(definition, dict) else definition
                value = arguments["value"]
                if kind == "file":
                    value = files.read(value)
                elif kind == "text" and not isinstance(value, str):
                    raise ValueError("output must be text")
                elif kind not in {"text", "value"}:
                    raise UnsupportedAgentConfiguration("unknown output type")
                with self._lock:
                    if context.cancelled():
                        raise PermissionError("invocation authority ended")
                    self.store.artifact(invocation_id, label, value, step=step)
                return {"name": label, "committed": True}
            raise PermissionError("tool is not registered")

        def dispatch(name, arguments, step):
            try:
                return dispatch_impl(name, arguments, step)
            except Exception as exc:
                # Audit the authority decision without storing tool payloads,
                # file contents, prompts, credentials or exception messages.
                diagnostic = {"phase": "tool", "tool": name, "error_type": type(exc).__name__}
                if isinstance(exc, ToolCallError):
                    diagnostic["code"] = exc.code
                self.store.diagnostic(invocation_id, diagnostic)
                raise

        def perform():
            from .opencode import OpenCodePrelaunchError, OpenCodePrelaunchCancelledError
            server = None
            technical_retries = 0
            monitor_stop = context.supervision_stop
            monitor = None
            preserve_supervision = None

            def start_monitor():
                nonlocal monitor, preserve_supervision
                entered = threading.Event()
                preserve = threading.Event()
                def observe():
                    entered.set()
                    self._supervise(context, monitor_stop, preserve)
                owner = threading.Thread(target=observe,
                    daemon=True, name="agent-supervision-" + invocation_id[:8])
                owner._agent_entered = entered
                # Publish the exact owner before its start can become ambiguous.
                with self._lock:
                    if self._closing.is_set():
                        raise BudgetError('application is closing')
                    with context._workers_lock:
                        if context._workers_draining or context._workers_sealed:
                            raise RuntimeError('invocation worker registration is closed')
                        context._observer = owner
                        context._ownership_version += 1
                        monitor = owner
                        preserve_supervision = preserve
                    monitor_stop.clear()
                try:
                    owner.start()
                except BaseException as start_error:
                    _raise_observer_cleanup(start_error, None, None)

            def stop_monitor_for_retry(body_error):
                if monitor is None:
                    return
                with self._lock:
                    preserve_supervision.set()
                    monitor_stop.set()
                join_error = None
                try:
                    limit = max(0, min(10, row['deadline'] - time.time()))
                    until = time.monotonic() + limit
                    monitor._agent_entered.wait(limit)
                    finished = context._worker_finished(
                        monitor, max(0, min(until - time.monotonic(),
                                          row['deadline'] - time.time())))
                except BaseException as exc:
                    join_error = exc
                    finished = False
                if not finished:
                    if join_error is None:
                        join_error = context._worker_join_errors.get(monitor)
                    _raise_observer_cleanup(body_error, join_error, None)

            try:
                if row["config"]["supervision"]["enabled"]:
                    start_monitor()
                service_session = (row.get("task") or row.get("service") or {}).get("native_session_id")
                step, session, feedback = 0, row["session_id"] or service_session, None
                while True:
                    if context.cancelled() or time.time() >= row["deadline"]:
                        raise BudgetError("invocation authority or deadline ended")
                    if context.native_activity is not None:
                        context.native_activity.begin()
                    # Each goal step has a fresh, quiescent tool endpoint. A
                    # callback from an earlier model step cannot publish into
                    # a later artifact version by racing the step counter.
                    startup = _ToolServerStartup()
                    # Register an owner before acquiring a listener or starting
                    # any thread. A lost constructor return remains unknown.
                    with self._lock:
                        if self._closing.is_set():
                            raise BudgetError('application is closing')
                        context.register_resource(startup)
                    try:
                        server = ToolServer(tools, lambda name, arguments, step=step: dispatch(name, arguments, step),
                                            lambda: not context.cancelled(), row["deadline"], _startup=startup)
                    except BaseException as startup_error:
                        from .tools import ToolCleanupUnknownError
                        cleanup_error = ToolCleanupUnknownError('tool server startup cleanup is unconfirmed')
                        if not isinstance(startup_error, Exception):
                            # Preserve the exact interrupt while retaining the
                            # uncertain constructor owner and its context.
                            cleanup_error.original_error = startup_error
                            cleanup_error.original_cause = startup_error.__cause__
                            cleanup_error.original_context = startup_error.__context__
                            try:
                                startup_error.tool_cleanup_error = cleanup_error
                            except BaseException:
                                pass
                            raise startup_error.with_traceback(startup_error.__traceback__) from cleanup_error
                        raise cleanup_error from startup_error
                    context._register_server(server)
                    with self._tool_servers_lock:
                        self._tool_servers.add(server)
                    try:
                        with server:
                            context.tool_endpoint, context.tool_token = server.endpoint, server.token
                            server._native_activity = context.native_activity
                            if context.native_activity is not None:
                                context.native_activity.source("tools", "observed")
                            prompt = row["prompt"] if step == 0 else "Continue the same goal using this host validator feedback."
                            if step == 0:
                                step_input = row["input"]
                            else:
                                injected = self.supervision.pending_guidance(invocation_id, consume=True)
                                if injected:
                                    step_input = {
                                        "validator_feedback": feedback,
                                        "supervision_guidance": [g["message"] for g in injected],
                                    }
                                else:
                                    step_input = {"validator_feedback": feedback}
                            request = RuntimeRequest(invocation_id, row["agent"], row["config"], prompt,
                                step_input, workspace, runtime_state, session, row["deadline"])
                            prior_operations = {op["operation_id"] for op in
                                self.native_ownership.for_invocation(invocation_id)}
                            if context.token_budget_required():
                                from .opencode import OpenCodeAdapter
                                if type(unwrap_adapter(self.adapter)) is not OpenCodeAdapter:
                                    raise UnsupportedAgentConfiguration("inherited token budget requires the SDK-owned OpenCode proxy")
                            # Tool startup and durable ownership reads may
                            # consume the remaining request window. Recheck
                            # after them before handing control to a runtime.
                            if context.cancelled() or time.time() >= row["deadline"]:
                                raise BudgetError("invocation authority or deadline ended")
                            try:
                                result = self.adapter.execute(request, context)
                            except Exception as step_exc:
                                from .native_ownership import NativeCleanupUnknownError
                                from .opencode import (
                                    OpenCodeUnknownResultError,
                                    _NativeCleanupErrors,
                                    _ProxyCleanupErrors,
                                    _ReaderCleanupErrors,
                                )
                                from .proxy import ProxyCleanupUnknownError
                                from .tools import ToolCleanupUnknownError
                                if isinstance(
                                    step_exc,
                                    (
                                        NativeCleanupUnknownError,
                                        ProxyCleanupUnknownError,
                                        ToolCleanupUnknownError,
                                        ResourceCleanupUnknownError,
                                        OpenCodeUnknownResultError,
                                        OpenCodePrelaunchError,
                                        OpenCodePrelaunchCancelledError,
                                        _NativeCleanupErrors,
                                        _ProxyCleanupErrors,
                                        _ReaderCleanupErrors,
                                    ),
                                ):
                                    raise
                                retry_reason = context._consume_step_retry()
                                if (
                                    retry_reason is None
                                    or context._authority_cancelled()
                                    or time.time() >= row["deadline"]
                                    or any(
                                        op["state"] not in {"cleaned", "not_launched"}
                                        for op in self.native_ownership.for_invocation(invocation_id)
                                    )
                                ):
                                    raise
                                result = None
                            else:
                                retry_reason = context._consume_step_retry()
                                if retry_reason is not None and (
                                    context._authority_cancelled()
                                    or time.time() >= row["deadline"]
                                    or any(
                                        op["state"] not in {"cleaned", "not_launched"}
                                        for op in self.native_ownership.for_invocation(invocation_id)
                                    )
                                ):
                                    retry_reason = None
                            if retry_reason is not None:
                                feedback = {"supervision_retry": retry_reason}
                                step += 1
                                continue
                    except OpenCodePrelaunchCancelledError as exc:
                        from .opencode import OpenCodeAdapter
                        base_adapter = unwrap_adapter(self.adapter)
                        if (type(base_adapter) is not OpenCodeAdapter
                                or getattr(base_adapter.execute, "__func__", None) is not OpenCodeAdapter.execute):
                            raise
                        stop_monitor_for_retry(exc)
                        context._verify_prelaunch_cancel(exc.operation_id, prior_operations)
                        self.store.diagnostic(invocation_id, {"phase": "prelaunch_cancel",
                            "operation_id": exc.operation_id, "code": "cancelled_before_native_acquisition"})
                        return {"outcome": "cancelled", "failure": {"code": "cancelled_before_native_acquisition"}}
                    except OpenCodePrelaunchError as exc:
                        # The observer can itself register SDK work. Join this
                        # exact owner outside the application and worker locks
                        # before proving the previous attempt quiescent.
                        stop_monitor_for_retry(exc)
                        context.verify_prelaunch_retry(exc.operation_id, prior_operations)
                        self.store.diagnostic(invocation_id, {"phase": "prelaunch_retry",
                            "operation_id": exc.operation_id, "attempt": technical_retries + 1,
                            "retryable": exc.retryable})
                        if not exc.retryable:
                            return {"outcome": "failed", "failure": {"code": "prelaunch_failure"}}
                        if technical_retries >= row["config"]["recovery"]["technical_retries"]:
                            return {"outcome": "failed", "failure": {"code": "prelaunch_retries_exhausted"}}
                        technical_retries += 1
                        if monitor is not None:
                            start_monitor()
                        continue
                    finally:
                        if server.cleanup_complete:
                            if context.native_activity is not None:
                                context.native_activity.source("tools", "closed")
                            with self._tool_servers_lock:
                                self._tool_servers.discard(server)
                            with self._resources_lock:
                                self._resources.discard(startup)
                            with context._workers_lock:
                                if not context._workers_sealed and not context._worker_observing:
                                    if server in context._owned_servers:
                                        context._owned_servers.remove(server)
                                    if getattr(startup, "cleanup_complete", False) is True and startup in context._owned_resources:
                                        context._owned_resources.remove(startup)
                    if technical_retries:
                        result.metadata = {**result.metadata, "technical_retries": technical_retries}
                    session = result.session_id
                    if session is not None:
                        context.bind_session(session)
                    missing = set(row["config"]["output"]["required"]) - set(self.store.artifacts(invocation_id))
                    if row["config"]["completion"]["mode"] == "response":
                        if context._rework_requested and step == 0 and not context.cancelled():
                            context._rework_requested = False
                            feedback = {"supervision_rework": context._rework_feedback or "supervision requested rework"}
                            step += 1
                            continue
                        if missing:
                            return {"outcome": "failed", "failure": {"code": "required_output_missing", "names": sorted(missing)}}
                        return {"outcome": "succeeded", "output": result.output, "session_id": session, "metadata": result.metadata}
                    if not session:
                        return {"outcome": "failed", "failure": {"code": "goal_session_missing"}}
                    if context.cancelled():
                        raise BudgetError("invocation authority ended before validation")
                    verdict = self.validators.validate(row["config"]["completion"]["validator"], ValidationContext(
                        role=row["agent"], instance=(instance or {}).get("instance_id", invocation_id),
                        run=row["run_id"], problem=row["problem_id"],
                        round=row["round"], session=session, response=result.output,
                        artifacts=self.store.artifacts(invocation_id)))
                    context._validation_steps = step + 1
                    self.store.diagnostic(invocation_id, {"phase": "validation", "step": step, "status": verdict.status,
                                                         "session_id": session})
                    if verdict.status == "blocked":
                        return {"outcome": "blocked", "failure": {"code": "goal_blocked", "feedback": verdict.feedback},
                                "output": result.output, "session_id": session, "metadata": result.metadata}
                    if verdict.status == "passed" and not missing:
                        return {"outcome": "succeeded", "output": result.output, "session_id": session,
                                "metadata": result.metadata, "validation_steps": step + 1}
                    feedback = {"feedback": verdict.feedback, "missing_outputs": sorted(missing)}
                    step += 1
            except Exception as exc:
                from .opencode import (
                    OpenCodeError,
                    OpenCodeConfigurationError,
                    OpenCodePermissionError,
                    OpenCodeStartupError,
                )
                from .proxy import ProxyCleanupUnknownError
                from .tools import ToolCleanupUnknownError
                diagnostic = {"phase": "runtime", "type": type(exc).__name__,
                              "failure_locations": _failure_locations(exc)}
                if isinstance(exc, ValidatorExecutionError):
                    diagnostic["code"] = exc.code
                    self.store.diagnostic(invocation_id, diagnostic)
                    return {"outcome": "failed", "failure": {"code": exc.code, "type": type(exc).__name__}}
                if isinstance(exc, BudgetError) and not context.cancelled():
                    self.store.diagnostic(invocation_id, diagnostic)
                    return {"outcome": "failed", "failure": {"code": "budget_exhausted", "type": type(exc).__name__}}
                if isinstance(exc, OpenCodeError):
                    diagnostic.update(code=exc.code, error_type=exc.error_type, message=str(exc))
                if isinstance(exc, (ToolCleanupUnknownError, ProxyCleanupUnknownError)):
                    if isinstance(exc, ToolCleanupUnknownError):
                        kind = getattr(exc, 'body_failure_kind', None)
                        if kind in ('prelaunch', 'exception', 'interrupt'):
                            diagnostic['body_failure_kind'] = kind
                    try:
                        self.store.diagnostic(invocation_id, diagnostic)
                    except BaseException as diagnostic_error:
                        # A failed diagnostic write cannot turn unknown
                        # cleanup into an ordinary failure or a safe retry.
                        # Keep the exact write failure on the in-memory error;
                        # effect persistence may itself also be unavailable.
                        exc.diagnostic_error = diagnostic_error
                    raise
                self.store.diagnostic(invocation_id, diagnostic)
                if isinstance(exc, OpenCodeStartupError) and step == 0 and all(
                    op["state"] in {"cleaned", "not_launched"}
                    for op in self.native_ownership.for_invocation(invocation_id)
                ):
                    return {"outcome": "failed", "failure": {"code": "runtime_startup_failed", "type": type(exc).__name__}}
                if (isinstance(exc, (OpenCodeConfigurationError, OpenCodePermissionError))
                        or isinstance(exc, OpenCodeError) and exc.error_type is not None):
                    # Only an explicit definite rejection settles an adapter
                    # failure. Zero charged turns cannot prove that a native
                    # message was not submitted or its session left untouched.
                    return {"outcome": "failed", "failure": {"code": "runtime_rejected", "type": type(exc).__name__}}
                raise
            finally:
                original_failure = sys.exc_info()[1]
                with self._lock:
                    monitor_stop.set()
                if monitor is not None:
                    join_error = None
                    try:
                        finished = context._worker_finished(monitor, 10)
                    except BaseException as exc:
                        join_error = exc
                        finished = False
                    if not finished:
                        if join_error is None:
                            join_error = context._worker_join_errors.get(monitor)
                        diagnostic_error = None
                        try:
                            self.store.diagnostic(invocation_id, {"phase": "supervision_cleanup",
                                "code": "cleanup_unknown", "original_type":
                                None if original_failure is None else type(original_failure).__name__})
                        except BaseException as exc:
                            diagnostic_error = exc
                        _raise_observer_cleanup(original_failure, join_error, diagnostic_error)
                    if preserve_supervision is not None and preserve_supervision.is_set():
                        try:
                            self._retire_supervision(context)
                        except BaseException as retirement_error:
                            _raise_observer_cleanup(original_failure, None, retirement_error)
                if server is not None and server.cleanup_complete:
                    with self._tool_servers_lock:
                        self._tool_servers.discard(server)

        # A crash after model submission is an SDK indeterminate effect, never
        # a blind retry under a new lease. SDK commits remain authoritative.
        return kernel_context.effects.execute_once("runtime:" + invocation_id,
            "agent.runtime", {"invocation_id": invocation_id}, perform)

    def _retire_supervision(self, context):
        row, lease = context.row, context.kernel_context.lease
        identity = {"run_id": row["run_id"], "invocation_id": row["invocation_id"],
            "execution_id": lease.execution_id, "attempt": lease.attempt, "fence": lease.fence}
        self.supervision.observe(identity, row["config"]["supervision"], None, authority_active=False)

    def _supervision_metrics_snapshot(self, context, policy, *, _artifact_versions=None):
        metrics = policy.get("metrics", ["artifact_versions"])
        if metrics == ["artifact_versions"]:
            return None
        snapshot = {}
        if "artifact_versions" in metrics:
            if _artifact_versions is None:
                from .supervision import artifact_versions as _artifact_versions
            snapshot["artifact_versions"] = _artifact_versions(self.store, context.row["invocation_id"])
        if "native_activity" in metrics:
            kc = getattr(context, "kernel_context", None)
            activity = getattr(kc, "activity", None) if kc is not None else None
            if activity is not None and callable(getattr(activity, "snapshot", None)):
                act = activity.snapshot()
                raw_m = act.get("metrics", {})
                snapshot["native_activity"] = {
                    k: (int(v.get("count", 0)) if isinstance(v, dict) else int(v or 0))
                    for k, v in raw_m.items()
                }
            else:
                na = getattr(context, "native_activity", None)
                snapshot["native_activity"] = {"cycle": int(getattr(na, "cycle", 0) or 0)}
        if "model_turns" in metrics:
            snapshot["model_turns"] = int(getattr(context, "_turn", 0))
        if "validation_steps" in metrics:
            snapshot["validation_steps"] = int(getattr(context, "_validation_steps", 0))
        if "custom_progress" in metrics:
            snapshot["custom_progress"] = int(getattr(context, "_custom_progress", 0))
        return snapshot

    def _execute_supervision_actions(self, context, intent, policy, snapshot):
        actions = policy.get("actions", ["diagnose"])
        recorded_actions = {
            item["action"]
            for item in self.supervision.actions_for(intent["identity"]["invocation_id"])
            if item["incident_id"] == intent["incident_id"]
        }
        # A later ``diagnose`` must still see a pending Intent, so earlier
        # actions only resolve the Intent when no diagnose follows.
        resolve = "diagnose" not in actions
        for action in actions:
            if action == "diagnose":
                if intent["state"] == "pending" or action not in recorded_actions:
                    self.coordination.diagnose(context, intent)
            elif action in recorded_actions:
                continue
            elif action == "inject_guidance":
                msg = f"Supervision detected stall ({intent['reason']}); adjust approach or publish progress."
                self.supervision.record_action(
                    intent,
                    "inject_guidance",
                    {"reason": intent["reason"], "metrics": intent.get("metrics")},
                    guidance_message=msg,
                    resolve_intent=resolve,
                )
            elif action == "rework":
                context._rework_requested = True
                context._rework_feedback = f"Supervision requested rework ({intent['reason']})"
                self.supervision.record_action(
                    intent,
                    "rework",
                    {"reason": intent["reason"], "rework_route": context.row["config"].get("recovery", {}).get("rework")},
                    resolve_intent=resolve,
                )
            elif action == "escalate":
                detail = {"reason": intent["reason"], "metrics": intent.get("metrics")}
                self.supervision.record_action(intent, "escalate", detail, resolve_intent=resolve)
                self.store.diagnostic(
                    context.row["invocation_id"],
                    {"phase": "supervision_escalation", "incident_id": intent["incident_id"], **detail},
                )
                journal = getattr(self.runtime, "observation_journal", None)
                kc = getattr(context, "kernel_context", None)
                activity = getattr(kc, "activity", None) if kc is not None else None
                if activity is not None and callable(getattr(activity, "phase", None)):
                    try:
                        activity.phase("supervision_escalated", details={"incident_id": intent["incident_id"], "reason": intent["reason"]})
                    except Exception:
                        pass
                elif journal is not None and kc is not None:
                    try:
                        from ..observability import ObservationIdentity
                        lease = kc.lease
                        journal.phase(
                            ObservationIdentity(lease.execution_id, lease.attempt, lease.fence),
                            "supervision_escalated",
                            details={"incident_id": intent["incident_id"], "reason": intent["reason"]},
                        )
                    except Exception:
                        pass
            elif action == "cancel_and_retry":
                lease = context.kernel_context.lease
                available = context._step_retry_available()
                self.supervision.record_action(
                    intent,
                    "cancel_and_retry",
                    {"execution_id": lease.execution_id, "reason": intent["reason"],
                     "mode": "step_abort_retry", "applied": available},
                    resolve_intent=resolve,
                )
                if available:
                    reason = intent["reason"]
                    context._abort_step_for_retry(f"Supervision aborted the step ({reason}); retry it.")

    def _supervise(self, context, stop, preserve_on_stop=None):
        """Observe committed metrics; execute configured supervision actions."""
        from .supervision import artifact_versions
        row, lease = context.row, context.kernel_context.lease
        policy = row["config"]["supervision"]
        identity = {"run_id": row["run_id"], "invocation_id": row["invocation_id"],
            "execution_id": lease.execution_id, "attempt": lease.attempt, "fence": lease.fence}
        authority_lost = False
        observation_failed = False
        try:
            while not stop.is_set():
                snapshot = self.runtime.kernel.get(lease.execution_id)
                active = (not context._authority_cancelled() and time.time() < row["deadline"]
                    and snapshot.state == "running" and snapshot.attempt == lease.attempt
                    and snapshot.fence == lease.fence)
                metrics_snap = (
                    self._supervision_metrics_snapshot(context, policy, _artifact_versions=artifact_versions)
                    if active else None
                )
                intent = self.supervision.observe(
                    identity, policy, artifact_versions(self.store, row["invocation_id"]),
                    authority_active=active, metrics_snapshot=metrics_snap,
                )
                if not active:
                    authority_lost = True
                    break
                if intent is not None and not stop.is_set():
                    from .tools import ToolCallError
                    try:
                        self._execute_supervision_actions(context, intent, policy, snapshot)
                    except ToolCallError as exc:
                        if exc.code == "agent_supervision_stopped":
                            break
                        if exc.code not in {"agent_control_busy", "agent_supervision_stale"}:
                            raise
                if stop.wait(min(1, policy["interval_seconds"])):
                    break
        except Exception as exc:
            observation_failed = True
            self.store.diagnostic(row["invocation_id"], {"phase": "supervision",
                "error_type": type(exc).__name__, "code": getattr(exc, "code", None)})
        finally:
            handoff = (preserve_on_stop is not None and preserve_on_stop.is_set()
                       and stop.is_set() and not authority_lost and not observation_failed
                       and sys.exc_info()[0] is None)
            if not handoff:
                self.supervision.observe(identity, policy, None, authority_active=False)

    def start(self) -> AgentApp:
        with self._lock:
            self._ensure_open()
            if not self._started:
                automatic = any(config["trigger"]["mode"] in {"schedule", "state"}
                       for config in self.spec.to_dict()["agents"].values())
                if automatic and not self._triggers_paused:
                    if self.config_version is None:
                        self.config_version, self._prompt_sources = self._capture_version(self.spec)
                    self._activate_triggers()
                elif not automatic:
                    with self.store.transaction(_read_only=True) as db:
                        has_current = db.execute("SELECT 1 FROM agent_trigger_current LIMIT 1").fetchone() is not None
                    if has_current:
                        with self.store.transaction() as db:
                            self.triggers.deactivate_missing(db, ())
                self._host_start_attempted = True
                if self.host is not None:
                    try:
                        self.host.start()
                    except BaseException as start_error:
                        self._host_start_error = start_error
                        self._closing.set()
                        try:
                            self.coordination.begin_shutdown()
                        except BaseException as fence_error:
                            self._host_start_fence_error = fence_error
                            if not isinstance(fence_error, Exception) and isinstance(start_error, Exception):
                                raise fence_error from start_error
                        raise
                self._started = True
                self._cleanup_settled_invocation_workdirs(limit=16)
            return self

    def _is_closed_or_stopping(self):
        closing = getattr(self, "_closing", None)
        if getattr(self, "_closed", False) or (closing is not None and closing.is_set()):
            return True
        stopping = False
        if getattr(self, "_owns_orchestrator", False):
            if getattr(self, "_host_start_attempted", False):
                host = getattr(self, "host", None)
                runtime_host = None if host is None else getattr(host, "runtime_host", None)
                if runtime_host is not None and runtime_host.health().state in {"failed", "stopping", "stopped"}:
                    stopping = True
        elif getattr(self, "_shared_runtime_host", None) is not None:
            if self._shared_runtime_host.health().state in {"failed", "stopping", "stopped"}:
                stopping = True
        if stopping:
            if closing is not None and hasattr(closing, "set"):
                closing.set()
            coordination = getattr(self, "coordination", None)
            if coordination is not None:
                coordination.begin_shutdown()
            return True
        return False

    def _ensure_open(self):
        if self._is_closed_or_stopping():
            raise RuntimeError("agent application is closed or stopping")

    def _before_runtime_close_once(self, *, deadline: float | None = None):
        if deadline is None:
            self._before_close_lock.acquire()
        elif not self._before_close_lock.acquire(timeout=max(0, deadline - time.monotonic())):
            raise _ObservationCleanupPendingError("agent application cleanup remains in progress")
        try:
            if self._before_close_ran:
                return
            self._before_runtime_close(deadline=deadline)
            self._before_close_ran = True
        finally:
            self._before_close_lock.release()

    def _retain_foreground(self, owner):
        with self._lock:
            self._ensure_open()
            if self._foreground_owner is not None:
                raise _ForegroundOwnershipError('foreground host already owns application')
            self._foreground_owner = owner

    def _release_foreground(self, owner, *, deadline=None):
        if deadline is None:
            self._lock.acquire()
        elif not self._lock.acquire(timeout=max(0, deadline - time.monotonic())):
            raise TimeoutError("application is busy; foreground ownership retained")
        try:
            if self._foreground_owner is None:
                return
            if self._foreground_owner is not owner:
                raise _ForegroundOwnershipError('foreground host ownership mismatch')
            self._foreground_owner = None
            self._notify_invocation_wakeup()
        finally:
            self._lock.release()

    def close(self, timeout=25 if os.name == "nt" else 10):
        if type(timeout) not in (int, float) or not 0 <= timeout < float("inf"):
            raise ValueError("timeout must be finite and non-negative")
        close_deadline = time.monotonic() + timeout
        # Do not hold the admission lock while joining workers. Serialize the
        # whole ownership teardown so a stale closer cannot remove a reopened
        # host's routing or release the same file descriptor twice.
        if not self._close_lock.acquire(timeout=max(0, close_deadline - time.monotonic())):
            raise TimeoutError("another application close is still in progress")
        try:
            return self._close_before(close_deadline)
        finally:
            self._close_lock.release()

    def _before_runtime_close(self, *, deadline: float | None = None):
        """Keep the Kernel alive until invocation and HTTP owners are quiescent.

        The host owns this callback and may wait beyond an individual close
        deadline. Registration relies on the cooperative worker contract.
        """
        from .tools import ToolCleanupUnknownError

        with self._lock:
            self._closing.set()
            self._notify_invocation_wakeup()
            self.coordination.begin_shutdown()
            foreground = self._foreground_owner
            if foreground is not None:
                # Do not call request_stop: that changes durable trigger/service
                # configuration, and may wait on this host's own shutdown.
                foreground.stopping.set()
        quiesce_delay = .005
        while True:
            wait_timeout = .1 if deadline is None else min(.1, max(0, deadline - time.monotonic()))
            if not self.coordination.wait_for_quiescence(wait_timeout):
                if deadline is not None and time.monotonic() >= deadline:
                    raise _ObservationCleanupPendingError("agent application cleanup remains pending")
                continue
            cond = getattr(self, "_invocation_wakeup", None)
            if cond is not None:
                with cond:
                    seq = getattr(self, "_invocation_seq", 0)
            else:
                seq = None
            with self._lock:
                foreground = self._foreground_owner
            if foreground is not None:
                if deadline is not None and time.monotonic() >= deadline:
                    raise _ObservationCleanupPendingError("agent application cleanup remains pending")
                fg_wait = .05 if deadline is None else min(.05, max(0, deadline - time.monotonic()))
                if cond is not None:
                    with cond:
                        if getattr(self, "_invocation_seq", 0) == seq:
                            cond.wait(fg_wait)
                else:
                    time.sleep(fg_wait)
                if deadline is not None and time.monotonic() >= deadline:
                    raise _ObservationCleanupPendingError("agent application cleanup remains pending")
                continue
            # ToolServer owns one shared close initiation for its timer,
            # context manager and this host barrier. Initiate before waiting
            # for invocation resource proof: that proof itself requires the
            # server to finish. Never hold registry locks while closing.
            with self._tool_servers_lock:
                servers = tuple(self._tool_servers)
            # A failure between attaching the constructor result and adding
            # it to _tool_servers must still leave a closable exact owner.
            with self._resources_lock:
                startups = tuple(resource for resource in self._resources
                                 if isinstance(resource, _ToolServerStartup))
            attached = tuple(server for server in
                             (startup.attached_server() for startup in startups)
                             if server is not None)
            for server in {*servers, *attached}:
                if server not in self._tool_server_close_attempts:
                    self._tool_server_close_attempts[server] = None
                    try:
                        server.close()
                    except ToolCleanupUnknownError as error:
                        # A live callback may settle later. The server retains
                        # its own exact shutdown owner and initiation error.
                        self._tool_server_close_attempts[server] = error
                    except BaseException as error:
                        self._tool_server_close_attempts[server] = error
                        raise
            with self._resources_lock:
                local_owners = tuple(self._local_resource_owners.values())
            for identity, context in local_owners:
                self._release_local_resources(identity, context)
            with self._resources_lock:
                local_owners = tuple(self._local_resource_owners.values())
                resources = tuple(self._resources)
            if not all(self._quiescent_unknown_without_native(identity, context)
                       for identity, context in local_owners):
                if deadline is not None and time.monotonic() >= deadline:
                    raise _ObservationCleanupPendingError("agent application cleanup remains pending")
                time.sleep(quiesce_delay if deadline is None else min(quiesce_delay, max(0, deadline - time.monotonic())))
                quiesce_delay = min(.05, quiesce_delay * 2)
                continue
            if (not all(getattr(resource, 'cleanup_complete', False) is True for resource in resources)
                    or not all(server.cleanup_complete for server in servers)):
                if deadline is not None and time.monotonic() >= deadline:
                    raise _ObservationCleanupPendingError("agent application cleanup remains pending")
                time.sleep(quiesce_delay if deadline is None else min(quiesce_delay, max(0, deadline - time.monotonic())))
                quiesce_delay = min(.05, quiesce_delay * 2)
                continue
            # All cooperative producers have exited and their context registries
            # are sealed. Recheck the host registries while holding their locks.
            with self._lock, self._resources_lock, self._tool_servers_lock:
                if (self._foreground_owner is None
                        and len(local_owners) == len(self._local_resource_owners)
                        and all(self._local_resource_owners.get(identity['invocation_id']) == (identity, context)
                                for identity, context in local_owners)
                        and all(self._quiescent_unknown_without_native(identity, context)
                                for identity, context in local_owners)
                        and {id(x) for x in resources} == {id(x) for x in self._resources}
                        and {id(x) for x in servers} == {id(x) for x in self._tool_servers}):
                    return
            if deadline is not None and time.monotonic() >= deadline:
                raise _ObservationCleanupPendingError("agent application cleanup remains pending")
            time.sleep(quiesce_delay if deadline is None else min(quiesce_delay, max(0, deadline - time.monotonic())))
            quiesce_delay = min(.05, quiesce_delay * 2)

    def _close_before(self, close_deadline):
        # Once late cleanup is published, its exact result takes precedence,
        # even if it had already set _closed before encountering an error.
        if self._late_close_thread is not None:
            return self._wait_for_late_close(close_deadline)
        if not self._lock.acquire(timeout=max(0, close_deadline - time.monotonic())):
            raise TimeoutError("application is busy; application still owns its resources")
        try:
            foreground = self._foreground_owner
        finally:
            self._lock.release()
        if foreground is not None:
            foreground._prepare_app_close(deadline=close_deadline)
        if not self._lock.acquire(timeout=max(0, close_deadline - time.monotonic())):
            raise TimeoutError("application is busy; application still owns its resources")
        try:
            if self._closed:
                return
            if self._foreground_owner is not None:
                raise _ForegroundOwnershipError('foreground HTTP cleanup is not confirmed; application ownership retained')
            self._closing.set()
            self._notify_invocation_wakeup()
            if not self.coordination.begin_shutdown(deadline=close_deadline):
                raise TimeoutError("coordination is busy; application still owns its resources")
        finally:
            self._lock.release()
        # RuntimeHost.stop also closes its Kernel. Child waiters must leave
        # before that storage teardown, including any thread return tail.
        if not self.coordination.wait_for_quiescence(timeout=max(0, close_deadline - time.monotonic())):
            raise TimeoutError("SDK child waiters have not stopped; application still owns its resources")
        # Keep the routing/OS ownership lock until the SDK confirms cleanup.
        if self._owns_orchestrator:
            from ..orchestrator.host import OrchestratorHostTimeoutError
            retry_delay = 0.01
            while True:
                remaining = max(0.0, close_deadline - time.monotonic())
                try:
                    stopped = self.host.stop(timeout=remaining)
                except OrchestratorHostTimeoutError as exc:
                    report = getattr(exc, "report", None)
                    if (
                        report is not None
                        and getattr(report, "can_continue_waiting", False)
                        and time.monotonic() < close_deadline
                    ):
                        sleep_for = min(retry_delay, max(0.0, close_deadline - time.monotonic()))
                        if sleep_for > 0:
                            time.sleep(sleep_for)
                        retry_delay = min(0.05, retry_delay * 2)
                        if time.monotonic() < close_deadline:
                            continue
                    raise
                if stopped:
                    break
                if time.monotonic() >= close_deadline:
                    raise TimeoutError("SDK host cleanup is incomplete; application still owns its resources")
                sleep_for = min(retry_delay, max(0.0, close_deadline - time.monotonic()))
                if sleep_for > 0:
                    time.sleep(sleep_for)
                retry_delay = min(0.05, retry_delay * 2)
        else:
            try:
                self._before_runtime_close_once(deadline=close_deadline)
            except _ObservationCleanupPendingError as exc:
                raise TimeoutError("SDK runtime cleanup is incomplete; application still owns its resources") from exc
            if self._shared_hooks_installed and self._shared_runtime_host is not None:
                self._shared_runtime_host.remove_progress_hook(self._pump_host_hook)
                self._shared_runtime_host.remove_before_runtime_close(self._before_runtime_close_once)
                self._shared_hooks_installed = False
        self._wait_for_late_close(close_deadline)

    def _wait_for_late_close(self, deadline):
        # _close_lock serializes publication and start.  Publish first: if a
        # start is interrupted, a later caller must not start a second owner.
        if self._late_close_thread is None:
            owner = threading.Thread(target=self._late_close_entry,
                                     name='agent-app-late-close', daemon=True)
            self._late_close_thread = owner
            try:
                owner.start()
            except BaseException as error:
                self._late_close_start_error = error
                raise
        if not self._late_close_done.wait(max(0, deadline - time.monotonic())):
            if self._late_close_start_error is not None:
                raise self._late_close_start_error
            raise TimeoutError('application cleanup is incomplete; ownership retained')
        # The result event is set in the owner's finally block.  Its return
        # tail is still owned until this exact thread has actually exited.
        self._late_close_thread.join(max(0, deadline - time.monotonic()))
        if self._late_close_thread.is_alive():
            raise TimeoutError('application cleanup owner has not exited; ownership retained')
        if self._late_close_error is not None:
            raise self._late_close_error

    def _late_close_entry(self):
        try:
            # Retain the application even after its dispatch entry is removed.
            # This lock is acquired by the owner, never by the bounded caller.
            with _INITIALIZING_APPS_LOCK:
                _INITIALIZING_APPS[id(self)] = self
            self._late_close_phase = 'orchestrator'
            if self._owns_orchestrator:
                self.orchestrator.close()
            self.store.close()
            self.budget.close()
            self._late_close_phase = 'workspace'
            if self.workspace_ownership is not None:
                self.workspace_ownership.close()
            self._late_close_phase = 'gateway'
            with _HOSTS_LOCK:
                if _HOSTS.get(self.host_key) is self:
                    _HOSTS.pop(self.host_key)
            self._late_close_phase = 'host_lock'
            self._release_host_lock()
            with _INITIALIZING_APPS_LOCK:
                self._late_close_phase = 'complete'
                self._closed = True
                _INITIALIZING_APPS.pop(id(self), None)
        except BaseException as error:
            # In particular, a failed os.close may have closed the descriptor.
            # Preserve the exact error and never repeat this owner's phases.
            self._late_close_error = error
        finally:
            self._late_close_done.set()

    def __enter__(self) -> AgentApp:
        return self.start()

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close()
        except BaseException as close_error:
            if exc is None:
                raise
            evidence = _ContextCloseError(exc, close_error, exc.__cause__)
            BaseException.__context__.__set__(close_error, None)
            if not isinstance(close_error, Exception) and isinstance(exc, Exception):
                raise close_error from evidence
            raise exc.with_traceback(traceback) from evidence


_BASE_APP_PUMP = AgentApp._pump
_BASE_APP_PUMP_IMPL = AgentApp._pump_with_retirement_admitted
_BASE_APP_RECONCILE_ONE = AgentApp._reconcile_one
_BASE_APP_ADVANCE_RUN = AgentApp._advance_run
_BASE_ORCH_CREATE_RUN = Orchestrator.create_run
_BASE_ORCH_GET_RECEIPT = Orchestrator.get_command_receipt
_MISSING_ORCH_SEQ = object()
