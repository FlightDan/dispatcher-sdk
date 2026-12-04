"""Lifecycle host for the local Kernel/Execution Bridge.

The host is intentionally an integration boundary, not another workflow
layer.  One coordinator owns every Bridge call; a fixed pool owns only
``runtime.run_once`` calls.  This keeps the Bridge event cursor and its
delivery leases single-writer while allowing Kernel executions to overlap.
"""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict, dataclass
import inspect
import math
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
import weakref
from typing import Any, Callable, Protocol

_LIVE_RUNTIME_HOSTS: weakref.WeakSet[Any] = weakref.WeakSet()
_INTERPRETER_EXITING = False


def _stop_live_hosts_at_exit() -> None:
    global _INTERPRETER_EXITING
    _INTERPRETER_EXITING = True
    for host in list(_LIVE_RUNTIME_HOSTS):
        try:
            with host._lock:
                if (
                    host._state in {"starting", "running"}
                    and host._stop_started_at is None
                    and not host._stop_event.is_set()
                ):
                    host._root_commit_fenced = True
                    host._root_commit_condition.notify_all()
                    host._stop_deadline = time.monotonic() + 2.0
                    host._stop_event.set()
                    host._wake_event.set()
        except BaseException:
            pass


# Register AFTER importing concurrent.futures so threading._register_atexit LIFO
# order unblocks live RuntimeHosts BEFORE concurrent.futures.thread._python_exit.
if hasattr(threading, "_register_atexit"):
    threading._register_atexit(_stop_live_hosts_at_exit)

from .runtime import (InProcessRuntime, _ObservationCleanupPendingError, _UnpersistedDiagnosticsError,
                      _ThreadCompletionHandoffPendingError)
from .errors import BudgetScanContinuation
from ._host_launcher import HostLauncher

_DIAGNOSTIC_CLOSE_RETRY_SECONDS = 5.0
_OWNER_CONFIRMATION_ATTEMPTS = 3
_OWNER_CONFIRMATION_RETRY_SECONDS = 0.01


def _raise_diagnostic_failure(error: BaseException, diagnostic: BaseException) -> None:
    # Preserve the original interrupt, or give a new interrupt priority over
    # an ordinary original error. Keep both exact exception objects and the
    # chosen exception's existing cause; raising can replace its context.
    if not isinstance(error, Exception) or isinstance(diagnostic, Exception):
        chosen, other = error, diagnostic
    else:
        chosen, other = diagnostic, error
    BaseException.__setattr__(chosen, "_runtime_host_prior_context", chosen.__context__)
    BaseException.__setattr__(chosen, "_runtime_host_diagnostic_peer", other)
    raise chosen.with_traceback(chosen.__traceback__)


class RuntimeHostBridge(Protocol):
    """The small transport surface required by :class:`RuntimeHost`."""

    def pump(self, *, limit: int = 100) -> object: ...

    def sweep(self, *, limit: int = 100) -> object: ...


@dataclass(frozen=True)
class RuntimeHostError:
    at: float
    source: str
    error_type: str
    message: str
    consecutive: int
    execution_id: str | None = None
    attempt: int | None = None
    fence: int | None = None
    phase: str | None = None
    process_cleanup: str | None = None
    diagnostic_saved: bool | None = None
    execution_assignment: str | None = None
    worker_id: str | None = None


@dataclass(frozen=True)
class RuntimeHostHealth:
    state: str
    coordinator_alive: bool
    worker_count: int
    active_workers: int
    completed_workers: int
    wake_count: int
    last_pump_at: float | None
    last_sweep_at: float | None
    error_count: int
    retry_count: int
    last_error: RuntimeHostError | None
    recent_errors: tuple[RuntimeHostError, ...]


@dataclass(frozen=True)
class StopPhase:
    """One observable phase of a host shutdown."""

    name: str
    status: str
    started_at: float | None
    finished_at: float | None
    elapsed_seconds: float | None
    error_type: str | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class StopReport:
    """A point-in-time, JSON-serializable snapshot of host shutdown.

    ``pending_delivery_count`` and ``pending_delivery_persisted`` are scoped to
    application notification delivery.  ``None`` means the host did not
    observe the value; shutdown reporting never performs a potentially
    blocking durable-store scan to fill either field.

    ``can_continue_waiting`` describes an unfinished host thread or retained
    Runtime cleanup that a later ``stop`` can resume. It does not promise
    that the operation holding up shutdown will finish.

    ``last_progress_at`` is a process-local monotonic timestamp, not a wall
    time or evidence of business progress.  Execution identities and durable
    obligations are ``None`` when this bounded snapshot did not inspect them.
    The ``in_process_partial`` scope contains only registered process/thread
    identities and locally retained outcomes; it is not a durable or complete
    inventory and cannot establish that cleanup is complete.
    """

    scope: str
    status: str
    started_at: float
    finished_at: float | None
    elapsed_seconds: float
    timeout_seconds: float | None
    phases: tuple[StopPhase, ...]
    unfinished_phases: tuple[str, ...]
    active_worker_count: int
    notification_thread_alive: bool | None
    pending_delivery_count: int | None
    pending_delivery_persisted: bool | None
    can_continue_waiting: bool
    errors: tuple[RuntimeHostError, ...] = ()
    last_progress_at: float | None = None
    active_execution_identities: tuple[tuple[str, int, int], ...] | None = None
    pending_settlement_count: int | None = None
    pending_effect_count: int | None = None
    pending_cleanup_count: int | None = None
    pending_diagnostic_count: int | None = None
    unknown_diagnostic_handoff_count: int | None = None
    failed_diagnostic_execution_count: int | None = None
    diagnostic_retention_overflow: bool | None = None
    obligation_scope: str = "not_inspected"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class RuntimeHost:
    """Run the Kernel and Bridge continuously inside one process.

    ``RuntimeHost`` owns the supplied runtime for its lifetime.  ``stop``
    drains active ``run_once`` calls, performs one final Bridge flush, closes
    the runtime, and joins the coordinator. A finite stop timeout bounds the
    caller's wait. If workers are still active, their authority is revoked;
    the cleanup owner retains the runtime until draining and the optional
    ``before_runtime_close`` hook have completed. A timed-out caller may
    continue waiting by calling ``stop`` again.
    """

    def __init__(
        self,
        runtime: InProcessRuntime,
        bridge: RuntimeHostBridge,
        *,
        worker_count: int = 4,
        sweep_interval: float = 1.0,
        pump_interval: float = 0.05,
        batch_size: int = 100,
        retry_initial: float = 0.1,
        retry_max: float = 5.0,
        progress_hook: Callable[[], bool] | None = None,
        before_runtime_close: Callable[..., Any] | None = None,
        idle_prune_min_age_seconds: float | None = 5.0,
        idle_prune_batch_limit: int = 256,
    ) -> None:
        if not callable(getattr(runtime, "run_once", None)):
            raise TypeError("runtime must provide run_once")
        if not callable(getattr(runtime, "reap", None)):
            raise TypeError("runtime must provide reap")
        if not callable(getattr(runtime, "close", None)):
            raise TypeError("runtime must provide close")
        if not callable(getattr(bridge, "pump", None)) or not callable(
            getattr(bridge, "sweep", None)
        ):
            raise TypeError("bridge must provide pump and sweep")
        self.runtime = runtime
        self.bridge = bridge
        if hasattr(runtime, "_host_attached"):
            runtime._host_attached = True
        self.worker_count = self._positive_int(worker_count, "worker_count")
        self.sweep_interval = self._positive_number(sweep_interval, "sweep_interval")
        self.pump_interval = self._positive_number(pump_interval, "pump_interval")
        self.batch_size = self._positive_int(batch_size, "batch_size")
        self.retry_initial = self._positive_number(retry_initial, "retry_initial")
        self.retry_max = self._positive_number(retry_max, "retry_max")
        if self.retry_max < self.retry_initial:
            raise ValueError("retry_max must be at least retry_initial")
        if idle_prune_min_age_seconds is not None:
            if (
                type(idle_prune_min_age_seconds) not in (int, float)
                or not math.isfinite(idle_prune_min_age_seconds)
                or idle_prune_min_age_seconds < 0
            ):
                raise ValueError("idle_prune_min_age_seconds must be non-negative or None")
            idle_prune_min_age_seconds = float(idle_prune_min_age_seconds)
        if type(idle_prune_batch_limit) is not int or not 1 <= idle_prune_batch_limit <= 4096:
            raise ValueError("idle_prune_batch_limit must be in 1..4096")
        self.idle_prune_min_age_seconds = idle_prune_min_age_seconds
        self.idle_prune_batch_limit = idle_prune_batch_limit
        if progress_hook is not None and not callable(progress_hook):
            raise TypeError("progress_hook must be callable or None")
        self.progress_hook = progress_hook
        self._progress_hooks: list[Callable[[], bool]] = [] if progress_hook is None else [progress_hook]
        if before_runtime_close is not None and not callable(before_runtime_close):
            raise TypeError("before_runtime_close must be callable or None")
        self.before_runtime_close = before_runtime_close
        self._before_runtime_close_hooks: list[Callable[..., Any]] = (
            [] if before_runtime_close is None else [before_runtime_close]
        )
        self._completed_before_runtime_close_hooks: list[Callable[..., Any]] = []
        self._before_runtime_close_error: BaseException | None = None

        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._state = "new"
        # Root acceptance owns its SQLite commit independently of the host
        # lock. Terminal publication and physical close must account for that
        # owner, including an unconfirmed completion.
        self._root_commit_fenced = False
        self._root_commit_condition = threading.Condition(self._lock)
        # A returned owner does not open admission until its caller explicitly
        # acknowledges receiving it. This survives an interrupted handoff.
        self._root_commit_handoff: tuple[object, object, threading.Thread] | None = None
        self._root_commit_owners: dict[object, object] = {}
        self._root_commit_creators: dict[object, threading.Thread] = {}
        # Keep nested handoffs separately, including rejected attempts. An
        # inner rejection must not erase its caller's unreturned owner.
        self._root_commit_begins: dict[threading.Thread, list[tuple[object, object | None, object]]] = {}
        self._root_commit_unknown: set[object] = set()
        self._root_commits_settled = threading.Event()
        self._root_commits_settled.set()
        self._root_failure_pending = False
        self._coordinator: threading.Thread | None = None
        # A start caller owns construction even before a coordinator exists.
        # Shutdown must not close its runtime while that caller can still
        # publish an executor or coordinator.
        self._startup_construction_published = False
        self._startup_construction_done = threading.Event()
        self._coordinator_entered = threading.Event()
        self._coordinator_start_resolved = threading.Event()
        self._coordinator_start_error: BaseException | None = None
        # Events are wake hints. A set() can raise after waking its waiters;
        # only these published phases authorize entry or joining the owner.
        self._coordinator_start_published = False
        self._coordinator_entry_published = False
        self._coordinator_run_guard_entered = False
        self._coordinator_entry_failures: list[BaseException] = []
        self._shutdown_owner: threading.Thread | None = None
        self._shutdown_owner_submission_failed = False
        self._shutdown_owner_submission = None
        # Startup may fail before a coordinator exists. Its caller can own
        # inline cleanup without its entire thread lifetime being the cleanup
        # lifetime. A reserved but unfinished handoff remains unknown.
        self._inline_cleanup_owner: threading.Thread | None = None
        self._inline_cleanup_finished = threading.Event()
        # A start caller reserves the handoff before it changes host state;
        # a failure may interrupt bookkeeping before a cleanup owner exists.
        self._startup_cleanup_selected = threading.Event()
        self._startup_handoff_owner: threading.Thread | None = None
        self._startup_cleanup_owner_error: BaseException | None = None
        self._shutdown_owner_start_error: BaseException | None = None
        self._shutdown_owner_start_async = False
        self._shutdown_owner_start_published = False
        self._startup_error: BaseException | None = None
        self._shutdown_owner_entered = threading.Event()
        self._executor: ThreadPoolExecutor | None = None
        self._futures: set[Future[Any]] = set()
        self._probe_futures: set[Future[Any]] = set()
        self._probe_started_at: dict[Future[Any], float] = {}
        self._future_wake_gen: dict[Future[Any], int] = {}
        self._wake_pending = False
        self._pump_requested = False
        self._queue_likely_empty = False
        self._empty_poll_streak = 0
        self._next_worker_poll = 0.0
        self._idle_prune_dirty = True
        self._last_activity_mono = time.monotonic()
        self._wake_count = 0
        self._completed_workers = 0
        self._last_pump_at: float | None = None
        self._last_sweep_at: float | None = None
        self._error_count = 0
        self._retry_count = 0
        self._last_error: RuntimeHostError | None = None
        self._recent_errors: list[RuntimeHostError] = []
        self._consecutive_errors: dict[str, int] = {}
        self._retry_at: dict[str, float] = {}
        self._runtime_stop_requested = False
        self._runtime_stop_owner: threading.Thread | None = None
        self._runtime_stop_owner_entered = threading.Event()
        self._runtime_stop_start_published = False
        self._runtime_stop_entry_published = False
        self._runtime_stop_completed = False
        self._runtime_stop_owner_failed = False
        self._shutdown_lock = threading.RLock()
        self._idle_prune_lock = threading.Lock()
        self._shutdown_attempted = False
        self._runtime_close_completed = False
        self._runtime_close_pending: _ObservationCleanupPendingError | None = None
        self._runtime_close_retry: tuple[threading.Event, list, threading.Event] | None = None
        self._runtime_stop_submission_failure = None
        self._runtime_stop_submission_resolved = False
        self._runtime_stop_submission = None
        self._shutdown_error: BaseException | None = None
        self._shutdown_errors: list[BaseException] = []
        self._coordinator_error: BaseException | None = None
        self._coordinator_diagnostic_error: BaseException | None = None
        self._coordinator_first_interrupt: BaseException | None = None
        self._final_flush_owner: threading.Thread | None = None
        self._final_flush_failed = False
        self._final_flush_error: BaseException | None = None
        self._stop_started_at: float | None = None
        self._stop_finished_at: float | None = None
        self._stop_timeout: float | None = None
        self._stop_deadline: float | None = None
        self._stop_status = "not_started"
        self._stop_phases: dict[str, dict[str, Any]] = {
            name: {
                "status": "not_started",
                "started_at": None,
                "finished_at": None,
                "error_type": None,
                "error_message": None,
            }
            for name in (
                "worker_drain",
                "executor_shutdown",
                "final_pump",
                "runtime_close",
            )
        }

        # A composition created before this host may have handed the Bridge
        # an adapter which still points only at SQLiteKernel.  Binding here is
        # deliberately duck-typed so RuntimeHost does not own Orchestrator
        # models or import the business transport.
        bind_runtime = getattr(getattr(bridge, "kernel", None), "bind_runtime", None)
        if callable(bind_runtime):
            bind_runtime(runtime)
        self._stop_launcher = HostLauncher(fork_guard=self._lock)
        self._launcher_finalizer = weakref.finalize(self, self._stop_launcher.retire)
        _LIVE_RUNTIME_HOSTS.add(self)

    @staticmethod
    def _positive_int(value: object, label: str) -> int:
        if type(value) is not int or value < 1:
            raise ValueError(f"{label} must be a positive integer")
        return value

    @staticmethod
    def _positive_number(value: object, label: str) -> float:
        if type(value) not in {int, float} or value <= 0:
            raise ValueError(f"{label} must be a positive number")
        result = float(value)
        if result != result or result in {float("inf"), float("-inf")}:
            raise ValueError(f"{label} must be finite")
        return result

    @staticmethod
    def _root_identity_equal(left: object, right: object) -> bool:
        # Internal identities contain only exact built-in tuples, strings,
        # integers and None. Never invoke user-defined equality under _lock.
        if type(left) is not type(right):
            return False
        if left is None:
            return True
        if type(left) in (str, int):
            return left == right
        if type(left) is tuple:
            return (len(left) == len(right) and
                    all(RuntimeHost._root_identity_equal(a, b) for a, b in zip(left, right)))
        return False

    def _begin_root_commit(self, identity: object = None, *, _attempt: object = None) -> object:
        self._stop_launcher.mark_active()
        if not self._root_identity_equal(identity, identity):
            raise TypeError("root commit identity must contain only tuples, strings, integers or None")
        if _attempt is not None and type(_attempt) is not object:
            raise TypeError("root commit attempt must be a fresh object")
        attempt = object() if _attempt is None else _attempt
        with self._lock:
            thread = threading.current_thread()
            while self._root_commit_handoff is not None and not self._root_commit_fenced:
                if self._root_commit_handoff[2] is thread:
                    raise RuntimeError("root commit handoff is pending on this thread")
                # The fence is authoritative even if a shutdown notification
                # fails before waking an already waiting submitter.
                self._root_commit_condition.wait(.01)
            attempts = self._root_commit_begins.setdefault(thread, [])
            attempts.append((attempt, None, identity))
            if self._root_commit_fenced or self._state not in {"new", "starting", "running"}:
                raise RuntimeError("runtime host is not accepting root commits")
            owner = object()
            try:
                attempts[-1] = (attempt, owner, identity)
                self._root_commit_handoff = (attempt, owner, thread)
                self._root_commits_settled.clear()
                self._root_commit_owners[owner] = identity
                self._root_commit_creators[owner] = thread
            except BaseException:
                # Even a partial registration retains its exact token and
                # prevents resource closure until ownership is established.
                self._root_commits_settled.clear()
                attempts[-1] = (attempt, owner, identity)
                self._root_commit_handoff = (attempt, owner, thread)
                self._root_commit_owners[owner] = identity
                self._root_commit_creators[owner] = thread
                self._fail_locked()
                self._stop_event.set()
                self._wake_event.set()
                self._root_commit_unknown.add(owner)
                raise
            return owner

    def _ack_root_commit(self, owner: object, *, _attempt: object = None) -> None:
        self._stop_launcher._check_process()
        if _attempt is not None and type(_attempt) is not object:
            raise TypeError("root commit attempt must be a fresh object")
        with self._lock:
            handoff = self._root_commit_handoff
            if (handoff is None or handoff[1] is not owner or
                    handoff[2] is not threading.current_thread() or
                    (_attempt is not None and handoff[0] is not _attempt)):
                raise RuntimeError("root commit handoff does not match its owner")
            self._root_commit_condition.notify_all()
            self._root_commit_handoff = None

    def _root_commit_begin_failed(self, identity: object = None, *, _attempt: object = None) -> None:
        self._stop_launcher._check_process()
        if _attempt is not None and type(_attempt) is not object:
            raise TypeError("root commit attempt must be a fresh object")
        with self._lock:
            thread = threading.current_thread()
            attempts = self._root_commit_begins.get(thread)
            if not attempts:
                return
            index = len(attempts) - 1
            if _attempt is not None:
                while index >= 0 and attempts[index][0] is not _attempt:
                    index -= 1
            if index < 0 or not self._root_identity_equal(attempts[index][2], identity):
                return
            _, owner, owner_identity = attempts[index]
            if owner is None:
                del attempts[index]
                if not attempts:
                    del self._root_commit_begins[thread]
                return
            if owner not in self._root_commit_owners:
                self._root_commits_settled.clear()
                self._root_commit_owners[owner] = owner_identity
                self._root_commit_creators[owner] = thread
            self._fail_locked()
            self._stop_event.set()
            self._wake_event.set()
            self._root_commit_unknown.add(owner)
            del attempts[index]
            if not attempts:
                del self._root_commit_begins[thread]

    def _end_root_commit(self, owner: object, *, complete: bool) -> None:
        self._stop_launcher._check_process()
        if type(complete) is not bool:
            raise TypeError("complete must be a bool")
        with self._lock:
            if owner not in self._root_commit_owners:
                raise RuntimeError("unknown root commit owner")
            if owner in self._root_commit_unknown:
                raise RuntimeError("root commit completion is unconfirmed")
            if not complete:
                # Close the admission gate before doing any additional
                # bookkeeping that itself could be interrupted.
                self._fail_locked()
                self._stop_event.set()
                self._wake_event.set()
                self._root_commit_unknown.add(owner)
                return
            try:
                thread = self._root_commit_creators.get(owner)
                attempts = self._root_commit_begins.get(thread)
                if attempts is not None:
                    attempts[:] = [attempt for attempt in attempts if attempt[1] is not owner]
                    if not attempts:
                        del self._root_commit_begins[thread]
                del self._root_commit_owners[owner]
                self._root_commit_creators.pop(owner, None)
                if self._root_commit_handoff is not None and self._root_commit_handoff[1] is owner:
                    self._root_commit_condition.notify_all()
                    self._root_commit_handoff = None
                if not self._root_commit_owners:
                    if self._root_failure_pending:
                        self._state = "failed"
                        self._root_failure_pending = False
                    self._root_commits_settled.set()
            except BaseException:
                if owner in self._root_commit_owners:
                    # The exact owner is still unresolved. Never let a
                    # failed bookkeeping handoff leave admission open.
                    self._fail_locked()
                    self._stop_event.set()
                    self._wake_event.set()
                    self._root_commit_unknown.add(owner)
                else:
                    # Removal is only attempted after the caller confirmed
                    # physical completion; release its pending handoff.
                    if self._root_commit_handoff is not None and self._root_commit_handoff[1] is owner:
                        self._root_commit_condition.notify_all()
                        self._root_commit_handoff = None
                    if not self._root_commit_owners:
                        if self._root_failure_pending:
                            self._state = "failed"
                            self._root_failure_pending = False
                        self._root_commits_settled.set()
                raise

    def _fail_locked(self) -> None:
        """Fence admission and defer failed publication through commit owners."""
        self._root_commit_fenced = True
        self._root_commit_condition.notify_all()
        if self._root_commit_owners:
            self._root_failure_pending = True
            self._state = "stopping"
        else:
            self._state = "failed"
            self._root_failure_pending = False

    def _publish_startup_cleanup_selection_locked(
        self, startup_error: BaseException, startup_traceback: Any,
        owner_error: BaseException | None = None,
    ) -> None:
        try:
            self._startup_cleanup_selected.set()
        except BaseException as notification_error:
            # The selected owner, if any, remains reserved. Preserve both
            # errors and never mask an existing interrupt with an ordinary
            # notification failure.
            self._retain_shutdown_error_locked(notification_error)
            errors = (startup_error, owner_error, notification_error)
            chosen = next((error for error in errors
                           if error is not None and not isinstance(error, Exception)), startup_error)
            traceback = startup_traceback if chosen is startup_error else chosen.__traceback__
            peer = startup_error if chosen is notification_error else notification_error
            BaseException.__setattr__(chosen, "_runtime_host_prior_context", chosen.__context__)
            BaseException.__setattr__(chosen, "_runtime_host_diagnostic_peer", peer)
            raise chosen.with_traceback(traceback)

    def _raise_startup_error(self, startup_error: BaseException, startup_traceback: Any,
                             coordinator_start_attempted: bool) -> None:
        if startup_error is not None:
            if coordinator_start_attempted:
                self._record_error("coordinator_start", startup_error)
            # A shutdown hook can wait on other owners which need the host
            # lock. Never invoke it while holding the startup lock.
            if not coordinator_start_attempted:
                if not self._effective_before_runtime_close_hooks():
                    with self._lock:
                        inline_owner = (self._shutdown_owner is None
                                        and self._inline_cleanup_owner is None
                                        and self._startup_cleanup_owner_error is None)
                        if inline_owner:
                            self._inline_cleanup_owner = threading.current_thread()
                        self._publish_startup_cleanup_selection_locked(startup_error, startup_traceback)
                    if inline_owner:
                        try:
                            self._shutdown_resources()
                        except BaseException as exc:
                            # Retain even failures before _shutdown_resources
                            # reaches its own exception boundary.
                            with self._lock:
                                self._retain_shutdown_error_locked(exc)
                                self._fail_locked()
                            self._inline_cleanup_finished.set()
                            raise
                        else:
                            self._inline_cleanup_finished.set()
                else:
                    # A concurrent stop may already have reserved the cleanup
                    # owner after startup released the host lock. Keep that
                    # exact owner, including an ambiguously started one.
                    owner_error = None
                    selected_owner = None
                    with self._lock:
                        if self._shutdown_owner is None and self._startup_cleanup_owner_error is None:
                            try:
                                selected_owner = self._stop_launcher.owner(0,
                                    self._shutdown_owner_entry, 'runtime-host-shutdown')
                                self._shutdown_owner = selected_owner
                                self._shutdown_owner_start_async = True
                            except BaseException as exc:
                                owner_error = exc
                                self._startup_cleanup_owner_error = exc
                                self._shutdown_owner_start_error = exc
                    if selected_owner is not None:
                        try:
                            self._stop_launcher.call(
                                lambda: self._launch_shutdown_owner(selected_owner), selected_owner)
                        except BaseException as exc:
                            with self._lock:
                                self._shutdown_owner_start_error = exc
                                self._shutdown_owner_submission_failed = True
                        owner_error = self._shutdown_owner_start_error
                        if owner_error is not None:
                            with self._lock:
                                self._startup_cleanup_owner_error = owner_error
                    with self._lock:
                        self._publish_startup_cleanup_selection_locked(startup_error, startup_traceback, owner_error)
                    if owner_error is not None:
                        self._record_error("shutdown_owner_start", owner_error)
                    # No second owner may replace an unconfirmed start. If even
                    # Thread construction failed, retain that uncertainty too.
                    if (owner_error is not None and not isinstance(owner_error, Exception)
                            and isinstance(startup_error, Exception)):
                        raise owner_error.with_traceback(owner_error.__traceback__) from startup_error
            raise startup_error.with_traceback(startup_traceback)

    def start(self) -> "RuntimeHost":
        self._stop_launcher.mark_active()
        startup_error = None
        startup_traceback = None
        coordinator_start_attempted = False
        pending_start = False
        construct = False
        executor = None
        reserved = False
        try:
            try:
                with self._lock:
                    if self._state == "starting":
                        if self._startup_handoff_owner is threading.current_thread():
                            raise RuntimeError("cannot reenter host startup")
                        pending_start = True
                    elif self._state == "running":
                        return self
                    elif self._state in {"stopping", "stopped", "failed"}:
                        raise RuntimeError(f"cannot start host in state {self._state}")
                    else:
                        reserved = True
                        self._startup_handoff_owner = threading.current_thread()
                        self._state = "starting"
                        self._stop_event.clear()
                        construct = True
                if construct:
                    try:
                        executor = ThreadPoolExecutor(
                            max_workers=self.worker_count,
                            thread_name_prefix="runtime-host-worker",
                        )
                        # Publish each constructed resource before attempting the next.
                        with self._lock:
                            self._executor = executor
                        coordinator = threading.Thread(
                            target=self._coordinator_entry,
                            name="runtime-host-coordinator",
                            daemon=False,
                        )
                        with self._lock:
                            self._coordinator = coordinator
                    except BaseException as exc:
                        startup_error = exc
                        startup_traceback = exc.__traceback__
                        with self._lock:
                            # The constructor may have returned before an interrupt
                            # prevented the normal publication of its exact result.
                            if executor is not None:
                                self._executor = executor
                            self._startup_error = exc
                            self._coordinator = None
                            self._fail_locked()
                            self._stop_event.set()
                            self._wake_event.set()
                    finally:
                        try:
                            self._startup_construction_done.set()
                        except BaseException as exc:
                            if startup_error is None or (isinstance(startup_error, Exception)
                                                         and not isinstance(exc, Exception)):
                                if startup_error is not None:
                                    BaseException.__setattr__(exc, "_runtime_host_diagnostic_peer", startup_error)
                                startup_error, startup_traceback = exc, exc.__traceback__
                            else:
                                BaseException.__setattr__(startup_error, "_runtime_host_diagnostic_peer", exc)
                            with self._lock:
                                self._startup_error = startup_error
                                # No coordinator start was attempted. Discard its
                                # unstarted thread object so cleanup cannot wait for
                                # a start-resolution phase that will never occur.
                                self._coordinator = None
                                self._fail_locked()
                                self._stop_event.set()
                                self._wake_event.set()
                        finally:
                            with self._lock:
                                self._startup_construction_published = True
            except BaseException as exc:
                # Reservation itself is covered: an interrupt after publishing
                # the owner but before construction starts must not strand stop.
                if (not reserved or self._startup_handoff_owner is not threading.current_thread()
                        or self._startup_construction_published):
                    raise
                startup_error, startup_traceback = exc, exc.__traceback__
                with self._lock:
                    if executor is not None:
                        self._executor = executor
                    self._startup_error = exc
                    self._coordinator = None
                    self._fail_locked()
                    self._stop_event.set()
                    self._wake_event.set()
                try:
                    self._startup_construction_done.set()
                except BaseException as notification_error:
                    if isinstance(startup_error, Exception) and not isinstance(notification_error, Exception):
                        BaseException.__setattr__(notification_error, "_runtime_host_diagnostic_peer", startup_error)
                        startup_error, startup_traceback = notification_error, notification_error.__traceback__
                    else:
                        BaseException.__setattr__(startup_error, "_runtime_host_diagnostic_peer", notification_error)
                    with self._lock:
                        self._startup_error = startup_error
                finally:
                    with self._lock:
                        self._startup_construction_published = True
            if pending_start:
                # Match the original serialized start contract: a concurrent
                # caller must not report success while the first start may fail.
                self._wait_construction(None)
                with self._lock:
                    error = self._startup_error
                    state = self._state
                if error is not None:
                    raise error.with_traceback(error.__traceback__)
                if state in {"stopping", "stopped", "failed"}:
                    raise RuntimeError(f"cannot start host in state {state}")
                self._wait_coordinator_phase("start", None)
                with self._lock:
                    error = self._coordinator_start_error
                    state = self._state
                if error is not None:
                    raise error.with_traceback(error.__traceback__)
                if state in {"stopping", "stopped", "failed"}:
                    raise RuntimeError(f"cannot start host in state {state}")
                return self
            if startup_error is None:
                # Thread.start may block before the new thread exists. Publish the
                # exact reserved coordinator under the lock, but never hold that
                # lock while starting it: a concurrent finite stop must be able to
                # fence admission and wait only until its own deadline.
                coordinator_start_attempted = True
                try:
                    self._coordinator.start()
                except BaseException as exc:
                    startup_error = exc
                    startup_traceback = exc.__traceback__
                    with self._lock:
                        self._startup_error = exc
                        self._coordinator_start_error = exc
                        self._fail_locked()
                        self._stop_event.set()
                        self._wake_event.set()
                finally:
                    # An ambiguously-started coordinator must observe the
                    # resolved start result before entering the runtime loop.
                    try:
                        self._coordinator_start_resolved.set()
                    except BaseException as exc:
                        with self._lock:
                            self._fail_locked()
                            self._stop_event.set()
                            self._wake_event.set()
                        if startup_error is not None:
                            if not isinstance(startup_error, Exception) or isinstance(exc, Exception):
                                BaseException.__setattr__(startup_error, "_runtime_host_diagnostic_peer", exc)
                            else:
                                BaseException.__setattr__(exc, "_runtime_host_diagnostic_peer", startup_error)
                                startup_error, startup_traceback = exc, exc.__traceback__
                        else:
                            startup_error, startup_traceback = exc, exc.__traceback__
                        with self._lock:
                            self._coordinator_start_error = startup_error
                            self._startup_error = startup_error
                    finally:
                        with self._lock:
                            self._coordinator_start_published = True
            if startup_error is not None:
                self._raise_startup_error(startup_error, startup_traceback, coordinator_start_attempted)
            with self._lock:
                if self._stop_event.is_set() or self._state in {"stopping", "stopped", "failed"}:
                    raise RuntimeError(f"cannot start host in state {self._state}")
            self.wake()
            return self

        except BaseException as exc:
            # Cover every boundary owned by this start caller. Before a start
            # attempt the coordinator is definitely unstarted; after one, its
            # exact identity remains reserved even if the outcome is unknown.
            with self._lock:
                recover = (reserved and self._startup_handoff_owner is threading.current_thread()
                           and not self._coordinator_start_published
                           and self._inline_cleanup_owner is None
                           and self._shutdown_owner is None
                           and self._startup_cleanup_owner_error is None)
                if recover:
                    if executor is not None:
                        self._executor = executor
                    self._startup_error = exc
                    if coordinator_start_attempted:
                        self._coordinator_start_error = exc
                    else:
                        self._coordinator = None
                    self._fail_locked()
                    self._stop_event.set()
                    self._wake_event.set()
            if not recover:
                raise
            if not self._startup_construction_published:
                try:
                    self._startup_construction_done.set()
                except BaseException as notification_error:
                    if isinstance(exc, Exception) and not isinstance(notification_error, Exception):
                        BaseException.__setattr__(notification_error, "_runtime_host_diagnostic_peer", exc)
                        exc = notification_error
                    else:
                        BaseException.__setattr__(exc, "_runtime_host_diagnostic_peer", notification_error)
                finally:
                    with self._lock:
                        self._startup_error = exc
                        self._startup_construction_published = True
            if coordinator_start_attempted:
                try:
                    self._coordinator_start_resolved.set()
                except BaseException as notification_error:
                    if isinstance(exc, Exception) and not isinstance(notification_error, Exception):
                        BaseException.__setattr__(notification_error, "_runtime_host_diagnostic_peer", exc)
                        exc = notification_error
                    else:
                        BaseException.__setattr__(exc, "_runtime_host_diagnostic_peer", notification_error)
                finally:
                    with self._lock:
                        self._startup_error = exc
                        self._coordinator_start_error = exc
                        self._coordinator_start_published = True
            self._raise_startup_error(exc, exc.__traceback__, coordinator_start_attempted)

    def ensure_worker_capacity(self, min_workers: int) -> int:
        """Raise host worker concurrency floor when mounted workloads require parallel slots."""
        target = self._positive_int(min_workers, "min_workers")
        with self._lock:
            if target > self.worker_count:
                self.worker_count = target
                if self._executor is not None:
                    self._executor._max_workers = max(self._executor._max_workers, target)
            return self.worker_count

    def wake(self, run_id: str | None = None) -> bool:
        """Wake scheduling after a durable submission or external signal."""

        del run_id  # The Kernel queue is global; scheduling is not per Run.
        self._stop_launcher._check_process()
        with self._lock:
            if self._state in {"stopped", "failed"}:
                return False
            self._wake_count += 1
            self._wake_pending = True
            self._pump_requested = True
            self._queue_likely_empty = False
            self._empty_poll_streak = 0
            self._next_worker_poll = 0.0
            self._probe_futures.clear()
            self._probe_started_at.clear()
            self._idle_prune_dirty = True
            self._last_activity_mono = time.monotonic()
            self._wake_event.set()
            return True

    def _mark_idle_prune_dirty(self) -> None:
        now = time.monotonic()
        with self._lock:
            self._idle_prune_dirty = True
            self._last_activity_mono = now

    def add_progress_hook(self, hook: Callable[[], bool]) -> None:
        if not callable(hook):
            raise TypeError("progress_hook must be callable")
        with self._lock:
            if hook not in self._progress_hooks:
                self._progress_hooks.append(hook)

    def remove_progress_hook(self, hook: Callable[[], bool]) -> None:
        with self._lock:
            while hook in self._progress_hooks:
                self._progress_hooks.remove(hook)

    def add_before_runtime_close(self, hook: Callable[..., Any]) -> None:
        if not callable(hook):
            raise TypeError("before_runtime_close hook must be callable")
        with self._lock:
            if hook not in self._before_runtime_close_hooks:
                self._before_runtime_close_hooks.append(hook)

    def remove_before_runtime_close(self, hook: Callable[..., Any]) -> None:
        with self._lock:
            while hook in self._before_runtime_close_hooks:
                self._before_runtime_close_hooks.remove(hook)

    def health(self) -> RuntimeHostHealth:
        self._stop_launcher._check_process()
        with self._lock:
            coordinator_alive = bool(
                self._coordinator is not None and self._coordinator.is_alive()
            )
            return RuntimeHostHealth(
                state=self._state,
                coordinator_alive=coordinator_alive,
                worker_count=self.worker_count,
                active_workers=len(self._futures),
                completed_workers=self._completed_workers,
                wake_count=self._wake_count,
                last_pump_at=self._last_pump_at,
                last_sweep_at=self._last_sweep_at,
                error_count=self._error_count,
                retry_count=self._retry_count,
                last_error=self._last_error,
                recent_errors=tuple(self._recent_errors),
            )

    def _wait_construction(self, deadline: float | None) -> bool:
        while True:
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                if self._startup_construction_published:
                    return True
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return False
            delay = .01 if remaining is None else min(.01, remaining)
            if self._startup_construction_done.is_set():
                time.sleep(delay)
            else:
                self._startup_construction_done.wait(delay)

    def _wait_coordinator_phase(self, phase: str, deadline: float | None) -> bool:
        event = self._coordinator_start_resolved if phase == "start" else self._coordinator_entered
        field = "_coordinator_start_published" if phase == "start" else "_coordinator_entry_published"
        while True:
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                if getattr(self, field):
                    return True
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return False
            delay = .01 if remaining is None else min(.01, remaining)
            if event.is_set():
                time.sleep(delay)
            else:
                event.wait(delay)

    def join(self, timeout: float | None = None) -> bool:
        self._stop_launcher._check_process()
        if timeout is not None and (
            type(timeout) not in {int, float} or timeout < 0
        ):
            raise ValueError("timeout must be a non-negative number or None")
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._lock:
            constructing = (self._startup_handoff_owner is not None and
                            not self._startup_construction_published)
            construction_owner = self._startup_handoff_owner
        if constructing:
            if construction_owner is threading.current_thread():
                return False
            if not self._wait_construction(deadline):
                return False
        with self._lock:
            coordinator = self._coordinator or self._shutdown_owner
            inline_owner = self._inline_cleanup_owner
            startup_error = self._shutdown_error
            selection_pending = (coordinator is None and inline_owner is None
                                 and self._startup_handoff_owner is not None)
            startup_handoff_owner = self._startup_handoff_owner
            owner_construction_error = self._startup_cleanup_owner_error
        if coordinator is None and inline_owner is None and owner_construction_error is not None:
            return False
        if selection_pending:
            if startup_handoff_owner is threading.current_thread():
                return False
            if not self._startup_cleanup_selected.wait(
                    None if deadline is None else max(0.0, deadline - time.monotonic())):
                return False
            with self._lock:
                coordinator = self._coordinator or self._shutdown_owner
                inline_owner = self._inline_cleanup_owner
                startup_error = self._shutdown_error
            if coordinator is None and inline_owner is None:
                return False
        if coordinator is None:
            if inline_owner is not None:
                if inline_owner is threading.current_thread() and not self._inline_cleanup_finished.is_set():
                    return False
                if not self._inline_cleanup_finished.wait(
                        None if deadline is None else max(0.0, deadline - time.monotonic())):
                    return False
            return self._join_runtime_close_retry(deadline)
        entered = (self._coordinator_entered if coordinator is self._coordinator
                   else self._shutdown_owner_entered)
        real_coordinator = coordinator is self._coordinator and self._startup_handoff_owner is not None
        if coordinator is self._shutdown_owner and not self._wait_shutdown_owner_start(deadline):
            return False
        if real_coordinator and not self._coordinator_start_published:
            # Entry cannot occur until start resolves. Waiting for that result
            # first also wakes this joiner if start fails without launching a
            # coordinator; in that case there may never be an entry signal.
            if self._startup_handoff_owner is threading.current_thread():
                return False
            if not self._wait_coordinator_phase("start", deadline):
                return False
        if not (self._coordinator_entry_published if real_coordinator else entered.is_set()):
            # A failed start may never enter; its exact owner remains unknown.
            if (startup_error is not None
                    or (coordinator is self._coordinator and self._coordinator_start_error is not None)
                    or (coordinator is self._shutdown_owner and self._shutdown_owner_start_error is not None)):
                return False
            if not (self._wait_coordinator_phase("entry", deadline) if real_coordinator else
                    entered.wait(None if deadline is None else max(0.0, deadline - time.monotonic()))):
                return False
        coordinator.join(None if deadline is None else max(0.0, deadline - time.monotonic()))
        return not coordinator.is_alive() and self._join_runtime_close_retry(deadline)

    def _join_runtime_close_retry(self, deadline: float | None) -> bool:
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            retry = self._runtime_close_retry
            if retry is None or retry[1][0] == "pending":
                return True
            done, token, _ = retry
            if not done.is_set() and self._stop_launcher.is_current_thread():
                return False
            if token[0] != "submitted" and not done.is_set():
                return False
        return done.wait(None if deadline is None else max(0.0, deadline - time.monotonic()))

    def _coordinator_entry(self) -> None:
        try:
            self._coordinator_entry_impl()
        except BaseException as exc:
            # Before _run's cleanup guard is entered this exact coordinator
            # still owns cleanup. Once entered, its outcome can be unknown;
            # never retry an operation that may already have taken effect.
            if self._coordinator_run_guard_entered:
                raise
            self._run(self._await_start_after_entry_failure(exc))

    def _retain_entry_failure(self, first: BaseException, other: BaseException) -> BaseException:
        if not any(error is first for error in self._coordinator_entry_failures):
            self._coordinator_entry_failures.append(first)
        if not any(error is other for error in self._coordinator_entry_failures):
            self._coordinator_entry_failures.append(other)
        if isinstance(first, Exception) and not isinstance(other, Exception):
            BaseException.__setattr__(other, "_runtime_host_diagnostic_peer", first)
            return other
        BaseException.__setattr__(first, "_runtime_host_diagnostic_peer", other)
        return first

    def _await_start_after_entry_failure(self, failure: BaseException) -> BaseException:
        # The caller of Thread.start still owns publication. A failure in the
        # coordinator cannot resolve that handoff or authorize early close.
        if not any(error is failure for error in self._coordinator_entry_failures):
            self._coordinator_entry_failures.append(failure)
        try:
            with self._lock:
                self._root_commit_fenced = True
                try:
                    self._fail_locked()
                except BaseException as exc:
                    if self._root_commit_owners:
                        self._root_failure_pending = True
                        self._state = "stopping"
                    else:
                        self._state = "failed"
                    failure = self._retain_entry_failure(failure, exc)
                self._stop_event.set()
                self._wake_event.set()
        except BaseException as exc:
            failure = self._retain_entry_failure(failure, exc)
        while True:
            try:
                with self._lock:
                    if self._coordinator_start_published:
                        return failure
                time.sleep(.01)
            except BaseException as exc:
                failure = self._retain_entry_failure(failure, exc)

    def _coordinator_entry_impl(self) -> None:
        failure = None
        try:
            self._wait_coordinator_phase("start", None)
        except BaseException as exc:
            failure = self._await_start_after_entry_failure(exc)
        try:
            self._coordinator_entered.set()
        except BaseException as exc:
            with self._lock:
                self._fail_locked()
                self._stop_event.set()
                self._wake_event.set()
            if failure is None:
                failure = exc
                self._coordinator_entry_failures.append(exc)
            else:
                failure = self._retain_entry_failure(failure, exc)
        finally:
            with self._lock:
                self._coordinator_entry_published = True
        if failure is None:
            self._run()
        else:
            self._run(failure)

    def _shutdown_owner_entry(self) -> None:
        self._shutdown_owner_entered.set()
        self._wait_shutdown_owner_start(None)
        self._shutdown_without_coordinator()

    def _wait_shutdown_owner_start(self, deadline: float | None) -> bool:
        while self._shutdown_owner_start_async and not self._shutdown_owner_start_published:
            if (self._shutdown_owner_submission_failed
                    and threading.current_thread() is not self._shutdown_owner):
                return False
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return False
            time.sleep(.01 if remaining is None else min(.01, remaining))
        return True

    def _launch_shutdown_owner(self, owner):
        resolved = False
        try:
            owner.begin()
        except BaseException as exc:
            with self._lock:
                self._shutdown_owner_start_error = exc
            resolved = True
            try:
                self._record_error('shutdown_owner_start', exc)
            except BaseException as diagnostic:
                with self._lock:
                    self._retain_shutdown_error_locked(exc)
                    self._retain_shutdown_error_locked(diagnostic)
        else:
            resolved = True
        finally:
            if resolved:
                self._shutdown_owner_start_published = True

    @property
    def stop_report(self) -> StopReport | None:
        """Return the latest shutdown snapshot, or ``None`` before shutdown."""

        self._stop_launcher._check_process()
        with self._lock:
            return self._stop_report_locked()

    def _stop_report_locked(self) -> StopReport | None:
        self._reconcile_shutdown_owner_submission_locked()
        self._reconcile_runtime_stop_submission_locked()
        started_at = self._stop_started_at
        if started_at is None:
            return None
        now = time.monotonic()
        phases = tuple(
            self._phase_snapshot_locked(name, values, now)
            for name, values in self._stop_phases.items()
        )
        coordinator_alive = bool(
            self._coordinator is not None and self._coordinator.is_alive()
        )
        shutdown_alive = bool(self._shutdown_owner is not None and self._shutdown_owner.is_alive())
        finished_at = self._stop_finished_at
        progress_times = [value for value in (self._last_pump_at, self._last_sweep_at)
                          if value is not None]
        progress_times.extend(phase.finished_at for phase in phases
                              if phase.status == "completed" and phase.finished_at is not None)
        obligations = (InProcessRuntime._stop_obligations_snapshot(self.runtime)
                       if type(self.runtime) is InProcessRuntime else {})
        return StopReport(
            scope="runtime_host",
            status=self._stop_status,
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=max(
                0.0, (finished_at if finished_at is not None else now) - started_at
            ),
            timeout_seconds=self._stop_timeout,
            phases=phases,
            unfinished_phases=tuple(
                phase.name
                for phase in phases
                if phase.status not in {"completed", "skipped"}
            ),
            active_worker_count=len(self._futures),
            notification_thread_alive=None,
            pending_delivery_count=None,
            pending_delivery_persisted=None,
            can_continue_waiting=((self._runtime_close_pending is not None
                                   and self._shutdown_error is None) or coordinator_alive or
                                  (shutdown_alive and
                                   (self._shutdown_owner_start_error is None or
                                    self._shutdown_owner_entered.is_set())) or
                                  (self._coordinator is not None and
                                   not self._coordinator_entry_published and
                                   not self._coordinator_start_published) or
                                  (self._inline_cleanup_owner is not None and
                                   not self._inline_cleanup_finished.is_set()) or
                                  (self._startup_handoff_owner is not None and self._coordinator is None
                                   and not self._startup_cleanup_selected.is_set())),
            errors=tuple(self._recent_errors),
            last_progress_at=max(progress_times, default=None),
            **obligations,
        )

    @staticmethod
    def _phase_snapshot_locked(
        name: str, values: dict[str, Any], now: float
    ) -> StopPhase:
        started_at = values["started_at"]
        finished_at = values["finished_at"]
        elapsed = None
        if started_at is not None:
            elapsed = max(
                0.0, (finished_at if finished_at is not None else now) - started_at
            )
        return StopPhase(
            name=name,
            status=values["status"],
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=elapsed,
            error_type=values["error_type"],
            error_message=values["error_message"],
        )

    @contextmanager
    def _state_lock_until(self, deadline: float | None):
        already_owned = self._lock._is_owned()
        try:
            if not already_owned:
                if deadline is None:
                    self._lock.acquire()
                else:
                    while not self._lock.acquire(timeout=min(threading.TIMEOUT_MAX,
                            max(0.0, deadline - time.monotonic()))):
                        if time.monotonic() >= deadline:
                            yield False
                            return
            yield True
        finally:
            if not already_owned and self._lock._is_owned():
                self._lock.release()

    def _begin_stop(self, timeout: float | None, *, deadline: float | None = None) -> bool:
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            first_stop = self._stop_started_at is None
            if first_stop:
                self._stop_started_at = time.monotonic()
            if self._stop_status in {"completed", "failed"}:
                return True
            # The coordinator also enters this method from ``finally``.  Do
            # not let that unbounded internal cleanup erase the caller's
            # finite deadline from the report.
            if first_stop or timeout is not None:
                self._stop_timeout = timeout
            self._stop_status = "in_progress"
            self._stop_finished_at = None
            return True

    def _start_stop_phase(self, name: str) -> None:
        with self._lock:
            values = self._stop_phases[name]
            if values["status"] == "not_started":
                values["status"] = "in_progress"
                values["started_at"] = time.monotonic()

    def _finish_stop_phase(
        self, name: str, *, error: BaseException | None = None, skipped: bool = False
    ) -> None:
        with self._lock:
            values = self._stop_phases[name]
            now = time.monotonic()
            if values["started_at"] is None and not skipped:
                values["started_at"] = now
            values["finished_at"] = now
            if error is not None:
                values["status"] = "failed"
                values["error_type"] = type(error).__name__
            else:
                values["status"] = "skipped" if skipped else "completed"
                values["error_type"] = values["error_message"] = None
        if error is not None:
            try:
                message = str(error)
            except BaseException as diagnostic:
                _raise_diagnostic_failure(error, diagnostic)
            with self._lock:
                values["error_message"] = message

    def _finish_stop(self, status: str, *, deadline: float | None = None) -> bool:
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            if self._stop_status == "failed" and status != "failed":
                return True
            if status == "timed_out" and self._stop_status in {"completed", "failed"}:
                return True
            self._stop_status = status
            self._stop_finished_at = (
                time.monotonic() if status in {"completed", "failed"} else None
            )
            retire = status == "completed" and self._runtime_close_completed
        if retire:
            if deadline is None:
                self._stop_launcher.retire()
            elif not self._stop_launcher.retire_until(deadline):
                return False
        return True

    def _reconcile_shutdown_owner_submission_locked(self):
        token = self._shutdown_owner_submission
        if token is not None and isinstance(token[0], tuple):
            error = token[0][1]
            self._shutdown_owner_start_error = error
            self._shutdown_owner_submission_failed = True
            self._retain_shutdown_error_locked(error)
            token[0] = "failed"

    def _submit_reserved_owner(self, token, function, owner, deadline, *, wait_claim=True,
                               published=None):
        # A unique claim identifies the only caller allowed to publish its
        # outcome. Even an interruption immediately after claiming leaves
        # either a retryable pre-admission result or an exact failure.
        claim = object()
        try:
            while True:
                with self._state_lock_until(deadline) as acquired:
                    if not acquired:
                        return False
                    state = token[0]
                    if state == "pending":
                        token[0] = claim
                        break
                    if isinstance(state, tuple) or state in ("submitted", "failed"):
                        return True
                    if not wait_claim:
                        return True
                if deadline is not None and time.monotonic() >= deadline:
                    return False
                time.sleep(.001 if deadline is None else min(.001, max(0, deadline - time.monotonic())))
            if deadline is None:
                self._stop_launcher.submit(function, owner)
                submitted = True
            else:
                submitted = self._stop_launcher.submit_until(function, owner, deadline)
            token[0] = "submitted" if submitted else "pending"
            if submitted and published is not None:
                published.set()
            return submitted
        except BaseException as exc:
            if token[0] is claim:
                token[0] = ("failed", exc)
            if published is not None and (
                    isinstance(token[0], tuple) or token[0] in ("submitted", "failed")):
                published.set()
            raise

    def stop(self, timeout: float | None = None) -> bool:
        """Stop scheduling, drain workers, and close the supplied runtime."""

        self._stop_launcher.mark_active()
        if timeout is not None and (
            type(timeout) not in {int, float} or timeout < 0 or not float(timeout) < float("inf")
        ):
            raise ValueError("timeout must be a finite non-negative number or None")
        stop_called_at = time.monotonic()
        deadline = None if timeout is None else stop_called_at + timeout
        self._stop_deadline = deadline
        if not self._begin_stop(None if timeout is None else float(timeout), deadline=deadline):
            return False
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            self._reconcile_runtime_close_submission_locked()
            retry_close = self._runtime_close_pending is not None and self._shutdown_error is None
        if retry_close:
            return self._resume_runtime_close(deadline)
        while True:
            already_stopped = False
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                self._root_commit_fenced = True
                self._root_commit_condition.notify_all()
                constructing = (self._startup_handoff_owner is not None and
                                not self._startup_construction_published)
                construction_owner = self._startup_handoff_owner
                if self._state == "new":
                    self._state = "stopping"
                    coordinator = None
                elif (self._state == "stopped" and self._shutdown_owner is None
                      and self._inline_cleanup_owner is None):
                    already_stopped = True
                    coordinator = None
                elif self._state == "failed" and self._coordinator is None:
                    coordinator = None
                else:
                    if self._state not in {"failed", "stopped"}:
                        self._state = "stopping"
                    coordinator = self._coordinator
                self._stop_event.set()
                self._wake_event.set()
            if already_stopped:
                return self._finish_stop("completed", deadline=deadline)
            if not constructing:
                break
            if construction_owner is threading.current_thread():
                self._finish_stop("timed_out", deadline=deadline)
                return False
            if not self._wait_construction(deadline):
                self._finish_stop("timed_out", deadline=deadline)
                return False

        if coordinator is None:
            owner_start_error: BaseException | None = None
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                self._reconcile_shutdown_owner_submission_locked()
                inline_owner = self._inline_cleanup_owner
                if self._shutdown_owner is None and self._startup_cleanup_owner_error is not None:
                    error = self._startup_cleanup_owner_error
                    self._finish_stop("failed", deadline=deadline)
                    if isinstance(error, Exception):
                        raise RuntimeError("RuntimeHost cleanup owner start failed") from error
                    raise error
                if self._shutdown_owner is None and inline_owner is None:
                    try:
                        new_owner = self._stop_launcher.owner(0,
                            self._shutdown_owner_entry, 'runtime-host-shutdown')
                        self._shutdown_owner = new_owner
                        self._shutdown_owner_submission = ["pending"]
                        self._startup_cleanup_selected.set()
                        self._shutdown_owner_start_async = True
                    except BaseException as exc:
                        self._shutdown_owner_start_error = exc
                        self._shutdown_owner_submission_failed = True
                        self._retain_shutdown_error_locked(exc)
                        if self._shutdown_owner_submission is not None:
                            self._shutdown_owner_submission[0] = "failed"
                        if self._shutdown_owner is None:
                            self._startup_cleanup_owner_error = exc
                        owner_start_error = exc
                        try:
                            self._startup_cleanup_selected.set()
                        except BaseException as notification_error:
                            self._retain_shutdown_error_locked(notification_error)
                            if (not isinstance(notification_error, Exception)
                                    and isinstance(exc, Exception)):
                                owner_start_error = notification_error
                owner = self._shutdown_owner
                token = self._shutdown_owner_submission
            if owner_start_error is None and token is not None:
                try:
                    if not self._submit_reserved_owner(token,
                            lambda: self._launch_shutdown_owner(owner), owner, deadline):
                        self._finish_stop("timed_out", deadline=deadline)
                        return False
                except BaseException as exc:
                    state = token[0]
                    if not (isinstance(state, tuple) and state[1] is exc):
                        raise
                    self._shutdown_owner_start_error = exc
                    self._shutdown_owner_submission_failed = True
                    with self._state_lock_until(deadline) as acquired:
                        if acquired:
                            self._reconcile_shutdown_owner_submission_locked()
                            self._retain_shutdown_error_locked(exc)
                    owner_start_error = exc
            if owner_start_error is not None:
                if deadline is None:
                    self._stop_launcher.retire()
                else:
                    self._stop_launcher.retire_until(deadline)
            if inline_owner is not None:
                if inline_owner is threading.current_thread() and not self._inline_cleanup_finished.is_set():
                    self._finish_stop("timed_out", deadline=deadline)
                    return False
                try:
                    finished = self._inline_cleanup_finished.wait(
                        None if deadline is None else max(0.0, deadline - time.monotonic()))
                except BaseException as exc:
                    self._record_error("inline_cleanup_wait", exc, deadline=deadline)
                    self._finish_stop("timed_out", deadline=deadline)
                    raise
                if not finished:
                    self._finish_stop("timed_out", deadline=deadline)
                    return False
                return self._observed_stop(deadline, "inline shutdown ownership")
            if owner_start_error is not None:
                self._record_error("shutdown_owner_start", owner_start_error, deadline=deadline)
            if owner_start_error is not None and owner is None:
                self._finish_stop("failed", deadline=deadline)
                raise owner_start_error
            if owner_start_error is not None and not isinstance(owner_start_error, Exception):
                # Do not mask an interrupt with a wait for an owner whose
                # start result is ambiguous. A later stop can still join
                # this exact owner if it did launch.
                self._finish_stop("timed_out", deadline=deadline)
                raise owner_start_error
            if not self._wait_shutdown_owner_start(deadline):
                self._finish_stop('timed_out', deadline=deadline)
                return False
            if not self._shutdown_owner_entered.is_set():
                if self._shutdown_owner_start_error is not None:
                    # A failed start may never enter. Retain this exact owner;
                    # a later stop can observe it if it did actually launch.
                    self._finish_stop("timed_out", deadline=deadline)
                    return False
                try:
                    entered = self._shutdown_owner_entered.wait(
                        None if deadline is None else max(0.0, deadline - time.monotonic()))
                except BaseException as exc:
                    self._record_error("shutdown_owner_wait", exc, deadline=deadline)
                    self._finish_stop("timed_out", deadline=deadline)
                    raise
                if not entered:
                    self._finish_stop("timed_out", deadline=deadline)
                    return False
            try:
                owner.join(None if deadline is None else max(0.0, deadline - time.monotonic()))
            except BaseException as exc:
                self._record_error("shutdown_owner_join", exc, deadline=deadline)
                self._finish_stop("timed_out", deadline=deadline)
                raise
            if owner.is_alive():
                self._finish_stop("timed_out", deadline=deadline)
                return False
            return self._observed_stop(deadline, "shutdown ownership")

        real_coordinator = self._startup_handoff_owner is not None
        if real_coordinator and not self._coordinator_start_published:
            if self._startup_handoff_owner is threading.current_thread():
                self._finish_stop("timed_out", deadline=deadline)
                return False
            try:
                resolved = self._wait_coordinator_phase("start", deadline)
            except BaseException as exc:
                self._record_error("coordinator_start_wait", exc, deadline=deadline)
                self._finish_stop("timed_out", deadline=deadline)
                raise
            if not resolved:
                self._finish_stop("timed_out", deadline=deadline)
                return False
        if not (self._coordinator_entry_published if real_coordinator
                else self._coordinator_entered.is_set()):
            if self._coordinator_start_error is not None:
                self._finish_stop("timed_out", deadline=deadline)
                return False
            try:
                entered = (self._wait_coordinator_phase("entry", deadline) if real_coordinator else
                           self._coordinator_entered.wait(
                               None if deadline is None else max(0.0, deadline - time.monotonic())))
            except BaseException as exc:
                self._record_error("coordinator_wait", exc, deadline=deadline)
                self._finish_stop("timed_out", deadline=deadline)
                raise
            if not entered:
                self._finish_stop("timed_out", deadline=deadline)
                return False
        def join_coordinator(wait_seconds: float | None) -> None:
            try:
                coordinator.join(wait_seconds)
            except BaseException as exc:
                self._record_error("coordinator_join", exc, deadline=deadline)
                self._finish_stop("timed_out", deadline=deadline)
                raise

        if timeout is None:
            join_coordinator(None)
        else:
            graceful_deadline = stop_called_at + min(0.25, timeout / 2.0)
            join_coordinator(max(0.0, graceful_deadline - time.monotonic()))
            if coordinator.is_alive():
                # Revoke active handler authority without closing the Kernel.
                # The coordinator remains the sole owner of final Bridge
                # flushing and runtime.close, so callers can safely preserve
                # the Orchestrator store when the bounded join returns false.
                try:
                    if not self._request_runtime_stop_once(wait=False, deadline=deadline):
                        return False
                except BaseException:
                    self._finish_stop("failed", deadline=deadline)
                    raise
                join_coordinator(max(0.0, deadline - time.monotonic()))
        if coordinator.is_alive():
            self._finish_stop("timed_out", deadline=deadline)
            return False
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            stop_owner_failed = self._runtime_stop_owner_failed
            diagnostic_error = (self._coordinator_first_interrupt
                                if self._coordinator_first_interrupt is not None
                                else self._coordinator_diagnostic_error)
        if diagnostic_error is not None and not isinstance(diagnostic_error, Exception):
            # The stop outcome reflects the diagnostic failure; the runtime
            # close phase independently retains its actual completion status.
            self._finish_stop("failed", deadline=deadline)
            raise diagnostic_error
        if stop_owner_failed:
            try:
                if not self._raise_shutdown_error(deadline=deadline):
                    return False
            except BaseException:
                self._finish_stop("failed", deadline=deadline)
                raise
        return self._observed_stop(deadline, "coordinator cleanup")

    def _observed_stop(self, deadline: float | None, boundary: str) -> bool:
        try:
            with self._state_lock_until(deadline) as acquired:
                if not acquired or not self._raise_shutdown_error(
                        deadline=deadline, coordinator_interrupt=self._coordinator is not None):
                    return False
                pending = self._runtime_close_pending is not None
                completed = self._runtime_close_completed
        except BaseException:
            self._finish_stop("failed", deadline=deadline)
            raise
        if pending:
            self._finish_stop("timed_out", deadline=deadline)
            return False
        if not completed:
            self._finish_stop("failed", deadline=deadline)
            raise RuntimeError(f"RuntimeHost {boundary} is unconfirmed")
        return self._finish_stop("completed", deadline=deadline)

    def _resume_runtime_close(self, deadline: float | None) -> bool:
        if self._stop_launcher.is_current_thread():
            return False
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            self._reconcile_runtime_close_submission_locked()
            if self._runtime_close_pending is None or self._shutdown_error is not None:
                attempt = None
            else:
                attempt = self._runtime_close_retry
                if attempt is None or attempt[0].is_set():
                    attempt = self._runtime_close_retry = (
                        threading.Event(), ["pending"], threading.Event())
        if attempt is None:
            return self._observed_stop(deadline, "runtime cleanup")
        done, token, published = attempt

        def finish_retry():
            try:
                # The queue handoff can fail after admitting this callback.
                # Begin Runtime cleanup only after admission is confirmed.
                published.wait()
                with self._shutdown_lock:
                    with self._lock:
                        self._reconcile_runtime_close_submission_locked()
                        retry = self._shutdown_error is None
                        retry_deadline = self._stop_deadline
                    if retry:
                        if self._run_before_runtime_close_hooks(retry_deadline):
                            self._close_runtime()
                self._publish_shutdown_outcome()
            except BaseException as exc:
                with self._lock:
                    self._retain_shutdown_error_locked(exc)
                    self._fail_locked()
                self._finish_stop("failed")
            finally:
                done.set()

        try:
            submitted = self._submit_reserved_owner(
                token, finish_retry, None, deadline, published=published)
        except BaseException:
            failed = False
            with self._state_lock_until(deadline) as acquired:
                if acquired:
                    self._reconcile_runtime_close_submission_locked()
                    failed = self._shutdown_error is not None
            self._finish_stop("failed" if failed else "timed_out", deadline=deadline)
            raise
        if not submitted:
            self._finish_stop("timed_out", deadline=deadline)
            return False
        # Before-admission failure has no callback to wake waiters itself.
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            self._reconcile_runtime_close_submission_locked()
        if not done.wait(None if deadline is None else max(0, deadline - time.monotonic())):
            self._finish_stop("timed_out", deadline=deadline)
            return False
        return self._observed_stop(deadline, "runtime cleanup")

    def _reconcile_runtime_close_submission_locked(self) -> None:
        attempt = self._runtime_close_retry
        if attempt is not None and isinstance(attempt[1][0], tuple):
            token = attempt[1]
            self._retain_shutdown_error_locked(token[0][1])
            self._fail_locked()
            token[0] = "failed"
            attempt[0].set()

    def _shutdown_without_coordinator(self) -> None:
        """Retain one cleanup owner when the host never started."""
        self._finish_stop_phase("worker_drain", skipped=True)
        try:
            self._shutdown_resources()
        except BaseException as exc:
            with self._lock:
                self._retain_shutdown_error_locked(exc)
                self._fail_locked()
            self._record_error("shutdown", exc)
        self._publish_shutdown_outcome()

    def _publish_shutdown_outcome(self) -> None:
        with self._lock:
            failed = self._shutdown_error is not None or (
                self._state == "failed"
                and self._coordinator_start_error is None
                and self._startup_error is None
            )
            pending = self._runtime_close_pending is not None
        self._finish_stop("failed" if failed else "timed_out" if pending else "completed")

    def _raise_shutdown_error(self, *, deadline: float | None = None,
                              coordinator_interrupt: bool = False) -> bool:
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            self._reconcile_runtime_stop_submission_locked()
            self._reconcile_runtime_close_submission_locked()
            if coordinator_interrupt and self._coordinator_first_interrupt is not None:
                raise self._coordinator_first_interrupt
            error = self._shutdown_error
        if error is not None:
            # Read the built-in exception storage directly, avoiding both a
            # custom formatter and an overridden attribute accessor.
            message = "RuntimeHost cleanup failed"
            args = BaseException.args.__get__(error)
            if type(args) is tuple and len(args) == 1 and type(args[0]) is str:
                message += ": " + args[0]
            raise RuntimeError(message) from error
        return True

    def _retain_shutdown_error_locked(self, error: BaseException) -> None:
        """Keep exact failures in order; the first interrupt has priority."""
        if not any(existing is error for existing in self._shutdown_errors):
            self._shutdown_errors.append(error)
        current = self._shutdown_error
        if current is None or (isinstance(current, Exception) and not isinstance(error, Exception)):
            self._shutdown_error = error
        if not isinstance(error, Exception) and self._coordinator_first_interrupt is None:
            self._coordinator_first_interrupt = error

    def _shutdown_resources(self, *, flush: bool = False) -> None:
        # Wait without the host lock: an exact commit owner may need it to
        # report completion. Bounded stop callers only join this owner up to
        # their own deadline. Keep strict blocking during active runs, yielding
        # only at interpreter shutdown when an unconfirmed root commit remains.
        while True:
            with self._lock:
                if self._root_commit_handoff is not None:
                    self._root_commits_settled.clear()
                if self._root_commits_settled.is_set():
                    break
                if (_INTERPRETER_EXITING or sys.is_finalizing()) and self._root_commit_unknown:
                    break
            if self._root_commits_settled.wait(0.05):
                break
        with self._shutdown_lock:
            try:
                self._shutdown_resources_impl(flush=flush)
            except BaseException as exc:
                # No second owner may retry an operation whose outcome is
                # unknown, even when diagnostic formatting itself failed.
                self._shutdown_attempted = True
                with self._lock:
                    self._retain_shutdown_error_locked(exc)
                    self._fail_locked()
                raise

    def _shutdown_resources_impl(self, *, flush: bool = False) -> None:
        # One owner closes each resource. A failed close is not a successful
        # stop, and calling stop again cannot erase that failure.
        with self._shutdown_lock:
            if self._shutdown_attempted:
                return
            executor = self._executor
            if executor is not None:
                with self._lock:
                    drain_complete = self._stop_phases["worker_drain"]["status"] == "completed"
                if not drain_complete:
                    self._start_stop_phase("worker_drain")
                self._start_stop_phase("executor_shutdown")
                try:
                    executor.shutdown(wait=True, cancel_futures=True)
                except BaseException as exc:
                    with self._lock:
                        self._retain_shutdown_error_locked(exc)
                        self._fail_locked()
                    # Shutdown may have partly cancelled work or invoked
                    # callbacks. Retain the runtime and never repeat an
                    # unconfirmed executor shutdown.
                    self._shutdown_attempted = True
                    self._finish_stop_phase("executor_shutdown", error=exc)
                    self._record_error("executor_shutdown", exc)
                    return
                else:
                    self._collect_workers()
                    if not drain_complete:
                        self._finish_stop_phase("worker_drain")
                    self._finish_stop_phase("executor_shutdown")
            else:
                with self._lock:
                    drain_status = self._stop_phases["worker_drain"]["status"]
                if drain_status == "not_started":
                    self._finish_stop_phase("worker_drain", skipped=True)
                self._finish_stop_phase("executor_shutdown", skipped=True)
            self._shutdown_attempted = True
            if flush:
                self._start_stop_phase("final_pump")
                with self._lock:
                    self._final_flush_owner = threading.current_thread()
                try:
                    try:
                        self._pump()
                        self._run_progress_hook()
                    except BaseException as exc:
                        self._record_error("final_pump", exc)
                finally:
                    with self._lock:
                        self._final_flush_owner = None
                        flush_failed = self._final_flush_failed
                        flush_error = self._final_flush_error
                if flush_failed:
                    error = RuntimeError("final Bridge flush failed")
                    # Preserve the operation that actually failed in the
                    # exception chain exposed by stop(), not just the generic
                    # shutdown summary.  The exact failure is also retained
                    # separately, including interrupt-priority handling.
                    if flush_error is not None:
                        error.__cause__ = flush_error
                    with self._lock:
                        self._retain_shutdown_error_locked(error)
                        self._fail_locked()
                    self._finish_stop_phase("final_pump", error=error)
                else:
                    self._finish_stop_phase("final_pump")
            else:
                self._finish_stop_phase("final_pump", skipped=True)
            with self._lock:
                close_deadline = self._stop_deadline
            if not self._run_before_runtime_close_hooks(close_deadline):
                return
            self._close_runtime()

    def _is_before_runtime_close_hook_completed(self, hook: Callable[..., Any]) -> bool:
        with self._lock:
            for done in self._completed_before_runtime_close_hooks:
                if done is hook:
                    return True
                try:
                    if done == hook:
                        return True
                except BaseException:
                    pass
        return False

    def _run_before_runtime_close_hooks(self, deadline: float | None) -> bool:
        close_hooks = self._effective_before_runtime_close_hooks()
        if not close_hooks:
            return True
        pending_hooks = [
            hook for hook in close_hooks
            if not self._is_before_runtime_close_hook_completed(hook)
        ]
        if not pending_hooks:
            return True
        try:
            for close_hook in pending_hooks:
                accepts_deadline = False
                try:
                    sig = inspect.signature(close_hook)
                    deadline_param = sig.parameters.get("deadline")
                    accepts_deadline = (
                        deadline_param is not None
                        and deadline_param.kind
                        in (
                            inspect.Parameter.POSITIONAL_OR_KEYWORD,
                            inspect.Parameter.KEYWORD_ONLY,
                        )
                    )
                except (ValueError, TypeError):
                    accepts_deadline = False
                if accepts_deadline:
                    close_hook(deadline=deadline)
                else:
                    close_hook()
                with self._lock:
                    self._completed_before_runtime_close_hooks.append(close_hook)
        except _ObservationCleanupPendingError as exc:
            with self._lock:
                self._runtime_close_pending = exc
                phase = self._stop_phases["runtime_close"]
                if phase["started_at"] is None:
                    phase["started_at"] = time.monotonic()
                if phase["status"] == "not_started":
                    phase["status"] = "in_progress"
                phase["error_type"] = type(exc).__name__
                phase["error_message"] = str(exc)
            return False
        except BaseException as exc:
            with self._lock:
                self._runtime_close_pending = None
                self._before_runtime_close_error = exc
                self._retain_shutdown_error_locked(exc)
                self._fail_locked()
            self._finish_stop_phase("runtime_close", error=exc)
            return False
        return True

    def _effective_before_runtime_close_hooks(self) -> tuple[Callable[..., Any], ...]:
        with self._lock:
            hooks = list(self._before_runtime_close_hooks)
        direct = getattr(self, "before_runtime_close", None)
        if callable(direct) and direct not in hooks:
            hooks.append(direct)
        return tuple(hooks)

    def _close_runtime(self) -> None:
        self._start_stop_phase("runtime_close")
        try:
            diagnostic_deadline = None
            while True:
                try:
                    close_deadline = getattr(self, "_stop_deadline", None)
                    close_fn = self.runtime.close
                    accepts_deadline = False
                    if close_deadline is not None:
                        try:
                            sig = inspect.signature(close_fn)
                            accepts_deadline = "deadline" in sig.parameters
                        except (ValueError, TypeError):
                            accepts_deadline = False
                    if accepts_deadline:
                        close_fn(deadline=close_deadline)
                    else:
                        close_fn()
                    break
                except _UnpersistedDiagnosticsError:
                    # Runtime retries its retained diagnostic handoffs within
                    # this owner's existing bounded retry window.
                    if diagnostic_deadline is None:
                        diagnostic_deadline = time.monotonic() + _DIAGNOSTIC_CLOSE_RETRY_SECONDS
                    remaining = diagnostic_deadline - time.monotonic()
                    if remaining <= 0:
                        raise
                    time.sleep(min(0.05, remaining))
                    if time.monotonic() >= diagnostic_deadline:
                        raise
        except _ObservationCleanupPendingError as exc:
            # Runtime retained its original cleanup handoff. End this pass
            # so shutdown does not hold process exit open awaiting a caller.
            # The next stop resumes only Runtime.close, with its own deadline.
            with self._lock:
                self._runtime_close_pending = exc
                phase = self._stop_phases["runtime_close"]
                phase["error_type"] = type(exc).__name__
                phase["error_message"] = str(exc)
        except BaseException as exc:
            with self._lock:
                self._runtime_close_pending = None
                self._retain_shutdown_error_locked(exc)
                self._fail_locked()
            self._finish_stop_phase("runtime_close", error=exc)
            self._record_error("runtime_close", exc)
        else:
            self._finish_stop_phase("runtime_close")
            with self._lock:
                self._runtime_close_pending = None
                self._runtime_close_completed = True
                self._executor = None
                if self._state != "failed":
                    self._state = "stopped"

    def _record_error(self, source: str, error: BaseException, *,
                      deadline: float | None = None) -> bool:
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            if (self._final_flush_owner is threading.current_thread()
                    and source in {"pump", "progress_hook", "final_pump"}):
                self._final_flush_failed = True
                if self._final_flush_error is None:
                    self._final_flush_error = error
                if not any(existing is error for existing in self._shutdown_errors):
                    self._shutdown_errors.append(error)
                if not isinstance(error, Exception):
                    self._retain_shutdown_error_locked(error)
        if deadline is not None:
            # User exception hooks cannot be interrupted by our deadline.
            # Keep finite stop diagnostics structural; callers retain/rethrow
            # the original exception, and background paths keep full details.
            message = "Exception details omitted during bounded shutdown"
            context_values = {}
        else:
            try:
                context = getattr(error, "execution_context", None)
                if not isinstance(context, dict):
                    context = {}
                def context_value(key: str, expected_type: type):
                    value = context.get(key)
                    return value if type(value) is expected_type else None

                message = str(error)
                context_values = {key: context_value(key, expected_type) for key, expected_type in (
                    ("execution_id", str), ("attempt", int), ("fence", int), ("phase", str),
                    ("process_cleanup", str), ("diagnostic_saved", bool),
                    ("execution_assignment", str), ("worker_id", str),
                )}
            except BaseException as diagnostic:
                _raise_diagnostic_failure(error, diagnostic)
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                return False
            consecutive = self._consecutive_errors.get(source, 0) + 1
            record = RuntimeHostError(
                at=time.monotonic(),
                source=source,
                error_type="BaseException" if deadline is not None else type(error).__name__,
                message=message,
                consecutive=consecutive,
                **context_values,
            )
            self._consecutive_errors[source] = consecutive
            self._retry_at[source] = record.at + min(
                self.retry_max,
                self.retry_initial * (2 ** min(consecutive - 1, 10)),
            )
            self._error_count += 1
            self._retry_count += 1
            self._last_error = record
            self._recent_errors.append(record)
            del self._recent_errors[:-32]
        return True

    def _launch_runtime_stop_owner(self, owner):
        resolved = False
        try:
            owner.begin()
        except BaseException as exc:
            with self._lock:
                self._runtime_stop_owner_failed = True
                self._retain_shutdown_error_locked(exc)
            resolved = True
            self._record_error('runtime_stop_owner_start', exc)
        else:
            resolved = True
        finally:
            if resolved:
                self._runtime_stop_start_published = True
                if self._runtime_stop_owner_failed:
                    self._stop_launcher.retire()

    def _reconcile_runtime_stop_submission_locked(self) -> None:
        pending = self._runtime_stop_submission_failure
        token = self._runtime_stop_submission
        if pending is None and token is not None and isinstance(token[0], tuple):
            pending = (self._runtime_stop_owner, token[0][1])
            self._runtime_stop_submission_failure = pending
            self._runtime_stop_submission_resolved = True
        if pending is None:
            return
        owner, error = pending
        if self._runtime_stop_owner is not owner:
            raise RuntimeError('runtime stop submission owner changed')
        self._runtime_stop_owner_failed = True
        self._retain_shutdown_error_locked(error)
        self._runtime_stop_start_published = True
        if self._runtime_stop_submission_failure is pending:
            self._runtime_stop_submission_failure = None
        if token is not None and isinstance(token[0], tuple):
            token[0] = "failed"

    def _request_runtime_stop_once(self, *, wait: bool = True,
                                   deadline: float | None = None) -> bool:
        start_error = None
        token = None
        try:
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                self._reconcile_runtime_stop_submission_locked()
                if self._runtime_stop_owner is None:
                    owner = self._stop_launcher.owner(1,
                        self._runtime_stop_entry, 'runtime-host-stop-request')
                    self._runtime_stop_owner = owner
                    self._runtime_stop_requested = True
                    self._runtime_stop_submission = ["pending"]
                owner = self._runtime_stop_owner
                token = self._runtime_stop_submission
            if token is not None:
                if not self._submit_reserved_owner(token,
                        lambda: self._launch_runtime_stop_owner(owner), owner, deadline, wait_claim=not wait):
                    return False
                if token[0] == "submitted":
                    self._runtime_stop_submission_resolved = True
        except BaseException as exc:
            if token is None:
                raise
            state = token[0]
            if not (isinstance(state, tuple) and state[1] is exc):
                raise
            self._runtime_stop_submission_failure = (owner, exc)
            self._runtime_stop_submission_resolved = True
            start_error = exc
        with self._state_lock_until(deadline) as acquired:
            if not acquired:
                if start_error is not None:
                    raise start_error
                return False
            self._reconcile_runtime_stop_submission_locked()
            failed = self._runtime_stop_owner_failed
        if start_error is not None:
            try:
                self._record_error("runtime_stop_owner_start", start_error, deadline=deadline)
            except BaseException as diagnostic:
                _raise_diagnostic_failure(start_error, diagnostic)
            raise start_error
        if failed:
            if not self._raise_shutdown_error(deadline=deadline):
                return False
        if wait:
            for attempt in range(_OWNER_CONFIRMATION_ATTEMPTS):
                if (self._runtime_stop_submission_resolved and self._runtime_stop_start_published
                        and self._runtime_stop_entry_published):
                    break
                try:
                    while not (self._runtime_stop_submission_resolved and self._runtime_stop_start_published
                               and self._runtime_stop_entry_published):
                        if token is not None and token[0] == "pending":
                            if not self._submit_reserved_owner(token,
                                    lambda: self._launch_runtime_stop_owner(owner), owner,
                                    deadline, wait_claim=False):
                                return False
                            if token[0] == "submitted":
                                self._runtime_stop_submission_resolved = True
                        with self._state_lock_until(deadline) as acquired:
                            if not acquired:
                                return False
                            self._reconcile_runtime_stop_submission_locked()
                            failed = self._runtime_stop_owner_failed
                        if failed:
                            if not self._raise_shutdown_error(deadline=deadline):
                                return False
                        remaining = None if deadline is None else deadline - time.monotonic()
                        if remaining is not None and remaining <= 0:
                            return False
                        delay = .01 if remaining is None else min(.01, remaining)
                        if self._runtime_stop_owner_entered.is_set():
                            time.sleep(delay)
                        else:
                            self._runtime_stop_owner_entered.wait(delay)
                except Exception as exc:
                    if token is not None and isinstance(token[0], tuple) and token[0][1] is exc:
                        self._runtime_stop_submission_failure = (owner, exc)
                        self._runtime_stop_submission_resolved = True
                        raise
                    # Retain the one revocation owner and retry confirmation;
                    # no other owner may replace an ambiguously observed one.
                    # Cap retries so a persistent wait failure cannot strand
                    # the coordinator in an unbounded retry loop.
                    self._record_error("runtime_stop_owner_wait", exc, deadline=deadline)
                    if attempt + 1 < _OWNER_CONFIRMATION_ATTEMPTS:
                        remaining = None if deadline is None else deadline - time.monotonic()
                        if remaining is not None and remaining <= 0:
                            return False
                        time.sleep(_OWNER_CONFIRMATION_RETRY_SECONDS if remaining is None else
                                   min(_OWNER_CONFIRMATION_RETRY_SECONDS, remaining))
                    else:
                        raise
            if not self._runtime_stop_entry_published:
                raise RuntimeError("runtime stop owner entry was not confirmed")
            try:
                owner.join(None if deadline is None else max(0, deadline - time.monotonic()))
                if owner.is_alive():
                    return False
            except BaseException as exc:
                # A join exception leaves the result unknown, including when
                # the underlying operation may have completed before raising.
                # Keep this exact owner and fail closed rather than treating a
                # later retry as proof that the original cleanup was observed.
                self._record_error("runtime_stop_owner_join", exc, deadline=deadline)
                raise
            with self._state_lock_until(deadline) as acquired:
                if not acquired:
                    return False
                self._reconcile_runtime_stop_submission_locked()
                failed = self._runtime_stop_owner_failed
                completed = self._runtime_stop_completed
            if failed:
                if not self._raise_shutdown_error(deadline=deadline):
                    return False
            if not completed:
                raise RuntimeError("runtime stop owner completion is unconfirmed")
        return True

    def _runtime_stop_entry(self) -> None:
        try:
            self._runtime_stop_owner_entered.set()
        except BaseException as exc:
            with self._lock:
                self._retain_shutdown_error_locked(exc)
                current = self._coordinator_diagnostic_error
                if current is None or (isinstance(current, Exception)
                                       and not isinstance(exc, Exception)):
                    self._coordinator_diagnostic_error = exc
        finally:
            self._runtime_stop_entry_published = True
        self._request_runtime_stop()
        self._runtime_stop_completed = True

    def _request_runtime_stop(self) -> None:
        request_stop = getattr(self.runtime, "request_stop", None)
        if callable(request_stop):
            try:
                try:
                    request_stop()
                except _ThreadCompletionHandoffPendingError as pending:
                    pending.wait_for_handoff()
            except BaseException as exc:
                with self._lock:
                    self._retain_shutdown_error_locked(exc)
                try:
                    self._record_error("runtime_stop", exc)
                    pending_handoff = getattr(exc, "_pending_thread_handoff", None)
                    if pending_handoff is not None:
                        try:
                            pending_handoff.wait_for_handoff()
                        except BaseException as handoff_exc:
                            self._record_error("runtime_stop_handoff", handoff_exc)
                finally:
                    with self._lock:
                        self._runtime_stop_owner_failed = True

    def _clear_error(self, source: str) -> None:
        with self._lock:
            self._consecutive_errors[source] = 0
            self._retry_at[source] = 0.0

    def _retry_ready(self, source: str, now: float) -> bool:
        with self._lock:
            return now >= self._retry_at.get(source, 0.0)

    def _scheduled_retry_at(self, source: str, scheduled_at: float) -> float:
        with self._lock:
            return max(scheduled_at, self._retry_at.get(source, 0.0))

    def _startup(self) -> bool:
        try:
            self.runtime.reap()
            report = self.bridge.sweep(limit=self.batch_size)
        except BaseException as exc:
            self._record_error("startup", exc)
            return False
        with self._lock:
            if (self._state not in {"new", "starting"} or self._stop_started_at is not None
                    or self._stop_event.is_set()):
                return False
            self._last_sweep_at = time.monotonic()
            self._last_pump_at = self._last_sweep_at
            self._wake_pending = True
            self._queue_likely_empty = False
            self._empty_poll_streak = 0
            self._next_worker_poll = 0.0
            self._state = "running"
        self._clear_error("startup")
        self._request_workers_from_report(report)
        return True

    def _prune_kernel_transport_idle(self, *, min_age_seconds: float, batch_limit: int) -> int:
        removed, _ = self._prune_kernel_transport_idle_status(
            min_age_seconds=min_age_seconds,
            batch_limit=batch_limit,
        )
        return removed

    def _prune_kernel_transport_idle_status(
        self, *, min_age_seconds: float, batch_limit: int
    ) -> tuple[int, bool]:
        kernel = getattr(self.runtime, "kernel", None)
        if kernel is None or getattr(kernel, "_connection_closed", False):
            return 0, True
        lock = getattr(kernel, "_lock", None)
        conn = getattr(kernel, "_connection", None)
        if lock is None or conn is None or not lock.acquire(blocking=False):
            return 0, False
        removed = 0
        all_clean = True
        try:
            if getattr(kernel, "_connection_closed", False):
                return 0, True
            usable = getattr(kernel, "_assert_connection_usable", None)
            if callable(usable):
                usable()
            if conn.in_transaction:
                return 0, False
            wall_fn = getattr(kernel, "_wall_time", time.time)
            now_wall = float(wall_fn())
            cutoff = now_wall - max(0.0, float(min_age_seconds))
            age_filter = 1 if min_age_seconds > 0 else 0
            excluded_ids: set[str] = set()
            pending_mem = getattr(self.runtime, "_pending_settlements", None)
            if pending_mem is not None and hasattr(pending_mem, "unsettled_execution_ids"):
                excluded_ids.update(pending_mem.unsettled_execution_ids())
            elif pending_mem is not None and hasattr(pending_mem, "_lock") and hasattr(pending_mem, "_items"):
                with pending_mem._lock:
                    excluded_ids.update(k[0] for k in pending_mem._items)
            sj = getattr(self.runtime, "_settlement_journal", None)
            sj_path = getattr(sj, "path", None)
            if sj_path and os.path.isfile(sj_path):
                try:
                    with closing(sqlite3.connect(Path(sj_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=0.05)) as sconn:
                        sconn.execute("PRAGMA query_only=ON")
                        excluded_ids.update(
                            r[0]
                            for r in sconn.execute(
                                "SELECT DISTINCT execution_id FROM settlement_records WHERE state IN ('pending','error')"
                            ).fetchall()
                            if type(r[0]) is str
                        )
                except Exception:
                    return 0, False
            excl_clause = ""
            excl_params: tuple[object, ...] = ()
            if excluded_ids and len(excluded_ids) <= 500:
                excl_params = tuple(sorted(excluded_ids))
                excl_clause = f"AND r.execution_id NOT IN ({','.join('?' for _ in excl_params)}) "
            elif excluded_ids:
                return 0, False

            with kernel._internal_maintenance_access(conn):
                wm_row = conn.execute("SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()
                watermark = float(wm_row[0]) if wm_row is not None and wm_row[0] is not None else 0.0
                has_due_o = conn.execute(
                    "SELECT 1 FROM kernel_result_outbox WHERE state='delivered' AND (?=0 OR updated_at<=?) LIMIT 1",
                    (age_filter, cutoff),
                ).fetchone() is not None
                has_due_r = conn.execute(
                    "SELECT 1 FROM kernel_budget_sample_receipts r "
                    "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                    "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                    "AND (?=0 OR e.updated_at<=?) "
                    f"{excl_clause}"
                    "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                    "LIMIT 1",
                    (age_filter, cutoff, *excl_params),
                ).fetchone() is not None
                if not has_due_o and not has_due_r:
                    if age_filter == 1 and watermark <= now_wall:
                        if (
                            conn.execute("SELECT 1 FROM kernel_result_outbox WHERE state='delivered' LIMIT 1").fetchone() is not None
                            or conn.execute(
                                "SELECT 1 FROM kernel_budget_sample_receipts r "
                                "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                f"{excl_clause}"
                                "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                "LIMIT 1",
                                excl_params,
                            ).fetchone() is not None
                        ):
                            all_clean = False
                    return 0, all_clean
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    r1 = 0
                    if has_due_o:
                        cur1 = conn.execute(
                            "DELETE FROM kernel_result_outbox WHERE rowid IN ("
                            "SELECT rowid FROM kernel_result_outbox WHERE state='delivered' "
                            "AND (?=0 OR updated_at<=?) LIMIT ?)",
                            (age_filter, cutoff, batch_limit),
                        )
                        r1 = max(0, cur1.rowcount)
                    r2 = 0
                    if has_due_r:
                        cur2 = conn.execute(
                            "DELETE FROM kernel_budget_sample_receipts WHERE rowid IN ("
                            "SELECT r.rowid FROM kernel_budget_sample_receipts r "
                            "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                            "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                            "AND (?=0 OR e.updated_at<=?) "
                            f"{excl_clause}"
                            "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                            "LIMIT ?)",
                            (age_filter, cutoff, *excl_params, batch_limit),
                        )
                        r2 = max(0, cur2.rowcount)
                    removed = r1 + r2
                    if (
                        r1 >= batch_limit
                        or r2 >= batch_limit
                        or (
                            age_filter == 1
                            and watermark <= now_wall
                            and (
                                conn.execute(
                                    "SELECT 1 FROM kernel_result_outbox WHERE state='delivered' LIMIT 1"
                                ).fetchone()
                                is not None
                                or conn.execute(
                                    "SELECT 1 FROM kernel_budget_sample_receipts r "
                                    "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                    "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                    f"{excl_clause}"
                                    "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                    "LIMIT 1",
                                    excl_params,
                                ).fetchone()
                                is not None
                            )
                        )
                    ):
                        all_clean = False
                    conn.commit()
                except BaseException as exc:
                    all_clean = False
                    if conn.in_transaction:
                        try:
                            conn.rollback()
                        except BaseException as rb_exc:
                            kernel._transaction_cleanup_unknown = rb_exc
                            raise
                    if not isinstance(exc, Exception):
                        raise
        finally:
            lock.release()
        return removed, all_clean

    def _maybe_idle_prune(self) -> None:
        min_age = self.idle_prune_min_age_seconds
        if min_age is None:
            return
        prune_lock = getattr(self, "_idle_prune_lock", None)
        with (prune_lock if prune_lock is not None else nullcontext()):
            with self._lock:
                if not self._idle_prune_dirty:
                    return
                has_active = bool(self._futures)
                last_activity = self._last_activity_mono
            if min_age > 0 and (has_active or (time.monotonic() - last_activity) < min_age):
                return
            bridge_prune_status = getattr(self.bridge, "_idle_prune_status", None)
            bridge_prune = getattr(self.bridge, "idle_prune", None)
            try:
                if callable(bridge_prune_status):
                    removed, all_clean = bridge_prune_status(
                        min_age_seconds=min_age, batch_limit=self.idle_prune_batch_limit
                    )
                    removed = int(removed)
                    all_clean = bool(all_clean)
                elif callable(bridge_prune):
                    removed = int(bridge_prune(
                        min_age_seconds=min_age, batch_limit=self.idle_prune_batch_limit
                    ))
                    all_clean = (removed == 0 and (time.monotonic() - last_activity) >= min_age)
                else:
                    removed, all_clean = self._prune_kernel_transport_idle_status(
                        min_age_seconds=min_age, batch_limit=self.idle_prune_batch_limit
                    )
            except Exception:
                return
            if all_clean and removed == 0 and not has_active and (time.monotonic() - last_activity) >= min_age:
                with self._lock:
                    if self._last_activity_mono == last_activity and not self._futures:
                        self._idle_prune_dirty = False

    def _sweep(self) -> object | None:
        try:
            self.runtime.reap()
            report = self.bridge.sweep(limit=self.batch_size)
        except BaseException as exc:
            self._record_error("sweep", exc)
            return None
        now = time.monotonic()
        with self._lock:
            self._last_sweep_at = now
            self._last_pump_at = now
        self._clear_error("sweep")
        self._request_workers_from_report(report)
        self._maybe_idle_prune()
        return report

    def _pump(self) -> object | None:
        try:
            report = self.bridge.pump(limit=self.batch_size)
        except BaseException as exc:
            self._record_error("pump", exc)
            return None
        with self._lock:
            self._last_pump_at = time.monotonic()
            if getattr(report, "dispatch_deliveries", 0) > 0 or getattr(report, "synchronized", ()):
                self._idle_prune_dirty = True
                self._last_activity_mono = self._last_pump_at
        self._clear_error("pump")
        self._request_workers_from_report(report)
        return report

    def _run_progress_hook(self, *, _pump_report=None) -> bool:
        with self._lock:
            hooks = tuple(self._progress_hooks)
        if not hooks:
            return False
        progressed = False
        try:
            invoke = getattr(self.bridge, '_invoke_progress_hook_after_pump', None)
            for hook in hooks:
                res = invoke(hook, _pump_report) if callable(invoke) else hook()
                if type(res) is not bool:
                    raise TypeError("progress_hook must return a boolean")
                if res:
                    progressed = True
        except BaseException as exc:
            self._record_error("progress_hook", exc)
            return False
        self._clear_error("progress_hook")
        if progressed:
            now = time.monotonic()
            with self._lock:
                self._wake_pending = True
                self._queue_likely_empty = False
                self._empty_poll_streak = 0
                self._next_worker_poll = 0.0
                self._probe_futures.clear()
                self._probe_started_at.clear()
                self._idle_prune_dirty = True
                self._last_activity_mono = now
                self._wake_event.set()
        return progressed

    def _request_workers_from_report(self, report: object) -> None:
        if any(
            getattr(report, name, 0) > 0
            for name in ("dispatch_deliveries",)
        ):
            now = time.monotonic()
            with self._lock:
                self._wake_pending = True
                self._queue_likely_empty = False
                self._empty_poll_streak = 0
                self._next_worker_poll = 0.0
                self._probe_futures.clear()
                self._probe_started_at.clear()
                self._idle_prune_dirty = True
                self._last_activity_mono = now
                self._wake_event.set()

    def _collect_workers(self) -> bool:
        progress = False
        any_claimed = False
        any_empty = False
        empty_max_gen = -1
        with self._lock:
            done = tuple(future for future in self._futures if future.done())
            gen_map: dict[Future[Any], int] = {}
            for future in done:
                self._futures.remove(future)
                self._probe_futures.discard(future)
                self._probe_started_at.pop(future, None)
                gen_map[future] = self._future_wake_gen.pop(future, 0)
        for future in done:
            try:
                result = future.result()
            except BudgetScanContinuation:
                # Runtime retained the bounded cursor for its next poll.
                # Bound consecutive zero-claim continuation spins before backing off.
                rounds = getattr(self, "_continuation_rounds", 0) + 1
                self._continuation_rounds = rounds
                any_claimed = True
                if rounds < 4:
                    progress = True
            except BaseException as exc:
                self._record_error("worker", exc)
            else:
                with self._lock:
                    self._completed_workers += 1
                    if result is not None:
                        self._idle_prune_dirty = True
                        self._last_activity_mono = time.monotonic()
                self._clear_error("worker")
                if result is not None:
                    self._continuation_rounds = 0
                    any_claimed = True
                    progress = True
                else:
                    self._continuation_rounds = 0
                    any_empty = True
                    empty_max_gen = max(empty_max_gen, gen_map.get(future, 0))
        if done:
            now = time.monotonic()
            with self._lock:
                if any_claimed:
                    self._queue_likely_empty = False
                    self._empty_poll_streak = 0
                    self._next_worker_poll = 0.0
                    self._probe_futures.clear()
                    self._probe_started_at.clear()
                elif any_empty and not self._wake_pending and empty_max_gen >= self._wake_count:
                    self._queue_likely_empty = True
                    self._empty_poll_streak += 1
                    delays = (
                        self.pump_interval,
                        max(self.pump_interval, 0.20),
                        max(self.pump_interval, 0.50),
                    )
                    delay = delays[min(self._empty_poll_streak - 1, len(delays) - 1)]
                    self._next_worker_poll = max(self._next_worker_poll, now + delay)
        return progress

    def _fill_workers(self, *, force: bool = False) -> None:
        now = time.monotonic()
        with self._lock:
            submit_wake_gen = self._wake_count
            wake_pending = self._wake_pending
            if wake_pending:
                self._wake_pending = False
                self._queue_likely_empty = False
                self._empty_poll_streak = 0
            active = len(self._futures)
            for pfut in tuple(self._probe_futures):
                started_at = self._probe_started_at.get(pfut)
                if started_at is not None and (now - started_at) >= 0.25:
                    self._probe_futures.discard(pfut)
                    self._probe_started_at.pop(pfut, None)
            active_probes = len(self._probe_futures)
            queue_likely_empty = self._queue_likely_empty
            empty_streak = self._empty_poll_streak
            next_poll = getattr(self, "_next_worker_poll", 0.0)
        if not force and not wake_pending and now < next_poll:
            return
        if not self._retry_ready("worker", now) or not self._retry_ready("worker_submit", now):
            return
        executor = self._executor
        if executor is None:
            return
        slots = self.worker_count - active
        if slots <= 0:
            return
        probe_mode = False
        if not force and not wake_pending:
            # Periodic background poll with no new wake() or worker completion:
            # allow at most 1 in-flight probe slot alongside active handlers.
            if active_probes >= 1:
                return
            slots = 1
            probe_mode = True
        elif slots > 1:
            kernel = getattr(self.runtime, "kernel", None)
            hint = getattr(kernel, "_ready_queue_hint", None)
            if callable(hint):
                slots = min(slots, max(1, hint(slots)))
        def _on_worker_done(_fut: Any) -> None:
            try:
                self._wake_event.set()
            except Exception:
                pass

        submitted = 0
        for _ in range(slots):
            try:
                future = executor.submit(self.runtime.run_once)
            except BaseException as exc:
                self._record_error("worker_submit", exc)
                break
            self._clear_error("worker_submit")
            submitted += 1
            with self._lock:
                self._futures.add(future)
                self._future_wake_gen[future] = submit_wake_gen
                if probe_mode:
                    self._probe_futures.add(future)
                    self._probe_started_at[future] = now
            add_cb = getattr(future, "add_done_callback", None)
            if callable(add_cb):
                try:
                    add_cb(_on_worker_done)
                except Exception:
                    pass
        if submitted > 0:
            if (queue_likely_empty or probe_mode) and not wake_pending:
                delays = (
                    self.pump_interval,
                    max(self.pump_interval, 0.20),
                    max(self.pump_interval, 0.50),
                )
                delay = delays[min(max(0, empty_streak), len(delays) - 1)]
                self._next_worker_poll = now + delay
            else:
                self._next_worker_poll = now + self.pump_interval

    def _wait(
        self, deadline: float | None = None, *, allow_stopping: bool = False
    ) -> None:
        if self._stop_event.is_set() and not allow_stopping:
            return
        timeout = self.pump_interval
        if deadline is not None:
            timeout = min(timeout, max(0.0, deadline - time.monotonic()))
        try:
            self._wake_event.wait(timeout)
        except Exception as exc:
            # A failed wait does not mean the host's work failed. Keep the
            # coordinator alive for transient failures, but bound consecutive
            # failures so a persistent wait error cannot spin indefinitely.
            self._record_error("wait", exc)
            with self._lock:
                consecutive = self._consecutive_errors.get("wait", 0)
            if consecutive >= _OWNER_CONFIRMATION_ATTEMPTS:
                raise
            time.sleep(_OWNER_CONFIRMATION_RETRY_SECONDS)
            return
        self._clear_error("wait")
        self._wake_event.clear()

    def _drain_workers(self) -> None:
        self._start_stop_phase("worker_drain")
        while True:
            self._collect_workers()
            with self._lock:
                active = len(self._futures)
            if active == 0:
                self._finish_stop_phase("worker_drain")
                return
            self._wait(allow_stopping=True)

    def _run(self, startup_failure: BaseException | None = None) -> None:
        startup_ready = False
        shutdown_draining = False
        try:
            self._coordinator_run_guard_entered = True
            if startup_failure is not None:
                raise startup_failure.with_traceback(startup_failure.__traceback__)
            next_sweep = time.monotonic()
            next_pump = time.monotonic()
            next_progress = time.monotonic()
            while True:
                if startup_ready:
                    progress = self._collect_workers()
                    if self._stop_event.is_set():
                        shutdown_draining = True
                        self._drain_workers()
                        break
                    now = time.monotonic()
                    with self._lock:
                        pump_requested = getattr(self, "_pump_requested", False)
                        if pump_requested:
                            self._pump_requested = False
                    swept = pumped = progressed_hook = False
                    if (
                        not pump_requested
                        and now >= next_sweep
                        and self._retry_ready("sweep", now)
                    ):
                        self._sweep()
                        swept = True
                    pump_report = None
                    if (progress or pump_requested or now >= next_pump) and self._retry_ready("pump", now):
                        pump_report = self._pump()
                        pumped = True
                    if (progress or pump_requested or now >= next_progress) and self._retry_ready("progress_hook", now):
                        self._run_progress_hook(_pump_report=pump_report)
                        progressed_hook = True
                    self._fill_workers(force=progress)
                    if (
                        pump_requested
                        and not self._stop_event.is_set()
                        and now >= next_sweep
                        and self._retry_ready("sweep", now)
                    ):
                        self._sweep()
                        swept = True
                        with self._lock:
                            sweep_woke = self._wake_pending
                        if sweep_woke:
                            self._fill_workers()
                    # A slow cycle must not make its own next polls overdue.
                    # Keep unattempted channels' schedules and independent
                    # backoff; explicit wakeups still interrupt the wait.
                    finished = time.monotonic()
                    if swept:
                        next_sweep = finished + self.sweep_interval
                    if pumped:
                        next_pump = finished + self.pump_interval
                    if progressed_hook:
                        next_progress = finished + self.pump_interval
                    # A failed operation may be due for its regular poll but
                    # still in backoff. Sleeping to that expired poll deadline
                    # would spin the coordinator until its retry becomes due.
                    # Each channel keeps its own deadline so a failed pump or
                    # policy callback does not hold up the other channels.
                    self._wait(min(
                        self._scheduled_retry_at("sweep", next_sweep),
                        self._scheduled_retry_at("pump", next_pump),
                        self._scheduled_retry_at("progress_hook", next_progress),
                    ))
                    continue

                now = time.monotonic()
                if self._stop_event.is_set():
                    break
                if self._retry_ready("startup", now):
                    startup_ready = self._startup()
                    if startup_ready and not self._stop_event.is_set():
                        # Startup already completed the recovery sweep. Keep
                        # dispatch pumping due, but schedule the next recovery
                        # pass from completion rather than immediately doing
                        # the same maintenance again before dispatch.
                        if self._last_sweep_at is not None:
                            next_sweep = self._last_sweep_at + self.sweep_interval
                        # Startup already reconciled storage. Dispatch the
                        # first worker before another full maintenance cycle.
                        self._fill_workers(force=True)
                if not startup_ready:
                    self._wait(self._retry_at.get("startup", now))
            # Let already-produced terminal results/outbox acks leave the
            # process before closing the Kernel connection.
            if startup_ready and not self._stop_event.is_set():
                self._pump()
        except BaseException as exc:
            with self._lock:
                # A concurrent stop request makes an interrupt observed here
                # part of shutdown, even if work was active when it arose.
                # Without a stop request, ordinary work failures remain host
                # failures and are not re-raised by a later clean stop.
                if ((exc is startup_failure or shutdown_draining
                     or self._stop_event.is_set())
                        and not isinstance(exc, Exception)
                        and self._coordinator_first_interrupt is None):
                    self._coordinator_first_interrupt = exc
                self._fail_locked()
                self._coordinator_error = exc
            try:
                self._record_error("coordinator", exc)
            except BaseException as diagnostic_error:
                with self._lock:
                    self._coordinator_diagnostic_error = diagnostic_error
                    if not isinstance(diagnostic_error, Exception) and self._coordinator_first_interrupt is None:
                        self._coordinator_first_interrupt = diagnostic_error
                raise
        finally:
            # A coordinator failure must revoke active authority and wait for
            # every worker before closing the Kernel/SQLite connection.  In
            # particular, ``shutdown(wait=False)`` here creates a use-after-
            # close race for a still-running ``run_once``.
            for action in (self._stop_event.set, lambda: self._begin_stop(None)):
                try:
                    action()
                except BaseException as exc:
                    # These are notifications/bookkeeping, not ownership of
                    # resource cleanup. Preserve the exact error but continue
                    # through revocation and the original cleanup owner.
                    with self._lock:
                        self._retain_shutdown_error_locked(exc)
                        current = self._coordinator_diagnostic_error
                        if current is None or (isinstance(current, Exception)
                                               and not isinstance(exc, Exception)):
                            self._coordinator_diagnostic_error = exc
                        self._root_commit_fenced = True
                        try:
                            self._fail_locked()
                        except BaseException as fence_error:
                            self._retain_shutdown_error_locked(fence_error)
                            if self._root_commit_owners:
                                self._root_failure_pending = True
                                self._state = "stopping"
                            else:
                                self._state = "failed"
                            if (isinstance(self._coordinator_diagnostic_error, Exception)
                                    and not isinstance(fence_error, Exception)):
                                self._coordinator_diagnostic_error = fence_error
            try:
                self._request_runtime_stop_once()
            except BaseException as exc:
                # Without a revocation owner, do not close resources under
                # possibly active runtime operations.
                with self._lock:
                    self._runtime_stop_owner_failed = True
                    self._retain_shutdown_error_locked(exc)
                    self._fail_locked()
            else:
                self._shutdown_resources(flush=startup_ready)
            self._publish_shutdown_outcome()


__all__ = [
    "RuntimeHost", "RuntimeHostBridge", "RuntimeHostError", "RuntimeHostHealth",
    "StopPhase", "StopReport",
]
