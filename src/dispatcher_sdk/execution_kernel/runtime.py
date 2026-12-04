"""Local runtime with fenced effects and process timeout isolation.

On POSIX, trusted handlers run behind an independently timed supervisor which
terminates and reaps their process tree on timeout, cancellation, or close.
Windows uses suspended process creation into a kill-on-close Job Object and a
host watchdog thread. Platforms without either backend use a revocable thread.
In thread mode, calls that
begin after timeout and all later durable effect commits are rejected. Python
cannot kill an arbitrary call already executing in a thread, so an external
operation already inside ``perform`` may finish after timeout. Its durable
``performing`` claim is converted to indeterminate and the execution is parked
before any result can become terminal. The timed-out thread can never publish a
Kernel result or commit an effect after authority is revoked.
"""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from contextlib import closing, contextmanager, nullcontext
import inspect
import multiprocessing
import os
import sys
import threading
import time
from typing import Any, Mapping, Optional
from types import MappingProxyType
import uuid
import weakref
from dataclasses import asdict, replace
import tempfile
import sqlite3
import json
import math
from pathlib import Path

from ..observability import ActivityRecorder, ObservationIdentity, ObservationJournal, ObservationOptions
from ..observability import StallPolicy
from ..observability.supervision import StallSupervisor
from .budget import BudgetClockUnknownError, BudgetEnvelope, ExecutionBudget, sample_clock
from .children import ChildService

from ..durability import Durability, validate_durability
from .._sqlite_errors import is_sqlite_contention

from .context import HandlerContext, HandlerEffects
from .contracts import (
    ContractValidationError,
    ExecutionCommandV2,
    ExecutionError,
    ExecutionLease,
    ExecutionResultV2,
)
from .errors import (
    BudgetScanContinuation,
    CASConflictError,
    EffectRecoveryRequiredError,
    HandlerContractMismatchError,
    HandlerExecutionError,
    HandlerUnavailableError,
    RegistryRevisionMismatchError,
    ExecutionNotFoundError,
    StaleFenceError,
    InvalidStateTransitionError,
    LegacySettlementAuthorityUnknown,
    ResultConflictError,
    StorageIsolationError,
)
from ._registry import Handler, handler_isolation, handler_revision, normalize_handlers, registry_revision
from ._process_runtime import (
    _CLEANUP_GRACE_SECONDS,
    _KernelBudgetCapture,
    ProcessSupervisorHandle,
    invoke_handler,
    invoke_process_handler,
    _capture_completion_time,
    _confirm_handler_entry,
    _control_error_details,
    _budget_outcome,
)
from .sqlite import SQLiteKernel
from ._sqlite_base import _SQLiteInitializationCleanupError
from ._sqlite_completion import _FailureCaptureSlot, _RuntimeCompletionOwner
from .sandbox import SandboxHandler, SandboxJournal
from .sandbox_contracts import SandboxOutcomeUnknown
from ._sandbox_registry import register_journals, journal_paths
from .cancellation import CancellationJournal, _LocalCancellationDiagnostics, _PROCESS_CLEANUP_SOURCES
from .settlement import (_COMMITTED_SETTLEMENT_PHASE, SettlementBindingError, SettlementBusyError, SettlementConflictError,
                         SettlementJournal, merge_diagnostic_notes, merge_script_output)
from .pending_settlements import PendingSettlements, SettlementAdmission
from .script_output import ScriptOutputRecovery
from .delivery_reconciliation import CompletionDeliveryReconciler
from .settlement import SettlementIntentActivation

_STDLIB_CONNECT = sqlite3.connect
_BASE_SIA_INSPECT_PREENTRY = SettlementIntentActivation.inspect_preentry_intent
_BASE_SJ_RECORD_PREENTRY = SettlementJournal.record_preentry_intent
_BASE_REGISTER_JOURNALS = register_journals
_BASE_JOURNAL_PATHS = journal_paths
_BASE_SETTLE_NEXT_RR = SettlementJournal.next_pending_round_robin
_BASE_SETTLE_RECORD = SettlementJournal.record
_BASE_SETTLE_SETTLE = SettlementJournal.settle
_BASE_SIA_RECONCILE = SettlementIntentActivation.reconcile_committed_delivery
_BASE_SJ_PROOF = SettlementJournal._committed_delivery_proof
_BASE_CDR_SCAN = CompletionDeliveryReconciler.scan
_BASE_KERNEL_ACK_BATCH = SQLiteKernel.lifecycle_ack_batch
_BASE_KERNEL_FINISH = SQLiteKernel.lifecycle_finish
_BASE_KERNEL_APPEND = SQLiteKernel.lifecycle_append
_BASE_KERNEL_PEEK = SQLiteKernel.lifecycle_peek
_BASE_KERNEL_PEEK_BATCH = SQLiteKernel.lifecycle_peek_batch
_BASE_KERNEL_GET = SQLiteKernel.get


def _monotonic_deadline(duration: float, *, now: float | None = None) -> float:
    base = time.monotonic() if now is None else now
    deadline = base + duration
    if deadline - base > duration:
        deadline = math.nextafter(deadline, -math.inf)
    return deadline


class _ProcessRegistration(threading.Event):
    """Completion alone is not a cleanup proof when invocation raises."""

    cleanup_confirmed = False


class _UnpersistedDiagnosticsError(RuntimeError):
    """Volatile diagnostic facts still lack a journal acknowledgement."""


class _UnpersistedSettlementsError(RuntimeError):
    """Local cleanup finished, but original result retention is unresolved."""


class _ObservationCleanupPendingError(RuntimeError):
    """Stopped SDK storage workers have not yet released runtime storage."""


class _ProcessCleanupPendingError(RuntimeError):
    """An exact-generation native handle remains owned by this runtime."""


class _ThreadCompletionHandoffPendingError(_ProcessCleanupPendingError):
    """Revocation finished; exact completion gates still need observation."""

    def __init__(self, pending):
        super().__init__("thread completion authority handoff remains unconfirmed")
        self._pending = tuple(pending)

    def wait_for_handoff(self) -> None:
        # The Host's retained stop owner performs this wait. Caller deadlines
        # bound joining that owner, not the lifetime of its exact obligation.
        # Never hold the runtime registry/lifecycle locks here: a gate owner
        # may need them before it can release the gate.
        for authority, gate in self._pending:
            if gate._is_owned():
                raise RuntimeError("stop owner still owns a completion gate")
            with gate:
                if authority.is_set():
                    raise RuntimeError("completion authority was not revoked")


class _ManagedDeliveryCleanupPendingError(RuntimeError):
    """An internally owned delivery activation still needs cleanup."""


# Failed constructors have no caller to retain their exact cleanup owners.
_FAILED_MANAGED_DELIVERY_CONSTRUCTORS = []
_FAILED_MANAGED_DELIVERY_CONSTRUCTORS_LOCK = threading.Lock()
_FAILED_MANAGED_DELIVERY_RETRY_LOCK = threading.Lock()


def _retry_failed_managed_delivery_constructors(db_path: str | Path) -> None:
    """Retry at most one matching owner without waiting for another retry."""
    requested = Path(db_path).expanduser().resolve(strict=False)
    if not _FAILED_MANAGED_DELIVERY_RETRY_LOCK.acquire(blocking=False):
        return
    try:
        with _FAILED_MANAGED_DELIVERY_CONSTRUCTORS_LOCK:
            runtime = next((item for item in _FAILED_MANAGED_DELIVERY_CONSTRUCTORS
                            if item.kernel._completion_clock_connection_path == requested), None)
        if runtime is not None:
            try:
                runtime._close_kernel_storage()
            except Exception:
                return
            else:
                with _FAILED_MANAGED_DELIVERY_CONSTRUCTORS_LOCK:
                    _FAILED_MANAGED_DELIVERY_CONSTRUCTORS.remove(runtime)
    finally:
        _FAILED_MANAGED_DELIVERY_RETRY_LOCK.release()


def _close_conn_quietly(conn: sqlite3.Connection | None) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


class InProcessRuntime:
    """A local coordinator whose handlers are bound to exact historical keys.

    Process mode refuses launches unless a pre-spawn intent is committed to
    the settlement journal. Setting ``require_durable_cleanup_intent=False``
    preserves compatibility when the journal is unavailable but removes that
    durability guarantee. Even a committed intent cannot recover process
    handles or prove cleanup after a crash.

    Background settlement recovery uses a 256 KiB read limit and a .25 second
    window by default. Hosts may raise these using
    ``settlement_recovery_max_record_bytes`` and
    ``settlement_recovery_timeout_seconds``. The most recent bounded background
    failure is exposed by ``settlement_recovery_diagnostic`` as a past
    observation; it does not establish the current state of the obligation.
    """

    def __init__(
        self,
        db_path: str,
        handlers: Mapping[Any, Handler],
        *,
        worker_id: str = "local-runtime",
        lease_seconds: float = 30.0,
        now: Any = None,
        isolation_mode: str = "auto",
        outbox_max_attempts: int = 8,
        max_thread_workers: int = 4,
        durability: Durability = "full",
        cancellation_journal_path: str | None = None,
        source_id: str | None = None,
        observation_path: str | None = None,
        settlement_journal_path: str | None = None,
        settlement_recovery_max_record_bytes: int = 256 * 1024,
        settlement_recovery_timeout_seconds: float = .25,
        observation_options: ObservationOptions | None = None,
        child_capacity: int = 1,
        max_child_depth: int = 1,
        process_memory_limit_bytes: int | None = None,
        allow_children: bool = True,
        authority_verifier: Any = None,
        worker_credential: Any = None,
        lifecycle_verifier: Any = None,
        require_durable_cleanup_intent: bool = True,
        delivery_activation: SettlementIntentActivation | None = None,
        managed_delivery: bool = False,
        enable_stall_supervisor: bool = True,
        max_control_redeliveries: int | None = None,
    ) -> None:
        if type(enable_stall_supervisor) is not bool:
            raise TypeError("enable_stall_supervisor must be a bool")
        if max_control_redeliveries is not None and (type(max_control_redeliveries) is not int or max_control_redeliveries < 0):
            raise ValueError("max_control_redeliveries must be a non-negative integer")
        self.max_control_redeliveries = 16 if max_control_redeliveries is None else max_control_redeliveries
        self._explicit_control_redeliveries = max_control_redeliveries is not None
        self._host_attached = False
        self._enable_stall_supervisor = enable_stall_supervisor
        if type(managed_delivery) is not bool:
            raise TypeError('managed_delivery must be a bool')
        if managed_delivery and delivery_activation is not None:
            raise ValueError('managed_delivery and delivery_activation are mutually exclusive')
        if type(require_durable_cleanup_intent) is not bool:
            raise TypeError("require_durable_cleanup_intent must be a bool")
        if (type(settlement_recovery_max_record_bytes) is not int or
                not 1 <= settlement_recovery_max_record_bytes < (1 << 63)):
            raise ValueError("settlement_recovery_max_record_bytes must be a positive bounded integer")
        if (type(settlement_recovery_timeout_seconds) not in (int, float) or
                not math.isfinite(settlement_recovery_timeout_seconds) or settlement_recovery_timeout_seconds <= 0):
            raise ValueError("settlement_recovery_timeout_seconds must be finite and positive")
        self._settlement_recovery_max_record_bytes = settlement_recovery_max_record_bytes
        self._settlement_recovery_timeout_seconds = float(settlement_recovery_timeout_seconds)
        self._settlement_recovery_diagnostic = None
        self.require_durable_cleanup_intent = require_durable_cleanup_intent
        if (cancellation_journal_path is None) != (source_id is None):
            raise ValueError("cancellation_journal_path and source_id must be provided together")
        self.durability = validate_durability(durability)
        self.handlers = normalize_handlers(handlers)
        self.registry_revision = registry_revision(self.handlers)
        self.handler_revisions = MappingProxyType({
            key: handler_revision(self.handlers, *key) for key in self.handlers
        })
        self._historical_registry_revisions: set[str] = set()
        self._historical_handler_revisions: set[str] = set()
        self._historical_thread_handler_revisions: set[str] = set()
        self.max_thread_workers = max_thread_workers
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self._now = now
        self._authority_verifier = authority_verifier
        self._worker_credential = worker_credential
        fork_available = os.name == "posix" and "fork" in multiprocessing.get_all_start_methods()
        process_available = fork_available or os.name == "nt"
        if isolation_mode == "auto":
            isolation_mode = "process" if process_available else "thread"
        if isolation_mode == "process" and not process_available:
            raise ValueError("process isolation requires POSIX fork or native Windows support")
        if isolation_mode not in {"process", "thread"}:
            raise ValueError("isolation_mode must be auto, process, or thread")
        if type(allow_children) is not bool:
            raise ValueError("allow_children must be a boolean")
        if process_memory_limit_bytes is not None:
            if type(process_memory_limit_bytes) is not int or not 0 < process_memory_limit_bytes <= sys.maxsize:
                raise ValueError("process_memory_limit_bytes must be a positive integer at most sys.maxsize")
            if isolation_mode != "process":
                raise ValueError("native memory enforcement requires process isolation")
        self.process_memory_limit_bytes = process_memory_limit_bytes
        self.allow_children = allow_children
        handler_modes = {
            key: handler_isolation(handler, isolation_mode)
            for key, handler in self.handlers.items()
        }
        if isolation_mode != "process" and any(
            getattr(handler, "requires_process_isolation", False)
            for handler in self.handlers.values()
        ):
            raise ValueError("registered handler requires process isolation")
        if any(mode == "process" for mode in handler_modes.values()):
            if not process_available:
                raise ValueError("process isolation requires POSIX fork or native Windows support")
            if str(db_path) == ":memory:":
                raise ValueError("process isolation requires a file-backed SQLite path; :memory: is not supported")
        for handler in self.handlers.values():
            if isinstance(handler, SandboxHandler) and handler.durability != self.durability:
                raise ValueError("sandbox handler and Runtime must use the same durability profile")
        if isolation_mode == "process" and str(db_path) == ":memory:":
            raise ValueError("process isolation requires a file-backed SQLite path; :memory: is not supported")
        if type(max_thread_workers) is not int or max_thread_workers < 1:
            raise ValueError("max_thread_workers must be a positive integer")
        for name, value in (("child_capacity", child_capacity), ("max_child_depth", max_child_depth)):
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        self.isolation_mode = isolation_mode
        self._needs_thread_pool = (
            isolation_mode == "thread" or any(mode == "thread" for mode in handler_modes.values())
        )
        if delivery_activation is not None and (type(delivery_activation) is not SettlementIntentActivation
                or isolation_mode != 'thread' or str(db_path) == ':memory:'):
            raise ValueError('delivery activation requires a persistent thread Runtime')
        if managed_delivery and (isolation_mode != 'thread' or str(db_path) == ':memory:'):
            raise ValueError('managed delivery requires a persistent thread Runtime')
        if managed_delivery:
            # A failed constructor has no caller to retry its retained owner.
            # Reconcile it before this Runtime acquires participating storage.
            _retry_failed_managed_delivery_constructors(db_path)
        self._delivery_activation = delivery_activation
        self._owns_delivery_activation = managed_delivery
        self._delivery_reconciler = None
        self._delivery_cursor = None
        self._last_clean_delivery_stamp = None
        self._delivery_ticket = None
        self._lifecycle_lock = threading.RLock()
        # Completion bookkeeping must not wait behind cancellation or result
        # admission. Close still waits for this independently guarded count.
        self._lifecycle_condition = threading.Condition()
        self._close_complete = threading.Event()
        self._close_retry_lock = threading.Lock()
        self._close_error: BaseException | None = None
        self._deferred_diagnostic_kernel_close = False
        self._kernel_storage_closed = False
        self._stop_event = threading.Event()
        self._stop_requested = threading.Event()
        self._settlement_wakeup = threading.Event()
        self._active_runs = 0
        self._process_supervisors: dict[tuple[str, int, int], Any] = {}
        # Optional SDK composition observer. It receives actual containment
        # confirmations before transient registration ownership is removed.
        self._process_cleanup_observer: Any = None
        # Active and retired observation owners use _lifecycle_condition;
        # ownership snapshots never wait on the business-control lock.
        self._execution_recorders: dict[tuple[str, int, int], ActivityRecorder] = {}
        self._retired_recorders: list[ActivityRecorder] = []
        self._retired_observation_contexts: list[HandlerContext] = []
        self._recovery_completion_readers: set[Any] = set()
        self._observation_cleanup_report: list[dict[str, Any]] = []
        self._observation_cleanup_pending = False
        # Exists from the moment a claimed execution enters process
        # invocation until its supervisor has been reaped.  Cancellation
        # waits on this marker so a start/register race cannot report success
        # while a process tree is still becoming visible to the runtime.
        self._process_registration_events: dict[tuple[str, int, int], _ProcessRegistration] = {}
        self._revoked_executions: dict[tuple[str, int, int], str] = {}
        self._thread_lock = threading.RLock()
        # Prepublished before executor submission. An entry remains until a
        # finished/cancelled callable has fenced and released its exact owner.
        self._completion_owner_cleanup = {}
        self._closed = False
        self._thread_executor: Optional[ThreadPoolExecutor] = None
        self._thread_slots: Optional[threading.BoundedSemaphore] = None
        self._thread_authorities: set[threading.Event] = set()
        self._thread_completion_gates: dict[threading.Event, threading.Lock] = {}
        self._thread_authority_by_execution: dict[tuple[str, int, int], threading.Event] = {}
        self._thread_slot_by_authority: dict[threading.Event, threading.BoundedSemaphore] = {}
        self._thread_contexts: dict[tuple[str, int, int], HandlerContext] = {}
        self._thread_done: set[tuple[str, int, int]] = set()
        self._thread_finalizing: dict[threading.Event, object] = {}
        self._thread_release_state: dict[threading.Event, tuple[str, tuple[str, int, int]]] = {}
        self._child_thread_executor: ThreadPoolExecutor | None = None
        self._child_thread_slots = threading.BoundedSemaphore(child_capacity)
        self._child_capacity, self._max_child_depth = child_capacity, max_child_depth
        self._services_started = False
        # Once startup begins, an interrupted Thread.start may still have
        # created a worker. Never overwrite its exact owner on a later retry.
        self._service_start_state = "new"
        self._temporary_observation: Any = None
        self.observation_options = observation_options or ObservationOptions()
        self.observation_journal: ObservationJournal | None = None
        self._observation_wal_anchor: sqlite3.Connection | None = None
        self._observation_wal_anchor_finalizer = None
        self._observation_wal_anchor_lock = threading.Lock()
        self._sdk_exec_ro_lock = threading.Lock()
        self._sdk_exec_ro_holder: list[Any] = [None, None]
        self._sdk_exec_ro_finalizer = weakref.finalize(
            self,
            lambda h: _close_conn_quietly(h[0]),
            self._sdk_exec_ro_holder,
        )
        self._last_round_robin_empty = False
        self._last_pending_settlement_receipt = True
        self._last_delivery_page_truncated = False
        self._late_thread_fact_keys: set[tuple[str, int, int]] = set()
        self._child_service: ChildService | None = None
        self._stall_supervisor: StallSupervisor | None = None
        self._notification_bridge: Any = None
        self._observation_error: str | None = None
        self._settlement_journal: SettlementJournal | None = None
        self._settlement_error: str | None = None
        self._settlement_initialization_failure: Exception | None = None
        self._diagnostic_errors: dict[str, str] = {}
        # Volatile ownership only. A crash can lose these notes; no durable
        # receipt is inferred until the journal acknowledges the same ID.
        self._diagnostic_pending_lock = threading.Lock()
        self._diagnostic_retry_lock = threading.Lock()
        self._effective_isolation_by_execution: dict[tuple[str, int, int], str] = {}
        self._last_delivery_intent_registered: tuple[str, int, int] | None = None
        self._diagnostic_pending: dict[str, tuple[dict[str, Any], str, dict[str, Any]]] = {}
        self._diagnostic_pending_overflow = False
        self._diagnostic_failed_executions: set[str] = set()
        self._diagnostic_unknown_handoffs: set[tuple[str, int, int]] = set()
        self._diagnostic_handoff_cursor = None
        self._diagnostic_pending_capacity = 256
        # Producer reservations are durable in the Kernel; the local mapping
        # only directs facts from this driver to its reserved slots.
        self._lifecycle_producers: dict[tuple[str, int, int], str] = {}
        self._lifecycle_token_generations: dict[str, tuple[str, int, int]] = {}
        self._lifecycle_active_tokens: set[str] = set()
        self._lifecycle_note_tokens: dict[str, str] = {}
        self._diagnostic_received: set[str] = set()
        self._lifecycle_enqueued: set[str] = set()
        self._lifecycle_finished: set[str] = set()
        self._lifecycle_context = threading.local()
        self._lifecycle_scan_cursor = 0
        self._lifecycle_delivery_error: str | None = None
        # Protected by the lifecycle lock; at most one bounded untargeted
        # scan predicate is retained between scheduler polls.
        self._budget_scan_continuation = None
        self._local_cancellation_diagnostics = _LocalCancellationDiagnostics(self.observation_options)
        self._settlement_thread: threading.Thread | None = None
        self._settlement_start_attempted = False
        self._settlement_start_confirmed = False
        self._settlement_start_entered = threading.Event()
        self._settlement_lock = threading.Lock()
        self._settlement_inflight_lock = threading.Lock()
        self._settlement_inflight: set[tuple[str, int, int]] = set()
        self._foreground_outcome_active: set[tuple[str, int, int]] = set()
        self._closing_recorder_deadlines: dict[tuple[str, int, int], float] = {}
        self._pending_settlements = PendingSettlements()
        # Volatile references to owners whose already-armed sample was not
        # observable at foreground handoff. They grant no completion authority.
        self._pending_parent_budget_owners: dict[tuple[str, int, int], tuple[Any, Any, str]] = {}
        # A returned foreground call may leave a physical thread and its
        # unpublished completion behind. This registry owns the original
        # admission until that exact worker hands off its outcome.
        self._late_thread_lock = threading.Lock()
        self._late_thread_owners: dict[tuple[str, int, int], dict[str, Any]] = {}
        self._script_output_recovery: ScriptOutputRecovery | None = None
        self._script_output_discovery_pending = False
        self._thread_capacity = self.max_thread_workers
        if self._needs_thread_pool:
            self._thread_executor = ThreadPoolExecutor(
                max_workers=self.max_thread_workers,
                thread_name_prefix="execution-kernel",
            )
            self._thread_slots = threading.BoundedSemaphore(self.max_thread_workers)
        try:
            self.kernel = SQLiteKernel(
                db_path,
                durability=self.durability,
                now=now,
                default_lease_seconds=lease_seconds,
                outbox_max_attempts=outbox_max_attempts,
                authority_verifier=authority_verifier,
                worker_credential=worker_credential,
                lifecycle_verifier=lifecycle_verifier,
                _init_sandbox_registry=(
                    register_journals is _BASE_REGISTER_JOURNALS and journal_paths is _BASE_JOURNAL_PATHS
                ),
            )
        except BaseException as kernel_exc:
            executor = getattr(self, "_thread_executor", None)
            if executor is not None:
                executor.shutdown(wait=False)
                self._thread_executor = None
            if (
                isinstance(kernel_exc, Exception)
                and not isinstance(kernel_exc.__cause__, _SQLiteInitializationCleanupError)
            ):
                try:
                    kernel_exc._pre_worker_cleanup_confirmed = True
                except Exception:
                    pass
            raise
        try:
            self.cancellation_journal: CancellationJournal | None = None
            if cancellation_journal_path is not None:
                assert source_id is not None
                self.cancellation_journal = CancellationJournal(
                    cancellation_journal_path, source_id=source_id, kernel_path=self.kernel.db_path,
                    durability=self.durability)
            sandbox_bindings = [handler for handler in self.handlers.values() if isinstance(handler, SandboxHandler)]
            initial_store_id = getattr(self.kernel, "_initial_sandbox_store_id", None)
            if initial_store_id is not None and not sandbox_bindings:
                self._sandbox_store_id = initial_store_id
                registered_paths = getattr(self.kernel, "_initial_sandbox_paths", ())
            else:
                self._sandbox_store_id = register_journals(self.kernel.db_path, [],
                    durability=self.durability, initialize_only=True)
                registered_paths = journal_paths(self.kernel.db_path)
            for handler in sandbox_bindings:
                if handler.journal_path in registered_paths:
                    # Verify existing registration before a journal constructor
                    # could initialize a replaced or empty file.
                    register_journals(self.kernel.db_path, [handler.journal_path], durability=self.durability)
                handler.journal()._bind_store(self._sandbox_store_id)
            if sandbox_bindings:
                register_journals(self.kernel.db_path, [h.journal_path for h in sandbox_bindings], durability=self.durability)
            if self.kernel.db_path == ":memory:" and observation_path is None:
                self._temporary_observation = tempfile.TemporaryDirectory(prefix="sdk-observation-")
                observation_path = os.path.join(self._temporary_observation.name, "observations.sqlite3")
            self._observation_source_id = self._sandbox_store_id or uuid.uuid4().hex
            if managed_delivery:
                binding = SettlementJournal.create_or_open_provenance(
                    self.kernel.db_path + '.delivery.sqlite3', source_id=self._observation_source_id,
                    kernel_path=self.kernel.db_path, kernel_store_id=self.kernel._completion_clock_store_id)
                delivery_activation = SettlementIntentActivation.open_provenance_delivery(
                    binding['path'], source_id=binding['source_id'], kernel_path=binding['kernel_path'],
                    kernel_store_id=binding['kernel_store_id'],
                    journal_incarnation_id=binding['journal_incarnation_id'],
                    deadline_at=time.monotonic() + 5,
                    _owner_observer=lambda owner: setattr(self, '_delivery_activation', owner))
                self._delivery_activation = delivery_activation
            if delivery_activation is not None:
                journal = delivery_activation._journal
                if journal is None:
                    raise ValueError('delivery activation is unavailable')
                self._delivery_reconciler = CompletionDeliveryReconciler(
                    self.kernel, source_id=self._observation_source_id, journal_path=journal.path,
                    journal_incarnation_id=journal._intent_binding[3], journal_version=8,
                    _borrowed_activation=delivery_activation)
                self._delivery_ticket = object()
                delivery_activation._acquire_runtime_ticket(self._delivery_ticket,
                    deadline_at=time.monotonic() + 1)
            self._observation_path = observation_path or self.kernel.db_path + ".observations.sqlite3"
            try:
                if settlement_journal_path is not None and not str(settlement_journal_path).strip():
                    raise ValueError("settlement_journal_path must be nonempty")
                settlement_path = settlement_journal_path if settlement_journal_path is not None else (os.path.join(self._temporary_observation.name, "settlements.sqlite3")
                    if self.kernel.db_path == ":memory:" and self._temporary_observation is not None
                    else self.kernel.db_path + ".settlements.sqlite3")
                self._settlement_storage = {'path': str(Path(settlement_path).expanduser().resolve()),
                    'source_id': self._observation_source_id,
                    'kernel_path': (self.kernel.db_path if self.kernel.db_path == ':memory:' else str(Path(self.kernel.db_path).resolve())),
                    'available': False}
                constructor = SettlementJournal if settlement_journal_path is None else SettlementJournal.open_existing
                self._settlement_journal = constructor(settlement_path,
                    source_id=self._observation_source_id, kernel_path=self.kernel.db_path,
                    timeout_seconds=2.0)
                self._settlement_storage['available'] = True
                from .scripts import SCRIPT_HANDLER_ID, SCRIPT_HANDLER_VERSION, script_handler
                if self.handlers.get((SCRIPT_HANDLER_ID, SCRIPT_HANDLER_VERSION)) is script_handler:
                    self._script_output_recovery = ScriptOutputRecovery(
                        self.kernel.db_path, self._settlement_journal)
            except Exception as exc:
                if settlement_journal_path is not None or isinstance(exc, SettlementBindingError):
                    raise
                self._settlement_error = f"{type(exc).__name__}: {exc}"
                self._settlement_initialization_failure = exc
            try:
                self.observation_journal = ObservationJournal(self._observation_path,
                    kernel_path=self.kernel.db_path, source_id=self._observation_source_id,
                    options=self.observation_options, clock=self.kernel._wall_time,
                    durability=self.durability)
                if self.allow_children:
                    self._child_service = ChildService(self, self.observation_journal,
                        capacity=child_capacity, max_depth=max_child_depth)
                if self._enable_stall_supervisor:
                    self._stall_supervisor = StallSupervisor(self.observation_journal, self.kernel)
            except Exception as exc:
                self._observation_error = f"{type(exc).__name__}: {exc}"
        except BaseException as primary:
            executor = getattr(self, "_thread_executor", None)
            if executor is not None:
                executor.shutdown(wait=False)
                self._thread_executor = None
            if managed_delivery:
                try:
                    self._close_kernel_storage()
                except BaseException as cleanup:
                    with _FAILED_MANAGED_DELIVERY_CONSTRUCTORS_LOCK:
                        _FAILED_MANAGED_DELIVERY_CONSTRUCTORS.append(self)
                    try:
                        primary.managed_delivery_cleanup_error = cleanup
                    except BaseException:
                        pass
                else:
                    if isinstance(primary, Exception):
                        try:
                            primary._pre_worker_cleanup_confirmed = True
                        except Exception:
                            pass
                raise
            if self._delivery_ticket is not None:
                with delivery_activation._condition:
                    if self._delivery_ticket in delivery_activation._tickets:
                        delivery_activation._tickets.remove(self._delivery_ticket)
                        delivery_activation._condition.notify_all()
                self._delivery_ticket = None
            obs_j = getattr(self, "observation_journal", None)
            if obs_j is not None:
                try:
                    obs_j.close()
                except Exception:
                    pass
                self.observation_journal = None
            temp_obs = getattr(self, "_temporary_observation", None)
            if temp_obs is not None:
                try:
                    temp_obs.cleanup()
                except Exception:
                    pass
                self._temporary_observation = None
            self.kernel.close()
            if isinstance(primary, Exception):
                try:
                    primary._pre_worker_cleanup_confirmed = True
                except Exception:
                    pass
            raise

    def close(self, *, deadline: float | None = None) -> None:
        def budget(default: float) -> float:
            if deadline is None:
                return default
            return max(0.05, min(default, deadline - time.monotonic()))

        self._stop_requested.set()
        with self._lifecycle_lock:
            if self._closed:
                close_complete = self._close_complete
                first_closer = False
            else:
                self._closed = True
                self._stop_event.set()
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.set()
                close_complete = self._close_complete
                first_closer = True
        if not first_closer:
            close_complete.wait(None if deadline is None else max(0.0, deadline - time.monotonic()))
            with self._close_retry_lock:
                self._retry_close_cleanup()
            return
        try:
            try:
                self.request_stop()
            except _ProcessCleanupPendingError:
                # Keep closing the other services; after active invocations
                # leave, retry the exact retained handles below.
                pass
            if self._stall_supervisor is not None:
                self._stall_supervisor.close(timeout=budget(1.0))
            if self._child_service is not None:
                self._child_service.close(timeout_seconds=budget(5.0))
            self._settlement_worker_pending(time.monotonic() + budget(1.0))
            with self._lifecycle_condition:
                while self._active_runs:
                    if deadline is not None:
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            break
                        self._lifecycle_condition.wait(rem)
                    else:
                        self._lifecycle_condition.wait()
            if hasattr(self, "_late_thread_lock") and self._late_thread_pending():
                self._retry_late_thread_handoffs(deadline=time.monotonic() + budget(2.0 if os.name == "nt" else 0.5))
            if hasattr(self, "_pending_settlements"):
                self._persist_pending_settlements(time.monotonic() + budget(3.0 if os.name == "nt" else 1.0), limit=64)
            if hasattr(self, "_settlement_inflight_lock"):
                self._persist_parent_budget_handoffs(time.monotonic() + budget(3.0 if os.name == "nt" else 1.0))
            if hasattr(self, "_diagnostic_pending_lock"):
                self._drain_diagnostic_notes(time.monotonic() + budget(3.0 if os.name == "nt" else 1.0))
            observation_pending = self._drain_observation_workers(time.monotonic() + budget(1.0))
            with self._thread_lock:
                thread_owners_pending = self._thread_storage_cleanup_pending()
            try:
                unresolved = self.recover_sandboxes(all_pages=True)
                if any(not item["cleanup_confirmed"] for item in unresolved):
                    raise SandboxOutcomeUnknown("remote cleanup remains pending in the sandbox journal")
                if hasattr(self, "_settlement_inflight_lock") and self._unpersisted_settlement_facts():
                    raise _UnpersistedSettlementsError("runtime closed with original outcomes not yet durably persisted")
                if thread_owners_pending:
                    raise _ObservationCleanupPendingError("runtime thread ownership remains unconfirmed")
                if observation_pending:
                    raise _ObservationCleanupPendingError("runtime storage cleanup remains pending")
                self._retry_process_cleanup()
                if hasattr(self, "_diagnostic_pending_lock") and self._diagnostic_close_pending():
                    raise _UnpersistedDiagnosticsError("runtime closed with diagnostic facts not confirmed durable")
            finally:
                self._close_observation_wal_anchor(close_pool=not observation_pending)
                # A live Context may still own the exact captured floor and
                # token. Its bounded factual ACK needs this Kernel on retry.
                diagnostics_pending = ((hasattr(self, "_diagnostic_pending_lock") and
                                        self._diagnostic_close_pending()) or
                                       (hasattr(self, "_settlement_inflight_lock") and
                                        self._unpersisted_settlement_facts()))
                self._deferred_diagnostic_kernel_close = bool(diagnostics_pending or thread_owners_pending)
                if not observation_pending and not diagnostics_pending and not thread_owners_pending:
                    original = sys.exc_info()[1]
                    try:
                        self._close_kernel_storage()
                    except BaseException as close_error:
                        if original is None:
                            raise
                        self._deferred_diagnostic_kernel_close = True
                        note = f"Kernel close also failed: {type(close_error).__name__}: {close_error}"
                        if hasattr(original, "add_note"):
                            original.add_note(note)
                        else:
                            original.kernel_close_error = close_error
                if self._temporary_observation is not None and self._kernel_storage_closed and not observation_pending:
                    self._temporary_observation.cleanup()
        except BaseException as exc:
            self._close_observation_wal_anchor(close_pool=False)
            self._close_error = exc
            raise
        finally:
            self._close_observation_wal_anchor(close_pool=False)
            self._close_complete.set()

    def _can_batch_lifecycle_notes(self) -> bool:
        journal = getattr(self, "_settlement_journal", None)
        if journal is None or not callable(getattr(journal, "lifecycle_note_batch", None)):
            return False
        kernel = getattr(self, "kernel", None)
        kernel_dict = getattr(kernel, "__dict__", {}) if kernel is not None else {}
        journal_dict = getattr(journal, "__dict__", {})
        return (
            "lifecycle_peek" not in kernel_dict
            and "lifecycle_ack" not in kernel_dict
            and "lifecycle_note" not in journal_dict
        )

    def _close_kernel_storage(self) -> None:
        try:
            if not self._kernel_storage_closed:
                self.kernel.close()
                self._kernel_storage_closed = True
            if self._delivery_ticket is not None:
                try:
                    self._delivery_activation._release_runtime_ticket(self._delivery_ticket,
                        deadline_at=time.monotonic() + .1)
                except Exception as error:
                    if self._owns_delivery_activation:
                        raise _ManagedDeliveryCleanupPendingError('managed delivery ticket cleanup remains pending') from error
                    raise
                self._delivery_ticket = None
            if self._owns_delivery_activation and self._delivery_activation is not None:
                try:
                    self._delivery_activation.close(deadline_at=time.monotonic() + 1)
                except Exception as error:
                    raise _ManagedDeliveryCleanupPendingError('managed delivery activation cleanup remains pending') from error
                self._delivery_activation = None
        except (BudgetClockUnknownError, TimeoutError) as error:
            if (isinstance(error, TimeoutError)
                    or str(error) == "budget_clock_cleanup_pending"):
                raise _ObservationCleanupPendingError("runtime Kernel cleanup remains pending") from error
            raise

    def _retry_close_cleanup(self) -> None:
        if self._kernel_storage_closed and self._delivery_ticket is not None:
            if self._owns_delivery_activation:
                self._close_kernel_storage()
                if isinstance(self._close_error, _ManagedDeliveryCleanupPendingError):
                    self._close_error = None
            else:
                self._delivery_activation._release_runtime_ticket(self._delivery_ticket,
                    deadline_at=time.monotonic() + .1)
                self._delivery_ticket = None
        if self._kernel_storage_closed and self._owns_delivery_activation and self._delivery_activation is not None:
            self._close_kernel_storage()
            if isinstance(self._close_error, _ManagedDeliveryCleanupPendingError):
                self._close_error = None
        self._release_completed_thread_slots()
        with self._thread_lock:
            thread_owners_pending = self._thread_storage_cleanup_pending()
        observation_pending = False
        if (self._retired_recorders or self._retired_observation_contexts or self._recovery_completion_readers
                or self._observation_cleanup_pending
                or isinstance(self._close_error, _ObservationCleanupPendingError)):
            observation_pending = self._drain_observation_workers(time.monotonic() + 1.0)
            # Draining a retained reader can release the lock needed by an
            # execution owner. The drain also retries completed thread slots,
            # so use its resulting state rather than the pre-drain snapshot.
            with self._thread_lock:
                thread_owners_pending = self._thread_storage_cleanup_pending()
            if not observation_pending and not self._observation_cleanup_pending:
                self._close_observation_read_pool_quietly()
            if not observation_pending and not thread_owners_pending and not self._deferred_diagnostic_kernel_close:
                self._close_kernel_storage()
                if self._temporary_observation is not None:
                    self._temporary_observation.cleanup()
        if isinstance(self._close_error, _UnpersistedSettlementsError):
            if hasattr(self, "_late_thread_lock") and self._late_thread_pending():
                self._retry_late_thread_handoffs(deadline=time.monotonic() + 1.0)
            persist_window = 3.0 if os.name == "nt" else 1.0
            self._persist_pending_settlements(time.monotonic() + persist_window, limit=64)
            self._persist_parent_budget_handoffs(time.monotonic() + persist_window)
            if not self._unpersisted_settlement_facts():
                self._close_error = None
        # Resolving the original settlement obligation does not release a
        # still-running collector's storage ownership.
        if (observation_pending or thread_owners_pending) and self._close_error is None:
            self._close_error = _ObservationCleanupPendingError("runtime storage cleanup remains pending")
        self._retry_process_cleanup()
        if isinstance(self._close_error, _ProcessCleanupPendingError):
            self._close_error = None
        if hasattr(self, "_diagnostic_pending_lock") and not self._kernel_storage_closed:
            self._drain_diagnostic_notes(time.monotonic() + (3.0 if os.name == "nt" else 1.0))
            if self._diagnostic_close_pending():
                if (self._close_error is None
                        or (isinstance(self._close_error, _ObservationCleanupPendingError)
                            and not observation_pending and not thread_owners_pending)):
                    self._close_error = _UnpersistedDiagnosticsError("runtime closed with diagnostic facts not confirmed durable")
            elif isinstance(self._close_error, _UnpersistedDiagnosticsError):
                self._close_error = None
            if (self._deferred_diagnostic_kernel_close and not observation_pending and not thread_owners_pending
                    and not self._diagnostic_close_pending()
                    and not self._unpersisted_settlement_facts()):
                self._close_kernel_storage()
                self._deferred_diagnostic_kernel_close = False
                if not self._observation_cleanup_pending:
                    self._close_observation_read_pool_quietly()
                if self._temporary_observation is not None:
                    self._temporary_observation.cleanup()
        if (isinstance(self._close_error, _ObservationCleanupPendingError)
                and not observation_pending and not thread_owners_pending
                and self._kernel_storage_closed and not self._deferred_diagnostic_kernel_close):
            self._close_error = None
        if self._close_error is not None:
            raise self._close_error

    def _retry_process_cleanup(self) -> None:
        with self._lifecycle_lock:
            retained = tuple(self._process_supervisors.items())
        failures = []
        first_error = None
        for generation, supervisor in retained:
            try:
                if not supervisor.revoke("runtime_closed"):
                    failures.append((generation, "termination_unconfirmed"))
                    continue
                close = getattr(supervisor, "close", None)
                if callable(close):
                    close()
                with self._lifecycle_lock:
                    if self._process_supervisors.get(generation) is supervisor:
                        del self._process_supervisors[generation]
            except Exception as exc:
                failures.append((generation, f"{type(exc).__name__}: {exc}"))
                if first_error is None:
                    first_error = exc
        if failures:
            raise _ProcessCleanupPendingError(f"native process cleanup remains unresolved: {failures!r}") from first_error

    def _thread_storage_cleanup_pending(self) -> bool:
        # Legacy thread close revokes the handler and drains its Context; it
        # never waits for an arbitrary user callable to return. Managed
        # delivery additionally owns an exact completion capability until the
        # callable finishes. Ambiguous slot release blocks either mode.
        return bool(
            self._thread_release_state
            or (self._delivery_activation is not None and (self._completion_owner_cleanup or self._thread_authorities))
        )

    def _stop_obligations_snapshot(self) -> dict[str, Any]:
        """Best-effort local snapshot; never wait for a runtime or storage lock.

        Registrations are only a subset of claimed executions. Retained
        outcomes are process-local and exclude durable journal obligations.
        """
        identities = None
        if self._lifecycle_lock.acquire(blocking=False):
            try:
                if self._thread_lock.acquire(blocking=False):
                    try:
                        identities = tuple(sorted(set(self._process_registration_events)
                            | set(self._process_supervisors)
                            | set(self._thread_authority_by_execution)))
                    finally:
                        self._thread_lock.release()
            finally:
                self._lifecycle_lock.release()
        diagnostic_count = None
        unknown_handoff_count = None
        failed_execution_count = None
        diagnostic_overflow = None
        late_count = None
        late_lock = getattr(self, '_late_thread_lock', None)
        if late_lock is not None and late_lock.acquire(blocking=False):
            try:
                late_count = len(self._late_thread_owners)
            finally:
                late_lock.release()
        if self._diagnostic_pending_lock.acquire(blocking=False):
            try:
                diagnostic_count = len(self._diagnostic_pending)
                unknown_handoff_count = len(self._diagnostic_unknown_handoffs)
                failed_execution_count = len(self._diagnostic_failed_executions)
                diagnostic_overflow = self._diagnostic_pending_overflow
            finally:
                self._diagnostic_pending_lock.release()
        pending_count = self._pending_settlements.try_pending_count()
        if late_lock is not None:
            pending_count = None if pending_count is None or late_count is None else pending_count + late_count
        return {"active_execution_identities": identities,
                "pending_settlement_count": pending_count,
                "pending_diagnostic_count": diagnostic_count,
                "unknown_diagnostic_handoff_count": unknown_handoff_count,
                "failed_diagnostic_execution_count": failed_execution_count,
                "diagnostic_retention_overflow": diagnostic_overflow,
                "obligation_scope": "in_process_partial"}

    def _retain_observation_workers(self, recorder: ActivityRecorder) -> None:
        with self._lifecycle_condition:
            self._retired_recorders = [item for item in self._retired_recorders if item._owned_workers_alive()]
            if recorder._owned_workers_alive() and recorder not in self._retired_recorders:
                self._retired_recorders.append(recorder)

    def _reserve_completion_reader(self, owner: Any, budget: Any) -> None:
        budget.check()
        if not self._lifecycle_condition.acquire(timeout=max(0., budget.deadline-time.monotonic())):
            raise TimeoutError("completion recovery reader admission timed out")
        try:
            budget.check()
            if self._closed or self._recovery_completion_readers:
                # A failed physical close must not permit another connection
                # to accumulate on each maintenance pass.
                raise TimeoutError("completion recovery reader release remains pending")
            self._recovery_completion_readers.add(owner)
        finally:
            self._lifecycle_condition.release()

    def _release_completion_reader(self, owner: Any, deadline: float) -> bool:
        if not self._lifecycle_condition.acquire(timeout=max(0., deadline-time.monotonic())):
            return False
        try:
            self._recovery_completion_readers.discard(owner)
            return True
        finally:
            self._lifecycle_condition.release()

    def _drain_recovery_completion_readers(self, deadline: float) -> bool:
        if not self._lifecycle_condition.acquire(timeout=max(0., deadline-time.monotonic())):
            return True
        try:
            readers = tuple(self._recovery_completion_readers)
        finally:
            self._lifecycle_condition.release()
        for owner in readers:
            owner.drain(deadline)
        return bool(self._recovery_completion_readers)

    @staticmethod
    def _context_observation_pending(context: HandlerContext) -> bool:
        return ((context._budget_capture is not None and context._budget_capture._pending is not None)
                or not context._observation_start_done.is_set()
                or context._completion_readers_pending()
                or (isinstance(context.activity, ActivityRecorder) and context.activity._owned_workers_alive()))

    def _retain_observation_context(self, context: HandlerContext) -> None:
        with self._lifecycle_condition:
            self._retired_observation_contexts = [item for item in self._retired_observation_contexts
                if self._context_observation_pending(item)]
            if self._context_observation_pending(context) and context not in self._retired_observation_contexts:
                self._retired_observation_contexts.append(context)

    def _settlement_worker_pending(self, deadline: float) -> bool:
        """Retain the exact settlement worker until its exit is established.

        A Thread.start exception is not proof that no native thread began.
        Only a completed start call or entry into this exact worker allows a
        join; otherwise the original ownership remains unknown.
        """
        worker = self._settlement_thread
        if not self._settlement_start_attempted:
            return False
        if worker is None:
            return True
        if not (self._settlement_start_confirmed or self._settlement_start_entered.is_set()):
            return True
        if worker is threading.current_thread():
            return True
        worker.join(max(0.0, deadline - time.monotonic()))
        return worker.is_alive()

    def _drain_observation_workers(self, deadline: float) -> bool:
        self._recover_script_output(min(deadline, time.monotonic() + .1))
        recovery_pending = self._drain_recovery_completion_readers(deadline)
        with self._lifecycle_condition:
            recorders = tuple(self._retired_recorders)
            contexts = tuple(self._retired_observation_contexts)
        reports = [recorder._join_owned_workers(deadline) for recorder in recorders]
        reports.append({"kind": "completion_recovery_readers",
            "state": "pending" if recovery_pending else "closed"})
        for context in contexts:
            context._observation_start_done.wait(max(0.0, deadline - time.monotonic()))
            completion_pending = context._drain_completion_readers(deadline)
            report = {"kind": "handler_observation_start", "execution_id": context.lease.execution_id,
                      "initialization_pending": not context._observation_start_done.is_set(),
                      "completion_reader_pending": completion_pending}
            if isinstance(context.activity, ActivityRecorder):
                report["recorder"] = context.activity._join_owned_workers(deadline)
            report["state"] = "pending" if self._context_observation_pending(context) else "closed"
            reports.append(report)
        # Both supervisor workers can return to journal I/O, including after
        # a user delivery callback. Keep their original storage until exit.
        service_pending = (
            ("stall_sampler", False if self._stall_supervisor is None
             else self._stall_supervisor._storage_close_pending(deadline)),
            ("settlement", self._settlement_worker_pending(deadline)),
        )
        for name, pending in service_pending:
            reports.append({"kind": "sdk_storage_service", "service": name,
                "state": "pending" if pending else "closed"})
        self._release_completed_thread_slots(deadline=deadline)
        # Includes owners retained before Context creation and after a short
        # child call's original window expires. These are facts, not new work.
        budget_pending = self.kernel._drain_budget_samples(deadline)
        child_pending = False
        if self._child_service is not None:
            self._child_service.close(timeout_seconds=max(.000001, deadline - time.monotonic()))
            child_pending = self._child_service._close_pending()
        reports.append({"kind": "budget_checkpoint_owners",
                        "state": "pending" if budget_pending else "closed"})
        reports.append({"kind": "child_storage_workers",
                        "state": "pending" if child_pending else "closed"})
        script_pending = (self._script_output_recovery is not None
                          and self._script_output_recovery.drain(deadline))
        script_pending = script_pending or self._script_output_discovery_pending
        reports.append({"kind": "script_output_fact_owner",
                        "state": "pending" if script_pending else "closed"})
        with self._lifecycle_condition:
            self._retired_recorders = [recorder for recorder in self._retired_recorders if recorder._owned_workers_alive()]
            self._retired_observation_contexts = [context for context in self._retired_observation_contexts
                if self._context_observation_pending(context)]
            self._observation_cleanup_report = reports
            self._observation_cleanup_pending = (bool(self._retired_recorders or self._retired_observation_contexts)
                or budget_pending or child_pending or script_pending or recovery_pending
                or any(pending for _, pending in service_pending))
            return self._observation_cleanup_pending

    def request_stop(self) -> None:
        """Revoke active handler authority without closing durable storage."""

        self._stop_requested.set()
        self._close_observation_wal_anchor(close_pool=False)
        with self._lifecycle_lock:
            self._stop_event.set()
            wakeup = getattr(self, "_settlement_wakeup", None)
            if wakeup is not None:
                wakeup.set()
            supervisors = tuple(self._process_supervisors.items())
            for execution_id in self._process_registration_events:
                self._revoked_executions.setdefault(
                    execution_id, "runtime_closed"
                )
            with self._thread_lock:
                for authority in self._thread_authorities:
                    authority.clear()
                pending_completion = []
                for authority, gate in self._thread_completion_gates.items():
                    held = gate._is_owned()
                    if not held:
                        try:
                            held = not gate.acquire(blocking=False)
                        finally:
                            if gate._is_owned():
                                gate.release()
                    if held:
                        pending_completion.append((authority, gate))
                executor = self._thread_executor
                child_executor = self._child_thread_executor
                contexts = tuple(self._thread_contexts.values())
        failures = []
        first_error = None
        for generation, supervisor in supervisors:
            try:
                if not supervisor.revoke("runtime_closed"):
                    failures.append((generation, "termination_unconfirmed"))
            except Exception as exc:
                failures.append((generation, f"{type(exc).__name__}: {exc}"))
                if first_error is None:
                    first_error = exc
        if executor is not None:
            # Running Python threads cannot be killed. Their Kernel authority
            # is revoked and the run_once wrapper is woken promptly.
            executor.shutdown(wait=False, cancel_futures=True)
        if child_executor is not None:
            child_executor.shutdown(wait=False, cancel_futures=True)
        for context in contexts:
            try:
                context.close()
            finally:
                self._retain_observation_context(context)
                if isinstance(context.activity, ActivityRecorder):
                    self._retain_observation_workers(context.activity)
        pending_error = (
            _ThreadCompletionHandoffPendingError(pending_completion)
            if pending_completion and (
                getattr(self, "_host_attached", False)
                or getattr(self, "_delivery_activation", None) is not None
            )
            else None
        )
        if failures:
            proc_error = _ProcessCleanupPendingError(f"native process cleanup remains unresolved: {failures!r}")
            if pending_error is not None:
                proc_error._pending_thread_handoff = pending_error
            raise proc_error from first_error
        if pending_error is not None:
            # Only a fully successful independent cleanup can converge this
            # way. Do not retry request_stop or conceal uncertain cleanup.
            raise pending_error

    def _start_services(self) -> None:
        with self._lifecycle_lock:
            if self._closed:
                return
            if self._service_start_state == "starting":
                raise RuntimeError("runtime service startup outcome is unknown")
            if self._services_started:
                return
            # Record the attempt before allocating any service or thread. A
            # failed or interrupted attempt remains non-retryable because a
            # start call can raise after actually launching its worker.
            self._service_start_state = "starting"
            if (self.isolation_mode == "thread" or self._thread_executor is not None) and self.allow_children:
                self._child_thread_executor = ThreadPoolExecutor(max_workers=self._child_capacity,
                    thread_name_prefix="execution-kernel-child")
            if self._child_service is not None:
                self._child_service.start()
            if self._stall_supervisor is not None:
                self._stall_supervisor.start()
            if self._settlement_journal is not None:
                self._settlement_thread = threading.Thread(target=self._settlement_worker_entry,
                    name="execution-kernel-settlement", daemon=True)
                self._settlement_start_attempted = True
                self._settlement_thread.start()
                self._settlement_start_confirmed = True
            self._services_started = True
            self._service_start_state = "running"
        self._ensure_observation_wal_anchor()
        if not (self._closed or self._stop_requested.is_set() or self._stop_event.is_set()):
            journal = getattr(self, "observation_journal", None)
            enable_pool = getattr(journal, "enable_read_pool", None) if journal is not None else None
            if callable(enable_pool):
                enable_pool()

    def _settlement_worker_entry(self) -> None:
        self._settlement_start_entered.set()
        self._settlement_loop()

    @staticmethod
    def _stat_key(path: str | Path | None):
        if not path:
            return None
        p = str(path)
        if p == ":memory:":
            return None
        res = []
        for suffix in ("", "-wal", "-journal"):
            try:
                st = os.stat(p + suffix)
                res.append((st.st_ino, st.st_size, st.st_mtime_ns))
            except OSError:
                res.append(None)
        return tuple(res)

    def _background_settlement_poll_stamp(self):
        kernel = getattr(self, "kernel", None)
        if kernel is None or getattr(kernel, "_connection_closed", True):
            return None
        lock = getattr(kernel, "_lock", None)
        if lock is None or not lock.acquire(blocking=False):
            return None
        try:
            conn = getattr(kernel, "_connection", None)
            if conn is None or getattr(kernel, "_connection_closed", False) or conn.in_transaction:
                return None
            try:
                if hasattr(kernel, "_internal_maintenance_access"):
                    with kernel._internal_maintenance_access(conn):
                        dv = conn.execute("PRAGMA data_version").fetchone()[0]
                else:
                    dv = conn.execute("PRAGMA data_version").fetchone()[0]
            except Exception:
                return None
            k_stamp = (getattr(kernel, "_tx_seq", None), dv, self._stat_key(getattr(kernel, "db_path", None)))
        finally:
            lock.release()
        sj = getattr(self, "_settlement_journal", None)
        s_stamp = None if sj is None else (getattr(sj, "_write_seq", 0), self._stat_key(getattr(sj, "path", None)))
        da = getattr(self, "_delivery_activation", None)
        dj = None if da is None else getattr(da, "_journal", None)
        d_stamp = None if dj is None else (getattr(dj, "_write_seq", 0), self._stat_key(getattr(dj, "path", None)))
        return (k_stamp, s_stamp, d_stamp)

    def _settlement_loop(self) -> None:
        last_clean_stamp = None
        last_scan_mono = 0.0
        while True:
            if self._stop_event.is_set():
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.clear()
                # An active caller may still publish a late owner after stop.
                # Keep this already-owned daemon available until that transfer
                # and any resulting handoff have actually finished.
                self._retry_late_thread_handoffs()
                self._release_completed_thread_slots(suppress_interruption=True)
                with self._lifecycle_condition:
                    active = self._active_runs
                with self._thread_lock:
                    owner_cleanup_pending = bool(
                        self._delivery_activation is not None and self._completion_owner_cleanup
                    )
                if not active and not self._late_thread_pending() and not owner_cleanup_pending:
                    return
                if wakeup is not None:
                    wakeup.wait(.005)
                else:
                    threading.Event().wait(.005)
                continue
            wakeup = getattr(self, "_settlement_wakeup", None)
            woken = False if wakeup is None else wakeup.is_set()
            if wakeup is not None:
                wakeup.clear()
            self._release_completed_thread_slots(suppress_interruption=True)
            reports: tuple[dict[str, Any], ...] = ()
            had_error = False
            with self._settlement_inflight_lock:
                inflight_snapshot = tuple(self._settlement_inflight)
                foreground_snapshot = tuple(getattr(self, "_foreground_outcome_active", ()))
                parent_owner_keys = tuple(getattr(self, "_pending_parent_budget_owners", ()))
                closing_deadlines = getattr(self, "_closing_recorder_deadlines", None)
                if closing_deadlines:
                    now = time.monotonic()
                    closing_snapshot = tuple(key for key, dl in closing_deadlines.items() if dl > now)
                else:
                    closing_snapshot = ()
            has_inflight = bool(inflight_snapshot)
            if inflight_snapshot or foreground_snapshot or closing_snapshot:
                inflight_set = set(inflight_snapshot) | set(foreground_snapshot) | set(closing_snapshot)
                with self._diagnostic_pending_lock:
                    non_inflight_diag = any(
                        (ident['execution_id'], ident['attempt'], ident['fence']) not in inflight_set
                        for ident, _, _ in self._diagnostic_pending.values()
                    )
                    token_gens = getattr(self, "_lifecycle_token_generations", {})
                    non_inflight_finished = any(
                        token_gens.get(tok) not in inflight_set
                        for tok in self._lifecycle_finished
                    )
                    diag_blocked = (
                        self._diagnostic_pending_overflow
                        or bool(self._diagnostic_failed_executions)
                        or bool(getattr(self, "_diagnostic_unknown_handoffs", None))
                    )
                pending_mgr = getattr(self, "_pending_settlements", None)
                non_inflight_unpersisted = (
                    self._late_thread_pending()
                    or any(key not in inflight_set for key in parent_owner_keys)
                    or (
                        pending_mgr is not None
                        and any(entry.key not in inflight_set for entry in pending_mgr.entries(pending_mgr.capacity))
                    )
                )
                if ((not woken or bool(foreground_snapshot))
                        and not self._stop_event.is_set()
                        and not non_inflight_diag
                        and not non_inflight_finished
                        and not diag_blocked
                        and not non_inflight_unpersisted
                        and not self._recovery_completion_readers
                        and self._script_output_recovery is None):
                    if wakeup is not None:
                        wakeup.wait(.05)
                    else:
                        self._stop_event.wait(.05)
                    continue
            skip_clean = False
            if (not woken
                    and last_clean_stamp is not None
                    and time.monotonic() - last_scan_mono < 1.0
                    and self._script_output_recovery is None
                    and not self._unpersisted_settlement_facts()
                    and not self._diagnostic_close_pending()
                    and not getattr(self, "_diagnostic_pending", None)
                    and not getattr(self, "_diagnostic_unknown_handoffs", None)
                    and not getattr(self, "_pending_parent_budget_owners", None)
                    and not self._recovery_completion_readers):
                if not has_inflight:
                    cur_stamp = self._background_settlement_poll_stamp()
                    if cur_stamp is not None and cur_stamp == last_clean_stamp:
                        skip_clean = True
            if not skip_clean:
                stamp_before = self._background_settlement_poll_stamp()
                late_seen_before = set(self._late_thread_fact_keys)
                try:
                    self._retry_late_thread_handoffs()
                    self._retry_diagnostic_notes(
                        time.monotonic() + .1,
                        batch_delivery=self._can_batch_lifecycle_notes(),
                        _poll_stamp=stamp_before,
                    )
                    reports = self.recover_completions(timeout_seconds=self._settlement_recovery_timeout_seconds,
                        max_record_bytes=self._settlement_recovery_max_record_bytes,
                        _exclude_inflight=True)
                    for report in reports:
                        if report.get('error') or report.get('state') in ('unknown', 'error', 'unpersisted'):
                            self._settlement_recovery_diagnostic = {
                                'state': report.get('state'),
                                'execution_id': (report.get('execution_id') or '')[:1024] or None,
                                'error': str(report.get('error') or 'recovery outcome unknown')[:1024],
                                'required_bytes': report.get('required_bytes'), 'observed_at': time.time()}
                except Exception as exc:
                    had_error = True
                    last_clean_stamp = None
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
                    self._settlement_recovery_diagnostic = {'state': 'unknown', 'execution_id': None,
                        'error': self._settlement_error[:1024], 'required_bytes': None, 'observed_at': time.time()}
            if not self._stop_event.is_set():
                actionable_reports = any(
                    (
                        report.get("error")
                        or report.get("state") not in ("reconciled", "pending")
                        or (report.get("state") == "pending" and report.get("reason") != "committed_authority_unavailable")
                    )
                    and not (
                        report.get("state") == "unknown"
                        and report.get("error") == "late thread completion authority is unconfirmed"
                        and (report.get("execution_id"), report.get("attempt"), report.get("fence")) in late_seen_before
                    )
                    for report in reports
                )
                idle = (
                    not had_error
                    and not actionable_reports
                    and not self._unpersisted_settlement_facts()
                    and not self._diagnostic_close_pending()
                    and not getattr(self, "_diagnostic_pending", None)
                    and self._active_runs == 0
                )
                if not skip_clean:
                    with self._settlement_inflight_lock:
                        has_inflight_after = bool(self._settlement_inflight)
                    if (not had_error
                            and not actionable_reports
                            and not has_inflight_after
                            and not getattr(self, "_last_delivery_page_truncated", True)
                            and getattr(self, "_last_round_robin_empty", False)
                            and not getattr(self, "_last_pending_settlement_receipt", True)
                            and not getattr(self, "_last_diag_incomplete", False)
                            and not self._unpersisted_settlement_facts()
                            and not self._diagnostic_close_pending()
                            and not getattr(self, "_diagnostic_pending", None)
                            and not getattr(self, "_diagnostic_unknown_handoffs", None)
                            and not getattr(self, "_pending_parent_budget_owners", None)
                            and not self._recovery_completion_readers
                            and self._script_output_recovery is None
                            and stamp_before is not None):
                        stamp_after = self._background_settlement_poll_stamp()
                        if stamp_after == stamp_before:
                            last_clean_stamp = stamp_after
                            last_scan_mono = time.monotonic()
                        else:
                            last_clean_stamp = None
                    else:
                        last_clean_stamp = None
                wait_seconds = 1.0 if idle else .25
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.wait(wait_seconds)
                else:
                    self._stop_event.wait(wait_seconds)

    @property
    def settlement_recovery_diagnostic(self) -> dict[str, Any] | None:
        """Last bounded background diagnostic; its timestamp marks a past observation."""
        value = self._settlement_recovery_diagnostic
        return None if value is None else dict(value)

    def _recover_script_output(self, deadline: float) -> None:
        """Publish retained artifact facts without affecting business results."""
        if self._script_output_recovery is None or time.monotonic() >= deadline:
            return
        try:
            receipt = self._script_output_recovery.recover(deadline)
            self._script_output_discovery_pending = receipt.get("discovery_pending", False)
        except Exception as exc:
            self._script_output_discovery_pending = True
            self._observation_error = f"{type(exc).__name__}: {exc}"

    def _persist_pending_settlements(self, deadline: float, *, limit: int = 50) -> list[dict[str, Any]]:
        """Transfer original local facts to the journal, without running work."""
        reports: list[dict[str, Any]] = []
        if self._settlement_journal is None:
            return reports
        for entry in self._pending_settlements.entries(limit):
            payload = entry.payload
            original = payload if set(payload) == {"kind", "outcome"} else ExecutionResultV2.from_dict(payload)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return reports
                step_timeout = min(1.0, remaining) if os.name == "nt" else min(0.1, remaining)
                try:
                    self._settlement_journal.record(entry.lease, original, evidence=entry.evidence,
                        timeout_seconds=step_timeout)
                    self._pending_settlements.persisted(entry.key, expected=entry)
                    reports.append({**entry.identity, "state": "persisted"})
                    break
                except SettlementBusyError as exc:
                    if deadline - time.monotonic() > 0.05:
                        time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
                        continue
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
                    reports.append({**entry.identity, "state": "unpersisted", "error": self._settlement_error})
                    return reports
                except Exception as exc:
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
                    reports.append({**entry.identity, "state": "unpersisted", "error": self._settlement_error})
                    return reports
        return reports

    def _late_thread_pending(self) -> bool:
        with self._late_thread_lock:
            return bool(self._late_thread_owners)

    def _retry_late_thread_handoffs(self, *, deadline: float | None = None) -> None:
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                return
            with self._late_thread_lock:
                owners = tuple(self._late_thread_owners.values())
            if not owners:
                return
            waited = False
            for owner in owners:
                if deadline is not None and time.monotonic() >= deadline:
                    return
                idle_event = owner.get('idle_event')
                if owner.get('processing') and idle_event is not None:
                    wait_timeout = 2.0 if deadline is None else max(0.0, min(2.0, deadline - time.monotonic()))
                    idle_event.wait(wait_timeout)
                    waited = True
                retry = owner.get('retry')
                if retry is not None:
                    retry()
            if not waited:
                return

    @staticmethod
    def _received_budget_checkpoints(evidence):
        checkpoint = evidence.get("budget_checkpoint")
        if type(checkpoint) is not dict:
            return ()
        items = ((checkpoint,) if "state" in checkpoint else
                 (checkpoint.get("parent"), checkpoint.get("supervisor")))
        return tuple(item for item in items if type(item) is dict
            and item.get("state") == "unknown" and item.get("captured_envelope") is not None)

    @staticmethod
    def _has_uncaptured_budget_checkpoint(evidence):
        checkpoint = evidence.get("budget_checkpoint")
        if type(checkpoint) is not dict:
            return False
        items = ((checkpoint,) if "state" in checkpoint else
                 (checkpoint.get("parent"), checkpoint.get("supervisor")))
        return any(type(item) is dict and item.get("state") == "unknown"
                   and item.get("captured_envelope") is None for item in items)

    def _finish_received_budget_checkpoints(self, record, deadline: float) -> None:
        """Publish received facts before resolving their durable obligation."""
        for checkpoint in self._received_budget_checkpoints(record["evidence"]):
            token = checkpoint.get("token")
            if type(token) is not str or not token.strip():
                raise ValueError("received budget checkpoint lacks its exact token")
            envelope = BudgetEnvelope.from_dict(checkpoint["captured_envelope"])
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("received budget checkpoint recovery window elapsed")
            self.kernel._finish_received_budget_sample(token, record["identity"]["execution_id"],
                envelope, timeout_seconds=remaining)

    def _retain_late_parent_budget(self, record, deadline: float):
        """Persist the exact pre-armed owner's captured input before replay."""
        lock = getattr(self, "_settlement_inflight_lock", None)
        pending = getattr(self, "_pending_parent_budget_owners", None)
        if lock is None or pending is None:
            return record
        identity = record['identity']
        key = (identity['execution_id'], identity['attempt'], identity['fence'])
        with lock:
            binding = pending.get(key)
        if binding is None:
            return record
        owner, lease, token = binding
        checkpoint = (record['evidence'].get('budget_checkpoint') or {}).get('parent')
        if (record.get('lease') != lease.to_dict() or type(checkpoint) is not dict
                or checkpoint.get('reason') != 'owner_admission_busy'
                or checkpoint.get('token') != token or checkpoint.get('captured_envelope') is not None
                or owner.kernel is not self.kernel or owner.execution_id != key[0] or owner._lease is not lease):
            return record
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not owner._lock.acquire(timeout=remaining):
            return record
        try:
            fact = owner._captured_fact
            if fact is None or fact[0] != token:
                return record
            if not ((owner._pending is not None and owner._pending == fact)
                    or (owner._pending is None and owner._published_token == token)):
                return record
            captured = fact[1]
            if not isinstance(captured, BudgetEnvelope):
                return record
            evidence = dict(record['evidence'])
            checkpoints = dict(evidence['budget_checkpoint'])
            checkpoints['parent'] = {**checkpoint, 'captured_envelope': captured.to_dict(),
                                     'owned_transient': True}
            evidence['budget_checkpoint'] = checkpoints
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return record
            # This CAS persists the original input first. Recovery may then
            # ACK it or safely resume it after a process restart.
            record = self._settlement_journal.settle(record, record['state'], evidence,
                                                       timeout_seconds=remaining)
        finally:
            owner._lock.release()
        with lock:
            if pending.get(key) is binding:
                del pending[key]
        return record

    def _unpersisted_settlement_facts(self) -> bool:
        with self._settlement_inflight_lock:
            parent_handoffs = bool(self._pending_parent_budget_owners)
        return parent_handoffs or bool(self._pending_settlements.identities()) or self._late_thread_pending()

    def _persist_parent_budget_handoffs(self, deadline: float) -> None:
        # Close fences business completion. It can still attach a retained
        # sample to the original receipt so a later Runtime can recover it.
        with self._settlement_inflight_lock:
            bindings = tuple(self._pending_parent_budget_owners.items())
        if not bindings:
            return
        if not self._settlement_lock.acquire(timeout=max(0., deadline - time.monotonic())):
            return
        try:
            for key, binding in bindings:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    record = self._settlement_journal._checkpoint_handoff_record(
                        key, timeout_seconds=min(1.0, remaining) if os.name == "nt" else min(.1, remaining),
                        max_bytes=self._settlement_recovery_max_record_bytes)
                    if record is None:
                        continue
                    parent = (record['evidence'].get('budget_checkpoint') or {}).get('parent') or {}
                    if record['state'] != 'pending' or parent.get('captured_envelope') is not None:
                        with self._settlement_inflight_lock:
                            if self._pending_parent_budget_owners.get(key) is binding:
                                del self._pending_parent_budget_owners[key]
                    else:
                        self._retain_late_parent_budget(record, min(deadline, time.monotonic() + (1.0 if os.name == "nt" else .1)))
                except Exception as error:
                    self._settlement_error = f"{type(error).__name__}: {error}"
        finally:
            self._settlement_lock.release()

    def _effect_recovery_receipt_binding(self, record):
        receipt_id = record["evidence"].get("effect_recovery_receipt_id")
        if type(receipt_id) is not str or len(receipt_id) != 32:
            return None
        return {"receipt_id": receipt_id, "source_id": self._settlement_journal.source_id,
                "path": self._settlement_journal.path}

    def _has_pending_committed_settlement_receipt(self, timeout_seconds: float) -> bool:
        readonly = getattr(self.kernel, "_readonly_connection", None)
        if not callable(readonly):
            return True
        try:
            with readonly(min(.05, max(.001, timeout_seconds))) as connection:
                row = connection.execute(
                    "SELECT 1 FROM kernel_lifecycle_outbox WHERE phase=? AND delivered=0 LIMIT 1",
                    (_COMMITTED_SETTLEMENT_PHASE,),
                ).fetchone()
                return row is not None
        except Exception as exc:
            if isinstance(exc, sqlite3.ProgrammingError):
                return False
            if self._storage_contention(exc) or isinstance(exc, TimeoutError):
                return False
            return True

    def recover_completions(self, *, limit: int = 50, timeout_seconds: float = .5,
                            max_record_bytes: int = 256 * 1024,
                            _exclude_inflight: bool = False) -> tuple[dict[str, Any], ...]:
        """Retry result CAS operations; hosts may raise the bounded read budget for large receipts."""
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("limit must be an integer between 1 and 50")
        if type(max_record_bytes) is not int or not 1 <= max_record_bytes < (1 << 63):
            raise ValueError("max_record_bytes must be a positive bounded integer")
        duration = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        if self._settlement_journal is None:
            return ({"state": "unknown", "error": self._settlement_error},)
        deadline = time.monotonic() + duration
        if not self._settlement_lock.acquire(timeout=min(.3, duration)):
            return ({"state": "pending", "error": "completion recovery busy"},)
        reports = []
        try:
            # The lifecycle receiver can recover a terminal CAS whose
            # independent settlement receipt never reached its journal.
            pending_receipt = self._has_pending_committed_settlement_receipt(duration)
            self._last_pending_settlement_receipt = pending_receipt
            if pending_receipt:
                self._retry_diagnostic_notes(
                    min(deadline, time.monotonic() + duration / 4),
                    batch_delivery=self._can_batch_lifecycle_notes(),
                )
            self._last_delivery_page_truncated = False
            if self._delivery_reconciler is not None:
                reconciler = self._delivery_reconciler
                can_skip_delivery_scan = (
                    _exclude_inflight
                    and self._delivery_cursor is None
                    and type(self.kernel) is SQLiteKernel
                    and type(reconciler) is CompletionDeliveryReconciler
                    and "scan" not in vars(reconciler)
                    and CompletionDeliveryReconciler.scan is _BASE_CDR_SCAN
                )
                pre_stamp = self._background_settlement_poll_stamp() if _exclude_inflight else None
                if not (
                    can_skip_delivery_scan
                    and pre_stamp is not None
                    and pre_stamp[0] is not None
                    and pre_stamp[2] is not None
                    and getattr(self, "_last_clean_delivery_stamp", None) == (pre_stamp[0], pre_stamp[2])
                ):
                    try:
                        page_limit = min(limit, 32)
                        prev_cursor = self._delivery_cursor
                        page = reconciler.scan(deadline_at=deadline,
                            cursor=prev_cursor, limit=page_limit)
                        self._delivery_cursor = page['cursor']
                        if (
                            prev_cursor is not None
                            and not page['items']
                            and page['cursor'] is None
                            and time.monotonic() < deadline
                        ):
                            page = reconciler.scan(deadline_at=deadline,
                                cursor=None, limit=page_limit)
                            self._delivery_cursor = page['cursor']
                        self._last_delivery_page_truncated = len(page['items']) >= page_limit or bool(page.get('retained_owner_count'))
                        reports.extend(page['items'])
                        if (
                            prev_cursor is None
                            and page['cursor'] is None
                            and not self._last_delivery_page_truncated
                            and all(item.get('state') == 'reconciled' for item in page['items'])
                        ):
                            post_stamp = self._background_settlement_poll_stamp()
                            if (
                                pre_stamp is not None
                                and post_stamp is not None
                                and post_stamp[0] == pre_stamp[0]
                                and post_stamp[2] is not None
                            ):
                                self._last_clean_delivery_stamp = (post_stamp[0], post_stamp[2])
                            else:
                                self._last_clean_delivery_stamp = None
                        else:
                            self._last_clean_delivery_stamp = None
                    except Exception as error:
                        self._last_clean_delivery_stamp = None
                        self._last_delivery_page_truncated = True
                        reports.append({'state': 'unknown', 'error': f'{type(error).__name__}: {error}'})
            reports.extend(self._reconcile_recorded_handoffs(deadline, limit=limit, max_record_bytes=max_record_bytes))
            reports.extend(self._persist_pending_settlements(deadline, limit=limit))
            self._drain_recovery_completion_readers(deadline)
            self._recover_script_output(min(deadline, time.monotonic() + .025))
            if time.monotonic() >= deadline:
                self._last_round_robin_empty = False
                return tuple(reports)
            seen = set()
            rr_found = False
            has_non_late_rr = False
            has_new_late_fact = False
            for _ in range(limit):
                remaining = deadline - time.monotonic()
                if remaining <= 0 or self._closed:
                    rr_found = True
                    has_non_late_rr = True
                    break
                try:
                    exclude_set = set(seen)
                    if _exclude_inflight:
                        with self._settlement_inflight_lock:
                            if self._settlement_inflight:
                                exclude_set.update(self._settlement_inflight)
                    exclude_keys = tuple(exclude_set)
                    if (exclude_keys
                            and type(self._settlement_journal) is SettlementJournal
                            and SettlementJournal.next_pending_round_robin is _BASE_SETTLE_NEXT_RR
                            and "next_pending_round_robin" not in vars(self._settlement_journal)):
                        record = self._settlement_journal.next_pending_round_robin(
                            timeout_seconds=remaining, max_record_bytes=max_record_bytes,
                            _exclude_keys=exclude_keys)
                    else:
                        record = self._settlement_journal.next_pending_round_robin(
                            timeout_seconds=remaining, max_record_bytes=max_record_bytes)
                except SettlementBusyError as error:
                    rr_found = True
                    has_non_late_rr = True
                    reports.append({"state": "pending", "error": str(error)})
                    break
                if record is None:
                    break
                rr_found = True
                identity = record.get("identity")
                if identity is not None:
                    key = (identity["execution_id"], identity["attempt"], identity["fence"])
                    if key in seen:
                        break
                    seen.add(key)
                if record.get("oversized"):
                    has_non_late_rr = True
                    reports.append({**({} if identity is None else identity), "state": "pending",
                                    "required_bytes": record['required_bytes'],
                                    "error": "settlement recovery record exceeds bounded read limit"})
                    continue
                key = (identity["execution_id"], identity["attempt"], identity["fence"])
                with self._settlement_inflight_lock:
                    if key in self._settlement_inflight:
                        has_non_late_rr = True
                        continue
                if not (record.get("deferred") is not None and record["deferred"].get("kind") == "late_thread_fact"):
                    has_non_late_rr = True
                elif key not in self._late_thread_fact_keys:
                    has_new_late_fact = True
                # Explicitly budgeted large receipts may need the caller's
                # remaining window for the actual Kernel CAS and journal write.
                operation_deadline = (deadline if max_record_bytes > 256 * 1024
                                      else min(deadline, time.monotonic() + .1))

                def operation_timeout():
                    remaining = operation_deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("completion recovery operation window elapsed")
                    # Subtracting large clock anchors can round above the
                    # literal cap; never forward more than that original cap.
                    return min(timeout_seconds if max_record_bytes > 256 * 1024 else .1, remaining)

                received_checkpoints_finished = False
                confirmed = False
                witnessed_revision = None
                try:
                    lease = ExecutionLease.from_dict(record["lease"])
                    if (record["deferred"] is not None
                            and record["deferred"].get("kind") == "late_thread_fact"):
                        # This is a factual observation after the foreground
                        # relinquished authority. It cannot authorize a CAS or
                        # a received budget checkpoint on recovery.
                        self._late_thread_fact_keys.add(key)
                        reports.append({**identity, "state": "unknown",
                                        "error": "late thread completion authority is unconfirmed"})
                        continue
                    record = self._retain_late_parent_budget(record, operation_deadline)
                    try:
                        self._finish_received_budget_checkpoints(record, operation_deadline)
                        received_checkpoints_finished = True
                    except CASConflictError as ckpt_exc:
                        if "no matching acknowledgement receipt" not in str(ckpt_exc):
                            raise
                        with self.kernel._control_lock(operation_timeout()):
                            existing_snap = self.kernel.get(lease.execution_id)
                        if existing_snap is None or not (
                            existing_snap.state in {"succeeded", "failed", "timed_out", "cancelled", "dead"}
                            or (existing_snap.attempt, existing_snap.fence) > (lease.attempt, lease.fence)
                        ):
                            raise
                        received_checkpoints_finished = True
                    deferred_kind = None if record["deferred"] is None else record["deferred"].get("kind")
                    if deferred_kind != "recovery_required" and self._has_uncaptured_budget_checkpoint(record["evidence"]):
                        reports.append({**identity, "state": "pending", "error": "budget checkpoint has no captured sample"})
                        continue
                    if (record["deferred"] is not None
                            and record["deferred"]["kind"] in {
                                "script_output_recovery", "budget_checkpoint_recovery"}):
                        # Revoked execution has only a factual cleanup receipt.
                        # Its immutable winning business state is never touched.
                        self._settlement_journal.settle(record, "recorded", record["evidence"],
                            timeout_seconds=operation_timeout())
                        reports.append({**identity, "state": "recorded", "kind": record["deferred"]["kind"]})
                        continue
                    with self._bounded_lifecycle(operation_timeout()):
                        if record["deferred"] is not None:
                            original = record["deferred"]
                            with self.kernel._control_lock(operation_timeout()):
                                completed = self.kernel.get(lease.execution_id)
                            if (completed.attempt, completed.fence) != (lease.attempt, lease.fence):
                                if original["kind"] == "completion_time_unknown":
                                    # Legacy diagnostics cannot attest that a
                                    # later generation consumed this fact.
                                    reports.append({**identity, 'state': 'unknown',
                                        'error': 'original completion authority is unconfirmed'})
                                    continue
                                raise StaleFenceError("deferred recovery belongs to an old attempt")
                            if original["kind"] == "completion_time_unknown":
                                if completed.state == 'cancelled':
                                    self._settlement_journal.settle(record, 'superseded',
                                        {**record['evidence'], 'execution_state': completed.state,
                                         'execution_revision': completed.revision},
                                        timeout_seconds=operation_timeout())
                                    reports.append({**identity, 'state': 'superseded',
                                                    'execution_state': completed.state})
                                    continue
                                resolved = record["evidence"].get("resolved_result")
                                retained_budget = record["evidence"].get("budget_envelope")
                                # A legacy journal observation and its derived
                                # resolved_result do not authenticate a process
                                # cleanup decision or handler return authority.
                                # Only reconcile an already committed exact
                                # supervisor decision; never promote the record.
                                candidate = (None if resolved is None else ExecutionResultV2.from_dict(resolved))
                                if candidate is None and completed.result is not None:
                                    candidate = completed.result
                                if candidate is not None and retained_budget is not None:
                                    result = candidate
                                    if self.kernel._is_committed_supervisor_result(
                                            lease, result, timeout_seconds=operation_timeout(),
                                            max_record_bytes=max_record_bytes,
                                            expected_budget=BudgetEnvelope.from_dict(retained_budget),
                                            require_host_decision=True):
                                        self._settlement_journal.settle(record, 'recorded',
                                            {**record['evidence'], 'result_id': result.result_id,
                                             'reconciled': 'exact_committed_supervisor_result'},
                                            timeout_seconds=operation_timeout())
                                        self._resolve_diagnostic_handoff(lease)
                                        reports.append({**identity, 'state': 'recorded',
                                                        'result_id': result.result_id})
                                        continue
                                original_outcome = original.get("outcome")
                                if (
                                    getattr(self, "_delivery_activation", None) is None
                                    and isinstance(original_outcome, dict)
                                    and original_outcome.get("kind") == "error"
                                    and original_outcome.get("code") == "budget_clock_unknown"
                                    and original_outcome.get("control_error") is True
                                    and isinstance(original_outcome.get("completion_clock_proof"), dict)
                                    and self.kernel._has_live_retained_unknown_budget_wrap(lease, original_outcome) is True
                                ):
                                    if resolved is None and completed.state == "running":
                                        proof = original_outcome["completion_clock_proof"]
                                        completed_at, captured = self.kernel._resolve_live_unknown_budget_wrap_clock(
                                            lease, proof, timeout_seconds=operation_timeout())
                                        completion_budget = replace(captured,
                                            checkpoint=replace(captured.checkpoint, wall_at=completed_at))
                                        retained = original_outcome.get("budget_envelope")
                                        outcome = _budget_outcome(
                                            {
                                                **original_outcome,
                                                "completed_at": completed_at,
                                                "completion_time_known": True,
                                                "budget_envelope": completion_budget.to_dict(),
                                            },
                                            None if retained is None else BudgetEnvelope.from_dict(retained),
                                            {"started_at": completed.started_at, "budget_envelope": proof["budget_envelope"]},
                                        )
                                        result = self._outcome_result(completed.command, lease, completed.started_at, outcome)
                                        record = self._settlement_journal.settle(
                                            record,
                                            "pending",
                                            {
                                                **record["evidence"],
                                                "resolved_result": result.to_dict(),
                                                "budget_envelope": outcome["budget_envelope"],
                                            },
                                            timeout_seconds=operation_timeout(),
                                        )
                                        resolved = record["evidence"]["resolved_result"]
                                        retained_budget = record["evidence"].get("budget_envelope")
                                    if resolved is not None and retained_budget is not None:
                                        result = ExecutionResultV2.from_dict(resolved)
                                        completed = self.kernel._complete_retained_unknown_budget_wrap(
                                            lease,
                                            result,
                                            original_outcome,
                                            budget_envelope=BudgetEnvelope.from_dict(retained_budget),
                                            timeout_seconds=operation_timeout(),
                                        )
                                        state = "recovery_required" if completed.state == "recovery_required" else "recorded"
                                        evidence = {
                                            **record["evidence"],
                                            "execution_state": completed.state,
                                            "execution_revision": completed.revision,
                                            "result_id": result.result_id,
                                        }
                                        self._settlement_journal.settle(record, state, evidence, timeout_seconds=operation_timeout())
                                        reports.append({**identity, "state": state, **evidence})
                                        continue
                                reports.append({**identity, 'state': 'unknown',
                                                'error': 'original completion authority is unconfirmed'})
                                continue
                            elif original["kind"] != "recovery_required":
                                raise ValueError("unknown deferred completion kind")
                            else:
                                effect_id = original["outcome"]["effect_id"]
                                binding = self._effect_recovery_receipt_binding(record)
                                if completed.state == "recovery_required":
                                    if binding is None or not self.kernel._committed_effect_recovery(
                                            lease, effect_id, binding, timeout_seconds=operation_timeout()):
                                        reports.append({**identity, 'state': 'unknown',
                                            'error': 'original effect recovery authority is unconfirmed'})
                                        continue
                                    witnessed_revision = lease.revision + 1
                                else:
                                    if binding is None:
                                        record = self._settlement_journal.settle(record, record["state"],
                                            {**record["evidence"], "effect_recovery_receipt_id": uuid.uuid4().hex},
                                            timeout_seconds=operation_timeout())
                                        binding = self._effect_recovery_receipt_binding(record)
                                        # The durable binding is a separate storage write.
                                        # Give the Kernel its existing per-operation window,
                                        # still bounded by this recovery pass's deadline.
                                        if max_record_bytes <= 256 * 1024:
                                            operation_deadline = min(deadline, time.monotonic() + .1)
                                    completed = self.kernel._require_effect_recovery(lease, effect_id,
                                        timeout_seconds=operation_timeout(), settlement=True,
                                        settlement_receipt=binding)
                                result = None
                        else:
                            result = ExecutionResultV2.from_dict(record["result"])
                            retained_budget = record["evidence"].get("budget_envelope")
                            confirmed = record['evidence'].get('supervisor_completion') == {
                                'cleanup': 'confirmed', 'source': 'runtime_supervisor_reaped',
                                'result': 'accepted'}
                            not_invoked = record['evidence'].get('supervisor_not_invoked') == {
                                'source': 'runtime_pre_spawn', 'process_creation': 'not_invoked'}
                            pending_native = record['evidence'].get('supervisor_completion_pending_checkpoint') == {
                                'cleanup': 'confirmed', 'source': 'runtime_supervisor_reaped',
                                'result': 'captured'}
                            confirmed = confirmed or (pending_native and bool(
                                self._received_budget_checkpoints(record['evidence'])))
                            completed = self.kernel._complete_sdk_result(lease, result,
                                budget_envelope=(None if retained_budget is None else
                                    BudgetEnvelope.from_dict(retained_budget)),
                                timeout_seconds=operation_timeout(), settlement=True,
                                supervisor_cleanup_confirmed=confirmed,
                                supervisor_not_invoked=not_invoked,
                                supervisor_registration_uncertain=not_invoked and record['evidence'].get('supervisor_registration_uncertain') is True)
                            confirmed = confirmed or not_invoked
                    state = "recovery_required" if completed.state == "recovery_required" else "recorded"
                    evidence = {**record["evidence"], "execution_state": completed.state,
                        "execution_revision": completed.revision if witnessed_revision is None else witnessed_revision}
                    if result is not None:
                        evidence["result_id"] = result.result_id
                    if max_record_bytes <= 256 * 1024:
                        operation_deadline = min(deadline, time.monotonic() + .1)
                    self._settlement_journal.settle(record, state, evidence, timeout_seconds=operation_timeout())
                    if state == "recorded" and result is not None and confirmed:
                        self._resolve_diagnostic_handoff(lease)
                    reports.append({**identity, "state": state, **evidence})
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"
                    if isinstance(exc, LegacySettlementAuthorityUnknown):
                        # Preserve the original obligation for independent
                        # reconciliation; it cannot authorize this generation.
                        reports.append({**identity, 'state': 'unknown', 'error': error})
                        continue
                    if (type(record.get('deferred')) is dict and
                            record['deferred'].get('kind') == 'completion_time_unknown'):
                        reports.append({**identity, 'state': 'pending' if (
                            self._storage_contention(exc) or isinstance(exc, TimeoutError)) else 'unknown',
                            'error': error})
                        continue
                    committed_candidate = record['result']
                    if (committed_candidate is None and type(record.get('deferred')) is dict
                            and record['deferred'].get('kind') == 'completion_time_unknown'):
                        committed_candidate = record['evidence'].get('resolved_result')
                    if (isinstance(exc, (StaleFenceError, InvalidStateTransitionError))
                            and committed_candidate is not None
                            and (record['evidence'].get('supervisor_completion') == {
                                'cleanup': 'confirmed', 'source': 'runtime_supervisor_reaped', 'result': 'accepted'}
                                or record['evidence'].get('supervisor_not_invoked') == {
                                    'source': 'runtime_pre_spawn', 'process_creation': 'not_invoked'}
                                or (record['evidence'].get('supervisor_completion_pending_checkpoint') == {
                                    'cleanup': 'confirmed', 'source': 'runtime_supervisor_reaped', 'result': 'captured'}
                                    and received_checkpoints_finished
                                    and bool(self._received_budget_checkpoints(record['evidence']))))):
                        try:
                            original_result = ExecutionResultV2.from_dict(committed_candidate)
                            if max_record_bytes <= 256 * 1024:
                                operation_deadline = min(deadline, time.monotonic() + .1)
                            accepted = self.kernel._is_committed_supervisor_result(
                                lease, original_result, timeout_seconds=operation_timeout(),
                                max_record_bytes=max_record_bytes)
                            if accepted:
                                if max_record_bytes <= 256 * 1024:
                                    operation_deadline = min(deadline, time.monotonic() + .1)
                                self._settlement_journal.settle(record, 'recorded',
                                    {**record['evidence'], 'result_id': original_result.result_id,
                                     'reconciled': 'exact_committed_supervisor_result'},
                                    timeout_seconds=operation_timeout())
                                self._resolve_diagnostic_handoff(lease)
                                reports.append({**identity, 'state': 'recorded',
                                                'result_id': original_result.result_id})
                                continue
                        except Exception as proof_error:
                            if (self._storage_contention(proof_error) or
                                    isinstance(proof_error, (TimeoutError, SettlementConflictError))):
                                reports.append({**identity, 'state': 'pending',
                                                'error': f'{type(proof_error).__name__}: {proof_error}'})
                                continue
                            raise
                    if isinstance(exc, SettlementConflictError):
                        # Another maintainer owns the newer durable revision.
                        # Do not overwrite it or publish our uncommitted result.
                        reports.append({**identity, "state": "pending", "error": error})
                        continue
                    if isinstance(exc, BudgetClockUnknownError):
                        reports.append({**identity, "state": "pending", "error": error})
                        continue
                    if self._storage_contention(exc) or isinstance(exc, TimeoutError):
                        reports.append({**identity, "state": "pending", "error": error})
                        break
                    state = "superseded" if isinstance(exc, (StaleFenceError,
                        InvalidStateTransitionError, ResultConflictError)) else "error"
                    try:
                        if max_record_bytes <= 256 * 1024:
                            operation_deadline = min(deadline, time.monotonic() + .1)
                        self._settlement_journal.settle(record, state,
                            {**record["evidence"], "error": error}, timeout_seconds=operation_timeout())
                    except Exception as archive_error:
                        if (self._storage_contention(archive_error)
                                or isinstance(archive_error, (TimeoutError, SettlementConflictError))):
                            # The business rejection is final, but archiving it
                            # still owns a pending durable receipt. Do not renew
                            # its deadline or report an uncommitted transition.
                            reports.append({**identity, "state": "pending", "error": error,
                                "archive_error": f"{type(archive_error).__name__}: {archive_error}"})
                            break
                        raise archive_error from exc
                    reports.append({**identity, "state": state, "error": error})
            self._last_round_robin_empty = (not rr_found) or (not has_non_late_rr and not has_new_late_fact)
            return tuple(reports)
        finally:
            self._settlement_lock.release()

    def _diagnostic_note(self, identity, phase: str, evidence: dict[str, Any], *,
                         timeout_seconds: float = .1,
                         _mark_producer_finished: str | None = None) -> bool:
        """Retain diagnostics even when the activity writer is unavailable."""
        deadline = time.monotonic() + timeout_seconds
        execution_id = (identity.execution_id if hasattr(identity, "execution_id")
                        else identity["execution_id"])
        key = {"execution_id": execution_id, "attempt": identity.attempt,
               "fence": identity.fence} if hasattr(identity, "attempt") else dict(identity)
        note_id = str(uuid.uuid4())
        retained = False
        try:
            # Freeze the event before handing it to either writer or retry.
            encoded = json.dumps(evidence, ensure_ascii=False, allow_nan=False)
            if len(encoded.encode("utf-8")) > 1024 * 1024:
                raise ValueError("diagnostic note exceeds local retention limit")
            frozen = json.loads(encoded)
            with self._diagnostic_pending_lock:
                if self._diagnostic_pending_overflow:
                    raise RuntimeError("diagnostic retention already incomplete")
                if len(self._diagnostic_pending) >= self._diagnostic_pending_capacity:
                    self._diagnostic_pending_overflow = True
                    raise RuntimeError("diagnostic retention capacity exhausted")
                self._diagnostic_pending[note_id] = (key, phase, frozen)
                generation = (key['execution_id'], key['attempt'], key['fence'])
                producer = (getattr(self._lifecycle_context, 'producer', None)
                            if getattr(self._lifecycle_context, 'cancellation', False)
                            else self._lifecycle_producers.get(generation))
                self._lifecycle_note_tokens[note_id] = producer or uuid.uuid4().hex
                retained = True
                if (
                    _mark_producer_finished is not None
                    and not self._diagnostic_pending_overflow
                    and execution_id not in self._diagnostic_failed_executions
                    and _mark_producer_finished in self._lifecycle_active_tokens
                ):
                    self._lifecycle_finished.add(_mark_producer_finished)
            if timeout_seconds == 0:
                if self._settlement_journal is None:
                    self._diagnostic_errors[execution_id] = self._settlement_error or "diagnostic journal unavailable"
                return False
            # One ordered writer drains the queue; later notes must never
            # bypass a failed earlier fact, even while another worker retries.
            while True:
                self._retry_diagnostic_notes(deadline, wait_for_writer=True,
                                             priority_execution_id=execution_id,
                                             batch_delivery=self._can_batch_lifecycle_notes())
                with self._diagnostic_pending_lock:
                    saved = note_id not in self._diagnostic_pending or note_id in self._diagnostic_received
                if saved or time.monotonic() >= deadline:
                    break
                time.sleep(min(.01, max(0., deadline - time.monotonic())))
            if not saved and self._settlement_journal is None:
                self._diagnostic_errors[execution_id] = self._settlement_error or "diagnostic journal unavailable"
            return saved
        except Exception as exc:
            if not retained:
                # Preserve a scoped unknown when the fact itself cannot be
                # retained. Shared-capacity overflow remains global.
                with self._diagnostic_pending_lock:
                    if not self._diagnostic_pending_overflow:
                        if len(self._diagnostic_failed_executions) >= self._diagnostic_pending_capacity:
                            self._diagnostic_pending_overflow = True
                        else:
                            self._diagnostic_failed_executions.add(execution_id)
            self._diagnostic_errors[execution_id] = f"{type(exc).__name__}: {exc}"
            return False

    def _drain_diagnostic_notes(self, deadline: float) -> None:
        # A single pass can encounter transient storage contention and return
        # early. Close owns this bounded interval and should retry the same
        # retained facts before reporting that durability is still unknown.
        while True:
            self._retry_diagnostic_notes(
                deadline,
                wait_for_writer=True,
                batch_delivery=self._can_batch_lifecycle_notes(),
            )
            if not self._diagnostic_close_pending():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(.01, remaining))

    def _deliver_committed_settlement(self, event, remaining):
        payload = event["payload"]
        journal = self._settlement_journal
        binding = {key: self._settlement_storage[key] for key in ("path", "source_id", "kernel_path")}
        if payload["journal"] != binding:
            raise StorageIsolationError("committed settlement journal binding differs")
        lease = ExecutionLease.from_dict(payload["lease"])
        if (lease.execution_id, lease.attempt, lease.fence) != (
                event["execution_id"], event["attempt"], event["fence"]):
            raise StorageIsolationError("committed settlement generation differs")
        result = ExecutionResultV2.from_dict(payload["result"])
        journal.record(lease, result, evidence=payload["evidence"],
                       timeout_seconds=min(.1, remaining()), _kernel_committed=True)
        self._pending_settlements.persisted((lease.execution_id, lease.attempt, lease.fence))
        self._resolve_diagnostic_handoff(lease)

    def _retry_diagnostic_notes(self, deadline: float, *, wait_for_writer: bool = False,
                                priority_execution_id: str | None = None,
                                batch_delivery: bool = False,
                                _poll_stamp=None) -> None:
        if not hasattr(self, "_lifecycle_scan_cursor") or not hasattr(self, "_diagnostic_errors"):
            return
        if (priority_execution_id is None
                and not wait_for_writer
                and not getattr(self, "_last_diag_incomplete", True)
                and getattr(self, "_last_diag_clean_kstamp", None) is not None):
            k = getattr(self, "kernel", None)
            k_dict = getattr(k, "__dict__", {}) if k is not None else {}
            if (type(k) is SQLiteKernel
                    and SQLiteKernel.lifecycle_peek is _BASE_KERNEL_PEEK
                    and SQLiteKernel.lifecycle_peek_batch is _BASE_KERNEL_PEEK_BATCH
                    and "lifecycle_peek" not in k_dict
                    and "lifecycle_peek_batch" not in k_dict
                    and getattr(k, "_lifecycle_empty_at_seq", None) == getattr(k, "_lifecycle_insert_seq", -1)):
                pending_lock = getattr(self, "_diagnostic_pending_lock", None)
                if pending_lock is not None:
                    with pending_lock:
                        has_local = bool(
                            getattr(self, "_diagnostic_pending", None)
                            or getattr(self, "_lifecycle_enqueued", None)
                            or getattr(self, "_lifecycle_finished", None)
                            or getattr(self, "_diagnostic_unknown_handoffs", None)
                        )
                else:
                    has_local = True
                if not has_local:
                    stamp = _poll_stamp if _poll_stamp is not None else self._background_settlement_poll_stamp()
                    if (stamp is not None and stamp[0] is not None
                            and (getattr(k, "_lifecycle_insert_seq", -1), stamp[0][1], stamp[0][2]) == self._last_diag_clean_kstamp):
                        return
        def remaining():
            value = deadline - time.monotonic()
            if value <= 0:
                raise TimeoutError('lifecycle diagnostic admission deadline elapsed')
            return value

        def op_timeout():
            return min(1.0, remaining())

        retry_lock = getattr(self, "_diagnostic_retry_lock", None)
        if retry_lock is None:
            acquired = True
        else:
            acquired = (retry_lock.acquire(timeout=max(0.0, deadline - time.monotonic()))
                        if wait_for_writer else retry_lock.acquire(blocking=False))
        if not acquired:
            wakeup = getattr(self, "_settlement_wakeup", None)
            if wakeup is not None and threading.current_thread() is not getattr(self, "_settlement_thread", None):
                wakeup.set()
            return
        try:
            # Persist local facts first, preserving per-execution order. A
            # stable event ID survives a lost append or receiver ACK.
            failed: set[str] = set()
            diag_reached_empty = False
            pending_lock = getattr(self, "_diagnostic_pending_lock", None)
            pending_map = getattr(self, "_diagnostic_pending", None)
            if pending_lock is not None and pending_map is not None:
                with pending_lock:
                    entries = list(pending_map.items())
            else:
                entries = []
            batch_append_ready = (
                "lifecycle_append" not in getattr(self.kernel, "__dict__", {})
                and type(self.kernel) is SQLiteKernel
                and SQLiteKernel.lifecycle_append is _BASE_KERNEL_APPEND
                and callable(getattr(self.kernel, "lifecycle_append_batch", None))
            )
            batch_done: set[str] = set()
            if batch_append_ready and len(entries) > 1 and time.monotonic() < deadline:
                batch_items = []
                with self._diagnostic_pending_lock:
                    for note_id, (identity, phase, evidence) in entries:
                        if priority_execution_id is not None and identity['execution_id'] != priority_execution_id:
                            continue
                        if note_id in self._lifecycle_enqueued:
                            continue
                        token = self._lifecycle_note_tokens.get(note_id)
                        if token is None or token not in self._lifecycle_active_tokens:
                            continue
                        generation = (identity['execution_id'], identity['attempt'], identity['fence'])
                        self._lifecycle_token_generations[token] = generation
                        batch_items.append((token, note_id, phase, evidence, generation))
                if len(batch_items) > 1:
                    try:
                        appended = self.kernel.lifecycle_append_batch(batch_items, timeout_seconds=op_timeout())
                    except Exception:
                        appended = None
                    if appended is not None:
                        with self._diagnostic_pending_lock:
                            for note_id, delivered in appended:
                                batch_done.add(note_id)
                                self._lifecycle_enqueued.add(note_id)
                                if delivered:
                                    self._diagnostic_pending.pop(note_id, None)
                                    self._lifecycle_note_tokens.pop(note_id, None)
                                    self._diagnostic_received.discard(note_id)
                                    self._lifecycle_enqueued.discard(note_id)
            for note_id, (identity, phase, evidence) in entries:
                if note_id in batch_done:
                    continue
                if time.monotonic() >= deadline:
                    break
                if identity['execution_id'] in failed:
                    continue
                if priority_execution_id is not None and identity['execution_id'] != priority_execution_id:
                    continue
                with self._diagnostic_pending_lock:
                    token = self._lifecycle_note_tokens[note_id]
                    generation = (identity['execution_id'], identity['attempt'], identity['fence'])
                    self._lifecycle_token_generations[token] = generation
                    standalone = token not in self._lifecycle_active_tokens
                    enqueued = note_id in self._lifecycle_enqueued
                operation = 'reserve'
                try:
                    if enqueued:
                        continue
                    if standalone:
                        if self.kernel.lifecycle_reserve(*generation, token, slots=1,
                                timeout_seconds=op_timeout()) is None:
                            raise RuntimeError('lifecycle outbox capacity exhausted')
                    operation = 'append'
                    _, delivered = self.kernel.lifecycle_append(token, note_id, phase, evidence,
                        identity=generation, include_status=True,
                        timeout_seconds=op_timeout())
                    with self._diagnostic_pending_lock:
                        self._lifecycle_enqueued.add(note_id)
                    if standalone:
                        with self._diagnostic_pending_lock:
                            self._lifecycle_finished.add(token)
                    if delivered:
                        with self._diagnostic_pending_lock:
                            self._diagnostic_pending.pop(note_id, None)
                            self._lifecycle_note_tokens.pop(note_id, None)
                            self._diagnostic_received.discard(note_id)
                            self._lifecycle_enqueued.discard(note_id)
                except Exception as exc:
                    self._diagnostic_errors[identity['execution_id']] = f'lifecycle {operation}: {type(exc).__name__}: {exc}'
                    failed.add(identity['execution_id'])
            failed_receivers: set[str] = set()
            wrapped = False
            while self._settlement_journal is not None and time.monotonic() < deadline:
                identity = {'execution_id': '<unknown>'}
                operation = 'peek'
                event = None
                try:
                    use_batch = batch_delivery and callable(getattr(self._settlement_journal, 'lifecycle_note_batch', None))
                    peek = self.kernel.lifecycle_peek_batch if use_batch else self.kernel.lifecycle_peek
                    event = peek(execution_id=priority_execution_id,
                        exclude_execution_ids=tuple(failed_receivers),
                        after_sequence=0 if priority_execution_id is not None else self._lifecycle_scan_cursor,
                        timeout_seconds=op_timeout())
                    self._lifecycle_delivery_error = None
                    if event is None:
                        if priority_execution_id is None and self._lifecycle_scan_cursor and not wrapped:
                            self._lifecycle_scan_cursor = 0
                            wrapped = True
                            continue
                        diag_reached_empty = True
                        break
                    if event == []:
                        continue
                    if isinstance(event, list):
                        events = event
                        event = events[0]
                    else:
                        events = [event]
                    if 'continuation' in event:
                        if priority_execution_id is None:
                            self._lifecycle_scan_cursor = event['continuation']
                            continue
                        break
                    if priority_execution_id is None:
                        self._lifecycle_scan_cursor = events[-1]['sequence']
                    identity = {key: event[key] for key in ('execution_id', 'attempt', 'fence')}
                    operation = 'journal note'
                    receiver_store_id = event.get('receiver_store_id') or self.kernel.kernel_store_identity(
                        timeout_seconds=op_timeout())
                    if event['phase'] == _COMMITTED_SETTLEMENT_PHASE:
                        operation = 'settlement receipt'
                        self._deliver_committed_settlement(event, remaining)
                        # A business result follows its own size contract.
                        # The Kernel supplies this receipt as a singleton.
                        use_batch = False
                    operation = 'journal note'
                    _note_timeout = min(.5 if wait_for_writer else .1, remaining())
                    if use_batch:
                        self._settlement_journal.lifecycle_note_batch(
                            [{**item, 'store_id': item.get('receiver_store_id') or receiver_store_id} for item in events],
                            timeout_seconds=_note_timeout)
                    else:
                        self._settlement_journal.lifecycle_note(identity, event['phase'], event['payload'],
                            store_id=receiver_store_id, outbox_sequence=event['sequence'],
                            legacy_note_id=event.get('receiver_note_id'), timeout_seconds=_note_timeout)
                    with self._diagnostic_pending_lock:
                        for item in events:
                            if item['event_id'] in self._diagnostic_pending:
                                self._diagnostic_received.add(item['event_id'])
                    operation = 'ack'
                    batch_finish_tokens: tuple[str, ...] = ()
                    can_batch_finish = (
                        use_batch
                        and type(self.kernel) is SQLiteKernel
                        and SQLiteKernel.lifecycle_ack_batch is _BASE_KERNEL_ACK_BATCH
                        and SQLiteKernel.lifecycle_finish is _BASE_KERNEL_FINISH
                        and "lifecycle_ack_batch" not in vars(self.kernel)
                        and "lifecycle_finish" not in vars(self.kernel)
                    )
                    if can_batch_finish:
                        acked_ids = {item['event_id'] for item in events}
                        with self._diagnostic_pending_lock:
                            batch_finish_tokens = tuple(
                                token for token in self._lifecycle_finished
                                if not any(tok == token and eid not in acked_ids
                                           for eid, tok in self._lifecycle_note_tokens.items())
                            )
                    if use_batch:
                        ack_kw: dict[str, Any] = {'timeout_seconds': op_timeout()}
                        if batch_finish_tokens:
                            ack_kw['finish_tokens'] = batch_finish_tokens
                        acknowledged = self.kernel.lifecycle_ack_batch(
                            [(item['sequence'], item['event_id']) for item in events],
                            **ack_kw)
                    else:
                        acknowledged = self.kernel.lifecycle_ack(
                            event['sequence'], event['event_id'],
                            timeout_seconds=op_timeout())
                    if not acknowledged:
                        break
                    with self._diagnostic_pending_lock:
                        for item in events:
                            self._diagnostic_pending.pop(item['event_id'], None)
                            self._lifecycle_note_tokens.pop(item['event_id'], None)
                            self._diagnostic_received.discard(item['event_id'])
                            self._lifecycle_enqueued.discard(item['event_id'])
                        if batch_finish_tokens:
                            finished_set = set(batch_finish_tokens)
                            for token in finished_set:
                                self._lifecycle_finished.discard(token)
                                self._lifecycle_active_tokens.discard(token)
                                self._lifecycle_token_generations.pop(token, None)
                            self._lifecycle_producers = {
                                key: value for key, value in self._lifecycle_producers.items()
                                if value not in finished_set
                            }
                except Exception as exc:
                    self._diagnostic_errors[identity['execution_id']] = f'lifecycle {operation}: {type(exc).__name__}: {exc}'
                    if operation == 'peek':
                        self._lifecycle_delivery_error = f'{type(exc).__name__}: {exc}'
                    if priority_execution_id is None and isinstance(event, dict) and isinstance(event.get('sequence'), int):
                        self._lifecycle_scan_cursor = max(0, event['sequence'] - 1)
                    if ((priority_execution_id is not None or wait_for_writer) and
                            (self._storage_contention(exc) or isinstance(exc, TimeoutError)) and
                            time.monotonic() < deadline):
                        self._stop_event.wait(min(.01, max(0.0, deadline - time.monotonic())))
                        continue
                    if identity['execution_id'] == '<unknown>' or len(failed_receivers) >= 127:
                        break
                    failed_receivers.add(identity['execution_id'])
            # A different Runtime may have acknowledged our event. Reconcile
            # local ownership against the durable receipt without re-appending.
            with self._diagnostic_pending_lock:
                candidates = tuple(self._lifecycle_enqueued)
            for note_id in candidates:
                if time.monotonic() >= deadline:
                    break
                try:
                    with self._diagnostic_pending_lock:
                        token = self._lifecycle_note_tokens.get(note_id)
                        generation = self._lifecycle_token_generations.get(token) if token is not None else None
                    if self.kernel.lifecycle_event_delivered(note_id,
                            identity=generation,
                            timeout_seconds=op_timeout()):
                        with self._diagnostic_pending_lock:
                            self._diagnostic_pending.pop(note_id, None)
                            self._lifecycle_note_tokens.pop(note_id, None)
                            self._diagnostic_received.discard(note_id)
                            self._lifecycle_enqueued.discard(note_id)
                except Exception:
                    break
            with self._diagnostic_pending_lock:
                finished = [token for token in self._lifecycle_finished
                            if token not in self._lifecycle_note_tokens.values()]
            for token in finished:
                if time.monotonic() >= deadline:
                    break
                try:
                    with self._diagnostic_pending_lock:
                        generation = self._lifecycle_token_generations.get(token)
                    self.kernel.lifecycle_finish(token, identity=generation,
                        timeout_seconds=op_timeout())
                    with self._diagnostic_pending_lock:
                        self._lifecycle_finished.discard(token)
                        self._lifecycle_active_tokens.discard(token)
                        self._lifecycle_producers = {key: value for key, value in self._lifecycle_producers.items() if value != token}
                        self._lifecycle_token_generations.pop(token, None)
                except Exception:
                    pass
            if priority_execution_id is None:
                incomplete = bool(
                    failed
                    or failed_receivers
                    or self._lifecycle_delivery_error is not None
                    or (self._settlement_journal is not None and not diag_reached_empty)
                )
                self._last_diag_incomplete = incomplete
                if (not incomplete
                        and self._settlement_journal is not None
                        and type(getattr(self, "kernel", None)) is SQLiteKernel
                        and getattr(self.kernel, "_lifecycle_empty_at_seq", None) == getattr(self.kernel, "_lifecycle_insert_seq", -1)):
                    k_stamp_src = (
                        _poll_stamp
                        if _poll_stamp is not None
                        and _poll_stamp[0] is not None
                        and _poll_stamp[0][0] == getattr(self.kernel, "_tx_seq", None)
                        else self._background_settlement_poll_stamp()
                    )
                    self._last_diag_clean_kstamp = (
                        (getattr(self.kernel, "_lifecycle_insert_seq", -1), k_stamp_src[0][1], k_stamp_src[0][2])
                        if k_stamp_src is not None and k_stamp_src[0] is not None
                        else None
                    )
                else:
                    self._last_diag_clean_kstamp = None
        finally:
            if retry_lock is not None:
                retry_lock.release()
            wakeup = getattr(self, "_settlement_wakeup", None)
            if wakeup is not None and threading.current_thread() is not getattr(self, "_settlement_thread", None):
                with self._diagnostic_pending_lock:
                    still_pending = bool(self._diagnostic_pending or self._lifecycle_finished)
                if still_pending:
                    wakeup.set()

    def _diagnostic_close_pending(self) -> bool:
        # Delivered notes alone do not retire their producer reservations.
        # Close owns the explicitly finished tokens too, within its existing
        # drain deadline. Uncertain producers must remain open for recovery;
        # they are deliberately absent from _lifecycle_finished.
        with self._diagnostic_pending_lock:
            finished = bool(self._lifecycle_finished)
        return finished or self._diagnostics_block_admission()

    def _diagnostics_block_admission(self, execution_id: str | None = None) -> bool:
        with self._diagnostic_pending_lock:
            if (self._diagnostic_pending_overflow or
                    len(self._diagnostic_pending) >= self._diagnostic_pending_capacity or
                    len(self._diagnostic_unknown_handoffs) >= self._diagnostic_pending_capacity):
                return True
            pending = self._diagnostic_pending
            if self._settlement_journal is None and pending:
                return True
            if execution_id is None:
                # Untargeted Kernel claim cannot exclude affected IDs.
                return bool(pending) or bool(self._diagnostic_failed_executions) or bool(self._diagnostic_unknown_handoffs)
            return (execution_id in self._diagnostic_failed_executions or any(
                item[0] == execution_id for item in self._diagnostic_unknown_handoffs) or any(
                item[0]["execution_id"] == execution_id for item in pending.values()))

    def _diagnostic_claim_exclusions(self, execution_id: str | None) -> tuple[bool, tuple[str, ...]]:
        """Capture bounded exclusions immediately before an atomic Kernel claim."""
        with self._diagnostic_pending_lock:
            if (self._diagnostic_pending_overflow or
                    len(self._diagnostic_pending) >= self._diagnostic_pending_capacity or
                    len(self._diagnostic_unknown_handoffs) >= self._diagnostic_pending_capacity):
                return True, ()
            if self._settlement_journal is None and self._diagnostic_pending:
                return True, ()
            excluded = self._diagnostic_failed_executions | {item[0] for item in self._diagnostic_unknown_handoffs} | {
                item[0]["execution_id"] for item in self._diagnostic_pending.values()}
            if len(excluded) > 512:
                return True, ()
            return execution_id is not None and execution_id in excluded, tuple(sorted(excluded))

    def _resolve_diagnostic_handoff(self, lease: ExecutionLease) -> None:
        """Release only this generation after its accepted receipt is recorded."""
        with self._diagnostic_pending_lock:
            self._diagnostic_unknown_handoffs.discard((lease.execution_id, lease.attempt, lease.fence))

    def _reconcile_recorded_handoffs(self, deadline: float, *, limit: int,
                                     max_record_bytes: int) -> list[dict[str, Any]]:
        """Reconcile a lost recorded ACK against exact durable Kernel facts."""
        if self._settlement_journal is None:
            return []
        with self._diagnostic_pending_lock:
            ordered = sorted(self._diagnostic_unknown_handoffs)
            cursor = self._diagnostic_handoff_cursor
            start = next((i for i, key in enumerate(ordered) if cursor is None or key > cursor), 0)
            count = min(limit, len(ordered))
            keys = (ordered[start:] + ordered[:start])[:count]
        reports = []
        for key in keys:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            with self._diagnostic_pending_lock:
                self._diagnostic_handoff_cursor = key
            try:
                operation_timeout = remaining if max_record_bytes > 256 * 1024 else min(.1, remaining)
                with self._settlement_journal._connection(operation_timeout) as connection:
                    row = connection.execute(
                        "SELECT state,payload_kind,length(CAST(lease_json AS BLOB))+"
                        "length(CAST(payload_json AS BLOB))+length(CAST(evidence_json AS BLOB)) AS bytes "
                        "FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                    if row is None or row['state'] != 'recorded' or row['payload_kind'] != 'result' or row['bytes'] > max_record_bytes:
                        continue
                    row = connection.execute('SELECT lease_json,payload_json,evidence_json FROM settlement_records '
                                             'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
                    lease = ExecutionLease.from_dict(json.loads(row['lease_json']))
                    result = ExecutionResultV2.from_dict(json.loads(row['payload_json']))
                if (lease.execution_id, lease.attempt, lease.fence) != key:
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                operation_timeout = remaining if max_record_bytes > 256 * 1024 else min(.1, remaining)
                if not self.kernel._is_committed_supervisor_result(lease, result, timeout_seconds=operation_timeout,
                                                                    max_record_bytes=max_record_bytes):
                    continue
                self._resolve_diagnostic_handoff(lease)
                reports.append({'execution_id': key[0], 'attempt': key[1], 'fence': key[2],
                                'state': 'recorded', 'result_id': result.result_id})
            except Exception:
                # Unknown evidence is never admission authority.
                continue
        return reports

    @property
    def settlement_storage(self) -> dict[str, Any]:
        """Return the selected, source-bound settlement journal identity."""
        return dict(self._settlement_storage)

    def _ensure_thread_pool(self, *, min_workers: int = 0) -> None:
        with self._thread_lock:
            target = max(self._thread_capacity, self.max_thread_workers, int(min_workers or 0), 1)
            self._thread_capacity = target
            self.max_thread_workers = max(self.max_thread_workers, target)
            if self._thread_executor is None:
                self._thread_executor = ThreadPoolExecutor(
                    max_workers=target,
                    thread_name_prefix="execution-kernel",
                )
                self._thread_slots = threading.BoundedSemaphore(target)
            elif target > self._thread_slots._initial_value:
                self._thread_executor._max_workers = max(self._thread_executor._max_workers, target)
                with self._thread_slots._cond:
                    delta = target - self._thread_slots._initial_value
                    if delta > 0:
                        self._thread_slots._initial_value = target
                        self._thread_slots._value += delta
                        self._thread_slots._cond.notify(delta)

    def register_handlers(
        self,
        handlers: Mapping[Any, Handler],
        *,
        replace: bool = False,
        enable_managed_delivery: bool = False,
        min_thread_workers: int = 0,
        min_child_capacity: int = 0,
    ) -> dict[tuple[str, int], str]:
        """Register additional handlers (or replace explicitly) on a live Runtime."""
        if type(replace) is not bool or type(enable_managed_delivery) is not bool:
            raise TypeError("replace and enable_managed_delivery must be booleans")
        normalized = normalize_handlers(handlers)
        fork_available = os.name == "posix" and "fork" in multiprocessing.get_all_start_methods()
        process_available = fork_available or os.name == "nt"
        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
            updated = dict(self.handlers)
            for key, fn in normalized.items():
                if key in updated and updated[key] is not fn and not replace:
                    raise ValueError(f"handler {key!r} is already registered")
                if isinstance(fn, SandboxHandler) and fn.durability != self.durability:
                    raise ValueError("sandbox handler and Runtime must use the same durability profile")
                mode = handler_isolation(fn, self.isolation_mode)
                if mode == "process":
                    if not process_available:
                        raise ValueError("process isolation requires POSIX fork or native Windows support")
                    if str(self.kernel.db_path) == ":memory:":
                        raise ValueError("process isolation requires a file-backed SQLite path; :memory: is not supported")
                updated[key] = fn
            self._historical_registry_revisions.add(self.registry_revision)
            self._historical_handler_revisions.update(self.handler_revisions.values())
            for existing_key, existing_rev in self.handler_revisions.items():
                existing_handler = self.handlers.get(existing_key)
                if existing_handler is not None and handler_isolation(existing_handler, self.isolation_mode) == "thread":
                    self._historical_thread_handler_revisions.add(existing_rev)
            self.handlers = MappingProxyType(updated)
            self.registry_revision = registry_revision(self.handlers)
            self.handler_revisions = MappingProxyType({
                key: handler_revision(self.handlers, *key) for key in self.handlers
            })
            needs_threads = self.isolation_mode == "thread" or any(
                handler_isolation(h, self.isolation_mode) == "thread"
                for h in self.handlers.values()
            )
            if needs_threads or min_thread_workers > 0:
                self._needs_thread_pool = True
                self._ensure_thread_pool(min_workers=min_thread_workers)
            if min_child_capacity > self._child_capacity:
                new_cap = int(min_child_capacity)
                with self._child_thread_slots._cond:
                    delta = new_cap - self._child_thread_slots._initial_value
                    if delta > 0:
                        self._child_thread_slots._initial_value = new_cap
                        self._child_thread_slots._value += delta
                        self._child_thread_slots._cond.notify(delta)
                self._child_capacity = new_cap
                if self._child_thread_executor is not None:
                    self._child_thread_executor._max_workers = max(
                        self._child_thread_executor._max_workers, self._child_capacity
                    )
                if self._child_service is not None:
                    self._child_service.capacity = self._child_capacity
                    if getattr(self._child_service, "_pool", None) is not None:
                        self._child_service._pool._max_workers = max(
                            self._child_service._pool._max_workers, self._child_capacity
                        )
                    if getattr(self._child_service, "_revocation_pool", None) is not None:
                        self._child_service._revocation_pool._max_workers = max(
                            self._child_service._revocation_pool._max_workers, self._child_capacity
                        )
            if (self.isolation_mode == "thread" or self._thread_executor is not None) and self._services_started and self.allow_children and self._child_thread_executor is None:
                self._child_thread_executor = ThreadPoolExecutor(
                    max_workers=self._child_capacity,
                    thread_name_prefix="execution-kernel-child",
                )
            if enable_managed_delivery and self._delivery_activation is None:
                if str(self.kernel.db_path) == ":memory:":
                    raise ValueError("managed delivery requires a persistent SQLite path")
                _retry_failed_managed_delivery_constructors(self.kernel.db_path)
                binding = SettlementJournal.create_or_open_provenance(
                    self.kernel.db_path + '.delivery.sqlite3',
                    source_id=self._observation_source_id,
                    kernel_path=self.kernel.db_path,
                    kernel_store_id=self.kernel._completion_clock_store_id,
                )
                delivery_activation = SettlementIntentActivation.open_provenance_delivery(
                    binding['path'],
                    source_id=binding['source_id'],
                    kernel_path=binding['kernel_path'],
                    kernel_store_id=binding['kernel_store_id'],
                    journal_incarnation_id=binding['journal_incarnation_id'],
                    deadline_at=time.monotonic() + 5,
                )
                try:
                    journal = delivery_activation._journal
                    if journal is None:
                        raise ValueError('delivery activation is unavailable')
                    reconciler = CompletionDeliveryReconciler(
                        self.kernel,
                        source_id=self._observation_source_id,
                        journal_path=journal.path,
                        journal_incarnation_id=journal._intent_binding[3],
                        journal_version=8,
                        _borrowed_activation=delivery_activation,
                    )
                    ticket = object()
                    delivery_activation._acquire_runtime_ticket(ticket, deadline_at=time.monotonic() + 1)
                except BaseException:
                    try:
                        delivery_activation.close(deadline_at=time.monotonic() + 1)
                    except Exception:
                        pass
                    raise
                self._delivery_activation = delivery_activation
                self._owns_delivery_activation = True
                self._delivery_reconciler = reconciler
                self._delivery_ticket = ticket
            return dict(self.handler_revisions)

    def _call_service_spec(self, lease: ExecutionLease, *, isolation: str) -> dict[str, Any]:
        fn = self._service_spec
        target = getattr(fn, "side_effect", None)
        if not callable(target):
            target = fn
        try:
            sig = inspect.signature(target)
            accepts_isolation = any(
                param.kind == inspect.Parameter.VAR_KEYWORD or param.name == "isolation"
                for param in sig.parameters.values()
            )
        except (TypeError, ValueError):
            accepts_isolation = True
        if accepts_isolation:
            return fn(lease, isolation=isolation)
        return fn(lease)

    def _service_spec(self, lease: ExecutionLease, *, isolation: str | None = None) -> dict[str, Any]:
        effective_mode = self.isolation_mode if isolation is None else isolation
        resources = {"process_memory_limit_bytes": self.process_memory_limit_bytes,
                     "settlement_binding": self.settlement_storage,
                     "allow_children": self.allow_children}
        if effective_mode == "thread" and self._child_service is not None:
            resources["_wake_child_service"] = self._child_service.wake
        if not self.allow_children:
            resources["child_service_error"] = "child execution is disabled for this runtime"
        if self.observation_journal is None:
            return {"entry_protocol": True, "guard_budget": True,
                **resources,
                "child_service_error": self._observation_error or "observation journal unavailable"}
        spec = {"journal_path": self._observation_path, "kernel_path": self.kernel.db_path,
            **resources,
            "entry_protocol": True, "guard_budget": True,
            "_defer_collector_registration": True,
            "source_id": self._observation_source_id,
            "options": asdict(self.observation_options), "capacity": self._child_capacity,
            "max_depth": self._max_child_depth, "registry_revision": self.registry_revision,
            "bindings": dict(self.handler_revisions)}
        if effective_mode == "thread" and type(self.observation_journal) is ObservationJournal:
            spec["_inprocess_journal"] = self.observation_journal
        with self.kernel._lock:
            row = self.kernel._connection.execute(
                "SELECT run_id,generation FROM kernel_managed_executions WHERE execution_id=?",
                (lease.execution_id,)).fetchone()
            try:
                has_sdk_executions = self.kernel._connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sdk_executions'"
                ).fetchone() is not None
            except sqlite3.Error:
                has_sdk_executions = True
        spec["managed_execution"] = row is not None
        if row is not None:
            spec.update(run_id=row[0], generation=row[1])
        if has_sdk_executions and str(self.kernel.db_path) != ":memory:":
            sdk_ro_lock = getattr(self, "_sdk_exec_ro_lock", None)
            sdk_ro_holder = getattr(self, "_sdk_exec_ro_holder", None)
            if (sdk_ro_lock is not None and sdk_ro_holder is not None
                    and sqlite3.connect is _STDLIB_CONNECT and not self._closed):
                try:
                    k_path = Path(self.kernel.db_path).resolve()
                    st = os.stat(k_path)
                    k_stamp = (st.st_dev, st.st_ino)
                    with sdk_ro_lock:
                        if self._closed:
                            k_conn = None
                        else:
                            k_conn = sdk_ro_holder[0]
                            if k_conn is not None and sdk_ro_holder[1] != k_stamp:
                                sdk_ro_holder[0] = None
                                sdk_ro_holder[1] = None
                                _close_conn_quietly(k_conn)
                                k_conn = None
                            if k_conn is None:
                                k_conn = sqlite3.connect(
                                    k_path.as_uri() + "?mode=ro",
                                    uri=True,
                                    timeout=self.observation_options.write_timeout,
                                    isolation_level=None,
                                    check_same_thread=False,
                                )
                                k_conn.execute("PRAGMA query_only=ON")
                                sdk_ro_holder[0] = k_conn
                                sdk_ro_holder[1] = k_stamp
                            task = k_conn.execute(
                                "SELECT run_id,task_id,generation,attempt FROM sdk_executions WHERE execution_id=?",
                                (lease.execution_id,),
                            ).fetchone()
                            if task is not None:
                                spec.update(run_id=task[0], task_id=task[1], generation=task[2], task_attempt=task[3])
                except (OSError, sqlite3.Error):
                    pass
            else:
                try:
                    connection = sqlite3.connect(Path(self.kernel.db_path).resolve().as_uri()+"?mode=ro",
                        uri=True, timeout=self.observation_options.write_timeout)
                    try:
                        task = connection.execute("SELECT run_id,task_id,generation,attempt FROM sdk_executions "
                            "WHERE execution_id=?", (lease.execution_id,)).fetchone()
                        if task is not None:
                            spec.update(run_id=task[0], task_id=task[1], generation=task[2], task_attempt=task[3])
                    finally:
                        connection.close()
                except sqlite3.Error:
                    pass
        return spec

    @property
    def process_resource_capability(self) -> dict[str, Any]:
        """Describe native enforcement independently of configured reservation."""
        from .resources import memory_capability
        result = memory_capability()
        if self.isolation_mode != "process":
            result.update(supported=False, reason="process isolation is disabled")
        return result

    def _observation_identity(self, lease: ExecutionLease) -> ObservationIdentity:
        spec = self._service_spec(lease)
        return ObservationIdentity(lease.execution_id, lease.attempt, lease.fence,
            run_id=spec.get("run_id"), task_id=spec.get("task_id"), generation=spec.get("generation", 0),
            task_attempt=spec.get("task_attempt"))

    def _ensure_observation_wal_anchor(self) -> None:
        if self._closed or self._stop_requested.is_set() or self._stop_event.is_set():
            return
        if getattr(self, "_observation_wal_anchor", None) is not None:
            return
        journal = getattr(self, "observation_journal", None)
        if journal is None:
            return
        obs_path = getattr(journal, "path", None)
        if obs_path is None or str(obs_path) == ":memory:":
            return
        obs_path = Path(obs_path)
        lock = getattr(self, "_observation_wal_anchor_lock", None)
        if lock is None:
            return
        with lock:
            if (self._observation_wal_anchor is not None
                    or self._closed or self._stop_requested.is_set() or self._stop_event.is_set()):
                return
            if not obs_path.exists():
                return
            conn = None
            try:
                conn = sqlite3.connect(
                    obs_path.as_uri() + "?mode=ro", uri=True, timeout=0, check_same_thread=False
                )
                conn.execute("PRAGMA query_only=ON")
                conn.execute("PRAGMA trusted_schema=OFF")
                with closing(conn.execute("SELECT 1 FROM obs_meta LIMIT 1")):
                    pass
                if conn.in_transaction:
                    conn.rollback()
                if self._closed or self._stop_requested.is_set() or self._stop_event.is_set():
                    conn.close()
                    return
                self._observation_wal_anchor = conn
                self._observation_wal_anchor_finalizer = weakref.finalize(self, _close_conn_quietly, conn)
                enable_pool = getattr(journal, "enable_read_pool", None)
                if callable(enable_pool):
                    enable_pool()
            except Exception:
                _close_conn_quietly(conn)

    def _close_observation_read_pool_quietly(self) -> None:
        journal = getattr(self, "observation_journal", None)
        if journal is None or not getattr(journal, "_read_pool_enabled", True):
            return
        close_pool = getattr(journal, "close_read_pool", None)
        if callable(close_pool):
            try:
                close_pool()
            except Exception:
                pass

    def _close_observation_wal_anchor(self, *, close_pool: bool = True) -> None:
        sdk_ro_lock = getattr(self, "_sdk_exec_ro_lock", None)
        sdk_ro_holder = getattr(self, "_sdk_exec_ro_holder", None)
        sdk_ro_fin = getattr(self, "_sdk_exec_ro_finalizer", None)
        if sdk_ro_fin is not None:
            sdk_ro_fin.detach()
        if sdk_ro_lock is not None and sdk_ro_holder is not None:
            with sdk_ro_lock:
                k_conn = sdk_ro_holder[0]
                sdk_ro_holder[0] = None
                sdk_ro_holder[1] = None
                _close_conn_quietly(k_conn)
        lock = getattr(self, "_observation_wal_anchor_lock", None)
        if lock is None:
            if close_pool:
                self._close_observation_read_pool_quietly()
            conn = getattr(self, "_observation_wal_anchor", None)
            self._observation_wal_anchor = None
            fin = getattr(self, "_observation_wal_anchor_finalizer", None)
            self._observation_wal_anchor_finalizer = None
            if fin is not None:
                fin.detach()
            _close_conn_quietly(conn)
            return
        with lock:
            if close_pool:
                self._close_observation_read_pool_quietly()
            conn = self._observation_wal_anchor
            self._observation_wal_anchor = None
            fin = self._observation_wal_anchor_finalizer
            self._observation_wal_anchor_finalizer = None
            if fin is not None:
                fin.detach()
            _close_conn_quietly(conn)

    def _begin_activity(self, lease: ExecutionLease) -> None:
        if self.observation_journal is None:
            return
        try:
            self._ensure_observation_wal_anchor()
            identity = self._observation_identity(lease)
            recorder = ActivityRecorder(self.observation_journal, identity, options=self.observation_options,
                source_scope="driver", metric_coverage=("phase_events", "heartbeat"),
                clock=self.kernel._wall_time, start=True, bind_current=True,
                _defer_collector_registration=True)
            with self._lifecycle_condition:
                self._execution_recorders[(lease.execution_id, lease.attempt, lease.fence)] = recorder
            recorder.phase("worker_dispatch")
            recorder.heartbeat()
            recorder.observe_process(multiprocessing.current_process(), role="driver", process_id="driver")
        except Exception as exc:
            self._observation_error = f"{type(exc).__name__}: {exc}"

    def _activity_phase(self, lease: ExecutionLease, phase: str, **details: Any) -> None:
        with self._lifecycle_condition:
            recorder = self._execution_recorders.get((lease.execution_id, lease.attempt, lease.fence))
        if recorder is not None:
            recorder.phase(phase, details=details)

    def set_stall_notification_bridge(self, bridge) -> None:
        if bridge is not None and not callable(bridge):
            raise TypeError("bridge must be callable")
        self._notification_bridge = bridge
        if self._stall_supervisor is not None:
            self._stall_supervisor.notification_bridge = bridge
            if self._services_started:
                self._stall_supervisor.start()

    @property
    def observation_storage(self) -> dict[str, Any]:
        """Public binding for a separate read-only inspection process."""
        return {"path": self._observation_path, "kernel_path": self.kernel.db_path,
            "source_id": self._observation_source_id, "available": self.observation_journal is not None,
            "unknown_reason": self._observation_error}

    def watch_stall(self, execution_id: str, policy: StallPolicy, *, target: dict[str, Any] | None = None):
        if self._stall_supervisor is None:
            raise RuntimeError("durable observation storage is unavailable")
        metadata = target or {}
        previous_pair = None
        for attempt_idx in range(4):
            snapshot = self.kernel.get(execution_id)
            pair = (snapshot.attempt, snapshot.fence)
            identity = ObservationIdentity(execution_id, snapshot.attempt, snapshot.fence,
                run_id=metadata.get("run_id"), task_id=metadata.get("task_id"),
                generation=metadata.get("generation", 0), task_attempt=metadata.get("task_attempt"))
            try:
                result = self._stall_supervisor.watch(identity, policy, target=metadata)
                break
            except Exception as exc:
                if (
                    attempt_idx < 3
                    and type(exc).__name__ == "ObservationError"
                    and str(exc) == "subscription identity is stale"
                    and pair != previous_pair
                ):
                    previous_pair = pair
                    continue
                raise
        self._start_services()
        return result

    def cancel_if_stalled(self, notification: dict[str, Any], *, reason: str = "stall disposition",
                          timeout_seconds: float = 1):
        if notification.get("kind") != "stalled" or type(notification.get("disposition")) is not dict:
            raise ValueError("expected an SDK stall notification with disposition authority")
        token = notification["disposition"]
        duration = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        deadline = time.monotonic() + duration
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Kernel control admission budget elapsed")
            try:
                current = self.kernel.supervision_status(token["execution_id"], timeout_seconds=remaining)
                break
            except (TimeoutError, sqlite3.OperationalError) as error:
                if not (is_sqlite_contention(error) or
                        isinstance(error, TimeoutError) and str(error) in (
                            "Kernel control lock admission timed out", "Kernel control admission budget elapsed")):
                    raise
                if time.monotonic() >= deadline:
                    raise
                time.sleep(min(.005, max(0, deadline - time.monotonic())))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Kernel control admission budget elapsed")
        return self._cancel_with_deadline(token["execution_id"], expected_revision=current["execution_revision"],
            reason=reason, expected_supervision=token, control_deadline=deadline, duration=duration)

    def stall_notifications(self, *, limit: int = 50):
        """Read durable notifications before their orchestration handoff."""
        if self._stall_supervisor is None:
            return ()
        return self._stall_supervisor.outbox(limit=limit)

    def retry_stall_notification(self, notification_id: str, *, expected_revision: int):
        if self._stall_supervisor is None:
            raise RuntimeError("durable observation storage is unavailable")
        receipt = self._stall_supervisor.retry_dead(notification_id, expected_revision=expected_revision)
        self._start_services()
        return receipt

    def stall_windows(self, execution_id: str, *, after: str | None = None, limit: int = 50):
        if self._stall_supervisor is None:
            return {"windows": [], "complete": False, "unknown_reason": "observation_unavailable"}
        return self._stall_supervisor.windows(execution_id, after=after, limit=limit)

    def submit_child(self, command: ExecutionCommandV2, *, parent_lease: ExecutionLease,
                     budget_envelope: BudgetEnvelope, timeout_seconds: float | None = None):
        """Submit using one admission budget; an admitted operation can finish later."""
        started = time.monotonic() if timeout_seconds is not None else None
        if timeout_seconds is not None:
            timeout_seconds = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        unknown = None
        def remaining():
            explicit = None if started is None else timeout_seconds - (time.monotonic() - started)
            if unknown is None:
                if explicit is not None and explicit <= 0:
                    raise TimeoutError("child lifecycle admission timed out")
                return explicit
            # Project the supplied checkpoint using native elapsed time only.
            # Resample after sleep so suspend cannot extend the work bound.
            sample = sample_clock(wall_time=budget_envelope.checkpoint.wall_at)
            view = budget_envelope.view(sample=sample)
            work = view.remaining_work_seconds
            if view.clock_status != "trusted" or work is None or work <= 0 or (explicit is not None and explicit <= 0):
                raise unknown
            return work if explicit is None else min(work, explicit)
        while True:
            kernel_call = False
            try:
                self._assert_registry_current()
                remaining()
                if not self._binding_matches(command):
                    raise RegistryRevisionMismatchError("child handler binding differs from runtime")
                admission = (self._lifecycle_lock if unknown is None and timeout_seconds is None else
                    self._bounded_lifecycle(remaining(), message="child lifecycle admission timed out"))
                with admission:
                    if self._closed:
                        raise RuntimeError("runtime is closed")
                    kernel_call = True
                    return self.kernel.submit_child(command, parent_lease, budget_envelope,
                                                    timeout_seconds=remaining())
            except BudgetClockUnknownError as exc:
                if not kernel_call or str(exc) != "budget_clock_sample_unresolved:sampling":
                    raise
                unknown = exc
            except TimeoutError:
                if unknown is not None:
                    remaining()
                raise
            time.sleep(min(.005, remaining()))

    def adopt_child(self, execution_id: str, *, parent_lease: ExecutionLease,
                    budget_envelope: BudgetEnvelope, timeout_seconds: float | None = None):
        """Adopt using one admission budget; an admitted operation can finish later."""
        started = time.monotonic() if timeout_seconds is not None else None
        if timeout_seconds is not None:
            timeout_seconds = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        unknown = None
        def remaining():
            explicit = None if started is None else timeout_seconds - (time.monotonic() - started)
            if unknown is None:
                if explicit is not None and explicit <= 0:
                    raise TimeoutError("child lifecycle admission timed out")
                return explicit
            sample = sample_clock(wall_time=budget_envelope.checkpoint.wall_at)
            view = budget_envelope.view(sample=sample)
            work = view.remaining_work_seconds
            if view.clock_status != "trusted" or work is None or work <= 0 or (explicit is not None and explicit <= 0):
                raise unknown
            return work if explicit is None else min(work, explicit)
        while True:
            kernel_call = False
            try:
                self._assert_registry_current()
                admission = (self._lifecycle_lock if unknown is None and timeout_seconds is None else
                    self._bounded_lifecycle(remaining(), message="child lifecycle admission timed out"))
                with admission:
                    if self._closed:
                        raise RuntimeError("runtime is closed")
                    with self.kernel._control_lock(remaining()):
                        target = self.kernel.get(execution_id)
                        remaining()
                        if not self._binding_matches(target.command):
                            raise RegistryRevisionMismatchError("adopted child handler binding differs from runtime")
                        kernel_call = True
                        return self.kernel.adopt_child(execution_id, parent_lease, budget_envelope,
                                                      timeout_seconds=remaining())
            except BudgetClockUnknownError as exc:
                if not kernel_call or str(exc) != "budget_clock_sample_unresolved:sampling":
                    raise
                unknown = exc
            except TimeoutError:
                if unknown is not None:
                    remaining()
                raise
            time.sleep(min(.005, remaining()))

    def recover_claim_lifecycle(self, execution_id: str, attempt: int, fence: int, *,
                                timeout_seconds: float = .5) -> dict[str, Any]:
        """Project one exact, committed Kernel start event into the journal.

        This explicit recovery does not reconstruct a handler outcome or prove
        process cleanup. Its source event was committed with the claim and can
        be projected repeatedly, including by independent restarted runtimes.
        An exact durable supervisor obligation, if present, is projected
        separately; it does not establish that a worker was created. A
        committed SDK cleanup resolution is projected as its own fact, not
        as a reconstructed process-tree receipt.
        """
        if type(execution_id) is not str or not execution_id.strip():
            raise ValueError("execution_id must be non-empty")
        if any(type(value) is not int or value < 1 for value in (attempt, fence)):
            raise ValueError("attempt and fence must be positive integers")
        duration = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        deadline = time.monotonic() + duration
        identity = {"execution_id": execution_id, "attempt": attempt, "fence": fence}
        report: dict[str, Any] = {"identity": identity, "state": "unknown",
                                  "process_cleanup": "unknown", "outcome": "unknown",
                                  "supervisor_obligation": {"state": "unknown"},
                                  "supervisor_resolution": {"state": "unknown"}}
        if self._settlement_journal is None:
            return {**report, "reason": "settlement_journal_unavailable"}
        connection = None
        try:
            connection = sqlite3.connect(Path(self.kernel.db_path).resolve().as_uri() + "?mode=ro",
                uri=True, timeout=max(.000001, deadline - time.monotonic()))
            connection.row_factory = sqlite3.Row
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
            connection.execute("BEGIN")
            reopened_store = connection.execute(
                "SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchone()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {**report, "reason": "recovery_timeout"}
            live_store = self.kernel.kernel_store_identity(timeout_seconds=remaining)
            if reopened_store is None or reopened_store[0] != live_store:
                return {**report, "reason": "kernel_store_identity_mismatch"}
            obligation = None
            obligation_read = False
            try:
                obligation = connection.execute("""SELECT registered_at, length(CAST(resolution_json AS BLOB)) AS resolution_bytes
                    FROM kernel_supervisor_obligations
                    WHERE execution_id=? AND attempt=? AND fence=?""",
                    (execution_id, attempt, fence)).fetchone()
                obligation_read = True
                if obligation is None:
                    report["supervisor_obligation"] = {"state": "unknown", "reason": "obligation_missing"}
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        report["supervisor_obligation"] = {"state": "unknown", "reason": "recovery_timeout"}
                    else:
                        evidence = {"source": "kernel_supervisor_obligation",
                                    "registered_at": obligation["registered_at"]}
                        note_id = json.dumps(["kernel-supervisor-obligation", execution_id, attempt, fence],
                                             ensure_ascii=False, separators=(",", ":"))
                        receipt = self._settlement_journal.note(identity, "kernel_supervisor_obligation_recovered",
                            evidence, note_id=note_id, timeout_seconds=remaining)
                        report["supervisor_obligation"] = {"state": "recorded", "receipt": receipt}
            except Exception as exc:
                report["supervisor_obligation"] = {"state": "unknown", "reason": "recovery_unavailable",
                    "error": f"{type(exc).__name__}: {exc}"}
            try:
                if not obligation_read:
                    report["supervisor_resolution"] = {"state": "unknown", "reason": "recovery_unavailable"}
                elif obligation is None or obligation["resolution_bytes"] is None:
                    report["supervisor_resolution"] = {"state": "unknown", "reason": "resolution_missing"}
                elif obligation["resolution_bytes"] > 65536:
                    report["supervisor_resolution"] = {"state": "unknown", "reason": "resolution_too_large"}
                else:
                    resolution_row = connection.execute("""SELECT resolution_json FROM kernel_supervisor_obligations
                        WHERE execution_id=? AND attempt=? AND fence=?""",
                        (execution_id, attempt, fence)).fetchone()
                    resolution = json.loads(resolution_row["resolution_json"])
                    if (type(resolution) is not dict or set(resolution) != {"source", "result_id", "status"}
                            or resolution["source"] != "sdk_confirmed_supervisor_cleanup"
                            or type(resolution["result_id"]) is not str or not resolution["result_id"].strip()
                            or type(resolution["status"]) is not str or not resolution["status"].strip()):
                        report["supervisor_resolution"] = {"state": "unknown", "reason": "resolution_not_sdk_cleanup"}
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            report["supervisor_resolution"] = {"state": "unknown", "reason": "recovery_timeout"}
                        else:
                            note_id = json.dumps(["kernel-supervisor-resolution", execution_id, attempt, fence],
                                                 ensure_ascii=False, separators=(",", ":"))
                            receipt = self._settlement_journal.note(identity, "kernel_supervisor_resolution_recovered",
                                resolution, note_id=note_id, timeout_seconds=remaining)
                            report["supervisor_resolution"] = {"state": "recorded", "receipt": receipt}
            except Exception as exc:
                report["supervisor_resolution"] = {"state": "unknown", "reason": "recovery_unavailable",
                    "error": f"{type(exc).__name__}: {exc}"}
            rows = connection.execute("""SELECT sequence,event_id,revision,created_at FROM kernel_events
                WHERE execution_id=? AND event_type='started' AND from_state='leased' AND to_state='running'
                AND json_type(data_json,'$.attempt')='integer' AND json_extract(data_json,'$.attempt')=?
                AND json_type(data_json,'$.fence')='integer' AND json_extract(data_json,'$.fence')=?
                ORDER BY revision LIMIT 2""", (execution_id, attempt, fence)).fetchall()
            if not rows:
                return {**report, "reason": "kernel_claim_event_missing"}
            if len(rows) != 1:
                return {**report, "reason": "kernel_claim_event_ambiguous"}
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {**report, "reason": "recovery_timeout"}
            row = rows[0]
            evidence = {"source": "kernel_started_event", "event_id": row["event_id"],
                        "event_sequence": row["sequence"], "event_revision": row["revision"],
                        "event_created_at": row["created_at"]}
            receipt = self._settlement_journal.note(identity, "kernel_claim_recovered", evidence,
                note_id="kernel-claim:" + row["event_id"], timeout_seconds=remaining)
            return {**report, "state": "recorded", "receipt": receipt}
        except Exception as exc:
            return {**report, "reason": "recovery_unavailable", "error": f"{type(exc).__name__}: {exc}"}
        finally:
            if connection is not None:
                connection.close()

    def observe(self, execution_id: str, *, timeout: float | None = None,
                attempt: int | None = None, fence: int | None = None) -> dict[str, Any]:
        """Query a bounded persisted view without driving or reaping execution."""
        duration = self.observation_options.query_timeout if timeout is None else timeout
        from .._inspection import InspectionBudget
        budget = InspectionBudget(duration, None)
        report = {"execution_id": execution_id, "view": "persisted", "complete": False,
            "current": False, "unknown_reason": "observation_query_unavailable"}
        connection = None
        reader = None
        try:
            budget.check()
            if self.observation_journal is None:
                report.update(unknown_reason="observation_unavailable", error=self._observation_error)
            else:
                reader = ObservationJournal.open_readonly(self._observation_path,
                    kernel_path=self.kernel.db_path, source_id=self._observation_source_id,
                    options=replace(self.observation_options, query_timeout=max(.001, duration-budget.elapsed_seconds)),
                    clock=self.kernel._wall_time)
                budget.check()
                report = reader.inspect(execution_id, timeout=max(.001, duration-budget.elapsed_seconds), attempt=attempt, fence=fence)
            budget.check()
            connection = sqlite3.connect(Path(self.kernel.db_path).resolve().as_uri()+"?mode=ro", uri=True,
                timeout=budget.sqlite_timeout_seconds)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only=ON")
            connection.execute("PRAGMA trusted_schema=OFF")
            budget.install(connection)
            connection.execute("BEGIN")
            row = connection.execute("SELECT state,attempt,fence,revision,started_at,"
                "CASE WHEN length(CAST(result_json AS BLOB))<=? THEN result_json END AS result_json,"
                "length(CAST(result_json AS BLOB)) AS result_bytes FROM kernel_executions "
                "WHERE execution_id=?", (self.observation_options.query_bytes // 2, execution_id)).fetchone()
            if row is None:
                raise ExecutionNotFoundError(execution_id)
            report["execution"] = {name: row[name] for name in ("state", "attempt", "fence", "revision")}
            report["execution"]["kernel_started_at"] = row["started_at"]
            report["settlement"] = {"result_recorded": row["result_bytes"] is not None,
                "consumer_ack": "unknown"}
            if row["result_json"] is not None:
                result = json.loads(row["result_json"])
                report["result"] = {name: result[name] for name in
                    ("result_id", "status", "attempt", "fence", "started_at", "completed_at", "error")}
            elif row["result_bytes"] is not None:
                report.update(complete=False, unknown_reason="result_query_byte_limit")
            delivery = connection.execute("SELECT result_id,state,attempts,max_attempts,revision,updated_at "
                "FROM kernel_result_outbox WHERE execution_id=?", (execution_id,)).fetchone()
            report["settlement"]["kernel_result_delivery"] = None if delivery is None else dict(delivery)
            limits = connection.execute("SELECT envelope_json,entry_state FROM kernel_execution_limits WHERE execution_id=?",
                (execution_id,)).fetchone()
            if limits is not None:
                if len(limits[0].encode("utf-8")) > self.observation_options.query_bytes // 2:
                    report.update(complete=False, unknown_reason="budget_query_byte_limit")
                else:
                    report["budget"] = BudgetEnvelope.from_dict(json.loads(limits[0])).view(
                        sample=sample_clock(wall_time=self.kernel._wall_time())).to_dict()
                    report["budget"]["entry_state"] = limits[1]
                    if limits[1] == "pending":
                        report["budget"].update(clock_status="unknown", unknown_reason="entry_confirmation_pending",
                            remaining_work_seconds=None, remaining_hard_seconds=None)
            supervision = connection.execute("SELECT * FROM kernel_supervision WHERE execution_id=?",
                (execution_id,)).fetchone()
            report["supervision"] = None if supervision is None else dict(supervision)
            identity = report.get("identity")
            if identity is not None and (identity["attempt"], identity["fence"]) != (row["attempt"], row["fence"]):
                report["current"] = False
            budget.check()
        except Exception as exc:
            report.update(complete=False, unknown_reason="control_observation_unavailable",
                error=f"{type(exc).__name__}: {exc}")
        finally:
            if connection is not None:
                connection.close()
        exact_handoff = attempt is not None and fence is not None and attempt > 0 and fence > 0
        if exact_handoff:
            handoff_identity = {"execution_id": execution_id, "attempt": attempt, "fence": fence}
            report["supervisor_handoff"] = {"identity": handoff_identity, "authority": "not_established",
                "facts": {}, "unknown_reason": "inspection_unavailable"}
        if self._settlement_journal is not None:
            if exact_handoff:
                try:
                    budget.check()
                    report["supervisor_handoff"] = self._settlement_journal.inspect_supervisor_handoff(
                        handoff_identity, timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
                        max_bytes=min(256 * 1024, max(1024, self.observation_options.query_bytes // 2)))
                except Exception as exc:
                    report.update(complete=False, supervisor_handoff_error=f"{type(exc).__name__}: {exc}")
            try:
                budget.check()
                report["settlement_obligations"] = self._settlement_journal.inspect(execution_id,
                    timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
                    max_bytes=min(256 * 1024, max(1024, self.observation_options.query_bytes // 2)))
                if any(item.get("truncated") or item.get("more") or item.get("unknown_reason")
                       for item in report["settlement_obligations"]):
                    report.update(complete=False, unknown_reason="settlement_query_incomplete")
                budget.check()
                notes = self._settlement_journal.inspect_notes(execution_id,
                    timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
                    max_bytes=min(256 * 1024, max(1024, self.observation_options.query_bytes // 2)))
                merge_diagnostic_notes(report, notes, process_freshness=self.observation_options.process_freshness)
                budget.check()
                identity = None
                if attempt is not None and fence is not None:
                    identity = {"attempt": attempt, "fence": fence}
                else:
                    for candidate in (report.get("identity"), report.get("execution")):
                        if (candidate is not None
                                and (attempt is None or candidate.get("attempt") == attempt)
                                and (fence is None or candidate.get("fence") == fence)):
                            identity = candidate
                            break
                if identity is not None and identity.get("attempt", 0) > 0 and identity.get("fence", 0) > 0:
                    fact = self._settlement_journal.inspect_script_output({
                        "execution_id": execution_id, "attempt": identity["attempt"], "fence": identity["fence"]},
                        timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)))
                    if fact is not None:
                        merge_script_output(report, fact)
                    budget.check()
            except Exception as exc:
                report.update(complete=False,
                    settlement_obligations_error=f"{type(exc).__name__}: {exc}")
        elif self._settlement_error is not None:
            report.update(complete=False, settlement_obligations_error=self._settlement_error)
        if execution_id in self._diagnostic_errors:
            report.update(complete=False, diagnostic_receipt_error=self._diagnostic_errors[execution_id])
        if self._lifecycle_delivery_error is not None:
            report.update(complete=False, lifecycle_delivery_error=self._lifecycle_delivery_error)
        local_identities = self._pending_settlements.try_identities()
        if local_identities is None:
            report.update(complete=False, local_settlement_inspection="unknown",
                          unknown_reason="local_settlement_inspection_busy")
        else:
            local_obligations = tuple(identity for identity in local_identities
                                      if identity["execution_id"] == execution_id)
            if local_obligations:
                report.update(complete=False, local_settlement_obligations=local_obligations,
                    unknown_reason="original_result_not_durably_persisted")
        if report.get("collection_gaps", 0) > 0:
            report.update(complete=False, unknown_reason="telemetry_collection_incomplete")
        self._include_local_cancellation_diagnostics(report, execution_id, attempt=attempt, fence=fence, budget=budget)
        return (ObservationJournal._bound_without_storage(report, options=self.observation_options, budget=budget)
                if reader is None else reader._bound_report(report, budget=budget))

    def _include_local_cancellation_diagnostics(self, report, execution_id, *, attempt, fence, budget):
        identity = report.get("identity") or {}
        if attempt is None and fence is None:
            identity = report.get("execution") or identity
        elif ((attempt is not None and identity.get("attempt") != attempt)
                or (fence is not None and identity.get("fence") != fence)):
            identity = {}
        local = self._local_cancellation_diagnostics.view(execution_id,
            attempt=identity.get("attempt") if attempt is None else attempt,
            fence=identity.get("fence") if fence is None else fence, budget=budget)
        if local is not None:
            report.update(complete=False, local_cancellation_diagnostics=local)

    def observation_events(self, execution_id: str, *, after: int = 0,
                           limit: int | None = None, timeout: float | None = None):
        if self.observation_journal is None:
            return {"events": [], "complete": False, "unknown_reason": "observation_unavailable"}
        from .._inspection import InspectionBudget
        duration = self.observation_options.query_timeout if timeout is None else timeout
        budget = InspectionBudget(duration, None)
        try:
            budget.check()
            reader = ObservationJournal.open_readonly(self._observation_path,
                kernel_path=self.kernel.db_path, source_id=self._observation_source_id,
                options=replace(self.observation_options, query_timeout=max(.001, duration-budget.elapsed_seconds)),
                clock=self.kernel._wall_time)
            budget.check()
            return reader.events(execution_id, after=after, limit=limit,
                timeout=max(.001, duration-budget.elapsed_seconds))
        except Exception as exc:
            return {"events": [], "cursor": after, "complete": False,
                "unknown_reason": "observation_query_unavailable", "error": f"{type(exc).__name__}: {exc}"}

    def __enter__(self) -> "InProcessRuntime":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def submit(self, command: ExecutionCommandV2):
        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
        self._assert_registry_current()
        if not self._binding_matches(command):
            raise RegistryRevisionMismatchError(
                f"command requires registry revision {command.registry_revision}; "
                f"runtime provides {self.registry_revision}"
            )
        return self.kernel.submit(command)

    def submit_managed(
        self, command: ExecutionCommandV2, *, run_id: str, generation: int
    ):
        """Submit a Run-associated execution after validating its handler binding."""

        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
        self._assert_registry_current()
        if not self._binding_matches(command):
            raise RegistryRevisionMismatchError(
                f"command requires registry revision {command.registry_revision}; "
                f"runtime provides {self.registry_revision}"
            )
        return self.kernel.submit_managed(
            command, run_id=run_id, generation=generation
        )

    def command(self, handler_id: str, *, execution_id: str,
                idempotency_key: str, correlation_id: str, timeout_seconds: float,
                payload: Any, handler_contract_version: int = 1,
                causation_id: str | None = None, retry_policy: Any = None,
                deadline_at: float | None = None) -> ExecutionCommandV2:
        """Freeze a command against just its handler's current implementation."""
        from .contracts import RetryPolicy

        self._assert_registry_current()
        binding = handler_revision(self.handlers, handler_id, handler_contract_version)
        return ExecutionCommandV2(
            execution_id=execution_id, idempotency_key=idempotency_key,
            correlation_id=correlation_id, causation_id=causation_id,
            handler_id=handler_id, handler_contract_version=handler_contract_version,
            registry_revision=binding, timeout_seconds=timeout_seconds,
            payload=payload, retry_policy=RetryPolicy(max_attempts=1) if retry_policy is None else retry_policy,
            deadline_at=deadline_at,
        )

    def _accepted_claim_revisions(self, *, include_thread: bool = True) -> tuple[str, ...]:
        if include_thread:
            return tuple(dict.fromkeys((
                self.registry_revision,
                *getattr(self, "_historical_registry_revisions", ()),
                *self.handler_revisions.values(),
                *getattr(self, "_historical_handler_revisions", ()),
            )))
        thread_revs = {
            rev for key, rev in self.handler_revisions.items()
            if key in self.handlers and handler_isolation(self.handlers[key], self.isolation_mode) == "thread"
        }
        thread_revs.update(getattr(self, "_historical_thread_handler_revisions", ()))
        candidates = (
            self.registry_revision,
            *getattr(self, "_historical_registry_revisions", ()),
            *self.handler_revisions.values(),
            *getattr(self, "_historical_handler_revisions", ()),
        )
        return tuple(dict.fromkeys(rev for rev in candidates if rev not in thread_revs))

    def _has_available_thread_slot(self, *, child: bool = False) -> bool:
        self._release_completed_thread_slots()
        with self._thread_lock:
            if self._closed or self._thread_slots is None:
                return False
            slots = self._child_thread_slots if child else self._thread_slots
            if slots.acquire(blocking=False):
                slots.release()
                return True
            return False

    def _binding_matches(self, command: ExecutionCommandV2) -> bool:
        historical_registries = getattr(self, "_historical_registry_revisions", ())
        historical_handlers = getattr(self, "_historical_handler_revisions", ())
        return (
            command.registry_revision == self.registry_revision
            or command.registry_revision in historical_registries
            or command.registry_revision == self.handler_revisions.get(
                (command.handler_id, command.handler_contract_version)
            )
            or command.registry_revision in historical_handlers
        )

    def cancel(
        self,
        execution_id: str,
        *,
        expected_revision: int,
        reason: str = "execution cancelled",
        expected_supervision: dict[str, Any] | None = None,
        timeout_seconds: float = 1,
    ):
        """Cancel while retaining ownership of all resulting diagnostics."""
        duration = self.kernel._positive_duration(timeout_seconds, "timeout_seconds")
        return self._cancel_with_deadline(execution_id, expected_revision=expected_revision,
            reason=reason, expected_supervision=expected_supervision,
            control_deadline=time.monotonic() + duration, duration=duration)

    def _cancel_with_deadline(self, execution_id: str, *, expected_revision: int,
                              reason: str, expected_supervision: dict[str, Any] | None,
                              control_deadline: float, duration: float):
        remaining = control_deadline - time.monotonic()
        if remaining <= 0 or not self._lifecycle_condition.acquire(timeout=remaining):
            raise TimeoutError("execution lifecycle admission timed out; cancellation was not submitted")
        try:
            if time.monotonic() >= control_deadline:
                raise TimeoutError("execution lifecycle admission timed out; cancellation was not submitted")
            if self._closed:
                raise RuntimeError("runtime is closed")
            self._active_runs += 1
        finally:
            self._lifecycle_condition.release()
        try:
            self._lifecycle_context.cancellation = True
            self._lifecycle_context.producer = None
            self._lifecycle_context.uncertain = False
            self._lifecycle_context.evidence_lost = False
            return self._cancel_active(execution_id, expected_revision=expected_revision,
                reason=reason, expected_supervision=expected_supervision,
                control_deadline=control_deadline, duration=duration)
        finally:
            producer = getattr(self._lifecycle_context, 'producer', None)
            if producer is not None and not getattr(self._lifecycle_context, 'uncertain', False):
                with self._diagnostic_pending_lock:
                    self._lifecycle_finished.add(producer)
                now = time.monotonic()
                if now < control_deadline:
                    self._retry_diagnostic_notes(
                        min(control_deadline, now + .01),
                        batch_delivery=self._can_batch_lifecycle_notes(),
                    )
            self._lifecycle_context.cancellation = False
            self._lifecycle_context.producer = None
            self._lifecycle_context.uncertain = False
            self._lifecycle_context.evidence_lost = False
            with self._lifecycle_condition:
                self._active_runs -= 1
                active_after = self._active_runs
                self._lifecycle_condition.notify_all()
            if active_after == 0 and self._stop_event.is_set():
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.set()

    def _cancel_active(
        self,
        execution_id: str,
        *,
        expected_revision: int,
        reason: str = "execution cancelled",
        expected_supervision: dict[str, Any] | None = None,
        control_deadline: float,
        duration: float,
    ):
        """Externally cancel one execution with revision-CAS authority.

        An explicitly configured cancellation journal preserves stage evidence
        across restart. Evidence failures after the Kernel commit do not skip
        process cleanup and are surfaced after cleanup is attempted.
        """

        registration: Optional[threading.Event] = None
        recovery_error: EffectRecoveryRequiredError | None = None
        receipt_id = None
        evidence_errors: list[Exception] = []
        if type(expected_supervision) is dict:
            expected_supervision = dict(expected_supervision)
        cancellation_identity: ObservationIdentity | None = None
        observation_available = True
        requested_at = self.kernel._wall_time()
        pending_evidence: list[tuple[str, dict[str, Any], float]] = []
        optional_diagnostics_deadline = None
        evidence_deadline = control_deadline

        def remaining_control():
            remaining = control_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Kernel control admission budget elapsed")
            return remaining

        def control_admission_error(error):
            if isinstance(error, sqlite3.OperationalError):
                code = getattr(error, "sqlite_errorcode", None)
                if type(code) is int:
                    return code & 255 in (getattr(sqlite3, "SQLITE_BUSY", 5),
                                          getattr(sqlite3, "SQLITE_LOCKED", 6))
                return code is None and str(error) in (
                    "database is locked", "database table is locked", "database schema is locked")
            return isinstance(error, TimeoutError) and str(error) in (
                "Kernel control lock admission timed out", "Kernel control admission budget elapsed")

        def bounded_control(operation):
            last_admission_error = None
            while True:
                try:
                    attempt_timeout = min(.1, remaining_control())
                except TimeoutError:
                    if last_admission_error is not None:
                        raise last_admission_error
                    raise
                entered = returned = retry_uncommitted = False
                operation_error = None
                try:
                    with self.kernel._control_lock(attempt_timeout):
                        entered = True
                        connection = self.kernel._connection
                        was_in_transaction = connection.in_transaction
                        changes_before = connection.total_changes
                        try:
                            answer = operation(min(.1, remaining_control()))
                        except Exception as error:
                            operation_error = error
                            # Both snapshots are taken under this same lock.
                            # Any write, even a rolled-back clock advance,
                            # makes replay too uncertain to authorize here.
                            retry_uncommitted = (not was_in_transaction and not connection.in_transaction
                                and connection.total_changes == changes_before)
                            raise
                        returned = True
                    return answer
                except Exception as error:
                    if not control_admission_error(error) or returned:
                        raise
                    if entered:
                        if error is not operation_error or not retry_uncommitted:
                            raise
                    elif not (isinstance(error, TimeoutError) and str(error) in (
                            "Kernel control lock admission timed out", "Kernel control admission budget elapsed")):
                        raise
                    last_admission_error = error
                    remaining = control_deadline - time.monotonic()
                    if remaining <= 0:
                        raise
                    time.sleep(min(.01, remaining))

        def record(stage, evidence, captured_at=None):
            nonlocal observation_available, optional_diagnostics_deadline
            captured_at = time.time() if captured_at is None else captured_at
            diagnostic_saved = observation_saved = False
            if optional_diagnostics_deadline is None:
                optional_diagnostics_deadline = min(control_deadline, time.monotonic() + .1)
            if cancellation_identity is not None:
                remaining = max(0., optional_diagnostics_deadline - time.monotonic())
                diagnostic_saved = self._diagnostic_note(cancellation_identity, "cancellation_"+stage,
                    {**evidence, "captured_at": captured_at}, timeout_seconds=remaining)
                if not diagnostic_saved:
                    with self._diagnostic_pending_lock:
                        if (self._diagnostic_pending_overflow or
                                execution_id in self._diagnostic_failed_executions):
                            self._lifecycle_context.uncertain = True
                            self._lifecycle_context.evidence_lost = True
            if observation_available and self.observation_journal is not None and cancellation_identity is not None:
                remaining = optional_diagnostics_deadline - time.monotonic()
                if remaining > 0:
                    try:
                        self.observation_journal.phase(cancellation_identity, "cancellation_"+stage,
                            captured_at=captured_at, details=evidence, timeout_seconds=remaining)
                        observation_saved = True
                    except Exception as exc:
                        observation_available = False
                        self._observation_error = f"{type(exc).__name__}: {exc}"
            if cancellation_identity is not None and not (diagnostic_saved or observation_saved):
                self._local_cancellation_diagnostics.capture(cancellation_identity,
                    [(stage, evidence, captured_at)], receipt_id)
            if receipt_id is not None and stage != "requested":
                try:
                    legacy_evidence = ({name: evidence[name] for name in ("phase", "type")}
                        if stage == "failure" else evidence)
                    remaining = evidence_deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("cancellation evidence admission budget elapsed")
                    self.cancellation_journal._record(receipt_id, stage, legacy_evidence,
                                                      timeout_seconds=min(remaining, .1))
                except Exception as exc:
                    evidence_errors.append(exc)

        with self._bounded_lifecycle(remaining_control()):
            if self._closed:
                raise RuntimeError("runtime is closed")
            before = bounded_control(lambda timeout: self.kernel.get(execution_id))
            generation = (execution_id, before.attempt, before.fence)
            cancellation_identity = ObservationIdentity(execution_id, before.attempt, before.fence)
            # Reserve before authority changes so a crash during cleanup leaves
            # an exact-generation unknown. Diagnostic admission is best effort:
            # it must not prevent cancellation or subsequent local cleanup.
            token = uuid.uuid4().hex
            budget = control_deadline - time.monotonic()
            if budget > .03:
                try:
                    reserved = self.kernel.lifecycle_reserve(execution_id, before.attempt, before.fence,
                        token, slots=16, timeout_seconds=min(.02, budget - .01))
                    if reserved is not None:
                        self._lifecycle_context.producer = token
                        with self._diagnostic_pending_lock:
                            self._lifecycle_active_tokens.add(token)
                            self._lifecycle_token_generations[token] = (execution_id, before.attempt, before.fence)
                except Exception as exc:
                    self._diagnostic_errors[execution_id] = f'lifecycle cancellation reserve: {type(exc).__name__}: {exc}'
            pending_evidence.append(("requested", {"state": "requested",
                "expected_revision": expected_revision, "reason": reason}, requested_at))
            if self.cancellation_journal is not None:
                try:
                    receipt_id = self.cancellation_journal._begin(
                        before, expected_revision=expected_revision, reason=reason,
                        isolation_mode=self.isolation_mode, timeout_seconds=min(.1, remaining_control()))
                except Exception as exc:
                    evidence_errors.append(exc)
            self._lifecycle_context.uncertain = True
            try:
                authority = bounded_control(lambda timeout: self.kernel.cancel(
                    execution_id,
                    expected_revision=expected_revision,
                    reason=reason,
                    expected_supervision=expected_supervision,
                    timeout_seconds=timeout,
                    _expected_generation=(before.attempt, before.fence),
                ))
            except BaseException as exc:
                if not isinstance(exc, EffectRecoveryRequiredError) or exc._cancellation_snapshot is None:
                    # An arbitrary error may follow a commit. Preserve the facts
                    # without inferring authority from that error.
                    self._local_cancellation_diagnostics.capture_raised_operation(
                        cancellation_identity, pending_evidence, receipt_id, exc)
                    raise
                # Use the snapshot from the committed cancellation. A second
                # Kernel read could fail or block before local cleanup starts.
                authority = exc._cancellation_snapshot
                recovery_error = exc
            pending_evidence.append(("authority_revoked", {"state": "confirmed",
                "execution_revision": authority.revision, "execution_state": authority.state,
                "attempt": before.attempt, "fence": before.fence}, max(requested_at, authority.updated_at)))
            registration = self._process_registration_events.get(generation)
            if registration is not None:
                self._revoked_executions[generation] = "execution_cancelled"
            supervisor = self._process_supervisors.get(generation)
            with self._thread_lock:
                thread_authority = self._thread_authority_by_execution.get(generation)
        phase = "process_cleanup"
        try:
            try:
                if supervisor is not None and not supervisor.revoke("execution_cancelled"):
                    raise RuntimeError(
                        f"process supervisor for {execution_id} did not terminate"
                    )
                if registration is not None and not registration.wait(self._handler_start_timeout()):
                    raise RuntimeError(
                        f"process registration for {execution_id} did not settle after cancellation"
                    )
                if thread_authority is not None:
                    thread_authority.clear()
            finally:
                if supervisor is not None or registration is not None:
                    evidence_deadline = max(evidence_deadline, time.monotonic() + .25)
                # Neither independent telemetry nor its writer admission may
                # postpone local revocation. Preserve the original phase times.
                for stage, evidence, captured_at in pending_evidence:
                    record(stage, evidence, captured_at)
                pending_evidence.clear()
            if thread_authority is not None:
                local_state, local_code = "not_applicable", "thread_authority_is_not_thread_termination"
            elif getattr(registration, "cleanup_confirmed", False):
                local_state, local_code = "confirmed", "runtime_supervisor_reaped"
            elif before.attempt == 0:
                local_state, local_code = "not_applicable", "execution_never_claimed"
            else:
                local_state, local_code = "unknown", "no_local_supervisor_evidence"
                # A prior invocation may have reaped this exact supervisor and
                # delivered its receipt before its local registration vanished
                # (including across Runtime restart). A surviving Linux
                # subreaper can also leave exact containment and identity
                # evidence that the restarted host can independently check.
                remaining = control_deadline - time.monotonic()
                if (self.isolation_mode == "process" and self._settlement_journal is not None
                        and remaining > 0):
                    try:
                        note = self._settlement_journal._inspect_process_cleanup(
                            {"execution_id": execution_id, "attempt": before.attempt,
                             "fence": before.fence}, timeout_seconds=min(.02, remaining), include_posix_gone=True)
                        evidence = None if note is None else note.get("evidence")
                        if (type(evidence) is dict and evidence.get("state") == "confirmed"
                                and evidence.get("source") in _PROCESS_CLEANUP_SOURCES):
                            local_state, local_code = "confirmed", evidence["source"]
                    except Exception:
                        # An unavailable or malformed optional receipt must
                        # not invent proof or obstruct cancellation cleanup.
                        pass
            record(phase, {"state": local_state, "code": local_code})
            phase = "remote_cleanup"
            unresolved = self.recover_sandboxes(all_pages=True, execution_id=execution_id,
                                               max_fence=before.fence)
            failed = any(not item["cleanup_confirmed"] for item in unresolved)
            record(phase, {"state": "pending" if failed else "confirmed" if unresolved else "unknown",
                           "code": "sandbox_cleanup_checked", "reports": list(unresolved)})
            if failed:
                raise SandboxOutcomeUnknown("cancellation has not confirmed remote sandbox disposal")
        except BaseException as exc:
            record("failure", {"phase": phase, "type": type(exc).__name__, "message": str(exc)})
            raise
        if evidence_errors:
            record("failure", {"phase": "evidence_write", "type": type(evidence_errors[0]).__name__,
                "message": str(evidence_errors[0])})
            evidence_failure = RuntimeError("cancellation changed authority but its durable evidence could not be saved")
            if recovery_error is not None:
                # Preserve the exact authoritative recovery signal. Its cause
                # also reports the failed evidence contract after cleanup.
                evidence_failure.__cause__ = evidence_errors[0]
                raise recovery_error from evidence_failure
            raise evidence_failure from evidence_errors[0]
        if not self._lifecycle_context.evidence_lost:
            self._lifecycle_context.uncertain = False
        if recovery_error is not None:
            raise recovery_error
        return authority

    @contextmanager
    def _bounded_lifecycle(self, timeout_seconds: float, *, message: str = "execution control is busy; cancellation was not submitted"):
        if not self._lifecycle_lock.acquire(timeout=timeout_seconds):
            raise TimeoutError(message)
        try:
            yield
        finally:
            self._lifecycle_lock.release()

    def events_since(self, after_sequence: int, limit: int = 100):
        return self.kernel.events_since(after_sequence, limit)

    def pending_recoveries(self, *, limit: int = 100):
        return self.kernel.pending_recoveries(limit=limit)

    def reap(self):
        """Reap expired execution leases through the durable Kernel API."""

        self.recover_completions(_exclude_inflight=True)
        with self._lifecycle_lock:
            if self._closed:
                return []
            result = self.kernel.reap()
        self.recover_sandboxes()
        return result

    def recover_sandboxes(self, *, limit: int = 100, after_execution_id: str = "",
                          all_pages: bool = False, execution_id: str | None = None,
                          max_fence: int | None = None) -> tuple[dict[str, Any], ...]:
        """Retry disposal for inactive executions; never replay an uncertain launch.

        Effects still need an explicit application recovery decision. The journal
        retains collected results even when the Kernel effect commit was lost.
        """
        reports = []
        if (
            type(self.kernel) is SQLiteKernel
            and self.kernel.db_path != ":memory:"
            and not getattr(self.kernel, "_connection_closed", True)
            and journal_paths is _BASE_JOURNAL_PATHS
            and sqlite3.connect is _STDLIB_CONNECT
        ):
            try:
                with self.kernel._lock:
                    if not self.kernel._connection_closed:
                        with self.kernel._internal_maintenance_access(self.kernel._connection):
                            if self.kernel._connection.execute(
                                "SELECT 1 FROM sqlite_master WHERE name='runtime_sandbox_journals'"
                            ).fetchone() is None:
                                paths = ()
                            else:
                                paths = tuple(
                                    r[0] for r in self.kernel._connection.execute(
                                        "SELECT path FROM runtime_sandbox_journals ORDER BY path"
                                    )
                                )
                    else:
                        paths = journal_paths(self.kernel.db_path)
            except Exception:
                paths = journal_paths(self.kernel.db_path)
        else:
            paths = journal_paths(self.kernel.db_path)
        for path in paths:
            if not Path(path).is_file():
                reports.append({"execution_id": execution_id, "journal_path": path,
                                "cleanup_confirmed": False, "error": "sandbox_journal_missing"})
                continue
            try:
                # Never initialize an empty or replaced registered journal.
                check = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)
                try:
                    bound = check.execute("SELECT store_id FROM sandbox_meta").fetchone()[0]
                    if bound != self._sandbox_store_id:
                        raise ValueError("sandbox journal store binding differs")
                finally:
                    check.close()
                journal = SandboxJournal(path, durability=self.durability)
            except Exception as exc:
                reports.append({"execution_id": execution_id, "journal_path": path,
                                "cleanup_confirmed": False, "error": type(exc).__name__})
                continue
            cursor = after_execution_id
            while True:
                if execution_id is None:
                    records = journal.pending(after_execution_id=cursor, limit=limit)
                else:
                    record = journal.get(execution_id)
                    records = (record,) if record is not None and not record["cleanup_confirmed"] else ()
                for record in records:
                    confirmed, error = False, None
                    try:
                        snapshot = self.kernel.get(record["execution_id"])
                        if snapshot.state in {"leased", "running"}:
                            continue
                        handler = self.handlers.get((record["handler_id"], record["handler_contract_version"]))
                        if not isinstance(handler, SandboxHandler) or handler.journal_path != path:
                            error = "sandbox_handler_unavailable"
                        elif (snapshot.command.handler_id, snapshot.command.handler_contract_version) != (
                                record["handler_id"], record["handler_contract_version"]):
                            error = "sandbox_execution_binding_mismatch"
                        elif (handler.backend.name, handler.backend.revision) != (
                                record["backend_name"], record["backend_revision"]):
                            error = "sandbox_backend_revision_unavailable"
                        else:
                            confirmed = handler.cleanup(record["execution_id"],
                                operation_key=record["operation_key"], max_fence=max_fence)
                    except Exception as exc:
                        error = type(exc).__name__
                    reports.append({"execution_id": record["execution_id"],
                                    "cleanup_confirmed": confirmed, "error": error})
                if execution_id is not None or not all_pages or len(records) < limit:
                    break
                cursor = records[-1]["execution_id"]
        return tuple(reports)

    def _assert_registry_current(self) -> None:
        current = registry_revision(self.handlers)
        if current != self.registry_revision:
            raise RegistryRevisionMismatchError(
                "handler implementation state changed after registry binding"
            )

    def _begin_process_execution(self, lease: ExecutionLease) -> None:
        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
            self._process_registration_events[(lease.execution_id, lease.attempt, lease.fence)] = _ProcessRegistration()

    def _finish_process_execution(self, lease: ExecutionLease) -> None:
        with self._lifecycle_lock:
            generation = (lease.execution_id, lease.attempt, lease.fence)
            registration = self._process_registration_events.pop(generation, None)
            self._revoked_executions.pop(generation, None)
            if registration is not None:
                registration.set()

    def _acquire_thread_slot(self, *, child: bool = False, force_thread: bool = False) -> threading.BoundedSemaphore | bool:
        if not force_thread and self.isolation_mode != "thread":
            return True
        self._release_completed_thread_slots()
        with self._thread_lock:
            if self._closed or self._thread_slots is None:
                return False
            slots = self._child_thread_slots if child else self._thread_slots
            return slots if slots.acquire(blocking=False) else False

    def _release_thread_slot(
        self,
        *,
        child: bool = False,
        force_thread: bool = False,
        slot_semaphore: threading.BoundedSemaphore | bool | None = None,
    ) -> None:
        if not force_thread and self.isolation_mode != "thread" and slot_semaphore in (None, True, False):
            return
        if isinstance(slot_semaphore, threading.BoundedSemaphore):
            slot_semaphore.release()
            return
        with self._thread_lock:
            if self._thread_slots is not None:
                slots = self._child_thread_slots if child else self._thread_slots
                slots.release()

    def _thread_finished(
        self, authority: threading.Event, generation: tuple[str, int, int],
        *, deadline: float | None = None,
    ) -> bool:
        # Mark completion before bounded lock admission so deferred cleanup
        # retains an identity that the existing settlement loop can revisit.
        with self._thread_lock:
            if authority not in self._thread_authorities:
                return False
            self._thread_done.add(generation)
        deadline = time.monotonic() + .1 if deadline is None else deadline
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not self._lifecycle_lock.acquire(timeout=remaining):
            return False
        try:
            # Follow lifecycle -> thread ordering, matching stop/close.
            with self._thread_lock:
                if authority not in self._thread_authorities or generation in self._completion_owner_cleanup:
                    return False
                context = self._thread_contexts.get(generation)
                if (self._execution_observation_pending(*generation)
                        or (context is not None and self._context_observation_pending(context))):
                    return False
                return True
        finally:
            self._lifecycle_lock.release()

    def _finalize_thread(self, authority: threading.Event, generation: tuple[str, int, int],
                         *, deadline: float | None = None) -> None:
        # Reserve this generation for the entire cleanup call. A concurrent
        # sweep must not release its capacity while that call is still running,
        # nor drop a re-check after a concurrent caller observed stale state.
        effective_deadline = time.monotonic() + .1 if deadline is None else deadline
        tid = threading.get_ident()
        done_event = threading.Event()
        ticket = (tid, done_event)
        acquired_ticket = False
        try:
            while True:
                with self._thread_lock:
                    release_state = self._thread_release_state.get(authority)
                    if authority not in self._thread_authorities and release_state is None:
                        return
                    existing = self._thread_finalizing.get(authority)
                    if existing is None:
                        self._thread_done.add(generation)
                        self._thread_finalizing[authority] = ticket
                        acquired_ticket = True
                        break
                    existing_tid, existing_done = existing
                    if existing_tid == tid or self._lifecycle_lock._is_owned():
                        return
                remaining = effective_deadline - time.monotonic()
                if remaining <= 0 or not existing_done.wait(remaining):
                    return
            if release_state is not None and release_state[0] == 'unknown':
                return
            while True:
                if release_state is None and not self._thread_finished(authority, generation, deadline=effective_deadline):
                    status_fn = getattr(self.kernel, "_budget_sample_status", None)
                    k_lock = getattr(self.kernel, "_lock", None)
                    if (
                        not self._lifecycle_lock._is_owned()
                        and callable(status_fn)
                        and k_lock is not None
                        and getattr(self.kernel, "_transaction_cleanup_unknown", None) is None
                        and status_fn(generation[0]) is None
                    ):
                        rem = effective_deadline - time.monotonic()
                        if rem > 0 and k_lock.acquire(timeout=rem):
                            k_lock.release()
                            if time.monotonic() < effective_deadline:
                                continue
                    return
                remaining = effective_deadline - time.monotonic()
                if remaining <= 0 or not self._lifecycle_lock.acquire(timeout=remaining):
                    return
                retry_busy_kernel = False
                k_lock = getattr(self.kernel, "_lock", None)
                try:
                    with self._thread_lock:
                        release_state = self._thread_release_state.get(authority)
                        if authority not in self._thread_authorities and release_state is None:
                            return
                        context = self._thread_contexts.get(generation)
                        if (self._execution_observation_pending(*generation)
                                or (context is not None and self._context_observation_pending(context))):
                            status_fn = getattr(self.kernel, "_budget_sample_status", None)
                            if (
                                callable(status_fn)
                                and k_lock is not None
                                and getattr(self.kernel, "_transaction_cleanup_unknown", None) is None
                                and status_fn(generation[0]) is None
                                and time.monotonic() < effective_deadline
                            ):
                                retry_busy_kernel = True
                            else:
                                return
                        if not retry_busy_kernel:
                            if release_state is None:
                                # Once release has been attempted its outcome can be
                                # ambiguous under interruption. Never repeat it unless
                                # the original call positively returned.
                                self._thread_release_state[authority] = ('unknown', generation)
                                slots = self._thread_slot_by_authority.get(authority)
                                if slots is not None:
                                    slots.release()
                                self._thread_release_state[authority] = ('released', generation)
                            elif release_state[0] == 'unknown':
                                return
                            self._thread_contexts.pop(generation, None)
                            self._thread_completion_gates.pop(authority, None)
                            self._thread_slot_by_authority.pop(authority, None)
                            self._thread_authorities.discard(authority)
                            if self._thread_authority_by_execution.get(generation) is authority:
                                del self._thread_authority_by_execution[generation]
                            self._thread_done.discard(generation)
                            self._thread_release_state.pop(authority, None)
                            return
                finally:
                    self._lifecycle_lock.release()
                rem = effective_deadline - time.monotonic()
                if k_lock is None or rem <= 0 or not k_lock.acquire(timeout=rem):
                    return
                k_lock.release()
                if time.monotonic() >= effective_deadline:
                    return
        finally:
            if acquired_ticket:
                with self._thread_lock:
                    if self._thread_finalizing.get(authority) is ticket:
                        del self._thread_finalizing[authority]
                done_event.set()

    def _retry_completion_owner_cleanup(self, generation=None, *, deadline=None,
                                        suppress_interruption=False) -> None:
        # Never retain a capability as active after the callable ends. Do not
        # hold the runtime thread lock while acquiring the Kernel lock.
        deadline = time.monotonic() + .1 if deadline is None else deadline
        with self._thread_lock:
            obligations = tuple(self._completion_owner_cleanup.items())
        for key, obligation in obligations:
            if generation is not None and key != generation:
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            future = obligation['future']
            if future is None or not future.done():
                continue
            try:
                obligation['owner'].revoked = True
                obligation['active'].clear()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.kernel._release_handler_completion_owner(
                    obligation['owner'], timeout_seconds=min(.1, remaining))
            except BaseException as error:
                try:
                    self._diagnostic_errors[key[0]] = (
                        f"handler completion owner release: {type(error).__name__}: {error}")
                except BaseException:
                    pass
                if not suppress_interruption and not isinstance(error, Exception):
                    raise
                continue
            with self._thread_lock:
                if self._completion_owner_cleanup.get(key) is obligation:
                    del self._completion_owner_cleanup[key]
                if not self._completion_owner_cleanup and self._stop_event.is_set():
                    wakeup = getattr(self, "_settlement_wakeup", None)
                    if wakeup is not None:
                        wakeup.set()

    def _release_completed_thread_slots(self, *, deadline: float | None = None,
                                        suppress_interruption: bool = False) -> None:
        deadline = time.monotonic() + .1 if deadline is None else deadline
        self._retry_completion_owner_cleanup(deadline=deadline, suppress_interruption=suppress_interruption)
        with self._thread_lock:
            done = [(generation, self._thread_authority_by_execution.get(generation))
                    for generation in self._thread_done]
            done.extend((generation, authority) for authority, (_, generation)
                        in self._thread_release_state.items())
            live_thread_exec_ids = (
                ()
                if self._stop_event.is_set() or self._stop_requested.is_set() or self._closed
                else tuple({
                    gen[0]
                    for gen, auth in self._thread_authority_by_execution.items()
                    if gen not in self._thread_done
                    and auth not in self._thread_release_state
                    and auth.is_set()
                })
            )
        for generation, authority in done:
            if time.monotonic() >= deadline:
                return
            if authority is not None:
                with self._thread_lock:
                    context = self._thread_contexts.get(generation)
                if (context is not None and context._observation_closed
                        and context._budget_capture is not None and context._budget_capture._pending is not None):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return
                    context._finish_budget_checkpoint(timeout=remaining)
        if self.kernel._budget_samples_pending() and time.monotonic() < deadline:
            if live_thread_exec_ids and "_drain_budget_samples" not in vars(self.kernel):
                self.kernel._drain_budget_samples(deadline, exclude_execution_ids=live_thread_exec_ids)
            elif not live_thread_exec_ids:
                self.kernel._drain_budget_samples(deadline)
        for generation, authority in done:
            if time.monotonic() >= deadline:
                return
            if authority is not None:
                self._finalize_thread(authority, generation, deadline=deadline)

    def _handler_start_timeout(self) -> float:
        return max(5.0, min(self.lease_seconds, 30.0))

    @staticmethod
    def _wait_for_thread_start(started: threading.Event, deadline: float) -> bool:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return started.is_set()
            if started.wait(remaining):
                return True
            # A timed OS wait may return before the monotonic cutoff.

    @staticmethod
    def _storage_contention(error: Exception) -> bool:
        return is_sqlite_contention(error)

    def _prepare_handler_admission(self, lease: ExecutionLease):
        """Retry short control collisions within one original startup window."""
        deadline = time.monotonic() + self._handler_start_timeout()
        inherited = None
        last_error = None
        capture = _KernelBudgetCapture(self.kernel, lease.execution_id)
        while not self._stop_event.is_set():
            try:
                if inherited is None:
                    inherited = self.kernel._prepare_handler_entry(lease,
                        timeout_seconds=min(.1, max(.001, deadline - time.monotonic())))
                sample = sample_clock(wall_time=inherited.checkpoint.wall_at)
                projected = inherited.view(sample=sample)
                if (projected.clock_status == "trusted" and projected.remaining_work_seconds is not None
                        and projected.remaining_work_seconds <= 0):
                    return None, {"kind": "timeout", "phase": "entry_authority",
                        "limiting_source": projected.limiting_source, "effect_ids": [],
                        "budget_envelope": inherited.to_dict(), "details": projected.to_dict()}, deadline
                original_bound = inherited.deadline_monotonic(hard=True, sample=sample)
                if original_bound is not None:
                    deadline = min(deadline, original_bound)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                inherited = capture(inherited, timeout_seconds=min(.1, remaining))
                sample = sample_clock(wall_time=inherited.checkpoint.wall_at)
                view = inherited.view(sample=sample)
                if view.clock_status != "trusted":
                    raise BudgetClockUnknownError(view.unknown_reason)
                inherited = inherited.recheckpoint(sample=sample)
                bound = inherited.deadline_monotonic(hard=True, sample=sample)
                if bound is not None:
                    deadline = min(deadline, bound)
                if view.remaining_work_seconds is not None and view.remaining_work_seconds <= 0:
                    return None, {"kind": "timeout", "phase": "entry_authority",
                        "limiting_source": view.limiting_source, "effect_ids": [],
                        "budget_envelope": inherited.to_dict(), "details": view.to_dict()}, deadline
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                return inherited, None, deadline
            except Exception as exc:
                captured = getattr(exc, "budget_sample_envelope", None)
                if inherited is not None and captured is not None:
                    inherited = inherited.with_clock_floor(captured.checkpoint)
                last_error = exc
                deadline_fact = exc._budget_deadline if isinstance(exc, CASConflictError) else None
                if (isinstance(deadline_fact, Mapping) and deadline_fact.get("source") == "run"
                        and all(type(deadline_fact.get(name)) in (int, float)
                            for name in ("deadline_at", "observed_at"))):
                    try:
                        expired = (math.isfinite(deadline_fact["deadline_at"])
                            and math.isfinite(deadline_fact["observed_at"])
                            and deadline_fact["observed_at"] >= deadline_fact["deadline_at"])
                    except (OverflowError, ValueError):
                        expired = False
                    if expired:
                        return None, {"kind": "timeout", "code": "execution_deadline_exhausted",
                            "message": str(exc), "control_error": True, "phase": "entry_authority",
                            "limiting_source": "run", "effect_ids": [],
                            "details": {**_control_error_details(exc),
                                "deadline": dict(deadline_fact)}}, deadline
                competing_sample = (isinstance(exc, BudgetClockUnknownError)
                                    and str(exc) == "budget_clock_sample_unresolved:sampling")
                if not competing_sample and not self._storage_contention(exc) and not isinstance(exc, TimeoutError):
                    return None, {"kind": "error", "code": "budget_clock_unknown" if isinstance(
                        exc, BudgetClockUnknownError) else "entry_admission_failed",
                        "message": str(exc), "retryable": False, "control_error": True,
                        "details": {"cause": type(exc).__name__, "phase": "entry_admission"},
                        "effect_ids": []}, deadline
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._stop_event.wait(min(.01, remaining))
        if self._stop_event.is_set():
            return None, {"kind": "authority_revoked", "reason": "runtime_closed", "effect_ids": []}, deadline
        return None, {"kind": "error", "code": "entry_admission_timeout",
            "message": "handler admission exceeded its startup window", "retryable": False,
            "control_error": True, "_sdk_not_invoked": True,
            "details": {"phase": "entry_admission",
                "cause": None if last_error is None else type(last_error).__name__,
                "error": None if last_error is None else str(last_error)}, "effect_ids": []}, deadline

    def _call_capture_completion_time(self, outcome: dict[str, Any], context: HandlerContext, *,
                                      serialized: bool = False,
                                      work_deadline: float | None = None) -> None:
        fn = _capture_completion_time
        sig_target = getattr(fn, "side_effect", None)
        inspect_fn = sig_target if callable(sig_target) else fn
        try:
            params = inspect.signature(inspect_fn).parameters
            accepts_varkw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
        except (ValueError, TypeError):
            params = {}
            accepts_varkw = False
        kwargs: dict[str, Any] = {}
        if accepts_varkw or "serialized" in params:
            kwargs["serialized"] = serialized
        if accepts_varkw or "work_deadline" in params:
            kwargs["work_deadline"] = work_deadline
        elif work_deadline is not None:
            context._serialized_work_deadline = work_deadline
        try:
            fn(outcome, context, **kwargs)
        finally:
            if "work_deadline" not in kwargs and hasattr(context, "_serialized_work_deadline"):
                try:
                    delattr(context, "_serialized_work_deadline")
                except AttributeError:
                    pass

    def _admit_delivery_claim(self, lease: ExecutionLease) -> str:
        """Confirm both sides of the exact pre-entry binding before invocation."""
        activation = self._delivery_activation
        deadline = time.monotonic() + self._handler_start_timeout()
        intent_id = uuid.uuid4().hex
        intent = activation.record_preentry_intent(intent_id, lease, deadline_at=deadline)
        journal = getattr(activation, "_journal", None)
        if (type(activation) is SettlementIntentActivation
                and "inspect_preentry_intent" not in vars(activation)
                and SettlementIntentActivation.inspect_preentry_intent is _BASE_SIA_INSPECT_PREENTRY
                and type(journal) is SettlementJournal
                and "record_preentry_intent" not in vars(journal)
                and "_read_preentry_intent" not in vars(journal)
                and SettlementJournal.record_preentry_intent is _BASE_SJ_RECORD_PREENTRY):
            if (intent.get('oversized')
                    or (intent['execution_id'], intent['attempt'], intent['fence']) != (lease.execution_id, lease.attempt, lease.fence)):
                raise StorageIsolationError('delivery journal intent is unconfirmed')
        else:
            observed = activation.inspect_preentry_intent(intent_id, deadline_at=deadline)
            if observed != intent or intent.get('oversized'):
                raise StorageIsolationError('delivery journal intent is unconfirmed')
        binding = activation._journal._intent_binding
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('delivery registration deadline elapsed')
        self._last_delivery_intent_registered = (lease.execution_id, lease.attempt, lease.fence)
        self.kernel._register_completion_intent(lease, intent_id=intent_id,
            kernel_store_id=binding[0], runtime_source_id=binding[1], journal_path=binding[2],
            journal_incarnation_id=binding[3], timeout_seconds=remaining)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('delivery registration readback deadline elapsed')
        registration = self.kernel._get_completion_intent(intent_id, timeout_seconds=remaining)
        if (registration is None or json.loads(registration['lease_json']) != lease.to_dict()
                or tuple(registration[k] for k in ('kernel_store_id', 'runtime_source_id',
                    'journal_path', 'journal_incarnation_id')) != binding):
            raise StorageIsolationError('delivery registration is unconfirmed')
        return intent_id

    @contextmanager
    def _delivery_decision_guard(self, *, timeout_seconds=.1, _admission_failure=None):
        activation = self._delivery_activation
        if activation is None:
            yield
            return
        acquired = False
        try:
            acquired = activation._condition.acquire(timeout=max(0, timeout_seconds))
            if not acquired:
                error = TimeoutError('delivery decision ownership is busy')
                if _admission_failure is not None:
                    _admission_failure.append(error)
                raise error
            if (activation._state != 'open' or self._delivery_ticket not in activation._tickets
                    or activation._journal is not self._delivery_reconciler._borrowed_journal
                    or activation._participant is not self._delivery_reconciler._borrowed_participant):
                raise StorageIsolationError('delivery activation ownership is unavailable')
            yield
        finally:
            if acquired:
                activation._condition.release()

    def _handler_or_error(
        self, command: ExecutionCommandV2
    ) -> tuple[Optional[Handler], Optional[ExecutionError]]:
        key = (command.handler_id, command.handler_contract_version)
        if not self._binding_matches(command):
            return None, ExecutionError(
                code="registry_revision_mismatch",
                message="command binding does not match its specific handler",
                retryable=False, details={"handler_id": command.handler_id},
            )
        handler = self.handlers.get(key)
        if handler is not None:
            return handler, None
        same_id = any(handler_id == command.handler_id for handler_id, _ in self.handlers)
        if same_id:
            error = HandlerContractMismatchError(
                f"no exact contract version {command.handler_contract_version} for {command.handler_id}"
            )
            code = "handler_contract_mismatch"
        else:
            error = HandlerUnavailableError(f"no handler registered for {command.handler_id}")
            code = "handler_unavailable"
        return None, ExecutionError(
            code=code,
            message=str(error),
            retryable=False,
            details={
                "handler_id": command.handler_id,
                "handler_contract_version": command.handler_contract_version,
            },
        )

    def _invoke_process(
        self,
        handler: Handler,
        command: ExecutionCommandV2,
        lease: ExecutionLease,
    ) -> dict[str, Any]:
        generation = (lease.execution_id, lease.attempt, lease.fence)
        prepared_budget, preparation_error, startup_deadline = self._prepare_handler_admission(lease)
        if preparation_error is not None:
            self._notify_process_cleanup(lease, state="not_invoked")
            self._diagnostic_note(lease, "process_cleanup", {
                "state": "not_invoked", "source": "runtime_admission_denied"})
            return preparation_error
        # A crash after this receipt and before registration leaves an explicit
        # unknown; the receipt itself is not evidence that a process started.
        # Strict mode requires the exact-generation obligation to be durable
        # before spawn. The explicit compatibility opt-out cannot promise
        # restart discovery when the journal is unavailable.
        saved = False
        if self._settlement_journal is not None:
            saved = self._diagnostic_note(lease, "supervisor_spawn_intent", {
                "source": "runtime_pre_spawn", "cleanup": "unknown"},
                timeout_seconds=max(.000001, startup_deadline-time.monotonic()))
        if self.require_durable_cleanup_intent and not saved:
            return {"kind": "error", "code": "cleanup_obligation_unavailable",
                    "message": "supervisor cleanup obligation could not be durably recorded",
                    "retryable": False, "control_error": True, "effect_ids": [], "details": {}}
        if time.monotonic() >= startup_deadline:
            return {"kind": "error", "code": "entry_admission_timeout",
                    "message": "handler startup window elapsed before supervisor registration",
                    "retryable": False, "control_error": True, "_sdk_not_invoked": True,
                    "effect_ids": [], "details": {}}
        obligation_registered = False
        try:
            self.kernel.register_supervisor_obligation(lease,
                timeout_seconds=max(.000001, startup_deadline-time.monotonic()))
            obligation_registered = True
        except Exception as exc:
            self._diagnostic_note(lease, "supervisor_obligation_registration_failed", {
                "source": "kernel_pre_spawn", "cleanup": "not_invoked",
                "registration": "unknown", "error_type": type(exc).__name__})
            if self.require_durable_cleanup_intent:
                return {"kind": "error", "code": "cleanup_obligation_unavailable",
                        "message": "kernel supervisor obligation could not be durably registered",
                        "retryable": False, "control_error": True, "effect_ids": [], "details": {},
                        "budget_envelope": None if prepared_budget is None else prepared_budget.to_dict(),
                        "_sdk_supervisor_not_invoked": True,
                        "_sdk_supervisor_registration_uncertain": True}
        if time.monotonic() >= startup_deadline:
            return {"kind": "error", "code": "entry_admission_timeout",
                    "message": "handler startup window elapsed before process spawn",
                    "retryable": False, "control_error": True, "_sdk_not_invoked": True,
                    "effect_ids": [], "details": {},
                    "budget_envelope": None if prepared_budget is None else prepared_budget.to_dict(),
                    "_sdk_supervisor_not_invoked": obligation_registered}
        entry_errors: list[Exception] = []
        entry_ack: dict[str, Any] = {}
        native_cleanup_confirmed = False
        native_result_accepted = False
        native_result_captured_pending = False
        native_not_invoked = False
        native_preentry_refusal = False

        def acknowledge_entry(packet: dict[str, Any]) -> None:
            entry_ack.update(packet)
            self._diagnostic_note(lease, "handler_entered", packet)
            if self.observation_journal is not None:
                try:
                    identity = self._observation_identity(lease)
                    self.observation_journal.register_process(identity, "worker", role="worker",
                        pid=packet.get("worker_pid"), birth_identity=packet.get("birth_identity"),
                        namespace=packet.get("namespace"), source="worker_self_report")
                    self.observation_journal.observe_process(identity, "worker", "alive",
                        evidence=packet.get("process_evidence", {}))
                except Exception as exc:
                    self._observation_error = f"{type(exc).__name__}: {exc}"
            if packet.get("entry_confirmed") is not True:
                try:
                    self.kernel.confirm_handler_entry(lease, BudgetEnvelope.from_dict(packet["budget_envelope"]))
                except Exception as exc:
                    entry_errors.append(exc)

        def register(supervisor: Any) -> bool:
            with self._lifecycle_lock:
                # Retain even when authority was revoked during startup: a
                # failed termination still needs an exact-generation owner.
                self._process_supervisors[generation] = supervisor
                reason = self._revoked_executions.pop(generation, None)
                if reason is None and (
                    self._closed or self._stop_event.is_set()
                ):
                    reason = "runtime_closed"
            # A started supervisor is now owned by this exact execution even
            # when cancellation won the start/register race. This note is a
            # registration fact, not a claim of readiness or cleanup.
            self._diagnostic_note(lease, "supervisor_registered", {
                "source": "runtime_registration", "revocation_requested": reason is not None})
            if reason is None:
                with self._lifecycle_condition:
                    recorder = self._execution_recorders.get(generation)
                if recorder is not None:
                    recorder.observe_process(supervisor, role="supervisor", process_id="supervisor")
                    recorder.phase("worker_created")
                return True
            # The caller that requested cancellation waits for the outer
            # invocation to finish.  Do the kill synchronously here so a
            # process which wins the start/register race cannot run with
            # revoked authority.
            supervisor.revoke(reason)
            return False

        def unregister(supervisor: Any) -> None:
            with self._lifecycle_lock:
                if self._process_supervisors.get(generation) is supervisor:
                    del self._process_supervisors[generation]
                self._revoked_executions.pop(generation, None)

        def cleanup_confirmed() -> None:
            nonlocal native_cleanup_confirmed
            native_cleanup_confirmed = True
            # Publish the exact reap fact before optional observation work.
            # If storage is busy, the lifecycle outbox retains it for retry.
            self._diagnostic_note(lease, "process_cleanup", {
                "state": "confirmed", "source": "runtime_supervisor_reaped"}, timeout_seconds=0)
            wakeup = getattr(self, "_settlement_wakeup", None)
            if wakeup is not None:
                wakeup.set()
            with self._lifecycle_lock:
                registration = self._process_registration_events.get(generation)
                if registration is not None:
                    registration.cleanup_confirmed = True
                    registration.set()
            if os.name == "nt" and self._settlement_journal is not None:
                # The parent owns the Windows Job containment fact. Use the
                # lifecycle outbox so an unacknowledged write can be retried.
                self._diagnostic_note(lease, "worker_tree_cleanup_observed", {
                    "state": "confirmed", "source": "windows_job_containment"}, timeout_seconds=0)
            self._notify_process_cleanup(lease, state="confirmed")
            self._activity_phase(lease, "process_cleanup", state="confirmed", source="runtime_supervisor_reaped")
            if self.observation_journal is not None and entry_ack:
                try:
                    self.observation_journal.observe_process(self._observation_identity(lease), "worker", "exited",
                        evidence={"source": "runtime_supervisor_reaped", "cleanup": "confirmed"})
                except Exception as exc:
                    self._observation_error = f"{type(exc).__name__}: {exc}"

        invoke = invoke_process_handler
        if os.name == "nt":
            from ._windows_runtime import invoke_windows_handler
            invoke = invoke_windows_handler
        supervisor_options = {}
        if os.name != "nt" and prepared_budget is not None:
            supervisor_options["admitted_startup_deadline"] = startup_deadline
        if os.name != "nt" and self._settlement_journal is not None:
            supervisor_options["settlement_binding"] = {
                "path": self._settlement_journal.path,
                "source_id": self._settlement_journal.source_id,
                "kernel_path": self._settlement_journal.kernel_path,
            }
        def worker_phase(phase: str, details: dict[str, Any]) -> None:
            nonlocal native_result_accepted, native_result_captured_pending, native_not_invoked, native_preentry_refusal
            if phase == 'supervisor_result_accepted':
                native_result_accepted = True
            elif phase == 'supervisor_result_captured_pending_checkpoint':
                native_result_captured_pending = True
            elif phase == 'supervisor_not_invoked':
                native_not_invoked = True
            elif phase == 'supervisor_preentry_refusal_contained':
                native_preentry_refusal = True
            self._activity_phase(lease, phase, **details)
            # These observer callbacks run before the parent's registration
            # can retire or its original result can settle. Retain each fact
            # in order, but leave optional storage I/O to the owned drain.
            # Claim and pre-spawn durable obligations remain synchronous.
            self._diagnostic_note(lease, phase, details, timeout_seconds=0)
            if (phase == "supervisor_outcome_observed"
                    and details.get("state") == "unknown"
                    and "outcome_json" not in details):
                # No bounded copy exists to retry; do not admit another
                # attempt for this execution in the current Runtime.
                with self._diagnostic_pending_lock:
                    key = (lease.execution_id, lease.attempt, lease.fence)
                    if (key not in self._diagnostic_unknown_handoffs and
                            len(self._diagnostic_unknown_handoffs) >= self._diagnostic_pending_capacity):
                        self._diagnostic_pending_overflow = True
                    else:
                        self._diagnostic_unknown_handoffs.add(key)
        parent_budget_owner = _KernelBudgetCapture(self.kernel, lease.execution_id, lease=lease)
        outcome = invoke(
            db_path=self.kernel.db_path,
            durability=self.durability,
            handler=handler,
            command=command,
            lease=lease,
            now=self._now,
            start_timeout=max(.001, startup_deadline - time.monotonic()),
            on_started=register,
            on_finished=unregister,
            on_cleanup_confirmed=cleanup_confirmed,
            budget_envelope=prepared_budget,
            capture_budget=parent_budget_owner,
            service_spec=self._call_service_spec(lease, isolation="process"),
            authority_verifier=self._authority_verifier,
            worker_credential=self._worker_credential,
            on_entered=acknowledge_entry,
            on_phase=worker_phase,
            **supervisor_options,
        )
        # Overwrite any handler-provided field: only this invocation's
        # supervisor and reaping callbacks own the observation.
        outcome = {**outcome, '_sdk_supervisor_completion_confirmed':
                   native_cleanup_confirmed and native_result_accepted
                   and (not native_preentry_refusal or obligation_registered),
                   '_sdk_supervisor_cleanup_confirmed': native_cleanup_confirmed,
                   '_sdk_supervisor_completion_pending_checkpoint':
                   native_cleanup_confirmed and native_result_captured_pending,
                   '_sdk_supervisor_not_invoked': native_not_invoked and obligation_registered}
        checkpoint = (outcome.get('budget_checkpoint') or {}).get('parent')
        if (native_cleanup_confirmed and native_result_captured_pending
                and type(checkpoint) is dict and checkpoint.get('reason') == 'owner_admission_busy'
                and checkpoint.get('captured_envelope') is None and type(checkpoint.get('token')) is str):
            with self._settlement_inflight_lock:
                if len(self._pending_parent_budget_owners) < self._pending_settlements.capacity:
                    self._pending_parent_budget_owners[generation] = (parent_budget_owner, lease, checkpoint['token'])
        if (native_preentry_refusal and native_cleanup_confirmed and not entry_ack
                and 'supervisor_cleanup' not in (outcome.get('budget_capture_error') or {})):
            decision_deadline = _monotonic_deadline(.1)
            def decision_remaining():
                remaining = decision_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('preentry monitor decision window elapsed')
                return remaining
            try:
                with self._bounded_lifecycle(decision_remaining()), \
                        self._delivery_decision_guard(timeout_seconds=decision_remaining()):
                    def check_preentry_owner():
                        if (self._closed or self._stop_event.is_set() or self._stop_requested.is_set()
                                or not self._lifecycle_lock._is_owned()):
                            raise StorageIsolationError('preentry monitor authority was revoked')
                    check_preentry_owner()
                    # This is a new refusal decision. Kernel supplies its
                    # serialized decision time, never a worker return time.
                    candidate = self._outcome_result(command, lease, lease.expires_at, {
                        'kind': 'timeout', 'completed_at': lease.expires_at,
                        'code': 'execution_deadline_exhausted',
                        'message': 'original execution deadline elapsed before entry confirmation',
                        'effect_ids': [], 'details': {'source': 'live_preentry_refusal'}})
                    decided = self.kernel._complete_preentry_timeout(
                        lease, candidate, authority_check=check_preentry_owner,
                        strict_deadline=decision_deadline)
                    if decided.result is not None:
                        outcome['_sdk_kernel_committed_result'] = decided.result.to_dict()
            except Exception as error:
                outcome['_sdk_completion_decision_error'] = {
                    'phase': 'preentry_refusal', 'exception_type': type(error).__name__}
        from .scripts import SCRIPT_HANDLER_ID, SCRIPT_HANDLER_VERSION, script_handler
        if (handler is script_handler
                and (command.handler_id, command.handler_contract_version)
                == (SCRIPT_HANDLER_ID, SCRIPT_HANDLER_VERSION)
                and native_cleanup_confirmed):
            try:
                identity = self._observation_identity(lease).to_dict()
                marker = {"identity": identity, "cleanup_confirmed": True}
            except Exception as exc:
                # Optional observation limits cannot reject a valid business
                # command after its native outcome has already been observed.
                error = f"{type(exc).__name__}: {exc}"
                self._observation_error = error
                marker = {"identity": None, "cleanup_confirmed": True,
                          "identity_unknown_reason": error.encode("utf-8")[:512].decode("utf-8", "ignore")}
            outcome = {**outcome, "script_output_recovery": marker}
        if entry_errors and entry_ack:
            try:
                self.kernel.confirm_handler_entry(lease, BudgetEnvelope.from_dict(entry_ack["budget_envelope"]))
                entry_errors.clear()
            except Exception as exc:
                entry_errors[:] = [exc]
        if entry_errors and outcome.get("kind") == "ok":
            outcome = {**outcome, "kind": "error", "code": "entry_confirmation_unknown",
                "message": "handler entry could not be durably confirmed", "retryable": False,
                "control_error": True, "details": {**_control_error_details(entry_errors[0]),
                    "business_outcome": outcome}}
        if isinstance(handler, SandboxHandler):
            if native_cleanup_confirmed:
                try:
                    confirmed = handler.cleanup(command.execution_id, max_fence=lease.fence)
                except Exception:
                    confirmed = False
            else:
                confirmed = False
            if not confirmed:
                if outcome.get("kind") in {"recovery_required", "authority_revoked"}:
                    return outcome
                # Disposal can fail after execution was already committed, or
                # after the worker died in the gap before preparing disposal.
                # Park a *disposal* effect, never request recovery of a committed
                # execution effect.
                current = self.kernel.get(command.execution_id)
                if current.state != "running" or current.lease is None or current.lease.fence != lease.fence:
                    return outcome
                record = handler.journal().get(command.execution_id)
                if record is None:
                    raise SandboxOutcomeUnknown("sandbox cleanup failed without a lifecycle record")
                unfinished = self.kernel.effect_ids_for_attempt(
                    command.execution_id, lease.attempt, lease.fence,
                    states={"prepared", "performing", "indeterminate"})
                if unfinished:
                    effect_id = unfinished[0]
                else:
                    effect_id = handler.effect_id(command.execution_id) + ":dispose:" + record["operation_key"]
                    effect = self.kernel.prepare_effect(lease, effect_id=effect_id, name="sandbox.dispose",
                        request={"operation_key": record["operation_key"], "backend_name": handler.backend.name,
                                 "backend_revision": handler.backend.revision})
                    if effect.state == "committed":
                        raise SandboxOutcomeUnknown("committed disposal contradicts the sandbox journal")
                return {"kind": "recovery_required", "effect_id": effect_id, "effect_ids": []}
        return outcome

    def _notify_process_cleanup(self, lease: ExecutionLease, *, state: str) -> None:
        observer = self._process_cleanup_observer
        if observer is None:
            return
        try:
            observer({"execution_id": lease.execution_id, "attempt": lease.attempt,
                      "fence": lease.fence, "state": state})
        except Exception as exc:
            self._diagnostic_errors[lease.execution_id] = (
                f"cleanup observer: {type(exc).__name__}: {exc}")

    def _complete_live_owned_candidate(self, owner, lease, candidate, captured_return,
                                       *, active, deadline, late_handoff):
        """Retry only positively unstarted completion admission, while still live."""
        def check_admission_authority():
            if (not active.is_set() or self._stop_event.is_set() or self._stop_requested.is_set()
                    or owner.revoked):
                raise StorageIsolationError('owned completion admission authority ended')
            return deadline

        first_attempt = True
        while True:
            if (deadline is None or (not first_attempt and time.monotonic() >= deadline)
                    or not active.is_set() or self._stop_event.is_set() or self._stop_requested.is_set()):
                return None
            # An on-time captured return retains its existing first decision
            # opportunity after slow effect collection. Additional admission
            # attempts never acquire that privilege or extend the work budget.
            late_first = first_attempt and time.monotonic() >= deadline
            evidence, guard_evidence, delivery_evidence = [], [], []
            attempt_deadline = time.monotonic() + (.5 if (os.name == 'nt' and late_first) else .1)
            if not late_first:
                attempt_deadline = min(deadline, attempt_deadline)
            # This refusal is positively before the decision guard, result
            # writes, or consumption of the captured-return authority.
            if not self._lifecycle_lock.acquire(timeout=max(0., attempt_deadline - time.monotonic())):
                first_attempt = False
                continue
            try:
                try:
                    if (not active.is_set() or self._stop_event.is_set()
                            or self._stop_requested.is_set()
                            or (not first_attempt and time.monotonic() >= deadline)):
                        return None
                    with self._delivery_decision_guard(
                            timeout_seconds=max(0., attempt_deadline - time.monotonic()),
                            _admission_failure=delivery_evidence):
                        check_admission_authority()
                        if late_handoff is not None:
                            late_handoff['decision_candidate'] = candidate.to_json()
                            late_handoff['decision_attempted'] = True
                        return self.kernel._complete_owned_handler_result(
                            owner, lease, candidate, authority_lock=self._lifecycle_lock,
                            captured_return=captured_return, strict_deadline=None if late_first else deadline,
                            _begin_failure=evidence, _completion_guard_failure=guard_evidence)
                finally:
                    self._lifecycle_lock.release()
            except Exception as error:
                first_attempt = False
                if (len(delivery_evidence) == 1 and delivery_evidence[0] is error
                        and error.__cause__ is None and not evidence and not guard_evidence):
                    # Exact pre-yield refusal: no result decision or storage entry
                    # occurred. Both ownership locks have unwound before retry.
                    check_admission_authority()
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(min(.005, max(0., deadline - time.monotonic())))
                    continue
                evidence = evidence + guard_evidence
                if (len(evidence) != 1 or evidence[0][0] is not error
                        or error.__cause__ is not None):
                    raise
                # Storage identified failed control admission, failed BEGIN,
                # or refusal before result writes due to a global sample.
                # None is a commit attempt. Recheck that exact connection after all
                # transaction/control cleanup has unwound before another try.
                with self.kernel._caller_control_deadline(deadline):
                    with self.kernel._control_lock(.1, _retry_until=deadline,
                            _retry_check=check_admission_authority):
                        self.kernel._assert_connection_usable()
                        if (self.kernel._connection is not evidence[0][1]
                                or evidence[0][1].in_transaction):
                            raise error
                if (not active.is_set() or self._stop_event.is_set()
                        or self._stop_requested.is_set() or time.monotonic() >= deadline):
                    raise
                time.sleep(min(.005, max(0., deadline - time.monotonic())))

    def _invoke_thread(
        self,
        handler: Handler,
        command: ExecutionCommandV2,
        lease: ExecutionLease,
        *,
        child: bool = False,
        late_handoff: dict[str, Any] | None = None,
        slot_semaphore: threading.BoundedSemaphore | bool | None = None,
    ) -> dict[str, Any]:
        ownership = [True]
        try:
            return self._invoke_thread_owned(handler, command, lease, child=child,
                                              slot_ownership=ownership, late_handoff=late_handoff)
        finally:
            if ownership[0]:
                self._release_thread_slot(child=child, force_thread=True, slot_semaphore=slot_semaphore)

    def _decide_unsubmitted_thread_timeout(self, command, lease, envelope, outcome):
        """Decide an original timeout only before any worker submission."""
        if self._delivery_activation is None or outcome.get('kind') != 'timeout':
            return outcome
        admission = envelope.view(sample=sample_clock(wall_time=envelope.checkpoint.wall_at))
        if (admission.clock_status != 'trusted' or admission.observed_at is None
                or admission.remaining_work_seconds is None or admission.remaining_work_seconds > 0):
            return outcome
        decision_deadline = _monotonic_deadline(.1)
        try:
            with self._bounded_lifecycle(.1), self._delivery_decision_guard():
                def check_authority():
                    if (self._closed or self._stop_event.is_set() or self._stop_requested.is_set()
                            or not self._lifecycle_lock._is_owned()):
                        raise RuntimeError('unsubmitted timeout authority was revoked')
                check_authority()
                with self.kernel._control_lock(max(0., decision_deadline - time.monotonic())):
                    current = self.kernel.get(lease.execution_id)
                candidate = self._outcome_result(command, lease, current.started_at, {
                    **outcome, 'completed_at': admission.observed_at})
                decided = self.kernel._complete_monitor_timeout(
                    lease, candidate, budget_envelope=envelope,
                    authority_check=check_authority, strict_deadline=decision_deadline)
                if decided.result is not None and decided.result.to_json() == candidate.to_json():
                    outcome = {**outcome, '_sdk_kernel_committed_result': candidate.to_dict()}
        except Exception as error:
            outcome = {**outcome, '_sdk_completion_decision_error': {
                'phase': 'unsubmitted_timeout', 'exception_type': type(error).__name__}}
        return outcome

    def _invoke_thread_owned(self, handler: Handler, command: ExecutionCommandV2,
                             lease: ExecutionLease, *, child: bool,
                             slot_ownership: list[bool], late_handoff: dict[str, Any] | None = None,
                             slot_semaphore: threading.BoundedSemaphore | bool | None = None) -> dict[str, Any]:
        generation = (lease.execution_id, lease.attempt, lease.fence)
        active = threading.Event()
        active.set()
        recovery_authority_revoked = threading.Event()
        effects = HandlerEffects(self.kernel, lease,
            lambda: active.is_set() and not self._stop_requested.is_set())
        prepared_budget, preparation_error, startup_deadline = self._prepare_handler_admission(lease)
        if preparation_error is not None:
            active.clear()
            # Admission has not selected or submitted an executor yet.
            raw_budget = preparation_error.get('budget_envelope')
            if preparation_error.get('kind') == 'timeout' and raw_budget is not None:
                return self._decide_unsubmitted_thread_timeout(command, lease,
                    BudgetEnvelope.from_dict(raw_budget), preparation_error)
            return preparation_error
        context = HandlerContext(command, lease, effects, budget_envelope=prepared_budget,
            service_spec={**self._call_service_spec(lease, isolation="thread"), '_entry_startup_deadline': startup_deadline})
        admission = context.budget_envelope.view(sample=context._sample())
        if admission.remaining_work_seconds is not None and admission.remaining_work_seconds <= 0:
            active.clear()
            # No future will own the slot's usual completion callback.
            outcome = {"kind": "timeout", "phase": "entry_authority",
                "limiting_source": admission.limiting_source, "effect_ids": [],
                "budget_envelope": context.budget_envelope.to_dict(), "details": admission.to_dict()}
            return self._decide_unsubmitted_thread_timeout(
                command, lease, context.budget_envelope, outcome)
        executor = self._child_thread_executor if child else self._thread_executor
        if executor is None:
            raise RuntimeError("thread isolation executor is not available")
        started = threading.Event()
        entry_confirmed = threading.Event()
        entered: dict[str, Any] = {}
        completion: Future[dict[str, Any]] = Future()
        completion_gate = threading.RLock()
        failure_slot = None
        if self._delivery_activation is not None and late_handoff is not None:
            failure_slot = _FailureCaptureSlot(lease, self._observation_source_id,
                                               self.kernel._completion_clock_store_id)
            late_handoff['failure_slot'] = failure_slot

        def finish_late() -> None:
            if late_handoff is None:
                return
            ticket = object()
            try:
                with self._late_thread_lock:
                    future_for_cancel = late_handoff.get('future')
                    cancelled = future_for_cancel is not None and future_for_cancel.cancelled()
                    physically_done = future_for_cancel is not None and future_for_cancel.done()
                    if physically_done:
                        late_handoff['worker_done'] = True
                    if (not late_handoff.get('transferred') or
                            (not late_handoff.get('worker_done') and not cancelled)
                            or late_handoff.get('processing')):
                        return
                    late_handoff['processing'] = ticket
                    idle_event = late_handoff.setdefault('idle_event', threading.Event())
                    idle_event.clear()
                if cancelled:
                    # Confirmed cancellation means this callable never ran;
                    # there is no result fact to preserve.
                    self._pending_settlements.finish(late_handoff['admission'])
                    with self._late_thread_lock:
                        self._late_thread_owners.pop(generation, None)
                    self._finalize_thread(active, generation)
                    return
                # The separately published outcome survives a later failure in
                # context.close. An exception before publication remains an
                # explicitly retained unknown owner, never an invented result.
                if not completion.done():
                    raise RuntimeError('worker outcome publication is unconfirmed')
                try:
                    outcome = completion.result()
                except BaseException as original:
                    if failure_slot is None or late_handoff.get('decision_attempted'):
                        raise
                    fact = failure_slot.read(lease, self._observation_source_id,
                                             self.kernel._completion_clock_store_id)
                    if fact is None:
                        raise
                    outcome = {'kind': 'handler_failure_unknown',
                        'reason': 'handler_failure_interrupted', 'completion_time_known': False,
                        'effect_ids': [], 'effect_ids_observation': 'unknown', 'captured_failure': fact,
                        'failure_diagnostic': {'stage': 'worker_interrupted',
                            'diagnostic_exception_type': type(original).__name__}}
                self._settle_outcome(late_handoff['snapshot'], lease, outcome,
                                     late_handoff['admission'], fact_only=True)
                if not self._pending_settlements.handed_off(late_handoff['admission']):
                    raise RuntimeError('late thread outcome has no retained settlement')
            except BaseException as error:
                with self._late_thread_lock:
                    late_handoff['error'] = error
                return
            else:
                with self._late_thread_lock:
                    self._late_thread_owners.pop(generation, None)
                if physically_done:
                    self._finalize_thread(active, generation)
            finally:
                with self._late_thread_lock:
                    if late_handoff.get('processing') is ticket:
                        late_handoff['processing'] = False
                        idle_event = late_handoff.get('idle_event')
                        if idle_event is not None:
                            idle_event.set()

        def transfer_late() -> None:
            recovery_authority_revoked.set()
            if late_handoff is None:
                return
            try:
                with self._late_thread_lock:
                    self._late_thread_owners[generation] = late_handoff
                    late_handoff['future'] = future
                    late_handoff['completion'] = completion
                    late_handoff['retry'] = finish_late
                    late_handoff['transferred'] = True
            finally:
                # An interruption at any earlier line must publish the exact
                # admission before run_once can finish its foreground owner.
                if not late_handoff.get('transferred'):
                    with self._late_thread_lock:
                        self._late_thread_owners[generation] = late_handoff
                        late_handoff['future'] = future
                        late_handoff['completion'] = completion
                        late_handoff['retry'] = finish_late
                        late_handoff['transferred'] = True
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.set()

        timeout_control_deadline = None
        live_handler_expiry = None

        def retain_live_handler_expiry(view):
            nonlocal live_handler_expiry
            if (live_handler_expiry is not None or self._delivery_activation is not None
                    or type(view) is not ExecutionBudget or view.clock_status != 'trusted'
                    or view.remaining_work_seconds is None or view.remaining_work_seconds > 0
                    or not context._handler_invocation_active):
                return
            signature = context._handler_call_signature
            anchor_id = context._handler_invocation_frame_id
            if signature is None or anchor_id is None:
                return
            # Take the stack snapshot AFTER the trusted expired observation.
            # A flag or an arbitrary child frame could instead describe the
            # post-return gap or a tracing callback. Require the actual direct
            # callee, its exact code and its original two argument objects.
            # Opaque callables and unavailable stacks retain unknown authority.
            frames = frame = child = None
            try:
                frames = sys._current_frames()
                frame = frames.get(context._handler_thread_id)
                for _ in range(128):
                    if frame is None:
                        break
                    if id(frame) == anchor_id:
                        code, payload_name, context_name = signature
                        if (child is not None and child.f_code is code
                                and child.f_locals.get(payload_name) is command.payload
                                and child.f_locals.get(context_name) is context):
                            live_handler_expiry = view
                        break
                    child, frame = frame, frame.f_back
            except Exception:
                pass  # Missing diagnostic capability never grants authority.
            finally:
                del frames, frame, child

        def revoke_for_monitor(*, park_timeout=False, published_timeout=None) -> tuple[str, dict[str, Any] | None]:
            nonlocal timeout_control_deadline
            preentry_publication = (published_timeout is not None
                and entered.get('preentry_publication') is published_timeout)
            preentry_refusal = entered.get('preentry_refusal')
            preentry_timeout = (preentry_publication or (published_timeout is None
                and preentry_refusal is not None and not entry_confirmed.is_set()
                and not context._entry_confirmed and not context._handler_invocation_active))
            proven_legacy_expiry = (park_timeout and self._delivery_activation is None
                                    and (context._handler_expiry_observation is not None
                                         or live_handler_expiry is not None
                                         or preentry_timeout))
            bounded_lifecycle_admission = park_timeout and self._delivery_activation is not None
            if (proven_legacy_expiry or bounded_lifecycle_admission) and timeout_control_deadline is None:
                # One control window belongs to this live monitor, including
                # lock admission and the eventual timeout CAS. Re-entering to
                # consume an exact publication cannot renew that window.
                timeout_control_deadline = _monotonic_deadline(.1)
            if not completion_gate.acquire(blocking=False):
                if (not proven_legacy_expiry or not completion_gate.acquire(
                        timeout=max(0., timeout_control_deadline - time.monotonic()))):
                    return 'pending', None
            try:
                if completion.done() and published_timeout is None:
                    return 'published', completion.result()
                if published_timeout is not None and (
                        not completion.done() or completion.result() is not published_timeout
                        or published_timeout.get('kind') != 'timeout'):
                    return 'pending', None
                if self._stop_event.is_set():
                    return 'stopped', None
                if bounded_lifecycle_admission:
                    remaining = min(.1, timeout_control_deadline - time.monotonic())
                    lifecycle_acquired = remaining > 0 and self._lifecycle_lock.acquire(timeout=remaining)
                else:
                    lifecycle_acquired = self._lifecycle_lock.acquire(blocking=False)
                if not lifecycle_acquired:
                    return 'pending', None
                try:
                    if bounded_lifecycle_admission:
                        if self._closed or self._stop_event.is_set() or self._stop_requested.is_set():
                            return 'stopped', None
                        if time.monotonic() >= timeout_control_deadline:
                            return 'pending', None
                    if (park_timeout and self._delivery_activation is None
                            and published_timeout is None
                            and not proven_legacy_expiry):
                        # Without a handler-owned expired read, physical return
                        # may precede callback admission. Preserve uncertainty;
                        # a later monitor observation cannot replace that fact.
                        return 'pending', None
                    active.clear()
                    if park_timeout and (self._delivery_activation is not None
                            or published_timeout is not None
                            or proven_legacy_expiry):
                        # The live monitor, never a retained timeout fact, owns
                        # this decision after excluding published completion.
                        control_deadline = timeout_control_deadline
                        if control_deadline is None:
                            control_deadline = _monotonic_deadline(.1)
                        candidate = None
                        try:
                            with self._delivery_decision_guard(
                                    timeout_seconds=max(0., control_deadline - time.monotonic())):
                                def check_timeout_authority():
                                    if (self._closed or self._stop_event.is_set()
                                            or self._stop_requested.is_set() or active.is_set()
                                            or (completion.done() if published_timeout is None else
                                                not completion.done() or completion.result() is not published_timeout)
                                            or recovery_authority_revoked.is_set()
                                            or not self._lifecycle_lock._is_owned()
                                            or not completion_gate._is_owned()):
                                        raise RuntimeError('monitor recovery authority was revoked')
                                base_authority_check = check_timeout_authority
                                if preentry_timeout:
                                    def check_timeout_authority():
                                        base_authority_check()
                                        if (entered.get('preentry_refusal') is not preentry_refusal
                                                or (published_timeout is not None and
                                                    entered.get('preentry_publication') is not published_timeout)
                                                or entry_confirmed.is_set() or context._entry_confirmed
                                                or context._handler_invocation_active):
                                            raise RuntimeError('thread preentry authority changed')
                                check_timeout_authority()
                                # Finish only an already captured local fact.
                                # No new sample or foreign-owner ACK is allowed
                                # after the work deadline.
                                if not context._budget_lock.acquire(
                                        timeout=max(0, control_deadline - time.monotonic())):
                                    raise TimeoutError('monitor budget owner admission elapsed')
                                try:
                                    capture = context._budget_capture
                                    if (capture is not None and capture._pending is not None
                                            and capture._pending[1] is not None):
                                        context._budget_envelope = capture.finish_pending(
                                            context.budget_envelope,
                                            timeout_seconds=max(0, control_deadline - time.monotonic()))
                                finally:
                                    context._budget_lock.release()
                                view = context._project_budget()
                                # The control timer can reach its cutoff one native
                                # clock tick before this projection proves expiry.
                                # Work authority is already revoked. Only observe
                                # the retained clock during the same decision window.
                                while (view.clock_status == 'trusted' and view.observed_at is not None
                                        and view.remaining_work_seconds is not None
                                        and view.remaining_work_seconds > 0):
                                    left = control_deadline - time.monotonic()
                                    if left <= 0:
                                        break
                                    check_timeout_authority()
                                    time.sleep(min(.005, left))
                                    check_timeout_authority()
                                    view = context._project_budget()
                                    if time.monotonic() >= control_deadline:
                                        break
                                if (view.clock_status != 'trusted' or view.observed_at is None
                                        or view.remaining_work_seconds is None
                                        or view.remaining_work_seconds > 0):
                                    raise RuntimeError('monitor timeout clock is unconfirmed')
                                with self.kernel._control_lock(max(0, control_deadline - time.monotonic())):
                                    if (type(self.kernel) is SQLiteKernel
                                            and "get" not in vars(self.kernel)
                                            and SQLiteKernel.get is _BASE_KERNEL_GET
                                            and self.kernel._connection is self.kernel._delivery_connection_owner):
                                        current = self.kernel._snapshot(
                                            self.kernel._get_row(self.kernel._connection, lease.execution_id)
                                        )
                                    else:
                                        current = self.kernel.get(lease.execution_id)
                                candidate = self._outcome_result(command, lease, current.started_at, {
                                    'kind': 'timeout', 'completed_at': (
                                        published_timeout['_sdk_return_expiry_observation']['observed_at']
                                        if (published_timeout is not None and self._delivery_activation is None
                                            and not preentry_publication)
                                        else view.observed_at),
                                    'limiting_source': view.limiting_source,
                                    'effect_ids': effects.effect_ids,
                                    **({'details': entered.get('preentry_confirmation_details', preentry_refusal.details)}
                                       if preentry_timeout else {})})
                                decided = self.kernel._complete_monitor_timeout(
                                    lease, candidate, budget_envelope=context.budget_envelope,
                                    authority_check=check_timeout_authority,
                                    strict_deadline=control_deadline,
                                    **({'_thread_preentry': True} if preentry_timeout else {}))
                                if (decided.result is not None
                                        and (decided.result.to_json() == candidate.to_json()
                                             or (preentry_timeout and decided.state == 'timed_out'
                                                 and decided.result.result_id == candidate.result_id
                                                 and (decided.execution_id, decided.attempt, decided.fence)
                                                     == (lease.execution_id, lease.attempt, lease.fence)))):
                                    entered['monitor_committed_result'] = decided.result.to_dict()
                                elif (decided.state == 'queued' and
                                        self.kernel._is_committed_retry_result(lease, candidate,
                                            decided.revision, timeout_seconds=max(0.,
                                                control_deadline - time.monotonic()))):
                                    entered['monitor_committed_result'] = candidate.to_dict()
                                    entered['monitor_committed_retry_revision'] = decided.revision
                        except Exception as recovery_error:
                            # Contention, stop or stale ownership stays unknown.
                            # It never authorizes replay or a manufactured result.
                            entered['monitor_recovery_error'] = type(recovery_error).__name__
                            if candidate is not None:
                                try:
                                    with self.kernel._control_lock(max(0, control_deadline - time.monotonic())):
                                        decided = self.kernel.get(lease.execution_id)
                                    if (decided.result is not None
                                            and decided.result.to_json() == candidate.to_json()):
                                        entered['monitor_committed_result'] = candidate.to_dict()
                                except Exception:
                                    pass
                    return 'revoked', None
                finally:
                    self._lifecycle_lock.release()
            finally:
                completion_gate.release()

        def park_expired_effects_without_return_gate():
            # This decision can only park unresolved effects, never publish a
            # result. The Kernel transaction excludes effect completion and
            # proves exact generation, durable expiry and a live lease.
            if self._delivery_activation is None:
                return False
            control_deadline = timeout_control_deadline
            if control_deadline is None or time.monotonic() >= control_deadline:
                return False
            if not self._lifecycle_lock.acquire(blocking=False):
                return False
            try:
                with self._delivery_decision_guard(
                        timeout_seconds=control_deadline - time.monotonic()):
                    def check_authority():
                        if (self._closed or self._stop_event.is_set()
                                or self._stop_requested.is_set() or not active.is_set()
                                or recovery_authority_revoked.is_set()
                                or not self._lifecycle_lock._is_owned()):
                            raise RuntimeError('monitor effect recovery authority was revoked')
                    check_authority()
                    parked = self.kernel._park_expired_monitor_effects(
                        lease, budget_envelope=context._budget_envelope,
                        authority_check=check_authority, strict_deadline=control_deadline)
                    if parked is None:
                        return False
                    active.clear()
                    return True
            except Exception as recovery_error:
                entered['monitor_recovery_error'] = type(recovery_error).__name__
                return False
            finally:
                self._lifecycle_lock.release()

        def monitor_published_outcome(outcome):
            if entered.get('startup_refusal') is outcome:
                try:
                    deadline = min(preentry_decision_deadline, _monotonic_deadline(_CLEANUP_GRACE_SECONDS))

                    def remaining():
                        left = deadline - time.monotonic()
                        if left <= 0:
                            raise TimeoutError('thread preentry failure decision elapsed')
                        return left

                    with self._bounded_lifecycle(remaining(), message='thread preentry decision is busy'), \
                            self._delivery_decision_guard(timeout_seconds=remaining()):
                        def check_authority():
                            if (self._closed or self._stop_event.is_set() or self._stop_requested.is_set()
                                    or recovery_authority_revoked.is_set() or entry_confirmed.is_set()
                                    or context._entered or context._entry_confirmed
                                    or entered.get('startup_refusal') is not outcome):
                                raise StorageIsolationError('thread preentry failure authority was revoked')

                        check_authority()
                        with self.kernel._control_lock(remaining()):
                            current = self.kernel.get(lease.execution_id)
                        candidate = self._outcome_result(command, lease, current.started_at, {
                            **outcome, 'completed_at': current.started_at})
                        decided = self.kernel._complete_thread_preentry_failure(lease, candidate,
                            authority_check=check_authority, strict_deadline=deadline)
                        if decided.result is not None and decided.result.result_id == candidate.result_id:
                            return {**outcome, '_sdk_kernel_committed_result': decided.result.to_dict()}
                except Exception as error:
                    return {**outcome, '_sdk_completion_decision_error': {
                        'phase': 'preentry_failure', 'exception_type': type(error).__name__}}
                return outcome
            if (outcome.get('kind') == 'timeout'
                    and (self._delivery_activation is not None
                         or '_sdk_return_expiry_observation' in outcome
                         or entered.get('preentry_publication') is outcome)
                    and '_sdk_kernel_committed_result' not in outcome):
                # This is the live invocation monitor consuming its exact
                # in-memory publication, never recovery of a retained fact.
                revoke_for_monitor(park_timeout=True, published_timeout=outcome)
                if 'monitor_committed_result' in entered:
                    outcome = dict(outcome)
                    outcome['_sdk_kernel_committed_result'] = entered['monitor_committed_result']
                    if 'monitor_committed_retry_revision' in entered:
                        outcome['_sdk_kernel_committed_retry_revision'] = entered['monitor_committed_retry_revision']
            return outcome

        def on_entered(ctx: HandlerContext) -> None:
            entered["deadline"] = ctx.budget_envelope.deadline_monotonic(sample=ctx._sample())
            entered["started_at"] = ctx.budget_envelope.started_at
            entered["envelope"] = ctx.budget_envelope
            started.set()
            last_entry_checkpoint = ctx.budget_envelope.checkpoint
            # User code must wait for durable first-entry authority. A revoked
            # worker leaves this wait even if the coordinator cannot ACK it.
            while not entry_confirmed.wait(0.01):
                if not active.is_set() or self._stop_event.is_set():
                    raise RuntimeError("handler entry authority was revoked before confirmation")
                with ctx._budget_lock:
                    # Before entry confirmation, budget observations use the
                    # registered sampler. Once ACK commits, use only its
                    # accepted floor until user invocation begins.
                    try:
                        if ctx._entry_confirmed:
                            view = ctx.budget_envelope.view(sample=ctx._sample())
                        elif getattr(self.kernel, "_now", None) is time.time and (
                            self._now is None or self._now is time.time
                        ):
                            live_sample = ctx._sample()
                            projected = ctx.budget_envelope.view(sample=live_sample)
                            if (
                                last_entry_checkpoint is not None
                                and live_sample.domain_id == last_entry_checkpoint.domain_id
                                and live_sample.domain_scope == last_entry_checkpoint.domain_scope
                                and 0.0 <= (live_sample.elapsed_at - last_entry_checkpoint.elapsed_at) < (1.0 if os.name == "nt" else 0.25)
                                and abs(
                                    live_sample.wall_at
                                    - (last_entry_checkpoint.wall_at + (live_sample.elapsed_at - last_entry_checkpoint.elapsed_at))
                                ) <= (0.15 if os.name == "nt" else 0.05)
                                and projected.clock_status == "trusted"
                                and (projected.remaining_work_seconds is None or projected.remaining_work_seconds > 0.5)
                            ):
                                view = projected
                            else:
                                view = ctx.checkpoint_budget()
                                last_entry_checkpoint = ctx.budget_envelope.checkpoint
                        else:
                            view = ctx.checkpoint_budget()
                    except BudgetClockUnknownError as error:
                        # Only a producer-authenticated refusal before BEGIN
                        # can accompany this independent original local cutoff.
                        # No sample or late return time is inferred here.
                        from .budget_capture import _CleanBudgetBeginRefusal, _KernelBudgetCapture
                        from ._process_runtime import _NativeBudgetCutoff
                        from .errors import _BudgetSamplingAdmissionTimeout, _ControlAdmissionTimeout
                        cause = error.__cause__
                        proof = getattr(cause, '_sdk_clean_budget_begin_refusal', None)
                        cutoff = getattr(error, 'budget_native_cutoff', None)
                        owner = ctx._budget_capture
                        clean_begin = (
                            type(proof) is _CleanBudgetBeginRefusal
                            and proof.error is cause and error.__context__ is cause
                            and cause.__cause__ is None and cause.__context__ is None
                            and proof.owner is owner and proof.kernel is self.kernel
                            and proof.execution_id == lease.execution_id == owner.execution_id
                            and proof.connection is self.kernel._connection
                        )
                        pre_capture = (
                            str(error) == 'budget_clock_capture_deadline_elapsed'
                            and cause is None and proof is None
                            and getattr(error, 'budget_sample_token', None) is None
                            and getattr(error, 'budget_sample_envelope', None) is None
                        )
                        pending_sample = (
                            proof is None
                            and type(cause) in (TimeoutError, _ControlAdmissionTimeout)
                            and cause.__cause__ is None and cause.__context__ is None
                            and getattr(cause, 'budget_sample_owner', None) is owner
                            and getattr(cause, 'budget_sample_token', None) is not None
                            and isinstance(getattr(cause, 'budget_sample_envelope', None), BudgetEnvelope)
                        )
                        clean_lock_refusal = (
                            proof is None
                            and type(cause) in (TimeoutError, _ControlAdmissionTimeout, _BudgetSamplingAdmissionTimeout)
                            and cause.__cause__ is None and cause.__context__ is None
                            and getattr(cause, 'budget_sample_owner', None) is None
                            and getattr(cause, 'budget_sample_token', None) is None
                            and getattr(cause, 'budget_sample_envelope', None) is None
                            and getattr(error, 'budget_sample_token', None) is None
                            and getattr(error, 'budget_sample_envelope', None) is None
                            and type(owner) is _KernelBudgetCapture
                            and owner._pending is None
                        )
                        if (type(error) is BudgetClockUnknownError
                                and (clean_begin or pre_capture or pending_sample or clean_lock_refusal)
                                and type(owner) is _KernelBudgetCapture
                                and owner.kernel is self.kernel and owner.execution_id == lease.execution_id
                                and type(cutoff) is _NativeBudgetCutoff and not cutoff.hard
                                and cutoff.envelope.constraints == entered['envelope'].constraints
                                and cutoff.envelope.started_at == entered['envelope'].started_at
                                and cutoff.observed_monotonic >= cutoff.deadline_monotonic
                                and not entry_confirmed.is_set() and not ctx._entry_confirmed
                                and active.is_set() and not self._stop_event.is_set()
                                and not self._stop_requested.is_set()
                                and owner._lock.acquire(blocking=False)):
                            try:
                                if pending_sample and owner._pending is not None and owner._pending[1] is not None:
                                    try:
                                        finished_env = owner.finish_pending(ctx.budget_envelope, timeout_seconds=0.05)
                                        ctx._budget_envelope = finished_env
                                        expired = finished_env.view(sample=ctx._sample())
                                    except Exception:
                                        sampled_env = owner._pending[1] if owner._pending is not None else cutoff.envelope
                                        expired = sampled_env.view(sample=sample_clock(
                                            wall_time=sampled_env.checkpoint.wall_at))
                                else:
                                    expired = cutoff.envelope.view(sample=sample_clock(
                                        wall_time=cutoff.envelope.checkpoint.wall_at))
                                if ((clean_begin or pre_capture or pending_sample or clean_lock_refusal) and owner._pending is None) and self.kernel._transaction_cleanup_unknown is None and expired.clock_status == 'trusted' and expired.remaining_work_seconds == 0:
                                    details = expired.to_dict()
                                    details['storage_error'] = _control_error_details(cause or error)
                                    refusal = HandlerExecutionError('execution_deadline_exhausted',
                                        'execution work deadline elapsed before entry confirmation', details=details)
                                    entered['preentry_refusal'] = refusal
                                    raise refusal from error
                                if (pending_sample and owner._pending is not None
                                        and self.kernel._transaction_cleanup_unknown is None
                                        and expired.clock_status == 'trusted'
                                        and expired.remaining_work_seconds == 0):
                                    details = expired.to_dict()
                                    details['storage_error'] = _control_error_details(cause or error)
                                    refusal = HandlerExecutionError('execution_deadline_exhausted',
                                        'execution work deadline elapsed before entry confirmation', details=details)
                                    entered['preentry_refusal'] = refusal
                                    raise refusal from error
                            finally:
                                owner._lock.release()
                        if (str(error) == 'budget_clock_sample_unresolved:sampling'
                                and getattr(ctx._budget_capture, '_pending', None) is None):
                            fallback = ctx.budget_envelope.view(sample=ctx._sample())
                            if (fallback.clock_status == 'trusted'
                                    and (fallback.remaining_work_seconds is None or fallback.remaining_work_seconds > 0)
                                    and (entered.get('deadline') is None or time.monotonic() < entered['deadline'])):
                                view = fallback
                            else:
                                raise
                        else:
                            raise
                    except (TimeoutError, sqlite3.OperationalError) as error:
                        if ((isinstance(error, TimeoutError) or self._storage_contention(error))
                                and getattr(ctx._budget_capture, '_pending', None) is None):
                            fallback = ctx.budget_envelope.view(sample=ctx._sample())
                            if (fallback.clock_status == 'trusted'
                                    and (fallback.remaining_work_seconds is None or fallback.remaining_work_seconds > 0)
                                    and (entered.get('deadline') is None or time.monotonic() < entered['deadline'])):
                                view = fallback
                            else:
                                raise
                        else:
                            raise
                if view.clock_status == "unknown":
                    raise HandlerExecutionError("budget_clock_unknown",
                        "execution clock continuity cannot be established", details=view.to_dict())
                if (time.monotonic() >= entered["deadline"]
                        or (view.remaining_work_seconds is not None and view.remaining_work_seconds <= 0)):
                    raise HandlerExecutionError("execution_deadline_exhausted",
                        "execution work deadline elapsed before entry confirmation", details=view.to_dict())
            if not active.is_set() or self._stop_event.is_set():
                raise RuntimeError("handler entry authority was revoked before invocation")
            # Entry was accepted at the committed checkpoint. Charge native
            # elapsed time while releasing the gate, without introducing a new
            # unconfirmed wall-clock floor between final ACK and invocation.
            with ctx._budget_lock:
                accepted = ctx.budget_envelope
                sample = sample_clock()
                sample = replace(sample, wall_at=accepted.checkpoint.wall_at)
                view = accepted.view(sample=sample)
            if view.remaining_work_seconds is None or view.remaining_work_seconds <= 0:
                raise HandlerExecutionError("execution_deadline_exhausted",
                    "execution has no trusted remaining work time", details=view.to_dict())

        reserved_completion_owner = _RuntimeCompletionOwner()
        from .sqlite import SQLiteKernel
        delivery_managed = self._delivery_activation is not None
        managed_completion = delivery_managed or isinstance(self.kernel, SQLiteKernel)
        entry_attempted = threading.Event()
        preentry_decision_deadline = startup_deadline + _CLEANUP_GRACE_SECONDS
        hard_bound = prepared_budget.deadline_monotonic(hard=True,
            sample=sample_clock(wall_time=prepared_budget.checkpoint.wall_at))
        if hard_bound is not None:
            preentry_decision_deadline = min(preentry_decision_deadline, hard_bound)

        def observe_entry_failure(error, outcome):
            if (isinstance(error, TimeoutError) or self._storage_contention(error)):
                # Only the invocation wrapper can publish this object, after
                # preparation raised and before the business callback ran.
                outcome.update(code='handler_entry_admission_failed', control_error=True,
                               completion_time_known=False)
                entered['startup_refusal'] = outcome

        def invoke_started() -> dict[str, Any]:
            completion_owner = None
            owner_registration_error = None
            return_observed = False
            failure_observed = False
            failure_budget_view = None
            legacy_return_expiry = None
            captured_return = None
            candidate = None
            gate_held = False
            try:
                try:
                    if managed_completion:
                        def registration_admission():
                            if (not active.is_set() or self._stop_event.is_set()
                                    or self._stop_requested.is_set()):
                                raise RuntimeError('completion owner registration authority was revoked')
                            envelope = context.budget_envelope
                            bound = envelope.deadline_monotonic(sample=sample_clock(
                                wall_time=envelope.checkpoint.wall_at))
                            return startup_deadline if bound is None else min(startup_deadline, bound)
                        completion_owner = self.kernel._register_handler_completion_owner(
                            lease, active, self._stop_requested, owner=reserved_completion_owner,
                            _retry_until=registration_admission(), _retry_check=registration_admission)
                except Exception as error:
                    # Failure to obtain the optional proof never grants a
                    # new deadline or prevents the existing invocation.
                    owner_registration_error = type(error).__name__
                def observe_boundary_budget():
                    try:
                        # Timestamp before arbitration/storage can delay us.
                        # Legacy handlers may already have durably observed
                        # a forward wall jump through context.budget. Keep
                        # that floor at return entry, without a new wall
                        # sample or a later bookkeeping timestamp.
                        envelope = (entered['envelope'] if delivery_managed
                                    else context.budget_envelope)
                        sample = sample_clock(wall_time=envelope.checkpoint.wall_at)
                        if sample.domain_scope == 'boot':
                            return envelope.view(sample=sample)
                    except Exception:
                        pass
                    return None

                def observe_return(outcome: dict[str, Any]) -> None:
                    nonlocal return_observed, captured_return, gate_held, legacy_return_expiry
                    if not delivery_managed:
                        completion_gate.acquire()
                        gate_held = not False
                        entered['legacy_boundary_started'] = True
                    return_budget_view = observe_boundary_budget()
                    return_observed = True
                    try:
                        if delivery_managed:
                            completion_gate.acquire()
                            gate_held = True
                            if completion_owner is None:
                                raise StorageIsolationError('completion owner unavailable')
                            captured_return, observation = self.kernel._capture_owned_return(
                                completion_owner, lease, context, outcome,
                                _work_deadline=entered.get('deadline'))
                            outcome['completed_at'] = observation.completed_at
                            retained = observation.envelope.recheckpoint(sample=observation.sample)
                            outcome['_sdk_completion_budget_view'] = retained.view(sample=retained.checkpoint).to_dict()
                            outcome['completion_time_known'] = True
                        else:
                            # Fence concurrent samplers before observing this
                            # live return, using only its original work window.
                            # Legacy recovery cannot authenticate a later fact.
                            self._call_capture_completion_time(outcome, context, serialized=True,
                                work_deadline=entered.get('deadline'))
                            if outcome.get('completion_time_known') is True:
                                entered['legacy_return_captured'] = True
                            if (outcome.get('completion_time_known') is False
                                    and context._handler_expiry_observation is not None
                                    and return_budget_view is not None
                                    and return_budget_view.clock_status == 'trusted'
                                    and return_budget_view.remaining_work_seconds is not None
                                    and return_budget_view.remaining_work_seconds <= 0):
                                outcome['_sdk_completion_budget_view'] = return_budget_view.to_dict()
                                legacy_return_expiry = return_budget_view.to_dict()
                    except Exception as error:
                        outcome['completion_time_known'] = False
                        if (return_budget_view is not None
                                and (delivery_managed or context._handler_expiry_observation is not None)
                                and return_budget_view.clock_status == 'trusted'
                                and return_budget_view.remaining_work_seconds is not None
                                and return_budget_view.remaining_work_seconds <= 0):
                            # Only expiry already observed at callback entry
                            # may survive missing durable return-time evidence.
                            # The live monitor must still obtain Kernel authority.
                            outcome['_sdk_completion_budget_view'] = return_budget_view.to_dict()
                        outcome['completion_time_error'] = f'{type(error).__name__}: {error}'
                        from .completion_clock import _completion_clock_diagnostic
                        diagnostic = _completion_clock_diagnostic(error)
                        if diagnostic is not None:
                            outcome['completion_clock_diagnostic'] = diagnostic

                def observe_failure(exc: BaseException) -> Optional[dict[str, Any]]:
                    nonlocal return_observed, failure_observed, captured_return, gate_held, failure_budget_view, legacy_return_expiry
                    from .children import ChildExecutionError
                    if not delivery_managed:
                        if isinstance(exc, Exception):
                            completion_gate.acquire()
                            gate_held = not False
                            entered['legacy_boundary_started'] = True
                            failure_budget_view = observe_boundary_budget()
                            if (context._handler_expiry_observation is not None
                                    and failure_budget_view is not None
                                    and failure_budget_view.clock_status == 'trusted'
                                    and failure_budget_view.remaining_work_seconds is not None
                                    and failure_budget_view.remaining_work_seconds <= 0):
                                # Failure formatting cannot erase an expiry
                                # already observed by this actual handler.
                                # This is only a fact for the live monitor;
                                # it grants no timestamp or recovery authority.
                                legacy_return_expiry = failure_budget_view.to_dict()
                        return None
                    if (self._delivery_activation is None or not isinstance(exc, Exception)
                            or isinstance(exc, (HandlerExecutionError, ChildExecutionError, EffectRecoveryRequiredError))):
                        return None
                    failure_budget_view = observe_boundary_budget()
                    return_observed = failure_observed = True
                    try:
                        completion_gate.acquire()
                        gate_held = True
                        if completion_owner is None:
                            raise StorageIsolationError('completion owner unavailable')
                        captured_return, observation, outcome = self.kernel._capture_owned_return(
                            completion_owner, lease, context, None, failure=exc,
                            failure_slot=failure_slot, _work_deadline=entered.get('deadline'))
                        outcome['_sdk_failure_observation'] = {
                            'outcome': dict(outcome), 'completed_at': observation.completed_at,
                            'sample': observation.sample.to_dict(),
                            'envelope': observation.envelope.to_dict()}
                        outcome['completed_at'] = observation.completed_at
                        retained = observation.envelope.recheckpoint(sample=observation.sample)
                        outcome['_sdk_completion_budget_view'] = retained.view(sample=retained.checkpoint).to_dict()
                        outcome['completion_time_known'] = True
                        return outcome
                    except Exception:
                        # The invocation boundary preserves the original
                        # exception type and the observation failure as an
                        # unknown fact without reformatting either exception.
                        raise

                observe_failure._legacy_reraise_formatting = (not delivery_managed)
                entry_attempted.set()
                result = invoke_handler(handler, command, context, on_entered=on_entered,
                                        on_returned=observe_return, on_failed=observe_failure,
                                        on_entry_failed=observe_entry_failure if delivery_managed else None)
                preentry_refusal = entered.get('preentry_refusal')
                preentry_result = (preentry_refusal is not None
                    and result.get('kind') == 'timeout'
                    and result.get('code') == 'execution_deadline_exhausted'
                    and result.get('details') is preentry_refusal.details)
                if owner_registration_error is not None:
                    result['_sdk_completion_owner_registration_error'] = owner_registration_error
                if failure_observed and 'completion_time_known' not in result:
                    result['completion_time_known'] = False
                if (failure_observed and result.get('completion_time_known') is False
                        and failure_budget_view is not None
                        and failure_budget_view.clock_status == 'trusted'
                        and failure_budget_view.remaining_work_seconds is not None
                        and failure_budget_view.remaining_work_seconds <= 0):
                    result['_sdk_completion_budget_view'] = failure_budget_view.to_dict()
                if return_observed and not failure_observed and result.get('kind') != 'ok':
                    # Collection failed after the successful return observation;
                    # that observation cannot establish the failure's time.
                    result.pop('completed_at', None)
                    result.pop('completion_clock_proof', None)
                    result.pop('completion_clock_diagnostic', None)
                    result['completion_time_known'] = False
                if preentry_result:
                    # This is a live non-invocation expiry, not a returned
                    # business fact. Do not arm a post-cutoff return sampler.
                    result['completion_time_known'] = False
                if not return_observed and result.get('completion_time_known') is not False:
                    if delivery_managed and result.get('kind') == 'recovery_required':
                        # Parking an unfinished effect is a live authority
                        # decision below, never a successful return receipt.
                        # Legacy clock capture can consume that authority
                        # window without establishing any delivery permission.
                        result['completion_time_known'] = False
                    else:
                        # Legacy exceptions reach this normalization boundary
                        # without observe_return. Fence writers just as for a
                        # successful return; a later watermark cannot prove an
                        # earlier unprotected failure sample's completion time.
                        self._call_capture_completion_time(result, context,
                            serialized=(not delivery_managed
                                and result.get('kind') == 'error'
                                and entered.get('started_at') is not None),
                            work_deadline=entered.get('deadline'))
                if (not delivery_managed and legacy_return_expiry is not None
                        and result.get('completion_time_known') is False):
                    result['_sdk_completion_budget_view'] = legacy_return_expiry
                completion_time = {key: result[key] for key in
                    ("completed_at", "completion_time_known", "completion_time_error",
                     "completion_clock_proof", "completion_clock_diagnostic") if key in result}
                if "started_at" in entered:
                    # Business completion is captured before storage cleanup.
                    # Project its retained floor; a new wall observation here
                    # would charge bookkeeping time to the original outcome.
                    observed_budget = result.pop('_sdk_completion_budget_view', None)
                    if observed_budget is None:
                        view = context.budget_envelope.view(sample=context._sample())
                        # A later sample can reveal lost clock continuity, but
                        # cannot prove the work deadline elapsed at the original
                        # completion when its timestamp is still unresolved.
                        if result.get('completion_time_known') is not False or view.clock_status == 'unknown':
                            observed_budget = view.to_dict()
                    if observed_budget is not None and observed_budget.get('clock_status') == "unknown":
                        result = {"kind": "error", "code": "budget_clock_unknown", "control_error": True,
                            "message": "execution clock continuity cannot be established", "retryable": False,
                            "effect_ids": effects.effect_ids,
                            "details": {"business_outcome": result}}
                    elif (observed_budget is not None and observed_budget.get('remaining_work_seconds') is not None and
                          observed_budget['remaining_work_seconds'] <= 0):
                        result = {"kind": "timeout", "limiting_source": observed_budget.get('limiting_source'),
                            "effect_ids": effects.effect_ids, "details": {"business_outcome": result}}
                        if legacy_return_expiry is not None:
                            result['_sdk_return_expiry_observation'] = legacy_return_expiry
                    result.update(started_at=entered["started_at"], budget_envelope=context.budget_envelope.to_dict())
                result.update(completion_time)
                with (nullcontext() if gate_held else completion_gate):
                    if (self._delivery_activation is not None
                            and (result.get('kind') == 'ok'
                                 or (failure_observed and captured_return is not None
                                     and result.get('kind') == 'error'
                                     and not result.get('control_error')))
                            and active.is_set() and not self._stop_requested.is_set()):
                        # A handler may catch a tool failure and still return.
                        # Its return cannot authorize success for an unresolved
                        # effect. Only this live generation may request parking;
                        # the Kernel rechecks the lease and effect atomically.
                        unfinished = None
                        try:
                            with self.kernel._control_lock(.1):
                                unfinished = self.kernel.effect_ids_for_attempt(
                                    lease.execution_id, lease.attempt, lease.fence,
                                    states={'prepared', 'performing', 'indeterminate'})
                        except Exception as inspection_error:
                            # An unavailable precheck grants nothing. Preserve
                            # the return and let the existing atomic completion
                            # decision enforce unresolved-effect rejection.
                            result['_sdk_effect_inspection_error'] = {
                                'exception_type': type(inspection_error).__name__}
                        if unfinished:
                            result = {**result, 'kind': 'recovery_required',
                                      'effect_id': unfinished[0]}
                    if (self._delivery_activation is not None
                            and result.get('kind') == 'recovery_required'
                            and active.is_set() and not self._stop_requested.is_set()
                            and not self._lifecycle_lock._is_owned()):
                        # Only the still-active invocation may park its unfinished
                        # effect. A retained late-worker fact cannot acquire this
                        # authority through legacy settlement recovery.
                        try:
                            if (self._lifecycle_lock.acquire(timeout=.1)
                                    and not self._closed and active.is_set()
                                    and not self._stop_requested.is_set()):
                                with self._delivery_decision_guard():
                                    def check_recovery_authority():
                                        if (self._closed or not active.is_set()
                                                or self._stop_requested.is_set()
                                                or recovery_authority_revoked.is_set()):
                                            raise RuntimeError('effect recovery authority was revoked')

                                    self.kernel._require_effect_recovery(
                                        lease, result.get('effect_id'), timeout_seconds=.1,
                                        authority_check=check_recovery_authority,
                                        strict_deadline=min(_monotonic_deadline(.1),
                                            context.budget_envelope.deadline_monotonic(
                                                sample=context._sample()) or time.monotonic()),
                                        exact_effect_generation=True)
                        except Exception:
                            # Preserve the original recovery evidence even when
                            # the bounded transition is unconfirmed.
                            pass
                        finally:
                            if self._lifecycle_lock._is_owned():
                                self._lifecycle_lock.release()
                    if managed_completion and completion_owner is not None and result.get('completion_time_known') is False:
                        try:
                            self.kernel._retain_owned_handler_fact(
                                completion_owner, lease, result,
                                _record_live_unknown_wrap=(not delivery_managed))
                        except Exception:
                            # A failed fact handoff never grants a result. The
                            # original outcome still enters normal unknown recovery.
                            pass
                    if (managed_completion and completion_owner is not None and active.is_set() and not self._stop_event.is_set()
                            and (result.get('kind') == 'ok' or
                                 (failure_observed and captured_return is not None and result.get('kind') == 'error'))
                            and result.get('completion_time_known') is True):
                        candidate = None
                        completion_phase = 'candidate_read'
                        try:
                            def check_candidate_read_authority():
                                if (not active.is_set() or self._stop_event.is_set()
                                        or self._stop_requested.is_set()):
                                    raise RuntimeError('candidate read authority ended')
                                return entered.get('deadline')
                            check_candidate_read_authority()
                            read_deadline = entered.get('deadline')
                            # Retry only pre-yield admission inside the original
                            # live work window. An already captured on-time
                            # return retains its existing single late read;
                            # it must not acquire a fresh retry window.
                            if read_deadline is not None and time.monotonic() >= read_deadline:
                                read_deadline = None
                            with self.kernel._control_lock(
                                    .5 if (os.name == 'nt' and read_deadline is None) else .1,
                                    _retry_until=read_deadline,
                                    _retry_check=check_candidate_read_authority if read_deadline is not None else None):
                                check_candidate_read_authority()
                                current = self.kernel.get(lease.execution_id)
                                persisted = self.kernel.effect_ids_for_attempt(command.execution_id,
                                    lease.attempt, lease.fence,
                                    states={'prepared', 'performing', 'committed', 'indeterminate'})
                            # Candidate construction is local and grants no result
                            # authority. Lifecycle admission belongs to the owned
                            # commit below, where contention can be retried within
                            # the original work budget without dropping the return.
                            candidate_outcome = dict(result)
                            completion_phase = 'candidate_build'
                            candidate_outcome['effect_ids'] = list(dict.fromkeys(
                                result.get('effect_ids', []) + persisted))
                            candidate = self._outcome_result(command, lease, current.started_at, candidate_outcome)
                            result['_sdk_handler_candidate'] = candidate.to_dict()
                            if (delivery_managed and candidate is not None and (candidate.status == 'succeeded' or
                                    (failure_observed and captured_return is not None and candidate.status == 'failed'))):
                                completion_phase = 'owned_decision'
                                completed = self._complete_live_owned_candidate(
                                    completion_owner, lease, candidate, captured_return,
                                    active=active, deadline=entered.get('deadline'), late_handoff=late_handoff)
                                if (completed is not None and completed.result is not None
                                        and completed.result.to_json() == candidate.to_json()):
                                    result['_sdk_kernel_committed_result'] = candidate.to_dict()
                        except Exception as completion_error:
                            committed = False
                            if candidate is not None:
                                try:
                                    if self.kernel._owned_handler_result_committed(lease, candidate):
                                        result['_sdk_kernel_committed_result'] = candidate.to_dict()
                                        committed = True
                                except Exception:
                                    pass
                            if not committed:
                                # Keep bounded, non-secret diagnostics with the
                                # retained fact; exception messages may contain
                                # provider inputs and are deliberately omitted.
                                result['_sdk_completion_decision_error'] = {
                                    'phase': completion_phase,
                                    'exception_type': type(completion_error).__name__,
                                }
                    if (preentry_result and result.get('kind') == 'timeout'
                            and not entry_confirmed.is_set() and not context._entry_confirmed
                            and not context._handler_invocation_active):
                        # Bind only the normalized object produced by this
                        # runtime's exact pre-entry refusal, never payload data.
                        entered['preentry_publication'] = result
                    active.clear()
                    # Hold arbitration through publication: a monitor which
                    # cannot acquire the gate must not fabricate a timeout.
                    completion.set_result(result)
                return result
            except BaseException as error:
                if (not isinstance(error, Exception) and completion_owner is not None
                        and self._delivery_activation is not None and not completion.done()):
                    try:
                        committed = (candidate is not None and
                            self.kernel._owned_handler_result_committed(lease, candidate))
                        if not committed:
                            self.kernel._retain_interrupted_owned_failure(completion_owner, lease, error)
                    except BaseException as retention_error:
                        # Preserve the original interruption; a failed bounded
                        # write is explicitly unknown rather than a receipt.
                        try:
                            self._diagnostic_errors[command.execution_id] = (
                                'captured failure retention unconfirmed: ' + type(retention_error).__name__)
                        except BaseException:
                            pass
                if not completion.done():
                    completion.set_exception(error)
                raise
            finally:
                if completion_gate._is_owned():
                    completion_gate.release()
                started.set()
                # The done callback revokes and releases the prepublished
                # exact owner after this callable has physically unwound.
                original = sys.exc_info()[1]
                reserved_completion_owner.revoked = True
                fence_failure = None
                try:
                    active.clear()
                except BaseException as error:
                    fence_failure = error
                    try:
                        self._diagnostic_errors[command.execution_id] = (
                            f"handler completion fence unconfirmed: {type(error).__name__}")
                    except BaseException:
                        pass
                try:
                    context.close()
                except BaseException as error:
                    self._diagnostic_errors[command.execution_id] = (
                        f"thread observation close: {type(error).__name__}: {error}")
                    if original is None and fence_failure is None:
                        raise
                finally:
                    self._retain_observation_context(context)
                    if isinstance(context.activity, ActivityRecorder):
                        self._retain_observation_workers(context.activity)
                if original is None and fence_failure is not None:
                    raise fence_failure

        def worker_finished(_future):
            try:
                with self._thread_lock:
                    obligation = self._completion_owner_cleanup.get(generation)
                    if obligation is not None:
                        obligation['future'] = _future
                self._retry_completion_owner_cleanup(generation, suppress_interruption=True)
                if late_handoff is not None:
                    with self._late_thread_lock:
                        late_handoff['worker_done'] = True
                    finish_late()
            finally:
                self._finalize_thread(active, generation)

        future = None
        try:
            try:
                with self._thread_lock:
                    if self._closed or self._stop_requested.is_set() or self._stop_event.is_set():
                        active.clear()
                        raise RuntimeError("runtime is closed")
                    self._thread_authorities.add(active)
                    if managed_completion:
                        self._completion_owner_cleanup[generation] = {
                            'owner': reserved_completion_owner, 'active': active, 'future': None}
                    self._thread_completion_gates[active] = completion_gate
                    self._thread_authority_by_execution[generation] = active
                    self._thread_slot_by_authority[active] = (
                        slot_semaphore if isinstance(slot_semaphore, threading.BoundedSemaphore)
                        else (self._child_thread_slots if child else self._thread_slots)
                    )
                    self._thread_contexts[generation] = context
            finally:
                # If publication was interrupted after its first insertion,
                # finish the exact record before its slot can be relinquished.
                with self._thread_lock:
                    if active in self._thread_authorities:
                        if managed_completion:
                            self._completion_owner_cleanup.setdefault(generation, {
                                'owner': reserved_completion_owner, 'active': active, 'future': None})
                        self._thread_completion_gates[active] = completion_gate
                        self._thread_authority_by_execution[generation] = active
                        self._thread_slot_by_authority[active] = (
                            slot_semaphore if isinstance(slot_semaphore, threading.BoundedSemaphore)
                            else (self._child_thread_slots if child else self._thread_slots)
                        )
                        self._thread_contexts[generation] = context
                        slot_ownership[0] = False
            # Submission may accept the callable and still fail to return its
            # Future. In that case the prepublished owner remains unknown.
            future = executor.submit(invoke_started)
            reserved_completion_owner.future = future
            with self._thread_lock:
                obligation = self._completion_owner_cleanup.get(generation)
                if obligation is not None:
                    obligation['future'] = future
            # Future completion proves the callable has returned or was
            # cancelled before it started; an unreturned Future stays unknown.
            future.add_done_callback(worker_finished)
        except BaseException as exc:
            if not slot_ownership[0]:
                reserved_completion_owner.revoked = True
                try:
                    active.clear()
                except BaseException as error:
                    try:
                        self._diagnostic_errors[command.execution_id] = (
                            f"handler completion fence unconfirmed: {type(error).__name__}")
                    except BaseException:
                        pass
                finally:
                    try:
                        shutdown_rejected = (
                            future is None
                            and isinstance(exc, RuntimeError)
                            and getattr(executor, "_shutdown", False) is True
                            and (self._closed or self._stop_requested.is_set() or self._stop_event.is_set())
                            and not started.is_set()
                        )
                        if future is not None and future.cancelled():
                            worker_finished(future)
                        elif shutdown_rejected:
                            unsubmitted: Future[Any] = Future()
                            unsubmitted.cancel()
                            worker_finished(unsubmitted)
                        else:
                            if late_handoff is not None and future is not None:
                                late_handoff['future'] = future
                            transfer_late()
                    except BaseException as error:
                        try:
                            self._diagnostic_errors[command.execution_id] = (
                                f"thread handoff unconfirmed: {type(error).__name__}")
                        except BaseException:
                            pass
            raise
        try:
            inherited = context.budget_envelope.deadline_monotonic(hard=True, sample=context._sample())
            monitor_deadline = startup_deadline if inherited is None else min(startup_deadline, inherited)
            if not self._wait_for_thread_start(started, monitor_deadline):
                active.clear()
                cancelled = future.cancel()
                if delivery_managed and not cancelled and entry_attempted.is_set():
                    # Entry work ends at startup_deadline. A bounded cleanup
                    # wait lets the worker publish the actual refusal without
                    # leaving user invocation authority or forging a result.
                    try:
                        outcome = completion.result(timeout=max(0., preentry_decision_deadline - time.monotonic()))
                    except FutureTimeoutError:
                        transfer_late()
                        return {'kind': 'authority_revoked', 'reason': 'entry_refusal_pending', 'effect_ids': []}
                    return monitor_published_outcome(outcome)
                view = context.budget_envelope.view(sample=context._sample())
                if view.remaining_work_seconds is not None and view.remaining_work_seconds <= 0:
                    state, published = revoke_for_monitor(park_timeout=True)
                    if state == 'published':
                        return monitor_published_outcome(published)
                    if state == 'pending':
                        transfer_late()
                        return {'kind': 'authority_revoked', 'reason': 'completion_handoff_pending',
                                'effect_ids': effects.effect_ids}
                    if state == 'stopped':
                        if not future.cancel():
                            transfer_late()
                        return {'kind': 'authority_revoked', 'reason': 'runtime_closed',
                                'effect_ids': effects.effect_ids}
                    return {"kind": "timeout", "phase": "entry_authority",
                        "limiting_source": view.limiting_source, "effect_ids": effects.effect_ids,
                        "budget_envelope": context.budget_envelope.to_dict(), "details": view.to_dict(),
                        **({'_sdk_kernel_committed_result': entered['monitor_committed_result']}
                           if 'monitor_committed_result' in entered else {}),
                        **({'_sdk_kernel_committed_retry_revision': entered['monitor_committed_retry_revision']}
                           if 'monitor_committed_retry_revision' in entered else {})}
                return {
                    "kind": "error",
                    "code": "handler_thread_start_failure",
                    "message": "handler thread did not reach invocation",
                    "retryable": False,
                    "details": {},
                    "effect_ids": effects.effect_ids,
                }
            deadline = entered.get("deadline", time.monotonic())
            if "started_at" in entered:
                try:
                    _confirm_handler_entry(context)
                except Exception as exc:
                    typed = isinstance(exc, HandlerExecutionError)
                    code = exc.code if typed else "entry_confirmation_unknown"
                    details = exc.details if typed else _control_error_details(exc)
                    expired = code == "execution_deadline_exhausted"
                    if expired and details.get("limiting_source") == "execution":
                        code = "handler_timeout"
                    if (expired and delivery_managed
                            and entered.get('preentry_refusal') is None
                            and not completion.done()):
                        wait_until = min(preentry_decision_deadline, time.monotonic() + .15)
                        while (entered.get('preentry_refusal') is None
                               and not completion.done()
                               and not self._stop_event.is_set()
                               and not self._stop_requested.is_set()):
                            rem = wait_until - time.monotonic()
                            if rem <= 0:
                                break
                            try:
                                completion.result(timeout=min(.005, rem))
                                break
                            except BaseException:
                                pass
                    if (expired and delivery_managed
                            and entered.get('preentry_refusal') is not None
                            and not completion.done()):
                        wait_pub = min(preentry_decision_deadline, time.monotonic() + .05)
                        rem = wait_pub - time.monotonic()
                        if rem > 0:
                            try:
                                completion.result(timeout=rem)
                            except BaseException:
                                pass
                    active.clear()
                    cancelled = future.cancel()
                    if expired:
                        entered['preentry_confirmation_details'] = details
                        state, published = revoke_for_monitor(park_timeout=True)
                        if state == 'published':
                            return monitor_published_outcome(published)
                        if state == 'pending':
                            transfer_late()
                            return {'kind': 'authority_revoked', 'reason': 'completion_handoff_pending',
                                    'effect_ids': effects.effect_ids}
                        if state == 'stopped':
                            if not future.cancel():
                                transfer_late()
                            return {'kind': 'authority_revoked', 'reason': 'runtime_closed',
                                    'effect_ids': effects.effect_ids}
                    elif not cancelled:
                        try:
                            completion.result(timeout=min(0.25, max(0.05, deadline - time.monotonic())))
                        except BaseException:
                            pass
                    return {"kind": "timeout" if expired else "error",
                        "code": code, "message": str(exc) if typed else details["error"],
                        "retryable": False, "control_error": True,
                        "phase": "entry_authority", "effect_ids": effects.effect_ids,
                        "started_at": entered["started_at"],
                        "budget_envelope": context.budget_envelope.to_dict(),
                        "limiting_source": details.get("limiting_source"), "details": details,
                        **({'_sdk_kernel_committed_result': entered['monitor_committed_result']}
                           if 'monitor_committed_result' in entered else {}),
                        **({'_sdk_kernel_committed_retry_revision': entered['monitor_committed_retry_revision']}
                           if 'monitor_committed_retry_revision' in entered else {})}
                entry_confirmed.set()
            def consume_published(published: dict[str, Any]) -> dict[str, Any]:
                if (
                    published.get("completion_time_known") is False
                    and time.monotonic() >= deadline
                    and self._delivery_activation is None
                    and entered.get("legacy_boundary_started")
                    and context._handler_expiry_observation is None
                    and live_handler_expiry is None
                    and entered.get("preentry_publication") is not published
                ):
                    transfer_late()
                    with self._late_thread_lock:
                        already_done = bool(late_handoff is not None and late_handoff.get("worker_done"))
                    if already_done:
                        finish_late()
                    return {
                        "kind": "authority_revoked",
                        "reason": "completion_handoff_pending",
                        "effect_ids": effects.effect_ids,
                    }
                return monitor_published_outcome(published)
            while True:
                if completion.done():
                    return consume_published(completion.result())
                if future.done() and not future.cancelled():
                    transfer_late()
                    return {"kind": "authority_revoked", "reason": "worker_outcome_unconfirmed",
                            "effect_ids": []}
                if self._stop_event.is_set():
                    active.clear()
                    if not future.cancel():
                        # A running worker may still be collecting the result
                        # even before it enters the completion gate.
                        transfer_late()
                    return {
                        "kind": "authority_revoked",
                        "reason": "runtime_closed",
                        "effect_ids": effects.effect_ids,
                    }
                obs = None
                view = None
                try:
                    # Return capture and its completion decision own this gate.
                    # A monitor must not arm a new shared-clock sample between
                    # that captured fact and its authoritative commit.
                    if completion_gate.acquire(blocking=False):
                        if delivery_managed:
                            try:
                                view = context._monitor_budget()
                                last_obs = getattr(context, "_last_monitor_observation", None)
                                if last_obs is not None and last_obs.view is view:
                                    obs = last_obs
                            finally:
                                completion_gate.release()
                        else:
                            completion_gate.release()
                            view = context._monitor_budget()
                            last_obs = getattr(context, "_last_monitor_observation", None)
                            if last_obs is not None and last_obs.view is view:
                                obs = last_obs
                    else:
                        obs = context._project_budget_observation()
                        view = obs.view
                except Exception as error:
                    waiting_owner = (isinstance(error, BudgetClockUnknownError)
                                     and str(error) == "budget_clock_sample_unresolved:sampling")
                    if not (waiting_owner or self._storage_contention(error) or isinstance(error, TimeoutError)):
                        raise
                    self._diagnostic_errors[command.execution_id] = (
                        f"budget sampling pending: {type(error).__name__}: {error}")
                    obs = context._project_budget_observation()
                    view = obs.view
                view_status = view.clock_status
                # Sampling can block across publication and the deadline.
                # Preserve the exact already-published handler observation;
                # its Kernel receipt, when present, is the authority.
                if completion.done():
                    return consume_published(completion.result())
                retain_live_handler_expiry(view)
                if view_status != "unknown" and view.remaining_work_seconds is not None:
                    projected = obs.envelope.deadline_monotonic(sample=obs.sample) if obs is not None else None
                    deadline = min(
                        deadline,
                        projected if projected is not None else (time.monotonic() + view.remaining_work_seconds),
                    )
                if view_status == "unknown":
                    arbitration, published = revoke_for_monitor()
                    if arbitration == 'published':
                        return consume_published(published)
                    if arbitration == 'stopped':
                        if not future.cancel():
                            transfer_late()
                        return {"kind": "authority_revoked", "reason": "runtime_closed",
                                "effect_ids": effects.effect_ids}
                    if arbitration == 'pending':
                        if (not delivery_managed and entered.get('legacy_return_captured')
                                and not self._stop_event.is_set() and not self._stop_requested.is_set()):
                            while not completion.done():
                                if self._stop_event.is_set() or self._stop_requested.is_set():
                                    transfer_late()
                                    return {"kind": "authority_revoked", "reason": "completion_handoff_pending",
                                            "effect_ids": effects.effect_ids}
                                if future.done() and not future.cancelled() and not completion.done():
                                    transfer_late()
                                    return {"kind": "authority_revoked", "reason": "worker_outcome_unconfirmed",
                                            "effect_ids": []}
                                try:
                                    published = completion.result(timeout=0.05)
                                    return monitor_published_outcome(published)
                                except FutureTimeoutError:
                                    continue
                            return monitor_published_outcome(completion.result())
                        transfer_late()
                        return {"kind": "authority_revoked", "reason": "completion_handoff_pending",
                                "effect_ids": effects.effect_ids}
                    return {"kind": "error", "code": "budget_clock_unknown", "control_error": True,
                        "message": "execution clock continuity cannot be established", "retryable": False,
                        "details": {}, "effect_ids": effects.effect_ids}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    env_view = context._budget_envelope.view(sample=context._budget_envelope.checkpoint)
                    has_stale_budget = (
                        (view.remaining_work_seconds is not None and view.remaining_work_seconds > 0)
                        or (env_view.remaining_work_seconds is not None and env_view.remaining_work_seconds > 0)
                    )
                    refreshed_view = None
                    if (
                        obs is not None
                        and obs.source != "projection"
                        and has_stale_budget
                        and not completion.done()
                    ):
                        try:
                            if completion_gate.acquire(blocking=False):
                                if delivery_managed:
                                    try:
                                        refreshed_view = context._monitor_budget()
                                    finally:
                                        completion_gate.release()
                                else:
                                    completion_gate.release()
                                    refreshed_view = context._monitor_budget()
                        except Exception as error:
                            waiting_owner = (
                                isinstance(error, BudgetClockUnknownError)
                                and str(error) == "budget_clock_sample_unresolved:sampling"
                            )
                            if not (
                                waiting_owner
                                or self._storage_contention(error)
                                or isinstance(error, TimeoutError)
                            ):
                                raise
                    if completion.done():
                        return consume_published(completion.result())
                    # The refresh may be the first trusted expired observation.
                    if refreshed_view is not None:
                        retain_live_handler_expiry(refreshed_view)
                    # Completion and revocation share one ordering lock. If
                    # it is held, preserve an unresolved handoff without waiting.
                    arbitration, published = revoke_for_monitor(park_timeout=True)
                    if arbitration == 'pending' and park_expired_effects_without_return_gate():
                        transfer_late()
                        return {"kind": "authority_revoked", "reason": "monitor_effect_recovery",
                                "effect_ids": effects.effect_ids}
                    if arbitration == 'published':
                        return consume_published(published)
                    if arbitration == 'stopped':
                        if not future.cancel():
                            transfer_late()
                        return {"kind": "authority_revoked", "reason": "runtime_closed",
                                "effect_ids": effects.effect_ids}
                    if arbitration == 'pending':
                        if (not delivery_managed and entered.get('legacy_return_captured')
                                and not self._stop_event.is_set() and not self._stop_requested.is_set()):
                            while not completion.done():
                                if self._stop_event.is_set() or self._stop_requested.is_set():
                                    transfer_late()
                                    return {"kind": "authority_revoked", "reason": "completion_handoff_pending",
                                            "effect_ids": effects.effect_ids}
                                if future.done() and not future.cancelled() and not completion.done():
                                    transfer_late()
                                    return {"kind": "authority_revoked", "reason": "worker_outcome_unconfirmed",
                                            "effect_ids": []}
                                try:
                                    published = completion.result(timeout=0.05)
                                    return monitor_published_outcome(published)
                                except FutureTimeoutError:
                                    continue
                            return monitor_published_outcome(completion.result())
                        transfer_late()
                        return {"kind": "authority_revoked", "reason": "completion_handoff_pending",
                                "effect_ids": effects.effect_ids}
                    future.cancel()
                    view = context.budget_envelope.view(sample=context._sample())
                    return {"kind": "timeout", "effect_ids": effects.effect_ids,
                        **({'_sdk_kernel_committed_result': entered['monitor_committed_result']}
                           if 'monitor_committed_result' in entered else {}),
                        **({'_sdk_kernel_committed_retry_revision': entered['monitor_committed_retry_revision']}
                           if 'monitor_committed_retry_revision' in entered else {}),
                        "started_at": entered.get("started_at"), "limiting_source": view.limiting_source,
                        "monitor_recovery_error": entered.get('monitor_recovery_error'),
                        "budget_envelope": context.budget_envelope.to_dict()}
                try:
                    published = completion.result(timeout=min(remaining, 0.05))
                except FutureTimeoutError:
                    continue
                return consume_published(published)
        except FutureTimeoutError:  # defensive: the loop handles normal expiry
            try:
                arbitration, published = revoke_for_monitor()
                if arbitration == 'published':
                    return consume_published(published)
                if arbitration == 'stopped':
                    if not future.cancel():
                        transfer_late()
                    return {"kind": "authority_revoked", "reason": "runtime_closed",
                            "effect_ids": effects.effect_ids}
                if arbitration == 'pending':
                    transfer_late()
                    return {"kind": "authority_revoked", "reason": "completion_handoff_pending",
                            "effect_ids": effects.effect_ids}
                future.cancel()
                return {"kind": "timeout", "effect_ids": effects.effect_ids}
            except BaseException:
                if late_handoff is not None and not late_handoff.get('transferred') and not future.cancel():
                    transfer_late()
                raise
        except BaseException:
            # An interruption can arrive before a particular transfer_late
            # call is entered. A worker that cannot be cancelled still owns
            # its result, even if it already finished before this handler ran.
            # A successfully cancelled future never entered the worker.
            if late_handoff is not None and not late_handoff.get('transferred') and not future.cancel():
                transfer_late()
            raise

    def _outcome_result(
        self,
        command: ExecutionCommandV2,
        lease: ExecutionLease,
        started_at: float,
        outcome: dict[str, Any],
    ) -> ExecutionResultV2:
        return self._build_outcome_result(command, lease, started_at, outcome, uuid.uuid4().hex)

    def _build_outcome_result(self, command: ExecutionCommandV2, lease: ExecutionLease,
                              started_at: float, outcome: dict[str, Any],
                              result_id: str) -> ExecutionResultV2:
        try:
            completed_at = max(started_at, outcome["completed_at"] if "completed_at" in outcome
                else self._completion_time(started_at))
            kind = outcome.get("kind")
            effect_ids = outcome.get("effect_ids", [])
            if kind == "timeout":
                source = outcome.get("limiting_source", "execution")
                error = ExecutionError(
                    code=outcome.get("code") or ("handler_timeout" if source == "execution" else "execution_deadline_exhausted"),
                    message=outcome.get("message") or f"handler exceeded {command.timeout_seconds} seconds",
                    retryable=command.retry_policy.retry_timeouts,
                    details={**(outcome.get("details") or {}),
                             "timeout_seconds": command.timeout_seconds, "limiting_source": source,
                             "budget_envelope": outcome.get("budget_envelope"), "phase": outcome.get("phase")},
                )
                status = "timed_out"
                value = None
            elif kind == "error":
                error = ExecutionError(
                    code=outcome.get("code"),
                    message=outcome.get("message"),
                    retryable=outcome.get("retryable"),
                    details=outcome.get("details"),
                )
                status = "failed"
                value = None
            else:
                error = None
                status = "succeeded"
                value = outcome.get("value")
            return ExecutionResultV2(
                result_id=result_id,
                execution_id=command.execution_id,
                status=status,
                attempt=lease.attempt,
                fence=lease.fence,
                effect_ids=effect_ids,
                started_at=started_at,
                completed_at=completed_at,
                correlation_id=command.correlation_id,
                causation_id=command.causation_id,
                value=value,
                error=error,
            )
        except ContractValidationError as exc:
            completed_at = max(started_at, outcome["completed_at"] if "completed_at" in outcome
                else self._completion_time(started_at))
            safe_effect_ids = (
                effect_ids
                if type(effect_ids) is list
                and all(type(item) is str and item.strip() for item in effect_ids)
                and len(effect_ids) == len(set(effect_ids))
                else outcome.get("persisted_effect_ids", [])
            )
            return ExecutionResultV2(
                result_id=result_id,
                execution_id=command.execution_id,
                status="failed",
                attempt=lease.attempt,
                fence=lease.fence,
                effect_ids=safe_effect_ids,
                started_at=started_at,
                completed_at=completed_at,
                correlation_id=command.correlation_id,
                causation_id=command.causation_id,
                value=None,
                error=ExecutionError(code="invalid_handler_result", message=str(exc),
                    retryable=False, details={}),
            )

    def _completion_time(self, started_at: float) -> float:
        try:
            with self.kernel._control_lock(.1):
                return max(started_at, self.kernel.current_time())
        except (TimeoutError, sqlite3.OperationalError):
            # The actual outcome is already known locally. Collection must
            # not wait on the writer which its receipt is meant to survive.
            return max(started_at, self.kernel._wall_time())

    def _settle_outcome(self, snapshot, lease: ExecutionLease,
                        outcome: dict[str, Any], admission: SettlementAdmission,
                        *, fact_only: bool = False, effective_isolation: str | None = None):
        key = (lease.execution_id, lease.attempt, lease.fence)
        with self._settlement_inflight_lock:
            self._settlement_inflight.add(key)
        try:
            return self._settle_outcome_active(
                snapshot, lease, outcome, admission,
                fact_only=fact_only, effective_isolation=effective_isolation,
            )
        finally:
            with self._settlement_inflight_lock:
                self._settlement_inflight.discard(key)
            pending_mgr = getattr(self, "_pending_settlements", None)
            if pending_mgr is not None and pending_mgr.try_pending_count():
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.set()

    def _settle_outcome_active(self, snapshot, lease: ExecutionLease,
                               outcome: dict[str, Any], admission: SettlementAdmission,
                               *, fact_only: bool = False, effective_isolation: str | None = None):
        """Retain the original result before a bounded Kernel completion CAS."""
        command = snapshot.command
        received_checkpoints = self._received_budget_checkpoints(outcome)
        if (outcome.get("kind") == "authority_revoked"
                and "script_output_recovery" not in outcome and not received_checkpoints):
            try:
                with self.kernel._control_lock(.1):
                    return self.kernel.get(lease.execution_id)
            except (TimeoutError, sqlite3.OperationalError):
                return snapshot
        try:
            with self.kernel._control_lock(.1):
                persisted = self.kernel.effect_ids_for_attempt(command.execution_id,
                    lease.attempt, lease.fence,
                    states={"prepared", "performing", "committed", "indeterminate"})
        except (TimeoutError, sqlite3.OperationalError):
            persisted = []
        outcome = dict(outcome)
        handler_candidate = outcome.pop('_sdk_handler_candidate', None)
        owned_result = outcome.pop('_sdk_kernel_committed_result', None)
        owned_retry_revision = outcome.pop('_sdk_kernel_committed_retry_revision', None)
        if owned_result is not None:
            candidate = ExecutionResultV2.from_dict(owned_result)
            _owned_verify_timeout = .5
            with self.kernel._control_lock(_owned_verify_timeout):
                committed = self.kernel.get(lease.execution_id)
            if (candidate.execution_id != lease.execution_id
                    or (candidate.attempt, candidate.fence) != (lease.attempt, lease.fence)
                    or (not self.kernel._is_committed_retry_result(lease, candidate,
                            owned_retry_revision, timeout_seconds=_owned_verify_timeout) if owned_retry_revision is not None
                        else committed.result is None or committed.result.to_json() != candidate.to_json())):
                raise StorageIsolationError('handler completion receipt differs from Kernel result')
        iso_map = getattr(self, "_effective_isolation_by_execution", None)
        default_mode = (iso_map.get((lease.execution_id, lease.attempt, lease.fence), self.isolation_mode)
                        if iso_map is not None else self.isolation_mode)
        effective_mode = default_mode if effective_isolation is None else effective_isolation
        supervisor_not_invoked = (
            effective_mode == 'process'
            and outcome.pop('_sdk_supervisor_not_invoked', False) is True
            and outcome.get('kind') in ('error', 'timeout'))
        supervisor_registration_uncertain = (
            supervisor_not_invoked and outcome.pop('_sdk_supervisor_registration_uncertain', False) is True)
        native_pending_checkpoint = (
            effective_mode == 'process'
            and outcome.pop('_sdk_supervisor_completion_pending_checkpoint', False) is True
            and (bool(received_checkpoints) or
                 (lease.execution_id, lease.attempt, lease.fence) in self._pending_parent_budget_owners)
            and outcome.get('kind') in ('ok', 'error')
            and not outcome.get('control_error')
            and outcome.get('completion_time_known') is not False)
        supervisor_completion_confirmed = (
            effective_mode == 'process'
            and outcome.pop('_sdk_supervisor_completion_confirmed', False) is True
            and outcome.get('kind') in ('ok', 'error', 'timeout')
            and not outcome.get('control_error')
            and outcome.get('budget_capture_error') is None
            and outcome.get('completion_time_known') is not False)
        supervisor_cleanup_confirmed = (outcome.pop('_sdk_supervisor_cleanup_confirmed', False) is True
                                        and effective_mode == 'process')
        reported = outcome.get("effect_ids", [])
        if type(reported) is list and all(type(item) is str for item in reported):
            outcome["effect_ids"] = list(dict.fromkeys(reported + persisted))
        outcome["persisted_effect_ids"] = persisted
        deferred_kind = (("script_output_recovery" if "script_output_recovery" in outcome
                          else "budget_checkpoint_recovery") if outcome.get("kind") == "authority_revoked" else
            "recovery_required" if outcome.get("kind") == "recovery_required" else
            "completion_time_unknown" if outcome.get("completion_time_known") is False else None)
        if handler_candidate is not None and owned_result is None:
            candidate = ExecutionResultV2.from_dict(handler_candidate)
            if ('completed_at' not in outcome or self._build_outcome_result(
                    command, lease, snapshot.started_at, outcome,
                    candidate.result_id).to_json() != candidate.to_json()):
                # Later normalization cannot silently change the already
                # attempted result under its original identity.
                outcome['_sdk_handler_candidate'] = handler_candidate
                outcome['completion_time_error'] = 'handler result evidence changed after capture'
                deferred_kind = 'completion_time_unknown'
        if fact_only and owned_result is None:
            if handler_candidate is not None:
                outcome['_sdk_handler_candidate'] = handler_candidate
            deferred_kind = 'late_thread_fact'
        if owned_result is not None:
            # A verified exact Kernel decision resolves the obligation; a
            # missing business-return timestamp cannot undo that decision.
            deferred_kind = None
        deferred = deferred_kind is not None
        result = None if deferred else (candidate if (owned_result is not None or handler_candidate is not None) else
                                        self._outcome_result(command, lease, snapshot.started_at, outcome))
        if deferred:
            payload = {"kind": deferred_kind, "outcome": outcome}
            journal_payload: dict[str, Any] | ExecutionResultV2 = payload
        else:
            assert result is not None
            payload = result.to_dict()
            journal_payload = result
        # The original observed clock floor is part of the result obligation.
        # Retrying publication must never sample a new return-time budget or
        # release a retry before this floor and the result commit together.
        retained_budget = outcome.get("budget_envelope")
        budget = (None if owned_result is not None or retained_budget is None else
                  BudgetEnvelope.from_dict(retained_budget))
        evidence = {"completion_time_known": outcome.get("completion_time_known"),
                    "telemetry_flush": outcome.get("telemetry_flush"), "outcome_kind": outcome.get("kind"),
                    "budget_envelope": retained_budget,
                    "budget_checkpoint": outcome.get("budget_checkpoint"),
                    "budget_capture_error": outcome.get("budget_capture_error"),
                    "budget_capture_diagnostic": outcome.get("budget_capture_diagnostic")}
        if supervisor_completion_confirmed and not deferred:
            evidence['supervisor_completion'] = {'cleanup': 'confirmed',
                'source': 'runtime_supervisor_reaped', 'result': 'accepted'}
        if deferred_kind == "recovery_required":
            evidence["effect_recovery_receipt_id"] = uuid.uuid4().hex
            if supervisor_cleanup_confirmed:
                evidence["supervisor_cleanup"] = {"state": "confirmed", "source": "runtime_supervisor_reaped"}
        if supervisor_not_invoked:
            evidence['supervisor_not_invoked'] = {'source': 'runtime_pre_spawn',
                'process_creation': 'not_invoked'}
            if supervisor_registration_uncertain:
                evidence['supervisor_registration_uncertain'] = True
        if native_pending_checkpoint and not deferred:
            evidence['supervisor_completion_pending_checkpoint'] = {'cleanup': 'confirmed',
                'source': 'runtime_supervisor_reaped', 'result': 'captured'}
        if "script_output_recovery" in outcome:
            evidence["script_output_recovery"] = outcome["script_output_recovery"]
        retained_key = self._pending_settlements.retain(admission, lease, payload, evidence)
        record = None
        record_busy = False
        fast_fact_committed = (
            fact_only
            and owned_result is not None
            and not deferred
            and type(self._settlement_journal) is SettlementJournal
            and SettlementJournal.record is _BASE_SETTLE_RECORD
            and SettlementJournal.settle is _BASE_SETTLE_SETTLE
            and "record" not in vars(self._settlement_journal)
            and "settle" not in vars(self._settlement_journal)
        )
        if self._settlement_journal is not None:
            _record_timeout = .5
            try:
                if fast_fact_committed:
                    record = self._settlement_journal.record(
                        lease,
                        journal_payload,
                        evidence={
                            **evidence,
                            "execution_state": committed.state,
                            "execution_revision": committed.revision,
                            "result_id": candidate.result_id,
                        },
                        timeout_seconds=_record_timeout,
                        _kernel_committed=True,
                    )
                else:
                    record = self._settlement_journal.record(lease,
                        journal_payload,
                        evidence=evidence,
                        timeout_seconds=_record_timeout)
                self._pending_settlements.persisted(retained_key)
            except Exception as exc:
                record_busy = isinstance(exc, SettlementBusyError)
                self._settlement_error = f"{type(exc).__name__}: {exc}"
        def _wake_settlement():
            wakeup = getattr(self, "_settlement_wakeup", None)
            if wakeup is not None:
                wakeup.set()
        if fact_only:
            # A late worker supplies factual recovery evidence, never a new
            # completion authority after the foreground monitor departed.
            if owned_result is not None and record is not None and record.get("state") != "recorded":
                try:
                    self._settlement_journal.settle(record, 'recorded',
                        {**record['evidence'], 'execution_state': committed.state,
                         'execution_revision': committed.revision, 'result_id': candidate.result_id},
                        timeout_seconds=.1)
                except Exception as exc:
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
            elif record is None:
                _wake_settlement()
            return snapshot
        if record is None and received_checkpoints:
            # A received owner can disappear with this process. Keep the
            # bounded local obligation until its exact fact is durable.
            _wake_settlement()
            self._activity_phase(lease, "result_pending", durable_receipt=False,
                error="received budget checkpoint awaits its settlement receipt",
                receipt_error=self._settlement_error)
            return snapshot
        lifecycle_timeout = .5 if "acquire" not in getattr(self._lifecycle_lock, "__dict__", {}) else .1
        if not self._lifecycle_lock.acquire(timeout=lifecycle_timeout):
            if record is None or deferred:
                _wake_settlement()
            self._activity_phase(lease, "result_pending", durable_receipt=record is not None,
                error="runtime lifecycle busy", receipt_error=self._settlement_error)
            return snapshot
        try:
            if self._closed:
                if record is None or deferred:
                    _wake_settlement()
                return snapshot
            operation_deadline = time.monotonic() + 1.0

            def operation_timeout():
                remaining = operation_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("completion operation window elapsed")
                return min(.75, remaining)

            if record is not None:
                try:
                    self._finish_received_budget_checkpoints(record, operation_deadline)
                except Exception as exc:
                    if deferred:
                        _wake_settlement()
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
                    self._activity_phase(lease, "result_pending", durable_receipt=True,
                        error=self._settlement_error)
                    return snapshot
            if deferred_kind != "recovery_required" and self._has_uncaptured_budget_checkpoint(evidence):
                if record is None or deferred:
                    _wake_settlement()
                self._activity_phase(lease, "result_pending", durable_receipt=record is not None,
                    error="budget checkpoint has no captured sample", receipt_error=self._settlement_error)
                return snapshot
            if deferred_kind in {"script_output_recovery", "budget_checkpoint_recovery"}:
                try:
                    with self.kernel._control_lock(operation_timeout()):
                        completed = self.kernel.get(lease.execution_id)
                except (TimeoutError, sqlite3.OperationalError):
                    if record is None:
                        _wake_settlement()
                    return snapshot
                if record is not None:
                    self._settlement_journal.settle(record, "recorded", evidence, timeout_seconds=.1)
                else:
                    _wake_settlement()
                return completed
            if deferred_kind == "completion_time_unknown":
                try:
                    with self.kernel._control_lock(operation_timeout()):
                        completed = self.kernel.get(lease.execution_id)
                except (TimeoutError, sqlite3.OperationalError):
                    completed = None
                if (
                    completed is not None
                    and (completed.attempt, completed.fence) == (lease.attempt, lease.fence)
                    and completed.state == "cancelled"
                ):
                    if record is not None:
                        try:
                            self._settlement_journal.settle(
                                record,
                                "superseded",
                                {
                                    **record["evidence"],
                                    "execution_state": completed.state,
                                    "execution_revision": completed.revision,
                                },
                                timeout_seconds=.1,
                            )
                        except Exception as exc:
                            if not (
                                self._storage_contention(exc)
                                or isinstance(exc, (TimeoutError, SettlementConflictError))
                            ):
                                raise
                            self._settlement_error = f"{type(exc).__name__}: {exc}"
                    else:
                        _wake_settlement()
                    return completed
                if record is None or deferred:
                    _wake_settlement()
                self._activity_phase(lease, "result_pending", durable_receipt=record is not None,
                    unknown_reason="completion_time_unknown",
                    error=outcome.get("completion_time_error"))
                return snapshot
            if deferred:
                # The effect already has durable recovery ownership; no
                # invented successful result may replace it.
                if (record is None and record_busy and self._settlement_journal is not None
                        and "record" not in getattr(self._settlement_journal, "__dict__", {})):
                    try:
                        record = self._settlement_journal.record(
                            lease,
                            journal_payload,
                            evidence=evidence,
                            timeout_seconds=min(.25, max(.01, operation_deadline - time.monotonic())),
                        )
                        self._pending_settlements.persisted(retained_key)
                    except Exception as exc:
                        self._settlement_error = f"{type(exc).__name__}: {exc}"
                binding = None if record is None else self._effect_recovery_receipt_binding(record)
                if binding is None and self._settlement_journal is not None:
                    _wake_settlement()
                    return snapshot
                try:
                    completed = self.kernel._require_effect_recovery(lease, outcome.get("effect_id"),
                        timeout_seconds=max(.01, operation_deadline - time.monotonic()),
                        settlement_receipt=binding)
                except Exception as exc:
                    if isinstance(exc, StaleFenceError):
                        with self.kernel._control_lock(.1):
                            current = self.kernel.get(lease.execution_id)
                        if (current is not None
                                and (current.attempt, current.fence) == (lease.attempt, lease.fence)
                                and current.state == "recovery_required"):
                            return current
                        raise
                    if self._storage_contention(exc) or isinstance(exc, TimeoutError):
                        _wake_settlement()
                        return snapshot
                    raise
                if record is not None:
                    try:
                        self._settlement_journal.settle(record, "recovery_required",
                            {**record["evidence"], "execution_state": completed.state, "execution_revision": completed.revision},
                            timeout_seconds=.1)
                    except Exception as exc:
                        if not self._storage_contention(exc) and not isinstance(exc, (TimeoutError, SettlementConflictError)):
                            raise
                        self._settlement_error = f"{type(exc).__name__}: {exc}"
                return completed
            assert result is not None
            if owned_retry_revision is not None and owned_result is not None:
                # The exact event already proves this retry was committed.
                # Recording its settlement must never submit it a second time.
                if record is not None:
                    self._settlement_journal.settle(record, "recorded",
                        {**record["evidence"], "execution_state": committed.state,
                         "execution_revision": committed.revision, "result_id": result.result_id,
                         "committed_retry_revision": owned_retry_revision}, timeout_seconds=operation_timeout())
                return committed
            try:
                handoff = {}
                if record is None and supervisor_completion_confirmed and self._settlement_journal is not None:
                    generation = (lease.execution_id, lease.attempt, lease.fence)
                    with self._diagnostic_pending_lock:
                        producer = self._lifecycle_producers.get(generation)
                    journal_binding = {key: self._settlement_storage[key]
                                       for key in ("path", "source_id", "kernel_path")}
                    handoff["_settlement_handoff"] = (producer, journal_binding, evidence)
                completed = self.kernel._complete_sdk_result(lease, result,
                    budget_envelope=budget, timeout_seconds=operation_timeout(),
                    supervisor_cleanup_confirmed=(supervisor_completion_confirmed
                        or (native_pending_checkpoint and record is not None)) and not deferred,
                    supervisor_not_invoked=supervisor_not_invoked and not deferred,
                    supervisor_registration_uncertain=supervisor_registration_uncertain and not deferred,
                    **handoff)
            except Exception as exc:
                if isinstance(exc, (StaleFenceError, InvalidStateTransitionError, ResultConflictError)):
                    # Cancellation/reap may have won while the independent
                    # receipt was being saved. Preserve that receipt and the
                    # immutable winner instead of surfacing a worker failure.
                    if record is None:
                        _wake_settlement()
                    with self.kernel._control_lock(.1):
                        return self.kernel.get(lease.execution_id)
                if isinstance(exc, BudgetClockUnknownError):
                    _wake_settlement()
                    self._activity_phase(lease, "result_pending", result_id=result.result_id,
                        durable_receipt=record is not None,
                        error=f"{type(exc).__name__}: {exc}", receipt_error=self._settlement_error)
                    return snapshot
                if not self._storage_contention(exc) and not isinstance(exc, TimeoutError):
                    raise
                _wake_settlement()
                self._activity_phase(lease, "result_pending", result_id=result.result_id,
                    durable_receipt=record is not None,
                    error=f"{type(exc).__name__}: {exc}", receipt_error=self._settlement_error)
                return snapshot
            if record is not None:
                try:
                    state = "recovery_required" if completed.state == "recovery_required" else "recorded"
                    _settle_to = (
                        .5
                        if (
                            type(self._settlement_journal) is SettlementJournal
                            and SettlementJournal.settle is _BASE_SETTLE_SETTLE
                            and "settle" not in vars(self._settlement_journal)
                        )
                        else .1
                    )
                    self._settlement_journal.settle(record, state,
                        {**record["evidence"], "execution_state": completed.state, "execution_revision": completed.revision,
                         "result_id": result.result_id}, timeout_seconds=_settle_to)
                    if state == "recorded" and (supervisor_completion_confirmed or native_pending_checkpoint or supervisor_not_invoked):
                        self._resolve_diagnostic_handoff(lease)
                except Exception as exc:
                    self._settlement_error = f"{type(exc).__name__}: {exc}"
            elif (completed.result is not None and completed.result.result_id == result.result_id
                  and "script_output_recovery" not in evidence
                  and not (supervisor_completion_confirmed and self._settlement_journal is not None)):
                # The authoritative Kernel itself durably owns the exact result.
                # The independent journal still needs an exact receipt for
                # confirmed native cleanup and script artifact obligations.
                self._pending_settlements.persisted(retained_key)
            else:
                _wake_settlement()
            self._activity_phase(lease, "result_recorded", state=completed.state,
                result_id=result.result_id, source="kernel_complete")
            return completed
        finally:
            self._lifecycle_lock.release()

    def _execution_observation_pending(self, execution_id: str, attempt: int, fence: int) -> bool:
        """Inspect exact execution storage owners before releasing resources."""
        if self.kernel._budget_samples_pending(execution_id):
            return True
        if (self._script_output_recovery is not None
                and (self._script_output_discovery_pending
                     or self._script_output_recovery.pending(execution_id, attempt, fence))):
            return True
        generation = (execution_id, attempt, fence)
        late_lock = getattr(self, "_late_thread_lock", None)
        if late_lock is not None:
            if not late_lock.acquire(blocking=False):
                return True
            try:
                if generation in self._late_thread_owners:
                    return True
            finally:
                late_lock.release()
        if (self._script_output_recovery is not None
                and any(entry.key == generation and "script_output_recovery" in entry.evidence
                        for entry in self._pending_settlements.entries(self._pending_settlements.capacity))):
            return True
        with self._lifecycle_condition:
            recorders = tuple(self._retired_recorders)
            contexts = tuple(self._retired_observation_contexts)
            active = self._execution_recorders.get(generation)
            readers = tuple(self._recovery_completion_readers)
        if any(owner.lease is not None and
               (owner.lease.execution_id, owner.lease.attempt, owner.lease.fence) == generation
               for owner in readers):
            return True
        if active is not None:
            # The driver still owns final close/pop, even if the recorder's
            # workers have already exited. Keep its resource reservation.
            return True
        return any((recorder.identity.execution_id, recorder.identity.attempt, recorder.identity.fence) == generation
                   and recorder._owned_workers_alive() for recorder in recorders) or any(
            (context.lease.execution_id, context.lease.attempt, context.lease.fence) == generation
            and self._context_observation_pending(context) for context in contexts)

    def run_once(self, *, execution_id: str | None = None):
        """Run at most one claim, subject to volatile diagnostic backpressure.

        A call already past the final pre-claim check can race a new failed
        receipt from another worker. Existing claims are never revoked by this
        backpressure. Pending notes and overflow state do not survive a crash.
        """
        if (self.kernel.db_path != ':memory:'
                and self._settlement_journal is None
                and self._settlement_initialization_failure is not None):
            # Refuse before service startup or claim: without this receiver,
            # the claimed-execution diagnostic cannot be acknowledged locally.
            raise _UnpersistedDiagnosticsError(
                'completion settlement storage initialization failed; reopen Runtime after repair'
            ) from self._settlement_initialization_failure
        self._start_services()
        self._retry_diagnostic_notes(
            time.monotonic() + .1,
            batch_delivery=self._can_batch_lifecycle_notes(),
        )
        if self._diagnostic_claim_exclusions(execution_id)[0]:
            return None
        if (
            self._settlement_thread is None
            or not self._settlement_thread.is_alive()
            or self._unpersisted_settlement_facts()
        ):
            self.recover_completions(timeout_seconds=.25, _exclude_inflight=True)
        admission = self._pending_settlements.acquire()
        if admission is None:
            # Bound both active calls and outcomes waiting for persistence;
            # leave additional work queued until a reservation is released.
            return None
        with self._lifecycle_condition:
            if self._closed:
                self._pending_settlements.finish(admission)
                return None
            self._active_runs += 1
        handoff = {'admission': admission, 'transferred': False}
        try:
            return self._run_once_active(execution_id=execution_id, admission=admission, late_handoff=handoff)
        finally:
            if not handoff['transferred']:
                self._pending_settlements.finish(admission)
            with self._lifecycle_condition:
                self._active_runs -= 1
                active_after = self._active_runs
                self._lifecycle_condition.notify_all()
            if active_after == 0 and self._stop_event.is_set():
                wakeup = getattr(self, "_settlement_wakeup", None)
                if wakeup is not None:
                    wakeup.set()

    def _run_once_active(self, *, execution_id: str | None = None, admission: SettlementAdmission,
                         late_handoff: dict[str, Any] | None = None):
        self._assert_registry_current()
        limits = None if execution_id is None else self.kernel.get_execution_limits(execution_id)
        targeted_child = limits is not None and limits.get("parent_execution_id") is not None
        last_rejected = None
        while True:
            thread_slot_owned = False
            slot_semaphore: threading.BoundedSemaphore | bool | None = None
            effective_mode = self.isolation_mode
            process_execution_started = False
            running_lease = None
            snapshot = None
            claimed_snapshot = []
            claim_failure_code = None
            claim_failed_at = None
            lifecycle_producer_id = uuid.uuid4().hex
            phase = "claim"
            outcome_state = "unknown"
            fg_close_lock = getattr(self, "_settlement_inflight_lock", None)
            can_defer_fg_diag = (
                self._can_batch_lifecycle_notes()
                and type(self)._settle_outcome is InProcessRuntime._settle_outcome
                and "_settle_outcome" not in vars(self)
            )
            fg_close_active = getattr(self, "_foreground_outcome_active", None) if can_defer_fg_diag else None
            fg_close_generation = None
            if self.isolation_mode == "thread":
                slot_semaphore = self._acquire_thread_slot(child=targeted_child)
                if not slot_semaphore:
                    # Every running/timed-out call owns one slot until its
                    # underlying thread really exits.  Do not claim and queue
                    # more work behind a stuck call.
                    return last_rejected
                thread_slot_owned = True
            try:
                with self._lifecycle_lock if execution_id is None else self._bounded_lifecycle(
                        .1 if targeted_child else (.5 if os.name == "nt" else .1),
                        message="child lifecycle admission timed out"):
                    if self._closed or self._stop_requested.is_set():
                        return last_rejected
                    # Another worker may have lost its journal receipt since
                    # this call passed its first admission check.
                    blocked, exclusions = self._diagnostic_claim_exclusions(execution_id)
                    if blocked:
                        return last_rejected
                    include_thread = True
                    if (
                        execution_id is None
                        and self.isolation_mode == "process"
                        and getattr(self, "_thread_slots", None) is not None
                    ):
                        include_thread = self._has_available_thread_slot(child=targeted_child)
                    revisions = self._accepted_claim_revisions(include_thread=include_thread)
                    predicate = revisions
                    stored = self._budget_scan_continuation
                    if execution_id is None and stored is not None and stored[0] != predicate:
                        self._budget_scan_continuation = stored = None
                    scan_args = {}
                    if targeted_child:
                        scan_args['_claimed_snapshot'] = claimed_snapshot
                    if execution_id is None and stored is not None:
                        scan_args['budget_scan_cursor'] = stored[1]
                    admission_handlers = (
                        frozenset(
                            key for key, fn in self.handlers.items()
                            if handler_isolation(fn, self.isolation_mode) == "thread"
                        )
                        if self._delivery_activation is not None else None
                    )
                    try:
                        running_lease = self.kernel.claim_and_start(
                            self.worker_id,
                            lease_seconds=self.lease_seconds,
                            start_safety_seconds=self._handler_start_timeout() + 5.0,
                            registry_revisions=revisions,
                            execution_id=execution_id,
                            exclude_execution_ids=exclusions,
                            timeout_seconds=None if execution_id is None else (.1 if targeted_child else (1.0 if os.name == "nt" else .1)),
                            child_pool=targeted_child,
                            lifecycle_producer_id=lifecycle_producer_id,
                            lifecycle_slots=128,
                            completion_admission_version=1 if self._delivery_activation is not None else None,
                            completion_admission_handlers=admission_handlers,
                            **scan_args,
                        )
                    except BudgetScanContinuation as continuation:
                        if execution_id is None:
                            self._budget_scan_continuation = (predicate, continuation.cursor)
                        raise
                    if execution_id is None:
                        self._budget_scan_continuation = None
                    if running_lease is not None:
                        generation = (running_lease.execution_id, running_lease.attempt, running_lease.fence)
                        with self._diagnostic_pending_lock:
                            self._lifecycle_producers[generation] = lifecycle_producer_id
                            self._lifecycle_active_tokens.add(lifecycle_producer_id)
                            self._lifecycle_token_generations[lifecycle_producer_id] = generation
                    if (
                        running_lease is not None
                        and self.isolation_mode == "process"
                    ):
                        # Keep registration inside the same lifecycle lock as
                        # claim-and-start.  Cancellation cannot observe a
                        # running row without also seeing its registration
                        # marker.
                        self._begin_process_execution(running_lease)
                        process_execution_started = True
                if running_lease is None:
                    return last_rejected
                phase = "claimed_setup"
                try:
                    snapshot = self.kernel.get(running_lease.execution_id)
                except (OSError, sqlite3.OperationalError):
                    if claimed_snapshot:
                        snapshot, = claimed_snapshot
                        claim_failure_code = "claim_snapshot_unavailable"
                        claim_failed_at = self.kernel._wall_time()
                    raise
                # Persist the exact claimed generation before any handler can
                # start. After a crash this is evidence of a claim only: it
                # does not imply handler entry, an outcome, or tree cleanup.
                if not self._diagnostic_note(running_lease, "execution_claimed", {
                        "state": "claimed", "source": "runtime_claim"},
                        timeout_seconds=self._handler_start_timeout()):
                    claim_failure_code = "claim_diagnostic_unavailable"
                    raise _UnpersistedDiagnosticsError(
                        "claimed execution diagnostic not confirmed durable")
                self._begin_activity(running_lease)
                command = snapshot.command
                handler, permanent_error = self._handler_or_error(command)
                if permanent_error is not None:
                    last_rejected = self.kernel.dead_letter(
                        running_lease, permanent_error
                    )
                    continue
                assert handler is not None
                effective_mode = handler_isolation(handler, self.isolation_mode)
                gen_key = (running_lease.execution_id, running_lease.attempt, running_lease.fence)
                effective_map = getattr(self, "_effective_isolation_by_execution", None)
                if effective_map is not None:
                    effective_map[gen_key] = effective_mode
                if effective_mode == "thread":
                    if process_execution_started:
                        self._finish_process_execution(running_lease)
                        process_execution_started = False
                    if not thread_slot_owned:
                        self._ensure_thread_pool()
                        slot_semaphore = self._acquire_thread_slot(child=targeted_child, force_thread=True)
                        if not slot_semaphore:
                            can_retract = (
                                self._delivery_activation is None
                                or getattr(self, "_last_delivery_intent_registered", None) != gen_key
                            )
                            if can_retract:
                                try:
                                    self.kernel._release_unentered_claim(
                                        running_lease,
                                        max_control_redeliveries=max(1, self.max_control_redeliveries),
                                        delay_seconds=0.05,
                                        reason={"code": "thread_pool_busy"},
                                        retract_completion_admission=self._delivery_activation is not None,
                                        timeout_seconds=.25,
                                    )
                                except Exception:
                                    pass
                            return last_rejected
                        thread_slot_owned = True
                elif effective_mode == "process" and not process_execution_started:
                    self._begin_process_execution(running_lease)
                    process_execution_started = True
                use_delivery_activation = self._delivery_activation is not None and effective_mode == "thread"
                delivery_intent_id = None
                if use_delivery_activation:
                    self._last_delivery_intent_registered = None
                    try:
                        delivery_intent_id = self._admit_delivery_claim(running_lease)
                    except Exception:
                        if getattr(self, "_last_delivery_intent_registered", None) == gen_key:
                            claim_failure_code = "claim_delivery_admission_failed"
                        raise
                started_at = snapshot.started_at
                assert started_at is not None
                phase = "invocation"
                if effective_mode == "process":
                    outcome = self._invoke_process(handler, command, running_lease)
                else:
                    # The invocation wrapper owns pre-dispatch release; the
                    # actual future owns release after thread cleanup ends.
                    thread_slot_owned = False
                    if late_handoff is not None:
                        late_handoff['snapshot'] = snapshot
                    outcome = self._invoke_thread(handler, command, running_lease, child=targeted_child,
                                                  late_handoff=late_handoff, slot_semaphore=slot_semaphore)
                    # The done callback owns the slot from this point.  This
                    # remains true for a timeout: the Python thread may still
                    # be running and must continue to consume its slot.
                    thread_slot_owned = False
                outcome_state = "produced"
                if (
                    fg_close_lock is not None
                    and fg_close_active is not None
                    and self._can_batch_lifecycle_notes()
                    and "_settle_outcome" not in vars(self)
                ):
                    with fg_close_lock:
                        fg_close_active.add(gen_key)
                        fg_close_generation = gen_key
                try:
                    self._activity_phase(running_lease, "handler_outcome", kind=outcome.get("kind"),
                        code=outcome.get("code"), limiting_source=outcome.get("limiting_source"),
                        details=outcome.get("details"), telemetry_flush=outcome.get("telemetry_flush"),
                        isolation_mode=effective_mode,
                        process_stop="not_applicable" if effective_mode == "thread" else "unknown")
                    flush = outcome.get("telemetry_flush")
                    self._diagnostic_note(running_lease, "handler_outcome", {
                        "kind": outcome.get("kind"), "code": outcome.get("code"),
                        "details": outcome.get("details"), "telemetry_flush": flush,
                        "telemetry_incomplete": isinstance(flush, dict) and flush.get("state") != "confirmed"},
                        timeout_seconds=0)
                    phase = "settlement"
                    if use_delivery_activation:
                        if late_handoff is not None and late_handoff.get('transferred'):
                            # The worker owns the original outcome; a monitor's
                            # handoff marker must not occupy its receipt identity.
                            return self.kernel.get(running_lease.execution_id)
                        # A pre-commit candidate is only a fact, never an ordinary
                        # completion obligation that recovery could authorize.
                        has_committed_delivery = outcome.get("_sdk_kernel_committed_result") is not None
                        self._settle_outcome(
                            snapshot, running_lease, outcome, admission,
                            fact_only=True,
                        )
                        can_direct_reconcile = (
                            has_committed_delivery
                            and type(delivery_intent_id) is str
                            and type(self).recover_completions is Runtime.recover_completions
                            and "recover_completions" not in vars(self)
                            and self._delivery_activation is not None
                            and type(self._delivery_activation) is SettlementIntentActivation
                            and SettlementIntentActivation.reconcile_committed_delivery is _BASE_SIA_RECONCILE
                            and "reconcile_committed_delivery" not in vars(self._delivery_activation)
                            and type(getattr(self._delivery_activation, "_journal", None)) is SettlementJournal
                            and SettlementJournal._committed_delivery_proof is _BASE_SJ_PROOF
                            and "_committed_delivery_proof" not in vars(self._delivery_activation._journal)
                            and self._delivery_reconciler is not None
                            and type(self._delivery_reconciler) is CompletionDeliveryReconciler
                            and CompletionDeliveryReconciler.scan is _BASE_CDR_SCAN
                            and "scan" not in vars(self._delivery_reconciler)
                            and not (getattr(self, "_pending_settlements", None) is not None and self._pending_settlements.try_pending_count())
                            and not self._has_pending_committed_settlement_receipt(.05)
                        )
                        if can_direct_reconcile:
                            try:
                                self._delivery_activation.reconcile_committed_delivery(
                                    self.kernel,
                                    delivery_intent_id,
                                    deadline_at=time.monotonic() + (1.0 if os.name == "nt" else .25),
                                )
                            except Exception:
                                self.recover_completions(timeout_seconds=.25, _exclude_inflight=True)
                        else:
                            self.recover_completions(timeout_seconds=.25, _exclude_inflight=True)
                        return self.kernel.get(running_lease.execution_id)
                    if outcome.get("code") == "entry_admission_timeout" and outcome.get("_sdk_not_invoked") is True:
                        allow_redelivery = (
                            (self._host_attached or self._explicit_control_redeliveries or execution_id is None)
                            and self.max_control_redeliveries > 0
                        )
                        if allow_redelivery:
                            backoff = min(0.5, 0.02 * (2 ** min(snapshot.redelivery_count, 4)))
                            try:
                                redelivered = self.kernel._release_unentered_claim(
                                    running_lease,
                                    max_control_redeliveries=self.max_control_redeliveries,
                                    delay_seconds=backoff,
                                    reason={
                                        "code": outcome.get("code"),
                                        "details": outcome.get("details", {}),
                                    },
                                    supervisor_not_invoked=bool(outcome.get("_sdk_supervisor_not_invoked")),
                                    timeout_seconds=.25,
                                )
                            except (TimeoutError, sqlite3.OperationalError, StaleFenceError, InvalidStateTransitionError):
                                redelivered = None
                            if redelivered is not None:
                                return redelivered
                    outcome.pop("_sdk_not_invoked", None)
                    return self._settle_outcome(
                        snapshot, running_lease, outcome, admission,
                    )
                finally:
                    pending_mgr = getattr(self, "_pending_settlements", None)
                    if pending_mgr is not None and pending_mgr.identities():
                        wakeup = getattr(self, "_settlement_wakeup", None)
                        if wakeup is not None:
                            wakeup.set()
            except Exception as exc:
                if running_lease is None:
                    try:
                        exc.execution_context = {"execution_assignment": "execution_unassigned",
                            "worker_id": self.worker_id, "phase": phase}
                    except (AttributeError, TypeError):
                        pass
                    raise
                generation = (running_lease.execution_id, running_lease.attempt, running_lease.fence)
                with self._lifecycle_lock:
                    registration = self._process_registration_events.get(generation)
                    cleanup = ("confirmed" if registration is not None and registration.cleanup_confirmed
                               else "unknown") if effective_mode == "process" else "not_applicable"
                if claim_failure_code is not None and effective_mode == "process":
                    cleanup = "not_invoked"
                saved = self._diagnostic_note(running_lease, "worker_invocation_escaped", {
                    "phase": phase, "exception_type": type(exc).__name__, "message": str(exc)[:2048],
                    "outcome": outcome_state, "process_cleanup": cleanup})
                claim_settlement_error = None
                if claim_failure_code is not None:
                    # This call still owns the exact claim and has not reached
                    # either invocation path. Retain a control failure for the
                    # normal settlement CAS, including if its writer is busy.
                    try:
                        completed = self._settle_outcome(snapshot, running_lease, {
                            "kind": "error", "code": claim_failure_code,
                            "message": str(exc), "retryable": False, "control_error": True,
                            "effect_ids": [], "details": {"phase": phase,
                                "cause": type(exc).__name__, "handler_invocation": "not_invoked"},
                            **({} if claim_failed_at is None else {"completed_at": claim_failed_at}),
                        }, admission)
                        if targeted_child and claim_failure_code == "claim_snapshot_unavailable":
                            # A child driver can keep reading its original
                            # claim if only result publication is still busy.
                            return completed
                    except Exception as settlement_error:
                        claim_settlement_error = f"{type(settlement_error).__name__}: {settlement_error}"
                        if targeted_child and claim_failure_code == "claim_snapshot_unavailable":
                            # Publication may have lost to another decision,
                            # or the winner's read may itself be unavailable.
                            # Keep the driver on the original result path.
                            self._settlement_error = claim_settlement_error
                            return snapshot
                # Keep existing exception types (including control/CAS errors)
                # while attaching the exact claim to the original exception.
                try:
                    exc.execution_context = {"execution_id": running_lease.execution_id,
                        "attempt": running_lease.attempt, "fence": running_lease.fence,
                        "phase": phase, "process_cleanup": cleanup, "diagnostic_saved": saved}
                    if claim_settlement_error is not None:
                        exc.execution_context["claim_settlement_error"] = claim_settlement_error
                    exc.add_note(f"execution context: {exc.execution_context!r}")
                except (AttributeError, TypeError):
                    pass
                raise
            finally:
                self._recover_script_output(time.monotonic() + .1)
                if process_execution_started:
                    # Native invocation has already completed containment.
                    # Final telemetry collection must not keep cancellation
                    # waiting for a process tree that has been reaped.
                    self._finish_process_execution(running_lease)
                try:
                    if 'running_lease' in locals() and running_lease is not None:
                        generation = (running_lease.execution_id, running_lease.attempt, running_lease.fence)
                        effective_map = getattr(self, "_effective_isolation_by_execution", None)
                        if effective_map is not None:
                            effective_map.pop(generation, None)
                        with self._lifecycle_condition:
                            recorder = self._execution_recorders.get(generation)
                        if recorder is not None:
                            closing_deadlines = getattr(self, "_closing_recorder_deadlines", None)
                            if fg_close_lock is not None and closing_deadlines is not None:
                                with fg_close_lock:
                                    closing_deadlines[generation] = time.monotonic() + .25
                            try:
                                receipt = recorder.close()
                            except BaseException:
                                if fg_close_lock is not None and closing_deadlines is not None:
                                    with fg_close_lock:
                                        closing_deadlines.pop(generation, None)
                                raise
                            finally:
                                self._retain_observation_workers(recorder)
                                # Recorder retirement uses its own ownership lock;
                                # a busy business-control lock must not block the
                                # caller after its original result was retained.
                                with self._lifecycle_condition:
                                    if self._execution_recorders.get(generation) is recorder:
                                        self._execution_recorders.pop(generation)
                            if fg_close_lock is not None:
                                with fg_close_lock:
                                    if closing_deadlines is not None:
                                        closing_deadlines.pop(generation, None)
                                    if (
                                        fg_close_active is not None
                                        and self._can_batch_lifecycle_notes()
                                        and "_settle_outcome" not in vars(self)
                                    ):
                                        fg_close_active.add(generation)
                                        fg_close_generation = generation
                            local = recorder.snapshot()
                            self._diagnostic_note(running_lease, "driver_close", {
                                "receipt": receipt, "dropped_events": local["dropped_events"],
                                "collection_gaps": local["collection_gaps"], "error": local["error"],
                                "telemetry_incomplete": not receipt.get("final_flush_persisted", False)
                                    or not receipt.get("source_closed", False)
                                    or local["dropped_events"] > 0 or local["collection_gaps"] > 0},
                                _mark_producer_finished=lifecycle_producer_id)
                            with self._diagnostic_pending_lock:
                                if (self._diagnostic_pending_overflow
                                        or running_lease.execution_id in self._diagnostic_failed_executions):
                                    self._lifecycle_finished.discard(lifecycle_producer_id)
                        # A completed future may have deferred release while this
                        # driver recorder was still registered. Revisit only that
                        # exact completed generation after retiring the driver.
                        with self._thread_lock:
                            finished_authority = (self._thread_authority_by_execution.get(generation)
                                if generation in self._thread_done else None)
                        if finished_authority is not None:
                            self._finalize_thread(finished_authority, generation)
                    if thread_slot_owned:
                        self._release_thread_slot(
                            child=targeted_child,
                            force_thread=(effective_mode == "thread" or self.isolation_mode == "thread"),
                            slot_semaphore=slot_semaphore,
                        )
                    if running_lease is not None:
                        if (
                            fg_close_generation is None
                            and fg_close_lock is not None
                            and fg_close_active is not None
                            and self._can_batch_lifecycle_notes()
                            and "_settle_outcome" not in vars(self)
                        ):
                            generation = (running_lease.execution_id, running_lease.attempt, running_lease.fence)
                            with fg_close_lock:
                                fg_close_active.add(generation)
                            fg_close_generation = generation
                        with self._diagnostic_pending_lock:
                            # A fact that could not be retained must leave the
                            # claim-time producer open across a driver restart.
                            # Its open reservation is the durable admission fence;
                            # only host-authorized producer recovery can close it.
                            if (not self._diagnostic_pending_overflow and
                                    running_lease.execution_id not in self._diagnostic_failed_executions and
                                    lifecycle_producer_id in self._lifecycle_active_tokens):
                                self._lifecycle_finished.add(lifecycle_producer_id)
                            has_diag_attrs = (
                                hasattr(self, "_diagnostic_pending")
                                and hasattr(self, "_lifecycle_enqueued")
                            )
                            need_final_diag_retry = (
                                True if not has_diag_attrs else bool(
                                    self._diagnostic_pending
                                    or self._lifecycle_enqueued
                                    or self._lifecycle_finished
                                )
                            )
                        if need_final_diag_retry:
                            self._retry_diagnostic_notes(
                                time.monotonic() + .25,
                                batch_delivery=self._can_batch_lifecycle_notes(),
                            )
                finally:
                    if fg_close_generation is not None and fg_close_lock is not None and fg_close_active is not None:
                        with fg_close_lock:
                            fg_close_active.discard(fg_close_generation)


Runtime = InProcessRuntime
