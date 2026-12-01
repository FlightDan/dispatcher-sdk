"""Bounded factual return-time capture ordered with live Kernel writers.

The read snapshot is a completion fact, not renewed execution authority. It
neither samples a new budget nor clears an outstanding budget observation.
"""
from __future__ import annotations

import math
import os
from dataclasses import dataclass, replace
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any

from .._inspection import InspectionBudget, InspectionBudgetExceeded
from .._sqlite_errors import is_sqlite_contention
from ..storage_connection import _connect_reservation
from .budget import BudgetClockUnknownError, BudgetEnvelope, ClockCheckpoint, sample_clock
from .budget_capture import _KernelBudgetCapture
from .contracts import ExecutionLease
from .errors import _ControlAdmissionTimeout, StorageIsolationError, _TransactionAdmissionDeadlineExceeded


class _CompletionSamplingGuardPending(BudgetClockUnknownError):
    """A global guard fenced capture before the return's wall sample began."""


_IDENTITY_BYTES = 4096
_MAX_ANCESTRY = 64

_DIAGNOSTIC_REASONS = frozenset({'canonical_path', 'floor_without_ack', 'floor_above_ack',
    'store_identity', 'ack_invalidated', 'recovery_floor'})
_ACK_STATES = frozenset({'available', 'missing', 'connection', 'process', 'thread', 'ordering', 'recovery'})


def _floor_unknown(reason, sample, retained_floor, floor, ack_state, ack=None):
    """Attach bounded diagnostic facts; these never grant clock authority."""
    error = BudgetClockUnknownError('completion_clock_original_floor_unproven')
    error._completion_clock_diagnostic = {'reason': reason, 'ack_state': ack_state,
        'sample_wall_at': sample.wall_at, 'retained_floor': retained_floor,
        'observed_floor': floor, 'ack_floor': None if ack is None else ack[2]}
    return error


def _completion_clock_diagnostic(error):
    """Copy only a bounded, typed diagnostic into an unknown outcome."""
    value = getattr(error, '_completion_clock_diagnostic', None)
    keys = {'reason', 'ack_state', 'sample_wall_at', 'retained_floor', 'observed_floor', 'ack_floor'}
    if type(value) is not dict or set(value) != keys:
        return None
    if (type(value['reason']) is not str or value['reason'] not in _DIAGNOSTIC_REASONS
            or type(value['ack_state']) is not str or value['ack_state'] not in _ACK_STATES):
        return None
    for key in ('sample_wall_at', 'retained_floor', 'observed_floor', 'ack_floor'):
        item = value[key]
        if key == 'ack_floor' and item is None:
            continue
        if type(item) is not float or not math.isfinite(item) or item < 0:
            return None
    return dict(value)


def _identifier(value: Any, name: str) -> str:
    if (type(value) is not str or len(value) > _IDENTITY_BYTES
            or not value.strip()
            or len(value.encode("utf-8")) > _IDENTITY_BYTES):
        raise StorageIsolationError(f"completion clock {name} is unavailable or oversized")
    return value


def _finite(value: Any, name: str) -> float:
    if type(value) not in (int, float):
        raise StorageIsolationError(f"completion clock {name} is not finite")
    try:
        number = float(value)
    except OverflowError as error:
        raise StorageIsolationError(f"completion clock {name} is not finite") from error
    if not math.isfinite(number) or number < 0:
        raise StorageIsolationError(f"completion clock {name} is not finite")
    return number


def _owned_capture(context: Any, kernel: Any, execution_id: str) -> tuple[str, BudgetEnvelope] | None:
    """Freeze positive local ownership without waiting on a live sampler.

    Pending tuples and envelopes are immutable. Registry publication precedes
    the arm COMMIT; a concurrent retirement can conservatively remove proof,
    but cannot change the already captured fact into new business authority.
    """
    owner = getattr(context, "_budget_capture", None)
    captured = _owned_capture_owner(owner, kernel, execution_id)
    if captured is not None:
        return captured
    proof = _child_capture_handoff(context, kernel, execution_id)
    if proof is None:
        return None
    owner, pending = proof
    return _owned_capture_owner(owner, kernel, execution_id, pending=pending)


def _child_capture_handoff(
    context: Any, kernel: Any, execution_id: str,
) -> tuple[_KernelBudgetCapture, tuple[str, BudgetEnvelope]] | None:
    """Find the exact captured fact handed off by this Context's child call."""
    from .children import HandlerChildren

    children = getattr(context, "children", None)
    if (type(children) is not HandlerChildren or children._budget_context is not context
            or children.kernel is not kernel
            or children.command is not getattr(context, "command", None)
            or children.parent_lease is not getattr(context, "lease", None)):
        return None
    proof = children._completion_capture
    if type(proof) is not tuple or len(proof) != 2:
        return None
    owner, pending = proof
    if (type(owner) is not _KernelBudgetCapture or owner.kernel is not kernel
            or owner.execution_id != execution_id or type(pending) is not tuple
            or len(pending) != 2 or type(pending[0]) is not str or type(pending[1]) is not BudgetEnvelope):
        return None
    if (_owned_capture_owner(owner, kernel, execution_id, pending=pending) is None
            and not _child_capture_acknowledged(owner, pending)):
        return None
    return owner, pending


def _child_capture_acknowledged(owner: _KernelBudgetCapture, pending: tuple[str, BudgetEnvelope]) -> bool:
    captured = owner._captured_fact
    return (owner._pending is None and owner._published_token == pending[0]
            and type(owner._published) is BudgetEnvelope and captured is not None
            and captured[0] == pending[0] and captured[1] is pending[1])


def _owned_capture_owner(owner: Any, kernel: Any,
                         execution_id: str, *, pending=None) -> tuple[str, BudgetEnvelope] | None:
    """Borrow an exact registered caller's immutable captured fact."""
    if (type(owner) is not _KernelBudgetCapture or owner.kernel is not kernel
            or owner.execution_id != execution_id):
        return None
    pending = owner._pending if pending is None else pending
    if (type(pending) is not tuple or len(pending) != 2
            or type(pending[1]) is not BudgetEnvelope):
        return None
    token = _identifier(pending[0], "owned sampling token")
    if kernel._budget_sample_owners.get(token) is not owner or owner._pending is not pending:
        return None
    return token, pending[1]


def _read_floor(connection: sqlite3.Connection, lease: ExecutionLease,
                budget: InspectionBudget, *, owned_token: str | None = None,
                additional_owned_tokens: tuple[str, ...] = (),
                identity: tuple[str, int, int] | None = None,
                strict_identity: bool = False,
                _serialized_guard_signal: bool = False) -> float:
    """Read bounded schema, watermark and ancestry authority.

    Completion provenance keeps its existing attempt-bound ancestry behavior.
    Delivery additionally requires every inspected identity to remain exact.
    An owned token always belongs only to the supplied original lease, even
    when delivery starts ancestry inspection at that lease's terminal child.
    """
    from ._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION

    budget.check()
    markers = [tuple(row) for row in connection.execute(
        "SELECT CASE WHEN typeof(component)='text' AND length(CAST(component AS BLOB))<=64 "
        "THEN component END,CASE WHEN typeof(schema_version)='integer' THEN schema_version END,"
        "typeof(schema_version) FROM kernel_schema_meta LIMIT 2").fetchall()]
    if markers != [("execution_kernel", KERNEL_STORAGE_SCHEMA_VERSION, "integer")]:
        raise StorageIsolationError("completion clock requires the current Kernel schema")
    budget.check()
    clocks = connection.execute(
        "SELECT CASE WHEN typeof(singleton)='integer' THEN singleton END,"
        "CASE WHEN typeof(watermark) IN ('integer','real') THEN watermark END,"
        "typeof(singleton),typeof(watermark) "
        "FROM kernel_clock LIMIT 2").fetchall()
    if (len(clocks) != 1 or clocks[0][0] != 1 or clocks[0][2] != "integer"
            or clocks[0][3] not in {"integer", "real"}):
        raise StorageIsolationError("completion clock watermark row is unavailable or malformed")
    floor = _finite(clocks[0][1], "watermark")

    # Every guarded sampler can later raise this shared watermark, even when
    # its execution is unrelated to this lease. Inspect guards in the same
    # snapshot as the watermark: an ACK atomically deletes its guard and
    # commits its floor. A positively captured token is borrowed only for the
    # original lease; the ancestry checks below still validate its identity.
    tokens = tuple(token for token in (owned_token, *additional_owned_tokens)
                   if token is not None)
    where = ""
    parameters: tuple[Any, ...] = ()
    if tokens:
        matching_token = " OR ".join("token IS ?" for _ in tokens)
        where = (" WHERE NOT (execution_id IS ? AND reason IS 'sampling' AND ("
                 + matching_token + "))")
        parameters = (lease.execution_id, *tokens)
    budget.check()
    global_guard = connection.execute(
        "SELECT CASE WHEN reason IN ('sampling','legacy_unprotected') "
        "THEN reason END FROM kernel_budget_samples" + where + " LIMIT 1",
        parameters).fetchone()
    if global_guard is not None:
        reason = global_guard[0]
        if reason not in {'sampling', 'legacy_unprotected'}:
            raise StorageIsolationError("completion clock sampling guard is malformed")
        error_type = (_CompletionSamplingGuardPending
                      if _serialized_guard_signal and reason == 'sampling' else BudgetClockUnknownError)
        raise error_type("budget_clock_sample_unresolved:" + reason)

    execution_id: str | None = lease.execution_id if identity is None else identity[0]
    expected_pair = (lease.attempt, lease.fence) if identity is None else identity[1:]
    _identifier(execution_id, "execution identity")
    if strict_identity and (len(expected_pair) != 2
            or any(type(value) is not int or value < 1 for value in expected_pair)):
        raise StorageIsolationError("child result ancestry identity is malformed")
    seen: set[str] = set()
    while execution_id is not None:
        budget.check()
        if execution_id in seen or len(seen) >= _MAX_ANCESTRY:
            raise BudgetClockUnknownError("completion clock ancestry cannot be established")
        seen.add(execution_id)
        current_identity = connection.execute(
            "SELECT CASE WHEN typeof(attempt)='integer' THEN attempt END,"
            "CASE WHEN typeof(fence)='integer' THEN fence END "
            "FROM kernel_executions WHERE execution_id=?",
            (execution_id,)).fetchone()
        # A newer attempt is not this return fact's ancestry. Its constraints
        # or pending samples cannot replace the immutable original floor.
        # Revocation/lease expiry remains the later settlement CAS's concern.
        if current_identity is not None and (type(current_identity[0]) is not int
                or type(current_identity[1]) is not int):
            raise StorageIsolationError("completion clock execution identity is malformed")
        if current_identity is None or tuple(current_identity) != expected_pair:
            if strict_identity:
                raise BudgetClockUnknownError("child result ancestry identity cannot be established")
            break
        # Bound scalar reads before materialization; business payloads and
        # serialized budget constraints never enter this diagnostic path.
        guards = connection.execute(
            "SELECT CASE WHEN typeof(token)='text' AND length(CAST(token AS BLOB))<=4096 "
            "THEN token END,CASE WHEN typeof(reason)='text' AND length(CAST(reason AS BLOB))<=128 "
            "THEN reason END "
            "FROM kernel_budget_samples WHERE execution_id=? LIMIT 2",
            (execution_id,)).fetchall()
        for token, reason in guards:
            _identifier(token, "sampling token")
            if reason not in {"sampling", "legacy_unprotected"}:
                raise StorageIsolationError("completion clock sampling guard is malformed")
        if guards and not (len(guards) == 1 and execution_id == lease.execution_id
                and guards[0][1] == "sampling"
                and guards[0][0] in (owned_token, *additional_owned_tokens)):
            # Only this Context's fully captured fact proves a factual return
            # floor. Extra, foreign, parent, and uncaptured guards still fence
            # it. No marker is acknowledged or cleared by this reader.
            reason = "legacy_unprotected" if any(row[1] == "legacy_unprotected" for row in guards) else "sampling"
            raise BudgetClockUnknownError("budget_clock_sample_unresolved:" + reason)
        parent = connection.execute(
            "SELECT CASE WHEN typeof(parent_execution_id)='text' "
            "AND length(CAST(parent_execution_id AS BLOB))<=4096 THEN parent_execution_id END,"
            "typeof(parent_execution_id),"
            "CASE WHEN typeof(parent_attempt)='integer' THEN parent_attempt END,"
            "CASE WHEN typeof(parent_fence)='integer' THEN parent_fence END "
            "FROM kernel_execution_limits WHERE execution_id=?",
            (execution_id,)).fetchone()
        if parent is None:
            raise BudgetClockUnknownError("completion clock execution limits are missing")
        if parent[1] == "null":
            execution_id = None
        else:
            execution_id = _identifier(parent[0], "parent identity")
            if (type(parent[2]) is not int or parent[2] < 1
                    or type(parent[3]) is not int or parent[3] < 1):
                raise StorageIsolationError("completion clock parent identity is malformed")
            expected_pair = (parent[2], parent[3])
    budget.check()
    return floor


class _CompletionReaderLifetime:
    """One storage reservation; retries own the same physically live reader.

    The capture stays on its original invocation thread. Cross-thread cleanup
    is allowed only after the full capture body has left; it never overlaps a
    statement, takes another wall sample, or opens another connection.
    """

    def __init__(self, context: Any, lease: ExecutionLease | None = None) -> None:
        self.context = context
        self.lease = lease
        self._body_done = threading.Event()
        self._close_lock = threading.Lock()
        self._connection: sqlite3.Connection | None = None
        self._close_error: BaseException | None = None

    def attached(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def close_connection(self, connection: sqlite3.Connection) -> None:
        try:
            connection.close()
        except BaseException as error:
            if self._close_error is None:
                self._close_error = error
            raise
        else:
            self._connection = None

    def body_finished(self, deadline: float) -> None:
        # Publication follows every original read/rollback/close statement.
        # An unsuccessful close keeps this Context reservation charged.
        self._body_done.set()
        if self._connection is None:
            self.context._release_completion_reader(self, deadline)

    def drain(self, deadline: float) -> None:
        if not self._body_done.wait(max(0., deadline - time.monotonic())):
            return
        if not self._close_lock.acquire(timeout=max(0., deadline - time.monotonic())):
            return
        try:
            if time.monotonic() >= deadline:
                return
            connection = self._connection
            if connection is not None:
                try:
                    self.close_connection(connection)
                except BaseException:
                    # The original error remains on this exact owner. A failed
                    # retry cannot discharge physical/maintenance ownership.
                    return
            self.context._release_completion_reader(self, deadline)
        finally:
            self._close_lock.release()


@dataclass(frozen=True, slots=True)
class _CompletionObservation:
    completed_at: float
    sample: ClockCheckpoint | None
    envelope: BudgetEnvelope | None
    lease: ExecutionLease | None


def capture_completion_time(context: Any, *, timeout_seconds: float = .1) -> float:
    """Capture an original return fact within one unrenewed control window.

    File-backed standard Kernels reserve the writer before their committed snapshot.
    The actual return sample is taken once, before SQLite admission; retries
    reuse it. Custom and in-memory Kernels retain their bounded clock method.
    Any unavailable fact is raised to the caller, which owns the original
    outcome and its unknown-clock receipt.
    """
    return _capture_completion_observation(context, timeout_seconds=timeout_seconds).completed_at


def _capture_serialized_completion_observation(context: Any, *, timeout_seconds: float = .1,
                                                _boundary_owner=None,
                                                _work_deadline: float | None = None,
                                                _check_authority=None) -> _CompletionObservation:
    """Publish an original return observation before releasing its write fence.

    The exact raw sample and input fact remain separate from any later ACK
    output. This grants no result, lease renewal, or delivery authority.
    """
    from .context import HandlerContext
    from .sqlite import SQLiteKernel
    if type(context) is not HandlerContext or type(context._kernel) is not SQLiteKernel:
        raise StorageIsolationError('serialized return requires a real SQLite context')
    if (type(timeout_seconds) not in (int, float) or not math.isfinite(timeout_seconds)
            or not 0 < timeout_seconds <= .1):
        raise ValueError('serialized return timeout must be positive and at most .1')
    kernel = context._kernel
    configured = kernel._default_control_timeout
    control_window = min(timeout_seconds, configured) if configured is not None else timeout_seconds
    budget = InspectionBudget(control_window, None)
    if _work_deadline is not None:
        if type(_work_deadline) not in (int, float) or not math.isfinite(_work_deadline):
            raise ValueError('native completion requires a finite original work deadline')
        # Native workers retain this exact cutoff from confirmed entry. Each
        # storage attempt stays short; their sum consumes the original work
        # window instead of manufacturing a fresh execution budget.
        budget.deadline = _work_deadline
    deadline = budget.deadline
    def tighten_deadline():
        nonlocal deadline
        if _work_deadline is not None:
            envelope = context._budget_envelope
            elapsed_sample = sample_clock(wall_time=envelope.checkpoint.wall_at)
            projected = envelope.deadline_monotonic(sample=elapsed_sample)
            if projected is not None:
                deadline = min(deadline, projected)
                budget.deadline = deadline
    def remaining():
        tighten_deadline()
        budget.check()
        if _check_authority is not None:
            _check_authority(deadline)
        tighten_deadline()
        # Check after sampling the interval so expiry stays an inspection
        # timeout and a zero-length slice never reaches SQLite admission.
        interval = min(control_window, deadline - time.monotonic())
        budget.check()
        return interval
    lifetime = _CompletionReaderLifetime(context)
    return_lock_owned = context._return_capture_lock._is_owned()
    budget_lock_owned = context._budget_lock._is_owned()
    if return_lock_owned and not budget_lock_owned:
        raise StorageIsolationError('return capture requires budget ownership before return ownership')
    def acquire_until(lock, message):
        while True:
            slice_seconds = remaining()
            if lock.acquire(timeout=slice_seconds):
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(message)

    try:
        context._reserve_completion_reader_nowait(lifetime, budget)
        if not budget_lock_owned:
            acquire_until(context._budget_lock, 'return budget ownership admission elapsed')
        if not return_lock_owned:
            acquire_until(context._return_capture_lock, 'return capture ownership admission elapsed')
        if context._observation_closed:
            raise BudgetClockUnknownError('completion_clock_context_closed')
        if ((context._owned_return_capture_started and
                (_boundary_owner is None or _boundary_owner is not context._owned_return_capture_owner))
                or (_boundary_owner is not None and not context._owned_return_capture_started)):
            raise StorageIsolationError('serialized return belongs to another boundary')

        def finish_capture(capture, expected_pending=None):
            if capture is None:
                return
            if (type(capture) is not _KernelBudgetCapture or capture.kernel is not kernel
                    or capture.execution_id != context.lease.execution_id):
                raise StorageIsolationError('return budget capture belongs to another execution')
            capture_lock_owned = capture._lock._is_owned()
            try:
                if not capture_lock_owned:
                    acquire_until(capture._lock, 'return pending budget ownership admission elapsed')
                pending = capture._pending
                if expected_pending is not None:
                    if (_owned_capture_owner(capture, kernel, context.lease.execution_id,
                                             pending=expected_pending) is None
                            and not _child_capture_acknowledged(capture, expected_pending)):
                        return
                    # The child wait can already have an ACK from maintenance.
                    # Its original floor still limits the parent return.
                    context._budget_envelope = context._budget_envelope.with_clock_floor(
                        expected_pending[1].checkpoint)
                    remaining()
                if pending is not None:
                    token, fact = pending
                    if type(fact) is not BudgetEnvelope:
                        raise BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
                    while capture._pending is not None:
                        try:
                            budget.check()
                            with kernel._control_lock(remaining()):
                                if (kernel._budget_sample_owners.get(token) is not capture
                                        or capture._pending is not pending):
                                    raise StorageIsolationError('return pending budget owner differs')
                                context._budget_envelope = capture.finish_pending(context.budget_envelope,
                                    timeout_seconds=remaining())
                        except Exception as error:
                            if (error.__cause__ is not None or _work_deadline is None
                                    or capture._pending is not pending or not (
                                        is_sqlite_contention(error) or type(error) in (TimeoutError, _ControlAdmissionTimeout))):
                                raise
                            remaining()  # recheck original authority and cutoff
                            time.sleep(min(.005, max(0., deadline-time.monotonic())))
            finally:
                if not capture_lock_owned and capture._lock._is_owned():
                    capture._lock.release()

        # The monitor and completed child wait can leave a captured floor.
        # Publish their exact facts before arming the separate return sample.
        finish_capture(context._budget_capture)
        child_capture = _child_capture_handoff(context, kernel, context.lease.execution_id)
        if child_capture is not None:
            finish_capture(*child_capture)
        owner = context._return_budget_capture
        if owner is None:
            owner = context._return_budget_capture = _KernelBudgetCapture(
                kernel, context.lease.execution_id)
            owner._serialized_mode = True
        owner_lock_owned = owner._lock._is_owned()
        try:
            if (not owner_lock_owned and
                    not owner._lock.acquire(timeout=remaining())):
                raise TimeoutError('return sample ownership admission elapsed')
            last_sampling_guard = None
            while owner._published is None:
                token = None if owner._pending is None else owner._pending[0]
                try:
                    if owner._pending is None:
                        # A sampled or interrupted observation must never be
                        # replaced by a fresh marker or wall sample.
                        if owner._serialized_sample_started:
                            raise BudgetClockUnknownError('serialized return sample has no pending fact')
                        token = kernel._begin_budget_sample(context.lease.execution_id,
                            timeout_seconds=remaining(), _owner=owner, _lease=context.lease)
                        # Admission progressed: an earlier foreign refusal no
                        # longer describes this exact owned marker's state.
                        last_sampling_guard = None
                    else:
                        token = owner._pending[0]
                    if owner._pending[1] is None:
                        if owner._serialized_sample_started:
                            raise BudgetClockUnknownError('serialized return sample is indeterminate')
                        kernel._finish_budget_sample(token, context.lease.execution_id,
                            context._budget_envelope, timeout_seconds=remaining(),
                            _owner=owner, _capture_lease=context.lease)
                    else:
                        owner.finish_pending(context._budget_envelope, timeout_seconds=remaining())
                except Exception as error:
                    # Retry only storage contention, within this capture's
                    # original deadline. Before sampling retain the exact
                    # marker; afterwards publish only its retained fact.
                    # A different live sampler can temporarily fence BEGIN.
                    # With no local marker or sample, waiting for admission
                    # without clearing or adopting that owner's authority.
                    waiting_for_sampler = (
                        not owner._serialized_sample_started
                        and ((owner._pending is None and (
                            isinstance(error, _CompletionSamplingGuardPending)
                            or (type(error) is BudgetClockUnknownError
                                and str(error) == 'budget_clock_sample_unresolved:sampling')))
                            or (type(error) is _CompletionSamplingGuardPending
                                and owner._pending == (token, None)
                                and kernel._budget_sample_owners.get(token) is owner)))
                    if ((isinstance(error, (InspectionBudgetExceeded, _TransactionAdmissionDeadlineExceeded, _ControlAdmissionTimeout))
                            or (type(error) is TimeoutError and str(error) == 'Kernel control admission budget elapsed'))
                            and error.__cause__ is None
                            and last_sampling_guard is not None
                            and not hasattr(error, 'budget_sample_token')
                            and not owner._serialized_sample_started
                            and (owner._pending is None or (
                                owner._pending == (token, None)
                                and kernel._budget_sample_owners.get(token) is owner))):
                        # Admission uses its own inspection object with this
                        # same cutoff. Its timeout does not mark our budget.
                        # Confirm our original cutoff before retaining the
                        # last refusal from this unchanged admission phase.
                        try:
                            budget.check()
                        except InspectionBudgetExceeded:
                            if budget.stopped_reason == 'timeout':
                                raise last_sampling_guard
                            raise error
                    last_sampling_guard = (error if waiting_for_sampler
                                           and error.__cause__ is None else None)
                    # A short floor inspection can expire before any raw
                    # sample exists, either before arming or under the exact
                    # owned marker. Spend only the original native work window
                    # on another attempt; never replace an uncertain marker.
                    pre_sample_inspection_timeout = (
                        type(error) is InspectionBudgetExceeded
                        and _work_deadline is not None
                        and not owner._serialized_sample_started
                        and ((token is None and owner._pending is None
                              and not hasattr(error, 'budget_sample_token'))
                             or (token is not None and owner._pending == (token, None)
                                 and kernel._budget_sample_owners.get(token) is owner))
                        and kernel._transaction_cleanup_unknown is None
                        and kernel._commit_connection_unknown is None)
                    if error.__cause__ is not None or not (
                            is_sqlite_contention(error) or waiting_for_sampler
                            or pre_sample_inspection_timeout
                            or ((type(error) in (TimeoutError, _ControlAdmissionTimeout) or (
                                type(error) is _TransactionAdmissionDeadlineExceeded
                                and not hasattr(error, 'budget_sample_token')))
                                and _work_deadline is not None)):
                        raise
                    if owner._serialized_sample_started and (
                            owner._pending is None or owner._pending[1] is None):
                        raise
                    tighten_deadline()
                    delay = deadline - time.monotonic()
                    if delay <= 0:
                        raise
                    time.sleep(min(.005, delay))
                    tighten_deadline()
                    try:
                        budget.check()
                    except InspectionBudgetExceeded:
                        if (budget.stopped_reason == 'timeout'
                                and waiting_for_sampler):
                            raise error
                        raise
                    if _check_authority is not None:
                        _check_authority(deadline)
                    tighten_deadline()
                    if time.monotonic() >= deadline:
                        raise
            fact, sample = owner._serialized_fact, owner._serialized_sample
            if type(fact) is not BudgetEnvelope or type(sample) is not ClockCheckpoint:
                raise BudgetClockUnknownError('serialized return original fact unavailable')
            remaining()
            return _CompletionObservation(max(sample.wall_at, fact.checkpoint.wall_at),
                sample, fact, context.lease)
        finally:
            if not owner_lock_owned and owner._lock._is_owned():
                owner._lock.release()
    finally:
        if not return_lock_owned and context._return_capture_lock._is_owned():
            context._return_capture_lock.release()
        if not budget_lock_owned and context._budget_lock._is_owned():
            context._budget_lock.release()
        lifetime.body_finished(deadline)


def _capture_completion_observation(context: Any, *, timeout_seconds: float = .1,
                                    _uncontended_reservation: bool = False) -> _CompletionObservation:
    """Retain the original sample only when the completion read succeeds."""
    if (type(timeout_seconds) not in (int, float) or not math.isfinite(timeout_seconds)
            or not 0 < timeout_seconds <= .1):
        raise ValueError("completion capture timeout must be finite, positive, and at most .1")
    budget = InspectionBudget(timeout_seconds, None)
    kernel = context._kernel
    from .sqlite import SQLiteKernel
    from .context import HandlerContext

    # Standalone helper contexts retain existing inline/affinity semantics.
    # Only a real HandlerContext participates in Runtime's lifetime tracking.
    if type(kernel) is SQLiteKernel and kernel.db_path != ":memory:":
        configured_timeout = kernel._default_control_timeout
        if configured_timeout is not None:
            assert budget.deadline is not None
            budget.deadline = min(budget.deadline, budget.started + configured_timeout)
    owner = _CompletionReaderLifetime(context) if isinstance(context, HandlerContext) else None
    if owner is not None:
        # No raw wall observation or storage open precedes this atomic gate.
        if _uncontended_reservation:
            context._reserve_completion_reader_nowait(owner, budget)
        else:
            context._reserve_completion_reader(owner, budget)
    try:
        return _capture_completion_time(context, budget, owner)
    finally:
        if owner is not None:
            assert budget.deadline is not None
            owner.body_finished(budget.deadline)


def _capture_completion_time(context: Any, budget: InspectionBudget,
                             owner: _CompletionReaderLifetime | None) -> _CompletionObservation:
    deadline = budget.deadline
    assert deadline is not None
    kernel = context._kernel
    from .sqlite import SQLiteKernel

    if type(kernel) is not SQLiteKernel or kernel.db_path == ":memory:":
        budget.check()
        with kernel._control_lock(max(0., deadline - time.monotonic())):
            completed_at = _finite(kernel.current_time(), "custom clock")
        budget.check()
        return _CompletionObservation(completed_at, None, None, None)

    # Read one immutable retained reference without waiting on the monitor's
    # budget lock. Stronger committed observations are covered by the snapshot
    # watermark; a pending observation remains explicitly unknown below.
    envelope = context._budget_envelope
    if type(envelope) is not BudgetEnvelope:
        raise BudgetClockUnknownError("completion clock retained budget is missing")
    lease = context.lease
    if type(lease) is not ExecutionLease:
        raise StorageIsolationError("completion clock requires an exact execution lease")
    _identifier(lease.execution_id, "execution identity")
    _identifier(lease.lease_id, "lease identity")
    owned = _owned_capture(context, kernel, lease.execution_id)
    if owned is not None:
        # Borrow only its checkpoint. Original Context constraints/entry stay
        # unchanged even if a captured observer used a different envelope.
        envelope = envelope.with_clock_floor(owned[1].checkpoint)
    # Freeze the optional local hint before the original wall observation.
    # A strict same-thread monotonic ordering proves only already confirmed
    # commits, independent of the boot-clock domain used by the envelope.
    ack = kernel._completion_clock_ack
    lower = time.perf_counter_ns()
    ack_state = ('missing' if ack is None else 'connection' if ack[0] is not kernel._connection
        else 'process' if ack[3] != os.getpid() else 'thread' if ack[4] is not threading.current_thread()
        else 'ordering' if ack[5] > lower else 'available')
    if ack_state != 'available':
        ack = None
    sample = sample_clock(wall_time=kernel._wall_time())
    try:
        completed_at = _read_completion_time(kernel, lease, envelope, sample, budget, owner,
            owned_token=None if owned is None else owned[0], local_ack=ack, local_ack_state=ack_state)
        if completed_at > sample.wall_at:
            envelope = envelope.with_clock_floor(replace(sample, wall_at=completed_at))
        return _CompletionObservation(completed_at, sample, envelope, lease)
    except Exception as error:
        # The read body attributes retryable admission or its own inspection
        # exhaustion only after physical close. Keep the original return
        # sample; recovery still has to validate every storage predicate.
        if (getattr(error, "_completion_clock_retryable", False)
                and error.__cause__ is None):
            configured = kernel._default_control_timeout
            error._completion_clock_proof = {
                "lease": lease.to_dict(), "budget_envelope": envelope.to_dict(),
                "sample": sample.to_dict(),
                "timeout_seconds": min(budget.timeout_seconds,
                    .1 if configured is None else configured)}
        raise


def resolve_completion_time(kernel: Any, lease: ExecutionLease, proof: Any,
                            context: Any, *, deadline: float) -> tuple[float, BudgetEnvelope]:
    """Retry the original sample under the current unrenewed control window."""
    if type(proof) is not dict or set(proof) != {
            "lease", "budget_envelope", "sample", "timeout_seconds"}:
        raise StorageIsolationError("completion clock proof is malformed")
    if ExecutionLease.from_dict(proof["lease"]) != lease:
        raise StorageIsolationError("completion clock proof belongs to another lease")
    timeout = proof["timeout_seconds"]
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= .1:
        raise StorageIsolationError("completion clock proof control bound is malformed")
    envelope = BudgetEnvelope.from_dict(proof["budget_envelope"])
    sample = ClockCheckpoint.from_dict(proof["sample"])
    # Validate continuity against the original checkpoint, never a later one.
    captured = envelope.recheckpoint(sample=sample)
    budget = InspectionBudget(timeout, None)
    assert budget.deadline is not None
    budget.deadline = min(budget.deadline, deadline)
    owner = _CompletionReaderLifetime(context, lease)
    context._reserve_completion_reader(owner, budget)
    try:
        completed_at = _read_completion_time(kernel, lease, envelope, sample, budget, owner)
        original_floor = max(sample.wall_at, captured.checkpoint.wall_at)
        if completed_at > original_floor:
            # The newer watermark may have been observed after the handler
            # returned. It cannot establish the original completion time.
            raise _floor_unknown('recovery_floor', sample, captured.checkpoint.wall_at,
                                 completed_at, 'recovery')
        return original_floor, captured
    finally:
        owner.body_finished(budget.deadline)


def _read_completion_time(kernel: Any, lease: ExecutionLease, envelope: BudgetEnvelope,
                          sample: ClockCheckpoint, budget: InspectionBudget,
                          owner: _CompletionReaderLifetime | None, *,
                          owned_token: str | None = None, local_ack=None,
                          local_ack_state: str = 'recovery') -> float:
    deadline = budget.deadline
    assert deadline is not None
    retained_floor = envelope.recheckpoint(sample=sample).checkpoint.wall_at
    path = Path(kernel.db_path).expanduser().resolve()
    connection = None
    reader_ready = False
    failure: BaseException | None = None
    result = None
    admission_error: Exception | None = None
    retryable_failure = False
    # The independent connection owns its maintenance participation until
    # actual close, including an unsuccessful close retained by its factory.
    try:
        budget.check()
        while True:
            if budget.expired():
                if admission_error is not None:
                    raise admission_error
                budget.check()
            try:
                if connection is None:
                    if owner is None:
                        connection = _connect_reservation(path, timeout=0)
                    else:
                        connection = _connect_reservation(path, timeout=0, check_same_thread=False)
                        owner.attached(connection)
                if not reader_ready:
                    connection.execute("PRAGMA trusted_schema=OFF")
                    budget.install(connection)
                    reader_ready = True
                # A reader snapshot can miss a writer that sampled before the
                # return but has not committed. Fence such writers before
                # reading, then prohibit every data mutation on this handle.
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("PRAGMA query_only=ON")
                floor = _read_floor(connection, lease, budget,
                    owned_token=owned_token)
                if path != kernel._completion_clock_connection_path:
                    raise _floor_unknown('canonical_path', sample, retained_floor, floor, local_ack_state, local_ack)
                original_floor = max(sample.wall_at, retained_floor)
                if floor > original_floor:
                    if local_ack is None:
                        raise _floor_unknown('floor_without_ack', sample, retained_floor, floor, local_ack_state)
                    if floor > local_ack[2]:
                        raise _floor_unknown('floor_above_ack', sample, retained_floor, floor, local_ack_state, local_ack)
                    budget.check()
                    identity = connection.execute(
                        "SELECT CASE WHEN typeof(store_id)='text' AND "
                        "length(CAST(store_id AS BLOB))<=4096 THEN store_id END "
                        "FROM kernel_store_identity WHERE singleton=1").fetchone()
                    if identity is None or identity[0] != local_ack[1]:
                        raise _floor_unknown('store_identity', sample, retained_floor, floor, local_ack_state, local_ack)
                    # Kernel.close clears the exact hint under the same lock
                    # that serializes writers, before releasing participation.
                    # Check after establishing this snapshot, so a close and
                    # supported replacement in the gap cannot reuse an ACK.
                    if kernel._completion_clock_ack is not local_ack:
                        raise _floor_unknown('ack_invalidated', sample, retained_floor, floor, local_ack_state, local_ack)
                result = max(sample.wall_at, retained_floor, floor)
                break
            except (sqlite3.OperationalError, BudgetClockUnknownError) as error:
                transient = (is_sqlite_contention(error) or
                    type(error) is BudgetClockUnknownError and
                    str(error) == "budget_clock_sample_unresolved:sampling")
                if not transient:
                    raise
                admission_error = error
                if connection is not None:
                    try:
                        if connection.in_transaction:
                            connection.rollback()
                        # query_only is connection-scoped and survives an
                        # automatic or externally observed transaction rollback.
                        connection.execute("PRAGMA query_only=OFF")
                    except Exception as rollback_error:
                        raise error from rollback_error
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(.005, remaining))
    except BaseException as error:
        # Exhaustion after a prior refusal retains that original cause
        # rather than replacing it with a timer. A SQLite interruption must
        # be attributed to this reader's progress deadline, not just happen
        # to coincide with an expired window.
        code = getattr(error, "sqlite_errorcode", None)
        timed_interrupt = (isinstance(error, sqlite3.OperationalError)
            and budget.stopped_reason == "timeout"
            and (type(code) is int and code & 255 == sqlite3.SQLITE_INTERRUPT
                or code is None and str(error).lower() == "interrupted"))
        failure = (admission_error if (isinstance(error, InspectionBudgetExceeded) or timed_interrupt)
            and admission_error is not None else error)
        retryable_failure = (timed_interrupt or
            isinstance(error, InspectionBudgetExceeded) and budget.stopped_reason == "timeout" or
            failure is admission_error and (is_sqlite_contention(failure) or
                type(failure) is BudgetClockUnknownError and
                str(failure) == "budget_clock_sample_unresolved:sampling"))
    finally:
        if connection is not None:
            try:
                if owner is None:
                    connection.close()
                else:
                    owner.close_connection(connection)
            except BaseException as error:
                if failure is not None:
                    raise failure from error
                raise
    if failure is not None:
        if retryable_failure and failure.__cause__ is None:
            failure._completion_clock_retryable = True
        raise failure
    try:
        budget.check()
    except InspectionBudgetExceeded as error:
        # This final check also follows successful physical close. It may
        # retain the original sample without accepting the completed read.
        error._completion_clock_retryable = True
        raise
    assert result is not None
    return result
