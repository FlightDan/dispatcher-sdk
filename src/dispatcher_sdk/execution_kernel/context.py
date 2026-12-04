"""The narrow, lease-fenced API exposed to handlers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
import threading
import time

from .budget import BudgetClockUnknownError, BudgetEnvelope, ClockCheckpoint, ExecutionBudget, sample_clock
from .._sqlite_errors import is_sqlite_contention

from .contracts import ExecutionCommandV2, ExecutionLease
from .errors import (
    EffectRecoveryRequiredError,
    ExecutionNotFoundError,
    HandlerExecutionError,
    InvalidStateTransitionError,
    StaleFenceError,
    _BudgetSamplingAdmissionTimeout,
    _ControlAdmissionTimeout,
)
from .sqlite import SQLiteKernel

_BASE_SQLITE_VERIFY = SQLiteKernel.verify
_BASE_SQLITE_VERIFY_READONLY = getattr(SQLiteKernel, "_verify_active_lease_readonly", None)
_BASE_SQLITE_COMMIT_EFFECT = SQLiteKernel.commit_effect
_BASE_SQLITE_MARK_INDETERMINATE = SQLiteKernel.mark_effect_indeterminate

if TYPE_CHECKING:
    from ..observability import ExecutionActivity
    from .children import ChildCalls


@dataclass(frozen=True, slots=True)
class _BudgetObservation:
    """Exact inputs and result, with the observing lease's identity.

    The identity describes the observer; it does not authenticate a projected
    canonical row. Projection deliberately retains its legacy unfenced read;
    a merged row may have a weaker floor than the retained local envelope.
    """

    execution_id: str
    lease_id: str
    attempt: int
    fence: int
    source: str
    envelope: BudgetEnvelope
    sample: ClockCheckpoint
    view: ExecutionBudget
    projection_provenance: str | None = None


def _effect_failure_details(exc: BaseException) -> dict[str, str]:
    """Describe a failed call without executing its exception formatter.

    The effect has already been performed and its outcome is unknown. Running
    arbitrary ``__str__`` code here can prevent recording that uncertainty.
    """
    # Bypass a metaclass property named __name__ as well as __getattribute__.
    name = type.__dict__['__name__'].__get__(type(exc))
    name = name[:512].encode('utf-8', 'backslashreplace').decode('utf-8')
    message = 'effect call raised; exception message unavailable'
    # Only the exact builtin classes below and plain, bounded string args are
    # formatted. Subclasses may override __str__ or introduce arbitrary code.
    args = BaseException.args.__get__(exc, type(exc))
    if (any(type(exc) is builtin for builtin in (Exception, RuntimeError, ValueError, TypeError))
            and len(args) <= 8
            and all(type(arg) is str and len(arg) <= 4096 for arg in args)):
        message = BaseException.__str__(exc)
        message = message[:4096].encode('utf-8', 'backslashreplace').decode('utf-8')
    return {'code': 'effect_call_raised', 'message': message, 'exception_type': name}


class HandlerEffects:
    def __init__(
        self,
        kernel: SQLiteKernel,
        lease: ExecutionLease,
        is_active: Callable[[], bool],
    ) -> None:
        self._kernel = kernel
        self._lease = lease
        self._is_active = is_active
        self._effect_ids: list[str] = []

    @property
    def effect_ids(self) -> list[str]:
        return list(self._effect_ids)

    def _verify_active(self) -> None:
        if not self._is_active():
            raise StaleFenceError("handler authority has been revoked")
        self._kernel.verify(self._lease)

    def _verify_active_readonly_or_fallback(self) -> None:
        if not self._is_active():
            raise StaleFenceError("handler authority has been revoked")
        kernel = self._kernel
        if (
            type(kernel) is SQLiteKernel
            and SQLiteKernel.verify is _BASE_SQLITE_VERIFY
            and "verify" not in vars(kernel)
            and _BASE_SQLITE_VERIFY_READONLY is not None
            and getattr(SQLiteKernel, "_verify_active_lease_readonly", None) is _BASE_SQLITE_VERIFY_READONLY
            and "_verify_active_lease_readonly" not in vars(kernel)
            and kernel.db_path != ":memory:"
            and not self._lease.execution_id.startswith("sdk-managed:")
        ):
            try:
                kernel._verify_active_lease_readonly(self._lease)
                return
            except (sqlite3.OperationalError, _ControlAdmissionTimeout) as exc:
                if not (
                    (isinstance(exc, _ControlAdmissionTimeout) or is_sqlite_contention(exc))
                    and self._is_active()
                ):
                    raise
        kernel.verify(self._lease)

    def _verify_active_between_steps(self) -> None:
        self._verify_active_readonly_or_fallback()

    def _commit_claimed_effect(
        self, effect_id: str, response: Any, claim_id: str
    ) -> Any:
        kernel = self._kernel
        unpatched = (
            type(kernel) is SQLiteKernel
            and SQLiteKernel.commit_effect is _BASE_SQLITE_COMMIT_EFFECT
            and "commit_effect" not in vars(kernel)
        )
        if not unpatched:
            return kernel.commit_effect(effect_id, response, self._lease, claim_id)
        deadline = time.monotonic() + (2.0 if os.name == "nt" else 0.5)
        while True:
            try:
                return kernel.commit_effect(effect_id, response, self._lease, claim_id)
            except (sqlite3.OperationalError, _ControlAdmissionTimeout) as exc:
                if (
                    not (isinstance(exc, _ControlAdmissionTimeout) or is_sqlite_contention(exc))
                    or not self._is_active()
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(0.01)

    def _mark_claimed_effect_indeterminate(
        self, effect_id: str, details: Any, claim_id: str
    ) -> Any:
        kernel = self._kernel
        unpatched = (
            type(kernel) is SQLiteKernel
            and SQLiteKernel.mark_effect_indeterminate is _BASE_SQLITE_MARK_INDETERMINATE
            and "mark_effect_indeterminate" not in vars(kernel)
        )
        if not unpatched:
            return kernel.mark_effect_indeterminate(
                effect_id, details, self._lease, claim_id
            )
        deadline = time.monotonic() + (2.0 if os.name == "nt" else 0.5)
        while True:
            try:
                return kernel.mark_effect_indeterminate(
                    effect_id, details, self._lease, claim_id
                )
            except (sqlite3.OperationalError, _ControlAdmissionTimeout) as exc:
                if (
                    not (isinstance(exc, _ControlAdmissionTimeout) or is_sqlite_contention(exc))
                    or not self._is_active()
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(0.01)

    def is_active(self) -> bool:
        """Return whether this handler still owns the live execution fence."""
        try:
            self._verify_active()
        except StaleFenceError:
            return False
        return True

    def execute_once(
        self,
        effect_id: str,
        name: str,
        request: Any,
        perform: Callable[[], Any],
    ) -> Any:
        """Execute once, or return a previously committed response.

        A crash after preparation is intentionally not replayed under a newer
        fence.  The storage API marks that record indeterminate and requires an
        explicit recovery decision.
        """

        if not callable(perform):
            raise TypeError("perform must be callable")
        if "_verify_active" not in vars(self) and type(self)._verify_active is HandlerEffects._verify_active:
            self._verify_active_readonly_or_fallback()
        else:
            self._verify_active()
        record = self._kernel.prepare_effect(
            self._lease,
            effect_id=effect_id,
            name=name,
            request=request,
        )
        if record.state == "committed":
            if effect_id not in self._effect_ids:
                self._effect_ids.append(effect_id)
            return record.response
        claim = self._kernel.claim_effect(self._lease, effect_id)
        assert claim.claim_id is not None
        try:
            self._verify_active_between_steps()
            response = perform()
        except BaseException as exc:
            try:
                self._verify_active()
                self._mark_claimed_effect_indeterminate(
                    effect_id,
                    _effect_failure_details(exc),
                    claim.claim_id,
                )
            except StaleFenceError:
                raise
            raise EffectRecoveryRequiredError(
                effect_id, "effect call raised with an uncertain external outcome"
            ) from exc
        try:
            self._verify_active_between_steps()
            committed = self._commit_claimed_effect(
                effect_id, response, claim.claim_id
            )
        except BaseException as exc:
            try:
                self._verify_active()
                self._mark_claimed_effect_indeterminate(
                    effect_id,
                    {
                        "code": "effect_commit_failed",
                        "message": "effect returned but its durable commit failed",
                    },
                    claim.claim_id,
                )
            except BaseException:
                raise exc
            raise EffectRecoveryRequiredError(
                effect_id, "effect response could not be durably committed"
            ) from exc
        if effect_id not in self._effect_ids:
            self._effect_ids.append(effect_id)
        return committed.response


class _UnavailableActivity:
    """Telemetry failure has no authority over the handler's result."""

    def __init__(self, reason: str) -> None:
        self.reason = reason

    def start(self) -> _UnavailableActivity:
        return self

    def observe_process(self, process: Any, **kwargs: Any):
        class UnknownProcess:
            def snapshot(inner_self):
                return {"state": "unknown", "unknown_reason": self.reason}
        return UnknownProcess()

    def __getattr__(self, name: str):
        def unavailable(*args, **kwargs):
            receipt = {"state": "unknown", "reason": self.reason}
            return nullcontext(receipt) if name == "wait" else receipt
        return unavailable


class _UnavailableChildren:
    def __init__(self, reason: str) -> None:
        self.reason = reason

    def run(self, handler_id: str, payload: Any, *, request_id: str,
            timeout_seconds: float = 300.0, handler_contract_version: int = 1) -> dict[str, Any]:
        from .children import ChildExecutionError
        raise ChildExecutionError("child_service_unavailable", self.reason)

    def wait_for(self, execution_id: str, *, request_id: str,
                 timeout_seconds: float | None = None, reason: str = "child_result") -> dict[str, Any]:
        from .children import ChildExecutionError
        raise ChildExecutionError("child_service_unavailable", self.reason, execution_id=execution_id)


class HandlerContext:
    """Fenced effects, authoritative timing, activity, and bounded children."""

    def __init__(
        self,
        command: ExecutionCommandV2,
        lease: ExecutionLease,
        effects: HandlerEffects,
        *,
        budget_envelope: BudgetEnvelope | None = None,
        service_spec: Mapping[str, Any] | None = None,
    ) -> None:
        self.command = command
        self.lease = lease
        self.effects = effects
        self._kernel = effects._kernel
        self._budget_envelope = budget_envelope
        self._service_spec = dict(service_spec or {})
        self._entry_lock = threading.Lock()
        self._observation_lifecycle_lock = threading.Lock()
        self._observation_closed = False
        self._owns_journal = True
        self._observation_start_done = threading.Event()
        self._observation_start_done.set()
        self._completion_readers: set[Any] = set()
        self._completion_readers_done = threading.Event()
        self._completion_readers_done.set()
        self._budget_lock = threading.RLock()
        self._budget_capture = None
        self._return_budget_capture = None
        self._return_capture_lock = threading.RLock()
        self._owned_return_capture_started = False
        self._owned_return_capture_owner = None
        self._monitor_checkpoint = None
        self._last_monitor_observation = None
        self._entered = False
        self._handler_thread_id = None
        self._handler_invocation_active = False
        self._handler_invocation_frame_id = None
        self._handler_call_signature = None
        self._handler_expiry_observation = None
        self._entry_confirmed = False
        self._cached_expired_confirmation = False
        self._last_expiry_checkpoint_at: float | None = None
        self.activity: ExecutionActivity = _UnavailableActivity("observation_unavailable")
        self.children: ChildCalls = _UnavailableChildren(
            self._service_spec.get("child_service_error", "child service not configured"))
        self._journal: Any = None

    def _sample(self):
        return sample_clock(wall_time=self._kernel._wall_time())

    def _capture_budget(self, *, timeout_seconds: float | None = None) -> BudgetEnvelope:
        envelope = self.budget_envelope
        if self._observation_closed:
            from .sqlite import SQLiteKernel
            if isinstance(self._kernel, SQLiteKernel):
                return envelope
            return envelope.recheckpoint(sample=self._sample())
        if not self._service_spec.get("guard_budget"):
            # Legacy, directly constructed contexts still share SQLite's
            # global completion clock. Register before their wall observation,
            # then publish that exact fact before returning it to the caller.
            from .sqlite import SQLiteKernel
            if isinstance(self._kernel, SQLiteKernel):
                from .budget_capture import _KernelBudgetCapture
                if self._budget_capture is None:
                    self._budget_capture = _KernelBudgetCapture(self._kernel, self.command.execution_id,
                        sample=lambda: self._sample(), lease=self.lease)
                timeout = (1.0 if os.name == "nt" else .1) if timeout_seconds is None else timeout_seconds
                deadline = time.monotonic() + timeout
                if self._budget_capture._pending is not None:
                    envelope = self._budget_capture.finish_pending(envelope, timeout_seconds=timeout)
                return self._budget_capture(envelope, timeout_seconds=max(0., deadline-time.monotonic()))
            return envelope.recheckpoint(sample=self._sample())
        # A pending handler-entry record fences that attempt, but does not
        # publish an outside-transaction wall sample to unrelated completions.
        # Use the same registered sampling protocol before and after entry.
        view = envelope.view(sample=self._sample())
        remaining = view.remaining_work_seconds
        timeout = .1 if remaining is None else min(.1, max(.001, remaining))
        try:
            from .budget_capture import _KernelBudgetCapture
            from ._process_runtime import _capture_budget_until
            if self._budget_capture is None:
                self._budget_capture = _KernelBudgetCapture(self._kernel, self.command.execution_id)
            if timeout_seconds is not None:
                effective_timeout = (
                    min(0.1, timeout_seconds)
                    if (self._entry_confirmed and remaining is not None and remaining <= 0)
                    else min(timeout, timeout_seconds)
                )
                return self._budget_capture(envelope, timeout_seconds=effective_timeout)
            # Short control collisions consume the existing work window. A
            # budget read must not turn one transient ACK failure into a
            # business error while its exact live owner can still publish.
            window = (
                timeout
                if remaining is None
                else (0.1 if (self._entered and remaining <= 0) else max(0., remaining))
            )
            deadline = time.monotonic() + window
            def captured(updated):
                self._budget_envelope = self.budget_envelope.with_clock_floor(updated.checkpoint)
            def capture(current, *, timeout_seconds):
                if not self.effects._is_active():
                    raise HandlerExecutionError("execution_authority_revoked",
                                                "handler authority revoked during budget inspection")
                return self._budget_capture(current, timeout_seconds=timeout_seconds)
            return _capture_budget_until(envelope, capture, deadline, on_capture=captured)
        except BaseException as error:
            captured = getattr(error, "budget_sample_envelope", None)
            if captured is not None:
                self._budget_envelope = envelope.with_clock_floor(captured.checkpoint)
            raise

    def _capture_entry_budget(self) -> BudgetEnvelope:
        """Retry pre-entry contention inside the Runtime's original startup window."""
        startup = self._service_spec.get('_entry_startup_deadline')
        if startup is None:
            return self._capture_budget()
        from .budget_capture import (
            _BudgetCaptureOwnerAdmissionTimeout, _CleanBudgetBeginRefusal, _KernelBudgetCapture)
        envelope = self.budget_envelope
        observed = time.monotonic()
        view = envelope.view(sample=self._sample())
        if view.clock_status != 'trusted':
            raise BudgetClockUnknownError(view.unknown_reason)
        deadline = startup
        if view.remaining_work_seconds is not None:
            deadline = min(deadline, observed + view.remaining_work_seconds)
        if self._budget_capture is None:
            legacy = not self._service_spec.get('guard_budget')
            self._budget_capture = _KernelBudgetCapture(self._kernel, self.command.execution_id,
                sample=self._sample if legacy else None, lease=self.lease if legacy else None)
        owner = self._budget_capture
        last_error = None
        retained = None

        def retained_retry():
            # Run under the owner's lock. Maintenance can finish the retained
            # sample between calls, including while this call waits for the lock.
            token, captured = retained
            pending = owner._pending
            if pending is not None:
                if pending[0] == token and pending[1] is captured:
                    return None
                raise last_error
            published = owner._published
            if (type(owner) is _KernelBudgetCapture
                    and owner.kernel is self._kernel and owner.execution_id == self.command.execution_id
                    and last_error.__cause__ is None and last_error.__context__ is None
                    and (type(last_error) is TimeoutError or is_sqlite_contention(last_error))
                    and getattr(last_error, 'budget_sample_owner', None) is owner
                    and getattr(last_error, 'budget_sample_token', None) == token == owner._published_token
                    and getattr(last_error, 'budget_sample_envelope', None) is captured
                    and self._kernel._transaction_cleanup_unknown is None
                    and type(captured) is BudgetEnvelope and type(published) is BudgetEnvelope
                    and not owner._published_entry
                    and published == captured.with_clock_floor(published.checkpoint)):
                self.effects._verify_active()
                merged = envelope.with_clock_floor(published.checkpoint)
                current = merged.view(sample=self._sample())
                if (time.monotonic() < deadline and current.clock_status == 'trusted'
                        and (current.remaining_work_seconds is None or current.remaining_work_seconds > 0)):
                    return merged
            raise last_error

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                current = retained[1] if retained is not None else envelope
                expired = current.view(sample=sample_clock(wall_time=current.checkpoint.wall_at))
                if expired.clock_status == 'trusted' and expired.remaining_work_seconds == 0:
                    details = expired.to_dict()
                    if last_error is not None:
                        details['storage_error'] = {'cause': type(last_error).__name__, 'error': str(last_error)}
                    raise HandlerExecutionError('execution_deadline_exhausted',
                        'execution has no trusted remaining work time', details=details) from last_error
                if last_error is not None:
                    raise last_error
                if not self.effects._is_active():
                    raise HandlerExecutionError('execution_authority_revoked',
                        'handler authority revoked during entry budget inspection')
                raise TimeoutError('handler entry startup window elapsed')
            if not self.effects._is_active():
                raise HandlerExecutionError('execution_authority_revoked',
                    'handler authority revoked during entry budget inspection')
            published_before = owner._published_token
            try:
                # Reuse the original immutable input. In particular, do not
                # project a later local clock into a pending sample's ACK.
                if retained is None:
                    return owner(envelope, timeout_seconds=min(.1, remaining))
                return owner(envelope, timeout_seconds=min(.1, remaining),
                             before_retained_retry=retained_retry)
            except Exception as error:
                sampling_wait = (isinstance(error, BudgetClockUnknownError) and
                                 str(error) == 'budget_clock_sample_unresolved:sampling' and
                                 (error.__cause__ is None or
                                  (type(error.__cause__) in (_ControlAdmissionTimeout, _BudgetSamplingAdmissionTimeout)
                                   and error.__cause__.__cause__ is None
                                   and getattr(error, 'budget_sample_token', None) is None)))
                if not (sampling_wait or isinstance(error, TimeoutError) or is_sqlite_contention(error)):
                    raise
                if not owner._lock.acquire(timeout=max(0., deadline - time.monotonic())):
                    raise
                owner_busy = (retained is not None
                              and type(error) is _BudgetCaptureOwnerAdmissionTimeout
                              and error.__cause__ is None and error.__context__ is None)
                try:
                    if owner_busy:
                        acknowledged = retained_retry()
                        if acknowledged is not None:
                            return acknowledged
                    pending = owner._pending
                    # Before arming our own sample, another sampler may still
                    # publish its fact. Wait only inside this original entry
                    # window; never reobserve an owned or uncertain sample.
                    if sampling_wait and (pending is not None or retained is not None):
                        raise
                    if pending is not None and pending[1] is None:
                        raise
                    proof = getattr(error, '_sdk_clean_budget_begin_refusal', None)
                    retained_ack_before_refusal = (
                        retained is not None and retained[0] == owner._published_token
                        and retained[1] is not None
                        and type(error) is _ControlAdmissionTimeout
                        and type(proof) is _CleanBudgetBeginRefusal
                        and proof.error is error and proof.owner is owner
                        and proof.kernel is self._kernel and proof.execution_id == self.command.execution_id
                        and proof.connection is self._kernel._connection
                        and self._kernel._transaction_cleanup_unknown is None
                        and getattr(error, 'budget_sample_owner', None) is None
                        and getattr(error, 'budget_sample_token', None) is None
                        and getattr(error, 'budget_sample_envelope', None) is None)
                    if pending is None and (owner._published_token != published_before
                                            or retained_ack_before_refusal):
                        # Maintenance may acknowledge our exact retained fact
                        # after the failed call releases its owner lock. Use
                        # that receipt instead of either failing a known ACK
                        # or taking another clock sample. Ambiguous/entry
                        # publications and hidden cleanup failures still fail.
                        captured = (retained[1] if retained_ack_before_refusal else
                                    getattr(error, 'budget_sample_envelope', None))
                        published = owner._published
                        if (type(owner) is _KernelBudgetCapture
                                and owner.kernel is self._kernel
                                and owner.execution_id == self.command.execution_id
                                and (retained_ack_before_refusal or type(error) is TimeoutError
                                     or is_sqlite_contention(error))
                                and error.__cause__ is None and error.__context__ is None
                                and (retained_ack_before_refusal or (
                                    getattr(error, 'budget_sample_owner', None) is owner
                                    and getattr(error, 'budget_sample_token', None) == owner._published_token))
                                and (retained is None or (retained[0] == owner._published_token
                                                          and retained[1] is captured))
                                and type(captured) is BudgetEnvelope
                                and type(published) is BudgetEnvelope
                                and not owner._published_entry
                                and published == captured.with_clock_floor(published.checkpoint)):
                            self.effects._verify_active()
                            merged = envelope.with_clock_floor(published.checkpoint)
                            current = merged.view(sample=self._sample())
                            if (time.monotonic() < deadline and current.clock_status == 'trusted'
                                    and (current.remaining_work_seconds is None
                                         or current.remaining_work_seconds > 0)):
                                return merged
                        raise
                    if retained is not None and (pending is None or pending[0] != retained[0]
                                                  or pending[1] is not retained[1]):
                        raise
                    retained = pending
                finally:
                    owner._lock.release()
                if not owner_busy:
                    last_error = error
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(.005, remaining))

    @property
    def budget_envelope(self) -> BudgetEnvelope:
        if self._budget_envelope is None:
            self._budget_envelope = self._kernel.admission_budget(self.lease)
        return self._budget_envelope

    @property
    def budget(self) -> ExecutionBudget:
        """Current Run, execution, parent, and local constraints, lock- and write-free until expiry."""
        with self._budget_lock:
            if not self._service_spec.get("guard_budget"):
                return self.checkpoint_budget()
            sample = self._sample()
            view = self.budget_envelope.view(sample=sample)
            expired_or_unknown = view.clock_status != "trusted" or (
                view.remaining_work_seconds is not None and view.remaining_work_seconds <= 0
            )
            if (
                expired_or_unknown
                and not self._observation_closed
                and self._entered
                and not self._cached_expired_confirmation
            ):
                durable = self.checkpoint_budget()
                if (
                    durable.clock_status == "trusted"
                    and durable.remaining_work_seconds is not None
                    and durable.remaining_work_seconds <= 0
                ):
                    self._cached_expired_confirmation = True
                return self._retain_handler_expiry(durable)
            if view.clock_status == "trusted":
                self._budget_envelope = self.budget_envelope.recheckpoint(sample=sample)
            return self._retain_handler_expiry(view)

    def checkpoint_budget(self, *, timeout_seconds: float | None = None) -> ExecutionBudget:
        """Persist a durable clock/budget sample checkpoint at admission or settlement."""
        with self._budget_lock:
            if not self._service_spec.get("guard_budget"):
                from .sqlite import SQLiteKernel
                if isinstance(self._kernel, SQLiteKernel):
                    self._budget_envelope = self._capture_budget(timeout_seconds=timeout_seconds)
                    view = self._budget_envelope.view(
                        sample=sample_clock(wall_time=self._budget_envelope.checkpoint.wall_at))
                    return self._retain_handler_expiry(view)
                sample = self._sample()
                view = self.budget_envelope.view(sample=sample)
                if view.clock_status == "trusted":
                    self._budget_envelope = self.budget_envelope.recheckpoint(sample=sample)
                return self._retain_handler_expiry(view)
            self._budget_envelope = self._capture_budget(timeout_seconds=timeout_seconds)
            # Native elapsed projection is also a retained local fact. Keep
            # the exact public snapshot in outcomes rather than a checkpoint
            # from before its acknowledgement completed.
            self._budget_envelope = self._budget_envelope.recheckpoint(sample=self._sample())
            return self._retain_handler_expiry(
                self._budget_envelope.view(sample=self._budget_envelope.checkpoint))

    def _retain_handler_expiry(self, view: ExecutionBudget) -> ExecutionBudget:
        # Only a public read inside the actual user call, on its own thread,
        # proves expiry preceded physical return. Monitor projections and
        # pre-entry callbacks cannot mint this invocation-local observation.
        if (self._handler_invocation_active
                and threading.get_ident() == self._handler_thread_id
                and view.clock_status == 'trusted'
                and view.remaining_work_seconds is not None
                and view.remaining_work_seconds <= 0
                and self._handler_expiry_observation is None):
            self._handler_expiry_observation = view
        return view

    def is_cancelled_or_expired_readonly(self) -> bool:
        """Fast read-only cancellation/expiry poll; throttles durable confirmation near expiry."""
        if not self.effects._is_active():
            return True
        inspect = getattr(self._kernel, "_verify_active_lease_readonly", None)
        try:
            if callable(inspect):
                inspect(self.lease)
            else:
                self._kernel.verify(self.lease)
        except (StaleFenceError, InvalidStateTransitionError, ExecutionNotFoundError):
            return True
        except Exception:
            pass
        with self._budget_lock:
            if self._cached_expired_confirmation:
                return True
            envelope = self.budget_envelope
            wall = self._kernel._wall_time() if hasattr(self._kernel, "_wall_time") else None
            sample = sample_clock(wall_time=wall)
            view = envelope.view(sample=sample)
            if view.clock_status == "trusted" and (
                view.remaining_work_seconds is None or view.remaining_work_seconds > 0
            ):
                return False
            now_mono = time.monotonic()
            last_check = self._last_expiry_checkpoint_at
            if last_check is not None and (now_mono - last_check) < 1.0:
                return view.clock_status != "trusted" or (
                    view.remaining_work_seconds is not None and view.remaining_work_seconds <= 0
                )
            self._last_expiry_checkpoint_at = now_mono
            durable = self.checkpoint_budget(timeout_seconds=0.025)
            expired = durable.clock_status != "trusted" or (
                durable.remaining_work_seconds is not None and durable.remaining_work_seconds <= 0
            )
            if expired and durable.clock_status == "trusted":
                self._cached_expired_confirmation = True
            return expired

    def derive_budget(self, *, source: str, origin_id: str,
                      timeout_seconds: float | None = None, deadline_at: float | None = None,
                      reserve_seconds: float = 0.0) -> BudgetEnvelope:
        with self._budget_lock:
            self.checkpoint_budget()
            from .sqlite import SQLiteKernel
            sample = (self.budget_envelope.checkpoint
                      if isinstance(self._kernel, SQLiteKernel) else self._sample())
            return self.budget_envelope.derive(source=source, origin_id=origin_id,
                timeout_seconds=timeout_seconds, deadline_at=deadline_at,
                reserve_seconds=reserve_seconds, sample=sample)

    def _monitor_budget(self, *, timeout_seconds: float = .1) -> ExecutionBudget:
        obs = self._monitor_budget_observation(timeout_seconds=timeout_seconds)
        self._last_monitor_observation = obs
        return obs.view

    def _budget_observation(self, envelope: BudgetEnvelope, sample: ClockCheckpoint,
                            source: str, projection_provenance: str | None = None) -> _BudgetObservation:
        return _BudgetObservation(self.lease.execution_id, self.lease.lease_id,
                                  self.lease.attempt, self.lease.fence, source,
                                  envelope, sample, envelope.view(sample=sample), projection_provenance)

    def _monitor_budget_observation(self, *, timeout_seconds: float = .1) -> _BudgetObservation:
        """One bounded capture so independent timing never waits a work window."""
        deadline = time.monotonic() + timeout_seconds
        if not self._budget_lock.acquire(timeout=timeout_seconds):
            raise TimeoutError("budget monitor lock admission elapsed")
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("budget monitor admission elapsed")
            if self._budget_capture is None or self._budget_capture._pending is None:
                previous = self._monitor_checkpoint
                if previous is not None and getattr(self._kernel, "_now", None) is time.time:
                    wall = self._kernel._wall_time()
                    live_sample = sample_clock(wall_time=wall)
                    if (
                        live_sample.domain_id == previous.domain_id
                        and live_sample.domain_scope == previous.domain_scope
                        and 0.0 <= (live_sample.elapsed_at - previous.elapsed_at) < 2.0
                    ):
                        projected_wall = previous.wall_at + (live_sample.elapsed_at - previous.elapsed_at)
                        if abs(wall - projected_wall) <= 0.05:
                            obs = self._budget_observation(self._budget_envelope, live_sample, "committed_floor")
                            if obs.view.clock_status == "trusted" and (
                                obs.view.remaining_work_seconds is None or obs.view.remaining_work_seconds > 0.25
                            ):
                                return obs
                with self._kernel._control_lock(remaining):
                    self._kernel._assert_budget_clock(self._kernel._connection, self.command.execution_id)
                    limits = self._kernel._connection.execute(
                        "SELECT l.envelope_json,e.attempt,e.fence FROM kernel_execution_limits l "
                        "JOIN kernel_executions e ON e.execution_id=l.execution_id WHERE l.execution_id=?",
                        (self.command.execution_id,)).fetchone()
                    if limits is not None and (limits[1], limits[2]) == (self.lease.attempt, self.lease.fence):
                        import json
                        canonical = BudgetEnvelope.from_dict(json.loads(limits[0]))
                        checkpoint = canonical.checkpoint
                        previous = self._monitor_checkpoint
                        if (previous is None or (checkpoint.domain_id == previous.domain_id
                                and checkpoint.elapsed_at > previous.elapsed_at)):
                            # Another observer supplied a committed capture.
                            # Consume it once; an unchanged checkpoint cannot
                            # postpone this monitor's next guarded wall sample.
                            self._budget_envelope = self.budget_envelope.with_clock_floor(checkpoint)
                            self._monitor_checkpoint = checkpoint
                            obs = self._budget_observation(self._budget_envelope, self._sample(),
                                                           "committed_floor")
                            if (
                                obs.view.clock_status != "trusted"
                                or (
                                    obs.view.remaining_work_seconds is not None
                                    and obs.view.remaining_work_seconds <= 0
                                )
                            ):
                                pass
                            else:
                                return obs
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("budget monitor admission elapsed")
            self._budget_envelope = self._capture_budget(timeout_seconds=remaining)
            self._monitor_checkpoint = self._budget_envelope.checkpoint
            return self._budget_observation(self._budget_envelope, self._sample(), "new_capture")
        finally:
            self._budget_lock.release()

    def _project_budget(self) -> ExecutionBudget:
        return self._project_budget_observation().view

    def _project_budget_observation(self) -> _BudgetObservation:
        """Monitor retained authority without competing with its live writer."""
        envelope = self.budget_envelope
        lock = self._kernel._lock
        provenance = 'lock_unavailable'
        projected_wall = envelope.checkpoint.wall_at
        if lock.acquire(blocking=False):
            try:
                limits = self._kernel._connection.execute(
                    "SELECT envelope_json FROM kernel_execution_limits WHERE execution_id=?",
                    (self.command.execution_id,)).fetchone()
                if limits is not None:
                    import json
                    canonical = BudgetEnvelope.from_dict(json.loads(limits[0]))
                    envelope = envelope.with_clock_floor(canonical.checkpoint)
                    projected_wall = envelope.checkpoint.wall_at
                    provenance = 'unverified_canonical_row_merged'
                else:
                    provenance = 'canonical_row_absent'
                if isinstance(self._kernel, SQLiteKernel):
                    clock_row = self._kernel._connection.execute(
                        "SELECT watermark FROM kernel_clock WHERE singleton=1"
                    ).fetchone()
                    if clock_row is not None and isinstance(clock_row[0], (int, float)):
                        import math
                        wm = float(clock_row[0])
                        if math.isfinite(wm) and wm > projected_wall:
                            projected_wall = wm
            finally:
                lock.release()
        return self._budget_observation(
            envelope, sample_clock(wall_time=projected_wall), "projection", provenance
        )

    def _record_legacy_entry(self, envelope: BudgetEnvelope) -> BudgetEnvelope:
        startup = self._service_spec.get('_entry_startup_deadline')
        if startup is None or not isinstance(self._kernel, SQLiteKernel):
            return self._kernel.record_execution_budget(self.lease, envelope)
        observed = time.monotonic()
        view = envelope.view(sample=self._sample())
        if view.clock_status != 'trusted':
            raise BudgetClockUnknownError(view.unknown_reason)
        deadline = startup
        if view.remaining_work_seconds is not None:
            deadline = min(deadline, observed + view.remaining_work_seconds)
        last_error = None
        while True:
            if not self.effects._is_active():
                raise HandlerExecutionError('execution_authority_revoked',
                    'handler authority revoked during entry publication')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if last_error is not None:
                    raise last_error
                raise TimeoutError('handler entry publication window elapsed')
            try:
                # Retrying the same entry fact is idempotent, including an
                # interrupted ACK. Never recompute its actual-entry cutoff.
                with self._kernel._caller_control_deadline(deadline):
                    return self._kernel.record_execution_budget(self.lease, envelope,
                        timeout_seconds=min(.1, remaining))
            except Exception as error:
                if not (isinstance(error, TimeoutError) or is_sqlite_contention(error)):
                    raise
                last_error = error
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(.005, remaining))

    def _enter_handler(self) -> None:
        """Called once by the invocation wrapper immediately before user code."""
        with self._entry_lock:
            if self._entered:
                return
            self._start_observation()
            handler_children = None
            if self._journal is not None and self._service_spec.get("allow_children", True):
                from .children import HandlerChildren
                handler_children = HandlerChildren(self._kernel, self.command, self.lease,
                    self.budget_envelope, self._service_spec, journal=self._journal,
                    _budget_context=self)
                self.children = handler_children
            with self._budget_lock:
                if (self._service_spec.get('entry_protocol')
                        or self._service_spec.get('_entry_startup_deadline') is not None):
                    self._budget_envelope = self._capture_entry_budget()
                else:
                    self._budget_envelope = self._capture_budget()
                if self._service_spec.get("guard_budget") and self._service_spec.get("entry_protocol"):
                    entry_clock = time.monotonic()
                    entry_view = self.budget_envelope.view(sample=self._sample())
                    if entry_view.clock_status != "trusted":
                        raise BudgetClockUnknownError(entry_view.unknown_reason)
                    def check_authority():
                        if not self.effects._is_active():
                            raise HandlerExecutionError("execution_authority_revoked",
                                "handler authority revoked during entry")
                    try:
                        envelope = self._budget_capture.guarded_entry(
                            self.budget_envelope, timeout_seconds=.1,
                            work_deadline=(None if entry_view.remaining_work_seconds is None else
                                           entry_clock + entry_view.remaining_work_seconds),
                            startup_deadline=self._service_spec.get('_entry_startup_deadline'),
                            check_authority=check_authority, entry_lease=self.lease,
                            make_entry=lambda current: current.enter_handler(
                                self.command.timeout_seconds,
                                origin_id="execution:" + self.command.execution_id, sample=self._sample()))
                    except Exception as error:
                        if not (isinstance(error, TimeoutError) or is_sqlite_contention(error)):
                            raise
                        captured = getattr(error, "budget_sample_envelope", None)
                        current = captured if captured is not None else self.budget_envelope
                        view = current.view(sample=sample_clock(wall_time=current.checkpoint.wall_at))
                        if view.clock_status == "trusted" and view.remaining_work_seconds == 0:
                            details = view.to_dict()
                            details['storage_error'] = {'cause': type(error).__name__, 'error': str(error)}
                            raise HandlerExecutionError("execution_deadline_exhausted",
                                "execution has no trusted remaining work time", details=details) from error
                        raise
                else:
                    envelope = self.budget_envelope.enter_handler(self.command.timeout_seconds,
                        origin_id="execution:" + self.command.execution_id, sample=self._sample())
            if not self._service_spec.get("entry_protocol"):
                envelope = self._record_legacy_entry(envelope)
            self._budget_envelope = envelope
            view = envelope.view(sample=self._sample())
            if view.remaining_work_seconds is None or view.remaining_work_seconds <= 0:
                raise HandlerExecutionError("execution_deadline_exhausted",
                    "execution has no trusted remaining work time", details=view.to_dict())
            self._entered = True
            if handler_children is not None:
                handler_children.budget_envelope = envelope
            self.activity.phase("handler_entered")

    def _start_observation(self) -> None:
        with self._observation_lifecycle_lock:
            if self._observation_closed:
                return
            self._observation_start_done.clear()
        try:
            from ..observability import ActivityRecorder, ObservationIdentity, ObservationJournal, ObservationOptions
            spec = self._service_spec
            if not spec.get("journal_path"):
                return
            options = ObservationOptions(**spec.get("options", {}))
            shared_journal = spec.get("_inprocess_journal")
            if (
                shared_journal is not None
                and type(shared_journal) is ObservationJournal
                and shared_journal.writer
                and str(shared_journal.path) == str(Path(spec["journal_path"]).resolve())
                and shared_journal.kernel_path == str(Path(self._kernel.db_path).resolve())
                and shared_journal.source_id == spec["source_id"]
                and shared_journal.options == options
                and shared_journal.clock is self._kernel._wall_time
                and not shared_journal._schema_pending
            ):
                self._journal = shared_journal
                self._owns_journal = False
            else:
                self._journal = ObservationJournal._open_existing_writer(
                    spec["journal_path"], kernel_path=self._kernel.db_path,
                    source_id=spec["source_id"], options=options, clock=self._kernel._wall_time)
                self._journal.enable_read_pool()
                self._owns_journal = True
            identity = ObservationIdentity(self.command.execution_id, self.lease.attempt, self.lease.fence,
                run_id=spec.get("run_id"), task_id=spec.get("task_id"), generation=spec.get("generation", 0),
                task_attempt=spec.get("task_attempt"))
            def confirm(key, *, details, timeout):
                receipt = self._kernel.confirm_progress(self.lease, key, timeout_seconds=timeout)
                return {**receipt, "revision": receipt["progress_revision"], "advanced": receipt["new"]}

            with self._observation_lifecycle_lock:
                if self._observation_closed:
                    return
            recorder = ActivityRecorder(self._journal, identity, options=options,
                progress_confirm=confirm, clock=self._kernel._wall_time, start=False,
                source_scope="handler", bind_current=True,
                _defer_collector_registration=spec.get("_defer_collector_registration", False))
            with self._observation_lifecycle_lock:
                self.activity = recorder
                closing = self._observation_closed
                if not closing:
                    recorder.start()
            if closing:
                recorder.close()
        except Exception as exc:
            self.activity = _UnavailableActivity(f"observation_unavailable:{type(exc).__name__}")
            if self._journal is None:
                self.children = _UnavailableChildren(f"{type(exc).__name__}: {exc}")
        finally:
            self._observation_start_done.set()

    def _reserve_completion_reader(self, owner: Any, budget: Any) -> None:
        """Admit one storage lifetime against close under its original bound."""
        budget.check()
        remaining = max(0., budget.deadline - time.monotonic())
        acquired = self._observation_lifecycle_lock.acquire(timeout=remaining)
        if not acquired:
            budget.check()
            raise TimeoutError("completion reader lifecycle admission timed out")
        try:
            budget.check()
            if self._observation_closed:
                raise BudgetClockUnknownError("completion_clock_context_closed")
            self._completion_readers.add(owner)
            self._completion_readers_done.clear()
        finally:
            self._observation_lifecycle_lock.release()

    def _reserve_completion_reader_nowait(self, owner: Any, budget: Any) -> None:
        """Reserve the reader only if admission requires no lock wait."""
        budget.check()
        if not self._observation_lifecycle_lock.acquire(blocking=False):
            raise BudgetClockUnknownError('completion_clock_reader_admission_contended')
        try:
            budget.check()
            if self._observation_closed:
                raise BudgetClockUnknownError('completion_clock_context_closed')
            self._completion_readers.add(owner)
            self._completion_readers_done.clear()
        finally:
            self._observation_lifecycle_lock.release()

    def _release_completion_reader(self, owner: Any, deadline: float) -> bool:
        # Only after actual physical close, or before any connection opened.
        # This lock never covers SQLite or a user's handler.
        if not self._observation_lifecycle_lock.acquire(timeout=max(0., deadline - time.monotonic())):
            return False
        try:
            self._completion_readers.discard(owner)
            if not self._completion_readers:
                self._completion_readers_done.set()
            return True
        finally:
            self._observation_lifecycle_lock.release()

    def _completion_readers_pending(self) -> bool:
        return not self._completion_readers_done.is_set()

    def _drain_completion_readers(self, deadline: float) -> bool:
        remaining = max(0., deadline - time.monotonic())
        if not self._observation_lifecycle_lock.acquire(timeout=remaining):
            return True
        try:
            owners = tuple(self._completion_readers)
        finally:
            self._observation_lifecycle_lock.release()
        for owner in owners:
            if time.monotonic() >= deadline:
                break
            owner.drain(deadline)
        return self._completion_readers_pending()

    def close(self) -> dict[str, Any]:
        with self._observation_lifecycle_lock:
            self._observation_closed = True
            activity = self.activity
            journal = getattr(self, "_journal", None)
            owns_journal = self._owns_journal
        act_res = activity.close()
        if owns_journal and journal is not None and not getattr(activity, "_owned_workers_alive", lambda: False)():
            journal.close_read_pool()
        return {**act_res, "budget_checkpoint": self._finish_budget_checkpoint()}

    def _finish_budget_checkpoint(self, timeout: float = .1) -> dict[str, Any]:
        """Retry only an owned captured fact; do not sample or renew business time."""
        checkpoint = {"state": "confirmed"}
        deadline = time.monotonic() + timeout
        if self._budget_capture is not None:
            acquired = self._budget_lock.acquire(timeout=timeout)
            try:
                remaining = deadline - time.monotonic()
                if not acquired or remaining <= 0:
                    checkpoint = {"state": "unknown", "reason": "budget checkpoint cleanup admission elapsed"}
                else:
                    self._budget_envelope = self._budget_capture.finish_pending(
                        self.budget_envelope, timeout_seconds=remaining)
            except Exception as error:
                checkpoint = {"state": "unknown", "reason": f"{type(error).__name__}: {error}"[:4096]}
            finally:
                if acquired:
                    self._budget_lock.release()
        # Always take the creation lock, including when no owner is visible:
        # an admitted reader may still be about to publish that owner.
        return_lock_owned = self._return_capture_lock._is_owned()
        try:
            if (not return_lock_owned and not self._return_capture_lock.acquire(
                    timeout=max(0., deadline-time.monotonic()))):
                raise TimeoutError('return capture cleanup admission elapsed')
            owner = self._return_budget_capture
            if owner is not None:
                owner_lock_owned = owner._lock._is_owned()
                try:
                    if (not owner_lock_owned and not owner._lock.acquire(
                            timeout=max(0., deadline-time.monotonic()))):
                        raise TimeoutError('return sample cleanup admission elapsed')
                    if owner._pending is not None:
                        remaining = deadline-time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError('return sample cleanup window elapsed')
                        if not owner._serialized_sample_started:
                            self._kernel._retire_unsampled_return_capture(owner, timeout_seconds=remaining)
                        else:
                            owner.finish_pending(self._budget_envelope, timeout_seconds=remaining)
                finally:
                    if not owner_lock_owned and owner._lock._is_owned():
                        owner._lock.release()
        except Exception as error:
            checkpoint = {'state': 'unknown', 'reason': f'{type(error).__name__}: {error}'[:4096]}
        finally:
            if not return_lock_owned and self._return_capture_lock._is_owned():
                self._return_capture_lock.release()
        return checkpoint

    def is_active(self) -> bool:
        """Expose cooperative cancellation without leaking Kernel internals."""
        return self.effects.is_active()
