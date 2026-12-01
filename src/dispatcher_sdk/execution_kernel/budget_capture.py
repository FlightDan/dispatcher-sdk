"""Live ownership of guarded budget observations and factual publication."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

from .._sqlite_errors import is_sqlite_contention
from .budget import BudgetClockUnknownError, BudgetEnvelope, sample_clock


@dataclass(frozen=True, slots=True)
class _CleanBudgetBeginRefusal:
    """In-memory proof of an exact clean pre-yield sampling refusal."""

    kernel: Any
    execution_id: str
    owner: Any
    connection: Any
    error: BaseException


class _BudgetCaptureOwnerAdmissionTimeout(TimeoutError):
    """The call could not acquire its owner lock and never inspected the sample."""


class _EntryPublicationSamplingBlocked(BudgetClockUnknownError):
    """A captured entry was rolled back behind another sampling marker."""

    def __init__(self, token, envelope, owner, lease, connection):
        super().__init__('budget_clock_sample_unresolved:sampling')
        self.token, self.envelope, self.owner = token, envelope, owner
        self.lease, self.connection = lease, connection
        self.rollback_confirmed = False


class _KernelBudgetCapture:
    """Keep one exact fact alive independently of its original call window."""

    def __init__(self, kernel: Any, execution_id: str, *, sample=None, lease=None) -> None:
        self.kernel, self.execution_id = kernel, execution_id
        self._sample, self._lease = sample, lease
        self._lock = threading.RLock()
        self._pending: tuple[str, BudgetEnvelope | None] | None = None
        self._captured_fact: tuple[str, BudgetEnvelope] | None = None
        self._error: BaseException | None = None
        self._published: BudgetEnvelope | None = None
        self._published_token: str | None = None
        self._ack_token: str | None = None
        self._serialized_fact: BudgetEnvelope | None = None
        self._serialized_sample: Any = None
        self._serialized_mode = False
        self._serialized_sample_started = False
        self._entry_publication_lease = None
        self._published_entry = False
        self._entry_input = None
        self._published_entry_input = None

    def _armed(self, token: str) -> None:
        self._captured_fact = None
        self._published = None
        self._published_token = None
        self._published_entry = False
        self._entry_publication_lease = None
        self._entry_input = None
        self._published_entry_input = None
        self._ack_token = None
        self._pending = (token, None)

    def _captured(self, token: str, envelope: BudgetEnvelope) -> None:
        self._pending = (token, envelope)
        self._captured_fact = (token, envelope)

    def _acknowledged(self, token: str, envelope: BudgetEnvelope) -> None:
        if self._pending is not None and self._pending[0] == token:
            self._published_entry = self._entry_publication_lease is not None
            self._published_entry_input = self._entry_input
            self._entry_input = None
            self._entry_publication_lease = None
            self._published = envelope
            self._published_token = token
            self._pending = self._error = self._ack_token = None

    def _entry_result(self, published: BudgetEnvelope, envelope: BudgetEnvelope) -> BudgetEnvelope:
        # A retained entry fact may add its original execution cutoff, but
        # must never erase a caller's independently tightened constraints.
        constraints = {item.origin_id: item for item in published.constraints}
        if (any((current := constraints.get(item.origin_id)) is None
                or current.source != item.source
                or current.deadline_at > item.deadline_at
                or current.reserve_seconds < item.reserve_seconds
                for item in envelope.constraints)
                or (envelope.started_at is not None and envelope.started_at != published.started_at
                    and (self._published_entry_input is None
                         or envelope.started_at != self._published_entry_input.started_at))):
            raise BudgetClockUnknownError('entry publication input lineage differs')
        return published.with_clock_floor(envelope.checkpoint)

    def finish_pending(self, envelope: BudgetEnvelope, *, timeout_seconds: float) -> BudgetEnvelope:
        """Only publish the retained fact; never start another observation."""
        return self._run(envelope, timeout_seconds=timeout_seconds, finish_only=True)

    def __call__(self, envelope: BudgetEnvelope, *, timeout_seconds: float,
                 before_retained_retry=None) -> BudgetEnvelope:
        return self._run(envelope, timeout_seconds=timeout_seconds, finish_only=False,
                         before_retained_retry=before_retained_retry)

    def guarded_entry(self, envelope: BudgetEnvelope, *, timeout_seconds: float,
                      make_entry, work_deadline: float | None = None,
                      startup_deadline: float | None = None, check_authority=None,
                      entry_lease=None) -> BudgetEnvelope:
        """Publish the exact entry projection while its sampling marker is live."""
        def admission() -> float:
            deadlines = [item for item in (work_deadline, startup_deadline) if item is not None]
            if not deadlines:
                return timeout_seconds
            remaining = min(deadlines) - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("budget entry exhausted its original work window")
            return min(timeout_seconds, remaining)

        if not self._lock.acquire(timeout=admission()):
            raise TimeoutError("budget entry owner admission timed out")
        try:
            if self._pending is not None:
                raise BudgetClockUnknownError("budget_clock_sample_unresolved:sampling")
            try:
                last_error = None
                def retry(error: Exception, *, entry_admission=False) -> None:
                    nonlocal last_error
                    transient = is_sqlite_contention(error) or isinstance(error, TimeoutError)
                    if isinstance(error.__cause__, _EntryPublicationSamplingBlocked):
                        # A cleanup exception superseded the publication
                        # refusal; it cannot certify a rolled-back operation.
                        transient = False
                    if (type(error) is _EntryPublicationSamplingBlocked
                            and error.rollback_confirmed and error.__cause__ is None
                            and error.owner is self and error.lease is entry_lease
                            and self._pending is not None
                            and self._pending[0] == error.token
                            and self._pending[1] is error.envelope):
                        transient = True
                    from .errors import _BudgetSamplingAdmissionTimeout, _ControlAdmissionTimeout
                    if (entry_admission and type(error) is BudgetClockUnknownError
                            and str(error) == 'budget_clock_sample_unresolved:sampling'
                            and (error.__cause__ is None
                                 or (type(error.__cause__) in (_ControlAdmissionTimeout, _BudgetSamplingAdmissionTimeout)
                                     and error.__cause__.__cause__ is None))
                            and getattr(error, 'budget_sample_token', None) is None
                            and self._pending is None):
                        # A live ancestor sampler can fence this child before
                        # it arms its own marker. Wait in the original entry
                        # window; never treat an owned/uncertain sample this way.
                        transient = True
                    deadlines = [item for item in (work_deadline, startup_deadline) if item is not None]
                    if not transient or not deadlines:
                        raise error
                    remaining = min(deadlines) - time.monotonic()
                    if remaining <= 0:
                        raise last_error if last_error is not None else error
                    last_error = error
                    time.sleep(min(.005, remaining))

                while True:
                    if check_authority is not None:
                        check_authority()
                    try:
                        token = self.kernel._begin_budget_sample(
                            self.execution_id, timeout_seconds=admission(), _owner=self)
                        break
                    except Exception as error:
                        # A surviving marker may have committed; only a proven
                        # rollback permits a new registration.
                        if self._pending is not None:
                            raise
                        retry(error, entry_admission=True)
                last_error = None
                entry = make_entry(envelope)
                self._entry_input = envelope
                self._entry_publication_lease = entry_lease
                self._captured(token, entry)
                observed = time.monotonic()
                view = entry.view(sample=sample_clock(wall_time=entry.checkpoint.wall_at))
                if view.clock_status != "trusted":
                    raise BudgetClockUnknownError(view.unknown_reason)
                if view.remaining_work_seconds is not None:
                    entry_deadline = observed + view.remaining_work_seconds
                    work_deadline = (entry_deadline if work_deadline is None else
                                     min(work_deadline, entry_deadline))
                while True:
                    if check_authority is not None:
                        check_authority()
                    try:
                        return self.kernel._finish_budget_sample(
                            token, self.execution_id, entry, timeout_seconds=admission(), _owner=self,
                            _entry_lease=entry_lease)
                    except Exception as error:
                        if self._pending is None:
                            raise
                        if self._pending[0] != token or self._pending[1] is not entry:
                            raise
                        retry(error)
            except BaseException as exc:
                if self._pending is not None:
                    exc.budget_sample_token, exc.budget_sample_envelope = self._pending
                    exc.budget_sample_owner = self
                # The original interruption is propagated now. A later cleanup
                # with no retained fact must report unknown, not replay it.
                self._error = exc if isinstance(exc, Exception) else None
                raise
        finally:
            self._lock.release()

    def _run(self, envelope: BudgetEnvelope, *, timeout_seconds: float,
             finish_only: bool, before_retained_retry=None) -> BudgetEnvelope:
        deadline = time.monotonic() + timeout_seconds
        lock_owned = self._lock._is_owned()
        try:
            if not lock_owned and not self._lock.acquire(timeout=max(0., deadline-time.monotonic())):
                raise _BudgetCaptureOwnerAdmissionTimeout("budget capture owner admission timed out")
            if before_retained_retry is not None:
                acknowledged = before_retained_retry()
                if acknowledged is not None:
                    return acknowledged
            while True:
                if finish_only and self._pending is None:
                    if self._published is None:
                        return envelope
                    if self._published_entry:
                        return self._entry_result(self._published, envelope)
                    return envelope.with_clock_floor(self._published.checkpoint)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if self._error is not None:
                        raise self._error
                    raise TimeoutError("budget capture exhausted its original native window")
                try:
                    options = {"timeout_seconds": remaining}
                    if hasattr(self.kernel, "_budget_sample_owners"):
                        options["_owner"] = self
                    if self._pending is None:
                        if self._sample is not None:
                            options['_sample'] = self._sample
                            options['_lease'] = self._lease
                        published = self.kernel._sample_budget(self.execution_id, envelope, **options)
                        self._error = None
                        return published
                    token, captured = self._pending
                    if captured is None:
                        if self._error is not None:
                            raise self._error
                        raise BudgetClockUnknownError("budget_clock_sample_unresolved:sampling")
                    entry_publication = self._entry_publication_lease is not None
                    published = self.kernel._finish_budget_sample(
                        token, self.execution_id, captured, **options)
                    self._acknowledged(token, published)
                    return (self._entry_result(published, envelope) if entry_publication else
                            envelope.with_clock_floor(published.checkpoint))
                except BaseException as exc:
                    token = getattr(exc, "budget_sample_token", None)
                    captured = getattr(exc, "budget_sample_envelope", None)
                    # Commit acknowledgement may already have retired the owner.
                    if token is not None and self._published is None:
                        self._pending = (token, captured)
                    if self._pending is not None:
                        exc.budget_sample_token, exc.budget_sample_envelope = self._pending
                        exc.budget_sample_owner = self
                    self._error = exc
                    transient = (exc.__cause__ is None and (
                        (isinstance(exc, Exception) and is_sqlite_contention(exc))
                        or isinstance(exc, TimeoutError)))
                    remaining = deadline - time.monotonic()
                    if (not transient or self._pending is None or self._pending[1] is None
                            or remaining <= 0):
                        raise
                    time.sleep(min(.005, remaining))
        finally:
            if not lock_owned and self._lock._is_owned():
                self._lock.release()
