"""POSIX handler isolation supervised outside the handler process.

The supervisor owns the deadline and, on Linux, acts as a child subreaper so
double-forked descendants cannot escape cleanup by changing process groups or
sessions.  A handler never receives the parent result channel and cannot
cancel or replace the supervisor's timer.
"""

from __future__ import annotations

import ctypes
from dataclasses import dataclass, replace
import json
import math
import multiprocessing
from multiprocessing.connection import Connection, wait as wait_connections
import os
import pickle
import signal
import sqlite3
import sys
import threading
import time
import traceback
from types import FunctionType, MethodType
from typing import Any, Callable, Mapping, Optional

from .._sqlite_errors import is_sqlite_contention
from .context import HandlerContext, HandlerEffects
from .budget import BudgetClockUnknownError, BudgetEnvelope, ExecutionBudget, sample_clock
from .budget_capture import _KernelBudgetCapture
from .completion_clock import (_capture_completion_observation,
                               _capture_serialized_completion_observation,
                               _completion_clock_diagnostic)
from .contracts import ExecutionCommandV2, ExecutionLease
from .errors import EffectRecoveryRequiredError, HandlerExecutionError
from ._registry import Handler
from .sqlite import SQLiteKernel


_PR_SET_CHILD_SUBREAPER = 36
# Linux wait.h: include clone children whose exit signal is not SIGCHLD.
_WAIT_ALL = 0x40000000
_CLEANUP_GRACE_SECONDS = 1.0
_TREE_QUIET_SECONDS = 0.05


# Installed only in the forked handler worker. A subprocess that inherits the
# Python module cannot enroll its own native operations under this worker.
_worker_containment: tuple[int, dict[str, Any]] | None = None


def _current_worker_containment() -> dict[str, Any] | None:
    if _worker_containment is None or _worker_containment[0] != os.getpid():
        return None
    binding = _worker_containment[1]
    return {**binding, "journal": dict(binding["journal"])}


class _RuntimeOwnerExited(Exception):
    """The launching Runtime exited while its subreaper was awaiting worker IPC."""


class _IncompleteWorkerFrame(Exception):
    """Only a prefix of a worker frame was ready at the original cutoff."""


class _OwnerBoundWorkerChannel(Connection):
    """Keep the parent's death sentinel active across partial POSIX pipe frames."""

    def __init__(self, channel: Connection, parent_sentinel: int | None) -> None:
        super().__init__(os.dup(channel.fileno()))
        self._parent_sentinel = parent_sentinel
        self.ready_only = False

    def _recv(self, size: int):
        # Keep multiprocessing's own length framing, checking liveness before
        # each native read. A readable frame header does not imply its full
        # body has arrived, especially if the worker dies with a writer open.
        if self._parent_sentinel is None and not self.ready_only:
            return super()._recv(size)
        return super()._recv(size, self._read_while_owned)

    def _read_while_owned(self, fd: int, size: int) -> bytes:
        watched = [fd] if self._parent_sentinel is None else [fd, self._parent_sentinel]
        ready = wait_connections(watched, timeout=0 if self.ready_only else None)
        if self._parent_sentinel in ready:
            raise _RuntimeOwnerExited("runtime owner exited")
        if fd not in ready:
            raise _IncompleteWorkerFrame()
        return os.read(fd, size)


class _DeadlineExpired(BaseException):
    """Private control-flow exception raised only in the supervisor."""


class _SerializedHandler:
    """Defer user deserialization while retaining multiprocessing reducers.

    Reduction runs inside Process.start's spawning context, so supported
    multiprocessing handles keep their existing transfer semantics. The
    supervisor receives only bytes; the contained worker decodes them.
    """
    def __init__(self, handler: Handler) -> None:
        self.handler = handler

    def __reduce__(self):
        return bytes, (bytes(multiprocessing.reduction.ForkingPickler.dumps(self.handler, 4)),)


def _send_packet(sender: Any, packet: Mapping[str, Any]) -> None:
    sender.send_bytes(
        json.dumps(
            packet,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )


def _receive_packet(receiver: Any) -> Optional[dict[str, Any]]:
    try:
        value = json.loads(receiver.recv_bytes().decode("utf-8"))
    except (EOFError, OSError, UnicodeError, ValueError):
        return None
    return value if type(value) is dict else None


def _bounded_diagnostic_text(value: str, limit: int) -> tuple[str, bool]:
    # Limit before encoding so oversized messages do not require another
    # equally large allocation just to retain their prefix.
    raw = value[:limit + 1].encode('utf-8', errors='replace')
    return raw[:limit].decode('utf-8', errors='ignore'), len(value) > limit or len(raw) > limit


def _diagnostic_exception_type(error: BaseException) -> tuple[str, bool, bool]:
    try:
        name, truncated = _bounded_diagnostic_text(type.__getattribute__(type(error), '__name__'), 512)
        return name, truncated, False
    except BaseException:
        return '<unavailable>', False, True


def _bootstrap_diagnostic(error: BaseException, stage: str) -> dict[str, Any]:
    """Bound raw worker failure diagnostics without granting entry authority."""
    exception_type, type_truncated, type_unavailable = _diagnostic_exception_type(error)
    try:
        message, message_truncated = _bounded_diagnostic_text(str(error), 4096)
    except BaseException as formatting_error:
        format_type, format_type_truncated, format_type_unavailable = _diagnostic_exception_type(formatting_error)
        message, message_truncated = _bounded_diagnostic_text(
            f"{exception_type} (message unavailable: {format_type})", 4096)
        message_truncated = (message_truncated or type_truncated or format_type_truncated
                             or type_unavailable or format_type_unavailable)
    limit = 16 * 1024
    parts = []
    used = 0
    truncated = False
    # Chains and exception groups can contain additional bounded stacks. Do not
    # assert completeness without traversing arbitrary exception graphs.
    traceback_complete = None
    try:
        original_tb = BaseException.__traceback__.__get__(error)
        for _ in range(20):
            if original_tb is None:
                break
            original_tb = original_tb.tb_next
        truncated = original_tb is not None
    except BaseException:
        pass
    try:
        if sys.version_info < (3, 11):
            getattr(error, "__notes__", None)
            str(error)
        formatted = traceback.TracebackException.from_exception(error, limit=20, capture_locals=False)
        for part in formatted.format():
            remaining = limit - used
            bounded, exceeds = _bounded_diagnostic_text(part, remaining)
            raw = bounded.encode('utf-8')
            parts.append(raw)
            used += len(raw)
            if exceeds:
                truncated = True
                break
    except BaseException as formatting_error:
        # Error attributes, chained exceptions, or a source loader may fail
        # while formatting. Preserve the original exception identity and mark
        # the traceback incomplete rather than dropping the failure packet.
        format_type, _, _ = _diagnostic_exception_type(formatting_error)
        traceback_complete = False
        fallback = [f"Traceback formatting unavailable: {format_type}\n"]
        try:
            tb = BaseException.__traceback__.__get__(error)
            for _ in range(20):
                if tb is None:
                    break
                code = tb.tb_frame.f_code
                filename, filename_truncated = _bounded_diagnostic_text(code.co_filename, 512)
                function, function_truncated = _bounded_diagnostic_text(code.co_name, 512)
                truncated = truncated or filename_truncated or function_truncated
                fallback.append(f'  File "{filename}", line {tb.tb_lineno}, in {function}\n')
                tb = tb.tb_next
            truncated = truncated or tb is not None
        except BaseException:
            fallback.append('Original traceback unavailable\n')
        fallback.append(message + '\n')
        bounded, fallback_truncated = _bounded_diagnostic_text(''.join(fallback), limit)
        truncated = truncated or fallback_truncated
        parts = [bounded.encode('utf-8')]
    return {"exception_type": exception_type,
        "exception_type_truncated": type_truncated, "exception_type_unavailable": type_unavailable,
        "message": message,
        "message_truncated": message_truncated,
        "traceback": b"".join(parts).decode("utf-8", errors="ignore"),
        # False is retained for existing consumers but does not establish
        # that nested causes or exception groups had no omitted frames.
        "traceback_truncated": truncated, "traceback_truncation_known": truncated,
        "traceback_complete": traceback_complete, "stage": stage,
        "worker_pid": os.getpid(), "observed_at": time.time()}


def _observe_phase(callback: Callable[[str, dict[str, Any]], None] | None,
                   phase: str, details: dict[str, Any]) -> None:
    if callback is not None:
        try:
            callback(phase, details)
        except BaseException:
            pass


def _report_worker_tree_cleanup(callback, *packets) -> None:
    """Retain only explicit containment from this invocation's supervisor."""
    kinds = {"handler_contained", "handler_completed", "handler_entry_failed",
             "handler_timed_out", "handler_failed", "handler_start_failed"}
    confirmed = [packet for packet in packets if type(packet) is dict and packet.get("kind") in kinds
                 and packet.get("cleanup_confirmed") is True and packet.get("worker_tree_existed") is True]
    if confirmed:
        evidence = {"state": "confirmed", "source": "posix_supervisor_containment"}
        # At this point the parent has reaped the original supervisor. Retain
        # its exact launch token if direct journal delivery was interrupted.
        if not any(packet.get("worker_tree_cleanup_handoff") == {"state": "recorded"} for packet in confirmed):
            for packet in confirmed:
                launch_id = packet.get("containment_launch_id")
                if isinstance(launch_id, str):
                    _observe_phase(callback, "posix_worker_containment_handoff",
                                   {**evidence, "launch_id": launch_id})
                    break
        _observe_phase(callback, "worker_tree_cleanup_observed", evidence)


def _serialize_handler_outcome(
    outcome: dict[str, Any], effects: HandlerEffects
) -> str:
    try:
        serialized = json.dumps(
            outcome,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        # The worker protocol carries this string in a UTF-8 encoded packet.
        # json.dumps(ensure_ascii=False) accepts isolated surrogates, which
        # otherwise fail only after we have left this error handling boundary.
        serialized.encode('utf-8')
        return serialized
    except Exception as exc:
        # Exception formatting is arbitrary user code.  In particular, catching
        # a KeyboardInterrupt from __str__ would also swallow a real interrupt.
        # Only format ordinary JSON encoder exceptions with bounded, plain text
        # arguments; retain the type for all other serialization failures.
        args = BaseException.args.__get__(exc, type(exc))
        safe_message = (type(exc) in (TypeError, ValueError, OverflowError, RecursionError)
                        and len(args) <= 8
                        and all(type(arg) is str and len(arg) <= 4096 for arg in args))
        details: dict[str, Any] = {}
        try:
            name, truncated = _bounded_diagnostic_text(type.__getattribute__(type(exc), '__name__'), 512)
            details['exception_type'] = name
            if truncated:
                details['exception_type_truncated'] = True
        except Exception:
            details['exception_type'] = '<unavailable>'
            details['exception_type_unavailable'] = True
        message = 'handler result is not strict JSON'
        if safe_message:
            formatted, truncated = _bounded_diagnostic_text(str(exc), 4096)
            message += ': ' + formatted
            if truncated:
                details['exception_message_truncated'] = True
        else:
            details['exception_message_unavailable'] = True
        return json.dumps(
            {
                "kind": "error",
                "code": "invalid_handler_result",
                "message": message,
                "retryable": False,
                "details": details,
                "effect_ids": effects.effect_ids,
                "budget_envelope": outcome.get("budget_envelope"),
                "started_at": outcome.get("started_at"),
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )


def invoke_handler(
    handler: Handler,
    command: ExecutionCommandV2,
    context: HandlerContext,
    *,
    on_entered: Optional[Callable[[HandlerContext], None]] = None,
    on_returned: Optional[Callable[[dict[str, Any]], None]] = None,
    on_failed: Optional[Callable[[BaseException], Optional[dict[str, Any]]]] = None,
    on_entry_failed: Optional[Callable[[BaseException, dict[str, Any]], None]] = None,
) -> dict[str, Any]:
    """Normalize one handler call for both process and thread runtimes."""
    outcome = _invoke_handler(handler, command, context, on_entered=on_entered,
                              on_returned=on_returned, on_failed=on_failed,
                              on_entry_failed=on_entry_failed)
    envelope = getattr(context, "_budget_envelope", None)
    if isinstance(envelope, BudgetEnvelope):
        outcome.update(budget_envelope=envelope.to_dict(), started_at=envelope.started_at)
    return outcome


def _invoke_handler(
    handler: Handler,
    command: ExecutionCommandV2,
    context: HandlerContext,
    *,
    on_entered: Optional[Callable[[HandlerContext], None]] = None,
    on_returned: Optional[Callable[[dict[str, Any]], None]] = None,
    on_failed: Optional[Callable[[BaseException], Optional[dict[str, Any]]]] = None,
    on_entry_failed: Optional[Callable[[BaseException, dict[str, Any]], None]] = None,
) -> dict[str, Any]:

    entered = False

    def failure_outcome(exc: BaseException) -> dict[str, Any]:
        if isinstance(exc, EffectRecoveryRequiredError):
            return {
                "kind": "recovery_required",
                "effect_id": exc.effect_id,
                "effect_ids": context.effects.effect_ids,
            }
        if isinstance(exc, HandlerExecutionError):
            outcome: dict[str, Any] = {
                "kind": "timeout" if exc.code == "execution_deadline_exhausted" else "error",
                "code": exc.code,
                "message": str(exc),
                "retryable": exc.retryable,
                "details": exc.details,
                "effect_ids": context.effects.effect_ids,
            }
            if exc.code == "execution_deadline_exhausted":
                outcome["phase"] = "execution" if entered else "entry_authority"
                if type(exc.details) is dict:
                    source = exc.details.get("limiting_source")
                    if type(source) is str and source in {"run", "execution", "parent", "tool"}:
                        outcome["limiting_source"] = source
                    phase = exc.details.get("phase")
                    if type(phase) is str and phase.strip() and len(phase) <= 128:
                        outcome["phase"] = phase
            return outcome
        from .children import ChildExecutionError
        if isinstance(exc, ChildExecutionError):
            details = {"child_execution_id": exc.execution_id, "child_result": exc.result}
            if isinstance(exc.__cause__, Exception):
                details["cause"] = _control_error_details(exc.__cause__)
            return {"kind": "error", "code": exc.code, "message": str(exc), "retryable": False,
                "details": details, "effect_ids": context.effects.effect_ids}
        return {
            "kind": "error",
            "code": "handler_error",
            "message": str(exc),
            "retryable": False,
            "details": {"exception_type": type(exc).__name__},
            "effect_ids": context.effects.effect_ids,
        }

    try:
        context._enter_handler()
        entered = True
        if on_entered is not None:
            on_entered(context)
    except BaseException as exc:
        outcome = failure_outcome(exc)
        if outcome.get("code") == "handler_error":
            # Entry failures are otherwise indistinguishable from user-code
            # errors after the worker serializes the outcome. Preserve the
            # bounded original stack without changing its classification.
            outcome["details"]["entry_failure"] = _bootstrap_diagnostic(exc, "handler_entry")
        if not entered and on_entry_failed is not None:
            on_entry_failed(exc, outcome)
        return outcome

    def unknown_failure(original: BaseException, stage: str, error: Exception,
                        captured: dict[str, Any] | None = None) -> dict[str, Any]:
        # Never format the original or the diagnostic exception here. Either
        # can implement a failing or side-effecting __str__ method.
        fact = {'kind': 'handler_failure_unknown', 'reason': 'handler_failure_unavailable',
                'effect_ids': [], 'completion_time_known': False,
                'failure_diagnostic': {'original_exception_type': type(original).__name__,
                    'stage': stage, 'diagnostic_exception_type': type(error).__name__}}
        if captured is not None and '_sdk_failure_observation' in captured:
            fact['captured_failure'] = captured['_sdk_failure_observation']
        return fact

    try:
        function, offset = (handler.__func__, 1) if type(handler) is MethodType else (handler, 0)
        if type(function) is FunctionType and function.__code__.co_argcount >= offset + 2:
            code = function.__code__
            context._handler_call_signature = (code, *code.co_varnames[offset:offset + 2])
        context._handler_thread_id = threading.get_ident()
        context._handler_invocation_frame_id = id(sys._getframe())
        context._handler_invocation_active = True
        try:
            value = handler(command.payload, context)
        finally:
            context._handler_invocation_active = False
            context._handler_invocation_frame_id = None
            context._handler_call_signature = None
    except BaseException as exc:
        if on_failed is not None:
            try:
                outcome = on_failed(exc)
            except Exception as error:
                return unknown_failure(exc, 'failure_observation', error)
            if outcome is not None:
                try:
                    outcome['effect_ids'] = context.effects.effect_ids
                except Exception as error:
                    return unknown_failure(exc, 'effect_collection', error, outcome)
                outcome.pop('_sdk_failure_observation', None)
                return outcome
        try:
            return failure_outcome(exc)
        except BaseException as error:
            if on_failed is None or getattr(on_failed, "_legacy_reraise_formatting", False):
                raise
            if not isinstance(error, Exception):
                raise
            return unknown_failure(exc, 'failure_normalization', error)

    outcome = {"kind": "ok", "value": value}
    # SDK return observation is outside the business exception boundary.
    if on_returned is not None:
        on_returned(outcome)
    try:
        outcome["effect_ids"] = context.effects.effect_ids
    except BaseException as exc:
        failure = failure_outcome(exc)
        outcome.pop("value", None)
        outcome.update(failure)
    return outcome



def _capture_completion_time(outcome: dict[str, Any], context: HandlerContext, *,
                             serialized: bool = False,
                             work_deadline: float | None = None) -> None:
    """Retain the original logical completion fact under one control bound.

    Raw wall time can roll back below a durably observed lease expiry. The
    original result must not use that rollback as proof of timely completion.
    """
    try:
        # Native workers capture only after outcome normalization, as before.
        # Serialize the factual sample with writers instead of importing a
        # watermark committed after an earlier unprotected sample. Admission
        # consumes the original budget; an unavailable fact remains unknown.
        if work_deadline is None:
            work_deadline = getattr(context, "_serialized_work_deadline", None)
        observation = (_capture_serialized_completion_observation(context, _work_deadline=work_deadline) if serialized
                       else _capture_completion_observation(context))
        outcome["completed_at"] = observation.completed_at
        if observation.sample is not None and observation.envelope is not None:
            retained = observation.envelope.recheckpoint(sample=observation.sample)
            outcome["_sdk_completion_budget_view"] = retained.view(
                sample=retained.checkpoint).to_dict()
        outcome["completion_time_known"] = True
    except Exception as exc:
        outcome["completion_time_known"] = False
        outcome["completion_time_error"] = f"{type(exc).__name__}: {exc}"
        diagnostic = _completion_clock_diagnostic(exc)
        if diagnostic is not None:
            outcome["completion_clock_diagnostic"] = diagnostic
        proof = getattr(exc, "_completion_clock_proof", None)
        if type(proof) is dict:
            outcome["completion_clock_proof"] = proof


def _budget_sample(now: Any):
    return sample_clock(wall_time=now() if callable(now) else None)


def _elapsed_budget_sample(envelope: BudgetEnvelope):
    return sample_clock(wall_time=envelope.checkpoint.wall_at)



def _capture_budget_floor(envelope: BudgetEnvelope, capture: Any,
                          timeout_seconds: float) -> BudgetEnvelope:
    """Preserve captured authority and the causal error when publication fails."""
    try:
        return capture(envelope, timeout_seconds=timeout_seconds)
    except Exception as exc:
        if isinstance(exc, (BudgetClockUnknownError, HandlerExecutionError)):
            raise
        error = BudgetClockUnknownError(f"budget_clock_capture_failed:{type(exc).__name__}: {str(exc)[:4096]}")
        error.budget_sample_token = getattr(exc, "budget_sample_token", None)
        error.budget_sample_envelope = getattr(exc, "budget_sample_envelope", None)
        raise error from exc


def _finish_budget_capture(capture: Any, envelope: BudgetEnvelope | None,
                           *, timeout_seconds: float = .1):
    """Publish one owned fact after containment, without observing wall time."""
    deadline = time.monotonic() + max(0., timeout_seconds)
    def finish(pending, current):
        if pending is None:
            return current, {"state": "confirmed"}
        token, captured = pending
        if captured is None:
            error = getattr(capture, "_error", None)
            if error is None:
                error = BudgetClockUnknownError("budget_clock_sample_unresolved:sampling")
            return current, {"state": "unknown", "token": token,
                "captured_envelope": None, "error": _control_error_details(error.__cause__ or error)}
        current = captured if current is None else current.with_clock_floor(captured.checkpoint)
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("budget capture publication window elapsed")
            published = capture.finish_pending(current, timeout_seconds=remaining)
            return published, {"state": "confirmed", "token": token}
        except Exception as error:
            return current, {"state": "unknown", "token": token,
                "captured_envelope": captured.to_dict(),
                "owned_transient": (isinstance(capture, _KernelBudgetCapture)
                    and capture._pending is not None
                    and capture._pending[0] == token and capture._pending[1] is captured
                    and error.__cause__ is None and error.__context__ is None
                    and (isinstance(error, TimeoutError) or is_sqlite_contention(error))),
                "error": _control_error_details(error.__cause__ or error)}
    if isinstance(capture, _KernelBudgetCapture):
        if not capture._lock.acquire(timeout=max(0., deadline - time.monotonic())):
            return envelope, {"state": "unknown", "reason": "owner_admission_busy",
                "error": {"cause": "TimeoutError",
                "error": "budget capture owner admission timed out"}}
        try:
            pending = capture._pending
            if pending is None:
                if capture._published_token is None:
                    return envelope, {"state": "confirmed"}
                published = capture._published
                if published is None:
                    return envelope, {"state": "unknown", "token": capture._published_token}
                envelope = published if envelope is None else envelope.with_clock_floor(published.checkpoint)
                return envelope, {"state": "confirmed", "token": capture._published_token}
            # The lock is reentrant. Keep ownership through publication so a
            # different sample cannot be labelled with this token.
            return finish(pending, envelope)
        finally:
            capture._lock.release()
    return finish(getattr(capture, "_pending", None), envelope)


def _transient_capture_error(error: BaseException) -> bool:
    cause = error.__cause__ or error
    return (is_sqlite_contention(cause) or isinstance(cause, TimeoutError)
        or str(error) == "budget_clock_sample_unresolved:sampling")


def _unsampled_guard_refusal(error: BaseException) -> bool:
    seen = set()
    current = error
    while current is not None:
        if (id(current) in seen or len(seen) >= 8
                or type(current) is not BudgetClockUnknownError
                or str(current) != "budget_clock_sample_unresolved:sampling"
                or getattr(current, "budget_sample_token", None) is not None
                or getattr(current, "budget_sample_envelope", None) is not None):
            return False
        seen.add(id(current))
        if (current.__cause__ is not None and current.__context__ is not None
                and current.__context__ is not current.__cause__):
            return False
        current = current.__cause__ if current.__cause__ is not None else current.__context__
    return True


def _capture_refusal(capture: _KernelBudgetCapture, error: BaseException):
    """Return the exact sample attached to a clean storage refusal, if any."""
    cause = error.__cause__ or error
    if (not (isinstance(cause, TimeoutError) or is_sqlite_contention(cause))
            or cause.__cause__ is not None or cause.__context__ is not None
            or error.__context__ not in (None, cause)
            or getattr(capture.kernel, "_transaction_cleanup_unknown", None) is not None):
        return None
    token = getattr(error, "budget_sample_token", None)
    captured = getattr(error, "budget_sample_envelope", None)
    owner = getattr(cause, "budget_sample_owner", None)
    if token is None:
        return (None, None) if captured is None and owner is None else None
    if type(token) is not str or not isinstance(captured, BudgetEnvelope) or owner is not capture:
        return None
    return token, captured


def _confirmed_transient_capture_error(capture: Any, error: BaseException | None,
                                       checkpoint: dict[str, Any]) -> bool:
    """Recognize only an owned transient refusal whose sample is settled.

    A failed admission before arming has no sample to settle. Once a token
    exists, its exact acknowledgement is required; a missing sampled value,
    a different token, and clock failures remain unknown.
    """
    if not isinstance(capture, _KernelBudgetCapture) or error is None:
        return False
    if checkpoint.get("state") != "confirmed" or not capture._lock.acquire(blocking=False):
        return False
    try:
        refusal = _capture_refusal(capture, error)
        if capture._pending is not None or refusal is None:
            return False
        token, captured = refusal
        fact = capture._captured_fact
        return token is None or (token == checkpoint.get("token") == capture._published_token
            and fact is not None and fact[0] == token and fact[1] is captured)
    finally:
        capture._lock.release()


def _recoverable_captured_checkpoint(capture: Any, error: BaseException | None,
                                    checkpoint: Any) -> bool:
    """Recognize only the exact owned sample retained after a transient failure."""
    if (not isinstance(capture, _KernelBudgetCapture) or type(checkpoint) is not dict
            or checkpoint.get("state") != "unknown"
            or checkpoint.get("owned_transient") is not True
            or type(checkpoint.get("token")) is not str
            or not checkpoint["token"].strip()
            or type(checkpoint.get("captured_envelope")) is not dict):
        return False
    if error is None:
        return True
    refusal = _capture_refusal(capture, error)
    if refusal is None:
        return False
    token, captured = refusal
    if token is None:
        return checkpoint.get("reason") == "owner_admission_busy"
    return token == checkpoint["token"] and captured.to_dict() == checkpoint["captured_envelope"]


def _retain_busy_parent_checkpoint(capture: Any, error: BaseException | None,
                                   checkpoint: dict[str, Any], lease: ExecutionLease):
    """Hand off the final parent's captured input for exact receipt replay."""
    if (type(capture) is not _KernelBudgetCapture or capture._lease is not lease
            or checkpoint.get("reason") != "owner_admission_busy"):
        return checkpoint
    # The parent has stopped sampling. Maintenance can ACK this fact while
    # holding the owner lock, but cannot start another sample. Keep the input,
    # which is what the Kernel receipt matches even after that ACK or restart.
    fact = capture._captured_fact
    if fact is None:
        # The owner may still be inside the sampling operation. Retain only
        # the token already armed at handoff; a later sample with a different
        # token cannot be used to repair this observation. Recovery must
        # verify the same owner under its lock before using any envelope.
        pending = capture._pending
        if (error is None and type(pending) is tuple and len(pending) == 2
                and type(pending[0]) is str and pending[0].strip()):
            return {**checkpoint, "token": pending[0], "captured_envelope": None}
        return checkpoint
    token, captured = fact
    if error is not None:
        refusal = _capture_refusal(capture, error)
        if refusal is None or (refusal[0] is not None and (refusal[0] != token or refusal[1] is not captured)):
            return checkpoint
    return {**checkpoint, "token": token, "captured_envelope": captured.to_dict(),
            "owned_transient": True}


def _recoverable_supervisor_checkpoint(capture: Any, error: BaseException | None,
                                      checkpoints: Any, errors: Any) -> bool:
    """Retain SDK containment authority while its exact supervisor fact awaits ACK.

    This is not result acceptance. The receiver must ACK the original token
    and envelope, then Kernel rechecks the lease and budget before completion.
    """
    if (not isinstance(capture, _KernelBudgetCapture) or type(checkpoints) is not dict
            or type(errors) is not dict
            or set(errors) - {"parent", "supervisor_checkpoint", "supervisor_cleanup"}):
        return False
    parent, supervisor = checkpoints.get("parent"), checkpoints.get("supervisor")
    if (type(parent) is not dict or parent.get("state") != "confirmed"
            or not _recoverable_captured_checkpoint(capture, None, supervisor)
            or errors.get("supervisor_checkpoint") != supervisor):
        return False
    if "supervisor_cleanup" in errors and errors["supervisor_cleanup"] != {
            "cause": "BudgetClockUnknownError", "error": "budget_clock_cleanup_pending",
            "error_truncated": False, "pending_checkpoint_token": supervisor["token"]}:
        return False
    # publish() already retires a parent's transient admission failure when
    # its exact checkpoint is confirmed. Do not reclassify that diagnostic
    # as an unresolved clock failure while retaining the supervisor receipt.
    if error is not None and "parent" not in errors:
        retired = error
        if (type(error) is BudgetClockUnknownError and error.__cause__ is not None
                and str(error) == f"budget_clock_capture_failed:{type(error.__cause__).__name__}: {str(error.__cause__)[:4096]}"
                and error.__context__ in (None, error.__cause__)):
            retired = error.__cause__
        if (retired.__cause__ is None and retired.__context__ is None
                and (isinstance(retired, TimeoutError) or is_sqlite_contention(retired))
                and _confirmed_transient_capture_error(capture, error, parent)):
            error = None
    if error is not None:
        if (not _unsampled_guard_refusal(error)
                or errors.get("parent") != {"state": "unknown", "error":
                    _control_error_details(error.__cause__ or error)}):
            return False
    elif "parent" in errors:
        return False
    if not capture._lock.acquire(blocking=False):
        return False
    try:
        return capture._pending is None
    finally:
        capture._lock.release()


@dataclass(frozen=True)
class _NativeBudgetCutoff:
    """An observed local cutoff, separate from an unpublished clock sample."""

    deadline_monotonic: float
    observed_monotonic: float
    hard: bool
    envelope: BudgetEnvelope

    def to_dict(self) -> dict[str, Any]:
        return {"deadline_monotonic": self.deadline_monotonic,
                "observed_monotonic": self.observed_monotonic, "hard": self.hard,
                "budget_envelope": self.envelope.to_dict()}


def _capture_budget_until(envelope: BudgetEnvelope, capture: Any, deadline: float,
                          *, hard: bool = False, on_capture: Any = None,
                          stop_retry: Any = None) -> BudgetEnvelope:
    """Retry guarded capture inside an already established native cutoff."""
    last_error = None
    while True:
        projected = envelope.recheckpoint(sample=_elapsed_budget_sample(envelope))
        bound = projected.deadline_monotonic(hard=hard, sample=projected.checkpoint)
        deadline = min(deadline, math.inf if bound is None else bound)
        observed = time.monotonic()
        remaining = deadline - observed
        if remaining <= 0:
            if last_error is not None:
                # Preserve the original token/envelope and ACK uncertainty.
                # The trusted projection and this local comparison establish
                # expiry independently of the capture error's classification.
                last_error.budget_native_cutoff = _NativeBudgetCutoff(deadline, observed, hard, envelope)
                raise last_error
            error = BudgetClockUnknownError("budget_clock_capture_deadline_elapsed")
            error.budget_native_cutoff = _NativeBudgetCutoff(deadline, observed, hard, envelope)
            raise error
        try:
            # The projection bounds this call only. It predates the durable
            # sampling marker and must not become the sampler's input fact.
            published = _capture_budget_floor(envelope, capture, min(.1, remaining))
            if on_capture is not None:
                on_capture(published)
            return published
        except BudgetClockUnknownError as exc:
            captured = getattr(exc, "budget_sample_envelope", None)
            if captured is not None:
                envelope = envelope.with_clock_floor(captured.checkpoint)
                if on_capture is not None:
                    on_capture(envelope)
            if not _transient_capture_error(exc):
                raise
            # A ready original packet is a fact, not new execution authority.
            # Let its caller read it while retaining this exact refusal and
            # pending capture, instead of retrying until the business cutoff.
            if stop_retry is not None and stop_retry():
                raise
            last_error = exc
            projected = envelope.recheckpoint(sample=_elapsed_budget_sample(envelope))
            bound = projected.deadline_monotonic(hard=hard, sample=projected.checkpoint)
            deadline = min(deadline, math.inf if bound is None else bound)
            observed = time.monotonic()
            remaining = deadline - observed
            if remaining <= 0:
                exc.budget_native_cutoff = _NativeBudgetCutoff(deadline, observed, hard, envelope)
                raise
            time.sleep(min(.005, remaining))


def _merge_budget_floor(base: BudgetEnvelope, observed: BudgetEnvelope) -> BudgetEnvelope:
    """Keep base authority and the strongest floor at the later elapsed sample."""
    earlier, later = sorted((base, observed), key=lambda item: item.checkpoint.elapsed_at)
    checkpoint = earlier.recheckpoint(sample=later.checkpoint).checkpoint
    return BudgetEnvelope(base.constraints, checkpoint, base.started_at)


class _BudgetTracker:
    """Retain the exact samples used by one local deadline observer."""

    def __init__(self, envelope: BudgetEnvelope | None, now: Any,
                 capture_budget: Any = None, *, guarded: bool = False,
                 already_admitted: bool = False) -> None:
        self.envelope, self.now = envelope, now
        self.capture_budget, self.guarded = capture_budget, guarded or capture_budget is not None
        self.capture_error: Exception | None = None
        self.on_capture: Any = None
        self._last_capture_monotonic: float | None = None
        self._already_admitted = already_admitted

    def _retain_capture(self, envelope: BudgetEnvelope) -> None:
        self.envelope = envelope if self.envelope is None else _merge_budget_floor(self.envelope, envelope)
        self._last_capture_monotonic = time.monotonic()
        if self.on_capture is not None:
            self.on_capture(self.envelope)

    def bound(self, deadline: float, *, hard: bool = False,
              stop_retry: Any = None) -> float:
        if self.envelope is None:
            return deadline
        if self.guarded:
            projected = self.envelope.recheckpoint(sample=_elapsed_budget_sample(self.envelope))
            original = projected.deadline_monotonic(hard=hard, sample=projected.checkpoint)
            deadline = min(deadline, math.inf if original is None else original)
            now_mono = time.monotonic()
            remaining = deadline - now_mono
            if remaining <= 0:
                return deadline
            if self._already_admitted:
                self._already_admitted = False
                if (
                    (self.now is None or self.now is time.time)
                    and abs(time.time() - projected.checkpoint.wall_at) <= 0.05
                ):
                    self._last_capture_monotonic = now_mono
                    return deadline
            can_fast_project = (
                (self.now is None or self.now is time.time)
                and self._last_capture_monotonic is not None
                and 0.0 <= (now_mono - self._last_capture_monotonic) < 2.0
            )
            if can_fast_project:
                drift = abs(time.time() - projected.checkpoint.wall_at)
                unpatched_kernel_capture = (
                    type(self.capture_budget) is _KernelBudgetCapture
                    and type(self.capture_budget.kernel) is SQLiteKernel
                    and "_begin_budget_sample" not in vars(self.capture_budget.kernel)
                    and "_finish_budget_sample" not in vars(self.capture_budget.kernel)
                )
                if remaining > 0.5 and drift <= 0.05:
                    return deadline
                if unpatched_kernel_capture and remaining > 0.06 and drift <= min(0.05, remaining * 0.5):
                    return deadline
            if self.capture_budget is None:
                raise BudgetClockUnknownError("budget_clock_capture_unavailable")
            try:
                self.envelope = _capture_budget_until(
                    self.envelope, self.capture_budget, deadline, hard=hard,
                    on_capture=self._retain_capture, stop_retry=stop_retry)
                self._last_capture_monotonic = time.monotonic()
                self.capture_error = None
            except Exception as exc:
                cutoff = getattr(exc, 'budget_native_cutoff', None)
                if (type(exc) is BudgetClockUnknownError
                        and str(exc) == 'budget_clock_capture_deadline_elapsed'
                        and getattr(exc, 'budget_sample_token', None) is None
                        and getattr(exc, 'budget_sample_envelope', None) is None
                        and exc.__cause__ is None
                        and type(cutoff) is _NativeBudgetCutoff
                        and cutoff.observed_monotonic >= cutoff.deadline_monotonic):
                    return min(deadline, cutoff.deadline_monotonic)
                captured = getattr(exc, "budget_sample_envelope", None)
                if captured is not None:
                    self.envelope = self.envelope.with_clock_floor(captured.checkpoint)
                self.capture_error = exc
                raise
        else:
            self.envelope = self.envelope.recheckpoint(sample=_budget_sample(self.now))
        bound = self.envelope.deadline_monotonic(hard=hard, sample=self.envelope.checkpoint)
        return deadline if bound is None else min(deadline, bound)

    def entered(self, envelope: BudgetEnvelope) -> None:
        self.envelope = envelope if self.envelope is None else _merge_budget_floor(envelope, self.envelope)


def _entry_packet(context: HandlerContext, now: Any) -> dict[str, Any]:
    envelope = context.budget_envelope
    try:
        from ..observability.processes import _birth
        birth, namespace, birth_reason = _birth(os.getpid())
    except Exception:
        birth, namespace, birth_reason = None, None, "birth_identity_unavailable"
    # This packet announces the committed ACK, not another wall-clock authority
    # observation. Project native elapsed time from that same durable floor for
    # both bounds; parent/supervisor timers retain their own later observations.
    sample = sample_clock(wall_time=envelope.checkpoint.wall_at)
    return {"kind": "worker_entered", "budget_envelope": envelope.to_dict(),
            "deadline_monotonic": envelope.deadline_monotonic(sample=sample),
            "hard_deadline_monotonic": envelope.deadline_monotonic(hard=True, sample=sample),
            "started_at": envelope.started_at, "worker_pid": os.getpid(),
            "birth_identity": birth, "namespace": namespace, "birth_unknown_reason": birth_reason,
            "process_evidence": {"source": "worker_self_report", "state": "alive", "pid": os.getpid()}}


def _control_error_details(error: Exception) -> dict[str, Any]:
    """Retain the actual control error without unbounded result payloads."""
    raw = str(error).encode("utf-8", errors="replace")
    details: dict[str, Any] = {"cause": type(error).__name__,
        "error": raw[:4096].decode("utf-8", errors="ignore"),
        "error_truncated": len(raw) > 4096}
    code = getattr(error, "sqlite_errorcode", None)
    if isinstance(code, int):
        details["sqlite_errorcode"] = code
    return details


def _confirm_handler_entry(context: HandlerContext) -> None:
    """Complete the SDK's durable pending-to-confirmed entry handshake."""
    captured = context.budget_envelope
    last_error = None
    native_deadline = captured.deadline_monotonic(sample=context._sample())

    def check_budget():
        view = context.budget
        if view.clock_status != "trusted":
            raise HandlerExecutionError("budget_clock_unknown", view.unknown_reason, details=view.to_dict())
        if not view.remaining_work_seconds:
            details = view.to_dict()
            if last_error is not None:
                details["storage_error"] = _control_error_details(last_error)
            raise HandlerExecutionError("execution_deadline_exhausted",
                "execution work deadline elapsed before durable entry confirmation", details=details)
        if not context.effects._is_active():
            raise HandlerExecutionError("entry_confirmation_unknown",
                "handler entry authority was revoked before confirmation")
        return view

    while True:
        try:
            view = check_budget()
            captured = captured.recheckpoint(sample=context.budget_envelope.checkpoint)
            # Admission was already marked pending before dispatch, including
            # retry attempts. A crash at this intermediate ACK cannot authorize
            # another attempt using an unconfirmed, weaker clock floor.
            recorded = context._kernel._checkpoint_handler_entry(context.lease, captured,
                timeout_seconds=min(.1, view.remaining_work_seconds))
            with context._budget_lock:
                view = check_budget()
                latest = context.budget_envelope.checkpoint
                captured = recorded.recheckpoint(sample=latest)
                # Only this bounded storage operation holds the local budget
                # lock. A concurrent waiter cannot add a stronger observed floor
                # between capture and the final durable confirmation.
                confirmed = context._kernel.confirm_handler_entry(context.lease, captured,
                    timeout_seconds=min(.1, view.remaining_work_seconds))
                context._budget_envelope = confirmed
                context._entry_confirmed = True
                if (
                    getattr(context, "_service_spec", {}).get("guard_budget")
                    and getattr(context._kernel, "_now", None) is time.time
                ):
                    context._monitor_checkpoint = confirmed.checkpoint
                if context.children is not None:
                    context.children.budget_envelope = confirmed
            # The committed checkpoint defines the ACK boundary. Sampling wall
            # time again here would create an unconfirmed floor after final ACK.
            accepted = confirmed.view(sample=confirmed.checkpoint)
            if not accepted.remaining_work_seconds:
                raise HandlerExecutionError("execution_deadline_exhausted",
                    "execution work deadline elapsed before durable entry confirmation",
                    details=accepted.to_dict())
            return
        except HandlerExecutionError:
            raise
        except Exception as exc:
            from .errors import _KernelAdmissionTimeout
            busy = is_sqlite_contention(exc)
            control_busy = isinstance(exc, _KernelAdmissionTimeout) or (
                isinstance(exc, TimeoutError)
                and (
                    str(exc) in {
                        "Kernel control lock admission timed out",
                        "Kernel control admission budget elapsed",
                        "Kernel transaction control deadline elapsed",
                    }
                    or (
                        exc.__cause__ is None
                        and str(exc) in {
                            "budget capture exhausted its original native window",
                            "budget capture owner admission timed out",
                            "budget receipt exhausted its original window",
                            "budget entry exhausted its original work window",
                            "budget entry owner admission timed out",
                        }
                    )
                )
            )
            competing_sample = (isinstance(exc, BudgetClockUnknownError)
                and str(exc) == "budget_clock_sample_unresolved:sampling")
            if busy or control_busy or competing_sample:
                last_error = exc
                retained = getattr(exc, "budget_sample_envelope", None)
                if retained is not None:
                    with context._budget_lock:
                        context._budget_envelope = context.budget_envelope.with_clock_floor(retained.checkpoint)
                # A publication retry projects the same retained floor; it
                # cannot arm a second wall observation or renew entry's timer.
                envelope = context.budget_envelope
                projected = envelope.view(sample=_elapsed_budget_sample(envelope))
                remaining = projected.remaining_work_seconds
                if native_deadline is not None:
                    remaining = min(remaining or 0, native_deadline - time.monotonic())
                if projected.clock_status != "trusted" or remaining is None or remaining <= 0:
                    details = projected.to_dict()
                    details["storage_error"] = _control_error_details(exc)
                    raise HandlerExecutionError("execution_deadline_exhausted",
                        "execution work deadline elapsed before durable entry confirmation",
                        details=details) from exc
                time.sleep(min(.01, remaining))
                continue
            code = "budget_clock_unknown" if isinstance(exc, BudgetClockUnknownError) else "entry_confirmation_unknown"
            details = _control_error_details(exc)
            cutoff = getattr(exc, "budget_native_cutoff", None)
            if type(cutoff) is _NativeBudgetCutoff:
                details["native_budget_cutoff"] = cutoff.to_dict()
                details["budget_sample_token"] = getattr(exc, "budget_sample_token", None)
                details["capture_cause"] = _control_error_details(exc.__cause__ or exc)
                # A retained sampling failure does not erase an independently
                # elapsed original work cutoff. This refuses entry; it does
                # not acknowledge the sample or confirm handler execution.
                cause = exc.__cause__
                # This exact sentinel is created before capture is attempted.
                # It carries no sample to publish or acknowledge; a retained
                # pending owner still prevents treating it as such a refusal.
                pre_capture_expiry = (
                    type(exc) is BudgetClockUnknownError
                    and str(exc) == "budget_clock_capture_deadline_elapsed"
                    and cause is None
                    and getattr(exc, "budget_sample_token", None) is None
                    and getattr(exc, "budget_sample_envelope", None) is None
                    and getattr(getattr(context, "_budget_capture", None), "_pending", None) is None)
                if pre_capture_expiry and last_error is not None:
                    details["storage_error"] = _control_error_details(last_error)
                projected = cutoff.envelope.view(sample=_elapsed_budget_sample(cutoff.envelope))
                captured_projected = captured.view(sample=_elapsed_budget_sample(captured))
                if (isinstance(exc, BudgetClockUnknownError)
                        and (pre_capture_expiry or isinstance(cause, TimeoutError) or is_sqlite_contention(cause))
                        and not cutoff.hard and native_deadline is not None
                        and cutoff.envelope.constraints == captured.constraints
                        and cutoff.envelope.started_at == captured.started_at
                        and projected.clock_status == "trusted"
                        and projected.remaining_work_seconds == 0
                        and cutoff.observed_monotonic >= cutoff.deadline_monotonic
                        and (cutoff.observed_monotonic >= native_deadline
                             or (captured_projected.clock_status == "trusted"
                                 and captured_projected.remaining_work_seconds == 0))):
                    raise HandlerExecutionError("execution_deadline_exhausted",
                        "execution work deadline elapsed before durable entry confirmation",
                        details=details) from exc
            raise HandlerExecutionError(code, details["error"], details=details) from exc


def _confirmed_entry_packet(context: HandlerContext, now: Any) -> dict[str, Any]:
    _confirm_handler_entry(context)
    return {**_entry_packet(context, now), "entry_confirmed": True}


def _budget_outcome(outcome: dict[str, Any], envelope: BudgetEnvelope | None,
                    entry: dict[str, Any] | None = None) -> dict[str, Any]:
    if outcome.get("code") == "execution_deadline_exhausted":
        outcome = {**outcome, "kind": "timeout", "phase": outcome.get("phase", "entry_authority")}
    if outcome.get("code") == "budget_clock_unknown":
        outcome = {**outcome, "control_error": True}
    observer = envelope
    if entry is not None:
        envelope = BudgetEnvelope.from_dict(entry["budget_envelope"])
    retained = outcome.get("budget_envelope")
    if retained is None and type(outcome.get("details")) is dict:
        original = outcome["details"].get("business_outcome")
        if type(original) is dict:
            retained = original.get("budget_envelope")
    invalid_retained = False
    if type(retained) is dict:
        try:
            completed = BudgetEnvelope.from_dict(retained)
            envelope = completed if envelope is None else _merge_budget_floor(envelope, completed)
        except (TypeError, ValueError, OverflowError, BudgetClockUnknownError):
            # Retained worker data is not authoritative. Keep the trusted
            # entry/observer floor and leave this business result unknown.
            invalid_retained = True
    # Entry failures retain their original control error. They cannot be
    # promoted to business success by completion-budget evidence.
    entry_failure = entry is None and outcome.get("kind") == "error"
    needs_view = (not entry_failure and outcome.get("kind") in {"ok", "error"}
                  and not outcome.get("control_error"))
    if needs_view:
        try:
            if (invalid_retained or envelope is None or entry is None or type(retained) is not dict or
                    outcome.get('_sdk_completion_budget_view') is None):
                raise ValueError('original completion budget is unavailable')
            view = ExecutionBudget.from_dict(outcome['_sdk_completion_budget_view'])
            completed_at = outcome.get('completed_at')
            if (outcome.get('completion_time_known') is not True or
                    type(completed_at) not in (int, float) or
                    not math.isfinite(completed_at) or view.observed_at != completed_at):
                raise ValueError('completion budget does not match original timestamp')
            original_constraints = {item.origin_id: item for item in view.constraints}
            if any(original_constraints.get(item.origin_id) != item for item in envelope.constraints):
                raise ValueError('completion budget constraints do not match entry')
        except (TypeError, ValueError, OverflowError):
            outcome = {**outcome, "kind": "error", "code": "budget_clock_unknown",
                "message": "original completion budget is not verified", "control_error": True,
                "retryable": False, "details": {"business_outcome": outcome}}
            view = None
        if view is None:
            pass
        elif view.clock_status != "trusted":
            outcome = {**outcome, "kind": "error", "code": "budget_clock_unknown",
                "message": "execution clock continuity cannot be established", "control_error": True,
                "retryable": False, "details": {"business_outcome": outcome}}
        elif not view.remaining_work_seconds:
            outcome = {**outcome, "kind": "timeout", "code": None, "message": None,
                "limiting_source": view.limiting_source, "details": {"business_outcome": outcome}}
    if envelope is None:
        return outcome
    # Cleanup may legitimately consume the reserve after timely business return.
    # Retain its floor for future admission without relabelling that return.
    if observer is not None:
        envelope = _merge_budget_floor(envelope, observer)
    constraint = None if envelope is None else min(
        envelope.constraints, key=lambda item: item.work_deadline_at, default=None)
    return {**outcome, "started_at": outcome.get("started_at") if entry is None else entry.get("started_at"),
            "budget_envelope": None if envelope is None else envelope.to_dict(),
            "limiting_source": outcome.get("limiting_source") if outcome.get("code") == "execution_deadline_exhausted"
                and type(outcome.get("limiting_source")) is str
                and outcome.get("limiting_source") in {"run", "execution", "parent", "tool"}
                else None if constraint is None else constraint.source}


def _wait_packet(receiver: Any, deadline: float, tracker: _BudgetTracker,
                 *, hard: bool = False) -> tuple[dict[str, Any] | None, float]:
    while True:
        # Already available factual packets do not require another clock write.
        if tracker.guarded and receiver.poll(0):
            return _receive_packet(receiver), deadline
        try:
            deadline = tracker.bound(deadline, hard=hard, stop_retry=lambda: receiver.poll(0))
        except BudgetClockUnknownError as error:
            if not _transient_capture_error(error):
                raise
            if receiver.poll(0):
                return _receive_packet(receiver), deadline
            raise
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None, deadline
        if receiver.poll(min(remaining, 0.05)):
            return _receive_packet(receiver), deadline


def _process_observer_close_summary(report: Any) -> tuple[dict[str, Any] | None, bool]:
    if type(report) is not dict:
        return None, False
    summary = {key: report[key] for key in ("complete", "collector_alive", "unfinished_collector")
               if type(report.get(key)) is bool}
    incomplete = bool(report.get("collector_alive") or report.get("unfinished_collector")) or report.get("complete") is False
    error = report.get("error")
    if error is not None:
        incomplete = True
        summary["error"] = error[:2048] if type(error) is str else type(error).__name__[:2048]
    errors, remaining = [], 2048
    reports = report.get("processes", ())
    if isinstance(reports, (list, tuple)):
        for process in reports[:32]:
            error = process.get("collection_error") if type(process) is dict else None
            if error is not None:
                incomplete = True
                if remaining:
                    text = error[:min(256, remaining)] if type(error) is str else type(error).__name__[:remaining]
                    errors.append(text)
                    remaining -= len(text)
    if errors:
        summary["process_collection_errors"] = errors
    return summary, incomplete


def _close_context(context: HandlerContext | None) -> dict[str, Any]:
    if context is not None:
        try:
            receipt = context.close()
            observer, observer_incomplete = _process_observer_close_summary(
                receipt.get("process_observer") if type(receipt) is dict else None)
            summary = ({key: receipt[key] for key in ("state", "reason", "timed_out", "final_flush_persisted", "source_closed")
                        if key in receipt} if type(receipt) is dict else {})
            if observer is not None:
                summary["process_observer"] = observer
            checkpoint = receipt.get("budget_checkpoint") if type(receipt) is dict else None
            if type(checkpoint) is dict and checkpoint.get("state") != "confirmed":
                pending = getattr(context._budget_capture, "_pending", None)
                return {"state": "unknown", "reason": "owned budget checkpoint remains pending",
                    **({"receipt": summary} if observer is not None else {}),
                    "budget_checkpoint": {**checkpoint,
                        "token": None if pending is None else pending[0],
                        "captured_envelope": None if pending is None or pending[1] is None else pending[1].to_dict()}}
            if type(receipt) is dict and (receipt.get("state") in {"unknown", "degraded", "pending"}
                    or receipt.get("pending_events", 0) or receipt.get("pending_bytes", 0) or observer_incomplete):
                return {"state": "unknown", "reason": str(receipt.get("reason") or receipt.get("unknown_reason")
                    or ("process_observer_incomplete" if observer_incomplete and receipt.get("state") == "persisted" else None)
                    or receipt.get("state") or "final telemetry remains pending")[:2048],
                    "receipt": summary}
        except BaseException as exc:
            # Collection/flush failure cannot overwrite the original outcome.
            return {"state": "unknown", "reason": f"{type(exc).__name__}: {exc}"[:2048]}
    return {"state": "confirmed"}


class _DeadlineGuard:
    """Local hard timer; neither SQLite nor telemetry is read by the alarm."""

    def __init__(self, deadline: float, envelope: BudgetEnvelope | None, now: Any,
                 capture_budget: Any = None, *, guarded: bool = False) -> None:
        self.envelope, self.now = envelope, now
        self.capture_budget, self.guarded = capture_budget, guarded or capture_budget is not None
        # Local timer projections do not establish a durable clock fact.
        self._published_envelope = envelope
        self.capture_error: BaseException | None = None
        self._capture_in_progress = False
        self._capture_alarm_cutoff: float | None = None
        self._startup_capture_deferral = False
        # The alarm is the sole writer of this slot. Interrupted normal code
        # must never overwrite the only observation of a forward clock jump.
        self._alarm_envelope: BudgetEnvelope | None = None
        if envelope is not None:
            self.envelope = envelope.recheckpoint(sample=(
                _elapsed_budget_sample(envelope) if self.guarded else _budget_sample(now)))
        self.inherited_work_deadline = self._bound(math.inf)
        self.inherited_hard_deadline = self._bound(math.inf, hard=True)
        self.deadline = self._bound(deadline)
        self.hard_deadline = self._bound(deadline, hard=True)
        self.cleanup = False
        self.elapsed_deadline: float | None = None
        self._refresh_elapsed_limit()

    def snapshot(self) -> BudgetEnvelope | None:
        if self.envelope is None or self._alarm_envelope is None:
            return self.envelope
        return _merge_budget_floor(self.envelope, self._alarm_envelope)

    def published_snapshot(self) -> BudgetEnvelope | None:
        return self._published_envelope if self.guarded else self.snapshot()

    def _bound(self, deadline: float, *, hard: bool = False) -> float:
        envelope = self.snapshot()
        if envelope is None:
            return deadline
        bound = envelope.deadline_monotonic(hard=hard, sample=envelope.checkpoint)
        return deadline if bound is None else min(deadline, bound)

    def _retain_capture(self, envelope: BudgetEnvelope) -> None:
        previous = self.published_snapshot()
        self._published_envelope = envelope if previous is None else _merge_budget_floor(previous, envelope)
        self.envelope = self._published_envelope
        self.inherited_work_deadline = self._bound(self.inherited_work_deadline)
        self.inherited_hard_deadline = self._bound(self.inherited_hard_deadline, hard=True)
        self.hard_deadline = self._bound(self.hard_deadline, hard=True)
        self.deadline = self._bound(self.deadline, hard=self.cleanup)
        self._refresh_elapsed_limit()

    def _refresh_elapsed_limit(self) -> None:
        if self.envelope is not None and self.envelope.constraints:
            anchor = self.envelope.checkpoint
            if anchor.domain_scope == "boot" and anchor.domain_id is not None and anchor.domain_id.startswith("linux-boot:"):
                self.elapsed_deadline = anchor.elapsed_at + min(
                    item.deadline_at if self.cleanup else item.work_deadline_at
                    for item in self.envelope.constraints) - anchor.wall_at

    def remaining(self, *, resample: bool = False, stop_retry: Any = None) -> float:
        if self.envelope is not None:
            envelope = self.snapshot()
            assert envelope is not None
            if resample:
                if self.guarded:
                    remaining = self.deadline - time.monotonic()
                    if remaining > 0:
                        if self.capture_budget is None:
                            raise BudgetClockUnknownError("budget_clock_capture_unavailable")
                        try:
                            self._capture_in_progress = True
                            self._capture_alarm_cutoff = None
                            try:
                                envelope = _capture_budget_until(
                                    self.published_snapshot(), self.capture_budget, self.deadline, hard=self.cleanup,
                                    on_capture=self._retain_capture, stop_retry=stop_retry)
                            finally:
                                self._capture_in_progress = False
                                self._capture_alarm_cutoff = None
                        except BaseException as exc:
                            self.capture_error = exc
                            captured = getattr(exc, "budget_sample_envelope", None)
                            if captured is not None:
                                retained = self.published_snapshot()
                                self._retain_capture(retained.with_clock_floor(captured.checkpoint))
                            retained = self.snapshot()
                            if self.remaining() <= 0:
                                raise _DeadlineExpired() from exc
                            if retained is not None:
                                view = retained.view(sample=retained.checkpoint)
                                exhausted = view.remaining_hard_seconds if self.cleanup else view.remaining_work_seconds
                                if exhausted == 0:
                                    raise _DeadlineExpired() from exc
                            raise
                    sample = _elapsed_budget_sample(envelope)
                else:
                    sample = _budget_sample(self.now)
            else:
                # The alarm must not reenter filesystem/codec code. Its known
                # local domain already identifies the native elapsed clock.
                anchor = envelope.checkpoint
                elapsed = (time.clock_gettime(time.CLOCK_BOOTTIME)
                    if anchor.domain_scope == "boot" and anchor.domain_id is not None
                    and anchor.domain_id.startswith("linux-boot:") else time.monotonic())
                sample = replace(anchor, wall_at=(time.time() if self.now is None and not self.guarded
                                                  else anchor.wall_at),
                                 elapsed_at=elapsed)
            observed = envelope.recheckpoint(sample=sample)
            if not resample:
                self._alarm_envelope = observed
                bound = observed.deadline_monotonic(hard=self.cleanup, sample=observed.checkpoint)
                return min(self.deadline, math.inf if bound is None else bound) - time.monotonic()
            self.envelope = observed
            self.inherited_work_deadline = self._bound(self.inherited_work_deadline)
            self.inherited_hard_deadline = self._bound(self.inherited_hard_deadline, hard=True)
            self.deadline = self._bound(self.deadline, hard=self.cleanup)
            self._refresh_elapsed_limit()
        remaining = self.deadline - time.monotonic()
        if self.elapsed_deadline is not None:
            remaining = min(remaining, self.elapsed_deadline - time.clock_gettime(time.CLOCK_BOOTTIME))
        return remaining

    def entered(self, packet: dict[str, Any]) -> None:
        entered = BudgetEnvelope.from_dict(packet["budget_envelope"])
        packet_deadline = packet.get("deadline_monotonic")
        if not isinstance(packet_deadline, (int, float)) or isinstance(packet_deadline, bool) or not math.isfinite(packet_deadline):
            raise ValueError("worker entry lacks a finite execution deadline")
        published = self.published_snapshot()
        self._published_envelope = (entered if published is None else _merge_budget_floor(entered, published))
        if self.envelope is not None:
            entered = BudgetEnvelope((*self.envelope.constraints, *entered.constraints),
                                     entered.checkpoint, entered.started_at)
            observed = self.snapshot()
            assert observed is not None
            entered = _merge_budget_floor(entered, observed)
        self.envelope = entered.recheckpoint(sample=(
            _elapsed_budget_sample(entered) if self.guarded else _budget_sample(self.now)))
        self.deadline = min(self.inherited_work_deadline,
                            self._bound(float(packet_deadline)))
        hard_deadline = packet.get("hard_deadline_monotonic", packet_deadline)
        if not isinstance(hard_deadline, (int, float)) or isinstance(hard_deadline, bool) or not math.isfinite(hard_deadline):
            raise ValueError("worker entry lacks a finite hard deadline")
        self.hard_deadline = min(self.inherited_hard_deadline,
                                 self._bound(float(hard_deadline), hard=True))
        self._refresh_elapsed_limit()

    def begin_cleanup(self) -> None:
        self.cleanup = True
        self.deadline = self.hard_deadline
        self._refresh_elapsed_limit()
        self.arm()

    def arm(self) -> None:
        remaining = self.remaining()
        if remaining <= 0:
            raise _DeadlineExpired()
        # A periodic wake also checks suspend-inclusive elapsed bounds.
        signal.setitimer(signal.ITIMER_REAL, min(remaining, 0.05))

    def alarm(self) -> None:
        remaining = self.remaining()
        if remaining > 0:
            signal.setitimer(signal.ITIMER_REAL, min(remaining, 0.05))
            return
        if self._startup_capture_deferral and self._capture_in_progress:
            # The worker is still awaiting invocation. Let this initial
            # observation retain its fact; no handler is running. A stuck
            # clock or storage operation is still interrupted independently.
            if self._capture_alarm_cutoff is None:
                self._capture_alarm_cutoff = time.monotonic() + .1
            remaining = self._capture_alarm_cutoff - time.monotonic()
            if remaining > 0:
                signal.setitimer(signal.ITIMER_REAL, remaining)
                return
        raise _DeadlineExpired()


def _child_process_ids(parent_pid: int) -> tuple[int, ...]:
    try:
        with open(
            f"/proc/{parent_pid}/task/{parent_pid}/children",
            "r",
            encoding="ascii",
        ) as stream:
            return tuple(int(value) for value in stream.read().split())
    except (OSError, ValueError):
        return ()


def _descendant_process_ids(root_pid: int) -> tuple[int, ...]:
    if not os.path.isdir("/proc"):
        return ()
    pending = [root_pid]
    seen = {root_pid}
    discovered: list[int] = []
    while pending:
        parent = pending.pop()
        for child in _child_process_ids(parent):
            if child in seen:
                continue
            seen.add(child)
            discovered.append(child)
            pending.append(child)
    return tuple(reversed(discovered))


def _kill_pid(pid: int) -> None:
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def _kill_group(process_group: int) -> None:
    try:
        os.killpg(process_group, signal.SIGKILL)
    except OSError:
        pass


def _kill_descendants(root_pid: int) -> None:
    has_pidfd = hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal")
    for descendant in _descendant_process_ids(root_pid):
        if has_pidfd:
            try:
                descriptor = os.pidfd_open(descendant)
            except ProcessLookupError:
                continue
            except OSError:
                _kill_pid(descendant)
                continue
            try:
                if descendant in _descendant_process_ids(root_pid):
                    signal.pidfd_send_signal(descriptor, signal.SIGKILL)
            except OSError:
                pass
            finally:
                os.close(descriptor)
        else:
            _kill_pid(descendant)


def _stop_flush_descendants(root_pid: int, worker_pid: int) -> bool:
    if not (hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal")):
        return False
    for descendant in _descendant_process_ids(root_pid):
        if descendant == worker_pid:
            continue
        try:
            descriptor = os.pidfd_open(descendant)
        except ProcessLookupError:
            continue
        except OSError:
            return False
        try:
            # Re-read lineage after acquiring a lifetime-stable process
            # handle. A reused PID outside this tree must never be signalled.
            if descendant in _descendant_process_ids(root_pid):
                signal.pidfd_send_signal(descriptor, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except OSError:
            return False
        finally:
            os.close(descriptor)
    return True


def _reap_children(*, all_children: bool = False) -> bool:
    """Reap exited children; true means ECHILD, not merely none ready to reap."""

    options = os.WNOHANG | (_WAIT_ALL if all_children else 0)
    while True:
        try:
            waited, _status = os.waitpid(-1, options)
        except ChildProcessError:
            return True
        except OSError:
            return False
        if waited == 0:
            return False


def _reap_pid(pid: int) -> bool:
    """Return true once one direct child is known to have been reaped."""

    try:
        waited, _status = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        return True
    except OSError:
        return False
    return waited == pid


def _group_exists(process_group: int) -> bool:
    try:
        os.killpg(process_group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _contain_tree(
    root_pid: int, worker_pid: int, until: float, *, subreaper: bool = False
) -> bool:
    """Kill and reap a worker tree, including subreaper-adopted orphans."""

    if subreaper and sys.platform.startswith("linux"):
        if root_pid != os.getpid():
            raise ValueError("only the subreaper can prove its own tree is empty")
        # This single-threaded supervisor creates no more workers and keeps
        # SIGCHLD at SIG_DFL. Every surviving descendant therefore has a live
        # ancestor here, or is adopted here when that ancestor exits. ECHILD
        # proves the entire tree has gone; an empty /proc read does not.
        # Kill only our unreaped direct children: their PIDs cannot be reused
        # between this read and kill. Detached descendants become direct
        # children on subsequent passes, without using a stale process group.
        while True:
            if _reap_children(all_children=True):
                return True
            for child in _child_process_ids(root_pid):
                _kill_pid(child)
            if _reap_children(all_children=True):
                return True
            if time.monotonic() >= until:
                return False
            time.sleep(0.002)

    # Platforms without subreaper adoption retain the conservative group and
    # tree observation window; ECHILD there says nothing about escaped orphans.
    worker_reaped = False
    quiet_since: Optional[float] = None
    while True:
        _kill_group(worker_pid)
        _kill_descendants(root_pid)
        if not worker_reaped:
            worker_reaped = _reap_pid(worker_pid)
        _reap_children()
        descendants = _descendant_process_ids(root_pid)
        now = time.monotonic()
        if worker_reaped and not descendants and not _group_exists(worker_pid):
            if quiet_since is None:
                quiet_since = now
            elif now - quiet_since >= _TREE_QUIET_SECONDS:
                return True
        else:
            quiet_since = None
        if now >= until:
            return False
        time.sleep(0.002)


def _enable_linux_subreaper() -> bool:
    if not sys.platform.startswith("linux"):
        return False
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return True


def _worker_entry(
    db_path: str,
    handler: Handler | bytes,
    command: ExecutionCommandV2,
    lease: ExecutionLease,
    now: Any,
    channel: Any,
    durability: str = "full",
    budget_envelope: BudgetEnvelope | None = None,
    service_spec: dict | None = None,
    authority_verifier: Any = None,
    worker_credential: Any = None,
) -> int:
    kernel: Optional[SQLiteKernel] = None
    effects: Optional[HandlerEffects] = None
    context: HandlerContext | None = None
    entry_announced = False
    completion_work_deadline = None
    stage = "worker_process_setup"
    try:
        os.setpgid(0, 0)
        from .resources import apply_process_memory_limit
        stage = "worker_resource_admission"
        apply_process_memory_limit((service_spec or {}).get("process_memory_limit_bytes"))
        stage = "worker_deserialization"
        if isinstance(handler, bytes):
            # Trusted invocation bytes are decoded only inside the already
            # timed/contained worker, so imports and __setstate__ can report
            # their original bootstrap failure through its private channel.
            handler = pickle.loads(handler)
        stage = "worker_setup"
        kernel = SQLiteKernel(db_path, now=now, durability=durability,
                              authority_verifier=authority_verifier, worker_credential=worker_credential)
        effects = HandlerEffects(kernel, lease, lambda: True)
        context = HandlerContext(command, lease, effects,
                                 budget_envelope=budget_envelope, service_spec=service_spec)
        _send_packet(channel, {"kind": "worker_ready", "worker_pid": os.getpid(), "observed_at": time.time()})
        go = _receive_packet(channel)
        if go != {"kind": "invoke"}:
            return 70
        stage = "handler_entry"
        def announce_entry(entered: HandlerContext) -> None:
            nonlocal entry_announced, stage, completion_work_deadline
            packet = _confirmed_entry_packet(entered, now)
            _send_packet(channel, packet)
            completion_work_deadline = packet.get("deadline_monotonic")
            entry_announced = True
            stage = "handler_execution"

        outcome = invoke_handler(handler, command, context, on_entered=announce_entry)
        if not entry_announced and outcome.get("kind") == "error":
            # A refusal has no confirmed entry packet. Its clock capture can
            # still wait for a competing sampler within the original startup
            # window, subject to the remaining envelope budget. Leave time
            # for the worker's bounded checkpoint close and result packet.
            startup_deadline = (service_spec or {}).get("_entry_startup_deadline")
            if startup_deadline is not None and startup_deadline - time.monotonic() > .1:
                completion_work_deadline = startup_deadline - .1
        serialized_before_clock = _serialize_handler_outcome(outcome, effects)
        normalized = json.loads(serialized_before_clock)
        if normalized.get("code") == "invalid_handler_result" and outcome.get("code") != "invalid_handler_result":
            outcome_json = serialized_before_clock
        else:
            _capture_completion_time(normalized, context, serialized=True,
                                     work_deadline=completion_work_deadline)
            outcome_json = _serialize_handler_outcome(normalized, effects)
        stage = "worker_finalization"
        if entry_announced:
            _send_packet(channel, {"kind": "worker_returned", "outcome_json": outcome_json,
                                   "completed_monotonic": time.monotonic()})
        receipt = _close_context(context)
        if receipt["state"] != "confirmed":
            final = json.loads(outcome_json)
            final["telemetry_flush"] = receipt
            outcome_json = json.dumps(final, allow_nan=False)
        context = None
        kernel.close()
        kernel = None
        _send_packet(
            channel,
            {"kind": "worker_completed", "outcome_json": outcome_json},
        )
        return 0
    except BaseException as exc:
        try:
            details = _bootstrap_diagnostic(exc, stage)
            _send_packet(
                channel,
                {
                    "kind": "worker_failed",
                    "exception_type": details["exception_type"],
                    "message": details["message"],
                    "details": details,
                    "effect_ids": [] if effects is None else effects.effect_ids,
                },
            )
        except BaseException:
            pass
        return 70
    finally:
        _close_context(context)
        if kernel is not None:
            try:
                kernel.close()
            except BaseException:
                pass
        channel.close()


def _supervisor_close_diagnostic(kernel, owner, checkpoint, error):
    diagnostic = _control_error_details(error)
    if (type(error) is not BudgetClockUnknownError or str(error) != "budget_clock_cleanup_pending"
            or error.__cause__ is not None or error.__context__ is not None
            or not isinstance(owner, _KernelBudgetCapture) or owner.kernel is not kernel
            or type(checkpoint) is not dict or checkpoint.get("owned_transient") is not True):
        return diagnostic
    if not owner._lock.acquire(blocking=False):
        return diagnostic
    try:
        fact = owner._captured_fact
        if fact is None or owner._pending is None:
            return diagnostic
        token, envelope = fact
        if (owner._pending[0] != token or owner._pending[1] is not envelope
                or checkpoint.get("token") != token or checkpoint.get("captured_envelope") != envelope.to_dict()
                or not kernel._lock.acquire(blocking=False)):
            return diagnostic
        try:
            if (kernel._budget_sample_owners == {token: owner} and not kernel._connection.in_transaction
                    and kernel._transaction_cleanup_unknown is None and kernel._commit_connection_unknown is None):
                # Process exit releases the connection. The sole logical
                # close blocker is precisely the already transmitted sample.
                diagnostic["pending_checkpoint_token"] = token
        finally:
            kernel._lock.release()
    finally:
        owner._lock.release()
    return diagnostic


def _supervisor_entry(
    db_path: str,
    handler: Handler | bytes,
    command: ExecutionCommandV2,
    lease: ExecutionLease,
    now: Any,
    parent_sender: Any,
    durability: str = "full",
    budget_envelope: BudgetEnvelope | None = None,
    service_spec: dict | None = None,
    startup_deadline: float | None = None,
    authority_verifier: Any = None,
    worker_credential: Any = None,
    settlement_binding: dict | None = None,
) -> None:
    worker_pid: Optional[int] = None
    worker_channel: Any = None
    previous_alarm: Any = None
    subreaper = False
    business_outcome_json: str | None = None
    original_worker_outcome_json: str | None = None
    guard: _DeadlineGuard | None = None
    supervisor_kernel: SQLiteKernel | None = None
    handler_entered = False
    stage = "supervisor_setup"
    outcome_handoff = None
    entry_evidence: dict[str, Any] | None = None
    work_deadline_evidence: float | None = None
    completion_evidence: float | None = None
    containment_evidence: float | None = None
    final_outcome_evidence: str | None = None
    worker_tree_state = 'unknown'
    worker_return_state = 'indeterminate'
    supervisor_identity = None
    sent_completion_checkpoint = None
    parent = None

    def retain_outcome(raw: str) -> dict:
        """Record only the worker packet; it is not a final settlement."""
        try:
            raw_size = len(raw.encode('utf-8'))
        except UnicodeEncodeError:
            return {'state': 'unknown', 'reason': 'outcome_invalid_encoding'}
        if raw_size > 128 * 1024:
            return {'state': 'unknown', 'reason': 'outcome_exceeds_limit'}
        if settlement_binding is None:
            return {'state': 'unknown', 'reason': 'journal_unavailable', 'outcome_json': raw}
        try:
            from .settlement import SettlementJournal
            journal = SettlementJournal.open_existing(**settlement_binding, timeout_seconds=.05)
            if isinstance(lease, ExecutionLease):
                budget = None if guard is None else guard.published_snapshot()
                disposition = {'worker_return': worker_return_state,
                    'parent_decision': 'unknown', 'settlement': 'unknown',
                    'supervisor_reap': 'unknown', 'worker_tree_cleanup': worker_tree_state,
                    'entry_packet': entry_evidence, 'work_deadline_monotonic': work_deadline_evidence,
                    'completed_monotonic': completion_evidence,
                    'contained_monotonic': containment_evidence,
                    'hard_deadline_monotonic': None if guard is None else guard.hard_deadline,
                    'budget_envelope': None if budget is None else budget.to_dict(),
                    'supervisor_final_outcome_json': final_outcome_evidence}
                try:
                    journal._record_supervisor_disposition(lease, raw, disposition, timeout_seconds=.05)
                except (ValueError, TypeError):
                    # Oversized or unavailable disposition cannot erase the
                    # independent bounded raw observation.
                    journal.record_supervisor_outcome(lease, raw, timeout_seconds=.05)
            else:
                journal.record_supervisor_outcome(lease, raw, timeout_seconds=.05)
            return {'state': 'recorded'}
        except Exception:
            # The parent may retain and retry this bounded packet. If it has
            # crashed, this volatile fallback is unknown after supervisor exit.
            return {'state': 'unknown', 'reason': 'journal_write_failed', 'outcome_json': raw}

    def record_containment() -> dict[str, str]:
        if settlement_binding is None:
            return {"state": "unknown", "reason": "journal_unavailable"}
        from .settlement import SettlementJournal

        # Only the original supervisor has the ECHILD observation. If its
        # Runtime has died, there is no parent outbox to retry a busy journal.
        try:
            orphaned = parent is not None and bool(wait_connections([parent.sentinel], 0))
        except (ValueError, OSError):
            orphaned = False
        deadline = time.monotonic() + (_CLEANUP_GRACE_SECONDS if orphaned else .1)
        try:
            journal = SettlementJournal.open_existing(**settlement_binding,
                timeout_seconds=_CLEANUP_GRACE_SECONDS if orphaned else .05)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("containment evidence admission expired")
            journal._record_posix_worker_tree_cleanup(lease, supervisor_identity=supervisor_identity,
                timeout_seconds=remaining if orphaned else min(.05, remaining))
            return {"state": "recorded"}
        except Exception:
            return {"state": "unknown", "reason": "journal_write_failed"}

    def retain_outcome_and_containment(raw: str) -> tuple[dict, dict | None]:
        if settlement_binding is None or not subreaper or worker_pid is None or not isinstance(lease, ExecutionLease):
            return retain_outcome(raw), None
        try:
            from .settlement import SettlementJournal
            bundle = getattr(SettlementJournal, "_open_and_record_supervisor_bundle", None)
            if not callable(bundle) or not all(
                getattr(getattr(SettlementJournal, name, None), "__module__", None) == SettlementJournal.__module__
                for name in (
                    "open_existing",
                    "_record_supervisor_disposition",
                    "record_supervisor_outcome",
                    "_record_posix_worker_tree_cleanup",
                )
            ):
                return retain_outcome(raw), None
            budget = None if guard is None else guard.published_snapshot()
            disposition = {
                'worker_return': worker_return_state,
                'parent_decision': 'unknown',
                'settlement': 'unknown',
                'supervisor_reap': 'unknown',
                'worker_tree_cleanup': worker_tree_state,
                'entry_packet': entry_evidence,
                'work_deadline_monotonic': work_deadline_evidence,
                'completed_monotonic': completion_evidence,
                'contained_monotonic': containment_evidence,
                'hard_deadline_monotonic': None if guard is None else guard.hard_deadline,
                'budget_envelope': None if budget is None else budget.to_dict(),
                'supervisor_final_outcome_json': final_outcome_evidence,
            }
            return bundle(
                **settlement_binding,
                lease=lease,
                outcome_json=raw,
                disposition=disposition,
                supervisor_identity=supervisor_identity,
                timeout_seconds=.05,
            )
        except Exception:
            return retain_outcome(raw), None

    def send_parent(packet: dict[str, Any], *, cleanup_handoff=None) -> None:
        nonlocal sent_completion_checkpoint
        if packet.get("cleanup_confirmed") is True:
            packet = {**packet, "worker_tree_existed": worker_pid is not None}
            if supervisor_identity is not None and worker_pid is not None:
                packet["containment_launch_id"] = supervisor_identity["launch_id"]
            if packet.get("kind") != "handler_contained":
                # Persist physical containment before optional clock and IPC
                # work, including when setup failed before a clock existed.
                if guard is not None:
                    signal.setitimer(signal.ITIMER_REAL, 0.0)
                if worker_pid is not None:
                    packet["worker_tree_cleanup_handoff"] = cleanup_handoff or record_containment()
                if guard is not None:
                    published, checkpoint = _finish_budget_capture(guard.capture_budget, guard.published_snapshot())
                    if published is not None:
                        guard._retain_capture(published)
                    packet["budget_checkpoint"] = checkpoint
        observed = None if guard is None else guard.published_snapshot()
        if observed is not None:
            packet = {**packet, "observed_budget_envelope": observed.to_dict()}
        _send_packet(parent_sender, packet)
        if packet.get("kind") == "handler_completed":
            sent_completion_checkpoint = packet.get("budget_checkpoint")

    try:
        if isinstance(authority_verifier, bytes):
            try:
                authority_verifier, worker_credential = pickle.loads(authority_verifier)
            except Exception:
                raise RuntimeError("protected worker authority bootstrap failed") from None
        os.setsid()
        subreaper = _enable_linux_subreaper()
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        parent = multiprocessing.parent_process() if subreaper else None
        if subreaper and settlement_binding is not None:
            from .settlement import _linux_supervisor_identity
            supervisor_identity = _linux_supervisor_identity()
        supervisor_channel, child_channel = multiprocessing.Pipe(duplex=True)
        worker_pid = os.fork()
        if worker_pid == 0:
            supervisor_channel.close()
            parent_sender.close()
            if parent is not None and getattr(parent, "sentinel", None) is not None:
                try:
                    os.close(parent.sentinel)
                except OSError:
                    pass
            if supervisor_identity is not None and isinstance(lease, ExecutionLease):
                global _worker_containment
                _worker_containment = (os.getpid(), {
                    "execution_id": lease.execution_id, "attempt": lease.attempt, "fence": lease.fence,
                    "journal": settlement_binding, "launch_id": supervisor_identity["launch_id"],
                })
            status = _worker_entry(
                db_path, handler, command, lease, now, child_channel, durability,
                budget_envelope, service_spec, authority_verifier, worker_credential,
            )
            os._exit(status)
        child_channel.close()
        worker_channel = _OwnerBoundWorkerChannel(supervisor_channel, parent.sentinel if parent else None)
        supervisor_channel.close()
        guard = _DeadlineGuard(
            time.monotonic() + command.timeout_seconds if startup_deadline is None else startup_deadline,
            budget_envelope, now,
            guarded=bool((service_spec or {}).get("guard_budget")),
        )

        def expire(_signum: int, _frame: Any) -> None:
            # Do not traverse /proc or kill the tree from a Python signal
            # handler.  The alarm can interrupt an in-progress containment
            # scan; re-entering codecs/filesystem code there is unsafe.  The
            # exception unwinds to the bounded cleanup block below.
            guard.alarm()

        previous_alarm = signal.signal(signal.SIGALRM, expire)
        try:
            guard.arm()
            if guard.guarded:
                remaining = guard.remaining()
                if remaining <= 0:
                    raise _DeadlineExpired()
                # Install the independent alarm before opening SQLite. Neither
                # connection admission nor a busy sampling writer owns its timer.
                supervisor_kernel = SQLiteKernel(db_path, now=now, durability=durability,
                    control_timeout_seconds=min(.1, remaining), authority_verifier=authority_verifier,
                    worker_credential=worker_credential)
                guard.capture_budget = _KernelBudgetCapture(supervisor_kernel, lease.execution_id)
                guard._startup_capture_deferral = True
                try:
                    if guard.remaining(resample=True) <= 0:
                        raise _DeadlineExpired()
                finally:
                    guard._startup_capture_deferral = False
                guard.arm()
            ready = _receive_packet(worker_channel)
            if type(ready) is not dict or ready.get("kind") != "worker_ready":
                contained = _contain_tree(
                    os.getpid(), worker_pid, time.monotonic() + _CLEANUP_GRACE_SECONDS,
                    subreaper=subreaper,
                )
                send_parent({"kind": "handler_start_failed",
                                            "cleanup_confirmed": contained and subreaper,
                                            "pre_invocation_confirmed": True,
                                            "message": ready.get("message", "handler worker did not become ready")
                                                if type(ready) is dict else "handler worker did not become ready",
                                            "details": ready.get("details", {}) if type(ready) is dict else {}})
                return
            # Only the supervisor can attach containment or handoff evidence.
            send_parent({key: ready[key] for key in ("kind", "worker_pid", "observed_at") if key in ready})
            _send_packet(worker_channel, {"kind": "invoke"})
            stage = "handler_entry"
            packet = _receive_packet(worker_channel)
            if type(packet) is dict and packet.get("kind") == "worker_entered":
                guard.entered(packet)
                handler_entered = True
                entry_evidence = dict(packet)
                entry_fields = ("budget_envelope", "started_at", "worker_pid", "birth_identity",
                                "namespace", "birth_unknown_reason", "process_evidence", "entry_confirmed")
                send_parent({**{key: packet[key] for key in entry_fields if key in packet}, "kind": "handler_started",
                                            "deadline_monotonic": guard.deadline,
                                            "hard_deadline_monotonic": guard.hard_deadline})
                stage = "handler_execution"
                guard.arm()
                packet = _receive_packet(worker_channel)
            elif type(packet) is dict and packet.get("kind") == "worker_completed":
                # Entry can fail before granting the callable any authority.
                if type(packet.get("outcome_json")) is str:
                    business_outcome_json = packet["outcome_json"]
                    original_worker_outcome_json = business_outcome_json
                contained = _contain_tree(os.getpid(), worker_pid, guard.deadline, subreaper=subreaper)
                if not contained:
                    raise _DeadlineExpired()
                if business_outcome_json is not None:
                    outcome_handoff = retain_outcome(business_outcome_json)
                send_parent({"kind": "handler_entry_failed",
                                            "cleanup_confirmed": subreaper,
                                            "outcome_handoff": outcome_handoff,
                                            "outcome_json": packet.get("outcome_json")})
                return
            if (packet is None or type(packet) is not dict or
                    packet.get("kind") not in {"worker_returned", "worker_completed"} or
                    type(packet.get("outcome_json")) is not str):
                # No remaining callable can earn a successful result. Prove
                # physical containment before trying any clock publication;
                # a killed worker may leave an unresolved sampling marker.
                signal.setitimer(signal.ITIMER_REAL, 0.0)
                contained = _contain_tree(os.getpid(), worker_pid,
                    time.monotonic() + _CLEANUP_GRACE_SECONDS, subreaper=subreaper)
                send_parent({"kind": "handler_failed", "cleanup_confirmed": contained and subreaper,
                    "code": "handler_process_exit",
                    "control_error": True,
                    "message": ("handler process exited before reporting an outcome" if packet is None
                        else str(packet.get("message", "handler worker failed internally"))
                        if type(packet) is dict else "handler worker failed internally"),
                    "details": packet.get("details", {}) if type(packet) is dict else {}})
                return
            descendants_contained = None
            if (type(packet) is dict and packet.get("kind") == "worker_returned"
                    and type(packet.get("outcome_json")) is str):
                # Keep the packet in memory before deadline validation. The
                # work timer must not include a journal handoff after return.
                business_outcome_json = packet["outcome_json"]
                original_worker_outcome_json = business_outcome_json
                completed = packet.get("completed_monotonic")
                work_deadline_evidence = guard.deadline
                completion_evidence = completed if type(completed) in (int, float) and math.isfinite(completed) else None
                if completion_evidence is None or completed >= guard.deadline:
                    raise _DeadlineExpired()
                # Revocation of descendant authority is cleanup, not success
                # admission. Do it before potentially waiting for another
                # process to publish its protected budget-clock sample.
                descendants_contained = _stop_flush_descendants(os.getpid(), worker_pid)
            if guard.remaining(resample=True) <= 0:
                raise _DeadlineExpired()
            if type(packet) is dict and packet.get("kind") == "worker_returned":
                completed = packet.get("completed_monotonic")
                work_deadline_evidence = guard.deadline
                completion_evidence = completed if type(completed) in (int, float) and math.isfinite(completed) else None
                if (type(completed) not in {int, float} or not math.isfinite(completed)
                        or completed >= guard.deadline or type(packet.get("outcome_json")) is not str):
                    raise _DeadlineExpired()
                business_outcome_json = packet["outcome_json"]
            guard.begin_cleanup()
            stage = "worker_finalization"
            deadline = guard.deadline
            if type(packet) is dict and packet.get("kind") == "worker_returned":
                send_parent({"kind": "handler_returned"})
                # The worker's bounded final telemetry flush can continue,
                # while its detached descendants lose execution authority as
                # soon as the callable has returned. The final containment
                # below still proves the complete tree has been reaped.
                while True:
                    if parent is not None and wait_connections([parent.sentinel], 0):
                        raise _RuntimeOwnerExited("runtime owner exited")
                    if not descendants_contained:
                        original = json.loads(business_outcome_json)
                        original["telemetry_flush"] = {"state": "unknown",
                            "reason": "lifetime-safe descendant containment is unavailable"}
                        business_outcome_json = json.dumps(original, allow_nan=False)
                        packet = None
                        break
                    if worker_channel.poll(0):
                        packet = _receive_packet(worker_channel)
                        break
                    try:
                        if guard.remaining(resample=True,
                                stop_retry=lambda: worker_channel.poll(0)) <= 0:
                            raise _DeadlineExpired()
                    except BudgetClockUnknownError as error:
                        if not _transient_capture_error(error):
                            raise
                        if not worker_channel.poll(0):
                            raise
                        packet = _receive_packet(worker_channel)
                        break
                    if worker_channel.poll(.01):
                        packet = _receive_packet(worker_channel)
                        break
                    descendants_contained = _stop_flush_descendants(os.getpid(), worker_pid)
                # Flush/storage-close failures cannot replace a serialized
                # outcome already observed within the work deadline.
                original = json.loads(business_outcome_json)
                if type(packet) is dict and packet.get("kind") == "worker_completed":
                    try:
                        final = json.loads(packet["outcome_json"])
                        if type(final.get("telemetry_flush")) is dict:
                            original["telemetry_flush"] = final["telemetry_flush"]
                    except (KeyError, ValueError, AttributeError):
                        original["telemetry_flush"] = {"state": "unknown", "reason": "worker final flush receipt is invalid"}
                elif "telemetry_flush" not in original:
                    original["telemetry_flush"] = {"state": "unknown", "reason": "worker final flush receipt is unavailable"}
                packet = {"kind": "worker_completed", "outcome_json": json.dumps(original, allow_nan=False)}
            if packet is None:
                contained = _contain_tree(os.getpid(), worker_pid, deadline, subreaper=subreaper)
                if not contained:
                    raise _DeadlineExpired()
                containment_evidence = time.monotonic()
                worker_tree_state = 'confirmed' if subreaper else 'unknown'
                final_outcome_evidence = business_outcome_json
                bundled_cleanup = None
                if original_worker_outcome_json is not None and outcome_handoff is None:
                    if subreaper and worker_pid is not None:
                        outcome_handoff, bundled_cleanup = retain_outcome_and_containment(original_worker_outcome_json)
                    else:
                        outcome_handoff = retain_outcome(original_worker_outcome_json)
                send_parent(
                    {
                        "kind": "handler_failed",
                        "cleanup_confirmed": subreaper,
                        "code": "handler_process_exit",
                        "control_error": True,
                        "message": "handler process exited before reporting an outcome",
                        "outcome_handoff": outcome_handoff,
                    },
                    cleanup_handoff=bundled_cleanup,
                )
                return
            if (
                packet.get("kind") != "worker_completed"
                or type(packet.get("outcome_json")) is not str
            ):
                contained = _contain_tree(os.getpid(), worker_pid, deadline, subreaper=subreaper)
                if not contained:
                    raise _DeadlineExpired()
                send_parent(
                    {
                        "kind": "handler_failed",
                        "cleanup_confirmed": subreaper,
                        "code": "handler_process_exit",
                        "control_error": True,
                        "message": str(
                            packet.get("message", "handler worker failed internally")
                        ),
                        "details": packet.get("details", {}),
                    },
                )
                return
            if not _contain_tree(os.getpid(), worker_pid, deadline, subreaper=subreaper):
                raise _DeadlineExpired()
            contained_at = time.monotonic()
            if contained_at >= deadline:
                raise _DeadlineExpired()
            containment_evidence = contained_at
            worker_tree_state = 'confirmed' if subreaper else 'unknown'
            if handler_entered and completion_evidence is not None and work_deadline_evidence is not None:
                worker_return_state = 'timely'
            final_outcome_evidence = packet['outcome_json']
            # Deliver the already-contained result before a journal wait can
            # consume the remaining hard deadline. The parent retains this
            # evidence while the supervisor attempts its durable handoff.
            deferred_handoff = {'state': 'unknown', 'reason': 'journal_handoff_pending'}
            if original_worker_outcome_json is not None:
                try:
                    if len(original_worker_outcome_json.encode('utf-8')) <= 128 * 1024:
                        deferred_handoff['outcome_json'] = original_worker_outcome_json
                except UnicodeEncodeError:
                    pass
            send_parent({'kind': 'handler_contained', 'cleanup_confirmed': subreaper,
                         'contained_monotonic': contained_at, 'outcome_json': packet['outcome_json'],
                         'outcome_handoff': deferred_handoff})
            stage = 'outcome_handoff'
            bundled_cleanup = None
            if original_worker_outcome_json is not None and outcome_handoff is None:
                if subreaper and worker_pid is not None:
                    outcome_handoff, bundled_cleanup = retain_outcome_and_containment(original_worker_outcome_json)
                else:
                    outcome_handoff = retain_outcome(original_worker_outcome_json)
            send_parent(
                {
                    "kind": "handler_completed",
                    "cleanup_confirmed": subreaper,
                    "contained_monotonic": contained_at,
                    "outcome_json": packet["outcome_json"],
                    "outcome_handoff": outcome_handoff,
                },
                cleanup_handoff=bundled_cleanup,
            )
        except _DeadlineExpired:
            signal.setitimer(signal.ITIMER_REAL, 0.0)
            # Collect only packets already written by the original worker.
            # Expiry grants no wait or additional invocation time. A readable
            # frame prefix alone must not stall the subreaper past its cutoff.
            worker_channel.ready_only = True
            for _ in range(4):
                if not worker_channel.poll(0):
                    break
                try:
                    available = _receive_packet(worker_channel)
                except _IncompleteWorkerFrame:
                    break
                if (type(available) is dict and available.get("kind") in
                        {"worker_returned", "worker_completed"}
                        and type(available.get("outcome_json")) is str):
                    if business_outcome_json is None:
                        business_outcome_json = available["outcome_json"]
                        original_worker_outcome_json = business_outcome_json
            expired_budget = guard.snapshot()
            work_budget_expired = (expired_budget is not None and
                expired_budget.view(sample=expired_budget.checkpoint).remaining_work_seconds == 0)
            contained = _contain_tree(
                os.getpid(), worker_pid, time.monotonic() + _CLEANUP_GRACE_SECONDS,
                subreaper=subreaper,
            )
            if contained:
                containment_evidence = time.monotonic()
                worker_tree_state = 'confirmed' if subreaper else 'unknown'
            bundled_cleanup = None
            if original_worker_outcome_json is not None and outcome_handoff is None:
                if contained and subreaper and worker_pid is not None:
                    outcome_handoff, bundled_cleanup = retain_outcome_and_containment(original_worker_outcome_json)
                else:
                    outcome_handoff = (retain_outcome(original_worker_outcome_json) if contained else
                        {'state': 'unknown', 'reason': 'containment_unconfirmed'})
            send_parent({"kind": "handler_timed_out", "cleanup_confirmed": contained and subreaper,
                                       "timeout_phase": stage,
                                       "work_budget_expired": work_budget_expired,
                                       "business_outcome_json": business_outcome_json,
                                       "outcome_handoff": outcome_handoff,
                                       "budget_capture_error": None if guard.capture_error is None else
                                           _control_error_details(guard.capture_error.__cause__ or guard.capture_error)},
                                       cleanup_handoff=bundled_cleanup)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0.0)
            if previous_alarm is not None:
                signal.signal(signal.SIGALRM, previous_alarm)
    except BaseException as exc:
        contained = worker_pid is None
        if worker_pid is not None:
            contained = _contain_tree(
                os.getpid(), worker_pid, time.monotonic() + _CLEANUP_GRACE_SECONDS,
                subreaper=subreaper,
            )
            if contained:
                containment_evidence = time.monotonic()
                worker_tree_state = 'confirmed' if subreaper else 'unknown'
        cleanup_handoff = None
        if (contained and subreaper and worker_pid is not None and original_worker_outcome_json is not None
                and isinstance(exc, (_RuntimeOwnerExited, BrokenPipeError))):
            cleanup_handoff = record_containment()
        if original_worker_outcome_json is not None and outcome_handoff is None:
            outcome_handoff = (retain_outcome(original_worker_outcome_json) if contained else
                {'state': 'unknown', 'reason': 'containment_unconfirmed'})
        try:
            details = _bootstrap_diagnostic(exc, stage)
            send_parent(
                {
                    "kind": "handler_failed" if handler_entered else "handler_start_failed",
                    "cleanup_confirmed": contained and subreaper,
                    "message": details["message"],
                    "details": details,
                    "code": "budget_clock_unknown" if isinstance(exc, BudgetClockUnknownError)
                        else "handler_process_start_failure",
                    "control_error": isinstance(exc, BudgetClockUnknownError),
                    "business_outcome_json": business_outcome_json,
                    "outcome_handoff": outcome_handoff,
                }, cleanup_handoff=cleanup_handoff,
            )
        except BaseException:
            pass
    finally:
        try:
            if supervisor_kernel is not None:
                try:
                    supervisor_kernel.close()
                except Exception as exc:
                    # Closing the connection may legitimately refuse while a
                    # sampling owner remains unresolved. Preserve that fact;
                    # process exit owns the remaining physical resources.
                    owner = None if guard is None else guard.capture_budget
                    _send_packet(parent_sender, {"kind": "supervisor_cleanup_failed",
                        "error": _supervisor_close_diagnostic(supervisor_kernel, owner,
                                                              sent_completion_checkpoint, exc)})
        finally:
            try:
                if worker_channel is not None:
                    worker_channel.close()
            finally:
                parent_sender.close()


def _kill_supervisor(
    process: multiprocessing.Process,
    *,
    wait_for_receipt: bool = False,
    receipt_grace_seconds: float = _CLEANUP_GRACE_SECONDS,
    on_poll: Optional[Callable[[], None]] = None,
) -> bool:
    # Keep the Linux subreaper alive while its worker is being killed.  A
    # worker can be inside clone/exec when cancellation arrives; killing the
    # supervisor immediately would let a just-created, detached descendant be
    # reparented outside the containment tree.
    began = time.monotonic()
    descendant_until = began + _CLEANUP_GRACE_SECONDS
    receipt_until = began + (
        max(_CLEANUP_GRACE_SECONDS, receipt_grace_seconds)
        if wait_for_receipt
        else _CLEANUP_GRACE_SECONDS
    )
    quiet_since: Optional[float] = None
    while process.is_alive():
        if on_poll is not None:
            on_poll()
        _kill_descendants(process.pid)
        descendants = _descendant_process_ids(process.pid)
        now = time.monotonic()
        if not descendants:
            if quiet_since is None:
                quiet_since = now
            elif not wait_for_receipt and now - quiet_since >= _TREE_QUIET_SECONDS:
                break
            if now >= receipt_until:
                break
        else:
            quiet_since = None
            if now >= descendant_until:
                break
        process.join(0.002)
    if on_poll is not None:
        on_poll()
    # is_alive() can reap the supervisor. Its numeric PID is no longer an
    # identity after that point and must not be used to look up or kill a group.
    if not process.is_alive():
        process.join()
        return True
    try:
        process_group = os.getpgid(process.pid)
    except (OSError, TypeError):
        process_group = None
    try:
        if process_group == process.pid:
            _kill_group(process_group)
        if process.is_alive():
            process.kill()
    except (OSError, AttributeError):
        pass
    process.join(max(_CLEANUP_GRACE_SECONDS, 5.0))
    return not process.is_alive()


class ProcessSupervisorHandle:
    """Thread-safe revocation handle owned by one runtime invocation."""

    def __init__(self, process: multiprocessing.Process) -> None:
        self._process = process
        self._lock = threading.RLock()
        self._revocation_reason: Optional[str] = None

    @property
    def revocation_reason(self) -> Optional[str]:
        with self._lock:
            return self._revocation_reason

    def revoke(self, reason: str) -> bool:
        with self._lock:
            if self._revocation_reason is None:
                self._revocation_reason = reason
            # The same one-second grace also belongs to the supervisor's
            # explicit containment packet and bounded finish-only ACK.
            return _kill_supervisor(self._process, wait_for_receipt=True)

    def terminate(
        self,
        *,
        wait_for_receipt: bool = False,
        receipt_grace_seconds: float = _CLEANUP_GRACE_SECONDS,
        on_poll: Optional[Callable[[], None]] = None,
    ) -> bool:
        with self._lock:
            return _kill_supervisor(
                self._process,
                wait_for_receipt=wait_for_receipt,
                receipt_grace_seconds=receipt_grace_seconds,
                on_poll=on_poll,
            )


def invoke_process_handler(
    *,
    db_path: str,
    handler: Handler,
    command: ExecutionCommandV2,
    lease: ExecutionLease,
    now: Any,
    start_timeout: float,
    on_started: Optional[Callable[[ProcessSupervisorHandle], bool]] = None,
    on_finished: Optional[Callable[[ProcessSupervisorHandle], None]] = None,
    on_cleanup_confirmed: Optional[Callable[[], None]] = None,
    durability: str = "full",
    budget_envelope: BudgetEnvelope | None = None,
    service_spec: dict | None = None,
    on_entered: Optional[Callable[[dict[str, Any]], None]] = None,
    on_phase: Optional[Callable[[str, dict[str, Any]], None]] = None,
    capture_budget: Any = None,
    authority_verifier: Any = None,
    worker_credential: Any = None,
    settlement_binding: dict | None = None,
    admitted_startup_deadline: float | None = None,
) -> dict[str, Any]:
    """Run a handler behind an independently timed and reaping supervisor."""

    tracker = _BudgetTracker(budget_envelope, now, capture_budget,
        guarded=bool((service_spec or {}).get("guard_budget")),
        already_admitted=admitted_startup_deadline is not None)
    cleanup_allowed = True
    terminal = None
    supervisor_cleanup_error = None

    def publish(outcome, envelope, entry=None, *, owner_retry_until=None):
        timeout = .1 if cleanup_allowed else 0.
        if owner_retry_until is not None:
            timeout = min(timeout, max(0., owner_retry_until - time.monotonic()))
        published, checkpoint = _finish_budget_capture(
            capture_budget, envelope, timeout_seconds=timeout)
        initial_checkpoint = checkpoint
        # A contained worker has already returned. Brief owner contention in
        # the parent must not discard the only live reference to its checkpoint.
        # Retry only finish-only admission, never a sampling operation.
        while (owner_retry_until is not None
               and checkpoint.get("reason") == "owner_admission_busy"):
            remaining = owner_retry_until - time.monotonic()
            if remaining <= 0:
                break
            published, checkpoint = _finish_budget_capture(
                capture_budget, envelope, timeout_seconds=min(.1, remaining))
        if checkpoint is not initial_checkpoint:
            _observe_phase(on_phase, 'parent_checkpoint_owner_rechecked',
                {'initial': initial_checkpoint, 'latest_state': checkpoint.get('state')})
        if owner_retry_until is not None:
            checkpoint = _retain_busy_parent_checkpoint(capture_budget, tracker.capture_error, checkpoint, lease)
        if (outcome.get("budget_capture_error") is not None
                and _confirmed_transient_capture_error(capture_budget, tracker.capture_error, checkpoint)):
            outcome = {**outcome, "budget_capture_diagnostic": outcome["budget_capture_error"]}
            outcome.pop("budget_capture_error", None)
        supervisor_checkpoint = terminal.get("budget_checkpoint") if type(terminal) is dict else None
        capture_error = terminal.get("budget_capture_error") if type(terminal) is dict else None
        capture_errors = {}
        if outcome.get("budget_capture_error") is not None:
            capture_errors["parent"] = outcome["budget_capture_error"]
        if checkpoint.get("state") == "unknown":
            capture_errors["parent_checkpoint"] = checkpoint
        if capture_error is not None:
            capture_errors["supervisor"] = capture_error
        if type(supervisor_checkpoint) is dict and supervisor_checkpoint.get("state") == "unknown":
            capture_errors["supervisor_checkpoint"] = supervisor_checkpoint
        if supervisor_cleanup_error is not None:
            capture_errors["supervisor_cleanup"] = supervisor_cleanup_error
        if checkpoint.get("token") is not None or supervisor_checkpoint is not None or capture_errors:
            outcome = {**outcome,
                "budget_checkpoint": {"parent": checkpoint, "supervisor": supervisor_checkpoint},
                **({"budget_capture_error": capture_errors} if capture_errors else {})}
        return _budget_outcome(outcome, published, entry)
    try:
        target_deadline = time.monotonic() + start_timeout
        if admitted_startup_deadline is not None:
            target_deadline = min(target_deadline, admitted_startup_deadline)
        startup_deadline = tracker.bound(target_deadline)
    except BudgetClockUnknownError as exc:
        _observe_phase(on_phase, 'supervisor_not_invoked', {'source': 'runtime_pre_spawn'})
        return publish({"kind": "error", "code": "budget_clock_unknown", "message": str(exc),
                                "control_error": True, "retryable": False, "effect_ids": [],
                                "details": _control_error_details(exc.__cause__ or exc)}, tracker.envelope)
    if startup_deadline <= time.monotonic():
        _observe_phase(on_phase, 'supervisor_not_invoked', {'source': 'runtime_pre_spawn'})
        return publish({"kind": "timeout", "phase": "admission", "effect_ids": []}, tracker.envelope)

    # ``spawn`` avoids forking the potentially multi-threaded caller.  The
    # freshly started, single-threaded supervisor may then safely fork its
    # private handler worker for subreaper containment.
    process_context = multiprocessing.get_context("spawn")
    receiver, sender = process_context.Pipe(duplex=False)
    process = process_context.Process(
        target=_supervisor_entry,
        args=(db_path, _SerializedHandler(handler), command, lease, now, sender, durability,
              tracker.envelope, {**(service_spec or {}), '_entry_startup_deadline': startup_deadline}, startup_deadline,
              _SerializedHandler((authority_verifier, worker_credential))
                  if authority_verifier is not None or worker_credential is not None else None, None,
              settlement_binding),
        daemon=False,
    )
    handle = ProcessSupervisorHandle(process)
    registered = False
    try:
        process.start()
        cleanup_allowed = False
    except BaseException as exc:
        receiver.close()
        sender.close()
        if (authority_verifier is not None or worker_credential is not None) and isinstance(exc, Exception):
            # Spawn serialization errors can contain host credential material.
            raise RuntimeError("protected worker spawn failed") from None
        raise
    sender.close()
    if on_started is not None:
        try:
            registered = bool(on_started(handle))
        except BaseException:
            reaped = handle.terminate()
            if reaped and on_finished is not None:
                on_finished(handle)
            receiver.close()
            raise
        if not registered:
            handle.revoke("runtime_closed")
    started = False
    entry: dict[str, Any] | None = None
    deadline: float | None = None
    hard_deadline: float | None = None
    terminal: Optional[dict[str, Any]] = None
    cleanup_fact: Optional[dict[str, Any]] = None
    contained_result: Optional[dict[str, Any]] = None
    startup_wait_expired = False
    admission_work_expired = False
    work_wait_expired = False
    handoff_reported = False
    cleanup_handoff_reported = False
    def report_handoff(packet):
        nonlocal handoff_reported, cleanup_handoff_reported, supervisor_cleanup_error
        if type(packet) is not dict:
            return
        if packet.get('kind') == 'supervisor_cleanup_failed' and type(packet.get('error')) is dict:
            supervisor_cleanup_error = packet['error']
            _observe_phase(on_phase, 'supervisor_cleanup_failed', supervisor_cleanup_error)
        handoff = packet.get('outcome_handoff')
        if not handoff_reported and type(handoff) is dict and handoff.get('state') == 'unknown':
            _observe_phase(on_phase, 'supervisor_outcome_observed', {
                'source': 'posix_supervisor_worker_packet', **handoff})
            handoff_reported = True
        cleanup = packet.get('worker_tree_cleanup_handoff')
        if not cleanup_handoff_reported and type(cleanup) is dict and cleanup.get('state') == 'unknown':
            _observe_phase(on_phase, 'worker_tree_cleanup_handoff_failed', {
                'source': 'posix_supervisor_containment', 'cleanup': 'confirmed', **cleanup})
            cleanup_handoff_reported = True
    try:
        first, startup_deadline = _wait_packet(receiver, startup_deadline, tracker)
        if type(first) is dict and first.get("kind") == "worker_ready":
            _observe_phase(on_phase, "worker_ready", {key: value for key, value in first.items() if key != "kind"})
            first, startup_deadline = _wait_packet(receiver, startup_deadline, tracker)
        if (type(first) is dict and first.get("kind") == "handler_start_failed"
                and type(first.get("details")) is dict and first["details"].get("exception_type")):
            _observe_phase(on_phase, "worker_bootstrap_failed", first["details"])
        started = (
            type(first) is dict
            and first.get("kind") == "handler_started"
            and type(first.get("deadline_monotonic")) in {int, float}
            and math.isfinite(float(first["deadline_monotonic"]))
        )
        if started:
            assert first is not None
            deadline = float(first["deadline_monotonic"])
            entry = first
            hard_deadline = float(first.get("hard_deadline_monotonic", deadline))
            tracker.entered(BudgetEnvelope.from_dict(first["budget_envelope"]))
            if on_entered is not None:
                try:
                    on_entered(first)
                except BaseException:
                    pass
        if deadline is not None:
            terminal, deadline = _wait_packet(receiver, deadline, tracker)
            work_wait_expired = terminal is None and time.monotonic() >= deadline
            if type(terminal) is dict and terminal.get("kind") == "handler_returned":
                report_handoff(terminal)
                assert hard_deadline is not None
                terminal, deadline = _wait_packet(receiver, hard_deadline, tracker, hard=True)
                if type(terminal) is dict and terminal.get('kind') == 'handler_contained':
                    contained_result = terminal
                    terminal, deadline = _wait_packet(receiver, hard_deadline, tracker, hard=True)
                    if (terminal is None or
                            (type(terminal) is dict and terminal.get('kind') == 'handler_timed_out'
                             and terminal.get('timeout_phase') == 'outcome_handoff')):
                        terminal = {**contained_result, 'kind': 'handler_completed'}
            if terminal is None and receiver.poll(_CLEANUP_GRACE_SECONDS):
                # The business deadline has elapsed, so a successful outcome
                # can no longer be accepted.  The supervisor still gets a
                # bounded interval to contain and reap detached descendants
                # before the parent tears it down.
                terminal = _receive_packet(receiver)
        elif type(first) is dict and first.get("kind") != "handler_started":
            terminal = first
        elif first is None and time.monotonic() >= startup_deadline:
            startup_wait_expired = True
            observed = tracker.envelope
            admission_work_expired = (observed is not None and
                observed.view(sample=observed.checkpoint).remaining_work_seconds == 0)
            # The original admission bound also owns deserialization and the
            # entry handshake. Give its supervisor only bounded containment
            # time, as for expiry after entry; never grant business time.
            if receiver.poll(_CLEANUP_GRACE_SECONDS):
                terminal = _receive_packet(receiver)
        report_handoff(terminal)
        observed_at = time.monotonic()
    except BudgetClockUnknownError as exc:
        # The supervisor may still be holding the only durable-handoff
        # attempt. Preserve the bounded packet already delivered to this
        # parent before terminating it, without hiding the clock failure.
        if contained_result is not None:
            report_handoff(contained_result)
        terminal = {"kind": "handler_failed", "code": "budget_clock_unknown", "message": str(exc),
                    "control_error": True, "details": _control_error_details(exc.__cause__ or exc)}
        observed_at = time.monotonic()
    finally:
        # A clock publication failure can bypass the normal deadline packet
        # wait. Revoke descendants immediately, but leave the subreaper its
        # bounded opportunity to report actual containment before killing it.
        need_timeout_receipt = (work_wait_expired or startup_wait_expired) and terminal is None
        drained_packets: list[Any] = []

        def _drain_ready_packets() -> None:
            while len(drained_packets) < 4 and receiver.poll(0):
                drained_packets.append(_receive_packet(receiver))

        reaped = handle.terminate(
            wait_for_receipt=(
                need_timeout_receipt
                or tracker.capture_error is not None
                or type(terminal) is dict and terminal.get('cleanup_confirmed') is True
            ),
            receipt_grace_seconds=(2.5 if need_timeout_receipt else _CLEANUP_GRACE_SECONDS),
            on_poll=_drain_ready_packets,
        )
        # Containment may have produced the original packet while the
        # guarded clock write failed. Preserve ready terminal facts once.
        recover_acceptance = (tracker.capture_error is not None and
                              _transient_capture_error(tracker.capture_error))
        _drain_ready_packets()
        for available in drained_packets:
            report_handoff(available)
            if (recover_acceptance and type(available) is dict
                    and available.get("kind") == "handler_started"
                    and type(available.get("deadline_monotonic")) in {int, float}
                    and math.isfinite(available["deadline_monotonic"])):
                started, entry = True, available
                deadline = float(available["deadline_monotonic"])
                hard_deadline = float(available.get("hard_deadline_monotonic", deadline))
                tracker.entered(BudgetEnvelope.from_dict(available["budget_envelope"]))
            if (type(available) is dict and available.get("cleanup_confirmed") is True
                    and available.get("kind") in ("handler_contained", "handler_completed", "handler_entry_failed",
                        "handler_timed_out", "handler_failed", "handler_start_failed")):
                cleanup_fact = available
            if (recover_acceptance and type(available) is dict
                    and available.get("kind") in (
                    "handler_completed", "handler_entry_failed", "handler_timed_out",
                    "handler_failed", "handler_start_failed")):
                terminal = available
            elif (need_timeout_receipt and terminal is None
                    and type(available) is dict
                    and available.get("kind") == "handler_timed_out"):
                terminal = available
        receiver.close()
        if reaped and on_finished is not None:
            on_finished(handle)
    if not reaped:
        raise RuntimeError("handler supervisor could not be terminated")
    cleanup_allowed = (type(terminal) is dict and terminal.get("cleanup_confirmed") is True
        or cleanup_fact is not None and cleanup_fact.get("cleanup_confirmed") is True
        or contained_result is not None and contained_result.get("cleanup_confirmed") is True)

    # The explicit containment packet plus supervisor reap establishes this
    # fact independently of optional observation and budget publication.
    if cleanup_allowed and on_cleanup_confirmed is not None:
        on_cleanup_confirmed()

    # The supervisor may exit before its bounded journal write completes, or
    # that write may fail. Retain its explicit post-containment packet through
    # the parent's lifecycle outbox as well. This happens after the business
    # deadline and supervisor reap; a missing packet never implies containment.
    _report_worker_tree_cleanup(on_phase, terminal, cleanup_fact, contained_result)

    budget_envelope = tracker.envelope
    observed_budget = terminal.get("observed_budget_envelope") if type(terminal) is dict else None
    if type(observed_budget) is dict:
        observed = BudgetEnvelope.from_dict(observed_budget)
        budget_envelope = observed if budget_envelope is None else _merge_budget_floor(budget_envelope, observed)

    revocation_reason = handle.revocation_reason
    if revocation_reason is not None:
        return publish({
            "kind": "authority_revoked",
            "reason": revocation_reason,
            "effect_ids": [],
        }, budget_envelope, entry)

    if (
        started and not work_wait_expired
        and type(terminal) is dict
        and terminal.get("kind") == "handler_completed"
        and type(terminal.get("contained_monotonic")) in {int, float}
        and type(terminal.get("outcome_json")) is str
        and math.isfinite(float(terminal["contained_monotonic"]))
        and hard_deadline is not None
        and float(terminal["contained_monotonic"]) < hard_deadline
    ):
        try:
            outcome = json.loads(terminal["outcome_json"])
        except (TypeError, ValueError):
            outcome = None
        if type(outcome) is dict:
            original_capture_error = outcome.get("budget_capture_error")
            if tracker.capture_error is not None:
                outcome["budget_capture_error"] = {"state": "unknown", "error":
                    _control_error_details(tracker.capture_error.__cause__ or tracker.capture_error)}
            owner_retry_until = (min(hard_deadline, time.monotonic() + _CLEANUP_GRACE_SECONDS)
                                 if cleanup_allowed and outcome.get("completion_time_known") is True else None)
            published = publish(outcome, budget_envelope, entry, owner_retry_until=owner_retry_until)
            if (published.get('kind') in ('ok', 'error') and not published.get('control_error')
                    and published.get('budget_capture_error') is None):
                _observe_phase(on_phase, 'supervisor_result_accepted', {})
            else:
                checkpoints = published.get("budget_checkpoint") or {}
                errors = published.get("budget_capture_error") or {}
                if (original_capture_error is None and published.get("kind") in ("ok", "error")
                        and not published.get("control_error") and type(checkpoints) is dict
                        and type(errors) is dict
                        and ((set(errors) <= {"parent", "parent_checkpoint"}
                              and (_recoverable_captured_checkpoint(capture_budget, tracker.capture_error,
                                                                    checkpoints.get("parent"))
                                   or (tracker.capture_error is None and type(checkpoints.get("parent")) is dict
                                       and checkpoints["parent"].get("reason") == "owner_admission_busy"
                                       and type(checkpoints["parent"].get("token")) is str
                                       and checkpoints["parent"].get("captured_envelope") is None)))
                             or _recoverable_supervisor_checkpoint(capture_budget, tracker.capture_error,
                                                                   checkpoints, errors))):
                    _observe_phase(on_phase, 'supervisor_result_captured_pending_checkpoint', {})
            return published
    if (
        (type(terminal) is dict and terminal.get("kind") == "handler_timed_out")
        or (started and deadline is not None and observed_at >= deadline)
        or startup_wait_expired
    ):
        original = None
        serialized = None if type(terminal) is not dict else terminal.get("business_outcome_json")
        if serialized is None and (startup_wait_expired or work_wait_expired) and type(terminal) is dict:
            serialized = terminal.get("outcome_json")
        if type(serialized) is str:
            try:
                original = json.loads(serialized)
            except ValueError:
                pass
        outcome = {"kind": "timeout", "phase": "execution" if started else "admission",
            "effect_ids": [] if type(original) is not dict else original.get("effect_ids", [])}
        work_budget_expired = (admission_work_expired if startup_wait_expired else
            type(terminal) is dict and terminal.get("work_budget_expired") is True)
        if not started and not work_budget_expired:
            # The internal startup guard does not establish a spent business
            # cutoff. Preserve its existing failure class; inherited work
            # expiry is the distinct authoritative timeout case.
            outcome.update(kind="error", code="handler_process_start_failure",
                message="handler startup window elapsed before invocation", retryable=False)
            outcome["details"] = {"phase": "admission", "startup_window_elapsed": True}
        if startup_wait_expired:
            outcome["details"] = {**outcome.get("details", {}), "supervisor_exitcode": process.exitcode}
            if type(terminal) is dict and terminal.get("kind") in {"handler_failed", "handler_start_failed"}:
                outcome["details"]["startup_failure"] = {key: terminal[key] for key in
                    ("kind", "code", "message", "details") if key in terminal}
        if type(original) is dict:
            outcome["details"] = {**outcome.get("details", {}), "business_outcome": original}
        parent_error = tracker.capture_error
        if parent_error is not None:
            outcome["budget_capture_error"] = {"state": "unknown",
                "error": _control_error_details(parent_error.__cause__ or parent_error)}
        published = publish(outcome, budget_envelope, entry)
        errors = published.get("budget_capture_error")
        checkpoints = published.get("budget_checkpoint") or {}
        if (parent_error is not None and _unsampled_guard_refusal(parent_error)
                and errors is not None and set(errors) == {"parent"}
                and all((checkpoints.get(owner) or {}).get("state") == "confirmed"
                        for owner in ("parent", "supervisor"))):
            published["budget_capture_diagnostic"] = errors["parent"]
            del published["budget_capture_error"]
        if (started and type(terminal) is dict and terminal.get('kind') == 'handler_timed_out'
                and cleanup_allowed and published.get('kind') == 'timeout'
                and not published.get('control_error') and published.get('budget_capture_error') is None):
            _observe_phase(on_phase, 'supervisor_result_accepted', {})
        return published
    if type(terminal) is dict and terminal.get("kind") == "handler_entry_failed":
        if not started and cleanup_allowed:
            # The supervisor received worker_completed as its first entry
            # packet and contained the tree before sending this packet.
            # This live observation is separate from untrusted outcome data.
            _observe_phase(on_phase, 'supervisor_preentry_refusal_contained', {})
        try:
            outcome = json.loads(terminal["outcome_json"])
        except (KeyError, TypeError, ValueError):
            outcome = None
        if type(outcome) is dict:
            parent_error = tracker.capture_error
            if parent_error is not None:
                outcome["budget_capture_error"] = {"state": "unknown",
                    "error": _control_error_details(parent_error.__cause__ or parent_error)}
            published = publish(outcome, budget_envelope, entry)
            errors = published.get("budget_capture_error")
            checkpoints = published.get("budget_checkpoint") or {}
            if (parent_error is not None and _unsampled_guard_refusal(parent_error)
                    and errors is not None and set(errors) == {"parent"}
                    and all((checkpoints.get(owner) or {}).get("state") == "confirmed"
                            for owner in ("parent", "supervisor"))
                    and published.get("completion_time_known") is True):
                # Both observers finished and the worker serialized its
                # refusal. The parent's guard never sampled or owned a token.
                published["budget_capture_diagnostic"] = errors["parent"]
                del published["budget_capture_error"]
            if (not started and cleanup_allowed and published.get("kind") == "error"
                    and published.get("completion_time_known") is True
                    and not published.get("control_error") and published.get("budget_capture_error") is None):
                _observe_phase(on_phase, "supervisor_result_accepted", {})
            return published
    if (type(terminal) is dict and (terminal.get("kind") == "handler_failed"
            or (terminal.get("kind") == "handler_start_failed" and terminal.get("control_error")))):
        details = {**(terminal.get("details") or {}), "exitcode": process.exitcode}
        original = terminal.get("business_outcome_json")
        if type(original) is str:
            try:
                details["business_outcome"] = json.loads(original)
            except ValueError:
                pass
        return publish({
            "kind": "error",
            "code": str(terminal.get("code", "handler_process_exit")),
            "message": str(terminal.get("message", "handler process failed")),
            "retryable": False,
            "control_error": terminal.get("control_error", False),
            "details": details,
            "effect_ids": [],
        }, budget_envelope, entry)
    if started:
        return publish({
            "kind": "error",
            "code": "handler_process_exit",
            "message": f"handler supervisor exited with code {process.exitcode}",
            "retryable": False,
            "control_error": True,
            "details": {"exitcode": process.exitcode},
            "effect_ids": [],
        }, budget_envelope, entry)
    message = (
        str(terminal.get("message"))
        if type(terminal) is dict and terminal.get("message")
        else "handler supervisor did not reach invocation"
    )
    published = publish({
        "kind": "error",
        "code": "handler_process_start_failure",
        "message": message,
        "retryable": False,
        "details": {**(terminal.get("details") or {}), "exitcode": process.exitcode}
            if type(terminal) is dict else {"exitcode": process.exitcode},
        "effect_ids": [],
    }, budget_envelope, entry)
    if (type(terminal) is dict and terminal.get('kind') == 'handler_start_failed'
            and terminal.get('pre_invocation_confirmed') is True and cleanup_allowed
            and not published.get('control_error') and published.get('budget_capture_error') is None
            and tracker.capture_error is None):
        _observe_phase(on_phase, 'supervisor_result_accepted', {})
    return published
