"""Autonomous Kernel execution and durable application notification delivery."""

from __future__ import annotations

from dataclasses import dataclass, fields
import threading
import time
from typing import Callable
from uuid import uuid4
import weakref

from ..execution_kernel.host import (
    RuntimeHost,
    RuntimeHostHealth,
    StopPhase,
    StopReport,
)


@dataclass(frozen=True)
class OrchestratorHostHealth(RuntimeHostHealth):
    notification_alive: bool
    notification_deliveries: int
    notification_error_count: int
    last_notification_error: str | None


class OrchestratorHostTimeoutError(TimeoutError):
    """A bounded host stop expired; ``report`` describes observed progress."""

    def __init__(self, message: str, report: StopReport) -> None:
        super().__init__(message)
        self.report = report


@dataclass(frozen=True)
class _Report:
    dispatch_deliveries: int
    synchronized: tuple = ()


class _Transport:
    def __init__(self, orchestrator, wake_notifications, inbox=None, prune_inbox_sources=None):
        self.orchestrator = orchestrator
        self.wake_notifications = wake_notifications
        self.inbox = inbox
        self.prune_inbox_sources = prune_inbox_sources

    def idle_prune(self, *, min_age_seconds: float = 5.0, batch_limit: int = 256) -> int:
        prune = getattr(self.orchestrator, "prune_idle", None)
        if not callable(prune):
            return 0
        kwargs = {"min_age_seconds": min_age_seconds, "batch_limit": batch_limit, "inbox": self.inbox}
        if self.prune_inbox_sources is not None:
            kwargs["prune_inbox_sources"] = self.prune_inbox_sources
        return int(prune(**kwargs))

    def _idle_prune_status(self, *, min_age_seconds: float = 5.0, batch_limit: int = 256) -> tuple[int, bool]:
        prune_status = getattr(self.orchestrator, "_prune_idle_with_status", None)
        if callable(prune_status):
            kwargs = {
                "min_age_seconds": min_age_seconds,
                "batch_limit": batch_limit,
                "inbox": self.inbox,
            }
            if self.prune_inbox_sources is not None:
                kwargs["prune_inbox_sources"] = self.prune_inbox_sources
            total, all_clean = prune_status(**kwargs)
            return int(total), bool(all_clean)
        removed = self.idle_prune(min_age_seconds=min_age_seconds, batch_limit=batch_limit)
        return removed, removed == 0

    def pump(self, *, limit=100):
        resume = getattr(self.orchestrator, "resume_recoveries", None)
        if callable(resume):
            resume(limit=min(limit, 20))
        delivered = self.orchestrator.flush(limit=limit)
        collect = getattr(self.orchestrator, '_collect_synchronized', None)
        if callable(collect):
            with collect() as observations:
                self.orchestrator.sync()
            synchronized = tuple(observations)
        else:
            self.orchestrator.sync()
            synchronized = ()
        collection_ready = getattr(self.orchestrator, '_notification_collection_ready', None)
        if ((not callable(collection_ready) or collection_ready())
                and self.orchestrator.collect_notifications(limit=limit)):
            self.wake_notifications.set()
        return _Report(dispatch_deliveries=delivered, synchronized=synchronized)

    def _invoke_progress_hook_after_pump(self, hook, report):
        reuse = getattr(self.orchestrator, '_reuse_synchronized', None)
        if type(report) is not _Report or not callable(reuse):
            return hook()
        with reuse(report.synchronized):
            return hook()

    def sweep(self, *, limit=100):
        return self.pump(limit=limit)


class OrchestratorHost:
    """Own the Orchestrator's runtime and drive it until explicitly stopped.

    When supplied, the synchronous callback receives durable notification
    dictionaries on a separate daemon thread. It never runs on the coordinator
    or worker pool. With no callback, the host still runs execution, flush,
    synchronization, and notification collection, while leaving queued
    notifications durable for an application-managed consumer. Callback
    failures follow the Orchestrator's durable delivery retry policy; they do
    not make application decisions or retry executions.

    ``stop`` stops new delivery claims and drains the runtime, leaving unclaimed
    notifications durable for a subsequent host. Its default deadline is five
    seconds. Python cannot interrupt an arbitrary callback: a deadline expiry
    raises ``TimeoutError`` and the daemon thread may remain alive until the
    callback returns. Keep callback dependencies available until a later stop
    succeeds. The Orchestrator itself remains caller-owned.
    """

    def __init__(self, orchestrator, callback: Callable[[dict], object] | None = None, *,
                 notification_interval: float = 0.05,
                 notification_lease_seconds: float = 30.0,
                 notification_retry_delay: float = 1.0,
                 notification_owner: str | None = None,
                 inbox=None,
                 prune_inbox_sources: tuple[str, ...] | None = None,
                 **runtime_options):
        runtime = getattr(orchestrator, "runtime", None)
        if runtime is None:
            raise ValueError("OrchestratorHost requires an Orchestrator runtime")
        if getattr(runtime, "kernel", None) is not getattr(orchestrator, "kernel", None):
            raise ValueError("runtime and orchestrator must share the Kernel")
        if callback is not None and not callable(callback):
            raise TypeError("callback must be callable or None")
        for name in ("flush", "sync", "collect_notifications", "deliver_notifications"):
            if not callable(getattr(orchestrator, name, None)):
                raise TypeError(f"orchestrator must provide {name}")
        self.notification_interval = RuntimeHost._positive_number(
            notification_interval, "notification_interval")
        self.notification_lease_seconds = RuntimeHost._positive_number(
            notification_lease_seconds, "notification_lease_seconds")
        self.notification_retry_delay = RuntimeHost._positive_number(
            notification_retry_delay, "notification_retry_delay")
        if notification_owner is not None and (
                not isinstance(notification_owner, str) or not notification_owner.strip()):
            raise ValueError("notification_owner must be a nonempty string")
        self.notification_owner = notification_owner or f"orchestrator-host-{uuid4().hex}"
        self.orchestrator = orchestrator
        self.callback = callback
        self.runtime = runtime
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._stop_requested = False
        self._wake_event = threading.Event()
        self._thread = None
        self._startup_owner = None
        self._startup_outcome = None
        self._startup_poll = threading.Event()
        self._notification_entered = False
        self._notification_start_returned = False
        self._deliveries = 0
        self._error_count = 0
        self._last_error = None
        self._stop_started_at = None
        self._stop_finished_at = None
        self._stop_timeout = None
        self._stop_status = "not_started"
        self._notification_phase = {
            "status": "not_started",
            "started_at": None,
            "finished_at": None,
            "error_type": None,
            "error_message": None,
        }
        self.runtime_host = RuntimeHost(
            runtime,
            _Transport(
                orchestrator,
                self._wake_event,
                inbox=inbox,
                prune_inbox_sources=prune_inbox_sources,
            ),
            **runtime_options,
        )
        mark_dirty = getattr(self.runtime_host, "_mark_idle_prune_dirty", None)
        if callable(mark_dirty):
            hook = weakref.WeakMethod(mark_dirty)
            reg_orch = getattr(orchestrator, "_register_idle_prune_hook", None)
            if callable(reg_orch):
                reg_orch(hook)
            reg_inbox = getattr(inbox, "_register_idle_prune_hook", None)
            if callable(reg_inbox):
                reg_inbox(hook)

    def start(self):
        with self._lock:
            if self._stop_requested or self._stop_event.is_set():
                raise RuntimeError("cannot restart a stopped OrchestratorHost")
            if self._startup_outcome is not None and self._startup_outcome[0] is None:
                return self
            if self._startup_outcome is None and self._startup_owner is threading.current_thread():
                raise RuntimeError("cannot reenter host startup")
            owner = self._startup_owner is None and self._startup_outcome is None
            if owner:
                self._startup_owner = threading.current_thread()
        if not owner:
            self._wait_startup()
            with self._lock:
                error = self._startup_outcome[0]
                stopped = self._stop_requested or self._stop_event.is_set()
            if error is not None:
                raise error
            if stopped:
                raise RuntimeError("cannot restart a stopped OrchestratorHost")
            return self
        try:
            self.runtime_host.start()
            try:
                with self._lock:
                    if self._stop_requested or self._stop_event.is_set():
                        raise RuntimeError("OrchestratorHost stopped during startup")
                if self.callback is not None:
                    thread = threading.Thread(target=self._notification_main, daemon=True,
                                              name="orchestrator-host-notifications")
                    with self._lock:
                        if self._stop_requested or self._stop_event.is_set():
                            raise RuntimeError("OrchestratorHost stopped during startup")
                        self._thread = thread
                    thread.start()
                    with self._lock:
                        self._notification_start_returned = True
                    self._wait_notification_entry(thread)
                with self._lock:
                    if self._stop_requested or self._stop_event.is_set():
                        raise RuntimeError("OrchestratorHost stopped during startup")
                    self._startup_outcome = (None,)
            except BaseException as error:
                failures = [error]
                with self._lock:
                    self._stop_requested = True
                for action in (self._stop_event.set, self._wake_event.set,
                               lambda: self.runtime_host.stop(timeout=5.0)):
                    try:
                        action()
                    except BaseException as cleanup_error:
                        failures.append(cleanup_error)
                chosen = next((failure for failure in failures
                               if not isinstance(failure, Exception)), error)
                BaseException.__setattr__(chosen, "_orchestrator_host_cleanup_errors",
                                          tuple(failure for failure in failures
                                                if failure is not chosen))
                for failure in failures:
                    if failure is not chosen and hasattr(chosen, "add_note"):
                        chosen.add_note(f"Startup cleanup also raised {type(failure).__name__}")
                raise chosen.with_traceback(chosen.__traceback__)
        except BaseException as error:
            with self._lock:
                self._startup_outcome = (error,)
            raise
        return self

    def _wait_startup(self, deadline=None):
        while True:
            with self._lock:
                if self._startup_owner is None or self._startup_outcome is not None:
                    return True
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return False
            self._startup_poll.wait(.01 if remaining is None else min(.01, remaining))

    def _notification_main(self):
        with self._lock:
            self._notification_entered = True
        self._deliver()

    def _wait_notification_entry(self, thread):
        while True:
            with self._lock:
                if self._notification_entered:
                    return
                if self._stop_requested or self._stop_event.is_set():
                    raise RuntimeError("OrchestratorHost stopped during startup")
                if not thread.is_alive():
                    raise RuntimeError("notification thread exited before entry")
            self._startup_poll.wait(.01)

    def wake(self, run_id: str | None = None) -> bool:
        self._wake_event.set()
        return self.runtime_host.wake(run_id)

    def _deliver(self):
        callback = self.callback
        if callback is None:
            return
        ready = getattr(self.orchestrator, "_notification_delivery_ready", None)
        while not self._stop_requested and not self._stop_event.is_set():
            try:
                if callable(ready) and not ready():
                    count = 0
                else:
                    count = self.orchestrator.deliver_notifications(
                        callback, owner=self.notification_owner,
                        lease_seconds=self.notification_lease_seconds,
                        retry_delay=self.notification_retry_delay, limit=1)
                with self._lock:
                    self._deliveries += count
                if count > 0:
                    mark_dirty = getattr(self.runtime_host, "_mark_idle_prune_dirty", None)
                    if callable(mark_dirty):
                        mark_dirty()
            except Exception as error:
                with self._lock:
                    self._error_count += 1
                    self._last_error = f"{type(error).__name__}: {error}"
                count = 0
            if not count:
                self._wake_event.wait(self.notification_interval)
                self._wake_event.clear()

    def health(self) -> OrchestratorHostHealth:
        runtime = self.runtime_host.health()
        values = {field.name: getattr(runtime, field.name) for field in fields(runtime)}
        with self._lock:
            alive = self._thread is not None and self._thread.is_alive()
            pending = ((self._startup_owner is not None and self._startup_outcome is None)
                       or (self._thread is not None and not self._notification_start_returned
                           and not self._notification_entered))
            if (alive or pending) and values["state"] == "stopped":
                values["state"] = "stopping"
            return OrchestratorHostHealth(
                **values, notification_alive=alive,
                notification_deliveries=self._deliveries,
                notification_error_count=self._error_count,
                last_notification_error=self._last_error)

    @property
    def stop_report(self) -> StopReport | None:
        """Return the latest combined runtime and notification stop snapshot."""

        runtime_report = self.runtime_host.stop_report
        now = time.monotonic()
        with self._lock:
            started_at = self._stop_started_at
            if started_at is None:
                return None
            thread_alive = self._thread is not None and self._thread.is_alive()
            notification_known = ((self._startup_owner is None or self._startup_outcome is not None) and
                (self._thread is None or self._notification_start_returned or
                 self._notification_entered))
            if (
                self._notification_phase["status"] == "in_progress"
                and not thread_alive and notification_known
            ):
                self._notification_phase["status"] = "completed"
                self._notification_phase["finished_at"] = now
            notification = self._notification_phase_snapshot_locked(now)
            status = self._stop_status
            timeout = self._stop_timeout
            finished_at = self._stop_finished_at
        if runtime_report is None:
            runtime_phases = tuple(
                StopPhase(name, "not_started", None, None, None)
                for name in (
                    "worker_drain", "executor_shutdown", "final_pump", "runtime_close"
                )
            )
            active_workers = self.runtime_host.health().active_workers
            runtime_waitable = False
        else:
            runtime_phases = runtime_report.phases
            active_workers = runtime_report.active_worker_count
            runtime_waitable = runtime_report.can_continue_waiting
        # A timeout describes the last stop call, even if a thread finished
        # between the deadline check and this snapshot. Only a successful retry
        # settles that call-level status. Runtime failures remain visible.
        if status == "completed" and runtime_report is not None and runtime_report.status == "failed":
            status = "failed"
        phases = runtime_phases + (notification,)
        return StopReport(
            scope="orchestrator_host",
            status=status,
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=max(
                0.0, (finished_at if finished_at is not None else now) - started_at
            ),
            timeout_seconds=timeout,
            phases=phases,
            unfinished_phases=tuple(
                phase.name
                for phase in phases
                if phase.status not in {"completed", "skipped"}
            ),
            active_worker_count=active_workers,
            notification_thread_alive=thread_alive,
            pending_delivery_count=None,
            pending_delivery_persisted=None,
            can_continue_waiting=runtime_waitable or thread_alive or not notification_known,
            errors=() if runtime_report is None else runtime_report.errors,
            last_progress_at=None if runtime_report is None else runtime_report.last_progress_at,
            active_execution_identities=None if runtime_report is None else runtime_report.active_execution_identities,
            pending_settlement_count=None if runtime_report is None else runtime_report.pending_settlement_count,
            pending_effect_count=None if runtime_report is None else runtime_report.pending_effect_count,
            pending_cleanup_count=None if runtime_report is None else runtime_report.pending_cleanup_count,
            pending_diagnostic_count=None if runtime_report is None else runtime_report.pending_diagnostic_count,
            unknown_diagnostic_handoff_count=None if runtime_report is None else runtime_report.unknown_diagnostic_handoff_count,
            failed_diagnostic_execution_count=None if runtime_report is None else runtime_report.failed_diagnostic_execution_count,
            diagnostic_retention_overflow=None if runtime_report is None else runtime_report.diagnostic_retention_overflow,
            obligation_scope="not_inspected" if runtime_report is None else runtime_report.obligation_scope,
        )

    def _notification_phase_snapshot_locked(self, now: float) -> StopPhase:
        values = self._notification_phase
        started_at = values["started_at"]
        finished_at = values["finished_at"]
        elapsed = None
        if started_at is not None:
            elapsed = max(
                0.0, (finished_at if finished_at is not None else now) - started_at
            )
        return StopPhase(
            name="notification_join",
            status=values["status"],
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=elapsed,
            error_type=values["error_type"],
            error_message=values["error_message"],
        )

    def _begin_stop(self, timeout: float) -> None:
        with self._lock:
            if self._stop_started_at is None:
                self._stop_started_at = time.monotonic()
            self._stop_timeout = timeout
            if self._stop_status not in {"completed", "failed"}:
                self._stop_status = "in_progress"
                self._stop_finished_at = None

    def _start_notification_join(self, thread) -> None:
        with self._lock:
            phase = self._notification_phase
            if thread is None:
                if phase["status"] == "not_started":
                    phase["status"] = "skipped"
                    phase["finished_at"] = time.monotonic()
            elif phase["status"] == "not_started":
                phase["status"] = "in_progress"
                phase["started_at"] = time.monotonic()

    def _finish_notification_join(self) -> None:
        with self._lock:
            phase = self._notification_phase
            if phase["status"] == "in_progress":
                phase["status"] = "completed"
                phase["finished_at"] = time.monotonic()

    def _finish_stop(self, status: str) -> None:
        with self._lock:
            self._stop_status = status
            self._stop_finished_at = (
                time.monotonic() if status in {"completed", "failed"} else None
            )

    def stop(self, timeout: float = 5.0) -> bool:
        if type(timeout) not in {int, float} or timeout < 0 or not float(timeout) < float("inf"):
            raise ValueError("timeout must be a finite non-negative number")
        deadline = time.monotonic() + timeout
        errors = []
        with self._lock:
            if self._thread is threading.current_thread():
                raise RuntimeError("notification callback cannot join its own host")
            if self._startup_outcome is None and self._startup_owner is threading.current_thread():
                raise RuntimeError("startup cannot stop its own host")
            self._stop_requested = True
            try:
                self._stop_event.set()
            except BaseException as exc:
                errors.append(exc)
        self._begin_stop(float(timeout))
        try:
            self._wake_event.set()
        except BaseException as exc:
            errors.append(exc)
        try:
            stopped = self.runtime_host.stop(timeout=max(0.0, deadline - time.monotonic()))
        except BaseException as exc:
            errors.append(exc)
            stopped = False
        with self._lock:
            startup_pending = self._startup_owner is not None and self._startup_outcome is None
        if startup_pending:
            try:
                self._wait_startup(deadline)
            except BaseException as exc:
                errors.append(exc)
        with self._lock:
            thread = self._thread
            startup_pending = self._startup_owner is not None and self._startup_outcome is None
            notification_known = (not startup_pending and
                (thread is None or self._notification_start_returned or
                 self._notification_entered))
        self._start_notification_join(thread if thread is not None or notification_known else object())
        if thread is not None and notification_known:
            try:
                thread.join(max(0.0, deadline - time.monotonic()))
            except BaseException as exc:
                errors.append(exc)
            else:
                if not thread.is_alive():
                    self._finish_notification_join()
        if errors:
            self._finish_stop("failed")
            chosen = next((error for error in errors if not isinstance(error, Exception)), errors[0])
            BaseException.__setattr__(chosen, "_orchestrator_host_stop_errors",
                                      tuple(error for error in errors if error is not chosen))
            raise chosen.with_traceback(chosen.__traceback__)
        if not stopped or not notification_known or (thread is not None and thread.is_alive()):
            self._finish_stop("timed_out")
            report = self.stop_report
            assert report is not None
            raise OrchestratorHostTimeoutError(
                "OrchestratorHost did not stop before the timeout", report
            )
        self._finish_stop("completed")
        return True

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, traceback):
        self.stop()


__all__ = [
    "OrchestratorHost", "OrchestratorHostHealth", "OrchestratorHostTimeoutError",
    "StopPhase", "StopReport",
]
