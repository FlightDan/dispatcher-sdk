from collections import deque
from concurrent.futures import Future
from dataclasses import replace
from types import SimpleNamespace
import json
import threading
import time
import unittest
from unittest.mock import PropertyMock, patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from dispatcher_sdk.execution_kernel.pending_settlements import PendingSettlements
from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
from dispatcher_sdk.orchestrator.host import (
    OrchestratorHost,
    OrchestratorHostTimeoutError,
)


class Bridge:
    def pump(self, *, limit=100):
        del limit
        return type("Report", (), {"dispatch_deliveries": 0})()

    def sweep(self, *, limit=100):
        return self.pump(limit=limit)


class ClosingRuntime:
    def __init__(self, *, block_close=False, close_error=None):
        self.kernel = object()
        self.close_entered = threading.Event()
        self.close_release = threading.Event()
        self.block_close = block_close
        self.close_error = close_error

    def reap(self):
        return []

    def run_once(self):
        return None

    def close(self):
        self.close_entered.set()
        if self.block_close:
            self.close_release.wait(3.0)
        if self.close_error is not None:
            raise self.close_error


class Orchestrator:
    def __init__(self, runtime):
        self.runtime = runtime
        self.kernel = runtime.kernel
        self.notifications = deque([{"kind": "terminal"}])

    def flush(self, *, limit):
        del limit
        return 0

    def sync(self):
        return None

    def collect_notifications(self, *, limit):
        del limit
        return 0

    def deliver_notifications(self, callback, **options):
        del options
        try:
            item = self.notifications.popleft()
        except IndexError:
            return 0
        callback(item)
        return 1


def phase(report, name):
    return next(item for item in report.phases if item.name == name)


class HostStopReportTests(unittest.TestCase):
    def test_stop_report_exposes_only_nonblocking_local_obligations(self):
        runtime = InProcessRuntime.__new__(InProcessRuntime)
        runtime._lifecycle_lock = threading.RLock()
        runtime._thread_lock = threading.RLock()
        runtime._process_registration_events = {("running", 1, 2): object()}
        runtime._process_supervisors = {("retained", 3, 4): object()}
        runtime._thread_authority_by_execution = {("thread", 2, 5): object()}
        runtime._pending_settlements = PendingSettlements()
        runtime._diagnostic_pending_lock = threading.Lock()
        runtime._diagnostic_pending = {}
        runtime._diagnostic_unknown_handoffs = {('unknown', 2, 3)}
        runtime._diagnostic_failed_executions = {'unretained'}
        runtime._diagnostic_pending_overflow = False
        host = RuntimeHost(runtime, Bridge(), worker_count=1)
        host._stop_started_at = time.monotonic()
        report = host.stop_report
        self.assertEqual(report.obligation_scope, "in_process_partial")
        self.assertEqual(report.active_execution_identities,
            (("retained", 3, 4), ("running", 1, 2), ("thread", 2, 5)))
        self.assertEqual(report.pending_settlement_count, 0)
        self.assertEqual(report.pending_diagnostic_count, 0)
        self.assertEqual(report.unknown_diagnostic_handoff_count, 1)
        self.assertEqual(report.failed_diagnostic_execution_count, 1)
        self.assertFalse(report.diagnostic_retention_overflow)
        self.assertIsNone(report.pending_cleanup_count)
        self.assertIsNone(report.pending_effect_count)

        acquired = threading.Event()
        release = threading.Event()
        def hold_locks():
            with runtime._lifecycle_lock, runtime._pending_settlements._lock:
                acquired.set()
                release.wait(2)
        thread = threading.Thread(target=hold_locks)
        thread.start()
        try:
            self.assertTrue(acquired.wait(1))
            report = host.stop_report
            self.assertIsNone(report.active_execution_identities)
            self.assertIsNone(report.pending_settlement_count)
        finally:
            release.set()
            thread.join(2)

    def test_worker_failure_reports_known_execution_identity(self):
        host = RuntimeHost(ClosingRuntime(), Bridge(), worker_count=1)
        failure = RuntimeError("worker failed")
        failure.execution_context = {"execution_id": "exec-1", "attempt": 2, "fence": 3,
                                     "phase": "invocation", "process_cleanup": "unknown",
                                     "diagnostic_saved": False}
        future = Future()
        future.set_exception(failure)
        host._futures.add(future)
        host._collect_workers()
        error = host.health().last_error
        self.assertEqual((error.execution_id, error.attempt, error.fence), ("exec-1", 2, 3))
        self.assertEqual(error.process_cleanup, "unknown")
        self.assertFalse(error.diagnostic_saved)

    def test_nonfinite_stop_timeouts_are_rejected_before_state_changes(self):
        for started in (False, True):
            host = RuntimeHost(ClosingRuntime(), Bridge(), worker_count=1)
            if started:
                host.start()
            try:
                for timeout in (float("nan"), float("inf"), -float("inf")):
                    with self.subTest(started=started, timeout=timeout):
                        with self.assertRaises(ValueError):
                            host.stop(timeout=timeout)
                        self.assertIsNone(host.stop_report)
            finally:
                host.stop(timeout=1)
            json.dumps(host.stop_report.to_dict(), allow_nan=False)

    def test_coordinator_failure_is_not_erased_by_successful_resource_stop(self):
        class BadReport:
            @property
            def dispatch_deliveries(self):
                raise RuntimeError("invalid bridge report")

        class BadBridge(Bridge):
            def pump(self, *, limit=100):
                return BadReport()

        host = RuntimeHost(ClosingRuntime(), BadBridge(), worker_count=1).start()
        self.assertTrue(host.join(timeout=2))
        self.assertEqual(host.stop_report.status, "failed")
        self.assertTrue(host.stop(timeout=1))  # Preserve the existing stop contract.
        self.assertEqual(host.stop_report.status, "failed")
        self.assertEqual(host.health().state, "failed")
        self.assertIn("coordinator", [error.source for error in host.stop_report.errors])

    def test_timeout_snapshot_preserves_call_status_when_runtime_finishes_at_boundary(self):
        host = OrchestratorHost(Orchestrator(ClosingRuntime()))
        host.runtime_host.stop(timeout=1)
        with patch.object(host.runtime_host, "stop", return_value=False):
            with self.assertRaises(OrchestratorHostTimeoutError) as raised:
                host.stop(timeout=0)
        self.assertEqual(raised.exception.report.status, "timed_out")
        self.assertEqual(host.stop_report.status, "timed_out")
        self.assertTrue(host.stop(timeout=1))
        self.assertEqual(host.stop_report.status, "completed")

    def test_orchestrator_stop_report_preserves_unknown_diagnostic_counts(self):
        host = OrchestratorHost(Orchestrator(ClosingRuntime()))
        host.runtime_host.stop(timeout=1)
        base = host.runtime_host.stop_report
        retained = replace(base, unknown_diagnostic_handoff_count=2,
                           failed_diagnostic_execution_count=3)
        host._stop_started_at = time.monotonic()
        with patch.object(RuntimeHost, 'stop_report', new_callable=PropertyMock,
                          return_value=retained):
            report = host.stop_report
        self.assertEqual(report.unknown_diagnostic_handoff_count, 2)
        self.assertEqual(report.failed_diagnostic_execution_count, 3)

    def test_cleanup_failure_does_not_hide_a_still_running_notification_thread(self):
        entered, release = threading.Event(), threading.Event()

        def callback(_):
            entered.set()
            release.wait(3)

        host = OrchestratorHost(
            Orchestrator(ClosingRuntime(close_error=OSError("close incomplete"))), callback,
            worker_count=1, pump_interval=0.01, notification_interval=0.01,
        ).start()
        try:
            self.assertTrue(entered.wait(1))
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                host.stop(timeout=0.05)
            self.assertEqual(host.stop_report.status, "failed")
            self.assertTrue(host.stop_report.can_continue_waiting)
            self.assertTrue(host.stop_report.notification_thread_alive)
        finally:
            release.set()
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                host.stop(timeout=1)
        self.assertFalse(host.stop_report.can_continue_waiting)

    def test_runtime_stop_request_uses_the_original_monotonic_budget(self):
        now = [10.0]
        requested = threading.Event()

        class Runtime(ClosingRuntime):
            def request_stop(self):
                now[0] += 0.04
                requested.set()

        class Coordinator:
            def __init__(self):
                self.joins = []

            def join(self, timeout):
                self.joins.append(timeout)
                if len(self.joins) == 1:
                    now[0] += timeout

            def is_alive(self):
                return True

        runtime = Runtime()
        host = RuntimeHost(runtime, Bridge())
        coordinator = Coordinator()
        host._coordinator = coordinator
        # This synthetic coordinator represents a coordinator that entered.
        host._coordinator_entered.set()
        host._state = "running"
        request_once = host._request_runtime_stop_once

        def request_and_observe(*, wait=True, deadline=None):
            admitted = request_once(wait=wait, deadline=deadline)
            if not requested.wait(1):
                raise AssertionError("runtime stop request did not enter")
            return admitted

        try:
            host_time = SimpleNamespace(**{**vars(time), "monotonic": lambda: now[0]})
            with patch("dispatcher_sdk.execution_kernel.host.time", host_time), \
                    patch.object(host, "_request_runtime_stop_once", side_effect=request_and_observe):
                self.assertFalse(host.stop(timeout=0.1))
        finally:
            owner = host._runtime_stop_owner
            if owner is not None:
                owner.join(1)
                self.assertFalse(owner.is_alive())
        self.assertAlmostEqual(coordinator.joins[0], 0.05)
        self.assertAlmostEqual(coordinator.joins[1], 0.01)

    def test_runtime_close_timeout_report_is_live_json_and_retry_completes(self):
        runtime = ClosingRuntime(block_close=True)
        startup_completed = threading.Event()

        def observe_running():
            startup_completed.set()
            return False

        host = RuntimeHost(
            runtime, Bridge(), worker_count=1, pump_interval=0.01,
            sweep_interval=1.0, progress_hook=observe_running,
        ).start()
        try:
            self.assertTrue(startup_completed.wait(1))
            self.assertFalse(host.stop(timeout=0.05))
            self.assertTrue(runtime.close_entered.is_set())
            report = host.stop_report
            self.assertIsNotNone(report)
            self.assertEqual(report.scope, "runtime_host")
            self.assertEqual(report.status, "timed_out")
            self.assertEqual(phase(report, "worker_drain").status, "completed")
            self.assertEqual(phase(report, "final_pump").status, "completed")
            self.assertEqual(phase(report, "runtime_close").status, "in_progress")
            self.assertIn("runtime_close", report.unfinished_phases)
            self.assertEqual(report.active_worker_count, 0)
            self.assertTrue(report.can_continue_waiting)
            self.assertIsNotNone(report.last_progress_at)
            self.assertIsNone(report.active_execution_identities)
            self.assertIsNone(report.pending_settlement_count)
            self.assertIsNone(report.pending_effect_count)
            self.assertIsNone(report.pending_cleanup_count)
            self.assertEqual(report.obligation_scope, "not_inspected")
            json.dumps(report.to_dict())

            runtime.close_release.set()
            self.assertTrue(host.stop(timeout=1.0))
            completed = host.stop_report
            self.assertEqual(completed.status, "completed")
            self.assertEqual(completed.unfinished_phases, ())
            self.assertFalse(completed.can_continue_waiting)
        finally:
            runtime.close_release.set()
            host.stop(timeout=1.0)

    def test_notification_only_timeout_attaches_scoped_report(self):
        runtime = ClosingRuntime()
        orchestrator = Orchestrator(runtime)
        entered = threading.Event()
        release = threading.Event()

        def callback(_notification):
            entered.set()
            release.wait(3.0)

        host = OrchestratorHost(
            orchestrator, callback, worker_count=1, pump_interval=0.01,
            sweep_interval=1.0, notification_interval=0.01,
        ).start()
        try:
            self.assertTrue(entered.wait(1.0))
            with self.assertRaises(OrchestratorHostTimeoutError) as raised:
                host.stop(timeout=0.05)
            report = raised.exception.report
            self.assertEqual(host.stop_report.status, "timed_out")
            self.assertEqual(host.stop_report.unfinished_phases, report.unfinished_phases)
            self.assertEqual(report.scope, "orchestrator_host")
            self.assertEqual(report.status, "timed_out")
            self.assertEqual(phase(report, "runtime_close").status, "completed")
            self.assertEqual(phase(report, "notification_join").status, "in_progress")
            self.assertTrue(report.notification_thread_alive)
            self.assertIsNone(report.pending_delivery_count)
            self.assertIsNone(report.pending_delivery_persisted)
            self.assertTrue(report.can_continue_waiting)
            json.dumps(report.to_dict())
        finally:
            release.set()
            self.assertTrue(host.stop(timeout=1.0))
        self.assertEqual(host.stop_report.status, "completed")
        self.assertEqual(phase(host.stop_report, "notification_join").status, "completed")

    def test_runtime_and_notification_timeout_reports_both_unfinished_phases(self):
        runtime = ClosingRuntime(block_close=True)
        orchestrator = Orchestrator(runtime)
        callback_entered = threading.Event()
        callback_release = threading.Event()

        def callback(_notification):
            callback_entered.set()
            callback_release.wait(3.0)

        host = OrchestratorHost(
            orchestrator, callback, worker_count=1, pump_interval=0.01,
            sweep_interval=1.0, notification_interval=0.01,
        ).start()
        try:
            self.assertTrue(callback_entered.wait(1.0))
            with self.assertRaises(OrchestratorHostTimeoutError) as raised:
                host.stop(timeout=0.05)
            report = raised.exception.report
            self.assertEqual(phase(report, "runtime_close").status, "in_progress")
            self.assertEqual(phase(report, "notification_join").status, "in_progress")
            self.assertIn("runtime_close", report.unfinished_phases)
            self.assertIn("notification_join", report.unfinished_phases)
            self.assertTrue(report.can_continue_waiting)
        finally:
            runtime.close_release.set()
            callback_release.set()
            self.assertTrue(host.stop(timeout=1.0))

    def test_cleanup_error_is_preserved_in_report_and_on_repeated_stop(self):
        runtime = ClosingRuntime(close_error=OSError("close incomplete"))
        host = RuntimeHost(runtime, Bridge(), worker_count=1, pump_interval=0.01)
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                host.stop(timeout=0.1)
            report = host.stop_report
            self.assertEqual(report.status, "failed")
            self.assertEqual(phase(report, "runtime_close").status, "failed")
            self.assertEqual(phase(report, "runtime_close").error_type, "OSError")
            self.assertIn("runtime_close", report.unfinished_phases)
            self.assertFalse(report.can_continue_waiting)


if __name__ == "__main__":
    unittest.main()
