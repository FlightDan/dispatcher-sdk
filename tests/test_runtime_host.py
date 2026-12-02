from __future__ import annotations

from pathlib import Path
from dataclasses import replace
from types import SimpleNamespace
from queue import SimpleQueue
import os
import tempfile
import threading
import time
import unittest
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, Kernel, RetryPolicy
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from dispatcher_sdk.execution_kernel.runtime import _ObservationCleanupPendingError, _UnpersistedDiagnosticsError


_RETAINED_FIXTURES = []


def _dispose_known_unstarted(host, runtime, owner, original_start):
    primary = sys.exc_info()[1]
    record = {'host': host, 'runtime': runtime, 'owner': owner,
              'primary': primary, 'errors': []}
    _RETAINED_FIXTURES.append(record)
    def cleanup():
        try:
            original_start(owner)
            owner.join(2)
            if owner.is_alive():
                raise TimeoutError('fixture owner remains active')
        except BaseException as error:
            record['errors'].append(error)
    helper = threading.Thread(target=cleanup, daemon=True)
    record['helper'] = helper
    try:
        helper.start()
        helper.join(3)
        if helper.is_alive():
            raise TimeoutError('fixture cleanup remains active')
        if record['errors']:
            raise record['errors'][0]
    except BaseException as error:
        record['failure'] = error
        if primary is None or (isinstance(primary, Exception) and not isinstance(error, Exception)):
            raise
    else:
        _RETAINED_FIXTURES.remove(record)


def echo_handler(payload, _context):
    return {"value": payload["value"]}


echo_handler.__execution_kernel_revision__ = "runtime-host-test-v1"


class RecordingBridge:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.thread_ids: set[int] = set()
        self.sweep_calls = 0
        self.pump_calls = 0

    def _record(self) -> None:
        with self._lock:
            self.thread_ids.add(threading.get_ident())

    def sweep(self, *, limit: int = 100):
        del limit
        self._record()
        with self._lock:
            self.sweep_calls += 1
        return SimpleNamespace(dispatch_deliveries=0)

    def pump(self, *, limit: int = 100):
        del limit
        self._record()
        with self._lock:
            self.pump_calls += 1
        return SimpleNamespace(dispatch_deliveries=0)


def make_command(execution_id: str, revision: str, *, value: int = 1) -> ExecutionCommandV2:
    return ExecutionCommandV2(
        execution_id=execution_id,
        idempotency_key=f"key-{execution_id}",
        registry_revision=revision,
        correlation_id=f"correlation-{execution_id}",
        causation_id=None,
        handler_id="echo",
        handler_contract_version=1,
        retry_policy=RetryPolicy(),
        timeout_seconds=2.0,
        payload={"value": value},
    )


def wait_until(predicate, timeout: float = 3.0, poll_interval: float = 0.01) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(poll_interval)
    if not predicate():
        raise AssertionError("condition did not become true before timeout")




class RuntimeHostTests(unittest.TestCase):
    def test_startup_sweep_preserves_dispatch_and_next_periodic_recovery(self):
        now = [10.0]
        calls = []
        bridge = RecordingBridge()
        runtime = SimpleNamespace(reap=lambda: calls.append('reap'),
                                  run_once=lambda: None, close=lambda: None)
        host = RuntimeHost(runtime, bridge, pump_interval=.01, sweep_interval=.05)
        # New submissions can arrive after startup's sweep; regular pumping
        # must still run immediately, while recovery runs at its next interval.
        def pump():
            calls.append(('pump', now[0]))
        def wait(deadline=None, **_):
            if now[0] >= 10.06:
                host._stop_event.set()
            else:
                now[0] = max(now[0] + .01, deadline)
        with patch('dispatcher_sdk.execution_kernel.host.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(host, '_collect_workers', return_value=False), \
                patch.object(host, '_fill_workers'), \
                patch.object(host, '_pump', side_effect=pump), \
                patch.object(host, '_run_progress_hook'), \
                patch.object(host, '_wait', side_effect=wait), \
                patch.object(host, '_shutdown_resources'):
            host._run()
        self.assertEqual(('pump', 10.0), calls[1])
        self.assertEqual(2, calls.count('reap'))
        self.assertEqual(2, bridge.sweep_calls)
        second_reap = calls.index('reap', 1)
        self.assertGreaterEqual(calls[second_reap + 1][1], 10.05)

    def test_worker_submission_respects_and_clears_its_own_backoff(self) -> None:
        from concurrent.futures import Future
        from unittest.mock import Mock

        runtime = SimpleNamespace(reap=lambda: None, run_once=lambda: None,
                                  close=lambda: None)
        host = RuntimeHost(runtime, RecordingBridge(), worker_count=1,
                           pump_interval=0.01, retry_initial=0.2, retry_max=1)
        future = Future()
        host._executor = Mock()
        host._executor.submit.side_effect = [RuntimeError("executor unavailable"), future]
        now = [10.0]
        with patch("dispatcher_sdk.execution_kernel.host.time.monotonic", side_effect=lambda: now[0]):
            host._fill_workers(force=True)
            for now[0] in (10.01, 10.1, 10.19):
                host.wake()
                host._fill_workers(force=True)
            self.assertEqual(host._executor.submit.call_count, 1)
            now[0] = 10.2
            host._fill_workers()
        self.assertEqual(host._executor.submit.call_count, 2)
        self.assertEqual(host.health().active_workers, 1)
        self.assertEqual(host.health().error_count, 1)
        self.assertEqual(host._consecutive_errors["worker_submit"], 0)
        self.assertEqual(host._retry_at["worker_submit"], 0)

    def test_slow_poll_cycle_does_not_schedule_immediate_catchup(self) -> None:
        now = [10.0]
        runtime = SimpleNamespace(reap=lambda: None, run_once=lambda: None, close=lambda: None)
        host = RuntimeHost(runtime, RecordingBridge(), pump_interval=.01, sweep_interval=.01)
        waits = []
        calls = []
        def slow_channel(name):
            calls.append(name)
            now[0] += .04
        def wait(deadline=None, **_):
            self.assertIsNotNone(deadline)
            self.assertGreater(deadline, now[0], 'completed polls must not request immediate catch-up')
            waits.append(deadline - now[0])
            now[0] = deadline
            if len(waits) == 3:
                host._stop_event.set()
        with patch('dispatcher_sdk.execution_kernel.host.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(host, '_startup', return_value=True), \
                patch.object(host, '_collect_workers', return_value=False), \
                patch.object(host, '_fill_workers'), \
                patch.object(host, '_sweep', side_effect=lambda: slow_channel('sweep')), \
                patch.object(host, '_pump', side_effect=lambda: slow_channel('pump')), \
                patch.object(host, '_run_progress_hook', side_effect=lambda **_: slow_channel('progress')), \
                patch.object(host, '_wait', side_effect=wait), \
                patch.object(host, '_shutdown_resources'):
            host._run()
        self.assertEqual(3, len(waits), host.health().last_error)
        self.assertEqual(['sweep', 'pump', 'progress'] * 3, calls)
        self.assertTrue(all(delay >= .009 for delay in waits))

    def test_channel_backoff_sleeps_and_keeps_other_channels_running(self) -> None:
        for failing_source in ("pump", "sweep", "progress_hook"):
            with self.subTest(source=failing_source):
                now = [10.0]
                calls = {source: [] for source in ("pump", "sweep", "progress_hook")}

                def operation(source):
                    calls[source].append(now[0])
                    # The first sweep is startup; inject failures only after
                    # startup so this exercises the running recovery loop.
                    startup_sweep = source == "sweep" and len(calls[source]) == 1
                    if source == failing_source and not startup_sweep:
                        raise RuntimeError("temporary channel failure")
                    return False if source == "progress_hook" else SimpleNamespace(dispatch_deliveries=0)

                runtime = SimpleNamespace(reap=lambda: None, run_once=lambda: None,
                                          close=lambda: None)
                bridge = SimpleNamespace(
                    pump=lambda **_: operation("pump"),
                    sweep=lambda **_: operation("sweep"),
                )
                host = RuntimeHost(runtime, bridge, pump_interval=0.01,
                                   sweep_interval=0.02, retry_initial=0.2, retry_max=0.2,
                                   progress_hook=lambda: operation("progress_hook"))
                waits = []

                def advance(deadline=None, **_):
                    self.assertIsNotNone(deadline)
                    self.assertGreater(deadline, now[0], "coordinator must not spin during backoff")
                    waits.append(deadline - now[0])
                    now[0] = min(deadline, now[0] + host.pump_interval)
                    if now[0] >= 10.39:
                        host._stop_event.set()

                with patch("dispatcher_sdk.execution_kernel.host.time.monotonic", side_effect=lambda: now[0]), \
                        patch.object(host, "_wait", side_effect=advance), \
                        patch.object(host, "_fill_workers"), \
                        patch.object(host, "_shutdown_resources"):
                    host._run()

                self.assertNotEqual(host.health().state, "failed", host.health().last_error)
                failed_calls = calls[failing_source][1:] if failing_source == "sweep" else calls[failing_source]
                self.assertEqual(len(failed_calls), 2)
                self.assertGreaterEqual(failed_calls[1], failed_calls[0] + 0.2)
                for source, timestamps in calls.items():
                    if source != failing_source:
                        self.assertGreater(len(timestamps), 10, source)
                self.assertLess(len(waits), 80)





    def test_coordinator_start_failure_retains_uncertain_owner(self) -> None:
        class Runtime:
            def __init__(self) -> None:
                self.closed = False

            def reap(self):
                return []

            def run_once(self):
                return None

            def close(self):
                self.closed = True

        runtime = Runtime()
        host = RuntimeHost(runtime, RecordingBridge())
        original_start = threading.Thread.start
        attempts = []
        failure = RuntimeError("injected coordinator start failure")
        def fail_before_start(thread):
            attempts.append(thread)
            raise failure
        try:
            with patch.object(threading.Thread, "start", new=fail_before_start):
                with self.assertRaises(RuntimeError) as raised:
                    host.start()
            self.assertIs(raised.exception, failure)
            self.assertEqual(len(attempts), 1)
            self.assertIs(host._coordinator, attempts[0])
            self.assertFalse(runtime.closed)
            self.assertEqual(host.health().state, "failed")
            for _ in range(2):
                self.assertFalse(host.stop(timeout=0.1))
                self.assertEqual(host.stop_report.status, "timed_out")
                self.assertIs(host._coordinator, attempts[0])
                self.assertFalse(runtime.closed)
        finally:
            # Only the test injection proves this exact thread never started.
            # Its launch here disposes the fixture, not a product recovery.
            if attempts:
                _dispose_known_unstarted(host, runtime, attempts[0], original_start)


    def test_start_construction_failures_release_owned_resources(self) -> None:
        for target in ("ThreadPoolExecutor", "threading.Thread"):
            with self.subTest(target=target):
                runtime = SimpleNamespace(
                    reap=lambda: [], run_once=lambda: None,
                    close=unittest.mock.Mock(),
                )
                host = RuntimeHost(runtime, RecordingBridge())
                with patch(
                    f"dispatcher_sdk.execution_kernel.host.{target}",
                    side_effect=RuntimeError("injected construction failure"),
                ):
                    with self.assertRaisesRegex(RuntimeError, "construction failure"):
                        host.start()
                self.assertEqual(host.health().state, "failed")
                runtime.close.assert_called_once_with()
                self.assertTrue(host.stop(timeout=0.1))
                runtime.close.assert_called_once_with()

    def test_close_failure_never_reports_successful_stop(self) -> None:
        for phase in ("new", "running"):
            with self.subTest(phase=phase):
                runtime = SimpleNamespace(
                    reap=lambda: [], run_once=lambda: None,
                    close=unittest.mock.Mock(side_effect=OSError("close incomplete")),
                )
                host = RuntimeHost(runtime, RecordingBridge(), pump_interval=0.01)
                if phase == "running":
                    host.start()
                    wait_until(lambda: host.health().state == "running")
                for _ in range(2):
                    with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                        host.stop(timeout=1.0)
                self.assertEqual(host.health().state, "failed")
                runtime.close.assert_called_once_with()

    def test_constructor_and_runtime_close_failures_are_retained(self) -> None:
        startup_error = RuntimeError('executor constructor failed')
        cleanup_error = OSError('runtime close failed')
        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None,
                                  close=unittest.mock.Mock(side_effect=cleanup_error))
        host = RuntimeHost(runtime, RecordingBridge())
        with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error):
            with self.assertRaises(RuntimeError) as caught:
                host.start()
        self.assertIs(caught.exception, startup_error)
        runtime.close.assert_called_once_with()
        with self.assertRaises(RuntimeError) as stopped:
            host.stop(timeout=1)
        self.assertIs(stopped.exception.__cause__, cleanup_error)
        runtime.close.assert_called_once_with()

    def test_unpersisted_diagnostic_retry_is_bounded_and_sticky(self) -> None:
        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None,
            close=unittest.mock.Mock(side_effect=_UnpersistedDiagnosticsError("pending")))
        host = RuntimeHost(runtime, RecordingBridge())
        with patch("dispatcher_sdk.execution_kernel.host._DIAGNOSTIC_CLOSE_RETRY_SECONDS", 0.15):
            self.assertFalse(host.stop(timeout=0.01))
            self.assertTrue(host.join(timeout=2))
        attempts = runtime.close.call_count
        self.assertGreater(attempts, 1)
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*pending"):
            host.stop(timeout=1)
        self.assertEqual(runtime.close.call_count, attempts)

    def test_short_stop_can_continue_waiting_for_diagnostic_retry(self) -> None:
        first_attempt = threading.Event()
        allow_receipt = threading.Event()

        def close():
            first_attempt.set()
            if not allow_receipt.is_set():
                raise _UnpersistedDiagnosticsError("pending")

        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None, close=close)
        host = RuntimeHost(runtime, RecordingBridge())
        self.assertFalse(host.stop(timeout=0))
        self.assertTrue(first_attempt.wait(1))
        allow_receipt.set()
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(host.health().state, "stopped")

    def test_stop_resumes_only_the_retained_runtime_close(self) -> None:
        allow_close = threading.Event()

        def close():
            if not allow_close.is_set():
                raise _ObservationCleanupPendingError("retained owner")

        for running in (False, True):
            with self.subTest(running=running):
                allow_close.clear()
                runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None,
                                          close=unittest.mock.Mock(side_effect=close))
                before_close = unittest.mock.Mock()
                host = RuntimeHost(runtime, RecordingBridge(), before_runtime_close=before_close)
                if running:
                    host.start()
                    wait_until(lambda: host.health().state == "running")
                try:
                    self.assertFalse(host.stop(timeout=2))
                    self.assertTrue(host.join(timeout=2))
                    report = host.stop_report
                    self.assertTrue(report.can_continue_waiting)
                    self.assertIn("runtime_close", report.unfinished_phases)
                    runtime.close.assert_called_once_with()
                    self.assertFalse(host.stop(timeout=2))
                    self.assertEqual(runtime.close.call_count, 2)
                finally:
                    allow_close.set()
                    self.assertTrue(host.stop(timeout=2))
                before_close.assert_called_once_with()
                self.assertEqual(runtime.close.call_count, 3)
                self.assertTrue(host.stop(timeout=2))
                self.assertEqual(host.health().state, "stopped")
                self.assertEqual(host.stop_report.status, "completed")

    def test_timed_out_and_concurrent_stops_share_the_retry_owner(self) -> None:
        entered = threading.Event()
        release = threading.Event()

        def retry():
            entered.set()
            if not release.wait(4):
                raise AssertionError("pending cleanup test was not released")

        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None,
                                  close=unittest.mock.Mock(side_effect=[
                                      _ObservationCleanupPendingError("retained owner"), None]))
        host = RuntimeHost(runtime, RecordingBridge())
        self.assertFalse(host.stop(timeout=2))
        runtime.close.side_effect = retry
        self.assertFalse(host.stop(timeout=.03))
        self.assertTrue(entered.wait(2))
        try:
            self.assertFalse(host.join(timeout=.03))
            self.assertFalse(host.stop(timeout=.03))
            self.assertEqual(runtime.close.call_count, 2)
        finally:
            release.set()
            self.assertTrue(host.stop(timeout=2))
        self.assertEqual(runtime.close.call_count, 2)

    def test_kernel_close_stays_pending_until_retained_storage_closes(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            runtime = Kernel.open_sqlite(Path(temp) / "kernel.sqlite3", {})
            real_close = runtime.kernel.close
            attempts = iter((False, False, True))

            def close_kernel():
                if not next(attempts):
                    raise TimeoutError("Kernel storage still owned")
                real_close()

            host = RuntimeHost(runtime, RecordingBridge())
            with patch.object(runtime.kernel, "close", side_effect=close_kernel) as close:
                try:
                    for _ in range(2):
                        self.assertFalse(host.stop(timeout=2))
                        self.assertFalse(runtime._kernel_storage_closed)
                finally:
                    self.assertTrue(host.stop(timeout=2))
                self.assertTrue(runtime._kernel_storage_closed)
                self.assertEqual(close.call_count, 3)

    def test_failed_retry_admission_wakes_other_stop_callers(self) -> None:
        submit_entered = threading.Event()
        allow_failure = threading.Event()
        failure = OSError("cannot admit retained cleanup")
        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None,
                                  close=unittest.mock.Mock(side_effect=
                                      _ObservationCleanupPendingError("retained owner")))
        host = RuntimeHost(runtime, RecordingBridge())
        self.assertFalse(host.stop(timeout=2))

        def fail_submission(*args):
            submit_entered.set()
            allow_failure.wait(2)
            raise failure

        errors = []

        def stop():
            try:
                host.stop()
            except Exception as exc:
                errors.append(exc)

        with patch.object(host._stop_launcher, "submit", side_effect=fail_submission):
            first = threading.Thread(target=stop, daemon=True)
            second = threading.Thread(target=stop, daemon=True)
            first.start()
            try:
                self.assertTrue(submit_entered.wait(2))
                second.start()
            finally:
                allow_failure.set()
            first.join(2)
            second.join(2)
        self.assertFalse(first.is_alive() or second.is_alive())
        self.assertEqual(len(errors), 2)
        self.assertIn(failure, errors)
        self.assertTrue(any(error.__cause__ is failure for error in errors))
        runtime.close.assert_called_once_with()

    def test_kernel_repeated_close_propagates_original_cleanup_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            runtime = Kernel.open_sqlite(Path(temp) / "kernel.sqlite3", {})
            real_close = runtime.kernel.close
            try:
                with patch.object(runtime.kernel, "close", side_effect=OSError("kernel close failed")):
                    for _ in range(2):
                        with self.assertRaisesRegex(OSError, "kernel close failed"):
                            runtime.close()
            finally:
                real_close()

    def test_start_failure_retains_runtime_if_executor_shutdown_fails(self) -> None:
        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None, close=unittest.mock.Mock())
        host = RuntimeHost(runtime, RecordingBridge())
        with patch("dispatcher_sdk.execution_kernel.host.threading.Thread", side_effect=RuntimeError("construction failed")), patch(
            "dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor.shutdown", side_effect=OSError("shutdown failed")
        ):
            with self.assertRaisesRegex(RuntimeError, "construction failed"):
                host.start()
        # A failed shutdown has unknown effects, including on an apparently
        # empty executor, until stronger ownership proof is implemented.
        runtime.close.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            host.stop()
        runtime.close.assert_not_called()

    def test_final_flush_failure_closes_runtime_and_is_reported(self) -> None:
        runtime = SimpleNamespace(reap=lambda: [], run_once=lambda: None, close=unittest.mock.Mock())
        bridge = RecordingBridge()
        host = RuntimeHost(runtime, bridge, pump_interval=0.01)
        host.start()
        wait_until(lambda: host.health().state == "running")
        original = OSError("final pump failed")
        with patch.object(bridge, "pump", side_effect=original):
            with self.assertRaisesRegex(RuntimeError, "final Bridge flush failed") as caught:
                host.stop(timeout=1.0)
        self.assertIs(caught.exception.__cause__.__cause__, original)
        runtime.close.assert_called_once_with()
        self.assertEqual(host.health().state, "failed")

    def test_coordinator_failure_waits_for_worker_before_runtime_close(self) -> None:
        class Runtime:
            def __init__(self) -> None:
                self.entered = threading.Event()
                self.finished = threading.Event()
                self.release = threading.Event()
                self.closed_while_active = False
                self.closed = False

            def reap(self):
                return []

            def run_once(self):
                self.entered.set()
                self.release.wait(3.0)
                self.finished.set()
                return None

            def request_stop(self):
                self.release.set()

            def close(self):
                self.closed_while_active = not self.finished.is_set()
                self.closed = True

        class ExplodingReport:
            @property
            def dispatch_deliveries(self):
                raise RuntimeError("coordinator report failure")

        class Bridge(RecordingBridge):
            def pump(self, *, limit: int = 100):
                del limit
                self._record()
                if self.sweep_calls and runtime.entered.is_set():
                    return ExplodingReport()
                return SimpleNamespace(dispatch_deliveries=0)

        runtime = Runtime()
        host = RuntimeHost(
            runtime,
            Bridge(),
            worker_count=1,
            sweep_interval=1.0,
            pump_interval=0.01,
        )
        host.start()
        self.assertTrue(runtime.entered.wait(1.0))
        self.assertTrue(host.join(2.0))
        self.assertEqual(host.health().state, "failed")
        self.assertTrue(runtime.finished.is_set())
        self.assertTrue(runtime.closed)
        self.assertFalse(runtime.closed_while_active)

    def test_stop_timeout_preserves_resources_until_coordinator_quiesces(self) -> None:
        class Runtime:
            def __init__(self) -> None:
                self.closed = False

            def reap(self):
                return []

            def run_once(self):
                return None

            def close(self):
                self.closed = True

        class BlockingBridge(RecordingBridge):
            def __init__(self) -> None:
                super().__init__()
                self.entered = threading.Event()
                self.release = threading.Event()

            def pump(self, *, limit: int = 100):
                self.entered.set()
                if not self.release.is_set():
                    self.release.wait(2.0)
                return super().pump(limit=limit)

        runtime = Runtime()
        bridge = BlockingBridge()
        host = RuntimeHost(
            runtime,
            bridge,
            worker_count=1,
            sweep_interval=1.0,
            pump_interval=0.01,
        )
        host.start()
        self.assertTrue(bridge.entered.wait(1.0))
        self.assertFalse(host.stop(timeout=0.1))
        self.assertFalse(runtime.closed)
        bridge.release.set()
        self.assertTrue(host.join(2.0))
        self.assertTrue(runtime.closed)

    def test_bounded_stop_uses_nonclosing_authority_revocation(self) -> None:
        class Runtime:
            def __init__(self) -> None:
                self.entered = threading.Event()
                self.release = threading.Event()
                self.stop_requests = 0
                self.closed = False

            def reap(self):
                return []

            def run_once(self):
                self.entered.set()
                self.release.wait(2.0)
                return None

            def request_stop(self):
                self.stop_requests += 1
                self.release.set()

            def close(self):
                self.closed = True

        runtime = Runtime()
        host = RuntimeHost(
            runtime,
            RecordingBridge(),
            worker_count=1,
            sweep_interval=1.0,
            pump_interval=0.01,
        )
        host.start()
        self.assertTrue(runtime.entered.wait(1.0))
        self.assertTrue(host.stop(timeout=1.0))
        self.assertEqual(runtime.stop_requests, 1)
        self.assertTrue(runtime.closed)


    def test_startup_recovery_reaps_expired_execution_and_keeps_pumping(self) -> None:
        from contextlib import nullcontext
        from dataclasses import asdict
        import traceback
        from tests._acceptance_evidence import retained_directory
        from tests._storage_evidence import StorageEvidence

        root = retained_directory("sdk-runtime-host-startup-")
        evidence = StorageEvidence(root, self)
        evidence.start(include_kernel=True)
        self.addCleanup(evidence.stop)
        self.addCleanup(evidence.save)
        with nullcontext(root) as temp:
            path = Path(temp) / "kernel.sqlite3"
            first = Kernel.open_sqlite(
                path,
                {("echo", 1): echo_handler},
                isolation_mode="thread",
                lease_seconds=0.01,
            )
            command = make_command("host-recovery", first.registry_revision)
            command = replace(
                command,
                retry_policy=RetryPolicy(max_attempts=2),
            )
            try:
                first.submit(command)
                running = first.kernel.claim_and_start(
                    first.worker_id,
                    lease_seconds=0.01,
                    start_safety_seconds=0,
                    registry_revision=first.registry_revision,
                )
                self.assertIsNotNone(running)
            finally:
                first.close()
            time.sleep(0.04)

            runtime = Kernel.open_sqlite(
                path,
                {("echo", 1): echo_handler},
                isolation_mode="thread",
                lease_seconds=1.0,
            )
            bridge = RecordingBridge()
            host = RuntimeHost(
                runtime,
                bridge,
                worker_count=1,
                sweep_interval=0.05,
                pump_interval=0.01,
                retry_initial=0.01,
                retry_max=0.05,
            )

            def facts():
                return {"original_wait_seconds": 3., "original_stop_seconds": 3.,
                    "original_command": command.to_dict(), "health": asdict(host.health()),
                    "stop_report": None if host.stop_report is None else host.stop_report.to_dict(),
                    "runtime_closed": runtime._closed}

            def stop_owned_host():
                began = time.monotonic()
                try:
                    stopped = host.stop(timeout=3.0)
                    evidence.save(phase="original-stop-return", checkpoint={
                        "stopped": stopped, "elapsed": time.monotonic() - began, **facts()})
                    self.assertTrue(stopped)
                    self.assertTrue(host.join(0.1))
                except BaseException as error:
                    evidence.save(phase="original-stop-failure", checkpoint={
                        "error_chain": traceback.format_exception(type(error), error, error.__traceback__),
                        "elapsed": time.monotonic() - began, **facts()})
                    raise

            # Cleanup errors remain separate from the original success-window
            # failure, and pending SDK ownership never permits deleting storage.
            self.addCleanup(stop_owned_host)
            try:
                host.start()
                wait_until(
                    lambda: runtime.kernel.get(command.execution_id).state
                    == "succeeded"
                )
                self.assertGreaterEqual(bridge.sweep_calls, 1)
                self.assertGreaterEqual(bridge.pump_calls, 1)
                self.assertEqual(len(bridge.thread_ids), 1)
                evidence.save(phase="original-success", checkpoint=facts())
            except BaseException as error:
                evidence.save(phase="original-body-failure", checkpoint={
                    "error_chain": traceback.format_exception(type(error), error, error.__traceback__), **facts()})
                raise

    def test_worker_exception_is_recorded_and_host_stays_alive(self) -> None:
        class Runtime:
            def __init__(self) -> None:
                self.calls = 0
                self.closed = False

            def reap(self):
                return []

            def run_once(self):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("transient worker failure")
                return None

            def close(self):
                self.closed = True

        runtime = Runtime()
        bridge = RecordingBridge()
        host = RuntimeHost(
            runtime,
            bridge,
            worker_count=2,
            sweep_interval=0.05,
            pump_interval=0.01,
            retry_initial=0.01,
            retry_max=0.05,
        )
        try:
            host.start()
            wait_until(lambda: host.health().error_count >= 1)
            health = host.health()
            self.assertEqual(health.state, "running")
            self.assertTrue(health.coordinator_alive)
            self.assertEqual(health.last_error.source, "worker")
            self.assertGreaterEqual(runtime.calls, 2)
        finally:
            self.assertTrue(host.stop(timeout=2.0))
            self.assertTrue(runtime.closed)

    def test_same_run_tasks_have_overlapping_execution_intervals(self) -> None:
        from dataclasses import asdict
        import json
        from queue import Empty
        import traceback
        from tests._acceptance_evidence import retained_directory
        from tests._storage_evidence import StorageEvidence

        barrier = threading.Barrier(2)
        # Runtime observations belong in an external sink, not a mutable JSON
        # closure that forms part of the handler's implementation fingerprint.
        observations: SimpleQueue[tuple[str, float, float]] = SimpleQueue()
        handler_events: SimpleQueue[dict] = SimpleQueue()
        root = retained_directory("sdk-runtime-host-overlap-")
        storage = StorageEvidence(root, self)
        storage.start(include_kernel=True)
        self.addCleanup(storage.stop)
        record = {"test": self.id(), "worker_count": 2, "max_thread_workers": 2,
                  "barrier_seconds": 5.0, "wait_seconds": 10.0,
                  "handler_events": [], "checkpoints": [], "diagnostic_errors": []}
        runtime = host = None

        def error_record(error):
            return {"type": type(error).__name__, "message": str(error),
                    "traceback": traceback.format_exception(type(error), error, error.__traceback__)}

        def attempt(name, operation):
            try:
                return operation()
            except BaseException as error:
                detail = {"operation": name, **error_record(error)}
                record["diagnostic_errors"].append(detail)
                return {"diagnostic_error": detail}

        def save(phase, checkpoint=None):
            while True:
                try:
                    record["handler_events"].append(handler_events.get_nowait())
                except Empty:
                    break
            if checkpoint is not None:
                record["checkpoints"].append({"phase": phase, **checkpoint})
            attempt("storage evidence " + phase,
                    lambda: storage.save(phase=phase, checkpoint=record))
            attempt("write evidence " + phase, lambda: (root / "evidence.json").write_text(
                json.dumps(record, indent=2), encoding="utf-8"))

        self.addCleanup(lambda: save("cleanup"))

        def facts():
            checkpoint = {"at": time.monotonic()}
            if host is not None:
                checkpoint["health"] = attempt("host health", lambda: asdict(host.health()))
                checkpoint["stop_report"] = attempt("host stop report", lambda:
                    None if host.stop_report is None else host.stop_report.to_dict())
            if runtime is not None:
                checkpoint["runtime_closed"] = runtime._closed
                checkpoint["executions"] = {}
                for execution_id in ("same-run-1", "same-run-2"):
                    def snapshot():
                        with runtime.kernel._control_lock(.1):
                            return runtime.kernel.get(execution_id).to_dict()
                    checkpoint["executions"][execution_id] = {
                        "snapshot": attempt(execution_id + " snapshot", snapshot),
                        "limits": attempt(execution_id + " limits", lambda:
                            runtime.kernel.get_execution_limits(execution_id, timeout_seconds=.1)),
                        "observation": attempt(execution_id + " observation", lambda:
                            runtime.observe(execution_id, timeout=.1)),
                        "receipts": attempt(execution_id + " receipts", lambda:
                            None if runtime._settlement_journal is None else
                            runtime._settlement_journal.inspect(execution_id, timeout_seconds=.1)),
                    }
            return checkpoint

        def parallel_handler(payload, _context):
            started = time.monotonic()
            handler_events.put({"execution_id": payload["execution_id"], "phase": "entered",
                                "at": started, "thread": threading.current_thread().name})
            # The full 700-test gate can briefly deschedule either executor.
            # Keep the rendezvous bounded without making scheduler latency the
            # property under test; interval overlap remains the hard oracle.
            try:
                barrier.wait(5.0)
                handler_events.put({"execution_id": payload["execution_id"],
                                    "phase": "barrier_released", "at": time.monotonic()})
                time.sleep(0.05)
                finished = time.monotonic()
            except BaseException as error:
                handler_events.put({"execution_id": payload["execution_id"], "phase": "failed",
                                    "at": time.monotonic(), **error_record(error)})
                raise
            handler_events.put({"execution_id": payload["execution_id"], "phase": "returned",
                                "at": finished, "interval": [started, finished]})
            observations.put((payload["execution_id"], started, finished))
            return {"run_id": payload["run_id"]}

        parallel_handler.__execution_kernel_revision__ = "runtime-host-parallel-v1"
        original_error = None
        try:
            runtime = Kernel.open_sqlite(
                root / "kernel.sqlite3",
                {("parallel", 1): parallel_handler},
                isolation_mode="thread",
                max_thread_workers=2,
            )
            commands = [
                make_command(
                    f"same-run-{index}",
                    runtime.registry_revision,
                    value=index,
                )
                for index in (1, 2)
            ]
            submitted_commands = []
            for command in commands:
                command = replace(
                    command,
                    handler_id="parallel",
                    timeout_seconds=10.0,
                    payload={
                        "execution_id": command.execution_id,
                        "run_id": "run-shared",
                    },
                )
                runtime.submit(command)
                submitted_commands.append(command)
            record["commands"] = attempt("submitted command snapshots", lambda:
                [command.to_dict() for command in submitted_commands])
            host = RuntimeHost(
                runtime,
                RecordingBridge(),
                worker_count=2,
                sweep_interval=0.05,
                pump_interval=0.01,
            )
            host.start()
            record["wait_started"] = time.monotonic()
            wait_until(
                lambda: all(
                    runtime.kernel.get(command.execution_id).state == "succeeded"
                    for command in commands
                ),
                timeout=10.0,
            )
            intervals = {}
            for _ in commands:
                execution_id, started, finished = observations.get_nowait()
                intervals[execution_id] = (started, finished)
            record["intervals"] = intervals
            self.assertEqual(set(intervals), {command.execution_id for command in commands})
            first, second = (intervals[command.execution_id] for command in commands)
            self.assertLess(max(first[0], second[0]), min(first[1], second[1]))
        except BaseException as error:
            original_error = error
            record["original_error"] = error_record(error)
            save("original-failure")
            raise
        finally:
            save("before-stop", facts())
            try:
                if host is not None:
                    record["stop_started"] = time.monotonic()
                    stopped = host.stop(timeout=2.0)
                    record["stop_returned"] = time.monotonic()
                    record["stopped"] = stopped
                    self.assertTrue(stopped)
                elif runtime is not None:
                    runtime.close()
            except BaseException as error:
                record["stop_error"] = error_record(error)
                if original_error is None:
                    raise
            finally:
                save("after-stop", facts())
                attempt("print evidence path", lambda: print(
                    "runtime_host_overlap_evidence=" + str(root / "evidence.json"), flush=True))

    def test_stop_waits_for_exact_completion_gate_handoff(self) -> None:
        self._check_stop_completion_gate_handoff(expire_first=False)

    def test_stop_completion_gate_handoff_preserves_caller_deadline(self) -> None:
        self._check_stop_completion_gate_handoff(expire_first=True)

    def test_stop_gate_handoff_does_not_hide_supervisor_revoke_failure(self) -> None:
        self._check_stop_completion_gate_handoff(expire_first=False, revoke_failure=True)

    def _check_stop_completion_gate_handoff(self, *, expire_first, revoke_failure=False) -> None:
        entered = threading.Event()
        release_handler = threading.Event()
        gate_held = threading.Event()
        release_gate = threading.Event()

        def handler(_payload, _context):
            entered.set()
            release_handler.wait(10)
            return {"done": True}

        handler.__execution_kernel_revision__ = "stop-gate-handoff-v1"
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(
                Path(directory) / "kernel.sqlite3", {("blocking", 1): handler},
                isolation_mode="thread", max_thread_workers=1,
            )
            host = RuntimeHost(runtime, RecordingBridge(), worker_count=1,
                               sweep_interval=0.05, pump_interval=0.01)
            holder = None
            releaser = None
            try:
                command = replace(make_command("stop-gate", runtime.registry_revision),
                                  handler_id="blocking", timeout_seconds=15.0)
                runtime.submit(command)
                host.start()
                self.assertTrue(entered.wait(8 if os.name == "nt" else 3))
                with runtime._thread_lock:
                    self.assertEqual(len(runtime._thread_completion_gates), 1)
                    authority, gate = next(iter(runtime._thread_completion_gates.items()))

                def hold_gate():
                    with gate:
                        gate_held.set()
                        release_gate.wait(10)

                def finish_handoff():
                    if runtime._stop_requested.wait(2):
                        # Keep the exact gate occupied through request_stop's
                        # initial observation, then permit real convergence.
                        time.sleep(0.05)
                    release_gate.set()
                    release_handler.set()

                holder = threading.Thread(target=hold_gate)
                holder.start()
                self.assertTrue(gate_held.wait(5))
                if revoke_failure:
                    # Inject only the independent failure; the occupied gate
                    # and active handler belong to a real SDK execution.
                    with runtime._lifecycle_lock:
                        runtime._process_supervisors["test-unconfirmed-supervisor"] = (
                            SimpleNamespace(revoke=lambda _reason: False))
                    self.assertFalse(host.stop(timeout=1.5 if os.name == "nt" else 0.5))
                    self.assertIsNotNone(host._shutdown_error)
                    self.assertIn("termination_unconfirmed", str(host._shutdown_error))
                    self.assertFalse(release_gate.is_set())
                    release_gate.set()
                    release_handler.set()
                    with self.assertRaisesRegex(RuntimeError, "termination_unconfirmed"):
                        host.stop(timeout=10 if os.name == "nt" else 3)
                    return
                elif expire_first:
                    began = time.monotonic()
                    first_timeout = 0.25 if os.name == "nt" else 0.05
                    self.assertFalse(host.stop(timeout=first_timeout))
                    self.assertLess(time.monotonic() - began, 1.0 if os.name == "nt" else 0.5)
                    self.assertIsNone(host._shutdown_error)
                    self.assertFalse(runtime._closed)
                    self.assertFalse(authority.is_set())
                    release_gate.set()
                    release_handler.set()
                else:
                    releaser = threading.Thread(target=finish_handoff)
                    releaser.start()
                self.assertTrue(host.stop(timeout=10 if os.name == "nt" else 3))
                self.assertFalse(authority.is_set())
                self.assertIsNone(host._shutdown_error)
                self.assertEqual(host.health().state, "stopped")
            finally:
                with runtime._lifecycle_lock:
                    runtime._process_supervisors.pop("test-unconfirmed-supervisor", None)
                release_gate.set()
                release_handler.set()
                for thread in (holder, releaser):
                    if thread is not None:
                        thread.join(3)
                host.join(3)
                runtime.close()

    def test_stop_drains_workers_and_closes_runtime(self) -> None:
        from dataclasses import asdict
        import traceback
        from tests._acceptance_evidence import retained_directory
        from tests._storage_evidence import StorageEvidence

        entered = threading.Event()
        release = threading.Event()
        root = retained_directory("sdk-runtime-host-stop-")
        evidence = StorageEvidence(root, self)
        evidence.start(include_kernel=True)
        self.addCleanup(evidence.stop)
        self.addCleanup(evidence.save)

        def blocking_handler(_payload, _context):
            entered.set()
            release.wait(2.0)
            return {"done": True}

        blocking_handler.__execution_kernel_revision__ = "runtime-host-stop-v1"
        runtime = Kernel.open_sqlite(
            root / "kernel.sqlite3", {("blocking", 1): blocking_handler},
            isolation_mode="thread", max_thread_workers=1,
        )
        host = RuntimeHost(runtime, RecordingBridge(), worker_count=1,
                           sweep_interval=0.05, pump_interval=0.01)

        def facts():
            report = host.stop_report
            with runtime._lifecycle_condition:
                recorders = tuple(runtime._retired_recorders)
                contexts = tuple(runtime._retired_observation_contexts)
            return {"health": asdict(host.health()),
                    "stop_report": None if report is None else report.to_dict(),
                    "shutdown_error": repr(host._shutdown_error),
                    "owned_recorders": [{"identity": recorder.identity.to_dict(),
                        "source_id": recorder.source_id,
                        "workers_alive": recorder._owned_workers_alive(),
                        "original_close_deadline": recorder._close_deadline,
                        "receipt": recorder._close_result} for recorder in recorders],
                    "owned_contexts": [{"execution_id": context.lease.execution_id,
                        "initialization_done": context._observation_start_done.is_set(),
                        "observation_closed": context._observation_closed} for context in contexts],
                    "handler_entered": entered.is_set(), "release_set": release.is_set()}

        def close_owned_runtime():
            # Observe the existing coordinator after the original stop result;
            # no second stop call or renewal of its deadline occurs.
            try:
                began = time.monotonic()
                joined = host.join(3.0)
                evidence.save(phase="lifetime-drain", checkpoint={
                    "joined": joined, "elapsed": time.monotonic() - began, **facts()})
            finally:
                try:
                    runtime.close()
                except BaseException as error:
                    evidence.save(phase="cleanup-error", checkpoint={
                        "error_chain": traceback.format_exception(type(error), error, error.__traceback__),
                        **facts()})
                    raise
                finally:
                    evidence.save(phase="after-runtime-close", checkpoint=facts())

        # unittest keeps cleanup errors separate from the original failure.
        # The retained root remains available while SDK storage is owned.
        self.addCleanup(close_owned_runtime)
        command = make_command("host-stop", runtime.registry_revision)
        command = replace(command, handler_id="blocking", timeout_seconds=5.0)
        runtime.submit(command)
        stop_began = None
        try:
            host.start()
            self.assertTrue(entered.wait(1.0))
            stop_began = time.monotonic()
            stopped = host.stop(timeout=3.0)
            elapsed = time.monotonic() - stop_began
            evidence.save(phase="original-stop-return", checkpoint={
                "timeout": 3.0, "stopped": stopped, "elapsed": elapsed, **facts()})
            self.assertTrue(stopped)
            self.assertTrue(host.join(0.1))
            self.assertEqual(host.health().state, "stopped")
            self.assertIsNone(runtime.run_once())
        except BaseException as error:
            evidence.save(phase="original-failure", checkpoint={
                "stop_timeout": 3.0,
                "stop_elapsed": None if stop_began is None else time.monotonic() - stop_began,
                "error_chain": traceback.format_exception(type(error), error, error.__traceback__),
                **facts()})
            raise
        finally:
            release.set()


if __name__ == "__main__":
    unittest.main()
