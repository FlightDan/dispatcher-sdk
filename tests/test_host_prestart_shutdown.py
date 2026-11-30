from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
import threading
import time
import unittest
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


def _cleanup(host, runtime, action, *owners):
    primary = sys.exc_info()[1]
    record = {'host': host, 'runtime': runtime, 'owners': owners,
              'primary': primary, 'errors': []}
    _RETAINED.append(record)
    def run():
        try:
            action()
        except BaseException as error:
            record['errors'].append(error)
    worker = threading.Thread(target=run, daemon=True)
    record['worker'] = worker
    try:
        worker.start()
        worker.join(3)
        if worker.is_alive():
            raise TimeoutError('fixture cleanup remains active')
        if record['errors']:
            raise record['errors'][0]
    except BaseException as error:
        record['failure'] = error
        if primary is None or (isinstance(primary, Exception) and not isinstance(error, Exception)):
            raise
    else:
        _RETAINED.remove(record)


def _join_threads(threads):
    for thread in threads:
        # An interrupted start can be unknown.  join raises for never-started
        # owners; retain rather than infer absence in that case.
        thread.join(1)
        if thread.is_alive():
            raise TimeoutError('fixture thread remains active')


class BlockingRuntime:
    def __init__(self, error=None):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.error = error
        self.close_calls = 0

    def run_once(self):
        return None

    def reap(self):
        return []

    def close(self):
        self.close_calls += 1
        self.entered.set()
        self.release.wait()
        if self.error is not None:
            raise self.error


class Bridge:
    def pump(self, **kwargs):
        return None

    def sweep(self, **kwargs):
        return None


class HostPrestartShutdownTests(unittest.TestCase):
    def test_bounded_error_record_does_not_call_exception_hooks(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge())
        calls = []

        class Meta(type):
            @property
            def __name__(cls):
                calls.append('name')
                raise AssertionError('unbounded class hook')

        class Error(RuntimeError, metaclass=Meta):
            @property
            def execution_context(self):
                calls.append('context')
                raise AssertionError('unbounded context hook')

            def __str__(self):
                calls.append('str')
                raise AssertionError('unbounded formatting hook')

        try:
            error = Error('original')
            self.assertTrue(host._record_error('test', error, deadline=time.monotonic() + .1))
            self.assertEqual(calls, [])
            self.assertEqual(host._last_error.error_type, 'BaseException')
            self.assertEqual(host._last_error.message,
                             'Exception details omitted during bounded shutdown')
        finally:
            host.stop(timeout=2)

    def test_later_state_lock_admission_and_reporting_share_deadline(self):
        for operation in ('stop', 'report', 'construction', 'coordinator', 'error', 'record'):
            with self.subTest(operation=operation):
                runtime = BlockingRuntime()
                runtime.release.set()
                host = RuntimeHost(runtime, Bridge())
                entered, release, select_holder = (threading.Event() for _ in range(3))
                results, errors = [], []
                original_begin = host._begin_stop

                def hold():
                    select_holder.wait(2)
                    with host._lock:
                        entered.set()
                        release.wait(2)

                def begin(timeout, **kwargs):
                    admitted = original_begin(timeout, **kwargs)
                    select_holder.set()
                    if not entered.wait(1):
                        raise TimeoutError('state lock holder did not enter')
                    return admitted

                def call():
                    try:
                        if operation == 'stop':
                            result = host.stop(timeout=.03)
                        else:
                            deadline = time.monotonic() + .03
                            if operation == 'report':
                                result = host._finish_stop('completed', deadline=deadline)
                            elif operation == 'construction':
                                result = host._wait_construction(deadline)
                            elif operation == 'error':
                                result = host._raise_shutdown_error(deadline=deadline)
                            elif operation == 'record':
                                result = host._record_error('test', RuntimeError('retained'), deadline=deadline)
                            else:
                                result = host._wait_coordinator_phase('start', deadline)
                        results.append(result)
                    except BaseException as error:
                        errors.append(error)

                holder, caller = threading.Thread(target=hold), threading.Thread(target=call)
                try:
                    holder.start()
                    if operation != 'stop':
                        select_holder.set()
                        self.assertTrue(entered.wait(1))
                    with patch.object(host, '_begin_stop', side_effect=begin):
                        caller.start()
                        caller.join(.2)
                    self.assertFalse(caller.is_alive(), operation)
                    self.assertEqual([], errors)
                    self.assertEqual([False], results)
                    self.assertEqual(0, runtime.close_calls)
                finally:
                    select_holder.set()
                    release.set()
                    holder.join(1)
                    if caller.ident is not None:
                        caller.join(1)
                    _cleanup(host, runtime, lambda: host.stop(timeout=2), holder, caller)
                self.assertEqual(1, runtime.close_calls)

    def test_unconfirmed_error_selection_cannot_report_stop_success(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge())
        try:
            with patch.object(host, '_raise_shutdown_error', return_value=False) as select_error:
                self.assertFalse(host.stop(timeout=1))
                self.assertIsNotNone(select_error.call_args.kwargs['deadline'])
            self.assertTrue(host.stop(timeout=1))
            self.assertEqual(1, runtime.close_calls)
        finally:
            _cleanup(host, runtime, lambda: host.stop(timeout=2))

    def test_initial_stop_admission_accepts_large_finite_deadline(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge())
        try:
            self.assertTrue(host._begin_stop(1e100, deadline=time.monotonic() + 1e100))
            self.assertFalse(host._lock._is_owned())
        finally:
            _cleanup(host, runtime, lambda: host.stop(timeout=2))

    def test_stop_deadline_includes_initial_state_lock_admission(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge())
        entered, release = threading.Event(), threading.Event()
        results, errors = [], []

        def hold():
            with host._lock:
                entered.set()
                release.wait(3)

        def stop():
            try:
                started = time.monotonic()
                results.append((host.stop(timeout=.03), time.monotonic() - started))
            except BaseException as error:
                errors.append(error)

        holder = threading.Thread(target=hold)
        caller = threading.Thread(target=stop)
        try:
            holder.start()
            self.assertTrue(entered.wait(1))
            caller.start()
            caller.join(.2)
            self.assertFalse(caller.is_alive(), 'stop exceeded its lock admission deadline')
            self.assertEqual([], errors)
            self.assertEqual(False, results[0][0])
            self.assertLess(results[0][1], .15)
            self.assertEqual(0, runtime.close_calls)
        finally:
            release.set()
            holder.join(1)
            if caller.ident is not None:
                caller.join(1)
            _cleanup(host, runtime, lambda: host.stop(timeout=2), holder, caller)
        self.assertEqual(1, runtime.close_calls)

    def test_simultaneous_prestart_stop_callers_share_owner(self):
        runtime = BlockingRuntime()
        host = RuntimeHost(runtime, Bridge())
        barrier = threading.Barrier(3)
        results = []
        def stop():
            barrier.wait(timeout=2)
            results.append(host.stop(timeout=.05))
        callers = [threading.Thread(target=stop) for _ in range(2)]
        try:
            for caller in callers:
                caller.start()
            barrier.wait(timeout=2)
            for caller in callers:
                caller.join(1)
                self.assertFalse(caller.is_alive())
            self.assertEqual(results, [False, False])
            self.assertEqual(runtime.close_calls, 1)
            runtime.release.set()
            self.assertTrue(host.stop(timeout=1))
            self.assertEqual(runtime.close_calls, 1)
        finally:
            runtime.release.set()
            barrier.abort()
            def cleanup():
                _join_threads(callers)
                if not host.join(1):
                    raise TimeoutError('host shutdown remains active')
            _cleanup(host, runtime, cleanup, barrier, callers)

    def test_shutdown_owner_start_failure_retains_uncertain_owner(self):
        runtime = BlockingRuntime()
        host = RuntimeHost(runtime, Bridge())
        original_start = start_host_owner_or_thread
        attempts = []
        failure = RuntimeError('cannot start owner')
        def fail_before_start(thread):
            attempts.append(thread)
            raise failure
        try:
            with patch_host_start( new=fail_before_start):
                self.assertFalse(host.stop(timeout=.1))
            self.assertEqual(len(attempts), 1)
            self.assertIs(host._shutdown_owner, attempts[0])
            self.assertEqual(runtime.close_calls, 0)
            self.assertEqual(host.stop_report.status, 'timed_out')
            self.assertFalse(host.stop_report.can_continue_waiting)
            self.assertEqual(host.stop_report.errors[-1].source, 'shutdown_owner_start')
            for _ in range(2):
                self.assertFalse(host.stop(timeout=0))
                self.assertIs(host._shutdown_owner, attempts[0])
                self.assertEqual(runtime.close_calls, 0)
        finally:
            # Only this injection proves the exact owner was never started.
            # Starting it here is fixture disposal, not SDK recovery.
            runtime.release.set()
            if attempts:
                def cleanup():
                    original_start(attempts[0])
                    _join_threads(attempts)
                _cleanup(host, runtime, cleanup, attempts)

    def test_concurrent_waiters_retain_owner_after_start_failure(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge())
        begun = threading.Barrier(2)
        original_begin = host._begin_stop
        original_start = start_host_owner_or_thread
        attempts, results = [], []
        def begin(timeout, **kwargs):
            admitted = original_begin(timeout, **kwargs)
            begun.wait(timeout=2)
            return admitted
        def start(thread):
            if thread.name == 'runtime-host-shutdown':
                attempts.append(thread)
                if len(attempts) == 1:
                    raise RuntimeError('first owner failed')
            return original_start(thread)
        def stop():
            try:
                results.append(host.stop(timeout=1))
            except RuntimeError as exc:
                results.append(str(exc))
        callers = [threading.Thread(target=stop) for _ in range(2)]
        try:
            with patch.object(host, '_begin_stop', side_effect=begin), \
                 patch_host_start( autospec=True, side_effect=start):
                for caller in callers:
                    caller.start()
                for caller in callers:
                    caller.join(2)
                    self.assertFalse(caller.is_alive())
            self.assertCountEqual(results, [False, False])
            self.assertEqual(len(attempts), 1)
            self.assertIs(host._shutdown_owner, attempts[0])
            self.assertEqual(runtime.close_calls, 0)
            self.assertEqual(host.stop_report.status, 'timed_out')
        finally:
            # Fixture-only disposal: the injected first start never launched it.
            begun.abort()
            def cleanup():
                _join_threads(callers)
                if attempts:
                    original_start(attempts[0])
                    _join_threads(attempts)
            _cleanup(host, runtime, cleanup, begun, callers, attempts)

    def test_revocation_owner_start_failure_does_not_close_runtime(self):
        runtime = BlockingRuntime()
        runtime.release.set()
        host = RuntimeHost(runtime, Bridge(), worker_count=1, pump_interval=.01)
        real_start = start_host_owner_or_thread
        revocation_quiescent = False
        revocation_failure = RuntimeError('cannot start revocation owner')
        def start(thread):
            if thread.name == 'runtime-host-stop-request':
                raise revocation_failure
            return real_start(thread)
        try:
            host.start()
            with patch_host_start( autospec=True, side_effect=start):
                try:
                    host.stop(timeout=.2)
                except RuntimeError as error:
                    self.assertTrue(
                        error is revocation_failure
                        or error.__cause__ is revocation_failure
                    )
                    self.assertEqual(host.stop_report.status, 'failed')
                self.assertTrue(host.join(1))
                revocation_quiescent = True
            with self.assertRaisesRegex(RuntimeError, 'cannot start revocation owner'):
                host.stop(timeout=1)
            self.assertEqual(host.stop_report.status, 'failed')
            self.assertEqual(runtime.close_calls, 0)
        finally:
            # This test runtime has no active work; release its executor.
            def cleanup():
                if not revocation_quiescent:
                    # A failure before the test's stop callers run must still
                    # signal the coordinator.  The injected owner start can
                    # surface directly or through _raise_shutdown_error.
                    try:
                        stopped = host.stop(timeout=1)
                    except RuntimeError as error:
                        if not (
                            error is revocation_failure
                            or error.__cause__ is revocation_failure
                        ):
                            raise
                    else:
                        if not stopped:
                            raise TimeoutError('fixture host shutdown remains active')
                    if not host.join(1):
                        raise TimeoutError('fixture coordinator cleanup is unconfirmed')
                host._shutdown_resources()
            _cleanup(host, runtime, cleanup)

    def test_running_stop_bounds_blocked_revocation_and_waits_before_close(self):
        class Runtime:
            def __init__(self):
                self.started = threading.Event()
                self.request_entered = threading.Event()
                self.release = threading.Event()
                self.requests = 0
                self.closes = 0

            def run_once(self): return None
            def reap(self): self.started.set(); return []
            def request_stop(self):
                self.requests += 1
                self.request_entered.set()
                self.release.wait()
            def close(self): self.closes += 1

        runtime = Runtime()
        host = RuntimeHost(runtime, Bridge(), worker_count=1, pump_interval=.01)
        barrier = threading.Barrier(3)
        callers = []
        try:
            host.start()
            self.assertTrue(runtime.started.wait(1))
            results = []
            def stop():
                barrier.wait(timeout=2)
                results.append(host.stop(timeout=.05))
            callers = [threading.Thread(target=stop) for _ in range(2)]
            for caller in callers:
                caller.start()
            started = time.monotonic()
            barrier.wait(timeout=2)
            for caller in callers:
                caller.join(1)
                self.assertFalse(caller.is_alive())
            self.assertLess(time.monotonic() - started, .5)
            self.assertEqual(results, [False, False])
            self.assertTrue(runtime.request_entered.wait(1))
            self.assertEqual(runtime.closes, 0)
            self.assertFalse(host.stop(timeout=0))
            self.assertEqual(runtime.requests, 1)
            runtime.release.set()
            self.assertTrue(host.stop(timeout=1))
            self.assertEqual((runtime.requests, runtime.closes), (1, 1))
        finally:
            runtime.release.set()
            barrier.abort()
            def cleanup():
                # A failed assertion before either stop caller reaches the
                # host must not leave the non-daemon coordinator running.
                host.stop(timeout=0)
                _join_threads(callers)
                if not host.join(1):
                    raise TimeoutError('host shutdown remains active')
            _cleanup(host, runtime, cleanup, barrier, callers)

    def test_deadline_retains_single_owner_and_later_stop_completes(self):
        runtime = BlockingRuntime()
        host = RuntimeHost(runtime, Bridge())
        try:
            started = time.monotonic()
            self.assertFalse(host.stop(timeout=.05))
            self.assertLess(time.monotonic() - started, .5)
            self.assertTrue(runtime.entered.wait(1))
            self.assertEqual(host.stop_report.status, 'timed_out')
            self.assertTrue(host.stop_report.can_continue_waiting)
            self.assertFalse(host.stop(timeout=0))
            self.assertEqual(runtime.close_calls, 1)
            runtime.release.set()
            self.assertTrue(host.stop(timeout=1))
            self.assertEqual(host.stop_report.status, 'completed')
            self.assertEqual(runtime.close_calls, 1)
        finally:
            runtime.release.set()
            def cleanup():
                if not host.join(1):
                    raise TimeoutError('host shutdown remains active')
            _cleanup(host, runtime, cleanup)

    def test_delayed_close_failure_is_preserved_for_later_callers(self):
        runtime = BlockingRuntime(OSError('close failed'))
        host = RuntimeHost(runtime, Bridge())
        try:
            self.assertFalse(host.stop(timeout=0))
            self.assertTrue(runtime.entered.wait(1))
            runtime.release.set()
            with self.assertRaisesRegex(RuntimeError, 'close failed'):
                host.stop(timeout=1)
            with self.assertRaisesRegex(RuntimeError, 'close failed'):
                host.stop(timeout=1)
            self.assertEqual(host.stop_report.status, 'failed')
            self.assertEqual(runtime.close_calls, 1)
        finally:
            runtime.release.set()
            def cleanup():
                if not host.join(1):
                    raise TimeoutError('host shutdown remains active')
            _cleanup(host, runtime, cleanup)


if __name__ == '__main__':
    unittest.main()
