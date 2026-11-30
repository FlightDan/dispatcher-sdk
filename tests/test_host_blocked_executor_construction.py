"""A finite stop retains startup while executor construction is unfinished."""
import threading
import time
import unittest
import inspect
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import host as host_module
from dispatcher_sdk.execution_kernel.host import RuntimeHost


class _Runtime:
    def __init__(self):
        self.closes = 0

    def run_once(self):
        return None

    def reap(self):
        return []

    def close(self):
        self.closes += 1


class _Bridge:
    def pump(self, *, limit):
        return None

    def sweep(self, *, limit):
        return None


class HostBlockedExecutorConstructionTests(unittest.TestCase):
    def test_interrupted_ambiguous_coordinator_attempt_retains_owner(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        source, first_line = inspect.getsourcelines(RuntimeHost.start)
        target = next(first_line + i for i, line in enumerate(source)
                      if line.strip() == 'self._coordinator.start()')
        failure = KeyboardInterrupt('coordinator launch interrupted')
        notification_failure = RuntimeError('start notification failed')

        def trace(frame, event, arg):
            if (frame.f_code is RuntimeHost.start.__code__ and event == 'line'
                    and frame.f_lineno == target):
                raise failure
            return trace

        try:
            with patch.object(host._coordinator_start_resolved, 'set', side_effect=notification_failure):
                sys.settrace(trace)
                with self.assertRaises(KeyboardInterrupt) as caught:
                    host.start()
        finally:
            sys.settrace(None)
        self.assertIs(caught.exception, failure)
        self.assertIs(failure._runtime_host_diagnostic_peer, notification_failure)
        self.assertTrue(host._coordinator_start_published)
        self.assertFalse(host.stop(timeout=.1))
        self.assertEqual(runtime.closes, 0)
        # This fixture injected before the actual call; only it can prove the
        # retained owner never started and may be started for test disposal.
        host._coordinator.start()
        self.assertTrue(host.stop(timeout=3))
        self.assertEqual(runtime.closes, 1)

    def test_interrupted_reservation_resolves_for_stop(self):
        source, first_line = inspect.getsourcelines(RuntimeHost.start)
        for marker, notification_failure in (('self._state = "starting"', False),
                                              ('if construct:', False),
                                              ('if construct:', True),
                                              ('if pending_start:', False)):
            with self.subTest(marker=marker, notification_failure=notification_failure):
                runtime = _Runtime()
                host = RuntimeHost(runtime, _Bridge())
                target = next(first_line + i for i, line in enumerate(source)
                              if line.strip() == marker)
                failure = KeyboardInterrupt('startup reservation interrupted')

                def trace(frame, event, arg):
                    if (frame.f_code is RuntimeHost.start.__code__ and event == 'line'
                            and frame.f_lineno == target):
                        raise failure
                    return trace

                try:
                    with patch.object(host._startup_construction_done, 'set',
                                      side_effect=RuntimeError('notification') if notification_failure else None,
                                      wraps=None if notification_failure else host._startup_construction_done.set):
                        sys.settrace(trace)
                        with self.assertRaises(KeyboardInterrupt) as caught:
                            host.start()
                finally:
                    sys.settrace(None)
                self.assertIs(caught.exception, failure)
                self.assertTrue(host._startup_construction_published)
                self.assertTrue(host.stop(timeout=1))
                self.assertEqual(runtime.closes, 1)

    def test_interrupted_executor_publication_retains_and_drains_exact_executor(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        release, worker_entered, interrupted = (threading.Event() for _ in range(3))
        allocated, outcomes = [], []
        real_constructor = host_module.ThreadPoolExecutor
        source, first_line = inspect.getsourcelines(RuntimeHost.start)
        publication_line = next(first_line + i for i, line in enumerate(source)
                                if 'with self._lock:' in line and i > 0
                                and 'Publish each constructed resource' in source[i - 1])

        def constructor(*args, **kwargs):
            executor = real_constructor(*args, **kwargs)
            allocated.append(executor)
            executor.submit(lambda: (worker_entered.set(), release.wait(5)))
            self.assertTrue(worker_entered.wait(2))
            return executor

        def trace(frame, event, arg):
            if (frame.f_code is RuntimeHost.start.__code__ and event == 'line'
                    and frame.f_lineno == publication_line):
                interrupted.set()
                raise KeyboardInterrupt('interrupted executor handoff')
            return trace

        def start():
            sys.settrace(trace)
            try:
                host.start()
            except BaseException as error:
                outcomes.append(error)
            finally:
                sys.settrace(None)

        caller = threading.Thread(target=start, daemon=True)
        with patch.object(host_module, 'ThreadPoolExecutor', side_effect=constructor):
            try:
                caller.start()
                self.assertTrue(worker_entered.wait(2))
                self.assertTrue(interrupted.wait(2))
                self.assertFalse(host.stop(timeout=.1))
                self.assertEqual(runtime.closes, 0)
                self.assertIs(host._executor, allocated[0])
            finally:
                release.set()
                caller.join(5)
            self.assertTrue(host.stop(timeout=3))
        self.assertFalse(caller.is_alive())
        self.assertIsInstance(outcomes[0], KeyboardInterrupt)
        self.assertEqual(runtime.closes, 1)
        self.assertTrue(all(not thread.is_alive() for thread in allocated[0]._threads))

    def test_construction_notification_failure_cleans_unstarted_coordinator(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        failure = RuntimeError('construction notification failed')
        with patch.object(host._startup_construction_done, 'set', side_effect=failure):
            with self.assertRaises(RuntimeError) as caught:
                host.start()
        self.assertIs(caught.exception, failure)
        self.assertTrue(host.stop(timeout=1))
        self.assertEqual(runtime.closes, 1)

    def test_constructor_reentrant_stop_does_not_close_during_construction(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        real_constructor = host_module.ThreadPoolExecutor
        outcomes = []

        def constructor(*args, **kwargs):
            outcomes.append(host.stop(timeout=.1))
            outcomes.append(runtime.closes)
            return real_constructor(*args, **kwargs)

        with patch.object(host_module, 'ThreadPoolExecutor', side_effect=constructor):
            with self.assertRaises(RuntimeError):
                host.start()
        self.assertEqual(outcomes, [False, 0])
        self.assertTrue(host.stop(timeout=3))
        self.assertEqual(runtime.closes, 1)

    def test_failed_constructor_releases_waiters_and_closes_once(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        entered, release, waiting = (threading.Event() for _ in range(3))
        failure = RuntimeError('executor construction failed')
        outcomes = {}
        original_wait = host._startup_construction_done.wait

        def constructor(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test did not release executor constructor')
            raise failure

        def wait(timeout=None):
            if threading.current_thread() is second:
                waiting.set()
            return original_wait(timeout)

        def start(label):
            try:
                host.start()
            except BaseException as error:
                outcomes[label] = error

        first = threading.Thread(target=start, args=('first',), daemon=True)
        second = threading.Thread(target=start, args=('second',), daemon=True)
        with patch.object(host_module, 'ThreadPoolExecutor', side_effect=constructor), \
                patch.object(host._startup_construction_done, 'wait', side_effect=wait):
            try:
                first.start()
                self.assertTrue(entered.wait(2))
                second.start()
                self.assertTrue(waiting.wait(2))
                self.assertFalse(host.stop(timeout=.1))
                self.assertEqual(runtime.closes, 0)
            finally:
                release.set()
                first.join(6)
                second.join(6)
            self.assertTrue(host.stop(timeout=3))
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertIs(outcomes['first'], failure)
        self.assertIs(outcomes['second'], failure)
        self.assertEqual(runtime.closes, 1)

    def test_stop_during_constructor_and_concurrent_start(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        entered, release, stop_done, second_done = (threading.Event() for _ in range(4))
        results = {}
        real_constructor = host_module.ThreadPoolExecutor

        def constructor(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test did not release executor constructor')
            return real_constructor(*args, **kwargs)

        def start(label, done=None):
            try:
                host.start()
                results[label] = 'started'
            except BaseException as error:
                results[label] = error
            finally:
                if done is not None:
                    done.set()

        def stop():
            started = time.monotonic()
            try:
                results['stop'] = host.stop(timeout=.1)
            except BaseException as error:
                results['stop_error'] = error
            finally:
                results['elapsed'] = time.monotonic() - started
                stop_done.set()

        first = threading.Thread(target=start, args=('first',), daemon=True)
        second = threading.Thread(target=start, args=('second', second_done), daemon=True)
        stopper = threading.Thread(target=stop, daemon=True)
        with patch.object(host_module, 'ThreadPoolExecutor', side_effect=constructor):
            try:
                first.start()
                self.assertTrue(entered.wait(2))
                second.start()
                stopper.start()
                bounded = stop_done.wait(.8)
                second_started_early = results.get('second') == 'started'
                closes_before_release = runtime.closes
            finally:
                release.set()
                for thread in (first, second, stopper):
                    if thread.ident is not None:
                        thread.join(6)
                cleaned = host.stop(timeout=3)
        self.assertTrue(all(not thread.is_alive() for thread in (first, second, stopper)))
        self.assertTrue(cleaned)
        self.assertEqual(runtime.closes, 1)
        self.assertFalse(second_started_early)
        self.assertEqual(closes_before_release, 0)
        self.assertTrue(bounded, 'finite stop blocked on executor construction')
        self.assertNotIn('stop_error', results)
        self.assertIs(results['stop'], False)
        self.assertLess(results['elapsed'], .35)


if __name__ == '__main__':
    unittest.main()
