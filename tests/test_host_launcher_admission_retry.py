import inspect
import sys
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Bridge, _Runtime


class HostLauncherAdmissionRetryTests(unittest.TestCase):
    def hold_admission(self, host):
        held = threading.Event()
        release = threading.Event()
        def hold():
            with host._stop_launcher._admission_lock:
                held.set()
                release.wait()
        thread = threading.Thread(target=hold)
        thread.start()
        self.assertTrue(held.wait(2))
        self.addCleanup(thread.join, 2)
        self.addCleanup(release.set)
        return release, thread

    def test_prestart_retry_reuses_reserved_owner(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        release, thread = self.hold_admission(host)
        try:
            start = time.monotonic()
            self.assertFalse(host.stop(.05))
            self.assertLess(time.monotonic() - start, .4)
            owner = host._shutdown_owner
            self.assertIsNotNone(owner)
            self.assertEqual(host._stop_launcher._tasks, [])
            release.set()
            thread.join(2)
            self.assertTrue(host.stop(2))
            self.assertIs(host._shutdown_owner, owner)
            self.assertEqual(runtime.closes, 1)
            self.assertEqual(len(host._stop_launcher._tasks), 1)
        finally:
            release.set()
            thread.join(2)
            host._stop_launcher.retire()

    def test_runtime_stop_retry_reuses_reserved_owner(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        release, thread = self.hold_admission(host)
        try:
            self.assertFalse(host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + .05))
            owner = host._runtime_stop_owner
            self.assertEqual(host._stop_launcher._tasks, [])
            release.set()
            thread.join(2)
            self.assertTrue(host._request_runtime_stop_once())
            self.assertIs(host._runtime_stop_owner, owner)
            self.assertEqual(runtime.stop_requests, 1)
            self.assertEqual(len(host._stop_launcher._tasks), 1)
        finally:
            release.set()
            thread.join(2)
            host._stop_launcher.retire()

    def test_timeout_releases_claim_without_reacquiring_host_lock(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        entered = threading.Event()
        release = threading.Event()
        result = []
        def submit_until(*args):
            entered.set()
            self.assertTrue(release.wait(2))
            return False
        def request():
            result.append(host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + .05))
        caller = threading.Thread(target=request)
        try:
            with patch.object(host._stop_launcher, 'submit_until', side_effect=submit_until):
                caller.start()
                self.assertTrue(entered.wait(2))
                with host._lock:
                    release.set()
                    caller.join(1)
                    self.assertFalse(caller.is_alive())
                    self.assertEqual(result, [False])
                    self.assertEqual(host._runtime_stop_submission[0], 'pending')
            self.assertTrue(host._request_runtime_stop_once())
            self.assertEqual(runtime.stop_requests, 1)
        finally:
            release.set()
            caller.join(2)
            host._stop_launcher.retire()

    def test_interrupt_after_claim_publishes_failure(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        source, first_line = inspect.getsourcelines(RuntimeHost._submit_reserved_owner)
        assignment_line = next(first_line + i for i, line in enumerate(source)
                               if 'token[0] = claim' in line)
        marker = KeyboardInterrupt('after claim')
        caught = []

        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code is RuntimeHost._submit_reserved_owner.__code__
                    and frame.f_lineno == assignment_line + 1):
                sys.settrace(None)
                raise marker
            return trace

        try:
            sys.settrace(trace)
            try:
                host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + 1)
            except BaseException as error:
                caught.append(error)
            finally:
                sys.settrace(None)
            self.assertEqual(caught, [marker])
            self.assertEqual(host._runtime_stop_submission[0], 'failed')
            self.assertEqual(host._stop_launcher._tasks, [])
            with self.assertRaises(RuntimeError) as second:
                host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + 1)
            self.assertIs(second.exception.__cause__, marker)
            self.assertEqual(host._stop_launcher._tasks, [])
        finally:
            sys.settrace(None)
            host._stop_launcher.retire()

    def test_interrupt_after_false_does_not_poison_concurrent_retry(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        source, first_line = inspect.getsourcelines(RuntimeHost._submit_reserved_owner)
        publication = next(first_line + i for i, line in enumerate(source)
                           if 'token[0] = "submitted" if submitted else "pending"' in line)
        pending = threading.Event()
        release = threading.Event()
        marker = KeyboardInterrupt('after pre-admission timeout')
        errors = []
        original = host._stop_launcher.submit_until
        first_caller = None

        def submit(function, owner, deadline):
            if threading.current_thread() is first_caller:
                return False
            return original(function, owner, deadline)

        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code is RuntimeHost._submit_reserved_owner.__code__
                    and frame.f_lineno == publication + 1):
                sys.settrace(None)
                pending.set()
                release.wait(2)
                raise marker
            return trace

        def first():
            sys.settrace(trace)
            try:
                host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + 2)
            except BaseException as error:
                errors.append(error)
            finally:
                sys.settrace(None)

        first_caller = threading.Thread(target=first)
        try:
            with patch.object(host._stop_launcher, 'submit_until', side_effect=submit):
                first_caller.start()
                self.assertTrue(pending.wait(2))
                owner = host._runtime_stop_owner
                self.assertTrue(host._request_runtime_stop_once(wait=False,
                                deadline=time.monotonic() + 1))
                release.set()
                first_caller.join(2)
                self.assertFalse(first_caller.is_alive())
                self.assertEqual(errors, [marker])
                self.assertIs(host._runtime_stop_owner, owner)
                self.assertIsNone(host._runtime_stop_submission_failure)
                self.assertFalse(host._runtime_stop_owner_failed)
                self.assertTrue(host._request_runtime_stop_once())
                self.assertEqual(runtime.stop_requests, 1)
                self.assertEqual(len(host._stop_launcher._tasks), 1)
        finally:
            release.set()
            first_caller.join(2)
            host._stop_launcher.retire()

    def test_waiter_retries_when_first_admission_times_out(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        release, holder = self.hold_admission(host)
        results = []
        first = threading.Thread(target=lambda: results.append(
            host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + .05)))
        second = threading.Thread(target=lambda: results.append(
            host._request_runtime_stop_once(wait=False, deadline=time.monotonic() + 1)))
        try:
            first.start()
            limit = time.monotonic() + 1
            while host._runtime_stop_owner is None and time.monotonic() < limit:
                time.sleep(.001)
            owner = host._runtime_stop_owner
            second.start()
            first.join(1)
            self.assertFalse(first.is_alive())
            self.assertEqual(results, [False])
            release.set()
            holder.join(2)
            second.join(2)
            self.assertFalse(second.is_alive())
            self.assertEqual(results, [False, True])
            self.assertIs(host._runtime_stop_owner, owner)
            self.assertTrue(host._request_runtime_stop_once())
            self.assertEqual(runtime.stop_requests, 1)
            self.assertEqual(len(host._stop_launcher._tasks), 1)
        finally:
            release.set()
            first.join(2)
            second.join(2)
            holder.join(2)
            host._stop_launcher.retire()

    def test_completed_stop_retries_launcher_retirement(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        with host._lock:
            host._state = 'stopped'
            host._runtime_close_completed = True
        release, thread = self.hold_admission(host)
        try:
            self.assertFalse(host.stop(.05))
            self.assertEqual(host.stop_report.status, 'completed')
            release.set()
            thread.join(2)
            self.assertTrue(host.stop(2))
            self.assertTrue(host._stop_launcher._retirement_queued)
        finally:
            release.set()
            thread.join(2)
            host._stop_launcher.retire()
