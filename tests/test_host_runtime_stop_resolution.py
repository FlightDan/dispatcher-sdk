from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
"""Revocation entry cannot stand in for resolution of its start caller."""
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Bridge, _Runtime


class NoTracebackError(RuntimeError):
    def with_traceback(self, traceback):
        raise AssertionError('custom traceback method must not run')


class RuntimeStopResolutionTests(unittest.TestCase):
    def test_finite_stop_rethrows_original_submission_interrupt(self):
        class Interrupt(KeyboardInterrupt):
            def with_traceback(self, traceback):
                raise AssertionError('custom traceback method must not run')

        for revocation in (False, True):
            with self.subTest(revocation=revocation):
                runtime = _Runtime()
                host = RuntimeHost(runtime, _Bridge())
                original = Interrupt('submission interrupted')
                caught = None
                try:
                    with patch.object(host._stop_launcher, 'submit', side_effect=original):
                        try:
                            if revocation:
                                host._request_runtime_stop_once(wait=False,
                                    deadline=time.monotonic() + .1)
                            else:
                                host.stop(timeout=.1)
                        except BaseException as error:
                            caught = error
                    self.assertIs(caught, original)
                    self.assertEqual(runtime.closes, 0)
                finally:
                    host._stop_launcher.retire()
                    host._stop_launcher._thread.join(2)
                    self.assertFalse(host._stop_launcher._thread.is_alive())

    def test_executed_owner_cannot_resolve_ambiguous_submission(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        entered_submit, fail_submit, waiter_done = (threading.Event() for _ in range(3))
        original_submit = host._stop_launcher.submit
        marker = NoTracebackError('queued submission later failed')
        errors = {}

        def submit(*args):
            original_submit(*args)
            entered_submit.set()
            if not fail_submit.wait(2):
                raise TimeoutError('submit resolution gate')
            raise marker

        def request(name):
            try:
                host._request_runtime_stop_once(wait=True)
            except BaseException as error:
                errors[name] = error
            finally:
                if name == 'waiter':
                    waiter_done.set()

        first = threading.Thread(target=request, args=('first',))
        waiter = threading.Thread(target=request, args=('waiter',))
        try:
            with patch.object(host._stop_launcher, 'submit', side_effect=submit):
                first.start()
                self.assertTrue(entered_submit.wait(1))
                self.assertTrue(host._runtime_stop_owner_entered.wait(1))
                host._runtime_stop_owner.join(1)
                self.assertFalse(host._runtime_stop_owner.is_alive())
                waiter.start()
                self.assertFalse(waiter_done.wait(.1), 'owner exit resolved an unresolved submit')
                self.assertFalse(host._runtime_stop_submission_resolved)
                fail_submit.set()
                first.join(2)
                waiter.join(2)
                self.assertFalse(first.is_alive())
                self.assertFalse(waiter.is_alive())
                self.assertIs(errors['first'], marker)
                self.assertIs(errors['waiter'].__cause__, marker)
                self.assertEqual(1, runtime.stop_requests)
                self.assertEqual(0, runtime.closes)
        finally:
            fail_submit.set()
            for caller in (first, waiter):
                if caller.ident is not None:
                    caller.join(2)
            host._stop_launcher.retire()
            host._stop_launcher._thread.join(2)
            self.assertFalse(host._stop_launcher._thread.is_alive())

    def test_submission_failure_survives_bounded_publication_and_reaches_waiter(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        submitted, fail_submit, waiter_waiting = (threading.Event() for _ in range(3))
        marker = NoTracebackError('submission acknowledgement lost')
        errors = {}
        actual_wait = host._runtime_stop_owner_entered.wait

        def submit(*args):
            submitted.set()
            if not fail_submit.wait(2):
                raise TimeoutError('submission failure gate')
            raise marker

        def wait(timeout=None):
            if threading.current_thread().name == 'existing-stop-waiter':
                waiter_waiting.set()
            return actual_wait(timeout)

        def request(name, finite):
            try:
                host._request_runtime_stop_once(wait=not finite,
                    deadline=time.monotonic() + .15 if finite else None)
            except BaseException as error:
                errors[name] = error

        first = threading.Thread(target=request, args=('first', True))
        waiter = threading.Thread(target=request, args=('waiter', False), name='existing-stop-waiter')
        try:
            with patch.object(host._stop_launcher, 'submit', side_effect=submit), \
                 patch.object(host._runtime_stop_owner_entered, 'wait', side_effect=wait):
                first.start()
                self.assertTrue(submitted.wait(1))
                exact_owner = host._runtime_stop_owner
                waiter.start()
                self.assertTrue(waiter_waiting.wait(1))
                with host._lock:
                    fail_submit.set()
                    first.join(.4)
                    self.assertFalse(first.is_alive(), 'failure publication exceeded deadline')
                    self.assertIs(errors.get('first'), marker)
                    self.assertIs(host._runtime_stop_submission_failure[0], exact_owner)
                    self.assertIs(host._runtime_stop_submission_failure[1], marker)
                    self.assertEqual(0, runtime.closes)
                waiter.join(1)
                self.assertFalse(waiter.is_alive(), 'existing waiter missed published failure')
                self.assertIs(errors['waiter'].__cause__, marker)
                self.assertIs(host._runtime_stop_owner, exact_owner)
                self.assertTrue(host._runtime_stop_owner_failed)
                self.assertTrue(host._runtime_stop_start_published)
                self.assertIsNone(host._runtime_stop_submission_failure)
        finally:
            fail_submit.set()
            for caller in (first, waiter):
                if caller.ident is not None:
                    caller.join(2)
            host._stop_launcher.retire()
            host._stop_launcher._thread.join(2)
            self.assertFalse(host._stop_launcher._thread.is_alive())

    def exercise_start_failure(self, *, after_entry):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        original_start = start_host_owner_or_thread
        gate, release, waiter_started, waiter_done = (
            threading.Event() for _ in range(4))
        original = RuntimeError('revocation start failed')
        errors, owners = {}, []

        def start(thread):
            if thread.name != 'runtime-host-stop-request':
                return original_start(thread)
            owners.append(thread)
            if after_entry:
                original_start(thread)
                thread.join(2)
                if thread.is_alive():
                    raise TimeoutError('revocation worker did not finish')
            gate.set()
            if not release.wait(5):
                raise TimeoutError('start-result gate was not released')
            raise original

        def call(name, wait):
            if wait:
                waiter_started.set()
            try:
                host._request_runtime_stop_once(wait=wait)
            except BaseException as error:
                errors[name] = error
            finally:
                if wait:
                    waiter_done.set()

        first = threading.Thread(target=call, args=('first', True), daemon=True)
        waiter = threading.Thread(target=call, args=('waiter', True), daemon=True)
        try:
            with patch_host_start( start):
                first.start()
                self.assertTrue(gate.wait(2))
                waiter.start()
                self.assertTrue(waiter_started.wait(2))
                self.assertFalse(waiter_done.wait(.1), 'entry alone resolved start')
                self.assertFalse(host._runtime_stop_start_published)
                self.assertEqual(runtime.stop_requests, int(after_entry))
                release.set()
                first.join(3)
                waiter.join(3)
        finally:
            release.set()
            for caller in (first, waiter):
                if caller.ident is not None:
                    caller.join(3)
        self.assertFalse(first.is_alive())
        self.assertFalse(waiter.is_alive(), 'start failure left entry waiter blocked')
        self.assertIs(errors['first'].__cause__, original)
        self.assertIs(errors['waiter'].__cause__, original)
        self.assertTrue(host._runtime_stop_start_published)
        self.assertTrue(host._runtime_stop_owner_failed)
        self.assertEqual(len(owners), 1)
        self.assertIs(host._runtime_stop_owner, owners[0])
        self.assertEqual(runtime.closes, 0)

    def test_failure_before_entry_releases_concurrent_waiter(self):
        self.exercise_start_failure(after_entry=False)

    def test_late_start_failure_is_not_hidden_by_worker_completion(self):
        self.exercise_start_failure(after_entry=True)
