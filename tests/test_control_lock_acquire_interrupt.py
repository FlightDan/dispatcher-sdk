"""Control-lock ownership across interrupted and nested acquisition."""
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.errors import _ControlAdmissionTimeout


class InterruptAfterAcquire:
    def __init__(self, underlying):
        self.underlying = underlying
        self.calls = 0

    def acquire(self, *args, **kwargs):
        self.calls += 1
        acquired = self.underlying.acquire(*args, **kwargs)
        if acquired:
            raise KeyboardInterrupt('after acquired')
        return acquired

    def release(self):
        return self.underlying.release()

    def _is_owned(self):
        return self.underlying._is_owned()


class DelayedAcquire:
    """Model descheduling after the real lock was acquired, before return."""
    def __init__(self, underlying):
        self.underlying = underlying

    def acquire(self, *args, **kwargs):
        acquired = self.underlying.acquire(*args, **kwargs)
        if acquired:
            time.sleep(.04)
        return acquired

    def release(self):
        return self.underlying.release()

    def _is_owned(self):
        return self.underlying._is_owned()


class ControlLockAcquireInterruptTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.kernel = SQLiteKernel(Path(self.root.name) / 'kernel.sqlite3')
        self.addCleanup(self.kernel.close)

    def busy_timeout(self, connection):
        with self.kernel._busy_timeout_access(connection):
            return connection.execute('PRAGMA busy_timeout').fetchone()[0]

    def test_pre_yield_refusal_records_exact_error_after_release(self):
        original = self.kernel._lock
        self.kernel._lock = DelayedAcquire(original)
        evidence = []
        try:
            with self.assertRaises(_ControlAdmissionTimeout) as caught:
                with self.kernel._control_lock(.01, _admission_failure=evidence):
                    self.fail('expired slice must not yield')
            self.assertEqual(evidence, [(caught.exception, self.kernel._connection)])
            self.assertFalse(original._is_owned())
        finally:
            self.kernel._lock = original

    def test_connection_check_error_does_not_certify_refusal(self):
        evidence = []
        error = _ControlAdmissionTimeout('Kernel control admission budget elapsed')
        with patch.object(self.kernel, '_assert_connection_usable', side_effect=error):
            with self.assertRaises(_ControlAdmissionTimeout) as caught:
                with self.kernel._control_lock(1, _admission_failure=evidence):
                    self.fail('failed connection check must not yield')
        self.assertIs(caught.exception, error)
        self.assertEqual(evidence, [])

    def test_body_error_does_not_certify_refusal(self):
        evidence = []
        error = _ControlAdmissionTimeout('Kernel control admission budget elapsed')
        with self.assertRaises(_ControlAdmissionTimeout) as caught:
            with self.kernel._control_lock(1, _admission_failure=evidence):
                raise error
        self.assertIs(caught.exception, error)
        self.assertEqual(evidence, [])

    def test_cleanup_failure_does_not_certify_pre_yield_refusal(self):
        original = self.kernel._lock
        error = TimeoutError('release cleanup failed')
        class FailedRelease(DelayedAcquire):
            def release(self):
                super().release()
                raise error
        self.kernel._lock = FailedRelease(original)
        evidence = []
        try:
            with self.assertRaises(TimeoutError) as caught:
                with self.kernel._control_lock(.01, _admission_failure=evidence):
                    self.fail('expired slice must not yield')
            self.assertIs(caught.exception, error)
            self.assertEqual(evidence, [])
            self.assertFalse(original._is_owned())
        finally:
            self.kernel._lock = original

    def test_acquired_slice_expiry_keeps_original_retry_window(self):
        kernel = self.kernel
        original = kernel._lock
        kernel._lock = DelayedAcquire(original)
        checks, bodies = [], []
        try:
            with kernel._control_lock(.01, _retry_until=time.monotonic() + 2,
                                      _retry_check=lambda: checks.append(True)):
                bodies.append(True)
            self.assertEqual(bodies, [True])
            self.assertTrue(checks)
            self.assertFalse(original._is_owned())
        finally:
            kernel._lock = original

    def test_acquired_slice_expiry_preserves_original_caller_cutoff(self):
        kernel = self.kernel
        original = kernel._lock
        kernel._lock = DelayedAcquire(original)
        try:
            with kernel._caller_control_deadline(time.monotonic() + .02):
                with self.assertRaises(TimeoutError):
                    with kernel._control_lock(.01, _retry_until=time.monotonic() + 2):
                        self.fail('expired caller must not enter body')
            self.assertFalse(original._is_owned())
        finally:
            kernel._lock = original

    def test_acquired_slice_expiry_preserves_stop_check(self):
        kernel = self.kernel
        original = kernel._lock
        kernel._lock = DelayedAcquire(original)
        stopped = RuntimeError('owner stopped')
        def check():
            raise stopped
        try:
            with self.assertRaises(RuntimeError) as caught:
                with kernel._control_lock(.01, _retry_until=time.monotonic() + 2,
                                          _retry_check=check):
                    self.fail('stopped owner must not enter body')
            self.assertIs(caught.exception, stopped)
            self.assertFalse(original._is_owned())
        finally:
            kernel._lock = original

    def test_actual_acquire_then_interrupt_releases_and_preserves_exception(self):
        kernel = self.kernel
        original = kernel._lock
        wrapper = InterruptAfterAcquire(original)
        kernel._lock = wrapper
        before = self.busy_timeout(kernel._connection)
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'after acquired'):
                with kernel._control_lock(1):
                    self.fail('interrupted acquire must not enter body')
            self.assertFalse(original._is_owned())
            self.assertEqual(wrapper.calls, 1)
            acquired = []
            def other_thread():
                got = original.acquire(timeout=1)
                acquired.append(got)
                if got:
                    original.release()
            thread = threading.Thread(target=other_thread)
            thread.start()
            thread.join(2)
            self.assertEqual(acquired, [True])
            self.assertEqual(self.busy_timeout(kernel._connection), before)
        finally:
            kernel._lock = original

    def test_already_owned_nested_scope_does_not_reacquire_or_release_caller_lock(self):
        kernel = self.kernel
        original = kernel._lock
        wrapper = InterruptAfterAcquire(original)
        original.acquire()
        kernel._lock = wrapper
        try:
            outer_deadline = time.monotonic() + 10
            kernel._control_deadline = outer_deadline
            with kernel._control_lock(1):
                inner_deadline = kernel._control_deadline
                self.assertLess(inner_deadline, outer_deadline)
                self.assertTrue(original._is_owned())
                with kernel._control_lock(3):
                    self.assertEqual(kernel._control_deadline, inner_deadline)
                self.assertEqual(kernel._control_deadline, inner_deadline)
            self.assertEqual(kernel._control_deadline, outer_deadline)
            self.assertEqual(wrapper.calls, 0)
            self.assertTrue(original._is_owned())
        finally:
            kernel._control_deadline = None
            kernel._lock = original
            original.release()

    def test_timeout_restores_exact_connection_and_nested_deadline_on_exception(self):
        kernel = self.kernel
        original = kernel._connection
        replacement = sqlite3.connect(':memory:')
        self.addCleanup(replacement.close)
        with kernel._busy_timeout_access(original):
            original.execute('PRAGMA busy_timeout=1234')
        with self.assertRaisesRegex(ValueError, 'body failure'):
            with kernel._control_lock(2):
                outer_deadline = kernel._control_deadline
                self.assertEqual(self.busy_timeout(original), 0)
                with kernel._control_lock(1):
                    self.assertLess(kernel._control_deadline, outer_deadline)
                self.assertEqual(kernel._control_deadline, outer_deadline)
                kernel._connection = replacement
                raise ValueError('body failure')
        kernel._connection = original
        self.assertIsNone(kernel._control_deadline)
        self.assertEqual(self.busy_timeout(original), 1234)
        self.assertEqual(replacement.execute('PRAGMA busy_timeout').fetchone()[0], 5000)


if __name__ == '__main__':
    unittest.main()
