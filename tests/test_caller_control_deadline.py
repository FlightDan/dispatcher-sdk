"""Caller cutoffs remain local and cannot be extended by nested operations."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from dispatcher_sdk.execution_kernel import SQLiteKernel


class CallerControlDeadlineTests(unittest.TestCase):
    def test_nested_scope_keeps_earliest_cutoff_and_restores_after_error(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'kernel.db') as kernel:
                cutoff = time.monotonic() - 1
                with self.assertRaisesRegex(RuntimeError, 'scope failure'):
                    with kernel._caller_control_deadline(cutoff):
                        with kernel._caller_control_deadline(time.monotonic() + 10):
                            with self.assertRaises(TimeoutError):
                                with kernel._control_lock(None):
                                    self.fail('expired caller admitted')
                        raise RuntimeError('scope failure')
                with kernel._control_lock(1):
                    self.assertIsNotNone(kernel._control_deadline)

    def test_deadline_does_not_affect_other_kernel_or_thread(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'one.db') as one, SQLiteKernel(Path(directory) / 'two.db') as two:
                results = []
                def other_thread():
                    try:
                        with one._control_lock(1):
                            results.append('admitted')
                    except BaseException as error:
                        results.append(type(error).__name__)
                with one._caller_control_deadline(time.monotonic() - 1):
                    with two._control_lock(1):
                        pass
                    thread = threading.Thread(target=other_thread)
                    thread.start()
                    thread.join(2)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(results, ['admitted'])
                    with self.assertRaises(TimeoutError):
                        with one._control_lock(None):
                            pass

    def test_expired_scope_preserves_preexisting_lock_ownership(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'kernel.db') as kernel:
                with kernel._lock:
                    with kernel._caller_control_deadline(time.monotonic() - 1):
                        with self.assertRaises(TimeoutError):
                            with kernel._control_lock(1):
                                pass
                    self.assertTrue(kernel._lock._is_owned())
                self.assertFalse(kernel._lock._is_owned())

    def test_read_lock_uses_caller_cutoff_and_releases_after_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'kernel.db') as kernel:
                held, release = threading.Event(), threading.Event()
                def holder():
                    with kernel._lock:
                        held.set()
                        release.wait(2)
                thread = threading.Thread(target=holder)
                thread.start()
                try:
                    self.assertTrue(held.wait(1))
                    began = time.monotonic()
                    with kernel._caller_control_deadline(began + .03):
                        with self.assertRaises(TimeoutError):
                            with kernel._read_lock():
                                self.fail('blocked read admitted')
                    self.assertLess(time.monotonic() - began, .15)
                finally:
                    release.set()
                    thread.join(2)
                with kernel._read_lock():
                    pass
