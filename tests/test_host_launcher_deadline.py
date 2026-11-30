import threading
import time
import unittest
from unittest import mock

from dispatcher_sdk.execution_kernel._host_launcher import HostLauncher


class HostLauncherDeadlineTests(unittest.TestCase):
    def setUp(self):
        self.launcher = HostLauncher()
        self.addCleanup(self.cleanup_launcher)

    def cleanup_launcher(self):
        self.assertTrue(self.launcher.retire_until(time.monotonic() + 2))
        self.launcher._thread.join(2)
        self.assertFalse(self.launcher._thread.is_alive())

    def hold_admission(self):
        entered = threading.Event()
        release = threading.Event()

        def hold():
            with self.launcher._admission_lock:
                entered.set()
                release.wait()

        thread = threading.Thread(target=hold, daemon=True)
        thread.start()
        self.assertTrue(entered.wait(2))
        self.addCleanup(thread.join, 2)
        self.addCleanup(release.set)
        return release, thread

    def test_submit_timeout_does_not_admit_and_same_owner_can_retry(self):
        release, thread = self.hold_admission()
        ran = threading.Event()
        calls = []
        owner = self.launcher.owner(0, lambda: (calls.append(1), ran.set()), 'deadline-owner')

        self.assertFalse(self.launcher.submit_until(owner.begin, owner, time.monotonic() + 0.05))
        self.assertEqual(self.launcher._tasks, [])
        self.assertFalse(owner._admitted)
        release.set()
        thread.join(2)

        self.assertTrue(self.launcher.submit_until(owner.begin, owner, time.monotonic() + 2))
        self.assertTrue(ran.wait(2))
        self.assertEqual(calls, [1])
        self.assertEqual(len(self.launcher._tasks), 1)

    def test_retire_timeout_does_not_close_or_queue_sentinel_and_retry_works(self):
        release, thread = self.hold_admission()
        self.assertFalse(self.launcher.retire_until(time.monotonic() + 0.05))
        self.assertFalse(self.launcher._closed)
        self.assertFalse(self.launcher._retirement_queued)
        release.set()
        thread.join(2)

        self.assertTrue(self.launcher.retire_until(time.monotonic() + 2))
        self.assertTrue(self.launcher._closed)
        self.assertTrue(self.launcher._retirement_queued)

    def test_large_deadline_and_reentrant_expired_deadline(self):
        ran = threading.Event()
        owner = self.launcher.owner(0, ran.set, 'reentrant-owner')
        with self.launcher._admission_lock:
            self.assertTrue(self.launcher.submit_until(owner.begin, owner, time.monotonic() - 1))
        self.assertTrue(ran.wait(2))
        self.assertTrue(self.launcher.retire_until(float('inf')))

    def test_exception_releases_admission_lock(self):
        error = RuntimeError('submission failed')
        with mock.patch.object(self.launcher, 'submit', side_effect=error):
            with self.assertRaisesRegex(RuntimeError, 'submission failed'):
                self.launcher.submit_until(lambda: None, None, time.monotonic() + 2)
        acquired = []

        def attempt():
            result = self.launcher._admission_lock.acquire(timeout=1)
            acquired.append(result)
            if result:
                self.launcher._admission_lock.release()

        thread = threading.Thread(target=attempt)
        thread.start()
        thread.join(2)
        self.assertEqual(acquired, [True])

    def test_interrupted_acquire_releases_only_new_ownership(self):
        class InterruptedAcquire:
            def __init__(self, lock):
                self.lock = lock

            def _is_owned(self):
                return self.lock._is_owned()

            def acquire(self, **kwargs):
                self.lock.acquire(**kwargs)
                raise KeyboardInterrupt()

            def release(self):
                self.lock.release()

        original = self.launcher._admission_lock
        wrapper = InterruptedAcquire(original)
        self.launcher._admission_lock = wrapper
        try:
            for operation in (
                    lambda: self.launcher.submit_until(lambda: None, None, time.monotonic() + 2),
                    lambda: self.launcher.retire_until(time.monotonic() + 2)):
                with self.assertRaises(KeyboardInterrupt):
                    operation()
                self.assertFalse(original._is_owned())
        finally:
            self.launcher._admission_lock = original

        with original:
            with mock.patch.object(self.launcher, 'submit', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    self.launcher.submit_until(lambda: None, None, time.monotonic() + 2)
            self.assertTrue(original._is_owned())
        self.assertFalse(original._is_owned())


if __name__ == '__main__':
    unittest.main()
