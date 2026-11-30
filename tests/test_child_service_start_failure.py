"""Child startup interruption keeps the exact original owners."""
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import Future
from contextlib import contextmanager
import threading
import time
import unittest
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.children import ChildService


_RETAINED = []


class ChildServiceStartFailureTests(unittest.TestCase):
    def make_service(self):
        service = ChildService(SimpleNamespace(), SimpleNamespace(source_id="startup-test"))
        # Use the actual coordinator thread without requiring a backing store.
        service._coordinate = service._stop.wait
        _RETAINED.append(service)
        return service

    def test_actual_worker_started_then_start_raises(self):
        service = self.make_service()
        original_start = threading.Thread.start
        failure = RuntimeError("after start")
        attempts = []

        def interrupted(thread):
            if thread.name == "sdk-child-coordinator":
                attempts.append(thread)
                original_start(thread)
                raise failure
            original_start(thread)

        try:
            with patch.object(threading.Thread, "start", interrupted):
                with self.assertRaises(RuntimeError) as raised:
                    service.start()
                self.assertIs(raised.exception, failure)
                self.assertTrue(service._thread_entered.wait(2))
                thread, pool, revocations = service._thread, service._pool, service._revocation_pool
                self.assertIs(thread, attempts[0])
                with self.assertRaises(RuntimeError):
                    service.start()
                self.assertIs(service._thread, thread)
                self.assertIs(service._pool, pool)
                self.assertIs(service._revocation_pool, revocations)
                self.assertEqual(attempts, [thread])
        finally:
            report = service.close(timeout_seconds=2)
        self.assertFalse(report["startup_pending"])
        self.assertFalse(thread.is_alive())
        self.assertFalse(service._close_pending())
        with self.assertRaises(RuntimeError):
            service.start()
        _RETAINED.remove(service)

    def test_prelaunch_failure_remains_unknown_and_owned(self):
        service = self.make_service()
        failure = RuntimeError("before start")
        attempts = []
        original_start = threading.Thread.start

        def interrupted(thread):
            if thread.name == "sdk-child-coordinator":
                attempts.append(thread)
                raise failure
            original_start(thread)

        with patch.object(threading.Thread, "start", interrupted):
            with self.assertRaises(RuntimeError) as raised:
                service.start()
            self.assertIs(raised.exception, failure)
            thread, pool, revocations = service._thread, service._pool, service._revocation_pool
            self.assertIs(thread, attempts[0])
            with self.assertRaises(RuntimeError):
                service.start()
            self.assertEqual(attempts, [thread])
        report = service.close(timeout_seconds=2)
        self.assertTrue(report["startup_pending"])
        self.assertTrue(service._close_pending())
        self.assertIs(service._thread, thread)
        self.assertIs(service._pool, pool)
        self.assertIs(service._revocation_pool, revocations)
        self.assertIn(service, _RETAINED)
        with self.assertRaises(RuntimeError):
            service.start()

    def test_second_pool_constructor_failure_retains_first_pool(self):
        service = self.make_service()
        failure = RuntimeError("second pool constructor")
        pools = []

        def construct(*args, **kwargs):
            if pools:
                raise failure
            pool = ThreadPoolExecutor(*args, **kwargs)
            pools.append(pool)
            return pool

        with patch("dispatcher_sdk.execution_kernel.children.ThreadPoolExecutor", construct):
            with self.assertRaises(RuntimeError) as raised:
                service.start()
            self.assertIs(raised.exception, failure)
            with self.assertRaises(RuntimeError):
                service.start()
        self.assertIs(service._pool, pools[0])
        self.assertTrue(service.close(timeout_seconds=2)["startup_pending"])
        self.assertTrue(service._close_pending())
        self.assertIn(service, _RETAINED)

    def test_close_during_start_reports_pending_and_joins_original(self):
        service = self.make_service()
        entered, release = threading.Event(), threading.Event()
        original_start = threading.Thread.start
        errors = []

        def gated_start(thread):
            if thread.name == "sdk-child-coordinator":
                entered.set()
                if not release.wait(3):
                    raise TimeoutError("coordinator start gate")
            original_start(thread)

        def start_service():
            try:
                service.start()
            except BaseException as error:
                errors.append(error)

        starter = threading.Thread(target=start_service, daemon=True)
        _RETAINED.append((service, starter, release, errors))
        try:
            with patch.object(threading.Thread, "start", gated_start):
                starter.start()
                self.assertTrue(entered.wait(2))
                thread = service._thread
                report = service.close(timeout_seconds=.05)
                self.assertTrue(report["inspection_pending"])
                self.assertTrue(report["startup_pending"])
                release.set()
                starter.join(2)
                self.assertFalse(starter.is_alive())
                self.assertEqual(errors, [])
        finally:
            release.set()
            starter.join(3)
            report = service.close(timeout_seconds=2)
        self.assertIs(service._thread, thread)
        self.assertFalse(thread.is_alive())
        self.assertFalse(report["inspection_pending"])
        self.assertFalse(service._close_pending())
        with self.assertRaises(RuntimeError):
            service.start()
        _RETAINED.remove((service, starter, release, errors))
        _RETAINED.remove(service)

    def test_submit_raises_after_worker_launch_remains_unknown(self):
        for revocation in (False, True):
            with self.subTest(revocation=revocation):
                service = self.make_service()
                entered, release = threading.Event(), threading.Event()
                _RETAINED.append((service, entered, release))
                service._observe_waits = lambda: None

                def worker(_row):
                    entered.set()
                    release.wait(3)

                service._execute = worker
                service._cancel_if_parent_revoked = worker

                class Connection:
                    def execute(self, sql, _parameters):
                        if sql.startswith("SELECT 1"):
                            return SimpleNamespace(fetchone=lambda: (1,))
                        if sql.startswith("SELECT *"):
                            return SimpleNamespace(fetchall=lambda: [{"wait_id": "w", "parent_execution_id": "p", "request_id": "r"}])
                        return None

                @contextmanager
                def read():
                    yield Connection()

                @contextmanager
                def transaction():
                    yield Connection(), 0

                service.store = SimpleNamespace(source_id="startup-test", journal=SimpleNamespace(clock=lambda: 0),
                                                read=read, transaction=transaction)
                service.start()
                if revocation:
                    service._futures["w"] = (Future(), {"action": "run"})
                pool = service._revocation_pool if revocation else service._pool
                submit = pool.submit
                failure = RuntimeError("after submission")

                def submit_then_fail(*args, **kwargs):
                    submit(*args, **kwargs)
                    raise failure

                try:
                    with patch.object(pool, "submit", submit_then_fail):
                        with self.assertRaises(RuntimeError) as raised:
                            service.tick()
                        self.assertIs(raised.exception, failure)
                    self.assertTrue(entered.wait(2))
                    self.assertTrue(service._close_pending())
                    self.assertTrue(service._uncertain_submissions)
                finally:
                    release.set()
                    service.close(timeout_seconds=2)
                self.assertTrue(service._close_pending())
                self.assertTrue(service._uncertain_submissions)

    def test_shutdown_lock_block_keeps_exact_helper_and_close_bounded(self):
        service = self.make_service()
        service.start()
        pool = service._pool
        lock = pool._shutdown_lock
        _RETAINED.append((service, pool, lock))
        lock.acquire()
        try:
            before = time.monotonic()
            service.close(timeout_seconds=.05)
            self.assertLess(time.monotonic() - before, .5)
            helper = service._cleanup_thread
            self.assertTrue(service._close_pending())
            self.assertFalse(service._cleanup_done.is_set())
            service.close(timeout_seconds=.05)
            self.assertIs(service._cleanup_thread, helper)
        finally:
            lock.release()
            service.close(timeout_seconds=2)
        self.assertTrue(service._cleanup_done.is_set())
        self.assertFalse(helper.is_alive())
        self.assertFalse(service._close_pending())
        _RETAINED.remove((service, pool, lock))
        _RETAINED.remove(service)

    def test_cleanup_worker_start_block_does_not_block_close(self):
        service = self.make_service()
        entered, release, starter_entered = threading.Event(), threading.Event(), threading.Event()
        original_start = threading.Thread.start
        errors = []
        def gated_start(thread):
            if thread.name == 'sdk-child-pool-close':
                entered.set()
                if not release.wait(3):
                    raise TimeoutError('cleanup start gate')
            original_start(thread)
        def launch():
            starter_entered.set()
            try:
                service.start()
            except BaseException as error:
                errors.append(error)
        starter = threading.Thread(target=launch, daemon=True)
        retained = (service, starter, release, errors)
        _RETAINED.append(retained)
        try:
            with patch.object(threading.Thread, 'start', gated_start):
                starter.start()
                self.assertTrue(entered.wait(2))
                before = time.monotonic()
                result = service.close(timeout_seconds=.05)
                self.assertLess(time.monotonic() - before, .5)
                self.assertTrue(result['cleanup_pending'])
                release.set()
                starter.join(2)
            self.assertFalse(starter.is_alive())
            self.assertEqual(len(errors), 1)
            if not isinstance(errors[0], Exception):
                raise errors[0]
            self.assertIsInstance(errors[0], RuntimeError)
        finally:
            release.set()
            if starter_entered.wait(.1):
                starter.join(2)
            service.close(timeout_seconds=2)

    def test_interrupted_future_cancel_never_retries_shutdown(self):
        service = self.make_service()
        service.start()
        pool = service._pool
        entered, release, callback, exited = (threading.Event() for _ in range(4))
        calls = []
        workers = []
        def work():
            workers.append(threading.current_thread())
            entered.set()
            try:
                release.wait()
            finally:
                exited.set()
        def interrupted(_):
            calls.append('cancelled')
            callback.set()
            raise KeyboardInterrupt('cancel callback interrupted')
        _RETAINED.append((service, pool, release, workers, exited))
        submission_attempted = False
        try:
            submission_attempted = True
            pool.submit(work)
            self.assertTrue(entered.wait(1))
            queued = pool.submit(lambda: None)
            queued.add_done_callback(interrupted)
            self.assertTrue(service.close(timeout_seconds=.1)['cleanup_pending'])
            self.assertTrue(callback.wait(1))
            self.assertFalse(release.is_set())
            self.assertFalse(exited.is_set())
            self.assertTrue(queued.cancelled())
            self.assertTrue(service._shutdown_owners[pool]['finished'].wait(1))
            self.assertTrue(service.close(timeout_seconds=.1)['cleanup_pending'])
            self.assertEqual(calls, ['cancelled'])
            self.assertTrue(service._shutdown_owners[pool]['attempted'])
            self.assertFalse(service._shutdown_owners[pool]['success'])
            self.assertIsInstance(service._shutdown_owners[pool]['error'], KeyboardInterrupt)
        finally:
            original = sys.exc_info()[1]
            cleanup_errors = []
            try:
                # Stop admission before waking the worker: a sentinel alone can
                # be ignored by a still-open executor.
                service.close(timeout_seconds=.2)
            except BaseException as error:
                cleanup_errors.append(error)
            release.set()
            try:
                # In this test-only fixture, confirm the executor's own
                # shutdown flag under its lock before issuing a wakeup.
                if not pool._shutdown_lock.acquire(timeout=.2):
                    raise RuntimeError('executor shutdown state unavailable')
                try:
                    shutdown_started = pool._shutdown
                    owned_workers = tuple(pool._threads)
                finally:
                    pool._shutdown_lock.release()
                if not shutdown_started:
                    raise RuntimeError('executor shutdown not yet established')
                if submission_attempted and not owned_workers:
                    raise RuntimeError('worker submission identity unavailable')
                pool._work_queue.put(None)
                if workers and not exited.wait(2):
                        raise RuntimeError('owned worker did not finish')
                for worker in owned_workers:
                    worker.join(2)
                    if worker.is_alive():
                        raise RuntimeError('owned worker did not exit')
            except BaseException as error:
                cleanup_errors.append(error)
            if cleanup_errors:
                if original is not None:
                    original.fixture_cleanup_errors = tuple(cleanup_errors)
                interrupt = next((e for e in cleanup_errors if not isinstance(e, Exception)), None)
                if original is None or (isinstance(original, Exception) and interrupt is not None):
                    raise interrupt if interrupt is not None else cleanup_errors[0]
