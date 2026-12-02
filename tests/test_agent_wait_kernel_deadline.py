"""Wait admission must not get stuck behind a real Kernel state reader."""
import contextlib
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
import faulthandler
import shutil
import sys


class _CleanupEvidence(RuntimeError):
    def __init__(self, errors):
        super().__init__('wait fixture cleanup failed; evidence directory retained')
        self.errors = tuple(errors)


@contextmanager
def _retained_fixture_directory():
    directory = tempfile.mkdtemp(prefix='sdk-agent-wait-contention-')
    try:
        yield directory
    except BaseException:
        print('Retained wait contention evidence:', directory, file=sys.stderr)
        raise
    else:
        shutil.rmtree(directory)

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


class AgentWaitKernelDeadlineTests(unittest.TestCase):
    def test_run_wait_kernel_contention_returns_before_lock_release(self):
        self._contention('run', 'kernel')

    def test_invocation_wait_kernel_contention_returns_before_lock_release(self):
        self._contention('invocation', 'kernel')

    def test_run_wait_app_contention_returns_before_lock_release(self):
        self._contention('run', 'app')

    def test_run_wait_sqlite_writer_returns_before_lock_release(self):
        self._contention('run', 'sqlite')

    def test_invocation_wait_sqlite_writer_returns_before_lock_release(self):
        self._contention('invocation', 'sqlite')

    def test_run_wait_orchestrator_writer_returns_before_lock_release(self):
        self._contention('run', 'orchestrator')

    def test_invocation_wait_orchestrator_writer_returns_before_lock_release(self):
        self._contention('invocation', 'orchestrator')

    def _contention(self, target, lock_kind):
        record = getattr(self, '_wait_event_observer', lambda *args: None)
        entered, finish = threading.Event(), threading.Event()
        calls = []
        class Adapter:
            def execute(self, request, context):
                record('adapter_entered')
                calls.append(request)
                entered.set()
                if not finish.wait(25 if os.name == 'nt' else 10):
                    raise RuntimeError('fixture adapter release missing')
                record('adapter_returned')
                return RuntimeResult('DONE', None)
        spec = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 30}})
        with _retained_fixture_directory() as directory:
            record('fixture_directory', directory)
            app = AgentApp(spec, state_dir=directory, adapter=Adapter())
            held, release = threading.Event(), threading.Event()
            observations = []
            def hold_kernel():
                if lock_kind in {'sqlite', 'orchestrator'}:
                    path = app.store.path if lock_kind == 'sqlite' else app.orchestrator.db_path
                    with contextlib.closing(sqlite3.connect(path, timeout=1)) as db, db:
                        try:
                            db.execute('BEGIN IMMEDIATE')
                            record('writer_held')
                            held.set()
                            release.wait(10 if os.name == 'nt' else 5)
                        finally:
                            db.rollback()
                            record('writer_rollback_returned')
                    db.close()
                    record('writer_connection_closed')
                else:
                    lock = app.runtime.kernel._lock if lock_kind == 'kernel' else app._lock
                    with lock:
                        held.set()
                        release.wait(10 if os.name == 'nt' else 5)
                    record('holder_lock_released')
            holder = threading.Thread(target=hold_kernel)
            waiter = None
            try:
                item = app.worker('work')
                self.assertTrue(entered.wait(20 if os.name == 'nt' else 5))
                run = item.run
                holder.start()
                self.assertTrue(held.wait(5 if os.name == 'nt' else 2))
                def wait():
                    began = time.monotonic()
                    try:
                        (run if target == 'run' else item).wait(.03)
                        observations.append(('returned', time.monotonic()-began, None))
                    except BaseException as error:
                        observations.append((type(error).__name__, time.monotonic()-began, error))
                waiter = threading.Thread(target=wait)
                waiter.start()
                waiter.join(.2)
                completed_while_held = not waiter.is_alive()
            finally:
                primary = sys.exc_info()[1]
                cleanup_errors = []
                release.set()
                record('holder_release_requested')
                holder.join(5 if os.name == 'nt' else 2) if holder.ident is not None else None
                record('holder_joined', holder.is_alive())
                finish.set()
                if waiter is not None:
                    waiter.join(3)
                for thread in (holder, waiter):
                    if thread is not None and thread.ident is not None and thread.is_alive():
                        cleanup_errors.append(RuntimeError('fixture thread remains active: ' + thread.name))
                # Wait timeout is observation only: the original execution
                # can finish normally after the exact blocker is released.
                try:
                    if 'run' in locals():
                        record('recovery_wait_entered')
                        self.assertEqual(run.wait(30 if os.name == 'nt' else 20), 'DONE')
                        record('recovery_wait_returned')
                        self.assertEqual(len(calls), 1)
                except BaseException as recovery_error:
                    record('recovery_wait_failed', type(recovery_error).__name__)
                    cleanup_errors.append(recovery_error)
                if primary is not None or cleanup_errors:
                    # Capture before closing: closure can settle the owner
                    # that explains an unexpected wait. Never remove its DBs.
                    try:
                        with (Path(directory) / 'wait-failure-threads.txt').open('w') as stream:
                            faulthandler.dump_traceback(file=stream, all_threads=True)
                    except Exception:
                        pass
                try:
                    app.close(timeout=20 if os.name == 'nt' else 10)
                except BaseException as cleanup_error:
                    cleanup_errors.append(cleanup_error)
                if cleanup_errors:
                    interrupt = next((error for error in cleanup_errors
                                      if not isinstance(error, Exception)), None)
                    failure = (interrupt if interrupt is not None and
                               (primary is None or isinstance(primary, Exception))
                               else primary if primary is not None else cleanup_errors[0])
                    raise failure from _CleanupEvidence(cleanup_errors)
            self.assertTrue(completed_while_held, observations)
            # Public callers catch TimeoutError, including the Kernel's
            # bounded-admission subtype. Keep the original exception and name
            # for diagnosis rather than requiring one exact concrete class.
            self.assertIsInstance(observations[0][2], TimeoutError)
            self.assertLess(observations[0][1], .15)
