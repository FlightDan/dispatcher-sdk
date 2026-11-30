from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
import gc
import os
import subprocess
import sys
import unittest
import weakref
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Bridge, _Runtime


class HostLauncherLifetimeTests(unittest.TestCase):
    def test_submission_and_retirement_failures_preserve_exception_priority(self):
        from dispatcher_sdk.execution_kernel import _host_launcher
        class CustomError(RuntimeError):
            def with_traceback(self, traceback):
                raise AssertionError('exception override must not run')

            @property
            def _runtime_host_diagnostic_peer(self):
                raise AssertionError('exception descriptor must not run')

            @_runtime_host_diagnostic_peer.setter
            def _runtime_host_diagnostic_peer(self, value):
                raise AssertionError('exception descriptor must not run')

        for submission_interrupt, retirement_interrupt in ((False, False), (True, False),
                                                          (False, True), (True, True)):
            with self.subTest(submission_interrupt=submission_interrupt,
                              retirement_interrupt=retirement_interrupt):
                launcher = _host_launcher.HostLauncher()
                actual_queue = launcher._queue
                primary = (KeyboardInterrupt if submission_interrupt else CustomError)('submit')
                secondary = (KeyboardInterrupt if retirement_interrupt else CustomError)('retire')
                owner = launcher._owners[0]

                class Queue:
                    def put(self, item):
                        if item is not None:
                            launcher.retire()
                            raise primary
                        raise secondary

                    def get(self):
                        return actual_queue.get()

                launcher._queue = Queue()
                try:
                    caught = None
                    try:
                        launcher.submit(owner.begin, owner)
                    except BaseException as error:
                        caught = error
                    self.assertIsNotNone(caught)
                    expected = secondary if retirement_interrupt and not submission_interrupt else primary
                    peer = primary if expected is secondary else secondary
                    self.assertIs(caught, expected)
                    self.assertEqual(launcher._submission_retirement_errors, (expected, peer))
                    self.assertFalse(launcher._admissions)
                    self.assertFalse(launcher._retirement_inflight)
                finally:
                    launcher._queue = actual_queue
                    launcher.retire()
                    launcher._thread.join(2)
                    self.assertFalse(launcher._thread.is_alive())

    def test_failed_retirement_sentinel_can_be_retried_at_exit(self):
        import threading
        from dispatcher_sdk.execution_kernel import _host_launcher
        for after_enqueue in (False, True):
            with self.subTest(after_enqueue=after_enqueue):
                launcher = _host_launcher.HostLauncher()
                actual_queue = launcher._queue
                marker = RuntimeError('retirement sentinel handoff failed')
                fired = []

                class Queue:
                    def put(self, item):
                        if item is None and not fired:
                            fired.append(True)
                            launcher.retire()  # Same-thread reentry must defer.
                            if after_enqueue:
                                actual_queue.put(item)
                            raise marker
                        actual_queue.put(item)

                    def get(self):
                        return actual_queue.get()

                launcher._queue = Queue()
                exit_errors = []

                def finish():
                    try:
                        launcher.finish_at_exit()
                    except BaseException as error:
                        exit_errors.append(error)

                exit_caller = threading.Thread(target=finish)
                try:
                    with self.assertRaises(RuntimeError) as caught:
                        launcher.retire()
                    self.assertIs(caught.exception, marker)
                    self.assertFalse(launcher._retirement_inflight)
                    exit_caller.start()
                    exit_caller.join(2)
                    self.assertFalse(exit_caller.is_alive(), 'exit retry did not settle')
                    self.assertEqual([], exit_errors)
                    self.assertFalse(launcher._thread.is_alive())
                finally:
                    launcher._queue = actual_queue
                    if exit_caller.is_alive():
                        actual_queue.put(None)
                        exit_caller.join(2)
                    launcher.retire()
                    launcher._thread.join(2)
                    self.assertFalse(launcher._thread.is_alive())

    def test_stop_does_not_wait_for_another_hosts_registry_lock(self):
        import threading
        from dispatcher_sdk.execution_kernel import _host_launcher
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        results, errors = [], []

        def stop():
            try:
                results.append(host.stop(timeout=.05))
            except BaseException as error:
                errors.append(error)

        caller = threading.Thread(target=stop)
        try:
            with _host_launcher._lock:
                caller.start()
                caller.join(.2)
                self.assertFalse(caller.is_alive(), 'stop waited for registry lock')
                self.assertEqual([], errors)
                self.assertEqual([True], results)
                self.assertEqual(1, runtime.closes)
        finally:
            if caller.ident is not None:
                caller.join(2)
            host.stop(timeout=2)
            host._stop_launcher._thread.join(2)
            self.assertFalse(host._stop_launcher._thread.is_alive())

    def test_reentrant_retirement_follows_inflight_admission(self):
        import threading
        from dispatcher_sdk.execution_kernel import _host_launcher
        for late_error in (False, True):
            with self.subTest(late_error=late_error):
                launcher = _host_launcher.HostLauncher()
                completed = threading.Event()
                owner = launcher.owner(0, completed.set, 'retirement-order-owner')
                actual_queue = launcher._queue
                marker = RuntimeError('queue handoff returned late error')

                class Queue:
                    def put(self, item):
                        if item is not None:
                            launcher.retire()
                        actual_queue.put(item)
                        if item is not None and late_error:
                            raise marker

                    def get(self):
                        return actual_queue.get()

                launcher._queue = Queue()
                try:
                    if late_error:
                        with self.assertRaises(RuntimeError) as caught:
                            launcher.submit(owner.begin, owner)
                        self.assertIs(caught.exception, marker)
                    else:
                        launcher.submit(owner.begin, owner)
                    self.assertTrue(completed.wait(1), 'retirement overtook accepted task')
                finally:
                    launcher.retire()
                    launcher._thread.join(2)
                    self.assertFalse(launcher._thread.is_alive())
                    self.assertTrue(all(not item.is_alive() for item in launcher._owners))

    def test_constructor_late_start_failure_retires_exact_started_threads(self):
        import threading
        from dispatcher_sdk.execution_kernel import _host_launcher
        original = threading.Thread.start
        for failed_name in ('runtime-host-launcher', 'runtime-host-idle-owner'):
            with self.subTest(failed_name=failed_name):
                launchers = []
                failure = RuntimeError('constructor start returned late error')
                def start(thread):
                    if thread.name == 'runtime-host-launcher':
                        launchers.append(thread._target.__self__)
                    result = original(thread)
                    if thread.name == failed_name:
                        raise failure
                    return result
                with patch.object(threading.Thread, 'start', start):
                    with self.assertRaises(RuntimeError) as caught:
                        _host_launcher.HostLauncher()
                self.assertIs(caught.exception, failure)
                self.assertEqual(len(launchers), 1)
                launcher = launchers[0]
                launcher._thread.join(2)
                self.assertFalse(launcher._thread.is_alive())
                self.assertTrue(all(not owner.is_alive() for owner in launcher._owners))
                self.assertNotIn(launcher, _host_launcher._launchers)

    def test_discarded_idle_host_retires_launcher(self):
        host = RuntimeHost(_Runtime(), _Bridge())
        launcher = host._stop_launcher
        reference = weakref.ref(host)
        del host
        gc.collect()
        launcher._thread.join(2)
        self.assertIsNone(reference())
        self.assertFalse(launcher._thread.is_alive())

    def test_idle_host_finalizer_can_reenter_registry(self):
        from dispatcher_sdk.execution_kernel import _host_launcher
        host = RuntimeHost(_Runtime(), _Bridge())
        launcher = host._stop_launcher
        with _host_launcher._lock:
            del host
            gc.collect()
        launcher._thread.join(2)
        self.assertFalse(launcher._thread.is_alive())

    def test_shutdown_start_and_diagnostic_failures_both_resolve(self):
        host = RuntimeHost(_Runtime(), _Bridge())
        original = RuntimeError('start failed')
        diagnostic = RuntimeError('diagnostic failed')
        import threading
        start = start_host_owner_or_thread

        def fail_owner(thread):
            if thread.name == 'runtime-host-shutdown':
                raise original
            return start(thread)

        try:
            with patch_host_start( fail_owner), patch.object(
                    host, '_record_error', side_effect=diagnostic):
                self.assertFalse(host.stop(1))
                self.assertFalse(host.join(1))
            self.assertTrue(host._shutdown_owner_start_published)
            self.assertIs(host._shutdown_owner_start_error, original)
            self.assertIs(host._shutdown_error, original)
            self.assertTrue(any(error is diagnostic for error in host._shutdown_errors))
            self.assertEqual(host.runtime.closes, 0)
            host._stop_launcher.retire()
            host._stop_launcher._thread.join(1)
            self.assertFalse(host._stop_launcher._thread.is_alive())
        finally:
            host._stop_launcher.retire()

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires fork')
    def test_fork_rejects_active_host_before_inherited_lock(self):
        self._fork_check(active=True)

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires fork')
    def test_fork_idle_host_can_stop(self):
        self._fork_check(active=False)

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires fork')
    def test_fork_root_commit_before_start_is_active(self):
        self._fork_check(active='root')

    def test_submission_failure_does_not_leave_unbounded_join(self):
        import threading
        host = RuntimeHost(_Runtime(), _Bridge())
        error = RuntimeError('submission failed')
        with patch.object(host._stop_launcher, 'submit', side_effect=error):
            self.assertFalse(host.stop(1))
        results = []
        caller = threading.Thread(target=lambda: results.append(host.join()), daemon=True)
        caller.start()
        caller.join(1)
        self.assertFalse(caller.is_alive())
        self.assertEqual(results, [False])
        self.assertIs(host._shutdown_owner_start_error, error)
        self.assertEqual(host.runtime.closes, 0)
        host._stop_launcher._thread.join(1)
        self.assertFalse(host._stop_launcher._thread.is_alive())

    def test_failed_admission_retires_known_owners_and_releases_host(self):
        import threading
        from dispatcher_sdk.execution_kernel import _host_launcher

        def exercise():
            host = RuntimeHost(_Runtime(), _Bridge())
            reference = weakref.ref(host)
            launcher_reference = weakref.ref(host._stop_launcher)
            start = start_host_owner_or_thread

            def fail_owner(thread):
                if thread.name == 'runtime-host-shutdown':
                    raise RuntimeError('unstarted owner')
                return start(thread)

            with patch_host_start( fail_owner):
                self.assertFalse(host.stop(1))
            host._stop_launcher.retire()
            host._stop_launcher._thread.join(1)
            self.assertNotIn(host._stop_launcher, _host_launcher._launchers)
            self.assertFalse(host._stop_launcher._thread.is_alive())
            self.assertEqual(host.runtime.closes, 0)
            return reference, launcher_reference

        reference, launcher_reference = exercise()
        gc.collect()
        self.assertIsNone(reference())
        self.assertIsNone(launcher_reference())

    def _fork_check(self, *, active):
        script = '''
import os
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Runtime, _Bridge
host = RuntimeHost(_Runtime(), _Bridge())
active = ACTIVE
if active:
    if active == 'root':
        root = host._begin_root_commit()
        host._ack_root_commit(root)
    else:
        host.start()
    host._lock.acquire()
pid = os.fork()
if pid == 0:
    try:
        if active:
            for call in (host.start, host.stop, host.join, host.health,
                         host.wake, host._begin_root_commit):
                try:
                    call()
                except RuntimeError as error:
                    assert 'after fork' in str(error)
                else:
                    os._exit(3)
        else:
            assert host.stop(1)
        os._exit(0)
    except BaseException:
        os._exit(4)
if active:
    host._lock.release()
    if active == 'root':
        host._end_root_commit(root, complete=True)
_, status = os.waitpid(pid, 0)
assert status == 0, status
assert host.stop(2)
'''.replace('ACTIVE', repr(active))
        result = subprocess.run([sys.executable, '-c', script],
                                capture_output=True, text=True, timeout=8)
        self.assertEqual(result.returncode, 0, result.stderr)
