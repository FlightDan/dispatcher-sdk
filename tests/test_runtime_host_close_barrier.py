from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
import threading
import sys
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


class Runtime:
    def __init__(self, events):
        self.events = events

    def run_once(self):
        return None

    def reap(self):
        return None

    def close(self):
        self.events.append('close')


class Bridge:
    def __init__(self, events):
        self.events = events

    def pump(self, *, limit):
        self.events.append('pump')
        return None

    def sweep(self, *, limit):
        return None


_RETAINED = []


def _cleanup_threads_or_retain(fixture, threads, join, primary):
    survivors, errors = [], []
    for thread in threads:
        if thread is None:
            continue
        try:
            if thread.ident is None:
                survivors.append(thread)
                continue
            join(thread, 2)
            if thread.is_alive():
                survivors.append(thread)
        except BaseException as error:
            errors.append(error)
            survivors.append(thread)
    if survivors or errors:
        fixture.extend((primary, tuple(survivors), tuple(errors)))
        if fixture not in _RETAINED:
            _RETAINED.append(fixture)
    elif fixture in _RETAINED:
        _RETAINED.remove(fixture)
    if primary is None:
        if errors:
            raise errors[0]
        if survivors:
            raise AssertionError('host fixture retained a thread without confirmed exit')


class RuntimeHostCloseBarrierTests(unittest.TestCase):
    def test_precoordinator_failure_returns_before_blocked_barrier(self):
        events, entered, release = [], threading.Event(), threading.Event()
        failure = RuntimeError('executor construction failed')
        def barrier():
            events.append('barrier')
            entered.set()
            release.wait(5)
        host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=barrier)
        outcomes = []
        def start():
            try:
                host.start()
            except BaseException as error:
                outcomes.append(error)
        caller = threading.Thread(target=start, daemon=True)
        fixture = [host, caller, release, outcomes]
        _RETAINED.append(fixture)
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=failure):
                caller.start()
                caller.join(2)
                self.assertFalse(caller.is_alive())
            self.assertEqual(outcomes, [failure])
            self.assertTrue(entered.wait(2))
            owner = host._shutdown_owner
            self.assertIsNotNone(owner)
            self.assertFalse(host.stop(timeout=.1))
            self.assertIs(host._shutdown_owner, owner)
            self.assertNotIn('close', events)
            release.set()
            self.assertTrue(host.stop(timeout=2))
            self.assertEqual(events.count('barrier'), 1)
            self.assertEqual(events.count('close'), 1)
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            for thread in (caller, host._shutdown_owner):
                if thread is not None:
                    try:
                        if thread.ident is not None:
                            thread.join(2)
                    except BaseException as error:
                        errors.append(error)
            fixture.extend([primary, errors])
            try:
                done = caller.ident is not None and not caller.is_alive() and (host._shutdown_owner is None or
                    (host._shutdown_owner.ident is not None and not host._shutdown_owner.is_alive()))
            except BaseException as error:
                errors.append(error)
                done = False
            if done and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from primary
            if primary is None and errors:
                raise errors[0]

    def test_precoordinator_failure_retains_ambiguous_shutdown_start(self):
        events = []
        startup = RuntimeError('executor failed')
        owner_error = RuntimeError('owner start unknown')
        host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=lambda: events.append('barrier'))
        original = start_host_owner_or_thread
        attempts = []
        def start(thread):
            if thread.name == 'runtime-host-shutdown':
                attempts.append(thread)
                raise owner_error
            return original(thread)
        fixture = [host, attempts]
        _RETAINED.append(fixture)
        with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup), \
                patch_host_start( new=start):
            with self.assertRaises(RuntimeError) as caught:
                host.start()
        self.assertIs(caught.exception, startup)
        self.assertIs(host._startup_cleanup_owner_error, owner_error)
        self.assertIs(host._shutdown_owner, attempts[0])
        self.assertFalse(host.stop(timeout=.1))
        self.assertEqual(host.stop_report.status, 'timed_out')
        self.assertEqual(len(attempts), 1)
        self.assertEqual(events, [])
        # Fixture alone knows that the injected start did not start the owner.
        original(attempts[0])
        attempts[0].join(2)
        if not attempts[0].is_alive():
            _RETAINED.remove(fixture)
        self.assertFalse(attempts[0].is_alive())
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(host.stop_report.status, 'completed')

    def test_precoordinator_owner_launched_then_start_raises(self):
        events, entered, release = [], threading.Event(), threading.Event()
        startup = RuntimeError('executor failed')
        owner_error = KeyboardInterrupt('owner start interrupted')
        def barrier():
            events.append('barrier')
            entered.set()
            release.wait(5)
        host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=barrier)
        original = start_host_owner_or_thread
        attempts = []
        def start(thread):
            if thread.name == 'runtime-host-shutdown':
                attempts.append(thread)
                original(thread)
                raise owner_error
            return original(thread)
        fixture = [host, attempts, release]
        _RETAINED.append(fixture)
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup), \
                    patch_host_start( new=start):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    host.start()
            self.assertIs(caught.exception, owner_error)
            self.assertIs(caught.exception.__cause__, startup)
            self.assertIs(host._startup_error, startup)
            self.assertIs(host._startup_cleanup_owner_error, owner_error)
            self.assertIs(host._shutdown_owner, attempts[0])
            self.assertTrue(entered.wait(2))
            self.assertFalse(host.stop(timeout=.1))
            self.assertNotIn('close', events)
            release.set()
            attempts[0].join(2)
            self.assertFalse(attempts[0].is_alive())
            self.assertEqual(events, ['barrier', 'close'])
            self.assertEqual(len(attempts), 1)
            self.assertTrue(host.stop(timeout=2))
            self.assertEqual(host.stop_report.status, 'completed')
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            if attempts:
                try:
                    if attempts[0].ident is not None:
                        attempts[0].join(2)
                except BaseException as error:
                    errors.append(error)
            fixture.extend([primary, errors])
            try:
                done = bool(attempts and attempts[0].ident is not None and not attempts[0].is_alive())
            except BaseException as error:
                errors.append(error)
                done = False
            if done and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from primary
            if primary is None and errors:
                raise errors[0]

    def test_executor_shutdown_failure_retains_runtime_and_is_not_repeated(self):
        events = []
        failure = RuntimeError('executor shutdown unknown')
        class Executor:
            def shutdown(self, **kwargs):
                events.append('executor')
                raise failure
        host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=lambda: events.append('barrier'))
        host._executor = Executor()
        for _ in range(2):
            with self.assertRaises(RuntimeError) as caught:
                host.stop(timeout=2)
            self.assertIs(caught.exception.__cause__, failure)
        self.assertEqual(events, ['executor'])

    def test_uncertain_thread_starts_keep_exact_owner_and_no_duplicate(self):
        original_start = start_host_owner_or_thread
        for name in ('runtime-host-coordinator', 'runtime-host-shutdown'):
            for launched in (False, True):
                with self.subTest(name=name, launched=launched):
                    events = []
                    release, entered = threading.Event(), threading.Event()
                    def barrier():
                        events.append('barrier')
                        entered.set()
                        release.wait(5)
                    host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=barrier)
                    failure = RuntimeError('injected ambiguous start')
                    attempts = []
                    def start(thread):
                        if thread.name == name:
                            attempts.append(thread)
                            if launched:
                                original_start(thread)
                            raise failure
                        return original_start(thread)
                    try:
                        with patch_host_start( new=start):
                            if name.endswith('coordinator'):
                                with self.assertRaises(RuntimeError) as caught:
                                    host.start()
                                self.assertIs(caught.exception, failure)
                            else:
                                self.assertFalse(host.stop(timeout=.2))
                        owner = host._coordinator if name.endswith('coordinator') else host._shutdown_owner
                        self.assertIs(owner, attempts[0])
                        if launched:
                            self.assertTrue(entered.wait(2))
                        self.assertFalse(host.stop(timeout=.1))
                        self.assertEqual(len(attempts), 1)
                        self.assertNotIn('close', events)
                    finally:
                        # Only the fixture knows its injection skipped the real start.
                        if not launched and attempts:
                            original_start(attempts[0])
                        release.set()
                        if attempts:
                            attempts[0].join(5)
                            self.assertFalse(attempts[0].is_alive())
                    self.assertEqual(events.count('barrier'), 1)
                    self.assertEqual(events.count('close'), 1)
                    self.assertTrue(host.stop(timeout=2))
                    self.assertEqual(host.stop_report.status, 'completed')

    def test_stop_timeout_waiting_for_owner_entry_can_resume(self):
        events, entry_gate, gated = [], threading.Event(), threading.Event()
        host = RuntimeHost(Runtime(events), Bridge(events))
        original_entry = host._shutdown_owner_entry

        def delay_entry():
            gated.set()
            entry_gate.wait(5)
            original_entry()

        host._shutdown_owner_entry = delay_entry
        try:
            self.assertFalse(host.stop(timeout=.05))
            self.assertTrue(gated.wait(1))
            owner = host._shutdown_owner
            self.assertIsNotNone(owner)
            self.assertFalse(host.stop(timeout=0))
            self.assertIs(host._shutdown_owner, owner)
            self.assertNotIn('close', events)
            self.assertEqual(host.stop_report.status, 'timed_out')
        finally:
            entry_gate.set()
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(events, ['close'])
        self.assertEqual(host.stop_report.status, 'completed')

    def test_transient_runtime_stop_owner_join_failure_stays_unknown(self):
        class RevocableRuntime(Runtime):
            def __init__(self, events):
                super().__init__(events)
                self.stop_requests = 0

            def request_stop(self):
                self.stop_requests += 1

        events = []
        runtime = RevocableRuntime(events)
        host = RuntimeHost(runtime, Bridge(events), pump_interval=.01)
        original_join = threading.Thread.join
        attempts = []
        fixture = [host, runtime, attempts]
        _RETAINED.append(fixture)

        def fail_once(thread, timeout=None):
            if (thread is host._runtime_stop_owner
                    and threading.current_thread() is host._coordinator and not attempts):
                attempts.append(thread)
                raise RuntimeError('transient runtime stop owner join failure')
            return original_join(thread, timeout)

        try:
            host.start()
            self.assertTrue(host._coordinator_entered.wait(1))
            with patch.object(threading.Thread, 'join', new=fail_once):
                with self.assertRaisesRegex(RuntimeError, 'transient runtime stop owner join failure'):
                    host.stop(timeout=2)
            owner = host._runtime_stop_owner
            self.assertIs(attempts[0], owner)
            self.assertEqual(runtime.stop_requests, 1)
            self.assertEqual(events.count('close'), 0)
            self.assertEqual(host.stop_report.status, 'failed')
            with self.assertRaisesRegex(RuntimeError, 'transient runtime stop owner join failure'):
                host.stop(timeout=2)
            self.assertEqual(len(attempts), 1)
            self.assertIs(host._runtime_stop_owner, owner)
        finally:
            _cleanup_threads_or_retain(fixture,
                (host._runtime_stop_owner, host._coordinator), original_join, sys.exc_info()[1])

    def test_post_operation_runtime_stop_owner_join_error_stays_unknown(self):
        class RevocableRuntime(Runtime):
            def __init__(self, events):
                super().__init__(events)
                self.stop_requests = 0

            def request_stop(self):
                self.stop_requests += 1

        events = []
        runtime = RevocableRuntime(events)
        host = RuntimeHost(runtime, Bridge(events), pump_interval=.01)
        original_join = threading.Thread.join
        attempts = []
        fixture = [host, runtime, attempts]
        _RETAINED.append(fixture)

        def join_then_fail(thread, timeout=None):
            if (thread is host._runtime_stop_owner
                    and threading.current_thread() is host._coordinator):
                attempts.append(thread)
                original_join(thread, timeout)
                raise RuntimeError('post-operation runtime stop owner join error')
            return original_join(thread, timeout)

        try:
            host.start()
            self.assertTrue(host._coordinator_entered.wait(1))
            with patch.object(threading.Thread, 'join', new=join_then_fail):
                with self.assertRaisesRegex(RuntimeError, 'post-operation runtime stop owner join error'):
                    host.stop(timeout=2)
            owner = host._runtime_stop_owner
            self.assertEqual(attempts, [owner])
            self.assertFalse(owner.is_alive())
            self.assertEqual(runtime.stop_requests, 1)
            self.assertEqual(events.count('close'), 0)
            self.assertEqual(host.stop_report.status, 'failed')
            with self.assertRaisesRegex(RuntimeError, 'post-operation runtime stop owner join error'):
                host.stop(timeout=2)
            self.assertEqual(len(attempts), 1)
            self.assertIs(host._runtime_stop_owner, owner)
        finally:
            _cleanup_threads_or_retain(fixture,
                (host._runtime_stop_owner, host._coordinator), original_join, sys.exc_info()[1])

    def test_persistent_runtime_stop_owner_join_failure_is_sticky_and_fails_closed(self):
        class RevocableRuntime(Runtime):
            def __init__(self, events):
                super().__init__(events)
                self.stop_requests = 0

            def request_stop(self):
                self.stop_requests += 1

        events = []
        runtime = RevocableRuntime(events)
        host = RuntimeHost(runtime, Bridge(events), pump_interval=.01)
        original_join = threading.Thread.join
        attempts = []
        fixture = [host, runtime, attempts]
        _RETAINED.append(fixture)

        def always_fail_owner_join(thread, timeout=None):
            if thread is host._runtime_stop_owner:
                attempts.append(thread)
                raise RuntimeError('persistent runtime stop owner join failure')
            return original_join(thread, timeout)

        try:
            host.start()
            self.assertTrue(host._coordinator_entered.wait(1))
            with patch.object(threading.Thread, 'join', new=always_fail_owner_join):
                with self.assertRaisesRegex(RuntimeError, 'persistent runtime stop owner join failure'):
                    host.stop(timeout=2)
            self.assertEqual(len(attempts), 1)
            self.assertTrue(all(owner is host._runtime_stop_owner for owner in attempts))
            self.assertEqual(runtime.stop_requests, 1)
            self.assertEqual(events.count('close'), 0)
            self.assertEqual(host.stop_report.status, 'failed')
            with self.assertRaisesRegex(RuntimeError, 'persistent runtime stop owner join failure'):
                host.stop(timeout=2)
            self.assertEqual(len(attempts), 1)
        finally:
            _cleanup_threads_or_retain(fixture,
                (host._runtime_stop_owner, host._coordinator), original_join, sys.exc_info()[1])

    def test_persistent_runtime_stop_owner_wait_failure_is_bounded_and_fails_closed(self):
        class RevocableRuntime(Runtime):
            def __init__(self, events):
                super().__init__(events)
                self.stop_requests = 0

            def request_stop(self):
                self.stop_requests += 1

        events, entry_gate, owner_entered = [], threading.Event(), threading.Event()
        runtime = RevocableRuntime(events)
        host = RuntimeHost(runtime, Bridge(events), pump_interval=.01)
        original_entry = host._runtime_stop_entry
        original_join = threading.Thread.join
        attempts = []
        fixture = [host, runtime, attempts, entry_gate]
        _RETAINED.append(fixture)

        def delayed_entry():
            owner_entered.set()
            entry_gate.wait(2)
            original_entry()

        def always_fail_wait(timeout=None):
            del timeout
            attempts.append(host._runtime_stop_owner)
            raise RuntimeError('persistent runtime stop owner wait failure')

        host._runtime_stop_entry = delayed_entry
        host._runtime_stop_owner_entered.wait = always_fail_wait
        try:
            host.start()
            self.assertTrue(host._coordinator_entered.wait(1))
            with self.assertRaisesRegex(RuntimeError, 'persistent runtime stop owner wait failure'):
                host.stop(timeout=2)
            self.assertTrue(owner_entered.is_set())
            self.assertEqual(len(attempts), 3)
            self.assertTrue(all(owner is host._runtime_stop_owner for owner in attempts))
            self.assertEqual(runtime.stop_requests, 0)
            self.assertEqual(events.count('close'), 0)
            self.assertEqual(host.stop_report.status, 'failed')
        finally:
            entry_gate.set()
            _cleanup_threads_or_retain(fixture,
                (host._runtime_stop_owner, host._coordinator), original_join, sys.exc_info()[1])

    def test_never_entered_ambiguous_start_is_bounded_and_resumable(self):
        events = []
        host = RuntimeHost(Runtime(events), Bridge(events))
        original_start = start_host_owner_or_thread
        attempts = []
        failure = RuntimeError('owner start result unknown')

        def fail_before_start(thread):
            if thread.name == 'runtime-host-shutdown':
                attempts.append(thread)
                raise failure
            return original_start(thread)

        with patch_host_start( new=fail_before_start):
            self.assertFalse(host.stop(timeout=.05))
        owner = host._shutdown_owner
        self.assertIs(owner, attempts[0])
        self.assertEqual(len(attempts), 1)
        self.assertEqual(host.stop_report.status, 'timed_out')
        self.assertEqual(host.stop_report.errors[-1].source, 'shutdown_owner_start')
        self.assertFalse(host.stop(timeout=0))
        self.assertEqual(len(attempts), 1)

        # Only the fixture can prove this injected start skipped launch.
        original_start(owner)
        owner.join(2)
        self.assertFalse(owner.is_alive())
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(events, ['close'])
        self.assertEqual(host.stop_report.status, 'completed')

    def test_validation_and_default(self):
        events = []
        with self.assertRaises(TypeError):
            RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=1)
        host = RuntimeHost(Runtime(events), Bridge(events))
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(events, ['close'])

    def test_blocked_barrier_preserves_timeout_and_one_owner(self):
        events = []
        entered, release, pumped = threading.Event(), threading.Event(), threading.Event()

        class PumpedBridge(Bridge):
            def pump(self, *, limit):
                report = super().pump(limit=limit)
                pumped.set()
                return report

        def barrier():
            events.append('barrier')
            entered.set()
            release.wait(5)
        host = RuntimeHost(Runtime(events), PumpedBridge(events), before_runtime_close=barrier)
        original_join = threading.Thread.join
        fixture = [host, events, release, pumped]
        _RETAINED.append(fixture)
        try:
            host.start()
            self.assertTrue(pumped.wait(1))
            self.assertFalse(host.stop(timeout=.2))
            self.assertTrue(entered.wait(1))
            self.assertNotIn('close', events)
            self.assertEqual(events.count('barrier'), 1)
        finally:
            release.set()
            primary = sys.exc_info()[1]
            cleanup_error = None
            try:
                host.stop(timeout=5)
            except BaseException as error:
                cleanup_error = error
                if primary is not None:
                    fixture.append(error)
            _cleanup_threads_or_retain(fixture,
                (host._coordinator, host._shutdown_owner, host._runtime_stop_owner),
                original_join, primary or cleanup_error)
            if primary is None and cleanup_error is not None:
                raise cleanup_error
        self.assertTrue(host.stop(timeout=5))
        self.assertEqual(events.count('barrier'), 1)
        self.assertLess(events.index('pump'), events.index('barrier'))
        self.assertLess(events.index('barrier'), events.index('close'))

    def test_barrier_failure_is_retained_and_never_closes(self):
        for error in (RuntimeError('barrier'), KeyboardInterrupt('barrier')):
            with self.subTest(error=type(error).__name__):
                events = []
                def barrier():
                    events.append('barrier')
                    raise error
                host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=barrier)
                for _ in range(2):
                    with self.assertRaises(RuntimeError) as raised:
                        host.stop(timeout=2)
                    self.assertIs(raised.exception.__cause__, error)
                self.assertIs(host._before_runtime_close_error, error)
                self.assertEqual(events, ['barrier'])

    def test_coordinator_failure_still_runs_barrier(self):
        events = []
        host = RuntimeHost(Runtime(events), Bridge(events), before_runtime_close=lambda: events.append('barrier'))
        with patch.object(host, '_startup', side_effect=RuntimeError('coordinator')):
            host.start()
            host._coordinator.join(5)
        self.assertFalse(host._coordinator.is_alive())
        self.assertEqual(events.count('barrier'), 1)
        self.assertEqual(events[-2:], ['barrier', 'close'])

    def test_start_failure_hook_does_not_hold_host_lock(self):
        events = []
        host = RuntimeHost(Runtime(events), Bridge(events))
        def barrier():
            result = []
            thread = threading.Thread(target=lambda: result.append(host.health()))
            thread.start()
            thread.join(2)
            self.assertFalse(thread.is_alive())
            self.assertEqual(len(result), 1)
            events.append('barrier')
        host.before_runtime_close = barrier
        with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=RuntimeError('start')):
            with self.assertRaisesRegex(RuntimeError, 'start'):
                host.start()
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(events, ['barrier', 'close'])
