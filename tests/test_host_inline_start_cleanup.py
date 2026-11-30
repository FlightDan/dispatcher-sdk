from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
"""Ownership of cleanup after a pre-coordinator startup failure."""

import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


class _Runtime:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.closes = 0

    def run_once(self):
        return None

    def reap(self):
        return []

    def close(self):
        self.closes += 1
        self.entered.set()
        if not self.release.wait(5):
            raise TimeoutError('test did not release inline close')


class _Bridge:
    def pump(self, *, limit):
        return None

    def sweep(self, *, limit):
        return None


class InlineStartCleanupTests(unittest.TestCase):
    def test_hook_owner_start_interrupt_precedes_selection_failure(self):
        for notification_interrupt in (False, True):
            with self.subTest(notification_interrupt=notification_interrupt):
                runtime = _Runtime()
                hook_calls = []
                host = RuntimeHost(runtime, _Bridge(), before_runtime_close=lambda: hook_calls.append(True))
                startup = RuntimeError('executor construction failed')
                owner_interrupt = KeyboardInterrupt('owner start interrupted')
                original_cause = ValueError('owner original cause')
                owner_interrupt.__cause__ = original_cause
                notification = (KeyboardInterrupt('selection interrupted') if notification_interrupt
                                else RuntimeError('selection failed'))
                outcomes, attempted = [], []
                original_start = start_host_owner_or_thread

                def interrupted_start(thread):
                    if thread.name == 'runtime-host-shutdown':
                        attempted.append(thread)
                        raise owner_interrupt
                    return original_start(thread)

                def start():
                    try:
                        host.start()
                    except BaseException as error:
                        outcomes.append(error)

                caller = threading.Thread(target=start, name='test-hook-start-interrupt', daemon=True)
                fixture = {'runtime': runtime, 'host': host, 'caller': caller,
                           'startup': startup, 'owner_interrupt': owner_interrupt,
                           'notification': notification, 'outcomes': outcomes, 'attempted': attempted}
                _RETAINED.append(fixture)
                primary = None
                try:
                    with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup), \
                            patch_host_start( new=interrupted_start), \
                            patch.object(host._startup_cleanup_selected, 'set', side_effect=notification):
                        caller.start()
                        caller.join(3)
                        self.assertFalse(caller.is_alive())
                        self.assertEqual(len(outcomes), 1)
                        self.assertIs(outcomes[0], owner_interrupt)
                        self.assertIs(owner_interrupt.__cause__, original_cause)
                        self.assertEqual(len(attempted), 1)
                        owner = attempted[0]
                        self.assertIs(host._shutdown_owner, owner)
                        self.assertIsNotNone(owner.ident)
                        self.assertFalse(owner._admitted)
                        self.assertTrue(owner._started.is_set())
                        self.assertIs(host._startup_error, startup)
                        self.assertIs(host._shutdown_owner_start_error, owner_interrupt)
                        self.assertTrue(any(error is notification for error in host._shutdown_errors))
                        self.assertFalse(host.join(timeout=.1))
                        self.assertIs(host._shutdown_owner, owner)
                        self.assertEqual(len(attempted), 1)
                        self.assertEqual(runtime.closes, 0)
                        self.assertEqual(hook_calls, [])
                except BaseException as error:
                    primary = error
                    fixture['primary'] = error
                    raise
                finally:
                    runtime.release.set()
                    if caller.ident is not None:
                        caller.join(3)
                    # The exact reserved shutdown owner did not start at this
                    # injected boundary; keep the unknown handoff and errors.
                    if caller.is_alive() and primary is None:
                        self.fail('startup caller remains active; fixture retained')

    def test_selection_notification_failure_preserves_interrupt_priority(self):
        for startup_interrupt, explicit_cause in ((True, False), (False, False),
                                                  (True, True), (False, True)):
            with self.subTest(startup_interrupt=startup_interrupt, explicit_cause=explicit_cause):
                runtime = _Runtime()
                runtime.release.set()
                host = RuntimeHost(runtime, _Bridge())
                startup = (KeyboardInterrupt('startup interrupted') if startup_interrupt
                           else RuntimeError('startup failed'))
                notification = (RuntimeError('selection notification failed') if startup_interrupt
                                else KeyboardInterrupt('selection notification interrupted'))
                chosen = startup if startup_interrupt else notification
                other = notification if startup_interrupt else startup
                original_cause = ValueError('original explicit cause') if explicit_cause else None
                if explicit_cause:
                    chosen.__cause__ = original_cause
                outcomes = []

                def start():
                    try:
                        host.start()
                    except BaseException as error:
                        outcomes.append(error)

                caller = threading.Thread(target=start, name='test-selection-failure', daemon=True)
                fixture = {'runtime': runtime, 'host': host, 'caller': caller,
                           'startup': startup, 'notification': notification, 'outcomes': outcomes}
                _RETAINED.append(fixture)
                primary = None
                try:
                    with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup), \
                            patch.object(host._startup_cleanup_selected, 'set', side_effect=notification):
                        caller.start()
                        caller.join(2)
                        self.assertFalse(caller.is_alive())
                        self.assertEqual(len(outcomes), 1)
                        self.assertIs(outcomes[0], chosen)
                        self.assertIs(chosen.__cause__, original_cause)
                        self.assertIs(chosen._runtime_host_diagnostic_peer, other)
                        self.assertIs(host._startup_error, startup)
                        self.assertTrue(any(error is notification for error in host._shutdown_errors))
                        self.assertIs(host._inline_cleanup_owner, caller)
                        self.assertIsNone(host._shutdown_owner)
                        self.assertEqual(runtime.closes, 0)
                        self.assertFalse(host.join(timeout=.1))
                        self.assertFalse(host.stop(timeout=.1))
                        self.assertIsNone(host._shutdown_owner)
                        self.assertEqual(runtime.closes, 0)
                except BaseException as error:
                    primary = error
                    fixture['primary'] = error
                    raise
                finally:
                    runtime.release.set()
                    if caller.ident is not None:
                        caller.join(3)
                    owner = host._shutdown_owner
                    if owner is not None and owner.ident is not None:
                        owner.join(3)
                    if caller.is_alive() or (owner is not None and
                            (owner.ident is None or owner.is_alive())):
                        if primary is None:
                            self.fail('fixture owner remains unconfirmed; fixture retained')
                    elif primary is None:
                        # The inline cleanup handoff remains intentionally unknown.
                        fixture['no_live_threads'] = True

    def test_interrupted_start_failure_bookkeeping_leaves_cleanup_unconfirmed(self):
        runtime = _Runtime()
        runtime.release.set()
        host = RuntimeHost(runtime, _Bridge())
        startup_error = RuntimeError('executor construction failed')
        interruption = KeyboardInterrupt('failure bookkeeping interrupted')
        fixture = {'runtime': runtime, 'host': host, 'startup_error': startup_error,
                   'interruption': interruption}
        _RETAINED.append(fixture)
        primary = None
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error), \
                    patch.object(host, '_fail_locked', side_effect=interruption):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    host.start()
            self.assertIs(caught.exception, interruption)
            self.assertIs(interruption.__context__, startup_error)
            self.assertIsNone(host._shutdown_owner)
            self.assertIsNone(host._inline_cleanup_owner)
            self.assertEqual(runtime.closes, 0)
            self.assertFalse(host.join(timeout=.1))
            self.assertTrue(host.stop(timeout=2))
            self.assertEqual(runtime.closes, 1)
            self.assertTrue(host.join(timeout=.1))
            self.assertTrue(host.stop(timeout=.1))
            self.assertEqual(runtime.closes, 1)
        except BaseException as error:
            primary = error
            fixture['primary'] = error
            raise
        finally:
            runtime.release.set()
            try:
                fixture['cleanup_complete'] = host.stop(timeout=2)
            except BaseException as error:
                fixture['cleanup_error'] = error
            owner = host._shutdown_owner
            if owner is not None and owner.ident is not None:
                owner.join(3)
            settled = (fixture.get('cleanup_complete') is True and runtime.closes == 1
                       and (owner is None or (owner.ident is not None and not owner.is_alive())))
            if settled:
                _RETAINED.remove(fixture)
            elif primary is None:
                self.fail('fixture cleanup remains unconfirmed; owner retained')

    def test_inline_owner_does_not_wait_for_itself(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        startup_error = RuntimeError('executor construction failed')
        results = []

        def close():
            runtime.closes += 1
            results.append(('join', host.join(timeout=.1)))
            results.append(('stop', host.stop(timeout=.1)))
            runtime.entered.set()

        runtime.close = close

        def start():
            try:
                host.start()
            except BaseException as error:
                results.append(('startup', error))

        caller = threading.Thread(target=start, daemon=True)
        fixture = {'runtime': runtime, 'host': host, 'caller': caller,
                   'results': results, 'startup_error': startup_error}
        _RETAINED.append(fixture)
        primary = None
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error):
                caller.start()
                caller.join(3)
                self.assertFalse(caller.is_alive(), 'inline owner waited for itself')
                self.assertEqual(results[:2], [('join', False), ('stop', False)])
                self.assertEqual(len(results), 3)
                self.assertEqual(results[2][0], 'startup')
                self.assertIs(results[2][1], startup_error)
                self.assertTrue(runtime.entered.is_set())
                self.assertEqual(runtime.closes, 1)
                self.assertTrue(host.join(timeout=.1))
                self.assertTrue(host.stop(timeout=.1))
        except BaseException as error:
            primary = error
            fixture['primary'] = error
            raise
        finally:
            if caller.ident is not None:
                caller.join(3)
            if caller.ident is not None and not caller.is_alive() and primary is None:
                _RETAINED.remove(fixture)
            elif caller.is_alive() and primary is None:
                self.fail('inline cleanup owner remains active; fixture retained')

    def test_stop_reserves_owner_before_startup_reserves_inline_cleanup(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        startup_error = RuntimeError('executor construction failed')
        startup_unlocked = threading.Event()
        release_startup = threading.Event()
        outcomes = []

        class GateLock:
            def __init__(self, lock):
                self.lock = lock
                self.gated = False

            def __enter__(self):
                self.lock.__enter__()
                return self

            def __exit__(self, *args):
                result = self.lock.__exit__(*args)
                if (threading.current_thread() is starter and not self.gated
                        and host._startup_construction_published):
                    self.gated = True
                    startup_unlocked.set()
                    if not release_startup.wait(5):
                        raise TimeoutError('startup gate was not released')
                return result

            def __getattr__(self, name):
                return getattr(self.lock, name)

        def start():
            try:
                host.start()
            except BaseException as error:
                outcomes.append(('startup', error))
            else:
                outcomes.append(('startup returned', None))

        def stop():
            try:
                outcomes.append(('stop', host.stop(timeout=4)))
            except BaseException as error:
                outcomes.append(('stop error', error))

        starter = threading.Thread(target=start, name='test-gated-start', daemon=True)
        stopper = threading.Thread(target=stop, name='test-gated-stop', daemon=True)
        host._lock = GateLock(host._lock)
        fixture = {'runtime': runtime, 'host': host, 'starter': starter, 'stopper': stopper,
                   'release_startup': release_startup, 'outcomes': outcomes,
                   'startup_error': startup_error}
        _RETAINED.append(fixture)
        primary = None
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error):
                starter.start()
                self.assertTrue(startup_unlocked.wait(2), 'startup did not release host lock')
                self.assertFalse(host.join(timeout=.1), 'startup cleanup ownership is not yet reserved')
                stopper.start()
                self.assertTrue(runtime.entered.wait(2), 'stop owner did not enter runtime close')
                owner = host._shutdown_owner
                self.assertIsNotNone(owner)
                self.assertTrue(owner.is_alive())
                self.assertIsNone(host._inline_cleanup_owner)
                release_startup.set()
                starter.join(2)
                self.assertFalse(starter.is_alive())
                self.assertEqual(len(outcomes), 1)
                self.assertEqual(outcomes[0][0], 'startup')
                self.assertIs(outcomes[0][1], startup_error)
                self.assertIs(host._shutdown_owner, owner)
                self.assertIsNone(host._inline_cleanup_owner)
                self.assertEqual(runtime.closes, 1)
                runtime.release.set()
                stopper.join(5)
                self.assertFalse(stopper.is_alive())
                owner.join(2)
                self.assertFalse(owner.is_alive())
                self.assertIn(('stop', True), outcomes)
                self.assertTrue(host.join(timeout=.5))
                self.assertIs(host._shutdown_owner, owner)
                self.assertEqual(runtime.closes, 1)
        except BaseException as error:
            primary = error
            fixture['primary'] = error
            raise
        finally:
            release_startup.set()
            runtime.release.set()
            for thread in (starter, stopper):
                if thread.ident is not None:
                    thread.join(6)
            owner = host._shutdown_owner
            if owner is not None and owner.ident is not None:
                owner.join(6)
            settled = (starter.ident is not None and not starter.is_alive()
                       and (stopper.ident is None or not stopper.is_alive())
                       and (owner is None or (owner.ident is not None and not owner.is_alive())))
            if settled and primary is None:
                _RETAINED.remove(fixture)
            elif not settled and primary is None:
                self.fail('fixture cleanup remains unconfirmed; owners retained')

    def test_stop_and_join_observe_inline_cleanup_not_caller_lifetime(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        startup_error = RuntimeError('executor construction failed')
        caught, caught_event, caller_release = [], threading.Event(), threading.Event()

        def start():
            try:
                host.start()
            except BaseException as error:
                caught.append(error)
                caught_event.set()
                caller_release.wait(5)

        caller = threading.Thread(target=start, name='test-inline-start', daemon=True)
        fixture = [runtime, host, caller, caller_release, caught]
        _RETAINED.append(fixture)
        primary = None
        try:
            with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error):
                caller.start()
                self.assertTrue(runtime.entered.wait(2), 'inline close was not entered')
                self.assertFalse(host.stop(timeout=.1))
                self.assertFalse(host.join(timeout=.1))
                self.assertIsNone(host._shutdown_owner)
                self.assertEqual(runtime.closes, 1)
                runtime.release.set()
                self.assertTrue(caught_event.wait(2), 'startup failure was not returned')
                self.assertIs(caught[0], startup_error)
                self.assertTrue(caller.is_alive(), 'fixture caller did not remain alive')
                self.assertTrue(host.join(timeout=.5))
                self.assertTrue(host.stop(timeout=.5))
                self.assertIsNone(host._shutdown_owner)
                self.assertEqual(runtime.closes, 1)
        except BaseException as error:
            primary = error
            raise
        finally:
            runtime.release.set()
            caller_release.set()
            if caller.ident is not None:
                caller.join(6)
            owner = host._shutdown_owner
            if owner is not None and owner.ident is not None:
                owner.join(6)
            if not caller.is_alive() and (owner is None or
                    (owner.ident is not None and not owner.is_alive())):
                _RETAINED.remove(fixture)
            elif primary is None:
                self.fail('fixture cleanup remains unconfirmed')


if __name__ == '__main__':
    unittest.main()
