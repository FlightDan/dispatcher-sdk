"""A failed cleanup-owner construction must not authorize another owner."""

import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


class _Runtime:
    def __init__(self):
        self.closes = 0

    def run_once(self):
        return None

    def reap(self):
        return []

    def close(self):
        self.closes += 1


class _Bridge:
    def pump(self, *, limit):
        return None

    def sweep(self, *, limit):
        return None


class StartStopConstructorFailureTests(unittest.TestCase):
    def test_failed_stop_owner_constructor_is_not_replaced(self):
        for hook_enabled in (False, True):
            with self.subTest(hook=hook_enabled):
                runtime, hook_calls = _Runtime(), []
                hook = (lambda: hook_calls.append('called')) if hook_enabled else None
                host = RuntimeHost(runtime, _Bridge(), before_runtime_close=hook)
                unlocked, release = threading.Event(), threading.Event()
                startup_error = RuntimeError('executor constructor failed')
                owner_error = RuntimeError('shutdown thread constructor failed')
                outcomes, attempts = [], []
                waiter_entered, waiter_outcomes = threading.Event(), []
                original_thread = threading.Thread
                original_selection_wait = host._startup_cleanup_selected.wait

                class GateLock:
                    def __init__(self, lock):
                        self.lock, self.gated = lock, False

                    def __enter__(self):
                        self.lock.__enter__()
                        return self

                    def __exit__(self, *args):
                        result = self.lock.__exit__(*args)
                        if (threading.current_thread() is starter and not self.gated
                                and host._startup_construction_published):
                            self.gated = True
                            unlocked.set()
                            if not release.wait(5):
                                raise TimeoutError('test did not release startup')
                        return result

                    def __getattr__(self, name):
                        return getattr(self.lock, name)

                def start():
                    try:
                        host.start()
                    except BaseException as error:
                        outcomes.append(error)

                def construct(*args, **kwargs):
                    if kwargs.get('name') == 'runtime-host-shutdown':
                        attempts.append('shutdown')
                        raise owner_error
                    return original_thread(*args, **kwargs)

                def reserve(*args, **kwargs):
                    attempts.append('shutdown')
                    raise owner_error

                def observe_join():
                    try:
                        waiter_outcomes.append(('return', host.join(timeout=None)))
                    except BaseException as error:
                        waiter_outcomes.append(('error', error))

                def selected_wait(timeout=None):
                    waiter_entered.set()
                    return original_selection_wait(timeout)

                starter = original_thread(target=start, name='test-start-constructor', daemon=True)
                waiter = original_thread(target=observe_join, name='test-join-observer', daemon=True)
                host._lock = GateLock(host._lock)
                fixture = {'runtime': runtime, 'host': host, 'starter': starter,
                           'release': release, 'outcomes': outcomes, 'attempts': attempts,
                           'startup_error': startup_error, 'owner_error': owner_error,
                           'waiter': waiter, 'waiter_outcomes': waiter_outcomes}
                _RETAINED.append(fixture)
                primary = None
                try:
                    with patch('dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor', side_effect=startup_error), \
                            patch('dispatcher_sdk.execution_kernel.host.threading.Thread', side_effect=construct), \
                            patch.object(host._stop_launcher, 'owner', side_effect=reserve), \
                            patch.object(host._startup_cleanup_selected, 'wait', side_effect=selected_wait):
                        starter.start()
                        self.assertTrue(unlocked.wait(2), 'startup did not reach ownership handoff')
                        waiter.start()
                        self.assertTrue(waiter_entered.wait(2), 'join did not enter the selection wait')
                        self.assertTrue(waiter.is_alive())
                        with self.assertRaises(RuntimeError) as first:
                            host.stop(timeout=.2)
                        self.assertIs(first.exception, owner_error)
                        self.assertEqual(attempts, ['shutdown'])
                        waiter.join(2)
                        self.assertFalse(waiter.is_alive(), 'join remained blocked after constructor failure')
                        self.assertEqual(waiter_outcomes, [('return', False)])
                        self.assertFalse(release.is_set())
                        self.assertEqual(runtime.closes, 0)
                        self.assertIsNone(host._shutdown_owner)
                        self.assertEqual(attempts, ['shutdown'])
                        release.set()
                        starter.join(2)
                        self.assertFalse(starter.is_alive())
                        self.assertEqual(len(outcomes), 1)
                        self.assertIs(outcomes[0], startup_error)
                        self.assertEqual(runtime.closes, 0)
                        self.assertEqual(hook_calls, [])
                        self.assertEqual(attempts, ['shutdown'])
                        with self.assertRaises(RuntimeError) as later:
                            host.stop(timeout=.2)
                        self.assertTrue(later.exception is owner_error or later.exception.__cause__ is owner_error)
                        self.assertEqual(attempts, ['shutdown'])
                        self.assertEqual(runtime.closes, 0)
                except BaseException as error:
                    primary = error
                    fixture['primary'] = error
                    raise
                finally:
                    release.set()
                    if starter.ident is not None:
                        starter.join(6)
                    if waiter.ident is not None:
                        waiter.join(.5)
                    owner = host._shutdown_owner
                    if owner is not None and owner.ident is not None:
                        owner.join(6)
                    settled = (starter.ident is not None and not starter.is_alive()
                               and (waiter.ident is None or not waiter.is_alive())
                               and (owner is None or (owner.ident is not None and not owner.is_alive())))
                    # Cleanup never had an owner; retain the runtime and any
                    # blocked observer even if the fixture caller exits.
                    if not settled and primary is None:
                        self.fail('test owners remain unconfirmed; fixture retained')


if __name__ == '__main__':
    unittest.main()
