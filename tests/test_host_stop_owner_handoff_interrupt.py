"""A prestart stop retains its exact owner if publication is interrupted."""

import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


# An unstarted, reserved owner is deliberately not replaced or disposed.
_UNKNOWN_OWNERS = []


class _Runtime:
    def __init__(self):
        self.closed = False

    def run_once(self):
        return None

    def reap(self):
        return None

    def close(self):
        self.closed = True


class _Bridge:
    def pump(self, *, limit):
        return None

    def sweep(self, *, limit):
        return None


class StopOwnerHandoffInterruptTests(unittest.TestCase):
    def test_thread_constructor_failure_cannot_confirm_cleanup(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        original = RuntimeError('shutdown thread constructor failed')
        fixture = {'runtime': runtime, 'host': host, 'original': original}
        _UNKNOWN_OWNERS.append(fixture)

        with patch.object(host._stop_launcher, 'owner',
                          side_effect=original) as constructor:
            with self.assertRaises(RuntimeError) as first:
                host.stop(timeout=.1)
            self.assertIs(first.exception, original)
            self.assertIsNone(host._shutdown_owner)
            self.assertIs(host._startup_cleanup_owner_error, original)
            with self.assertRaises(RuntimeError) as later:
                host.stop(timeout=.1)
            fixture['later'] = later.exception
            self.assertIs(later.exception.__cause__, original)
            self.assertEqual(constructor.call_count, 1)
            self.assertFalse(host.join(timeout=.1), 'cleanup owner construction failed')
            self.assertIsNone(host._shutdown_owner)
            self.assertFalse(runtime.closed)

    def test_interrupted_selection_keeps_exact_unstarted_owner(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        interrupt = KeyboardInterrupt('selection publication interrupted')
        fixture = {'runtime': runtime, 'host': host, 'interrupt': interrupt}
        _UNKNOWN_OWNERS.append(fixture)

        with patch.object(host._startup_cleanup_selected, 'set', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt) as caught:
                host.stop(timeout=.1)
        self.assertIs(caught.exception, interrupt)
        owner = host._shutdown_owner
        fixture['owner'] = owner
        self.assertIsInstance(owner, threading.Thread)
        self.assertIsNotNone(owner.ident)
        self.assertTrue(owner._started.is_set())
        self.assertFalse(owner._admitted)
        self.assertFalse(host._shutdown_owner_entered.is_set())
        self.assertFalse(runtime.closed)

        # Each call is independently bounded and must retain this owner.
        for operation in (host.stop, host.join):
            started = time.monotonic()
            self.assertFalse(operation(timeout=.05))
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertIs(host._shutdown_owner, owner)
            self.assertFalse(host._shutdown_owner_entered.is_set())
            self.assertFalse(runtime.closed)

        outcomes = {}
        observers = []
        fixture['observers'] = observers
        fixture['observer_outcomes'] = outcomes

        def observe(name, operation):
            try:
                outcomes[name] = ('return', operation(timeout=None))
            except BaseException as error:
                outcomes[name] = ('error', error)

        try:
            for name, operation in (('stop', host.stop), ('join', host.join)):
                observer = threading.Thread(target=observe, args=(name, operation), daemon=True)
                observers.append(observer)
                observer.start()
            for observer in observers:
                observer.join(.5)
            self.assertTrue(all(not observer.is_alive() for observer in observers),
                            'unbounded observer did not return; exact owners retained')
            self.assertEqual(outcomes, {'stop': ('return', False), 'join': ('return', False)})
            self.assertIs(host._shutdown_owner, owner)
            self.assertFalse(host._shutdown_owner_entered.is_set())
            self.assertFalse(runtime.closed)
        finally:
            # No second owner can resolve the interrupted handoff safely.
            # Keep even blocked observer threads strongly reachable.
            for observer in observers:
                if observer.ident is not None:
                    observer.join(.1)


if __name__ == '__main__':
    unittest.main()
