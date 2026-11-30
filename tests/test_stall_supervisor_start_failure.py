"""Ownership of sampler startup remains explicit across partial failures."""
import threading
import time
import unittest
import sys
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.observability.supervision import StallSupervisor

_RETAINED = []


def cleanup(service, *, release=None, launcher=None, launcher_entered=None, retained=None):
    original = sys.exc_info()[1]
    try:
        if release is not None:
            release.set()
        service._stop.set()
        launcher_done = launcher is None
        if launcher is not None and launcher_entered.wait(.1):
            launcher.join(2)
            launcher_done = not launcher.is_alive()
        if service.close(timeout=2)['state'] == 'closed' and launcher_done:
            if service in _RETAINED:
                _RETAINED.remove(service)
            if retained is not None and retained in _RETAINED:
                _RETAINED.remove(retained)
    except BaseException as error:
        _RETAINED.append((original, error, service, launcher, retained))
        if original is None or (isinstance(original, Exception) and not isinstance(error, Exception)):
            raise
        # Keep all owners strongly referenced when cleanup cannot prove closure.


class StallSupervisorStartFailureTests(unittest.TestCase):
    def make_service(self):
        journal = SimpleNamespace(options=SimpleNamespace(flush_interval=.05, page_events=10), clock=time.time)
        service = StallSupervisor(journal, object())
        service._sample_loop = lambda: service._stop.wait(2)
        _RETAINED.append(service)
        return service

    def test_start_raises_before_launch_stays_unknown(self):
        service = self.make_service()
        with patch.object(threading.Thread, 'start', side_effect=RuntimeError('injected')):
            with self.assertRaisesRegex(RuntimeError, 'injected'):
                service.start()
        with self.assertRaisesRegex(RuntimeError, 'unknown'):
            service.start()
        self.assertEqual(service.close(timeout=.1)['state'], 'pending')
        self.assertTrue(service._storage_close_pending(time.monotonic() + .1))

    def test_start_raises_after_launch_retains_exact_sampler(self):
        service = self.make_service()
        actual_start = threading.Thread.start
        def start_then_fail(thread):
            actual_start(thread)
            raise RuntimeError('after start')
        try:
            with patch.object(threading.Thread, 'start', start_then_fail):
                with self.assertRaisesRegex(RuntimeError, 'after start'):
                    service.start()
            sampler = service._sampler
            self.assertTrue(service._sampler_entered.wait(1))
            with self.assertRaisesRegex(RuntimeError, 'unknown'):
                service.start()
            self.assertEqual(service.close(timeout=1)['state'], 'closed')
            self.assertIs(service._sampler, sampler)
            self.assertFalse(service._storage_close_pending(time.monotonic() + 1))
        finally:
            cleanup(service)

    def test_close_during_start_is_bounded_and_prevents_retry(self):
        service = self.make_service()
        entered, release, launcher_entered = threading.Event(), threading.Event(), threading.Event()
        actual_start = threading.Thread.start
        errors = []
        def delayed_start(thread):
            if thread.name == 'dispatcher-stall-sampler':
                entered.set()
                if not release.wait(2):
                    raise TimeoutError('fixture start gate')
            return actual_start(thread)
        def launch():
            launcher_entered.set()
            try:
                service.start()
            except BaseException as error:
                errors.append(error)
        launcher = threading.Thread(target=launch, daemon=True)
        retained = (launcher, launcher_entered, release, errors)
        _RETAINED.append(retained)
        try:
            with patch.object(threading.Thread, 'start', delayed_start):
                launcher.start()
                self.assertTrue(entered.wait(1))
                before = time.monotonic()
                self.assertEqual(service.close(timeout=.05)['state'], 'pending')
                self.assertLess(time.monotonic() - before, .5)
                release.set()
                launcher.join(2)
            self.assertFalse(launcher.is_alive())
            self.assertEqual(len(errors), 1)
            if not isinstance(errors[0], Exception):
                raise errors[0]
            self.assertIsInstance(errors[0], RuntimeError)
            self.assertEqual(str(errors[0]), 'stall supervisor is closing')
            self.assertEqual(service.close(timeout=1)['state'], 'closed')
            with self.assertRaisesRegex(RuntimeError, 'closed'):
                service.start()
        finally:
            cleanup(service, release=release, launcher=launcher,
                    launcher_entered=launcher_entered, retained=retained)

    def test_blocked_delivery_keeps_storage_pending(self):
        service = self.make_service()
        entered, release = threading.Event(), threading.Event()
        service.notification_bridge = lambda _: None
        def delivery():
            entered.set()
            release.wait(2)
            return {'state': 'idle'}
        service.deliver_pending = delivery
        try:
            service.start()
            self.assertTrue(entered.wait(1))
            self.assertEqual(service.close(timeout=.05)['state'], 'pending')
            self.assertTrue(service._storage_close_pending(time.monotonic() + .05))
            release.set()
            self.assertEqual(service.close(timeout=1)['state'], 'closed')
            self.assertFalse(service._storage_close_pending(time.monotonic() + 1))
            self.assertFalse(service.health()['startup_pending'])
        finally:
            cleanup(service, release=release)

    def test_delivery_start_failure_retains_original_worker(self):
        service = self.make_service()
        service.notification_bridge = lambda _: None
        actual_start = threading.Thread.start
        def fail_delivery(thread):
            if thread.name == 'dispatcher-stall-bridge':
                raise RuntimeError('delivery start interrupted')
            actual_start(thread)
        try:
            with patch.object(threading.Thread, 'start', fail_delivery):
                with self.assertRaisesRegex(RuntimeError, 'delivery start interrupted'):
                    service.start()
            delivery = service._delivery
            self.assertEqual(service.close(timeout=.1)['state'], 'pending')
            self.assertTrue(service._storage_close_pending(time.monotonic() + .1))
            self.assertIs(service._delivery, delivery)
            self.assertTrue(service.health()['startup_pending'])
        finally:
            cleanup(service)
