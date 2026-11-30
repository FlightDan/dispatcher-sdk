import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.orchestrator.host import OrchestratorHost, OrchestratorHostTimeoutError
from tests.test_sdk_orchestrator_host import Orchestrator


class RuntimeOwner:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls = 0
        self.stops = 0
        self.stop_report = None

    def start(self):
        self.calls += 1
        self.entered.set()
        if not self.release.wait(3):
            raise RuntimeError('fixture not released')

    def stop(self, timeout):
        self.stops += 1
        return True

    def health(self):
        return type('Health', (), {'active_workers': 0})()


class StartupHandoffTests(unittest.TestCase):
    def test_notification_constructor_failure_stops_started_runtime(self):
        host = OrchestratorHost(Orchestrator(), lambda _: None)
        runtime = host.runtime_host = RuntimeOwner()
        runtime.release.set()
        with patch('dispatcher_sdk.orchestrator.host.threading.Thread',
                   side_effect=OSError('constructor failed')):
            with self.assertRaisesRegex(OSError, 'constructor failed'):
                host.start()
        self.assertEqual(runtime.stops, 1)
        self.assertTrue(host.stop(.1))

    def test_stop_during_notification_start_waits_for_exact_thread(self):
        host = OrchestratorHost(Orchestrator(), lambda _: None)
        runtime = host.runtime_host = RuntimeOwner()
        runtime.release.set()
        entered, release = threading.Event(), threading.Event()
        original = threading.Thread.start
        outcomes = []
        def delayed(thread):
            if thread.name == 'orchestrator-host-notifications':
                entered.set()
                if not release.wait(3):
                    raise RuntimeError('fixture not released')
            return original(thread)
        def run_start():
            try:
                host.start()
            except BaseException as error:
                outcomes.append(error)
        worker = threading.Thread(target=run_start)
        with patch.object(threading.Thread, 'start', delayed):
            worker.start()
            try:
                self.assertTrue(entered.wait(1))
                with self.assertRaises(OrchestratorHostTimeoutError) as caught:
                    host.stop(.05)
                self.assertIn('notification_join', caught.exception.report.unfinished_phases)
            finally:
                release.set()
                worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(outcomes), 1)
        self.assertTrue(host.stop(1))
        self.assertFalse(host._thread.is_alive())

    def test_reentrant_start_and_stop_are_rejected(self):
        host = OrchestratorHost(Orchestrator())
        runtime = host.runtime_host = RuntimeOwner()
        def start():
            with self.assertRaisesRegex(RuntimeError, 'reenter'):
                host.start()
            with self.assertRaisesRegex(RuntimeError, 'startup cannot stop'):
                host.stop(.01)
        runtime.start = start
        self.assertIs(host.start(), host)
        self.assertTrue(host.stop(.1))

    def test_stop_fences_pending_runtime_start_and_duplicate_waits(self):
        host = OrchestratorHost(Orchestrator(), lambda _: None)
        runtime = host.runtime_host = RuntimeOwner()
        outcomes = []
        def start():
            try:
                host.start()
            except BaseException as error:
                outcomes.append(error)
        first, second = threading.Thread(target=start), threading.Thread(target=start)
        first.start()
        self.assertTrue(runtime.entered.wait(1))
        second.start()
        try:
            before = time.monotonic()
            with self.assertRaises(OrchestratorHostTimeoutError) as caught:
                host.stop(.05)
            self.assertLess(time.monotonic() - before, .5)
            self.assertIn('notification_join', caught.exception.report.unfinished_phases)
            self.assertTrue(caught.exception.report.can_continue_waiting)
            self.assertEqual(runtime.calls, 1)
        finally:
            runtime.release.set()
            first.join(2)
            second.join(2)
        self.assertFalse(first.is_alive() or second.is_alive())
        self.assertEqual(len(outcomes), 2)
        self.assertIsNone(host._thread)
        self.assertTrue(host.stop(.5))

    def test_unconfirmed_notification_start_cannot_report_success(self):
        host = OrchestratorHost(Orchestrator(), lambda _: None)
        runtime = host.runtime_host = RuntimeOwner()
        runtime.release.set()
        original = threading.Thread.start
        def start(thread):
            if thread.name == 'orchestrator-host-notifications':
                raise OSError('unknown start')
            return original(thread)
        with patch.object(threading.Thread, 'start', start):
            with self.assertRaisesRegex(OSError, 'unknown start'):
                host.start()
        with self.assertRaises(OrchestratorHostTimeoutError) as caught:
            host.stop(.01)
        self.assertIn('notification_join', caught.exception.report.unfinished_phases)
        self.assertTrue(caught.exception.report.can_continue_waiting)

    def test_start_raises_after_thread_entry_then_stop_joins_it(self):
        host = OrchestratorHost(Orchestrator(), lambda _: None)
        runtime = host.runtime_host = RuntimeOwner()
        runtime.release.set()
        original = threading.Thread.start
        entered = threading.Event()
        host._deliver = entered.set
        def start(thread):
            if thread.name == 'orchestrator-host-notifications':
                original(thread)
                self.assertTrue(entered.wait(1))
                raise OSError('lost start result')
            return original(thread)
        with patch.object(threading.Thread, 'start', start):
            with self.assertRaisesRegex(OSError, 'lost start result'):
                host.start()
        self.assertTrue(host.stop(1))
        self.assertFalse(host._thread.is_alive())


if __name__ == '__main__':
    unittest.main()
