import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.orchestrator.host import OrchestratorHost, OrchestratorHostTimeoutError
from tests.test_host_stop_deadline_handoffs import _Orchestrator, _Runtime


class NotificationEntryHandoffTests(unittest.TestCase):
    def test_stop_signal_interruption_still_fences_and_closes_runtime(self):
        for publish_first in (False, True):
            with self.subTest(publish_first=publish_first):
                runtime = _Runtime()
                host = OrchestratorHost(_Orchestrator(runtime))
                host.start()
                original = host._stop_event.set
                failure = KeyboardInterrupt("stop signal interrupted")

                def signal():
                    if publish_first:
                        original()
                    raise failure

                with patch.object(host._stop_event, "set", side_effect=signal):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        host.stop(2)
                self.assertIs(caught.exception, failure)
                self.assertEqual(runtime.closes, 1)
                self.assertEqual(host.stop_report.status, "failed")
                with self.assertRaisesRegex(RuntimeError, "cannot restart"):
                    host.start()

    def test_stop_wake_failure_still_closes_runtime(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime))
        host.start()
        failure = OSError("wake failed")
        with patch.object(host._wake_event, "set", side_effect=failure):
            with self.assertRaises(OSError) as caught:
                host.stop(2)
        self.assertIs(caught.exception, failure)
        self.assertEqual(runtime.closes, 1)

    def test_stop_retains_runtime_and_join_errors_with_interrupt_priority(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        host.start()
        original_stop = host.runtime_host.stop
        runtime_error = OSError("runtime stop failed")
        join_error = KeyboardInterrupt("join interrupted")

        def stop_then_fail(timeout):
            original_stop(timeout=timeout)
            raise runtime_error

        try:
            with patch.object(host.runtime_host, "stop", side_effect=stop_then_fail), \
                    patch.object(host._thread, "join", side_effect=join_error):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    host.stop(2)
            self.assertIs(caught.exception, join_error)
            self.assertIn(runtime_error, caught.exception._orchestrator_host_stop_errors)
            self.assertEqual(runtime.closes, 1)
        finally:
            host.stop(2)

    def test_duplicate_cannot_succeed_before_outcome_publication(self):
        reached, release = threading.Event(), threading.Event()
        failure = RuntimeError("publication interrupted")

        class InterruptedHost(OrchestratorHost):
            def __setattr__(self, name, value):
                if name == "_startup_outcome" and value == (None,):
                    reached.set()
                    release.wait(3)
                    raise failure
                super().__setattr__(name, value)

        runtime = _Runtime()
        host = InterruptedHost(_Orchestrator(runtime))
        results = []

        def start():
            try:
                results.append(host.start())
            except BaseException as error:
                results.append(error)

        first, second = threading.Thread(target=start), threading.Thread(target=start)
        first.start()
        try:
            self.assertTrue(reached.wait(2))
            second.start()
        finally:
            release.set()
            first.join(3)
            if second.ident is not None:
                second.join(3)
        self.assertFalse(first.is_alive() or second.is_alive())
        self.assertEqual(len(results), 2)
        self.assertIn(failure, results)
        self.assertTrue(all(isinstance(result, RuntimeError) for result in results))
        self.assertEqual(runtime.closes, 1)

    def test_unknown_notification_owner_keeps_health_stopping(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        original = threading.Thread.start

        def start(thread):
            if thread.name == "orchestrator-host-notifications":
                raise OSError("unknown notification start")
            return original(thread)

        with patch.object(threading.Thread, "start", start):
            with self.assertRaises(OSError):
                host.start()
        self.assertEqual(host.health().state, "stopping")
        with self.assertRaises(OrchestratorHostTimeoutError):
            host.stop(.01)

    def test_signal_failure_does_not_skip_runtime_cleanup(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        startup_error = OSError("constructor")
        signal_error = KeyboardInterrupt("signal")
        original = threading.Thread

        def construct(*args, **kwargs):
            if kwargs.get("name") == "orchestrator-host-notifications":
                raise startup_error
            return original(*args, **kwargs)

        with patch("dispatcher_sdk.orchestrator.host.threading.Thread",
                   side_effect=construct), patch.object(host._wake_event, "set", side_effect=signal_error):
            with self.assertRaises(KeyboardInterrupt) as caught:
                host.start()
        self.assertIs(caught.exception, signal_error)
        self.assertIn(startup_error, caught.exception._orchestrator_host_cleanup_errors)
        self.assertEqual(runtime.closes, 1)

    def test_exit_before_entry_fails_start_and_closes_runtime(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        host._notification_main = lambda: None
        with self.assertRaisesRegex(RuntimeError, "exited before entry"):
            host.start()
        self.assertEqual(runtime.closes, 1)
        self.assertTrue(host.stop(1))

    def test_stop_is_bounded_while_entry_is_pending(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        entered = threading.Event()
        release = threading.Event()
        original = host._notification_main
        errors = []

        def delayed_entry():
            entered.set()
            release.wait(3)
            original()

        def start():
            try:
                host.start()
            except BaseException as error:
                errors.append(error)

        host._notification_main = delayed_entry
        starter = threading.Thread(target=start)
        starter.start()
        try:
            self.assertTrue(entered.wait(2))
            before = time.monotonic()
            with self.assertRaises(OrchestratorHostTimeoutError):
                host.stop(.05)
            self.assertLess(time.monotonic() - before, .5)
        finally:
            release.set()
            starter.join(3)
        self.assertFalse(starter.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertTrue(host.stop(2))
        self.assertEqual(runtime.closes, 1)

    def test_stop_is_bounded_during_notification_construction(self):
        runtime = _Runtime()
        host = OrchestratorHost(_Orchestrator(runtime), lambda _: None)
        entered = threading.Event()
        release = threading.Event()
        original = threading.Thread
        errors = []

        def construct(*args, **kwargs):
            if kwargs.get("name") == "orchestrator-host-notifications":
                entered.set()
                release.wait(3)
            return original(*args, **kwargs)

        def start():
            try:
                host.start()
            except BaseException as error:
                errors.append(error)

        starter = original(target=start)
        with patch("dispatcher_sdk.orchestrator.host.threading.Thread", side_effect=construct):
            starter.start()
            try:
                self.assertTrue(entered.wait(2))
                before = time.monotonic()
                with self.assertRaises(OrchestratorHostTimeoutError):
                    host.stop(.05)
                self.assertLess(time.monotonic() - before, .5)
            finally:
                release.set()
                starter.join(3)
        self.assertFalse(starter.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsNone(host._thread)
        self.assertTrue(host.stop(2))
        self.assertEqual(runtime.closes, 1)
