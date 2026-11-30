"""A pending coordinator start may resolve without ever entering its target."""

import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from tests.test_host_stop_deadline_handoffs import _Bridge, _Runtime


class CoordinatorStartResolutionTests(unittest.TestCase):
    def test_reentrant_unbounded_stop_and_join_do_not_wait_on_start_caller(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge(), worker_count=1)
        original_start = threading.Thread.start
        observed = []

        def start(thread):
            if thread.name == "runtime-host-coordinator":
                observed.extend((host.join(), host.stop()))
            return original_start(thread)

        with patch.object(threading.Thread, "start", start):
            with self.assertRaises(RuntimeError):
                host.start()
        self.assertEqual(observed, [False, False])
        self.assertTrue(host.stop(timeout=3))
        self.assertEqual(runtime.closes, 1)

    def test_unbounded_stop_and_join_wake_when_pending_start_raises(self):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge(), worker_count=1)
        start_gate = threading.Event()
        entered_gate = threading.Event()
        waiters_entered = {name: threading.Event() for name in ("wait-start", "wait-stop", "wait-join")}
        original_thread_start = threading.Thread.start
        original_wait = host._coordinator_start_resolved.wait
        failure = RuntimeError("injected failure before coordinator launch")
        outcomes = {}
        captured = []

        def wait_resolution(timeout=None):
            name = threading.current_thread().name
            if name in waiters_entered:
                waiters_entered[name].set()
            return original_wait(timeout)

        def start(thread):
            if thread.name == "runtime-host-coordinator":
                captured.append(thread)
                entered_gate.set()
                if not start_gate.wait(5):
                    raise TimeoutError("test did not release start")
                raise failure
            return original_thread_start(thread)

        def call(name, function):
            try:
                outcomes[name] = function()
            except BaseException as exc:
                outcomes[name] = exc

        starter = threading.Thread(target=call, args=("start", host.start), daemon=True)
        second = threading.Thread(target=call, args=("second", host.start), name="wait-start", daemon=True)
        stopper = threading.Thread(target=call, args=("stop", host.stop), name="wait-stop", daemon=True)
        joiner = threading.Thread(target=call, args=("join", host.join), name="wait-join", daemon=True)
        launched = []
        try:
            with patch.object(host._coordinator_start_resolved, "wait", wait_resolution), \
                    patch.object(threading.Thread, "start", start):
                starter.start()
                self.assertTrue(entered_gate.wait(2))
                second.start()
                self.assertTrue(waiters_entered["wait-start"].wait(2))
                stopper.start()
                joiner.start()
                for event in waiters_entered.values():
                    self.assertTrue(event.wait(2))
                start_gate.set()
                for thread in (starter, second, stopper, joiner):
                    thread.join(3)
                    self.assertFalse(thread.is_alive())
            self.assertIs(outcomes["start"], failure)
            self.assertIs(outcomes["second"], failure)
            self.assertIs(outcomes["stop"], False)
            self.assertIs(outcomes["join"], False)
            self.assertEqual(runtime.closes, 0)
            self.assertEqual(len(captured), 1)
        finally:
            start_gate.set()
            for thread in (starter, second, stopper, joiner):
                if thread.ident is not None:
                    thread.join(5)
            # The injected failure above proves that this exact owner was not
            # launched; simulate a delayed launch to settle retained cleanup.
            if captured and captured[0].ident is None:
                original_thread_start(captured[0])
                launched.append(captured[0])
            for owner in launched:
                owner.join(5)
            if captured and captured[0].ident is not None and not captured[0].is_alive():
                host.stop(timeout=3)
        self.assertEqual(runtime.closes, 1)


if __name__ == "__main__":
    unittest.main()
