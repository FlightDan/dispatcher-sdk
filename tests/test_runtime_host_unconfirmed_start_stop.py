from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
import sys
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


class _Runtime:
    def __init__(self):
        self.closes = 0

    def reap(self):
        pass

    def run_once(self):
        return None

    def close(self):
        self.closes += 1


class _Bridge:
    def pump(self, *, limit):
        return None

    def sweep(self, *, limit):
        return None


class RuntimeHostUnconfirmedStartStopTests(unittest.TestCase):
    def _exercise(self, kind, launched):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        entry_gate = threading.Event()
        caller_gate = threading.Event()
        failure = RuntimeError("injected start failure")
        target_name = "runtime-host-coordinator" if kind == "coordinator" else "runtime-host-shutdown"
        field = "_coordinator" if kind == "coordinator" else "_shutdown_owner"
        error_field = "_coordinator_start_error" if kind == "coordinator" else "_shutdown_owner_start_error"
        entry_field = "_coordinator_entered" if kind == "coordinator" else "_shutdown_owner_entered"
        entry_method = "_coordinator_entry" if kind == "coordinator" else "_shutdown_owner_entry"
        real_entry = getattr(host, entry_method)

        def blocked_entry():
            if entry_gate.wait(15):
                real_entry()

        setattr(host, entry_method, blocked_entry)
        attempts, started, manual_attempted, results, errors = [], [], [], [], []
        original_start = start_host_owner_or_thread
        fixture = [host, runtime, entry_gate, caller_gate, attempts, started,
                   manual_attempted, results, errors]
        _RETAINED.append(fixture)

        def injected_start(thread):
            if thread.name != target_name:
                return original_start(thread)
            attempts.append(thread)
            if launched:
                original_start(thread)
                started.append(thread)
            raise failure

        def stop_call():
            try:
                if not caller_gate.wait(10):
                    raise TimeoutError("caller gate timed out")
                results.append(host.stop(timeout=None))
            except BaseException as exc:
                errors.append(exc)

        caller = threading.Thread(target=stop_call, daemon=True)
        fixture.append(caller)
        caller_started = False
        try:
            if kind == "coordinator":
                with patch_host_start( injected_start):
                    with self.assertRaises(RuntimeError) as caught:
                        host.start()
                self.assertIs(caught.exception, failure)
            caller.start()
            caller_started = True
            if kind == "shutdown":
                with patch_host_start( injected_start):
                    caller_gate.set()
                    caller.join(3)
            else:
                caller_gate.set()
                caller.join(3)
            self.assertFalse(caller.is_alive(), "unconfirmed owner caused an unbounded stop")
            self.assertEqual(errors, [])
            self.assertEqual(results, [False])
            self.assertEqual(len(attempts), 1)
            owner = attempts[0]
            self.assertIs(getattr(host, field), owner)
            self.assertIs(getattr(host, error_field), failure)
            self.assertFalse(getattr(host, entry_field).is_set())
            self.assertEqual(runtime.closes, 0)
            self.assertFalse(host._runtime_close_completed)
            self.assertNotEqual(host.stop_report.status, "completed")

            # The fixture knows whether its injected start actually launched
            # this exact owner. Only the proven-unstarted owner may be started.
            if not launched:
                manual_attempted.append(owner)
                original_start(owner)
                started.append(owner)
            entry_gate.set()
            owner.join(5)
            self.assertFalse(owner.is_alive())
            self.assertTrue(getattr(host, entry_field).is_set())
            self.assertIs(getattr(host, field), owner)
            self.assertTrue(host.stop(timeout=3))
            self.assertEqual(runtime.closes, 1)
            self.assertTrue(host._runtime_close_completed)
        finally:
            primary = sys.exc_info()[1]
            caller_gate.set()
            entry_gate.set()
            # Finish the exact injected owner only if the injection itself
            # proves it was never launched; otherwise retain unknown owners.
            if len(attempts) == 1 and getattr(host, field) is attempts[0]:
                owner = attempts[0]
                if (not started and not manual_attempted and not launched
                        and getattr(host, error_field) is failure):
                    manual_attempted.append(owner)
                    original_start(owner)
                    started.append(owner)
                if started and started[0] is owner:
                    owner.join(5)
            if caller_started:
                caller.join(5)
            settled = (len(attempts) == 1 and started == attempts and
                       not attempts[0].is_alive() and
                       (not caller_started or not caller.is_alive()) and
                       runtime.closes == 1 and host._runtime_close_completed)
            if settled:
                _RETAINED.remove(fixture)
            elif primary is None:
                raise AssertionError("unconfirmed exact owners retained after bounded cleanup")

    def test_coordinator_start_failure(self):
        for launched in (False, True):
            with self.subTest(launched=launched):
                self._exercise("coordinator", launched)

    def test_shutdown_owner_start_failure(self):
        for launched in (False, True):
            with self.subTest(launched=launched):
                self._exercise("shutdown", launched)
