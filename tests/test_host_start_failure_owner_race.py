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


class _GatedHost(RuntimeHost):
    def __getattribute__(self, name):
        if name == "before_runtime_close" and threading.current_thread().name == "test-start-failure":
            entered = object.__getattribute__(self, "failure_gate_entered")
            release = object.__getattribute__(self, "failure_gate_release")
            entered.set()
            if not release.wait(5):
                raise TimeoutError("startup failure gate was not released")
        return super().__getattribute__(name)


class HostStartFailureOwnerRaceTests(unittest.TestCase):
    def test_concurrent_stop_owner_survives_precoordinator_start_failure(self):
        runtime = _Runtime()
        hook_entered, hook_release = threading.Event(), threading.Event()
        failure_entered, failure_release = threading.Event(), threading.Event()
        startup_error = RuntimeError("executor construction failed")
        hooks, outcomes, owners = [], [], []

        def before_close():
            hooks.append("hook")
            hook_entered.set()
            if not hook_release.wait(5):
                raise TimeoutError("close hook gate was not released")

        host = _GatedHost(runtime, _Bridge(), before_runtime_close=before_close)
        host.failure_gate_entered = failure_entered
        host.failure_gate_release = failure_release
        original_start = start_host_owner_or_thread

        def observed_start(thread):
            if thread.name == "runtime-host-shutdown":
                owners.append(thread)
            return original_start(thread)

        def start_host():
            try:
                host.start()
            except BaseException as exc:
                outcomes.append(exc)

        caller = threading.Thread(target=start_host, name="test-start-failure", daemon=True)
        fixture = [host, caller, owners, hook_release, failure_release]
        _RETAINED.append(fixture)
        with patch("dispatcher_sdk.execution_kernel.host.ThreadPoolExecutor", side_effect=startup_error), \
                patch_host_start( observed_start):
            try:
                caller.start()
                self.assertTrue(failure_entered.wait(2))
                self.assertFalse(host.stop(timeout=.1))
                self.assertTrue(hook_entered.wait(2))
                self.assertEqual(len(owners), 1)
                owner = owners[0]
                self.assertIs(host._shutdown_owner, owner)
                failure_release.set()
                caller.join(2)
                self.assertFalse(caller.is_alive())
                self.assertEqual(outcomes, [startup_error])
                self.assertIs(host._shutdown_owner, owner)
                self.assertEqual(owners, [owner])
                self.assertEqual(runtime.closes, 0)
            finally:
                primary = sys.exc_info()[1]
                failure_release.set()
                hook_release.set()
                caller.join(6)
                for owner in owners:
                    if owner.ident is not None:
                        owner.join(6)
                settled = (not caller.is_alive() and len(owners) == 1
                           and host._shutdown_owner is owners[0]
                           and host._runtime_close_completed and host._shutdown_error is None
                           and runtime.closes == 1
                           and all(owner.ident is not None and not owner.is_alive()
                                   for owner in owners))
                if settled:
                    _RETAINED.remove(fixture)
                elif primary is None:
                    self.fail("startup or shutdown owner remains unconfirmed and retained")
                elif hasattr(primary, "add_note"):
                    primary.add_note("startup or shutdown owner remains unconfirmed and retained")
        self.assertTrue(host.stop(timeout=2))
        self.assertEqual(hooks, ["hook"])
        self.assertEqual(runtime.closes, 1)


if __name__ == "__main__":
    unittest.main()
