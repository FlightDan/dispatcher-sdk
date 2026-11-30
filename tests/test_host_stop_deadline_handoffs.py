from tests._host_owner_handoff import patch_host_start, start_host_owner_or_thread
import threading
import time
import unittest
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost
from dispatcher_sdk.orchestrator.host import OrchestratorHost, OrchestratorHostTimeoutError


_RETAINED = []
_TIMEOUT = 0.12
_OBSERVATION = 0.8
_SCHEDULING_ALLOWANCE = 0.25


class _Runtime:
    def __init__(self, *, block_worker=False):
        self.kernel = object()
        self.worker_entered = threading.Event()
        self.worker_release = threading.Event()
        if not block_worker:
            self.worker_release.set()
        self.closes = 0
        self.stop_requests = 0

    def run_once(self):
        self.worker_entered.set()
        if not self.worker_release.wait(5):
            raise TimeoutError("worker gate was not released")

    def reap(self):
        return []

    def request_stop(self):
        self.stop_requests += 1

    def close(self):
        self.closes += 1


class _Bridge:
    def pump(self, *, limit):
        return type("Report", (), {"dispatch_deliveries": 0})()

    def sweep(self, *, limit):
        return self.pump(limit=limit)


class _Orchestrator:
    def __init__(self, runtime):
        self.runtime = runtime
        self.kernel = runtime.kernel

    def flush(self, *, limit):
        return 0

    def sync(self):
        pass

    def collect_notifications(self, *, limit):
        return 0

    def deliver_notifications(self, callback, **options):
        return 0


class HostStopDeadlineHandoffTests(unittest.TestCase):
    def test_second_stop_is_bounded_while_revocation_owner_start_is_unresolved(self):
        runtime = _Runtime(block_worker=True)
        host = RuntimeHost(runtime, _Bridge(), worker_count=1, pump_interval=.01)
        host.start()
        gate_entered, gate_release = threading.Event(), threading.Event()
        original_start = start_host_owner_or_thread
        owners, errors = [], []

        def gated_start(thread):
            if thread.name == 'runtime-host-stop-request':
                owners.append(thread)
                gate_entered.set()
                if not gate_release.wait(5):
                    raise TimeoutError('revocation start gate was not released')
            return original_start(thread)

        def request_stop():
            try:
                host._request_runtime_stop_once(wait=False)
            except BaseException as exc:
                errors.append(exc)

        caller = threading.Thread(target=request_stop, daemon=True)
        try:
            self.assertTrue(runtime.worker_entered.wait(2))
            with patch_host_start( gated_start):
                caller.start()
                self.assertTrue(gate_entered.wait(2))
                began = time.monotonic()
                self.assertFalse(host.stop(timeout=_TIMEOUT))
                self.assertLess(time.monotonic() - began, _TIMEOUT + _SCHEDULING_ALLOWANCE)
                self.assertEqual(runtime.closes, 0)
                self.assertEqual(runtime.stop_requests, 0)
                self.assertEqual(len(owners), 1)
                self.assertIs(host._runtime_stop_owner, owners[0])
                self.assertTrue(host.stop_report.can_continue_waiting)
        finally:
            gate_release.set()
            runtime.worker_release.set()
            if caller.ident is not None:
                caller.join(6)
            stopped = host.stop(timeout=3)
        self.assertFalse(caller.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(stopped)
        self.assertEqual(runtime.stop_requests, 1)
        self.assertEqual(runtime.closes, 1)

    def _exercise(self, *, blocked_name, running=False, startup=False, public=False):
        runtime = _Runtime(block_worker=running)
        host = (OrchestratorHost(_Orchestrator(runtime), worker_count=1, pump_interval=.01)
                if public else RuntimeHost(runtime, _Bridge(), worker_count=1, pump_interval=.01))
        gate_entered, gate_release = threading.Event(), threading.Event()
        stopper_done = threading.Event()
        result = {}
        fixture = {"host": host, "runtime": runtime, "owners": [], "threads": []}
        _RETAINED.append(fixture)
        original_start = start_host_owner_or_thread

        def gated_start(thread):
            if thread.name == blocked_name:
                fixture["owners"].append(thread)
                gate_entered.set()
                if not gate_release.wait(5):
                    raise TimeoutError("thread-start gate was not released")
            return original_start(thread)

        def invoke_start():
            try:
                host.start()
            except BaseException as exc:
                result["start_error"] = exc

        def invoke_stop():
            began = time.monotonic()
            try:
                result["stop"] = host.stop(timeout=_TIMEOUT)
            except BaseException as exc:
                result["stop_error"] = exc
            finally:
                result["elapsed"] = time.monotonic() - began
                stopper_done.set()

        def launch(target, name):
            thread = threading.Thread(target=target, name=name, daemon=True)
            fixture["threads"].append(thread)
            thread.start()
            return thread

        with patch_host_start( gated_start):
            try:
                if running:
                    host.start()
                    self.assertTrue(runtime.worker_entered.wait(2), "worker did not enter")
                if startup:
                    launch(invoke_start, "test-host-starter")
                    self.assertTrue(gate_entered.wait(2), "coordinator start did not reach gate")
                launch(invoke_stop, "test-host-stopper")
                self.assertTrue(gate_entered.wait(2), "expected owner start did not reach gate")
                self.assertTrue(stopper_done.wait(_OBSERVATION),
                                "finite stop remained blocked in thread startup or the host lock")
                self.assertLess(result["elapsed"], _TIMEOUT + _SCHEDULING_ALLOWANCE)
                if public:
                    self.assertIsInstance(result.get("stop_error"), OrchestratorHostTimeoutError)
                else:
                    self.assertNotIn("stop_error", result)
                    self.assertIs(result.get("stop"), False)
                    if startup:
                        self.assertTrue(host.stop_report.can_continue_waiting)
                self.assertEqual(runtime.closes, 0)
                self.assertEqual(len(fixture["owners"]), 1)
            finally:
                primary = sys.exc_info()[1]
                gate_release.set()
                runtime.worker_release.set()
                for thread in fixture["threads"]:
                    thread.join(6)
                # Retain the cleanup caller and exact launched owners if the
                # implementation cannot confirm shutdown, even after failure.
                def finish():
                    try:
                        fixture["stopped"] = host.stop(timeout=3)
                    except BaseException as exc:
                        fixture["cleanup_error"] = exc

                cleanup = threading.Thread(target=finish, name="test-host-cleanup", daemon=True)
                fixture["threads"].append(cleanup)
                cleanup.start()
                cleanup.join(5)
                for owner in fixture["owners"]:
                    if owner.ident is not None:
                        owner.join(3)
                complete = (all(not thread.is_alive() for thread in fixture["threads"])
                            and all(owner.ident is not None and not owner.is_alive()
                                    for owner in fixture["owners"])
                            and fixture.get("stopped") is True)
                if complete:
                    _RETAINED.remove(fixture)
                elif primary is None:
                    self.fail("host cleanup was not confirmed; exact owners remain retained")
                elif hasattr(primary, "add_note"):
                    primary.add_note("host cleanup was not confirmed; exact owners remain retained")
        if "start_error" in result:
            self.assertTrue(startup)
            self.assertIsInstance(result["start_error"], RuntimeError)
        self.assertEqual(runtime.closes, 1)
        self.assertEqual(len(fixture["owners"]), 1)
        if running:
            self.assertEqual(runtime.stop_requests, 1)

    def test_prestart_shutdown_owner_start_is_bounded(self):
        self._exercise(blocked_name="runtime-host-shutdown")

    def test_running_revocation_owner_start_is_bounded(self):
        self._exercise(blocked_name="runtime-host-stop-request", running=True)

    def test_stop_during_coordinator_start_is_bounded(self):
        self._exercise(blocked_name="runtime-host-coordinator", startup=True)

    def test_public_stop_during_coordinator_start_is_bounded(self):
        self._exercise(blocked_name="runtime-host-coordinator", startup=True, public=True)


if __name__ == "__main__":
    unittest.main()
