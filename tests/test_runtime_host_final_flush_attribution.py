"""Final flush attribution must exclude errors from other threads."""

import sys
import threading
import time
import unittest

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


class _Runtime:
    def __init__(self):
        self.closed = threading.Event()

    def reap(self):
        pass

    def run_once(self):
        return None

    def close(self):
        self.closed.set()


class _Bridge:
    def __init__(self):
        self.host = None
        self.final_entered = threading.Event()
        self.release_final = threading.Event()

    def sweep(self, *, limit):
        return None

    def pump(self, *, limit):
        if threading.current_thread() is self.host._final_flush_owner:
            self.final_entered.set()
            if not self.release_final.wait(5):
                raise TimeoutError("test did not release final flush")
        return None


class FinalFlushAttributionTests(unittest.TestCase):
    def test_unrelated_error_during_successful_final_flush(self):
        for source in ("worker", "pump", "progress_hook"):
            with self.subTest(source=source):
                self._case(unrelated_source=source)

    def test_final_progress_hook_failure_retains_original_exception(self):
        self._case(fail_progress=True)

    def _case(self, *, unrelated_source=None, fail_progress=False):
        runtime = _Runtime()
        bridge = _Bridge()
        original = RuntimeError("final progress hook failure")

        def progress_hook():
            if fail_progress and threading.current_thread() is host._final_flush_owner:
                raise original
            return False

        host = RuntimeHost(runtime, bridge, worker_count=1, progress_hook=progress_hook)
        bridge.host = host
        fixture = {"host": host, "runtime": runtime, "bridge": bridge,
                   "threads": [], "outcomes": [], "cleanup_errors": [],
                   "original": original}
        _RETAINED.append(fixture)

        def stop():
            try:
                fixture["outcomes"].append(("return", host.stop(timeout=5)))
            except BaseException as error:
                fixture["outcomes"].append(("error", error))

        try:
            host.start()
            deadline = time.monotonic() + 3
            while host.health().state != "running" and time.monotonic() < deadline:
                threading.Event().wait(.01)
            self.assertEqual(host.health().state, "running")
            owner = threading.Thread(target=stop, daemon=True)
            fixture["threads"].append(owner)
            owner.start()
            self.assertTrue(bridge.final_entered.wait(3), "final pump did not enter")
            if unrelated_source is not None:
                # Exercise the real concurrent error-reporting path on this
                # thread, including the same source as final-flush work.
                host._record_error(unrelated_source, RuntimeError("unrelated error"))
            bridge.release_final.set()
            owner.join(6)
            self.assertFalse(owner.is_alive(), "stop remained active")
            self.assertTrue(runtime.closed.is_set(), "runtime close did not return")
            phase = next(p for p in host.stop_report.phases if p.name == "final_pump")
            if fail_progress:
                self.assertEqual(host.health().last_error.source, "progress_hook")
                self.assertEqual(phase.status, "failed")
                self.assertTrue(any(error is original for error in host._shutdown_errors))
                self.assertEqual(len(fixture["outcomes"]), 1)
                kind, error = fixture["outcomes"][0]
                self.assertEqual(kind, "error")
                self.assertIsInstance(error, RuntimeError)
                self.assertIs(error.__cause__.__cause__, original)
            else:
                self.assertEqual(host.health().last_error.source, unrelated_source)
                self.assertEqual(phase.status, "completed", "unrelated error attributed to final flush")
                self.assertEqual(fixture["outcomes"], [("return", True)])
        finally:
            primary = sys.exc_info()[1]
            fixture["primary"] = primary
            bridge.release_final.set()
            if not fixture["threads"] and host._coordinator is not None:
                owner = threading.Thread(target=stop, daemon=True)
                fixture["threads"].append(owner)
                try:
                    owner.start()
                except BaseException as error:
                    fixture["cleanup_errors"].append(error)
            for owner in fixture["threads"]:
                if owner.ident is not None:
                    owner.join(6)
            coordinator = host._coordinator
            if coordinator is not None and coordinator.ident is not None:
                coordinator.join(6)
            settled = (runtime.closed.is_set() and coordinator is not None
                       and coordinator.ident is not None and not coordinator.is_alive()
                       and all(t.ident is not None and not t.is_alive() for t in fixture["threads"]))
            # Keep the original stop exception available alongside the test
            # assertion, even when the runtime did close successfully.
            if (settled and not fixture["cleanup_errors"]
                    and not any(kind == "error" for kind, _ in fixture["outcomes"])):
                _RETAINED.remove(fixture)
            elif not settled and primary is None:
                raise AssertionError("host cleanup is unconfirmed; exact owners retained")


if __name__ == "__main__":
    unittest.main()
