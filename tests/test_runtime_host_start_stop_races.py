import sys
import threading
import unittest

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


class _Runtime:
    def reap(self):
        pass

    def run_once(self):
        return None

    def close(self):
        pass


class _Bridge:
    def sweep(self, *, limit):
        return None

    def pump(self, *, limit):
        return None


class RuntimeHostStartStopRaceTests(unittest.TestCase):
    def _fixture(self, host, gates):
        fixture = {"host": host, "gates": gates, "threads": [], "errors": []}
        _RETAINED.append(fixture)

        def cleanup():
            primary = sys.exc_info()[1]
            for gate in gates:
                gate.set()
            for thread in fixture["threads"]:
                thread.join(7)
            # Stop runs in its own retained owner so cleanup remains bounded even
            # if an implementation regression prevents stop from returning.
            def stop_host():
                try:
                    fixture["stopped"] = host.stop(timeout=3)
                except BaseException as error:
                    fixture["errors"].append(error)

            owner = threading.Thread(target=stop_host, daemon=True)
            fixture["cleanup_owner"] = owner
            owner.start()
            owner.join(6)
            coordinator = host._coordinator
            if coordinator is not None and coordinator.ident is not None:
                coordinator.join(3)
            complete = (not owner.is_alive() and fixture.get("stopped") is True
                        and all(not thread.is_alive() for thread in fixture["threads"])
                        and (coordinator is None or
                             (coordinator.ident is not None and not coordinator.is_alive()))
                        and not fixture["errors"])
            if complete:
                _RETAINED.remove(fixture)
            elif primary is None:
                raise AssertionError("host fixture cleanup unconfirmed; exact owners retained")

        self.addCleanup(cleanup)
        return fixture

    def test_stop_during_startup_does_not_republish_running(self):
        entered, release = threading.Event(), threading.Event()
        observed, allow_return = threading.Event(), threading.Event()

        class Runtime(_Runtime):
            def reap(self):
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("startup gate timed out")

        host = RuntimeHost(Runtime(), _Bridge())
        fixture = self._fixture(host, [release, allow_return])
        original = host._startup
        states = []

        def startup():
            result = original()
            with host._lock:
                states.append((host._state, host._stop_event.is_set()))
            observed.set()
            allow_return.wait(10)
            return result

        host._startup = startup
        host.start()
        self.assertTrue(entered.wait(3))
        results = []

        def stop():
            try:
                results.append(host.stop(timeout=6))
            except BaseException as error:
                fixture["errors"].append(error)

        stopper = threading.Thread(target=stop, daemon=True)
        stopper.start()
        fixture["threads"].append(stopper)
        self.assertTrue(host._stop_event.wait(3))
        release.set()
        self.assertTrue(observed.wait(3))
        self.assertEqual(len(states), 1)
        self.assertTrue(states[0][1])
        self.assertNotEqual(states[0][0], "running")
        allow_return.set()
        stopper.join(7)
        self.assertFalse(stopper.is_alive())
        self.assertEqual(results, [True])

    def test_startup_error_formatting_does_not_hold_host_lock(self):
        app_lock = threading.Lock()
        app_held, allow_health = threading.Event(), threading.Event()
        formatting, health_done, format_timeout = (threading.Event() for _ in range(3))

        class Error(Exception):
            def __str__(self):
                formatting.set()
                if app_lock.acquire(timeout=5):
                    app_lock.release()
                else:
                    format_timeout.set()
                return "startup error"

        error = Error()

        class Runtime(_Runtime):
            first = True

            def reap(self):
                if self.first:
                    self.first = False
                    raise error

        host = RuntimeHost(Runtime(), _Bridge())
        fixture = self._fixture(host, [allow_health])

        def app_owner():
            try:
                with app_lock:
                    app_held.set()
                    if not allow_health.wait(8):
                        raise TimeoutError("health gate timed out")
                    host.health()
                    health_done.set()
            except BaseException as exc:
                fixture["errors"].append(exc)

        owner = threading.Thread(target=app_owner, daemon=True)
        owner.start()
        fixture["threads"].append(owner)
        self.assertTrue(app_held.wait(3))
        host.start()
        self.assertTrue(formatting.wait(3))
        allow_health.set()
        self.assertTrue(health_done.wait(2), "health blocked by startup error formatting")
        self.assertFalse(format_timeout.is_set())
        owner.join(3)
        self.assertFalse(owner.is_alive())
        self.assertEqual(fixture["errors"], [])
