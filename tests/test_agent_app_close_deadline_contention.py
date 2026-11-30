"""AgentApp close keeps its caller deadline across lock admission."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest


_RETAINED = []
_CLOSE_TIMEOUT = 0.15
_OBSERVATION_LIMIT = 1.0
_CHILD_TIMEOUT = 15


def _child_fixture(state_dir):
    from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult

    class Adapter:
        def execute(self, request, context):
            context.charge_turn()
            return RuntimeResult("done", "synthetic:" + request.invocation_id)

    app = AgentApp(ApplicationSpec({"worker": {}}, defaults={
        "runtime": {"model": "synthetic/model"},
    }), state_dir=state_dir, adapter=Adapter())
    fixture = {"app": app, "threads": [], "gates": [], "errors": []}
    _RETAINED.append(fixture)
    return fixture, app


def _start_thread(fixture, name, target):
    thread = threading.Thread(target=target, name=name, daemon=True)
    fixture["threads"].append(thread)
    thread.start()
    return thread


def _close_owner_snapshot(app):
    from dispatcher_sdk.agents.application import _HOSTS, _HOSTS_LOCK

    with _HOSTS_LOCK:
        registered = _HOSTS.get(app.host_key) is app
    return {
        "closed": app._closed,
        "host_lock_retained": app._host_lock is not None,
        "registered": registered,
    }


def _run_gated_close(app, fixture, release_gates, ready_events=()):
    close_result = []
    close_done = threading.Event()
    started_at = {}

    def close():
        started_at["value"] = time.monotonic()
        try:
            app.close(timeout=_CLOSE_TIMEOUT)
            close_result.append({"kind": "returned"})
        except BaseException as error:
            close_result.append({"kind": "error", "type": type(error).__name__,
                                 "message": str(error)})
        finally:
            close_done.set()

    closer = _start_thread(fixture, "bounded-agent-app-close", close)
    ready = all(event.wait(3) for event in ready_events)
    returned_before_release = close_done.wait(_OBSERVATION_LIMIT) if ready else False
    elapsed_before_release = (time.monotonic() - started_at["value"]
                              if started_at else None)
    ownership_before_release = _close_owner_snapshot(app)

    # Always release every gate before joining or attempting a cleanup retry.
    for gate in release_gates:
        gate.set()
    closer.join(4)
    alive_after_release = closer.is_alive()
    return {
        "ready": ready,
        "returned_before_release": returned_before_release,
        "elapsed_before_release": elapsed_before_release,
        "close_result": close_result,
        "ownership_before_release": ownership_before_release,
        "closer_alive_after_release": alive_after_release,
        "close_done": close_done,
    }


def _foreground_reacquisition_case(state_dir):
    from dispatcher_sdk.agents import AgentServer, ApplicationSpec, RuntimeResult

    class Adapter:
        def execute(self, request, context):
            context.charge_turn()
            return RuntimeResult("done", "synthetic:" + request.invocation_id)

    server = AgentServer(ApplicationSpec({"worker": {}}, defaults={
        "runtime": {"model": "synthetic/model"},
    }), state_dir=state_dir, adapter=Adapter())
    app = server.app
    fixture = {"app": app, "server": server, "threads": [], "gates": [], "errors": []}
    _RETAINED.append(fixture)
    http_closed = threading.Event()
    app_lock_held = threading.Event()
    release_app_lock = threading.Event()
    original_close_unstarted = server.http.close_unstarted

    def close_unstarted_then_contend():
        original_close_unstarted()
        http_closed.set()
        if not app_lock_held.wait(5):
            raise TimeoutError("foreground fixture did not acquire the app lock")

    server.http.close_unstarted = close_unstarted_then_contend

    def hold_app_lock():
        if not http_closed.wait(5):
            raise TimeoutError("foreground HTTP close did not reach the interleaving")
        with app._lock:
            app_lock_held.set()
            if not release_app_lock.wait(8):
                raise TimeoutError("foreground app-lock gate was not released")

    _start_thread(fixture, "foreground-app-lock-holder", hold_app_lock)
    fixture["gates"].append(release_app_lock)
    result = _run_gated_close(app, fixture, fixture["gates"], (app_lock_held,))
    result["ok"] = (
        result["ready"]
        and result["returned_before_release"]
        and result["close_result"]
        and result["close_result"][0]["kind"] == "error"
        and result["close_result"][0]["type"] in {"TimeoutError", "OrchestratorHostTimeoutError"}
        and result["ownership_before_release"] == {
            "closed": False, "host_lock_retained": True, "registered": True,
        }
        and not result["closer_alive_after_release"]
    )
    return result


def _begin_shutdown_lock_case(state_dir):
    fixture, app = _child_fixture(state_dir)
    coordination = app.coordination
    lock_held = threading.Event()
    release_lock = threading.Event()

    def hold_condition_lock():
        with coordination._quiescence:
            lock_held.set()
            if not release_lock.wait(8):
                raise TimeoutError("begin_shutdown condition-lock gate was not released")

    _start_thread(fixture, "coordination-begin-lock-holder", hold_condition_lock)
    fixture["gates"].append(release_lock)
    result = _run_gated_close(app, fixture, fixture["gates"], (lock_held,))
    result["ok"] = (
        result["ready"]
        and result["returned_before_release"]
        and result["close_result"]
        and result["close_result"][0]["kind"] == "error"
        and result["close_result"][0]["type"] in {"TimeoutError", "OrchestratorHostTimeoutError"}
        and result["ownership_before_release"] == {
            "closed": False, "host_lock_retained": True, "registered": True,
        }
        and not result["closer_alive_after_release"]
    )
    return result


def _wait_entry_lock_case(state_dir):
    fixture, app = _child_fixture(state_dir)
    coordination = app.coordination
    shutdown_returned = threading.Event()
    lock_held = threading.Event()
    release_lock = threading.Event()
    original_begin_shutdown = coordination.begin_shutdown

    def begin_shutdown_then_contend(*args, **kwargs):
        result = original_begin_shutdown(*args, **kwargs)
        shutdown_returned.set()
        if not lock_held.wait(5):
            raise TimeoutError("wait-entry fixture did not acquire the condition lock")
        return result

    coordination.begin_shutdown = begin_shutdown_then_contend

    def acquire_after_shutdown():
        if not shutdown_returned.wait(5):
            raise TimeoutError("begin_shutdown did not complete")
        with coordination._quiescence:
            lock_held.set()
            if not release_lock.wait(8):
                raise TimeoutError("wait-entry condition-lock gate was not released")

    _start_thread(fixture, "coordination-wait-entry-lock-holder", acquire_after_shutdown)
    fixture["gates"].append(release_lock)
    result = _run_gated_close(app, fixture, fixture["gates"], (lock_held,))
    result["ok"] = (
        result["ready"]
        and result["returned_before_release"]
        and result["close_result"]
        and result["close_result"][0]["kind"] == "error"
        and result["close_result"][0]["type"] in {"TimeoutError", "OrchestratorHostTimeoutError"}
        and result["ownership_before_release"] == {
            "closed": False, "host_lock_retained": True, "registered": True,
        }
        and not result["closer_alive_after_release"]
    )
    return result


def _wait_reacquire_lock_case(state_dir):
    fixture, app = _child_fixture(state_dir)
    coordination = app.coordination
    join_entered = threading.Event()
    lock_held = threading.Event()
    release_lock = threading.Event()

    # A finished thread in _wait_threads is a legitimate not-yet-pruned entry.
    waiter = threading.Thread(target=lambda: None, name="finished-agent-waiter")
    waiter.start()
    waiter.join(2)
    if waiter.is_alive():
        raise TimeoutError("finished-waiter fixture did not exit")
    original_join = waiter.join

    def gated_join(timeout=None):
        join_entered.set()
        if not lock_held.wait(5):
            raise TimeoutError("post-join fixture did not acquire the condition lock")
        return original_join(timeout)

    waiter.join = gated_join
    with coordination._lock:
        coordination._wait_threads.add(waiter)

    def acquire_after_waiter_join_starts():
        if not join_entered.wait(5):
            raise TimeoutError("wait_for_quiescence did not reach waiter join")
        with coordination._quiescence:
            lock_held.set()
            if not release_lock.wait(8):
                raise TimeoutError("post-join condition-lock gate was not released")

    _start_thread(fixture, "coordination-wait-reacquire-lock-holder", acquire_after_waiter_join_starts)
    fixture["gates"].append(release_lock)
    result = _run_gated_close(app, fixture, fixture["gates"], (lock_held,))
    result["ok"] = (
        result["ready"]
        and result["returned_before_release"]
        and result["close_result"]
        and result["close_result"][0]["kind"] == "error"
        and result["close_result"][0]["type"] in {"TimeoutError", "OrchestratorHostTimeoutError"}
        and result["ownership_before_release"] == {
            "closed": False, "host_lock_retained": True, "registered": True,
        }
        and not result["closer_alive_after_release"]
    )
    return result


_CASES = {
    "foreground_reacquisition": _foreground_reacquisition_case,
    "begin_shutdown_lock": _begin_shutdown_lock_case,
    "wait_entry_lock": _wait_entry_lock_case,
    "wait_reacquire_lock": _wait_reacquire_lock_case,
}


def _child_main(case, state_dir):
    report = {"case": case, "ok": False}
    try:
        result = _CASES[case](state_dir)
        result.pop("close_done", None)
        report.update(result)
    except BaseException as error:
        report.update({"error": type(error).__name__, "message": str(error)})
    finally:
        # Every child owns its app. Release gates even when setup/assertions fail,
        # then perform one bounded retry so successful child processes exit cleanly.
        fixtures = [fixture for fixture in _RETAINED if fixture.get("app") is not None]
        for fixture in fixtures:
            for gate in fixture.get("gates", ()):
                gate.set()
            for thread in fixture.get("threads", ()):
                thread.join(3)
            app = fixture["app"]
            if not app._closed and all(not thread.is_alive() for thread in fixture.get("threads", ())):
                try:
                    app.close(timeout=5)
                    fixture["cleanup_complete"] = app._closed
                except BaseException as error:
                    report["cleanup_error"] = type(error).__name__ + ": " + str(error)
                    fixture["cleanup_complete"] = False
            else:
                fixture["cleanup_complete"] = app._closed
        cleanup_complete = all(fixture.get("cleanup_complete") is True for fixture in fixtures)
        report["cleanup_complete"] = cleanup_complete
        if not cleanup_complete:
            report["ok"] = False
        sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")
        sys.stdout.flush()


class AgentAppCloseDeadlineContentionTests(unittest.TestCase):
    def _assert_child_case(self, case):
        source_dir = Path(__file__).resolve().parents[1] / "src"
        environment = os.environ.copy()
        previous = environment.get("PYTHONPATH")
        environment["PYTHONPATH"] = (str(source_dir) if not previous
                                     else str(source_dir) + os.pathsep + previous)
        with tempfile.TemporaryDirectory(prefix="agent-close-deadline-") as temporary:
            state_dir = Path(temporary) / "state"
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), "--child", case, str(state_dir)],
                capture_output=True, text=True, timeout=_CHILD_TIMEOUT, env=environment,
            )
        self.assertEqual(completed.returncode, 0, (completed.stdout, completed.stderr))
        lines = [line for line in completed.stdout.splitlines() if line.strip()]
        self.assertTrue(lines, completed.stderr)
        report = json.loads(lines[-1])
        self.assertTrue(report.get("cleanup_complete"), report)
        self.assertTrue(report.get("ok"), report)

    def test_foreground_app_lock_reacquisition_observes_close_deadline(self):
        self._assert_child_case("foreground_reacquisition")

    def test_begin_shutdown_lock_admission_observes_close_deadline(self):
        self._assert_child_case("begin_shutdown_lock")

    def test_wait_for_quiescence_entry_lock_observes_close_deadline(self):
        self._assert_child_case("wait_entry_lock")

    def test_wait_for_quiescence_post_join_reacquisition_observes_deadline(self):
        self._assert_child_case("wait_reacquire_lock")


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--child":
    _child_main(sys.argv[2], sys.argv[3])
