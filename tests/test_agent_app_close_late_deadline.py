"""AgentApp close keeps its deadline through final host-registry release."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.agents.files import FileTools


_RETAINED = []
_CLOSE_TIMEOUT = 0.15
_OBSERVATION_LIMIT = 1.0
_CHILD_TIMEOUT = 20


class _Adapter:
    def execute(self, request, context):
        from dispatcher_sdk.agents import RuntimeResult
        context.charge_turn()
        return RuntimeResult("done", "synthetic:" + request.invocation_id)


def _new_app(state_dir, *, with_workspace=False):
    from dispatcher_sdk.agents import AgentApp, ApplicationSpec

    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    options = {}
    agents = {"worker": {}}
    if with_workspace:
        workspace = state_dir.parent / "workspace"
        registry = state_dir.parent / "workspace-registry"
        workspace.mkdir(mode=0o700)
        registry.mkdir(mode=0o700)
        agents = {"worker": {"workspace": {
            "mode": "persistent", "path": str(workspace), "shared": [],
        }}}
        options.update(workspace_roots=[workspace], workspace_registry=registry)
    spec = ApplicationSpec(agents, defaults={
        "runtime": {"model": "synthetic/model"},
    })
    return AgentApp(spec, state_dir=state_dir, adapter=_Adapter(), **options)


def _hosts_registration(app):
    from dispatcher_sdk.agents.application import _HOSTS, _HOSTS_LOCK

    with _HOSTS_LOCK:
        return _HOSTS.get(app.host_key)


def _hosts_lock_case(state_dir):
    from dispatcher_sdk.agents.application import _HOSTS_LOCK

    app = _new_app(state_dir)
    fixture = {"app": app, "threads": [], "gates": []}
    _RETAINED.append(fixture)

    # Preserve the exact registry owner before gating. Never acquire the
    # deliberately held lock to inspect the registry during the close attempt.
    registered_before = _hosts_registration(app)
    host_key_before = app.host_key
    host_lock_before = app._host_lock
    host_stopped = threading.Event()
    original_stop = app.host.stop
    stop_results = []

    def observed_stop(*args, **kwargs):
        result = original_stop(*args, **kwargs)
        stop_results.append(result)
        host_stopped.set()
        return result

    app.host.stop = observed_stop
    _HOSTS_LOCK.acquire()
    fixture["gates"].append(_HOSTS_LOCK.release)
    thread = None
    close_done = threading.Event()
    close_result = []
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

    try:
        thread = threading.Thread(target=close, name="bounded-late-agent-app-close", daemon=True)
        fixture["threads"].append(thread)
        thread.start()
        host_stop_observed = host_stopped.wait(5)
        returned_before_release = close_done.wait(_OBSERVATION_LIMIT) if host_stop_observed else False
        elapsed_before_release = (time.monotonic() - started_at["value"]
                                  if started_at else None)
        # These fields do not acquire _HOSTS_LOCK. Registry state is inspected
        # only after the held lock is released.
        local_ownership_before_release = {
            "closed": app._closed,
            "host_lock_retained": app._host_lock == host_lock_before,
            "host_key_retained": app.host_key == host_key_before,
        }
    finally:
        _HOSTS_LOCK.release()
        fixture["gates"].clear()

    if thread is not None:
        try:
            thread.join(5)
            alive_after_release = thread.is_alive()
        except RuntimeError:
            alive_after_release = True
    else:
        alive_after_release = True

    # The owner may finish cleanup as soon as the gate is released. Record
    # this snapshot as evidence, but prove retention while the lock was held.
    registered_after_release = _hosts_registration(app) is app
    first_attempt_timed_out = (
        returned_before_release and bool(close_result)
        and close_result[0].get("kind") == "error"
        and close_result[0].get("type") == "TimeoutError"
    )
    retained_after_timeout = (
        first_attempt_timed_out
        and local_ownership_before_release == {
            "closed": False, "host_lock_retained": True, "host_key_retained": True,
        }
        and registered_before is app
    )

    retry_result = "not_attempted"
    if not alive_after_release:
        try:
            app.close(timeout=5)
            retry_result = "returned"
        except BaseException as error:
            retry_result = type(error).__name__ + ": " + str(error)
    final_registered = _hosts_registration(app) is app
    fixture["evidence"] = {
        "case": "hosts_lock",
        "host_stop_observed": host_stop_observed,
        "stop_results": stop_results,
        "returned_before_release": returned_before_release,
        "elapsed_before_release": elapsed_before_release,
        "first_close_result": close_result,
        "pre_gate_registered_identity_matches": registered_before is app,
        "local_ownership_before_release": local_ownership_before_release,
        "registered_after_release": registered_after_release,
        "retained_after_timeout": retained_after_timeout,
        "closer_alive_after_release": alive_after_release,
        "retry_result": retry_result,
        "final_closed": app._closed,
        "final_host_lock_released": app._host_lock is None,
        "final_registered": final_registered,
    }
    fixture["ok"] = (
        host_stop_observed and returned_before_release
        and elapsed_before_release is not None
        and elapsed_before_release <= _OBSERVATION_LIMIT
        and bool(stop_results) and stop_results[0] is True
        and retained_after_timeout and not alive_after_release
        and retry_result == "returned" and app._closed
        and app._host_lock is None and not final_registered
    )
    return fixture


def _start_close_caller(app, fixture, *, timeout):
    done = threading.Event()
    result = []
    started_at = {}

    def close():
        started_at["value"] = time.monotonic()
        try:
            app.close(timeout=timeout)
            result.append({"kind": "returned"})
        except BaseException as error:
            result.append({"kind": "error", "type": type(error).__name__,
                           "message": str(error)})
        finally:
            done.set()

    thread = threading.Thread(target=close, name="bounded-agent-app-close", daemon=True)
    fixture["threads"].append(thread)
    thread.start()
    return thread, done, result, started_at


def _workspace_mutex_case(state_dir):
    app = _new_app(state_dir, with_workspace=True)
    workspace_owner = app.workspace_ownership
    fixture = {"app": app, "workspace_owner": workspace_owner,
               "threads": [], "gates": []}
    _RETAINED.append(fixture)
    registered_before = _hosts_registration(app)
    host_lock_before = app._host_lock
    owner_id_before = id(workspace_owner)
    host_stopped = threading.Event()
    workspace_close_entered = threading.Event()
    original_stop = app.host.stop
    original_workspace_close = workspace_owner.close
    stop_results = []
    workspace_close_calls = []

    def observed_stop(*args, **kwargs):
        result = original_stop(*args, **kwargs)
        stop_results.append(result)
        host_stopped.set()
        return result

    def gated_workspace_close():
        workspace_close_calls.append(threading.current_thread().name)
        workspace_close_entered.set()
        return original_workspace_close()

    app.host.stop = observed_stop
    workspace_owner.close = gated_workspace_close
    workspace_owner._mutex.acquire()
    fixture["gates"].append(workspace_owner._mutex.release)
    thread = None
    close_done = threading.Event()
    close_result = []
    started_at = {}
    try:
        thread, close_done, close_result, started_at = _start_close_caller(
            app, fixture, timeout=_CLOSE_TIMEOUT)
        host_stop_observed = host_stopped.wait(5)
        reached_workspace_close = workspace_close_entered.wait(5) if host_stop_observed else False
        returned_before_release = close_done.wait(_OBSERVATION_LIMIT) if reached_workspace_close else False
        elapsed_before_release = (time.monotonic() - started_at["value"]
                                  if started_at else None)
        late_owner = app._late_close_thread
        # The global registry lock is free. The late owner is blocked at the
        # workspace mutex, before it can remove routing or release the host fd.
        local_ownership_before_release = {
            "closed": app._closed,
            "host_lock_retained": app._host_lock == host_lock_before,
            "workspace_owner_retained": app.workspace_ownership is workspace_owner,
            "workspace_owner_id_retained": id(app.workspace_ownership) == owner_id_before,
            "workspace_owner_open": workspace_owner._closed is False,
            "registry_retained": _hosts_registration(app) is app,
            "late_owner_published": late_owner is not None,
            "late_owner_alive": late_owner is not None and late_owner.is_alive(),
            "late_owner_done": app._late_close_done.is_set(),
            "phase": app._late_close_phase,
        }
    finally:
        workspace_owner._mutex.release()
        fixture["gates"].clear()

    if thread is not None:
        thread.join(5)
        caller_alive_after_release = thread.is_alive()
    else:
        caller_alive_after_release = True
    first_attempt_timed_out = (
        returned_before_release and bool(close_result)
        and close_result[0].get("kind") == "error"
        and close_result[0].get("type") == "TimeoutError"
    )
    retained_after_timeout = (
        first_attempt_timed_out and registered_before is app
        and local_ownership_before_release == {
            "closed": False,
            "host_lock_retained": True,
            "workspace_owner_retained": True,
            "workspace_owner_id_retained": True,
            "workspace_owner_open": True,
            "registry_retained": True,
            "late_owner_published": True,
            "late_owner_alive": True,
            "late_owner_done": False,
            "phase": "workspace",
        }
    )

    retry_result = "not_attempted"
    if not caller_alive_after_release:
        try:
            app.close(timeout=5)
            retry_result = "returned"
        except BaseException as error:
            retry_result = type(error).__name__ + ": " + str(error)
    late_owner = app._late_close_thread
    if late_owner is not None:
        late_owner.join(5)
    late_owner_alive_after_retry = late_owner is not None and late_owner.is_alive()
    final_registered = _hosts_registration(app) is app
    fixture["evidence"] = {
        "case": "workspace_mutex",
        "host_stop_observed": host_stop_observed,
        "workspace_close_entered": reached_workspace_close,
        "stop_results": stop_results,
        "workspace_close_calls": len(workspace_close_calls),
        "returned_before_release": returned_before_release,
        "elapsed_before_release": elapsed_before_release,
        "first_close_result": close_result,
        "pre_gate_registered_identity_matches": registered_before is app,
        "local_ownership_before_release": local_ownership_before_release,
        "retained_after_timeout": retained_after_timeout,
        "caller_alive_after_release": caller_alive_after_release,
        "retry_result": retry_result,
        "late_owner_alive_after_retry": late_owner_alive_after_retry,
        "final_closed": app._closed,
        "final_host_lock_released": app._host_lock is None,
        "final_workspace_owner_closed": workspace_owner._closed,
        "final_registered": final_registered,
    }
    fixture["ok"] = (
        host_stop_observed and reached_workspace_close and returned_before_release
        and elapsed_before_release is not None
        and elapsed_before_release <= _OBSERVATION_LIMIT
        and bool(stop_results) and stop_results[0] is True
        and len(workspace_close_calls) == 1 and retained_after_timeout
        and not caller_alive_after_release and retry_result == "returned"
        and not late_owner_alive_after_retry and app._closed
        and app._host_lock is None and workspace_owner._closed
        and not final_registered
    )
    return fixture


def _late_phase_exception_case(state_dir):
    app = _new_app(state_dir, with_workspace=True)
    workspace_owner = app.workspace_ownership
    fixture = {"app": app, "workspace_owner": workspace_owner,
               "threads": [], "gates": [], "expected_late_failure": True}
    _RETAINED.append(fixture)
    registered_before = _hosts_registration(app)
    host_lock_before = app._host_lock
    expected_error = RuntimeError("injected workspace close failure")
    fixture["expected_error"] = expected_error
    workspace_calls = []
    orchestrator_calls = []
    original_orchestrator_close = app.orchestrator.close

    def fail_workspace_close():
        workspace_calls.append(threading.current_thread().name)
        raise expected_error

    def observed_orchestrator_close():
        orchestrator_calls.append(threading.current_thread().name)
        return original_orchestrator_close()

    workspace_owner.close = fail_workspace_close
    app.orchestrator.close = observed_orchestrator_close
    first_error = None
    try:
        app.close(timeout=5)
    except BaseException as error:
        first_error = error
    late_owner = app._late_close_thread
    if late_owner is not None:
        fixture["threads"].append(late_owner)
        late_owner.join(5)
    owner_alive_after_first_error = late_owner is not None and late_owner.is_alive()

    second_error = None
    try:
        app.close(timeout=5)
    except BaseException as error:
        second_error = error
    late_owner_after_retry = app._late_close_thread
    if late_owner_after_retry is not None and late_owner_after_retry is not late_owner:
        fixture["threads"].append(late_owner_after_retry)
        late_owner_after_retry.join(5)
    final_registered = _hosts_registration(app) is app
    fixture["evidence"] = {
        "case": "late_phase_exception",
        "failed_phase": app._late_close_phase,
        "first_error_type": None if first_error is None else type(first_error).__name__,
        "first_error_message": None if first_error is None else str(first_error),
        "first_error_is_exact_owner_error": first_error is expected_error,
        "second_error_type": None if second_error is None else type(second_error).__name__,
        "second_error_message": None if second_error is None else str(second_error),
        "second_error_is_same_error": second_error is expected_error,
        "workspace_close_calls": len(workspace_calls),
        "orchestrator_close_calls": len(orchestrator_calls),
        "late_owner_preserved": late_owner is not None and late_owner_after_retry is late_owner,
        "late_owner_alive_after_first_error": owner_alive_after_first_error,
        "late_owner_done": app._late_close_done.is_set(),
        "late_close_error_is_exact": app._late_close_error is expected_error,
        "pre_gate_registered_identity_matches": registered_before is app,
        "final_registered": final_registered,
        "app_open": app._closed is False,
        "host_lock_retained": app._host_lock == host_lock_before,
        "workspace_owner_open": workspace_owner._closed is False,
    }
    fixture["ok"] = (
        app._late_close_phase == "workspace"
        and first_error is expected_error and second_error is expected_error
        and len(workspace_calls) == 1 and len(orchestrator_calls) == 1
        and late_owner is not None and late_owner_after_retry is late_owner
        and not owner_alive_after_first_error and app._late_close_done.is_set()
        and app._late_close_error is expected_error
        and registered_before is app and final_registered
        and not app._closed and app._host_lock == host_lock_before
        and workspace_owner._closed is False
    )
    return fixture


_CASES = {
    "hosts_lock": _hosts_lock_case,
    "workspace_mutex": _workspace_mutex_case,
    "late_phase_exception": _late_phase_exception_case,
}


def _child_main(case, state_dir):
    report = {"case": case, "ok": False, "cleanup_complete": False}
    try:
        fixture = _CASES[case](state_dir)
        report.update(fixture.get("evidence", {}))
        report["ok"] = fixture.get("ok") is True
    except BaseException as error:
        report.update({"error": type(error).__name__, "message": str(error)})
    finally:
        cleanup_complete = True
        for fixture in _RETAINED:
            for release in fixture.get("gates", ()):
                try:
                    release()
                except RuntimeError:
                    pass
            app = fixture.get("app")
            late_owner = None if app is None else app._late_close_thread
            owned_threads = list(fixture.get("threads", ()))
            if late_owner is not None and late_owner not in owned_threads:
                owned_threads.append(late_owner)
            for thread in owned_threads:
                try:
                    thread.join(5)
                except RuntimeError:
                    cleanup_complete = False
                else:
                    if thread.is_alive():
                        cleanup_complete = False
            if fixture.get("expected_late_failure"):
                expected_error = fixture.get("expected_error")
                if (app is None or app._late_close_error is not expected_error
                        or app._late_close_thread is None
                        or app._late_close_thread.is_alive()):
                    cleanup_complete = False
                else:
                    # Keep the exact failed owner and its unresolved host lock
                    # alive through reporting; process exit releases the fd.
                    fixture["preserved_owner_until_exit"] = True
                continue
            if (cleanup_complete and app is not None and not app._closed
                    and all(not thread.is_alive() for thread in owned_threads)):
                try:
                    app.close(timeout=5)
                except BaseException as error:
                    report["cleanup_error"] = type(error).__name__ + ": " + str(error)
                    cleanup_complete = False
            if app is not None and not app._closed:
                cleanup_complete = False
        report["cleanup_complete"] = cleanup_complete
        if not cleanup_complete:
            report["ok"] = False
        sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")
        sys.stdout.flush()


class AgentAppCloseLateDeadlineTests(unittest.TestCase):
    def _assert_child_case(self, case):
        source_dir = Path(__file__).resolve().parents[1] / "src"
        environment = os.environ.copy()
        previous = environment.get("PYTHONPATH")
        environment["PYTHONPATH"] = (str(source_dir) if not previous
                                     else str(source_dir) + os.pathsep + previous)
        with tempfile.TemporaryDirectory(prefix="agent-close-late-deadline-") as temporary:
            state_dir = Path(temporary) / "state"
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), "--child", case,
                 str(state_dir)],
                capture_output=True, text=True, timeout=_CHILD_TIMEOUT, env=environment,
            )
        self.assertEqual(completed.returncode, 0, (completed.stdout, completed.stderr))
        lines = [line for line in completed.stdout.splitlines() if line.strip()]
        self.assertTrue(lines, completed.stderr)
        report = json.loads(lines[-1])
        self.assertTrue(report.get("cleanup_complete"), report)
        self.assertTrue(report.get("ok"), report)


    def test_hosts_registry_lock_contention_keeps_deadline_and_allows_retry(self):
        self._assert_child_case("hosts_lock")

    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_workspace_mutex_contention_after_host_stop_keeps_deadline_and_allows_retry(self):
        self._assert_child_case("workspace_mutex")

    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_late_workspace_close_error_is_retained_without_repeating_phase(self):
        self._assert_child_case("late_phase_exception")


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--child":
    _child_main(sys.argv[2], sys.argv[3])
