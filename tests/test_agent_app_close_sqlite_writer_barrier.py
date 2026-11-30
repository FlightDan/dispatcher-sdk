"""A bounded AgentApp close retains ownership behind a real control-store writer."""
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import _HOSTS, _HOSTS_LOCK


# Keep the exact owner reachable when a thread or teardown result is uncertain.
_RETAINED = []


class _Adapter:
    def execute(self, request, context):
        context.charge_turn()
        return RuntimeResult("done", "synthetic:" + request.invocation_id)


class AgentAppCloseSQLiteWriterBarrierTests(unittest.TestCase):
    def test_close_timeout_retains_owner_while_invocation_waits_for_sqlite_writer(self):
        fixture = {
            "directory": None,
            "app": None,
            "writer": None,
            "contender": None,
            "threads": [],
            "thread_states": {},
            "cleanup_threads": [],
            "cleanup_thread_states": {},
            "cleanup_errors": [],
            "thread_start_errors": [],
        }
        # Retain the fixture before setup or thread starts can fail partway.
        _RETAINED.append(fixture)
        invocation = None
        closer = None

        try:
            directory = Path(tempfile.mkdtemp(prefix="agent-close-sqlite-writer-"))
            fixture["directory"] = directory
            spec = ApplicationSpec({"worker": {}}, defaults={"runtime": {"model": "synthetic/model"}})
            app = AgentApp(spec, state_dir=directory, adapter=_Adapter())
            fixture["app"] = app
            runtime_state_before = app.host.runtime_host.health().state

            writer = sqlite3.connect(
                app.store.path, timeout=1, isolation_level=None, check_same_thread=False)
            fixture["writer"] = writer
            writer.execute("BEGIN IMMEDIATE")

            # Confirm that the held transaction is a real SQLite write reservation,
            # not a test-only gate or an application lock.
            contender = sqlite3.connect(
                app.store.path, timeout=0.05, isolation_level=None, check_same_thread=False)
            fixture["contender"] = contender
            with self.assertRaises(sqlite3.OperationalError):
                contender.execute("BEGIN IMMEDIATE")

            invocation_sql_entered = threading.Event()
            invocation_done = threading.Event()
            invocation_result = []
            invocation_errors = []
            invocation_owner = {}
            begin_attempted = threading.Event()
            close_done = threading.Event()
            close_result = []
            close_started_at = {}
            actual_connect = sqlite3.connect

            def trace_sqlite_connect(database, *args, **kwargs):
                connection = actual_connect(database, *args, **kwargs)
                try:
                    same_store = Path(database).absolute() == app.store.path
                except (TypeError, ValueError):
                    same_store = False
                if same_store:
                    def trace(statement):
                        if (threading.get_ident() == invocation_owner.get("ident")
                                and statement.strip().upper() == "BEGIN IMMEDIATE"):
                            begin_attempted.set()
                    connection.set_trace_callback(trace)
                return connection

            original_permissions_status = app.permissions_status

            def observe_invocation_sql(*args, **kwargs):
                invocation_owner["ident"] = threading.get_ident()
                invocation_sql_entered.set()
                return original_permissions_status(*args, **kwargs)

            def invoke():
                try:
                    invocation_result.append(app.worker("work"))
                except BaseException as error:
                    invocation_errors.append(error)
                finally:
                    invocation_done.set()

            def close_with_deadline():
                close_started_at["value"] = time.monotonic()
                try:
                    app.close(timeout=0.15)
                    close_result.append(None)
                except BaseException as error:
                    close_result.append(error)
                finally:
                    close_done.set()

            invocation = threading.Thread(target=invoke, name="sqlite-blocked-agent-invocation", daemon=True)
            closer = threading.Thread(target=close_with_deadline, name="bounded-agent-app-close", daemon=True)
            fixture["threads"].extend((invocation, closer))
            fixture["thread_states"][invocation] = "registered"
            fixture["thread_states"][closer] = "registered"

            def start_owned_thread(thread):
                # Mark the start as uncertain before calling start(): an exception
                # from Thread.start() does not prove that the target never ran.
                fixture["thread_states"][thread] = "attempting"
                try:
                    thread.start()
                except BaseException as error:
                    fixture["thread_states"][thread] = "uncertain"
                    fixture["thread_start_errors"].append((thread.name, error))
                    raise
                else:
                    fixture["thread_states"][thread] = "started"

            with patch("sqlite3.connect", side_effect=trace_sqlite_connect), \
                    patch.object(app, "permissions_status", side_effect=observe_invocation_sql), \
                    patch.object(app.host, "stop", wraps=app.host.stop) as stop_host, \
                    patch.object(app.orchestrator, "close", wraps=app.orchestrator.close) as close_storage:
                start_owned_thread(invocation)
                self.assertTrue(invocation_sql_entered.wait(2),
                    f"invocation did not enter its permission-store transaction; done={invocation_done.is_set()}, errors={invocation_errors!r}")
                self.assertTrue(begin_attempted.wait(2), "invocation did not attempt SQLite BEGIN IMMEDIATE")
                self.assertFalse(invocation_done.wait(0.1), "invocation unexpectedly crossed the held SQLite writer")

                # The transaction attempt above is on the invocation thread;
                # this also proves that its call still owns AgentApp._lock.
                acquired = app._lock.acquire(blocking=False)
                if acquired:
                    app._lock.release()
                self.assertFalse(acquired, "invocation did not retain AgentApp._lock while blocked")

                start_owned_thread(closer)
                self.assertTrue(close_done.wait(1), "AgentApp.close(timeout) exceeded its bounded wait")
                elapsed = time.monotonic() - close_started_at["value"]
                self.assertLess(elapsed, 1.0, f"close exceeded its 0.15-second deadline: {elapsed:.3f}s")
                self.assertEqual(len(close_result), 1)
                self.assertIsInstance(close_result[0], TimeoutError)
                self.assertFalse(app._closed, "timed-out close released application ownership")
                self.assertIsNotNone(app._host_lock, "timed-out close released the host lock")
                self.assertEqual(app.host.runtime_host.health().state, runtime_state_before)
                with _HOSTS_LOCK:
                    self.assertIs(_HOSTS.get(app.host_key), app)
                stop_host.assert_not_called()
                close_storage.assert_not_called()

                # Releasing the real SQLite writer must let the same invocation
                # leave its critical section, after which ordinary close can
                # perform the one actual runtime/storage teardown.
                writer.rollback()
                writer.close()
                fixture["writer"] = None
                invocation.join(10)
                self.assertFalse(invocation.is_alive(), "invocation did not resume after SQLite writer release")
                self.assertEqual(invocation_errors, [])
                self.assertEqual(len(invocation_result), 1)
                self.assertEqual(invocation_result[0].wait(timeout=10), "done")

                app.close(timeout=10)
                self.assertTrue(app._closed)
                self.assertIsNone(app._host_lock)
                stop_host.assert_called_once()
                close_storage.assert_called_once()

            closer.join(2)
            self.assertFalse(closer.is_alive(), "bounded close owner remained live after returning")
            fixture["thread_states"][invocation] = "reaped"
            fixture["thread_states"][closer] = "reaped"
        finally:
            primary = sys.exc_info()[1]
            cleanup_deadline = time.monotonic() + 3.0

            def bounded_cleanup(name, action):
                """Run one cleanup action without letting teardown wait indefinitely."""
                remaining = cleanup_deadline - time.monotonic()
                if remaining <= 0:
                    fixture["cleanup_errors"].append(
                        TimeoutError(f"cleanup deadline expired before {name}; fixture evidence retained"))
                    return False, None

                finished = threading.Event()
                values = []
                errors = []

                def run_action():
                    try:
                        values.append(action())
                    except BaseException as error:
                        errors.append(error)
                    finally:
                        finished.set()

                worker = threading.Thread(
                    target=run_action,
                    name="fixture-cleanup-" + name.replace(" ", "-"),
                    daemon=True,
                )
                fixture["cleanup_threads"].append(worker)
                fixture["cleanup_thread_states"][worker] = "registered"
                fixture["cleanup_thread_states"][worker] = "attempting"
                try:
                    worker.start()
                except BaseException as error:
                    fixture["cleanup_thread_states"][worker] = "uncertain"
                    fixture["cleanup_errors"].append(
                        RuntimeError(f"{worker.name} start outcome is uncertain: {error!r}"))
                    return False, None
                fixture["cleanup_thread_states"][worker] = "started"

                if not finished.wait(max(0.0, cleanup_deadline - time.monotonic())):
                    fixture["cleanup_errors"].append(
                        TimeoutError(f"{name} did not finish before the cleanup deadline; fixture evidence retained"))
                    return False, None
                try:
                    worker.join(max(0.0, cleanup_deadline - time.monotonic()))
                except BaseException as error:
                    fixture["cleanup_errors"].append(error)
                    return False, None
                if worker.is_alive():
                    fixture["cleanup_errors"].append(
                        TimeoutError(f"{worker.name} remains active; fixture evidence retained"))
                    return False, None
                fixture["cleanup_thread_states"][worker] = "reaped"
                if errors:
                    fixture["cleanup_errors"].append(errors[0])
                    return False, None
                return True, values[0] if values else None

            cleanup_confirmed = True

            # The test thread is the sole owner of this explicit writer. Release
            # its lock before waiting for any invocation that may depend on it.
            writer = fixture.get("writer")
            if writer is not None:
                completed, _ = bounded_cleanup(
                    "release writer",
                    lambda: (writer.rollback(), writer.close()),
                )
                if completed:
                    fixture["writer"] = None
                else:
                    cleanup_confirmed = False

            contender = fixture.get("contender")
            if contender is not None and cleanup_confirmed:
                completed, _ = bounded_cleanup("close contender", contender.close)
                if completed:
                    fixture["contender"] = None
                else:
                    cleanup_confirmed = False

            # Never infer non-start from ident being unset. A thread whose start
            # raised remains uncertain unless join succeeds and proves it ended.
            for thread in fixture["threads"]:
                state = fixture["thread_states"].get(thread, "uncertain")
                if state == "registered":
                    continue
                if state == "reaped":
                    continue
                if not cleanup_confirmed:
                    break

                def join_owner(owner=thread):
                    owner.join(max(0.0, cleanup_deadline - time.monotonic()))
                    return not owner.is_alive()

                completed, joined = bounded_cleanup("join " + thread.name, join_owner)
                if completed and joined:
                    fixture["thread_states"][thread] = "reaped"
                else:
                    if completed:
                        fixture["cleanup_errors"].append(
                            TimeoutError(f"{thread.name} remains active; fixture evidence retained"))
                    cleanup_confirmed = False
                    break

            app = fixture.get("app")
            if cleanup_confirmed and app is not None and not app._closed:
                # AgentApp and its SQLite Kernel were created on the test
                # thread. Preserve that exact owner on failure instead of
                # closing it from a helper thread or blocking teardown here.
                fixture["cleanup_errors"].append(
                    RuntimeError("AgentApp remains open; exact owner and evidence retained"))
                cleanup_confirmed = False

            # Keep diagnostic databases whenever the test failed or any owner
            # or cleanup result is uncertain. Removal is attempted only after
            # every thread and application owner has been confirmed inactive.
            directory = fixture.get("directory")
            if (primary is None and cleanup_confirmed and not fixture["cleanup_errors"]
                    and fixture.get("writer") is None and fixture.get("contender") is None
                    and (app is None or app._closed) and directory is not None):
                removed, _ = bounded_cleanup("remove fixture directory", lambda: shutil.rmtree(directory))
                if removed:
                    _RETAINED.remove(fixture)

            if fixture["cleanup_errors"] and primary is None:
                # Preserve the application, its database directory, and thread
                # outcomes for diagnosis instead of erasing uncertain evidence.
                self.fail(f"fixture cleanup remains unconfirmed: {fixture['cleanup_errors']!r}")


if __name__ == "__main__":
    unittest.main()
