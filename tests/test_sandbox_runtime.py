"""Real local worker interruption with a persistent fake remote provider."""

from concurrent.futures import ThreadPoolExecutor
from collections import deque
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass
import json
import os
from pathlib import Path
import tempfile
import sqlite3
import sys
import threading
import time
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import (
    Runtime, SandboxHandler, SandboxObservation, SandboxOutcomeUnknown,
    SandboxSpec, EffectRecoveryRequiredError, RetryPolicy, SandboxJournal, BudgetEnvelope,
)
import dispatcher_sdk
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel import _windows_runtime as windows_runtime
from tests._acceptance_evidence import retained_directory
from tests._storage_evidence import StorageEvidence


@dataclass(frozen=True)
class FileBackend:
    root: str
    mode: str = "success"
    name: str = "file-test"
    revision: str = "file-test-v1"

    def _write(self, name, value):
        Path(self.root, name).write_text(json.dumps(value))

    def create(self, spec, *, operation_key, timeout):
        self._write("created", operation_key)
        self._write("alive", True)
        if self.mode == "lost_create":
            raise SandboxOutcomeUnknown("create reply lost")
        return "sandbox-1"

    def find(self, operation_key, *, timeout):
        if Path(self.root, "created").exists() and json.loads(Path(self.root, "created").read_text()) == operation_key:
            return ("sandbox-1",) if Path(self.root, "alive").exists() else ()
        return ()

    def start(self, sandbox_id, spec, *, timeout):
        self._write("started", sandbox_id)
        if self.mode == "lost_start" and not Path(self.root, "allow_start").exists():
            raise SandboxOutcomeUnknown("start reply lost")
        return "command-1"

    def inspect(self, sandbox_id, command_id, *, timeout):
        if self.mode == "running":
            time.sleep(0.01)
            return SandboxObservation("running")
        return SandboxObservation("succeeded", exit_code=0)

    def collect(self, sandbox_id, command_id, spec, *, timeout):
        self._write("collected", True)
        return {"stdout": "result", "artifact": "retained"}

    def terminate(self, sandbox_id, *, timeout):
        if Path(self.root, "reject_cleanup").exists():
            return False
        Path(self.root, "alive").unlink(missing_ok=True)
        self._write("terminated", True)
        return True


@dataclass(frozen=True)
class CountingFileBackend(FileBackend):
    """A persistent fake provider counts actual native-worker business calls."""

    def _call(self, phase):
        with Path(self.root, "business-calls.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"phase": phase, "pid": os.getpid(), "at": time.time()}) + "\n")

    def start(self, sandbox_id, spec, *, timeout):
        self._call("start")
        return super().start(sandbox_id, spec, timeout=timeout)

    def collect(self, sandbox_id, command_id, spec, *, timeout):
        self._call("collect")
        return super().collect(sandbox_id, command_id, spec, timeout=timeout)


@unittest.skipUnless(os.name in {"posix", "nt"}, "requires native process isolation")
class SandboxRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory("sdk-sandbox-runtime-")
        self.storage_evidence = StorageEvidence(self.root, self)
        self.storage_evidence.start()
        self.addCleanup(self.storage_evidence.stop)
        self.trace = deque(maxlen=256)
        self.trace_lock = threading.Lock()
        self.empty_retry_captured = False
        self.first_empty_retry_evidence = None
        original_initialize = Runtime.__init__

        def initialize(instance, *args, **kwargs):
            original_initialize(instance, *args, **kwargs)
            for target, names in ((instance, ("run_once", "recover_sandboxes", "recover_completions", "close")),
                    (instance.kernel, ("require_effect_recovery", "_require_effect_recovery", "_complete_sdk_result", "resolve_effect"))):
                for name in names:
                    original = getattr(target, name)
                    current = patch.object(target, name, self.observe_call(name, original,
                        runtime=instance if target is instance and name == "run_once" else None))
                    current.start()
                    self.addCleanup(current.stop)
            self.record({"operation": "runtime_initialized", "path": instance.kernel.db_path,
                "isolation_mode": instance.isolation_mode,
                "handlers": [{"handler_id": handler.handler_id, "journal_path": handler.journal_path,
                    "poll_interval": handler.poll_interval, "operation_timeout": handler.operation_timeout,
                    "backend": {key: getattr(handler.backend, key, None) for key in ("name", "revision", "mode", "root")}}
                    for handler in instance.handlers.values() if isinstance(handler, SandboxHandler)]})

        current = patch.object(Runtime, "__init__", initialize)
        current.start()
        self.addCleanup(current.stop)
        backend = windows_runtime if os.name == "nt" else runtime_module
        name = "invoke_windows_handler" if os.name == "nt" else "invoke_process_handler"
        original_invoke = getattr(backend, name)

        def invoke(**kwargs):
            for label in ("on_started", "on_finished", "on_entered", "on_phase", "on_cleanup_confirmed"):
                if kwargs.get(label) is not None:
                    kwargs[label] = self.observe_call(label, kwargs[label])
            return self.observe_call("native_invoke", original_invoke)(**kwargs)

        current = patch.object(backend, name, invoke)
        current.start()
        self.addCleanup(current.stop)
        self.addCleanup(self.save_evidence)
        self.addCleanup(self.storage_evidence.save)
        self.spec = SandboxSpec("fixture-image", "print('hello')", ("/usr/bin/python3",), "/tmp")

    def tearDown(self):
        self.storage_evidence.save(phase="before_cleanup")
        self.save_evidence(phase="before_cleanup")

    @staticmethod
    def evidence_value(value):
        if hasattr(value, "to_dict"):
            return SandboxRuntimeTests.evidence_value(value.to_dict())
        if isinstance(value, dict):
            return {str(key): SandboxRuntimeTests.evidence_value(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [SandboxRuntimeTests.evidence_value(item) for item in value]
        if isinstance(value, (str, int, float, bool, type(None))):
            return value
        return {"type": type(value).__name__, "pid": getattr(value, "pid", None)}

    @staticmethod
    def raw_error(error):
        return {"type": type(error).__name__, "message": str(error), "repr": repr(error),
            "errno": getattr(error, "errno", None), "sqlite_errorcode": getattr(error, "sqlite_errorcode", None),
            "sqlite_errorname": getattr(error, "sqlite_errorname", None), "traceback": traceback.format_exc()}

    def record(self, event):
        with self.trace_lock:
            self.trace.append(event)

    def capture_empty_retry(self, runtime):
        """Capture claim fences before context cleanup can drain them."""
        report = {"captured_at": time.monotonic(), "execution_id": "x"}
        try:
            blocked, exclusions = runtime._diagnostic_claim_exclusions("x")
            report["diagnostic_claim_exclusions"] = {
                "blocked": blocked, "excluded_execution_ids": exclusions}
        except Exception as error:
            report["diagnostic_claim_exclusions_error"] = self.raw_error(error)
        queries = {
            "execution": "SELECT * FROM kernel_executions WHERE execution_id=? LIMIT 65",
            "limits": "SELECT * FROM kernel_execution_limits WHERE execution_id=? LIMIT 65",
            "supervisor_obligations": "SELECT * FROM kernel_supervisor_obligations WHERE execution_id=? LIMIT 65",
            "lifecycle_producers": "SELECT * FROM kernel_lifecycle_producers WHERE execution_id=? LIMIT 65",
            "lifecycle_outbox": "SELECT o.* FROM kernel_lifecycle_outbox o JOIN kernel_lifecycle_producers p ON p.token=o.token WHERE p.execution_id=? ORDER BY o.sequence LIMIT 65",
            "budget_samples": "SELECT * FROM kernel_budget_samples WHERE execution_id=? LIMIT 65",
        }
        report["storage"] = {}
        try:
            deadline = time.monotonic() + .2
            uri = Path(runtime.kernel.db_path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0)) as connection:
                connection.row_factory = sqlite3.Row
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                connection.execute("BEGIN")
                for name, sql in queries.items():
                    try:
                        rows = connection.execute(sql, ("x",)).fetchall()
                        report["storage"][name] = {"rows": [dict(row) for row in rows[:64]],
                            "truncated": len(rows) > 64}
                    except sqlite3.Error as error:
                        report["storage"][name] = {"read_error": self.raw_error(error)}
        except Exception as error:
            report["storage_error"] = self.raw_error(error)
        report["finished_at"] = time.monotonic()
        return report

    def observe_call(self, label, original, *, runtime=None):
        def observed(*args, **kwargs):
            event = {"operation": label, "began": time.monotonic(), "thread": threading.current_thread().name,
                "args": self.evidence_value(args), "kwargs": self.evidence_value(kwargs)}
            self.record(event)
            try:
                result = original(*args, **kwargs)
            except BaseException as error:
                failure = self.raw_error(error)
                with self.trace_lock:
                    event["error"] = failure
                raise
            else:
                returned_at = time.monotonic()
                returned = self.evidence_value(result)
                facts = None if runtime is None else {"settlement_error": runtime._settlement_error,
                    "observation_error": runtime._observation_error,
                    "original_pending": [{"identity": entry.identity, "payload": entry.payload,
                        "evidence": entry.evidence} for entry in runtime._pending_settlements.entries()]}
                if (runtime is not None and result is None and self.id().endswith((
                        ".test_applied_unknown_outcome_cannot_be_published_as_success",
                        ".test_disposal_not_applied_recovery_does_not_reexecute_script",
                        ".test_explicit_not_applied_creates_new_generation_only_after_old_cleanup"))):
                    with self.trace_lock:
                        capture_first = not self.empty_retry_captured
                        self.empty_retry_captured = True
                    if capture_first:
                        evidence = {
                            "timing": "after_first_none_return",
                            "snapshot": self.capture_empty_retry(runtime)}
                        with self.trace_lock:
                            self.first_empty_retry_evidence = evidence
                        facts["empty_retry_claim_evidence"] = evidence
                with self.trace_lock:
                    event["returned"] = returned
                    event["returned_at"] = returned_at
                    if facts is not None:
                        event["runtime_at_return"] = facts
                return result
            finally:
                with self.trace_lock:
                    event["elapsed"] = time.monotonic() - event["began"]
        return observed

    def save_evidence(self, *, phase="cleanup"):
        with self.trace_lock:
            events = deepcopy(list(self.trace))
            first_empty_retry = deepcopy(self.first_empty_retry_evidence)
        report = {"test": self.id(), "interpreter": sys.executable, "sdk_import": dispatcher_sdk.__file__,
            "runtime_import": runtime_module.__file__, "phase": phase, "events": events,
            "first_empty_retry_evidence": first_empty_retry, "markers": {}, "storage": {}}
        for name in ("created", "alive", "started", "collected", "terminated", "reject_cleanup", "allow_start", "business-calls.jsonl"):
            path = self.root / name
            try:
                with path.open("rb") as stream:
                    data = stream.read(65537)
                report["markers"][name] = {"path": str(path), "contents": data[:65536].decode("utf-8", errors="replace"),
                    "truncated": len(data) > 65536}
            except OSError as error:
                report["markers"][name] = {"path": str(path), "read_error": self.raw_error(error)}
        allowed = {"kernel_executions", "kernel_effects", "kernel_effect_events", "kernel_execution_limits", "kernel_events",
            "sandbox_operations", "sandbox_history", "sandbox_meta", "settlement_records", "settlement_notes"}
        for path in self.root.iterdir():
            if path.suffix not in {".db", ".sqlite3"}:
                continue
            snapshot = {"path": str(path), "tables": {}}
            report["storage"][path.name] = snapshot
            deadline = time.monotonic() + .2
            try:
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0)) as connection:
                    connection.row_factory = sqlite3.Row
                    connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                    tables = connection.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name LIMIT 32").fetchall()
                    for table in (row[0] for row in tables if row[0] in allowed):
                        sql = f"SELECT * FROM {table} LIMIT 65"
                        try:
                            rows = connection.execute(sql).fetchall()
                            snapshot["tables"][table] = {"sql": sql, "rows": [dict(row) for row in rows[:64]],
                                "truncated": len(rows) > 64}
                        except sqlite3.Error as error:
                            snapshot["tables"][table] = {"sql": sql, "read_error": self.raw_error(error)}
            except sqlite3.Error as error:
                snapshot["read_error"] = self.raw_error(error)
        path = self.root / ("evidence.json" if phase == "cleanup" else "sandbox-before-cleanup.json")
        path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("sandbox_runtime_evidence=" + str(path), flush=True)

    def runtime(self, mode="success", timeout=10, backend_type=FileBackend):
        handler = SandboxHandler(backend_type(str(self.root), mode), str(self.root / "sandbox.db"),
                                 poll_interval=0.01, operation_timeout=0.2)
        runtime = Runtime(str(self.root / "kernel.db"), {handler.handler_id: handler})
        command = runtime.command(handler.handler_id, execution_id="x", idempotency_key="x",
                                  correlation_id="run", timeout_seconds=timeout, payload=self.spec.to_payload(),
                                  retry_policy=RetryPolicy(max_attempts=3))
        runtime.submit(command)
        return runtime, handler

    def authorize_recovery_retry(self, runtime):
        """Host authorizes retry only after observing this invocation's cleanup."""
        snapshot = runtime.kernel.get("x")
        identity = {"execution_id": "x", "attempt": snapshot.attempt, "fence": snapshot.fence}
        self.assertEqual(snapshot.state, "recovery_required")
        with self.trace_lock:
            calls = deepcopy(list(self.trace))
        invocations = [event for event in calls if event["operation"] == "native_invoke"]
        self.assertEqual(len(invocations), 1)
        self.assertEqual(invocations[0].get("returned", {}).get("kind"), "recovery_required")
        self.assertEqual(sum(event["operation"] == "on_cleanup_confirmed" and
                             "returned" in event for event in calls), 1)
        evidence = runtime._settlement_journal.inspect_supervisor_handoff(identity, timeout_seconds=1)
        self.assertEqual(evidence['facts']['supervisor_reap']['state'], 'observed')
        obligation = runtime.kernel.inspect_supervisor_obligations("x")['obligations']
        self.assertEqual([(item['attempt'], item['fence'], item['state']) for item in obligation],
                         [(snapshot.attempt, snapshot.fence, 'unresolved')])
        decision = {**identity, 'cleanup': 'confirmed', 'outcome': 'unknown',
                    'disposition': 'retry_authorized',
                    'evidence': 'fixture observed native cleanup and deferred outcome'}
        credential = object()
        def verify(candidate):
            if candidate is not credential:
                raise ValueError('unexpected host credential')
            return {'principal': 'fixture-host', 'expires_at': time.time() + 60,
                    'permissions': [('x', 'kernel:resolve_supervisor')],
                    'supervisor_resolution': decision}
        runtime.kernel._authority_verifier = verify
        self.assertTrue(runtime.kernel.resolve_supervisor_obligation(
            credential, expected_resolution=decision)['resolved'])

    def test_result_is_durable_before_cleanup_and_committed_before_success(self):
        runtime, handler = self.runtime()
        with runtime:
            snapshot = runtime.run_once()
            self.assertEqual(snapshot.state, "succeeded")
            record = handler.journal().get("x")
            self.assertEqual(record["phase"], "collected")
            self.assertTrue(record["cleanup_confirmed"])
            self.assertEqual(record["result"], snapshot.result.value)
            self.assertEqual(runtime.kernel.get_effect(handler.effect_id("x")).state, "committed")
            self.assertFalse((self.root / "alive").exists())

    def test_timeout_kills_local_waiter_and_disposes_identified_remote(self):
        runtime, handler = self.runtime("running", timeout=4)
        with runtime:
            snapshot = runtime.run_once()
            self.assertEqual(snapshot.state, "recovery_required")
            self.assertTrue(handler.journal().get("x")["cleanup_confirmed"])
            self.assertFalse((self.root / "alive").exists())
            self.assertEqual(runtime.kernel.get_effect(handler.effect_id("x")).state, "indeterminate")

    def test_cancel_waits_for_remote_cleanup_even_when_effect_needs_recovery(self):
        runtime, handler = self.runtime("running", timeout=10)
        with runtime, ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(runtime.run_once)
            # Native interpreter startup has its own budget, separate from the
            # cancellation/cleanup boundary asserted after backend readiness.
            deadline = time.monotonic() + runtime._handler_start_timeout() + 5
            while (not (self.root / "started").exists() and not future.done()
                   and time.monotonic() < deadline):
                time.sleep(0.01)
            self.assertTrue((self.root / "started").exists(),
                            future.result() if future.done() else "worker startup did not finish")
            current = runtime.kernel.get("x")
            with self.assertRaises(EffectRecoveryRequiredError):
                runtime.cancel("x", expected_revision=current.revision)
            self.assertFalse((self.root / "alive").exists())
            self.assertTrue(handler.journal().get("x")["cleanup_confirmed"])
            self.assertEqual(future.result(timeout=15).state, "recovery_required")

    def test_lost_start_reply_never_reissues_command_and_cleanup_is_confirmed(self):
        runtime, handler = self.runtime("lost_start")
        with runtime:
            self.assertEqual(runtime.run_once().state, "recovery_required")
            record = handler.journal().get("x")
            self.assertEqual(record["phase"], "starting")
            self.assertIsNone(record["command_id"])
            self.assertTrue(record["cleanup_confirmed"])
            self.assertIsNone(runtime.run_once())

    def test_lost_create_reply_remains_unknown_after_empty_search_and_restart(self):
        runtime, handler = self.runtime("lost_create")
        self.assertEqual(runtime.run_once().state, "recovery_required")
        self.assertFalse((self.root / "alive").exists())
        self.assertFalse(handler.journal().get("x")["cleanup_confirmed"])
        with self.assertRaises(SandboxOutcomeUnknown):
            runtime.close()
        reopened = Runtime(str(self.root / "kernel.db"), {handler.handler_id: handler})
        self.assertEqual(reopened.recover_sandboxes()[0]["cleanup_confirmed"], False)
        self.assertIsNone(reopened.run_once())
        with self.assertRaises(SandboxOutcomeUnknown):
            reopened.close()

    def test_disposal_failure_preserves_result_and_recovery_retries_only_disposal(self):
        (self.root / "reject_cleanup").touch()
        runtime, handler = self.runtime()
        with runtime:
            self.assertEqual(runtime.run_once().state, "recovery_required")
            record = handler.journal().get("x")
            self.assertEqual(record["result"]["output"]["artifact"], "retained")
            self.assertFalse(record["cleanup_confirmed"])
            (self.root / "reject_cleanup").unlink()
            self.assertTrue(runtime.recover_sandboxes()[0]["cleanup_confirmed"])
            self.assertEqual(runtime.kernel.get("x").state, "recovery_required")
            self.assertEqual(handler.journal().get("x")["result"], record["result"])

    def test_native_cleanup_failure_restart_preserves_result_without_business_replay(self):
        (self.root / "reject_cleanup").touch()
        handler = SandboxHandler(CountingFileBackend(str(self.root)), str(self.root / "sandbox.db"),
            poll_interval=.01, operation_timeout=.2)
        runtime = Runtime(str(self.root / "kernel.db"), {handler.handler_id: handler})
        close_verified = False

        def close_owned_runtime():
            if not close_verified:
                runtime.close()

        self.addCleanup(close_owned_runtime)
        command = runtime.command(handler.handler_id, execution_id="restart-cleanup", idempotency_key="restart-cleanup",
            correlation_id="run", timeout_seconds=10, payload=self.spec.to_payload())
        runtime.submit(command)
        self.assertEqual(runtime.run_once().state, "recovery_required")
        original = handler.journal().get(command.execution_id)
        calls = (self.root / "business-calls.jsonl").read_text(encoding="utf-8")
        events = [json.loads(line) for line in calls.splitlines()]
        self.assertEqual([event["phase"] for event in events], ["start", "collect"])
        self.assertTrue(all(event["pid"] != os.getpid() for event in events))
        self.assertEqual(original["result"]["output"]["artifact"], "retained")
        with self.assertRaises(SandboxOutcomeUnknown):
            runtime.close()
        close_verified = True
        (self.root / "reject_cleanup").unlink()
        reopened_handler = SandboxHandler(CountingFileBackend(str(self.root)), str(self.root / "sandbox.db"),
            poll_interval=.01, operation_timeout=.2)
        with Runtime(str(self.root / "kernel.db"), {reopened_handler.handler_id: reopened_handler}) as reopened:
            reports = reopened.recover_sandboxes(all_pages=True)
            latest = reopened_handler.journal().get(command.execution_id)
            self.assertTrue(latest["cleanup_confirmed"], reports)
            self.assertEqual(latest["result"], original["result"])
            self.assertEqual(latest["operation_key"], original["operation_key"])
            self.assertIsNone(reopened.run_once())
            self.assertEqual(reopened.kernel.get(command.execution_id).state, "recovery_required")
            self.assertEqual((self.root / "business-calls.jsonl").read_text(encoding="utf-8"), calls)

    def test_explicit_not_applied_creates_new_generation_only_after_old_cleanup(self):
        runtime, handler = self.runtime("lost_start")
        with runtime:
            self.assertEqual(runtime.run_once().state, "recovery_required")
            old = handler.journal().get("x")
            self.assertTrue(old["cleanup_confirmed"])
            self.authorize_recovery_retry(runtime)
            effect = runtime.kernel.get_effect(handler.effect_id("x"))
            runtime.kernel.resolve_effect(effect.effect_id, expected_revision=effect.revision,
                decision="not_applied", response=None, recovery_id="retry-confirmed-safe")
            (self.root / "allow_start").touch()
            deadline = float("inf")
            while True:
                limits = runtime.kernel.get_execution_limits("x")
                self.assertIsNotNone(limits, "original execution budget is missing")
                sampled_at = time.monotonic()
                view = BudgetEnvelope.from_dict(limits["envelope"]).view()
                self.assertEqual(limits["clock_status"], "trusted", limits)
                self.assertEqual(view.clock_status, "trusted", view)
                self.assertIsNotNone(view.remaining_work_seconds, view)
                deadline = min(deadline, sampled_at + view.remaining_work_seconds)
                if min(view.remaining_work_seconds, deadline - time.monotonic()) <= 0:
                    self.fail("original execution work budget expired while waiting for generation retry; "
                              "first empty retry evidence=" + repr(self.first_empty_retry_evidence))
                result = runtime.run_once()
                if result is not None:
                    break
                time.sleep(min(.01, max(0.0, deadline - time.monotonic())))
            self.assertEqual(result.state, "succeeded")
            latest = handler.journal().get("x")
            self.assertNotEqual(old["operation_key"], latest["operation_key"])
            archived = handler.journal().history("x")
            self.assertEqual(len(archived), 1)
            self.assertEqual(archived[0]["record"]["operation_key"], old["operation_key"])
            self.assertEqual(archived[0]["record"]["sandbox_id"], old["sandbox_id"])

    def test_disposal_not_applied_recovery_does_not_reexecute_script(self):
        (self.root / "reject_cleanup").touch()
        runtime, handler = self.runtime(backend_type=CountingFileBackend)
        with runtime:
            snapshot = runtime.run_once()
            self.assertEqual(snapshot.state, "recovery_required")
            calls = (self.root / "business-calls.jsonl").read_text(encoding="utf-8")
            self.assertEqual([json.loads(line)["phase"] for line in calls.splitlines()], ["start", "collect"])
            self.authorize_recovery_retry(runtime)
            record = handler.journal().get("x")
            self.assertEqual(runtime.kernel.get_effect(handler.effect_id("x")).state, "committed")
            effect_id = handler.effect_id("x") + ":dispose:" + record["operation_key"]
            effect = runtime.kernel.get_effect(effect_id)
            self.assertEqual(effect.state, "indeterminate")
            runtime.kernel.resolve_effect(effect_id, expected_revision=effect.revision,
                decision="not_applied", response=None, recovery_id="retry-disposal")
            (self.root / "reject_cleanup").unlink()
            deadline = float("inf")
            while True:
                limits = runtime.kernel.get_execution_limits("x")
                self.assertIsNotNone(limits, "original execution budget is missing")
                sampled_at = time.monotonic()
                view = BudgetEnvelope.from_dict(limits["envelope"]).view()
                self.assertEqual(limits["clock_status"], "trusted", limits)
                self.assertEqual(view.clock_status, "trusted", view)
                self.assertIsNotNone(view.remaining_work_seconds, view)
                deadline = min(deadline, sampled_at + view.remaining_work_seconds)
                remaining = min(view.remaining_work_seconds, deadline - time.monotonic())
                if remaining <= 0:
                    self.fail("original execution work budget expired while waiting for disposal retry; "
                              "first empty retry evidence=" + repr(self.first_empty_retry_evidence))
                result = runtime.run_once()
                if result is not None:
                    break
                time.sleep(min(.01, max(0.0, deadline - time.monotonic())))
            self.assertEqual(result.state, "succeeded")
            self.assertEqual(handler.journal().get("x")["operation_key"], record["operation_key"])
            self.assertEqual(handler.journal().history("x"), ())
            self.assertEqual((self.root / "business-calls.jsonl").read_text(encoding="utf-8"), calls)

    def test_applied_execution_recovery_collects_no_second_command(self):
        runtime, handler = self.runtime("lost_start", backend_type=CountingFileBackend)
        with runtime:
            self.assertEqual(runtime.run_once().state, "recovery_required")
            calls = (self.root / "business-calls.jsonl").read_text(encoding="utf-8")
            self.assertEqual([json.loads(line)["phase"] for line in calls.splitlines()], ["start"])
            self.authorize_recovery_retry(runtime)
            record = handler.journal().get("x")
            effect = runtime.kernel.get_effect(handler.effect_id("x"))
            observed = {"state": "succeeded", "exit_code": 0, "output": {"verified": True},
                        "sandbox_id": "sandbox-1", "command_id": "observed-command"}
            runtime.kernel.resolve_effect(effect.effect_id, expected_revision=effect.revision,
                decision="applied", response=observed, recovery_id="provider-evidence")
            deadline = float("inf")
            while True:
                limits = runtime.kernel.get_execution_limits("x")
                self.assertIsNotNone(limits, "original execution budget is missing")
                sampled_at = time.monotonic()
                view = BudgetEnvelope.from_dict(limits["envelope"]).view()
                self.assertEqual(limits["clock_status"], "trusted", limits)
                self.assertEqual(view.clock_status, "trusted", view)
                self.assertIsNotNone(view.remaining_work_seconds, view)
                deadline = min(deadline, sampled_at + view.remaining_work_seconds)
                remaining = min(view.remaining_work_seconds, deadline - time.monotonic())
                if remaining <= 0:
                    self.fail("original execution work budget expired while waiting for applied recovery; "
                              "first empty retry evidence=" + repr(self.first_empty_retry_evidence))
                result = runtime.run_once()
                if result is not None:
                    break
                if self.first_empty_retry_evidence is None:
                    evidence = {"timing": "after_first_none_return",
                                "snapshot": self.capture_empty_retry(runtime)}
                    with self.trace_lock:
                        self.first_empty_retry_evidence = evidence
                    self.record({"operation": "first_empty_applied_retry", "evidence": evidence})
                time.sleep(min(.01, max(0.0, deadline - time.monotonic())))
            self.assertEqual(result.result.value, observed)
            self.assertEqual(handler.journal().get("x")["operation_key"], record["operation_key"])
            self.assertEqual(handler.journal().history("x"), ())
            self.assertEqual((self.root / "business-calls.jsonl").read_text(encoding="utf-8"), calls)

    def test_applied_unknown_outcome_cannot_be_published_as_success(self):
        runtime, handler = self.runtime("lost_start")
        with runtime:
            self.assertEqual(runtime.run_once().state, "recovery_required")
            self.authorize_recovery_retry(runtime)
            effect = runtime.kernel.get_effect(handler.effect_id("x"))
            runtime.kernel.resolve_effect(effect.effect_id, expected_revision=effect.revision,
                decision="applied", recovery_id="invalid-observation", response={
                    "state": "unknown", "exit_code": None, "output": {},
                    "sandbox_id": "sandbox-1", "command_id": None})
            deadline = float("inf")
            while True:
                limits = runtime.kernel.get_execution_limits("x")
                self.assertIsNotNone(limits, "original execution budget is missing")
                sampled_at = time.monotonic()
                view = BudgetEnvelope.from_dict(limits["envelope"]).view()
                self.assertEqual(limits["clock_status"], "trusted", limits)
                self.assertEqual(view.clock_status, "trusted", view)
                self.assertIsNotNone(view.remaining_work_seconds, view)
                deadline = min(deadline, sampled_at + view.remaining_work_seconds)
                remaining = min(view.remaining_work_seconds, deadline - time.monotonic())
                if remaining <= 0:
                    expiry_evidence = {"timing": "after_original_budget_expired",
                        "snapshot": self.capture_empty_retry(runtime)}
                    self.record({"operation": "empty_retry_budget_expired",
                        "evidence": expiry_evidence})
                    with self.trace_lock:
                        calls = deepcopy(list(self.trace))
                    self.fail("original execution work budget expired while waiting to retry; "
                        "run_once evidence=" + repr([event for event in calls
                            if event["operation"] == "run_once"]) +
                        "; expiry evidence=" + repr(expiry_evidence))
                result = runtime.run_once()
                if result is not None:
                    break
                time.sleep(min(.01, max(0.0, deadline - time.monotonic())))
            self.assertEqual(result.state, "failed")
            self.assertEqual(result.result.error.code, "invalid_sandbox_recovery")

    def test_unsupported_provider_policy_fails_before_any_effect_or_remote_intent(self):
        from dispatcher_sdk.adapters import OpenSandboxBackend
        backend = OpenSandboxBackend("localhost:1")
        handler = SandboxHandler(backend, str(self.root / "journal.db"))
        spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp", resources={"unsupported": "1"})
        with Runtime(self.root / "kernel.db", {handler.handler_id: handler}) as runtime:
            runtime.submit(runtime.command(handler.handler_id, execution_id="policy", idempotency_key="policy",
                correlation_id="r", timeout_seconds=10, payload=spec.to_payload()))
            result = runtime.run_once()
            self.assertEqual(result.state, "failed")
            self.assertEqual(result.result.error.code, "unsupported_resources")
            self.assertEqual(result.result.effect_ids, [])
            self.assertIsNone(handler.journal().get("policy"))


class SandboxJournalTests(unittest.TestCase):
    def test_old_generation_cannot_confirm_or_overwrite_new_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            journal = SandboxJournal(str(Path(directory) / "journal.db"))
            spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
            arguments = ("x", "effect", "provider", "v1", "handler", 1, spec)
            old = journal._begin(*arguments)
            journal.confirm_cleanup("x", operation_key=old, evidence={"provider_receipt": "absent"})
            new = journal._begin(*arguments)
            self.assertNotEqual(old, new)
            with self.assertRaises(SandboxOutcomeUnknown):
                journal.confirm_cleanup("x", operation_key=old, evidence="late old proof")
            with self.assertRaises(SandboxOutcomeUnknown):
                journal._update("x", operation_key=old, phase="collected", result={"stale": True})
            self.assertEqual(journal.get("x")["phase"], "creating")
            self.assertFalse(journal.get("x")["cleanup_confirmed"])
            self.assertEqual(len(journal.history("x")), 1)

    def test_same_revision_does_not_route_cleanup_to_a_different_provider(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("a", "b"):
                (root / name).mkdir()
                (root / name / "alive").touch()
            handlers = [SandboxHandler(FileBackend(str(root / name), name=name, revision="v1"),
                                       str(root / "journal.db")) for name in ("a", "b")]
            with Runtime(root / "kernel.db", {h.handler_id: h for h in handlers}) as runtime:
                target = handlers[1]
                spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
                command = runtime.command(target.handler_id, execution_id="x", idempotency_key="x",
                                          correlation_id="r", timeout_seconds=1, payload=spec.to_payload())
                runtime.submit(command)
                runtime.kernel.cancel("x", expected_revision=1)
                journal = target.journal()
                operation = journal._begin("x", target.effect_id("x"), "b", "v1", target.handler_id, 1, spec)
                journal._update("x", operation_key=operation, sandbox_id="sandbox-1")
                self.assertTrue(runtime.recover_sandboxes()[0]["cleanup_confirmed"])
                self.assertTrue((root / "a" / "alive").exists())
                self.assertFalse((root / "b" / "alive").exists())

    def test_unavailable_backend_revision_is_reported_and_close_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            runtime = Runtime(root / "kernel.db", {target.handler_id: target})
            spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
            command = runtime.command(target.handler_id, execution_id="x", idempotency_key="x",
                                      correlation_id="r", timeout_seconds=1, payload=spec.to_payload())
            runtime.submit(command)
            runtime.kernel.cancel("x", expected_revision=1)
            target.journal()._begin("x", target.effect_id("x"), target.backend.name, "old-revision", target.handler_id, 1, spec)
            self.assertEqual(runtime.recover_sandboxes()[0]["error"], "sandbox_backend_revision_unavailable")
            with self.assertRaises(SandboxOutcomeUnknown):
                runtime.close()

    def test_recovery_snapshot_cannot_delete_a_new_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            with Runtime(root / "kernel.db", {target.handler_id: target}) as runtime:
                spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
                command = runtime.command(target.handler_id, execution_id="x", idempotency_key="x",
                    correlation_id="r", timeout_seconds=1, payload=spec.to_payload())
                runtime.submit(command)
                journal = target.journal()
                old = journal._begin("x", target.effect_id("x"), target.backend.name, target.backend.revision,
                                     target.handler_id, 1, spec)
                journal._update("x", operation_key=old, sandbox_id="old-sandbox")
                original_get = runtime.kernel.get

                def advance_generation(identity):
                    captured = original_get(identity)
                    journal.confirm_cleanup("x", operation_key=old, evidence="old resource confirmed absent")
                    lease = runtime.kernel.claim_and_start("new-owner", registry_revision=command.registry_revision)
                    new = journal._begin("x", target.effect_id("x"), target.backend.name, target.backend.revision,
                                         target.handler_id, 1, spec, lease=lease)
                    journal._update("x", operation_key=new, sandbox_id="new-sandbox")
                    (root / "alive").touch()
                    return captured

                with patch.object(runtime.kernel, "get", side_effect=advance_generation):
                    report = runtime.recover_sandboxes()
                self.assertFalse(report[0]["cleanup_confirmed"])
                self.assertTrue((root / "alive").exists())
                self.assertFalse(journal.get("x")["cleanup_confirmed"])
                self.assertEqual(runtime.kernel.get("x").state, "running")
                current = runtime.kernel.get("x")
                runtime.kernel.cancel("x", expected_revision=current.revision)
                target.cleanup("x", operation_key=journal.get("x")["operation_key"])

    def test_removed_handler_does_not_hide_its_registered_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            runtime = Runtime(root / "kernel.db", {target.handler_id: target})
            spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
            command = runtime.command(target.handler_id, execution_id="x", idempotency_key="x",
                                      correlation_id="r", timeout_seconds=1, payload=spec.to_payload())
            runtime.submit(command)
            runtime.kernel.cancel("x", expected_revision=1)
            operation = target.journal()._begin("x", target.effect_id("x"), target.backend.name,
                                               target.backend.revision, target.handler_id, 1, spec)
            target.journal()._update("x", operation_key=operation, sandbox_id="sandbox-1")
            (root / "reject_cleanup").touch()
            with self.assertRaises(SandboxOutcomeUnknown):
                runtime.close()
            reopened = Runtime(root / "kernel.db", {}, isolation_mode="thread")
            self.assertEqual(reopened.recover_sandboxes()[0]["error"], "sandbox_handler_unavailable")
            with self.assertRaises(SandboxOutcomeUnknown):
                reopened.close()
            (root / "reject_cleanup").unlink()
            target.cleanup("x", operation_key=operation)

    def test_journal_cannot_be_bound_to_two_independent_kernel_stores(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            handler = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            with Runtime(root / "first.db", {handler.handler_id: handler}):
                with self.assertRaisesRegex(ValueError, "another Kernel store"):
                    Runtime(root / "second.db", {handler.handler_id: handler})

    def test_invalid_durability_does_not_register_a_missing_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrong = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"), durability="normal")
            with self.assertRaisesRegex(ValueError, "same durability"):
                Runtime(root / "kernel.db", {wrong.handler_id: wrong})
            correct = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            with Runtime(root / "kernel.db", {correct.handler_id: correct}) as runtime:
                self.assertEqual(runtime.recover_sandboxes(), ())

    def test_recovery_pages_past_unknown_earlier_records(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            handler = SandboxHandler(FileBackend(str(root)), str(root / "journal.db"))
            runtime = Runtime(root / "kernel.db", {handler.handler_id: handler})
            spec = SandboxSpec("image", "echo ok", ("/bin/sh",), "/tmp")
            for identity in ("a", "b", "c"):
                command = runtime.command(handler.handler_id, execution_id=identity, idempotency_key=identity,
                    correlation_id="r", timeout_seconds=1, payload=spec.to_payload())
                runtime.submit(command)
                runtime.kernel.cancel(identity, expected_revision=1)
                operation = handler.journal()._begin(identity, handler.effect_id(identity), handler.backend.name,
                    handler.backend.revision, handler.handler_id, 1, spec)
                if identity != "a":
                    handler.journal()._update(identity, operation_key=operation, sandbox_id=identity)
            reports = runtime.recover_sandboxes(limit=1, all_pages=True)
            self.assertEqual([r["cleanup_confirmed"] for r in reports], [False, True, True])
            with self.assertRaises(SandboxOutcomeUnknown):
                runtime.close()
