"""Original real handler outcomes survive bounded Kernel write contention."""
from pathlib import Path
from contextlib import closing, contextmanager
from dataclasses import replace
import json
import sqlite3
import sys
import threading
import time
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import HandlerExecutionError, Kernel, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import InvalidStateTransitionError, StorageIsolationError
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel import completion_clock as completion_clock_module
from dispatcher_sdk.execution_kernel import settlement as settlement_module
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from tests._acceptance_evidence import retained_directory
from tests._storage_evidence import StorageEvidence


def settlement_success(payload, context):
    with Path(payload["call_log"]).open("a") as stream:
        stream.write(context.command.execution_id + "\n")
    return {"message": "original real success", "payload": payload["value"]}


def settlement_failure(payload, context):
    with Path(payload["call_log"]).open("a") as stream:
        stream.write(context.command.execution_id + "\n")
    raise HandlerExecutionError("original_real_failure", "original handler error",
                                details={"value": payload["value"]})


def settlement_gated_success(payload, context):
    with Path(payload["call_log"]).open("a") as stream:
        stream.write(context.command.execution_id + "\n")
    Path(payload["ready"]).write_text("actual handler entered")
    while not Path(payload["release"]).exists():
        time.sleep(.005)
    return {"message": "actual handler returned while lifecycle was held"}


settlement_success.__execution_kernel_revision__ = "settlement-success-v1"
settlement_failure.__execution_kernel_revision__ = "settlement-failure-v1"
settlement_gated_success.__execution_kernel_revision__ = "settlement-gated-success-v1"


class Clock:
    def __init__(self):
        self.value = time.time()

    def __call__(self):
        return self.value


def release_test_gates(primary, *actions):
    """Attempt every release and preserve the first interrupt and its cause."""
    failures = [] if primary is None else [primary]
    for action in actions:
        try:
            action()
        except BaseException as error:
            failures.append(error)
    if len(failures) == (0 if primary is None else 1):
        return  # An active primary exception continues through the caller's finally.
    selected = next((error for error in failures if not isinstance(error, Exception)), failures[0])
    BaseException.__setattr__(selected, '_test_gate_prior_context', selected.__context__)
    BaseException.__setattr__(selected, '_test_gate_peer_errors',
                              tuple(error for error in failures if error is not selected))
    raise selected.with_traceback(selected.__traceback__)


class GateCleanupTests(unittest.TestCase):
    def test_interrupt_priority_and_existing_cause_survive_both_releases(self):
        original = AssertionError('primary')
        interrupt = KeyboardInterrupt('interrupt')
        cause = ValueError('existing cause')
        interrupt.__cause__ = cause
        cleanup = RuntimeError('other cleanup')
        attempted = []
        def fail(error):
            attempted.append(error)
            raise error
        with self.assertRaises(KeyboardInterrupt) as raised:
            release_test_gates(original, lambda: fail(interrupt), lambda: fail(cleanup))
        self.assertIs(interrupt, raised.exception)
        self.assertIs(cause, interrupt.__cause__)
        self.assertEqual([interrupt, cleanup], attempted)
        self.assertEqual((original, cleanup), interrupt._test_gate_peer_errors)
        first = SystemExit('first interrupt')
        first.__cause__ = cause
        later = KeyboardInterrupt('later interrupt')
        with self.assertRaises(SystemExit) as raised:
            release_test_gates(first, lambda: fail(later))
        self.assertIs(first, raised.exception)
        self.assertIs(cause, first.__cause__)
        self.assertEqual((later,), first._test_gate_peer_errors)


class RuntimeSettlementTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory("sdk-runtime-settlement-")
        self.storage_evidence = StorageEvidence(self.root, self)
        self.storage_evidence.start(include_kernel=self._testMethodName in {
            "test_cancel_archive_writer_contention_retains_both_errors",
            "test_cancel_archive_precommit_expiry_rolls_back_real_body",
        })
        self.addCleanup(self.storage_evidence.stop)
        self.addCleanup(self.storage_evidence.save)

    def tearDown(self):
        self.storage_evidence.save(phase="before_cleanup")

    def open(self, name, *, mode="thread", failure=False, clock=None):
        runtime = Kernel.open_sqlite(self.root / (name + ".sqlite3"),
            {"work": settlement_failure if failure else settlement_success},
            isolation_mode=mode, now=clock, max_thread_workers=1)
        self.addCleanup(runtime.close)
        if runtime._settlement_initialization_failure is not None:
            failure = runtime._settlement_initialization_failure
            try:
                self.storage_evidence.save(phase="settlement_initialization_failed",
                    checkpoint={"dispatch_started": False, "original_initialization_timeout": .1})
            except Exception as diagnostic_error:
                failure.fixture_diagnostic_error = diagnostic_error
            # Preserve the original storage exception and traceback instead of
            # waiting for a handler outcome that cannot legally be produced.
            raise failure
        return runtime

    def test_fixture_reports_original_initialization_failure_before_dispatch(self):
        failure = runtime_module.SettlementBusyError("injected initialization budget exhaustion")
        with patch.object(runtime_module.SettlementJournal, "__init__", side_effect=failure):
            with self.assertRaises(type(failure)) as raised:
                self.open("initialization-refusal")
        self.assertIs(raised.exception, failure)
        diagnostic_error = OSError("injected evidence write failure")
        with patch.object(runtime_module.SettlementJournal, "__init__", side_effect=failure):
            with patch.object(self.storage_evidence, "save", side_effect=diagnostic_error):
                with self.assertRaises(type(failure)) as raised:
                    self.open("initialization-refusal-diagnostic-failure")
        self.assertIs(raised.exception, failure)
        self.assertIs(failure.fixture_diagnostic_error, diagnostic_error)

    def test_unprotected_original_clock_diagnostic_is_retained_without_authorizing_recovery(self):
        name = 'clock-diagnostic-runtime'
        clock = Clock()
        runtime = self.open(name, clock=clock)
        command = runtime.command('work', execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=20,
            payload={'call_log': str(self.root / 'clock-calls'), 'value': 17})
        runtime.submit(command)
        original_connect = completion_clock_module._connect_reservation
        wrote = []
        def interleave(*args, **kwargs):
            if not wrote:
                clock.value += 1
                # The sample already exists, but its reader has not acquired
                # BEGIN IMMEDIATE. Commit the witness before opening that reader.
                with runtime.kernel._transaction() as (_, timestamp):
                    wrote.append(timestamp)
            return original_connect(*args, **kwargs)
        lease = runtime.kernel.claim_and_start('unprotected-fixture-owner', execution_id=name)
        envelope = runtime.kernel.prepare_execution_budget(lease)
        context = HandlerContext(command, lease,
            HandlerEffects(runtime.kernel, lease, lambda: True), budget_envelope=envelope,
            service_spec={"_entry_startup_deadline": time.monotonic() + 2})
        self.addCleanup(context.close)
        outcome = runtime_module.invoke_handler(settlement_success, command, context)
        self.assertEqual('ok', outcome['kind'])
        with patch.object(completion_clock_module, '_connect_reservation', side_effect=interleave):
            runtime_module._capture_completion_time(outcome, context)
        context._drain_completion_readers(time.monotonic() + 1)
        runtime._settlement_journal.record(lease,
            {'kind': 'completion_time_unknown', 'outcome': outcome},
            evidence={'budget_envelope': outcome['budget_envelope']})
        self.assertEqual(1, len(wrote))
        records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
        self.assertEqual(1, len(records))
        outcome = records[0]['deferred']['outcome']
        self.assertFalse(outcome['completion_time_known'])
        self.assertEqual('BudgetClockUnknownError: completion_clock_original_floor_unproven',
                         outcome['completion_time_error'])
        diagnostic = outcome['completion_clock_diagnostic']
        self.assertIn(diagnostic['reason'], ('floor_without_ack', 'floor_above_ack'))
        self.assertGreater(diagnostic['observed_floor'], diagnostic['sample_wall_at'])
        self.assertNotIn('completion_clock_proof', outcome)
        self.assertIsNone(runtime.kernel.get(name).result)
        runtime.recover_completions(timeout_seconds=.25)
        self.assertIsNone(runtime.kernel.get(name).result)

    def test_uncommitted_result_cannot_claim_a_kernel_receipt(self):
        runtime = self.open('uncommitted-receipt')
        command = runtime.command('work', execution_id='uncommitted-receipt',
            idempotency_key='uncommitted-receipt', correlation_id='uncommitted-receipt',
            timeout_seconds=5, payload={})
        runtime.submit(command)
        lease = runtime.kernel.claim_and_start('owner', execution_id=command.execution_id)
        snapshot = runtime.kernel.get(command.execution_id)
        candidate = runtime._outcome_result(command, lease, snapshot.started_at,
                                            {'kind': 'ok', 'value': 'uncommitted'})
        with self.assertRaisesRegex(StorageIsolationError, 'receipt differs'):
            runtime._settle_outcome_active(snapshot, lease, {
                'kind': 'ok', '_sdk_kernel_committed_result': candidate.to_dict()}, None)
        self.assertEqual('running', runtime.kernel.get(command.execution_id).state)
        self.assertEqual([], runtime._settlement_journal.inspect(command.execution_id, timeout_seconds=1))

    def test_changed_handler_candidate_is_retained_as_unknown(self):
        for changed in ('value', 'kind', 'completed_at'):
            with self.subTest(changed=changed):
                name = 'changed-candidate-' + changed
                runtime = self.open(name)
                command = runtime.command('work', execution_id=name, idempotency_key=name,
                    correlation_id=name, timeout_seconds=5, payload={})
                runtime.submit(command)
                lease = runtime.kernel.claim_and_start('owner', execution_id=name)
                snapshot = runtime.kernel.get(name)
                outcome = {'kind': 'ok', 'value': 'original',
                           'completed_at': snapshot.started_at + .001, 'effect_ids': []}
                candidate = runtime._outcome_result(command, lease, snapshot.started_at, outcome)
                altered = dict(outcome, _sdk_handler_candidate=candidate.to_dict())
                if changed == 'value':
                    altered['value'] = 'changed'
                elif changed == 'kind':
                    altered.update(kind='error', code='changed', message='changed',
                                   retryable=False, details={})
                else:
                    altered['completed_at'] += .001
                admission = runtime._pending_settlements.acquire()
                try:
                    runtime._settle_outcome_active(snapshot, lease, altered, admission)
                finally:
                    runtime._pending_settlements.finish(admission)
                self.assertEqual('running', runtime.kernel.get(name).state)
                receipt = runtime._settlement_journal.inspect(name, timeout_seconds=1)[0]
                self.assertEqual('pending', receipt['state'])
                self.assertEqual('completion_time_unknown', receipt['deferred']['kind'])
                self.assertEqual(candidate.to_dict(), receipt['deferred']['outcome']['_sdk_handler_candidate'])

    def run_with_result_writer_locked(self, name, *, mode="thread", failure=False, clock=None,
                                      retry_policy=None):
        """Hold the writer after a real outcome, never replace that outcome."""
        runtime = self.open(name, mode=mode, failure=failure, clock=clock)
        call_log = self.root / (name + "-calls.txt")
        command = runtime.command("work", execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=5,
            payload={"call_log": str(call_log), "value": 17}, retry_policy=retry_policy)
        runtime.submit(command)
        outcome_ready, writer_held = threading.Event(), threading.Event()
        retained = []
        original = runtime._outcome_result

        def outcome(*args):
            result = original(*args)
            retained.append(result.to_dict())
            outcome_ready.set()
            if not writer_held.wait(3):
                raise AssertionError("test writer was not acquired after real outcome")
            return result

        runtime._outcome_result = outcome
        results, errors = [], []

        def drive():
            try:
                results.append(runtime.run_once(execution_id=name))
            except BaseException as error:
                errors.append(error)

        driver = threading.Thread(target=drive)
        driver.start()
        self.addCleanup(lambda: driver.join(3))
        self.addCleanup(writer_held.set)
        ready = outcome_ready.wait(3)
        if not ready:
            self.storage_evidence.save(phase="outcome_wait_expired",
                checkpoint={"original_wait": 3, "original_outcomes": retained, "driver_errors": [repr(e) for e in errors]})
        self.assertTrue(ready, "real handler did not produce an outcome")
        self.assertEqual(len(call_log.read_text().splitlines()), 1)
        writer = sqlite3.connect(runtime.kernel.db_path, timeout=1)
        self.addCleanup(writer.close)
        writer.execute("BEGIN IMMEDIATE")
        self.addCleanup(writer.rollback)
        writer_held.set()
        driver.join(2)
        self.assertFalse(driver.is_alive(), "result publication waited on the default 30-second writer timeout")
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].state, "running")
        self.assertIsNone(results[0].result)
        self.assertEqual(len(retained), 1, "one handler outcome must retain one result identity")
        obligations = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
        self.assertEqual(len(obligations), 1)
        self.assertEqual(obligations[0]["result"], retained[0])
        self.assertIn(obligations[0]["state"], {"pending", "error"})
        self.assertEqual(obligations[0]["identity"], {
            "execution_id": name, "attempt": results[0].attempt, "fence": results[0].fence})
        observed = runtime.observe(name, timeout=1)
        self.assertIn("settlement_obligations", observed)
        self.assertIn(retained[0]["result_id"], json.dumps(observed["settlement_obligations"]))
        return runtime, writer, call_log, retained[0], obligations[0]

    def recover(self, runtime, name, *, max_record_bytes=256 * 1024):
        end = time.monotonic() + 3
        reports = []
        while time.monotonic() < end:
            reports.extend(runtime.recover_completions(timeout_seconds=.5, max_record_bytes=max_record_bytes))
            current = runtime.kernel.get(name)
            receipt = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
            if current.result is not None and receipt and receipt[0]["state"] == "recorded":
                return current, reports
            time.sleep(.01)
        self.fail((runtime.observe(name), reports))

    def assert_retained(self, runtime, name, original, state):
        records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["result"], original)
        self.assertEqual(records[0]["state"], state)

    def stop_maintenance(self, runtime):
        runtime.request_stop()
        if runtime._settlement_thread is not None:
            runtime._settlement_thread.join(1)
            self.assertFalse(runtime._settlement_thread.is_alive())

    def cancellation_maintenance(self, name):
        began = time.monotonic()
        maintenance = {"began": began, "timeout_seconds": .5, "deadline": began + .5,
                       "passes": []}
        self.addCleanup(self.storage_evidence.save, phase=name + "-recovery",
                        checkpoint=maintenance)
        return maintenance

    def recover_cancellation_once(self, runtime, maintenance):
        attempted = {"journal_admissions": []}
        maintenance["passes"].append(attempted)
        original_admission = settlement_module.retry_sqlite_admission
        caller_thread = threading.current_thread()

        def admission(operation, **options):
            if threading.current_thread() is not caller_thread:
                return original_admission(operation, **options)
            def invoke():
                event = {"began": time.monotonic(), "deadline": options["deadline"],
                    "commit": options.get("transaction_retained") is not None}
                attempted["journal_admissions"].append(event)
                try:
                    # Enforce the unchanged absolute admission and pre-COMMIT
                    # bounds. A successful native COMMIT can return later; its
                    # established receipt must not be revoked or replayed.
                    self.assertLessEqual(event["began"], options["deadline"])
                    self.assertLessEqual(event["began"], maintenance["deadline"])
                    return operation()
                except BaseException as error:
                    event["error"] = {"type": type(error).__name__, "message": str(error)}
                    raise
                finally:
                    event["returned"] = time.monotonic()
            return original_admission(invoke, **options)

        try:
            attempted["began"] = time.monotonic()
            remaining = maintenance["deadline"] - attempted["began"]
            attempted["timeout_seconds"] = remaining
            self.assertGreater(remaining, 0, maintenance)
            with patch.object(settlement_module, "retry_sqlite_admission", admission):
                reports = runtime.recover_completions(timeout_seconds=remaining)
            attempted["reports"] = list(reports)
            attempted["returned"] = time.monotonic()
            attempted["return_overrun_seconds"] = max(0., attempted["returned"] - maintenance["deadline"])
            if attempted["return_overrun_seconds"]:
                late_commits = [event for event in attempted["journal_admissions"]
                    if event["commit"] and "error" not in event
                    and event["returned"] > maintenance["deadline"]]
                if maintenance.get('precommit_body'):
                    # This fixture deliberately sleeps past the deadline
                    # inside an uncommitted transaction to test rollback.
                    self.assertTrue(any(report["state"] == "pending" for report in reports), maintenance)
                else:
                    self.assertTrue(late_commits, maintenance)
                    self.assertTrue(any(report["state"] == "superseded" for report in reports), maintenance)
            else:
                self.assertLessEqual(attempted["returned"], maintenance["deadline"], maintenance)
            return reports
        except BaseException as error:
            attempted["error"] = {"type": type(error).__name__, "message": str(error),
                                  "sqlite_errorcode": getattr(error, "sqlite_errorcode", None),
                                  "traceback": traceback.format_exc()}
            raise
        finally:
            attempted.setdefault("returned", time.monotonic())

    def archive_cancelled_within_maintenance(self, runtime, name, maintenance):
        while time.monotonic() < maintenance["deadline"]:
            reports = self.recover_cancellation_once(runtime, maintenance)
            if any(report.get("execution_id") == name and report["state"] == "superseded"
                   for report in reports):
                return
            remaining = maintenance["deadline"] - time.monotonic()
            if remaining > 0:
                time.sleep(min(.005, remaining))
        self.fail("cancelled outcome was not archived within its original maintenance window: "
                  + repr(maintenance))

    def cancelled_retained_outcome(self, name):
        # The test owns recovery after cancellation. Admit the real worker
        # to its stop path while the fixture still holds the Kernel writer.
        settlement_loop = runtime_module.Runtime._settlement_loop
        enter_settlement_loop = threading.Event()

        def enter_on_stop(runtime):
            enter_settlement_loop.wait()
            settlement_loop(runtime)

        try:
            with patch.object(runtime_module.Runtime, "_settlement_loop", new=enter_on_stop):
                runtime, writer, calls, original, receipt = self.run_with_result_writer_locked(name)
            runtime.request_stop()
        finally:
            enter_settlement_loop.set()
        self.assertIsNotNone(runtime._settlement_thread)
        runtime._settlement_thread.join(1)
        self.assertFalse(runtime._settlement_thread.is_alive())
        writer.rollback()
        current = runtime.kernel.get(name)
        cancelled = runtime.cancel(name, expected_revision=current.revision)
        return runtime, calls, original, receipt, cancelled

    def assert_cancelled_original(self, runtime, name, calls, original, receipt, cancelled,
                                 state="superseded"):
        after = runtime.kernel.get(name)
        self.assertEqual(cancelled.to_dict(), after.to_dict())
        self.assertEqual("cancelled", after.state)
        self.assertNotEqual(original["result_id"], after.result.result_id)
        self.assertEqual([name], calls.read_text().splitlines())
        retained = runtime._settlement_journal.inspect(name, timeout_seconds=.1)
        self.assertEqual(1, len(retained))
        self.assertEqual(original, retained[0]["result"])
        self.assertEqual(receipt["evidence"]["budget_envelope"],
                         retained[0]["evidence"]["budget_envelope"])
        self.assertEqual(state, retained[0]["state"])
        with closing(sqlite3.connect(Path(runtime.kernel.db_path).as_uri() + "?mode=ro",
                                     uri=True, timeout=0)) as connection:
            outbox = connection.execute(
                "SELECT result_json FROM kernel_result_outbox WHERE execution_id=?", (name,)).fetchall()
        self.assertEqual([cancelled.result.to_dict()], [json.loads(row[0]) for row in outbox])

    def deferred_guarded_handler_outcome(self, name, *, failure=False):
        """Run the actual invocation wrapper, then refuse its original clock read.

        This boundary fixture owns no scheduler thread and records legacy
        journal evidence, not authenticated host completion authority.
        """
        clock = Clock()
        runtime = self.open(name, failure=failure, clock=clock)
        calls = self.root / (name + "-calls.txt")
        command = runtime.command("work", execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=5,
            payload={"call_log": str(calls), "value": 17})
        runtime.submit(command)
        lease = runtime.kernel.claim_and_start("actual-handler-owner", execution_id=name)
        envelope = runtime.kernel.prepare_execution_budget(lease)
        context = HandlerContext(command, lease,
            HandlerEffects(runtime.kernel, lease, lambda: True), budget_envelope=envelope,
            service_spec={"_entry_startup_deadline": time.monotonic() + 2})
        self.addCleanup(context.close)
        outcome = runtime_module.invoke_handler(
            settlement_failure if failure else settlement_success, command, context)
        self.assertEqual("error" if failure else "ok", outcome["kind"])
        self.assertEqual([name], calls.read_text().splitlines())
        token = runtime.kernel._begin_budget_sample(name)
        runtime_module._capture_completion_time(outcome, context)
        self.assertFalse(outcome["completion_time_known"])
        self.assertIn("completion_clock_proof", outcome)
        context._drain_completion_readers(time.monotonic() + 1)
        record = runtime._settlement_journal.record(lease,
            {"kind": "completion_time_unknown", "outcome": outcome},
            evidence={"outcome_kind": outcome["kind"], "budget_envelope": outcome["budget_envelope"]})
        return runtime, clock, command, lease, context.budget_envelope, token, calls, record, context

    def test_later_watermark_cannot_authorize_unknown_completion_with_raw_business_error(self):
        name = "guarded-return-past-work"
        runtime, clock, command, lease, envelope, token, calls, record, _ = self.deferred_guarded_handler_outcome(
            name, failure=True)
        original = json.loads(json.dumps(record))
        work_deadline = envelope.view(sample=envelope.checkpoint).effective_work_deadline_at
        clock.value = work_deadline + 1
        self.assertLess(clock.value, lease.expires_at)
        runtime.kernel.submit(replace(command, execution_id="later-clock-witness",
            idempotency_key="later-clock-witness"))
        runtime.kernel._finish_budget_sample(token, name, envelope)
        reports = runtime.recover_completions(timeout_seconds=.5)
        self.assertTrue(any(item.get("state") == "unknown" and
                            item.get("error") == "original completion authority is unconfirmed"
                            for item in reports), reports)
        current = runtime.kernel.get(name)
        self.assertEqual("running", current.state)
        self.assertEqual((lease.attempt, lease.fence), (current.attempt, current.fence))
        self.assertIsNone(current.result)
        retained = runtime._settlement_journal.inspect(name, timeout_seconds=.5)[0]
        self.assertEqual("pending", retained["state"])
        self.assertEqual(original["deferred"], retained["deferred"])
        self.assertEqual(original["evidence"]["budget_envelope"], retained["evidence"]["budget_envelope"])
        raw = retained["deferred"]["outcome"]
        self.assertEqual("original_real_failure", raw["code"])
        self.assertEqual("original handler error", raw["message"])
        self.assertEqual({"value": 17}, raw["details"])
        self.assertNotIn("resolved_result", retained["evidence"])
        self.assertEqual([name], calls.read_text().splitlines())
        (self.root / "guarded-return-unknown.json").write_text(json.dumps({
            "original_receipt": original, "recovery_reports": reports,
            "retained_receipt": retained, "execution_state": current.state,
            "business_invocations": calls.read_text().splitlines()}, indent=2))

    def test_resolved_result_survives_interruption_after_kernel_commit_and_exact_reopen_replay(self):
        name = "guarded-return-commit-crash"
        runtime = self.open(name)
        calls = self.root / (name + "-calls.txt")
        command = runtime.command("work", execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=5,
            payload={"call_log": str(calls), "value": 17})
        runtime.submit(command)
        settle = runtime._settlement_journal.settle
        committed_results = []
        def interrupted(record, state, evidence, **kwargs):
            if state == "recorded":
                actual = runtime.kernel.get(name).result.to_dict()
                self.assertEqual(record["result"], actual)
                committed_results.append(actual)
                raise TimeoutError("interrupted before journal recording")
            return settle(record, state, evidence, **kwargs)
        with patch.object(runtime._settlement_journal, "settle", side_effect=interrupted):
            runtime.run_once(execution_id=name)
            self.stop_maintenance(runtime)
            self.assertTrue(committed_results)
            pending = runtime._settlement_journal.inspect(name, timeout_seconds=.5)[0]
            self.assertEqual("pending", pending["state"])
            self.assertIsNone(pending["deferred"])
            self.assertEqual(committed_results[0], pending["result"])
            runtime.close()
        reopened = self.open(name)
        with patch.object(reopened, "_outcome_result", side_effect=AssertionError("replay generated a new result")), \
                patch.object(completion_clock_module, "resolve_completion_time",
                             side_effect=AssertionError("replay reread the completion clock")):
            current, replay_reports = self.recover(reopened, name)
        self.assertEqual(committed_results[0], current.result.to_dict())
        self.assertEqual("succeeded", current.state)
        final = reopened._settlement_journal.inspect(name, timeout_seconds=.5)[0]
        self.assertEqual("recorded", final["state"])
        self.assertEqual(pending["result"], final["result"])
        self.assertEqual([name], calls.read_text().splitlines())
        (self.root / "guarded-return-replay.json").write_text(json.dumps({
            "before_reopen": pending, "after_reopen": final,
            "recovery_reports": replay_reports,
            "business_invocations": calls.read_text().splitlines()}, indent=2))

    def test_failed_recovery_reader_close_retains_one_owner_until_runtime_close_retry(self):
        from dispatcher_sdk import storage_connection

        name = "guarded-return-reader-close"
        runtime, _, _, lease, envelope, token, calls, receipt, context = self.deferred_guarded_handler_outcome(name)
        runtime.kernel._finish_budget_sample(token, name, envelope)
        factory = completion_clock_module._connect_reservation
        physical_close = storage_connection._ParticipatingConnection.close
        readers, close_failures = [], []

        def opened(*args, **kwargs):
            reader = factory(*args, **kwargs)
            readers.append(reader)
            return reader

        def failed_close(reader):
            if reader in readers:
                close_failures.append("recovery reader remains physically open")
                raise OSError(close_failures[-1])
            return physical_close(reader)

        try:
            with patch.object(completion_clock_module, "_connect_reservation", side_effect=opened), \
                    patch.object(storage_connection._ParticipatingConnection, "close", failed_close):
                proof = receipt['deferred']['outcome']['completion_clock_proof']
                with self.assertRaises(OSError):
                    completion_clock_module.resolve_completion_time(
                        runtime.kernel, lease, proof, runtime, deadline=time.monotonic() + .5)
                self.assertEqual(1, len(readers))
                self.assertEqual(1, len(runtime._recovery_completion_readers))
                self.assertEqual(1, readers[0].execute("SELECT 1").fetchone()[0])
                with self.assertRaisesRegex(TimeoutError, 'release remains pending'):
                    completion_clock_module.resolve_completion_time(
                        runtime.kernel, lease, proof, runtime, deadline=time.monotonic() + .5)
                self.assertEqual(1, len(readers), "failed-close recovery opened another reader")
                self.assertIsNone(runtime.kernel.get(name).result)
                # A previously retired real Context may have finished before
                # this close pass. Its successful drain must not erase the
                # independent recovery reader's failed physical release.
                context.close()
                runtime._retired_observation_contexts.append(context)
                with self.assertRaises(runtime_module._ObservationCleanupPendingError):
                    runtime.close()
                self.assertFalse(runtime.kernel._connection_closed)
                self.assertEqual(1, len(runtime._recovery_completion_readers))
            runtime.close()
            self.assertEqual(set(), runtime._recovery_completion_readers)
            self.assertTrue(runtime.kernel._connection_closed)
            with self.assertRaises(sqlite3.ProgrammingError):
                readers[0].execute("SELECT 1")
            reopened = self.open(name)
            reports = reopened.recover_completions(timeout_seconds=.5)
            current = reopened.kernel.get(name)
            self.assertEqual("running", current.state)
            self.assertIsNone(current.result)
            self.assertTrue(any(item.get('state') == 'unknown' for item in reports), reports)
            retained = reopened._settlement_journal.inspect(name, timeout_seconds=.5)[0]
            self.assertEqual('pending', retained['state'])
            self.assertEqual(receipt['deferred'], retained['deferred'])
            self.assertEqual([name], calls.read_text().splitlines())
            (self.root / "guarded-return-reader-close.json").write_text(json.dumps({
                "reader_connections_before_close": len(readers), "close_errors": close_failures,
                "execution_state": current.state, "retained_receipt": retained,
                "business_invocations": calls.read_text().splitlines()}, indent=2))
        finally:
            for reader in readers:
                physical_close(reader)

    def test_real_thread_success_and_error_recover_original_results(self):
        for failure in (False, True):
            with self.subTest(failure=failure):
                name = "thread-error" if failure else "thread-success"
                runtime, writer, calls, original, _ = self.run_with_result_writer_locked(
                    name, failure=failure)
                writer.rollback()
                current, _ = self.recover(runtime, name)
                self.assertEqual(current.result.to_dict(), original)
                self.assertEqual(current.state, "failed" if failure else "succeeded")
                if failure:
                    self.assertEqual(current.result.error.code, "original_real_failure")
                self.assertEqual(len(calls.read_text().splitlines()), 1)
                self.assert_retained(runtime, name, original, "recorded")

    def test_oversized_retained_diagnostics_make_public_reads_incomplete(self):
        from dispatcher_sdk.observability import inspect_execution
        runtime, writer, calls, original, obligation = self.run_with_result_writer_locked("oversized-diagnostic")
        self.stop_maintenance(runtime)
        runtime._settlement_journal.settle(obligation, "error", {
            **obligation["evidence"], "raw_control_error": "x" * 300_000}, timeout_seconds=.5)
        before = runtime._settlement_journal.pending(timeout_seconds=.5)[0]
        observed = runtime.observe("oversized-diagnostic", timeout=1)
        storage = runtime.observation_storage
        independent = inspect_execution(storage["path"], "oversized-diagnostic",
            kernel_path=storage["kernel_path"], source_id=storage["source_id"], timeout=1)
        for report in (observed, independent):
            self.assertFalse(report["complete"], report)
            self.assertTrue(report["settlement_obligations"][0]["truncated"])
        self.assertEqual(before, runtime._settlement_journal.pending(timeout_seconds=.5)[0])
        writer.rollback()
        bounded = runtime.recover_completions(timeout_seconds=.5)
        self.assertTrue(any(item.get("required_bytes", 0) > 256 * 1024 for item in bounded))
        self.assertEqual(sum(item.get("execution_id") == "oversized-diagnostic" for item in bounded), 1)
        recovered, _ = self.recover(runtime, "oversized-diagnostic", max_record_bytes=1024 * 1024)
        self.assertEqual(recovered.result.to_dict(), original)
        self.assertEqual(len(calls.read_text().splitlines()), 1)

    def test_large_query_option_keeps_public_diagnostic_reads_available(self):
        from dispatcher_sdk import ObservationOptions
        from dispatcher_sdk.observability import inspect_execution
        runtime = Kernel.open_sqlite(self.root / "large-query.sqlite3", {"work": settlement_success},
            isolation_mode="thread", observation_options=ObservationOptions(query_bytes=1024 * 1024))
        with runtime:
            command = runtime.command("work", execution_id="large-query", idempotency_key="large-query",
                correlation_id="large-query", timeout_seconds=5,
                payload={"call_log": str(self.root / "large-query-calls"), "value": 17})
            runtime.submit(command)
            self.assertEqual(runtime.run_once().state, "succeeded")
            storage = runtime.observation_storage
            reports = (runtime.observe("large-query"), inspect_execution(storage["path"], "large-query",
                kernel_path=storage["kernel_path"], source_id=storage["source_id"],
                options=runtime.observation_options))
            for report in reports:
                self.assertNotIn("settlement_obligations_error", report)
                self.assertIn("diagnostics", report)
                self.assertIn("settlement_obligations", report)

    @unittest.skipUnless(sys.platform == "linux", "requires real POSIX process containment")
    def test_real_process_success_and_error_recover_original_results(self):
        for failure in (False, True):
            with self.subTest(failure=failure):
                name = "process-error" if failure else "process-success"
                runtime, writer, calls, original, _ = self.run_with_result_writer_locked(
                    name, mode="process", failure=failure)
                writer.rollback()
                current, _ = self.recover(runtime, name)
                self.assertEqual(current.result.to_dict(), original)
                self.assertEqual(current.state, "failed" if failure else "succeeded")
                self.assertEqual(len(calls.read_text().splitlines()), 1)
                self.assert_retained(runtime, name, original, "recorded")

    def test_restart_records_original_outcome_without_reinvoking_handler(self):
        runtime, writer, calls, original, _ = self.run_with_result_writer_locked("restart")
        with self.assertRaisesRegex(RuntimeError, "diagnostic facts not confirmed durable"):
            runtime.close()
        writer.rollback()
        runtime.close()
        reopened = self.open("restart")
        current, _ = self.recover(reopened, "restart")
        self.assertEqual(current.result.to_dict(), original)
        self.assertIsNone(reopened.run_once())
        self.assertEqual(len(calls.read_text().splitlines()), 1)
        self.assert_retained(reopened, "restart", original, "recorded")

    def test_copy_upgrade_keeps_external_pending_outcome_with_original_owner(self):
        from dispatcher_sdk.maintenance import maintenance_lease
        from dispatcher_sdk.storage_migration import upgrade_storage
        from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
        from tests.test_storage_migration import StorageMigrationTests

        name = "upgrade-original-owner"
        runtime, writer, calls, original, obligation = self.run_with_result_writer_locked(name)
        source = Path(runtime.kernel.db_path)
        observation = dict(runtime.observation_storage)
        journal_path = runtime._settlement_journal.path
        source_id = runtime._settlement_journal.source_id
        with self.assertRaisesRegex(RuntimeError, "diagnostic facts not confirmed durable"):
            runtime.close()
        writer.rollback()
        runtime.close()
        before = StorageMigrationTests._stored_rows(source)
        destination = self.root / "upgrade-copy.sqlite3"
        with maintenance_lease(source, "tests", "pending-outcome-copy") as lease:
            report = upgrade_storage(source, destination, lease=lease)
        self.assertEqual(StorageMigrationTests._stored_rows(source), before)
        self.assertEqual(StorageMigrationTests._stored_rows(destination), before)
        for field in ("automatic_activation", "automatic_cutover",
                      "external_stores_included", "observation_journal_included"):
            self.assertFalse(report[field])
        from dispatcher_sdk.execution_kernel._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION
        self.assertEqual((report["source_version"], report["target_version"]),
                         (KERNEL_STORAGE_SCHEMA_VERSION, KERNEL_STORAGE_SCHEMA_VERSION))
        pending = SettlementJournal.open_readonly(journal_path, source_id=source_id,
            kernel_path=source, timeout_seconds=.5).inspect(name, timeout_seconds=.5)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["result"], original)
        self.assertIn(pending[0]["state"], {"pending", "error"})
        with closing(sqlite3.connect(destination.resolve().as_uri() + "?mode=ro", uri=True)) as copied:
            names = {row[0] for row in copied.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertFalse(any(table.startswith("obs_") or table.startswith("settlement_")
                                 for table in names))
        # Only the original deployment owns its unchanged external receipt.
        # Recovery settles the retained result; it does not execute the handler.
        reopened = self.open(name)
        current, recovery = self.recover(reopened, name)
        self.assertEqual(current.result.to_dict(), original)
        self.assertIsNone(reopened.run_once())
        self.assertEqual(calls.read_text().splitlines(), [name])
        self.assert_retained(reopened, name, original, "recorded")
        self.assertEqual(StorageMigrationTests._stored_rows(destination), before)
        (self.root / "copy-upgrade-evidence.json").write_text(json.dumps({
            "source": str(source), "destination": str(destination),
            "observation_storage": observation, "original_obligation": obligation,
            "pending_after_copy": pending,
            "copy_report": report, "recovery_reports": recovery,
            "original_result": original, "recovered_result": current.result.to_dict(),
            "business_invocations": calls.read_text().splitlines(),
            "destination_activated": False,
        }, indent=2, default=str))

    def test_lifecycle_contention_preserves_actual_return_before_admission(self):
        runtime = Kernel.open_sqlite(self.root / "lifecycle.sqlite3",
            {"work": settlement_gated_success}, isolation_mode="thread")
        self.addCleanup(runtime.close)
        ready, release, calls = (self.root / name for name in ("ready", "release", "calls"))
        command = runtime.command("work", execution_id="lifecycle", idempotency_key="lifecycle",
            correlation_id="lifecycle", timeout_seconds=5,
            payload={"ready": str(ready), "release": str(release), "call_log": str(calls)})
        runtime.submit(command)
        results, errors = [], []

        def drive():
            try:
                results.append(runtime.run_once())
            except BaseException as error:
                errors.append(error)

        driver = threading.Thread(target=drive)
        driver.start()
        self.addCleanup(lambda: driver.join(3))
        self.addCleanup(lambda: release.touch())
        wait_end = time.monotonic() + 3
        while not ready.exists() and not errors and time.monotonic() < wait_end:
            time.sleep(.005)
        self.assertTrue(ready.exists(), errors)
        self.assertTrue(runtime._lifecycle_lock.acquire(timeout=1))
        try:
            release.touch()
            wait_end = time.monotonic() + 2
            receipts = []
            while not receipts and time.monotonic() < wait_end:
                receipts = runtime._settlement_journal.inspect("lifecycle", timeout_seconds=.5)
                if not receipts:
                    time.sleep(.005)
            self.assertEqual(len(receipts), 1, "lifecycle admission lost the original real outcome")
            self.assertEqual(receipts[0]["result"]["value"], {
                "message": "actual handler returned while lifecycle was held"})
            # The durable receipt precedes the driver's bounded recorder
            # close (one second), so allow that cleanup to finish while the
            # lifecycle lock remains held.
            driver.join(3)
            frame = sys._current_frames().get(driver.ident)
            (self.root / "lifecycle-caller.json").write_text(json.dumps({
                "original_execution_timeout_seconds": command.timeout_seconds,
                "original_receipt": receipts[0], "driver_alive": driver.is_alive(),
                "driver_stack": [] if frame is None else traceback.format_stack(frame)[-12:],
                "errors": [repr(error) for error in errors],
                "returned_states": [result.state for result in results],
            }, indent=2), encoding="utf-8")
            self.assertFalse(driver.is_alive(), "lifecycle contention still blocked the public caller")
            self.assertEqual(errors, [])
            self.assertEqual(results[0].state, "running")
        finally:
            runtime._lifecycle_lock.release()
        current, _ = self.recover(runtime, "lifecycle")
        self.assertEqual(current.result.to_dict(), receipts[0]["result"])
        self.assertEqual(len(calls.read_text().splitlines()), 1)

    def test_expired_exact_lease_restores_completed_before_expiry(self):
        clock = Clock()
        runtime, writer, calls, original, receipt = self.run_with_result_writer_locked(
            "expired-lease", clock=clock)
        self.assertLessEqual(original["completed_at"], receipt["lease"]["expires_at"])
        clock.value = receipt["lease"]["expires_at"] + 1
        writer.rollback()
        current, _ = self.recover(runtime, "expired-lease")
        self.assertEqual(current.result.to_dict(), original)
        self.assertEqual(current.state, "succeeded")
        self.assertEqual(len(calls.read_text().splitlines()), 1)
        self.assert_retained(runtime, "expired-lease", original, "recorded")

    def start_gated_completion(self, name, clock, *, monitor_trace=None):
        runtime = Kernel.open_sqlite(self.root / (name + ".sqlite3"),
            {"work": settlement_gated_success}, isolation_mode="thread", now=clock)
        self.addCleanup(runtime.close)
        ready, release, calls = (self.root / (name + suffix) for suffix in ("-ready", "-release", "-calls"))
        command = runtime.command("work", execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=5,
            payload={"ready": str(ready), "release": str(release), "call_log": str(calls)})
        runtime.submit(command)
        results, errors = [], []

        def drive():
            previous_trace = sys.gettrace()
            if monitor_trace is not None:
                sys.settrace(monitor_trace)
            try:
                results.append(runtime.run_once(execution_id=name))
            except BaseException as error:
                errors.append(error)
            finally:
                if monitor_trace is not None:
                    sys.settrace(previous_trace)

        driver = threading.Thread(target=drive)
        self.addCleanup(lambda: driver.join(3))
        self.addCleanup(release.touch)
        driver.start()
        end = time.monotonic() + 3
        while not ready.exists() and not errors and time.monotonic() < end:
            time.sleep(.005)
        self.assertTrue(ready.exists(), errors)
        return runtime, command, release, calls, driver, results, errors

    def test_logical_watermark_rollback_cannot_restore_postexpiry_success(self):
        clock = Clock()
        parked, resume, published, park_timed_out = (threading.Event() for _ in range(4))
        captured = []
        parked_context = []
        monitor_budget = HandlerContext._monitor_budget
        capture_completion = runtime_module._capture_completion_time
        set_result = runtime_module.Future.set_result

        sampled_views = []
        def observe_monitor(context, *args, **kwargs):
            view = monitor_budget(context, *args, **kwargs)
            if context.command.execution_id == "logical-rollback":
                sampled_views.append((context, view))
            return view

        def park_after_monitor_unlock(frame, event, arg):
            if (event == 'call' and frame.f_code.co_name == 'retain_live_handler_expiry'
                    and frame.f_code.co_filename == runtime_module.__file__ and not parked.is_set()):
                context, view = frame.f_locals.get('context'), frame.f_locals.get('view')
                if context is not None and context.command.execution_id == 'logical-rollback':
                    self.assertTrue(any(owner is context and actual is view for owner, actual in sampled_views))
                    self.assertFalse(frame.f_back.f_locals['completion_gate']._is_owned())
                    parked_context.append(context)
                    parked.set()
                    if not resume.wait(3):
                        park_timed_out.set()
            return None

        def observe_capture(outcome, context, **options):
            capture_completion(outcome, context, **options)
            if context.command.execution_id == "logical-rollback":
                captured.append((context, outcome))

        def observe_publication(future, outcome):
            set_result(future, outcome)
            if (captured and outcome is captured[0][1] and outcome.get("kind") == "ok"
                    and outcome.get("value") == {"message": "actual handler returned while lifecycle was held"}):
                published.set()

        with patch.object(HandlerContext, "_monitor_budget", observe_monitor), \
             patch.object(runtime_module, "_capture_completion_time", observe_capture), \
             patch.object(runtime_module.Future, "set_result", observe_publication):
            release = None
            try:
                runtime, command, release, calls, driver, results, errors = self.start_gated_completion("logical-rollback", clock,
                    monitor_trace=park_after_monitor_unlock)
                lease = runtime.kernel.get(command.execution_id).lease
                old_wall = clock.value
                context = next(iter(runtime._thread_contexts.values()))
                self.assertTrue(parked.wait(3), "real budget monitor did not reach the gate")
                self.assertIs(parked_context[0], context)
                # The real monitor view predates the witness. Keep it parked
                # until the actual handler outcome has been captured and published.
                try:
                    clock.value = lease.expires_at + 1
                    runtime.kernel.submit(replace(command, execution_id="logical-clock-witness",
                        idempotency_key="logical-clock-witness", correlation_id="logical-clock-witness"))
                finally:
                    clock.value = old_wall
                release.touch()
                self.assertTrue(published.wait(3), "actual successful handler outcome was not published")
                self.assertFalse(park_timed_out.is_set(), "monitor gate elapsed before publication")
                self.assertEqual(len(captured), 1)
                self.assertIs(captured[0][0], context)
            finally:
                actions = (resume.set,) if release is None else (release.touch, resume.set)
                release_test_gates(sys.exc_info()[1], *actions)
        self.assertGreater(runtime.kernel.current_time(), lease.expires_at)
        driver.join(3)
        self.assertFalse(driver.is_alive())
        self.assertEqual([], errors)
        self.assertEqual(1, len(results))
        runtime.recover_completions(timeout_seconds=.5)
        current = runtime.kernel.get(command.execution_id)
        self.assertNotEqual("succeeded", current.state)
        self.assertIsNone(current.result)
        receipts = runtime._settlement_journal.inspect(command.execution_id, timeout_seconds=.5)
        self.assertEqual(1, len(receipts))
        self.assertEqual({"execution_id": command.execution_id, "attempt": lease.attempt,
                          "fence": lease.fence}, receipts[0]["identity"])
        self.assertIsNone(receipts[0]["result"])
        self.assertEqual("pending", receipts[0]["state"])
        self.assertEqual("completion_time_unknown", receipts[0]["deferred"]["kind"])
        raw = receipts[0]["deferred"]["outcome"]
        self.assertEqual("ok", raw["kind"])
        self.assertFalse(raw["completion_time_known"])
        self.assertNotIn("completed_at", raw)
        self.assertEqual({"message": "actual handler returned while lifecycle was held"}, raw["value"])
        self.assertEqual("StaleFenceError: lease has expired",
                         raw["completion_time_error"])
        self.assertNotIn("resolved_result", receipts[0]["evidence"])
        self.assertEqual([command.execution_id], calls.read_text().splitlines())

    def test_logical_watermark_timeout_precedes_gated_handler_return(self):
        clock = Clock()
        worker_done = threading.Event()
        finished_generations = []
        thread_finished = runtime_module.InProcessRuntime._thread_finished

        def observe_worker_done(runtime, authority, generation, **kwargs):
            thread_finished(runtime, authority, generation, **kwargs)
            if generation[0] == "logical-timeout-first":
                finished_generations.append(generation)
                worker_done.set()

        with patch.object(runtime_module.InProcessRuntime, "_thread_finished", observe_worker_done):
            runtime, command, release, calls, driver, results, errors = self.start_gated_completion("logical-timeout-first", clock)
            lease = runtime.kernel.get(command.execution_id).lease
            expected = {"execution_id": command.execution_id, "attempt": lease.attempt, "fence": lease.fence}
            old_wall = clock.value
            context = next(iter(runtime._thread_contexts.values()))
            try:
                with context._budget_lock:
                    try:
                        clock.value = lease.expires_at + 1
                        runtime.kernel.submit(replace(command, execution_id="logical-timeout-witness",
                            idempotency_key="logical-timeout-witness", correlation_id="logical-timeout-witness"))
                    finally:
                        clock.value = old_wall
                self.assertGreater(runtime.kernel.current_time(), lease.expires_at)
                # Keep the handler gated until the supervisor returns the timeout.
                driver.join(3)
                self.assertFalse(driver.is_alive())
                self.assertEqual([], errors)
                self.assertEqual(1, len(results))
                runtime.recover_completions(timeout_seconds=.5)
                current = runtime.kernel.get(command.execution_id)
                self.assertNotEqual("succeeded", current.state)
                self.assertIsNone(current.result)
                receipts = runtime._settlement_journal.inspect(command.execution_id, timeout_seconds=.5)
                self.assertEqual(1, len(receipts))
                self.assertEqual(expected, receipts[0]["identity"])
                self.assertEqual((command.execution_id, lease.attempt, lease.fence),
                                 tuple(receipts[0]["result"][key] for key in ("execution_id", "attempt", "fence")))
                self.assertEqual("timed_out", receipts[0]["result"]["status"])
                self.assertEqual("handler_timeout", receipts[0]["result"]["error"]["code"])
                self.assertEqual("superseded", receipts[0]["state"])
                self.assertEqual([command.execution_id], calls.read_text().splitlines())
            finally:
                release_test_gates(sys.exc_info()[1], release.touch)
            self.assertTrue(worker_done.wait(3), "original handler worker did not finish")
            self.assertTrue(finished_generations)
            self.assertTrue(all(generation == (command.execution_id, lease.attempt, lease.fence)
                                for generation in finished_generations))
            runtime.recover_completions(timeout_seconds=.5)
            after = runtime.kernel.get(command.execution_id)
            self.assertNotEqual("succeeded", after.state)
            self.assertIsNone(after.result)
            later = runtime._settlement_journal.inspect(command.execution_id, timeout_seconds=.5)
            self.assertEqual(1, len(later))
            self.assertEqual(expected, later[0]["identity"])
            self.assertEqual("superseded", later[0]["state"])
            self.assertEqual(receipts[0]["result"], later[0]["result"])
            self.assertEqual([command.execution_id], calls.read_text().splitlines())

    def test_live_serialized_clock_writer_timeout_cannot_authorize_success(self):
        """Real Runtime return retries WAL contention within its work cutoff."""
        clock = Clock()
        captured, attempts = [], []
        capture_started, capture_done = threading.Event(), threading.Event()
        original_capture = runtime_module._capture_completion_time
        boundary = {}

        def capture(outcome, context, **kwargs):
            began = time.monotonic()
            boundary.update(kwargs)
            original_begin = context._kernel._begin_budget_sample
            capture_thread = threading.get_ident()

            def begin(*args, **options):
                observed = threading.get_ident() == capture_thread
                try:
                    return original_begin(*args, **options)
                except Exception as error:
                    if observed and len(attempts) < 128:
                        attempts.append({'timeout': options.get('timeout_seconds'),
                            'sqlite_contention': isinstance(error, sqlite3.OperationalError)
                                and 'locked' in str(error)})
                    raise

            with patch.object(context._kernel, '_begin_budget_sample', side_effect=begin):
                capture_started.set()
                try:
                    return original_capture(outcome, context, **kwargs)
                finally:
                    captured.append((dict(outcome), time.monotonic() - began))
                    capture_done.set()

        with patch.object(runtime_module, '_capture_completion_time', side_effect=capture):
            runtime, command, release, calls, driver, results, errors = self.start_gated_completion(
                'live-serialized-clock-writer', clock)
            lease = runtime.kernel.get(command.execution_id).lease
            with closing(sqlite3.connect(runtime.kernel.db_path, timeout=0)) as writer:
                writer.execute('BEGIN IMMEDIATE')
                try:
                    release.touch()
                    self.assertTrue(capture_started.wait(1), 'actual return capture was not reached')
                    self.assertIs(boundary['serialized'], True)
                    cutoff = boundary['work_deadline']
                    self.assertIsNotNone(cutoff)
                    # Observation allowance does not alter the original work
                    # cutoff. The writer remains held until capture returns.
                    self.assertTrue(capture_done.wait(max(0, cutoff-time.monotonic()) + 1),
                                    'capture did not leave its original work window')
                finally:
                    writer.rollback()
            self.assertEqual(len(captured), 1)
            raw, elapsed = captured[0]
            self.assertTrue(any(x['sqlite_contention'] for x in attempts), attempts)
            self.assertTrue(all(0 < x['timeout'] <= .1 for x in attempts), attempts)
            self.assertFalse(raw['completion_time_known'])
            self.assertNotIn('completed_at', raw)
            old_wall = clock.value
            try:
                clock.value = lease.expires_at + 1
                runtime.submit(replace(command, execution_id='live-serialized-expiry-witness',
                    idempotency_key='live-serialized-expiry-witness',
                    correlation_id='live-serialized-expiry-witness'))
            finally:
                clock.value = old_wall
            self.assertGreater(runtime.kernel.current_time(), lease.expires_at)
            driver.join(3)
        self.assertFalse(driver.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 1)
        reports = runtime.recover_completions(timeout_seconds=.5)
        current = runtime.kernel.get(command.execution_id)
        self.assertEqual(current.state, 'running')
        self.assertIsNone(current.result)
        self.assertEqual((current.attempt, current.fence, current.redelivery_count),
                         (lease.attempt, lease.fence, 0))
        receipts = runtime._settlement_journal.inspect(command.execution_id, timeout_seconds=.5)
        self.assertEqual(len(receipts), 1)
        receipt = receipts[0]
        identity = {'execution_id': lease.execution_id, 'attempt': lease.attempt, 'fence': lease.fence}
        self.assertEqual(receipt['identity'], identity)
        self.assertEqual(receipt['lease'], lease.to_dict())
        self.assertEqual(receipt['state'], 'pending')
        self.assertIsNone(receipt['result'])
        self.assertIsNone(receipt.get('resolved_result'))
        self.assertTrue(any(all(report.get(k) == v for k, v in identity.items())
                            and report.get('state') == 'unknown' for report in reports), reports)
        retained = receipt['deferred']['outcome']
        self.assertEqual(retained['value'], raw['value'])
        self.assertEqual(retained['completion_time_error'], raw['completion_time_error'])
        self.assertFalse(retained['completion_time_known'])
        self.assertNotIn('completed_at', retained)
        self.assertEqual(calls.read_text().splitlines(), [command.execution_id])
        (self.root / 'live-serialized-clock-writer.json').write_text(json.dumps({
            'scope': 'live Runtime serialized completion under WAL writer; not DELETE EXCLUSIVE read blockage',
            'capture_seconds': elapsed, 'options': boundary, 'attempts': attempts, 'raw': raw,
            'receipt': receipt, 'execution': current.to_dict(), 'reports': reports,
        }, indent=2))

    def test_unprotected_clock_storage_timeout_cannot_authorize_expired_success(self):
        """Real WAL contention on legacy capture; not a live adapter timeout."""
        name = "unknown-return-clock"
        clock = Clock()
        runtime = self.open(name, clock=clock)
        calls = self.root / (name + "-calls")
        command = runtime.command("work", execution_id=name, idempotency_key=name,
            correlation_id=name, timeout_seconds=5,
            payload={"call_log": str(calls), "value": 17})
        runtime.submit(command)
        lease = runtime.kernel.claim_and_start("unprotected-clock-owner", execution_id=name)
        envelope = runtime.kernel.prepare_execution_budget(lease)
        context = HandlerContext(command, lease,
            HandlerEffects(runtime.kernel, lease, lambda: True), budget_envelope=envelope,
            service_spec={"_entry_startup_deadline": time.monotonic() + 2})
        self.addCleanup(context.close)
        outcome = runtime_module.invoke_handler(settlement_success, command, context)
        self.assertEqual("ok", outcome["kind"])
        # A factual reader acquires BEGIN IMMEDIATE even in WAL mode.
        # Roll back the external lock; never alter SDK rows or protection.
        with closing(sqlite3.connect(runtime.kernel.db_path, timeout=0)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            try:
                began = time.monotonic()
                runtime_module._capture_completion_time(outcome, context)
                elapsed = time.monotonic() - began
                self.assertLess(elapsed, .25)
                self.assertFalse(outcome["completion_time_known"])
                self.assertEqual("OperationalError: database is locked", outcome["completion_time_error"])
            finally:
                writer.rollback()
        context._drain_completion_readers(time.monotonic() + 1)
        proof = outcome["completion_clock_proof"]
        self.assertEqual(lease.to_dict(), proof["lease"])
        self.assertEqual(.1, proof["timeout_seconds"])
        self.assertNotIn("completed_at", outcome)
        original = runtime._settlement_journal.record(lease,
            {"kind": "completion_time_unknown", "outcome": outcome},
            evidence={"budget_envelope": outcome["budget_envelope"]})
        original_wall = clock.value
        clock.value = lease.expires_at + 1
        try:
            runtime.submit(replace(command, execution_id="unknown-clock-witness",
                idempotency_key="unknown-clock-witness", correlation_id="unknown-clock-witness"))
        finally:
            clock.value = original_wall
        self.assertGreater(runtime.kernel.current_time(), lease.expires_at)
        reports = runtime.recover_completions(timeout_seconds=.5)
        self.assertTrue(any(item.get("state") == "unknown" and
            item.get("error") == "original completion authority is unconfirmed"
            for item in reports), reports)
        current = runtime.kernel.get(name)
        self.assertEqual("running", current.state)
        self.assertEqual((lease.attempt, lease.fence), (current.attempt, current.fence))
        self.assertIsNone(current.result)
        records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
        self.assertEqual(1, len(records))
        retained = records[0]
        self.assertEqual("pending", retained["state"])
        self.assertIsNone(retained["result"])
        self.assertEqual(original["deferred"], retained["deferred"])
        self.assertEqual(original["evidence"]["budget_envelope"], retained["evidence"]["budget_envelope"])
        self.assertNotIn("resolved_result", retained["evidence"])
        self.assertEqual([name], calls.read_text().splitlines())
        (self.root / "storage-timeout-unknown.json").write_text(json.dumps({
            "capture_seconds": elapsed, "original_receipt": original,
            "retained_receipt": retained, "reports": reports,
            "execution": current.to_dict(), "business_invocations": calls.read_text().splitlines(),
            "scope": "unprotected legacy capture; not live serialized adapter timeout",
        }, indent=2))

    def test_cancel_wins_and_archives_original_outcome(self):
        name = "cancel-wins"
        runtime, calls, original, receipt, cancelled = self.cancelled_retained_outcome(name)
        maintenance = self.cancellation_maintenance(name)
        self.archive_cancelled_within_maintenance(runtime, name, maintenance)
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled)

    def test_cancel_archive_writer_contention_retains_both_errors(self):
        name = "cancel-archive-writer"
        runtime, calls, original, receipt, cancelled = self.cancelled_retained_outcome(name)
        journal = runtime._settlement_journal
        settle = journal.settle
        archive_errors, rejections = [], []
        writer = sqlite3.connect(journal.path, timeout=0)
        self.addCleanup(writer.close)
        self.addCleanup(writer.rollback)

        def blocked_archive(record, state, evidence, **kwargs):
            self.assertEqual("superseded", state)
            self.assertLessEqual(kwargs["timeout_seconds"], .1)
            rejections.append(evidence["error"])
            writer.execute("BEGIN IMMEDIATE")
            try:
                return settle(record, state, evidence, **kwargs)
            except BaseException as error:
                archive_errors.append(error)
                raise

        maintenance = self.cancellation_maintenance(name)
        with patch.object(journal, "settle", side_effect=blocked_archive):
            reports = self.recover_cancellation_once(runtime, maintenance)
        writer.rollback()
        self.assertEqual(1, len(archive_errors))
        self.assertIsInstance(archive_errors[0].__cause__, sqlite3.OperationalError)
        code = getattr(archive_errors[0].__cause__, "sqlite_errorcode", None)
        if code is not None:
            self.assertIn(code & 255, {5, 6})
        self.assertEqual(1, len(reports))
        self.assertEqual("pending", reports[0]["state"])
        self.assertEqual(rejections[0], reports[0]["error"])
        self.assertTrue(reports[0]["error"].startswith("InvalidStateTransitionError:"), reports)
        self.assertEqual(f"{type(archive_errors[0]).__name__}: {archive_errors[0]}",
                         reports[0]["archive_error"])
        self.assertEqual("SettlementBusyError: database is locked", reports[0]["archive_error"])
        self.assertEqual(receipt, journal.inspect(name, timeout_seconds=.1)[0])
        self.archive_cancelled_within_maintenance(runtime, name, maintenance)
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled)

    def test_cancel_archive_precommit_expiry_rolls_back_real_body(self):
        # Settlement imports the participation class directly. Use the same
        # traced physical connection class installed by StorageEvidence; the
        # wrapper and its real maintenance participation remain in the MRO.
        from dispatcher_sdk import storage_connection
        traced_connection = patch.object(settlement_module, "_ParticipatingConnection",
                                         storage_connection._ParticipatingConnection)
        traced_connection.start()
        self.addCleanup(traced_connection.stop)
        name = "cancel-archive-precommit"
        runtime, calls, original, receipt, cancelled = self.cancelled_retained_outcome(name)
        journal = runtime._settlement_journal
        connection_context = journal._connection
        body_work = []

        @contextmanager
        def late_precommit(timeout_seconds, **kwargs):
            with connection_context(timeout_seconds, **kwargs) as connection:
                yield connection
                if kwargs.get("write"):
                    # The production UPDATE has run, but its durable receipt
                    # still depends on the production deadline check and COMMIT.
                    row = connection.execute(
                        "SELECT state,revision FROM settlement_records WHERE execution_id=?",
                        (name,)).fetchone()
                    if row is None or row['state'] != 'superseded':
                        return
                    body_work.append({"connection": connection.evidence_id,
                        "state": row["state"], "revision": row["revision"],
                        "in_transaction": connection.in_transaction,
                        "timeout_seconds": timeout_seconds})
                    time.sleep(timeout_seconds + .02)

        maintenance = self.cancellation_maintenance(name)
        maintenance["precommit_body"] = body_work
        with patch.object(journal, "_connection", side_effect=late_precommit):
            reports = self.recover_cancellation_once(runtime, maintenance)
        self.assertEqual(1, len(body_work))
        self.assertEqual("superseded", body_work[0]["state"])
        self.assertEqual(receipt["revision"] + 1, body_work[0]["revision"])
        self.assertTrue(body_work[0]["in_transaction"])
        self.assertLessEqual(body_work[0]["timeout_seconds"], maintenance['timeout_seconds'])
        self.assertEqual(1, len(reports))
        self.assertEqual("pending", reports[0]["state"])
        self.assertTrue(reports[0]["error"].startswith("InvalidStateTransitionError:"), reports)
        self.assertEqual("SettlementBusyError: settlement journal operation budget elapsed",
                         reports[0]["archive_error"])
        with self.storage_evidence._lock:
            operations = [dict(event) for event in self.storage_evidence.events
                          if event["connection"] == body_work[0]["connection"]]
        self.assertTrue(any(event.get("sql", "").startswith("UPDATE settlement_records ")
                            for event in operations), operations)
        self.assertFalse(any(event["operation"] == "commit" for event in operations), operations)
        self.assertTrue(any(event["operation"] == "close" for event in operations), operations)
        self.assertEqual(receipt, journal.inspect(name, timeout_seconds=.1)[0])
        self.archive_cancelled_within_maintenance(runtime, name, maintenance)
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled)

    def test_cancel_archive_permanent_sqlite_error_preserves_rejection_cause(self):
        name = "cancel-archive-permanent"
        runtime, calls, original, receipt, cancelled = self.cancelled_retained_outcome(name)
        journal = runtime._settlement_journal
        connection_context = journal._connection

        class RejectArchiveUpdate:
            def __init__(self, connection):
                self.connection = connection
            def __getattr__(self, name):
                return getattr(self.connection, name)
            def execute(self, sql, *args, **kwargs):
                if sql.startswith("UPDATE settlement_records "):
                    # Raise an actual permanent SQLite error at the archive
                    # statement without installing a trigger on SDK tables.
                    return self.connection.execute("SELECT abs(-9223372036854775808)")
                return self.connection.execute(sql, *args, **kwargs)

        @contextmanager
        def reject_archive_update(timeout_seconds, **kwargs):
            with connection_context(timeout_seconds, **kwargs) as connection:
                yield RejectArchiveUpdate(connection) if kwargs.get("write") else connection

        maintenance = self.cancellation_maintenance(name)
        with patch.object(journal, "_connection", side_effect=reject_archive_update):
            with self.assertRaises(sqlite3.OperationalError) as caught:
                self.recover_cancellation_once(runtime, maintenance)
        self.assertEqual("integer overflow", str(caught.exception))
        code = getattr(caught.exception, "sqlite_errorcode", None)
        if code is not None:
            self.assertEqual(sqlite3.SQLITE_ERROR, code)
        self.assertIsInstance(caught.exception.__cause__, InvalidStateTransitionError)
        self.assertIn("'cancelled' -> 'succeeded'", str(caught.exception.__cause__))
        self.assertEqual(receipt, journal.inspect(name, timeout_seconds=.1)[0])
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled,
                                      state=receipt["state"])
        self.archive_cancelled_within_maintenance(runtime, name, maintenance)
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled)

    def test_cancel_archive_trigger_error_preserves_rejection_cause(self):
        name = "cancel-archive-trigger-error"
        runtime, calls, original, receipt, cancelled = self.cancelled_retained_outcome(name)
        journal = runtime._settlement_journal
        connection_context = journal._connection

        # This fixture database is wholly test-owned: no SDK schema, rows,
        # authorizer or journal configuration is changed.
        trigger_db = sqlite3.connect(':memory:')
        self.addCleanup(trigger_db.close)
        trigger_db.execute('CREATE TABLE fixture_value (value INTEGER)')
        trigger_db.execute('INSERT INTO fixture_value VALUES (0)')
        trigger_db.execute("CREATE TRIGGER fixture_rejection BEFORE UPDATE ON fixture_value "
                           "BEGIN SELECT RAISE(ABORT, 'archive write rejected'); END")
        rejected = []

        class RejectArchiveUpdate:
            def __init__(self, connection):
                self.connection = connection
            def __getattr__(self, name):
                return getattr(self.connection, name)
            def execute(self, sql, *args, **kwargs):
                if sql.startswith("UPDATE settlement_records "):
                    # Preserve SQLite's actual exception object and extended
                    # error code at the archive boundary; do not run the SDK UPDATE.
                    try:
                        return trigger_db.execute('UPDATE fixture_value SET value=1')
                    except sqlite3.IntegrityError as error:
                        rejected.append(error)
                        raise
                return self.connection.execute(sql, *args, **kwargs)

        @contextmanager
        def reject_archive_update(timeout_seconds, **kwargs):
            with connection_context(timeout_seconds, **kwargs) as connection:
                yield RejectArchiveUpdate(connection) if kwargs.get("write") else connection

        maintenance = self.cancellation_maintenance(name)
        with patch.object(journal, "_connection", side_effect=reject_archive_update):
            with self.assertRaises(sqlite3.IntegrityError) as caught:
                while time.monotonic() < maintenance["deadline"]:
                    reports = self.recover_cancellation_once(runtime, maintenance)
                    # A write allowance can expire before SQLite reaches the
                    # trigger. Retry that refusal within the original window.
                    self.assertFalse(rejected, reports)
                    self.assertEqual(1, len(reports), reports)
                    report = reports[0]
                    self.assertTrue(report["error"].startswith("InvalidStateTransitionError:"), report)
                    self.assertEqual({
                        **receipt["identity"], "state": "pending", "error": report["error"],
                        "archive_error": "SettlementBusyError: settlement journal operation budget elapsed",
                    }, report)
                self.fail(f"archive trigger was not reached within the original window: {maintenance!r}")
        self.assertEqual("archive write rejected", str(caught.exception))
        self.assertEqual(len(rejected), 1)
        self.assertIs(caught.exception, rejected[0])
        code = getattr(caught.exception, "sqlite_errorcode", None)
        if code is not None:
            self.assertEqual(1811, code)  # SQLITE_CONSTRAINT_TRIGGER
        self.assertIsInstance(caught.exception.__cause__, InvalidStateTransitionError)
        self.assertIn("'cancelled' -> 'succeeded'", str(caught.exception.__cause__))
        self.assertEqual(receipt, journal.inspect(name, timeout_seconds=.1)[0])
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled,
                                      state=receipt["state"])
        self.archive_cancelled_within_maintenance(runtime, name, maintenance)
        self.assert_cancelled_original(runtime, name, calls, original, receipt, cancelled)

    def test_reap_wins_and_archives_original_outcome(self):
        clock = Clock()
        runtime, writer, calls, original, receipt = self.run_with_result_writer_locked(
            "reap-wins", clock=clock)
        self.stop_maintenance(runtime)
        clock.value = receipt["lease"]["expires_at"] + 1
        writer.rollback()
        # An independent Kernel controller can win before Runtime's recovery.
        # Runtime.reap deliberately tries completion recovery first.
        runtime.kernel.reap()
        reaped = runtime.kernel.get("reap-wins")
        self.assertIn(reaped.state, {"timed_out", "dead", "failed"})
        self.assertIsNotNone(reaped.result)
        runtime.recover_completions(timeout_seconds=.5)
        after = runtime.kernel.get("reap-wins")
        self.assertEqual(after.to_dict(), reaped.to_dict())
        self.assertNotEqual(after.result.result_id, original["result_id"])
        self.assertEqual(len(calls.read_text().splitlines()), 1)
        self.assert_retained(runtime, "reap-wins", original, "superseded")

    def test_new_attempt_wins_without_accepting_previous_success(self):
        clock = Clock()
        runtime, writer, calls, original, receipt = self.run_with_result_writer_locked(
            "new-attempt", clock=clock,
            retry_policy=RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                                     max_backoff_seconds=0, retry_timeouts=True))
        self.stop_maintenance(runtime)
        clock.value = receipt["lease"]["expires_at"] + 1
        writer.rollback()
        runtime.kernel.reap()
        runtime._retry_diagnostic_notes(time.monotonic() + 1, wait_for_writer=True)
        lease = runtime.kernel.claim_and_start("independent-worker", execution_id="new-attempt")
        self.assertIsNotNone(lease)
        winner = runtime.kernel.get("new-attempt")
        self.assertEqual(winner.attempt, 2)
        self.assertGreater(winner.fence, receipt["identity"]["fence"])
        runtime.recover_completions(timeout_seconds=.5)
        after = runtime.kernel.get("new-attempt")
        self.assertEqual(after.to_dict(), winner.to_dict())
        self.assertIsNone(after.result)
        self.assertEqual(len(calls.read_text().splitlines()), 1)
        self.assert_retained(runtime, "new-attempt", original, "superseded")


if __name__ == "__main__":
    unittest.main()
