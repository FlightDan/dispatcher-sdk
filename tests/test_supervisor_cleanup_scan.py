import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, RetryPolicy
from dispatcher_sdk.execution_kernel.contracts import ExecutionLease
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal


class SupervisorCleanupScanTests(unittest.TestCase):
    def _inspect_pending_record(self, runtime, execution_id):
        inspect_timeout = 5 if os.name == 'nt' else 1
        records = runtime._settlement_journal.inspect(execution_id, timeout_seconds=inspect_timeout)
        if not records:
            runtime._persist_pending_settlements(time.monotonic() + inspect_timeout, limit=10)
            records = runtime._settlement_journal.inspect(execution_id, timeout_seconds=inspect_timeout)
        self.assertTrue(records, f'expected settlement journal record for {execution_id!r}')
        return records[0]

    def test_native_admission_timeout_reports_not_invoked_on_both_platforms(self):
        from dispatcher_sdk.execution_kernel import _process_runtime, _windows_runtime
        for invoke in (_process_runtime.invoke_process_handler, _windows_runtime.invoke_windows_handler):
            with self.subTest(invoke=invoke.__name__):
                phases = []
                with patch.object(_process_runtime._BudgetTracker, 'bound', return_value=time.monotonic() - 1):
                    outcome = invoke(db_path='kernel.db', handler=cleanup_handler, command=None,
                                     lease=None, now=time.time, start_timeout=1,
                                     on_phase=lambda phase, details: phases.append((phase, details)))
                self.assertEqual(outcome['kind'], 'timeout')
                self.assertIn(('supervisor_not_invoked', {'source': 'runtime_pre_spawn'}), phases)

    def test_registration_commit_then_raise_resolves_exact_obligation(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'work': cleanup_handler}, isolation_mode='process')
            try:
                command = runtime.command('work', execution_id='uncertain', idempotency_key='uncertain',
                                          correlation_id='uncertain', timeout_seconds=10, payload={})
                runtime.submit(command)
                register = runtime.kernel.register_supervisor_obligation
                def commit_then_raise(*args, **kwargs):
                    register(*args, **kwargs)
                    raise OSError('lost acknowledgement')
                with patch.object(runtime.kernel, 'register_supervisor_obligation', side_effect=commit_then_raise), \
                     patch.object(runtime_module, 'invoke_process_handler') as invoke:
                    result = runtime.run_once(execution_id='uncertain')
                invoke.assert_not_called()
                obligation = runtime.kernel.inspect_supervisor_obligations('uncertain')['obligations'][0]
                self.assertEqual(obligation['resolution']['source'], 'sdk_supervisor_not_invoked')
                self.assertEqual(obligation['resolution']['result_id'], result.result.result_id)
            finally:
                runtime.close()

    def test_native_early_timeout_replays_after_budget_capture_is_finished(self):
        from dispatcher_sdk.execution_kernel import _process_runtime, _windows_runtime
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'work': cleanup_handler}, isolation_mode='process')
            try:
                command = runtime.command('work', execution_id='replay', idempotency_key='replay',
                                          correlation_id='replay', timeout_seconds=10, payload={})
                runtime.submit(command)
                invoke = (_windows_runtime.invoke_windows_handler if os.name == 'nt'
                          else runtime_module.invoke_process_handler)
                tokens = []
                def native_with_pending_capture(**kwargs):
                    token = runtime.kernel._begin_budget_sample('replay', timeout_seconds=5 if os.name == 'nt' else 1)
                    tokens.append((token, kwargs['budget_envelope']))
                    def fail_capture(capture, envelope, **options):
                        return envelope, {'state': 'unknown', 'token': token,
                                          'captured_envelope': envelope.to_dict(), 'error': {'cause': 'busy'}}
                    with patch.object(_process_runtime._BudgetTracker, 'bound', return_value=time.monotonic() - 1), \
                         patch.object(_process_runtime, '_finish_budget_capture', side_effect=fail_capture), \
                         patch.object(_windows_runtime, '_finish_budget_capture', side_effect=fail_capture):
                        return invoke(**kwargs)
                with patch.object(runtime_module, 'invoke_process_handler', side_effect=native_with_pending_capture), \
                     patch('dispatcher_sdk.execution_kernel._windows_runtime.invoke_windows_handler', side_effect=native_with_pending_capture), \
                     patch.object(runtime, '_finish_received_budget_checkpoints', side_effect=TimeoutError('busy')) as finish:
                    runtime.run_once(execution_id='replay')
                    record = self._inspect_pending_record(runtime, 'replay')
                    self.assertEqual(record['evidence']['supervisor_not_invoked']['process_creation'], 'not_invoked')
                    self.assertTrue(runtime._received_budget_checkpoints(record['evidence']))
                    finish.assert_called()
                    self.assertEqual(runtime.kernel.inspect_supervisor_obligations('replay')['obligations'][0]['state'], 'unresolved')
                deadline = time.monotonic() + (8 if os.name == 'nt' else 2)
                obligation = runtime.kernel.inspect_supervisor_obligations('replay')['obligations'][0]
                while obligation['resolution'] is None and time.monotonic() < deadline:
                    runtime.recover_completions(
                        timeout_seconds=5 if os.name == 'nt' else 2, max_record_bytes=256 * 1024 + 1)
                    obligation = runtime.kernel.inspect_supervisor_obligations('replay')['obligations'][0]
                    if obligation['resolution'] is None:
                        time.sleep(.02)
                self.assertIsNotNone(obligation['resolution'])
                self.assertEqual(obligation['resolution']['source'], 'sdk_supervisor_not_invoked')
            finally:
                runtime.close()

    def test_unknown_completion_time_retains_pre_spawn_evidence_without_retry_authority(self):
        from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'work': cleanup_handler}, isolation_mode='process')
            try:
                command = runtime.command('work', execution_id='clock', idempotency_key='clock',
                                          correlation_id='clock', timeout_seconds=10, payload={},
                                          retry_policy=RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                                                                   backoff_multiplier=1, max_backoff_seconds=0,
                                                                   retry_timeouts=True))
                runtime.submit(command)
                retained = []
                def unknown_completion(**kwargs):
                    lease, envelope = kwargs['lease'], kwargs['budget_envelope']
                    context = HandlerContext(command, lease, HandlerEffects(runtime.kernel, lease, lambda: True),
                                             budget_envelope=envelope)
                    token = runtime.kernel._begin_budget_sample('clock', timeout_seconds=5 if os.name == 'nt' else 1)
                    outcome = {'kind': 'error', 'code': 'admission', 'message': 'not started',
                               'retryable': True, 'effect_ids': [], 'details': {},
                               'budget_envelope': envelope.to_dict()}
                    _capture_completion_time(outcome, context)
                    context._drain_completion_readers(time.monotonic() + (5 if os.name == 'nt' else 1))
                    context.close()
                    self.assertFalse(outcome['completion_time_known'])
                    kwargs['on_phase']('supervisor_not_invoked', {'source': 'runtime_pre_spawn'})
                    retained.append((token, envelope))
                    return outcome
                with patch.object(runtime_module, 'invoke_process_handler', side_effect=unknown_completion), \
                     patch('dispatcher_sdk.execution_kernel._windows_runtime.invoke_windows_handler', side_effect=unknown_completion):
                    runtime.run_once(execution_id='clock')
                record = self._inspect_pending_record(runtime, 'clock')
                self.assertEqual(record['evidence']['supervisor_not_invoked']['process_creation'], 'not_invoked')
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations('clock')['obligations'][0]['state'], 'unresolved')
                runtime.kernel._finish_budget_sample(
                    retained[0][0], 'clock', retained[0][1], timeout_seconds=5 if os.name == 'nt' else 1)
                # A captured budget sample and a journal pre-spawn observation
                # cannot authenticate the unknown original completion time.
                reports = runtime.recover_completions(
                    timeout_seconds=5 if os.name == 'nt' else 2, max_record_bytes=256 * 1024 + 1)
                self.assertTrue(any(report.get('state') == 'unknown' and
                                    report.get('error') == 'original completion authority is unconfirmed'
                                    for report in reports), reports)
                current = runtime.kernel.get('clock')
                self.assertEqual(current.state, 'running')
                self.assertEqual((current.attempt, current.fence),
                                 (record['identity']['attempt'], record['identity']['fence']))
                pending = runtime._settlement_journal.inspect('clock', timeout_seconds=5 if os.name == 'nt' else 1)[0]
                self.assertEqual(pending['state'], 'pending')
                self.assertEqual(pending['evidence']['supervisor_not_invoked'],
                                 record['evidence']['supervisor_not_invoked'])
                self.assertNotIn('resolved_result', pending['evidence'])
                obligation = runtime.kernel.inspect_supervisor_obligations('clock')['obligations'][0]
                self.assertEqual(obligation['state'], 'unresolved')
            finally:
                runtime.close()

    def test_known_pre_spawn_retry_reconciles_lost_journal_ack_before_later_claim(self):
        from dispatcher_sdk.execution_kernel import _process_runtime
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'work': cleanup_handler}, isolation_mode='process')
            try:
                command = runtime.command('work', execution_id='known', idempotency_key='known',
                    correlation_id='known', timeout_seconds=10, payload={},
                    retry_policy=RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                        backoff_multiplier=1, max_backoff_seconds=0, retry_timeouts=True))
                runtime.submit(command)
                settle = runtime._settlement_journal.settle
                lost = []
                def lose_ack(record, state, evidence, **kwargs):
                    if state == 'recorded':
                        lost.append(record['identity'])
                        raise TimeoutError('journal acknowledgement lost after Kernel commit')
                    return settle(record, state, evidence, **kwargs)
                with patch.object(_process_runtime._BudgetTracker, 'bound', return_value=time.monotonic() - 1), \
                     patch.object(runtime._settlement_journal, 'settle', side_effect=lose_ack):
                    runtime.run_once(execution_id='known')
                self.assertTrue(lost)
                self.assertEqual(runtime.kernel.get('known').state, 'queued')
                pending = self._inspect_pending_record(runtime, 'known')
                self.assertEqual(pending['state'], 'pending')
                self.assertEqual(lost[0], pending['identity'])
                self.assertIsNone(pending['deferred'])
                result_id = pending['result']['result_id']
                reports = runtime.recover_completions(
                    timeout_seconds=5 if os.name == 'nt' else 2, max_record_bytes=256 * 1024 + 1)
                recorded = runtime._settlement_journal.inspect('known', timeout_seconds=5 if os.name == 'nt' else 1)[0]
                self.assertEqual(recorded['state'], 'recorded', reports)
                self.assertEqual(recorded['evidence']['result_id'], result_id)
                obligation = runtime.kernel.inspect_supervisor_obligations('known')['obligations'][0]
                self.assertEqual(obligation['resolution']['source'], 'sdk_supervisor_not_invoked')
                self.assertEqual(obligation['resolution']['result_id'], result_id)
                retry = None
                claim_deadline = time.monotonic() + (5 if os.name == 'nt' else 2)
                while retry is None and time.monotonic() < claim_deadline:
                    retry = runtime.kernel.claim_and_start('retry-owner', execution_id='known')
                    if retry is None:
                        time.sleep(.01)
                self.assertIsNotNone(retry)
                self.assertGreater(retry.attempt, pending['identity']['attempt'])
                runtime.recover_completions(
                    timeout_seconds=5 if os.name == 'nt' else 1, max_record_bytes=256 * 1024 + 1)
                self.assertEqual(
                    runtime._settlement_journal.inspect('known', timeout_seconds=5 if os.name == 'nt' else 1)[0]['evidence']['result_id'],
                    result_id,
                )
                current = runtime.kernel.get('known')
                self.assertEqual((current.state, current.attempt, current.fence),
                                 ('running', retry.attempt, retry.fence))
            finally:
                runtime.close()

    def test_post_registration_timeout_resolves_exact_obligation_without_spawn(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / "kernel.db", {"work": cleanup_handler}, isolation_mode="process")
            try:
                command = runtime.command("work", execution_id="timeout", idempotency_key="timeout",
                                          correlation_id="timeout", timeout_seconds=10, payload={})
                runtime.submit(command)
                prepare = runtime._prepare_handler_admission
                register = runtime.kernel.register_supervisor_obligation
                def short_admission(lease):
                    budget, error, _ = prepare(lease)
                    return budget, error, time.monotonic() + .5
                def slow_registration(*args, **kwargs):
                    result = register(*args, **kwargs)
                    time.sleep(.55)
                    return result
                with patch.object(runtime, "_prepare_handler_admission", side_effect=short_admission), \
                     patch.object(runtime.kernel, "register_supervisor_obligation", side_effect=slow_registration), \
                     patch.object(runtime_module, "invoke_process_handler") as invoke:
                    result = runtime.run_once(execution_id="timeout")
                invoke.assert_not_called()
                obligation = runtime.kernel.inspect_supervisor_obligations("timeout")["obligations"][0]
                self.assertEqual(obligation["state"], "resolved")
                self.assertEqual(obligation["resolution"]["source"], "sdk_supervisor_not_invoked")
                self.assertEqual(obligation["resolution"]["result_id"], result.result.result_id)
                self.assertEqual((obligation["attempt"], obligation["fence"]),
                                 (result.result.attempt, result.result.fence))
            finally:
                runtime.close()

    def test_ambiguous_spawn_failure_keeps_obligation_unresolved(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / "kernel.db", {"work": cleanup_handler}, isolation_mode="process")
            try:
                command = runtime.command("work", execution_id="ambiguous", idempotency_key="ambiguous",
                                          correlation_id="ambiguous", timeout_seconds=10, payload={})
                runtime.submit(command)
                with patch.object(runtime_module, "invoke_process_handler", side_effect=OSError("ambiguous")), \
                     patch("dispatcher_sdk.execution_kernel._windows_runtime.invoke_windows_handler", side_effect=OSError("ambiguous")):
                    with self.assertRaises(OSError):
                        runtime.run_once(execution_id="ambiguous")
                obligation = runtime.kernel.inspect_supervisor_obligations("ambiguous")["obligations"][0]
                self.assertEqual(obligation["state"], "unresolved")
            finally:
                runtime.close()

    def test_reopen_pages_exact_attempts_and_unknown(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "settlement.db"
            kernel = Path(root) / "kernel.db"
            t = 5 if os.name == "nt" else 1
            journal = SettlementJournal(path, source_id="store", kernel_path=kernel, timeout_seconds=t)
            first = {"execution_id": "exec", "attempt": 1, "fence": 2}
            second = {"execution_id": "exec", "attempt": 2, "fence": 3}
            journal.note(first, "supervisor_registered", {}, timeout_seconds=t)
            journal.note(second, "supervisor_spawn_intent", {}, timeout_seconds=t)
            journal.note(first, "process_cleanup", {"state": "confirmed", "source": "runtime_supervisor_reaped"}, timeout_seconds=t)
            journal = SettlementJournal.open_readonly(path, source_id="store", kernel_path=kernel, timeout_seconds=t)
            page = journal.scan_supervisor_cleanup(limit=1, timeout_seconds=t)
            self.assertTrue(page["has_more"])
            self.assertEqual(page["registrations"][0]["cleanup"], "confirmed")
            page = journal.scan_supervisor_cleanup(after=page["cursor"], limit=1, timeout_seconds=t)
            self.assertEqual(page["registrations"][0]["identity"], second)
            self.assertEqual(page["registrations"][0]["phase"], "supervisor_spawn_intent")
            self.assertEqual(page["registrations"][0]["cleanup"], "unknown")
            self.assertEqual(page["registrations"][0]["handler_entry"], "unknown")
            self.assertEqual(page["registrations"][0]["outcome"], "unknown")

    def test_restart_discovery_only_reports_exact_durable_entry_and_outcome(self):
        with tempfile.TemporaryDirectory() as root:
            path, kernel = Path(root) / "settlement.db", Path(root) / "kernel.db"
            t = 5 if os.name == "nt" else 1
            journal = SettlementJournal(path, source_id="store", kernel_path=kernel, timeout_seconds=t)
            identity = {"execution_id": "exec", "attempt": 1, "fence": 2}
            other = {"execution_id": "exec", "attempt": 2, "fence": 3}
            journal.note(identity, "supervisor_spawn_intent", {}, timeout_seconds=t)
            journal.note(other, "handler_entered", {}, timeout_seconds=t)
            first = SettlementJournal.open_readonly(path, source_id="store", kernel_path=kernel, timeout_seconds=t)
            entry = first.scan_supervisor_cleanup(timeout_seconds=t)["registrations"][0]
            self.assertEqual((entry["handler_entry"], entry["outcome"]), ("unknown", "unknown"))
            journal.note(identity, "handler_entered", {}, timeout_seconds=t)
            lease = ExecutionLease("exec", "lease", "owner", 2, 1, 9999999999, 1)
            journal.record(lease, {"kind": "deferred", "outcome": {"kind": "error"}}, timeout_seconds=t)
            entry = first.scan_supervisor_cleanup(timeout_seconds=t)["registrations"][0]
            self.assertEqual((entry["handler_entry"], entry["outcome"], entry["cleanup"]),
                             ("observed", "durable", "unknown"))

    def test_real_process_records_intent_before_registration(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / "kernel.db", {"work": cleanup_handler}, isolation_mode="process")
            try:
                command = runtime.command("work", execution_id="process", idempotency_key="process",
                                          correlation_id="process", timeout_seconds=10, payload={})
                runtime.submit(command)
                runtime.run_once(execution_id="process")
                journal = runtime._settlement_journal
                t = 5 if os.name == "nt" else 1
                notes = journal.inspect_notes("process", timeout_seconds=t)["notes"]
                phases = [note["phase"] for note in notes]
                self.assertLess(phases.index("supervisor_spawn_intent"), phases.index("supervisor_registered"))
                intent = next(note for note in notes if note["phase"] == "supervisor_spawn_intent")
                self.assertGreater(intent["identity"]["attempt"], 0)
                self.assertGreater(intent["identity"]["fence"], 0)
                entry = next(item for item in journal.scan_supervisor_cleanup(timeout_seconds=t)["registrations"]
                             if item["identity"] == intent["identity"])
                self.assertEqual(entry["worker_tree_cleanup"], "confirmed")
            finally:
                runtime.close()

    def test_failed_intent_does_not_spawn(self):
        runtime = object.__new__(runtime_module.Runtime)
        runtime._prepare_handler_admission = lambda lease: (None, None, time.monotonic() + 1)
        runtime._diagnostic_note = lambda *args, **kwargs: False
        runtime._settlement_journal = object()
        runtime.require_durable_cleanup_intent = True
        lease = type("Lease", (), {"execution_id": "exec", "attempt": 1, "fence": 2})()
        with patch.object(runtime_module, "invoke_process_handler") as invoke:
            outcome = runtime._invoke_process(None, None, lease)
        invoke.assert_not_called()
        self.assertEqual(outcome["code"], "cleanup_obligation_unavailable")
        runtime._settlement_journal = None
        with patch.object(runtime_module, "invoke_process_handler") as invoke:
            outcome = runtime._invoke_process(None, None, lease)
        invoke.assert_not_called()
        self.assertEqual(outcome["code"], "cleanup_obligation_unavailable")

    def test_failed_kernel_obligation_never_spawns_in_strict_mode(self):
        runtime = object.__new__(runtime_module.Runtime)
        runtime._prepare_handler_admission = lambda lease: (None, None, time.monotonic() + 1)
        notes = []
        runtime._diagnostic_note = lambda lease, phase, evidence, **kwargs: notes.append((phase, evidence)) or True
        runtime._settlement_journal = object()
        runtime.require_durable_cleanup_intent = True
        runtime.kernel = type('Kernel', (), {'register_supervisor_obligation':
            lambda self, lease, **kwargs: (_ for _ in ()).throw(OSError('uncertain commit'))})()
        lease = ExecutionLease('exec', 'lease', 'owner', 2, 1, 9999999999, 1)
        with patch.object(runtime_module, 'invoke_process_handler') as invoke:
            outcome = runtime._invoke_process(None, None, lease)
        invoke.assert_not_called()
        self.assertEqual(outcome['code'], 'cleanup_obligation_unavailable')
        self.assertEqual([phase for phase, _ in notes],
                         ['supervisor_spawn_intent', 'supervisor_obligation_registration_failed'])
        self.assertEqual(notes[-1][1]['registration'], 'unknown')

    def test_default_strict_failure_cannot_fall_back_to_process_launch(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / "kernel.db", {"work": cleanup_handler}, isolation_mode="process")
            try:
                self.assertTrue(runtime.require_durable_cleanup_intent)
                command = runtime.command("work", execution_id="blocked", idempotency_key="blocked",
                                          correlation_id="blocked", timeout_seconds=10, payload={})
                runtime.submit(command)
                original = runtime._diagnostic_note
                def fail_intent(identity, phase, evidence, **kwargs):
                    return False if phase == "supervisor_spawn_intent" else original(identity, phase, evidence, **kwargs)
                with patch.object(runtime, "_diagnostic_note", side_effect=fail_intent), \
                        patch.object(runtime_module, "invoke_process_handler") as invoke:
                    runtime.run_once(execution_id="blocked")
                invoke.assert_not_called()
            finally:
                runtime.close()


def cleanup_handler(payload, context):
    return {"ok": True}
