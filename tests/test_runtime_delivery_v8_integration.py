import contextlib
import tempfile
import json
import os
import sqlite3
import time
import traceback
import unittest
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, SQLiteKernel
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal, SettlementIntentActivation
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError
from dispatcher_sdk.execution_kernel.context import HandlerEffects
from dispatcher_sdk.execution_kernel.errors import HandlerExecutionError
from dispatcher_sdk.execution_kernel._process_runtime import _invoke_handler
import dispatcher_sdk.execution_kernel.runtime as runtime_module
from tests._acceptance_evidence import retained_directory


class RuntimeDeliveryV8IntegrationTests(unittest.TestCase):
    def test_failure_callback_interrupt_is_propagated(self):
        context = SimpleNamespace(_enter_handler=lambda: None, effects=SimpleNamespace(effect_ids=[]))
        command = SimpleNamespace(payload={})
        def handler(payload, context):
            raise ValueError('original')
        def interrupted(error):
            raise KeyboardInterrupt('interrupted')
        with self.assertRaisesRegex(KeyboardInterrupt, 'interrupted'):
            _invoke_handler(handler, command, context, on_failed=interrupted)

    def test_interrupted_failure_collection_retains_non_authorizing_capture(self):
        state = {}
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('original failure')
        handler.__execution_kernel_revision__ = 'v8-interrupted-failure-evidence-v1'
        original = HandlerEffects.effect_ids.fget
        def interrupted(effects):
            if threading.current_thread() is state.get('worker'):
                raise KeyboardInterrupt('collection interrupted')
            return original(effects)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = self.prepare(root, handler)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted)):
                    with self.assertRaisesRegex(KeyboardInterrupt, 'collection interrupted'):
                        runtime.run_once(execution_id='job')
                snapshot = runtime.kernel.get('job')
                self.assertEqual(snapshot.state, 'running')
                self.assertIsNone(snapshot.result)
                with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                    row = db.execute('SELECT attempt,fence,lease_json,fact_json,decision_json,state '
                        'FROM kernel_completion_authority WHERE execution_id=?', ('job',)).fetchone()
                self.assertIsNotNone(row)
                attempt, fence, lease_json, fact_json, decision, authority_state = row
                self.assertEqual((attempt, fence), (snapshot.attempt, snapshot.fence))
                self.assertEqual(authority_state, 'unknown')
                self.assertIsNone(decision)
                captured = json.loads(fact_json)['outcome']['captured_failure']
                self.assertEqual(captured['lease'], json.loads(lease_json))
                self.assertEqual(captured['outcome']['message'], 'original failure')
                self.assertEqual(captured['outcome']['details']['exception_type'], 'ValueError')
                self.assertEqual(captured['capture_version'], 3)
                self.assertTrue(captured['sample'])
                self.assertEqual(captured['completed_at'], captured['view']['observed_at'])
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
            with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                retained = db.execute('SELECT state,fact_json,decision_json FROM kernel_completion_authority '
                    'WHERE execution_id=?', ('job',)).fetchone()
            self.assertEqual(retained[0], 'unknown')
            self.assertIsNone(retained[2])
            self.assertEqual(json.loads(retained[1])['outcome']['captured_failure'], captured)
            deferred = runtime._settlement_journal.inspect('job', timeout_seconds=5 if os.name == 'nt' else 1)[0]['deferred']
            self.assertEqual(deferred['kind'], 'late_thread_fact')
            self.assertEqual(deferred['outcome']['captured_failure'], captured)

    def test_interruption_survives_failed_capture_retention(self):
        class Interrupt(KeyboardInterrupt):
            def add_note(self, note):
                raise RuntimeError('must not replace interruption')
        interruption = Interrupt('collection interrupted')
        state = {}
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('original failure')
        handler.__execution_kernel_revision__ = 'v8-interrupt-retention-failure-v1'
        original = HandlerEffects.effect_ids.fget
        def interrupted(effects):
            if threading.current_thread() is state.get('worker'):
                raise interruption
            return original(effects)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            diagnostics = []
            class RecordedDiagnostics(dict):
                def __setitem__(self, key, value):
                    diagnostics.append((key, value))
                    super().__setitem__(key, value)
            runtime._diagnostic_errors = RecordedDiagnostics(runtime._diagnostic_errors)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted)), \
                        patch.object(runtime.kernel, '_retain_owned_handler_fact', side_effect=OSError('unavailable')):
                    with self.assertRaises(Interrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                self.assertIsNone(runtime.kernel.get('job').result)
                # Later lifecycle diagnostics may replace the last entry.
                # Preserve proof of this failure without relying on last-writer timing.
                self.assertIn(('job', 'captured failure retention unconfirmed: OSError'), diagnostics)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
            deferred = runtime._settlement_journal.inspect('job', timeout_seconds=5 if os.name == 'nt' else 1)[0]['deferred']
            self.assertEqual(deferred['kind'], 'late_thread_fact')
            self.assertEqual(deferred['outcome']['captured_failure']['outcome']['message'], 'original failure')
            self.assertTrue(deferred['outcome']['captured_failure']['sample'])

    def test_interrupt_after_published_failure_does_not_replace_worker_exception(self):
        seen, finished = [], threading.Event()
        def handler(payload, context):
            raise ValueError('published failure')
        handler.__execution_kernel_revision__ = 'v8-interrupt-published-v1'
        set_result = runtime_module.Future.set_result
        set_exception = runtime_module.Future.set_exception
        def interrupt_after_publish(future, value):
            result = set_result(future, value)
            if (type(value) is dict and value.get('kind') == 'error'
                    and '_sdk_kernel_committed_result' in value):
                raise KeyboardInterrupt('after publication')
            return result
        def observe_exception(future, error):
            if threading.current_thread().name.startswith('execution-kernel'):
                seen.append(error)
                finished.set()
            return set_exception(future, error)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                with patch.object(runtime_module.Future, 'set_result', interrupt_after_publish), \
                        patch.object(runtime_module.Future, 'set_exception', observe_exception):
                    result = runtime.run_once(execution_id='job')
                    self.assertTrue(finished.wait(8 if os.name == 'nt' else 3))
                self.assertEqual(result.state, 'failed')
                self.assertEqual(result.result.error.message, 'published failure')
                self.assertEqual(len(seen), 1)
                self.assertIsInstance(seen[0], KeyboardInterrupt)
                self.assertEqual(str(seen[0]), 'after publication')
                self.assertNotIn('captured failure retention unconfirmed',
                    runtime._diagnostic_errors.get('job', ''))
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_interrupt_after_failure_commit_does_not_record_false_retention_failure(self):
        def handler(payload, context):
            raise ValueError('committed failure')
        handler.__execution_kernel_revision__ = 'v8-interrupt-committed-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = self.prepare(root, handler)
            original = runtime.kernel._complete_owned_handler_result
            def interrupt_after_commit(*args, **kwargs):
                original(*args, **kwargs)
                raise KeyboardInterrupt('after commit')
            try:
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=interrupt_after_commit):
                    with self.assertRaisesRegex(KeyboardInterrupt, 'after commit'):
                        runtime.run_once(execution_id='job')
                snapshot = runtime.kernel.get('job')
                self.assertEqual(snapshot.state, 'failed')
                self.assertEqual(snapshot.result.error.message, 'committed failure')
                with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                    row = db.execute('SELECT state,decision_json FROM kernel_completion_authority '
                                     'WHERE execution_id=?', ('job',)).fetchone()
                self.assertEqual(row[0], 'authorized')
                self.assertIsNotNone(row[1])
                self.assertNotIn('captured failure retention unconfirmed',
                    runtime._diagnostic_errors.get('job', ''))
            finally:
                with self.assertRaises(runtime_module._UnpersistedSettlementsError):
                    runtime.close()
                with self.assertRaises(SettlementBusyError):
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def prepare(self, root, handler, *, execution_id='job', timeout_seconds=None):
        if timeout_seconds is None:
            timeout_seconds = 15 if os.name == 'nt' else 10
        db = root / 'kernel'
        initial = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread')
        binding = dict(source_id=initial._observation_source_id, kernel_path=db,
            kernel_store_id=initial.kernel._completion_clock_store_id, journal_incarnation_id='v8')
        initial.close()
        SettlementJournal(
            root / 'source',
            source_id=binding['source_id'],
            kernel_path=db,
            timeout_seconds=10 if os.name == 'nt' else 3,
        )
        SettlementJournal.upgrade_v4_provenance_copy(
            root / 'source',
            root / 'delivery',
            **binding,
            operation_id='copy',
            credential=None,
            verify_host=lambda _c, _claim: True,
            timeout_seconds=15 if os.name == 'nt' else 5,
        )
        activation = SettlementIntentActivation.open_provenance_delivery(
            root / 'delivery',
            **binding,
            deadline_at=time.monotonic() + (15 if os.name == 'nt' else 4),
        )
        runtime = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread',
            delivery_activation=activation)
        runtime.submit(runtime.command('work', execution_id=execution_id, idempotency_key=execution_id,
            correlation_id=execution_id, timeout_seconds=timeout_seconds, payload={}))
        return runtime, activation

    def inspect_journal_fact(self, runtime, execution_id='job'):
        deadline = time.monotonic() + (6 if os.name == 'nt' else 1.5)
        records = []
        while time.monotonic() < deadline:
            records = runtime._settlement_journal.inspect(
                execution_id, timeout_seconds=5 if os.name == 'nt' else 1)
            if records:
                return records[0]
            if not runtime._late_thread_pending():
                runtime.recover_completions(timeout_seconds=1.0 if os.name == 'nt' else .25)
            time.sleep(.02)
        self.fail(f'expected settlement journal fact for {execution_id!r}')

    def test_activation_close_during_handler_cannot_commit(self):
        entered, release = threading.Event(), threading.Event()
        def handler(payload, context):
            entered.set()
            release.wait(10 if os.name == 'nt' else 5)
            return 7
        handler.__execution_kernel_revision__ = 'v8-close-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            results, errors = [], []
            def drive():
                try:
                    results.append(runtime.run_once(execution_id='job'))
                except BaseException as error:
                    errors.append(error)
            thread = threading.Thread(target=drive)
            thread.start()
            try:
                self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                with self.assertRaises(TimeoutError):
                    activation.close(deadline_at=time.monotonic() + .1)
                release.set()
                thread.join(10 if os.name == 'nt' else 5)
                self.assertFalse(thread.is_alive())
                self.assertFalse(errors)
                self.assertEqual(results[0].state, 'running')
                self.assertIsNone(runtime.kernel.get('job').result)
            finally:
                release.set()
                thread.join(10 if os.name == 'nt' else 5)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_handler_error_is_durably_delivered(self):
        def handler(payload, context):
            raise ValueError('business failure')
        handler.__execution_kernel_revision__ = 'v8-error-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'failed')
                self.assertEqual(result.result.error.code, 'handler_error')
                self.assertEqual(result.result.error.message, 'business failure')
                intent = runtime.kernel._list_completion_intents(timeout_seconds=5 if os.name == 'nt' else 1)[0]
                proof = activation.inspect_committed_delivery(runtime.kernel, intent['intent_id'],
                    deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
                self.assertEqual(proof['decision'], result.result.to_dict())
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_failure_capability_rejects_altered_decision_owner_and_generation(self):
        def handler(payload, context):
            raise ValueError('original failure')
        handler.__execution_kernel_revision__ = 'v8-error-negative-proof-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            original = runtime.kernel._complete_owned_handler_result
            rejected = []
            def check(owner, lease, candidate, **kwargs):
                for name, attempted_owner, attempted_lease, attempted_result in (
                    ('message', owner, lease, replace(candidate, error=replace(candidate.error, message='forged'))),
                    ('details', owner, lease, replace(candidate, error=replace(candidate.error, details={'exception_type': 'Other'}))),
                    ('owner', object(), lease, candidate),
                    ('generation', owner, replace(lease, fence=lease.fence + 1),
                     replace(candidate, fence=candidate.fence + 1)),
                ):
                    try:
                        original(attempted_owner, attempted_lease, attempted_result, **kwargs)
                    except Exception as error:
                        rejected.append((name, type(error).__name__))
                    else:
                        self.fail(f'{name} was accepted')
                    self.assertEqual(runtime.kernel.get('job').state, 'running')
                raise TimeoutError('negative proof exercise complete')
            try:
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=check):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual([name for name, _ in rejected], ['message', 'details', 'owner', 'generation'])
                self.assertEqual([kind for _, kind in rejected], ['StorageIsolationError',
                    'StorageIsolationError', 'StorageIsolationError', 'StorageIsolationError'])
                self.assertEqual(result.state, 'running')
                self.assertIsNone(result.result)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_failure_capture_unknown_does_not_commit(self):
        def handler(payload, context):
            raise ValueError('business failure')
        handler.__execution_kernel_revision__ = 'v8-error-unknown-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                with patch.object(runtime.kernel, '_capture_owned_return', side_effect=RuntimeError('capture unavailable')):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'running')
                self.assertIsNone(result.result)
                fact = self.inspect_journal_fact(runtime, 'job')
                self.assertEqual(fact['deferred']['kind'], 'late_thread_fact')
                outcome = fact['deferred']['outcome']
                self.assertFalse(outcome['completion_time_known'])
                self.assertEqual(outcome['reason'], 'handler_failure_unavailable')
                self.assertEqual(outcome['failure_diagnostic'], {'original_exception_type': 'ValueError',
                    'stage': 'failure_observation', 'diagnostic_exception_type': 'RuntimeError'})
                self.assertNotIn('code', outcome)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_control_exception_does_not_receive_failure_capability(self):
        def handler(payload, context):
            raise HandlerExecutionError('control_failure', 'control failure')
        handler.__execution_kernel_revision__ = 'v8-control-error-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                with patch.object(runtime.kernel, '_capture_owned_return', wraps=runtime.kernel._capture_owned_return) as capture:
                    result = runtime.run_once(execution_id='job')
                capture.assert_not_called()
                self.assertEqual(result.state, 'running')
                self.assertIsNone(result.result)
                fact = self.inspect_journal_fact(runtime, 'job')
                self.assertEqual(fact['deferred']['kind'], 'late_thread_fact')
                self.assertNotIn('_sdk_handler_candidate', fact['deferred']['outcome'])
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_unformattable_exception_does_not_commit_a_different_failure(self):
        class Unformattable(ValueError):
            def __str__(self):
                raise RuntimeError('formatting failure')
        def handler(payload, context):
            raise Unformattable()
        handler.__execution_kernel_revision__ = 'v8-unformattable-error-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'running')
                self.assertIsNone(result.result)
                fact = self.inspect_journal_fact(runtime, 'job')
                self.assertEqual(fact['deferred']['kind'], 'late_thread_fact')
                outcome = fact['deferred']['outcome']
                self.assertFalse(outcome['completion_time_known'])
                self.assertEqual(outcome['reason'], 'handler_failure_unavailable')
                self.assertEqual(outcome['failure_diagnostic'], {'original_exception_type': 'Unformattable',
                    'stage': 'failure_observation', 'diagnostic_exception_type': 'RuntimeError'})
                self.assertNotIn('code', outcome)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_broken_failure_effect_collection_remains_unknown(self):
        state = {'calls': 0}
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('original failure')
        handler.__execution_kernel_revision__ = 'v8-error-effects-broken-v1'
        original = HandlerEffects.effect_ids.fget
        def broken(effects):
            if threading.current_thread() is state.get('worker'):
                state['calls'] += 1
                raise RuntimeError('effect collection failure')
            return original(effects)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(broken)):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'running')
                self.assertIsNone(result.result)
                fact = self.inspect_journal_fact(runtime, 'job')
                outcome = fact['deferred']['outcome']
                self.assertFalse(outcome['completion_time_known'])
                self.assertEqual(outcome['failure_diagnostic'], {'original_exception_type': 'ValueError',
                    'stage': 'effect_collection', 'diagnostic_exception_type': 'RuntimeError'})
                self.assertNotIn('code', outcome)
                captured = outcome['captured_failure']
                self.assertEqual(captured['outcome']['message'], 'original failure')
                self.assertEqual(captured['outcome']['details']['exception_type'], 'ValueError')
                self.assertIsInstance(captured['sample'], dict)
                self.assertTrue(captured['sample'])
                self.assertIsInstance(captured['envelope'], dict)
                self.assertEqual(state['calls'], 1)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_legacy_unformattable_exception_propagates_formatting_error(self):
        class Unformattable(ValueError):
            def __str__(self):
                raise RuntimeError('formatting failure')
        def handler(payload, context):
            raise Unformattable()
        handler.__execution_kernel_revision__ = 'legacy-unformattable-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel', {'work': handler}, isolation_mode='thread')
            try:
                runtime.submit(runtime.command('work', execution_id='legacy', idempotency_key='legacy',
                    correlation_id='legacy', timeout_seconds=10, payload={}))
                with self.assertRaisesRegex(RuntimeError, 'formatting failure'):
                    runtime.run_once(execution_id='legacy')
                self.assertEqual(runtime.kernel.get('legacy').state, 'running')
            finally:
                with self.assertRaises(runtime_module._UnpersistedSettlementsError):
                    runtime.close()

    def test_cancel_before_failure_fences_failure_decision(self):
        entered, release = threading.Event(), threading.Event()
        def handler(payload, context):
            entered.set()
            release.wait(10 if os.name == 'nt' else 5)
            raise ValueError('after cancellation')
        handler.__execution_kernel_revision__ = 'v8-cancel-error-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            errors = []
            def drive():
                try:
                    runtime.run_once(execution_id='job')
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=drive)
            worker.start()
            try:
                self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                current = runtime.kernel.get('job')
                runtime.cancel('job', expected_revision=current.revision)
                release.set()
                worker.join(10 if os.name == 'nt' else 5)
                self.assertFalse(worker.is_alive())
                self.assertFalse(errors)
                result = runtime.kernel.get('job')
                self.assertEqual(result.state, 'cancelled')
                self.assertNotEqual(getattr(getattr(result.result, 'error', None), 'message', None), 'after cancellation')
            finally:
                release.set()
                worker.join(10 if os.name == 'nt' else 5)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_cancel_during_failure_capture_fences_failure_decision(self):
        captured, release = threading.Event(), threading.Event()
        def handler(payload, context):
            raise ValueError('failure before cancellation')
        handler.__execution_kernel_revision__ = 'v8-cancel-during-capture-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            original = runtime.kernel._capture_owned_return
            errors = []
            def pause_capture(*args, **kwargs):
                fact = original(*args, **kwargs)
                captured.set()
                if not release.wait(10):
                    raise TimeoutError('capture fixture timed out')
                return fact
            def drive():
                try:
                    runtime.run_once(execution_id='job')
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=drive)
            try:
                with patch.object(runtime.kernel, '_capture_owned_return', side_effect=pause_capture):
                    worker.start()
                    self.assertTrue(captured.wait(10))
                    current = runtime.kernel.get('job')
                    runtime.cancel('job', expected_revision=current.revision)
                    release.set()
                    worker.join(10)
                    self.assertFalse(worker.is_alive())
                    self.assertFalse(errors)
                    self.assertEqual(runtime.kernel.get('job').state, 'cancelled')
            finally:
                release.set()
                worker.join(10)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_restart_reconciles_failure_without_reinvocation(self):
        calls = []
        def handler(payload, context):
            calls.append(1)
            raise ValueError('durable failure')
        handler.__execution_kernel_revision__ = 'v8-restart-error-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = self.prepare(root, handler)
            try:
                with patch.object(activation, 'reconcile_committed_delivery', side_effect=TimeoutError('receipt unavailable')):
                    result = runtime.run_once(execution_id='job')
                    self.assertEqual(result.state, 'failed')
                    intent_id = runtime.kernel._list_completion_intents(timeout_seconds=5 if os.name == 'nt' else 1)[0]['intent_id']
                    runtime.close()
                restarted = Kernel.open_sqlite(root / 'kernel', {'work': handler}, isolation_mode='thread',
                    delivery_activation=activation)
                try:
                    restarted.recover_completions(timeout_seconds=.5)
                    proof = activation.inspect_committed_delivery(restarted.kernel, intent_id,
                        deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
                    self.assertIsNotNone(proof)
                    self.assertEqual(proof['decision'], result.result.to_dict())
                    self.assertEqual(calls, [1])
                finally:
                    restarted.close()
            finally:
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_failure_before_deadline_survives_delayed_effect_collection(self):
        failed, collecting, release = threading.Event(), threading.Event(), threading.Event()
        facts = {}
        def handler(payload, context):
            facts['worker'] = threading.current_thread()
            facts['failed_at'] = time.time()
            facts['deadline'] = next(c.deadline_at for c in context.budget_envelope.constraints if c.source == 'execution')
            failed.set()
            raise ValueError('before deadline')
        handler.__execution_kernel_revision__ = 'v8-delayed-error-v1'
        original = HandlerEffects.effect_ids.fget
        def delayed(effects):
            if failed.is_set() and threading.current_thread() is facts.get('worker') and not collecting.is_set():
                collecting.set()
                if not release.wait(25 if os.name == 'nt' else 12):
                    raise TimeoutError('collection fixture timed out')
            return original(effects)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(
                Path(directory), handler, timeout_seconds=12 if os.name == 'nt' else 2)
            errors = []
            def drive():
                try:
                    runtime.run_once(execution_id='job')
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=drive)
            original_complete = runtime.kernel._complete_owned_handler_result
            original_capture = runtime.kernel._capture_owned_return
            def inspect_capture(*args, **kwargs):
                try:
                    captured = original_capture(*args, **kwargs)
                    facts['capture'] = 'confirmed'
                    return captured
                except BaseException as error:
                    facts['capture_error'] = repr(error)
                    raise
            def inspect_complete(*args, **kwargs):
                try:
                    return original_complete(*args, **kwargs)
                except BaseException as error:
                    facts['decision_error'] = repr(error)
                    raise
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(delayed)), \
                        patch.object(runtime.kernel, '_capture_owned_return', side_effect=inspect_capture), \
                        patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=inspect_complete):
                    worker.start()
                    self.assertTrue(collecting.wait(15 if os.name == 'nt' else 10))
                    self.assertLess(facts['failed_at'], facts['deadline'])
                    release.wait(max(0., facts['deadline'] - time.time()) + .3)
                    release.set()
                    worker.join(15 if os.name == 'nt' else 10)
                    self.assertFalse(worker.is_alive())
                    self.assertFalse(errors)
                    deadline = time.monotonic() + (20 if os.name == 'nt' else 3)
                    while time.monotonic() < deadline and runtime.kernel.get('job').result is None:
                        step_deadline = min(deadline, time.monotonic() + 2.0)
                        runtime._retry_late_thread_handoffs(deadline=step_deadline)
                        runtime._persist_pending_settlements(step_deadline, limit=64)
                        if not runtime._late_thread_pending():
                            try:
                                runtime.recover_completions(
                                    timeout_seconds=min(2.0 if os.name == 'nt' else .25,
                                                        max(.05, deadline - time.monotonic()))
                                )
                            except Exception:
                                pass
                        threading.Event().wait(.05)
                    result = runtime.kernel.get('job')
                    self.assertEqual(result.state, 'failed', repr(facts))
                    self.assertEqual(result.result.error.message, 'before deadline')
                    self.assertLess(result.result.completed_at, facts['deadline'])
            finally:
                release.set()
                worker.join(15 if os.name == 'nt' else 10)
                try:
                    runtime.close()
                finally:
                    activation.close(deadline_at=time.monotonic() + (8 if os.name == 'nt' else 2))

    def test_restart_reconciles_committed_result_without_reinvocation(self):
        calls = []
        def handler(payload, context):
            calls.append(1)
            return 7
        handler.__execution_kernel_revision__ = 'v8-restart-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = self.prepare(root, handler)
            try:
                with patch.object(activation, 'reconcile_committed_delivery',
                                  side_effect=TimeoutError('receipt unavailable')):
                    result = runtime.run_once(execution_id='job')
                    self.assertEqual(result.state, 'succeeded')
                    rows = runtime.kernel._list_completion_intents(timeout_seconds=5 if os.name == 'nt' else 1)
                    intent_id = rows[0]['intent_id']
                    self.assertIsNone(activation.inspect_committed_delivery(runtime.kernel, intent_id,
                        deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2)))
                    runtime.close()
                restarted = Kernel.open_sqlite(root / 'kernel', {'work': handler}, isolation_mode='thread',
                    delivery_activation=activation)
                try:
                    deadline = time.monotonic() + 3
                    proof = None
                    while time.monotonic() < deadline and proof is None:
                        restarted.recover_completions(timeout_seconds=.5)
                        proof = activation.inspect_committed_delivery(restarted.kernel, intent_id,
                            deadline_at=time.monotonic() + .5)
                    self.assertIsNotNone(proof)
                    self.assertEqual(proof['decision'], result.result.to_dict())
                    self.assertEqual(calls, [1])
                finally:
                    restarted.close()
            finally:
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_interrupt_after_return_gate_acquire_does_not_strand_gate(self):
        fired = threading.Event()
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, value in enumerate(source, 1) if value.strip() == 'gate_held = True')
        def trace(frame, event, arg):
            if event == 'line' and frame.f_code.co_filename == runtime_module.__file__ and frame.f_lineno == line and not fired.is_set():
                fired.set()
                raise KeyboardInterrupt('after return gate acquisition')
            return trace
        def handler(payload, context): return 7
        handler.__execution_kernel_revision__ = 'v8-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = self.prepare(Path(directory), handler)
            previous = threading.gettrace()
            try:
                threading.settrace(trace)
                with self.assertRaisesRegex(KeyboardInterrupt, 'after return gate acquisition'):
                    runtime.run_once(execution_id='job')
                self.assertTrue(fired.is_set())
                with runtime._thread_lock:
                    gates = tuple(runtime._thread_completion_gates.values())
                for gate in gates:
                    self.assertTrue(gate.acquire(blocking=False))
                    gate.release()
            finally:
                threading.settrace(previous)
                try:
                    with self.assertRaisesRegex(RuntimeError, 'original outcomes'):
                        runtime.close()
                    with self.assertRaises(TimeoutError):
                        activation.close(deadline_at=time.monotonic() + .1)
                finally:
                    # Test-only teardown: the injected interrupt occurred
                    # before capture, and this fixture has joined its worker.
                    # Production has no authority to discard an unknown fact.
                    with runtime._late_thread_lock:
                        owners = tuple(runtime._late_thread_owners.values())
                        runtime._late_thread_owners.clear()
                    for owner in owners:
                        runtime._pending_settlements.finish(owner['admission'])
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_return_before_deadline_survives_delayed_effect_collection(self):
        returned, collecting, release = threading.Event(), threading.Event(), threading.Event()
        finished_decision = threading.Event()
        lifecycle_writer = threading.Lock()
        facts = {'decision_errors': []}
        def handler(payload, context):
            facts['worker'] = threading.current_thread()
            facts['returned_at'] = time.time()
            facts['deadline'] = next(c.deadline_at for c in context.budget_envelope.constraints if c.source == 'execution')
            returned.set()
            return {'ok': True}
        handler.__execution_kernel_revision__ = 'v8-delayed-effects-v1'
        original = HandlerEffects.effect_ids.fget
        def delayed(effects):
            if returned.is_set() and threading.current_thread() is facts.get('worker') and not collecting.is_set():
                collecting.set()
                if not release.wait(25 if os.name == 'nt' else 8):
                    raise TimeoutError('collection fixture timed out')
            return original(effects)
        root = retained_directory('sdk-return-delayed-effects-')
        with contextlib.ExitStack() as stack:
            runtime, activation = self.prepare(
                root, handler, execution_id='delayed', timeout_seconds=10 if os.name == 'nt' else 2)
            errors = []
            def drive():
                try:
                    runtime.run_once(execution_id='delayed')
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=drive)
            original_complete = runtime.kernel._complete_owned_handler_result
            original_lifecycle_guard = runtime._settlement_journal._kernel_lifecycle_guard

            @contextlib.contextmanager
            def lifecycle_guard(*args, **kwargs):
                owner = (lifecycle_writer if threading.current_thread() is runtime._settlement_thread
                         else contextlib.nullcontext())
                with owner, original_lifecycle_guard(*args, **kwargs):
                    yield

            def inspect_complete(*args, **kwargs):
                facts['decision_started_at'] = time.time()
                try:
                    return original_complete(*args, **kwargs)
                except BaseException as error:
                    facts['decision_errors'].append({
                        'error': repr(error), 'sqlite_errorcode': getattr(error, 'sqlite_errorcode', None),
                        'admission_refused': any(item[0] is error for item in kwargs.get('_begin_failure', ())),
                        'traceback': traceback.format_exc(),
                    })
                    raise
                finally:
                    facts['decision_finished_at'] = time.time()
                    finished_decision.set()

            try:
                stack.enter_context(patch.object(HandlerEffects, 'effect_ids', property(delayed)))
                stack.enter_context(patch.object(runtime.kernel, '_complete_owned_handler_result',
                                                 side_effect=inspect_complete))
                stack.enter_context(patch.object(runtime._settlement_journal, '_kernel_lifecycle_guard',
                                                 side_effect=lifecycle_guard))
                worker.start()
                self.assertTrue(collecting.wait(15 if os.name == 'nt' else 5))
                self.assertLess(facts['returned_at'], facts['deadline'])
                release.wait(max(0., facts['deadline'] - time.time()) + .3)
                # Background lifecycle transfer reserves the real Kernel writer
                # on another handle. Sequence only that transaction around the
                # delayed return's single owned decision.
                join_deadline = time.monotonic() + (12 if os.name == 'nt' else 5)
                self.assertTrue(lifecycle_writer.acquire(timeout=10 if os.name == 'nt' else 5))
                try:
                    release.set()
                    self.assertTrue(finished_decision.wait(max(0., join_deadline - time.monotonic())),
                                    repr(facts))
                finally:
                    lifecycle_writer.release()
                worker.join(max(0., join_deadline - time.monotonic()))
                self.assertFalse(worker.is_alive())
                self.assertFalse(errors)
                self.assertGreater(facts['decision_started_at'], facts['deadline'])
                result = runtime.kernel.get('delayed')
                facts['result'] = result.to_dict()
                self.assertEqual(result.state, 'succeeded', repr(facts))
                self.assertEqual(result.result.value, {'ok': True})
                self.assertLess(result.result.completed_at, facts['deadline'])
                intents = runtime.kernel._list_completion_intents(timeout_seconds=2.0 if os.name == 'nt' else .5)
                self.assertEqual(len(intents), 1)
                deadline = time.monotonic() + (8 if os.name == 'nt' else 3)
                proof = None
                while time.monotonic() < deadline and proof is None:
                    proof = activation.inspect_committed_delivery(runtime.kernel, intents[0]['intent_id'],
                        deadline_at=min(deadline, time.monotonic() + (2.0 if os.name == 'nt' else .5)))
                    if proof is None:
                        threading.Event().wait(.02)
                self.assertIsNotNone(proof, repr(facts))
                self.assertEqual(proof['decision'], result.result.to_dict())
                facts['receipt'] = proof
            finally:
                release.set()
                worker.join(10 if os.name == 'nt' else 5)
                try:
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
                finally:
                    (root / 'evidence.json').write_text(json.dumps(facts, default=str, indent=2), encoding='utf-8')

    def test_real_thread_claim_return_and_receipt(self):
        calls = []
        def handler(payload, context):
            calls.append(payload)
            return {'value': 7}
        handler.__execution_kernel_revision__ = 'v8-integration-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'kernel'
            initial = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread')
            source_id = initial._observation_source_id
            store_id = initial.kernel._completion_clock_store_id
            initial.close()
            source, target = root / 'source', root / 'delivery'
            SettlementJournal(
                source,
                source_id=source_id,
                kernel_path=db,
                timeout_seconds=5 if os.name == 'nt' else 3,
            )
            binding = dict(source_id=source_id, kernel_path=db, kernel_store_id=store_id,
                           journal_incarnation_id='fresh-v8')
            SettlementJournal.upgrade_v4_provenance_copy(
                source,
                target,
                **binding,
                operation_id='fresh-v8-copy',
                credential=None,
                verify_host=lambda _credential, _claim: True,
                timeout_seconds=6 if os.name == 'nt' else 5,
            )
            activation = SettlementIntentActivation.open_provenance_delivery(
                target, **binding, deadline_at=time.monotonic() + (6 if os.name == 'nt' else 4))
            try:
                runtime = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread',
                    delivery_activation=activation)
                try:
                    runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                        correlation_id='job', timeout_seconds=10, payload={}))
                    runtime.submit(runtime.command('work', execution_id='unknown', idempotency_key='unknown',
                        correlation_id='unknown', timeout_seconds=10, payload={}))
                    result = runtime.run_once(execution_id='job')
                    self.assertEqual(result.state, 'succeeded')
                    self.assertEqual(calls, [{}])
                    rows = runtime.kernel._list_completion_intents(timeout_seconds=5 if os.name == 'nt' else 1)
                    self.assertEqual(len(rows), 1)
                    proof = activation.inspect_committed_delivery(runtime.kernel, rows[0]['intent_id'],
                        deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
                    self.assertIsNotNone(proof)
                    self.assertEqual(proof['decision'], result.result.to_dict())
                    calls.clear()
                    with patch.object(runtime.kernel, '_capture_owned_return',
                                      side_effect=RuntimeError('capture unconfirmed')):
                        unknown = runtime.run_once(execution_id='unknown')
                    self.assertEqual(unknown.state, 'running')
                    self.assertIsNone(unknown.result)
                    fact = self.inspect_journal_fact(runtime, 'unknown')
                    self.assertEqual(fact['deferred']['kind'], 'late_thread_fact')
                    self.assertIn('capture unconfirmed', fact['deferred']['outcome']['completion_time_error'])
                finally:
                    runtime.close()
            finally:
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_unconfirmed_journal_intent_prevents_entry(self):
        calls = []
        def handler(payload, context):
            calls.append(1)
            return 7
        handler.__execution_kernel_revision__ = 'v8-denied-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'kernel'
            initial = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread')
            binding = dict(source_id=initial._observation_source_id, kernel_path=db,
                kernel_store_id=initial.kernel._completion_clock_store_id, journal_incarnation_id='v8')
            initial.close()
            source, target = root / 'source', root / 'delivery'
            SettlementJournal(
                source,
                source_id=binding['source_id'],
                kernel_path=db,
                timeout_seconds=5 if os.name == 'nt' else 3,
            )
            SettlementJournal.upgrade_v4_provenance_copy(
                source,
                target,
                **binding,
                operation_id='copy',
                credential=None,
                verify_host=lambda _c, _claim: True,
                timeout_seconds=6 if os.name == 'nt' else 5,
            )
            activation = SettlementIntentActivation.open_provenance_delivery(
                target,
                **binding,
                deadline_at=time.monotonic() + (6 if os.name == 'nt' else 4),
            )
            try:
                runtime = Kernel.open_sqlite(db, {'work': handler}, isolation_mode='thread',
                    delivery_activation=activation)
                try:
                    runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                        correlation_id='job', timeout_seconds=10, payload={}))
                    with patch.object(activation, 'record_preentry_intent', side_effect=TimeoutError('unconfirmed')):
                        with self.assertRaisesRegex(TimeoutError, 'unconfirmed'):
                            runtime.run_once(execution_id='job')
                    self.assertEqual(calls, [])
                    self.assertEqual(runtime.kernel._list_completion_intents(timeout_seconds=5 if os.name == 'nt' else 1), [])
                    self.assertEqual(runtime.kernel.get('job').state, 'running')
                finally:
                    runtime.close()
            finally:
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
