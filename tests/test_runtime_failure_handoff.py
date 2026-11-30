import contextlib
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel._sqlite_completion import _FailureCaptureSlot
from dispatcher_sdk.execution_kernel.context import HandlerEffects
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from tests import test_runtime_delivery_v8_integration as fixture


class FailureHandoffTests(unittest.TestCase):
    def test_interrupt_during_slot_publication_preserves_fact_without_capability(self):
        seen = {}
        interruption = KeyboardInterrupt('after slot publication')
        def handler(payload, context):
            raise ValueError('captured before interrupt')
        handler.__execution_kernel_revision__ = 'slot-publication-v1'
        publish = _FailureCaptureSlot._publish
        def interrupt(slot, payload, lease, store):
            publish(slot, payload, lease, store)
            seen['slot'], seen['lease'], seen['store'] = slot, lease, store
            raise interruption
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(root, handler)
            try:
                with patch.object(_FailureCaptureSlot, '_publish', interrupt):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                deadline = time.monotonic() + 3
                records = []
                while not records and time.monotonic() < deadline:
                    runtime._retry_late_thread_handoffs()
                    records = runtime._settlement_journal.inspect('job', timeout_seconds=1)
                    if not records:
                        time.sleep(.01)
                self.assertTrue(records)
                fact = records[0]
                self.assertEqual(fact['deferred']['kind'], 'late_thread_fact')
                captured = fact['deferred']['outcome']['captured_failure']
                self.assertEqual(captured['outcome']['message'], 'captured before interrupt')
                self.assertEqual(captured['lease'], seen['lease'].to_dict())
                self.assertTrue(captured['sample'])
                self.assertFalse(runtime.kernel._handler_completion_owners)
                self.assertIsNone(runtime.kernel.get('job').result)
                with self.assertRaises(StorageIsolationError):
                    seen['slot'].read(seen['lease'], 'different-source', seen['store'])
                with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                    self.assertEqual(db.execute('SELECT count(*) FROM kernel_completion_authority WHERE execution_id=?', ('job',)).fetchone()[0], 0)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)
            journal = fixture.SettlementJournal(str(root / 'kernel') + '.settlements.sqlite3',
                source_id=runtime._observation_source_id, kernel_path=root / 'kernel')
            retained = journal.inspect('job', timeout_seconds=1)[0]
            self.assertEqual(retained['deferred']['outcome']['captured_failure'], captured)

    def test_failed_retention_transfers_original_fact_to_journal(self):
        worker = {}
        interruption = KeyboardInterrupt('effects interrupted')
        def handler(payload, context):
            worker['thread'] = threading.current_thread()
            raise ValueError('original sampled failure')
        handler.__execution_kernel_revision__ = 'slot-retention-failure-v1'
        original_effects = HandlerEffects.effect_ids.fget
        def interrupted(effects):
            if threading.current_thread() is worker.get('thread'):
                raise interruption
            return original_effects(effects)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted)), patch.object(runtime.kernel, '_retain_owned_handler_fact', side_effect=TimeoutError('write blocked')):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                deadline = time.monotonic() + 3
                records = []
                while not records and time.monotonic() < deadline:
                    runtime._retry_late_thread_handoffs()
                    records = runtime._settlement_journal.inspect('job', timeout_seconds=1)
                    if not records:
                        time.sleep(.01)
                self.assertTrue(records)
                fact = records[0]['deferred']
                self.assertEqual(fact['kind'], 'late_thread_fact')
                self.assertEqual(fact['outcome']['captured_failure']['outcome']['message'], 'original sampled failure')
                self.assertTrue(fact['outcome']['captured_failure']['sample'])
                self.assertFalse(runtime.kernel._handler_completion_owners)
                self.assertIsNone(runtime.kernel.get('job').result)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_real_sqlite_lock_retains_failure_through_independent_journal(self):
        state = {}
        interruption = KeyboardInterrupt('locked retention')
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('failure under lock')
        handler.__execution_kernel_revision__ = 'slot-sqlite-lock-v1'
        effects = HandlerEffects.effect_ids.fget
        def interrupt_with_lock(instance):
            if threading.current_thread() is state.get('worker'):
                state['connection'] = sqlite3.connect(state['db'], check_same_thread=False)
                state['connection'].execute('BEGIN IMMEDIATE')
                raise interruption
            return effects(instance)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state['db'] = root / 'kernel'
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(root, handler)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupt_with_lock)):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                state['connection'].rollback()
                state['connection'].close()
                runtime.close()
                fact = runtime._settlement_journal.inspect('job', timeout_seconds=1)[0]['deferred']
                self.assertEqual(fact['kind'], 'late_thread_fact')
                captured = fact['outcome']['captured_failure']
                self.assertEqual(captured['outcome']['message'], 'failure under lock')
                self.assertTrue(captured['sample'])
                self.assertEqual(fact['outcome']['effect_ids_observation'], 'unknown')
                self.assertFalse(runtime.kernel._handler_completion_owners)
            finally:
                if 'connection' in state:
                    try:
                        state['connection'].close()
                    except sqlite3.Error:
                        pass
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_lost_journal_ack_retries_exact_fact(self):
        state = {}
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('lost acknowledgement failure')
        handler.__execution_kernel_revision__ = 'slot-journal-lost-ack-v1'
        effects = HandlerEffects.effect_ids.fget
        def interrupted(instance):
            if threading.current_thread() is state.get('worker'):
                raise KeyboardInterrupt('interrupt')
            return effects(instance)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            record = runtime._settlement_journal.record
            wrote = threading.Event()
            def lost_ack(*args, **kwargs):
                record(*args, **kwargs)
                wrote.set()
                raise TimeoutError('lost acknowledgement after commit')
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted)), \
                     patch.object(runtime.kernel, '_retain_owned_handler_fact', side_effect=TimeoutError('blocked')), \
                     patch.object(runtime._settlement_journal, 'record', side_effect=lost_ack):
                    with self.assertRaisesRegex(KeyboardInterrupt, 'interrupt'):
                        runtime.run_once(execution_id='job')
                    deadline = time.monotonic() + 3
                    while not wrote.is_set() and time.monotonic() < deadline:
                        runtime._retry_late_thread_handoffs()
                        wrote.wait(.01)
                    self.assertTrue(wrote.is_set())
                    self.assertTrue(runtime._pending_settlements.entries())
                self.assertIsNone(runtime.kernel.get('job').result)
                runtime.close()
                self.assertFalse(runtime._pending_settlements.entries())
                rows = runtime._settlement_journal.inspect('job', timeout_seconds=1)
                self.assertEqual(len(rows), 1)
                captured = rows[0]['deferred']['outcome']['captured_failure']
                self.assertEqual(captured['outcome']['message'], 'lost acknowledgement failure')
                self.assertTrue(captured['sample'])
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_decision_interrupted_before_call_keeps_non_authorizing_candidate(self):
        def handler(payload, context):
            raise ValueError('candidate before call')
        handler.__execution_kernel_revision__ = 'slot-decision-unknown-v1'
        interruption = KeyboardInterrupt('before decision call')
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            try:
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=interruption):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                with self.assertRaises(fixture.runtime_module._UnpersistedSettlementsError):
                    runtime.close()
                with runtime._late_thread_lock:
                    owners = list(runtime._late_thread_owners.values())
                self.assertEqual(len(owners), 1)
                owner = owners[0]
                self.assertTrue(owner['decision_attempted'])
                self.assertIn('candidate before call', owner['decision_candidate'])
                slot = owner['failure_slot']
                fact = slot.read(slot.lease, runtime._observation_source_id, slot.store_id)
                self.assertEqual(fact['outcome']['message'], 'candidate before call')
                self.assertTrue(fact['sample'])
                self.assertFalse(runtime.kernel._handler_completion_owners)
            finally:
                with self.assertRaises(fixture.SettlementBusyError):
                    activation.close(deadline_at=time.monotonic() + 2)
