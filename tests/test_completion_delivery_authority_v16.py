"""Kernel-only authority foundation; runtime integration is deliberately separate."""
import contextlib
import json
import os
import select
import sqlite3
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_schema import KERNEL_SCHEMA_V15, KERNEL_SCHEMA_V16, KERNEL_STORAGE_SCHEMA_VERSION, KERNEL_V20_INDEXES, _schema_statement_for, validate_kernel_schema_v16
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel._process_runtime import _invoke_handler
from dispatcher_sdk.execution_kernel import _sqlite_completion as completion_module
from dispatcher_sdk.execution_kernel import completion_clock, supervision
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError, StaleFenceError, InvalidStateTransitionError
from dispatcher_sdk.storage import maintenance_lease
from dispatcher_sdk.storage_migration import upgrade_storage


class DeliveryAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.path = self.root / 'kernel'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.command = ExecutionCommandV2('job', 'key', 'registry', 'corr', None, 'work', 1, RetryPolicy(), 30, {})
        self.kernel.submit(self.command)
        self.lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(self.lease, intent_id='intent',
            kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='runtime',
            journal_path=str(self.root / 'journal'), journal_incarnation_id='incarnation', timeout_seconds=.5)
        budget = self.kernel.prepare_execution_budget(self.lease).enter_handler(30, origin_id='execution:job')
        self.budget = self.kernel.confirm_handler_entry(self.lease, budget)
        self.context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.budget)
        self.addCleanup(self.context.close)
        self.active = threading.Event(); self.active.set()
        self.stopped = threading.Event()
        self.owner = self.kernel._register_handler_completion_owner(self.lease, self.active, self.stopped)
        self.addCleanup(self.kernel._release_handler_completion_owner, self.owner)
        self.lock = threading.Lock()

    def capture(self):
        return self.kernel._capture_owned_completion(self.owner, self.lease, self.context,
            {'kind': 'ok', 'value': {'answer': 42}, 'effect_ids': []})

    def candidate(self, observation, value=None):
        started = self.kernel.get('job').started_at
        return ExecutionResultV2('result', 'job', 'succeeded', self.lease.attempt, self.lease.fence,
            [], started, max(started, observation.completed_at), 'corr', None,
            {'answer': 42} if value is None else value, None)

    def facts(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            return db.execute('SELECT registration_json,return_json,decision_json,decision_budget_json,decision_clock_json FROM kernel_completion_delivery_authority').fetchall()

    def test_boundary_return_is_sampled_before_serialization_and_effect_collection(self):
        # Exercise the same invocation wrapper and real HandlerContext used by
        # thread Runtime. Runtime adoption of this API is a separate change.
        self.context._entered = True
        events, captured = [], []
        original_sample = supervision.sample_clock
        original_encode = completion_module.encode_json
        original_effects = HandlerEffects.effect_ids.fget
        def sample(**kwargs):
            events.append('sample')
            return original_sample(**kwargs)
        def encode(value):
            if type(value) is dict and set(value) == {'kind', 'value'}:
                events.append('encode')
                threading.Event().wait(.02)
            return original_encode(value)
        def effects(instance):
            events.append('effects')
            return original_effects(instance)
        def returned(outcome):
            captured.append(self.kernel._capture_owned_return(self.owner, self.lease, self.context, outcome))
        with patch.object(supervision, 'sample_clock', side_effect=sample), \
                patch.object(completion_module, 'encode_json', side_effect=encode), \
                patch.object(HandlerEffects, 'effect_ids', property(effects)):
            def handler(payload, context):
                context.effects.execute_once('effect', 'call', {}, lambda: 'done')
                return {'answer': 42}
            outcome = _invoke_handler(handler, self.command, self.context, on_returned=returned)
        self.assertEqual(events, ['sample', 'encode', 'effects'])
        self.assertEqual(outcome['effect_ids'], ['effect'])
        token, observation = captured[0]
        candidate = replace(self.candidate(observation), effect_ids=['effect'])
        self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate,
                                                   authority_lock=self.lock, captured_return=token)
        fact = self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)['return']
        self.assertEqual(fact['capture_version'], 2)
        self.assertEqual(fact['outcome'], {'kind': 'ok', 'value': {'answer': 42}})
        self.assertEqual(fact['sample'], observation.sample.to_dict())

    def test_boundary_return_rejects_wrong_thread_and_revocation_during_serialization(self):
        errors = []
        def wrong_thread():
            try:
                self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                  {'kind': 'ok', 'value': 42})
            except BaseException as exc:
                errors.append(exc)
        worker = threading.Thread(target=wrong_thread)
        worker.start(); worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], StorageIsolationError)
        original = completion_module.encode_json
        def revoke(value):
            if type(value) is dict and set(value) == {'kind', 'value'}:
                self.active.clear()
            return original(value)
        with patch.object(completion_module, 'encode_json', side_effect=revoke):
            with self.assertRaises(StorageIsolationError):
                self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                  {'kind': 'ok', 'value': 42})
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])

    def test_boundary_serialization_failure_does_not_grant_capability(self):
        with self.assertRaises((TypeError, ValueError)):
            self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                              {'kind': 'ok', 'value': object()})
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])

    def test_boundary_contended_reader_admission_is_unknown_without_sampling(self):
        with self.context._observation_lifecycle_lock:
            with patch.object(completion_clock, 'sample_clock', side_effect=AssertionError('sampled')), \
                    patch.object(completion_clock, '_connect_reservation', side_effect=AssertionError('opened')):
                with self.assertRaisesRegex(completion_clock.BudgetClockUnknownError, 'reader_admission_contended'):
                    self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                      {'kind': 'ok', 'value': 42})
        self.assertFalse(self.context._completion_readers_pending())
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])

    def test_boundary_reader_is_owned_until_physical_close(self):
        original = completion_clock._connect_reservation
        readers = []
        def connect(*args, **kwargs):
            self.assertTrue(self.context._completion_readers_pending())
            reader = original(*args, **kwargs)
            readers.append(reader)
            return reader
        # The independent reader belongs to the legacy completion-time path;
        # serialized boundary returns use the Kernel's existing transaction.
        with patch.object(completion_clock, '_connect_reservation', side_effect=connect):
            completion_clock.capture_completion_time(self.context)
        self.assertEqual(len(readers), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            readers[0].execute('SELECT 1')
        self.assertFalse(self.context._completion_readers_pending())

    def test_serialized_boundary_reservation_covers_sample_transaction(self):
        original_sample = supervision.sample_clock
        samples = []
        def sample(**kwargs):
            self.assertTrue(self.context._completion_readers_pending())
            self.assertTrue(self.kernel._connection.in_transaction)
            value = original_sample(**kwargs)
            samples.append(value)
            return value
        with patch.object(supervision, 'sample_clock', side_effect=sample):
            _, observation = self.kernel._capture_owned_return(
                self.owner, self.lease, self.context, {'kind': 'ok', 'value': 42})
        self.assertEqual(samples, [observation.sample])
        self.assertFalse(self.context._completion_readers_pending())
        self.assertFalse(self.kernel._connection.in_transaction)
        self.assertEqual((1,), tuple(self.kernel._connection.execute('SELECT 1').fetchone()))

    def test_boundary_decision_requires_exact_committed_effects(self):
        self.context.effects.execute_once('effect', 'call', {}, lambda: 'done')
        token, observation = self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                               {'kind': 'ok', 'value': {'answer': 42}})
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
                                                       authority_lock=self.lock, captured_return=token)
        self.assertEqual(self.kernel.get('job').state, 'running')
        self.assertEqual(self.facts(), [])

    def test_boundary_decision_rejects_changed_value_and_stop(self):
        token, observation = self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                               {'kind': 'ok', 'value': {'answer': 42}})
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease,
                self.candidate(observation, {'answer': 43}), authority_lock=self.lock, captured_return=token)
        self.stopped.set()
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease,
                self.candidate(observation), authority_lock=self.lock, captured_return=token)
        self.assertEqual(self.kernel.get('job').state, 'running')
        self.assertEqual(self.facts(), [])

    def _fork_boundary_attempt(self, operation):
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            try:
                operation()
            except BaseException as exc:
                os.write(write_fd, (type(exc).__name__ + ': ' + str(exc)).encode())
            else:
                os.write(write_fd, b'UNEXPECTED SUCCESS')
            finally:
                os.close(write_fd)
                os._exit(0)
        os.close(write_fd)
        try:
            ready, _, _ = select.select([read_fd], [], [], 5)
            if not ready:
                os.kill(pid, 9)
                self.fail('fork child did not finish')
            message = os.read(read_fd, 4096).decode()
        finally:
            os.close(read_fd)
            os.waitpid(pid, 0)
        self.assertIn('StorageIsolationError', message)
        self.assertIn('another process or connection', message)

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires POSIX fork')
    def test_boundary_fork_rejects_inherited_and_new_child_owner(self):
        def capture():
            self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                              {'kind': 'ok', 'value': 42})
        self._fork_boundary_attempt(capture)
        def register_and_capture():
            owner = self.kernel._register_handler_completion_owner(self.lease, self.active, self.stopped)
            self.kernel._capture_owned_return(owner, self.lease, self.context,
                                              {'kind': 'ok', 'value': 42})
        self._fork_boundary_attempt(register_and_capture)
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])
        self.assertEqual(self.facts(), [])

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires POSIX fork')
    def test_boundary_fork_after_capture_cannot_commit_inherited_capability(self):
        token, observation = self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                               {'kind': 'ok', 'value': {'answer': 42}})
        candidate = self.candidate(observation)
        self._fork_boundary_attempt(lambda: self.kernel._complete_owned_handler_result(
            self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token))
        self._fork_boundary_attempt(lambda: self.kernel._complete_result(
            self.lease, candidate, timeout_seconds=.1, handler_owner=self.owner, captured_return=token))
        self.assertEqual(self.kernel.get('job').state, 'running')
        self.assertEqual(self.facts(), [])
        self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate,
                                                   authority_lock=self.lock, captured_return=token)
        self.assertEqual(self.kernel.get('job').state, 'succeeded')

    def test_boundary_rejects_replaced_kernel_connection(self):
        token, observation = self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                               {'kind': 'ok', 'value': {'answer': 42}})
        candidate = self.candidate(observation)
        connection = self.kernel._connection
        self.kernel._connection = object()
        try:
            with self.assertRaisesRegex(StorageIsolationError, 'another process or connection'):
                self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                                                  {'kind': 'ok', 'value': 42})
            with self.assertRaisesRegex(StorageIsolationError, 'another process or connection'):
                self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate,
                    authority_lock=self.lock, captured_return=token)
        finally:
            self.kernel._connection = connection
        self.assertEqual(self.kernel.get('job').state, 'running')
        self.assertEqual(self.facts(), [])

    def test_original_capture_and_decision_are_atomic_and_immutable(self):
        token, observation = self.capture()
        candidate = self.candidate(observation)
        result = self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate,
            authority_lock=self.lock, captured_return=token)
        self.assertEqual(result.result.to_dict(), candidate.to_dict())
        authority = self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
        self.assertEqual(authority['return']['sample'], observation.sample.to_dict())
        self.assertIsNone(self.kernel._get_completion_delivery_authority('absent', timeout_seconds=.5))
        registration, raw, decision, budget, clock = self.facts()[0]
        self.assertEqual(json.loads(registration)['intent_id'], 'intent')
        fact = json.loads(raw)
        self.assertEqual(fact['sample'], observation.sample.to_dict())
        self.assertEqual(fact['envelope'], observation.envelope.to_dict())
        self.assertEqual(fact['outcome']['value'], {'answer': 42})
        self.assertEqual(json.loads(decision), candidate.to_dict())
        self.assertIsInstance(json.loads(budget), dict)
        self.assertIsInstance(json.loads(clock), dict)
        with self.assertRaises(sqlite3.DatabaseError):
            self.kernel._connection.execute('INSERT OR REPLACE INTO kernel_completion_delivery_authority SELECT * FROM kernel_completion_delivery_authority')

    def test_reader_rejects_oversized_or_malformed_fact(self):
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_completion_delivery_authority SET return_json=?', ('[' * 2000 + '0' + ']' * 2000,))
        with self.assertRaises(StorageIsolationError):
            self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)

    def test_reader_rejects_canonical_empty_objects_and_mismatched_bindings(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.row_factory = sqlite3.Row
            authority = dict(db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchone())
            old_intent = db.execute('SELECT journal_incarnation_id FROM kernel_completion_intents').fetchone()[0]
            old_terminal = db.execute('SELECT result_json FROM kernel_executions WHERE execution_id=?', ('job',)).fetchone()[0]
            old_decision = db.execute('SELECT decision_json FROM kernel_completion_authority').fetchone()[0]
            old_marker = db.execute('SELECT lease_json FROM kernel_completion_admissions').fetchone()[0]
            old_store = db.execute('SELECT store_id FROM kernel_store_identity').fetchone()[0]
        cases = []
        for column in ('registration_json', 'return_json', 'decision_json', 'decision_budget_json', 'decision_clock_json'):
            cases.append(('empty ' + column, 'kernel_completion_delivery_authority', column, '{}', authority[column]))
        def changed(column, change):
            value = json.loads(authority[column])
            change(value)
            return encode_json(value)
        cases.extend([
            ('registration identity', 'kernel_completion_delivery_authority', 'registration_json', changed('registration_json', lambda v: v.update(execution_id='other')), authority['registration_json']),
            ('registration incarnation', 'kernel_completion_delivery_authority', 'registration_json', changed('registration_json', lambda v: v.update(journal_incarnation_id='other')), authority['registration_json']),
            ('return lease', 'kernel_completion_delivery_authority', 'return_json', changed('return_json', lambda v: v['lease'].update(owner='other')), authority['return_json']),
            ('return sample', 'kernel_completion_delivery_authority', 'return_json', changed('return_json', lambda v: v['sample'].update(wall_at=v['sample']['wall_at'] + 1)), authority['return_json']),
            ('return view', 'kernel_completion_delivery_authority', 'return_json', changed('return_json', lambda v: v['view'].update(remaining_work_seconds=1)), authority['return_json']),
            ('return value', 'kernel_completion_delivery_authority', 'return_json', changed('return_json', lambda v: v['outcome'].update(value={'changed': True})), authority['return_json']),
            ('decision identity', 'kernel_completion_delivery_authority', 'decision_json', changed('decision_json', lambda v: v.update(execution_id='other')), authority['decision_json']),
            ('decision value', 'kernel_completion_delivery_authority', 'decision_json', changed('decision_json', lambda v: v.update(value={'changed': True})), authority['decision_json']),
            ('decision budget', 'kernel_completion_delivery_authority', 'decision_budget_json', changed('decision_budget_json', lambda v: v['checkpoint'].update(wall_at=v['checkpoint']['wall_at'] + 1)), authority['decision_budget_json']),
            ('decision clock', 'kernel_completion_delivery_authority', 'decision_clock_json', changed('decision_clock_json', lambda v: v.update(wall_at=v['wall_at'] + 1)), authority['decision_clock_json']),
            ('registered journal', 'kernel_completion_intents', 'journal_incarnation_id', 'other', old_intent),
            ('terminal decision', 'kernel_executions', 'result_json', '{}', old_terminal),
            ('authority decision', 'kernel_completion_authority', 'decision_json', '{}', old_decision),
            ('claim marker', 'kernel_completion_admissions', 'lease_json', '{}', old_marker),
            ('kernel identity', 'kernel_store_identity', 'store_id', 'other-store', old_store),
        ])
        for name, table, column, bad, original in cases:
            with self.subTest(name=name):
                with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                    db.execute(f'UPDATE {table} SET {column}=?', (bad,))
                try:
                    with self.assertRaises(StorageIsolationError):
                        self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
                finally:
                    with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                        db.execute(f'UPDATE {table} SET {column}=?', (original,))
        self.assertEqual('intent', self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)['registration']['intent_id'])

    def test_changed_result_or_revocation_rolls_back_everything(self):
        token, observation = self.capture()
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation, {'wrong': True}), authority_lock=self.lock, captured_return=token)
        self.active.clear()
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())
        self.assertEqual('running', self.kernel.get('job').state)

    def test_renewal_before_capture_retains_registration_and_return_leases(self):
        original = self.lease
        self.lease = self.kernel.renew(original, lease_seconds=60)
        self.context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.budget)
        self.addCleanup(self.context.close)
        self.owner = self.kernel._register_handler_completion_owner(self.lease, self.active, self.stopped)
        self.addCleanup(self.kernel._release_handler_completion_owner, self.owner)
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
            authority_lock=self.lock, captured_return=token)
        authority = self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
        self.assertEqual(json.loads(authority['registration']['lease_json']), original.to_dict())
        self.assertEqual(authority['return']['lease'], self.lease.to_dict())

    def test_renewal_or_cancellation_after_capture_cannot_commit_old_lease(self):
        token, observation = self.capture()
        self.kernel.renew(self.lease, lease_seconds=60)
        with self.assertRaises((StaleFenceError, StorageIsolationError)):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())

    def test_stop_arriving_at_precommit_leaves_no_fact(self):
        token, observation = self.capture()
        candidate = self.candidate(observation)
        original = self.kernel._validate_result
        def stop_after_validation(*args, **kwargs):
            value = original(*args, **kwargs)
            self.stopped.set()
            return value
        with patch.object(self.kernel, '_validate_result', side_effect=stop_after_validation):
            with self.assertRaises(StorageIsolationError):
                self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())
        self.assertEqual('running', self.kernel.get('job').state)

    def test_cancellation_wins_over_captured_return(self):
        token, observation = self.capture()
        candidate = self.candidate(observation)
        self.kernel.cancel('job', lease=self.lease, reason='cancel')
        with self.assertRaises((StaleFenceError, StorageIsolationError, InvalidStateTransitionError)):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())
        self.assertEqual('cancelled', self.kernel.get('job').state)

    def test_cancellation_wins_over_boundary_return_capability(self):
        token, observation = self.kernel._capture_owned_return(
            self.owner, self.lease, self.context, {'kind': 'ok', 'value': {'answer': 42}})
        candidate = self.candidate(observation)
        self.kernel.cancel('job', lease=self.lease, reason='cancel')
        with self.assertRaises((StaleFenceError, StorageIsolationError, InvalidStateTransitionError)):
            self.kernel._complete_owned_handler_result(
                self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())
        self.assertEqual('cancelled', self.kernel.get('job').state)

    def test_lost_commit_ack_leaves_full_authority_and_terminal_result(self):
        token, observation = self.capture()
        candidate = self.candidate(observation)
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        self.assertEqual('succeeded', self.kernel.get('job').state)
        self.assertEqual(json.loads(self.facts()[0][2]), candidate.to_dict())
        self.assertEqual(self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)['decision'], candidate.to_dict())

    def test_independent_witness_detects_coherent_fact_edit_and_preserves_extra_fields(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint
        token, observation = self.kernel._capture_owned_completion(self.owner, self.lease, self.context,
            {'kind': 'ok', 'value': {'answer': 42}, 'effect_ids': [], 'extension': {'retained': True}})
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        original = self.facts()[0][1]
        fact = json.loads(original)
        self.assertEqual(fact['outcome']['extension'], {'retained': True})
        fact['envelope']['constraints'][0]['deadline_at'] += 1000
        envelope = BudgetEnvelope.from_dict(fact['envelope'])
        retained = envelope.recheckpoint(sample=ClockCheckpoint.from_dict(fact['sample']))
        fact['view'] = retained.view(sample=retained.checkpoint).to_dict()
        for table, column, bad, original_value in (
                ('kernel_completion_delivery_authority', 'return_json', encode_json(fact), original),
                ('kernel_completion_return_witness', 'return_json', '{}', original),
                ('kernel_completion_return_witness', 'lease_json', '{}', encode_json(self.lease.to_dict()))):
            with self.subTest(table=table, column=column):
                with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                    db.execute(f'UPDATE {table} SET {column}=?', (bad,))
                try:
                    with self.assertRaises(StorageIsolationError):
                        self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
                finally:
                    with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                        db.execute(f'UPDATE {table} SET {column}=?', (original_value,))
        with self.assertRaises(sqlite3.DatabaseError):
            self.kernel._connection.execute('INSERT OR REPLACE INTO kernel_completion_return_witness SELECT * FROM kernel_completion_return_witness')
        self.assertEqual(self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)['return']['outcome']['extension'], {'retained': True})

    def test_later_budget_tightening_does_not_rewrite_original_return(self):
        from dataclasses import replace
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        token, observation = self.capture()
        tightened = replace(self.budget, constraints=tuple(replace(c, deadline_at=c.deadline_at - 3)
            if c.origin_id == 'execution:job' else c for c in self.budget.constraints))
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_execution_limits SET envelope_json=? WHERE execution_id=?', (encode_json(tightened.to_dict()), 'job'))
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        result = self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
        self.assertEqual(result['return']['envelope'], observation.envelope.to_dict())
        self.assertLess(result['decision_budget']['constraints'][0]['deadline_at'], result['return']['envelope']['constraints'][0]['deadline_at'])

    def test_constraint_lineage_and_clock_domains(self):
        from dataclasses import replace
        from dispatcher_sdk.execution_kernel.budget import DeadlineConstraint, sample_clock
        sample = sample_clock()
        original_constraint = replace(self.budget.constraints[0], reserve_seconds=2)
        original = replace(self.budget, constraints=(original_constraint,))
        validate = self.kernel._assert_completion_budget_lineage
        extra = DeadlineConstraint('parent:extra', 'parent', original_constraint.deadline_at - 1, 1)
        valid = replace(original, constraints=(replace(original_constraint,
            deadline_at=original_constraint.deadline_at - 1, reserve_seconds=3), extra))
        valid = valid.with_clock_floor(original.recheckpoint(sample=sample).checkpoint)
        validate(original, valid, 'job', sample, sample)
        cases = (
            replace(original, constraints=()),
            replace(original, constraints=(replace(original_constraint, deadline_at=original_constraint.deadline_at + 1),)),
            replace(original, constraints=(replace(original_constraint, reserve_seconds=1),)),
            replace(original, constraints=(replace(original_constraint, source='parent'),)),
        )
        for decision in cases:
            with self.subTest(decision=decision), self.assertRaises(ValueError):
                validate(original, decision, 'job', sample, sample)
        with self.assertRaises(ValueError):
            validate(original, valid, 'job', sample, replace(sample, domain_id='different-domain'))

    def test_write_rejects_extended_captured_deadline(self):
        from dataclasses import replace
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        token, observation = self.capture()
        extended = replace(self.budget, constraints=tuple(replace(c, deadline_at=c.deadline_at + 120)
            for c in self.budget.constraints))
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_execution_limits SET envelope_json=? WHERE execution_id=?', (encode_json(extended.to_dict()), 'job'))
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
                authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())

    def test_advanced_return_floor_is_preserved_and_reader_rejects_rollback(self):
        from dataclasses import replace
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint
        checkpoint = self.context._budget_envelope.checkpoint
        self.context._budget_envelope = replace(self.context._budget_envelope,
            checkpoint=replace(checkpoint, wall_at=checkpoint.wall_at + 3))
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
            authority_lock=self.lock, captured_return=token)
        authority = self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
        decision_clock = ClockCheckpoint.from_dict(authority['decision_clock'])
        projected = observation.envelope.recheckpoint(sample=observation.sample).recheckpoint(sample=decision_clock)
        decision = BudgetEnvelope.from_dict(authority['decision_budget'])
        self.assertGreaterEqual(decision.view(sample=decision_clock).observed_at, projected.checkpoint.wall_at)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            budget = authority['decision_budget']
            clock = authority['decision_clock']
            budget['checkpoint']['wall_at'] -= 10
            clock['wall_at'] -= 10
            db.execute('UPDATE kernel_completion_delivery_authority SET decision_budget_json=?,decision_clock_json=?',
                (encode_json(budget), encode_json(clock)))
            db.execute('UPDATE kernel_completion_authority SET budget_json=?,clock_json=?',
                (encode_json(budget), encode_json(clock)))
        with self.assertRaises(StorageIsolationError):
            self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)

    def test_projected_return_floor_rejects_decision_after_deadline_and_rolls_back(self):
        from dataclasses import replace
        token, observation = self.capture()
        original = self.kernel._handler_completion_owners[self.owner][4][token]
        fact = json.loads(original)
        # This fault injection models an advanced trusted return floor whose
        # later projection has crossed the work deadline.
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint
        envelope = BudgetEnvelope.from_dict(fact['envelope'])
        sample = ClockCheckpoint.from_dict(fact['sample'])
        cutoff = min(item.work_deadline_at for item in envelope.constraints)
        fact['envelope']['checkpoint']['wall_at'] = cutoff + 1
        altered = BudgetEnvelope.from_dict(fact['envelope']).recheckpoint(sample=sample)
        fact['view'] = altered.view(sample=altered.checkpoint).to_dict()
        fact['completed_at'] = altered.checkpoint.wall_at
        self.kernel._handler_completion_owners[self.owner][4][token] = encode_json(fact)
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
                authority_lock=self.lock, captured_return=token)
        self.assertEqual([], self.facts())
        self.assertEqual('running', self.kernel.get('job').state)

    def test_reader_rejects_consistent_decision_budget_corruption(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation),
            authority_lock=self.lock, captured_return=token)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            raw = db.execute('SELECT decision_budget_json FROM kernel_completion_delivery_authority').fetchone()[0]
            clock = db.execute('SELECT decision_clock_json FROM kernel_completion_delivery_authority').fetchone()[0]
        for kind in ('missing', 'extended', 'source', 'domain'):
            with self.subTest(kind=kind):
                altered = json.loads(raw)
                altered_clock = json.loads(clock)
                if kind == 'missing':
                    altered['constraints'] = []
                elif kind == 'extended':
                    altered['constraints'][0]['deadline_at'] += 120
                elif kind == 'source':
                    altered['constraints'][0]['source'] = 'parent'
                else:
                    altered['checkpoint']['domain_id'] = 'another-domain'
                    altered_clock['domain_id'] = 'another-domain'
                encoded, encoded_clock = encode_json(altered), encode_json(altered_clock)
                with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                    db.execute('UPDATE kernel_completion_delivery_authority SET decision_budget_json=?,decision_clock_json=?', (encoded, encoded_clock))
                    db.execute('UPDATE kernel_completion_authority SET budget_json=?,clock_json=?', (encoded, encoded_clock))
                try:
                    with self.assertRaises(StorageIsolationError):
                        self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5)
                finally:
                    with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                        db.execute('UPDATE kernel_completion_delivery_authority SET decision_budget_json=?,decision_clock_json=?', (raw, clock))
                        db.execute('UPDATE kernel_completion_authority SET budget_json=?,clock_json=?', (raw, clock))

    def test_terminal_failure_rolls_back_both_witnesses(self):
        token, observation = self.capture()
        candidate = self.candidate(observation)
        time.sleep(.025)
        with patch.object(self.kernel, '_terminal', side_effect=RuntimeError('injected terminal failure')):
            with self.assertRaisesRegex(RuntimeError, 'terminal failure'):
                self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchall())
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_return_witness').fetchall())
            self.assertEqual('running', db.execute("SELECT state FROM kernel_executions WHERE execution_id='job'").fetchone()[0])
        # Rollback retains the later clock floor, so this original return
        # cannot be replayed as if the later observation had not happened.
        with self.assertRaises(StorageIsolationError):
            self.kernel._complete_owned_handler_result(self.owner, self.lease, candidate, authority_lock=self.lock, captured_return=token)
        self.assertIsNone(self.kernel._get_completion_delivery_authority('intent', timeout_seconds=.5))

    def test_v16_copy_preserves_unbound_authority_without_inventing_witness(self):
        token, observation = self.capture()
        self.kernel._complete_owned_handler_result(self.owner, self.lease, self.candidate(observation), authority_lock=self.lock, captured_return=token)
        source, target = self.root / 'real-v16', self.root / 'upgraded-v17'
        with contextlib.closing(sqlite3.connect(self.path)) as original, original, contextlib.closing(sqlite3.connect(source)) as db, db:
            original.backup(db)
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            for idx_name in sorted(KERNEL_V20_INDEXES):
                db.execute(f'DROP INDEX IF EXISTS {idx_name}')
            db.execute('DROP TABLE kernel_budget_sample_receipts')
            db.execute('DROP TABLE kernel_copied_legacy_witness')
            db.execute('DROP TABLE kernel_completion_return_witness')
            db.execute('DROP TABLE kernel_schema_meta')
            db.execute(_schema_statement_for('kernel_schema_meta', KERNEL_SCHEMA_V16))
            db.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',16)")
            validate_kernel_schema_v16(db)
            old = db.execute('SELECT return_json FROM kernel_completion_delivery_authority').fetchone()[0]
        with maintenance_lease(source, 'tests', 'v16-copy') as lease:
            report = upgrade_storage(source, target, lease=lease)
        self.assertEqual((16, KERNEL_STORAGE_SCHEMA_VERSION), (report['source_version'], report['target_version']))
        with contextlib.closing(sqlite3.connect(target)) as db, db:
            self.assertEqual(old, db.execute('SELECT return_json FROM kernel_completion_delivery_authority').fetchone()[0])
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_return_witness').fetchall())
        with SQLiteKernel(target) as migrated:
            with self.assertRaises(StorageIsolationError):
                migrated._get_completion_delivery_authority('intent', timeout_seconds=.5)

    def test_v15_copy_does_not_infer_return_fact(self):
        source, target = self.root / 'v15', self.root / 'v16'
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            db.executescript(KERNEL_SCHEMA_V15)
            db.execute("INSERT INTO kernel_completion_intents VALUES('old','old',1,1,'lease','store','runtime','/journal','incarnation')")
        with maintenance_lease(source, 'tests', 'v15-copy') as lease:
            report = upgrade_storage(source, target, lease=lease)
        self.assertEqual((15, KERNEL_STORAGE_SCHEMA_VERSION), (report['source_version'], report['target_version']))
        with contextlib.closing(sqlite3.connect(target)) as db, db:
            self.assertEqual(db.execute('SELECT intent_id FROM kernel_completion_intents').fetchall(), [('old',)])
            self.assertEqual(db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchall(), [])


if __name__ == '__main__':
    unittest.main()
