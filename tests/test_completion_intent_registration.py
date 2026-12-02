"""Real Kernel storage checks for private pre-entry intent registration."""
import contextlib
import json
import os
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import CASConflictError, StaleFenceError, StorageIsolationError


class CompletionIntentRegistrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel.sqlite3'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.op_timeout = 5.0 if os.name == 'nt' else .5
        self.lease_seconds = 300 if os.name == 'nt' else None
        self.command = ExecutionCommandV2('job', 'job', 'intent', 'intent', None,
                                          'work', 1, RetryPolicy(), 30, {})
        self.kernel.submit(self.command)
        self.lease = self.kernel.claim_and_start('owner', execution_id='job', lease_seconds=self.lease_seconds)
        self.fields = dict(intent_id='intent-1', kernel_store_id=self.kernel._completion_clock_store_id,
                           runtime_source_id='runtime-1', journal_path=str(Path(self.tmp.name) / 'journal.db'),
                           journal_incarnation_id='journal-incarnation-1', timeout_seconds=self.op_timeout)

    def test_exact_idempotence_conflicts_and_read_after_cancel(self):
        before = self.kernel.get('job').to_dict()
        self.kernel._register_completion_intent(self.lease, **self.fields)
        self.kernel._register_completion_intent(self.lease, **self.fields)
        self.assertEqual(before, self.kernel.get('job').to_dict())
        row = self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout)
        self.assertEqual(row['kernel_store_id'], self.fields['kernel_store_id'])
        self.assertEqual(row['journal_incarnation_id'], self.fields['journal_incarnation_id'])
        with self.assertRaises(CASConflictError):
            self.kernel._register_completion_intent(self.lease, **{**self.fields, 'journal_incarnation_id': 'other'})
        with self.assertRaises(CASConflictError):
            self.kernel._register_completion_intent(self.lease, **{**self.fields, 'intent_id': 'different'})
        self.kernel.cancel('job', lease=self.lease, reason='cancel')
        with self.assertRaises(StaleFenceError):
            self.kernel._register_completion_intent(self.lease, **self.fields)
        self.assertEqual(row, self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout))

    def test_registration_commit_interruption_remains_exactly_inspectable(self):
        interruption = KeyboardInterrupt('after commit')
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=interruption):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.kernel._register_completion_intent(self.lease, **self.fields)
        self.assertIs(caught.exception, interruption)
        self.kernel.close()
        reopened = SQLiteKernel(self.path)
        self.addCleanup(reopened.close)
        row = reopened._get_completion_intent('intent-1', timeout_seconds=self.op_timeout)
        self.assertEqual(row['lease_json'], json.dumps(
            self.lease.to_dict(), ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False))
        self.assertEqual(row['kernel_store_id'], self.fields['kernel_store_id'])

    def test_precommit_expiry_rolls_back_registration(self):
        original = self.kernel._advance_clock
        calls = []
        def expire_on_recheck(connection):
            calls.append(None)
            return original(connection) if len(calls) == 1 else self.lease.expires_at + 1
        with patch.object(self.kernel, '_advance_clock', side_effect=expire_on_recheck):
            with self.assertRaises(StaleFenceError):
                self.kernel._register_completion_intent(self.lease, **self.fields)
        self.assertIsNone(self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout))

    def test_registration_after_real_handler_entry_and_repreparation_is_rejected(self):
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(
            30, origin_id='execution:job')
        self.kernel.confirm_handler_entry(self.lease, envelope)
        with self.assertRaisesRegex(StorageIsolationError, 'pre-entry'):
            self.kernel._register_completion_intent(self.lease, **self.fields)
        # A subsequent preparation may change confirmed back to pending;
        # that state must not be mistaken for proof of no prior entry.
        self.kernel._prepare_execution_budget(self.lease, timeout_seconds=self.op_timeout, pending=True)
        with self.assertRaisesRegex(StorageIsolationError, 'pre-entry'):
            self.kernel._register_completion_intent(self.lease, **self.fields)
        self.assertIsNone(self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout))

    def test_exact_existing_registration_can_be_reconciled_after_entry(self):
        self.kernel._register_completion_intent(self.lease, **self.fields)
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(
            30, origin_id='execution:job')
        self.kernel.confirm_handler_entry(self.lease, envelope)
        self.kernel._register_completion_intent(self.lease, **self.fields)
        with self.assertRaises(CASConflictError):
            self.kernel._register_completion_intent(
                self.lease, **{**self.fields, 'journal_incarnation_id': 'other'})
        self.assertEqual('journal-incarnation-1', self.kernel._get_completion_intent(
            'intent-1', timeout_seconds=self.op_timeout)['journal_incarnation_id'])

    def test_bounded_pages_and_stale_lease(self):
        self.kernel._register_completion_intent(self.lease, **self.fields)
        other_command = replace(self.command, execution_id='other', idempotency_key='other')
        self.kernel.submit(other_command)
        other = self.kernel.claim_and_start('owner', execution_id='other', lease_seconds=self.lease_seconds)
        self.kernel._register_completion_intent(other, **{**self.fields, 'intent_id': 'intent-2'})
        first = self.kernel._list_completion_intents(limit=1, timeout_seconds=self.op_timeout)
        second = self.kernel._list_completion_intents(after_rowid=first[0]['scan_rowid'], limit=1, timeout_seconds=self.op_timeout)
        self.assertEqual(['intent-1', 'intent-2'], [first[0]['intent_id'], second[0]['intent_id']])
        self.assertEqual([], self.kernel._list_completion_intents(after_rowid=second[0]['scan_rowid'], limit=1, timeout_seconds=self.op_timeout))
        with self.assertRaises(StaleFenceError):
            self.kernel._register_completion_intent(replace(other, fence=other.fence + 1),
                                                    **{**self.fields, 'intent_id': 'stale'})

    def test_rejects_foreign_store_and_noncanonical_path(self):
        with self.assertRaises(CASConflictError):
            self.kernel._register_completion_intent(self.lease, **{**self.fields, 'kernel_store_id': 'foreign'})
        for path in ('relative-journal', '/tmp/../tmp/journal'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.kernel._register_completion_intent(self.lease, **{**self.fields, 'journal_path': path})
        self.assertIsNone(self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout))

    def test_oversized_numeric_head_reports_error_and_does_not_starve_later_row(self):
        self.kernel._register_completion_intent(self.lease, **self.fields)
        self.kernel.submit(replace(self.command, execution_id='later', idempotency_key='later'))
        later = self.kernel.claim_and_start('owner', execution_id='later', lease_seconds=self.lease_seconds)
        self.kernel._register_completion_intent(later, **{**self.fields, 'intent_id': 'intent-2'})
        for field in ('attempt', 'fence'):
            with self.subTest(field=field):
                with contextlib.closing(sqlite3.connect(self.path)) as connection, connection:
                    connection.execute('PRAGMA ignore_check_constraints=ON')
                    connection.execute(f'UPDATE kernel_completion_intents SET {field}=? WHERE intent_id=?',
                                       ('x' * (2 * 1024 * 1024), 'intent-1'))
                first = self.kernel._list_completion_intents(limit=1, timeout_seconds=self.op_timeout)
                self.assertEqual(first[0]['error'], 'malformed_or_oversized')
                self.assertEqual(set(first[0]), {'scan_rowid', 'error'})
                second = self.kernel._list_completion_intents(after_rowid=first[0]['scan_rowid'],
                                                               limit=1, timeout_seconds=self.op_timeout)
                self.assertEqual(second[0]['intent_id'], 'intent-2')
                with self.assertRaises(StorageIsolationError):
                    self.kernel._get_completion_intent('intent-1', timeout_seconds=self.op_timeout)
                with self.assertRaises(CASConflictError):
                    self.kernel._register_completion_intent(self.lease, **self.fields)
                with contextlib.closing(sqlite3.connect(self.path)) as connection, connection:
                    connection.execute(f'UPDATE kernel_completion_intents SET {field}=? WHERE intent_id=?',
                                       (getattr(self.lease, field), 'intent-1'))


if __name__ == '__main__':
    unittest.main()
