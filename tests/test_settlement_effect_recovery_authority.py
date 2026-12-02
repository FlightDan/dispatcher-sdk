"""Legacy settlement replay cannot appropriate a new delivery claim."""
import contextlib

import concurrent.futures
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import (LegacySettlementAuthorityUnknown,
                                                      StaleFenceError, StorageIsolationError)


def handler(payload, context):
    return payload


handler.__execution_kernel_revision__ = 'legacy-effect-recovery-v1'


class SettlementEffectRecoveryAuthorityTests(unittest.TestCase):
    def recover_settled(self, runtime):
        deadline = time.monotonic() + (5.0 if os.name == 'nt' else 2.0)
        reports = ()
        while (remaining := deadline - time.monotonic()) > 0:
            reports = runtime.recover_completions(timeout_seconds=min(2.0, remaining))
            if not any(report.get('state') == 'pending' for report in reports):
                return reports
            time.sleep(.02)
        return reports

    def test_committed_park_replays_only_its_original_pending_receipt_after_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite'
            with Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread') as runtime:
                runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                                               correlation_id='job', timeout_seconds=30, payload={}))
                lease = runtime.kernel.claim_and_start('owner', execution_id='job')
                runtime.kernel.prepare_effect(lease, effect_id='effect', name='publish', request={})
                journal = runtime._settlement_journal
                admission = runtime._pending_settlements.acquire()
                try:
                    with patch.object(journal, 'settle', side_effect=TimeoutError('original journal contention')):
                        completed = runtime._settle_outcome(runtime.kernel.get('job'), lease,
                            {'kind': 'recovery_required', 'effect_id': 'effect'}, admission)
                        self.assertEqual('recovery_required', completed.state)
                        original, = journal.inspect('job', timeout_seconds=2)
                        self.assertEqual('pending', original['state'])
                        self.assertIn('original journal contention', runtime._settlement_error)
                finally:
                    runtime._pending_settlements.finish(admission)

            with Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread') as runtime:
                binding = runtime._effect_recovery_receipt_binding(original)
                for effect_id, candidate in [('foreign-effect', binding),
                        ('effect', {**binding, 'receipt_id': '0' * 32}),
                        ('effect', {**binding, 'path': str(path.with_name('other-journal'))})]:
                    self.assertFalse(runtime.kernel._committed_effect_recovery(
                        lease, effect_id, candidate, timeout_seconds=1))
                for altered in (replace(lease, lease_id='different-lease'),
                                replace(lease, expires_at=lease.expires_at + 1)):
                    self.assertFalse(runtime.kernel._committed_effect_recovery(
                        altered, 'effect', binding, timeout_seconds=1))
                with patch.object(runtime.kernel, '_require_effect_recovery',
                                  side_effect=AssertionError('parked execution was mutated again')):
                    reports = self.recover_settled(runtime)
                receipt, = runtime._settlement_journal.inspect('job', timeout_seconds=2)
                self.assertEqual('recovery_required', receipt['state'], reports)
                self.assertEqual(original['deferred'], receipt['deferred'])
                self.assertEqual(original['identity'], receipt['identity'])
                self.assertEqual(completed.revision, runtime.kernel.get('job').revision)

    def test_legacy_record_gets_a_durable_witness_before_parking(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite'
            with Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread') as runtime:
                runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                                               correlation_id='job', timeout_seconds=30, payload={}))
                lease = runtime.kernel.claim_and_start('owner', execution_id='job')
                runtime.kernel.prepare_effect(lease, effect_id='effect', name='publish', request={})
                journal = runtime._settlement_journal
                journal.record(lease, {'kind': 'recovery_required', 'outcome': {'effect_id': 'effect'}},
                               timeout_seconds=2)
                settle = journal.settle

                def lose_ack(record, state, evidence, **options):
                    if state == 'recovery_required':
                        raise TimeoutError('lost after committed park')
                    return settle(record, state, evidence, **options)

                with patch.object(journal, 'settle', side_effect=lose_ack):
                    deadline = time.monotonic() + (5.0 if os.name == 'nt' else 2.0)
                    while (remaining := deadline - time.monotonic()) > 0:
                        runtime.recover_completions(timeout_seconds=min(2.0, remaining))
                        current_pending, = journal.inspect('job', timeout_seconds=2)
                        if (runtime._effect_recovery_receipt_binding(current_pending) is not None
                                and runtime.kernel.get('job').state == 'recovery_required'):
                            break
                        time.sleep(.02)
                pending, = journal.inspect('job', timeout_seconds=2)
                self.assertEqual('pending', pending['state'])
                self.assertIsNotNone(runtime._effect_recovery_receipt_binding(pending))
                self.assertEqual('recovery_required', runtime.kernel.get('job').state)

            with Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread') as runtime:
                self.recover_settled(runtime)
                receipt, = runtime._settlement_journal.inspect('job', timeout_seconds=2)
                self.assertEqual('recovery_required', receipt['state'])

    def test_foreground_recovery_revocation_before_commit_rolls_back(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite')
            try:
                kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None,
                                                'work', 1, RetryPolicy(), 30, {}))
                lease = kernel.claim_and_start('owner', execution_id='job')
                kernel.prepare_effect(lease, effect_id='effect', name='publish', request={})
                checks = []

                def authority():
                    checks.append(True)
                    if len(checks) > 1:
                        raise RuntimeError('revoked before commit')

                with self.assertRaisesRegex(RuntimeError, 'revoked before commit'):
                    kernel._require_effect_recovery(lease, 'effect', timeout_seconds=1,
                                                    authority_check=authority)
                self.assertGreaterEqual(len(checks), 2)
                self.assertEqual('running', kernel.get('job').state)
                self.assertEqual('prepared', kernel.get_effect('effect').state)
                self.assertEqual('recovery_required',
                                 kernel.require_effect_recovery(lease, 'effect').state)
            finally:
                kernel.close()

    def test_replay_preserves_marked_or_registered_claim_and_legacy_behavior(self):
        for mode in ('marked', 'registered', 'legacy'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                                             isolation_mode='thread')
                try:
                    command = runtime.command('work', execution_id='job', idempotency_key='job',
                                              correlation_id='job', timeout_seconds=30, payload={})
                    runtime.submit(command)
                    args = {'completion_admission_version': 1} if mode == 'marked' else {}
                    lease = runtime.kernel.claim_and_start('owner', execution_id='job', **args)
                    runtime.kernel.prepare_effect(lease, effect_id='effect', name='publish', request={})
                    if mode == 'registered':
                        runtime.kernel._register_completion_intent(
                            lease, intent_id='intent', kernel_store_id=runtime.kernel._completion_clock_store_id,
                            runtime_source_id='source', journal_path=str(Path(directory) / 'separate-journal'),
                            journal_incarnation_id='incarnation', timeout_seconds=2)
                    runtime._settlement_journal.record(lease, {
                        'kind': 'recovery_required', 'outcome': {'effect_id': 'effect'}}, timeout_seconds=2)
                    reports = self.recover_settled(runtime)
                    current = runtime.kernel.get('job')
                    if mode == 'legacy':
                        self.assertEqual('recovery_required', current.state, reports)
                    else:
                        self.assertEqual('running', current.state, reports)
                        self.assertTrue(any(report.get('state') == 'unknown' for report in reports), reports)
                        receipt = runtime._settlement_journal.inspect('job', timeout_seconds=2)
                        self.assertTrue(any(item['state'] == 'pending' for item in receipt), receipt)
                finally:
                    runtime.close()

    def test_recovery_and_registration_serialize_on_independent_connections(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite'
            first, second = SQLiteKernel(path), SQLiteKernel(path)
            try:
                for number in range(4):
                    name = f'job-{number}'
                    first.submit(ExecutionCommandV2(name, name, 'registry', 'corr', None,
                                                     'work', 1, RetryPolicy(), 30, {}))
                    lease = first.claim_and_start('owner', execution_id=name)
                    first.prepare_effect(lease, effect_id='effect-' + name, name='publish', request={})
                    gate = threading.Barrier(2)

                    def register():
                        gate.wait(timeout=5)
                        try:
                            second._register_completion_intent(
                                lease, intent_id='intent-' + name, kernel_store_id=first._completion_clock_store_id,
                                runtime_source_id='source', journal_path=str(Path(directory) / 'journal'),
                                journal_incarnation_id='incarnation', timeout_seconds=2)
                            return 'registered'
                        except (StaleFenceError, StorageIsolationError):
                            return 'rejected'

                    def recover():
                        gate.wait(timeout=5)
                        try:
                            first._require_effect_recovery(lease, 'effect-' + name,
                                                           timeout_seconds=2, settlement=True)
                            return 'recovered'
                        except (StaleFenceError, LegacySettlementAuthorityUnknown):
                            return 'rejected'

                    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                        registration, recovery = pool.submit(register), pool.submit(recover)
                        observed = registration.result(timeout=5), recovery.result(timeout=5)
                    self.assertIn(observed, {('registered', 'rejected'), ('rejected', 'recovered')})
                    self.assertEqual('running' if observed[0] == 'registered' else 'recovery_required',
                                     first.get(name).state)
            finally:
                second.close()
                first.close()

    def test_missing_marked_provenance_is_unknown_but_live_handler_can_park_effect(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite'
            kernel = SQLiteKernel(path)
            try:
                kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None,
                                                 'work', 1, RetryPolicy(), 30, {}))
                lease = kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
                kernel.prepare_effect(lease, effect_id='effect', name='publish', request={})
                with contextlib.closing(sqlite3.connect(path)) as connection, connection:
                    connection.execute('DELETE FROM kernel_completion_admissions WHERE execution_id=?', ('job',))
                with self.assertRaises(LegacySettlementAuthorityUnknown):
                    kernel._require_effect_recovery(lease, 'effect', settlement=True)
                self.assertEqual('running', kernel.get('job').state)
                self.assertEqual('recovery_required', kernel.require_effect_recovery(lease, 'effect').state)
            finally:
                kernel.close()

    def test_already_parked_state_does_not_authenticate_unrelated_receipt(self):
        for marked in (False, True):
            with self.subTest(marked=marked), tempfile.TemporaryDirectory() as directory:
                runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                                             isolation_mode='thread')
                try:
                    runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                                                   correlation_id='job', timeout_seconds=30, payload={}))
                    args = {'completion_admission_version': 1} if marked else {}
                    lease = runtime.kernel.claim_and_start('owner', execution_id='job', **args)
                    runtime.kernel.prepare_effect(lease, effect_id='actual', name='publish', request={})
                    runtime.kernel.require_effect_recovery(lease, 'actual')
                    runtime._settlement_journal.record(lease, {'kind': 'recovery_required',
                        'outcome': {'effect_id': 'different-nonexistent'}}, timeout_seconds=2)
                    reports = self.recover_settled(runtime)
                    self.assertTrue(any(report.get('state') == 'unknown' for report in reports), reports)
                    receipt = runtime._settlement_journal.inspect('job', timeout_seconds=2)
                    self.assertEqual('pending', receipt[0]['state'])
                    self.assertEqual('actual', runtime.kernel.get('job').recovery_effect_id)
                finally:
                    runtime.close()


if __name__ == '__main__':
    unittest.main()
