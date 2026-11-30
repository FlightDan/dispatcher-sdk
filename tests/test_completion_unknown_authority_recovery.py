"""Deferred journal data cannot confer result or supervisor authority."""
import contextlib
import tempfile
import json
import sqlite3
from dataclasses import replace
import time
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
from tests.test_execution_kernel_v2_sqlite import make_command, make_result


def handler(payload, context):
    return payload


class CompletionUnknownAuthorityTests(unittest.TestCase):
    def test_recovery_waits_for_exact_host_authenticated_kernel_decision(self):
        with tempfile.TemporaryDirectory() as root:
            proof = {}
            def verify(credential):
                if credential != 'host':
                    raise ValueError('invalid credential')
                return proof
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'echo': handler},
                                         isolation_mode='thread', authority_verifier=verify)
            try:
                kernel = runtime.kernel
                kernel.submit(make_command('x'))
                lease = kernel.claim_and_start('owner', execution_id='x')
                kernel.register_supervisor_obligation(lease)
                result = make_result(kernel, lease)
                budget = BudgetEnvelope((), sample_clock())
                runtime._settlement_journal.record(lease,
                    {'kind': 'completion_time_unknown', 'outcome': {}},
                    evidence={'resolved_result': result.to_dict(), 'budget_envelope': budget.to_dict()})
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                self.assertEqual(kernel.get('x').state, 'running')
                self.assertEqual(kernel.inspect_supervisor_obligations('x')['obligations'][0]['state'], 'unresolved')
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                store = kernel.kernel_store_identity()
                decision = {'kernel_store_id': store, 'lease': lease.to_dict(), 'result': result.to_dict(),
                    'budget_envelope': budget.to_dict(), 'cleanup': 'confirmed', 'cleanup_evidence': 'exact-host-receipt'}
                proof.update(principal='host', expires_at=time.time()+60,
                    permissions=[('x', 'kernel:reconcile_supervisor_result')],
                    supervisor_result_reconciliation=decision)
                committed = kernel.reconcile_supervisor_result('host', lease=lease, result=result,
                    budget_envelope=budget, kernel_store_id=store, cleanup_evidence='exact-host-receipt')
                self.assertEqual(committed.state, 'succeeded')
                # Corruptions model a foreign or incomplete durable decision;
                # neither may be associated with the pending receipt.
                with contextlib.closing(sqlite3.connect(kernel.db_path)) as external, external:
                    saved = external.execute("SELECT resolution_json FROM kernel_supervisor_obligations WHERE execution_id='x'").fetchone()[0]
                    for field, wrong in [('kernel_store_id', 'foreign-store'), ('cleanup_evidence', '')]:
                        corrupt = json.loads(saved)
                        corrupt['decision'][field] = wrong
                        external.execute("UPDATE kernel_supervisor_obligations SET resolution_json=? WHERE execution_id='x'", (json.dumps(corrupt),))
                        external.commit()
                        reports = runtime.recover_completions(timeout_seconds=1)
                        self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                        self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                    external.execute("UPDATE kernel_supervisor_obligations SET resolution_json=? WHERE execution_id='x'", (saved,))
                    external.commit()
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'recorded' for row in reports), reports)
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'recorded')
                self.assertEqual(kernel.get('x').result.to_dict(), result.to_dict())
            finally:
                runtime.close()

    def test_host_decision_with_different_retained_budget_stays_unknown(self):
        with tempfile.TemporaryDirectory() as root:
            proof = {}
            def verify(credential):
                if credential != 'host':
                    raise ValueError('invalid credential')
                return proof
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'echo': handler},
                                         isolation_mode='thread', authority_verifier=verify)
            try:
                kernel = runtime.kernel
                kernel.submit(make_command('x'))
                lease = kernel.claim_and_start('owner', execution_id='x')
                kernel.register_supervisor_obligation(lease)
                result = make_result(kernel, lease)
                budget = BudgetEnvelope((), sample_clock())
                different = replace(budget, checkpoint=replace(budget.checkpoint,
                    wall_at=budget.checkpoint.wall_at + 1))
                runtime._settlement_journal.record(lease,
                    {'kind': 'completion_time_unknown', 'outcome': {}},
                    evidence={'resolved_result': result.to_dict(), 'budget_envelope': different.to_dict()})
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                self.assertEqual(kernel.get('x').state, 'running')
                self.assertEqual(kernel.inspect_supervisor_obligations('x')['obligations'][0]['state'], 'unresolved')
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                store = kernel.kernel_store_identity()
                decision = {'kernel_store_id': store, 'lease': lease.to_dict(), 'result': result.to_dict(),
                    'budget_envelope': budget.to_dict(), 'cleanup': 'confirmed', 'cleanup_evidence': 'exact-host-receipt'}
                proof.update(principal='host', expires_at=time.time()+60,
                    permissions=[('x', 'kernel:reconcile_supervisor_result')],
                    supervisor_result_reconciliation=decision)
                committed = kernel.reconcile_supervisor_result('host', lease=lease, result=result,
                    budget_envelope=budget, kernel_store_id=store, cleanup_evidence='exact-host-receipt')
                self.assertEqual(committed.state, 'succeeded')
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                self.assertEqual(kernel.get('x').result.to_dict(), result.to_dict())
            finally:
                runtime.close()

    def test_host_decision_can_be_reconciled_when_legacy_record_has_no_result(self):
        with tempfile.TemporaryDirectory() as root:
            proof = {}
            def verify(credential):
                if credential != 'host':
                    raise ValueError('invalid credential')
                return proof
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'echo': handler},
                                         isolation_mode='thread', authority_verifier=verify)
            try:
                kernel = runtime.kernel
                kernel.submit(make_command('x'))
                lease = kernel.claim_and_start('owner', execution_id='x')
                kernel.register_supervisor_obligation(lease)
                result = make_result(kernel, lease)
                budget = BudgetEnvelope((), sample_clock())
                runtime._settlement_journal.record(lease,
                    {'kind': 'completion_time_unknown', 'outcome': {}},
                    evidence={'budget_envelope': budget.to_dict()})
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                self.assertEqual(kernel.get('x').state, 'running')
                self.assertEqual(kernel.inspect_supervisor_obligations('x')['obligations'][0]['state'], 'unresolved')
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                store = kernel.kernel_store_identity()
                decision = {'kernel_store_id': store, 'lease': lease.to_dict(), 'result': result.to_dict(),
                    'budget_envelope': budget.to_dict(), 'cleanup': 'confirmed', 'cleanup_evidence': 'exact-host-receipt'}
                proof.update(principal='host', expires_at=time.time()+60,
                    permissions=[('x', 'kernel:reconcile_supervisor_result')],
                    supervisor_result_reconciliation=decision)
                committed = kernel.reconcile_supervisor_result('host', lease=lease, result=result,
                    budget_envelope=budget, kernel_store_id=store, cleanup_evidence='exact-host-receipt')
                self.assertEqual(committed.state, 'succeeded')
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'recorded' for row in reports), reports)
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'recorded')
                self.assertEqual(kernel.get('x').result.to_dict(), result.to_dict())
            finally:
                runtime.close()

    def test_later_attempt_does_not_authenticate_legacy_supervisor_diagnostics(self):
        with tempfile.TemporaryDirectory() as root:
            runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'echo': handler}, isolation_mode='thread')
            try:
                kernel = runtime.kernel
                kernel.submit(make_command('x', attempts=2))
                lease = kernel.claim_and_start('owner', execution_id='x')
                kernel.register_supervisor_obligation(lease)
                result = make_result(kernel, lease, status='failed', retryable=True)
                kernel._complete_sdk_result(lease, result, budget_envelope=None,
                    supervisor_cleanup_confirmed=True)
                next_lease = kernel.claim_and_start('next-owner', execution_id='x')
                self.assertGreater(next_lease.attempt, lease.attempt)
                runtime._settlement_journal.record(lease,
                    {'kind': 'completion_time_unknown', 'outcome': {}},
                    evidence={'resolved_result': result.to_dict(),
                        'supervisor_completion': {'cleanup': 'confirmed',
                            'source': 'runtime_supervisor_reaped', 'result': 'accepted'}})
                reports = runtime.recover_completions(timeout_seconds=1)
                self.assertTrue(any(row.get('state') == 'unknown' for row in reports), reports)
                self.assertEqual(runtime._settlement_journal.inspect('x')[0]['state'], 'pending')
                self.assertEqual(kernel.get('x').lease, next_lease)
            finally:
                runtime.close()
