import tempfile
import time
import unittest
from pathlib import Path

from dispatcher_sdk._inspection import InspectionBudget
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.completion_clock import _read_floor
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import CASConflictError, StorageIsolationError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class OrphanRealPathTests(unittest.TestCase):
    def test_expiry_during_precommit_verification_preserves_guard_and_clock(self):
        with tempfile.TemporaryDirectory() as tmp:
            wall = [time.time()]
            with SQLiteKernel(Path(tmp) / 'kernel', now=lambda: wall[0]) as kernel:
                command = ExecutionCommandV2('old', 'old', 'registry', 'run', None, 'handler', 1, RetryPolicy(), 300, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('worker', execution_id='old', lease_seconds=600)
                kernel.prepare_execution_budget(lease)
                kernel.cancel(lease)
                token = kernel._begin_budget_sample('old')
                expiry = wall[0] + 100
                disposition = dict(run_id='run', kernel_store_id=kernel._completion_clock_store_id,
                    token=token, execution_id='old', attempt=lease.attempt, fence=lease.fence,
                    terminal_state='cancelled', sampled_wall_upper_bound=wall[0],
                    cleanup_evidence='certified cleanup', clock_evidence='certified continuity')
                calls = []
                def verify(_):
                    calls.append(True)
                    if len(calls) == 3:
                        wall[0] = expiry + 1
                    return dict(principal='host', expires_at=expiry,
                        permissions=[('run', 'kernel:recover_sample')], sampling_recovery=disposition)
                kernel._authority_verifier = verify
                with self.assertRaises(StorageIsolationError):
                    kernel.recover_orphan_budget_sample('credential', disposition=disposition)
                wall[0] -= 200
                with kernel._transaction(_observe_clock=False) as (db, _):
                    self.assertIsNotNone(db.execute('SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
                    self.assertIsNone(db.execute("SELECT 1 FROM kernel_events WHERE event_type='budget_sample_recovered'").fetchone())
                    self.assertGreaterEqual(db.execute('SELECT watermark FROM kernel_clock').fetchone()[0], expiry + 1)

    def test_late_ack_fails_and_unrelated_completion_floor_survives_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'kernel'
            wall = [time.time()]
            with SQLiteKernel(path, now=lambda: wall[0]) as sampler:
                def command(name):
                    return ExecutionCommandV2(name, name, 'registry', 'run', None, 'handler', 1, RetryPolicy(), 300, {})
                sampler.submit(command('old'))
                old = sampler.claim_and_start('worker', execution_id='old', lease_seconds=600)
                envelope = sampler.prepare_execution_budget(old)
                sampler.cancel(old)
                sampler.submit(command('other'))
                other = sampler.claim_and_start('other-worker', execution_id='other', lease_seconds=600)
                sampler.prepare_execution_budget(other)
                owner = _KernelBudgetCapture(sampler, 'old')
                token = sampler._begin_budget_sample('old', _owner=owner)
                owner._captured(token, envelope)
                with SQLiteKernel(path, now=lambda: wall[0]) as recovery:
                    with recovery._transaction(_observe_clock=False) as (db, _):
                        with self.assertRaises(BudgetClockUnknownError):
                            _read_floor(db, other, InspectionBudget(1, None))
                    bound = wall[0] + 50
                    disposition = dict(run_id='run', kernel_store_id=recovery._completion_clock_store_id,
                        token=token, execution_id='old', attempt=old.attempt, fence=old.fence,
                        terminal_state='cancelled', sampled_wall_upper_bound=bound,
                        cleanup_evidence='certified cleanup', clock_evidence='certified continuity')
                    expiry = wall[0] + 1000
                    calls = []
                    def verify(_):
                        calls.append(True)
                        if len(calls) == 1:
                            wall[0] = bound + 10
                        return dict(principal='host', expires_at=expiry,
                            permissions=[('run', 'kernel:recover_sample')], sampling_recovery=disposition)
                    recovery._authority_verifier = verify
                    recovery.recover_orphan_budget_sample('credential', disposition=disposition)
                    with recovery._transaction(_observe_clock=False) as (db, _):
                        self.assertEqual(db.execute("SELECT created_at FROM kernel_events WHERE event_type='budget_sample_recovered'").fetchone()[0], wall[0])
                        self.assertGreaterEqual(_read_floor(db, other, InspectionBudget(1, None)), wall[0])
                with self.assertRaises(CASConflictError):
                    owner.finish_pending(envelope, timeout_seconds=1)
                sampler._budget_sample_owners.pop(token)
                wall[0] -= 100
                with SQLiteKernel(path, now=lambda: wall[0]) as reopened:
                    with reopened._transaction(_observe_clock=False) as (db, _):
                        self.assertGreaterEqual(_read_floor(db, other, InspectionBudget(1, None)), bound)

    def test_ack_before_recovery_cannot_be_reclassified(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'kernel'
            with SQLiteKernel(path) as kernel:
                command = ExecutionCommandV2('old', 'old', 'registry', 'run', None, 'handler', 1, RetryPolicy(), 300, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('worker', execution_id='old', lease_seconds=600)
                envelope = kernel.prepare_execution_budget(lease)
                kernel.cancel(lease)
                owner = _KernelBudgetCapture(kernel, 'old')
                token = kernel._begin_budget_sample('old', _owner=owner)
                owner._captured(token, envelope)
                owner.finish_pending(envelope, timeout_seconds=1)
                disposition = dict(run_id='run', kernel_store_id=kernel._completion_clock_store_id,
                    token=token, execution_id='old', attempt=lease.attempt, fence=lease.fence,
                    terminal_state='cancelled', sampled_wall_upper_bound=time.time(),
                    cleanup_evidence='certified cleanup', clock_evidence='certified continuity')
                expiry = time.time() + 100
                kernel._authority_verifier = lambda _: dict(principal='host', expires_at=expiry,
                    permissions=[('run', 'kernel:recover_sample')], sampling_recovery=disposition)
                with self.assertRaises(CASConflictError):
                    kernel.recover_orphan_budget_sample('credential', disposition=disposition)
