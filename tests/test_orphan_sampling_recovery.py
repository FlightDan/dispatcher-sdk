import tempfile
import time
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_base import encode_json
from dispatcher_sdk.execution_kernel.errors import CASConflictError, StorageIsolationError


class OrphanSamplingRecoveryTests(unittest.TestCase):
    def test_exact_attestation_atomic_recovery_and_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            with SQLiteKernel(Path(tmp) / 'kernel.db') as k:
                k.register_run_control('run', max_claims=10, deadline_at=time.time()+1000)
                command = ExecutionCommandV2('sdk-managed:job', 'job', 'registry', 'correlation', None, 'handler', 1, RetryPolicy(), 30, {})
                with k._transaction() as (db, now):
                    db.execute('INSERT INTO kernel_managed_executions VALUES(?,?,?,0)', (command.execution_id, 'run', 0))
                    k._submit_in_transaction(command, encode_json(command.to_dict()), db, now)
                    db.execute("UPDATE kernel_executions SET state='cancelled',attempt=1,fence=1,result_json='{}',started_at=? WHERE execution_id=?", (now, command.execution_id))
                    db.execute("INSERT INTO kernel_budget_samples VALUES(?,?,'sampling')", ('token', command.execution_id))
                    store = db.execute('SELECT store_id FROM kernel_store_identity').fetchone()[0]
                d = dict(run_id='run', kernel_store_id=store, token='token', execution_id=command.execution_id,
                         attempt=1, fence=1, terminal_state='cancelled', sampled_wall_upper_bound=time.time()+5,
                         cleanup_evidence='host reboot and process cleanup', clock_evidence='continuous certified clock')
                expiry = time.time()+100
                k._authority_verifier = lambda _: dict(principal='host', expires_at=expiry,
                    permissions=[('run','kernel:recover_sample')], sampling_recovery=d.copy())
                with self.assertRaises(StorageIsolationError):
                    k.recover_orphan_budget_sample(None, disposition=d)
                bad = dict(d, fence=2)
                with self.assertRaises(StorageIsolationError):
                    k.recover_orphan_budget_sample('credential', disposition=bad)
                with k._transaction(_observe_clock=False) as (db, _):
                    self.assertEqual(db.execute('SELECT count(token) FROM kernel_budget_samples').fetchone()[0], 1)
                k._budget_sample_owners['token'] = object()
                with self.assertRaises(CASConflictError):
                    k.recover_orphan_budget_sample('credential', disposition=d)
                del k._budget_sample_owners['token']
                self.assertEqual(k.recover_orphan_budget_sample('credential', disposition=d), d)
                self.assertEqual(k.recover_orphan_budget_sample('credential', disposition=d), d)
                with k._transaction(_observe_clock=False) as (db, _):
                    self.assertEqual(db.execute('SELECT count(token) FROM kernel_budget_samples').fetchone()[0], 0)
                    self.assertGreaterEqual(db.execute('SELECT watermark FROM kernel_clock').fetchone()[0], d['sampled_wall_upper_bound'])
                    self.assertEqual(db.execute("SELECT count(event_id) FROM kernel_events WHERE event_type='budget_sample_recovered'").fetchone()[0], 1)
