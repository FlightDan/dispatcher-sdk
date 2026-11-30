"""Kernel CAS exclusion for copied legacy results; no journal authentication."""
import contextlib
import concurrent.futures
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError, StorageIsolationError
from tests.test_execution_kernel_v2_p1 import make_result


class CopiedLegacyRecoveryAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)

    def claim(self, name, *, marked=False):
        self.kernel.submit(ExecutionCommandV2(name, 'key-'+name, 'registry', 'corr', None,
                                               'work', 1, RetryPolicy(), 30, {}))
        args = {'completion_admission_version': 1} if marked else {}
        lease = self.kernel.claim_and_start('owner', execution_id=name, **args)
        return lease, make_result(self.kernel, lease)

    def fields(self, name):
        return dict(intent_id='intent-'+name, kernel_store_id=self.kernel._completion_clock_store_id,
                    runtime_source_id='source', journal_path=str(self.path.parent/'journal'),
                    journal_incarnation_id='inc', timeout_seconds=2)

    @staticmethod
    def complete(kernel, lease, result):
        return kernel._complete_copied_legacy_result(lease, result, budget_envelope=None,
                                                       timeout_seconds=2)

    def test_legacy_completion_and_terminal_retry_require_separate_readback(self):
        lease, result = self.claim('legacy')
        self.assertEqual(self.complete(self.kernel, lease, result).state, 'succeeded')
        with self.assertRaises(StaleFenceError):
            self.complete(self.kernel, lease, result)
        self.assertEqual(self.kernel.get('legacy').result.to_dict(), result.to_dict())

    def test_marked_or_registered_claim_cannot_use_legacy_completion(self):
        lease, result = self.claim('marked', marked=True)
        with self.assertRaises(StorageIsolationError):
            self.complete(self.kernel, lease, result)
        self.kernel._register_completion_intent(lease, **self.fields('marked'))
        with self.assertRaises(StorageIsolationError):
            self.complete(self.kernel, lease, result)
        self.assertEqual(self.kernel.get('marked').state, 'running')
        legacy, legacy_result = self.claim('registered')
        self.kernel._register_completion_intent(legacy, **self.fields('registered'))
        with self.assertRaises(StorageIsolationError):
            self.complete(self.kernel, legacy, legacy_result)
        self.assertEqual(self.kernel.get('registered').state, 'running')

    def test_missing_marked_claim_record_fails_closed(self):
        lease, result = self.claim('damaged', marked=True)
        # This isolated temporary store simulates loss of the marker; the
        # started event must still prevent treating the generation as legacy.
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('DELETE FROM kernel_completion_admissions WHERE execution_id=?', ('damaged',))
        with self.assertRaises(StorageIsolationError):
            self.complete(self.kernel, lease, result)
        self.assertEqual(self.kernel.get('damaged').state, 'running')

    def test_explicit_null_claim_protocol_is_not_legacy(self):
        lease, result = self.claim('null-protocol')
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            raw, = db.execute("SELECT data_json FROM kernel_events WHERE execution_id=? "
                              "AND event_type='started'", ('null-protocol',)).fetchone()
            data = json.loads(raw)
            data['completion_admission_version'] = None
            db.execute("UPDATE kernel_events SET data_json=? WHERE execution_id=? AND event_type='started'",
                       (json.dumps(data), 'null-protocol'))
        with self.assertRaises(StorageIsolationError):
            self.complete(self.kernel, lease, result)
        self.assertEqual(self.kernel.get('null-protocol').state, 'running')

    def test_independent_connections_serialize_registration_and_recovery(self):
        other = SQLiteKernel(self.path)
        self.addCleanup(other.close)
        for index in range(6):
            name = 'race-' + str(index)
            lease, result = self.claim(name)
            gate = threading.Barrier(2)
            def register():
                gate.wait(timeout=5)
                try:
                    other._register_completion_intent(lease, **self.fields(name))
                    return 'registered'
                except (StaleFenceError, StorageIsolationError):
                    return 'rejected'
            def recover():
                gate.wait(timeout=5)
                try:
                    self.complete(self.kernel, lease, result)
                    return 'completed'
                except (StaleFenceError, StorageIsolationError):
                    return 'rejected'
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                registration, recovery = pool.submit(register), pool.submit(recover)
                observed = registration.result(timeout=5), recovery.result(timeout=5)
            self.assertIn(observed, {('registered', 'rejected'), ('rejected', 'completed')})
            state = self.kernel.get(name).state
            self.assertEqual(state, 'running' if observed[0] == 'registered' else 'succeeded')


if __name__ == '__main__':
    unittest.main()
