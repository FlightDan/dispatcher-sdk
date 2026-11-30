"""A delivery-marked claim cannot succeed without its atomic witness."""
import contextlib
from pathlib import Path
import json
import sqlite3
import tempfile
import threading
import unittest

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from tests.test_execution_kernel_v2_p1 import make_result


class MarkedCompletionAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.kernel = SQLiteKernel(self.root / 'kernel')
        self.addCleanup(self.kernel.close)

    def claim(self, name, *, marked):
        self.kernel.submit(ExecutionCommandV2(name, 'key-'+name, 'registry', 'corr', None,
                                               'work', 1, RetryPolicy(), 30, {}))
        args = {'completion_admission_version': 1} if marked else {}
        lease = self.kernel.claim_and_start('owner', execution_id=name, **args)
        self.kernel._register_completion_intent(lease, intent_id='intent-'+name,
            kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='runtime',
            journal_path=str(self.root/'journal'), journal_incarnation_id='inc', timeout_seconds=2)
        return lease

    def test_marked_success_rejects_legacy_completion_paths(self):
        lease = self.claim('marked', marked=True)
        result = make_result(self.kernel, lease)
        active = threading.Event(); active.set()
        owner = self.kernel._register_handler_completion_owner(lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, owner)
        actions = (
            lambda: self.kernel.complete(lease, result),
            lambda: self.kernel._restore_completion(lease, result, timeout_seconds=2),
            lambda: self.kernel._complete_sdk_result(lease, result, budget_envelope=None,
                                                      settlement=True, timeout_seconds=2),
            lambda: self.kernel._complete_owned_handler_result(owner, lease, result,
                                                                authority_lock=threading.Lock()),
        )
        for action in actions:
            with self.subTest(action=action), self.assertRaises(StorageIsolationError):
                action()
            self.assertEqual(self.kernel.get('marked').state, 'running')
            self.assertIsNone(self.kernel._get_completion_delivery_authority('intent-marked', timeout_seconds=2))

    def test_legacy_intent_alone_preserves_public_success_and_duplicate(self):
        lease = self.claim('legacy', marked=False)
        result = make_result(self.kernel, lease)
        self.assertEqual(self.kernel.complete(lease, result).state, 'succeeded')
        self.assertEqual(self.kernel.complete(lease, result).result.to_dict(), result.to_dict())

    def test_marked_failure_remains_a_failure(self):
        lease = self.claim('failure', marked=True)
        result = make_result(self.kernel, lease, status='failed')
        self.assertEqual(self.kernel.complete(lease, result).state, 'failed')

    def test_malformed_started_identity_cannot_authorize_success(self):
        # bool and float values compare equal to integers in Python but do not
        # identify a valid, serialized attempt or fence.
        for field in ('attempt', 'fence'):
            for value in (True, 1.0, None, '1'):
                name = f'bad-{field}-{type(value).__name__}'
                with self.subTest(field=field, value=value):
                    lease = self.claim(name, marked=False)
                    result = make_result(self.kernel, lease)
                    with contextlib.closing(sqlite3.connect(self.root / 'kernel')) as db, db:
                        raw, = db.execute("SELECT data_json FROM kernel_events WHERE execution_id=? "
                                          "AND event_type='started'", (name,)).fetchone()
                        data = json.loads(raw)
                        data[field] = value
                        db.execute("UPDATE kernel_events SET data_json=? WHERE execution_id=? "
                                   "AND event_type='started'", (json.dumps(data), name))
                    with self.assertRaises(StorageIsolationError):
                        self.kernel.complete(lease, result)
                    self.assertEqual(self.kernel.get(name).state, 'running')

    def test_missing_or_invalid_started_event_cannot_authorize_success(self):
        for marked in (False, True):
            for damage in ('missing', 'invalid_json', 'null_protocol'):
                name = f'event-{marked}-{damage}'
                with self.subTest(marked=marked, damage=damage):
                    lease = self.claim(name, marked=marked)
                    result = make_result(self.kernel, lease)
                    with contextlib.closing(sqlite3.connect(self.root / 'kernel')) as db, db:
                        if damage == 'missing':
                            db.execute("DELETE FROM kernel_events WHERE execution_id=? AND event_type='started'",
                                       (name,))
                        else:
                            raw, = db.execute("SELECT data_json FROM kernel_events WHERE execution_id=? "
                                              "AND event_type='started'", (name,)).fetchone()
                            data = json.loads(raw)
                            data['completion_admission_version'] = None
                            replacement = 'not-json' if damage == 'invalid_json' else json.dumps(data)
                            db.execute("UPDATE kernel_events SET data_json=? WHERE execution_id=? "
                                       "AND event_type='started'", (replacement, name))
                    with self.assertRaises(StorageIsolationError):
                        self.kernel.complete(lease, result)
                    self.assertEqual(self.kernel.get(name).state, 'running')


if __name__ == '__main__':
    unittest.main()
