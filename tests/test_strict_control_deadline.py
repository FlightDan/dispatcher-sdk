"""Strict writes must honor the earliest inherited control deadline."""

import tempfile
import threading
import time
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy


class StrictControlDeadlineTests(unittest.TestCase):
    def _claimed_kernel(self, root, **options):
        kernel = SQLiteKernel(Path(root) / 'kernel.db', **options)
        self.addCleanup(kernel.close)
        kernel.submit(ExecutionCommandV2('job', 'job', 'intent', 'intent', None,
                                         'work', 1, RetryPolicy(), 30, {}))
        lease = kernel.claim_and_start('owner', execution_id='job')
        fields = dict(intent_id='intent-1', kernel_store_id=kernel._completion_clock_store_id,
                      runtime_source_id='runtime-1', journal_path=str(Path(root) / 'journal.db'),
                      journal_incarnation_id='journal-1', timeout_seconds=1)
        return kernel, lease, fields

    def test_precommit_cannot_outlive_configured_or_nested_deadline(self):
        for mode in ('configured', 'nested'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as root:
                options = {'control_timeout_seconds': .05} if mode == 'configured' else {}
                with SQLiteKernel(Path(root) / 'kernel.db', **options) as kernel:
                    outer = kernel._control_lock(.05) if mode == 'nested' else nullcontext()
                    with outer:
                        with self.assertRaises(TimeoutError):
                            with kernel._transaction(timeout_seconds=1,
                                    strict_deadline=time.monotonic() + 1) as (connection, timestamp):
                                connection.execute(
                                    'INSERT INTO kernel_events '
                                    '(sequence,event_id,execution_id,revision,event_type,to_state,data_json,created_at) '
                                    "VALUES(1,'event','test',1,'test','queued','{}',?)", (timestamp,))
                                kernel._precommit_authority_checks.append(
                                    lambda: threading.Event().wait(.08))
                    count = kernel._connection.execute(
                        "SELECT COUNT(*) FROM kernel_events WHERE event_id='event'").fetchone()[0]
                    self.assertEqual(count, 0, 'expired write was committed')

    def test_registration_precommit_honors_configured_deadline(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = temp.name
        kernel, lease, fields = self._claimed_kernel(root, control_timeout_seconds=.05)
        original = kernel._advance_clock
        calls = []

        def delayed_recheck(connection):
            calls.append(None)
            if len(calls) == 2:
                threading.Event().wait(.08)
            return original(connection)

        with patch.object(kernel, '_advance_clock', side_effect=delayed_recheck):
            with self.assertRaises(TimeoutError):
                kernel._register_completion_intent(lease, **fields)
        self.assertEqual(len(calls), 2)
        self.assertIsNone(kernel._get_completion_intent('intent-1', timeout_seconds=1))

    def test_intent_scan_honors_nested_deadline_and_connection_remains_usable(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = temp.name
        kernel, lease, fields = self._claimed_kernel(root)
        kernel._register_completion_intent(lease, **fields)
        original = kernel._completion_intent_identifier

        def delayed_identifier(value, name):
            if name == 'intent_id':
                threading.Event().wait(.08)
            return original(value, name)

        with patch.object(kernel, '_completion_intent_identifier', side_effect=delayed_identifier):
            with kernel._control_lock(.05):
                with self.assertRaises(TimeoutError):
                    kernel._list_completion_intents(timeout_seconds=1)
        self.assertEqual('intent-1', kernel._list_completion_intents(
            timeout_seconds=1)[0]['intent_id'])


if __name__ == '__main__':
    unittest.main()
