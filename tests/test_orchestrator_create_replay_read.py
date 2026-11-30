"""Committed create receipts remain readable under an unrelated WAL writer."""
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.orchestrator import CommandConflict, Orchestrator


class CreateReplayReadTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        kernel = SQLiteKernel(Path(directory.name) / 'kernel.db')
        self.addCleanup(kernel.close)
        self.path = Path(directory.name) / 'orchestrator.db'
        self.store = Orchestrator(self.path, kernel)
        self.peer = Orchestrator(self.path, kernel)
        self.original = self.store.create_run('run', command_id='create', input={'value': 1})

    def test_receipt_and_conflict_do_not_wait_for_writer(self):
        writer = sqlite3.connect(self.path)
        try:
            writer.execute('BEGIN IMMEDIATE')
            with self.store._caller_control_deadline(time.monotonic() + .5):
                self.assertEqual(self.original, self.store.create_run(
                    'run', command_id='create', input={'value': 1}))
                with self.assertRaises(CommandConflict):
                    self.store.create_run('run', command_id='create', input={'value': 2})
        finally:
            writer.rollback()
            writer.close()

    def test_read_miss_rechecks_receipt_in_write_transaction(self):
        original_replay = self.store._replay
        calls = []
        def replay(connection, run_id, command_id, fingerprint):
            calls.append(run_id)
            result = original_replay(connection, run_id, command_id, fingerprint)
            if len(calls) == 1:
                self.assertIsNone(result)
                self.peer.create_run('racing', command_id='create', input={'value': 1})
            return result
        with patch.object(self.store, '_replay', replay):
            receipt = self.store.create_run('racing', command_id='create', input={'value': 1})
        self.assertEqual(receipt, self.peer.get_run('racing'))
        self.assertEqual(calls, ['racing', 'racing'])

    def test_replay_preserves_failure_injection_and_deadline(self):
        def fail(stage):
            if stage == 'before_commit':
                raise RuntimeError('lost acknowledgement')
        with patch.object(self.store, '_failpoint', fail):
            with self.assertRaisesRegex(RuntimeError, 'lost acknowledgement'):
                self.store.create_run('run', command_id='create', input={'value': 1})
        with patch.object(self.store, '_failpoint', lambda _: time.sleep(.04)):
            with self.store._caller_control_deadline(time.monotonic() + .03):
                with self.assertRaises(TimeoutError):
                    self.store.create_run('run', command_id='create', input={'value': 1})
        self.assertEqual(self.original, self.store.get_run('run'))
