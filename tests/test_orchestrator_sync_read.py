"""Unchanged Kernel projections do not contend for Orchestrator writer admission."""
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, RetryPolicy, SQLiteKernel
from dispatcher_sdk.orchestrator import Orchestrator, OrchestrationError


class SyncReadTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.kernel = SQLiteKernel(root / 'kernel.db')
        self.addCleanup(self.kernel.close)
        self.path = root / 'orchestrator.db'
        self.sdk = Orchestrator(self.path, self.kernel)
        self.peer = Orchestrator(self.path, self.kernel)
        self.sdk.create_run('run', command_id='create')
        command = ExecutionCommandV2('execution', 'execution', 'fixture', 'run', None,
                                     'worker', 1, RetryPolicy(), 30, {})
        self.sdk.apply_operations('run', command_id='dispatch', expected_revision=0, operations=[
            {'kind': 'add_task', 'task_id': 'task', 'command': command.to_dict(), 'dependencies': []},
            {'kind': 'dispatch', 'task_id': 'task'}])
        self.sdk.flush()
        self.snapshot = self.sdk.sync_execution('execution')

    def test_equal_snapshot_under_writer_checks_identity_and_preserves_revision(self):
        before = self.sdk.get_run('run')
        writer = sqlite3.connect(self.path)
        try:
            writer.execute('BEGIN IMMEDIATE')
            with self.sdk._caller_control_deadline(time.monotonic() + .3):
                self.assertEqual(self.snapshot, self.sdk.sync_execution('execution'))
                changed = replace(self.snapshot, updated_at=self.snapshot.updated_at + 1)
                with patch.object(self.kernel, 'get', return_value=changed):
                    with self.assertRaisesRegex(OrchestrationError, 'immutable execution revision'):
                        self.sdk.sync_execution('execution')
                changed = replace(self.snapshot, command=replace(self.snapshot.command, payload={'different': True}))
                with patch.object(self.kernel, 'get', return_value=changed):
                    with self.assertRaisesRegex(OrchestrationError, 'accepted command'):
                        self.sdk.sync_execution('execution')
        finally:
            writer.rollback()
            writer.close()
        self.assertEqual(before, self.sdk.get_run('run'))

    def test_new_fact_ingests_once_after_concurrent_synchronizer(self):
        self.kernel.claim_and_start('owner', execution_id='execution', lease_seconds=60)
        newer = self.kernel.get('execution')
        self.assertGreater(newer.revision, self.snapshot.revision)
        before = self.sdk.get_run('run')['revision']
        transaction = self.sdk._transaction
        @contextmanager
        def concurrent_ingestion():
            self.peer.sync_execution('execution')
            with transaction() as connection:
                yield connection
        with patch.object(self.sdk, '_transaction', concurrent_ingestion):
            self.assertEqual(newer, self.sdk.sync_execution('execution'))
        self.assertEqual(before + 1, self.sdk.get_run('run')['revision'])
        # A later stale observation preserves the newer stored projection.
        with patch.object(self.kernel, 'get', return_value=self.snapshot):
            self.assertEqual(self.snapshot, self.sdk.sync_execution('execution'))
        self.assertEqual(before + 1, self.sdk.get_run('run')['revision'])

    def test_unchanged_snapshot_preserves_failure_injection_and_cutoff(self):
        def fail(stage):
            if stage == 'before_commit':
                raise RuntimeError('lost acknowledgement')
        with patch.object(self.sdk, '_failpoint', fail):
            with self.assertRaisesRegex(RuntimeError, 'lost acknowledgement'):
                self.sdk.sync_execution('execution')
        with patch.object(self.sdk, '_failpoint', lambda _: time.sleep(.04)):
            with self.sdk._caller_control_deadline(time.monotonic() + .03):
                with self.assertRaises(TimeoutError):
                    self.sdk.sync_execution('execution')
