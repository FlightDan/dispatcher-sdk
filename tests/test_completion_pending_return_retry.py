"""A return must publish its exact earlier pending budget observation."""
import contextlib
from pathlib import Path
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class CompletionPendingReturnRetryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-pending-return-')
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.kernel = SQLiteKernel(root / 'kernel')
        self.addCleanup(self.kernel.close)
        command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1,
                                     RetryPolicy(), 5, {})
        self.kernel.submit(command)
        self.lease = self.kernel.claim_and_start('worker', execution_id='job', lease_seconds=30,
                                                 completion_admission_version=1)
        self.kernel._register_completion_intent(self.lease, intent_id='intent',
            kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='source',
            journal_path=str(root / 'journal'), journal_incarnation_id='incarnation', timeout_seconds=.5)
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(5, origin_id='execution:job')
        envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.context = HandlerContext(command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=envelope)
        self.addCleanup(self.context.close)
        active = threading.Event()
        active.set()
        self.owner = self.kernel._register_handler_completion_owner(self.lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, self.owner)
        self.capture = self.context._budget_capture = _KernelBudgetCapture(self.kernel, 'job')
        self.token = self.kernel._begin_budget_sample('job', _owner=self.capture, _lease=self.lease)

    def test_pending_fact_survives_writer_contention(self):
        fact = self.context.budget_envelope.recheckpoint(sample=sample_clock(wall_time=time.time()))
        self.capture._captured(self.token, fact)
        held = threading.Event()
        failures = []

        def writer():
            try:
                with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=1)) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    held.set()
                    time.sleep(.25)
                    db.rollback()
            except BaseException as error:
                failures.append(error)
                held.set()

        thread = threading.Thread(target=writer)
        thread.start()
        self.addCleanup(thread.join)
        self.assertTrue(held.wait(2))
        self.assertFalse(failures)
        original = self.kernel._finish_budget_sample
        attempts = []

        def finish(token, execution_id, envelope, **kwargs):
            if token == self.token:
                attempts.append(envelope)
            return original(token, execution_id, envelope, **kwargs)

        try:
            with patch.object(self.kernel, '_finish_budget_sample', side_effect=finish):
                capability, observation = self.kernel._capture_owned_return(
                    self.owner, self.lease, self.context, {'kind': 'ok', 'value': 'done'},
                    _work_deadline=time.monotonic() + 3)
            self.assertIsNotNone(capability)
            self.assertIsNotNone(observation.sample)
            self.assertGreaterEqual(len(attempts), 2)
            self.assertTrue(all(item is fact for item in attempts))
            self.assertEqual(self.token, self.capture._published_token)
            receipt = self.kernel._connection.execute(
                'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?', (self.token,)).fetchone()
            self.assertEqual(fact.to_dict(), json.loads(receipt[0]))
        finally:
            thread.join()

    def test_uncaptured_pending_fact_is_not_resampled(self):
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not resample')):
            with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_sample_unresolved:sampling'):
                self.kernel._capture_owned_return(self.owner, self.lease, self.context,
                    {'kind': 'ok', 'value': 'done'}, _work_deadline=time.monotonic() + 3)
        self.assertEqual((self.token, None), self.capture._pending)
        # Complete the exact existing marker for fixture cleanup.
        fact = self.context.budget_envelope.recheckpoint(sample=sample_clock(wall_time=time.time()))
        self.capture._captured(self.token, fact)
        self.capture.finish_pending(self.context.budget_envelope, timeout_seconds=.5)
