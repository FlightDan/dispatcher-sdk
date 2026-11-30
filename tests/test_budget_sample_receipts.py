"""Exact budget ACK recovery across actual process termination."""
from dataclasses import replace
import multiprocessing
import os
from pathlib import Path
import tempfile
import unittest
import time
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import CASConflictError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.supervision import _encode_budget_receipt
from dispatcher_sdk.execution_kernel.budget import ClockCheckpoint, DeadlineConstraint
from dispatcher_sdk.execution_kernel._sqlite_base import encode_json


def _capture_and_crash(path, sender, after_commit, serialized=False, before_retention=False):
    kernel = SQLiteKernel(path)
    kernel.submit(ExecutionCommandV2('job', 'job', 'run', 'run', None, 'work', 1,
                                     RetryPolicy(), 30, {}))
    lease = kernel.claim_and_start('owner', execution_id='job')
    envelope = kernel.prepare_execution_budget(lease).enter_handler(30, origin_id='execution:job')
    envelope = kernel.confirm_handler_entry(lease, envelope)
    owner = _KernelBudgetCapture(kernel, 'job')
    original = owner._captured

    def captured(token, fact):
        if before_retention:
            # Deliberately do not hand the original fact to another process.
            sender.send(token)
            os._exit(76)
        original(token, fact)
        sender.send((token, fact.to_dict()))
        if after_commit:
            kernel._ack_completion_clock = lambda timestamp: os._exit(73)
        else:
            def trace(statement):
                if statement.strip().upper() == 'COMMIT':
                    os._exit(74)
            kernel._connection.set_trace_callback(trace)
    owner._captured = captured
    if serialized:
        with owner._lock:
            token = kernel._begin_budget_sample('job', _owner=owner, _lease=lease)
            kernel._finish_budget_sample(token, 'job', envelope, timeout_seconds=2,
                _owner=owner, _capture_lease=lease)
    else:
        owner(envelope, timeout_seconds=2)
    os._exit(75)


class BudgetSampleReceiptTests(unittest.TestCase):
    def test_serialized_crash_before_fact_handoff_preserves_unknown_guard(self):
        context = multiprocessing.get_context('spawn')
        with tempfile.TemporaryDirectory() as root:
            path = str(Path(root) / 'kernel.db')
            receiver, sender = context.Pipe(duplex=False)
            process = context.Process(target=_capture_and_crash,
                args=(path, sender, False, True, True))
            process.start()
            sender.close()
            try:
                self.assertTrue(receiver.poll(10), 'worker did not reach sampled boundary')
                token = receiver.recv()
                process.join(10)
                self.assertEqual(76, process.exitcode)
                with SQLiteKernel(path) as kernel:
                    self.assertIsNotNone(kernel._connection.execute(
                        'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
                    self.assertIsNone(kernel._connection.execute(
                        'SELECT token FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())
                    with self.assertRaisesRegex(BudgetClockUnknownError,
                            'budget_clock_sample_unresolved:sampling'):
                        kernel._assert_budget_clock(kernel._connection, 'job')
            finally:
                if process.is_alive():
                    process.kill()
                    process.join(5)
                receiver.close()
                process.close()

    def test_delayed_publication_rolls_back_receipt_and_retains_original_marker(self):
        with tempfile.TemporaryDirectory() as root:
            with SQLiteKernel(Path(root) / 'kernel.db') as kernel:
                kernel.submit(ExecutionCommandV2('job', 'job', 'run', 'run', None, 'work', 1,
                                                RetryPolicy(), 30, {}))
                lease = kernel.claim_and_start('owner', execution_id='job')
                fact = kernel.prepare_execution_budget(lease).enter_handler(30, origin_id='execution:job')
                fact = kernel.confirm_handler_entry(lease, fact)
                token = kernel._begin_budget_sample('job', timeout_seconds=1)
                delayed = False
                def trace(statement):
                    nonlocal delayed
                    if not delayed and statement.startswith('UPDATE kernel_clock SET watermark=MAX'):
                        delayed = True
                        time.sleep(.08)
                kernel._connection.set_trace_callback(trace)
                try:
                    with self.assertRaises(TimeoutError):
                        kernel._finish_received_budget_sample(token, 'job', fact, timeout_seconds=.04)
                finally:
                    kernel._connection.set_trace_callback(None)
                self.assertTrue(delayed, 'did not reach final watermark publication')
                with kernel._control_lock(1):
                    self.assertIsNotNone(kernel._connection.execute(
                        'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
                    self.assertIsNone(kernel._connection.execute(
                        'SELECT token FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())
                kernel._finish_received_budget_sample(token, 'job', fact, timeout_seconds=1)

    def test_receipt_encoding_preserves_exact_json_and_bounds_large_identifiers(self):
        fact = BudgetEnvelope((DeadlineConstraint('请求', 'run', 100),),
                              ClockCheckpoint(1, 1, 'domain'))
        self.assertEqual(_encode_budget_receipt(fact, time.monotonic() + 1),
                         encode_json(fact.to_dict()))
        huge = replace(fact, constraints=(DeadlineConstraint('x' * 300000, 'run', 100),))
        with patch.object(BudgetEnvelope, 'to_dict', side_effect=AssertionError('must preflight')):
            with self.assertRaises(BudgetClockUnknownError):
                _encode_budget_receipt(huge, time.monotonic() + 1)
        multibyte = replace(fact, constraints=(DeadlineConstraint('中' * 100000, 'run', 100),))
        with self.assertRaises(BudgetClockUnknownError):
            _encode_budget_receipt(multibyte, time.monotonic() + 1)

    def test_expired_encoding_window_does_not_begin_serialization(self):
        fact = BudgetEnvelope((DeadlineConstraint('job', 'run', 100),),
                              ClockCheckpoint(1, 1, 'domain'))
        for candidate in (fact, replace(fact, constraints=())):
            with self.subTest(constraints=len(candidate.constraints)):
                with patch.object(BudgetEnvelope, 'to_dict', side_effect=AssertionError('must respect deadline')):
                    with self.assertRaises(TimeoutError):
                        _encode_budget_receipt(candidate, time.monotonic() - 1)

    def test_exact_recovery_before_and_after_durable_commit(self):
        self.check_exact_recovery(serialized=False)

    def test_serialized_sample_exact_recovery_before_and_after_durable_commit(self):
        self.check_exact_recovery(serialized=True)

    def check_exact_recovery(self, *, serialized):
        context = multiprocessing.get_context('spawn')
        for after_commit in (False, True):
            with self.subTest(after_commit=after_commit), tempfile.TemporaryDirectory() as root:
                path = str(Path(root) / 'kernel.db')
                receiver, sender = context.Pipe(duplex=False)
                process = context.Process(target=_capture_and_crash,
                                          args=(path, sender, after_commit, serialized))
                process.start()
                sender.close()
                try:
                    self.assertTrue(receiver.poll(10), 'worker did not retain original sample')
                    token, payload = receiver.recv()
                    process.join(10)
                    self.assertEqual(process.exitcode, 73 if after_commit else 74)
                    fact = BudgetEnvelope.from_dict(payload)
                    kernel = SQLiteKernel(path)
                    try:
                        with kernel._control_lock(1):
                            marker = kernel._connection.execute(
                                'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone()
                            receipt = kernel._connection.execute(
                                'SELECT input_json,output_json FROM kernel_budget_sample_receipts WHERE token=?',
                                (token,)).fetchone()
                        self.assertEqual(marker is None, after_commit)
                        self.assertEqual(receipt is not None, after_commit)
                        recovered = kernel._finish_received_budget_sample(token, 'job', fact, timeout_seconds=1)
                        self.assertEqual(recovered.constraints, fact.constraints)
                        for bad_token, bad_execution, bad_fact in (
                            ('never-registered', 'job', fact),
                            (token, 'other-job', fact),
                            (token, 'job', replace(fact, checkpoint=replace(
                                fact.checkpoint, wall_at=fact.checkpoint.wall_at + 1))),
                        ):
                            with self.assertRaises((CASConflictError, BudgetClockUnknownError)):
                                kernel._finish_received_budget_sample(
                                    bad_token, bad_execution, bad_fact, timeout_seconds=1)
                        replay = kernel._finish_received_budget_sample(
                            token, 'job', BudgetEnvelope.from_dict(payload), timeout_seconds=1)
                        self.assertEqual(replay.constraints, recovered.constraints)
                        with kernel._control_lock(1):
                            self.assertIsNone(kernel._connection.execute(
                                'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
                            self.assertEqual(kernel._connection.execute(
                                'SELECT COUNT(*) FROM kernel_budget_sample_receipts WHERE token=?',
                                (token,)).fetchone()[0], 1)
                    finally:
                        kernel.close()
                finally:
                    if process.is_alive():
                        process.kill()
                        process.join(5)
                    receiver.close()
                    process.close()


if __name__ == '__main__':
    unittest.main()
