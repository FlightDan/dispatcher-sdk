"""A sibling's unresolved wall sample must not become a known return time."""
from dataclasses import replace
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.completion_clock import resolve_completion_time
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class GlobalPendingGuardTests(unittest.TestCase):
    def test_entry_projection_timeout_retains_exact_fact_for_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease).derive(
                    source='parent', origin_id='parent', timeout_seconds=.08)
                capture = _KernelBudgetCapture(kernel, 'entry')
                facts = []

                def delayed(current):
                    fact = current.enter_handler(10, origin_id='execution:entry')
                    facts.append(fact)
                    time.sleep(.18)
                    return fact

                local_start = time.monotonic()
                remaining = envelope.view().remaining_work_seconds
                with self.assertRaises(TimeoutError):
                    capture.guarded_entry(envelope, timeout_seconds=.1, make_entry=delayed,
                                          work_deadline=local_start + remaining)
                token, retained = capture._pending
                self.assertIs(retained, facts[0])
                self.assertEqual(('entry', 'sampling'), tuple(kernel._connection.execute(
                    'SELECT execution_id,reason FROM kernel_budget_samples WHERE token=?',
                    (token,)).fetchone()))
                published = capture.finish_pending(retained, timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertEqual(retained.constraints, published.constraints)
                self.assertEqual(retained.started_at, published.started_at)
                self.assertGreaterEqual(kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0],
                    retained.checkpoint.wall_at)
            finally:
                kernel.close()

    def test_interrupted_entry_projection_retains_unresolved_guard(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3')
            command = ExecutionCommandV2('entry', 'entry', 'run', 'run',
                None, 'work', 1, RetryPolicy(), 10, {})
            try:
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease)
                capture = _KernelBudgetCapture(kernel, 'entry')

                def interrupted(current):
                    current.enter_handler(10, origin_id='execution:entry')
                    raise KeyboardInterrupt('lost before owner handoff')

                with self.assertRaises(KeyboardInterrupt):
                    capture.guarded_entry(envelope, timeout_seconds=.1, make_entry=interrupted)
                token, retained = capture._pending
                self.assertIsNone(retained)
                self.assertEqual(('entry', 'sampling'), tuple(kernel._connection.execute(
                    'SELECT execution_id,reason FROM kernel_budget_samples WHERE token=?',
                    (token,)).fetchone()))
                with self.assertRaises(BudgetClockUnknownError):
                    capture.finish_pending(envelope, timeout_seconds=.1)
                with self.assertRaises(BudgetClockUnknownError):
                    kernel.close()
            finally:
                # This test deliberately leaves an unrecoverable sampling marker.
                kernel._connection.close()

    def test_foreign_sample_before_same_thread_ack_keeps_return_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            wall = [time.time()]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                try:
                    sibling = replace(command, execution_id='sibling', idempotency_key='sibling')
                    kernel.submit(sibling)
                    sibling_lease = kernel.claim_and_start('other', execution_id='sibling')
                    sibling_budget = kernel.prepare_execution_budget(sibling_lease)
                    capture = _KernelBudgetCapture(kernel, 'sibling')
                    base = wall[0]
                    wall[0] = base + 30
                    with patch.object(kernel, '_finish_budget_sample',
                                      side_effect=TimeoutError('controlled acknowledgement failure')):
                        with self.assertRaises(TimeoutError):
                            capture(sibling_budget, timeout_seconds=.1)
                    token, sampled = capture._pending
                    try:
                        self.assertEqual(base + 30, sampled.checkpoint.wall_at)
                        self.assertEqual(('sibling', 'sampling'), tuple(kernel._connection.execute(
                            'SELECT execution_id,reason FROM kernel_budget_samples WHERE token=?',
                            (token,)).fetchone()))
                        wall[0] = base + 2
                        kernel.submit(replace(command, execution_id='ack-writer', idempotency_key='ack-writer'))
                        self.assertEqual(base + 2, kernel._completion_clock_ack[2])
                        wall[0] = base + 1
                        outcome = {'kind': 'ok', 'value': 'returned'}
                        _capture_completion_time(outcome, context)
                        self.assertFalse(outcome['completion_time_known'], outcome)
                        self.assertNotIn('completed_at', outcome)
                        proof = outcome['completion_clock_proof']
                        self.assertEqual(base + 1, proof['sample']['wall_at'])
                        self.assertEqual(envelope.constraints,
                            context.budget_envelope.constraints)
                    finally:
                        capture.finish_pending(sampled, timeout_seconds=5 if os.name == 'nt' else 1)
                    self.assertEqual(base + 30, kernel.current_time())
                    with self.assertRaises(BudgetClockUnknownError):
                        resolve_completion_time(kernel, lease, proof, context,
                                                deadline=time.monotonic() + .1)
                finally:
                    context.close()
            finally:
                kernel.close()

    def test_foreign_pending_entry_sample_is_published_before_return(self):
        with tempfile.TemporaryDirectory() as directory:
            wall = [time.time()]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            contexts = []
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                contexts.append(context)
                sibling = replace(command, execution_id='entry-sibling', idempotency_key='entry-sibling',
                                  timeout_seconds=100)
                kernel.submit(sibling)
                sibling_lease = kernel.claim_and_start('other', execution_id='entry-sibling')
                pending = kernel._prepare_handler_entry(sibling_lease)
                sibling_context = HandlerContext(sibling, sibling_lease,
                    HandlerEffects(kernel, sibling_lease, lambda: True), budget_envelope=pending,
                    service_spec={'entry_protocol': True, 'guard_budget': True})
                contexts.append(sibling_context)
                base = wall[0]
                wall[0] = base + 30
                sibling_context._enter_handler()
                sampled = sibling_context.budget_envelope
                self.assertGreaterEqual(sampled.checkpoint.wall_at, base + 30)
                self.assertGreaterEqual(kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0],
                    sampled.checkpoint.wall_at)
                # The entry sample is already a committed shared fact before
                # this unrelated return can be observed.
                self.assertGreaterEqual(kernel.current_time(), base + 30)
                wall[0] = base + 2
                kernel.submit(replace(command, execution_id='entry-writer', idempotency_key='entry-writer'))
                wall[0] = base + 1
                self.assertIsNone(kernel._connection.execute(
                    'SELECT token FROM kernel_budget_samples LIMIT 1').fetchone())
                self.assertEqual('pending', kernel.get_execution_limits('entry-sibling')['entry_state'])
                outcome = {'kind': 'ok', 'value': 'returned'}
                _capture_completion_time(outcome, context)
                confirmed = kernel.confirm_handler_entry(sibling_lease, sampled)
                kernel._sample_budget('entry-sibling', confirmed, timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertGreaterEqual(kernel.current_time(), base + 30)
                self.assertTrue(outcome['completion_time_known'], outcome)
                self.assertGreaterEqual(outcome['completed_at'], base + 30)
                self.assertEqual(0, outcome['_sdk_completion_budget_view']['remaining_work_seconds'])
            finally:
                for item in reversed(contexts):
                    item.close()
                kernel.close()

    def test_unacknowledged_pending_entry_sample_fences_sibling_return(self):
        with tempfile.TemporaryDirectory() as directory:
            wall = [time.time()]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            contexts = []
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                contexts.append(context)
                sibling = replace(command, execution_id='entry-sibling', idempotency_key='entry-sibling',
                                  timeout_seconds=100)
                kernel.submit(sibling)
                sibling_lease = kernel.claim_and_start('other', execution_id='entry-sibling')
                pending = kernel._prepare_handler_entry(sibling_lease)
                sibling_context = HandlerContext(sibling, sibling_lease,
                    HandlerEffects(kernel, sibling_lease, lambda: True), budget_envelope=pending,
                    service_spec={'entry_protocol': True, 'guard_budget': True})
                contexts.append(sibling_context)
                base = wall[0]
                wall[0] = base + 30
                with patch.object(kernel, '_finish_budget_sample',
                                  side_effect=TimeoutError('controlled acknowledgement failure')):
                    with self.assertRaises(TimeoutError):
                        sibling_context._capture_budget(timeout_seconds=.03)
                capture = sibling_context._budget_capture
                token, sampled = capture._pending
                self.assertGreaterEqual(sampled.checkpoint.wall_at, base + 30)
                self.assertEqual(('entry-sibling', 'sampling'), tuple(kernel._connection.execute(
                    'SELECT execution_id,reason FROM kernel_budget_samples WHERE token=?',
                    (token,)).fetchone()))
                wall[0] = base + 1
                outcome = {'kind': 'ok', 'value': 'returned'}
                _capture_completion_time(outcome, context)
                self.assertFalse(outcome['completion_time_known'], outcome)
                self.assertNotIn('completed_at', outcome)
                capture.finish_pending(sampled, timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertGreaterEqual(kernel.current_time(), base + 30)
            finally:
                for item in reversed(contexts):
                    item.close()
                kernel.close()

    def test_foreign_pending_entry_elapsed_projection_keeps_return_unknown(self):
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope

        with tempfile.TemporaryDirectory() as directory:
            base = time.time()
            wall = [base]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            contexts = []
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                contexts.append(context)
                sibling = replace(command, execution_id='entry-sibling', idempotency_key='entry-sibling',
                                  timeout_seconds=100)
                kernel.submit(sibling)
                sibling_lease = kernel.claim_and_start('other', execution_id='entry-sibling')
                pending = kernel._prepare_handler_entry(sibling_lease)
                sibling_context = HandlerContext(sibling, sibling_lease,
                    HandlerEffects(kernel, sibling_lease, lambda: True), budget_envelope=pending,
                    service_spec={'entry_protocol': True, 'guard_budget': True})
                contexts.append(sibling_context)

                wall[0] = base + 20
                enter_handler = BudgetEnvelope.enter_handler

                entered, release = threading.Event(), threading.Event()
                errors = []
                projection_durations = []

                def delayed_entry(*args, **kwargs):
                    started = time.monotonic()
                    entered.set()
                    if not release.wait(3):
                        raise TimeoutError('entry interleaving timed out')
                    projection_durations.append(time.monotonic() - started)
                    return enter_handler(*args, **kwargs)

                def run_entry():
                    try:
                        sibling_context._enter_handler()
                    except BaseException as error:
                        errors.append(error)

                with patch.object(BudgetEnvelope, 'enter_handler', delayed_entry):
                    worker = threading.Thread(target=run_entry)
                    worker.start()
                    try:
                        self.assertTrue(entered.wait(3))
                        wall[0] = base + 2
                        kernel.submit(replace(command, execution_id='writer', idempotency_key='writer'))
                        wall[0] = base + 1
                        outcome = {'kind': 'ok', 'value': 'returned'}
                        _capture_completion_time(outcome, context)
                        # A valid projection may exceed one storage admission.
                        time.sleep(.15)
                    finally:
                        release.set()
                        worker.join(3)
                    self.assertFalse(worker.is_alive())
                    self.assertFalse(errors, errors)
                    self.assertGreaterEqual(projection_durations[0], .15)
                sampled = sibling_context.budget_envelope
                watermark = kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0]
                self.assertGreaterEqual(watermark, sampled.checkpoint.wall_at)
                confirmed = kernel.confirm_handler_entry(sibling_lease, sampled)
                self.assertGreaterEqual(confirmed.checkpoint.wall_at, sampled.checkpoint.wall_at)
                self.assertFalse(outcome['completion_time_known'], outcome)
                self.assertNotIn('completed_at', outcome)
            finally:
                for item in reversed(contexts):
                    item.close()
                kernel.close()

    def test_legacy_context_publishes_sample_before_return_without_guard_flag(self):
        """SQLite contexts publish their sample even without the guard flag."""
        with tempfile.TemporaryDirectory() as directory:
            wall = [time.time()]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            contexts = []
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                contexts.append(context)
                sibling = replace(command, execution_id='legacy-sibling', idempotency_key='legacy-sibling',
                                  timeout_seconds=100)
                kernel.submit(sibling)
                sibling_lease = kernel.claim_and_start('other', execution_id='legacy-sibling')
                sibling_envelope = kernel.prepare_execution_budget(sibling_lease).enter_handler(
                    100, origin_id='execution:legacy-sibling')
                sibling_envelope = kernel.confirm_handler_entry(sibling_lease, sibling_envelope)
                sibling_context = HandlerContext(sibling, sibling_lease,
                    HandlerEffects(kernel, sibling_lease, lambda: True), budget_envelope=sibling_envelope)
                contexts.append(sibling_context)
                base = wall[0]
                wall[0] = base + 30
                for attempt in range(3):
                    try:
                        _ = sibling_context.budget
                        break
                    except TimeoutError:
                        if attempt == 2:
                            raise
                sampled = sibling_context.budget_envelope
                self.assertGreaterEqual(sampled.checkpoint.wall_at, base + 30)
                self.assertGreaterEqual(kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0],
                    sampled.checkpoint.wall_at)
                wall[0] = base + 2
                kernel.submit(replace(command, execution_id='legacy-writer', idempotency_key='legacy-writer'))
                wall[0] = base + 1
                self.assertIsNone(kernel._connection.execute(
                    'SELECT token FROM kernel_budget_samples LIMIT 1').fetchone())
                self.assertEqual('confirmed', kernel.get_execution_limits('legacy-sibling')['entry_state'])
                outcome = {'kind': 'ok', 'value': 'returned'}
                _capture_completion_time(outcome, context)
                recorded = kernel.record_execution_budget(sibling_lease, sampled)
                kernel._sample_budget('legacy-sibling', recorded, timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertGreaterEqual(kernel.current_time(), base + 30)
                self.assertTrue(outcome['completion_time_known'], outcome)
                self.assertGreaterEqual(outcome['completed_at'], sampled.checkpoint.wall_at)
                self.assertGreater(outcome['completed_at'], base + 10)
                self.assertEqual(envelope.constraints, context.budget_envelope.constraints)
            finally:
                for item in reversed(contexts):
                    item.close()
                kernel.close()


if __name__ == '__main__':
    unittest.main()
