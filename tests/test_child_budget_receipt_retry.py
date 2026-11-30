"""A short receipt window must retain and publish the same captured fact."""
from pathlib import Path
from contextlib import contextmanager
import tempfile
import json
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel, ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.children import _RetryWindow, ChildExecutionError
from dispatcher_sdk.execution_kernel import supervision
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError

_RETAINED = []


class ChildBudgetReceiptRetryTests(unittest.TestCase):
    @contextmanager
    def fixture(self, mode):
        directory = Path(tempfile.mkdtemp(prefix='sdk-child-receipt-'))
        kernel = SQLiteKernel(directory / 'kernel')
        try:
            yield kernel
        finally:
            if mode == 'uncaptured':
                # An uncaptured owner must remain unknown even at close; keep
                # its actual context and store rather than deleting evidence.
                _RETAINED.append((directory, kernel))
                with self.assertRaisesRegex(BudgetClockUnknownError, 'cleanup_pending'):
                    kernel.close()
            else:
                kernel.close()

    def test_receipt_encoding_timeout_resumes_exact_sample_in_original_window(self):
        self.exercise('success')

    def test_unknown_cleanup_is_not_retried(self):
        self.exercise('cleanup')

    def test_uncaptured_marker_is_not_resampled(self):
        self.exercise('uncaptured')

    def test_stop_preserves_original_pending_fact(self):
        self.exercise('stop')

    def test_original_cutoff_preserves_original_pending_fact(self):
        self.exercise('expiry')

    def exercise(self, mode):
        with self.fixture(mode) as kernel:
            command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1,
                                         RetryPolicy(), 3, {})
            kernel.submit(command)
            lease = kernel.claim_and_start('worker', execution_id='job')
            envelope = kernel.prepare_execution_budget(lease).enter_handler(3, origin_id='execution:job')
            kernel.record_execution_budget(lease, envelope)
            if mode == 'expiry':
                envelope = envelope.derive(source='tool', origin_id='original-call', timeout_seconds=.3)
            stop = threading.Event()
            window = _RetryWindow(envelope, kernel, stop=stop)
            deadline = window.deadline
            original_encode = supervision._encode_budget_receipt
            original_begin = kernel._begin_budget_sample
            facts, tokens = [], []

            def delayed_encode(fact, cutoff):
                facts.append(fact)
                if len(facts) == 1 or mode == 'expiry':
                    # Expire the real encoder's original short deadline.
                    time.sleep(max(0, cutoff - time.monotonic()) + .01)
                if mode == 'stop':
                    stop.set()
                if mode == 'cleanup':
                    try:
                        return original_encode(fact, cutoff)
                    except TimeoutError as error:
                        raise error from RuntimeError('cleanup outcome unknown')
                return original_encode(fact, cutoff)

            def begin(*args, **kwargs):
                token = original_begin(*args, **kwargs)
                tokens.append(token)
                return token

            original_wall = kernel._wall_time
            def wall():
                if mode == 'uncaptured':
                    raise TimeoutError('budget receipt exhausted its original window')
                return original_wall()

            with patch.object(supervision, '_encode_budget_receipt', delayed_encode), \
                    patch.object(kernel, '_begin_budget_sample', begin), \
                    patch.object(kernel, '_wall_time', wall):
                if mode == 'success':
                    remaining = window.remaining()
                else:
                    expected = ChildExecutionError if mode == 'stop' else TimeoutError
                    with self.assertRaises(expected) as caught:
                        window.remaining()
            if mode != 'success':
                self.assertEqual(1, len(tokens))
                self.assertLessEqual(window.deadline, deadline)
                self.assertIsNotNone(window._pending_sample)
                self.assertEqual(tokens[0], window._pending_sample[0])
                if mode == 'uncaptured':
                    self.assertIsNone(window._pending_sample[1])
                    self.assertEqual([], facts)
                else:
                    self.assertIs(facts[0], window._pending_sample[1])
                if mode == 'cleanup':
                    self.assertEqual(1, len(facts))
                    self.assertIsInstance(caught.exception.__cause__, RuntimeError)
                self.assertIsNone(kernel._connection.execute(
                    'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?',
                    (tokens[0],)).fetchone())
                return
            self.assertGreater(remaining, 0)
            self.assertLessEqual(window.deadline, deadline)
            self.assertEqual(1, len(tokens), 'receipt retry must not resample')
            self.assertGreaterEqual(len(facts), 2)
            self.assertIs(facts[0], facts[1], 'retry must encode the retained input fact')
            # Later encoding may include the canonical output floor. The
            # receipt input must still identify the original captured fact.
            receipt = kernel._connection.execute(
                'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?',
                (tokens[0],)).fetchone()
            self.assertEqual(facts[0].to_dict(), json.loads(receipt[0]))
            self.assertIsNone(window._pending_sample)
            self.assertEqual('running', kernel.get('job').state)


if __name__ == '__main__':
    unittest.main()
