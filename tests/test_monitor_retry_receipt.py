"""Exact retry-event evidence resolves an accepted attempt without resubmission."""
from dataclasses import replace
import sqlite3
import unittest

from dispatcher_sdk.execution_kernel import SQLiteKernel
from tests._acceptance_evidence import retained_directory
from tests.test_execution_kernel_v2_sqlite import Clock, make_command, make_result


class MonitorRetryReceiptTests(unittest.TestCase):
    def prepare(self, kernel, *, large=False):
        kernel.submit(make_command('x', attempts=2))
        lease = kernel.claim_and_start('owner')
        result = make_result(kernel, lease, status='failed', retryable=True)
        if large:
            result = replace(result, error=replace(result.error, details={'large': 'x' * (300 * 1024)}))
        queued = kernel.complete(lease, result)
        self.assertEqual(queued.state, 'queued')
        self.assertIsNone(queued.result)
        return lease, result, queued

    def test_exact_receipt_survives_later_claim_without_authorizing_it(self):
        root = retained_directory('sdk-monitor-retry-proof-')
        with SQLiteKernel(str(root/'kernel.db'), now=Clock()) as kernel:
            lease, result, queued = self.prepare(kernel)
            self.assertTrue(kernel._is_committed_retry_result(lease, result, queued.revision, timeout_seconds=.1))
            later = kernel.claim_and_start('later')
            self.assertEqual(later.attempt, 2)
            self.assertTrue(kernel._is_committed_retry_result(lease, result, queued.revision, timeout_seconds=.1))
            self.assertFalse(kernel._is_committed_retry_result(later, result, queued.revision, timeout_seconds=.1))
            self.assertEqual(kernel.get('x').state, 'running')
            self.assertIsNone(kernel.get('x').result)

    def test_other_result_revision_or_fence_is_not_a_receipt(self):
        root = retained_directory('sdk-monitor-retry-proof-refusal-')
        with SQLiteKernel(str(root/'kernel.db'), now=Clock()) as kernel:
            lease, result, queued = self.prepare(kernel)
            self.assertFalse(kernel._is_committed_retry_result(lease, replace(result, result_id='different'),
                queued.revision, timeout_seconds=.1))
            self.assertFalse(kernel._is_committed_retry_result(lease, result, queued.revision + 1, timeout_seconds=.1))
            self.assertFalse(kernel._is_committed_retry_result(replace(lease, fence=lease.fence+1),
                result, queued.revision, timeout_seconds=.1))

    def test_oversized_event_refused_and_connection_limit_restored(self):
        root = retained_directory('sdk-monitor-retry-proof-size-')
        with SQLiteKernel(str(root/'kernel.db'), now=Clock()) as kernel:
            lease, result, queued = self.prepare(kernel, large=True)
            previous = (kernel._connection.getlimit(sqlite3.SQLITE_LIMIT_LENGTH)
                        if hasattr(kernel._connection, 'getlimit') else None)
            with self.assertRaises((sqlite3.DataError, TimeoutError)):
                kernel._is_committed_retry_result(lease, result, queued.revision, timeout_seconds=.1)
            if previous is not None:
                self.assertEqual(kernel._connection.getlimit(sqlite3.SQLITE_LIMIT_LENGTH), previous)
            self.assertEqual(kernel.get('x').state, 'queued')
