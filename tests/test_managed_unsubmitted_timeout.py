"""A live monitor decides expiry before submission without inventing entry."""
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel


def handler(payload, context):
    raise AssertionError('expired work was invoked')


handler.__execution_kernel_revision__ = 'managed-unsubmitted-expiry-v1'


class ManagedUnsubmittedTimeoutTests(unittest.TestCase):
    def run_case(self, revoke, *, before_prepare=False):
        with tempfile.TemporaryDirectory() as directory:
            with Kernel.open_sqlite(Path(directory) / 'kernel.db', {'work': handler},
                                    isolation_mode='thread', managed_delivery=True) as runtime:
                runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                    correlation_id='job', timeout_seconds=1, deadline_at=time.time() + 1, payload={}))
                prepare = runtime._prepare_handler_admission
                complete = runtime.kernel._complete_monitor_timeout
                seen = []
                def delayed(*args, **kwargs):
                    if before_prepare:
                        time.sleep(1.1)
                    value = prepare(*args, **kwargs)
                    if not before_prepare:
                        self.assertIsNone(value[1])
                        time.sleep(1.1)
                    return value
                def decision(*args, **kwargs):
                    seen.append(kwargs['budget_envelope'])
                    if revoke:
                        runtime.request_stop()
                    return complete(*args, **kwargs)
                with patch.object(runtime, '_prepare_handler_admission', side_effect=delayed), \
                        patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=decision), \
                        patch.object(runtime._thread_executor, 'submit', side_effect=AssertionError('submitted')):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(1, len(seen))
                self.assertIsNone(seen[0].started_at)
                self.assertEqual((1, 1), (result.attempt, result.fence))
                if revoke:
                    self.assertEqual('running', result.state)
                    self.assertIsNone(result.result)
                else:
                    self.assertEqual('timed_out', result.state)
                    self.assertEqual('timed_out', runtime.kernel.get('job').state)
                    self.assertEqual(0, len(runtime.kernel.effect_ids_for_attempt('job', 1, 1)))

    def test_expiry_before_submission_commits_exact_timeout(self):
        self.run_case(False)

    def test_stop_before_decision_prevents_timeout_commit(self):
        self.run_case(True)

    def test_expiry_during_preparation_commits_without_submission(self):
        self.run_case(False, before_prepare=True)
