"""Persistent Runtime must reject unavailable completion storage before claim."""
from pathlib import Path
import shutil
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.runtime import _UnpersistedDiagnosticsError


class RuntimeSettlementInitializationTests(unittest.TestCase):
    def test_initialization_failure_prevents_claim_and_preserves_original_cause(self):
        directory = Path(tempfile.mkdtemp(prefix='sdk-settlement-initialization-'))
        calls = []
        def handler(payload, context):
            calls.append(payload)
            return 'done'
        handler.__execution_kernel_revision__ = 'settlement-startup-v1'
        handlers = {('work', 1): handler}
        failure = TimeoutError('injected journal initialization failure')
        runtime = None
        complete = False
        try:
            with patch('dispatcher_sdk.execution_kernel.runtime.SettlementJournal.__init__',
                       side_effect=failure):
                runtime = Kernel.open_sqlite(directory / 'kernel', handlers, isolation_mode='thread')
            original_deadline = time.monotonic() + 30
            runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                correlation_id='job', timeout_seconds=30, payload='input'))
            before = runtime.kernel.get('job')
            # Trap claim without modifying persistent state even on the broken version.
            with patch.object(runtime.kernel, 'claim_and_start',
                              side_effect=AssertionError('claim reached without settlement storage')) as claim:
                with self.assertRaises(_UnpersistedDiagnosticsError) as raised:
                    runtime.run_once(execution_id='job')
                self.assertIs(raised.exception.__cause__, failure)
                claim.assert_not_called()
            after = runtime.kernel.get('job')
            self.assertEqual((after.state, after.attempt, after.fence),
                             (before.state, before.attempt, before.fence))
            self.assertEqual(calls, [])
            runtime.close()
            runtime = Kernel.open_sqlite(directory / 'kernel', handlers, isolation_mode='thread')
            result = runtime.run_once(execution_id='job')
            # run_once may return a captured result pending durable settlement.
            # Observe the same generation without invoking the handler again.
            while result.state == 'running' and time.monotonic() < original_deadline:
                remaining = original_deadline - time.monotonic()
                if remaining <= 0:
                    break
                runtime.recover_completions(timeout_seconds=min(.1, remaining))
                result = runtime.kernel.get('job')
            self.assertEqual(result.state, 'succeeded')
            self.assertEqual(calls, ['input'])
            runtime.close()
            runtime = None
            complete = True
        finally:
            if runtime is not None:
                runtime.close()
            if complete:
                shutil.rmtree(directory)
            else:
                print('retained_settlement_initialization_state=' + str(directory))
