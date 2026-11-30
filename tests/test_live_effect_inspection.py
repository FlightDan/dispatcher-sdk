"""A failed live-effect precheck cannot discard an authenticated return."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel


def returned(payload, context):
    return {'original': 'handler return'}


returned.__execution_kernel_revision__ = 'live-effect-inspection-v1'


class LiveEffectInspectionTests(unittest.TestCase):
    def test_precheck_errors_preserve_return_for_atomic_completion(self):
        for error in (TimeoutError('control busy'), OSError('read unavailable')):
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as directory:
                with Kernel.open_sqlite(Path(directory) / 'kernel.db', {'work': returned},
                                        isolation_mode='thread', managed_delivery=True) as runtime:
                    original = runtime.kernel.effect_ids_for_attempt
                    failures = []
                    def inspect(*args, **kwargs):
                        if kwargs.get('states') == {'prepared', 'performing', 'indeterminate'}:
                            failures.append(type(error).__name__)
                            raise error
                        return original(*args, **kwargs)
                    runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job', correlation_id='job',
                                                   timeout_seconds=10, payload={}))
                    with patch.object(runtime.kernel, 'effect_ids_for_attempt', side_effect=inspect):
                        result = runtime.run_once(execution_id='job')
                    self.assertEqual([type(error).__name__], failures)
                    self.assertEqual('succeeded', result.state)
                    self.assertEqual({'original': 'handler return'}, result.result.value)
                    self.assertEqual((1, 1), (result.attempt, result.fence))
