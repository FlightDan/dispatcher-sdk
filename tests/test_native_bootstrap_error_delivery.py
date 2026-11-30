"""Real process Runtime preserves an unformattable bootstrap failure."""
import sys
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import Kernel


class UnformattableBootstrapError(Exception):
    def __str__(self):
        raise KeyboardInterrupt('message unavailable')

    def __getattribute__(self, name):
        if name == '__notes__':
            raise KeyboardInterrupt('notes unavailable')
        return super().__getattribute__(name)


class BootstrapHandler:
    __execution_kernel_revision__ = 'native-bootstrap-unformattable-v1'

    def __init__(self, marker):
        # Pickle omits __setstate__ for an empty instance state.
        self.marker = str(marker)

    def __setstate__(self, state):
        raise UnformattableBootstrapError()

    def __call__(self, payload, context):
        Path(self.marker).write_text('entered')
        raise AssertionError('handler must not be entered')


@unittest.skipUnless(sys.platform.startswith('linux'), 'requires native Linux process containment')
class NativeBootstrapErrorDeliveryTests(unittest.TestCase):
    def test_process_runtime_retains_bootstrap_error_and_does_not_enter_handler(self):
        directory = tempfile.mkdtemp(prefix='sdk-bootstrap-error-delivery-')
        print('bootstrap_error_evidence=' + directory, flush=True)
        marker = Path(directory) / 'handler-entered'
        runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite3',
            {'work': BootstrapHandler(marker)}, isolation_mode='process')
        try:
            command = runtime.command('work', execution_id='job', idempotency_key='job',
                correlation_id='job', timeout_seconds=8, payload={})
            runtime.submit(command)
            result = runtime.run_once(execution_id='job')
            self.assertEqual(result.state, 'failed', result.to_dict())
            details = result.result.error.details
            self.assertEqual(details['exception_type'], 'UnformattableBootstrapError')
            self.assertEqual(details['stage'], 'worker_deserialization')
            self.assertFalse(details['traceback_complete'])
            self.assertIn('KeyboardInterrupt', details['message'])
            self.assertIn('__setstate__', details['traceback'])
            self.assertFalse(marker.exists())
            observed = runtime.observe('job', timeout=1)
            self.assertTrue(observed['current'], observed)
            self.assertTrue(observed['diagnostics']['complete'], observed.get('diagnostic_receipt_error'))
            self.assertFalse(observed['diagnostics']['has_more'])
            self.assertIn('worker_bootstrap_failed', {item['phase'] for item in observed['diagnostics']['notes']})
            self.assertNotIn('handler_entered',
                {item['phase'] for item in observed.get('phases', [])})
        finally:
            try:
                runtime.close()
            except Exception:
                print('diagnostic_debug', runtime._diagnostic_errors, runtime._diagnostic_unknown_handoffs,
                      runtime._diagnostic_failed_executions, runtime._diagnostic_pending, flush=True)
                raise


if __name__ == '__main__':
    unittest.main()
