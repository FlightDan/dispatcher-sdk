"""Exercise serialization failures in the real isolated worker."""
import json
import os
import signal
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel._process_runtime import _serialize_handler_outcome


class UnformattableResultError(Exception):
    def __str__(self):
        raise KeyboardInterrupt('cannot format')


class InvalidResult(dict):
    def __init__(self, marker):
        super().__init__(value=1)
        self.marker = marker

    def items(self):
        Path(self.marker).write_text('serialization reached')
        raise UnformattableResultError()


class InvalidResultHandler:
    __execution_kernel_revision__ = 'invalid-result-v1'

    def __call__(self, payload, context):
        return InvalidResult(payload['marker'])


class UnicodeResultHandler:
    __execution_kernel_revision__ = 'unicode-result-v1'

    def __call__(self, payload, context):
        return chr(0xD800) if payload['invalid'] else '你好 🌍'


@unittest.skipUnless(sys.platform.startswith('linux'), 'requires native Linux process containment')
class ProcessInvalidResultTests(unittest.TestCase):
    def test_unicode_results_cross_actual_worker_transport(self):
        directory = Path(tempfile.mkdtemp(prefix='sdk-unicode-result-'))
        runtime = Kernel.open_sqlite(directory / 'kernel.sqlite3',
            {'work': UnicodeResultHandler()}, isolation_mode='process')
        try:
            for name, invalid in [('bad', True), ('good', False)]:
                command = runtime.command('work', execution_id=name, idempotency_key=name,
                    correlation_id=name, timeout_seconds=8, payload={'invalid': invalid})
                runtime.submit(command)
                result = runtime.run_once(execution_id=name)
                if invalid:
                    self.assertEqual(result.state, 'failed', result.to_dict())
                    self.assertEqual(result.result.error.code, 'budget_clock_unknown')
                    failure = result.result.error.details['business_outcome']
                    self.assertEqual(failure['code'], 'invalid_handler_result')
                    self.assertEqual(failure['details']['exception_type'], 'UnicodeEncodeError')
                else:
                    self.assertEqual(result.state, 'succeeded', result.to_dict())
                    self.assertEqual(result.result.value, '你好 🌍')
        finally:
            runtime.close()

    def test_unformattable_error_from_actual_worker_serialization(self):
        directory = Path(tempfile.mkdtemp(prefix='sdk-invalid-result-'))
        marker = directory / 'serialized'
        runtime = Kernel.open_sqlite(directory / 'kernel.sqlite3',
            {'work': InvalidResultHandler()}, isolation_mode='process')
        try:
            command = runtime.command('work', execution_id='job', idempotency_key='job',
                correlation_id='job', timeout_seconds=8, payload={'marker': str(marker)})
            runtime.submit(command)
            result = runtime.run_once(execution_id='job')
            self.assertTrue(marker.exists())
            self.assertEqual(result.state, 'failed', result.to_dict())
            # Serialization happens after the captured handler completion; that
            # timestamp cannot establish when the serialization failure occurred.
            self.assertEqual(result.result.error.code, 'budget_clock_unknown')
            failure = result.result.error.details['business_outcome']
            self.assertEqual(failure['code'], 'invalid_handler_result')
            self.assertEqual(failure['details']['exception_type'], 'UnformattableResultError')
            self.assertTrue(failure['details']['exception_message_unavailable'])
        finally:
            runtime.close()

    def test_control_interrupt_propagates_from_serialization(self):
        interrupt = KeyboardInterrupt('external interruption')

        class InterruptingDict(dict):
            def items(self):
                raise interrupt

        with self.assertRaises(KeyboardInterrupt) as caught:
            _serialize_handler_outcome({'value': InterruptingDict(a=1)}, SimpleNamespace(effect_ids=[]))
        self.assertIs(caught.exception, interrupt)

    def test_standard_json_failure_retains_message(self):
        result = json.loads(_serialize_handler_outcome({'value': {1}}, SimpleNamespace(effect_ids=[])))
        self.assertEqual(result['code'], 'invalid_handler_result')
        self.assertIn('Object of type set is not JSON serializable', result['message'])

    def test_custom_error_with_unformattable_message_is_retained(self):
        class BadStringError(Exception):
            def __str__(self):
                raise RuntimeError('formatting failed')

        class BadDict(dict):
            def items(self):
                raise BadStringError()

        result = json.loads(_serialize_handler_outcome({'value': BadDict(a=1)}, SimpleNamespace(effect_ids=[])))
        self.assertEqual(result['code'], 'invalid_handler_result')
        self.assertEqual(result['details']['exception_type'], 'BadStringError')
        self.assertTrue(result['details']['exception_message_unavailable'])

    def test_custom_error_type_name_is_bounded(self):
        error_type = type('X' * 10000, (Exception,), {})

        class BadDict(dict):
            def items(self):
                raise error_type()

        result = json.loads(_serialize_handler_outcome({'value': BadDict(a=1)}, SimpleNamespace(effect_ids=[])))
        self.assertLessEqual(len(result['details']['exception_type'].encode()), 512)
        self.assertTrue(result['details']['exception_type_truncated'])

    def test_os_interrupt_during_serialization_propagates(self):
        class SignallingDict(dict):
            def items(self):
                os.kill(os.getpid(), signal.SIGINT)
                return super().items()

        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        try:
            with self.assertRaises(KeyboardInterrupt):
                _serialize_handler_outcome({'value': SignallingDict(a=1)}, SimpleNamespace(effect_ids=[]))
        finally:
            signal.signal(signal.SIGINT, previous)

    def test_os_interrupt_during_error_formatting_propagates(self):
        import inspect

        lines, first = inspect.getsourcelines(_serialize_handler_outcome)
        target = next(first + i for i, line in enumerate(lines)
                      if 'formatted, truncated = _bounded_diagnostic_text' in line)
        previous_signal = signal.signal(signal.SIGINT, signal.default_int_handler)
        previous_trace = sys.gettrace()

        def interrupt_at_format(frame, event, arg):
            if frame.f_code is _serialize_handler_outcome.__code__ and event == 'line' and frame.f_lineno == target:
                os.kill(os.getpid(), signal.SIGINT)
            return interrupt_at_format

        try:
            sys.settrace(interrupt_at_format)
            with self.assertRaises(KeyboardInterrupt):
                _serialize_handler_outcome({'value': {1}}, SimpleNamespace(effect_ids=[]))
        finally:
            sys.settrace(previous_trace)
            signal.signal(signal.SIGINT, previous_signal)

