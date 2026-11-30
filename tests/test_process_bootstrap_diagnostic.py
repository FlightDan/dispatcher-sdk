"""Worker bootstrap failures remain observable when exception formatting fails."""

import json
import builtins
import multiprocessing
import os
import pickle
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import _process_runtime
from dispatcher_sdk.execution_kernel._process_runtime import _bootstrap_diagnostic, _worker_entry


class BrokenMessage(Exception):
    def __str__(self):
        raise KeyboardInterrupt('formatting interrupted')


class BrokenNotes(BrokenMessage):
    def __getattribute__(self, name):
        if name == '__notes__':
            raise KeyboardInterrupt('notes unavailable')
        return super().__getattribute__(name)


def fail_deserialization():
    raise BrokenNotes()


class BootstrapPayload:
    def __reduce__(self):
        return fail_deserialization, ()


def worker_process(payload, sender):
    code = _worker_entry('', payload, None, None, None, sender)
    os._exit(code)


def worker_setpgid_failure(sender):
    with patch('dispatcher_sdk.execution_kernel._process_runtime.os.setpgid', side_effect=OSError('setpgid failure')):
        code = _worker_entry('', b'', None, None, None, sender)
    os._exit(code)


@unittest.skipUnless(os.name == 'posix', 'POSIX worker entry')
class ProcessBootstrapDiagnosticTests(unittest.TestCase):
    def test_worker_reports_unformattable_deserialization_error(self):
        context = multiprocessing.get_context('fork')
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(target=worker_process, args=(pickle.dumps(BootstrapPayload()), sender))
        try:
            process.start()
            sender.close()
            self.assertTrue(receiver.poll(5), 'worker did not send a failure packet')
            packet = json.loads(receiver.recv_bytes().decode('utf-8'))
            process.join(5)
            self.assertEqual(process.exitcode, 70)
            self.assertEqual(packet['kind'], 'worker_failed')
            self.assertEqual(packet['exception_type'], 'BrokenNotes')
            self.assertEqual(packet['details']['stage'], 'worker_deserialization')
            self.assertIn('KeyboardInterrupt', packet['message'])
            self.assertIn('Traceback formatting unavailable: KeyboardInterrupt', packet['details']['traceback'])
            self.assertIn('fail_deserialization', packet['details']['traceback'])
        finally:
            receiver.close()
            sender.close()
            if process.is_alive():
                process.terminate()
                process.join(5)

    def test_unprintable_message_remains_identified(self):
        diagnostic = _bootstrap_diagnostic(BrokenMessage(), 'worker_deserialization')
        self.assertEqual(diagnostic['exception_type'], 'BrokenMessage')
        self.assertIn('KeyboardInterrupt', diagnostic['message'])
        self.assertEqual(diagnostic['stage'], 'worker_deserialization')

    def test_diagnostics_remain_bounded_for_long_messages(self):
        try:
            raise ValueError('x' * 30000)
        except ValueError as error:
            diagnostic = _bootstrap_diagnostic(error, 'test_stage')
        self.assertEqual(diagnostic['exception_type'], 'ValueError')
        self.assertEqual(diagnostic['stage'], 'test_stage')
        self.assertLessEqual(len(diagnostic['message'].encode()), 4096)
        self.assertLessEqual(len(diagnostic['traceback'].encode()), 16384)
        self.assertTrue(diagnostic['message_truncated'])
        self.assertTrue(diagnostic['traceback_truncated'])

    def test_exception_type_name_is_bounded_and_truncation_is_explicit(self):
        exception = type('X' * 300000, (Exception,), {})('failure')
        diagnostic = _bootstrap_diagnostic(exception, 'worker_setup')
        self.assertEqual(len(diagnostic['exception_type'].encode()), 512)
        self.assertTrue(diagnostic['exception_type_truncated'])
        self.assertFalse(diagnostic['exception_type_unavailable'])
        self.assertLessEqual(len(diagnostic['traceback'].encode()), 16384)

    def test_metaclass_name_hook_cannot_hide_original_type(self):
        class HostileMeta(type):
            def __getattribute__(cls, name):
                if name == '__name__':
                    raise KeyboardInterrupt('name unavailable')
                return super().__getattribute__(name)
        class OriginalError(Exception, metaclass=HostileMeta):
            pass
        diagnostic = _bootstrap_diagnostic(OriginalError('failure'), 'worker_setup')
        self.assertEqual(diagnostic['exception_type'], 'OriginalError')
        self.assertFalse(diagnostic['exception_type_truncated'])
        self.assertFalse(diagnostic['exception_type_unavailable'])

    def test_unavailable_type_name_is_explicit(self):
        class HostileMeta(type):
            @property
            def __name__(cls):
                raise KeyboardInterrupt('name unavailable')
        class OriginalError(Exception, metaclass=HostileMeta):
            pass
        diagnostic = _bootstrap_diagnostic(OriginalError('failure'), 'worker_setup')
        self.assertEqual(diagnostic['exception_type'], '<unavailable>')
        self.assertTrue(diagnostic['exception_type_unavailable'])
        self.assertFalse(diagnostic['exception_type_truncated'])

    def test_deep_traceback_marks_frame_limit(self):
        def nested(depth):
            if depth:
                return nested(depth - 1)
            raise ValueError('deep')
        try:
            nested(25)
        except ValueError as error:
            diagnostic = _bootstrap_diagnostic(error, 'worker_setup')
        self.assertTrue(diagnostic['traceback_truncated'])
        self.assertTrue(diagnostic['traceback_truncation_known'])
        self.assertIsNone(diagnostic['traceback_complete'])

    def test_nested_cause_with_deep_traceback_leaves_truncation_unknown(self):
        def nested(depth):
            if depth:
                return nested(depth - 1)
            raise ValueError('deep cause')
        try:
            try:
                nested(25)
            except ValueError as cause:
                raise RuntimeError('outer') from cause
        except RuntimeError as error:
            diagnostic = _bootstrap_diagnostic(error, 'worker_setup')
        self.assertFalse(diagnostic['traceback_truncation_known'])
        self.assertIsNone(diagnostic['traceback_complete'])

    @unittest.skipUnless(hasattr(builtins, 'ExceptionGroup'), 'exception groups require Python 3.11')
    def test_group_with_deep_member_leaves_truncation_unknown(self):
        def nested(depth):
            if depth:
                return nested(depth - 1)
            raise ValueError('deep member')
        try:
            try:
                nested(25)
            except ValueError as member:
                raise builtins.ExceptionGroup('outer', [member]) from None
        except builtins.ExceptionGroup as error:
            diagnostic = _bootstrap_diagnostic(error, 'worker_setup')
        self.assertFalse(diagnostic['traceback_truncation_known'])
        self.assertIsNone(diagnostic['traceback_complete'])

    def test_fallback_marks_truncated_filename_and_incomplete_formatting(self):
        code = compile('raise error', 'long_path_' + 'x' * 2000, 'exec')
        try:
            exec(code, {'error': BrokenNotes()})
        except BrokenNotes as error:
            diagnostic = _bootstrap_diagnostic(error, 'worker_setup')
        self.assertTrue(diagnostic['traceback_truncated'])
        self.assertFalse(diagnostic['traceback_complete'])
        self.assertIn('long_path_', diagnostic['traceback'])
        self.assertLessEqual(len(diagnostic['traceback'].encode()), 16384)

    def test_fallback_interruption_does_not_claim_known_truncation(self):
        try:
            raise BrokenNotes()
        except BrokenNotes as error:
            bounded = _process_runtime._bounded_diagnostic_text
            def interrupt_frame(value, limit):
                if value == __file__ and limit == 512:
                    raise KeyboardInterrupt('frame access interrupted')
                return bounded(value, limit)
            with patch.object(_process_runtime, '_bounded_diagnostic_text', side_effect=interrupt_frame):
                diagnostic = _bootstrap_diagnostic(error, 'worker_setup')
        self.assertIn('Original traceback unavailable', diagnostic['traceback'])
        self.assertFalse(diagnostic['traceback_complete'])
        self.assertFalse(diagnostic['traceback_truncated'])
        self.assertFalse(diagnostic['traceback_truncation_known'])

    def test_process_group_failure_reports_setup_stage(self):
        context = multiprocessing.get_context('fork')
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(target=worker_setpgid_failure, args=(sender,))
        try:
            process.start()
            sender.close()
            self.assertTrue(receiver.poll(5))
            packet = json.loads(receiver.recv_bytes().decode('utf-8'))
            process.join(5)
            self.assertEqual(process.exitcode, 70)
            self.assertEqual(packet['exception_type'], 'OSError')
            self.assertEqual(packet['details']['stage'], 'worker_process_setup')
        finally:
            receiver.close()
            sender.close()
            if process.is_alive():
                process.terminate()
                process.join(5)
