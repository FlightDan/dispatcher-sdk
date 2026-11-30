"""Preserve original pre-business failures across outcome serialization."""
import unittest
from types import SimpleNamespace
from dispatcher_sdk.execution_kernel._process_runtime import invoke_handler


class EntryFailureDiagnosticTests(unittest.TestCase):
    def test_original_entry_error_keeps_stack_without_calling_handler(self):
        calls = []
        def enter():
            raise TimeoutError("original admission failure")
        context = SimpleNamespace(_enter_handler=enter, effects=SimpleNamespace(effect_ids=[]))
        outcome = invoke_handler(lambda *args: calls.append(1), None, context)
        self.assertEqual(calls, [])
        self.assertEqual(outcome['kind'], 'error')
        self.assertEqual(outcome['code'], 'handler_error')
        self.assertEqual(outcome['message'], 'original admission failure')
        details = outcome['details']['entry_failure']
        self.assertEqual(details['stage'], 'handler_entry')
        self.assertEqual(details['exception_type'], 'TimeoutError')
        self.assertIn('in enter', details['traceback'])
        self.assertIn('original admission failure', details['traceback'])
