"""Native verification must retain swallowed completion failure locations."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch
from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
from tests.test_settlement_operation_observer import verifier


class OwnedCompletionObserverTests(unittest.TestCase):
    def test_exact_original_failure_is_retained_without_private_text(self):
        lease=SimpleNamespace(execution_id='job',attempt=1,fence=2)
        failure=TimeoutError('PRIVATE credential result')
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            with patch.object(InProcessRuntime,'_complete_live_owned_candidate',side_effect=failure):
                with verifier.observe_owned_completion_failures(root):
                    for _ in range(10):
                        with self.assertRaises(TimeoutError) as caught:
                            InProcessRuntime._complete_live_owned_candidate(None,None,lease)
                        self.assertIs(caught.exception,failure)
            text=(root/'owned-completion-failures.json').read_text()
            records=json.loads(text)
            self.assertEqual(len(records),8)
            self.assertEqual(records[0]['execution_id'],'job')
            self.assertEqual(records[0]['exception_locations'][0]['exception_type'],'TimeoutError')
            self.assertTrue(records[0]['exception_locations'][0]['frames'])
            self.assertLessEqual(len(records[-1]['exception_locations'][0]['frames']),16)
            self.assertNotIn('PRIVATE',text)

    def test_diagnostic_interrupt_cannot_replace_original_failure(self):
        failure=RuntimeError('original')
        lease=SimpleNamespace(execution_id='job',attempt=1,fence=2)
        with patch.object(InProcessRuntime,'_complete_live_owned_candidate',side_effect=failure):
            with verifier.observe_owned_completion_failures(Path('/unused')):
                with patch.object(verifier,'exception_locations',side_effect=KeyboardInterrupt()):
                    with self.assertRaises(RuntimeError) as caught:
                        InProcessRuntime._complete_live_owned_candidate(None,None,lease)
        self.assertIs(caught.exception,failure)

    def test_exact_return_and_call_are_preserved(self):
        result=object()
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(InProcessRuntime,'_complete_live_owned_candidate',return_value=result) as original:
                with verifier.observe_owned_completion_failures(Path(directory)):
                    self.assertIs(InProcessRuntime._complete_live_owned_candidate('runtime','owner','lease','candidate',active=True),result)
                original.assert_called_once_with('runtime','owner','lease','candidate',active=True)
            self.assertFalse((Path(directory)/'owned-completion-failures.json').exists())
