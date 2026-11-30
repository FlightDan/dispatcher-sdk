"""Failure collection must preserve the SDK's original control flow."""
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation

spec = importlib.util.spec_from_file_location('settlement_operation_observer',
    Path(__file__).resolve().parents[1] / 'scripts/verify_agent_control.py')
verifier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verifier)

class OperationObserverTests(unittest.TestCase):
    def test_original_failure_and_bounded_private_free_locations(self):
        failure = RuntimeError('PRIVATE CREDENTIAL')
        owner = SimpleNamespace(_state='open')
        def failed(owner, *args, **kwargs):
            owner._state = 'unknown'
            raise failure
        with tempfile.TemporaryDirectory() as directory, patch.object(SettlementIntentActivation, '_operation', failed):
            with verifier.observe_settlement_operations(Path(directory)):
                for _ in range(20):
                    with self.assertRaises(RuntimeError) as caught:
                        SettlementIntentActivation._operation(owner, 'note', 100)
                    self.assertIs(caught.exception, failure)
            text = (Path(directory)/'settlement-operation-failures.json').read_text()
            records = json.loads(text)
            self.assertEqual(len(records), 16)
            self.assertEqual(records[0]['state_before'], 'open')
            self.assertEqual(records[0]['state_after'], 'unknown')
            self.assertNotIn('PRIVATE', text)

    def test_normal_failures_cannot_exhaust_unknown_observation_capacity(self):
        owner = SimpleNamespace(_state='open')
        failure = RuntimeError('original')
        def failed(owner, operation, *args, **kwargs):
            if operation == 'first-unknown':
                owner._state = 'unknown'
            raise failure
        with tempfile.TemporaryDirectory() as directory, patch.object(SettlementIntentActivation, '_operation', failed):
            with verifier.observe_settlement_operations(Path(directory)):
                for operation in ['ordinary'] * 20 + ['first-unknown'] + ['later'] * 20:
                    with self.assertRaises(RuntimeError) as caught:
                        SettlementIntentActivation._operation(owner, operation, 100)
                    self.assertIs(caught.exception, failure)
            general = json.loads((Path(directory)/'settlement-operation-failures.json').read_text())
            critical = json.loads((Path(directory)/'settlement-operation-unknown-failures.json').read_text())
            self.assertEqual(len(general), 16)
            self.assertTrue(all(row['state_after'] == 'open' for row in general))
            self.assertEqual(len(critical), 8)
            self.assertEqual(critical[0]['operation'], 'first-unknown')
            self.assertEqual(critical[0]['state_before'], 'open')
            self.assertEqual(critical[0]['state_after'], 'unknown')

    def test_publication_error_preserves_original_interrupt(self):
        failure = KeyboardInterrupt()
        with patch.object(SettlementIntentActivation, '_operation', side_effect=failure):
            with verifier.observe_settlement_operations(Path('/nonexistent/observer-test-output')):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    SettlementIntentActivation._operation(SimpleNamespace(_state='open'), 'note', 100)
        self.assertIs(caught.exception, failure)

    def test_diagnostic_interrupt_cannot_replace_original_failure(self):
        original = RuntimeError('original')
        with patch.object(SettlementIntentActivation, '_operation', side_effect=original):
            with verifier.observe_settlement_operations(Path('/unused')):
                with patch.object(verifier, 'timestamp', side_effect=SystemExit(7)):
                    with self.assertRaises(RuntimeError) as caught:
                        SettlementIntentActivation._operation(SimpleNamespace(_state='open'), 'note', 100)
        self.assertIs(caught.exception, original)

    def test_success_preserves_exact_return_and_arguments(self):
        result = object()
        with tempfile.TemporaryDirectory() as directory, patch.object(SettlementIntentActivation, '_operation', return_value=result) as original:
            owner = SimpleNamespace(_state='open')
            with verifier.observe_settlement_operations(Path(directory)):
                self.assertIs(SettlementIntentActivation._operation(owner, 'note', 100, 'arg', key='value'), result)
            original.assert_called_once_with(owner, 'note', 100, 'arg', key='value')
            self.assertFalse((Path(directory)/'settlement-operation-failures.json').exists())
