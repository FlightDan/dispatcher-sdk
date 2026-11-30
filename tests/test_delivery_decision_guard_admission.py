"""Only an exact pre-entry refusal may authorize completion retry."""
import threading
import unittest
from types import SimpleNamespace
from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError


class DeliveryDecisionGuardAdmissionTests(unittest.TestCase):
    def make_runtime(self):
        journal, participant, ticket = object(), object(), object()
        condition = threading.Condition(threading.RLock())
        activation = SimpleNamespace(_condition=condition, _state='open',
            _tickets={ticket}, _journal=journal, _participant=participant)
        runtime = SimpleNamespace(_delivery_activation=activation, _delivery_ticket=ticket,
            _delivery_reconciler=SimpleNamespace(_borrowed_journal=journal,
                                                _borrowed_participant=participant))
        return runtime, activation

    def test_body_timeout_does_not_authorize_retry(self):
        runtime, activation = self.make_runtime()
        evidence = []
        error = TimeoutError('body failure')
        with self.assertRaises(TimeoutError) as caught:
            with InProcessRuntime._delivery_decision_guard(runtime, _admission_failure=evidence):
                raise error
        self.assertIs(caught.exception, error)
        self.assertEqual(evidence, [])
        self.assertFalse(activation._condition._is_owned())

    def test_closed_activation_does_not_authorize_retry(self):
        runtime, activation = self.make_runtime()
        activation._state = 'closed'
        evidence = []
        with self.assertRaises(StorageIsolationError):
            with InProcessRuntime._delivery_decision_guard(runtime, _admission_failure=evidence):
                self.fail('closed guard entered')
        self.assertEqual(evidence, [])
        self.assertFalse(activation._condition._is_owned())

    def test_nested_guard_preserves_callers_lock(self):
        runtime, activation = self.make_runtime()
        with activation._condition:
            with InProcessRuntime._delivery_decision_guard(runtime):
                self.assertTrue(activation._condition._is_owned())
            self.assertTrue(activation._condition._is_owned())
        self.assertFalse(activation._condition._is_owned())
