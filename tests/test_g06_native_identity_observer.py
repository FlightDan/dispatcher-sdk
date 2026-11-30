"""Offline verifier identity checks; no provider or SDK execution."""
import unittest
from types import SimpleNamespace

from scripts.g06_native_identity_observer import NativeIdentityObserver


class NativeIdentityObserverTests(unittest.TestCase):
    def setUp(self):
        self.invocation = 'a' * 32
        self.operation = {'invocation_id': self.invocation, 'execution_id': 'agent:' + self.invocation,
                          'lease_id': 'b' * 32, 'attempt': 1, 'fence': 2,
                          'effect_id': 'runtime:' + self.invocation, 'deadline': 1000,
                          'operation_id': 'c' * 32, 'capability': 'private capability'}
        self.authorized = []
        self.context = SimpleNamespace(prepare_native=lambda: self.operation,
            authorize_native=lambda operation: self.authorized.append(operation), other='delegated')
        self.observer = NativeIdentityObserver(self.context, self.invocation)

    def test_exact_identity_and_authorization_without_capability(self):
        self.assertIs(self.observer.prepare_native(), self.operation)
        self.assertEqual(self.observer.other, 'delegated')
        self.assertIsNone(self.observer.authorize_native(self.operation['operation_id']))
        snapshot = self.observer.snapshot()
        self.assertEqual(snapshot['state'], 'authorized')
        self.assertNotIn('capability', snapshot['identity'])
        self.assertEqual(self.authorized, [self.operation['operation_id']])
        snapshot['identity']['lease_id'] = 'modified'
        self.assertEqual(self.observer.snapshot()['identity']['lease_id'], 'b' * 32)

    def test_wrong_or_repeated_operations_never_become_authorized(self):
        self.observer.prepare_native()
        self.observer.authorize_native('d' * 32)
        self.assertEqual(self.authorized, ['d' * 32])
        self.assertEqual(self.observer.snapshot()['state'], 'unknown')
        self.observer.authorize_native(self.operation['operation_id'])
        self.assertEqual(self.observer.snapshot()['state'], 'unknown')

    def test_invalid_identity_is_unknown_without_recording_private_values(self):
        for field, value in [('lease_id', 'private-value'), ('deadline', float('nan')),
                             ('attempt', True), ('invocation_id', 'f' * 32),
                             ('execution_id', 'agent:wrong')]:
            with self.subTest(field=field):
                operation = dict(self.operation, **{field: value})
                context = SimpleNamespace(prepare_native=lambda: operation,
                                          authorize_native=lambda _: None)
                observer = NativeIdentityObserver(context, self.invocation)
                self.assertIs(observer.prepare_native(), operation)
                observer.authorize_native(operation['operation_id'])
                self.assertEqual(observer.snapshot(), {'state': 'unknown', 'identity': None})

    def test_interrupted_context_call_preserves_exception_and_unknown_state(self):
        for method in ('prepare_native', 'authorize_native'):
            with self.subTest(method=method):
                error = KeyboardInterrupt('private diagnostic')
                def fail(*args):
                    raise error
                context = SimpleNamespace(prepare_native=lambda: self.operation,
                                          authorize_native=lambda _: None)
                setattr(context, method, fail)
                observer = NativeIdentityObserver(context, self.invocation)
                if method == 'authorize_native':
                    observer.prepare_native()
                with self.assertRaises(KeyboardInterrupt) as caught:
                    (observer.prepare_native() if method == 'prepare_native' else
                     observer.authorize_native(self.operation['operation_id']))
                self.assertIs(caught.exception, error)
                self.assertEqual(observer.snapshot()['state'], 'unknown')


if __name__ == '__main__':
    unittest.main()
