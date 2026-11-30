import json
import unittest

from dispatcher_sdk.agents.application import _failure_locations
from dispatcher_sdk.agents.opencode import _raise_native_cleanup


class RuntimeFailureLocationsTests(unittest.TestCase):
    def test_native_cleanup_preserves_body_and_parallel_failures_without_text(self):
        try:
            try:
                raise OSError('private-provider-key')
            except OSError as body:
                _raise_native_cleanup(body, [TimeoutError('private-endpoint'),
                                             PermissionError('private-file-content')])
        except Exception as error:
            facts = _failure_locations(error)
        types = {item['type'] for item in facts}
        self.assertTrue({'NativeCleanupUnknownError', 'OSError', 'TimeoutError',
                         'PermissionError'}.issubset(types))
        self.assertTrue(any(item['frames'] for item in facts))
        encoded = json.dumps(facts)
        self.assertNotIn('private-', encoded)
        self.assertNotIn('/root/', encoded)

    def test_cycles_and_large_parallel_errors_are_bounded(self):
        error = RuntimeError('secret')
        error.__cause__ = error
        error.cleanup_errors = tuple(ValueError('secret') for _ in range(100))
        facts = _failure_locations(error)
        self.assertEqual(len(facts), 16)
        self.assertNotIn('secret', json.dumps(facts))

    def test_diagnostic_attribute_failure_cannot_replace_original(self):
        class UnreadableFailure(RuntimeError):
            @property
            def body_error(self):
                raise OSError('secret diagnostic failure')
        error = UnreadableFailure('secret original')
        self.assertEqual(_failure_locations(error), [
            {'relation': 'runtime', 'type': 'AdapterError', 'frames': []}])

    def test_dynamic_adapter_filename_is_not_saved(self):
        try:
            exec(compile("raise OSError('private-message')", '/private-filename-secret.py', 'exec'))
        except OSError as error:
            facts = _failure_locations(error)
        self.assertNotIn('private-', json.dumps(facts))
        private_type = type('private-class-secret', (RuntimeError,), {})
        self.assertNotIn('private-', json.dumps(_failure_locations(private_type('secret'))))


if __name__ == '__main__':
    unittest.main()
