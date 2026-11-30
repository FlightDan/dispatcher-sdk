"""The original effect outcome must survive broken exception formatting."""
import tempfile
import unittest
import sys
from pathlib import Path

from dispatcher_sdk.execution_kernel import EffectRecoveryRequiredError, HandlerEffects, Kernel, SQLiteKernel
from tests.test_execution_kernel_v2_p1 import Clock, make_command


class BrokenMessage(Exception):
    def __str__(self):
        raise RuntimeError('formatting failed')


class HostileMeta(type):
    def __eq__(cls, other):
        raise RuntimeError('metaclass equality called')

    @property
    def __name__(cls):
        raise RuntimeError('metaclass name property called')


class HostileError(Exception, metaclass=HostileMeta):
    pass


def _handler_with_unformattable_effect_error(payload, context):
    def perform():
        Path(payload['marker']).write_text('external operation ran', encoding='utf-8')
        raise BrokenMessage('private message')
    return context.effects.execute_once('runtime-effect', 'publish', {}, perform)


_handler_with_unformattable_effect_error.__execution_kernel_revision__ = 'effect-error-v1'


class EffectFailureDiagnosticsTests(unittest.TestCase):
    def _check_runtime_parks_actual_uncertain_effect(self, isolation_mode):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime = Kernel.open_sqlite(root / 'kernel.sqlite3',
                {'work': _handler_with_unformattable_effect_error}, isolation_mode=isolation_mode)
            try:
                command = runtime.command('work', execution_id='job', idempotency_key='job',
                    correlation_id='job', timeout_seconds=8, payload={'marker': str(root / 'marker')})
                runtime.submit(command)
                result = runtime.run_once(execution_id='job')
                self.assertEqual((root / 'marker').read_text(encoding='utf-8'), 'external operation ran')
                self.assertEqual(result.state, 'recovery_required', result.to_dict())
                self.assertEqual(result.recovery_effect_id, 'runtime-effect')
                self.assertEqual(runtime.kernel.get_effect('runtime-effect').state, 'indeterminate')
            finally:
                runtime.close()

    def test_thread_runtime_parks_actual_uncertain_effect(self):
        self._check_runtime_parks_actual_uncertain_effect('thread')

    @unittest.skipUnless(sys.platform.startswith('linux'), 'requires native Linux process containment')
    def test_process_runtime_parks_actual_uncertain_effect(self):
        self._check_runtime_parks_actual_uncertain_effect('process')

    def test_unformattable_effect_error_is_recorded_as_indeterminate(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=Clock())
            try:
                kernel.submit(make_command('effect-error'))
                lease = kernel.start(kernel.claim('worker', registry_revision='registry-p1'))
                effects = HandlerEffects(kernel, lease, lambda: True)
                original = BrokenMessage('private message')
                calls = []

                def perform():
                    calls.append('performed')
                    raise original

                with self.assertRaises(EffectRecoveryRequiredError) as caught:
                    effects.execute_once('effect-id', 'publish', {}, perform)
                self.assertIs(caught.exception.__cause__, original)
                self.assertEqual(kernel.get_effect('effect-id').state, 'indeterminate')
                event = kernel.effect_events('effect-id')[-1]
                self.assertEqual(event['event_type'], 'marked_indeterminate')
                self.assertEqual(event['data']['details']['code'], 'effect_call_raised')
                self.assertEqual(event['data']['details']['exception_type'], 'BrokenMessage')
                self.assertEqual(calls, ['performed'])
                with self.assertRaises(EffectRecoveryRequiredError):
                    effects.execute_once('effect-id', 'publish', {}, perform)
                self.assertEqual(calls, ['performed'])
            finally:
                kernel.close()

    def test_builtin_message_and_unencodable_text_are_safe_for_sqlite(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=Clock())
            try:
                kernel.submit(make_command('effect-messages'))
                lease = kernel.start(kernel.claim('worker', registry_revision='registry-p1'))
                effects = HandlerEffects(kernel, lease, lambda: True)
                for effect_id, original, expected in (
                    ('ordinary', RuntimeError('ordinary failure'), 'ordinary failure'),
                    ('surrogate', ValueError('bad ' + chr(0xd800)), 'bad \\ud800'),
                ):
                    def perform():
                        raise original
                    with self.assertRaises(EffectRecoveryRequiredError) as caught:
                        effects.execute_once(effect_id, 'publish', {}, perform)
                    self.assertIs(caught.exception.__cause__, original)
                    record = kernel.get_effect(effect_id)
                    self.assertEqual(record.state, 'indeterminate')
                    self.assertEqual(record.response['message'], expected)
            finally:
                kernel.close()

    def test_exception_class_inspection_never_runs_metaclass_code(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=Clock())
            try:
                kernel.submit(make_command('hostile'))
                lease = kernel.start(kernel.claim('worker', registry_revision='registry-p1'))
                effects = HandlerEffects(kernel, lease, lambda: True)
                original = HostileError('payload')
                def perform():
                    raise original
                with self.assertRaises(EffectRecoveryRequiredError) as caught:
                    effects.execute_once('hostile-effect', 'publish', {}, perform)
                self.assertIs(caught.exception.__cause__, original)
                record = kernel.get_effect('hostile-effect')
                self.assertEqual(record.state, 'indeterminate')
                self.assertEqual(record.response['exception_type'], 'HostileError')
            finally:
                kernel.close()


if __name__ == '__main__':
    unittest.main()
