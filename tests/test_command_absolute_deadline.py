"""Original absolute command deadlines survive queueing and SDK replay."""
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path

from dispatcher_sdk.execution_kernel.contracts import ContractValidationError, ExecutionCommandV2
from dispatcher_sdk.execution_kernel.errors import IdempotencyConflictError
from dispatcher_sdk.execution_kernel.runtime import Runtime


def process_probe(payload, context):
    Path(payload['marker']).write_text('entered', encoding='ascii')
    return context.budget.to_dict()


process_probe.__execution_kernel_revision__ = 'absolute-deadline-process-probe-v1'


class CommandAbsoluteDeadlineTests(unittest.TestCase):
    def test_legacy_encoding_and_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            with Runtime(Path(directory) / 'kernel.db', {'probe': lambda p, c: None}, isolation_mode='thread') as runtime:
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=10, payload={})
                legacy = command.to_dict()
                self.assertNotIn('deadline_at', legacy)
                self.assertEqual(ExecutionCommandV2.from_dict(legacy).to_dict(), legacy)
                for invalid in (0, -1, True, float('inf'), float('nan'), '1'):
                    with self.subTest(value=invalid), self.assertRaises(ContractValidationError):
                        replace(command, deadline_at=invalid)

    def test_expired_before_entry_never_calls_handler_and_reopen_replays(self):
        entered = []
        def handler(payload, context):
            entered.append(True)
            return 'unexpected'
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.db'
            with Runtime(path, {'probe': handler}, isolation_mode='thread') as runtime:
                deadline = time.time() + .3
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=20, payload={}, deadline_at=deadline)
                runtime.submit(command)
                time.sleep(max(0, deadline - time.time()) + .05)
                runtime.run_once()
                self.assertFalse(entered)
                limits = runtime.kernel.get_execution_limits('one')
                self.assertLessEqual(min(c['deadline_at'] for c in limits['envelope']['constraints']), deadline)
                self.assertEqual(runtime.submit(command).command.deadline_at, deadline)
                with self.assertRaises(IdempotencyConflictError):
                    runtime.submit(replace(command, deadline_at=deadline + 1))
            with Runtime(path, {'probe': handler}, isolation_mode='thread') as reopened:
                self.assertEqual(reopened.submit(command).command.deadline_at, deadline)
                self.assertLessEqual(min(c['deadline_at'] for c in reopened.kernel.get_execution_limits('one')
                                         ['envelope']['constraints']), deadline)
                self.assertFalse(entered)

    def test_entry_envelope_and_shorter_relative_timeout(self):
        views = []
        def handler(payload, context):
            views.append(context.budget.to_dict())
            return 'ok'
        with tempfile.TemporaryDirectory() as directory:
            with Runtime(Path(directory) / 'kernel.db', {'probe': handler}, isolation_mode='thread') as runtime:
                deadline = time.time() + 20
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=3, payload={}, deadline_at=deadline)
                runtime.submit(command)
                result = runtime.run_once()
                self.assertEqual(result.state, 'succeeded')
                self.assertEqual(len(views), 1)
                view = views[0]
                self.assertLess(view['effective_hard_deadline_at'], deadline)
                self.assertTrue(any(c['origin_id'] == 'command:one' and c['deadline_at'] == deadline
                                    for c in view['constraints']))
                limits = runtime.kernel.get_execution_limits('one')
                self.assertTrue(any(c['origin_id'] == 'command:one' and c['deadline_at'] == deadline
                                    for c in limits['envelope']['constraints']))

    def test_entry_uses_tighter_absolute_deadline(self):
        views = []
        def handler(payload, context):
            views.append(context.budget.to_dict())
            return 'ok'
        with tempfile.TemporaryDirectory() as directory:
            with Runtime(Path(directory) / 'kernel.db', {'probe': handler}, isolation_mode='thread') as runtime:
                deadline = time.time() + 5
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=20, payload={}, deadline_at=deadline)
                runtime.submit(command)
                self.assertEqual(runtime.run_once().state, 'succeeded')
                self.assertEqual(views[0]['effective_hard_deadline_at'], deadline)
                limits = runtime.kernel.get_execution_limits('one')
                self.assertEqual(min(c['deadline_at'] for c in limits['envelope']['constraints']), deadline)

    def test_process_expired_before_entry_does_not_execute(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            marker = root / 'entered'
            with Runtime(root / 'kernel.db', {'probe': process_probe}, isolation_mode='process') as runtime:
                deadline = time.time() + .3
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=20, payload={'marker': str(marker)}, deadline_at=deadline)
                runtime.submit(command)
                time.sleep(max(0, deadline - time.time()) + .05)
                runtime.run_once()
                self.assertFalse(marker.exists())
                limits = runtime.kernel.get_execution_limits('one')
                self.assertEqual(min(c['deadline_at'] for c in limits['envelope']['constraints']), deadline)

    def test_process_entry_receives_exact_absolute_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            marker = root / 'entered'
            with Runtime(root / 'kernel.db', {'probe': process_probe}, isolation_mode='process') as runtime:
                deadline = time.time() + 10
                command = runtime.command('probe', execution_id='one', idempotency_key='one',
                    correlation_id='run', timeout_seconds=20, payload={'marker': str(marker)}, deadline_at=deadline)
                runtime.submit(command)
                snapshot = runtime.run_once()
                self.assertEqual(snapshot.state, 'succeeded')
                self.assertTrue(marker.exists())
                view = snapshot.result.value
                self.assertEqual(view['effective_hard_deadline_at'], deadline)
                self.assertTrue(any(c['origin_id'] == 'command:one' and c['deadline_at'] == deadline
                                    for c in view['constraints']))
                limits = runtime.kernel.get_execution_limits('one')
                self.assertEqual(min(c['deadline_at'] for c in limits['envelope']['constraints']), deadline)


if __name__ == '__main__':
    unittest.main()
