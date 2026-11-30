"""Return-clock snapshots account for other executions' guarded samples."""

from pathlib import Path
import threading
import time
import unittest
from types import SimpleNamespace

from dispatcher_sdk.execution_kernel import completion_clock
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory


_RETAINED = []


def _begin_sample(state):
    state['begin_attempted'] = True
    try:
        token = state['kernel']._begin_budget_sample('first')
        state['token'] = token
        state['begin_confirmed'] = True
    except BaseException as error:
        state['begin_error'] = error
        state['uncertain_token'] = getattr(error, 'budget_sample_token', None)
        raise


def _finish_sample(state):
    # An interrupted ACK may have committed. Never issue it twice without
    # the exact registered live owner that can reconcile an ambiguous commit.
    state['finish_attempted'] = True
    try:
        state['kernel']._finish_budget_sample(state['token'], 'first', state['captured'])
        state['retired'] = True
        state['token'] = None
    except BaseException as error:
        state['finish_error'] = error
        raise


def _cleanup_sample(state, primary):
    if (state.get('begin_confirmed') and not state.get('finish_attempted')
            and 'captured' in state):
        try:
            _finish_sample(state)
        except BaseException as error:
            state['cleanup_error'] = error
            if primary is None or not isinstance(error, Exception):
                raise
    # An attempted begin with unknown outcome or an unconfirmed ACK retains
    # the Kernel, token and original exception in _RETAINED.
    if not state.get('begin_attempted') or state.get('retired'):
        try:
            state['kernel'].close()
        except BaseException as error:
            state['close_error'] = error
            if primary is None or not isinstance(error, Exception):
                raise


class GlobalSamplingScopeTests(unittest.TestCase):
    def test_interrupted_begin_retains_uncertain_owner(self):
        error = RuntimeError('ambiguous begin')
        error.budget_sample_token = 'original-token'
        class Kernel:
            def _begin_budget_sample(self, execution_id):
                raise error
            def close(self):
                self.closed = True
        kernel = Kernel()
        state = {'kernel': kernel, 'token': None}
        with self.assertRaises(RuntimeError):
            _begin_sample(state)
        _cleanup_sample(state, error)
        self.assertEqual(state['uncertain_token'], 'original-token')
        self.assertIs(state['begin_error'], error)
        self.assertFalse(hasattr(kernel, 'closed'))

    def test_interrupted_ack_is_not_retried_or_closed(self):
        error = RuntimeError('ambiguous ack')
        class Kernel:
            calls = 0
            def _finish_budget_sample(self, token, execution_id, captured):
                self.calls += 1
                raise error
            def close(self):
                self.closed = True
        kernel = Kernel()
        state = {'kernel': kernel, 'token': 'original-token', 'captured': object(),
                 'begin_attempted': True, 'begin_confirmed': True}
        with self.assertRaises(RuntimeError):
            _finish_sample(state)
        _cleanup_sample(state, error)
        self.assertEqual(kernel.calls, 1)
        self.assertEqual(state['token'], 'original-token')
        self.assertIs(state['finish_error'], error)
        self.assertFalse(hasattr(kernel, 'closed'))

    def test_earlier_sibling_sample_blocks_return_snapshot_until_resolved(self):
        """A real guard can hide an earlier controlled clock observation."""
        root = retained_directory('sdk-global-sampling-order-')
        now = [time.time()]
        kernel = SQLiteKernel(Path(root) / 'kernel.sqlite3', now=lambda: now[0])
        state = {'root': root, 'kernel': kernel, 'token': None, 'errors': []}
        _RETAINED.append(state)
        primary = None
        worker = None
        try:
            contexts = []
            for name in ('first', 'second'):
                command = ExecutionCommandV2(name, name, name, name, None,
                                             'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('test-owner', execution_id=name)
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:' + name)
                envelope = kernel.confirm_handler_entry(lease, envelope)
                contexts.append(SimpleNamespace(_kernel=kernel, lease=lease,
                                                _budget_envelope=envelope))
            _begin_sample(state)
            # The clock is deliberately controlled: the first sample sees a
            # higher wall time, then wall time rolls back before the other
            # execution samples. Its guard remains durable throughout.
            high_wall = now[0] + 1000
            state['captured'] = contexts[0]._budget_envelope.recheckpoint(
                sample=sample_clock(wall_time=high_wall))
            def observe():
                try:
                    state['observation'] = completion_clock._capture_completion_observation(contexts[1])
                except BaseException as error:
                    state['errors'].append(error)
            worker = threading.Thread(target=observe, name='sibling-return-observation')
            state['worker'] = worker
            worker.start()
            state['start_confirmed'] = True
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertEqual(len(state['errors']), 1)
            self.assertIsInstance(state['errors'][0], BudgetClockUnknownError)
            self.assertEqual(str(state['errors'][0]), 'budget_clock_sample_unresolved:sampling')
            _finish_sample(state)
            watermark = kernel._connection.execute(
                'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0]
            self.assertGreaterEqual(watermark, high_wall)
            # A fresh observation after the guard resolves can use the
            # committed floor. This does not recover the earlier sample.
            now[0] = high_wall
            observation = completion_clock._capture_completion_observation(contexts[1])
            self.assertGreaterEqual(observation.completed_at, high_wall)
            self.assertEqual(observation.lease, contexts[1].lease)
        except BaseException as error:
            primary = error
            state['primary'] = error
            raise
        finally:
            # A still-running reader retains the entire fixture and guard.
            if worker is None or (state.get('start_confirmed') and not worker.is_alive()):
                _cleanup_sample(state, primary)

    def test_other_execution_guard_blocks_until_it_is_acknowledged(self):
        root = retained_directory('sdk-global-sampling-scope-')
        state = {'root': root, 'token': None}
        _RETAINED.append(state)
        kernel = SQLiteKernel(Path(root) / 'kernel.sqlite3')
        state['kernel'] = kernel
        primary = None
        try:
            contexts = []
            for name in ('first', 'second'):
                command = ExecutionCommandV2(name, name, name, name, None,
                                             'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('test-owner', execution_id=name)
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:' + name)
                envelope = kernel.confirm_handler_entry(lease, envelope)
                contexts.append(SimpleNamespace(_kernel=kernel, lease=lease,
                                                _budget_envelope=envelope))

            _begin_sample(state)
            state['captured'] = contexts[0]._budget_envelope.recheckpoint(sample=sample_clock(
                wall_time=contexts[0]._budget_envelope.checkpoint.wall_at))
            with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_sample_unresolved:sampling'):
                completion_clock._capture_completion_observation(contexts[1])
            self.assertEqual(kernel._connection.execute(
                'SELECT token FROM kernel_budget_samples WHERE execution_id=?',
                ('first',)).fetchone()[0], state['token'])
            _finish_sample(state)
            observation = completion_clock._capture_completion_observation(contexts[1])
            self.assertEqual(observation.lease, contexts[1].lease)
            self.assertTrue(observation.completed_at >= 0)
        except BaseException as error:
            primary = error
            state['primary'] = error
            raise
        finally:
            _cleanup_sample(state, primary)


if __name__ == '__main__':
    unittest.main()
