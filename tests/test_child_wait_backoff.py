"""Idle child waits yield to writers without weakening observation boundaries."""
from contextlib import nullcontext, contextmanager
import json
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.children import HandlerChildren, ChildExecutionError


class ChildWaitBackoffTests(unittest.TestCase):
    def exercise(self, *, deadline=10, revoke=False):
        now, sleeps, reads, samples = [0.0], [], [], []
        projected = [False]
        class Window:
            _pending_sample = None
            @contextmanager
            def project(self):
                previous = projected[0]
                projected[0] = True
                try:
                    yield
                finally:
                    projected[0] = previous
            def remaining(self):
                if not projected[0]:
                    samples.append(now[0])
                return deadline - now[0]
        def request(*args):
            reads.append(now[0])
            # A new diagnostic at the seventh observation must reset backoff.
            return {'state': 'running', 'response_json': None,
                    'error_json': None if len(reads) < 7 else json.dumps({'cause': {'code': 'parent_revocation_unknown'}}),
                    'child_execution_id': 'child'}
        def active(*args, **kwargs):
            if revoke and now[0] >= .75:
                raise ChildExecutionError('parent_authority_revoked', 'revoked')
        def sleep(seconds):
            sleeps.append(seconds)
            now[0] += seconds
            if len(sleeps) == 8:
                raise StopIteration('observations captured')
        store = SimpleNamespace(request=request, bound=lambda window: nullcontext())
        children = object.__new__(HandlerChildren)
        children.command = SimpleNamespace(execution_id='parent')
        children.store = store
        children._active = active
        with patch('dispatcher_sdk.execution_kernel.children.time.sleep', sleep):
            try:
                children._await_window({'request_id': 'wait'}, Window())
            except (ChildExecutionError, StopIteration) as exc:
                return sleeps, reads, samples, exc
        self.fail('wait unexpectedly returned')

    def test_idle_wait_caps_backoff_and_resets_when_diagnostic_changes(self):
        sleeps, reads, samples, error = self.exercise()
        self.assertIsInstance(error, StopIteration)
        self.assertEqual(sleeps, [.05, .1, .2, .4, .5, .5, .05, .1])
        # Every pending observation still takes its own fresh clock sample.
        self.assertEqual(samples, reads)

    def test_sleep_never_crosses_original_deadline(self):
        sleeps, reads, samples, error = self.exercise(deadline=1.1)
        self.assertEqual(error.code, 'child_wait_timeout')
        self.assertAlmostEqual(sum(sleeps), 1.1)
        self.assertAlmostEqual(sleeps[-1], .35)
        self.assertEqual(samples, reads)

    def test_revocation_during_backoff_precedes_next_result_read(self):
        sleeps, reads, samples, error = self.exercise(revoke=True)
        self.assertEqual(error.code, 'parent_authority_revoked')
        self.assertEqual(len(reads), 4)
        self.assertEqual(samples, reads)
        self.assertAlmostEqual(sum(sleeps), .75)
