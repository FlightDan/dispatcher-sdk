"""Coordination shutdown waits for actual waiter threads and start transitions."""
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.coordination import RunCoordination
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock


def stored_row(row, identity):
    if identity != row["invocation_id"]:
        raise KeyError(identity)
    return dict(row)


class ShutdownTests(unittest.TestCase):
    def test_interrupted_thread_start_is_not_assumed_quiescent(self):
        app = SimpleNamespace(_closing=threading.Event(), _waiting={},
            store=SimpleNamespace(get=lambda identity: stored_row(row, identity),
                                  mark_submitted=lambda _: None, diagnostic=lambda *args: None),
            runtime=SimpleNamespace(submit_child=lambda *args, **kwargs: None))
        coordination = RunCoordination(app)
        coordination.admission = lambda row: 'admitted'
        context = SimpleNamespace(budget_envelope=BudgetEnvelope((), sample_clock()), lease=object())
        row = {'invocation_id': 'child', 'state': 'staged', 'cancel_requested': False,
               'content': {}, 'deadline': time.time() + 20, 'command': {'execution_id': 'e'}}
        with patch('dispatcher_sdk.execution_kernel.ExecutionCommandV2.from_dict', return_value=object()), \
             patch('threading.Thread.start', side_effect=RuntimeError('interrupted')):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                coordination.dispatch(row, context)
        coordination.begin_shutdown()
        self.assertFalse(coordination.wait_for_quiescence(.01))

    def test_submit_start_race_and_stalled_waiter_are_retryable(self):
        submitting, allow_submit = threading.Event(), threading.Event()
        calls = []
        def submit(*args, **kwargs):
            calls.append('submit')
            submitting.set()
            self.assertTrue(allow_submit.wait(5))
        store = SimpleNamespace(get=lambda identity: stored_row(row, identity),
                                mark_submitted=lambda identity: calls.append('marked'),
                                diagnostic=lambda *args: None)
        app = SimpleNamespace(store=store, runtime=SimpleNamespace(submit_child=submit),
                              _closing=threading.Event(), _waiting={})
        coordination = RunCoordination(app)
        coordination.admission = lambda row: 'admitted'
        context = SimpleNamespace(budget_envelope=BudgetEnvelope((), sample_clock()), lease=object(),
                                  effects=SimpleNamespace(is_active=lambda: True),
                                  children=SimpleNamespace(wait_for=lambda *args, **kwargs: None))
        row = {'invocation_id': 'child', 'state': 'staged', 'cancel_requested': False,
               'content': {}, 'deadline': time.time() + 20,
               'command': {'execution_id': 'execution'}}
        with patch('dispatcher_sdk.execution_kernel.ExecutionCommandV2.from_dict', return_value=object()):
            dispatcher = threading.Thread(target=coordination.dispatch, args=(row, context))
            dispatcher.start()
            try:
                self.assertTrue(submitting.wait(5))
                coordination.begin_shutdown()
                app._closing.set()
                self.assertFalse(coordination.wait_for_quiescence(.01))
                # Shutdown blocks another dispatch even while the first submit is in flight.
                coordination.dispatch({**row, 'invocation_id': 'second'}, context)
                self.assertEqual(calls, ['submit'])
                allow_submit.set()
                dispatcher.join(5)
                self.assertFalse(dispatcher.is_alive())
            finally:
                allow_submit.set()
                dispatcher.join(5)
            self.assertTrue(coordination.wait_for_quiescence(5))
            self.assertTrue(coordination.wait_for_quiescence(0))
            self.assertEqual(calls, ['submit', 'marked'])

    def test_waiter_still_running_after_bookkeeping_is_joined(self):
        finished_wait, allow_exit = threading.Event(), threading.Event()
        app = SimpleNamespace(_closing=threading.Event(), _waiting={},
            store=SimpleNamespace(get=lambda identity: stored_row(row, identity),
                                  mark_submitted=lambda _: None, diagnostic=lambda *args: None),
            runtime=SimpleNamespace(submit_child=lambda *args, **kwargs: None))
        coordination = RunCoordination(app)
        coordination.admission = lambda row: 'admitted'
        actual_wait = coordination._wait
        def delayed_exit(row, context):
            actual_wait(row, context)
            finished_wait.set()
            allow_exit.wait(5)
        coordination._wait = delayed_exit
        context = SimpleNamespace(budget_envelope=BudgetEnvelope((), sample_clock()), lease=object(),
            effects=SimpleNamespace(is_active=lambda: True),
            children=SimpleNamespace(wait_for=lambda *args, **kwargs: None))
        row = {'invocation_id': 'child', 'state': 'staged', 'cancel_requested': False,
               'content': {}, 'deadline': time.time() + 20, 'command': {'execution_id': 'e'}}
        try:
            with patch('dispatcher_sdk.execution_kernel.ExecutionCommandV2.from_dict', return_value=object()):
                coordination.dispatch(row, context)
            self.assertTrue(finished_wait.wait(5))
            coordination.begin_shutdown()
            self.assertFalse(coordination.wait_for_quiescence(.01))
            allow_exit.set()
            self.assertTrue(coordination.wait_for_quiescence(5))
        finally:
            allow_exit.set()

    def test_blocked_child_wait_retains_unknown_until_it_returns(self):
        entered, release = threading.Event(), threading.Event()
        app = SimpleNamespace(_closing=threading.Event(), _waiting={},
            store=SimpleNamespace(get=lambda identity: stored_row(row, identity),
                                  mark_submitted=lambda _: None, diagnostic=lambda *args: None),
            runtime=SimpleNamespace(submit_child=lambda *args, **kwargs: None))
        coordination = RunCoordination(app)
        coordination.admission = lambda row: 'admitted'
        def wait_for(*args, **kwargs):
            entered.set()
            release.wait(5)
        context = SimpleNamespace(budget_envelope=BudgetEnvelope((), sample_clock()), lease=object(),
            effects=SimpleNamespace(is_active=lambda: True), children=SimpleNamespace(wait_for=wait_for))
        row = {'invocation_id': 'child', 'state': 'staged', 'cancel_requested': False,
               'content': {}, 'deadline': time.time() + 20, 'command': {'execution_id': 'e'}}
        try:
            with patch('dispatcher_sdk.execution_kernel.ExecutionCommandV2.from_dict', return_value=object()):
                coordination.dispatch(row, context)
            self.assertTrue(entered.wait(5))
            app._closing.set()
            coordination.begin_shutdown()
            self.assertFalse(coordination.wait_for_quiescence(.01))
            release.set()
            self.assertTrue(coordination.wait_for_quiescence(5))
        finally:
            release.set()
