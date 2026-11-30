"""Caller expiry retains dependency identity without hiding delivery failures."""
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.application import AgentApp, AgentRun, Invocation
from dispatcher_sdk.agents import dependency_host
from dispatcher_sdk.agents.store import (
    AgentStore, _CallerStoreDeadlineExpired, _raise_transaction_cleanup,
)


class WaitDependencyDeadlineTests(unittest.TestCase):
    def exercise(self, stage, kind, wait_kind):
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp.__new__(AgentApp)
            app._lock = threading.RLock()
            app.store = AgentStore(Path(directory) / 'agents.sqlite')
            authority = SimpleNamespace(_caller_control_deadline=lambda _: nullcontext())
            app.runtime = SimpleNamespace(kernel=authority)
            app.orchestrator = authority
            originals = []

            def fail(*args, **kwargs):
                if kind == 'business':
                    error = TimeoutError('provider timeout')
                else:
                    try:
                        # Exercise the real store cutoff, before any mutation.
                        with app.store._caller_control_deadline(0):
                            with app.store.transaction():
                                self.fail('expired transaction admitted')
                    except _CallerStoreDeadlineExpired as expired:
                        error = expired
                originals.append(error)
                if kind == 'cleanup':
                    _raise_transaction_cleanup(error, [OSError('cleanup unconfirmed')])
                raise error

            app._submit = fail if stage == 'submit' else lambda _: None
            app._pump = lambda: dependency_host.deliver_one(app, owner='owner', epoch=1)
            app._reconcile_one = lambda _: app._pump()
            result = {'outcome': {'node': {'invocation_id': 'child'} if stage == 'submit' else None}}
            with patch.object(dependency_host.delivery, '_empty_delivery_poll',
                              side_effect=fail if stage == 'claim' else None, return_value=False), \
                 patch.object(dependency_host.delivery, 'claim_next_delivery',
                              return_value=('event', 'scope', 'token')), \
                 patch.object(dependency_host, 'consume_target',
                              side_effect=fail if stage == 'consume' else None, return_value=result), \
                 patch.object(dependency_host.delivery, 'acknowledge_delivery',
                              side_effect=fail if stage == 'acknowledge' else None), \
                 patch.object(app.store, 'get', return_value={}):
                waiter = (AgentRun(app, 'run', 'root') if wait_kind == 'run'
                          else Invocation(app, 'root'))
                expected = TimeoutError if kind == 'caller' else dependency_host.DependencyDeliveryAttemptError
                with self.assertRaises(expected) as caught:
                    waiter.wait(1)
            error = caught.exception
            wrapped = error.__cause__ if kind == 'caller' else error
            self.assertIs(type(wrapped), dependency_host.DependencyDeliveryAttemptError)
            self.assertEqual(wrapped.stage, stage)
            self.assertEqual((wrapped.event_id, wrapped.scope),
                             (None, None) if stage == 'claim' else ('event', 'scope'))
            self.assertIs(wrapped.__cause__, originals[0])
            if kind == 'cleanup':
                self.assertEqual(str(originals[0].__cause__),
                                 'agent transaction cleanup did not complete cleanly')
            # The shared public boundary always releases its admission lock.
            self.assertFalse(app._lock._is_owned())

    def test_caller_cutoff_preserves_each_delivery_stage_for_both_waits(self):
        for stage in ('claim', 'consume', 'submit', 'acknowledge'):
            for wait_kind in ('run', 'invocation'):
                with self.subTest(stage=stage, wait=wait_kind):
                    self.exercise(stage, 'caller', wait_kind)

    def test_business_timeout_and_unknown_cleanup_are_not_wait_expiry(self):
        for kind in ('business', 'cleanup'):
            for wait_kind in ('run', 'invocation'):
                with self.subTest(kind=kind, wait=wait_kind):
                    self.exercise('consume', kind, wait_kind)
