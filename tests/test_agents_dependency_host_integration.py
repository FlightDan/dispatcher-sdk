"""Real AgentApp control-pump integration with synthetic terminal facts.

These checks do not invoke a model or establish native execution acceptance.
"""
from contextlib import closing
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.dependency_host import DependencyDeliveryAttemptError
from dispatcher_sdk.agents.dependency_producer import event_id_for, target_scope
from dispatcher_sdk.agents.store import AgentConflictError


class SyntheticAdapter:
    def execute(self, request, context):
        raise AssertionError('this test does not launch an adapter')


class DependencyHostIntegrationTests(unittest.TestCase):
    def spec(self):
        return ApplicationSpec({
            'root': {'runtime': {'model': 'synthetic/test'}},
            'worker': {'runtime': {'model': 'synthetic/test'},
                       'inputs': {'value': {'ref': 'root.output'}}},
        })

    def create_root(self, app, request_id='request'):
        app.config_version, app._prompt_sources = app._capture_version(app.spec)
        plan = app._plan('root', 'input')
        return app.store.accept(request_id, 'root', app.config_version,
            plan['agents']['root']['config'], 'input', plan['agents']['root']['prompt'], plan=plan)

    def clock(self, app):
        with app.store.transaction() as db:
            return db.execute('SELECT epoch FROM agent_dependency_clock WHERE singleton=1').fetchone()[0]

    def test_event_pump_and_pending_submission_repair(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=SyntheticAdapter()) as app:
                root = self.create_root(app)
                with app.store.transaction() as db:
                    mode = delivery.plan_mode(db, root['run_id'], root['invocation_id'])
                    self.assertEqual(mode, {'mode': 'event', 'ended': False})
                    self.assertTrue(db.execute('SELECT epoch FROM agent_dependency_clock').fetchone()[0])
                submitted = []
                with patch.object(app, '_submit', side_effect=lambda row: submitted.append(row['invocation_id'])):
                    with patch.object(app, '_stage_ready_node', wraps=app._stage_ready_node) as planner:
                        app._pump()
                        self.assertEqual(planner.call_count, 0, 'ordinary scan must not plan event successors')
                    self.assertEqual(len(app.store.run_rows(root['run_id'])), 1)
                    # Control facts are synthetic; the real store hook and host pump deliver them.
                    app.store.finish(root['invocation_id'], 'succeeded',
                                     {'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': 'done'}})
                    app._pump()
                    rows = app.store.run_rows(root['run_id'])
                    workers = [row for row in rows if row['agent'] == 'worker']
                    self.assertEqual(len(workers), 1)
                    worker = workers[0]
                    self.assertEqual(worker['input'], {'value': 'done'})
                    self.assertEqual(worker['bindings'][0]['invocation_id'], root['invocation_id'])
                    with app.store.transaction() as db:
                        receipt = delivery.inspect_receipt(db, event_id_for(root['invocation_id']),
                            target_scope(root['run_id'], 'worker'))
                        self.assertTrue(receipt['consumed'])
                    # Deferred submission remains independently discoverable even after delivery.
                    submitted.clear()
                    app._pump()
                    self.assertIn(worker['invocation_id'], submitted)
                    self.assertEqual(len([row for row in app.store.run_rows(root['run_id']) if row['agent'] == 'worker']), 1)

    def test_public_invoke_executes_two_agent_graph(self):
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(f'loopback unavailable: {exc}')
        calls = []

        class Adapter:
            def execute(self, request, context):
                calls.append((request.agent, request.input))
                context.charge_turn()
                context.bind_session('synthetic:' + request.invocation_id)
                output = 'produced' if request.agent == 'root' else request.input['value']
                return RuntimeResult(output, 'synthetic:' + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=Adapter()) as app:
                root = app.root('input', request_id='sdk-graph')
                root.run.wait(15)
                self.assertEqual([name for name, _ in calls].count('root'), 1)
                self.assertEqual([name for name, _ in calls].count('worker'), 1)
                self.assertIn(('worker', {'value': 'produced'}), calls)
                run_id = root.run.run_id
                with app.store.transaction() as db:
                    receipt = delivery.inspect_receipt(db, event_id_for(root.invocation_id),
                        target_scope(run_id, 'worker'))
                    self.assertIsNotNone(receipt)
                    self.assertTrue(receipt['consumed'])

    def test_corrupt_oldest_receipt_does_not_starve_another_plan(self):
        with tempfile.TemporaryDirectory() as directory:
            with closing(AgentApp(self.spec(), state_dir=directory, adapter=SyntheticAdapter())) as app:
                poison = self.create_root(app, 'poison')
                healthy = self.create_root(app, 'healthy')
                result = {'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': 'done'}}
                app.store.finish(poison['invocation_id'], 'succeeded', result)
                app.store.finish(healthy['invocation_id'], 'succeeded', result)
                poison_event = event_id_for(poison['invocation_id'])
                healthy_event = event_id_for(healthy['invocation_id'])
                poison_scope = target_scope(poison['run_id'], 'worker')
                healthy_scope = target_scope(healthy['run_id'], 'worker')
                with app.store.transaction() as db:
                    db.execute('UPDATE agent_dependency_events SET targets=? WHERE event_id=?', ('[]', poison_event))
                with patch.object(app, '_submit') as submit:
                    with self.assertRaises(DependencyDeliveryAttemptError) as failure:
                        app._pump()
                    self.assertEqual(failure.exception.event_id, poison_event)
                    self.assertEqual(failure.exception.scope, poison_scope)
                    self.assertEqual(failure.exception.stage, 'consume')
                    self.assertIsInstance(failure.exception.__cause__, AgentConflictError)
                    self.assertIn(poison_event, str(failure.exception))
                    self.assertIn(poison_scope, str(failure.exception))
                    submit.assert_not_called()
                    with app.store.transaction() as db:
                        bad = delivery.inspect_receipt(db, poison_event, poison_scope)
                        self.assertFalse(bad['acknowledged'])
                        self.assertFalse(bad['consumed'])
                        self.assertIsNotNone(bad['owner'])
                    app._pump()
                    with app.store.transaction() as db:
                        good = delivery.inspect_receipt(db, healthy_event, healthy_scope)
                        self.assertTrue(good['consumed'])
                        self.assertTrue(good['acknowledged'])
                    self.assertEqual(len([row for row in app.store.run_rows(healthy['run_id'])
                                          if row['agent'] == 'worker']), 1)
            with closing(AgentApp(self.spec(), state_dir=directory, adapter=SyntheticAdapter())) as app:
                with app.store.transaction() as db:
                    bad = delivery.inspect_receipt(db, poison_event, poison_scope)
                    good = delivery.inspect_receipt(db, healthy_event, healthy_scope)
                    self.assertFalse(bad['acknowledged'])
                    self.assertFalse(bad['consumed'])
                    self.assertTrue(good['acknowledged'])
                with patch.object(app, '_submit'):
                    with self.assertRaises(DependencyDeliveryAttemptError):
                        app._pump()
                    app._pump()
                self.assertEqual(len([row for row in app.store.run_rows(healthy['run_id'])
                                      if row['agent'] == 'worker']), 1)

    def test_reopen_fences_old_epoch_and_reclaims_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=SyntheticAdapter()) as app:
                root = self.create_root(app)
                app.store.finish(root['invocation_id'], 'succeeded',
                                 {'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': 'done'}})
                old_epoch = self.clock(app)
                event = event_id_for(root['invocation_id'])
                scope = target_scope(root['run_id'], 'worker')
                with app.store.transaction() as db:
                    token = delivery.claim_delivery(db, event, scope, 'old-owner',
                        expected_epoch=old_epoch, lease_seconds=30)
            with AgentApp(self.spec(), state_dir=directory, adapter=SyntheticAdapter()) as app:
                new_epoch = self.clock(app)
                self.assertNotEqual(old_epoch, new_epoch)
                with app.store.transaction() as db:
                    with self.assertRaises(delivery.DependencyDeliveryError):
                        delivery.validate_lease(db, event, scope, 'old-owner', token, expected_epoch=new_epoch)
                with patch.object(app, '_submit'):
                    app._pump()
                with app.store.transaction() as db:
                    receipt = delivery.inspect_receipt(db, event, scope)
                    self.assertTrue(receipt['consumed'])
                self.assertEqual(len([row for row in app.store.run_rows(root['run_id']) if row['agent'] == 'worker']), 1)


if __name__ == '__main__':
    unittest.main()
