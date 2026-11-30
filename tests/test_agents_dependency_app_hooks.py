"""AgentApp terminal hook transaction and SDK observation plumbing."""
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceRegistry
from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.agents.store import encode
from dispatcher_sdk.agents.task_instances import TaskRegistry


class AppTerminalHookTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = AgentStore(Path(self.temp.name) / 'control.sqlite3')
        self.app = AgentApp.__new__(AgentApp)
        self.app.store = self.store
        self.app._lock = threading.RLock()
        self.app._ensure_open = Mock()
        self.app.coordination = SimpleNamespace(enabled=Mock(return_value=False))
        self.app.orchestrator = Mock()
        self.app.orchestrator._consume_synchronized_projection.return_value = None
        self.app.runtime = SimpleNamespace(kernel=Mock())
        self.app.services = ServiceRegistry(self.store)
        self.app.task_instances = TaskRegistry(self.store)
        self.store.services = self.app.services
        self.store.task_instances = self.app.task_instances

    def test_public_invoke_replay_checks_plan_marker_before_submission(self):
        config = agent_defaults()
        plan = {'root': 'worker', 'agents': {'worker': {'config': config, 'prompt': 'prompt'}}}
        self.store.task_instances = None  # leave this fixture's plan unchanged
        row = self.store.accept('public-replay', 'worker', 'v', config, 'input', 'prompt', plan=plan)
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                       (row['run_id'], row['invocation_id'], row['run_id']))
        self.store._dependency_plan_modes = True
        self.app._runtime_host_tools_revision = 'revision'
        self.app._read_host_tools_revision = Mock(return_value='revision')
        self.app._submit_root = Mock()
        self.app.start = Mock()
        self.app.invoke('worker', 'input', request_id='public-replay')
        self.app._submit_root.assert_called_once()
        self.app._submit_root.reset_mock()
        with self.store.transaction() as db:
            db.execute('UPDATE agent_plans SET root_invocation_id=? WHERE run_id=?', ('wrong-root', row['run_id']))
            db.execute('UPDATE agent_node_meta SET root_invocation_id=? WHERE invocation_id=?', ('wrong-root', row['invocation_id']))
            db.execute('UPDATE agent_dependency_plan_modes SET root_invocation_id=? WHERE run_id=?', ('wrong-root', row['run_id']))
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.app.invoke('worker', 'input', request_id='public-replay')
        self.app._submit_root.assert_not_called()
        with self.store.transaction() as db:
            db.execute('UPDATE agent_plans SET root_invocation_id=? WHERE run_id=?', (row['invocation_id'], row['run_id']))
            db.execute('UPDATE agent_node_meta SET root_invocation_id=? WHERE invocation_id=?', (row['invocation_id'], row['invocation_id']))
            db.execute('UPDATE agent_dependency_plan_modes SET root_invocation_id=? WHERE run_id=?', (row['invocation_id'], row['run_id']))
            db.execute('DELETE FROM agent_dependency_plan_modes WHERE run_id=?', (row['run_id'],))
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.app.invoke('worker', 'input', request_id='public-replay')
        self.app._submit_root.assert_not_called()

    def test_store_accept_replay_preserves_frozen_task_epochs(self):
        config = ApplicationSpec({'worker': {'instance': {'mode': 'fixed'},
            'session': {'mode': 'keyed', 'key': 'thread'}, 'budget': {'seconds': 100}}}).agent('worker').to_dict()
        plan = {'root': 'worker', 'agents': {'worker': {'config': config, 'prompt': 'prompt'}}}
        row = self.store.accept('task-replay', 'worker', 'v', config, {'thread': 'a'}, 'prompt', plan=plan)
        again = self.store.accept('task-replay', 'worker', 'v', config, {'thread': 'a'}, 'prompt', plan=plan)
        self.assertEqual(again['invocation_id'], row['invocation_id'])
        with self.store.transaction() as db:
            saved = self.store._plan(db.execute('SELECT * FROM agent_plans WHERE run_id=?', (row['run_id'],)).fetchone())
            self.assertEqual(saved['document']['task_epochs'], {'worker': 1})
            self.assertEqual(db.execute('SELECT epoch FROM agent_task_epochs WHERE role=?', ('worker',)).fetchone()[0], 1)
            delivery.initialize_dependency_store(db)
            db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                       (row['run_id'], row['invocation_id'], row['run_id']))
            # Epoch 3 can legitimately use the same config after A -> B -> A.
            db.execute('INSERT INTO agent_task_epoch_versions VALUES(?,?,?)', ('worker', 3, 'v'))
            saved['document']['task_epochs']['worker'] = 3
            db.execute('UPDATE agent_plans SET document=? WHERE run_id=?', (encode(saved['document']), row['run_id']))
        self.store._dependency_plan_modes = True
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.store.accept('task-replay', 'worker', 'v', config, {'thread': 'a'}, 'prompt', plan=plan)
        self.app._runtime_host_tools_revision = 'revision'
        self.app._read_host_tools_revision = Mock(return_value='revision')
        self.app._submit_root = Mock()
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.app.invoke('worker', {'thread': 'a'}, request_id='task-replay')
        self.app._submit_root.assert_not_called()

    def test_revocation_hook_rolls_back_queued_mailbox_and_invocation(self):
        for kind in ('service', 'task'):
            with self.subTest(kind=kind):
                if kind == 'service':
                    config = agent_defaults()
                    config['lifetime'] = 'service'
                    config['session']['mode'] = 'keyed'
                    row = self.store.accept('service', 'service', 'v', config, 'input', 'prompt', session_key='key')
                    registry = self.app.services
                else:
                    config = ApplicationSpec({'task': {'instance': {'mode': 'fixed'},
                        'session': {'mode': 'keyed', 'key': 'thread'}, 'budget': {'seconds': 100}}}).agent('task').to_dict()
                    plan = {'agents': {'task': {'config': config, 'prompt': 'prompt'}}}
                    row = self.store.accept('task', 'task', 'v', config, {'thread': 'key'}, 'prompt', plan=plan)
                    registry = self.app.task_instances
                identity = row['invocation_id']
                seen = []

                def hook(db, actual, *, observed_result, replay):
                    current = db.execute('SELECT state FROM agent_requests WHERE invocation_id=?', (actual,)).fetchone()[0]
                    seen.append((actual, db.in_transaction, current, registry.metadata(db, actual)['state'], observed_result, replay))
                    if len(seen) == 1:
                        raise RuntimeError('injected terminal failure')

                self.store._terminal_hook = hook
                with self.assertRaisesRegex(RuntimeError, 'injected terminal failure'):
                    self.app._cancel_revoked_unstarted(self.store.get(identity))
                current = self.store.get(identity)
                self.assertEqual((current['state'], current['result']), ('accepted', None))
                self.assertEqual((current['service'] or current['task'])['state'], 'queued')
                self.app._cancel_revoked_unstarted(current)
                current = self.store.get(identity)
                self.assertEqual(current['state'], 'cancelled')
                self.assertEqual((current['service'] or current['task'])['state'], 'cancelled')
                self.assertEqual(seen, [(identity, True, 'cancelled', 'cancelled', None, False)] * 2)
                self.store._terminal_hook = None

    def test_sdk_observation_plumbing_and_local_recovery(self):
        for path in ('orchestrator', 'child'):
            for recovery in (False, True):
                with self.subTest(path=path, recovery=recovery):
                    request = path + str(recovery)
                    config = agent_defaults()
                    row = self.store.accept(request, 'worker', 'v', config, None, 'prompt', plan={})
                    identity = row['invocation_id']
                    self.store.stage(identity, {'execution_id': 'agent:' + identity}, 0)
                    self.store.mark_submitted(identity)
                    result = {'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': request}}
                    seen = []
                    self.store._terminal_hook = lambda db, actual, *, observed_result, replay: seen.append(
                        (db.in_transaction, actual, observed_result, replay))
                    state = 'recovery_required' if recovery else 'succeeded'
                    if path == 'orchestrator':
                        self.app.orchestrator.get_run.return_value = {'tasks': {identity: {'attempts': [
                            {'state': state, 'result': None if recovery else result}]}}}
                        self.app._reconcile_one(identity)
                    else:
                        native = None if recovery else SimpleNamespace(to_dict=lambda: result)
                        self.app.runtime.kernel.get.return_value = SimpleNamespace(
                            state=state, recovery_target_state=None, result=native)
                        self.app._reconcile_child(self.store.get(identity))
                    self.assertEqual(seen, [(True, identity, None if recovery else result, False)])
                    self.assertEqual(self.store.get(identity)['state'], state)
                    self.store._terminal_hook = None


if __name__ == '__main__':
    unittest.main()
