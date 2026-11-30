"""Isolated control wake transaction checks; no host integration is implied."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.dependency_producer import event_id_for, terminal_event_hook
from dispatcher_sdk.agents.dependency_wakeup import wake_control_target
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class ControlWakeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = AgentStore(Path(temp.name) / 'control.sqlite3')
        self.app = AgentApp.__new__(AgentApp)
        self.app.store = self.store
        config = {'budget': {'seconds': 100}, 'dependencies': [], 'inputs': {}}
        self.plan = {'root': 'root', 'agents': {
            role: {'config': config, 'prompt': role} for role in ('root', 'worker')}}
        self.root = self.store.accept('root', 'root', 'v', config, None, 'root', plan=self.plan)
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                       (self.root['run_id'], self.root['invocation_id'], self.root['run_id']))

    def wake(self):
        return wake_control_target(self.app, self.root['run_id'], 'worker')

    def facts(self):
        with self.store.transaction() as db:
            return db.execute('SELECT event_id FROM agent_dependency_events').fetchall()

    def test_no_control_condition_never_calls_planner_even_when_ready(self):
        with patch.object(self.app, '_stage_ready_node', side_effect=AssertionError('planner called')):
            self.assertEqual(self.wake(), {'decision': 'waiting', 'node': None})
        self.assertEqual(len(self.store.run_rows(self.root['run_id'])), 1)
        self.assertEqual(self.facts(), [])

    def test_cancel_deadline_and_permission_create_atomic_terminal_event(self):
        for condition in ('cancel', 'deadline', 'permission'):
            with self.subTest(condition=condition):
                with tempfile.TemporaryDirectory() as directory:
                    self.set_case(Path(directory), condition)

    def set_case(self, directory, condition):
        store = AgentStore(directory / 'control.sqlite3')
        app = AgentApp.__new__(AgentApp)
        app.store = store
        config = {'budget': {'seconds': 100}, 'dependencies': [], 'inputs': {}}
        plan = {'root': 'root', 'agents': {role: {'config': config, 'prompt': role}
                                           for role in ('root', 'worker')}}
        root = store.accept('root', 'root', 'v', config, None, 'root', plan=plan)
        with store.transaction() as db:
            delivery.initialize_dependency_store(db)
            db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                       (root['run_id'], root['invocation_id'], root['run_id']))
            if condition == 'cancel':
                db.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (root['invocation_id'],))
            elif condition == 'deadline':
                db.execute('UPDATE agent_requests SET deadline=1 WHERE invocation_id=?', (root['invocation_id'],))
            else:
                db.execute("INSERT INTO agent_permission_roles VALUES ('worker',1,1)")
        if condition != 'permission':
            store._terminal_hook = terminal_event_hook(store)
        result = wake_control_target(app, root['run_id'], 'worker')
        node = result['node']
        self.assertEqual(result['decision'], 'terminal')
        self.assertEqual(node['state'], 'cancelled' if condition == 'cancel' else 'failed')
        self.assertEqual(node['result']['value']['failure']['code'],
                         'agent_permissions_revoked' if condition == 'permission' else 'root_cancelled_or_expired')
        with store.transaction() as db:
            self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_events WHERE event_id=?',
                                        (event_id_for(node['invocation_id']),)).fetchone()[0], 1)
            self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_receipts WHERE event_id=?',
                                        (event_id_for(node['invocation_id']),)).fetchone()[0], 1)
        replay = wake_control_target(app, root['run_id'], 'worker')
        self.assertEqual(replay['decision'], 'existing')
        self.assertEqual(replay['node']['invocation_id'], node['invocation_id'])

    def test_legacy_corruption_and_partial_terminal_failure_fail_closed(self):
        with self.store.transaction() as db:
            db.execute("UPDATE agent_dependency_plan_modes SET mode='legacy_scan' WHERE run_id=?", (self.root['run_id'],))
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.wake()
        with self.store.transaction() as db:
            db.execute("UPDATE agent_dependency_plan_modes SET mode='event' WHERE run_id=?", (self.root['run_id'],))
            db.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (self.root['invocation_id'],))
        with patch('dispatcher_sdk.agents.dependency_wakeup.terminal_event_hook', side_effect=RuntimeError('event failed')):
            with self.assertRaisesRegex(RuntimeError, 'event failed'):
                self.wake()
        self.assertEqual(len(self.store.run_rows(self.root['run_id'])), 1)
        self.assertEqual(self.facts(), [])
        with self.store.transaction() as db:
            db.execute('DELETE FROM agent_dependency_plan_modes WHERE run_id=?', (self.root['run_id'],))
        with self.assertRaises(delivery.DependencyDeliveryError):
            self.wake()

    def test_closed_plan_and_invalid_target(self):
        with self.assertRaises(AgentConflictError):
            wake_control_target(self.app, self.root['run_id'], 'root')
        with self.store.transaction() as db:
            delivery.end_marked_plan(db, self.root['run_id'], self.root['invocation_id'])
        with patch.object(self.app, '_stage_ready_node', side_effect=AssertionError('planner called')):
            self.assertEqual(self.wake(), {'decision': 'plan_closed', 'node': None})

    def test_unexpected_planner_decision_rolls_back(self):
        with self.store.transaction() as db:
            db.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (self.root['invocation_id'],))
        with patch.object(self.app, '_stage_ready_node', return_value={'decision': 'staged', 'node': None}):
            with self.assertRaises(AgentConflictError):
                self.wake()

    def test_existing_terminal_requires_original_unchanged_event(self):
        with self.store.transaction() as db:
            db.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (self.root['invocation_id'],))
        node = self.wake()['node']
        event = event_id_for(node['invocation_id'])
        with self.store.transaction() as db:
            original = db.execute('SELECT content FROM agent_dependency_events WHERE event_id=?', (event,)).fetchone()[0]
            db.execute("UPDATE agent_dependency_events SET content='{}' WHERE event_id=?", (event,))
        with self.assertRaises((AgentConflictError, delivery.DependencyDeliveryError, ValueError)):
            self.wake()
        with self.store.transaction() as db:
            db.execute('UPDATE agent_dependency_events SET content=? WHERE event_id=?', (original, event))
            db.execute('DELETE FROM agent_dependency_events WHERE event_id=?', (event,))
        with self.assertRaises(AgentConflictError):
            self.wake()
        with self.store.transaction() as db:
            self.assertIsNone(db.execute('SELECT 1 FROM agent_dependency_events WHERE event_id=?', (event,)).fetchone())


if __name__ == '__main__':
    unittest.main()
