"""Real SDK mailbox projection for role revocation, synthetic runtime."""
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
try:
    from tests.test_agents_coordination import tool
except ModuleNotFoundError:
    from test_agents_coordination import tool


class Adapter:
    def __init__(self): self.entries = []
    def capabilities(self): return {'resume': True}
    def execute(self, request, context):
        self.entries.append(request.invocation_id)
        context.charge_turn()
        session = request.session_id or 'synthetic:' + request.invocation_id
        context.bind_session(session)
        return RuntimeResult('OK', session)


def spec(kind):
    role = {'instance': {'mode': 'fixed'}, 'mailbox': {'policy': 'queue', 'capacity': 1}}
    if kind == 'service': role.update(lifetime='service', trigger={'mode': 'message'})
    return ApplicationSpec({'worker': role}, defaults={'runtime': {'model': 'synthetic/model'},
        'budget': {'seconds': 90, 'agent_calls': 8, 'model_turns': 8}})


class PermissionMailboxTests(unittest.TestCase):
    def test_cancelled_queued_mailbox_does_not_block_restored_role_or_reopen(self):
        for kind in ('task', 'service'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                adapter = Adapter()
                args = {'session_key': 'key'} if kind == 'service' else {}
                with AgentApp(spec(kind), state_dir=directory, adapter=adapter) as app:
                    with patch.object(app, '_submit', return_value=None):
                        old = app.worker('old', request_id='old', **args)
                        app.revoke_permissions('worker', request_id='deny')
                    with self.assertRaises(AgentExecutionError): old.run.wait(20)
                    row = app.store.get(old.invocation_id)
                    self.assertEqual(row['state'], 'cancelled')
                    self.assertIsNone(row['command'])
                    self.assertEqual(row['result']['value']['failure']['code'], 'agent_permissions_revoked')
                    self.assertEqual((row['service'] or row['task'])['state'], 'cancelled')
                    self.assertEqual(old.run.usage['agent_calls']['spent'], 0)
                    app.restore_permissions('worker', request_id='allow')
                    self.assertEqual(app.worker('new', request_id='new', **args).run.wait(30), 'OK')
                with AgentApp(spec(kind), state_dir=directory, adapter=adapter) as app:
                    self.assertEqual(app.worker('again', request_id='again', **args).run.wait(30), 'OK')
                self.assertNotIn(old.invocation_id, adapter.entries)
                self.assertEqual(len(adapter.entries), 2)


    def test_reopen_claimed_before_staging_revocation_releases_exact_owner(self):
        for kind in ('task', 'service'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                adapter = Adapter()
                args = {'session_key': 'key'} if kind == 'service' else {}
                app = AgentApp(spec(kind), state_dir=directory, adapter=adapter)
                with patch.object(app, '_submit', return_value=None):
                    old = app.worker('old', request_id='claimed', **args)
                    with app._lock:
                        row = app.store.get(old.invocation_id)
                        registry = app.services if kind == 'service' else app.task_instances
                        self.assertTrue(registry.claim(row))
                        claimed = app.store.get(old.invocation_id)
                        self.assertEqual((claimed['service'] or claimed['task'])['state'], 'active')
                        original = {k: claimed[k] for k in ('invocation_id', 'run_id', 'deadline', 'config')}
                        self.assertIsNone(claimed['command'])
                    app.close(timeout=10)
                with AgentApp(spec(kind), state_dir=directory, adapter=adapter) as reopened:
                    with patch.object(reopened, '_submit', return_value=None):
                        self.assertEqual(reopened.store.get(old.invocation_id)['state'], 'accepted')
                        reopened.revoke_permissions('worker', request_id='deny-claimed')
                    restored = reopened.invocation(old.invocation_id)
                    with self.assertRaises(AgentExecutionError): restored.run.wait(20)
                    current = reopened.store.get(old.invocation_id)
                    self.assertEqual({k: current[k] for k in original}, original)
                    self.assertEqual(current['state'], 'cancelled')
                    self.assertEqual((current['service'] or current['task'])['state'], 'cancelled')
                    self.assertIsNone((current['service'] or current['task'])['owner'])
                    self.assertIsNone(current['command'])
                    self.assertEqual(restored.run.usage['agent_calls']['spent'], 0)
                    reopened.restore_permissions('worker', request_id='allow-claimed')
                    self.assertEqual(reopened.worker('new', request_id='fresh', **args).run.wait(30), 'OK')
                self.assertEqual(len(adapter.entries), 1)
                self.assertNotIn(old.invocation_id, adapter.entries)

    def test_claimed_owner_with_unresolved_native_record_stays_quarantined(self):
        with tempfile.TemporaryDirectory() as directory:
            adapter = Adapter()
            with AgentApp(spec('task'), state_dir=directory, adapter=adapter) as app:
                with patch.object(app, '_submit', return_value=None):
                    item = app.worker('old', request_id='uncertain-owner')
                    with app._lock:
                        row = app.store.get(item.invocation_id)
                        self.assertTrue(app.task_instances.claim(row))
                        app.native_ownership.prepare({'invocation_id': item.invocation_id,
                            'execution_id': 'agent:' + item.invocation_id, 'lease_id': 'fixture',
                            'attempt': 1, 'fence': 1, 'effect_id': 'runtime:' + item.invocation_id,
                            'deadline': row['deadline']})
                    app.revoke_permissions('worker', request_id='deny-uncertain')
                app._pump()
                row = app.store.get(item.invocation_id)
                self.assertEqual(row['state'], 'recovery_required')
                self.assertEqual(row['result']['value']['failure']['code'], 'unstarted_cleanup_unknown')
                self.assertEqual(row['task']['state'], 'active')
                self.assertEqual(row['task']['owner'], item.invocation_id)
                self.assertTrue(row['task']['quarantined'])
                self.assertEqual(adapter.entries, [])

    def test_dynamic_committed_or_unknown_admission_preserves_correct_barrier(self):
        for unknown in (False, True):
            with self.subTest(unknown=unknown), tempfile.TemporaryDirectory() as directory:
                observed = threading.Event()
                release = threading.Event()
                class ParentAdapter(Adapter):
                    def execute(self, request, context):
                        self.entries.append(request.invocation_id)
                        context.charge_turn()
                        tool(context, 'agent_send', agent='worker', input='child', request_id='one')
                        observed.set()
                        if not release.wait(20): raise TimeoutError('fixture gate')
                        return RuntimeResult('OK', None)
                config = ApplicationSpec({'parent': {}, 'worker': {'instance': {'mode': 'fixed'},
                    'access': {'send': ['parent']}, 'mailbox': {'capacity': 1}}},
                    defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90}})
                adapter = ParentAdapter()
                with AgentApp(config, state_dir=directory, adapter=adapter) as app:
                    original_submit = app.coordination.submit
                    original_commit = app.runtime.kernel.commit_effect
                    def hold_child(row):
                        if row['parent_invocation_id'] is not None: return
                        return original_submit(row)
                    def fail_admission(effect_id, *args, **kwargs):
                        if unknown and effect_id.startswith('call-admit:'):
                            raise OSError('controlled SDK admission commit failure')
                        return original_commit(effect_id, *args, **kwargs)
                    with patch.object(app.coordination, 'submit', side_effect=hold_child), \
                         patch.object(app.runtime.kernel, 'commit_effect', side_effect=fail_admission):
                        try:
                            parent = app.parent('work', request_id='parent')
                            self.assertTrue(observed.wait(30))
                            nodes = [row for row in app.store.run_rows(parent.run.run_id) if row['agent'] == 'worker']
                            self.assertEqual(len(nodes), 1)
                            child = nodes[0]
                            effect = app.runtime.kernel.get_effect('call-admit:' + parent.invocation_id + ':one')
                            self.assertEqual(effect.state, 'indeterminate' if unknown else 'committed')
                            app.revoke_permissions('worker', request_id='deny-worker')
                            app._pump()
                            after = app.store.get(child['invocation_id'])
                            self.assertIsNone(after['command'])
                            if unknown:
                                self.assertEqual(after['state'], 'recovery_required')
                                self.assertEqual(after['task']['state'], 'unadmitted')
                            else:
                                self.assertEqual(after['state'], 'cancelled')
                                self.assertEqual(after['task']['state'], 'cancelled')
                                self.assertEqual(after['result']['value']['failure']['code'], 'agent_permissions_revoked')
                            self.assertNotIn(child['invocation_id'], adapter.entries)
                        finally:
                            release.set()
                if unknown:
                    with AgentApp(config, state_dir=directory, adapter=adapter) as reopened:
                        reopened.start()
                        reopened.restore_permissions('worker', request_id='restore-worker')
                        reopened._pump()
                        retained = reopened.store.get(child['invocation_id'])
                        self.assertEqual(retained['state'], 'recovery_required')
                        self.assertEqual(retained['task']['state'], 'unadmitted')
                        self.assertIsNone(retained['command'])
                        self.assertEqual(retained['deadline'], child['deadline'])
                        self.assertEqual(reopened.runtime.kernel.get_effect(
                            'call-admit:' + parent.invocation_id + ':one').state, 'indeterminate')
                        self.assertNotIn(child['invocation_id'], adapter.entries)

if __name__ == '__main__': unittest.main()
