"""Host permission decisions through actual SDK; model adapter is synthetic."""
import os
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, PermissionRevokedError, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from tests.test_agents_coordination import tool


class PermissionIntegrationTests(unittest.TestCase):
    def spec(self, agents=None):
        return ApplicationSpec(agents or {'writer': {}, 'other': {}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90 if os.name == 'nt' else 45}})

    def test_deny_persists_update_reopen_and_restore_never_replays_old_work(self):
        entries = []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                entries.append(request.invocation_id)
                return RuntimeResult(request.input, None)
        with tempfile.TemporaryDirectory() as directory:
            spec = self.spec()
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                old = app.writer('done', request_id='done')
                self.assertEqual(old.run.wait(45 if os.name == 'nt' else 25), 'done')
                first = app.revoke_permissions('writer', request_id='deny', reason='host revoked')
                self.assertEqual(first['invocation_ids'], [])
                original = old.snapshot
                same = app.writer('done', request_id='done')
                self.assertEqual(same.snapshot, original)
                with self.assertRaises(PermissionRevokedError):
                    app.writer('new', request_id='new')
                self.assertIsNone(app.store.by_request('new'))
                app.update_config(spec)
                self.assertTrue(app.permissions_status('writer')['denied'])
                self.assertEqual(app.other('other').run.wait(45 if os.name == 'nt' else 20), 'other')
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                self.assertTrue(app.permissions_status('writer')['denied'])
                with self.assertRaises(PermissionRevokedError):
                    app.writer('new', request_id='new')
                allowed = app.restore_permissions('writer', request_id='allow')
                last = app.revoke_permissions('writer', request_id='deny-again')
                self.assertEqual(app.restore_permissions('writer', request_id='allow'), allowed)
                self.assertEqual(app.permissions_status('writer')['generation'], last['generation'])
                self.assertTrue(app.permissions_status('writer')['denied'])
                app.restore_permissions('writer', request_id='allow-new')
                self.assertEqual(app.writer('new', request_id='new').run.wait(45 if os.name == 'nt' else 20), 'new')
            self.assertEqual(len(entries), 3)

    def test_accepted_revoke_never_stages_or_charges(self):
        class Adapter:
            def execute(self, request, context):
                raise AssertionError('revoked accepted request entered adapter')
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=Adapter()) as app:
                with patch.object(app, '_submit', return_value=None):
                    item = app.writer('work', request_id='pending')
                    receipt = app.revoke_permissions('writer', request_id='revoke-pending')
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(30 if os.name == 'nt' else 15)
                row = app.store.get(item.invocation_id)
                self.assertIn(item.invocation_id, receipt['invocation_ids'])
                self.assertIsNone(row['command'])
                self.assertEqual(row['state'], 'cancelled')
                self.assertEqual(row['result']['value']['failure']['code'], 'agent_permissions_revoked')
                self.assertEqual(item.snapshot['permission_revocation']['request_id'], 'revoke-pending')
                self.assertEqual(item.run.usage['agent_calls']['spent'], 0)
                app.restore_permissions('writer', request_id='restore-pending')
                self.assertEqual(app.writer('work', request_id='pending').invocation_id, item.invocation_id)
                self.assertIsNone(app.store.get(item.invocation_id)['command'])

    def test_active_role_revoked_unrelated_run_continues(self):
        entered, ended = threading.Event(), threading.Event()
        entries = []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                entries.append(request.invocation_id)
                if request.agent == 'writer':
                    entered.set()
                    until = time.monotonic() + (40 if os.name == 'nt' else 20)
                    while not context.cancelled() and time.monotonic() < until:
                        time.sleep(.02)
                    if not context.cancelled():
                        raise TimeoutError('revocation was not observed')
                    ended.set()
                return RuntimeResult(request.input, None)
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=Adapter()) as app:
                item = app.writer('work', request_id='active')
                self.assertTrue(entered.wait(30 if os.name == 'nt' else 15))
                original = app.store.get(item.invocation_id)
                receipt = app.revoke_permissions('writer', request_id='active-revoke')
                self.assertTrue(ended.wait(15 if os.name == 'nt' else 5))
                self.assertIn(item.invocation_id, receipt['invocation_ids'])
                self.assertEqual(app.other('independent').run.wait(45 if os.name == 'nt' else 20), 'independent')
                row = app.store.get(item.invocation_id)
                self.assertTrue(row['cancel_requested'])
                self.assertEqual(row['deadline'], original['deadline'])
                self.assertEqual(row['command'], original['command'])
                self.assertEqual(row['permission_revocation']['request_id'], 'active-revoke')
                self.assertEqual(app.writer('work', request_id='active').invocation_id, item.invocation_id)
                self.assertEqual(entries.count(item.invocation_id), 1)

    def test_revoked_dependency_settles_failed_without_execution(self):
        entries = []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                entries.append(request.agent)
                return RuntimeResult('ROOT', None)
        spec = self.spec({'root': {}, 'consumer': {'inputs': {'value': {'ref': 'root.output'}}}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                app.revoke_permissions('consumer', request_id='deny-consumer')
                item = app.root('work')
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(45 if os.name == 'nt' else 25)
                self.assertEqual(item.wait(5 if os.name == 'nt' else 1), 'ROOT')
                nodes = [x for x in app.store.run_rows(item.run.run_id) if x['agent'] == 'consumer']
                self.assertEqual(len(nodes), 1)
                self.assertEqual(nodes[0]['state'], 'failed')
                self.assertEqual(nodes[0]['result']['value']['failure']['code'], 'agent_permissions_revoked')
                self.assertIsNone(nodes[0]['command'])
                self.assertEqual(entries, ['root'])

    def test_dynamic_denied_before_admission_effect(self):
        responses, entries = [], []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                entries.append(request.agent)
                response = tool(context, 'agent_send', agent='worker', input='work', request_id='child')
                responses.append(response)
                return RuntimeResult('ROOT', None)
        spec = self.spec({'root': {}, 'worker': {'access': {'send': ['root']}}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                app.revoke_permissions('worker', request_id='deny-worker')
                item = app.root('work')
                self.assertEqual(item.run.wait(45 if os.name == 'nt' else 30), 'ROOT')
                self.assertEqual(entries, ['root'])
                self.assertTrue(responses[0].get('isError'))
                self.assertIn('agent_permissions_revoked', str(responses[0]))
                self.assertEqual(len(app.store.run_rows(item.run.run_id)), 1)
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('call-admit:' + item.invocation_id + ':child')


if __name__ == '__main__':
    unittest.main()
