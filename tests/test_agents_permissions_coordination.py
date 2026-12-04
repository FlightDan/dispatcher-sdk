"""Actual SDK admission races with synthetic adapter, no model calls."""
import json
import tempfile
import threading
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
try:
    from tests.test_agents_coordination import tool
except ModuleNotFoundError:
    from test_agents_coordination import tool


def content(result):
    return json.loads(result['content'][0]['text'])


def spec():
    return ApplicationSpec({'parent': {}, 'worker': {'access': {'invoke': ['parent'], 'send': ['parent']}}},
        defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90}})


class PermissionCoordinationTests(unittest.TestCase):
    def test_revoke_after_preflight_creates_no_child_or_admission_effect(self):
        before_lock, proceed = threading.Event(), threading.Event()
        observed = {}
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                observed['reply'] = tool(context, 'agent_send', agent='worker', input='work', request_id='child')
                return RuntimeResult('DONE', None)
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
            original = app.coordination.preflight_admit
            def gated(*args, **kwargs):
                result = original(*args, **kwargs)
                before_lock.set()
                if not proceed.wait(20):
                    raise TimeoutError('test admission gate')
                return result
            app.coordination.preflight_admit = gated
            try:
                root = app.parent('work', request_id='race')
                self.assertTrue(before_lock.wait(20))
                app.revoke_permissions('worker', request_id='deny')
                proceed.set()
                self.assertEqual(root.run.wait(35), 'DONE')
                self.assertTrue(observed['reply']['isError'])
                self.assertIn('agent_permissions_revoked', str(observed['reply']))
                self.assertEqual(len(app.store.run_rows(root.run.run_id)), 1)
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':child')
                self.assertEqual(root.run.usage['agent_calls']['spent'], 1)
            finally:
                proceed.set()

    def test_completed_child_exact_replay_survives_target_revocation(self):
        done, proceed = threading.Event(), threading.Event()
        observed, entries = {}, []
        class Adapter:
            def execute(self, request, context):
                entries.append(request.invocation_id)
                context.charge_turn()
                if request.agent == 'parent':
                    args = dict(agent='worker', input='work', request_id='child')
                    observed['first'] = tool(context, 'agent_call', **args)
                    done.set()
                    if not proceed.wait(20):
                        raise TimeoutError('test replay gate')
                    observed['again'] = tool(context, 'agent_call', **args)
                    observed['conflict'] = tool(context, 'agent_call', agent='worker', input='changed', request_id='child')
                return RuntimeResult('DONE', None)
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
            try:
                root = app.parent('work', request_id='replay')
                self.assertTrue(done.wait(30))
                self.assertFalse(observed['first'].get('isError'))
                child = content(observed['first'])['invocation_id']
                before = app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':child')
                app.revoke_permissions('worker', request_id='deny')
                proceed.set()
                self.assertEqual(root.run.wait(35), 'DONE')
                self.assertFalse(observed['again'].get('isError'))
                self.assertEqual(observed['first'], observed['again'])
                self.assertTrue(observed['conflict'].get('isError'))
                self.assertIn('agent_request_conflict', str(observed['conflict']))
                after = app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':child')
                self.assertEqual((before.effect_id, before.revision, before.state), (after.effect_id, after.revision, after.state))
                self.assertEqual(entries.count(child), 1)
                self.assertEqual(len(app.store.run_rows(root.run.run_id)), 2)
                self.assertEqual(root.run.usage['agent_calls']['spent'], 2)
            finally:
                proceed.set()


if __name__ == '__main__':
    unittest.main()
