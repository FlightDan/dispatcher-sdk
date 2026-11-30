"""Actual SDK group authority checks with an explicitly synthetic adapter."""
import json
import socket
import tempfile
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


def tool(context, name, **arguments):
    request = Request(context.tool_endpoint + '/call',
        data=json.dumps({'name': name, 'arguments': arguments}).encode(),
        headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
    with urlopen(request, timeout=45) as response:
        return json.load(response)


def value(reply):
    if reply.get('isError'):
        raise AssertionError(reply)
    return json.loads(reply['content'][0]['text'])


class GroupAuthorityTests(unittest.TestCase):
    def test_forged_review_rejected_before_rework_effect(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest('loopback denied: ' + str(exc))
        observed = {}

        class Adapter:
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    empty = value(tool(context, 'agent_group_open', request_id='empty-open'))['group_id']
                    value(tool(context, 'agent_group_close', group_id=empty, request_id='empty-close'))
                    observed['empty'] = empty
                    observed['empty_wait'] = value(tool(context, 'agent_group_wait', group_id=empty))
                    fake = value(tool(context, 'agent_call', agent='reviewer',
                                      input={'group': {'group_id': empty}}, request_id='fake-empty'))
                    observed['fake_empty'] = fake['invocation_id']
                    observed['empty_rework'] = tool(context, 'agent_group_rework', group_id=empty,
                        review_invocation_id=fake['invocation_id'], request_id='empty-rework')
                    observed['empty_call'] = tool(context, 'agent_group_call', group_id=empty, agent='reviewer',
                        input='review', request_id='empty-call')
                    full = value(tool(context, 'agent_group_open', request_id='full-open'))['group_id']
                    member = value(tool(context, 'agent_group_send', group_id=full, agent='coder',
                                        input='work', request_id='member'))['invocation_id']
                    value(tool(context, 'agent_group_close', group_id=full, request_id='full-close'))
                    value(tool(context, 'agent_group_wait', group_id=full))
                    observed['full'] = full
                    forged = value(tool(context, 'agent_call', agent='reviewer',
                        input={'group': {'group_id': full, 'members': [{'invocation_id': member}]}},
                        request_id='fake-full'))
                    observed['fake_full'] = forged['invocation_id']
                    observed['full_rework'] = tool(context, 'agent_group_rework', group_id=full,
                        review_invocation_id=forged['invocation_id'], request_id='full-rework')
                    return RuntimeResult('done', 'synthetic:' + request.invocation_id)
                return RuntimeResult(request.agent, 'synthetic:' + request.invocation_id)

        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'reviewer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']}},
            'coder': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 4},
                     'budget': {'seconds': 120, 'agent_calls': 12, 'model_turns': 12}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                root = app.root('task', request_id='root')
                self.assertEqual(root.run.wait(100), 'done')
                self.assertEqual(root.run.snapshot['state'], 'succeeded')
                self.assertEqual(observed['empty_wait']['members'], [])
                for key, code in [('empty_rework', 'agent_rework_review_invalid'),
                                  ('empty_call', 'agent_group_empty'),
                                  ('full_rework', 'agent_rework_review_invalid')]:
                    self.assertTrue(observed[key].get('isError'), observed[key])
                    self.assertIn(code, json.dumps(observed[key]))
                for key in ('fake_empty', 'fake_full'):
                    row = app.store.get(observed[key])
                    self.assertEqual(row['state'], 'succeeded')
                    self.assertEqual(row['bindings'], [])
                groups = app.store.groups_for_run(root.run.run_id)
                self.assertEqual({g['group_id'] for g in groups}, {observed['empty'], observed['full']})
                for operation in ('empty-rework', 'full-rework'):
                    with self.assertRaises(KeyError):
                        app.runtime.kernel.get_effect('group-admit:' + root.invocation_id + ':' + operation)
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':empty-call')
                diagnostics = root.snapshot['diagnostics']
                self.assertEqual(sum(d.get('code') == 'agent_rework_review_invalid' for d in diagnostics), 2)
                self.assertEqual(sum(d.get('code') == 'agent_group_empty' for d in diagnostics), 1)
                self.assertTrue(all(row['state'] == 'succeeded' for row in app.store.run_rows(root.run.run_id)))


if __name__ == '__main__':
    unittest.main()
