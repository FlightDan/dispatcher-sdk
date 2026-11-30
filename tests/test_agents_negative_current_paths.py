"""Current SDK delivery/tool rejection paths, with an explicit synthetic model.

Historical native responses remain separate evidence. These probes exercise
current admission, waiting, and consumer absence without another model call.
"""
import json
import socket
import shutil
import tempfile
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.execution_kernel import ExecutionNotFoundError
from tests.test_agents_groups import call, value


class CurrentNegativePathTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as connection:
                connection.bind(('127.0.0.1', 0))
        except PermissionError as error:
            self.skipTest(str(error))

    def assert_consumer_absent(self, app, row, entries):
        self.assertIsNone(row.get('command'))
        self.assertNotIn(row['invocation_id'], entries)
        with self.assertRaises(ExecutionNotFoundError):
            app.runtime.kernel.get('agent:' + row['invocation_id'])
        with self.assertRaises(KeyError):
            app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])

    def run_case(self, mode):
        entries, events = [], []
        class Adapter:
            def execute(adapter, request, context):
                entries.append(request.invocation_id)
                context.bind_session('synthetic-negative:' + request.invocation_id)
                context.charge_turn()
                if request.input == 'root' and mode != 'missing':
                    group = value(call(context, 'agent_group_open', request_id='open'))['group_id']
                    agent = 'coder' if mode == 'ambiguous' else 'member'
                    value(call(context, 'agent_group_send', group_id=group, agent=agent,
                               input='child', request_id='child'))
                    closed = value(call(context, 'agent_group_close', group_id=group, request_id='close'))
                    events.append(('closed', closed))
                    if mode == 'ambiguous':
                        value(call(context, 'agent_group_wait', group_id=group))
                    else:
                        reply = call(context, 'agent_group_call', group_id=group, agent='consumer',
                                     input='consume', request_id='consumer')
                        events.append(('rejected', reply))
                return RuntimeResult('done', 'synthetic-negative:' + request.invocation_id)
        if mode == 'missing':
            agents = {'producer': {'output': {'required': [], 'declared': {'answer': 'text'}}},
                      'consumer': {'inputs': {'value': {'ref': 'producer.artifacts.answer'}}}}
            root_agent = 'producer'
        elif mode == 'ambiguous':
            agents = {'coder': {'trigger': {'mode': 'call'}, 'access': {'send': ['coder']}},
                      'consumer': {'inputs': {'value': {'ref': 'coder.output'}}}}
            root_agent = 'coder'
        else:
            agents = {'planner': {'trigger': {'mode': 'call'}},
                      'member': {'trigger': {'mode': 'call'}, 'access': {'send': ['planner']},
                                 'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
                      'consumer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['planner']}}}
            root_agent = 'planner'
        budget = ({'seconds': 300, 'agent_calls': 5, 'model_turns': 24} if mode == 'missing'
                  else {'seconds': 600, 'agent_calls': 8, 'model_turns': 48})
        spec = ApplicationSpec(agents, defaults={'runtime': {'model': 'synthetic/model'}, 'budget': budget})
        directory = tempfile.mkdtemp(prefix='sdk-current-negative-' + mode + '-')
        print('Current negative probe state (retained on failure):', directory, flush=True)
        with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
            root = getattr(app, root_agent)('root', request_id='root')
            with self.assertRaises(AgentExecutionError):
                root.run.wait(310 if mode == 'missing' else 610)
            rows = app.store.run_rows(root.run.run_id)
            if mode in ('missing', 'ambiguous'):
                consumers = [row for row in rows if row['agent'] == 'consumer']
                self.assertEqual(len(consumers), 1)
                consumer = consumers[0]
                self.assertEqual(consumer['state'], 'failed')
                code = consumer['result']['value']['failure']['code']
                self.assertEqual(code, 'missing_input' if mode == 'missing' else 'ambiguous')
                self.assert_consumer_absent(app, consumer, entries)
                self.assertEqual(len(entries), 1 if mode == 'missing' else 2)
            else:
                self.assertFalse(any(row['agent'] == 'consumer' for row in rows))
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':consumer')
                member = next(row for row in rows if row['agent'] == 'member')
                self.assertEqual(member['result']['value']['failure']['code'], 'required_output_missing')
                self.assertEqual(root.snapshot['state'], 'succeeded')
                self.assertEqual(len(entries), 2)
                self.assertEqual([kind for kind, _ in events], ['closed', 'rejected'])
                self.assertTrue(events[1][1]['isError'])
                self.assertEqual(json.loads(events[1][1]['content'][0]['text'])['error']['code'],
                                 'agent_group_upstream_failure')
        shutil.rmtree(directory)

    def test_missing_reference_rejects_before_consumer_execution(self):
        self.run_case('missing')

    def test_ambiguous_reference_rejects_after_actual_group_tools(self):
        self.run_case('ambiguous')

    def test_group_required_output_rejects_before_consumer_admission(self):
        self.run_case('group')
