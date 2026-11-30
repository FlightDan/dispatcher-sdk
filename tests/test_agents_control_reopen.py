"""Control admission and host-reopen boundaries through authenticated loopback."""
import json
import socket
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from tests._acceptance_evidence import retained_directory
from tests.test_agents_coordination import tool


def spec():
    return ApplicationSpec({
        'controller': {'trigger': {'mode': 'call'}},
        'service': {'lifetime': 'service', 'trigger': {'mode': 'message'},
                    'access': {'resume': ['controller']}},
    }, defaults={'runtime': {'model': 'synthetic/model'},
                 'budget': {'seconds': 120, 'agent_calls': 8, 'model_turns': 8}})


def response(value):
    return json.loads(value['content'][0]['text'])


def wait_until(predicate, timeout=20):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if predicate(): return
        time.sleep(.05)
    raise AssertionError('condition did not settle within original test bound')


class Adapter:
    def __init__(self):
        self.calls = []
        self.replies = []

    def capabilities(self): return {'resume': True}

    def execute(self, request, context):
        self.calls.append((request.agent, request.invocation_id))
        context.bind_session('synthetic:' + request.invocation_id)
        context.charge_turn()
        if request.agent == 'controller':
            self.replies.append(tool(context, 'agent_resume', agent='service', request_id='resume'))
        return RuntimeResult('ok', 'synthetic:' + request.invocation_id)


class ControlReopenTests(unittest.TestCase):
    def setUp(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
        self.directory = retained_directory('agent-control-reopen-')
        print('agent_control_reopen_evidence=' + str(self.directory), flush=True)
        self.adapter = Adapter()

    def prepare(self, app):
        service = app.service('establish', request_id='service', session_key='A')
        self.assertEqual(service.wait(40), 'ok')
        stopped = app.stop_service('service', mode='drain')
        self.assertFalse(stopped['accepting'])
        return stopped

    def capture(self, app, controller):
        row = app.store.get(controller.invocation_id)
        pending = app.control_operations.pending()
        effect_id = 'control-admit:' + controller.invocation_id + ':resume'
        effect = app.runtime.kernel.get_effect(effect_id)
        with app.store.transaction() as db:
            saved = db.execute('SELECT content,state FROM agent_control_intents WHERE caller=? AND request_id=?',
                               (controller.invocation_id, 'resume')).fetchone()
        self.assertIsNotNone(saved)
        return row, pending, effect, dict(saved), app.budget.inspect(row['run_id'], 'agents', 'agent_calls')

    def test_committed_control_projects_once_after_host_reopen(self):
        with AgentApp(spec(), state_dir=self.directory, adapter=self.adapter) as app:
            stopped = self.prepare(app)
            with patch.object(app.control_operations, 'project', return_value='requested'):
                controller = app.controller('resume', request_id='controller')
                self.assertEqual(controller.run.wait(45), 'ok')
                self.assertEqual(response(self.adapter.replies[-1])['status'], 'requested')
                row, pending, effect, intent, usage = self.capture(app, controller)
                self.assertEqual(effect.state, 'committed')
                self.assertEqual(intent['state'], 'requested')
                self.assertEqual(len(pending), 1)
                self.assertFalse(app.service_status('service')['accepting'])
                self.assertEqual(usage['spent'], 1)
                identity = (effect.effect_id, effect.revision, row['run_id'], row['deadline'])
                app.close(timeout=10)
        with AgentApp(spec(), state_dir=self.directory, adapter=self.adapter) as app:
            app.start()
            wait_until(lambda: app.service_status('service')['accepting'])
            replay = app.controller('resume', request_id='controller')
            after, pending_after, effect_after, intent_after, usage_after = self.capture(app, replay)
            self.assertEqual((effect_after.effect_id, effect_after.revision, after['run_id'], after['deadline']), identity)
            self.assertEqual(intent_after['content'], intent['content'])
            self.assertEqual(intent_after['state'], 'applied')
            self.assertEqual(pending_after, [])
            self.assertEqual(usage_after, usage)
            resumed = app.service_status('service')
            self.assertEqual(resumed['control_generation'], stopped['control_generation'] + 1)
            app.stop_service('service', mode='drain')
            stopped_again = app.service_status('service')
        with AgentApp(spec(), state_dir=self.directory, adapter=self.adapter) as app:
            app.start()
            time.sleep(.4)
            self.assertFalse(app.service_status('service')['accepting'])
            self.assertEqual(app.service_status('service')['control_generation'], stopped_again['control_generation'])
            self.assertEqual(app.control_operations.pending(), [])
        self.assertEqual(len([x for x in self.adapter.calls if x[0] == 'controller']), 1)

    def test_indeterminate_admission_is_never_projected_after_reopen(self):
        with AgentApp(spec(), state_dir=self.directory, adapter=self.adapter) as app:
            stopped = self.prepare(app)
            original_commit = app.runtime.kernel.commit_effect
            def fail_control(effect_id, *args, **kwargs):
                if effect_id.startswith('control-admit:'):
                    raise OSError('injected commit failure')
                return original_commit(effect_id, *args, **kwargs)
            with patch.object(app.runtime.kernel, 'commit_effect', side_effect=fail_control):
                controller = app.controller('resume', request_id='controller')
                with self.assertRaises(AgentExecutionError):
                    controller.wait(45)
            self.assertTrue(self.adapter.replies[-1].get('isError'))
            row, pending, effect, intent, usage = self.capture(app, controller)
            self.assertEqual(row['state'], 'recovery_required')
            self.assertEqual(effect.state, 'indeterminate')
            self.assertEqual(intent['state'], 'requested')
            self.assertEqual(len(pending), 1)
            self.assertFalse(app.service_status('service')['accepting'])
            self.assertEqual(usage['spent'], 1)
            identity = (effect.effect_id, effect.revision, row['run_id'], row['deadline'])
        with AgentApp(spec(), state_dir=self.directory, adapter=self.adapter) as app:
            app.start()
            time.sleep(.4)
            replay = app.controller('resume', request_id='controller')
            after, pending_after, effect_after, intent_after, usage_after = self.capture(app, replay)
            self.assertEqual((effect_after.effect_id, effect_after.revision, after['run_id'], after['deadline']), identity)
            self.assertEqual(effect_after.state, 'indeterminate')
            self.assertEqual(after['state'], 'recovery_required')
            self.assertEqual(intent_after, intent)
            self.assertEqual(pending_after, pending)
            self.assertEqual(usage_after, usage)
            self.assertFalse(app.service_status('service')['accepting'])
            self.assertEqual(app.service_status('service')['control_generation'], stopped['control_generation'])
        self.assertEqual(len([x for x in self.adapter.calls if x[0] == 'controller']), 1)


if __name__ == '__main__': unittest.main()
