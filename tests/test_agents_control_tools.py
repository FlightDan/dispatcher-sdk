"""Control tools exercised through authenticated loopback and the real SDK."""
import faulthandler
import json
import socket
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.opencode import OpenCodeUnknownResultError
from tests._acceptance_evidence import retained_directory
from tests.test_agents_coordination import tool


def body(response):
    return json.loads(response['content'][0]['text'])


class ControlToolsTests(unittest.TestCase):
    def setUp(self):
        # Do not turn a missing native loopback capability into a passing test.
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))

    def test_cancel_descendant_replay_denials_and_independent_root(self):
        observed = {}
        sibling_ready, actor_done, worker_started = threading.Event(), threading.Event(), threading.Event()
        worker_cancel_observed = threading.Event()
        independent_started, independent_release = threading.Event(), threading.Event()
        independent_id, host = [None], [None]

        class Adapter:
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'independent':
                    independent_started.set()
                    if not independent_release.wait(70):
                        raise TimeoutError('independent release missing')
                    return RuntimeResult('independent-ok', 'synthetic:' + request.invocation_id)
                if request.agent == 'root':
                    actor = body(tool(context, 'agent_send', agent='actor', input='x', request_id='actor'))
                    sibling = body(tool(context, 'agent_send', agent='worker', input='x', request_id='worker'))
                    observed['actor'] = actor['invocation_id']
                    observed['sibling'] = sibling['invocation_id']
                    sibling_ready.set()
                    if not actor_done.wait(35):
                        raise TimeoutError('actor did not complete control denials')
                    if not worker_started.wait(35):
                        raise TimeoutError('worker did not start')
                    observed['self'] = tool(context, 'agent_cancel', invocation_id=request.invocation_id, request_id='self')
                    observed['cross'] = tool(context, 'agent_cancel', invocation_id=independent_id[0], request_id='cross')
                    observed['forged'] = tool(context, 'agent_cancel', invocation_id=sibling['invocation_id'],
                                              request_id='forged', caller_invocation_id=actor['invocation_id'])
                    observed['first'] = tool(context, 'agent_cancel', invocation_id=sibling['invocation_id'], request_id='cancel')
                    observed['first_effect_revision'] = host[0].runtime.kernel.get_effect(
                        'control-admit:' + request.invocation_id + ':cancel').revision
                    observed['replay'] = tool(context, 'agent_cancel', invocation_id=sibling['invocation_id'], request_id='cancel')
                    observed['replay_effect_revision'] = host[0].runtime.kernel.get_effect(
                        'control-admit:' + request.invocation_id + ':cancel').revision
                elif request.agent == 'actor':
                    if not sibling_ready.wait(35):
                        raise TimeoutError('sibling identity missing')
                    observed['sibling_denied'] = tool(context, 'agent_cancel', invocation_id=observed['sibling'], request_id='sibling')
                    actor_done.set()
                elif request.agent == 'worker':
                    worker_started.set()
                    until = time.monotonic() + 70
                    while not context.cancelled() and time.monotonic() < until:
                        time.sleep(.05)
                    if not context.cancelled():
                        raise TimeoutError('worker cancellation not observed')
                    worker_cancel_observed.set()
                return RuntimeResult(request.agent + '-ok', 'synthetic:' + request.invocation_id)

        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'independent': {'trigger': {'mode': 'call'}},
            'actor': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
            'worker': {'trigger': {'mode': 'call'}, 'access': {'send': ['root'], 'cancel': ['root', 'actor']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 4},
                     'budget': {'seconds': 90, 'agent_calls': 10, 'model_turns': 10}})
        directory = retained_directory('sdk-agent-control-cancel-')
        with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
            host[0] = app
            other = app.independent('other', request_id='other')
            try:
                self.assertTrue(independent_started.wait(45))
                independent_id[0] = other.invocation_id
                root = app.root('work', request_id='root')
                try:
                    output = root.wait(75)
                except TimeoutError:
                    try:
                        with (directory / 'wait-threads.txt').open('w') as stacks:
                            faulthandler.dump_traceback(file=stacks)
                        (directory / 'wait-evidence.json').write_text(json.dumps({
                            'root_invocation_id': root.invocation_id, 'independent_invocation_id': other.invocation_id,
                            'sibling_ready': sibling_ready.is_set(), 'actor_done': actor_done.is_set(),
                            'worker_started': worker_started.is_set(),
                            'worker_cancel_observed': worker_cancel_observed.is_set(), 'observed': observed.copy()}, indent=2))
                        print('control_wait_evidence=' + str(directory / 'wait-evidence.json'))
                    except OSError as evidence_error:
                        print(f'control_wait_evidence_error={evidence_error!r}')
                    raise
                self.assertEqual(output, 'root-ok')
                for key in ('self', 'cross', 'forged', 'sibling_denied'):
                    self.assertTrue(observed[key].get('isError'), (key, observed[key]))
                for caller, request_id in ((root.invocation_id, 'self'), (root.invocation_id, 'cross'),
                                           (root.invocation_id, 'forged'), (observed['actor'], 'sibling')):
                    with self.assertRaises(KeyError):
                        app.runtime.kernel.get_effect('control-admit:' + caller + ':' + request_id)
                self.assertEqual(body(observed['first'])['status'], 'applied')
                self.assertFalse(observed['replay'].get('isError'), observed['replay'])
                self.assertEqual(body(observed['replay'])['status'], 'applied')
                self.assertEqual(observed['first_effect_revision'], observed['replay_effect_revision'])
                self.assertTrue(app.store.get(observed['sibling'])['cancel_requested'])
                self.assertTrue(worker_cancel_observed.wait(20), 'worker did not observe cancellation')
                self.assertNotEqual(other.state, 'cancelled')
                effect = app.runtime.kernel.get_effect('control-admit:' + root.invocation_id + ':cancel')
                self.assertEqual(effect.state, 'committed')
                self.assertEqual(effect.name, 'agent.control.admission')
                self.assertEqual(effect.request['target'], observed['sibling'])
                self.assertEqual(effect.response, {'status': 'requested'})
            finally:
                independent_release.set()
            self.assertEqual(other.run.wait(45), 'independent-ok')

    def test_resume_replay_does_not_undo_host_stop_or_reset_quarantine(self):
        observed, host = {}, [None]
        class Adapter:
            def capabilities(self):
                return {'resume': True}
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'service':
                    raise OpenCodeUnknownResultError('synthetic unknown service submission')
                observed['first'] = tool(context, 'agent_resume', agent='service', request_id='resume')
                observed['after_resume'] = host[0].service_status('service')
                observed['host_stop'] = host[0].stop_service('service', mode='drain')
                observed['replay'] = tool(context, 'agent_resume', agent='service', request_id='resume')
                return RuntimeResult('controller-ok', 'synthetic:' + request.invocation_id)

        spec = ApplicationSpec({
            'controller': {'trigger': {'mode': 'call'}},
            'service': {'lifetime': 'service', 'trigger': {'mode': 'message'},
                        'access': {'resume': ['controller']}},
        }, defaults={'runtime': {'model': 'synthetic/model'},
                     'budget': {'seconds': 90, 'agent_calls': 8, 'model_turns': 8}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
            host[0] = app
            first = app.service('uncertain', request_id='unknown', session_key='A')
            with self.assertRaises(AgentExecutionError):
                first.run.wait(45)
            queued = app.service('queued', request_id='queued', session_key='A')
            before = queued.snapshot['service']
            self.assertTrue(before['quarantined'])
            self.assertEqual(before['owner'], first.invocation_id)
            app.stop_service('service', mode='drain')
            controller = app.controller('reopen', request_id='controller')
            self.assertEqual(controller.wait(75), 'controller-ok')
            self.assertEqual(body(observed['first'])['status'], 'applied')
            self.assertTrue(observed['after_resume']['accepting'])
            self.assertFalse(observed['host_stop']['accepting'])
            self.assertFalse(observed['replay'].get('isError'), observed['replay'])
            self.assertEqual(body(observed['replay'])['status'], 'applied')
            after = app.service_status('service')
            self.assertFalse(after['accepting'])
            self.assertEqual(after['control_generation'], observed['host_stop']['control_generation'])
            self.assertEqual(queued.snapshot['service'], before)
            effect = app.runtime.kernel.get_effect('control-admit:' + controller.invocation_id + ':resume')
            self.assertEqual(effect.state, 'committed')
            self.assertEqual(effect.name, 'agent.control.admission')
            queued.cancel()


if __name__ == '__main__':
    unittest.main()
