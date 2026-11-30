"""Real SDK service-instance coverage using an explicitly synthetic runtime adapter.

These tests exercise SDK decisions and authenticated tool HTTP. Synthetic sessions
are not evidence of native OpenCode continuation or native process cleanup.
"""
import json
import socket
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult, ServiceError
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.opencode import OpenCodeUnknownResultError


def tool(context, name, **arguments):
    request = Request(context.tool_endpoint + '/call',
        data=json.dumps({'name': name, 'arguments': arguments}).encode(),
        headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
    with urlopen(request, timeout=15) as response:
        reply = json.load(response)
    if reply.get('isError'):
        raise AssertionError(reply)
    return json.loads(reply['content'][0]['text'])


class SyntheticHistory:
    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.lock = threading.Lock()
        self.requests, self.identities = [], {}

    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        with self.lock:
            self.requests.append(request)
        context.charge_turn()
        session = request.session_id or 'synthetic:' + request.invocation_id
        context.bind_session(session)
        identity = tool(context, 'agent_context')
        with self.lock:
            self.identities[request.invocation_id] = identity
        if request.input.get('hold'):
            self.entered.set()
            if not self.release.wait(50):
                raise TimeoutError('synthetic adapter release missing')
        if request.input.get('unknown'):
            raise OpenCodeUnknownResultError('synthetic post-submit uncertainty')
        listing = tool(context, 'file_list', path='.')
        history = json.loads(tool(context, 'file_read', path='history.json')) if 'history.json' in listing else []
        history.append(request.input['value'])
        tool(context, 'file_write', path='history.json', content=json.dumps(history))
        return RuntimeResult(history, session)


def config(mode='fixed', *, tags=None):
    instance = {'mode': mode}
    if mode == 'keyed':
        instance['key'] = 'instance'
    return ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
        'instance': instance, 'tags': tags or [], 'mailbox': {'policy': 'queue', 'capacity': 8},
        'files': {'read': ['.'], 'write': ['history.json']}}}, defaults={
        'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 4},
        'budget': {'seconds': 120, 'agent_calls': 8, 'model_turns': 8}})


def assert_ordinary(test, app, invocation):
    row = app.store.get(invocation.invocation_id)
    effect = app.runtime.kernel.get_effect('runtime:' + invocation.invocation_id)
    execution = app.runtime.kernel.get(row['command']['execution_id'])
    test.assertEqual(effect.name, 'agent.runtime')
    test.assertEqual(effect.request, {'invocation_id': invocation.invocation_id})
    test.assertEqual(effect.state, 'committed')
    test.assertEqual(execution.state, 'succeeded')
    for field in ('execution_id', 'attempt', 'fence'):
        test.assertEqual(getattr(effect, field), getattr(execution, field))
    for field in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'):
        test.assertIsNone(getattr(effect, field))
    test.assertEqual(invocation.run.usage['agent_calls']['spent'], 1)
    test.assertEqual(invocation.run.usage['model_turns']['spent'], 1)


class ServiceInstanceTests(unittest.TestCase):
    def setUp(self):
        if not FileTools._supported():
            self.skipTest("Linux openat2 required")
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

    def test_fixed_fifo_workspace_session_identity_replay_reopen(self):
        adapter = SyntheticHistory()
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(config(), state_dir=directory, adapter=adapter) as app:
                first = app.worker({'value': 'one', 'hold': True}, request_id='one', session_key='A')
                try:
                    self.assertTrue(adapter.entered.wait(30))
                    second = app.worker({'value': 'two'}, request_id='two', session_key='B')
                    third = app.worker({'value': 'three'}, request_id='three', session_key='A')
                    frozen = (second.invocation_id, second.run.run_id, second.snapshot['deadline'])
                    self.assertEqual(len(adapter.requests), 1)
                    self.assertEqual(second.run.usage['agent_calls']['spent'], 0)
                    self.assertEqual(second.run.usage['model_turns']['spent'], 0)
                    self.assertIsNone(app.store.get(second.invocation_id)['command'])
                finally:
                    adapter.release.set()
                self.assertEqual(first.run.wait(40), ['one'])
                self.assertEqual(second.run.wait(40), ['one', 'two'])
                self.assertEqual(third.run.wait(40), ['one', 'two', 'three'])
                items = [first, second, third]
                rows = [app.store.get(item.invocation_id) for item in items]
                self.assertEqual(len({item.run.run_id for item in items}), 3)
                metadata = [item.snapshot['instance'] for item in items]
                self.assertEqual(len({m['instance_id'] for m in metadata}), 1)
                self.assertTrue(all(m['instance_mode'] == 'fixed' for m in metadata))
                self.assertEqual(metadata[0]['session_scope_id'], metadata[2]['session_scope_id'])
                self.assertNotEqual(metadata[0]['session_scope_id'], metadata[1]['session_scope_id'])
                self.assertEqual(rows[0]['session_id'], rows[2]['session_id'])
                self.assertNotEqual(rows[0]['session_id'], rows[1]['session_id'])
                requests = {request.invocation_id: request for request in adapter.requests}
                self.assertEqual(len({requests[item.invocation_id].workspace for item in items}), 1)
                self.assertEqual(requests[first.invocation_id].state_dir, requests[third.invocation_id].state_dir)
                self.assertNotEqual(requests[first.invocation_id].state_dir, requests[second.invocation_id].state_dir)
                for item, meta in zip(items, metadata):
                    identity = adapter.identities[item.invocation_id]
                    self.assertEqual(identity['instance_id'], meta['instance_id'])
                    self.assertEqual(identity['session_scope_id'], meta['session_scope_id'])
                    assert_ordinary(self, app, item)
            with AgentApp(config(), state_dir=directory, adapter=adapter) as reopened:
                replay = reopened.worker({'value': 'two'}, request_id='two', session_key='B')
                self.assertEqual((replay.invocation_id, replay.run.run_id, replay.snapshot['deadline']), frozen)
                self.assertEqual(replay.run.wait(40), ['one', 'two'])
                self.assertEqual(len(adapter.requests), 3)
                fourth = reopened.worker({'value': 'four'}, request_id='four', session_key='A')
                self.assertEqual(fourth.run.wait(40), ['one', 'two', 'three', 'four'])
                self.assertEqual(fourth.snapshot['session_id'], rows[0]['session_id'])
                self.assertEqual(fourth.snapshot['instance']['instance_id'], metadata[0]['instance_id'])
                assert_ordinary(self, reopened, fourth)

    def test_keyed_instances_dispatch_independently(self):
        adapter = SyntheticHistory()
        with tempfile.TemporaryDirectory() as directory, AgentApp(config('keyed'), state_dir=directory, adapter=adapter) as app:
            first = app.worker({'instance': 'X', 'value': 'one', 'hold': True}, request_id='one', session_key='A')
            try:
                self.assertTrue(adapter.entered.wait(30))
                second = app.worker({'instance': 'X', 'value': 'two'}, request_id='two', session_key='B')
                other = app.worker({'instance': 'Y', 'value': 'other'}, request_id='other', session_key='A')
                self.assertEqual(other.run.wait(40), ['other'])
                self.assertEqual(second.run.usage['agent_calls']['spent'], 0)
                self.assertNotIn(second.invocation_id, [r.invocation_id for r in adapter.requests])
                self.assertNotEqual(first.snapshot['instance']['instance_id'], other.snapshot['instance']['instance_id'])
                self.assertEqual(first.snapshot['instance']['instance_id'], second.snapshot['instance']['instance_id'])
                self.assertEqual(first.snapshot['instance']['instance_key'], 'X')
                self.assertEqual(other.snapshot['instance']['instance_key'], 'Y')
            finally:
                adapter.release.set()
            self.assertEqual(first.run.wait(40), ['one'])
            self.assertEqual(second.run.wait(40), ['one', 'two'])
            for item in (first, second, other):
                assert_ordinary(self, app, item)
            with self.assertRaises((ValueError, ServiceError)):
                app.worker({'value': 'missing key'}, request_id='missing', session_key='A')
            self.assertIsNone(app.store.by_request('missing'))

    def test_unknown_quarantines_instance_across_restart_not_other_key(self):
        adapter = SyntheticHistory()
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(config('keyed'), state_dir=directory, adapter=adapter) as app:
                owner = app.worker({'instance': 'X', 'value': 'unknown', 'unknown': True},
                                   request_id='owner', session_key='A')
                with self.assertRaises(AgentExecutionError):
                    owner.run.wait(40)
                effect = app.runtime.kernel.get_effect('runtime:' + owner.invocation_id)
                self.assertEqual(effect.state, 'indeterminate')
                queued = app.worker({'instance': 'X', 'value': 'blocked'}, request_id='blocked', session_key='B')
                frozen = (queued.invocation_id, queued.run.run_id, queued.snapshot['deadline'])
                self.assertTrue(queued.snapshot['instance']['instance_quarantined'])
                self.assertEqual(queued.snapshot['instance']['instance_owner'], owner.invocation_id)
                self.assertEqual(queued.run.usage['agent_calls']['spent'], 0)
            with AgentApp(config('keyed'), state_dir=directory, adapter=adapter) as reopened:
                same = reopened.worker({'instance': 'X', 'value': 'blocked'}, request_id='blocked', session_key='B')
                self.assertEqual((same.invocation_id, same.run.run_id, same.snapshot['deadline']), frozen)
                self.assertTrue(same.snapshot['instance']['instance_quarantined'])
                self.assertEqual(same.snapshot['instance']['instance_owner'], owner.invocation_id)
                self.assertIsNone(reopened.store.get(same.invocation_id)['command'])
                self.assertNotIn(same.invocation_id, [r.invocation_id for r in adapter.requests])
                other = reopened.worker({'instance': 'Y', 'value': 'other'}, request_id='other', session_key='A')
                self.assertEqual(other.run.wait(40), ['other'])
                assert_ordinary(self, reopened, other)
                same.cancel()
                with self.assertRaises(AgentExecutionError):
                    same.run.wait(20)

    def test_global_stop_resume_and_config_round_trip_preserves_queued_binding(self):
        adapter = SyntheticHistory()
        with tempfile.TemporaryDirectory() as directory, AgentApp(config(), state_dir=directory, adapter=adapter) as app:
            first = app.worker({'value': 'one', 'hold': True}, request_id='one', session_key='A')
            try:
                self.assertTrue(adapter.entered.wait(30))
                queued = app.worker({'value': 'two'}, request_id='two', session_key='B')
                old = app.store.get(queued.invocation_id)
                original = (queued.invocation_id, queued.run.run_id, old['deadline'], old['config_version'],
                            old['config']['budget'], queued.snapshot['instance']['instance_id'])
                self.assertFalse(app.stop_service('worker', mode='drain')['accepting'])
                with self.assertRaises(ServiceError):
                    app.worker({'value': 'denied'}, request_id='denied', session_key='C')
                self.assertIsNone(app.store.by_request('denied'))
                old_instance = first.snapshot['instance']
                app.update_config(config(tags=['B']))
                self.assertFalse(app.service_status('worker')['accepting'])
                self.assertTrue(app.resume_service('worker')['accepting'])
                version_b = app.worker({'value': 'version-B'}, request_id='version-B', session_key='A')
                self.assertEqual(version_b.run.wait(40), ['version-B'])
                app.update_config(config())
                new_a = app.worker({'value': 'new-A'}, request_id='new-A', session_key='A')
                self.assertEqual(new_a.run.wait(40), ['new-A'])
                generations = [old_instance, version_b.snapshot['instance'], new_a.snapshot['instance']]
                epochs = [item['config_epoch'] for item in generations]
                self.assertLess(epochs[0], epochs[1])
                self.assertLess(epochs[1], epochs[2])
                self.assertEqual(len({item['instance_id'] for item in generations}), 3)
                calls = {request.invocation_id: request for request in adapter.requests}
                self.assertEqual(len({calls[item.invocation_id].workspace for item in
                                      (first, version_b, new_a)}), 3)
                self.assertEqual(len({item.snapshot['session_id'] for item in
                                      (first, version_b, new_a)}), 3)
                assert_ordinary(self, app, version_b)
                assert_ordinary(self, app, new_a)
                self.assertNotIn(queued.invocation_id, calls)
                replay = app.worker({'value': 'two'}, request_id='two', session_key='B')
                row = app.store.get(replay.invocation_id)
                self.assertEqual((replay.invocation_id, replay.run.run_id, row['deadline'], row['config_version'],
                                  row['config']['budget'], replay.snapshot['instance']['instance_id']), original)
                self.assertEqual(replay.run.usage['agent_calls']['spent'], 0)
                self.assertEqual(replay.run.usage['model_turns']['spent'], 0)
                self.assertFalse(adapter.release.is_set())
            finally:
                adapter.release.set()
            self.assertEqual(first.run.wait(40), ['one'])
            self.assertEqual(queued.run.wait(40), ['one', 'two'])
            assert_ordinary(self, app, queued)


if __name__ == '__main__':
    unittest.main()
