"""Real SDK workspace integration with a synthetic adapter and authenticated tools."""
import json
from pathlib import Path
import socket
import tempfile
import time
import threading
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration
from dispatcher_sdk.agents.files import FileTools


def call(context, tool_name, **arguments):
    request = Request(context.tool_endpoint + '/call',
        data=json.dumps({'name': tool_name, 'arguments': arguments}).encode(),
        headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def value(reply):
    return json.loads(reply['content'][0]['text'])


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class WorkspaceApplicationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.root, self.registry = self.base / 'workspace', self.base / 'registry'
        self.state, self.other = self.base / 'state', self.base / 'other'
        for item in (self.root, self.registry, self.state, self.other):
            item.mkdir(mode=0o700)
        self.defaults = {'runtime': {'model': 'synthetic/model'},
                         'budget': {'seconds': 60, 'agent_calls': 8, 'model_turns': 8}}

    def persistent_spec(self):
        return ApplicationSpec({'worker': {'workspace': {'mode': 'persistent', 'path': str(self.root)},
            'files': {'read': ['data.txt'], 'write': ['data.txt']}}}, defaults=self.defaults)

    def app(self, spec, state, adapter):
        return AgentApp(spec, state_dir=state, adapter=adapter,
                        workspace_roots=[self.root], workspace_registry=self.registry)

    def test_persistent_reopen_and_original_request_replay(self):
        seen = []
        class Adapter:
            def execute(inner, request, context):
                seen.append(request.invocation_id)
                if request.input == 'first':
                    self.assertFalse(call(context, 'file_write', path='data.txt', content='PERSISTED').get('isError', False))
                else:
                    self.assertEqual(value(call(context, 'file_read', path='data.txt')), 'PERSISTED')
                return RuntimeResult('ok', 'session:' + request.invocation_id)
        spec = self.persistent_spec()
        with self.app(spec, self.state, Adapter()) as app:
            first = app.worker('first', request_id='same')
            self.assertEqual(first.run.wait(55), 'ok')
            original = (first.invocation_id, first.run.run_id, app.store.get(first.invocation_id)['deadline'])
        with self.app(spec, self.state, Adapter()) as app:
            replay = app.worker('first', request_id='same')
            self.assertEqual((replay.invocation_id, replay.run.run_id,
                              app.store.get(replay.invocation_id)['deadline']), original)
            self.assertEqual(replay.run.wait(55), 'ok')
            second = app.worker('second', request_id='next')
            self.assertEqual(second.run.wait(55), 'ok')
        self.assertEqual(len(seen), 2)
        self.assertEqual((self.root / 'data.txt').read_text(), 'PERSISTED')

    def test_shared_absolute_grants_and_snapshot_consumption(self):
        target = self.root / 'shared.txt'
        outside = self.root / 'outside.txt'
        outside.write_text('outside')
        observations = {}
        class Adapter:
            def execute(inner, request, context):
                if request.agent == 'producer':
                    observations['write'] = call(context, 'file_write', path=str(target), content='SNAPSHOT')
                    observations['read'] = call(context, 'file_read', path=str(target))
                    observations['denied'] = call(context, 'file_write', path=str(outside), content='bad')
                    observations['publish'] = call(context, 'artifact_publish', name='answer', value=str(target))
                    target.write_text('CHANGED')
                else:
                    observations['input'] = request.input['source']
                    observations['consumer'] = call(context, 'artifact_publish', name='answer', value=request.input['source'])
                return RuntimeResult('ok', 'session:' + request.invocation_id)
        spec = ApplicationSpec({'producer': {'workspace': {'mode': 'shared', 'shared': [str(self.root)]},
                'files': {'read': [str(target)], 'write': [str(target)]},
                'output': {'declared': {'answer': {'type': 'file'}}}},
            'consumer': {'inputs': {'source': {'ref': 'producer.artifacts.answer'}},
                'output': {'declared': {'answer': 'text'}, 'required': ['answer']}}}, defaults=self.defaults)
        with self.app(spec, self.state, Adapter()) as app:
            invocation = app.producer('perform shared file task', request_id='shared')
            try:
                self.assertEqual(invocation.run.wait(55), 'ok')
            except Exception as exc:
                rows = app.store.run_rows(invocation.run.run_id)
                facts = [{'agent': row['agent'], 'state': row['state'], 'result': row['result'],
                          'diagnostics': app.store.diagnostics(row['invocation_id'])} for row in rows]
                self.fail(repr((exc, facts, observations)))
            rows = app.store.run_rows(invocation.run.run_id)
            consumer = next(row for row in rows if row['agent'] == 'consumer')
            self.assertEqual(app.store.artifacts(consumer['invocation_id'])['answer'], 'SNAPSHOT')
        self.assertEqual(value(observations['read']), 'SNAPSHOT')
        self.assertEqual(observations['input'], 'SNAPSHOT')
        self.assertTrue(observations['denied'].get('isError'))
        self.assertFalse(observations['write'].get('isError', False))
        self.assertFalse(observations['publish'].get('isError', False))
        self.assertEqual(outside.read_text(), 'outside')

    def test_independent_states_serialize_workspace_owners(self):
        entered, release, second_entered = threading.Event(), threading.Event(), threading.Event()
        class Adapter:
            def execute(inner, request, context):
                if request.input == 'first':
                    entered.set()
                    if not release.wait(20):
                        raise RuntimeError('test release was not received')
                    self.assertFalse(call(context, 'file_write', path='data.txt', content='FIRST').get('isError', False))
                else:
                    second_entered.set()
                    self.assertEqual(value(call(context, 'file_read', path='data.txt')), 'FIRST')
                    self.assertFalse(call(context, 'file_write', path='data.txt', content='SECOND').get('isError', False))
                return RuntimeResult('ok', 'session:' + request.invocation_id)
        spec = self.persistent_spec()
        first_app, second_app = self.app(spec, self.state, Adapter()), self.app(spec, self.other, Adapter())
        try:
            first = first_app.worker('first', request_id='one')
            self.assertTrue(entered.wait(25))
            second = second_app.worker('second', request_id='two')
            self.assertFalse(second_entered.wait(.5))
            release.set()
            self.assertEqual(first.run.wait(55), 'ok')
            self.assertEqual(second.run.wait(55), 'ok')
            self.assertTrue(second_entered.is_set())
            self.assertNotEqual(first.run.run_id, second.run.run_id)
            self.assertEqual((self.root / 'data.txt').read_text(), 'SECOND')
        finally:
            release.set()
            first_app.close()
            second_app.close()

    def test_dynamic_child_workspace_conflict_before_intent(self):
        replies, entered = [], []
        class Adapter:
            def execute(inner, request, context):
                entered.append(request.agent)
                if request.agent == 'parent':
                    for operation in ('agent_call', 'agent_send'):
                        replies.append(call(context, operation, agent='child', input='task',
                                            request_id=operation))
                return RuntimeResult('ok', 'session:' + request.invocation_id)
        workspace = {'mode': 'persistent', 'path': str(self.root)}
        spec = ApplicationSpec({'parent': {'workspace': workspace},
            'child': {'workspace': workspace, 'access': {'invoke': ['parent'], 'send': ['parent']}}},
            defaults=self.defaults)
        with self.app(spec, self.state, Adapter()) as app:
            parent = app.parent('task', request_id='parent')
            self.assertEqual(parent.run.wait(55), 'ok')
            rows = app.store.run_rows(parent.run.run_id)
            self.assertEqual([row['agent'] for row in rows], ['parent'])
            for operation in ('agent_call', 'agent_send'):
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('call-admit:' + parent.invocation_id + ':' + operation)
        self.assertEqual(entered, ['parent'])
        self.assertEqual(len(replies), 2)
        for reply in replies:
            self.assertTrue(reply.get('isError'), reply)
            self.assertIn('agent_workspace_ancestor_conflict', json.dumps(reply))

    def test_cancelled_unknown_owner_survives_reopen_and_blocks_foreign(self):
        entered, release, foreign_entered = threading.Event(), threading.Event(), threading.Event()
        class Adapter:
            def execute(inner, request, context):
                if request.input == 'owner':
                    entered.set()
                    if not release.wait(20):
                        raise RuntimeError('owner test gate timed out')
                else:
                    foreign_entered.set()
                return RuntimeResult('ok', 'session:' + request.invocation_id)
        spec = self.persistent_spec()
        app = self.app(spec, self.state, Adapter())
        reopened = foreign = None
        try:
            owner = app.worker('owner', request_id='owner')
            self.assertTrue(entered.wait(25))
            effect_id = 'runtime:' + owner.invocation_id
            effect = app.runtime.kernel.get_effect(effect_id)
            self.assertEqual(effect.state, 'performing')
            original_deadline = app.store.get(owner.invocation_id)['deadline']
            original_identity = {key: getattr(effect, key) for key in
                                 ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')}
            owner.cancel()
            end = time.monotonic() + 15
            while time.monotonic() < end:
                effect = app.runtime.kernel.get_effect(effect_id)
                if effect.state == 'indeterminate':
                    break
                time.sleep(.05)
            self.assertEqual(effect.state, 'indeterminate')
            release.set()
            app.close(timeout=15)
            app = None
            reopened = self.app(spec, self.state, Adapter())
            self.assertEqual(reopened.runtime.kernel.get_effect(effect_id).state, 'indeterminate')
            pending = reopened.workspace_ownership.pending_own()
            owner_records = [item for item in pending if item['identity']['invocation_id'] == owner.invocation_id]
            self.assertEqual(len(owner_records), 1, pending)
            self.assertEqual(owner_records[0]['identity']['deadline'], original_deadline)
            for key, expected in original_identity.items():
                self.assertEqual(owner_records[0]['identity'][key], expected)
            self.assertGreater(original_deadline, time.time())
            foreign = self.app(spec, self.other, Adapter())
            other = foreign.worker('foreign', request_id='foreign')
            self.assertFalse(foreign_entered.wait(1))
            self.assertEqual(reopened.runtime.kernel.get_effect(effect_id).state, 'indeterminate')
            self.assertGreater(original_deadline, time.time())
            self.assertTrue(any(item['identity']['invocation_id'] == owner.invocation_id
                                for item in reopened.workspace_ownership.pending_own()))
            with self.assertRaises(KeyError):
                foreign.runtime.kernel.get_effect('runtime:' + other.invocation_id)
            other.cancel()
        finally:
            release.set()
            for instance in (foreign, reopened, app):
                if instance is not None:
                    instance.close(timeout=15)
        self.assertFalse(foreign_entered.is_set())

    def test_nonprivate_workspace_denied_without_host_grants(self):
        entered = []
        class Adapter:
            def execute(inner, request, context):
                entered.append(True)
                return RuntimeResult('unexpected', 'session')
        with AgentApp(self.persistent_spec(), state_dir=self.state, adapter=Adapter()) as app:
            with self.assertRaises(UnsupportedAgentConfiguration):
                app.worker('x', request_id='denied')
        self.assertEqual(entered, [])
        with self.assertRaises(ValueError):
            AgentApp(self.persistent_spec(), state_dir=self.state, adapter=Adapter(),
                     workspace_roots=[self.base], workspace_registry=self.registry)


if __name__ == '__main__':
    unittest.main()
