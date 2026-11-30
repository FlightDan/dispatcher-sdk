"""Service session key admission and replay binding across input and host keys."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceError, ServiceRegistry
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class ServiceSessionKeyConflictTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = AgentStore(Path(self.temp.name) / 'state.sqlite')
        self.registry = ServiceRegistry(self.store)
        self.store.services = self.registry
        self.config = agent_defaults()
        self.config['lifetime'] = 'service'
        self.config['session'] = {'mode': 'keyed', 'key': 'thread'}

    def accept(self, request_id, payload, key=None):
        return self.store.accept(request_id, 'worker', 'v1', self.config,
                                 payload, 'prompt', session_key=key)

    def metadata(self, row):
        with self.store.transaction() as db:
            return self.registry.metadata(db, row['invocation_id'])

    def test_conflicting_keys_rejected_without_admission(self):
        with self.assertRaisesRegex(AgentConflictError, 'session key conflicts'):
            self.accept('conflict', {'thread': 'input'}, 'host')
        self.assertIsNone(self.store.by_request('conflict'))
        good = self.accept('conflict', {'thread': 'input'}, 'input')
        self.assertEqual(self.metadata(good)['session_key'], 'input')

    def test_matching_input_and_explicit_only_and_input_only(self):
        matching = self.accept('matching', {'thread': 'same'}, 'same')
        input_only = self.accept('input', {'thread': 'same'})
        explicit_only = self.accept('explicit', {'task': 'work'}, 'same')
        other = self.accept('other', {'thread': 'different'})
        scopes = [self.metadata(row)['session_scope_id']
                  for row in (matching, input_only, explicit_only, other)]
        self.assertEqual(scopes[0], scopes[1])
        self.assertEqual(scopes[1], scopes[2])
        self.assertNotEqual(scopes[2], scopes[3])
        with self.assertRaises(ServiceError):
            self.accept('missing', {'task': 'work'})
        self.assertIsNone(self.store.by_request('missing'))

    def test_stable_replay_and_changed_session_rejected(self):
        original = self.accept('stable', {'thread': 'same'}, 'same')
        replay = self.accept('stable', {'thread': 'same'}, 'same')
        self.assertEqual(replay['invocation_id'], original['invocation_id'])
        self.assertEqual(self.metadata(replay), self.metadata(original))
        with self.assertRaises(AgentConflictError):
            self.accept('stable', {'thread': 'same'}, 'other')

    def test_legacy_conflicting_request_replays_original_binding(self):
        # Emulate only historical admission; all subsequent replay uses current code.
        current = ServiceRegistry._session_key
        def legacy(row, key, **kwargs):
            return current(row, key, validate_input_conflict=False)
        with patch.object(ServiceRegistry, '_session_key', staticmethod(legacy)):
            original = self.accept('legacy', {'thread': 'input'}, 'host')
        replay = self.accept('legacy', {'thread': 'input'}, 'host')
        self.assertEqual(replay['invocation_id'], original['invocation_id'])
        self.assertEqual(self.metadata(replay)['session_key'], 'host')
        with self.assertRaises(AgentConflictError):
            self.accept('legacy', {'thread': 'input'}, 'input')


class ServiceSessionKeyPublicTests(unittest.TestCase):
    def test_public_invoke_rejects_conflict_and_preserves_stable_replay(self):
        import socket
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult

        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(f'loopback denied: {exc}')

        class Adapter:
            def __init__(self):
                self.calls = []

            def capabilities(self):
                return {'resume': True}

            def execute(self, request, context):
                self.calls.append(request.invocation_id)
                session = request.session_id or 'synthetic:' + request.invocation_id
                context.bind_session(session)
                context.charge_turn()
                return RuntimeResult('done', session)

        spec = ApplicationSpec({'worker': {
            'lifetime': 'service', 'trigger': {'mode': 'message'},
            'session': {'mode': 'keyed', 'key': 'thread'},
        }}, defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
        adapter = Adapter()
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec, state_dir=directory, adapter=adapter) as app:
            with self.assertRaisesRegex(AgentConflictError, 'session key conflicts'):
                app.invoke('worker', {'thread': 'input'}, request_id='conflict', session_key='host')
            self.assertIsNone(app.store.by_request('conflict'))
            first = app.invoke('worker', {'thread': 'same'}, request_id='stable', session_key='same')
            self.assertEqual(first.run.wait(30), 'done')
            replay = app.invoke('worker', {'thread': 'same'}, request_id='stable', session_key='same')
            self.assertEqual(replay.invocation_id, first.invocation_id)
            self.assertEqual(replay.run.run_id, first.run.run_id)
            with self.assertRaises(AgentConflictError):
                app.invoke('worker', {'thread': 'same'}, request_id='stable', session_key='different')
            self.assertEqual(adapter.calls, [first.invocation_id])
