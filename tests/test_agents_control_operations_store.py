import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.agents.control_operations import ControlOperations
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceError, ServiceRegistry
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.contracts import EffectRecord


class ControlStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = AgentStore(Path(self.temp.name) / 'agent.sqlite')
        self.services = ServiceRegistry(self.store)
        self.root_config = agent_defaults()
        self.child_config = agent_defaults()
        self.child_config['access']['cancel'] = ['parent']
        self.service_config = agent_defaults()
        self.service_config['lifetime'] = 'service'
        self.service_config['access']['resume'] = ['parent']
        plan = {'roles': {'service': {'config': self.service_config}}}
        self.root = self.store.accept('root', 'parent', 'v', self.root_config, {}, 'prompt', plan=plan)
        self.store.stage(self.root['invocation_id'], {'execution_id': 'exec'}, 0)
        self.root = self.store.get(self.root['invocation_id'])
        self.child = self.store.node(self.root, key='child', agent='child', config=self.child_config,
            input={}, prompt='p', bindings=[], parent_invocation_id=self.root['invocation_id'], depth=1)
        self.effect = None
        self.execution = SimpleNamespace(state='running', attempt=1, fence=1,
            lease=SimpleNamespace(lease_id='lease', expires_at=time.time() + 60))
        self.kernel = SimpleNamespace(get_effect=lambda _: self.effect, get=lambda _: self.execution)
        self.controls = ControlOperations(self.store, self.services, self.kernel)
        self.origin = {'identity': {'effect_id': 'effect', 'execution_id': 'exec', 'lease_id': 'lease', 'attempt': 1, 'fence': 1},
            'budget_envelope': BudgetEnvelope((), sample_clock()).derive(source='execution', origin_id='exec', timeout_seconds=60).to_dict()}

    def request(self, operation='cancel', target=None):
        return self.controls.request(self.root['invocation_id'], 'request', operation,
            target or self.child['invocation_id'], self.origin, current_config=self.service_config)

    def commit(self, operation='cancel', target=None, **changes):
        now = time.time()
        fields = dict(effect_id='effect', execution_id='exec', name='agent.control.admission',
            request={'operation': operation, 'target': target or self.child['invocation_id'], 'request_id': 'request'},
            state='committed', lease_id='lease', claim_id='claim', attempt=1, fence=1,
            prepared_at=now-1, response={'status': 'requested'}, committed_at=now,
            indeterminate_at=None, recovery_id=None, recovery_decision=None, resolved_at=None, revision=2)
        fields.update(changes)
        self.effect = EffectRecord(**fields)

    def project(self):
        return self.controls.project(self.root['invocation_id'], 'request', current_config=self.service_config)

    def test_only_original_committed_effect_projects_descendant_cancel(self):
        self.request()
        self.assertFalse(self.store.get(self.child['invocation_id'])['cancel_requested'])
        self.assertEqual(self.project(), 'unknown')
        self.commit(name='agent.runtime')
        self.assertEqual(self.project(), 'unknown')
        self.commit()
        self.execution.fence = 2
        self.assertEqual(self.project(), 'unknown')
        self.execution.fence = 1
        self.assertEqual(self.project(), 'applied')
        self.assertTrue(self.store.get(self.child['invocation_id'])['cancel_requested'])
        self.assertEqual(self.project(), 'applied')

    def test_self_and_unauthorized_role_are_refused(self):
        with self.assertRaises(PermissionError):
            self.request(target=self.root['invocation_id'])
        denied = dict(self.child_config)
        denied['access'] = dict(denied['access'], cancel=[])
        other = self.store.node(self.root, key='denied', agent='child', config=denied,
            input={}, prompt='p', bindings=[], parent_invocation_id=self.root['invocation_id'], depth=1)
        with self.assertRaises(PermissionError):
            self.request(target=other['invocation_id'])

    def test_running_expired_lease_refused_succeeded_execution_allowed(self):
        self.request()
        self.commit()
        self.execution.lease.expires_at = time.time() - 1
        self.assertEqual(self.project(), 'unknown')
        self.assertFalse(self.store.get(self.child['invocation_id'])['cancel_requested'])
        self.execution.state = 'succeeded'
        self.execution.lease = None
        self.assertEqual(self.project(), 'applied')

    def test_cancel_and_intent_are_atomic_and_replayable(self):
        self.request()
        self.commit()
        original_cancel = self.store.cancel
        def fail_after_update(invocation_id, *, db=None):
            original_cancel(invocation_id, db=db)
            raise RuntimeError('injected before commit')
        with patch.object(self.store, 'cancel', side_effect=fail_after_update):
            with self.assertRaisesRegex(RuntimeError, 'injected before commit'):
                self.project()
        self.assertFalse(self.store.get(self.child['invocation_id'])['cancel_requested'])
        self.assertEqual(self.controls.pending()[0]['request_id'], 'request')
        self.assertEqual(self.project(), 'applied')
        self.assertTrue(self.store.get(self.child['invocation_id'])['cancel_requested'])
        self.assertEqual(self.controls.pending(), [])
        self.assertEqual(self.project(), 'applied')

    def test_pending_pages_skip_previous_unknown_intent(self):
        self.request()
        self.controls.request(self.root['invocation_id'], 'request-2', 'cancel',
                              self.child['invocation_id'], self.origin)
        first = self.controls.pending(limit=1)
        second = self.controls.pending(after=(first[0]['caller_invocation_id'], first[0]['request_id']), limit=1)
        self.assertEqual([first[0]['request_id'], second[0]['request_id']], ['request', 'request-2'])
        self.assertEqual(second[0]['target'], self.child['invocation_id'])

    def test_replay_conflict_and_uncommitted_or_recovered_effect(self):
        self.request()
        with self.assertRaises(AgentConflictError):
            self.request('resume', 'service')
        self.commit(state='prepared', claim_id=None, response=None, committed_at=None)
        self.assertEqual(self.project(), 'requested')
        self.commit(recovery_id='recovery', recovery_decision='applied', resolved_at=time.time(),
                    indeterminate_at=time.time() - .5)
        self.assertEqual(self.project(), 'unknown')
        self.assertFalse(self.store.get(self.child['invocation_id'])['cancel_requested'])

    def test_replay_checkpoint_keeps_original_envelope_and_conflicting_constraints_fail(self):
        self.request()
        envelope = BudgetEnvelope.from_dict(self.origin['budget_envelope'])
        later = {'identity': self.origin['identity'], 'budget_envelope': envelope.recheckpoint().to_dict()}
        self.assertEqual(self.controls.request(self.root['invocation_id'], 'request', 'cancel',
            self.child['invocation_id'], later), {'status': 'requested'})
        with self.store.transaction() as db:
            saved = json.loads(db.execute('SELECT content FROM agent_control_intents WHERE caller=? AND request_id=?',
                (self.root['invocation_id'], 'request')).fetchone()[0])
        self.assertEqual(saved['origin']['budget_envelope'], self.origin['budget_envelope'])
        changed = {'identity': self.origin['identity'], 'budget_envelope': envelope.derive(
            source='execution', origin_id='additional', timeout_seconds=20).to_dict()}
        with self.assertRaises(AgentConflictError):
            self.controls.request(self.root['invocation_id'], 'request', 'cancel',
                                  self.child['invocation_id'], changed)

    def test_resume_requires_current_and_frozen_permissions(self):
        self.services.stop('service', 'drain')
        self.request('resume', 'service')
        self.commit('resume', 'service')
        changed = dict(self.service_config)
        changed['access'] = dict(changed['access'], resume=[])
        self.assertEqual(self.controls.project(self.root['invocation_id'], 'request', current_config=changed), 'unknown')
        self.assertFalse(self.services.service_status('service')['accepting'])
        self.assertEqual(self.project(), 'applied')
        self.assertTrue(self.services.service_status('service')['accepting'])

    def test_resume_generation_cannot_override_later_stop(self):
        self.services.stop('service', 'drain')
        self.request('resume', 'service')
        self.commit('resume', 'service')
        self.services.stop('service', 'drain')
        self.assertEqual(self.project(), 'superseded')
        self.assertFalse(self.services.service_status('service')['accepting'])

    def test_v2_migration_retains_service_data(self):
        config = agent_defaults()
        config['lifetime'] = 'service'
        config['session']['mode'] = 'keyed'
        config['mailbox']['capacity'] = 2
        self.store.services = self.services
        first = self.store.accept('service-first', 'service', 'v1', config, {}, 'prompt', session_key='key')
        queued = self.store.accept('service-next', 'service', 'v1', config, {}, 'prompt', session_key='key')
        self.assertTrue(self.services.claim(first))
        self.services.bind_native(first['invocation_id'], 'native-session')
        self.services.stop('service', 'drain')
        before = self.services.service_status('service')
        pending = self.services.pending('service')
        with self.store.transaction() as db:
            db.execute('DROP INDEX agent_service_keyed_generation')
            db.execute('DROP INDEX agent_service_instance_keyed_generation')
            db.execute('DROP INDEX agent_service_instance_sequence')
            db.execute('ALTER TABLE agent_service_sessions DROP COLUMN instance_id')
            db.execute('ALTER TABLE agent_service_messages DROP COLUMN instance_sequence')
            db.execute('DROP TABLE agent_service_instances')
            db.execute("CREATE UNIQUE INDEX agent_service_keyed_generation ON agent_service_sessions(service_id,session_key,config_epoch) WHERE session_mode!='new'")
            db.execute('ALTER TABLE agent_services DROP COLUMN control_generation')
            db.execute('UPDATE agent_service_schema SET version=2')
        with self.assertRaisesRegex(ServiceError, 'explicit upgrade required'):
            ServiceRegistry(self.store)
        ServiceRegistry.upgrade_v2(self.store)
        after = ServiceRegistry(self.store).service_status('service')
        self.assertEqual(after['service_id'], before['service_id'])
        self.assertFalse(after['accepting'])
        self.assertEqual(after['control_generation'], 0)
        self.assertEqual(after['config_epoch'], before['config_epoch'])
        self.assertEqual(after['sessions'], before['sessions'])
        self.assertEqual(ServiceRegistry(self.store).pending('service'), pending)
        self.assertEqual(queued['service']['session_scope_id'], first['service']['session_scope_id'])


if __name__ == '__main__':
    unittest.main()
