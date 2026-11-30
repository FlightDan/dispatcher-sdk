import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceError, ServiceRegistry
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class ServiceInstanceStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'agent.sqlite'
        self.store = AgentStore(self.path)
        self.registry = ServiceRegistry(self.store)
        self.store.services = self.registry

    def config(self, mode='fixed', policy='queue'):
        cfg = agent_defaults()
        cfg['lifetime'] = 'service'
        cfg['session']['mode'] = 'keyed'
        cfg['instance'] = {'mode': mode, 'key': 'tenant' if mode == 'keyed' else None}
        cfg['mailbox'] = {'policy': policy, 'capacity': 10}
        return cfg

    def add(self, request, session, *, cfg=None, payload=None, version='A'):
        return self.store.accept(request, 'worker', version, cfg or self.config(),
                                 payload if payload is not None else {}, 'prompt', session_key=session)

    def meta(self, row):
        with self.store.transaction() as db:
            return self.registry.metadata(db, row['invocation_id'])

    def test_fixed_fifo_and_quarantine_across_sessions(self):
        a, b, c = self.add('a', 'a'), self.add('b', 'b'), self.add('c', 'c')
        self.assertEqual(self.meta(a)['instance_id'], self.meta(b)['instance_id'])
        self.assertNotEqual(self.meta(a)['session_scope_id'], self.meta(b)['session_scope_id'])
        self.assertFalse(self.registry.claim(b))
        self.assertTrue(self.registry.claim(a))
        self.registry.bind_native(a['invocation_id'], 'native-a')
        self.assertFalse(self.registry.claim(b))
        self.registry.settle(a['invocation_id'], False)
        self.registry = ServiceRegistry(AgentStore(self.path))
        self.assertFalse(self.registry.claim(b))
        self.assertTrue(self.meta(b)['instance_quarantined'])
        self.registry.settle(a['invocation_id'], True)
        self.assertFalse(self.registry.claim(c))
        self.assertTrue(self.registry.claim(b))
        self.assertIsNone(self.meta(b)['native_session_id'])

    def test_keyed_independence_and_atomic_invalid_input(self):
        cfg = self.config('keyed')
        a = self.add('a', 'same', cfg=cfg, payload={'tenant': 'one'})
        b = self.add('b', 'same', cfg=cfg, payload={'tenant': 'two'})
        self.assertNotEqual(self.meta(a)['instance_id'], self.meta(b)['instance_id'])
        self.assertTrue(self.registry.claim(a))
        self.registry.settle(a['invocation_id'], False)
        self.assertTrue(self.registry.claim(b))
        with self.assertRaises(ServiceError):
            self.add('bad', 's', cfg=cfg, payload={})
        self.assertIsNone(self.store.by_request('bad'))

    def test_replay_epochs_reopen_and_session_cancellation_isolation(self):
        first = self.add('first', 'one')
        self.assertTrue(self.registry.claim(first))
        pending = self.add('pending', 'two')
        replacement = self.add('replacement', 'two', cfg=self.config(policy='cancel_and_replace'))
        self.assertFalse(self.store.get(first['invocation_id'])['cancel_requested'])
        self.assertEqual(self.meta(pending)['state'], 'cancelled')
        b = self.add('b', 'one', version='B')
        again = self.add('again', 'one', version='A')
        self.assertEqual([self.meta(x)['config_epoch'] for x in (first, b, again)], [1, 2, 3])
        self.assertEqual(len({self.meta(x)['instance_id'] for x in (first, b, again)}), 3)
        reopened = AgentStore(self.path)
        reopened.services = ServiceRegistry(reopened)
        replay = reopened.accept('first', 'worker', 'A', self.config(), {}, 'prompt', session_key='one')
        self.assertEqual(replay['invocation_id'], first['invocation_id'])
        with self.assertRaises(AgentConflictError):
            reopened.accept('first', 'worker', 'A', self.config(), {}, 'prompt', session_key='other')
        self.assertFalse(self.registry.claim(replacement))

    def test_expiry_behind_owner_and_global_stop(self):
        owner = self.add('owner', 'one')
        self.assertTrue(self.registry.claim(owner))
        waiter = self.add('waiter', 'two')
        with self.store.transaction() as db:
            db.execute('UPDATE agent_requests SET deadline=0 WHERE invocation_id=?', (waiter['invocation_id'],))
        self.assertFalse(self.registry.claim(waiter))
        self.assertEqual(self.meta(waiter)['state'], 'cancelled')
        other = self.add('other', 'x', cfg=self.config('keyed'), payload={'tenant':'other'})
        self.registry.stop('worker', 'cancel')
        self.assertTrue(self.store.get(owner['invocation_id'])['cancel_requested'])
        self.assertEqual(self.meta(other)['state'], 'cancelled')

    def test_explicit_schema3_upgrade_preserves_live_data(self):
        path = Path(self.tmp.name) / 'legacy.sqlite'
        old = AgentStore(path)
        with old.transaction() as db:
            db.execute('CREATE TABLE agent_service_schema(version INTEGER NOT NULL)')
            db.execute('INSERT INTO agent_service_schema VALUES(3)')
            db.execute('CREATE TABLE agent_services(agent TEXT PRIMARY KEY,service_id TEXT UNIQUE NOT NULL,accepting INTEGER NOT NULL,current_config_version TEXT,config_epoch INTEGER NOT NULL DEFAULT 0,control_generation INTEGER NOT NULL DEFAULT 0)')
            db.execute('CREATE TABLE agent_service_sessions(session_scope_id TEXT PRIMARY KEY,service_id TEXT NOT NULL,session_key TEXT,config_version TEXT NOT NULL,config_epoch INTEGER NOT NULL,session_mode TEXT NOT NULL,native_session_id TEXT,owner TEXT,quarantined INTEGER NOT NULL DEFAULT 0)')
            db.execute("CREATE UNIQUE INDEX agent_service_keyed_generation ON agent_service_sessions(service_id,session_key,config_epoch) WHERE session_mode != 'new'")
            db.execute('CREATE TABLE agent_service_messages(invocation_id TEXT PRIMARY KEY,session_scope_id TEXT NOT NULL,sequence INTEGER NOT NULL,state TEXT NOT NULL,UNIQUE(session_scope_id,sequence))')
            db.execute("INSERT INTO agent_services VALUES('worker','service',0,'A',9,12)")
            db.execute("INSERT INTO agent_service_sessions VALUES('session','service','key','A',9,'keyed','native','owner',1)")
            db.execute("INSERT INTO agent_service_messages VALUES('owner','session',1,'active')")
        with self.assertRaisesRegex(ServiceError, 'explicit upgrade required'):
            ServiceRegistry(old)
        with old.transaction() as db:
            self.assertEqual(db.execute('SELECT version FROM agent_service_schema').fetchone()[0], 3)
        ServiceRegistry.upgrade_v3(old)
        registry = ServiceRegistry(old)
        status = registry.service_status('worker')
        self.assertEqual((status['service_id'], status['accepting'], status['config_epoch'], status['control_generation']), ('service', False, 9, 12))
        with old.transaction() as db:
            meta = registry.metadata(db, 'owner')
        self.assertEqual((meta['session_scope_id'], meta['native_session_id'], meta['owner'], meta['quarantined'], meta['instance_id']), ('session', 'native', 'owner', 1, None))
        self.assertEqual(registry.pending('worker'), [{'invocation_id': 'owner', 'state': 'active'}])

    def test_dual_owner_required_for_active_operations(self):
        row = self.add('owner', 'one')
        self.assertTrue(self.registry.claim(row))
        with self.store.transaction() as db:
            db.execute('UPDATE agent_service_instances SET owner=? WHERE instance_id=?', ('other', self.meta_instance_id(db, row)))
        self.assertFalse(self.registry.claim(row))
        with self.assertRaises(ServiceError):
            self.registry.bind_native(row['invocation_id'], 'native')
        with self.assertRaises(ServiceError):
            self.registry.settle(row['invocation_id'], True)

    @staticmethod
    def meta_instance_id(db, row):
        return ServiceRegistry.metadata(db, row['invocation_id'])['instance_id']

    def test_schema2_upgrade_is_atomic_and_chains_to_four(self):
        old = AgentStore(Path(self.tmp.name) / 'v2.sqlite')
        with old.transaction() as db:
            db.execute('CREATE TABLE agent_service_schema(version INTEGER NOT NULL)')
            db.execute('INSERT INTO agent_service_schema VALUES(2)')
            db.execute('CREATE TABLE agent_services(agent TEXT PRIMARY KEY,service_id TEXT UNIQUE NOT NULL,accepting INTEGER NOT NULL,current_config_version TEXT,config_epoch INTEGER NOT NULL DEFAULT 0)')
            db.execute('CREATE TABLE agent_service_sessions(session_scope_id TEXT PRIMARY KEY,service_id TEXT NOT NULL,session_key TEXT,config_version TEXT NOT NULL,config_epoch INTEGER NOT NULL,session_mode TEXT NOT NULL,native_session_id TEXT,owner TEXT,quarantined INTEGER NOT NULL DEFAULT 0)')
            db.execute("CREATE UNIQUE INDEX agent_service_keyed_generation ON agent_service_sessions(service_id,session_key,config_epoch) WHERE session_mode != 'new'")
            db.execute('CREATE TABLE agent_service_messages(invocation_id TEXT PRIMARY KEY,session_scope_id TEXT NOT NULL,sequence INTEGER NOT NULL,state TEXT NOT NULL,UNIQUE(session_scope_id,sequence))')
            db.execute("INSERT INTO agent_services VALUES('worker','service',0,'A',3)")
        with self.assertRaises(ServiceError):
            ServiceRegistry(old)
        ServiceRegistry.upgrade_v2(old)
        status = ServiceRegistry(old).service_status('worker')
        self.assertEqual((status['service_id'], status['accepting'], status['config_epoch'], status['control_generation']), ('service', False, 3, 0))
        with old.transaction() as db:
            self.assertEqual(db.execute('SELECT version FROM agent_service_schema').fetchone()[0], 4)

    def test_malformed_legacy_upgrade_rolls_back(self):
        path = Path(self.tmp.name) / 'malformed.sqlite'
        old = AgentStore(path)
        with old.transaction() as db:
            db.execute('CREATE TABLE agent_service_schema(version INTEGER NOT NULL)')
            db.execute('INSERT INTO agent_service_schema VALUES(3)')
            db.execute('CREATE TABLE agent_services(agent TEXT PRIMARY KEY,service_id TEXT,accepting INTEGER,current_config_version TEXT,config_epoch INTEGER,control_generation INTEGER)')
            db.execute('CREATE TABLE agent_service_sessions(session_scope_id TEXT)')
        with self.assertRaises(ServiceError):
            ServiceRegistry.upgrade_v3(old)
        with old.transaction() as db:
            self.assertEqual(db.execute('SELECT version FROM agent_service_schema').fetchone()[0], 3)
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='agent_service_instances'").fetchone())


if __name__ == '__main__':
    unittest.main()
