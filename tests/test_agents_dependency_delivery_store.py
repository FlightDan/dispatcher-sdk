import contextlib
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents._host_lock import acquire_host_lock
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore
from dispatcher_sdk.agents import dependency_delivery as delivery


def snapshot(path):
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        return list(db.iterdump())


def create_root(db, run_id, root):
    db.execute('''INSERT INTO agent_requests(request_id,invocation_id,run_id,content,agent,
        config_version,config,input,prompt,created,deadline,state)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
        ('request-' + run_id, root, run_id, '{}', 'agent', 'v', '{}', '{}', '', 1, 10, 'accepted'))
    db.execute('INSERT INTO agent_node_meta VALUES (?,?,NULL,?,0,0,?)', (root, root, run_id, 'root'))


def frozen_plan(**extras):
    return {'root': 'agent', 'agents': {'agent': {'config': {'inputs': {}, 'dependencies': [], 'budget': {'seconds': 60}}, 'prompt': ''}}, **extras}


def create_plan(db, run_id, root, *, closed=0):
    create_root(db, run_id, root)
    db.execute('INSERT INTO agent_plans VALUES (?,?,?,?)', (run_id, root, delivery.encode(frozen_plan()), closed))


class DependencyDeliveryStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.path = self.directory / 'control.sqlite3'
        self.store = AgentStore(self.path)
        self.now = 100.0
        clock = patch.object(delivery, '_monotonic_time', side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def claim(self, db, *args, **kwargs):
        return delivery.claim_delivery(db, *args, expected_epoch=self.epoch, **kwargs)

    def consume(self, db, *args, **kwargs):
        return delivery.consume_delivery(db, *args, expected_epoch=self.epoch, **kwargs)

    def ack(self, db, *args, **kwargs):
        return delivery.acknowledge_delivery(db, *args, expected_epoch=self.epoch, **kwargs)

    def test_explicit_upgrade_preserves_facts_and_readonly_preflight(self):
        with self.store.transaction() as db:
            db.execute("INSERT INTO agent_configs VALUES ('version','{}',1)")
        before = snapshot(self.path)
        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'explicit upgrade'):
            delivery.preflight_dependency_store(self.path)
        self.assertEqual(before, snapshot(self.path))
        self.assertEqual(delivery.upgrade_dependency_store(self.directory, from_version=1), {'from_version': 1, 'version': 1})
        delivery.preflight_dependency_store(self.path)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT * FROM agent_configs').fetchall(), [('version', '{}', 1.0)])
            self.assertEqual(db.execute('SELECT * FROM agent_dependency_events').fetchall(), [])

    def test_new_schema_and_durable_replay_conflict_scoped_fencing(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            self.assertTrue(delivery.put_event(db, 'event', {'round': 1, 'run': 'r'}))
            self.assertFalse(delivery.put_event(db, 'event', {'run': 'r', 'round': 1}))
            with self.assertRaises(AgentConflictError):
                delivery.put_event(db, 'event', {'round': 2, 'run': 'r'})
            self.assertTrue(delivery.receive_event(db, 'event', 'plan-a', {'run': 'r', 'round': 1}))
            self.assertFalse(delivery.receive_event(db, 'event', 'plan-a', {'run': 'r', 'round': 1}))
            self.assertTrue(delivery.receive_event(db, 'event', 'plan-b', {'run': 'r', 'round': 1}))
            delivery.seal_targets(db, 'event', ['plan-a', 'plan-b'])
            first = self.claim(db, 'event', 'plan-a', 'old', lease_seconds=1)
            self.now = 101.0
            second = self.claim(db, 'event', 'plan-a', 'new', lease_seconds=3)
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.consume(db, 'event', 'plan-a', 'old', first, {})
            self.consume(db, 'event', 'plan-a', 'new', second, {'state': 'done'})
        delivery.preflight_dependency_store(self.path)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT scope,generation,consumed,outcome FROM agent_dependency_receipts ORDER BY scope').fetchall(),
                             [('plan-a', 2, 1, '{"state":"done"}'), ('plan-b', 0, 0, None)])

    def test_busy_host_and_rollback_after_partial_upgrade(self):
        before = snapshot(self.path)
        lock = acquire_host_lock(self.directory)
        try:
            with self.assertRaises(RuntimeError):
                delivery.upgrade_dependency_store(self.directory, from_version=1)
        finally:
            os.close(lock)
        self.assertEqual(before, snapshot(self.path))
        original = delivery.initialize_dependency_store
        def interrupted(db):
            original(db)
            raise RuntimeError('interruption')
        with patch.object(delivery, 'initialize_dependency_store', side_effect=interrupted):
            with self.assertRaisesRegex(RuntimeError, 'interruption'):
                delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(before, snapshot(self.path))

    def test_redelivery_after_lost_acknowledgement_and_rollback(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            db.execute('CREATE TABLE business_fact(value TEXT)')
            delivery.put_event(db, 'e', {'producer': 'one'})
            delivery.receive_event(db, 'e', 'p', {'producer': 'one'})
            delivery.seal_targets(db, 'e', ['p'])
            generation = self.claim(db, 'e', 'p', 'first', lease_seconds=1)
            self.assertTrue(self.consume(db, 'e', 'p', 'first', generation, {'result': 'ok'}))
            db.execute("INSERT INTO business_fact VALUES ('created')")
        # The first transaction committed, but its acknowledgement was lost.
        self.now = 101.0
        with self.store.transaction() as db:
            newer = self.claim(db, 'e', 'p', 'second', lease_seconds=3)
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.ack(db, 'e', 'p', 'first', generation)
            with self.assertRaises(AgentConflictError):
                delivery.receive_event(db, 'e', 'p', {'producer': 'different'})
            with self.assertRaises(AgentConflictError):
                self.consume(db, 'e', 'p', 'second', newer, {'result': 'different'})
            self.assertFalse(self.consume(db, 'e', 'p', 'second', newer, {'result': 'ok'}))
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.store.transaction() as db:
                self.ack(db, 'e', 'p', 'second', newer)
                raise RuntimeError('rollback')
        self.now = 104.0
        with self.store.transaction() as db:
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.ack(db, 'e', 'p', 'second', newer)
            newest = self.claim(db, 'e', 'p', 'third', lease_seconds=4)
            self.assertFalse(self.consume(db, 'e', 'p', 'third', newest, {'result': 'ok'}))
            self.ack(db, 'e', 'p', 'third', newest)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM business_fact').fetchone()[0], 1)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT generation,consumed,acknowledged FROM agent_dependency_receipts').fetchone(), (3, 1, 1))
            # The ack committed but its caller may have lost the response.
            self.assertEqual(delivery.inspect_receipt(db, 'e', 'p'), {
                'generation': 3, 'owner': None, 'lease_until': None,
                'consumed': True, 'outcome': {'result': 'ok'}, 'acknowledged': True,
                'lease_id': None, 'ack_owner': 'third', 'ack_generation': newest.generation,
                'ack_lease_id': newest.lease_id, 'ack_epoch': newest.epoch})
            self.assertIsNone(delivery.inspect_receipt(db, 'e', 'other'))

    def test_row_factory_schema_validation_and_initialization_transaction(self):
        with contextlib.closing(sqlite3.connect(':memory:')) as db, db:
            db.row_factory = sqlite3.Row
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'begin a transaction'):
                delivery.initialize_dependency_store(db)
            self.assertEqual(db.execute("SELECT count(*) FROM sqlite_master WHERE name LIKE 'agent_dependency_%'").fetchone()[0], 0)
            db.execute('BEGIN')
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery._validate(db)
            db.rollback()
            self.assertEqual(db.execute("SELECT count(*) FROM sqlite_master WHERE name LIKE 'agent_dependency_%'").fetchone()[0], 0)

    def test_upgrade_marks_open_legacy_plan_and_preserves_closed(self):
        with self.store.transaction() as db:
            create_plan(db, 'run', 'root')
            create_plan(db, 'closed', 'closed-root', closed=1)
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(delivery.plan_mode(db, 'run', 'root'), {'mode': 'legacy_scan', 'ended': False})
            self.assertEqual(delivery.plan_mode(db, 'closed', 'closed-root'), {'mode': 'legacy_scan', 'ended': True})
            self.assertEqual(db.execute("SELECT document,closed FROM agent_plans WHERE run_id='run'").fetchone(), (delivery.encode(frozen_plan()), 0))
            self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_events').fetchone()[0], 0)
            delivery.validate_plan_modes(db)

    def test_mixed_plan_modes_creation_close_rollback_and_reopen(self):
        with self.store.transaction() as db:
            create_plan(db, 'old', 'old-root')
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        with self.assertRaisesRegex(RuntimeError, 'abort'):
            with self.store.transaction() as db:
                create_root(db, 'rolled-back', 'rolled-root')
                delivery.create_event_plan(db, 'rolled-back', 'rolled-root', frozen_plan())
                raise RuntimeError('abort')
        with self.store.transaction() as db:
            create_root(db, 'new', 'new-root')
            self.assertTrue(delivery.create_event_plan(db, 'new', 'new-root', frozen_plan()))
            self.assertFalse(delivery.create_event_plan(db, 'new', 'new-root', frozen_plan()))
            with self.assertRaises(delivery.DependencyDeliveryError):
                delivery.create_event_plan(db, 'old', 'old-root', frozen_plan())
            delivery.validate_plan_modes(db)
        with self.assertRaisesRegex(RuntimeError, 'abort'):
            with self.store.transaction() as db:
                delivery.end_marked_plan(db, 'old', 'old-root')
                raise RuntimeError('abort')
        with self.store.transaction() as db:
            self.assertEqual(delivery.plan_mode(db, 'old', 'old-root'), {'mode': 'legacy_scan', 'ended': False})
            self.assertTrue(delivery.end_marked_plan(db, 'old', 'old-root'))
            self.assertFalse(delivery.end_marked_plan(db, 'old', 'old-root'))
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(delivery.plan_mode(db, 'old', 'old-root'), {'mode': 'legacy_scan', 'ended': True})
            self.assertEqual(delivery.plan_mode(db, 'new', 'new-root'), {'mode': 'event', 'ended': False})
            self.assertIsNone(db.execute("SELECT 1 FROM agent_plans WHERE run_id='rolled-back'").fetchone())
            delivery.validate_plan_modes(db)

    def test_upgrade_rejects_inconsistent_legacy_plan_and_rolls_back(self):
        with self.store.transaction() as db:
            db.execute("INSERT INTO agent_plans VALUES ('bad','missing-root','{}',0)")
        before = snapshot(self.path)
        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'root identity'):
            delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(before, snapshot(self.path))

    def test_upgrade_rejects_invalid_json_and_present_wrong_root_role(self):
        for document in ('{broken', '{"root":"wrong"}'):
            with self.subTest(document=document):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / 'control.sqlite3'
                    store = AgentStore(path)
                    with store.transaction() as db:
                        create_plan(db, 'old', 'root')
                        db.execute('UPDATE agent_plans SET document=?', (document,))
                    before = snapshot(path)
                    with self.assertRaises(delivery.DependencyDeliveryError):
                        delivery.upgrade_dependency_store(directory, from_version=1)
                    self.assertEqual(before, snapshot(path))

    def test_upgrade_rejects_missing_root_agents_and_malformed_templates(self):
        invalid = [None, [], {}, {'root': 'agent'}, {'root': 'agent', 'agents': {}},
                   {'root': 'agent', 'agents': {'other': {'config': {}, 'prompt': ''}}},
                   {'root': 'agent', 'agents': {'agent': None}},
                   {'root': 'agent', 'agents': {'agent': {'config': [], 'prompt': ''}}},
                   {'root': 'agent', 'agents': {'agent': {'config': {}, 'prompt': None}}},
                   frozen_plan(roles={'agent': {'config': {}, 'prompt': None}})]
        for document in invalid:
            with self.subTest(document=document):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / 'control.sqlite3'
                    store = AgentStore(path)
                    with store.transaction() as db:
                        create_plan(db, 'old', 'root')
                        db.execute('UPDATE agent_plans SET document=?', (delivery.encode(document),))
                    before = snapshot(path)
                    with self.assertRaises(delivery.DependencyDeliveryError):
                        delivery.upgrade_dependency_store(directory, from_version=1)
                    self.assertEqual(before, snapshot(path))

    def test_upgrade_rejects_bad_root_metadata_and_scheduler_minimum(self):
        bad_configs = [
            {}, {'inputs': [], 'dependencies': [], 'budget': {'seconds': 2}},
            {'inputs': {}, 'dependencies': 'x', 'budget': {'seconds': 2}},
            {'inputs': {}, 'dependencies': [None], 'budget': {'seconds': 2}},
            {'inputs': {}, 'dependencies': [], 'budget': {'seconds': 0}},
            {'inputs': {}, 'dependencies': [], 'budget': {'seconds': True}},
            {'inputs': {}, 'dependencies': [], 'budget': {'seconds': float('inf')}},
        ]
        for config in bad_configs:
            with self.subTest(config=config), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'control.sqlite3'
                store = AgentStore(path)
                with store.transaction() as db:
                    create_plan(db, 'old', 'root')
                    document = frozen_plan()
                    document['agents']['agent']['config'] = config
                    import json
                    db.execute('UPDATE agent_plans SET document=?', (json.dumps(document),))
                before = snapshot(path)
                with self.assertRaises(delivery.DependencyDeliveryError):
                    delivery.upgrade_dependency_store(directory, from_version=1)
                self.assertEqual(before, snapshot(path))
        for statement in ("DELETE FROM agent_node_meta", "UPDATE agent_node_meta SET plan_key='wrong'"):
            with self.subTest(statement=statement), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'control.sqlite3'
                store = AgentStore(path)
                with store.transaction() as db:
                    create_plan(db, 'old', 'root')
                    db.execute(statement)
                before = snapshot(path)
                with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'root metadata'):
                    delivery.upgrade_dependency_store(directory, from_version=1)
                self.assertEqual(before, snapshot(path))

    def test_upgrade_real_agent_app_plan_without_task_epochs(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as planner_directory:
            spec = ApplicationSpec({'agent': {'runtime': {'model': 'test/model'}}})
            app = AgentApp(spec, state_dir=planner_directory, adapter=object())
            try:
                app._prompt_sources = {'agent': 'task'}
                plan = app._plan('agent', 'input')
                self.assertNotIn('task_epochs', plan)
                config = spec.to_dict()['agents']['agent']
                # Construct a legacy sidecar separately: the current AgentApp
                # already initializes dependency schema on its own state.
                legacy = AgentStore(Path(directory) / 'control.sqlite3')
                saved = legacy.accept('req', 'agent', 'v', config, 'input', 'task', plan=plan)
            finally:
                app.close()
            delivery.upgrade_dependency_store(directory, from_version=1)
            with contextlib.closing(sqlite3.connect(Path(directory) / 'control.sqlite3')) as db, db:
                self.assertEqual(delivery.plan_mode(db, saved['run_id'], saved['invocation_id']),
                                 {'mode': 'legacy_scan', 'ended': False})

    def test_closed_plan_does_not_require_live_scheduler_fields(self):
        with self.store.transaction() as db:
            create_plan(db, 'closed', 'root', closed=1)
            db.execute('UPDATE agent_plans SET document=?',
                       (delivery.encode({'root': 'agent', 'agents': {'agent': {'config': {}, 'prompt': ''}}}),))
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(delivery.plan_mode(db, 'closed', 'root'), {'mode': 'legacy_scan', 'ended': True})

    def test_committed_unmarked_plan_cannot_be_claimed_as_new(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            create_plan(db, 'old', 'root')
        before = snapshot(self.path)
        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'no dependency mode'):
            with self.store.transaction() as db:
                delivery.create_event_plan(db, 'old', 'root', frozen_plan())
        self.assertEqual(before, snapshot(self.path))

    def test_event_plan_insert_failure_does_not_leave_unmarked_plan(self):
        class InterruptedConnection:
            def __init__(self, db):
                self.db = db
            @property
            def in_transaction(self):
                return self.db.in_transaction
            def execute(self, sql, *args):
                if sql.startswith('INSERT INTO agent_dependency_plan_modes'):
                    raise RuntimeError('marker failure')
                return self.db.execute(sql, *args)
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            create_root(db, 'new', 'root')
            with self.assertRaisesRegex(RuntimeError, 'marker failure'):
                delivery.create_event_plan(InterruptedConnection(db), 'new', 'root', {})
            self.assertIsNone(db.execute("SELECT 1 FROM agent_plans WHERE run_id='new'").fetchone())
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertIsNone(db.execute("SELECT 1 FROM agent_plans WHERE run_id='new'").fetchone())

    def test_deleted_closed_plan_marker_is_detected(self):
        with self.store.transaction() as db:
            create_plan(db, 'closed', 'root', closed=1)
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'no dependency mode'):
            with self.store.transaction() as db:
                db.execute("DELETE FROM agent_dependency_plan_modes WHERE run_id='closed'")
                delivery.validate_plan_modes(db)

    def test_upgrade_after_marker_write_rolls_back_without_touching_sdk_store(self):
        with self.store.transaction() as db:
            create_plan(db, 'old', 'root')
        sdk_path = self.directory / 'execution.sqlite3'
        with contextlib.closing(sqlite3.connect(sdk_path)) as db, db:
            db.execute('CREATE TABLE sdk_fact(value TEXT)')
            db.execute("INSERT INTO sdk_fact VALUES ('keep')")
        before = snapshot(self.path)
        sdk_before = snapshot(sdk_path)
        with patch.object(delivery, 'validate_plan_modes', side_effect=RuntimeError('marker failure')):
            with self.assertRaisesRegex(RuntimeError, 'marker failure'):
                delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(before, snapshot(self.path))
        self.assertEqual(sdk_before, snapshot(sdk_path))
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(sdk_before, snapshot(sdk_path))

    def test_plan_mode_validation_rejects_missing_and_inconsistent_markers(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            create_plan(db, 'run', 'root')
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'no dependency mode'):
                delivery.validate_plan_modes(db)
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'no dependency mode'):
                delivery.create_event_plan(db, 'run', 'root', frozen_plan())
            db.execute('DELETE FROM agent_plans WHERE run_id=?', ('run',))
            delivery.create_event_plan(db, 'run', 'root', frozen_plan())
        with self.assertRaises(delivery.DependencyDeliveryError):
            with self.store.transaction() as db:
                db.execute("UPDATE agent_dependency_plan_modes SET ended=1 WHERE run_id='run'")
                delivery.validate_plan_modes(db)

    def test_frozen_plan_preserves_upgrade_text_and_rejects_epoch_changes(self):
        old_document = '{ "root":"agent", "agents":{"agent":{"config":{"inputs":{},"dependencies":[],"budget":{"seconds":60}},"prompt":""}}, "task_epochs" : {"worker": {"config_version":"v", "epoch":1}} }'
        with self.store.transaction() as db:
            create_plan(db, 'old', 'old-root')
            db.execute('UPDATE agent_plans SET document=? WHERE run_id=?', (old_document, 'old'))
        delivery.upgrade_dependency_store(self.directory, from_version=1)
        new_document = frozen_plan(task_epochs={'worker': {'config_version': 'v', 'epoch': 1}})
        with self.store.transaction() as db:
            create_root(db, 'new', 'new-root')
            delivery.create_event_plan(db, 'new', 'new-root', new_document)
            self.assertEqual(db.execute("SELECT frozen_document FROM agent_dependency_plan_modes WHERE run_id='old'").fetchone()[0], old_document)
            self.assertEqual(db.execute("SELECT frozen_document FROM agent_dependency_plan_modes WHERE run_id='new'").fetchone()[0], delivery.encode(new_document))
        for run_id in ('old', 'new'):
            with self.subTest(run_id=run_id):
                with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'inconsistent'):
                    with self.store.transaction() as db:
                        changed = frozen_plan(task_epochs={'worker': {'config_version': 'v', 'epoch': 2}})
                        db.execute('UPDATE agent_plans SET document=? WHERE run_id=?', (delivery.encode(changed), run_id))
                        root = 'old-root' if run_id == 'old' else 'new-root'
                        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'inconsistent'):
                            delivery.plan_mode(db, run_id, root)
                        delivery.validate_plan_modes(db)
        # Exercise actual read-only preflight against a committed mismatch too.
        with self.store.transaction() as db:
            db.execute("UPDATE agent_plans SET document=? WHERE run_id='new'", (delivery.encode(frozen_plan(task_epochs={'worker': {'config_version': 'v', 'epoch': 2}})),))
        with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'inconsistent'):
            delivery.preflight_dependency_store(self.path)

    def test_concurrent_connections_only_one_claims(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
        barrier = threading.Barrier(2)
        results = []
        def attempt(owner):
            with contextlib.closing(sqlite3.connect(self.path, timeout=5)) as db, db:
                db.execute('BEGIN')
                barrier.wait(timeout=5)
                try:
                    results.append(self.claim(db, 'e', 'p', owner, lease_seconds=8))
                except delivery.DependencyDeliveryError:
                    results.append('busy')
        threads = [threading.Thread(target=attempt, args=(owner,)) for owner in ('a', 'b')]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(len(results), 2)
        self.assertEqual(results.count('busy'), 1)
        self.assertEqual(next(item for item in results if item != 'busy').generation, 1)

    def test_sealed_targets_empty_conflicts_and_forged_scopes(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'a', {})
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'not sealed'):
                self.claim(db, 'e', 'a', 'owner', lease_seconds=10)
            self.assertTrue(delivery.seal_targets(db, 'e', ['a', 'b']))
            self.assertFalse(delivery.seal_targets(db, 'e', ['b', 'a']))
            with self.assertRaises(AgentConflictError):
                delivery.seal_targets(db, 'e', ['a'])
            with self.assertRaises(AgentConflictError):
                delivery.receive_event(db, 'e', 'forged', {})
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.claim(db, 'e', 'forged', 'owner', lease_seconds=10)
            delivery.put_event(db, 'empty', {})
            self.assertTrue(delivery.seal_targets(db, 'empty', []))
            self.assertFalse(delivery.seal_targets(db, 'empty', []))
            with self.assertRaises(AgentConflictError):
                delivery.receive_event(db, 'empty', 'forged', {})
            with self.assertRaises(AgentConflictError):
                delivery.seal_targets(db, 'empty', ['forged'])
        with self.assertRaises(AgentConflictError):
            with self.store.transaction() as db:
                db.execute("DELETE FROM agent_dependency_receipts WHERE event_id='e' AND scope='b'")
                delivery.seal_targets(db, 'e', ['a', 'b'])
        with self.assertRaises(AgentConflictError):
            with self.store.transaction() as db:
                db.execute("INSERT INTO agent_dependency_receipts(event_id,scope) VALUES ('e','extra')")
                delivery.seal_targets(db, 'e', ['a', 'b'])

    def test_interrupted_target_enumeration_rolls_back(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
        class InterruptedConnection:
            def __init__(self, db):
                self.db = db
                self.inserts = 0
            @property
            def in_transaction(self):
                return self.db.in_transaction
            def execute(self, sql, *args):
                if sql.startswith('INSERT OR IGNORE INTO agent_dependency_receipts'):
                    self.inserts += 1
                    if self.inserts == 2:
                        raise RuntimeError('interrupted enumeration')
                return self.db.execute(sql, *args)
        with self.assertRaisesRegex(RuntimeError, 'interrupted enumeration'):
            with self.store.transaction() as db:
                delivery.seal_targets(InterruptedConnection(db), 'e', ['a', 'b'])
        with self.store.transaction() as db:
            self.assertIsNone(db.execute("SELECT targets FROM agent_dependency_events WHERE event_id='e'").fetchone()[0])
            self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_receipts WHERE event_id='e'").fetchone()[0], 0)
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.claim(db, 'e', 'a', 'owner', lease_seconds=10)
            self.assertTrue(delivery.seal_targets(db, 'e', ['a', 'b']))

    def test_consume_and_ack_recheck_all_sealed_receipts(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.seal_targets(db, 'e', ['a', 'b'])
            token = self.claim(db, 'e', 'a', 'owner', lease_seconds=10)
        corruptions = (
            "DELETE FROM agent_dependency_receipts WHERE event_id='e' AND scope='b'",
            "INSERT INTO agent_dependency_receipts(event_id,scope) VALUES ('e','extra')",
        )
        for statement in corruptions:
            with self.subTest(operation='consume', corruption=statement):
                with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'inconsistent'):
                    with self.store.transaction() as db:
                        db.execute(statement)
                        self.consume(db, 'e', 'a', 'owner', token, {})
        with self.store.transaction() as db:
            self.assertTrue(self.consume(db, 'e', 'a', 'owner', token, {}))
        for statement in corruptions:
            with self.subTest(operation='ack', corruption=statement):
                with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'inconsistent'):
                    with self.store.transaction() as db:
                        db.execute(statement)
                        self.ack(db, 'e', 'a', 'owner', token)
        with self.store.transaction() as db:
            self.ack(db, 'e', 'a', 'owner', token)

    def test_validate_lease_fences_without_consuming_and_checks_expiry(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.seal_targets(db, 'e', ['p'])
            token = self.claim(db, 'e', 'p', 'owner', lease_seconds=2)
            before = delivery.inspect_receipt(db, 'e', 'p')
            self.assertIsNone(delivery.validate_lease(db, 'e', 'p', 'owner', token, expected_epoch=self.epoch))
            forged = delivery.LeaseToken(token.epoch, token.generation, 'invalid')
            with self.assertRaises(delivery.DependencyDeliveryError):
                delivery.validate_lease(db, 'e', 'p', 'owner', forged, expected_epoch=self.epoch)
            with self.assertRaises(delivery.DependencyDeliveryError):
                delivery.validate_lease(db, 'e', 'p', 'other', token, expected_epoch=self.epoch)
            self.assertEqual(delivery.inspect_receipt(db, 'e', 'p'), before)
        self.now = 102
        with self.store.transaction() as db:
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'expired'):
                delivery.validate_lease(db, 'e', 'p', 'owner', token, expected_epoch=self.epoch)
            self.assertEqual(delivery.inspect_receipt(db, 'e', 'p'), before)

    def test_clock_rollback_and_invalid_duration_are_rejected(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
            for value in (0, -1, 301, float('inf'), True):
                with self.assertRaises(ValueError):
                    self.claim(db, 'e', 'p', 'owner', lease_seconds=value)
            generation = self.claim(db, 'e', 'p', 'owner', lease_seconds=10)
        self.now = 99
        with self.store.transaction() as db:
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'clock moved backward'):
                self.consume(db, 'e', 'p', 'owner', generation, {})
            self.assertFalse(delivery.inspect_receipt(db, 'e', 'p')['consumed'])
        self.now = 110
        with self.store.transaction() as db:
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'expired'):
                self.consume(db, 'e', 'p', 'owner', generation, {})
            replacement = self.claim(db, 'e', 'p', 'new', lease_seconds=1)
            self.assertEqual(replacement.generation, generation.generation + 1)

    def test_rolled_back_claim_token_cannot_authorize_same_owner_reclaim(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
        abandoned = None
        with self.assertRaisesRegex(RuntimeError, 'abort'):
            with self.store.transaction() as db:
                abandoned = self.claim(db, 'e', 'p', 'same', lease_seconds=10)
                raise RuntimeError('abort')
        with self.store.transaction() as db:
            current = self.claim(db, 'e', 'p', 'same', lease_seconds=10)
            self.assertEqual(abandoned.generation, current.generation)
            self.assertNotEqual(abandoned.lease_id, current.lease_id)
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.consume(db, 'e', 'p', 'same', abandoned, {})
            self.assertTrue(self.consume(db, 'e', 'p', 'same', current, {}))
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.ack(db, 'e', 'p', 'same', abandoned)
            self.ack(db, 'e', 'p', 'same', current)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            receipt = delivery.inspect_receipt(db, 'e', 'p')
            self.assertTrue(receipt['acknowledged'])
            self.assertEqual((receipt['ack_owner'], receipt['ack_generation'], receipt['ack_lease_id']),
                             ('same', current.generation, current.lease_id))

    def test_host_epoch_rotation_fences_old_tokens_and_preserves_consumption(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
            old_epoch = self.epoch
            old = self.claim(db, 'e', 'p', 'same', lease_seconds=10)
            self.assertTrue(self.consume(db, 'e', 'p', 'same', old, {'ok': True}))
        with self.store.transaction() as db:
            self.epoch = delivery.begin_host_epoch(db)
        self.assertNotEqual(old_epoch, self.epoch)
        self.now = 1  # monotonic origin can differ after a new host start
        with self.store.transaction() as db:
            with self.assertRaises(delivery.DependencyDeliveryError):
                delivery.consume_delivery(db, 'e', 'p', 'same', old, {'ok': True}, expected_epoch=old_epoch)
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.consume(db, 'e', 'p', 'same', old, {'ok': True})
            current = self.claim(db, 'e', 'p', 'same', lease_seconds=10)
            self.assertFalse(self.consume(db, 'e', 'p', 'same', current, {'ok': True}))
            with self.assertRaises(delivery.DependencyDeliveryError):
                self.ack(db, 'e', 'p', 'same', old)
            self.ack(db, 'e', 'p', 'same', current)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(delivery.inspect_receipt(db, 'e', 'p')['ack_epoch'], self.epoch)

    def test_clock_regression_after_rolled_back_observation_fails_closed(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
            token = self.claim(db, 'e', 'p', 'owner', lease_seconds=10)
        self.now = 111
        with self.assertRaises(delivery.DependencyDeliveryError):
            with self.store.transaction() as db:
                self.consume(db, 'e', 'p', 'owner', token, {})
        # The expired observation above rolled back, but cannot be forgotten in
        # this host process even if the underlying clock regresses.
        self.now = 105
        with self.store.transaction() as db:
            with self.assertRaisesRegex(delivery.DependencyDeliveryError, 'clock moved backward'):
                self.consume(db, 'e', 'p', 'owner', token, {})

    def test_clock_sample_follows_wait_for_write_ownership(self):
        with self.store.transaction() as db:
            delivery.initialize_dependency_store(db)
            self.epoch = delivery.begin_host_epoch(db)
            delivery.put_event(db, 'e', {})
            delivery.receive_event(db, 'e', 'p', {})
            delivery.seal_targets(db, 'e', ['p'])
            generation = self.claim(db, 'e', 'p', 'old', lease_seconds=1)
        holding = sqlite3.connect(self.path, timeout=5)
        holding.execute('BEGIN IMMEDIATE')
        waiting = threading.Event()
        result = []
        class ObservedConnection:
            def __init__(self, db):
                self.db = db
            @property
            def in_transaction(self):
                return self.db.in_transaction
            def execute(self, sql, *args):
                if sql.startswith('UPDATE agent_dependency_clock SET last_time=last_time'):
                    waiting.set()
                return self.db.execute(sql, *args)
        def attempt():
            with contextlib.closing(sqlite3.connect(self.path, timeout=5)) as db, db:
                db.execute('BEGIN')
                try:
                    result.append(self.consume(ObservedConnection(db), 'e', 'p', 'old', generation, {}))
                except Exception as exc:
                    result.append(exc)
        thread = threading.Thread(target=attempt)
        try:
            thread.start()
            self.assertTrue(waiting.wait(timeout=5))
            self.now = 101
            holding.commit()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(len(result), 1)
            self.assertIsInstance(result[0], delivery.DependencyDeliveryError)
            self.assertIn('expired', str(result[0]))
        finally:
            holding.close()
            thread.join(timeout=5)

    def test_partial_or_malformed_schema_rejected_without_writes(self):
        with self.store.transaction() as db:
            db.execute('DROP TABLE agent_node_bindings')
        before = snapshot(self.path)
        with self.assertRaises(delivery.DependencyDeliveryError):
            delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(before, snapshot(self.path))
        with self.store.transaction() as db:
            db.execute('CREATE TABLE agent_dependency_schema(version INTEGER NOT NULL)')
            db.execute('INSERT INTO agent_dependency_schema VALUES (1)')
        before = snapshot(self.path)
        with self.assertRaises(delivery.DependencyDeliveryError):
            delivery.preflight_dependency_store(self.path)
        with self.assertRaises(delivery.DependencyDeliveryError):
            delivery.upgrade_dependency_store(self.directory, from_version=1)
        self.assertEqual(before, snapshot(self.path))


if __name__ == '__main__':
    unittest.main()
