import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.store import AgentStore


class DependencyHostPrimitivesTests(unittest.TestCase):
    def test_fresh_core_and_dependency_schema_commit_together(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'control.sqlite3'
            def fail_after_dependency_schema(db):
                delivery.initialize_dependency_store(db)
                raise RuntimeError('injected initialization failure')
            with self.assertRaisesRegex(RuntimeError, 'injected'):
                AgentStore(path, _initialize=fail_after_dependency_schema)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                self.assertEqual(db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'agent_%'").fetchall(), [])
            AgentStore(path, _initialize=delivery.initialize_dependency_store)
            delivery.preflight_dependency_store(path)
            with self.assertRaisesRegex(ValueError, 'empty control store'):
                AgentStore(path, _initialize=delivery.initialize_dependency_store)
            delivery.preflight_dependency_store(path)

    def test_claim_next_recovers_expired_and_new_epoch_deliveries(self):
        with tempfile.TemporaryDirectory() as temp:
            store = AgentStore(Path(temp) / 'control.sqlite3', _initialize=delivery.initialize_dependency_store)
            now = [10.0]
            with patch.object(delivery, '_monotonic_time', side_effect=lambda: now[0]):
                with store.transaction() as db:
                    epoch = delivery.begin_host_epoch(db)
                    for event in ('first', 'second'):
                        delivery.put_event(db, event, {'event': event})
                        delivery.seal_targets(db, event, ['target'])
                    first = delivery.claim_next_delivery(db, 'old', expected_epoch=epoch, lease_seconds=5)
                    second = delivery.claim_next_delivery(db, 'old', expected_epoch=epoch, lease_seconds=5)
                    self.assertEqual((first[:2], second[:2]), (('first', 'target'), ('second', 'target')))
                    self.assertIsNone(delivery.claim_next_delivery(db, 'old', expected_epoch=epoch, lease_seconds=5))
                now[0] = 15.0
                with self.assertRaisesRegex(RuntimeError, 'rollback'):
                    with store.transaction() as db:
                        self.assertEqual(delivery.claim_next_delivery(db, 'new', expected_epoch=epoch, lease_seconds=5)[:2], first[:2])
                        raise RuntimeError('rollback')
                with store.transaction() as db:
                    recovered = delivery.claim_next_delivery(db, 'new', expected_epoch=epoch, lease_seconds=5)
                    self.assertEqual(recovered[:2], first[:2])
                    self.assertEqual(recovered[2].generation, first[2].generation + 1)
                    replacement_epoch = delivery.begin_host_epoch(db)
                with store.transaction() as db:
                    with self.assertRaises(delivery.DependencyDeliveryError):
                        delivery.validate_lease(db, *recovered[:2], 'new', recovered[2], expected_epoch=replacement_epoch)
                    reclaimed = delivery.claim_next_delivery(db, 'replacement', expected_epoch=replacement_epoch, lease_seconds=5)
                    self.assertEqual(reclaimed[:2], first[:2])
                    self.assertEqual(reclaimed[2].epoch, replacement_epoch)

    def test_upgrade_rejects_altered_constraints_and_unexpected_triggers(self):
        for mutation in ('constraint', 'trigger'):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / 'control.sqlite3'
                AgentStore(path)
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    if mutation == 'constraint':
                        db.execute('DROP TABLE agent_diagnostics')
                        db.execute('''CREATE TABLE agent_diagnostics(
                            invocation_id TEXT NOT NULL, detail TEXT NOT NULL,
                            created REAL NOT NULL CHECK(created >= 0))''')
                    else:
                        db.execute('''CREATE TRIGGER unexpected_agent_trigger AFTER INSERT ON agent_diagnostics
                            BEGIN DELETE FROM agent_diagnostics; END''')
                with self.assertRaises(delivery.DependencyDeliveryError):
                    delivery.upgrade_dependency_store(temp, from_version=1)
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    self.assertEqual(db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'agent_dependency_%'").fetchall(), [])

    def test_unsealed_work_does_not_block_sealed_delivery(self):
        with tempfile.TemporaryDirectory() as temp:
            store = AgentStore(Path(temp) / 'control.sqlite3', _initialize=delivery.initialize_dependency_store)
            with store.transaction() as db:
                epoch = delivery.begin_host_epoch(db)
                delivery.put_event(db, 'unsealed', {'value': 1})
                delivery.receive_event(db, 'unsealed', 'target', {'value': 1})
                delivery.put_event(db, 'sealed', {'value': 2})
                delivery.seal_targets(db, 'sealed', ['target'])
                first = delivery.claim_next_delivery(db, 'host', expected_epoch=epoch, lease_seconds=30)
                self.assertEqual(first[:2], ('sealed', 'target'))
                self.assertIsNone(delivery.claim_next_delivery(db, 'host', expected_epoch=epoch, lease_seconds=30))
                delivery.seal_targets(db, 'unsealed', ['target'])
                second = delivery.claim_next_delivery(db, 'host', expected_epoch=epoch, lease_seconds=30)
                self.assertEqual(second[:2], ('unsealed', 'target'))


if __name__ == '__main__':
    unittest.main()
