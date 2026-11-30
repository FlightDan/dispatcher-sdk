"""Read-only dependency upgrade-state inspection through the CLI."""
import contextlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents.dependency_delivery import upgrade_dependency_store
from dispatcher_sdk.agents.store import AgentStore


def inspect(state):
    return subprocess.run([sys.executable, '-m', 'dispatcher_sdk.agents',
                           'inspect-dependency-store', '--state-dir', str(state)],
                          capture_output=True, text=True, timeout=10)


def snapshot(path):
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        return list(db.iterdump())


def legacy(state):
    path = state / 'control.sqlite3'
    store = AgentStore(path)
    config = ApplicationSpec({'worker': {'runtime': {'model': 'test/model'}}}).to_dict()['agents']['worker']
    plan = {'root': 'worker', 'agents': {'worker': {'config': config, 'prompt': 'private prompt'}}}
    store.accept('request', 'worker', 'v', config, 'input', 'private prompt', plan=plan)
    return path


class DependencyInspectCliTests(unittest.TestCase):
    def test_legacy_and_initialized_inspection_do_not_write_or_expose_content(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = legacy(state)
            before = snapshot(path)
            names = sorted(p.name for p in state.iterdir())
            mtime = path.stat().st_mtime_ns
            result = inspect(state)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), {'state': 'legacy', 'schema_initialized': False, 'dependency_schema_version': None,
                'plan_modes': None, 'unsealed_events': None, 'unacknowledged_receipts': None})
            self.assertNotIn('private prompt', result.stdout + result.stderr)
            self.assertEqual(snapshot(path), before)
            self.assertEqual(path.stat().st_mtime_ns, mtime)
            self.assertEqual(sorted(p.name for p in state.iterdir()), names)
            upgrade_dependency_store(state, from_version=1)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                db.execute("INSERT INTO agent_dependency_events(event_id,content,targets) VALUES ('e','secret',NULL)")
                db.execute("INSERT INTO agent_dependency_receipts(event_id,scope) VALUES ('e','private-scope')")
            before = snapshot(path)
            names = sorted(p.name for p in state.iterdir())
            mtime = path.stat().st_mtime_ns
            result = inspect(state)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), {'state': 'initialized', 'schema_initialized': True, 'dependency_schema_version': 1,
                'plan_modes': {'legacy_scan': 1, 'event': 0}, 'unsealed_events': 1, 'unacknowledged_receipts': 1})
            self.assertNotIn('secret', result.stdout + result.stderr)
            self.assertNotIn('private-scope', result.stdout + result.stderr)
            self.assertEqual(snapshot(path), before)
            self.assertEqual(path.stat().st_mtime_ns, mtime)
            self.assertEqual(sorted(p.name for p in state.iterdir()), names)

    def test_rejects_corrupt_receipts_and_sealed_targets_without_leaking_or_writing(self):
        cases = (
            ("INSERT INTO agent_dependency_receipts(event_id,scope) VALUES ('secret-event','secret-scope')",),
            ("INSERT INTO agent_dependency_events VALUES ('secret-event','secret-content',NULL)",
             "INSERT INTO agent_dependency_receipts(event_id,scope,acknowledged) VALUES ('secret-event','secret-scope',1)"),
            ("INSERT INTO agent_dependency_events VALUES ('secret-event','secret-content','[\"secret-scope\"]')",),
            ("INSERT INTO agent_dependency_events VALUES ('secret-event','secret-content','[]')",
             "INSERT INTO agent_dependency_receipts(event_id,scope) VALUES ('secret-event','secret-scope')"),
            ("INSERT INTO agent_dependency_events VALUES ('secret-event','secret-content',NULL)",
             "INSERT INTO agent_dependency_receipts(event_id,scope,owner) VALUES ('secret-event','secret-scope','owner')"),
        )
        for statements in cases:
            with self.subTest(statements=statements), tempfile.TemporaryDirectory() as directory:
                state = Path(directory)
                path = legacy(state)
                upgrade_dependency_store(state, from_version=1)
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    for statement in statements:
                        db.execute(statement)
                before = snapshot(path)
                mtime = path.stat().st_mtime_ns
                result = inspect(state)
                self.assertEqual(result.returncode, 2)
                self.assertIn('dependency', result.stderr)
                self.assertNotIn('secret', result.stdout + result.stderr)
                self.assertEqual(snapshot(path), before)
                self.assertEqual(path.stat().st_mtime_ns, mtime)

    def test_accepts_live_and_acknowledged_receipts(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = legacy(state)
            upgrade_dependency_store(state, from_version=1)
            from dispatcher_sdk.agents import dependency_delivery as delivery
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                db.execute('BEGIN IMMEDIATE')
                epoch = delivery.begin_host_epoch(db)
                delivery.put_event(db, 'event', {'secret': 'private'})
                delivery.seal_targets(db, 'event', ['first', 'second'])
                first = delivery.claim_delivery(db, 'event', 'first', 'owner', expected_epoch=epoch, lease_seconds=30)
                delivery.consume_delivery(db, 'event', 'first', 'owner', first, {'ok': True}, expected_epoch=epoch)
                delivery.acknowledge_delivery(db, 'event', 'first', 'owner', first, expected_epoch=epoch)
                delivery.claim_delivery(db, 'event', 'second', 'owner', expected_epoch=epoch, lease_seconds=30)
            result = inspect(state)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)['unacknowledged_receipts'], 1)
            self.assertNotIn('private', result.stdout + result.stderr)

    def test_partial_or_corrupt_store_rejected_without_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path = legacy(state)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                db.execute('CREATE TABLE agent_dependency_schema(version INTEGER NOT NULL)')
                db.execute('INSERT INTO agent_dependency_schema VALUES(1)')
            before = snapshot(path)
            result = inspect(state)
            self.assertEqual(result.returncode, 2)
            self.assertIn('incomplete or unknown dependency schema', result.stderr)
            self.assertEqual(snapshot(path), before)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            path.write_bytes(b'invalid sqlite')
            before = path.read_bytes()
            result = inspect(Path(directory))
            self.assertEqual(result.returncode, 2)
            self.assertIn('invalid control store', result.stderr)
            self.assertEqual(path.read_bytes(), before)


if __name__ == '__main__':
    unittest.main()
