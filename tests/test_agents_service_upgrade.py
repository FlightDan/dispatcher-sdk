"""Explicit upgrade uses the live host lock and one Agent-sidecar transaction."""
import contextlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, ServiceError, upgrade_service_store
from dispatcher_sdk.agents.services import ServiceRegistry


def legacy(directory):
    state = Path(directory)
    path = state / 'control.sqlite3'
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        db.execute('CREATE TABLE agent_service_schema(version INTEGER NOT NULL)')
        db.execute('INSERT INTO agent_service_schema VALUES(3)')
        db.execute('CREATE TABLE agent_services(agent TEXT PRIMARY KEY,service_id TEXT UNIQUE NOT NULL,accepting INTEGER NOT NULL,current_config_version TEXT,config_epoch INTEGER NOT NULL DEFAULT 0,control_generation INTEGER NOT NULL DEFAULT 0)')
        db.execute('CREATE TABLE agent_service_sessions(session_scope_id TEXT PRIMARY KEY,service_id TEXT NOT NULL,session_key TEXT,config_version TEXT NOT NULL,config_epoch INTEGER NOT NULL,session_mode TEXT NOT NULL,native_session_id TEXT,owner TEXT,quarantined INTEGER NOT NULL DEFAULT 0)')
        db.execute("CREATE UNIQUE INDEX agent_service_keyed_generation ON agent_service_sessions(service_id,session_key,config_epoch) WHERE session_mode!='new'")
        db.execute('CREATE TABLE agent_service_messages(invocation_id TEXT PRIMARY KEY,session_scope_id TEXT NOT NULL,sequence INTEGER NOT NULL,state TEXT NOT NULL,UNIQUE(session_scope_id,sequence))')
        db.execute("INSERT INTO agent_services VALUES('worker','original-service',0,'A',7,11)")
        db.execute("INSERT INTO agent_service_sessions VALUES('original-scope','original-service','key','A',7,'keyed','original-native','original-owner',1)")
        db.execute("INSERT INTO agent_service_messages VALUES('original-owner','original-scope',1,'active')")
    return state


def snapshot(state):
    db = sqlite3.connect((state / 'control.sqlite3').as_uri() + '?mode=ro', uri=True)
    try:
        return list(db.iterdump())
    finally:
        db.close()


class ServiceUpgradeTests(unittest.TestCase):
    def test_startup_refuses_before_initializing_other_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            state = legacy(directory)
            before = snapshot(state)
            with self.assertRaisesRegex(ServiceError, 'explicit upgrade required'):
                AgentApp(ApplicationSpec({'worker': {}}), state_dir=state, adapter=object())
            self.assertEqual(snapshot(state), before)
            self.assertFalse((state / 'execution.sqlite3').exists())

    def test_public_upgrade_rollback_and_preserved_bindings(self):
        with tempfile.TemporaryDirectory() as directory:
            state = legacy(directory)
            before = snapshot(state)
            original = ServiceRegistry._upgrade_v3
            def interrupted(db):
                original(db)
                raise RuntimeError('fixture interruption after structural changes')
            with patch.object(ServiceRegistry, '_upgrade_v3', side_effect=interrupted):
                with self.assertRaises(RuntimeError):
                    upgrade_service_store(state, from_version=3)
            self.assertEqual(snapshot(state), before)
            self.assertEqual(upgrade_service_store(state, from_version=3), {'from_version': 3, 'version': 4})
            with contextlib.closing(sqlite3.connect(state / 'control.sqlite3')) as db, db:
                self.assertEqual(db.execute('SELECT * FROM agent_services').fetchone(),
                                 ('worker','original-service',0,'A',7,11))
                self.assertEqual(db.execute('SELECT session_scope_id,native_session_id,owner,quarantined,instance_id FROM agent_service_sessions').fetchone(),
                                 ('original-scope','original-native','original-owner',1,None))
                self.assertEqual(db.execute('SELECT invocation_id,state,instance_sequence FROM agent_service_messages').fetchone(),
                                 ('original-owner','active',None))
                self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='agent_requests'").fetchone())

    def test_live_host_rejects_upgrade_and_cli_requires_explicit_version(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            with AgentApp(ApplicationSpec({'worker': {}}), state_dir=state, adapter=object()):
                before = snapshot(state)
                with self.assertRaisesRegex(RuntimeError, 'another agent host'):
                    upgrade_service_store(state, from_version=3)
                self.assertEqual(snapshot(state), before)
        with tempfile.TemporaryDirectory() as directory:
            state = legacy(directory)
            command = [sys.executable, '-m', 'dispatcher_sdk.agents', 'upgrade-service-store',
                       '--state-dir', str(state), '--from-version', '3']
            result = subprocess.run(command, capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), {'from_version': 3, 'version': 4})
            before = snapshot(state)
            repeated = subprocess.run(command, capture_output=True, text=True, timeout=10)
            self.assertEqual(repeated.returncode, 2)
            self.assertEqual(repeated.stderr.strip(), 'ServiceError')
            self.assertEqual(snapshot(state), before)


if __name__ == '__main__':
    unittest.main()
