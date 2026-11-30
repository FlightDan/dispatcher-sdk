"""Explicit stopped-host dependency upgrade through the actual CLI."""
import contextlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents._host_lock import acquire_host_lock
from dispatcher_sdk.agents.store import AgentStore


def snapshot(path):
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        return list(db.iterdump())


def command(state, *extra):
    return subprocess.run(
        [sys.executable, '-m', 'dispatcher_sdk.agents', 'upgrade-dependency-store',
         '--state-dir', str(state), *extra],
        capture_output=True, text=True, timeout=10,
    )


def legacy(state):
    path = state / 'control.sqlite3'
    store = AgentStore(path)
    config = ApplicationSpec({'worker': {'runtime': {'model': 'test/model'}}}).to_dict()['agents']['worker']
    plan = {'root': 'worker', 'agents': {'worker': {'config': config, 'prompt': 'task'}}}
    root = store.accept('request', 'worker', 'v', config, 'input', 'task', plan=plan)
    return path, root


class DependencyUpgradeCliTests(unittest.TestCase):
    def test_upgrade_preserves_realistic_plan_and_sdk_facts(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path, root = legacy(state)
            sdk = state / 'execution.sqlite3'
            with contextlib.closing(sqlite3.connect(sdk)) as db, db:
                db.execute('CREATE TABLE sdk_facts(value TEXT)')
                db.execute("INSERT INTO sdk_facts VALUES ('untouched')")
            sdk_before = snapshot(sdk)
            before = snapshot(path)
            self.assertEqual(command(state).returncode, 2)
            self.assertEqual(snapshot(path), before)
            completed = command(state, '--from-version', '1')
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertEqual(json.loads(completed.stdout), {'from_version': 1, 'version': 1})
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                row = db.execute('''SELECT m.run_id,m.root_invocation_id,m.mode,m.ended,
                    m.frozen_document,p.document FROM agent_dependency_plan_modes m
                    JOIN agent_plans p ON p.run_id=m.run_id''').fetchone()
                self.assertEqual(row[:4], (root['run_id'], root['invocation_id'], 'legacy_scan', 0))
                self.assertEqual(row[4], row[5])
                self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_events').fetchone()[0], 0)
            self.assertEqual(snapshot(sdk), sdk_before)
            before_retry = snapshot(path)
            repeat = command(state, '--from-version', '1')
            self.assertEqual(repeat.returncode, 2)
            self.assertEqual(repeat.stderr.strip(), 'DependencyDeliveryError')
            self.assertEqual(snapshot(path), before_retry)

    def test_running_host_rejected_without_changing_control_data(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path, _ = legacy(state)
            before = snapshot(path)
            lock = acquire_host_lock(state)
            try:
                result = command(state, '--from-version', '1')
            finally:
                os.close(lock)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stderr.strip(), 'RuntimeError')
            self.assertEqual(snapshot(path), before)

    def test_corrupt_plan_and_unsupported_version_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            path, _ = legacy(state)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                db.execute("UPDATE agent_plans SET document='{invalid'")
            before = snapshot(path)
            result = command(state, '--from-version', '1')
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stderr.strip(), 'DependencyDeliveryError')
            self.assertEqual(snapshot(path), before)
            self.assertEqual(command(state, '--from-version', '9').returncode, 2)
            self.assertEqual(snapshot(path), before)


if __name__ == '__main__':
    unittest.main()
