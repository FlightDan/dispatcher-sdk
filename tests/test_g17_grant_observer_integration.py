"""Exercise the G17 observer at the real AgentApp admission boundary."""
import importlib.util
from contextlib import closing
from pathlib import Path
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


spec = importlib.util.spec_from_file_location(
    'g17_resource_probe_integration',
    Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_supervision_resources.py')
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def wait_until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.02)
    raise TimeoutError('expected product state was not observed')


def native_rows(path, invocation_id):
    uri = Path(path).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        return db.execute(
            'SELECT operation_id, identity, state, receipt FROM agent_native_ownership '
            'WHERE invocation_id=? ORDER BY operation_id', (invocation_id,)).fetchall()


class GrantObserverIntegrationTests(unittest.TestCase):
    def test_real_grant_follows_product_release_without_fabricating_native_receipts(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(f'loopback denied: {exc}')
        parent_entered, parent_release, child_entered = (threading.Event() for _ in range(3))

        class Adapter:
            def execute(self, request, context):
                context.bind_session('test:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'parent':
                    parent_entered.set()
                    if not parent_release.wait(20):
                        raise TimeoutError('parent release gate')
                else:
                    child_entered.set()
                return RuntimeResult(request.agent, 'test:' + request.invocation_id)

        app_spec = ApplicationSpec({
            'parent': {'resources': {'memory': {'reservation_bytes': 96 * probe.MIB}}},
            'child': {'resources': {'memory': {'reservation_bytes': 64 * probe.MIB}}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60},
                     'resources': {'memory': {'capacity_bytes': 128 * probe.MIB,
                                              'reservation_bytes': 64 * probe.MIB}}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(app_spec, state_dir=directory, adapter=Adapter()) as app:
                observed = {'child_id': None, 'parent_native_identity': None, 'child_grant': None}
                snapshots = []
                real_read = probe.read_release_and_native

                def inspect_read(path, invocation_id):
                    before = native_rows(path, invocation_id)
                    pending = app.admission._entries[observed['child_id']].state
                    result = real_read(path, invocation_id)
                    after = native_rows(path, invocation_id)
                    snapshots.append((before, after, pending, child_entered.is_set()))
                    return result

                probe.install_grant_observer(app, observed, limited=True)
                with patch.object(probe, 'read_release_and_native', side_effect=inspect_read):
                    parent = app.parent('work', request_id='parent')
                    try:
                        self.assertTrue(parent_entered.wait(15))
                        child = app.child('work', request_id='child')
                        observed['child_id'] = child.invocation_id
                        observed['parent_native_identity'] = {'invocation_id': parent.invocation_id}
                        wait_until(lambda: app.admission._entries.get(child.invocation_id))
                        self.assertEqual(app.admission._entries[child.invocation_id].state, 'pending')
                        with closing(sqlite3.connect(Path(app.store.path).resolve().as_uri() + '?mode=ro',
                                                     uri=True)) as db:
                            reservation = db.execute(
                                'SELECT state FROM agent_resource_ownership WHERE invocation_id=?',
                                (parent.invocation_id,)).fetchone()
                        self.assertEqual(reservation, ('reserved',))
                        self.assertFalse(child_entered.is_set())
                        self.assertIsNone(observed['child_grant'])
                        parent_release.set()
                        self.assertTrue(child_entered.wait(15))
                        self.assertEqual(parent.wait(15), 'parent')
                    finally:
                        parent_release.set()
                grant = observed['child_grant']
                self.assertIsNotNone(grant)
                self.assertNotIn('observation_error', grant)
                self.assertEqual(grant['parent_release']['state'], 'released')
                self.assertEqual(grant['parent_release']['proof']['kind'], 'ordinary_runtime_commit')
                self.assertEqual(grant['parent_native_operations'], [])
                self.assertFalse(grant['parent_release_before_grant'])
                self.assertEqual(snapshots, [([], [], 'pending', False)])


if __name__ == '__main__':
    unittest.main()
