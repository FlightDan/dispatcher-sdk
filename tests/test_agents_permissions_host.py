"""Host-only permission controls over authenticated loopback, using a synthetic adapter."""
import contextlib
import io
import json
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.cli import main
from dispatcher_sdk.agents.host import AgentClient, AgentServer, HostError


class SyntheticAdapter:
    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        context.charge_turn()
        return RuntimeResult('synthetic', 'synthetic:' + request.invocation_id)


class PermissionHostTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as error:
            self.skipTest('loopback unavailable: ' + str(error))
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        spec = ApplicationSpec({'worker': {'trigger': {'mode': 'call'}}},
            defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
        self.server = AgentServer(spec, state_dir=self.temp.name, adapter=SyntheticAdapter())
        self.errors = []
        def serve():
            try:
                self.server.serve_forever()
            except BaseException as error:
                self.errors.append(error)
        self.thread = threading.Thread(target=serve)
        self.thread.start()
        self.addCleanup(self.stop_server)
        until = time.monotonic() + 15
        while not (Path(self.temp.name) / 'agent-host.json').exists():
            if self.errors or time.monotonic() >= until:
                self.fail('host failed to start')
            time.sleep(.02)
        self.client = AgentClient(self.temp.name)

    def stop_server(self):
        self.server.request_stop(mode='cancel', timeout=5)
        self.thread.join(20)
        self.assertFalse(self.thread.is_alive())
        self.assertEqual(self.errors, [])

    def test_authenticated_controls_replay_and_cli(self):
        initial = self.client.permissions_status('worker')
        self.assertFalse(initial['denied'])
        submitted = self.client.submit('worker', 'perform test', request_id='before-revoke')
        self.assertEqual(self.client.wait(submitted['invocation_id'], timeout=20)['state'], 'succeeded')
        status = self.client.status(invocation_id=submitted['invocation_id'])
        self.assertIn('permission_revocation', status)
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(['revoke-permissions', '--state-dir', self.temp.name, '--agent', 'worker',
                         '--request-id', 'revoke-one', '--reason', 'maintenance'])
        self.assertEqual(code, 0)
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt['agent'], 'worker')
        self.assertEqual(receipt['action'], 'revoke')
        self.assertTrue(receipt['denied'])
        self.assertEqual(receipt['reason'], 'maintenance')
        self.assertEqual(self.client.revoke_permissions('worker', request_id='revoke-one', reason='maintenance'), receipt)
        self.assertTrue(self.client.permissions_status('worker')['denied'])
        with self.assertRaisesRegex(HostError, 'agent_permissions_revoked'):
            self.client.submit('worker', 'perform test', request_id='denied')
        denied_request = Request(f'http://127.0.0.1:{self.server.http.server_address[1]}/v1',
            data=json.dumps({'operation': 'submit', 'agent': 'worker', 'input': 'perform test',
                             'request_id': 'wire-denied'}).encode(),
            headers={'Authorization': 'Bearer ' + self.server.token, 'Content-Type': 'application/json'})
        with self.assertRaises(HTTPError) as denied_response:
            urlopen(denied_request, timeout=3)
        self.assertEqual(denied_response.exception.code, 403)
        self.assertEqual(json.load(denied_response.exception), {'ok': False, 'error': 'agent_permissions_revoked'})
        self.assertIsNone(self.server.app.store.by_request('wire-denied'))
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(['restore-permissions', '--state-dir', self.temp.name,
                         '--agent', 'worker', '--request-id', 'restore-one'])
        self.assertEqual(code, 0)
        restored = json.loads(output.getvalue())
        self.assertFalse(restored['denied'])
        self.assertGreater(restored['generation'], receipt['generation'])
        self.assertFalse(self.client.permissions_status('worker')['denied'])
        with contextlib.redirect_stdout(io.StringIO()) as result:
            self.assertEqual(main(['permissions-status', '--state-dir', self.temp.name, '--agent', 'worker']), 0)
        self.assertFalse(json.loads(result.getvalue())['denied'])
        # A replay of the old immutable receipt must not revoke the restored role.
        self.assertEqual(self.client.revoke_permissions('worker', request_id='revoke-one', reason='maintenance'), receipt)
        self.assertFalse(self.client.permissions_status('worker')['denied'])
        self.assertEqual(self.client.revoke_permissions('worker', request_id='revoke-long', reason='x' * 4096)['reason'], 'x' * 4096)

    def test_input_validation_and_unauthenticated_denial(self):
        for payload in ({'operation': 'permissions_status', 'agent': None},
                        {'operation': 'revoke_permissions', 'agent': 'worker', 'request_id': None},
                        {'operation': 'restore_permissions', 'agent': 'worker', 'request_id': ''},
                        {'operation': 'revoke_permissions', 'agent': 'worker', 'request_id': 'x', 'reason': 1},
                        {'operation': 'revoke_permissions', 'agent': 'worker', 'request_id': 'x' * 257},
                        {'operation': 'revoke_permissions', 'agent': 'worker', 'request_id': 'x', 'reason': 'x' * 4097},
                        {'operation': 'permissions_status', 'agent': 'worker', 'extra': True}):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                self.server._dispatch(payload)
        request = Request(f'http://127.0.0.1:{self.server.http.server_address[1]}/v1',
            data=b'{"operation":"permissions_status","agent":"worker"}', method='POST')
        with self.assertRaises(HTTPError) as error:
            urlopen(request, timeout=3)
        self.assertEqual(error.exception.code, 401)
        self.assertFalse(self.client.permissions_status('worker')['denied'])


if __name__ == '__main__':
    unittest.main()
