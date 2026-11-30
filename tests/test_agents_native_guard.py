"""Actual Linux subreaper, durable receipt and abrupt host-loss regressions."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest

from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.native_guard import _read_message, _send
from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError, NativeOwnershipLedger
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


def launch_fixture(root):
    store = AgentStore(Path(root) / 'control.sqlite3')
    row = store.accept('request', 'agent', 'v1', agent_defaults(), 'x', 'x')
    identity = {'invocation_id': row['invocation_id'], 'execution_id': 'execution', 'lease_id': 'lease',
                'attempt': 1, 'fence': 2, 'effect_id': 'effect', 'deadline': time.time() + 30}
    ledger = NativeOwnershipLedger(store, Path(root) / 'receipts')
    operation = ledger.prepare(identity)
    Path(root, 'operation').write_text(operation['operation_id'])
    host, child = socket.socketpair()
    marker = str(Path(root) / 'child')
    child_code = 'import os,time; os.setsid(); open(%r,"w").write(str(os.getpid())); time.sleep(60)' % marker
    server_code = 'import subprocess,sys,time; subprocess.Popen([sys.executable,"-c",%r]); time.sleep(60)' % child_code
    guard = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_guard', str(child.fileno()),
                              sys.executable, '-c', server_code], pass_fds=(child.fileno(),),
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    child.close()
    host.settimeout(5)
    _send(host, operation)
    if _read_message(host) != {'ready': True}:
        os._exit(19)
    ledger.authorize(operation['operation_id'], identity)
    _send(host, {'start': True})
    until = time.monotonic() + 10
    while not Path(marker).exists() and time.monotonic() < until:
        time.sleep(.02)
    if not Path(marker).exists():
        os._exit(18)
    # No finally/close: guard must detect OS-level loss of its parent socket.
    os._exit(17)


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux subreaper required')
class NativeGuardTests(unittest.TestCase):
    def test_host_crash_guard_reaps_detached_child_and_receipt_survives_restart(self):
        with tempfile.TemporaryDirectory() as root:
            command = 'import sys; sys.path.insert(0,sys.argv[1]); from test_agents_native_guard import launch_fixture; launch_fixture(sys.argv[2])'
            host = subprocess.Popen([sys.executable, '-c', command, str(Path(__file__).resolve().parent), root])
            self.assertEqual(host.wait(20), 17)
            identity = Path(root, 'operation').read_text()
            detached_pid = int(Path(root, 'child').read_text())
            ledger = NativeOwnershipLedger(AgentStore(Path(root) / 'control.sqlite3'), Path(root) / 'receipts')
            until = time.monotonic() + 10
            while True:
                try:
                    receipt = ledger.complete(identity)
                    break
                except NativeCleanupUnknownError:
                    if time.monotonic() >= until:
                        raise
                    time.sleep(.05)
            self.assertEqual(receipt['tree_cleanup'], 'confirmed')
            self.assertEqual((receipt['execution_id'], receipt['attempt'], receipt['fence']), ('execution', 1, 2))
            self.assertEqual(ledger.complete(identity), receipt)
            with self.assertRaises(ProcessLookupError):
                os.kill(detached_pid, 0)
            self.assertEqual(ledger.get(identity)['state'], 'cleaned')
            self.assertNotIn('capability', ledger.get(identity))

    def test_adapter_preserves_server_protocol_and_confirms_cleanup(self):
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        from dispatcher_sdk.agents.runtime import RuntimeRequest
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            fake = root / 'fake-opencode'
            fake.write_text('#!' + sys.executable + "\n" + r'''
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def answer(self,data):
  body=json.dumps(data).encode(); self.send_response(200); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
 def do_GET(self): self.answer({'healthy':True,'version':'fixture'})
 def do_POST(self):
  n=int(self.headers.get('Content-Length',0)); self.rfile.read(n)
  self.answer({'id':'native-session'} if self.path == '/session' else {'parts':[{'type':'text','text':'ok'}]})
server=HTTPServer(('127.0.0.1',0),H)
print('opencode server listening on http://127.0.0.1:'+str(server.server_address[1]),flush=True)
server.serve_forever()
''')
            fake.chmod(0o700)
            store = AgentStore(root / 'control.sqlite3')
            row = store.accept('request', 'agent', 'v1', agent_defaults(), 'x', 'x')
            identity = {'invocation_id': row['invocation_id'], 'execution_id': 'e', 'lease_id': 'l',
                        'attempt': 1, 'fence': 1, 'effect_id': 'effect', 'deadline': time.time() + 20}
            ledger = NativeOwnershipLedger(store, root / 'receipts')
            class Context:
                tool_endpoint = tool_token = None
                def cancelled(self): return False
                def bind_session(self, value): self.session = value
                def prepare_native(self): return ledger.prepare(identity)
                def authorize_native(self, value): ledger.authorize(value, identity)
                def complete_native(self, value): return ledger.complete(value)
            context = Context()
            request = RuntimeRequest(row['invocation_id'], 'agent', agent_defaults(), 'prompt', 'input',
                                     root / 'workspace', root / 'runtime', None, identity['deadline'])
            result = OpenCodeAdapter()._execute_metered(request, context, str(fake), 'fixture', 'model',
                SimpleNamespace(base_url='http://127.0.0.1:1', token='not-a-credential'), '@ai-sdk/openai-compatible')
            self.assertEqual((result.output, result.session_id, context.session), ('ok', 'native-session', 'native-session'))
            records = ledger.for_invocation(row['invocation_id'])
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]['state'], 'cleaned')
            self.assertEqual(records[0]['receipt']['tree_cleanup'], 'confirmed')

    def test_guard_death_before_launch_remains_unknown(self):
        with tempfile.TemporaryDirectory() as root:
            store = AgentStore(Path(root) / 'control.sqlite3')
            row = store.accept('request', 'agent', 'v1', agent_defaults(), 'x', 'x')
            ledger = NativeOwnershipLedger(store, Path(root) / 'receipts')
            identity = {'invocation_id': row['invocation_id'], 'execution_id': 'e', 'lease_id': 'l',
                        'attempt': 1, 'fence': 1, 'effect_id': 'effect', 'deadline': time.time() + 20}
            operation = ledger.prepare(identity)
            host, child = socket.socketpair()
            guard = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_guard',
                                      str(child.fileno()), sys.executable, '-c', 'pass'],
                                     pass_fds=(child.fileno(),), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            child.close()
            try:
                host.settimeout(5)
                _send(host, operation)
                self.assertEqual(_read_message(host), {'ready': True})
                guard.kill()
                guard.wait(5)
                with self.assertRaises(NativeCleanupUnknownError):
                    ledger.complete(operation['operation_id'])
                self.assertEqual(ledger.get(operation['operation_id'])['state'], 'prepared')
            finally:
                host.close()
                if guard.poll() is None:
                    guard.kill()
                    guard.wait()

    def test_missing_forged_and_wrong_generation_never_confirm_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            store = AgentStore(Path(root) / 'control.sqlite3')
            row = store.accept('request', 'agent', 'v1', agent_defaults(), 'x', 'x')
            ledger = NativeOwnershipLedger(store, Path(root) / 'receipts')
            identity = {'invocation_id': row['invocation_id'], 'execution_id': 'e', 'lease_id': 'l',
                        'attempt': 1, 'fence': 1, 'effect_id': 'effect', 'deadline': time.time() + 10}
            operation = ledger.prepare(identity)
            with self.assertRaises(AgentConflictError):
                ledger.authorize(operation['operation_id'], {**identity, 'fence': 2})
            ledger.authorize(operation['operation_id'], identity)
            with self.assertRaises(NativeCleanupUnknownError):
                ledger.complete(operation['operation_id'])
            path = Path(operation['receipt_dir']) / (operation['operation_id'] + '.json')
            path.write_text(json.dumps({'facts': {'tree_cleanup': 'confirmed'}, 'tag': 'fake'}))
            path.chmod(0o600)
            with self.assertRaises(NativeCleanupUnknownError):
                ledger.complete(operation['operation_id'])
            self.assertEqual(ledger.get(operation['operation_id'])['state'], 'authorized')


if __name__ == '__main__':
    unittest.main()
