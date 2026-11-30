"""Real Windows Job guard witnesses; skipped on other platforms."""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from dispatcher_sdk.agents.native_guard import _read_message, _send
from dispatcher_sdk.agents.native_ownership import receipt_signature


@unittest.skipUnless(os.name == 'nt', 'requires native Windows Job objects')
class NativeWindowsGuardTests(unittest.TestCase):
    def test_host_eof_kills_server_descendant_and_authenticates_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ready, escaped = root / 'ready', root / 'escaped'
            child = "import pathlib,sys,time;time.sleep(2);pathlib.Path(sys.argv[1]).write_text('escaped')"
            server = ("import pathlib,subprocess,sys,time;"
                "subprocess.Popen([sys.executable,'-c',sys.argv[1],sys.argv[3]]);"
                "pathlib.Path(sys.argv[2]).write_text('ready');"
                "print('server-ready',flush=True);time.sleep(30)")
            capability = secrets.token_hex(32)
            operation = {'operation_id': 'test-operation', 'invocation_id': 'invocation',
                'execution_id': 'execution', 'lease_id': 'lease', 'attempt': 1, 'fence': 1,
                'effect_id': 'effect', 'deadline': time.time() + 15, 'capability': capability,
                'receipt_dir': directory}
            token = secrets.token_urlsafe(32)
            with socket.socket() as listener:
                listener.bind(('127.0.0.1', 0)); listener.listen(1); listener.settimeout(5)
                process = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_windows_guard',
                    str(listener.getsockname()[1]), sys.executable, '-c', server, child, str(ready), str(escaped)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    process.stdin.write((json.dumps({'hello_token': token}) + '\n').encode()); process.stdin.flush()
                    control, _ = listener.accept()
                    with control:
                        control.settimeout(5)
                        self.assertEqual(_read_message(control), {'hello_token': token})
                        _send(control, operation)
                        self.assertEqual(_read_message(control), {'ready': True})
                        _send(control, {'start': True})
                        end = time.monotonic() + 5
                        while not ready.exists() and time.monotonic() < end:
                            time.sleep(.01)
                        self.assertTrue(ready.exists())
                    self.assertEqual(process.wait(timeout=7), 0)
                    self.assertIn(b'server-ready', process.stdout.read())
                    document = json.loads((root / 'test-operation.json').read_text())
                    facts = document['facts']
                    self.assertEqual(document['tag'], receipt_signature(capability, facts))
                    self.assertEqual(facts, {'operation_id': operation['operation_id'],
                        **{key: operation[key] for key in ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')},
                        'tree_cleanup': 'confirmed'})
                    time.sleep(2.1)
                    self.assertFalse(escaped.exists())
                finally:
                    if process.poll() is None:
                        process.kill(); process.wait(timeout=5)
                    for stream in (process.stdin, process.stdout, process.stderr):
                        if stream is not None:
                            stream.close()

    def test_eof_before_start_produces_empty_tree_receipt(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket() as listener:
            listener.bind(('127.0.0.1', 0)); listener.listen(1); listener.settimeout(5)
            capability = secrets.token_hex(32); token = secrets.token_urlsafe(32)
            operation = {'operation_id': 'no-start', 'invocation_id': 'i', 'execution_id': 'e',
                'lease_id': 'l', 'attempt': 1, 'fence': 1, 'effect_id': 'f',
                'deadline': time.time() + 10, 'capability': capability, 'receipt_dir': directory}
            marker = Path(directory) / 'executed'
            process = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_windows_guard',
                str(listener.getsockname()[1]), sys.executable, '-c',
                "import pathlib,sys;pathlib.Path(sys.argv[1]).touch()", str(marker)],
                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                process.stdin.write((json.dumps({'hello_token': token}) + '\n').encode()); process.stdin.flush()
                control, _ = listener.accept()
                with control:
                    control.settimeout(5)
                    self.assertEqual(_read_message(control), {'hello_token': token})
                    _send(control, operation)
                    self.assertEqual(_read_message(control), {'ready': True})
                self.assertEqual(process.wait(timeout=7), 0)
                document = json.loads((Path(directory) / 'no-start.json').read_text())
                self.assertEqual(document['tag'], receipt_signature(capability, document['facts']))
                self.assertFalse(marker.exists())
            finally:
                if process.poll() is None:
                    process.kill(); process.wait(timeout=5)
                process.stdin.close()


if __name__ == '__main__':
    unittest.main()
