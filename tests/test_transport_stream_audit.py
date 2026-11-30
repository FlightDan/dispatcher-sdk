"""Local transport regressions; no model or remote provider is involved."""
import errno
import http.client
import os
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from dispatcher_sdk.agents.proxy import MeteredProxy
from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


class TransportAuditTests(unittest.TestCase):
    def test_failed_accept_then_real_socket_closes(self):
        original = socket.socket._accept
        injected, accepted = threading.Event(), threading.Event()
        def accept(server):
            if not injected.is_set():
                injected.set()
                raise OSError(errno.EMFILE, 'injected before accept')
            result = original(server)
            accepted.set()
            return result
        with patch.object(socket.socket, '_accept', accept):
            server = ToolServer([], lambda *_: None, lambda: True, time.time() + 20)
            try:
                with socket.create_connection(('127.0.0.1', server._server.server_port), timeout=3):
                    self.assertTrue(injected.wait(3))
                    self.assertTrue(accepted.wait(3))
            finally:
                server.close()
            server.close()
            self.assertEqual(server._accept_pending, 0)
            self.assertTrue(server.cleanup_complete)

    def test_socket_construction_failure_keeps_handoff_unknown(self):
        original = socket.socket._accept
        interrupted = threading.Event()
        def accept(listener):
            fd, address = original(listener)
            if not interrupted.is_set():
                # The fixture closes the exact descriptor to avoid a leaked FD;
                # socket construction then fails after successful accept.
                socket.close(fd)
                interrupted.set()
            return fd, address
        with patch.object(socket.socket, '_accept', accept):
            server = ToolServer([], lambda *_: None, lambda: True, time.time() + 20)
            with socket.create_connection(('127.0.0.1', server._server.server_port), timeout=3):
                self.assertTrue(interrupted.wait(3))
            with self.assertRaises(ToolCleanupUnknownError):
                server.close()
            self.assertEqual(server._accept_pending, 1)
            self.assertFalse(server.cleanup_complete)

    def test_controlled_stream_and_revocation(self):
        class Context:
            def __init__(self):
                self.revoked = threading.Event()
                self.calls = 0
            def cancelled(self):
                self.calls += 1
                return self.revoked.is_set()
            def charge_turn(self):
                return 'turn'
        class Provider(BaseHTTPRequestHandler):
            def log_message(self, *_): pass
            def do_POST(self):
                self.rfile.read(int(self.headers['Content-Length']))
                self.send_response(200)
                self.send_header('Content-Length', str(50 * 64))
                self.end_headers()
                for _ in range(50):
                    try:
                        self.wfile.write(b'x' * 64)
                        self.wfile.flush()
                    except OSError:
                        break
                    time.sleep(.02)
        provider = ThreadingHTTPServer(('127.0.0.1', 0), Provider)
        provider.daemon_threads = True
        thread = threading.Thread(target=provider.serve_forever)
        thread.start()
        try:
            for revoke in (False, True):
                context = Context()
                proxy = MeteredProxy(f'http://127.0.0.1:{provider.server_port}', 'key', context, time.time() + 10)
                client = http.client.HTTPConnection('127.0.0.1', proxy._server.server_port, timeout=3)
                start = time.monotonic()
                try:
                    client.request('POST', '/chat/completions', '{}', {'Authorization': 'Bearer ' + proxy.token})
                    response = client.getresponse()
                    self.assertEqual(response.status, 200)
                    if revoke:
                        self.assertEqual(len(response.read(64)), 64)
                        changed = time.monotonic()
                        context.revoked.set()
                        tail = response.read()
                        elapsed = time.monotonic() - changed
                        self.assertLess(elapsed, .8)
                        self.assertLess(len(tail), 49 * 64)
                    else:
                        self.assertEqual(len(response.read()), 50 * 64)
                        self.assertLess(context.calls, 35)
                    print(f'stream revoke={revoke} elapsed={time.monotonic()-start:.3f}s checks={context.calls}', flush=True)
                finally:
                    client.close()
                    proxy.close()
                    self.assertTrue(proxy.cleanup_complete)
        finally:
            provider.shutdown()
            provider.server_close()
            thread.join(3)
            self.assertFalse(thread.is_alive())
