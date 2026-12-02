import http.client
import json
import os
import socket
import threading
import time
import unittest

from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


class ToolServerTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.active = True
        try:
            self.server = ToolServer([{'name': 'example'}], self.dispatch,
                                     lambda: self.active, time.time() + 10)
        except PermissionError as exc:
            self.skipTest('loopback sockets unavailable: ' + str(exc))
        self.addCleanup(self.server.close)

    def dispatch(self, name, arguments):
        self.calls.append((name, arguments))
        if arguments.get('fail'):
            raise RuntimeError('secret exception')
        return {'answer': arguments.get('value')}

    def request(self, method, path, body=None, token=None):
        port = int(self.server.endpoint.rsplit(':', 1)[1])
        headers = {
            'Authorization': 'Bearer ' + (self.server.token if token is None else token),
            'Connection': 'close',
        }
        attempts = 2 if os.name == 'nt' else 1
        for attempt in range(attempts):
            connection = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
            self.addCleanup(connection.close)
            try:
                connection.request(method, path, body=body, headers=headers)
                response = connection.getresponse()
                data = response.read()
                return response.status, json.loads(data) if data else None
            except (ConnectionAbortedError, ConnectionResetError):
                if attempt + 1 >= attempts or self.server._closed:
                    raise
                time.sleep(0.01)

    def test_authorized_list_and_call(self):
        self.assertEqual(self.request('GET', '/tools'), (200, {'tools': [{'name': 'example'}]}))
        status, result = self.request('POST', '/call', json.dumps({'name': 'example', 'arguments': {'value': 3}}))
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(result['content'][0]['text']), {'answer': 3})
        self.assertEqual(self.calls, [('example', {'value': 3})])

    def test_invalid_authority_and_payload_never_dispatch(self):
        self.assertEqual(self.request('GET', '/tools', token='wrong')[0], 401)
        self.assertEqual(self.request('GET', '/tools?x=1')[0], 404)
        for body in ('{}', '{"name":"example","arguments":{},"identity":"other"}',
                     '{"name":"example","arguments":[]}', 'not json'):
            self.assertEqual(self.request('POST', '/call', body)[0], 400)
        status, result = self.request('POST', '/call', '{"name":"missing","arguments":{}}')
        self.assertEqual(status, 200)
        self.assertTrue(result['isError'])
        self.active = False
        self.assertEqual(self.request('POST', '/call', '{"name":"example","arguments":{}}')[0], 403)
        self.assertFalse(self.calls)

    def test_valid_json_prefix_does_not_dispatch_an_incomplete_request(self):
        port = int(self.server.endpoint.rsplit(':', 1)[1])
        body = b'{"name":"example","arguments":{}}'
        with socket.create_connection(('127.0.0.1', port), timeout=2) as connection:
            request = (f'POST /call HTTP/1.1\r\nHost: localhost\r\n'
                       f'Authorization: Bearer {self.server.token}\r\n'
                       f'Content-Length: {len(body) + 1}\r\n\r\n').encode('ascii')
            connection.sendall(request + body)
            connection.shutdown(socket.SHUT_WR)
            with http.client.HTTPResponse(connection) as response:
                response.begin()
                self.assertEqual(response.status, 400)
            self.assertFalse(self.calls)

    def test_exception_is_sanitized_and_close_is_idempotent(self):
        status, result = self.request('POST', '/call', '{"name":"example","arguments":{"fail":true}}')
        self.assertEqual(status, 200)
        self.assertTrue(result['isError'])
        self.assertNotIn('secret', json.dumps(result))
        self.server.close()
        self.server.close()
        with self.assertRaises((OSError, http.client.HTTPException)):
            self.request('GET', '/tools')


    def test_close_interrupts_unfinished_headers_and_tracks_handler(self):
        port = int(self.server.endpoint.rsplit(':', 1)[1])
        connection = socket.create_connection(('127.0.0.1', port), timeout=2)
        self.addCleanup(connection.close)
        connection.sendall(b'POST /call HTTP/1.1\r\nHost: localhost\r\n')
        end = time.monotonic() + 2
        while time.monotonic() < end:
            with self.server._condition:
                if self.server._handler_threads:
                    break
            time.sleep(.01)
        with self.server._condition:
            self.assertTrue(self.server._handler_threads)
        self.server.close()
        self.assertTrue(self.server.cleanup_complete)
        self.assertFalse(any(t.is_alive() for t in self.server._handler_threads))
        self.assertFalse(self.calls)

    def test_real_callback_blocks_cleanup_until_handler_exits(self):
        from unittest.mock import patch
        entered, release = threading.Event(), threading.Event()
        def dispatch(name, arguments):
            entered.set()
            release.wait(5)
            return 'done'
        self.server._dispatch = dispatch
        errors = []
        def client():
            try:
                self.request('POST', '/call', '{"name":"example","arguments":{}}')
            except (OSError, http.client.HTTPException) as exc:
                errors.append(type(exc).__name__)
        worker = threading.Thread(target=client)
        worker.start()
        try:
            self.assertTrue(entered.wait(2))
            with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', .1):
                with self.assertRaises(ToolCleanupUnknownError):
                    self.server.close()
            self.assertFalse(self.server.cleanup_complete)
            release.set()
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.server.close()
            self.assertTrue(self.server.cleanup_complete)
        finally:
            release.set()
            worker.join(2)


    def test_stalled_admission_does_not_block_close_lock(self):
        from unittest.mock import patch
        entered, release = threading.Event(), threading.Event()
        def active():
            entered.set()
            release.wait(5)
            return True
        self.server._active = active
        result = []
        worker = threading.Thread(target=lambda: result.append(self.server._admit()))
        worker.start()
        try:
            self.assertTrue(entered.wait(2))
            with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', .1):
                start = time.monotonic()
                with self.assertRaises(ToolCleanupUnknownError):
                    self.server.close()
                self.assertLess(time.monotonic() - start, 1)
            self.assertFalse(self.server.cleanup_complete)
            release.set()
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertEqual(result, [False])
            self.assertFalse(self.calls)
            self.server.close()
            self.assertTrue(self.server.cleanup_complete)
        finally:
            release.set()
            worker.join(2)


    def test_stalled_server_shutdown_is_bounded_and_retried(self):
        from unittest.mock import patch
        entered, release = threading.Event(), threading.Event()
        original = self.server._server.shutdown
        def slow_shutdown():
            entered.set()
            release.wait(5)
            original()
        self.server._server.shutdown = slow_shutdown
        try:
            with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', .1):
                started = time.monotonic()
                with self.assertRaises(ToolCleanupUnknownError):
                    self.server.close()
                self.assertLess(time.monotonic() - started, 1)
            self.assertTrue(entered.is_set())
            self.assertFalse(self.server.cleanup_complete)
            release.set()
            self.server.close()
            self.assertTrue(self.server.cleanup_complete)
        finally:
            release.set()


class ProtocolTests(unittest.TestCase):
    def test_in_process_protocol_validation(self):
        import io
        from email.message import Message
        from unittest.mock import patch

        calls = []
        def fake_init(server, *args):
            server.server_port = 12345
        with patch('dispatcher_sdk.agents.tools.ThreadingHTTPServer.__init__', fake_init), \
             patch('threading.Thread.start'), patch('threading.Timer.start'):
            server = ToolServer([{'name': 'example'}],
                                lambda name, args: calls.append((name, args)) or 42,
                                lambda: True, time.time() + 10)
            def request(method, body=b'', authorization=None):
                handler = object.__new__(server._handler)
                handler.path = '/call' if method == 'POST' else '/tools'
                handler.headers = Message()
                handler.headers['Authorization'] = authorization or 'Bearer ' + server.token
                handler.headers['Content-Length'] = str(len(body))
                handler.rfile = io.BytesIO(body)
                handler.connection = object()
                output = []
                handler.respond = lambda status, value=None: output.append((status, value))
                getattr(handler, 'do_' + method)()
                return output[0]
            self.assertEqual(request('GET')[1], {'tools': [{'name': 'example'}]})
            self.assertEqual(request('POST', b'{"name":"example","arguments":{},"run":"x"}')[0], 400)
            self.assertEqual(request('POST', b'{"name":"example","arguments":{}}', 'wrong')[0], 401)
            self.assertTrue(request('POST', b'{"name":"missing","arguments":{}}')[1]['isError'])
            self.assertEqual(request('POST', b'{"name":"example","arguments":{"x":1}}')[1]['content'][0]['text'], '42')
            self.assertEqual(calls, [('example', {'x': 1})])
            server._closed = True
            self.assertEqual(request('GET')[0], 403)

    def test_close_reports_live_callback_and_can_retry(self):
        import io
        import threading
        from email.message import Message
        from unittest.mock import patch
        from dispatcher_sdk.agents.tools import ToolCleanupUnknownError

        entered = threading.Event()
        release = threading.Event()
        def dispatch(name, arguments):
            entered.set()
            release.wait(5)
            return 'done'
        def fake_init(server, *args):
            server.server_port = 12345
        with patch('dispatcher_sdk.agents.tools.ThreadingHTTPServer.__init__', fake_init), \
             patch('threading.Thread.start'), patch('threading.Timer.start'):
            server = ToolServer([{'name': 'example'}], dispatch, lambda: True, time.time() + 10)
        handler = object.__new__(server._handler)
        handler.path = '/call'
        handler.headers = Message()
        handler.headers['Authorization'] = 'Bearer ' + server.token
        body = b'{"name":"example","arguments":{}}'
        handler.headers['Content-Length'] = str(len(body))
        handler.rfile = io.BytesIO(body)
        handler.connection = object()
        handler.respond = lambda *args: None
        with patch.object(server._server, 'shutdown'), \
             patch.object(server._server, 'server_close'), patch.object(server._thread, 'join'), \
             patch.object(server._thread, 'is_alive', return_value=False), \
             patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', 0.05):
            worker = threading.Thread(target=handler.do_POST)
            try:
                # The constructor's starts were mocked; launch the exact
                # shutdown owner only while the fake listener is patched.
                server._shutdown_worker.start()
                worker.start()
                self.assertTrue(entered.wait(1))
                with self.assertRaises(ToolCleanupUnknownError):
                    server.close()
                self.assertFalse(server.cleanup_complete)
                self.assertFalse(server._admit())
                release.set()
                worker.join(1)
                self.assertFalse(worker.is_alive())
                server.close()
                self.assertTrue(server.cleanup_complete)
            finally:
                release.set()
                if worker.ident is not None:
                    worker.join(1)
                    self.assertFalse(worker.is_alive())
                server._shutdown_requested.set()
                if server._shutdown_worker.ident is not None:
                    server._shutdown_worker.join(1)
                    self.assertFalse(server._shutdown_worker.is_alive())

    def test_loopback_http_servers_never_call_getfqdn(self):
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import patch
        from dispatcher_sdk.agents import ApplicationSpec
        from dispatcher_sdk.agents.host import AgentServer
        from dispatcher_sdk.agents.proxy import MeteredProxy

        with patch('socket.getfqdn', side_effect=AssertionError('unexpected getfqdn')):
            try:
                tool_server = ToolServer([{'name': 'example'}], lambda name, arguments: None, lambda: True, time.time() + 10)
            except PermissionError as exc:
                self.skipTest('loopback sockets unavailable: ' + str(exc))
            try:
                self.assertEqual(tool_server._server.server_name, '127.0.0.1')
            finally:
                tool_server.close()

            proxy = MeteredProxy('http://127.0.0.1:9', 'secret', SimpleNamespace(), time.time() + 10)
            try:
                self.assertEqual(proxy._server.server_name, '127.0.0.1')
            finally:
                proxy.close()

            spec = ApplicationSpec(
                {'worker': {'trigger': {'mode': 'call'}}},
                defaults={'runtime': {'model': 'synthetic/model'}},
            )
            with tempfile.TemporaryDirectory() as tmp:
                host = AgentServer(spec, state_dir=os.path.join(tmp, 'state'))
                try:
                    self.assertEqual(host.http.server_name, '127.0.0.1')
                finally:
                    host.close()


if __name__ == '__main__':
    unittest.main()
