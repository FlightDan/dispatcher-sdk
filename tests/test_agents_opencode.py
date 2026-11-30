import _socket
import io
import json
import socket
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from dispatcher_sdk.agents import bridge, proxy as proxy_module
from dispatcher_sdk.agents.opencode import (OpenCodeAdapter, OpenCodeConfigurationError,
                                            OpenCodeUnsupportedBudgetError, _safe_agent_error)
from dispatcher_sdk.agents.proxy import MeteredProxy, ProxyCleanupUnknownError
from dispatcher_sdk.agents.runtime import RuntimeRequest


class Context:
    tool_endpoint = tool_token = None
    def __init__(self):
        self.events = []
    def cancelled(self):
        return False
    def bind_session(self, session_id):
        self.events.append(('session', session_id))
    def charge_turn(self):
        self.events.append('charge')


class OpenCodeTests(unittest.TestCase):
    def request(self, root, model='provider/model'):
        return RuntimeRequest('inv', 'agent', {'runtime': {'model': model}, 'tools': {}},
                              'prompt', {}, root, root / 'state', None, time.time() + 20)

    def test_unsupported_provider_fails_before_start(self):
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
                patch('subprocess.Popen') as popen, patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy:
            with self.assertRaises(OpenCodeConfigurationError):
                OpenCodeAdapter().execute(self.request(Path(root)), Context())
            popen.assert_not_called()
            proxy.assert_not_called()

    def test_model_required_before_process_start(self):
        with tempfile.TemporaryDirectory() as root, patch('subprocess.Popen') as popen:
            with self.assertRaises(OpenCodeConfigurationError):
                OpenCodeAdapter().execute(self.request(Path(root), None), Context())
            popen.assert_not_called()

    def test_token_budget_is_rejected_before_external_execution(self):
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
                patch('subprocess.Popen') as popen, patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy:
            request = self.request(Path(root))
            request.config['budget'] = {'tokens': 1}
            context = Context()
            with self.assertRaises(OpenCodeUnsupportedBudgetError):
                OpenCodeAdapter().execute(request, context)
            self.assertEqual(context.events, [])
            popen.assert_not_called()
            proxy.assert_not_called()

    def test_bridge_forwards_tool_arguments(self):
        with patch.object(bridge, '_forward', return_value={'answer': 3}) as forward:
            result = bridge._handle({'method': 'tools/call', 'params': {'name': 'sum', 'arguments': {'a': 3}}})
        forward.assert_called_once_with('/call', {'name': 'sum', 'arguments': {'a': 3}})
        self.assertIn('answer', result['content'][0]['text'])

    def test_proxy_charges_each_post_and_hides_upstream_key(self):
        context = Context()
        captured = {}
        server = MagicMock(server_port=5555)
        def make_server(address, handler, owner):
            captured['handler'] = handler
            return server
        response = MagicMock(status=200)
        response.getheader.return_value = 'text/event-stream'
        response.read1.side_effect = [b'data: ok\n\n', b'']
        upstream = MagicMock(sock=None)
        upstream.getresponse.return_value = response
        with patch('dispatcher_sdk.agents.proxy._OwnedServer', side_effect=make_server), \
             patch('dispatcher_sdk.agents.proxy.HTTPSConnection', return_value=upstream):
            proxy = MeteredProxy('https://provider.example/v1', 'upstream-secret', context, time.time() + 20)
            handler = captured['handler'].__new__(captured['handler'])
            handler.headers = {'Authorization': 'Bearer ' + proxy.token, 'Content-Length': '2'}
            handler.path = '/chat/completions'
            handler.rfile, handler.wfile = io.BytesIO(b'{}'), io.BytesIO()
            handler.connection = MagicMock()
            handler.send_response = MagicMock()
            handler.send_header = MagicMock()
            handler.end_headers = MagicMock()
            handler.do_POST()
            self.assertEqual(context.events, ['charge'])
            args, kwargs = upstream.request.call_args
            self.assertEqual(args[:2], ('POST', '/v1/chat/completions'))
            self.assertEqual(kwargs['headers']['Authorization'], 'Bearer upstream-secret')
            self.assertNotEqual(proxy.token, 'upstream-secret')
            self.assertEqual(handler.wfile.getvalue(), b'data: ok\n\n')
            proxy.close()
            self.assertTrue(proxy.cleanup_complete)

    def test_proxy_budget_denial_stops_forwarding(self):
        context = Context()
        def deny():
            raise RuntimeError('budget exhausted')
        context.charge_turn = deny
        captured = {}
        server = MagicMock(server_port=5555)
        def make_server(address, handler, owner):
            captured['handler'] = handler
            return server
        with patch('dispatcher_sdk.agents.proxy._OwnedServer', side_effect=make_server), \
                patch('dispatcher_sdk.agents.proxy.HTTPSConnection') as upstream:
            proxy = MeteredProxy('https://provider.example/v1', 'key', context, time.time() + 20)
            handler = captured['handler'].__new__(captured['handler'])
            handler.headers = {'Authorization': 'Bearer ' + proxy.token, 'Content-Length': '2'}
            handler.path = '/chat/completions'
            handler.rfile, handler.connection = io.BytesIO(b'{}'), MagicMock()
            handler.send_response, handler.send_header, handler.end_headers = MagicMock(), MagicMock(), MagicMock()
            handler.do_POST()
            handler.send_response.assert_called_once_with(429)
            upstream.assert_not_called()
            proxy.close()

    def test_anthropic_routes_headers_and_key_isolation(self):
        for base, incoming, expected in [
            ('https://provider.example', '/v1/messages', '/v1/messages'),
            ('https://provider.example/v1', '/messages', '/v1/messages'),
            ('https://provider.example/anthropic', '/v1/messages', '/anthropic/v1/messages'),
        ]:
            with self.subTest(base=base, incoming=incoming):
                context, captured = Context(), {}
                server = MagicMock(server_port=5555)
                def make_server(address, handler, owner):
                    captured['handler'] = handler
                    return server
                response = MagicMock(status=200)
                response.getheader.return_value = 'text/event-stream'
                response.read1.side_effect = [b'data: ok\n\n', b'']
                upstream = MagicMock(sock=None)
                upstream.getresponse.return_value = response
                with patch('dispatcher_sdk.agents.proxy._OwnedServer', side_effect=make_server), \
                     patch('dispatcher_sdk.agents.proxy.HTTPSConnection', return_value=upstream):
                    proxy = MeteredProxy(base, 'private-anthropic-key', context, time.time() + 20, 'anthropic')
                    handler = captured['handler'].__new__(captured['handler'])
                    handler.headers = {'x-api-key': proxy.token, 'Content-Length': '2',
                                       'anthropic-version': '2023-06-01', 'anthropic-beta': 'example-beta',
                                       'Authorization': 'Bearer unwanted', 'Other': 'unwanted'}
                    handler.path = incoming
                    handler.rfile, handler.wfile, handler.connection = io.BytesIO(b'{}'), io.BytesIO(), MagicMock()
                    handler.send_response, handler.send_header, handler.end_headers = MagicMock(), MagicMock(), MagicMock()
                    handler.do_POST()
                    self.assertEqual(context.events, ['charge'])
                    args, kwargs = upstream.request.call_args
                    self.assertEqual(args[:2], ('POST', expected))
                    self.assertEqual(kwargs['headers']['x-api-key'], 'private-anthropic-key')
                    self.assertEqual(kwargs['headers']['anthropic-version'], '2023-06-01')
                    self.assertEqual(kwargs['headers']['anthropic-beta'], 'example-beta')
                    self.assertNotIn('Authorization', kwargs['headers'])
                    self.assertNotIn('Other', kwargs['headers'])
                    self.assertNotIn('private-anthropic-key', repr(handler.send_header.call_args_list))
                    proxy.close()

    def test_anthropic_rejects_other_paths_without_charge(self):
        context, captured = Context(), {}
        server = MagicMock(server_port=5555)
        def make_server(address, handler, owner):
            captured['handler'] = handler
            return server
        with patch('dispatcher_sdk.agents.proxy._OwnedServer', side_effect=make_server), \
             patch('dispatcher_sdk.agents.proxy.HTTPSConnection') as upstream:
            proxy = MeteredProxy('https://provider.example', 'private-key', context, time.time() + 20, 'anthropic')
            handler = captured['handler'].__new__(captured['handler'])
            handler.headers = {'x-api-key': proxy.token}
            handler.path = '/v1/messages/count_tokens'
            handler.send_response, handler.send_header, handler.end_headers = MagicMock(), MagicMock(), MagicMock()
            handler.do_POST()
            handler.send_response.assert_called_once_with(404)
            self.assertEqual(context.events, [])
            upstream.assert_not_called()
            proxy.close()

    def test_environment_provider_resolution_and_explicit_empty(self):
        providers = [
            ('anthropic', 'ANTHROPIC_API_KEY', 'ANTHROPIC_BASE_URL',
             'https://api.anthropic.com/v1', 'anthropic'),
            ('openai', 'OPENAI_API_KEY', 'OPENAI_BASE_URL',
             'https://api.openai.com/v1', 'openai-compatible'),
        ]
        for provider, key_name, url_name, default_url, kind in providers:
            with self.subTest(provider=provider), tempfile.TemporaryDirectory() as root, \
                 patch.dict('os.environ', {key_name: 'host-secret'}, clear=True), \
                 patch('shutil.which', return_value='/fake'), \
                 patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy, \
                 patch.object(OpenCodeAdapter, '_execute_metered', return_value='sentinel') as execute, \
                 patch('subprocess.Popen') as popen:
                request = self.request(Path(root), provider + '/model')
                self.assertEqual(OpenCodeAdapter().execute(request, Context()), 'sentinel')
                self.assertEqual(proxy.call_args.args[0:2], (default_url, 'host-secret'))
                self.assertEqual(proxy.call_args.args[4], kind)
                self.assertEqual(execute.call_args.args[3:5], (provider, 'model'))
                with self.assertRaises(OpenCodeConfigurationError):
                    OpenCodeAdapter(provider_config={}).execute(request, Context())
                popen.assert_not_called()

    def test_explicit_config_selects_only_requested_provider(self):
        providers = {
            'first': {'npm': '@ai-sdk/openai-compatible',
                      'options': {'baseURL': 'https://first.example/v1', 'apiKey': 'first-secret'}},
            'second': {'npm': '@ai-sdk/anthropic',
                       'options': {'baseURL': 'https://second.example/v1', 'apiKey': 'second-secret'}},
        }
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
             patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy, \
             patch.object(OpenCodeAdapter, '_execute_metered', return_value='sentinel'), \
             patch('subprocess.Popen') as popen:
            result = OpenCodeAdapter(provider_config=providers).execute(self.request(Path(root), 'second/model'), Context())
            self.assertEqual(result, 'sentinel')
            self.assertEqual(proxy.call_args.args[0:2], ('https://second.example/v1', 'second-secret'))
            self.assertEqual(proxy.call_args.args[4], 'anthropic')
            popen.assert_not_called()

    def test_error_diagnostics_retain_status_and_redact_sensitive_details(self):
        error = _safe_agent_error({'name': 'APIError', 'data': {'statusCode': 429,
                                  'message': 'Request failed at https://provider/path?token=secret'}},
                                  ('secret', 'local-token'))
        self.assertEqual(error.error_type, 'APIError')
        self.assertEqual(error.code, 429)
        self.assertIn('429', str(error))
        self.assertNotIn('secret', str(error))
        self.assertNotIn('provider', str(error))
        error = _safe_agent_error({'name': 'APIError', 'data': {'message': 'headers: private'}}, (), 502)
        self.assertEqual(error.code, 502)
        self.assertNotIn('private', str(error))

    def test_wait_io_obeys_deadline_during_blocked_upstream(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._closed, proxy.context = False, Context()
        proxy._lock = threading.Lock()
        proxy._condition = threading.Condition(proxy._lock)
        proxy._io_threads = set()
        proxy.deadline = time.time() + .1
        release = threading.Event()
        start = time.monotonic()
        try:
            with self.assertRaises(TimeoutError):
                proxy.wait_io(lambda: release.wait(2))
            self.assertLess(time.monotonic() - start, 1)
        finally:
            release.set()

    def test_delayed_request_cannot_reconnect_after_close(self):
        started, release = threading.Event(), threading.Event()
        sent, captured = [], {}
        class DelayedConnection:
            sock = None
            def __init__(self, *args, **kwargs):
                pass
            def connect(self):
                sent.append('connect')
            def request(self, *args, **kwargs):
                started.set()
                release.wait(5)
                self.connect()
                sent.append('post')
            def close(self):
                pass
        server = MagicMock(server_port=5555)
        def make_server(address, handler, owner):
            captured['handler'] = handler
            return server
        with patch('dispatcher_sdk.agents.proxy._OwnedServer', side_effect=make_server), \
             patch('dispatcher_sdk.agents.proxy.HTTPSConnection', DelayedConnection):
            proxy = MeteredProxy('https://provider.example/v1', 'key', Context(), time.time() + 20)
            handler = captured['handler'].__new__(captured['handler'])
            handler.headers = {'Authorization': 'Bearer ' + proxy.token, 'Content-Length': '2'}
            handler.path = '/chat/completions'
            handler.rfile, handler.wfile, handler.connection = io.BytesIO(b'{}'), io.BytesIO(), MagicMock()
            handler.send_response, handler.send_header, handler.end_headers = MagicMock(), MagicMock(), MagicMock()
            call = threading.Thread(target=handler.do_POST)
            call.start()
            self.assertTrue(started.wait(1))
            try:
                with self.assertRaises(ProxyCleanupUnknownError):
                    proxy.close()
            finally:
                release.set()
                call.join(2)
            proxy.close()
            self.assertEqual(sent, ['connect'])

    def test_windows_proxy_close_reaps_socket_detached_during_shutdown(self):
        try:
            upstream, peer = socket.socketpair()
        except PermissionError as exc:
            self.skipTest(f'local socket pair denied: {exc}')

        class DetachingSocket(socket.socket):
            def shutdown(self, how):
                super().shutdown(how)
                # Model HTTPConnection detaching before its socket close finishes.
                connection.sock = None
                proxy._close_connection(connection)

        with upstream, peer, DetachingSocket(fileno=upstream.detach()) as sock, sock.makefile('rb'), \
                patch.object(proxy_module, '_OwnedServer', return_value=MagicMock(server_port=5555)), \
                patch.object(proxy_module, 'os', SimpleNamespace(name='nt')), \
                patch.object(proxy_module, '_socket', _socket, create=True):
            proxy = MeteredProxy('https://provider.example/v1', 'key', Context(), time.time() + 20)
            connection = HTTPConnection('provider.example')
            connection.sock = sock
            with proxy._condition:
                proxy._connections.add(connection)
                proxy._connection_workers[connection] = set()
                proxy._connection_responses[connection] = set()
            self.assertTrue(proxy._server_entered.wait(1))
            self.assertTrue(proxy._shutdown_entered.wait(1))
            proxy.close()
            self.assertIsNone(connection.sock)
            self.assertTrue(proxy.cleanup_complete)
            self.assertEqual(sock.fileno(), -1)

    def test_real_proxy_close_reports_stalled_charge_and_prevents_forwarding(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        started, release = threading.Event(), threading.Event()
        context = Context()
        def stalled_charge():
            started.set()
            if not release.wait(10):
                raise TimeoutError("test charge gate timed out")
        context.charge_turn = stalled_charge
        with patch('dispatcher_sdk.agents.proxy.HTTPSConnection') as upstream:
            connect = upstream.return_value.connect
            proxy = MeteredProxy('https://provider.example/v1', 'key', context, time.time() + 30)
            client = None
            try:
                client = socket.create_connection(('127.0.0.1', proxy._server.server_port), timeout=5)
                request = ('POST /chat/completions HTTP/1.1\r\nHost: localhost\r\n'
                    'Authorization: Bearer ' + proxy.token + '\r\nContent-Length: 2\r\n\r\n{}')
                client.sendall(request.encode())
                self.assertTrue(started.wait(5))
                start = time.monotonic()
                with self.assertRaises(ProxyCleanupUnknownError):
                    proxy.close()
                self.assertLess(time.monotonic() - start, 3.5)
                self.assertFalse(proxy.cleanup_complete)
                connect.assert_not_called()
                upstream.return_value.request.assert_not_called()
                release.set()
                proxy.close()
                self.assertTrue(proxy.cleanup_complete)
                connect.assert_not_called()
                upstream.return_value.request.assert_not_called()
            finally:
                release.set()
                if client is not None:
                    client.close()
                if not proxy.cleanup_complete:
                    proxy.close()

    def test_real_proxy_close_interrupts_incomplete_headers(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        with patch('dispatcher_sdk.agents.proxy.HTTPSConnection') as upstream:
            proxy = MeteredProxy('https://provider.example/v1', 'key', Context(), time.time() + 30)
            client = None
            try:
                client = socket.create_connection(('127.0.0.1', proxy._server.server_port), timeout=5)
                client.sendall(b'POST /chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization:')
                deadline = time.monotonic() + 5
                handlers = []
                while time.monotonic() < deadline:
                    with proxy._condition:
                        handlers = list(proxy._handler_requests)
                    if handlers and handlers[0].is_alive():
                        break
                    time.sleep(.01)
                self.assertTrue(handlers and handlers[0].is_alive(), 'no accepted handler')
                proxy.close()
                self.assertTrue(proxy.cleanup_complete)
                self.assertTrue(all(not worker.is_alive() for worker in handlers))
                upstream.assert_not_called()
            finally:
                if client is not None:
                    client.close()
                if not proxy.cleanup_complete:
                    proxy.close()

    def test_proxy_stalled_server_shutdown_is_bounded_and_retryable(self):
        proxy = MeteredProxy('https://provider.example/v1', 'key', Context(), time.time() + 30)
        release = threading.Event()
        entered = threading.Event()
        original = proxy._server.shutdown
        def stalled_shutdown():
            entered.set()
            release.wait(10)
            original()
        try:
            with patch.object(proxy._server, 'shutdown', stalled_shutdown):
                start = time.monotonic()
                with self.assertRaises(ProxyCleanupUnknownError):
                    proxy.close()
                self.assertTrue(entered.is_set())
                self.assertLess(time.monotonic() - start, 3)
                self.assertFalse(proxy.cleanup_complete)
                release.set()
                proxy.close()
                self.assertTrue(proxy.cleanup_complete)
        finally:
            release.set()
            proxy.close()

    def test_error_extracts_nested_provider_failure_without_account_or_url(self):
        body = {'error': {'code': 'InvalidSubscription',
                          'message': 'Your account (123456) has no valid CodingPlan subscription. '
                                     'See https://example.test/path?token=secret Request id: req123'}}
        for wrapper in ({'responseBody': json.dumps(body)}, {'message': 'Bad Request: ' + json.dumps(body)}):
            wrapper['statusCode'] = 400
            error = _safe_agent_error({'name': 'APIError', 'data': wrapper}, ('secret',))
            self.assertEqual(error.code, 400)
            self.assertEqual(error.provider_code, 'InvalidSubscription')
            self.assertIn('no valid CodingPlan subscription', str(error))
            for sensitive in ('123456', 'example.test', 'secret', 'req123'):
                self.assertNotIn(sensitive, str(error))


if __name__ == '__main__':
    unittest.main()
