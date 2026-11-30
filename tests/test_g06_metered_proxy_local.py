"""Actual SDK proxy, synthetic loopback upstream; no model or database."""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
import unittest
from urllib.parse import urlsplit
from types import SimpleNamespace

from dispatcher_sdk.agents.proxy import MeteredProxy
from scripts.g06_native_identity_observer import NativeIdentityObserver
from scripts.g06_proxy_observer import ProxyObservation, instrumented_proxy


GOOD = (b'data: {"id":"local","object":"chat.completion.chunk","choices":'
        b'[{"index":0,"delta":{"content":"synthetic"},"finish_reason":"stop"}]}\n\n'
        b'data: [DONE]\n\n')


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *args):
        pass
    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        body = self.server.body
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()


class MeteredProxyLocalTests(unittest.TestCase):
    def case(self, body):
        upstream = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        upstream.daemon_threads = True
        upstream.body = body
        thread = threading.Thread(target=upstream.serve_forever)
        thread.start()
        proxy = None
        try:
            deadline = time.time() + 10
            inv = 'a' * 32
            identity = {'invocation_id': inv, 'execution_id': 'agent:' + inv, 'lease_id': 'b' * 32,
                        'attempt': 1, 'fence': 2, 'effect_id': 'runtime:' + inv,
                        'deadline': deadline, 'operation_id': 'c' * 32}
            charges = []
            context = SimpleNamespace(prepare_native=lambda: dict(identity, capability='synthetic'),
                                      authorize_native=lambda _: None,
                                      cancelled=lambda: False,
                                      charge_turn=lambda: charges.append(1))
            wrapped = NativeIdentityObserver(context, inv)
            observation = ProxyObservation(wrapped)
            wrapped._g06_proxy_observation = observation
            proxy = instrumented_proxy(MeteredProxy)(
                'http://127.0.0.1:' + str(upstream.server_port), 'synthetic', wrapped, deadline)
            wrapped.prepare_native()
            wrapped.authorize_native(identity['operation_id'])
            address = urlsplit(proxy.base_url)
            client = http.client.HTTPConnection(address.hostname, address.port, timeout=5)
            try:
                client.request('POST', '/chat/completions', body=b'{}',
                               headers={'Authorization': 'Bearer ' + proxy.token, 'Content-Type': 'application/json'})
                response = client.getresponse()
                self.assertEqual(response.status, 200)
                self.assertEqual(response.read(), body)
            finally:
                client.close()
            proxy.close()
            self.assertTrue(proxy.cleanup_complete)
            self.assertEqual(charges, [1])
            return observation.snapshot(dict(identity, tree_cleanup='confirmed'))
        finally:
            try:
                if proxy is not None and not proxy.cleanup_complete:
                    proxy.close()
            finally:
                upstream.shutdown()
                upstream.server_close()
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())

    def test_real_proxy_observes_complete_synthetic_stream(self):
        self.assertTrue(self.case(GOOD)['operation_has_model_response'])

    def test_real_proxy_rejects_truncated_synthetic_stream(self):
        self.assertFalse(self.case(GOOD.replace(b'data: [DONE]\n\n', b''))['operation_has_model_response'])


if __name__ == '__main__':
    unittest.main()
