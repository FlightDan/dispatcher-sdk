import socket
import sys
import threading
import time
import unittest
import http.client
from unittest.mock import patch

from dispatcher_sdk.agents.proxy import MeteredProxy, ProxyCleanupUnknownError, _OwnedServer


# Unstarted attempts have unknown ownership and must outlive the test.
_UNKNOWN_OWNERS = []


def _dispose(owners, action):
    """Bound fixture cleanup; keep both failures and all owners on uncertainty."""
    primary = sys.exc_info()[1]
    record = {'owners': owners, 'primary': primary, 'errors': []}
    _UNKNOWN_OWNERS.append(record)
    def run():
        try:
            action()
        except BaseException as error:
            record['errors'].append(error)
    try:
        closer = threading.Thread(target=run, daemon=True)
        record['closer'] = closer
        closer.start()
        closer.join(5)
        if closer.is_alive():
            raise TimeoutError('fixture cleanup remains active')
        if record['errors']:
            raise record['errors'][0]
    except BaseException as error:
        record['cleanup_error'] = error
        if primary is None or (isinstance(primary, Exception) and not isinstance(error, Exception)):
            raise
    else:
        _UNKNOWN_OWNERS.remove(record)
        if owners in _UNKNOWN_OWNERS:
            _UNKNOWN_OWNERS.remove(owners)


def _join_exact(thread):
    # Unknown start is not proof of absence; leave its owners retained.
    if thread.ident is None or thread is threading.current_thread():
        raise RuntimeError('fixture thread start is unconfirmed')
    thread.join(3)
    if thread.is_alive():
        raise TimeoutError('fixture thread remains active')


class _Context:
    def cancelled(self):
        return False

    def charge_turn(self):
        pass


class ProxyWorkerStartOwnershipTests(unittest.TestCase):
    def test_late_connect_and_failed_close_remain_owned(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._closed, proxy.context = False, _Context()
        proxy._condition = threading.Condition()
        proxy._io_threads = set()
        proxy._connections = set()
        proxy._connection_workers = {}
        proxy._connection_closers = {}
        proxy._connection_close_errors = {}
        proxy._connection_cleanup_failures = {}
        proxy._connection_close_sockets = {}
        proxy._connection_close_responses = {}
        proxy._connection_close_pending = {}
        proxy._connection_responses = {}
        proxy._response_acquisitions = {}
        proxy.deadline = time.time() + 10
        entered, release = threading.Event(), threading.Event()
        marker = RuntimeError('late close failed')
        class Connection:
            def __init__(self):
                self.sockets = []
                self.calls = 0
                self.sock = None
            def close(self):
                self.calls += 1
                if self.calls == 1:
                    self.sock = None  # Like HTTPConnection, detach before failure.
                    raise marker
        connection = Connection()
        proxy._connections.add(connection)
        proxy._connection_workers[connection] = set()
        errors = []
        def connect():
            entered.set()
            release.wait(10)
            connection.sockets.extend(socket.socketpair())
            connection.sock = connection.sockets[0]
        def request():
            try:
                proxy.wait_io(connect, connection=connection)
            except BaseException as exc:
                errors.append(exc)
        requester = threading.Thread(target=request, daemon=True)
        owners = [proxy, connection, release, requester, errors]
        _UNKNOWN_OWNERS.append(owners)
        try:
            requester.start()
            self.assertTrue(entered.wait(3))
            proxy._closed = True
            requester.join(2)
            self.assertFalse(requester.is_alive())
            self.assertEqual(connection.calls, 0)
            proxy._close_connection(connection)  # Handler's initial close.
            self.assertEqual(connection.calls, 0)  # Connect still owns it.
            self.assertIn(connection, proxy._connections)
            closer = proxy._connection_closers[connection]
            owners.append(closer)
            release.set()
            closer.join(3)
            self.assertFalse(closer.is_alive())
            self.assertIs(proxy._connection_close_errors[connection], marker)
            self.assertIn(connection.sockets[0], proxy._connection_close_sockets[connection])
            self.assertIn(connection, proxy._connections)
            proxy._close_connection(connection)
            self.assertEqual(connection.calls, 1)  # No second closer or no-op retry.
            self.assertEqual(len(connection.sockets), 2)
        finally:
            release.set()
            def cleanup():
                _join_exact(requester)
                closer = proxy._connection_closers.get(connection)
                if closer is not None:
                    _join_exact(closer)
                for worker in tuple(proxy._connection_workers.get(connection, ())):
                    _join_exact(worker)
                for sock in connection.sockets:
                    sock.close()
            _dispose(owners, cleanup)

    def test_rejected_connection_does_not_register_unstarted_io(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._closed, proxy.context = False, _Context()
        proxy._condition = threading.Condition()
        proxy._io_threads = set()
        proxy._connection_workers = {}
        proxy._connection_closers = {}
        proxy.deadline = time.time() + 10
        with self.assertRaises(ProxyCleanupUnknownError):
            proxy.wait_io(lambda: None, connection=object())
        self.assertEqual(proxy._io_threads, set())

    def test_failed_connection_close_retains_exact_owner_and_exception(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._condition = threading.Condition()
        marker = RuntimeError('response close failed')
        class Response:
            def close(self):
                raise marker
        response = Response()
        class Connection:
            def __init__(self, sock):
                self.sock = sock
                self._HTTPConnection__response = response
            def close(self):
                if self.sock is not None:
                    self.sock = None
                    self._HTTPConnection__response = None
                    response.close()
        sock, peer = socket.socketpair()
        connection = Connection(sock)
        proxy._connections = {connection}
        proxy._connection_workers = {connection: set()}
        proxy._connection_closers = {}
        proxy._connection_close_errors = {}
        proxy._connection_cleanup_failures = {}
        proxy._connection_close_sockets = {}
        proxy._connection_close_responses = {}
        proxy._connection_close_pending = {}
        proxy._connection_responses = {}
        proxy._response_acquisitions = {}
        owners = [proxy, connection, sock, peer, response]
        _UNKNOWN_OWNERS.append(owners)
        try:
            proxy._close_connection(connection)
            closer = proxy._connection_closers[connection]
            closer.join(3)
            self.assertFalse(closer.is_alive())
            proxy._close_connection(connection)  # A second closer is prohibited.
            self.assertIs(proxy._connection_close_errors[connection], marker)
            self.assertIn(sock, proxy._connection_close_sockets[connection])
            self.assertIn(response, proxy._connection_close_responses[connection])
            self.assertIn(connection, proxy._connections)
        finally:
            def cleanup():
                closer = proxy._connection_closers.get(connection)
                if closer is not None:
                    _join_exact(closer)
                sock.close()
                peer.close()
            _dispose(owners, cleanup)

    def test_deferred_close_failure_retains_detached_socket(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._condition = threading.Condition()
        proxy._connection_close_errors = {}
        proxy._connection_cleanup_failures = {}
        proxy._connection_close_sockets = {}
        proxy._connection_close_responses = {}
        proxy._connection_close_pending = {}
        proxy._connection_responses = {}
        proxy._response_acquisitions = {}
        proxy._connection_closers = {}
        release, entered = threading.Event(), threading.Event()
        marker = RuntimeError('deferred close failed')
        sock, peer = socket.socketpair()
        class Connection:
            def __init__(self):
                self.sock, self.calls = None, 0
            def close(self):
                self.calls += 1
                if self.calls == 1:
                    self.sock = None
                    raise marker
        connection = Connection()
        proxy._connections = {connection}
        def run():
            entered.set()
            release.wait(10)
            connection.sock = sock
        worker = threading.Thread(target=run, daemon=True)
        worker._proxy_entered = entered
        proxy._connection_workers = {connection: {worker}}
        owners = [proxy, worker, release, sock, peer]
        _UNKNOWN_OWNERS.append(owners)
        try:
            worker.start()
            self.assertTrue(entered.wait(2))
            proxy._close_connection(connection)
            closer = proxy._connection_closers[connection]
            owners.append(closer)
            release.set()
            closer.join(3)
            self.assertFalse(closer.is_alive())
            self.assertIs(proxy._connection_close_errors[connection], marker)
            self.assertIn(sock, proxy._connection_close_sockets[connection])
            proxy._close_connection(connection)  # No retry or competing closer.
            self.assertIn(connection, proxy._connections)
            self.assertIs(proxy._connection_close_errors[connection], marker)
        finally:
            release.set()
            def cleanup():
                _join_exact(worker)
                closer = proxy._connection_closers.get(connection)
                if closer is not None:
                    _join_exact(closer)
                sock.close()
                peer.close()
            _dispose(owners, cleanup)

    def test_detached_responses_are_owned_even_after_waiter_timeout(self):
        for late, fail_close in ((False, False), (True, False), (True, True)):
            with self.subTest(late=late, fail_close=fail_close):
                proxy = MeteredProxy.__new__(MeteredProxy)
                proxy._closed, proxy.context = False, _Context()
                proxy._condition = threading.Condition()
                proxy._io_threads = set()
                proxy._connection_closers = {}
                proxy._connection_close_errors = {}
                proxy._connection_cleanup_failures = {}
                proxy._connection_close_sockets = {}
                proxy._connection_close_responses = {}
                proxy._connection_close_pending = {}
                proxy._response_acquisitions = {}
                proxy.deadline = time.time() + 10
                gate, entered = threading.Event(), threading.Event()
                marker = RuntimeError('response close failed')
                class Response:
                    will_close = True
                    def __init__(self): self.calls = 0
                    def close(self):
                        self.calls += 1
                        if fail_close: raise marker
                response = Response()
                class Connection:
                    sock = None
                    def getresponse(self):
                        entered.set()
                        gate.wait(5)
                        return response
                    def close(self): pass
                connection = Connection()
                proxy._connections = {connection}
                proxy._connection_workers = {connection: set()}
                proxy._connection_responses = {connection: set()}
                outcomes = []
                def request():
                    try:
                        outcomes.append(proxy.wait_io(lambda: proxy._get_owned_response(connection),
                                                      connection=connection))
                    except BaseException as exc:
                        outcomes.append(exc)
                waiter = threading.Thread(target=request, daemon=True)
                owners = [proxy, connection, response, gate, waiter, outcomes]
                _UNKNOWN_OWNERS.append(owners)
                try:
                    waiter.start()
                    self.assertTrue(entered.wait(2))
                    if late:
                        proxy._closed = True
                        waiter.join(2)
                        self.assertFalse(waiter.is_alive())
                        self.assertIsInstance(outcomes[0], TimeoutError)
                        proxy._close_connection(connection)
                        self.assertEqual(response.calls, 0)
                    gate.set()
                    waiter.join(2)
                    self.assertFalse(waiter.is_alive())
                    if not late:
                        self.assertIs(outcomes[0], response)
                        self.assertIn(response, proxy._connection_responses[connection])
                        proxy._close_connection(connection)
                    closer = proxy._connection_closers[connection]
                    owners.append(closer)
                    closer.join(3)
                    self.assertFalse(closer.is_alive())
                    self.assertEqual(response.calls, 1)
                    if fail_close:
                        self.assertIs(proxy._connection_close_errors[connection], marker)
                        self.assertIn(response, proxy._connection_responses[connection])
                        self.assertIn(connection, proxy._connections)
                    else:
                        self.assertNotIn(connection, proxy._connections)
                finally:
                    gate.set()
                    def cleanup():
                        _join_exact(waiter)
                        closer = proxy._connection_closers.get(connection)
                        if closer is not None:
                            _join_exact(closer)
                        for worker in tuple(proxy._connection_workers.get(connection, ())):
                            _join_exact(worker)
                    _dispose(owners, cleanup)

    def test_stdlib_persistent_response_is_closed_once(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._condition = threading.Condition()
        proxy._connection_close_pending = {}
        proxy._connection_close_errors = {}
        proxy._connection_cleanup_failures = {}
        proxy._connection_close_sockets = {}
        proxy._connection_close_responses = {}
        proxy._response_acquisitions = {}
        owners = [proxy]
        _UNKNOWN_OWNERS.append(owners)
        connection = client = peer = None
        acquisition_pending = False
        try:
            acquisition_pending = True
            client, peer = socket.socketpair()
            owners.extend((client, peer))
            acquisition_pending = False
            connection = http.client.HTTPConnection('fixture.invalid')
            owners.append(connection)
            connection.sock = client
            proxy._connection_responses = {connection: set()}
            connection.request('GET', '/')
            peer.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata')
            response = proxy._get_owned_response(connection)
            self.assertFalse(response.will_close)
            calls = []
            original_close = response.close
            def close():
                calls.append(1)
                original_close()
            response.close = close
            proxy._close_owned_connection(connection)
            self.assertEqual(calls, [1])
            self.assertTrue(response.closed)
        finally:
            def cleanup():
                if acquisition_pending:
                    raise RuntimeError('fixture socket acquisition is unconfirmed')
                if connection is not None:
                    connection.close()
                if client is not None:
                    client.close()
                if peer is not None:
                    peer.close()
            _dispose(owners, cleanup)

    def test_connection_failure_still_closes_detached_response(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._condition = threading.Condition()
        proxy._connection_close_pending = {}
        proxy._connection_close_errors = {}
        proxy._connection_cleanup_failures = {}
        proxy._connection_close_sockets = {}
        proxy._connection_close_responses = {}
        connection_error = RuntimeError('connection close')
        response_error = KeyboardInterrupt('response close')
        class Response:
            def close(self): raise response_error
        response = Response()
        class Connection:
            sock = None
            def close(self): raise connection_error
        connection = Connection()
        proxy._connection_responses = {connection: {response}}
        with self.assertRaises(KeyboardInterrupt) as caught:
            proxy._close_owned_connection(connection)
        self.assertIs(caught.exception, response_error)
        self.assertEqual(proxy._connection_cleanup_failures[connection],
                         [connection_error, response_error])
        self.assertIn(response, proxy._connection_responses[connection])

    def test_failed_socket_shutdown_retains_exact_socket(self):
        from socketserver import TCPServer
        owner = MeteredProxy.__new__(MeteredProxy)
        owner._condition = threading.Condition()
        owner._handler_requests = {}
        request = object()
        owner._requests = {request}
        server = _OwnedServer.__new__(_OwnedServer)
        server.owner = owner
        marker = RuntimeError('socket close failed')
        with patch.object(TCPServer, 'shutdown_request', side_effect=marker):
            with self.assertRaises(RuntimeError) as caught:
                server.shutdown_request(request)
        self.assertIs(caught.exception, marker)
        self.assertIn(request, owner._requests)

    def test_io_started_then_start_raises_preserves_live_owner(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._closed, proxy.context = False, _Context()
        proxy._condition = threading.Condition()
        proxy._io_threads = set()
        proxy.deadline = time.time() + 10
        entered, release = threading.Event(), threading.Event()
        owners = [proxy, release]
        _UNKNOWN_OWNERS.append(owners)
        original = threading.Thread.start
        marker = RuntimeError('injected post-start failure')
        def start(thread):
            result = original(thread)
            if getattr(thread, '_proxy_entered', None) is not None:
                raise marker
            return result
        try:
            with patch.object(threading.Thread, 'start', start):
                with self.assertRaises(RuntimeError) as caught:
                    proxy.wait_io(lambda: (entered.set(), release.wait(10)))
            self.assertIs(caught.exception, marker)
            self.assertTrue(entered.wait(5))
            worker = next(iter(proxy._io_threads))
            self.assertTrue(worker.is_alive())
            release.set()
            worker.join(5)
            self.assertFalse(worker.is_alive())
            from dispatcher_sdk.agents.proxy import _worker_exited
            self.assertTrue(_worker_exited(worker))
        finally:
            release.set()
            def cleanup():
                for worker in tuple(proxy._io_threads):
                    _join_exact(worker)
            _dispose(owners, cleanup)

    def test_io_start_exception_retains_exact_unstarted_owner(self):
        proxy = MeteredProxy.__new__(MeteredProxy)
        proxy._closed, proxy.context = False, _Context()
        proxy._condition = threading.Condition()
        proxy._io_threads = set()
        proxy.deadline = time.time() + 10
        marker = KeyboardInterrupt()
        _UNKNOWN_OWNERS.append(proxy)
        with patch.object(threading.Thread, 'start', side_effect=marker):
            with self.assertRaises(KeyboardInterrupt) as caught:
                proxy.wait_io(lambda: None)
        self.assertIs(caught.exception, marker)
        self.assertEqual(len(proxy._io_threads), 1)
        owner = next(iter(proxy._io_threads))
        self.assertFalse(owner._proxy_entered.is_set())
        self.assertFalse(owner.is_alive())
        from dispatcher_sdk.agents.proxy import _worker_exited
        self.assertFalse(_worker_exited(owner))

    def test_real_handler_started_then_start_raises_remains_owned(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError:
            self.skipTest('loopback unavailable')
        entered, release = threading.Event(), threading.Event()
        class Context(_Context):
            def charge_turn(self):
                entered.set()
                release.wait(10)
        proxy = MeteredProxy('https://provider.example/v1', 'key', Context(), time.time() + 30)
        owners = [proxy, release]
        _UNKNOWN_OWNERS.append(owners)
        original = threading.Thread.start
        marker = RuntimeError('injected post-start failure')
        captured = []
        start_failure_reached = threading.Event()
        def start(thread):
            result = original(thread)
            if getattr(getattr(thread, '_target', None), '__qualname__', '') == '_OwnedServer.process_request.<locals>.run':
                captured.append(thread)
                try:
                    raise marker
                finally:
                    start_failure_reached.set()
            return result
        client = None
        try:
            with patch.object(threading.Thread, 'start', start):
                client = socket.create_connection(('127.0.0.1', proxy._server.server_port), timeout=5)
                owners.append(client)
                client.sendall(('POST /chat/completions HTTP/1.1\r\nHost: localhost\r\n'
                    'Authorization: Bearer ' + proxy.token + '\r\nContent-Length: 2\r\n\r\n{}').encode())
                deadline = time.monotonic() + 5
                self.assertTrue(entered.wait(max(0, deadline - time.monotonic())))
                self.assertTrue(start_failure_reached.wait(max(0, deadline - time.monotonic())),
                                'post-start failure was not injected')
            self.assertEqual(len(captured), 1)
            with proxy._condition:
                self.assertIn(captured[0], proxy._handler_requests)
            with self.assertRaises(ProxyCleanupUnknownError):
                proxy.close()
            self.assertFalse(proxy.cleanup_complete)
            release.set()
            proxy.close()
            self.assertTrue(proxy.cleanup_complete)
            self.assertFalse(captured[0].is_alive())
        finally:
            release.set()
            def cleanup():
                if client is not None:
                    client.close()
                # Only inspect the property after this bounded cleanup owner
                # returned from close; a live closer keeps the fixture retained.
                proxy.close()
                if not proxy.cleanup_complete:
                    raise RuntimeError('proxy cleanup remains unconfirmed')
            _dispose(owners, cleanup)


if __name__ == '__main__':
    unittest.main()
