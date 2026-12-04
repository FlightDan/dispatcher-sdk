"""Invocation-scoped, request-metered proxy for OpenAI-compatible APIs."""
from http.client import HTTPConnection, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import os
import queue
import socket
import socketserver
if os.name == 'nt':
    import _socket
import secrets
import sys
import threading
import time
from urllib.parse import urlsplit

_MAX_BODY = 16 * 1024 * 1024
_STDLIB_SOCKET_ACCEPT = socket.socket.accept


class ProxyCleanupUnknownError(RuntimeError):
    """An owned proxy I/O worker has not yet settled; close may be retried."""


def validate_proxy_configuration(base_url, api_key, provider_type):
    """Validate provider configuration without acquiring proxy resources."""
    if not isinstance(base_url, str):
        raise ValueError('invalid provider endpoint')
    url = urlsplit(base_url)
    if (url.scheme not in ('http', 'https') or not url.hostname or url.username or url.password
            or url.query or url.fragment or not isinstance(api_key, str) or not api_key):
        raise ValueError('invalid provider endpoint or API key')
    if provider_type not in ('openai-compatible', 'anthropic'):
        raise ValueError('unsupported provider type')
    return url


class _ProxyStartup:
    """Retain unknown acquisition until its exact proxy has been attached."""
    def __init__(self):
        self._lock = threading.Lock()
        self._proxy = None

    def attach(self, proxy):
        with self._lock:
            if self._proxy is proxy:
                return
            if self._proxy is not None:
                raise RuntimeError('proxy startup already attached')
            self._proxy = proxy

    @property
    def cleanup_complete(self):
        with self._lock:
            proxy = self._proxy
        return proxy is not None and proxy.cleanup_complete is True

    def close(self):
        with self._lock:
            proxy = self._proxy
        if proxy is None:
            raise ProxyCleanupUnknownError('proxy startup cleanup is unconfirmed')
        proxy.close()


_FALLBACK_STARTUPS = set()
_FALLBACK_STARTUPS_LOCK = threading.Lock()


def _worker_exited(worker):
    # A failed Thread.start() may still have launched its target.  Neither an
    # absent ident nor is_alive() alone proves that an attempted start failed.
    return worker._proxy_entered.is_set() and not worker.is_alive()


class _OwnedServer(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False

    def __init__(self, address, handler, owner):
        self.owner = owner
        super().__init__(address, handler)

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = port

    def handle_error(self, request, client_address):
        pass

    def get_request(self):
        # Keep an uncertain acquisition visible even if interrupted between
        # accept() and publishing the returned socket, while rolling back
        # _accept_pending when the accept syscall itself fails with OSError.
        with self.owner._condition:
            if self.owner._closed:
                raise OSError('proxy closed')
            self.owner._accept_pending = True
        if socket.socket.accept is not _STDLIB_SOCKET_ACCEPT:
            request, address = super().get_request()
        else:
            try:
                fd, address = self.socket._accept()
            except OSError:
                with self.owner._condition:
                    self.owner._accept_pending = False
                    self.owner._condition.notify_all()
                raise
            request = socket.socket(self.socket.family, self.socket.type,
                                    self.socket.proto, fileno=fd)
            if socket.getdefaulttimeout() is None and self.socket.gettimeout():
                request.setblocking(True)
        with self.owner._condition:
            self.owner._requests.add(request)
            self.owner._accept_pending = False
            self.owner._condition.notify_all()
        return request, address

    def shutdown_request(self, request):
        # socketserver also calls this from its accept loop after a failed
        # process_request.  An attempted start may already own the socket;
        # only that worker may perform its normal final socket close.
        with self.owner._condition:
            for worker, owned in self.owner._handler_requests.items():
                if owned is request and worker is not threading.current_thread():
                    return
        super().shutdown_request(request)
        with self.owner._condition:
            self.owner._requests.discard(request)
            self.owner._condition.notify_all()

    def process_request(self, request, client_address):
        owner = self.owner
        entered = threading.Event()
        def run():
            entered.set()
            self.process_request_thread(request, client_address)
        worker = threading.Thread(target=run, daemon=True)
        worker._proxy_entered = entered
        with owner._condition:
            accepted = not owner._closed
            if accepted:
                owner._handler_requests[worker] = request
        if not accepted:
            self.shutdown_request(request)
            return
        # Retain both the attempted thread and its socket even if start raises:
        # its target may already be running.
        worker.start()

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self.owner._condition:
                self.owner._condition.notify_all()


class _TransferObservation:
    """Coalesce raw transfer activity without retaining response content."""

    _SAMPLE_SECONDS = .25

    def __init__(self, activity, turn_id):
        self.activity, self.turn_id = activity, turn_id
        self.read_bytes = self.forwarded_bytes = 0
        self.next_read = self.next_forward = self.next_start = 0.0
        self.reported_continuation = False

    def phase(self, phase, **fields):
        self.activity.phase("proxy", phase, turn_id=self.turn_id, **fields)

    def read(self, size):
        now = time.monotonic()
        first = self.read_bytes == 0
        self.read_bytes += size
        if first:
            self.phase("model_first_byte", byte_count=self.read_bytes)
        elif not self.reported_continuation or now >= self.next_read:
            self.reported_continuation = True
            self.next_read = now + self._SAMPLE_SECONDS
            self.phase("model_response_activity", byte_count=self.read_bytes)

    def forward_started(self):
        now = time.monotonic()
        if now >= self.next_start:
            self.next_start = now + self._SAMPLE_SECONDS
            self.phase("proxy_forward_started", byte_count=self.forwarded_bytes)

    def forwarded(self, size):
        self.forwarded_bytes += size
        now = time.monotonic()
        if now >= self.next_forward:
            self.next_forward = now + self._SAMPLE_SECONDS
            self.phase("proxy_forwarded", byte_count=self.forwarded_bytes)


class MeteredProxy:
    def __init__(self, base_url, api_key, context, deadline, provider_type="openai-compatible", *, token_policy=None, token_model=None, _startup=None):
        url = validate_proxy_configuration(base_url, api_key, provider_type)
        self.url, self.api_key, self.context, self.deadline = url, api_key, context, deadline
        self._native_activity = getattr(context, "native_activity", None)
        self.provider_type = provider_type
        from .token_budget import validate_policy
        self.token_policy = None if token_policy is None else validate_policy(token_policy)
        self.token_model = token_model
        if self.token_policy is not None and (type(token_model) is not str or not token_model):
            raise ValueError('token metering requires the host-selected model')
        self.token = secrets.token_urlsafe(32)
        self._lock = threading.Lock()
        self._charge_lock = threading.Lock()
        self._connections = set()
        self._connection_acquisitions = 0
        self._connection_workers = {}
        self._connection_closers = {}
        self._connection_close_errors = {}
        self._connection_cleanup_failures = {}
        self._connection_close_sockets = {}
        self._connection_close_responses = {}
        self._connection_close_pending = {}
        self._connection_responses = {}
        self._response_acquisitions = {}
        self._io_threads = set()
        self._handler_requests = {}
        self._requests = set()
        self._accept_pending = False
        self._condition = threading.Condition(self._lock)
        self._server_stopped = False
        self._closed = False
        self.last_status = None
        self._server = None
        self._thread = None
        self._shutdown_worker = None
        self._shutdown_requested = threading.Event()
        self._shutdown_error = None
        self._server_entered = threading.Event()
        self._shutdown_entered = threading.Event()
        self._server_acquiring = True
        self._fallback_startup = None
        if _startup is None:
            _startup = _ProxyStartup()
            with _FALLBACK_STARTUPS_LOCK:
                _FALLBACK_STARTUPS.add(_startup)
            self._fallback_startup = _startup
        _startup.attach(self)
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def log_message(self, *args):
                pass

            def reject(self, status):
                if status in (429, 502):
                    owner.last_status = status
                self.send_response(status)
                self.send_header('Content-Length', '0')
                self.send_header('Connection', 'close')
                self.end_headers()
                self.close_connection = True

            def do_POST(self):
                if owner.provider_type == 'anthropic':
                    authorized = hmac.compare_digest(self.headers.get('x-api-key', ''), owner.token)
                    valid_path = self.path in ('/messages', '/v1/messages')
                else:
                    authorized = hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + owner.token)
                    valid_path = self.path in ('/chat/completions', '/responses')
                if not authorized:
                    return self.reject(401)
                if not valid_path:
                    return self.reject(404)
                try:
                    length = int(self.headers.get('Content-Length', ''))
                except ValueError:
                    return self.reject(411)
                if length < 0 or length > _MAX_BODY or self.headers.get('Transfer-Encoding'):
                    return self.reject(413)
                if owner.expired():
                    return self.reject(408)
                self.connection.settimeout(min(2, max(.01, owner.deadline - time.time())))
                reservation = None
                usage = None
                actual_tokens = None
                try:
                    body = self.rfile.read(length)
                    if len(body) != length or owner.expired():
                        return self.reject(408)
                    self.connection.settimeout(max(5.0, owner.deadline - time.time()))
                    # Serialize charging for contexts that are not themselves thread safe.
                    with owner._charge_lock:
                        # SDK callbacks may block. Never hold the cleanup lock
                        # across a callback; the registered handler remains an
                        # unresolved owner until it actually exits.
                        if owner.expired():
                            return self.reject(408)
                        if owner.token_policy is not None:
                            from .token_budget import prepare_request, UsageFact
                            body, streaming = prepare_request(body, model=owner.token_model,
                                provider=owner.provider_type, policy=owner.token_policy, path=self.path)
                            usage = UsageFact(owner.provider_type, streaming,
                                              owner.token_policy['request_limit'])
                        request_id = owner.context.charge_turn()
                        if owner.token_policy is not None:
                            reservation = owner.context.reserve_tokens(request_id,
                                                        owner.token_policy['request_limit'])
                except Exception:
                    return self.reject(429)
                transfer = (None if owner._native_activity is None
                            else _TransferObservation(owner._native_activity, request_id))
                connection = None
                sent_headers = False
                try:
                    timeout = max(.01, owner.deadline - time.time())
                    cls = HTTPSConnection if owner.url.scheme == 'https' else HTTPConnection
                    with owner._condition:
                        owner._connection_acquisitions += 1
                    connection = cls(owner.url.hostname, owner.url.port, timeout=timeout)
                    with owner._condition:
                        owner._connections.add(connection)
                        owner._connection_workers[connection] = set()
                        owner._connection_responses[connection] = set()
                        owner._connection_acquisitions -= 1
                    original_connect = connection.connect
                    def guarded_connect():
                        if owner.expired():
                            raise TimeoutError('proxy is closed')
                        original_connect()
                        if owner.expired():
                            raise TimeoutError('proxy is closed')
                    connection.connect = guarded_connect
                    if owner.expired():
                        return self.reject(408)
                    with owner._lock:
                        revoked = owner._closed or time.time() >= owner.deadline
                    if revoked:
                        return self.reject(408)
                    if owner.provider_type == 'anthropic':
                        base_path = owner.url.path.rstrip('/')
                        path = base_path + ('/messages' if base_path.endswith('/v1') else '/v1/messages')
                        headers = {'x-api-key': owner.api_key, 'Content-Type': 'application/json'}
                        for name in ('anthropic-version', 'anthropic-beta'):
                            value = self.headers.get(name)
                            if value:
                                headers[name] = value
                    else:
                        path = owner.url.path.rstrip('/') + self.path
                        headers = {'Authorization': 'Bearer ' + owner.api_key,
                                   'Content-Type': 'application/json'}
                    headers['Accept'] = self.headers.get('Accept', 'application/json')
                    owner.wait_io(connection.connect, connection=connection)
                    if owner.expired():
                        return self.reject(408)
                    with owner._lock:
                        revoked = owner._closed or time.time() >= owner.deadline
                    if revoked:
                        return self.reject(408)
                    owner.wait_io(lambda: connection.request('POST', path, body=body, headers=headers), connection=connection)
                    if transfer is not None:
                        transfer.phase("model_request_sent")
                    response = owner.wait_io(lambda: owner._get_owned_response(connection), connection=connection)
                    if response.status >= 400:
                        owner.last_status = response.status
                    self.send_response(response.status)
                    content_type = response.getheader('Content-Type')
                    if content_type:
                        self.send_header('Content-Type', content_type)
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    sent_headers = True
                    self.close_connection = True
                    for chunk in owner.stream_io(response, connection=connection, observation=transfer):
                        if not chunk:
                            framed = (response.length == 0 or
                                      response.chunked and response.isclosed())
                            if usage is not None and framed and 200 <= response.status < 300:
                                actual_tokens = usage.finish()
                            if transfer is not None:
                                transfer.phase("model_response_finished", byte_count=transfer.forwarded_bytes,
                                               outcome="framed" if framed else "eof_unverified")
                            break
                        if usage is not None:
                            usage.feed(chunk)
                        if transfer is not None:
                            transfer.forward_started()
                        owner._forward_chunk(self, chunk)
                        if transfer is not None:
                            transfer.forwarded(len(chunk))
                except Exception:
                    if transfer is not None:
                        transfer.phase("model_response_interrupted", byte_count=transfer.forwarded_bytes)
                    if not sent_headers:
                        self.reject(502)
                finally:
                    try:
                        if reservation is not None:
                            # Missing or interrupted usage never releases the bound.
                            owner.context.settle_tokens(reservation, actual_tokens)
                    finally:
                        if connection is not None:
                            primary = sys.exc_info()[1]
                            try:
                                owner._close_connection(connection)
                            except BaseException as cleanup_error:
                                with owner._condition:
                                    owner._connection_close_errors.setdefault(connection, cleanup_error)
                                if primary is None or (isinstance(primary, Exception)
                                        and not isinstance(cleanup_error, Exception)):
                                    raise

        self._server = _OwnedServer(('127.0.0.1', 0), Handler, self)
        self._server_acquiring = False
        self._server.daemon_threads = True
        self._server.block_on_close = False
        def serve():
            self._server_entered.set()
            self._server.serve_forever()
        self._thread = threading.Thread(target=serve, daemon=True)
        def shutdown():
            self._shutdown_entered.set()
            self._shutdown_requested.wait()
            try:
                self._server.shutdown()
                self._server.server_close()
            except BaseException as exc:
                with self._condition:
                    self._shutdown_error = exc
                raise
            else:
                with self._condition:
                    self._server_stopped = True
            finally:
                with self._condition:
                    self._condition.notify_all()
        # Pre-start the shutdown helper. close never starts a thread or waits
        # unboundedly inside BaseServer.shutdown if its accept loop is stuck.
        self._shutdown_worker = threading.Thread(target=shutdown, daemon=True)
        self._shutdown_worker.start()
        self._thread.start()
        if self._native_activity is not None:
            self._native_activity.source("proxy", "observed")

    def _get_owned_response(self, connection):
        pending = object()
        with self._condition:
            self._response_acquisitions.setdefault(connection, set()).add(pending)
        try:
            response = connection.getresponse()
            with self._condition:
                self._connection_responses[connection].add(response)
                self._response_acquisitions[connection].remove(pending)
                if not self._response_acquisitions[connection]:
                    self._response_acquisitions.pop(connection)
                self._condition.notify_all()
            return response
        except BaseException as error:
            # A detached result may have been acquired without publication.
            with self._condition:
                self._connection_close_errors.setdefault(connection, error)
                self._condition.notify_all()
            raise

    def _close_owned_connection(self, connection):
        # HTTPConnection.close can clear .sock before its socket close fails.
        # Track each concurrent attempt before touching the connection. A
        # failed or interrupted close remains unknown across later no-op closes.
        pending = object()
        with self._condition:
            self._connection_close_pending.setdefault(connection, set()).add(pending)
        failures = []
        try:
            sock = connection.sock
            # CPython HTTPConnection may detach its response before a close
            # failure; retain it when that implementation exposes it.
            response = getattr(connection, '_HTTPConnection__response', None)
            with self._condition:
                if sock is not None:
                    self._connection_close_sockets.setdefault(connection, set()).add(sock)
                if response is not None:
                    self._connection_close_responses.setdefault(connection, set()).add(response)
                responses = tuple(self._connection_responses.get(connection, ()))
        except BaseException as error:
            with self._condition:
                self._connection_close_errors.setdefault(connection, error)
                self._connection_cleanup_failures.setdefault(connection, []).append(error)
                self._connection_close_pending[connection].discard(pending)
                self._condition.notify_all()
            raise
        # HTTPConnection.close owns its attached persistent response. Its
        # finally block attempts that response even if closing the socket
        # fails, so never issue a second close on that same response.
        try:
            connection.close()
        except BaseException as error:
            failures.append(error)
        for owned_response in responses:
            if owned_response is response:
                continue
            try:
                owned_response.close()
            except BaseException as error:
                failures.append(error)
        if failures:
            with self._condition:
                self._connection_cleanup_failures.setdefault(connection, []).extend(failures)
                self._connection_close_errors.setdefault(connection, failures[0])
                self._connection_close_pending[connection].discard(pending)
                self._condition.notify_all()
            priority = next((e for e in failures if not isinstance(e, Exception)), failures[0])
            raise priority
        with self._condition:
            self._connection_close_pending[connection].discard(pending)
            if not self._connection_close_pending[connection]:
                self._connection_close_pending.pop(connection)
            if (connection not in self._connection_close_errors and
                    connection not in self._connection_close_pending):
                self._connection_close_sockets.pop(connection, None)
                self._connection_close_responses.pop(connection, None)
            self._condition.notify_all()

    def _close_connection(self, connection):
        with self._condition:
            self._connection_closers = {
                owned: closer for owned, closer in self._connection_closers.items()
                if owned in self._connections or not _worker_exited(closer)
            }
            workers = self._connection_workers.get(connection)
            if workers is None:
                # Acquisition or registration was interrupted.
                return
            if connection in self._connection_closers:
                return
            entered = threading.Event()
            def finish():
                entered.set()
                with self._condition:
                    while not all(_worker_exited(worker) for worker in workers):
                        self._condition.wait(.02)
                try:
                    self._close_owned_connection(connection)
                except BaseException as error:
                    with self._condition:
                        self._connection_close_errors.setdefault(connection, error)
                        self._condition.notify_all()
                    return
                with self._condition:
                    if (connection not in self._connection_close_errors and
                            connection not in self._connection_close_pending and
                            connection not in self._response_acquisitions):
                        self._connections.discard(connection)
                        self._connection_workers.pop(connection, None)
                        self._connection_responses.pop(connection, None)
                    self._condition.notify_all()
            closer = threading.Thread(target=finish, daemon=True)
            closer._proxy_entered = entered
            self._connection_closers[connection] = closer
        # If start is interrupted, retain this exact uncertain owner.
        closer.start()

    @property
    def base_url(self):
        return 'http://127.0.0.1:' + str(self._server.server_port)

    def expired(self):
        if self._closed or time.time() >= self.deadline:
            return True
        cancelled = self.context.cancelled()
        return cancelled or self._closed or time.time() >= self.deadline

    def _start_io_worker(self, run, entered, connection):
        worker = threading.Thread(target=run, daemon=True)
        worker._proxy_entered = entered
        with self._condition:
            if self._closed or time.time() >= self.deadline:
                raise TimeoutError('proxy is closed')
            if connection is not None:
                workers = self._connection_workers.get(connection)
                if workers is None or connection in self._connection_closers:
                    raise ProxyCleanupUnknownError('proxy connection ownership is unconfirmed')
            self._io_threads = {thread for thread in self._io_threads
                if not _worker_exited(thread)}
            self._io_threads.add(worker)
            if connection is not None:
                workers.add(worker)
        worker.start()

    def wait_io(self, function, *, connection=None):
        result = queue.Queue(maxsize=1)
        entered = threading.Event()
        def run():
            entered.set()
            try:
                if self.expired():
                    raise TimeoutError('proxy is closed')
                result.put((True, function()))
            except Exception as exc:
                result.put((False, exc))
            finally:
                with self._condition:
                    self._condition.notify_all()
        if self.expired():
            raise TimeoutError('proxy is closed')
        self._start_io_worker(run, entered, connection)
        while not self.expired():
            try:
                ok, value = result.get(timeout=min(.2, max(.01, self.deadline - time.time())))
                if ok:
                    return value
                raise value
            except queue.Empty:
                continue
        raise TimeoutError('provider request cancelled or deadline exceeded')

    @staticmethod
    def _forward_chunk(handler, chunk):
        handler.wfile.write(chunk)
        handler.wfile.flush()

    def stream_io(self, response, *, connection, observation=None):
        """Read with one owned worker and schedule revocation checks between forwards.

        A downstream write or a control check can outlast the polling interval.
        """
        result = queue.Queue(maxsize=16)
        stopped = threading.Event()
        entered = threading.Event()
        def publish(item):
            while not stopped.is_set():
                try:
                    result.put(item, timeout=.1)
                    return True
                except queue.Full:
                    pass
            return False
        def run():
            entered.set()
            try:
                while not stopped.is_set():
                    chunk = response.read1(65536)
                    if chunk and observation is not None:
                        observation.read(len(chunk))
                    if not publish((True, chunk)) or not chunk:
                        break
            except Exception as exc:
                publish((False, exc))
            finally:
                with self._condition:
                    self._condition.notify_all()
        if self.expired():
            raise TimeoutError('proxy is closed')
        try:
            self._start_io_worker(run, entered, connection)
            next_check = time.monotonic() + .2
            deferred = None
            while True:
                if self._closed or time.time() >= self.deadline:
                    raise TimeoutError('provider request cancelled or deadline exceeded')
                remaining = next_check - time.monotonic()
                if remaining <= 0:
                    if self.expired():
                        raise TimeoutError('provider request cancelled or deadline exceeded')
                    next_check = time.monotonic() + .2
                    continue
                if deferred is not None:
                    ok, value = deferred
                    deferred = None
                else:
                    try:
                        ok, value = result.get(timeout=remaining)
                    except queue.Empty:
                        continue
                if not ok:
                    raise value
                if value and len(value) < 65536 and not result.empty():
                    buf = bytearray(value)
                    while len(buf) < 65536:
                        try:
                            next_ok, next_val = result.get(block=False)
                        except queue.Empty:
                            break
                        if not next_ok or not next_val:
                            deferred = (next_ok, next_val)
                            break
                        buf.extend(next_val)
                    value = bytes(buf)
                yield value
                if not value:
                    return
        finally:
            stopped.set()

    @property
    def cleanup_complete(self):
        with self._condition:
            self._handler_requests = {worker: request for worker, request in self._handler_requests.items()
                if not _worker_exited(worker) or request in self._requests}
            return (not self._server_acquiring and self._thread is not None
                and self._shutdown_worker is not None and self._server_entered.is_set()
                and self._shutdown_entered.is_set()
                and self._closed and self._server_stopped and not self._thread.is_alive()
                and not self._shutdown_worker.is_alive()
                and not self._handler_requests and not self._requests and not self._accept_pending
                and not self._connections and not self._connection_acquisitions
                and not any(not _worker_exited(t) for t in self._connection_closers.values())
                and not any(not _worker_exited(t) for t in self._io_threads))

    def close(self):
        end = time.monotonic() + 2
        with self._condition:
            self._closed = True
            connections = list(self._connections)
            requests = list(self._requests)
        for request in requests:
            try:
                request.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            if os.name == 'nt':
                try:
                    _socket.socket.close(request)
                except OSError:
                    pass
                try:
                    request.close()
                except OSError:
                    pass
        for connection in connections:
            sock = connection.sock
            if sock is None:
                continue
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            if os.name == 'nt':
                try:
                    _socket.socket.close(sock)
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
        if (self._server_acquiring or self._thread is None or self._shutdown_worker is None
                or not self._server_entered.is_set() or not self._shutdown_entered.is_set()):
            raise ProxyCleanupUnknownError('proxy startup ownership remains unconfirmed')
        self._shutdown_requested.set()
        self._shutdown_worker.join(timeout=max(0, end - time.monotonic()))
        self._thread.join(timeout=max(0, end - time.monotonic()))
        if self._shutdown_worker.is_alive() or self._thread.is_alive():
            raise ProxyCleanupUnknownError('proxy server worker has not settled')
        with self._condition:
            while True:
                self._io_threads = {thread for thread in self._io_threads
                    if not _worker_exited(thread)}
                self._handler_requests = {worker: request for worker, request in self._handler_requests.items()
                    if not _worker_exited(worker) or request in self._requests}
                if (self._server_stopped and not self._io_threads and not self._handler_requests
                        and not self._requests and not self._accept_pending
                        and not self._connections and not self._connection_acquisitions):
                    if any(not _worker_exited(t) for t in self._connection_closers.values()):
                        remaining = end - time.monotonic()
                        if remaining <= 0:
                            raise ProxyCleanupUnknownError('proxy connection closer has not settled')
                        self._condition.wait(min(.02, remaining))
                        continue
                    break
                remaining = end - time.monotonic()
                if remaining <= 0:
                    raise ProxyCleanupUnknownError('proxy request or I/O worker has not settled')
                self._condition.wait(min(.02, remaining))
        fallback = getattr(self, '_fallback_startup', None)
        if fallback is not None:
            with _FALLBACK_STARTUPS_LOCK:
                _FALLBACK_STARTUPS.discard(fallback)
        if self._native_activity is not None:
            self._native_activity.source("proxy", "closed")
