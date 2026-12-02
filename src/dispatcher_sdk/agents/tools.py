"""Invocation-scoped loopback endpoint for the agent's SDK tools."""
import hmac
import json
import os
import secrets
import socket
import socketserver
if os.name == "nt":
    import _socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .opencode import OpenCodePrelaunchError

_MAX_BODY = 1024 * 1024
_IO_TIMEOUT = 10.0 if os.name == "nt" else 2.0
_CLEANUP_TIMEOUT = 3.0 if os.name == "nt" else 1.0
_STDLIB_SOCKET_ACCEPT = socket.socket.accept


class ToolCallError(ValueError):
    """An intentionally public, SDK-defined rejection code, without payloads."""
    def __init__(self, code):
        if type(code) is not str or not code or any(c not in "abcdefghijklmnopqrstuvwxyz_" for c in code):
            raise ValueError("invalid public tool error code")
        self.code = code
        super().__init__(code)


class ToolCleanupUnknownError(TimeoutError):
    """A dispatched callback has not settled within the cleanup bound."""


class ToolServer:
    def __init__(self, tools, dispatch, active, deadline, *, _startup=None):
        # Publish the exact object before any resource acquisition. Until the
        # whole constructor returns its ownership state is conservatively
        # unknown, including failures between acquiring and assigning fields.
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._constructing = True
        self._construction_error = None
        self._saved_construction_error = None
        self._failure_published = False
        self._construction_publication_error = None
        self._listener_acquiring = False
        self._listener_acquired = False
        self._serve_start_attempted = False
        self._partial_cleanup_worker = None
        self._partial_cleanup_entered = False
        self._partial_cleanup_returned = False
        self._partial_start_confirmed = False
        self._partial_cleanup_errors = []
        saved_construction_error = None
        construction_traceback = None
        try:
            if _startup is not None:
                _startup.attach(self)
            self.token = secrets.token_urlsafe(32)
            self.deadline = deadline
            self._tools = tools
            self._names = {tool['name'] for tool in tools}
            self._dispatch = dispatch
            self._active = active
            self._native_activity = None
            self._closed = False
            # Only one caller may initiate shutdown. In particular, a deadline
            # timer can race the context manager or the application shutdown.
            # An interrupted initiation is unknown and must never be replayed.
            self._close_started = False
            self._close_initiated = False
            self._close_error = None
            self._inflight = 0
            self._shutdown_complete = False
            self._shutdown_error = None
            self._sockets = set()
            self._accept_pending = 0
            self._handler_threads = set()
            self._handler_entered = set()
            self._body_timers = set()
            self._body_timer_entered = set()
            owner = self

            class BodyTimer(threading.Timer):
                def run(self):
                    with owner._condition:
                        owner._body_timer_entered.add(self)
                        owner._condition.notify_all()
                    try:
                        super().run()
                    finally:
                        with owner._condition:
                            owner._condition.notify_all()

            class Server(ThreadingHTTPServer):
                daemon_threads = True
                block_on_close = False

                def server_bind(self):
                    socketserver.TCPServer.server_bind(self)
                    host, port = self.server_address[:2]
                    self.server_name = str(host)
                    self.server_port = port

                def handle_error(self, request, client_address):
                    pass

                def get_request(self):
                    with owner._condition:
                        if owner._closed:
                            raise OSError('server closed')
                        # A socket may already exist even if accept is interrupted
                        # before its return can be assigned. Keep that handoff
                        # unknown until the exact socket is registered.
                        owner._accept_pending += 1
                    if socket.socket.accept is not _STDLIB_SOCKET_ACCEPT:
                        connection, address = self.socket.accept()
                    else:
                        try:
                            fd, address = self.socket._accept()
                        except OSError:
                            # The accept syscall failed before returning a descriptor.
                            with owner._condition:
                                owner._accept_pending -= 1
                                owner._condition.notify_all()
                            raise
                        # From descriptor acquisition through publication any
                        # interruption keeps the handoff unknown, including errors
                        # constructing or configuring the Python socket.
                        connection = socket.socket(self.socket.family, self.socket.type,
                                                   self.socket.proto, fileno=fd)
                        if socket.getdefaulttimeout() is None and self.socket.gettimeout():
                            connection.setblocking(True)
                    with owner._condition:
                        owner._sockets.add(connection)
                        owner._accept_pending -= 1
                        accepted = not owner._closed
                        owner._condition.notify_all()
                    try:
                        if not accepted:
                            raise OSError('server closed')
                        connection.settimeout(_IO_TIMEOUT)
                    except BaseException as acquisition_error:
                        try:
                            self.shutdown_request(connection)
                        except BaseException as cleanup_error:
                            try:
                                acquisition_error.request_cleanup_error = cleanup_error
                            except BaseException:
                                pass
                        raise
                    return connection, address

                def process_request(self, request, client_address):
                    worker = threading.Thread(target=self.process_request_thread,
                                              args=(request, client_address), daemon=True)
                    with owner._condition:
                        accepted = not owner._closed
                        if accepted:
                            owner._handler_threads.add(worker)
                    if not accepted:
                        self.shutdown_request(request)
                        return
                    try:
                        worker.start()
                    except BaseException as start_error:
                        with owner._condition:
                            # start() can raise after the OS thread was launched.
                            # Keep its exact identity until exit is established;
                            # an unstarted/unknown worker keeps cleanup unknown.
                            owner._condition.notify_all()
                        try:
                            self.shutdown_request(request)
                        except BaseException as cleanup_error:
                            # Preserve both failures while keeping the registered
                            # worker and any unclosed socket under ownership.
                            try:
                                start_error.request_cleanup_error = cleanup_error
                            except BaseException:
                                pass
                        raise

                def process_request_thread(self, request, client_address):
                    with owner._condition:
                        owner._handler_entered.add(threading.current_thread())
                        owner._condition.notify_all()
                    try:
                        super().process_request_thread(request, client_address)
                    finally:
                        with owner._condition:
                            owner._condition.notify_all()

                def shutdown_request(self, request):
                    if os.name == "nt" and not owner._closed:
                        try:
                            request.shutdown(socket.SHUT_WR)
                            request.setblocking(False)
                            request.recv(65536)
                        except OSError:
                            pass
                    super().shutdown_request(request)
                    with owner._condition:
                        owner._sockets.discard(request)
                        owner._condition.notify_all()

            class Handler(BaseHTTPRequestHandler):
                protocol_version = 'HTTP/1.1'

                def log_message(self, *args):
                    pass

                def respond(self, status, value=None):
                    data = b'' if value is None else json.dumps(value, ensure_ascii=False).encode('utf-8')
                    self.send_response(status)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(data)))
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    self.close_connection = True
                    if data:
                        self.wfile.write(data)

                def authorized(self):
                    headers = self.headers.get_all('Authorization', [])
                    if len(headers) != 1:
                        return False
                    header = headers[0]
                    try:
                        return hmac.compare_digest(header.encode('utf-8'), ('Bearer ' + owner.token).encode('ascii'))
                    except (UnicodeError, TypeError):
                        return False

                def check(self, path):
                    if not self.authorized():
                        self.respond(401)
                        return False
                    if self.path != path:
                        self.respond(404)
                        return False
                    if not owner._available():
                        self.respond(403)
                        return False
                    return True

                def do_GET(self):
                    if self.check('/tools'):
                        self.respond(200, {'tools': owner._tools})

                def do_POST(self):
                    if not self.check('/call'):
                        return
                    lengths = self.headers.get_all('Content-Length', [])
                    if len(lengths) != 1 or self.headers.get('Transfer-Encoding'):
                        return self.respond(400)
                    try:
                        length = int(lengths[0])
                    except ValueError:
                        return self.respond(400)
                    if length < 0 or length > _MAX_BODY:
                        return self.respond(413)
                    activity = owner._native_activity
                    if activity is not None:
                        call = {"bridge_call_id": secrets.token_hex(16)}
                        activity.phase("tools", "tool_arguments_read_started", **call)
                    # A timer limits total body read time even when a client trickles bytes.
                    timer = BodyTimer(min(_IO_TIMEOUT, max(0, owner.deadline - time.time())), owner._interrupt, args=(self.connection,))
                    timer.daemon = True
                    with owner._condition:
                        owner._body_timers.add(timer)
                    start_error = None
                    try:
                        try:
                            timer.start()
                        except BaseException as error:
                            start_error = error
                            raise
                        try:
                            body = self.rfile.read(length)
                        except (OSError, ValueError):
                            return
                    finally:
                        try:
                            timer.cancel()
                            if timer.is_alive():
                                timer.join()
                        except BaseException as cleanup_error:
                            if start_error is None:
                                raise
                            if not isinstance(cleanup_error, Exception) and isinstance(start_error, Exception):
                                try:
                                    cleanup_error.timer_start_error = start_error
                                except BaseException:
                                    pass
                                raise
                            try:
                                start_error.timer_cleanup_error = cleanup_error
                            except BaseException:
                                pass
                    try:
                        if len(body) != length:
                            raise ValueError()
                        payload = json.loads(body)
                        if (not isinstance(payload, dict) or set(payload) != {'name', 'arguments'}
                                or not isinstance(payload['name'], str) or not isinstance(payload['arguments'], dict)):
                            raise ValueError()
                    except (ValueError, UnicodeError, RecursionError):
                        return self.respond(400)
                    if activity is not None:
                        if payload['name'] in owner._names:
                            call["tool_name"] = payload['name']
                        activity.phase("tools", "tool_arguments_received", **call)
                    if not owner._available():
                        return self.respond(403)
                    if payload['name'] not in owner._names:
                        return self.respond(200, owner._error())
                    if not owner._admit():
                        return self.respond(403)
                    returned = False
                    try:
                        if activity is not None:
                            activity.phase("tools", "tool_dispatched", **call)
                        result = owner._dispatch(payload['name'], payload['arguments'])
                        returned = True
                        if activity is not None:
                            activity.phase("tools", "tool_returned", outcome="returned", **call)
                        text = json.dumps(result, ensure_ascii=False, allow_nan=False)
                        response = {'content': [{'type': 'text', 'text': text}]}
                    except ToolCallError as exc:
                        response = {'content': [{'type': 'text', 'text': json.dumps({'error': {'code': exc.code}})}], 'isError': True}
                    except Exception:
                        response = owner._error()
                    finally:
                        owner._settled()
                        if activity is not None and not returned:
                            activity.phase("tools", "tool_returned", outcome="error", **call)
                    if not owner._available():
                        return self.respond(403)
                    self.respond(200, response)
                    if activity is not None:
                        activity.phase("tools", "tool_response_sent", **call)

            self._handler = Handler
            self._listener_acquiring = True
            self._server = Server(('127.0.0.1', 0), Handler)
            self._listener_acquired = True
            self._listener_acquiring = False
            self.endpoint = 'http://127.0.0.1:' + str(self._server.server_port)
            self._thread = threading.Thread(target=self._server.serve_forever, kwargs={'poll_interval': 0.005}, daemon=True)
            self._serve_start_attempted = True
            self._thread.start()
            self._shutdown_requested = threading.Event()
            def shutdown():
                completed = False
                try:
                    while not self._shutdown_requested.wait(.1):
                        with self._condition:
                            failed = self._construction_error is not None
                        if failed:
                            # This exact timer, if assigned, can be cancelled
                            # even when its start result is unknown. It is not
                            # evidence that any listener or thread has exited.
                            timer = getattr(self, '_timer', None)
                            if timer is not None:
                                timer.cancel()
                            return
                    with self._condition:
                        connections = list(self._sockets)
                    for connection in connections:
                        self._interrupt(connection)
                    self._timer.cancel()
                    with self._condition:
                        self._condition.notify_all()
                        self._close_initiated = True
                    self._server.shutdown()
                    self._server.server_close()
                    # shutdown() can return after serve_forever sets its stopped
                    # event but before the server thread itself exits. Track the
                    # shutdown operations here; close separately checks the exact
                    # thread, including on later attempts.
                    completed = True
                except BaseException as error:
                    with self._condition:
                        self._shutdown_error = error
                finally:
                    with self._condition:
                        self._shutdown_complete = completed
                        self._condition.notify_all()
            self._shutdown_worker = threading.Thread(target=shutdown, daemon=True)
            self._shutdown_worker.start()
            self._timer = threading.Timer(max(0, deadline - time.time()), self._deadline_close)
            self._timer.daemon = True
            self._timer.start()
            with self._condition:
                self._constructing = False
                self._condition.notify_all()

        except BaseException as construction_error:
            saved_construction_error = construction_error
            self._saved_construction_error = construction_error
            construction_traceback = construction_error.__traceback__

        if saved_construction_error is not None:
            # Keep the exact failure and wake a timer that already entered.
            # Partially returned resources may be unknown, so neither this
            # transition nor the timer's exit establishes cleanup.
            try:
                with self._condition:
                    self._construction_error = saved_construction_error
                    self._constructing = False
                    self._condition.notify_all()
                self._failure_published = True
            except BaseException as publication_error:
                self._construction_publication_error = publication_error
                try:
                    saved_construction_error.construction_publication_error = publication_error
                except BaseException:
                    pass
            publication_error = self._construction_publication_error
            if (publication_error is not None
                    and not isinstance(publication_error, Exception)
                    and isinstance(saved_construction_error, Exception)):
                evidence = ToolCleanupUnknownError('tool server failure publication is unconfirmed')
                evidence.construction_error = saved_construction_error
                evidence.publication_error = publication_error
                evidence.publication_cause = publication_error.__cause__
                evidence.publication_context = publication_error.__context__
                evidence.server = self
                raise publication_error.with_traceback(publication_error.__traceback__) from evidence
            cleanup_dispatch_error = None
            if (self._failure_published and self._listener_acquired and not self._listener_acquiring
                    and not self._serve_start_attempted):
                try:
                    cleanup_dispatch_error = self._start_partial_listener_cleanup()
                except BaseException as dispatch_error:
                    cleanup_dispatch_error = dispatch_error
                    try:
                        saved_construction_error.partial_cleanup_dispatch_error = dispatch_error
                    except BaseException:
                        pass
            if (cleanup_dispatch_error is not None
                    and not isinstance(cleanup_dispatch_error, Exception)
                    and isinstance(saved_construction_error, Exception)):
                evidence = ToolCleanupUnknownError('partial tool server cleanup start is unconfirmed')
                evidence.construction_error = saved_construction_error
                evidence.cleanup_error = cleanup_dispatch_error
                evidence.cleanup_cause = cleanup_dispatch_error.__cause__
                evidence.cleanup_context = cleanup_dispatch_error.__context__
                evidence.cleanup_worker = self._partial_cleanup_worker
                raise cleanup_dispatch_error.with_traceback(cleanup_dispatch_error.__traceback__) from evidence
            raise saved_construction_error.with_traceback(construction_traceback)

    def _start_partial_listener_cleanup(self):
        """Close an exact listener only when serving was never attempted."""
        def cleanup():
            with self._condition:
                self._partial_cleanup_entered = True
            try:
                self._server.server_close()
            except BaseException as error:
                with self._condition:
                    self._partial_cleanup_errors.append(error)
            else:
                with self._condition:
                    self._partial_cleanup_returned = True
            finally:
                with self._condition:
                    self._condition.notify_all()

        try:
            worker = threading.Thread(target=cleanup, daemon=True)
            with self._condition:
                self._partial_cleanup_worker = worker
            worker.start()
            with self._condition:
                self._partial_start_confirmed = True
                self._condition.notify_all()
        except BaseException as cleanup_error:
            with self._condition:
                self._partial_cleanup_errors.append(cleanup_error)
                self._condition.notify_all()
            return cleanup_error

    @staticmethod
    def _error():
        return {'content': [{'type': 'text', 'text': 'Tool call failed'}], 'isError': True}

    @staticmethod
    def _interrupt(connection):
        try:
            connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        if os.name == 'nt':
            try:
                _socket.socket.close(connection)
            except OSError:
                pass
            try:
                connection.close()
            except OSError:
                pass

    def _available(self):
        with self._lock:
            if self._closed or time.time() >= self.deadline:
                return False
        try:
            return bool(self._active())
        except Exception:
            return False

    def _admit(self):
        # Track the authority check before invoking it: it can block on SDK
        # storage, but close must still acquire the lock and report unknown.
        with self._condition:
            if self._closed or time.time() >= self.deadline:
                return False
            self._inflight += 1
        try:
            active = bool(self._active())
        except Exception:
            active = False
        except BaseException:
            with self._condition:
                self._inflight -= 1
                self._condition.notify_all()
            raise
        with self._condition:
            if not active or self._closed or time.time() >= self.deadline:
                self._inflight -= 1
                self._condition.notify_all()
                return False
            return True

    def _settled(self):
        with self._condition:
            self._inflight -= 1
            self._condition.notify_all()

    @property
    def cleanup_complete(self):
        with self._condition:
            if self._construction_error is not None:
                return self._partial_listener_cleanup_complete()
            return (not self._constructing and self._construction_error is None
                    and self._close_initiated and self._close_error is None and self._shutdown_error is None
                    and self._closed and self._shutdown_complete and self._inflight == 0
                    and not self._accept_pending and not self._sockets
                    and not any(worker not in self._handler_entered or worker.is_alive()
                                for worker in self._handler_threads)
                    and not any(timer not in self._body_timer_entered or timer.is_alive()
                                for timer in self._body_timers)
                    and not self._thread.is_alive() and not self._shutdown_worker.is_alive()
                    and not self._timer.is_alive())

    def _partial_listener_cleanup_complete(self):
        # Caller holds the condition; an entered but still-running worker is
        # not proof that close or its return tail completed.
        worker = self._partial_cleanup_worker
        return (not self._constructing and self._listener_acquired
                and self._failure_published and self._construction_publication_error is None
                and not self._listener_acquiring and not self._serve_start_attempted
                and self._partial_start_confirmed and self._partial_cleanup_entered
                and self._partial_cleanup_returned and not self._partial_cleanup_errors
                and worker is not None and not worker.is_alive())

    def _deadline_close(self):
        try:
            with self._condition:
                while self._constructing:
                    self._condition.wait()
                if self._construction_error is not None:
                    return
            self._close(from_timer=True)
        except ToolCleanupUnknownError:
            # The owner must check cleanup_complete and retry close.
            pass

    def close(self):
        return self._close(from_timer=False)

    def _close(self, *, from_timer):
        limit = time.monotonic() + _CLEANUP_TIMEOUT
        with self._condition:
            if self._constructing or self._construction_error is not None:
                if self._construction_error is not None and self._partial_listener_cleanup_complete():
                    return
                # A later helper failure is separate from the original
                # constructor failure and can appear after construction ends.
                # Preserve both on each observation without replacing either.
                evidence = ToolCleanupUnknownError('tool server construction is unconfirmed')
                original_error = self._construction_error or self._saved_construction_error
                evidence.construction_error = original_error
                evidence.publication_error = self._construction_publication_error
                helper_error = getattr(self, '_shutdown_error', None)
                evidence.shutdown_error = helper_error
                evidence.shutdown_cause = None if helper_error is None else helper_error.__cause__
                evidence.shutdown_context = None if helper_error is None else helper_error.__context__
                evidence.partial_cleanup_errors = tuple(self._partial_cleanup_errors)
                raise evidence from original_error
            initiate = not self._close_started
            if initiate:
                self._close_started = True
                self._closed = True
            elif from_timer:
                # Another closer may be joining this exact timer thread.
                return
        if initiate:
            try:
                self._shutdown_requested.set()
            except BaseException as error:
                with self._condition:
                    self._close_error = error
                    self._condition.notify_all()
                if not isinstance(error, Exception):
                    raise
                raise ToolCleanupUnknownError('tool server shutdown initiation is unconfirmed') from error
        with self._condition:
            while (not self._close_initiated and self._close_error is None
                   and self._shutdown_error is None):
                remaining = limit - time.monotonic()
                if remaining <= 0:
                    raise ToolCleanupUnknownError('tool server shutdown initiation is unconfirmed')
                self._condition.wait(timeout=remaining)
            error = self._close_error or self._shutdown_error
            if error is not None:
                self._raise_shutdown_error(error, 'tool server shutdown initiation is unconfirmed')
        if self._shutdown_worker.ident is not None:
            self._shutdown_worker.join(timeout=max(0, limit - time.monotonic()))
        if self._thread.ident is not None:
            self._thread.join(timeout=max(0, limit - time.monotonic()))
        if self._timer is not threading.current_thread() and self._timer.is_alive():
            self._timer.join(timeout=max(0, limit - time.monotonic()))
        with self._condition:
            while time.monotonic() < limit:
                self._handler_threads = {worker for worker in self._handler_threads
                                         if worker not in self._handler_entered or worker.is_alive()}
                self._handler_entered.intersection_update(self._handler_threads)
                self._body_timers = {timer for timer in self._body_timers
                                     if timer not in self._body_timer_entered or timer.is_alive()}
                self._body_timer_entered.intersection_update(self._body_timers)
                timer_pending = self._timer is not threading.current_thread() and self._timer.is_alive()
                if (self._shutdown_complete and not self._shutdown_worker.is_alive()
                        and not self._thread.is_alive() and not self._inflight
                        and not self._accept_pending and not self._sockets
                        and not self._handler_threads and not self._body_timers and not timer_pending):
                    break
                self._condition.wait(timeout=min(.02, max(0, limit - time.monotonic())))
            self._handler_threads = {worker for worker in self._handler_threads
                                     if worker not in self._handler_entered or worker.is_alive()}
            self._handler_entered.intersection_update(self._handler_threads)
            self._body_timers = {timer for timer in self._body_timers
                                 if timer not in self._body_timer_entered or timer.is_alive()}
            self._body_timer_entered.intersection_update(self._body_timers)
            timer_pending = self._timer is not threading.current_thread() and self._timer.is_alive()
            if (not self._shutdown_complete or self._shutdown_worker.is_alive()
                    or self._thread.is_alive() or self._inflight or self._accept_pending or self._sockets
                    or self._handler_threads or self._body_timers or timer_pending):
                if self._shutdown_error is not None:
                    self._raise_shutdown_error(self._shutdown_error, 'tool server cleanup has not completed')
                raise ToolCleanupUnknownError('tool server cleanup has not completed')

    @staticmethod
    def _raise_shutdown_error(error, message):
        if not isinstance(error, Exception):
            evidence = ToolCleanupUnknownError(message)
            # Explicit chaining changes the interrupt's cause; retain its
            # original chain and identity on the cleanup evidence first.
            evidence.shutdown_error = error
            evidence.shutdown_cause = error.__cause__
            evidence.shutdown_context = error.__context__
            raise error.with_traceback(error.__traceback__) from evidence
        raise ToolCleanupUnknownError(message) from error

    def __enter__(self):
        return self

    def __exit__(self, body_type, body_error, traceback):
        try:
            self.close()
        except ToolCleanupUnknownError as cleanup_error:
            if body_error is not None:
                # Keep cleanup uncertainty authoritative: propagating the
                # original prelaunch exception could incorrectly retry while
                # this server still owns a callback. Store only a fixed
                # classification; adapter exception text may contain secrets.
                if body_type is OpenCodePrelaunchError:
                    kind = 'prelaunch'
                elif isinstance(body_error, Exception):
                    kind = 'exception'
                else:
                    kind = 'interrupt'
                cleanup_error.body_failure_kind = kind
                cleanup_error.args = (
                    'tool server cleanup has not completed (body failure: ' + kind + ')',
                )
            raise
        except BaseException as cleanup_interrupt:
            if body_error is not None:
                # Retain the body without placing potentially private details
                # in the public diagnostic text.
                try:
                    cleanup_interrupt.tool_body_error = body_error
                except BaseException:
                    pass
            raise
