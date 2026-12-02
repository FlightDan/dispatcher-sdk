"""Authenticated foreground AgentApp host and local client.

The host runs only while its owning process runs. The descriptor contains a
bearer credential and must remain private to the state-directory owner.
"""
from __future__ import annotations

import hmac
import json
import math
import os
from pathlib import Path
import secrets
import socketserver
import stat
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener, urlopen

_STDLIB_URLOPEN = urlopen
_LOOPBACK_OPENER = build_opener(ProxyHandler({}))


def _open_local_url(req, *, timeout):
    if urlopen is _STDLIB_URLOPEN:
        return _LOOPBACK_OPENER.open(req, timeout=timeout)
    return urlopen(req, timeout=timeout)

from .application import AgentApp, AgentExecutionError, Invocation, _AgentWaitExpired
from .permissions import PermissionRevokedError

_MAX_BODY = 1024 * 1024
_MAX_WAIT = 30.0


class HostError(RuntimeError):
    pass


class _HTTPAdmissionBusy(HostError):
    """Shutdown was not attempted because admission or another close is active."""


class HostTeardownError(HostError):
    """Retain the serving error and each distinct teardown failure."""
    def __init__(self, serving_error, cleanup_errors, previous_cause=None, previous_context=None):
        super().__init__('foreground host teardown failed')
        self.serving_error = serving_error
        self.cleanup_errors = tuple(cleanup_errors)
        self.previous_cause = previous_cause
        self.previous_context = previous_context


def _timeout(value):
    if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= _MAX_WAIT:
        raise ValueError('timeout must be positive and at most 30 seconds')
    return float(value)


def _private_directory(path):
    path = Path(path).absolute()
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or (os.name != 'nt' and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
        raise PermissionError('host state directory must be private to its owner')
    return path


def _descriptor_path(path):
    return path / 'agent-host.json'


def _write_descriptor(path, value):
    temporary = path / ('.agent-host-' + secrets.token_hex(16))
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(temporary, flags, 0o600)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as output:
            json.dump(value, output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, _descriptor_path(path))
    finally:
        temporary.unlink(missing_ok=True)


def _read_descriptor(path):
    path = _private_directory(path)
    fd = os.open(_descriptor_path(path), os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    with os.fdopen(fd, 'r', encoding='utf-8') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
            raise PermissionError('host descriptor must be private to its owner')
        value = json.load(stream)
    if (type(value) is not dict or set(value) != {'port', 'token'} or type(value['port']) is not int
            or not 1 <= value['port'] <= 65535 or type(value['token']) is not str or len(value['token']) < 32):
        raise HostError('invalid host descriptor')
    return value


class _BoundedHTTPServer(ThreadingHTTPServer):
    daemon_threads = False
    block_on_close = True
    allow_reuse_address = False

    def __init__(self, address, handler):
        # This explicit state is established before any transport setup. A
        # missing state is unknown, not proof that no socket was created.
        self._transport_initialization_started = False
        self.slots = threading.BoundedSemaphore(16)
        self._shutdown_lock = threading.Lock()
        self._shutdown_uncertain = False
        self._shutdown_confirmed = False
        self._admission_lock = threading.Lock()
        self._admission_closed = False
        self._requests_admitted = 0
        self._handler_start_error = None
        self._uncertain_request = None
        self._transport_initialization_started = True
        super().__init__(address, handler)

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = port

    def server_close(self):
        with self._admission_lock:
            self._admission_closed = True
        with self._shutdown_lock:
            self._close_locked()

    def _close_locked(self):
        if self._shutdown_uncertain:
            raise HostError('HTTP handler cleanup remains unconfirmed')
        if self._shutdown_confirmed:
            return
        try:
            super().server_close()
        except BaseException:
            self._shutdown_uncertain = True
            raise
        self._shutdown_confirmed = True

    def close_unstarted(self):
        if vars(self).get('_transport_initialization_started') is False:
            return
        if not self._admission_lock.acquire(blocking=False):
            raise _HTTPAdmissionBusy('HTTP handler admission is in progress')
        try:
            self._admission_closed = True
            admitted = self._requests_admitted
        finally:
            self._admission_lock.release()
        if admitted and not self._shutdown_confirmed:
            raise _HTTPAdmissionBusy('HTTP handler admission requires confirmed shutdown')
        if not self._shutdown_lock.acquire(blocking=False):
            raise _HTTPAdmissionBusy('HTTP server shutdown is already in progress')
        try:
            self._close_locked()
        finally:
            self._shutdown_lock.release()

    def process_request(self, request, address):
        with self._admission_lock:
            if self._admission_closed:
                self.shutdown_request(request)
                return
            # Prepare before acquiring capacity: Thread construction or daemon
            # configuration can fail without ever starting a handler.
            thread = threading.Thread(target=self.process_request_thread, args=(request, address))
            thread.daemon = self.daemon_threads
            try:
                if not self.slots.acquire(blocking=False):
                    self.shutdown_request(request)
                    return
                # Once capacity acquisition is attempted, fail closed on an
                # interrupted admission, including thread registration.
                self._requests_admitted += 1
                vars(self).setdefault('_threads', socketserver._Threads())
                self._threads.append(thread)
                self._start_handler(thread)
            except BaseException as exc:
                # ThreadingMixIn's tracker can drop a not-yet-started thread
                # on a later admission. Freeze admission and retain uncertainty.
                # Keep the accepted socket too: the native handler may have
                # started, so neither the error path nor GC may close it.
                self._uncertain_request = request
                self._admission_closed = True
                self._shutdown_uncertain = True
                self._handler_start_error = exc
                raise

    def _start_handler(self, thread):
        thread.start()

    def shutdown_request(self, request):
        if request is self._uncertain_request:
            return
        super().shutdown_request(request)

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class AgentServer:
    """Own one AgentApp and serve requests in the calling foreground thread."""
    def __init__(self, spec, *, state_dir, adapter=None, base_dir=None, validators=None, shared_roots=None,
                 workspace_roots=None, workspace_registry=None):
        self.state_dir = _private_directory(state_dir)
        self.token = secrets.token_urlsafe(32)
        self.stopping = threading.Event()
        self._serve_lock = threading.Lock()
        self._http_cleanup_uncertain = False
        self._http_closed = False
        self._foreground_released = False
        self._serving_started = False
        self._stop_lock = threading.Lock()
        self._stop_mode = 'drain'
        self._stop_timeout = 10.0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(5)

            def log_message(self, *args):
                pass

            def do_POST(self):
                self.connection.settimeout(5)
                if not hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + outer.token):
                    self.send_error(401)
                    return
                try:
                    size = int(self.headers.get('Content-Length', ''))
                    if self.path != '/v1' or not 0 < size <= _MAX_BODY:
                        raise ValueError('invalid request')
                    payload = json.loads(self.rfile.read(size))
                    value = outer._dispatch(payload)
                    status, result = 200, {'ok': True, 'value': value}
                except PermissionRevokedError as exc:
                    status, result = 403, {'ok': False, 'error': exc.code}
                except (ValueError, KeyError, AgentExecutionError) as exc:
                    status, result = 400, {'ok': False, 'error': type(exc).__name__}
                except Exception:
                    status, result = 500, {'ok': False, 'error': 'host_operation_failed'}
                data = json.dumps(result, ensure_ascii=False, allow_nan=False).encode('utf-8')
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        app = None
        self.http = None
        try:
            app = AgentApp(spec, state_dir=self.state_dir, adapter=adapter, base_dir=base_dir,
                           validators=validators, shared_roots=shared_roots,
                           workspace_roots=workspace_roots, workspace_registry=workspace_registry)
            self.app = app
            app._retain_foreground(self)
            self.http = _BoundedHTTPServer.__new__(_BoundedHTTPServer)
            self.http.__init__(('127.0.0.1', 0), Handler)
            self.http.timeout = .2
        except BaseException as original:
            try:
                if self.http is not None:
                    self.http.close_unstarted()
                self._http_closed = True
                if app is not None:
                    app._release_foreground(self)
                    app.close()
            except BaseException as cleanup:
                priority = (cleanup if not isinstance(cleanup, Exception)
                            and isinstance(original, Exception) else original)
                evidence = HostTeardownError(original, (('constructor_cleanup', cleanup),),
                                             priority.__cause__, priority.__context__)
                BaseException.__context__.__set__(evidence, None)
                raise priority from evidence
            raise

    def _services(self):
        return [name for name, config in self.app.spec.to_dict()['agents'].items() if config['lifetime'] == 'service']

    def _dispatch(self, payload):
        if type(payload) is not dict or type(payload.get('operation')) is not str:
            raise ValueError('invalid request')
        op = payload['operation']
        fields = {'submit': ({'operation', 'agent', 'input', 'request_id', 'session_key', 'resume_from'}, {'agent', 'input'}),
                  'wait': ({'operation', 'invocation_id', 'timeout'}, {'invocation_id'}),
                  'wait_run': ({'operation', 'run_id', 'timeout'}, {'run_id'}),
                  'observe_native_activity': ({'operation', 'invocation_id', 'timeout'}, {'invocation_id'}),
                  'cancel': ({'operation', 'invocation_id'}, {'invocation_id'}),
                  'status': ({'operation', 'agent', 'invocation_id'}, set()),
                  'list_invocations': ({'operation', 'agent', 'run_id', 'after', 'limit'}, set()),
                  'stop': ({'operation', 'agent', 'mode', 'timeout'}, set()),
                  'resume': ({'operation', 'agent'}, {'agent'}),
                  'permissions_status': ({'operation', 'agent'}, {'agent'}),
                  'revoke_permissions': ({'operation', 'agent', 'request_id', 'reason'}, {'agent', 'request_id'}),
                  'restore_permissions': ({'operation', 'agent', 'request_id'}, {'agent', 'request_id'}),
                  'triggers_status': ({'operation'}, set()),
                  'pause_triggers': ({'operation'}, set()),
                  'resume_triggers': ({'operation'}, set())}
        if op not in fields or set(payload) - fields[op][0] or not fields[op][1] <= set(payload):
            raise ValueError('invalid operation fields')
        for field in ('agent', 'invocation_id', 'request_id', 'session_key', 'run_id', 'after', 'resume_from'):
            if field in payload and payload[field] is not None and (type(payload[field]) is not str or not payload[field].strip() or len(payload[field]) > 1024):
                raise ValueError('invalid identifier')
        if op in {'permissions_status', 'revoke_permissions', 'restore_permissions'}:
            if (type(payload.get('agent')) is not str or not payload['agent'].strip()
                    or len(payload['agent']) > 256 or '\x00' in payload['agent']):
                raise ValueError('agent is required')
            if op != 'permissions_status' and (type(payload.get('request_id')) is not str
                    or not payload['request_id'].strip() or len(payload['request_id']) > 256
                    or '\x00' in payload['request_id']):
                raise ValueError('request_id is required')
            reason = payload.get('reason')
            if reason is not None and (type(reason) is not str or not reason.strip()
                    or len(reason) > 4096 or '\x00' in reason):
                raise ValueError('invalid reason')
            with self.app._lock:
                if op == 'restore_permissions' and self.stopping.is_set():
                    raise ValueError('host is stopping')
                if op == 'permissions_status':
                    return self.app.permissions_status(payload['agent'])
                if op == 'revoke_permissions':
                    return self.app.revoke_permissions(payload['agent'], request_id=payload['request_id'], reason=reason)
                return self.app.restore_permissions(payload['agent'], request_id=payload['request_id'])
        if op in {'triggers_status', 'pause_triggers', 'resume_triggers'}:
            with self.app._lock:
                if self.stopping.is_set() and op != 'triggers_status':
                    raise ValueError('host is stopping')
                return getattr(self.app, op)()
        if op == 'submit':
            with self.app._lock:
                if self.stopping.is_set():
                    raise ValueError('host is stopping')
                inv = self.app.invoke(payload['agent'], payload['input'], request_id=payload.get('request_id'),
                                      session_key=payload.get('session_key'), resume_from=payload.get('resume_from'))
                return {'request_id': inv.request_id, 'invocation_id': inv.invocation_id, 'run_id': inv.run.run_id}
        if op in {'wait', 'wait_run'}:
            deadline = time.monotonic() + _timeout(payload.get('timeout', 10))
            key = 'invocation_id' if op == 'wait' else 'run_id'
            identity = {key: payload[key]}
            state = 'unknown'
            try:
                with self.app._wait_iteration(deadline):
                    if op == 'wait':
                        row = self.app.store.get(identity[key])
                        target = Invocation(self.app, identity[key])
                        identity['run_id'] = row['run_id']
                        state = row['state']
                    else:
                        target = self.app.run(identity[key])
                        identity['root_invocation_id'] = target.root_invocation_id
                        state = target.snapshot['state']
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _AgentWaitExpired('Agent wait caller deadline elapsed')
                return {**identity, 'state': 'succeeded', 'output': target.wait(remaining)}
            except AgentExecutionError as exc:
                result = {**identity, 'state': exc.snapshot['state']}
                if exc.completion_state == 'unknown':
                    result.update(completion_state='unknown',
                                  observed_invocation_id=exc.snapshot['invocation_id'])
                    if op == 'wait_run':
                        result['state'] = state
                return result
            except _AgentWaitExpired:
                return {**identity, 'state': state, 'pending': True}
        if op == 'list_invocations':
            return self.app.list_invocations(agent=payload.get('agent'), run_id=payload.get('run_id'),
                                             after=payload.get('after'), limit=payload.get('limit', 50))
        if op == 'observe_native_activity':
            if payload['invocation_id'] is None:
                raise ValueError('invocation_id is required')
            target = Invocation(self.app, payload['invocation_id'])
            return target.observe_native_activity(timeout=_timeout(payload.get('timeout', .2)))
        if op == 'cancel':
            inv = self.app.invocation(payload['invocation_id'])
            inv.cancel()
            row = self.app.store.get(inv.invocation_id)
            return {'invocation_id': inv.invocation_id, 'state': row['state'],
                    'cancel_requested': bool(row['cancel_requested'])}
        if op == 'status':
            if payload.get('invocation_id') is not None:
                inv = self.app.invocation(payload['invocation_id'])
                row = self.app.store.get(inv.invocation_id)
                metadata = row.get('service')
                service = None if metadata is None else {key: metadata[key] for key in (
                    'service_id', 'session_scope_id', 'session_key', 'config_version', 'config_epoch',
                    'session_mode', 'sequence', 'state', 'quarantined')}
                return {'request_id': row['request_id'], 'invocation_id': inv.invocation_id,
                    'run_id': inv.run.run_id, 'state': row['state'], 'deadline': row['deadline'],
                    'session_id': row['session_id'], 'service': service,
                    'permission_revocation': inv.snapshot.get('permission_revocation'),
                    'run': {'state': inv.run.snapshot['state'], 'usage': inv.run.usage}}
            agents = self.app.spec.to_dict()['agents']
            names = [payload['agent']] if payload.get('agent') else sorted(set(agents) | set(self.app.services.names()))
            result = {}
            for name in names:
                state = self.app.services.service_status(name)
                if state is not None:
                    result[name] = {'service_id': state['service_id'], 'accepting': state['accepting'],
                        'sessions': len(state['sessions']), 'quarantined': sum(bool(s['quarantined']) for s in state['sessions'])}
                elif name in agents and agents[name]['lifetime'] == 'task':
                    result[name] = {'lifetime': 'task'}
                else:
                    result[name] = None
            return result
        if op == 'resume':
            self.app.resume_service(payload['agent'])
            return {'accepting': True}
        mode = payload.get('mode', 'drain')
        if mode not in ('drain', 'cancel'):
            raise ValueError('invalid stop mode')
        timeout = _timeout(payload.get('timeout', 10))
        if payload.get('agent'):
            self.app.stop_service(payload['agent'], mode=mode)
            return {'accepting': False}
        self.request_stop(mode=mode, timeout=timeout)
        return {'stopping': True}

    def request_stop(self, *, mode='drain', timeout=10):
        if mode not in ('drain', 'cancel'):
            raise ValueError('invalid stop mode')
        timeout = _timeout(timeout)
        with self.app._lock:
            with self._stop_lock:
                if not self.stopping.is_set():
                    # The stop acknowledgement follows durable admission
                    # revocation, so a restart cannot forget an acknowledged
                    # stop between the IPC response and the serving loop.
                    self.app.pause_triggers()
                    self.app.services.stop_all(self._services(), mode)
                    if mode == 'cancel':
                        for plan in self.app.store.open_plans():
                            self.app.invocation(plan['root_invocation_id']).cancel()
                    self._stop_mode, self._stop_timeout = mode, timeout
                    self.stopping.set()

    def serve_forever(self):
        if not self._serve_lock.acquire(blocking=False):
            raise HostError('foreground host is already serving or stopping')
        try:
            return self._serve_forever()
        finally:
            self._serve_lock.release()

    def close(self):
        """Close an unstarted foreground server and its application."""
        if not self._serve_lock.acquire(blocking=False):
            raise HostError('foreground host is already serving or stopping')
        try:
            if self._http_cleanup_uncertain:
                raise HostError('HTTP handler cleanup remains unconfirmed; host ownership retained')
            if not self._http_closed:
                try:
                    self.http.close_unstarted()
                except _HTTPAdmissionBusy:
                    raise
                except BaseException:
                    self._http_cleanup_uncertain = True
                    raise
                self._http_closed = True
            if not self._foreground_released:
                self.app._release_foreground(self)
                self._foreground_released = True
            self.app.close()
        finally:
            self._serve_lock.release()

    def _prepare_app_close(self, *, deadline=None):
        # Compatibility for closing an unstarted server through its app. The
        # nonblocking lock prevents a close/serve race and lock-order deadlock.
        if not self._serve_lock.acquire(blocking=False):
            from .application import _ForegroundOwnershipError
            raise _ForegroundOwnershipError('foreground HTTP cleanup is not confirmed; application ownership retained')
        try:
            if self._http_cleanup_uncertain:
                from .application import _ForegroundOwnershipError
                raise _ForegroundOwnershipError('foreground HTTP cleanup is not confirmed; application ownership retained')
            if not self._http_closed:
                if self._serving_started:
                    from .application import _ForegroundOwnershipError
                    raise _ForegroundOwnershipError('foreground HTTP cleanup is not confirmed; application ownership retained')
                try:
                    self.http.close_unstarted()
                except _HTTPAdmissionBusy:
                    raise
                except BaseException:
                    self._http_cleanup_uncertain = True
                    raise
                self._http_closed = True
            if not self._foreground_released:
                if deadline is None:
                    self.app._release_foreground(self)
                else:
                    self.app._release_foreground(self, deadline=deadline)
                self._foreground_released = True
        finally:
            self._serve_lock.release()

    def _serve_forever(self):
        if self._http_cleanup_uncertain:
            raise HostError('HTTP handler cleanup remains unconfirmed; host ownership retained')
        if self._http_closed:
            raise HostError('foreground HTTP server is closed')
        self._serving_started = True
        published = False
        publication_attempted = False
        serving_error = None
        request_errors = []
        try:
            self.app.start()
            publication_attempted = True
            _write_descriptor(self.state_dir, {'port': self.http.server_address[1], 'token': self.token})
            published = True
            while not self.stopping.is_set():
                try:
                    self.http.handle_request()
                except BaseException as exc:
                    startup_error = getattr(self.http, '_handler_start_error', None)
                    if startup_error is None or startup_error is exc:
                        raise
                    request_errors.append(('handle_request', exc))
                startup_error = getattr(self.http, '_handler_start_error', None)
                if startup_error is not None:
                    raise startup_error
            # Draining respects every accepted request's original deadline.
            # The caller's timeout limits cleanup only; it cannot shorten work.
            while True:
                cond = getattr(self.app, "_invocation_wakeup", None)
                if cond is not None:
                    with cond:
                        seq = getattr(self.app, "_invocation_seq", 0)
                else:
                    seq = None
                self.app._pump()
                plans = self.app.store.open_plans()
                now = time.time()
                outstanding = False
                recovery_required = False
                for plan in plans:
                    row = self.app.store.get(plan['root_invocation_id'])
                    rows = self.app.store.run_rows(row['run_id'])
                    unknown = any(entry['state'] == 'recovery_required' for entry in rows)
                    quarantined = bool((row.get('service') or {}).get('quarantined'))
                    if unknown or quarantined:
                        recovery_required = True
                        continue
                    if now < row['deadline']:
                        outstanding = True
                if not outstanding:
                    if recovery_required:
                        raise HostError('accepted work requires recovery; pending intents remain durable')
                    break
                if cond is not None:
                    with cond:
                        if getattr(self.app, "_invocation_seq", 0) == seq:
                            cond.wait(.05)
                else:
                    time.sleep(.05)
        except BaseException as exc:
            serving_error = exc
            raise
        finally:
            cleanup_errors = list(request_errors)
            server_closed = False
            try:
                self.http.server_close()
                server_closed = True
                self._http_closed = True
            except BaseException as exc:
                self._http_cleanup_uncertain = True
                cleanup_errors.append(('server_close', exc))
            # Withdraw while the AgentApp still owns its OS lock, so an old
            # host cannot remove a replacement host's new descriptor.
            if publication_attempted:
                try:
                    # Publication may have committed before its helper raised.
                    # Only withdraw an unconfirmed descriptor if it is ours.
                    ours = published
                    if not ours:
                        try:
                            ours = _read_descriptor(self.state_dir) == {
                                'port': self.http.server_address[1], 'token': self.token}
                        except FileNotFoundError:
                            pass
                    if ours:
                        _descriptor_path(self.state_dir).unlink(missing_ok=True)
                except BaseException as exc:
                    cleanup_errors.append(('descriptor_withdrawal', exc))
            # A failed server_close leaves socket and handler state unknown.
            # Retain the application and its lock: retrying server_close alone
            # cannot establish whether interrupted handler joins completed.
            if server_closed and not self._http_cleanup_uncertain:
                try:
                    self.app._release_foreground(self)
                    self._foreground_released = True
                    self.app.close(timeout=self._stop_timeout)
                except BaseException as exc:
                    cleanup_errors.append(('app_close', exc))
            elif server_closed:
                cleanup_errors.append(('server_close', HostError('HTTP handler cleanup remains unconfirmed')))
            if cleanup_errors:
                priority = next((error for error in
                    ([serving_error] if serving_error is not None else []) +
                    [error for _, error in cleanup_errors]
                    if not isinstance(error, Exception)), None)
                if priority is not None:
                    # Some BaseException subclasses reject metadata. The
                    # chained container retains evidence even in that case.
                    evidence = HostTeardownError(serving_error, cleanup_errors, priority.__cause__)
                    try:
                        priority.host_serving_error = serving_error
                        priority.host_cleanup_errors = tuple(cleanup_errors)
                    except BaseException:
                        pass
                    raise priority from evidence
                if serving_error is None and len(cleanup_errors) == 1:
                    raise cleanup_errors[0][1]
                raise HostTeardownError(serving_error, cleanup_errors) from (
                    serving_error or cleanup_errors[0][1])


class AgentClient:
    """Use the foreground host without opening its AgentApp or SDK stores."""
    def __init__(self, state_dir):
        self.state_dir = Path(state_dir)

    def request(self, operation, **arguments):
        descriptor = _read_descriptor(self.state_dir)
        data = json.dumps({'operation': operation, **arguments}, allow_nan=False).encode('utf-8')
        if len(data) > _MAX_BODY:
            raise ValueError('request is too large')
        request = Request('http://127.0.0.1:' + str(descriptor['port']) + '/v1', data=data,
            headers={'Authorization': 'Bearer ' + descriptor['token'], 'Content-Type': 'application/json'})
        try:
            with _open_local_url(request, timeout=_timeout(arguments.get('timeout', 10)) + 5) as response:
                result = json.load(response)
        except HTTPError as exc:
            try:
                result = json.load(exc)
            except (ValueError, OSError):
                raise HostError('host request failed') from exc
        if not result.get('ok'):
            raise HostError(result.get('error', 'host request failed'))
        return result['value']

    def submit(self, agent, input, *, request_id=None, session_key=None, resume_from=None):
        payload = {} if resume_from is None else {'resume_from': resume_from}
        return self.request('submit', agent=agent, input=input, request_id=request_id,
                            session_key=session_key, **payload)

    def wait(self, invocation_id, *, timeout=10):
        result = self.request('wait', invocation_id=invocation_id, timeout=timeout)
        if result.get('invocation_id') != invocation_id:
            raise HostError('host did not identify the requested invocation in its wait response')
        return result

    def wait_run(self, run_id, *, timeout=10):
        result = self.request('wait_run', run_id=run_id, timeout=timeout)
        if result.get('run_id') != run_id:
            raise HostError('host did not identify the requested Run in its wait response')
        return result

    def list_invocations(self, *, agent=None, run_id=None, after=None, limit=50):
        return self.request('list_invocations', agent=agent, run_id=run_id, after=after, limit=limit)

    def observe_native_activity(self, invocation_id, *, timeout=.2):
        result = self.request('observe_native_activity', invocation_id=invocation_id, timeout=timeout)
        if result.get('invocation_id') != invocation_id:
            raise HostError('host did not identify the requested invocation in its activity response')
        return result

    def cancel(self, invocation_id):
        return self.request('cancel', invocation_id=invocation_id)

    def status(self, *, agent=None, invocation_id=None):
        return self.request('status', agent=agent, invocation_id=invocation_id)

    def stop(self, *, agent=None, mode='drain', timeout=10):
        return self.request('stop', agent=agent, mode=mode, timeout=timeout)

    def resume(self, agent):
        return self.request('resume', agent=agent)

    def permissions_status(self, agent: str) -> dict[str, object]:
        return self.request('permissions_status', agent=agent)

    def revoke_permissions(self, agent: str, *, request_id: str, reason: str | None = None) -> dict[str, object]:
        return self.request('revoke_permissions', agent=agent, request_id=request_id, reason=reason)

    def restore_permissions(self, agent: str, *, request_id: str) -> dict[str, object]:
        return self.request('restore_permissions', agent=agent, request_id=request_id)

    def triggers_status(self):
        return self.request('triggers_status')

    def pause_triggers(self):
        return self.request('pause_triggers')

    def resume_triggers(self):
        return self.request('resume_triggers')
