"""Owned OpenCode server adapter using its public HTTP API."""
import base64
import copy
import errno
from dataclasses import replace
import json
import math
import os
from pathlib import Path
import queue
import re
import secrets
import select
import signal
import shutil
import socket
import subprocess
import sys
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import ProxyHandler, Request, build_opener, urlopen

_STDLIB_SOCKET_MODULE = socket
_STDLIB_SOCKET_CLASS = socket.socket
_STDLIB_SOCKETPAIR = getattr(socket, 'socketpair', None)
try:
    import _socket as _STDLIB_C_SOCKET
except ImportError:
    _STDLIB_C_SOCKET = None

_STDLIB_URLOPEN = urlopen
_LOOPBACK_OPENER = build_opener(ProxyHandler({}))


def _open_local_url(req, *, timeout):
    if urlopen is not _STDLIB_URLOPEN:
        return urlopen(req, timeout=timeout)
    return _LOOPBACK_OPENER.open(req, timeout=timeout)


def _opencode_server_arguments(binary):
    args = [binary, 'serve', '--hostname', '127.0.0.1', '--port', '0', '--pure']
    if os.name == 'nt' and Path(binary).suffix.lower() in ('.cmd', '.bat'):
        comspec = os.environ.get('COMSPEC') or shutil.which('cmd.exe')
        if not comspec:
            raise OpenCodeConfigurationError('Windows cmd.exe not found')
        return [str(Path(comspec).resolve()), '/d', '/s', '/c', *args]
    return args

from .runtime import RuntimeRequest, RuntimeResult
from .proxy import (MeteredProxy, ProxyCleanupUnknownError, _ProxyStartup,
                    _FALLBACK_STARTUPS, _FALLBACK_STARTUPS_LOCK, validate_proxy_configuration)
from .capabilities import RuntimeCapabilities, IsolationRequirement, negotiate_isolation
from .native_events import _OpenCodeEvents, _identifier, _record


class OpenCodeError(RuntimeError):
    def __init__(self, message, *, code=None, error_type=None, provider_code=None):
        super().__init__(message)
        self.code = code
        self.error_type = error_type
        self.provider_code = provider_code


class _ProxyCleanupErrors(RuntimeError):
    """Retain both exact errors without putting their messages in diagnostics."""
    def __init__(self, body, cleanup):
        super().__init__('proxy cleanup failed during execution')
        self.body_error = body
        self.cleanup_error = cleanup
        self.body_cause = None if body is None else body.__cause__
        self.body_context = None if body is None else body.__context__
        self.cleanup_cause = cleanup.__cause__
        self.cleanup_context = cleanup.__context__


_READER_OWNERS = set()
_READER_OWNERS_LOCK = threading.Lock()
_UNCERTAIN_NATIVE_ENDPOINTS = []
_UNCERTAIN_NATIVE_ENDPOINTS_LOCK = threading.Lock()


class _NativeEndpoints:
    """Own returned endpoints; an attempted close remains unknown on failure."""
    def __init__(self):
        self._lock = threading.Lock()
        self._entries = []
        # Returned control sockets may be interrupted while being handed to
        # the caller. Keep their identities separately from process streams,
        # whose close must wait for their process or reader owner.
        self._control_sockets = []
        self._pending = set()
        self._sealed = False

    def begin_acquire(self):
        token = object()
        with self._lock:
            if self._sealed:
                raise RuntimeError('native endpoint acquisition is closed')
            self._pending.add(token)
        return token

    def finish_acquire(self, token):
        with self._lock:
            if self._sealed:
                raise RuntimeError('native endpoint acquisition is closed')
            self._pending.remove(token)

    @property
    def acquisition_pending(self):
        with self._lock:
            return bool(self._pending)

    def track(self, endpoint):
        if endpoint is None:
            return
        with self._lock:
            if self._sealed:
                raise RuntimeError('native endpoint registration is closed')
            if not any(item[0] is endpoint for item in self._entries):
                self._entries.append([endpoint, 'open', None])

    def track_control_socket(self, endpoint):
        with self._lock:
            if self._sealed:
                raise RuntimeError('native endpoint registration is closed')
            if not any(item is endpoint for item in self._control_sockets):
                self._control_sockets.append(endpoint)
        self.track(endpoint)

    def control_sockets(self):
        with self._lock:
            return tuple(self._control_sockets)

    def seal(self):
        with self._lock:
            self._sealed = True

    def close_endpoint(self, endpoint, action=None):
        with self._lock:
            entry = next(item for item in self._entries if item[0] is endpoint)
            self._begin_close_locked(entry)
            if entry[1] == 'closed':
                return
        self._finish_close(endpoint, entry, action)

    @staticmethod
    def _begin_close_locked(entry):
        if entry[1] == 'closed':
            return
        if entry[1] != 'open':
            raise RuntimeError('native endpoint close remains unconfirmed') from entry[2]
        entry[1] = 'unknown'

    def close_returned(self, endpoint):
        """Close a returned endpoint even if its registration was interrupted."""
        with self._lock:
            entry = next((item for item in self._entries if item[0] is endpoint), None)
            if entry is None:
                # An unregistered handoff cannot prove that acquisition was
                # fully accounted for, even if its exact close succeeds.
                self._pending.add(object())
                entry = [endpoint, 'open', None]
                self._entries.append(entry)
            self._begin_close_locked(entry)
            if entry[1] == 'closed':
                return
        self._finish_close(endpoint, entry)

    def _finish_close(self, endpoint, entry, action=None):
        try:
            (endpoint.close if action is None else action)()
        except BaseException as error:
            with self._lock:
                entry[2] = error
            raise
        with self._lock:
            entry[1] = 'closed'

    @property
    def cleanup_complete(self):
        with self._lock:
            return self._sealed and not self._pending and all(entry[1] == 'closed' for entry in self._entries)

    def close(self):
        # Endpoint cleanup is ordered by the native execution owner. An app
        # close must never repeat an uncertain close or close a live endpoint.
        if not self.cleanup_complete:
            from .native_ownership import NativeCleanupUnknownError
            raise NativeCleanupUnknownError('native endpoint cleanup remains unconfirmed')


class _ReaderStreamOwner:
    """Retain the exact reader and stream until their cleanup is confirmed."""
    def __init__(self, worker, stream):
        self.worker, self.stream = worker, stream
        self._lock = threading.Lock()
        self._attempted = False
        self._closed = False
        self._error = None

    @property
    def cleanup_complete(self):
        with self._lock:
            return self._closed

    def close(self):
        with self._lock:
            if self._closed:
                return
            if self._attempted:
                raise RuntimeError('output stream cleanup remains unconfirmed') from self._error
            worker = self.worker
            if (type(worker) is not threading.Thread or not worker._agent_entered.is_set()
                    or threading.Thread.ident.fget(worker) is None):
                raise RuntimeError('output reader start is unconfirmed')
            try:
                threading.Thread.join(worker, 1)
                alive = threading.Thread.is_alive(worker)
            except BaseException as exc:
                self._attempted = True
                self._error = exc
                raise
            if alive:
                raise RuntimeError('output reader has not exited')
            self._attempted = True
            try:
                self.stream.close()
            except BaseException as exc:
                self._error = exc
                raise
            self._closed = True
            # Keep unknown owners retained; remove only after exact close.
            with _READER_OWNERS_LOCK:
                _READER_OWNERS.discard(self)


class _NativeCleanupErrors(RuntimeError):
    def __init__(self, body_error, cleanup_errors):
        super().__init__('native cleanup is unconfirmed')
        self.body_error = body_error
        self.cleanup_errors = tuple(cleanup_errors)
        self.body_cause = None if body_error is None else body_error.__cause__
        self.body_context = None if body_error is None else body_error.__context__


def _raise_native_cleanup(body_error, cleanup_errors):
    evidence = _NativeCleanupErrors(body_error, cleanup_errors)
    for error in (body_error, *cleanup_errors):
        if error is not None and not isinstance(error, Exception):
            raise error.with_traceback(error.__traceback__) from evidence
    from .native_ownership import NativeCleanupUnknownError
    raise NativeCleanupUnknownError('native cleanup is unconfirmed') from evidence


class _ReaderCleanupErrors(RuntimeError):
    def __init__(self, body_error, cleanup_error):
        super().__init__('output reader cleanup is unconfirmed')
        self.body_error, self.cleanup_error = body_error, cleanup_error
        self.body_cause = None if body_error is None else body_error.__cause__
        self.body_context = None if body_error is None else body_error.__context__


def _raise_reader_cleanup(body_error, cleanup_error):
    evidence = _ReaderCleanupErrors(body_error, cleanup_error)
    for error in (body_error, cleanup_error):
        if error is not None and not isinstance(error, Exception):
            raise error.with_traceback(error.__traceback__) from evidence
    from .native_ownership import NativeCleanupUnknownError
    raise NativeCleanupUnknownError('output reader cleanup is unconfirmed') from evidence


def _safe_agent_error(error, secrets_to_remove, proxy_status=None):
    """Keep short diagnostic fields only, never serialize a server error object."""
    error = error if isinstance(error, dict) else {}
    data = error.get('data') if isinstance(error.get('data'), dict) else {}
    raw_type = error.get('name') or error.get('type') or 'AgentError'
    error_type = re.sub(r'[^A-Za-z0-9_.-]', '', str(raw_type))[:80] or 'AgentError'
    if any(isinstance(secret, str) and secret and secret in error_type for secret in secrets_to_remove):
        error_type = 'AgentError'
    raw_code = data.get('statusCode', data.get('status', data.get('code', error.get('code'))))
    code = raw_code if isinstance(raw_code, int) and not isinstance(raw_code, bool) else None
    if code is None and isinstance(proxy_status, int):
        code = proxy_status
    body = data.get('responseBody')
    if isinstance(body, str) and len(body) <= 65536:
        try:
            body = json.loads(body)
        except (ValueError, TypeError):
            body = None
    if not isinstance(body, dict):
        raw_message = data.get('message')
        if isinstance(raw_message, str) and len(raw_message) <= 65536:
            start = raw_message.find('{')
            if start >= 0:
                try:
                    body = json.loads(raw_message[start:])
                except ValueError:
                    pass
    provider_error = body.get('error') if isinstance(body, dict) else None
    provider_error = provider_error if isinstance(provider_error, dict) else {}
    provider_code = provider_error.get('code')
    if (not isinstance(provider_code, str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,79}', provider_code)
            or any(isinstance(secret, str) and secret and secret in provider_code for secret in secrets_to_remove)):
        provider_code = None
    message = provider_error.get('message', data.get('message', error.get('message', '')))
    if not isinstance(message, str):
        message = ''
    for secret in secrets_to_remove:
        if isinstance(secret, str) and secret:
            message = message.replace(secret, '<redacted>')
    message = re.sub(r'https?://[^\s]+', '<url>', message)
    message = re.sub(r'(?i)bearer\s+[^\s,;]+', 'Bearer <redacted>', message)
    message = re.sub(r'(?i)account\s*\([^)]*\)', 'account <redacted>', message)
    message = re.sub(r'(?i)request[ -]?id\s*[:=]\s*[^\s,;]+', 'request id <redacted>', message)
    # Error bodies and request/config fragments may contain arbitrary user data.
    if re.search(r'[{}\[\]]|(?i:request body|headers|api.?key|prompt|config)', message):
        message = ''
    message = ' '.join(message.split())[:240]
    result = 'OpenCode agent error: ' + error_type
    if code is not None:
        result += ' (code ' + str(code) + ')'
    if provider_code:
        result += ' ' + provider_code
    if message:
        result += ': ' + message
    return OpenCodeError(result, code=code, error_type=error_type, provider_code=provider_code)



class OpenCodeConfigurationError(OpenCodeError):
    pass


class OpenCodeUnsupportedBudgetError(OpenCodeConfigurationError):
    """The runtime cannot enforce the requested model budget."""


class OpenCodePermissionError(OpenCodeError):
    pass


class OpenCodeTimeoutError(OpenCodeError):
    pass


class OpenCodeCancelledError(OpenCodeError):
    pass


class OpenCodeStartupError(OpenCodeError):
    """A failure during native guard/server startup before message submission."""


def _windows_guard_connection(listener, token, deadline, cancelled, endpoints=None):
    """Authenticate one guard under a single finite startup window."""
    end = time.monotonic() + min(5, max(0, deadline - time.time()))
    control = None
    try:
        data = bytearray()
        while True:
            if cancelled():
                raise OpenCodeCancelledError('execution cancelled during native guard startup')
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise OpenCodeTimeoutError('native guard startup deadline exceeded')
            if control is None:
                readable, _, _ = select.select([listener], [], [], min(.1, remaining))
                if not readable:
                    continue
                if cancelled():
                    raise OpenCodeCancelledError('execution cancelled during native guard startup')
                remaining = end - time.monotonic()
                if remaining <= 0:
                    raise OpenCodeTimeoutError('native guard startup deadline exceeded')
                listener.settimeout(min(.1, remaining))
                acquisition = None if endpoints is None else endpoints.begin_acquire()
                try:
                    control, _ = listener.accept()
                    if endpoints is not None:
                        endpoints.track_control_socket(control)
                        endpoints.finish_acquire(acquisition)
                except BaseException as original:
                    if control is not None:
                        endpoint, control = control, None
                        _close_native_endpoint(endpoint, original, endpoints, returned=True)
                    raise
                control.set_inheritable(False)
            control.settimeout(min(.1, remaining))
            try:
                block = control.recv(4096)
            except socket.timeout:
                continue
            if not block:
                raise OpenCodeStartupError('native guard closed before authentication')
            data.extend(block)
            if len(data) > 4096:
                raise OpenCodeStartupError('invalid native guard authentication')
            if b'\n' not in data:
                continue
            line, extra = bytes(data).split(b'\n', 1)
            try:
                hello = json.loads(line)
            except (ValueError, UnicodeError):
                raise OpenCodeStartupError('invalid native guard authentication') from None
            if (extra or type(hello) is not dict or set(hello) != {'hello_token'}
                    or type(hello['hello_token']) is not str
                    or not hello['hello_token'].isascii()
                    or not secrets.compare_digest(hello['hello_token'], token)):
                raise OpenCodeStartupError('invalid native guard authentication')
            result, control = control, None
            return result
    finally:
        if control is not None:
            # The accept result can be assigned before registration starts.
            _close_native_endpoint(control, sys.exc_info()[1], endpoints, returned=True)


def _guard_ready(control, operation, deadline, cancelled):
    """Send one operation and await ready without renewing the startup bound."""
    end = time.monotonic() + min(5, max(0, deadline - time.time()))
    payload = (json.dumps(operation, separators=(',', ':'), allow_nan=False) + '\n').encode()
    if len(payload) > 32768:
        raise OpenCodeStartupError('native guard operation is too large')

    def check():
        if cancelled():
            raise OpenCodeCancelledError('execution cancelled during native guard startup')
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise OpenCodeTimeoutError('native guard startup deadline exceeded')
        control.settimeout(min(.1, remaining))

    offset = 0
    while offset < len(payload):
        check()
        try:
            count = control.send(payload[offset:])
        except socket.timeout:
            continue
        if not count:
            raise OpenCodeStartupError('native guard closed before ready')
        offset += count
    data = bytearray()
    while True:
        check()
        try:
            block = control.recv(4096)
        except socket.timeout:
            continue
        if not block:
            raise OpenCodeStartupError('native guard closed before ready')
        data.extend(block)
        if len(data) > 32768:
            raise OpenCodeStartupError('invalid native guard ready message')
        if b'\n' not in data:
            continue
        line, extra = bytes(data).split(b'\n', 1)
        try:
            ready = json.loads(line)
        except (ValueError, UnicodeError):
            raise OpenCodeStartupError('invalid native guard ready message') from None
        if extra or type(ready) is not dict or set(ready) != {'ready'} or ready['ready'] is not True:
            raise OpenCodeStartupError('native guard did not become ready')
        return


class OpenCodeUnknownResultError(OpenCodeError):
    """A submitted message may have run, but its result is unavailable."""


class OpenCodePrelaunchError(OpenCodeError):
    """A failure with a durable prelaunch ownership record."""
    def __init__(self, operation_id, retryable):
        super().__init__('OpenCode process or transport failed')
        self.operation_id = operation_id
        self.retryable = retryable


class OpenCodePrelaunchCancelledError(OpenCodeError):
    """SDK-owned adapter attestation before any native acquisition."""
    def __init__(self, operation_id):
        super().__init__('OpenCode cancelled before native acquisition')
        self.operation_id = operation_id


def _raise_prelaunch_cancel(context):
    record = getattr(context, '_record_native_prelaunch_cancel', None)
    if record is None:
        raise OpenCodeCancelledError('execution cancelled')
    raise OpenCodePrelaunchCancelledError(record())


class OpenCodeAdapter:
    """Native adapter; host_tools_revision identifies immutable host runtime grants.

    The host must change that revision when shell, MCP, model variants or local
    model availability change, including private options; it is not a content
    fingerprint.
    """
    def __init__(self, executable: str | None = None, provider_config: dict | None = None, *,
                 allow_shell: bool = False, mcp_servers: dict | None = None,
                 host_tools_revision: str | None = None, unavailable_models: list[str] | None = None,
                 workspace_mcp: tuple[str, ...] = ()):
        if type(allow_shell) is not bool or (mcp_servers is not None and not isinstance(mcp_servers, dict)):
            raise OpenCodeConfigurationError('invalid host tool grants')
        servers = {} if mcp_servers is None else mcp_servers
        unavailable = [] if unavailable_models is None else unavailable_models
        if (type(workspace_mcp) is not tuple
                or any(type(name) is not str or name not in servers for name in workspace_mcp)
                or len(workspace_mcp) != len(set(workspace_mcp))):
            raise OpenCodeConfigurationError('workspace MCP grants must name distinct host-configured servers')
        if (type(unavailable) is not list or any(not self._valid_model(m) for m in unavailable)
                or len(unavailable) != len(set(unavailable))):
            raise OpenCodeConfigurationError('invalid unavailable model list')
        if unavailable and host_tools_revision is None:
            raise OpenCodeConfigurationError('host runtime grant revision is required for model availability')
        if host_tools_revision is not None and (not isinstance(host_tools_revision, str)
                or not host_tools_revision.strip() or '\x00' in host_tools_revision):
            raise OpenCodeConfigurationError('invalid host tools revision')
        if (allow_shell or servers) and host_tools_revision is None:
            raise OpenCodeConfigurationError('host tools revision is required for grants')
        if isinstance(provider_config, dict):
            for provider in provider_config.values():
                models = provider.get('models', {}) if isinstance(provider, dict) else {}
                if isinstance(models, dict) and any(isinstance(model, dict) and 'variants' in model
                                                  for model in models.values()) and host_tools_revision is None:
                    raise OpenCodeConfigurationError('host runtime grant revision is required for model variants')
        for name, server in servers.items():
            if (not isinstance(name, str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', name)
                    or name == 'dispatcher' or name.startswith('dispatcher_')
                    or not isinstance(server, dict)
                    or set(server) - {'type', 'command', 'environment', 'timeout'}
                    or server.get('type') != 'local'):
                raise OpenCodeConfigurationError('invalid host MCP configuration')
            command = server.get('command')
            environment = server.get('environment', {})
            timeout = server.get('timeout', 30000)
            max_timeout = (1 << 31) - 1 if name in workspace_mcp else 300000
            if (not isinstance(command, list) or not command
                    or any(not isinstance(arg, str) or not arg or '\x00' in arg for arg in command)
                    or not isinstance(environment, dict)
                    or any(not isinstance(k, str) or not k or '=' in k or '\x00' in k
                           or not isinstance(v, str) or '\x00' in v for k, v in environment.items())
                    or type(timeout) is not int or not 1 <= timeout <= max_timeout):
                raise OpenCodeConfigurationError('invalid host MCP configuration')
        self.executable = executable or 'opencode'
        self.provider_config = None if provider_config is None else copy.deepcopy(provider_config)
        self._allow_shell = allow_shell
        if any(name.startswith(other + '_') for name in servers for other in servers if name != other):
            raise OpenCodeConfigurationError('host MCP permissions must use distinct namespaces')
        self._mcp_servers = copy.deepcopy(servers)
        self._workspace_mcp = frozenset(workspace_mcp)
        self._host_tools_revision = host_tools_revision
        self._unavailable_models = frozenset(unavailable)

    @staticmethod
    def _valid_model(model):
        return (type(model) is str and '/' in model and all(model.split('/', 1))
                and not any(c.isspace() or ord(c) < 32 for c in model))

    @property
    def host_tools_revision(self):
        return self._host_tools_revision

    def allows_workspace_mcp(self, names):
        return self._workspace_mcp.issuperset(names)

    def validate_configuration(self, config):
        if not isinstance(config, dict) or not isinstance(config.get('tools', {}), dict):
            raise OpenCodeConfigurationError('invalid tool configuration')
        tools = config.get('tools', {})
        shell, mcp = tools.get('shell', False), tools.get('mcp', [])
        if type(shell) is not bool or not isinstance(mcp, list) or any(not isinstance(n, str) for n in mcp):
            raise OpenCodeConfigurationError('invalid tool configuration')
        if len(mcp) != len(set(mcp)):
            raise OpenCodeConfigurationError('invalid tool configuration')
        if shell and not self._allow_shell:
            raise OpenCodeConfigurationError('shell is not granted by host')
        if any(name not in self._mcp_servers for name in mcp):
            raise OpenCodeConfigurationError('MCP server is not granted by host')
        runtime = config.get('runtime', {})
        if isinstance(runtime, dict) and runtime.get('model') is None and not runtime.get('fallbacks'):
            self._model_variant(config)
        else:
            self._select_model(config)

    def _provider_for_model(self, model, *, catalog_required):
        provider, model_id = model.split('/', 1)
        data = self.provider_config.get(provider) if isinstance(self.provider_config, dict) else None
        if not isinstance(data, dict) or set(data) - {'npm', 'name', 'options', 'models'}:
            raise OpenCodeConfigurationError('selected provider is not configured')
        if data.get('npm') not in ('@ai-sdk/openai-compatible', '@ai-sdk/anthropic'):
            raise OpenCodeConfigurationError('unsupported provider')
        options = data.get('options')
        if not isinstance(options, dict) or set(options) != {'baseURL', 'apiKey'}:
            raise OpenCodeConfigurationError('provider requires only baseURL and apiKey options')
        if not isinstance(options['baseURL'], str):
            raise OpenCodeConfigurationError('invalid provider configuration')
        try:
            url = urlsplit(options['baseURL'])
            valid = (url.scheme in ('http', 'https') and url.hostname and not url.username and not url.password
                     and not url.query and not url.fragment and url.port != 0
                     and isinstance(options['apiKey'], str) and bool(options['apiKey']))
        except (TypeError, ValueError):
            valid = False
        if not valid:
            raise OpenCodeConfigurationError('invalid provider configuration')
        models = data.get('models', {})
        if not isinstance(models, dict) or ((catalog_required or models) and model_id not in models):
            raise OpenCodeConfigurationError('model is not in host catalog')
        entry = models.get(model_id)
        if entry is not None and (not isinstance(entry, dict) or set(entry) - {'name', 'variants', 'token_budget'}
                                  or entry.get('name', model_id) != model_id):
            raise OpenCodeConfigurationError('unsupported model configuration')
        if catalog_required and entry is None:
            raise OpenCodeConfigurationError('model is not in host catalog')
        return data

    def _select_model(self, config):
        runtime = config.get('runtime', {})
        if not isinstance(runtime, dict):
            raise OpenCodeConfigurationError('invalid runtime configuration')
        model, fallbacks = runtime.get('model'), runtime.get('fallbacks', [])
        if not self._valid_model(model) or type(fallbacks) is not list or any(not self._valid_model(m) for m in fallbacks):
            raise OpenCodeConfigurationError('invalid model selection')
        candidates = [model, *fallbacks]
        if len(set(candidates)) != len(candidates):
            raise OpenCodeConfigurationError('duplicate model selection')
        if fallbacks and (not isinstance(self.provider_config, dict) or self.host_tools_revision is None):
            raise OpenCodeConfigurationError('fallbacks require a host catalog and revision')
        for candidate in candidates:
            candidate_config = copy.deepcopy(config)
            candidate_config['runtime']['model'] = candidate
            if self.provider_config is not None:
                self._provider_for_model(candidate, catalog_required=bool(fallbacks))
            self._model_variant(candidate_config)
        for candidate in candidates:
            if candidate not in self._unavailable_models:
                return candidate
        raise OpenCodeConfigurationError('all configured models are unavailable')

    def _model_variant(self, config):
        runtime = config.get('runtime', {})
        if not isinstance(runtime, dict):
            raise OpenCodeConfigurationError('invalid runtime configuration')
        variant = runtime.get('reasoning')
        if variant is None:
            return None
        if type(variant) is not str or not variant.strip() or '\x00' in variant:
            raise OpenCodeConfigurationError('invalid reasoning variant')
        model = runtime.get('model')
        if not isinstance(model, str) or '/' not in model or not all(model.split('/', 1)):
            raise OpenCodeConfigurationError('runtime.model must be provider/model')
        provider, model_id = model.split('/', 1)
        data = self.provider_config.get(provider) if isinstance(self.provider_config, dict) else None
        models = data.get('models') if isinstance(data, dict) else None
        model_data = models.get(model_id) if isinstance(models, dict) else None
        variants = model_data.get('variants') if isinstance(model_data, dict) else None
        if (self.host_tools_revision is None or not isinstance(model_data, dict)
                or set(model_data) - {'name', 'variants', 'token_budget'} or model_data.get('name', model_id) != model_id
                or not isinstance(variants, dict) or variant not in variants):
            raise OpenCodeConfigurationError('reasoning variant is not granted for the selected model')
        options = variants[variant]
        # Only admit options known to reach the selected SDK provider. In
        # particular, arbitrary variant keys can otherwise be silently ignored.
        if (data.get('npm') != '@ai-sdk/openai-compatible' or '.' in provider
                or type(options) is not dict or set(options) != {'reasoningEffort'}
                or type(options['reasoningEffort']) is not str
                or options['reasoningEffort'] not in ('low', 'medium', 'high', 'xhigh', 'max')):
            raise OpenCodeConfigurationError('invalid reasoning variant options')
        return variant, copy.deepcopy(options)

    def _tool_configuration(self, tool_config, context, deadline):
        permission = {'*': 'deny', 'dispatcher_*': 'allow'}
        if tool_config.get('shell'):
            permission['bash'] = 'allow'
        if tool_config.get('network'):
            permission.update({'webfetch': 'allow', 'websearch': 'allow'})
        servers = {name: copy.deepcopy(self._mcp_servers[name]) for name in tool_config.get('mcp', [])}
        for name in servers:
            permission[name + '_*'] = 'allow'
        if context.tool_endpoint:
            servers['dispatcher'] = {'type': 'local', 'enabled': True,
                'command': [sys.executable, '-m', 'dispatcher_sdk.agents.bridge'],
                'timeout': min(2_147_483_647, max(1, math.ceil((deadline - time.time()) * 1000)))}
        return permission, servers

    def token_budget_policy(self, config):
        from .token_budget import validate_policy
        if self.host_tools_revision is None:
            raise OpenCodeUnsupportedBudgetError('token budgets require a versioned host catalog')
        selected = self._select_model(config)
        # Validate every configured fallback before choosing any one of them.
        runtime = config['runtime']
        policies = {}
        for model in [runtime['model'], *runtime.get('fallbacks', [])]:
            data = self._provider_for_model(model, catalog_required=True)
            entry = data['models'][model.split('/', 1)[1]]
            try:
                policies[model] = validate_policy(entry.get('token_budget'))
            except ValueError as error:
                raise OpenCodeUnsupportedBudgetError('model has no valid host-attested token bound') from error
        return policies[selected]

    def capabilities(self):
        return {'resume': True, 'tools': True, 'model_turn_accounting': 'provider_request',
                'technical_retries': 'verified_native_prelaunch',
                'providers': ['openai-compatible', 'anthropic'], 'native_file_tools': False,
                'host_tools_revision': self.host_tools_revision,
                'shell': self._allow_shell, 'mcp': sorted(self._mcp_servers),
                'isolation': RuntimeCapabilities(sdk_file_tools=True).to_mapping()}

    def execute(self, request: RuntimeRequest, context) -> RuntimeResult:
        # A capability report cannot register a native launcher or weaken a
        # requested boundary. This executes before any model/process startup.
        negotiate_isolation(IsolationRequirement(request.config.get('files', {}).get('mode', 'tools')),
                            RuntimeCapabilities.from_mapping(self.capabilities()['isolation']))
        runtime = request.config.get('runtime', {})
        model = runtime.get('model')
        if not isinstance(model, str) or '/' not in model or not all(model.split('/', 1)):
            raise OpenCodeConfigurationError('runtime.model must be provider/model')
        tool_config = request.config.get('tools', {})
        self.validate_configuration(request.config)
        selected_model = self._select_model(request.config)
        token_required = (request.config.get('budget', {}).get('tokens') is not None
                          or getattr(context, 'token_budget_required', lambda: False)())
        token_policy = self.token_budget_policy(request.config) if token_required else None
        if selected_model != model:
            selected_config = copy.deepcopy(request.config)
            selected_config['runtime']['model'] = selected_model
            request = replace(request, config=selected_config)
            model = selected_model
        if bool(context.tool_endpoint) != bool(context.tool_token):
            raise OpenCodeConfigurationError('tool endpoint and token must be supplied together')
        binary = shutil.which(self.executable)
        if not binary:
            raise OpenCodeConfigurationError('OpenCode executable not found')
        binary = str(Path(binary).resolve())
        if not (sys.platform.startswith('linux') or os.name == 'nt'):
            raise OpenCodeConfigurationError('durable native process cleanup requires Linux or Windows')
        _opencode_server_arguments(binary)
        if context.cancelled():
            _raise_prelaunch_cancel(context)
        if time.time() >= request.deadline:
            raise OpenCodeTimeoutError('execution deadline exceeded')

        provider, model_id = model.split('/', 1)
        if self.provider_config is None:
            env_providers = {
                'anthropic': ('ANTHROPIC_API_KEY', 'ANTHROPIC_BASE_URL',
                              'https://api.anthropic.com/v1', '@ai-sdk/anthropic'),
                'openai': ('OPENAI_API_KEY', 'OPENAI_BASE_URL',
                           'https://api.openai.com/v1', '@ai-sdk/openai-compatible'),
            }
            selected = env_providers.get(provider)
            if selected is None:
                raise OpenCodeConfigurationError('selected provider requires explicit configuration')
            key_name, url_name, default_url, npm = selected
            key = os.environ.get(key_name)
            if not key:
                raise OpenCodeConfigurationError('selected provider credential is missing')
            provider_data = {'npm': npm, 'options': {
                'baseURL': os.environ.get(url_name, default_url), 'apiKey': key}}
        else:
            provider_data = self.provider_config.get(provider)
        if not isinstance(provider_data, dict):
            raise OpenCodeConfigurationError('selected provider is not configured')
        if set(provider_data) - {'npm', 'name', 'options', 'models'}:
            raise OpenCodeConfigurationError('unsupported provider configuration')
        npm = provider_data.get('npm')
        provider_types = {'@ai-sdk/openai-compatible': 'openai-compatible', '@ai-sdk/anthropic': 'anthropic'}
        if npm not in provider_types:
            raise OpenCodeConfigurationError('only OpenAI-compatible and Anthropic providers are supported')
        options = provider_data.get('options')
        if not isinstance(options, dict) or set(options) != {'baseURL', 'apiKey'}:
            raise OpenCodeConfigurationError('provider requires only baseURL and apiKey options')
        models = provider_data.get('models', {})
        if not isinstance(models, dict) or (models and model_id not in models):
            raise OpenCodeConfigurationError('selected model is not in host catalog')
        if models and (not isinstance(models[model_id], dict) or
                       set(models[model_id]) - {'name', 'variants', 'token_budget'} or
                       models[model_id].get('name', model_id) != model_id):
            raise OpenCodeConfigurationError('unsupported model configuration')
        try:
            validate_proxy_configuration(options['baseURL'], options['apiKey'], provider_types[npm])
        except (ValueError, TypeError) as exc:
            raise OpenCodeConfigurationError('invalid provider configuration') from exc
        startup = _ProxyStartup()
        register_before = getattr(context, 'register_resource_before_acquire', None)
        fallback = register_before is None
        if fallback:
            with _FALLBACK_STARTUPS_LOCK:
                _FALLBACK_STARTUPS.add(startup)
            register_resource = getattr(context, 'register_resource', None)
            if register_resource is not None:
                register_resource(startup)
        else:
            register_before(startup)
        startup_failed = True
        try:
            try:
                proxy = MeteredProxy(options['baseURL'], options['apiKey'], context, request.deadline,
                                     provider_types[npm], token_policy=token_policy, token_model=model_id, _startup=startup)
                startup.attach(proxy)
                startup_failed = False
            except BaseException as startup_error:
                if not isinstance(startup_error, Exception):
                    try:
                        startup_error.proxy_startup_owner = startup
                    except BaseException:
                        pass
                    raise
                raise ProxyCleanupUnknownError('proxy startup cleanup is unconfirmed') from startup_error
            return self._execute_metered(request, context, binary, provider, model_id, proxy, npm)
        finally:
            if not startup_failed:
                body_error = sys.exc_info()[1]
                body_traceback = None if body_error is None else body_error.__traceback__
                cleanup_error = None
                try:
                    startup.close()
                    if fallback and startup.cleanup_complete:
                        with _FALLBACK_STARTUPS_LOCK:
                            _FALLBACK_STARTUPS.discard(startup)
                except BaseException as exc:
                    cleanup_error = exc
                if cleanup_error is not None:
                    evidence = _ProxyCleanupErrors(body_error, cleanup_error)
                    if body_error is not None and not isinstance(body_error, Exception):
                        raise body_error.with_traceback(body_traceback) from evidence
                    if not isinstance(cleanup_error, Exception):
                        raise cleanup_error.with_traceback(cleanup_error.__traceback__) from evidence
                    raise ProxyCleanupUnknownError('proxy cleanup is unconfirmed') from evidence

    def _execute_metered(self, request, context, binary, provider, model_id, proxy, npm):
        tool_config = request.config.get('tools', {})
        # Run in a stable SDK-owned directory. The workspace is available only via
        # scoped SDK tools, so project configuration and instructions cannot load.
        root = Path(request.state_dir).resolve()
        work = root / 'opencode-work'
        for name in ('home', 'data', 'config', 'cache', 'state'):
            (root / name).mkdir(parents=True, exist_ok=True)
        password = secrets.token_urlsafe(32)
        permission, servers = self._tool_configuration(tool_config, context, request.deadline)
        config = {'permission': permission, 'autoupdate': False,
                  'enabled_providers': [provider], 'model': provider + '/' + model_id,
                  'small_model': provider + '/' + model_id,
                  'provider': {provider: {'npm': npm, 'name': provider,
                      'models': {model_id: {'name': model_id}},
                      'options': {'baseURL': proxy.base_url + ('/v1' if npm == '@ai-sdk/anthropic' else ''), 'apiKey': proxy.token}}}}
        variant = self._model_variant(request.config)
        if variant is not None:
            name, options = variant
            config['provider'][provider]['models'][model_id]['variants'] = {name: options}
        if servers:
            config['mcp'] = servers
        env = {k: os.environ[k] for k in ('PATH', 'SYSTEMROOT', 'WINDIR', 'TEMP', 'TMP', 'TMPDIR') if k in os.environ}
        env.update({'HOME': str(root / 'home'), 'XDG_DATA_HOME': str(root / 'data'),
                    'XDG_CONFIG_HOME': str(root / 'config'), 'XDG_CACHE_HOME': str(root / 'cache'),
                    'XDG_STATE_HOME': str(root / 'state'), 'OPENCODE_DISABLE_PROJECT_CONFIG': '1',
                    'OPENCODE_DISABLE_EXTERNAL_SKILLS': '1', 'OPENCODE_DISABLE_AUTOUPDATE': '1',
                    'OPENCODE_SERVER_PASSWORD': password, 'OPENCODE_CONFIG_CONTENT': json.dumps(config),
                    'PYTHONPATH': os.pathsep.join(p for p in sys.path if p)})
        if context.tool_endpoint:
            env.update({'DISPATCHER_TOOL_ENDPOINT': context.tool_endpoint, 'DISPATCHER_TOOL_TOKEN': context.tool_token,
                        'DISPATCHER_TOOL_DEADLINE': str(request.deadline)})
        auth = base64.b64encode(('opencode:' + password).encode()).decode()
        activity = getattr(context, 'native_activity', None)
        prompt_part_id = 'prt_' + secrets.token_hex(16) if activity is not None else None
        process = None
        output_reader = None
        output_owner = None
        event_owner = None
        control = None
        operation = None
        session = request.session_id
        submitted = False
        submit_entered = threading.Event()
        session_observed = False
        session_terminal = False
        base = None

        def session_phase(phase, **fields):
            if activity is not None:
                _record(activity, 'phase', 'session', phase, session_id=_identifier(session), **fields)

        def http(method, path, body=None, timeout=2):
            data = None if body is None else json.dumps(body).encode()
            req = Request(base + path, data=data, method=method,
                          headers={'Authorization': 'Basic ' + auth, 'Content-Type': 'application/json'})
            with _open_local_url(req, timeout=timeout) as response:
                return json.load(response)

        startup_cancelled = getattr(context, 'native_startup_cancelled', None)
        if startup_cancelled is None:
            startup_cancelled = lambda: context.cancelled()
        endpoints = _NativeEndpoints()
        register_resource = getattr(context, 'register_resource', None)
        if register_resource is not None:
            register_resource(endpoints)
        try:
            from .native_guard import _send
            if context.cancelled():
                _raise_prelaunch_cancel(context)
            try:
                operation = context.prepare_native()
            except PermissionError:
                if context.cancelled():
                    _raise_prelaunch_cancel(context)
                raise
            try:
                _prepare_native_workdir(work)
            except OSError as original:
                _raise_prelaunch_failure(context, operation, original)
            control, guard_control = _prepare_guard_control(context, operation, os.name == 'nt', endpoints)
            endpoints.track(control)
            endpoints.track(guard_control)
            try:
                arguments = _opencode_server_arguments(binary)
                if os.name == 'nt':
                    token = secrets.token_urlsafe(32)
                    acquisition = endpoints.begin_acquire()
                    process = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_windows_guard',
                        str(guard_control.getsockname()[1]), *arguments],
                        cwd=work, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL, close_fds=True)
                    endpoints.track(process.stdin)
                    endpoints.track(process.stdout)
                    endpoints.finish_acquire(acquisition)
                    try:
                        process.stdin.write((json.dumps({'hello_token': token}) + '\n').encode())
                        process.stdin.flush()
                    finally:
                        _close_native_endpoint(process.stdin, sys.exc_info()[1], endpoints)
                    control = _windows_guard_connection(guard_control, token, request.deadline, startup_cancelled, endpoints)
                    endpoints.track(control)
                else:
                    acquisition = endpoints.begin_acquire()
                    process = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_guard',
                        str(guard_control.fileno()), *arguments],
                        cwd=work, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL, pass_fds=(guard_control.fileno(),))
                    endpoints.track(process.stdout)
                    endpoints.finish_acquire(acquisition)
            finally:
                _close_native_endpoint(guard_control, sys.exc_info()[1], endpoints)
            _guard_ready(control, operation, request.deadline, startup_cancelled)
            from .application import _InvocationContext
            if sys.platform.startswith('linux') and type(context) is _InvocationContext:
                context._authorize_linux_native_guard(operation['operation_id'])
            else:
                context.authorize_native(operation['operation_id'])
            if context.cancelled() or time.time() >= request.deadline:
                raise OpenCodeCancelledError('execution cancelled before native launch')
            _send(control, {'start': True})
            control.settimeout(None)
            output = queue.Queue()
            output_entered = threading.Event()
            def read_server_output():
                output_entered.set()
                for line in process.stdout:
                    match = re.search(rb'opencode server listening on http://127\.0\.0\.1:(\d+)', line)
                    if match:
                        output.put(int(match.group(1)))
            output_reader = threading.Thread(target=read_server_output, daemon=True)
            output_reader._agent_entered = output_entered
            output_owner = _ReaderStreamOwner(output_reader, process.stdout)
            with _READER_OWNERS_LOCK:
                _READER_OWNERS.add(output_owner)
            register_resource = getattr(context, 'register_resource', None)
            if register_resource is not None:
                register_resource(output_owner)
            register_worker = getattr(context, 'register_worker', None)
            if register_worker is not None:
                register_worker(output_reader)
            output_reader.start()
            while base is None:
                if context.cancelled():
                    raise OpenCodeCancelledError('execution cancelled')
                if time.time() >= request.deadline:
                    raise OpenCodeTimeoutError('server startup deadline exceeded')
                if process.poll() is not None:
                    raise OpenCodeStartupError('OpenCode server exited during startup', code=process.returncode)
                try:
                    base = 'http://127.0.0.1:' + str(output.get(timeout=.1))
                except queue.Empty:
                    pass
            while True:
                if context.cancelled():
                    raise OpenCodeCancelledError('execution cancelled')
                if time.time() >= request.deadline:
                    raise OpenCodeTimeoutError('server startup deadline exceeded')
                if process.poll() is not None:
                    raise OpenCodeStartupError('OpenCode server exited during startup', code=process.returncode)
                try:
                    health = http('GET', '/global/health', timeout=min(1, max(.05, request.deadline - time.time())))
                    if health.get('healthy'):
                        break
                except (OSError, URLError, ValueError):
                    time.sleep(.1)
            if session is None:
                created = http('POST', '/session', {})
                session = created.get('id')
                if not isinstance(session, str) or not session:
                    raise OpenCodeStartupError('server did not return a session ID')
            context.bind_session(session)
            if context.cancelled():
                raise OpenCodeCancelledError('execution cancelled')
            if activity is not None:
                session_observed = True
                _record(activity, 'source', 'session', 'observed')
                tool_names = frozenset(getattr(context, 'native_tool_names', ()))
                tool_names |= {key for key in ('bash', 'webfetch', 'websearch') if permission.get(key) == 'allow'}
                event_owner = _OpenCodeEvents(urlsplit(base).port, auth, session, request.deadline, activity,
                                              tool_names, prompt_part_id=prompt_part_id)
                endpoints.track(event_owner)
                if register_worker is not None:
                    register_worker(event_owner.worker)
                event_owner.start()
                if context.cancelled():
                    raise OpenCodeCancelledError('execution cancelled')
                if time.time() >= request.deadline:
                    raise OpenCodeTimeoutError('execution deadline exceeded before message submission')
            body = {'model': {'providerID': provider, 'modelID': model_id},
                    'parts': [{'type': 'text', 'text': request.prompt + '\n\nInput:\n' + json.dumps(request.input, ensure_ascii=False)}]}
            if prompt_part_id is not None:
                body['parts'][0]['id'] = prompt_part_id
            if variant is not None:
                body['variant'] = variant[0]
            results = queue.Queue(maxsize=1)
            def submit():
                submit_entered.set()
                try:
                    session_phase('session_submit_started')
                    results.put((True, http('POST', '/session/' + quote(session, safe='') + '/message', body,
                                             timeout=max(.1, request.deadline - time.time()))))
                except Exception as exc:
                    results.put((False, exc))
            submitted = True
            submit_worker = threading.Thread(target=submit, daemon=True)
            submit_worker._agent_entered = submit_entered
            if register_worker is not None:
                register_worker(submit_worker)
            submit_worker.start()
            while True:
                try:
                    ok, value = results.get(timeout=min(.2, max(.01, request.deadline - time.time())))
                    break
                except queue.Empty:
                    if context.cancelled() or time.time() >= request.deadline:
                        try:
                            if http('POST', '/session/' + quote(session, safe='') + '/abort', {}, timeout=1) is True:
                                session_phase('session_abort_acknowledged')
                        except Exception:
                            pass
                        if context.cancelled():
                            raise OpenCodeCancelledError('execution cancelled after submission; result unknown')
                        raise OpenCodeTimeoutError('deadline exceeded after submission; result unknown')
                    if process.poll() is not None:
                        raise OpenCodeUnknownResultError('server exited after message submission')
            if not ok:
                if isinstance(value, HTTPError) and value.code in (401, 403):
                    raise OpenCodePermissionError('OpenCode rejected the request') from value
                raise OpenCodeUnknownResultError('message submission failed; result may be unknown',
                                                 code=value.code if isinstance(value, HTTPError) else proxy.last_status) from value
            if not isinstance(value, dict) or not isinstance(value.get('parts'), list):
                raise OpenCodeUnknownResultError('invalid OpenCode message response')
            info = value.get('info', {})
            message_id = None
            if isinstance(info, dict) and info.get('sessionID') == session and info.get('role') == 'assistant':
                message_id = _identifier(info.get('id'), 'msg_')
            if message_id is not None:
                session_terminal = True
                session_phase('session_response_received', message_id=message_id)
                error = info.get('error')
                if isinstance(error, dict) and error.get('name') == 'MessageAbortedError':
                    session_phase('session_aborted', message_id=message_id)
            if event_owner is not None:
                event_owner.drain_response(message_id)
            if info.get('error'):
                private_values = [value for server in self._mcp_servers.values()
                                  for value in (*server['command'], *server.get('environment', {}).values())]
                def private_strings(value):
                    if isinstance(value, str):
                        return [value]
                    if isinstance(value, dict):
                        return [item for child in value.values() for item in private_strings(child)]
                    if isinstance(value, list):
                        return [item for child in value for item in private_strings(child)]
                    return []
                if variant is not None:
                    private_values.extend(private_strings(variant[1]))
                raise _safe_agent_error(info['error'],
                    (proxy.api_key, proxy.token, password, context.tool_token, *private_values), proxy.last_status)
            text = ''.join(part.get('text', '') for part in value['parts'] if part.get('type') == 'text')
            return RuntimeResult(output=text, session_id=session,
                                 metadata={'opencode_version': health.get('version'), 'process_cleanup': 'completed',
                                           'selected_model': provider + '/' + model_id})
        except HTTPError as exc:
            if exc.code in (401, 403):
                raise OpenCodePermissionError('OpenCode rejected the request') from exc
            if not submitted and not submit_entered.is_set():
                raise OpenCodeStartupError('OpenCode API request failed', code=exc.code) from exc
            raise OpenCodeError('OpenCode API request failed', code=exc.code) from exc
        except (OSError, URLError) as exc:
            if submitted or submit_entered.is_set():
                raise OpenCodeUnknownResultError('OpenCode transport failed after submission') from exc
            raise OpenCodeStartupError('OpenCode process or transport failed') from exc
        finally:
            try:
                if session_observed:
                    if session_terminal:
                        _record(activity, 'source', 'session', 'closed')
                    else:
                        reason = 'session_ended_unconfirmed' if submit_entered.is_set() else 'submission_not_observed'
                        _record(activity, 'source', 'session', 'unknown', reason)
            finally:
                _cleanup_native(control, process, output_owner, context, operation, sys.exc_info()[1],
                                endpoints, event_owner)


def _close_native_endpoint(endpoint, body_error, endpoints=None, *, returned=False):
    # Retain the exact endpoint before close, including interrupted closes.
    with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
        _UNCERTAIN_NATIVE_ENDPOINTS.append(endpoint)
    try:
        if endpoints is None:
            endpoint.close()
        elif returned:
            endpoints.close_returned(endpoint)
        else:
            endpoints.close_endpoint(endpoint)
    except BaseException as close_error:
        _raise_native_cleanup(body_error, [close_error])
    with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
        for index, retained in enumerate(_UNCERTAIN_NATIVE_ENDPOINTS):
            if retained is endpoint:
                del _UNCERTAIN_NATIVE_ENDPOINTS[index]
                break


def _prepare_native_workdir(work):
    # This private directory is reused on retry, including if mkdir completed
    # before an error was observed. No process or endpoint is acquired here.
    work.mkdir(parents=True, exist_ok=True)


def _raise_prelaunch_failure(context, operation, original):
    try:
        receipt = context.abort_native_prelaunch(operation['operation_id'])
        identity_keys = ('invocation_id', 'execution_id', 'lease_id', 'effect_id', 'attempt', 'fence', 'deadline')
        expected = {key: operation[key] for key in identity_keys}
        expected.update(operation_id=operation['operation_id'], launch='not_launched')
        if (type(receipt) is not dict or receipt.keys() != expected.keys()
                or any(type(receipt[key]) is not type(value) or receipt[key] != value
                       for key, value in expected.items())):
            raise RuntimeError('native prelaunch receipt is unconfirmed')
    except BaseException as receipt_error:
        _raise_native_cleanup(original, [receipt_error])
    raise OpenCodePrelaunchError(operation['operation_id'], original.errno in {
        errno.EAGAIN, errno.ENOMEM, errno.ENFILE, errno.EMFILE, errno.ENOBUFS}) from original


def _prepare_guard_control(context, operation, windows, endpoints=None):
    try:
        if windows:
            acquisition = None if endpoints is None else endpoints.begin_acquire()
            guard = None
            try:
                guard = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                if endpoints is not None:
                    endpoints.track_control_socket(guard)
                    endpoints.finish_acquire(acquisition)
                guard.bind(('127.0.0.1', 0))
                guard.listen(1)
                return None, guard
            except BaseException as original:
                if guard is not None:
                    _close_native_endpoint(guard, original, endpoints, returned=True)
                raise
        acquisition = None if endpoints is None else endpoints.begin_acquire()
        pair = None
        raw_a = raw_b = None
        sock_a = sock_b = None
        use_direct_socketpair = (
            _STDLIB_C_SOCKET is not None
            and hasattr(_STDLIB_C_SOCKET, 'socketpair')
            and socket is _STDLIB_SOCKET_MODULE
            and getattr(socket, 'socket', None) is _STDLIB_SOCKET_CLASS
            and getattr(socket, 'socketpair', None) is _STDLIB_SOCKETPAIR
        )
        try:
            if use_direct_socketpair:
                family = getattr(socket, 'AF_UNIX', socket.AF_INET)
                sock_type = socket.SOCK_STREAM
                proto = 0
                try:
                    raw_a, raw_b = _STDLIB_C_SOCKET.socketpair(family, sock_type, proto)
                except OSError:
                    if endpoints is not None:
                        endpoints.finish_acquire(acquisition)
                    raise
                fd_a = raw_a.detach()
                try:
                    sock_a = socket.socket(family, sock_type, proto, fileno=fd_a)
                except BaseException:
                    os.close(fd_a)
                    raise
                raw_a = None
                fd_b = raw_b.detach()
                try:
                    sock_b = socket.socket(family, sock_type, proto, fileno=fd_b)
                except BaseException:
                    os.close(fd_b)
                    raise
                raw_b = None
                pair = (sock_a, sock_b)
            else:
                pair = socket.socketpair()
            if endpoints is not None:
                endpoints.track_control_socket(pair[0])
                endpoints.track_control_socket(pair[1])
                endpoints.finish_acquire(acquisition)
            return pair
        except BaseException as original:
            errors = []
            for raw in (raw_a, raw_b):
                if raw is not None:
                    try:
                        raw.close()
                    except BaseException as error:
                        errors.append(error)
            cleanup_targets = (() if pair is None else pair)
            if not cleanup_targets and (sock_a is not None or sock_b is not None):
                cleanup_targets = tuple(item for item in (sock_a, sock_b) if item is not None)
            for endpoint in cleanup_targets:
                try:
                    _close_native_endpoint(endpoint, original, endpoints, returned=True)
                except BaseException as error:
                    errors.append(error)
            if errors:
                _raise_native_cleanup(original, errors)
            raise
    except OSError as original:
        if endpoints is not None and endpoints.acquisition_pending:
            raise
        _raise_prelaunch_failure(context, operation, original)


def _cleanup_native(control, process, output_owner, context, operation, body_error, endpoints=None, event_owner=None):
    cleanup_errors = []
    waited = False
    if event_owner is not None:
        try:
            endpoints.close_returned(event_owner)
        except BaseException as exc:
            cleanup_errors.append(exc)
    if control is not None:
        try:
            if endpoints is None:
                control.close()
            else:
                endpoints.close_endpoint(control)
        except BaseException as exc:
            cleanup_errors.append(exc)
    if endpoints is not None:
        # The helper may have returned a socket before its caller received or
        # assigned it. Close only registered control sockets here, never the
        # process streams. close_returned refuses an unconfirmed prior close.
        for endpoint in endpoints.control_sockets():
            if endpoint is control:
                continue
            try:
                endpoints.close_returned(endpoint)
            except BaseException as exc:
                cleanup_errors.append(exc)
    if process is not None:
        try:
            process.wait(timeout=8)
            waited = True
        except BaseException as exc:
            cleanup_errors.append(exc)
        if output_owner is not None:
            try:
                if endpoints is None:
                    output_owner.close()
                else:
                    endpoints.close_endpoint(process.stdout, output_owner.close)
            except BaseException as exc:
                cleanup_errors.append(exc)
        elif waited and process.stdout is not None:
            try:
                if endpoints is None:
                    process.stdout.close()
                else:
                    endpoints.close_endpoint(process.stdout)
            except BaseException as exc:
                cleanup_errors.append(exc)
    if endpoints is not None:
        endpoints.seal()
        if not endpoints.cleanup_complete:
            cleanup_errors.append(RuntimeError('native endpoint cleanup remains unconfirmed'))
    if process is not None and waited and not cleanup_errors:
        try:
            context.complete_native(operation['operation_id'])
        except BaseException as exc:
            cleanup_errors.append(exc)
    if cleanup_errors:
        _raise_native_cleanup(body_error, cleanup_errors)
