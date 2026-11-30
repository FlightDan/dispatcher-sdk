"""Bounded metadata observation from an owned OpenCode instance's event stream."""
from http.client import HTTPException, HTTPResponse
import json
import re
import socket
import threading
import time


_HANDSHAKE_SECONDS = .5
_RESPONSE_DRAIN_SECONDS = .1
_HEARTBEAT_TIMEOUT = 15  # OpenCode sends heartbeats every 10 seconds.
_MAX_FRAME = 1024 * 1024
_MAX_PARTS = 512
_ID = re.compile(r'[A-Za-z0-9_.-]{1,192}\Z')
_PART_PHASES = {'pending': 'tool_pending', 'running': 'tool_running',
                'completed': 'tool_completed', 'error': 'tool_error'}
_RUNNER_PHASES = {'tool.input.started': 'tool_pending', 'tool.input.delta': 'tool_input_delta',
                  'tool.input.ended': 'tool_input_ended', 'tool.called': 'tool_running',
                  'tool.success': 'tool_completed', 'tool.failed': 'tool_error'}


def _identifier(value, prefix=''):
    return value if type(value) is str and value.startswith(prefix) and _ID.fullmatch(value) else None


def _record(activity, method, *args, **fields):
    # Diagnostic consumers must not interrupt native execution.
    try:
        getattr(activity, method)(*args, **fields)
    except Exception:
        pass


class _EventOverflow(Exception):
    pass


class _OpenCodeEvents:
    def __init__(self, port, auth, session_id, deadline, activity, tool_names, *, prompt_part_id):
        self._port, self._auth = port, auth
        self._session_id, self._deadline = session_id, deadline
        self._activity, self._tool_names = activity, tool_names
        self._prompt_part_id = prompt_part_id
        self._prompt_message_id = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._lock = threading.Lock()
        self._progress = threading.Condition(self._lock)
        self._socket = None
        self._state = None
        self._start_attempted = False
        self._wire_closed = False
        self.worker = threading.Thread(target=self._run, daemon=True, name='opencode-events')
        self.worker._agent_entered = threading.Event()
        self._parts = {}
        self._assistant_messages = {}
        self._pre_prompt_messages = set()
        self._bound_messages = set()
        self._delta_seen = set()

    def start(self):
        self._start_attempted = True
        self.worker.start()
        if not self._ready.wait(min(_HANDSHAKE_SECONDS, max(0, self._deadline - time.time()))):
            self._source('unknown', 'unavailable', opening=True)
            with self._lock:
                if self._state != 'observed':
                    self._interrupt()

    def _source(self, state, reason=None, *, opening=False):
        with self._lock:
            if self._state == 'unknown' or (opening and self._state is not None):
                return
            self._state = state
            _record(self._activity, 'source', 'opencode', state, reason)
            self._ready.set()
            self._progress.notify_all()

    def drain_response(self, message_id):
        # The SSE connection can lag behind the separate prompt response.
        # Wait briefly for the exact assistant's completion frame.
        with self._progress:
            reached = self._progress.wait_for(
                lambda: self._assistant_messages.get(message_id) or self._state != 'observed',
                timeout=min(_RESPONSE_DRAIN_SECONDS, max(0, self._deadline - time.time())),
            )
            prompt_bound = self._prompt_message_id is not None
        if not reached:
            self._source('unknown', 'response_boundary_unconfirmed' if prompt_bound else 'prompt_binding_unconfirmed')

    def _interrupt(self):
        # Caller holds _lock. Interrupt reads while preserving the worker's
        # ownership of the exact HTTP response and socket closes.
        self._stop.set()
        if self._socket is not None:
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self):
        with self._lock:
            self._interrupt()
        if self._start_attempted:
            worker = self.worker
            if threading.Thread.ident.fget(worker) is None:
                raise RuntimeError('OpenCode event reader start is unconfirmed')
            threading.Thread.join(worker, 1)
            if threading.Thread.is_alive(worker) or not self._wire_closed:
                raise RuntimeError('OpenCode event reader cleanup is unconfirmed')
        if self._state == 'observed':
            if self._prompt_message_id is None:
                self._source('unknown', 'prompt_binding_unconfirmed')
            else:
                self._source('closed')

    def _run(self):
        self.worker._agent_entered.set()
        reason = 'disconnected'
        try:
            self._read_wire()
        except _EventOverflow:
            reason = 'overflow'
        except (OSError, HTTPException, UnicodeError, ValueError, RecursionError):
            pass
        finally:
            if not self._stop.is_set():
                if self._state is None and reason != 'overflow':
                    reason = 'unavailable'
                self._source('unknown', reason)

    def _read_wire(self):
        with self._lock:
            if self._stop.is_set():
                self._wire_closed = True
                return
            try:
                sock = self._socket = socket.socket()
            except OSError:
                self._wire_closed = True
                raise
        response = None
        response_open_attempted = False
        response_closed = False
        try:
            try:
                timeout = self._deadline - time.time()
                if timeout <= 0:
                    return
                sock.settimeout(min(_HANDSHAKE_SECONDS, timeout))
                sock.connect(('127.0.0.1', self._port))
                sock.sendall((f'GET /event HTTP/1.1\r\nHost: 127.0.0.1:{self._port}\r\n'
                              f'Authorization: Basic {self._auth}\r\nAccept: text/event-stream\r\n'
                              'Connection: close\r\n\r\n').encode('ascii'))
                response_open_attempted = True
                response = HTTPResponse(sock)
                response.begin()
                if response.status != 200 or response.headers.get_content_type() != 'text/event-stream':
                    return
                sock.settimeout(min(_HEARTBEAT_TIMEOUT, timeout))
                self._read_events(response)
            finally:
                if response is not None:
                    response.close()
                response_closed = response is not None or not response_open_attempted
        finally:
            with self._lock:
                sock.close()
                self._socket = None
                self._wire_closed = response_closed

    def _read_events(self, response):
        line = bytearray()
        data = bytearray()
        frame_bytes = 0
        while not self._stop.is_set() and time.time() < self._deadline:
            chunk = response.read1(8192)
            if not chunk:
                return
            fragments = chunk.split(b'\n')
            for fragment in fragments[:-1]:
                frame_bytes += len(fragment) + 1
                if frame_bytes > _MAX_FRAME:
                    raise _EventOverflow
                line.extend(fragment)
                complete = line.removesuffix(b'\r')
                line.clear()
                if not complete:
                    if data:
                        self._event(json.loads(data))
                    data.clear()
                    frame_bytes = 0
                elif complete.startswith(b'data:'):
                    if data:
                        data.append(10)
                    data.extend(complete[5:].removeprefix(b' '))
            frame_bytes += len(fragments[-1])
            if frame_bytes > _MAX_FRAME:
                raise _EventOverflow
            line.extend(fragments[-1])

    def _event(self, event):
        if not isinstance(event, dict):
            return
        kind, properties = event.get('type'), event.get('properties')
        if type(kind) is not str or not isinstance(properties, dict):
            return
        if kind == 'server.connected':
            self._source('observed', opening=True)
        elif self._state == 'observed' and not self._stop.is_set():
            if kind == 'message.part.updated':
                self._part(properties)
            elif kind == 'message.part.delta':
                self._part_delta(properties)
            elif kind == 'message.updated':
                self._message(properties)
            elif kind.startswith('session.next.'):
                self._runner_event(kind.removeprefix('session.next.'), properties)

    def _part(self, props):
        part = props.get('part')
        if not isinstance(part, dict) or part.get('sessionID') != self._session_id:
            return
        if props.get('sessionID') != self._session_id:
            return
        message_id = _identifier(part.get('messageID'), 'msg_')
        part_id = _identifier(part.get('id'))
        if message_id and part.get('type') == 'text' and part_id == self._prompt_part_id:
            self._bind_prompt(message_id)
            return
        if message_id and self._prompt_message_id is None and len(self._pre_prompt_messages) < _MAX_PARTS:
            self._pre_prompt_messages.add(message_id)
        if part.get('type') != 'tool' or message_id not in self._assistant_messages:
            return
        call_id = _identifier(part.get('callID'))
        state = part.get('state')
        status = state.get('status') if isinstance(state, dict) else None
        phase = _PART_PHASES.get(status) if type(status) is str else None
        if not (part_id and call_id and phase):
            return
        key = message_id, part_id
        previous = self._parts.get(key)
        if previous is not None and (previous[0] != call_id or previous[2] == phase):
            return
        if previous is None and len(self._parts) >= _MAX_PARTS:
            raise _EventOverflow
        tool = _identifier(part.get('tool'))
        self._parts[key] = call_id, tool, phase
        self._phase(phase, message_id, call_id, part_id=part_id, tool=tool)

    def _bind_prompt(self, message_id):
        with self._progress:
            if self._prompt_message_id in (None, message_id):
                self._prompt_message_id = message_id
                self._bound_messages.add(message_id)
                return
        self._source('unknown', 'prompt_binding_conflict')

    def _part_delta(self, props):
        if (props.get('sessionID') != self._session_id or props.get('field') not in ('input', 'raw')
                or type(props.get('delta')) is not str):
            return
        message_id, part_id = map(_identifier, (props.get('messageID'), props.get('partID')))
        known = self._parts.get((message_id, part_id))
        if known is not None:
            delta_key = (message_id, known[0], part_id)
            if delta_key in self._delta_seen:
                return
            if len(self._delta_seen) < _MAX_PARTS:
                self._delta_seen.add(delta_key)
            self._phase('tool_input_delta', message_id, known[0], part_id=part_id, tool=known[1])

    def _message(self, props):
        info = props.get('info')
        if (props.get('sessionID') != self._session_id or not isinstance(info, dict)
                or info.get('sessionID') != self._session_id):
            return
        message_id = _identifier(info.get('id'), 'msg_')
        if not message_id:
            return
        role = info.get('role')
        parent_id = _identifier(info.get('parentID'), 'msg_')
        if role != 'assistant':
            with self._progress:
                if self._prompt_message_id is None:
                    if len(self._pre_prompt_messages) < _MAX_PARTS:
                        self._pre_prompt_messages.add(message_id)
                elif (message_id not in self._pre_prompt_messages
                      and (parent_id in self._bound_messages or role in ('user', 'tool'))
                      and len(self._bound_messages) < _MAX_PARTS * 2):
                    self._bound_messages.add(message_id)
            return
        if self._prompt_message_id is None or parent_id not in self._bound_messages:
            return
        timestamps = info.get('time')
        completed = timestamps.get('completed') if isinstance(timestamps, dict) else None
        with self._progress:
            if len(self._assistant_messages) >= _MAX_PARTS and message_id not in self._assistant_messages:
                raise _EventOverflow
            self._assistant_messages.setdefault(message_id, False)
            if len(self._bound_messages) < _MAX_PARTS * 2:
                self._bound_messages.add(message_id)
            if type(completed) in (int, float) and completed > 0:
                self._assistant_messages[message_id] = True
                self._progress.notify_all()

    def _runner_event(self, kind, props):
        # The newer session runner supplies call and assistant identities
        # directly, without an OpenCode v1 part ID.
        phase = _RUNNER_PHASES.get(kind)
        if phase is None or props.get('sessionID') != self._session_id:
            return
        if phase == 'tool_input_delta' and type(props.get('delta')) is not str:
            return
        message_id, call_id = map(_identifier, (props.get('assistantMessageID'), props.get('callID')))
        if message_id in self._assistant_messages and call_id:
            if phase == 'tool_input_delta':
                delta_key = (message_id, call_id, None)
                if delta_key in self._delta_seen:
                    return
                if len(self._delta_seen) < _MAX_PARTS:
                    self._delta_seen.add(delta_key)
            self._phase(phase, message_id, call_id, tool=_identifier(props.get('name' if kind == 'tool.input.started' else 'tool')))

    def _phase(self, phase, message_id, call_id, *, part_id=None, tool=None):
        _record(self._activity, 'phase', 'opencode', phase, session_id=self._session_id, message_id=message_id,
                tool_call_id=call_id, part_id=part_id, tool_name=tool if tool in self._tool_names else None)
