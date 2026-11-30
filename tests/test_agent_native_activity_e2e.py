"""Opt-in Linux test with real OpenCode and a local scripted SSE provider.

Set DISPATCHER_OPENCODE_EXECUTABLE to the native OpenCode binary. Set
DISPATCHER_NATIVE_ACTIVITY_EVIDENCE to retain the sampled activity as JSON.
"""
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import shlex
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.host import AgentClient, AgentServer
from dispatcher_sdk.agents.opencode import OpenCodeAdapter
from dispatcher_sdk.agents.proxy import MeteredProxy
from dispatcher_sdk.agents.tools import ToolServer


_DEADLINE_SECONDS = 60
_STARTUP_SECONDS = 35
_CHECKPOINT_SECONDS = 10
_TOOL = 'dispatcher_file_write'
_CALLS = {'call_native_first': 'first.txt', 'call_native_second': 'second.txt'}
_PRIVATE = 'native-activity-payload-must-stay-private'
_RESULT = 'NATIVE_ACTIVITY_COMPLETE'
_REVIEW_MODEL = 'reviewer-fixture'
_REVIEW_RESULT = 'NATIVE_ACTIVITY_REVIEWED'
_BINARY = os.environ.get('DISPATCHER_OPENCODE_EXECUTABLE')


class _Gate:
    def __init__(self, timeout=_CHECKPOINT_SECONDS):
        self.timeout = timeout
        self.arrived = threading.Event()
        self.release = threading.Event()

    def stop(self):
        self.arrived.set()
        if not self.release.wait(self.timeout):
            raise TimeoutError('native activity fixture gate was not released')


def _sse(turn, model, delta, finish_reason=None):
    event = {'id': f'completion-{turn}', 'object': 'chat.completion.chunk',
             'created': int(time.time()), 'model': model,
             'choices': [{'index': 0, 'delta': delta, 'finish_reason': finish_reason}]}
    return b'data: ' + json.dumps(event).encode() + b'\n\n'


class _LocalProvider:
    def __init__(self, *, with_tools, hold_followup=False, stream_partial_tool=False, supervision=False):
        self._with_tools = with_tools
        self._stream_partial_tool = stream_partial_tool
        self._lock = threading.Lock()
        self.requests = []
        self.reviewer_observations = queue.Queue()
        self.auxiliary_requests = 0
        self.errors = queue.Queue()
        self.first_byte = _Gate(_STARTUP_SECONDS if supervision else _CHECKPOINT_SECONDS)
        self.followup = _Gate() if hold_followup else None
        self.tool_started = _Gate() if stream_partial_tool else None
        self.partial_arguments = _Gate() if stream_partial_tool else None
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *_args):
                pass

            def do_POST(self):
                try:
                    if self.path != '/v1/chat/completions':
                        raise ValueError('unexpected local fixture endpoint')
                    body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                    names = {tool['function']['name'] for tool in body.get('tools', [])}
                    with fixture._lock:
                        if _TOOL in names and body['model'] == _REVIEW_MODEL:
                            turn = None
                        elif _TOOL in names:
                            fixture.requests.append(body)
                            turn = len(fixture.requests)
                        else:
                            fixture.auxiliary_requests += 1
                            turn = 0
                    chunks = fixture._review_response(body) if turn is None else fixture._response(turn, body)
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/event-stream')
                    self.send_header('Content-Length', str(sum(map(len, chunks))))
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    if turn == 1:
                        fixture.first_byte.stop()
                    if turn == 2 and fixture.followup is not None:
                        fixture.followup.stop()
                    for index, chunk in enumerate(chunks):
                        self.wfile.write(chunk)
                        self.wfile.flush()
                        if turn == 1 and fixture._stream_partial_tool:
                            if index == 0:
                                fixture.tool_started.stop()
                            elif index == 1:
                                fixture.partial_arguments.stop()
                except Exception as exc:
                    fixture.errors.put(exc)
                    self.close_connection = True

        self._server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self._server.server_port}/v1'
        self._thread = threading.Thread(target=self._server.serve_forever,
                                        kwargs={'poll_interval': 0.05}, daemon=True)

    def _response(self, turn, request):
        tools = self._with_tools and turn == 1
        delta = {'role': 'assistant'}
        if turn == 0:
            # OpenCode can issue a separate tool-free title-generation request.
            delta['content'] = 'Native activity fixture'
        elif tools:
            delta['tool_calls'] = [
                {'index': index, 'id': call_id, 'type': 'function', 'function': {
                    'name': _TOOL, 'arguments': json.dumps({'path': path, 'content': _PRIVATE})}}
                for index, (call_id, path) in enumerate(_CALLS.items())]
        else:
            if self._with_tools:
                returned = {message['tool_call_id']: str(message['content'])
                            for message in request['messages'] if message.get('role') == 'tool'}
                if turn != 2 or returned.keys() != _CALLS.keys():
                    raise AssertionError(f'expected both native tool responses, got {sorted(returned)!r}')
                if any(path not in returned[call] or 'bytes_written' not in returned[call]
                       for call, path in _CALLS.items()):
                    raise AssertionError('both real SDK file writes must reach the model follow-up')
            elif turn != 1:
                raise AssertionError('unexpected follow-up model turn')
            delta['content'] = _RESULT
        model = request['model']
        if tools and self._stream_partial_tool:
            first, second = delta['tool_calls']
            arguments = first['function']['arguments']
            first['function']['arguments'] = ''
            started = {'role': 'assistant', 'tool_calls': [first]}
            # Hold this JSON without its closing brace, then finish the first
            # call and introduce the second real call in the same model turn.
            partial = {'tool_calls': [{'index': 0, 'function': {'arguments': arguments[:-1]}}]}
            remaining = {'tool_calls': [{'index': 0, 'function': {'arguments': arguments[-1:]}}, second]}
            deltas = [started, partial, remaining]
        else:
            deltas = [delta]
        return [*(_sse(turn, model, value) for value in deltas),
                _sse(turn, model, {}, 'tool_calls' if tools else 'stop'), b'data: [DONE]\n\n']

    def _review_response(self, request):
        for message in request['messages']:
            if message['role'] != 'user':
                continue
            content = message['content']
            if isinstance(content, list):
                content = ''.join(part['text'] for part in content if part['type'] == 'text')
            _, marker, encoded = content.rpartition('\n\nInput:\n')
            if marker:
                value = json.loads(encoded)
                if isinstance(value, dict) and 'supervision_observation' in value:
                    self.reviewer_observations.put(value['supervision_observation'])
                    return [_sse('reviewer', _REVIEW_MODEL, {'role': 'assistant', 'content': _REVIEW_RESULT}),
                            _sse('reviewer', _REVIEW_MODEL, {}, 'stop'), b'data: [DONE]\n\n']
        raise AssertionError('real reviewer did not receive the supervision observation')

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_args):
        for gate in (self.first_byte, self.followup, self.tool_started, self.partial_arguments):
            if gate is not None:
                gate.release.set()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(_CHECKPOINT_SECONDS)


@contextmanager
def _app(provider, state, *, host=False, supervision=False):
    binary = shutil.which(_BINARY)
    if binary is None:
        raise ValueError('DISPATCHER_OPENCODE_EXECUTABLE does not identify an executable')
    # The state directory may be on a noexec tmpfs. Exec the real binary with
    # OpenCode's optional catalog fetch and default plugins disabled.
    with tempfile.TemporaryDirectory(prefix='dispatcher-opencode-', dir='/tmp') as launcher_root:
        launcher = Path(launcher_root) / 'opencode-fixture'
        launcher.write_text('#!/bin/sh\n'
                            'export OPENCODE_DISABLE_MODELS_FETCH=true\n'
                            'export OPENCODE_DISABLE_DEFAULT_PLUGINS=true\n'
                            f'exec {shlex.quote(str(Path(binary).resolve()))} "$@"\n', encoding='utf-8')
        launcher.chmod(0o700)
        adapter = OpenCodeAdapter(executable=str(launcher), provider_config={'activity': {
            'npm': '@ai-sdk/openai-compatible',
            'options': {'baseURL': provider.url, 'apiKey': 'local-fixture-key'},
        }})
        writer = {
            'runtime': {'model': 'activity/fixture'}, 'files': {'write': list(_CALLS.values())},
            'budget': {'seconds': _DEADLINE_SECONDS, 'model_turns': 6},
        }
        definitions = {'writer': writer}
        defaults = {}
        if supervision:
            writer['supervision'] = {'enabled': True, 'interval_seconds': 1, 'metrics': ['artifact_versions'],
                                     'diagnostic_agent': 'reviewer', 'actions': ['diagnose']}
            definitions['reviewer'] = {'runtime': {'model': 'activity/' + _REVIEW_MODEL},
                                       'trigger': {'mode': 'call'}, 'access': {'send': ['writer']}}
            defaults = {'concurrency': {'application': 3},
                        'budget': {'seconds': _DEADLINE_SECONDS, 'agent_calls': 5, 'model_turns': 6}}
        spec = ApplicationSpec(definitions, defaults=defaults)
        if host:
            with _host(spec, state, adapter) as hosted:
                yield hosted
        else:
            with AgentApp(spec, state_dir=state, adapter=adapter) as app:
                yield app


@contextmanager
def _host(spec, state_dir, adapter):
    server = AgentServer(spec, state_dir=state_dir, adapter=adapter)
    errors = queue.Queue()

    def serve():
        try:
            server.serve_forever()
        except Exception as error:
            errors.put(error)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        end = time.monotonic() + _STARTUP_SECONDS
        while not (state_dir / 'agent-host.json').is_file():
            if not errors.empty():
                raise errors.get_nowait()
            if time.monotonic() >= end:
                raise TimeoutError('native activity foreground host did not start')
            time.sleep(.05)
        yield server.app, AgentClient(state_dir)
    finally:
        if thread.is_alive():
            server.request_stop(timeout=15)
            thread.join(_DEADLINE_SECONDS)
        if thread.is_alive():
            raise TimeoutError('native activity foreground host did not stop')
        if not errors.empty():
            raise errors.get_nowait()


def _phases(activity, source, **labels):
    return [event for event in activity['events'] if event['source'] == source and 'phase' in event
            and all(event.get(name) == value for name, value in labels.items())]


def _names(events):
    return [event['phase'] for event in events]


@unittest.skipUnless(sys.platform.startswith('linux') and _BINARY,
                     'Set DISPATCHER_OPENCODE_EXECUTABLE to run real Linux OpenCode tests')
class NativeActivityE2ETests(unittest.TestCase):
    def setUp(self):
        evidence_dir = os.environ.get('DISPATCHER_NATIVE_ACTIVITY_EVIDENCE')
        self.evidence = {}
        if evidence_dir:
            self.addCleanup(self._write_evidence, Path(evidence_dir))

    def _write_evidence(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / (self._testMethodName + '.json')
        path.write_text(json.dumps(self.evidence, indent=2) + '\n', encoding='utf-8')

    def _observe(self, invocation, checkpoint, predicate, *, client=None):
        end = time.monotonic() + _CHECKPOINT_SECONDS
        while True:
            activity = (invocation.observe_native_activity(timeout=.5) if client is None
                        else client.observe_native_activity(invocation.invocation_id, timeout=.5))
            self.evidence[checkpoint] = activity
            if predicate(activity):
                self.assertEqual(activity['invocation_id'], invocation.invocation_id)
                self.assertGreater(activity['attempt'], 0)
                self.assertGreater(activity['fence'], 0)
                self.assertNotIn(_PRIVATE, json.dumps(activity))
                self._assert_last_confirmed(activity)
                return activity
            if time.monotonic() >= end:
                self.fail(f'{checkpoint}: last observed phases were '
                          f'{[(row["source"], row.get("phase")) for row in activity["events"]]!r}; '
                          f'sources were {activity["sources"]!r}')
            time.sleep(.05)

    def _await(self, gate, provider, checkpoint, *, timeout=_CHECKPOINT_SECONDS):
        if not gate.arrived.wait(timeout):
            self.fail(f'{checkpoint}: fixture gate was not reached; '
                      f'provider errors {list(provider.errors.queue)!r}; '
                      f'{len(provider.requests)} main and {provider.auxiliary_requests} auxiliary requests')

    def _turns_with(self, activity, required, absent):
        phases = {}
        for event in _phases(activity, 'proxy'):
            phases.setdefault(event['turn_id'], set()).add(event['phase'])
        return {turn for turn, observed in phases.items() if required <= observed and not absent & observed}

    def _assert_last_confirmed(self, activity):
        events = activity['events']
        active_cycle = max((event['cycle'] for event in events), default=None)
        last = None
        by_source = {}
        for event in events:
            if event['cycle'] == active_cycle and 'phase' in event:
                last = event
                by_source[event['source']] = event
        self.assertEqual(activity['last_confirmed'], last)
        for name, source in activity['sources'].items():
            self.assertEqual(source['last_confirmed'], by_source.get(name), name)

    def _assert_order(self, events, expected):
        names = _names(events)
        self.assertTrue(set(expected) <= set(names), names)
        positions = [names.index(phase) for phase in expected]
        self.assertEqual(positions, sorted(positions), names)

    def _finish(self, invocation, provider):
        self.assertEqual(invocation.wait(timeout=25), _RESULT)
        snapshot = invocation.snapshot
        result = snapshot['result']
        self.evidence['terminal'] = {'state': snapshot['state'], 'session_id': snapshot['session_id'],
                                     'metadata': result['value']['metadata'], 'attempt': result['attempt'],
                                     'fence': result['fence'], 'execution_id': result['execution_id'],
                                     'main_model_requests': len(provider.requests),
                                     'auxiliary_model_requests': provider.auxiliary_requests}
        self.assertTrue(result['value']['metadata']['opencode_version'])
        self.assertTrue(provider.errors.empty(), list(provider.errors.queue))
        return snapshot

    def test_live_model_transfer_and_two_native_tools(self):
        upstream = _LocalProvider(with_tools=True, stream_partial_tool=True)
        forwarding, admitting, writing = _Gate(), _Gate(), _Gate()
        send = MeteredProxy._forward_chunk
        admit = ToolServer._admit
        write = FileTools.write

        def pause_forward(handler, chunk):
            if b'call_native_first' in chunk:
                forwarding.stop()
            send(handler, chunk)

        def pause_admit(server):
            admitting.stop()
            return admit(server)

        def pause_write(files, path, content):
            writing.stop()
            return write(files, path, content)

        with tempfile.TemporaryDirectory(prefix='native-activity-') as directory, upstream, ExitStack() as stack:
            state_dir = Path(directory) / 'state'
            app, client = stack.enter_context(_app(upstream, state_dir, host=True))
            stack.enter_context(patch.object(MeteredProxy, '_forward_chunk', staticmethod(pause_forward)))
            stack.enter_context(patch.object(ToolServer, '_admit', pause_admit))
            stack.enter_context(patch.object(FileTools, 'write', pause_write))
            for gate in (upstream.first_byte, upstream.tool_started, upstream.partial_arguments,
                         forwarding, admitting, writing):
                stack.callback(gate.release.set)

            accepted = client.submit('writer', 'Run the fixture through both real SDK tools',
                                     request_id='native-activity-two-tools')
            invocation = app.invocation(accepted['invocation_id'])
            self._await(upstream.first_byte, upstream, 'before model response bytes', timeout=_STARTUP_SECONDS)
            waiting = self._observe(invocation, 'waiting_upstream', lambda activity: self._turns_with(
                activity, {'model_request_sent'}, {'model_first_byte'}), client=client)
            self.assertFalse(_phases(waiting, 'tools'))
            self.assertFalse([event for event in _phases(waiting, 'opencode') if 'tool_call_id' in event])
            upstream.first_byte.release.set()

            self._await(forwarding, upstream, 'before SDK downstream write')
            before_forward = self._observe(invocation, 'blocked_forwarding', lambda activity: self._turns_with(
                activity, {'model_first_byte', 'proxy_forward_started'}, {'proxy_forwarded'}))
            turns = self._turns_with(waiting, {'model_request_sent'}, {'model_first_byte'}) & self._turns_with(
                before_forward, {'model_first_byte', 'proxy_forward_started'}, {'proxy_forwarded'})
            self.assertEqual(len(turns), 1, turns)
            turn = turns.pop()
            self.assertFalse(_phases(before_forward, 'tools'))
            self.assertFalse([event for event in _phases(before_forward, 'opencode') if 'tool_call_id' in event])
            forwarding.release.set()

            self._await(upstream.tool_started, upstream, 'after provider sent tool start')
            self._observe(invocation, 'tool_started_no_arguments', lambda activity:
                          'proxy_forwarded' in _names(_phases(activity, 'proxy', turn_id=turn)))
            # Wait out proxy progress coalescing so the incomplete continuation
            # gets a distinct upstream activity observation.
            time.sleep(.3)
            upstream.tool_started.release.set()
            self._await(upstream.partial_arguments, upstream, 'before final tool argument bytes')
            partial = self._observe(invocation, 'partial_tool_arguments', lambda activity:
                                    'model_response_activity' in _names(_phases(activity, 'proxy', turn_id=turn))
                                    and 'tool_pending' in _names(_phases(
                                        activity, 'opencode', tool_call_id='call_native_first')))
            native = partial['sources']['opencode']['last_confirmed']
            self.assertEqual(native['tool_call_id'], 'call_native_first')
            self.assertIn(native['phase'], {'tool_pending', 'tool_input_delta'})
            self.assertFalse(_phases(partial, 'tools'))
            self.assertNotIn('model_response_finished', _names(_phases(partial, 'proxy', turn_id=turn)))
            upstream.partial_arguments.release.set()

            self._await(admitting, upstream, 'before SDK dispatch admission')
            before_admit = self._observe(invocation, 'blocked_admission', lambda activity:
                                         'tool_arguments_received' in _names(_phases(activity, 'tools'))
                                         and 'tool_running' in _names(_phases(activity, 'opencode')))
            self.assertTrue(_phases(before_admit, 'tools'))
            self.assertNotIn('tool_dispatched', _names(_phases(before_admit, 'tools')))
            self.assertIn('proxy_forwarded', _names(_phases(before_admit, 'proxy', turn_id=turn)))
            admitting.release.set()

            self._await(writing, upstream, 'inside the admitted SDK file callback')
            before_return = self._observe(invocation, 'blocked_callback', lambda activity:
                                          'tool_dispatched' in _names(_phases(activity, 'tools')))
            self.assertNotIn('tool_returned', _names(_phases(before_return, 'tools')))
            writing.release.set()

            result = self._finish(invocation, upstream)
            self.assertEqual(len(upstream.requests), 2)
            final = self._observe(invocation, 'finished', lambda activity:
                                  _names(_phases(activity, 'tools')).count('tool_response_sent') == 2
                                  and _names(_phases(activity, 'opencode')).count('tool_completed') == 2
                                  and 'session_response_received' in _names(_phases(activity, 'session')))
            self.assertEqual((final['execution_id'], final['attempt'], final['fence']),
                             (result['result']['execution_id'], result['result']['attempt'],
                              result['result']['fence']))
            self._assert_order(_phases(final, 'proxy', turn_id=turn),
                               ['model_request_sent', 'model_first_byte', 'proxy_forward_started',
                                'proxy_forwarded', 'model_response_finished'])
            native_events = [event for event in _phases(final, 'opencode') if 'tool_call_id' in event]
            self.assertEqual({event['tool_call_id'] for event in native_events}, _CALLS.keys())
            for call in _CALLS:
                events = _phases(final, 'opencode', tool_call_id=call)
                self._assert_order(events, ['tool_pending', 'tool_running', 'tool_completed'])
                self.assertEqual({event['session_id'] for event in events}, {result['session_id']})
                self.assertEqual(len({event['part_id'] for event in events}), 1)
            tools = _phases(final, 'tools')
            bridge_calls = {event['bridge_call_id'] for event in tools}
            self.assertEqual(len(bridge_calls), 2)
            for call in bridge_calls:
                events = _phases(final, 'tools', bridge_call_id=call)
                self.assertEqual(_names(events), ['tool_arguments_read_started', 'tool_arguments_received',
                                                  'tool_dispatched', 'tool_returned', 'tool_response_sent'])
                self.assertNotIn('tool_name', events[0])
                self.assertTrue(all(event.get('tool_name') == 'file_write' for event in events[1:]))
                self.assertTrue(all('tool_call_id' not in event for event in events))
            self.assertEqual(final['tool_bridge_correlation'], 'unknown')
            for path in _CALLS.values():
                found = list((state_dir / 'invocations').glob(f'*/workspace/{path}'))
                self.assertEqual([file.read_text(encoding='utf-8') for file in found], [_PRIVATE])

            stack.close()
            with _app(upstream, state_dir, host=True) as (reopened, client):
                old = reopened.invocation(accepted['invocation_id'])
                persisted = self._observe(old, 'reopened', lambda activity:
                                          bool(activity['last_confirmed']), client=client)
                for field in ('invocation_id', 'run_id', 'request_id', 'execution_id', 'attempt', 'fence', 'deadline'):
                    self.assertEqual(waiting[field], final[field], field)
                    self.assertEqual(final[field], persisted[field], field)
                self.assertEqual([event for event in final['events'] if 'phase' in event],
                                 [event for event in persisted['events'] if 'phase' in event])
                self.assertEqual(len(upstream.requests), 2)

    def test_missing_native_events_collector_preserves_real_model_result(self):
        from dispatcher_sdk.agents.native_events import _OpenCodeEvents

        upstream = _LocalProvider(with_tools=False)
        with tempfile.TemporaryDirectory(prefix='native-activity-') as directory, upstream, \
                _app(upstream, Path(directory) / 'state') as app, ExitStack() as stack:
            stack.enter_context(patch.object(_OpenCodeEvents, '_read_events', return_value=None))
            stack.callback(upstream.first_byte.release.set)
            invocation = app.writer('Run the fixture with an unavailable OpenCode event stream')
            self._await(upstream.first_byte, upstream, 'real model request', timeout=_STARTUP_SECONDS)
            activity = self._observe(invocation, 'collector_unavailable', lambda current:
                                     current['sources']['opencode']['reason'] == 'unavailable'
                                     and self._turns_with(current, {'model_request_sent'}, {'model_first_byte'}))
            self.assertEqual(activity['sources']['opencode']['state'], 'unknown')
            self.assertFalse(_phases(activity, 'opencode'))
            upstream.first_byte.release.set()
            self._finish(invocation, upstream)
            activity = self._observe(invocation, 'finished', lambda current:
                                     'model_response_finished' in _names(_phases(current, 'proxy')))
            self.assertEqual(activity['sources']['opencode']['state'], 'unknown')
            self.assertFalse(_phases(activity, 'opencode'))
            self.assertEqual(len(upstream.requests), 1)

    def test_open_native_event_stream_disconnect_preserves_prior_fact(self):
        from dispatcher_sdk.agents.native_events import _OpenCodeEvents

        upstream = _LocalProvider(with_tools=True, stream_partial_tool=True)
        collectors = queue.Queue()
        start = _OpenCodeEvents.start

        def remember_collector(observer):
            start(observer)
            collectors.put(observer)

        with tempfile.TemporaryDirectory(prefix='native-activity-') as directory, upstream, \
                _app(upstream, Path(directory) / 'state') as app, ExitStack() as stack:
            stack.enter_context(patch.object(_OpenCodeEvents, 'start', remember_collector))
            for gate in (upstream.first_byte, upstream.tool_started, upstream.partial_arguments):
                stack.callback(gate.release.set)
            invocation = app.writer('Run the SDK file writes while the native event stream drops')
            self._await(upstream.first_byte, upstream, 'real model request', timeout=_STARTUP_SECONDS)
            self._observe(invocation, 'collector_connected', lambda activity:
                          activity['sources']['opencode']['state'] == 'observed')
            upstream.first_byte.release.set()
            upstream.tool_started.release.set()

            self._await(upstream.partial_arguments, upstream, 'incomplete provider tool arguments')
            pending = self._observe(invocation, 'before_disconnect', lambda activity:
                                    'tool_pending' in _names(_phases(activity, 'opencode',
                                                                    tool_call_id='call_native_first')))
            self.assertFalse(_phases(pending, 'tools'))
            collector = collectors.get_nowait()
            with collector._lock:
                self.assertIsNotNone(collector._prompt_message_id)
                self.assertIsNotNone(collector._socket)
                collector._socket.shutdown(socket.SHUT_RDWR)

            disconnected = self._observe(invocation, 'collector_disconnected', lambda activity:
                                         activity['sources']['opencode']['reason'] == 'disconnected')
            expected = pending['sources']['opencode']['last_confirmed']
            self.assertEqual(disconnected['sources']['opencode']['state'], 'unknown')
            self.assertIn(expected, disconnected['events'])
            last = disconnected['sources']['opencode']['last_confirmed']
            self.assertGreaterEqual(last['sequence'], expected['sequence'])
            upstream.partial_arguments.release.set()

            self._finish(invocation, upstream)
            final = self._observe(invocation, 'finished', lambda activity:
                                  _names(_phases(activity, 'tools')).count('tool_response_sent') == 2
                                  and 'session_response_received' in _names(_phases(activity, 'session')))
            self.assertEqual(final['sources']['opencode']['reason'], 'disconnected')
            self.assertEqual(final['sources']['opencode']['last_confirmed'], last)

    def test_session_abort_after_both_native_tool_returns(self):
        from dispatcher_sdk.agents.native_events import _OpenCodeEvents

        upstream = _LocalProvider(with_tools=True, hold_followup=True)
        native = queue.Queue()
        start = _OpenCodeEvents.start

        def remember_endpoint(observer):
            start(observer)
            native.put((observer._port, observer._session_id, observer._auth))

        with tempfile.TemporaryDirectory(prefix='native-activity-') as directory, upstream, \
                _app(upstream, Path(directory) / 'state') as app, ExitStack() as stack:
            stack.enter_context(patch.object(_OpenCodeEvents, 'start', remember_endpoint))
            stack.callback(upstream.followup.release.set)
            upstream.first_byte.release.set()
            invocation = app.writer('Run both tools and wait for the paused follow-up response')
            self._await(upstream.followup, upstream, 'follow-up after tools', timeout=_STARTUP_SECONDS)
            observed = self._observe(invocation, 'returned_tools_against_paused_followup', lambda activity:
                                     _names(_phases(activity, 'tools')).count('tool_returned') == 2
                                     and self._turns_with(activity, {'model_request_sent'}, {'model_first_byte'}))
            port, session, auth = native.get_nowait()
            abort = Request(f'http://127.0.0.1:{port}/session/{session}/abort', data=b'{}', method='POST',
                            headers={'Authorization': 'Basic ' + auth, 'Content-Type': 'application/json'})
            with urlopen(abort, timeout=_CHECKPOINT_SECONDS) as response:
                self.assertIs(json.load(response), True)
            self.evidence['opencode_http_abort_acknowledged'] = True
            upstream.followup.release.set()
            with self.assertRaises(AgentExecutionError) as failure:
                invocation.wait(timeout=25)
            self.evidence['terminal'] = {'state': failure.exception.snapshot['state'],
                                         'session_id': failure.exception.snapshot['session_id']}
            interrupted = self._observe(invocation, 'interrupted_session', lambda activity:
                                        'session_aborted' in _names(_phases(activity, 'session')))
            abort_fact, = _phases(interrupted, 'session', phase='session_aborted')
            self.assertEqual(abort_fact['session_id'], session)
            returned = _phases(observed, 'tools', phase='tool_returned')
            self.assertTrue(all(event['sequence'] < abort_fact['sequence'] for event in returned))

    def test_supervision_notification_retains_writer_activity_identity_after_reopen(self):
        upstream = _LocalProvider(with_tools=False, supervision=True)
        with tempfile.TemporaryDirectory(prefix='native-activity-') as directory, upstream, ExitStack() as stack:
            state_dir = Path(directory) / 'state'
            app, client = stack.enter_context(_app(upstream, state_dir, host=True, supervision=True))
            stack.callback(upstream.first_byte.release.set)
            accepted = client.submit('writer', 'Keep the writer model waiting for diagnostic observation',
                                     request_id='native-activity-supervision')
            writer = app.invocation(accepted['invocation_id'])
            self._await(upstream.first_byte, upstream, 'supervised writer before model bytes', timeout=_STARTUP_SECONDS)
            waiting = self._observe(writer, 'writer_waiting', lambda activity:
                                    self._turns_with(activity, {'model_request_sent'}, {'model_first_byte'}),
                                    client=client)
            try:
                notification = upstream.reviewer_observations.get(timeout=_STARTUP_SECONDS)
            except queue.Empty:
                self.fail(f'real reviewer did not receive an incident: {list(upstream.errors.queue)!r}')
            self.evidence['reviewer_notification'] = notification
            self.assertEqual(notification['reason'], 'no_new_artifacts')
            identity = notification['identity']
            self.assertEqual(identity, {field: waiting[field] for field in
                                        ('run_id', 'invocation_id', 'execution_id', 'attempt', 'fence')})

            incident_id = notification['incident_id']
            end = time.monotonic() + _CHECKPOINT_SECONDS
            saved = app.supervision.incident(incident_id)
            while saved['state'] != 'dispatched' and time.monotonic() < end:
                time.sleep(.05)
                saved = app.supervision.incident(incident_id)
            self.evidence['dispatched_incident'] = saved
            self.assertEqual(saved['state'], 'dispatched')
            self.assertEqual(saved['identity'], identity)
            reviewer_id = saved['target_invocation_id']
            child = app.store.get(reviewer_id)
            self.assertEqual(child['parent_invocation_id'], identity['invocation_id'])
            self.assertEqual(child['run_id'], identity['run_id'])
            self.assertLessEqual(child['deadline'], waiting['deadline'])
            self.assertEqual(child['content']['origin']['identity'], saved['receipt_identity'])

            # Use the original incident target through the authenticated host.
            incident_target = app.invocation(identity['invocation_id'])
            notified = self._observe(incident_target, 'writer_activity_for_incident', lambda activity:
                                     self._turns_with(activity, {'model_request_sent'}, {'model_first_byte'}),
                                     client=client)
            self.assertEqual({field: notified[field] for field in identity}, identity)
            self.assertEqual(notified['deadline'], waiting['deadline'])
            upstream.first_byte.release.set()

            self._finish(writer, upstream)
            review = app.invocation(reviewer_id).wait(timeout=25)
            self.assertEqual(review, _REVIEW_RESULT)
            self.evidence['reviewer_result'] = {'invocation_id': reviewer_id, 'output': review}
            self.assertEqual(writer.run.wait(timeout=25), _RESULT)
            final = self._observe(incident_target, 'writer_finished', lambda activity:
                                  'session_response_received' in _names(_phases(activity, 'session')), client=client)
            self.assertEqual(len(upstream.requests), 1)

            stack.close()
            with _app(upstream, state_dir, host=True, supervision=True) as (reopened, client):
                self.assertEqual(reopened.supervision.incident(incident_id), saved)
                original = reopened.invocation(identity['invocation_id'])
                persisted = self._observe(original, 'reopened_writer_activity_for_incident', lambda activity:
                                          'session_response_received' in _names(_phases(activity, 'session')),
                                          client=client)
                self.assertEqual({field: persisted[field] for field in identity}, identity)
                self.assertEqual(persisted['deadline'], waiting['deadline'])
                self.assertEqual(persisted['request_id'], accepted['request_id'])
                self.assertEqual([event for event in persisted['events'] if 'phase' in event],
                                 [event for event in final['events'] if 'phase' in event])
                self.assertEqual(len(upstream.requests), 1)
                self.assertTrue(upstream.reviewer_observations.empty())
