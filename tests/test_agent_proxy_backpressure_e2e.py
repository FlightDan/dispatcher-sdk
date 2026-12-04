"""Opt-in real Linux OpenCode proxy, Kernel writer, and host cancellation acceptance.

Set DISPATCHER_OPENCODE_EXECUTABLE and DISPATCHER_PROXY_BACKPRESSURE_EVIDENCE
to run. Each case uses a fresh state directory on DISPATCHER_PROXY_TMPFS
(default /dev/shm). The private state remains there for independent inspection.
The evidence reports retain timing, identity, and the state directory path.
Set DISPATCHER_PROXY_BACKPRESSURE_BASELINE=1 only when measuring pre-fix source.
"""
from array import array
from contextlib import ExitStack, closing, contextmanager
import inspect
import json
import os
from pathlib import Path
import queue
import select
import signal
import socket
import sqlite3
import struct
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import dispatcher_sdk
from dispatcher_sdk.agents import opencode
from dispatcher_sdk.agents.application import _InvocationContext
from dispatcher_sdk.agents.host import HostError
from dispatcher_sdk.agents.proxy import MeteredProxy
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
try:
    from tests.test_agent_native_activity_e2e import (
        _BINARY, _DEADLINE_SECONDS, _RESULT, _STARTUP_SECONDS, _LocalProvider, _app, _sse,
    )
except ModuleNotFoundError:
    from test_agent_native_activity_e2e import (
        _BINARY, _DEADLINE_SECONDS, _RESULT, _STARTUP_SECONDS, _LocalProvider, _app, _sse,
    )


_EVIDENCE = os.environ.get('DISPATCHER_PROXY_BACKPRESSURE_EVIDENCE')
_BASELINE = os.environ.get('DISPATCHER_PROXY_BACKPRESSURE_BASELINE') == '1'
_DIAGNOSTIC_SECONDS = .2
_TRANSPORT_TOLERANCE = .05
_WRITER_HOLD_SECONDS = .65
_PAYLOAD = b': ' + b'x' * 16384 + b'\n\n'
_PAYLOAD_CHUNKS = 512
_PROCESS_POLL = .005
_SIOCOUTQ = 0x5411
_TCP_INFO_SND_WND = 228  # Linux uapi tcp_info.tcpi_snd_wnd.
_MIN_STALLED_WRITE_SECONDS = .12
_EXACT_FIELDS = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
_HOST_FIELDS = ('invocation_id', 'request_id', 'run_id', 'execution_id', 'attempt', 'fence', 'deadline')


class _TailGatedChunks(list):
    def __init__(self, items, provider):
        super().__init__(items)
        self._provider = provider

    def __iter__(self):
        items = list.__iter__(self)
        if not self._provider._hold_tail or not self._provider.first_byte.arrived.is_set():
            yield from items
            return
        pace_start = 1 + (_PAYLOAD_CHUNKS // 8)
        tail_index = 1 + _PAYLOAD_CHUNKS
        for index, chunk in enumerate(items):
            if index == tail_index:
                self._provider.tail_gate.wait(_DEADLINE_SECONDS)
            elif pace_start <= index < tail_index and not self._provider.tail_gate.is_set():
                time.sleep(0.003)
            yield chunk


class _Provider(_LocalProvider):
    def __init__(self, trace, *, hold_tail=False):
        # Reuse the provider's wire cut points to separate a small real
        # first frame from the bulk load before the receive buffer grows.
        super().__init__(with_tools=False, stream_partial_tool=True)
        self.preamble = self.tool_started
        self.partial_arguments.release.set()
        self._trace = trace
        self._hold_tail = hold_tail
        self.tail_gate = threading.Event()
        if not hold_tail:
            self.tail_gate.set()

    def _response(self, turn, request):
        if turn == 0:
            return super()._response(turn, request)
        if turn != 1:
            raise AssertionError('unexpected follow-up model turn')
        self._trace.point('provider_request', turn=turn)
        model = request['model']
        chunks = [_sse(turn, model, {'role': 'assistant'}), *([_PAYLOAD] * _PAYLOAD_CHUNKS),
                  _sse(turn, model, {'content': _RESULT}),
                  _sse(turn, model, {}, 'stop'), b'data: [DONE]\n\n']
        return _TailGatedChunks(chunks, self)


class _Trace:
    def __init__(self):
        self.lock = threading.Lock()
        self.events = []
        self.active = {}
        self.owner = threading.local()
        self.writer_active = threading.Event()

    def point(self, phase, **facts):
        record = {'phase': phase, 'at': time.monotonic(), 'thread': threading.get_native_id(), **facts}
        with self.lock:
            self.events.append(record)
        return record

    @contextmanager
    def span(self, phase, **facts):
        token = (threading.get_ident(), phase)
        start = self.point(phase, edge='start', **facts)
        with self.lock:
            self.active[token] = start
        outcome = 'returned'
        try:
            yield
        except BaseException as error:
            outcome = type(error).__name__
            raise
        finally:
            with self.lock:
                del self.active[token]
            self.point(phase, edge='end', start_at=start['at'],
                       elapsed=time.monotonic() - start['at'], outcome=outcome, **facts)

    def running(self, phase, **facts):
        with self.lock:
            return any(name == phase and all(record.get(key) == value for key, value in facts.items())
                       for (_, name), record in self.active.items())

    def contains(self, phase, **facts):
        with self.lock:
            return any(row['phase'] == phase and all(row.get(key) == value for key, value in facts.items())
                       for row in self.events)

    def completed_since(self, phase, since, **facts):
        with self.lock:
            return [dict(row) for row in self.events
                    if row['phase'] == phase and row.get('edge') == 'end'
                    and row.get('start_at', row['at']) >= since
                    and all(row.get(key) == value for key, value in facts.items())]

    def events_since(self, phase, since, **facts):
        with self.lock:
            return [dict(row) for row in self.events
                    if row['phase'] == phase and row['at'] >= since
                    and all(row.get(key) == value for key, value in facts.items())]

    def active_record(self, phase, **facts):
        with self.lock:
            return next((dict(record) for (_, name), record in self.active.items()
                         if name == phase and all(record.get(key) == value for key, value in facts.items())), None)

    @contextmanager
    def kernel_span(self, phase, lease):
        previous = getattr(self.owner, 'kernel', None)
        self.owner.kernel = phase
        try:
            with self.span(phase, execution_id=lease.execution_id, attempt=lease.attempt,
                           fence=lease.fence, caller=getattr(self.owner, 'cancel_from', None)):
                yield
        finally:
            self.owner.kernel = previous

class _ProxyProbe:
    def __init__(self, trace):
        self.trace = trace
        self.stream = queue.Queue()
        self.guard = queue.Queue()
        self.local = threading.local()

    def install(self, stack, kernel_path):
        probe = self
        trace = self.trace
        popen = opencode.subprocess.Popen
        connect = sqlite3.connect
        lease_check = HandlerEffects.is_active
        readonly_lease_check = HandlerContext.is_cancelled_or_expired_readonly
        budget = HandlerContext.budget.fget
        cancelled = _InvocationContext.cancelled

        def launch(argv, *args, **kwargs):
            process = popen(argv, *args, **kwargs)
            if isinstance(argv, list) and argv[1:3] == ['-m', 'dispatcher_sdk.agents.native_guard']:
                probe.guard.put(process)
            return process

        def connect_kernel(database, *args, **kwargs):
            if str(database) != str(kernel_path) or kwargs.get('check_same_thread') is not False:
                return connect(database, *args, **kwargs)
            base = kwargs.get('factory', sqlite3.Connection)

            class ObservedConnection(base):
                def execute(self, statement, *parameters):
                    operation = getattr(trace.owner, 'kernel', None)
                    if statement == 'BEGIN IMMEDIATE' and (operation is not None or trace.writer_active.is_set()):
                        with trace.span('kernel_begin_immediate', operation=operation):
                            return super().execute(statement, *parameters)
                    return super().execute(statement, *parameters)

            return connect(database, *args, **{**kwargs, 'factory': ObservedConnection})

        def verify(effects):
            with trace.kernel_span('lease_check', effects._lease):
                return lease_check(effects)

        def verify_readonly(context):
            with trace.kernel_span('readonly_lease_check', context.lease):
                return readonly_lease_check(context)

        def sample(context):
            with trace.kernel_span('budget_check', context.lease):
                return budget(context)

        def check_cancel(context, *, _include_step_abort=True):
            previous = getattr(trace.owner, 'cancel_from', None)
            caller = Path(sys._getframe(1).f_code.co_filename).stem
            trace.owner.cancel_from = caller
            try:
                with trace.span('cancel_check', caller=caller):
                    result = cancelled(context, _include_step_abort=_include_step_abort)
                    if result:
                        trace.point('local_authority_refused', caller=caller,
                                    execution_id=context.kernel_context.lease.execution_id)
                    return result
            finally:
                trace.owner.cancel_from = previous

        class ObservedProxy(MeteredProxy):
            def stream_io(self, response, *, connection, observation=None):
                # The one main response is distinguished by its actual wire
                # length. Auxiliary OpenCode title requests use a short reply.
                main = response.length is not None and response.length > len(_PAYLOAD)
                probe.local.main = main
                if main:
                    with self._condition:
                        downstream = self._handler_requests[threading.current_thread()]
                    downstream.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
                    probe.stream.put((self, downstream, observation.turn_id))
                    read = response.read1

                    def read1(size):
                        with trace.span('upstream_read'):
                            chunk = read(size)
                        trace.point('upstream_read_size', bytes=len(chunk))
                        return chunk

                    response.read1 = read1
                try:
                    yield from super().stream_io(response, connection=connection, observation=observation)
                finally:
                    probe.local.main = False

            def _start_io_worker(self, run, entered, connection):
                # The real stream reader owns one queue. Observe its original
                # put/get methods on this one instance only.
                if getattr(probe.local, 'main', False):
                    publish = inspect.getclosurevars(run).nonlocals['publish']
                    transfer = inspect.getclosurevars(publish).nonlocals['result']
                    put, get = transfer.put, transfer.get

                    def put_item(item, **kwargs):
                        with trace.span('queue_put', depth=transfer.qsize()):
                            return put(item, **kwargs)

                    def get_item(**kwargs):
                        with trace.span('queue_get', depth=transfer.qsize()):
                            return get(**kwargs)

                    transfer.put, transfer.get = put_item, get_item
                    self.fixture_transfer_queue = transfer
                super()._start_io_worker(run, entered, connection)

            @staticmethod
            def _forward_chunk(handler, chunk):
                if getattr(probe.local, 'main', False):
                    with trace.span('downstream_write_flush', bytes=len(chunk)):
                        return MeteredProxy._forward_chunk(handler, chunk)
                return MeteredProxy._forward_chunk(handler, chunk)

        stack.enter_context(patch.object(opencode.subprocess, 'Popen', launch))
        stack.enter_context(patch.object(sqlite3, 'connect', connect_kernel))
        stack.enter_context(patch.object(opencode, 'MeteredProxy', ObservedProxy))
        stack.enter_context(patch.object(HandlerEffects, 'is_active', verify))
        stack.enter_context(patch.object(HandlerContext, 'is_cancelled_or_expired_readonly', verify_readonly))
        stack.enter_context(patch.object(HandlerContext, 'budget', property(sample)))
        stack.enter_context(patch.object(_InvocationContext, 'cancelled', check_cancel))


def _tcp_endpoint(address):
    host, port = address
    return f'{socket.inet_aton(host)[::-1].hex().upper()}:{port:04X}'


def _mapped_tcp_endpoint(endpoint):
    address, port = endpoint.split(':')
    return f'0000000000000000FFFF0000{address}:{port}'


def _owns_peer(pid, downstream):
    peer = _tcp_endpoint(downstream.getpeername())
    server = _tcp_endpoint(downstream.getsockname())
    proc = Path('/proc', str(pid))
    sockets = set()
    for path in (proc / 'fd').iterdir():
        try:
            sockets.add(path.readlink().name)
        except FileNotFoundError:
            continue
    endpoints = {('tcp', peer, server), ('tcp6', _mapped_tcp_endpoint(peer), _mapped_tcp_endpoint(server))}
    for protocol, expected_peer, expected_server in endpoints:
        for row in (proc / 'net' / protocol).read_text().splitlines()[1:]:
            _, local, remote, state, *_, inode = row.split()[:10]
            if (local, remote, state) == (expected_peer, expected_server, '01') and f'socket:[{inode}]' in sockets:
                return True
    return False


def _pidfd_ready(pidfd):
    return bool(select.select([pidfd], [], [], 0)[0])


def _await(predicate, deadline, message):
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(min(_PROCESS_POLL, max(0, deadline - time.monotonic())))
    raise AssertionError(message)


def _pin_opencode(guard, downstream, deadline):
    children = Path('/proc', str(guard.pid), 'task', str(guard.pid), 'children')
    binary = Path(_BINARY).resolve()

    def find():
        for entry in children.read_text().split():
            pid = int(entry)
            try:
                pidfd = os.pidfd_open(pid)
            except ProcessLookupError:
                continue
            verified = False
            try:
                if (Path('/proc', entry, 'exe').resolve() == binary
                        and _owns_peer(pid, downstream) and not _pidfd_ready(pidfd)):
                    verified = True
                    return pid, pidfd
            finally:
                if not verified:
                    os.close(pidfd)
        return None

    return _await(find, deadline, 'owned OpenCode child did not hold the proxy client socket')


def _stop_running_process(pid, pidfd, deadline):
    signal.pidfd_send_signal(pidfd, signal.SIGSTOP)
    state = Path('/proc', str(pid), 'stat')
    _await(lambda: state.read_text().rsplit(')', 1)[1].split()[0] == 'T',
           deadline, 'OpenCode did not enter the stopped state')


def _continue_process(pidfd):
    try:
        signal.pidfd_send_signal(pidfd, signal.SIGCONT)
    except ProcessLookupError:
        pass


def _socket_write_stalled(trace, proxy, downstream):
    import fcntl

    transfer = getattr(proxy, 'fixture_transfer_queue', None)
    write = trace.active_record('downstream_write_flush')
    if transfer is None or write is None or not transfer.full():
        return None
    elapsed = time.monotonic() - write['at']
    if elapsed < _MIN_STALLED_WRITE_SECONDS:
        return None
    tcp_info = downstream.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, _TCP_INFO_SND_WND + 4)
    receive_window = (struct.unpack_from('=I', tcp_info, _TCP_INFO_SND_WND)[0]
                      if len(tcp_info) >= _TCP_INFO_SND_WND + 4 else None)
    poller = select.poll()
    poller.register(downstream, select.POLLOUT | select.POLLERR | select.POLLHUP)
    queued = array('i', [0])
    fcntl.ioctl(downstream.fileno(), _SIOCOUTQ, queued, True)
    if poller.poll(0) or queued[0] <= 0:
        return None
    return {'socket_outq': queued[0], 'socket_sndbuf': downstream.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF),
            'queue_depth': transfer.qsize(), 'queue_capacity': transfer.maxsize, 'socket_writable': False,
            'peer_receive_window': receive_window, 'write_started_at': write['at'], 'write_elapsed': elapsed}


@contextmanager
def _kernel_writer(path, trace):
    with closing(sqlite3.connect(path, timeout=.05, isolation_level=None)) as writer:
        trace.writer_active.set()
        try:
            writer.execute('BEGIN IMMEDIATE')
            acquired = trace.point('kernel_writer_acquired')
            with closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as contender:
                try:
                    contender.execute('BEGIN IMMEDIATE')
                except sqlite3.OperationalError as error:
                    code = getattr(error, 'sqlite_errorcode', sqlite3.SQLITE_BUSY
                                   if str(error).lower() == 'database is locked' else 0)
                    if code & 255 != sqlite3.SQLITE_BUSY:
                        raise
                    trace.point('kernel_second_writer_busy', sqlite_code=code)
                else:
                    raise AssertionError('fixture failed to hold a real Kernel writer reservation')
            yield acquired['at']
        finally:
            writer.rollback()
            trace.point('kernel_writer_released')
            trace.writer_active.clear()


def _tmpfs():
    directory = Path(os.environ.get('DISPATCHER_PROXY_TMPFS', '/dev/shm')).resolve()
    mounts = []
    for line in Path('/proc/self/mountinfo').read_text().splitlines():
        mount, filesystem = line.split(' - ', 1)
        path = Path(mount.split()[4].replace(r'\040', ' '))
        if directory.is_relative_to(path):
            mounts.append((len(path.parts), filesystem.split()[0]))
    if not mounts or max(mounts)[1] != 'tmpfs':
        raise ValueError('the proxy fixture state directory must be on tmpfs')
    return directory


def _proxy_phases(activity, turn):
    return {event.get('phase') for event in activity['events']
            if event.get('source') == 'proxy' and event.get('turn_id') == turn}


@contextmanager
def _host_preserving_recovery(provider, state, evidence, checkpoint):
    body_completed = False
    try:
        with _app(provider, state, host=True) as (app, client):
            yield app, client
            body_completed = True
    except HostError as error:
        # The foreground host exposes unresolved Effect recovery at drain.
        # An expected recovery report must carry no host teardown error.
        if (not body_completed or type(error) is not HostError
                or str(error) != 'accepted work requires recovery; pending intents remain durable'
                or evidence[checkpoint]['state'] != 'recovery_required'
                or not app._closed or app._host_lock is not None):
            raise
        evidence.setdefault('expected_host_shutdown_recovery', {})[checkpoint] = str(error)


@unittest.skipUnless(sys.platform.startswith('linux') and _BINARY and _EVIDENCE,
                     'Set the OpenCode executable and proxy evidence directory to run on Linux')
class ProxyBackpressureE2ETests(unittest.TestCase):
    def _diagnose(self, client, identity, trace):
        with trace.span('host_diagnostic', timeout=_DIAGNOSTIC_SECONDS):
            start = time.monotonic()
            result = client.observe_native_activity(identity['invocation_id'], timeout=_DIAGNOSTIC_SECONDS)
            elapsed = time.monotonic() - start
        self.assertLessEqual(elapsed, _DIAGNOSTIC_SECONDS + _TRANSPORT_TOLERANCE)
        if result['last_confirmed'] is not None:
            self.assertLessEqual(elapsed, _DIAGNOSTIC_SECONDS)
        self.assertEqual(result['invocation_id'], identity['invocation_id'])
        return {'elapsed': elapsed, 'activity': result}

    def _check_identity(self, activity, identity):
        for key in _HOST_FIELDS:
            self.assertEqual(activity[key], identity[key], key)

    def _assert_diagnosis(self, report, identity, turn, *, waiting=False, backpressure=False, baseline_writer=False):
        activity = report['activity']
        if activity['last_confirmed'] is None:
            self.assertTrue(baseline_writer and _BASELINE, activity)
            self.assertEqual({source['reason'] for source in activity['sources'].values()},
                             {'observation_query_unavailable'})
            self.assertEqual(activity['invocation_id'], identity['invocation_id'])
            return
        self._check_identity(activity, identity)
        phases = _proxy_phases(activity, turn)
        if waiting:
            self.assertIn('model_request_sent', phases)
            self.assertNotIn('model_first_byte', phases)
        if backpressure:
            self.assertTrue({'model_first_byte', 'proxy_forward_started'} <= phases, phases)
            self.assertNotIn('model_response_finished', phases)

    def _cancel_async(self, stack, client, identity, trace):
        result = queue.Queue(maxsize=1)
        entered = threading.Event()

        def cancel():
            try:
                with trace.span('host_cancel'):
                    entered.set()
                    value = client.cancel(identity['invocation_id'])
            except Exception as error:
                result.put((False, error))
            else:
                result.put((True, value))

        worker = threading.Thread(target=cancel, name='fixture-host-cancel', daemon=True)
        worker.start()
        stack.callback(worker.join, 15)
        return result, entered

    def _durable_snapshot(self, app, identity):
        row = app.store.get(identity['invocation_id'])
        kernel = app.runtime.kernel.get(identity['execution_id'])
        effect = app.runtime.kernel.get_effect('runtime:' + identity['invocation_id'])
        fields = {'invocation_id': row['invocation_id'], 'run_id': row['run_id'], 'deadline': row['deadline'],
                  'request_id': row['request_id'], 'execution_id': kernel.execution_id,
                  'attempt': kernel.attempt, 'fence': kernel.fence}
        self.assertEqual(fields, identity)
        exact = {key: identity[key] for key in ('invocation_id', 'execution_id', 'attempt', 'fence', 'deadline')}
        exact.update(lease_id=effect.lease_id, effect_id=effect.effect_id)
        self.assertEqual({key: getattr(effect, key) for key in ('execution_id', 'attempt', 'fence')},
                         {key: exact[key] for key in ('execution_id', 'attempt', 'fence')})
        operation, = app.native_ownership.for_invocation(identity['invocation_id'])
        self.assertEqual({key: operation[key] for key in _EXACT_FIELDS}, exact)
        return {'state': row['state'], 'cancel_requested': bool(row['cancel_requested']),
                'frozen_budget': row['config']['budget'], 'native': operation, 'identity': exact,
                'kernel_state': kernel.state, 'kernel_recovery_target': kernel.recovery_target_state,
                'effect_state': effect.state, 'execution_result_status': (
                    None if kernel.result is None else kernel.result.status)}

    def _check_cleanup(self, settled, original):
        operation, identity = settled['native'], settled['identity']
        self.assertEqual(identity, original['identity'])
        self.assertEqual(settled['frozen_budget'], original['frozen_budget'])
        self.assertEqual(operation['operation_id'], original['native']['operation_id'])
        self.assertEqual(operation['state'], 'cleaned')
        receipt = operation['receipt']
        self.assertEqual(receipt['tree_cleanup'], 'confirmed')
        self.assertEqual(receipt['operation_id'], operation['operation_id'])
        self.assertEqual({key: receipt[key] for key in _EXACT_FIELDS}, identity)

    def _run_case(self, case, *, slow=False, downstream=False, writer=False):
        started = time.monotonic()
        trace = _Trace()
        probe = _ProxyProbe(trace)
        evidence = {'case': case, 'started_at': started, 'run_budget_seconds': _DEADLINE_SECONDS,
                    'baseline': _BASELINE,
                    'diagnostic_timeout_seconds': _DIAGNOSTIC_SECONDS,
                    'kernel_writer_hold_seconds': _WRITER_HOLD_SECONDS if writer else None,
                    'scripted_padding_bytes': len(_PAYLOAD) * _PAYLOAD_CHUNKS,
                    'sdk_source': str(Path(dispatcher_sdk.__file__).resolve()),
                    'opencode_executable': str(Path(_BINARY).resolve())}
        evidence_directory = Path(_EVIDENCE)
        evidence_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        state = Path(tempfile.mkdtemp(prefix=f'dispatcher-proxy-{case}-', dir=_tmpfs())) / 'state'
        evidence['state_directory'] = str(state)
        provider = _Provider(trace, hold_tail=(writer and not downstream and not _BASELINE))
        try:
            with provider, ExitStack() as stack:
                probe.install(stack, state / 'execution.sqlite3')
                app, client = stack.enter_context(_host_preserving_recovery(provider, state, evidence, 'terminal'))
                stack.callback(provider.first_byte.release.set)
                stack.callback(provider.preamble.release.set)
                stack.callback(provider.tail_gate.set)
                kernel = app.runtime.kernel
                accepted = client.submit('writer', 'Run this isolated native SSE fixture',
                                         request_id='native-proxy-backpressure-' + case)
                invocation_id = accepted['invocation_id']
                start_limit = started + _STARTUP_SECONDS
                remaining = max(.01, start_limit - time.monotonic())
                self.assertTrue(provider.first_byte.arrived.wait(remaining),
                                f'provider never saw the real main request: {list(provider.errors.queue)!r}')
                proxy, tcp, main_turn = probe.stream.get(timeout=max(.01, start_limit - time.monotonic()))
                evidence['main_turn'] = main_turn
                guard = probe.guard.get(timeout=max(.01, start_limit - time.monotonic()))
                pid, pidfd = _pin_opencode(guard, tcp, start_limit)
                stack.callback(os.close, pidfd)
                stack.callback(_continue_process, pidfd)
                evidence['process'] = {'guard_pid': guard.pid, 'opencode_pid': pid,
                                       'opencode_proxy_peer': list(tcp.getpeername()),
                                       'proxy_socket': list(tcp.getsockname())}

                def persisted_activity():
                    report = client.observe_native_activity(invocation_id, timeout=_DIAGNOSTIC_SECONDS)
                    if any(event.get('turn_id') == main_turn and event.get('phase') == 'model_request_sent'
                           for event in report['events']):
                        return report
                    return None

                base = _await(persisted_activity, start_limit,
                              'no persisted native activity while model bytes were withheld')
                evidence['before_response'] = base
                identity = {key: base[key] for key in _HOST_FIELDS}
                self.assertEqual({key: identity[key] for key in accepted}, accepted)
                self.assertGreater(identity['attempt'], 0)
                self.assertGreater(identity['fence'], 0)
                self.assertEqual(proxy.deadline, identity['deadline'])
                work_limit = time.monotonic() + max(0, identity['deadline'] - time.time())
                evidence['original'] = original = self._durable_snapshot(app, identity)
                self.assertEqual(original['native']['state'], 'authorized')
                self.assertIsNone(original['native']['receipt'])
                _await(lambda: trace.running('upstream_read'), start_limit,
                       'proxy did not start the real upstream response read')
                if slow:
                    before = time.monotonic()
                    time.sleep(.35)
                    self.assertTrue(trace.running('upstream_read'))
                    self.assertFalse(trace.contains('upstream_read_size'))
                    evidence['upstream_hold_seconds'] = time.monotonic() - before
                    evidence['during_fault'] = self._diagnose(client, identity, trace)
                    self._assert_diagnosis(evidence['during_fault'], identity, main_turn, waiting=True)
                provider.first_byte.release.set()
                if downstream or writer:
                    def persisted_forwarding():
                        report = self._diagnose(client, identity, trace)
                        phases = _proxy_phases(report['activity'], main_turn)
                        return report if {'model_first_byte', 'proxy_forwarded'} <= phases else None

                    evidence['before_transport_fault'] = _await(
                        persisted_forwarding, min(work_limit, time.monotonic() + 1.25),
                        'host did not persist main-turn transfer progress')
                if downstream:
                    _stop_running_process(pid, pidfd, min(work_limit, time.monotonic() + 1))
                    trace.point('downstream_reads_stopped', pid=pid)
                provider.preamble.release.set()
                if downstream:
                    sample = _await(lambda: _socket_write_stalled(trace, proxy, tcp),
                                    min(work_limit, time.monotonic() + 5),
                                    'real socket did not stall with a full proxy queue')
                    evidence['backpressure'] = trace.point('downstream_backpressure_confirmed', **sample)

                if writer:
                    evidence['kernel_database'] = str(kernel.db_path)
                    expected_caller = 'opencode' if downstream else 'proxy'
                    with _kernel_writer(kernel.db_path, trace) as lock_start:
                        if _BASELINE:
                            def contended_lease():
                                lease = trace.active_record('lease_check', execution_id=identity['execution_id'],
                                                            attempt=identity['attempt'], fence=identity['fence'],
                                                            caller=expected_caller)
                                begin = trace.active_record('kernel_begin_immediate')
                                if lease is None or begin is None or begin['at'] < lock_start:
                                    return None
                                return {'lease_check': lease, 'begin': begin,
                                        'same_thread': lease['thread'] == begin['thread']}

                            evidence['writer_contention'] = _await(
                                contended_lease, min(work_limit, lock_start + .4),
                                'Kernel writer did not block the expected same-generation lease caller')
                        else:
                            def readonly_progress():
                                checks = trace.completed_since(
                                    'readonly_lease_check', lock_start,
                                    outcome='returned',
                                    execution_id=identity['execution_id'],
                                    attempt=identity['attempt'],
                                    fence=identity['fence'],
                                    caller=expected_caller,
                                )
                                if not checks:
                                    return None
                                check = checks[-1]
                                writes = trace.events_since('kernel_begin_immediate', lock_start,
                                                            thread=check['thread'])
                                if writes:
                                    raise AssertionError(
                                        f'readonly poll unexpectedly acquired BEGIN IMMEDIATE: {writes!r}')
                                stream_ops = None
                                if not downstream:
                                    reads = trace.completed_since('upstream_read', lock_start, outcome='returned')
                                    flushes = trace.completed_since('downstream_write_flush', lock_start,
                                                                    outcome='returned')
                                    if not reads and not flushes:
                                        return None
                                    stream_ops = {'upstream_reads': len(reads), 'downstream_flushes': len(flushes)}
                                return {'readonly_lease_check': check, 'stream_progress': stream_ops}

                            evidence['writer_readonly_progress'] = _await(
                                readonly_progress, min(work_limit, lock_start + .5),
                                'readonly lease polling did not progress while Kernel writer was held')
                        evidence['during_fault'] = self._diagnose(client, identity, trace)
                        if downstream:
                            evidence['simultaneous_backpressure'] = _socket_write_stalled(trace, proxy, tcp)
                            self.assertIsNotNone(evidence['simultaneous_backpressure'])
                            self.assertEqual(evidence['simultaneous_backpressure']['write_started_at'],
                                             sample['write_started_at'])
                        self._assert_diagnosis(evidence['during_fault'], identity, main_turn,
                                               backpressure=True, baseline_writer=_BASELINE)
                        cancel_result, cancel_entered = self._cancel_async(stack, client, identity, trace)
                        self.assertTrue(cancel_entered.wait(.2))
                        time.sleep(max(0, min(work_limit, lock_start + _WRITER_HOLD_SECONDS) - time.monotonic()))
                        evidence['cancel_in_progress_at_writer_release'] = cancel_result.empty()
                elif downstream:
                    evidence['during_fault'] = self._diagnose(client, identity, trace)
                    self._assert_diagnosis(evidence['during_fault'], identity, main_turn, backpressure=True)
                    evidence['backpressure_after_diagnosis'] = _socket_write_stalled(trace, proxy, tcp)
                    self.assertIsNotNone(evidence['backpressure_after_diagnosis'])
                    self.assertEqual(evidence['backpressure_after_diagnosis']['write_started_at'],
                                     sample['write_started_at'])
                    cancel_result, _ = self._cancel_async(stack, client, identity, trace)

                cancelled = downstream or writer
                if cancelled:
                    ok, cancellation = cancel_result.get(timeout=max(.01, min(15, work_limit - time.monotonic())))
                    provider.tail_gate.set()
                    if not ok:
                        raise cancellation
                    evidence['cancel_acknowledgement'] = cancellation
                    self.assertEqual(cancellation['invocation_id'], invocation_id)
                    self.assertTrue(cancellation['cancel_requested'])
                terminal = client.wait(invocation_id, timeout=min(25, max(.01, work_limit - time.monotonic())))
                evidence['host_terminal'] = terminal
                self.assertEqual(terminal['run_id'], identity['run_id'])
                self.assertNotIn('pending', terminal)
                if cancelled:
                    self.assertIn(terminal['state'], {'cancelled', 'recovery_required'})
                else:
                    self.assertEqual(terminal['state'], 'succeeded')
                    self.assertEqual(terminal['output'], _RESULT)
                    evidence['opencode_version'] = app.store.get(invocation_id)['result']['value']['metadata'][
                        'opencode_version']
                    self.assertTrue(evidence['opencode_version'])
                def settled_attempt():
                    if not (proxy.cleanup_complete and _pidfd_ready(pidfd) and guard.returncode == 0):
                        return None
                    snapshot = self._durable_snapshot(app, identity)
                    return snapshot if snapshot['native']['state'] == 'cleaned' else None

                settled = _await(settled_attempt, work_limit, 'exact native cleanup did not settle by the Run deadline')
                provider.tail_gate.set()
                evidence['terminal'] = settled
                self._check_cleanup(settled, original)
                self.assertEqual(settled['cancel_requested'], cancelled)
                trace.point('proxy_and_process_cleanup_confirmed', pid=pid, guard_pid=guard.pid)
                if cancelled:
                    report, = app.orchestrator.inspect_cancellation(
                        identity['run_id'], execution_id=identity['execution_id']).executions
                    self.assertEqual((report.execution_id, report.kernel_attempt, report.fence),
                                     (identity['execution_id'], identity['attempt'], identity['fence']))
                    self.assertEqual(report.execution_authority_revoked.status, 'confirmed')
                    evidence['kernel_cancellation'] = {
                        'request': report.request_committed.status, 'authority': report.execution_authority_revoked.status,
                        'external_outcome': report.external_outcome.status,
                        'cleanup': report.cleanup.status, 'issues': report.issues,
                    }
                else:
                    self.assertTrue(provider.errors.empty(), list(provider.errors.queue))
                    self.assertEqual(len(provider.requests), 1)

            with _host_preserving_recovery(provider, state, evidence, 'reopened') as (reopened, client):
                evidence['reopened'] = persisted = self._durable_snapshot(reopened, identity)
                self._check_cleanup(persisted, original)
                self.assertEqual(persisted, settled)
                diagnostic = self._diagnose(client, identity, trace)
                self._check_identity(diagnostic['activity'], identity)
                evidence['reopened_host_activity'] = diagnostic
                if not cancelled:
                    self.assertTrue(any(event.get('turn_id') == main_turn and
                                        event.get('phase') == 'model_response_finished' and
                                        event.get('outcome') == 'framed'
                                        for event in diagnostic['activity']['events']))
            evidence['passed'] = True
        except Exception as error:
            evidence['failure_type'] = type(error).__name__
            raise
        finally:
            evidence['finished_at'] = time.monotonic()
            evidence['timeline'] = trace.events
            evidence['provider_errors'] = [type(error).__name__ for error in list(provider.errors.queue)]
            (evidence_directory / (case + '.json')).write_text(json.dumps(evidence, indent=2) + '\n')

    def test_01_normal_stream(self):
        self._run_case('normal')

    def test_02_slow_upstream(self):
        self._run_case('slow_upstream', slow=True)

    def test_03_stopped_downstream(self):
        self._run_case('stopped_downstream', downstream=True)

    def test_04_control_writer(self):
        self._run_case('control_writer', writer=True)

    def test_05_stopped_downstream_and_control_writer(self):
        self._run_case('combined', downstream=True, writer=True)
