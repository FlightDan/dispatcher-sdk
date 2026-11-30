"""Native endpoint acquisition must remain owned across interrupted handoffs."""

import errno
import json
import os
import select
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError
from dispatcher_sdk.agents.opencode import (
    OpenCodeAdapter,
    OpenCodePrelaunchError,
    OpenCodeCancelledError,
    OpenCodeTimeoutError,
    _NativeEndpoints,
    _prepare_guard_control,
    _UNCERTAIN_NATIVE_ENDPOINTS,
    _UNCERTAIN_NATIVE_ENDPOINTS_LOCK,
    _windows_guard_connection,
    _cleanup_native,
)


OPERATION = dict(operation_id='op', invocation_id='i', execution_id='e',
                 lease_id='l', effect_id='f', attempt=1, fence=1, deadline=1.0)


class Context:
    def __init__(self):
        self.aborted = []

    def abort_native_prelaunch(self, operation_id):
        self.aborted.append(operation_id)
        return dict(OPERATION, launch='not_launched')


class SocketOwnershipTests(unittest.TestCase):
    @unittest.skipIf(os.name == 'nt', 'POSIX socketpair guard control')
    def test_adapter_interrupt_after_pair_return_closes_both_endpoints(self):
        from tests.test_agents_reasoning import Context as AdapterContext, request

        class CaptureContext(AdapterContext):
            def __init__(self): self.resources = []
            def register_resource(self, owner): self.resources.append(owner)

        context, captured = CaptureContext(), []
        original_socketpair = socket.socketpair
        failure = KeyboardInterrupt('after control handoff')
        def acquire():
            pair = original_socketpair()
            captured.extend(pair)
            return pair
        def tracer(frame, event, arg):
            if (frame.f_code is OpenCodeAdapter._execute_metered.__code__ and event == 'line'
                    and frame.f_locals.get('guard_control') is not None
                    and frame.f_locals.get('process') is None):
                sys.settrace(None)
                raise failure
            return tracer
        proxy = type('Proxy', (), {'base_url': 'http://127.0.0.1:1', 'token': 'fixture'})()
        with tempfile.TemporaryDirectory() as directory:
            try:
                with patch('dispatcher_sdk.agents.opencode.socket.socketpair', side_effect=acquire):
                    sys.settrace(tracer)
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        OpenCodeAdapter()._execute_metered(
                            request(Path(directory), None), context, 'unused', 'local',
                            'model', proxy, '@ai-sdk/openai-compatible')
                self.assertIs(caught.exception, failure)
                self.assertEqual(len(captured), 2)
                self.assertEqual([endpoint.fileno() for endpoint in captured], [-1, -1])
                self.assertTrue(context.resources[0].cleanup_complete)
            finally:
                sys.settrace(None)
                for endpoint in captured:
                    endpoint.close()

    def test_windows_interrupt_before_connection_return_closes_tracked_socket(self):
        class Endpoint:
            def __init__(self): self.closes = 0
            def set_inheritable(self, value): pass
            def settimeout(self, value): pass
            def recv(self, size): return b'{"hello_token":"token"}\n'
            def close(self): self.closes += 1
        class Listener:
            def __init__(self): self.endpoint = Endpoint()
            def settimeout(self, value): pass
            def accept(self): return self.endpoint, ('127.0.0.1', 1)

        listener, owner = Listener(), _NativeEndpoints()
        failure = KeyboardInterrupt('connection return')
        def tracer(frame, event, arg):
            if (frame.f_code is _windows_guard_connection.__code__ and event == 'line'
                    and frame.f_locals.get('result') is listener.endpoint
                    and frame.f_locals.get('control') is None):
                sys.settrace(None)
                raise failure
            return tracer
        try:
            with patch('dispatcher_sdk.agents.opencode.select.select', return_value=([listener], [], [])):
                sys.settrace(tracer)
                with self.assertRaises(KeyboardInterrupt) as caught:
                    _windows_guard_connection(listener, 'token', time.time() + 2, lambda: False, owner)
            self.assertIs(caught.exception, failure)
        finally:
            sys.settrace(None)
        _cleanup_native(None, None, None, object(), None, failure, owner)
        self.assertEqual(listener.endpoint.closes, 1)
        self.assertTrue(owner.cleanup_complete)

    def test_socket_fallback_does_not_close_stream_when_process_wait_fails(self):
        class Endpoint:
            def __init__(self): self.closes = 0
            def close(self): self.closes += 1
        control, stream = Endpoint(), Endpoint()
        owner = _NativeEndpoints()
        owner.track_control_socket(control)
        owner.track(stream)
        class Process:
            stdout = stream
            def wait(self, timeout): raise TimeoutError('still active')
        with self.assertRaises(NativeCleanupUnknownError):
            _cleanup_native(None, Process(), None, object(), OPERATION, None, owner)
        self.assertEqual(control.closes, 1)
        self.assertEqual(stream.closes, 0)
        self.assertFalse(owner.cleanup_complete)

    def test_socket_fallback_preserves_interrupt_and_does_not_retry_failed_close(self):
        failure, close_error = KeyboardInterrupt('handoff'), OSError('close')
        class Endpoint:
            def __init__(self): self.closes = 0
            def close(self):
                self.closes += 1
                raise close_error
        endpoint, owner = Endpoint(), _NativeEndpoints()
        owner.track_control_socket(endpoint)
        with self.assertRaises(KeyboardInterrupt) as caught:
            _cleanup_native(None, None, None, object(), None, failure, owner)
        self.assertIs(caught.exception, failure)
        self.assertIn(close_error, caught.exception.__cause__.cleanup_errors)
        self.assertEqual(endpoint.closes, 1)
        with self.assertRaises(RuntimeError):
            owner.close_returned(endpoint)
        self.assertEqual(endpoint.closes, 1)
        self.assertFalse(owner.cleanup_complete)

    def test_assigned_socket_interruption_closes_exact_endpoints_with_traceback_retained(self):
        for windows in (False, True):
            with self.subTest(windows=windows):
                owner, context = _NativeEndpoints(), Context()
                failure = KeyboardInterrupt('after assignment')
                name = 'guard' if windows else 'pair'
                def tracer(frame, event, arg):
                    if (frame.f_code is _prepare_guard_control.__code__ and event == 'line'
                            and frame.f_locals.get(name) is not None):
                        sys.settrace(None)
                        raise failure
                    return tracer
                try:
                    sys.settrace(tracer)
                    _prepare_guard_control(context, OPERATION, windows, owner)
                    self.fail('interruption did not occur')
                except KeyboardInterrupt as error:
                    self.assertIs(error, failure)
                    traceback = error.__traceback__
                finally:
                    sys.settrace(None)
                while traceback and traceback.tb_frame.f_code is not _prepare_guard_control.__code__:
                    traceback = traceback.tb_next
                self.assertIsNotNone(traceback)
                result = traceback.tb_frame.f_locals[name]
                returned = (result,) if windows else result
                self.assertTrue(all(endpoint.fileno() == -1 for endpoint in returned))
                owner.seal()
                self.assertTrue(owner.acquisition_pending)
                self.assertFalse(owner.cleanup_complete)
                self.assertEqual(context.aborted, [])

    def test_successful_socketpair_is_owned_until_exact_close(self):
        owner, context = _NativeEndpoints(), Context()
        pair = _prepare_guard_control(context, OPERATION, False, owner)
        try:
            pair[0].sendall(b'owned')
            self.assertEqual(pair[1].recv(5), b'owned')
            for endpoint in pair:
                owner.close_endpoint(endpoint)
            owner.seal()
            self.assertTrue(owner.cleanup_complete)
            self.assertEqual(context.aborted, [])
        finally:
            for endpoint in pair:
                endpoint.close()

    def test_assigned_accepted_socket_interruption_closes_with_traceback_retained(self):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        peer = socket.create_connection(listener.getsockname(), timeout=2)
        self.addCleanup(peer.close)
        owner = _NativeEndpoints()
        failure = KeyboardInterrupt('after accept assignment')
        def tracer(frame, event, arg):
            if (frame.f_code is _windows_guard_connection.__code__ and event == 'line'
                    and frame.f_locals.get('control') is not None):
                sys.settrace(None)
                raise failure
            return tracer
        try:
            sys.settrace(tracer)
            _windows_guard_connection(listener, 'token', time.time() + 5, lambda: False, owner)
            self.fail('interruption did not occur')
        except KeyboardInterrupt as error:
            self.assertIs(error, failure)
            traceback = error.__traceback__
        finally:
            sys.settrace(None)
        while traceback and traceback.tb_frame.f_code is not _windows_guard_connection.__code__:
            traceback = traceback.tb_next
        self.assertIsNotNone(traceback)
        self.assertEqual(traceback.tb_frame.f_locals['endpoint'].fileno(), -1)
        owner.seal()
        self.assertTrue(owner.acquisition_pending)
        self.assertFalse(owner.cleanup_complete)

    def test_opaque_creation_errors_remain_pending(self):
        for windows, name in ((True, 'socket'), (False, 'socketpair')):
            with self.subTest(windows=windows):
                owner, context = _NativeEndpoints(), Context()
                failure = OSError(errno.EMFILE, 'creation failed')
                with patch('dispatcher_sdk.agents.opencode.socket.' + name, side_effect=failure):
                    with self.assertRaises(OSError) as caught:
                        _prepare_guard_control(context, OPERATION, windows, owner)
                self.assertIs(caught.exception, failure)
                owner.seal()
                self.assertFalse(owner.cleanup_complete)
                self.assertTrue(owner.acquisition_pending)
                self.assertEqual(context.aborted, [])

    def test_known_bind_failure_closes_exact_socket_and_aborts(self):
        owner, context = _NativeEndpoints(), Context()
        failure = OSError(errno.EADDRINUSE, 'bind failed')
        class Endpoint:
            def __init__(self): self.closed = 0
            def bind(self, address): raise failure
            def close(self): self.closed += 1
        endpoint = Endpoint()
        with patch('dispatcher_sdk.agents.opencode.socket.socket', return_value=endpoint):
            with self.assertRaises(OpenCodePrelaunchError) as caught:
                _prepare_guard_control(context, OPERATION, True, owner)
        self.assertIs(caught.exception.__cause__, failure)
        self.assertEqual(endpoint.closed, 1)
        owner.seal()
        self.assertTrue(owner.cleanup_complete)
        self.assertEqual(context.aborted, ['op'])

    def test_unknown_creation_handoff_remains_pending(self):
        for windows, name in ((True, 'socket'), (False, 'socketpair')):
            for failure in (KeyboardInterrupt('unknown handoff'), OSError(errno.EMFILE, 'handoff')):
                with self.subTest(windows=windows, failure=type(failure).__name__):
                    owner, context = _NativeEndpoints(), Context()
                    acquire = socket.socket if windows else socket.socketpair
                    captured = []

                    def interrupted(*args):
                        result = acquire(*args)
                        captured.extend((result,) if windows else result)
                        raise failure

                    with patch('dispatcher_sdk.agents.opencode.socket.' + name,
                               side_effect=interrupted):
                        try:
                            with self.assertRaises(type(failure)) as caught:
                                _prepare_guard_control(context, OPERATION, windows, owner)
                        finally:
                            for endpoint in captured:
                                endpoint.close()
                    self.assertEqual(len(captured), 1 if windows else 2)
                    self.assertIs(caught.exception, failure)
                    owner.seal()
                    self.assertFalse(owner.cleanup_complete)
                    self.assertTrue(owner.acquisition_pending)
                    self.assertEqual(context.aborted, [])

    def test_returned_endpoints_are_closed_on_registration_interrupt(self):
        for windows, failing_index in ((True, 0), (False, 0), (False, 1)):
            with self.subTest(windows=windows, failing_index=failing_index):
                owner, context = _NativeEndpoints(), Context()
                endpoints = [socket.socket()] if windows else list(socket.socketpair())
                self.addCleanup(lambda sockets=endpoints: [sock.close() for sock in sockets])
                original_track = owner.track
                calls = []

                def track(endpoint):
                    calls.append(endpoint)
                    if len(calls) - 1 == failing_index:
                        raise KeyboardInterrupt('registration')
                    original_track(endpoint)

                name = 'socket' if windows else 'socketpair'
                value = endpoints[0] if windows else tuple(endpoints)
                with patch('dispatcher_sdk.agents.opencode.socket.' + name, return_value=value), \
                        patch.object(owner, 'track', side_effect=track):
                    with self.assertRaises(KeyboardInterrupt):
                        _prepare_guard_control(context, OPERATION, windows, owner)
                self.assertTrue(all(sock.fileno() == -1 for sock in endpoints))
                owner.seal()
                self.assertTrue(owner.acquisition_pending)
                self.assertFalse(owner.cleanup_complete)
                self.assertEqual(context.aborted, [])

    def test_readiness_timeout_then_success_and_confirmed_close(self):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        peer = socket.create_connection(listener.getsockname(), timeout=2)
        self.addCleanup(peer.close)
        peer.sendall(json.dumps({'hello_token': 'token'}).encode() + b'\n')

        owner, attempts, real_select = _NativeEndpoints(), [], select.select
        def readiness(*args):
            attempts.append(1)
            if len(attempts) == 1:
                self.assertFalse(owner.acquisition_pending)
                return [], [], []
            return real_select(*args)
        with patch('dispatcher_sdk.agents.opencode.select.select', side_effect=readiness):
            control = _windows_guard_connection(listener, 'token', time.time() + 2, lambda: False, owner)
        self.addCleanup(control.close)
        self.assertEqual(len(attempts), 2)
        self.assertFalse(owner.acquisition_pending)
        owner.close_endpoint(control)
        owner.seal()
        self.assertTrue(owner.cleanup_complete)

    def test_accept_registration_interrupt_closes_returned_socket_and_stays_pending(self):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        peer = socket.create_connection(listener.getsockname(), timeout=2)
        self.addCleanup(peer.close)
        captured = []

        class Capture:
            def settimeout(self, value): listener.settimeout(value)
            def accept(self):
                result = listener.accept()
                captured.append(result[0])
                return result

        owner = _NativeEndpoints()
        with patch('dispatcher_sdk.agents.opencode.select.select', return_value=([listener], [], [])), \
                patch.object(owner, 'track', side_effect=KeyboardInterrupt('registration')):
            with self.assertRaises(KeyboardInterrupt):
                _windows_guard_connection(Capture(), 'token', time.time() + 2, lambda: False, owner)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0].fileno(), -1)
        owner.seal()
        self.assertTrue(owner.acquisition_pending)
        self.assertFalse(owner.cleanup_complete)

    def test_accept_unknown_handoff_remains_pending(self):
        for failure in (socket.timeout('unknown handoff'), OSError(errno.EMFILE, 'unknown handoff')):
            with self.subTest(failure=type(failure).__name__):
                self._exercise_accept_unknown_handoff(failure)

    def _exercise_accept_unknown_handoff(self, failure):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        peer = socket.create_connection(listener.getsockname(), timeout=2)
        self.addCleanup(peer.close)
        captured = []

        class Interrupted:
            def settimeout(self, value): listener.settimeout(value)
            def accept(self):
                result = listener.accept()
                captured.append(result[0])
                raise failure
        owner = _NativeEndpoints()
        try:
            with patch('dispatcher_sdk.agents.opencode.select.select', return_value=([listener], [], [])):
                with self.assertRaises(type(failure)) as caught:
                    _windows_guard_connection(Interrupted(), 'token', time.time() + 2, lambda: False, owner)
        finally:
            for endpoint in captured:
                endpoint.close()
        self.assertEqual(len(captured), 1)
        self.assertIs(caught.exception, failure)
        owner.seal()
        self.assertTrue(owner.acquisition_pending)
        self.assertFalse(owner.cleanup_complete)

    def test_readiness_failure_and_cancellation_do_not_acquire(self):
        for cancelled in (False, True):
            with self.subTest(cancelled=cancelled):
                owner = _NativeEndpoints()
                failure = OSError('readiness failed')
                if cancelled:
                    # First check passes; cancellation is observed after a no-event wait.
                    checks = iter((False, True))
                    readiness = ([], [], [])
                    check = lambda: next(checks)
                    expected = OpenCodeCancelledError
                else:
                    readiness = failure
                    check = lambda: False
                    expected = OSError
                with patch('dispatcher_sdk.agents.opencode.select.select', side_effect=(
                        readiness if isinstance(readiness, BaseException) else None),
                        return_value=readiness):
                    with self.assertRaises(expected) as caught:
                        _windows_guard_connection(object(), 'token', time.time() + 2, check, owner)
                if not cancelled:
                    self.assertIs(caught.exception, failure)
                owner.seal()
                self.assertTrue(owner.cleanup_complete)

    def test_ready_then_cancellation_or_deadline_never_calls_accept(self):
        for cancelled in (True, False):
            with self.subTest(cancelled=cancelled):
                owner, listener = _NativeEndpoints(), Mock()
                checks = iter((False, cancelled))
                clocks = (100.0, 100.0, 102.0)
                expected = OpenCodeCancelledError if cancelled else OpenCodeTimeoutError
                with patch('dispatcher_sdk.agents.opencode.select.select', return_value=([listener], [], [])), \
                        patch('dispatcher_sdk.agents.opencode.time.time', return_value=1000.0), \
                        patch('dispatcher_sdk.agents.opencode.time.monotonic', side_effect=clocks):
                    with self.assertRaises(expected):
                        _windows_guard_connection(listener, 'token', 1001.0, lambda: next(checks), owner)
                listener.accept.assert_not_called()
                listener.settimeout.assert_not_called()
                owner.seal()
                self.assertTrue(owner.cleanup_complete)

    @unittest.skipIf(os.name == 'nt', 'POSIX socketpair guard control')
    def test_adapter_cleanup_retains_unknown_acquisition_and_original_failure(self):
        from tests.test_agents_reasoning import Context as AdapterContext, request

        class CaptureContext(AdapterContext):
            def __init__(self):
                self.resources, self.aborted, self.completed = [], [], []
            def register_resource(self, owner): self.resources.append(owner)
            def abort_native_prelaunch(self, operation): self.aborted.append(operation)
            def complete_native(self, operation): self.completed.append(operation)

        for failure in (OSError(errno.EMFILE, 'acquisition'), KeyboardInterrupt('acquisition')):
            with self.subTest(failure=type(failure).__name__), tempfile.TemporaryDirectory() as directory:
                context, captured = CaptureContext(), []
                acquire = socket.socketpair
                def interrupted():
                    pair = acquire()
                    captured.extend(pair)
                    raise failure
                proxy = type('Proxy', (), {'base_url': 'http://127.0.0.1:1', 'token': 'fixture'})()
                try:
                    with patch('dispatcher_sdk.agents.opencode.socket.socketpair', side_effect=interrupted):
                        expected = KeyboardInterrupt if isinstance(failure, KeyboardInterrupt) else NativeCleanupUnknownError
                        with self.assertRaises(expected) as caught:
                            OpenCodeAdapter()._execute_metered(
                                request(Path(directory), None), context, 'unused', 'local',
                                'model', proxy, '@ai-sdk/openai-compatible')
                finally:
                    for endpoint in captured:
                        endpoint.close()
                self.assertEqual(len(captured), 2)
                self.assertEqual(context.aborted, [])
                self.assertEqual(context.completed, [])
                self.assertEqual(len(context.resources), 1)
                self.assertTrue(context.resources[0].acquisition_pending)
                self.assertFalse(context.resources[0].cleanup_complete)
                evidence = caught.exception.__cause__
                if isinstance(failure, KeyboardInterrupt):
                    self.assertIs(caught.exception, failure)
                    self.assertIs(evidence.body_error, failure)
                else:
                    self.assertIs(evidence.body_error.__cause__, failure)
                self.assertTrue(evidence.cleanup_errors)

    def test_finish_acquire_interruption_closes_exact_pair(self):
        for finish_first in (False, True):
            with self.subTest(finish_first=finish_first):
                owner, context = _NativeEndpoints(), Context()
                pair = socket.socketpair()
                self.addCleanup(lambda sockets=pair: [endpoint.close() for endpoint in sockets])
                original_finish = owner.finish_acquire
                failure = KeyboardInterrupt('finish interrupted')
                def interrupted(token):
                    if finish_first:
                        original_finish(token)
                    raise failure
                with patch('dispatcher_sdk.agents.opencode.socket.socketpair', return_value=pair), \
                        patch.object(owner, 'finish_acquire', side_effect=interrupted):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        _prepare_guard_control(context, OPERATION, False, owner)
                self.assertIs(caught.exception, failure)
                self.assertTrue(all(endpoint.fileno() == -1 for endpoint in pair))
                owner.seal()
                # A removed acquisition token proves both sockets were
                # registered before the interruption; their exact closes are
                # then enough to confirm endpoint cleanup.
                self.assertEqual(owner.cleanup_complete, finish_first)
                self.assertEqual(context.aborted, [])

    def test_handoff_and_close_failure_preserve_exact_errors_and_unknown_owner(self):
        owner, context = _NativeEndpoints(), Context()
        handoff, close = KeyboardInterrupt('handoff'), OSError('close')
        class Endpoint:
            def __init__(self): self.closes = 0
            def close(self):
                self.closes += 1
                raise close
        endpoint = Endpoint()
        def release_fixture():
            with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
                _UNCERTAIN_NATIVE_ENDPOINTS[:] = [value for value in _UNCERTAIN_NATIVE_ENDPOINTS
                                                   if value is not endpoint]
        self.addCleanup(release_fixture)
        with patch('dispatcher_sdk.agents.opencode.socket.socket', return_value=endpoint), \
                patch.object(owner, 'track', side_effect=handoff):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _prepare_guard_control(context, OPERATION, True, owner)
        self.assertIs(caught.exception, handoff)
        self.assertIs(caught.exception.__cause__.body_error, handoff)
        self.assertEqual(caught.exception.__cause__.cleanup_errors, (close,))
        self.assertEqual(endpoint.closes, 1)
        self.assertTrue(any(value is endpoint for value in _UNCERTAIN_NATIVE_ENDPOINTS))
        owner.seal()
        self.assertFalse(owner.cleanup_complete)
        self.assertTrue(owner.acquisition_pending)
        self.assertEqual(context.aborted, [])

    def test_close_returned_refuses_repeat_after_untracked_close_fails(self):
        for failure in (OSError('close failed'), KeyboardInterrupt('close interrupted')):
            with self.subTest(failure=type(failure).__name__):
                owner = _NativeEndpoints()
                class Endpoint:
                    def __init__(self): self.closes = 0
                    def close(self):
                        self.closes += 1
                        raise failure
                endpoint = Endpoint()
                with self.assertRaises(type(failure)) as caught:
                    owner.close_returned(endpoint)
                self.assertIs(caught.exception, failure)
                self.assertEqual(endpoint.closes, 1)
                self.assertEqual(len(owner._entries), 1)
                self.assertIs(owner._entries[0][0], endpoint)
                self.assertIs(owner._entries[0][2], failure)
                with self.assertRaises(RuntimeError) as repeated:
                    owner.close_returned(endpoint)
                self.assertIs(repeated.exception.__cause__, failure)
                self.assertEqual(endpoint.closes, 1)
                owner.seal()
                self.assertTrue(owner.acquisition_pending)
                self.assertFalse(owner.cleanup_complete)

    def test_concurrent_close_returned_attempts_close_once(self):
        owner = _NativeEndpoints()
        entered, release = threading.Event(), threading.Event()
        failures = []
        class Endpoint:
            def __init__(self): self.closes = 0
            def close(self):
                self.closes += 1
                entered.set()
                if not release.wait(5):
                    raise RuntimeError('fixture close was not released')
        endpoint = Endpoint()
        def first_close():
            try:
                owner.close_returned(endpoint)
            except BaseException as error:
                failures.append(error)
        worker = threading.Thread(target=first_close)
        worker.start()
        try:
            self.assertTrue(entered.wait(2), 'fixture close was not entered')
            with self.assertRaises(RuntimeError):
                owner.close_returned(endpoint)
            self.assertEqual(endpoint.closes, 1)
            owner.seal()
            self.assertFalse(owner.cleanup_complete)
        finally:
            release.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(failures, [])
        self.assertEqual(endpoint.closes, 1)
        self.assertIs(owner._entries[0][0], endpoint)
        self.assertTrue(owner.acquisition_pending)
        self.assertFalse(owner.cleanup_complete)
