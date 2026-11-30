import unittest
import tempfile
import threading
import shutil
import sys

from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError
from dispatcher_sdk.agents.opencode import _cleanup_native

_RETAINED_APP_FIXTURES = []


class NativeCleanupErrorTests(unittest.TestCase):
    def test_control_failure_preserves_body_and_still_waits_and_closes_reader(self):
        events = []
        body, failure = ValueError('body'), RuntimeError('control')
        class Control:
            def close(self):
                events.append('control')
                raise failure
        class Process:
            stdout = None
            def wait(self, timeout):
                events.append(('wait', timeout))
        class Reader:
            def close(self):
                events.append('reader')
        class Context:
            def complete_native(self, operation):
                events.append('receipt')
        with self.assertRaises(NativeCleanupUnknownError) as caught:
            _cleanup_native(Control(), Process(), Reader(), Context(), {'operation_id': 'x'}, body)
        self.assertEqual(events, ['control', ('wait', 8), 'reader'])
        self.assertIs(caught.exception.__cause__.body_error, body)
        self.assertEqual(caught.exception.__cause__.cleanup_errors, (failure,))

    def test_body_interrupt_has_priority_after_other_cleanup(self):
        events = []
        body, failure = KeyboardInterrupt('body'), RuntimeError('control')
        class Control:
            def close(self): raise failure
        class Process:
            stdout = None
            def wait(self, timeout): events.append('wait')
        class Reader:
            def close(self): events.append('reader')
        with self.assertRaises(KeyboardInterrupt) as caught:
            _cleanup_native(Control(), Process(), Reader(), object(), {'operation_id': 'x'}, body)
        self.assertIs(caught.exception, body)
        self.assertIs(caught.exception.__cause__.cleanup_errors[0], failure)
        self.assertEqual(events, ['wait', 'reader'])

class NativePrelaunchErrorTests(unittest.TestCase):
    def operation(self):
        return dict(operation_id='op', invocation_id='i', execution_id='e', lease_id='l',
                    effect_id='f', attempt=1, fence=1, deadline=1.0)

    def test_socketpair_failure_and_abort_interrupt_preserve_both(self):
        from unittest.mock import patch
        from dispatcher_sdk.agents.opencode import _prepare_guard_control
        body, abort = OSError(24, 'socketpair'), KeyboardInterrupt('abort')
        class Context:
            def abort_native_prelaunch(self, operation): raise abort
        with patch('dispatcher_sdk.agents.opencode.socket.socketpair', side_effect=body):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _prepare_guard_control(Context(), self.operation(), False)
        self.assertIs(caught.exception, abort)
        self.assertIs(caught.exception.__cause__.body_error, body)
        self.assertIs(caught.exception.__cause__.cleanup_errors[0], abort)

    def test_missing_prelaunch_receipt_fails_closed(self):
        from unittest.mock import patch
        from dispatcher_sdk.agents.opencode import _prepare_guard_control
        class Context:
            def abort_native_prelaunch(self, operation): return None
        with patch('dispatcher_sdk.agents.opencode.socket.socketpair', side_effect=OSError(24, 'socketpair')):
            with self.assertRaises(NativeCleanupUnknownError):
                _prepare_guard_control(Context(), self.operation(), False)

    def test_windows_bind_and_close_failures_preserve_both(self):
        from unittest.mock import patch
        from dispatcher_sdk.agents.opencode import _prepare_guard_control
        body, close = OSError(98, 'bind'), KeyboardInterrupt('close')
        class Socket:
            def bind(self, address): raise body
            def close(self): raise close
        with patch('dispatcher_sdk.agents.opencode.socket.socket', return_value=Socket()):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _prepare_guard_control(object(), self.operation(), True)
        self.assertIs(caught.exception, close)
        self.assertIs(caught.exception.__cause__.body_error, body)
        self.assertIs(caught.exception.__cause__.cleanup_errors[0], close)

class NativeEndpointCleanupTests(unittest.TestCase):
    def test_real_app_closes_confirmed_endpoint_owner_with_no_arguments(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec
        from dispatcher_sdk.agents.opencode import _NativeEndpoints
        directory = tempfile.mkdtemp(prefix='native-endpoint-app-')
        fixture = {'directory': directory, 'errors': []}
        _RETAINED_APP_FIXTURES.append(fixture)
        closer = None
        try:
            spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'local/model'}})
            app = AgentApp(spec, state_dir=directory)
            fixture['app'] = app
            owner = _NativeEndpoints()
            fixture['owner'] = owner
            class Endpoint:
                def close(self): pass
            endpoint = Endpoint()
            fixture['endpoint'] = endpoint
            owner.track(endpoint)
            owner.close_endpoint(endpoint)
            owner.seal()
            with app._resources_lock:
                app._resources.add(owner)
            def close_app():
                try:
                    app.close(timeout=10)
                except BaseException as error:
                    fixture['errors'].append(error)
            closer = threading.Thread(target=close_app, daemon=True)
            fixture['closer'] = closer
            closer.start()
            closer.join(12)
            self.assertFalse(closer.is_alive())
            self.assertEqual(fixture['errors'], [])
            self.assertTrue(app._closed)
            self.assertTrue(owner.cleanup_complete)
        finally:
            fixture['primary'] = sys.exc_info()[1]
            if (closer is not None and closer.ident is not None and not closer.is_alive()
                    and fixture.get('app') is not None and fixture['app']._closed
                    and not fixture['errors']):
                shutil.rmtree(directory)
                _RETAINED_APP_FIXTURES.remove(fixture)

    def test_pending_acquisition_and_unsealed_owner_are_not_complete(self):
        from dispatcher_sdk.agents.opencode import _NativeEndpoints
        owner = _NativeEndpoints()
        self.assertFalse(owner.cleanup_complete)
        token = owner.begin_acquire()
        owner.seal()
        self.assertFalse(owner.cleanup_complete)
        with self.assertRaises(NativeCleanupUnknownError):
            owner.close()
        with self.assertRaises(RuntimeError):
            owner.finish_acquire(token)
        self.assertFalse(owner.cleanup_complete)

    def test_interrupted_process_stream_handoff_keeps_acquisition_pending(self):
        from pathlib import Path
        from unittest.mock import patch
        from tests.test_agents_reasoning import AdapterSocket, Context, request
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter, _NativeEndpoints
        class CaptureContext(Context):
            def __init__(self): self.resources, self.receipts = [], []
            def register_resource(self, resource): self.resources.append(resource)
            def complete_native(self, operation): self.receipts.append(operation)
        class Stream:
            def close(self): pass
        class Process:
            def __init__(self): self.stdin, self.stdout = Stream(), Stream()
            def wait(self, timeout): pass
        process, context = Process(), CaptureContext()
        original = _NativeEndpoints.track
        interrupt = KeyboardInterrupt('stream handoff')
        def interrupted(owner, endpoint):
            if endpoint is process.stdout:
                raise interrupt
            return original(owner, endpoint)
        adapter = OpenCodeAdapter()
        proxy = type('Proxy', (), {'base_url': 'http://127.0.0.1:1', 'token': 'fixture'})()
        with tempfile.TemporaryDirectory() as directory:
            req = request(Path(directory), None)
            with patch('dispatcher_sdk.agents.opencode.socket', AdapterSocket()), \
                 patch('dispatcher_sdk.agents.opencode.subprocess.Popen', return_value=process), \
                 patch.object(_NativeEndpoints, 'track', interrupted):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    adapter._execute_metered(req, context, 'unused', 'local', 'model', proxy,
                                             '@ai-sdk/openai-compatible')
        self.assertIs(caught.exception, interrupt)
        self.assertEqual(context.receipts, [])
        self.assertEqual(len(context.resources), 1)
        owner = context.resources[0]
        self.assertFalse(owner.cleanup_complete)
        self.assertTrue(owner._pending)

    def test_failed_prior_guard_or_stdin_close_blocks_native_receipt(self):
        from dispatcher_sdk.agents.opencode import _NativeEndpoints, _close_native_endpoint
        for label in ('guard', 'stdin'):
            with self.subTest(endpoint=label):
                failure = RuntimeError(label)
                class Endpoint:
                    def close(self): raise failure
                class Process:
                    stdout = None
                    def wait(self, timeout): pass
                class Context:
                    def __init__(self): self.receipts = []
                    def complete_native(self, operation): self.receipts.append(operation)
                owner, endpoint, context = _NativeEndpoints(), Endpoint(), Context()
                owner.track(endpoint)
                with self.assertRaises(NativeCleanupUnknownError):
                    _close_native_endpoint(endpoint, None, owner)
                with self.assertRaises(NativeCleanupUnknownError):
                    _cleanup_native(None, Process(), None, context,
                                    {'operation_id': 'op'}, None, owner)
                self.assertFalse(owner.cleanup_complete)
                self.assertIs(owner._entries[0][0], endpoint)
                self.assertIs(owner._entries[0][2], failure)
                self.assertEqual(context.receipts, [])

    def test_control_and_stdout_failures_are_owned_and_never_reclosed(self):
        from dispatcher_sdk.agents.opencode import _NativeEndpoints
        calls = []
        class Endpoint:
            def __init__(self, label): self.label = label
            def close(self):
                calls.append(self.label)
                raise RuntimeError(self.label)
        control, stdout = Endpoint('control'), Endpoint('stdout')
        owner = _NativeEndpoints()
        owner.track(control)
        owner.track(stdout)
        class Process:
            def __init__(self): self.stdout = stdout
            def wait(self, timeout): pass
        class Context:
            def __init__(self): self.receipts = []
            def complete_native(self, operation): self.receipts.append(operation)
        context = Context()
        for _ in range(2):
            with self.assertRaises(NativeCleanupUnknownError):
                _cleanup_native(control, Process(), None, context,
                                {'operation_id': 'op'}, None, owner)
        self.assertEqual(calls, ['control', 'stdout'])
        self.assertEqual(context.receipts, [])
        self.assertFalse(owner.cleanup_complete)
        self.assertIs(owner._entries[0][0], control)
        self.assertIs(owner._entries[1][0], stdout)

    def test_endpoint_close_failure_retains_exact_endpoint_and_both_errors(self):
        from dispatcher_sdk.agents.opencode import _close_native_endpoint, _UNCERTAIN_NATIVE_ENDPOINTS, _UNCERTAIN_NATIVE_ENDPOINTS_LOCK
        body, close = ValueError('body'), KeyboardInterrupt('close')
        class Endpoint:
            def close(self): raise close
        endpoint = Endpoint()
        try:
            with self.assertRaises(KeyboardInterrupt) as caught:
                _close_native_endpoint(endpoint, body)
            self.assertIs(caught.exception, close)
            self.assertIs(caught.exception.__cause__.body_error, body)
            self.assertIs(caught.exception.__cause__.cleanup_errors[0], close)
            with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
                self.assertTrue(any(item is endpoint for item in _UNCERTAIN_NATIVE_ENDPOINTS))
        finally:
            # Test endpoint owns no OS resource.
            with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
                _UNCERTAIN_NATIVE_ENDPOINTS[:] = [item for item in _UNCERTAIN_NATIVE_ENDPOINTS if item is not endpoint]

    def test_successful_close_does_not_retain_endpoint(self):
        from dispatcher_sdk.agents.opencode import _close_native_endpoint, _UNCERTAIN_NATIVE_ENDPOINTS, _UNCERTAIN_NATIVE_ENDPOINTS_LOCK
        class Endpoint:
            def __init__(self): self.closed = False
            def close(self): self.closed = True
        endpoint = Endpoint()
        _close_native_endpoint(endpoint, ValueError('body'))
        self.assertTrue(endpoint.closed)
        with _UNCERTAIN_NATIVE_ENDPOINTS_LOCK:
            self.assertFalse(any(item is endpoint for item in _UNCERTAIN_NATIVE_ENDPOINTS))
