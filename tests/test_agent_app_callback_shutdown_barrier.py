"""Real callback ownership must fence kernel teardown during app shutdown."""
import json
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError, _HOSTS, _HOSTS_LOCK
from dispatcher_sdk.agents.files import FileTools


# Keep every exact owner alive if bounded fixture cleanup cannot prove exit.
_RETAINED = []


class _FixtureCleanupEvidence(RuntimeError):
    def __init__(self, primary, errors):
        super().__init__('callback-barrier fixture cleanup is unconfirmed')
        self.primary = primary
        self.errors = tuple(errors)


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class AgentAppCallbackShutdownBarrierTests(unittest.TestCase):
    def test_callback_outlives_adapter_and_fences_kernel_close(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

        entered, release, returned, adapter_returned = (threading.Event() for _ in range(4))
        observed = {'client_errors': [], 'cleanup_errors': []}
        directory = tempfile.mkdtemp(prefix='agent-callback-barrier-')
        original_read = FileTools.read
        read_lock = threading.Lock()
        read_count = 0

        def gated_read(files, path):
            nonlocal read_count
            if path != 'owned.txt':
                return original_read(files, path)
            with read_lock:
                read_count += 1
                call_number = read_count
            if call_number == 1:
                return original_read(files, path)
            observed['callback_thread'] = threading.current_thread()
            entered.set()
            try:
                if not release.wait(90):
                    raise TimeoutError('callback fixture gate expired')
                return original_read(files, path)
            finally:
                returned.set()

        class Adapter:
            def capabilities(self):
                return {'resume': True}

            def execute(self, request, context):
                context.charge_turn()
                (request.workspace / 'owned.txt').write_text('real callback contents', encoding='utf-8')
                with context._workers_lock:
                    observed['server'] = next(iter(context._owned_servers))

                def request_file_read():
                    return Request(context.tool_endpoint + '/call',
                        data=json.dumps({'name': 'file_read', 'arguments': {'path': 'owned.txt'}}).encode(),
                        headers={'Authorization': 'Bearer ' + context.tool_token,
                                 'Content-Type': 'application/json'})

                with urlopen(request_file_read(), timeout=15) as response:
                    observed['successful_callback_response'] = {
                        'status': response.status,
                        'value': json.loads(json.load(response)['content'][0]['text']),
                    }

                def call():
                    try:
                        with urlopen(request_file_read(), timeout=60) as response:
                            response.read()
                    except Exception as exc:
                        observed['client_errors'].append(exc)
                client = threading.Thread(target=call, daemon=True)
                observed['client'] = client
                client.start()
                if not entered.wait(15):
                    raise TimeoutError('authenticated tool callback did not enter')
                adapter_returned.set()
                return RuntimeResult('done', 'synthetic:' + request.invocation_id)

        spec = ApplicationSpec({'worker': {'files': {'read': ['owned.txt']}}}, defaults={
            'runtime': {'model': 'synthetic/model'},
            'budget': {'seconds': 120, 'agent_calls': 5, 'model_turns': 5}})
        fixture = {'directory': directory, 'observed': observed, 'release': release}
        _RETAINED.append(fixture)
        app = None
        patcher = patch.object(FileTools, 'read', gated_read)
        patcher.start()

        def cleanup():
            primary = sys.exc_info()[1]
            deadline = time.monotonic() + 60

            def remaining():
                return max(0, deadline - time.monotonic())

            release.set()
            # Only this fixture's close worker performs cleanup. Keep it and
            # all owners strongly reachable if any operation cannot settle.
            def finish():
                try:
                    callback = observed.get('callback_thread')
                    if callback is not None:
                        callback.join(remaining())
                        if callback.is_alive():
                            raise TimeoutError('exact callback thread still alive')
                    client = observed.get('client')
                    if client is not None:
                        client.join(remaining())
                        if client.is_alive():
                            raise TimeoutError('exact client thread still alive')
                    competing = fixture.get('competing')
                    if competing is not None and not competing._closed:
                        competing.close(timeout=remaining())
                    if app is None and fixture.get('constructor_entered'):
                        raise RuntimeError('application construction outcome unknown')
                    if app is not None and not app._closed:
                        app.close(timeout=remaining())
                    if app is not None and not app._closed:
                        raise RuntimeError('application cleanup unconfirmed')
                    server = observed.get('server')
                    if server is not None and not server.cleanup_complete:
                        raise RuntimeError('exact tool server cleanup unconfirmed')
                    shutil.rmtree(directory)
                except BaseException as exc:
                    observed['cleanup_errors'].append(exc)
            worker = threading.Thread(target=finish, daemon=True)
            fixture['cleanup_worker'] = worker
            try:
                worker.start()
                # Leave one second to collect the worker's bounded result after
                # its shared cleanup deadline has expired.
                worker.join(remaining() + 1)
            finally:
                patcher.stop()
            errors = observed['cleanup_errors']
            if worker.is_alive():
                errors.append(TimeoutError('fixture cleanup worker remains active'))
            if errors:
                evidence = _FixtureCleanupEvidence(primary, errors)
                fixture['cleanup_evidence'] = evidence
                interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
                if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                    raise interrupt.with_traceback(interrupt.__traceback__) from evidence
                if primary is None:
                    raise AssertionError('fixture cleanup unconfirmed; exact owners retained') from evidence
            else:
                _RETAINED.remove(fixture)

        self.addCleanup(cleanup)
        fixture['constructor_entered'] = True
        app = AgentApp(spec, state_dir=directory, adapter=Adapter())
        fixture['app'] = app
        invocation = app.worker('input', request_id='callback-barrier')
        self.assertTrue(entered.wait(20))
        self.assertTrue(adapter_returned.wait(5))
        self.assertEqual(observed['successful_callback_response'], {
            'status': 200, 'value': 'real callback contents'})
        with self.assertRaises(AgentExecutionError):
            invocation.run.wait(35)
        callback = observed['callback_thread']
        server = observed['server']
        self.assertTrue(callback.is_alive())
        self.assertFalse(returned.is_set())
        effect_id = 'runtime:' + invocation.invocation_id
        self.assertEqual(app.runtime.kernel.get_effect(effect_id).state, 'indeterminate')
        start = time.monotonic()
        with self.assertRaises((TimeoutError, RuntimeError)):
            app.close(timeout=3)
        self.assertLess(time.monotonic() - start, 8)
        self.assertTrue(callback.is_alive())
        self.assertFalse(server.cleanup_complete)
        self.assertEqual(app.runtime.kernel.get_effect(effect_id).state, 'indeterminate')
        self.assertIsNotNone(app._host_lock)
        with _HOSTS_LOCK:
            self.assertIs(_HOSTS.get(app.host_key), app)
        try:
            competing = AgentApp(spec, state_dir=directory, adapter=Adapter())
        except RuntimeError as exc:
            self.assertIn('another agent host owns', str(exc))
        else:
            fixture['competing'] = competing
            self.fail('competing host acquired state while callback still runs')
        release.set()
        self.assertTrue(returned.wait(15))
        callback.join(15)
        self.assertFalse(callback.is_alive())
        observed['client'].join(15)
        self.assertFalse(observed['client'].is_alive())
        app.close(timeout=15)
        self.assertTrue(server.cleanup_complete)
        self.assertIsNone(app._host_lock)
        with _HOSTS_LOCK:
            self.assertIsNone(_HOSTS.get(app.host_key))
