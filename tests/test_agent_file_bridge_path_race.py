"""Exercise an AgentApp file request through its authenticated HTTP tool bridge.

The adapter is synthetic; this is not OpenCode or installed-package acceptance.
"""
import errno
import json
import socket
import threading
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.files import FileTools
from tests._acceptance_evidence import retained_directory


_RETAINED = []


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class FileBridgePathRaceTests(unittest.TestCase):
    def test_replaced_directory_fails_closed_through_agent_tool_bridge(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

        fixture = {'directory': retained_directory('agent-file-bridge-race-')}
        _RETAINED.append(fixture)

        def cleanup_patch():
            app = fixture.get('app')
            if app is None and fixture.get('constructing_app'):
                raise AssertionError('application construction unconfirmed; fixture retained')
            owner = getattr(app, '_late_close_thread', None)
            if app is not None and (not app._closed or (owner and owner.is_alive())):
                raise AssertionError('application cleanup unconfirmed; fixture retained')
            swapper = fixture.get('swapper')
            if swapper is not None and swapper.is_alive():
                raise AssertionError('directory swapper cleanup unconfirmed; fixture retained')
            patcher = fixture.get('patcher')
            if patcher is None:
                _RETAINED.remove(fixture)
                return
            server = fixture.get('server')
            callback = fixture.get('callback')
            if (server is None or not server.cleanup_complete or (callback and callback.is_alive())
                    or app is None):
                raise AssertionError('application or file callback cleanup unconfirmed; fixture and patch retained')
            patcher.stop()
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup_patch)
        with nullcontext(fixture['directory']) as directory:
            root = Path(directory)
            outside = root / 'outside'
            outside.mkdir()
            sentinel = outside / 'target.txt'
            sentinel.write_text('OUTSIDE', encoding='utf-8')
            observed = {}

            class Adapter:
                def execute(self, request, context):
                    with context._workers_lock:
                        fixture['server'] = next(iter(context._owned_servers))
                    safe = request.workspace / 'safe'
                    held = request.workspace / 'held'
                    safe.mkdir()
                    workspace_root = FileTools._root(request.workspace)
                    original = FileTools._open_path

                    def controlled(cls, path_root, parts, flags, mode=0):
                        if (path_root == workspace_root and parts == ('safe', 'target.txt')
                                and not observed.get('replacement')):
                            fixture['callback'] = threading.current_thread()
                            safe.rename(held)
                            safe.symlink_to(outside, target_is_directory=True)
                            observed['replacement'] = safe.is_symlink()
                            try:
                                return original(path_root, parts, flags, mode)
                            except OSError as exc:
                                observed['open_errno'] = exc.errno
                                raise
                        return original(path_root, parts, flags, mode)

                    def tool(path, content):
                        data = json.dumps({'name': 'file_write', 'arguments':
                                           {'path': path, 'content': content}}).encode()
                        http_request = Request(context.tool_endpoint + '/call', data=data,
                            headers={'Authorization': 'Bearer ' + context.tool_token,
                                     'Content-Type': 'application/json'})
                        with urlopen(http_request, timeout=6) as response:
                            return json.load(response)

                    fixture['patcher'] = patch.object(FileTools, '_open_path', classmethod(controlled))
                    fixture['patcher'].start()
                    observed['denied'] = tool('safe/target.txt', 'FORBIDDEN')
                    if not safe.is_symlink():
                        raise RuntimeError('directory replacement did not occur')
                    safe.unlink()
                    held.rename(safe)
                    observed['allowed'] = tool('safe/target.txt', 'ALLOWED')
                    observed['workspace'] = safe / 'target.txt'
                    observed['allowed_content'] = observed['workspace'].read_text(encoding='utf-8')
                    # Exercise the same authenticated bridge with an independent
                    # thread repeatedly swapping the directory while requests
                    # are processed. Do not infer a particular interleaving from
                    # a request's result; check the outside file directly.
                    stop_swap = threading.Event()
                    swap_started = threading.Event()
                    swap_errors = []
                    swap_count = 0
                    count_lock = threading.Lock()

                    def count_swaps():
                        with count_lock:
                            return swap_count

                    def swap_directories():
                        nonlocal swap_count
                        try:
                            while not stop_swap.is_set():
                                safe.rename(held)
                                safe.symlink_to(outside, target_is_directory=True)
                                with count_lock:
                                    swap_count += 1
                                swap_started.set()
                                safe.unlink()
                                held.rename(safe)
                        except BaseException as exc:
                            swap_errors.append(exc)

                    swapper = threading.Thread(target=swap_directories, name='bridge-path-swap')
                    fixture['swapper'] = swapper
                    try:
                        swapper.start()
                        if not swap_started.wait(3):
                            raise RuntimeError('directory replacement worker did not begin')
                        responses = []
                        overlap = 0
                        for _ in range(30):
                            before = count_swaps()
                            responses.append(tool('safe/target.txt', 'RACING'))
                            overlap += count_swaps() > before
                        observed['racing_responses'] = responses
                        observed['overlap'] = overlap
                    finally:
                        stop_swap.set()
                        if swapper.ident is not None:
                            swapper.join(6)
                    if swapper.is_alive():
                        raise RuntimeError('directory replacement worker did not stop')
                    if swap_errors:
                        raise RuntimeError('directory replacement worker failed') from swap_errors[0]
                    observed['swaps'] = count_swaps()
                    # The successful allowed write is checked above before the
                    # race; the later safe-file contents may legitimately vary.
                    return RuntimeResult('done', 'synthetic:' + request.invocation_id)

            spec = ApplicationSpec({'writer': {'files': {'write': ['safe']}}},
                                   defaults={'runtime': {'model': 'synthetic/model'},
                                             'budget': {'seconds': 40, 'agent_calls': 2, 'model_turns': 2}})
            fixture['constructing_app'] = True
            app = AgentApp(spec, state_dir=root / 'state', adapter=Adapter())
            fixture['app'] = app
            with app:
                invocation = app.writer('request', request_id='bridge-race')
                self.assertEqual(invocation.wait(30), 'done')
                self.assertEqual(observed['denied'],
                    {'content': [{'type': 'text', 'text': 'Tool call failed'}], 'isError': True})
                self.assertIs(observed['replacement'], True)
                self.assertEqual(observed['open_errno'], errno.ELOOP)
                self.assertFalse(observed['allowed'].get('isError', False))
                self.assertEqual(observed['allowed_content'], 'ALLOWED')
                self.assertGreater(observed['swaps'], 0)
                self.assertGreater(observed['overlap'], 0)
                self.assertEqual(len(observed['racing_responses']), 30)
                self.assertTrue(all(isinstance(response, dict) for response in observed['racing_responses']))
                self.assertIn(observed['workspace'].read_text(encoding='utf-8'), ('ALLOWED', 'RACING'))
                self.assertEqual(sentinel.read_text(encoding='utf-8'), 'OUTSIDE')


if __name__ == '__main__':
    unittest.main()
