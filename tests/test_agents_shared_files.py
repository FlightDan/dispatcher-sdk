import os
from pathlib import Path
import tempfile
import unittest

from dispatcher_sdk.agents.files import FileTools, validate_shared_roots


class SharedFileAdmissionTests(unittest.TestCase):
    def setUp(self):
        if not FileTools._supported():
            self.skipTest('openat2 file tools unavailable')
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.state = self.base / 'state'
        self.shared = self.base / 'inputs'
        self.workspace = self.state / 'workspace'
        for path in (self.workspace, self.shared):
            path.mkdir(parents=True)
        (self.shared / 'known.txt').write_text('SHARED INPUT', encoding='utf-8')
        (self.state / 'secret.txt').write_text('HOST SECRET', encoding='utf-8')

    def test_explicit_host_root_and_narrow_grant(self):
        roots = validate_shared_roots([self.shared], self.state)
        self.assertEqual(roots, (self.shared,))
        grant = str(self.shared / 'known.txt')
        tools = FileTools(self.workspace, {'shared_read': [grant]}, shared_roots=roots)
        self.assertEqual(tools.read(grant), 'SHARED INPUT')
        with self.assertRaises(PermissionError):
            tools.write(grant, 'change')
        with self.assertRaises(PermissionError):
            tools.read(str(self.state / 'secret.txt'))
        with self.assertRaises(PermissionError):
            tools.list(str(self.shared))
        directory = FileTools(self.workspace, {'shared_read': [str(self.shared)]}, shared_roots=roots)
        self.assertEqual(directory.list(str(self.shared)), ['known.txt'])

    def test_default_deny_and_root_state_overlap(self):
        self.assertEqual(validate_shared_roots(None, self.state), ())
        self.assertEqual(validate_shared_roots([], self.state), ())
        with self.assertRaises(ValueError):
            FileTools(self.workspace, {'shared_read': [str(self.shared)]})
        for root in ('/', self.base, self.state, self.workspace):
            with self.subTest(root=root), self.assertRaises(ValueError):
                validate_shared_roots([root], self.state)
        with self.assertRaises(ValueError):
            FileTools(self.workspace, {'shared_read': [str(self.state)]}, shared_roots=[self.shared])

    def test_symlink_traversal_and_noncanonical_paths_rejected(self):
        link = self.base / 'link'
        link.symlink_to(self.shared, target_is_directory=True)
        for root in (link, self.base / 'missing', str(self.shared) + '/.', str(self.shared) + '/../inputs'):
            with self.subTest(root=root), self.assertRaises(ValueError):
                validate_shared_roots([root], self.state)
        roots = validate_shared_roots([self.shared], self.state)
        (self.shared / 'alias').symlink_to(self.state / 'secret.txt')
        tools = FileTools(self.workspace, {'shared_read': [str(self.shared)]}, shared_roots=roots)
        with self.assertRaises(OSError):
            tools.read(str(self.shared / 'alias'))
        with self.assertRaises(ValueError):
            tools.read(str(self.shared) + '/../state/secret.txt')


class SharedFileApplicationTests(unittest.TestCase):
    def test_shared_tools_and_downstream_file_snapshot(self):
        """Synthetic adapter, real SDK Run and authenticated tool HTTP."""
        import json
        import socket
        from urllib.request import Request, urlopen
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult

        if not FileTools._supported():
            self.skipTest('openat2 file tools unavailable')
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            shared, state = base / 'shared', base / 'state'
            shared.mkdir()
            state.mkdir(mode=0o700)
            source, outside = shared / 'source.txt', base / 'outside.txt'
            source.write_text('ORIGINAL CONTENT', encoding='utf-8')
            outside.write_text('OUTSIDE', encoding='utf-8')
            observations = {}

            def tool(context, tool_name, **arguments):
                request = Request(context.tool_endpoint + '/call',
                    data=json.dumps({'name': tool_name, 'arguments': arguments}).encode(),
                    headers={'Authorization': 'Bearer ' + context.tool_token,
                             'Content-Type': 'application/json'})
                with urlopen(request, timeout=5) as response:
                    return json.load(response)

            def decoded(reply):
                return json.loads(reply['content'][0]['text'])

            class SyntheticAdapter:
                def execute(self, request, context):
                    if request.agent == 'producer':
                        observations['read'] = tool(context, 'file_read', path=str(source))
                        observations['list'] = tool(context, 'file_list', path=str(shared))
                        observations['write'] = tool(context, 'file_write', path=str(source), content='DENIED')
                        observations['outside'] = tool(context, 'file_read', path=str(outside))
                        observations['state'] = tool(context, 'file_read', path=str(state / 'control.sqlite3'))
                        observations['publish'] = tool(context, 'artifact_publish', name='answer', value=str(source))
                        # The downstream binding must consume the immutable file
                        # artifact snapshot, not reread the changed source file.
                        source.write_text('CHANGED AFTER SNAPSHOT', encoding='utf-8')
                    else:
                        observations['consumer_input'] = request.input
                        observations['consumer_publish'] = tool(context, 'artifact_publish',
                            name='answer', value=request.input['source'])
                    return RuntimeResult('done', 'synthetic:' + request.invocation_id)

            spec = ApplicationSpec({
                'producer': {'files': {'shared_read': [str(shared)]},
                    'output': {'declared': {'answer': {'type': 'file'}}}},
                'consumer': {'inputs': {'source': {'ref': 'producer.artifacts.answer'}},
                    'output': {'declared': {'answer': 'text'}, 'required': ['answer']}},
            }, defaults={'runtime': {'model': 'synthetic/model'},
                         'budget': {'seconds': 90, 'agent_calls': 8, 'model_turns': 8}})
            with AgentApp(spec, state_dir=state, adapter=SyntheticAdapter(), shared_roots=[shared]) as app:
                invocation = app.producer('synthetic input', request_id='shared-test')
                try:
                    invocation.run.wait(80)
                except Exception:
                    # Keep the initiating SDK result in unittest's failure
                    # before the temporary state directory is removed.
                    rows = app.store.run_rows(invocation.run.run_id)
                    facts = [{'agent': row['agent'], 'state': row['state'],
                              'result': row['result'], 'diagnostics': app.store.diagnostics(row['invocation_id'])}
                             for row in rows]
                    self.fail(json.dumps({'rows': facts, 'observations': observations}, sort_keys=True))
                rows = app.store.run_rows(invocation.run.run_id)
                consumer = next(row for row in rows if row['agent'] == 'consumer')
                self.assertEqual(len(rows), 2)
                self.assertEqual(decoded(observations['read']), 'ORIGINAL CONTENT')
                self.assertEqual(decoded(observations['list']), ['source.txt'])
                for key in ('write', 'outside', 'state'):
                    self.assertTrue(observations[key].get('isError'), key)
                self.assertFalse(observations['publish'].get('isError', False))
                self.assertEqual(observations['consumer_input']['source'], 'ORIGINAL CONTENT')
                self.assertEqual(app.store.artifacts(consumer['invocation_id'])['answer'], 'ORIGINAL CONTENT')
                self.assertEqual(source.read_text(encoding='utf-8'), 'CHANGED AFTER SNAPSHOT')
                self.assertTrue(any(binding['invocation_id'] == invocation.invocation_id
                    and binding['member'] == 'artifacts.answer' and binding['version'] == 1
                    for binding in consumer['bindings']))


if __name__ == '__main__':
    unittest.main()
