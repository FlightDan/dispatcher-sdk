"""Foreground host subprocess with real SDK and a synthetic runtime."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.host import AgentClient, AgentServer, HostError


class SyntheticAdapter:
    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        session = request.session_id or 'synthetic:' + request.invocation_id
        context.bind_session(session)
        context.charge_turn()
        if request.input == 'hold':
            (request.workspace / 'entered').touch()
            until = time.monotonic() + 45
            while not (request.workspace / 'release').exists() and time.monotonic() < until:
                time.sleep(.05)
            if not (request.workspace / 'release').exists():
                raise TimeoutError('fixture release missing')
        path = request.workspace / 'history.json'
        history = json.loads(path.read_text()) if path.exists() else []
        history.append(request.input)
        path.write_text(json.dumps(history))
        return RuntimeResult(history, session)


def run_host(directory):
    spec = ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}},
                            'task': {'trigger': {'mode': 'call'}}},
        defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90}})
    server = AgentServer(spec, state_dir=directory, adapter=SyntheticAdapter())
    stop_timeout = 25 if os.name == 'nt' else 10
    signal.signal(signal.SIGTERM, lambda *_: server.request_stop(mode='drain', timeout=stop_timeout))
    server.serve_forever()


class AgentHostTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.processes = []
        self.addCleanup(self.cleanup_processes)

    def cleanup_processes(self):
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if process.stderr is not None:
                process.stderr.close()

    def launch(self):
        code = 'import sys; sys.path.insert(0, "tests"); from test_agents_host import run_host; run_host(sys.argv[1])'
        process = subprocess.Popen([sys.executable, '-c', code, self.directory.name], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.processes.append(process)
        until = time.monotonic() + 20
        path = Path(self.directory.name) / 'agent-host.json'
        while time.monotonic() < until:
            if process.poll() is not None:
                self.fail('host exited: ' + process.stderr.read().decode())
            if path.exists():
                return process
            time.sleep(.05)
        self.fail('host descriptor was not created')

    def test_invocation_wait_and_read_only_discovery_while_graph_is_open(self):
        held = threading.Event()
        release = threading.Event()

        class GraphAdapter(SyntheticAdapter):
            def execute(self, request, context):
                context.charge_turn()
                if request.agent == 'other':
                    held.set()
                    if not release.wait(15):
                        raise TimeoutError('test graph release missing')
                return RuntimeResult('output-' + request.agent, None)

        review_inputs = {'parent': {'ref': 'seed.output'}}
        config = ApplicationSpec({'seed': {}, 'reviewer': {'inputs': review_inputs},
                                  'other': {'inputs': review_inputs}},
            defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 40}})
        server = AgentServer(config, state_dir=self.directory.name, adapter=GraphAdapter())
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        client = AgentClient(self.directory.name)
        try:
            deadline = time.monotonic() + 10
            descriptor = Path(self.directory.name) / 'agent-host.json'
            while not descriptor.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertTrue(descriptor.exists())
            accepted = client.submit('seed', 'work')
            self.assertTrue(held.wait(15))
            self.assertEqual(client.status(agent='reviewer'), {'reviewer': {'lifetime': 'task'}})
            self.assertEqual(client.status(agent='missing'), {'missing': None})
            row_deadline = time.monotonic() + 5
            while True:
                page = client.list_invocations(run_id=accepted['run_id'], limit=2)
                tail = client.list_invocations(run_id=accepted['run_id'], after=page['next_cursor'])
                rows = {row['agent']: row for row in page['invocations'] + tail['invocations']}
                if set(rows) == {'seed', 'reviewer', 'other'} or time.monotonic() >= row_deadline:
                    break
                time.sleep(.02)
            self.assertEqual(set(rows), {'seed', 'reviewer', 'other'})
            self.assertIsNone(tail['next_cursor'])
            self.assertIsNone(rows['other']['cleanup_state'])
            reviewer = rows['reviewer']['invocation_id']
            self.assertEqual(client.wait(reviewer, timeout=5), {'invocation_id': reviewer,
                'run_id': accepted['run_id'], 'state': 'succeeded', 'output': 'output-reviewer'})
            # The page's Kernel read is bounded. Retry a busy observation
            # while the same invocation is still held in its adapter.
            observed = rows['other']
            deadline = time.monotonic() + 2
            while observed['execution_state'] == 'unknown' and time.monotonic() < deadline:
                time.sleep(.02)
                observed, = client.list_invocations(run_id=accepted['run_id'], agent='other')['invocations']
            self.assertEqual(observed['invocation_id'], rows['other']['invocation_id'])
            self.assertEqual(observed['execution_state'], 'running')
            self.assertTrue(client.wait_run(accepted['run_id'], timeout=.1)['pending'])
            from dispatcher_sdk.agents.cli import main
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(main(['invocations', '--state-dir', self.directory.name, '--agent', 'reviewer']), 0)
            self.assertEqual(json.loads(output.getvalue())['invocations'][0]['invocation_id'], reviewer)
            release.set()
            self.assertEqual(client.wait_run(accepted['run_id'], timeout=10), {'run_id': accepted['run_id'],
                'root_invocation_id': accepted['invocation_id'], 'state': 'succeeded', 'output': 'output-seed'})
        finally:
            release.set()
            server.request_stop(timeout=5)
            thread.join(10)
        self.assertFalse(thread.is_alive())

    def test_wait_checks_identity_and_preserves_unrelated_timeout(self):
        client = AgentClient(self.directory.name)
        with patch.object(client, 'request', return_value={'state': 'succeeded', 'output': 'ambiguous'}):
            with self.assertRaises(HostError):
                client.wait('invocation')
            with self.assertRaises(HostError):
                client.wait_run('run')
        config = ApplicationSpec({'seed': {}}, defaults={'runtime': {'model': 'synthetic/model'}})
        server = AgentServer(config, state_dir=self.directory.name, adapter=SyntheticAdapter())
        try:
            invocation = server.app.seed('work')
            with patch('dispatcher_sdk.agents.host.Invocation.wait', side_effect=TimeoutError('cleanup failed')):
                with self.assertRaisesRegex(TimeoutError, 'cleanup failed'):
                    server._dispatch({'operation': 'wait', 'invocation_id': invocation.invocation_id})
            invocation.run.wait(15)
            check_deadline = server.app.orchestrator._check_caller_deadline

            def expire_during_snapshot(deadline):
                if deadline is not None:
                    time.sleep(max(0., deadline - time.monotonic()) + .005)
                check_deadline(deadline)

            with patch.object(server.app.orchestrator, '_check_caller_deadline', side_effect=expire_during_snapshot):
                result = server._dispatch({'operation': 'wait_run', 'run_id': invocation.run.run_id, 'timeout': .5})
            self.assertEqual(result, {'run_id': invocation.run.run_id,
                'root_invocation_id': invocation.invocation_id, 'state': 'unknown', 'pending': True})
        finally:
            server.http.server_close()
            server.app.close()

    def test_native_activity_reports_timeout_when_its_own_store_read_is_blocked(self):
        spec = ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}},
                                'task': {'trigger': {'mode': 'call'}}},
            defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90}})
        server = AgentServer(spec, state_dir=self.directory.name, adapter=SyntheticAdapter())
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        client = AgentClient(self.directory.name)
        try:
            deadline = time.monotonic() + 10
            descriptor = Path(self.directory.name) / 'agent-host.json'
            while not descriptor.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertTrue(descriptor.exists())
            invocation_id = client.submit('task', 'work')['invocation_id']
            self.assertEqual(client.wait(invocation_id, timeout=10)['state'], 'succeeded')

            # WAL allows AgentStore read-only snapshots to complete even while
            # another connection holds an exclusive write transaction.
            with contextlib.closing(sqlite3.connect(Path(self.directory.name) / 'control.sqlite3')) as writer:
                writer.execute('BEGIN EXCLUSIVE')
                try:
                    wal_resumed = client.observe_native_activity(invocation_id, timeout=.2)
                    self.assertGreater(wal_resumed['attempt'], 0)
                    self.assertTrue(writer.in_transaction)
                finally:
                    writer.rollback()

            original_reader = server.app.store._pool.reader

            class _LockedReader:
                in_transaction = False

                def execute(self, sql, *args, **kwargs):
                    raise sqlite3.OperationalError('database is locked')

                def rollback(self):
                    self.in_transaction = False

            @contextlib.contextmanager
            def blocked_reader(**kwargs):
                if kwargs.get('busy_timeout_ms') == 0:
                    yield _LockedReader()
                    return
                with original_reader(**kwargs) as conn:
                    yield conn

            with patch.object(server.app.store._pool, 'reader', side_effect=blocked_reader):
                started = time.monotonic()
                result = client.observe_native_activity(invocation_id, timeout=.1)
                self.assertLess(time.monotonic() - started, .2)

            self.assertEqual(result['invocation_id'], invocation_id)
            self.assertIsNone(result['execution_id'])
            self.assertIsNone(result['last_confirmed'])
            self.assertEqual({(source['state'], source['reason']) for source in result['sources'].values()},
                             {('unknown', 'observation_query_timeout')})
            resumed = client.observe_native_activity(invocation_id, timeout=.2)
            self.assertGreater(resumed['attempt'], 0)
        finally:
            server.request_stop(timeout=5)
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertGreater(resumed['fence'], 0)

    def test_global_stop_retains_removed_services_and_can_retry_atomic_failure(self):
        defaults = {'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 90}}
        original = ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}}}, defaults=defaults)
        changed = ApplicationSpec({'worker': {'trigger': {'mode': 'call'}},
                                   'newservice': {'lifetime': 'service', 'trigger': {'mode': 'message'}}}, defaults=defaults)
        server = AgentServer(original, state_dir=self.directory.name, adapter=SyntheticAdapter())
        try:
            first = server.app.worker('one', request_id='one', session_key='A')
            self.assertEqual(first.run.wait(30), ['one'])
            server.app.update_config(changed)
            self.assertTrue(server._dispatch({'operation': 'status'})['worker']['accepting'])
            stop = server.app.services._stop
            def fail_after_first(db, agent, mode):
                stop(db, agent, mode)
                if agent == 'worker':
                    raise RuntimeError('synthetic transaction failure')
            with patch.object(server.app.services, '_stop', side_effect=fail_after_first):
                with self.assertRaises(RuntimeError):
                    server.request_stop()
            self.assertFalse(server.stopping.is_set())
            self.assertTrue(server.app.services.service_status('worker')['accepting'])
            self.assertIsNone(server.app.services.service_status('newservice'))
            server.request_stop()
            self.assertTrue(server.stopping.is_set())
            self.assertFalse(server.app.services.service_status('worker')['accepting'])
            self.assertFalse(server.app.services.service_status('newservice')['accepting'])
        finally:
            server.http.server_close()
            server.app.close()

        restarted = AgentServer(original, state_dir=self.directory.name, adapter=SyntheticAdapter())
        try:
            self.assertFalse(restarted.app.service_status('worker')['accepting'])
            self.assertFalse(restarted.app.services.service_status('newservice')['accepting'])
            with self.assertRaises(ValueError):
                restarted.app.worker('two', request_id='two', session_key='A')
            restarted.app.resume_service('worker')
            second = restarted.app.worker('two', request_id='two', session_key='A')
            self.assertEqual(second.run.wait(30), ['one', 'two'])
        finally:
            restarted.http.server_close()
            restarted.app.close()

    def test_trigger_controls_use_authenticated_client_and_cli_and_persist_host_stop(self):
        from dispatcher_sdk.agents.cli import main
        process = self.launch()
        client = AgentClient(self.directory.name)
        self.assertFalse(client.triggers_status()['paused'])
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(['stop', '--state-dir', self.directory.name, '--triggers'])
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(output.getvalue())['paused'])
        self.assertIsNone(process.poll())
        self.assertFalse(client.resume_triggers()['paused'])
        self.assertEqual(client.stop(), {'stopping': True})
        self.assertEqual(process.wait(30), 0)
        restarted = self.launch()
        self.assertTrue(client.triggers_status()['paused'])
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(['resume', '--state-dir', self.directory.name, '--triggers'])
        self.assertEqual(code, 0)
        self.assertFalse(json.loads(output.getvalue())['paused'])
        self.assertEqual(client.stop(), {'stopping': True})
        self.assertEqual(restarted.wait(30), 0)

    @unittest.skipIf(os.name == 'nt', 'POSIX file permissions required')
    @unittest.skipUnless(importlib.util.find_spec('yaml'), 'CLI configuration requires the optional YAML extra')
    def test_cli_rejects_nonprivate_provider_file_without_printing_contents(self):
        from dispatcher_sdk.agents.cli import main
        path = Path(self.directory.name)
        config = path / 'app.json'
        config.write_text(json.dumps({'agents': {'worker': {'lifetime': 'service'}},
                                      'defaults': {'runtime': {'model': 'synthetic/model'}}}))
        provider = path / 'provider.json'
        provider.write_text('{"secret": "private-fixture"}')
        provider.chmod(0o644)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            status = main(['serve', str(config), '--state-dir', str(path), '--provider-config', str(provider)])
        self.assertEqual(status, 2)
        self.assertIn('PermissionError', stderr.getvalue())
        self.assertNotIn('private-fixture', stderr.getvalue())
        self.assertFalse((path / 'agent-host.json').exists())

    def test_drain_waits_for_accepted_work_beyond_cleanup_timeout(self):
        self.assert_drain_waits('worker')

    def test_drain_also_waits_for_ordinary_task_runs(self):
        self.assert_drain_waits('task')

    def assert_drain_waits(self, agent):
        started = time.monotonic()
        process = self.launch()
        client = AgentClient(self.directory.name)
        receipt = client.submit(agent, 'hold', session_key='A' if agent == 'worker' else None)
        self.assertTrue(receipt['request_id'])
        until = time.monotonic() + 20
        workspace = None
        while time.monotonic() < until:
            status = client.status(invocation_id=receipt['invocation_id'])
            if status['service'] is not None:
                workspace = Path(self.directory.name) / 'sessions' / status['service']['session_scope_id'] / 'workspace'
            else:
                workspace = Path(self.directory.name) / 'invocations' / receipt['invocation_id'] / 'workspace'
            if (workspace / 'entered').exists():
                break
            time.sleep(.05)
        else:
            self.fail('adapter did not start')
        self.assertEqual(status['request_id'], receipt['request_id'])
        self.assertEqual(status['run_id'], receipt['run_id'])
        self.assertIn('usage', status['run'])
        entered = time.monotonic()
        cleanup_timeout = 10 if os.name == 'nt' else 2
        try:
            self.assertEqual(client.stop(timeout=cleanup_timeout), {'stopping': True})
            acknowledged = time.monotonic()
            time.sleep(cleanup_timeout + 0.5)
            self.assertIsNone(process.poll(), 'cleanup timeout must not cut off drain')
        finally:
            (workspace / 'release').touch()
        released = time.monotonic()
        returncode = process.wait(45 if os.name == 'nt' else 30)
        if returncode != 0:
            self.fail({'returncode': returncode, 'stderr': process.stderr.read().decode(errors='replace'),
                'invocation_id': receipt['invocation_id'], 'run_id': receipt['run_id'],
                'seconds_to_entry': entered - started, 'seconds_to_stop_ack': acknowledged - entered,
                'seconds_after_release': time.monotonic() - released,
                'adapter_history_present': (workspace / 'history.json').exists()})
        self.assertEqual(json.loads((workspace / 'history.json').read_text()), ['hold'])

    def test_cancel_queued_invocation_preserves_owner_and_other_session(self):
        process = self.launch()
        client = AgentClient(self.directory.name)
        owner = client.submit('worker', 'hold', request_id='owner', session_key='A')
        workspace = None
        try:
            until = time.monotonic() + 20
            while time.monotonic() < until:
                status = client.status(invocation_id=owner['invocation_id'])
                workspace = Path(self.directory.name) / 'sessions' / status['service']['session_scope_id'] / 'workspace'
                if (workspace / 'entered').exists():
                    break
                time.sleep(.05)
            else:
                self.fail('session owner did not enter adapter')
            queued = client.submit('worker', 'cancelled', request_id='cancelled', session_key='A')
            other = client.submit('worker', 'other', request_id='other', session_key='B')
            self.assertEqual(len({owner['run_id'], queued['run_id'], other['run_id']}), 3)
            self.assertEqual(client.wait(other['invocation_id'], timeout=30), {'invocation_id': other['invocation_id'], 'run_id': other['run_id'], 'state': 'succeeded', 'output': ['other']})
            queued_status = client.status(invocation_id=queued['invocation_id'])
            self.assertEqual(queued_status['service']['state'], 'queued')
            self.assertEqual(queued_status['service']['session_scope_id'], status['service']['session_scope_id'])
            self.assertIn('config_epoch', queued_status['service'])
            self.assertIn('session_mode', queued_status['service'])
            outcome = client.cancel(queued['invocation_id'])
            self.assertEqual(outcome['invocation_id'], queued['invocation_id'])
            self.assertTrue(outcome['cancel_requested'])
            self.assertEqual(client.wait(queued['invocation_id'], timeout=30), {'invocation_id': queued['invocation_id'], 'run_id': queued['run_id'], 'state': 'cancelled'})
            self.assertEqual(client.status(invocation_id=queued['invocation_id'])['run']['state'], 'cancelled')
            self.assertEqual(client.status(invocation_id=owner['invocation_id'])['service']['state'], 'active')
            self.assertEqual(client.status(invocation_id=other['invocation_id'])['run']['state'], 'succeeded')
        finally:
            if workspace is not None:
                workspace.mkdir(parents=True, exist_ok=True)
                (workspace / 'release').touch()
        self.assertEqual(client.wait(owner['invocation_id'], timeout=30), {'invocation_id': owner['invocation_id'], 'run_id': owner['run_id'], 'state': 'succeeded', 'output': ['hold']})
        follow = client.submit('worker', 'after', request_id='after', session_key='A')
        self.assertEqual(client.wait(follow['invocation_id'], timeout=30), {'invocation_id': follow['invocation_id'], 'run_id': follow['run_id'], 'state': 'succeeded', 'output': ['hold', 'after']})
        stop_timeout = 25 if os.name == 'nt' else 10
        wait_timeout = 45 if os.name == 'nt' else 30
        self.assertEqual(client.stop(timeout=stop_timeout), {'stopping': True})
        self.assertEqual(process.wait(wait_timeout), 0)

    def test_foreground_host_survives_client_and_restarts_with_service_stopped(self):
        process = self.launch()
        descriptor = Path(self.directory.name) / 'agent-host.json'
        if os.name != 'nt':
            self.assertEqual(descriptor.stat().st_mode & 0o777, 0o600)
        secret = json.loads(descriptor.read_text())
        request = Request('http://127.0.0.1:%d/v1' % secret['port'], data=b'{}', headers={'Authorization': 'Bearer invalid'})
        with self.assertRaises(HTTPError) as error:
            urlopen(request, timeout=3)
        self.assertEqual(error.exception.code, 401)
        code = ('import json,sys; from dispatcher_sdk.agents.host import AgentClient; '
                'print(json.dumps(AgentClient(sys.argv[1]).submit("worker", "one", request_id="one", session_key="A")))')
        submitted = subprocess.run([sys.executable, '-c', code, self.directory.name], check=True, capture_output=True, text=True)
        first = json.loads(submitted.stdout)
        self.assertIsNone(process.poll())
        client = AgentClient(self.directory.name)
        self.assertEqual(client.wait(first['invocation_id'], timeout=30), {'invocation_id': first['invocation_id'], 'run_id': first['run_id'], 'state': 'succeeded', 'output': ['one']})
        self.assertTrue(client.status(agent='worker')['worker']['accepting'])
        stop_timeout = 25 if os.name == 'nt' else 10
        wait_timeout = 45 if os.name == 'nt' else 30
        self.assertEqual(client.stop(timeout=stop_timeout), {'stopping': True})
        self.assertEqual(process.wait(wait_timeout), 0)
        self.assertFalse(descriptor.exists())
        restarted = self.launch()
        try:
            self.assertNotEqual(json.loads(descriptor.read_text())['token'], secret['token'])
            self.assertFalse(client.status(agent='worker')['worker']['accepting'])
            self.assertEqual(client.resume('worker'), {'accepting': True})
            second = client.submit('worker', 'two', request_id='two', session_key='A')
            self.assertNotEqual(first['run_id'], second['run_id'])
            self.assertEqual(client.wait(second['invocation_id'], timeout=30), {'invocation_id': second['invocation_id'], 'run_id': second['run_id'], 'state': 'succeeded', 'output': ['one', 'two']})
        finally:
            if os.name == 'nt':
                if restarted.poll() is None:
                    try:
                        client.stop(timeout=stop_timeout)
                    except Exception:
                        restarted.terminate()
                        raise
            else:
                restarted.send_signal(signal.SIGTERM)
            self.assertEqual(restarted.wait(wait_timeout), 0)


if __name__ == '__main__':
    unittest.main()
