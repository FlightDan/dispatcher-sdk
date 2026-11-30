"""Two live host processes must not concurrently own the same Agent state."""
import multiprocessing
import os
from pathlib import Path
import queue
import socket
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.host import AgentClient, AgentServer


def _spec():
    return ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}}},
        defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})


class _Adapter:
    def __init__(self, label, entries, release):
        self.label, self.entries, self.release = label, entries, release

    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        session = request.session_id or 'synthetic:' + request.invocation_id
        context.bind_session(session)
        context.charge_turn()
        self.entries.put((self.label, request.invocation_id, session))
        if request.input == 'hold' and not self.release.wait(30):
            raise TimeoutError('synthetic fixture release missing')
        return RuntimeResult({'input': request.input}, session)


def _serve(state, label, entries, release, outcomes):
    try:
        server = AgentServer(_spec(), state_dir=state, adapter=_Adapter(label, entries, release))
        outcomes.put((label, 'constructed'))
        server.serve_forever()
        outcomes.put((label, 'closed'))
    except BaseException as error:
        outcomes.put((label, 'error', type(error).__name__, str(error)))


def _compete(state, entries, release, outcomes):
    from dispatcher_sdk.agents import application
    def forbidden(*args, **kwargs):
        raise AssertionError('competing host reached Agent store or SDK open')
    try:
        with patch.object(application, 'AgentStore', side_effect=forbidden), \
             patch.object(application.Orchestrator, 'open_sqlite', side_effect=forbidden):
            server = AgentServer(_spec(), state_dir=state, adapter=_Adapter('rejected', entries, release))
        server.app.close()
        outcomes.put(('compete', 'unexpected_success'))
    except BaseException as error:
        outcomes.put(('compete', type(error).__name__, str(error)))


@unittest.skipIf(os.name == 'nt', 'Agent host locking is unavailable on Windows')
class AgentHostCompetitionTests(unittest.TestCase):
    def test_live_host_excludes_competitor_and_clean_reopen_preserves_replay(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as error:
            self.skipTest('loopback unavailable: ' + str(error))
        ctx = multiprocessing.get_context('spawn')
        entries, outcomes, release = ctx.Queue(), ctx.Queue(), ctx.Event()
        with tempfile.TemporaryDirectory() as state:
            descriptor = Path(state) / 'agent-host.json'
            a = ctx.Process(target=_serve, args=(state, 'A', entries, release, outcomes))
            contender = None
            b = None
            def wait_descriptor(process, timeout=20):
                deadline = time.monotonic() + timeout
                while not descriptor.exists() and process.is_alive() and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue(process.is_alive(), 'host exited before publishing descriptor')
                self.assertTrue(descriptor.exists(), 'host descriptor deadline elapsed')
            try:
                a.start()
                wait_descriptor(a)
                self.assertEqual(outcomes.get(timeout=3), ('A', 'constructed'))
                client = AgentClient(state)
                accepted = client.submit('worker', 'hold', request_id='stable', session_key='S')
                entry = entries.get(timeout=30)
                self.assertEqual(entry[0:2], ('A', accepted['invocation_id']))
                before = client.status(invocation_id=accepted['invocation_id'])
                self.assertEqual(before['session_id'], entry[2])
                descriptor_before = descriptor.read_bytes()
                contender = ctx.Process(target=_compete, args=(state, entries, release, outcomes))
                contender.start()
                contender.join(15)
                self.assertFalse(contender.is_alive(), 'competing host did not return')
                self.assertEqual(contender.exitcode, 0)
                self.assertEqual(outcomes.get(timeout=3), ('compete', 'RuntimeError',
                    'another agent host owns this state directory'))
                self.assertEqual(descriptor.read_bytes(), descriptor_before)
                during = client.status(invocation_id=accepted['invocation_id'])
                self.assertEqual((during['invocation_id'], during['run_id'], during['session_id']),
                                 (before['invocation_id'], before['run_id'], before['session_id']))
                self.assertEqual(client.submit('worker', 'hold', request_id='stable', session_key='S'), accepted)
                release.set()
                self.assertEqual(client.wait(accepted['invocation_id'], timeout=30),
                                 {'invocation_id': accepted['invocation_id'], 'run_id': accepted['run_id'], 'state': 'succeeded', 'output': {'input': 'hold'}})
                completed = client.status(invocation_id=accepted['invocation_id'])
                client.stop(mode='drain', timeout=10)
                a.join(20)
                self.assertFalse(a.is_alive(), 'original host failed to close')
                self.assertEqual(a.exitcode, 0)
                self.assertEqual(outcomes.get(timeout=3), ('A', 'closed'))
                self.assertFalse(descriptor.exists())
                b = ctx.Process(target=_serve, args=(state, 'B', entries, release, outcomes))
                b.start()
                wait_descriptor(b)
                self.assertEqual(outcomes.get(timeout=3), ('B', 'constructed'))
                reopened = AgentClient(state)
                self.assertEqual(reopened.submit('worker', 'hold', request_id='stable', session_key='S'), accepted)
                after = reopened.status(invocation_id=accepted['invocation_id'])
                self.assertEqual((after['invocation_id'], after['run_id'], after['session_id'], after['state']),
                                 (completed['invocation_id'], completed['run_id'], completed['session_id'], 'succeeded'))
                self.assertEqual(reopened.wait(accepted['invocation_id'], timeout=10),
                                 {'invocation_id': accepted['invocation_id'], 'run_id': accepted['run_id'],
                                  'state': 'succeeded', 'output': {'input': 'hold'}})
                with self.assertRaises(queue.Empty):
                    entries.get(timeout=.3)
                reopened.stop(mode='drain', timeout=10)
                b.join(20)
                self.assertFalse(b.is_alive())
                self.assertEqual(b.exitcode, 0)
                self.assertEqual(outcomes.get(timeout=3), ('B', 'closed'))
            finally:
                release.set()
                for process in (contender, a, b):
                    if process is not None and process.is_alive():
                        process.terminate()
                        process.join(5)
                entries.close()
                outcomes.close()


if __name__ == '__main__':
    unittest.main()
