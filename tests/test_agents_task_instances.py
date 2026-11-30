"""Actual SDK integration with synthetic sessions; no native acceptance claim."""
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.opencode import OpenCodeUnknownResultError
from dispatcher_sdk.agents.store import AgentConflictError


class HistoryAdapter:
    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.requests = []
        self.identities = {}

    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        self.requests.append(request)
        context.charge_turn()
        session = request.session_id or 'synthetic:' + request.invocation_id
        context.bind_session(session)
        req = Request(context.tool_endpoint + '/call',
            data=json.dumps({'name': 'agent_context', 'arguments': {}}).encode(),
            headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
        with urlopen(req, timeout=15) as response:
            identity = json.load(response)
        if identity.get('isError'):
            raise AssertionError(identity)
        self.identities[request.invocation_id] = json.loads(identity['content'][0]['text'])
        if request.input.get('hold'):
            self.entered.set()
            if not self.release.wait(45):
                raise TimeoutError('test release missing')
        if request.input.get('unknown'):
            raise OpenCodeUnknownResultError('synthetic unknown after session binding')
        path = request.workspace / 'history.json'
        history = json.loads(path.read_text()) if path.exists() else []
        history.append(request.input['value'])
        path.write_text(json.dumps(history))
        return RuntimeResult(history, session)


def spec(**overrides):
    config = {'instance': {'mode': 'fixed'}, 'session': {'mode': 'keyed', 'key': 'thread'}}
    config.update(overrides)
    return ApplicationSpec({'worker': config}, defaults={'runtime': {'model': 'synthetic/model'},
        'budget': {'seconds': 120, 'agent_calls': 10, 'model_turns': 10}})


class TaskInstanceIntegrationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(str(exc))

    def test_explicit_cross_epoch_handoff_keeps_session_and_applies_current_budget(self):
        class ReviewAdapter(HistoryAdapter):
            def execute(self, request, context):
                if request.agent == 'reviewer':
                    context.charge_turn()
                    return RuntimeResult({'reviewed': request.input['revision']}, None)
                return super().execute(request, context)

        adapter = ReviewAdapter()
        revised = ApplicationSpec({'worker': {'instance': {'mode': 'fixed'},
            'session': {'mode': 'keyed', 'key': 'thread'}, 'tools': {'mcp': ['fresh']}},
            'reviewer': {'inputs': {'revision': {'ref': 'worker.output'}}}},
            defaults={'runtime': {'model': 'synthetic/model'},
                      'budget': {'seconds': 119, 'agent_calls': None, 'model_turns': None}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
                source = app.worker({'thread': 'A', 'value': 'first'}, request_id='first')
                self.assertEqual(source.run.wait(), ['first'])
                old_request = adapter.requests[-1]
                session = source.snapshot['session_id']
            with AgentApp(revised, state_dir=directory, adapter=adapter) as app:
                updated = app.worker({'thread': 'A', 'value': 'second'}, request_id='second',
                                     resume_from=source.invocation_id)
                self.assertEqual(updated.run.wait(), ['first', 'second'])
                reviewer, = app.list_invocations(agent='reviewer', run_id=updated.run.run_id)['invocations']
                self.assertEqual(app.invocation(reviewer['invocation_id']).wait(),
                                 {'reviewed': ['first', 'second']})
                new_request = adapter.requests[-1]
                self.assertEqual((new_request.state_dir, new_request.workspace, new_request.session_id),
                                 (old_request.state_dir, old_request.workspace, session))
                self.assertEqual(new_request.config['budget']['seconds'], 119)
                self.assertEqual(new_request.config['tools']['mcp'], ['fresh'])
                for unit in ('agent_calls', 'model_turns'):
                    self.assertIsNone(updated.run.usage[unit]['allowance'])
                    self.assertEqual(updated.run.usage[unit]['spent'], 2)
                self.assertEqual(app.worker({'thread': 'A', 'value': 'second'}, request_id='second',
                                            resume_from=source.invocation_id).invocation_id, updated.invocation_id)
                with self.assertRaises(AgentConflictError):
                    app.worker({'thread': 'A', 'value': 'second'}, request_id='second')
                followup = app.worker({'thread': 'A', 'value': 'third'})
                self.assertEqual(followup.run.wait(), ['first', 'second', 'third'])
                self.assertEqual(adapter.requests[-1].session_id, session)

    def test_fixed_instance_fifo_workspace_writer_and_keyed_sessions_across_runs(self):
        adapter = HistoryAdapter()
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
                first = app.worker({'thread': 'A', 'value': 'one', 'hold': True}, request_id='one')
                try:
                    self.assertTrue(adapter.entered.wait(30))
                    second = app.worker({'thread': 'B', 'value': 'two'}, request_id='two')
                    third = app.worker({'thread': 'A', 'value': 'three'}, request_id='three')
                    self.assertEqual(len(adapter.requests), 1)
                    self.assertEqual(second.snapshot['state'], 'accepted')
                    deadline = third.snapshot['deadline']
                finally:
                    adapter.release.set()
                self.assertEqual(first.run.wait(30), ['one'])
                self.assertEqual(second.run.wait(30), ['one', 'two'])
                self.assertEqual(third.run.wait(30), ['one', 'two', 'three'])
                rows = [app.store.get(i.invocation_id) for i in (first, second, third)]
                self.assertEqual(len({r['run_id'] for r in rows}), 3)
                self.assertEqual(len({r['task']['instance_id'] for r in rows}), 1)
                for item, row in zip((first, second, third), rows):
                    self.assertEqual(item.snapshot['instance'], row['task'])
                    identity = adapter.identities[item.invocation_id]
                    self.assertEqual(identity['instance_id'], row['task']['instance_id'])
                    self.assertEqual(identity['session_scope_id'], row['task']['session_scope_id'])
                self.assertEqual(rows[0]['session_id'], rows[2]['session_id'])
                self.assertNotEqual(rows[0]['session_id'], rows[1]['session_id'])
                self.assertEqual(third.snapshot['deadline'], deadline)
                self.assertEqual(len({r.workspace for r in adapter.requests}), 1)
                self.assertEqual(adapter.requests[0].state_dir, adapter.requests[2].state_dir)
                self.assertNotEqual(adapter.requests[0].state_dir, adapter.requests[1].state_dir)
                for item in (first, second, third):
                    self.assertEqual(item.run.usage['agent_calls']['spent'], 1)
                    self.assertEqual(item.run.usage['model_turns']['spent'], 1)
                original = rows[2]
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as reopened:
                same = reopened.worker({'thread': 'A', 'value': 'three'}, request_id='three')
                self.assertEqual(same.invocation_id, original['invocation_id'])
                with self.assertRaises(AgentConflictError):
                    reopened.worker({'thread': 'A', 'value': 'three'}, request_id='three', session_key='B')
                fourth = reopened.worker({'thread': 'A', 'value': 'four'}, request_id='four')
                self.assertEqual(fourth.run.wait(30), ['one', 'two', 'three', 'four'])
                self.assertEqual(fourth.snapshot['session_id'], original['session_id'])
                self.assertEqual(reopened.store.get(fourth.invocation_id)['task']['instance_id'], original['task']['instance_id'])

    def test_keyed_instances_parallel_and_new_sessions_do_not_resume(self):
        adapter = HistoryAdapter()
        config = spec(instance={'mode': 'keyed', 'key': 'instance'}, session={'mode': 'new'})
        with tempfile.TemporaryDirectory() as directory, AgentApp(config, state_dir=directory, adapter=adapter) as app:
            first = app.worker({'instance': 'X', 'value': 'one', 'hold': True}, request_id='one')
            try:
                self.assertTrue(adapter.entered.wait(30))
                other = app.worker({'instance': 'Y', 'value': 'other'}, request_id='other')
                self.assertEqual(other.run.wait(30), ['other'])
                second = app.worker({'instance': 'X', 'value': 'two'}, request_id='two')
                self.assertEqual(len(adapter.requests), 2)
            finally:
                adapter.release.set()
            self.assertEqual(first.run.wait(30), ['one'])
            self.assertEqual(second.run.wait(30), ['one', 'two'])
            self.assertNotEqual(first.snapshot['session_id'], second.snapshot['session_id'])
            self.assertIsNone(adapter.requests[-1].session_id)

    def test_unknown_instance_blocks_successor_after_reopen(self):
        adapter = HistoryAdapter()
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
                first = app.worker({'thread': 'A', 'value': 'one', 'unknown': True}, request_id='one')
                with self.assertRaises(AgentExecutionError):
                    first.run.wait(30)
                second = app.worker({'thread': 'A', 'value': 'two'}, request_id='two')
                frozen = second.snapshot
                self.assertEqual(len(adapter.requests), 1)
                self.assertTrue(app.store.get(second.invocation_id)['task']['quarantined'])
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as reopened:
                same = reopened.worker({'thread': 'A', 'value': 'two'}, request_id='two')
                self.assertEqual(same.invocation_id, second.invocation_id)
                self.assertEqual(same.snapshot['deadline'], frozen['deadline'])
                self.assertEqual(len(adapter.requests), 1)
                self.assertTrue(reopened.store.get(same.invocation_id)['task']['quarantined'])

    def test_fixed_recursive_wait_refuses_before_admission_then_send_can_finish(self):
        observations = {}
        class Adapter:
            def capabilities(self):
                return {'resume': True}
            def execute(self, request, context):
                context.charge_turn()
                session = request.session_id or 'synthetic:' + request.invocation_id
                context.bind_session(session)
                if request.input == 'root':
                    def tool(name, arguments):
                        req = Request(context.tool_endpoint + '/call', data=json.dumps({'name': name, 'arguments': arguments}).encode(),
                            headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
                        with urlopen(req, timeout=30) as response:
                            return json.load(response)
                    observations['call'] = tool('agent_call', {'agent': 'worker', 'input': 'child', 'request_id': 'forbidden'})
                    observations['send'] = tool('agent_send', {'agent': 'worker', 'input': 'child', 'request_id': 'allowed'})
                    target = observations['send']['content'][0]['text']
                    observations['wait'] = tool('agent_wait', {'invocation_id': json.loads(target)['invocation_id']})
                return RuntimeResult(request.input, session)
        config = ApplicationSpec({'worker': {'instance': {'mode': 'fixed'},
            'access': {'invoke': ['worker'], 'send': ['worker']}}},
            defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 120}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
            root = app.worker('root', request_id='root')
            self.assertEqual(root.run.wait(40), 'root')
            rows = app.store.run_rows(root.run.run_id)
            self.assertEqual(len(rows), 2)
            self.assertEqual({r['state'] for r in rows}, {'succeeded'})
            self.assertEqual(len({r['task']['instance_id'] for r in rows}), 1)
            codes = {d.get('code') for d in root.snapshot['diagnostics']}
            self.assertIn('agent_wait_cycle', codes)
            self.assertTrue(observations['call']['isError'])
            self.assertTrue(observations['wait']['isError'])
            caller = app.store.get(root.invocation_id)
            with self.assertRaises(KeyError):
                app.runtime.kernel.get_effect('call-admit:' + caller['invocation_id'] + ':forbidden')
            self.assertEqual(root.run.usage['agent_calls']['spent'], 2)

    def test_replay_of_completed_target_ignores_current_instance_waiter(self):
        observed = {}
        class Adapter:
            def capabilities(self):
                return {'resume': True}
            def execute(self, request, context):
                context.charge_turn()
                session = request.session_id or 'synthetic:' + request.invocation_id
                context.bind_session(session)
                def tool(name, arguments):
                    req = Request(context.tool_endpoint + '/call', data=json.dumps({'name': name, 'arguments': arguments}).encode(),
                        headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
                    with urlopen(req, timeout=30) as response:
                        result = json.load(response)
                    if result.get('isError'):
                        raise AssertionError(result)
                    return json.loads(result['content'][0]['text'])
                if request.agent == 'parent':
                    arguments = {'agent': 'worker', 'input': 'first', 'request_id': 'original'}
                    observed['first'] = tool('agent_call', arguments)
                    other = tool('agent_send', {'agent': 'worker',
                        'input': {'wait_for': request.invocation_id}, 'request_id': 'second'})
                    observed['second'] = other
                    end = time.monotonic() + 25
                    while time.monotonic() < end:
                        with app._lock:
                            waiting = app._waiting.get(other['invocation_id']) == request.invocation_id
                        if waiting:
                            observed['second_waiting'] = True
                            break
                        time.sleep(.02)
                    else:
                        raise TimeoutError('second instance owner did not wait for original caller')
                    observed['replay'] = tool('agent_call', arguments)
                elif isinstance(request.input, dict):
                    tool('agent_wait', {'invocation_id': request.input['wait_for']})
                return RuntimeResult('DONE', session)
        config = ApplicationSpec({
            'parent': {'access': {'read_artifacts': ['worker']}},
            'worker': {'instance': {'mode': 'fixed'}, 'access': {'invoke': ['parent'], 'send': ['parent']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 120}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
            root = app.parent('root', request_id='replay-parent')
            try:
                self.assertEqual(root.run.wait(55), 'DONE')
            except Exception as error:
                try:
                    facts = {'observed': observed, 'time': time.time(), 'rows': []}
                    for row in app.store.run_rows(root.run.run_id):
                        item = {key: row[key] for key in ('invocation_id', 'agent', 'state',
                            'cancel_requested', 'deadline', 'command', 'result')}
                        item['task'] = row.get('task')
                        item['diagnostics'] = app.store.diagnostics(row['invocation_id'])
                        if row['command'] is not None:
                            item['execution'] = app.runtime.kernel.get(row['command']['execution_id']).to_dict()
                        facts['rows'].append(item)
                    with app._lock:
                        facts['waiting'] = dict(app._waiting)
                    facts['usage'] = root.run.usage
                    fd, path = tempfile.mkstemp(prefix='agent-task-replay-failure-', suffix='.json')
                    with os.fdopen(fd, 'w') as stream:
                        json.dump(facts, stream, default=str)
                    error.add_note('Failure-only synthetic fixture evidence: ' + path)
                except Exception as diagnostic_error:
                    error.add_note('Failure evidence error: ' + type(diagnostic_error).__name__)
                raise
            self.assertEqual(observed['first'], observed['replay'])
            self.assertEqual(len(app.store.run_rows(root.run.run_id)), 3)
            self.assertEqual(root.run.usage['agent_calls']['spent'], 3)


if __name__ == '__main__':
    unittest.main()
