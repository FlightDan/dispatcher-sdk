"""Synthetic adapter crash across the SDK finish receipt / plan-close boundary.

This is local AgentApp plumbing coverage, not a model or provider acceptance test.
"""
import contextlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import traceback
import unittest
from urllib.request import Request, urlopen

import dispatcher_sdk
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.files import FileTools
from tests._acceptance_evidence import retained_directory


def spec():
    return ApplicationSpec({'writer': {
        'runtime': {'model': 'test/model'},
        'files': {'write': ['result.txt']},
        'output': {'required': ['answer'], 'declared': {'answer': {'type': 'file'}}},
    }})


class SyntheticAdapter:
    def execute(self, request, context):
        with open(os.environ['SDK_CONSUMPTION_INVOCATIONS'], 'a', encoding='utf-8') as stream:
            stream.write(json.dumps({'invocation_id': request.invocation_id, 'input': request.input}) + '\n')
            stream.flush()
            os.fsync(stream.fileno())
        context.bind_session('local:' + request.invocation_id)
        context.charge_turn()
        def tool(name, arguments):
            body = json.dumps({'name': name, 'arguments': arguments}).encode()
            req = Request(context.tool_endpoint + '/call', data=body,
                headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
            with urlopen(req, timeout=5) as response:
                value = json.load(response)
            if value.get('isError'):
                raise RuntimeError(f'{name} failed: {value}')
        tool('file_write', {'path': 'result.txt', 'content': request.input})
        tool('artifact_publish', {'name': 'answer', 'value': 'result.txt'})
        return RuntimeResult(request.input, 'local:' + request.invocation_id, {'synthetic': True})


def child(mode, root):
    (root / f'{mode}-import.json').write_text(json.dumps({'dispatcher_sdk': dispatcher_sdk.__file__,
        'application': sys.modules[AgentApp.__module__].__file__, 'python': sys.executable}), encoding='utf-8')
    with AgentApp(spec(), state_dir=root / 'state', adapter=SyntheticAdapter()) as app:
        if mode == 'crash':
            from dispatcher_sdk.execution_kernel import completion_clock, _process_runtime
            capture = completion_clock._capture_completion_observation
            def observe_capture_failure(context, *args, **kwargs):
                try:
                    return capture(context, *args, **kwargs)
                except Exception as error:
                    kernel = context._kernel
                    diagnostic = {'error': f'{type(error).__name__}: {error}',
                                  'thread': threading.current_thread().name,
                                  'stack': traceback.format_exc(), 'owners': None, 'sampling_rows': None}
                    if kernel._lock.acquire(blocking=False):
                        try:
                            diagnostic['owners'] = [{'token': token, 'execution_id': owner.execution_id,
                                'pending': owner._pending is not None,
                                'captured': owner._pending is not None and owner._pending[1] is not None,
                                'serialized_mode': owner._serialized_mode,
                                'sample_started': owner._serialized_sample_started}
                                for token, owner in kernel._budget_sample_owners.items()]
                        finally:
                            kernel._lock.release()
                    try:
                        with contextlib.closing(sqlite3.connect(Path(kernel.db_path).as_uri() + '?mode=ro', uri=True, timeout=.05)) as db, db:
                            diagnostic['sampling_rows'] = db.execute(
                                'SELECT token,execution_id,reason FROM kernel_budget_samples').fetchall()
                    except Exception as inspect_error:
                        diagnostic['inspection_error'] = type(inspect_error).__name__
                    with open(root / 'completion-capture-failures.jsonl', 'a', encoding='utf-8') as stream:
                        stream.write(json.dumps(diagnostic) + '\n')
                    raise
            completion_clock._capture_completion_observation = observe_capture_failure
            _process_runtime._capture_completion_observation = observe_capture_failure
            original = app.orchestrator.apply_operations
            def crash_after_finish(run_id, *, command_id, expected_revision, operations):
                result = original(run_id, command_id=command_id, expected_revision=expected_revision, operations=operations)
                if command_id.startswith('finish:'):
                    invocation_id = command_id[len('finish:'):]
                    receipt = app.orchestrator.get_command_receipt(run_id, command_id)
                    row = app.store.get(invocation_id)
                    plan = app.store.plan(run_id)
                    evidence = {'run_id': run_id, 'invocation_id': invocation_id,
                        'receipt': receipt, 'plan_closed': plan['closed'], 'plan_document': plan['document'],
                        'deadline': row['deadline'], 'result': row['result'],
                        'budget': {name: app.budget.inspect(run_id, 'agents', name)
                                   for name in ('agent_calls', 'model_turns')},
                        'artifacts': app.store.artifacts(invocation_id)}
                    with open(root / 'committed-boundary.json', 'w', encoding='utf-8') as stream:
                        json.dump(evidence, stream)
                        stream.flush()
                        os.fsync(stream.fileno())
                    os._exit(73)
                return result
            app.orchestrator.apply_operations = crash_after_finish
            first = app.writer('first value', request_id='stable-one')
            first.wait(15)
            first.run.wait(15)
            os._exit(74)
        first = app.writer('first value', request_id='stable-one')
        value = first.wait(15)
        run_value = first.run.wait(15)
        output = {'value': value, 'run_value': run_value, 'artifacts': first.artifacts,
                  'run_id': first.run.run_id, 'invocation_id': first.invocation_id,
                  'run_state': first.run.snapshot['state'],
                  'plan_closed': app.store.plan(first.run.run_id)['closed'],
                  'plan_document': app.store.plan(first.run.run_id)['document'],
                  'receipt': app.orchestrator.get_command_receipt(first.run.run_id, 'finish:' + first.invocation_id),
                  'deadline': app.store.get(first.invocation_id)['deadline'],
                  'budget': {name: app.budget.inspect(first.run.run_id, 'agents', name)
                             for name in ('agent_calls', 'model_turns')},
                  'result': app.store.get(first.invocation_id)['result']}
        second = app.writer('second value', request_id='stable-two')
        output.update(next_value=second.wait(15), next_run_id=second.run.run_id,
                      next_invocation_id=second.invocation_id, next_artifacts=second.artifacts)
        (root / 'recovery.json').write_text(json.dumps(output), encoding='utf-8')


def run_child(mode, root, env):
    command = [sys.executable, '-m', 'tests.test_agents_consumption_crash', mode, str(root)]
    try:
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=45)
    except subprocess.TimeoutExpired as error:
        def text_output(value):
            return value.decode('utf-8', 'replace') if isinstance(value, bytes) else value
        (root / f'{mode}-process.json').write_text(json.dumps({'returncode': None, 'timeout': True,
            'stdout': text_output(error.stdout), 'stderr': text_output(error.stderr)}), encoding='utf-8')
        raise
    (root / f'{mode}-process.json').write_text(json.dumps({'returncode': result.returncode,
        'stdout': result.stdout, 'stderr': result.stderr}), encoding='utf-8')
    return result


class AgentConsumptionCrashTests(unittest.TestCase):
    def test_finish_receipt_replay_after_process_crash(self):
        if not FileTools._supported():
            self.skipTest("Linux openat2 required")
        root = retained_directory('sdk-agent-consumption-crash-')
        print(f'agent_consumption_crash_evidence={root}', flush=True)
        env = dict(os.environ, SDK_CONSUMPTION_INVOCATIONS=str(root / 'invocations.jsonl'))
        first = run_child('crash', root, env)
        self.assertEqual(first.returncode, 73, (first.stdout, first.stderr))
        before = json.loads((root / 'committed-boundary.json').read_text())
        self.assertEqual(before['receipt']['state'], 'succeeded')
        self.assertFalse(before['plan_closed'])
        self.assertEqual(before['artifacts'], {'answer': 'first value'})
        self.assertEqual(before['result']['value']['output'], 'first value')
        calls = [json.loads(line) for line in (root / 'invocations.jsonl').read_text().splitlines()]
        self.assertEqual(calls, [{'invocation_id': before['invocation_id'], 'input': 'first value'}])
        second = run_child('recover', root, env)
        self.assertEqual(second.returncode, 0, (second.stdout, second.stderr))
        after = json.loads((root / 'recovery.json').read_text())
        self.assertEqual(after['run_id'], before['run_id'])
        self.assertEqual(after['invocation_id'], before['invocation_id'])
        self.assertEqual(after['result'], before['result'])
        self.assertEqual(after['receipt'], before['receipt'])
        self.assertEqual(after['plan_document'], before['plan_document'])
        self.assertEqual(after['deadline'], before['deadline'])
        self.assertEqual(after['budget'], before['budget'])
        self.assertEqual(after['artifacts'], before['artifacts'])
        self.assertEqual((after['value'], after['run_value'], after['run_state'], after['plan_closed']),
                         ('first value', 'first value', 'succeeded', True))
        self.assertEqual(after['next_value'], 'second value')
        self.assertEqual(after['next_artifacts'], {'answer': 'second value'})
        self.assertNotEqual(after['next_run_id'], before['run_id'])
        calls = [json.loads(line) for line in (root / 'invocations.jsonl').read_text().splitlines()]
        self.assertEqual(calls, [{'invocation_id': before['invocation_id'], 'input': 'first value'},
                                 {'invocation_id': after['next_invocation_id'], 'input': 'second value'}])


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] in ('crash', 'recover'):
        child(sys.argv[1], Path(sys.argv[2]))
    else:
        unittest.main()
