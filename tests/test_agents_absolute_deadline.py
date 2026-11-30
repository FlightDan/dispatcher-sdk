"""Frozen Agent deadlines through real SDK entry, children and stable replay."""
import socket
from pathlib import Path
import tempfile
import time
import unittest
from dataclasses import replace

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration
from tests.test_agents_coordination_limits import body, call_tool


class AgentAbsoluteDeadlineTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(str(exc))

    def _delay_staging(self, app):
        command = app.runtime.command

        def delayed(*args, **kwargs):
            # The caller already captured its relative timeout. Real entry
            # happens later; it must still obey the original absolute cutoff.
            time.sleep(.05)
            return command(*args, **kwargs)

        app.runtime.command = delayed

    def _assert_limits(self, app, row):
        command = row['command']
        self.assertEqual(command['deadline_at'], row['deadline'])
        limits = app.runtime.kernel.get_execution_limits(command['execution_id'])
        self.assertIsNotNone(limits)
        cutoffs = limits['envelope']['constraints']
        self.assertLessEqual(min(item['deadline_at'] for item in cutoffs), row['deadline'])
        frozen = [item for item in cutoffs if item['origin_id'] == 'command:' + command['execution_id']]
        self.assertEqual(len(frozen), 1)
        self.assertEqual(frozen[0]['deadline_at'], row['deadline'])
        return limits

    def test_ordinary_root_and_reopen_keep_exact_deadline(self):
        entries = []

        class Adapter:
            def execute(self, request, context):
                entries.append((request.invocation_id, context.kernel_context.budget.to_dict()))
                context.charge_turn()
                return RuntimeResult('DONE', None)

        spec = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 30}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                self._delay_staging(app)
                first = app.worker('work', request_id='stable')
                self.assertEqual(first.run.wait(20), 'DONE')
                row = app.store.get(first.invocation_id)
                limits = self._assert_limits(app, row)
                self.assertEqual(len(entries), 1)
                self.assertLessEqual(entries[0][1]['effective_hard_deadline_at'], row['deadline'])
                self.assertTrue(any(item['origin_id'] == 'execution:' + row['command']['execution_id']
                                    and item['deadline_at'] > row['deadline']
                                    for item in limits['envelope']['constraints']))
                original = (row['invocation_id'], row['run_id'], row['deadline'], row['command'])
                usage = first.run.usage
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                same = app.worker('work', request_id='stable')
                self.assertEqual(same.run.wait(5), 'DONE')
                row = app.store.get(same.invocation_id)
                self.assertEqual((row['invocation_id'], row['run_id'], row['deadline'], row['command']), original)
                self._assert_limits(app, row)
                self.assertEqual(same.run.usage, usage)
                self.assertEqual(len(entries), 1)

    def test_controller_and_tighter_child_obey_frozen_cutoffs(self):
        entries, controllers, replies = {}, [], []

        class Adapter:
            def execute(self, request, context):
                entries[request.invocation_id] = context.kernel_context.budget.to_dict()
                context.charge_turn()
                if request.agent == 'root':
                    replies.append(body(call_tool(context, 'agent_call', agent='child',
                                                  input='work', request_id='child')))
                return RuntimeResult(request.agent, None)

        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'child': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']},
                      'budget': {'seconds': 20}},
        }, defaults={'runtime': {'model': 'synthetic/model'},
                     'budget': {'seconds': 45}, 'concurrency': {'application': 2}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                self._delay_staging(app)
                execute = app.coordination.execute

                def observe(run_id, context):
                    controllers.append((context.command, context.budget.to_dict()))
                    return execute(run_id, context)

                app.coordination.execute = observe
                root = app.root('work', request_id='root')
                self.assertEqual(root.run.wait(35), 'root')
                rows = app.store.run_rows(root.run.run_id)
                self.assertEqual(len(rows), 2)
                self.assertEqual(len(entries), 2)
                self.assertEqual(len(replies), 1)
                original = app.store.get(root.invocation_id)
                for row in rows:
                    self._assert_limits(app, row)
                    self.assertLessEqual(entries[row['invocation_id']]['effective_hard_deadline_at'], row['deadline'])
                    self.assertLessEqual(row['deadline'], original['deadline'])
                child = next(row for row in rows if row['agent'] == 'child')
                self.assertLess(child['deadline'], original['deadline'])
                self.assertEqual(len(controllers), 1)
                command, budget = controllers[0]
                self.assertEqual(command.deadline_at, original['deadline'])
                self.assertLessEqual(budget['effective_hard_deadline_at'], original['deadline'])
                limits = app.runtime.kernel.get_execution_limits(command.execution_id)
                self.assertLessEqual(min(item['deadline_at'] for item in limits['envelope']['constraints']),
                                     original['deadline'])

    def test_unfinished_legacy_agent_commands_refuse_before_dispatch(self):
        class Adapter:
            def execute(self, request, context):
                raise AssertionError('legacy work must not dispatch')

        for kind in ('agent', 'controller', 'closed_queued'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                spec = ApplicationSpec({'worker': {}}, defaults={
                    'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 30}})
                app = AgentApp(spec, state_dir=directory, adapter=Adapter())
                try:
                    version, sources = app._capture_version(spec)
                    app._prompt_sources = sources
                    plan = app._plan('worker', 'work')
                    if kind == 'controller':
                        plan['coordination'] = 'children-v1'
                    row = app.store.accept('legacy', 'worker', version, spec.agent('worker').to_dict(),
                                           'work', '', plan=plan)
                    command = app.runtime.command('agent_controller' if kind == 'controller' else 'agent',
                        execution_id='legacy', idempotency_key='legacy', correlation_id=row['run_id'],
                        timeout_seconds=30, payload={}).to_dict()
                    self.assertNotIn('deadline_at', command)
                    if kind != 'controller':
                        app.store.stage(row['invocation_id'], command, 0)
                        if kind == 'closed_queued':
                            from dispatcher_sdk.execution_kernel import ExecutionCommandV2
                            app.runtime.submit(ExecutionCommandV2.from_dict(command))
                            app.store.finish(row['invocation_id'], 'succeeded', {'status': 'succeeded', 'value': 'fixture'})
                            app.store.close_plan(row['run_id'])
                    else:
                        app.store.stage_controller(row['run_id'], command)
                finally:
                    app.close()
                # Close may project accepted intents. The upgrade boundary is
                # the fully closed old host, before either rejected reopen.
                from dispatcher_sdk.agents.store import AgentStore
                store = AgentStore(Path(directory) / 'control.sqlite3')
                original = store.get(row['invocation_id'])
                saved_controller = store.controller(row['run_id'])
                kernel_path = Path(directory) / 'execution.sqlite3'
                if kind == 'closed_queued':
                    from dispatcher_sdk.execution_kernel import SQLiteKernel
                    kernel = SQLiteKernel(kernel_path)
                    try:
                        frozen = kernel.get(command['execution_id'])
                        self.assertEqual(frozen.command.to_dict(), command)
                        self.assertEqual(frozen.state, 'queued')
                        self.assertIsNone(frozen.result)
                    finally:
                        kernel.close()
                kernel_bytes = kernel_path.read_bytes()
                for _ in range(2):
                    with self.assertRaises(UnsupportedAgentConfiguration):
                        AgentApp(spec, state_dir=directory, adapter=Adapter())
                if kind != 'closed_queued':
                    self.assertEqual(kernel_path.read_bytes(), kernel_bytes)
                store = AgentStore(Path(directory) / 'control.sqlite3')
                self.assertEqual(store.get(row['invocation_id']), original)
                self.assertEqual(store.controller(row['run_id']), saved_controller)

    def test_completed_legacy_command_replays_only_with_exact_sdk_completion(self):
        entries = []

        class Adapter:
            def execute(self, request, context):
                entries.append(request.invocation_id)
                context.charge_turn()
                return RuntimeResult('DONE', None)

        spec = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 30}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                factory = app.runtime.command
                app.runtime.command = lambda *a, **kw: replace(factory(*a, **kw), deadline_at=None)
                first = app.worker('work', request_id='legacy-done')
                self.assertEqual(first.run.wait(20), 'DONE')
                original = app.store.get(first.invocation_id)
                self.assertNotIn('deadline_at', original['command'])
                usage = first.run.usage
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                same = app.worker('work', request_id='legacy-done')
                self.assertEqual(same.run.wait(5), 'DONE')
                self.assertEqual(app.store.get(same.invocation_id), original)
                self.assertEqual(same.run.usage, usage)
                self.assertEqual(entries, [same.invocation_id])
