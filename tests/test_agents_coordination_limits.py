"""Real AgentApp/SDK coordination with synthetic adapters and loopback tools."""
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.execution_kernel import ExecutionNotFoundError


def call_tool(context, name, **arguments):
    request = Request(
        context.tool_endpoint + '/call',
        data=json.dumps({'name': name, 'arguments': arguments}).encode(),
        headers={
            'Authorization': 'Bearer ' + context.tool_token,
            'Content-Type': 'application/json',
            'Connection': 'close',
        },
    )
    with urlopen(request, timeout=90 if os.name == 'nt' else 35) as response:
        return json.load(response)


def body(reply):
    return json.loads(reply['content'][0]['text'])


def wait_until(predicate, timeout=None):
    if timeout is None:
        timeout = 60 if os.name == 'nt' else 20
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.05)
    raise TimeoutError('condition was not met')


class CoordinationLimitsTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

    def test_intermediate_ancestor_limits_and_forged_identity(self):
        for unit, amount in [('agent_calls', 1), ('model_turns', 1), ('call_depth', 1)]:
            with self.subTest(unit=unit), tempfile.TemporaryDirectory() as directory:
                seen, replies = [], {}
                class Adapter:
                    def execute(self, request, context):
                        seen.append(request.agent)
                        context.bind_session('synthetic:' + request.invocation_id)
                        context.charge_turn()
                        if request.agent == 'root':
                            replies['forged'] = call_tool(context, 'agent_send', agent='middle', input='x',
                                                          request_id='forged', caller='middle')
                            replies['middle'] = call_tool(context, 'agent_call', agent='middle', input='x', request_id='middle')
                        elif request.agent == 'middle':
                            replies['leaf'] = call_tool(context, 'agent_call', agent='leaf', input='x', request_id='leaf')
                        return RuntimeResult(request.agent, 'synthetic:' + request.invocation_id)
                spec = ApplicationSpec({
                    'root': {'trigger': {'mode': 'call'}},
                    'middle': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']},
                               'budget': {unit: amount}},
                    'leaf': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['middle']}},
                }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 3},
                             'budget': {'seconds': 120 if os.name == 'nt' else 45, 'agent_calls': 64, 'model_turns': 64, 'call_depth': 8}})
                with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                    root = app.root('x', request_id='root')
                    root.wait(90 if os.name == 'nt' else 35)
                    self.assertTrue(replies['forged'].get('isError'), replies['forged'])
                    self.assertIn('agent_arguments_invalid', json.dumps(replies['forged']))
                    self.assertNotIn('leaf', seen, (unit, replies, seen))
                    self.assertIn('leaf', replies)
                    if unit == 'call_depth':
                        self.assertTrue(replies['leaf'].get('isError'), replies['leaf'])
                        self.assertIn('agent_depth_exhausted', json.dumps(replies['leaf']))

    def test_dynamic_wait_cycle_is_rejected(self):
        replies = {}
        class Adapter:
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    replies['middle'] = call_tool(context, 'agent_call', agent='middle',
                                                   input=request.invocation_id, request_id='middle')
                else:
                    replies['cycle'] = call_tool(context, 'agent_wait', invocation_id=request.input)
                return RuntimeResult(request.agent, 'synthetic:' + request.invocation_id)
        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}, 'access': {'read_artifacts': ['middle']}},
            'middle': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 2},
                     'budget': {'seconds': 120 if os.name == 'nt' else 40, 'agent_calls': 64, 'model_turns': 64}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                root = None
                try:
                    root = app.root('x', request_id='root')
                    self.assertEqual(root.wait(90 if os.name == 'nt' else 30), 'root')
                    self.assertTrue(replies['cycle'].get('isError'), replies)
                    self.assertIn('agent_wait_cycle', json.dumps(replies['cycle']))
                except BaseException as error:
                    self._capture_cancellation_failure(app, root, {}, {}, error)
                    raise

    def test_cancel_parent_before_staged_descendant_dispatch(self):
        release_parent, dispatch_open, gate_seen = threading.Event(), threading.Event(), threading.Event()
        observed = {}
        class Adapter:
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    observed['parent'] = body(call_tool(context, 'agent_send', agent='parent', input='x', request_id='p'))['invocation_id']
                elif request.agent == 'parent':
                    observed['leaf'] = body(call_tool(context, 'agent_send', agent='leaf', input='x', request_id='leaf'))['invocation_id']
                    release_parent.wait(60 if os.name == 'nt' else 20)
                else:
                    observed['leaf_executed'] = True
                return RuntimeResult(request.agent, 'synthetic:' + request.invocation_id)
        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'parent': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
            'leaf': {'trigger': {'mode': 'call'}, 'access': {'send': ['parent']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 3},
                     'budget': {'seconds': 120 if os.name == 'nt' else 45, 'agent_calls': 64, 'model_turns': 64}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                original_dispatch = app.coordination.dispatch
                def gated_dispatch(row, context):
                    if row['agent'] == 'leaf' and not dispatch_open.is_set():
                        gate_seen.set()
                        return
                    return original_dispatch(row, context)
                app.coordination.dispatch = gated_dispatch
                try:
                    app.root('x', request_id='root')
                    self.assertTrue(gate_seen.wait(60 if os.name == 'nt' else 20), observed)
                    wait_until(lambda: observed.get('leaf'))
                    leaf = app.store.get(observed['leaf'])
                    self.assertEqual(leaf['state'], 'staged')
                    self.assertIsNotNone(leaf['command'])
                    execution_id = leaf['command']['execution_id']
                    with self.assertRaises(ExecutionNotFoundError):
                        app.runtime.kernel.get(execution_id)
                    app.invocation(observed['parent']).cancel()
                    wait_until(lambda: app.store.get(observed['leaf'])['cancel_requested'])
                    dispatch_open.set()
                    wait_until(lambda: app.store.get(observed['leaf'])['state'] in {'cancelled', 'recovery_required', 'failed'})
                    with self.assertRaises(ExecutionNotFoundError):
                        app.runtime.kernel.get(execution_id)
                    self.assertNotIn('leaf_executed', observed)
                finally:
                    dispatch_open.set()
                    release_parent.set()

    @staticmethod
    def _capture_cancellation_failure(app, root, observed, events, error):
        """Write only bounded identity/state facts while the original app is open."""
        try:
            data = {'time': time.time(), 'error_type': type(error).__name__,
                    'events': {name: event.is_set() for name, event in events.items()},
                    'observed_ids': {key: value for key, value in observed.items()
                                     if key in ('parent', 'running', 'queued', 'sibling') and type(value) is str},
                    'queued_executed': bool(observed.get('queued_executed')), 'rows': []}
            def capture(label, function):
                try:
                    return function()
                except Exception as exc:
                    return {'error_type': type(exc).__name__, 'scope': label}
            root_row = capture('root_lookup', lambda: app.store.by_request('root')) if root is None else None
            run_id = root.run.run_id if root is not None else (root_row.get('run_id') if isinstance(root_row, dict) else None)
            if run_id:
                data['run_id'] = run_id
                rows = capture('run_rows', lambda: app.store.run_rows(run_id))
                if isinstance(rows, list):
                    for row in rows:
                        entry = {key: row.get(key) for key in ('invocation_id', 'root_invocation_id',
                            'parent_invocation_id', 'run_id', 'agent', 'state', 'cancel_requested',
                            'created', 'deadline', 'depth')}
                        entry['budget'] = row['config']['budget']
                        command = row.get('command') or {}
                        execution_id = command.get('execution_id')
                        entry['command_execution_id'] = execution_id
                        if execution_id:
                            def execution():
                                snap = app.runtime.kernel.get(execution_id)
                                return {key: getattr(snap, key) for key in
                                    ('execution_id', 'state', 'attempt', 'fence', 'revision', 'recovery_effect_id')}
                            entry['execution'] = capture('execution', execution)
                        def effect():
                            record = app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
                            return {key: getattr(record, key) for key in ('effect_id', 'execution_id',
                                'lease_id', 'attempt', 'fence', 'state', 'recovery_id', 'recovery_decision',
                                'indeterminate_at', 'resolved_at')}
                        entry['effect'] = capture('effect', effect)
                        entry['budget_scopes'] = {unit: capture('budget', lambda unit=unit: app.budget.inspect(
                            run_id, 'invocation:' + row['invocation_id'], unit)) for unit in ('agent_calls', 'model_turns')}
                        data['rows'].append(entry)
                else:
                    data['rows_error'] = rows
                data['run_budget'] = {unit: capture('budget', lambda unit=unit: app.budget.inspect(
                    run_id, 'agents', unit)) for unit in ('agent_calls', 'model_turns')}
                controller = capture('controller', lambda: app.store.controller(run_id))
                if isinstance(controller, dict) and 'command' in controller:
                    command = controller['command'] or {}
                    execution_id = command.get('execution_id')
                    data['controller'] = {'state': controller['state'], 'execution_id': execution_id}
                    if execution_id:
                        def controller_execution():
                            snap = app.runtime.kernel.get(execution_id)
                            return {key: getattr(snap, key) for key in ('execution_id', 'state', 'attempt', 'fence', 'revision')}
                        data['controller']['execution'] = capture('controller_execution', controller_execution)
                else:
                    data['controller'] = controller
            if app.admission._condition.acquire(blocking=False):
                try:
                    data['admission'] = {identity: {'role': entry.role, 'state': entry.state,
                        'session': entry.session, 'memory': entry.memory}
                        for identity, entry in app.admission._entries.items()}
                finally:
                    app.admission._condition.release()
            else:
                data['admission'] = {'status': 'lock_busy'}
            if app._lock.acquire(blocking=False):
                try:
                    data['waiting'] = dict(app._waiting)
                finally:
                    app._lock.release()
            else:
                data['waiting'] = {'status': 'lock_busy'}
            with tempfile.NamedTemporaryFile(mode='w', prefix='agent-cancel-diagnostic-', suffix='.json',
                                             dir=tempfile.gettempdir(), delete=False, encoding='utf-8') as output:
                json.dump(data, output, ensure_ascii=True, allow_nan=False)
                path = output.name
            if hasattr(error, 'add_note'):
                error.add_note('Agent cancellation diagnostic: ' + path)
        except BaseException:
            # Failure reporting must never replace the original exception.
            pass

    def test_cancel_parent_cancels_running_and_queued_descendants_not_sibling(self):
        parent_ready, running_ready, sibling_ready = threading.Event(), threading.Event(), threading.Event()
        release = threading.Event()
        observed = {}
        class Adapter:
            def execute(self, request, context):
                context.bind_session('synthetic:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    observed['parent'] = body(call_tool(context, 'agent_send', agent='parent', input='x', request_id='p'))['invocation_id']
                    observed['sibling'] = body(call_tool(context, 'agent_send', agent='sibling', input='x', request_id='s'))['invocation_id']
                elif request.agent == 'parent':
                    observed['running'] = body(call_tool(context, 'agent_send', agent='leaf', input='running', request_id='running'))['invocation_id']
                    # Establish all three occupied slots before submitting the
                    # queued leaf; admission does not promise FIFO ordering.
                    if not running_ready.wait(90 if os.name == 'nt' else 45) or not sibling_ready.wait(90 if os.name == 'nt' else 45):
                        raise TimeoutError('running leaf and sibling did not enter')
                    observed['queued'] = body(call_tool(context, 'agent_send', agent='leaf', input='queued', request_id='queued'))['invocation_id']
                    parent_ready.set()
                    release.wait(120 if os.name == 'nt' else 60)
                elif request.agent == 'sibling':
                    sibling_ready.set()
                    release.wait(120 if os.name == 'nt' else 60)
                elif request.input == 'running':
                    running_ready.set()
                    release.wait(120 if os.name == 'nt' else 60)
                else:
                    observed['queued_executed'] = True
                return RuntimeResult(request.agent, 'synthetic:' + request.invocation_id)
        spec = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'parent': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
            'sibling': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
            'leaf': {'trigger': {'mode': 'call'}, 'access': {'send': ['parent']}},
        }, defaults={'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 3},
                     'budget': {'seconds': 180 if os.name == 'nt' else 100, 'agent_calls': 64, 'model_turns': 64}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                root = None
                try:
                    root = app.root('x', request_id='root')
                    self.assertTrue(parent_ready.wait(90 if os.name == 'nt' else 45), observed)
                    self.assertTrue(sibling_ready.wait(90 if os.name == 'nt' else 45), observed)
                    self.assertTrue(running_ready.wait(90 if os.name == 'nt' else 45), observed)
                    def queued_is_pending():
                        with app.admission._condition:
                            entry = app.admission._entries.get(observed['queued'])
                            return entry is not None and entry.state == 'pending'
                    wait_until(queued_is_pending)
                    self.assertNotIn('queued_executed', observed)
                    app.invocation(observed['parent']).cancel()
                    wait_until(lambda: app.store.get(observed['running'])['cancel_requested'])
                    wait_until(lambda: app.store.get(observed['queued'])['cancel_requested'])
                    self.assertFalse(app.store.get(observed['sibling'])['cancel_requested'])
                    self.assertNotIn('queued_executed', observed)
                    release.set()
                    sibling = app.invocation(observed['sibling'])
                    self.assertEqual(sibling.wait(60 if os.name == 'nt' else 20), 'sibling')
                    self.assertNotEqual(app.store.get(observed['running'])['state'], 'succeeded')
                    self.assertNotEqual(app.store.get(observed['queued'])['state'], 'succeeded')
                except BaseException as exc:
                    self._capture_cancellation_failure(app, root, observed, {
                        'parent_ready': parent_ready, 'running_ready': running_ready,
                        'sibling_ready': sibling_ready, 'release': release}, exc)
                    raise
                finally:
                    release.set()



if __name__ == '__main__':
    unittest.main()
