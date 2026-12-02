"""Explicit declarative rework via the real SDK and authenticated tools."""
import json
import os
from contextlib import contextmanager
import traceback
import socket
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.tools import ToolCallError
from tests.test_agents_coordination import tool
from tests._acceptance_evidence import retained_directory


def value(result):
    if result.get('isError'):
        raise AssertionError(result)
    return json.loads(result['content'][0]['text'])


class ReworkRouteTests(unittest.TestCase):
    def setUp(self):
        with socket.socket() as sock: sock.bind(('127.0.0.1', 0))

    def test_exact_member_replay_feedback_and_second_round(self):
        seen = {}
        class Adapter:
            def execute(self, request, context):
                context.bind_session('route:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    route_id = 'x' * 256
                    value(tool(context, 'agent_send', agent='coder', input='ordinary', request_id=route_id))
                    ordinary_group = value(tool(context, 'agent_group_open', request_id=route_id))['group_id']
                    value(tool(context, 'agent_group_close', group_id=ordinary_group, request_id='ordinary-close'))
                    g0 = value(tool(context, 'agent_group_open', request_id='open'))['group_id']
                    a = value(tool(context, 'agent_group_send', group_id=g0, agent='coder', input='draft-A', request_id='a'))
                    b = value(tool(context, 'agent_group_send', group_id=g0, agent='coder', input='draft-B', request_id='b'))
                    value(tool(context, 'agent_group_close', group_id=g0, request_id='close'))
                    plain = value(tool(context, 'agent_group_call', group_id=g0, agent='reviewer_plain', input='review', request_id='plain'))
                    seen['no_route'] = tool(context, 'agent_rework', group_id=g0, review_invocation_id=plain['invocation_id'],
                                            member_invocation_id=a['invocation_id'], request_id='no-route')
                    review = value(tool(context, 'agent_group_call', group_id=g0, agent='reviewer', input='review', request_id='review'))
                    args = {'group_id': g0, 'review_invocation_id': review['invocation_id'],
                            'member_invocation_id': b['invocation_id'], 'request_id': route_id}
                    seen['injected_policy_refusal'] = tool(context, 'agent_rework', **{**args, 'request_id': 'policy-refusal'})
                    seen['bad'] = tool(context, 'agent_rework', **{**args, 'member_invocation_id': review['invocation_id']})
                    seen['between_effects'] = tool(context, 'agent_rework', **args)
                    seen['first'] = value(tool(context, 'agent_rework', **args))
                    seen['replay'] = value(tool(context, 'agent_rework', **args))
                    seen['conflict'] = tool(context, 'agent_rework', **{**args, 'member_invocation_id': a['invocation_id']})
                    value(tool(context, 'agent_group_close', group_id=seen['first']['group_id'], request_id='close1'))
                    child_effect_id = 'route-child:' + request.invocation_id + ':' + route_id
                    seen['closed_members_before'] = app.store.group_get(seen['first']['group_id'])['members']
                    seen['child_effect_revision_before'] = app.runtime.kernel.get_effect(child_effect_id).revision
                    seen['closed_replay'] = value(tool(context, 'agent_rework', **args))
                    seen['closed_members_after'] = app.store.group_get(seen['first']['group_id'])['members']
                    seen['child_effect_revision_after'] = app.runtime.kernel.get_effect(child_effect_id).revision
                    seen['review1'] = value(tool(context, 'agent_group_call', group_id=seen['first']['group_id'],
                                                  agent='reviewer', input='review-again', request_id='review1'))
                    seen['other_group_conflict'] = tool(context, 'agent_rework', group_id=seen['first']['group_id'],
                        review_invocation_id=seen['review1']['invocation_id'],
                        member_invocation_id=seen['first']['invocation_id'], request_id=route_id)
                    seen.update(source=g0, review=review['invocation_id'], selected=b['invocation_id'])
                    return RuntimeResult('done', 'route:' + request.invocation_id)
                if request.agent == 'coder':
                    data = request.input if isinstance(request.input, str) else request.input['input']
                    value(tool(context, 'artifact_publish', name='answer', value=data))
                    return RuntimeResult(data, 'route:' + request.invocation_id)
                if request.agent == 'reviewer_plain':
                    return RuntimeResult('reviewed', 'route:' + request.invocation_id)
                value(tool(context, 'artifact_publish', name='feedback', value='repair-B'))
                return RuntimeResult('reviewed', 'route:' + request.invocation_id)
        config = ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}},
            'coder': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']},
                      'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
            'reviewer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']},
                         'recovery': {'rework': 'coder'},
                         'output': {'required': ['feedback'], 'declared': {'feedback': 'text'}}},
            'reviewer_plain': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']}},
        }, defaults={'runtime': {'model': 'synthetic/model'},
                     'budget': {'seconds': 180 if os.name == 'nt' else 120, 'agent_calls': 10, 'model_turns': 10}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
            admit = app.coordination.admit
            preflight = app.coordination.preflight_admit
            interrupted = [False]
            def interrupt_once(*args, **kwargs):
                if kwargs.get('namespace') == 'route' and not interrupted[0]:
                    interrupted[0] = True
                    raise ToolCallError('injected_between_effects')
                return admit(*args, **kwargs)
            def reject_future_policy(caller, name, arguments, **kwargs):
                if arguments['request_id'] == 'policy-refusal':
                    raise ToolCallError('agent_depth_exhausted')
                return preflight(caller, name, arguments, **kwargs)
            root = None
            @contextmanager
            def failure_evidence():
                try:
                    yield
                except BaseException as original:
                    evidence = {'original_error': repr(original), 'traceback': traceback.format_exc(),
                                'seen': seen, 'read_errors': {}, 'executions': {}, 'receipts': {}}
                    def capture(name, fn):
                        try:
                            value = fn()
                            return value.to_dict() if hasattr(value, 'to_dict') else value
                        except BaseException as error:
                            evidence['read_errors'][name] = repr(error)
                            return None
                    try:
                        if root is not None:
                            run_id = root.run.run_id
                            evidence['run_id'] = run_id
                            rows = capture('rows', lambda: app.store.run_rows(run_id)) or []
                            evidence['rows'] = rows
                            evidence['diagnostics'] = {row['invocation_id']: capture(
                                'diagnostics:' + row['invocation_id'],
                                lambda: app.store.diagnostics(row['invocation_id'])) for row in rows}
                            controller = capture('controller', lambda: app.store.controller(run_id))
                            evidence['controller'] = controller
                            commands = [row['command'] for row in rows if row.get('command')]
                            if controller and controller.get('command'):
                                commands.append(controller['command'])
                            for command in commands:
                                identity = command['execution_id']
                                snapshot = capture('execution:' + identity, lambda: app.runtime.kernel.get(identity))
                                record = {'snapshot': snapshot, 'limits': capture('limits:' + identity,
                                    lambda: app.runtime.kernel.get_execution_limits(identity)), 'effects': {}}
                                evidence['executions'][identity] = record
                                if snapshot and snapshot.get('attempt') and snapshot.get('fence'):
                                    ids = capture('effect_ids:' + identity, lambda: app.runtime.kernel.effect_ids_for_attempt(
                                        identity, snapshot['attempt'], snapshot['fence'], states={
                                            'prepared', 'performing', 'committed', 'indeterminate', 'not_applied'})) or []
                                    for effect_id in ids:
                                        record['effects'][effect_id] = capture('effect:' + effect_id,
                                            lambda: app.runtime.kernel.get_effect(effect_id))
                            for receipt_id in ['create', 'finish:' + root.invocation_id] + [
                                    'admit:' + row['invocation_id'] for row in rows]:
                                evidence['receipts'][receipt_id] = capture('receipt:' + receipt_id,
                                    lambda: app.orchestrator.get_command_receipt(run_id, receipt_id))
                    except BaseException as error:
                        evidence['read_errors']['capture'] = repr(error)
                    try:
                        location = retained_directory('sdk-rework-route-failure-') / 'evidence.json'
                        location.write_text(json.dumps(evidence, indent=2, default=str), encoding='utf-8')
                        print('rework_route_failure_evidence=' + str(location), flush=True)
                    except BaseException as error:
                        print('rework_route_evidence_error=' + repr(error), flush=True)
                    raise
            with failure_evidence():
                with patch.object(app.coordination, 'admit', side_effect=interrupt_once), \
                     patch.object(app.coordination, 'preflight_admit', side_effect=reject_future_policy):
                    root = app.root('work', request_id='root')
                    self.assertEqual(root.run.wait(170 if os.name == 'nt' else 115), 'done')
                self.assertEqual(seen['first'], seen['replay'])
                self.assertEqual(seen['first'], seen['closed_replay'])
                self.assertEqual(seen['closed_members_before'], [seen['first']['invocation_id']])
                self.assertEqual(seen['closed_members_before'], seen['closed_members_after'])
                self.assertEqual(seen['child_effect_revision_before'], seen['child_effect_revision_after'])
                self.assertTrue(seen['between_effects']['isError'])
                self.assertTrue(seen['bad']['isError'])
                self.assertTrue(seen['no_route']['isError'])
                self.assertIn('agent_depth_exhausted', json.dumps(seen['injected_policy_refusal']))
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('route-group:' + root.invocation_id + ':no-route')
                with self.assertRaises(KeyError):
                    app.runtime.kernel.get_effect('route-group:' + root.invocation_id + ':policy-refusal')
                self.assertTrue(seen['conflict']['isError'])
                self.assertTrue(seen['other_group_conflict']['isError'])
                self.assertIn('agent_request_conflict', json.dumps(seen['other_group_conflict']))
                rows = app.store.run_rows(root.run.run_id)
                self.assertEqual(len(rows), 8)
                self.assertEqual(root.run.usage['agent_calls']['spent'], 8)
                routed = app.store.get(seen['first']['invocation_id'])
                self.assertEqual(routed['input']['input'], 'draft-B')
                self.assertEqual(routed['round'], 1)
                self.assertEqual(routed['run_id'], root.run.run_id)
                self.assertEqual(routed['input']['review_feedback']['invocation_id'], seen['review'])
                self.assertEqual(routed['input']['review_feedback']['artifacts'], {'feedback': 'repair-B'})
                self.assertEqual(routed['input']['review_feedback']['artifact_versions'], {'feedback': 1})
                self.assertEqual(routed['input']['logical_reviewer_id'], seen['review'])
                self.assertEqual(routed['bindings'], routed['input']['review_feedback']['bindings'])
                self.assertLessEqual(routed['deadline'], root.snapshot['deadline'])
                self.assertEqual(app.store.group_get(seen['first']['group_id'])['members'], [routed['invocation_id']])
                for prefix in ('call-admit:', 'route-group:', 'route-child:'):
                    self.assertEqual(app.runtime.kernel.get_effect(prefix + root.invocation_id + ':' + 'x' * 256).state, 'committed')

    def test_closed_successor_and_claimed_child_remain_nonadmitted(self):
        seen, host = {}, [None]
        class Adapter:
            def execute(self, request, context):
                context.bind_session('route:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    for label in ('closed', 'claimed'):
                        group = value(tool(context, 'agent_group_open', request_id='open-' + label))['group_id']
                        member = value(tool(context, 'agent_group_send', group_id=group, agent='coder', input=label, request_id='member-' + label))
                        value(tool(context, 'agent_group_close', group_id=group, request_id='close-' + label))
                        review = value(tool(context, 'agent_group_call', group_id=group, agent='reviewer', input=label, request_id='review-' + label))
                        args = {'group_id': group, 'review_invocation_id': review['invocation_id'],
                                'member_invocation_id': member['invocation_id'], 'request_id': label}
                        if label == 'closed':
                            admit = host[0].coordination.admit
                            def stop_before_child(*a, **kw):
                                if kw.get('namespace') == 'route': raise ToolCallError('injected_between_effects')
                                return admit(*a, **kw)
                            with patch.object(host[0].coordination, 'admit', side_effect=stop_before_child):
                                self_result = tool(context, 'agent_rework', **args)
                            seen['closed_initial'] = self_result
                            group_effect = host[0].runtime.kernel.get_effect('route-group:' + request.invocation_id + ':' + label)
                            successor = group_effect.response['group_id']
                            value(tool(context, 'agent_group_close', group_id=successor, request_id='close-successor'))
                            seen['closed_retry'] = tool(context, 'agent_rework', **args)
                            try: host[0].runtime.kernel.get_effect('route-child:' + request.invocation_id + ':' + label)
                            except KeyError: seen['closed_has_no_child_effect'] = True
                        else:
                            kernel = host[0].runtime.kernel
                            original_claim = kernel.claim_effect
                            child_id = 'route-child:' + request.invocation_id + ':' + label
                            def hold_claim(lease, effect_id):
                                if effect_id == child_id:
                                    original_claim(lease, effect_id)
                                return original_claim(lease, effect_id)
                            with patch.object(kernel, 'claim_effect', side_effect=hold_claim):
                                seen['claimed'] = tool(context, 'agent_rework', **args)
                            effect = kernel.get_effect(child_id)
                            seen['claimed_state'] = effect.state
                            seen['claimed_revision'] = effect.revision
                            seen['claimed_retry'] = tool(context, 'agent_rework', **args)
                            seen['claimed_after'] = kernel.get_effect(child_id).revision
                            group_effect = kernel.get_effect('route-group:' + request.invocation_id + ':' + label)
                            value(tool(context, 'agent_group_close', group_id=group_effect.response['group_id'], request_id='close-claimed'))
                    return RuntimeResult('done', 'route:' + request.invocation_id)
                return RuntimeResult('ok', 'route:' + request.invocation_id)
        config = ApplicationSpec({'root': {'trigger': {'mode': 'call'}},
            'coder': {'trigger': {'mode': 'call'}, 'access': {'send': ['root']}},
            'reviewer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']}, 'recovery': {'rework': 'coder'}}},
            defaults={'runtime': {'model': 'synthetic/model'},
                      'budget': {'seconds': 180 if os.name == 'nt' else 120, 'agent_calls': 10, 'model_turns': 10}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
            host[0] = app
            root = app.root('work', request_id='root')
            with self.assertRaises(AgentExecutionError) as caught:
                root.run.wait(170 if os.name == 'nt' else 115)
            self.assertEqual(caught.exception.snapshot['state'], 'recovery_required')
            self.assertTrue(seen['closed_initial']['isError'])
            self.assertIn('agent_group_closed', json.dumps(seen['closed_retry']))
            self.assertTrue(seen['closed_has_no_child_effect'])
            self.assertIn('agent_group_admission_unknown', json.dumps(seen['claimed']))
            self.assertIn('agent_group_admission_unknown', json.dumps(seen['claimed_retry']))
            self.assertEqual(seen['claimed_state'], 'performing')
            self.assertEqual(seen['claimed_revision'], seen['claimed_after'])
            self.assertEqual(len(app.store.run_rows(root.run.run_id)), 5)

    def test_keyed_target_rejected_before_creating_successor(self):
        seen = {}
        class Adapter:
            def capabilities(self): return {'resume': True}
            def execute(self, request, context):
                context.bind_session('route:' + request.invocation_id)
                context.charge_turn()
                if request.agent == 'root':
                    group = value(tool(context, 'agent_group_open', request_id='open'))['group_id']
                    member = value(tool(context, 'agent_group_send', group_id=group, agent='coder',
                                        input={'key': 'original'}, request_id='member'))
                    value(tool(context, 'agent_group_close', group_id=group, request_id='close'))
                    # Each loopback call has its own transport timeout. Confirm the
                    # member finished before starting the synchronous reviewer.
                    seen['group'] = value(tool(context, 'agent_group_wait', group_id=group))
                    review = value(tool(context, 'agent_group_call', group_id=group, agent='reviewer', input='review', request_id='review'))
                    seen['result'] = tool(context, 'agent_rework', group_id=group, review_invocation_id=review['invocation_id'],
                                          member_invocation_id=member['invocation_id'], request_id='keyed')
                    return RuntimeResult('done', 'route:' + request.invocation_id)
                return RuntimeResult('ok', 'route:' + request.invocation_id)
        config = ApplicationSpec({'root': {'trigger': {'mode': 'call'}},
            'coder': {'trigger': {'mode': 'call'}, 'instance': {'mode': 'keyed', 'key': 'key'},
                      'access': {'send': ['root']}},
            'reviewer': {'trigger': {'mode': 'call'}, 'access': {'invoke': ['root']}, 'recovery': {'rework': 'coder'}}},
            defaults={'runtime': {'model': 'synthetic/model'},
                      'budget': {'seconds': 150 if os.name == 'nt' else 90, 'agent_calls': 6, 'model_turns': 6}})
        directory = retained_directory('sdk-keyed-rework-route-')
        with AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
            root = app.root('work', request_id='root')
            try:
                output = root.run.wait(140 if os.name == 'nt' else 85)
            except AgentExecutionError as error:
                print(f'keyed_rework_failure={error.snapshot!r} state_dir={directory} tool_result={seen!r}', flush=True)
                raise
            self.assertEqual(output, 'done')
            self.assertEqual(seen['group']['status'], 'succeeded')
            self.assertIn('agent_instance_invalid', json.dumps(seen['result']))
            self.assertEqual(len(app.store.groups_for_run(root.run.run_id)), 1)
            with self.assertRaises(KeyError):
                app.runtime.kernel.get_effect('route-group:' + root.invocation_id + ':keyed')
