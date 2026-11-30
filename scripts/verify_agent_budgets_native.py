#!/usr/bin/env python3
"""Installed, guarded native evidence for selected Agent budget boundaries.

Nested call, goal continuation, and a call-budget exhaustion are separate
Runs. This is not a complete G15 verifier and does not test token budgets.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prompt(path, content):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        stream.write(content)
    return str(path)


def exact_operations(snap, count):
    effect, execution, operations = snap['effect'], snap['execution'], snap['native_operations']
    if effect is None or execution is None or len(operations) != count:
        return False
    identity = {'invocation_id': snap['invocation_id'], 'deadline': snap['deadline'],
                **{key: effect[key] for key in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}}
    return (all(execution[k] == effect[k] for k in ('execution_id', 'attempt', 'fence')) and
        all(op['state'] == 'cleaned' and op.get('receipt') and
            op['receipt'].get('tree_cleanup') == 'confirmed' and
            op['receipt'].get('operation_id') == op['operation_id'] and
            all(op.get(k) == v and op['receipt'].get(k) == v for k, v in identity.items()) for op in operations))


def ordinary_effect(snap, n, finish_state='succeeded'):
    effect, execution, receipt = snap['effect'], snap['execution'], snap['finish_receipt']
    return (exact_operations(snap, n) and snap['state'] == 'succeeded' and effect['state'] == 'committed'
        and effect['name'] == 'agent.runtime' and effect['request'] == {'invocation_id': snap['invocation_id']}
        and all(effect[key] is None for key in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
        and execution['state'] == 'succeeded' and receipt and receipt['state'] == finish_state
        and receipt['run_id'] == snap['run_id'])


def sdk_deadline_evidence(app, command, deadline):
    """Inspect the durable command and inherited limits without resampling."""
    from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
    identity = command['execution_id']
    execution = app.runtime.kernel.get(identity)
    limits = app.runtime.kernel.get_execution_limits(identity)
    envelope = BudgetEnvelope.from_dict(limits['envelope']) if limits and limits.get('envelope') else None
    constraints = [] if envelope is None else list(envelope.constraints)
    matches = [item for item in constraints if item.origin_id == 'command:' + identity]
    facts = {'execution_id': identity, 'attempt': execution.attempt, 'fence': execution.fence,
             'agent_deadline': deadline, 'frozen_command_deadline': command.get('deadline_at'),
             'sdk_command_deadline': execution.command.deadline_at, 'limits': limits}
    valid = bool(limits and limits['clock_status'] == 'trusted' and
        limits['execution_id'] == identity and limits['entry_attempt'] == execution.attempt and
        limits['entry_fence'] == execution.fence and execution.command.to_dict() == command and
        command.get('deadline_at') == execution.command.deadline_at == deadline and
        constraints and min(item.work_deadline_at for item in constraints) <= deadline and
        len(matches) == 1 and matches[0].source == 'tool' and matches[0].deadline_at == deadline)
    return facts, valid


def settled(app, invocation, helper):
    until = time.monotonic() + 10
    while True:
        snap = helper.snapshot(app, invocation)
        if snap['finish_receipt'] is not None or time.monotonic() >= until:
            return snap
        time.sleep(.05)


def case(kind, output, args, agents, native, model, helper, provider_posts, post_lock):
    from dispatcher_sdk.agents.application import AgentExecutionError
    reports = {'status': 'not_run', 'checks': {}, 'host_close_completed': False}
    checks = reports['checks']
    entries, validations, tool_events = [], [], []
    reports['tool_events'] = tool_events
    entry_lock = threading.Lock()
    class Adapter:
        @property
        def host_tools_revision(self): return native.host_tools_revision
        def capabilities(self): return native.capabilities()
        def validate_configuration(self, config): return native.validate_configuration(config)
        def execute(self, request, context):
            with entry_lock:
                entries.append({'invocation_id': request.invocation_id, 'agent': request.agent,
                    'session_id': request.session_id, 'deadline': request.deadline,
                    'workspace': str(request.workspace), 'state_dir': str(request.state_dir)})
            return native.execute(request, context)
    adapter = Adapter()
    defaults = {'runtime': {'model': model}, 'budget': {'seconds': args.budget,
                 'agent_calls': 1 if kind == 'exhaustion' else 4, 'model_turns': 16}}
    parent_prompt = prompt(output / (kind + '-parent-prompt.txt'),
        'Perform this ordered synthetic procedure. First invoke the actual MCP tool named '
        'dispatcher_agent_call exactly once with arguments '
        '{"agent":"worker","input":"CHILD_INPUT","request_id":"child-once"}. '
        'Wait for that tool response, including any budget refusal. A response from another tool '
        'does not complete this step. Only after dispatcher_agent_call returns, reply exactly '
        'PARENT_OK with no punctuation.')
    child_prompt = prompt(output / (kind + '-child-prompt.txt'), 'Reply exactly CHILD_OK with no punctuation.')
    goal_prompt = prompt(output / (kind + '-goal-prompt.txt'),
        'Initially reply exactly DRAFT_OK with no punctuation. Follow later host validator feedback exactly.')
    roles = {'parent': {'prompt': parent_prompt, 'trigger': {'mode': 'call'}},
             'worker': {'prompt': child_prompt, 'trigger': {'mode': 'call'}, 'access': {'invoke': ['parent']}},
             'goal': {'prompt': goal_prompt, 'completion': {'mode': 'goal', 'validator': 'check'}}}
    spec = agents.ApplicationSpec(roles, defaults=defaults)
    def validate(context):
        validations.append({'invocation_id': context.instance, 'run_id': context.run,
                            'session': context.session, 'draft': context.response == 'DRAFT_OK',
                            'final': context.response == 'GOAL_OK'})
        if context.response == 'DRAFT_OK':
            return agents.ValidationResult('continue', {'instruction': 'Reply exactly GOAL_OK with no punctuation.'})
        if context.response == 'GOAL_OK':
            return agents.ValidationResult('passed')
        return agents.ValidationResult('blocked')
    app = None
    root = None
    with post_lock:
        posts_at_start = len(provider_posts)
    try:
        app = agents.AgentApp(spec, state_dir=output / (kind + '-state'), adapter=adapter,
                              validators={'check': validate})
        original_tool = app.coordination.tool
        def observe_tool(caller, name, arguments):
            event = {'caller_invocation_id': caller.row['invocation_id'], 'name': name,
                     'arguments_exact': arguments == {
                         'agent': 'worker', 'input': 'CHILD_INPUT', 'request_id': 'child-once'}}
            try:
                result = original_tool(caller, name, arguments)
                event['invocation_id'] = result.get('invocation_id')
                event['status'] = result.get('status')
                event['child_output_exact'] = result.get('output') == 'CHILD_OK'
                child_result = result.get('result')
                child_value = child_result.get('value') if isinstance(child_result, dict) else None
                failure = child_value.get('failure') if isinstance(child_value, dict) else None
                event['child_failure_code'] = failure.get('code') if isinstance(failure, dict) else None
                return result
            except Exception as error:
                event['error_type'] = type(error).__name__
                event['error_code'] = getattr(error, 'code', None)
                raise
            finally:
                with entry_lock:
                    if len(tool_events) < 16:
                        tool_events.append(event)
                    else:
                        reports['tool_event_overflow'] = True
        app.coordination.tool = observe_tool
        root = app.goal({'request': 'begin'}, request_id='budget-goal') if kind == 'goal' else app.parent(
            {'request': 'begin'}, request_id='budget-parent')
        initial = helper.snapshot(app, root)
        value = root.wait(max(.01, initial['deadline'] - time.time() + 10))
        run_failed = False
        try:
            root.run.wait(max(.01, initial['deadline'] - time.time() + 10))
        except AgentExecutionError:
            run_failed = True
        checks['run_outcome'] = run_failed if kind == 'exhaustion' else not run_failed
        root_snap = settled(app, root, helper)
        with post_lock:
            posts_for_run = len(provider_posts) - posts_at_start
        reports['outbound_post_attempts'] = posts_for_run
        checks['provider_posts_charged'] = posts_for_run > 0 and posts_for_run == root_snap['usage']['model_turns']['spent']
        rows = app.store.run_rows(root.run.run_id)
        reports['root'] = root_snap
        reports['entries'] = entries
        reports['opencode_version'] = app.store.get(root.invocation_id)['result']['value']['metadata'].get('opencode_version')
        checks['native_version'] = reports['opencode_version'] == '1.18.32'
        checks['output'] = value == ('GOAL_OK' if kind == 'goal' else 'PARENT_OK')
        checks['original_run_deadline_budget'] = (all(root_snap[k] == initial[k] for k in
            ('invocation_id', 'run_id', 'deadline', 'frozen_budget')) and
            root_snap['frozen_budget']['seconds'] == args.budget and
            0 < root_snap['deadline'] - root_snap['created'] <= args.budget)
        checks['usage_within_original_limits'] = all(root_snap['usage'][key]['spent'] <=
            root_snap['frozen_budget'][key] for key in ('agent_calls', 'model_turns'))
        root_row = app.store.get(root.invocation_id)
        controller = app.store.controller(root.run.run_id)
        if root_row['command'] is None or controller is None or controller['command'] is None:
            raise RuntimeError('expected root and controller SDK commands are absent')
        root_deadlines, root_valid = sdk_deadline_evidence(app, root_row['command'], initial['deadline'])
        controller_deadlines, controller_valid = sdk_deadline_evidence(app, controller['command'], initial['deadline'])
        reports['sdk_deadlines'] = {'root': root_deadlines, 'controller': controller_deadlines}
        root_limits = root_deadlines['limits']
        checks['root_controller_exact_sdk_deadlines'] = (root_valid and controller_valid and
            root_row['deadline'] == root_snap['deadline'] == initial['deadline'] and
            root_row['config']['budget'] == initial['frozen_budget'] and
            initial['frozen_budget']['seconds'] == args.budget and
            initial['frozen_budget']['agent_calls'] == (1 if kind == 'exhaustion' else 4) and
            initial['frozen_budget']['model_turns'] == 16 and
            root_limits['parent_execution_id'] == controller_deadlines['execution_id'] and
            root_limits['parent_attempt'] == controller_deadlines['attempt'] and
            root_limits['parent_fence'] == controller_deadlines['fence'])
        if kind == 'goal':
            checks['same_effect_exact_cleanups'] = bool(ordinary_effect(root_snap, 2))
            checks['goal_session_and_budget'] = (len(entries) == len(validations) == 2 and
                entries[0]['session_id'] is None and bool(entries[1]['session_id']) and
                validations[0]['draft'] and validations[1]['final'] and
                validations[0]['session'] == validations[1]['session'] == entries[1]['session_id'] and
                all(e['invocation_id'] == root.invocation_id and e['deadline'] == initial['deadline'] for e in entries) and
                entries[0]['workspace'] == entries[1]['workspace'] and entries[0]['state_dir'] == entries[1]['state_dir'] and
                root_snap['usage']['agent_calls']['spent'] == 1 and root_snap['usage']['model_turns']['spent'] >= 2)
            reports['validations'] = validations
        else:
            calls = [event for event in tool_events if event['name'] == 'agent_call']
            checks['actual_call_tool_and_arguments'] = (len(calls) == 1 and calls[0]['arguments_exact']
                and calls[0]['caller_invocation_id'] == root.invocation_id
                and not reports.get('tool_event_overflow', False))
            children = [row for row in rows if row['parent_invocation_id'] == root.invocation_id]
            checks['single_child_intent'] = len(children) == 1
            checks['root_ordinary'] = bool(ordinary_effect(root_snap, 1,
                finish_state='failed' if kind == 'exhaustion' else 'succeeded'))
            if children:
                child = children[0]
                child_inv = app.invocation(child['invocation_id'])
                child_snap = helper.snapshot(app, child_inv)
                reports['child'] = child_snap
                checks['actual_child_result_returned'] = (len(calls) == 1 and
                    calls[0].get('invocation_id') == child['invocation_id'] and
                    calls[0].get('status') == ('failed' if kind == 'exhaustion' else 'succeeded') and
                    (calls[0].get('child_failure_code') == 'agent_call_budget_exhausted'
                     if kind == 'exhaustion' else calls[0].get('child_output_exact') is True))
                checks['shared_run_and_deadline'] = (child['run_id'] == root.run.run_id and
                    child['root_invocation_id'] == root.invocation_id and child['deadline'] <= root_snap['deadline'])
                if kind == 'nested':
                    # A child shares the root finish receipt; its cleanup is matched independently.
                    checks['child_succeeded_and_cleaned'] = (child['state'] == 'succeeded' and
                        child['result']['value']['output'] == 'CHILD_OK' and exact_operations(child_snap, 1) and
                        child_snap['effect']['state'] == 'committed' and
                        child_snap['effect']['name'] == 'agent.runtime' and
                        child_snap['effect']['request'] == {'invocation_id': child['invocation_id']} and
                        all(child_snap['effect'][key] is None for key in
                            ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')) and
                        child_snap['execution']['state'] == 'succeeded')
                    controller = app.store.controller(root.run.run_id)
                    controller_execution = app.runtime.kernel.get(controller['command']['execution_id'])
                    limits = app.runtime.kernel.get_execution_limits(child['command']['execution_id'])
                    checks['fenced_parent'] = (limits is not None and
                        (limits['parent_execution_id'], limits['parent_attempt'], limits['parent_fence']) ==
                        (controller_execution.execution_id, controller_execution.attempt, controller_execution.fence))
                    reports['controller'] = {'execution_id': controller_execution.execution_id,
                        'attempt': controller_execution.attempt, 'fence': controller_execution.fence,
                        'child_limits': limits}
                    child_deadlines, child_valid = sdk_deadline_evidence(app, child['command'], child['deadline'])
                    reports['sdk_deadlines']['child'] = child_deadlines
                    checks['child_exact_sdk_deadline'] = (child_valid and
                        child['deadline'] <= initial['deadline'] and
                        child['deadline'] <= child['created'] + child['config']['budget']['seconds'] and
                        child['config']['budget']['seconds'] == args.budget and
                        child['config']['budget']['agent_calls'] == initial['frozen_budget']['agent_calls'] and
                        child['config']['budget']['model_turns'] == initial['frozen_budget']['model_turns'] and
                        (child_deadlines['limits']['parent_execution_id'],
                         child_deadlines['limits']['parent_attempt'], child_deadlines['limits']['parent_fence']) ==
                        (controller_deadlines['execution_id'], controller_deadlines['attempt'], controller_deadlines['fence']))
                    checks['shared_budget_spend'] = (root_snap['usage']['agent_calls']['spent'] == 2 and
                        root_snap['usage']['model_turns']['spent'] >= 2 and
                        app.budget.inspect(root.run.run_id, 'invocation:' + root.invocation_id, 'agent_calls')['spent'] == 2 and
                        app.budget.inspect(root.run.run_id, 'invocation:' + root.invocation_id, 'model_turns')['spent'] == root_snap['usage']['model_turns']['spent'])
                else:
                    checks['no_child_provider_execution'] = (child['state'] == 'failed' and
                        child['result']['value']['failure']['code'] == 'agent_call_budget_exhausted' and
                        child['command'] is None and child_snap['effect'] is None and
                        not child_snap['stable_execution_present'] and
                        child_snap['native_operations'] == [] and not any(e['invocation_id'] == child['invocation_id'] for e in entries))
                    checks['exact_call_limit'] = root_snap['usage']['agent_calls']['spent'] == 1
            if kind == 'exhaustion':
                before, before_entries = root_snap, len(entries)
                with post_lock:
                    before_posts = len(provider_posts)
                app.close(timeout=10)
                reports['host_close_completed'] = True
                app = None
                app = agents.AgentApp(spec, state_dir=output / (kind + '-state'), adapter=adapter,
                                      validators={'check': validate})
                replay = app.parent({'request': 'begin'}, request_id='budget-parent')
                replay_value = replay.wait(10)
                after = helper.snapshot(app, replay)
                with post_lock:
                    after_posts = len(provider_posts)
                reports['outbound_post_attempts_at_reopen'] = {'before': before_posts, 'after': after_posts}
                checks['reopen_original_no_extra_execution'] = (replay.invocation_id == root.invocation_id and
                    replay_value == 'PARENT_OK' and len(entries) == before_entries and before_posts == after_posts and
                    all(after[k] == before[k] for k in ('invocation_id', 'run_id', 'deadline', 'frozen_budget', 'usage')) and
                    len(app.store.run_rows(replay.run.run_id)) == len(rows))
                reports['reopened_root'] = after
        reports['status'] = 'passed' if all(checks.values()) else 'failed'
    except Exception as exc:
        reports['status'] = 'failed' if root is not None else 'not_run'
        reports['error_type'] = type(exc).__name__
        reports['entries'] = entries
        if app is not None and root is not None:
            try: reports['root_on_error'] = helper.snapshot(app, root)
            except Exception: pass
    finally:
        if app is not None:
            try:
                app.close(timeout=10)
                reports['host_close_completed'] = True
            except Exception as exc:
                reports['host_close_completed'] = False
                reports['cleanup_error_type'] = type(exc).__name__
                reports['status'] = 'failed'
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources', required=True)
    parser.add_argument('--expected-site-packages', required=True)
    parser.add_argument('--budget', type=int, default=240)
    parser.add_argument('--case', choices=('all', 'nested', 'goal', 'exhaustion'), default='all',
                        help='Run one missing scenario; default retains all three.')
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300:
        parser.error('isolated interpreter and original budget 30..300 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    report = {'status': 'not_run', 'cases': {}, 'limitations':
        ['No token budget claim', 'Selected nested, goal and exhaustion paths only',
         'Native execution evidence is not a complete G15 acceptance']}
    selected = ('nested', 'goal', 'exhaustion') if args.case == 'all' else (args.case,)
    report['selected_cases'] = list(selected)
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve(strict=True)
        module = Path(dispatcher_sdk.__file__).resolve()
        sdk_version = version('dispatcher-sdk')
        if not expected.is_dir() or not module.is_relative_to(expected) or sdk_version != '0.8.1':
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': str(module), 'version': sdk_version, 'interpreter': sys.executable}
        control = load('budget_control', 'verify_agent_control.py')
        helper = load('budget_mailbox', 'verify_agent_mailbox_native.py')
        agents, native, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.proxy as proxy
        provider_posts, post_lock = [], threading.Lock()
        def observed(cls):
            class Observed(cls):
                def request(self, method, url, body=None, headers=None, **kwargs):
                    if method == 'POST':
                        with post_lock:
                            provider_posts.append(True)
                    return super().request(method, url, body=body, headers=headers or {}, **kwargs)
            return Observed
        proxy.HTTPConnection = observed(proxy.HTTPConnection)
        proxy.HTTPSConnection = observed(proxy.HTTPSConnection)
        for kind in selected:
            report['cases'][kind] = case(kind, output, args, agents, native, model, helper, provider_posts, post_lock)
        report['status'] = 'passed' if all(c['status'] == 'passed' for c in report['cases'].values()) else 'failed'
    except Exception as exc:
        report['error_type'] = type(exc).__name__
    finally:
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
