#!/usr/bin/env python3
"""Installed OpenCode explicit rework-route slice; not full G05/G06 or crash acceptance."""
import argparse
import importlib.util
import json
import math
import os
from pathlib import Path
import sys
import threading
import time
import uuid
from contextlib import contextmanager, ExitStack


@contextmanager
def observe_return_failure(kernel, output):
    """Retain SDK-only locations without changing return capture authority."""
    from dispatcher_sdk.agents.application import _failure_locations
    original = kernel._capture_owned_return
    def observed(*args, **kwargs):
        try:
            return original(*args, **kwargs)
        except Exception as error:
            try:
                path = output / ('return-failure-' + uuid.uuid4().hex + '.json')
                facts = {'failure_locations': _failure_locations(error)}
                deadline = kwargs.get('_work_deadline')
                if type(deadline) in (int, float) and math.isfinite(deadline):
                    facts['original_work_seconds_remaining'] = deadline - time.monotonic()
                with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
                    json.dump(facts, stream)
            except Exception:
                pass
            raise
    kernel._capture_owned_return = observed
    try:
        yield
    finally:
        kernel._capture_owned_return = original


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prompt(output, name, contents):
    path = output / name
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        stream.write(contents)
    return str(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=3600)
    args = parser.parse_args()
    if not sys.flags.isolated or not 60 <= args.budget <= 3600:
        parser.error('use -I and an original finite Run budget between 60 and 3600 seconds')
    output = Path(args.output).absolute()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    for directory, variable in (('home', 'HOME'), ('config', 'XDG_CONFIG_HOME'), ('data', 'XDG_DATA_HOME'),
                                ('cache', 'XDG_CACHE_HOME'), ('xdg-state', 'XDG_STATE_HOME')):
        path = output / directory
        path.mkdir(mode=0o700)
        os.environ[variable] = str(path)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
        'scope': 'Explicit model-issued route for one selected member; no crash or full G05/G06 acceptance.',
        'retained_state': 'Private native test state may contain model session data; report excludes provider credentials and arbitrary model bodies.'}
    app = None
    observations = ExitStack()
    root = None
    stage = 'installed_origin'
    events, entries, controller_leases = [], [], []
    lock = threading.Lock()
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve(strict=True)
        module = Path(dispatcher_sdk.__file__).resolve()
        if not expected.is_dir() or not module.is_relative_to(expected) or version('dispatcher-sdk') != '0.8.1':
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': str(module), 'version': version('dispatcher-sdk'), 'interpreter': sys.executable}
        common = load('rework_environment', 'verify_agent_control.py')
        helper = load('rework_snapshots', 'verify_agent_mailbox_native.py')
        agents, native, model, report['environment'] = common.native_environment(args.opencode, args.model, args.provider_resources)
        coder_prompt = prompt(output, 'coder.txt',
            'Parse INPUT as JSON. If the input is the string DRAFT_A or DRAFT_B, publish exactly that string as '
            'artifact answer. Otherwise INPUT is an object. If input equals DRAFT_B and '
            'review_feedback.artifacts.feedback equals FIX_B, publish FIXED_B as artifact answer; otherwise '
            'publish BAD_INPUT. Use artifact_publish. Reply DONE.')
        reviewer_prompt = prompt(output, 'reviewer.txt',
            'Parse INPUT as JSON. Read group.members artifacts.answer in order. If they are exactly '
            'DRAFT_A then DRAFT_B, publish artifact feedback with value FIX_B and artifact observed with value INITIAL_OK. '
            'If the only member has answer FIXED_B AND review_feedback.artifacts.feedback equals FIX_B, '
            'publish feedback=ACCEPTED and observed=REVIEW_REPLAY_OK. Otherwise publish both as BAD_INPUT. '
            'Use artifact_publish for each. Reply DONE.')
        root_prompt = prompt(output, 'root.txt',
            'Use actual dispatcher SDK tools and exact request IDs. Execute in order. '
            'Call agent_group_open request_id=open; use its returned group_id as G0. '
            'Call agent_group_send on G0 agent=coder input=DRAFT_A request_id=a; save its invocation_id as A. '
            'Call agent_group_send on G0 agent=coder input=DRAFT_B request_id=b; save its invocation_id as B. '
            'Call agent_group_close on G0 request_id=close0, then agent_group_wait on G0. '
            'Call agent_group_call on G0 agent=reviewer input=review request_id=review0; save its invocation_id as R. '
            'Call agent_rework with group_id=G0, review_invocation_id=R, member_invocation_id=B, request_id=route. '
            'Save its returned group_id as G1 and invocation_id as C. Repeat the identical agent_rework call '
            'with the same IDs and request_id and check it returns G1 and C again. '
            'Call agent_group_close on G1 request_id=close1 and agent_group_wait on G1. '
            'Repeat the identical agent_rework call again after close; it must again return G1 and C. '
            'Call agent_group_call on G1 agent=reviewer input=review-again request_id=review1. '
            'If its artifacts observed is REVIEW_REPLAY_OK publish answer=ROUTE_OK using artifact_publish; '
            'otherwise publish answer=BAD_INPUT. Reply DONE. Do not invent tool results.')
        spec = agents.ApplicationSpec({
            'root': {'trigger': {'mode': 'call'}, 'prompt': root_prompt,
                     'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
            'coder': {'trigger': {'mode': 'call'}, 'prompt': coder_prompt, 'access': {'send': ['root']},
                      'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
            'reviewer': {'trigger': {'mode': 'call'}, 'prompt': reviewer_prompt, 'access': {'invoke': ['root']},
                         'recovery': {'rework': 'coder'},
                         'output': {'required': ['feedback', 'observed'],
                                    'declared': {'feedback': 'text', 'observed': 'text'}}},
        }, defaults={'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 96}})

        class Adapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                lease = context.kernel_context.lease
                budget = context.kernel_context.budget
                with lock:
                    entries.append({'invocation_id': request.invocation_id, 'agent': request.agent,
                        'deadline': request.deadline, 'frozen_budget': context.row['config']['budget'],
                        'execution_id': lease.execution_id, 'lease_id': lease.lease_id,
                        'attempt': lease.attempt, 'fence': lease.fence,
                        'budget': budget.to_dict()})
                return native.execute(request, context)

        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        observations.enter_context(observe_return_failure(app.runtime.kernel, output))
        original_execute = app.coordination.execute
        def observe_controller(run_id, context):
            lease = context.lease
            verified = app.runtime.kernel.verify(lease)
            controller_leases.append({'run_id': run_id, 'execution_id': lease.execution_id, 'lease_id': lease.lease_id,
                'attempt': lease.attempt, 'fence': lease.fence,
                'command_deadline': context.command.deadline_at, 'budget': context.budget.to_dict(),
                'verified': (verified.execution_id, verified.attempt, verified.fence) ==
                            (lease.execution_id, lease.attempt, lease.fence)})
            return original_execute(run_id, context)
        app.coordination.execute = observe_controller
        original_tool = app.coordination.tool
        from dispatcher_sdk.agents.tools import ToolCallError
        def observe_tool(caller, name, arguments):
            if name != 'agent_rework':
                return original_tool(caller, name, arguments)
            event = {'caller': caller.row['invocation_id'], 'request_kind': 'route' if arguments.get('request_id') == 'route' else 'unexpected',
                     'group_id': arguments.get('group_id'), 'review_invocation_id': arguments.get('review_invocation_id'),
                     'member_invocation_id': arguments.get('member_invocation_id')}
            effect_ids = [prefix + caller.row['invocation_id'] + ':route' for prefix in ('route-group:', 'route-child:')]
            def before_after():
                try:
                    effects = [app.runtime.kernel.get_effect(item) for item in effect_ids]
                    successors = [g for g in app.store.groups_for_run(caller.row['run_id'])
                                  if (g.get('lineage') or {}).get('source_group_id') == event['group_id']]
                    return {'revisions': [e.revision for e in effects], 'groups': len(successors),
                            'members': successors[0]['members'] if len(successors) == 1 else None,
                            'state': successors[0]['state'] if len(successors) == 1 else None}
                except KeyError:
                    return None
            event['before'] = before_after()
            try:
                result = original_tool(caller, name, arguments)
                event['result'] = {key: result.get(key) for key in ('group_id', 'invocation_id')}
                event['after'] = before_after()
                return result
            except ToolCallError as error:
                event['error_code'] = error.code
                raise
            finally:
                with lock:
                    if len(events) < 32:
                        events.append(event)
                    else:
                        report['tool_event_overflow'] = True
        app.coordination.tool = observe_tool
        stage = 'root_run'
        root = app.root({}, request_id='route-root')
        initial = app.store.get(root.invocation_id)
        original = {key: initial[key] for key in ('invocation_id', 'run_id', 'created', 'deadline')}
        original['budget'] = initial['config']['budget']
        root.run.wait(max(.001, original['deadline'] - time.time()))
        stage = 'verify'
        rows = app.store.run_rows(root.run.run_id)
        groups = app.store.groups_for_run(root.run.run_id)
        by_id = {row['invocation_id']: row for row in rows}
        g0 = next(g for g in groups if g['round'] == 0)
        g1 = next(g for g in groups if g['round'] == 1)
        reviews = sorted((row for row in rows if row['agent'] == 'reviewer'), key=lambda r: r['round'])
        r0, r1 = reviews
        a, b = [by_id[item] for item in g0['members']]
        routed = by_id[g1['members'][0]]
        arts = {row['invocation_id']: app.store.artifacts(row['invocation_id']) for row in rows}
        snapshots = [helper.snapshot(app, app.invocation(row['invocation_id'])) for row in rows]
        for group in groups:
            app.coordination.groups._receipt(group['open_origin'], {'group_id': group['group_id']})
            app.coordination.groups._receipt(group['close_origin'], {'group_id': group['group_id'], 'members': group['members']})
        admission_ok = True
        for row in rows:
            if row['parent_invocation_id'] is None:
                continue
            origin = row['content']['origin']
            effect = app.runtime.kernel.get_effect(origin['identity']['effect_id']).to_dict()
            parent = by_id[row['parent_invocation_id']]
            parent_effect = app.runtime.kernel.get_effect('runtime:' + parent['invocation_id'])
            admission_ok = admission_ok and effect['name'] == 'agent.call.admission' and effect['state'] == 'committed' \
                and all(effect[k] == origin['identity'][k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')) \
                and effect['execution_id'] == parent['command']['execution_id'] and effect['request'] == origin['request'] \
                and all(effect[k] == getattr(parent_effect, k) for k in ('execution_id', 'lease_id', 'attempt', 'fence')) \
                and effect['response'] == {'invocation_id': row['invocation_id']} \
                and all(effect[k] is None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
        successful_events = [e for e in events if e.get('result')]
        finish = app.orchestrator.get_command_receipt(root.run.run_id, 'finish:' + root.invocation_id)
        while finish is None and time.time() < original['deadline']:
            time.sleep(min(.05, max(0, original['deadline'] - time.time())))
            finish = app.orchestrator.get_command_receipt(root.run.run_id, 'finish:' + root.invocation_id)
        feedback = routed['input'].get('review_feedback', {})
        review_feedback = r1['input'].get('review_feedback', {})
        controller = app.store.controller(root.run.run_id)['command']['execution_id']
        controller_limits = app.runtime.kernel.get_execution_limits(controller)
        limits = {row['invocation_id']: app.runtime.kernel.get_execution_limits(row['command']['execution_id']) for row in rows}
        snapshots_by_id = {s['invocation_id']: s for s in snapshots}
        scopes = {row['invocation_id']: {unit: app.budget.inspect(root.run.run_id,
                    'invocation:' + row['invocation_id'], unit) for unit in ('agent_calls', 'model_turns')}
                  for row in rows}
        shared_usage = {unit: app.budget.inspect(root.run.run_id, 'agents', unit)
                        for unit in ('agent_calls', 'model_turns')}
        lease = controller_leases[0] if len(controller_leases) == 1 else None
        entries_by_id = {entry['invocation_id']: entry for entry in entries}
        def exact_bound(limit, execution_id, deadline, entry):
            constraints = [] if limit is None else limit['envelope']['constraints']
            command_bounds = [item for item in constraints if item['origin_id'] == 'command:' + execution_id]
            return (limit is not None and limit['clock_status'] == 'trusted'
                and limit['execution_id'] == execution_id
                and (limit['entry_attempt'], limit['entry_fence']) == (entry['attempt'], entry['fence'])
                and bool(constraints) and min(item['deadline_at'] for item in constraints) <= deadline
                and len(command_bounds) == 1 and command_bounds[0]['source'] == 'tool'
                and command_bounds[0]['deadline_at'] == deadline)
        report['checks'] = {
            'shape_and_original_budget': len(rows) == 6 and len(groups) == 2 and len(entries) == 6
                and len(controller_leases) == 1 and controller_leases[0]['verified']
                and controller_leases[0]['command_deadline'] == original['deadline']
                and controller_leases[0]['budget']['clock_status'] == 'trusted'
                and controller_leases[0]['budget']['effective_hard_deadline_at'] is not None
                and controller_leases[0]['budget']['effective_hard_deadline_at'] <= original['deadline']
                and exact_bound(controller_limits, controller, original['deadline'], lease)
                and root.run.snapshot['state'] == 'succeeded' and finish is not None and finish['state'] == 'succeeded'
                and finish['run_id'] == original['run_id']
                and original['budget']['seconds'] == args.budget and 0 < original['deadline'] - original['created'] <= args.budget
                and all(row['run_id'] == original['run_id'] and row['deadline'] <= original['deadline']
                        and row['command']['deadline_at'] == row['deadline']
                        and row['config']['budget']['seconds'] <= args.budget for row in rows)
                and {entry['invocation_id'] for entry in entries} == set(by_id)
                and all(entry['deadline'] == by_id[entry['invocation_id']]['deadline']
                        and entry['agent'] == by_id[entry['invocation_id']]['agent']
                        and entry['frozen_budget'] == by_id[entry['invocation_id']]['config']['budget']
                        and entry['execution_id'] == by_id[entry['invocation_id']]['command']['execution_id']
                        and all(entry[k] == snapshots_by_id[entry['invocation_id']]['effect'][k]
                                for k in ('execution_id', 'lease_id', 'attempt', 'fence')) for entry in entries)
                and all(app.store.get(root.invocation_id)[k] == original[k] for k in ('invocation_id', 'run_id', 'created', 'deadline'))
                and app.store.get(root.invocation_id)['config']['budget'] == original['budget']
                and lease is not None and lease['execution_id'] == controller
                and all(exact_bound(limit, by_id[invocation_id]['command']['execution_id'],
                                    by_id[invocation_id]['deadline'], entries_by_id[invocation_id])
                        and (limit['parent_execution_id'], limit['parent_attempt'], limit['parent_fence']) ==
                        (controller, lease['attempt'], lease['fence'])
                        for invocation_id, limit in limits.items())
                and all(entry['budget']['clock_status'] == 'trusted'
                        and entry['budget']['effective_hard_deadline_at'] is not None
                        and entry['budget']['effective_hard_deadline_at'] <= by_id[entry['invocation_id']]['deadline']
                        and entry['budget']['remaining_hard_seconds'] is not None
                        and all(constraint in entry['budget']['constraints']
                                for constraint in limits[entry['invocation_id']]['envelope']['constraints'])
                        for entry in entries),
            'original_scope_usage': shared_usage['agent_calls']['spent'] == 6
                and scopes[root.invocation_id]['agent_calls']['spent'] == 6
                and 0 < shared_usage['model_turns']['spent'] <= 96
                and scopes[root.invocation_id]['model_turns']['spent'] == shared_usage['model_turns']['spent']
                and all(shared_usage[unit]['allowance'] == original['budget'][unit]
                        and shared_usage[unit]['deadline'] == original['deadline'] for unit in shared_usage)
                and all(scope[unit]['allowance'] == by_id[identity]['config']['budget'][unit]
                        and scope[unit]['deadline'] == by_id[identity]['deadline']
                        and 0 <= scope[unit]['spent'] <= scope[unit]['allowance']
                        and scope[unit]['reserved'] == 0 and scope[unit]['unknown_count'] == 0
                        for identity, scope in scopes.items() for unit in scope)
                and all(value['reserved'] == 0 and value['unknown_count'] == 0 for value in shared_usage.values()),
            'exact_native_version': all(row['result']['value']['metadata'].get('opencode_version') == '1.18.32' for row in rows),
            'ordinary_runtime_and_exact_cleanup': all(s['state'] == 'succeeded' and s['execution'] and s['execution']['state'] == 'succeeded'
                and s['effect'] and s['effect']['name'] == 'agent.runtime' and s['effect']['state'] == 'committed'
                and s['effect']['request'] == {'invocation_id': s['invocation_id']} and helper.cleanup_exact(s)
                and all(s['effect'][k] is None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')) for s in snapshots),
            'ordinary_exact_admissions_and_group_receipts': bool(admission_ok),
            'initial_outputs': [arts[a['invocation_id']].get('answer'), arts[b['invocation_id']].get('answer')] == ['DRAFT_A', 'DRAFT_B']
                and arts[r0['invocation_id']] == {'feedback': 'FIX_B', 'observed': 'INITIAL_OK'},
            'exact_selected_member_feedback': routed['agent'] == 'coder' and routed['round'] == 1
                and routed['input']['input'] == 'DRAFT_B' and feedback.get('invocation_id') == r0['invocation_id']
                and feedback.get('artifacts', {}).get('feedback') == 'FIX_B' and feedback.get('artifact_versions', {}).get('feedback') == 1
                and routed['input'].get('logical_reviewer_id') == r0['invocation_id']
                and any(x.get('invocation_id') == r0['invocation_id'] and x.get('member') == 'artifacts.feedback'
                        and x.get('version') == 1 and x.get('path') == ['review_feedback', 'artifacts', 'feedback'] for x in routed['bindings'])
                and arts[routed['invocation_id']] == {'answer': 'FIXED_B'},
            'same_logical_reviewer_consumed_result_and_feedback': r1['round'] == 1
                and r1['input'].get('logical_reviewer_id') == r0['invocation_id']
                and review_feedback.get('invocation_id') == r0['invocation_id']
                and review_feedback.get('artifacts', {}).get('feedback') == 'FIX_B'
                and any(x.get('invocation_id') == routed['invocation_id'] and x.get('member') == 'artifacts.answer'
                        and x.get('version') == 1 and x.get('path') == ['group', 'members', 0, 'artifacts', 'answer'] for x in r1['bindings'])
                and any(x.get('invocation_id') == r0['invocation_id'] and x.get('member') == 'artifacts.feedback'
                        and x.get('version') == 1 and x.get('path') == ['review_feedback', 'artifacts', 'feedback'] for x in r1['bindings'])
                and arts[r1['invocation_id']] == {'feedback': 'ACCEPTED', 'observed': 'REVIEW_REPLAY_OK'}
                and arts[root.invocation_id] == {'answer': 'ROUTE_OK'},
            'actual_route_and_stable_replay_after_close': len(successful_events) == 3 and len(events) == 3
                and not report.get('tool_event_overflow', False)
                and all(e['caller'] == root.invocation_id and e['request_kind'] == 'route' and e['group_id'] == g0['group_id']
                        and e['review_invocation_id'] == r0['invocation_id'] and e['member_invocation_id'] == b['invocation_id']
                        and e['result'] == {'group_id': g1['group_id'], 'invocation_id': routed['invocation_id']} for e in successful_events)
                and successful_events[2]['before'] == successful_events[2]['after']
                and successful_events[2]['before'] is not None and successful_events[2]['before']['state'] == 'closed'
                and successful_events[2]['before']['groups'] == 1 and successful_events[2]['before']['members'] == [routed['invocation_id']]
                and successful_events[1]['before'] is not None
                and successful_events[1]['before'] == successful_events[1]['after']
                and successful_events[1]['before']['state'] == 'open'
                and successful_events[1]['before']['groups'] == 1
                and successful_events[1]['before']['members'] == [routed['invocation_id']],
        }
        report.update(original=original, entries=entries, controller_leases=controller_leases,
                      controller_limits=controller_limits, execution_limits=limits,
                      application_usage={'shared': shared_usage, 'invocations': scopes},
                      tool_events=[{'request_kind': e['request_kind'], 'returned': 'result' in e,
                                    'error_code': e.get('error_code'), 'before': e.get('before'),
                                    'after': e.get('after')} for e in events], identity={'root': root.invocation_id, 'source_group': g0['group_id'],
                      'successor_group': g1['group_id'], 'selected_member': b['invocation_id'],
                      'routed_member': routed['invocation_id'], 'reviewer': r0['invocation_id'], 'next_reviewer': r1['invocation_id']})
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as error:
        report.update(status='failed' if root is not None else 'not_run', stage=stage, error_type=type(error).__name__,
                      entries=entries, controller_leases=controller_leases,
                      tool_events=[{'request_kind': e['request_kind'], 'returned': 'result' in e,
                                    'error_code': e.get('error_code')} for e in events])
    finally:
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
            except Exception as error:
                report['status'] = 'failed'
                report['cleanup_error_type'] = type(error).__name__
        observations.close()
        report['return_failure_files'] = sorted(path.name for path in output.glob('return-failure-*.json'))
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
