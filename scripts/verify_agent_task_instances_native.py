#!/usr/bin/env python3
"""Installed-wheel, real OpenCode task instance and session acceptance.

A host adapter-entry gate places queue and independence windows; it does not
replace model output, SDK effects, or cleanup. It does not establish concurrent
provider processing. Run only after review with isolated candidate Python.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import secrets
import sys
import threading
import time


def helper(filename, name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def save(path, document):
    tmp = path.with_name(path.name + '.tmp-' + str(os.getpid()))
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as output:
        json.dump(document, output, allow_nan=False)
        output.flush()
        os.fsync(output.fileno())
    os.replace(tmp, path)


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def run(args, directory, kind):
    if not sys.flags.isolated:
        raise RuntimeError('isolated interpreter required')
    common = helper('verify_agent_control.py', 'agent_native_environment')
    evidence = helper('verify_agent_mailbox_native.py', 'agent_mailbox_evidence')
    agents, native, model, environment = common.native_environment(args.opencode, args.model, args.provider_resources)
    import dispatcher_sdk.agents.tools as tools
    original_server = tools.ToolServer
    gate, entered = threading.Event(), threading.Event()
    lock = threading.Lock()
    entries, entry_counts, tool_events = {}, {}, []
    execution_local = threading.local()
    current_app = [None]
    predecessors = {}
    checks, facts = {}, {'environment': environment, 'checks': {}, 'kind': kind,
        'gate_scope': 'host adapter entry for first invocation; real execution follows release',
        'concurrency_limit': 'independent dispatch only; no claim of concurrent provider processing'}
    deadline = time.time() + args.timeout
    class ObservedAdapter:
        @property
        def host_tools_revision(self):
            return native.host_tools_revision
        def validate_configuration(self, config):
            return native.validate_configuration(config)
        def capabilities(self):
            return native.capabilities()
        def execute(self, request, context):
            request_id = context.row['request_id']
            prior = predecessors.get(request_id)
            before = None if prior is None else evidence.snapshot(current_app[0], prior)
            if before is not None:
                before['task'] = current_app[0].store.get(prior.invocation_id)['task']
            with lock:
                entry_counts[request_id] = entry_counts.get(request_id, 0) + 1
                entries[request_id] = {'invocation_id': request.invocation_id, 'at': time.monotonic(),
                    'workspace': str(request.workspace), 'state_dir': str(request.state_dir),
                    'session_on_entry': request.session_id, 'predecessor': before}
            if request_id == 'one':
                entered.set()
                if not gate.wait(max(.01, min(deadline, request.deadline) - time.time())):
                    raise TimeoutError('adapter entry gate expired')
            try:
                return native.execute(request, context)
            finally:
                with lock:
                    entries[request_id]['returned'] = time.monotonic()
    adapter = ObservedAdapter()
    role = {'instance': {'mode': 'fixed'}, 'session': {'mode': 'keyed', 'key': 'thread'}} if kind == 'fixed' else {
        'instance': {'mode': 'keyed', 'key': 'instance'}, 'session': {'mode': 'new'}}
    role.update({'files': {'read': ['history.txt'], 'write': ['history.txt']},
                 'output': {'required': ['answer'], 'declared': {'answer': 'text'}}})
    spec = agents.ApplicationSpec({'worker': role}, defaults={'runtime': {'model': model},
        'concurrency': {'application': 3}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 24}})
    inputs = {
        'one': {'thread': 'A', 'instance': 'X', 'instructions':
            'Use file_write to write history.txt with exactly ONE. Publish text artifact answer with value ONE. Reply exactly ONE.'},
        'two': {'thread': 'B', 'instance': 'Y', 'instructions':
            ('Use file_read on history.txt; it must be ONE. Then file_write history.txt exactly ONE TWO. '
             'Publish artifact answer with value ONE TWO. Reply exactly TWO.') if kind == 'fixed' else
            'Use file_write to write history.txt exactly OTHER. Publish artifact answer with value OTHER. Reply exactly OTHER.'},
        'three': {'thread': 'A', 'instance': 'X', 'instructions':
            ('Use file_read on history.txt; it must be ONE TWO. Then file_write history.txt exactly ONE TWO THREE. '
             'Publish artifact answer with value ONE TWO THREE. Reply exactly THREE.') if kind == 'fixed' else
            'Use file_read on history.txt; it must be ONE. Then write history.txt exactly ONE THREE. Publish artifact answer with value ONE THREE. Reply exactly THREE.'},
        'four': {'thread': 'A', 'instance': 'X', 'instructions':
            'Use file_read on history.txt; it must be ONE TWO THREE. Then write history.txt exactly ONE TWO THREE FOUR. '
            'Publish artifact answer with value ONE TWO THREE FOUR. Reply exactly FOUR.'}}
    expected_output = {'one': 'ONE', 'two': 'TWO' if kind == 'fixed' else 'OTHER', 'three': 'THREE', 'four': 'FOUR'}
    challenge = None
    if kind == 'fixed':
        # A fresh dialogue-only challenge tests actual history consumption;
        # stable session IDs or a shared file alone cannot prove this.
        challenge = secrets.token_hex(12)
        inputs['one']['instructions'] += (' Remember this dialogue-only challenge: ' + challenge +
            '. Do not write it to files or artifacts, and do not include it in this response.')
        for name, prefix in (('three', 'THREE'), ('four', 'FOUR')):
            inputs[name]['instructions'] = inputs[name]['instructions'].replace(
                'Reply exactly ' + prefix + '.',
                'Recall the dialogue-only challenge from our first exchange and reply exactly ' + prefix +
                '- followed by that challenge. The challenge is not in any file or artifact.')
            expected_output[name] = prefix + '-' + challenge
    expected_artifact = {'one': 'ONE', 'two': 'ONE TWO' if kind == 'fixed' else 'OTHER',
                         'three': 'ONE TWO THREE' if kind == 'fixed' else 'ONE THREE', 'four': 'ONE TWO THREE FOUR'}
    expected_read = {'two': 'ONE' if kind == 'fixed' else None,
                     'three': 'ONE TWO' if kind == 'fixed' else 'ONE', 'four': 'ONE TWO THREE'}
    class ObservedToolServer(original_server):
        def __init__(self, declared, dispatch, active, tool_deadline):
            invocation_id = execution_local.invocation_id
            request_id = current_app[0].store.get(invocation_id)['request_id']
            def observed(name, arguments):
                result = dispatch(name, arguments)
                if name in ('file_read', 'file_write'):
                    event = {'request_id': request_id, 'name': name,
                             'outcome': 'returned',
                             'history_path': arguments.get('path') == 'history.txt',
                             'challenge_absent': challenge is None or challenge not in str(
                                 result if name == 'file_read' else arguments.get('content', '')),
                             'matches': (result == expected_read.get(request_id) if name == 'file_read'
                                         else arguments.get('content') == expected_artifact.get(request_id))}
                    with lock:
                        tool_events.append(event)
                return result
            super().__init__(declared, observed, active, tool_deadline)
    def observe_execution(host):
        original_execute = host._execute
        def execute(invocation_id, kernel_context):
            execution_local.invocation_id = invocation_id
            try:
                return original_execute(invocation_id, kernel_context)
            finally:
                del execution_local.invocation_id
        host._execute = execute
    state = directory / (kind + '-state')
    app = None
    instances = {}
    baselines = {}
    attempted = False
    def snap(item):
        value = evidence.snapshot(app, item)
        row = app.store.get(item.invocation_id)
        value['task'] = row['task']
        value['session_id'] = row['session_id']
        value['artifact_matches'] = app.store.artifacts(item.invocation_id).get('answer') == expected_artifact[row['request_id']]
        return value
    def call(name):
        item = app.worker(inputs[name], request_id=name)
        instances[name] = item
        baselines[name] = snap(item)
        return item
    def wait(item, name):
        try:
            result = item.run.wait(max(.01, deadline - time.time()))
            return {'returned': True, 'output_matches': result == expected_output[name]}
        except Exception as exc:
            return {'returned': False, 'error_type': type(exc).__name__}
    try:
        tools.ToolServer = ObservedToolServer
        app = agents.AgentApp(spec, state_dir=state, adapter=adapter)
        current_app[0] = app
        observe_execution(app)
        first = call('one')
        attempted = True
        if not entered.wait(max(.01, min(first.snapshot['deadline'], deadline) - time.time())):
            facts['limitation'] = 'first adapter-entry window not observed'
            return 'not_run', facts
        facts['owner_at_gate'] = snap(first)
        second = call('two')
        if kind == 'fixed':
            third = call('three')
            predecessors['two'] = first
            predecessors['three'] = second
            facts['queued'] = {'two': snap(second), 'three': snap(third)}
            q2, q3 = facts['queued']['two'], facts['queued']['three']
            checks['single_owner_and_fifo_queue'] = (facts['owner_at_gate']['task']['owner'] == first.invocation_id and
                q2['task']['state'] == q3['task']['state'] == 'queued' and
                q2['task']['instance_id'] == q3['task']['instance_id'] == facts['owner_at_gate']['task']['instance_id'] and
                q2['task']['sequence'] < q3['task']['sequence'])
            checks['no_queued_charge_or_execution'] = all(x['command_execution_id'] is None and x['effect'] is None and
                not x['stable_execution_present'] and not x['native_operations'] and
                all(x['usage'][u]['spent'] == 0 for u in ('agent_calls', 'model_turns')) for x in (q2, q3))
            gate.set()
            waits = {name: wait(item, name) for name, item in instances.items()}
        else:
            # Other instance must complete its real request while X remains at
            # the host gate. This proves independent dispatch, not provider overlap.
            other_wait = wait(second, 'two')
            checks['other_instance_finishes_while_first_gated'] = other_wait['returned'] and not gate.is_set()
            third = call('three')
            facts['queued'] = {'three': snap(third)}
            q3 = facts['queued']['three']
            checks['same_instance_queued_uncharged'] = (q3['task']['state'] == 'queued' and
                q3['task']['instance_id'] == facts['owner_at_gate']['task']['instance_id'] and
                q3['command_execution_id'] is None and q3['effect'] is None and not q3['stable_execution_present'] and
                not q3['native_operations'] and all(q3['usage'][u]['spent'] == 0 for u in ('agent_calls', 'model_turns')))
            predecessors['three'] = first
            gate.set()
            waits = {'two': other_wait, 'one': wait(first, 'one'), 'three': wait(third, 'three')}
        final = {name: snap(item) for name, item in instances.items()}
        facts['first_phase'] = {'waits': waits, 'rows': final, 'entries': dict(entries)}
        checks['ordinary_execution_and_finish'] = all(evidence.ordinary_success(value) for value in final.values())
        checks['fixed_outputs_and_artifacts'] = all(waits[name].get('output_matches') and final[name]['artifact_matches'] for name in final)
        if kind == 'fixed':
            checks['dialogue_history_consumed'] = bool(waits['three'].get('output_matches'))
            checks['challenge_absent_from_file_calls'] = all(event['challenge_absent'] for event in tool_events)
        checks['independent_runs'] = len({row['run_id'] for row in final.values()}) == 3
        checks['queued_deadlines_and_budgets_unchanged'] = all(
            final[name]['deadline'] == item['deadline'] and final[name]['frozen_budget'] == item['frozen_budget']
            for name, item in baselines.items())
        checks['exactly_one_adapter_entry_each'] = all(entry_counts.get(name) == 1 for name in final)
        checks['instance_session_behavior'] = (
            final['one']['task']['instance_id'] == final['three']['task']['instance_id'] and
            all(nonempty(final[name]['session_id']) and nonempty(final[name]['task']['session_scope_id'])
                for name in final) and
            ((final['one']['task']['instance_id'] == final['two']['task']['instance_id'] and
              entries['one']['session_on_entry'] is None and entries['two']['session_on_entry'] is None and
              final['one']['session_id'] == final['three']['session_id'] == entries['three']['session_on_entry'] and
              final['one']['session_id'] != final['two']['session_id'] and
              final['one']['task']['session_scope_id'] == final['three']['task']['session_scope_id'] != final['two']['task']['session_scope_id'] and
              entries['one']['workspace'] == entries['two']['workspace'] == entries['three']['workspace'] and
              entries['one']['state_dir'] == entries['three']['state_dir'] != entries['two']['state_dir']) if kind == 'fixed' else
             (final['one']['task']['instance_id'] != final['two']['task']['instance_id'] and
              len({final[name]['session_id'] for name in final}) == 3 and
              all(entries[name]['session_on_entry'] is None for name in final) and
              len({final[name]['task']['session_scope_id'] for name in final}) == 3 and
              entries['one']['workspace'] == entries['three']['workspace'] != entries['two']['workspace'])))
        checks['ordered_dispatch_after_cleanup'] = all(entries.get(name, {}).get('predecessor') is not None and
            entries[name]['predecessor']['task']['state'] == 'settled' and
            evidence.ordinary_success(entries[name]['predecessor'], require_finish=False) for name in predecessors)
        checks['actual_file_calls'] = all(any(event['request_id'] == name and event['name'] == 'file_write' and
            event['outcome'] == 'returned' and event['history_path'] and event['matches'] for event in tool_events) and
            (expected_read.get(name) is None or any(event['request_id'] == name and event['name'] == 'file_read' and
             event['outcome'] == 'returned' and event['history_path'] and event['matches'] for event in tool_events)) for name in final)
        checks['workspace_effect'] = (Path(entries['three']['workspace']) / 'history.txt').read_text(encoding='utf-8') == expected_artifact['three']
        if kind == 'fixed':
            original = final['three']
            app.close(timeout=10)
            app = None
            app = agents.AgentApp(spec, state_dir=state, adapter=adapter)
            current_app[0] = app
            observe_execution(app)
            replay_count = entry_counts['three']
            replay = app.worker(inputs['three'], request_id='three')
            replay_before = snap(replay)
            replay_wait = wait(replay, 'three')
            replay_after = snap(replay)
            checks['replay_unchanged_after_reopen'] = (replay.invocation_id == original['invocation_id'] and
                nonempty(replay_before['session_id']) and nonempty(replay_before['task']['session_scope_id']) and
                replay_before['run_id'] == original['run_id'] and replay_before['deadline'] == original['deadline'] and
                replay_before['frozen_budget'] == original['frozen_budget'] and replay_before['usage'] == original['usage'] and
                replay_before['native_operations'] == original['native_operations'] == replay_after['native_operations'] and
                all(replay_before[k] == original[k] == replay_after[k] for k in
                    ('command_execution_id', 'execution', 'effect', 'finish_receipt', 'session_id', 'task')) and
                replay_wait['output_matches'] and entries['three']['invocation_id'] == original['invocation_id'] and
                entry_counts['three'] == replay_count)
            predecessors['four'] = replay
            fourth = call('four')
            fourth_wait = wait(fourth, 'four')
            fourth_final = snap(fourth)
            facts['reopen'] = {'replay': replay_after, 'fourth': fourth_final, 'fourth_wait': fourth_wait}
            checks['fourth_continuation'] = (fourth_wait.get('output_matches') and fourth_final['artifact_matches'] and
                evidence.ordinary_success(fourth_final) and fourth_final['task']['instance_id'] == original['task']['instance_id'] and
                nonempty(fourth_final['session_id']) and nonempty(fourth_final['task']['session_scope_id']) and
                fourth_final['task']['session_scope_id'] == original['task']['session_scope_id'] == replay_before['task']['session_scope_id'] and
                fourth_final['session_id'] == original['session_id'] == entries['four']['session_on_entry'] and
                fourth_final['deadline'] == baselines['four']['deadline'] and
                fourth_final['frozen_budget'] == baselines['four']['frozen_budget'] and entry_counts['four'] == 1 and
                entries['four']['workspace'] == entries['three']['workspace'] and
                entries['four']['state_dir'] == entries['three']['state_dir'] and
                fourth_final['run_id'] not in {row['run_id'] for row in final.values()} and
                entries['four']['predecessor']['task']['state'] == 'settled' and
                evidence.ordinary_success(entries['four']['predecessor'], require_finish=False) and
                all(any(event['request_id'] == 'four' and event['name'] == name and event['outcome'] == 'returned' and event['history_path'] and event['matches']
                        for event in tool_events) for name in ('file_read', 'file_write')) and
                (Path(entries['four']['workspace']) / 'history.txt').read_text(encoding='utf-8') == expected_artifact['four'])
            checks['dialogue_history_after_reopen'] = bool(fourth_wait.get('output_matches'))
            checks['challenge_absent_from_file_calls'] = all(event['challenge_absent'] for event in tool_events)
        facts['entries'] = entries
        facts['tool_events'] = tool_events
        facts['checks'] = checks
        return ('passed' if checks and all(checks.values()) else 'failed'), facts
    except Exception as exc:
        facts['error_type'] = type(exc).__name__
        facts['checks'] = checks
        facts['entries'] = entries
        if app is not None:
            facts['last_rows'] = {}
            for name, item in instances.items():
                try:
                    facts['last_rows'][name] = snap(item)
                except Exception as error:
                    facts['last_rows'][name] = {'invocation_id': item.invocation_id, 'error_type': type(error).__name__}
        return ('failed' if attempted else 'not_run'), facts
    finally:
        gate.set()
        if app is not None:
            try:
                app.close(timeout=10)
                facts['app_cleanup'] = 'closed'
            except Exception as exc:
                facts['app_cleanup'] = 'unknown'
                facts['app_cleanup_error_type'] = type(exc).__name__
        tools.ToolServer = original_server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--timeout', type=int, default=330)
    parser.add_argument('--case', choices=('all', 'fixed', 'keyed'), default='all')
    args = parser.parse_args()
    if not 30 <= args.budget <= 900 or not 30 <= args.timeout <= 1200:
        parser.error('budget or timeout outside bounds')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {'platform': platform.platform(), 'python': sys.version.split()[0], 'cases': {}}
    for kind in ('fixed', 'keyed'):
        if args.case not in ('all', kind):
            continue
        try:
            status, facts = run(args, output, kind)
            if status == 'passed' and facts.get('app_cleanup') != 'closed':
                status = 'failed'
            report['cases'][kind] = {'status': status, 'facts': facts}
        except Exception as exc:
            report['cases'][kind] = {'status': 'not_run', 'error_type': type(exc).__name__}
        save(output / 'report.json', report)
    return int(any(case['status'] != 'passed' for case in report['cases'].values()))


if __name__ == '__main__':
    sys.exit(main())
