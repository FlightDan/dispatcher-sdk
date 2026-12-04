#!/usr/bin/env python3
"""Installed native fixed/keyed service instance, FIFO, workspace and session slice.

An adapter-entry gate places a queue window; it does not prove concurrent
provider processing. This does not claim full Goal acceptance or crash recovery.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time


def load(filename, name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=180)
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--kind', choices=('fixed', 'keyed'), default='fixed')
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300 or not 60 <= args.timeout <= 1200:
        parser.error('isolated interpreter, per-Run budget 30..300 and timeout 60..1200 required')
    output = Path(args.output).absolute()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    for name, variable in (('home', 'HOME'), ('config', 'XDG_CONFIG_HOME'), ('data', 'XDG_DATA_HOME'),
                           ('cache', 'XDG_CACHE_HOME'), ('xdg-state', 'XDG_STATE_HOME')):
        path = output / name
        path.mkdir(mode=0o700)
        os.environ[variable] = str(path)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
              'scope': args.kind + ' service instance, sessions, FIFO and workspace across reopen',
              'limits': 'Adapter-entry gate establishes queued admission only; no provider overlap, dialogue recall, '
                        'crash recovery or full Goal acceptance claim. Private state contains sessions.'}
    app = None
    tools = original_server = None
    attempted = False
    gate, entered = threading.Event(), threading.Event()
    lock, local = threading.Lock(), threading.local()
    entries, calls, results, items = {}, [], {}, {}
    current = [None]
    end = time.time() + args.timeout
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        origin = Path(dispatcher_sdk.__file__).resolve()
        if not origin.is_relative_to(Path(args.expected_site_packages).resolve()) or version('dispatcher-sdk') != '0.8.3':
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': str(origin), 'version': version('dispatcher-sdk'),
                                      'interpreter': sys.executable}
        common = load('verify_agent_control.py', 'service_instance_environment')
        helper = load('verify_agent_mailbox_native.py', 'service_instance_evidence')
        safe = load('verify_agent_cancel_native.py', 'service_instance_safe').safe_snapshot
        agents, native, model, report['environment'] = common.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.tools as tools
        original_server = tools.ToolServer

        class ObservedServer(original_server):
            def __init__(self, declared, dispatch, active, deadline):
                request_id = current[0].store.get(local.invocation_id)['request_id']
                def observed(name, arguments):
                    value = dispatch(name, arguments)
                    if name in ('file_read', 'file_write'):
                        expected = {'one': ('', 'ONE'), 'two': ('ONE', 'ONE TWO'),
                                    'three': ('ONE TWO', 'ONE TWO THREE'), 'other': ('', 'OTHER')}[request_id]
                        event = {'request': request_id, 'tool': name,
                                 'path_matches': arguments.get('path') == 'history.txt',
                                 'content_matches': (value == expected[0] if name == 'file_read'
                                                     else arguments.get('content') == expected[1])}
                        with lock:
                            calls.append(event)
                    return value
                super().__init__(declared, observed, active, deadline)

        class Adapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                name = context.row['request_id']
                lease = context.kernel_context.lease
                predecessor = snapshot(items['one']) if name == 'two' else None
                with lock:
                    entries.setdefault(name, []).append({'invocation_id': request.invocation_id,
                        'deadline': request.deadline, 'budget': context.row['config']['budget'],
                        'sdk_budget': context.kernel_context.budget.to_dict(),
                        'command_deadline_at': context.kernel_context.command.deadline_at,
                        'workspace': str(request.workspace), 'state_dir': str(request.state_dir),
                        'session_on_entry': request.session_id, 'entered': time.monotonic(),
                        'lease': {k: getattr(lease, k) for k in ('execution_id', 'lease_id', 'attempt', 'fence')},
                        'predecessor': None if predecessor is None else safe(predecessor),
                        'predecessor_ordinary': None if predecessor is None else helper.ordinary_success(predecessor)})
                if name == 'one':
                    entered.set()
                    if not gate.wait(max(0, min(end, request.deadline) - time.time())):
                        raise TimeoutError('adapter entry gate expired')
                try:
                    result = native.execute(request, context)
                    with lock:
                        entries[name][-1]['native_version'] = result.metadata.get('opencode_version')
                    return result
                finally:
                    with lock:
                        entries[name][-1]['returned'] = time.monotonic()

        def attach(host):
            current[0] = host
            original = host._execute
            def execute(invocation_id, kernel_context):
                local.invocation_id = invocation_id
                try:
                    return original(invocation_id, kernel_context)
                finally:
                    del local.invocation_id
            host._execute = execute

        def snapshot(item):
            value = helper.snapshot(app, item)
            row = app.store.get(item.invocation_id)
            value['service'] = row['service']
            value['session_id'] = row['session_id']
            command = row['command']
            value['command_deadline_at'] = None if command is None else command.get('deadline_at')
            value['execution_limits'] = (None if command is None else
                app.runtime.kernel.get_execution_limits(command['execution_id']))
            return value

        def wait(item, expected):
            remaining = min(end, item.snapshot['deadline']) - time.time()
            if remaining <= 0:
                raise TimeoutError('original Run deadline elapsed')
            value = item.run.wait(remaining)
            return value == expected

        def settled(item):
            deadline = min(end, item.snapshot['deadline'])
            while True:
                if time.time() >= deadline:
                    raise TimeoutError('original Run deadline elapsed before finish receipt')
                value = snapshot(item)
                if value['finish_receipt'] and value['finish_receipt']['state'] == 'succeeded' and value['service']['state'] == 'settled':
                    return value
                time.sleep(min(.05, max(0, deadline - time.time())))

        tools.ToolServer = ObservedServer
        instance = {'mode': 'fixed'} if args.kind == 'fixed' else {'mode': 'keyed', 'key': 'instance'}
        spec = agents.ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
            'instance': instance, 'mailbox': {'policy': 'queue', 'capacity': 4},
            'files': {'read': ['history.txt'], 'write': ['history.txt']},
            'output': {'required': ['answer'], 'declared': {'answer': 'text'}}}}, defaults={
                'runtime': {'model': model}, 'concurrency': {'application': 3},
                'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}})
        instructions = {
            'one': 'Use file_write to write history.txt exactly ONE. Publish text artifact answer ONE. Reply exactly ONE.',
            'two': 'Read history.txt; it must be ONE. Write it exactly ONE TWO. Publish text artifact answer ONE TWO. Reply exactly TWO.',
            'three': 'Read history.txt; it must be ONE TWO. Write it exactly ONE TWO THREE. Publish text artifact answer ONE TWO THREE. Reply exactly THREE.',
            'other': 'Use file_write to write history.txt exactly OTHER. Publish text artifact answer OTHER. Reply exactly OTHER.'}
        expected_artifact = {'one': 'ONE', 'two': 'ONE TWO', 'three': 'ONE TWO THREE', 'other': 'OTHER'}
        def input_for(name):
            value = {'instructions': instructions[name]}
            if args.kind == 'keyed':
                value['instance'] = 'Y' if name == 'other' else 'X'
            return value
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        attach(app)
        first = app.worker(input_for('one'), request_id='one', session_key='A')
        items['one'] = first
        attempted = True
        first_baseline = snapshot(first)
        if not entered.wait(max(0, min(end, first_baseline['deadline']) - time.time())):
            raise TimeoutError('first entry gate was not reached')
        owner = snapshot(first)
        second = app.worker(input_for('two'), request_id='two', session_key='B')
        queued = snapshot(second)
        with lock:
            queued_entries = len(entries.get('two', []))
        if args.kind == 'keyed':
            other = app.worker(input_for('other'), request_id='other', session_key='C')
            other_baseline = snapshot(other)
            results['other'] = wait(other, 'OTHER')
            other_final = settled(other)
            other_artifact = app.store.artifacts(other.invocation_id).get('answer') == expected_artifact['other']
            other_finished_before_release = not gate.is_set()
        gate.set()
        results['one'] = wait(first, 'ONE')
        results['two'] = wait(second, 'TWO')
        first_final, second_final = settled(first), settled(second)
        first_artifact = app.store.artifacts(first.invocation_id).get('answer') == expected_artifact['one']
        second_artifact = app.store.artifacts(second.invocation_id).get('answer') == expected_artifact['two']
        app.close(timeout=10)
        app = None
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        attach(app)
        with lock:
            count_before = sum(map(len, entries.values()))
        replay = app.worker(input_for('one'), request_id='one', session_key='A')
        results['replay'] = wait(replay, 'ONE')
        replay_snapshot = settled(replay)
        with lock:
            replay_no_entry = count_before == sum(map(len, entries.values()))
        third = app.worker(input_for('three'), request_id='three', session_key='A')
        third_baseline = snapshot(third)
        results['three'] = wait(third, 'THREE')
        third_final = settled(third)
        third_artifact = app.store.artifacts(third.invocation_id).get('answer') == expected_artifact['three']
        final = {'one': first_final, 'two': second_final, 'three': third_final}
        if args.kind == 'keyed':
            final['other'] = other_final
        ids = ('invocation_id', 'run_id', 'deadline', 'frozen_budget')
        def ordinary(name):
            snap, entry = final[name], entries[name][0]
            effect, execution = snap['effect'], snap['execution']
            return (helper.ordinary_success(snap) and entry['invocation_id'] == snap['invocation_id']
                and entry['deadline'] == snap['deadline'] and entry['budget'] == snap['frozen_budget']
                and all(entry['lease'][k] == effect[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
                and all(entry['lease'][k] == execution[k] for k in ('execution_id', 'attempt', 'fence')))
        def saw(name, action):
            return any(x['request'] == name and x['tool'] == action and x['path_matches'] and x['content_matches'] for x in calls)
        def sdk_deadline(name):
            snap, entry = final[name], entries[name][0]
            limits = snap['execution_limits']
            constraints = [] if limits is None or not limits.get('envelope') else limits['envelope'].get('constraints', [])
            command_constraints = [item for item in constraints
                if item.get('origin_id') == 'command:' + snap['command_execution_id']]
            hard = entry['sdk_budget'].get('effective_hard_deadline_at')
            return (limits is not None and limits.get('clock_status') == 'trusted' and
                limits.get('execution_id') == snap['command_execution_id'] and
                limits.get('entry_attempt') == entry['lease']['attempt'] and
                limits.get('entry_fence') == entry['lease']['fence'] and
                entry['command_deadline_at'] == snap['command_deadline_at'] == snap['deadline'] and
                entry['sdk_budget'].get('clock_status') == 'trusted' and
                type(hard) in (int, float) and hard <= snap['deadline'] and bool(constraints) and
                all(type(item.get('deadline_at')) in (int, float) for item in constraints) and
                min(item['deadline_at'] for item in constraints) <= snap['deadline'] and
                len(command_constraints) == 1 and command_constraints[0]['deadline_at'] == snap['deadline'])
        def same_limits(before, after):
            # Clock observations may advance the checkpoint. Identity, entry
            # facts and every inherited cutoff remain the original authority.
            keys = ('execution_id', 'parent_execution_id', 'parent_attempt', 'parent_fence',
                    'depth', 'entry_state', 'entry_attempt', 'entry_fence')
            return (before is not None and after is not None and
                all(before.get(key) == after.get(key) for key in keys) and
                before['envelope']['constraints'] == after['envelope']['constraints'] and
                before['envelope']['started_at'] == after['envelope']['started_at'] and
                after.get('clock_status') == 'trusted')
        a, b, c = (final[x]['service'] for x in ('one', 'two', 'three'))
        report['checks'] = {
            'queued_same_instance_without_execution_or_charge': owner['service']['instance_owner'] == first.invocation_id
                and queued['service']['state'] == 'queued' and queued['service']['instance_id'] == owner['service']['instance_id']
                and queued_entries == 0 and queued['command_execution_id'] is None and queued['effect'] is None
                and not queued['native_operations'] and all(queued['usage'][u]['spent'] == 0 for u in ('agent_calls', 'model_turns')),
            'fifo_files_and_artifacts': all(results[x] for x in ('one', 'two', 'three')) and
                first_artifact and second_artifact and third_artifact and saw('one', 'file_write') and
                saw('two', 'file_read') and saw('two', 'file_write') and saw('three', 'file_read') and saw('three', 'file_write') and
                entries['one'][0]['returned'] <= entries['two'][0]['entered'] and
                entries['two'][0]['predecessor_ordinary'] is True,
            'instance_and_session_scope': bool(a['instance_id'] and a['session_scope_id'] and b['session_scope_id'] and c['session_scope_id']
                and first_final['session_id'] and second_final['session_id'] and third_final['session_id']) and
                a['instance_id'] == b['instance_id'] == c['instance_id'] and
                a['service_id'] == b['service_id'] == c['service_id'] and
                a['config_epoch'] == b['config_epoch'] == c['config_epoch'] and
                a['instance_mode'] == b['instance_mode'] == c['instance_mode'] == args.kind and
                (a['instance_sequence'], b['instance_sequence'], c['instance_sequence']) == (1, 2, 3) and
                a['session_scope_id'] == c['session_scope_id'] != b['session_scope_id'] and
                first_final['session_id'] == third_final['session_id'] == entries['three'][0]['session_on_entry'] != second_final['session_id'] and
                entries['one'][0]['session_on_entry'] is None and entries['two'][0]['session_on_entry'] is None and
                entries['one'][0]['workspace'] == entries['two'][0]['workspace'] == entries['three'][0]['workspace'] and
                entries['one'][0]['state_dir'] == entries['three'][0]['state_dir'] != entries['two'][0]['state_dir'],
            'reopen_exact_replay_without_entry_or_charge': results['replay'] and replay_no_entry and
                all(first_final[k] == replay_snapshot[k] for k in ids) and
                all(first_final[k] == replay_snapshot[k] for k in
                    ('session_id', 'service', 'effect', 'execution', 'finish_receipt', 'native_operations', 'usage',
                     'command_deadline_at')) and
                same_limits(first_final['execution_limits'], replay_snapshot['execution_limits']),
            'sdk_deadlines_do_not_exceed_frozen_agent_deadline': all(sdk_deadline(name) for name in final),
            'exact_native_effects_and_independent_original_budgets': len({x['run_id'] for x in final.values()}) == len(final) and
                set(entries) == set(final) and sum(map(len, entries.values())) == len(final) and
                all(len(entries.get(name, [])) == 1 and entries[name][0]['native_version'] == '1.18.32'
                    and final[name]['request_id'] == name and ordinary(name) for name in final) and
                all(first_final[k] == first_baseline[k] and second_final[k] == queued[k] and third_final[k] == third_baseline[k]
                    for k in ('deadline', 'frozen_budget')) and all(
                    x['frozen_budget']['seconds'] == args.budget and x['frozen_budget']['agent_calls'] == 4 and
                    x['frozen_budget']['model_turns'] == 16 and 0 < x['deadline'] - x['created'] <= args.budget and
                    all(0 <= x['usage'][u]['spent'] <= x['frozen_budget'][u] and
                        x['usage'][u]['reserved'] == 0 and x['usage'][u]['unknown_count'] == 0
                        for u in ('agent_calls', 'model_turns')) for x in final.values()),
        }
        if args.kind == 'keyed':
            other_service = other_final['service']
            report['checks']['keyed_isolation_and_independent_dispatch'] = (
                results['other'] and other_artifact and saw('other', 'file_write') and other_finished_before_release and
                other_service['instance_mode'] == 'keyed' and other_service['instance_key'] == 'Y' and
                a['instance_key'] == b['instance_key'] == c['instance_key'] == 'X' and
                other_service['instance_id'] != a['instance_id'] and other_service['instance_sequence'] == 1 and
                other_service['service_id'] == a['service_id'] and other_service['config_epoch'] == a['config_epoch'] and
                other_service['session_scope_id'] not in (a['session_scope_id'], b['session_scope_id']) and
                bool(other_final['session_id']) and other_final['session_id'] not in (first_final['session_id'], second_final['session_id']) and
                entries['other'][0]['session_on_entry'] is None and
                entries['other'][0]['workspace'] != entries['one'][0]['workspace'] and
                entries['other'][0]['state_dir'] != entries['one'][0]['state_dir'] and
                entries['other'][0]['returned'] <= entries['one'][0]['returned'] and
                all(other_final[k] == other_baseline[k] for k in ('deadline', 'frozen_budget')))
        report.update(snapshots=[safe(final[name]) for name in final],
                      sdk_deadlines={name: {'command_deadline_at': value['command_deadline_at'],
                                            'execution_limits': value['execution_limits']} for name, value in final.items()},
                      service_bindings=[{'invocation_id': final[name]['invocation_id'],
                          'session_id': final[name]['session_id'],
                          **{key: final[name]['service'][key] for key in
                             ('instance_id', 'instance_mode', 'instance_key', 'service_id', 'session_scope_id', 'instance_sequence', 'config_epoch')}}
                          for name in final],
                      queue=safe(queued), entries=entries, tool_events=calls, results=results)
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report.update(status='failed' if attempted else 'not_run', error_type=type(exc).__name__,
                      entries=entries, tool_events=calls)
    finally:
        gate.set()
        if tools is not None and original_server is not None:
            tools.ToolServer = original_server
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
            except Exception as exc:
                report.update(status='failed', cleanup_error_type=type(exc).__name__)
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
