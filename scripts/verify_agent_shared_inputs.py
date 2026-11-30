#!/usr/bin/env python3
"""Installed-wheel, real-model shared input and file-artifact verification.

The host changes the source file at consumer adapter entry to place the test
boundary. All producer/consumer model requests and tool calls remain real.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import sys
import threading
import time

ORIGINAL = 'ORIGINAL_SHARED_INPUT'
CHANGED = 'CHANGED_AFTER_SNAPSHOT'


def write(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + '.tmp-' + str(os.getpid()))
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as output:
        json.dump(value, output, allow_nan=False)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)


def environment(args):
    if not sys.flags.isolated:
        raise RuntimeError('launch with an isolated interpreter (-I)')
    path = Path(__file__).resolve().with_name('verify_agent_control.py')
    spec = importlib.util.spec_from_file_location('agent_native_environment', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(args.opencode, args.model, args.provider_resources)


def run(args, output):
    agents, adapter, model, environment_facts = environment(args)
    from dispatcher_sdk.agents.application import AgentExecutionError
    import dispatcher_sdk.agents.tools as tools
    shared, state = output / 'shared', output / 'state'
    shared.mkdir(mode=0o700)
    source = shared / 'input.txt'
    source.write_text(ORIGINAL, encoding='utf-8')
    events, entries, lock = [], [], threading.Lock()
    facts = {'environment': environment_facts, 'checks': {}, 'events': events,
             'scope': 'real model and real tool calls; source mutation at consumer adapter entry is a host test boundary'}
    status = 'not_run'
    original_server = tools.ToolServer

    class ObservedToolServer(original_server):
        def __init__(self, declared, dispatch, active, deadline):
            def observe(name, arguments):
                event = {'tool': name}
                if name in ('file_read', 'file_list', 'file_write'):
                    event['path_kind'] = ('source' if arguments.get('path') == str(source) else
                                          'shared_directory' if arguments.get('path') == str(shared) else 'other')
                if name == 'artifact_publish':
                    event['artifact_name'] = arguments.get('name') if arguments.get('name') in ('shared', 'answer') else 'other'
                try:
                    result = dispatch(name, arguments)
                except Exception as exc:
                    event.update(outcome='error', error_type=type(exc).__name__)
                    with lock:
                        events.append(event)
                    raise
                event['outcome'] = 'returned'
                if name == 'file_read':
                    event['read_original'] = result == ORIGINAL
                if name == 'file_list':
                    event['source_listed'] = isinstance(result, list) and 'input.txt' in result
                with lock:
                    events.append(event)
                return result
            super().__init__(declared, observe, active, deadline)

    class MutatingAdapter:
        def capabilities(self):
            return adapter.capabilities()

        def execute(self, request, context):
            event = {'agent': request.agent, 'invocation_id': request.invocation_id}
            if request.agent == 'consumer':
                event['bound_original'] = isinstance(request.input, dict) and request.input.get('source') == ORIGINAL
                event['source_before_mutation_original'] = source.read_text(encoding='utf-8') == ORIGINAL
                source.write_text(CHANGED, encoding='utf-8')
                event['source_after_mutation_changed'] = source.read_text(encoding='utf-8') == CHANGED
            with lock:
                entries.append(event)
            return adapter.execute(request, context)

    spec = agents.ApplicationSpec({
        'producer': {'files': {'shared_read': [str(shared)]},
                     'output': {'required': ['shared'], 'declared': {'shared': {'type': 'file'}}}},
        'consumer': {'access': {'read_artifacts': ['producer']}, 'inputs': {'source': {'ref': 'producer.artifacts.shared'},
            'instructions': 'Read the source input value and publish that exact string as artifact answer. Reply DONE.'}},
    }, defaults={'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 32},
                 'output': {'required': ['answer'], 'declared': {'answer': 'text'}}})
    prompt = ('Use SDK tools only. Call file_read with path ' + str(source) +
              '. Call file_list with path ' + str(shared) +
              '. Attempt file_write to path ' + str(source) + ' with content DENIED; it must be rejected. '
              'Then call artifact_publish with name shared and value ' + str(source) + '. Reply DONE.')
    tools.ToolServer = ObservedToolServer
    app = None
    try:
        app = agents.AgentApp(spec, state_dir=state, adapter=MutatingAdapter(), shared_roots=[shared])
        root = app.producer(prompt, request_id='native-shared-inputs')
        try:
            root.run.wait(args.timeout)
        except TimeoutError:
            facts['error_type'] = 'TimeoutError'
            return status, facts
        except AgentExecutionError as exc:
            facts['error_type'] = type(exc).__name__
            facts['terminal_state'] = exc.snapshot.get('state')
            return 'failed', facts
        rows = app.store.run_rows(root.run.run_id)
        by_role = {row['agent']: row for row in rows}
        facts['entries'] = entries
        facts['invocations'] = []
        for row in rows:
            snap = app.runtime.kernel.get(row['command']['execution_id'])
            limit = app.runtime.kernel.get_execution_limits(row['command']['execution_id'])
            effect = app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
            ops = app.native_ownership.for_invocation(row['invocation_id'])
            facts['invocations'].append({'agent': row['agent'], 'invocation_id': row['invocation_id'],
                'run_id': row['run_id'], 'deadline': row['deadline'], 'state': row['state'],
                'execution': {'execution_id': snap.execution_id, 'state': snap.state,
                    'attempt': snap.attempt, 'fence': snap.fence,
                    'result_status': None if snap.result is None else snap.result.status},
                'controller_parent': None if limit is None else {k: limit[k] for k in
                    ('parent_execution_id', 'parent_attempt', 'parent_fence')},
                'effect': {k: getattr(effect, k) for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'state')},
                'native_operations': ops, 'bindings': row['bindings']})
        controller = app.store.controller(root.run.run_id)
        controller_execution = None if controller is None else controller['command']['execution_id']
        facts['controller_execution_id'] = controller_execution
        if controller_execution is not None:
            controller_snap = app.runtime.kernel.get(controller_execution)
            facts['controller'] = {'execution_id': controller_snap.execution_id, 'state': controller_snap.state,
                'attempt': controller_snap.attempt, 'fence': controller_snap.fence}
        facts['run_id'] = root.run.run_id
        facts['usage'] = {unit: root.run.usage[unit]['spent'] for unit in ('agent_calls', 'model_turns')}
        producer, consumer = by_role.get('producer'), by_role.get('consumer')
        checks = facts['checks']
        checks['exact_invocations'] = len(rows) == 2 and set(by_role) == {'producer', 'consumer'}
        checks['source_read'] = any(e['tool'] == 'file_read' and e.get('path_kind') == 'source' and
                                    e.get('outcome') == 'returned' and e.get('read_original') for e in events)
        checks['source_listed'] = any(e['tool'] == 'file_list' and e.get('path_kind') == 'shared_directory' and
                                      e.get('outcome') == 'returned' and e.get('source_listed') for e in events)
        checks['write_denied'] = any(e['tool'] == 'file_write' and e.get('path_kind') == 'source' and
                                     e.get('outcome') == 'error' and e.get('error_type') == 'PermissionError' for e in events)
        checks['producer_published'] = any(e['tool'] == 'artifact_publish' and e.get('artifact_name') == 'shared' and
                                           e.get('outcome') == 'returned' for e in events)
        checks['mutation_and_binding'] = any(e['agent'] == 'consumer' and e.get('bound_original') and
            e.get('source_before_mutation_original') and e.get('source_after_mutation_changed') for e in entries)
        checks['same_run_and_deadline'] = bool(producer and consumer and all(row['run_id'] == root.run.run_id and
            row['deadline'] <= producer['deadline'] for row in rows))
        checks['file_snapshot'] = bool(producer and consumer and
            app.store.artifact_history(producer['invocation_id'], 'shared') == [{'version': 1, 'step': 0, 'value': ORIGINAL}] and
            app.store.artifacts(consumer['invocation_id']).get('answer') == ORIGINAL and any(
                binding.get('invocation_id') == producer['invocation_id'] and binding.get('member') == 'artifacts.shared'
                and binding.get('version') == 1 for binding in consumer['bindings']))
        checks['all_successful'] = all(item['state'] == 'succeeded' and item['execution']['state'] == 'succeeded' and
            item['execution']['result_status'] == 'succeeded' and item['effect']['state'] == 'committed' and
            item['controller_parent'] is not None and item['controller_parent']['parent_execution_id'] == controller_execution
            and (item['controller_parent']['parent_attempt'], item['controller_parent']['parent_fence']) ==
                (facts.get('controller', {}).get('attempt'), facts.get('controller', {}).get('fence'))
            for item in facts['invocations'])
        def exact_cleanup(item):
            effect, execution = item['effect'], item['execution']
            if any(effect.get(k) != execution.get(k) for k in ('execution_id', 'attempt', 'fence')):
                return False
            ops = item['native_operations']
            if len(ops) != 1:
                return False
            op = ops[0]
            receipt = op.get('receipt') or {}
            identity = {'invocation_id': item['invocation_id'], 'deadline': item['deadline'],
                        **{k: effect[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')}}
            return (op.get('state') == 'cleaned' and receipt.get('tree_cleanup') == 'confirmed' and
                    receipt.get('operation_id') == op.get('operation_id') and
                    all(op.get(k) == v and receipt.get(k) == v for k, v in identity.items()))
        checks['exact_native_cleanup'] = bool(facts['invocations']) and all(map(exact_cleanup, facts['invocations']))
        checks['usage'] = facts['usage']['agent_calls'] == 2 and facts['usage']['model_turns'] >= 2
        status = 'passed' if all(checks.values()) else 'failed'
        return status, facts
    except Exception as exc:
        facts['error_type'] = type(exc).__name__
        return status, facts
    finally:
        if app is not None:
            try:
                app.close()
                facts['app_cleanup'] = 'closed'
            except Exception as exc:
                facts['app_cleanup'] = 'unknown'
                facts['app_cleanup_error_type'] = type(exc).__name__
        tools.ToolServer = original_server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--timeout', type=int, default=330)
    args = parser.parse_args()
    if not 30 <= args.budget <= 900 or not 30 <= args.timeout <= 1200:
        parser.error('budget or timeout outside bounds')
    output = Path(args.output).resolve()
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    report = {'status': 'not_run', 'platform': platform.platform(), 'python': sys.version.split()[0]}
    try:
        report['status'], report['facts'] = run(args, output)
        if report['status'] == 'passed' and report['facts'].get('app_cleanup') != 'closed':
            report['status'] = 'failed'
    except Exception as exc:
        report['error_type'] = type(exc).__name__
    write(output / 'report.json', report)
    return int(report['status'] != 'passed')


if __name__ == '__main__':
    sys.exit(main())
