#!/usr/bin/env python3
"""Installed-wheel crash windows before SDK submission, with real model work.

B faults after root intent commit; D faults after successor intent commit. No
model output or provider credentials are written to the evidence. The host
lock provides the fault-placement boundary; this is not concurrency evidence.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import threading
import time

ROOT_INPUT = 'Use artifact_publish name=answer value=COMMIT_PRODUCER. Use only SDK dispatcher tools. Reply DONE.'
INSTRUCTIONS = ('Read the source value in INPUT. Use artifact_publish name=answer with that exact value. '
                'Use only SDK dispatcher tools. Reply DONE.')


def write(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + '.tmp-' + str(os.getpid()) + '-' + str(threading.get_ident()))
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as out:
        json.dump(value, out, allow_nan=False)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def environment(args):
    if not sys.flags.isolated:
        raise RuntimeError('launch with an isolated interpreter (-I)')
    path = Path(__file__).resolve().with_name('verify_agent_control.py')
    spec = importlib.util.spec_from_file_location('agent_native_environment', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(args.opencode, args.model, args.provider_resources)


def effect_facts(app, invocation):
    try:
        effect = app.runtime.kernel.get_effect('runtime:' + invocation)
    except KeyError:
        return None
    return {key: getattr(effect, key) for key in
            ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'state', 'name',
             'recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')}


def kernel_facts(app, execution):
    from dispatcher_sdk.execution_kernel import ExecutionNotFoundError
    try:
        snapshot = app.runtime.kernel.get(execution)
    except ExecutionNotFoundError:
        return None
    return {'execution_id': snapshot.execution_id, 'state': snapshot.state,
            'attempt': snapshot.attempt, 'fence': snapshot.fence,
            'result_status': None if snapshot.result is None else snapshot.result.status}


def operations(app, invocation):
    # Public ledger reads exclude the receipt authentication capability.
    return app.native_ownership.for_invocation(invocation)


def exact_cleaned(operation, effect, invocation, deadline):
    receipt = operation.get('receipt') or {}
    identity = {'invocation_id': invocation, 'deadline': deadline}
    identity.update({key: effect.get(key) for key in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')})
    return (operation.get('state') == 'cleaned' and receipt.get('tree_cleanup') == 'confirmed'
            and receipt.get('operation_id') == operation.get('operation_id')
            and all(operation.get(k) == v and receipt.get(k) == v for k, v in identity.items()))


def evidence(app, invocation):
    row = app.store.get(invocation)
    # Preserve only structured failure identifiers, never provider error text.
    failure = ((row.get('result') or {}).get('value') or {}).get('failure') or {}
    command = row.get('command')
    execution = 'agent:' + invocation if command is None else command['execution_id']
    return {'invocation_id': invocation, 'run_id': row['run_id'], 'deadline': row['deadline'],
            'agent': row['agent'], 'state': row['state'], 'command_present': command is not None,
            'failure': {key: failure[key] for key in ('code', 'type') if key in failure},
            'kernel': kernel_facts(app, execution), 'effect': effect_facts(app, invocation),
            'native_operations': operations(app, invocation), 'bindings': row['bindings'],
            'artifact_history': app.store.artifact_history(invocation, 'answer')}


def consumption_evidence(app, producer, successor):
    from dispatcher_sdk.agents.dependency_producer import event_id_for, target_scope
    from dispatcher_sdk.agents.dependency_delivery import inspect_receipt
    event_id = event_id_for(producer['invocation_id'])
    scope = target_scope(successor['run_id'], successor['agent'])
    with app.store.transaction(_read_only=True) as db:
        receipt = inspect_receipt(db, event_id, scope)
    return {'event_id': event_id, 'scope': scope, 'receipt': receipt}


def worker(args):
    agents, adapter, model, _ = environment(args)
    from dispatcher_sdk.agents.host import AgentServer
    from dispatcher_sdk.orchestrator import OrchestrationError
    definitions = {'producer': {}}
    if args.case == 'D':
        definitions['consumer'] = {'inputs': {'source': {'ref': 'producer.artifacts.answer'},
                                               'instructions': INSTRUCTIONS}}
    config = agents.ApplicationSpec(definitions, defaults={
        'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': args.model_turns},
        'output': {'required': ['answer'], 'declared': {'answer': 'text'}}})
    server = AgentServer(config, state_dir=args.state, adapter=adapter)
    app, state = server.app, Path(args.state)
    marker = state / 'fault.json'
    if args.mode == 'fault' and args.case == 'B':
        original = app.store.accept
        def accept(*values, **kwargs):
            row = original(*values, **kwargs)
            if row['request_id'] != 'commit-fault':
                return row
            try:
                app.orchestrator.get_run(row['run_id'])
                run_absent = False
            except OrchestrationError as exc:
                if str(exc) != 'unknown run':
                    raise
                run_absent = True
            item = evidence(app, row['invocation_id'])
            plan = app.store.plan(row['run_id'])
            proved = (run_absent and plan is not None and not plan['closed'] and
                      plan['root_invocation_id'] == row['invocation_id'] and not item['command_present'] and
                      item['kernel'] is None and item['effect'] is None and not item['native_operations'])
            write(marker, {'window_observed': proved, 'sdk_run_absent': run_absent,
                           'plan_present': plan is not None, 'root': item})
            os._exit(41)
        app.store.accept = accept
    if args.mode == 'fault' and args.case == 'D':
        # _submit is reached after the dependency transaction has committed
        # the successor and its consumption receipt. Intercepting node() would
        # observe an uncommitted row when the planner supplies its writer db.
        original = app._submit
        def submit(successor):
            if successor['agent'] != 'consumer':
                return original(successor)
            producer = evidence(app, successor['root_invocation_id'])
            child = evidence(app, successor['invocation_id'])
            consumption = consumption_evidence(app, producer, child)
            receipt = consumption['receipt'] or {}
            consumed_node = (receipt.get('outcome') or {}).get('node') or {}
            effect = producer['effect'] or {}
            versions = producer['artifact_history']
            bindings = child['bindings'] or []
            bound = any(item.get('invocation_id') == producer['invocation_id'] and
                        item.get('member') == 'artifacts.answer' and item.get('version') == 1
                        for item in bindings)
            exact = [op for op in producer['native_operations'] if exact_cleaned(op, effect, producer['invocation_id'], producer['deadline'])]
            proved = (producer['state'] == 'succeeded' and producer['kernel'] is not None and
                      producer['kernel']['state'] == 'succeeded' and producer['kernel']['result_status'] == 'succeeded' and
                      effect.get('state') == 'committed' and effect.get('name') == 'agent.runtime' and
                      all(effect.get(key) == producer['kernel'].get(key) for key in ('execution_id', 'attempt', 'fence')) and
                      all(effect.get(key) is None for key in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')) and
                      len(exact) == len(producer['native_operations']) == 1 and
                      versions == [{'version': 1, 'step': 0, 'value': 'COMMIT_PRODUCER'}] and bound and
                      successor['input'].get('source') == 'COMMIT_PRODUCER' and not child['command_present'] and
                      child['kernel'] is None and child['effect'] is None and not child['native_operations'] and
                      receipt.get('consumed') is True and receipt.get('acknowledged') is False and
                      consumed_node.get('invocation_id') == child['invocation_id'] and
                      consumed_node.get('bindings') == child['bindings'])
            write(marker, {'window_observed': proved, 'producer': producer, 'successor': child,
                           'consumption': consumption,
                           'source_bound_correctly': bound and successor['input'].get('source') == 'COMMIT_PRODUCER'})
            os._exit(42)
        app._submit = submit
    if args.mode == 'recover':
        def inspect():
            while not server.stopping.wait(.25):
                try:
                    root = app.store.by_request('commit-fault')
                    if root is None:
                        continue
                    rows = app.store.run_rows(root['run_id'])
                    facts = [evidence(app, row['invocation_id']) for row in rows]
                    run = app.orchestrator.get_run(root['run_id'])
                    usage = app.invocation(root['invocation_id']).run.usage
                    consumption = None
                    if args.case == 'D':
                        by_agent = {row['agent']: row for row in facts}
                        if 'consumer' in by_agent:
                            consumption = consumption_evidence(app, by_agent['producer'], by_agent['consumer'])
                    write(state / 'recovery.json', {'run_id': root['run_id'], 'run_state': run['state'],
                        'usage': {'agent_calls': usage['agent_calls']['spent']},
                        'budget_usage': usage, 'consumption': consumption, 'rows': facts})
                except Exception:
                    pass
        threading.Thread(target=inspect, daemon=True).start()
    server.serve_forever()


def run_case(args, case):
    from dispatcher_sdk.agents.host import AgentClient
    state = Path(args.output) / ('case-' + case.lower())
    state.mkdir(mode=0o700)
    descriptor, marker = state / 'agent-host.json', state / 'fault.json'
    deadline = time.monotonic() + args.timeout
    processes = []
    result = {'status': 'not_run', 'checks': {}, 'facts': {}}
    def until(predicate):
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.1)
        return None
    def launch(mode):
        command = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', mode,
                   '--case', case, '--state', str(state), '--opencode', args.opencode,
                   '--budget', str(args.budget), '--timeout', str(args.timeout),
                   '--model-turns', str(args.model_turns)]
        if args.model:
            command += ['--model', args.model]
        if args.provider_resources:
            command += ['--provider-resources', args.provider_resources]
        process = subprocess.Popen(command, cwd=state, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        processes.append(process)
        if not until(lambda: descriptor.exists() or process.poll() is not None) or process.poll() is not None:
            raise RuntimeError('host startup not observed')
        return process
    try:
        fault = launch('fault')
        client = AgentClient(state)
        try:
            client.submit('producer', ROOT_INPUT, request_id='commit-fault')
        except Exception:
            pass  # B exits within submit; D normally returns before its later fault.
        if not until(lambda: fault.poll() is not None):
            return result
        result['facts']['fault_exit'] = fault.returncode
        if fault.returncode != (41 if case == 'B' else 42) or not marker.exists():
            return result
        before = json.loads(marker.read_text())
        result['facts']['fault'] = before
        if not before.get('window_observed'):
            result['facts']['window'] = 'not_observed'
            return result
        root_before = before['root'] if case == 'B' else before['producer']
        descriptor.unlink(missing_ok=True)  # Exact fault process exited.
        recovered = launch('recover')
        client = AgentClient(state)
        replay = client.submit('producer', ROOT_INPUT, request_id='commit-fault')
        result['facts']['replay'] = replay
        result['checks']['same_root_and_run'] = (replay['invocation_id'] == root_before['invocation_id']
                                                   and replay['run_id'] == root_before['run_id'])
        def finished():
            path = state / 'recovery.json'
            if not path.exists():
                return None
            value = json.loads(path.read_text())
            result['facts']['recovery'] = value
            if (case == 'D' and value['run_state'] == 'succeeded' and
                    not ((value.get('consumption') or {}).get('receipt') or {}).get('acknowledged')):
                return None
            return value if value['run_state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required') else None
        after = until(finished)
        if after is None:
            return result
        rows = {row['agent']: row for row in after['rows']}
        root = rows.get('producer') or {}
        result['checks']['run_succeeded'] = after['run_state'] == 'succeeded'
        result['checks']['exact_invocations'] = (len(after['rows']) == (1 if case == 'B' else 2) and
            set(rows) == ({'producer'} if case == 'B' else {'producer', 'consumer'}))
        result['checks']['unchanged_deadline'] = root.get('deadline') == root_before['deadline']
        result['checks']['agent_calls'] = after['usage']['agent_calls'] == (1 if case == 'B' else 2)
        turns = after['budget_usage']['model_turns']
        result['checks']['original_model_budget'] = (
            turns['allowance'] == args.model_turns and
            turns['deadline'] == root_before['deadline'] and
            0 <= turns['spent'] <= args.model_turns)
        result['checks']['producer_artifact'] = root.get('artifact_history') == [
            {'version': 1, 'step': 0, 'value': 'COMMIT_PRODUCER'}]
        def valid_operation(row):
            effect, ops = row.get('effect') or {}, row.get('native_operations') or []
            kernel = row.get('kernel') or {}
            return (effect.get('state') == 'committed' and effect.get('name') == 'agent.runtime'
                    and kernel.get('state') == 'succeeded' and kernel.get('result_status') == 'succeeded'
                    and all(effect.get(k) == kernel.get(k) for k in ('execution_id', 'attempt', 'fence'))
                    and len(ops) == 1 and exact_cleaned(ops[0], effect, row['invocation_id'], row['deadline']))
        result['checks']['one_producer_effect_and_cleanup'] = valid_operation(root)
        if case == 'D':
            child, original = rows.get('consumer') or {}, before['successor']
            prior = before['consumption']
            current = after.get('consumption') or {}
            receipt = current.get('receipt') or {}
            result['checks']['consumption_replayed_and_acknowledged'] = (
                current.get('event_id') == prior['event_id'] and current.get('scope') == prior['scope'] and
                receipt.get('consumed') is True and receipt.get('acknowledged') is True and
                receipt.get('outcome') == prior['receipt']['outcome'] and
                receipt.get('generation', 0) > prior['receipt']['generation'])
            result['checks']['successor_identity_and_bindings'] = (child.get('invocation_id') == original['invocation_id']
                and child.get('run_id') == original['run_id'] and child.get('deadline') == original['deadline']
                and child.get('bindings') == original['bindings'])
            result['checks']['successor_result'] = (child.get('state') == 'succeeded' and
                child.get('artifact_history') == [{'version': 1, 'step': 0, 'value': 'COMMIT_PRODUCER'}]
                and valid_operation(child))
            result['checks']['producer_not_rerun'] = (root.get('kernel') == root_before['kernel'] and
                root.get('effect') == root_before['effect'] and root.get('native_operations') == root_before['native_operations'])
        result['checks']['host_alive'] = recovered.poll() is None
        result['status'] = 'passed' if all(result['checks'].values()) else 'failed'
    except Exception as exc:
        result['facts']['error_type'] = type(exc).__name__
    finally:
        result['facts']['teardown'] = []
        for process in processes:
            kind, forced = 'already_exited', False
            if process.poll() is None:
                kind = 'abrupt_sigterm'
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    kind, forced = 'forced_sigkill', True
                    process.kill()
                    process.wait(timeout=10)
            result['facts']['teardown'].append({'pid': process.pid, 'exit_code': process.returncode,
                'kind': kind, 'forced': forced, 'remaining_native_cleanup': 'unknown'})
        descriptor.unlink(missing_ok=True)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output')
    parser.add_argument('--case', choices=('B', 'D', 'all'), default='all')
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--model-turns', type=int, default=32)
    parser.add_argument('--worker', choices=('fault', 'recover'))
    parser.add_argument('--state')
    args = parser.parse_args()
    if not (30 <= args.timeout <= 1800 and 30 <= args.budget <= 900
            and 1 <= args.model_turns <= 32):
        parser.error('timeout, budget or model-turns outside bounded range')
    if args.worker:
        args.mode = args.worker
        if not args.state or args.case not in ('B', 'D'):
            parser.error('worker requires state and a single case')
        worker(args)
        return 0
    if not args.output:
        parser.error('--output is required')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {'platform': platform.platform(), 'python': sys.version.split()[0],
              'cases': {key: {'status': 'not_run'} for key in ('B', 'D')},
              'limits': {'seconds': args.budget, 'model_turns': args.model_turns,
                         'observer_timeout': args.timeout}}
    try:
        _, _, _, report['environment'] = environment(args)
        for case in ('B', 'D'):
            if args.case in ('all', case):
                report['cases'][case] = run_case(args, case)
                write(output / 'report.json', report)
    except Exception as exc:
        report['environment_error_type'] = type(exc).__name__
    write(output / 'report.json', report)
    selected = ('B', 'D') if args.case == 'all' else (args.case,)
    return int(any(report['cases'][case]['status'] != 'passed' for case in selected))


if __name__ == '__main__':
    sys.exit(main())
