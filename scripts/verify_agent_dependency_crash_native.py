#!/usr/bin/env python3
"""Controlled pre-admission dependency crash and same-state recovery probe.

Runs an installed candidate with real OpenCode in private test state. The fault
occurs after the consumer command is staged and before SDK admission or event
acknowledgement. External containment must complete before the same host state
is reopened. It does not prove crash recovery after dispatch or full G04.
"""
from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

HERE = Path(__file__).resolve().parent
ROOT_INPUT = 'Use artifact_publish name=answer value=SEED_NATIVE. Use only SDK dispatcher tools. Reply DONE.'
REQUEST = 'native-dependency-crash'
FAULT_EXIT = 42
BUDGET = {'seconds': 240, 'agent_calls': 8, 'model_turns': 48}


class VerificationError(RuntimeError):
    pass


def require(value, code):
    if not value:
        raise VerificationError(code)


def load_helper(name, filename):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def preflight(args):
    require(sys.flags.isolated and sys.prefix != sys.base_prefix, 'isolated virtual environment required')
    selected = Path(args.sdk_package_dir).resolve(strict=True)
    require(not selected.is_relative_to(HERE.parent), 'source checkout package rejected')
    require(selected.is_relative_to(Path(sys.prefix).resolve()), 'package outside selected environment')
    import dispatcher_sdk
    from dispatcher_sdk.agents import application, dependency_delivery, dependency_producer, dependency_host, opencode
    require(Path(dispatcher_sdk.__file__).resolve().parent == selected, 'SDK package mismatch')
    require(all(selected in Path(m.__file__).resolve().parents for m in
                (application, dependency_delivery, dependency_producer, dependency_host, opencode)),
            'SDK module mismatch')
    require(importlib.metadata.version('dispatcher-sdk') == args.sdk_version, 'SDK version mismatch')
    executable = Path(args.opencode).resolve(strict=True)
    require(executable.is_file() and os.access(executable, os.X_OK), 'OpenCode unavailable')
    return selected


def spec_for(agents, model):
    defaults = {'runtime': {'model': model}, 'budget': dict(BUDGET),
                'output': {'required': ['answer'], 'declared': {'answer': 'text'}}}
    return agents.ApplicationSpec({'seed': {},
        'fast': {'inputs': {'seed': {'ref': 'seed.artifacts.answer'}, 'instructions':
            'Use artifact_publish name=answer value=FAST_NATIVE. Use only SDK dispatcher tools. Reply DONE.'}},
        'slow': {'inputs': {'seed': {'ref': 'seed.artifacts.answer'}, 'instructions':
            'Use artifact_publish name=answer value=SLOW_NATIVE. Use only SDK dispatcher tools. Reply DONE.'}},
        'consumer': {'inputs': {'left': {'ref': 'fast.artifacts.answer'}, 'right': {'ref': 'slow.artifacts.answer'},
            'instructions': 'Read left and right in this input; concatenate their exact values with a vertical bar. Use artifact_publish name=answer with that concatenation. Use only SDK dispatcher tools. Reply DONE.'}}}, defaults=defaults)


def rows_evidence(app, run_id, helper):
    result = {}
    operation_ids = set()
    raw_rows = app.store.run_rows(run_id)
    require(len(raw_rows) == 4 and len({row['invocation_id'] for row in raw_rows}) == 4 and
            {row['agent'] for row in raw_rows} == {'seed', 'fast', 'slow', 'consumer'},
            'graph cardinality mismatch')
    for row in raw_rows:
        fact = helper.evidence(app, row['invocation_id'])
        effect, ops = fact['effect'], fact['native_operations']
        ids = [op.get('operation_id') for op in ops]
        require(all(type(identifier) is str and bool(identifier) for identifier in ids) and
                len(ids) == len(set(ids)) and not (operation_ids & set(ids)),
                'native operation identity missing or duplicated')
        operation_ids.update(ids)
        result[row['agent']] = {'invocation_id': row['invocation_id'], 'run_id': row['run_id'],
            'state': row['state'], 'deadline': row['deadline'], 'command': row['command'],
            'bindings': row['bindings'], 'input': row['input'], 'kernel': fact['kernel'], 'effect': effect,
            'artifact_versions': [v['version'] for v in fact['artifact_history']],
            'answer_matches': bool(fact['artifact_history']) and fact['artifact_history'][-1]['value'] ==
                {'seed': 'SEED_NATIVE', 'fast': 'FAST_NATIVE', 'slow': 'SLOW_NATIVE',
                 'consumer': 'FAST_NATIVE|SLOW_NATIVE'}.get(row['agent']),
            'native_count': len(ops), 'native_operation_ids': ids, 'native_exact_cleaned': bool(effect) and bool(ops) and
                all(helper.exact_cleaned(op, effect, row['invocation_id'], row['deadline']) for op in ops)}
    return result


def worker(args):
    selected = preflight(args)
    helper = load_helper('_crash_helper', 'verify_agent_commit_faults.py')
    env = load_helper('_control_helper', 'verify_agent_control.py')
    agents, adapter, model, _ = env.native_environment(args.opencode, args.model, args.provider_resources)
    from dispatcher_sdk.agents.host import AgentServer
    from dispatcher_sdk.agents import dependency_delivery as delivery, dependency_host as dh, dependency_producer as producer
    state = Path(args.state)
    slow_gate = threading.Event()
    entries_lock = threading.Lock()
    entries = []
    class Adapter:
        def capabilities(self):
            return adapter.capabilities()
        def execute(self, request, context):
            with entries_lock:
                entries.append({'agent': request.agent, 'invocation_id': request.invocation_id})
                helper.write(state / ('entries-' + args.worker + '.json'), entries)
            if args.worker == 'fault' and request.agent == 'slow':
                while not slow_gate.wait(.05):
                    if context.cancelled() or time.time() >= request.deadline:
                        raise TimeoutError('slow gate deadline')
            return adapter.execute(request, context)
    server = AgentServer(spec_for(agents, model), state_dir=state, adapter=Adapter())
    app = server.app
    if args.worker == 'fault':
        # Release slow only after fast's real consumer-scope receipt is acked.
        def release_slow():
            while not server.stopping.wait(.05):
                try:
                    root = app.store.by_request(REQUEST)
                    if root is None:
                        continue
                    fast = [r for r in app.store.run_rows(root['run_id']) if r['agent'] == 'fast' and r['state'] == 'succeeded']
                    if len(fast) != 1:
                        continue
                    with app.store.transaction() as db:
                        receipt = delivery.inspect_receipt(db, producer.event_id_for(fast[0]['invocation_id']),
                                                           producer.target_scope(root['run_id'], 'consumer'))
                    if receipt and receipt['acknowledged']:
                        slow_gate.set()
                        return
                except Exception:
                    continue
        threading.Thread(target=release_slow, daemon=True).start()
        original = app.store.stage
        def stage(invocation_id, command, revision):
            original(invocation_id, command, revision)
            row = app.store.get(invocation_id)
            if row['agent'] != 'consumer':
                return
            # No SDK admission occurs until this wrapper returns to _submit.
            try:
                root = app.store.get(row['root_invocation_id'])
                rows = rows_evidence(app, row['run_id'], helper)
                require(set(rows) == {'seed', 'fast', 'slow', 'consumer'}, 'graph mismatch')
                event = producer.event_id_for(rows['slow']['invocation_id'])
                scope = producer.target_scope(row['run_id'], 'consumer')
                with app.store.transaction() as db:
                    receipt = delivery.inspect_receipt(db, event, scope)
                admit = app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + invocation_id)
                usage = app.invocation(root['invocation_id']).run.usage
                with entries_lock:
                    entry_snapshot = list(entries)
                require(receipt and receipt['consumed'] and not receipt['acknowledged'] and
                        receipt['outcome']['node']['invocation_id'] == invocation_id, 'receipt boundary mismatch')
                require(row['state'] == 'staged' and row['command'] == command and
                        command['execution_id'] == 'agent:' + invocation_id and
                        command['deadline_at'] == row['deadline'] == root['deadline'] and admit is None,
                        'staged command boundary mismatch')
                require(rows['consumer']['kernel'] is None and rows['consumer']['effect'] is None and
                        rows['consumer']['native_count'] == 0 and
                        not any(e['agent'] == 'consumer' for e in entry_snapshot), 'consumer already dispatched')
                require(root['deadline'] == root['created'] + BUDGET['seconds'] and
                        all(root['config']['budget'].get(k) == v for k, v in BUDGET.items()) and
                        all(usage[unit]['run_id'] == row['run_id'] and usage[unit]['deadline'] == root['deadline'] and
                            usage[unit]['allowance'] == BUDGET[unit] for unit in ('agent_calls', 'model_turns')),
                        'budget mismatch')
                for role in ('seed', 'fast', 'slow'):
                    fact = rows[role]
                    effect, kernel = fact['effect'], fact['kernel']
                    require(fact['state'] == 'succeeded' and fact['answer_matches'] and kernel and
                            kernel['state'] == 'succeeded' and kernel['result_status'] == 'succeeded' and
                            effect and effect['state'] == 'committed' and
                            effect['effect_id'] == 'runtime:' + fact['invocation_id'] and
                            effect['execution_id'] == 'agent:' + fact['invocation_id'] and
                            isinstance(effect['lease_id'], str) and bool(effect['lease_id']) and
                            all(effect[k] == kernel[k] for k in ('execution_id', 'attempt', 'fence')) and
                            fact['native_count'] == 1 and fact['native_exact_cleaned'],
                            'producer effect evidence mismatch')
                for role, field, value in (('fast', 'left', 'FAST_NATIVE'), ('slow', 'right', 'SLOW_NATIVE')):
                    fact = rows[role]
                    matching = [b for b in row['bindings'] if b.get('agent') == role and
                                b.get('member') == 'artifacts.answer' and b.get('path') == [field]]
                    require(fact['state'] == 'succeeded' and fact['answer_matches'] and
                            fact['kernel'] and fact['kernel']['state'] == 'succeeded' and
                            fact['effect'] and fact['effect']['state'] == 'committed' and
                            fact['native_count'] == 1 and fact['native_exact_cleaned'] and len(matching) == 1 and
                            matching[0]['invocation_id'] == fact['invocation_id'] and
                            matching[0]['version'] == fact['artifact_versions'][-1] and
                            row['input'][field] == value, 'producer evidence mismatch')
                helper.write(state / 'fault.json', {'window_observed': True, 'run_id': row['run_id'],
                    'root_id': root['invocation_id'], 'consumer_id': invocation_id, 'event_id': event,
                    'scope': scope, 'epoch': app._dependency_epoch, 'receipt': receipt,
                    'command': command, 'deadline': root['deadline'], 'budgets': usage,
                    'rows': rows, 'entries': entry_snapshot, 'sdk_origin': str(selected),
                    'admit_absent': True})
            except BaseException as error:
                helper.write(state / 'fault-error.json', {'error_type': type(error).__name__})
                os._exit(98)
            os._exit(FAULT_EXIT)
        app.store.stage = stage
    else:
        fault = json.loads((state / 'fault.json').read_text())
        with app.store.transaction() as db:
            receipt = delivery.inspect_receipt(db, fault['event_id'], fault['scope'])
        require(app._dependency_epoch != fault['epoch'] and receipt and receipt['consumed'] and
                not receipt['acknowledged'] and receipt['owner'] is None and
                receipt['outcome'] == fault['receipt']['outcome'], 'reopen epoch mismatch')
        helper.write(state / 'reopen.json', {'epoch': app._dependency_epoch, 'receipt': receipt})
        original_consume = dh.consume_target
        def consume(app_arg, event_id, scope, owner, token, *, epoch):
            result = original_consume(app_arg, event_id, scope, owner, token, epoch=epoch)
            if event_id == fault['event_id'] and scope == fault['scope']:
                helper.write(state / 'replay.json', {'event_id': event_id, 'scope': scope, 'owner': owner,
                    'epoch': epoch, 'generation': token.generation, 'lease_id': token.lease_id,
                    'first_consumption': result['first_consumption'], 'outcome': result['outcome']})
            return result
        dh.consume_target = consume
        def inspect_final():
            while not server.stopping.wait(.1):
                try:
                    rows = rows_evidence(app, fault['run_id'], helper)
                    with app.store.transaction() as db:
                        receipt = delivery.inspect_receipt(db, fault['event_id'], fault['scope'])
                    if not (receipt and receipt['acknowledged'] and 'consumer' in rows and
                            rows['consumer']['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required')):
                        continue
                    run = app.orchestrator.get_run(fault['run_id'])
                    if run['state'] not in ('succeeded', 'failed', 'cancelled', 'recovery_required'):
                        continue
                    usage = app.invocation(fault['root_id']).run.usage
                    with entries_lock:
                        observed_entries = list(entries)
                    helper.write(state / 'final.json', {'rows': rows, 'receipt': receipt, 'run_state': run['state'],
                        'budgets': usage, 'entries': observed_entries})
                    return
                except Exception:
                    continue
        threading.Thread(target=inspect_final, daemon=True).start()
    server.serve_forever()
    return 0


def supervisor_evidence(process, output):
    """Fail closed on any missing, ambiguous or unsuccessful containment report."""
    try:
        records = [json.loads(line) for line in output.splitlines()]
    except (TypeError, ValueError):
        records = []
    valid = (process.returncode == 0 and len(records) == 1 and
             type(records[0]) is dict and records[0].get('cleanup_confirmed') is True)
    return {'pid': process.pid, 'returncode': process.returncode,
            'records': records, 'cleanup_confirmed': valid}


def verify(args):
    helper = load_helper('_crash_evidence', 'verify_agent_commit_faults.py')
    from dispatcher_sdk.agents.host import AgentClient
    output = Path(args.output).absolute()
    require(output.parent.is_dir() and not output.exists(), 'output must be new with existing parent')
    output.mkdir(mode=0o700)
    state = output / 'state'
    state.mkdir(mode=0o700)
    report = {'status': 'incomplete', 'stage': 'preflight', 'checks': {}, 'facts': {},
        'scope': 'controlled process exit after durable consumer command and before SDK admission and acknowledgement',
        'limits': ['Not a crash after dispatch, lost committed ack response, OS reboot, or full G04 acceptance.',
                   'Fault hook affects timing; SDK cleanup receipts do not independently prove process-tree cleanup.',
                   'Test state may contain provider/model data; package path/version do not prove artifact provenance.']}
    report_path = output / 'report.json'
    def save():
        helper.write(report_path, report)
    save()
    supervisors = []
    try:
        selected = preflight(args)
        report['facts']['environment'] = {'sdk_package': str(selected), 'sdk_version': args.sdk_version,
                                          'interpreter': sys.executable, 'opencode': str(Path(args.opencode).resolve())}
        overall_end = time.monotonic() + 300
        original_deadline = None
        def until(predicate):
            while time.monotonic() < overall_end and (original_deadline is None or time.time() < original_deadline):
                value = predicate()
                if value:
                    return value
                time.sleep(.1)
            raise TimeoutError('original run or verifier deadline reached')
        def launch(mode):
            cmd = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', mode,
                   '--state', str(state), '--sdk-package-dir', str(selected), '--sdk-version', args.sdk_version,
                   '--opencode', args.opencode, '--model', args.model]
            if args.provider_resources:
                cmd += ['--provider-resources', args.provider_resources]
            controller_fd = os.pidfd_open(os.getpid())
            try:
                process = subprocess.Popen([sys.executable, '-I', str(HERE / 'agent_fault_supervisor.py'),
                    '--controller-fd', str(controller_fd), '--cleanup-seconds', '7', '--exit-grace', '5', '--', *cmd],
                    pass_fds=(controller_fd,), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, text=True)
            finally:
                os.close(controller_fd)
            supervisors.append(process)
            until(lambda: (state / 'agent-host.json').exists() or process.poll() is not None)
            require(process.poll() is None, 'host failed before publication')
            return process
        def wait_supervisor(process):
            # Do not start another owner while containment outcome is unknown.
            remaining = min(overall_end - time.monotonic(),
                            original_deadline - time.time() if original_deadline is not None else 300)
            require(remaining > 0, 'no time left for containment')
            out, _ = process.communicate(timeout=remaining)
            records = [json.loads(line) for line in out.splitlines()]
            require(process.returncode == 0 and len(records) == 1 and records[0].get('cleanup_confirmed') is True,
                    'process tree cleanup unconfirmed')
            return records[0]
        report['stage'] = 'fault_host'; save()
        first = launch('fault')
        client = AgentClient(state)
        root = client.submit('seed', ROOT_INPUT, request_id=REQUEST)
        original_deadline = client.status(invocation_id=root['invocation_id'])['deadline']
        report['facts']['submitted'] = root
        report['facts']['original_deadline'] = original_deadline
        report['stage'] = 'await_fault'; save()
        fault_supervision = wait_supervisor(first)
        report['facts']['fault_supervision'] = fault_supervision
        require(fault_supervision['root_exit'] == FAULT_EXIT, 'fault host did not exit at boundary')
        fault = json.loads((state / 'fault.json').read_text())
        report['facts']['fault'] = fault
        require(fault['window_observed'] and fault['root_id'] == root['invocation_id'] and
                fault['run_id'] == root['run_id'] and fault['deadline'] == original_deadline and
                fault['sdk_origin'] == str(selected), 'fault marker mismatch')
        report['checks']['fault_boundary_and_tree_cleanup'] = True
        report['stage'] = 'reopen'; save()
        # Exact test-owned descriptor belongs to the confirmed exited host.
        (state / 'agent-host.json').unlink(missing_ok=True)
        second = launch('recover')
        reopened = json.loads((state / 'reopen.json').read_text())
        report['facts']['reopen'] = reopened
        client = AgentClient(state)
        replay_root = client.submit('seed', ROOT_INPUT, request_id=REQUEST)
        report['facts']['replayed_request'] = replay_root
        require(replay_root['invocation_id'] == fault['root_id'] and replay_root['run_id'] == fault['run_id'],
                'root replay identity mismatch')
        def final_ready():
            if second.poll() is not None:
                raise RuntimeError('recovery host exited before result')
            return (state / 'final.json').exists() and (state / 'replay.json').exists()
        until(final_ready)
        final = json.loads((state / 'final.json').read_text())
        replay = json.loads((state / 'replay.json').read_text())
        report['facts']['replay'] = replay
        report['facts']['final'] = final
        rows, before = final['rows'], fault['rows']
        receipt = final['receipt']
        report['checks']['same_scoped_delivery_replayed'] = (
            replay['event_id'] == fault['event_id'] and replay['scope'] == fault['scope'] and
            replay['epoch'] == reopened['epoch'] != fault['epoch'] and replay['first_consumption'] is False and
            replay['outcome'] == fault['receipt']['outcome'] == receipt['outcome'] and
            receipt['acknowledged'] and receipt['ack_epoch'] == replay['epoch'] and
            receipt['ack_generation'] == replay['generation'] and receipt['ack_lease_id'] == replay['lease_id'] and
            receipt['ack_owner'] == replay['owner'])
        report['checks']['same_consumer_command_and_bindings'] = (
            set(rows) == set(before) == {'seed', 'fast', 'slow', 'consumer'} and
            len({rows[role]['invocation_id'] for role in rows}) == 4 and
            len({before[role]['invocation_id'] for role in before}) == 4 and
            rows['consumer']['invocation_id'] == fault['consumer_id'] and
            rows['consumer']['command'] == fault['command'] and
            rows['consumer']['bindings'] == before['consumer']['bindings'] and
            rows['consumer']['input'] == before['consumer']['input'] and
            rows['consumer']['deadline'] == fault['deadline'])
        report['checks']['producers_unchanged'] = all(
            all(rows[role][k] == before[role][k] for k in
                ('invocation_id', 'run_id', 'deadline', 'command', 'bindings', 'kernel', 'effect',
                 'artifact_versions', 'answer_matches', 'native_count', 'native_operation_ids', 'native_exact_cleaned'))
            for role in ('seed', 'fast', 'slow'))
        consumer = rows['consumer']
        report['checks']['consumer_one_execution_and_cleaned'] = (
            consumer['state'] == 'succeeded' and consumer['answer_matches'] and consumer['artifact_versions'] and
            consumer['kernel'] and consumer['kernel']['state'] == 'succeeded' and
            consumer['effect'] and consumer['effect']['state'] == 'committed' and
            consumer['native_count'] == 1 and consumer['native_exact_cleaned'] and
            consumer['effect']['effect_id'] == 'runtime:' + fault['consumer_id'] and
            consumer['effect']['execution_id'] == 'agent:' + fault['consumer_id'] and
            isinstance(consumer['effect']['lease_id'], str) and bool(consumer['effect']['lease_id']) and
            consumer['effect']['attempt'] == 1 and consumer['effect']['fence'] == 1 and
            all(consumer['effect'].get(k) == consumer['kernel'].get(k) for k in ('execution_id', 'attempt', 'fence')) and
            final['entries'] == [{'agent': 'consumer', 'invocation_id': fault['consumer_id']}] and
            sorted(e['agent'] for e in fault['entries']) == ['fast', 'seed', 'slow'])
        report['checks']['budget_and_run'] = (
            final['run_state'] == 'succeeded' and final['budgets']['agent_calls']['allowance'] == 8 and
            final['budgets']['agent_calls']['spent'] == 4 and final['budgets']['model_turns']['allowance'] == 48 and
            0 < final['budgets']['model_turns']['spent'] <= 48 and
            all(final['budgets'][u]['allowance'] == fault['budgets'][u]['allowance'] and
                final['budgets'][u]['run_id'] == fault['run_id'] and
                final['budgets'][u]['deadline'] == fault['budgets'][u]['deadline'] == fault['deadline'] and
                final['budgets'][u]['spent'] >= fault['budgets'][u]['spent'] for u in ('agent_calls', 'model_turns')))
        require(all(report['checks'].values()), 'recovery checks failed')
        report['stage'] = 'closing'; save()
        client.stop(timeout=10)
        final_supervision = wait_supervisor(second)
        report['facts']['recovery_supervision'] = final_supervision
        require(final_supervision['root_exit'] == 0, 'recovery host did not close cleanly')
        report['checks']['recovery_tree_cleanup'] = True
        report['status'] = 'controlled_crash_passed'
        report['stage'] = 'closed'
    except BaseException as error:
        report['failed_stage'] = report['stage']
        report['stage'] = 'failed'
        report['error_type'] = type(error).__name__
        report['error_frames'] = []
        tb = error.__traceback__
        while tb is not None:
            report['error_frames'].append({'file': Path(tb.tb_frame.f_code.co_filename).name,
                                           'function': tb.tb_frame.f_code.co_name, 'line': tb.tb_lineno})
            tb = tb.tb_next
        if type(error) is VerificationError:
            # Codes originate exclusively from fixed strings in this verifier.
            report['error_code'] = str(error)
    finally:
        report['facts']['final_supervisors'] = []
        for process in supervisors:
            if process.poll() is None:
                process.terminate()  # requests the supervisor's owned-tree cleanup
            try:
                out, _ = process.communicate(timeout=15)
                evidence = supervisor_evidence(process, out)
                report['facts']['final_supervisors'].append(evidence)
                if not evidence['cleanup_confirmed']:
                    report['status'] = 'incomplete_cleanup'
            except subprocess.TimeoutExpired:
                report['facts']['final_supervisors'].append({'pid': process.pid, 'cleanup_confirmed': False,
                                                              'supervisor_may_remain_active': True})
                report['status'] = 'incomplete_cleanup'
        save()
    return 0 if report['status'] == 'controlled_crash_passed' else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output')
    parser.add_argument('--state', help=argparse.SUPPRESS)
    parser.add_argument('--worker', choices=('fault', 'recover'), help=argparse.SUPPRESS)
    parser.add_argument('--sdk-package-dir', required=True)
    parser.add_argument('--sdk-version', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources')
    args = parser.parse_args()
    os.umask(0o077)
    if args.worker:
        require(args.state is not None and args.output is None, 'worker requires private state')
        return worker(args)
    require(args.output is not None and args.state is None, 'output required')
    return verify(args)


if __name__ == '__main__':
    raise SystemExit(main())
