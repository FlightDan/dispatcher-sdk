#!/usr/bin/env python3
"""Installed native missing-cleanup-receipt restart probe; private test state.

The injected guard receipt failure occurs only after the real guard reports
that its descendant cleanup returned true. The test barrier is instrumentation,
not cleanup authority. This probe does not prove whole-Goal acceptance.
"""
from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import time
import traceback

HERE = Path(__file__).resolve().parent
IDENTITY = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')


def load(name):
    spec = importlib.util.spec_from_file_location('cleanup_probe_' + name.replace('.', '_'), HERE / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def installed(expected):
    if not sys.flags.isolated:
        raise RuntimeError('isolated interpreter required')
    import dispatcher_sdk
    from importlib.metadata import version
    origin = Path(dispatcher_sdk.__file__).resolve()
    if not origin.is_relative_to(Path(expected).resolve()) or version('dispatcher-sdk') != '0.8.2':
        raise RuntimeError('unexpected installed SDK')
    return {'module': str(origin), 'version': version('dispatcher-sdk'), 'interpreter': sys.executable}


def append(path, value):
    data = (json.dumps(value, allow_nan=False, separators=(',', ':')) + '\n').encode()
    fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
    try:
        if os.write(fd, data) != len(data):
            raise OSError('partial instrumentation record')
        os.fsync(fd)
    finally:
        os.close(fd)


def guard(args):
    installed(args.expected_site_packages)
    from dispatcher_sdk.agents import native_guard
    fault = load('verify_agent_native_faults.py')
    def withhold(operation):
        # Called by unmodified guard only after _cleanup returned true. This
        # record is deliberately not signed and never reaches the ledger.
        fault.write(Path(args.state) / 'guard-withheld.json', {
            'operation_id': operation['operation_id'],
            **{key: operation[key] for key in IDENTITY},
            'test_observation': 'cleanup_returned_true_receipt_withheld'})
        raise OSError('injected receipt failure')
    native_guard._receipt = withhold
    sys.argv = ['guard', *args.guard_args]
    return native_guard.main()


def observe_worker_exit(args, run):
    """Keep safe failure locations without changing the worker's exception."""
    try:
        return run(args)
    except Exception as exc:
        try:
            from dispatcher_sdk.agents.application import _failure_locations
            load('verify_agent_native_faults.py').write(
                Path(args.state) / ('worker-exit-' + str(os.getpid()) + '.json'), {
                    'mode': args.worker,
                    'failure_locations': _failure_locations(exc),
                })
        except Exception:
            pass
        raise


def proxy_cleanup_failure(owner, elapsed):
    """Read bounded ownership facts after refusal; never infer cleanup."""
    facts = {'elapsed_seconds': elapsed, 'observed_at': time.time()}
    if not owner._condition.acquire(blocking=False):
        return {**facts, 'ownership_snapshot': 'lock_unavailable'}
    try:
        facts['counts'] = {name: len(getattr(owner, name)) for name in (
            '_io_threads', '_handler_requests', '_requests', '_connections',
            '_connection_closers', '_connection_close_pending', '_response_acquisitions')}
        facts['flags'] = {name: getattr(owner, name) for name in (
            '_closed', '_server_stopped', '_accept_pending', '_connection_acquisitions')}
        facts['connection_error_types'] = sorted({type(e).__name__
            for e in owner._connection_close_errors.values()})[:8]
        workers = [('io', t) for t in owner._io_threads]
        workers += [('handler', t) for t in owner._handler_requests]
        workers += [('closer', t) for t in owner._connection_closers.values()]
        workers += [('server', owner._thread), ('shutdown', owner._shutdown_worker)]
        workers = workers[:32]
    finally:
        owner._condition.release()
    frames = sys._current_frames()
    try:
        facts['workers'] = [{'kind': kind, 'alive': t.is_alive(),
            'entered': getattr(t, '_proxy_entered', threading.Event()).is_set(),
            'locations': [{'file': Path(f.filename).name, 'line': f.lineno}
                for f in traceback.extract_stack(frames[t.ident], limit=8)]
                if t.ident in frames else []} for kind, t in workers if t is not None]
    finally:
        del frames
    return facts


def observe_proxy_cleanup(state):
    from dispatcher_sdk.agents import proxy
    close = proxy.MeteredProxy.close
    recorded = set()
    lock = threading.Lock()
    def observed(owner):
        started = time.monotonic()
        try:
            return close(owner)
        except BaseException:
            # Observation failures must never replace the original exception.
            try:
                identity = owner.context.row['invocation_id']
                with lock:
                    first = identity not in recorded
                    recorded.add(identity)
                if first:
                    append(state / 'proxy-cleanup-failures.jsonl', {
                        'invocation_id': identity,
                        **proxy_cleanup_failure(owner, time.monotonic() - started)})
            except BaseException:
                pass
            raise
    proxy.MeteredProxy.close = observed


def worker(args):
    installed(args.expected_site_packages)
    from dispatcher_sdk import agents
    from dispatcher_sdk.agents import host
    base = load('verify_agent_native_faults.py')
    mailbox = load('verify_agent_mailbox_native.py')
    state = Path(args.state)
    observe_proxy_cleanup(state)
    original_from_mapping = agents.ApplicationSpec.from_mapping.__func__
    def mapping(cls, value):
        value = copy.deepcopy(value)
        value['defaults']['concurrency'] = {'application': 2}
        value['defaults']['resources'] = {'memory': {'capacity_bytes': 12, 'reservation_bytes': 6}}
        value['agents']['worker']['concurrency'] = {'agent': 2}
        return original_from_mapping(cls, value)
    agents.ApplicationSpec.from_mapping = classmethod(mapping)
    original_popen = subprocess.Popen
    if args.worker == 'send':
        def popen(command, *a, **kw):
            if (isinstance(command, list) and len(command) >= 4 and command[1:3] ==
                    ['-m', 'dispatcher_sdk.agents.native_guard']):
                command = [sys.executable, '-I', str(Path(__file__).resolve()), '--guard',
                           '--expected-site-packages', args.expected_site_packages,
                           '--state', args.state, '--', *command[3:]]
            return original_popen(command, *a, **kw)
        subprocess.Popen = popen
    original_server = host.AgentServer
    class ObservedServer(original_server):
        def __init__(self, spec, *, state_dir, adapter=None, **kwargs):
            native = adapter
            class Adapter:
                def __getattr__(self, name):
                    return getattr(native, name)
                def execute(self, request, context):
                    lease = context.kernel_context.lease
                    append(state / 'entries.jsonl', {'invocation_id': request.invocation_id,
                        'deadline': request.deadline, 'frozen_budget': context.row['config']['budget'],
                        'command_deadline_at': context.kernel_context.command.deadline_at,
                        'sdk_budget': context.kernel_context.budget.to_dict(),
                        **{key: getattr(lease, key) for key in ('execution_id', 'lease_id', 'attempt', 'fence')}})
                    result = native.execute(request, context)
                    append(state / 'native-returns.jsonl', {'invocation_id': request.invocation_id,
                        'opencode_version': result.metadata.get('opencode_version')})
                    return result
            super().__init__(spec, state_dir=state_dir, adapter=Adapter(), **kwargs)
            def observe():
                while not self.stopping.wait(.25):
                    try:
                        rows = {}
                        for request_id in ('fault-first', 'fault-second', 'fault-other'):
                            row = self.app.store.by_request(request_id)
                            if row is None:
                                continue
                            snap = mailbox.snapshot(self.app, self.app.invocation(row['invocation_id']))
                            receipt = self.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + row['invocation_id'])
                            snap['admission'] = None if receipt is None else {
                                k: receipt[k] for k in ('run_id', 'generation', 'revision', 'state')}
                            command = row['command']
                            snap['command_deadline_at'] = None if command is None else command.get('deadline_at')
                            snap['execution_limits'] = None if command is None else self.app.runtime.kernel.get_execution_limits(command['execution_id'])
                            rows[request_id] = snap
                        db = sqlite3.connect(Path(self.app.store.path).resolve().as_uri() + '?mode=ro', uri=True, timeout=.1)
                        try:
                            records = db.execute('SELECT invocation_id,identity,state FROM agent_resource_ownership').fetchall()
                            reservations = [{'invocation_id': r[0], 'identity': json.loads(r[1]), 'state': r[2]} for r in records]
                        finally:
                            db.close()
                        base.write(state / 'probe-snapshot.json', {'observed_at': time.time(),
                            'rows': rows, 'reservations': reservations})
                    except Exception:
                        # Absence of an observation always fails acceptance.
                        continue
            threading.Thread(target=observe, daemon=True).start()
    host.AgentServer = ObservedServer
    args.mode = args.worker
    observe_worker_exit(args, base.worker)


def entries(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def run(args, output):
    from dispatcher_sdk.agents.host import AgentClient
    base = load('verify_agent_native_faults.py')
    mailbox = load('verify_agent_mailbox_native.py')
    state = output / 'state'
    state.mkdir(mode=0o700)
    case_end = time.monotonic() + args.timeout
    report = {'status': 'failed', 'checks': {}, 'facts': {},
              'limitations': 'Test state is private and may contain sessions. The fault barrier is not cleanup authority.'}
    processes = []
    def until(fn, wall=None):
        while time.monotonic() < case_end and (wall is None or time.time() < wall):
            value = fn()
            if value:
                return value
            time.sleep(.1)
        raise TimeoutError('original case or invocation deadline reached')
    def launch(mode):
        command = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', mode,
                   '--expected-site-packages', args.expected_site_packages, '--state', str(state),
                   '--marker', str(state / 'fault.json'), '--opencode', args.opencode,
                   '--model', args.model, '--provider-resources', args.provider_resources,
                   '--budget', str(args.budget), '--timeout', str(args.timeout)]
        controller_fd = os.pidfd_open(os.getpid())
        try:
            p = subprocess.Popen([sys.executable, '-I', str(HERE / 'agent_fault_supervisor.py'),
                '--controller-fd', str(controller_fd), '--cleanup-seconds', '7', '--exit-grace', '5', '--', *command],
                pass_fds=(controller_fd,), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        finally:
            os.close(controller_fd)
        processes.append(p)
        until(lambda: (state / 'agent-host.json').exists() or p.poll() is not None)
        if p.poll() is not None:
            raise RuntimeError('host failed to start')
        return p
    def snapshot():
        try:
            return json.loads((state / 'probe-snapshot.json').read_text())
        except (OSError, ValueError):
            return None
    def observed(predicate, wall=None):
        def f():
            value = snapshot()
            return value if value and predicate(value) else None
        return until(f, wall)
    def finish_supervisor(p):
        remaining = case_end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('case deadline reached before containment')
        out, _ = p.communicate(timeout=remaining)
        records = [json.loads(x) for x in out.splitlines()]
        if p.returncode != 0 or len(records) != 1 or not records[0].get('cleanup_confirmed'):
            raise RuntimeError('supervisor containment failed')
        return records[0]
    try:
        fault = launch('send')
        client = AgentClient(state)
        first = client.submit('worker', 'Reply OK.', request_id='fault-first', session_key='A')
        until(lambda: (state / 'send-ready.json').exists() or fault.poll() is not None)
        if fault.poll() is not None:
            raise RuntimeError('fault host exited before send gate')
        second = client.submit('worker', 'Reply QUEUED.', request_id='fault-second', session_key='A')
        before = client.status(invocation_id=second['invocation_id'])
        if before['service']['state'] != 'queued':
            raise RuntimeError('same-session queue not observed')
        baseline = observed(lambda x: all(k in x['rows'] for k in ('fault-first', 'fault-second')),
                            before['deadline'])
        report['facts']['before_fault'] = baseline
        report['facts']['queued_before_fault'] = before
        base.write(state / 'send-go.json', {'go': True})
        fault_result = finish_supervisor(fault)
        event = json.loads((state / 'fault.json').read_text())
        barrier = json.loads((state / 'guard-withheld.json').read_text())
        report['facts']['fault'] = event
        report['facts']['guard_barrier'] = barrier
        report['facts']['fault_supervision'] = fault_result
        fault_entries = entries(state / 'entries.jsonl')
        fault_sends, fault_unattributed = base.send_counts(state)
        report['facts']['at_fault'] = {'entries': fault_entries, 'send_counts': fault_sends,
                                      'unattributed_sends': fault_unattributed}
        report['checks']['fault_and_real_guard_exit'] = (fault_result['root_exit'] == 32 and
            fault_result['kill_signals'] == 0 and fault_result['reaped'] >= 1 and event['upstream_request_returned'] is True and
            event['effect_state'] == 'performing' and
            all(barrier[k] == event[k] for k in IDENTITY) and
            barrier['test_observation'] == 'cleanup_returned_true_receipt_withheld')
        (state / 'agent-host.json').unlink(missing_ok=True)
        (state / 'probe-snapshot.json').unlink(missing_ok=True)
        recovery = launch('recover')
        client = AgentClient(state)
        observed(lambda x: (x['rows'].get('fault-first', {}).get('state') == 'recovery_required'
                 and (x['rows'].get('fault-second', {}).get('service') or {}).get('quarantined')))
        other = client.submit('worker', 'Reply OTHER.', request_id='fault-other', session_key='B')
        other_baseline = client.status(invocation_id=other['invocation_id'])
        done = observed(lambda x: (x['rows'].get('fault-first', {}).get('state') == 'recovery_required'
                         and (x['rows'].get('fault-second', {}).get('service') or {}).get('quarantined')
                         and (x['rows'].get('fault-other', {}).get('finish_receipt') or {}).get('state') == 'succeeded'),
                        other_baseline['deadline'])
        rows = done['rows']
        original, queued, independent = (rows[k] for k in ('fault-first', 'fault-second', 'fault-other'))
        ops = original['native_operations']
        reservation = [r for r in done['reservations'] if r['invocation_id'] == first['invocation_id'] and r['state'] == 'reserved']
        effect = original['effect'] or {}
        report['checks']['original_receipt_missing_and_identity'] = (len(ops) == 1 and ops[0]['state'] == 'authorized'
            and ops[0]['receipt'] is None and ops[0]['operation_id'] == barrier['operation_id']
            and all(ops[0].get(k) == barrier[k] for k in IDENTITY)
            and all(effect.get(k) == event[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id'))
            and not (state / 'native-receipts' / (barrier['operation_id'] + '.json')).exists())
        report['checks']['reservation_retained'] = (len(reservation) == 1 and
            all(reservation[0]['identity'].get(k) == barrier[k] for k in IDENTITY))
        all_entries = entries(state / 'entries.jsonl')
        sends, unattributed = base.send_counts(state)
        report['checks']['original_send_count'] = (sends.get(first['invocation_id'], 0) == 1
            and sends.get(second['invocation_id'], 0) == 0 and unattributed == 0)
        first_entries = [x for x in all_entries if x['invocation_id'] == first['invocation_id']]
        def same_authority(snap):
            effect = snap.get('effect') or {}
            execution = snap.get('execution') or {}
            admission = event.get('admission') or {}
            return (snap['invocation_id'] == first['invocation_id'] == event['invocation_id']
                and snap['run_id'] == first['run_id'] == event['run_id']
                and snap['command_execution_id'] == event['command_execution_id'] == event['execution_id']
                and effect.get('effect_id') == event['effect_id'] == 'runtime:' + first['invocation_id']
                and effect.get('name') == 'agent.runtime' and effect.get('request') == {'invocation_id': first['invocation_id']}
                and effect.get('state') in ('performing', 'indeterminate')
                and all(effect.get(k) is None for k in ('recovery_id', 'recovery_decision', 'resolved_at'))
                and all(effect.get(k) == event[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
                and all(execution.get(k) == event[k] for k in ('execution_id', 'attempt', 'fence'))
                and admission.get('run_id') == event['run_id'] and admission.get('state') == 'running'
                and type(admission.get('generation')) is int and type(admission.get('revision')) is int
                and snap.get('admission') == admission)
        report['checks']['original_authority_before_and_after_restart'] = (
            len(first_entries) == 1 and same_authority(baseline['rows']['fault-first'])
            and baseline['rows']['fault-first']['effect']['state'] == 'performing'
            and same_authority(original)
            and first_entries[0]['invocation_id'] == event['invocation_id']
            and all(first_entries[0].get(k) == event[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence')))
        report['checks']['successor_quarantined_without_execution'] = (queued['service']['quarantined']
            and queued['service']['session_scope_id'] == original['service']['session_scope_id']
            and independent['service']['session_scope_id'] != original['service']['session_scope_id']
            and queued['command_execution_id'] is None and queued['effect'] is None and not queued['stable_execution_present']
            and not queued['native_operations'] and not any(x['invocation_id'] == second['invocation_id'] for x in all_entries)
            and sends.get(second['invocation_id'], 0) == 0
            and all(queued['usage'][k]['spent'] == 0 for k in ('agent_calls', 'model_turns')))
        other_entries = [x for x in all_entries if x['invocation_id'] == other['invocation_id']]
        other_returns = [x for x in entries(state / 'native-returns.jsonl') if x['invocation_id'] == other['invocation_id']]
        def original_budget(snap, entry):
            limits = snap['execution_limits'] or {}
            constraints = (limits.get('envelope') or {}).get('constraints', [])
            command = [x for x in constraints if x.get('origin_id') == 'command:' + snap['command_execution_id']]
            hard = entry['sdk_budget'].get('effective_hard_deadline_at')
            budget = snap['frozen_budget']
            return {
                'frozen_config': entry['frozen_budget'] == budget and budget['seconds'] == args.budget
                    and budget['agent_calls'] == 8 and budget['model_turns'] == 12,
                'duration': 0 < snap['deadline'] - snap['created'] <= args.budget,
                'command_deadline': entry['deadline'] == entry['command_deadline_at'] == snap['deadline'] == snap['command_deadline_at'],
                'entry_clock_trusted': entry['sdk_budget'].get('clock_status') == 'trusted',
                'execution_identity': limits.get('execution_id') == entry['execution_id']
                    and limits.get('entry_attempt') == entry['attempt'] and limits.get('entry_fence') == entry['fence'],
                'entry_hard_deadline': type(hard) in (int, float) and hard <= snap['deadline'],
                'durable_constraints': bool(constraints) and all(type(x.get('deadline_at')) in (int, float) for x in constraints)
                    and min(x['deadline_at'] for x in constraints) <= snap['deadline'],
                'durable_command_deadline': len(command) == 1 and command[0].get('deadline_at') == snap['deadline'],
                'usage_within_limits': all(0 <= snap['usage'][k]['spent'] <= budget[k] for k in ('agent_calls', 'model_turns')),
            }
        budget_checks = {'entry_counts': len(first_entries) == 1 and len(other_entries) == 1,
            'original_deadline': original['deadline'] == baseline['rows']['fault-first']['deadline'] == event['deadline'],
            'original_config': original['frozen_budget'] == baseline['rows']['fault-first']['frozen_budget'],
            'queued_deadline': queued['deadline'] == baseline['rows']['fault-second']['deadline'] == before['deadline'],
            'queued_config': queued['frozen_budget'] == baseline['rows']['fault-second']['frozen_budget']}
        if budget_checks['entry_counts']:
            budget_checks['original'] = original_budget(original, first_entries[0])
            budget_checks['independent'] = original_budget(independent, other_entries[0])
        budget_checks['spent_not_reset'] = all(
            original['usage'][unit]['spent'] >= baseline['rows']['fault-first']['usage'][unit]['spent']
            and original['usage'][unit]['allowance'] == baseline['rows']['fault-first']['usage'][unit]['allowance']
            and original['usage'][unit]['deadline'] == baseline['rows']['fault-first']['usage'][unit]['deadline']
            for unit in ('agent_calls', 'model_turns'))
        report['checks']['original_frozen_budgets'] = (budget_checks['entry_counts']
            and all(v for v in budget_checks.values() if isinstance(v, bool))
            and all(budget_checks['original'].values()) and all(budget_checks['independent'].values()))
        report['facts']['budget_subchecks'] = budget_checks
        report['checks']['unrelated_ordinary_success'] = (mailbox.ordinary_success(independent) and len(other_entries) == 1
            and len(other_returns) == 1 and other_returns[0]['opencode_version'] == '1.18.32'
            and sends.get(other['invocation_id'], 0) > 0 and unattributed == 0
            and independent['usage']['model_turns']['spent'] >= sends.get(other['invocation_id'], 0)
            and other_entries[0]['deadline'] == independent['deadline'] == other_baseline['deadline']
            and other_entries[0]['command_deadline_at'] == independent['command_deadline_at'] == independent['deadline']
            and other_entries[0]['frozen_budget'] == independent['frozen_budget']
            and all(other_entries[0][k] == independent['effect'][k] for k in ('execution_id', 'lease_id', 'attempt', 'fence')))
        report['facts']['recovery'] = done
        report['facts']['entry_counts'] = {k: sum(x['invocation_id'] == v['invocation_id'] for x in all_entries)
                                           for k, v in (('first', first), ('second', second), ('other', other))}
        client.stop(mode='drain', timeout=10)
        recovery_result = finish_supervisor(recovery)
        report['facts']['first_recovery_supervision'] = recovery_result
        (state / 'agent-host.json').unlink(missing_ok=True)
        (state / 'probe-snapshot.json').unlink(missing_ok=True)
        second_recovery = launch('recover')
        after = observed(lambda x: all(k in x['rows'] for k in ('fault-first', 'fault-second', 'fault-other')))
        report['facts']['second_recovery'] = after
        second_entries = entries(state / 'entries.jsonl')
        second_sends, second_unattributed = base.send_counts(state)
        report['facts']['restart_observations'] = {
            'first': {'entries': all_entries, 'send_counts': sends, 'unattributed_sends': unattributed},
            'second': {'entries': second_entries, 'send_counts': second_sends,
                       'unattributed_sends': second_unattributed}}
        def recovered_clock(snap):
            limits = snap.get('execution_limits') or {}
            return (limits.get('clock_status'), limits.get('clock_unknown_reason'))
        first_clock = recovered_clock(original)
        second_clock = recovered_clock(after['rows']['fault-first'])
        unknown_clock = ('unknown', 'budget_clock_sample_unresolved:sampling')
        trusted_clock = ('trusted', None)
        report['facts']['recovered_clocks'] = {'first': first_clock, 'second': second_clock,
            'independent': recovered_clock(independent)}
        report['checks']['recovered_clock_authority'] = (
            first_clock in (trusted_clock, unknown_clock) and second_clock in (trusted_clock, unknown_clock)
            and recovered_clock(independent) == trusted_clock
            and all(snap['state'] == 'recovery_required' and
                (snap.get('effect') or {}).get('state') == 'indeterminate' and
                (snap.get('execution') or {}).get('state') == 'recovery_required'
                for snap in (original, after['rows']['fault-first']))
            and sum(x['invocation_id'] == first['invocation_id'] for x in fault_entries) == 1
            and [x for x in all_entries if x['invocation_id'] == first['invocation_id']] ==
                [x for x in fault_entries if x['invocation_id'] == first['invocation_id']]
            and [x for x in second_entries if x['invocation_id'] == first['invocation_id']] ==
                [x for x in fault_entries if x['invocation_id'] == first['invocation_id']]
            and fault_sends.get(first['invocation_id'], 0) == sends.get(first['invocation_id'], 0) ==
                second_sends.get(first['invocation_id'], 0) == 1)
        report['checks']['second_restart_retains_quarantine_and_reservation'] = (
            after['rows']['fault-second']['service']['quarantined'] and
            after['rows']['fault-second']['command_execution_id'] is None and
            after['rows']['fault-second']['effect'] is None and
            not after['rows']['fault-second']['stable_execution_present'] and
            not after['rows']['fault-second']['native_operations'] and
            after['rows']['fault-second']['usage'] == queued['usage'] and
            after['rows']['fault-second']['deadline'] == queued['deadline'] and
            after['rows']['fault-first']['native_operations'] == ops and
            same_authority(after['rows']['fault-first']) and
            all(after['rows']['fault-first'].get(key) == original.get(key)
                for key in ('created', 'deadline', 'frozen_budget', 'command_deadline_at',
                            'execution_limits', 'usage')) and
            any(r == reservation[0] for r in after['reservations']) and
            (sends, unattributed) == base.send_counts(state) and entries(state / 'entries.jsonl') == all_entries)
        AgentClient(state).stop(mode='drain', timeout=10)
        report['facts']['second_recovery_supervision'] = finish_supervisor(second_recovery)
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report['facts']['error_type'] = type(exc).__name__
    finally:
        for p in processes:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=9)
                except subprocess.TimeoutExpired:
                    report['facts']['containment'] = 'supervisor_retained_incomplete'
                    report['status'] = 'failed'
        report['facts']['worker_exit_evidence'] = [
            path.name for path in sorted(state.glob('worker-exit-*.json'))]
        base.write(output / 'report.json', report)
    return report['status'] == 'passed'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages', 'state', 'marker'):
        parser.add_argument('--' + key)
    parser.add_argument('--budget', type=int, default=120)
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--worker', choices=('send', 'recover'))
    parser.add_argument('--guard', action='store_true')
    parser.add_argument('guard_args', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.guard_args[:1] == ['--']:
        args.guard_args = args.guard_args[1:]
    if not args.expected_site_packages:
        parser.error('expected site-packages is required')
    if args.guard:
        return guard(args)
    if args.worker:
        worker(args)
        return 0
    if not all((args.output, args.opencode, args.model, args.provider_resources)) or not 30 <= args.budget <= 300 or not args.budget + 30 <= args.timeout <= 1200:
        parser.error('output, native configuration and finite original budgets required')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    for name, var in (('home', 'HOME'), ('config', 'XDG_CONFIG_HOME'), ('data', 'XDG_DATA_HOME'),
                      ('cache', 'XDG_CACHE_HOME'), ('xdg-state', 'XDG_STATE_HOME')):
        path = output / name
        path.mkdir(mode=0o700)
        os.environ[var] = str(path)
    try:
        identity = installed(args.expected_site_packages)
        ok = run(args, output)
        report_path = output / 'report.json'
        report = json.loads(report_path.read_text())
        report['installed_origin'] = identity
        load('verify_agent_native_faults.py').write(report_path, report)
    except Exception as exc:
        load('verify_agent_native_faults.py').write(output / 'report.json',
            {'status': 'failed', 'error_type': type(exc).__name__,
             'limitations': 'Private state may contain sessions.'})
        ok = False
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
