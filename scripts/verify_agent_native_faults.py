#!/usr/bin/env python3
"""Bounded installed-wheel native fault probes. Never builds a package.

Run with an isolated installed interpreter and explicit provider resources. The
helper persists only identity/state evidence; provider credentials and model
outputs are excluded. Cases B and D remain not_run in this helper. The
case A worker gate and case C pre-send gate only place faults; neither is
normal concurrency evidence.
A guard receipt proves local process cleanup only, not remote model completion.
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.util
import json
import os
import platform
from pathlib import Path
import subprocess
import sys
import threading
import time


def write(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + '.tmp-' + str(os.getpid()))
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as out:
        json.dump(value, out, allow_nan=False)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)


def send_counts(state):
    """Count completed local request writes by host-bound invocation ID."""
    path = state / 'upstream-sends.jsonl'
    counts, unattributed = {}, 0
    if not path.exists():
        return counts, unattributed
    for line in path.read_text().splitlines():
        try:
            value = json.loads(line)
            if type(value) is not dict or set(value) != {'invocation_id'}:
                raise ValueError('invalid send evidence')
            identity = value['invocation_id']
            if type(identity) is not str or not identity:
                raise ValueError('unattributed send evidence')
        except (ValueError, TypeError):
            unattributed += 1
        else:
            counts[identity] = counts.get(identity, 0) + 1
    return counts, unattributed


def environment(args):
    if not sys.flags.isolated:
        raise RuntimeError('launch with an isolated interpreter (-I)')
    path = Path(__file__).resolve().with_name('verify_agent_control.py')
    spec = importlib.util.spec_from_file_location('agent_native_environment', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(args.opencode, args.model, args.provider_resources)


def worker(args):
    agents, adapter, model, _ = environment(args)
    from dispatcher_sdk.agents.host import AgentServer
    from dispatcher_sdk.agents import proxy
    state = Path(args.state)
    spec = agents.ApplicationSpec.from_mapping({'schema_version': 1, 'defaults': {
        'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 12}},
        'agents': {'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}}}})
    server = AgentServer(spec, state_dir=state, adapter=adapter)
    marker = Path(args.marker)
    if args.mode == 'dispatch':
        # Hold all runtime workers until the dispatch receipt and queued Kernel
        # execution are observed. The host still serves the real submit IPC.
        server.app.host.start = lambda: server.app.host
        original = server.app.orchestrator.apply_operations
        def apply_operations(run_id, **kwargs):
            response = original(run_id, **kwargs)
            first = server.app.store.by_request('fault-first')
            if first is None or kwargs.get('command_id') != 'admit:' + first['invocation_id']:
                return response
            identity = first['invocation_id']
            row = server.app.store.get(identity)
            receipt = server.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + identity)
            if row['request_id'] == 'fault-first' and receipt is not None:
                execution_id = row['command']['execution_id']
                server.app.orchestrator.flush()
                snapshot = server.app.runtime.kernel.get(execution_id)
                try:
                    effect = server.app.runtime.kernel.get_effect('runtime:' + identity)
                    effect_state = effect.state
                except KeyError:
                    effect_state = None
                operations = server.app.native_ownership.for_invocation(identity)
                # Final snapshot follows all other evidence reads. It is an
                # observation immediately before process exit, not an atomic
                # cross-store assertion about concurrent claims.
                snapshot = server.app.runtime.kernel.get(execution_id)
                write(marker, {'invocation_id': identity, 'run_id': row['run_id'],
                    'deadline': row['deadline'], 'state': row['state'],
                    'execution_id': execution_id, 'kernel_state': snapshot.state,
                    'attempt': snapshot.attempt, 'fence': snapshot.fence,
                    'effect_state': effect_state, 'native_operation_count': len(operations),
                    'fault_boundary': 'sdk_submission_accepted_before_return_to_agent_control',
                    'sdk_return_delivered': False,
                    'sdk_command_id': kwargs['command_id'],
                    'receipt_present': True, 'workers_withheld_for_fault': True,
                    'window_observed': snapshot.state == 'queued'
                    and effect_state is None and not operations})
                os._exit(31)
            return response
        server.app.orchestrator.apply_operations = apply_operations
    if args.mode in ('send', 'recover'):
        # Only the proxy module's outbound connection aliases are wrapped; the
        # host's control HTTP traffic and OpenCode localhost calls are untouched.
        attribution = threading.local()
        original_send_gate = threading.Lock()
        wait_io = proxy.MeteredProxy.wait_io
        def tagged_wait_io(owner, function, **options):
            identity = owner.context.row['invocation_id']
            def tagged():
                attribution.invocation_id = identity
                try:
                    return function()
                finally:
                    del attribution.invocation_id
            return wait_io(owner, tagged, **options)
        proxy.MeteredProxy.wait_io = tagged_wait_io
        def wrap(base):
            class Connection(base):
                def request(self, method, url, body=None, headers=None, **kwargs):
                    identity = getattr(attribution, 'invocation_id', None)
                    first = server.app.store.by_request('fault-first') if args.mode == 'send' else None
                    target = first is not None and identity == first['invocation_id']
                    if target:
                        # Intentionally retain the lock even on send failure;
                        # another attempt cannot send before this test host exits.
                        original_send_gate.acquire()
                    with contextlib.nullcontext():
                        if target:
                            write(state / 'send-ready.json', {'ready': True})
                            until = time.monotonic() + min(args.budget, 180)
                            while not (state / 'send-go.json').exists() and time.monotonic() < until:
                                time.sleep(.05)
                            if not (state / 'send-go.json').exists():
                                raise TimeoutError('send gate was not released')
                        result = super().request(method, url, body=body, headers=headers, **kwargs)
                        fd = os.open(state / 'upstream-sends.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                        try:
                            record = (json.dumps({'invocation_id': identity}, separators=(',', ':')) + '\n').encode()
                            if os.write(fd, record) != len(record):
                                raise OSError('partial send evidence write')
                            os.fsync(fd)
                        finally:
                            os.close(fd)
                        if not target:
                            return result
                        row = first
                        effect = server.app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
                        admission = server.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + row['invocation_id'])
                        admission_facts = None if admission is None else {k: admission[k] for k in
                            ('run_id', 'generation', 'revision', 'state')}
                        write(marker, {'invocation_id': row['invocation_id'], 'run_id': row['run_id'],
                            'deadline': row['deadline'], 'execution_id': effect.execution_id,
                            'command_execution_id': row['command']['execution_id'], 'admission': admission_facts,
                            'attempt': effect.attempt, 'fence': effect.fence, 'lease_id': effect.lease_id, 'effect_id': effect.effect_id,
                            'effect_state': effect.state, 'upstream_request_returned': True,
                            'fault_gate': 'test-only lock serializes original invocation sends until host exit'})
                        os._exit(32)
            return Connection
        proxy.HTTPConnection = wrap(proxy.HTTPConnection)
        proxy.HTTPSConnection = wrap(proxy.HTTPSConnection)
    if args.mode == 'recover':
        def inspect():
            while not server.stopping.wait(.5):
                try:
                    row = server.app.store.by_request('fault-first')
                    if row is None:
                        continue
                    operations = server.app.native_ownership.for_invocation(row['invocation_id'])
                    for operation in operations:
                        try:
                            server.app.native_ownership.complete(operation['operation_id'])
                        except Exception:
                            pass
                    operations = server.app.native_ownership.for_invocation(row['invocation_id'])
                    try:
                        effect = server.app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
                        effect_facts = {k: getattr(effect, k) for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'state', 'name', 'request',
                            'recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')}
                    except KeyError:
                        effect_facts = None
                    execution = server.app.runtime.kernel.get(row['command']['execution_id'])
                    execution_facts = {k: getattr(execution, k) for k in ('execution_id', 'state', 'attempt', 'fence')}
                    admission = server.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + row['invocation_id'])
                    admission_facts = None if admission is None else {k: admission[k] for k in ('run_id', 'generation', 'revision', 'state')}
                    queued_row = server.app.store.by_request('fault-second')
                    queued_evidence = None
                    if queued_row is not None:
                        queued_ops = server.app.native_ownership.for_invocation(queued_row['invocation_id'])
                        try:
                            queued_effect = server.app.runtime.kernel.get_effect('runtime:' + queued_row['invocation_id'])
                        except KeyError:
                            queued_effect = None
                        queued_evidence = {'invocation_id': queued_row['invocation_id'], 'run_id': queued_row['run_id'],
                            'deadline': queued_row['deadline'], 'observed_at': time.time(),
                            'native_operation_count': len(queued_ops), 'runtime_effect_absent': queued_effect is None}
                    write(state / 'recovery-evidence.json', {'invocation_id': row['invocation_id'],
                        'run_id': row['run_id'], 'deadline': row['deadline'], 'state': row['state'],
                        'native_operations': operations, 'effect': effect_facts, 'execution': execution_facts,
                        'admission': admission_facts, 'queued': queued_evidence,
                        'observed_at': time.time()})
                except Exception:
                    pass
        threading.Thread(target=inspect, daemon=True).start()
    server.serve_forever()


def run_case(args, case, facts):
    from dispatcher_sdk.agents.host import AgentClient
    state = Path(args.output) / ('case-' + case.lower())
    state.mkdir(mode=0o700)
    marker = state / 'fault.json'
    descriptor = state / 'agent-host.json'
    processes = []
    deadline = time.monotonic() + args.timeout
    result = {'status': 'not_run', 'checks': {}, 'facts': {}}
    def launch(mode):
        command = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', mode,
                   '--state', str(state), '--marker', str(marker), '--opencode', args.opencode,
                   '--budget', str(args.budget), '--timeout', str(args.timeout)]
        if args.model:
            command += ['--model', args.model]
        if args.provider_resources:
            command += ['--provider-resources', args.provider_resources]
        process = subprocess.Popen(command, cwd=state, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        processes.append(process)
        while time.monotonic() < deadline and process.poll() is None:
            if descriptor.exists():
                return process
            time.sleep(.1)
        raise RuntimeError('host startup not observed')
    def until(predicate):
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.1)
        return None
    try:
        fault = launch('dispatch' if case == 'A' else 'send')
        client = AgentClient(state)
        first = None
        if case == 'A':
            try:
                client.submit('worker', 'Reply OK.', request_id='fault-first', session_key='A')
            except Exception:
                pass  # The expected process exit severs this IPC request.
        else:
            first = client.submit('worker', 'Reply OK.', request_id='fault-first', session_key='A')
            def initial_send_ready():
                if (state / 'send-ready.json').exists() or fault.poll() is not None:
                    return True
                current = client.status(invocation_id=first['invocation_id'])
                if current['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required'):
                    result['status'] = 'failed'
                    result['facts']['terminal_before_send_gate'] = {
                        key: current.get(key) for key in ('invocation_id', 'run_id', 'state', 'deadline')}
                    return True
                return False
            if not until(initial_send_ready):
                return result
            if 'terminal_before_send_gate' in result['facts']:
                return result
            if fault.poll() is not None:
                return result
            queued = client.submit('worker', 'Reply QUEUED.', request_id='fault-second', session_key='A')
            queued_before = client.status(invocation_id=queued['invocation_id'])
            result['facts']['queued_before'] = queued_before
            if queued_before.get('service', {}).get('state') != 'queued':
                return result
            write(state / 'send-go.json', {'go': True})
        if not until(lambda: fault.poll() is not None):
            return result
        result['facts']['fault_exit'] = fault.returncode
        if fault.returncode != (31 if case == 'A' else 32) or not marker.exists():
            return result
        event = json.loads(marker.read_text())
        result['facts']['fault'] = event
        if case == 'A' and not event.get('window_observed'):
            result['facts']['window'] = 'not_observed'
            return result
        if case == 'A':
            result['checks']['accepted_before_caller_receipt'] = (
                event.get('fault_boundary') == 'sdk_submission_accepted_before_return_to_agent_control'
                and event.get('sdk_return_delivered') is False
                and event.get('sdk_command_id') == 'admit:' + event['invocation_id']
                and event.get('receipt_present') is True)
        descriptor.unlink(missing_ok=True)  # exact fault host has exited
        recovered = launch('recover')
        client = AgentClient(state)
        if case == 'A':
            replay = client.submit('worker', 'Reply OK.', request_id='fault-first', session_key='A')
            result['facts']['replay'] = replay
            result['checks']['same_identity'] = replay['invocation_id'] == event['invocation_id'] and replay['run_id'] == event['run_id']
            def finished():
                status = client.status(invocation_id=replay['invocation_id'])
                result['facts']['recovered_status'] = status
                return status if status['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required') else None
            final = until(finished)
            if final is None:
                return result
            result['checks']['original_deadline'] = final['deadline'] == event['deadline']
            def original_effect():
                path = state / 'recovery-evidence.json'
                if not path.exists():
                    return None
                evidence = json.loads(path.read_text())
                result['facts']['recovery'] = evidence
                effect = evidence.get('effect') or {}
                return evidence if effect.get('state') == 'committed' and evidence.get('native_operations') else None
            evidence = until(original_effect)
            if evidence is None:
                return result
            effect = evidence['effect']
            matching_ops = [op for op in evidence['native_operations'] if
                op.get('execution_id') == event['execution_id'] and
                op.get('effect_id') == effect['effect_id'] == 'runtime:' + event['invocation_id'] and
                op.get('lease_id') == effect['lease_id'] and op.get('attempt') == effect['attempt'] and
                op.get('fence') == effect['fence'] and op.get('invocation_id') == event['invocation_id'] and
                op.get('deadline') == event['deadline'] and op.get('state') == 'cleaned']
            result['checks']['execution_identity'] = effect['execution_id'] == event['execution_id'] and effect['state'] == 'committed'
            result['checks']['single_exact_native_operation'] = len(evidence['native_operations']) == len(matching_ops) == 1
            result['checks']['one_agent_call'] = (final['state'] == 'succeeded' and
                final['run']['usage']['agent_calls']['spent'] == 1)
            counts, unattributed = send_counts(state)
            result['facts'].update(upstream_sends_by_invocation=counts, unattributed_sends=unattributed)
            result['checks']['no_unattributed_sends'] = unattributed == 0 and set(counts) <= {event['invocation_id']}
            observed_sends = counts.get(event['invocation_id'], 0)
            result['checks']['observed_metered_sends'] = (observed_sends >= 1 and
                final['run']['usage']['model_turns']['spent'] >= observed_sends)
        else:
            other = client.submit('worker', 'Reply OTHER.', request_id='fault-other', session_key='B')
            result['facts']['other'] = other
            identity_fields = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
            def exact_cleaned(op):
                receipt = op.get('receipt') or {}
                return (op.get('state') == 'cleaned' and
                        all(op.get(k) == event.get(k) and receipt.get(k) == event.get(k) for k in identity_fields) and
                        receipt.get('operation_id') == op.get('operation_id') and
                        receipt.get('tree_cleanup') == 'confirmed')
            def evidence():
                path = state / 'recovery-evidence.json'
                if not path.exists():
                    return None
                snapshot = json.loads(path.read_text())
                result['facts']['recovery'] = snapshot
                if any(exact_cleaned(op) for op in snapshot.get('native_operations', [])):
                    return snapshot
                return None
            snapshot = until(evidence)
            if snapshot is None:
                return result
            # Replay is observed before the frozen deadline. Natural lease
            # expiry and quarantine are a separate, later observation.
            first_status = client.status(invocation_id=event['invocation_id'])
            early_at = time.time()
            snapshot = None
            while time.time() < event['deadline'] and time.monotonic() < deadline:
                candidate = json.loads((state / 'recovery-evidence.json').read_text())
                if (candidate.get('observed_at', 0) >= early_at
                        and (candidate.get('effect') or {}).get('state') in ('performing', 'indeterminate')):
                    snapshot = candidate
                    break
                time.sleep(min(.1, max(0, event['deadline'] - time.time()), max(0, deadline - time.monotonic())))
            if snapshot is None:
                result['checks']['early_evidence_before_deadline'] = False
                result['status'] = 'failed'
                return result
            result['checks']['early_evidence_before_deadline'] = True
            recovered_effect = snapshot.get('effect') or {}
            # The stable request must not resubmit the uncertain external action.
            before_sends = send_counts(state)
            replay = client.submit('worker', 'Reply OK.', request_id='fault-first', session_key='A')
            replay_status = client.status(invocation_id=replay['invocation_id'])
            # Observe a real post-replay interval, but never wait beyond the
            # original invocation deadline or the enclosing case deadline.
            observe_seconds = 2.0
            observation_start = time.monotonic()
            observation_wall_start = time.time()
            observation_end = observation_start + observe_seconds
            enough_time = (observation_end < deadline and time.time() + observe_seconds + 0.6 < event['deadline'])
            if enough_time:
                while time.monotonic() < observation_end:
                    time.sleep(min(.1, max(0, observation_end - time.monotonic())))
            replay_started = time.time()
            def replay_evidence():
                value = json.loads((state / 'recovery-evidence.json').read_text())
                return value if value.get('observed_at', 0) >= replay_started else None
            after = None
            while enough_time and time.time() < event['deadline'] and time.monotonic() < deadline:
                after = replay_evidence()
                if after is not None:
                    break
                time.sleep(min(.1, max(0, event['deadline'] - time.time()), max(0, deadline - time.monotonic())))
            final_status = client.status(invocation_id=replay['invocation_id']) if after is not None else None
            final_sends = send_counts(state)
            result['facts']['unknown_replay'] = {'phase': 'before_lease_expiry', 'observed_at': observation_wall_start,
                'initial_status': first_status, 'initial_evidence': snapshot, 'submission': replay, 'status': replay_status, 'final_status': final_status, 'evidence': after,
                'observation_seconds': time.monotonic() - observation_start}
            stable_fields = ('invocation_id', 'run_id', 'deadline')
            result['checks']['unknown_replay_unchanged'] = (enough_time and after is not None and final_status is not None
                and after['observed_at'] < event['deadline'] and time.time() < event['deadline'] and time.monotonic() < deadline
                and first_status['state'] not in ('succeeded', 'failed', 'cancelled', 'recovery_required')
                and first_status['run']['usage']['agent_calls']['spent'] == 1
                and before_sends[0].get(event['invocation_id'], 0) == 1
                and first_status['run']['usage']['model_turns']['spent'] >= before_sends[0].get(event['invocation_id'], 0)
                and snapshot['execution']['state'] == 'running'
                and event.get('command_execution_id') == event['execution_id']
                and all(snapshot['execution'].get(k) == event.get(k) for k in ('execution_id', 'attempt', 'fence'))
                and event.get('admission') is not None
                and event['admission'].get('run_id') == event['run_id']
                and event['admission'].get('state') == 'running'
                and type(event['admission'].get('generation')) is int
                and type(event['admission'].get('revision')) is int
                and snapshot.get('admission') == event['admission']
                and recovered_effect.get('state') in ('performing', 'indeterminate')
                and any(exact_cleaned(op) for op in snapshot['native_operations'])
                and all(recovered_effect.get(k) == event.get(k) for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence'))
                and all(replay.get(k) == first.get(k) for k in ('invocation_id', 'run_id'))
                and all(replay_status.get(k) == first_status.get(k) for k in stable_fields)
                and replay_status['state'] == first_status['state']
                and replay_status['run']['usage'] == first_status['run']['usage']
                and all(final_status.get(k) == first_status.get(k) for k in stable_fields)
                and final_status['state'] == first_status['state']
                and final_status['run']['usage'] == first_status['run']['usage']
                and recovered_effect.get('name') == 'agent.runtime'
                and recovered_effect.get('request') == {'invocation_id': event['invocation_id']}
                and recovered_effect.get('recovery_id') is None
                and recovered_effect.get('recovery_decision') is None
                and recovered_effect.get('resolved_at') is None
                and recovered_effect.get('indeterminate_at') is None
                and after.get('effect') == recovered_effect
                and snapshot.get('execution') is not None and after.get('execution') == snapshot['execution']
                and snapshot.get('admission') is not None and after.get('admission') == snapshot['admission']
                and after.get('native_operations') == snapshot.get('native_operations')
                and final_sends[1] == before_sends[1]
                and all(final_sends[0].get(identity, 0) == before_sends[0].get(identity, 0)
                        for identity in (event['invocation_id'], queued['invocation_id'])))
            def quarantined():
                current = client.status(invocation_id=event['invocation_id'])
                queued_now = client.status(invocation_id=queued['invocation_id'])
                result['facts'].update(first_status=current, queue_status=queued_now)
                return current['state'] == 'recovery_required' and queued_now.get('service', {}).get('quarantined')
            if not until(quarantined):
                result['checks']['eventual_quarantine'] = False
                result['status'] = 'failed'
                return result
            first_status = client.status(invocation_id=event['invocation_id'])
            queue_status = client.status(invocation_id=queued['invocation_id'])
            observed_after_quarantine = time.time()
            def settled_evidence():
                value = json.loads((state / 'recovery-evidence.json').read_text())
                return value if (value.get('observed_at', 0) >= observed_after_quarantine
                    and (value.get('effect') or {}).get('state') in ('performing', 'indeterminate')) else None
            later = until(settled_evidence)
            if later is None:
                result['checks']['eventual_quarantine'] = False
                result['status'] = 'failed'
                return result
            result['facts'].update(first_status=first_status, queue_status=queue_status,
                eventual_unknown={'observed_at': observed_after_quarantine, 'evidence': later})
            result['checks']['cleanup_confirmed'] = any(exact_cleaned(op) for op in later['native_operations'])
            result['checks']['original_deadline'] = first_status['deadline'] == event['deadline']
            result['checks']['distinct_runs'] = len({event['run_id'], queued['run_id'], other['run_id']}) == 3
            late_effect = later.get('effect') or {}
            result['checks']['effect_identity'] = (all(late_effect.get(k) == event.get(k)
                for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence'))
                and event.get('command_execution_id') == event['execution_id']
                and all((later.get('execution') or {}).get(k) == event.get(k)
                        for k in ('execution_id', 'attempt', 'fence'))
                and later.get('admission') == event.get('admission'))
            result['checks']['eventual_quarantine'] = True
            result['checks']['outcome_unknown'] = (first_status['state'] == 'recovery_required'
                and late_effect.get('state') in ('performing', 'indeterminate')
                and late_effect.get('name') == recovered_effect.get('name')
                and late_effect.get('request') == recovered_effect.get('request')
                and late_effect.get('recovery_id') is None and late_effect.get('recovery_decision') is None
                and late_effect.get('resolved_at') is None)
            later_sends = send_counts(state)
            result['checks']['no_late_original_or_queued_sends'] = (later_sends[1] == before_sends[1]
                and all(later_sends[0].get(identity, 0) == before_sends[0].get(identity, 0)
                        for identity in (event['invocation_id'], queued['invocation_id'])))
            service = queue_status.get('service') or {}
            same_queue = (queue_status['invocation_id'] == queued['invocation_id']
                and queue_status['run_id'] == queued['run_id']
                and queue_status['deadline'] == queued_before['deadline']
                and service.get('session_scope_id') == queued_before['service']['session_scope_id']
                and bool(service.get('quarantined')))
            held = (same_queue and queue_status['state'] == 'accepted' and service.get('state') == 'queued')
            expired = (same_queue and queue_status['state'] == 'cancelled' and service.get('state') == 'cancelled'
                and queue_status['session_id'] is None and time.time() >= queue_status['deadline']
                and all(queue_status['run']['usage'][unit]['spent'] == 0 for unit in ('agent_calls', 'model_turns')))
            if expired:
                def queued_proof():
                    path = state / 'recovery-evidence.json'
                    if not path.exists():
                        return None
                    value = json.loads(path.read_text()).get('queued') or {}
                    if (value.get('invocation_id') == queued['invocation_id'] and value.get('run_id') == queued['run_id']
                            and value.get('deadline') == queued_before['deadline']
                            and value.get('observed_at', 0) >= queued_before['deadline']
                            and value.get('native_operation_count') == 0 and value.get('runtime_effect_absent') is True):
                        return value
                    return None
                proof = until(queued_proof)
                result['facts']['expired_queue_evidence'] = proof
                expired = proof is not None
            result['checks']['queue_held_or_expired_without_execution'] = bool(held or expired)
            def other_done():
                status = client.status(invocation_id=other['invocation_id'])
                result['facts']['other_status'] = status
                return status if status['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required') else None
            done = until(other_done)
            if done is None:
                return result
            result['checks']['other_key_succeeded'] = done['state'] == 'succeeded'
            counts, unattributed = send_counts(state)
            result['facts'].update(upstream_sends_by_invocation=counts, unattributed_sends=unattributed)
            ids = {event['invocation_id'], queued['invocation_id'], other['invocation_id']}
            result['checks']['no_unattributed_sends'] = unattributed == 0 and set(counts) <= ids
            result['checks']['original_send_once'] = counts.get(event['invocation_id'], 0) == 1
            result['checks']['queued_no_send'] = counts.get(queued['invocation_id'], 0) == 0
            result['checks']['other_sent'] = counts.get(other['invocation_id'], 0) >= 1
        result['checks']['restart_host_alive'] = recovered.poll() is None
        result['status'] = 'passed' if all(result['checks'].values()) else 'failed'
    except Exception as exc:
        result['facts']['error_type'] = type(exc).__name__
    finally:
        cleanup = []
        for process in processes:
            cleanup_kind = 'already_exited'
            forced = False
            if process.poll() is None:
                cleanup_kind = 'abrupt_sigterm'
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    forced = True
                    cleanup_kind = 'forced_sigkill'
                    process.kill()
                    process.wait(timeout=10)
            cleanup.append({'pid': process.pid, 'exit_code': process.returncode, 'cleanup_kind': cleanup_kind,
                            'forced_kill': forced, 'native_cleanup': 'unknown'})
        result['facts']['host_processes'] = cleanup
        descriptor.unlink(missing_ok=True)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output')
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--case', choices=('A', 'C', 'all'), default='all')
    parser.add_argument('--worker', choices=('dispatch', 'send', 'recover'))
    parser.add_argument('--state')
    parser.add_argument('--marker')
    args = parser.parse_args()
    if not (30 <= args.timeout <= 1800 and 30 <= args.budget <= 900):
        parser.error('timeout or budget outside bounded range')
    if args.worker:
        args.mode = args.worker
        if not args.state or not args.marker:
            parser.error('worker requires state and marker')
        worker(args)
        return
    if not args.output:
        parser.error('--output is required')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {'platform': platform.platform(), 'python': sys.version.split()[0],
              'cases': {key: {'status': 'not_run'} for key in 'ABCD'}}
    try:
        _, _, _, facts = environment(args)
        report['environment'] = facts
        for case in ('A', 'C'):
            if args.case in ('all', case):
                report['cases'][case] = run_case(args, case, facts)
                write(output / 'report.json', report)
    except Exception as exc:
        report['environment_error_type'] = type(exc).__name__
    write(output / 'report.json', report)
    requested = ('A', 'C') if args.case == 'all' else (args.case,)
    return 0 if all(report['cases'][case]['status'] == 'passed' for case in requested) else 1


if __name__ == '__main__':
    sys.exit(main())
