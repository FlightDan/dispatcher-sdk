#!/usr/bin/env python3
"""Installed-only native role revocation evidence; no provider bodies are saved.

The test-only outbound gate follows an actual HTTP request write and precedes
response reading; it does not measure production cancellation timing. It proves neither provider completion nor remote cancellation. A guard
receipt proves local process cleanup only. Host restart requires acknowledged close.
"""
from __future__ import annotations
import argparse
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time


def helper():
    path = Path(__file__).resolve().with_name('verify_agent_native_faults.py')
    spec = importlib.util.spec_from_file_location('native_fault_helpers', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def worker(args):
    h = helper()
    agents, adapter, model, _ = h.environment(args)
    from dispatcher_sdk.agents.host import AgentServer
    from dispatcher_sdk.agents import proxy
    state = Path(args.state)
    spec = agents.ApplicationSpec.from_mapping({'schema_version': 1, 'defaults': {
        'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 12}},
        'agents': {'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}},
                   'other': {'lifetime': 'service', 'trigger': {'mode': 'message'}}}})
    server = AgentServer(spec, state_dir=state, adapter=adapter)
    mailbox_spec = importlib.util.spec_from_file_location('mailbox_evidence', Path(__file__).resolve().with_name('verify_agent_mailbox_native.py'))
    mailbox = importlib.util.module_from_spec(mailbox_spec)
    mailbox_spec.loader.exec_module(mailbox)
    native_execute = adapter.execute
    def observed_execute(request, context):
        lease = context.kernel_context.lease
        event = {'invocation_id': request.invocation_id, 'deadline': request.deadline,
            'lease': {key: getattr(lease, key) for key in ('execution_id', 'lease_id', 'attempt', 'fence')},
            'observed_at': time.time()}
        fd = os.open(state / 'entries.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            data = (json.dumps(event, separators=(',', ':')) + '\n').encode()
            if os.write(fd, data) != len(data):
                raise OSError('short entry evidence write')
            os.fsync(fd)
        finally:
            os.close(fd)
        h.write(state / ('entry-' + request.invocation_id + '.json'), event)
        return native_execute(request, context)
    adapter.execute = observed_execute
    attribution = threading.local()
    original_wait = proxy.MeteredProxy.wait_io
    def wait_io(owner, function, *, connection=None):
        identity = owner.context.row['invocation_id']
        def run():
            attribution.identity = identity
            try:
                return function()
            finally:
                del attribution.identity
        return original_wait(owner, run, connection=connection)
    proxy.MeteredProxy.wait_io = wait_io
    def wrap(base):
        class Connection(base):
            def request(self, method, url, body=None, headers=None, **kwargs):
                identity = getattr(attribution, 'identity', None)
                result = super().request(method, url, body=body, headers=headers, **kwargs)
                fd = os.open(state / 'sends.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                try:
                    data = (json.dumps({'invocation_id': identity}, separators=(',', ':')) + '\n').encode()
                    if os.write(fd, data) != len(data):
                        raise OSError('short evidence write')
                    os.fsync(fd)
                finally:
                    os.close(fd)
                first = server.app.store.by_request('permission-first')
                if first and identity == first['invocation_id']:
                    effect = server.app.runtime.kernel.get_effect('runtime:' + identity)
                    h.write(state / 'sent.json', {'invocation_id': identity, 'run_id': first['run_id'],
                        'deadline': first['deadline'], 'effect_id': effect.effect_id, 'execution_id': effect.execution_id,
                        'lease_id': effect.lease_id, 'attempt': effect.attempt, 'fence': effect.fence,
                        'observed_at': time.time()})
                    end = min(first['deadline'], time.time() + args.budget)
                    while not (state / 'release-send').exists() and time.time() < end:
                        time.sleep(.05)
                    if not (state / 'release-send').exists():
                        raise TimeoutError('request gate expired')
                return result
        return Connection
    proxy.HTTPConnection = wrap(proxy.HTTPConnection)
    proxy.HTTPSConnection = wrap(proxy.HTTPSConnection)
    def inspect():
        while not server.stopping.wait(.25):
            try:
                values = {}
                for request in ('permission-first', 'permission-queued', 'permission-other', 'permission-fresh'):
                    row = server.app.store.by_request(request)
                    if row is None:
                        continue
                    ops = server.app.native_ownership.for_invocation(row['invocation_id'])
                    for op in ops:
                        try:
                            server.app.native_ownership.complete(op['operation_id'])
                        except Exception:
                            pass
                    ops = server.app.native_ownership.for_invocation(row['invocation_id'])
                    try:
                        effect = server.app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
                        ef = {k: getattr(effect, k) for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'state', 'name', 'recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')}
                    except KeyError:
                        ef = None
                    execution = None
                    if row['command'] is not None:
                        ex = server.app.runtime.kernel.get(row['command']['execution_id'])
                        execution = {k: getattr(ex, k) for k in ('execution_id', 'state', 'attempt', 'fence')}
                    inv = server.app.invocation(row['invocation_id'])
                    snap = mailbox.snapshot(server.app, inv)
                    admission = server.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + row['invocation_id'])
                    snap['admission'] = None if admission is None else {k: admission[k] for k in ('run_id', 'generation', 'revision', 'state')}
                    snap['command_deadline_at'] = None if row['command'] is None else row['command'].get('deadline_at')
                    snap['command_identity'] = None if row['command'] is None else {k: row['command'].get(k) for k in ('execution_id', 'idempotency_key', 'registry_revision', 'timeout_seconds', 'deadline_at', 'correlation_id', 'causation_id', 'retry_policy')}
                    snap['permission_revocation'] = row.get('permission_revocation')
                    snap['result_code'] = ((row.get('result') or {}).get('value') or {}).get('failure', {}).get('code') if type((row.get('result') or {}).get('value')) is dict else None
                    snap['ordinary_success'] = mailbox.ordinary_success(snap)
                    values[request] = {'evidence': snap, 'invocation_id': row['invocation_id'], 'run_id': row['run_id'],
                        'deadline': row['deadline'], 'state': row['state'], 'cancel_requested': row['cancel_requested'],
                        'budget': row['config']['budget'],
                        'has_command': row['command'] is not None, 'effect': ef, 'execution': execution,
                        'native_operations': ops}
                h.write(state / 'inspection.json', {'observed_at': time.time(), 'rows': values})
            except Exception:
                pass
    threading.Thread(target=inspect, daemon=True).start()
    try:
        server.serve_forever()
    except Exception as exc:
        from dispatcher_sdk.agents.host import HostError
        if type(exc) is not HostError:
            raise
        h.write(state / 'host-exit.json', {'kind': 'recovery_required', 'app_close_returned': True})
    else:
        h.write(state / 'host-exit.json', {'kind': 'closed', 'app_close_returned': True})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--expected-site-packages'); p.add_argument('--output'); p.add_argument('--opencode', default='opencode'); p.add_argument('--model')
    p.add_argument('--provider-resources'); p.add_argument('--budget', type=int, default=180)
    p.add_argument('--timeout', type=int, default=600); p.add_argument('--worker', action='store_true'); p.add_argument('--state')
    a = p.parse_args()
    if not 30 <= a.budget <= 180 or not 30 <= a.timeout <= 600:
        p.error('budget must be 30..180 and timeout 30..600')
    if a.worker:
        if not a.state: p.error('worker requires state')
        worker(a); return 0
    if not a.output or not a.expected_site_packages: p.error('--output and --expected-site-packages required')
    h = helper(); output = Path(a.output).resolve(); output.mkdir(mode=0o700, parents=True, exist_ok=False)
    state = output / 'state'; state.mkdir(mode=0o700)
    report = {'status': 'not_run', 'checks': {}, 'facts': {}, 'cleanup': []}
    process = None; client = None; processes = []; deadline = time.monotonic() + a.timeout
    def until(fn, *, original_deadline=None):
        while time.monotonic() < deadline and (original_deadline is None or time.time() < original_deadline):
            result = fn()
            if result: return result
            time.sleep(.1)
        return None
    def start():
        cmd = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', '--state', str(state),
               '--budget', str(a.budget), '--timeout', str(a.timeout), '--opencode', a.opencode]
        if a.model: cmd += ['--model', a.model]
        if a.provider_resources: cmd += ['--provider-resources', a.provider_resources]
        proc = subprocess.Popen(cmd, cwd=state, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        processes.append(proc)
        if not until(lambda: (state / 'agent-host.json').exists() or proc.poll() is not None) or proc.poll() is not None:
            raise RuntimeError('host startup not observed')
        return proc
    def stop(proc, client):
        if proc.poll() is None:
            try:
                client.stop(mode='drain', timeout=5)
            except Exception:
                pass
            try: proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait(timeout=5)
                report['cleanup'].append({'host': 'forced_sigkill', 'exit_code': proc.returncode, 'native_cleanup': 'unknown'})
                return
        exit_path = state / 'host-exit.json'
        exit_fact = json.loads(exit_path.read_text()) if exit_path.exists() else None
        report['cleanup'].append({'host': 'stopped', 'exit_code': proc.returncode, 'close': exit_fact})
    def inspect():
        path = state / 'inspection.json'
        return json.loads(path.read_text()) if path.exists() else None
    def sends():
        path = state / 'sends.jsonl'
        counts = {}
        if path.exists():
            for line in path.read_text().splitlines():
                identity = json.loads(line)['invocation_id']
                counts[identity] = counts.get(identity, 0) + 1
        return counts
    def entries():
        path = state / 'entries.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    def entry_count(identity):
        return sum(event.get('invocation_id') == identity for event in entries())
    try:
        _, _, _, environment = h.environment(a)
        if not Path(environment['module']).is_relative_to(Path(a.expected_site_packages).resolve()):
            raise RuntimeError('installed package origin mismatch')
        report['facts']['environment'] = environment
        from dispatcher_sdk.agents.host import AgentClient, HostError
        process = start(); client = AgentClient(state)
        first = client.submit('worker', 'Reply OK.', request_id='permission-first', session_key='A')
        if not until(lambda: (state / 'sent.json').exists()): raise RuntimeError('upstream write not observed')
        marker = json.loads((state / 'sent.json').read_text())
        entry = json.loads((state / ('entry-' + first['invocation_id'] + '.json')).read_text())
        pre_at = time.time()
        pre = until(lambda: (lambda z: z if z and z['observed_at'] >= pre_at and (z['rows'].get('permission-first', {}).get('effect') or {}).get('state') == 'performing' else None)(inspect()), original_deadline=marker['deadline'])
        if pre is None: raise RuntimeError('pre-revocation authority not observed')
        pre_row = pre['rows']['permission-first']['evidence']
        report['facts']['before_revoke'] = {'entry': entry, 'evidence': pre_row, 'observed_at': pre['observed_at']}
        report['checks']['entry_authority'] = (entry['invocation_id'] == first['invocation_id']
            and entry['deadline'] == marker['deadline'] == pre_row['deadline'] == pre_row['command_deadline_at']
            and pre_row['execution']['state'] == 'running' and pre_row['effect']['state'] == 'performing'
            and pre_row['effect']['request'] == {'invocation_id': first['invocation_id']} and pre_row['admission'] is not None
            and 0 < pre_row['deadline'] - pre_row['created'] <= a.budget
            and pre_row['command_identity']['execution_id'] == marker['execution_id'] == pre_row['execution']['execution_id']
            and all(pre_row['execution'][key] == entry['lease'][key] for key in ('attempt', 'fence'))
            and pre_row['admission']['run_id'] == first['run_id'] and pre_row['admission']['state'] == 'running'
            and type(pre_row['admission']['generation']) is int and type(pre_row['admission']['revision']) is int
            and pre_row['usage']['agent_calls']['spent'] == 1 and pre_row['usage']['model_turns']['spent'] >= 1
            and all(entry['lease'][key] == marker[key] == pre_row['effect'][key] for key in ('execution_id', 'lease_id', 'attempt', 'fence')))
        queued = client.submit('worker', 'Reply QUEUED.', request_id='permission-queued', session_key='A')
        first_before = client.status(invocation_id=first['invocation_id'])
        queued_before = client.status(invocation_id=queued['invocation_id'])
        other = client.submit('other', 'Reply OTHER.', request_id='permission-other', session_key='B')
        receipt = client.revoke_permissions('worker', request_id='permission-revoke', reason='native verifier')
        report['facts'].update(revocation=receipt, marker=marker)
        h.write(state / 'release-send', {'released_after_revocation': True})
        report['checks']['receipt'] = (receipt['agent'] == 'worker' and receipt['action'] == 'revoke'
            and receipt['denied'] is True and set(receipt['invocation_ids']) >= {first['invocation_id'], queued['invocation_id']}
            and client.revoke_permissions('worker', request_id='permission-revoke', reason='native verifier') == receipt)
        def proof():
            value = inspect()
            if not value: return None
            x = value['rows'].get('permission-first', {}); q = value['rows'].get('permission-queued', {})
            e = x.get('effect') or {}
            def clean(op):
                rec = op.get('receipt') or {}
                return (op.get('state') == 'cleaned' and rec.get('tree_cleanup') == 'confirmed'
                    and rec.get('operation_id') == op.get('operation_id')
                    and all(op.get(k) == marker.get(k) and rec.get(k) == marker.get(k)
                            for k in ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')))
            return value if (x.get('state') == 'recovery_required' and e.get('state') in ('performing', 'indeterminate')
                and len(x.get('native_operations', [])) == 1
                and all(clean(op) for op in x['native_operations']) and q.get('cancel_requested')
                # Freeze the baseline after normal reconciliation has published
                # quarantine and the queued invocation's cancellation receipt.
                and (x.get('evidence', {}).get('service') or {}).get('quarantined') == 1
                and (q.get('evidence', {}).get('service') or {}).get('quarantined') == 1
                and q.get('state') == 'cancelled'
                and (q.get('evidence', {}).get('finish_receipt') or {}).get('state') == 'cancelled'
                and (q.get('evidence', {}).get('finish_receipt') or {}).get('run_id') == queued['run_id']
                and (q.get('evidence', {}).get('finish_receipt') or {}).get('command_id') == 'finish:' + queued['invocation_id']) else None
        snapshot = until(proof, original_deadline=marker['deadline'])
        if not snapshot: raise RuntimeError('unknown outcome or exact cleanup not observed')
        x = snapshot['rows']['permission-first']; q = snapshot['rows']['permission-queued']; e = x['effect']
        status = client.status(invocation_id=first['invocation_id']); qs = client.status(invocation_id=queued['invocation_id'])
        report['facts']['after_revoke'] = {'inspection': snapshot, 'first': status, 'queued': qs}
        report['checks']['unknown_and_cleanup'] = (x['cancel_requested'] and status['state'] == 'recovery_required'
            and e['name'] == 'agent.runtime' and all(e[k] == marker[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id'))
            and e['recovery_id'] is None and e['recovery_decision'] is None and e['resolved_at'] is None)
        report['checks']['original_authority'] = (first_before['deadline'] == marker['deadline'] == status['deadline']
            and first_before['run']['usage'] == status['run']['usage'] and status['permission_revocation'] is not None
            and x['evidence']['created'] == pre_row['created']
            and x['evidence']['frozen_budget'] == pre_row['frozen_budget']
            and x['evidence']['command_deadline_at'] == pre_row['command_deadline_at']
            and x['evidence']['command_identity'] == pre_row['command_identity']
            and x['evidence']['admission'] == pre_row['admission']
            and x['budget']['seconds'] == a.budget and x['budget']['agent_calls'] == 8 and x['budget']['model_turns'] == 12
            and all(status['run']['usage'][unit]['spent'] <= x['budget'][unit] for unit in ('agent_calls', 'model_turns')))
        report['checks']['queued_never_dispatched'] = (queued_before['service']['state'] == 'queued' and not q['has_command']
            and q['effect'] is None and not q['native_operations'] and q['state'] == 'cancelled'
            and q['evidence']['result_code'] == 'agent_permissions_revoked' and qs['deadline'] == queued_before['deadline']
            and all(qs['run']['usage'][k]['spent'] == 0 for k in ('agent_calls', 'model_turns')))
        def done(identity):
            s = client.status(invocation_id=identity)
            return s if s['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required') else None
        other_deadline = client.status(invocation_id=other['invocation_id'])['deadline']
        other_status = until(lambda: done(other['invocation_id']), original_deadline=min(other_deadline, marker['deadline']))
        other_evidence = until(lambda: (lambda z: z['rows'].get('permission-other', {}).get('evidence') if z and z['rows'].get('permission-other', {}).get('evidence', {}).get('ordinary_success') else None)(inspect()), original_deadline=min(other_deadline, marker['deadline']))
        report['checks']['other_role_succeeded'] = bool(other_status and other_status['state'] == 'succeeded' and other_evidence
            and other_evidence['deadline'] == other_deadline and other_evidence['frozen_budget']['seconds'] == a.budget)
        report['facts']['other_evidence'] = other_evidence
        before_sends = sends(); stop(process, client); process = None
        (state / 'agent-host.json').unlink(missing_ok=True)
        (state / 'host-exit.json').unlink(missing_ok=True)
        process = start(); client = AgentClient(state)
        report['checks']['denial_persists'] = client.permissions_status('worker')['denied'] is True
        client.resume('worker')
        report['checks']['service_resumed_with_permissions_denied'] = (
            client.status(agent='worker')['worker']['accepting'] is True
            and client.permissions_status('worker')['denied'] is True)
        try:
            client.submit('worker', 'Denied.', request_id='permission-denied', session_key='C')
            denied = False
        except HostError as exc:
            denied = str(exc) == 'agent_permissions_revoked'
        report['checks']['new_work_denied'] = denied
        restarted_at = time.time()
        def restarted_proof():
            value = inspect()
            return value if value and value.get('observed_at', 0) >= restarted_at else None
        restart_evidence = until(restarted_proof, original_deadline=marker['deadline'])
        if restart_evidence is None: raise RuntimeError('restart evidence not observed within deadline')
        replayed = client.submit('worker', 'Reply OK.', request_id='permission-first', session_key='A')
        old = client.status(invocation_id=first['invocation_id'])
        observation_start = time.monotonic()
        observation_wall_start = time.time()
        enough = observation_start + 2.6 < deadline and time.time() + 2.6 < marker['deadline']
        if enough:
            while time.monotonic() < observation_start + 2:
                time.sleep(min(.1, observation_start + 2 - time.monotonic()))
        post_at = time.time()
        def post_replay_proof():
            value = inspect()
            return value if value and value.get('observed_at', 0) >= post_at else None
        post_replay = until(post_replay_proof, original_deadline=marker['deadline']) if enough else None
        old_after = client.status(invocation_id=first['invocation_id']) if post_replay is not None else None
        report['facts']['replay_observation'] = {'started_at': observation_wall_start,
            'observation_seconds': time.monotonic() - observation_start, 'before': restart_evidence, 'after': post_replay}
        report['checks']['stable_unknown_after_restart'] = (enough and post_replay is not None and old_after == old
            and post_replay['rows']['permission-first'] == restart_evidence['rows']['permission-first']
            and post_replay['rows']['permission-queued'] == restart_evidence['rows']['permission-queued']
            and replayed['invocation_id'] == first['invocation_id']
            and replayed['run_id'] == first['run_id'] and old['invocation_id'] == first['invocation_id']
            and old['run_id'] == first['run_id'] and old['deadline'] == marker['deadline']
            and old['state'] == 'recovery_required' and old['run']['usage'] == status['run']['usage']
            and restart_evidence is not None and restart_evidence['rows']['permission-first'] == x
            and restart_evidence['rows']['permission-queued'] == q
            and sends().get(first['invocation_id'], 0) == before_sends.get(first['invocation_id'], 0)
            and sends().get(queued['invocation_id'], 0) == before_sends.get(queued['invocation_id'], 0)
            and entry_count(first['invocation_id']) == 1 and entry_count(queued['invocation_id']) == 0)
        restore = client.restore_permissions('worker', request_id='permission-restore')
        report['facts']['restore'] = restore
        fresh = client.submit('worker', 'Reply FRESH.', request_id='permission-fresh', session_key='C')
        fresh_deadline = client.status(invocation_id=fresh['invocation_id'])['deadline']
        fresh_status = until(lambda: done(fresh['invocation_id']), original_deadline=fresh_deadline)
        old_final = client.status(invocation_id=first['invocation_id'])
        fresh_evidence = until(lambda: (lambda z: z['rows'].get('permission-fresh', {}).get('evidence') if z and z['rows'].get('permission-fresh', {}).get('evidence', {}).get('ordinary_success') else None)(inspect()), original_deadline=fresh_deadline)
        report['facts']['fresh_evidence'] = fresh_evidence
        report['checks']['restore_future_only'] = (restore['denied'] is False and restore['generation'] > receipt['generation']
            and fresh['run_id'] != first['run_id'] and bool(fresh_status and fresh_status['state'] == 'succeeded')
            and fresh_evidence is not None and fresh_evidence['deadline'] == fresh_deadline
            and fresh_evidence['frozen_budget']['seconds'] == a.budget
            and old_final['state'] == 'recovery_required' and old_final['deadline'] == marker['deadline']
            and sends().get(first['invocation_id'], 0) == before_sends.get(first['invocation_id'], 0)
            and sends().get(queued['invocation_id'], 0) == before_sends.get(queued['invocation_id'], 0)
            and entry_count(first['invocation_id']) == 1 and entry_count(queued['invocation_id']) == 0)
        recorded_entries = entries()
        report['facts']['adapter_entries'] = recorded_entries
        expected_entries = {first['invocation_id'], other['invocation_id'], fresh['invocation_id']}
        report['checks']['single_original_entries'] = (len(recorded_entries) == 3
            and all(type(event) is dict and event.get('invocation_id') in expected_entries for event in recorded_entries)
            and all(entry_count(identity) == 1 for identity in expected_entries)
            and entry_count(queued['invocation_id']) == 0)
        all_sends = sends()
        report['checks']['send_attribution'] = (all_sends.get(first['invocation_id'], 0) >= 1
            and all_sends.get(queued['invocation_id'], 0) == 0
            and all(type(key) is str and key in {first['invocation_id'], other['invocation_id'], fresh['invocation_id']} for key in all_sends))
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed'; report['facts']['error_type'] = type(exc).__name__
    finally:
        for owned_process in processes:
            if owned_process is process or owned_process.poll() is None:
                stop(owned_process, client)
        if any(item['host'] != 'stopped' or item['exit_code'] != 0 or not (item.get('close') or {}).get('app_close_returned') for item in report['cleanup']): report['status'] = 'failed'
        if report['status'] == 'passed':
            report['checks']['close_did_not_restart_work'] = entries() == recorded_entries and sends() == all_sends
            if not report['checks']['close_did_not_restart_work']:
                report['status'] = 'failed'
        h.write(output / 'report.json', report)
    return 0 if report['status'] == 'passed' else 1

if __name__ == '__main__':
    raise SystemExit(main())
