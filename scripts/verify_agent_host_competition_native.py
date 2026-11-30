#!/usr/bin/env python3
"""Installed Linux native host competition and durable service stop probe.

The adapter entry gate places the competing host while the original execution
is active. It does not simulate a provider result or prove remote exactly-once.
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

HERE = Path(__file__).resolve().parent


def load(name):
    spec = importlib.util.spec_from_file_location('competition_' + name.replace('.', '_'), HERE / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def installed(args):
    if not sys.flags.isolated:
        raise RuntimeError('isolated interpreter required')
    import dispatcher_sdk
    from importlib.metadata import version
    origin = Path(dispatcher_sdk.__file__).resolve()
    if not origin.is_relative_to(Path(args.expected_site_packages).resolve()) or version('dispatcher-sdk') != '0.8.0':
        raise RuntimeError('unexpected installed SDK')
    return {'module': str(origin), 'version': version('dispatcher-sdk'), 'interpreter': sys.executable}


def append(path, value):
    data = (json.dumps(value, separators=(',', ':')) + '\n').encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        if os.write(fd, data) != len(data):
            raise OSError('partial evidence write')
        os.fsync(fd)
    finally:
        os.close(fd)


def worker(args):
    installed(args)
    helper = load('verify_agent_native_faults.py')
    mailbox = load('verify_agent_mailbox_native.py')
    agents, adapter, model, _ = helper.environment(args)
    from dispatcher_sdk.agents.host import AgentServer
    from dispatcher_sdk.agents import proxy
    state = Path(args.state)
    spec = agents.ApplicationSpec.from_mapping({'schema_version': 1,
        'defaults': {'runtime': {'model': model},
                     'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}},
        'agents': {'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'}}}})
    try:
        server = AgentServer(spec, state_dir=state, adapter=adapter)
    except RuntimeError as error:
        helper.write(state / (args.label + '-outcome.json'), {'outcome': 'rejected',
            'type': type(error).__name__, 'lock_conflict': str(error) == 'another agent host owns this state directory'})
        return
    helper.write(state / (args.label + '-outcome.json'), {'outcome': 'constructed'})
    execute = adapter.execute
    def observed(request, context):
        lease = context.kernel_context.lease
        append(state / 'entries.jsonl', {'host': args.label, 'invocation_id': request.invocation_id,
            'deadline': request.deadline, 'execution_id': lease.execution_id, 'lease_id': lease.lease_id,
            'attempt': lease.attempt, 'fence': lease.fence,
            'sdk_budget': context.kernel_context.budget.to_dict()})
        while not (state / 'release').exists():
            if context.cancelled() or time.time() >= request.deadline:
                raise TimeoutError('original invocation expired at test gate')
            time.sleep(.02)
        return execute(request, context)
    adapter.execute = observed
    local = threading.local()
    wait_io = proxy.MeteredProxy.wait_io
    def observed_wait(owner, function, *, connection=None):
        def invoke():
            local.identity = owner.context.row['invocation_id']
            try:
                return function()
            finally:
                del local.identity
        return wait_io(owner, invoke, connection=connection)
    proxy.MeteredProxy.wait_io = observed_wait
    def wrap(base):
        class Connection(base):
            def request(self, *a, **kw):
                result = super().request(*a, **kw)
                append(state / 'sends.jsonl', {'host': args.label, 'invocation_id': getattr(local, 'identity', None)})
                return result
        return Connection
    proxy.HTTPConnection, proxy.HTTPSConnection = wrap(proxy.HTTPConnection), wrap(proxy.HTTPSConnection)
    def inspect():
        while not server.stopping.wait(.1):
            try:
                observed_at = time.time()
                row = server.app.store.by_request('competition-original')
                if row is None:
                    continue
                snap = mailbox.snapshot(server.app, server.app.invocation(row['invocation_id']))
                snap['command_deadline'] = None if row['command'] is None else row['command'].get('deadline_at')
                execution = None if row['command'] is None else server.app.runtime.kernel.get(row['command']['execution_id'])
                snap['live_lease'] = None if execution is None or execution.lease is None else execution.lease.to_dict()
                snap['admission'] = server.app.orchestrator.get_command_receipt(row['run_id'], 'admit:' + row['invocation_id'])
                limits = None if row['command'] is None else server.app.runtime.kernel.get_execution_limits(row['command']['execution_id'])
                snap['limits'] = None if limits is None else {**{k: limits[k] for k in (
                    'execution_id', 'entry_attempt', 'entry_fence', 'clock_status')},
                    'constraints': limits['envelope']['constraints']}
                result = row.get('result') or {}
                snap['opencode_version'] = ((result.get('value') or {}).get('metadata') or {}).get('opencode_version')
                helper.write(state / (args.label + '-snapshot.json'), {'observed_at': observed_at, 'snapshot': snap})
            except Exception:
                continue
    threading.Thread(target=inspect, daemon=True).start()
    server.serve_forever()
    helper.write(state / (args.label + '-closed.json'), {'closed': True})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ('expected-site-packages', 'output', 'opencode', 'model', 'provider-resources', 'state', 'label'):
        p.add_argument('--' + key)
    p.add_argument('--worker', action='store_true')
    p.add_argument('--budget', type=int, default=120)
    p.add_argument('--timeout', type=int, default=420)
    args = p.parse_args()
    if not args.expected_site_packages:
        p.error('expected site-packages required')
    if args.worker:
        worker(args)
        return 0
    if not all((args.output, args.opencode, args.model, args.provider_resources)) or not 30 <= args.budget <= 300 or not args.budget + 30 <= args.timeout <= 1200:
        p.error('fresh output, native configuration and finite original budgets required')
    if not sys.platform.startswith('linux'):
        p.error('this verifier requires its Linux descendant supervisor')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    for name, variable in (('home', 'HOME'), ('config', 'XDG_CONFIG_HOME'), ('data', 'XDG_DATA_HOME'),
                           ('cache', 'XDG_CACHE_HOME'), ('xdg-state', 'XDG_STATE_HOME')):
        path = output / name
        path.mkdir(mode=0o700)
        os.environ[variable] = str(path)
    helper = load('verify_agent_native_faults.py')
    mailbox = load('verify_agent_mailbox_native.py')
    state = output / 'state'
    state.mkdir(mode=0o700)
    report = {'status': 'failed', 'checks': {}, 'facts': {}, 'cleanup': [],
              'limitations': 'Entry gate places competition only; no remote exactly-once or whole G16 claim.'}
    processes = []
    end = time.monotonic() + args.timeout
    def until(fn, wall=None):
        while time.monotonic() < end and (wall is None or time.time() < wall):
            value = fn()
            if value:
                return value
            time.sleep(.05)
        raise TimeoutError('original case or invocation deadline reached')
    def read(path):
        try:
            return json.loads(path.read_text())
        except (OSError, ValueError):
            return None
    def records(name):
        path = state / name
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    def launch(label):
        command = [sys.executable, '-I', str(Path(__file__).resolve()), '--worker', '--label', label,
            '--state', str(state), '--expected-site-packages', args.expected_site_packages,
            '--opencode', args.opencode, '--model', args.model, '--provider-resources', args.provider_resources,
            '--budget', str(args.budget), '--timeout', str(args.timeout)]
        controller_fd = os.pidfd_open(os.getpid())
        try:
            proc = subprocess.Popen([sys.executable, '-I', str(HERE / 'agent_fault_supervisor.py'),
                '--controller-fd', str(controller_fd), '--cleanup-seconds', '7', '--exit-grace', '5', '--', *command],
                pass_fds=(controller_fd,), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        finally:
            os.close(controller_fd)
        processes.append(proc)
        return proc
    def finish(proc, wall=None):
        remaining = end - time.monotonic()
        if wall is not None:
            remaining = min(remaining, wall - time.time())
        if remaining <= 0:
            raise TimeoutError('case deadline reached during cleanup')
        out, _ = proc.communicate(timeout=remaining)
        items = [json.loads(line) for line in out.splitlines()]
        if proc.returncode != 0 or len(items) != 1 or not items[0].get('cleanup_confirmed'):
            raise RuntimeError('host containment not confirmed')
        report['cleanup'].append(items[0])
        return items[0]
    try:
        report['facts']['installed'] = installed(args)
        _, _, _, environment = helper.environment(args)
        if not Path(environment['module']).is_relative_to(Path(args.expected_site_packages).resolve()):
            raise RuntimeError('native adapter origin mismatch')
        report['facts']['environment'] = environment
        from dispatcher_sdk.agents.host import AgentClient, HostError
        owner = launch('owner')
        until(lambda: (state / 'agent-host.json').exists() or owner.poll() is not None)
        if owner.poll() is not None or read(state / 'owner-outcome.json') != {'outcome': 'constructed'}:
            raise RuntimeError('owner failed to start')
        client = AgentClient(state)
        first = client.submit('worker', 'Reply OK.', request_id='competition-original', session_key='A')
        before = client.status(invocation_id=first['invocation_id'])
        entries = until(lambda: records('entries.jsonl'), before['deadline'])
        def performing():
            value = read(state / 'owner-snapshot.json')
            return value if value and (value['snapshot'].get('effect') or {}).get('state') == 'performing' else None
        before_snapshot = until(performing, before['deadline'])['snapshot']
        descriptor = (state / 'agent-host.json').read_bytes()
        competitor = launch('competitor')
        competing = finish(competitor, before['deadline'])
        competitor_exited_at = time.time()
        if competitor_exited_at >= before['deadline']:
            raise TimeoutError('competitor exited after original invocation deadline')
        after_competition = until(lambda: (lambda value: value if value and
            value['observed_at'] > competitor_exited_at else None)(read(state / 'owner-snapshot.json')),
            before['deadline'])
        active = after_competition['snapshot']
        lease = active.get('live_lease') or {}
        active_effect = active.get('effect') or {}
        report['facts']['after_competition'] = after_competition
        outcome = read(state / 'competitor-outcome.json')
        report['checks']['exclusive_host'] = (competing['root_exit'] == 0 and competing['kill_signals'] == 0
            and outcome == {'outcome': 'rejected', 'type': 'RuntimeError', 'lock_conflict': True}
            and (state / 'agent-host.json').read_bytes() == descriptor
            and active_effect.get('state') == 'performing' and active['execution']['state'] == 'running'
            and all(active_effect.get(k) == before_snapshot['effect'][k] == entries[0][k]
                    for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
            and active_effect.get('effect_id') == before_snapshot['effect']['effect_id']
            and all(lease.get(k) == entries[0][k] for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
            and lease.get('expires_at', 0) > time.time() and time.time() < before['deadline']
            and len(entries) == 1 and entries[0]['host'] == 'owner'
            and entries[0]['invocation_id'] == first['invocation_id'] and records('sends.jsonl') == [])
        helper.write(state / 'release', {'release': True})
        def success():
            value = read(state / 'owner-snapshot.json')
            if not value:
                return None
            snap = value['snapshot']
            service = snap.get('service') or {}
            predicates = {
                'ordinary_success': mailbox.ordinary_success(snap),
                'service_settled': service.get('state') == 'settled',
                'service_owner_released': service.get('owner') is None,
                'observed_before_original_deadline': value['observed_at'] < before['deadline'],
            }
            report['facts']['last_pre_stop_observation'] = value
            report['facts']['pre_stop_predicates'] = predicates
            # Regular AgentApp pumps settle service ownership after exact
            # ordinary completion and cleanup, independently of host close.
            return value if all(predicates.values()) else None
        completed = until(success, before['deadline'])['snapshot']
        after = client.status(invocation_id=first['invocation_id'])
        entry = entries[0]
        effect = completed['effect']
        sends = records('sends.jsonl')
        limits = completed['limits'] or {}
        constraints = limits.get('constraints', [])
        command_bounds = [item for item in constraints if item['origin_id'] == 'command:' + entry['execution_id']]
        hard = entry['sdk_budget'].get('effective_hard_deadline_at')
        report['checks']['original_success_and_authority'] = (completed['run_id'] == first['run_id']
            and completed['invocation_id'] == first['invocation_id'] and completed['deadline'] == before['deadline']
            and completed['command_deadline'] == before['deadline'] and entry['deadline'] == before['deadline']
            and completed['frozen_budget']['seconds'] == args.budget and completed['frozen_budget']['agent_calls'] == 4
            and completed['frozen_budget']['model_turns'] == 16
            and completed['deadline'] == completed['created'] + args.budget
            and completed['usage']['agent_calls']['spent'] == 1
            and all(entry[k] == effect[k] for k in ('execution_id', 'lease_id', 'attempt', 'fence'))
            and all(before_snapshot['effect'][k] == effect[k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'name', 'request'))
            and completed['command_execution_id'] == entry['execution_id']
            and completed['admission'] is not None and completed['admission']['run_id'] == first['run_id']
            and all(type(completed['admission'][k]) is int for k in ('generation', 'revision'))
            and before_snapshot['admission'] == completed['admission']
            and limits.get('clock_status') == entry['sdk_budget'].get('clock_status') == 'trusted'
            and limits.get('execution_id') == entry['execution_id']
            and (limits.get('entry_attempt'), limits.get('entry_fence')) == (entry['attempt'], entry['fence'])
            and type(hard) in (int, float) and hard <= before['deadline'] and bool(constraints)
            and min(item['deadline_at'] for item in constraints) <= before['deadline']
            and len(command_bounds) == 1 and command_bounds[0]['source'] == 'tool'
            and command_bounds[0]['deadline_at'] == before['deadline']
            and completed['opencode_version'] == '1.18.32'
            and len(records('entries.jsonl')) == 1 and bool(sends)
            and all(x == {'host': 'owner', 'invocation_id': first['invocation_id']} for x in sends)
            and completed['usage']['model_turns']['spent'] >= len(sends))
        report['facts']['original'] = completed
        report['facts']['send_count'] = len(sends)
        client.stop(mode='drain', timeout=10)
        owner_result = finish(owner)
        report['checks']['owner_closed'] = (owner_result['root_exit'] == 0 and owner_result['kill_signals'] == 0
            and read(state / 'owner-closed.json') == {'closed': True} and not (state / 'agent-host.json').exists())
        reopen = launch('reopen')
        until(lambda: (state / 'agent-host.json').exists() or reopen.poll() is not None)
        if reopen.poll() is not None:
            raise RuntimeError('reopen failed')
        reopened = AgentClient(state)
        status = reopened.status(agent='worker')['worker']
        try:
            reopened.submit('worker', 'New request.', request_id='competition-denied', session_key='B')
            denied = False
        except HostError as error:
            denied = str(error) == 'ServiceError'
        replay = reopened.submit('worker', 'Reply OK.', request_id='competition-original', session_key='A')
        replayed = reopened.status(invocation_id=first['invocation_id'])
        restarted = until(lambda: read(state / 'reopen-snapshot.json'), before['deadline'])['snapshot']
        replay_checks = {
            'service_remains_stopped': status is not None and status['accepting'] is False,
            'new_request_denied': denied,
            'same_submission_receipt': replay == first,
            'same_invocation_status': replayed == after,
            'same_settled_snapshot': restarted == completed,
            'no_new_adapter_entry': records('entries.jsonl') == entries,
            'no_new_model_send': records('sends.jsonl') == sends,
        }
        report['facts']['reopen_comparisons'] = replay_checks
        report['facts']['reopen_status'] = status
        report['facts']['replayed_status'] = replayed
        report['facts']['original_status'] = after
        report['facts']['reopened_snapshot'] = restarted
        report['checks']['stopped_and_stable_replay'] = all(replay_checks.values())
        reopened.stop(mode='drain', timeout=10)
        reopened_result = finish(reopen)
        report['checks']['reopen_closed'] = (reopened_result['root_exit'] == 0 and reopened_result['kill_signals'] == 0
            and read(state / 'reopen-closed.json') == {'closed': True})
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as error:
        report['facts']['error_type'] = type(error).__name__
    finally:
        try:
            helper.write(state / 'release', {'cleanup': True})
        except OSError:
            pass
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=9)
                except subprocess.TimeoutExpired:
                    report['facts']['containment'] = 'supervisor_retained_incomplete'
                report['status'] = 'failed'
        helper.write(output / 'report.json', report)
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
