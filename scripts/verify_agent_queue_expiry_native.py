#!/usr/bin/env python3
"""Guarded installed-OpenCode evidence for one queued service expiry.

A host admission gate holds a claimed owner and then delays the queued request's
claim until its already-frozen deadline. It places the expiry window; it does
not simulate an SDK result, provider response, or production scheduling latency.
The unrelated key makes an actual OpenCode call. Host reopen is a clean
AgentApp close/reopen in the same OS process, not an OS-process restart.
This is not all of G15.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def save(path, value):
    temp = path.with_name(path.name + '.tmp')
    with os.fdopen(os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        json.dump(value, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=120)
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 180 or not args.budget + 30 <= args.timeout <= 600:
        parser.error('isolated Python, original budget 30..180 and case timeout budget+30..600 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    report = {'status': 'not_run', 'checks': {}, 'facts': {}, 'cleanup': [],
        'scope': 'one queued service request expires without dispatch and remains so across same-process clean AgentApp close/reopen',
        'limitations': ['test-only host admission gates place the expiry; not production latency evidence',
                        'does not cover parent-child cancellation, token budgets, or all G15']}
    checks, facts = report['checks'], report['facts']
    app = None
    attempted = False
    original_proxy = None
    entry_lock = threading.Lock()
    entries, sends = [], []
    owner_claimed = threading.Event()
    allow_claims = threading.Event()
    case_end = time.monotonic() + args.timeout
    try:
        import importlib.metadata
        import dispatcher_sdk.agents as installed_agents
        if not Path(installed_agents.__file__).resolve().is_relative_to(Path(args.expected_site_packages).resolve()):
            raise RuntimeError('installed package origin mismatch')
        if importlib.metadata.version('dispatcher-sdk') != '0.8.0':
            raise RuntimeError('installed package version mismatch')
        control = load('queue_expiry_environment', 'verify_agent_control.py')
        helper = load('queue_expiry_mailbox', 'verify_agent_mailbox_native.py')
        agents, native, model, facts['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.opencode as opencode
        original_proxy = opencode.MeteredProxy
        class ObservedProxy(original_proxy):
            def wait_io(self, function, *, connection=None):
                value = super().wait_io(function, connection=connection)
                code = getattr(function, '__code__', None)
                if code is not None and 'request' in code.co_names:
                    with entry_lock:
                        sends.append(self.context.row['request_id'])
                return value
        class ObservedAdapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def capabilities(self):
                return native.capabilities()
            def execute(self, request, context):
                with entry_lock:
                    entries.append(context.row['request_id'])
                return native.execute(request, context)
        opencode.MeteredProxy = ObservedProxy
        spec = agents.ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
            'mailbox': {'policy': 'queue', 'capacity': 2}}},
            defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                      'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 16}})
        state = output / 'state'
        app = agents.AgentApp(spec, state_dir=state, adapter=ObservedAdapter())
        original_claim = app.services.claim
        def gated_claim(row):
            if row['request_id'] == 'queued' and not allow_claims.is_set():
                return False
            claimed = original_claim(row)
            if claimed and row['request_id'] == 'owner' and not allow_claims.is_set():
                owner_claimed.set()
                return False
            return claimed
        app.services.claim = gated_claim
        owner = app.worker('Owner request.', request_id='owner', session_key='A')
        attempted = True
        if not owner_claimed.wait(min(10, max(0, case_end - time.monotonic()))):
            facts['window'] = 'owner claim not observed'
            return 1
        queued = app.worker('Queued request.', request_id='queued', session_key='A')
        other = app.worker('Reply exactly QUEUE_OTHER_OK.', request_id='other', session_key='B')
        before = helper.snapshot(app, queued)
        initial_owner = helper.snapshot(app, owner)
        facts['queued_initial'] = before
        checks['same_key_queue_before_expiry'] = (initial_owner['service']['state'] == 'active'
            and initial_owner['service']['owner'] == owner.invocation_id
            and before['service']['state'] == 'queued' and before['deadline'] > time.time()
            and before['command_execution_id'] is None and before['effect'] is None
            and before['native_operations'] == [] and not before['stable_execution_present']
            and all(before['usage'][unit]['spent'] == 0 for unit in ('agent_calls', 'model_turns')))
        if not checks['same_key_queue_before_expiry']:
            raise RuntimeError('actual queued placement was not observed')
        other_limit = min(case_end, time.monotonic() + max(.01, app.store.get(other.invocation_id)['deadline'] - time.time()))
        result = other.run.wait(max(.01, other_limit - time.monotonic()))
        other_snapshot = helper.snapshot(app, other)
        other_execution = app.runtime.kernel.get(other_snapshot['command_execution_id'])
        other_limits = app.runtime.kernel.get_execution_limits(other_execution.execution_id)
        facts['other_sdk'] = {'execution_id': other_execution.execution_id,
            'command_deadline_at': other_execution.command.deadline_at, 'limits': other_limits}
        checks['unrelated_real_service_success'] = (result == 'QUEUE_OTHER_OK'
            and mailbox_success(helper, app, other_snapshot))
        # The same original queue deadline determines release; the test gate
        # never grants a later deadline or fabricates cancellation.
        while time.time() < before['deadline'] and time.monotonic() < case_end:
            time.sleep(min(.1, max(.001, before['deadline'] - time.time())))
        if time.time() < before['deadline']:
            raise TimeoutError('original queued deadline not reached inside case window')
        facts['queue_release_at'] = time.time()
        allow_claims.set()
        while time.monotonic() < case_end:
            after = helper.snapshot(app, queued)
            if after['state'] == 'cancelled' and after['finish_receipt'] is not None:
                break
            time.sleep(.05)
        else:
            raise TimeoutError('queued cancellation and finish not observed')
        facts['queued_after_expiry'] = after
        checks['expired_without_execution'] = (after['state'] == 'cancelled'
            and after['invocation_id'] == before['invocation_id'] and after['run_id'] == before['run_id']
            and after['created'] == before['created'] and after['deadline'] == before['deadline']
            and after['frozen_budget'] == before['frozen_budget'] and after['command_execution_id'] is None
            and after['effect'] is None and after['native_operations'] == [] and not after['stable_execution_present']
            and all(after['usage'][u]['spent'] == 0 and after['usage'][u]['reserved'] == 0
                    and after['usage'][u]['unknown_count'] == 0 for u in ('agent_calls', 'model_turns'))
            and after['finish_receipt']['state'] == 'cancelled'
            and after['finish_receipt']['run_id'] == after['run_id'])
        with entry_lock:
            checks['no_queued_native_entry_or_send'] = (entries == ['other'] and len(sends) >= 1
                and all(name == 'other' for name in sends))
            facts['native_entry_counts'] = {name: entries.count(name) for name in ('owner', 'queued', 'other')}
            facts['provider_send_counts'] = {name: sends.count(name) for name in ('owner', 'queued', 'other')}
        checks['original_budgets'] = all(s['deadline'] == s['created'] + args.budget
            and s['frozen_budget']['seconds'] == args.budget and s['frozen_budget']['agent_calls'] == 8
            and s['frozen_budget']['model_turns'] == 16 for s in (initial_owner, before, other_snapshot))
        facts['other'] = other_snapshot
        app.close(timeout=10)
        report['cleanup'].append('original host closed')
        app = None
        app = agents.AgentApp(spec, state_dir=state, adapter=ObservedAdapter())
        app.start()
        replay = app.worker('Queued request.', request_id='queued', session_key='A')
        reopened = helper.snapshot(app, replay)
        time.sleep(.5)
        stable = helper.snapshot(app, replay)
        with entry_lock:
            no_repeat = entries == ['other'] and len(sends) >= 1 and all(name == 'other' for name in sends)
        checks['reopen_replay_retains_expiry'] = (reopened == stable and no_repeat and
            all(stable[k] == after[k] for k in ('invocation_id', 'run_id', 'created', 'deadline',
                'frozen_budget', 'state', 'command_execution_id', 'effect', 'native_operations', 'usage', 'finish_receipt')))
        facts['queued_after_reopen'] = stable
        app.close(timeout=10)
        app = None
        report['cleanup'].append('reopened host closed')
        report['status'] = 'passed' if all(checks.values()) and len(checks) == 6 else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if attempted else 'not_run'
        facts['error_type'] = type(exc).__name__
    finally:
        allow_claims.set()
        if app is not None:
            try:
                app.close(timeout=10)
                report['cleanup'].append('final host closed')
            except Exception as exc:
                report['cleanup'].append('host cleanup unknown: ' + type(exc).__name__)
                report['status'] = 'failed'
        if original_proxy is not None:
            opencode.MeteredProxy = original_proxy
        save(output / 'report.json', report)
    return 0 if report['status'] == 'passed' else 1


def mailbox_success(helper, app, snap):
    from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
    if not helper.ordinary_success(snap):
        return False
    row = app.store.get(snap['invocation_id'])
    execution = app.runtime.kernel.get(snap['command_execution_id'])
    limits = app.runtime.kernel.get_execution_limits(execution.execution_id)
    if not limits:
        return False
    envelope = BudgetEnvelope.from_dict(limits['envelope'])
    return (execution.command.deadline_at == row['deadline'] and execution.command.to_dict() == row['command']
        and bool(envelope.constraints) and min(c.work_deadline_at for c in envelope.constraints) <= row['deadline']
        and all(0 < snap['usage'][u]['spent'] <= row['config']['budget'][u]
                and snap['usage'][u]['reserved'] == 0 and snap['usage'][u]['unknown_count'] == 0
                for u in ('agent_calls', 'model_turns')))


if __name__ == '__main__':
    raise SystemExit(main())
