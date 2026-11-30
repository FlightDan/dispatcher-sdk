#!/usr/bin/env python3
"""Guarded native acceptance for one proven work-directory preparation failure then success.

The fault is injected before any native endpoint acquisition or Popen. No provider payloads, credentials or raw
model responses are retained. A passing result does not establish HTTP retry.
"""
import argparse
import copy
import errno
import importlib.util
import json
import os
from pathlib import Path
import sys
import time


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources', required=True)
    parser.add_argument('--budget', type=int, default=150)
    args = parser.parse_args()
    if not sys.flags.isolated or not 10 <= args.budget <= 180:
        parser.error('isolated interpreter and budget 10..180 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
              'scope': 'one transient work-directory preparation failure before native acquisition; no submitted-message retry'}
    app = invocation = original_prepare = None
    invoked = False
    entries, requests, endpoints, tool_tokens, fault_facts = [], [], [], [], []
    calls = 0
    exhaust = False
    active_context = None
    try:
        control = load('retry_control', 'verify_agent_control.py')
        mailbox = load('retry_mailbox', 'verify_agent_mailbox_native.py')
        agents, native, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.opencode as opencode
        original_prepare = opencode._prepare_native_workdir

        def prepare_workdir(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1 or exhaust:
                row = active_context.row
                usage = active_context.app.budget.inspect(row['run_id'], 'agents', 'model_turns')
                fault_facts.append({'model_turns_spent': usage['spent'],
                                    'deadline_unchanged': row['deadline'] == entries[-1]['deadline']})
                raise OSError(errno.EMFILE, 'controlled prelaunch work-directory preparation failure')
            return original_prepare(*args, **kwargs)

        # This point precedes guard/socket/process acquisition. A failed socket
        # acquisition remains unknown and is tested separately, never retried.
        opencode._prepare_native_workdir = prepare_workdir

        class ObservedAdapter:
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                nonlocal active_context
                active_context = context
                requests.append(copy.deepcopy(request))
                entries.append({'invocation_id': request.invocation_id,
                    'deadline': request.deadline, 'session_id': request.session_id,
                    'workspace': str(request.workspace), 'state_dir': str(request.state_dir)})
                endpoints.append(context.tool_endpoint)
                tool_tokens.append(context.tool_token)
                return native.execute(request, context)

        prompt = output / 'prompt.txt'
        with os.fdopen(os.open(prompt, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            stream.write('Reply exactly RETRY_OK, with no quotes or punctuation.')
        spec = agents.ApplicationSpec({'worker': {'prompt': str(prompt)}}, defaults={
            'runtime': {'model': model}, 'recovery': {'technical_retries': 1},
            'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 8}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=ObservedAdapter())
        invocation = app.worker({}, request_id='verified-prelaunch-retry')
        invoked = True
        row = app.store.get(invocation.invocation_id)
        original = {key: row[key] for key in ('invocation_id', 'run_id', 'created', 'deadline')}
        result = invocation.run.wait(max(.01, row['deadline'] - time.time() + 10))
        end = time.monotonic() + 10
        snap = mailbox.snapshot(app, invocation)
        while (snap['effect'] is None or snap['effect']['state'] != 'committed'
               or snap['finish_receipt'] is None) and time.monotonic() < end:
            time.sleep(.05)
            snap = mailbox.snapshot(app, invocation)
        row = app.store.get(invocation.invocation_id)
        metadata = row['result']['value']['metadata']
        operations = snap['native_operations']
        not_launched = [op for op in operations if op['state'] == 'not_launched']
        cleaned = [op for op in operations if op['state'] == 'cleaned']
        identity = {'invocation_id': snap['invocation_id'], 'deadline': snap['deadline'],
                    **{key: snap['effect'][key] for key in
                       ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}}
        exact_abort = (len(not_launched) == 1 and not_launched[0]['receipt'] == {
            'operation_id': not_launched[0]['operation_id'], **identity, 'launch': 'not_launched'}
            and all(not_launched[0].get(key) == value for key, value in identity.items()))
        native_snapshot = {**snap, 'native_operations': cleaned}
        report['identity'] = snap
        report['attempts'] = entries
        report['fault_observations'] = fault_facts
        report['checks'] = {
            'exact_output': result == 'RETRY_OK',
            'one_prelaunch_then_one_launch': calls == 2 and len(operations) == 2 and exact_abort,
            'ordinary_original_runtime_and_exact_cleanup': mailbox.ordinary_success(native_snapshot),
            'single_original_agent_charge': snap['usage']['agent_calls']['spent'] == 1,
            'prelaunch_zero_model_charge': fault_facts == [
                {'model_turns_spent': 0, 'deadline_unchanged': True}],
            'same_attempt_authority_and_workspace': len(entries) == 2 and entries[0] == entries[1],
            'same_complete_runtime_request': len(requests) == 2 and requests[0] == requests[1],
            'fresh_tool_authority': len(endpoints) == len(tool_tokens) == 2
                and all(endpoints) and all(tool_tokens) and tool_tokens[0] != tool_tokens[1],
            'original_run_and_budget': all(snap[key] == value for key, value in original.items())
                and snap['frozen_budget']['seconds'] == args.budget
                and snap['frozen_budget']['agent_calls'] == 4
                and snap['frozen_budget']['model_turns'] == 8
                and 0 < snap['deadline'] - snap['created'] <= args.budget,
            'retry_count': metadata.get('technical_retries') == 1,
            'opencode_version': metadata.get('opencode_version') == '1.18.32'}
        # A distinct original invocation exhausts its frozen retry allowance.
        # Every injected failure remains pre-Popen; no provider action is replayed.
        from dispatcher_sdk.agents.application import AgentExecutionError
        exhaust = True
        before_entries, before_calls = len(entries), calls
        negative = app.worker({}, request_id='verified-prelaunch-exhausted')
        negative_row = app.store.get(negative.invocation_id)
        negative_original = {key: negative_row[key] for key in ('invocation_id', 'run_id', 'created', 'deadline')}
        try:
            negative.run.wait(max(.01, negative_row['deadline'] - time.time()))
            raised = False
        except AgentExecutionError:
            raised = True
        negative_snap = mailbox.snapshot(app, negative)
        while negative_snap['finish_receipt'] is None and time.time() < negative_row['deadline']:
            time.sleep(.05)
            negative_snap = mailbox.snapshot(app, negative)
        negative_row = app.store.get(negative.invocation_id)
        negative_entries = entries[before_entries:]
        effect = negative_snap['effect'] or {}
        identity = {'invocation_id': negative.invocation_id, 'deadline': negative_snap['deadline'],
                    **{key: effect.get(key) for key in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}}
        ops = negative_snap['native_operations']
        exact_aborts = (len(ops) == 2 and len({op['operation_id'] for op in ops}) == 2
            and all(op['state'] == 'not_launched' and all(op.get(k) == v for k, v in identity.items())
                    and op['receipt'] == {'operation_id': op['operation_id'], **identity, 'launch': 'not_launched'}
                    for op in ops))
        before_replay = mailbox.snapshot(app, negative)
        replay = app.worker({}, request_id='verified-prelaunch-exhausted')
        after_replay = mailbox.snapshot(app, replay)
        finish = negative_snap['finish_receipt'] or {}
        report['exhausted'] = {'identity': negative_snap, 'entries': negative_entries,
                               'failure': negative_row['result']['value']['failure']}
        report['checks']['exhausted_failure_preserved_without_replay'] = (raised
            and negative_row['result']['value']['failure']['code'] == 'prelaunch_retries_exhausted'
            and negative_snap['state'] == 'failed' and calls - before_calls == 2
            and len(negative_entries) == 2 and negative_entries[0] == negative_entries[1]
            and exact_aborts and effect.get('name') == 'agent.runtime' and effect.get('state') == 'committed'
            and effect.get('request') == {'invocation_id': negative.invocation_id}
            and all(effect.get(k) is None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
            and negative_snap['execution'] is not None and negative_snap['execution']['state'] == 'succeeded'
            and all(negative_snap['execution'][k] == effect[k] for k in ('execution_id', 'attempt', 'fence'))
            and finish.get('state') == 'failed' and finish.get('run_id') == negative_original['run_id']
            and finish.get('command_id') == 'finish:' + negative.invocation_id
            and all(negative_snap[k] == v for k, v in negative_original.items())
            and negative_snap['usage']['agent_calls']['spent'] == 1
            and negative_snap['usage']['model_turns']['spent'] == 0
            and replay.invocation_id == negative.invocation_id and before_replay == after_replay
            and replay.snapshot['result'] == negative_row['result']
            and len(entries) == before_entries + 2 and calls == before_calls + 2)
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if invoked else 'not_run'
        report['error_type'] = type(exc).__name__
        report['attempts'] = entries
        if app is not None and invocation is not None:
            try:
                report['identity'] = mailbox.snapshot(app, invocation)
            except Exception:
                pass
    finally:
        if original_prepare is not None:
            opencode._prepare_native_workdir = original_prepare
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
            except Exception as exc:
                report['status'] = 'failed'
                report['cleanup_error_type'] = type(exc).__name__
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
