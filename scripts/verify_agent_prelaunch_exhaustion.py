#!/usr/bin/env python3
"""Actual installed OpenCode adapter prelaunch refusals; no model request.

Work-directory faults precede guard process creation. The provider is an
uncredentialed local discard endpoint; Popen is also trapped as a fail guard.
This does not prove recovery after a submitted model request or G12 as a whole.
"""
import argparse
import copy
import errno
import importlib.util
import json
from pathlib import Path
import sys
import time
from unittest.mock import patch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', required=True)
    args = parser.parse_args()
    if not sys.flags.isolated:
        parser.error('isolated installed interpreter required')
    import dispatcher_sdk
    from dispatcher_sdk.agents import AgentApp, ApplicationSpec
    from dispatcher_sdk.agents.application import AgentExecutionError
    import dispatcher_sdk.agents.opencode as native
    if Path(dispatcher_sdk.__file__).is_relative_to(Path(__file__).resolve().parents[1] / 'src'):
        parser.error('installed wheel required')
    output = Path(args.output)
    output.mkdir(parents=False, exist_ok=False)
    helper_spec = importlib.util.spec_from_file_location('prelaunch_snapshot',
        Path(__file__).with_name('verify_agent_mailbox_native.py'))
    helper = importlib.util.module_from_spec(helper_spec)
    helper_spec.loader.exec_module(helper)
    report = {'passed': False, 'module': dispatcher_sdk.__file__, 'cases': [],
        'scope': 'actual OpenCode adapter before process/model acquisition only; not full G12'}
    launches = []

    def forbid_launch(*args, **kwargs):
        launches.append(True)
        raise AssertionError('prelaunch refusal must not start a process')

    try:
        for code, expected, count in ((errno.EMFILE, 'prelaunch_retries_exhausted', 2),
                                      (errno.EINVAL, 'prelaunch_failure', 1)):
            entries, requests = [], []
            adapter = native.OpenCodeAdapter(executable=args.opencode, provider_config={
                'local': {'npm': '@ai-sdk/openai-compatible', 'options': {
                    'baseURL': 'http://127.0.0.1:9/v1', 'apiKey': 'unused-prelaunch-probe'}}})
            original_execute = adapter.execute

            def execute(request, context):
                requests.append(copy.deepcopy(request))
                return original_execute(request, context)

            def fail_workdir(work):
                entries.append(str(work))
                raise OSError(code, 'controlled work-directory refusal')

            adapter.execute = execute
            spec = ApplicationSpec({'worker': {}}, defaults={
                'runtime': {'model': 'local/prelaunch-probe'},
                'recovery': {'technical_retries': 1},
                'budget': {'seconds': 150, 'agent_calls': 4, 'model_turns': 8}})
            with patch.object(native, '_prepare_native_workdir', fail_workdir), \
                    patch.object(native.subprocess, 'Popen', forbid_launch):
                with AgentApp(spec, state_dir=output / str(code), adapter=adapter) as app:
                    invocation = app.worker('Prelaunch refusal probe.', request_id='prelaunch-' + str(code))
                    initial = app.store.get(invocation.invocation_id)
                    original = {k: initial[k] for k in ('invocation_id', 'run_id', 'created', 'deadline')}
                    try:
                        invocation.run.wait(max(.01, initial['deadline'] - time.time()))
                    except AgentExecutionError:
                        pass
                    else:
                        raise AssertionError('prelaunch failure became success')
                    snapshot = helper.snapshot(app, invocation)
                    # Wait only within the original operation budget for finish delivery.
                    while snapshot['finish_receipt'] is None and time.time() < initial['deadline']:
                        time.sleep(.05)
                        snapshot = helper.snapshot(app, invocation)
                    row = app.store.get(invocation.invocation_id)
                    effect = snapshot['effect'] or {}
                    identity = {'invocation_id': invocation.invocation_id, 'deadline': snapshot['deadline'],
                        **{k: effect.get(k) for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}}
                    ops = snapshot['native_operations']
                    before = helper.snapshot(app, invocation)
                    replay = app.worker('Prelaunch refusal probe.', request_id='prelaunch-' + str(code))
                    after = helper.snapshot(app, replay)
                    checks = {
                        'expected_failure': row['result']['value']['failure']['code'] == expected,
                        'bounded_attempts': len(entries) == len(requests) == count,
                        'same_request': all(r == requests[0] for r in requests),
                        'exact_not_launched': len(ops) == count
                            and len({op['operation_id'] for op in ops}) == count
                            and all(op['state'] == 'not_launched'
                                and all(op.get(k) == v for k, v in identity.items())
                                and op['receipt'] == {'operation_id': op['operation_id'],
                                    **identity, 'launch': 'not_launched'} for op in ops),
                        'definite_effect': effect.get('state') == 'committed'
                            and effect.get('name') == 'agent.runtime'
                            and effect.get('request') == {'invocation_id': invocation.invocation_id}
                            and all(effect.get(k) is None for k in
                                ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')),
                        'exact_execution': snapshot['execution'] is not None
                            and snapshot['execution']['state'] == 'succeeded'
                            and all(snapshot['execution'][k] == effect[k]
                                for k in ('execution_id', 'attempt', 'fence')),
                        'failed_finish': snapshot['state'] == 'failed'
                            and bool(snapshot['finish_receipt'])
                            and snapshot['finish_receipt']['state'] == 'failed'
                            and snapshot['finish_receipt']['run_id'] == original['run_id']
                            and snapshot['finish_receipt']['command_id'] == 'finish:' + invocation.invocation_id,
                        'original_budget': all(snapshot[k] == v for k, v in original.items())
                            and snapshot['frozen_budget']['seconds'] == 150
                            and snapshot['frozen_budget']['agent_calls'] == 4
                            and snapshot['frozen_budget']['model_turns'] == 8
                            and 0 < snapshot['deadline'] - snapshot['created'] <= 150,
                        'single_agent_zero_model_charge': snapshot['usage']['agent_calls']['spent'] == 1
                            and snapshot['usage']['model_turns']['spent'] == 0,
                        'replay_no_execution': replay.invocation_id == invocation.invocation_id
                            and before == after and len(entries) == count,
                        'no_process_launch': not launches}
                    report['cases'].append({'errno': code, 'checks': checks, 'snapshot': snapshot,
                        'failure': row['result']['value']['failure'], 'host_close_completed': False})
                report['cases'][-1]['host_close_completed'] = True
        report['passed'] = len(report['cases']) == 2 and all(
            all(case['checks'].values()) and case['host_close_completed'] for case in report['cases'])
    finally:
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
