#!/usr/bin/env python3
"""Native dependency re-observation supplement; not complete G04 acceptance.

Runs the original four-agent graph with a gate on slow and consumer adapters.
Only public producer Invocation.snapshot reads trigger repeated observations;
this is not delivery of a duplicate external event. Uses internal reads for
precise identity evidence. State and provider output are private test data.
"""
from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import json
import math
import re
import os
from pathlib import Path
import sys
import threading
import time


ASSERTION_CODES = {'consumer command mismatch', 'native effect identity mismatch', 'budget mismatch', 'producer version binding mismatch', 'consumer effect changed', 'consumer artifact binding mismatch', 'source checkout package rejected', 'usage mismatch', 'consumer executed prematurely', 'native cleanup identity or receipt mismatch', 'isolated virtual environment required', 'producer fact changed', 'consumer adapter repeated', 'SDK module outside selected package', 'output must be new with existing parent', 'fast fact changed', 'fast producer did not finish', 'fast artifact mismatch', 'original deadline mismatch', 'consumer identity or bindings changed', 'consumer ran twice', 'package must belong to selected virtual environment', 'unexpected invocation graph', 'terminal effect changed', 'OpenCode executable unavailable', 'consumer gate not reached', 'slow producer did not enter', 'consumer admitted before slow completion', 'selected SDK version mismatch', 'selected SDK package mismatch', 'consumer effect mismatch', 'consumer answer mismatch', 'graph incomplete'}


class VerificationError(RuntimeError):
    def __init__(self, code):
        self.code = code if code in ASSERTION_CODES else "unclassified assertion"
        super().__init__(self.code)


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, help='new private directory')
    parser.add_argument('--sdk-package-dir', required=True, help='selected installed dispatcher_sdk directory')
    parser.add_argument('--sdk-version', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources')
    args = parser.parse_args()
    os.umask(0o077)
    output = Path(args.output).absolute()
    require(output.parent.is_dir() and not output.exists(), 'output must be new with existing parent')
    output.mkdir(mode=0o700)
    report_path = output / 'report.json'
    report = {'status': 'incomplete', 'stage': 'preflight', 'observations': [],
              'scope': 'repeated producer-fact observation; not external event delivery or full G04 acceptance',
              'limitations': ['Adapter gates and observation affect timing.',
                'Private installed-package and SDK store reads establish selected facts, not all crash windows.',
                'Receipt checks trust SDK records; no independent OS process-tree proof.',
                'Provider and model data can remain in the private state directory.',
                'Package path and version checks do not establish independently trusted artifact provenance.']}
    def save():
        temporary = output / 'report.tmp'
        with temporary.open('w', encoding='utf-8') as handle:
            json.dump(report, handle, indent=2, allow_nan=False)
        os.replace(temporary, report_path)
    save()
    slow_gate, consumer_gate = threading.Event(), threading.Event()
    failure = None
    sdk_application = None
    entering_exit = False
    try:
        require(sys.flags.isolated and sys.prefix != sys.base_prefix, 'isolated virtual environment required')
        selected = Path(args.sdk_package_dir).resolve(strict=True)
        checkout = Path(__file__).resolve().parents[1]
        require(not selected.is_relative_to(checkout), 'source checkout package rejected')
        import dispatcher_sdk
        import dispatcher_sdk.agents as agents
        from dispatcher_sdk.agents import application, opencode
        sdk_application = application
        require(Path(dispatcher_sdk.__file__).resolve().parent == selected, 'selected SDK package mismatch')
        require(all(selected in Path(module.__file__).resolve().parents for module in (agents, application, opencode)),
                'SDK module outside selected package')
        require(importlib.metadata.version('dispatcher-sdk') == args.sdk_version, 'selected SDK version mismatch')
        require(selected.is_relative_to(Path(sys.prefix).resolve()), 'package must belong to selected virtual environment')
        executable = Path(args.opencode).resolve(strict=True)
        require(executable.is_file() and os.access(executable, os.X_OK), 'OpenCode executable unavailable')
        report['environment'] = {'interpreter': sys.executable, 'sdk_package': str(selected),
                                 'sdk_version': args.sdk_version, 'opencode': str(executable)}
        # Existing helper selects the explicit provider resource without emitting it.
        helper_path = Path(__file__).resolve().with_name('verify_agent_control.py')
        helper_spec = importlib.util.spec_from_file_location('_agent_control_native_helper', helper_path)
        helper = importlib.util.module_from_spec(helper_spec)
        helper_spec.loader.exec_module(helper)
        agents, adapter, model, _ = helper.native_environment(str(executable), args.model, args.provider_resources)
        slow_started, consumer_started = threading.Event(), threading.Event()
        calls, calls_lock = [], threading.Lock()
        class GatedAdapter:
            def capabilities(self):
                return adapter.capabilities()
            def execute(self, request, context):
                with calls_lock:
                    calls.append((request.agent, request.invocation_id))
                event, gate = ((slow_started, slow_gate) if request.agent == 'slow' else
                               (consumer_started, consumer_gate) if request.agent == 'consumer' else (None, None))
                if event is not None:
                    event.set()
                    while not gate.wait(.05):
                        if context.cancelled() or time.time() >= request.deadline:
                            raise TimeoutError('adapter gate authority ended')
                return adapter.execute(request, context)
        def recorded():
            with calls_lock:
                return list(calls)
        defaults = {'runtime': {'model': model}, 'budget': {'seconds': 240, 'agent_calls': 8, 'model_turns': 48},
                    'output': {'required': ['answer'], 'declared': {'answer': 'text'}}}
        config = agents.ApplicationSpec({'seed': {},
            'fast': {'inputs': {'seed': {'ref': 'seed.artifacts.answer'}, 'instructions':
                'Use artifact_publish name=answer value=FAST_NATIVE. Use only SDK dispatcher tools. Reply DONE.'}},
            'slow': {'inputs': {'seed': {'ref': 'seed.artifacts.answer'}, 'instructions':
                'Use artifact_publish name=answer value=SLOW_NATIVE. Use only SDK dispatcher tools. Reply DONE.'}},
            'consumer': {'inputs': {'left': {'ref': 'fast.artifacts.answer'}, 'right': {'ref': 'slow.artifacts.answer'},
                'instructions': 'Actually read left and right in this input; concatenate their exact values with a vertical bar. Use artifact_publish name=answer with that concatenation. Use only SDK dispatcher tools. Reply DONE.'}}}, defaults=defaults)
        report['stage'] = 'graph'; save()
        with agents.AgentApp(config, state_dir=output / 'state', adapter=GatedAdapter()) as app:
            try:
                root = app.seed('Use artifact_publish name=answer value=SEED_NATIVE. Use only SDK dispatcher tools. Reply DONE.', request_id='native-dependency-observation')
                run = root.run
                root_row = app.store.get(root.invocation_id)
                require(root_row['deadline'] == root_row['created'] + 240, 'original deadline mismatch')
                require(all(root_row['config']['budget'].get(k) == v for k, v in
                            {'seconds': 240, 'agent_calls': 8, 'model_turns': 48}.items()), 'budget mismatch')
                report['stage'] = 'producer_gate'; save()
                root.wait(120)
                require(slow_started.wait(30), 'slow producer did not enter')
                end = time.monotonic() + min(120, max(0, root_row['deadline'] - time.time()))
                while True:
                    fast = [item for item in run.invocations if item.snapshot['agent'] == 'fast' and item.snapshot['state'] == 'succeeded']
                    if len(fast) == 1:
                        fast = fast[0]; break
                    require(time.monotonic() < end, 'fast producer did not finish')
                    time.sleep(.05)
                fast_history = fast.artifact_history('answer')
                require(fast_history and fast_history[-1]['value'] == 'FAST_NATIVE', 'fast artifact mismatch')
                for _ in range(2):
                    snapshot = fast.snapshot
                    require(snapshot['state'] == 'succeeded' and fast.artifact_history('answer') == fast_history, 'fast fact changed')
                    require(not any(item.snapshot['agent'] == 'consumer' for item in run.invocations), 'consumer admitted before slow completion')
                    require(not any(role == 'consumer' for role, _ in recorded()), 'consumer executed prematurely')
                    report['observations'].append({'stage': 'slow_gated', 'fast_invocation_id': fast.invocation_id,
                                                   'consumer_invocations': 0, 'consumer_entries': 0})
                report['stage'] = 'consumer_gate'; save()
                slow_gate.set()
                require(consumer_started.wait(120), 'consumer gate not reached')
                items = run.invocations
                by_role = {item.snapshot['agent']: item for item in items}
                require(len(items) == 4 and set(by_role) == {'seed', 'fast', 'slow', 'consumer'}, 'unexpected invocation graph')
                consumer = by_role['consumer']; consumer_row = app.store.get(consumer.invocation_id)
                initial = {k: consumer_row[k] for k in ('invocation_id', 'deadline', 'bindings', 'input', 'command')}
                effect = app.runtime.kernel.get_effect('runtime:' + consumer.invocation_id).to_dict()
                identity = {k: effect[k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}
                require(effect['state'] == 'performing' and effect['request'] == {'invocation_id': consumer.invocation_id}, 'consumer effect mismatch')
                histories = {}
                producer_facts = {}
                for role, field, value in (('fast', 'left', 'FAST_NATIVE'), ('slow', 'right', 'SLOW_NATIVE')):
                    producer = by_role[role]; history = producer.artifact_history('answer'); histories[role] = history
                    matches = [b for b in consumer_row['bindings'] if b.get('agent') == role and b.get('member') == 'artifacts.answer' and b.get('path') == [field]]
                    require(history and history[-1]['value'] == value and consumer_row['input'][field] == value and len(matches) == 1, 'consumer artifact binding mismatch')
                    require(matches[0].get('invocation_id') == producer.invocation_id and type(matches[0].get('version')) is int and matches[0]['version'] == history[-1]['version'], 'producer version binding mismatch')
                    producer_facts[role] = {'invocation_id': producer.invocation_id, 'artifact_version': history[-1]['version'], 'binding_path': [field], 'value_matches_expected': True}
                command = consumer_row['command']
                require(isinstance(command, dict) and command.get('execution_id') == identity['execution_id'] and command.get('deadline_at') == consumer_row['deadline'] and command.get('correlation_id') == run.run_id and command.get('payload', {}).get('invocation_id') == consumer.invocation_id, 'consumer command mismatch')
                report['producer_facts'] = producer_facts
                report['consumer_facts'] = {'invocation_id': consumer.invocation_id, 'run_id': run.run_id, 'deadline': consumer_row['deadline'], 'command_execution_id': command['execution_id'], 'bindings': [{'agent': role, 'invocation_id': producer_facts[role]['invocation_id'], 'member': 'artifacts.answer', 'path': producer_facts[role]['binding_path'], 'version': producer_facts[role]['artifact_version']} for role in ('fast', 'slow')], 'effect_identity': identity}
                save()
                for _ in range(2):
                    for role in ('fast', 'slow'):
                        require(by_role[role].snapshot['state'] == 'succeeded' and by_role[role].artifact_history('answer') == histories[role], 'producer fact changed')
                    rows = [app.store.get(item.invocation_id) for item in run.invocations]
                    consumers = [row for row in rows if row['agent'] == 'consumer']
                    now = app.runtime.kernel.get_effect(identity['effect_id']).to_dict()
                    require(len(consumers) == 1 and {k: consumers[0][k] for k in initial} == initial, 'consumer identity or bindings changed')
                    require(now['state'] == 'performing' and {k: now[k] for k in identity} == identity, 'consumer effect changed')
                    require([call for call in recorded() if call[0] == 'consumer'] == [('consumer', consumer.invocation_id)], 'consumer adapter repeated')
                    report['observations'].append({'stage': 'consumer_gated', 'consumer_invocation_id': consumer.invocation_id,
                                                   'effect_identity': identity, 'consumer_entries': 1})
                report['stage'] = 'terminal'; save()
                consumer_gate.set()
                run.wait(150)
                snapshots = [item.snapshot for item in run.invocations]
                require(len(snapshots) == 4 and all(row['state'] == 'succeeded' for row in snapshots), 'graph incomplete')
                require(consumer.artifacts.get('answer') == 'FAST_NATIVE|SLOW_NATIVE', 'consumer answer mismatch')
                require([call for call in recorded() if call[0] == 'consumer'] == [('consumer', consumer.invocation_id)], 'consumer ran twice')
                final = app.runtime.kernel.get_effect(identity['effect_id']).to_dict()
                require(final['state'] == 'committed' and {k: final[k] for k in identity} == identity, 'terminal effect changed')
                usage = run.usage
                require(usage['agent_calls']['allowance'] == 8 and usage['agent_calls']['spent'] == 4 and
                        usage['model_turns']['allowance'] == 48 and 0 < usage['model_turns']['spent'] <= 48, 'usage mismatch')
                report['stage'] = 'native_receipts'; save()
                identity_fields = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
                seen_operations = set()
                receipt_facts = []
                report['native_receipts'] = receipt_facts
                for row in snapshots:
                    invocation_id = row['invocation_id']
                    operations = app.native_ownership.for_invocation(invocation_id)
                    result = row.get('result') or {}
                    runtime_effect = app.runtime.kernel.get_effect('runtime:' + invocation_id).to_dict()
                    effect_ok = (runtime_effect.get('effect_id') == 'runtime:' + invocation_id
                        and runtime_effect.get('state') == 'committed' and runtime_effect.get('name') == 'agent.runtime'
                        and runtime_effect.get('request') == {'invocation_id': invocation_id}
                        and all(runtime_effect.get(k) == result.get(k) and runtime_effect.get(k) is not None
                                for k in ('execution_id', 'attempt', 'fence')))
                    require(bool(operations) and effect_ok, 'native effect identity mismatch')
                    for op in operations:
                        operation_id = op.get('operation_id')
                        expected = {'operation_id': operation_id, **{k: op.get(k) for k in identity_fields}, 'tree_cleanup': 'confirmed'}
                        def safe_identity(source):
                            result = {}
                            for key in ('operation_id', 'invocation_id', 'execution_id', 'lease_id', 'effect_id'):
                                value = source.get(key)
                                result[key] = value if type(value) is str and re.fullmatch(r'[A-Za-z0-9:_-]{1,256}', value) else None
                            for key in ('attempt', 'fence'):
                                value = source.get(key)
                                result[key] = value if type(value) is int and value > 0 else None
                            value = source.get('deadline')
                            result['deadline'] = value if type(value) in (int, float) and math.isfinite(value) else None
                            return result
                        safe_op = safe_identity(op)
                        receipt = op.get('receipt')
                        safe_receipt = safe_identity(receipt) if type(receipt) is dict else None
                        valid = (all(value is not None for value in safe_op.values()) and safe_receipt == safe_op
                            and type(operation_id) is str and bool(operation_id) and operation_id not in seen_operations
                            and op.get('state') == 'cleaned' and op.get('receipt') == expected
                            and op.get('invocation_id') == invocation_id and op.get('deadline') == row['deadline']
                            and all(op.get(k) is not None and op.get(k) == runtime_effect.get(k)
                                    for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')))
                        # Only SDK-defined identity fields are retained, never the guard capability.
                        receipt_facts.append({'invocation_id': invocation_id,
                            'operation_identity': safe_op,
                            'receipt_identity': safe_receipt,
                            'receipt_tree_cleanup': receipt.get('tree_cleanup') if type(receipt) is dict and receipt.get('tree_cleanup') == 'confirmed' else None,
                            'runtime_effect_identity': {k: runtime_effect.get(k) for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')},
                            'receipt_exact_match': op.get('receipt') == expected,
                            'operation_and_effect_match': bool(valid)})
                        save()
                        require(valid, 'native cleanup identity or receipt mismatch')
                        seen_operations.add(operation_id)
                report['terminal'] = {'consumer_invocation_id': consumer.invocation_id, 'effect_identity': identity,
                                      'answer_matches': True, 'agent_calls': 4,
                                      'model_turns': usage['model_turns']['spent'], 'sdk_cleanup_receipts_match': True}
                report['stage'] = 'closing'; save()
            finally:
                slow_gate.set(); consumer_gate.set()
            entering_exit = True
        entering_exit = False
        report['status'] = 'supplement_passed'
        report['stage'] = 'closed'
    except BaseException as exc:
        failure = exc
        report['failed_stage'] = report['stage']
        report['stage'] = 'failed'
        safe_types = {VerificationError: 'VerificationError', TimeoutError: 'TimeoutError', ValueError: 'ValueError', KeyError: 'KeyError', OSError: 'OSError', FileNotFoundError: 'FileNotFoundError', PermissionError: 'PermissionError', KeyboardInterrupt: 'KeyboardInterrupt', SystemExit: 'SystemExit'}
        if sdk_application is not None:
            safe_types[sdk_application.AgentExecutionError] = 'AgentExecutionError'
            safe_types[sdk_application.UnsupportedAgentConfiguration] = 'UnsupportedAgentConfiguration'
            safe_types[sdk_application._ForegroundOwnershipError] = 'ForegroundOwnershipError'
        def error_type(error):
            return safe_types.get(type(error), 'other_exception' if isinstance(error, Exception) else 'other_base_exception')
        report['error_type'] = error_type(exc)
        # AgentApp supplies an exact typed cause holding both errors. Preserve
        # the original exception graph and record only allowlisted categories.
        cause = BaseException.__cause__.__get__(exc)
        if (sdk_application is not None and type(cause) is sdk_application._ContextCloseError
                and (cause.body_error is exc or cause.close_error is exc)):
            report['cleanup_unconfirmed'] = True
            report['cleanup_error_type'] = error_type(cause.close_error)
            report['body_error_type'] = error_type(cause.body_error)
        elif entering_exit:
            report['cleanup_unconfirmed'] = True
            report['cleanup_boundary_error_type'] = error_type(exc)
            report['cleanup_boundary_attribution'] = 'uncertain: interruption may occur at the context exit boundary'
        if isinstance(exc, VerificationError):
            report['assertion_code'] = exc.code
    try:
        save()
    except BaseException as report_error:
        if failure is None or (isinstance(failure, Exception) and not isinstance(report_error, Exception)):
            raise
    if failure is not None:
        if not isinstance(failure, Exception):
            raise failure.with_traceback(failure.__traceback__)
        return 1
    return 0

if __name__ == '__main__':
    raise SystemExit(main())
