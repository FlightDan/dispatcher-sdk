#!/usr/bin/env python3
"""Native G04 pre-ack fault and real host redelivery verification.

A test hook rejects one acknowledgement before it is written; the installed
host must replay its own receipt after its real lease expires. The same-ID
conflict probe is a separate storage-primitive negative. No process crash or
lost committed acknowledgement response is simulated. Output is private.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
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


ASSERTION_CODES = {'conflict probe must be read only', 'consumer command mismatch', 'native effect identity mismatch', 'budget mismatch', 'producer version binding mismatch', 'consumer effect changed', 'consumer artifact binding mismatch', 'source checkout package rejected', 'usage mismatch', 'consumer executed prematurely', 'native cleanup identity or receipt mismatch', 'isolated virtual environment required', 'producer fact changed', 'consumer adapter repeated', 'SDK module outside selected package', 'output must be new with existing parent', 'fast fact changed', 'fast producer did not finish', 'fast artifact mismatch', 'original deadline mismatch', 'consumer identity or bindings changed', 'consumer ran twice', 'package must belong to selected virtual environment', 'unexpected invocation graph', 'terminal effect changed', 'OpenCode executable unavailable', 'consumer gate not reached', 'slow producer did not enter', 'consumer admitted before slow completion', 'selected SDK version mismatch', 'selected SDK package mismatch', 'consumer effect mismatch', 'consumer answer mismatch', 'graph incomplete', 'fast delivery not acknowledged', 'pre-ack fault not observed', 'pre-ack receipt invalid', 'redelivery not acknowledged', 'redelivery mismatch', 'conflicting event accepted', 'conflict changed durable facts', 'installed delivery module mismatch'}


class VerificationError(RuntimeError):
    def __init__(self, code):
        self.code = code if code in ASSERTION_CODES else "unclassified assertion"
        super().__init__(self.code)


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def thread_frames():
    """Frame metadata only; never retain locals or credential-bearing text."""
    threads = []
    for ident, frame in sys._current_frames().items():
        stack = []
        while frame is not None:
            stack.append({'file': Path(frame.f_code.co_filename).name,
                          'function': frame.f_code.co_name, 'line': frame.f_lineno})
            frame = frame.f_back
        threads.append({'thread_id': ident, 'stack': stack})
    return threads


@contextmanager
def observe_handler_entry_failure(output):
    """Retain contemporaneous failure evidence without changing SDK authority."""
    from dispatcher_sdk.execution_kernel.context import HandlerContext
    from dispatcher_sdk.agents.application import _failure_locations
    original = HandlerContext._enter_handler
    failed = threading.Event()
    def observed(context, *args, **kwargs):
        try:
            return original(context, *args, **kwargs)
        except BaseException as exc:
            try:
                evidence = {'monotonic': time.monotonic(),
                            'failure_locations': _failure_locations(exc),
                            'threads': thread_frames()}
                (output / ('handler-entry-failure-' + str(threading.get_ident()) + '.json')).write_text(
                    json.dumps(evidence, indent=2), encoding='utf-8')
            except Exception:
                pass
            failed.set()
            raise
    HandlerContext._enter_handler = observed
    try:
        yield failed
    finally:
        HandlerContext._enter_handler = original


@contextmanager
def observe_completion_failure(runtime, output):
    """Observe final owned-decision failures without granting retry authority."""
    from dispatcher_sdk.agents.application import _failure_locations
    original = runtime._complete_live_owned_candidate
    def observed(*args, **kwargs):
        try:
            return original(*args, **kwargs)
        except Exception as exc:
            try:
                # SDK locations only; no provider text or capability values.
                (output / ('completion-failure-' + str(threading.get_ident()) + '.json')).write_text(
                    json.dumps({'failure_locations': _failure_locations(exc)}), encoding='utf-8')
            except Exception:
                pass
            raise
    runtime._complete_live_owned_candidate = observed
    try:
        yield
    finally:
        runtime._complete_live_owned_candidate = original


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
              'scope': 'installed host pre-ack fault and actual lease redelivery; conflict is a separate primitive probe; not crash recovery or full G04 acceptance',
              'limitations': ['Adapter gates and a test-injected pre-ack exception affect timing; no process crash or lost committed acknowledgement response is simulated.',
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
    attempts = []
    consumptions = []
    delivery_module = None
    original_ack = None
    original_consume = None
    host_module = None
    try:
        require(sys.flags.isolated and sys.prefix != sys.base_prefix, 'isolated virtual environment required')
        selected = Path(args.sdk_package_dir).resolve(strict=True)
        checkout = Path(__file__).resolve().parents[1]
        require(not selected.is_relative_to(checkout), 'source checkout package rejected')
        import dispatcher_sdk
        import dispatcher_sdk.agents as agents
        from dispatcher_sdk.agents import application, opencode, dependency_delivery as delivery, dependency_producer as producer, dependency_host
        from dispatcher_sdk.agents.store import AgentConflictError
        sdk_application = application
        require(Path(dispatcher_sdk.__file__).resolve().parent == selected, 'selected SDK package mismatch')
        require(all(selected in Path(module.__file__).resolve().parents for module in (agents, application, opencode, delivery, producer, dependency_host)),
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
        # This hook changes no durable data. It raises once before the real
        # ack call for the consumer-creating receipt. All other calls pass.
        original_ack = delivery.acknowledge_delivery
        delivery_module = delivery
        fault_lock = threading.Lock()
        fault_seen = threading.Event()
        original_consume = dependency_host.consume_target
        host_module = dependency_host
        def observe_consume(app, event_id, scope, owner, token, *, epoch):
            result = original_consume(app, event_id, scope, owner, token, epoch=epoch)
            try:
                parts = json.loads(scope)
            except (TypeError, ValueError):
                parts = []
            if len(parts) == 3 and parts[2] == 'consumer' and result['outcome']['node']:
                with fault_lock:
                    consumptions.append({'event_id': event_id, 'scope': scope, 'epoch': epoch,
                        'generation': token.generation, 'lease_id': token.lease_id,
                        'first_consumption': result['first_consumption'], 'outcome': result['outcome']})
            return result
        dependency_host.consume_target = observe_consume
        class InjectedPreAckFailure(RuntimeError):
            pass
        def ack_with_one_fault(db, event_id, scope, owner, token, *, expected_epoch):
            try:
                parts = json.loads(scope)
            except (TypeError, ValueError):
                parts = []
            if len(parts) == 3 and parts[2] == 'consumer':
                receipt = delivery.inspect_receipt(db, event_id, scope)
                if receipt and receipt['consumed'] and (receipt['outcome'] or {}).get('node'):
                    entry = {'event_id': event_id, 'scope': scope, 'owner': owner,
                             'epoch': expected_epoch, 'generation': token.generation,
                             'lease_id': token.lease_id, 'observed_monotonic': time.monotonic(),
                             'receipt': receipt}
                    with fault_lock:
                        attempts.append(entry)
                        first = len(attempts) == 1
                    if first:
                        fault_seen.set()
                        raise InjectedPreAckFailure('controlled pre-ack failure')
            return original_ack(db, event_id, scope, owner, token, expected_epoch=expected_epoch)
        delivery.acknowledge_delivery = ack_with_one_fault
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
        with observe_handler_entry_failure(output) as handler_entry_failed, \
                agents.AgentApp(config, state_dir=output / 'state', adapter=GatedAdapter()) as app, \
                observe_completion_failure(app.runtime, output):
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
                    if handler_entry_failed.is_set():
                        # The producer cannot reach this scenario after a
                        # confirmed entry failure. Preserve that earlier cause
                        # instead of idling until the observation window ends.
                        report['stage'] = 'handler_entry_failed'
                        save()
                        raise RuntimeError('handler entry failed before producer completion')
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
                # Ensure fast's real consumer-scoped delivery has completed
                # while slow is gated, so slow's receipt creates the node.
                fast_event = producer.event_id_for(fast.invocation_id)
                consumer_scope = producer.target_scope(run.run_id, 'consumer')
                while True:
                    with app.store.transaction() as db:
                        fast_receipt = delivery.inspect_receipt(db, fast_event, consumer_scope)
                    if fast_receipt and fast_receipt['acknowledged']:
                        break
                    require(time.time() < root_row['deadline'], 'fast delivery not acknowledged')
                    time.sleep(.05)
                report['fast_delivery'] = {'event_id': fast_event, 'scope': consumer_scope,
                                           'receipt': fast_receipt}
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
                    producer_invocation = by_role[role]; history = producer_invocation.artifact_history('answer'); histories[role] = history
                    matches = [b for b in consumer_row['bindings'] if b.get('agent') == role and b.get('member') == 'artifacts.answer' and b.get('path') == [field]]
                    require(history and history[-1]['value'] == value and consumer_row['input'][field] == value and len(matches) == 1, 'consumer artifact binding mismatch')
                    require(matches[0].get('invocation_id') == producer_invocation.invocation_id and type(matches[0].get('version')) is int and matches[0]['version'] == history[-1]['version'], 'producer version binding mismatch')
                    with app.store.transaction() as db:
                        fact_row = db.execute('SELECT content FROM agent_dependency_events WHERE event_id=?',
                                              (producer.event_id_for(producer_invocation.invocation_id),)).fetchone()
                    require(fact_row is not None, 'producer fact changed')
                    fact = json.loads(fact_row[0])
                    require(fact['invocation_id'] == producer_invocation.invocation_id and fact['agent'] == role
                            and fact['run_id'] == run.run_id and fact['state'] == 'succeeded'
                            and fact['artifacts']['answer'] == {'version': history[-1]['version'], 'value': value},
                            'producer fact changed')
                    producer_facts[role] = {'invocation_id': producer_invocation.invocation_id, 'artifact_version': history[-1]['version'], 'binding_path': [field], 'value_matches_expected': True}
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
                report['stage'] = 'redelivery'; save()
                require(fault_seen.wait(max(0, min(15, root_row['deadline'] - time.time()))),
                        'pre-ack fault not observed')
                with fault_lock:
                    first = dict(attempts[0])
                expected_event = producer.event_id_for(by_role['slow'].invocation_id)
                require(first['event_id'] == expected_event and first['scope'] == consumer_scope
                        and first['receipt']['consumed'] and not first['receipt']['acknowledged']
                        and first['receipt']['outcome']['node']['invocation_id'] == consumer.invocation_id,
                        'pre-ack receipt invalid')
                # A new BEGIN IMMEDIATE waits for the failing ack transaction
                # to release its writer lock before inspecting durable state.
                with app.store.transaction() as db:
                    after_failure = delivery.inspect_receipt(db, expected_event, consumer_scope)
                    event_before = tuple(db.execute(
                        'SELECT content, targets FROM agent_dependency_events WHERE event_id=?',
                        (expected_event,)).fetchone())
                    receipts_before = [tuple(row) for row in db.execute(
                        'SELECT * FROM agent_dependency_receipts WHERE event_id=? ORDER BY scope',
                        (expected_event,))]
                require(after_failure == first['receipt'], 'pre-ack receipt invalid')
                report['pre_ack_fault'] = {'event_id': expected_event, 'scope': consumer_scope,
                    'injected_count': 1, 'attempt': first, 'after_ack_transaction_release': after_failure,
                    'timing_note': 'pre-ack observation is not an independent claim timestamp',
                    'failure_type': 'InjectedPreAckFailure'}
                report['stage'] = 'primitive_conflict'; save()
                changed = json.loads(event_before[0])
                changed['verification_conflict'] = 'changed'
                rejected = False
                try:
                    # SQLite query_only prevents this diagnostic from inserting
                    # even if the expected event unexpectedly disappears.
                    with app.store.transaction(_read_only=True) as db:
                        require(db.execute('PRAGMA query_only').fetchone()[0] == 1,
                                'conflict probe must be read only')
                        delivery.put_event(db, expected_event, changed)
                except AgentConflictError:
                    rejected = True
                require(rejected, 'conflicting event accepted')
                with app.store.transaction() as db:
                    event_after = tuple(db.execute(
                        'SELECT content, targets FROM agent_dependency_events WHERE event_id=?',
                        (expected_event,)).fetchone())
                    receipts_after = [tuple(row) for row in db.execute(
                        'SELECT * FROM agent_dependency_receipts WHERE event_id=? ORDER BY scope',
                        (expected_event,))]
                require(event_after == event_before and receipts_after == receipts_before,
                        'conflict changed durable facts')
                report['primitive_conflict'] = {'event_id': expected_event,
                    'same_id_changed_content_rejected': True, 'transaction_rolled_back': True,
                    'event_and_receipts_unchanged': True, 'scope': 'primitive-level negative'}
                report['stage'] = 'await_host_redelivery'; save()
                # No manual pump or simulated clock: host progress reclaims the
                # same consumed receipt after its actual monotonic lease.
                while True:
                    with app.store.transaction() as db:
                        replayed = delivery.inspect_receipt(db, expected_event, consumer_scope)
                    if replayed and replayed['acknowledged']:
                        break
                    require(time.time() < root_row['deadline'], 'redelivery not acknowledged')
                    time.sleep(.05)
                with fault_lock:
                    observed = list(attempts)
                    observed_consumptions = list(consumptions)
                require(len(observed) == 2 and len(observed_consumptions) == 2,
                        'redelivery mismatch')
                require(observed_consumptions[0]['first_consumption'] is True
                        and observed_consumptions[1]['first_consumption'] is False
                        and all(item['event_id'] == expected_event and item['scope'] == consumer_scope
                                for item in observed_consumptions)
                        and observed_consumptions[0]['outcome'] == observed_consumptions[1]['outcome']
                        and all(all(consumed[key] == attempt[key] for key in
                                ('event_id', 'scope', 'epoch', 'generation', 'lease_id'))
                                and consumed['outcome'] == attempt['receipt']['outcome']
                                and attempt['receipt']['generation'] == attempt['generation']
                                and attempt['receipt']['lease_id'] == attempt['lease_id']
                                and attempt['receipt']['owner'] == attempt['owner']
                                for consumed, attempt in zip(observed_consumptions, observed)),
                        'redelivery mismatch')
                second = observed[1]
                require(second['event_id'] == first['event_id'] and second['scope'] == first['scope']
                        and second['epoch'] == first['epoch']
                        and second['generation'] > first['generation']
                        and second['lease_id'] != first['lease_id']
                        and second['observed_monotonic'] >= first['receipt']['lease_until']
                        and second['receipt']['consumed'] and not second['receipt']['acknowledged']
                        and second['receipt']['outcome'] == first['receipt']['outcome']
                        and replayed['outcome'] == first['receipt']['outcome']
                        and replayed['ack_generation'] == second['generation']
                        and replayed['ack_lease_id'] == second['lease_id']
                        and replayed['ack_epoch'] == second['epoch']
                        and replayed['ack_owner'] == second['owner']
                        and replayed['generation'] == second['generation'], 'redelivery mismatch')
                current = app.store.get(consumer.invocation_id)
                now_effect = app.runtime.kernel.get_effect(identity['effect_id']).to_dict()
                require({k: current[k] for k in initial} == initial
                        and now_effect['state'] == 'performing'
                        and {k: now_effect[k] for k in identity} == identity
                        and [call for call in recorded() if call[0] == 'consumer'] ==
                            [('consumer', consumer.invocation_id)], 'consumer identity or bindings changed')
                report['host_redelivery'] = {'first_attempt': first, 'second_attempt': second,
                    'consumptions': observed_consumptions,
                    'acknowledged_receipt': replayed, 'same_outcome': True,
                    'consumer_effect_identity': identity, 'consumer_entries': 1,
                    'real_lease_elapsed': True}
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
                if sys.exc_info()[0] is not None:
                    # Capture blocked workers before releasing gates or closing
                    # the host destroys the original scheduling evidence.
                    # Frame metadata only: no locals, prompts or credentials.
                    try:
                        (output / 'pre-close-threads.json').write_text(
                            json.dumps({'stage': report['stage'], 'threads': thread_frames()}, indent=2),
                            encoding='utf-8')
                    except Exception as diagnostic_error:
                        report['thread_diagnostic_error_type'] = type(diagnostic_error).__name__
                slow_gate.set(); consumer_gate.set()
            entering_exit = True
        entering_exit = False
        report['status'] = 'controlled_redelivery_passed'
        report['stage'] = 'closed'
    except BaseException as exc:
        failure = exc
        report['failed_stage'] = report['stage']
        report['observed_attempts_at_failure'] = list(attempts)
        report['observed_consumptions_at_failure'] = list(consumptions)
        report['stage'] = 'failed'
        safe_types = {VerificationError: 'VerificationError', TimeoutError: 'TimeoutError', ValueError: 'ValueError', KeyError: 'KeyError', OSError: 'OSError', FileNotFoundError: 'FileNotFoundError', PermissionError: 'PermissionError', KeyboardInterrupt: 'KeyboardInterrupt', SystemExit: 'SystemExit'}
        if sdk_application is not None:
            safe_types[sdk_application.AgentExecutionError] = 'AgentExecutionError'
            safe_types[sdk_application.UnsupportedAgentConfiguration] = 'UnsupportedAgentConfiguration'
            safe_types[sdk_application._ForegroundOwnershipError] = 'ForegroundOwnershipError'
        def error_type(error):
            return safe_types.get(type(error), 'other_exception' if isinstance(error, Exception) else 'other_base_exception')
        report['error_type'] = error_type(exc)
        # Retain actionable structure without writing provider or prompt text.
        chain = []
        seen_errors = set()
        current_error = exc
        while current_error is not None and id(current_error) not in seen_errors:
            seen_errors.add(id(current_error))
            frames = []
            tb = current_error.__traceback__
            while tb is not None:
                frames.append({'file': Path(tb.tb_frame.f_code.co_filename).name,
                               'function': tb.tb_frame.f_code.co_name, 'line': tb.tb_lineno})
                tb = tb.tb_next
            chain.append({'type': type(current_error).__name__,
                          'module': type(current_error).__module__, 'frames': frames})
            current_error = current_error.__cause__ or current_error.__context__
        report['error_chain'] = chain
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
    if host_module is not None and original_consume is not None:
        host_module.consume_target = original_consume
    if delivery_module is not None and original_ack is not None:
        delivery_module.acknowledge_delivery = original_ack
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
