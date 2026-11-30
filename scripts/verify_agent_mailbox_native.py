#!/usr/bin/env python3
"""Installed-wheel, guarded native service mailbox acceptance.

Placement gates hold host claim dispatch or the point after outbound request write;
they do not fabricate SDK results, provider responses, or cleanup receipts.
Run only after review, with an isolated candidate interpreter and fresh output.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
import platform
import sys
import threading
import time


def save(path, data):
    path = Path(path)
    tmp = path.with_name(path.name + '.tmp-' + str(os.getpid()))
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        json.dump(data, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


def environment(args):
    if not sys.flags.isolated:
        raise RuntimeError('isolated interpreter required')
    spec = importlib.util.spec_from_file_location('agent_native_environment',
        Path(__file__).resolve().with_name('verify_agent_control.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(args.opencode, args.model, args.provider_resources)


def until(fn, deadline):
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.1)
    return None


def snapshot(app, invocation):
    row = app.store.get(invocation.invocation_id)
    result = {'invocation_id': row['invocation_id'], 'request_id': row['request_id'],
        'run_id': row['run_id'], 'state': row['state'], 'deadline': row['deadline'],
        'created': row['created'], 'frozen_budget': row['config']['budget'],
        'cancel_requested': bool(row['cancel_requested']), 'service': row.get('service'),
        'command_execution_id': None if row['command'] is None else row['command']['execution_id'],
        'native_operations': app.native_ownership.for_invocation(row['invocation_id']),
        'usage': {name: invocation.run.usage[name] for name in ('agent_calls', 'model_turns')}}
    try:
        effect = app.runtime.kernel.get_effect('runtime:' + row['invocation_id'])
        result['effect'] = {k: getattr(effect, k) for k in
            ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'state', 'name', 'request', 'recovery_id',
             'recovery_decision', 'resolved_at', 'indeterminate_at', 'prepared_at', 'committed_at', 'claim_id', 'revision')}
    except KeyError:
        result['effect'] = None
    if result['command_execution_id'] is not None:
        try:
            exe = app.runtime.kernel.get(result['command_execution_id'])
            result['execution'] = {k: getattr(exe, k) for k in ('execution_id', 'state', 'attempt', 'fence')}
        except KeyError:
            result['execution'] = None
    else:
        result['execution'] = None
    try:
        app.runtime.kernel.get('agent:' + row['invocation_id'])
        result['stable_execution_present'] = True
    except KeyError:
        result['stable_execution_present'] = False
    finish_id = 'finish:' + row['root_invocation_id']
    receipt = app.orchestrator.get_command_receipt(row['run_id'], finish_id)
    result['finish_receipt'] = None if receipt is None else {
        'command_id': finish_id, **{key: receipt[key] for key in ('run_id', 'state', 'revision', 'generation')}}
    return result


def cleanup_exact(s):
    ops, effect = s['native_operations'], s['effect']
    if len(ops) != 1 or effect is None or s['execution'] is None:
        return False
    op, exe = ops[0], s['execution']
    receipt = op.get('receipt') or {}
    identity = {'invocation_id': s['invocation_id'], 'deadline': s['deadline'],
                **{k: effect[k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')}}
    return (all(exe[k] == effect[k] for k in ('execution_id', 'attempt', 'fence'))
        and op.get('state') == 'cleaned' and receipt.get('tree_cleanup') == 'confirmed'
        and receipt.get('operation_id') == op.get('operation_id')
        and all(op.get(k) == value and receipt.get(k) == value for k, value in identity.items()))


def ordinary_success(s, *, require_finish=True):
    return (cleanup_exact(s) and s['state'] == 'succeeded' and s['effect']['state'] == 'committed'
            and s['effect']['name'] == 'agent.runtime'
            and s['effect']['request'] == {'invocation_id': s['invocation_id']}
            and s['execution']['state'] == 'succeeded' and s['usage']['agent_calls']['spent'] == 1
            and s['usage']['model_turns']['spent'] > 0
            and all(s['effect'][key] is None for key in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
            and (not require_finish or bool(s['finish_receipt'] and s['finish_receipt']['state'] == 'succeeded'
                 and s['finish_receipt']['run_id'] == s['run_id']
                 and s['finish_receipt']['command_id'] == 'finish:' + s['invocation_id'])))


def usage_preserves_budget(before, after):
    """An in-flight request may charge more work without gaining authority."""
    if before.keys() != after.keys():
        return False
    counters = {'spent', 'reserved', 'unknown_count', 'available'}
    for unit, original in before.items():
        current = after[unit]
        if ({key: value for key, value in original.items() if key not in counters}
                != {key: value for key, value in current.items() if key not in counters}):
            return False
        if not (0 <= original['spent'] <= current['spent'] <= current['allowance']
                and current['reserved'] == current['unknown_count'] == 0
                and current['available'] == current['allowance'] - current['spent']):
            return False
    return True


def wait_run(invocation, end):
    try:
        value = invocation.run.wait(max(.01, end - time.time()))
        return {'state': 'returned', 'output': value if value in
                ('OWNER', 'SECOND-ALPHA', 'THIRD-ALPHA', 'OTHER', 'FRESH', 'REPLACEMENT') else 'unexpected'}
    except Exception as exc:
        return {'state': 'exception', 'error_type': type(exc).__name__}


def case(args, output, policy, kind):
    agents, native, model, env = environment(args)
    import dispatcher_sdk.agents.opencode as oc
    real_proxy = oc.MeteredProxy
    release = threading.Event()
    sent = threading.Event()
    other_sent = threading.Event()
    owner_claimed = threading.Event()
    owner_gate = threading.Event()
    lock = threading.Lock()
    events, calls = {}, []
    predecessors = {}
    checks = {}
    facts = {'environment': env, 'policy': policy, 'kind': kind, 'checks': checks,
             'initial': {},
             'gate_scope': ('host claim return only' if kind == 'prelaunch' else
                            'after outbound HTTP request write returns, before getresponse; provider execution is unknown')}
    end = time.time() + args.timeout
    class ObservedProxy(real_proxy):
        def wait_io(self, function, *, connection=None):
            value = super().wait_io(function, connection=connection)
            code = getattr(function, '__code__', None)
            if code is not None and 'request' in code.co_names:
                row = self.context.row
                with lock:
                    calls.append({'request_id': row['request_id'], 'at': time.monotonic()})
                if row['request_id'] == 'owner' and not sent.is_set():
                    sent.set()
                    release.wait(max(.01, min(end, row['deadline']) - time.time()))
                elif row['request_id'] == 'other':
                    other_sent.set()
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
            prior = None
            predecessor = predecessors.get(context.row['request_id'])
            if predecessor is not None:
                prior = snapshot(app, predecessor)
            with lock:
                events[request.invocation_id] = {'entered': time.monotonic(), 'session_on_entry': request.session_id,
                    'workspace': str(request.workspace), 'prior_owner_at_entry': prior}
            try:
                return native.execute(request, context)
            finally:
                with lock:
                    events[request.invocation_id]['returned'] = time.monotonic()
    spec = agents.ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
        'mailbox': {'policy': policy, 'capacity': 2 if kind == 'fifo' else 1},
        'files': {'read': ['session.txt'], 'write': ['session.txt']}}},
        defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                  'budget': {'seconds': args.budget, 'agent_calls': 8, 'model_turns': 16}})
    app = None
    items = []
    attempted = False
    oc.MeteredProxy = ObservedProxy
    try:
        app = agents.AgentApp(spec, state_dir=output / (kind + '-state'), adapter=ObservedAdapter())
        if kind == 'prelaunch':
            original_claim = app.services.claim
            def gate_claim(row):
                claimed = original_claim(row)
                if claimed and row['request_id'] == 'owner' and not owner_gate.is_set():
                    owner_claimed.set()
                    return False
                return claimed
            app.services.claim = gate_claim
        owner = app.worker('Use file_write to set session.txt to ALPHA, then reply exactly OWNER.',
                           request_id='owner', session_key='A')
        facts['initial']['owner'] = snapshot(app, owner)
        predecessors['next'] = owner
        items.append(owner)
        attempted = True
        gate = owner_claimed if kind == 'prelaunch' else sent
        if not gate.wait(max(.01, end - time.time())):
            facts['limitation'] = 'required owner placement window not observed'
            facts['owner_last'] = snapshot(app, owner)
            return 'not_run', facts
        facts['owner_at_gate'] = snapshot(app, owner)
        before = facts['owner_at_gate']
        checks['owner_active'] = (before['service']['owner'] == owner.invocation_id and
                                  before['service']['state'] == 'active')
        if kind == 'prelaunch':
            checks['prelaunch_empty'] = (before['command_execution_id'] is None and before['effect'] is None
                                         and before['native_operations'] == [] and not before['stable_execution_present']
                                         and all(before['usage'][k]['spent'] == 0 for k in ('agent_calls', 'model_turns')))
        else:
            checks['upstream_send_under_performing_effect'] = bool(before['effect'] and
                before['effect']['state'] == 'performing' and before['execution'] and
                all(before['effect'][key] == before['execution'][key]
                    for key in ('execution_id', 'attempt', 'fence')))
        if kind == 'reject':
            try:
                app.worker('rejected', request_id='rejected', session_key='A')
                checks['reject_busy'] = False
            except agents.ServiceError as exc:
                facts['reject_failure'] = {'type': type(exc).__name__, 'message': str(exc)}
                checks['reject_busy'] = (str(exc) == 'service session is busy'
                    and app.store.by_request('rejected') is None)
        elif kind == 'fifo':
            with ThreadPoolExecutor(max_workers=2) as pool:
                def submit_observed(*args, **kwargs):
                    item = app.worker(*args, **kwargs)
                    initial = snapshot(app, item)
                    with lock:
                        facts['initial'][kwargs['request_id']] = initial
                    return item
                first_future = pool.submit(submit_observed, 'Use file_read to read session.txt and reply exactly SECOND- followed by its contents.',
                                           request_id='next', session_key='A')
                other_future = pool.submit(submit_observed, 'Use file_write to set session.txt to BETA, then reply exactly OTHER.',
                                           request_id='other', session_key='B')
                next_item = first_future.result(timeout=max(.01, end - time.time()))
                other = other_future.result(timeout=max(.01, end - time.time()))
            predecessors['next2'] = next_item
            next2 = app.worker('Use file_read to read session.txt and reply exactly THIRD- followed by its contents.',
                               request_id='next2', session_key='A')
            facts['initial']['next2'] = snapshot(app, next2)
            items.extend([next_item, next2, other])
            facts['queued_before'] = snapshot(app, next_item)
            facts['queued_second_before'] = snapshot(app, next2)
            try:
                app.worker('overflow', request_id='overflow', session_key='A')
                checks['queue_full'] = False
            except agents.ServiceError as exc:
                facts['overflow_failure'] = {'type': type(exc).__name__, 'message': str(exc)}
                checks['queue_full'] = (str(exc) == 'service mailbox is full'
                    and app.store.by_request('overflow') is None)
            checks['other_actual_send_while_first_held'] = other_sent.wait(max(.01, end - time.time()))
            release.set()
        elif kind == 'replace':
            old = app.worker('Reply OLD.', request_id='old', session_key='A')
            items.append(old)
            facts['old_before'] = snapshot(app, old)
            facts['initial']['old'] = facts['old_before']
            replacement = app.worker('Reply exactly FRESH.', request_id='replacement', session_key='A')
            items.append(replacement)
            facts['old_after'] = snapshot(app, old)
            facts['replacement_before'] = snapshot(app, replacement)
            facts['initial']['replacement'] = facts['replacement_before']
            checks['replace_pending'] = (facts['old_before']['service']['state'] == 'queued' and
                facts['old_after']['state'] == 'cancelled' and facts['old_after']['command_execution_id'] is None and
                facts['old_after']['effect'] is None and facts['replacement_before']['service']['state'] == 'queued')
            release.set()
        else:
            if kind == 'prelaunch':
                predecessors['replacement'] = owner
            replacement = app.worker('Reply exactly REPLACEMENT.', request_id='replacement', session_key='A')
            items.append(replacement)
            facts['replacement_before'] = snapshot(app, replacement)
            facts['initial']['replacement'] = facts['replacement_before']
            facts['owner_cancel_requested'] = snapshot(app, owner)
            checks['cancel_requested'] = facts['owner_cancel_requested']['cancel_requested']
            checks['replacement_initially_queued'] = facts['replacement_before']['service']['state'] == 'queued'
            checks['replacement_initially_undispatched'] = (facts['replacement_before']['command_execution_id'] is None
                and facts['replacement_before']['effect'] is None and not facts['replacement_before']['native_operations']
                and not facts['replacement_before']['stable_execution_present']
                and all(facts['replacement_before']['usage'][k]['spent'] == 0 for k in ('agent_calls', 'model_turns')))
            if kind == 'prelaunch':
                owner_gate.set()
            else:
                # Retain the response gate until the real SDK records the
                # uncertain effect, so its response cannot race that boundary.
                def indeterminate():
                    try:
                        return app.runtime.kernel.get_effect('runtime:' + owner.invocation_id).state == 'indeterminate'
                    except KeyError:
                        return False
                if not until(indeterminate, min(end, before['deadline'])):
                    facts['limitation'] = 'SDK indeterminate effect was not observed while response was held'
                    facts['owner_final'] = snapshot(app, owner)
                    return 'not_run', facts
                release.set()
        if kind == 'reject':
            release.set()
        facts['waits'] = {}
        if kind == 'unknown':
            # Poll exact receipt and quarantine, never wait for the queued successor to execute.
            def settled_unknown():
                current, pending = snapshot(app, owner), snapshot(app, replacement)
                if cleanup_exact(current) and current['state'] == 'recovery_required' and pending['service']['quarantined']:
                    return current, pending
                return None
            observed = until(settled_unknown, min(end, before['deadline']))
            if observed is None:
                facts['limitation'] = 'exact cleanup and quarantined unknown were not both observed'
                facts['owner_final'] = snapshot(app, owner)
                facts['replacement_final'] = snapshot(app, replacement)
                return 'not_run', facts
            facts['owner_final'], facts['replacement_final'] = observed
            after = facts['replacement_final']
            original = facts['owner_final']
            checks['frozen_budgets_and_deadlines'] = all(
                value['deadline'] == facts['initial'][key]['deadline']
                and value['frozen_budget'] == facts['initial'][key]['frozen_budget']
                for key, value in (('owner', original), ('replacement', after)))
            checks['unknown_and_cleaned'] = (cleanup_exact(original) and original['effect']['state'] == 'indeterminate'
                and all(original['effect'][k] is None for k in ('recovery_id', 'recovery_decision', 'resolved_at')))
            checks['original_identity_unchanged'] = (original['run_id'] == before['run_id'] and
                original['deadline'] == before['deadline'] and original['frozen_budget'] == before['frozen_budget'] and
                original['command_execution_id'] == before['command_execution_id'] and
                all(original['execution'][k] == before['execution'][k] for k in ('execution_id', 'attempt', 'fence')) and
                all(original['effect'][k] == before['effect'][k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')) and
                usage_preserves_budget(before['usage'], original['usage'])
                and original['usage']['agent_calls']['spent'] == before['usage']['agent_calls']['spent'])
            def successor_unchanged(value):
                return (value['service']['state'] == 'queued' and value['service']['quarantined']
                    and value['service']['owner'] == owner.invocation_id and not value['stable_execution_present']
                    and value['command_execution_id'] is None and value['effect'] is None and not value['native_operations']
                    and value['deadline'] == facts['replacement_before']['deadline']
                    and value['frozen_budget'] == facts['replacement_before']['frozen_budget']
                    and value['usage'] == facts['replacement_before']['usage'])
            checks['successor_never_dispatched'] = successor_unchanged(after)
            interval_end = time.time() + 3
            if interval_end >= min(end, before['deadline'], after['deadline']):
                facts['limitation'] = 'insufficient original deadline for post-cleanup observation'
                return 'not_run', facts
            stable = True
            while time.time() < interval_end:
                stable = successor_unchanged(snapshot(app, replacement)) and stable
                time.sleep(.1)
            facts['replacement_after_observation'] = snapshot(app, replacement)
            checks['no_later_dispatch_three_seconds'] = stable and successor_unchanged(facts['replacement_after_observation'])
        else:
            for item in items:
                facts['waits'][item.snapshot['request_id']] = wait_run(item, end)
            facts['final'] = {item.snapshot['request_id']: snapshot(app, item) for item in items}
            final = facts['final']
            if kind == 'fifo':
                a, b, d, c = (final[name] for name in ('owner', 'next', 'next2', 'other'))
                ea, eb, ed, ec = (events.get(item.invocation_id, {}) for item in items)
                checks['fifo'] = (facts['queued_before']['service']['state'] == 'queued' and
                    facts['queued_second_before']['service']['state'] == 'queued' and
                    facts['queued_before']['service']['sequence'] < facts['queued_second_before']['service']['sequence'] and
                    bool(ea.get('returned') and eb.get('entered') and eb.get('returned') and ed.get('entered') and
                         ea['returned'] <= eb['entered'] and eb['returned'] <= ed['entered']) and
                    all(event.get('prior_owner_at_entry') is not None and
                        ordinary_success(event['prior_owner_at_entry'], require_finish=False) for event in (eb, ed)))
                checks['session_isolation'] = bool(a['service']['native_session_id'] and
                    a['service']['native_session_id'] == b['service']['native_session_id'] == d['service']['native_session_id'] == eb.get('session_on_entry') == ed.get('session_on_entry') and
                    c['service']['native_session_id'] and c['service']['native_session_id'] != a['service']['native_session_id'] and
                    ea.get('workspace') == eb.get('workspace') and ea.get('workspace') != ec.get('workspace'))
                checks['outputs'] = [facts['waits'][k].get('output') for k in ('owner', 'next', 'next2', 'other')] == ['OWNER', 'SECOND-ALPHA', 'THIRD-ALPHA', 'OTHER']
                checks['all_exact_cleanup'] = all(ordinary_success(x) for x in (a, b, d, c))
            if kind == 'replace':
                checks['replacement_output'] = facts['waits']['replacement'].get('output') == 'FRESH'
                checks['replacement_cleanup'] = ordinary_success(final['replacement'])
                checks['owner_cleanup'] = ordinary_success(final['owner'])
            if kind == 'prelaunch':
                checks['prelaunch_cancelled'] = (final['owner']['state'] == 'cancelled' and final['owner']['effect'] is None
                    and not final['owner']['native_operations'] and not final['owner']['stable_execution_present']
                    and final['owner']['usage']['agent_calls']['spent'] == 0
                    and final['owner']['usage']['model_turns']['spent'] == 0
                    and final['owner']['usage'] == before['usage']
                    and final['owner']['finish_receipt'] is not None
                    and final['owner']['finish_receipt']['state'] == 'cancelled'
                    and final['owner']['finish_receipt']['run_id'] == final['owner']['run_id'])
                checks['replacement_output'] = facts['waits']['replacement'].get('output') == 'REPLACEMENT'
                checks['replacement_cleanup'] = ordinary_success(final['replacement'])
                prior = events.get(replacement.invocation_id, {}).get('prior_owner_at_entry')
                checks['replacement_after_known_settlement'] = bool(prior and prior['state'] == 'cancelled' and
                    prior['service']['state'] == 'settled' and prior['effect'] is None and not prior['native_operations']
                    and not prior['stable_execution_present'])
            if kind == 'reject':
                checks['owner_output'] = facts['waits']['owner'].get('output') == 'OWNER'
                checks['owner_cleanup'] = ordinary_success(final['owner'])
            checks['original_deadline'] = final['owner']['deadline'] == before['deadline']
            checks['frozen_budgets_and_deadlines'] = all(
                final[key]['deadline'] == value['deadline'] and final[key]['frozen_budget'] == value['frozen_budget']
                for key, value in facts['initial'].items())
        facts['calls'], facts['adapter_events'] = calls, events
        facts['distinct_runs'] = len({x.run.run_id for x in items}) == len(items)
        checks['distinct_runs'] = facts['distinct_runs']
        facts['budget_seconds'] = args.budget
        return ('passed' if checks and all(checks.values()) else 'failed'), facts
    except Exception as exc:
        facts['error_type'] = type(exc).__name__
        if app is not None:
            facts['last_snapshots'] = []
            for item in items:
                try:
                    facts['last_snapshots'].append(snapshot(app, item))
                except Exception as snapshot_error:
                    facts['last_snapshots'].append({'invocation_id': item.invocation_id,
                        'error_type': type(snapshot_error).__name__})
        return ('failed' if attempted else 'not_run'), facts
    finally:
        release.set()
        owner_gate.set()
        if app is not None:
            try:
                app.close(timeout=10)
                facts['app_cleanup'] = 'closed'
            except Exception as exc:
                facts['app_cleanup'] = 'unknown'
                facts['app_cleanup_error_type'] = type(exc).__name__
        oc.MeteredProxy = real_proxy


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--timeout', type=int, default=330)
    parser.add_argument('--case', choices=('all', 'fifo', 'reject', 'replace', 'prelaunch', 'unknown'), default='all')
    args = parser.parse_args()
    if not 30 <= args.budget <= 900 or not 30 <= args.timeout <= 1200:
        parser.error('budget or timeout outside bounds')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    cases = {'fifo': 'queue', 'reject': 'reject', 'replace': 'replace_pending',
             'prelaunch': 'cancel_and_replace', 'unknown': 'cancel_and_replace'}
    report = {'platform': platform.platform(), 'python': sys.version.split()[0], 'cases': {}}
    for name, policy in cases.items():
        if args.case not in ('all', name):
            continue
        try:
            status, facts = case(args, output, policy, name)
            if status == 'passed' and facts.get('app_cleanup') != 'closed':
                status = 'failed'
            report['cases'][name] = {'status': status, 'facts': facts}
        except Exception as exc:
            report['cases'][name] = {'status': 'not_run', 'error_type': type(exc).__name__}
        save(output / 'report.json', report)
    return int(any(item['status'] != 'passed' for item in report['cases'].values()))


if __name__ == '__main__':
    sys.exit(main())
