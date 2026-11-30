#!/usr/bin/env python3
"""Installed-wheel G17 resource probe; does not claim whole-G17 acceptance.

Run outside the checkout with the candidate venv's Python in isolated mode.
No provider credentials are written to evidence by this driver.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time

MIB = 1024 * 1024


def _same_typed_fields(left, right, keys):
    return all(key in left and key in right and type(left[key]) is type(right[key])
               and left[key] == right[key] for key in keys)


def persisted_native_cleanup(operations):
    """Inspect existing exact receipts without causing product cleanup."""
    keys = ('operation_id', 'invocation_id', 'execution_id', 'lease_id',
            'attempt', 'fence', 'effect_id', 'deadline')
    return bool(operations) and all(
        op.get('state') == 'cleaned'
        and isinstance(op.get('receipt'), dict)
        and set(op['receipt']) == set(keys) | {'tree_cleanup'}
        and op['receipt']['tree_cleanup'] == 'confirmed'
        and _same_typed_fields(op, op['receipt'], keys)
        for op in operations
    )


def exact_live_native_operation(operations, identity):
    """Require live state and generation binding on one operation."""
    keys = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
    return any(op.get('state') == 'authorized' and
               _same_typed_fields(op, identity, keys)
               for op in operations)


def exact_admission_identity(effect, identity, snapshot):
    effect_keys = ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')
    snapshot_keys = ('execution_id', 'attempt', 'fence')
    return (_same_typed_fields({key: getattr(effect, key) for key in effect_keys}, identity, effect_keys)
            and _same_typed_fields({key: getattr(snapshot, key) for key in snapshot_keys}, identity, snapshot_keys))


def exact_native_cleanup(operations, identity):
    keys = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
    return persisted_native_cleanup(operations) and all(
        _same_typed_fields(op, identity, keys) for op in operations)


def exact_parent_overlap(entry):
    return (entry['parent_kernel_state'] == 'running' and entry['parent_gate_held']
            and entry['parent_exact_native_live'])


def exact_released_reservation(row, identity, native_operations, host_id, capacity_contract):
    """Verify an already committed parent release against its native receipts."""
    keys = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
    if (row is None or row.get('state') != 'released' or row.get('host_id') != host_id
            or row.get('capacity_contract') != capacity_contract):
        return False
    saved, proof = row.get('identity'), row.get('proof')
    if (type(saved) is not dict or not _same_typed_fields(saved, identity, keys)
            or type(saved.get('memory')) is not int or saved['memory'] != 96 * MIB
            or type(proof) is not dict or proof.get('kind') != 'native_cleanup'
            or not exact_native_cleanup(native_operations, identity)):
        return False
    receipts = proof.get('receipts')
    if type(receipts) is not list or len(receipts) != len(native_operations):
        return False
    expected = {op['operation_id']: op['receipt'] for op in native_operations}
    if len(expected) != len(native_operations):
        return False
    for receipt in receipts:
        if (type(receipt) is not dict or type(receipt.get('operation_id')) is not str
                or receipt['operation_id'] not in expected):
            return False
        original = expected.pop(receipt['operation_id'])
        if set(receipt) != set(original) or not _same_typed_fields(receipt, original, receipt):
            return False
    return not expected


def read_release_and_native(store_path, invocation_id):
    """Read both product records from one short, read-only snapshot."""
    db = sqlite3.connect(Path(store_path).resolve().as_uri() + '?mode=ro', uri=True, timeout=.05)
    try:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        rows = db.execute('SELECT host_id, identity, capacity_contract, state, proof '
                          'FROM agent_resource_ownership WHERE invocation_id=? AND state=?',
                          (invocation_id, 'released')).fetchall()
        native = db.execute('SELECT operation_id, identity, state, receipt FROM agent_native_ownership '
                            'WHERE invocation_id=? ORDER BY created,operation_id',
                            (invocation_id,)).fetchall()
        db.rollback()
    finally:
        db.close()
    if len(rows) != 1:
        return None, []
    row = dict(rows[0])
    row['identity'] = json.loads(row['identity'])
    row['proof'] = json.loads(row['proof']) if row['proof'] is not None else None
    operations = [{'operation_id': op['operation_id'], **json.loads(op['identity']),
                   'state': op['state'], 'receipt': json.loads(op['receipt']) if op['receipt'] else None}
                  for op in native]
    return row, operations


def install_grant_observer(app, observed, *, limited, trace=None):
    original_available = app.admission._available
    original_acquire = app.admission.acquire
    admission_context = threading.local()

    def observe_acquire(invocation_id, role, *, session=None, memory=None, deadline, active):
        admission_context.deadline, admission_context.active = deadline, active
        admission_context.grant = None
        try:
            result = original_acquire(invocation_id, role, session=session, memory=memory,
                                      deadline=deadline, active=active)
            if invocation_id == observed['child_id'] and admission_context.grant is not None:
                # Only publish after this very acquire has actually returned.
                observed['child_grant'] = admission_context.grant
                if trace is not None:
                    # Preserve the committed observation even if a later wait
                    # or application shutdown fails before scenario checks.
                    trace['child_grant'] = admission_context.grant
            return result
        finally:
            del admission_context.deadline, admission_context.active, admission_context.grant

    def observe_grant(entry, *, resume):
        # AdmissionPool calls this while holding its condition. Observe the
        # committed release before this thread grants the child its slot.
        available = original_available(entry, resume=resume)
        child_id = observed['child_id']
        if (limited and available and not resume and child_id is not None
                and app.admission._entries.get(child_id) is entry
                and observed['child_grant'] is None):
            try:
                identity = observed['parent_native_identity']
                row, operations = read_release_and_native(app.store.path, identity['invocation_id'])
                proven = exact_released_reservation(row, identity, operations,
                    app.resource_ownership.host_id, app.resource_ownership.capacity_contract)
                admission_context.grant = {'parent_release_before_grant': proven,
                    'parent_release': row, 'parent_native_operations': operations}
            except Exception as exc:
                types = exception_types(exc)
                admission_context.grant = {'parent_release_before_grant': False,
                    'observation_error': types[0] if types else 'UnknownException'}
            # Do not grant after observation crossed the original deadline or
            # cancellation. AdmissionPool checks again when this returns false.
            if (time.monotonic() >= admission_context.deadline or
                    not admission_context.active()):
                admission_context.grant = None
                return False
        return available

    app.admission.acquire = observe_acquire
    app.admission._available = observe_grant


def load_environment():
    path = Path(__file__).resolve().with_name('verify_agent_control.py')
    spec = importlib.util.spec_from_file_location('_agent_acceptance_environment', path)
    if spec is None or spec.loader is None:
        raise RuntimeError('native environment helper unavailable')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment


def _exception_chain(exc):
    """Follow explicit causes without evaluating user-defined truthiness."""
    result, seen = [], set()
    try:
        while isinstance(exc, BaseException) and id(exc) not in seen and len(result) < 8:
            seen.add(id(exc))
            result.append(exc)
            cause = object.__getattribute__(exc, '__cause__')
            if cause is not None:
                exc = cause
            elif object.__getattribute__(exc, '__suppress_context__'):
                break
            else:
                exc = object.__getattribute__(exc, '__context__')
    except BaseException:
        # Diagnostics must not replace the original failure.
        pass
    return result


def exception_types(exc):
    """Report fixed labels; dynamic exception class names can contain secrets."""
    safe_names = frozenset({
        'AgentExecutionError', 'BudgetClockUnknownError', 'ChildExecutionError',
        'AssertionError', 'KeyError', 'LookupError', 'OSError', 'RuntimeError',
        'TimeoutError', 'TypeError', 'ValueError',
    })
    result = []
    for item in _exception_chain(exc):
        try:
            name = type(item).__name__
            result.append(name if type(name) is str and name in safe_names else 'ExternalException')
        except BaseException:
            result.append('UnknownException')
    return result


def exception_locations(exc):
    """Report bounded probe locations without recording exception text or locals."""
    result = []
    for item in _exception_chain(exc):
        locations = []
        try:
            frame = object.__getattribute__(item, '__traceback__')
            count = 0
            while frame is not None and count < 64:
                code = frame.tb_frame.f_code
                if (frame.tb_frame.f_globals is globals() and code.co_filename == __file__
                        and code.co_name in {'run_resources', 'collect_resources'}):
                    locations.append({'function': code.co_name, 'line': frame.tb_lineno})
                frame = frame.tb_next
                count += 1
        except BaseException:
            pass
        result.append(locations)
    return result


def scenario_result(facts, status, *, reason=None):
    # Preserve the provisional outcome even if AgentApp.__exit__ later raises.
    summary = {'status': status}
    if reason is not None:
        summary['reason'] = reason
    facts['scenario_result_before_close'] = summary
    return {**summary, 'facts': facts}


def run_resources(output, executable, model, provider_resources, seconds, limited, *, trace=None):
    facts = trace if trace is not None else {}
    facts.update({'limited': limited, 'budget_seconds': seconds, 'checkpoints': []})
    agents, native, model, environment = load_environment()(executable, model, provider_resources)
    prompt_file = output / ('worker-limited.txt' if limited else 'worker-unlimited.txt')
    prompt_file.write_text('Use the dispatcher artifact_publish tool with name=answer and value=CHILD_NATIVE_OK. '
        'After the tool succeeds reply DONE. Do not use shell or external file tools.', encoding='utf-8')
    defaults = {'runtime': {'model': model}, 'concurrency': {'application': 2},
                'budget': {'seconds': seconds, 'agent_calls': 4, 'model_turns': 32}}
    parent = {'trigger': {'mode': 'call'}}
    child = {'trigger': {'mode': 'call'}, 'prompt': str(prompt_file),
             'access': {'send': ['parent']},
             'output': {'declared': {'answer': 'text'}, 'required': ['answer']}}
    if limited:
        defaults['resources'] = {'memory': {'capacity_bytes': 128 * MIB, 'reservation_bytes': 64 * MIB}}
        parent['resources'] = {'memory': {'reservation_bytes': 96 * MIB}}
    spec = agents.ApplicationSpec({'parent': parent, 'child': child}, defaults=defaults)
    entered, gate, child_entered = threading.Event(), threading.Event(), threading.Event()
    gate_active = threading.Event()
    observed = {'child_id': None, 'child_entry': None, 'parent_native_identity': None,
                'child_grant': None}
    facts.update({'environment': environment, 'limited': limited, 'budget_seconds': seconds,
                  'parent_reservation_bytes': 96 * MIB if limited else None,
                  'child_reservation_bytes': 64 * MIB if limited else None,
                  'capacity_bytes': 128 * MIB if limited else None,
                  'gate': 'parent real SDK agent_send response held after ordinary admission',
                  'checkpoints': []})

    class ObserveAdapter:
        app = None
        parent_id = None
        def execute(self, request, context):
            if request.agent == 'child':
                active_before = gate_active.is_set() and not gate.is_set()
                parent_row = self.app.store.get(self.parent_id)
                snapshot = self.app.runtime.kernel.get(parent_row['command']['execution_id'])
                operations = self.app.native_ownership.for_invocation(self.parent_id)
                runtime = self.app.runtime.kernel.get_effect('runtime:' + self.parent_id)
                identity = observed['parent_native_identity']
                runtime_matches = identity is not None and exact_admission_identity(runtime, identity, snapshot)
                clean = runtime_matches and exact_native_cleanup(operations, identity)
                observed['child_entry'] = {'parent_kernel_state': snapshot.state,
                    'parent_runtime_effect_state': runtime.state,
                    'parent_gate_held': active_before and gate_active.is_set() and not gate.is_set(),
                    'parent_exact_native_live': runtime_matches and exact_live_native_operation(operations, identity),
                    'parent_exact_native_cleanup_confirmed': clean,
                    'parent_native_operations': [{k: op[k] for k in ('operation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'state')} for op in operations]}
                child_entered.set()
            return native.execute(request, context)

    observer = ObserveAdapter()
    with agents.AgentApp(spec, state_dir=output / ('resource-limited-state' if limited else 'resource-unlimited-state'), adapter=observer) as app:
        facts['checkpoints'].append('application_opened')
        observer.app = app
        install_grant_observer(app, observed, limited=limited, trace=facts)
        original = app.coordination.tool
        def gate_tool(caller, name, arguments):
            if caller.row['agent'] == 'parent':
                observer.parent_id = caller.row['invocation_id']
            result = original(caller, name, arguments)
            if (caller.row['agent'] == 'parent' and name == 'agent_send'
                    and arguments.get('agent') == 'child' and arguments.get('request_id') == 'resource-child'):
                observed['child_id'] = result['invocation_id']
                child_row = app.store.get(result['invocation_id'])
                admission = child_row['content']['origin']['identity']
                observed['parent_native_identity'] = {
                    'invocation_id': caller.row['invocation_id'],
                    **{key: admission[key] for key in ('execution_id', 'lease_id', 'attempt', 'fence')},
                    'effect_id': 'runtime:' + caller.row['invocation_id'],
                    'deadline': caller.row['deadline'],
                }
                gate_active.set()
                try:
                    entered.set()
                    wait = max(0, min(seconds, caller.row['deadline'] - time.time() - 10))
                    if not gate.wait(wait):
                        raise TimeoutError('resource probe gate expired')
                finally:
                    gate_active.clear()
            return result
        app.coordination.tool = gate_tool
        task = ('Use the dispatcher agent_send tool exactly once with agent=child, input=work, '
                'request_id=resource-child. After it returns, reply DONE. Do not wait for the child, '
                'publish artifacts, or use shell or external tools.')
        root = app.parent(task, request_id='resource-parent')
        facts['checkpoints'].append('parent_submitted')
        observer.parent_id = root.invocation_id
        facts.update(parent_invocation_id=root.invocation_id, run_id=root.run.run_id,
                     deadline=root.snapshot['deadline'])
        try:
            if not entered.wait(max(1, seconds - 30)):
                raise TimeoutError('parent did not issue expected agent_send')
            facts['checkpoints'].append('ordinary_send_admitted')
            child_id = observed['child_id']
            facts['child_invocation_id'] = child_id
            child_row = app.store.get(child_id)
            origin = child_row['content']['origin']
            effect = app.runtime.kernel.get_effect(origin['identity']['effect_id'])
            parent_row = app.store.get(root.invocation_id)
            parent_snapshot = app.runtime.kernel.get(parent_row['command']['execution_id'])
            native_ops = app.native_ownership.for_invocation(root.invocation_id)
            native_live = (parent_snapshot.state == 'running' and bool(native_ops)
                and any(op['state'] == 'authorized' for op in native_ops))
            facts['parent_native_live_during_gate'] = native_live
            facts['parent_native'] = [{k: op[k] for k in ('operation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'state')} for op in native_ops]
            facts['admission_identity'] = origin['identity']
            facts['admission_state'] = app.coordination.admission(child_row)
            facts['admission_effect_state'] = effect.state
            facts['controller_execution_id'] = app.store.controller(root.run.run_id)['command']['execution_id']
            facts['child_same_run'] = child_row['run_id'] == root.run.run_id
            facts['child_deadline'] = child_row['deadline']
            origin_identity = origin['identity']
            exact_admission = exact_admission_identity(effect, origin_identity, parent_snapshot)
            exact_native = exact_live_native_operation(native_ops, observed['parent_native_identity'])
            facts['exact_parent_admission_identity'] = exact_admission
            facts['exact_parent_native_identity'] = exact_native
            if not (native_live and exact_admission and exact_native
                    and facts['admission_state'] == 'admitted' and effect.state == 'committed'
                    and facts['child_same_run'] and child_row['deadline'] <= facts['deadline']):
                raise AssertionError('native parent or admission provenance not established')
            if limited:
                if child_entered.wait(3):
                    raise AssertionError('child entered while parent retained memory')
                try:
                    app.runtime.kernel.get_effect('runtime:' + child_id)
                    child_effect_absent = False
                except KeyError:
                    child_effect_absent = True
                facts['child_no_runtime_effect_during_hold'] = child_effect_absent
                facts['child_no_native_operation_during_hold'] = not app.native_ownership.for_invocation(child_id)
                if not child_effect_absent or not facts['child_no_native_operation_during_hold']:
                    raise AssertionError('child started under retained memory')
                facts['checkpoints'].append('child_waited_under_reservation')
            else:
                if not child_entered.wait(max(1, min(120, seconds - 30))):
                    raise TimeoutError('unlimited child did not overlap parent')
                entry = observed['child_entry']
                facts['unlimited_child_entry'] = entry
                if not exact_parent_overlap(entry):
                    raise AssertionError('unlimited overlap not established')
                facts['checkpoints'].append('child_overlapped_without_memory_limit')
            gate.set()
            facts['checkpoints'].append('parent_gate_released')
            remaining = max(1, facts['deadline'] - time.time())
            root.wait(remaining)
            facts['checkpoints'].append('parent_completed')
            remaining = max(1, facts['deadline'] - time.time())
            root.run.wait(remaining)
            facts['checkpoints'].append('run_completed')
            child_row = app.store.get(child_id)
            entry = observed['child_entry']
            facts['child_entry'] = entry
            facts['child_grant'] = observed['child_grant']
            facts['child_state'] = child_row['state']
            facts['child_execution_id'] = child_row['command']['execution_id']
            limits = app.runtime.kernel.get_execution_limits(facts['child_execution_id'])
            facts['child_budget_limits'] = limits
            facts['child_shares_controller'] = limits is not None and limits['parent_execution_id'] == facts['controller_execution_id']
            facts['child_artifact'] = app.store.artifacts(child_id).get('answer')
            child_ops = app.native_ownership.for_invocation(child_id)
            facts['child_native'] = [{k: op[k] for k in ('operation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'state')} for op in child_ops]
            child_snapshot = app.runtime.kernel.get(facts['child_execution_id'])
            child_effect = app.runtime.kernel.get_effect('runtime:' + child_id)
            child_identity = {'invocation_id': child_id, 'execution_id': child_snapshot.execution_id,
                'lease_id': child_effect.lease_id, 'attempt': child_snapshot.attempt,
                'fence': child_snapshot.fence, 'effect_id': 'runtime:' + child_id,
                'deadline': child_row['deadline']}
            facts['child_exact_native_cleanup_confirmed'] = (
                child_effect.state == 'committed'
                and _same_typed_fields({key: getattr(child_effect, key) for key in
                    ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')}, child_identity,
                    ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id'))
                and exact_native_cleanup(child_ops, child_identity))
            facts['usage'] = root.run.usage
            if (entry is None or (limited and (not entry['parent_exact_native_cleanup_confirmed'] or entry['parent_runtime_effect_state'] != 'committed'))
                    or not facts['child_shares_controller'] or child_row['state'] != 'succeeded' or facts['child_artifact'] != 'CHILD_NATIVE_OK'
                    or not facts['child_exact_native_cleanup_confirmed']
                    or facts['usage']['agent_calls']['spent'] != 2):
                raise AssertionError('native child completion or cleanup proof failed')
            facts['checkpoints'].append('actual_native_child_succeeded')
            if limited:
                if not observed['child_grant'] or not observed['child_grant']['parent_release_before_grant']:
                    return scenario_result(facts, 'unknown',
                        reason='exact parent release before child admission was not observed')
                facts['checkpoints'].append('parent_cleanup_before_child_resource_grant')
            return scenario_result(facts, 'passed')
        except Exception as exc:
            types = exception_types(exc)
            facts['exception_type'] = types[0] if types else 'UnknownException'
            facts['exception_chain_types'] = types
            facts['exception_probe_locations'] = exception_locations(exc)
            facts['child_entry'] = observed['child_entry']
            return scenario_result(facts, 'failed')
        finally:
            gate.set()


def collect_resources(output, executable, model, provider_resources, seconds, limited):
    trace = {}
    try:
        return run_resources(output, executable, model, provider_resources, seconds, limited, trace=trace)
    except Exception as exc:
        types = exception_types(exc)
        return {'status': 'failed', 'exception_type': types[0] if types else 'UnknownException',
                'exception_chain_types': types,
                'exception_probe_locations': exception_locations(exc), 'facts': trace}


def selected_resource_cases(case):
    cases = (('resources_limited', True), ('resources_disabled', False))
    if case == 'all':
        return cases
    return tuple(item for item in cases if item[0] == case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--list', action='store_true')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--opencode', default=os.environ.get('DISPATCHER_OPENCODE_EXECUTABLE', 'opencode'))
    parser.add_argument('--model')
    parser.add_argument('--provider-resources', type=Path)
    parser.add_argument('--seconds', type=int, default=360)
    parser.add_argument('--case', choices=('all', 'resources_limited', 'resources_disabled'), default='all',
                        help='run both resource scenarios or one diagnostic scenario')
    args = parser.parse_args()
    if args.list:
        print('resources: native limited and default-disabled contrast')
        print('supervision: not_run (not implemented)')
        return 0
    if not sys.flags.isolated:
        parser.error('invoke the installed candidate Python with -I')
    if args.output is None:
        parser.error('--output is required')
    if not 60 <= args.seconds <= 900:
        parser.error('--seconds must be between 60 and 900')
    output = args.output.absolute()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {'G17': {'status': 'not_run', 'reason': 'whole G17 includes additional checks'},
              'supervision': {'status': 'not_run', 'reason': 'native supervision scenario not implemented'},
              'resources_limited': {'status': 'not_run'}, 'resources_disabled': {'status': 'not_run'}}
    for key, limited in selected_resource_cases(args.case):
        report[key] = collect_resources(output, args.opencode, args.model, args.provider_resources, args.seconds, limited)
    (output / 'report.json').write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
    for key in ('resources_limited', 'resources_disabled', 'supervision', 'G17'):
        print(key, report[key]['status'])
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
