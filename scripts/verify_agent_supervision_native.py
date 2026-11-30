#!/usr/bin/env python3
"""Installed-wheel real OpenCode supervision checks; whole G17 is not claimed.

Gates locate live observation/dispatch windows and never replace model output.
Run using the candidate interpreter with -I outside the checkout.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time


def failure_facts(error):
    from dispatcher_sdk.agents.application import _failure_locations
    frames = []
    frame = error.__traceback__
    while frame is not None:
        if frame.tb_frame.f_code.co_filename == __file__:
            frames.append({'file': Path(__file__).name, 'line': frame.tb_lineno})
        frame = frame.tb_next
    return {'exception_type': type(error).__name__,
            'failure_locations': _failure_locations(error),
            'verifier_locations': frames[-16:]}


def native_environment(executable, model, resources):
    path = Path(__file__).resolve().with_name('verify_agent_control.py')
    spec = importlib.util.spec_from_file_location('_agent_native_environment', path)
    if spec is None or spec.loader is None:
        raise RuntimeError('native environment helper unavailable')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(executable, model, resources)


def wait_until(predicate, deadline):
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(.05)
    return False


def read_execution_limits(kernel, execution_id, deadline):
    """Retry an observation admission only within its existing window."""
    from dispatcher_sdk.execution_kernel.errors import _ControlAdmissionTimeout

    while True:
        try:
            return kernel.get_execution_limits(execution_id)
        except _ControlAdmissionTimeout as error:
            if type(error) is not _ControlAdmissionTimeout:
                raise
            remaining = deadline - time.time()
            if remaining <= 0:
                raise
            time.sleep(min(.05, remaining))
            if time.time() >= deadline:
                raise


def scenario(output, executable, model, resources, seconds, stale):
    agents, native, model, environment = native_environment(executable, model, resources)
    from dispatcher_sdk.agents.tools import ToolCallError
    reviewer_prompt = output / ('stale-reviewer.txt' if stale else 'stable-reviewer.txt')
    reviewer_prompt.write_text(
        'Inspect the INPUT JSON object supervision_observation. If its reason equals no_new_artifacts '
        'and identity contains a run_id and invocation_id, call dispatcher artifact_publish with '
        'name=answer and value=DIAGNOSTIC_OBSERVATION_OK. Otherwise publish DIAGNOSTIC_BAD. '
        'Reply DONE. Do not use shell or external tools.', encoding='utf-8')
    config = agents.ApplicationSpec({
        'author': {'trigger': {'mode': 'call'},
                   'output': {'declared': {'answer': 'text'}},
                   'supervision': {'enabled': True, 'interval_seconds': 2,
                       'metrics': ['artifact_versions'], 'diagnostic_agent': 'reviewer', 'actions': ['diagnose']}},
        'reviewer': {'trigger': {'mode': 'call'}, 'prompt': str(reviewer_prompt),
                     'access': {'send': ['author']},
                     'output': {'declared': {'answer': 'text'}, 'required': ['answer']}},
    }, defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                 'budget': {'seconds': seconds, 'agent_calls': 5, 'model_turns': 32}})
    charge_entered, charge_release = threading.Event(), threading.Event()
    diagnose_entered, diagnose_release, diagnosed = threading.Event(), threading.Event(), threading.Event()
    parent_return_release, parent_returned = threading.Event(), threading.Event()
    observed = {'context': None, 'intent': None, 'receipt': None, 'error': None}
    facts = {'environment': environment, 'budget_seconds': seconds, 'mode': 'stale' if stale else 'stable',
             'placement_gates': ['hold original parent provider charge callback while native guard runs']
                  + (['hold first pending diagnosis before admission; hold parent after actual adapter return'] if stale else []),
             'checkpoints': []}

    class Observer:
        def execute(self, request, context):
            if request.agent == 'author':
                observed['context'] = context
                original_charge = context.charge_turn
                def gate_charge():
                    original_charge()
                    charge_entered.set()
                    if not charge_release.wait(max(1, request.deadline - time.time() - 10)):
                        raise TimeoutError('parent placement gate expired')
                context.charge_turn = gate_charge
            result = native.execute(request, context)
            if stale and request.agent == 'author':
                parent_returned.set()
                if not parent_return_release.wait(max(1, request.deadline - time.time() - 10)):
                    raise TimeoutError('parent completion gate expired')
            return result

    label = 'stale' if stale else 'stable'
    result = {'status': 'not_run', 'facts': facts, 'cleanup': {'status': 'not_run'}}
    with agents.AgentApp(config, state_dir=output / (label + '-state'), adapter=Observer()) as app:
        original_diagnose = app.coordination.diagnose
        def diagnose(caller, intent):
            if observed['intent'] is None:
                observed['intent'] = dict(intent)
                diagnose_entered.set()
                if stale and not diagnose_release.wait(max(1, caller.row['deadline'] - time.time() - 10)):
                    raise TimeoutError('diagnostic placement gate expired')
                try:
                    observed['receipt'] = original_diagnose(caller, intent)
                    return observed['receipt']
                except ToolCallError as exc:
                    observed['error'] = exc.code
                    raise
                finally:
                    diagnosed.set()
            return original_diagnose(caller, intent)
        app.coordination.diagnose = diagnose
        task = ('Use dispatcher artifact_publish with name=answer and value=AUTHOR_PROGRESS. '
                'After the tool succeeds reply DONE; do not use shell or external tools.' if stale else
                'Reply DONE. Do not publish artifacts or use shell or external tools.')
        root = app.author(task, request_id='native-supervision-' + label)
        deadline = root.snapshot['deadline']
        facts.update(parent_invocation_id=root.invocation_id, run_id=root.run.run_id, deadline=deadline)
        try:
            observation_end = max(time.time() + 1, deadline - 30)
            if not charge_entered.wait(max(1, observation_end - time.time())):
                facts['limitation'] = 'native parent did not enter the provider charge observation window'
                return result
            context = observed['context']
            lease = context.kernel_context.lease
            operations = app.native_ownership.for_invocation(root.invocation_id)
            parent_snapshot = app.runtime.kernel.get(lease.execution_id)
            native_live = (parent_snapshot.state == 'running' and any(
                item['state'] == 'authorized' and (item['execution_id'], item['lease_id'], item['attempt'], item['fence']) ==
                (lease.execution_id, lease.lease_id, lease.attempt, lease.fence) for item in operations))
            facts['parent_native_live'] = native_live
            facts['parent_native_identity'] = [{k: item[k] for k in ('operation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'state')} for item in operations]
            if not native_live:
                raise AssertionError('native parent guard not live')
            if not diagnose_entered.wait(max(1, observation_end - time.time())):
                facts['limitation'] = 'no unchanged-artifact observation produced an incident in the live window'
                return result
            intent = observed['intent']
            facts['incident'] = {k: intent[k] for k in ('incident_id', 'identity', 'generation', 'reason', 'artifact_versions')}
            if (intent['identity'] != {'run_id': root.run.run_id, 'invocation_id': root.invocation_id,
                    'execution_id': lease.execution_id, 'attempt': lease.attempt, 'fence': lease.fence}
                    or intent['reason'] != 'no_new_artifacts' or intent['artifact_versions'] != {}):
                raise AssertionError('observation identity or facts incorrect')
            facts['checkpoints'].append('real_parent_observed_without_new_artifacts')
            if stale:
                charge_release.set()
                if not wait_until(lambda: app.store.artifacts(root.invocation_id).get('answer') == 'AUTHOR_PROGRESS', observation_end):
                    facts['limitation'] = 'real parent did not publish the artifact during the stale-intent window'
                    return result
                from dispatcher_sdk.agents.supervision import artifact_versions
                facts['new_artifact_versions'] = artifact_versions(app.store, root.invocation_id)
                if facts['new_artifact_versions'] != {'answer': 1}:
                    raise AssertionError('committed artifact version was not observed')
                facts['checkpoints'].append('real_parent_artifact_committed')
                diagnose_release.set()
                if not diagnosed.wait(max(1, observation_end - time.time())):
                    raise TimeoutError('stale admission did not return')
                facts['stale_error_code'] = observed['error']
                try:
                    app.runtime.kernel.get_effect('call-admit:' + root.invocation_id + ':supervision:' + intent['incident_id'])
                    absent = False
                except KeyError:
                    absent = True
                facts['stale_admission_effect_absent'] = absent
                facts['stale_incident_has_no_child'] = not any(
                    (row['content'].get('origin') or {}).get('request', {}).get('request_id') == 'supervision:' + intent['incident_id']
                    for row in app.store.run_rows(root.run.run_id))
                if not (observed['error'] == 'agent_supervision_stale' and absent and facts['stale_incident_has_no_child']):
                    raise AssertionError('stale observation admitted')
                facts['checkpoints'].append('stale_incident_rejected_before_admission')
                parent_return_release.set()
                root.wait(max(1, deadline - time.time()))
                root.run.wait(max(1, deadline - time.time()))
                facts['parent_succeeded'] = root.snapshot['state'] == 'succeeded'
                result['status'] = 'passed' if facts['parent_succeeded'] else 'failed'
            else:
                if not diagnosed.wait(max(1, observation_end - time.time())) or observed['receipt'] is None:
                    raise TimeoutError('diagnostic admission did not commit')
                target_id = observed['receipt']['invocation_id']
                target = app.store.get(target_id)
                receipt = target['content']['origin']['identity']
                effect = app.runtime.kernel.get_effect(receipt['effect_id'])
                saved = app.supervision.incident(intent['incident_id'])
                facts['diagnostic_invocation_id'] = target_id
                facts['admission_identity'] = receipt
                facts['admission_state'] = app.coordination.admission(target)
                facts['incident_state'] = saved['state']
                facts['same_run'] = target['run_id'] == root.run.run_id and target['parent_invocation_id'] == root.invocation_id
                facts['same_deadline_or_earlier'] = target['deadline'] <= deadline
                facts['exact_receipt'] = (effect.state == 'committed' and saved['receipt_identity'] == receipt
                    and saved['target_invocation_id'] == target_id and all(getattr(effect, key) == receipt[key]
                    for key in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence'))
                    and receipt['effect_id'] == 'call-admit:' + root.invocation_id + ':supervision:' + intent['incident_id']
                    and (receipt['execution_id'], receipt['lease_id'], receipt['attempt'], receipt['fence']) ==
                        (lease.execution_id, lease.lease_id, lease.attempt, lease.fence))
                replay = original_diagnose(context, intent)
                facts['exact_replay_same_child'] = replay == observed['receipt']
                time.sleep(3)
                rows = app.store.run_rows(root.run.run_id)
                facts['one_child_for_stable_generation'] = sum(row['parent_invocation_id'] == root.invocation_id for row in rows) == 1
                if not wait_until(lambda: app.store.get(target_id)['state'] in ('succeeded', 'failed', 'cancelled', 'recovery_required'), observation_end):
                    raise TimeoutError('real diagnostic did not finish')
                target = app.store.get(target_id)
                facts['diagnostic_state'] = target['state']
                facts['diagnostic_output_valid'] = app.store.artifacts(target_id).get('answer') == 'DIAGNOSTIC_OBSERVATION_OK'
                facts['diagnostic_received_original_observation'] = target['input'] == {'supervision_observation': {k: intent[k] for k in intent if k != 'state'}}
                facts['controller_execution_id'] = app.store.controller(root.run.run_id)['command']['execution_id']
                limits = read_execution_limits(app.runtime.kernel, target['command']['execution_id'], observation_end)
                facts['diagnostic_execution_id'] = target['command']['execution_id']
                controller = app.runtime.kernel.get(facts['controller_execution_id'])
                facts['original_controller_budget'] = (limits is not None
                    and (limits['parent_execution_id'], limits['parent_attempt'], limits['parent_fence']) ==
                    (controller.execution_id, controller.attempt, controller.fence))
                native_ops = app.native_ownership.for_invocation(target_id)
                facts['diagnostic_native'] = [{k: op[k] for k in ('operation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'state')} for op in native_ops]
                facts['diagnostic_actual_native'] = bool(native_ops)
                flags = ('same_run', 'same_deadline_or_earlier', 'exact_receipt', 'exact_replay_same_child',
                         'one_child_for_stable_generation', 'diagnostic_output_valid',
                         'diagnostic_received_original_observation', 'original_controller_budget', 'diagnostic_actual_native')
                if (not all(facts[key] for key in flags) or facts['admission_state'] != 'admitted'
                        or saved['state'] != 'dispatched' or target['state'] != 'succeeded'):
                    raise AssertionError('diagnostic evidence incomplete')
                facts['checkpoints'].append('real_diagnostic_succeeded_under_original_controller')
                charge_release.set()
                root.wait(max(1, deadline - time.time()))
                root.run.wait(max(1, deadline - time.time()))
                facts['usage'] = root.run.usage
                facts['original_run_agent_calls'] = facts['usage']['agent_calls']['spent']
                result['status'] = 'passed' if facts['original_run_agent_calls'] == 2 else 'failed'
        except Exception as exc:
            result['status'] = 'failed'
            facts.update(failure_facts(exc))
        finally:
            charge_release.set()
            diagnose_release.set()
            parent_return_release.set()
            # Outcome and process cleanup remain separate facts.
            ops = app.native_ownership.for_invocation(root.invocation_id)
            if ops:
                result['cleanup'] = {'scope': 'parent_native_guard_only', 'status': 'passed' if all(op['state'] == 'cleaned' for op in ops) else 'not_confirmed',
                    'operations': [{k: op[k] for k in ('operation_id', 'execution_id', 'attempt', 'fence', 'state')} for op in ops]}
    return result



def disabled_and_stop(output, executable, model, resources, seconds):
    """Exercise disabled and revoked supervision with actual native requests."""
    agents, native, model, environment = native_environment(executable, model, resources)
    from dispatcher_sdk.agents.tools import ToolCallError
    results = {}
    for enabled in (False, True):
        label = 'stop' if enabled else 'disabled'
        author = {'trigger': {'mode': 'call'}, 'output': {'declared': {'answer': 'text'}}}
        if enabled:
            author['supervision'] = {'enabled': True, 'interval_seconds': 2,
                'metrics': ['artifact_versions'], 'diagnostic_agent': 'reviewer', 'actions': ['diagnose']}
        config = agents.ApplicationSpec({
            'author': author,
            'reviewer': {'trigger': {'mode': 'call'}, 'access': {'send': ['author']}},
        }, defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                     'budget': {'seconds': seconds, 'agent_calls': 5, 'model_turns': 32}})
        entered, release = threading.Event(), threading.Event()
        incident_entered, incident_release, incident_done = (threading.Event() for _ in range(3))
        seen = {'context': None, 'intent': None, 'error': None, 'monitor': 0, 'observe': 0, 'diagnose': 0}
        facts = {'environment': environment, 'budget_seconds': seconds,
                 'placement_gates': ['hold real parent provider charge callback'] +
                     (['hold pending observation before ordinary admission'] if enabled else []),
                 'limitation': 'Observation is bounded; native cleanup and model outcome are separate.',
                 'request_scope': ('Native OpenCode request reached the local metered proxy; upstream '
                     'transmission and model response are not proven.' if enabled else
                     'Real model response and fixed artifact tool result are required for success.')}
        part = {'status': 'not_run', 'facts': facts, 'cleanup': {'status': 'not_run'}}
        results[label] = part

        class Observer:
            def execute(self, request, context):
                if request.agent == 'author':
                    seen['context'] = context
                    charge = context.charge_turn
                    def gated_charge():
                        charge()
                        entered.set()
                        if not release.wait(max(1, request.deadline - time.time() - 10)):
                            raise TimeoutError('provider placement gate expired')
                    context.charge_turn = gated_charge
                return native.execute(request, context)

        with agents.AgentApp(config, state_dir=output / (label + '-state'), adapter=Observer()) as app:
            original_monitor, original_observe = app._supervise, app.supervision.observe
            original_diagnose = app.coordination.diagnose
            def monitor(*args, **kwargs):
                seen['monitor'] += 1
                return original_monitor(*args, **kwargs)
            def observe(*args, **kwargs):
                seen['observe'] += 1
                return original_observe(*args, **kwargs)
            def diagnose(caller, intent):
                seen['diagnose'] += 1
                seen['intent'] = dict(intent)
                incident_entered.set()
                if not incident_release.wait(max(1, caller.row['deadline'] - time.time() - 10)):
                    raise TimeoutError('diagnosis placement gate expired')
                try:
                    return original_diagnose(caller, intent)
                except ToolCallError as exc:
                    seen['error'] = exc.code
                    raise
                finally:
                    incident_done.set()
            app._supervise, app.supervision.observe, app.coordination.diagnose = monitor, observe, diagnose
            root = app.author('Use dispatcher artifact_publish with name=answer and value=DISABLED_NATIVE_OK. '
                              'After the tool succeeds reply DONE; do not use shell or external tools.',
                              request_id='native-supervision-' + label)
            deadline = root.snapshot['deadline']
            facts.update(parent_invocation_id=root.invocation_id, run_id=root.run.run_id, deadline=deadline)
            end = deadline - 30
            lease = None
            original_operation = None
            try:
                if not entered.wait(max(1, end - time.time())):
                    facts['window_missing'] = 'real parent did not enter provider callback'
                    continue
                context = seen['context']
                lease = context.kernel_context.lease
                identity = {'run_id': root.run.run_id, 'invocation_id': root.invocation_id,
                            'execution_id': lease.execution_id, 'attempt': lease.attempt, 'fence': lease.fence}
                ops = app.native_ownership.for_invocation(root.invocation_id)
                facts['native_identity'] = [{k: op[k] for k in ('operation_id', 'execution_id', 'lease_id',
                    'attempt', 'fence', 'effect_id', 'state')} for op in ops]
                operation_identity = {'invocation_id': root.invocation_id, 'execution_id': lease.execution_id,
                    'lease_id': lease.lease_id, 'attempt': lease.attempt, 'fence': lease.fence,
                    'effect_id': 'runtime:' + root.invocation_id, 'deadline': deadline}
                facts['native_live'] = (app.runtime.kernel.get(lease.execution_id).state == 'running'
                    and len(ops) == 1 and ops[0]['state'] == 'authorized'
                    and all(ops[0][k] == value for k, value in operation_identity.items()))
                if facts['native_live']:
                    original_operation = {'operation_id': ops[0]['operation_id'], **operation_identity}
                if not facts['native_live']:
                    raise AssertionError('native guard is not live')
                if not enabled:
                    time.sleep(4)
                    facts['live_after_observation'] = app.runtime.kernel.get(lease.execution_id).state == 'running'
                    facts['no_monitor_observation_or_diagnosis'] = all(seen[k] == 0 for k in ('monitor', 'observe', 'diagnose'))
                    facts['no_pending_incident'] = app.supervision.pending(identity) is None
                    facts['no_child_while_live'] = len(app.store.run_rows(root.run.run_id)) == 1
                    release.set()
                    root.wait(max(1, deadline - time.time()))
                    root.run.wait(max(1, deadline - time.time()))
                    facts['fixed_artifact'] = app.store.artifacts(root.invocation_id).get('answer') == 'DISABLED_NATIVE_OK'
                    facts['parent_succeeded'] = root.snapshot['state'] == 'succeeded'
                    flags = ('live_after_observation', 'no_monitor_observation_or_diagnosis', 'no_pending_incident',
                             'no_child_while_live', 'fixed_artifact', 'parent_succeeded')
                else:
                    if not incident_entered.wait(max(1, end - time.time())):
                        facts['window_missing'] = 'no real pending observation before deadline'
                        continue
                    intent = seen['intent']
                    facts['incident'] = {k: intent[k] for k in ('incident_id', 'identity', 'generation', 'reason', 'artifact_versions')}
                    if intent['identity'] != identity or intent['reason'] != 'no_new_artifacts':
                        raise AssertionError('pending incident authority mismatch')
                    facts['pending_before_cancel'] = app.supervision.pending(identity) == intent
                    root.cancel()
                    facts['cancel_requested'] = root.snapshot['cancel_requested']
                    release.set()
                    if not context.supervision_stop.wait(max(1, min(20, end - time.time()))):
                        facts['window_missing'] = 'original runtime did not stop its supervisor in time'
                        continue
                    incident_release.set()
                    if not incident_done.wait(max(1, min(10, end - time.time()))):
                        raise TimeoutError('revoked diagnosis did not return')
                    facts['refusal'] = seen['error']
                    effect_id = 'call-admit:' + root.invocation_id + ':supervision:' + intent['incident_id']
                    time.sleep(3)
                    try:
                        app.runtime.kernel.get_effect(effect_id)
                        facts['no_admission_effect'] = False
                    except KeyError:
                        facts['no_admission_effect'] = True
                    facts['no_child_after_stop'] = len(app.store.run_rows(root.run.run_id)) == 1
                    facts['no_later_diagnosis_over_3_seconds'] = seen['diagnose'] == 1 and seen['monitor'] == 1
                    facts['supervisor_stopped'] = context.supervision_stop.is_set()
                    facts['parent_state'] = root.snapshot['state']
                    facts['model_outcome'] = 'unknown_or_cancelled; no successful outcome inferred'
                    flags = ('pending_before_cancel', 'cancel_requested', 'no_admission_effect',
                             'no_child_after_stop', 'no_later_diagnosis_over_3_seconds', 'supervisor_stopped')
                facts['original_deadline_unchanged'] = root.snapshot['deadline'] == deadline
                facts['usage'] = root.run.usage
                facts['one_original_agent_call'] = facts['usage']['agent_calls']['spent'] == 1
                part['status'] = 'passed' if all(facts[k] for k in flags) and facts['original_deadline_unchanged'] and facts['one_original_agent_call'] and (
                    not enabled or seen['error'] == 'agent_supervision_stopped') else 'failed'
            except Exception as exc:
                part['status'] = 'failed'
                facts.update(failure_facts(exc))
            finally:
                release.set()
                incident_release.set()
                try:
                    wait_until(lambda: all(op['state'] == 'cleaned' for op in
                        app.native_ownership.for_invocation(root.invocation_id)), min(deadline, time.time() + 8))
                    ops = app.native_ownership.for_invocation(root.invocation_id)
                    facts['final_native_operations'] = ops
                    if lease is not None:
                        current = app.runtime.kernel.get(lease.execution_id)
                        row = app.store.get(root.invocation_id)
                        facts['final_execution'] = {'execution_id': current.execution_id,
                            'attempt': current.attempt, 'fence': current.fence,
                            'command_execution_id': (row.get('command') or {}).get('execution_id')}
                        facts['original_execution_unchanged'] = (
                            (current.execution_id, current.attempt, current.fence) ==
                            (lease.execution_id, lease.attempt, lease.fence) and
                            facts['final_execution']['command_execution_id'] == lease.execution_id)
                    else:
                        facts['original_execution_unchanged'] = False
                    exact = (original_operation is not None and len(ops) == 1 and
                        all(ops[0][k] == v for k, v in original_operation.items()))
                    receipt = None
                    if exact and ops[0]['state'] == 'cleaned':
                        # complete authenticates the guard receipt before persisting it;
                        # on replay it returns that immutable persisted receipt.
                        receipt = app.native_ownership.complete(ops[0]['operation_id'])
                    expected = None if original_operation is None else {**original_operation, 'tree_cleanup': 'confirmed'}
                    facts['exact_native_operation'] = exact
                    facts['authenticated_cleanup_receipt'] = receipt
                    receipt_valid = exact and receipt == expected and ops[0]['receipt'] == expected
                    part['cleanup'] = {'scope': 'parent_native_guard_only',
                        'status': 'passed' if receipt_valid else 'not_confirmed'}
                    if part['status'] == 'passed' and not (facts['original_execution_unchanged'] and exact):
                        part['status'] = 'failed'
                except Exception as exc:
                    part['cleanup'] = {'scope': 'parent_native_guard_only', 'status': 'not_confirmed',
                                       'exception_type': type(exc).__name__}
                    if part['status'] == 'passed':
                        part['status'] = 'failed'
    return {'status': 'passed' if all(results[k]['status'] == 'passed' and
                    results[k]['cleanup']['status'] == 'passed' for k in ('disabled', 'stop'))
            else ('failed' if any(results[k]['status'] == 'failed' for k in results) else 'not_run'),
            'scenarios': results}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--list', action='store_true')
    parser.add_argument('--case', choices=('stable', 'stale', 'disabled_and_stop'), action='append',
                        help='run only selected case; repeat to select multiple cases')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--opencode', default=os.environ.get('DISPATCHER_OPENCODE_EXECUTABLE', 'opencode'))
    parser.add_argument('--model')
    parser.add_argument('--provider-resources', type=Path)
    parser.add_argument('--seconds', type=int, default=360)
    args = parser.parse_args()
    if args.list:
        print('stable: live native parent, exact ordinary diagnostic, stable replay')
        print('stale: real parent artifact changes before gated admission')
        print('disabled_and_stop: disabled live parent and revoked pending diagnosis')
        return 0
    if not sys.flags.isolated:
        parser.error('invoke the installed candidate Python with -I')
    if args.output is None or not 60 <= args.seconds <= 900:
        parser.error('--output and --seconds between 60 and 900 are required')
    output = args.output.absolute()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    selected = args.case or ['stable', 'stale', 'disabled_and_stop']
    report = {'G17': {'status': 'not_run', 'reason': 'whole G17 includes other scenarios'}}
    for name in ('stable', 'stale', 'disabled_and_stop'):
        if name not in selected:
            report[name] = {'status': 'not_run', 'reason': 'not selected'}
            continue
        try:
            if name == 'disabled_and_stop':
                report[name] = disabled_and_stop(output, args.opencode, args.model, args.provider_resources, args.seconds)
            else:
                report[name] = scenario(output, args.opencode, args.model, args.provider_resources, args.seconds, name == 'stale')
        except Exception as exc:
            report[name] = {'status': 'failed', **failure_facts(exc)}
    (output / 'report.json').write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
    for key in ('stable', 'stale', 'disabled_and_stop', 'G17'):
        print(key, report[key]['status'])
    return 0 if all(report[key]['status'] == 'passed' for key in selected) else 1



if __name__ == '__main__':
    raise SystemExit(main())
