#!/usr/bin/env python3
"""Installed guarded native descendant-cancellation slice, not full G16 acceptance.

A send-return gate observes an actual worker upstream request write; its response
is held until the model itself calls agent_cancel. This places an in-flight
window and does not prove provider execution or provider-side cancellation.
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


def prompt(output, name, value):
    path = output / name
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        stream.write(value)
    return str(path)


def wait_for(predicate, end):
    while time.time() < end:
        result = predicate()
        if result:
            return result
        time.sleep(.05)
    return None


def safe_snapshot(value):
    """Emit only SDK identity and bounded execution facts, never request bodies."""
    if value is None:
        return None
    result = {k: value.get(k) for k in ('invocation_id', 'run_id', 'state', 'deadline', 'created',
        'frozen_budget', 'cancel_requested', 'command_execution_id', 'usage')}
    effect = value.get('effect')
    if effect is not None:
        result['effect'] = {k: effect.get(k) for k in ('effect_id', 'execution_id', 'lease_id',
            'attempt', 'fence', 'state', 'name', 'recovery_id', 'recovery_decision', 'resolved_at',
            'indeterminate_at', 'prepared_at', 'committed_at', 'revision')}
    result['execution'] = value.get('execution')
    result['finish_receipt'] = value.get('finish_receipt')
    result['native_operations'] = []
    for op in value.get('native_operations', []):
        facts = {k: op.get(k) for k in ('operation_id', 'invocation_id', 'execution_id', 'lease_id',
            'attempt', 'fence', 'effect_id', 'deadline', 'state')}
        receipt = op.get('receipt') or {}
        facts['receipt'] = {k: receipt.get(k) for k in ('operation_id', 'invocation_id', 'execution_id',
            'lease_id', 'attempt', 'fence', 'effect_id', 'deadline', 'tree_cleanup')}
        result['native_operations'].append(facts)
    return result


def safe_events(events):
    return [{k: (safe_snapshot(v) if k in ('before', 'after') else v)
             for k, v in event.items() if k in ('kind', 'agent', 'invocation_id', 'deadline', 'at',
                'caller', 'request_id', 'target_matches', 'status', 'error_code', 'gate',
                'lease', 'frozen_budget', 'before', 'after')}
            for event in events]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=180)
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300:
        parser.error('isolated interpreter and original per-Run budget 30..300 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
              'scope': 'actual model cancellation of an in-flight direct descendant; independent service Run',
              'run_scope': 'A successful controller invocation does not finish a Run with an unknown child; full G16 remains unaccepted.',
              'gate_scope': 'worker upstream HTTP request write returned before getresponse; provider processing is unknown',
              'retained_state': 'Private state may contain model sessions; report excludes credentials and provider bodies.'}
    app = None
    attempted = False
    release, sent = threading.Event(), threading.Event()
    lock = threading.Lock()
    events, observed = [], {'worker_requests': []}
    proxy_module = original_proxy = None
    stage = 'installed_origin'
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve()
        if (not Path(dispatcher_sdk.__file__).resolve().is_relative_to(expected)
                or version('dispatcher-sdk') != '0.8.3'):
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': dispatcher_sdk.__file__, 'interpreter': sys.executable,
                                      'version': version('dispatcher-sdk')}
        control = load('cancel_native_environment', 'verify_agent_control.py')
        helper = load('cancel_native_snapshots', 'verify_agent_mailbox_native.py')
        agents, native, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.opencode as proxy_module
        from dispatcher_sdk.agents.tools import ToolCallError
        original_proxy = proxy_module.MeteredProxy

        class ObservedProxy(original_proxy):
            def wait_io(self, function, *, connection=None):
                result = super().wait_io(function, connection=connection)
                code = getattr(function, '__code__', None)
                row = self.context.row
                if row['agent'] == 'worker' and code is not None and 'request' in code.co_names:
                    entered = time.monotonic()
                    request_event = {'invocation_id': row['invocation_id'], 'written_at': entered}
                    with lock:
                        if 'worker_send' not in observed:
                            observed['worker_send'] = {'invocation_id': row['invocation_id'],
                                                       'at': entered}
                            sent.set()
                        observed['worker_requests'].append(request_event)
                    # Gate every request, including concurrent/retried requests.
                    # Neither a slow controller nor cleanup gets a fresh budget.
                    end = entered + max(0, row['deadline'] - time.time())
                    reason = 'error'
                    try:
                        while True:
                            if release.is_set():
                                reason = 'released'
                                break
                            if self.context.cancelled():
                                reason = 'cancelled'
                                break
                            remaining = min(end - time.monotonic(), row['deadline'] - time.time())
                            if remaining <= 0:
                                reason = 'deadline'
                                break
                            release.wait(min(.05, remaining))
                    finally:
                        with lock:
                            request_event.update(released_at=time.monotonic(), release_reason=reason)
                return result

        class Adapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                with lock:
                    events.append({'kind': 'adapter_entry', 'agent': request.agent,
                                   'invocation_id': request.invocation_id, 'deadline': request.deadline,
                                   'at': time.monotonic(), 'lease': {k: getattr(context.kernel_context.lease, k)
                                       for k in ('execution_id', 'lease_id', 'attempt', 'fence')},
                                   'frozen_budget': context.row['config']['budget']})
                return native.execute(request, context)

        proxy_module.MeteredProxy = ObservedProxy
        controller_prompt = prompt(output, 'controller.txt',
            'Call agent_send with agent worker, input "Perform the assigned task", and request_id child-one. '
            'Use the invocation_id returned by that call exactly. Call agent_cancel with that invocation_id '
            'and request_id cancel-one. Do not invent a result. After the cancellation tool returns, '
            'publish artifact answer with value CANCEL_CONTROL_OK and reply exactly CANCEL_CONTROL_OK.')
        worker_prompt = prompt(output, 'worker.txt',
            'Complete the assigned task by replying exactly WORKER_DONE.')
        service_prompt = prompt(output, 'service.txt',
            'Reply exactly OTHER_OK. Do not add quotes or punctuation.')
        spec = agents.ApplicationSpec({
            'controller': {'trigger': {'mode': 'call'}, 'prompt': controller_prompt,
                'output': {'declared': {'answer': 'text'}, 'required': ['answer']}},
            'worker': {'trigger': {'mode': 'call'}, 'prompt': worker_prompt,
                'access': {'send': ['controller'], 'cancel': ['controller']}},
            'service': {'lifetime': 'service', 'trigger': {'mode': 'message'}, 'prompt': service_prompt},
        }, defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                     'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        tool = app.coordination.tool

        def observed_tool(caller, name, arguments):
            if caller.row['agent'] != 'controller' or name not in {'agent_send', 'agent_cancel'}:
                return tool(caller, name, arguments)
            item = {'kind': name, 'caller': caller.row['invocation_id'], 'at': time.monotonic(),
                    'request_id': arguments.get('request_id') if arguments.get('request_id') in
                        {'child-one', 'cancel-one'} else 'unexpected'}
            with lock:
                events.append(item)
            if name == 'agent_cancel':
                item['target_matches'] = (isinstance(observed.get('child_id'), str)
                    and arguments.get('invocation_id') == observed['child_id'])
                try:
                    if item['target_matches']:
                        child = app.invocation(observed['child_id'])
                        item['before'] = helper.snapshot(app, child)
                    response = tool(caller, name, arguments)
                    item['status'] = response.get('status') if response.get('status') in {
                        'applied', 'requested', 'unknown', 'superseded'} else 'unexpected'
                    if item['target_matches']:
                        item['after'] = helper.snapshot(app, child)
                    return response
                except ToolCallError as exc:
                    item['error_code'] = 'tool_error'
                    raise
                finally:
                    release.set()
            response = tool(caller, name, arguments)
            observed['child_id'] = response.get('invocation_id')
            admitted = app.store.get(observed['child_id'])
            observed['child_original'] = {k: admitted[k] for k in
                ('invocation_id', 'run_id', 'deadline')}
            observed['child_original']['frozen_budget'] = admitted['config']['budget']
            if not sent.wait(max(0, caller.row['deadline'] - time.time())):
                item['gate'] = 'worker_upstream_not_observed'
                raise ToolCallError('worker_upstream_not_observed')
            item['gate'] = 'worker_request_written'
            return response

        app.coordination.tool = observed_tool
        stage = 'controller'
        controller = app.controller({}, request_id='controller-root')
        root_original = app.store.get(controller.invocation_id)
        attempted = True
        stage = 'control_result'
        try:
            result = controller.wait(args.budget + 5)
        except Exception as exc:
            result = None
            report['controller_wait_error'] = type(exc).__name__
        child_id = observed.get('child_id')
        if not child_id:
            raise RuntimeError('child admission was not observed')
        child = app.invocation(child_id)
        stage = 'independent_service'
        other = app.service({}, request_id='independent-service', session_key='other')
        other_original = app.store.get(other.invocation_id)
        other_result = other.run.wait(args.budget + 5)
        # Supported host reconciliation keeps both original Run deadlines.
        stage = 'original_run_outcome'
        run_outcome = {'state': 'not_observed'}
        remaining = root_original['deadline'] - time.time()
        if remaining > 0:
            try:
                controller.run.wait(min(20, remaining))
                run_outcome = {'state': 'returned'}
            except Exception as exc:
                state = getattr(exc, 'snapshot', {}).get('state')
                run_outcome = {'state': state if state in {'failed', 'cancelled', 'recovery_required'}
                               else 'unknown', 'error_type': type(exc).__name__}
        stage = 'settlement'
        end = min(time.time() + 20, root_original['deadline'], other_original['deadline'])
        def snapshots_ready():
            app._pump()
            c, w, o = (helper.snapshot(app, item) for item in (controller, child, other))
            driver = app.coordination.snapshot(controller.run.run_id)
            outcome_ready = ((w['state'] == 'recovery_required' and driver is not None
                              and driver.state in {'failed', 'recovery_required'})
                             or (w['state'] == 'cancelled' and bool(c['finish_receipt'])))
            return ((c, w, o) if helper.cleanup_exact(w) and helper.cleanup_exact(c)
                    and o['finish_receipt'] and outcome_ready else None)
        snapshots = wait_for(snapshots_ready, end)
        if snapshots is None:
            snapshots = tuple(helper.snapshot(app, item) for item in (controller, child, other))
        root, worker, independent = snapshots
        cancellation = [event for event in events if event['kind'] == 'agent_cancel']
        sends = [event for event in events if event['kind'] == 'agent_send']
        effect = app.runtime.kernel.get_effect('control-admit:' + controller.invocation_id + ':cancel-one')
        child_row = app.store.get(child_id)
        driver = app.coordination.snapshot(controller.run.run_id)
        report.update(snapshots=[safe_snapshot(item) for item in snapshots], events=safe_events(events), observed=observed,
                      original_run_outcome=run_outcome,
                      coordination_state=None if driver is None else driver.state,
                      control_effect={k: getattr(effect, k) for k in ('effect_id', 'execution_id', 'lease_id',
                          'attempt', 'fence', 'state', 'name', 'committed_at', 'recovery_id',
                          'recovery_decision', 'resolved_at', 'indeterminate_at')},
                      originals={controller.invocation_id: {k: root_original[k] for k in ('invocation_id', 'run_id', 'created', 'deadline')},
                                 other.invocation_id: {k: other_original[k] for k in ('invocation_id', 'run_id', 'created', 'deadline')}})
        before = cancellation[0].get('before') if len(cancellation) == 1 else None
        with lock:
            worker_requests = [dict(item) for item in observed['worker_requests']]
            report['observed'] = {**observed, 'worker_requests': worker_requests,
                                  'worker_request_count': len(worker_requests)}
        identity_fields = ('execution_id', 'lease_id', 'attempt', 'fence')
        entries = [event for event in events if event['kind'] == 'adapter_entry']
        expected_entries = {controller.invocation_id: root, child_id: worker, other.invocation_id: independent}
        def entry_matches(entry):
            snap = expected_entries.get(entry['invocation_id'])
            return bool(snap and snap['effect'] and snap['execution']
                and entry['deadline'] == snap['deadline'] and entry['frozen_budget'] == snap['frozen_budget']
                and all(entry['lease'][k] == snap['effect'][k] for k in identity_fields)
                and all(entry['lease'][k] == snap['execution'][k] for k in ('execution_id', 'attempt', 'fence')))
        def within_budget(snap):
            return all(0 <= snap['usage'][unit]['spent'] <= snap['frozen_budget'][unit]
                       for unit in ('agent_calls', 'model_turns'))
        report['checks'] = {
            'actual_send_then_model_cancel': len(sends) == len(cancellation) == 1
                and sends[0]['request_id'] == 'child-one' and sends[0]['gate'] == 'worker_request_written'
                and cancellation[0]['request_id'] == 'cancel-one' and cancellation[0]['target_matches']
                and cancellation[0].get('status') == 'applied' and sends[0]['at'] < cancellation[0]['at'],
            'worker_actual_request_before_cancel': observed.get('worker_send', {}).get('invocation_id') == child_id
                and observed['worker_send']['at'] < cancellation[0]['at'] if len(cancellation) == 1 else False,
            'all_worker_request_gates_settled': bool(worker_requests) and all(
                item['invocation_id'] == child_id and item.get('release_reason') in {'released', 'cancelled'}
                and item.get('released_at', 0) >= item['written_at'] for item in worker_requests),
            'worker_running_before_cancel': bool(before and before['execution'] and before['effect']
                and before['execution']['state'] == 'running' and before['effect']['state'] == 'performing'
                and all(before['effect'][k] == before['execution'][k] for k in ('execution_id', 'attempt', 'fence'))),
            'exact_descendant_scope': child_row['parent_invocation_id'] == controller.invocation_id
                and child_row['root_invocation_id'] == controller.invocation_id
                and child_row['run_id'] == root['run_id'] and child_row['problem_id'] == root_original['problem_id']
                and worker['cancel_requested'] and not root['cancel_requested'] and not independent['cancel_requested']
                and independent['run_id'] != root['run_id'],
            'original_frozen_deadlines_and_budgets': root['deadline'] == root_original['deadline']
                and worker['deadline'] == observed['child_original']['deadline']
                and worker['frozen_budget'] == observed['child_original']['frozen_budget']
                and worker['deadline'] <= root['deadline'] and independent['deadline'] == other_original['deadline']
                and root['frozen_budget'] == root_original['config']['budget']
                and independent['frozen_budget'] == other_original['config']['budget']
                and root['usage']['agent_calls']['spent'] == 2 and independent['usage']['agent_calls']['spent'] == 1
                and root['usage']['model_turns']['spent'] > 0 and independent['usage']['model_turns']['spent'] > 0,
            'all_entries_exact_and_unique': len(entries) == 3
                and {item['invocation_id'] for item in entries} == set(expected_entries)
                and all(entry_matches(item) for item in entries)
                and all(within_budget(item) for item in snapshots),
            'controller_ordinary_sdk_completion': helper.cleanup_exact(root)
                and root['state'] == 'succeeded' and root['execution']['state'] == 'succeeded'
                and root['effect']['state'] == 'committed' and root['effect']['name'] == 'agent.runtime'
                and root['effect']['request'] == {'invocation_id': controller.invocation_id}
                and all(root['effect'][key] is None for key in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')),
            'original_run_cancellation_outcome': (
                worker['state'] == 'recovery_required'
                and run_outcome['state'] == 'recovery_required'
                and worker['execution']['state'] == 'recovery_required'
                and worker['effect']['state'] in {'performing', 'indeterminate'}
                and driver is not None and driver.state in {'failed', 'recovery_required'}
                and root['finish_receipt'] is None
            ) or (
                worker['state'] == 'cancelled' and run_outcome['state'] in {'failed', 'cancelled'}
                and bool(root['finish_receipt'])
                and root['finish_receipt']['run_id'] == root['run_id']
                and root['finish_receipt']['command_id'] == 'finish:' + controller.invocation_id
                and root['finish_receipt']['state'] in {'failed', 'cancelled'}
            ),
            'ordinary_control_receipt': effect.state == 'committed' and effect.name == 'agent.control.admission'
                and effect.request == {'operation': 'cancel', 'target': child_id, 'request_id': 'cancel-one'}
                and effect.response == {'status': 'requested'} and effect.committed_at is not None
                and all(getattr(effect, k) is None for k in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
                and all(getattr(effect, k) == root['effect'][k] for k in identity_fields),
            'worker_exact_native_cleanup': helper.cleanup_exact(worker)
                and before is not None and all(before['effect'][k] == worker['effect'][k] for k in identity_fields)
                and before['deadline'] == worker['deadline'] and before['frozen_budget'] == worker['frozen_budget']
                and before['effect']['name'] == worker['effect']['name'] == 'agent.runtime'
                and before['effect']['request'] == worker['effect']['request'] == {'invocation_id': child_id}
                and worker['state'] in ('cancelled', 'recovery_required'),
            'independent_service_normal_completion': other_result == 'OTHER_OK' and helper.ordinary_success(independent),
            'controller_actual_output': result == 'CANCEL_CONTROL_OK'
                and app.store.artifacts(controller.invocation_id) == {'answer': 'CANCEL_CONTROL_OK'},
        }
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report.update(status='failed' if attempted else 'not_run', stage=stage, error_type=type(exc).__name__,
                      events=safe_events(events), observed=observed)
        if app is not None:
            report['partial'] = []
            for item in (locals().get('controller'), locals().get('child'), locals().get('other')):
                if item is not None:
                    try:
                        report['partial'].append(safe_snapshot(helper.snapshot(app, item)))
                    except Exception as error:
                        report['partial'].append({'invocation_id': item.invocation_id, 'error_type': type(error).__name__})
    finally:
        release.set()
        if proxy_module is not None and original_proxy is not None:
            proxy_module.MeteredProxy = original_proxy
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
