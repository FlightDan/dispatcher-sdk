#!/usr/bin/env python3
"""Installed native host parent cancellation with a running descendant.

The parent tool-response and child upstream-write gates place the window only.
An upstream write does not establish provider completion or cancellation.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import traceback
import time


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def is_control_lock_admission_timeout(error):
    # This marker is raised before yielding the read's control lock. Never
    # retry arbitrary transaction/body timeouts or budget/identity failures.
    from dispatcher_sdk.execution_kernel.errors import _ControlAdmissionTimeout
    return (type(error) in (TimeoutError, _ControlAdmissionTimeout)
            and str(error) == 'Kernel control lock admission timed out')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=180)
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300:
        parser.error('isolated Python and original per-Run budget 30..300 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
        'scope': 'public parent cancellation of an active native descendant and independent service Run',
        'limitations': ['test gates place the timing window', 'upstream write does not prove provider execution or cancellation',
                        'private state may contain model sessions; report excludes provider bodies and credentials']}
    app = None
    opencode = original_proxy = None
    release = threading.Event()
    release_service = threading.Event()
    admitted, child_written, service_written = threading.Event(), threading.Event(), threading.Event()
    lock = threading.Lock()
    observed = {'entries': [], 'writes': [], 'tool_calls': []}
    attempted = False
    stage = 'provenance'
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve(strict=True)
        origin = Path(dispatcher_sdk.__file__).resolve()
        if not expected.is_dir() or not origin.is_relative_to(expected) or version('dispatcher-sdk') != '0.8.0':
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': str(origin), 'version': version('dispatcher-sdk'),
                                      'interpreter': sys.executable}
        control = load('parent_cancel_environment', 'verify_agent_control.py')
        helper = load('parent_cancel_snapshots', 'verify_agent_mailbox_native.py')
        safe = load('parent_cancel_safe', 'verify_agent_cancel_native.py')
        agents, native, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.opencode as opencode
        original_proxy = opencode.MeteredProxy
        class ObservedProxy(original_proxy):
            def wait_io(self, function, *, connection=None):
                value = super().wait_io(function, connection=connection)
                code = getattr(function, '__code__', None)
                if self.context.row['agent'] in {'worker', 'service'} and code is not None and 'request' in code.co_names:
                    row = self.context.row
                    with lock:
                        observed['writes'].append({'invocation_id': row['invocation_id'], 'agent': row['agent'], 'at': time.monotonic()})
                    gate = release if row['agent'] == 'worker' else release_service
                    (child_written if row['agent'] == 'worker' else service_written).set()
                    while not gate.is_set() and not self.context.cancelled():
                        remaining = row['deadline'] - time.time()
                        if remaining <= 0:
                            break
                        gate.wait(min(.05, remaining))
                return value
        class Adapter:
            @property
            def host_tools_revision(self): return native.host_tools_revision
            def capabilities(self): return native.capabilities()
            def validate_configuration(self, config): return native.validate_configuration(config)
            def execute(self, request, context):
                lease = context.kernel_context.lease
                with lock:
                    observed['entries'].append({'invocation_id': request.invocation_id, 'agent': request.agent,
                        'deadline': request.deadline, 'frozen_budget': context.row['config']['budget'],
                        'execution_id': lease.execution_id, 'lease_id': lease.lease_id,
                        'attempt': lease.attempt, 'fence': lease.fence, 'budget': context.kernel_context.budget.to_dict()})
                return native.execute(request, context)
        opencode.MeteredProxy = ObservedProxy
        def prompt(name, text):
            path = output / name
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
                stream.write(text)
            return str(path)
        spec = agents.ApplicationSpec({
            'parent': {'trigger': {'mode': 'call'}, 'prompt': prompt('parent.txt',
                'Call dispatcher_agent_send with agent worker, input "Perform the assigned task", '
                'and request_id child-one. Then reply exactly PARENT_DONE.')},
            'worker': {'trigger': {'mode': 'call'}, 'prompt': prompt('worker.txt',
                'Reply exactly WORKER_DONE.'), 'access': {'send': ['parent']}},
            'service': {'lifetime': 'service', 'trigger': {'mode': 'message'},
                'prompt': prompt('service.txt', 'Reply exactly OTHER_OK without punctuation.')}},
            defaults={'runtime': {'model': model}, 'concurrency': {'application': 3},
                      'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        tool = app.coordination.tool
        def observed_tool(caller, name, arguments):
            if caller.row['agent'] != 'parent' or name != 'agent_send':
                return tool(caller, name, arguments)
            response = tool(caller, name, arguments)
            item = {'caller': caller.row['invocation_id'], 'request_id_valid': arguments.get('request_id') == 'child-one',
                    'target_valid': arguments.get('agent') == 'worker', 'child_id': response.get('invocation_id'),
                    'at': time.monotonic()}
            with lock:
                observed['tool_calls'].append(item)
            admitted.set()
            while not release.is_set() and not caller.cancelled():
                remaining = caller.row['deadline'] - time.time()
                if remaining <= 0:
                    break
                release.wait(min(.05, remaining))
            return response
        app.coordination.tool = observed_tool
        stage = 'parent_admission'
        parent = app.parent({}, request_id='parent-root')
        attempted = True
        parent_original = app.store.get(parent.invocation_id)
        def remaining(row):
            return max(0., row['deadline'] - time.time())
        if not admitted.wait(remaining(parent_original)) or not child_written.wait(remaining(parent_original)):
            raise TimeoutError('original parent deadline reached before child request write')
        with lock:
            tool_calls = list(observed['tool_calls'])
        if len(tool_calls) != 1 or not tool_calls[0]['child_id']:
            raise RuntimeError('expected one admitted child')
        child = app.invocation(tool_calls[0]['child_id'])
        child_original = app.store.get(child.invocation_id)
        stage = 'independent_service'
        other = app.service({}, request_id='independent-service', session_key='other')
        other_original = app.store.get(other.invocation_id)
        wait_remaining = min(remaining(other_original), remaining(parent_original))
        if wait_remaining <= 0:
            raise TimeoutError('original deadline elapsed before independent completion')
        if not service_written.wait(wait_remaining):
            raise TimeoutError('original deadline elapsed before independent request write')
        before_parent, before_child, before_service = (helper.snapshot(app, i) for i in (parent, child, other))
        controller = app.store.controller(parent.run.run_id)
        controller_before = app.runtime.kernel.get(controller['command']['execution_id'])
        service_controller = app.store.controller(other.run.run_id)
        service_controller_before = app.runtime.kernel.get(service_controller['command']['execution_id'])
        observations = report['deadline_observations'] = {}
        report['deadline_evidence'] = {}
        report['deadline_checks'] = {name: False for name in
            ('controller', 'parent', 'child', 'service_controller', 'service')}
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
        def read_deadline(name, command, deadline):
            item = observations[name] = {'count': 0, 'first': None, 'last': None, 'steps': {}}
            cutoff = min(parent_original['deadline'], other_original['deadline'])
            def step(kind, operation):
                summary = item['steps'].setdefault(kind, {'count': 0, 'first': None, 'last': None})
                event = {'begin': time.monotonic(), 'end': None, 'error_type': None,
                         'known_error': None, 'frames': []}
                summary['count'] += 1
                if summary['first'] is None:
                    summary['first'] = event
                summary['last'] = event
                try:
                    return operation()
                except Exception as exc:
                    event['error_type'] = type(exc).__name__
                    if is_control_lock_admission_timeout(exc):
                        event['known_error'] = 'kernel_control_lock_admission_timeout'
                    event['frames'] = [{'file': Path(frame.filename).name, 'line': frame.lineno,
                                        'function': frame.name}
                                       for frame in traceback.extract_tb(exc.__traceback__)]
                    raise
                finally:
                    event['end'] = time.monotonic()
            if time.time() >= cutoff:
                raise TimeoutError('original deadline reached while reading SDK deadline evidence')
            # get() has no timeout argument; its failures are not retried.
            execution = step('get', lambda: app.runtime.kernel.get(command['execution_id']))
            while True:
                remaining_time = cutoff - time.time()
                if remaining_time <= 0:
                    raise TimeoutError('original deadline reached while reading SDK deadline evidence')
                try:
                    limits = step('get_execution_limits', lambda: app.runtime.kernel.get_execution_limits(
                        command['execution_id'], timeout_seconds=min(.1, remaining_time)))
                except TimeoutError as exc:
                    if not is_control_lock_admission_timeout(exc):
                        raise
                    remaining_time = cutoff - time.time()
                    if remaining_time <= 0:
                        raise TimeoutError('original deadline reached while reading SDK deadline evidence') from exc
                    time.sleep(min(.01, remaining_time))
                    continue
                facts = {'execution_id': command['execution_id'], 'attempt': execution.attempt,
                         'fence': execution.fence, 'agent_deadline': deadline,
                         'frozen_command_deadline': command.get('deadline_at'),
                         'sdk_command_deadline': execution.command.deadline_at, 'limits': limits}
                item['count'] += 1
                if item['first'] is None:
                    item['first'] = facts
                item['last'] = facts
                report['deadline_evidence'][name] = facts
                if time.time() >= cutoff:
                    raise TimeoutError('original deadline reached while reading SDK deadline evidence')
                limits = limits or {}
                envelope = BudgetEnvelope.from_dict(limits['envelope']) if limits.get('envelope') else None
                constraints = [] if envelope is None else list(envelope.constraints)
                matches = [c for c in constraints if c.origin_id == 'command:' + command['execution_id']]
                structural = (limits.get('execution_id') == command['execution_id']
                    and limits.get('entry_attempt') == execution.attempt
                    and limits.get('entry_fence') == execution.fence
                    and execution.command.to_dict() == command
                    and command.get('deadline_at') == execution.command.deadline_at == deadline
                    and constraints and min(c.work_deadline_at for c in constraints) <= deadline
                    and len(matches) == 1 and matches[0].source == 'tool' and matches[0].deadline_at == deadline)
                valid = bool(structural and limits.get('clock_status') == 'trusted')
                report['deadline_checks'][name] = valid
                if valid:
                    return facts, True
                if not (structural and limits.get('clock_status') == 'unknown'
                        and limits.get('clock_unknown_reason') == 'budget_clock_sample_unresolved:sampling'):
                    raise RuntimeError('invalid SDK deadline evidence')
                remaining_time = cutoff - time.time()
                if remaining_time <= 0:
                    raise TimeoutError('original deadline reached while reading SDK deadline evidence')
                time.sleep(min(.01, remaining_time))
        controller_facts, controller_budget_ok = read_deadline('controller', controller['command'], parent_original['deadline'])
        controller_limits = controller_facts['limits']
        parent_facts, parent_budget_ok = read_deadline('parent', app.store.get(parent.invocation_id)['command'], parent_original['deadline'])
        child_facts, child_budget_ok = read_deadline('child', app.store.get(child.invocation_id)['command'], child_original['deadline'])
        service_controller_facts, service_controller_budget_ok = read_deadline(
            'service_controller', service_controller['command'], other_original['deadline'])
        other_facts, other_budget_ok = read_deadline('service', app.store.get(other.invocation_id)['command'], other_original['deadline'])
        with lock:
            before_entries = list(observed['entries'])
            before_writes = list(observed['writes'])
        stage = 'public_parent_cancel'
        if remaining(parent_original) <= 0:
            raise TimeoutError('original parent deadline elapsed before cancellation')
        cancel_at = time.monotonic()
        try:
            parent.cancel()
            cancel_returned = True
            service_at_cancel_return = helper.snapshot(app, other)
        finally:
            release.set()
            release_service.set()
        wait_remaining = min(remaining(other_original), remaining(parent_original))
        if wait_remaining <= 0:
            raise TimeoutError('original deadline elapsed before independent completion')
        other_value = other.run.wait(wait_remaining)
        independent = helper.snapshot(app, other)
        end = min(parent_original['deadline'], other_original['deadline'])
        snapshots = None
        while time.time() < end:
            parent_after, child_after = (helper.snapshot(app, i) for i in (parent, child))
            if (parent_after['state'] in {'cancelled', 'recovery_required', 'failed'} and
                child_after['state'] in {'cancelled', 'recovery_required'} and
                helper.cleanup_exact(parent_after) and helper.cleanup_exact(child_after)):
                snapshots = parent_after, child_after
                break
            time.sleep(.05)
        if snapshots is None:
            raise TimeoutError('original deadline reached before exact cleanup evidence')
        parent_after, child_after = snapshots
        controller_after = app.runtime.kernel.get(controller['command']['execution_id'])
        child_row = app.store.get(child.invocation_id)
        with lock:
            entries, writes = list(observed['entries']), list(observed['writes'])
        identity_keys = ('execution_id', 'lease_id', 'attempt', 'fence')
        def same_effect(a, b):
            return (a['effect'] is not None and b['effect'] is not None and
                all(a['effect'][k] == b['effect'][k] for k in ('effect_id', *identity_keys)) and
                a['effect']['name'] == b['effect']['name'] == 'agent.runtime' and
                a['effect']['request'] == b['effect']['request'] == {'invocation_id': a['invocation_id']})
        def within(snap):
            return all(0 <= snap['usage'][k]['spent'] <= snap['frozen_budget'][k] for k in ('agent_calls', 'model_turns'))
        checks = report['checks']
        checks['actual_send_and_running_child'] = (len(tool_calls) == 1 and tool_calls[0]['caller'] == parent.invocation_id
            and tool_calls[0]['request_id_valid'] and tool_calls[0]['target_valid'] and before_writes
            and any(w['invocation_id'] == child.invocation_id and w['at'] < cancel_at for w in before_writes)
            and before_parent['execution']['state'] == before_child['execution']['state'] == 'running'
            and before_parent['effect']['state'] == before_child['effect']['state'] == 'performing')
        checks['public_cancel_propagated'] = (cancel_returned and parent_after['cancel_requested'] and child_after['cancel_requested']
            and child_row['parent_invocation_id'] == child_row['root_invocation_id'] == parent.invocation_id
            and child_row['run_id'] == parent.run.run_id and child_row['problem_id'] == parent_original['problem_id']
            and parent_after['state'] in {'cancelled', 'failed', 'recovery_required'}
            and child_after['state'] in {'cancelled', 'recovery_required'}
            and not independent['cancel_requested'] and independent['run_id'] != parent.run.run_id)
        checks['exact_original_effects_and_cleanup'] = (same_effect(before_parent, parent_after)
            and same_effect(before_child, child_after) and helper.cleanup_exact(parent_after) and helper.cleanup_exact(child_after)
            and all(parent_after['effect'][k] is None and child_after['effect'][k] is None
                    for k in ('recovery_id', 'recovery_decision', 'resolved_at')))
        def entry_matches(snap):
            matches = [entry for entry in entries if entry['invocation_id'] == snap['invocation_id']]
            return (len(matches) == 1 and matches[0]['deadline'] == snap['deadline']
                    and matches[0]['frozen_budget'] == snap['frozen_budget']
                    and all(matches[0][key] == snap['effect'][key] for key in identity_keys)
                    and all(matches[0][key] == snap['execution'][key]
                            for key in ('execution_id', 'attempt', 'fence')))
        checks['entry_identity'] = all(entry_matches(s) for s in (parent_after, child_after, independent))
        checks['no_descendant_restart'] = (len(entries) == len(before_entries) == 3 and entries == before_entries
            and sum(e['invocation_id'] == child.invocation_id for e in entries) == 1
            and [w for w in writes if w['agent'] == 'worker'] == [w for w in before_writes if w['agent'] == 'worker'])
        checks['original_deadlines_and_budget'] = (all(a['deadline'] == b['deadline'] and a['frozen_budget'] == b['frozen_budget']
            and a['invocation_id'] == b['invocation_id'] and a['run_id'] == b['run_id']
            for a,b in ((before_parent,parent_after),(before_child,child_after),(before_service,independent)))
            and parent_after['deadline'] == parent_original['deadline'] and child_after['deadline'] == child_original['deadline']
            and child_after['deadline'] <= parent_after['deadline'] and independent['deadline'] == other_original['deadline']
            and all(within(s) for s in (parent_after, child_after, independent))
            and all(all(s['frozen_budget'][key] == value for key, value in
                        {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}.items())
                    for s in (parent_after, child_after, independent))
            and all(b['usage'][k]['spent'] >= a['usage'][k]['spent']
                    for a, b in ((before_parent, parent_after), (before_child, child_after), (before_service, independent))
                    for k in ('agent_calls', 'model_turns'))
            and all((controller_budget_ok, parent_budget_ok, child_budget_ok, service_controller_budget_ok, other_budget_ok)))
        checks['exact_agent_call_charges'] = (all(s['usage']['agent_calls']['spent'] == 2
            for s in (before_parent, before_child, parent_after, child_after))
            and before_service['usage']['agent_calls']['spent'] == independent['usage']['agent_calls']['spent'] == 1)
        checks['controller_identity_and_limits'] = (controller_before.state == 'running' and controller_before.lease is not None
            and controller_before.lease.execution_id == controller_before.execution_id
            and (controller_before.lease.attempt, controller_before.lease.fence) == (controller_before.attempt, controller_before.fence)
            and controller_before.execution_id == controller_after.execution_id
            and (controller_before.attempt, controller_before.fence) == (controller_after.attempt, controller_after.fence)
            and controller_before.command.deadline_at == parent_original['deadline'] and controller_limits is not None
            and controller_limits['entry_attempt'] == controller_before.attempt and controller_limits['entry_fence'] == controller_before.fence)
        controller_tuple = (controller_before.execution_id, controller_before.attempt, controller_before.fence)
        service_controller_tuple = (service_controller_before.execution_id, service_controller_before.attempt, service_controller_before.fence)
        def parent_tuple(facts):
            limits = facts['limits']
            return (limits['parent_execution_id'], limits['parent_attempt'], limits['parent_fence'])
        checks['original_controller_bindings'] = (parent_tuple(parent_facts) == controller_tuple
            and parent_tuple(child_facts) == controller_tuple
            and service_controller_before.state == 'running' and service_controller_before.lease is not None
            and parent_tuple(other_facts) == service_controller_tuple
            and service_controller_before.execution_id != controller_before.execution_id)
        checks['independent_service'] = (before_service['execution']['state'] == 'running'
            and before_service['effect']['state'] == 'performing' and not before_service['cancel_requested']
            and any(w['invocation_id'] == other.invocation_id and w['at'] < cancel_at for w in before_writes)
            and service_at_cancel_return['execution']['state'] == 'running'
            and service_at_cancel_return['effect']['state'] == 'performing'
            and not service_at_cancel_return['cancel_requested']
            and same_effect(before_service, service_at_cancel_return)
            and same_effect(before_service, independent) and not independent['cancel_requested'] and other_value == 'OTHER_OK' and helper.ordinary_success(independent)
            and app.store.get(other.invocation_id)['result']['value']['metadata'].get('opencode_version') == '1.18.32')
        checks['postsend_unknown_is_honest'] = (child_after['state'] == 'recovery_required'
            and child_after['execution']['state'] == 'recovery_required'
            and child_after['effect']['state'] == 'indeterminate')
        report.update(before=[safe.safe_snapshot(s) for s in (before_parent,before_child,before_service)],
            after=[safe.safe_snapshot(s) for s in (parent_after,child_after,independent)],
            service_at_cancel_return=safe.safe_snapshot(service_at_cancel_return), observed=observed,
            controller={'execution_id': controller_before.execution_id, 'attempt': controller_before.attempt,
                        'fence': controller_before.fence, 'lease_id': None if controller_before.lease is None else controller_before.lease.lease_id,
                        'deadline': controller_before.command.deadline_at})
        report['status'] = 'passed' if all(checks.values()) else 'failed'
    except Exception as exc:
        report.update(status='failed' if attempted else 'not_run', stage=stage, error_type=type(exc).__name__,
            error_frames=[{'file': Path(frame.filename).name, 'line': frame.lineno, 'function': frame.name}
                          for frame in traceback.extract_tb(exc.__traceback__)], observed=observed)
    finally:
        release.set()
        release_service.set()
        if opencode is not None and original_proxy is not None:
            opencode.MeteredProxy = original_proxy
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
                if report['status'] == 'passed':
                    with lock:
                        stable_after_close = (observed['entries'] == entries and
                            [w for w in observed['writes'] if w['agent'] == 'worker'] ==
                            [w for w in writes if w['agent'] == 'worker'])
                    report['checks']['no_late_native_restart'] = stable_after_close
                    if not stable_after_close:
                        report['status'] = 'failed'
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
