#!/usr/bin/env python3
"""Installed guarded native slice: self-denial and global service resume/replay.

This does not establish active descendant cancellation, arbitrary crash windows,
provider exactly-once behavior, or full G16/platform acceptance.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import time


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def private_prompt(output, name, content):
    path = output / name
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        stream.write(content)
    return str(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=240)
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300:
        parser.error('isolated interpreter and original per-Run budget 30..300 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
              'scope': 'global service admission resume, exact replay and self-denial only',
              'retained_state': 'Private native test state may contain model session data; report omits credentials and provider bodies.'}
    app = None
    invoked = False
    entries, projections, tool_events, invocations = [], [], [], []
    originals = {}
    stage = 'installed_origin'
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve()
        if (not Path(dispatcher_sdk.__file__).resolve().is_relative_to(expected)
                or version('dispatcher-sdk') != '0.8.1'):
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': dispatcher_sdk.__file__, 'interpreter': sys.executable,
                                      'version': version('dispatcher-sdk')}
        control = load('controls_environment', 'verify_agent_control.py')
        helper = load('controls_snapshots', 'verify_agent_mailbox_native.py')
        agents, native, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)

        class Adapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                entries.append({'agent': request.agent, 'invocation_id': request.invocation_id,
                    'deadline': request.deadline, 'session_id': request.session_id,
                    'workspace': str(request.workspace), 'state_dir': str(request.state_dir)})
                return native.execute(request, context)

        service_prompt = private_prompt(output, 'service.txt',
            'Reply exactly SERVICE_OK. Do not quote it or add punctuation.')
        controller_prompt = private_prompt(output, 'controller.txt',
            'Perform these SDK tool operations in order. Call agent_context to obtain your invocation_id. '
            'Call agent_cancel using your own invocation_id and request_id self-denied; this MUST be denied, '
            'and you must continue after that expected denial. Call agent_resume with agent service and '
            'request_id resume-once. Repeat that exact agent_resume request, including its request_id. '
            'Then call agent_resume with agent service and a NEW request_id resume-final. '
            'All three resume responses must have status applied. Publish the text CONTROL_OK as artifact '
            'answer using artifact_publish, then reply exactly CONTROL_OK. Do not invent tool results.')
        spec = agents.ApplicationSpec({
            'service': {'lifetime': 'service', 'trigger': {'mode': 'message'},
                'prompt': service_prompt, 'access': {'resume': ['controller']}},
            'controller': {'trigger': {'mode': 'call'}, 'prompt': controller_prompt,
                'output': {'declared': {'answer': 'text'}, 'required': ['answer']}},
        }, defaults={'runtime': {'model': model},
                     'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=Adapter())
        def remember(invocation):
            invocations.append(invocation)
            row = app.store.get(invocation.invocation_id)
            originals[invocation.invocation_id] = {key: row[key] for key in
                ('invocation_id', 'run_id', 'created', 'deadline')}
            originals[invocation.invocation_id]['frozen_budget'] = row['config']['budget']
        from dispatcher_sdk.agents.tools import ToolCallError
        original_tool = app.coordination.tool
        def observed_tool(caller, name, arguments):
            if name not in {'agent_cancel', 'agent_resume'}:
                return original_tool(caller, name, arguments)
            item = {'caller_invocation_id': caller.row['invocation_id'], 'tool': name,
                'request_kind': arguments.get('request_id') if arguments.get('request_id') in
                    {'self-denied', 'resume-once', 'resume-final'} else 'unexpected',
                'target_is_self': arguments.get('invocation_id') == caller.row['invocation_id'],
                'target_is_service': arguments.get('agent') == 'service'}
            if len(tool_events) < 32:
                tool_events.append(item)
            else:
                report['tool_event_overflow'] = True
            try:
                response = original_tool(caller, name, arguments)
                item['status'] = response.get('status')
                return response
            except ToolCallError as error:
                item['error_code'] = error.code
                raise
        app.coordination.tool = observed_tool
        stage = 'first_service'
        first = app.service('first', request_id='service-first', session_key='A')
        remember(first)
        invoked = True
        first_result = first.run.wait(args.budget + 10)
        stopped = app.stop_service('service', mode='drain')
        original_project = app.control_operations.project

        def observed_project(caller, request_id, **kwargs):
            state = original_project(caller, request_id, **kwargs)
            if request_id == 'resume-once':
                effect = app.runtime.kernel.get_effect('control-admit:' + caller + ':' + request_id)
                item = {'state': state, 'effect_revision': effect.revision,
                        'before_host_stop': app.service_status('service')}
                if not projections and state == 'applied':
                    item['host_stop'] = app.stop_service('service', mode='drain')
                projections.append(item)
            return state

        app.control_operations.project = observed_project
        stage = 'controller'
        controller = app.controller({}, request_id='controller')
        remember(controller)
        controller_result = controller.run.wait(args.budget + 10)
        reopened_status = app.service_status('service')
        stage = 'second_service'
        second = app.service('second', request_id='service-second', session_key='A')
        remember(second)
        second_result = second.run.wait(args.budget + 10)
        # Runtime success precedes its final Run receipt by a small host-pump
        # interval. Preserve the same invocation budget; this is read-only wait.
        until = time.monotonic() + 10
        snapshots = [helper.snapshot(app, item) for item in (first, controller, second)]
        while any(item['finish_receipt'] is None for item in snapshots) and time.monotonic() < until:
            time.sleep(.05)
            snapshots = [helper.snapshot(app, item) for item in (first, controller, second)]
        effects = [app.runtime.kernel.get_effect('control-admit:' + controller.invocation_id + ':' + name)
                   for name in ('resume-once', 'resume-final')]
        try:
            app.runtime.kernel.get_effect('control-admit:' + controller.invocation_id + ':self-denied')
        except KeyError:
            self_effect_absent = True
        else:
            self_effect_absent = False
        service_entries = [item for item in entries if item['agent'] == 'service']
        first_session = snapshots[0]['service']['native_session_id']
        versions = [app.store.get(item.invocation_id)['result']['value']['metadata'].get('opencode_version')
                    for item in (first, controller, second)]
        report.update(snapshots=snapshots, projections=projections, entries=entries, originals=originals,
                      tool_events=tool_events,
                      control_effects=[effect.to_dict() for effect in effects])
        report['checks'] = {
            'exact_native_outputs': (first_result, controller_result, second_result) ==
                ('SERVICE_OK', 'CONTROL_OK', 'SERVICE_OK'),
            'required_artifact_exact': app.store.artifacts(controller.invocation_id) == {'answer': 'CONTROL_OK'},
            'verified_opencode_version': versions == ['1.18.32'] * 3,
            'ordinary_success_and_exact_native_cleanup': all(helper.ordinary_success(item) for item in snapshots),
            'denied_self_created_no_effect': self_effect_absent and len([event for event in tool_events
                if event['tool'] == 'agent_cancel' and event['caller_invocation_id'] == controller.invocation_id
                and event['request_kind'] == 'self-denied' and event['target_is_self']
                and event.get('error_code') == 'agent_permission_denied']) == 1,
            'actual_model_resume_calls': [event.get('status') for event in tool_events
                if event['tool'] == 'agent_resume' and event['target_is_service']
                and event['caller_invocation_id'] == controller.invocation_id] == ['applied'] * 3,
            'bounded_tool_evidence': not report.get('tool_event_overflow', False),
            'first_resume_reopened_stopped_service': not stopped['accepting'] and len(projections) == 2
                and projections[0]['state'] == 'applied' and projections[0]['before_host_stop']['accepting'],
            'replay_cannot_undo_later_stop': len(projections) == 2
                and projections[0]['host_stop']['control_generation'] ==
                    projections[1]['before_host_stop']['control_generation']
                and not projections[1]['before_host_stop']['accepting']
                and projections[0]['effect_revision'] == projections[1]['effect_revision'],
            'new_explicit_resume_allows_new_request': reopened_status['accepting'] and second_result == 'SERVICE_OK',
            'same_service_generation_and_session': bool(first_session)
                and first_session == snapshots[2]['service']['native_session_id']
                and snapshots[0]['service']['session_scope_id'] == snapshots[2]['service']['session_scope_id']
                and len(service_entries) == 2 and service_entries[1]['session_id'] == first_session
                and service_entries[0]['workspace'] == service_entries[1]['workspace']
                and service_entries[0]['state_dir'] == service_entries[1]['state_dir'],
            'independent_runs_original_budgets': len({item['run_id'] for item in snapshots}) == 3
                and all(0 < item['deadline'] - item['created'] <= args.budget
                    and item['frozen_budget']['seconds'] == args.budget
                    and item['usage']['agent_calls']['spent'] == 1
                    and 0 < item['usage']['model_turns']['spent'] <= 16
                    and all(item[key] == value for key, value in originals[item['invocation_id']].items())
                    for item in snapshots)
                and len(entries) == 3 and all(entry['deadline'] == originals[entry['invocation_id']]['deadline']
                    for entry in entries),
            'ordinary_exact_control_effects': all(effect.state == 'committed'
                and effect.name == 'agent.control.admission' and effect.response == {'status': 'requested'}
                and effect.request == {'operation': 'resume', 'target': 'service', 'request_id': name}
                and all(getattr(effect, field) is None for field in
                    ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at'))
                and effect.execution_id == snapshots[1]['effect']['execution_id']
                and effect.lease_id == snapshots[1]['effect']['lease_id']
                and effect.attempt == snapshots[1]['effect']['attempt']
                and effect.fence == snapshots[1]['effect']['fence']
                for effect, name in zip(effects, ('resume-once', 'resume-final'))),
        }
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if invoked else 'not_run'
        report['error_type'] = type(exc).__name__
        report['stage'] = stage
        report['entries'] = entries
        report['projections'] = projections
        report['tool_events'] = tool_events
        report['originals'] = originals
        if app is not None:
            report['snapshots'] = []
            for invocation in invocations:
                try:
                    report['snapshots'].append(helper.snapshot(app, invocation))
                except Exception as error:
                    report['snapshots'].append({'invocation_id': invocation.invocation_id,
                                                'error_type': type(error).__name__})
    finally:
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
