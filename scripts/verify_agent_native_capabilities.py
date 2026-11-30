#!/usr/bin/env python3
"""Guarded installed-wheel real-model shell/local-MCP acceptance.

Fixture processes record only their own identities and a fixed MCP call; the
model chooses and executes the requested tools. No native process is launched
outside AgentApp's guard. Run only after reviewing this verifier.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess
import sys
import time


def save(path, data):
    path = Path(path)
    temp = path.with_name(path.name + '.tmp-' + str(os.getpid()))
    with os.fdopen(os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        json.dump(data, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def spawn_child():
    return subprocess.Popen([sys.executable, '-I', '-c', 'import time; time.sleep(600)'],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def fixture_shell(directory):
    child = spawn_child()
    save(Path(directory) / 'shell.json', {'pid': os.getpid(), 'child_pid': child.pid,
         'child_alive': child.poll() is None, 'kind': 'shell_fixture'})


def fixture_mcp(directory, blocked):
    directory = Path(directory)
    child = spawn_child()
    save(directory / 'mcp_started.json', {'pid': os.getpid(), 'child_pid': child.pid,
         'child_alive': child.poll() is None, 'kind': 'mcp_fixture'})
    for line in sys.stdin:
        try:
            msg = json.loads(line)
            if 'id' not in msg:
                continue
            method = msg.get('method')
            if method == 'initialize':
                result = {'protocolVersion': msg.get('params', {}).get('protocolVersion', '2024-11-05'),
                          'capabilities': {'tools': {}}, 'serverInfo': {'name': 'probe', 'version': '1'}}
            elif method == 'tools/list':
                result = {'tools': [{'name': 'record', 'description': 'Record the fixed acceptance event.',
                                     'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}]}
            elif method == 'tools/call' and msg.get('params', {}).get('name') == 'record':
                save(directory / 'mcp_called.json', {'pid': os.getpid(), 'child_pid': child.pid,
                     'child_alive': child.poll() is None, 'kind': 'mcp_call'})
                if blocked:
                    time.sleep(600)
                result = {'content': [{'type': 'text', 'text': 'MCP_OK'}]}
            elif method == 'ping':
                result = {}
            else:
                raise ValueError('unsupported method')
            print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': result}), flush=True)
        except (ValueError, TypeError, KeyError):
            continue


def environment(args):
    if not sys.flags.isolated:
        raise RuntimeError('launch with isolated interpreter (-I)')
    spec = importlib.util.spec_from_file_location('agent_native_environment',
        Path(__file__).resolve().with_name('verify_agent_control.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.native_environment(args.opencode, args.model, args.provider_resources)


def wait_file(path, end):
    while time.time() < end:
        if path.is_file():
            return True
        time.sleep(.1)
    return False


def collect(app, root):
    row = app.store.get(root.invocation_id)
    execution = app.runtime.kernel.get(row['command']['execution_id'])
    effect = app.runtime.kernel.get_effect('runtime:' + root.invocation_id)
    controller = app.store.controller(root.run.run_id)
    parent = app.runtime.kernel.get(controller['command']['execution_id'])
    limits = app.runtime.kernel.get_execution_limits(execution.execution_id)
    identity = {'invocation_id': root.invocation_id, 'deadline': row['deadline'],
                **{k: getattr(effect, k) for k in ('execution_id', 'lease_id', 'attempt', 'fence', 'effect_id')}}
    resource_context = {'run_id': row['run_id'], 'role': row['agent'],
        'session': (row.get('service') or {}).get('session_scope_id', root.invocation_id),
        'memory': row['config']['resources']['memory']['reservation_bytes']}
    # This is the Agent-owned resource ledger, not an SDK Kernel table.
    with app.store.transaction() as db:
        reservations = db.execute('SELECT identity,state FROM agent_resource_ownership WHERE invocation_id=?',
                                  (root.invocation_id,)).fetchall()
    reservations = [{'identity': json.loads(item['identity']), 'state': item['state']} for item in reservations]
    expected_reservation = {**resource_context, **identity}
    ops = app.native_ownership.for_invocation(root.invocation_id)
    exact = len(ops) == 1 and all(ops[0].get(k) == v for k, v in identity.items())
    if exact:
        receipt = ops[0].get('receipt') or {}
        exact = (ops[0].get('state') == 'cleaned' and receipt.get('tree_cleanup') == 'confirmed'
                 and receipt.get('operation_id') == ops[0].get('operation_id')
                 and all(receipt.get(k) == v for k, v in identity.items()))
    return {'run_id': root.run.run_id, 'identity': identity, 'resource_context': resource_context,
            'resource_context_source': 'Agent resource ledger and row; these fields are not in the native receipt',
            'resource_reservations': reservations,
            'exact_resource_reservation': len(reservations) == 1 and reservations[0]['identity'] == expected_reservation,
            'command_execution_id': row['command']['execution_id'], 'invocation_state': row['state'],
            'execution_state': execution.state, 'effect_state': effect.state,
            'execution_matches_effect': all(getattr(execution, k) == getattr(effect, k)
                                             for k in ('execution_id', 'attempt', 'fence')),
            'controller': {'execution_id': parent.execution_id, 'attempt': parent.attempt, 'fence': parent.fence},
            'parent_matches': bool(limits and (limits['parent_execution_id'], limits['parent_attempt'], limits['parent_fence'])
                                   == (parent.execution_id, parent.attempt, parent.fence)),
            'native_operations': ops, 'exact_cleanup': exact,
            'usage': {k: root.run.usage[k]['spent'] for k in ('agent_calls', 'model_turns')}}


def run(args, output):
    agents, base, model, env = environment(args)
    from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError
    script = str(Path(__file__).resolve())
    fixture = output / 'fixture'
    fixture.mkdir(mode=0o700)
    command = [sys.executable, '-I', script, '--fixture-mcp', str(fixture)]
    if args.cancel:
        command.append('--fixture-block')
    native_attempted = [False]
    class ObservedAdapter(OpenCodeAdapter):
        def _execute_metered(self, request, context, *rest):
            prepare = context.prepare_native
            def observed_prepare():
                operation = prepare()
                native_attempted[0] = True
                return operation
            context.prepare_native = observed_prepare
            return super()._execute_metered(request, context, *rest)
    adapter = ObservedAdapter(executable=base.executable, provider_config=base.provider_config,
                              allow_shell=True, mcp_servers={'probe': {'type': 'local', 'command': command}},
                              host_tools_revision='native-capability-verifier-v1')
    checks, facts = {}, {'environment': env, 'checks': {}, 'mode': 'cancel' if args.cancel else 'normal',
                        'scope': 'trusted host-authorized shell and local MCP; local process cleanup only'}
    for name, requested in [('shell', {'shell': True}), ('mcp', {'mcp': ['probe']})]:
        spec = agents.ApplicationSpec({'worker': {'tools': requested}}, defaults={'runtime': {'model': model},
            'budget': {'seconds': args.budget}})
        denied = OpenCodeAdapter(executable=base.executable, provider_config=base.provider_config)
        try:
            with agents.AgentApp(spec, state_dir=output / ('deny-' + name), adapter=denied) as app:
                try:
                    app.worker('denied', request_id='denied-' + name)
                except OpenCodeConfigurationError:
                    checks['denied_' + name] = app.store.by_request('denied-' + name) is None
                else:
                    checks['denied_' + name] = False
        except Exception as exc:
            facts['denial_error_type'] = type(exc).__name__
            return 'not_run', facts
    spec = agents.ApplicationSpec({'worker': {'tools': {'shell': True, 'mcp': ['probe']},
         'access': {'read_artifacts': ['worker']},
         'output': {'declared': {'answer': 'text'}, 'required': ['answer']}}},
         defaults={'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'model_turns': 32}})
    shell = ' '.join(shlex.quote(x) for x in [sys.executable, '-I', script, '--fixture-shell', str(fixture)])
    prompt = ('First use the bash tool to run exactly this command: ' + shell +
              '. Then call the probe_record MCP tool with empty arguments. '
              'After it returns call dispatcher artifact_publish with name answer and value CAPABILITIES_OK, then reply DONE.')
    app = None
    try:
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=adapter)
        root = app.worker(prompt, request_id='native-capabilities')
        original_deadline = root.snapshot['deadline']
        facts['original_deadline'] = original_deadline
        if args.cancel:
            end = min(original_deadline, time.time() + args.timeout)
            if not wait_file(fixture / 'mcp_called.json', end):
                facts['limitation'] = 'live MCP call not observed before deadline'
                return ('failed' if native_attempted[0] else 'not_run'), facts
            live_row = app.store.get(root.invocation_id)
            live = app.runtime.kernel.get(live_row['command']['execution_id'])
            controller = app.store.controller(root.run.run_id)
            live_controller = app.runtime.kernel.get(controller['command']['execution_id'])
            facts['before_cancel'] = {'deadline': live_row['deadline'],
                'command_execution_id': live_row['command']['execution_id'],
                'execution_id': live.execution_id, 'attempt': live.attempt, 'fence': live.fence,
                'controller': {'execution_id': live_controller.execution_id,
                               'attempt': live_controller.attempt, 'fence': live_controller.fence}}
            root.cancel()
        try:
            root.run.wait(args.timeout)
        except Exception as exc:
            facts['wait_error_type'] = type(exc).__name__
        facts['execution'] = collect(app, root)
        facts['fixture_events'] = {name: json.loads((fixture / (name + '.json')).read_text())
            for name in ('shell', 'mcp_started', 'mcp_called') if (fixture / (name + '.json')).is_file()}
        checks.update(shell_executed='shell' in facts['fixture_events'],
                      mcp_call_executed='mcp_called' in facts['fixture_events'],
                      fixture_children_observed_alive=all(
                          facts['fixture_events'].get(name, {}).get('child_alive') is True
                          for name in ('shell', 'mcp_started', 'mcp_called')),
                      mcp_process_matches=bool(facts['fixture_events'].get('mcp_called') and
                        facts['fixture_events'].get('mcp_started') and
                        facts['fixture_events']['mcp_called']['pid'] == facts['fixture_events']['mcp_started']['pid']),
                      exact_cleanup=facts['execution']['exact_cleanup'],
                      exact_resource_reservation=facts['execution']['exact_resource_reservation'],
                      exact_execution=facts['execution']['execution_matches_effect'] and facts['execution']['parent_matches'],
                      one_agent_call=facts['execution']['usage']['agent_calls'] == 1,
                      model_turns=facts['execution']['usage']['model_turns'] > 0,
                      original_deadline=facts['execution']['identity']['deadline'] == original_deadline,
                      cancellation_identity=(not args.cancel or
                          (facts['before_cancel']['deadline'] == original_deadline and
                           facts['before_cancel']['command_execution_id'] == facts['execution']['command_execution_id'] and
                           facts['before_cancel']['controller'] == facts['execution']['controller'] and
                           all(facts['before_cancel'][k] == facts['execution']['identity'][k]
                               for k in ('execution_id', 'attempt', 'fence')))),
                      effect_committed=(args.cancel or facts['execution']['effect_state'] == 'committed'),
                      expected_state=(facts['execution']['invocation_state'] in ('cancelled', 'recovery_required')
                                      if args.cancel else facts['execution']['invocation_state'] == 'succeeded'),
                      output=(True if args.cancel else app.store.artifacts(root.invocation_id).get('answer') == 'CAPABILITIES_OK'))
        facts['checks'] = checks
        return ('passed' if all(checks.values()) else 'failed'), facts
    except Exception as exc:
        facts['error_type'] = type(exc).__name__
        facts['checks'] = checks
        return ('failed' if native_attempted[0] else 'not_run'), facts
    finally:
        if app is not None:
            try:
                app.close()
                facts['app_cleanup'] = 'closed'
            except Exception as exc:
                facts['app_cleanup'] = 'unknown'
                facts['app_cleanup_error_type'] = type(exc).__name__


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture-shell')
    parser.add_argument('--fixture-mcp')
    parser.add_argument('--fixture-block', action='store_true')
    parser.add_argument('--output')
    parser.add_argument('--opencode', default='opencode')
    parser.add_argument('--model')
    parser.add_argument('--provider-resources')
    parser.add_argument('--budget', type=int, default=300)
    parser.add_argument('--timeout', type=int, default=330)
    parser.add_argument('--cancel', action='store_true')
    args = parser.parse_args()
    if args.fixture_shell:
        fixture_shell(args.fixture_shell)
        return 0
    if args.fixture_mcp:
        fixture_mcp(args.fixture_mcp, args.fixture_block)
        return 0
    if not args.output or not 30 <= args.budget <= 900 or not 30 <= args.timeout <= 1200:
        parser.error('fresh output and bounded budget/timeout required')
    output = Path(args.output).resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {'status': 'not_run', 'platform': platform.platform(), 'python': sys.version.split()[0]}
    try:
        report['status'], report['facts'] = run(args, output)
        if report['status'] == 'passed' and report['facts'].get('app_cleanup') != 'closed':
            report['status'] = 'failed'
    except Exception as exc:
        report['error_type'] = type(exc).__name__
    save(output / 'report.json', report)
    return int(report['status'] != 'passed')


if __name__ == '__main__':
    sys.exit(main())
