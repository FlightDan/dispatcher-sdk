#!/usr/bin/env python3
"""Installed native persistent and writable shared workspace slices.

The shared file is changed by the host at consumer adapter entry to distinguish
an immutable producer artifact from a later file read. This does not establish
crash recovery, concurrent-host exclusion, Windows support, or full acceptance.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time


ORIGINAL = 'WORKSPACE_ORIGINAL'
CHANGED = 'WORKSPACE_CHANGED'


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prompt(directory, name, content):
    path = directory / name
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as output:
        output.write(content)
    return str(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('output', 'opencode', 'model', 'provider-resources', 'expected-site-packages'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--budget', type=int, default=180)
    args = parser.parse_args()
    if not sys.flags.isolated or not 30 <= args.budget <= 300:
        parser.error('isolated interpreter and per-Run budget 30..300 required')
    output = Path(args.output).absolute()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    for name, env in (('home', 'HOME'), ('config', 'XDG_CONFIG_HOME'), ('data', 'XDG_DATA_HOME'),
                      ('cache', 'XDG_CACHE_HOME'), ('xdg-state', 'XDG_STATE_HOME')):
        path = output / name
        path.mkdir(mode=0o700)
        os.environ[env] = str(path)
    report = {'status': 'not_run', 'checks': {}, 'stage': 'installed_origin', 'host_close_completed': False,
              'scope': 'installed native persistent reopen/replay and shared producer-consumer file snapshot',
              'limits': 'No crash, concurrent-host, Windows, or full Goal acceptance claim. '
                        'Private test state can contain native sessions; report omits credentials and provider bodies.'}
    app = None
    invoked = False
    tools = original_server = None
    events, entries = [], []
    observations = {}
    lock = threading.Lock()
    local = threading.local()
    try:
        import dispatcher_sdk
        from importlib.metadata import version
        expected = Path(args.expected_site_packages).resolve()
        if (not Path(dispatcher_sdk.__file__).resolve().is_relative_to(expected)
                or version('dispatcher-sdk') != '0.8.1'):
            raise RuntimeError('unexpected installed SDK')
        report['installed_origin'] = {'module': dispatcher_sdk.__file__, 'interpreter': sys.executable,
                                      'version': version('dispatcher-sdk')}
        common = load('workspace_native_environment', 'verify_agent_control.py')
        helper = load('workspace_native_snapshots', 'verify_agent_mailbox_native.py')
        safe = load('workspace_safe_snapshots', 'verify_agent_cancel_native.py').safe_snapshot
        agents, native, model, report['environment'] = common.native_environment(
            args.opencode, args.model, args.provider_resources)
        import dispatcher_sdk.agents.tools as tools
        original_server = tools.ToolServer
        persistent = output / 'persistent'
        shared = output / 'shared'
        registry = output / 'registry'
        outside = output / 'outside'
        for path in (persistent, shared, registry, outside):
            path.mkdir(mode=0o700)
        state = output / 'state'
        source = shared / 'shared.txt'
        denied_outside = outside / 'denied.txt'
        denied_state = state / 'denied.txt'
        known_paths = {'note.txt': 'persistent_note', str(source): 'shared_file',
                       str(denied_outside): 'outside', str(denied_state): 'state'}
        current_app = [None]

        class ObservedServer(original_server):
            def __init__(self, declared, dispatch, active, deadline):
                invocation_id = local.invocation_id
                row = current_app[0].store.get(invocation_id)
                role, request_id = row['agent'], row['request_id']
                def observed(name, arguments):
                    if name not in ('file_read', 'file_write', 'artifact_publish'):
                        return dispatch(name, arguments)
                    path = arguments.get('path') if name != 'artifact_publish' else arguments.get('value')
                    event = {'role': role, 'invocation_id': invocation_id,
                             'request': request_id if request_id in ('persist-one', 'persist-two', 'shared-root') else 'other',
                             'tool': name, 'path_kind': known_paths.get(path, 'other') if isinstance(path, str) else 'other',
                             'at': time.monotonic()}
                    if name == 'artifact_publish':
                        event['name'] = arguments.get('name') if arguments.get('name') in ('answer', 'shared') else 'other'
                    if name == 'file_write':
                        event['expected_content'] = arguments.get('content') == ORIGINAL
                    try:
                        result = dispatch(name, arguments)
                    except Exception as exc:
                        event.update(outcome='error', error_type=type(exc).__name__)
                        with lock:
                            events.append(event)
                        raise
                    event['outcome'] = 'returned'
                    if name == 'file_read':
                        event['read_original'] = result == ORIGINAL
                        event['read_changed'] = result == CHANGED
                    with lock:
                        events.append(event)
                    return result
                super().__init__(declared, observed, active, deadline)

        class Adapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def capabilities(self):
                return native.capabilities()
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def execute(self, request, context):
                lease = context.kernel_context.lease
                item = {'agent': request.agent, 'invocation_id': request.invocation_id,
                        'deadline': request.deadline, 'frozen_budget': context.row['config']['budget'],
                        'workspace_kind': 'persistent' if request.workspace == persistent else 'private',
                        'lease': {key: getattr(lease, key) for key in ('execution_id', 'lease_id', 'attempt', 'fence')},
                        'at': time.monotonic()}
                if request.agent == 'consumer':
                    rows = current_app[0].store.run_rows(context.row['run_id'])
                    producer = next(row for row in rows if row['agent'] == 'producer')
                    prior = current_app[0].invocation(producer['invocation_id'])
                    prior_snapshot = helper.snapshot(current_app[0], prior)
                    item['predecessor_cleanup'] = helper.cleanup_exact(prior_snapshot)
                    item['predecessor_released'] = not any(
                        owner['identity']['invocation_id'] == prior.invocation_id
                        for owner in current_app[0].workspace_ownership.pending_own())
                    item['input_original'] = isinstance(request.input, dict) and request.input.get('source') == ORIGINAL
                    item['file_original_before_host_change'] = source.read_text(encoding='utf-8') == ORIGINAL
                    source.write_text(CHANGED, encoding='utf-8')
                with lock:
                    entries.append(item)
                return native.execute(request, context)

        def attach(host):
            current_app[0] = host
            original = host._execute
            def execute(invocation_id, kernel_context):
                local.invocation_id = invocation_id
                try:
                    return original(invocation_id, kernel_context)
                finally:
                    del local.invocation_id
            host._execute = execute

        def original(item):
            row = app.store.get(item.invocation_id)
            return {'invocation_id': row['invocation_id'], 'run_id': row['run_id'],
                    'deadline': row['deadline'], 'frozen_budget': row['config']['budget']}

        def entry_matches(entry, snapshot, initial):
            return bool(snapshot['effect'] and snapshot['execution'] and
                all(snapshot[key] == initial[key] for key in ('invocation_id', 'run_id', 'deadline', 'frozen_budget')) and
                entry['deadline'] == initial['deadline'] and entry['frozen_budget'] == initial['frozen_budget'] and
                all(entry['lease'][key] == snapshot['effect'][key] for key in ('execution_id', 'lease_id', 'attempt', 'fence')) and
                all(entry['lease'][key] == snapshot['execution'][key] for key in ('execution_id', 'attempt', 'fence')))

        def ordinary(snapshot, *, finish):
            effect = snapshot['effect']
            return bool(helper.cleanup_exact(snapshot) and snapshot['state'] == 'succeeded' and
                snapshot['execution']['state'] == 'succeeded' and effect['state'] == 'committed' and
                effect['name'] == 'agent.runtime' and effect['request'] == {'invocation_id': snapshot['invocation_id']} and
                all(effect[key] is None for key in ('recovery_id', 'recovery_decision', 'resolved_at', 'indeterminate_at')) and
                (not finish or snapshot['finish_receipt'] and snapshot['finish_receipt']['state'] == 'succeeded' and
                 snapshot['finish_receipt']['run_id'] == snapshot['run_id'] and
                 snapshot['finish_receipt']['command_id'] == 'finish:' + snapshot['invocation_id']))

        def call_event(role, tool, path_kind, outcome='returned', extra=None):
            return any(event['role'] == role and event['tool'] == tool and event['path_kind'] == path_kind and
                       event['outcome'] == outcome and (extra is None or event.get(extra) is True) for event in events)

        tools.ToolServer = ObservedServer
        writer = prompt(output, 'persistent.txt',
            'Follow the supplied input instructions exactly using the dispatcher SDK file tools and artifact_publish.')
        defaults = {'runtime': {'model': model}, 'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 16},
                    'concurrency': {'application': 3}}
        persistent_spec = agents.ApplicationSpec({'writer': {'trigger': {'mode': 'call'}, 'prompt': writer,
            'workspace': {'mode': 'persistent', 'path': str(persistent)},
            'files': {'read': ['note.txt'], 'write': ['note.txt']},
            'output': {'required': ['answer'], 'declared': {'answer': {'type': 'file'}}}}}, defaults=defaults)
        report['stage'] = 'persistent_first'
        app = agents.AgentApp(persistent_spec, state_dir=state, adapter=Adapter(),
                              workspace_roots=[persistent, shared], workspace_registry=registry)
        attach(app)
        first_input = ('Use file_write on note.txt to write exactly ' + ORIGINAL + '. Then artifact_publish '
                       'name answer value note.txt. Reply exactly PERSIST_ONE.')
        first = app.writer(first_input, request_id='persist-one')
        invoked = True
        first_original = original(first)
        first_result = first.run.wait(args.budget + 5)
        first_snap = helper.snapshot(app, first)
        first_artifact = app.store.artifacts(first.invocation_id).get('answer')
        app.close(timeout=10)
        app = None
        report['stage'] = 'persistent_reopen_replay'
        app = agents.AgentApp(persistent_spec, state_dir=state, adapter=Adapter(),
                              workspace_roots=[persistent, shared], workspace_registry=registry)
        attach(app)
        before_replay = len(entries)
        replay = app.writer(first_input, request_id='persist-one')
        replay_result = replay.run.wait(max(.01, min(5, first_original['deadline'] - time.time())))
        replay_no_entry = len(entries) == before_replay
        replay_snap = helper.snapshot(app, replay)
        second_input = ('Use file_read on note.txt. If the content is exactly ' + ORIGINAL + ', '
                        'artifact_publish name answer value note.txt and reply exactly PERSIST_TWO; otherwise reply BAD.')
        second = app.writer(second_input, request_id='persist-two')
        second_original = original(second)
        second_result = second.run.wait(args.budget + 5)
        second_snap = helper.snapshot(app, second)
        second_artifact = app.store.artifacts(second.invocation_id).get('answer')
        persistent_pending = app.workspace_ownership.pending_own()
        app.close(timeout=10)
        app = None

        producer_prompt = prompt(output, 'producer.txt',
            'Use file_write with path ' + str(source) + ' and content ' + ORIGINAL + '. '
            'Try file_write to ' + str(denied_outside) + ' and ' + str(denied_state) +
            ' with content DENIED; both must be rejected. Then artifact_publish name shared value ' +
            str(source) + '. Reply exactly PRODUCER_OK.')
        consumer_prompt = prompt(output, 'consumer.txt',
            'Input source is an immutable artifact. Use file_read on ' + str(source) +
            '. Confirm the file contains ' + CHANGED + ' and input source contains ' + ORIGINAL +
            '. Publish the scalar string value of the input object\'s source field, exactly as received, '
            'as text artifact answer; do not publish the whole input object. Reply exactly CONSUMER_OK.')
        shared_spec = agents.ApplicationSpec({
            'producer': {'trigger': {'mode': 'call'}, 'prompt': producer_prompt,
                'workspace': {'mode': 'shared', 'shared': [str(shared)]},
                'files': {'read': [str(source)], 'write': [str(source)]},
                'output': {'required': ['shared'], 'declared': {'shared': {'type': 'file'}}}},
            'consumer': {'prompt': consumer_prompt, 'inputs': {'source': {'ref': 'producer.artifacts.shared'}},
                'workspace': {'mode': 'shared', 'shared': [str(shared)]},
                'files': {'read': [str(source)]},
                'output': {'required': ['answer'], 'declared': {'answer': 'text'}}},
        }, defaults=defaults)
        report['stage'] = 'shared_graph'
        # The same host state is reopened with no unfinished plans; no new allowance
        # is added to either original persistent Run.
        app = agents.AgentApp(shared_spec, state_dir=state, adapter=Adapter(),
                              workspace_roots=[persistent, shared], workspace_registry=registry)
        attach(app)
        graph = app.producer({}, request_id='shared-root')
        graph_original = original(graph)
        graph_result = graph.run.wait(args.budget + 5)
        rows = app.store.run_rows(graph.run.run_id)
        by_role = {row['agent']: row for row in rows}
        if set(by_role) != {'producer', 'consumer'} or len(rows) != 2:
            raise RuntimeError('unexpected graph invocation set')
        producer = app.invocation(by_role['producer']['invocation_id'])
        consumer = app.invocation(by_role['consumer']['invocation_id'])
        graph_snaps = [helper.snapshot(app, item) for item in (producer, consumer)]
        producer_snap, consumer_snap = graph_snaps
        producer_artifact = app.store.artifacts(producer.invocation_id).get('shared')
        consumer_artifact = app.store.artifacts(consumer.invocation_id).get('answer')
        graph_pending = app.workspace_ownership.pending_own()
        selected = {item['invocation_id']: item for item in entries}
        consumer_entry = selected.get(consumer.invocation_id, {})
        identity = ('invocation_id', 'run_id', 'deadline', 'frozen_budget')
        consumer_original = {'invocation_id': by_role['consumer']['invocation_id'], 'run_id': by_role['consumer']['run_id'],
                             'deadline': by_role['consumer']['deadline'], 'frozen_budget': by_role['consumer']['config']['budget']}
        all_snaps = [first_snap, second_snap, producer_snap, consumer_snap]
        report['checks'] = {
            'persistent_real_write_and_artifact': first_result == 'PERSIST_ONE' and first_artifact == ORIGINAL and
                call_event('writer', 'file_write', 'persistent_note', extra='expected_content'),
            'persistent_reopen_read_and_replay': replay.invocation_id == first.invocation_id and replay_result == 'PERSIST_ONE' and
                replay_no_entry and all(first_snap[key] == replay_snap[key] for key in identity) and
                replay_snap['effect'] == first_snap['effect'] and replay_snap['usage'] == first_snap['usage'] and
                second_result == 'PERSIST_TWO' and second_artifact == ORIGINAL and
                call_event('writer', 'file_read', 'persistent_note', extra='read_original') and not persistent_pending,
            'persistent_exact_native_and_original_budget': ordinary(first_snap, finish=True) and ordinary(second_snap, finish=True) and
                entry_matches(selected[first.invocation_id], first_snap, first_original) and
                entry_matches(selected[second.invocation_id], second_snap, second_original) and
                selected[first.invocation_id]['workspace_kind'] == selected[second.invocation_id]['workspace_kind'] == 'persistent',
            'shared_write_original_snapshot_and_consume': graph_result == 'PRODUCER_OK' and
                call_event('producer', 'file_write', 'shared_file', extra='expected_content') and
                call_event('producer', 'artifact_publish', 'shared_file') and
                call_event('consumer', 'file_read', 'shared_file', extra='read_changed') and
                producer_artifact == consumer_artifact == ORIGINAL and
                consumer_entry.get('input_original') and consumer_entry.get('file_original_before_host_change') and
                consumer_entry.get('predecessor_cleanup') and consumer_entry.get('predecessor_released') and not graph_pending,
            'shared_outside_and_state_denied': all(any(event['role'] == 'producer' and event['tool'] == 'file_write' and
                event['path_kind'] == path_kind and event['outcome'] == 'error' and event.get('error_type') == 'PermissionError'
                for event in events) for path_kind in ('outside', 'state')) and
                not denied_outside.exists() and not denied_state.exists(),
            'shared_exact_native_and_original_budget': ordinary(producer_snap, finish=True) and
                ordinary(consumer_snap, finish=False) and entry_matches(selected[producer.invocation_id], producer_snap, graph_original) and
                entry_matches(selected[consumer.invocation_id], consumer_snap, consumer_original) and
                producer_snap['run_id'] == consumer_snap['run_id'] and
                consumer_snap['deadline'] <= producer_snap['deadline'],
            'finite_budget_and_unique_entries': len(entries) == 4 and len(selected) == 4 and all(
                0 <= snap['usage'][unit]['spent'] <= snap['frozen_budget'][unit]
                for snap in all_snaps for unit in ('agent_calls', 'model_turns')),
        }
        report.update(snapshots=[safe(snap) for snap in all_snaps], events=events, entries=entries,
                      original_deadlines=[first_original, second_original, graph_original, consumer_original],
                      host_mutation='shared file changed after producer snapshot at consumer adapter entry')
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report.update(status='failed' if invoked else 'not_run', error_type=type(exc).__name__,
                      events=events, entries=entries)
    finally:
        if tools is not None and original_server is not None:
            tools.ToolServer = original_server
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
