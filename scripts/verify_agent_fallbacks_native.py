#!/usr/bin/env python3
"""Verify host-declared fallback with two guarded native task-session Runs.

Run only after review with isolated Python and an installed candidate. The
host's unavailable alias is a fixture, not a provider availability probe.
Provider bodies are observed transiently and only categorical facts are saved.
"""
import argparse
import copy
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


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources', required=True)
    parser.add_argument('--budget', type=int, default=150)
    args = parser.parse_args()
    if not sys.flags.isolated or not 10 <= args.budget <= 180:
        parser.error('isolated interpreter and budget 10..180 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False,
              'scope': 'host-declared unavailable alias; no provider availability probe'}
    checks = report['checks']
    app = None
    attempted = False
    events, entries = [], {}
    lock = threading.Lock()
    invocations = []
    try:
        control = load('fallback_control', 'verify_agent_control.py')
        mailbox = load('fallback_mailbox', 'verify_agent_mailbox_native.py')
        agents, base, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        provider, model_id = model.split('/', 1)
        primary_id = 'unavailable-fixture'
        if model_id == primary_id:
            raise ValueError('fallback model equals fixture alias')
        primary = provider + '/' + primary_id
        catalog = copy.deepcopy(base.provider_config)
        catalog[provider]['models'] = {primary_id: {}, model_id: {}}
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        native = OpenCodeAdapter(executable=base.executable, provider_config=catalog,
                                unavailable_models=[primary], host_tools_revision='fallback-native-v1')
        class ObservedAdapter:
            @property
            def host_tools_revision(self):
                return native.host_tools_revision
            def validate_configuration(self, config):
                return native.validate_configuration(config)
            def capabilities(self):
                return native.capabilities()
            def execute(self, request, context):
                with lock:
                    entries[request.invocation_id] = {'session_on_entry': request.session_id,
                        'workspace': str(request.workspace), 'state_dir': str(request.state_dir)}
                return native.execute(request, context)
        import dispatcher_sdk.agents.proxy as proxy
        def observed(cls):
            class Observed(cls):
                def request(self, method, url, body=None, headers=None, **kwargs):
                    if method == 'POST':
                        try:
                            document = json.loads(body)
                            sent_model = document.get('model')
                            fact = {'real_model': sent_model == model_id,
                                    'primary_alias': sent_model == primary_id}
                        except (TypeError, ValueError, AttributeError):
                            fact = {'real_model': False, 'primary_alias': False}
                        with lock:
                            events.append(fact)
                    return super().request(method, url, body=body, headers=headers or {}, **kwargs)
            return Observed
        proxy.HTTPConnection = observed(proxy.HTTPConnection)
        proxy.HTTPSConnection = observed(proxy.HTTPSConnection)
        prompt = output / 'prompt.txt'
        with os.fdopen(os.open(prompt, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            stream.write('Follow the request instructions. Reply with only the requested marker and no punctuation.')
        spec = agents.ApplicationSpec({'worker': {'prompt': str(prompt), 'instance': {'mode': 'fixed'},
            'session': {'mode': 'keyed', 'key': 'thread'}}}, defaults={
            'runtime': {'model': primary, 'fallbacks': [model]},
            'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 8}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=ObservedAdapter())
        facts, initial = [], []
        for index, expected in enumerate(('FALLBACK_OK', 'FALLBACK_SECOND_OK')):
            if index == 1:
                app.close(timeout=10)
                app = None
                app = agents.AgentApp(spec, state_dir=output / 'state', adapter=ObservedAdapter())
                with lock:
                    requests_before_replay = len(events)
                replay = app.worker({'thread': 'same', 'instructions': 'Reply exactly FALLBACK_OK.'},
                                    request_id='fallback-1')
                replay_snapshot = mailbox.snapshot(app, replay)
                checks['reopen_first_identity'] = (
                    replay.run.wait(5) == 'FALLBACK_OK'
                    and all(replay_snapshot[key] == facts[0]['snapshot'][key] for key in
                            ('invocation_id', 'run_id', 'deadline', 'frozen_budget', 'usage'))
                    and mailbox.ordinary_success(replay_snapshot))
                with lock:
                    checks['replay_no_provider_request'] = len(events) == requests_before_replay
            with lock:
                event_start = len(events)
            item = app.worker({'thread': 'same', 'instructions': 'Reply exactly ' + expected + '.'},
                              request_id='fallback-' + str(index + 1))
            invocations.append(item)
            attempted = True
            baseline = mailbox.snapshot(app, item)
            original_row = app.store.get(item.invocation_id)
            initial.append({'invocation_id': baseline['invocation_id'], 'run_id': baseline['run_id'],
                'deadline': baseline['deadline'], 'frozen_budget': baseline['frozen_budget']})
            result = item.run.wait(max(.01, baseline['deadline'] - time.time() + 10))
            finish_by = time.monotonic() + 10
            snap = mailbox.snapshot(app, item)
            while not mailbox.ordinary_success(snap) and time.monotonic() < finish_by:
                time.sleep(.05)
                snap = mailbox.snapshot(app, item)
            row = app.store.get(item.invocation_id)
            metadata = row['result']['value']['metadata']
            with lock:
                requests = list(events[event_start:])
                entry = entries.get(item.invocation_id)
            fact = {'snapshot': snap, 'task': row['task'], 'session_id': row['session_id'],
                    'entry': entry, 'request_observations': requests,
                    'opencode_version': metadata.get('opencode_version'),
                    'checks': {'exact_output': result == expected,
                        'selected_fallback': metadata.get('selected_model') == model,
                        'provider_selected_fallback': bool(requests) and all(
                            event['real_model'] and not event['primary_alias'] for event in requests),
                        'ordinary_cleanup_and_finish': mailbox.ordinary_success(snap),
                        'original_config': (row['config']['runtime']['model'] == primary and
                                            row['config']['runtime']['fallbacks'] == [model]),
                        'original_authority': (all(snap[key] == initial[-1][key] for key in
                            ('invocation_id', 'run_id', 'deadline', 'frozen_budget')) and
                            snap['deadline'] == original_row['deadline'] and
                            0 < snap['deadline'] - snap['created'] <= args.budget and
                            snap['frozen_budget']['seconds'] == args.budget and
                            snap['usage']['agent_calls']['spent'] == 1 and
                            snap['usage']['model_turns']['spent'] > 0)}}
            facts.append(fact)
            report['runs'] = facts
        first, second = facts
        checks['both_runs'] = all(all(run['checks'].values()) for run in facts)
        checks['distinct_runs'] = (first['snapshot']['run_id'] != second['snapshot']['run_id'] and
                                  first['snapshot']['invocation_id'] != second['snapshot']['invocation_id'])
        checks['same_task_session'] = (all(nonempty(run['session_id']) and
            nonempty(run['task']['session_scope_id']) for run in facts) and
            first['session_id'] == second['session_id'] == second['entry']['session_on_entry'] and
            first['entry']['session_on_entry'] is None and
            first['task']['instance_id'] == second['task']['instance_id'] and
            first['task']['session_scope_id'] == second['task']['session_scope_id'] and
            first['entry']['workspace'] == second['entry']['workspace'] and
            first['entry']['state_dir'] == second['entry']['state_dir'])
        checks['native_version'] = all(run['opencode_version'] == '1.18.32' for run in facts)
        report['status'] = 'passed' if all(checks.values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if attempted else 'not_run'
        report['error_type'] = type(exc).__name__
        with lock:
            report['request_observations_on_error'] = list(events)
        if app is not None:
            report['snapshots_on_error'] = []
            for item in invocations:
                try:
                    report['snapshots_on_error'].append(mailbox.snapshot(app, item))
                except Exception:
                    pass
    finally:
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
            except Exception as exc:
                report['cleanup_error_type'] = type(exc).__name__
                report['status'] = 'failed'
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
