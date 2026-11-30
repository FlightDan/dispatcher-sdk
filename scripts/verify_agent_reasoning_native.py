#!/usr/bin/env python3
"""Observe a guarded installed Agent request's reasoning parameter, without saving its body.

Run only after review with -I, an installed candidate, and explicit CLIProxyAPI
resources. Observation establishes transmission, not provider reasoning behavior.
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources', required=True)
    parser.add_argument('--budget', type=int, default=180)
    args = parser.parse_args()
    if not sys.flags.isolated or not 10 <= args.budget <= 600:
        parser.error('isolated interpreter and budget between 10 and 600 required')
    output = Path(args.output)
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    os.chmod(output, 0o700)
    report = {'status': 'not_run', 'scope': 'forwarded request field only; provider reasoning behavior is not established'}
    app = None
    invocation = None
    invoked = False
    events = []
    lock = threading.Lock()
    try:
        control = load('reasoning_control', 'verify_agent_control.py')
        mailbox = load('reasoning_mailbox', 'verify_agent_mailbox_native.py')
        agents, base, model, env = control.native_environment(args.opencode, args.model, args.provider_resources)
        report['environment'] = env
        provider, model_id = model.split('/', 1)
        provider_config = copy.deepcopy(base.provider_config)
        provider_config[provider]['models'] = {model_id: {'variants': {'tested': {'reasoningEffort': 'low'}}}}
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        adapter = OpenCodeAdapter(executable=base.executable, provider_config=provider_config,
                                  host_tools_revision='reasoning-native-v1')
        import dispatcher_sdk.agents.proxy as proxy
        original_http, original_https = proxy.HTTPConnection, proxy.HTTPSConnection
        def observed(cls):
            class Observed(cls):
                def request(self, method, url, body=None, headers=None, **kwargs):
                    if method == 'POST':
                        try:
                            data = json.loads(body)
                            fact = {'field_present': 'reasoning_effort' in data,
                                    'expected_value': data.get('reasoning_effort') == 'low'}
                        except (TypeError, ValueError, AttributeError):
                            fact = {'field_present': False, 'expected_value': False}
                        with lock:
                            events.append(fact)
                    return super().request(method, url, body=body, headers=headers or {}, **kwargs)
            return Observed
        proxy.HTTPConnection, proxy.HTTPSConnection = observed(original_http), observed(original_https)
        spec = agents.ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': model, 'reasoning': 'tested'},
            'budget': {'seconds': args.budget, 'agent_calls': 4, 'model_turns': 8}})
        app = agents.AgentApp(spec, state_dir=output / 'state', adapter=adapter)
        invocation = app.worker('Reply exactly REASONING_OK.', request_id='reasoning-native')
        invoked = True
        result = invocation.run.wait(args.budget + 15)
        end = time.time() + 10
        snap = mailbox.snapshot(app, invocation)
        while not mailbox.ordinary_success(snap) and time.time() < end:
            time.sleep(.1)
            snap = mailbox.snapshot(app, invocation)
        with lock:
            report['request_observations'] = list(events)
        report['identity'] = snap
        report['checks'] = {'output_exact': result == 'REASONING_OK',
                            'forwarded_expected': bool(events) and all(e['expected_value'] for e in events),
                            'ordinary_committed_and_cleaned': mailbox.ordinary_success(snap)}
        report['status'] = 'passed' if all(report['checks'].values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if invoked else 'not_run'
        report['error_type'] = type(exc).__name__
        with lock:
            report['request_observations'] = list(events)
        if app is not None and invocation is not None:
            try:
                report['identity'] = mailbox.snapshot(app, invocation)
            except Exception as snapshot_error:
                report['snapshot_error_type'] = type(snapshot_error).__name__
    finally:
        if app is not None:
            try:
                app.close(timeout=10)
            except Exception as exc:
                report['cleanup_error_type'] = type(exc).__name__
                report['status'] = 'failed'
        target = output / 'report.json'
        with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
