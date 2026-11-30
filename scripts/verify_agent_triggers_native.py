#!/usr/bin/env python3
"""Guarded installed-wheel state and schedule trigger acceptance.

Outputs contain categorical assertions and SDK/native identity, not prompts,
model text, provider request bodies, or credentials. No artificial model gate.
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


def occurrences(app):
    with app.store.transaction() as db:
        return [dict(row) for row in db.execute('SELECT * FROM agent_trigger_occurrences ORDER BY rowid')]


def epoch(app, occurrence):
    with app.store.transaction() as db:
        return app.triggers.get_epoch(db, occurrence['role'], occurrence['epoch'])


def until_occurrence(app, timeout, *, pause=False):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        with app._lock:
            app._pump()
            rows = occurrences(app)
            if rows:
                if pause:
                    app.pause_triggers()
                return rows
        time.sleep(.05)
    raise TimeoutError('trigger occurrence not observed')


def wait_finished(app, invocation, mailbox):
    row = app.store.get(invocation.invocation_id)
    value = invocation.run.wait(max(.01, row['deadline'] - time.time() + 10))
    end = time.monotonic() + 10
    snap = mailbox.snapshot(app, invocation)
    while not mailbox.ordinary_success(snap) and time.monotonic() < end:
        time.sleep(.05)
        snap = mailbox.snapshot(app, invocation)
    result = app.store.get(invocation.invocation_id)['result']['value']
    return value, snap, result.get('metadata', {}).get('opencode_version')


def write_prompt(path, text):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        stream.write(text)


def run_case(kind, output, args, agents, adapter, model, mailbox):
    state = output / (kind + '-state')
    prompt = output / (kind + '-prompt.txt')
    expected = 'STATE_TRIGGER_OK' if kind == 'state' else 'SCHEDULE_TRIGGER_OK'
    write_prompt(prompt, 'Reply exactly ' + expected + '.')
    source_prompt = output / (kind + '-source-prompt.txt')
    write_prompt(source_prompt, 'Reply exactly SOURCE_OK.')
    trigger = ({'mode': 'state', 'events': ['source.succeeded']} if kind == 'state'
               else {'mode': 'schedule', 'interval_seconds': 2})
    spec = agents.ApplicationSpec({'source': {'trigger': {'mode': 'call'}, 'prompt': str(source_prompt)},
        'target': {'trigger': trigger, 'prompt': str(prompt)}}, defaults={
            'runtime': {'model': model}, 'budget': {'seconds': args.budget,
                'agent_calls': 4, 'model_turns': 8}})
    report = {'status': 'not_run', 'checks': {}, 'host_close_completed': False}
    checks = report['checks']
    app = None
    invoked = False
    try:
        app = agents.AgentApp(spec, state_dir=state, adapter=adapter)
        app.start()
        checks['trigger_active_before_source'] = not app.triggers_status()['paused'] and 'target' in app.triggers_status()['targets']
        if kind == 'state':
            source = app.source({'request': 'trigger source'}, request_id='source')
            invoked = True
            source_output, source_snap, source_version = wait_finished(app, source, mailbox)
            report['source'] = source_snap
            report['source_opencode_version'] = source_version
            checks['source_output'] = source_output == 'SOURCE_OK'
            checks['source_ordinary'] = mailbox.ordinary_success(source_snap)
            checks['source_original_budget'] = (source_snap['frozen_budget']['seconds'] == args.budget
                and 0 < source_snap['deadline'] - source_snap['created'] <= args.budget)
            rows = until_occurrence(app, args.budget)
        else:
            rows = until_occurrence(app, min(args.budget, 15), pause=True)
            invoked = True
            checks['paused_immediately'] = app.triggers_status()['paused']
        report['occurrence_count_at_admission'] = len(rows)
        checks['single_occurrence'] = len(rows) == 1
        occurrence = rows[0]
        target = app.invocation(occurrence['invocation_id'])
        payload = json.loads(occurrence['payload'])
        root = app.store.get(occurrence['invocation_id'])
        checks['journal_root_binding'] = (occurrence['run_id'] == root['run_id']
            and occurrence['request_id'] == root['request_id'] and payload == root['input'])
        if kind == 'state':
            receipt = app.orchestrator.get_command_receipt(source.run.run_id, 'finish:' + source.invocation_id)
            origin = {'agent': 'source', 'run_id': source.run.run_id, 'invocation_id': source.invocation_id,
                      'generation': receipt['generation'], 'revision': receipt['revision'], 'state': receipt['state']}
            checks['exact_provenance'] = (payload == {'trigger': {'mode': 'state', 'event': 'source.succeeded', 'source': origin}}
                and json.loads(occurrence['source_id']) == origin and receipt['state'] == 'succeeded')
            checks['distinct_runs'] = occurrence['run_id'] != source.run.run_id
        else:
            metadata = epoch(app, occurrence)
            slot = occurrence['slot']
            report['schedule'] = {'slot': slot, 'epoch': occurrence['epoch'], 'cursor': metadata['cursor'],
                                  'interval_seconds': 2}
            checks['exact_slot_cursor'] = (type(slot) is int and slot % 2 == 0 and metadata['cursor'] == slot
                and occurrence['source_id'] == str(slot) and payload == {'trigger': {'mode': 'schedule',
                    'scheduled_at': slot, 'interval_seconds': 2}})
        target_output, target_snap, target_version = wait_finished(app, target, mailbox)
        report['target'] = target_snap
        report['target_opencode_version'] = target_version
        checks['target_output'] = target_output == expected
        checks['target_ordinary'] = mailbox.ordinary_success(target_snap)
        checks['original_budget'] = (target_snap['frozen_budget']['seconds'] == args.budget
            and target_snap['deadline'] == root['deadline'] and target_snap['usage']['agent_calls']['spent'] == 1
            and target_snap['usage']['model_turns']['spent'] > 0
            and 0 < target_snap['deadline'] - target_snap['created'] <= args.budget)
        checks['frozen_model'] = root['config']['runtime']['model'] == model
        checks['opencode_version'] = target_version == '1.18.32' and (kind != 'state' or source_version == target_version)
        for _ in range(3):
            app._pump()
        checks['no_repeat_three_pumps'] = len(occurrences(app)) == 1
        if kind == 'schedule':
            before = target_snap
            app.close(timeout=10)
            report['host_close_completed'] = True
            app = None
            app = agents.AgentApp(spec, state_dir=state, adapter=adapter)
            app.start()
            app._pump()
            reopened_rows = occurrences(app)
            reopened_target = app.invocation(occurrence['invocation_id'])
            reopened_snap = mailbox.snapshot(app, reopened_target)
            checks['reopen_paused_no_occurrence'] = app.triggers_status()['paused'] and len(reopened_rows) == 1
            checks['reopen_same_identity_result'] = (reopened_rows[0] == occurrence
                and reopened_target.run.wait(5) == expected and mailbox.ordinary_success(reopened_snap)
                and all(before[k] == reopened_snap[k] for k in ('invocation_id', 'run_id', 'deadline', 'frozen_budget', 'usage')))
            report['reopened_target'] = reopened_snap
        report['status'] = 'passed' if all(checks.values()) else 'failed'
    except Exception as exc:
        report['status'] = 'failed' if invoked else 'not_run'
        report['error_type'] = type(exc).__name__
        if app is not None:
            try:
                report['occurrence_count_on_error'] = len(occurrences(app))
            except Exception:
                pass
    finally:
        if app is not None:
            try:
                app.close(timeout=10)
                report['host_close_completed'] = True
            except Exception as exc:
                report['host_close_completed'] = False
                report['cleanup_error_type'] = type(exc).__name__
                report['status'] = 'failed'
    return report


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
    report = {'status': 'not_run', 'cases': {}}
    try:
        control = load('trigger_control', 'verify_agent_control.py')
        mailbox = load('trigger_mailbox', 'verify_agent_mailbox_native.py')
        agents, adapter, model, report['environment'] = control.native_environment(
            args.opencode, args.model, args.provider_resources)
        for kind in ('state', 'schedule'):
            report['cases'][kind] = run_case(kind, output, args, agents, adapter, model, mailbox)
        report['status'] = 'passed' if all(case['status'] == 'passed' for case in report['cases'].values()) else 'failed'
    except Exception as exc:
        report['error_type'] = type(exc).__name__
    finally:
        with os.fdopen(os.open(output / 'report.json', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            json.dump(report, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
