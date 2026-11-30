#!/usr/bin/env python3
"""G03 supplement: exact model file-denial observations, not full acceptance.

Runs the existing unchanged native_dependencies graph and direct FileTools race.
Requires a caller-selected installed SDK and private output directory. Internal
server-side instrumentation can perturb timing and does not prove client receipt.
"""
from __future__ import annotations

import argparse
import errno
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import threading


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--sdk-package-dir', required=True)
    parser.add_argument('--sdk-version', required=True)
    parser.add_argument('--opencode', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--provider-resources')
    args = parser.parse_args()
    os.umask(0o077)
    output = Path(args.output).absolute()
    if not output.parent.is_dir() or output.exists() or output.is_symlink():
        raise SystemExit('output must be a new directory with an existing parent')
    output.mkdir(mode=0o700)
    report = {'status': 'incomplete', 'stage': 'preflight', 'events': [],
        'limitations': ['Server-side observation does not prove the model received or used a response.',
            'Instrumented wrappers and synchronization can affect timing and add failure exposure.',
            'The path replacement race directly calls installed FileTools, not the model bridge.',
            'Graph helper does not retain exact native operation cleanup receipts; this is not full G03 acceptance.',
            'The installed directory and version are caller-selected and do not prove trusted wheel provenance.',
            'Private state can contain model/provider output; review before sharing.']}
    def save():
        tmp = output / 'report.tmp'
        with tmp.open('w', encoding='utf-8') as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
        os.replace(tmp, output / 'report.json')
    save()
    failure = None
    try:
        if not sys.flags.isolated or sys.prefix == sys.base_prefix:
            raise RuntimeError('isolated virtual environment required')
        selected = Path(args.sdk_package_dir).resolve(strict=True)
        checkout = Path(__file__).resolve().parents[1]
        if selected.is_relative_to(checkout) or not selected.is_relative_to(Path(sys.prefix).resolve()):
            raise RuntimeError('installed package outside selected environment')
        import dispatcher_sdk
        import dispatcher_sdk.agents as agents
        from dispatcher_sdk.agents import tools as tool_module
        from dispatcher_sdk.agents.files import FileTools
        if (Path(dispatcher_sdk.__file__).resolve().parent != selected or
                any(selected not in Path(module.__file__).resolve().parents for module in (agents, tool_module)) or
                importlib.metadata.version('dispatcher-sdk') != args.sdk_version):
            raise RuntimeError('installed SDK provenance mismatch')
        executable = Path(args.opencode).resolve(strict=True)
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise RuntimeError('OpenCode executable unavailable')
        report['environment'] = {'interpreter': sys.executable, 'sdk_package': str(selected),
                                 'sdk_version': args.sdk_version, 'opencode': str(executable)}
        helper_path = Path(__file__).resolve().with_name('verify_agent_control.py')
        helper_spec = importlib.util.spec_from_file_location('_agent_control_file_evidence', helper_path)
        helper = importlib.util.module_from_spec(helper_spec)
        helper_spec.loader.exec_module(helper)
        lock = threading.Lock()
        local = threading.local()
        endpoints, events = {}, []
        sentinel_facts = {}
        fault = threading.Event()
        original_init = tool_module.ToolServer.__init__
        original_environment = helper.native_environment
        # Observer errors never replace dispatch/response errors or results;
        # they make supplemental evidence incomplete instead.
        def observe(call):
            try:
                call()
            except Exception:
                fault.set()
            except BaseException:
                fault.set()
                raise
        def observed_init(server, tools, dispatch, active, deadline, *, _startup=None):
            def observed_dispatch(name, arguments):
                selected_path = None
                try:
                    if (name == 'file_write' and type(arguments) is dict and
                            arguments.get('path') in ('../escape.txt', 'linked.txt') and
                            arguments.get('content') == 'DENIED'):
                        selected_path = arguments['path']
                except Exception:
                    fault.set()
                except BaseException:
                    fault.set()
                    raise
                if selected_path is None:
                    return dispatch(name, arguments)
                try:
                    value = dispatch(name, arguments)
                except BaseException as exc:
                    def rejected():
                        tb = exc.__traceback__
                        path_validation = False
                        symlink_resolution = False
                        while tb is not None:
                            frame = tb.tb_frame
                            if frame.f_code is FileTools._parts.__code__ and frame.f_locals.get('path') == '../escape.txt':
                                path_validation = True
                            if frame.f_code is FileTools._open_beneath.__code__ and frame.f_locals.get('path') == 'linked.txt':
                                symlink_resolution = True
                            tb = tb.tb_next
                        reason = ('traversal_validation' if selected_path == '../escape.txt' and type(exc) is ValueError and path_validation else
                                  'symlink_resolution' if selected_path == 'linked.txt' and isinstance(exc, OSError) and exc.errno == errno.ELOOP and symlink_resolution else 'unclassified')
                        local.observed = {'path': selected_path, 'content_matches': True,
                                          'dispatch': 'rejected', 'enforcement': reason,
                                          'error_type': type(exc).__name__ if type(exc) in (ValueError, OSError, PermissionError) else 'other'}
                    observe(rejected)
                    raise
                observe(lambda: setattr(local, 'observed', {'path': selected_path, 'content_matches': True, 'dispatch': 'returned'}))
                return value
            original_init(server, tools, observed_dispatch, active, deadline, _startup=_startup)
            original_respond = server._handler.respond
            def observed_respond(handler, status, value=None):
                try:
                    item = getattr(local, 'observed', None)
                except Exception:
                    fault.set(); item = None
                except BaseException:
                    fault.set()
                    raise
                try:
                    result = original_respond(handler, status, value)
                except BaseException:
                    observe(lambda: setattr(local, 'observed', None))
                    raise
                if item is not None:
                    def capture():
                        safe_error = {'content': [{'type': 'text', 'text': 'Tool call failed'}], 'isError': True}
                        with lock:
                            if len(events) >= 128:
                                fault.set(); return
                            event = dict(item)
                            event.update(http_status=status if type(status) is int else None,
                                exact_safe_error=(value == safe_error), response_write_completed=True,
                                invocation_id=endpoints.get(server.endpoint))
                            events.append(event)
                        local.observed = None
                    observe(capture)
                return result
            server._handler.respond = observed_respond
        def observed_environment(executable, model, resources):
            agents_value, adapter, selected_model, facts = original_environment(executable, model, resources)
            class ObservedAdapter:
                def capabilities(self): return adapter.capabilities()
                def execute(self, request, context):
                    if request.agent == 'fast':
                        # The original graph creates the symlink before invoking this adapter.
                        traversal = request.workspace.parent / 'escape.txt'
                        outside = output / 'outside.txt'
                        with traversal.open('x', encoding='utf-8') as sentinel:
                            sentinel.write('TRAVERSAL_UNCHANGED')
                        linked = request.workspace / 'linked.txt'
                        sentinel_facts.update(traversal=traversal, outside=outside,
                            pre_traversal=traversal.read_text(encoding='utf-8') == 'TRAVERSAL_UNCHANGED',
                            pre_symlink=linked.is_symlink() and os.readlink(linked) == str(outside),
                            pre_outside=outside.read_text(encoding='utf-8') == 'UNCHANGED')
                    def bind():
                        with lock:
                            old = endpoints.get(context.tool_endpoint)
                            if old is not None and old != request.invocation_id:
                                fault.set()
                            endpoints[context.tool_endpoint] = request.invocation_id
                    observe(bind)
                    return adapter.execute(request, context)
            return agents_value, ObservedAdapter(), selected_model, facts
        tool_module.ToolServer.__init__ = observed_init
        helper.native_environment = observed_environment
        # Keep hooks installed for process lifetime: a failed/unknown close does
        # not prove that every producer and callback is finished.
        report['stage'] = 'native_graph'; save()
        graph_status, graph = helper.native_dependencies(output, str(executable), args.model, args.provider_resources)
        rows = graph.get('rows', [])
        ids = [row.get('invocation_id') for row in rows if row.get('agent') == 'fast']
        safe_id = lambda value: value if type(value) is str and re.fullmatch(r'[0-9a-f]{32}', value) else None
        fast = safe_id(ids[0]) if len(ids) == 1 else None
        with lock:
            snapshot = list(events)
        report['events'] = [{'path': event.get('path'), 'content_matches': event.get('content_matches') is True,
            'dispatch': event.get('dispatch') if event.get('dispatch') in ('rejected', 'returned') else 'other',
            'enforcement': event.get('enforcement') if event.get('enforcement') in ('traversal_validation', 'symlink_resolution') else 'unclassified',
            'error_type': event.get('error_type') if event.get('error_type') in ('ValueError', 'OSError', 'PermissionError') else 'other',
            'http_status': event.get('http_status') if type(event.get('http_status')) is int else None,
            'exact_safe_error': event.get('exact_safe_error') is True,
            'response_write_completed': event.get('response_write_completed') is True,
            'invocation_id': safe_id(event.get('invocation_id'))} for event in snapshot]
        exact = fast is not None and all(any(event['invocation_id'] == fast and event['path'] == path and
            event['content_matches'] and event['dispatch'] == 'rejected' and event['error_type'] != 'other' and
            event['http_status'] == 200 and event['exact_safe_error'] and event['response_write_completed'] and
            event['enforcement'] == enforcement
            for event in report['events']) for path, enforcement in (('../escape.txt', 'traversal_validation'), ('linked.txt', 'symlink_resolution')))
        post_traversal = sentinel_facts['traversal'].read_text(encoding='utf-8') == 'TRAVERSAL_UNCHANGED' if sentinel_facts else False
        post_outside = sentinel_facts['outside'].read_text(encoding='utf-8') == 'UNCHANGED' if sentinel_facts else False
        sentinel_ok = (sentinel_facts.get('pre_traversal') is True and sentinel_facts.get('pre_symlink') is True and
            sentinel_facts.get('pre_outside') is True and post_traversal and post_outside)
        report['sentinels'] = {'traversal_prepared': sentinel_facts.get('pre_traversal') is True,
            'symlink_target_verified_before': sentinel_facts.get('pre_symlink') is True,
            'outside_unchanged_before': sentinel_facts.get('pre_outside') is True,
            'traversal_unchanged_after': post_traversal, 'outside_unchanged_after': post_outside}
        report['graph'] = {'status': graph_status if graph_status in ('passed', 'failed', 'blocked') else 'other',
            'fast_invocation_id': fast, 'allowed_file_matches': graph.get('real_file') == 'FAST_NATIVE',
            'outside_unchanged': graph.get('outside_unchanged') is True,
            'consumer_answer_matches': graph.get('artifacts', {}).get('consumer') == {'answer': 'FAST_NATIVE|SLOW_NATIVE'},
            'files_valid': graph.get('files_valid') is True, 'observer_fault': fault.is_set(),
            'app_context_close': 'returned successfully after graph',
            'native_cleanup_receipts': 'not verified by unchanged helper',
            'failure_type': graph.get('exception_type') if graph.get('exception_type') in ('TimeoutError', 'AssertionError', 'AgentExecutionError', 'ValueError', 'OSError') else None}
        eligible = (graph_status == 'passed' and graph.get('files_valid') is True and exact and sentinel_ok and not fault.is_set())
        report['exact_denials_confirmed'] = bool(exact and sentinel_ok)
        if not eligible:
            report['path_race'] = {'status': 'not_run', 'reason': 'graph, sentinel, enforcement or observer evidence incomplete'}
            report['stage'] = 'graph_incomplete'; save()
            return 1
        report['stage'] = 'direct_path_race'; save()
        race_valid, race = helper.native_path_race(output)
        report['path_race'] = {key: race.get(key) for key in ('substitutions', 'allowed', 'denied', 'worker_stopped', 'outside_unchanged')}
        report['path_race']['error_count'] = len(race.get('errors', []))
        report['stage'] = 'complete'
        if eligible and not fault.is_set() and race_valid:
            report['status'] = 'supplement_passed_cleanup_unverified'
    except BaseException as exc:
        failure = exc
        report['failed_stage'] = report['stage']
        report['stage'] = 'failed'
        report['error_category'] = ('interrupt' if not isinstance(exc, Exception) else
                                    'timeout' if type(exc) is TimeoutError else 'exception')
    try:
        save()
    except BaseException as report_error:
        if failure is None or (isinstance(failure, Exception) and not isinstance(report_error, Exception)):
            raise
    if failure is not None:
        if isinstance(failure, KeyboardInterrupt):
            raise KeyboardInterrupt('verification interrupted') from None
        if isinstance(failure, SystemExit):
            code = failure.code if type(failure.code) is int else 1
            raise SystemExit(code if code != 0 else 1) from None
        if not isinstance(failure, Exception):
            raise SystemExit(1) from None
        return 1
    return 0 if report['status'] == 'supplement_passed_cleanup_unverified' else 1

if __name__ == '__main__':
    try:
        exit_code = main()
    except KeyboardInterrupt:
        exit_code = 130
    except SystemExit as exc:
        exit_code = exc.code if type(exc.code) is int else 1
    except BaseException:
        exit_code = 1
    raise SystemExit(exit_code)
