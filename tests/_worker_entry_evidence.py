"""Opt-in process-local stage evidence for the inherited deadline fixture.

Installed during handler deserialization, before worker_ready. No SDK storage
is accessed. Sidecar writes add overhead; this is diagnostic, not a repair.
"""
import functools
from collections import deque
import json
import os
import time
import threading
from unittest.mock import patch
from pathlib import Path


def _restore(handler, directory):
    install(directory)
    return handler


class ProbedHandler:
    def __init__(self, handler, directory):
        self.handler = handler
        self.directory = str(directory)
        self.__execution_kernel_revision__ = handler.__execution_kernel_revision__

    def __call__(self, payload, context):
        return self.handler(payload, context)

    def __reduce__(self):
        return _restore, (self.handler, self.directory)


def supervisor_entry(directory, *args, **kwargs):
    # Spawn imports the original SDK entry in a fresh interpreter. The forked
    # worker installs its own recorder when deserializing ProbedHandler.
    from dispatcher_sdk.execution_kernel import _process_runtime
    install(directory, role='supervisor')
    return _process_runtime._supervisor_entry(*args, **kwargs)


def observe_all(directory):
    from contextlib import ExitStack
    from dispatcher_sdk.execution_kernel import _process_runtime
    stack = ExitStack()
    try:
        previous_pid = getattr(_process_runtime, '_test_entry_probe_pid', None)
        previous_flush = getattr(_process_runtime, '_test_entry_probe_flush', None)
        originals = install(directory, role='host')
        for target, method, original in originals:
            stack.callback(setattr, target, method, original)
        stack.callback(setattr, _process_runtime, '_test_entry_probe_pid', previous_pid)
        stack.callback(setattr, _process_runtime, '_test_entry_probe_flush', previous_flush)
        stack.callback(_process_runtime._test_entry_probe_flush)
        stack.enter_context(patch.object(_process_runtime, '_supervisor_entry',
            functools.partial(supervisor_entry, str(directory))))
        return stack
    except BaseException:
        stack.close()
        raise


def install(directory, *, role='worker'):
    from dispatcher_sdk.execution_kernel.context import HandlerContext
    from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
    from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
    from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
    from dispatcher_sdk.execution_kernel import _process_runtime

    # The PID guard must precede any inherited lock acquisition after fork.
    if getattr(_process_runtime, '_test_entry_probe_pid', None) == os.getpid():
        return []
    _process_runtime._test_entry_probe_pid = os.getpid()
    path = Path(directory) / ('worker-entry-%s.jsonl' % os.getpid())
    count = 0
    owner_pid = os.getpid()
    record_lock = threading.RLock()
    # Waiting parents sample repeatedly before a child even exists. Keep that
    # traffic separate from entry stages. Attempt one truncation marker per
    # category; failed/partial writes or termination still leave unknown gaps.
    limits = {'sampling': 1024, 'entry': 128}
    counts = dict.fromkeys(limits, 0)
    truncated = set()
    sampling = {'_begin_budget_sample', '_finish_budget_sample', '_ack_completion_clock'}
    sampling_tail = deque(maxlen=1024)
    sampling_seen = 0

    def flush_sampling_tail():
        if os.getpid() != owner_pid:
            return
        try:
            with record_lock:
                snapshot = {'pid': owner_pid, 'role': role, 'capacity': 1024,
                    'seen': sampling_seen, 'events': list(sampling_tail),
                    'limitation': 'Final host tail only; absent flush or earlier evicted events are unknown.'}
            path.with_name(path.stem + '-sampling-tail.json').write_text(json.dumps(snapshot))
        except Exception:
            pass

    _process_runtime._test_entry_probe_flush = flush_sampling_tail

    def record(stage, phase, error=None, facts=None):
        if os.getpid() != owner_pid:
            return
        with record_lock:
            write_record(stage, phase, error, facts)

    def write_record(stage, phase, error=None, facts=None):
        nonlocal count, sampling_seen
        try:
            bucket = 'sampling' if stage in sampling else 'entry'
            if bucket == 'sampling' and role == 'host':
                sampling_seen += 1
                tail_event = {'stage': stage, 'phase': phase, 'monotonic': time.monotonic(),
                              'thread': threading.get_ident(), 'sequence': sampling_seen}
                if facts:
                    tail_event.update(facts)
                if error is not None:
                    tail_event['error_type'] = type(error).__name__
                sampling_tail.append(tail_event)
            if counts[bucket] >= limits[bucket]:
                if bucket in truncated:
                    return
                truncated.add(bucket)
                stage, phase = 'probe_truncated', bucket
                error, facts = None, {'event_limit': limits[bucket]}
            else:
                counts[bucket] += 1
            count += 1
            event = {'pid': os.getpid(), 'role': role, 'thread': threading.get_ident(), 'sequence': count, 'stage': stage,
                     'phase': phase, 'monotonic': time.monotonic()}
            if facts:
                event.update(facts)
            if error is not None:
                event['error_type'] = type(error).__name__
                # Never stringify an arbitrary exception in a finally block.
                event['sampling_refusal'] = (
                    type(error) is BudgetClockUnknownError and
                    error.args == ('budget_clock_sample_unresolved:sampling',))
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, (json.dumps(event) + '\n').encode('ascii'))
            finally:
                os.close(fd)
        except Exception:
            # Missing/partial evidence is unknown. Never replace SDK outcomes.
            pass

    def wrap(original, label):
        @functools.wraps(original)
        def observed(*args, **kwargs):
            facts = {}
            if label in {'_begin_budget_sample', '_finish_budget_sample'}:
                # Exact primitive arguments only; never inspect arbitrary
                # objects while preserving an SDK return or exception.
                names = ('execution_id',) if label == '_begin_budget_sample' else ('token', 'execution_id')
                for index, name in enumerate(names, 1):
                    value = kwargs.get(name, args[index] if len(args) > index else None)
                    if type(value) is str and len(value) <= 256:
                        facts[name] = value
            record(label, 'begin', facts=facts)
            error = None
            try:
                result = original(*args, **kwargs)
                if label == '_begin_budget_sample' and type(result) is str and len(result) <= 256:
                    facts['token'] = result
                return result
            except BaseException as exc:
                error = exc
                raise
            finally:
                record(label, 'end', error, facts)
        observed._entry_probe_original = original
        return observed

    originals = []
    for target, method in (
            (HandlerContext, '_start_observation'),
            (HandlerContext, '_capture_entry_budget'),
            (HandlerContext, '_enter_handler'),
            (SQLiteKernel, '_checkpoint_handler_entry'),
            (SQLiteKernel, 'confirm_handler_entry'),
            (SQLiteKernel, '_begin_budget_sample'),
            (SQLiteKernel, '_finish_budget_sample'),
            (SQLiteKernel, '_ack_completion_clock'),
            (_KernelBudgetCapture, 'guarded_entry'),
            (_process_runtime, '_confirm_handler_entry'),
            (_process_runtime, '_receive_packet')):
        current = getattr(target, method)
        originals.append((target, method, current))
        original = getattr(current, '_entry_probe_original', current)
        setattr(target, method, wrap(original, method))
    record('probe_installed', 'end')
    return originals
