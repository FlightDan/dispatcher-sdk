"""Verifier-only bounded dispatcher milestones; never execution authority.

Keep call arguments, return values and exceptions unchanged. No prompts,
payloads, credentials or exception messages are retained. In-memory logging
can perturb scheduling; this is diagnostic evidence, never native acceptance.
"""
from collections import deque
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
import threading
import time
from unittest.mock import patch


def _error_locations(error):
    # No linecache/source loaders or user exception formatters on this path.
    try:
        trace = BaseException.__traceback__.__get__(error, type(error))
        frames = deque(maxlen=8)
        for _ in range(64):
            if trace is None:
                break
            code = trace.tb_frame.f_code
            frames.append({'file': code.co_filename.rsplit('/', 1)[-1],
                           'function': code.co_name, 'line': trace.tb_lineno})
            trace = trace.tb_next
        return list(frames)
    except BaseException:
        return []


class DispatchObserver:
    def __init__(self, capacity=2048):
        self.capacity = capacity
        self.events = []
        self.tail = deque(maxlen=256)
        self.dropped = 0
        self._lock = threading.Lock()
        self._local = threading.local()
        self._sequence = 0
        self._lost = threading.Event()

    def emit(self, phase, **fields):
        # Never wait behind another diagnostic writer during SDK admission.
        if not self._lock.acquire(blocking=False):
            self._lost.set()
            self.dropped += 1
            return
        try:
            self._sequence += 1
            event = dict(sequence=self._sequence, phase=phase,
                monotonic=time.monotonic(), thread=threading.get_ident(),
                child=getattr(self._local, 'child', None), **fields)
            self.tail.append(event)
            if len(self.events) >= self.capacity:
                self._lost.set()
                self.dropped += 1
                return
            self.events.append(event)
        except Exception:
            self._lost.set()
        finally:
            self._lock.release()

    def snapshot(self):
        with self._lock:
            return dict(events=list(self.events), tail=list(self.tail) if self.dropped else [], dropped=self.dropped,
                recording_lost=self._lost.is_set(),
                limitation='Best effort in-memory milestones perturb scheduling. '
                           'Dropped events or missing phases cannot prove absence. '
                           'Untargeted idle run/claim calls and unscoped slow samples are omitted. '
                           'No model-inference or gate acceptance is inferred.')

    @contextmanager
    def observe(self):
        from dispatcher_sdk.execution_kernel.children import ChildService, _RetryWindow
        from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
        from dispatcher_sdk.execution_kernel.pending_settlements import PendingSettlements
        from dispatcher_sdk.execution_kernel._sqlite_execution import SQLiteKernel
        observer = self

        def wrap(cls, name, identify):
            original = getattr(cls, name)
            @wraps(original)
            def call(owner, *args, **kwargs):
                target = identify(args, kwargs)
                previous = getattr(observer._local, 'child', None)
                # Idle host workers call untargeted run_once continuously.
                # They must not consume the bounded child-dispatch evidence.
                if name in ('run_once', 'claim_and_start') and target is None and previous is None:
                    return original(owner, *args, **kwargs)
                if name == '_execute':
                    observer._local.child = target
                started = time.monotonic()
                observer.emit(name + '.begin', target=target, owner=id(owner))
                try:
                    result = original(owner, *args, **kwargs)
                except BaseException as error:
                    observer.emit(name + '.error', target=target, owner=id(owner),
                                  seconds=time.monotonic()-started,
                                  error_type=type(error).__name__,
                                  locations=_error_locations(error))
                    raise
                else:
                    observer.emit(name + '.end', target=target, owner=id(owner),
                                  seconds=time.monotonic()-started,
                                  claimed=(result is not None) if name == 'claim_and_start' else None)
                    return result
                finally:
                    if name == '_execute':
                        observer._local.child = previous
            return patch.object(cls, name, call)

        original_remaining = _RetryWindow.remaining
        original_submit = ThreadPoolExecutor.submit
        original_slot = InProcessRuntime._acquire_thread_slot
        original_admission = PendingSettlements.acquire

        def acquire_slot(runtime, *, child=False):
            result = original_slot(runtime, child=child)
            if not result:
                observer.emit('thread_slot.denied', owner=id(runtime), child_pool=child)
            return result

        def acquire_admission(pending):
            result = original_admission(pending)
            if result is None:
                observer.emit('settlement_admission.denied', owner=id(pending))
            return result

        def submit(pool, fn, *args, **kwargs):
            service = getattr(fn, '__self__', None)
            if isinstance(service, ChildService) and getattr(fn, '__name__', None) == '_execute':
                row = args[0] if args else kwargs['row']
                observer.emit('_execute.submit', target=row['child_execution_id'], owner=id(service))
            return original_submit(pool, fn, *args, **kwargs)

        def remaining(window):
            started = time.monotonic()
            try:
                return original_remaining(window)
            except BaseException as error:
                observer.emit('parent_sample.error', target=window.execution_id,
                              seconds=time.monotonic()-started,
                              error_type=type(error).__name__)
                raise
            finally:
                elapsed = time.monotonic()-started
                if elapsed >= .02 and getattr(observer._local, 'child', None) is not None:
                    observer.emit('parent_sample.slow', target=window.execution_id, seconds=elapsed)

        with ExitStack() as stack:
            stack.enter_context(wrap(ChildService, '_execute', lambda a,k:(a[0] if a else k['row'])['child_execution_id']))
            stack.enter_context(wrap(InProcessRuntime, 'adopt_child', lambda a,k:a[0] if a else k['execution_id']))
            stack.enter_context(wrap(InProcessRuntime, 'run_once', lambda a,k:k.get('execution_id')))
            stack.enter_context(wrap(SQLiteKernel, 'claim_and_start', lambda a,k:k.get('execution_id')))
            stack.enter_context(patch.object(_RetryWindow, 'remaining', remaining))
            stack.enter_context(patch.object(ThreadPoolExecutor, 'submit', submit))
            stack.enter_context(patch.object(InProcessRuntime, '_acquire_thread_slot', acquire_slot))
            stack.enter_context(patch.object(PendingSettlements, 'acquire', acquire_admission))
            yield self
