"""Prestarted owners for potentially blocking host thread launches.

The public exit callback waits for work already admitted. It neither creates a
thread nor initiates a host stop. Exact launched threads are joined separately,
including when their launch completes after Python's initial thread joins.
"""
from __future__ import annotations

import atexit
from contextlib import contextmanager
import os
import queue
import threading
import time


# Registry allocations can run a Host finalizer on this same thread.
_lock = threading.RLock()
_launchers = set()
_closing = False


class HostOwner(threading.Thread):
    """An identified execution thread whose one operation is admitted later."""

    def __init__(self):
        super().__init__(name='runtime-host-idle-owner', daemon=True)
        self._inbox = queue.SimpleQueue()
        self._ready = threading.Event()
        self._operation = None
        self._admitted = False

    def bootstrap(self):
        threading.Thread.start(self)
        self._ready.wait()

    def bind(self, operation, name):
        if self._operation is not None:
            raise RuntimeError('host execution owner already bound')
        self._operation = operation
        self.name = name
        return self

    def begin(self):
        if self._admitted or self._operation is None:
            raise RuntimeError('host execution owner cannot be admitted')
        self._admitted = True
        self._inbox.put(self._operation)

    def retire(self):
        self._inbox.put(None)

    def run(self):
        self._ready.set()
        operation = self._inbox.get()
        try:
            if operation is not None:
                operation()
        finally:
            self._operation = None


class HostLauncher:
    def __init__(self, fork_guard=None):
        self._pid = os.getpid()
        self._fork_idle = True
        self._fork_guard = fork_guard
        self._queue = queue.SimpleQueue()
        self._entered = threading.Event()
        self._closed = False
        self._admission_lock = threading.RLock()
        self._admissions = set()
        self._retirement_queued = False
        self._retirement_inflight = False
        self._submission_retirement_errors = None
        self._tasks = []
        self._error = None
        self._owners = []
        self._thread = threading.Thread(target=self._run,
            name='runtime-host-launcher', daemon=True)
        # Registration precedes launch, including ambiguous start failures.
        with _lock:
            if _closing:
                raise RuntimeError('host launcher admission is closed')
            _launchers.add(self)
        try:
            self._thread.start()
            self._entered.wait()
            for _ in range(2):
                owner = HostOwner()
                self._owners.append(owner)
                owner.bootstrap()
        except BaseException:
            self.retire()
            raise

    def owner(self, role, operation, name):
        self._check_process()
        return self._owners[role].bind(operation, name)

    def _check_process(self):
        if os.getpid() != self._pid:
            raise RuntimeError('active host launcher cannot be used after fork')

    def submit(self, function, owner):
        self._check_process()
        # A registry entry owns both the callback and exact target before the
        # queue handoff. A failed handoff never authorizes a replacement.
        with self._admission_lock:
            ticket = object()
            submission_error = None
            try:
                self._admissions.add(ticket)
                if _closing or self._closed:
                    raise RuntimeError('host launcher admission is closed')
                task = [function, owner]
                # Inline cleanup is owned by this launcher's thread, which
                # exit already joins. Only distinct threads need tracking.
                if owner is not None:
                    self._tasks.append(task)
                self._queue.put(task)
            except BaseException as error:
                submission_error = error
                raise
            finally:
                self._admissions.discard(ticket)
                try:
                    self._queue_retirement_locked()
                except BaseException as retirement_error:
                    if submission_error is None:
                        raise
                    # Preserve the original failure unless cleanup raised an
                    # interrupt. Keep both exact objects without formatting.
                    if (isinstance(submission_error, Exception)
                            and not isinstance(retirement_error, Exception)):
                        chosen, other = retirement_error, submission_error
                    else:
                        chosen, other = submission_error, retirement_error
                    self._submission_retirement_errors = (chosen, other)
                    raise chosen

    def submit_until(self, function, owner, deadline):
        """Submit if admission can be acquired by a monotonic deadline."""
        self._check_process()
        with self._admission_until(deadline) as acquired:
            if not acquired:
                return False
            self.submit(function, owner)
            return True

    @contextmanager
    def _admission_until(self, deadline):
        already_owned = self._admission_lock._is_owned()
        try:
            if not already_owned:
                while not self._admission_lock.acquire(timeout=min(threading.TIMEOUT_MAX,
                        max(0.0, deadline - time.monotonic()))):
                    if time.monotonic() >= deadline:
                        yield False
                        return
            yield True
        finally:
            if not already_owned and self._admission_lock._is_owned():
                self._admission_lock.release()

    def mark_active(self):
        self._check_process()
        self._fork_idle = False

    def is_current_thread(self):
        return threading.current_thread() is self._thread

    def call(self, function, owner):
        """Resolve an admitted startup handoff outside the host's lock."""
        done = threading.Event()
        errors = []
        def invoke():
            try:
                function()
            except BaseException as exc:
                errors.append(exc)
            finally:
                done.set()
        self.submit(invoke, owner)
        done.wait()
        if errors:
            raise errors[0]

    def retire(self):
        # A child's finalizer cannot retire resources owned by the parent.
        if os.getpid() != self._pid:
            return
        with self._admission_lock:
            self._closed = True
            self._queue_retirement_locked()

    def retire_until(self, deadline):
        """Retire if admission can be acquired by a monotonic deadline."""
        if os.getpid() != self._pid:
            self.retire()
            return True
        with self._admission_until(deadline) as acquired:
            if not acquired:
                return False
            self.retire()
            return True

    def _queue_retirement_locked(self):
        # A finalizer may retire this launcher reentrantly during allocation or
        # queue handoff. Its sentinel must follow every in-flight admission.
        if (self._closed and not self._admissions and not self._retirement_queued
                and not self._retirement_inflight):
            try:
                self._retirement_inflight = True
                self._queue.put(None)
                self._retirement_queued = True
            finally:
                # An ambiguous sentinel put may safely be retried: admission
                # is closed and all accepted tasks precede either sentinel.
                self._retirement_inflight = False

    def _run(self):
        self._entered.set()
        while True:
            task = self._queue.get()
            if task is None:
                break
            try:
                task[0]()
            except BaseException as exc:
                # Callback failure remains attached to the exact launcher.
                # Host callbacks publish their own start error before raising.
                self._error = exc
            finally:
                task[0] = None
        # A failed start can precede publication of an already launched native
        # thread's identity. Retire this daemon, but retain that exact unknown
        # owner for exit observation rather than dropping its ownership graph.
        for owner in self._owners:
            owner.retire()
        for owner in self._owners:
            if owner.ident is not None:
                owner.join()
        for _, owner in self._tasks:
            if owner.ident is not None:
                owner.join()
        with _lock:
            if (all(owner.ident is not None for _, owner in self._tasks)
                    and all(owner.ident is not None for owner in self._owners)):
                _launchers.discard(self)

    def finish_at_exit(self):
        self.retire()
        if self._entered.is_set():
            self._thread.join()
        for _, owner in self._tasks:
            if owner.ident is not None and owner is not threading.current_thread():
                owner.join()


def _finish_launchers():
    global _closing
    with _lock:
        _closing = True
        launchers = tuple(_launchers)
    for launcher in launchers:
        launcher.finish_at_exit()


def _after_fork():
    global _lock, _launchers, _closing
    inherited = tuple(_launchers)
    _lock = threading.RLock()
    _launchers = set()
    _closing = False
    for launcher in inherited:
        # An idle host still works in a forked child. Do its independent
        # launcher acquisition in the fork boundary, before a timed stop.
        # Active parent work cannot be adopted by the child.
        if (launcher._fork_idle and not launcher._tasks and not launcher._admissions
                and not launcher._closed):
            guard = launcher._fork_guard
            if guard is not None:
                if not guard.acquire(blocking=False):
                    continue
                guard.release()
            launcher.__init__(fork_guard=guard)


atexit.register(_finish_launchers)
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_after_fork)
