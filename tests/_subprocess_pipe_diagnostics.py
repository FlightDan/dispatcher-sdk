"""Opt-in, best-effort evidence for a subprocess.run output-collection stall.

This module is deliberately not integrated with the installed-suite runner.
The native subprocess.run implementation still owns capture, waits, timeout,
kill, and communication. No pipe descriptors are duplicated or read here;
no process is signalled or reaped. Linux procfs observations are incomplete
point-in-time evidence, not proof of EOF or a complete process tree.

The Linux instrumentation depends on CPython's Python-level subprocess.run
implementation and its Popen/communicate control flow and function internals.
"""
import collections
import json
import os
from pathlib import Path
import subprocess
import stat
import sys
import tempfile
import threading
import time
import types

from tests._linux_pipe_snapshot import _identity, snapshot_pipe_writers


class PrivateLiveSink:
    """One invocation's bounded JSONL sink, created before running a child.

    The private directory is retained for the caller to collect and remove;
    removing it while the daemon is active simply causes writes to fail.
    No fsync or completion guarantee is provided. An I/O error may leave an
    unfinished final record, and a daemon write may race a reader or removal.
    Only use as this helper's sink: arbitrary records supplied by callers have
    not been sanitized.
    """

    def __init__(self, *, directory=None, max_bytes=262144, max_records=100):
        if type(max_bytes) is not int or not 1 <= max_bytes <= 1048576:
            raise ValueError('max_bytes must be between 1 and 1048576')
        if type(max_records) is not int or not 1 <= max_records <= 1000:
            raise ValueError('max_records must be between 1 and 1000')
        self.directory = Path(tempfile.mkdtemp(prefix='pipe-diagnostic-', dir=directory))
        self.path = self.directory / 'observations.jsonl'
        self.max_bytes, self.max_records = max_bytes, max_records
        self._bytes = self._records = 0
        self._bound = False
        self._failed = False

    def _bind(self):
        if self._bound:
            raise ValueError('live sink already bound')
        self._bound = True

    def __call__(self, record):
        if self._failed or self._records >= self.max_records:
            return
        try:
            data = (json.dumps(record, separators=(',', ':'), ensure_ascii=True) + '\n').encode('ascii')
            if len(data) > self.max_bytes - self._bytes:
                return
            # Reserve even on error or partial write, maintaining strict bounds.
            self._records += 1
            self._bytes += len(data)
            flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, 'O_NOFOLLOW', 0)
            fd = os.open(self.path, flags, 0o600)
            try:
                remaining = memoryview(data)
                while remaining:
                    written = os.write(fd, remaining)
                    if written <= 0:
                        raise OSError('sink write made no progress')
                    remaining = remaining[written:]
            finally:
                os.close(fd)
        except (OSError, TypeError, ValueError, OverflowError):
            self._failed = True

    def read_complete_records(self):
        """Read complete JSONL records; ignore a live or failed trailing write."""
        try:
            with self.path.open('rb') as source:
                data = source.read(self.max_bytes + 1)
        except FileNotFoundError:
            return []
        if len(data) > self.max_bytes:
            raise ValueError('live sink exceeds byte limit')
        lines = data.split(b'\n')[:-1]
        return [json.loads(line) for line in lines]


class RunPipeDiagnostics:
    """Collect bounded snapshots concurrently without holding subprocess pipes.

    ``run`` accepts the same arguments as ``subprocess.run``. Read ``snapshot``
    from another thread even if run is still blocked in the stdlib timeout
    cleanup path. The diagnostic thread is daemonized and never joined by run;
    procfs latency is not bounded. Only one run may use each instance.
    """

    def __init__(self, *, interval=.25, max_pids=128, max_tasks=256,
                 max_fds=2048, max_samples=32, sink=None):
        if type(interval) not in (int, float) or not 0 < interval <= 60:
            raise ValueError('interval must be positive and at most 60 seconds')
        if any(type(v) is not int or v <= 0 for v in (max_pids, max_tasks, max_fds, max_samples)):
            raise ValueError('diagnostic bounds must be positive integers')
        self.interval = float(interval)
        self.max_pids, self.max_tasks, self.max_fds = max_pids, max_tasks, max_fds
        self._samples = collections.deque(maxlen=max_samples)
        self._lock = threading.Lock()
        self._done = threading.Event()
        self._started = False
        self._state = 'not_started'
        if sink is not None and not callable(sink):
            raise TypeError('sink must be callable')
        if isinstance(sink, PrivateLiveSink):
            sink._bind()
        self._sink = sink

    def snapshot(self):
        with self._lock:
            return {'state': self._state, 'samples': list(self._samples)}

    def _publish(self, state, sample=None):
        with self._lock:
            self._state = state
            if sample is not None:
                self._samples.append(sample)

    def _observe_publish(self, state, sample):
        self._publish(state, sample)
        if self._sink is not None:
            try:
                self._sink({'state': state, 'sample': sample})
            except Exception:
                pass

    def _observe(self, process, inodes):
        try:
            if not inodes:
                self._observe_publish('unavailable', {'reason': 'pipe_identity_unavailable'})
                return
            root = process.pid
            known = {}
            try:
                identity = _identity(Path('/proc') / str(root))
                known[root] = identity[1]
            except (OSError, ValueError, UnicodeError):
                self._observe_publish('unavailable', {'reason': 'child_identity_unavailable', 'child_pid': root})
                return
            while not self._done.is_set():
                pending = list(known)
                visited = set()
                unknown = ['descendant_coverage_unverified', 'root_identity_race', 'pipe_identity_race']
                task_count = 0
                while pending and len(visited) < self.max_pids:
                    pid = pending.pop(0)
                    if pid in visited:
                        continue
                    visited.add(pid)
                    path = Path('/proc') / str(pid)
                    try:
                        before = _identity(path)
                        if before[1] != known[pid]:
                            unknown.append('process_changed')
                            continue
                        with os.scandir(path / 'task') as tasks:
                            for task in tasks:
                                if task_count >= self.max_tasks:
                                    unknown.append('task_limit')
                                    break
                                task_count += 1
                                if not task.name.isdecimal():
                                    unknown.append('task_unavailable')
                                    continue
                                try:
                                    with (Path(task.path) / 'children').open(encoding='ascii') as children:
                                        data = children.read(65537)
                                    if len(data) > 65536:
                                        unknown.append('children_limit')
                                        data = data[:65536].rsplit(' ', 1)[0]
                                    for value in data.split():
                                        if not value.isdecimal() or int(value) <= 0:
                                            unknown.append('invalid_child_identity')
                                            continue
                                        child = int(value)
                                        if child not in known:
                                            if len(known) >= self.max_pids:
                                                unknown.append('pid_limit')
                                                break
                                            try:
                                                child_ident = _identity(Path('/proc') / str(child))
                                                if child_ident[0] != pid:
                                                    unknown.append('child_reparented')
                                                    continue
                                                known[child] = child_ident[1]
                                            except (OSError, ValueError, UnicodeError):
                                                unknown.append('child_unavailable')
                                                continue
                                        pending.append(child)
                                except (OSError, ValueError, UnicodeError):
                                    unknown.append('children_unavailable')
                        if _identity(path)[1] != before[1]:
                            unknown.append('process_changed')
                    except (OSError, ValueError, UnicodeError):
                        unknown.append('process_unavailable')
                if pending:
                    unknown.append('pid_limit')
                selection = [(pid, start) for pid, start in known.items()]
                writers = snapshot_pipe_writers(selection, inodes, max_pids=self.max_pids,
                    max_fds=self.max_fds, max_inodes=2)
                try:
                    root_info = _identity(Path('/proc') / str(root))
                    root_state = root_info[2] if root_info[1] == known[root] else 'changed'
                except (OSError, ValueError, UnicodeError):
                    root_state = 'unavailable'
                self._observe_publish('observing', {'monotonic': time.monotonic(), 'child_pid': root,
                    'child_start_ticks': known[root], 'child_state': root_state, 'pipe_inodes': inodes,
                    'known_processes': selection, 'writers': writers['writers'],
                    'incomplete': bool(unknown) or writers['incomplete'],
                    'unknown': sorted(set(unknown + writers['unknown']))})
                self._done.wait(self.interval)
        except Exception:
            self._observe_publish('unavailable', {'reason': 'diagnostic_error'})

    def run(self, *args, **kwargs):
        with self._lock:
            if self._started:
                raise RuntimeError('diagnostics object already used')
            self._started = True
            self._state = 'starting'
        if (sys.platform != 'linux' or sys.implementation.name != 'cpython'
                or not Path('/proc/self/fd').is_dir()):
            self._publish('unsupported')
            return subprocess.run(*args, **kwargs)
        diagnostic = self
        try:
            class ObservedPopen(subprocess.Popen):
                def communicate(self, *communicate_args, **communicate_kwargs):
                    # run has entered the Popen context and its exception cleanup
                    # before this hook, including for asynchronous interrupts.
                    if not getattr(self, '_diagnostic_attempted', False):
                        self._diagnostic_attempted = True
                        try:
                            inodes = []
                            for stream in (self.stdout, self.stderr):
                                if stream is not None:
                                    try:
                                        info = os.fstat(stream.fileno())
                                        if stat.S_ISFIFO(info.st_mode) and info.st_ino > 0 and info.st_ino not in inodes:
                                            inodes.append(info.st_ino)
                                    except (OSError, ValueError):
                                        pass
                            threading.Thread(target=diagnostic._observe, args=(self, inodes), daemon=True,
                                             name='subprocess-pipe-diagnostics').start()
                        except Exception:
                            diagnostic._publish('unavailable', {'reason': 'observer_start_failed'})
                    return super().communicate(*communicate_args, **communicate_kwargs)
        except (TypeError, AttributeError):
            self._publish('unsupported')
            return subprocess.run(*args, **kwargs)
        # Clone the stdlib function with an isolated globals mapping. Its code,
        # defaults, TimeoutExpired, kill, and communicate logic stay native;
        # other threads and callers never see a patched subprocess.Popen.
        try:
            original_run = subprocess.run
            if (not isinstance(original_run, types.FunctionType)
                    or original_run.__globals__.get('Popen') is not subprocess.Popen
                    or not {'Popen', 'communicate', 'kill', 'wait'} <= set(original_run.__code__.co_names)):
                raise TypeError('unsupported subprocess implementation')
            globals_copy = dict(original_run.__globals__)
            globals_copy['Popen'] = ObservedPopen
            native_run = types.FunctionType(original_run.__code__, globals_copy,
                original_run.__name__, original_run.__defaults__, original_run.__closure__)
            native_run.__kwdefaults__ = original_run.__kwdefaults__
        except (AttributeError, TypeError, ValueError):
            self._publish('unsupported')
            return subprocess.run(*args, **kwargs)
        try:
            return native_run(*args, **kwargs)
        finally:
            self._done.set()
