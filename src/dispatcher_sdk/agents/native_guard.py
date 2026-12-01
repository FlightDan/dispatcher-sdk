"""Linux subreaper for one SDK-fenced native invocation.

Only this guard kills its unreaped children. The control socket is the host
liveness signal; the native server never inherits it. A receipt means ECHILD,
not that an external model message was applied or absent.
"""
from __future__ import annotations

import ctypes
import json
import os
from pathlib import Path
import selectors
import signal
import socket
import subprocess
import sys
import time

from .native_ownership import _IDENTITY, receipt_signature
from .store import encode


# Linux wait.h: include clone children whose exit signal is not SIGCHLD.
_WAIT_ALL = 0x40000000


def _read_message(sock):
    data = bytearray()
    while b'\n' not in data:
        block = sock.recv(4096)
        if not block:
            raise EOFError('control connection closed')
        data.extend(block)
        if len(data) > 32768:
            raise ValueError('control message too large')
    line, extra = bytes(data).split(b'\n', 1)
    if extra:
        raise ValueError('unexpected control bytes')
    return json.loads(line)


def _send(sock, value):
    sock.sendall((encode(value) + '\n').encode())


def _enable_subreaper():
    if not sys.platform.startswith('linux') or not Path('/proc/self/task').exists():
        raise RuntimeError('Linux subreaper unavailable')
    libc = ctypes.CDLL(None, use_errno=True)
    value = ctypes.c_int()
    if libc.prctl(36, 1, 0, 0, 0) != 0 or libc.prctl(37, ctypes.byref(value), 0, 0, 0) != 0 or value.value != 1:
        raise OSError(ctypes.get_errno(), 'cannot establish subreaper')


def _children():
    return [int(item) for item in Path('/proc/self/task', str(os.getpid()), 'children').read_text().split()]


def _cleanup(deadline):
    # No other thread or signal handler calls waitpid. An unreaped direct
    # child's PID cannot be reused before this guard signals or reaps it.
    while True:
        try:
            while True:
                pid, _ = os.waitpid(-1, os.WNOHANG | _WAIT_ALL)
                if pid == 0:
                    break
        except ChildProcessError:
            return True
        for pid in _children():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        if time.monotonic() >= deadline:
            return False
        time.sleep(.01)


def _receipt(operation):
    facts = {'operation_id': operation['operation_id'], **{key: operation[key] for key in _IDENTITY},
             'tree_cleanup': 'confirmed'}
    document = {'facts': facts, 'tag': receipt_signature(operation['capability'], facts)}
    directory = Path(operation['receipt_dir'])
    temporary = directory / ('.guard-' + operation['operation_id'])
    final = directory / (operation['operation_id'] + '.json')
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(encode(document))
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, final, follow_symlinks=False)
        directory_fd = os.open(directory, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    if len(sys.argv) < 3:
        return 2
    control = socket.socket(fileno=int(sys.argv[1]))
    control.set_inheritable(False)
    operation = None
    server = None
    subreaper_ready = False
    launch_attempted = False
    try:
        operation = _read_message(control)
        _enable_subreaper()
        subreaper_ready = True
        _send(control, {'ready': True})
        control.settimeout(max(.001, operation['deadline'] - time.time()))
        try:
            message = _read_message(control)
        except (EOFError, OSError):
            message = None
        control.setblocking(False)
        if message == {'start': True} and time.time() < operation['deadline']:
            launch_attempted = True
            server = subprocess.Popen(sys.argv[2:], stdin=subprocess.DEVNULL, close_fds=True)
            selector = selectors.DefaultSelector()
            try:
                selector.register(control, selectors.EVENT_READ)
                while server.poll() is None and time.time() < operation['deadline']:
                    if selector.select(timeout=min(.1, max(0, operation['deadline'] - time.time()))):
                        # Any command or EOF revokes this one guard.
                        break
            finally:
                selector.close()
    finally:
        control.close()
        # Refuse to manufacture cleanup if subreaper establishment failed after
        # a spawn attempt. If launch was never attempted, no child was spawned.
        if operation is not None and (not launch_attempted or (subreaper_ready and _cleanup(time.monotonic() + 5))):
            _receipt(operation)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
