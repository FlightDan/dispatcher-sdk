"""One Windows native server in a kill-on-close Job; receipt proves empty Job.

The host provides a one-use hello token on stdin and authenticates the loopback
connection before sending the operation. No credential is passed to the server.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import selectors
import socket
import sys
import time

from ._native_windows import NativeJob
from .native_guard import _read_message, _send
from .native_ownership import _IDENTITY, receipt_signature
from .store import encode


def _receipt(operation):
    facts = {'operation_id': operation['operation_id'], **{key: operation[key] for key in _IDENTITY},
             'tree_cleanup': 'confirmed'}
    document = {'facts': facts, 'tag': receipt_signature(operation['capability'], facts)}
    path = Path(operation['receipt_dir']) / (operation['operation_id'] + '.json')
    # Exclusive final creation: a torn write is invalid and remains unknown;
    # no later operation may replace a receipt for this identity.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        stream.write(encode(document))
        stream.flush()
        os.fsync(stream.fileno())


def main():
    if os.name != 'nt' or len(sys.argv) < 3:
        return 2
    line = sys.stdin.buffer.readline(4097)
    if not line.endswith(b'\n') or len(line) > 4096:
        raise ValueError('invalid host handshake')
    hello = json.loads(line)
    if type(hello) is not dict or set(hello) != {'hello_token'} or type(hello['hello_token']) is not str or not hello['hello_token']:
        raise ValueError('invalid host handshake')
    port = int(sys.argv[1])
    if not 1 <= port <= 65535:
        raise ValueError('invalid loopback port')
    control = socket.create_connection(('127.0.0.1', port), timeout=5)
    control.set_inheritable(False)
    job = None
    operation = None
    launch_attempted = False
    try:
        _send(control, hello)
        operation = _read_message(control)
        control.settimeout(max(.001, operation['deadline'] - time.time()))
        _send(control, {'ready': True})
        try:
            message = _read_message(control)
        except (EOFError, OSError):
            message = None
        if message == {'start': True} and time.time() < operation['deadline']:
            launch_attempted = True
            try:
                job = NativeJob(sys.argv[2:])
            except BaseException as exc:
                if isinstance(exc, FileNotFoundError) or getattr(exc, '_native_precreation_failure', False):
                    launch_attempted = False
                raise
            job.resume()
            control.setblocking(False)
            with selectors.DefaultSelector() as selector:
                selector.register(control, selectors.EVENT_READ)
                while job.running() and time.time() < operation['deadline']:
                    if selector.select(min(.1, max(0, operation['deadline'] - time.time()))):
                        break
    finally:
        control.close()
        if job is not None:
            try:
                if job.cleanup(time.monotonic() + 5):
                    _receipt(operation)
            finally:
                job.close()
        elif operation is not None and not launch_attempted:
            # No child launch was attempted, or CreateProcessW deterministically
            # created no process. The guard owns no native tree.
            _receipt(operation)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
