"""Wall-clock admission for operation-local SQLite transactions."""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable, Iterator, TypeVar
import weakref

from ._sqlite_errors import is_sqlite_contention


_T = TypeVar("_T")


class _PathWriteGate:
    __slots__ = ("cond", "owner", "__weakref__")

    def __init__(self) -> None:
        self.cond = threading.Condition(threading.Lock())
        self.owner: int | None = None


_WRITE_GATES_LOCK = threading.Lock()
_WRITE_GATES: weakref.WeakValueDictionary[str, _PathWriteGate] = weakref.WeakValueDictionary()


def _path_write_gate(path: Any) -> _PathWriteGate | None:
    if path is None:
        return None
    text = str(path)
    if text == ":memory:":
        return None
    key = str(Path(path).expanduser().resolve(strict=False))
    with _WRITE_GATES_LOCK:
        gate = _WRITE_GATES.get(key)
        if gate is None:
            gate = _PathWriteGate()
            _WRITE_GATES[key] = gate
        return gate


@contextmanager
def inprocess_write_gate(
    path: Any,
    *,
    deadline: float,
    expired_factory: Callable[[], BaseException],
) -> Iterator[None]:
    gate = _path_write_gate(path)
    if gate is None:
        yield
        return
    ident = threading.get_ident()
    acquired = False
    with gate.cond:
        while gate.owner is not None:
            if gate.owner == ident:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise expired_factory()
            gate.cond.wait(remaining)
        else:
            gate.owner = ident
            acquired = True
    try:
        yield
    finally:
        if acquired:
            with gate.cond:
                if gate.owner == ident:
                    gate.owner = None
                    gate.cond.notify()


def begin_immediate(connection: sqlite3.Connection) -> None:
    """Acquire a writer without native busy backoff missing short free slots.

    Keep the connection's existing admission allowance. Only BEGIN retries;
    the original busy policy is restored before any transaction body or COMMIT.
    """
    timeout_ms = connection.execute("PRAGMA busy_timeout").fetchone()[0]
    if timeout_ms == 0:
        connection.execute("BEGIN IMMEDIATE")
        return
    deadline = time.monotonic() + timeout_ms / 1000
    connection.execute("PRAGMA busy_timeout=0")
    try:
        retry_sqlite_admission(lambda: connection.execute("BEGIN IMMEDIATE"),
            deadline=deadline, expired=TimeoutError("SQLite writer admission elapsed"))
    except BaseException as error:
        try:
            connection.execute(f"PRAGMA busy_timeout={timeout_ms}")
        except BaseException as restoration_error:
            raise error from restoration_error
        raise
    else:
        connection.execute(f"PRAGMA busy_timeout={timeout_ms}")


def retry_sqlite_admission(operation: Callable[[], _T], *, deadline: float,
                           expired: Exception,
                           transaction_retained: Callable[[], bool] | None = None) -> _T:
    """Retry only an admission operation, never its caller's business body.

    COMMIT callers require a retained transaction after a genuine busy error.
    A successful COMMIT is returned even if native durability I/O took longer:
    elapsed time cannot revoke an established receipt or justify work replay.
    """
    last_busy = None
    delay = .001
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if last_busy is not None:
                raise last_busy
            raise expired
        try:
            return operation()
        except sqlite3.OperationalError as error:
            if (not is_sqlite_contention(error)
                    or (transaction_retained is not None and not transaction_retained())):
                raise
            last_busy = error
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(delay, remaining))
            delay = min(.004, delay * 2)
