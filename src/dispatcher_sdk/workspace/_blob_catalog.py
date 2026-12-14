"""Shared publication pins and collection locks for a content-addressed directory."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import os
import sys
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Iterator
import time
from uuid import uuid4

from ..core._atomic_file import publish_exclusive
from ..core.errors import WorkspaceBusyError

if TYPE_CHECKING:
    from ..core.db import DatabaseManager


publication: ContextVar[str | None] = ContextVar("blob_publication", default=None)


@contextmanager
def _file_lock(path: Path, *, exclusive: bool, wait: bool = True) -> Iterator[None]:
    with path.open("a+b") as lock:
        if sys.platform == "win32":
            import ctypes
            import msvcrt
            from ctypes import wintypes

            class Overlapped(ctypes.Structure):
                _fields_ = [("internal", ctypes.c_size_t), ("internal_high", ctypes.c_size_t),
                            ("offset", wintypes.DWORD), ("offset_high", wintypes.DWORD), ("event", wintypes.HANDLE)]

            api = ctypes.WinDLL("kernel32", use_last_error=True)
            api.LockFileEx.argtypes = [
                wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped),
            ]
            api.LockFileEx.restype = wintypes.BOOL
            api.UnlockFileEx.argtypes = [
                wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped),
            ]
            api.UnlockFileEx.restype = wintypes.BOOL
            flags = (2 if exclusive else 0) | (0 if wait else 1)
            handle = wintypes.HANDLE(msvcrt.get_osfhandle(lock.fileno()))
            overlap = Overlapped()
            if not api.LockFileEx(handle, flags, 0, 1, 0, ctypes.byref(overlap)):
                code = ctypes.get_last_error()
                if code == 33:
                    raise WorkspaceBusyError("blob root is in use")
                raise ctypes.WinError(code)
            try:
                yield
            finally:
                api.UnlockFileEx(handle, 0, 1, 0, ctypes.byref(overlap))
        else:
            import fcntl
            flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            try:
                fcntl.flock(lock, flags | (0 if wait else fcntl.LOCK_NB))
            except BlockingIOError as exc:
                raise WorkspaceBusyError("blob root is in use") from exc
            yield


class BlobCatalog:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.pins = root / "_pins"
        self._offline = threading.local()

    def mark_managed(self, db: DatabaseManager) -> None:
        import sqlalchemy as sa
        from ..core.db import sdk_kv_meta, upsert_row

        # Persist the database identity so an engine pointed at a different
        # database cannot collect this directory using an unrelated live set.
        with db.begin() as conn:
            values = {"namespace": "blob_catalog", "k": "identity", "v": uuid4().hex, "updated_at": time.time()}
            upsert_row(conn, sdk_kv_meta, values=values, conflict_cols=("namespace", "k"), update_cols=())
            identity: str = conn.execute(sa.select(sdk_kv_meta.c.v).where(
                sdk_kv_meta.c.namespace == "blob_catalog", sdk_kv_meta.c.k == "identity")).scalar_one()
        marker = self.root / ".managed"
        try:
            publish_exclusive(marker, identity.encode("ascii"))
        except FileExistsError:
            if marker.read_text("ascii") != identity:
                raise ValueError("blob directory is owned by a different SDK database")

    @contextmanager
    def access(self, *, offline: bool = False) -> Iterator[None]:
        with _file_lock(self.root / ".maintenance.lock", exclusive=offline, wait=False):
            if not offline:
                yield
                return
            self._offline.owner_pid = os.getpid()
            try:
                yield
            finally:
                self._offline.owner_pid = None

    @contextmanager
    def collecting(self) -> Iterator[set[str]]:
        with _file_lock(self.root / ".publication.lock", exclusive=True):
            pins = {p.name for p in self.pins.glob("*/*")}
            if not self.offline_owned():
                pins.update(p.name for p in (self.root / "_inputs").glob("*"))
            yield pins

    def _pin_directory(self, owner: str) -> Path:
        if len(owner) != 32 or any(ch not in "0123456789abcdef" for ch in owner):
            raise ValueError("invalid blob publication owner")
        return self.pins / owner

    @contextmanager
    def installing(self, digest: str, owner: str | None) -> Iterator[None]:
        with self.access(), _file_lock(self.root / ".publication.lock", exclusive=False):
            if owner:
                directory = self._pin_directory(owner)
                directory.mkdir(parents=True, exist_ok=True, mode=0o700)
                (directory / digest).touch()
            elif (self.root / ".managed").exists():
                # A handle published outside a ticket may be submitted later.
                directory = self.root / "_inputs"
                directory.mkdir(exist_ok=True, mode=0o700)
                (directory / digest).touch()
            yield

    def release(self, owner: str) -> None:
        with _file_lock(self.root / ".publication.lock", exclusive=True):
            directory = self._pin_directory(owner)
            if directory.is_dir():
                for path in directory.iterdir():
                    path.unlink()
                directory.rmdir()

    def offline_owned(self) -> bool:
        return getattr(self._offline, "owner_pid", None) == os.getpid()

    @contextmanager
    def publication(self) -> Iterator[str]:
        owner = uuid4().hex
        token = publication.set(owner)
        try:
            yield owner
        finally:
            publication.reset(token)
            self.release(owner)
