"""Host-coordinated ownership for writable workspace grant roots.

The registry and its ancestors must be protected from untrusted writers and
stable. All hosts sharing a root must use this registry and stable, unaliased
root paths. Advisory locks do not confine other processes or external tools.
"""
from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time

from .._sqlite_errors import is_sqlite_contention
from .files import FileTools
from .resource_ownership import _identity
from .store import AgentConflictError, encode
import json


class WorkspaceBusyError(RuntimeError):
    """An owner, missing cleanup proof, or deadline prevents admission."""


def _directory(value):
    raw = os.fspath(value)
    if not isinstance(raw, str):
        raise ValueError("workspace paths must be text")
    parts = FileTools._parts(raw, absolute=True)
    if not parts or raw != '/' + '/'.join(parts):
        raise ValueError("workspace paths must be canonical non-root absolute directories")
    try:
        fd = FileTools._open_root(parts)
    except OSError as exc:
        raise ValueError("workspace paths must exist without symlinks") from exc
    try:
        info = os.fstat(fd)
        return parts, (info.st_dev, info.st_ino)
    finally:
        os.close(fd)


def _overlap(a, b):
    return FileTools._under(a, b) or FileTools._under(b, a)


class WorkspaceOwnership:
    """Registry-backed whole-grant ownership; trusted host verifies cleanup proof."""

    def __init__(self, *, workspace_roots, registry, state_dir):
        if not FileTools._linux_openat2_supported():
            raise NotImplementedError("safe workspace roots require Linux openat2")
        if not isinstance(workspace_roots, (tuple, list)) or not workspace_roots:
            raise ValueError("explicit workspace roots are required")
        state, _ = _directory(state_dir)
        registry_parts, _ = _directory(registry)
        if _overlap(state, registry_parts):
            raise ValueError("workspace registry and Agent state must not overlap")
        self.state = '/' + '/'.join(state)
        self.registry = Path('/' + '/'.join(registry_parts))
        mode = self.registry.stat().st_mode
        if not stat.S_ISDIR(mode) or mode & 0o077:
            raise PermissionError("workspace registry must be host-protected mode 0700")
        roots = [_directory(path) for path in workspace_roots]
        for i, (parts, inode) in enumerate(roots):
            if _overlap(parts, state) or _overlap(parts, registry_parts):
                raise ValueError("workspace roots must not overlap state or registry")
            if any(_overlap(parts, old) or inode == old_inode for old, old_inode in roots[:i]):
                raise ValueError("workspace grant roots overlap or alias")
        self.roots = tuple(sorted('/' + '/'.join(parts) for parts, _ in roots))
        self._mutex = threading.RLock()
        self._held = {}
        self._closed = False
        db_path = self.registry / 'workspace.sqlite3'
        fd = os.open(db_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_nlink != 1:
                raise PermissionError("workspace registry database must be private")
        finally:
            os.close(fd)
        self._db_path = db_path
        with self._connect(5) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN IMMEDIATE')
            version = db.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1):
                raise ValueError("unsupported workspace registry schema")
            if version == 0:
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchone():
                    raise ValueError("foreign workspace registry")
                db.execute('CREATE TABLE roots (id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE, device INTEGER NOT NULL, inode INTEGER NOT NULL)')
                db.execute('CREATE TABLE owners (root_id INTEGER PRIMARY KEY, state_dir TEXT NOT NULL, identity TEXT NOT NULL, roots TEXT NOT NULL)')
                db.execute('CREATE TABLE releases (sequence INTEGER PRIMARY KEY, state_dir TEXT NOT NULL, identity TEXT NOT NULL, roots TEXT NOT NULL, proof TEXT NOT NULL)')
                db.execute('PRAGMA user_version=1')
            known = db.execute('SELECT id,path,device,inode FROM roots').fetchall()
            for parts, inode in roots:
                path = '/' + '/'.join(parts)
                for _, old_path, dev, ino in known:
                    old_parts = FileTools._parts(old_path, absolute=True)
                    if old_path == path:
                        if (dev, ino) != inode:
                            raise ValueError("workspace grant root changed identity")
                    elif _overlap(parts, old_parts) or inode == (dev, ino):
                        raise ValueError("workspace grant conflicts with registered root")
                db.execute('INSERT OR IGNORE INTO roots(path,device,inode) VALUES(?,?,?)', (path, *inode))
            db.commit()

    @contextmanager
    def _connect(self, timeout):
        db = sqlite3.connect(self._db_path, timeout=max(0, timeout))
        try:
            db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA synchronous=FULL')
            with db:
                yield db
        finally:
            db.close()

    def resolve(self, config):
        if not isinstance(config, dict) or set(config) != {'mode', 'path', 'shared'}:
            raise ValueError("invalid workspace configuration")
        mode, primary, shared = config['mode'], config['path'], config['shared']
        if mode not in ('private', 'persistent', 'shared') or not isinstance(shared, list):
            raise ValueError("invalid workspace configuration")
        if (mode == 'private' and (primary is not None or shared)) or (mode == 'persistent' and (primary is None or shared)) or (mode == 'shared' and (primary is not None or not shared)):
            raise ValueError("workspace fields do not match mode")
        paths = ([primary] if mode == 'persistent' else shared)
        canonical, used = [], set()
        for path in paths:
            parts, _ = _directory(path)
            matches = [root for root in self.roots if FileTools._under(parts, FileTools._parts(root, absolute=True))]
            if len(matches) != 1:
                raise ValueError("workspace path is outside host grant roots")
            canonical.append('/' + '/'.join(parts))
            used.add(matches[0])
        if len(set(canonical)) != len(canonical):
            raise ValueError("duplicate workspace path")
        return {'primary': canonical[0] if mode == 'persistent' else None,
                'shared': tuple(canonical) if mode == 'shared' else (), 'roots': tuple(sorted(used))}

    @staticmethod
    def _remaining(deadline, active, monotonic_deadline):
        if not active():
            raise WorkspaceBusyError("workspace admission ended")
        remaining = min(deadline - time.time(), monotonic_deadline - time.monotonic())
        if remaining <= 0:
            raise WorkspaceBusyError("workspace admission ended")
        return remaining

    @contextmanager
    def _admission_mutex(self, deadline, active, monotonic_deadline):
        while True:
            remaining = self._remaining(deadline, active, monotonic_deadline)
            if self._mutex.acquire(timeout=min(.02, remaining)):
                break
        try:
            self._remaining(deadline, active, monotonic_deadline)
            yield
        finally:
            self._mutex.release()

    @staticmethod
    def _sqlite_busy(exc):
        return is_sqlite_contention(exc)

    def _admission_roots(self, roots, deadline, active, monotonic_deadline):
        while True:
            remaining = self._remaining(deadline, active, monotonic_deadline)
            try:
                with self._connect(min(.02, remaining)) as db:
                    return [db.execute('SELECT id,path FROM roots WHERE path=?', (root,)).fetchone() for root in roots]
            except sqlite3.OperationalError as exc:
                if not self._sqlite_busy(exc):
                    raise
                time.sleep(min(.01, self._remaining(deadline, active, monotonic_deadline)))

    @contextmanager
    def _admission_transaction(self, deadline, active, monotonic_deadline):
        # Retry only before the transaction starts. Once writing begins, never
        # replay an ambiguous mutation or grant a fresh admission window.
        while True:
            remaining = self._remaining(deadline, active, monotonic_deadline)
            db = sqlite3.connect(self._db_path, timeout=min(.02, remaining))
            try:
                db.execute('BEGIN IMMEDIATE')
            except sqlite3.OperationalError as exc:
                db.close()
                if not self._sqlite_busy(exc):
                    raise
                time.sleep(min(.01, self._remaining(deadline, active, monotonic_deadline)))
                continue
            break
        try:
            self._remaining(deadline, active, monotonic_deadline)
            yield db
            self._remaining(deadline, active, monotonic_deadline)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _acquire(self, roots, deadline, active, monotonic_deadline):
        import fcntl

        fds = []
        try:
            for root_id, _ in roots:
                fd = os.open(self.registry / f'root-{root_id}.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_nlink != 1:
                    os.close(fd)
                    raise PermissionError("workspace lock must be private")
                fds.append(fd)
                while True:
                    remaining = self._remaining(deadline, active, monotonic_deadline)
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        time.sleep(min(.02, remaining))
            return fds
        except BaseException:
            for fd in reversed(fds):
                os.close(fd)
            raise

    def reserve(self, identity, paths, *, active):
        identity = _identity(identity)
        roots = tuple(paths['roots'])
        if not roots or roots != tuple(sorted(set(roots))) or any(root not in self.roots for root in roots):
            raise ValueError("invalid resolved workspace roots")
        key = encode(identity)
        root_data = encode(roots)
        monotonic_deadline = time.monotonic() + max(0., identity['deadline'] - time.time())
        with self._admission_mutex(identity['deadline'], active, monotonic_deadline):
            if self._closed:
                raise WorkspaceBusyError("workspace registry is closed")
            if key in self._held:
                if self._held[key][0] != roots:
                    raise AgentConflictError("workspace replay differs")
                return
        rows = self._admission_roots(roots, identity['deadline'], active, monotonic_deadline)
        fds = self._acquire(rows, identity['deadline'], active, monotonic_deadline)
        try:
            with self._admission_mutex(identity['deadline'], active, monotonic_deadline):
                if self._closed:
                    raise WorkspaceBusyError("workspace registry is closed")
                with self._admission_transaction(identity['deadline'], active, monotonic_deadline) as db:
                    for root_id, _ in rows:
                        if db.execute('SELECT 1 FROM owners WHERE root_id=?', (root_id,)).fetchone():
                            raise WorkspaceBusyError("workspace has an unresolved owner")
                    for (saved,) in db.execute('SELECT DISTINCT identity FROM owners WHERE state_dir=?', (self.state,)):
                        if json.loads(saved)['invocation_id'] == identity['invocation_id']:
                            raise AgentConflictError("workspace invocation identity differs")
                    if db.execute('SELECT 1 FROM releases WHERE state_dir=? AND identity=?', (self.state, key)).fetchone():
                        raise AgentConflictError("released workspace owner cannot replay")
                    for root_id, _ in rows:
                        db.execute('INSERT INTO owners VALUES(?,?,?,?)', (root_id, self.state, key, root_data))
                self._held[key] = (roots, fds)
        except BaseException:
            for fd in reversed(fds):
                os.close(fd)
            raise

    def pending_own(self):
        with self._connect(1) as db:
            rows = db.execute('SELECT DISTINCT identity,roots FROM owners WHERE state_dir=? ORDER BY identity', (self.state,)).fetchall()
        return [{'identity': json.loads(identity), 'roots': tuple(json.loads(roots))} for identity, roots in rows]

    def locally_reserved(self, identity, roots):
        """Check the local lock descriptors and durable rows for an owner.

        This is a snapshot under the workspace mutex. Callers must serialize
        subsequent use with local release/close; storage errors propagate.
        Matching descriptors do not independently prove that flock is held;
        the durable rows quarantine the roots for participating hosts.
        """
        identity = _identity(identity)
        roots = tuple(roots)
        if not roots or roots != tuple(sorted(set(roots))) or any(root not in self.roots for root in roots):
            raise ValueError("invalid resolved workspace roots")
        key, root_data = encode(identity), encode(roots)
        with self._mutex:
            held = self._held.get(key)
            if self._closed or held is None or held[0] != roots or len(held[1]) != len(roots):
                return False
            try:
                db = sqlite3.connect(self._db_path.as_uri() + '?mode=rw', uri=True, timeout=1)
                db.execute('PRAGMA trusted_schema=OFF')
                db.execute('PRAGMA query_only=ON')
                db.execute('BEGIN')
            except (sqlite3.OperationalError, PermissionError) as exc:
                if 'db' in locals():
                    try:
                        if db.in_transaction:
                            db.rollback()
                    except Exception:
                        pass
                    try:
                        db.close()
                    except Exception:
                        pass
                msg = str(exc).lower()
                if not isinstance(exc, PermissionError) and 'readonly' not in msg and 'read-only' not in msg and 'permission' not in msg:
                    raise
                db = sqlite3.connect(self._db_path.as_uri() + '?mode=ro', uri=True, timeout=1)
                db.execute('PRAGMA trusted_schema=OFF')
                db.execute('PRAGMA query_only=ON')
                db.execute('BEGIN')
            try:
                rows = db.execute(
                    'SELECT r.id,r.path,o.state_dir,o.identity,o.roots '
                    'FROM owners o JOIN roots r ON r.id=o.root_id '
                    'WHERE o.identity=? AND o.state_dir=? ORDER BY r.path',
                    (key, self.state),
                ).fetchall()
            finally:
                if db.in_transaction:
                    db.rollback()
                db.close()
            if ([row[1] for row in rows] != list(roots)
                    or any(row[2:] != (self.state, key, root_data) for row in rows)):
                return False
            try:
                for row, fd in zip(rows, held[1]):
                    actual = os.fstat(fd)
                    expected = os.stat(self.registry / f'root-{row[0]}.lock', follow_symlinks=False)
                    if (not stat.S_ISREG(actual.st_mode) or not stat.S_ISREG(expected.st_mode)
                            or (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino)):
                        return False
            except OSError:
                return False
            return True

    def _retire(self, identity, roots, proof):
        key, root_data = encode(identity), encode(roots)
        with self._connect(1) as db:
            db.execute('BEGIN IMMEDIATE')
            rows = db.execute('SELECT r.path,o.state_dir,o.identity,o.roots FROM owners o JOIN roots r ON r.id=o.root_id WHERE o.identity=? AND o.state_dir=? ORDER BY r.path', (key, self.state)).fetchall()
            if [row[0] for row in rows] != list(roots) or any(row[3] != root_data for row in rows):
                raise AgentConflictError("workspace ownership differs")
            db.execute('INSERT INTO releases(state_dir,identity,roots,proof) VALUES(?,?,?,?)', (self.state, key, root_data, encode(proof)))
            db.execute('DELETE FROM owners WHERE state_dir=? AND identity=?', (self.state, key))
            db.commit()

    def release(self, identity, proof, *, verify):
        identity = _identity(identity)
        key = encode(identity)
        with self._mutex:
            if key not in self._held:
                raise AgentConflictError("workspace owner is not held by this host")
            if verify(identity, proof) is not True:
                raise WorkspaceBusyError("workspace cleanup is not proven")
            roots, fds = self._held[key]
            self._retire(identity, roots, proof)
            del self._held[key]
            for fd in reversed(fds):
                os.close(fd)

    def reconcile(self, identity, *, proof_callback):
        """Retire only a same-state old owner after trusted exact cleanup proof."""
        identity = _identity(identity)
        key = encode(identity)
        with self._mutex:
            if key in self._held:
                raise AgentConflictError("live owner must use release")
            if self._closed:
                raise WorkspaceBusyError("workspace registry is closed")
        matches = [item for item in self.pending_own() if encode(item['identity']) == key]
        if len(matches) != 1:
            raise AgentConflictError("same-state workspace owner not found")
        roots = matches[0]['roots']
        with self._connect(1) as db:
            rows = [db.execute('SELECT id,path FROM roots WHERE path=?', (root,)).fetchone() for root in roots]
        # Reconciliation has its own bounded control window; it never grants execution time.
        fds = self._acquire(rows, time.time() + 1, lambda: True, time.monotonic() + 1)
        try:
            with self._mutex:
                if self._closed:
                    raise WorkspaceBusyError("workspace registry is closed")
                proof = proof_callback(identity)
                if proof is None or proof is False:
                    raise WorkspaceBusyError("workspace cleanup is not proven")
                self._retire(identity, roots, proof)
        finally:
            for fd in reversed(fds):
                os.close(fd)

    def close(self):
        """Drop local locks; unresolved durable owners remain reserved."""
        with self._mutex:
            self._closed = True
            for _, fds in self._held.values():
                for fd in reversed(fds):
                    os.close(fd)
            self._held.clear()
