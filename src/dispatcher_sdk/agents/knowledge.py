"""Versioned, explicitly authorized JSON knowledge in an SDK-owned SQLite store.

Names are ASCII identifiers of 1-128 characters, starting with a letter or
underscore and otherwise containing letters, digits, underscores, dots or
hyphens. They are opaque keys, never filesystem paths. History is retained.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading


_MAX_KNOWLEDGE_VALUE_BYTES = 256 * 1024


class KnowledgeConflictError(ValueError):
    """The expected version does not match the current version."""


class KnowledgePermissionError(PermissionError):
    """The bound caller lacks permission or is no longer active."""


_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,127}\Z", re.ASCII)


def _name(name):
    if type(name) is not str or not _NAME.fullmatch(name):
        raise ValueError("knowledge name must be an ASCII identifier of 1-128 characters")
    return name


def _version(version, *, optional=True):
    if version is None and optional:
        return
    if type(version) is not int or version < 1 or version > 9223372036854775807:
        raise ValueError("knowledge version must be a positive SQLite integer")


def _json(value):
    # json.dumps alone accepts tuples and non-string dictionary keys; those are
    # not JSON values and can silently change on a round trip.
    stack = set()

    def visit(item):
        if item is None or type(item) in (bool, int, str):
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise ValueError("knowledge values must be finite JSON")
            return
        if type(item) not in (list, dict):
            raise ValueError("knowledge values must be JSON")
        identity = id(item)
        if identity in stack:
            raise ValueError("knowledge values must be acyclic JSON")
        stack.add(identity)
        try:
            if type(item) is dict:
                for key, child in item.items():
                    if type(key) is not str:
                        raise ValueError("JSON object keys must be strings")
                    visit(child)
            else:
                for child in item:
                    visit(child)
        finally:
            stack.remove(identity)

    try:
        visit(value)
        encoded = json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    except (RecursionError, OverflowError) as exc:
        raise ValueError("knowledge value is too deeply nested") from exc
    if len(encoded.encode("utf-8")) > _MAX_KNOWLEDGE_VALUE_BYTES:
        raise ValueError("knowledge value exceeds maximum serialized byte limit")
    return encoded


class KnowledgeStore:
    """Host-owned knowledge database. Each namespace starts at version 1."""

    def __init__(self, path, *, _lazy_create: bool = False):
        self.path = Path(path).absolute()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_lock = threading.Lock()
        if _lazy_create and not os.path.lexists(self.path):
            self._initialized = False
        else:
            self._initialized = False
            self._ensure_initialized()

    def _ensure_initialized(self):
        if getattr(self, "_initialized", True):
            return
        lock = getattr(self, "_init_lock", None)
        if lock is None:
            self._bootstrap_schema()
            self._initialized = True
            return
        with lock:
            if self._initialized:
                return
            self._bootstrap_schema()
            self._initialized = True

    def _validate_path_security(self, *, create: bool = False, write: bool = True) -> None:
        # Never os.open()+os.close() an existing SQLite database file: on POSIX,
        # closing any fd to the same inode releases all fcntl locks held by this process.
        try:
            info = os.lstat(self.path)
        except FileNotFoundError:
            if not create:
                raise
            if os.name == "posix":
                flags = (
                    os.O_WRONLY
                    | os.O_CREAT
                    | os.O_EXCL
                    | getattr(os, "O_NOFOLLOW", 0)
                    | getattr(os, "O_CLOEXEC", 0)
                )
                try:
                    fd = os.open(self.path, flags, 0o600)
                except FileExistsError:
                    info = os.lstat(self.path)
                else:
                    os.close(fd)
                    return
            else:
                return
        if stat.S_ISLNK(info.st_mode):
            raise PermissionError("knowledge store path cannot be a symlink")
        if not stat.S_ISREG(info.st_mode):
            raise PermissionError("knowledge store path must be a regular file")
        if os.name == "posix" and write and not os.access(self.path, os.W_OK):
            raise PermissionError("knowledge store path is not writable")

    def _bootstrap_schema(self):
        self._validate_path_security(create=True)
        with self._transaction(check_schema=False, _bootstrapping=True) as db:
            objects = db.execute("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").fetchall()
            if not objects:
                db.execute("CREATE TABLE knowledge_schema (version INTEGER NOT NULL)")
                db.execute("INSERT INTO knowledge_schema VALUES (1)")
                db.execute("CREATE TABLE knowledge_versions (name TEXT NOT NULL, version INTEGER NOT NULL, value TEXT NOT NULL, PRIMARY KEY(name, version))")
            self._check_schema(db)
        wal_db = sqlite3.connect(self.path, timeout=5)
        try:
            mode_row = wal_db.execute("PRAGMA journal_mode").fetchone()
            if mode_row is None or str(mode_row[0]).lower() != "wal":
                wal_db.execute("PRAGMA journal_mode = WAL")
        finally:
            wal_db.close()

    @staticmethod
    def _check_schema(db):
        try:
            versions = db.execute("SELECT version FROM knowledge_schema").fetchall()
            if versions != [(1,)]:
                raise ValueError("unsupported knowledge schema; explicit upgrade required")
            db.execute("SELECT name, version, value FROM knowledge_versions LIMIT 0")
        except sqlite3.DatabaseError as exc:
            raise ValueError("not a supported knowledge store") from exc

    @contextmanager
    def _transaction(self, *, check_schema=True, _bootstrapping=False):
        if not _bootstrapping:
            self._ensure_initialized()
        self._validate_path_security(create=_bootstrapping)
        db = sqlite3.connect(self.path, timeout=5)
        try:
            db.execute("PRAGMA trusted_schema = OFF")
            db.execute("PRAGMA synchronous = FULL")
            db.execute("BEGIN IMMEDIATE")
            if check_schema:
                self._check_schema(db)
            yield db
            db.commit()
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()

    @contextmanager
    def _readonly(self):
        self._ensure_initialized()
        self._validate_path_security(create=False, write=False)
        db = sqlite3.connect(self.path, timeout=5)
        try:
            db.execute("PRAGMA trusted_schema = OFF")
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            self._check_schema(db)
            yield db
        finally:
            if db.in_transaction:
                db.rollback()
            db.close()

    def read(self, name, version=None):
        return self._read(name, version, None)

    def _read(self, name, version, guard):
        _name(name)
        _version(version)
        with self._readonly() as db:
            if guard is not None:
                guard()
            if version is None:
                row = db.execute("SELECT version, value FROM knowledge_versions WHERE name=? ORDER BY version DESC LIMIT 1", (name,)).fetchone()
            else:
                row = db.execute("SELECT version, value FROM knowledge_versions WHERE name=? AND version=?", (name, version)).fetchone()
            if row is None:
                raise KeyError((name, version))
            return {"name": name, "version": row[0], "value": json.loads(row[1])}

    def commit(self, name, value, expected_version):
        return self._commit(name, value, expected_version, None)

    def _commit(self, name, value, expected_version, guard):
        _name(name)
        _version(expected_version)
        encoded = _json(value)
        with self._transaction() as db:
            if guard is not None:
                guard()
            row = db.execute("SELECT MAX(version) FROM knowledge_versions WHERE name=?", (name,)).fetchone()
            current = row[0]
            if current != expected_version:
                raise KnowledgeConflictError(f"knowledge version conflict for {name!r}: expected {expected_version!r}, current {current!r}")
            if current == 9223372036854775807:
                raise ValueError("knowledge version limit reached")
            new_version = 1 if current is None else current + 1
            db.execute("INSERT INTO knowledge_versions VALUES (?, ?, ?)", (name, new_version, encoded))
            return {"name": name, "version": new_version, "value": json.loads(encoded)}


class ScopedKnowledge:
    """Bound exact-name grants; writes and reads are independently authorized."""

    def __init__(self, store, policy, active):
        if not isinstance(store, KnowledgeStore) or not callable(active):
            raise TypeError("a KnowledgeStore and active callback are required")
        if type(policy) is not dict or set(policy) - {"read", "write"}:
            raise ValueError("knowledge policy accepts only read and write lists")
        grants = {}
        for action in ("read", "write"):
            names = policy.get(action, [])
            if type(names) is not list:
                raise ValueError("knowledge grants must be lists of exact names")
            grants[action] = frozenset(_name(name) for name in names)
        self._store, self._grants, self._active = store, grants, active

    def _guard(self, action, name):
        def check():
            if name not in self._grants[action] or not self._active():
                raise KnowledgePermissionError(f"knowledge {action} denied for {name!r}")
        return check

    def read(self, name, version=None):
        return self._store._read(name, version, self._guard("read", name))

    def commit(self, name, value, expected_version):
        return self._store._commit(name, value, expected_version, self._guard("write", name))
