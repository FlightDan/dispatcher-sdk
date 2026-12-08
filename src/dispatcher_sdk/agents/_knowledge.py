"""Versioned optimistic-concurrency KnowledgeStore and role-ACL ScopedKnowledge."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
import re
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import DatabaseManager, sdk_knowledge
from ..core.errors import canonical_json

_MAX_KNOWLEDGE_VALUE_BYTES = 256 * 1024
_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,127}\Z", re.ASCII)


class KnowledgeConflictError(ValueError):
    pass


class KnowledgePermissionError(PermissionError):
    pass


def _validate_k_name(name: str) -> str:
    if type(name) is not str or not _NAME_RE.fullmatch(name):
        raise ValueError("knowledge name must be an ASCII identifier of 1-128 characters")
    return name


def _validate_k_version(version: int | None, *, optional: bool = True) -> None:
    if version is None and optional:
        return
    if type(version) is not int or version < 1 or version > 9223372036854775807:
        raise ValueError("knowledge version must be a positive integer")


def _encode_k_value(value: Any) -> str:
    encoded = canonical_json(value)
    if len(encoded.encode("utf-8")) > _MAX_KNOWLEDGE_VALUE_BYTES:
        raise ValueError("knowledge value exceeds maximum serialized byte limit")
    return encoded


class KnowledgeStore:
    """Versioned optimistic-concurrency JSON store inside the single SDK database."""

    def __init__(self, db: DatabaseManager) -> None:
        self.db = db

    def read(self, name: str, version: int | None = None) -> dict[str, Any]:
        _validate_k_name(name)
        _validate_k_version(version)
        with self.db.connect() as conn:
            stmt = sa.select(sdk_knowledge.c.version, sdk_knowledge.c.value_json).where(sdk_knowledge.c.name == name)
            if version is None:
                stmt = stmt.order_by(sdk_knowledge.c.version.desc()).limit(1)
            else:
                stmt = stmt.where(sdk_knowledge.c.version == version)
            row = conn.execute(stmt).first()
            if row is None:
                raise KeyError((name, version))
            return {"name": name, "version": int(row[0]), "value": json.loads(row[1])}

    def commit(self, name: str, value: Any, expected_version: int | None) -> dict[str, Any]:
        _validate_k_name(name)
        _validate_k_version(expected_version)
        encoded = _encode_k_value(value)
        now = time.time()
        with self.db.begin() as conn:
            cur: Any = conn.execute(
                sa.select(sa.func.max(sdk_knowledge.c.version)).where(sdk_knowledge.c.name == name)
            ).scalar_one()
            if cur != expected_version:
                raise KnowledgeConflictError(
                    f"knowledge version conflict for {name!r}: expected {expected_version!r}, current {cur!r}"
                )
            new_version = 1 if cur is None else int(cur) + 1
            conn.execute(
                sa.insert(sdk_knowledge).values(
                    name=name,
                    version=new_version,
                    value_json=encoded,
                    created_at=now,
                )
            )
            return {"name": name, "version": new_version, "value": json.loads(encoded)}


class ScopedKnowledge:
    """Role-ACL-scoped knowledge view enforcing exact read/write name grants."""

    def __init__(self, store: KnowledgeStore, policy: Mapping[str, Any], active: Callable[[], bool]) -> None:
        grants: dict[str, frozenset[str]] = {}
        for action in ("read", "write"):
            names = policy.get(action, [])
            if type(names) is not list:
                raise ValueError("knowledge grants must be lists")
            grants[action] = frozenset(_validate_k_name(n) for n in names)
        self._store = store
        self._grants = grants
        self._active = active

    def read(self, name: str, version: int | None = None) -> dict[str, Any]:
        if name not in self._grants["read"] or not self._active():
            raise KnowledgePermissionError(f"knowledge read denied for {name!r}")
        return self._store.read(name, version)

    def commit(self, name: str, value: Any, expected_version: int | None) -> dict[str, Any]:
        if name not in self._grants["write"] or not self._active():
            raise KnowledgePermissionError(f"knowledge write denied for {name!r}")
        return self._store.commit(name, value, expected_version)


__all__ = [
    "KnowledgeConflictError",
    "KnowledgePermissionError",
    "KnowledgeStore",
    "ScopedKnowledge",
]
