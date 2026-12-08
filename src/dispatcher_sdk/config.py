"""Unified DBOS dual-backend configuration (single SQLite state.sqlite3 or PostgreSQL)."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import stat
import sys
from typing import Literal
from urllib.parse import urlsplit

_SQLITE_FILENAME = "state.sqlite3"


@dataclass(frozen=True, slots=True)
class DatabaseTarget:
    """Normalized database target for DBOS and SDK control tables."""

    url: str
    backend: Literal["sqlite", "postgresql"]
    sqlite_path: Path | None
    state_dir: Path


def ensure_private_state_dir(state_dir: str | Path) -> Path:
    """Ensure ``state_dir`` exists as a real non-symlink private directory (mode 0700 on POSIX)."""
    raw = Path(state_dir)
    if raw.is_symlink():
        raise PermissionError(f"state_dir cannot be a symbolic link: {raw}")
    # Check ancestor symlinks only if any component already exists as symlink? Allow /tmp -> /private/tmp on macOS,
    # but reject symlink leaf directly for state_dir itself.
    raw.mkdir(parents=True, exist_ok=True, mode=0o700)
    resolved = raw.resolve()
    info = raw.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"state_dir must be a regular directory: {raw}")
    if sys.platform != "win32":
        if info.st_uid != os.getuid():
            raise PermissionError(f"state_dir must be owned by current user: {raw}")
        if info.st_mode & 0o077:
            raise PermissionError(f"state_dir must not be group/world accessible (expected 0700): {raw}")
    return resolved


def validate_sqlite_file_security(db_path: Path) -> None:
    """Validate an existing SQLite database file and sidecars are regular, non-symlink, and owner-only."""
    candidates = [db_path, *(db_path.with_name(db_path.name + suffix) for suffix in ("-wal", "-shm", "-journal"))]
    for candidate in candidates:
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise PermissionError(f"SQLite state file must be a regular non-symlink file: {candidate}")
        if sys.platform != "win32":
            if info.st_uid != os.getuid():
                raise PermissionError(f"SQLite state file must be owned by current user: {candidate}")
            if info.st_mode & 0o077:
                os.chmod(candidate, 0o600)


def normalize_database_url(database_url: str) -> str:
    """Normalize a database connection URL for SQLAlchemy + DBOS."""
    raw = database_url.strip()
    if raw.startswith("postgres://"):
        return "postgresql://" + raw[len("postgres://") :]
    return raw


def parse_sqlite_url_path(norm: str) -> Path:
    """Parse and strictly validate a ``sqlite:///`` database URL into a ``state.sqlite3`` Path."""
    if not norm.startswith("sqlite:///"):
        raise ValueError(f"expected sqlite:/// URL, got {norm!r}")
    raw_tail = norm[len("sqlite:///") :]
    parsed = urlsplit(norm)
    if (
        not raw_tail
        or "\x00" in raw_tail
        or "?" in raw_tail
        or "#" in raw_tail
        or parsed.query
        or parsed.fragment
        or raw_tail == ":memory:"
        or raw_tail.lower().startswith("file:")
    ):
        raise ValueError(
            f"SQLite database_url must be a plain file path without query, fragment, or URI options: {norm!r}"
        )
    raw_p = Path(raw_tail)
    if raw_p.name != _SQLITE_FILENAME:
        raise ValueError(
            f"Only a single {_SQLITE_FILENAME!r} SQLite file is permitted, got {raw_p.name!r}"
        )
    return raw_p


def resolve_database_target(
    state_dir: str | Path,
    *,
    database_url: str | None = None,
) -> DatabaseTarget:
    """Resolve DBOS + SDK database URL from ``state_dir`` and optional ``database_url``."""
    resolved_dir = ensure_private_state_dir(state_dir)
    if database_url is not None:
        norm = normalize_database_url(database_url)
        if norm.startswith("postgresql://") or norm.startswith("postgresql+"):
            return DatabaseTarget(
                url=norm,
                backend="postgresql",
                sqlite_path=None,
                state_dir=resolved_dir,
            )
        if norm.startswith("sqlite:///"):
            raw_p = parse_sqlite_url_path(norm)
            validate_sqlite_file_security(raw_p)
            sqlite_path = raw_p.parent.resolve() / raw_p.name
            validate_sqlite_file_security(sqlite_path)
            return DatabaseTarget(
                url=f"sqlite:///{sqlite_path.as_posix()}",
                backend="sqlite",
                sqlite_path=sqlite_path,
                state_dir=resolved_dir,
            )
        raise ValueError(f"Unsupported database_url scheme (expected sqlite:/// or postgresql://): {database_url!r}")

    db_file = resolved_dir / _SQLITE_FILENAME
    validate_sqlite_file_security(db_file)
    return DatabaseTarget(
        url=f"sqlite:///{db_file.as_posix()}",
        backend="sqlite",
        sqlite_path=db_file,
        state_dir=resolved_dir,
    )


__all__ = [
    "DatabaseTarget",
    "ensure_private_state_dir",
    "normalize_database_url",
    "parse_sqlite_url_path",
    "resolve_database_target",
    "validate_sqlite_file_security",
]
