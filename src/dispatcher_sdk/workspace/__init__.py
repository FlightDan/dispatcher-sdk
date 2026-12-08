"""Immutable Triad physical layer: CAS BlobStore, shared bare GitStore, and workspace confinement."""

from __future__ import annotations

from ._paths import BuildCacheMount, normalize_relative_path, resolve_confined_file
from .blobs import BlobStore
from .git_store import GitStore, MergeResult

__all__ = [
    "BlobStore",
    "BuildCacheMount",
    "GitStore",
    "MergeResult",
    "normalize_relative_path",
    "resolve_confined_file",
]
