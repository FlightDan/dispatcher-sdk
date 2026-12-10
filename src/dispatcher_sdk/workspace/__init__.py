"""Immutable Triad physical layer: CAS BlobStore, shared bare GitStore, and workspace confinement."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._paths import BuildCacheMount, normalize_relative_path, resolve_confined_file
    from .blobs import BlobStore
    from .git_store import GitStore, MergeResult

_SUBMODULES = frozenset({"blobs", "git_store"})

_LAZY_EXPORTS: dict[str, str] = {
    "BuildCacheMount": "._paths",
    "normalize_relative_path": "._paths",
    "resolve_confined_file": "._paths",
    "BlobStore": ".blobs",
    "GitStore": ".git_store",
    "MergeResult": ".git_store",
}


def __getattr__(name: str) -> Any:
    mod_path = _LAZY_EXPORTS.get(name)
    if mod_path is not None:
        mod = importlib.import_module(mod_path, __name__)
        val = getattr(mod, name)
        globals()[name] = val
        return val
    if name in _SUBMODULES:
        mod = importlib.import_module(f".{name}", __name__)
        globals()[name] = mod
        return mod
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


__all__ = [
    "BlobStore",
    "BuildCacheMount",
    "GitStore",
    "MergeResult",
    "normalize_relative_path",
    "resolve_confined_file",
]
