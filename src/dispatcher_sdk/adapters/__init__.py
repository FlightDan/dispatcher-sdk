"""Pluggable outer runtime adapters decoupled from core SDK."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .callable import CallableAgentAdapter
    from .headless_cli import HeadlessCLIAdapter
    from .opencode import OpenCodeAdapter
    from .opensandbox import (
        OpenSandboxBackend,
        SandboxBackendError,
        SandboxObservation,
        SandboxOutcomeUnknown,
        SandboxPolicyError,
        SandboxResourceMissing,
        SandboxSpec,
    )

_SUBMODULES = frozenset({"callable", "headless_cli", "opencode", "opensandbox"})

_LAZY_EXPORTS: dict[str, str] = {
    "CallableAgentAdapter": ".callable",
    "HeadlessCLIAdapter": ".headless_cli",
    "OpenCodeAdapter": ".opencode",
    "OpenSandboxBackend": ".opensandbox",
    "SandboxBackendError": ".opensandbox",
    "SandboxObservation": ".opensandbox",
    "SandboxOutcomeUnknown": ".opensandbox",
    "SandboxPolicyError": ".opensandbox",
    "SandboxResourceMissing": ".opensandbox",
    "SandboxSpec": ".opensandbox",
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
    "CallableAgentAdapter",
    "HeadlessCLIAdapter",
    "OpenCodeAdapter",
    "OpenSandboxBackend",
    "SandboxBackendError",
    "SandboxObservation",
    "SandboxOutcomeUnknown",
    "SandboxPolicyError",
    "SandboxResourceMissing",
    "SandboxSpec",
]
