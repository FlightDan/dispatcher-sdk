"""Pluggable outer runtime adapters decoupled from core SDK."""

from __future__ import annotations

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
