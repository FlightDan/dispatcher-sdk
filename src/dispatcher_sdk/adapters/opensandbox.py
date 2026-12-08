"""Optional OpenSandbox 0.1.16 remote container backend (zero third-party imports at import time)."""

from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import timedelta
import hashlib
from importlib.metadata import PackageNotFoundError, version
import json
import math
import os
import posixpath
import shlex
import time
from types import SimpleNamespace
from typing import Any, ClassVar, Iterator
from urllib.parse import urlsplit


class SandboxBackendError(RuntimeError):
    def __init__(self, message: str, *, code: str = "sandbox_error") -> None:
        self.code = code
        super().__init__(message)


class SandboxPolicyError(SandboxBackendError):
    pass


class SandboxOutcomeUnknown(SandboxBackendError):
    pass


class SandboxResourceMissing(SandboxBackendError):
    pass


@dataclass(frozen=True, slots=True)
class SandboxObservation:
    state: str
    exit_code: int | None = None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SandboxSpec:
    image: str
    source: str
    interpreter: tuple[str, ...] = ("python3",)
    cwd: str = "/workspace"
    artifacts: tuple[str, ...] = ()
    resources: dict[str, str] | None = None
    network_policy: dict[str, Any] | None = None

    def to_payload(self) -> dict[str, Any]:
        return {
            "image": self.image,
            "source": self.source,
            "interpreter": list(self.interpreter),
            "cwd": self.cwd,
            "artifacts": list(self.artifacts),
            "resources": self.resources,
            "network_policy": self.network_policy,
        }


_SUPPORTED_SDK = "0.1.16"
_OPERATION_LABEL = "dispatcher_operation"


def _sdk() -> Any:
    try:
        installed = version("opensandbox")
    except PackageNotFoundError:
        raise SandboxPolicyError("Install dispatcher-sdk[opensandbox] to use this backend", code="dependency_missing") from None
    if installed != _SUPPORTED_SDK:
        raise SandboxPolicyError("This adapter requires opensandbox==0.1.16", code="unsupported_sdk_version")
    from opensandbox.config import ConnectionConfigSync
    from opensandbox.models.execd import RunCommandOpts
    from opensandbox.models.sandboxes import NetworkPolicy, SandboxFilter
    from opensandbox.sync.manager import SandboxManagerSync
    from opensandbox.sync.sandbox import SandboxSync
    from opensandbox.transport import RetryPolicy

    return SimpleNamespace(
        ConnectionConfig=ConnectionConfigSync,
        Sandbox=SandboxSync,
        Manager=SandboxManagerSync,
        RunCommandOpts=RunCommandOpts,
        NetworkPolicy=NetworkPolicy,
        SandboxFilter=SandboxFilter,
        RetryPolicy=RetryPolicy,
    )


class _Budget:
    def __init__(self, seconds: float) -> None:
        if type(seconds) not in (int, float) or not math.isfinite(seconds) or not (0 < seconds <= 86400):
            raise SandboxPolicyError("timeout must be positive finite seconds", code="invalid_timeout")
        self.end = time.monotonic() + seconds

    def remaining(self) -> float:
        rem = self.end - time.monotonic()
        if rem <= 0:
            raise SandboxOutcomeUnknown("Sandbox operation budget exhausted", code="operation_timeout")
        return rem


def _identity(value: str) -> str:
    if type(value) is not str or not value.strip() or "\0" in value or len(value) > 4096:
        raise SandboxPolicyError("Invalid sandbox operation identity", code="invalid_identity")
    return value


def _operation_token(operation_key: str) -> str:
    digest = hashlib.sha256(_identity(operation_key).encode("utf-8")).digest()
    return base64.b32encode(digest).decode("ascii").rstrip("=").lower()


@contextmanager
def _translate(operation: str) -> Iterator[None]:
    try:
        yield
    except SandboxBackendError:
        raise
    except Exception as exc:
        if getattr(exc, "status_code", None) == 404 and operation in {"start", "inspect", "collect"}:
            raise SandboxResourceMissing("Sandbox resource is no longer available", code="resource_missing") from None
        raise SandboxOutcomeUnknown(f"OpenSandbox {operation} outcome could not be established", code=f"{operation}_unknown") from None


def _close(client: Any) -> None:
    if client is not None:
        try:
            client.close()
        except Exception:
            pass


@dataclass(frozen=True, slots=True)
class OpenSandboxBackend:
    domain: str
    protocol: str = "http"
    api_key_env: str = "OPEN_SANDBOX_API_KEY"
    use_server_proxy: bool = True
    sandbox_ttl_seconds: float = 3600.0
    max_output_bytes: int = 64 * 1024
    max_artifact_bytes: int = 1024 * 1024
    max_total_artifact_bytes: int = 4 * 1024 * 1024
    name: ClassVar[str] = "opensandbox"

    def __post_init__(self) -> None:
        if type(self.domain) is not str or not self.domain or len(self.domain) > 1024:
            raise SandboxPolicyError("invalid domain", code="invalid_config")
        parsed = urlsplit("//" + self.domain)
        if not parsed.hostname or parsed.username is not None or parsed.password is not None or parsed.path or parsed.query or parsed.fragment:
            raise SandboxPolicyError("domain must not contain credentials or paths", code="invalid_config")
        if self.protocol not in ("http", "https") or type(self.use_server_proxy) is not bool:
            raise SandboxPolicyError("invalid protocol or proxy setting", code="invalid_config")
        if not self.api_key_env.isidentifier():
            raise SandboxPolicyError("api_key_env must be an identifier", code="invalid_config")

    @property
    def revision(self) -> str:
        digest = hashlib.sha256(json.dumps(asdict(self), sort_keys=True).encode()).hexdigest()
        return f"1-sdk-{_SUPPORTED_SDK}-{digest}"

    def _config(self, sdk: Any, budget: _Budget) -> Any:
        return sdk.ConnectionConfig(
            domain=self.domain,
            protocol=self.protocol,
            api_key=os.environ.get(self.api_key_env, ""),
            use_server_proxy=self.use_server_proxy,
            disable_metrics=True,
            request_timeout=timedelta(seconds=budget.remaining()),
            retry_policy=sdk.RetryPolicy.disabled(),
        )

    def create(self, spec: SandboxSpec, *, operation_key: str, timeout: float) -> str:
        budget = _Budget(timeout)
        token = _operation_token(operation_key)
        sdk = _sdk()
        client = None
        with _translate("create"):
            try:
                client = sdk.Sandbox.create(
                    spec.image,
                    metadata={_OPERATION_LABEL: token},
                    resource=spec.resources,
                    network_policy=None if spec.network_policy is None else sdk.NetworkPolicy(**spec.network_policy),
                    timeout=timedelta(seconds=self.sandbox_ttl_seconds),
                    ready_timeout=timedelta(seconds=budget.remaining()),
                    connection_config=self._config(sdk, budget),
                )
                return _identity(client.id)
            finally:
                _close(client)

    def terminate(self, sandbox_id: str, *, timeout: float) -> bool:
        budget = _Budget(timeout)
        _identity(sandbox_id)
        sdk = _sdk()
        manager = None
        with _translate("terminate"):
            try:
                manager = sdk.Manager.create(connection_config=self._config(sdk, budget))
                try:
                    manager.kill_sandbox(sandbox_id)
                except Exception:
                    pass
                budget.remaining()
                try:
                    manager.get_sandbox_info(sandbox_id)
                except Exception as exc:
                    if getattr(exc, "status_code", None) == 404:
                        return True
                    raise
                return False
            finally:
                _close(manager)


__all__ = [
    "OpenSandboxBackend",
    "SandboxBackendError",
    "SandboxObservation",
    "SandboxOutcomeUnknown",
    "SandboxPolicyError",
    "SandboxResourceMissing",
    "SandboxSpec",
]
