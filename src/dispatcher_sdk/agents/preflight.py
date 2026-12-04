"""Side-effect-free configuration and environment preflight diagnostics."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import errno
import os
from pathlib import Path
import shutil
import stat
import sys
from typing import Any, Literal

from .spec import AgentConfigurationError, ApplicationSpec


@dataclass(frozen=True)
class DiagnosticItem:
    """One structured preflight diagnostic item."""

    code: str
    severity: Literal["error", "warning"]
    message: str
    path: str | None = None
    help: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity,
            "message": self.message,
            "path": self.path,
            "help": self.help,
        }

    def format(self) -> str:
        lines = [f"{self.severity}[{self.code}]: {self.message}"]
        if self.path:
            lines.append(f"  --> {self.path}")
        if self.help:
            lines.append(f"  = help: {self.help}")
        return "\n".join(lines)


class PreflightError(AgentConfigurationError):
    """Collected configuration and environment preflight failures."""

    def __init__(self, diagnostics: Sequence[DiagnosticItem]):
        items = tuple(diagnostics)
        self.diagnostics: tuple[DiagnosticItem, ...] = items
        self.errors: tuple[DiagnosticItem, ...] = tuple(
            item for item in items if item.severity == "error"
        )
        self.warnings: tuple[DiagnosticItem, ...] = tuple(
            item for item in items if item.severity == "warning"
        )
        message = (
            "\n\n".join(item.format() for item in items)
            if items
            else "error[PREFLIGHT_FAILED]: preflight checks failed"
        )
        super().__init__(message)


_PROVIDER_CREDENTIALS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "openai": (("OPENAI_API_KEY",), ("OPENAI_BASE_URL",)),
    "anthropic": (("ANTHROPIC_API_KEY",), ("ANTHROPIC_BASE_URL",)),
    "google": (("GOOGLE_API_KEY", "GEMINI_API_KEY"), ("GOOGLE_BASE_URL", "GEMINI_BASE_URL")),
    "gemini": (("GEMINI_API_KEY", "GOOGLE_API_KEY"), ("GEMINI_BASE_URL", "GOOGLE_BASE_URL")),
    "openrouter": (("OPENROUTER_API_KEY",), ("OPENROUTER_BASE_URL",)),
    "deepseek": (("DEEPSEEK_API_KEY",), ("DEEPSEEK_BASE_URL",)),
    "groq": (("GROQ_API_KEY",), ("GROQ_BASE_URL",)),
    "xai": (("XAI_API_KEY",), ("XAI_BASE_URL",)),
    "mistral": (("MISTRAL_API_KEY",), ("MISTRAL_BASE_URL",)),
    "together": (("TOGETHER_API_KEY",), ("TOGETHER_BASE_URL",)),
    "fireworks": (("FIREWORKS_API_KEY",), ("FIREWORKS_BASE_URL",)),
}

_LOCAL_PROVIDERS = frozenset({"local", "ollama", "lmstudio", "vllm", "synthetic", "test", "example"})


def _is_native_opencode_adapter(adapter: Any) -> bool:
    if adapter is None:
        return True
    from .opencode import OpenCodeAdapter

    return isinstance(adapter, OpenCodeAdapter)


def _provider_configured_in_dict(provider_config: Any, provider: str) -> bool:
    if not isinstance(provider_config, Mapping):
        return False
    sections = []
    if isinstance(provider_config.get("provider"), Mapping):
        sections.append(provider_config["provider"])
    sections.append(provider_config)
    for section in sections:
        entry = section.get(provider)
        if isinstance(entry, Mapping):
            raw_options = entry.get("options")
            options: Mapping[str, Any] = raw_options if isinstance(raw_options, Mapping) else {}
            for container in (entry, options):
                for key in ("apiKey", "api_key", "baseURL", "base_url"):
                    val = container.get(key)
                    if isinstance(val, str) and val.strip():
                        return True
    return False


def _probe_lock_held(lock_path: Path) -> bool:
    """Non-blocking, side-effect-free probe of an existing host.lock file."""
    try:
        info = lock_path.lstat()
    except OSError:
        return False
    if not stat.S_ISREG(info.st_mode):
        return False
    if os.name == "posix":
        import fcntl

        try:
            fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        except OSError:
            return False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EACCES, errno.EAGAIN):
                    return True
                return False
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                return False
        finally:
            os.close(fd)
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class _Overlapped(ctypes.Structure):
            _fields_ = [
                ("Internal", ctypes.c_void_p),
                ("InternalHigh", ctypes.c_void_p),
                ("Offset", wintypes.DWORD),
                ("OffsetHigh", wintypes.DWORD),
                ("hEvent", wintypes.HANDLE),
            ]

        kernel = getattr(ctypes, "WinDLL")("kernel32", use_last_error=True)
        create = kernel.CreateFileW
        create.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create.restype = wintypes.HANDLE
        close_handle = kernel.CloseHandle
        close_handle.argtypes, close_handle.restype = [wintypes.HANDLE], wintypes.BOOL
        lock_ex = kernel.LockFileEx
        lock_ex.argtypes = [
            wintypes.HANDLE,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(_Overlapped),
        ]
        lock_ex.restype = wintypes.BOOL
        unlock_ex = kernel.UnlockFileEx
        unlock_ex.argtypes = [
            wintypes.HANDLE,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(_Overlapped),
        ]
        unlock_ex.restype = wintypes.BOOL
        # OPEN_EXISTING (3): never creates a file during preflight.
        handle = create(str(lock_path), 0xC0000000, 0x1 | 0x2, None, 3, 0x80 | 0x00200000, None)
        if handle == ctypes.c_void_p(-1).value:
            return bool(getattr(ctypes, "get_last_error")() == 32)
        try:
            ov = _Overlapped()
            if not lock_ex(handle, 0x1 | 0x2, 0, 0xFFFFFFFF, 0xFFFFFFFF, ctypes.byref(ov)):
                return bool(getattr(ctypes, "get_last_error")() == 33)
            unlock_ex(handle, 0, 0xFFFFFFFF, 0xFFFFFFFF, ctypes.byref(ov))
            return False
        finally:
            close_handle(handle)
    return False


def _resolve_binary(binary: str) -> str | None:
    resolved = shutil.which(binary)
    if resolved is not None:
        return str(Path(resolved).resolve())
    return None


def run_preflight(
    spec: ApplicationSpec | None,
    *,
    state_dir: str | Path | None = None,
    base_dir: str | Path | None = None,
    adapter: Any = None,
    opencode_binary: str | None = None,
    check_env: bool = True,
    check_state_dir: bool = True,
    check_lock: bool = True,
    target_agent: str | None = None,
    env: Mapping[str, str] | None = None,
) -> list[DiagnosticItem]:
    """Collect all configuration and environment preflight diagnostics without side effects."""
    diagnostics: list[DiagnosticItem] = []
    environ: Mapping[str, str] = os.environ if env is None else env
    resolved_base = Path(base_dir or Path.cwd()).resolve()

    agents: dict[str, dict[str, Any]] = {}
    checked_roles: list[str] = []

    if spec is None:
        diagnostics.append(
            DiagnosticItem(
                code="CFG_MODEL_MISSING",
                severity="error",
                message="no application spec or model was configured",
                path="defaults.runtime.model",
                help="Pass a spec/YAML file or specify model='provider/model' (e.g. --model openai/gpt-4o).",
            )
        )
    else:
        doc = spec.to_dict()
        agents = doc.get("agents", {})
        if target_agent is not None:
            if target_agent not in agents:
                diagnostics.append(
                    DiagnosticItem(
                        code="CFG_ACL_INVALID",
                        severity="error",
                        message=f"unknown target agent {target_agent!r}",
                        path=f"agents.{target_agent}",
                        help=f"Choose one of the declared agents: {', '.join(sorted(agents))}.",
                    )
                )
                checked_roles = sorted(agents)
            else:
                checked_roles = [target_agent]
        else:
            checked_roles = sorted(agents)

        # 1. Config checks (collect all issues across roles).
        for role in checked_roles:
            cfg = agents[role]
            model = cfg.get("runtime", {}).get("model")
            if not isinstance(model, str) or not model.strip():
                diagnostics.append(
                    DiagnosticItem(
                        code="CFG_MODEL_MISSING",
                        severity="error",
                        message=f"agent {role!r} has no effective runtime.model configured",
                        path=f"agents.{role}.runtime.model",
                        help="Set runtime.model on this agent, in defaults.runtime.model, or pass --model.",
                    )
                )

            access = cfg.get("access", {})
            for action, targets in access.items():
                if not isinstance(targets, list):
                    diagnostics.append(
                        DiagnosticItem(
                            code="CFG_ACL_INVALID",
                            severity="error",
                            message=f"access.{action} for agent {role!r} must be a list",
                            path=f"agents.{role}.access.{action}",
                            help="Use a list of role names or ['*'].",
                        )
                    )
                    continue
                for target in targets:
                    if target != "*" and target not in agents:
                        diagnostics.append(
                            DiagnosticItem(
                                code="CFG_ACL_INVALID",
                                severity="error",
                                message=f"agent {role!r} access.{action} references unknown agent {target!r}",
                                path=f"agents.{role}.access.{action}",
                                help=f"Use '*' or one of: {', '.join(sorted(agents))}.",
                            )
                        )
            sup = cfg.get("supervision", {})
            if sup.get("enabled") and "diagnose" in sup.get("actions", ()):
                diag_agent = sup.get("diagnostic_agent")
                diag_cfg = agents.get(diag_agent) if isinstance(diag_agent, str) else None
                if diag_cfg is None or (
                    role not in diag_cfg.get("access", {}).get("send", ())
                    and "*" not in diag_cfg.get("access", {}).get("send", ())
                ):
                    diagnostics.append(
                        DiagnosticItem(
                            code="CFG_ACL_INVALID",
                            severity="error",
                            message=f"agent {role!r} supervision diagnose requires target access.send authorization",
                            path=f"agents.{role}.supervision.diagnostic_agent",
                            help=f"Add {role!r} to agents.{diag_agent}.access.send or set can_send: [{diag_agent!r}].",
                        )
                    )

            for field in ("prompt", "soul"):
                raw_path = cfg.get(field)
                if raw_path is None:
                    continue
                if not isinstance(raw_path, str) or not raw_path.strip():
                    diagnostics.append(
                        DiagnosticItem(
                            code="CFG_PROMPT_FILE_MISSING",
                            severity="error",
                            message=f"agent {role!r} {field} path is empty",
                            path=f"agents.{role}.{field}",
                            help=f"Set agents.{role}.{field} to an existing file path or null.",
                        )
                    )
                    continue
                p = Path(raw_path)
                if p.is_absolute():
                    candidate = p.resolve()
                else:
                    candidate = (resolved_base / p).resolve()
                    if not candidate.is_relative_to(resolved_base):
                        diagnostics.append(
                            DiagnosticItem(
                                code="CFG_PROMPT_FILE_MISSING",
                                severity="error",
                                message=f"agent {role!r} {field} path {raw_path!r} escapes base directory {resolved_base}",
                                path=f"agents.{role}.{field}",
                                help=f"Keep relative {field} paths inside {resolved_base}.",
                            )
                        )
                        continue
                if not candidate.is_file():
                    diagnostics.append(
                        DiagnosticItem(
                            code="CFG_PROMPT_FILE_MISSING",
                            severity="error",
                            message=f"agent {role!r} {field} file not found: {candidate}",
                            path=f"agents.{role}.{field}",
                            help=f"Create {candidate} or update agents.{role}.{field}.",
                        )
                    )

    # 2. Environment checks for native OpenCode runtime.
    if check_env and _is_native_opencode_adapter(adapter):
        if not ((os.name == "posix" and sys.platform.startswith("linux")) or os.name == "nt"):
            diagnostics.append(
                DiagnosticItem(
                    code="ENV_PLATFORM_UNSUPPORTED",
                    severity="error",
                    message=f"native agent execution with durable cleanup requires Linux or Windows (got {sys.platform!r})",
                    path="runtime.platform",
                    help="Run on Linux or Windows, or supply a custom RuntimeAdapter.",
                )
            )

        binary = (
            opencode_binary
            or (getattr(adapter, "executable", None) if adapter is not None else None)
            or (getattr(adapter, "binary", None) if adapter is not None else None)
            or "opencode"
        )
        if _resolve_binary(str(binary)) is None:
            diagnostics.append(
                DiagnosticItem(
                    code="ENV_BINARY_MISSING",
                    severity="error",
                    message=f"runtime executable {binary!r} was not found on PATH",
                    path="runtime.binary",
                    help=f"Install {binary!r} on PATH or pass --opencode /path/to/opencode.",
                )
            )

        provider_config = getattr(adapter, "provider_config", None) if adapter is not None else None
        seen_missing_providers: set[tuple[str, str]] = set()
        for role in checked_roles:
            model = agents[role].get("runtime", {}).get("model")
            if not isinstance(model, str) or "/" not in model:
                continue
            provider = model.split("/", 1)[0].strip().lower()
            if not provider or provider in _LOCAL_PROVIDERS:
                continue
            if _provider_configured_in_dict(provider_config, provider):
                continue
            cred_spec = _PROVIDER_CREDENTIALS.get(provider)
            if cred_spec is None:
                continue
            key_vars, base_url_vars = cred_spec
            has_key = any(bool(environ.get(var, "").strip()) for var in key_vars)
            has_base_url = any(bool(environ.get(var, "").strip()) for var in base_url_vars)
            if not has_key and not has_base_url:
                dedup = (role, provider)
                if dedup in seen_missing_providers:
                    continue
                seen_missing_providers.add(dedup)
                key_hint = " or ".join(key_vars)
                url_hint = " or ".join(base_url_vars)
                diagnostics.append(
                    DiagnosticItem(
                        code="ENV_CREDENTIAL_MISSING",
                        severity="error",
                        message=f"missing credentials for provider {provider!r} required by model {model!r}",
                        path=f"agents.{role}.runtime.model",
                        help=f"Set {key_hint} in your environment (or {url_hint} for a compatible custom endpoint).",
                    )
                )

    # 3. State directory checks (purely read-only; never creates dirs or files).
    if check_state_dir and state_dir is not None:
        raw_sd = Path(state_dir).absolute()
        sd = raw_sd if raw_sd.is_symlink() else raw_sd.parent.resolve(strict=False) / raw_sd.name
        if sd.is_symlink():
            diagnostics.append(
                DiagnosticItem(
                    code="ENV_STATE_DIR_UNWRITABLE",
                    severity="error",
                    message=f"state directory must not be a symlink: {sd}",
                    path=str(sd),
                    help="Point --state-dir to a real host-owned directory.",
                )
            )
        elif sd.exists():
            if not sd.is_dir():
                diagnostics.append(
                    DiagnosticItem(
                        code="ENV_STATE_DIR_UNWRITABLE",
                        severity="error",
                        message=f"state directory path exists and is not a directory: {sd}",
                        path=str(sd),
                        help="Choose a different --state-dir path or remove the conflicting file.",
                    )
                )
            else:
                writable_ok = True
                if os.name != "nt":
                    try:
                        st = sd.lstat()
                        if st.st_uid != os.getuid() or (st.st_mode & 0o077):
                            writable_ok = False
                            diagnostics.append(
                                DiagnosticItem(
                                    code="ENV_STATE_DIR_UNWRITABLE",
                                    severity="error",
                                    message=f"state directory must be owner-only (0700): {sd}",
                                    path=str(sd),
                                    help=f"Run 'chmod 700 {sd}' or choose a private --state-dir.",
                                )
                            )
                    except OSError as exc:
                        writable_ok = False
                        diagnostics.append(
                            DiagnosticItem(
                                code="ENV_STATE_DIR_UNWRITABLE",
                                severity="error",
                                message=f"cannot inspect state directory {sd}: {exc}",
                                path=str(sd),
                                help="Check directory permissions or choose another --state-dir.",
                            )
                        )
                if writable_ok and not os.access(sd, os.W_OK | os.X_OK):
                    writable_ok = False
                    diagnostics.append(
                        DiagnosticItem(
                            code="ENV_STATE_DIR_UNWRITABLE",
                            severity="error",
                            message=f"state directory is not writable: {sd}",
                            path=str(sd),
                            help="Fix directory write permissions or choose another --state-dir.",
                        )
                    )
                elif writable_ok and check_lock:
                    lock_path = sd / "host.lock"
                    if _probe_lock_held(lock_path):
                        diagnostics.append(
                            DiagnosticItem(
                                code="ENV_STATE_DIR_LOCKED",
                                severity="error",
                                message=f"state directory is currently locked by another running host: {sd}",
                                path=str(lock_path),
                                help="Stop the existing host, use --state-dir <other>, or pass --ephemeral.",
                            )
                        )
                if writable_ok:
                    from .state_inspection import inspect_agent_state_dir

                    state_report = inspect_agent_state_dir(sd, check_lock=False)
                    diagnostics.extend(state_report["diagnostics"])
        else:
            probe = sd.parent
            while not probe.exists() and probe != probe.parent:
                probe = probe.parent
            if not probe.is_dir() or not os.access(probe, os.W_OK | os.X_OK):
                diagnostics.append(
                    DiagnosticItem(
                        code="ENV_STATE_DIR_UNWRITABLE",
                        severity="error",
                        message=f"cannot create state directory under unwritable parent: {probe}",
                        path=str(sd),
                        help="Choose a writable --state-dir or pass --ephemeral.",
                    )
                )

    return diagnostics


__all__ = ["DiagnosticItem", "PreflightError", "run_preflight"]
