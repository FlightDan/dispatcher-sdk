"""Side-effect-free configuration, workspace, state_dir, and runtime adapter preflight checks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import stat
import sys
from typing import Any, Literal

from ..config import resolve_database_target
from ..core.workspace_guard import preflight_workspace_roots
from .files import FileTools, validate_shared_roots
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

    def __init__(self, diagnostics: Sequence[DiagnosticItem]) -> None:
        items = tuple(diagnostics)
        self.diagnostics = items
        self.errors = tuple(item for item in items if item.severity == "error")
        self.warnings = tuple(item for item in items if item.severity == "warning")
        message = "\n\n".join(item.format() for item in items) if items else "error[PREFLIGHT_FAILED]: preflight failed"
        super().__init__(message)


def run_preflight(
    spec: ApplicationSpec | None,
    *,
    state_dir: str | Path | None = None,
    database_url: str | None = None,
    base_dir: str | Path | None = None,
    adapters: Mapping[str, Any] | None = None,
    default_adapter: Any = None,
    validators: Mapping[str, Any] | None = None,
    shared_roots: Sequence[str | Path] | None = None,
    workspace_roots: Sequence[str | Path] | None = None,
    check_env: bool = True,
    target_agent: str | None = None,
    env: Mapping[str, str] | None = None,
) -> list[DiagnosticItem]:
    """Read-only configuration, path boundary, state_dir, and adapter preflight checks."""
    diagnostics: list[DiagnosticItem] = []
    environ = os.environ if env is None else env
    resolved_base = Path(base_dir or Path.cwd()).resolve()

    if spec is None:
        diagnostics.append(
            DiagnosticItem(
                code="CFG_SPEC_MISSING",
                severity="error",
                message="no ApplicationSpec was configured",
                path="agents",
                help="Supply an ApplicationSpec or agents.yaml file.",
            )
        )
        return diagnostics

    doc = spec.to_dict()
    agents: dict[str, dict[str, Any]] = doc.get("agents", {})
    if target_agent is not None:
        if target_agent not in agents:
            diagnostics.append(
                DiagnosticItem(
                    code="CFG_UNKNOWN_AGENT",
                    severity="error",
                    message=f"unknown target agent {target_agent!r}",
                    path=f"agents.{target_agent}",
                )
            )
            checked_roles = sorted(agents)
        else:
            checked_roles = [target_agent]
    else:
        checked_roles = sorted(agents)

    for role in checked_roles:
        cfg = agents[role]
        rt_name = str((cfg.get("runtime") or {}).get("name") or "bash")
        model = (cfg.get("runtime") or {}).get("model")
        if rt_name == "bash" and (not isinstance(model, str) or not model.strip()):
            diagnostics.append(
                DiagnosticItem(
                    code="CFG_MODEL_MISSING",
                    severity="error",
                    message=f"agent {role!r} using runtime 'bash' has no effective runtime.model",
                    path=f"agents.{role}.runtime.model",
                    help="Set runtime.model on this agent or defaults.runtime.model.",
                )
            )
        for field_name in ("soul", "prompt"):
            rel_file = cfg.get(field_name)
            if rel_file:
                p = Path(rel_file) if Path(rel_file).is_absolute() else (resolved_base / rel_file)
                if not p.is_file():
                    diagnostics.append(
                        DiagnosticItem(
                            code="CFG_FILE_MISSING",
                            severity="error",
                            message=f"{field_name} file not found: {p}",
                            path=f"agents.{role}.{field_name}",
                        )
                    )
        inline_prompt = cfg.get("prompt_text")
        if inline_prompt is not None and (not isinstance(inline_prompt, str) or not inline_prompt.strip()):
            diagnostics.append(
                DiagnosticItem(
                    code="CFG_PROMPT_TEXT_INVALID",
                    severity="error",
                    message=f"agent {role!r} prompt_text must be a non-empty string when provided",
                    path=f"agents.{role}.prompt_text",
                )
            )
        comp = cfg.get("completion") or {}
        if comp.get("mode") == "goal":
            vname = comp.get("validator")
            if not validators or vname not in validators:
                diagnostics.append(
                    DiagnosticItem(
                        code="CFG_VALIDATOR_MISSING",
                        severity="warning",
                        message=f"goal completion validator {vname!r} for {role!r} is not registered in preflight validators",
                        path=f"agents.{role}.completion.validator",
                    )
                )
        ws_cfg = cfg.get("workspace") or {}
        if ws_cfg.get("mode") in ("persistent", "shared") and not workspace_roots:
            diagnostics.append(
                DiagnosticItem(
                    code="CFG_WORKSPACE_ROOTS_REQUIRED",
                    severity="error",
                    message=f"agent {role!r} uses workspace.mode={ws_cfg.get('mode')!r} without host workspace_roots",
                    path=f"agents.{role}.workspace",
                )
            )
        if cfg.get("files", {}).get("shared_read") and not shared_roots:
            diagnostics.append(
                DiagnosticItem(
                    code="CFG_SHARED_ROOTS_REQUIRED",
                    severity="error",
                    message=f"agent {role!r} requests files.shared_read without host shared_roots",
                    path=f"agents.{role}.files.shared_read",
                )
            )
        if cfg.get("files", {}).get("mode") == "tools" and not FileTools._supported():
            diagnostics.append(
                DiagnosticItem(
                    code="ENV_FILE_TOOLS_UNSUPPORTED",
                    severity="warning",
                    message="Linux openat2 file confinement unavailable on this platform",
                    path=f"agents.{role}.files.mode",
                )
            )

        if check_env:
            adapter = (adapters or {}).get(rt_name) or default_adapter
            if adapter is not None and hasattr(adapter, "preflight"):
                try:
                    diagnostics.extend(adapter.preflight(spec, role=role, env=environ))
                except Exception as exc:
                    diagnostics.append(
                        DiagnosticItem(
                            code="ADAPTER_PREFLIGHT_ERROR",
                            severity="error",
                            message=f"adapter preflight failed for {role!r}: {exc}",
                            path=f"agents.{role}.runtime",
                        )
                    )

    if state_dir is not None:
        sd = Path(state_dir)
        if sd.exists():
            try:
                info = sd.lstat()
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                    diagnostics.append(
                        DiagnosticItem(
                            code="STATE_DIR_INVALID",
                            severity="error",
                            message=f"state_dir must be a regular directory: {sd}",
                            path="state_dir",
                        )
                    )
                elif sys.platform != "win32" and (info.st_uid != os.getuid() or info.st_mode & 0o077):
                    diagnostics.append(
                        DiagnosticItem(
                            code="STATE_DIR_PERMISSIONS",
                            severity="error",
                            message=f"state_dir {sd} must be owner-only (0700)",
                            path="state_dir",
                        )
                    )
                else:
                    resolve_database_target(sd, database_url=database_url)
            except Exception as exc:
                diagnostics.append(
                    DiagnosticItem(code="STATE_DIR_ERROR", severity="error", message=str(exc), path="state_dir")
                )
        if shared_roots:
            try:
                validate_shared_roots(list(shared_roots), sd.resolve())
            except Exception as exc:
                diagnostics.append(
                    DiagnosticItem(code="SHARED_ROOTS_INVALID", severity="error", message=str(exc), path="shared_roots")
                )
        if workspace_roots:
            try:
                preflight_workspace_roots(list(workspace_roots), state_dir=sd)
            except Exception as exc:
                diagnostics.append(
                    DiagnosticItem(code="WORKSPACE_ROOTS_INVALID", severity="error", message=str(exc), path="workspace_roots")
                )

    return diagnostics


def preflight_agents(spec: ApplicationSpec, **kwargs: Any) -> list[DiagnosticItem]:
    """Run side-effect-free preflight and raise PreflightError if any error diagnostic is present."""
    diags = run_preflight(spec, **kwargs)
    if any(item.severity == "error" for item in diags):
        raise PreflightError(diags)
    return diags


__all__ = ["DiagnosticItem", "PreflightError", "preflight_agents", "run_preflight"]
