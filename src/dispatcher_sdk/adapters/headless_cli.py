"""Generic headless CLI adapter (`freehand -p`, `claude -p`, `codex`, custom argv) over HostExecutionPort."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import shutil
from string import Formatter
import time
from typing import Any

from ..agents import _native_receipts
from ..agents.ports import HostExecutionPort, RuntimeCapabilities, RuntimeRequest, RuntimeResult
from ..agents.preflight import DiagnosticItem
from ..core.errors import AdapterError, AdapterUnavailableError, RecoveryRequiredError


class HeadlessCLIAdapter:
    """Generic external headless coding CLI adapter with ProcessGuard and IntentMachine safety."""

    def __init__(
        self,
        *,
        executable: str = "freehand",
        args_template: Sequence[str] = ("-p", "{prompt}"),
        env_allowlist: Mapping[str, str] | None = None,
        parse_json_stdout: bool = False,
        runtime_name: str = "headless_cli",
    ) -> None:
        self.executable = executable
        self.args_template = tuple(args_template)
        self.env_extra = dict(env_allowlist or {})
        self.parse_json_stdout = parse_json_stdout
        self.runtime_name = runtime_name

    def capabilities(self) -> RuntimeCapabilities:
        return RuntimeCapabilities(
            runtime_name=self.runtime_name,
            supports_sessions=True,
            supports_cancel_grace=False,
            metering_mode="proxy",
            needs_process_guard=True,
            supports_shell=True,
            supports_tools=True,
        )

    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[DiagnosticItem]:
        path_val = (env or {}).get("PATH") if env is not None else None
        if shutil.which(self.executable, path=path_val) is None:
            return [
                DiagnosticItem(
                    code="CLI_BINARY_MISSING",
                    severity="error",
                    message=f"headless CLI executable {self.executable!r} not found on PATH",
                    path=f"agents.{role}.runtime",
                )
            ]
        return []

    def execute(self, request: RuntimeRequest, host_port: HostExecutionPort) -> RuntimeResult:
        goal_round = int(request.metadata.get("goal_round", 0))
        goal_feedback = request.metadata.get("goal_feedback")
        step_key = "headless_cli" if goal_round == 0 else f"headless_cli:r{goal_round}"
        intent = host_port.prepare_native(step_key)
        intent_key = str(intent["intent_key"])
        replay = getattr(host_port, "replay_native", None)
        previous = replay(intent_key) if replay is not None else None
        if isinstance(previous, RuntimeResult):
            return previous
        resolved = shutil.which(self.executable)
        if resolved is None:
            raise AdapterUnavailableError(f"executable {self.executable!r} not found on PATH", code="binary_missing")

        prompt_text = request.input if isinstance(request.input, str) else json.dumps(request.input, ensure_ascii=False)
        model = str((request.config.get("runtime") or {}).get("model") or "")
        fields = {name for part in self.args_template for _, name, _, _ in Formatter().parse(part)}
        combined = prompt_text
        if request.prompt and "system_prompt" not in fields:
            combined = json.dumps({"system": request.prompt, "input": request.input}, ensure_ascii=False)
        subs = {
            "prompt": combined,
            "input": prompt_text,
            "system_prompt": request.prompt,
            "model": model,
            "workspace": str(request.workspace),
            "session_id": request.session_id or "",
            "tool_endpoint": host_port.tool_endpoint or "",
            "tool_token": host_port.tool_token or "",
            "goal_round": str(goal_round),
            "goal_feedback": str(goal_feedback or ""),
        }
        argv = [resolved, *[part.format(**subs) for part in self.args_template]]

        child_env = dict(self.env_extra)
        child_env["DISPATCHER_OPERATION_KEY"] = intent_key
        if request.prompt:
            child_env["DISPATCHER_SYSTEM_PROMPT"] = request.prompt
            child_env["DISPATCHER_USER_INPUT"] = prompt_text
        if goal_round > 0:
            child_env["DISPATCHER_GOAL_ROUND"] = str(goal_round)
        if goal_feedback:
            child_env["DISPATCHER_GOAL_FEEDBACK"] = str(goal_feedback)
        if host_port.tool_endpoint:
            child_env["DISPATCHER_TOOL_ENDPOINT"] = host_port.tool_endpoint
        if host_port.tool_token:
            child_env["DISPATCHER_TOOL_TOKEN"] = host_port.tool_token
        if host_port.proxy_endpoint:
            child_env["OPENAI_BASE_URL"] = host_port.proxy_endpoint
            child_env["ANTHROPIC_BASE_URL"] = host_port.proxy_endpoint
            proxy_tok = getattr(host_port, "proxy_token", None)
            if proxy_tok:
                child_env["DISPATCHER_PROXY_TOKEN"] = str(proxy_tok)
                child_env["OPENAI_API_KEY"] = str(proxy_tok)
                child_env["ANTHROPIC_API_KEY"] = str(proxy_tok)

        host_port.authorize_native(intent_key)
        host_port.emit_telemetry("headless_cli_spawn", {"executable": resolved})
        rem = max(0.1, request.deadline - time.time())
        try:
            res = host_port.exec_supervised(argv, cwd=request.workspace, timeout=rem, env=child_env, shell=False)
        except FileNotFoundError:
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=True)
            raise AdapterUnavailableError(f"executable disappeared before launch: {resolved}", code="binary_missing")
        except Exception as exc:
            if getattr(exc, "_native_precreation_failure", False):
                host_port.abort_native_prelaunch(intent_key, prelaunch_proven=True)
                raise AdapterUnavailableError(f"could not launch {resolved}: {exc}", code="cli_unavailable") from exc
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=False)
            raise RecoveryRequiredError(
                f"headless CLI failed mid-flight with indeterminate outcome: {exc}",
                intent_key=intent_key,
            ) from exc

        if res.cancelled:
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=False)
            raise RecoveryRequiredError(
                "headless CLI execution cancelled mid-flight; external state is indeterminate",
                intent_key=intent_key,
            )
        if res.timed_out:
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=False)
            raise RecoveryRequiredError(
                "headless CLI timed out; external state is indeterminate",
                intent_key=intent_key,
            )
        if res.returncode != 0:
            message = f"headless CLI exited with code {res.returncode}: {res.stderr.strip()}"
            host_port.complete_native(intent_key, result=_native_receipts.failure("cli_failed", message))
            raise AdapterError(message, code="cli_failed")

        out: Any = res.stdout.strip()
        if self.parse_json_stdout and out:
            try:
                out = json.loads(out)
            except ValueError:
                pass
        result = RuntimeResult(output=out, session_id=request.session_id, metadata={"returncode": res.returncode})
        host_port.complete_native(intent_key, result=_native_receipts.success(result))
        return result


__all__ = ["HeadlessCLIAdapter"]
