"""Decoupled OpenCode external runtime adapter (zero OpenCode coupling in SDK core)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import re
import shutil
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

from ..agents import _native_receipts
from ..agents.ports import HostExecutionPort, RuntimeCapabilities, RuntimeRequest, RuntimeResult
from ..agents.preflight import DiagnosticItem
from ..core.errors import AdapterError, AdapterUnavailableError, RecoveryRequiredError
from ..core.process_guard import spawn_guarded_process

_LOOPBACK = build_opener(ProxyHandler({}))


class OpenCodeAdapter:
    """Cleanly decoupled OpenCode server adapter implementing `AgentRuntimeAdapter`."""

    def __init__(
        self,
        executable: str = "opencode",
        provider_config: Mapping[str, Any] | None = None,
        *,
        allow_shell: bool = False,
        mcp_servers: Mapping[str, Any] | None = None,
        host_tools_revision: str | None = None,
        unavailable_models: Sequence[str] = (),
        base_url: str | None = None,
    ) -> None:
        self.executable = executable
        self.provider_config = dict(provider_config or {})
        self.allow_shell = bool(allow_shell)
        self.mcp_servers = dict(mcp_servers or {})
        self.host_tools_revision = host_tools_revision
        self.unavailable_models = tuple(unavailable_models)
        self._explicit_base_url = base_url

    def capabilities(self) -> RuntimeCapabilities:
        return RuntimeCapabilities(
            runtime_name="opencode",
            supports_sessions=True,
            supports_cancel_grace=True,
            metering_mode="proxy",
            needs_process_guard=True,
            supports_shell=self.allow_shell,
            supports_tools=True,
            technical_retries="verified_native_prelaunch",
        )

    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[DiagnosticItem]:
        diags: list[DiagnosticItem] = []
        if not self._explicit_base_url:
            path_val = (env or {}).get("PATH") if env is not None else None
            if shutil.which(self.executable, path=path_val) is None:
                diags.append(
                    DiagnosticItem(
                        code="OPENCODE_BINARY_MISSING",
                        severity="error",
                        message=f"opencode executable {self.executable!r} not found on PATH",
                        path=f"agents.{role}.runtime",
                    )
                )
        cfg = spec.to_dict()["agents"][role]
        if (cfg.get("tools") or {}).get("shell") and not self.allow_shell:
            diags.append(
                DiagnosticItem(
                    code="OPENCODE_SHELL_DENIED",
                    severity="error",
                    message=f"role {role!r} requests tools.shell=true without adapter allow_shell=True",
                    path=f"agents.{role}.tools.shell",
                )
            )
        return diags

    def _select_model(self, cfg: Mapping[str, Any]) -> str:
        rt = cfg.get("runtime") or {}
        candidates = [rt.get("model"), *(rt.get("fallbacks") or ())]
        for cand in candidates:
            if isinstance(cand, str) and cand and cand not in self.unavailable_models:
                return cand
        raise AdapterUnavailableError("all configured models are marked locally unavailable", code="model_unavailable")

    def execute(self, request: RuntimeRequest, host_port: HostExecutionPort) -> RuntimeResult:
        cfg = request.config
        goal_round = int(request.metadata.get("goal_round", 0))
        step_key = "opencode_exec" if goal_round == 0 else f"opencode_exec:r{goal_round}"
        intent = host_port.prepare_native(step_key)
        intent_key = str(intent["intent_key"])
        replay = getattr(host_port, "replay_native", None)
        previous = replay(intent_key) if replay is not None else None
        if isinstance(previous, RuntimeResult):
            return previous

        if (cfg.get("tools") or {}).get("shell") and not self.allow_shell:
            raise AdapterError("tools.shell=true denied by OpenCodeAdapter(allow_shell=False)", code="shell_denied")
        selected_model = self._select_model(cfg)
        if not host_port.proxy_endpoint:
            upstream = self.provider_config.get("base_url") or self.provider_config.get("upstream_base_url")
            if isinstance(upstream, str) and upstream.strip():
                host_port.open_llm_proxy(upstream.strip(), api_key=self.provider_config.get("api_key"))

        if self._explicit_base_url:
            return self._call_server(self._explicit_base_url, selected_model, request, host_port, intent_key)

        exe = shutil.which(self.executable)
        if exe is None:
            raise AdapterUnavailableError(f"opencode binary {self.executable!r} not found", code="binary_missing")

        child_env = {}
        if host_port.tool_endpoint:
            child_env["DISPATCHER_TOOL_ENDPOINT"] = host_port.tool_endpoint
        if host_port.tool_token:
            child_env["DISPATCHER_TOOL_TOKEN"] = host_port.tool_token
        if host_port.proxy_endpoint:
            child_env["OPENAI_BASE_URL"] = host_port.proxy_endpoint
            child_env["ANTHROPIC_BASE_URL"] = host_port.proxy_endpoint
            child_env["DISPATCHER_PROXY_ENDPOINT"] = host_port.proxy_endpoint
            proxy_tok = getattr(host_port, "proxy_token", None)
            if proxy_tok:
                child_env["DISPATCHER_PROXY_TOKEN"] = str(proxy_tok)
                child_env["OPENAI_API_KEY"] = str(proxy_tok)
                child_env["ANTHROPIC_API_KEY"] = str(proxy_tok)
            elif self.provider_config.get("api_key"):
                child_env["OPENAI_API_KEY"] = "dispatcher-proxy"
                child_env["ANTHROPIC_API_KEY"] = "dispatcher-proxy"

        guarded = spawn_guarded_process(
            [exe, "serve", "--hostname", "127.0.0.1", "--port", "0", "--pure"],
            cwd=request.workspace,
            env=child_env,
            receipt_dir=Path(intent["receipt_dir"]),
            operation_id=request.invocation_id,
            timeout_seconds=max(1.0, request.deadline - time.time()),
        )
        try:
            startup_dl = time.monotonic() + min(15.0, max(1.0, request.deadline - time.time()))
            url_re = re.compile(r"https?://(?:127\.0\.0\.1|localhost|0\.0\.0\.0|\[::1\]):\d+")
            discovered_url: str | None = None
            while time.monotonic() < startup_dl:
                if host_port.cancelled():
                    raise AdapterError("cancelled during opencode startup", code="cancelled")
                for log_path in (guarded.stdout_path, guarded.stderr_path):
                    if log_path.is_file():
                        txt = log_path.read_text(encoding="utf-8", errors="replace")
                        m = url_re.search(txt)
                        if m:
                            discovered_url = m.group(0).replace("0.0.0.0", "127.0.0.1")
                            break
                if discovered_url:
                    break
                rc = guarded.poll()
                if rc is not None:
                    raise AdapterError(f"opencode server exited prematurely with code {rc}", code="opencode_exited")
                time.sleep(0.02)
            if not discovered_url:
                raise AdapterError("opencode server failed to emit listening URL", code="opencode_startup_failed")
            return self._call_server(discovered_url, selected_model, request, host_port, intent_key)
        finally:
            reap_st = guarded.terminate_and_reap()
            if hasattr(host_port, "record_reap_state"):
                host_port.record_reap_state(reap_st)

    def _call_server(
        self,
        base_url: str,
        selected_model: str,
        request: RuntimeRequest,
        host_port: HostExecutionPort,
        intent_key: str,
    ) -> RuntimeResult:
        url = base_url.rstrip("/") + "/session/prompt"
        payload_doc: dict[str, Any] = {
            "model": selected_model,
            "prompt": request.input if isinstance(request.input, str) else json.dumps(request.input),
            "session_id": request.session_id,
        }
        if request.prompt:
            payload_doc["system"] = request.prompt
        goal_round = int(request.metadata.get("goal_round", 0))
        goal_feedback = request.metadata.get("goal_feedback")
        if goal_round > 0:
            payload_doc["goal_round"] = goal_round
        if goal_feedback:
            payload_doc["goal_feedback"] = str(goal_feedback)
        if self.mcp_servers:
            payload_doc["mcp_servers"] = dict(self.mcp_servers)
        headers = {"Content-Type": "application/json", "Idempotency-Key": intent_key}
        if host_port.proxy_endpoint:
            payload_doc["proxy_endpoint"] = host_port.proxy_endpoint
            headers["X-Dispatcher-Proxy-Endpoint"] = host_port.proxy_endpoint
            proxy_tok = getattr(host_port, "proxy_token", None)
            if proxy_tok:
                payload_doc["proxy_token"] = str(proxy_tok)
                headers["X-Dispatcher-Proxy-Token"] = str(proxy_tok)
        payload = json.dumps(payload_doc).encode("utf-8")
        req = Request(url, data=payload, headers=headers, method="POST")
        host_port.authorize_native(intent_key)
        try:
            with _LOOPBACK.open(req, timeout=max(0.5, request.deadline - time.time())) as resp:
                doc = json.loads(resp.read().decode("utf-8"))
        except (HTTPError, URLError, OSError, TimeoutError, ValueError) as exc:
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=False)
            raise RecoveryRequiredError(
                f"opencode HTTP request failed with indeterminate outcome: {exc}",
                intent_key=intent_key,
            ) from exc
        if host_port.cancelled():
            host_port.abort_native_prelaunch(intent_key, prelaunch_proven=False)
            raise RecoveryRequiredError("cancelled after opencode request submission", intent_key=intent_key)
        if not host_port.proxy_endpoint:
            host_port.charge_turn()
        result = RuntimeResult(
            output=doc.get("output", doc),
            session_id=doc.get("session_id", request.session_id),
            metadata={"selected_model": selected_model},
        )
        host_port.complete_native(intent_key, result=_native_receipts.success(result))
        return result


__all__ = ["OpenCodeAdapter"]
