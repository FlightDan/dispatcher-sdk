"""Embedded FreeHand-paradigm BashHarness built natively on @DBOS.step per turn and tool."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import inspect
import json
import os
from pathlib import Path
import time
from typing import Any

from dbos import DBOS, StepOptions

from ..core.db import DatabaseManager
from ..core.errors import AdapterError
from ._context import (
    DEFAULT_COMPACTION_RESERVED_TOKENS,
    DEFAULT_MAX_BASH_STREAM_CHARS,
    DEFAULT_MAX_INPUT_TOKENS,
    compact_messages_for_budget,
    estimate_messages_tokens,
    format_bounded_tool_content,
    is_context_length_error,
    is_non_retryable_client_error,
    sanitize_messages_for_wire,
    truncate_text_head_tail,
)
from ._session_store import (
    _load_session_messages,
    _save_session_messages,
    commit_invocation_session,
    reset_session_messages,
    rollback_invocation_session,
)
from .model_client import ModelClient, ModelTurnResponse, StdlibSSEClient, parse_model_spec
from .ports import HostExecutionPort, RuntimeCapabilities, RuntimeRequest, RuntimeResult
from .preflight import DiagnosticItem

_SYSTEM_BASE = (
    "You are an autonomous agent executing inside a host-controlled sandbox. "
    "Use the provided tools carefully, adhere to your role constraints, and return a concise final answer when done."
)


def _run_dbos_step(
    name: str,
    fn: Callable[[], Any],
    *,
    retries_allowed: bool = False,
    max_attempts: int = 1,
    interval_seconds: float = 0.05,
    should_retry: Callable[[BaseException], bool] | None = None,
) -> Any:
    if DBOS.workflow_id is not None:
        opts: StepOptions = {
            "name": name,
            "retries_allowed": retries_allowed,
            "max_attempts": max_attempts,
            "interval_seconds": interval_seconds,
        }
        if should_retry is not None:
            opts["should_retry"] = should_retry
        try:
            return DBOS.run_step(opts, fn)
        except Exception as exc:
            errs = getattr(exc, "errors", None)
            if isinstance(errs, list) and errs and isinstance(errs[-1], BaseException):
                raise errs[-1] from exc
            raise
    return fn()


def _supports_cancel_check(client: Any) -> bool:
    try:
        sig = inspect.signature(client.complete_turn)
    except (TypeError, ValueError):
        return False
    return "cancel_check" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


def _build_tool_specs(request: RuntimeRequest) -> list[dict[str, Any]]:
    cfg = request.config
    tools_cfg = cfg.get("tools") or {}
    files_cfg = cfg.get("files") or {}
    knowledge_cfg = cfg.get("knowledge") or {}
    output_cfg = cfg.get("output") or {}
    access_cfg = cfg.get("access") or {}

    specs: list[dict[str, Any]] = []
    if tools_cfg.get("shell"):
        specs.append(
            {
                "name": "bash",
                "description": "Execute a shell command in the confined workspace with sanitized environment.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": {"type": "string"},
                        "timeout": {"type": "number"},
                    },
                    "required": ["command"],
                },
            }
        )
    if files_cfg.get("read") or files_cfg.get("shared_read") or not tools_cfg.get("shell"):
        specs.append(
            {
                "name": "file_read",
                "description": (
                    "Read an authorized file inside workspace or shared_read roots. "
                    "Large files are bounded (head+tail); pass optional byte offset and limit (max 262144) to paginate."
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "offset": {"type": "integer", "minimum": 0},
                        "limit": {"type": "integer", "minimum": 1},
                    },
                    "required": ["path"],
                },
            }
        )
        specs.append(
            {
                "name": "file_list",
                "description": "List an authorized directory.",
                "parameters": {"type": "object", "properties": {"path": {"type": "string"}}},
            }
        )
    if files_cfg.get("write"):
        specs.append(
            {
                "name": "file_write",
                "description": "Write an authorized file inside writable grants.",
                "parameters": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}, "content": {"type": "string"}},
                    "required": ["path", "content"],
                },
            }
        )
        specs.append(
            {
                "name": "file_delete",
                "description": "Delete an authorized regular file inside writable grants.",
                "parameters": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"],
                },
            }
        )
    if output_cfg.get("declared"):
        specs.append(
            {
                "name": "artifact_publish",
                "description": "Publish a declared named artifact.",
                "parameters": {
                    "type": "object",
                    "properties": {"name": {"type": "string"}, "value": {"type": "string"}},
                    "required": ["name", "value"],
                },
            }
        )
    if access_cfg or request.metadata.get("allow_coordination"):
        for cname, desc in (
            ("agent_call", "Invoke another authorized agent synchronously and return its output."),
            ("agent_send", "Invoke another authorized agent asynchronously and return its invocation_id."),
            ("agent_wait", "Wait for an authorized agent invocation."),
            ("agent_cancel", "Force-terminate an authorized or child agent invocation subtree for cleanup."),
        ):
            specs.append(
                {
                    "name": cname,
                    "description": desc,
                    "parameters": {"type": "object", "properties": {"agent": {"type": "string"}, "input": {}, "invocation_id": {"type": "string"}}},
                }
            )
    if knowledge_cfg.get("read"):
        specs.append(
            {
                "name": "knowledge_read",
                "description": "Read versioned shared knowledge.",
                "parameters": {"type": "object", "properties": {"name": {"type": "string"}, "version": {"type": "integer"}}, "required": ["name"]},
            }
        )
    if knowledge_cfg.get("write"):
        specs.append(
            {
                "name": "knowledge_commit",
                "description": "Commit versioned shared knowledge.",
                "parameters": {"type": "object", "properties": {"name": {"type": "string"}, "value": {}, "expected_version": {"type": "integer"}}, "required": ["name", "value"]},
            }
        )
    if request.metadata.get("decision_context"):
        specs.append(
            {
                "name": "submit_decision",
                "description": (
                    "Submit convergence decision (REQUIRED: you must invoke submit_decision before finishing your turn "
                    "for any decision to take effect; action='wait' requires a non-empty wait_key and is reserved "
                    "exclusively for external human intervention; action='rework' should pass targets=[...] whenever "
                    "multiple non-overlapping units can be reworked in parallel)."
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["ok", "rework", "retry", "wait", "waive", "escalate", "abort"]},
                        "target": {"type": "string"},
                        "targets": {"type": "array", "items": {"type": "string"}},
                        "instructions": {"type": "string"},
                        "wait_key": {"type": "string"},
                        "fallback_data": {},
                        "report": {"type": "object"},
                        "reason": {"type": "string"},
                        "progress_metric": {"type": "number"},
                        "data": {"type": "object"},
                    },
                    "required": ["action"],
                },
            }
        )
    custom_specs = request.metadata.get("custom_tool_specs") or ()
    by_name = {s["name"]: idx for idx, s in enumerate(specs)}
    for cs in custom_specs:
        if not isinstance(cs, Mapping) or not cs.get("name"):
            continue
        spec_doc = {
            "name": str(cs["name"]),
            "description": str(cs.get("description") or cs["name"]),
            "parameters": dict(cs.get("parameters") or {"type": "object"}),
        }
        if spec_doc["name"] in by_name:
            specs[by_name[spec_doc["name"]]] = spec_doc
        else:
            by_name[spec_doc["name"]] = len(specs)
            specs.append(spec_doc)
    return specs


class BashHarnessAdapter:
    """Default embedded FreeHand-paradigm bash/file harness running per-turn @DBOS.step checkpoints."""

    def __init__(
        self,
        *,
        model_client: ModelClient | None = None,
        db: DatabaseManager | None = None,
        max_turns_per_invocation: int = 256,
    ) -> None:
        self._client: ModelClient = model_client or StdlibSSEClient()
        self._db = db
        self._max_turns = max_turns_per_invocation

    def bind_db(self, db: DatabaseManager) -> None:
        self._db = db

    def capabilities(self) -> RuntimeCapabilities:
        return RuntimeCapabilities(
            runtime_name="bash",
            supports_sessions=True,
            supports_cancel_grace=False,
            metering_mode="host",
            needs_process_guard=True,
            supports_shell=True,
            supports_tools=True,
        )

    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[DiagnosticItem]:
        cfg = spec.to_dict()["agents"][role]
        model = cfg.get("runtime", {}).get("model")
        diagnostics: list[DiagnosticItem] = []
        if not isinstance(model, str) or not model.strip():
            return diagnostics
        if isinstance(self._client, StdlibSSEClient) and self._client._api_key is None and self._client._base_url is None:
            provider, _ = parse_model_spec(model)
            environ = os.environ if env is None else env
            env_candidates = {
                "openai": ("OPENAI_API_KEY",),
                "anthropic": ("ANTHROPIC_API_KEY",),
                "deepseek": ("DEEPSEEK_API_KEY",),
                "bailian": ("BAILIAN_API_KEY", "DASHSCOPE_API_KEY"),
                "openrouter": ("OPENROUTER_API_KEY",),
                "groq": ("GROQ_API_KEY",),
                "xai": ("XAI_API_KEY",),
                "mistral": ("MISTRAL_API_KEY",),
            }.get(provider, ())
            if env_candidates and not any(environ.get(k) for k in env_candidates):
                diagnostics.append(
                    DiagnosticItem(
                        code="ENV_CREDENTIALS_MISSING",
                        severity="warning",
                        message=f"no credential environment variable found for provider {provider!r} ({', '.join(env_candidates)})",
                        path=f"agents.{role}.runtime.model",
                        help=f"Set {env_candidates[0]} or pass an explicit ModelClient to AgentApp.",
                    )
                )
        return diagnostics

    def execute(self, request: RuntimeRequest, host_port: HostExecutionPort) -> RuntimeResult:
        cfg = request.config
        runtime_cfg = cfg.get("runtime") or {}
        model = str(runtime_cfg.get("model") or "")
        if not model:
            raise AdapterError(f"agent {request.agent!r} requires runtime.model", code="missing_model")
        reasoning = runtime_cfg.get("reasoning")
        raw_max_out = runtime_cfg.get("max_output_tokens") or request.metadata.get("max_output_tokens")
        max_out_tokens = int(raw_max_out) if raw_max_out is not None else None
        raw_max_in = runtime_cfg.get("max_input_tokens") or request.metadata.get("max_input_tokens")
        max_input_tokens = int(raw_max_in) if raw_max_in is not None else DEFAULT_MAX_INPUT_TOKENS
        raw_reserved = runtime_cfg.get("compaction_reserved_tokens") or request.metadata.get("compaction_reserved_tokens")
        reserved_tokens = int(raw_reserved) if raw_reserved is not None else DEFAULT_COMPACTION_RESERVED_TOKENS
        shell_enabled = bool((cfg.get("tools") or {}).get("shell", False))
        goal_round = int(request.metadata.get("goal_round", 0))
        session_id = request.session_id or f"bash-{request.invocation_id}"
        host_port.bind_session(session_id)

        round_key = f"{request.invocation_id}:{goal_round}"
        messages = _load_session_messages(
            self._db,
            session_id=session_id,
            agent=request.agent,
            round_key=round_key,
        )
        pre_inv_base = json.loads(json.dumps(messages)) if goal_round == 0 else None
        sys_prompt = _SYSTEM_BASE
        if request.prompt:
            sys_prompt = f"{_SYSTEM_BASE}\n\n{request.prompt}"
        if not messages:
            messages.append({"role": "system", "content": sys_prompt})

        goal_feedback = request.metadata.get("goal_feedback")
        if goal_feedback:
            user_text = f"Host goal validator rejected previous output. Fix and resubmit:\n{goal_feedback}"
        elif (
            request.metadata.get("_sdk_internal_allow_prompt_file") is True
            and isinstance(request.input, Mapping)
            and request.input.get("_prompt_file")
        ):
            pf = Path(str(request.input["_prompt_file"]))
            if not pf.is_file() or pf.is_symlink():
                raise AdapterError(f"invalid _prompt_file: {pf}", code="invalid_prompt_file")
            user_text = pf.read_text(encoding="utf-8")
            extra = {k: v for k, v in request.input.items() if k not in ("_prompt_file", "_sdk_ephemeral")}
            if extra:
                user_text = f"{json.dumps(extra, ensure_ascii=False)}\n\n{user_text}"
        else:
            user_text = (
                request.input
                if isinstance(request.input, str)
                else json.dumps(request.input, ensure_ascii=False)
            )
        meter = host_port.resource_meter()
        messages.append({"role": "user", "content": f"{user_text}\n\n{meter}"})

        tools = _build_tool_specs(request)
        budget_turns = (cfg.get("budget") or {}).get("model_turns")
        max_turns = min(self._max_turns, int(budget_turns)) if budget_turns is not None else self._max_turns

        final_text: str | None = None
        submitted_decision: dict[str, Any] | None = None
        turns_executed = 0
        last_reported_input_tokens = 0
        continuation_nudges = 0
        pending_text_chunks: list[str] = []

        for turn_idx in range(max_turns):
            if host_port.cancelled():
                raise RuntimeError("invocation cancelled")
            if request.deadline <= time.time():
                raise TimeoutError("invocation budget deadline exceeded")

            eff_max_in = max_input_tokens
            if last_reported_input_tokens > max(1024, max_input_tokens - reserved_tokens):
                est_now = estimate_messages_tokens(messages, tools)
                if est_now > 0 and last_reported_input_tokens > est_now:
                    scale = est_now / float(last_reported_input_tokens)
                    eff_max_in = max(1024, int(max_input_tokens * scale * 0.9))
            messages, _ = compact_messages_for_budget(
                messages,
                max_input_tokens=eff_max_in,
                reserved_tokens=reserved_tokens,
                tools=tools,
            )

            step_executed = False

            def _do_llm_turn() -> dict[str, Any]:
                nonlocal step_executed
                step_executed = True
                rem = request.deadline - time.time()
                if rem <= 0:
                    raise TimeoutError("invocation budget deadline exceeded")
                turn_kwargs: dict[str, Any] = {
                    "model": model,
                    "reasoning": reasoning,
                    "timeout_seconds": rem,
                }
                if max_out_tokens is not None:
                    turn_kwargs["max_output_tokens"] = max_out_tokens
                if _supports_cancel_check(self._client):
                    turn_kwargs["cancel_check"] = host_port.cancelled
                wire_messages = sanitize_messages_for_wire(messages)
                try:
                    resp = self._client.complete_turn(wire_messages, tools, **turn_kwargs)
                except AdapterError as exc:
                    est_cur = estimate_messages_tokens(wire_messages, tools)
                    if est_cur <= 1024 or not is_context_length_error(exc, estimated_tokens=est_cur):
                        raise
                    emergency_budget = max(4096, min(max_input_tokens // 2, est_cur // 2))
                    compacted, did_compact = compact_messages_for_budget(
                        wire_messages,
                        max_input_tokens=emergency_budget,
                        reserved_tokens=min(reserved_tokens, emergency_budget // 4),
                        tools=tools,
                        keep_recent_groups=2,
                    )
                    if not did_compact:
                        raise
                    resp = self._client.complete_turn(sanitize_messages_for_wire(compacted), tools, **turn_kwargs)
                return resp.to_dict()

            step_name = f"bash_llm:{request.invocation_id}:r{goal_round}:t{turn_idx}"
            raw_resp = _run_dbos_step(
                step_name,
                _do_llm_turn,
                retries_allowed=True,
                max_attempts=2,
                interval_seconds=0.05,
                should_retry=lambda exc: (
                    time.time() < request.deadline
                    and not host_port.cancelled()
                    and not is_non_retryable_client_error(exc)
                ),
            )
            resp = ModelTurnResponse.from_dict(raw_resp)
            total_in_tokens = (
                resp.input_tokens
                + resp.cache_creation_input_tokens
                + resp.cache_read_input_tokens
            )
            last_reported_input_tokens = total_in_tokens
            if step_executed:
                host_port.charge_turn(tokens=total_in_tokens + resp.output_tokens)
            if host_port.cancelled():
                raise RuntimeError("invocation cancelled")
            turns_executed += 1

            asst_content = resp.text or ""
            if not resp.tool_calls and not resp.thinking_blocks and not asst_content.strip():
                asst_content = "[empty assistant turn]"
            assistant_msg: dict[str, Any] = {"role": "assistant", "content": asst_content}
            if resp.reasoning_content is not None:
                assistant_msg["reasoning_content"] = resp.reasoning_content
            if resp.thinking_blocks:
                assistant_msg["thinking_blocks"] = [dict(b) for b in resp.thinking_blocks]
            if resp.tool_calls:
                assistant_msg["tool_calls"] = [
                    {
                        "id": tc.id,
                        "type": "function",
                        "function": {"name": tc.name, "arguments": json.dumps(tc.arguments, ensure_ascii=False)},
                    }
                    for tc in resp.tool_calls
                ]
            messages.append(assistant_msg)

            if not resp.tool_calls:
                is_truncated = resp.stop_reason in ("max_tokens", "length")
                is_empty = not (resp.text or "").strip()
                if submitted_decision is not None and not is_truncated:
                    final_text = "".join([*pending_text_chunks, resp.text or ""]) if pending_text_chunks else (resp.text or "")
                    break
                if is_truncated or is_empty:
                    if is_truncated and resp.text:
                        pending_text_chunks.append(resp.text)
                    if continuation_nudges >= 2:
                        err_code = "max_tokens_truncated" if is_truncated else "empty_assistant_turn"
                        raise AdapterError(
                            f"Assistant failed to complete turn after {continuation_nudges} continuation prompts "
                            f"(stop_reason={resp.stop_reason!r})",
                            code=err_code,
                        )
                    continuation_nudges += 1
                    if is_truncated:
                        nudge_text = (
                            "[System notice: Your previous response hit max_output_tokens and was truncated. "
                            "Continue directly from where you stopped without repeating prior text, or invoke the required tool now.]"
                        )
                    else:
                        nudge_text = (
                            "[System notice: Your previous turn produced empty output and no tool call. "
                            "Provide your required final output or invoke the required tool (e.g. submit_decision) now.]"
                        )
                    messages.append({"role": "user", "content": nudge_text})
                    continue
                final_text = "".join([*pending_text_chunks, resp.text or ""]) if pending_text_chunks else (resp.text or "")
                break

            continuation_nudges = 0
            pending_text_chunks.clear()

            for call_idx, tc in enumerate(resp.tool_calls):
                if host_port.cancelled():
                    raise RuntimeError("invocation cancelled")

                def _do_tool() -> dict[str, Any]:
                    return self._execute_tool_call(
                        tc.name,
                        tc.arguments,
                        request=request,
                        host_port=host_port,
                        shell_enabled=shell_enabled,
                        goal_round=goal_round,
                        turn_idx=turn_idx,
                        call_idx=call_idx,
                    )

                tool_step_name = f"bash_tool:{request.invocation_id}:r{goal_round}:t{turn_idx}:c{call_idx}"
                tool_out = _run_dbos_step(tool_step_name, _do_tool, retries_allowed=False, max_attempts=1)
                if host_port.cancelled():
                    raise RuntimeError("invocation cancelled")
                if tc.name in ("submit_decision", "modport_rework_submit_decision") and not tool_out.get("isError"):
                    submitted_decision = tool_out.get("decision")
                meter_line = host_port.resource_meter(context_tokens=total_in_tokens + resp.output_tokens)
                content_str = format_bounded_tool_content(tool_out)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "name": tc.name,
                        "content": f"{content_str}\n{meter_line}",
                        "is_error": bool(tool_out.get("isError")),
                    }
                )
        else:
            raise AdapterError(f"BashHarness exceeded max turns ({max_turns})", code="max_turns_exceeded")

        _save_session_messages(
            self._db,
            session_id=session_id,
            agent=request.agent,
            messages=messages,
            invocation_id=request.invocation_id,
            pre_inv_base=pre_inv_base,
        )
        use_decision = submitted_decision is not None and (
            bool(request.metadata.get("decision_context")) or not (final_text or "").strip()
        )
        output: Any = submitted_decision if use_decision else final_text
        return RuntimeResult(
            output=output,
            session_id=session_id,
            metadata={"turns": turns_executed, "runtime": "bash", "model": model},
        )

    @staticmethod
    def _execute_tool_call(
        name: str,
        arguments: dict[str, Any],
        *,
        request: RuntimeRequest,
        host_port: HostExecutionPort,
        shell_enabled: bool,
        goal_round: int = 0,
        turn_idx: int = 0,
        call_idx: int = 0,
    ) -> dict[str, Any]:
        if name == "bash":
            if not shell_enabled:
                return {"isError": True, "error": "shell tool is disabled (tools.shell=false)"}
            cmd = str(arguments.get("command") or "")
            if not cmd.strip():
                return {"isError": True, "error": "bash command must be non-empty"}
            req_timeout = arguments.get("timeout")
            rem = request.deadline - time.time()
            if rem <= 0:
                return {"isError": True, "error": "TimeoutError: invocation budget deadline exceeded"}
            timeout = min(float(req_timeout), rem) if req_timeout is not None else rem
            try:
                res = host_port.exec_supervised(cmd, cwd=request.workspace, timeout=timeout, shell=True)
            except OSError as exc:
                return {"isError": True, "error": f"{type(exc).__name__}: {exc}"}
            if not res.reaped:
                raise AdapterError(
                    "bash subprocess tree cleanup could not be confirmed (unknown_orphan)",
                    code="unconfirmed_process_reap",
                )
            return {
                "isError": res.returncode != 0 or res.timed_out or res.cancelled,
                "returncode": res.returncode,
                "stdout": truncate_text_head_tail(res.stdout, DEFAULT_MAX_BASH_STREAM_CHARS, label="bash.stdout"),
                "stderr": truncate_text_head_tail(res.stderr, DEFAULT_MAX_BASH_STREAM_CHARS, label="bash.stderr"),
                "timed_out": res.timed_out,
                "cancelled": res.cancelled,
            }
        if name in ("agent_call", "agent_send") and not arguments.get("request_id"):
            arguments = {
                **arguments,
                "request_id": f"tc:{request.invocation_id}:r{goal_round}:t{turn_idx}:c{call_idx}",
            }
        return host_port.call_tool(name, arguments)


__all__ = [
    "BashHarnessAdapter",
    "commit_invocation_session",
    "reset_session_messages",
    "rollback_invocation_session",
]
