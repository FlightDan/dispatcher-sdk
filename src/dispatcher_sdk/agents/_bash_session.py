"""Session persistence re-exports and tool specification builder for BashHarnessAdapter."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ._session_store import (
    _SESSION_MISSING,
    _current_turn,
    _load_session_messages,
    _save_session_messages,
    commit_invocation_session,
    protect_session_write,
    reset_session_messages,
    rollback_invocation_session,
)
from .ports import RuntimeRequest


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
                    "properties": {"command": {"type": "string"}, "timeout": {"type": "number"}},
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
    has_coord_access = (
        any(bool(access_cfg.get(k)) for k in ("invoke", "send", "cancel"))
        if isinstance(access_cfg, Mapping)
        else bool(access_cfg)
    )
    if has_coord_access or request.metadata.get("allow_coordination"):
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


__all__ = [
    "_SESSION_MISSING",
    "_build_tool_specs",
    "_current_turn",
    "_load_session_messages",
    "_save_session_messages",
    "commit_invocation_session",
    "protect_session_write",
    "reset_session_messages",
    "rollback_invocation_session",
]
