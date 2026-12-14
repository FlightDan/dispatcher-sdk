"""Validated, defensively copied schema-1 agent configuration with open runtime names and caller ACL sugar."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
import math
import os
import re
from typing import Any

from croniter import croniter
import yaml

from ..core.errors import DispatcherError

_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_-]*"
_REF_RE = re.compile(rf"^(?P<agent>{_IDENTIFIER})\.(?P<member>output|status|progress|tags|artifacts\.(?P<artifact>{_IDENTIFIER}))$")
_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_RUNTIME_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]*$")

SUPPORTED_METRICS = ("artifact_versions", "native_activity", "model_turns", "validation_steps", "custom_progress")
SUPPORTED_ACTIONS = ("diagnose", "inject_guidance", "rework", "cancel_and_retry", "escalate")


class AgentConfigurationError(DispatcherError, ValueError):
    """A configuration error including the path of the offending value."""


@dataclass(frozen=True)
class AgentRef:
    agent: str
    member: str

    def __post_init__(self) -> None:
        if not isinstance(self.agent, str) or not re.fullmatch(_IDENTIFIER, self.agent) or self.member not in {"output", "status", "progress", "tags"}:
            raise ValueError("invalid agent reference")

    @classmethod
    def parse(cls, value: str) -> AgentRef:
        if not isinstance(value, str):
            raise ValueError("reference must be a string")
        match = _REF_RE.fullmatch(value)
        if not match or match.group("artifact"):
            raise ValueError(f"invalid agent reference: {value!r}")
        return cls(match.group("agent"), match.group("member"))

    def __str__(self) -> str:
        return f"{self.agent}.{self.member}"


@dataclass(frozen=True)
class ArtifactRef:
    agent: str
    name: str

    def __post_init__(self) -> None:
        if not isinstance(self.agent, str) or not re.fullmatch(_IDENTIFIER, self.agent) or not isinstance(self.name, str) or not re.fullmatch(_IDENTIFIER, self.name):
            raise ValueError("invalid artifact reference")

    @classmethod
    def parse(cls, value: str) -> ArtifactRef:
        if not isinstance(value, str):
            raise ValueError("reference must be a string")
        match = _REF_RE.fullmatch(value)
        if not match or not match.group("artifact"):
            raise ValueError(f"invalid artifact reference: {value!r}")
        return cls(match.group("agent"), match.group("artifact"))

    def __str__(self) -> str:
        return f"{self.agent}.artifacts.{self.name}"


_DEFAULTS: dict[str, Any] = {
    "tags": [], "soul": None, "prompt": None, "prompt_text": None,
    "runtime": {"name": "bash", "model": None, "reasoning": None, "fallbacks": []},
    "lifetime": "task", "instance": {"mode": "per_task", "key": None},
    "trigger": {"mode": "inputs_ready", "events": [], "interval_seconds": None, "cron": None, "session_key": None},
    "session": {"mode": "problem", "key": None, "max_rounds": 6, "max_bytes": 650_000, "max_messages": 240}, "session_mode": None,
    "mailbox": {"capacity": 100, "policy": "queue"},
    "concurrency": {"application": 4, "agent": None, "session": 1},
    "resources": {"memory": {"capacity_bytes": None, "reservation_bytes": None}},
    "access": {"invoke": [], "send": [], "read_artifacts": [], "cancel": [], "resume": []},
    "files": {"mode": "tools", "read": [], "write": [], "shared_read": []},
    "tools": {"shell": False, "mcp": [], "network": False},
    "workspace": {"mode": "private", "path": None, "shared": []},
    "completion": {"mode": "response", "validator": None},
    "input": {"schema": None}, "output": {"required": [], "declared": {}, "schema": None},
    "consumed_artifacts": {}, "produces_git_commit": False, "requires_git_commit": False,
    "writable_paths": None, "forbidden_paths": [], "ignored_paths": [], "reworkable": True, "cache_mounts": [],
    "sync_settled_peers_on_rework": False, "rework_conflict_policy": "auto_by_cause",
    "budget": {"seconds": 3600, "agent_calls": 64, "model_turns": 128, "tokens": None, "call_depth": 8},
    "recovery": {"technical_retries": 0, "cancel_grace_seconds": 2, "rework": None},
    "supervision": {"enabled": False, "interval_seconds": None, "metrics": [], "diagnostic_agent": None, "actions": []},
    "knowledge": {"read": [], "write": []}, "service_stop": {"mode": "drain"},
    "dependencies": [], "inputs": {},
}


def agent_defaults() -> dict[str, Any]:
    return deepcopy(_DEFAULTS)


_CALLER_ACL_SUGAR = {"can_invoke": "invoke", "can_send": "send", "can_cancel": "cancel"}
_NULLABLE_STR = {
    "soul", "prompt", "prompt_text", "runtime.model", "runtime.reasoning", "instance.key",
    "session.key", "session_mode", "workspace.path", "completion.validator", "recovery.rework",
    "supervision.diagnostic_agent", "trigger.cron", "trigger.session_key",
}
_NULLABLE_INT = {
    "session.max_rounds", "session.max_bytes", "session.max_messages",
    "concurrency.agent", "resources.memory.capacity_bytes", "resources.memory.reservation_bytes",
    "budget.tokens", "budget.agent_calls", "budget.model_turns", "supervision.interval_seconds",
    "trigger.interval_seconds",
}
_ENUMS = {
    "rework_conflict_policy": {"auto_by_cause", "prefer_self", "prefer_upstream", "fail"},
    "lifetime": {"task", "service"},
    "instance.mode": {"per_task", "fixed", "keyed"},
    "trigger.mode": {"inputs_ready", "call", "message", "schedule", "state"},
    "session.mode": {"problem", "new", "keyed"},
    "session_mode": {"new", "keyed"},
    "mailbox.policy": {"queue", "reject", "replace_pending", "cancel_and_replace"},
    "files.mode": {"tools", "strict"},
    "workspace.mode": {"private", "persistent", "shared"},
    "completion.mode": {"response", "goal"},
    "service_stop.mode": {"drain", "cancel"},
}
_FREE_MAPS = {"inputs", "output.declared"}
_OMITTED_DEFAULTS = object()


def _error(path: str, message: str) -> None:
    raise AgentConfigurationError(f"{path}: {message}")


def validate_supervision_policy(policy: dict[str, Any], *, agent: str | None = None) -> None:
    fields = {"enabled", "interval_seconds", "metrics", "diagnostic_agent", "actions"}
    if type(policy) is not dict or set(policy) != fields or type(policy["enabled"]) is not bool:
        raise ValueError("invalid supervision policy")
    if not policy["enabled"]:
        if policy["interval_seconds"] is not None or policy["metrics"] != [] or policy["diagnostic_agent"] is not None or policy["actions"] != []:
            raise ValueError("disabled supervision cannot declare active settings")
        return
    if type(policy["interval_seconds"]) is not int or policy["interval_seconds"] < 1:
        raise ValueError("supervision interval_seconds must be positive")
    metrics = policy["metrics"]
    actions = policy["actions"]
    if type(metrics) is not list or not metrics or any(type(m) is not str or m not in SUPPORTED_METRICS for m in metrics) or len(set(metrics)) != len(metrics):
        raise ValueError("unsupported supervision metric")
    if type(actions) is not list or not actions or any(type(a) is not str or a not in SUPPORTED_ACTIONS for a in actions) or len(set(actions)) != len(actions):
        raise ValueError("unsupported supervision action")
    name = policy["diagnostic_agent"]
    if "diagnose" in actions:
        if type(name) is not str or not name.strip() or name == agent:
            raise ValueError("supervision requires a distinct diagnostic agent")
    elif name is not None and (type(name) is not str or not name.strip() or name == agent):
        raise ValueError("supervision requires a distinct diagnostic agent")


def _extract_caller_sugar(settings: Mapping[str, Any], prefix: str) -> tuple[dict[str, Any], dict[str, list[str]]]:
    if not isinstance(settings, Mapping):
        _error(prefix or "settings", "must be a mapping")
    cleaned: dict[str, Any] = {}
    sugar: dict[str, list[str]] = {}
    for key, val in settings.items():
        if key in _CALLER_ACL_SUGAR:
            path = f"{prefix}.{key}" if prefix else str(key)
            if not isinstance(val, list) or any(not isinstance(item, str) or not item for item in val):
                _error(path, "must be a list of non-empty strings")
            sugar[key] = list(val)
        else:
            cleaned[key] = val
    return cleaned, sugar


def _json(value: Any, path: str, *, _active: set[int] | None = None, _depth: int = 0) -> Any:
    if _depth > 64:
        _error(path, "maximum nesting depth exceeded")
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    if isinstance(value, (list, Mapping)):
        active = set() if _active is None else _active
        ident = id(value)
        if ident in active:
            _error(path, "cyclic configuration value")
        active.add(ident)
        try:
            if isinstance(value, list):
                return [_json(v, f"{path}[{i}]", _active=active, _depth=_depth + 1) for i, v in enumerate(value)]
            result: dict[str, Any] = {}
            for key, val in value.items():
                if not isinstance(key, str):
                    _error(path, "keys must be strings")
                result[key] = _json(val, f"{path}.{key}", _active=active, _depth=_depth + 1)
            return result
        finally:
            active.remove(ident)
    _error(path, "must contain only JSON-compatible values")


def _merge_free(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    result = deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _merge_free(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _validate(value: Any, default: Any, path: str) -> Any:
    if value is None:
        if path in _NULLABLE_STR or path in _NULLABLE_INT:
            return None
        _error(path, "null is not allowed")
    if path in _NULLABLE_STR:
        if not isinstance(value, str) or not value:
            _error(path, "must be a non-empty string or null")
        if path == "trigger.cron":
            stripped = value.strip()
            if not stripped or not croniter.is_valid(stripped):
                _error(path, "must be a valid cron expression")
            return stripped
    elif path in _NULLABLE_INT or type(default) is int:
        nonnegative = path in {"recovery.technical_retries", "recovery.cancel_grace_seconds", "budget.agent_calls", "budget.tokens"}
        if type(value) is not int or value < (0 if nonnegative else 1):
            _error(path, "must be a non-negative integer" if nonnegative else "must be a positive integer")
        if path == "recovery.technical_retries" and value > 16:
            _error(path, "must not exceed 16")
    elif type(default) is bool:
        if type(value) is not bool:
            _error(path, "must be a boolean")
    elif isinstance(default, str):
        if not isinstance(value, str) or not value:
            _error(path, "must be a non-empty string")
        if path == "runtime.name" and not _RUNTIME_NAME.fullmatch(value):
            _error(path, "must be a valid runtime identifier")
    elif isinstance(default, list):
        seq = list(value) if isinstance(value, tuple) and path in {"forbidden_paths", "ignored_paths"} else value
        if not isinstance(seq, list) or any(not isinstance(item, str) or not item for item in seq):
            _error(path, "must be a list of non-empty strings")
        value = seq
    if path in _ENUMS and value not in _ENUMS[path]:
        _error(path, f"must be one of {', '.join(sorted(_ENUMS[path]))}")
    if path == "concurrency.session" and value != 1:
        _error(path, "sessions require a single writer")
    return deepcopy(value)


def _merge(base: dict[str, Any], override: Mapping[str, Any], prefix: str = "") -> dict[str, Any]:
    if not isinstance(override, Mapping):
        _error(prefix or "settings", "must be a mapping")
    result = deepcopy(base)
    for key, val in override.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if not isinstance(key, str) or key not in base:
            _error(path, "unknown field")
        default = base[key]
        if path in _FREE_MAPS:
            if not isinstance(val, Mapping):
                _error(path, "must be a mapping")
            result[key] = _merge_free(default, _json(val, path))
        elif path in {"input.schema", "output.schema"}:
            if val is None or isinstance(val, bool):
                result[key] = val
            elif isinstance(val, Mapping):
                result[key] = _json(val, path)
            else:
                _error(path, "must be a JSON schema mapping, boolean, or null")
        elif path == "consumed_artifacts":
            if val is None:
                result[key] = {}
            elif isinstance(val, Mapping):
                if any(not isinstance(k, str) or not k or not isinstance(v, str) or not v for k, v in val.items()):
                    _error(path, "must map non-empty artifact names to relative paths")
                result[key] = {str(k): str(v) for k, v in val.items()}
            elif isinstance(val, (list, tuple)):
                if any(not isinstance(item, str) or not item for item in val):
                    _error(path, "must be a mapping or list of non-empty artifact names")
                result[key] = list(val)
            else:
                _error(path, "must be a mapping or list of non-empty artifact names")
        elif path == "writable_paths":
            if val is None:
                result[key] = None
            elif isinstance(val, (list, tuple)) and all(isinstance(item, str) and item for item in val):
                result[key] = list(val)
            else:
                _error(path, "must be a list of non-empty strings or null")
        elif path == "cache_mounts":
            if not isinstance(val, (list, tuple)):
                _error(path, "must be a list of cache mount specs")
            norm_mounts: list[dict[str, Any]] = []
            for idx, item in enumerate(val):
                m_path = f"{path}[{idx}]"
                if hasattr(item, "source_dir") and hasattr(item, "target_rel"):
                    src_dir = os.fspath(item.source_dir)
                    tgt_rel = str(item.target_rel)
                    ro = bool(getattr(item, "read_only", True))
                    strat = str(getattr(item, "strategy", "copy"))
                elif isinstance(item, Mapping):
                    unknown_m = set(item) - {"source_dir", "target_rel", "read_only", "strategy"}
                    if unknown_m:
                        _error(m_path, f"unknown fields: {', '.join(sorted(map(str, unknown_m)))}")
                    if "source_dir" not in item or "target_rel" not in item:
                        _error(m_path, "requires source_dir and target_rel")
                    src_dir = os.fspath(item["source_dir"]) if isinstance(item["source_dir"], (str, os.PathLike)) else ""
                    tgt_rel = item["target_rel"] if isinstance(item["target_rel"], str) else ""
                    ro_raw = item.get("read_only", True)
                    if type(ro_raw) is not bool:
                        _error(f"{m_path}.read_only", "must be a boolean")
                    ro = ro_raw
                    strat = item.get("strategy", "copy")
                else:
                    _error(m_path, "must be a BuildCacheMount or mapping")
                    continue
                if not isinstance(src_dir, str) or not src_dir or not isinstance(tgt_rel, str) or not tgt_rel:
                    _error(m_path, "source_dir and target_rel must be non-empty strings")
                if strat not in {"copy", "symlink"}:
                    _error(f"{m_path}.strategy", "must be one of copy, symlink")
                norm_mounts.append({"source_dir": src_dir, "target_rel": tgt_rel, "read_only": ro, "strategy": strat})
            result[key] = norm_mounts
        elif isinstance(default, dict):
            result[key] = _merge(default, val, path)
        else:
            result[key] = _validate(val, default, path)
    return result


def _validate_effective(settings: dict[str, Any], path: str) -> None:
    try:
        validate_supervision_policy(settings["supervision"], agent=path.removeprefix("agents."))
    except ValueError as exc:
        _error(path + ".supervision", str(exc))
    trigger = settings["trigger"]
    mode, events, interval, cron_expr, session = (
        trigger[k] for k in ("mode", "events", "interval_seconds", "cron", "session_key")
    )
    if session is not None and not session.strip():
        _error(path + ".trigger.session_key", "must not be blank")
    if mode == "schedule":
        if (interval is not None) == (cron_expr is not None) or events:
            _error(
                path + ".trigger",
                "schedule trigger requires exactly one of trigger.interval_seconds or trigger.cron",
            )
    elif mode == "state":
        if cron_expr is not None:
            _error(path + ".trigger.cron", "must be None when trigger.mode='state'")
        if not events or interval is not None or len(set(events)) != len(events):
            _error(path + ".trigger", "state requires distinct events and no interval_seconds")
    else:
        if cron_expr is not None:
            _error(path + ".trigger.cron", "requires trigger.mode='schedule'")
        if events or interval is not None or session is not None:
            _error(path + ".trigger", "events, interval and session key require schedule or state mode")
    if mode in ("schedule", "state"):
        if settings["lifetime"] == "service":
            if settings["session"]["mode"] == "new" and session is not None:
                _error(path + ".trigger.session_key", "new service sessions do not accept a key")
            if settings["session"]["mode"] != "new" and session is None:
                _error(path + ".trigger.session_key", "is required for continuing service triggers")
        if settings["lifetime"] == "task" and session is not None:
            _error(path + ".trigger.session_key", "applies only to service triggers")
    if settings["completion"]["mode"] == "goal" and not settings["completion"]["validator"]:
        _error(path + ".completion.validator", "is required for goal completion")
    if settings["completion"]["mode"] == "response" and settings["completion"]["validator"] is not None:
        _error(path + ".completion.validator", "requires goal completion")
    if settings["instance"]["mode"] == "keyed" and not settings["instance"]["key"]:
        _error(path + ".instance.key", "is required for keyed instances")
    if settings["workspace"]["mode"] == "persistent" and not settings["workspace"]["path"]:
        _error(path + ".workspace.path", "is required for persistent workspaces")
    memory = settings["resources"]["memory"]
    if memory["capacity_bytes"] is not None and memory["reservation_bytes"] is None:
        _error(path + ".resources.memory.reservation_bytes", "is required when memory admission is enabled")
    if memory["capacity_bytes"] is not None and memory["reservation_bytes"] > memory["capacity_bytes"]:
        _error(path + ".resources.memory.reservation_bytes", "exceeds application capacity")


class AgentSpec:
    def __init__(self, name: str, **settings: Any) -> None:
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            _error("name", "must be an identifier")
        self._name = name
        cleaned, _ = _extract_caller_sugar(settings, f"agents.{name}")
        _merge(agent_defaults(), cleaned)
        self._settings = deepcopy(settings)

    @property
    def name(self) -> str:
        return self._name

    def to_dict(self) -> dict[str, Any]:
        cleaned, _ = _extract_caller_sugar(self._settings, f"agents.{self._name}")
        return _merge(agent_defaults(), cleaned)

    @classmethod
    def _resolved(cls, name: str, settings: dict[str, Any]) -> AgentSpec:
        obj = cls.__new__(cls)
        obj._name, obj._settings = name, deepcopy(settings)
        return obj


class ApplicationSpec:
    def __init__(
        self,
        agents: Mapping[str, AgentSpec | Mapping[str, Any]],
        defaults: Any = _OMITTED_DEFAULTS,
        schema_version: int = 1,
    ) -> None:
        if type(schema_version) is not int or schema_version != 1:
            _error("schema_version", "only schema version 1 is supported")
        if not isinstance(agents, Mapping) or not agents:
            _error("agents", "must be a non-empty mapping")
        if defaults is _OMITTED_DEFAULTS:
            defaults_map: Mapping[str, Any] = {}
        elif not isinstance(defaults, Mapping):
            _error("defaults", "must be a mapping")
            defaults_map = {}
        else:
            defaults_map = defaults
        cleaned_defaults, default_sugar = _extract_caller_sugar(defaults_map, "defaults")
        resolved_defaults = _merge(agent_defaults(), cleaned_defaults)
        resolved: dict[str, dict[str, Any]] = {}
        role_sugar: dict[str, dict[str, list[str]]] = {}
        for name, item in agents.items():
            if not isinstance(name, str) or not _NAME.fullmatch(name):
                _error("agents", "agent names must be identifiers")
            if isinstance(item, AgentSpec):
                if item.name != name:
                    _error(f"agents.{name}", "mapping key and AgentSpec name differ")
                overrides: Mapping[str, Any] = item._settings
            elif isinstance(item, Mapping):
                overrides = item
            else:
                _error(f"agents.{name}", "must be an AgentSpec or mapping")
                overrides = {}
            cleaned_overrides, agent_sugar = _extract_caller_sugar(overrides, f"agents.{name}")
            merged_sugar: dict[str, list[str]] = {}
            for sugar_key in _CALLER_ACL_SUGAR:
                if sugar_key in agent_sugar:
                    merged_sugar[sugar_key] = list(agent_sugar[sugar_key])
                elif sugar_key in default_sugar:
                    merged_sugar[sugar_key] = list(default_sugar[sugar_key])
            role_sugar[name] = merged_sugar
            effective = _merge(resolved_defaults, cleaned_overrides)
            for key, limit in resolved_defaults["budget"].items():
                actual = effective["budget"][key]
                if key in ("agent_calls", "model_turns") and actual is None:
                    effective["budget"][key] = limit
                    continue
                if limit is not None and (actual is None or actual > limit):
                    _error(f"agents.{name}.budget.{key}", "cannot exceed application budget")
            if effective["concurrency"]["application"] != resolved_defaults["concurrency"]["application"]:
                _error(f"agents.{name}.concurrency.application", "is application-wide and must be set in defaults")
            if effective["resources"]["memory"]["capacity_bytes"] != resolved_defaults["resources"]["memory"]["capacity_bytes"]:
                _error(f"agents.{name}.resources.memory.capacity_bytes", "is application-wide and must be set in defaults")
            _validate_effective(effective, f"agents.{name}")
            resolved[name] = effective

        for caller_name, sugar_map in role_sugar.items():
            for sugar_key, access_action in _CALLER_ACL_SUGAR.items():
                for target in sugar_map.get(sugar_key) or ():
                    if target == "*":
                        for other_name in resolved:
                            if other_name != caller_name:
                                acl = resolved[other_name]["access"][access_action]
                                if caller_name not in acl and "*" not in acl:
                                    acl.append(caller_name)
                    else:
                        if target not in resolved:
                            _error(f"agents.{caller_name}.{sugar_key}", f"unknown agent {target!r}")
                        acl = resolved[target]["access"][access_action]
                        if caller_name not in acl and "*" not in acl:
                            acl.append(caller_name)

        self._validate_graph(resolved)
        self._validate_state_graph(resolved)
        self._defaults, self._agents = deepcopy(resolved_defaults), deepcopy(resolved)

    @staticmethod
    def _validate_state_graph(agents: dict[str, dict[str, Any]]) -> None:
        graph: dict[str, list[str]] = {name: [] for name in agents}
        for name, cfg in agents.items():
            for event in cfg["trigger"]["events"]:
                parts = event.rsplit(".", 1)
                if len(parts) != 2 or parts[1] not in ("succeeded", "failed", "cancelled"):
                    _error(f"agents.{name}.trigger.events", "expected <source-role>.<terminal-state>")
                source = parts[0]
                if source not in agents or source == name:
                    _error(f"agents.{name}.trigger.events", "unknown or self source role")
                graph[name].append(source)
        try:
            TopologicalSorter(graph).prepare()
        except CycleError as exc:
            _error("agents", f"state trigger graph contains a cycle involving {exc.args[1][0]!r}")

    @staticmethod
    def _validate_graph(agents: dict[str, dict[str, Any]]) -> None:
        graph: dict[str, list[str]] = {}
        for name, cfg in agents.items():
            deps = list(cfg["dependencies"])

            def collect_refs(value: Any, path: str) -> None:
                if isinstance(value, dict):
                    if "ref" in value:
                        if set(value) != {"ref"}:
                            _error(path, "reference must contain only ref")
                        try:
                            ref = value["ref"]
                            parsed = ArtifactRef.parse(ref) if isinstance(ref, str) and ".artifacts." in ref else AgentRef.parse(ref)
                        except ValueError as exc:
                            _error(path, str(exc))
                            return
                        deps.append(parsed.agent)
                    else:
                        for key, item in value.items():
                            collect_refs(item, f"{path}.{key}")
                elif isinstance(value, list):
                    for idx, item in enumerate(value):
                        collect_refs(item, f"{path}[{idx}]")

            for input_name, value in cfg["inputs"].items():
                collect_refs(value, f"agents.{name}.inputs.{input_name}")
            for dep in deps:
                if dep not in agents:
                    _error(f"agents.{name}.dependencies", f"unknown agent {dep!r}")
            graph[name] = deps

        try:
            TopologicalSorter(graph).prepare()
        except CycleError as exc:
            _error("agents", f"agent routing/IO graph contains a cycle involving {exc.args[1][0]!r}")

        for name, cfg in agents.items():
            for action, targets in cfg["access"].items():
                for target in targets:
                    if target != "*" and target not in agents:
                        _error(f"agents.{name}.access.{action}", f"unknown agent {target!r}")
            for group, key in (("supervision", "diagnostic_agent"), ("recovery", "rework")):
                target = cfg[group][key]
                if target is not None and target not in agents:
                    _error(f"agents.{name}.{group}.{key}", f"unknown agent {target!r}")
            route = cfg["recovery"]["rework"]
            if route is not None:
                target_cfg = agents[route]
                if target_cfg["lifetime"] != "task" or target_cfg["dependencies"] or target_cfg["inputs"]:
                    _error(f"agents.{name}.recovery.rework", "requires an explicitly callable task without unresolved inputs")
            if cfg["supervision"]["enabled"] and "diagnose" in cfg["supervision"]["actions"]:
                diag_cfg = agents[cfg["supervision"]["diagnostic_agent"]]
                if name not in diag_cfg["access"]["send"] and "*" not in diag_cfg["access"]["send"]:
                    _error(f"agents.{name}.supervision.diagnostic_agent", "requires target access.send authorization")
                if diag_cfg["lifetime"] != "task" or diag_cfg["dependencies"] or diag_cfg["inputs"]:
                    _error(f"agents.{name}.supervision.diagnostic_agent", "requires an explicitly callable task without unresolved inputs")
            for output in cfg["output"]["required"]:
                if output not in cfg["output"]["declared"]:
                    _error(f"agents.{name}.output.required", f"undeclared output {output!r}")

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, Any]) -> ApplicationSpec:
        if not isinstance(mapping, Mapping):
            _error("application", "must be a mapping")
        unknown = set(mapping) - {"schema_version", "version", "defaults", "agents"}
        if unknown:
            _error("application", f"unknown fields: {', '.join(map(str, unknown))}")
        if "agents" not in mapping:
            _error("agents", "is required")
        if "schema_version" in mapping and "version" in mapping and mapping["schema_version"] != mapping["version"]:
            _error("version", "conflicts with schema_version")
        version = mapping.get("schema_version", mapping.get("version", 1))
        if "defaults" not in mapping:
            return cls(mapping["agents"], schema_version=version)
        if not isinstance(mapping["defaults"], Mapping):
            _error("defaults", "must be a mapping")
        return cls(mapping["agents"], mapping["defaults"], version)

    @classmethod
    def from_yaml(cls, path: str | os.PathLike[str]) -> ApplicationSpec:
        class UniqueLoader(yaml.SafeLoader):
            pass

        def construct_mapping(loader: Any, node: Any, deep: bool = False) -> dict[Any, Any]:
            loader.flatten_mapping(node)
            mapping: dict[Any, Any] = {}
            for key_node, value_node in node.value:
                key = loader.construct_object(key_node, deep=deep)
                try:
                    duplicate = key in mapping
                except TypeError as exc:
                    raise AgentConfigurationError("YAML mapping keys must be scalar") from exc
                if duplicate:
                    raise AgentConfigurationError(f"duplicate YAML key {key!r} at line {key_node.start_mark.line + 1}")
                mapping[key] = loader.construct_object(value_node, deep=deep)
            return mapping

        UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, construct_mapping)
        try:
            with open(os.fspath(path), encoding="utf-8") as stream:
                data = yaml.load(stream, Loader=UniqueLoader)
        except (OSError, yaml.YAMLError, RecursionError) as exc:
            raise AgentConfigurationError(f"cannot load YAML configuration: {exc}") from exc
        return cls.from_mapping(data)

    def with_internal_calls(self) -> ApplicationSpec:
        doc = self.to_dict()
        for cfg in doc["agents"].values():
            for action in ("invoke", "send"):
                if "*" not in cfg["access"][action]:
                    cfg["access"][action].append("*")
        return ApplicationSpec.from_mapping(doc)

    def to_dict(self) -> dict[str, Any]:
        return {"schema_version": 1, "defaults": deepcopy(self._defaults), "agents": deepcopy(self._agents)}

    def agent(self, name: str) -> AgentSpec:
        try:
            return AgentSpec._resolved(name, self._agents[name])
        except KeyError as exc:
            raise AgentConfigurationError(f"unknown agent {name!r}") from exc


__all__ = [
    "AgentConfigurationError", "AgentRef", "AgentSpec", "ApplicationSpec", "ArtifactRef",
    "SUPPORTED_ACTIONS", "SUPPORTED_METRICS", "agent_defaults", "validate_supervision_policy",
]
