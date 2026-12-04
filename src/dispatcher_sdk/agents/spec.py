"""Validated, defensively copied schema-1 agent configuration."""
from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
import math
import os
import re
from typing import Any

from .._sqlite_errors import DispatcherError
from .defaults import agent_defaults
from .references import AgentRef, ArtifactRef


class AgentConfigurationError(DispatcherError, ValueError):
    """A configuration error including the path of the offending value."""


_CALLER_ACL_SUGAR = {"can_invoke": "invoke", "can_send": "send"}


def _extract_caller_sugar(settings: Mapping[str, Any], prefix: str) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """Validate and peel off caller-side ``can_invoke`` / ``can_send`` sugar."""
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


_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_NULLABLE_STR = {"soul", "prompt", "runtime.model", "runtime.reasoning", "instance.key", "session.key", "workspace.path", "completion.validator", "recovery.rework", "supervision.diagnostic_agent", "trigger.session_key"}
_NULLABLE_INT = {"concurrency.agent", "resources.memory.capacity_bytes", "resources.memory.reservation_bytes",
                 "budget.tokens", "budget.agent_calls", "budget.model_turns",
                 "supervision.interval_seconds", "trigger.interval_seconds"}
_ENUMS = {
    "runtime.name": {"opencode"}, "lifetime": {"task", "service"},
    "instance.mode": {"per_task", "fixed", "keyed"}, "trigger.mode": {"inputs_ready", "call", "message", "schedule", "state"},
    "session.mode": {"problem", "new", "keyed"}, "mailbox.policy": {"queue", "reject", "replace_pending", "cancel_and_replace"},
    "files.mode": {"tools", "strict"}, "workspace.mode": {"private", "persistent", "shared"},
    "completion.mode": {"response", "goal"}, "service_stop.mode": {"drain", "cancel"},
}
_STRING_LISTS = {"tags", "runtime.fallbacks", "trigger.events", "access.invoke", "access.send", "access.read_artifacts", "access.cancel", "access.resume", "files.read", "files.write", "files.shared_read", "tools.mcp", "workspace.shared", "output.required", "supervision.metrics", "supervision.actions", "knowledge.read", "knowledge.write", "dependencies"}
_FREE_MAPS = {"inputs", "output.declared"}


class _OmittedDefaults:
    """Distinguish an omitted defaults argument from explicit null."""


_OMITTED_DEFAULTS = _OmittedDefaults()


def _error(path: str, message: str) -> None:
    raise AgentConfigurationError(f"{path}: {message}")


def _json(value: Any, path: str, *, _active: set[int] | None = None, _depth: int = 0) -> Any:
    if _depth > 64:
        _error(path, "maximum nesting depth exceeded")
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    if isinstance(value, (list, Mapping)):
        active = set() if _active is None else _active
        identity = id(value)
        if identity in active:
            _error(path, "cyclic configuration value")
        active.add(identity)
        try:
            if isinstance(value, list):
                return [_json(v, f"{path}[{i}]", _active=active, _depth=_depth + 1) for i, v in enumerate(value)]
            result = {}
            for key, val in value.items():
                if not isinstance(key, str):
                    _error(path, "keys must be strings")
                result[key] = _json(val, f"{path}.{key}", _active=active, _depth=_depth + 1)
            return result
        finally:
            active.remove(identity)
    _error(path, "must contain only JSON-compatible values")


def _merge_free(base: dict, override: dict) -> dict:
    result = deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _merge_free(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _merge(base: dict, override: Mapping, prefix: str = "") -> dict:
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
            # Input and output names are user-defined; mapping values are merged.
            result[key] = _merge_free(default, _json(val, path))
        elif isinstance(default, dict):
            result[key] = _merge(default, val, path)
        else:
            result[key] = _validate(val, default, path)
    return result


def _validate(value: Any, default: Any, path: str) -> Any:
    if value is None:
        if path in _NULLABLE_STR or path in _NULLABLE_INT:
            return None
        _error(path, "null is not allowed")
    if path in _NULLABLE_STR:
        if not isinstance(value, str) or not value:
            _error(path, "must be a non-empty string or null")
    elif path in _NULLABLE_INT or type(default) is int:
        nonnegative = path in {"recovery.technical_retries", "recovery.cancel_grace_seconds"}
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
    elif isinstance(default, list):
        if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
            _error(path, "must be a list of non-empty strings")
    if path in _ENUMS and value not in _ENUMS[path]:
        _error(path, f"must be one of {', '.join(sorted(_ENUMS[path]))}")
    if path == "concurrency.session" and value != 1:
        _error(path, "native sessions require a single writer")
    return deepcopy(value)


def _validate_effective(settings: dict, path: str) -> None:
    from .supervision import validate_policy
    try:
        validate_policy(settings["supervision"], agent=path.removeprefix("agents."))
    except ValueError as exc:
        _error(path + ".supervision", str(exc))
    trigger = settings['trigger']
    mode, events, interval, session = (trigger[k] for k in ('mode', 'events', 'interval_seconds', 'session_key'))
    if session is not None and not session.strip():
        _error(path + '.trigger.session_key', 'must not be blank')
    if mode == 'schedule':
        if interval is None or events:
            _error(path + '.trigger', 'schedule requires interval_seconds and no events')
    elif mode == 'state':
        if not events or interval is not None or len(set(events)) != len(events):
            _error(path + '.trigger', 'state requires distinct events and no interval_seconds')
    elif events or interval is not None or session is not None:
        _error(path + '.trigger', 'events, interval and session key require schedule or state mode')
    if mode in ('schedule', 'state'):
        if settings['lifetime'] == 'service':
            if settings['session']['mode'] == 'new' and session is not None:
                _error(path + '.trigger.session_key', 'new service sessions do not accept a key')
            if settings['session']['mode'] != 'new' and session is None:
                _error(path + '.trigger.session_key', 'is required for continuing service triggers')
        if settings['lifetime'] == 'task' and session is not None:
            _error(path + '.trigger.session_key', 'applies only to service triggers')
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
    def __init__(self, name: str, **settings: Any):
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            _error("name", "must be an identifier")
        self._name = name
        # Validate both schema-1 fields and optional caller-side ACL sugar.
        cleaned, _ = _extract_caller_sugar(settings, f"agents.{name}")
        _merge(agent_defaults(), cleaned)
        self._settings = deepcopy(settings)

    @property
    def name(self) -> str:
        return self._name

    def to_dict(self) -> dict:
        cleaned, _ = _extract_caller_sugar(self._settings, f"agents.{self._name}")
        return _merge(agent_defaults(), cleaned)

    @classmethod
    def _resolved(cls, name: str, settings: dict) -> AgentSpec:
        obj = cls.__new__(cls)
        obj._name, obj._settings = name, deepcopy(settings)
        return obj


class ApplicationSpec:
    def __init__(self, agents: Mapping[str, AgentSpec | dict], defaults: Mapping[str, Any] | _OmittedDefaults = _OMITTED_DEFAULTS, schema_version: int = 1):
        if type(schema_version) is not int or schema_version != 1:
            _error("schema_version", "only schema version 1 is supported")
        if not isinstance(agents, Mapping) or not agents:
            _error("agents", "must be a non-empty mapping")
        if isinstance(defaults, _OmittedDefaults):
            defaults_map: Mapping[str, Any] = {}
        elif not isinstance(defaults, Mapping):
            _error("defaults", "must be a mapping")
            defaults_map = {}
        else:
            defaults_map = defaults
        cleaned_defaults, default_sugar = _extract_caller_sugar(defaults_map, "defaults")
        resolved_defaults = _merge(agent_defaults(), cleaned_defaults)
        resolved = {}
        role_sugar: dict[str, dict[str, list[str]]] = {}
        for name, item in agents.items():
            if not isinstance(name, str) or not _NAME.fullmatch(name):
                _error("agents", "agent names must be identifiers")
            if isinstance(item, AgentSpec):
                if item.name != name:
                    _error(f"agents.{name}", "mapping key and AgentSpec name differ")
                overrides = item._settings
            elif isinstance(item, Mapping):
                overrides = item
            else:
                _error(f"agents.{name}", "must be an AgentSpec or mapping")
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
            for group, key in (("concurrency", "application"),):
                if effective[group][key] != resolved_defaults[group][key]:
                    _error(f"agents.{name}.{group}.{key}", "is application-wide and must be set in defaults")
            if effective["resources"]["memory"]["capacity_bytes"] != resolved_defaults["resources"]["memory"]["capacity_bytes"]:
                _error(f"agents.{name}.resources.memory.capacity_bytes", "is application-wide and must be set in defaults")
            _validate_effective(effective, f"agents.{name}")
            resolved[name] = effective
        # Compile caller-side can_invoke / can_send sugar into target access lists
        # before graph/supervision validation; sugar keys are never emitted in schema-1 dicts.
        for caller_name, sugar_map in role_sugar.items():
            for sugar_key, access_action in _CALLER_ACL_SUGAR.items():
                targets = sugar_map.get(sugar_key)
                if not targets:
                    continue
                for target in targets:
                    if target == "*":
                        for other_name in resolved:
                            if other_name == caller_name:
                                continue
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
    def _validate_state_graph(agents: dict) -> None:
        graph = {name: [] for name in agents}
        for name, cfg in agents.items():
            for event in cfg['trigger']['events']:
                parts = event.rsplit('.', 1)
                if len(parts) != 2 or parts[1] not in ('succeeded', 'failed', 'cancelled'):
                    _error(f'agents.{name}.trigger.events', 'expected <source-role>.<terminal-state>')
                source = parts[0]
                if source not in agents or source == name:
                    _error(f'agents.{name}.trigger.events', 'unknown or self source role')
                graph[name].append(source)
        done, active = set(), set()
        def visit(name):
            if name in active:
                _error('agents', f'state trigger cycle involving {name!r}')
            if name in done:
                return
            active.add(name)
            for source in graph[name]:
                visit(source)
            active.remove(name)
            done.add(name)
        for name in graph:
            visit(name)

    @staticmethod
    def _validate_graph(agents: dict) -> None:
        graph = {}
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
                        deps.append(parsed.agent)
                    else:
                        for key, item in value.items():
                            collect_refs(item, f"{path}.{key}")
                elif isinstance(value, list):
                    for index, item in enumerate(value):
                        collect_refs(item, f"{path}[{index}]")
            for input_name, value in cfg["inputs"].items():
                collect_refs(value, f"agents.{name}.inputs.{input_name}")
            for dep in deps:
                if dep not in agents:
                    _error(f"agents.{name}.dependencies", f"unknown agent {dep!r}")
            graph[name] = deps
        done = set()
        for root in graph:
            if root in done:
                continue
            active = {root}
            stack = [(root, iter(graph[root]))]
            while stack:
                name, children = stack[-1]
                dep = next(children, None)
                if dep is None:
                    stack.pop()
                    active.remove(name)
                    done.add(name)
                elif dep in active:
                    _error("agents", f"dependency cycle involving {dep!r}")
                elif dep not in done:
                    active.add(dep)
                    stack.append((dep, iter(graph[dep])))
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
                target = agents[route]
                if target["lifetime"] != "task" or target["dependencies"] or target["inputs"]:
                    _error(f"agents.{name}.recovery.rework", "requires an explicitly callable task without unresolved inputs")
            if cfg["supervision"]["enabled"] and "diagnose" in cfg["supervision"]["actions"]:
                target = agents[cfg["supervision"]["diagnostic_agent"]]
                if (name not in target["access"]["send"] and "*" not in target["access"]["send"]):
                    _error(f"agents.{name}.supervision.diagnostic_agent", "requires target access.send authorization")
                if target["lifetime"] != "task" or target["dependencies"] or target["inputs"]:
                    _error(f"agents.{name}.supervision.diagnostic_agent", "requires an explicitly callable task without unresolved inputs")
            for output in cfg["output"]["required"]:
                if output not in cfg["output"]["declared"]:
                    _error(f"agents.{name}.output.required", f"undeclared output {output!r}")

    @classmethod
    def from_mapping(cls, mapping: Mapping) -> ApplicationSpec:
        if not isinstance(mapping, Mapping):
            _error("application", "must be a mapping")
        unknown = set(mapping) - {"schema_version", "defaults", "agents"}
        if unknown:
            _error("application", f"unknown fields: {', '.join(map(str, unknown))}")
        if "agents" not in mapping:
            _error("agents", "is required")
        version = mapping.get("schema_version", 1)
        if "defaults" not in mapping:
            return cls(mapping["agents"], schema_version=version)
        if not isinstance(mapping["defaults"], Mapping):
            _error("defaults", "must be a mapping")
        return cls(mapping["agents"], mapping["defaults"], version)

    @classmethod
    def from_yaml(cls, path: str | os.PathLike[str]) -> ApplicationSpec:
        try:
            import yaml
        except ImportError as exc:
            raise AgentConfigurationError("YAML support requires the optional PyYAML dependency") from exc
        class UniqueLoader(yaml.SafeLoader):
            pass
        def construct_mapping(loader, node, deep=False):
            loader.flatten_mapping(node)
            mapping = {}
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
        """Return a copy injecting ``'*'`` into every agent's ``access.invoke`` and ``access.send``."""
        doc = self.to_dict()
        for cfg in doc["agents"].values():
            for action in ("invoke", "send"):
                if "*" not in cfg["access"][action]:
                    cfg["access"][action].append("*")
        return ApplicationSpec.from_mapping(doc)

    def to_dict(self) -> dict:
        return {"schema_version": 1, "defaults": deepcopy(self._defaults), "agents": deepcopy(self._agents)}

    def agent(self, name: str) -> AgentSpec:
        try:
            return AgentSpec._resolved(name, self._agents[name])
        except KeyError as exc:
            raise AgentConfigurationError(f"unknown agent {name!r}") from exc
