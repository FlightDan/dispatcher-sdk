"""Zero-dependency strict JSON schema compilation, validation, and mock synthesis."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import MISSING, fields, is_dataclass
import math
import types
import typing
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

_MISSING_MARKER = object()
_NotRequired = getattr(typing, "NotRequired", _MISSING_MARKER)
_Required = getattr(typing, "Required", _MISSING_MARKER)

from ..core.errors import DispatcherError, canonical


class WorkflowError(DispatcherError):
    """Base exception for durable workflow engine errors."""


class ContractError(WorkflowError, ValueError):
    """Raised when workflow input/output/artifact/handoff contracts are violated."""


class SchemaValidationError(ContractError):
    """Raised when structured payload data fails its declared Schema contract."""


def _is_typeddict(tp: Any) -> bool:
    return (
        isinstance(tp, type)
        and issubclass(tp, dict)
        and hasattr(tp, "__annotations__")
        and (hasattr(tp, "__required_keys__") or hasattr(tp, "__total__"))
    )


def _strict_json_clone(value: Any, *, path: str = "value") -> Any:
    """Validate finite strict JSON (or dataclass -> dict) and return an isolated deep copy."""
    if is_dataclass(value) and not isinstance(value, type):
        value = {f.name: getattr(value, f.name) for f in fields(value)}
    elif isinstance(value, tuple):
        value = list(value)
    if value is None or type(value) in (bool, str, int):
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise SchemaValidationError(f"{path}: non-finite float is not JSON-serializable")
        return value
    if type(value) is list:
        return [_strict_json_clone(item, path=f"{path}[{idx}]") for idx, item in enumerate(value)]
    if type(value) is dict:
        out: dict[str, Any] = {}
        for k, v in value.items():
            if type(k) is not str:
                raise SchemaValidationError(f"{path}: dictionary keys must be strings, got {type(k).__name__}")
            out[k] = _strict_json_clone(v, path=f"{path}.{k}")
        return out
    raise SchemaValidationError(f"{path}: unsupported non-JSON value of type {type(value).__name__}")


def compile_schema(spec: Any, *, _seen: set[int] | None = None) -> dict[str, Any] | None:
    """Normalize None, JSON Schema dict, TypedDict, dataclass, or Python type into a canonical schema dict."""
    if spec is None:
        return None
    if isinstance(spec, dict):
        return deepcopy(spec)
    seen = set() if _seen is None else _seen
    ident = id(spec)
    if ident in seen:
        return {"type": "object"}
    seen.add(ident)
    try:
        if spec is Any or spec is object:
            return {}
        if spec is str:
            return {"type": "string"}
        if spec is int:
            return {"type": "integer"}
        if spec is float:
            return {"type": "number"}
        if spec is bool:
            return {"type": "boolean"}
        if spec is type(None):
            return {"type": "null"}
        if spec is dict:
            return {"type": "object"}
        if spec is list or spec is tuple:
            return {"type": "array"}

        origin = get_origin(spec)
        args = get_args(spec)
        if origin is Literal:
            return {"enum": [_strict_json_clone(a, path="schema.enum") for a in args]}
        if origin in (Union, getattr(types, "UnionType", object)):
            non_none = [a for a in args if a is not type(None)]
            has_none = len(non_none) != len(args)
            if len(non_none) == 1:
                sub = compile_schema(non_none[0], _seen=seen) or {}
                if has_none:
                    sub_t = sub.get("type")
                    if isinstance(sub_t, str):
                        sub["type"] = [sub_t, "null"]
                    elif isinstance(sub_t, list) and "null" not in sub_t:
                        sub["type"] = [*sub_t, "null"]
                    elif "type" not in sub:
                        sub = {"anyOf": [sub, {"type": "null"}]}
                return sub
            return {"anyOf": [compile_schema(a, _seen=seen) or {} for a in args]}
        if origin in (list, tuple, Sequence):
            schema: dict[str, Any] = {"type": "array"}
            if origin is tuple and spec is not typing.Tuple and not (len(args) == 2 and args[1] is Ellipsis):
                tuple_args = () if args == ((),) else args
                schema.update(
                    prefixItems=[compile_schema(arg, _seen=seen) or {} for arg in tuple_args],
                    minItems=len(tuple_args), maxItems=len(tuple_args), items=False,
                )
            elif args:
                schema["items"] = compile_schema(args[0], _seen=seen) or {}
            return schema
        if origin in (dict, Mapping):
            schema = {"type": "object"}
            if len(args) == 2:
                val_schema = compile_schema(args[1], _seen=seen)
                if val_schema is not None:
                    schema["additionalProperties"] = val_schema
            return schema

        if _is_typeddict(spec):
            raw_hints = get_type_hints(spec, include_extras=True)
            if hasattr(spec, "__required_keys__"):
                req_keys = set(spec.__required_keys__)
            elif getattr(spec, "__total__", True):
                req_keys = set(raw_hints)
            else:
                req_keys = set()
            props = {}
            for name, tp in raw_hints.items():
                orig = get_origin(tp)
                orig_name = getattr(orig, "__name__", None) or getattr(orig, "_name", None)
                if orig is _NotRequired or orig_name == "NotRequired":
                    req_keys.discard(name)
                    inner = get_args(tp)
                    tp = inner[0] if inner else Any
                elif orig is _Required or orig_name == "Required":
                    req_keys.add(name)
                    inner = get_args(tp)
                    tp = inner[0] if inner else Any
                props[name] = compile_schema(tp, _seen=seen) or {}
            return {
                "type": "object",
                "properties": props,
                "required": sorted(req_keys),
                "additionalProperties": False,
            }

        if is_dataclass(spec) and isinstance(spec, type):
            hints = get_type_hints(spec)
            props = {}
            req: list[str] = []
            for f in fields(spec):
                ft = hints.get(f.name, f.type)
                props[f.name] = compile_schema(ft, _seen=seen) or {}
                if f.default is MISSING and f.default_factory is MISSING:
                    req.append(f.name)
            return {
                "type": "object",
                "properties": props,
                "required": sorted(req),
                "additionalProperties": False,
            }
        raise ContractError(f"unsupported schema specification: {spec!r}")
    finally:
        seen.discard(ident)


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "boolean":
        return type(value) is bool
    if expected == "integer":
        return type(value) is int
    if expected == "number":
        return type(value) in (int, float) and math.isfinite(float(value))
    if expected == "string":
        return type(value) is str
    if expected == "array":
        return type(value) is list
    if expected == "object":
        return type(value) is dict
    if expected == "any":
        return True
    return False


def validate_schema(value: Any, schema: Any, *, path: str = "data") -> Any:
    """Validate ``value`` against ``schema`` (if provided) and return isolated strict JSON data."""
    normalized = _strict_json_clone(value, path=path)
    compiled = compile_schema(schema)
    if compiled is None:
        return normalized
    _validate_node(normalized, compiled, path=path)
    return normalized


def _json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_json_equal(a, b) for a, b in zip(left, right))
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_json_equal(value, right[k]) for k, value in left.items())
    return bool(left == right)


def _validate_node(value: Any, schema: dict[str, Any], *, path: str) -> None:
    if not schema:
        return
    if "anyOf" in schema:
        errors: list[str] = []
        for variant in schema["anyOf"]:
            try:
                _validate_node(value, variant, path=path)
                break
            except SchemaValidationError as exc:
                errors.append(str(exc))
        else:
            raise SchemaValidationError(f"{path}: value did not match anyOf schemas ({'; '.join(errors)})")

    if "const" in schema and not _json_equal(value, canonical(schema["const"])):
        raise SchemaValidationError(f"{path}: expected constant {schema['const']!r}, got {value!r}")

    if "enum" in schema:
        allowed = [canonical(item) for item in schema["enum"]]
        if not any(_json_equal(value, candidate) for candidate in allowed):
            raise SchemaValidationError(f"{path}: value {value!r} not in allowed enum {schema['enum']!r}")

    expected_type = schema.get("type")
    if expected_type is not None:
        allowed_types = [expected_type] if isinstance(expected_type, str) else list(expected_type)
        if not any(_matches_type(value, t) for t in allowed_types):
            raise SchemaValidationError(f"{path}: expected type {expected_type!r}, got {type(value).__name__}")

    if type(value) is str:
        min_len = schema.get("minLength")
        max_len = schema.get("maxLength")
        if min_len is not None and len(value) < int(min_len):
            raise SchemaValidationError(f"{path}: string length {len(value)} < minLength {min_len}")
        if max_len is not None and len(value) > int(max_len):
            raise SchemaValidationError(f"{path}: string length {len(value)} > maxLength {max_len}")

    if type(value) in (int, float):
        minimum = schema.get("minimum")
        maximum = schema.get("maximum")
        if minimum is not None and value < minimum:
            raise SchemaValidationError(f"{path}: {value} < minimum {minimum}")
        if maximum is not None and value > maximum:
            raise SchemaValidationError(f"{path}: {value} > maximum {maximum}")

    if type(value) is list:
        min_items = schema.get("minItems")
        max_items = schema.get("maxItems")
        if min_items is not None and len(value) < int(min_items):
            raise SchemaValidationError(f"{path}: array length {len(value)} < minItems {min_items}")
        if max_items is not None and len(value) > int(max_items):
            raise SchemaValidationError(f"{path}: array length {len(value)} > maxItems {max_items}")
        prefix = schema.get("prefixItems", [])
        for idx, item in enumerate(value):
            item_schema = prefix[idx] if idx < len(prefix) else schema.get("items")
            if item_schema is False:
                raise SchemaValidationError(f"{path}[{idx}]: additional item is forbidden")
            if isinstance(item_schema, dict):
                _validate_node(item, item_schema, path=f"{path}[{idx}]")

    if type(value) is dict:
        for req_key in schema.get("required") or ():
            if req_key not in value:
                raise SchemaValidationError(f"{path}: missing required field {req_key!r}")
        properties = schema.get("properties") or {}
        additional = schema.get("additionalProperties", True)
        for key, item in value.items():
            if key in properties:
                prop_schema = properties[key]
                if isinstance(prop_schema, dict):
                    _validate_node(item, prop_schema, path=f"{path}.{key}")
            elif additional is False:
                raise SchemaValidationError(f"{path}: unexpected additional property {key!r}")
            elif isinstance(additional, dict):
                _validate_node(item, additional, path=f"{path}.{key}")


def _mock_branch_schema(siblings: dict[str, Any], branch: dict[str, Any]) -> dict[str, Any]:
    """Combine supported generation hints; the caller validates against the original schema."""
    hints = {**siblings, **branch}
    for low, high in (("minimum", "maximum"), ("minLength", "maxLength"), ("minItems", "maxItems")):
        if low in siblings and low in branch:
            hints[low] = max(siblings[low], branch[low])
        if high in siblings and high in branch:
            hints[high] = min(siblings[high], branch[high])
    if "type" in siblings and "type" in branch:
        left, right = siblings["type"], branch["type"]
        outer = {left} if isinstance(left, str) else set(left)
        inner = [right] if isinstance(right, str) else right
        common = [kind for kind in inner if kind in outer]
        if ("number" in outer and "integer" in inner) or ("integer" in outer and "number" in inner):
            common.append("integer")
        if not common:
            raise SchemaValidationError("anyOf branch has no type in common with its enclosing schema")
        hints["type"] = common
    if "properties" in siblings and "properties" in branch:
        props = dict(siblings["properties"])
        for name, sub in branch["properties"].items():
            props[name] = _mock_branch_schema(props[name], sub) if name in props else sub
        hints["properties"] = props
    if "required" in siblings and "required" in branch:
        hints["required"] = sorted(set(siblings["required"]) | set(branch["required"]))
    return hints


def synthesize_mock(
    schema: Any,
    *,
    seed_name: str = "node",
    field_name: str = "value",
    round_num: int = 1,
    overrides: Any = None,
) -> Any:
    """Synthesize a valid strict-JSON mock payload conforming to ``schema``."""
    compiled = compile_schema(schema)
    if compiled is None:
        if overrides is not None:
            return _strict_json_clone(overrides, path="overrides")
        return {"mock": True, "node": seed_name, "round": round_num}

    def _synth(node_schema: dict[str, Any], fname: str, ov: Any) -> Any:
        if ov is not None and not isinstance(ov, dict):
            return _strict_json_clone(ov, path=fname)
        if not node_schema:
            return _strict_json_clone(ov, path=fname) if ov is not None else {"mock": True, "node": seed_name}
        if "anyOf" in node_schema:
            variants = [v for v in node_schema["anyOf"] if isinstance(v, dict)]
            ordered = [v for v in variants if v.get("type") != "null"] + [v for v in variants if v.get("type") == "null"]
            last_err: Exception | None = None
            siblings = {k: v for k, v in node_schema.items() if k != "anyOf"}
            for cand_schema in ordered:
                try:
                    hints = _mock_branch_schema(siblings, cand_schema)
                    candidates = hints.get("enum", []) if ov is None else []
                    for value in candidates:
                        try:
                            _validate_node(value, node_schema, path=fname)
                            return deepcopy(value)
                        except SchemaValidationError:
                            continue
                    cand = _synth(hints, fname, ov)
                    _validate_node(cand, node_schema, path=fname)
                    return cand
                except SchemaValidationError as exc:
                    last_err = exc
            if last_err is not None:
                raise last_err
        if "const" in node_schema:
            return _strict_json_clone(ov, path=fname) if ov is not None else deepcopy(node_schema["const"])
        if "default" in node_schema and ov is None:
            return deepcopy(node_schema["default"])
        if "enum" in node_schema and node_schema["enum"] and ov is None:
            return deepcopy(node_schema["enum"][0])

        t = node_schema.get("type", "object")
        if isinstance(t, list):
            non_null = [x for x in t if x != "null"]
            t = non_null[0] if non_null else "null"

        if t == "null":
            return None
        if t == "boolean":
            return True
        if t == "integer":
            lo = node_schema.get("minimum")
            hi = node_schema.get("maximum")
            if lo is not None and hi is not None:
                lo_i, hi_i = math.ceil(float(lo)), math.floor(float(hi))
                if lo_i > hi_i:
                    raise SchemaValidationError(f"{fname}: unsatisfiable integer range [{lo}, {hi}]")
                return int(max(lo_i, min(hi_i, int(round_num))))
            if hi is not None:
                return int(min(math.floor(float(hi)), int(round_num)))
            if lo is not None:
                return int(max(math.ceil(float(lo)), int(round_num)))
            return int(round_num)
        if t == "number":
            lo = node_schema.get("minimum")
            hi = node_schema.get("maximum")
            if lo is not None and hi is not None:
                lo_f, hi_f = float(lo), float(hi)
                if lo_f > hi_f:
                    raise SchemaValidationError(f"{fname}: unsatisfiable number range [{lo}, {hi}]")
                return float(max(lo_f, min(hi_f, float(round_num))))
            if hi is not None:
                return float(min(float(hi), float(round_num)))
            if lo is not None:
                return float(max(float(lo), float(round_num)))
            return float(round_num)
        if t == "string":
            text = f"mock_{seed_name}_{fname}_r{round_num}"
            min_len = int(node_schema.get("minLength", 0))
            max_len = node_schema.get("maxLength")
            if max_len is not None and min_len > int(max_len):
                raise SchemaValidationError(f"{fname}: minLength {min_len} > maxLength {max_len}")
            if len(text) < min_len:
                text = text + ("_" * (min_len - len(text)))
            if max_len is not None and len(text) > int(max_len):
                text = text[: int(max_len)]
            return text
        if t == "array":
            if isinstance(ov, list):
                return _strict_json_clone(ov, path=fname)
            min_items = int(node_schema.get("minItems", 0))
            max_items = node_schema.get("maxItems")
            if max_items is not None and min_items > int(max_items):
                raise SchemaValidationError(f"{fname}: minItems {min_items} > maxItems {max_items}")
            item_schema = node_schema.get("items")
            prefix = node_schema.get("prefixItems", [])
            count = max(min_items, len(prefix), int(isinstance(item_schema, dict)))
            if max_items is not None:
                count = min(count, int(max_items))
            items = []
            for idx in range(count):
                sub = prefix[idx] if idx < len(prefix) else item_schema
                item = _synth(sub, f"{fname}_{idx}", None) if isinstance(sub, dict) else f"mock_{seed_name}_{idx}"
                items.append(item)
            return items
        if t == "object":
            props = node_schema.get("properties") or {}
            req = set(node_schema.get("required") or ())
            additional = node_schema.get("additionalProperties", True)
            result: dict[str, Any] = {}
            ov_map = ov if isinstance(ov, dict) else {}
            for k in sorted(set(props) | req):
                if k in ov_map:
                    if k in props and isinstance(props[k], dict) and isinstance(ov_map[k], dict):
                        result[k] = _synth(props[k], k, ov_map[k])
                    elif k not in props and isinstance(additional, dict) and isinstance(ov_map[k], dict):
                        result[k] = _synth(additional, k, ov_map[k])
                    else:
                        result[k] = _strict_json_clone(ov_map[k], path=f"{fname}.{k}")
                elif k in props and isinstance(props[k], dict):
                    result[k] = _synth(props[k], k, None)
                elif isinstance(additional, dict):
                    result[k] = _synth(additional, k, None)
                else:
                    result[k] = f"mock_{seed_name}_{k}"
            for k, v in ov_map.items():
                if k not in result:
                    if isinstance(additional, dict) and isinstance(v, dict):
                        result[k] = _synth(additional, k, v)
                    else:
                        result[k] = _strict_json_clone(v, path=f"{fname}.{k}")
            if not props and not req and not result and additional is True:
                result = {"mock": True, "node": seed_name, "round": round_num}
            return result
        return {"mock": True, "node": seed_name}

    out = _synth(compiled, field_name, overrides)
    return validate_schema(out, compiled, path=seed_name)


__all__ = [
    "ContractError",
    "SchemaValidationError",
    "WorkflowError",
    "_strict_json_clone",
    "compile_schema",
    "synthesize_mock",
    "validate_schema",
]
