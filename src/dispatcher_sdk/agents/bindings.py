"""Pure scoped resolution of frozen agent inputs and dependencies.

The caller must supply a complete candidate snapshot, including the scope fields
not yet exposed by the standalone invocation API. This module neither reads nor
persists data; the caller must atomically validate and persist its decisions.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from typing import Any

from .references import AgentRef, ArtifactRef


class BindingError(ValueError):
    """Resolution failed; ``code`` is suitable for scheduler decisions."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def resolve_bindings(
    config: Mapping[str, Any], candidates: Sequence[Mapping[str, Any]], *,
    run_id: str, problem_id: str, round: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Resolve inputs and return ``(inputs, bindings)``.

    Each binding has ``agent``, ``invocation_id``, ``member`` and ``path``;
    dependency-only bindings have member/path set to None. Paths are lists of
    dictionary keys and list indices relative to inputs. Candidates contain
    invocation_id, agent, run_id, problem_id, round and state. Successful
    members use result.value.output, artifacts[name], progress, config.tags,
    and state for status. A missing successful member is ``missing_input``.
    No source is selected when there are multiple matching candidate rows.
    Artifact bindings include the selected positive version; candidates without
    an artifact_versions map represent legacy immutable version 1 artifacts.
    """
    if not isinstance(run_id, str) or not run_id or not isinstance(problem_id, str) or not problem_id or type(round) is not int or round < 0:
        raise ValueError("run_id and problem_id must be non-empty strings and round a non-negative integer")
    if not isinstance(config, Mapping) or not isinstance(config.get("inputs"), Mapping) or not isinstance(config.get("dependencies"), list):
        raise ValueError("config must contain inputs mapping and dependencies list")
    refs: list[tuple[tuple[Any, ...], AgentRef | ArtifactRef]] = []

    def collect(value: Any, path: tuple[Any, ...]) -> None:
        if isinstance(value, Mapping):
            if "ref" in value:
                if set(value) != {"ref"}:
                    raise BindingError("invalid_ref", f"reference at {path!r} must contain only ref")
                raw = value["ref"]
                try:
                    ref = ArtifactRef.parse(raw) if isinstance(raw, str) and ".artifacts." in raw else AgentRef.parse(raw)
                except ValueError as exc:
                    raise BindingError("invalid_ref", f"reference at {path!r}: {exc}") from exc
                refs.append((path, ref))
            else:
                for key, child in value.items():
                    collect(child, path + (key,))
        elif isinstance(value, list):
            for index, child in enumerate(value):
                collect(child, path + (index,))

    for input_name, value in config["inputs"].items():
        collect(value, (input_name,))
    dependencies = config["dependencies"]
    for dependency in dependencies:
        try:
            AgentRef(dependency, "status")
        except ValueError as exc:
            raise BindingError("invalid_ref", f"invalid dependency: {dependency!r}") from exc
    roles = list(dict.fromkeys([*dependencies, *(ref.agent for _, ref in refs)]))
    selected: dict[str, Mapping[str, Any]] = {}
    matches: dict[str, list[Mapping[str, Any]]] = {role: [] for role in roles}
    for candidate in candidates:
        if not isinstance(candidate, Mapping) or any(key not in candidate for key in ("invocation_id", "agent", "run_id", "problem_id", "round", "state")):
            raise ValueError("candidate must contain invocation_id, agent, run_id, problem_id, round and state")
        if not isinstance(candidate["invocation_id"], str) or not candidate["invocation_id"] or not isinstance(candidate["agent"], str) or not candidate["agent"]:
            raise ValueError("candidate invocation_id and agent must be non-empty strings")
        if candidate["run_id"] == run_id and candidate["problem_id"] == problem_id and type(candidate["round"]) is int and candidate["round"] == round and candidate["agent"] in matches:
            matches[candidate["agent"]].append(candidate)
    for role in roles:
        rows = matches[role]
        if len(rows) > 1:
            raise BindingError("ambiguous", f"multiple candidates for {role!r} in scope")
        if not rows:
            raise BindingError("waiting", f"no candidate for {role!r} in scope")
        selected[role] = rows[0]
    for role, row in selected.items():
        state = row["state"]
        if state in {"failed", "cancelled", "recovery_required"}:
            raise BindingError("upstream_failure", f"{role!r} invocation {row['invocation_id']!r} is {state}")
        if state != "succeeded":
            raise BindingError("waiting", f"{role!r} invocation {row['invocation_id']!r} is not complete")

    resolved = deepcopy(dict(config["inputs"]))
    bindings = [{"agent": role, "invocation_id": selected[role]["invocation_id"], "member": None, "path": None} for role in dict.fromkeys(dependencies)]
    for path, ref in refs:
        row = selected[ref.agent]
        member = f"artifacts.{ref.name}" if isinstance(ref, ArtifactRef) else ref.member
        if isinstance(ref, ArtifactRef):
            source, key = row.get("artifacts"), ref.name
        elif member == "output":
            result = row.get("result")
            source = result.get("value") if isinstance(result, Mapping) else None
            key = "output"
        elif member == "tags":
            source, key = row.get("config"), "tags"
        else:
            source, key = row, "state" if member == "status" else member
        if not isinstance(source, Mapping) or key not in source:
            raise BindingError("missing_input", f"{ref} missing from successful invocation {row['invocation_id']!r}")
        target = resolved
        for part in path[:-1]:
            target = target[part]
        target[path[-1]] = deepcopy(source[key])
        binding = {"agent": ref.agent, "invocation_id": row["invocation_id"], "member": member, "path": list(path)}
        if isinstance(ref, ArtifactRef):
            versions = row.get("artifact_versions") if "artifact_versions" in row else None
            if "artifact_versions" in row:
                if not isinstance(versions, Mapping) or type(versions.get(ref.name)) is not int or versions[ref.name] < 1:
                    raise BindingError("missing_input", f"{ref} version missing or invalid for invocation {row['invocation_id']!r}")
                binding["version"] = versions[ref.name]
            else:
                binding["version"] = 1
        bindings.append(binding)
    return resolved, bindings
