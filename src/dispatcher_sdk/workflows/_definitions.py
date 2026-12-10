"""Definition ownership for one invocation of the workflow driver."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from ._dsl_core import Role, StepHandle, SubworkflowDefinition, WorkflowDefinition


@dataclass
class RunDefinitions:
    run_id: str
    callables: dict[str, Role | StepHandle] = field(default_factory=dict)
    subworkflows: dict[str, SubworkflowDefinition] = field(default_factory=dict)
    supervision: Any = None


active_definitions: ContextVar[RunDefinitions] = ContextVar("dispatcher_run_definitions")


def definitions_for(run_id: str) -> RunDefinitions:
    definitions = active_definitions.get()
    if definitions.run_id != run_id:
        raise RuntimeError(f"workflow definitions do not belong to {run_id!r}")
    return definitions


def collect_definitions(run_id: str, wf_def: WorkflowDefinition) -> RunDefinitions:
    definitions = RunDefinitions(run_id, supervision=wf_def.supervision)
    if wf_def.supervision is not None:
        for sup_obj in (wf_def.supervision.supervisor, wf_def.supervision.escalation_supervisor):
            if isinstance(sup_obj, (Role, StepHandle)):
                definitions.callables[sup_obj.name] = sup_obj
    seen_fns: set[int] = set()

    def _register_item(item: Any) -> None:
        if isinstance(item, (Role, StepHandle)):
            definitions.callables[item.name] = item
        elif isinstance(item, SubworkflowDefinition):
            definitions.subworkflows[item.name] = item
            _walk_fn(item.fn)

    def _walk_fn(fn: Callable[..., Any]) -> None:
        fid = id(fn)
        if fid in seen_fns:
            return
        seen_fns.add(fid)
        namespace = getattr(fn, "__globals__", {})
        names = getattr(getattr(fn, "__code__", None), "co_names", ())
        candidates: list[Any] = [namespace[name] for name in names if name in namespace]
        for cell in getattr(fn, "__closure__", None) or ():
            try:
                candidates.append(cell.cell_contents)
            except ValueError:
                continue
        for val in candidates:
            _register_item(val)
            if isinstance(val, dict):
                for sub in val.values():
                    _register_item(sub)
            elif isinstance(val, (list, tuple, set, frozenset)):
                for sub in val:
                    _register_item(sub)

    if wf_def.roles:
        for role in wf_def.roles.values() if isinstance(wf_def.roles, Mapping) else wf_def.roles:
            _register_item(role)
    _walk_fn(wf_def.fn)
    return definitions
