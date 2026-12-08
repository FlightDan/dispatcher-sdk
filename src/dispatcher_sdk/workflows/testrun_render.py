"""Renderers (JSON, Mermaid, interactive HTML SVG) and datatypes for zero-token workflow `testrun`."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, fields, is_dataclass
import hashlib
import html
import json
from typing import Any


@dataclass(frozen=True, slots=True)
class TestrunDiagnostic:
    """Actionable static/runtime defect finding surfaced by `testrun_workflow`."""

    severity: str
    code: str
    message: str
    role: str | None = None
    ticket_id: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "severity": self.severity,
            "code": self.code,
            "message": self.message,
            "role": self.role,
            "ticket_id": self.ticket_id,
            "details": dict(self.details),
        }


@dataclass(frozen=True, slots=True)
class HandoffNode:
    """Single node in the traced workflow handoff DAG."""

    node_id: str
    ticket_id: str
    role: str
    instance_key: str | None
    kind: str
    reworkable: bool
    session_mode: str
    session_id: str | None
    rev: int
    scope_path: str
    artifacts: tuple[str, ...] = ()
    has_git_commit: bool = False
    state: str = "settled"

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "ticket_id": self.ticket_id,
            "role": self.role,
            "instance_key": self.instance_key,
            "kind": self.kind,
            "reworkable": self.reworkable,
            "session_mode": self.session_mode,
            "session_id": self.session_id,
            "rev": self.rev,
            "scope_path": self.scope_path,
            "artifacts": list(self.artifacts),
            "has_git_commit": self.has_git_commit,
            "state": self.state,
        }


@dataclass(frozen=True, slots=True)
class HandoffEdge:
    """Directed handoff or rework back-edge in the traced workflow graph."""

    source: str
    target: str
    kind: str
    label: str = ""
    artifacts: tuple[str, ...] = ()
    has_git: bool = False
    session_preserved: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "target": self.target,
            "kind": self.kind,
            "label": self.label,
            "artifacts": list(self.artifacts),
            "has_git": self.has_git,
            "session_preserved": self.session_preserved,
        }


@dataclass
class TestrunResult:
    """Complete result object returned by `testrun_workflow` with JSON, Mermaid, and HTML exporters."""

    workflow_name: str
    status: str
    run_id: str
    value: Any
    nodes: list[HandoffNode]
    edges: list[HandoffEdge]
    diagnostics: list[TestrunDiagnostic]
    rework_count: int = 0
    cache_hits: int = 0
    trace_events: list[dict[str, Any]] = field(default_factory=list)
    application_state: dict[str, Any] = field(default_factory=dict)

    @property
    def errors(self) -> list[TestrunDiagnostic]:
        return [d for d in self.diagnostics if d.severity == "error"]

    @property
    def warnings(self) -> list[TestrunDiagnostic]:
        return [d for d in self.diagnostics if d.severity != "error"]

    @property
    def ok(self) -> bool:
        return self.status == "succeeded" and not self.errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "workflow_name": self.workflow_name,
            "status": self.status,
            "run_id": self.run_id,
            "value": _export_json_safe(self.value),
            "rework_count": self.rework_count,
            "cache_hits": self.cache_hits,
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
            "diagnostics": [d.to_dict() for d in self.diagnostics],
            "application_state": self.application_state,
        }

    def to_mermaid(self) -> str:
        return render_mermaid(self)

    def to_html(self) -> str:
        return render_html(self)


def _export_json_safe(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, float, str)):
        return val
    if hasattr(val, "to_triad_ref") and callable(val.to_triad_ref):
        return _export_json_safe(val.to_triad_ref())
    if hasattr(val, "to_dict") and callable(val.to_dict):
        return _export_json_safe(val.to_dict())
    if is_dataclass(val) and not isinstance(val, type):
        return {f.name: _export_json_safe(getattr(val, f.name)) for f in fields(val)}
    if isinstance(val, Mapping):
        return {str(k): _export_json_safe(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_export_json_safe(x) for x in val]
    return str(val)


def _safe_script_json(obj: Any) -> str:
    raw = json.dumps(obj, ensure_ascii=False, indent=2)
    return (
        raw.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _safe_mmd_id(text: str) -> str:
    slug = "".join(ch if ch.isalnum() else "_" for ch in text)
    short_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]
    return f"n_{slug}_{short_hash}"


def render_mermaid(result: TestrunResult) -> str:
    lines: list[str] = ["flowchart LR"]
    error_tids = {d.ticket_id for d in result.errors if d.ticket_id}
    error_roles = {d.role for d in result.errors if d.role}

    lines.append(f"  %% workflow={result.workflow_name} status={result.status} ok={result.ok}")
    lines.append("  classDef err fill:#fee2e2,stroke:#b91c1c,color:#7f1d1d,stroke-width:2px")
    lines.append("  classDef decision fill:#fef3c7,stroke:#b45309,color:#78350f")
    lines.append("  classDef stepnode fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e")
    lines.append("  classDef rolenode fill:#ecfdf5,stroke:#047857,color:#064e3b")

    for node in result.nodes:
        nid = _safe_mmd_id(node.node_id)
        role_title = f"{node.role}[{node.instance_key}]" if node.instance_key else node.role
        role_title = role_title.replace("\r", " ").replace("\n", " ")
        meta_parts = [f"v{node.rev}", node.kind]
        if node.artifacts:
            meta_parts.append("arts:" + ",".join(a.replace("\r", " ").replace("\n", " ") for a in node.artifacts))
        if node.has_git_commit:
            meta_parts.append("git")
        if node.session_id:
            meta_parts.append(f"sess:{node.session_mode}")
        label = f"{role_title}\\n({' | '.join(meta_parts)})".replace('"', "'")
        if node.kind == "decision":
            lines.append(f'  {nid}{{"{label}"}}')
        else:
            lines.append(f'  {nid}["{label}"]')
        if node.ticket_id in error_tids or node.role in error_roles:
            lines.append(f"  class {nid} err")
        elif node.kind == "decision":
            lines.append(f"  class {nid} decision")
        elif node.kind == "step":
            lines.append(f"  class {nid} stepnode")
        else:
            lines.append(f"  class {nid} rolenode")

    for edge in result.edges:
        src = _safe_mmd_id(edge.source)
        dst = _safe_mmd_id(edge.target)
        lbl = (edge.label or edge.kind).replace("\r", " ").replace("\n", " ").replace('"', "'")
        arrow = "-.->" if edge.kind == "rework" else "-->"
        lines.append(f'  {src} {arrow}|"{lbl}"| {dst}')
    return "\n".join(lines)


def render_html(result: TestrunResult) -> str:
    data_json = _safe_script_json(result.to_dict())
    mmd = render_mermaid(result)
    status_color = "#15803d" if result.ok else "#b91c1c"
    diag_rows = "".join(
        f"<li class='diag-{html.escape(d.severity)}'><strong>[{html.escape(d.severity.upper())}]</strong> "
        f"<code>{html.escape(d.code)}</code> ({html.escape(d.role or '-')}): {html.escape(d.message)}</li>"
        for d in result.diagnostics
    ) or "<li>No defects detected.</li>"

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>Testrun: {html.escape(result.workflow_name)}</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; margin: 24px; background: #f8fafc; color: #0f172a; }}
  .badge {{ display: inline-block; padding: 4px 10px; border-radius: 999px; color: #fff; background: {status_color}; font-weight: 600; }}
  .grid {{ display: grid; grid-template-columns: 2fr 1fr; gap: 18px; margin-top: 16px; }}
  .card {{ background: #fff; border: 1px solid #cbd5e1; border-radius: 10px; padding: 16px; box-shadow: 0 1px 2px rgba(0,0,0,0.04); }}
  pre {{ background: #0f172a; color: #e2e8f0; padding: 12px; border-radius: 8px; overflow: auto; font-size: 12px; }}
  .diag-error {{ color: #b91c1c; }}
  .diag-warning {{ color: #b45309; }}
  svg {{ width: 100%; min-height: 360px; border: 1px dashed #cbd5e1; border-radius: 8px; background: #ffffff; }}
</style>
</head>
<body>
  <h1>Workflow Testrun: {html.escape(result.workflow_name)} <span class="badge">{"PASS" if result.ok else "FAIL"}</span></h1>
  <p>status=<code>{html.escape(result.status)}</code> | nodes={len(result.nodes)} | edges={len(result.edges)} | reworks={result.rework_count} | cache_hits={result.cache_hits}</p>
  <div class="grid">
    <div class="card">
      <h2>Handoff Graph</h2>
      <svg id="graph-svg" viewBox="0 0 960 420"></svg>
      <h3>Mermaid</h3>
      <pre>{html.escape(mmd)}</pre>
    </div>
    <div class="card">
      <h2>Diagnostics ({len(result.diagnostics)})</h2>
      <ul>{diag_rows}</ul>
      <h3>Node Inspector</h3>
      <pre id="inspector">Click a node in the graph to inspect Triad details.</pre>
    </div>
  </div>
  <script>
    const DATA = {data_json};
    const svg = document.getElementById("graph-svg");
    const inspector = document.getElementById("inspector");
    const nodes = DATA.nodes || [];
    const edges = DATA.edges || [];
    const pos = {{}};
    nodes.forEach((n, idx) => {{
      const col = idx % 4;
      const row = Math.floor(idx / 4);
      pos[n.node_id] = {{ x: 40 + col * 225, y: 40 + row * 105 }};
    }});
    edges.forEach((e) => {{
      const a = pos[e.source], b = pos[e.target];
      if (!a || !b) return;
      const line = document.createElementNS("http://www.w3.org/2000/svg", "line");
      line.setAttribute("x1", a.x + 85); line.setAttribute("y1", a.y + 28);
      line.setAttribute("x2", b.x + 85); line.setAttribute("y2", b.y + 28);
      line.setAttribute("stroke", e.kind === "rework" ? "#dc2626" : "#64748b");
      line.setAttribute("stroke-width", "2");
      if (e.kind === "rework") line.setAttribute("stroke-dasharray", "6 4");
      svg.appendChild(line);
    }});
    nodes.forEach((n) => {{
      const p = pos[n.node_id];
      const g = document.createElementNS("http://www.w3.org/2000/svg", "g");
      g.style.cursor = "pointer";
      const rect = document.createElementNS("http://www.w3.org/2000/svg", "rect");
      rect.setAttribute("x", p.x); rect.setAttribute("y", p.y);
      rect.setAttribute("width", 170); rect.setAttribute("height", 56); rect.setAttribute("rx", 8);
      rect.setAttribute("fill", n.kind === "decision" ? "#fef3c7" : (n.kind === "step" ? "#e0f2fe" : "#ecfdf5"));
      rect.setAttribute("stroke", "#334155");
      const text = document.createElementNS("http://www.w3.org/2000/svg", "text");
      text.setAttribute("x", p.x + 85); text.setAttribute("y", p.y + 32);
      text.setAttribute("text-anchor", "middle"); text.setAttribute("font-size", "12");
      text.textContent = (n.instance_key ? `${{n.role}}[${{n.instance_key}}]` : n.role) + ` (v${{n.rev}})`;
      g.appendChild(rect); g.appendChild(text);
      g.addEventListener("click", () => {{ inspector.textContent = JSON.stringify(n, null, 2); }});
      svg.appendChild(g);
    }});
  </script>
</body>
</html>
"""


__all__ = [
    "HandoffEdge",
    "HandoffNode",
    "TestrunDiagnostic",
    "TestrunResult",
    "render_html",
    "render_mermaid",
]
