"""Static cleanroom architectural invariant checks for dispatcher-sdk 0.9.0.dev1."""

from __future__ import annotations

import ast
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "dispatcher_sdk"
MAX_LINES = 650

_CORE_DIRS = {"core", "workspace", "agents", "workflows"}
_OPENCODE_RE = re.compile(r"opencode", re.IGNORECASE)
_SQLITE_FILE_RE = re.compile(r"([A-Za-z0-9_.-]+\.sqlite3)\b")
_FORBIDDEN_HTTP_IMPORTS = {"httpx", "openai", "anthropic", "litellm", "requests"}
_FORBIDDEN_LEGACY_REFS = {"execution_kernel", "orchestrator", "observability"}


def check_cleanroom_invariants(src_root: Path = SRC) -> list[str]:
    violations: list[str] = []
    for dir_path in sorted(p for p in src_root.rglob("*") if p.is_dir()):
        if dir_path.name in _FORBIDDEN_LEGACY_REFS:
            rel_dir = dir_path.relative_to(src_root)
            violations.append(f"{rel_dir}: forbidden legacy directory must not exist")

    for pyc_path in sorted(src_root.rglob("*.pyc")):
        if pyc_path.parent.name != "__pycache__":
            violations.append(f"{pyc_path.relative_to(src_root)}: stray .pyc outside __pycache__")
            continue
        stem = pyc_path.name.split(".", 1)[0]
        if not (pyc_path.parent.parent / f"{stem}.py").is_file():
            violations.append(f"{pyc_path.relative_to(src_root)}: orphan .pyc without matching source .py")

    py_files = sorted(p for p in src_root.rglob("*.py") if "__pycache__" not in p.parts)
    if not py_files:
        violations.append(f"No Python source files found under {src_root}")
        return violations

    for path in py_files:
        rel = path.relative_to(src_root)
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()

        # 1. Hard single-file line cap
        if len(lines) > MAX_LINES:
            violations.append(f"{rel}: {len(lines)} lines exceeds hard cap of {MAX_LINES}")

        # 2. Core packages must have zero opencode references
        top_part = rel.parts[0]
        is_core_scope = top_part in _CORE_DIRS or len(rel.parts) == 1
        if is_core_scope and _OPENCODE_RE.search(text):
            for idx, line in enumerate(lines, 1):
                if _OPENCODE_RE.search(line):
                    violations.append(f"{rel}:{idx}: forbidden core reference to opencode: {line.strip()}")
                    break

        # 3. Single SQLite database file (zero sidecar .sqlite3 files)
        for idx, line in enumerate(lines, 1):
            for match in _SQLITE_FILE_RE.finditer(line):
                fname = match.group(1)
                if fname != "state.sqlite3":
                    violations.append(f"{rel}:{idx}: forbidden sidecar sqlite3 database name {fname!r}")

        # 4. AST checks for retired facades, legacy modules, and external HTTP SDKs
        try:
            tree = ast.parse(text, filename=str(rel))
        except SyntaxError as exc:
            violations.append(f"{rel}:{exc.lineno}: syntax error: {exc.msg}")
            continue

        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and node.name in ("Dispatcher", "Orchestrator"):
                violations.append(f"{rel}:{node.lineno}: retired legacy facade class {node.name!r} must not exist")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if is_core_scope and top in _FORBIDDEN_HTTP_IMPORTS:
                        violations.append(f"{rel}:{node.lineno}: forbidden external HTTP/SDK import {alias.name!r}")
                    if any(part in _FORBIDDEN_LEGACY_REFS for part in alias.name.split(".")):
                        violations.append(f"{rel}:{node.lineno}: forbidden legacy import {alias.name!r}")
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                top = mod.split(".", 1)[0]
                if is_core_scope and top in _FORBIDDEN_HTTP_IMPORTS:
                    violations.append(f"{rel}:{node.lineno}: forbidden external HTTP/SDK import from {mod!r}")
                if any(part in _FORBIDDEN_LEGACY_REFS for part in mod.split(".")):
                    violations.append(f"{rel}:{node.lineno}: forbidden legacy import from {mod!r}")
                for alias in node.names:
                    if is_core_scope and alias.name in _FORBIDDEN_HTTP_IMPORTS:
                        violations.append(f"{rel}:{node.lineno}: forbidden external HTTP/SDK import {alias.name!r}")
                    if alias.name in _FORBIDDEN_LEGACY_REFS:
                        violations.append(f"{rel}:{node.lineno}: forbidden legacy import {alias.name!r}")

    return violations


def main() -> int:
    violations = check_cleanroom_invariants()
    if violations:
        for item in violations:
            print(f"FAIL: {item}", file=sys.stderr)
        return 1
    py_count = len([p for p in SRC.rglob("*.py") if "__pycache__" not in p.parts])
    print(f"OK: cleanroom invariants passed across {py_count} source files (max {MAX_LINES} lines/file)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
