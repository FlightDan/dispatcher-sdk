# Contributing

Report reproducible bugs and propose API changes through
[GitHub Issues](https://github.com/FlightDan/dispatcher-sdk/issues).
Include the SDK version, operating system, Python version, database URL/mode, and a
minimal synthetic reproduction without credentials or private logs.

## Local development

Create and activate a Python 3.10+ virtual environment, then install editable dependencies and run checks:

```sh
python -m pip install -e ".[agents]" pytest mypy build wheel "setuptools>=69.3"
python scripts/lint_cleanroom_invariants.py
python -m mypy --python-version 3.10 --ignore-missing-imports src/dispatcher_sdk tests/typing
python -m pytest -v
python examples/quickstart_workflow.py
python examples/quickstart_agents.py
dispatcher-agents testrun examples/quickstart_workflow.py:demo_pipeline --json
```

## Architectural invariants

All changes must continue to pass `scripts/lint_cleanroom_invariants.py`:
- Every `.py` file under `src/dispatcher_sdk/` is strictly `<= 650` lines.
- Core packages (`core/`, `workspace/`, `agents/`, `workflows/`, and top-level `__init__.py`) have zero references to `opencode` and zero third-party HTTP/LLM SDK imports.
- Only one local SQLite filename (`state.sqlite3`) is allowed; legacy `Dispatcher`, `Orchestrator`, `execution_kernel`, `orchestrator`, and `observability` remain retired.

## Documentation

Keep public API and control-plane references in [docs/](docs/PUBLIC_API.md) and agent integration notes in [DocsforAgents/](DocsforAgents/README.md).

## Building packages

```sh
python -m build
python -m pip install --force-reinstall --no-deps dist/dispatcher_sdk-*-py3-none-any.whl
```

Contributions use the Apache-2.0 license. Report security issues privately via [SECURITY.md](SECURITY.md).
