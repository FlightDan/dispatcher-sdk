# Releasing

Publish GitHub Releases from validated `main` commits.

1. Keep `pyproject.toml`, `src/dispatcher_sdk/_version.py`, documentation, and `CHANGELOG.md` synchronized.
2. Ensure all CI verification gates pass before tagging:
   - `python scripts/lint_cleanroom_invariants.py`
   - `python -m mypy --python-version 3.10 --ignore-missing-imports src/dispatcher_sdk tests/typing`
   - `python -m pytest -v`
   - `python examples/quickstart_workflow.py` and `python examples/quickstart_agents.py`
   - `python -m build` (both wheel and source distribution following `MANIFEST.in`)
3. Tag the exact package version with a leading `v`. The workflow publishes `X.Y.Z` as a regular release and versions ending in `.devN`, `aN`, `bN`, or `rcN` as pre-releases.
4. Never push release tags without complete passing CI and cleanroom lint checks.
