# Dispatcher SDK: Integration Guide (`0.9.0.dev2`)

Use this directory when building multi-agent applications or reactive workflows with `dispatcher-sdk` `0.9.0.dev2`.

## Architecture Overview

- **Cleanroom Persistence (`state.sqlite3` / `postgresql://`)**: Single-database DBOS Transact Python engine (`DatabaseManager`). Database rows hold `< 16 KiB` (`MAX_DB_HANDLE_BYTES`) structured JSON handles; large blobs and source trees use disk CAS (`.sdk/blobs/<sha256>`) and bare Git (`.sdk/git/repo.git`).
- **Pythonic Reactive Workflows (`dispatcher_sdk.workflows`)**:
  - Decorators & primitives: `@workflow`, `@subworkflow`, `@step(..., timeout_seconds=..., isolate_process=...)`, `ctx.exec(...)`, `Role[key](...) -> Ticket[T]`, `snap = await ticket`, `batch = await ctx.all(...)`, `ctx.effect(...)`, `for turn in ctx.converge(...): if await turn.decide(...): break`.
  - **Inline Fault Sugar & Replay-Safe State**: Enable `ctx.converge(..., inline_faults=True)` or `with ctx.inline_faults():` to handle branch failures flatly via `if snap.fault:` / `if not snap.ok:` (and `if not batch.ok:` / `if verdict.fault:`), increment transactional `DurableCounter` (`ctx.counter(...)`) / `DurableVar` (`ctx.var(...)`), and route recovery explicitly via `turn.review(...)`, `turn.apply(...)`, `turn.dispatch_fault(...)`, or `turn.park(...)`.
  - **Immutable Triad Handoffs**: `Snapshot[T]` exposes only structured `data`, declared read-only `ArtifactHandle` entries, `GitCommitRef` handles, and inline `.ok` / `.fault` status (direct path/index access raises `TriadBoundaryError`).
  - **Dry-Run & Graph Export**: `testrun_workflow` / `dispatcher-agents testrun` detect `dead_agent`, `broken_handoff`, `empty_rework_targets`, and `lost_session_continuity` with Mermaid and standalone HTML export.
- **Agent Control Plane (`dispatcher_sdk.agents`)**:
  - Entry points: `AgentApp`, `open_agents`, `preflight_agents`, `ApplicationSpec`, `dispatcher-agents {preflight, validate, run, inspect, resolve, cancel, terminate, config, testrun}`.
  - Embedded default harness: `BashHarnessAdapter` with swappable `ModelClient` (default `StdlibSSEClient`, zero third-party HTTP/LLM SDK dependencies in core).
  - Governance & OS safety: 5-action default-deny ACLs (`invoke`, `send`, `read_artifacts`, `cancel`, `resume`), dynamic `PermissionJournal` subtree revocation, `.AgentAppinfo` atomic workspace mutexes, OS process-tree reaping (`PR_SET_CHILD_SUBREAPER` + HMAC receipts / Windows Job Objects), `IntentMachine` quarantine for indeterminate crashes, `.wait(..., cancel_on_timeout=True)` default timeout termination/workspace-lock release, and `cancel_run` sealing reopenable `failed` runs into `cancelled`.
- **Peripheral Runtime Adapters (`dispatcher_sdk.adapters`)**:
  - `CallableAgentAdapter`, `HeadlessCLIAdapter`, `OpenCodeAdapter`, and `OpenSandboxBackend`.

## References & Verification

- [Public API Reference](../docs/PUBLIC_API.md)
- [Agent Control Plane](../docs/AGENT_CONTROL.md)
- [Workflow Quickstart](../examples/quickstart_workflow.py)
- [Agent App Quickstart](../examples/quickstart_agents.py)

Run full local verification from the repository root:

```bash
python scripts/lint_cleanroom_invariants.py
python -m mypy --python-version 3.10 --ignore-missing-imports src/dispatcher_sdk tests/typing
python -m pytest -v
python examples/quickstart_workflow.py
python examples/quickstart_agents.py
dispatcher-agents testrun examples/quickstart_workflow.py:demo_pipeline --json
```
