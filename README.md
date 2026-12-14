# dispatcher-sdk (`0.9.0.dev2`)

Durable, Pythonic reactive agent workflow SDK powered by **DBOS Transact Python**, an embedded FreeHand-paradigm **BashHarness** (`StdlibSSEClient`), immutable Triad handoffs (`Schema data + CAS Artifact + Git Commit SHA`), zero-token `testrun`, and OS-enforced agent governance.

## Key Features (`0.9.0.dev2`)

- **DBOS Single-Database Persistence**: Backed by `dbos>=3.0.0,<4` with a single SQLite file (`<state_dir>/state.sqlite3`) locally and portable PostgreSQL (`postgresql://...`) for production.
- **Pythonic Reactive Workflows (`@workflow`, `@subworkflow`, `@step`, `Role[key]`)**:
  - Zero-token async replay (`snap = await role[key](...)`, `batch = await ctx.all([...])`) with selective `input_lineage` rework invalidation and bounded `keyed` session continuity.
  - Flat `await` + `if snap.fault:` inline fault syntactic sugar (`ctx.converge(..., inline_faults=True)` / `with ctx.inline_faults():`), `Snapshot.ok` / `.fault`, `SnapshotBatch.ok` / `.fault`, replay-safe `DurableCounter` (`ctx.counter(...)`) & `DurableVar` (`ctx.var(...)`), and split `turn.review(...)` + `turn.apply(...)` / `turn.dispatch_fault(...)` / `turn.park(...)` control.
  - `ctx.converge(...)` + `turn.decide(...)` unified `Decision` loop (`ok`, `rework`, `retry`, `wait`, `waive`, `escalate`, `abort`) with `CircuitBreakerPolicy`, `SupervisionPolicy`, and declarative `rework_conflict_policy`.
  - Immutable **Triad** handoffs (`Snapshot.data`, whitelisted `ArtifactHandle` in `.sdk/blobs/`, bare-Git `GitCommitRef` in `.sdk/git/repo.git` with 3-way merge & dirty-workspace gating).
- **Deterministic Step Execution Guarantees**:
  - `ctx.exec(cmd, timeout=...)` for supervised subprocess execution inside confined workspaces with credential env stripping, hard timeout, and OS process-tree reaping.
  - `@step(timeout_seconds=..., isolate_process=True)` for optional child-process step isolation with hard timeout and process-tree reaping.
- **Zero-Token Dry Run & Visualization**: `testrun_workflow(...)` and `dispatcher-agents testrun` detect `dead_agent`, `empty_rework_targets`, `lost_session_continuity`, and `broken_handoff`, exporting Mermaid and interactive HTML graphs.
- **Agent Control Plane (`AgentApp` / `open_agents`)**:
  - Default-deny `can_invoke` / `can_send` ACLs, dynamic permission revocation, `goal` validator completion loops, `.AgentAppinfo` atomic workspace mutexes, `workspace_roots` preflight, OS subreaper containment, indeterminate side-effect quarantine (`IntentMachine`), and swappable `ModelClient` (`StdlibSSEClient` by default).
- **Zero Runtime Lock-In**: Embedded `BashHarnessAdapter` and decoupled outer adapters (`CallableAgentAdapter`, `HeadlessCLIAdapter`, `OpenCodeAdapter`, `OpenSandboxBackend`) live behind `dispatcher_sdk.adapters` and symmetric `AgentRuntimeAdapter` / `HostExecutionPort` protocols.

> **Breaking changes in `0.9.0.dev0`**: Legacy `Dispatcher`, `Orchestrator`, `execution_kernel`, and `orchestrator` packages were retired directly in favor of `WorkflowEngine`, `AgentApp` / `open_agents`, `@step(..., isolate_process=True, timeout_seconds=...)`, and `ctx.exec(...)`.

## Quick Start

Run workflows and agent apps cleanly in Python — including flat `await` + `if snap.fault:` (`if not snap.ok:`) inline fault handling without nested `try/except`:

```python
@workflow
async def build_and_verify(ctx, spec: dict):
    build_faults = ctx.counter("build_faults", reset_on_reopen=True)
    for turn in ctx.converge("dev", inline_faults=True):
        code = await coder["main"](spec)
        if code.fault:  # or `if not code.ok:` (batch: `batch = await ctx.all([...]); if not batch.ok:`)
            build_faults += 1
            if build_faults > 3:
                await turn.park("build fault budget exhausted", fault=code.fault)
            await turn.dispatch_fault(code.fault)

        verdict = await turn.review(reviewer, code)
        if verdict.fault:
            await turn.dispatch_fault(verdict.fault)
        if verdict.ok and await turn.apply(verdict):
            return code.data
        await turn.apply(verdict)
```

- See [examples/quickstart_workflow.py](examples/quickstart_workflow.py)
- See [examples/quickstart_agents.py](examples/quickstart_agents.py)
- API Reference: [docs/PUBLIC_API.md](docs/PUBLIC_API.md)
- Agent Control Plane: [docs/AGENT_CONTROL.md](docs/AGENT_CONTROL.md)

## CLI (`dispatcher-agents`)

```bash
dispatcher-agents preflight agents.yaml --state-dir .dispatcher-state
dispatcher-agents testrun my_wf.py:pipeline --mermaid graph.mmd --html graph.html
dispatcher-agents inspect --state-dir .dispatcher-state
dispatcher-agents resolve --state-dir .dispatcher-state --intent-key <key> --resolution succeeded
```
