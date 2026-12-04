# Dispatcher SDK

[English](README.md) | [简体中文](README.zh-CN.md) | [Wiki](wiki/Home.md) | [Docs for Coding Agents](DocsforAgents/README.md) | [API Documentation](docs/SDK.md)

Dispatcher SDK is an embedded Python orchestration and durable execution engine for multi-agent coding and automation systems. It provides coordinated multi-agent scheduling, cross-platform process-level task isolation, end-to-end resource quota enforcement, and SQLite-backed state persistence.

The core runtime depends only on the Python standard library and SQLite. It requires no external message broker, database server, or standalone orchestration cluster, and embeds directly into developer toolchains, CLI clients, desktop applications, and backend services.

## Key Capabilities

- **Embedded Zero-Infrastructure Architecture**: Packages task queueing, WAL state storage, a durable notification inbox, and session management in a single Python library without requiring Redis, PostgreSQL, or an external workflow server.
- **Multi-Pattern Agent Orchestration**: Define multi-role topologies through Python APIs or YAML, with declarative output and versioned artifact dependencies (DAG), controlled runtime delegation, and explicit rework routing.
- **Access Control and Workspace Isolation**: Enforces default-deny inter-agent access control lists (ACLs), path-validated file tool boundaries, and ownership locks across private, persistent, and shared workspaces to prevent concurrent write conflicts.
- **End-to-End Quotas and Process Cleanup**: Tracks request-chain deadlines, agent call counts, model inference turns, concurrency limits, and memory reservations; cleans up supervised descendant process trees on timeout or cancellation via platform-native mechanisms (Linux `subreaper` and Windows `Job Object`).
- **Deterministic Crash Recovery**: Persists execution states, session context, and external side-effect receipts in SQLite. Applications can resume queued work idempotently by stable `request_id` after restart, while leaving uncertain external operations explicitly parked in `recovery_required` for host verification.

## Architectural Positioning

| Dimension | Conventional Agent Frameworks | Distributed Workflow Engines | Dispatcher SDK |
| --- | --- | --- | --- |
| Infrastructure and Dependencies | In-process execution with heavy third-party dependency trees | Requires deploying external scheduler servers and database clusters | **Embedded Python stdlib + SQLite** with zero core third-party dependencies |
| Coding Environment Controls | Focused on prompts and state graphs; lacks descendant process cleanup and workspace locks | Built for general microservices; no native agent sessions, ACLs, or workspace ownership | **Built-in workspace locks, file-tool boundaries, and OS-level process-tree cleanup** |
| Resource and Budget Governance | Custom application counters; deadlines and quotas rarely propagate across nested calls | Step timeouts without model-turn accounting or multi-agent quota inheritance | **Inherited chain deadlines, agent call limits, model turns, and memory reservations** |
| Hybrid Task Composition | Deterministic tools typically run as unisolated inline Python functions | Strong deterministic steps without native multi-agent coordination primitives | **Single-engine mounting for both declarative multi-agent graphs and deterministic Python tasks** |

## Installation

Requires Python 3.10 or later. Official releases are published as wheels on [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases) (PyPI publishing is not configured).

```sh
# Install the zero-dependency core execution and orchestration engine from GitHub Releases
python3 -m pip install https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl

# Install optional YAML configuration support for declarative agents
python3 -m pip install "dispatcher-sdk[agents] @ https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl"

# Or install from a local source checkout
python3 -m pip install -e ".[agents]"
```

Running real model workloads with the default coding runtime requires an `opencode` executable on `PATH` and provider credentials in the host environment (such as `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`). For remote sandbox execution, install the optional adapter with `python3 -m pip install "dispatcher-sdk[opensandbox] @ https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl"`.

## Quick Start

### 1. Declare and Invoke a Coding Agent

Define a `coder` role scoped to explicit source directories using `ApplicationSpec` and `AgentSpec`, then run it through a local managed `AgentApp` host:

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "coder": AgentSpec(
            "coder",
            files={"read": ["src", "tests"], "write": ["src"]},
            tools={"shell": False},
        )
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.coder("Analyze the code structure under src and propose optimizations.")
    print(task.wait(timeout=120))
```

The equivalent configuration can also be stored in `agents.yaml`:

```yaml
schema_version: 1
defaults:
  runtime:
    model: openai/gpt-4o
agents:
  coder:
    files:
      read: ["src", "tests"]
      write: ["src"]
    tools:
      shell: false
```

Load the YAML configuration and invoke it synchronously from Python via `AgentApp.from_file`:

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp

with AgentApp.from_file("agents.yaml", state_dir="./agent-state") as app:
    print(app.run_once("coder", "Analyze the code structure under src and propose optimizations.", timeout=120))
```

Or run side-effect-free preflight diagnostics and one-shot execution through the built-in CLI:

```sh
dispatcher-agents doctor -f agents.yaml
dispatcher-agents run -f agents.yaml -a coder "Analyze the code structure under src and propose optimizations."
```

### 2. Multi-Agent Coordination and Handoffs

Dispatcher SDK supports both **declarative data-flow handoffs** and **runtime delegated calls**.

**(1) Declarative Data-Flow Handoffs (DAG)**

Downstream agents reference upstream outputs (`output`) or published artifacts (`artifacts.<name>`) through `inputs`. The engine resolves the dependency graph and dispatches downstream nodes only after upstream producers succeed and all required artifacts are committed:

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "planner": AgentSpec("planner"),
        "coder": AgentSpec(
            "coder",
            inputs={"plan": {"ref": "planner.output"}},
            files={"read": ["src", "tests"], "write": ["src"]},
            output={"declared": {"patch": {}}, "required": ["patch"]},
        ),
        "reviewer": AgentSpec(
            "reviewer",
            inputs={
                "plan": {"ref": "planner.output"},
                "patch": {"ref": "coder.artifacts.patch"},
            },
        ),
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    root = app.planner("Design idempotency checks for the order settlement module.")
    root.run.wait(timeout=300)
    for invocation in root.run.invocations:
        snap = invocation.snapshot
        print(snap["agent"], snap["state"])
```

**(2) Dynamic Delegated Calls (ACL-Authorized)**

Inter-agent calls are denied by default. Grant explicit caller permissions with `can_invoke` (call-and-wait) or `can_send` (asynchronous dispatch under the shared Run budget) so a coordinator agent can delegate work dynamically at runtime:

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "lead": AgentSpec("lead", can_invoke=["coder", "reviewer"]),
        "coder": AgentSpec("coder", files={"read": ["src"], "write": ["src"]}),
        "reviewer": AgentSpec("reviewer"),
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.lead("Diagnose and fix the login timeout retry defect, then have reviewer verify the change.")
    print(task.wait(timeout=300))
```

### 3. Resource Governance and Deterministic Task Execution

**(1) Concurrency, Memory Reservations, and Execution Budgets**

Applications can configure global active concurrency, memory reservation admission pools, and request-chain budgets (wall-clock deadline, agent calls, and model turns), with per-role overrides that tighten local allowances. Waiting parents yield their active execution slot while retaining their memory reservation, and the scheduler detects capacity or wait cycles:

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "coder": AgentSpec(
            "coder",
            concurrency={"agent": 2},
            workspace={"mode": "private"},
            budget={"seconds": 300, "model_turns": 20},
        )
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
        "concurrency": {"application": 4},
        "resources": {
            "memory": {
                "capacity_bytes": 2 * 1024**3,
                "reservation_bytes": 512 * 1024**2,
            }
        },
        "budget": {
            "seconds": 600,
            "agent_calls": 16,
            "model_turns": 40,
        },
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.coder("Refactor the log serializer and verify backwards compatibility.")
    result = task.wait(timeout=300)
    usage = task.run.usage
    print("result:", result)
    print("agent_calls:", usage["agent_calls"]["spent"], "/", usage["agent_calls"]["allowance"])
    print("model_turns:", usage["model_turns"]["spent"], "/", usage["model_turns"]["allowance"])
```

**(2) Process-Isolated Python Tasks and Restart Recovery**

For deterministic Python functions or scripts, use `Dispatcher` directly (or call `app.mount_agents(...)` to run declarative multi-agent graphs on the same `Dispatcher` engine). Tasks run in isolated worker processes by default, terminate cleanly on timeout, and retain durable results across restarts under their stable `request_id`:

```python
from pathlib import Path
import tempfile
import time

from dispatcher_sdk import Dispatcher, sdk_handler


@sdk_handler(revision="check-v1")
def run_check(payload, context):
    if payload.get("slow"):
        time.sleep(5)
    return {"files_checked": len(payload["files"])}


def main():
    with tempfile.TemporaryDirectory() as directory:
        db = Path(directory) / "tasks.sqlite3"
        with Dispatcher(db, {"check": run_check}) as app:
            stuck = app.submit("check", {"files": ["a.py"], "slow": True}, request_id="chk-1", timeout_seconds=0.5)
            stuck.wait(timeout=10)
            print("stuck:", stuck.state)

            ok = app.submit("check", {"files": ["a.py", "b.py"]}, request_id="chk-2", timeout_seconds=5)
            print("ok:", ok.wait(timeout=10)["value"])

        with Dispatcher(db, {"check": run_check}) as reopened:
            recovered = reopened.task("chk-2")
            print("reopened:", recovered.state, recovered.wait(timeout=5)["value"])


if __name__ == "__main__":
    main()
```

```text
stuck: timed_out
ok: {'files_checked': 2}
reopened: succeeded {'files_checked': 2}
```

## Architecture Overview

Dispatcher SDK is structured into three public layers that applications can adopt incrementally:

| Layer | Core Entry Points | Responsibilities |
| --- | --- | --- |
| **Agent Control Layer** | `AgentApp`, `ApplicationSpec`, `AgentServer`, `dispatcher-agents` | Role specifications, DAG and dynamic handoff scheduling, persistent sessions, ACLs, workspace locks, goal validation, and budget governance |
| **Managed Application & Hybrid Layer** | `Dispatcher`, `Task`, `@sdk_handler`, `mount_agents` | Single-file managed execution, idempotent task submission, durable notification inbox, and shared-engine mounting of deterministic tasks with multi-agent graphs |
| **Orchestration & Execution Kernel** | `Orchestrator`, `Kernel`, `ScriptSpec`, `SandboxBackend` | Explicit Run state-machine operations, process isolation, two-phase external effect recovery (`effects.execute_once`), tiered WAL durability, and remote sandbox adapters |

## Operational and Security Boundaries

- **Process Isolation vs. Security Sandboxes**: Default process isolation manages the lifecycle of trusted code (timeouts, cancellation, and descendant process cleanup). It does not provide a filesystem, network, or OS permission sandbox for untrusted code. Run untrusted generated code behind host review or a remote [Sandbox Backend](docs/SANDBOX_RUNTIME.md) such as the optional [OpenSandbox Adapter](docs/SANDBOX_ADAPTERS.md).
- **Scope of File-Tool Grants**: `files.read` and `files.write` enforce handle-relative path validation on SDK file tools (rejecting wildcards, path traversal, and symlink substitution). Explicitly granting `tools.shell` or local MCP servers executes native host commands outside SDK file-tool path bounds.
- **Unresolved External Side Effects**: The SDK cannot undo disk writes or remote API calls that already occurred. When an interruption leaves an external effect uncertain, execution remains in `recovery_required` or quarantine until the host reconciles external evidence (see [Recovery, Retries, and External Effects](docs/SDK_RECOVERY.md)).
- **Storage Compatibility and Explicit Upgrades**: Keep the host process alive while background work executes. Before opening existing state directories or SQLite databases with a newer release, review [Storage and Upgrades](docs/STORAGE_AND_UPGRADES.md) and [Public API and Compatibility](docs/PUBLIC_API.md) and run explicit schema upgrades.

## Documentation

- **Agent Control**: [Agent Control Reference](docs/AGENT_CONTROL.md) | [Wiki: Agent Control](wiki/Agent-Control.md)
- **Managed Tasks and Notifications**: [Managed Application API](docs/MANAGED_APPLICATION.md) | [Atomic Task Submission](docs/TASK_SUBMISSION.md) | [Durable Notification Inbox](docs/NOTIFICATION_INBOX.md)
- **Observability and Supervision**: [Execution Observability Guide](docs/EXECUTION_OBSERVABILITY.md) | [Cancellation and Cleanup Evidence](docs/CANCELLATION_EVIDENCE.md)
- **Orchestration, Recovery, and Sandboxes**: [SDK Operations](docs/SDK.md) | [Recovery and External Effects](docs/SDK_RECOVERY.md) | [Sandbox Runtime](docs/SANDBOX_RUNTIME.md) | [Windows Runtime](docs/WINDOWS_RUNTIME.md)
- **Storage Operations and Agent Guides**: [Storage and Upgrades](docs/STORAGE_AND_UPGRADES.md) | [Storage Retention](docs/STORAGE_RETENTION.md) | [Docs for Coding Agents](DocsforAgents/README.md)

See [CONTRIBUTING.md](CONTRIBUTING.md) for development and testing workflows, [SECURITY.md](SECURITY.md) for vulnerability reporting, and [PROVENANCE.md](PROVENANCE.md) for source provenance.

## License

Dispatcher SDK is open source under the [Apache License, Version 2.0](LICENSE). See [LICENSE](LICENSE) for full terms and [NOTICE](NOTICE) for copyright and attribution notices.
