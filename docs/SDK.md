# Dispatcher SDK

`dispatcher-sdk` is an independently installable Python distribution. Its core
uses only the standard library; an OpenSandbox adapter is optional. The namespace
is `dispatcher_sdk`. It does not import `agent_dispatcher`, run Git, or invoke a
model. Applications supply handlers and routing policy.

| Package | Responsibility |
| --- | --- |
| `dispatcher_sdk.execution_kernel` | Durable execution, leases, fences, timeout, cancellation, retry, effects and result delivery |
| `dispatcher_sdk.orchestrator` | Explicit Run/task operations, dependencies, attempts, waits, events, command receipts and transactional delivery |

The SDK Orchestrator owns `sdk_*` tables; Kernel owns `kernel_*`.
Use public APIs across these boundaries. The application chooses each business
step: creating a Run starts no task, and observing a successful result does not
dispatch a successor or finish a Run.

For lease-aware host loops, retry budgets, repository effects, and evidence
ownership, see [recovery and integration requirements](SDK_RECOVERY.md).
[Public API and compatibility](PUBLIC_API.md) covers import paths, versions,
and platform constraints.

The [durable integration engineering principles](INTEGRATION_PRINCIPLES.md)
collect application-level rules for version identity, supervised service
lifetime, evidence closure, candidate freezing and safe discovery. They explain
how to make and report integration decisions without turning domain policy into
an SDK state.

For LLM-backed handlers, the [guide to output contracts, validation and bounded rework](SDK_OUTPUT_CONTRACTS.md)
covers exact prompt enums, application-owned runtime validation, actionable
diagnostics and explicit repair routing. Execution success, valid output
structure and business acceptance are separate checks.
Agent-to-agent handoff states must use exact contract enums in structured fields.
Natural-language paragraphs may explain a state, but must not supply the state
or drive routing; missing or invalid states must fail application validation.

## Install

From this repository checkout:

```sh
python3 -m pip install .
```

Build a wheel with `python3 -m pip wheel . --no-deps --wheel-dir dist`.
Python 3.10+ is required. The core has zero third-party runtime dependencies.
Install the optional adapter with `python3 -m pip install ".[opensandbox]"`; this
adds the pinned OpenSandbox SDK and requires a separately deployed service.

## Version 0.7 integration guides

- [Development-tree integration and diagnosis](SDK_DEVELOPMENT_INTEGRATION.md): version boundaries, bounded Run inspection, recovery choices and split-store handoff.
- [Execution activity and supervision](EXECUTION_OBSERVABILITY.md): task observations, inherited budgets, bounded child calls and optional stall handling in the current development tree. [Acceptance evidence](EXECUTION_OBSERVABILITY_ACCEPTANCE.md) tracks completed checks and remaining requirements.
- [0.7.0.dev1 improvement plan](DEV_0_7_0_DEV1_IMPROVEMENT_PLAN.md): managed Run lifecycle and authorization design, partial implementation and remaining acceptance criteria. The complete multi-task pause/revise/resume interface remains unfinished.
- [Diagnostics and projections](SDK_DIAGNOSTICS_AND_PROJECTIONS.md): deployment identity, durable event consumption, work availability and cancellation reports.
- [Cancellation evidence](CANCELLATION_EVIDENCE.md): optional journal configuration, cleanup evidence, backup and compatibility.
- [Task submission](TASK_SUBMISSION.md): `submit_task()` atomically records task, watch and dispatch intent; `Runtime.command()` binds one handler.
- [Managed application API](MANAGED_APPLICATION.md): unified lifecycle, task submission and durable result consumption.
- [Agent control](AGENT_CONTROL.md): experimental declarative `AgentApp`, `ApplicationSpec`, tasks, services, dependencies, groups, rework, goal validation, hybrid mounting and supervision.
- [Storage and upgrades](STORAGE_AND_UPGRADES.md): explicit copy upgrades to Orchestrator schema 7 (with in-place schema 6 legacy non-chunked read/write compatibility) and Kernel schema 20, FULL/NORMAL/TIERED profiles, preflight, backup, paged reads and `continue_run()`.
- [Local restore activation](LOCAL_RECOVERY.md): authenticated stopped-source handoff and recovery boundaries.
- [SQLite operations](SQLITE_OPERATIONS.md): backlog diagnostics and multiprocess capacity measurements.
- [Run storage validation](RUN_STORAGE_VALIDATION.md): incremental historical storage measurements; full snapshot calls still scale with segment size.
- [Notification inbox](NOTIFICATION_INBOX.md): source-scoped deduplication, fenced leases and application SQL in the consume transaction.
- [Sandbox runtime](SANDBOX_RUNTIME.md) and [adapter contract](SANDBOX_ADAPTERS.md): persisted remote lifecycle, collection and uncertain disposal recovery.
- [Windows runtime](WINDOWS_RUNTIME.md): native Job Object execution verified on Windows 11 x64 (build 10.0.26100.9168), Python 3.12.10; includes process/script lifecycle, storage, packaging and installed examples.

Version 0.7 does not automatically migrate old Orchestrator databases. Preserve
a backup and follow [storage and upgrades](STORAGE_AND_UPGRADES.md) for either an
explicit copy upgrade or a clean-store handoff. Do not open a legacy store as a
current writer.
Execution command/result contracts remain V2. Current storage uses Kernel schema 20,
Orchestrator schema 7 (with in-place schema 6 compatibility) and inbox schema 1. Schema versions are independent of the
package version; ordinary opening never upgrades older stores.

## Command-driven example

This complete example runs a local Python handler and stores Kernel and
Orchestrator state in separate database files. Thread isolation is sufficient
for this short, trusted handler; it cannot forcibly stop a blocked external call.

```python
from tempfile import TemporaryDirectory
from pathlib import Path
from dispatcher_sdk.execution_kernel import ExecutionCommandV2, Kernel, RetryPolicy
from dispatcher_sdk.orchestrator import Orchestrator

def echo(payload, context):
    return {"message": payload["message"]}

def command(runtime, execution_id):
    return ExecutionCommandV2(
        execution_id=execution_id, idempotency_key=execution_id,
        registry_revision=runtime.registry_revision, correlation_id="example",
        causation_id=None, handler_id="echo", handler_contract_version=1,
        retry_policy=RetryPolicy(max_attempts=1), timeout_seconds=5,
        payload={"message": "hello"},
    )

with TemporaryDirectory() as directory:
    root = Path(directory)
    with Kernel.open_sqlite(root / "kernel.db", {"echo": echo},
                            isolation_mode="thread") as runtime:
        sdk = Orchestrator(root / "runs.db", runtime.kernel, runtime=runtime)
        sdk.create_run("example", command_id="create")
        sdk.apply_operations(
            "example", command_id="add-and-dispatch", expected_revision=0,
            operations=[
                {"kind": "add_task", "task_id": "hello",
                 "command": command(runtime, "hello-1").to_dict()},
                {"kind": "dispatch", "task_id": "hello"},
            ],
        )
        sdk.flush()          # Deliver accepted commands to Kernel.
        runtime.run_once()   # Host explicitly executes queued work.
        sdk.sync()           # Observe Kernel facts; make no routing decision.
        state = sdk.get_run("example")
        assert state["state"] == "running"
        assert state["tasks"]["hello"]["attempts"][-1]["state"] == "succeeded"
        sdk.apply_operations(
            "example", command_id="finish", expected_revision=state["revision"],
            operations=[{"kind": "finish", "state": "succeeded"}],
        )
```

Other explicit operations include `new_attempt`, `set_dependencies`, `cancel`,
`wait`, `release_wait`, and `signal`. Dispatch requires settled predecessors;
the application decides whether their outcomes permit progress. A new attempt
requires a settled previous attempt and a new execution/idempotency identity.
Finishing requires settled tasks and released waits. A host schedules `flush`,
execution workers and `sync`; constructing an Orchestrator does not start a background scheduler.
Use `OrchestratorHost` for an SDK-managed background execution loop.

### Typed operations and observations

`Operations` provides named constructors for every operation. Their detached
dictionaries can be mixed with existing handwritten operations and stored or
replayed using the same JSON protocol:

```python
from dispatcher_sdk.orchestrator import Operation, Operations, RunSnapshot

operations: list[Operation] = [
    Operations.add_task("hello", command(runtime, "hello-1")),
    Operations.dispatch("hello"),
]
state: RunSnapshot = sdk.apply_operations(
    "example", command_id="add-and-dispatch", expected_revision=0,
    operations=operations,
)
```

Constructors validate identifiers, strict JSON and execution commands. Checks
that need Run state, such as dependency cycles and legal transitions, still occur
atomically on submission. The `Operation` union, individual `*Operation` types,
`RunSnapshot`, `TaskSnapshot`, `AttemptSnapshot`, `RunEvent` and `Observation`
support IDE completion and static checking. `get_run`, `observe`, `read_events`
and command receipts have annotated return types and retain their dictionary
shapes.
Application payloads remain application-defined. Keep the original constructed
request for exact replay; changing its fields still requires a new command ID.

For polling applications, `with OrchestratorHost(sdk): ...` needs no dummy
callback. Execution, flush, sync and watch collection continue; notification
delivery is disabled and queued notifications are preserved. Pass a callback
when the host should deliver and acknowledge notifications.

### Reopen a failed Run in place

`inspect_reopen()` is a read-only check of the terminal Run, historical attempt
settlement, SDK and Kernel delivery queues, active notification leases, and
continuation links. Treat its result as a diagnostic observation: the commit
path checks the same facts again.

```python
failed = sdk.get_run("example")
preflight = sdk.inspect_reopen("example", expected_revision=failed["revision"])
if not preflight["complete"]:
    raise RuntimeError(preflight["blockers"])

recovery = sdk.reopen_run(
    "example",
    command_id="repair-2026-09-08",
    expected_revision=failed["revision"],
    actor="operator@example.com",
    authorization_source="incident-123",
    reason="restart from the repaired contract stage",
    target_deployment={"registry_revision": sdk.runtime.registry_revision},
    decision={
        "start_stage": "contract_repair_plan",
        "reused_artifacts": ["diagnosis"],
        "invalidated_artifacts": ["repair-plan"],
    },
    operations=[],
)
```

The original `run_id`, history and command bindings remain intact. The Run is
assigned the next `generation` only after the persisted recovery decision is
committed. Pass `expected_generation` to `apply_operations`, `submit_task`,
`continue_run`, and `acknowledge_events` after that point; omitting it is
rejected. A `cancelled` Run additionally requires a separate authorization
object, and a Run with an existing continuation or a successful terminal state
cannot be reopened.

New `add_task` and `new_attempt` commands must use fresh execution and
idempotency identities. Their registry binding must match
`target_deployment.registry_revision`; when `handler_revisions` is supplied,
the command's handler binding is checked against that declaration. Old result,
notification, inbox, and execution-delivery views retain their source
generation so a late consumer cannot be mistaken for the reopened work.

Recovery records are idempotent by `(run_id, command_id)` and can be queried or
advanced after a caller crash:

```python
record = sdk.get_recovery(recovery["recovery_id"])
record = sdk.advance_recovery(recovery["recovery_id"])
```

The host advances prepared or committed records before flushing new execution
intents. `committed` is a durable point between the Run transaction and local
activation; a later `advance_recovery()` safely completes it. With separate
Orchestrator and Kernel databases, this is a recoverable SDK boundary rather
than one transaction across both databases. Use
`Orchestrator.upgrade_schema(path)` once to prepare an existing declared
Orchestrator schema 2 database, then use the explicit `upgrade_storage` copy
operation to produce a current-schema destination. The preparation preserves Run
history and is idempotent; it does not make the schema 2 source directly readable
by the current Orchestrator.

## Decisions, receipts and recovery

Use `observe(run_id, subscription=...)` to read a snapshot, subscription cursor
and event batch from a consistent SQLite read. Compute application decisions
outside the transaction, then submit operations, application state and cursor
through `apply_operations`. Keep replayable decision code free of external
side effects; execute those through handlers. Separate application databases
need their own durable inbox/outbox protocol.

`acknowledge_events` advances a subscription with revision and cursor checks,
without emitting an event or changing the Run revision. It follows the same
command identity and exact-replay rules as other SDK commands.

An audit consumer needs its own subscription and must commit its destination
before acknowledging. Duplicates must be distinguished from write failures,
and terminal Runs still need paginated draining. See the
[integration FAQ](SDK_INTEGRATION_FAQ.md) and [durable audit example](../examples/durable_audit.py).
The FAQ also explains why settled dependencies do not imply business approval
and shows an application-owned success check before dispatch.

An SDK `wait` records an open wait while the Run remains `running`. It does not
automatically block dispatch. Applications enforce their own wait scope and
explicitly `release_wait` when the condition is met. Open waits prevent finish.
Hosts can submit `signal` operations to trigger time-based application policy.

Commands use exact identity and content matching, including `expected_revision`
and cursor arguments. Replay the original command unchanged to recover its
original committed response. Reusing its ID with changed content raises
`CommandConflict`. `get_command_receipt` retrieves that historical response;
use `get_run` for current state. On `RevisionConflict`, obtain fresh state and
events, recompute the decision and use a new command identity. Revision checks
prevent stale callbacks from advancing their cursor or partially applying
operations.

Execution retry and application retry are different. A Kernel `RetryPolicy`
governs execution attempts for a command; it does not interpret application
output errors or supply corrective feedback. A handler returning a business
rejection can still have execution state `succeeded`. Application rework requires
an application-owned budget and explicit `new_attempt` followed by `dispatch`,
with new execution/idempotency identities, a settled previous attempt and a
still-running Run. A finished Run cannot accept rework operations. See the
[output validation and repair flow](SDK_OUTPUT_CONTRACTS.md) for prompt contracts,
diagnostics and the separate business acceptance check after format repair.

An uncertain external effect must follow the Kernel's fenced effect-recovery
protocol. `resolve_effect` forwards an explicit decision with an expected revision and
recovery identity. Retrying a task cannot prove whether an external effect
already happened. Use durable idempotency keys supported by the external system
and reconcile uncertain effects. There is no exactly-once guarantee for
arbitrary external side effects.

`max_attempts` includes the first claim. Ordinary lease expiry and retryable
execution failures share this mechanical limit; `redelivery_count` is not a
separate budget. With `max_attempts=1`, an ordinary first lease expiry becomes
`dead` with `lease_retry_exhausted`. Unfinished recorded effects instead park in
`recovery_required` before exhaustion is checked. Configure finite retries on
the original command only after making its effects safe to recover; do not
rewrite accepted commands or manufacture business attempts to bypass the limit.

An empty `run_once()` result is not a workflow-stall signal. Inspect the actual
lease expiration, `next_attempt_at`, registry/worker availability and delivery
health. `sync()` observes facts but does not reap execution leases, decide a
Run-level wait, or finish a Run; its return count is not a count of changes.
The host can call `runtime.reap()` before synchronizing and deciding. In the
runtime, configured lease duration is a floor: command timeout and startup
safety may extend it. Use the persisted snapshot's expiration for recovery.

Command delivery is also durable. `flush(limit=100)` returns the number of
messages newly delivered; it records individual delivery errors and continues
with other messages. A zero return does not prove the queue is empty. Inspect
`delivery_messages(execution_ids=None, pending_only=True, limit=100)` for the
command identity, attempts and last error. Failed messages remain eligible for
later flushes, with least-attempted messages selected first. A host chooses
when to retry; delivery failures emit `delivery.failed` events without choosing
an application retry or terminating a Run.

An explicit cancellation can settle an accepted dispatch that has not reached
Kernel yet. It uses the original execution command to establish its identity
and then requests cancellation. A late delivery observes the same settled
execution and cannot restart it. Cancellation of active external work still
follows the Kernel's process-cleanup and effect-recovery rules. Applications
must verify their particular command's delivery status before acknowledging
an upstream delivery.

Result delivery is at least once and independent of business routing. The host
can call `pump_results`, claim SDK result records under leases/fences, and
acknowledge them. Inspect delivery status and explicitly repair dead letters;
consumers must deduplicate immutable result identities. One SDK state store
owns the bound Kernel's result queue; concurrent consumers share that store.
Do not connect independent SDK stores to the same Kernel result queue.

Two separate delivery hops are observable and repairable:

| Hop | Inspect | Retry |
| --- | --- | --- |
| Kernel to SDK | `kernel_result_outbox_status`, `load_kernel_result_outbox` | `retry_kernel_result_outbox` |
| SDK to application | `result_outbox_status`, `load_result_outbox` | `retry_result_outbox` |

Both retries require the message's expected revision. `inspect_execution`
reads registered Kernel authority without ingesting results, so administration
remains possible when ingestion needs repair. Execution results retain their original identities.

`canonical_json` serializes strict JSON for content comparison without treating
booleans, integers and floats as interchangeable application values. See the
[Kernel contract](../src/dispatcher_sdk/execution_kernel/README.md) for process
isolation, timeout, effect uncertainty and recovery details.

## Script conversation wakeups

Applications can submit scripts and use `OrchestratorHost` to receive durable
Python callbacks on terminal outcomes or `recovery_required`, without LLM
polling. See [the integration example and delivery contracts](SDK_SCRIPT_WAKEUPS.md).
