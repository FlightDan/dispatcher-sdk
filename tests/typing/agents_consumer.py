"""Static public Agent API consumer. Check with mypy; do not execute."""
from typing import Any
from typing_extensions import assert_type

from collections.abc import Collection

from dispatcher_sdk import Dispatcher, DispatcherError
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.agents import (
    SUPPORTED_ACTIONS,
    SUPPORTED_METRICS,
    AgentApp,
    AgentConfigurationError,
    AgentExecutionError,
    AgentHandle,
    AgentRun,
    AgentSpec,
    ApplicationSpec,
    DiagnosticItem,
    Invocation,
    MountedAgents,
    OpenCodeAdapter,
    PreflightError,
    run_preflight,
    upgrade_agent_store,
    inspect_agent_state_dir,
    upgrade_agent_state_dir,
)
from dispatcher_sdk.agents.runtime import RuntimeContext
from dispatcher_sdk.agents.host import AgentClient


def consume(app: AgentApp, context: RuntimeContext) -> None:
    # assert_type detects Any rather than accepting it via assignment coercion.
    assert_type(app.agent('worker'), AgentHandle)
    assert_type(app.worker, AgentHandle)
    assert_type(app.agent('worker')('task', request_id='one'), Invocation)
    assert_type(app.worker('task', request_id='two'), Invocation)
    assert_type(app.invocation('invocation-id'), Invocation)
    invocation = app.worker('task')
    assert_type(invocation.invocation_id, str)
    assert_type(invocation.run, AgentRun)
    assert_type(invocation.run.run_id, str)
    assert_type(invocation.run.invocations, tuple[Invocation, ...])
    for child in invocation.run.invocations:
        assert_type(child, Invocation)
    assert_type(app.permissions_status('worker'), dict[str, object])
    assert_type(app.revoke_permissions('worker', request_id='revoke'), dict[str, object])
    assert_type(app.restore_permissions('worker', request_id='restore'), dict[str, object])
    context.abort_native_prelaunch('operation-id')

    # Regressions to Any make these ignores unused with --warn-unused-ignores.
    app.agent('worker').missing_method()  # type: ignore[attr-defined]
    app.worker('task').missing_property  # type: ignore[attr-defined]
    invocation.run.invocations[0].missing_property  # type: ignore[attr-defined]


def consume_context_manager(app: AgentApp) -> None:
    with app as opened:
        assert_type(opened, AgentApp)
        assert_type(opened.worker, AgentHandle)
        assert_type(opened.worker('task'), Invocation)


def consume_permission_client(client: AgentClient) -> None:
    assert_type(client.permissions_status('worker'), dict[str, object])
    assert_type(client.revoke_permissions('worker', request_id='revoke'), dict[str, object])
    assert_type(client.restore_permissions('worker', request_id='restore'), dict[str, object])


def consume_090_agents_and_supervision(
    spec: ApplicationSpec,
    orchestrator: Orchestrator,
    dispatcher: Dispatcher,
) -> None:
    metrics: Collection[str] = SUPPORTED_METRICS
    actions: Collection[str] = SUPPORTED_ACTIONS
    mounted_orch: MountedAgents = orchestrator.mount_agents(spec)
    mounted_disp: MountedAgents = dispatcher.mount_agents(spec)
    mounted_orch.update_config(spec)
    mounted_disp.start()
    handle: AgentHandle = mounted_disp.agent("worker")
    dispatcher.mount_agents()  # type: ignore[call-arg]
    orchestrator.mount_agents()  # type: ignore[call-arg]
    print(metrics, actions, handle)


def consume_dx_and_preflight(spec: ApplicationSpec) -> None:
    planner = AgentSpec("planner", can_invoke=["worker"], can_send=["worker"])
    assert_type(planner, AgentSpec)
    internal = spec.with_internal_calls()
    assert_type(internal, ApplicationSpec)

    app_simple = AgentApp(model="openai/gpt-4o", preflight=False)
    assert_type(app_simple, AgentApp)
    app_seq = AgentApp([planner, "worker"], model="openai/gpt-4o", allow_internal_calls=True, preflight=False)
    assert_type(app_seq, AgentApp)
    app_file = AgentApp.from_file("agents.yaml", allow_internal_calls=True, preflight=False)
    assert_type(app_file, AgentApp)
    app_yaml = AgentApp.from_yaml("agents.yaml", allow_internal_calls=True, preflight=False)
    assert_type(app_yaml, AgentApp)

    items = app_simple.preflight(raise_on_error=False)
    assert_type(items, list[DiagnosticItem])
    standalone_items = run_preflight(spec, state_dir="./.dispatcher-state")
    assert_type(standalone_items, list[DiagnosticItem])
    if standalone_items:
        assert_type(standalone_items[0].code, str)
        assert_type(standalone_items[0].format(), str)

    preflight_exc = PreflightError(standalone_items)
    preflight_err: AgentConfigurationError = preflight_exc
    assert_type(preflight_exc.diagnostics, tuple[DiagnosticItem, ...])
    assert_type(preflight_exc.errors, tuple[DiagnosticItem, ...])

    inv = app_simple.invoke("summarize this")
    assert_type(inv, Invocation)
    default_result = app_simple.run_once("summarize this")
    result = app_simple.run_once("summarize this", timeout=15.0, request_id="req-1")
    assert_type(app_simple.run("run-1"), AgentRun)

    adapter = OpenCodeAdapter()
    assert_type(adapter, OpenCodeAdapter)
    upgraded = upgrade_agent_store("./.dispatcher-state", from_version=1)
    assert_type(upgraded, dict[str, int])
    upgraded_detached = upgrade_agent_store("./backup/control.sqlite3", from_version=1, allow_detached_file=True)
    assert_type(upgraded_detached, dict[str, int])
    state_report = inspect_agent_state_dir("./.dispatcher-state")
    assert_type(state_report, dict[str, Any])
    state_upgraded = upgrade_agent_state_dir("./.dispatcher-state")
    assert_type(state_upgraded, dict[str, Any])

    try:
        raise AgentExecutionError({"invocation_id": "inv-1", "state": "failed"})
    except AgentExecutionError as exc:
        assert_type(exc, AgentExecutionError)
        root_err: DispatcherError = exc
        print(root_err)

    app_simple.run_once(bad_kw=1)  # type: ignore[call-arg]
    print(default_result, result, preflight_err)
