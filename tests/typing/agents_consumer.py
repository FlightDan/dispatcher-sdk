"""Static public Agent API consumer. Check with mypy; do not execute."""
from typing_extensions import assert_type

from collections.abc import Collection

from dispatcher_sdk import Dispatcher
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.agents import (
    SUPPORTED_ACTIONS,
    SUPPORTED_METRICS,
    AgentApp,
    AgentHandle,
    AgentRun,
    ApplicationSpec,
    Invocation,
    MountedAgents,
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
