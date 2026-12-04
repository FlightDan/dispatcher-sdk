"""Type-check the primary application entry point."""
from pathlib import Path
from typing import Any

from dispatcher_sdk import (
    ApplicationStateTooLargeError,
    CommandReceiptExpired,
    DeploymentMismatchError,
    Dispatcher,
    DispatcherError,
    Durability,
    EventCursorExpired,
    HistoryExpired,
    MAX_APPLICATION_STATE_BYTES,
    MountedAgents,
    RecoveryRequiredError,
    RetentionPolicy,
    RunDisposed,
    Task,
    handler_isolation,
    sdk_handler,
)
from dispatcher_sdk.agents import AgentApp, ApplicationSpec


def consume(path: Path) -> None:
    def double(payload: Any, context: Any) -> Any:
        return payload * 2

    @sdk_handler(isolation="thread")
    def thread_double(payload: Any, context: Any) -> Any:
        return payload * 2

    @sdk_handler
    def bare_double(payload: Any, context: Any) -> Any:
        return payload * 2

    tier: Durability = "tiered"
    bad_tier: Durability = "invalid"  # type: ignore[assignment]
    policy: RetentionPolicy = RetentionPolicy.sliding_window()
    max_bytes: int = MAX_APPLICATION_STATE_BYTES
    iso: str = handler_isolation(thread_double, "process")

    with Dispatcher(
        path,
        {"double": double, "thread_double": thread_double, "bare_double": bare_double},
        durability=tier,
        retention_policy=policy,
        max_application_state_bytes=max_bytes,
    ) as app:
        task: Task = app.submit("double", 21, request_id="message")
        result: dict[str, Any] = task.wait(timeout=5)
        app.task("message")
        app.health()
        app.consume_results(lambda connection, notification: None)
        app.submit("double", 21)  # type: ignore[call-arg]
        task.wait(timeout="forever")  # type: ignore[arg-type]
        spec = ApplicationSpec({"worker": {}})
        mounted: MountedAgents = app.mount_agents(spec)
        mounted_app: AgentApp = mounted.app
        app.mount_agents()  # type: ignore[call-arg]
        try:
            task.wait()
        except RecoveryRequiredError as error:
            print(error.request_id, error.snapshot)
        except DeploymentMismatchError as mismatch:
            print(mismatch.report)
        except ApplicationStateTooLargeError as too_large:
            print(too_large, mounted_app)
        except CommandReceiptExpired as expired:
            base_err: DispatcherError = expired
            other_errs = (HistoryExpired, EventCursorExpired, RunDisposed)
            print(base_err, other_errs, bad_tier, iso)
        print(result)
