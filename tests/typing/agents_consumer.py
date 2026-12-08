from __future__ import annotations

from pathlib import Path
from typing import Any

from dispatcher_sdk import (
    AgentApp,
    AgentRun,
    ApplicationSpec,
    BashHarnessAdapter,
    CallableAgentAdapter,
    DatabaseManager,
    HeadlessCLIAdapter,
    HostExecutionPort,
    Invocation,
    ModelClient,
    OpenSandboxBackend,
    RuntimeRequest,
    RuntimeResult,
    StdlibSSEClient,
    open_agents,
    preflight_agents,
)
from dispatcher_sdk.adapters import OpenCodeAdapter


def _handler(req: RuntimeRequest, port: HostExecutionPort) -> dict[str, Any]:
    _meter: str = port.resource_meter()
    _proxy_ep: str | None = port.proxy_endpoint
    if False:
        _opened: str = port.open_llm_proxy("http://127.0.0.1:8000", api_key="k")
        _ = _opened
    return {"echo": req.input, "meter": _meter, "proxy": _proxy_ep}


def check_agents_typing(state_dir: Path) -> None:
    spec: ApplicationSpec = ApplicationSpec.from_mapping(
        {"schema_version": 1, "agents": {"dev": {"runtime": {"name": "bash"}}}}
    )
    _diags = preflight_agents(spec, state_dir=state_dir)
    client: ModelClient = StdlibSSEClient(base_url="http://127.0.0.1:9999")
    bash_adp = BashHarnessAdapter(model_client=client)
    call_adp = CallableAgentAdapter(_handler)
    cli_adp = HeadlessCLIAdapter(executable="echo")
    oc_adp = OpenCodeAdapter()
    sb_backend = OpenSandboxBackend(domain="127.0.0.1:8080")
    _res_type = RuntimeResult(output={})
    _ = (sb_backend, oc_adp, bash_adp, call_adp, cli_adp)
    _db = DatabaseManager(state_dir, enable_dbos=False)
    _db.close()

    app: AgentApp = AgentApp(
        spec,
        state_dir=state_dir,
        adapters={"bash": bash_adp, "callable": call_adp, "cli": cli_adp, "opencode": oc_adp},
    )
    app2: AgentApp = open_agents(
        state_dir=state_dir,
        adapters={"callable": call_adp},
        solo={"runtime": {"name": "callable"}},
    )
    inv: Invocation = app.invoke("dev", {"prompt": "hi"})
    run: AgentRun = inv.wait()
    _term1: dict[str, Any] = app.terminate(invocation_id=inv.invocation_id, wait=False)
    _term2: dict[str, Any] = inv.terminate(wait=False)
    _term3: dict[str, Any] = inv.run.terminate(wait=False)
    _ = (app2, run, _term1, _term2, _term3)
    app.close()
