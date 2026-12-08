from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import os
import sys
from threading import Event
import time
from unittest.mock import Mock

import pytest
import sqlalchemy as sa

from dispatcher_sdk import AgentApp, AgentExecutionError, ApplicationSpec, HeadlessCLIAdapter, RuntimeRequest
from dispatcher_sdk.adapters import CallableAgentAdapter, OpenCodeAdapter
from dispatcher_sdk.agents import app as app_module, cli
from dispatcher_sdk.core.db import sdk_invocations
from dispatcher_sdk.agents.files import FileTools


def test_cancel_during_enqueue(tmp_path, monkeypatch):
    entered, release, ran = Event(), Event(), Event()
    spec = ApplicationSpec({"worker": {"runtime": {"name": "callable"}}})
    with AgentApp(spec, state_dir=tmp_path, adapters={"callable": CallableAgentAdapter(lambda *_: ran.set())}) as app:
        original = app._app_queue.enqueue

        def delayed(*args, **kwargs):
            entered.set()
            assert release.wait(10)
            return original(*args, **kwargs)

        monkeypatch.setattr(app._app_queue, "enqueue", delayed)
        with ThreadPoolExecutor() as pool:
            result = pool.submit(app.invoke, "worker", "work")
            try:
                assert entered.wait(10)
                iid = app.list_invocations()[0]["invocation_id"]
                app.cancel(iid)
                assert app.get_invocation(iid)["state"] == "queued"
            finally:
                release.set()
            with pytest.raises(AgentExecutionError) as exc:
                result.result(10).wait(5)
            assert exc.value.completion_state == "cancelled" and not ran.is_set()


def test_startup_settles_cancelled_unenqueued_invocation_and_delivers_trigger(tmp_path, monkeypatch):
    spec = ApplicationSpec({
        "source": {"runtime": {"name": "callable"}},
        "observer": {"runtime": {"name": "callable"}, "lifetime": "service",
                     "trigger": {"mode": "state", "events": ["source.cancelled"], "session_key": "audit"}},
    })
    adapters = {"callable": CallableAgentAdapter(lambda req, _: req.agent)}
    with AgentApp(spec, state_dir=tmp_path, adapters=adapters) as app, monkeypatch.context() as mp:
        mp.setattr(app_module, "enqueue_invocation_isolated", lambda *args, **kwargs: None)
        iid = app.invoke("source", "work").invocation_id
        with app.db.begin() as conn:
            conn.execute(sa.update(sdk_invocations).where(sdk_invocations.c.invocation_id == iid).values(cancel_requested=1))
    with AgentApp(spec, state_dir=tmp_path, adapters=adapters) as app:
        with pytest.raises(AgentExecutionError) as exc:
            app.wait(iid, timeout=5)
        assert exc.value.completion_state == "cancelled"
        app.cancel(iid)
        observer, = app.list_invocations(agent="observer")
        assert app.wait(observer["invocation_id"], timeout=5) == "observer"


def test_cli_run_and_direct_yaml_path_resolve_prompt_and_soul(tmp_path, monkeypatch, capsys):
    config = tmp_path / "config"
    config.mkdir()
    path = config / "agents.yaml"
    path.write_text("agents:\n  worker:\n    runtime: {name: callable}\n    prompt: prompt.txt\n    soul: soul.txt\n")
    (config / "prompt.txt").write_text("prompt")
    (config / "soul.txt").write_text("soul")
    adapters = {"callable": CallableAgentAdapter(lambda req, _: req.prompt)}
    monkeypatch.chdir(tmp_path)
    with AgentApp(path, state_dir=tmp_path / "direct", adapters=adapters) as app:
        assert app.ask("worker", "go") == "soul\n\nprompt"
    monkeypatch.setattr(cli, "AgentApp", lambda *args, **kw: AgentApp(*args, **kw, adapters=adapters))
    assert cli.main(["preflight", str(path), "--json"]) == 0
    capsys.readouterr()
    assert cli.main(["run", "-f", str(path), "--state-dir", str(tmp_path / "cli"), "go", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["output"] == "soul\n\nprompt"


def test_cli_env_diagnostics_are_opt_in(tmp_path, monkeypatch, capsys):
    path = tmp_path / "agents.yaml"
    path.write_text("agents:\n  worker:\n    runtime: {name: bash, model: openai/gpt-5}\n")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    platform_warnings = [] if FileTools._supported() else ["ENV_FILE_TOOLS_UNSUPPORTED"]
    for flags, expected in [([], platform_warnings), (["--env"], platform_warnings + ["ENV_CREDENTIALS_MISSING"])]:
        assert cli.main(["preflight", str(path), "--json", *flags]) == 0
        assert [d["code"] for d in json.loads(capsys.readouterr().out)["diagnostics"]] == expected


@pytest.mark.parametrize("role_prompt", ["", "role instructions"])
def test_server_payload_separates_system_and_user(tmp_path, monkeypatch, role_prompt):
    from dispatcher_sdk.adapters import opencode

    observed = {}
    def capture(request, timeout):
        observed.update(json.loads(request.data))
        return BytesIO(b'{"output":"ok"}')

    monkeypatch.setattr(opencode._LOOPBACK, "open", capture)
    port = Mock(proxy_endpoint=None)
    port.prepare_native.return_value = {"intent_key": "key"}
    port.cancelled.return_value = False
    request = RuntimeRequest("i", "role", {"runtime": {"model": "m"}}, role_prompt,
                             {"user": "input"}, tmp_path, tmp_path, None, time.time() + 10)
    assert OpenCodeAdapter(base_url="http://127.0.0.1").execute(request, port).output == "ok"
    assert json.loads(observed["prompt"]) == request.input
    assert {k: v for k, v in observed.items() if k == "system"} == ({"system": role_prompt} if role_prompt else {})


@pytest.mark.parametrize(("role_prompt", "explicit"), [("", False), ("instructions", False), ("instructions", True)])
def test_headless_child_receives_template_and_environment(tmp_path, monkeypatch, role_prompt, explicit):
    for key in ["DISPATCHER_SYSTEM_PROMPT", "DISPATCHER_USER_INPUT"]:
        monkeypatch.delenv(key, raising=False)
    script = ("import json,os,sys; print(json.dumps([sys.argv[1:],"
              "os.getenv('DISPATCHER_SYSTEM_PROMPT'), os.getenv('DISPATCHER_USER_INPUT')]))")
    fields = ["{system_prompt}", "{input}", "{prompt}"] if explicit else ["{prompt}"]
    adapter = HeadlessCLIAdapter(executable=sys.executable, args_template=("-c", script, *fields))
    (tmp_path / "prompt.txt").write_text(role_prompt)
    spec = ApplicationSpec({"agent": {"prompt": "prompt.txt", "runtime": {"name": "cli"}}})
    with AgentApp(spec, state_dir=tmp_path / "state", base_dir=tmp_path, adapters={"cli": adapter}) as app:
        data = app.ask("agent", "input")
    argv, system_env, input_env = json.loads(data) if isinstance(data, str) else data
    assert (system_env, input_env) == ((role_prompt, "input") if role_prompt else (None, None))
    if explicit:
        assert argv == [role_prompt, "input", "input"]
    elif role_prompt:
        assert json.loads(argv[0]) == {"system": role_prompt, "input": "input"}
    else:
        assert argv == ["input"]
