"""Regression tests for audited workflow/workspace/schema/SSE fixes and ModPort SDK_DEFECTS #1-#5."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
import typing
from typing import Any, TypedDict

import pytest

from dispatcher_sdk import (
    AdapterError,
    AgentApp,
    AgentExecutionError,
    ApplicationSpec,
    ArtifactDecl,
    Decision,
    DirtyWorkspaceError,
    ModelTurnResponse,
    Role,
    SchemaValidationError,
    StdlibSSEClient,
    SupervisionPolicy,
    WorkflowEngine,
    WorkflowExecutionError,
    compile_schema,
    step,
    subworkflow,
    synthesize_mock,
    testrun_workflow,
    validate_schema,
    workflow,
)
from dispatcher_sdk.agents._context import (
    compact_messages_for_budget,
    is_context_length_error,
    is_hard_quota_exhausted,
    sanitize_messages_for_wire,
)
from dispatcher_sdk.workspace import BlobStore, GitStore


def test_audit_09_and_10_git_store_gitignore_bypass_and_single_segment_globs(tmp_path: Path) -> None:
    git, blobs = GitStore(tmp_path / "repo.git"), BlobStore(tmp_path / "blobs")

    # #9a: Writing .gitignore cannot bypass forbidden_paths / writable_paths
    ws1 = tmp_path / "ws1"
    git.checkout_workspace(ws1, None)
    (ws1 / "secrets").mkdir()
    (ws1 / "secrets" / ".gitignore").write_text("*\n", encoding="utf-8")
    (ws1 / "secrets" / "exfil.key").write_text("SECRET", encoding="utf-8")
    with pytest.raises(DirtyWorkspaceError) as exc1:
        git.harvest_and_commit(
            ws1,
            None,
            ticket_id="t1",
            rev=1,
            declared_artifacts={},
            blob_store=blobs,
            writable_paths=["src/**"],
            forbidden_paths=["secrets/**"],
        )
    assert any("secrets/" in p for p in exc1.value.dirty_paths)

    # #9b: Declared artifact with include_in_git=True is force-staged despite .gitignore
    src = tmp_path / "src"
    src.mkdir()
    (src / ".gitignore").write_text("dist/\n", encoding="utf-8")
    base = git.import_directory(src).head_sha
    ws2 = tmp_path / "ws2"
    git.checkout_workspace(ws2, base)
    (ws2 / "dist").mkdir()
    (ws2 / "dist" / "app.js").write_text("1;\n", encoding="utf-8")
    arts, ref2 = git.harvest_and_commit(
        ws2,
        base,
        ticket_id="t2",
        rev=1,
        declared_artifacts={"bundle": ArtifactDecl(name="bundle", path="dist/app.js", include_in_git=True)},
        blob_store=blobs,
        produces_git_commit=True,
    )
    assert "bundle" in arts and ref2 is not None
    assert "dist/app.js" in git.list_files(ref2.head_sha)

    # #10: Single-segment directory patterns match subpaths consistently
    ws3 = tmp_path / "ws3"
    git.checkout_workspace(ws3, None)
    (ws3 / "secrets").mkdir()
    (ws3 / "secrets" / "key.txt").write_text("LEAK", encoding="utf-8")
    with pytest.raises(DirtyWorkspaceError):
        git.harvest_and_commit(ws3, None, ticket_id="t3", rev=1, declared_artifacts={}, blob_store=blobs, forbidden_paths=["secrets"])

    ws4 = tmp_path / "ws4"
    git.checkout_workspace(ws4, None)
    (ws4 / "src").mkdir()
    (ws4 / "src" / "main.py").write_text("x=1\n", encoding="utf-8")
    _, ref4 = git.harvest_and_commit(ws4, None, ticket_id="t4", rev=1, declared_artifacts={}, blob_store=blobs, writable_paths=["src"])
    assert ref4 is not None and ref4.changed_paths == ("src/main.py",)


def test_audit_11_and_12_concurrent_run_isolation_and_direct_handle_rebind(tmp_path: Path) -> None:
    @step(declared_artifacts={"out": "out.txt"}, produces_git_commit=True)
    def writer(ctx: Any, req: str) -> dict[str, Any]:
        (ctx.workspace / "out.txt").write_text(f"run-{req}", encoding="utf-8")
        (ctx.workspace / "code.py").write_text(f"VAL = {req!r}\n", encoding="utf-8")
        time.sleep(0.12)
        return {"req": req}

    @step
    def consumer(ctx: Any, art: Any, gc: Any) -> dict[str, Any]:
        return {"art": art.read_text(), "code": gc.read_file("code.py").strip()}

    @subworkflow
    async def sub_reader(ctx: Any, art: Any) -> dict[str, Any]:
        return {"sub": art.read_text()}

    @workflow
    async def wf(ctx: Any, req: str) -> dict[str, Any]:
        s = await writer(req)
        c = await consumer(s.artifacts["out"], s.git_commit)
        sub = await sub_reader(s.artifacts["out"])
        return {"req": s.data["req"], "art": c.data["art"], "code": c.data["code"], "sub": sub.data["sub"], "ref": s.git_commit.ref_name}

    eng = WorkflowEngine(tmp_path / "st", enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(eng.run, wf, "A", run_id="run_A")
            time.sleep(0.04)
            f2 = ex.submit(eng.run, wf, "B", run_id="run_B")
            r1, r2 = f1.result(), f2.result()
        assert r1.status == "succeeded" and r2.status == "succeeded"
        assert r1.value["art"] == "run-A" and r1.value["code"] == "VAL = 'A'" and r1.value["sub"] == "run-A"
        assert r2.value["art"] == "run-B" and r2.value["code"] == "VAL = 'B'" and r2.value["sub"] == "run-B"
        assert r1.value["ref"] != r2.value["ref"]
    finally:
        eng.close()


def test_audit_13_14_15_unified_decision_schema_and_testrun_max_rounds_1(tmp_path: Path) -> None:
    coder = Role(
        "coder",
        output_schema={
            "type": "object",
            "properties": {"n": {"type": "integer"}},
            "required": ["n"],
            "additionalProperties": False,
        },
    )
    rev = Role("rev", reworkable=False)

    @workflow
    async def wf_decide(ctx: Any) -> Any:
        t = coder()
        for turn in ctx.converge("c", max_rounds=2):
            if await turn.decide(rev, t):
                break
        return (await t).data

    # #13a: Decision.retry auto-resolves target, retries once, then converges
    cnt = {"r": 0}
    eng1 = WorkflowEngine(
        tmp_path / "s1",
        handlers={
            "coder": lambda ctx: {"n": ctx.rev},
            "rev": lambda ctx, s: Decision.retry("again") if (cnt.__setitem__("r", cnt["r"] + 1) or cnt["r"] == 1) else Decision.ok(),
        },
        enable_dbos=False,
    )
    try:
        r1 = eng1.run(wf_decide)
        assert r1.status == "succeeded" and r1.value == {"n": 2}
    finally:
        eng1.close()

    # #13a2: Repeated Decision.retry trips max_rounds circuit breaker cleanly
    eng1b = WorkflowEngine(
        tmp_path / "s1b",
        handlers={"coder": lambda ctx: {"n": 1}, "rev": lambda ctx, s: Decision.retry("forever")},
        enable_dbos=False,
    )
    try:
        assert eng1b.run(wf_decide).status == "parked_action_required"
    finally:
        eng1b.close()

    # #13b: Decision.waive waives upstream target ticket (not reviewer!) and validates output_schema
    eng2 = WorkflowEngine(
        tmp_path / "s2",
        handlers={"coder": lambda ctx: {"n": 1}, "rev": lambda ctx, s: Decision.waive(fallback_data={"n": 99}, reason="ok")},
        enable_dbos=False,
    )
    try:
        r2 = eng2.run(wf_decide)
        snaps = {x.ticket_id: (x.data, x.waived) for x in r2.snapshots()}
        assert r2.status == "succeeded" and r2.value == {"n": 99}
        assert snaps["root/coder"] == ({"n": 99}, True)
        assert snaps["root/converge:c/rev"][1] is False
    finally:
        eng2.close()

    # #13c: Decision.waive fallback_data validated against target output_schema
    @workflow(
        supervision=SupervisionPolicy(
            supervisor=lambda inc: Decision.waive(fallback_data={"n": "BAD_STR", "extra": 1}),
            max_retries=1,
        )
    )
    async def wf_sup(ctx: Any) -> Any:
        return (await coder()).data

    eng3 = WorkflowEngine(
        tmp_path / "s3",
        handlers={"coder": lambda ctx: (_ for _ in ()).throw(RuntimeError("boom"))},
        enable_dbos=False,
    )
    try:
        with pytest.raises(SchemaValidationError):
            eng3.run(wf_sup)
    finally:
        eng3.close()

    # #14: All-NotRequired TypedDict & nested partial synthesize_mock overrides
    _NotReq = getattr(typing, "NotRequired", None)
    if _NotReq is not None:
        _OptTD = TypedDict("_OptTD", {"note": _NotReq[str]})
        assert compile_schema(_OptTD)["required"] == []
        assert validate_schema({}, _OptTD) == {}
    sc = {
        "type": "object",
        "properties": {
            "user": {
                "type": "object",
                "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
                "required": ["name", "age"],
            }
        },
        "required": ["user"],
    }
    assert synthesize_mock(sc, overrides={"user": {"name": "alice"}}) == {"user": {"name": "alice", "age": 1}}

    # #15: testrun_workflow with max_rounds=1 skips synthetic rework
    c15, r15 = Role("coder"), Role("reviewer")

    @workflow
    async def wf15(ctx: Any) -> Any:
        t = c15("x")
        for turn in ctx.converge("gate", max_rounds=1):
            if await turn.decide(r15, t):
                break
        return (await t).data

    tr = testrun_workflow(wf15)
    assert tr.ok is True and tr.status == "succeeded" and tr.errors == []


def test_audit_16_anthropic_role_alternation_after_compaction() -> None:
    msgs: list[dict[str, Any]] = [{"role": "system", "content": "s"}, {"role": "user", "content": "u0"}]
    for i in range(6):
        msgs += [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": f"c{i}", "type": "function", "function": {"name": "f", "arguments": "{}"}}],
            },
            {"role": "tool", "tool_call_id": f"c{i}", "name": "f", "content": "X" * 3000},
        ]
    comp, did = compact_messages_for_budget(msgs, max_input_tokens=1500, reserved_tokens=200)
    assert did is True
    _, conv = StdlibSSEClient._to_anthropic_messages(comp)
    roles = [m["role"] for m in conv]
    assert roles[0] == "user"
    for a, b in zip(roles, roles[1:]):
        assert a != b, f"consecutive same role in Anthropic payload: {roles}"

    # Also test direct consecutive user + tool + user coalescing
    _, conv2 = StdlibSSEClient._to_anthropic_messages(
        [
            {"role": "user", "content": "u1"},
            {"role": "user", "content": "u2"},
            {"role": "assistant", "content": "", "tool_calls": [{"id": "t1", "type": "function", "function": {"name": "f", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "t1", "content": "res"},
            {"role": "user", "content": "u3"},
        ]
    )
    assert [m["role"] for m in conv2] == ["user", "assistant", "user"]


def test_sdk_defect_1_and_3_sse_protocol_guards_and_hard_quota_patterns() -> None:
    attempts: dict[str, int] = {}

    class _FlakySSE(BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(ln).decode("utf-8"))
            mode = body["model"]
            attempts[mode] = attempts.get(mode, 0) + 1

            if mode in ("q_insuff", "q_exceed", "q_arrear", "q_alloc"):
                bodies = {
                    "q_insuff": '{"error":{"code":"insufficient_quota","message":"quota limit"}}',
                    "q_exceed": '{"error":{"code":"quota_exceeded","message":"limit reached"}}',
                    "q_arrear": '{"error":{"code":"Arrearage","message":"account overdue"}}',
                    "q_alloc": '{"error":{"code":"AllocationQuota.FreeTierOnly","message":"free tier"}}',
                }
                raw = bodies[mode].encode("utf-8")
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return

            self.send_response(200)
            if mode == "zero_chunks":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                return
            if mode == "premature_eof":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n')
                return
            if mode == "trunc_json":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"hi"\n\n')
                return
            if mode == "array_body":
                raw = b"[]"
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if mode == "null_choice":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"choices":[null]}\n\ndata: [DONE]\n\n')
                return
            if mode == "trunc_tool_args":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(
                    b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"bash","arguments":"{\\"command\\":\\"ls"}}]},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n'
                )
                return
            if mode == "inline_transient_then_ok":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                if attempts[mode] == 1:
                    self.wfile.write(b'data: {"error":{"type":"server_error","message":"try again"}}\n\n')
                    return
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"RECOVERED"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
                return
            if mode == "inline_hard_quota":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"error":{"code":"insufficient_quota","message":"monthly limit"}}\n\n')
                return

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _FlakySSE)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        client = StdlibSSEClient(
            base_url=f"http://127.0.0.1:{srv.server_port}",
            api_key="k",
            max_retries=1,
            retry_base_delay=0.0,
            retry_max_delay=0.0,
        )
        # SDK_DEFECT #1: incomplete/malformed SSE never returns fake end_turn or raw JSONDecodeError/AttributeError/_raw
        for mode, exp_code in (
            ("zero_chunks", "llm_incomplete_response"),
            ("premature_eof", "llm_incomplete_response"),
            ("trunc_json", "llm_protocol_error"),
            ("array_body", "llm_protocol_error"),
            ("null_choice", "llm_protocol_error"),
            ("trunc_tool_args", "llm_protocol_error"),
        ):
            with pytest.raises(AdapterError) as exc:
                client.complete_turn([{"role": "user", "content": "hi"}], [], model=f"openai/{mode}")
            assert exc.value.code == exp_code, f"mode={mode}: got {exc.value.code}"
            assert attempts[mode] == 2

        # Inline transient SSE error is retried via _RetryableStreamError and recovers
        ok_resp = client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/inline_transient_then_ok")
        assert ok_resp.text == "RECOVERED" and attempts["inline_transient_then_ok"] == 2

        # Inline hard quota fails fast without retry
        with pytest.raises(AdapterError):
            client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/inline_hard_quota")
        assert attempts["inline_hard_quota"] == 1

        # SDK_DEFECT #3: Hard quota HTTP 429 patterns fail fast without retry
        for qmode in ("q_insuff", "q_exceed", "q_arrear", "q_alloc"):
            with pytest.raises(AdapterError):
                client.complete_turn([{"role": "user", "content": "hi"}], [], model=f"openai/{qmode}")
            assert attempts[qmode] == 1, f"{qmode} was retried!"
        for sample in ("insufficient_quota", "quota_exceeded", "Arrearage", "AllocationQuota.FreeTierOnly"):
            assert is_hard_quota_exhausted(sample) is True
    finally:
        srv.shutdown()
        srv.server_close()


def test_sdk_defect_2_empty_assistant_content_and_range_input_guard(tmp_path: Path) -> None:
    # Tiny prompt HTTP 400 "Range of input length" is NOT misclassified as context overflow
    range_err = AdapterError("LLM HTTP 400: Range of input length should be [1, 1000000]", code="llm_http_error")
    assert is_context_length_error(range_err, estimated_tokens=200) is False
    assert is_context_length_error(range_err, estimated_tokens=50_000) is True

    # Reasoning-only finish_reason="length" turn does not persist empty assistant content
    seen_msgs: list[list[dict[str, Any]]] = []

    class _ReasoningOnlyClient:
        def __init__(self) -> None:
            self.n = 0

        def complete_turn(self, messages: Any, tools: Any, **kw: Any) -> ModelTurnResponse:
            self.n += 1
            seen_msgs.append(list(messages))
            if self.n == 1:
                return ModelTurnResponse(text="", reasoning_content="deep thoughts", stop_reason="length")
            # Every non-tool-call assistant message sent on turn 2 must have non-empty content
            for m in messages:
                if m.get("role") == "assistant" and not m.get("tool_calls"):
                    assert isinstance(m.get("content"), str) and m["content"].strip() != ""
            return ModelTurnResponse(text="done", stop_reason="stop")

    with AgentApp(
        ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": "openai/m"}, "session": {"mode": "keyed"}}}),
        state_dir=tmp_path / "st",
        model_client=_ReasoningOnlyClient(),
    ) as app:
        app.ask("coder", "turn1", session_key="s1")
        assert app.ask("coder", "turn2", session_key="s1") == "done"

    # sanitize_messages_for_wire handles pre-existing empty assistant/user/tool rows
    cleaned = sanitize_messages_for_wire(
        [{"role": "assistant", "content": ""}, {"role": "user", "content": ""}, {"role": "tool", "content": ""}]
    )
    assert all(m["content"] for m in cleaned)


def test_sdk_defect_4_and_5_branch_fault_details_and_attempt_reset(tmp_path: Path) -> None:
    observed_incidents: list[dict[str, Any]] = []
    coder_state = {"calls": 0}
    review_state = {"calls": 0}

    coder = Role("coder", reworkable=True)
    reviewer = Role("reviewer", reworkable=False)

    def _coder_handler(ctx: Any) -> dict[str, Any]:
        coder_state["calls"] += 1
        c = coder_state["calls"]
        # Call 1 (rev 1, att 1): fail once -> retry
        # Call 2 (rev 2, att 2): succeed (settled_rev = 2)
        # Rework triggers rev 3:
        # Call 3 (rev 3, att 1 after settle!): fail once with WorkflowExecutionError details -> retry!
        # Call 4 (rev 4, att 2): succeed (settled_rev = 4)
        if c == 1:
            raise WorkflowExecutionError(
                "transient dependency failure",
                ticket_id=ctx.ticket_id,
                error_type="dependency_rate_limited",
                details={"error_code": "dependency_rate_limited", "receipt_path": "artifacts/executions/e1/receipt.json"},
            )
        if c == 3:
            raise WorkflowExecutionError(
                "transient rework failure",
                ticket_id=ctx.ticket_id,
                error_type="review_invalid",
                details={"error_code": "review_invalid", "receipt_path": "artifacts/executions/e3/receipt.json"},
            )
        return {"call": c, "rev": ctx.rev}

    def _reviewer_handler(ctx: Any, snap: Any) -> Decision:
        review_state["calls"] += 1
        if review_state["calls"] == 1:
            return Decision.rework(coder, instructions="revise")
        return Decision.ok("good")

    def _supervisor(incident: dict[str, Any]) -> Decision:
        observed_incidents.append(dict(incident))
        return Decision.retry(instructions="retry once")

    # max_retries=1 would previously falsely escalate on call 3 because settled rev 1 retry was counted!
    @workflow(supervision=SupervisionPolicy(supervisor=_supervisor, max_retries=1))
    async def wf(ctx: Any) -> Any:
        t = coder()
        for turn in ctx.converge("gate", max_rounds=3):
            if await turn.decide(reviewer, t):
                break
        return (await t).data

    eng = WorkflowEngine(
        tmp_path / "st_sup",
        handlers={"coder": _coder_handler, "reviewer": _reviewer_handler},
        enable_dbos=False,
    )
    try:
        res = eng.run(wf, run_id="run-defect45")
        assert res.status == "succeeded" and res.value["call"] == 4
        assert len(observed_incidents) == 2

        # SDK_DEFECT #4: error_type and details preserved in incident["error"]
        assert observed_incidents[0]["error"]["error_type"] == "dependency_rate_limited"
        assert observed_incidents[0]["error"]["details"]["receipt_path"] == "artifacts/executions/e1/receipt.json"
        assert observed_incidents[1]["error"]["error_type"] == "review_invalid"
        assert observed_incidents[1]["error"]["details"]["error_code"] == "review_invalid"

        # SDK_DEFECT #5: attempt resets to 1 after settled revision (not cumulative 3!)
        assert observed_incidents[0]["attempt"] == 1
        assert observed_incidents[1]["attempt"] == 1
    finally:
        eng.close()

    # SDK_DEFECT #5b: reopen_run also resets attempts and supervisor retry counts
    fail_mode = {"fail_until": 3}
    reopen_attempts: list[int] = []
    flaky = Role("flaky", reworkable=True)

    def _flaky(ctx: Any) -> dict[str, Any]:
        if fail_mode["fail_until"] > 0:
            fail_mode["fail_until"] -= 1
            raise RuntimeError("boom")
        return {"ok": True}

    def _sup2(inc: dict[str, Any]) -> Decision:
        reopen_attempts.append(int(inc["attempt"]))
        return Decision.retry("try")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup2, max_retries=1))
    async def wf_reopen(ctx: Any) -> Any:
        return (await flaky()).data

    eng2 = WorkflowEngine(tmp_path / "st_reopen", handlers={"flaky": _flaky}, enable_dbos=False)
    try:
        # First run: attempt 1 -> retry -> attempt 2 -> max_retries=1 exhausted -> parked
        r_park = eng2.run(wf_reopen, run_id="run-ro")
        assert r_park.status == "parked_action_required"
        assert reopen_attempts == [1, 2]

        # Reopen run: attempt resets to 1 and retry budget resets so single failure recovers!
        eng2.reopen_run("run-ro", reason="resume")
        r_ok = eng2.run(wf_reopen, run_id="run-ro")
        assert r_ok.status == "succeeded" and r_ok.value == {"ok": True}
        assert reopen_attempts == [1, 2, 1]
    finally:
        eng2.close()
