"""Regression boundaries between workflow policy and durable SDK execution."""

import json

import pytest

from dispatcher_sdk import ApplicationSpec, Decision, Role, SupervisionPolicy, WorkflowEngine, step, workflow
from dispatcher_sdk.agents._bash_session import _save_session_messages
from dispatcher_sdk.agents.host_services import HostToolGateway
from dispatcher_sdk.workflows._executor_prep import build_agent_input_payload, resolve_base_sha, resolve_keyed_session_rollover
from dispatcher_sdk.workflows._incident_payload import _compact_supervisor_payload
from dispatcher_sdk.workflows._supervision import _build_fault_error_dict, _enrich_incident
from dispatcher_sdk.workflows.contracts import ArtifactDecl, ContractError, GitMergeConflictError
from dispatcher_sdk.workflows.testrun import roles_from_spec


@pytest.fixture
def engine(tmp_path):
    eng = WorkflowEngine(tmp_path / "state", enable_dbos=False)
    eng.store.create_or_get_run("r", "example", None)
    try:
        yield eng
    finally:
        eng.close()


def register(engine, name, role=None, scope="root", loop=None):
    row, _ = engine.store.register_or_invalidate_ticket(
        run_id="r", ticket_id=name, scope_path=scope, role=role or name, instance_key=None,
        kind="role", reworkable=True, owner_loop_key=loop, input_digest="input", input_lineage=[], payload={},
    )
    return row


def settle(engine, ticket, *, commit=None, artifacts=None, session=None):
    engine.store.settle_ticket(
        run_id="r", ticket_id=ticket["ticket_id"], rev=1, role=ticket["role"], instance_key=None,
        input_digest="input", input_lineage=[], data={}, artifacts=artifacts or {},
        git_commit=commit.to_dict() if commit else None, session_id=session, invocation_id=None,
    )


def test_metric_preserves_both_reworks_and_supervisor_history(engine):
    seen = []
    left, right = Role("left"), Role("right")

    @step(name="review")
    def review(ctx, **kwargs):
        return Decision.ok() if all(s.data["fixed"] for s in kwargs.values()) else Decision.rework(
            targets=["left", "right"], instructions="fix both",
        )

    @workflow
    async def example(ctx):
        for turn in ctx.converge("loop", max_rounds=3, progress_metric=lambda dec, snaps: 1):
            a, b = await ctx.all([left(), right()])
            if await turn.decide(review, a=a, b=b):
                return "done"

    def worker(ctx):
        seen.append((ctx.role, ctx.rev))
        return {"fixed": bool(ctx.rework_feedback)}

    engine.handlers.update(left=worker, right=worker)
    result = engine.run(example, run_id="metric", raise_on_park=True)
    assert result.status == "succeeded" and result.value == "done"
    assert sorted(seen) == [("left", 1), ("left", 2), ("right", 1), ("right", 2)]
    incident, _ = _enrich_incident(engine, None, "metric", {})
    rework = next(d for d in incident["last_decisions"] if d["action"] == "rework")
    assert [tid.rsplit("/", 1)[-1] for tid in rework["target_ticket_ids"]] == ["left", "right"]
    assert rework["target_ticket_id"] == rework["target_ticket_ids"][0]


@pytest.mark.parametrize("policy,direct,expected", [
    ("auto_by_cause", True, "self"), ("auto_by_cause", False, "upstream"),
    ("prefer_self", False, "self"), ("prefer_upstream", True, "upstream"), ("fail", True, None),
])
def test_conflicting_rework_propagates_paths_and_declared_report(engine, policy, direct, expected):
    def commit(parent, label):
        return engine.git.commit_synthetic(base_sha=parent, files={"shared.txt": label, label: label}, ticket_id=label, rev=1)

    base = commit(None, "base")
    prior, upstream = commit(base.head_sha, "self"), commit(base.head_sha, "upstream")
    role = Role("writer", rework_conflict_policy=policy, declared_artifacts={
        "ignore": "old.txt", "notes": {"path": "notes.txt", "handoff_on_rework": True, "handoff_max_chars": 4},
    })
    original = register(engine, "writer")
    artifacts = {k: engine.blobs.put_text(v, name=k).to_dict() for k, v in {"ignore": "wrong", "notes": "hello"}.items()}
    settle(engine, original, commit=prior, artifacts=artifacts)
    row = dict(engine.store.get_ticket("r", "writer"), current_rev=2, rework_feedback={"prior_rev": 1} if direct else None)
    conflicts = []
    def resolve():
        return resolve_base_sha(engine, row, (), {"base_commit": upstream}, produces_git_commit=True,
                                run_id="r", callable_obj=role, merge_conflicts=conflicts)
    if expected is None:
        with pytest.raises(GitMergeConflictError) as error:
            resolve()
        assert "shared.txt" in error.value.conflicts
        return
    sha = resolve()
    assert engine.git.read_file(sha, "shared.txt") == expected
    assert {"self", "upstream"}.issubset(engine.git.list_files(sha))
    for raw_kwargs in ({}, {f"large{i}": "x" * 800 for i in range(150)}):
        payload, _ = build_agent_input_payload(
            engine, run_id="r", ticket_row=row, callable_obj=role, raw_args=[], raw_kwargs=raw_kwargs,
            snaps_by_tid={}, base_sha=sha, to_materialize={}, decision_ctx=None, merge_conflicts=conflicts,
        )
        assert "shared.txt" in payload["_sdk_rework_merge_conflicts"]
        if not raw_kwargs:
            assert payload["_sdk_prior_handoff_report"] == "hell"
        else:
            assert payload["_sdk_full_input_artifact"]


def test_peer_sync_is_explicit_and_scoped(engine):
    base = engine.git.commit_synthetic(base_sha=None, ticket_id="base", rev=1)
    original = register(engine, "a", "arbitrary")
    settle(engine, original, commit=base)
    row = dict(engine.store.get_ticket("r", "a"), current_rev=2, rework_feedback={"prior_rev": 1})
    for name, role, scope in [("peer", "arbitrary", "root"), ("other_role", "other", "root"), ("other_scope", "arbitrary", "sub")]:
        head = engine.git.commit_synthetic(base_sha=base.head_sha, files={name: name}, ticket_id=name, rev=1)
        settle(engine, register(engine, name, role, scope), commit=head)
    for enabled in (False, True):
        role = Role("arbitrary", sync_settled_peers_on_rework=enabled)
        phase = role.bind_phase("phase").role.for_instance("phase")
        sha = resolve_base_sha(engine, row, (), {"base_commit": base}, run_id="r", callable_obj=phase, merge_conflicts=[])
        assert engine.git.list_files(sha) == (["peer"] if enabled else [])


@pytest.mark.parametrize("release,expected", [(None, {"B"}), (False, {"A", "B"}), (True, set()), (["B"], {"A"})])
def test_stage_reopen_scopes_waits_and_loop_budgets(engine, release, expected):
    s = engine.store
    for name in ("A", "B"):
        s.get_or_create_loop("r", name, max_rounds=2)
        register(engine, name, loop=name)
        s.open_wait("r", name)
        s.set_ticket_state("r", name, "waiting", error={"wait_key": name})
    engine.reopen_run("r", reset_stage="A", release_waits=release, max_rounds_delta={"A": 7, "B": 30})
    assert {w["wait_key"] for w in s.list_open_waits("r")} == expected
    assert {t["ticket_id"] for t in s.list_tickets("r") if t["state"] == "waiting"} == expected
    assert [s.get_or_create_loop("r", k)["max_rounds"] for k in ("A", "B")] == [8, 2]
    engine.reopen_run("r")
    assert not s.list_open_waits("r")
    assert [s.get_or_create_loop("r", k)["max_rounds"] for k in ("A", "B")] == [8, 2]


def test_reopened_inline_workflow_replaces_retired_loop_limit(engine):
    key = "root/converge:loop"
    engine.store.get_or_create_loop("r", key, max_rounds=1)
    engine.reopen_run("r")
    assert engine.store.get_or_create_loop("r", key)["max_rounds"] == 1

    @step(name="approve")
    def approve(ctx):
        return Decision.ok()

    @workflow
    async def example(ctx):
        for turn in ctx.converge("loop", inline_faults=True):
            assert turn.max_rounds is None
            if await turn.decide(approve):
                break
        return "done"

    assert engine.run(example, run_id="r", raise_on_park=True).value == "done"
    assert engine.store.get_or_create_loop("r", key)["max_rounds"] is None


def test_generic_compaction_keeps_small_extensions_and_short_error_facts(engine):
    def enrich(*args):
        return {"medium": "a" * 350, "big": "b" * 900, "small": "c"}
    policy = SupervisionPolicy(supervisor=lambda _: Decision.ok(), incident_enricher=enrich)
    incident, keys = _enrich_incident(engine, policy, "r", {"error": {"message": "original"}})
    assert set(keys) == {"medium", "big", "small"}
    out = _compact_supervisor_payload(incident, enriched_keys=keys, max_bytes=500)
    assert out == {"medium": "a" * 350, "small": "c", "error": {"message": "original"}}
    exc = ValueError("bad")
    exc.details = {"large": "head" + "中" * 20000 + "tail", "any_name": "context", "flag": True,
                   "nested": [{"k": ["x"] * 400}] * 300, "n": 4}
    details = _build_fault_error_dict(exc)["details"]
    assert details["details_truncated"] and len(json.dumps(details).encode()) <= 8192
    assert details["large"].startswith("head") and details["large"].endswith("tail")
    assert details["any_name"] == "context" and details["flag"] and details["n"] == 4
    assert len(details["nested"]) < 10


@pytest.mark.parametrize("limit", ["max_rounds", "max_bytes", "max_messages", None])
def test_role_specific_rollover_and_disabled_limits(engine, limit):
    fields = dict(max_rounds=None, max_bytes=None, max_messages=None)
    override = {limit: 1} if limit else {}
    spec = ApplicationSpec.from_mapping({"version": 1, "defaults": {"session": fields}, "agents": {
        "test": {"session": override, "sync_settled_peers_on_rework": True, "rework_conflict_policy": "prefer_self"},
    }})
    role = roles_from_spec(spec)["test"]
    assert role.sync_settled_peers_on_rework and role.rework_conflict_policy == "prefer_self"
    ticket = register(engine, "test")
    settle(engine, ticket, session="chosen")
    _save_session_messages(engine.db, session_id="chosen", agent="test", messages=[{"x": 2}, {"y": 3}])
    row = engine.store.get_ticket("r", "test")
    _, _, resume, info = resolve_keyed_session_rollover(engine, run_id="r", ticket_row=row, callable_obj=role)
    assert (info is not None) == bool(limit)
    assert resume == (None if limit else "chosen")


def test_periodic_gate_rejects_unknown_and_allows_role_name(engine):
    @step(name="worker")
    def worker(ctx):
        return {"ready": True}

    def periodic(incident):
        assert incident["allowed_wait_keys"] == ["worker"]
        return Decision.wait("worker")

    @workflow(supervision=SupervisionPolicy(supervisor=periodic, every_assignments=1, allowed_periodic_wait_keys=["worker"]))
    async def example(ctx):
        return (await worker()).data

    result = engine.run(example, run_id="r")
    assert result.status == "waiting"
    assert [w["wait_key"] for w in engine.store.list_open_waits("r")] == ["worker"]
    assert engine.release_wait("r", "worker")
    assert engine.run(example, run_id="r").value == {"ready": True}
    gateway = HostToolGateway(invocation_id="i", run_id="r", agent="supervisor", file_tools=None, scoped_knowledge=None,
                              declared_artifacts={}, on_publish_artifact=lambda *args: {},
                              context_payload={"kind": "periodic", "allowed_wait_keys": ["worker"]})
    for key, fails in (("worker", False), ("unknown", True)):
        res = gateway.call_tool("submit_decision", {"action": "wait", "wait_key": key})
        assert res["isError"] is fails
        if fails:
            assert "ok" in res["error"] and "allowed_wait_keys" in res["error"]


@pytest.mark.parametrize("bad", [0, -1, True, "4"])
def test_invalid_thresholds_rejected(bad):
    with pytest.raises((ContractError, ValueError)):
        Role("a", agent_config={"session": {"max_rounds": bad}})
    with pytest.raises(ContractError):
        ArtifactDecl("notes", "notes.txt", handoff_max_chars=bad)


def test_review_audit_callback_sees_readonly_targets_and_may_skip(engine):
    proposals, audits = [], []
    writer = Role("writer")
    decisions = [Decision.rework("writer", instructions="redo"), Decision.ok()]

    @step(name="assess")
    def assess(ctx, **kw):
        return decisions.pop(0)

    def choose(context):
        with pytest.raises(TypeError):
            context["proposed_decision"]["action"] = "abort"
        proposals.append((context["source_kind"], context["proposed_decision"]["action"], tuple(context["resolved_target_ids"])))
        return "inspect_first" if context["proposed_decision"]["action"] == "rework" else None

    def audit(incident):
        audits.append(incident["audit_trigger"])
        return Decision.coerce(incident["proposed_decision"])

    @workflow(supervision=SupervisionPolicy(supervisor=audit, escalation_supervisor=audit, escalation_trigger=choose))
    async def example(ctx):
        for turn in ctx.converge("cycle", max_rounds=4):
            result = await writer()
            if await turn.decide(assess, result=result):
                break
        return 1

    engine.handlers["writer"] = lambda ctx: {}
    assert engine.run(example, run_id="audit").value == 1
    assert proposals == [("review", "rework", ("root/converge:cycle/writer",)), ("review", "ok", ())]
    assert audits == ["inspect_first"]


def test_default_trigger_only_audits_escalate(engine):
    from dispatcher_sdk.workflows._audit_trigger import choose_escalation_trigger

    policy = SupervisionPolicy(supervisor=lambda _: Decision.ok())
    def trigger(dec):
        return choose_escalation_trigger(engine, policy, run_id="r", ticket_id="worker", epoch=0,
                                         source_kind="branch_fault", decision=dec, tickets_by_id={}, allowed_ids=[])
    assert trigger(Decision.escalate(reason="operator")) == "pre_park_escalation"
    assert trigger(Decision.rework("a", instructions="again")) is None
