from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event
from types import SimpleNamespace
import time
import typing
from typing import Literal

import pytest

from dispatcher_sdk import (
    ArtifactDecl, ContractError, Role, SchemaValidationError, SupervisionPolicy,
    UndeclaredArtifactError, WorkflowEngine, compile_schema, step, subworkflow,
    synthesize_mock, testrun_workflow, validate_schema, workflow,
)
from dispatcher_sdk.workspace import GitStore


@pytest.mark.parametrize("kind", ["step", "role", "subworkflow"])
def test_concurrent_definitions_and_completed_snapshots(tmp_path, kind):
    ready, release = Event(), Event()

    def make_flow(label):
        declaration = {label: ArtifactDecl(label, label, required=False)}
        if kind == "role":
            node = Role("format", declared_artifacts=declaration, output_schema={"const": label})
        elif kind == "step":
            @step(name="format", declared_artifacts=declaration)
            def node(value):
                return label
        else:
            @subworkflow(name="format")
            async def node(ctx, value):
                return label

        @workflow(name=label)
        async def pipeline(ctx):
            ticket = node(label)
            if label == "report":
                ready.set()
                assert release.wait(10)
            return await ticket

        return pipeline

    handlers = {"format": lambda ctx, value: value} if kind == "role" else {}
    with closing(WorkflowEngine(tmp_path, enable_dbos=False, handlers=handlers)) as engine, ThreadPoolExecutor() as pool:
        report = pool.submit(engine.run, make_flow("report"), run_id="report")
        try:
            assert ready.wait(10)
            invoice = engine.run(make_flow("invoice"), run_id="invoice")
            assert invoice.unwrap().data == "invoice"
        finally:
            release.set()
        result = report.result(10)
        assert result.unwrap().data == "report"
        if kind != "subworkflow":
            for run, label in [(invoice, "invoice"), (result, "report")]:
                with pytest.raises(UndeclaredArtifactError, match="optional artifact"):
                    run.snapshots()[0].artifacts[label]


def test_deadline_settles_ticket_closes_gate_and_allows_reopen(tmp_path):
    worker = Role("worker")
    returned = Event()

    def handle(ctx):
        if ctx.rev == 1:
            engine.store.open_wait("r", "review")
            while not ctx._cancel_check():
                time.sleep(0.005)
            returned.set()
        return ctx.rev

    with closing(WorkflowEngine(tmp_path, enable_dbos=False, handlers={"worker": handle})) as engine:
        async def flow(ctx):
            return (await worker()).data

        deadline = SupervisionPolicy(supervisor=lambda _: None, deadline=time.time() + 1)
        run = engine.run(workflow(supervision=deadline)(flow), run_id="r")
        assert returned.is_set() and run.error["type"] == "DeadlineExceeded"
        ticket = engine.store.get_ticket("r", "root/worker")
        assert ticket["state"] == "failed" and ticket["error"] == run.error
        assert engine.store.get_wait("r", "review")["state"] == "released"
        assert not run.snapshots()
        assert any(e["event_type"] == "run_finished" and e["payload"]["type"] == "DeadlineExceeded" for e in run.trace_events())
        engine.reopen_run("r")
        assert engine.run(workflow(flow), run_id="r").unwrap() == 2


def test_dry_runs_are_fresh_unless_run_id_is_explicit(tmp_path):
    worker = Role("worker")

    @workflow
    async def flow(ctx):
        return (await worker()).data

    def check(number, **kwargs):
        return testrun_workflow(flow, state_dir=tmp_path, seed_fixtures={"worker": number}, **kwargs)

    first, second = check(1), check(2)
    assert (first.value, second.value) == (1, 2)
    assert first.run_id != second.run_id
    assert check(3, run_id="explicit").value == check(4, run_id="explicit").value == 3


@pytest.mark.parametrize(("schema", "rejected"), [
    ({"anyOf": [{"type": "integer"}, {"type": "null"}], "minimum": 9}, 8),
    ({"anyOf": [{"type": "string", "minLength": 1}], "minLength": 5}, "a"),
    ({"anyOf": [{"enum": [1, 2]}], "const": 2}, 1),
    ({"anyOf": [{"type": "number"}], "type": "integer", "minimum": 5}, 5.5),
])
def test_anyof_preserves_siblings_in_validation_and_synthesis(schema, rejected):
    with pytest.raises(SchemaValidationError):
        validate_schema(rejected, schema)
    sample = synthesize_mock(schema)
    assert validate_schema(sample, schema) == sample


@pytest.mark.parametrize(("schema", "bad", "good"), [
    (Literal[True], 1, True),
    ({"const": {"result": [False]}}, {"result": [0]}, {"result": [False]}),
    ({"enum": [[{"n": 1}]]}, [{"n": True}], [{"n": 1.0}]),
])
def test_json_constant_equality(schema, bad, good):
    with pytest.raises(SchemaValidationError):
        validate_schema(bad, schema)
    assert validate_schema(good, schema) == good


def test_fixed_and_variadic_tuples():
    schema = tuple[str, int]
    assert validate_schema(["ok", 3], schema) == ["ok", 3]
    for bad in ([False], [False, 3], ["ok", True], ["ok", 3, 4], []):
        with pytest.raises(SchemaValidationError):
            validate_schema(bad, schema)
    text, number = synthesize_mock(schema)
    assert isinstance(text, str) and type(number) is int
    assert synthesize_mock(tuple[()]) == []
    with pytest.raises(SchemaValidationError):
        validate_schema([1], tuple[()])
    assert validate_schema([1, 2], tuple[int, ...]) == [1, 2]
    assert compile_schema(tuple) == {"type": "array"}
    assert compile_schema(typing.Tuple) == {"type": "array"}


@pytest.mark.parametrize("annotation", [tuple[()], typing.Tuple[()]])
@pytest.mark.parametrize("legacy_args", [False, True])
def test_empty_tuple_annotations(annotation, legacy_args, monkeypatch):
    if legacy_args:
        from dispatcher_sdk.workflows import _schema

        monkeypatch.setattr(_schema, "get_args", lambda tp: ((),) if tp is annotation else typing.get_args(tp))
    assert synthesize_mock(annotation) == []
    assert validate_schema([], annotation) == []
    with pytest.raises(SchemaValidationError):
        validate_schema([1], annotation)


def test_step_validates_session_mode_at_definition():
    with pytest.raises(ContractError, match="session_mode"):
        step(session_mode="bogus")(lambda: 1)
    for mode in ["new", "keyed"]:
        assert step(session_mode=mode)(lambda: 1).session_mode == mode


def test_synthetic_commit_lists_only_changed_paths(tmp_path):
    git = GitStore(tmp_path / "repo.git")
    base = git.commit_synthetic(base_sha=None, files={"keep": "a", "edit": "b"}, ticket_id="base", rev=1)
    for index, (files, expected) in enumerate([
        ({"keep": "a"}, ()), ({}, ()), ({"edit": "c", "keep": "a", "new": "d"}, ("edit", "new")),
    ]):
        ref = git.commit_synthetic(base_sha=base.head_sha, files=files, ticket_id="work", rev=index + 1)
        assert ref.changed_paths == git.changed_paths(base.head_sha, ref.head_sha) == expected


def test_deadline_crossed_during_final_replay(tmp_path, monkeypatch):
    from dispatcher_sdk.workflows import engine as engine_module

    clock = SimpleNamespace(time=time.time, monotonic=time.monotonic)
    with closing(WorkflowEngine(tmp_path, enable_dbos=False)) as engine:
        deadline = time.time() + 60
        monkeypatch.setattr(engine_module, "time", clock)

        @workflow(supervision=SupervisionPolicy(supervisor=lambda _: None, deadline=deadline))
        async def flow(ctx):
            clock.time = lambda: deadline
            return "late"

        result = engine.run(flow)
        assert result.status == "failed" and result.error["type"] == "DeadlineExceeded"
