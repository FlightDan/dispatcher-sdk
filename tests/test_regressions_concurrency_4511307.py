"""Regression coverage for the concurrency and state-machine audit at 4511307."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import sqlite3
import threading
import time
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from dispatcher_sdk import AgentApp, Decision, Role, SupervisionPolicy, WorkflowEngine, workflow
from dispatcher_sdk.adapters import CallableAgentAdapter
from dispatcher_sdk.agents import _execution_owner, _lifecycle
from dispatcher_sdk.agents._executor import execute_invocation
from dispatcher_sdk.core.db import DatabaseManager, sdk_kv_meta, wf_effects, wf_runs
from dispatcher_sdk.core.errors import MAX_DB_HANDLE_BYTES, BudgetError, WorkspaceBusyError
from dispatcher_sdk.core.machines import MonotonicFence
from dispatcher_sdk.core._tables import state_trigger_outbox
from dispatcher_sdk.workflows._run_lease import (
    LeaseLostError, acquire_run_lease, heartbeat_run_lease, release_run_lease,
)
from dispatcher_sdk.workflows.contracts import ContractError, WorkflowExecutionError


def _register(engine: WorkflowEngine, run_id: str = "r") -> dict[str, Any]:
    engine.store.create_or_get_run(run_id, "wf", None)
    row, _ = engine.store.register_or_invalidate_ticket(
        run_id=run_id, ticket_id="root/maker", scope_path="root", role="maker",
        instance_key=None, kind="role", reworkable=True, owner_loop_key=None,
        input_digest="input", input_lineage=[], payload={"args": [], "kwargs": {}},
    )
    return row


def _settle(engine: WorkflowEngine, row: dict[str, Any], data: Any) -> dict[str, Any]:
    return engine.store.settle_ticket(
        run_id=row["run_id"], ticket_id=row["ticket_id"], rev=row["current_rev"], role=row["role"],
        instance_key=row["instance_key"], input_digest=row["input_digest"], input_lineage=row["input_lineage"],
        data=data, artifacts={}, git_commit=None, session_id=None, invocation_id="execution",
    )


def test_01_takeover_fences_driver_and_worker_writes(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        row = _register(engine)
        old = acquire_run_lease(engine.store, "r", "old", request_json="null")
        assert old is not None
        with engine.store.using_lease(old):
            assert engine.store.claim_ticket_for_execution("r", row["ticket_id"], 1)
        with engine.db.begin() as conn:
            # The same persisted facts a second process would see after a remote lease expires.
            conn.execute(sa.update(sdk_kv_meta).where(
                sdk_kv_meta.c.namespace == "wf_run_lease", sdk_kv_meta.c.k == "r"
            ).values(v=json.dumps({"owner_id": "old", "host": "remote", "expires_at": 0})))
        new = acquire_run_lease(engine.store, "r", "new", request_json="null")
        assert new is not None and new.driver_epoch > old.driver_epoch
        assert heartbeat_run_lease(engine.store, old) is False
        with engine.store.using_lease(old):
            with pytest.raises(LeaseLostError):
                _settle(engine, row, "obsolete")
            with pytest.raises(LeaseLostError):
                engine.store.update_run_status("r", "succeeded", result="obsolete")
        release_run_lease(engine.store, old)
        assert heartbeat_run_lease(engine.store, new) is True
        assert engine.store.get_snapshot("r", row["ticket_id"], 1) is None
        release_run_lease(engine.store, new)
    finally:
        engine.close()


def test_01_running_driver_exits_when_heartbeat_loses_ownership(tmp_path):
    entered, stopped, release = (threading.Event() for _ in range(3))
    worker = Role("worker")

    def handle(ctx):
        entered.set()
        until = time.monotonic() + 8
        while not ctx._cancel_check() and time.monotonic() < until and not release.wait(0.01):
            pass
        assert ctx._cancel_check()
        stopped.set()
        return "retired"

    @workflow
    async def wf(ctx):
        return (await worker()).data

    engine = WorkflowEngine(tmp_path, handlers={"worker": handle}, enable_dbos=False)
    control = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            old = pool.submit(engine.run, wf, run_id="r")
            try:
                assert entered.wait(8)
                with control.db.begin() as conn:
                    conn.execute(sa.update(sdk_kv_meta).where(
                        sdk_kv_meta.c.namespace == "wf_run_lease", sdk_kv_meta.c.k == "r",
                    ).values(v=json.dumps({"owner_id": "expired", "host": "remote", "expires_at": 0})))
                new = acquire_run_lease(control.store, "r", "new", request_json="null")
                assert new is not None
                assert stopped.wait(8)
                assert old.result(timeout=8).status == "running"
                assert heartbeat_run_lease(control.store, new)
                assert control.store.get_snapshot("r", "root/worker", 1) is None
                release_run_lease(control.store, new)
            finally:
                release.set()
    finally:
        control.close()
        engine.close()


@pytest.mark.parametrize("dbos", [False, True])
def test_02_reopen_signals_worker_and_new_driver_survives_old_release(tmp_path, dbos):
    worker = Role("worker")
    old_entered, old_cancelled, old_leave, new_entered, new_leave = (
        threading.Event() for _ in range(5)
    )

    def handle(ctx, value):
        if value == 1:
            old_entered.set()
            assert ctx._cancel_check is not None
            until = time.monotonic() + 8
            while not ctx._cancel_check() and time.monotonic() < until:
                old_leave.wait(0.01)
            assert ctx._cancel_check()
            old_cancelled.set()
            assert old_leave.wait(8)
        else:
            new_entered.set()
            assert new_leave.wait(8)
        return value

    @workflow
    async def wf(ctx, value):
        return (await worker(value)).data

    engine = WorkflowEngine(tmp_path, handlers={"worker": handle}, enable_dbos=dbos)
    # Reopen through a second engine to exercise the process-wide notification path.
    control = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            try:
                first = pool.submit(engine.run, wf, 1, run_id="r")
                assert old_entered.wait(8)
                assert control.reopen_run("r", request=2)["result"] is None
                assert old_cancelled.wait(2)
                second = pool.submit(engine.run, wf, 2, run_id="r")
                assert new_entered.wait(8)
                old_leave.set()
                retired = first.result(timeout=8)
                assert (retired.status, retired.value) == ("running", None)
                assert control.store.get_run("r")["request"] == 2
                new_leave.set()
                assert second.result(timeout=8).unwrap() == 2
            finally:
                old_leave.set()
                new_leave.set()
        snapshots = engine.store.get_snapshot("r", "root/worker")
        assert snapshots is not None and snapshots["data"] == 2
    finally:
        control.close()
        engine.close()


def test_02_reopen_fences_old_replay_result(tmp_path, monkeypatch):
    @workflow
    async def wf(ctx, value):
        return value

    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    original = engine.store.update_run_status

    def reopen_before_publish(run_id, status, **kwargs):
        if status == "succeeded" and kwargs["result"] == 1:
            engine.reopen_run(run_id, request=2)
        return original(run_id, status, **kwargs)

    monkeypatch.setattr(engine.store, "update_run_status", reopen_before_publish)
    try:
        assert engine.run(wf, 1, run_id="r").status == "running"
        assert engine.store.get_run("r")["result"] is None
        assert engine.run(wf, 2, run_id="r").unwrap() == 2
    finally:
        engine.close()


@pytest.mark.parametrize("entrypoint", ["startup", "execute"])
def test_03_recovery_cas_respects_receipt_committed_after_observation(tmp_path, monkeypatch, entrypoint):
    spec = {"agents": {"maker": {"runtime": {"name": "callable"}}}}
    with AgentApp(spec, state_dir=tmp_path, adapters={"callable": CallableAgentAdapter(lambda r, p: "fresh")}) as app:
        # Create a queued row without scheduling an extra DBOS worker.
        monkeypatch.setattr("dispatcher_sdk.agents.app.enqueue_invocation_isolated", lambda *a, **kw: None)
        invocation = app.invoke("maker")
        iid = invocation.invocation_id
        fence = MonotonicFence(iid)
        app.db.begin_intent(intent_key="effect", fence=fence, step_key="effect")
        recover = app.db.recover_intent

        def competing_receipt(conn, observed):
            # SQLite serializes writers. Share the transaction here to emulate the
            # PostgreSQL schedule in which the receipt wins after the SELECT.
            @contextmanager
            def same_transaction():
                yield conn

            with monkeypatch.context() as mp:
                mp.setattr(app.db, "begin", same_transaction)
                app.db.commit_intent("effect", fence=fence, result={"receipt": True})
            return recover(conn, observed)

        monkeypatch.setattr(app.db, "recover_intent", competing_receipt)
        if entrypoint == "startup":
            assert app.reconcile_startup()["recovery_intents"] == []
            assert app.get_invocation(iid)["state"] == "queued"
        else:
            assert execute_invocation(app, iid) == "fresh"
            assert app.get_invocation(iid)["state"] == "succeeded"
        intent = app.db.get_intent("effect")
        assert intent is not None and (intent.state, intent.result) == ("completed", {"receipt": True})


def test_03_startup_recovery_skips_intent_with_live_owner(tmp_path):
    authorized, release = threading.Event(), threading.Event()

    def handler(_request, port):
        intent = port.prepare_native("test")
        port.authorize_native(intent["intent_key"])
        authorized.set()
        assert release.wait(8)
        port.complete_native(intent["intent_key"], {"ok": True})
        return "ok"

    spec = {"agents": {"maker": {"runtime": {"name": "callable"}}}}
    with AgentApp(spec, state_dir=tmp_path, adapters={"callable": CallableAgentAdapter(handler)}) as app:
        invocation = app.invoke("maker")
        try:
            assert authorized.wait(8)
            assert app.reconcile_startup()["recovery_intents"] == []
            assert invocation.snapshot["state"] == "running"
        finally:
            release.set()
        assert invocation.wait(8) == "ok"


@pytest.mark.parametrize("legacy", [False, True])
def test_03_sqlite_recovery_waits_for_remote_owner_expiry(tmp_path, monkeypatch, legacy):
    spec = {"agents": {"maker": {"runtime": {"name": "callable"}}}}
    with AgentApp(spec, state_dir=tmp_path) as app:
        monkeypatch.setattr("dispatcher_sdk.agents.app.enqueue_invocation_isolated", lambda *a, **kw: None)
        iid = app.invoke("maker").invocation_id
        app.db.begin_intent(intent_key="effect", fence=MonotonicFence(iid), step_key="effect")
        owner = {"host": f"{_execution_owner._HOST}-remote", "pid": 123, "start_ticks": 0}
        ttl = _execution_owner._LEASE_TTL
        now = time.time()
        if not legacy:
            owner.update(owner_id="remote-owner", expires_at=now + ttl)
        with app.db.begin() as conn:
            conn.execute(sa.insert(sdk_kv_meta).values(
                namespace="agent_execution_owner", k=iid, v=json.dumps(owner), updated_at=now,
            ))

        assert app.reconcile_startup()["recovery_intents"] == []
        assert app.db.get_intent("effect").state == "performing"
        assert app.get_invocation(iid)["state"] == "queued"
        if not legacy:
            owner["expires_at"] = now - 1
        with app.db.begin() as conn:
            conn.execute(sa.update(sdk_kv_meta).where(*_execution_owner._owner_key(iid))
                         .values(v=json.dumps(owner), updated_at=now - ttl - 1))

        assert app.reconcile_startup() == {"recovery_intents": ["effect"], "recovered_invocations": [iid]}
        assert app.db.get_intent("effect").state == "recovery_required"
        assert app.get_invocation(iid)["state"] == "recovery_required"


def test_03_sqlite_owner_renews_and_old_cleanup_preserves_successor(tmp_path, monkeypatch):
    monkeypatch.setattr(_execution_owner, "_LEASE_TTL", 0.3)
    db = DatabaseManager(tmp_path, enable_dbos=False)
    key = _execution_owner._owner_key("inv")

    def read_owner():
        with db.connect() as conn:
            raw = conn.scalar(sa.select(sdk_kv_meta.c.v).where(*key))
        return json.loads(raw) if raw is not None else None

    try:
        with _execution_owner.invocation_execution_owner(db, "inv"):
            original = read_owner()
            with pytest.raises(WorkspaceBusyError):
                with _execution_owner.invocation_execution_owner(db, "inv"):
                    pytest.fail("duplicate execution acquired a live lease")
            deadline = time.monotonic() + 4
            while read_owner()["expires_at"] <= original["expires_at"] and time.monotonic() < deadline:
                time.sleep(0.01)
            assert read_owner()["expires_at"] > original["expires_at"]
            successor = {**read_owner(), "owner_id": "successor"}
            with db.begin() as conn:
                conn.execute(sa.update(sdk_kv_meta).where(*key).values(v=json.dumps(successor)))

        assert read_owner() == successor
        with _execution_owner.invocation_execution_owner(db, "inv"):
            assert read_owner()["owner_id"] != successor["owner_id"]
        assert read_owner() is None
    finally:
        db.close()


def test_04_state_trigger_outbox_resumes_and_records_rejection(tmp_path, monkeypatch):
    def spec(include_rejected):
        workers = {"source": {"runtime": {"name": "callable"}}}
        for role in ("target", "removed") if include_rejected else ("target",):
            workers[role] = {
                "runtime": {"name": "callable"}, "lifetime": "service",
                "trigger": {"mode": "state", "events": ["source.succeeded"], "session_key": "state-test"},
            }
        return {"agents": workers}

    adapters = {"callable": CallableAgentAdapter(lambda req, _port: {1: "yes"} if req.input == "yes" else req.input)}
    with AgentApp(spec(True), state_dir=tmp_path, adapters=adapters) as app:
        with monkeypatch.context() as mp:
            mp.setattr(_lifecycle, "dispatch_state_triggers", lambda *args: None)
            source = app.invoke("source", "yes")
            assert source.wait(8) == {"1": "yes"}
        with app.db.connect() as conn:
            assert conn.execute(sa.select(state_trigger_outbox.c.state)).scalars().all() == ["pending", "pending"]

    with AgentApp(spec(False), state_dir=tmp_path, adapters=adapters) as app:
        _lifecycle.dispatch_state_triggers(app)
        with app.db.connect() as conn:
            rows = {r.target_role: r for r in conn.execute(sa.select(state_trigger_outbox))}
        assert rows["target"].state == "delivered"
        assert rows["removed"].state == "rejected" and "removed" in rows["removed"].error_json
        targets = app.list_invocations(agent="target")
        assert [row["invocation_id"] for row in targets] == [rows["target"].target_invocation_id]
        assert app.wait(rows["target"].target_invocation_id, timeout=8)["output"] == {"1": "yes"}


@pytest.mark.parametrize("close_early", [False, True])
def test_04_state_trigger_retries_transient_failure_until_delivered_or_closed(tmp_path, monkeypatch, close_early):
    spec = {"agents": {
        "source": {"runtime": {"name": "callable"}},
        "target": {"runtime": {"name": "callable"}, "lifetime": "service",
                   "trigger": {"mode": "state", "events": ["source.succeeded"], "session_key": "retry"}},
    }}
    attempted, allow_delivery = threading.Event(), threading.Event()
    adapters = {"callable": CallableAgentAdapter(lambda req, _port: req.input)}
    with AgentApp(spec, state_dir=tmp_path, adapters=adapters) as app:
        invoke = app.invoke

        def transient(role, *args, **kwargs):
            if role == "target" and not allow_delivery.is_set():
                attempted.set()
                raise BudgetError("transient admission failure")
            return invoke(role, *args, **kwargs)

        monkeypatch.setattr(app, "invoke", transient)
        assert app._state_trigger_retry._thread is None
        assert app.invoke("source", "event").wait(8) == "event"
        assert attempted.wait(8)
        deadline = time.monotonic() + 8
        retry = app._state_trigger_retry
        while retry._thread is None and time.monotonic() < deadline:
            time.sleep(0.01)
        thread = retry._thread
        assert thread is not None
        if close_early:
            app.close()
            assert not thread.is_alive() and retry._thread is None
            with sqlite3.connect(tmp_path / "state.sqlite3") as conn:
                assert conn.execute("SELECT state FROM state_trigger_outbox").fetchone() == ("pending",)
            return

        allow_delivery.set()
        thread.join(timeout=8)
        assert not thread.is_alive() and retry._thread is None
        with app.db.connect() as conn:
            row = conn.execute(sa.select(state_trigger_outbox)).one()
        assert row.state == "delivered" and row.error_json is None
        assert [inv["invocation_id"] for inv in app.list_invocations(agent="target")] == [row.target_invocation_id]
        assert app.wait(row.target_invocation_id, timeout=8)["output"] == "event"


def test_05_cancel_wins_against_publishing_result(tmp_path, monkeypatch):
    @workflow
    async def wf(ctx):
        return "success"

    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    original = engine.store.update_run_status

    def cancel_before_publish(run_id, status, **kwargs):
        if status == "succeeded":
            engine.cancel_run(run_id)
        return original(run_id, status, **kwargs)

    monkeypatch.setattr(engine.store, "update_run_status", cancel_before_publish)
    try:
        run = engine.run(wf, run_id="r")
        assert (run.status, run.value) == ("cancelled", None)
        assert not [event for event in run.trace_events() if event["event_type"] == "run_finished"]
    finally:
        engine.close()


def test_06_and_07_stage_reopen_clears_result_and_convergence_fields(tmp_path):
    maker, review = Role("maker"), Role("review")

    @workflow
    async def wf(ctx, request):
        for turn in ctx.converge("loop"):
            item = await maker(request)
            if await turn.decide(review, item):
                return item.data

    engine = WorkflowEngine(tmp_path, enable_dbos=False, handlers={"maker": lambda ctx, x: x, "review": lambda ctx, x: Decision.ok()})
    try:
        assert engine.run(wf, 1, run_id="r").unwrap() == 1
        loop_key = "root/converge:loop"
        old_loop = engine.store.get_or_create_loop("r", loop_key)
        assert old_loop["state"] == "converged" and old_loop["input_digest"] is not None
        reopened = engine.reopen_run("r", request=2, reset_stage="maker")
        assert reopened["result"] is engine.store.get_run("r")["result"] is None
        active = engine.store.get_or_create_loop("r", loop_key)
        assert (active["state"], active["current_round"], active["converged_round"], active["input_digest"]) == (
            "active", 2, None, None,
        )
        assert engine.run(wf, 2, run_id="r").unwrap() == 2
    finally:
        engine.close()


@pytest.mark.parametrize("action", ["settle", "release", "cancel", "reopen"])
def test_08_postgresql_run_lock_precedes_child_statements(tmp_path, monkeypatch, action):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        ticket = _register(engine)
        engine.store.open_wait("r", "gate")
        statements = []
        begin = engine.db.begin

        class PgRecordingConnection:
            dialect = postgresql.dialect()

            def __init__(self, connection):
                self.connection = connection

            def execute(self, stmt):
                statements.append(str(stmt.compile(dialect=self.dialect)))
                return self.connection.execute(stmt)

        @contextmanager
        def record():
            with begin() as conn:
                yield PgRecordingConnection(conn)

        monkeypatch.setattr(engine.db, "begin", record)
        actions = {
            "settle": lambda: _settle(engine, ticket, 1),
            "release": lambda: engine.release_wait("r", "gate"),
            "cancel": lambda: engine.cancel_run("r"),
            "reopen": lambda: engine.reopen_run("r", reset_stage="maker"),
        }
        actions[action]()
        assert "FROM wf_runs" in statements[0] and "FOR UPDATE" in statements[0]
        assert any("wf_tickets" in stmt or "wf_waits" in stmt for stmt in statements[1:])
    finally:
        engine.close()


def test_08_cancel_and_settle_serialize_across_sqlite_stores(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    control = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            for index in range(12):
                run_id = f"race-{index}"
                ticket = _register(engine, run_id)
                assert engine.store.claim_ticket_for_execution(run_id, ticket["ticket_id"], 1)
                start = threading.Barrier(2, timeout=8)

                def settle():
                    start.wait()
                    try:
                        _settle(engine, ticket, index)
                    except WorkflowExecutionError as exc:
                        assert exc.error_type == "Cancelled"
                        return False
                    return True

                def cancel():
                    start.wait()
                    return control.cancel_run(run_id)

                settlement, cancellation = pool.submit(settle), pool.submit(cancel)
                settled = settlement.result(timeout=8)
                assert cancellation.result(timeout=8)["status"] == "cancelled"
                row = engine.store.list_tickets(run_id)[0]
                snapshot = engine.store.get_snapshot(run_id, ticket["ticket_id"], 1)
                if settled:
                    assert row["state"] == "settled" and snapshot["data"] == index
                else:
                    assert row["state"] == "cancelled" and snapshot is None
    finally:
        control.close()
        engine.close()


def test_09_return_snapshot_is_consistent_across_wait_release(tmp_path, monkeypatch):
    worker = Role("worker")

    def fail(_ctx):
        raise RuntimeError("wait for the gate")

    @workflow(supervision=SupervisionPolicy(supervisor=lambda incident: Decision.wait("gate")))
    async def wf(ctx):
        return (await worker()).data

    engine = WorkflowEngine(tmp_path, enable_dbos=False, handlers={"worker": fail})
    control = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        snapshot = engine.store.run_snapshot

        with ThreadPoolExecutor(max_workers=1) as pool:
            def release_after_query(run_id):
                row = snapshot(run_id)
                assert pool.submit(control.release_wait, run_id, "gate").result(timeout=8)
                return row

            monkeypatch.setattr(engine.store, "run_snapshot", release_after_query)
            handle = engine.run(wf, run_id="r")
        assert handle.status == handle.application_state["status"] == "waiting"
        assert handle.application_state["open_waits"] == ["gate"]
        monkeypatch.setattr(engine.store, "run_snapshot", snapshot)
        assert engine.application_state_summary("r")["status"] == "running"
    finally:
        control.close()
        engine.close()


def test_09_postgresql_snapshot_sql_casts_union_sort_value_to_float(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    statements = []

    def record_statement(_conn, stmt, *_args):
        statements.append(str(stmt.compile(dialect=postgresql.dialect())))

    try:
        _register(engine)
        engine.store.open_wait("r", "gate")
        sa.event.listen(engine.db.engine, "before_execute", record_statement)
        assert engine.application_state_summary("r")["open_waits"] == ["gate"]
        assert len(statements) == 1
        assert "CAST(" in statements[0] and "AS FLOAT) AS created" in statements[0]
        assert "UNION ALL" in statements[0] and "wf_waits.created_at" in statements[0]
    finally:
        engine.close()


def test_10_waive_allocates_new_snapshot_and_invalidates_downstream(tmp_path):
    maker = Role("maker", reworkable=True)
    downstream, review = Role("downstream"), Role("review")
    history = []

    @workflow
    async def wf(ctx, request):
        for turn in ctx.converge("check"):
            item = await maker(request)
            derived = await downstream(item)
            if await turn.decide(review, derived):
                return derived.data

    def derive(ctx, item):
        history.append(item.data)
        return item.data

    engine = WorkflowEngine(tmp_path, enable_dbos=False, handlers={
        "maker": lambda ctx, x: x,
        "downstream": derive,
        "review": lambda ctx, x: Decision.waive(target="maker", fallback_data=0),
    })
    try:
        result = engine.run(wf, 1, run_id="r")
        assert result.unwrap() == 0 and history == [1, 0]
        maker_ticket = next(t for t in engine.store.list_tickets("r") if t["role"] == "maker")
        old = engine.store.get_snapshot("r", maker_ticket["ticket_id"], 1)
        new = engine.store.get_snapshot("r", maker_ticket["ticket_id"], 2)
        assert (old["data"], old["waived"], new["data"], new["waived"]) == (1, False, 0, True)
        assert engine.store.get_or_create_loop("r", "root/converge:check")["state"] == "converged"
    finally:
        engine.close()


def test_10_snapshot_replay_is_idempotent_and_conflicts_roll_back(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        ticket = _register(engine)
        first = _settle(engine, ticket, {"result": [1]})
        assert first == _settle(engine, ticket, {"result": [1]})
        with pytest.raises(ContractError, match="immutable snapshot"):
            _settle(engine, ticket, {"result": [2]})
        assert engine.store.get_snapshot("r", ticket["ticket_id"], 1) == first
        assert len([e for e in engine.store.trace_events("r") if e["event_type"] == "ticket_settled"]) == 1
    finally:
        engine.close()


def test_11_result_and_trace_commit_together(tmp_path, monkeypatch):
    @workflow
    async def wf(ctx, result):
        return result

    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        trace = engine.store._append_trace

        def fail_trace(conn, run_id, event, **kwargs):
            if event == "run_finished":
                raise RuntimeError("trace unavailable")
            trace(conn, run_id, event, **kwargs)

        monkeypatch.setattr(engine.store, "_append_trace", fail_trace)
        with pytest.raises(Exception, match="trace unavailable"):
            engine.run(wf, "ok", run_id="r")
        assert engine.store.get_run("r")["status"] == "running"
        assert engine.store.trace_events("r") == []
        monkeypatch.setattr(engine.store, "_append_trace", trace)
        assert engine.run(wf, "ok", run_id="r").unwrap() == "ok"
        assert [event["payload"]["status"] for event in engine.store.trace_events("r")] == ["succeeded"]

        @workflow
        async def oversized(ctx):
            return "x" * MAX_DB_HANDLE_BYTES

        failed = engine.run(oversized, run_id="large")
        assert (failed.status, failed.value) == ("failed", None)
        assert [(event["event_type"], event["payload"]["status"]) for event in failed.trace_events()] == [
            ("run_finished", "failed"),
        ]
    finally:
        engine.close()


def test_old_sqlite_schema_backfills_reopen_epoch(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    dirty_epochs = {
        "float": "3.5", "float-string": '"3.5"', "int-string": '"7"', "negative": "-1",
        "out-of-range": str(2**63), "bool": "true", "malformed": "{bad json",
    }
    try:
        _register(engine)
        engine.store.put_effect("r", "__reopen_epoch__", 7)
        for run_id in (*dirty_epochs, "missing"):
            engine.store.create_or_get_run(run_id, "wf", None)
        with engine.db.begin() as conn:
            conn.execute(sa.insert(wf_effects), [
                {"run_id": run_id, "effect_key": "__reopen_epoch__", "value_json": raw, "created_at": 1.0}
                for run_id, raw in dirty_epochs.items()
            ])
    finally:
        engine.close()

    with sqlite3.connect(tmp_path / "state.sqlite3") as conn:
        for name in ("driver_owner", "driver_epoch", "reopen_epoch"):
            conn.execute(f"ALTER TABLE wf_runs DROP COLUMN {name}")
        conn.execute("DROP TABLE state_trigger_outbox")

    for _ in range(2):
        db = DatabaseManager(tmp_path, enable_dbos=False)
        try:
            with db.connect() as conn:
                rows = conn.execute(sa.select(wf_runs.c.run_id, wf_runs.c.driver_owner,
                                              wf_runs.c.driver_epoch, wf_runs.c.reopen_epoch)).all()
                assert {row.run_id: row.reopen_epoch for row in rows} == {"r": 7, **dict.fromkeys(dirty_epochs, 0), "missing": 0}
                assert all(row.driver_owner is None and row.driver_epoch == 0 for row in rows)
                assert sa.inspect(conn).has_table(state_trigger_outbox.name)
        finally:
            db.close()
