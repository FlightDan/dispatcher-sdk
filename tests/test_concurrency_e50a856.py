"""Boundary regressions for the e50a856 audit, including real process restarts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
import sqlalchemy as sa

from dispatcher_sdk import (
    AgentApp, AgentRecoveryPolicy, BlobStore, CallableAgentAdapter, ContractError, GitStore,
    HeadlessCLIAdapter, RecoveryOutcome, RetryAuthorization, Role, WorkflowEngine, WorkspaceBusyError,
    current_operation_key, workflow,
)
from dispatcher_sdk.agents import app as app_module
from dispatcher_sdk.agents._lifecycle import acquire_session_guard, validate_and_prepare_invoke_tx
from dispatcher_sdk.agents._session_store import _load_session_messages, _save_session_messages
from dispatcher_sdk.agents.permissions import PermissionJournal
from dispatcher_sdk.core.budget import AdmissionController, BudgetLedger, BudgetSpec
from dispatcher_sdk.core.db import DatabaseManager, sdk_intents, sdk_invocations, sdk_mailbox
from dispatcher_sdk.core.workspace_guard import acquire_workspace_lock
from dispatcher_sdk.workflows._supervision import reconcile_interrupted_tickets


def _cli(path):
    return HeadlessCLIAdapter(executable=sys.executable, args_template=(str(path),), runtime_name="cli")


def _run_native(path, direct, crash=False, reconciler=None):
    cli = _cli(path / "count.py")
    if direct:
        role = Role("cli")
        @workflow
        async def wf(ctx):
            return (await role("one")).data
        engine = WorkflowEngine(path / "state", adapter=cli, enable_dbos=False, reconciler=reconciler)
        db = engine.db
    else:
        app = AgentApp({"agents": {"worker": {"runtime": {"name": "cli"}}}},
                       state_dir=path / "state", adapters={"cli": cli}, reconciler=reconciler)
        db = app.db
    if crash:
        commit = db.commit_intent
        def crash_after_receipt(*args, **kwargs):
            if crash != "before_receipt":
                commit(*args, **kwargs)
            os._exit(37)
        db.commit_intent = crash_after_receipt
    if direct:
        try:
            return engine.run(wf, run_id="one").value
        finally:
            engine.close()
    try:
        invocation = app.invoke("worker", "one", request_id="one")
        return invocation.wait(timeout=20, cancel_on_timeout=False)
    finally:
        app.close()


@pytest.mark.parametrize("direct", [False, True], ids=["F01-AgentApp", "F03-direct"])
def test_native_crash_after_completed_receipt(tmp_path, direct):
    marker = tmp_path / "calls"
    (tmp_path / "count.py").write_text(
        f"from pathlib import Path\nwith Path({str(marker)!r}).open('a') as f: f.write('called\\n')\nprint('result')\n")
    worker = multiprocessing.get_context("spawn").Process(target=_run_native, args=(tmp_path, direct, True))
    worker.start()
    worker.join(30)
    assert worker.exitcode == 37
    assert _run_native(tmp_path, direct) == "result"
    assert marker.read_text().splitlines() == ["called"]


def _effect_crash(path):
    @workflow
    async def effect_work(ctx):
        def perform():
            (path / "receipt").write_text(current_operation_key())
            os._exit(29)
        return ctx.effect("charge", perform)
    WorkflowEngine(path / "state", enable_dbos=False).run(effect_work, run_id="payment")


def test_f04_reconcile_after_process_died_in_effect(tmp_path):
    worker = multiprocessing.get_context("spawn").Process(target=_effect_crash, args=(tmp_path,))
    worker.start()
    worker.join(20)
    assert worker.exitcode == 29
    @workflow
    async def effect_work(ctx):
        return ctx.effect("charge", lambda: pytest.fail("the confirmed charge ran twice"))
    eng = WorkflowEngine(tmp_path / "state", enable_dbos=False)
    try:
        assert eng.run(effect_work, run_id="payment").status == "parked_action_required"
        seen = []
        def reconcile(op):
            assert op.key == (tmp_path / "receipt").read_text()
            seen.append(op.generation)
            return RecoveryOutcome("succeeded", 17)
        eng.reconciler = reconcile
        assert eng.run(effect_work, run_id="payment").value == 17
        assert eng.run(effect_work, run_id="payment").value == 17
        assert len(seen) == 1
    finally:
        eng.close()


def test_fallback_receipt_and_verified_retry_use_same_effect_key(tmp_path):
    calls = []
    def answer(req, port):
        calls.append((req.agent, req.input["task"]))
        if req.agent == "review":
            return {"action": "request_receipt"}
        return {"action": "retry", "evidence_id": "reservation-17"}

    spec = {"agents": {role: {"runtime": {"name": "callable"}} for role in ("review", "source")}}
    with AgentApp(spec, state_dir=tmp_path / "agents", adapters={"callable": CallableAgentAdapter(answer)}) as app:
        def verify(op, decision):
            assert decision["evidence_id"] == "reservation-17"
            return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, "not_executed"))
        policy = AgentRecoveryPolicy(app.agent("review"), verify, original_agent=lambda op: app.agent("source"))
        eng = WorkflowEngine(tmp_path / "wf", enable_dbos=False, reconciler=policy)
        ran = []
        @workflow
        async def wf(ctx):
            def effect():
                ran.append(current_operation_key())
                return "accepted"
            return ctx.effect("payment", effect)
        try:
            eng.store.create_or_get_run("one", "wf", None)
            eng.store.claim_effect("one", "root:payment", "prior")
            assert eng.run(wf, run_id="one").value == "accepted"
            assert ran == ['["one","root:payment"]']
            assert calls == [("review", "decide_recovery"), ("source", "provide_existing_receipt")]
        finally:
            eng.close()


def test_f02_freeze_targets_and_rollback(tmp_path, monkeypatch):
    app = AgentApp({"agents": {"role": {}}}, state_dir=tmp_path)
    eng = WorkflowEngine(tmp_path, agent_app=app, enable_dbos=False)
    monkeypatch.setattr(app_module, "enqueue_invocation_isolated", lambda *a, **kw: None)
    try:
        eng.store.create_or_get_run("r", "wf", None)
        old = app.invoke("role", "old", root_run_id="r")
        signalled = []
        def reopen_and_submit(iid):
            signalled.append(iid)
            eng.reopen_run("r", allow_cancelled=True)
            app.invoke("role", "new", root_run_id="r")
        monkeypatch.setattr(app, "_signal_cancel", reopen_and_submit)
        with pytest.raises(ValueError):
            with eng.store.transaction():
                eng.cancel_run("r")
                raise ValueError("rollback")
        assert not signalled and not app.get_invocation(old.invocation_id)["cancel_requested"]
        eng.cancel_run("r")
        assert signalled == [old.invocation_id]
        rows = app.list_invocations()
        assert len(rows) == 2
        assert [r["input"] for r in rows if r["cancel_requested"]] == ["old"]
    finally:
        eng.close()
        app.close()


def test_f05_takeover_during_real_handler(tmp_path):
    entered, release = threading.Event(), threading.Event()
    def run(req, port):
        entered.set()
        assert release.wait(15)
        return 1
    with AgentApp({"agents": {"w": {"runtime": {"name": "callable"}}}}, state_dir=tmp_path,
                  adapters={"callable": CallableAgentAdapter(run)}) as app:
        eng = WorkflowEngine(tmp_path, enable_dbos=False)
        try:
            eng.store.create_or_get_run("r", "wf", None)
            inv = app.invoke("w", "go", root_run_id="r")
            assert entered.wait(10)
            reconcile_interrupted_tickets(eng, "r")
            assert eng.store.get_run("r")["parked_report"]["invocation_ids"] == [inv.invocation_id]
            row = app.get_invocation(inv.invocation_id)
            assert row["state"] == "running" and row["cancel_requested"]
            release.set()
            with pytest.raises(Exception, match="cancel"):
                inv.wait(timeout=10)
            assert app.get_invocation(inv.invocation_id)["state"] == "cancelled"
        finally:
            release.set()
            eng.close()


def _session_worker(path, name, entered, release):
    db = DatabaseManager(path, enable_dbos=False)
    app = SimpleNamespace(db=db, admission=AdmissionController(memory_capacity_bytes=None, app_concurrency=4))
    try:
        with acquire_session_guard(app, "same", invocation_id=name, ancestors=(), deadline=time.time()+20,
                                   cancel_check=lambda: False):
            prior = _load_session_messages(db, session_id="same", agent="w", round_key=name)
            entered.set()
            assert release.wait(10)
            _save_session_messages(db, session_id="same", agent="w", messages=[*prior, {"content": name}])
    finally:
        db.close()


def test_f07_cross_process_turns_commit_both_histories(tmp_path):
    from dispatcher_sdk.core.db import sdk_sessions
    ctx = multiprocessing.get_context("spawn")
    a_enter, b_enter, a_release, b_release = [ctx.Event() for _ in range(4)]
    a = ctx.Process(target=_session_worker, args=(tmp_path, "A", a_enter, a_release))
    b = ctx.Process(target=_session_worker, args=(tmp_path, "B", b_enter, b_release))
    a.start()
    assert a_enter.wait(10)
    b.start()
    assert not b_enter.wait(1)
    a_release.set()
    assert b_enter.wait(10)
    b_release.set()
    a.join(10)
    b.join(10)
    assert a.exitcode == b.exitcode == 0
    db = DatabaseManager(tmp_path, enable_dbos=False)
    try:
        with db.connect() as conn:
            assert conn.scalar(sa.select(sdk_sessions.c.messages_json)) == [{"content": "A"}, {"content": "B"}]
    finally:
        db.close()


def test_f08_publication_and_committed_snapshot_survive_stale_gc(tmp_path):
    eng = WorkflowEngine(tmp_path, enable_dbos=False)
    blobs = eng.blobs
    stale = eng.store.live_blob_digests()
    try:
        with blobs.catalog.publication() as owner:
            artifact = blobs.put_text("published", name="report")
            assert eng.gc_blobs() == 0
            eng.store.create_or_get_run("r", "wf", None)
            row, _ = eng.store.register_or_invalidate_ticket(
                run_id="r", ticket_id="t", scope_path="root", role="w", instance_key=None,
                kind="role", reworkable=True, owner_loop_key=None, input_digest="1", input_lineage=[], payload={})
            eng.store.settle_ticket(run_id="r", ticket_id="t", rev=row["current_rev"], role="w", instance_key=None,
                                    input_digest="1", input_lineage=[], data=1, artifacts={"report": artifact.to_dict()},
                                    git_commit=None, session_id=None, invocation_id="i")
            blobs.catalog.release(owner)
        with pytest.raises(ContractError):
            blobs.gc(stale)
        with pytest.raises(WorkspaceBusyError), BlobStore(blobs.root).offline_maintenance():
            pass
        assert eng.gc_blobs() == 0 and artifact.read_text() == "published"
    finally:
        eng.close()
    unused = blobs.put_text("discard", name="unused")
    with blobs.offline_maintenance():
        assert blobs.gc({artifact.sha256}) == 1
    assert not blobs.exists(unused.sha256)


def test_f09_replace_pending_delivers_cancelled_subscription(tmp_path, monkeypatch):
    import dispatcher_sdk.agents._lifecycle as lifecycle
    spec = {"agents": {
        "w": {"runtime": {"name": "callable"}, "mailbox": {"policy": "replace_pending"}},
        "observer": {"runtime": {"name": "callable"}, "lifetime": "service",
                     "trigger": {"mode": "state", "events": ["w.cancelled"], "session_key": "audit"}},
    }}
    with AgentApp(spec, state_dir=tmp_path, adapters={"callable": CallableAgentAdapter(lambda req, _: req.input)}) as app:
        with monkeypatch.context() as patch:
            patch.setattr(app_module, "enqueue_invocation_isolated", lambda *args, **kwargs: None)
            first = app.invoke("w", 1)
        second = app.invoke("w", 2)
        assert second.wait(timeout=10) == 2
        event, = app.list_invocations(agent="observer")
        assert app.wait(event["invocation_id"], timeout=10)["source_invocation_id"] == first.invocation_id


def test_f10_delivery_leaves_transaction_and_excludes_second_consumer(tmp_path):
    eng = WorkflowEngine(tmp_path, enable_dbos=False)
    other = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        eng.store.create_or_get_run("r", "wf", None)
        with eng.db.begin() as conn:
            conn.execute(sa.insert(sdk_mailbox).values(msg_id="m", target_key="stall_notification", run_id="r",
                         invocation_id="i", payload_json={"v": 1}, state="pending", created_at=time.time()))
        seen = []
        def consume(msg_id, body):
            seen.append((msg_id, body))
            with ThreadPoolExecutor(1) as pool:
                assert pool.submit(other.store.deliver_notifications, "r", lambda _: pytest.fail("double delivery")).result(4) == 0
                pool.submit(eng.store.open_wait, "r", "nested").result(4)
        assert eng.store.deliver_notifications("r", consume, with_message_id=True) == 1
        assert seen == [("m", {"v": 1})]
    finally:
        eng.close()
        other.close()


def test_f11_import_returns_source_commit_after_competing_ref_update(tmp_path, monkeypatch):
    source = GitStore(tmp_path / "source.git")
    files = tmp_path / "files"
    files.mkdir()
    (files / "version").write_text("one")
    v1 = source.import_directory(files, ref_name="refs/heads/first")
    (files / "version").write_text("two")
    v2 = source.import_directory(files, parent_sha=v1.head_sha, ref_name="refs/heads/second")
    dest = GitStore(tmp_path / "other.git")
    entered, release = threading.Event(), threading.Event()
    git = dest._run_git
    def pause_after_fetch(args, **kwargs):
        result = git(args, **kwargs)
        if args[0] == "fetch" and args[-1].endswith(":refs/sdk/base"):
            entered.set()
            assert release.wait(10)
        return result
    monkeypatch.setattr(dest, "_run_git", pause_after_fetch)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(dest.import_repo, source.repo_path, ref="refs/heads/first")
        try:
            assert entered.wait(10)
            second = GitStore(dest.repo_path).import_repo(source.repo_path, ref="refs/heads/second")
        finally:
            release.set()
        assert (first.result().head_sha, second.head_sha) == (v1.head_sha, v2.head_sha)


def test_f12_two_initializers_publish_one_identity(tmp_path, monkeypatch):
    import dispatcher_sdk.workspace.git_store as module
    path = tmp_path / "repo.git"
    GitStore(path)
    (path / "sdk-repo-id").unlink()
    publish = module.publish_exclusive
    both = threading.Barrier(2)
    def simultaneous(dest, data):
        both.wait(4)
        publish(dest, data)
    monkeypatch.setattr(module, "publish_exclusive", simultaneous)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(GitStore, [path, path]))
    assert results[0].repo_id == results[1].repo_id == (path / "sdk-repo-id").read_text().strip()


def test_f13_routes_survive_close_and_dispatch_old_queue_arguments(tmp_path, monkeypatch):
    from dispatcher_sdk.agents.app import _agent_invocation_wf
    spec = {"agents": {"w": {"runtime": {"name": "callable"}}}}
    def open_app(key, output):
        return AgentApp(spec, state_dir=tmp_path, application_key=key,
                        adapters={"callable": CallableAgentAdapter(lambda req, _: output)})
    with open_app("", "default") as first, open_app("other", "distinct") as other:
        with open_app("", "successor") as sibling:
            assert sibling.ask("w", 1, timeout=5) == "successor"
        assert first.ask("w", 2, timeout=5) == "default"
        assert other.ask("w", 3, timeout=5) == "distinct"
        monkeypatch.setattr(app_module, "enqueue_invocation_isolated", lambda *args, **kwargs: None)
        inv = first.invoke("w", 4)
        assert _agent_invocation_wf(first.db.target.url, inv.invocation_id) == "default"


def _die_before_marker_link(ws):
    from dispatcher_sdk.core import _atomic_file
    _atomic_file.os.link = lambda *args, **kwargs: os._exit(33)
    acquire_workspace_lock(ws, state_dir=ws, invocation_id="old")


@pytest.mark.skipif(os.name == "nt", reason="POSIX link publication window")
def test_f15_owner_crash_leaves_marker_acquirable(tmp_path):
    proc = multiprocessing.get_context("spawn").Process(target=_die_before_marker_link, args=(tmp_path,))
    proc.start()
    proc.join(10)
    assert proc.exitcode == 33 and not (tmp_path / ".AgentAppinfo").exists()
    new = acquire_workspace_lock(tmp_path, state_dir=tmp_path, invocation_id="successor")
    new.release()


@pytest.fixture
def pg_database(tmp_path):
    url = os.environ.get("DISPATCHER_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("set DISPATCHER_TEST_POSTGRES_URL to an isolated PostgreSQL test database")
    db = DatabaseManager(tmp_path, database_url=url, enable_dbos=False)
    try:
        yield db
    finally:
        db.close()


def test_f06_postgresql_budget_rows_and_meter_progress(pg_database):
    db = pg_database
    ledger = BudgetLedger(db)
    parent = uuid4().hex
    ledger.initialize_scope(scope_id=parent, root_run_id=parent, configured=BudgetSpec())
    with ThreadPoolExecutor(1) as pool:
        with db.begin() as submit:
            submit.exec_driver_sql("SET LOCAL statement_timeout='8s'")
            ledger.initialize_scope(scope_id=uuid4().hex, root_run_id=parent, parent_scope_id=parent,
                                    configured=BudgetSpec(), conn=submit)
            waiting = threading.Event()
            def meter():
                with db.begin() as conn:
                    conn.exec_driver_sql("SET LOCAL statement_timeout='8s'")
                    pid = conn.scalar(sa.text("SELECT pg_backend_pid()"))
                    pid_list.append(pid)
                    waiting.set()
                    ledger.charge(parent, model_turns=1, conn=conn)
            pid_list = []
            result = pool.submit(meter)
            assert waiting.wait(3)
            until = time.monotonic() + 4
            with db.connect() as observer:
                while time.monotonic() < until:
                    if observer.scalar(sa.text("SELECT cardinality(pg_blocking_pids(:pid))"), {"pid": pid_list[0]}):
                        break
                    time.sleep(0.01)
                else:
                    pytest.fail("meter never reached the PostgreSQL budget lock")
            ledger.charge(parent, agent_calls=1, conn=submit)
        result.result(5)
    used = ledger.snapshot(parent)["used"]
    assert used["agent_calls"] == used["model_turns"] == 1


def test_f14_postgresql_empty_reject_mailbox(pg_database):
    db = pg_database
    role = "role_" + uuid4().hex
    app = SimpleNamespace(permissions=PermissionJournal(db), application_key="")
    with db.begin() as conn:
        app.permissions.assert_allowed_in_tx(conn, role)
    gate = threading.Barrier(2)
    def submit(_):
        try:
            with db.begin() as conn:
                conn.exec_driver_sql("SET LOCAL statement_timeout='7s'")
                gate.wait(3)
                validate_and_prepare_invoke_tx(app, conn, role=role, parent_invocation_id=None,
                                              mb_policy="reject", now=time.time())
                conn.execute(sa.insert(sdk_invocations).values(invocation_id=uuid4().hex, run_id=role, agent=role,
                             state="queued", input_json="null", artifacts_json={}, metadata_json={},
                             cancel_requested=0, deadline=time.time()+10, created_at=time.time(), updated_at=time.time()))
            return "accepted"
        except WorkspaceBusyError:
            return "rejected"
    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(submit, range(2))) == ["accepted", "rejected"]


@pytest.mark.parametrize("basis", ["not_executed", "external_idempotency"])
def test_native_retry_is_bound_to_evidence_generation(tmp_path, basis):
    from dispatcher_sdk.agents._native_receipts import replay_native
    from dispatcher_sdk.core.errors import RecoveryRequiredError
    from dispatcher_sdk.core.machines import MonotonicFence

    db = DatabaseManager(tmp_path, enable_dbos=False)
    fence = MonotonicFence("native")
    try:
        db.begin_intent(intent_key="key", fence=fence, step_key="step")
        db.abort_intent_prelaunch("key", fence=fence, prelaunch_proven=False)
        def stale(op):
            return RecoveryOutcome("retry", RetryAuthorization(op.key, "old", basis))
        with pytest.raises(RecoveryRequiredError):
            replay_native(db, "key", "run", stale)
        assert db.get_intent("key").state == "recovery_required"
        def verified(op):
            return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, basis))
        assert replay_native(db, "key", "run", verified) is None
        assert db.get_intent("key").state == "retry_authorized"
        with pytest.raises(RecoveryRequiredError):
            db.begin_intent(intent_key="key", fence=fence, step_key="step")
        result = db.begin_intent(intent_key="key", fence=fence.next_fence(), step_key="step")
        assert result.state == "performing" and result.payload["retry_basis"] == basis
        with pytest.raises(RecoveryRequiredError):
            db.begin_intent(intent_key="key", fence=fence.next_fence(), step_key="step")
    finally:
        db.close()


def test_legacy_exit_code_requires_receipt_and_preserves_original(tmp_path):
    from dispatcher_sdk.agents._native_receipts import replay_native
    from dispatcher_sdk.agents.ports import RuntimeResult
    from dispatcher_sdk.core.errors import RecoveryRequiredError
    from dispatcher_sdk.core.machines import MonotonicFence

    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        fence = MonotonicFence("i")
        engine.db.begin_intent(intent_key="old", step_key="cli", fence=fence)
        engine.db.commit_intent("old", fence=fence, result={"returncode": 0})
        def retry(op):
            return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, "external_idempotency"))
        for callback in (None, retry):
            with pytest.raises(RecoveryRequiredError):
                replay_native(engine.db, "old", "r", callback)
        actual = RuntimeResult("r" * 24000, session_id="original", metadata={"returncode": 0})
        engine.resolve_native("old", RecoveryOutcome("succeeded", actual))
        assert replay_native(engine.db, "old", "r", None) == actual
        assert engine.db.get_intent("old").result == {"returncode": 0}
    finally:
        engine.close()


def test_upgrade_quarantines_prejournal_work_and_preserves_cached_effect(tmp_path):
    from dispatcher_sdk.core.errors import RecoveryRequiredError
    from dispatcher_sdk.recovery import direct_invocation_id
    from dispatcher_sdk.workflows._runtime_bridge import DirectWorkflowHostPort

    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    engine.store.create_or_get_run("r", "wf", None)
    engine.store.put_effect("r", "root:paid", 17)
    engine.store.register_or_invalidate_ticket(run_id="r", ticket_id="t", scope_path="root", role="cli",
        instance_key=None, kind="role", reworkable=False, owner_loop_key=None, input_digest="input",
        input_lineage=[], payload={"args": [], "kwargs": {}})
    engine.store.set_ticket_state("r", "t", "running")
    with engine.db.begin() as conn:
        conn.exec_driver_sql("DROP TABLE wf_effect_claims")
        conn.exec_driver_sql("ALTER TABLE sdk_mailbox DROP COLUMN claim_token")
        conn.exec_driver_sql("ALTER TABLE sdk_invocations DROP COLUMN application_key")
    engine.close()
    upgraded = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        assert upgraded.store.claim_effect("r", "root:paid", "owner") == ("completed", 17)
        assert upgraded.store.claim_effect("r", "root:unknown", "new") == ("pending", "new")
        iid = direct_invocation_id("r", "t", 0, 1)
        port = DirectWorkflowHostPort(invocation_id=iid, db=upgraded.db, attempt=2, reconciler=None,
            agent="cli", run_id="r", workspace=tmp_path, deadline=time.time()+20)
        try:
            key = port.prepare_native("cli")["intent_key"]
            with pytest.raises(RecoveryRequiredError):
                port.replay_native(key)
            with pytest.raises(RecoveryRequiredError):
                port.authorize_native(key)
        finally:
            port.close()
    finally:
        upgraded.close()


@pytest.mark.parametrize("direct", [False, True], ids=["AgentApp", "direct"])
def test_native_crash_before_receipt_uses_external_ledger(tmp_path, direct):
    ledger = tmp_path / "external-ledger"
    (tmp_path / "count.py").write_text(
        f"import os\nwith open({str(ledger)!r}, 'a') as file: file.write(os.environ['DISPATCHER_OPERATION_KEY']+'\\n')\nprint('original')\n")
    worker = multiprocessing.get_context("spawn").Process(target=_run_native, args=(tmp_path, direct, "before_receipt"))
    worker.start()
    worker.join(30)
    assert worker.exitcode == 37

    def reconcile(op):
        assert op.key == ledger.read_text().strip()
        return RecoveryOutcome("succeeded", "verified from ledger")
    assert _run_native(tmp_path, direct, reconciler=reconcile) == "verified from ledger"
    assert len(ledger.read_text().splitlines()) == 1


@pytest.mark.parametrize("action", ["park", "retry", "raise"])
def test_fallback_without_verified_evidence_keeps_workflow_parked(tmp_path, action):
    def verify(op, suggestion):
        return RecoveryOutcome("retry", RetryAuthorization(op.key, "expired", "external_idempotency"))
    def decide(request, port):
        if action == "raise":
            raise RuntimeError("evidence provider is offline")
        return {"action": action}
    with AgentApp({"agents": {"fallback": {"runtime": {"name": "local"}}}}, state_dir=tmp_path / "app",
                  adapters={"local": CallableAgentAdapter(decide)}) as app:
        policy = AgentRecoveryPolicy(app.agent("fallback"), verify)
        eng = WorkflowEngine(tmp_path / "engine", enable_dbos=False, reconciler=policy)
        @workflow
        async def wf(ctx):
            return ctx.effect("send", lambda: pytest.fail("unverified action executed"))
        try:
            eng.store.create_or_get_run("original", "wf", None)
            eng.store.claim_effect("original", "root:send", "unconfirmed")
            result = eng.run(wf, run_id="original")
            assert result.status == "parked_action_required"
            assert eng.store.claim_effect("original", "root:send", "other") == ("pending", "unconfirmed")
        finally:
            eng.close()
