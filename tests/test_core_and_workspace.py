"""Step 2 Gate Tests: Core DBOS/Machines/Budget/ProcessGuard/WorkspaceGuard & Triad BlobStore/GitStore."""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time

import pytest

from _platform_support import assert_process_exited

from dispatcher_sdk.core import (
    AdmissionController,
    BudgetError,
    BudgetLedger,
    BudgetSpec,
    DatabaseManager,
    IntentMachine,
    MonotonicFence,
    ReapMachine,
    RecoveryRequiredError,
    TicketLineageMachine,
    WorkspaceBusyError,
    acquire_workspace_lock,
    preflight_workspace_roots,
    run_supervised_subprocess,
    spawn_guarded_process,
)
from dispatcher_sdk.core.workspace_guard import read_persisted_roots_readonly
from dispatcher_sdk.workflows.contracts import ArtifactDecl, DirtyWorkspaceError, GitMergeConflictError, TriadBoundaryError
from dispatcher_sdk.workspace import BlobStore, BuildCacheMount, GitStore


def test_pure_state_machines_exhaustive_matrix() -> None:
    # MonotonicFence ordering
    f1 = MonotonicFence("inv-1", 1, 1)
    f2 = f1.next_fence()
    f3 = f2.next_attempt()
    assert f2.is_newer_than(f1) and f3.is_newer_than(f2)
    with pytest.raises(ValueError):
        f1.is_newer_than(MonotonicFence("inv-2", 1, 1))

    # IntentMachine: not_launched vs performing -> indeterminate -> recovery_required
    assert IntentMachine.can_safely_retry("not_launched")
    assert not IntentMachine.can_safely_retry("performing")
    assert IntentMachine.transition("not_launched", "begin_perform") == "performing"
    assert IntentMachine.transition("performing", "abort_prelaunch", prelaunch_proven=True) == "not_launched"
    assert IntentMachine.transition("performing", "abort_prelaunch", prelaunch_proven=False) == "indeterminate"
    assert IntentMachine.transition("performing", "crash_or_recheck", has_receipt=False) == "indeterminate"
    assert IntentMachine.transition("performing", "crash_or_recheck", has_receipt=True) == "completed"
    assert IntentMachine.transition("indeterminate", "require_recovery") == "recovery_required"
    assert IntentMachine.requires_recovery("recovery_required")
    assert IntentMachine.transition("recovery_required", "resolve_succeeded") == "resolved_succeeded"
    with pytest.raises(ValueError):
        IntentMachine.transition("completed", "begin_perform")

    # ReapMachine: cannot release workspace unless not_spawned or reaped
    assert ReapMachine.can_release_workspace("not_spawned")
    assert not ReapMachine.can_release_workspace("live")
    assert not ReapMachine.can_release_workspace("reaping")
    assert not ReapMachine.can_release_workspace("unknown_orphan")
    s = ReapMachine.transition("not_spawned", "spawned")
    assert s == "live"
    s = ReapMachine.transition(s, "cancel_or_timeout")
    assert s == "reaping"
    assert ReapMachine.transition(s, "reap_confirmed", verified_receipt=False) == "unknown_orphan"
    assert ReapMachine.transition("unknown_orphan", "reap_confirmed", verified_receipt=True) == "reaped"
    assert ReapMachine.can_release_workspace("reaped")

    # TicketLineageMachine
    tickets = {
        "a": {"current_rev": 1, "settled_rev": 1, "kind": "role", "scope_path": "root", "input_lineage": []},
        "b": {"current_rev": 1, "settled_rev": 1, "kind": "role", "scope_path": "root", "input_lineage": [["a", 1]]},
        "c": {"current_rev": 1, "settled_rev": 1, "kind": "role", "scope_path": "root", "input_lineage": []},
    }
    upd = TicketLineageMachine.compute_rework_invalidation(tickets, "a")
    assert upd == {"a": 2, "b": 2}
    assert "c" not in upd


def test_single_sqlite_dbos_and_intent_recovery(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    db = DatabaseManager(state_dir)
    try:
        fence = MonotonicFence("inv-1", 1, 1)
        db.begin_intent(intent_key="op-1", fence=fence, step_key="run_cli")
        with pytest.raises(RecoveryRequiredError):
            db.begin_intent(intent_key="op-1", fence=fence.next_attempt(), step_key="run_cli")

        # Resolve recovery explicitly
        resolved = db.resolve_intent("op-1", resolution="succeeded", result={"ok": True})
        assert resolved.state == "resolved_succeeded"

        # Prelaunch-proven abort stays safe to retry
        fence2 = MonotonicFence("inv-2", 1, 1)
        db.begin_intent(intent_key="op-2", fence=fence2, step_key="run_cli")
        state_after = db.abort_intent_prelaunch("op-2", fence=fence2, prelaunch_proven=True)
        assert state_after == "not_launched"
        rec2 = db.begin_intent(intent_key="op-2", fence=fence2.next_attempt(), step_key="run_cli")
        assert rec2.state == "performing"
        db.commit_intent("op-2", fence=fence2.next_attempt(), result={"done": 1})

        # Single SQLite database file assertion (zero sidecar .sqlite3)
        sqlite_files = [p.name for p in state_dir.iterdir() if p.name.endswith(".sqlite3")]
        assert sqlite_files == ["state.sqlite3"]
    finally:
        db.close()


def test_budget_hierarchy_resource_meter_and_admission(tmp_path: Path) -> None:
    db = DatabaseManager(tmp_path / "state", enable_dbos=False)
    try:
        ledger = BudgetLedger(db)
        ledger.initialize_scope(
            scope_id="root",
            root_run_id="run-1",
            configured=BudgetSpec(seconds=300.0, agent_calls=10, model_turns=20, tokens=100_000, call_depth=3),
        )
        # Child tries to request more than parent; clamped strictly to parent remaining
        ledger.initialize_scope(
            scope_id="child",
            parent_scope_id="root",
            root_run_id="run-1",
            configured=BudgetSpec(seconds=9999.0, agent_calls=99, model_turns=99, tokens=999_999, call_depth=10),
        )
        snap = ledger.snapshot("child")
        assert snap["limits"]["agent_calls"] == 10
        assert snap["limits"]["model_turns"] == 20
        assert snap["limits"]["call_depth"] == 2

        ledger.charge("child", agent_calls=1, model_turns=5, tokens=28_000)
        root_snap = ledger.snapshot("root")
        assert root_snap["used"] == {"agent_calls": 1, "model_turns": 5, "tokens": 28_000}

        meter = ledger.format_resource_meter(ledger.snapshot("child"), context_tokens=28_000, context_limit=200_000)
        assert meter.startswith("[context: 28k/200k | turns: 5/20 | agent_calls: 1/10 | budget_left:")

        # Exhausting tokens raises BudgetError
        with pytest.raises(BudgetError):
            ledger.charge("child", tokens=80_000)

        # Memory & wait cycle guards
        adm = AdmissionController(memory_capacity_bytes=100)
        adm.reserve_memory("parent", 70)
        with pytest.raises(BudgetError) as exc_info:
            adm.reserve_memory("child", 40, ancestor_ids=("parent",), timeout=0.2)
        assert exc_info.value.code == "agent_memory_deadlock"
        adm.register_wait("a", "b")
        with pytest.raises(BudgetError) as cycle_exc:
            adm.register_wait("b", "a")
        assert cycle_exc.value.code == "agent_wait_cycle"
    finally:
        db.close()


def test_agent_appinfo_lock_cross_process_git_clean_and_roots_superset(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir(mode=0o700)
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    (repo / "tracked.txt").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "tracked.txt"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "init"],
        cwd=repo,
        check=True,
        capture_output=True,
    )

    state1 = tmp_path / "state1"
    state2 = tmp_path / "state2"
    state1.mkdir(mode=0o700)
    state2.mkdir(mode=0o700)

    # Hold lock in child OS process and verify live contention from this process
    src_root = str(Path(__file__).resolve().parents[1] / "src")
    ready_file = tmp_path / "locked.ready"
    holder_code = (
        f"import sys, time, pathlib; sys.path.insert(0, {src_root!r}); "
        "from dispatcher_sdk.core import acquire_workspace_lock; "
        f"h = acquire_workspace_lock({str(repo)!r}, state_dir={str(state1)!r}, invocation_id='inv-proc1'); "
        f"pathlib.Path({str(ready_file)!r}).write_text('ok'); "
        "time.sleep(30)"
    )
    proc = subprocess.Popen([sys.executable, "-c", holder_code])
    try:
        deadline = time.monotonic() + 5.0
        while not ready_file.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert ready_file.is_file()
        # Git working tree must remain 100% clean despite .AgentAppinfo!
        gs = subprocess.run(["git", "status", "--porcelain"], cwd=repo, capture_output=True, text=True, check=True)
        assert gs.stdout.strip() == ""
        with pytest.raises(WorkspaceBusyError):
            acquire_workspace_lock(repo, state_dir=state2, invocation_id="inv-proc2")
    finally:
        proc.kill()
        proc.wait()

    # Dead holder NOT unrecovered -> safely reclaimed by state2
    lock2 = acquire_workspace_lock(repo, state_dir=state2, invocation_id="inv-proc2")
    lock2.release(reap_state="reaped")
    assert not (repo / ".AgentAppinfo").exists()

    # Stale marker belonging to unrecovered invocation -> blocked
    (repo / ".AgentAppinfo").write_text(
        json.dumps({"host_id": socket.gethostname(), "pid": 999999, "state_dir": str(state1), "invocation_id": "inv-crash"}),
        encoding="utf-8",
    )
    with pytest.raises(WorkspaceBusyError):
        acquire_workspace_lock(
            repo,
            state_dir=state1,
            invocation_id="inv-next",
            unrecovered_check=lambda st, inv: inv == "inv-crash",
        )
    (repo / ".AgentAppinfo").unlink()

    # workspace_roots read-only preflight + non-overlapping superset expansion
    r1 = tmp_path / "r1"
    r2 = tmp_path / "r2"
    r1.mkdir(mode=0o700)
    r2.mkdir(mode=0o700)
    res1 = preflight_workspace_roots([str(r1)], state_dir=state1)
    assert res1 == (r1.resolve(),)
    # Superset expansion with unfinished runs MUST succeed
    res2 = preflight_workspace_roots([str(r1), str(r2)], state_dir=state1, persisted_roots=res1, has_unfinished_runs=True)
    assert res2 == tuple(sorted([r1.resolve(), r2.resolve()], key=str))
    # Shrinking while unfinished runs exist MUST fail without side effects
    with pytest.raises(ValueError):
        preflight_workspace_roots([str(r2)], state_dir=state1, persisted_roots=res2, has_unfinished_runs=True)


def test_process_guard_cancel_mid_step_reaps_grandchild_tree(tmp_path: Path) -> None:
    pid_file = tmp_path / "detached.pid"
    cancel_flag = threading.Event()

    def _trigger_cancel() -> None:
        deadline = time.monotonic() + 5.0
        while not pid_file.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        cancel_flag.set()

    t = threading.Thread(target=_trigger_cancel, daemon=True)
    t.start()
    res = run_supervised_subprocess(
        [
            sys.executable,
            "-c",
            f"import subprocess, pathlib, sys, time; p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True); "
            f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid)); time.sleep(60)",
        ],
        cwd=tmp_path,
        timeout_seconds=10.0,
        cancel_check=cancel_flag.is_set,
    )
    t.join(timeout=2.0)
    assert res.cancelled and res.reaped and res.reap_state == "reaped"
    gpid = int(pid_file.read_text().strip())
    assert_process_exited(gpid)

    # GuardedProcess background server termination
    gp_pid_file = tmp_path / "srv.pid"
    gp = spawn_guarded_process(
        [
            sys.executable,
            "-c",
            f"import subprocess, pathlib, sys, time; p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True); "
            f"pathlib.Path({str(gp_pid_file)!r}).write_text(str(p.pid)); time.sleep(60)",
        ],
        cwd=tmp_path,
        receipt_dir=tmp_path / "receipts",
    )
    deadline = time.monotonic() + 5.0
    while not gp_pid_file.is_file() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert gp.terminate_and_reap() == "reaped"
    assert_process_exited(int(gp_pid_file.read_text().strip()))


def test_git_store_three_way_merge_dirty_gate_and_build_cache_mount(tmp_path: Path) -> None:
    blobs = BlobStore(tmp_path / "blobs")
    git = GitStore(tmp_path / "repo.git")
    cache_src = tmp_path / "shared_gradle_cache"
    cache_src.mkdir(mode=0o700)
    (cache_src / "cached.jar").write_bytes(b"JARBYTES")

    base = git.commit_synthetic(base_sha=None, files={"src/a.txt": "base a\n", "src/b.txt": "base b\n"}, ticket_id="base", rev=1)
    ws_a = tmp_path / "ws_a"
    mount = BuildCacheMount(source_dir=cache_src, target_rel=".build-cache", read_only=False)
    resolved_base, in_hashes = git.checkout_workspace(ws_a, base.head_sha, cache_mounts=[mount])
    assert (ws_a / ".build-cache" / "cached.jar").read_bytes() == b"JARBYTES"
    (ws_a / "src" / "a.txt").write_text("updated a\n", encoding="utf-8")
    (ws_a / ".build-cache" / "new_entry.bin").write_bytes(b"CACHED")
    (ws_a / "out").mkdir()
    (ws_a / "out" / "report.txt").write_text("ok", encoding="utf-8")

    arts, ref_a = git.harvest_and_commit(
        ws_a,
        resolved_base,
        ticket_id="tA",
        rev=1,
        declared_artifacts={"rep": ArtifactDecl("rep", "out/report.txt")},
        blob_store=blobs,
        writable_paths=("src/**",),
        input_artifact_hashes=in_hashes,
        cache_mount_rels=[".build-cache"],
    )
    assert ref_a is not None
    assert arts["rep"].read_text() == "ok"
    assert not ws_a.exists()
    # Shared build cache MUST survive ephemeral workspace burn and retain incremental writes!
    assert (cache_src / "cached.jar").read_bytes() == b"JARBYTES"
    assert (cache_src / "new_entry.bin").read_bytes() == b"CACHED"

    # Dirty path outside writable_paths raises DirtyWorkspaceError
    ws_dirty = tmp_path / "ws_dirty"
    git.checkout_workspace(ws_dirty, base.head_sha)
    (ws_dirty / "secrets.txt").write_text("oops", encoding="utf-8")
    with pytest.raises(DirtyWorkspaceError):
        git.harvest_and_commit(
            ws_dirty,
            base.head_sha,
            ticket_id="tDirty",
            rev=1,
            declared_artifacts=None,
            blob_store=blobs,
            writable_paths=("src/**",),
        )
    assert not ws_dirty.exists()

    # Three-way merge succeeds for non-overlapping changes, detects conflict for same-line overlap
    ref_b = git.commit_synthetic(base_sha=base.head_sha, files={"src/a.txt": "base a\n", "src/b.txt": "updated b\n"}, ticket_id="tB", rev=1)
    merged = git.merge_commits(base.head_sha, [ref_a.head_sha, ref_b.head_sha])
    assert merged.ok and merged.merged_commit is not None
    assert merged.merged_commit.read_file("src/a.txt") == "updated a\n"
    assert merged.merged_commit.read_file("src/b.txt") == "updated b\n"

    ref_c = git.commit_synthetic(base_sha=base.head_sha, files={"src/a.txt": "conflicting a\n", "src/b.txt": "base b\n"}, ticket_id="tC", rev=1)
    with pytest.raises(GitMergeConflictError):
        git.merge_commits(base.head_sha, [ref_a.head_sha, ref_c.head_sha])

    # Unlisted symlink fails closed
    ws_sym = tmp_path / "ws_sym"
    git.checkout_workspace(ws_sym, base.head_sha)
    os.symlink("/etc/hosts", ws_sym / "src" / "link")
    with pytest.raises(TriadBoundaryError):
        git.harvest_and_commit(ws_sym, base.head_sha, ticket_id="tSym", rev=1, declared_artifacts=None, blob_store=blobs)


def test_read_persisted_roots_readonly_with_database_url_and_missing_exe(tmp_path: Path) -> None:
    import sqlalchemy as sa
    from dispatcher_sdk import AgentApp, CallableAgentAdapter
    from dispatcher_sdk.core.db import sdk_invocations

    st = tmp_path / "st"
    r1, r2 = tmp_path / "r1", tmp_path / "r2"
    r1.mkdir()
    r2.mkdir()
    db_url = f"sqlite:///{(st / 'state.sqlite3').resolve().as_posix()}"
    app = AgentApp(
        {"schema_version": 1, "agents": {"w": {"runtime": {"name": "callable"}}}},
        state_dir=st,
        database_url=db_url,
        workspace_roots=[r1, r2],
        adapters={"callable": CallableAgentAdapter(lambda req, p: "ok")},
    )
    with app.db.begin() as conn:
        conn.execute(
            sa.insert(sdk_invocations).values(
                invocation_id="unfinished-root-check",
                request_id="req-root-1",
                run_id="run-root-1",
                agent="w",
                state="running",
                parent_invocation_id=None,
                session_id=None,
                input_json="{}",
                output_json=None,
                artifacts_json="{}",
                error_json=None,
                metadata_json="{}",
                cancel_requested=0,
                deadline=time.time() + 100.0,
                created_at=time.time(),
                updated_at=time.time(),
            )
        )
    app.close()

    persisted, unfinished = read_persisted_roots_readonly(st, db_url)
    assert persisted is not None
    assert set(persisted) == {str(r1.resolve()), str(r2.resolve())}
    assert unfinished is True

    with pytest.raises(FileNotFoundError):
        run_supervised_subprocess([str(tmp_path / "does_not_exist_bin")], cwd=tmp_path, timeout_seconds=2.0)


def test_sigkill_mid_native_intent_blocks_stale_agentappinfo_without_manual_reconcile(tmp_path: Path) -> None:
    from dispatcher_sdk import AgentApp, CallableAgentAdapter

    st = tmp_path / "st_kill"
    ws = tmp_path / "ws"
    ws.mkdir()
    flag = tmp_path / "native_started"
    worker = tmp_path / "nat_worker.py"
    worker.write_text(
        f"""
import pathlib, time
from dispatcher_sdk import AgentApp, CallableAgentAdapter

def fn(req, port):
    prep = port.prepare_native("ext")
    port.authorize_native(prep["intent_key"])
    pathlib.Path({str(flag)!r}).write_text(prep["intent_key"], encoding="utf-8")
    time.sleep(60)
    return "done"

app = AgentApp(
    {{"schema_version": 1, "agents": {{"w": {{"runtime": {{"name": "callable"}}, "workspace": {{"mode": "persistent", "path": {str(ws)!r}}}}}}}}},
    state_dir={str(st)!r},
    workspace_roots=[{str(ws)!r}],
    adapters={{"callable": CallableAgentAdapter(fn)}},
)
app.ask("w", "go")
""",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str((Path(__file__).resolve().parents[1] / "src").resolve())
    proc = subprocess.Popen([sys.executable, str(worker)], env=env)
    try:
        t0 = time.monotonic()
        while not flag.is_file() and time.monotonic() - t0 < 15.0:
            time.sleep(0.05)
        assert flag.is_file()
        proc.kill()
        proc.wait(timeout=5.0)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)

    # Reopen AgentApp without manually calling reconcile_startup(); stale .AgentAppinfo must block new launch.
    with AgentApp(
        {
            "schema_version": 1,
            "agents": {"w": {"runtime": {"name": "callable"}, "workspace": {"mode": "persistent", "path": str(ws)}}},
        },
        state_dir=st,
        workspace_roots=[ws],
        adapters={"callable": CallableAgentAdapter(lambda req, p: "ok")},
    ) as app2:
        with pytest.raises(Exception) as exc_info:
            app2.ask("w", "second", timeout=5.0)
        assert ".AgentAppinfo" in str(exc_info.value) or "unrecovered" in str(exc_info.value)
