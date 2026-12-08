"""Regression tests for 0.9.0.dev1 Core, Config, ProcessGuard, WorkspaceGuard, and Workspace Triad fixes."""

from __future__ import annotations

import json
import multiprocessing as mp
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import threading
import time
import traceback
from typing import Any

import pytest
import sqlalchemy as sa

from dispatcher_sdk import (
    MAX_DB_HANDLE_BYTES,
    ArtifactDecl,
    BuildCacheMount,
    DatabaseManager,
    DirtyWorkspaceError,
    WorkspaceBusyError,
    resolve_database_target,
)
from dispatcher_sdk.agents._runtime_support import has_unrecovered_intent
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.config import validate_sqlite_file_security
from dispatcher_sdk.core.budget import BudgetLedger, BudgetSpec
from dispatcher_sdk.core.machines import MonotonicFence
from dispatcher_sdk.core.process_guard import run_supervised_subprocess, spawn_guarded_process, verify_receipt
from dispatcher_sdk.core.workspace_guard import acquire_workspace_lock, read_persisted_roots_readonly
from dispatcher_sdk.workspace import BlobStore, GitStore


def _mp_budget_worker(state_dir: str, q: Any) -> None:
    dm = DatabaseManager(state_dir, enable_dbos=False, run_migrations=False)
    led = BudgetLedger(dm)
    ok = 0
    for _ in range(100):
        try:
            led.charge("root", agent_calls=1)
            ok += 1
        except Exception:
            pass
    dm.close()
    q.put(ok)


def _mp_lock_contender(ws: str, state: str, idx: int, barrier_start: Any, barrier_hold: Any, q: Any) -> None:
    barrier_start.wait()
    try:
        acquire_workspace_lock(ws, state_dir=state, invocation_id=f"inv-{idx}")
        q.put(idx)
    except WorkspaceBusyError:
        q.put(None)
    except Exception:
        q.put(traceback.format_exc())
    finally:
        barrier_hold.wait()


@pytest.mark.skipif(sys.platform != "linux", reason="exercises the Linux subreaper and /proc")
def test_a3_process_guard_rejects_unverified_linux_receipt(tmp_path: Path) -> None:
    # A3: Child cannot locate spec/cap/nonce on cmdline or /proc and forged receipt with SIGKILL fails verification
    work = tmp_path / "forge"
    work.mkdir()
    rdir = tmp_path / "receipts"
    pidfile = work / "orphan.pid"
    evil = work / "evil.py"
    evil.write_text(
        """
import hashlib, hmac, json, os, signal, subprocess, sys
ppid = os.getppid()
cmdline = open(f"/proc/{ppid}/cmdline", "rb").read().split(b"\\0")
assert not any(b".spec.json" in part for part in cmdline), cmdline
forged = {"facts": {"operation_id": "op-forge", "nonce": "0"*32, "tree_cleanup": "confirmed"}, "tag": "0"*64}
with open(os.path.join(sys.argv[2], "op-forge.json"), "w") as f:
    json.dump(forged, f)
orphan = subprocess.Popen(["sleep", "30"], start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
open(sys.argv[1], "w").write(str(orphan.pid))
os.kill(ppid, signal.SIGKILL)
""",
        encoding="utf-8",
    )
    res = run_supervised_subprocess(
        [sys.executable, str(evil), str(pidfile), str(rdir)],
        cwd=work,
        timeout_seconds=10.0,
        receipt_dir=rdir,
        operation_id="op-forge",
    )
    assert res.reaped is False
    assert res.reap_state == "unknown_orphan"
    assert res.returncode != 0
    if pidfile.is_file():
        opid = int(pidfile.read_text().strip())
        try:
            os.kill(opid, 9)
        except ProcessLookupError:
            pass


def test_b3_process_guard_operation_id_reuse(tmp_path: Path) -> None:
    work = tmp_path
    # Reusing operation_id + receipt_dir cleans receipts and succeeds cleanly
    reuse_rdir = tmp_path / "reuse_receipts"
    for _ in range(2):
        r = run_supervised_subprocess([sys.executable, "-c", "pass"], cwd=work, timeout_seconds=10.0, receipt_dir=reuse_rdir, operation_id="inv-reuse")
        assert r.returncode == 0 and r.reaped is True and r.reap_state == "reaped"
    assert list(reuse_rdir.iterdir()) == []

    for _ in range(2):
        gp = spawn_guarded_process([sys.executable, "-c", "import time; time.sleep(0.1)"], cwd=work, receipt_dir=reuse_rdir, operation_id="gp-reuse")
        assert gp.terminate_and_reap() == "reaped"
    assert list(reuse_rdir.iterdir()) == []


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires POSIX named pipes")
def test_receipt_rejects_fifo(tmp_path: Path) -> None:
    fifo_path = tmp_path / "fifo.json"
    os.mkfifo(fifo_path)
    try:
        assert verify_receipt(fifo_path, capability="00" * 32, expected_facts={"operation_id": "fifo", "tree_cleanup": "confirmed"}) is False
    finally:
        fifo_path.unlink(missing_ok=True)


def test_a4_filetools_reserved_marker_blocked_relative_and_absolute(tmp_path: Path) -> None:
    if not FileTools._supported():
        pytest.skip("openat2 confinement unavailable")
    base = tmp_path.resolve()
    state_dir = base / "state"
    state_dir.mkdir(mode=0o700)
    roots = base / "roots"
    shared = roots / "team"
    shared.mkdir(parents=True)
    priv = state_dir / "workspaces" / "inv-a"
    priv.mkdir(parents=True)

    lock_a = acquire_workspace_lock(shared, state_dir=state_dir, invocation_id="inv-a")
    try:
        ft = FileTools(priv, {"mode": "tools", "read": ["."], "write": [".", str(shared)]}, writable_roots=[roots])
        for target in (
            ".AgentAppinfo",
            ".sdk-workspace-id",
            str(shared / ".AgentAppinfo"),
            str(shared / ".sdk-workspace-id"),
            str(shared / "nested" / ".AgentAppinfo"),
            str(shared / "nested" / ".AgentAppinfo" / "child.txt"),
        ):
            with pytest.raises(PermissionError):
                ft.read(target)
            with pytest.raises(PermissionError):
                ft.write(target, "{}")
            with pytest.raises(PermissionError):
                ft.delete(target)
            with pytest.raises(PermissionError):
                ft.list(target)
        assert not (shared / "nested").exists(), "write() must block reserved segments before creating parent dirs"
        assert ".AgentAppinfo" not in ft.list(str(shared))
    finally:
        lock_a.release()


def test_a5_a6_git_store_dirty_gate_renames_non_ascii_and_wipe_preserves_marker(tmp_path: Path) -> None:
    git = GitStore(tmp_path / "repo.git")
    blobs = BlobStore(tmp_path / "blobs")
    src = tmp_path / "src"
    (src / "secrets").mkdir(parents=True)
    (src / "secrets" / "key.txt").write_text("SECRET\n", encoding="utf-8")
    (src / "a[1].txt").write_text("bracket-base\n", encoding="utf-8")
    (src / "README").write_text("hi\n", encoding="utf-8")
    base = git.import_directory(src).head_sha

    # A5: Renaming file out of forbidden_paths must still trip DirtyWorkspaceError
    ws_ren = tmp_path / "ws_ren"
    git.checkout_workspace(ws_ren, base)
    os.rename(ws_ren / "secrets" / "key.txt", ws_ren / "key.txt")
    with pytest.raises(DirtyWorkspaceError) as exc_ren:
        git.harvest_and_commit(ws_ren, base, ticket_id="ren", rev=1, declared_artifacts={}, blob_store=blobs, forbidden_paths=["secrets/**"])
    assert "secrets/key.txt" in exc_ren.value.dirty_paths

    # A6: Non-ASCII path under forbidden_paths rejected with unquoted path
    ws_na_forb = tmp_path / "ws_na_forb"
    git.checkout_workspace(ws_na_forb, base)
    (ws_na_forb / "secrets" / "cl\u00e9.txt").write_text("x\n", encoding="utf-8")
    with pytest.raises(DirtyWorkspaceError) as exc_na:
        git.harvest_and_commit(ws_na_forb, base, ticket_id="na1", rev=1, declared_artifacts={}, blob_store=blobs, forbidden_paths=["secrets/**"])
    assert "secrets/cl\u00e9.txt" in exc_na.value.dirty_paths

    # A6: Non-ASCII path inside writable_paths accepted with unquoted changed_paths; literal [1] ignored file reset cleanly
    ws_na_ok = tmp_path / "ws_na_ok"
    git.checkout_workspace(ws_na_ok, base)
    (ws_na_ok / "docs").mkdir()
    (ws_na_ok / "docs" / "caf\u00e9.md").write_text("menu\n", encoding="utf-8")
    (ws_na_ok / "a[1].txt").write_text("modified-ignored\n", encoding="utf-8")
    _, ref = git.harvest_and_commit(
        ws_na_ok,
        base,
        ticket_id="na2",
        rev=1,
        declared_artifacts={},
        blob_store=blobs,
        writable_paths=["docs/**"],
        ignored_paths=["a[1].txt"],
    )
    assert ref is not None
    assert ref.changed_paths == ("docs/caf\u00e9.md",)
    assert "docs/caf\u00e9.md" in git.list_files(ref.head_sha)
    assert git.read_file(ref.head_sha, "a[1].txt") == "bracket-base\n"

    # wipe_workspace with preserve_workspace_id=True preserves .AgentAppinfo too
    ws_keep = tmp_path / "ws_keep"
    ws_keep.mkdir()
    (ws_keep / ".sdk-workspace-id").write_text("ws-1", encoding="utf-8")
    (ws_keep / ".AgentAppinfo").write_text("{}", encoding="utf-8")
    (ws_keep / "junk.txt").write_text("x", encoding="utf-8")
    git.wipe_workspace(ws_keep, keep_empty_dir=True, preserve_workspace_id=True)
    assert (ws_keep / ".sdk-workspace-id").is_file()
    assert (ws_keep / ".AgentAppinfo").is_file()
    assert not (ws_keep / "junk.txt").exists()


def test_a7_symlink_state_db_and_sidecars_rejected_everywhere(tmp_path: Path) -> None:
    victim = tmp_path / "victim.db"
    victim.write_bytes(b"")
    os.chmod(victim, 0o644)
    victim_mode = stat.S_IMODE(victim.stat().st_mode)

    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    db_link = state / "state.sqlite3"
    db_link.symlink_to(victim)

    with pytest.raises(PermissionError):
        resolve_database_target(state)
    with pytest.raises(PermissionError):
        resolve_database_target(state, database_url=f"sqlite:///{db_link.as_posix()}")
    with pytest.raises(PermissionError):
        read_persisted_roots_readonly(state, None)
    assert stat.S_IMODE(victim.stat().st_mode) == victim_mode

    # Wrong filename with 0o644 must fail ValueError before chmodding
    other = tmp_path / "other.db"
    other.write_bytes(b"")
    os.chmod(other, 0o644)
    other_mode = stat.S_IMODE(other.stat().st_mode)
    with pytest.raises(ValueError):
        resolve_database_target(state, database_url=f"sqlite:///{other.as_posix()}")
    assert stat.S_IMODE(other.stat().st_mode) == other_mode

    # Sidecar symlink (-wal) rejected even when state.sqlite3 is a regular file
    db_link.unlink()
    (state / "state.sqlite3").write_bytes(b"")
    os.chmod(state / "state.sqlite3", 0o600)
    (state / "state.sqlite3-wal").symlink_to(victim)
    with pytest.raises(PermissionError):
        validate_sqlite_file_security(state / "state.sqlite3")
    with pytest.raises(PermissionError):
        resolve_database_target(state)
    with pytest.raises(PermissionError):
        read_persisted_roots_readonly(state, None)

    app_stub = type("_AppStub", (), {"state_dir": tmp_path / "unrelated"})()
    with pytest.raises(PermissionError):
        has_unrecovered_intent(app_stub, str(state), "inv-1")


def test_a8_a9_readonly_cache_mount_and_cas_blob_immutability(tmp_path: Path) -> None:
    git = GitStore(tmp_path / "repo.git")
    blobs = BlobStore(tmp_path / "blobs")

    # A8: read-only BuildCacheMount is copied (not hardlinked) and wipe preserves host modes
    cache = tmp_path / "host_cache"
    cache.mkdir()
    (cache / "lib.py").write_text("ORIGINAL = True\n", encoding="utf-8")
    os.chmod(cache / "lib.py", 0o644)
    (cache / "pinned.py").write_text("PINNED = True\n", encoding="utf-8")
    os.chmod(cache / "pinned.py", 0o444)

    ws = tmp_path / "ws_cache"
    mount = BuildCacheMount(source_dir=cache, target_rel=".cache/deps", read_only=True)
    git.checkout_workspace(ws, None, cache_mounts=[mount])
    inws = ws / ".cache" / "deps" / "lib.py"
    assert stat.S_IMODE(inws.stat().st_mode) == 0o444
    assert inws.stat().st_ino != (cache / "lib.py").stat().st_ino
    os.chmod(inws, 0o644)
    inws.write_text("POISONED = True\n", encoding="utf-8")
    assert (cache / "lib.py").read_text(encoding="utf-8") == "ORIGINAL = True\n"
    git.wipe_workspace(ws, cache_mount_rels=[mount.target_rel])
    assert stat.S_IMODE((cache / "pinned.py").stat().st_mode) == 0o444

    # A9: CAS blob materialized without hardlinks, mode stays 0o444 after wipe, corrupted blobs self-heal
    h = blobs.put_text("spec v1\n", name="spec")
    bp = blobs.blob_path(h.sha256)
    assert stat.S_IMODE(bp.stat().st_mode) == 0o444
    ws_b = tmp_path / "ws_blob"
    base, inputs = git.checkout_workspace(ws_b, None, artifacts_to_materialize={"spec": (h, "inputs/spec.txt")}, blob_store=blobs)
    inp = ws_b / "inputs" / "spec.txt"
    assert inp.stat().st_ino != bp.stat().st_ino
    assert stat.S_IMODE(inp.stat().st_mode) == 0o444
    git.harvest_and_commit(ws_b, base, ticket_id="t1", rev=1, declared_artifacts={}, blob_store=blobs, input_artifact_hashes=inputs)
    assert stat.S_IMODE(bp.stat().st_mode) == 0o444

    # Simulate external corruption of blob file -> put_text heals it atomically
    os.chmod(bp, 0o600)
    bp.write_text("CORRUPT", encoding="utf-8")
    with pytest.raises(Exception):
        blobs.get_text(h)
    h_healed = blobs.put_text("spec v1\n", name="spec")
    assert blobs.get_text(h_healed) == "spec v1\n"
    assert stat.S_IMODE(bp.stat().st_mode) == 0o444


def test_b1_multiprocess_budget_atomicity_and_refund(tmp_path: Path) -> None:
    state = tmp_path / "budget_state"
    dm = DatabaseManager(state, enable_dbos=False)
    try:
        led = BudgetLedger(dm)
        led.initialize_scope(scope_id="root", root_run_id="r", configured=BudgetSpec(agent_calls=200, seconds=None))
        with dm.begin() as conn:
            conn.exec_driver_sql("SELECT used_json FROM sdk_budgets").fetchall()
            assert conn.connection.dbapi_connection.in_transaction is True

        ctx = mp.get_context("spawn")
        q = ctx.Queue()
        procs = [ctx.Process(target=_mp_budget_worker, args=(str(state), q)) for _ in range(4)]
        for p in procs:
            p.start()
        succeeded = sum(q.get() for _ in procs)
        for p in procs:
            p.join(timeout=20)
            assert p.exitcode == 0
        snap = led.snapshot("root")
        assert succeeded == 200
        assert snap["used"]["agent_calls"] == 200

        led.initialize_scope(scope_id="root2", root_run_id="r2", configured=BudgetSpec(agent_calls=10, seconds=None))
        led.initialize_scope(scope_id="child", root_run_id="r2", parent_scope_id="root2", configured=BudgetSpec(agent_calls=10))
        led.charge("child", agent_calls=1)
        assert led.snapshot("root2")["used"]["agent_calls"] == 1
        led.refund("child", agent_calls=1)
        assert led.snapshot("root2")["used"]["agent_calls"] == 0
        assert led.snapshot("child")["used"]["agent_calls"] == 0

        # Concurrent charge (conn=None) vs with dm.begin() as conn: initialize_scope(conn=conn) must not ABBA-deadlock
        led.initialize_scope(scope_id="abba_root", root_run_id="r3", configured=BudgetSpec(model_turns=10000, seconds=None))
        abba_errors: list[str] = []
        abba_stop = threading.Event()

        def _charger() -> None:
            while not abba_stop.is_set():
                try:
                    led.charge("abba_root", model_turns=1)
                except Exception as exc:
                    abba_errors.append(f"charger:{exc}")
                    return

        def _spawner() -> None:
            for idx in range(40):
                try:
                    with dm.begin() as conn:
                        led.initialize_scope(
                            scope_id=f"abba_c_{idx}",
                            root_run_id="r3",
                            parent_scope_id="abba_root",
                            configured=BudgetSpec(seconds=None),
                            conn=conn,
                        )
                except Exception as exc:
                    abba_errors.append(f"spawner:{exc}")
                    return

        t_ch = threading.Thread(target=_charger, daemon=True)
        t_sp = threading.Thread(target=_spawner, daemon=True)
        t_ch.start()
        t_sp.start()
        t_sp.join(timeout=5.0)
        still_alive = t_sp.is_alive()
        abba_stop.set()
        t_ch.join(timeout=5.0)
        assert not still_alive and not abba_errors
    finally:
        dm.close()


def test_b2_f1_stale_marker_atomic_reclaim_and_worktree_git_exclude(tmp_path: Path) -> None:
    # B2: Multi-process stale .AgentAppinfo reclaim never grants two winners
    ctx = mp.get_context("spawn")
    state = tmp_path / "lock_state"
    state.mkdir()
    for r in range(8):
        ws = (tmp_path / f"ws_{r}").resolve()
        ws.mkdir()
        (ws / ".AgentAppinfo").write_text(
            json.dumps({"host_id": socket.gethostname(), "pid": 999999999, "process_start": None, "state_dir": str(state), "invocation_id": "dead", "attempt": 1, "fence": 1}),
            encoding="utf-8",
        )
        b_start = ctx.Barrier(6)
        b_hold = ctx.Barrier(7)
        q = ctx.Queue()
        ps = [ctx.Process(target=_mp_lock_contender, args=(str(ws), str(state), i, b_start, b_hold, q)) for i in range(6)]
        for p in ps:
            p.start()
        winners = [x for x in (q.get() for _ in ps) if x is not None]
        b_hold.wait()
        for p in ps:
            p.join(timeout=15)
            assert p.exitcode == 0
        errors = [value for value in winners if isinstance(value, str)]
        assert not errors, "\n".join(errors)
        assert len(winners) == 1, f"round {r}: winners={winners}"

    # F1: Linked git worktree puts .AgentAppinfo in common .git/info/exclude
    root = tmp_path.resolve()
    main_repo = root / "main_repo"
    wt_repo = root / "linked_wt"
    git_env = ["-c", "user.email=a@b", "-c", "user.name=a"]
    subprocess.run(["git", "init", "-q", str(main_repo)], check=True)
    (main_repo / "f.txt").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", *git_env, "-C", str(main_repo), "add", "."], check=True)
    subprocess.run(["git", *git_env, "-C", str(main_repo), "commit", "-qm", "init"], check=True)
    subprocess.run(["git", "-C", str(main_repo), "worktree", "add", "-q", str(wt_repo)], check=True)
    h = acquire_workspace_lock(wt_repo, state_dir=state, invocation_id="inv-wt")
    try:
        gs = subprocess.run(["git", "-C", str(wt_repo), "status", "--porcelain"], capture_output=True, text=True, check=True)
        assert gs.stdout.strip() == ""
        assert ".AgentAppinfo" in (main_repo / ".git" / "info" / "exclude").read_text(encoding="utf-8")
    finally:
        h.release()


def test_e2_intent_handle_size_limit(tmp_path: Path) -> None:
    dm = DatabaseManager(tmp_path / "intent_size", enable_dbos=False)
    try:
        f = MonotonicFence("inv-big")
        big = "x" * MAX_DB_HANDLE_BYTES
        with pytest.raises(ValueError):
            dm.begin_intent(intent_key="k1", fence=f, step_key="s", payload={"blob": big})
        assert dm.get_intent("k1") is None

        dm.begin_intent(intent_key="k1", fence=f, step_key="s", payload={"ok": True})
        with pytest.raises(ValueError):
            dm.commit_intent("k1", fence=f, result={"blob": big})
        with pytest.raises(ValueError):
            dm.resolve_intent("k1", resolution="succeeded", result={"blob": big})
        with pytest.raises(ValueError):
            dm.resolve_intent("k1", resolution="failed", error=big)
        with dm.connect() as conn:
            row = conn.execute(sa.select(sa.func.length(sa.text("payload_json"))).select_from(sa.text("sdk_intents"))).one()
            assert row[0] < MAX_DB_HANDLE_BYTES
    finally:
        dm.close()
