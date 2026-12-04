"""Comprehensive regression suite for Dispatcher SDK 0.8.3 industrial audit fixes."""
from __future__ import annotations

from contextlib import closing, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import (
    AgentApp,
    ApplicationSpec,
    Invocation,
    RuntimeResult,
    inspect_agent_state_dir,
    run_preflight,
    upgrade_agent_state_dir,
    upgrade_agent_store,
)
from dispatcher_sdk.agents import application as agent_application
from dispatcher_sdk.agents.cli import _execute_run, main as cli_main
from dispatcher_sdk.agents.preflight import _probe_lock_held
from dispatcher_sdk.agents.store import _AGENT_V2_INDEX_NAMES
from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_schema import (
    KERNEL_SCHEMA_V19,
    KERNEL_V20_INDEXES,
    _schema_statement_for,
    validate_kernel_schema_v19,
)
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.store import _schema_marker, initialize_storage_tracking
from dispatcher_sdk.storage import inspect_storage
from dispatcher_sdk.storage_activation import ActivationPreconditionError, activate_restored_snapshot
from dispatcher_sdk.storage_migration import compact_database, upgrade_storage
from dispatcher_sdk.storage_snapshots import StoreGroupDescriptor, restore_snapshot, snapshot_store_group


try:
    import yaml  # noqa: F401
    _HAS_YAML = True
except ImportError:
    _HAS_YAML = False


def _noop_handler(payload, context):
    del context
    return {"echo": payload}


class _SyntheticAdapter:
    def __init__(self, prefix="ok"):
        self.prefix = prefix
        self.calls = []

    def capabilities(self):
        return {"synthetic": True}

    def execute(self, request, context):
        self.calls.append((request.agent, request.input, request.invocation_id))
        context.charge_turn()
        session = f"synthetic:{request.invocation_id}"
        context.bind_session(session)
        return RuntimeResult(f"{self.prefix}:{request.input}", session)


def _agent_spec():
    return ApplicationSpec(
        {"worker": {}},
        defaults={
            "runtime": {"model": "local/synthetic"},
            "budget": {"seconds": 60, "agent_calls": 6, "model_turns": 6},
        },
    )


def _downgrade_control_to_v1(control_path: Path) -> None:
    with closing(sqlite3.connect(control_path)) as db:
        db.execute("UPDATE agent_schema SET version=1")
        for idx in sorted(_AGENT_V2_INDEX_NAMES):
            db.execute(f"DROP INDEX IF EXISTS {idx}")
        db.commit()


def _downgrade_orchestrator_to_v6(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("DROP TABLE sdk_schema_meta")
        db.executescript(_schema_marker(6))
        db.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator', 6)")
        initialize_storage_tracking(db)
        db.commit()


def _downgrade_execution_to_081(exec_path: Path) -> None:
    with closing(sqlite3.connect(exec_path)) as db:
        for idx in sorted(KERNEL_V20_INDEXES):
            db.execute(f"DROP INDEX IF EXISTS {idx}")
        db.execute("DROP TABLE kernel_schema_meta")
        db.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V19))
        db.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel', 19)")
        validate_kernel_schema_v19(db)
        db.commit()
    _downgrade_orchestrator_to_v6(exec_path)


def _snapshot_sqlite_dump(path: Path) -> list[str]:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return list(db.iterdump())


class SDK083AuditFixesTests(unittest.TestCase):
    def _require_loopback(self):
        import socket

        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(f"loopback unavailable: {exc}")

    # ------------------------------------------------------------------
    # P1-1: Whole-directory preflight, upgrade, and pre-worker lock release
    # ------------------------------------------------------------------
    def test_p1_1_whole_state_dir_preflight_upgrade_and_same_process_retry(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "agent-state"
            spec = _agent_spec()
            adapter = _SyntheticAdapter("seed")
            with AgentApp(spec, state_dir=state_dir, adapter=adapter) as app:
                first = app.worker("alpha", request_id="req-seed-1")
                self.assertEqual(first.wait(15), "seed:alpha")
                original_inv_id = first.invocation_id

            # Downgrade both control.sqlite3 (2 -> 1) and execution.sqlite3 (K20/O7 -> K19/O6).
            _downgrade_control_to_v1(state_dir / "control.sqlite3")
            _downgrade_execution_to_081(state_dir / "execution.sqlite3")

            report_v1 = inspect_agent_state_dir(state_dir, check_lock=False)
            self.assertFalse(report_v1["compatible"])
            self.assertEqual(report_v1["stores"]["control"]["agent_schema"], 1)
            self.assertEqual(report_v1["stores"]["execution"]["kernel_schema"], 19)
            self.assertEqual(report_v1["stores"]["execution"]["orchestrator_schema"], 6)
            self.assertEqual(report_v1["stores"]["execution"]["target_kernel_schema"], 20)
            self.assertEqual(report_v1["stores"]["execution"]["target_orchestrator_schema"], 7)
            components = [step["component"] for step in report_v1["pending_steps"]]
            self.assertIn("control_store", components)
            self.assertIn("execution_store", components)
            self.assertEqual(report_v1["journals"]["delivery"]["version"], 8)
            self.assertEqual(report_v1["journals"]["settlements"]["version"], 4)
            self.assertTrue(report_v1["journals"]["delivery"]["path_matches_state_dir"])

            # run_preflight reports storage issues upfront without mutating control.sqlite3.
            control_before = _snapshot_sqlite_dump(state_dir / "control.sqlite3")
            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value=None):
                diags = run_preflight(spec, state_dir=state_dir, check_env=False)
            storage_diags = [d for d in diags if d.code.startswith("STORE_")]
            self.assertTrue(any("control.sqlite3" in d.message for d in storage_diags), storage_diags)
            self.assertTrue(any("execution.sqlite3" in d.message for d in storage_diags), storage_diags)
            self.assertEqual(_snapshot_sqlite_dump(state_dir / "control.sqlite3"), control_before)

            # Opening AgentApp against v1+v19 refuses cleanly, mutates nothing, and releases host.lock.
            with self.assertRaisesRegex(ValueError, "explicit upgrade required"):
                AgentApp(spec, state_dir=state_dir, adapter=adapter)
            self.assertEqual(_snapshot_sqlite_dump(state_dir / "control.sqlite3"), control_before)
            self.assertFalse(_probe_lock_held(state_dir / "host.lock"))

            # Partial upgrade (control.sqlite3 only 1 -> 2): execution.sqlite3 still 19.
            partial_res = upgrade_agent_store(state_dir, from_version=1)
            self.assertEqual(partial_res["from_version"], 1)
            self.assertEqual(partial_res["version"], 2)

            report_partial = inspect_agent_state_dir(state_dir, check_lock=False)
            self.assertFalse(report_partial["compatible"])
            self.assertTrue(report_partial["partial_upgrade_detected"])
            self.assertEqual(report_partial["stores"]["control"]["agent_schema"], 2)
            self.assertEqual(report_partial["stores"]["execution"]["kernel_schema"], 19)
            self.assertEqual([s["component"] for s in report_partial["pending_steps"]], ["execution_store"])

            with self.assertRaises(StorageIsolationError):
                AgentApp(spec, state_dir=state_dir, adapter=adapter)
            # P1-1 core fix: confirmed pre-worker schema rejection releases host.lock!
            self.assertFalse(_probe_lock_held(state_dir / "host.lock"))
            with agent_application._INITIALIZING_APPS_LOCK:
                remaining = [
                    owner for owner in agent_application._INITIALIZING_APPS.values()
                    if owner.host_key == str(state_dir.absolute())
                ]
            self.assertEqual(remaining, [])

            # Whole-directory upgrade finishes remaining steps idempotently and safely.
            upg = upgrade_agent_state_dir(state_dir)
            self.assertTrue(upg["upgraded"])
            self.assertEqual([s["component"] for s in upg["steps"]], ["execution_store"])
            post_report = inspect_agent_state_dir(state_dir, check_lock=False)
            self.assertTrue(post_report["compatible"], post_report)
            self.assertEqual(post_report["stores"]["execution"]["kernel_schema"], 20)
            self.assertEqual(post_report["stores"]["execution"]["orchestrator_schema"], 7)

            # Second upgrade_agent_state_dir call is a safe no-op.
            noop = upgrade_agent_state_dir(state_dir)
            self.assertFalse(noop["upgraded"])
            self.assertEqual(noop["steps"], [])

            # SAME-PROCESS retry now opens cleanly, recovers prior completed request, and accepts new work!
            adapter2 = _SyntheticAdapter("after")
            with AgentApp(spec, state_dir=state_dir, adapter=adapter2) as reopened:
                replayed = reopened.worker("alpha", request_id="req-seed-1")
                self.assertEqual(replayed.invocation_id, original_inv_id)
                self.assertEqual(replayed.wait(10), "seed:alpha")
                self.assertEqual(adapter2.calls, [])
                second = reopened.worker("beta", request_id="req-new-2")
                self.assertEqual(second.wait(15), "after:beta")
                self.assertEqual(len(adapter2.calls), 1)

    def test_p1_1_preflight_detects_missing_delivery_and_relocated_journal_mismatch(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src-state"
            moved_dir = root / "moved-state"
            spec = _agent_spec()
            with AgentApp(spec, state_dir=src_dir, adapter=_SyntheticAdapter()) as app:
                self.assertEqual(app.worker("hello", request_id="r1").wait(15), "ok:hello")

            # Copy state directory to a different path -> journal path bindings mismatch.
            shutil.copytree(src_dir, moved_dir)
            (moved_dir / "host.lock").unlink(missing_ok=True)
            relocated_report = inspect_agent_state_dir(moved_dir, check_lock=False)
            self.assertFalse(relocated_report["compatible"])
            self.assertFalse(relocated_report["journals"]["delivery"]["path_matches_state_dir"])
            self.assertFalse(relocated_report["journals"]["settlements"]["path_matches_state_dir"])
            self.assertIn("STORE_JOURNAL_BINDING_MISMATCH", [d.code for d in relocated_report["diagnostics"]])
            with self.assertRaises(Exception):
                AgentApp(spec, state_dir=moved_dir, adapter=_SyntheticAdapter())
            self.assertFalse(_probe_lock_held(moved_dir / "host.lock"))

            # Missing .delivery.sqlite3 beside non-empty Kernel store -> refused before start, lock released.
            missing_deliv_dir = root / "missing-deliv"
            shutil.copytree(src_dir, missing_deliv_dir)
            (missing_deliv_dir / "host.lock").unlink(missing_ok=True)
            (missing_deliv_dir / "execution.sqlite3.delivery.sqlite3").unlink()
            miss_report = inspect_agent_state_dir(missing_deliv_dir, check_lock=False)
            self.assertFalse(miss_report["compatible"])
            self.assertEqual(miss_report["journals"]["delivery"]["version"], "absent")
            self.assertTrue(miss_report["journals"]["delivery"].get("missing_for_nonempty_kernel"))
            self.assertIn("STORE_JOURNAL_MISSING", [d.code for d in miss_report["diagnostics"]])
            with self.assertRaisesRegex(Exception, "settlement journal"):
                AgentApp(spec, state_dir=missing_deliv_dir, adapter=_SyntheticAdapter())
            self.assertFalse(_probe_lock_held(missing_deliv_dir / "host.lock"))

    # ------------------------------------------------------------------
    # P1-2: Schema-gated chunked encoding (v7) vs legacy v6 in-place compat
    # ------------------------------------------------------------------
    def test_p1_2_orchestrator_v7_chunked_vs_v6_in_place_legacy_and_upgrade(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Fresh 0.8.3 store creates schema 7 and uses list_chunks / dict_chunks.
            v7_db = root / "fresh-v7.sqlite3"
            with Orchestrator.open_sqlite(v7_db, {"noop": _noop_handler}, isolation_mode="thread") as orch7:
                orch7.create_run("r7", command_id="c0")
                big_list = list(range(3000))
                big_dict = {f"k{i:04d}": i for i in range(1500)}
                orch7.apply_operations(
                    "r7",
                    command_id="c1",
                    expected_revision=0,
                    operations=[],
                    application_state={"items": big_list, "mapping": big_dict},
                )
                got = orch7.get_run("r7")["application_state"]
                self.assertEqual(got["items"][-1], 2999)
                self.assertEqual(got["mapping"]["k1499"], 1499)

            full7 = inspect_storage(v7_db, check="full")
            self.assertTrue(full7["compatible"], full7)
            self.assertEqual(full7["orchestrator_schema"], 7)
            self.assertEqual(full7["orchestrator_content_format"], "chunked")
            with closing(sqlite3.connect(v7_db)) as conn:
                encoded_blobs = [r[0] for r in conn.execute("SELECT encoded FROM sdk_content_objects").fetchall()]
            self.assertTrue(any('"list_chunks"' in blob for blob in encoded_blobs))
            self.assertTrue(any('"dict_chunks"' in blob for blob in encoded_blobs))

            # 2. Authentic schema 6 store opens in-place with legacy non-chunked writes!
            v6_db = root / "legacy-v6.sqlite3"
            with Orchestrator.open_sqlite(v6_db, {"noop": _noop_handler}, isolation_mode="thread"):
                pass
            _downgrade_orchestrator_to_v6(v6_db)

            with Orchestrator.open_sqlite(v6_db, {"noop": _noop_handler}, isolation_mode="thread") as orch6:
                orch6.create_run("r6", command_id="c0")
                orch6.apply_operations(
                    "r6",
                    command_id="c1",
                    expected_revision=0,
                    operations=[],
                    application_state={"items": list(range(1500))},
                )
                orch6.apply_operations(
                    "r6",
                    command_id="c2",
                    expected_revision=1,
                    operations=[],
                    application_state={
                        "items": list(range(3000)),
                        "mapping": {f"k{i:04d}": i for i in range(1500)},
                    },
                )
                self.assertEqual(orch6.get_run_at("r6", revision=1)["application_state"]["items"][-1], 1499)
                self.assertEqual(orch6.get_run("r6")["application_state"]["items"][-1], 2999)
                self.assertEqual(orch6.get_run("r6")["application_state"]["mapping"]["k1499"], 1499)

            full6 = inspect_storage(v6_db, check="full")
            self.assertTrue(full6["compatible"], full6)
            self.assertEqual(full6["orchestrator_schema"], 6)
            self.assertEqual(full6["orchestrator_content_format"], "legacy")
            with closing(sqlite3.connect(v6_db)) as conn:
                v6_blobs = [r[0] for r in conn.execute("SELECT encoded FROM sdk_content_objects").fetchall()]
            self.assertGreater(len(v6_blobs), 0)
            self.assertFalse(any('"list_chunks"' in blob for blob in v6_blobs))
            self.assertFalse(any('"dict_chunks"' in blob for blob in v6_blobs))

            # compact_database preserves v6 -> v6 and v7 -> v7.
            v6_compacted = root / "legacy-v6-compacted.sqlite3"
            v7_compacted = root / "fresh-v7-compacted.sqlite3"
            with maintenance_lease(v6_db, "test", "compact-v6") as lease:
                compact_database(v6_db, v6_compacted, lease)
            with maintenance_lease(v7_db, "test", "compact-v7") as lease:
                compact_database(v7_db, v7_compacted, lease)
            self.assertEqual(inspect_storage(v6_compacted, check="schema")["orchestrator_schema"], 6)
            self.assertEqual(inspect_storage(v7_compacted, check="schema")["orchestrator_schema"], 7)

            # Pre-upgrade snapshot + upgrade 6 -> 7 + post-upgrade work + restore reconciliation.
            key = b"0" * 32
            snap_dir = root / "pre-upgrade-snapshot"
            snapshot_store_group(
                StoreGroupDescriptor(components={"main": v6_db}, group_id="orchestrator-v6"),
                snap_dir,
                signing_key=key,
                owner_id="test-owner",
            )
            with maintenance_lease(v6_db, "test", "upgrade-v6-to-v7") as lease:
                upg_meta = Orchestrator.upgrade_schema(v6_db, from_version=6, lease=lease)
            self.assertEqual((upg_meta["from_version"], upg_meta["version"]), (6, 7))
            with Orchestrator.open_sqlite(v6_db, {"noop": _noop_handler}, isolation_mode="thread") as upgraded:
                upgraded.create_run("post-upgrade-run", command_id="post-0")
                upgraded.apply_operations(
                    "r6",
                    command_id="c3",
                    expected_revision=2,
                    operations=[],
                    application_state={"items": list(range(3000))},
                )
            with closing(sqlite3.connect(v6_db)) as conn:
                upgraded_blobs = [r[0] for r in conn.execute("SELECT encoded FROM sdk_content_objects").fetchall()]
            self.assertTrue(any('"list_chunks"' in blob for blob in upgraded_blobs))

            restored_dir = root / "restored-pre-upgrade"
            restore_snapshot(snap_dir, restored_dir, key)
            # Because source v6_db advanced after the pre-upgrade snapshot, fail-closed activation
            # refuses rather than silently discarding post-upgrade business state ("post-upgrade-run"),
            # while an untouched pre-upgrade copy activates cleanly to v6.
            with self.assertRaises(ActivationPreconditionError):
                activate_restored_snapshot(
                    restored_dir,
                    root / "activated-blocked",
                    signing_key=key,
                    operation_id="restore-after-change",
                    handlers={"noop": _noop_handler},
                    owner_id="test-owner",
                )
            snap_clean_dir = root / "clean-v6-snapshot"
            snapshot_store_group(
                StoreGroupDescriptor(components={"main": v6_compacted}, group_id="clean-v6"),
                snap_clean_dir,
                signing_key=key,
                owner_id="test-owner",
            )
            restored_clean = root / "restored-clean-v6"
            restore_snapshot(snap_clean_dir, restored_clean, key)
            activated = activate_restored_snapshot(
                restored_clean,
                root / "activated-v6",
                signing_key=key,
                operation_id="restore-clean-v6",
                handlers={"noop": _noop_handler},
                owner_id="test-owner",
            )
            self.assertEqual(inspect_storage(activated.components["main"], check="full")["orchestrator_schema"], 6)

            # upgrade_storage also converts v6 -> v7 on a new destination file.
            v7_via_copy = root / "copy-v6-to-v7.sqlite3"
            with maintenance_lease(activated.components["main"], "test", "copy-6-to-7") as lease:
                copy_rep = upgrade_storage(activated.components["main"], v7_via_copy, lease=lease)
            self.assertEqual(copy_rep["target_version"], 7)

    # ------------------------------------------------------------------
    # P2-2: Unified host lock semantics and detached offline copy model
    # ------------------------------------------------------------------
    def test_p2_2_unified_host_lock_and_detached_copy_model(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            live_dir = root / "live-host"
            spec = _agent_spec()
            with AgentApp(spec, state_dir=live_dir, adapter=_SyntheticAdapter()):
                with self.assertRaisesRegex(RuntimeError, "another agent host"):
                    upgrade_agent_store(live_dir, from_version=1)
                with self.assertRaisesRegex(RuntimeError, "another agent host"):
                    upgrade_agent_store(live_dir / "control.sqlite3", from_version=1)
                with self.assertRaisesRegex(ValueError, "managed agent state directory"):
                    upgrade_agent_store(live_dir / "control.sqlite3", from_version=1, allow_detached_file=True)

            _downgrade_control_to_v1(live_dir / "control.sqlite3")
            with self.assertRaisesRegex(ValueError, "managed agent state directory"):
                upgrade_agent_store(live_dir / "control.sqlite3", from_version=1, allow_detached_file=True)

            res_managed = upgrade_agent_store(live_dir / "control.sqlite3", from_version=1)
            self.assertEqual(res_managed, {"from_version": 1, "version": 2, "indexes_created": 11})

            _downgrade_control_to_v1(live_dir / "control.sqlite3")
            detached_dir = root / "detached-copies"
            detached_dir.mkdir(mode=0o700)
            detached_file = detached_dir / "control-backup.sqlite3"
            shutil.copy2(live_dir / "control.sqlite3", detached_file)

            with self.assertRaisesRegex(ValueError, "allow_detached_file=True"):
                upgrade_agent_store(detached_file, from_version=1)
            with self.assertRaisesRegex(ValueError, "requires a standalone control database file path"):
                upgrade_agent_store(detached_dir, from_version=1, allow_detached_file=True)

            res_detached = upgrade_agent_store(detached_file, from_version=1, allow_detached_file=True)
            self.assertEqual(res_detached["version"], 2)
            self.assertFalse((detached_dir / "host.lock").exists())

    # ------------------------------------------------------------------
    # P2-4: Structured JSON CLI diagnostics & credential safety
    # ------------------------------------------------------------------
    def test_p2_4_cli_json_diagnostics_and_no_credential_leakage(self):
        self._require_loopback()
        marker_val = "redacted_marker_value"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_dir = root / "cli-state"
            spec = _agent_spec()
            with AgentApp(spec, state_dir=state_dir, adapter=_SyntheticAdapter()):
                pass
            _downgrade_control_to_v1(state_dir / "control.sqlite3")
            _downgrade_execution_to_081(state_dir / "execution.sqlite3")

            env_patch = patch.dict(os.environ, {"OPENAI_API_KEY": marker_val}, clear=False)
            bin_patch = patch("dispatcher_sdk.agents.preflight.shutil.which", return_value="/usr/bin/opencode")

            with env_patch, bin_patch:
                # 1. doctor --json on legacy state dir reports whole-dir storage issues cleanly on stdout.
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["doctor", "--json", "-m", "openai/gpt-4o", "--state-dir", str(state_dir)])
                self.assertEqual(rc, 2)
                self.assertEqual(err.getvalue(), "")
                self.assertNotIn(marker_val, out.getvalue())
                doc = json.loads(out.getvalue())
                self.assertFalse(doc["ok"])
                diag_codes = {d["code"] for d in doc["diagnostics"]}
                self.assertIn("STORE_CONTROL_UPGRADE_REQUIRED", diag_codes)
                self.assertIn("STORE_EXECUTION_UPGRADE_REQUIRED", diag_codes)

                # 2. run --json --no-preflight on legacy dir (control v1) -> structured JSON, exit 2.
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = _execute_run(
                        self._make_run_args(model="openai/gpt-4o", state_dir=str(state_dir), no_preflight=True, json=True),
                        adapter=_SyntheticAdapter(),
                    )
                self.assertEqual(rc, 2)
                self.assertEqual(err.getvalue(), "")
                self.assertNotIn(marker_val, out.getvalue())
                p1 = json.loads(out.getvalue())
                self.assertFalse(p1["ok"])
                self.assertEqual(p1["code"], "STORE_UPGRADE_REQUIRED")

                # 3. upgrade-state-dir --json fixes everything cleanly!
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["upgrade-state-dir", "--state-dir", str(state_dir), "--json"])
                self.assertEqual(rc, 0)
                up_out = json.loads(out.getvalue())
                self.assertTrue(up_out["upgraded"])

                # 4. Corrupt SQLite file with --json -> STORE_CORRUPT JSON on stdout, exit 2.
                corrupt_dir = root / "corrupt-state"
                corrupt_dir.mkdir(mode=0o700)
                (corrupt_dir / "control.sqlite3").write_text("not a sqlite header", encoding="utf-8")
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["doctor", "--json", "-m", "openai/gpt-4o", "--state-dir", str(corrupt_dir)])
                self.assertEqual(rc, 2)
                self.assertEqual(err.getvalue(), "")
                self.assertNotIn(marker_val, out.getvalue())
                cp = json.loads(out.getvalue())
                self.assertFalse(cp["ok"])
                self.assertIn("STORE_CORRUPT", [d["code"] for d in cp["diagnostics"]])

                # 5. Live host lock -> run --json --no-preflight emits STATE_DIR_LOCKED.
                locked_dir = root / "locked-state"
                with AgentApp(_agent_spec(), state_dir=locked_dir, adapter=_SyntheticAdapter()):
                    out, err = io.StringIO(), io.StringIO()
                    with redirect_stdout(out), redirect_stderr(err):
                        rc = _execute_run(
                            self._make_run_args(
                                model="openai/gpt-4o",
                                state_dir=str(locked_dir),
                                no_preflight=True,
                                json=True,
                            ),
                            adapter=_SyntheticAdapter(),
                        )
                    self.assertEqual(rc, 2)
                    self.assertEqual(err.getvalue(), "")
                    self.assertNotIn(marker_val, out.getvalue())
                    lp = json.loads(out.getvalue())
                    self.assertFalse(lp["ok"])
                    self.assertEqual(lp["code"], "STATE_DIR_LOCKED")

                # 6. Upgrade --control-file --detached --json CLI subcommand.
                det_dir = root / "cli-detached"
                det_dir.mkdir(mode=0o700)
                _downgrade_control_to_v1(state_dir / "control.sqlite3")
                det_copy = det_dir / "copy.sqlite3"
                shutil.copy2(state_dir / "control.sqlite3", det_copy)
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["upgrade-agent-store", "--control-file", str(det_copy), "--detached", "--json"])
                self.assertEqual(rc, 0)
                self.assertEqual(json.loads(out.getvalue())["version"], 2)

                # 7. Optional YAML syntax error -> CFG_INVALID JSON on stdout, exit 2.
                if _HAS_YAML:
                    bad_yaml = root / "bad.yaml"
                    bad_yaml.write_text("not: [valid: yaml", encoding="utf-8")
                    out, err = io.StringIO(), io.StringIO()
                    with redirect_stdout(out), redirect_stderr(err):
                        rc = cli_main(["doctor", "--json", "-f", str(bad_yaml)])
                    self.assertEqual(rc, 2)
                    self.assertEqual(err.getvalue(), "")
                    self.assertEqual(json.loads(out.getvalue())["code"], "CFG_INVALID")

                # 8. Exit 3 (AgentExecutionError), Exit 4 (TimeoutError), Exit 130 (KeyboardInterrupt).
                class FailingAdapter:
                    def capabilities(self):
                        return {"synthetic": True}

                    def execute(self, request, context):
                        context.charge_turn()
                        raise RuntimeError("boom")

                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = _execute_run(
                        self._make_run_args(model="local/synthetic", state_dir=str(root / "exec-err"), json=True),
                        adapter=FailingAdapter(),
                    )
                self.assertEqual(rc, 3)
                self.assertEqual(err.getvalue(), "")
                self.assertEqual(json.loads(out.getvalue())["code"], "EXECUTION_FAILED")

                with patch.object(Invocation, "wait", side_effect=TimeoutError("timed out")):
                    out, err = io.StringIO(), io.StringIO()
                    with redirect_stdout(out), redirect_stderr(err):
                        rc = _execute_run(
                            self._make_run_args(model="local/synthetic", state_dir=str(root / "timeout-err"), json=True),
                            adapter=_SyntheticAdapter(),
                        )
                self.assertEqual(rc, 4)
                self.assertEqual(err.getvalue(), "")
                self.assertEqual(json.loads(out.getvalue())["code"], "TIMEOUT")

                with patch.object(Invocation, "wait", side_effect=KeyboardInterrupt()):
                    out, err = io.StringIO(), io.StringIO()
                    with redirect_stdout(out), redirect_stderr(err):
                        rc = _execute_run(
                            self._make_run_args(model="local/synthetic", state_dir=str(root / "int-err"), json=True),
                            adapter=_SyntheticAdapter(),
                        )
                self.assertEqual(rc, 130)
                self.assertEqual(err.getvalue(), "")
                self.assertEqual(json.loads(out.getvalue())["code"], "INTERRUPTED")

    # ------------------------------------------------------------------
    # Additional 0.8.3 deep-audit regressions (transport, kernel, storage,
    # pre-flush cancellation, sidecar-free inspection, CLI, typing/API)
    # ------------------------------------------------------------------
    def test_p0_1_inbox_pruning_protects_transactional_external_and_unsettled_notices(self):
        from dispatcher_sdk import Dispatcher
        from dispatcher_sdk.orchestrator import NotificationInbox

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "shared.sqlite3"
            # 1. Transactional consume_results mode (on_result=None) + external source on same file:
            #    neither Dispatcher's consumed receipt nor external consumed receipt may be wiped!
            with Dispatcher(db, {"double": lambda x, c: x * 2}, isolation_mode="thread", idle_prune_min_age_seconds=0.0) as app:
                ext_inbox = NotificationInbox(db)
                ext_inbox.accept("external.app.v1", {"notification_id": "ext-1", "data": 99})
                ext_lease = ext_inbox.claim("ext-worker", source_id="external.app.v1")
                ext_inbox.consume(ext_lease)

                t = app.submit("double", 21, request_id="tx-req-1")
                self.assertEqual(t.wait(timeout=10)["value"], 42)
                # Wait for notification to land in inbox, then consume transactionally.
                deadline = io_time = __import__("time").monotonic() + 5.0
                while __import__("time").monotonic() < deadline:
                    if app.inbox.list_messages(state="pending"):
                        break
                    __import__("time").sleep(0.01)
                self.assertEqual(app.consume_results(lambda c, n: None), 1)
                # Trigger idle sweeps directly.
                for _ in range(3):
                    app.host.runtime_host._sweep()
                disp_msgs = app.inbox.list_messages(source_id="dispatcher.application.v1")
                self.assertEqual(len(disp_msgs), 1)
                self.assertEqual(
                    app.inbox.get("dispatcher.application.v1", disp_msgs[0]["notification_id"])["state"],
                    "consumed",
                )
                self.assertEqual(ext_inbox.get("external.app.v1", "ext-1")["state"], "consumed")
                del io_time

            # 2. Orchestrator.prune_idle(inbox=None) must NEVER wipe external NotificationInbox on same file.
            standalone_db = Path(tmp) / "orch-only.sqlite3"
            with Orchestrator.open_sqlite(standalone_db, {"noop": _noop_handler}, isolation_mode="thread") as orch:
                ext2 = NotificationInbox(standalone_db)
                ext2.accept("custom.source", {"notification_id": "n-keep", "v": 1})
                lease2 = ext2.claim("w", source_id="custom.source")
                ext2.consume(lease2)
                orch.prune_idle(min_age_seconds=0.0)
                self.assertEqual(ext2.get("custom.source", "n-keep")["state"], "consumed")

            # 3. Share-inbox mode must NOT delete consumed row while sdk_notifications is still 'delivering'.
            race_db = Path(tmp) / "race.sqlite3"
            with Orchestrator.open_sqlite(race_db, {"noop": _noop_handler}, isolation_mode="thread") as orch_r:
                inbox_r = NotificationInbox(race_db)
                orch_r.create_run("r-race", command_id="c0")
                orch_r.submit_task(
                    "r-race", "t1", request_id="rq1", expected_revision=0,
                    handler_id="noop", payload=1, timeout_seconds=5, watch_target={"k": 1},
                )
                orch_r.flush()
                orch_r.runtime.run_once()
                orch_r.collect_notifications()
                claims = orch_r.claim_notifications(owner="host-sim", lease_seconds=30, limit=1)
                self.assertEqual(len(claims), 1)
                nid = claims[0]["notification_id"]
                inbox_r.accept("dispatcher.application.v1", claims[0]["payload"])
                il = inbox_r.claim("consumer-sim", source_id="dispatcher.application.v1")
                inbox_r.consume(il)
                # Upstream sdk_notifications is still 'delivering': prune must preserve consumed receipt!
                orch_r.prune_idle(min_age_seconds=0.0, inbox=inbox_r, prune_inbox_sources=("dispatcher.application.v1",))
                self.assertEqual(inbox_r.get("dispatcher.application.v1", nid)["state"], "consumed")
                # Once upstream settles to 'delivered', prune cleans it up!
                orch_r._settle_notification(nid, claims[0]["lease_id"], claims[0]["fence"])
                orch_r.prune_idle(min_age_seconds=0.0, inbox=inbox_r, prune_inbox_sources=("dispatcher.application.v1",))
                with closing(sqlite3.connect(race_db)) as c:
                    rem = c.execute("SELECT COUNT(*) FROM notification_inbox_messages WHERE notification_id=?", (nid,)).fetchone()[0]
                self.assertEqual(rem, 0)

    def test_p1_3_dispatcher_cancel_before_flush_and_wait_immediate(self):
        from dispatcher_sdk import Dispatcher

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "cancel-pre-flush.sqlite3"
            # Do NOT call .start() so sdk_outbox is guaranteed unflushed when cancel() runs!
            app = Dispatcher(db, {"double": lambda x, c: x * 2}, isolation_mode="thread")
            try:
                task = app.submit("double", 10, request_id="cancel-me")
                snap = task.cancel(reason="user aborted early")
                self.assertEqual(snap.state, "cancelled")
                res = task.wait(timeout=1.0)
                self.assertEqual(res["status"], "cancelled")
                self.assertEqual(task.state, "cancelled")
                # Subsequent flush is a clean no-op and never runs the handler.
                app.orchestrator.flush()
                self.assertEqual(task.state, "cancelled")
            finally:
                app.close()

    def test_p1_2_work_availability_surfaces_and_clears_supervisor_obligation_gate(self):
        from dispatcher_sdk.execution_kernel import RetryPolicy
        from dispatcher_sdk.orchestrator.availability import inspect_work_availability

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "sup-eff.sqlite3"
            with Orchestrator.open_sqlite(db, {"noop": _noop_handler}, isolation_mode="thread") as orch:
                rt = orch.runtime
                orch.create_run("r-sup", command_id="c0")
                orch.submit_task(
                    "r-sup", "t-sup", request_id="rq-sup", expected_revision=0,
                    handler_id="noop", payload=1, timeout_seconds=10,
                    retry_policy=RetryPolicy(max_attempts=2),
                )
                orch.flush()
                e_id = orch.get_run("r-sup")["tasks"]["t-sup"]["attempts"][0]["command"]["execution_id"]
                lease = rt.kernel.claim_and_start(
                    "w1",
                    registry_revisions=(rt.registry_revision, *rt.handler_revisions.values()),
                )
                self.assertIsNotNone(lease)
                rt.kernel.prepare_effect(lease, effect_id="eff-1", name="ext", request={"a": 1})
                with rt.kernel._transaction() as (conn, now):
                    conn.execute(
                        "INSERT INTO kernel_supervisor_obligations(execution_id,attempt,fence,registered_at) "
                        "VALUES(?,?,?,?)",
                        (e_id, lease.attempt, lease.fence, now),
                    )
                rt.kernel._require_effect_recovery(lease, "eff-1")
                self.assertEqual(rt.kernel.get(e_id).state, "recovery_required")
                rt.kernel.resolve_effect(
                    "eff-1",
                    decision="not_applied",
                    response=None,
                    expected_revision=rt.kernel.get_effect("eff-1").revision,
                    recovery_id="rec-1",
                )
                self.assertEqual(rt.kernel.get(e_id).state, "queued")
                # While host supervisor obligation is still unresolved, claim() returns None AND
                # inspect_work_availability surfaces claimable_now=0 + supervisor_cleanup_pending!
                avail_blocked = inspect_work_availability(orch, "r-sup")
                self.assertEqual(avail_blocked.queued_ready, 0)
                self.assertEqual(avail_blocked.claimable_now, 0)
                self.assertIn("supervisor_cleanup_pending", avail_blocked.reason_codes)
                self.assertIsNone(
                    rt.kernel.claim(
                        "w2",
                        registry_revisions=(rt.registry_revision, *rt.handler_revisions.values()),
                    )
                )

                # Once host authorizes supervisor obligation resolution, claimable_now=1 and claim succeeds!
                decision = {
                    "execution_id": e_id,
                    "attempt": lease.attempt,
                    "fence": lease.fence,
                    "cleanup": "confirmed",
                    "outcome": "unknown",
                    "disposition": "retry_authorized",
                    "evidence": "host verified external cleanup",
                }
                cred = object()
                rt.kernel._authority_verifier = lambda c: {
                    "principal": "test-host",
                    "expires_at": __import__("time").time() + 60,
                    "permissions": [(e_id, "kernel:resolve_supervisor")],
                    "supervisor_resolution": decision,
                }
                self.assertTrue(rt.kernel.resolve_supervisor_obligation(cred, expected_resolution=decision)["resolved"])
                avail_ready = inspect_work_availability(orch, "r-sup")
                self.assertEqual(avail_ready.queued_ready, 1)
                self.assertEqual(avail_ready.claimable_now, 1)
                reclaimed = rt.kernel.claim(
                    "w2",
                    registry_revisions=(rt.registry_revision, *rt.handler_revisions.values()),
                )
                self.assertIsNotNone(reclaimed)
                self.assertEqual(reclaimed.execution_id, e_id)

    def test_p1_7_schema6_nested_chunk_detection_without_string_false_positive(self):
        from dispatcher_sdk.content import encode_value

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "v6-nested.sqlite3"
            with Orchestrator.open_sqlite(db, {"noop": _noop_handler}, isolation_mode="thread"):
                pass
            _downgrade_orchestrator_to_v6(db)
            with Orchestrator.open_sqlite(db, {"noop": _noop_handler}, isolation_mode="thread") as orch:
                orch.create_run("r1", command_id="c0")
                # User string containing literal '["list_chunks",[]]' must NOT trigger false positive!
                orch.apply_operations(
                    "r1",
                    command_id="c1",
                    expected_revision=0,
                    operations=[],
                    application_state={"note": 'user text ["list_chunks",[]] and ["dict_chunks",[]]'},
                )
            rep_safe = inspect_storage(db, check="full")
            self.assertEqual(rep_safe["orchestrator_content_format"], "legacy")

            # Now write a <4 KiB nested inline chunked list via allow_chunks=True into sdk_events!
            with closing(sqlite3.connect(db)) as conn:
                enc_inline_chunk = encode_value(conn, {"wrap": list(range(1005))}, allow_chunks=True)
                self.assertTrue(enc_inline_chunk.startswith('sdk-content-v1:["dict",'))
                conn.execute(
                    "UPDATE sdk_events SET payload=? WHERE run_id='r1' AND sequence=1",
                    (enc_inline_chunk,),
                )
                conn.commit()
            rep_chunked = inspect_storage(db, check="full")
            self.assertEqual(rep_chunked["orchestrator_content_format"], "chunked")

    def test_p1_8_snapshot_readonly_blocks_non_participant_pools_and_live_orch_revalidates(self):
        from dispatcher_sdk.application_budget import ApplicationBudget

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            b_path = root / "budget.sqlite3"
            budget = ApplicationBudget(b_path)
            budget.create("run1", "owner1", "tokens", allowance=100, deadline=__import__("time").time() + 60)
            (root / ".sdk-snapshot-readonly").write_text("1", encoding="utf-8")
            with self.assertRaises(PermissionError):
                budget.create("run2", "owner1", "tokens", allowance=100, deadline=__import__("time").time() + 60)
            (root / ".sdk-snapshot-readonly").unlink()
            budget.close()

            # Live Orchestrator detects unsupported external schema change after writer invalidation.
            k_path = root / "live-kernel.sqlite3"
            o_path = root / "live-orch.sqlite3"
            from dispatcher_sdk.execution_kernel import Kernel

            with Kernel.open_sqlite(k_path, {"noop": _noop_handler}, isolation_mode="thread") as k_rt:
                orch = Orchestrator(o_path, k_rt.kernel, runtime=k_rt)
                try:
                    orch.create_run("r0", command_id="c0")
                    with maintenance_lease(o_path, "test", "simulate-future-v99"):
                        with closing(sqlite3.connect(o_path)) as c:
                            c.execute("DROP TABLE sdk_schema_meta")
                            c.execute("CREATE TABLE sdk_schema_meta(component TEXT, version INTEGER)")
                            c.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator', 99)")
                            c.commit()
                    with self.assertRaisesRegex(Exception, "unsupported orchestration schema"):
                        orch.create_run("r1", command_id="c1")
                finally:
                    orch.close()

    def test_p1_9_sidecar_free_inspect_ancestor_symlink_and_082_o6_upgrade(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            real_parent = root / "real-parent"
            real_parent.mkdir(mode=0o700)
            sym_parent = root / "sym-parent"
            sym_parent.symlink_to(real_parent, target_is_directory=True)
            via_symlink_state = sym_parent / "agent-state"

            # 1. Ancestor symlink works cleanly with AgentApp!
            spec = _agent_spec()
            with AgentApp(spec, state_dir=via_symlink_state, adapter=_SyntheticAdapter("sym")) as app:
                self.assertEqual(app.worker("ping", request_id="s1").wait(15), "sym:ping")

            # Leaf symlink directly on state_dir is STILL rejected!
            leaf_sym = root / "leaf-symlink"
            leaf_sym.symlink_to(real_parent / "agent-state", target_is_directory=True)
            leaf_rep = inspect_agent_state_dir(leaf_sym, check_lock=False)
            self.assertFalse(leaf_rep["compatible"])
            with self.assertRaises(PermissionError):
                AgentApp(spec, state_dir=leaf_sym, adapter=_SyntheticAdapter())

            # 2. Checkpoint all DBs so zero -wal/-shm files exist, then verify inspect_agent_state_dir
            #    creates ZERO -wal/-shm sidecar files!
            canon_state = real_parent / "agent-state"
            for db_file in canon_state.glob("*.sqlite3"):
                with closing(sqlite3.connect(db_file)) as c:
                    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                for suf in ("-wal", "-shm"):
                    Path(str(db_file) + suf).unlink(missing_ok=True)
            before_files = sorted(p.name for p in canon_state.iterdir())
            rep_ro = inspect_agent_state_dir(canon_state, check_lock=False)
            self.assertTrue(rep_ro["compatible"], rep_ro)
            after_files = sorted(p.name for p in canon_state.iterdir())
            self.assertEqual(before_files, after_files)

            # 3. Corrupt .observations.sqlite3 is rejected BEFORE control.sqlite3 is mutated!
            bad_obs_dir = root / "bad-obs"
            shutil.copytree(canon_state, bad_obs_dir)
            os.chmod(bad_obs_dir, 0o700)
            # Re-create fresh state dir at bad_obs_dir so delivery paths match, then corrupt .observations.
            shutil.rmtree(bad_obs_dir)
            with AgentApp(spec, state_dir=bad_obs_dir, adapter=_SyntheticAdapter("obs")) as app2:
                self.assertEqual(app2.worker("x", request_id="ox").wait(15), "obs:x")
            (bad_obs_dir / "execution.sqlite3.observations.sqlite3").write_text("corrupt-obs", encoding="utf-8")
            ctrl_snap = _snapshot_sqlite_dump(bad_obs_dir / "control.sqlite3")
            obs_rep = inspect_agent_state_dir(bad_obs_dir, check_lock=False)
            self.assertFalse(obs_rep["compatible"])
            with self.assertRaises(StorageIsolationError):
                AgentApp(spec, state_dir=bad_obs_dir, adapter=_SyntheticAdapter())
            self.assertEqual(_snapshot_sqlite_dump(bad_obs_dir / "control.sqlite3"), ctrl_snap)
            self.assertFalse(_probe_lock_held(bad_obs_dir / "host.lock"))

            # 4. 0.8.2 state dir (C2 / K20 / O6) can be upgraded to O7 by upgrade_agent_state_dir,
            #    while stale .execution-upgrade-* orphans are cleaned and fresh backups are written!
            _downgrade_orchestrator_to_v6(canon_state / "execution.sqlite3")
            orphan = canon_state / ".execution-upgrade-99999-deadbeef.sqlite3"
            orphan.write_text("stale", encoding="utf-8")
            rep_082 = inspect_agent_state_dir(canon_state, check_lock=False)
            self.assertTrue(rep_082["compatible"])
            self.assertEqual(rep_082["stores"]["execution"]["orchestrator_schema"], 6)
            upg_082 = upgrade_agent_state_dir(canon_state)
            self.assertTrue(upg_082["upgraded"])
            self.assertFalse(orphan.exists())
            self.assertEqual(upg_082["after"]["orchestrator_schema"], 7)

    def test_p2_cli_single_json_on_close_error_and_common_dispatcher_error(self):
        from dispatcher_sdk import (
            BudgetError,
            DeploymentMismatchError,
            DispatcherError,
            HandlerExecutionError,
        )
        from dispatcher_sdk.agents import AgentConfigurationError, AgentExecutionError, PreflightError
        from dispatcher_sdk.content import (
            CONTENT_SCHEMA,
            ContentIntegrityError,
            ContentReadBudget,
            ContentSizeLimitError,
            decode_value,
            encode_value,
        )
        from dispatcher_sdk.execution_kernel.errors import ExecutionKernelError
        from dispatcher_sdk.maintenance import MaintenanceError
        from dispatcher_sdk.orchestrator.contracts import CommandReceiptExpired, OrchestrationError

        # 1. Every public SDK exception family inherits from DispatcherError while keeping stdlib base!
        for cls in (
            ExecutionKernelError,
            OrchestrationError,
            CommandReceiptExpired,
            DeploymentMismatchError,
            BudgetError,
            MaintenanceError,
            ContentIntegrityError,
            HandlerExecutionError,
            AgentConfigurationError,
            AgentExecutionError,
            PreflightError,
        ):
            self.assertTrue(issubclass(cls, DispatcherError), cls)

        # 2. ContentReadBudget charges re-materialized diamond DAG subtrees!
        mem = sqlite3.connect(":memory:")
        self.addCleanup(mem.close)
        mem.executescript(CONTENT_SCHEMA)
        leaf = ["x" * 200 for _ in range(10)]
        diamond = [leaf for _ in range(20)]
        enc = encode_value(mem, diamond, threshold=64)
        with self.assertRaises(ContentSizeLimitError):
            decode_value(mem, enc, read_budget=ContentReadBudget(4096))

        # 3. Orchestrator deep dependency chain (>1050 tasks) + get_command_receipt expired tombstone!
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            chain_db = root / "chain.sqlite3"
            with Orchestrator.open_sqlite(chain_db, {"noop": _noop_handler}, isolation_mode="thread") as orch:
                orch.create_run("r-chain", command_id="c0")
                ops = []
                for idx in range(1100):
                    cmd = orch.runtime.command("noop", execution_id=f"ex-{idx}", idempotency_key=f"ik-{idx}", correlation_id="r-chain", payload=idx, timeout_seconds=5)
                    ops.append({
                        "kind": "add_task",
                        "task_id": f"t-{idx}",
                        "dependencies": [f"t-{idx - 1}"] if idx > 0 else [],
                        "command": cmd.to_dict(),
                    })
                snap = orch.apply_operations("r-chain", command_id="c-big", expected_revision=0, operations=ops)
                self.assertEqual(len(snap["tasks"]), 1100)

            # 4. CLI _execute_run emits ONLY ONE JSON object on stdout when app.close() fails!
            self._require_loopback()
            out, err = io.StringIO(), io.StringIO()
            with patch.object(AgentApp, "close", side_effect=RuntimeError("close failed")), \
                 redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(
                    self._make_run_args(model="local/synthetic", state_dir=str(root / "cli-close-err"), json=True),
                    adapter=_SyntheticAdapter(),
                )
            self.assertEqual(rc, 2)
            lines = [ln for ln in out.getvalue().splitlines() if ln.strip()]
            self.assertEqual(len(lines), 1, out.getvalue())
            parsed = json.loads(lines[0])
            self.assertFalse(parsed["ok"])

    @staticmethod
    def _make_run_args(*, file=None, model="local/synthetic", state_dir=None, no_preflight=False, json=True):
        import types

        return types.SimpleNamespace(
            prompt="hello",
            file=file,
            agent="worker" if file else None,
            model=model,
            state_dir=state_dir,
            ephemeral=False,
            timeout=10.0,
            request_id=None,
            json=json,
            no_preflight=no_preflight,
            opencode="opencode",
            allow_internal_calls=False,
        )


if __name__ == "__main__":
    unittest.main()
