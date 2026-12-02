"""Cancellation evidence must survive restart without inventing cleanup proof."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
import ctypes
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from dispatcher_sdk.execution_kernel import CASConflictError, EffectRecoveryRequiredError, RetryPolicy, Runtime, SandboxHandler, SandboxSpec, SandboxOutcomeUnknown
from dispatcher_sdk.execution_kernel.cancellation import CancellationJournal, inspect_cancellation_journal
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.orchestrator import Orchestrator, Operations, inspect_cancellation
from tests.test_runtime_host import wait_until
from tests.test_runtime_host_cancel_tree import cancellable_process_tree
from tests.test_sandbox_runtime import FileBackend
from tests._acceptance_evidence import retained_directory
from tests._storage_evidence import StorageEvidence


def echo(payload, context):
    return payload


def kill_supervisor_and_keep_running(payload, context):
    supervisor = os.getppid()
    if supervisor == payload["test_pid"]:
        raise RuntimeError("test handler must run below its own supervisor")
    Path(payload["pid_path"]).write_text(str(os.getpid()))
    os.kill(supervisor, signal.SIGKILL)
    time.sleep(20)
    return {"unexpected": True}


kill_supervisor_and_keep_running.__execution_kernel_revision__ = "cancellation-supervisor-death-v1"


def _crash_after_commit(root):
    runtime = Runtime(str(Path(root) / "kernel.db"), {"echo": echo}, isolation_mode="thread",
                      cancellation_journal_path=str(Path(root) / "cancel.db"), source_id="test-source")
    original = runtime.kernel.cancel
    def commit_and_exit(*args, **kwargs):
        original(*args, **kwargs)
        os._exit(73)
    runtime.kernel.cancel = commit_and_exit
    runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)


def _tree_with_effect(payload, context):
    Path(payload["root"], "supervisor.pid").write_text(str(os.getppid()))
    return context.effects.execute_once("tree-effect", "external", {},
        lambda: cancellable_process_tree(payload, context))


_tree_with_effect.__execution_kernel_revision__ = "nested-tree-effect-v1"


@contextmanager
def _fail_caller_read_after_cancellation(runtime):
    kernel = runtime.kernel
    cancel, get = kernel.cancel, kernel.get
    caller = threading.get_ident()
    committed = []

    def commit(*args, **kwargs):
        try:
            return cancel(*args, **kwargs)
        except EffectRecoveryRequiredError as error:
            committed.append(error)
            raise

    def read(*args, **kwargs):
        if committed and threading.get_ident() == caller:
            raise sqlite3.OperationalError("injected read failure after cancellation commit")
        return get(*args, **kwargs)

    with patch.object(kernel, "cancel", side_effect=commit), patch.object(kernel, "get", side_effect=read):
        yield committed


def _die_cancelling_tree(root):
    root = Path(root)
    runtime = Runtime(str(root / "kernel.db"), {"tree": _tree_with_effect}, isolation_mode="process",
                      cancellation_journal_path=str(root / "cancel.db"), source_id="test-source")
    threading.Thread(target=runtime.run_once, daemon=True).start()
    wait_until(lambda: (root / "tree.json").exists(), timeout=8)
    wait_until(lambda: (root / "cancel-now").exists(), timeout=8)
    cancel = runtime.kernel.cancel

    def die_after_revocation(*args, **kwargs):
        try:
            cancel(*args, **kwargs)
        except EffectRecoveryRequiredError:
            os._exit(73)
        raise AssertionError("expected the original performing effect to require recovery")

    runtime.kernel.cancel = die_after_revocation
    runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)


class CancellationReportTests(unittest.TestCase):
    def setUp(self):
        if self._testMethodName in (
                "test_reopened_thread_runtime_cannot_prove_externally_claimed_cleanup",
                "test_post_commit_journal_failure_still_reaps_real_process_tree"):
            self.root = retained_directory("sdk-reopened-cancellation-report-")
            return
        if self._testMethodName in (
                "test_settlement_cleanup_requires_matching_generation_and_native_source",
                "test_collected_remote_result_does_not_imply_cleanup_succeeded"):
            self.root = retained_directory("sdk-cancellation-report-")
            self.reader_evidence = {"test": self.id(), "synthetic_notes": []}
            self.storage_evidence = StorageEvidence(self.root, self)
            self.storage_evidence.start(include_kernel=True)
            self.addCleanup(self.storage_evidence.stop)
            self.addCleanup(self.save_reader_evidence)
            return
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def tearDown(self):
        if hasattr(self, "reader_evidence"):
            self.save_reader_evidence(phase="before_cleanup")

    def save_reader_evidence(self, *, phase="cleanup"):
        try:
            self.storage_evidence.save(phase=phase, checkpoint=self.reader_evidence)
            path = self.root / "synthetic-reader-inputs.json"
            path.write_text(json.dumps(self.reader_evidence, indent=2))
            print("cancellation_reader_evidence=" + str(path), flush=True)
        except Exception as error:
            # Optional diagnostics must preserve the original reader failure.
            print("cancellation_reader_evidence_error=" + repr(error), flush=True)

    def seed_cleanup_note(self, journal, identity, evidence):
        # These two reader fixtures author synthetic inputs. Production note()
        # durability and its fixed budget are exercised by separate tests.
        seed = {"kind": "synthetic_reader_input", "began": time.monotonic(),
                "journal_path": journal.path, "source_id": journal.source_id,
                "kernel_path": journal.kernel_path, "identity": dict(identity),
                "evidence_json": json.dumps(evidence)}
        self.reader_evidence["synthetic_notes"].append(seed)
        try:
            uri = Path(journal.path).resolve().as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True)) as connection:
                connection.row_factory = sqlite3.Row
                with connection:
                    cursor = connection.execute(
                        "INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) "
                        "VALUES(?,?,?,?,?,?,?)", (str(uuid4()), identity["execution_id"],
                            identity["attempt"], identity["fence"], "process_cleanup",
                            seed["evidence_json"], time.time()))
                    row = dict(connection.execute("SELECT * FROM settlement_notes WHERE sequence=?",
                                                  (cursor.lastrowid,)).fetchone())
                    seed["binding"] = [dict(item) for item in connection.execute("SELECT * FROM settlement_meta")]
                seed["committed_row"] = row
            return row
        except Exception as error:
            seed["error"] = {"type": type(error).__name__, "message": str(error)}
            raise
        finally:
            seed["returned"] = time.monotonic()

    def stack(self, handlers=None, isolation="thread"):
        runtime = Runtime(str(self.root / "kernel.db"), handlers or {"echo": echo},
                          isolation_mode=isolation, cancellation_journal_path=str(self.root / "cancel.db"),
                          source_id="test-source")
        sdk = Orchestrator(self.root / "app.db", runtime.kernel, runtime=runtime)
        return runtime, sdk

    def setup_task(self, runtime, sdk, handler="echo", payload=None, dispatch=True, retry_policy=None):
        sdk.create_run("run", command_id="create")
        command = runtime.command(handler, execution_id="x", idempotency_key="x",
                                  correlation_id="run", payload=payload or {}, timeout_seconds=40,
                                  retry_policy=retry_policy or RetryPolicy())
        operations = [Operations.add_task("task", command)]
        if dispatch:
            operations.append(Operations.dispatch("task"))
        sdk.apply_operations("run", command_id="add", expected_revision=0, operations=operations)
        if dispatch:
            self.flush_pending(sdk)
        return command

    def flush_pending(self, sdk, *, timeout=5.0):
        deadline = time.monotonic() + timeout
        while True:
            sdk.flush()
            with closing(sqlite3.connect(sdk.db_path)) as connection:
                undelivered = connection.execute(
                    "SELECT COUNT(*) FROM sdk_outbox WHERE delivered=0"
                ).fetchone()[0]
            if not undelivered or time.monotonic() >= deadline:
                return
            time.sleep(.02)

    def cancel_task(self, sdk):
        sdk.apply_operations("run", command_id="cancel", expected_revision=sdk.get_run("run")["revision"],
                             operations=[Operations.cancel("task", reason="requested")])

    def report(self, sdk, **kwargs):
        return inspect_cancellation(sdk, "run", **kwargs).executions[0]

    def test_before_dispatch_has_no_execution_or_cleanup_claim(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk, dispatch=False)
            self.cancel_task(sdk)
            report = self.report(sdk)
            self.assertEqual(report.request_committed.status, "confirmed")
            self.assertEqual(report.command_delivered.status, "not_applicable")
            self.assertIsNone(report.execution_state)
            self.assertEqual(report.local_process_tree_reaped.status, "not_applicable")
            self.assertEqual(report.external_outcome.status, "unknown")

    def test_cancelled_task_does_not_cancel_run_with_running_sibling(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            self.cancel_task(sdk)
            self.flush_pending(sdk)
            sibling = runtime.command("echo", execution_id="sibling", idempotency_key="sibling",
                                      correlation_id="run", payload={}, timeout_seconds=40)
            sdk.apply_operations("run", command_id="sibling", expected_revision=sdk.get_run("run")["revision"],
                                 operations=[Operations.add_task("sibling", sibling), Operations.dispatch("sibling")])
            self.flush_pending(sdk)
            lease = runtime.kernel.claim("external-sibling")
            runtime.kernel.start(lease)
            sdk.sync_execution("sibling")
            report = inspect_cancellation(sdk, "run")
            self.assertEqual(report.run_state, "running")
            self.assertIsNone(report.run_terminal_state)
            by_task = {item.task_id: item for item in report.executions}
            self.assertEqual(by_task["task"].task_terminal_state, "cancelled")
            self.assertEqual(by_task["sibling"].execution_state, "running")
            self.assertIsNone(by_task["sibling"].task_terminal_state)
            runtime.cancel("sibling", expected_revision=runtime.kernel.get("sibling").revision, timeout_seconds=5)

    def test_paging_and_explicit_historical_execution_keep_attempt_identity(self):
        runtime, sdk = self.stack()
        with runtime:
            old_command = self.setup_task(runtime, sdk)
            self.cancel_task(sdk)
            self.flush_pending(sdk)
            successor = replace(old_command, execution_id="x2", idempotency_key="x2")
            other = replace(old_command, execution_id="z", idempotency_key="z")
            sdk.apply_operations("run", command_id="next", expected_revision=sdk.get_run("run")["revision"],
                                 operations=[Operations.new_attempt("task", successor), Operations.add_task("z", other)])
            first = inspect_cancellation(sdk, "run", limit=1)
            self.assertTrue(first.truncated)
            self.assertEqual(first.executions[0].execution_id, "x2")
            self.assertEqual(first.executions[0].application_attempt, 1)
            self.assertEqual(first.executions[0].receipt_ids, ())
            second = inspect_cancellation(sdk, "run", limit=1, after_task_id=first.next_task_id)
            self.assertFalse(second.truncated)
            self.assertEqual([item.execution_id for item in second.executions], ["z"])
            historical = self.report(sdk, execution_id="x")
            self.assertEqual(historical.execution_id, "x")
            self.assertEqual(historical.application_attempt, 0)
            self.assertEqual(historical.task_terminal_state, "cancelled")
            self.assertTrue(historical.receipt_ids)

    def test_pending_delivery_does_not_revoke_authority_or_mutate_sqlite(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            self.cancel_task(sdk)
            paths = [self.root / name for name in ("kernel.db", "app.db", "cancel.db")]
            def dump():
                result = []
                for path in paths:
                    with closing(sqlite3.connect(path)) as connection:
                        result.append(tuple(connection.iterdump()))
                return result
            before = dump()
            with patch.object(runtime, "cancel", side_effect=AssertionError("read must not cancel")), \
                 patch.object(runtime, "recover_sandboxes", side_effect=AssertionError("read must not recover")):
                report = self.report(sdk)
            self.assertEqual(report.request_committed.status, "confirmed")
            self.assertEqual(report.command_delivered.status, "pending")
            self.assertEqual(report.execution_authority_revoked.status, "pending")
            self.assertEqual(report.local_process_tree_reaped.status, "unknown")
            self.assertEqual(before, dump())

    def test_running_thread_cancel_never_claims_thread_termination(self):
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        def blocked(payload, context):
            started.set()
            try:
                release.wait(10)
                return "late"
            finally:
                finished.set()
        blocked.__execution_kernel_revision__ = "cancellation-report-thread-v1"
        runtime, sdk = self.stack({"blocked": blocked})
        try:
            self.setup_task(runtime, sdk, handler="blocked")
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(runtime.run_once)
                try:
                    self.assertTrue(started.wait(5))
                    self.cancel_task(sdk)
                    self.flush_pending(sdk)
                    report = self.report(sdk)
                    self.assertEqual(report.execution_authority_revoked.status, "confirmed")
                    self.assertEqual(report.local_process_tree_reaped.status, "not_applicable")
                    self.assertFalse(finished.is_set())
                finally:
                    release.set()
                future.result(timeout=10)
            self.assertEqual(runtime.kernel.get("x").state, "cancelled")
        finally:
            release.set()
            runtime.close()

    def test_post_commit_read_failure_cannot_leave_running_thread_authorized(self):
        started, release = threading.Event(), threading.Event()

        def perform():
            started.set()
            release.wait(10)
            return "late"

        def blocked(payload, context):
            return context.effects.execute_once("thread-effect", "external", {}, perform)

        blocked.__execution_kernel_revision__ = "cancel-read-thread-v1"
        runtime, sdk = self.stack({"blocked": blocked})
        with runtime, ThreadPoolExecutor(max_workers=1) as executor:
            self.setup_task(runtime, sdk, "blocked")
            future = executor.submit(runtime.run_once)
            try:
                self.assertTrue(started.wait(5))
                current = runtime.kernel.get("x")
                identity = ("x", current.attempt, current.fence)
                authority = runtime._thread_authority_by_execution[identity]
                self.assertTrue(authority.is_set())
                with _fail_caller_read_after_cancellation(runtime) as committed:
                    with self.assertRaises((EffectRecoveryRequiredError, sqlite3.OperationalError)) as caught:
                        runtime.cancel("x", expected_revision=current.revision, timeout_seconds=5)
                self.assertEqual(runtime.kernel.get("x").state, "recovery_required")
                self.assertFalse(authority.is_set(), f"commit was followed by {caught.exception!r}")
                self.assertIs(caught.exception, committed[0])
                report = self.report(sdk)
                self.assertEqual((report.kernel_attempt, report.fence), identity[1:])
                self.assertEqual(report.local_process_tree_reaped.status, "not_applicable")
                self.assertEqual(report.external_outcome.status, "unknown")
            finally:
                release.set()
            future.result(timeout=10)

    @unittest.skipUnless(sys.platform == "linux", "requires Linux process containment")
    def test_post_commit_read_failure_cannot_leave_process_tree_running(self):
        runtime, sdk = self.stack({"tree": _tree_with_effect}, "process")
        with runtime, ThreadPoolExecutor(max_workers=1) as executor:
            self.setup_task(runtime, sdk, "tree", {"root": str(self.root)})
            future = executor.submit(runtime.run_once)
            pids = ()
            try:
                wait_until(lambda: (self.root / "tree.json").exists(), timeout=10)
                pids = json.loads((self.root / "tree.json").read_text())
                current = runtime.kernel.get("x")
                with _fail_caller_read_after_cancellation(runtime) as committed:
                    with self.assertRaises((EffectRecoveryRequiredError, sqlite3.OperationalError)) as caught:
                        runtime.cancel("x", expected_revision=current.revision, timeout_seconds=5)
                self.assertEqual(runtime.kernel.get("x").state, "recovery_required")
                self.assertFalse(any(Path(f"/proc/{pid}").exists() for pid in pids),
                                 f"processes survived cancellation followed by {caught.exception!r}")
                self.assertIs(caught.exception, committed[0])
                report = self.report(sdk)
                self.assertEqual((report.kernel_attempt, report.fence), (current.attempt, current.fence))
                self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
                self.assertEqual(report.external_outcome.status, "unknown")
            finally:
                # Re-enter without injection so the baseline failure can clean
                # up its real descendants before the assertion is reported.
                if not pids or any(Path(f"/proc/{pid}").exists() for pid in pids):
                    snapshot = runtime.kernel.get("x")
                    try:
                        runtime.cancel("x", expected_revision=snapshot.revision, timeout_seconds=5)
                    except EffectRecoveryRequiredError:
                        pass
            future.result(timeout=10)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux process containment")
    def test_real_process_tree_receipt_survives_reopen(self):
        runtime, sdk = self.stack({"tree": cancellable_process_tree}, "process")
        try:
            self.setup_task(runtime, sdk, "tree", {"root": str(self.root)})
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(runtime.run_once)
                try:
                    wait_until(lambda: (self.root / "tree.json").exists(), timeout=10)
                    pids = json.loads((self.root / "tree.json").read_text())
                    current = runtime.kernel.get("x")
                    runtime.cancel("x", expected_revision=current.revision, timeout_seconds=5)
                    for pid in pids:
                        with self.assertRaises(ProcessLookupError):
                            os.kill(pid, 0)
                    self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "confirmed")
                finally:
                    runtime.close()
                future.result(timeout=10)
        finally:
            runtime.close()
        reopened, sdk = self.stack({"tree": cancellable_process_tree}, "process")
        with reopened:
            report = self.report(sdk)
            self.assertEqual(report.execution_state, "cancelled")
            self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
            self.assertEqual(len(report.receipt_ids), 1)

    @unittest.skipUnless(sys.platform == "linux" and hasattr(os, "pidfd_open"),
                         "requires Linux subreaper and pidfds")
    def test_cancelled_tree_survives_runtime_loss_as_exact_cleanup_evidence(self):
        runtime, sdk = self.stack({"tree": _tree_with_effect}, "process")
        self.setup_task(runtime, sdk, "tree", {"root": str(self.root)})
        self.cancel_task(sdk)
        runtime.close()
        # Stand in for init so this test controls exactly when the orphaned
        # supervisor has been reaped, including in containers with no init.
        libc = ctypes.CDLL(None, use_errno=True)
        previous = ctypes.c_int()
        self.assertEqual(libc.prctl(37, ctypes.byref(previous), 0, 0, 0), 0)
        self.assertEqual(libc.prctl(36, 1, 0, 0, 0), 0)
        supervisor = None
        try:
            with subprocess.Popen([sys.executable, "-c",
                    "from tests.test_cancellation_report import _die_cancelling_tree; "
                    "import sys; _die_cancelling_tree(sys.argv[1])", str(self.root)]) as owner:
                wait_until(lambda: (self.root / "tree.json").exists(), timeout=10)
                supervisor = int((self.root / "supervisor.pid").read_text())
                pids = json.loads((self.root / "tree.json").read_text())
                # Hold the real settlement writer past the normal 50 ms IPC
                # handoff. The dead Runtime cannot retry on the child's behalf.
                with closing(sqlite3.connect(runtime.settlement_storage["path"])) as writer:
                    writer.execute("BEGIN IMMEDIATE")
                    (self.root / "cancel-now").touch()
                    self.assertEqual(owner.wait(timeout=8), 73)
                    wait_until(lambda: all(not Path(f"/proc/{pid}").exists() for pid in pids), timeout=5)
                    time.sleep(.12)
                    writer.rollback()
            reopened, sdk = self.stack({"tree": _tree_with_effect}, "process")
            with reopened:
                wait_until(lambda: os.waitid(os.P_PID, supervisor, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                           is not None, timeout=5)
                self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "unknown")
                self.assertEqual(os.waitpid(supervisor, 0)[0], supervisor)
                supervisor = None
                report = self.report(sdk)
                self.assertEqual((report.kernel_attempt, report.fence, report.execution_state),
                                 (1, 1, "recovery_required"))
                self.assertEqual((report.local_process_tree_reaped.status, report.local_process_tree_reaped.code),
                                 ("confirmed", "posix_containment_and_supervisor_gone"))
                self.assertEqual(report.external_outcome.status, "unknown")
                self.assertFalse(report.execution_result_known)
                def lose_ack(name):
                    if name == "after_kernel_delivery":
                        raise RuntimeError("injected loss of cancellation delivery confirmation")

                first_delivery = Orchestrator(self.root / "app.db", reopened.kernel,
                                              runtime=reopened, failpoint=lose_ack)
                with self.assertRaisesRegex(RuntimeError, "loss of cancellation delivery confirmation"):
                    first_delivery.flush()
                self.assertEqual(self.report(sdk).command_delivered.status, "pending")
                self.assertEqual(sdk.flush(), 1)
                self.assertEqual(sdk.flush(), 0)
                receipt = self.report(sdk)
                self.assertEqual(receipt.command_delivered.status, "confirmed")
                self.assertEqual((receipt.kernel_attempt, receipt.fence, receipt.execution_revision),
                                 (report.kernel_attempt, report.fence, report.execution_revision))
                self.assertEqual((receipt.local_process_tree_reaped.code, receipt.local_process_tree_reaped.source),
                                 ("posix_containment_and_supervisor_gone", "cancellation_journal"))
                self.assertEqual(receipt.external_outcome.status, "unknown")
                for pid in pids:
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)
        finally:
            try:
                if supervisor is not None:
                    # Release the fixture worker so the original supervisor can
                    # perform its normal containment even on regression.
                    pid_path = self.root / "tree.json"
                    if pid_path.exists():
                        # Only signal fixture descendants still belonging to
                        # this unreaped supervisor.
                        from dispatcher_sdk.execution_kernel._process_runtime import _stop_flush_descendants
                        _stop_flush_descendants(supervisor, -1)
                    wait_until(lambda: os.waitpid(supervisor, os.WNOHANG)[0] == supervisor, timeout=8)
            finally:
                self.assertEqual(libc.prctl(36, previous.value, 0, 0, 0), 0)

    def test_delayed_exact_reap_receipt_is_visible_after_registration_loss_and_reopen(self):
        runtime, sdk = self.stack({"echo": echo}, "process")
        try:
            self.setup_task(runtime, sdk, "echo")
            lease = runtime.kernel.claim_and_start("fixture-owner", execution_id="x")
            runtime.cancel("x", expected_revision=lease.revision, timeout_seconds=5)
            self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "unknown")
            # Synthetic receipt models a fact delivered only after the
            # cancellation's original control window, for the same lease.
            runtime._settlement_journal.note(lease, "process_cleanup",
                {"state": "confirmed", "source": "runtime_supervisor_reaped"}, timeout_seconds=1)
            self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "confirmed")
        finally:
            runtime.close()
        reopened, sdk = self.stack({"echo": echo}, "process")
        with reopened:
            report = self.report(sdk)
            self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
            self.assertEqual(report.local_process_tree_reaped.source, "settlement_journal")

    def test_stale_revision_records_failure_without_cleanup_proof(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            snapshot = runtime.kernel.get("x")
            with self.assertRaises(CASConflictError) as raised:
                runtime.cancel("x", expected_revision=snapshot.revision + 1, timeout_seconds=5)
            self.assertEqual(runtime.kernel.get("x"), snapshot)
            page = inspect_cancellation_journal(self.root / "cancel.db", source_id="test-source",
                                                kernel_path=self.root / "kernel.db", snapshot=snapshot)
            self.assertEqual(len(page.receipts), 1)
            self.assertNotIn("failure", page.receipts[0].phases)
            self.assertNotIn("process_cleanup", page.receipts[0].phases)
            self.assertEqual(self.report(sdk).execution_authority_revoked.status, "pending")
            notes = runtime.observe("x")["local_cancellation_diagnostics"]["notes"]
            failure = next(note for note in notes if note["phase"] == "cancellation_failure")
            self.assertFalse(failure["persisted"])
            self.assertEqual(failure["request_receipt_id"], page.receipts[0].receipt_id)
            self.assertTrue(failure["request_persisted"])
            self.assertEqual(failure["details"]["authority"], "unknown")
            self.assertEqual(failure["details"]["type"], type(raised.exception).__name__)
            self.assertEqual(failure["details"]["message"], str(raised.exception))

    def test_cancel_read_cannot_bind_new_generation_to_old_receipt(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            before = runtime.kernel.get("x")
            reserve = runtime.kernel.lifecycle_reserve
            with closing(SQLiteKernel(runtime.kernel.db_path)) as other:
                def interleave(*args, **kwargs):
                    lease = other.claim_and_start("other-runtime", execution_id="x")
                    self.assertIsNotNone(lease)
                    other.cancel("x", lease=lease)
                    return reserve(*args, **kwargs)

                with patch.object(runtime.kernel, "lifecycle_reserve", side_effect=interleave):
                    with self.assertRaisesRegex(CASConflictError, "generation changed"):
                        runtime.cancel("x", expected_revision=before.revision, timeout_seconds=5)
                current = other.get("x")
            self.assertEqual((before.attempt, before.fence), (0, 0))
            self.assertEqual((current.attempt, current.fence, current.state), (1, 1, "cancelled"))
            stale_receipts = inspect_cancellation_journal(self.root / "cancel.db", source_id="test-source",
                                                         kernel_path=runtime.kernel.db_path, snapshot=before)
            self.assertEqual(len(stale_receipts.receipts), 1)
            self.assertEqual(stale_receipts.receipts[0].phases, {})
            self.assertEqual(runtime.cancel("x", expected_revision=current.revision, timeout_seconds=5), current)
            self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "unknown")

    def test_receipts_cannot_cross_command_attempt_fence_or_source(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            runtime.kernel.claim("test-owner")
            snapshot = runtime.kernel.get("x")
            runtime.cancel("x", expected_revision=snapshot.revision, timeout_seconds=5)
            snapshot = runtime.kernel.get("x")
            def read(value, source="test-source"):
                return inspect_cancellation_journal(self.root / "cancel.db", source_id=source,
                                                    kernel_path=self.root / "kernel.db", snapshot=value)
            self.assertEqual(len(read(snapshot).receipts), 1)
            # Reader identity filters are independent of execution state; use
            # nonterminal contracts so terminal result identity stays valid.
            query = replace(snapshot, state="queued", result=None, started_at=None)
            for changed in (replace(query, attempt=query.attempt + 1),
                            replace(query, fence=query.fence + 1),
                            replace(query, command=replace(query.command, payload={"changed": True}))):
                self.assertEqual(read(changed).receipts, ())
            with self.assertRaises(ValueError):
                read(snapshot, "other-source")

    def test_missing_and_damaged_journal_readers_do_not_create_or_repair(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            missing = self.root / "missing" / "cancel.db"
            report = self.report(sdk, source_id="test-source", cancellation_journal_path=missing)
            self.assertEqual(report.local_process_tree_reaped.status, "unknown")
            self.assertTrue(report.issues)
            self.assertFalse(missing.parent.exists())
            with closing(sqlite3.connect(self.root / "cancel.db")) as connection, connection:
                connection.execute("CREATE TABLE unexpected(value)")
            before = (self.root / "cancel.db").read_bytes()
            self.assertTrue(self.report(sdk).issues)
            with self.assertRaises(ValueError):
                CancellationJournal(self.root / "cancel.db", source_id="test-source", kernel_path=self.root / "kernel.db")
            self.assertEqual(before, (self.root / "cancel.db").read_bytes())

    def test_old_supervisor_and_receipt_do_not_prove_new_generation_cleanup(self):
        runtime, sdk = self.stack()
        old_key = None
        try:
            self.setup_task(runtime, sdk, retry_policy=RetryPolicy(max_attempts=3))
            first = runtime.kernel.claim("first-owner", lease_seconds=1)
            snapshot = runtime.kernel.get("x")
            receipt = runtime.cancellation_journal._begin(snapshot, expected_revision=snapshot.revision,
                                                          reason="old request", isolation_mode="process")
            runtime.cancellation_journal._record(receipt, "process_cleanup",
                {"state": "confirmed", "code": "runtime_supervisor_reaped"})
            old_key = ("x", first.attempt, first.fence)
            old_supervisor = Mock()
            runtime._process_supervisors[old_key] = old_supervisor
            with patch.object(runtime.kernel, "_now", return_value=first.expires_at + 1):
                runtime.kernel.reap()
                second = runtime.kernel.claim("second-owner")
                self.assertGreater(second.fence, first.fence)
                self.assertEqual(self.report(sdk).receipt_ids, ())
                runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)
                old_supervisor.revoke.assert_not_called()
                report = self.report(sdk)
                self.assertEqual(report.local_process_tree_reaped.status, "unknown")
                self.assertNotIn(receipt, report.receipt_ids)
        finally:
            if old_key is not None:
                runtime._process_supervisors.pop(old_key, None)
            runtime.close()

    def test_reopened_thread_runtime_cannot_prove_externally_claimed_cleanup(self):
        from contextlib import contextmanager
        import traceback

        evidence = {"test": self.id(), "stages": [], "diagnostic_errors": [],
                    "runtime_cancel_timeout_seconds": 1, "kernel_control_attempt_max_seconds": .1}
        storage = StorageEvidence(self.root, self)
        storage.start(include_kernel=True)
        self.addCleanup(storage.stop)

        def error_details(error):
            try:
                return {"type": type(error).__name__, "message": str(error),
                        "sqlite_errorcode": getattr(error, "sqlite_errorcode", None),
                        "traceback": traceback.format_exception(type(error), error, error.__traceback__)}
            except BaseException:
                return {"type": type(error).__name__, "diagnostic_details": "unavailable"}

        def save(phase):
            # Evidence remains secondary to both the original control error
            # and the cleanup-report assertions.
            try:
                storage.save(phase=phase, checkpoint=evidence)
            except BaseException as error:
                evidence["diagnostic_errors"].append({"phase": phase, **error_details(error)})
            try:
                path = self.root / "evidence.json"
                path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
                print("reopened_cancellation_report_evidence=" + str(path), flush=True)
            except BaseException:
                pass

        def readonly_facts():
            # One shared inspection bound; no writer constructors or control
            # calls can change disposition while collecting these facts.
            deadline = time.monotonic() + .1
            queries = {
                "kernel.db": {
                    "execution": ("SELECT execution_id,state,attempt,fence,revision FROM kernel_executions WHERE execution_id=?", ("x",)),
                    "limits": ("SELECT execution_id,envelope_json FROM kernel_execution_limits WHERE execution_id=?", ("x",)),
                    "budget_samples": ("SELECT token,execution_id,reason FROM kernel_budget_samples LIMIT 10", ())},
                "cancel.db": {
                    "binding": ("SELECT * FROM cancellation_meta", ()),
                    "requests": ("SELECT * FROM cancellation_requests WHERE execution_id=? ORDER BY sequence DESC LIMIT 10", ("x",)),
                    "phases": ("SELECT stage,evidence FROM cancellation_stages WHERE receipt_id IN "
                        "(SELECT receipt_id FROM cancellation_requests WHERE execution_id=? ORDER BY sequence DESC LIMIT 10)", ("x",))}}
            facts = {}
            for name, statements in queries.items():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("fixture read-only evidence budget elapsed")
                uri = (self.root / name).resolve().as_uri() + "?mode=ro"
                with closing(sqlite3.connect(uri, uri=True, timeout=remaining)) as connection:
                    connection.row_factory = sqlite3.Row
                    connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                    facts[name] = {}
                    for label, (sql, arguments) in statements.items():
                        if time.monotonic() >= deadline:
                            raise TimeoutError("fixture read-only evidence budget elapsed")
                        facts[name][label] = [dict(row) for row in connection.execute(sql, arguments)]
                        if time.monotonic() >= deadline:
                            raise TimeoutError("fixture read-only evidence budget elapsed")
            return facts

        def stage(name, operation, *arguments, **options):
            entry = {"phase": name, "began": time.monotonic(),
                     "arguments": [value.to_dict() if hasattr(value, "to_dict") else value for value in arguments],
                     "options": options}
            evidence["stages"].append(entry)
            try:
                answer = operation(*arguments, **options)
                entry["result"] = (answer.to_dict() if hasattr(answer, "to_dict") else answer)
                return answer
            except BaseException as error:
                entry["error"] = error_details(error)
                raise
            finally:
                entry["returned"] = time.monotonic()
                entry["elapsed_seconds"] = entry["returned"] - entry["began"]

        runtime, sdk = self.stack()
        try:
            self.setup_task(runtime, sdk)
            lease = runtime.kernel.claim("external-worker")
            evidence["external_lease"] = lease.to_dict()
        finally:
            runtime.close()
        reopened, sdk = self.stack()
        lifecycle = reopened._bounded_lifecycle

        @contextmanager
        def traced_lifecycle(*arguments, **options):
            entry = {"phase": "lifecycle", "began": time.monotonic(),
                     "arguments": arguments, "options": options}
            evidence["stages"].append(entry)
            try:
                with lifecycle(*arguments, **options):
                    entry["entered"] = time.monotonic()
                    yield
            except BaseException as error:
                entry["error"] = error_details(error)
                raise
            finally:
                entry["returned"] = time.monotonic()
                entry["elapsed_seconds"] = entry["returned"] - entry["began"]

        get = reopened.kernel.get
        begin = reopened.cancellation_journal._begin
        cancel = reopened.kernel.cancel
        primary_error = None
        try:
            with patch.object(reopened, "_bounded_lifecycle", traced_lifecycle), \
                    patch.object(reopened.kernel, "get", lambda *args, **kwargs: stage("kernel_get", get, *args, **kwargs)), \
                    patch.object(reopened.cancellation_journal, "_begin", lambda *args, **kwargs: stage("receipt_begin", begin, *args, **kwargs)), \
                    patch.object(reopened.kernel, "cancel", lambda *args, **kwargs: stage("kernel_cancel", cancel, *args, **kwargs)):
                reopened.cancel("x", expected_revision=reopened.kernel.get("x").revision, timeout_seconds=5)
                report = self.report(sdk)
                self.assertEqual(report.execution_authority_revoked.status, "confirmed")
                self.assertEqual(report.local_process_tree_reaped.status, "unknown")
                evidence["report"] = {"execution_authority_revoked": report.execution_authority_revoked.status,
                                      "local_process_tree_reaped": report.local_process_tree_reaped.status}
        except BaseException as error:
            primary_error = error
            evidence["original_error"] = error_details(error)
            raise
        finally:
            try:
                evidence["before_cleanup"] = readonly_facts()
            except BaseException as error:
                evidence["diagnostic_errors"].append({"phase": "read_only_facts", **error_details(error)})
            save("before_cleanup")
            try:
                reopened.close()
            except BaseException as error:
                evidence["cleanup_error"] = error_details(error)
                if primary_error is None:
                    raise
            finally:
                save("cleanup")

    def test_settlement_cleanup_requires_matching_generation_and_native_source(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            lease = runtime.kernel.claim("external-worker")
            runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)
            journal = runtime._settlement_journal
            identity = {"execution_id": "x", "attempt": lease.attempt, "fence": lease.fence}
            proof = {"state": "confirmed", "source": "runtime_supervisor_reaped"}
            self.assertEqual(self.report(sdk).cleanup.status, "unknown")
            for changed in ({**identity, "execution_id": "other"},
                            {**identity, "attempt": lease.attempt + 1},
                            {**identity, "fence": lease.fence + 1}):
                self.seed_cleanup_note(journal, changed, proof)
            self.assertEqual(self.report(sdk).cleanup.status, "unknown")
            for evidence in ({"state": "confirmed", "source": "worker_self_report"},
                             {"state": "pending", "source": "runtime_supervisor_reaped"},
                             {"state": "confirmed", "source": "runtime_supervisor_reaped", "large": "x" * 4096}):
                with self.subTest(evidence=evidence["state"], source=evidence["source"]):
                    self.seed_cleanup_note(journal, identity, evidence)
                    self.assertEqual(self.report(sdk).cleanup.status, "unknown")
            note = self.seed_cleanup_note(journal, identity, proof)
            for invalid in ("{", "[]", '{"state":[],"source":{}}',
                            '{"nested":' + "[" * 1500 + "0" + "]" * 1500 + "}"):
                with self.subTest(invalid=invalid):
                    with closing(sqlite3.connect(journal.path)) as connection, connection:
                        connection.execute("UPDATE settlement_notes SET evidence_json=? WHERE note_id=?",
                                           (invalid, note["note_id"]))
                    self.assertEqual(self.report(sdk).cleanup.status, "unknown")
            with closing(sqlite3.connect(journal.path)) as connection, connection:
                original_source = connection.execute("SELECT source_id FROM settlement_meta").fetchone()[0]
                connection.execute("UPDATE settlement_notes SET evidence_json=? WHERE note_id=?",
                                   (json.dumps(proof), note["note_id"]))
                connection.execute("UPDATE settlement_meta SET source_id='foreign-source'")
            try:
                report = self.report(sdk)
                self.assertEqual(report.cleanup.status, "unknown")
                self.assertIn("process_cleanup_evidence_unavailable:SettlementBindingError", report.issues)
            finally:
                # The refusal is the assertion. Restore the deliberate fixture
                # corruption before close drains retained factual diagnostics.
                with closing(sqlite3.connect(journal.path)) as connection, connection:
                    connection.execute("UPDATE settlement_meta SET source_id=?", (original_source,))

    def test_missing_settlement_cleanup_is_not_created_by_inspection(self):
        runtime, sdk = self.stack()
        self.setup_task(runtime, sdk)
        runtime.kernel.claim("external-worker")
        runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)
        path = Path(runtime._settlement_journal.path)
        runtime.close()
        path.unlink()
        reader = Orchestrator(self.root / "app.db", runtime.kernel)
        report = self.report(reader)
        self.assertEqual(report.cleanup.status, "unknown")
        self.assertTrue(report.issues)
        self.assertFalse(path.exists())

    def test_native_cleanup_before_cancellation_survives_restart(self):
        runtime, sdk = self.stack(isolation="process")
        try:
            self.setup_task(runtime, sdk)
            self.assertEqual(runtime.run_once().state, "succeeded")
            sdk.sync_execution("x")
        finally:
            runtime.close()
        reopened, sdk = self.stack(isolation="process")
        with reopened:
            self.cancel_task(sdk)
            self.flush_pending(sdk)
            report = self.report(sdk)
            self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
            self.assertEqual(report.local_process_tree_reaped.source, "settlement_journal")
            self.assertEqual(report.cleanup.status, "confirmed")

    def test_malformed_phase_evidence_is_unknown_and_not_repaired(self):
        runtime, sdk = self.stack()
        with runtime:
            self.setup_task(runtime, sdk)
            runtime.cancel("x", expected_revision=runtime.kernel.get("x").revision, timeout_seconds=5)
            runtime._retry_diagnostic_notes(time.monotonic() + 5, wait_for_writer=True)
            self.assertFalse(runtime._diagnostics_block_admission())
            for invalid in ("{", "[]", '{"state":"invented","code":"bad"}',
                            '{"state":[],"code":"bad"}', '{"state":{},"code":"bad"}',
                            '{"state":"confirmed","code":[]}', '{"state":"confirmed","code":{}}'):
                with self.subTest(invalid=invalid):
                    with closing(sqlite3.connect(self.root / "cancel.db")) as connection, connection:
                        connection.execute("UPDATE cancellation_stages SET evidence=? WHERE stage='process_cleanup'", (invalid,))
                    with self.assertRaises(ValueError):
                        inspect_cancellation_journal(self.root / "cancel.db", source_id="test-source",
                            kernel_path=self.root / "kernel.db", snapshot=runtime.kernel.get("x"))
                    report = self.report(sdk)
                    self.assertEqual(report.local_process_tree_reaped.status, "unknown")
                    self.assertTrue(report.issues)
                    with closing(sqlite3.connect(self.root / "cancel.db")) as connection:
                        self.assertEqual(connection.execute("SELECT evidence FROM cancellation_stages WHERE stage='process_cleanup'").fetchone()[0], invalid)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux subreaper and supervisor processes")
    def test_dead_supervisor_with_live_worker_never_proves_tree_cleanup(self):
        # Adopt the deliberately orphaned worker so this test can kill AND
        # reap it itself, independently of the container's PID 1 behavior.
        libc = ctypes.CDLL(None, use_errno=True)
        previous = ctypes.c_int()
        self.assertEqual(libc.prctl(37, ctypes.byref(previous), 0, 0, 0), 0)
        self.assertEqual(libc.prctl(36, 1, 0, 0, 0), 0)
        runtime = None
        reached, release = threading.Event(), threading.Event()
        pid_path = self.root / "orphan.pid"
        try:
            runtime, sdk = self.stack({"orphan": kill_supervisor_and_keep_running}, "process")
            self.setup_task(runtime, sdk, "orphan", {"pid_path": str(pid_path), "test_pid": os.getpid()})
            invoke = runtime._invoke_process
            def pause_after_backend(*args, **kwargs):
                outcome = invoke(*args, **kwargs)
                reached.set()
                if not release.wait(10):
                    raise RuntimeError("test did not release process finalization")
                return outcome
            with patch.object(runtime, "_invoke_process", side_effect=pause_after_backend), \
                 ThreadPoolExecutor(max_workers=2) as executor:
                worker = executor.submit(runtime.run_once)
                try:
                    self.assertTrue(reached.wait(10), "backend did not observe supervisor death")
                    pid = int(pid_path.read_text())
                    os.kill(pid, 0)
                    self.assertNotEqual(Path(f"/proc/{pid}/stat").read_text().split()[2], "Z")
                    current = runtime.kernel.get("x")
                    cancellation = executor.submit(runtime.cancel, "x", expected_revision=current.revision)
                    wait_until(lambda: runtime.kernel.get("x").state == "cancelled", timeout=5)
                    release.set()
                    self.assertEqual(cancellation.result(timeout=10).state, "cancelled")
                    worker.result(timeout=10)
                    # The supervisor has died but the actual handler still
                    # runs. Cancellation must retain this uncertainty.
                    os.kill(pid, 0)
                    self.assertNotEqual(Path(f"/proc/{pid}/stat").read_text().split()[2], "Z")
                    report = self.report(sdk)
                    self.assertEqual(report.execution_authority_revoked.status, "confirmed")
                    self.assertEqual(report.local_process_tree_reaped.status, "unknown")
                    self.assertEqual(report.cleanup.status, "unknown")
                finally:
                    release.set()
        finally:
            release.set()
            try:
                if pid_path.exists():
                    pid = int(pid_path.read_text())
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    wait_until(lambda: os.waitpid(pid, os.WNOHANG)[0] == pid, timeout=5)
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)
            finally:
                try:
                    if runtime is not None:
                        runtime.close()
                finally:
                    self.assertEqual(libc.prctl(36, previous.value, 0, 0, 0), 0)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux process containment")
    def test_reap_receipt_precedes_blocked_optional_cleanup_observer(self):
        runtime, sdk = self.stack({"tree": cancellable_process_tree}, "process")
        observer_entered, release = threading.Event(), threading.Event()
        def observer(receipt):
            if receipt["state"] == "confirmed":
                observer_entered.set()
                release.wait(10)

        runtime._process_cleanup_observer = observer
        try:
            self.setup_task(runtime, sdk, "tree", {"root": str(self.root)})
            with ThreadPoolExecutor(max_workers=2) as executor:
                worker = executor.submit(runtime.run_once)
                try:
                    wait_until(lambda: (self.root / "tree.json").exists(), timeout=10)
                    cancelled = executor.submit(runtime.cancel, "x",
                        expected_revision=runtime.kernel.get("x").revision)
                    self.assertTrue(observer_entered.wait(10))
                    self.assertEqual(cancelled.result(timeout=3).state, "cancelled")
                    runtime._retry_diagnostic_notes(time.monotonic() + 1, wait_for_writer=True)
                    self.assertEqual(self.report(sdk).local_process_tree_reaped.status, "confirmed")
                    self.assertFalse(worker.done())
                finally:
                    release.set()
                worker.result(timeout=10)
        finally:
            release.set()
            runtime.close()

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux process containment")
    def test_post_commit_journal_failure_still_reaps_real_process_tree(self):
        runtime, sdk = self.stack({"tree": cancellable_process_tree}, "process")
        try:
            self.setup_task(runtime, sdk, "tree", {"root": str(self.root)})
            # Cleanup must remain visible beyond the first diagnostic page.
            for _ in range(60):
                runtime._settlement_journal.note(
                    {"execution_id": "x", "attempt": 0, "fence": 0},
                    "diagnostic", {"noise": True})
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(runtime.run_once)
                try:
                    wait_until(lambda: (self.root / "tree.json").exists(), timeout=10)
                    pids = json.loads((self.root / "tree.json").read_text())
                    current = runtime.kernel.get("x")
                    with patch.object(runtime.cancellation_journal, "_record", side_effect=OSError("disk failure")):
                        with self.assertRaisesRegex(RuntimeError, "evidence"):
                            runtime.cancel("x", expected_revision=current.revision, timeout_seconds=5)
                    self.assertEqual(runtime.kernel.get("x").state, "cancelled")
                    for pid in pids:
                        with self.assertRaises(ProcessLookupError):
                            os.kill(pid, 0)
                    immediate = self.report(sdk)
                    # Revocation and reaping are synchronous; optional proof
                    # delivery is not. The raised evidence error must not be
                    # mistaken for a durable settlement note. Its owned drain
                    # below must still deliver exact-generation proof.
                    self.assertIn(immediate.local_process_tree_reaped.status, ("unknown", "confirmed"))
                    (self.root / "immediate-cleanup.json").write_text(json.dumps({
                        "tree_reaped": immediate.local_process_tree_reaped.status,
                        "cleanup": immediate.cleanup.status,
                        "attempt": current.attempt, "fence": current.fence,
                    }, indent=2), encoding="utf-8")
                finally:
                    runtime.close()
                future.result(timeout=10)
                report = self.report(sdk)
                self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
                self.assertEqual(report.local_process_tree_reaped.source, "settlement_journal")
                self.assertEqual(report.cleanup.status, "confirmed")
                note_id = report.local_process_tree_reaped.details["note_id"]
                receipt_ids = report.receipt_ids
        finally:
            runtime.close()

        reader = Orchestrator(self.root / "app.db", runtime.kernel)
        before = []
        paths = [self.root / name for name in ("app.db", "kernel.db", "cancel.db")]
        paths.append(Path(runtime._settlement_journal.path))
        for path in paths:
            with closing(sqlite3.connect(path)) as connection:
                before.append(tuple(connection.iterdump()))
        reopened_report = self.report(reader, cancellation_journal_path=self.root / "cancel.db",
                                      source_id="test-source")
        self.assertEqual(reopened_report.local_process_tree_reaped.status, "confirmed")
        self.assertEqual(reopened_report.local_process_tree_reaped.details["note_id"], note_id)
        self.assertEqual(reopened_report.receipt_ids, receipt_ids)
        self.assertNotIn(note_id, reopened_report.receipt_ids)
        self.assertEqual(reopened_report.cleanup.source, "settlement_journal")
        after = []
        for path in paths:
            with closing(sqlite3.connect(path)) as connection:
                after.append(tuple(connection.iterdump()))
        self.assertEqual(before, after)

    def test_process_exit_after_kernel_commit_does_not_fabricate_restart_receipt(self):
        runtime, sdk = self.stack()
        self.setup_task(runtime, sdk)
        runtime.close()
        child = subprocess.run([sys.executable, "-c",
                                "from tests.test_cancellation_report import _crash_after_commit; "
                                "import sys; _crash_after_commit(sys.argv[1])", str(self.root)],
                               capture_output=True, text=True, timeout=15)
        self.assertEqual(child.returncode, 73, child.stderr)
        reopened, sdk = self.stack()
        with reopened:
            report = self.report(sdk)
            self.assertEqual(report.execution_state, "cancelled")
            self.assertEqual(report.execution_authority_revoked.status, "confirmed")
            self.assertEqual(report.local_process_tree_reaped.status, "unknown")
            page = inspect_cancellation_journal(self.root / "cancel.db", source_id="test-source",
                                                kernel_path=self.root / "kernel.db", snapshot=reopened.kernel.get("x"))
            self.assertEqual(len(page.receipts), 1)
            self.assertEqual(page.receipts[0].phases, {})

    def test_lost_create_remains_unknown_after_restart_and_empty_remote_search(self):
        handler = SandboxHandler(FileBackend(str(self.root), "lost_create"), str(self.root / "sandbox.db"),
                                 poll_interval=0.01, operation_timeout=0.2)
        runtime, sdk = self.stack({handler.handler_id: handler}, "process")
        close_unknown = False
        try:
            self.setup_task(runtime, sdk, handler.handler_id,
                            SandboxSpec("fixture-image", "print('hello')", ("/usr/bin/python3",), "/tmp").to_payload())
            state = runtime.run_once().state
            deadline = time.monotonic() + 10
            while state == "running" and time.monotonic() < deadline:
                runtime.recover_completions(timeout_seconds=min(.5, max(.001, deadline - time.monotonic())))
                state = runtime.kernel.get("x").state
            self.assertEqual(state, "recovery_required")
            report = self.report(sdk)
            self.assertEqual(report.external_outcome.status, "unknown")
            self.assertNotEqual(report.cleanup.status, "confirmed")
            self.assertFalse((self.root / "alive").exists())
        finally:
            try:
                runtime.close()
            except SandboxOutcomeUnknown:
                close_unknown = True
        self.assertTrue(close_unknown, "unresolved sandbox must be reported on close")
        reopened, sdk = self.stack({handler.handler_id: handler}, "process")
        close_unknown = False
        try:
            with patch.object(FileBackend, "find", side_effect=AssertionError("inspection contacted provider")):
                report = self.report(sdk)
            self.assertEqual(report.external_outcome.status, "unknown")
            self.assertNotEqual(report.cleanup.status, "confirmed")
        finally:
            try:
                reopened.close()
            except SandboxOutcomeUnknown:
                close_unknown = True
        self.assertTrue(close_unknown, "unresolved sandbox must be reported on close")

    def test_collected_remote_result_does_not_imply_cleanup_succeeded(self):
        (self.root / "reject_cleanup").touch()
        handler = SandboxHandler(FileBackend(str(self.root)), str(self.root / "sandbox.db"),
                                 poll_interval=0.01, operation_timeout=0.2)
        runtime, sdk = self.stack({handler.handler_id: handler}, "process")
        try:
            self.setup_task(runtime, sdk, handler.handler_id,
                            SandboxSpec("fixture-image", "print('hello')", ("/usr/bin/python3",), "/tmp").to_payload())
            self.assertEqual(runtime.run_once().state, "recovery_required")
            report = self.report(sdk)
            records = report.external_outcome.details["sandbox_records"]
            self.assertTrue(records[0]["result_known"])
            self.assertFalse(records[0]["cleanup_confirmed"])
            self.assertNotEqual(report.cleanup.status, "confirmed")
            self.seed_cleanup_note(runtime._settlement_journal,
                {"execution_id": "x", "attempt": report.kernel_attempt, "fence": report.fence},
                {"state": "confirmed", "source": "runtime_supervisor_reaped"})
            report = self.report(sdk)
            self.assertEqual(report.local_process_tree_reaped.status, "confirmed")
            self.assertEqual(report.cleanup.status, "pending")
            self.assertFalse(report.cleanup.details["sandbox_records"][0]["cleanup_confirmed"])
        finally:
            (self.root / "reject_cleanup").unlink(missing_ok=True)
            runtime.close()
