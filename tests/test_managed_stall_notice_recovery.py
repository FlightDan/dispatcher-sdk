"""Real Linux Dispatcher handoff across capacity shortage and a lost ACK."""
from __future__ import annotations

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk import Dispatcher, ManagedStallOptions
from dispatcher_sdk.execution_kernel import CASConflictError
from dispatcher_sdk.observability import ObservationOptions, StallPolicy
from tests._acceptance_evidence import retained_directory


_SOURCE = "dispatcher.stalls.v1"
_WAIT_SECONDS = 8
# The original receipt can expire naturally within the reopened host's 8s wait.
_MANAGED_BUDGET_SECONDS = 6
_MANAGED_TIMEOUT_SECONDS = 5
_CALLBACK_LEASE_SECONDS = .1


def _retain(path, value):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def _business(payload, context):
    root, name = Path(payload["root"]), payload["name"]
    identity = {"pid": os.getpid(), "execution_id": context.lease.execution_id,
                "attempt": context.lease.attempt, "fence": context.lease.fence}
    _retain(root / f"{name}-entered.json", identity)
    while not (root / f"{name}-release").exists():
        progress = root / f"{name}-progress.json"
        if (root / f"{name}-advance").exists() and not progress.exists():
            receipt = context.activity.progress("fresh-milestone", timeout=1)
            _retain(progress, receipt)
        time.sleep(.02)
    return identity


def _supervise(notice, context):
    root = Path(notice["target"]["root"])
    identity = {"notice_id": notice["notification_id"], "pid": os.getpid(),
                "execution_id": context.lease.execution_id, "attempt": context.lease.attempt,
                "fence": context.lease.fence}
    # Give every native invocation an independent file so a replay is visible.
    directory = Path(tempfile.mkdtemp(prefix="supervision-", dir=root))
    _retain(directory / "entered.json", identity)
    while not (root / "supervisors-release").exists():
        time.sleep(.02)
    _retain(directory / "disposition.json", identity)
    return identity


_business.__execution_kernel_revision__ = "managed-notice-recovery-business-v1"
_supervise.__execution_kernel_revision__ = "managed-notice-recovery-supervisor-v1"


@unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux native supervision")
class ManagedStallNoticeRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory("sdk-managed-notice-recovery-")
        self.evidence = {"python": sys.executable, "sdk": sys.modules["dispatcher_sdk"].__file__,
                         "wait_seconds": _WAIT_SECONDS, "managed_budget_seconds": _MANAGED_BUDGET_SECONDS,
                         "managed_timeout_seconds": _MANAGED_TIMEOUT_SECONDS,
                         "callback_lease_seconds": _CALLBACK_LEASE_SECONDS}
        print(f"managed_stall_notice_recovery_evidence={self.root}", flush=True)
        self._save("setup")

    def _open(self):
        app = Dispatcher(self.root / "application.sqlite3", {"business": _business}, worker_count=2,
                         observation_options=ObservationOptions(flush_interval=.2),
                         callback_lease_seconds=_CALLBACK_LEASE_SECONDS, callback_retry_delay=.05,
                         stall_handler=_supervise,
                         stall_options=ManagedStallOptions(capacity=1, memory_limit_bytes=512 * 1024 * 1024,
                             timeout_seconds=_MANAGED_TIMEOUT_SECONDS, budget_seconds=_MANAGED_BUDGET_SECONDS))
        self.addCleanup(self._cleanup, app)
        return app

    def _cleanup(self, app):
        for name in ("first-release", "second-release", "supervisors-release"):
            (self.root / name).touch()
        app.close(timeout=10)

    def _save(self, phase, **facts):
        self.evidence[phase] = {"monotonic": time.monotonic(), "wall": time.time(), **facts}
        _retain(self.root / "evidence.json", self.evidence)

    def _wait(self, phase, predicate):
        deadline = time.monotonic() + _WAIT_SECONDS
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(.05)
        self.fail(f"{phase} exceeded the original {_WAIT_SECONDS}s wait")

    def _process_records(self, phase):
        return [json.loads(path.read_text(encoding="utf-8"))
                for path in sorted(self.root.glob(f"supervision-*/{phase}.json"))]

    def _receipt(self, app, notice_id, state):
        row = app.inbox.get(_SOURCE, notice_id)
        return row if row["state"] == state else None

    def _failure_storage(self, app, sampler):
        databases = {
            sampler.journal.path: {
                "policies": "SELECT * FROM obs_policies",
                "windows": "SELECT * FROM obs_windows",
                "episodes": "SELECT * FROM obs_episodes",
                "outbox": "SELECT * FROM obs_outbox",
            },
            app.path: {
                "inbox": "SELECT * FROM notification_inbox_messages WHERE source_id='dispatcher.stalls.v1'",
                "executions": "SELECT execution_id,attempt,fence,state,result_json FROM kernel_executions",
            },
        }
        facts = {"sampler": sampler.health()}
        for path, statements in databases.items():
            try:
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=.1)) as connection:
                    connection.execute("BEGIN")
                    connection.row_factory = sqlite3.Row
                    for name, statement in statements.items():
                        facts[name] = [dict(row) for row in connection.execute(statement)]
            except sqlite3.Error as error:
                facts[str(path)] = str(error)
        return facts

    def _assert_stale_after_progress(self, task, name, receipt):
        (self.root / f"{name}-advance").touch()
        progress_path = self.root / f"{name}-progress.json"
        self._wait("native business progress", progress_path.exists)
        progress = json.loads(progress_path.read_text(encoding="utf-8"))
        self._save("business_progress", notification_id=receipt["notification_id"], progress=progress)
        self.assertEqual(progress["state"], "confirmed")
        self.assertIs(progress["advanced"], True)
        self.assertGreater(progress["revision"], receipt["payload"]["disposition"]["progress_revision"])
        with self.assertRaisesRegex(CASConflictError, "stall disposition is stale") as stale:
            task.cancel_if_stalled(receipt["payload"])
        self._save("stale_cancellation_rejected", error=str(stale.exception), task_state=task.state)
        self.assertEqual(task.state, "running")

    def test_reserved_slot_and_lost_second_ack_replay_only_original_disposition(self):
        app = self._open()
        supervisor = app._managed_stall_supervisor
        sampler = app.runtime._stall_supervisor
        tasks, watches = {}, {}
        active_app = app
        try:
            for name in ("first", "second"):
                task = app.submit("business", {"name": name, "root": str(self.root)},
                                  request_id=name, timeout_seconds=20)
                app.orchestrator.flush()
                command = task.snapshot["command"]
                tasks[command["execution_id"]] = (name, task)
                watches[command["execution_id"]] = app.runtime.watch_stall(command["execution_id"],
                    StallPolicy(f"managed-{name}", sample_interval=.1, consecutive_windows=1, max_deliveries=2),
                    target={"run_id": command["correlation_id"], "task_id": name, "root": str(self.root)})
                self._save("watches", registrations=watches)
            app.start()
            self._wait("both business handlers entered",
                       lambda: all((self.root / f"{name}-entered.json").exists() for name, _ in tasks.values()))
            entries = {execution_id: json.loads((self.root / f"{name}-entered.json").read_text(encoding="utf-8"))
                       for execution_id, (name, _) in tasks.items()}
            self._save("business_entered", entries=entries)

            def bridged_notices():
                rows = app.inbox.list_messages(source_id=_SOURCE)
                return rows if len(rows) == 2 else None

            rows = self._wait("two durable inbox notices", bridged_notices)
            first_entry = self._wait("first native supervision entered", lambda: self._process_records("entered"))[0]
            first = next(row for row in rows if row["notification_id"] == first_entry["notice_id"])
            second = next(row for row in rows if row["notification_id"] != first["notification_id"])
            second_id = second["notification_id"]
            pending = self._wait("second notice waits for the occupied slot",
                lambda: report if (report := app.stall_supervisor_status(second_id))["admission_state"]
                == "capacity_shortage" else None)
            outbox = sampler.outbox()
            windows = {execution_id: sampler.windows(execution_id) for execution_id in tasks}
            self._save("capacity_shortage", notices=rows, second_status=pending, native_entries=entries,
                       outbox=outbox, windows=windows)
            self.assertEqual({row["payload"]["execution_id"] for row in rows}, set(tasks))
            self.assertEqual({row["episode_id"] for row in outbox}, {row["payload"]["episode_id"] for row in rows})
            for row in rows:
                token = row["payload"]["disposition"]
                entry = entries[row["payload"]["execution_id"]]
                self.assertEqual((token["execution_id"], token["attempt"], token["fence"]),
                                 (entry["execution_id"], entry["attempt"], entry["fence"]))
                self.assertTrue(any(window["state"] == "stalled"
                                    and (window["attempt"], window["fence"], window["end_revision"])
                                    == (token["attempt"], token["fence"], token["progress_revision"])
                                    for window in windows[token["execution_id"]]["windows"]))
            self.assertEqual(len({entry["pid"] for entry in entries.values()} | {first_entry["pid"]}), 3)
            self.assertEqual((pending["active"], pending["peak_active"], pending["capacity"]), (1, 1, 1))
            self.assertEqual((pending["receipt"]["state"], pending["receipt"]["attempts"]), ("pending", 0))
            self.assertIsNone(pending["execution"])
            self.assertEqual(self._process_records("entered"), [first_entry])
            self.assertEqual(self._process_records("disposition"), [])

            original_consume = supervisor.inbox.consume
            ack_entered = threading.Event()
            dropped = {}

            def drop_only_second_ack(lease):
                if lease.notification_id != second_id:
                    return original_consume(lease)
                dropped.update(notification_id=lease.notification_id, lease_id=lease.lease_id,
                               fence=lease.fence, owner=lease.owner, expires_at=lease.expires_at,
                               monotonic=time.monotonic())
                ack_entered.set()
                supervisor._stop.wait(_WAIT_SECONDS)
                error = sqlite3.OperationalError("fixture interrupted before the second ACK commit")
                dropped.update(error=repr(error), raised_at=time.monotonic())
                raise error

            with patch.object(supervisor.inbox, "consume", drop_only_second_ack):
                (self.root / "supervisors-release").touch()
                first_ack = self._wait("first host ACK", lambda: self._receipt(app, first["notification_id"], "consumed"))
                self._wait("exact second host ACK interrupted", ack_entered.is_set)
                before = app.stall_supervisor_status(second_id)
                dispositions = self._process_records("disposition")
                self._save("ack_before_commit", first=first_ack, second=before, dropped=dropped,
                           dispositions=dispositions)
                self.assertEqual(before["receipt"]["state"], "processing")
                self.assertEqual(before["receipt"]["attempts"], 1)
                for key in ("notification_id", "lease_id", "fence", "owner", "expires_at"):
                    self.assertEqual(before["receipt"][key], dropped[key])
                self.assertEqual(before["execution"]["state"], "succeeded")
                self.assertEqual(before["execution"]["attempt"], 1)
                self.assertEqual(before["execution"]["result"]["value"],
                                 next(item for item in dispositions if item["notice_id"] == second_id))
                self.assertEqual({item["notice_id"] for item in dispositions}, {first["notification_id"], second_id})
                self.assertEqual(len(dispositions), 2)
                first_name, first_task = tasks[first["payload"]["execution_id"]]
                self._assert_stale_after_progress(first_task, first_name, first)
                for name, _ in tasks.values():
                    (self.root / f"{name}-release").touch()
                for _, task in tasks.values():
                    self.assertEqual(task.wait(timeout=_WAIT_SECONDS)["status"], "succeeded")
                app.close(timeout=10)
                self._save("interrupted_host_closed", dropped=dropped)
                self.assertIn("fixture interrupted before the second ACK commit", dropped["error"])

            reopened = self._open()
            active_app = reopened
            persisted = reopened.inbox.get(_SOURCE, second_id)
            self._save("reopened_before_start", receipt=persisted)
            self.assertEqual(persisted, before["receipt"])
            reopened.start()
            consumed = self._wait("host reclaims and consumes second notice after reopen",
                                  lambda: self._receipt(reopened, second_id, "consumed"))
            after = reopened.stall_supervisor_status(second_id)
            self._save("reopened_consumed", status=after, dispositions=self._process_records("disposition"))
            self.assertEqual(consumed["attempts"], 2)
            self.assertEqual(consumed["fence"], dropped["fence"] + 1)
            self.assertGreaterEqual(consumed["updated_at"], dropped["expires_at"])
            self.assertNotEqual(consumed["owner"], dropped["owner"])
            self.assertNotEqual(consumed["lease_id"], dropped["lease_id"])
            self.assertEqual(consumed["payload"], persisted["payload"])
            self.assertEqual(after["execution"], before["execution"])
            self.assertEqual(after["run_control"], before["run_control"])
            self.assertEqual(self._process_records("entered"), dispositions)
            self.assertEqual(self._process_records("disposition"), dispositions)
        except BaseException:
            original = traceback.format_exc()
            self._save("failure", traceback=original, invocations=self._process_records("entered"),
                       dispositions=self._process_records("disposition"))
            try:
                self._save("storage_before_cleanup", **self._failure_storage(active_app,
                           active_app.runtime._stall_supervisor))
            except Exception:
                self._save("storage_capture_error", traceback=traceback.format_exc())
            raise
