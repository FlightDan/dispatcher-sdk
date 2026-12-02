"""Real SQLite pressure and recorder semantics, without business Run execution."""
from __future__ import annotations

from contextlib import closing, contextmanager
from copy import deepcopy
import json
import os
import sqlite3
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.observability import (
    ActivityRecorder, ObservationError, ObservationIdentity, ObservationJournal,
    ObservationOptions, StallPolicy,
)
from tests._acceptance_evidence import retained_directory
from tests._storage_evidence import StorageEvidence, persist_retained_batch


class _Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class ObservationJournalTests(unittest.TestCase):
    def test_expired_real_write_rolls_back_and_only_proved_expiry_is_retryable(self):
        from dispatcher_sdk.execution_kernel.children import _transient_control_error
        from dispatcher_sdk.observability.journal import _ObservationWriteBudgetExceeded

        with self.assertRaises(_ObservationWriteBudgetExceeded) as caught:
            with self.journal._transaction() as (connection, now):
                connection.execute("INSERT INTO obs_current VALUES(?,?,?,?,?)", ("expired", 1, 1, "{}", now))
                time.sleep(self.journal.options.write_timeout + .02)
        self.assertTrue(caught.exception.rollback_confirmed)
        with closing(sqlite3.connect(self.journal.path)) as connection:
            self.assertEqual(0, connection.execute(
                "SELECT COUNT(*) FROM obs_current WHERE execution_id='expired'").fetchone()[0])
        for classifier in (ActivityRecorder._transient_storage_error, _transient_control_error):
            self.assertTrue(classifier(caught.exception))
            self.assertFalse(classifier(_ObservationWriteBudgetExceeded("unconfirmed expiry")))
            self.assertFalse(classifier(TimeoutError("unrelated timeout")))

    def test_close_retries_exact_final_batch_after_proved_write_rollback(self):
        recorder = self.recorder()
        recorder.report_bytes("stdout", b"original final bytes")
        original_transaction = self.journal._transaction
        original_write = self.journal.write_batch
        batches, expired = [], []

        @contextmanager
        def transaction(**kwargs):
            first = not expired
            if first:
                expired.append(True)
            with original_transaction(**kwargs) as current:
                yield current
                if first:
                    time.sleep(self.journal.options.write_timeout + .02)

        def write(*args, **kwargs):
            batches.append(deepcopy(kwargs))
            return original_write(*args, **kwargs)

        with patch.object(self.journal, "_transaction", transaction), patch.object(self.journal, "write_batch", write):
            receipt = recorder.close(timeout=1)
        self.assertTrue(receipt["final_flush_persisted"], receipt)
        self.assertTrue(receipt["source_closed"], receipt)
        self.assertEqual(2, len(batches))
        self.assertEqual(batches[0], batches[1])
        report = self.journal.inspect("execution")
        self.assertEqual(len(b"original final bytes"), report["metrics"]["stdout_bytes"]["count"])
        self.assertEqual(b"original final bytes"[-self.options.tail_bytes:].decode(), report["tails"]["stdout"])

    def test_child_store_retries_proved_rollback_inside_original_window(self):
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
        from dispatcher_sdk.execution_kernel.children import _RetryWindow, _Store, _retry
        envelope = BudgetEnvelope((), sample_clock()).derive(source="tool", origin_id="original-call",
                                                            timeout_seconds=1)
        window = _RetryWindow(envelope, SimpleNamespace(_wall_time=time.time))
        original_constraints, original_deadline = window.envelope.constraints, window.deadline
        store = _Store(self.journal)
        attempts, errors = [], []

        def bookkeeping():
            attempts.append(True)
            try:
                with store.transaction() as (connection, now):
                    connection.execute("INSERT INTO obs_current VALUES(?,?,?,?,?)", ("child-bookkeeping", 1, 1, "{}", now))
                    if len(attempts) == 1:
                        time.sleep(self.journal.options.write_timeout + .02)
            except TimeoutError as error:
                errors.append(error)
                raise
            return "committed once"

        self.assertEqual("committed once", _retry(window, bookkeeping, store=store))
        self.assertEqual(2, len(attempts))
        self.assertEqual(1, len(errors))
        self.assertTrue(errors[0].rollback_confirmed)
        self.assertEqual(original_constraints, window.envelope.constraints)
        self.assertLessEqual(window.deadline, original_deadline)
        with closing(sqlite3.connect(self.journal.path)) as connection:
            self.assertEqual(1, connection.execute(
                "SELECT COUNT(*) FROM obs_current WHERE execution_id='child-bookkeeping'").fetchone()[0])

    def setUp(self):
        self.root = retained_directory("sdk-observation-journal-")
        self.storage_evidence = StorageEvidence(self.root, self)
        self.storage_evidence.start()
        self.addCleanup(self.storage_evidence.stop)
        self.addCleanup(self.storage_evidence.save)
        self.clock = _Clock()
        self.options = ObservationOptions(tail_bytes=16, write_timeout=.03)
        self.journal = self.open_journal()
        self.identity = ObservationIdentity("execution", 1, 1, run_id="run", task_id="task", task_attempt=0)
        # Establish fixture data independently of each tested 30ms SDK write
        # window. bind_current's ordering/identity rules have their own cases.
        encoded = json.dumps(self.identity.to_dict(), sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False, allow_nan=False)
        with closing(sqlite3.connect(self.journal.path, timeout=0)) as connection, connection:
            connection.execute("INSERT INTO obs_current VALUES(?,?,?,?,?)",
                (self.identity.execution_id, self.identity.attempt, self.identity.fence, encoded, self.clock()))

    def open_journal(self, **kwargs):
        return ObservationJournal(self.root / "observation.sqlite3", kernel_path=self.root / "kernel.sqlite3",
                                  source_id="host-store-id", options=kwargs.pop("options", self.options),
                                  clock=self.clock, **kwargs)

    def recorder(self, **kwargs):
        return ActivityRecorder(self.journal, self.identity, clock=self.clock, monotonic=self.clock, **kwargs)

    def test_native_activity_source_checkpoints_survive_recent_history_truncation(self):
        journal = self.open_journal(options=ObservationOptions(page_events=2))
        recorder = ActivityRecorder(journal, self.identity, source_scope="handler", clock=self.clock)
        recorder._native_activity({"cycle": 1, "source": "tools", "source_state": "unknown",
                                   "reason": "disconnected"})
        recorder._native_activity({"cycle": 1, "source": "tools", "phase": "tool_returned"})
        for count in (1, 2, 3):
            recorder._native_activity({"cycle": 1, "source": "proxy", "phase": "proxy_forwarded",
                                       "byte_count": count})
        self.assertEqual(recorder.flush()["state"], "persisted")
        read = journal._native_activity_events(self.identity, timeout=.2)
        self.assertTrue(read["history_truncated"])
        self.assertEqual([event["byte_count"] for event in read["events"]], [2, 3])
        tools = [event for event in read["summaries"] if event["source"] == "tools"]
        self.assertEqual([event.get("phase") for event in tools], ["tool_returned", None])
        self.assertEqual(tools[1]["source_state"], "unknown")
        self.assertFalse(journal._native_activity_events(ObservationIdentity("execution", 2, 2),
                                                        timeout=.2)["events"])

        replacement = ActivityRecorder(journal, self.identity, source_scope="handler", clock=self.clock)
        replacement._native_activity({"cycle": 1, "source": "session", "phase": "cycle_started"})
        self.assertEqual(replacement.flush()["state"], "persisted")
        recorder._native_activity({"cycle": 1, "source": "proxy", "phase": "proxy_forwarded", "byte_count": 4})
        self.assertEqual(recorder.flush()["state"], "persisted")
        read = journal._native_activity_events(self.identity, timeout=.2)
        self.assertTrue(read["collector_replaced"])
        self.assertEqual([event["phase"] for event in read["summaries"]], ["cycle_started"])
        self.assertEqual(read["events"], read["summaries"])

    def test_raw_bytes_without_newline_have_immediate_and_persisted_views(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        recorder = self.recorder()
        recorder.report_bytes("stdout", b"one")
        local = recorder.snapshot()
        self.assertEqual(local["metrics"]["stdout_bytes"]["count"], 3)
        self.assertEqual(local["tails"]["stdout"], b"one")
        self.assertIsNone(local["persisted_at"])
        self.assertEqual(recorder.flush()["state"], "persisted")
        report = self.journal.inspect("execution")
        self.assertEqual(report["metrics"]["stdout_bytes"]["first_at"], 100)
        self.assertEqual(report["tails"]["stdout"], "one")
        self.assertEqual(report["view"], "persisted")
        self.assertNotIn("stderr_bytes", report["metrics"])

    def test_oversized_event_metadata_is_bounded_and_cursor_advances(self):
        # This batch intentionally persists 10 KiB of event metadata. Give the
        # write a finite allowance independent of the fixture's 30 ms pressure
        # budget so the test reaches its read-side truncation and cursor checks.
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        self.journal.write_batch(self.identity, source_id="source", sequence=1,
            metrics={}, tails={}, captured_at=100, gaps=0,
            events=({"kind": "x" * 10000, "captured_at": 100, "details": {}},))
        reader = self.open_journal(writer=False, options=ObservationOptions(query_bytes=4096))
        page = reader.events("execution")
        self.assertLessEqual(len(json.dumps(page).encode()), 4096)
        self.assertTrue(page["truncated"])
        self.assertFalse(page["complete"])
        self.assertGreater(page["cursor"], 0)
        self.assertEqual(page["events"][0]["execution_id"], "execution")
        self.assertEqual(reader.events("execution", after=page["cursor"])["events"], [])

    def test_opening_existing_journal_does_not_request_writer_lock(self):
        with closing(sqlite3.connect(self.journal.path)) as connection:
            connection.execute("BEGIN IMMEDIATE")
            reopened = self.open_journal()
            self.assertEqual(reopened.path, self.journal.path)
            connection.rollback()

    def test_metrics_have_independent_clocks_and_logs_do_not_confirm_progress(self):
        confirmed = {}
        def authority(key, *, details, timeout):
            advanced = key not in confirmed
            if advanced:
                confirmed[key] = len(confirmed) + 1
            return {"state": "confirmed", "revision": confirmed[key], "advanced": advanced}
        recorder = self.recorder(progress_confirm=authority)
        recorder.report_bytes("stdout", b"log")
        self.clock.now = 102
        recorder.heartbeat()
        recorder.model("request")
        self.clock.now = 104
        recorder.tool("response")
        self.assertEqual(recorder.snapshot()["no_progress_seconds"], 4)
        self.assertEqual(recorder.progress("milestone")["state"], "confirmed")
        self.clock.now = 108
        self.assertFalse(recorder.progress("milestone")["advanced"])
        snapshot = recorder.snapshot()
        self.assertEqual(snapshot["no_progress_seconds"], 4)
        self.assertEqual(snapshot["metrics"]["progress"]["count"], 1)
        self.assertEqual(snapshot["metrics"]["stdout_bytes"]["last_at"], 100)
        self.assertEqual(snapshot["metrics"]["tool_responses"]["last_at"], 104)

    def test_unconfirmed_progress_does_not_reset_timer(self):
        recorder = self.recorder(progress_confirm=lambda *args, **kwargs: {"state": "pending"})
        self.clock.now = 120
        self.assertEqual(recorder.progress("milestone")["state"], "pending")
        self.assertNotIn("progress", recorder.snapshot()["metrics"])
        self.assertEqual(recorder.snapshot()["no_progress_seconds"], 20)

    def test_silent_successful_collection_is_not_mistaken_for_collector_loss(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        recorder = self.recorder()
        recorder.enable_stream("stdout")
        recorder.phase("handler_entered")
        recorder.flush()
        self.clock.now = 120
        recorder.flush()
        report = self.journal.inspect("execution")
        self.assertTrue(report["complete"])
        self.assertEqual(report["captured_at"], 120)
        self.assertEqual(report["metrics"]["phase_events"]["last_at"], 100)
        self.assertTrue(report["output"]["stdout"]["first_missing"])
        self.assertEqual(recorder.snapshot()["output"]["stdout"]["wait_seconds"], 20)

    def test_capture_faults_degrade_without_throwing_or_breaking_subsequent_bytes(self):
        recorder = self.recorder()
        self.assertEqual(recorder.phase("phase", details={"oversized": "x" * 1000000})["state"], "degraded")
        self.assertEqual(recorder.report_bytes("stdout", b"after")["state"], "captured")
        self.assertEqual(recorder.snapshot()["metrics"]["stdout_bytes"]["count"], 5)
        self.assertFalse(recorder.snapshot()["complete"])

    def test_cumulative_batch_replay_and_old_sequences_do_not_double_count(self):
        if os.name == "nt":
            self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=1)
        metrics = {"stdout_bytes": {"count": 3, "first_at": 100, "last_at": 100}}
        # Match a real flusher's live WAL lifetime. Each batch still opens its
        # own connection and consumes its unchanged short write allowance.
        with self.journal._flush_anchor():
            self.assertTrue(self.journal.write_batch(self.identity, source_id="worker", sequence=2, metrics=metrics, captured_at=100))
            self.assertFalse(self.journal.write_batch(self.identity, source_id="worker", sequence=2, metrics=metrics, captured_at=100))
            self.assertFalse(self.journal.write_batch(self.identity, source_id="worker", sequence=1, metrics=metrics, captured_at=100))
            metrics["stdout_bytes"]["count"] = 7
            self.journal.write_batch(self.identity, source_id="worker", sequence=3, metrics=metrics, captured_at=102)
            self.assertEqual(self.journal.inspect("execution")["metrics"]["stdout_bytes"]["count"], 7)
            metrics["stdout_bytes"]["count"] = 1
            with self.assertRaises(ObservationError):
                self.journal.write_batch(self.identity, source_id="worker", sequence=4, metrics=metrics, captured_at=103)

    def seed_committed_batch(self):
        metrics = {"stdout_bytes": {"count": 3, "first_at": 100, "last_at": 100}}
        with closing(sqlite3.connect(self.journal.path)) as connection, connection:
            connection.execute("INSERT INTO obs_sources VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (self.identity.execution_id, self.identity.attempt, self.identity.fence, "worker", 2,
                 json.dumps(self.identity.to_dict(), sort_keys=True, separators=(",", ":"),
                            ensure_ascii=False, allow_nan=False), json.dumps(metrics), "{}", 100, 100, 0,
                 "active", None, None, "[]"))
        return metrics

    def test_committed_replays_need_no_writer_clock_or_collector_activation(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        metrics = self.seed_committed_batch()
        with closing(sqlite3.connect(self.journal.path, timeout=0)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            with patch.object(self.journal, "clock", side_effect=AssertionError("replay sampled clock")), \
                    patch.object(self.journal, "_transaction", side_effect=AssertionError("replay requested writer")), \
                    patch.object(self.journal, "_activate_collector", side_effect=AssertionError("replay activated collector")):
                for sequence in (2, 1):
                    self.assertFalse(self.journal.write_batch(self.identity, source_id="worker",
                        sequence=sequence, metrics=metrics, captured_at=100, source_scope="unregistered"))
            row = writer.execute("SELECT sequence,metrics_json FROM obs_sources").fetchone()
            self.assertEqual(row[0], 2)
            self.assertEqual(json.loads(row[1]), metrics)
            writer.rollback()

    def test_advancing_batch_rechecks_a_concurrent_committed_replay(self):
        from dispatcher_sdk.observability import journal as module
        # The publisher's real SQLite COMMIT runs inside the injected overlap
        # below. Give that interleaving its own practical CI window; the other
        # journal cases continue to exercise the default 30ms write budget.
        self.options = ObservationOptions(tail_bytes=16, write_timeout=2)
        self.journal = self.open_journal()
        metrics = self.seed_committed_batch()
        original = self.journal._committed_batch_replay
        advanced = {"stdout_bytes": {"count": 7, "first_at": 100, "last_at": 102}}
        reads = []
        phases = {}
        # Prepare the competing publication before the SDK call. Only its
        # actual COMMIT interleaves the read and atomic recheck.
        with closing(module.sqlite3.connect(self.journal.path, timeout=0)) as publisher:
            # The external publisher tests committed visibility, not FULL
            # power-loss durability. The SDK journal retains FULL writes.
            publisher.execute("PRAGMA synchronous=OFF")
            self.assertEqual(publisher.execute("PRAGMA synchronous").fetchone()[0], 0)
            self.assertEqual(self.journal.durability, "full")
            # Establish this publisher's WAL before the timed interleave.
            # Its preparation cannot stand in for the SDK's admission cost.
            publisher.execute("UPDATE obs_sources SET sequence=sequence")
            publisher.commit()
            publisher.execute("BEGIN IMMEDIATE")
            publisher.execute("UPDATE obs_sources SET sequence=3,metrics_json=?", (json.dumps(advanced),))

            def publish_after_read(identity, source_id, sequence, deadline, connection):
                phases['original_deadline'] = deadline
                phases['read_began'] = time.monotonic()
                result = original(identity, source_id, sequence, deadline, connection)
                phases['read_returned'] = time.monotonic()
                phases['read_result'] = result
                reads.append(result)
                phases['publisher_in_transaction_before_commit'] = publisher.in_transaction
                phases['commit_began'] = time.monotonic()
                try:
                    publisher.commit()
                finally:
                    phases['commit_returned'] = time.monotonic()
                    phases['publisher_in_transaction_after_commit'] = publisher.in_transaction
                return result

            try:
                with patch.object(self.journal, "_committed_batch_replay", publish_after_read):
                    self.assertFalse(self.journal.write_batch(self.identity, source_id="worker", sequence=3,
                                                             metrics=metrics, captured_at=101))
            finally:
                # Persist outside the SDK call's original admission window.
                try:
                    self.storage_evidence.save(phase="concurrent-replay-publication",
                        checkpoint={"publisher_synchronous": "OFF", "sdk_durability": self.journal.durability,
                                    "original_write_timeout": self.options.write_timeout, "phases": phases,
                                    "read_results": reads})
                except BaseException as error:
                    # Secondary diagnostics must preserve the original refusal.
                    phases['diagnostic_error'] = {'type': type(error).__name__, 'message': str(error)[:2048]}
            self.assertEqual(reads, [False])
            self.assertEqual(self.journal.inspect("execution")["metrics"]["stdout_bytes"]["count"], 7)
            advanced["stdout_bytes"]["count"] = 8
            self.assertTrue(self.journal.write_batch(self.identity, source_id="worker", sequence=4,
                                                     metrics=advanced, captured_at=103))
            self.assertEqual(self.journal.inspect("execution")["metrics"]["stdout_bytes"]["count"], 8)
            self.storage_evidence.save(phase="concurrent-replay-atomic-recheck",
                checkpoint={"publisher_synchronous": "OFF", "sdk_durability": self.journal.durability,
                            "original_write_timeout": self.options.write_timeout,
                            "read_results": reads, "replayed_sequence": 3, "replayed_count": 7,
                            "advanced_sequence": 4, "advanced_count": 8})

    def test_uncommitted_newer_sequence_cannot_prove_replay(self):
        metrics = self.seed_committed_batch()
        with closing(sqlite3.connect(self.journal.path, timeout=0)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("UPDATE obs_sources SET sequence=3")
            with self.assertRaises(sqlite3.OperationalError) as caught:
                self.journal.write_batch(self.identity, source_id="worker", sequence=3,
                                         metrics=metrics, captured_at=100)
            self.assertEqual(str(caught.exception), "database is locked")
            writer.rollback()
        with closing(sqlite3.connect(self.journal.path)) as connection:
            row = connection.execute("SELECT sequence,metrics_json FROM obs_sources").fetchone()
        self.assertEqual(row[0], 2)
        self.assertEqual(json.loads(row[1]), metrics)

    def test_replay_preserves_malformed_input_and_readonly_refusal(self):
        metrics = self.seed_committed_batch()
        with patch.object(self.journal, "_committed_batch_replay", side_effect=AssertionError("invalid input reached read")):
            with self.assertRaises(ValueError):
                self.journal.write_batch(self.identity, source_id="worker", sequence=0,
                                         metrics=metrics, captured_at=100)
            with self.assertRaises(ValueError):
                self.journal.write_batch(self.identity, source_id="worker", sequence=2,
                    metrics={"stdout_bytes": {"count": -1}}, captured_at=100)
        readonly = self.open_journal(writer=False)
        with patch.object(readonly, "_committed_batch_replay", side_effect=AssertionError("readonly writer attempted replay")):
            with self.assertRaisesRegex(ObservationError, "read-only observation journal cannot write"):
                readonly.write_batch(self.identity, source_id="worker", sequence=2,
                                     metrics=metrics, captured_at=100)

    def test_replay_preserves_permanent_sql_and_binding_errors(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        metrics = self.seed_committed_batch()
        with closing(sqlite3.connect(self.journal.path)) as connection, connection:
            connection.execute("UPDATE obs_meta SET source_id='foreign-binding'")
        with self.assertRaisesRegex(ObservationError, "schema or source binding differs"):
            self.journal.write_batch(self.identity, source_id="worker", sequence=2,
                                     metrics=metrics, captured_at=100)
        with closing(sqlite3.connect(self.journal.path)) as connection, connection:
            connection.execute("UPDATE obs_meta SET source_id='host-store-id'")
            connection.execute("DROP TABLE obs_sources")
        with self.assertRaisesRegex(sqlite3.OperationalError, "no such table: obs_sources"):
            self.journal.write_batch(self.identity, source_id="worker", sequence=2,
                                     metrics=metrics, captured_at=100)

    def test_existing_writer_replay_validates_pending_schema(self):
        metrics = self.seed_committed_batch()
        existing = ObservationJournal._open_existing_writer(self.journal.path,
            kernel_path=self.journal.kernel_path, source_id=self.journal.source_id,
            options=ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2))
        with closing(sqlite3.connect(self.journal.path)) as connection, connection:
            connection.execute("CREATE TABLE obs_unexpected(value)")
        with self.assertRaisesRegex(ObservationError, "schema differs"):
            existing.write_batch(self.identity, source_id="worker", sequence=2,
                                 metrics=metrics, captured_at=100)

    def test_replay_close_error_cannot_become_a_success_or_writer_fallback(self):
        from dispatcher_sdk.observability import journal as module
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        metrics = self.seed_committed_batch()
        original = module.sqlite3.connect
        refusal = OSError("actual read connection close failed")

        class RefusingClose(sqlite3.Connection):
            def close(self):
                super().close()
                raise refusal

        def connect(*args, **kwargs):
            return original(*args, **{**kwargs, "factory": RefusingClose})

        with patch.object(module.sqlite3, "connect", connect), \
                patch.object(self.journal, "_transaction", side_effect=AssertionError("close failure fell back")):
            with self.assertRaises(OSError) as caught:
                self.journal.write_batch(self.identity, source_id="worker", sequence=2,
                                         metrics=metrics, captured_at=100)
        self.assertIs(caught.exception, refusal)

    def test_replay_close_expiry_cannot_return_success(self):
        from dispatcher_sdk.observability import journal as module
        from dispatcher_sdk.observability.journal import _ObservationWriteBudgetExceeded
        metrics = self.seed_committed_batch()
        original = module.sqlite3.connect
        timeout = self.options.write_timeout

        class SlowClose(sqlite3.Connection):
            def close(self):
                super().close()
                time.sleep(timeout + .01)

        def connect(*args, **kwargs):
            return original(*args, **{**kwargs, "factory": SlowClose})

        with patch.object(module.sqlite3, "connect", connect), \
                patch.object(self.journal, "_transaction", side_effect=AssertionError("replay requested writer")):
            with self.assertRaises(_ObservationWriteBudgetExceeded) as caught:
                self.journal.write_batch(self.identity, source_id="worker", sequence=2,
                                         metrics=metrics, captured_at=100)
        self.assertTrue(caught.exception.rollback_confirmed)

    def test_read_expiry_refuses_writer_under_original_absolute_deadline(self):
        from dispatcher_sdk.observability import journal as module
        from dispatcher_sdk.observability.journal import _ObservationWriteBudgetExceeded
        original_connect, original_read = module.sqlite3.connect, self.journal._committed_batch_replay
        connections, read_deadlines = [], []
        owner = threading.current_thread()

        def connect(path, *args, **kwargs):
            if threading.current_thread() is owner:
                connections.append(str(path))
            return original_connect(path, *args, **kwargs)

        def read(identity, source_id, sequence, deadline, connection):
            read_deadlines.append(deadline)
            result = original_read(identity, source_id, sequence, deadline, connection)
            time.sleep(self.options.write_timeout + .01)
            return result

        # Other threads can use this module while patched; count all connections
        # by the synchronous write owner without changing their connections.
        journal_sqlite = SimpleNamespace(**vars(module.sqlite3))
        journal_sqlite.connect = connect
        with patch.object(module, "sqlite3", journal_sqlite), \
                patch.object(self.journal, "_committed_batch_replay", read), \
                patch.object(self.journal, "clock", side_effect=AssertionError("expired writer sampled clock")):
            with self.assertRaises(_ObservationWriteBudgetExceeded) as caught:
                self.journal.write_batch(self.identity, source_id="new-worker", sequence=1,
                    metrics={"stdout_bytes": {"count": 1}}, captured_at=100)
        self.assertTrue(caught.exception.rollback_confirmed)
        self.assertEqual(len(read_deadlines), 1)
        self.assertEqual(len(connections), 1)
        self.assertEqual(connections[0], self.journal.path.as_uri() + "?mode=rw")

    def test_late_old_attempt_is_history_without_changing_current(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        old = self.recorder(source_id="old")
        old.report_bytes("stdout", b"old")
        old.flush()
        current = ObservationIdentity("execution", 2, 2, run_id="run", task_id="task", task_attempt=0)
        self.journal.bind_current(current)
        fresh = ActivityRecorder(self.journal, current, source_id="fresh", clock=self.clock)
        fresh.report_bytes("stdout", b"new")
        fresh.flush()
        self.clock.now = 150
        old.report_bytes("stdout", b"late")
        old.flush()
        self.assertFalse(self.journal.bind_current(self.identity))
        report = self.journal.inspect("execution")
        self.assertEqual(report["identity"]["attempt"], 2)
        self.assertEqual(report["tails"]["stdout"], "new")
        self.assertEqual(report["captured_at"], 100)
        history = self.journal.inspect("execution", attempt=1, fence=1)
        self.assertFalse(history["current"])
        self.assertEqual(history["metrics"]["stdout_bytes"]["count"], 7)

    def test_readonly_missing_file_never_initializes_and_read_queries_do_not_write(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        missing = self.root / "missing.sqlite3"
        with self.assertRaises(sqlite3.OperationalError):
            ObservationJournal.open_readonly(missing, kernel_path=self.root / "kernel.sqlite3", source_id="host-store-id")
        self.assertFalse(missing.exists())
        recorder = self.recorder()
        recorder.report_bytes("stdout", b"bytes")
        recorder.flush()
        with closing(sqlite3.connect(self.journal.path)) as connection:
            before = tuple(connection.iterdump())
        reader = self.open_journal(writer=False)
        reader.inspect("execution")
        reader.events("execution")
        with self.assertRaises(ObservationError):
            reader.bind_current(self.identity)
        with closing(sqlite3.connect(self.journal.path)) as connection:
            self.assertEqual(tuple(connection.iterdump()), before)

    def test_incompatible_binding_and_schema_are_not_repaired(self):
        with self.assertRaises(ObservationError):
            ObservationJournal(self.journal.path, kernel_path=self.root / "kernel.sqlite3", source_id="different")
        with closing(sqlite3.connect(self.journal.path)) as connection:
            connection.execute("DROP INDEX obs_events_execution")
            connection.commit()
        with self.assertRaises(ObservationError):
            self.open_journal()

    def test_tails_queue_events_and_queries_are_bounded(self):
        options = ObservationOptions(tail_bytes=16, queue_items=3, queue_bytes=1024,
                                     batch_summaries=2, page_events=2, query_bytes=4096)
        recorder = ActivityRecorder(self.journal, self.identity, options=options, clock=self.clock)
        recorder.report_bytes("stdout", b"x" * 10000)
        for number in range(100):
            recorder.phase(f"phase-{number}")
        snapshot = recorder.snapshot()
        self.assertEqual(len(snapshot["tails"]["stdout"]), 16)
        self.assertEqual(snapshot["metrics"]["stdout_bytes"]["count"], 10000)
        self.assertLessEqual(snapshot["queued_items"], 3)
        self.assertLessEqual(snapshot["queued_bytes"], 1024)
        self.assertGreater(snapshot["dropped_events"], 0)
        # A bounded write may fail under slow storage. Drain the retained
        # three events before testing pagination of the durable rows.
        deadline = time.monotonic() + 5
        while recorder.snapshot()["queued_items"] and time.monotonic() < deadline:
            recorder.flush()
        self.assertEqual(recorder.snapshot()["queued_items"], 0)
        reader = self.open_journal(writer=False, options=options)
        page = reader.events("execution", limit=999)
        self.assertLessEqual(len(page["events"]), 2)
        self.assertTrue(page["has_more"])
        next_page = reader.events("execution", after=page["cursor"])
        self.assertGreater(next_page["cursor"], page["cursor"])
        self.assertFalse(reader.inspect("execution")["complete"])

    def test_real_storage_lock_does_not_block_capture_and_flush_is_bounded(self):
        recorder = self.recorder()
        with closing(sqlite3.connect(self.journal.path)) as blocker:
            blocker.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            recorder.report_bytes("stdout", b"before")
            result = recorder.flush()
            self.assertEqual(result["state"], "degraded")
            self.assertLess(time.monotonic() - started, .5)
            recorder.report_bytes("stdout", b"during")
            self.assertEqual(recorder.snapshot()["metrics"]["stdout_bytes"]["count"], 12)
            blocker.rollback()
        self.assertEqual(recorder.flush()["state"], "persisted")
        self.assertEqual(self.journal.inspect("execution")["metrics"]["stdout_bytes"]["count"], 12)

    def test_process_freshness_and_invisibility_preserve_historical_observation(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        self.journal.register_process(self.identity, "worker", role="handler", pid=123, birth_identity="birth", namespace="launch")
        self.journal.observe_process(self.identity, "worker", "alive", evidence={"method": "handle"})
        self.assertEqual(self.journal.inspect("execution")["processes"][0]["state"], "alive")
        self.clock.now = 110
        process = self.journal.inspect("execution")["processes"][0]
        self.assertEqual(process["state"], "unknown")
        self.assertEqual(process["last_observed_state"], "alive")
        self.journal.observe_process(self.identity, "worker", "unknown", unknown_reason="namespace_invisible")
        process = self.journal.inspect("execution")["processes"][0]
        self.assertEqual(process["unknown_reason"], "namespace_invisible")

    def test_phase_and_wait_observations_do_not_imply_business_control(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        self.journal.phase(self.identity, "handler_entered")
        self.journal.record_wait(self.identity, "wait", details={"kind": "external_service", "reason": "response"})
        self.clock.now = 105
        self.journal.end_wait(self.identity, "wait", state="failed")
        report = self.journal.inspect("execution")
        self.assertEqual(report["phases"][0]["phase"], "handler_entered")
        self.assertEqual(report["waits"][0]["state"], "failed")
        self.assertEqual(report["waits"][0]["ended_at"], 105)

    def test_invalid_unbounded_options_and_policies_rejected(self):
        for options in ({"flush_interval": float("inf")}, {"queue_items": 0}, {"write_timeout": -1}):
            with self.assertRaises(ValueError):
                ObservationOptions(**options)
        with self.assertRaises(ValueError):
            StallPolicy("policy", metrics=())

    def test_explicit_collector_scope_replaces_crashed_incarnation_and_preserves_history(self):
        # Publish each prerequisite before advancing the clock or replacing
        # its collector. Keep one finite maintenance window and each original
        # .03s write allowance, retrying only the exact retained batch.
        maintenance = {"began": time.monotonic(), "timeout_seconds": 1, "flushes": []}
        self.addCleanup(self.storage_evidence.save, phase="collector_flush_maintenance", checkpoint=maintenance)

        def persist_retained(recorder, stage):
            return persist_retained_batch(self, recorder, stage=stage,
                maintenance=maintenance, captured_at=lambda: self.clock.now)

        old = self.recorder(source_id="old-handler", source_scope="handler")
        old.enable_stream("stdout")
        old.report_bytes("stdout", b"old")
        old.phase("handler_entered")
        persist_retained(old, "old_collector")
        self.clock.now = 110
        self.assertFalse(self.journal.inspect("execution")["complete"])
        fresh = self.recorder(source_id="new-handler", source_scope="handler")
        fresh.enable_stream("stdout")
        persist_retained(fresh, "replacement_collector")
        report = self.journal.inspect("execution")
        self.assertTrue(report["complete"])
        self.assertEqual([source["source_id"] for source in report["sources"]], ["new-handler"])
        self.assertEqual(report["retired_sources"][0]["source_id"], "old-handler")
        self.assertEqual(report["metrics"]["stdout_bytes"]["count"], 3)
        self.assertEqual(report["metrics"]["stdout_bytes"]["first_at"], 100)
        self.assertIn("collector_replaced", [event["kind"] for event in self.journal.events("execution")["events"]])
        old.report_bytes("stdout", b"late")
        persist_retained(old, "late_old_collector")
        report = self.journal.inspect("execution")
        self.assertEqual(report["metrics"]["stdout_bytes"]["count"], 3)
        self.assertEqual(report["sources"][0]["source_id"], "new-handler")

    def test_independent_scopes_and_insufficient_coverage_cannot_retire_unknown_collector(self):
        maintenance = {"began": time.monotonic(), "timeout_seconds": 1, "flushes": []}
        self.addCleanup(self.storage_evidence.save, phase="collector_flush_maintenance", checkpoint=maintenance)

        def persist_retained(recorder, stage):
            return persist_retained_batch(self, recorder, stage=stage,
                maintenance=maintenance, captured_at=lambda: self.clock.now)

        handler = self.recorder(source_id="old-handler", source_scope="handler")
        handler.enable_stream("stdout")
        persist_retained(handler, "old_handler")
        initial = self.journal.inspect("execution")
        self.assertIn("stdout_bytes", initial["metrics"])
        self.clock.now = 110
        independent = self.recorder(source_id="independent")
        persist_retained(independent, "independent")
        driver = self.recorder(source_id="driver", source_scope="driver")
        persist_retained(driver, "driver")
        partial = self.recorder(source_id="partial", source_scope="handler", metric_coverage=("heartbeat",))
        partial.heartbeat()
        persist_retained(partial, "partial_handler")
        report = self.journal.inspect("execution")
        self.assertIn("old-handler", [source["source_id"] for source in report["sources"]])
        self.assertEqual(next(source for source in report["sources"] if source["source_id"] == "old-handler")["continuity"], "unknown")
        self.assertFalse(report["complete"])
        self.assertEqual(report["retired_sources"], [])

    def test_replacement_does_not_claim_uninstalled_old_metric_is_currently_known(self):
        self.journal.options = ObservationOptions(tail_bytes=self.options.tail_bytes, write_timeout=2)
        old = self.recorder(source_id="old-handler", source_scope="handler")
        old.enable_stream("stdout")
        old.flush()
        self.clock.now = 110
        fresh = self.recorder(source_id="new-handler", source_scope="handler")
        fresh.flush()
        report = self.journal.inspect("execution")
        self.assertNotIn("stdout_bytes", report["metrics"])
        self.assertFalse(report["output"]["stdout"]["known"])

    def test_scope_registration_recovers_after_temporary_storage_lock(self):
        old = self.recorder(source_id="old-handler", source_scope="handler")
        old.enable_stream("stdout")
        old.flush()
        with closing(sqlite3.connect(self.journal.path)) as blocked:
            blocked.execute("BEGIN IMMEDIATE")
            fresh = self.recorder(source_id="fresh-handler", source_scope="handler")
            self.assertIsNone(fresh.snapshot()["collector_incarnation"])
            self.assertEqual(fresh.report_bytes("stdout", b"fresh")["state"], "captured")
            blocked.rollback()
        self.assertEqual(fresh.flush()["state"], "persisted")
        report = self.journal.inspect("execution")
        self.assertEqual([row["source_id"] for row in report["sources"]], ["fresh-handler"])
        self.assertEqual(report["metrics"]["stdout_bytes"]["count"], 5)

    def test_replayed_receipt_arriving_before_first_advance_still_updates_progress_clock_once(self):
        acknowledged, release = threading.Event(), threading.Event()
        first = [True]
        def confirm(key, *, details, timeout):
            if first[0]:
                first[0] = False
                acknowledged.set()
                release.wait(1)
                return {"state": "confirmed", "revision": 1, "advanced": True}
            return {"state": "confirmed", "revision": 1, "advanced": False}
        recorder = self.recorder(progress_confirm=confirm)
        thread = threading.Thread(target=lambda: recorder.progress("milestone"))
        thread.start()
        self.assertTrue(acknowledged.wait(1))
        self.assertFalse(recorder.progress("milestone")["advanced"])
        self.clock.now = 120
        release.set()
        thread.join(1)
        self.assertFalse(thread.is_alive())
        self.assertEqual(recorder.snapshot()["metrics"]["progress"]["count"], 1)
        self.assertEqual(recorder.snapshot()["no_progress_seconds"], 0)
        self.clock.now = 125
        recorder.progress("milestone")
        self.assertEqual(recorder.snapshot()["metrics"]["progress"]["count"], 1)
        self.assertEqual(recorder.snapshot()["no_progress_seconds"], 5)

    def test_metric_name_limits_and_large_valid_aggregation_respect_read_budget(self):
        with self.assertRaises(ValueError):
            self.journal.write_batch(self.identity, source_id="invalid", sequence=1,
                metrics={"x" * 100000: {"count": 0, "first_at": None, "last_at": None}}, captured_at=100)
        # This is a read-aggregation fixture. Seed the same valid persisted
        # dataset in one test-owned transaction rather than assuming 64 SDK
        # writes each finish within the unrelated 30ms admission window.
        # SDK admission expiry and batch validation have dedicated real-write
        # tests; neither their budgets nor this read's .5/.6 bounds change.
        rows = []
        for source in range(64):
            metrics = {f"metric_{source}_{number}_" + "x" * 100: {"count": 0, "first_at": None, "last_at": None}
                       for number in range(32)}
            rows.append((self.identity.execution_id, self.identity.attempt, self.identity.fence,
                f"source-{source:03}", 1, json.dumps(self.identity.to_dict()), json.dumps(metrics),
                "{}", 100, self.clock(), 0, "active", None, None, "[]"))
        with closing(sqlite3.connect(self.journal.path, timeout=0)) as connection, connection:
            connection.executemany("INSERT INTO obs_sources VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM obs_sources").fetchone()[0], 64)
        started = time.monotonic()
        report = self.journal.inspect("execution", timeout=.5)
        self.assertLess(time.monotonic() - started, .6)
        self.assertFalse(report["complete"])
        self.assertTrue(report["truncated"])
        self.assertLessEqual(len(json.dumps(report, ensure_ascii=False, separators=(",", ":")).encode()), self.options.query_bytes)

    def test_expired_query_returns_bounded_partial_and_keeps_event_cursor(self):
        self.journal.phase(self.identity, "handler_entered", timeout_seconds=1)
        report = self.journal.inspect("execution", timeout=0)
        self.assertTrue(report["timed_out"])
        self.assertFalse(report["complete"])
        page = self.journal.events("execution", after=0, timeout=0)
        self.assertTrue(page["timed_out"])
        self.assertEqual(page["cursor"], 0)
        self.assertEqual(page["events"], [])

    def test_report_bounding_honors_caller_inspection_budget(self):
        from dispatcher_sdk._inspection import InspectionBudget
        self.journal.phase(self.identity, "handler_entered", timeout_seconds=1)
        report = self.journal.inspect("execution", timeout=1)
        report["runtime_metadata"] = {"enabled": True}
        report.update(diagnostics={"evidence": "d" * 1900},
            settlement_obligations=[{"evidence": "s" * 1900}],
            result={"details": "r" * 1900})
        from dataclasses import replace
        self.journal.options = replace(self.options, query_bytes=4096)
        budget = InspectionBudget(0, None)
        started = time.monotonic()
        bounded = self.journal._bound_report(report, budget)
        self.assertLess(time.monotonic() - started, .05)
        self.assertTrue(bounded["timed_out"])
        self.assertEqual(bounded["phases"], [])
        import json
        self.assertLessEqual(len(json.dumps(bounded).encode()), 4096)

    def test_close_retries_exact_final_batch_after_real_lock_release(self):
        recorder = self.recorder()
        recorder.report_bytes("stdout", b"final bytes without newline")
        locked, release, failed = threading.Event(), threading.Event(), threading.Event()
        def hold_write_lock():
            with closing(sqlite3.connect(self.journal.path)) as connection:
                connection.execute("BEGIN IMMEDIATE")
                locked.set()
                release.wait(2)
                connection.rollback()
        locker = threading.Thread(target=hold_write_lock)
        locker.start()
        self.assertTrue(locked.wait(1))
        write_batch = self.journal.write_batch
        attempted_sequences = []
        def tracked_batch(*args, **kwargs):
            attempted_sequences.append(kwargs["sequence"])
            try:
                return write_batch(*args, **kwargs)
            except sqlite3.OperationalError:
                failed.set()
                raise
        results = []
        try:
            with patch.object(self.journal, "write_batch", side_effect=tracked_batch):
                closer = threading.Thread(target=lambda: results.append(recorder.close(timeout=.8)))
                closer.start()
                self.assertTrue(failed.wait(1))
                release.set()
                closer.join(1)
                self.assertFalse(closer.is_alive())
        finally:
            release.set()
            locker.join(1)
        self.assertEqual(results[0]["state"], "persisted")
        self.assertTrue(results[0]["final_flush_persisted"])
        self.assertTrue(results[0]["source_closed"])
        self.assertGreaterEqual(len(attempted_sequences), 2)
        self.assertEqual(len(set(attempted_sequences)), 1)
        self.assertEqual(recorder.close(timeout=.1), results[0])
        report = self.journal.inspect("execution")
        self.assertEqual(report["metrics"]["stdout_bytes"]["count"], 27)
        self.assertFalse(report["output"]["stderr"]["known"])

    def test_close_has_one_total_budget_under_persistent_write_lock(self):
        recorder = self.recorder()
        recorder.report_bytes("stdout", b"retained")
        with closing(sqlite3.connect(self.journal.path)) as connection:
            connection.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            result = recorder.close(timeout=.05)
            self.assertLess(time.monotonic() - started, .09)
            self.assertFalse(result["final_flush_persisted"])
            self.assertNotEqual(result["state"], "persisted")
            self.assertEqual(recorder.snapshot()["metrics"]["stdout_bytes"]["count"], 8)
            # Let the already in-flight short SQLite operation finish while
            # the lock remains held. The one worker cannot open a new window.
            recorder._close_complete.wait(.2)
            self.assertTrue(recorder._close_complete.is_set())
            connection.rollback()
        self.assertFalse(recorder.close(timeout=.1)["final_flush_persisted"])

    def test_close_reuses_flusher_and_bounds_all_resource_waits(self):
        class SlowObserver:
            def __init__(self):
                self._stop = threading.Event()
                self._wake = threading.Event()
                self._thread = None

            def close(self, *, timeout):
                time.sleep(timeout)
                return {"unfinished_collector": True}

        for pressure in (False, True):
            with self.subTest(competing_writer=pressure):
                recorder = self.recorder(start=True)
                flusher = recorder._thread
                recorder._process_observer = SlowObserver()
                recorder.report_bytes("stdout", b"last")
                durable, locked, release = (threading.Event() for _ in range(3))
                stages, writer_errors = [], []
                original_write = self.journal.write_batch
                original_close_source = self.journal.close_source

                def hold_writer():
                    try:
                        if not durable.wait(2):
                            return
                        with closing(sqlite3.connect(self.journal.path, timeout=.03)) as connection:
                            connection.execute("BEGIN IMMEDIATE")
                            locked.set()
                            release.wait(2)
                            connection.rollback()
                    except Exception as error:
                        writer_errors.append(repr(error))

                def write(*args, **kwargs):
                    stages.append({"stage": "write", "at": time.monotonic(), "sequence": kwargs["sequence"]})
                    result = original_write(*args, **kwargs)
                    stages.append({"stage": "write_confirmed", "at": time.monotonic()})
                    if pressure:
                        durable.set()
                        if not locked.wait(2):
                            raise RuntimeError("competing SQLite writer did not acquire its lock")
                    return result

                def close_source(*args, **kwargs):
                    stages.append({"stage": "source_close", "at": time.monotonic()})
                    return original_close_source(*args, **kwargs)

                writer = threading.Thread(target=hold_writer, name="observation-close-competing-writer") if pressure else None
                if writer is not None:
                    writer.start()
                with patch.object(self.journal, "write_batch", write), patch.object(self.journal, "close_source", close_source):
                    try:
                        started = time.monotonic()
                        result = deepcopy(recorder.close(timeout=.4))
                        elapsed = time.monotonic() - started
                        original_deadline = recorder._close_deadline
                        self.storage_evidence.save(phase="close-pressured" if pressure else "close-nominal",
                            checkpoint={"receipt": result, "elapsed": elapsed, "original_deadline": original_deadline,
                                "close_complete": recorder._close_complete.is_set(), "flusher_alive": flusher.is_alive(),
                                "stages": list(stages)})
                        self.assertLess(elapsed, .44)
                        self.assertIs(recorder._thread, flusher)
                        if pressure:
                            self.assertFalse(result["source_closed"], result)
                        if result["source_closed"]:
                            self.assertTrue(result["final_flush_persisted"], result)
                            self.assertEqual("pending", result["state"], result)
                            self.assertEqual("process_observer_still_active", result["reason"], result)
                        else:
                            self.assertNotEqual("persisted", result["state"], result)
                    finally:
                        release.set()
                        if writer is not None:
                            writer.join(2)
                        # This drains ownership only. It cannot renew close's
                        # deadline, replay a batch, or upgrade its returned receipt.
                        drained = recorder._join_owned_workers(time.monotonic() + 2)
                self.assertEqual(writer_errors, [])
                if writer is not None:
                    self.assertFalse(writer.is_alive())
                    self.assertTrue(locked.is_set(), stages)
                self.assertEqual(drained["state"], "closed", drained)
                self.assertTrue(recorder._close_complete.is_set())
                self.assertEqual(recorder._close_deadline, original_deadline)
                self.assertIs(recorder._thread, flusher)
                completed = deepcopy(recorder._close_result)
                with closing(sqlite3.connect(self.journal.path)) as connection:
                    row = connection.execute("SELECT state,sequence,metrics_json FROM obs_sources WHERE source_id=?",
                                             (recorder.source_id,)).fetchone()
                self.storage_evidence.save(phase="drained-pressured" if pressure else "drained-nominal",
                    checkpoint={"original_receipt": result, "completed_receipt": completed, "ownership": drained,
                        "source_row": row, "original_deadline": original_deadline, "stages": stages})
                if completed["final_flush_persisted"]:
                    self.assertEqual(json.loads(row[2])["stdout_bytes"]["count"], 4)
                if completed["source_closed"]:
                    self.assertTrue(completed["final_flush_persisted"], completed)
                    self.assertEqual(row[0], "closed")
                elif row is not None:
                    self.assertEqual(row[0], "active")
                if "process_observer" in completed:
                    self.assertTrue(completed["process_observer"]["unfinished_collector"])
                    self.assertNotEqual("persisted", completed["state"], completed)
                # Native Windows rename must succeed after actual handles are
                # released; a green lifetime receipt alone does not prove that.
                renamed = self.journal.path.with_suffix(".released")
                self.journal.path.rename(renamed)
                renamed.rename(self.journal.path)
                self.storage_evidence.save(phase="released-pressured" if pressure else "released-nominal",
                    checkpoint={"original_receipt": result, "completed_receipt": completed,
                        "ownership": drained, "rename_roundtrip": True, "source_row": row})


if __name__ == "__main__":
    unittest.main()
