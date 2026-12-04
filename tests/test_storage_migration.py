from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from dispatcher_sdk.content import CONTENT_PREFIX, decode_value
from dispatcher_sdk.execution_kernel import (
    ExecutionCommandV2, RetryPolicy, SQLiteKernel, StorageIsolationError,
)
from dispatcher_sdk.execution_kernel._sqlite_schema import (
    KERNEL_SCHEMA_V2, KERNEL_SCHEMA_V3, KERNEL_SCHEMA_V4, KERNEL_SCHEMA_V5, KERNEL_SCHEMA_V6, KERNEL_SCHEMA_V7, KERNEL_SCHEMA_V8, KERNEL_SCHEMA_V9, KERNEL_SCHEMA_V10, KERNEL_SCHEMA_V11, KERNEL_SCHEMA_V12, KERNEL_SCHEMA_V13, KERNEL_SCHEMA_V14, KERNEL_SCHEMA_V15, KERNEL_SCHEMA_V16, KERNEL_SCHEMA_V17, KERNEL_SCHEMA_V18, KERNEL_SCHEMA_V19, KERNEL_STORAGE_SCHEMA_VERSION, SCHEMA_SQL,
    _schema_statement_for, KERNEL_V20_INDEXES, validate_kernel_schema_v5,
)
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.maintenance import (
    InvalidLeaseError,
    MaintenanceBusyError,
    maintenance_lease,
    storage_participant,
)
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.contracts import canonical
from dispatcher_sdk.orchestrator.notifications import NotificationsMixin
from dispatcher_sdk.orchestrator.results import ResultsMixin
from dispatcher_sdk.orchestrator.store import (
    LEGACY_SCHEMA, SCHEMA_V3, execute_schema, initialize_storage_tracking,
)
from dispatcher_sdk.storage_migration import StorageMigrationError, compact_database, upgrade_storage


class KernelOnlyMigrationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "kernel.sqlite3"
        self.destination = self.root / "upgraded.sqlite3"

    @staticmethod
    def _historical_rows(path):
        with closing(sqlite3.connect(path)) as connection:
            return {
                table: connection.execute(f"SELECT * FROM {table}").fetchall()
                for (table,) in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name LIKE 'kernel_%' AND name NOT IN "
                    "('kernel_schema_meta','kernel_execution_limits',"
                    "'kernel_supervision','kernel_progress_keys','kernel_budget_samples','kernel_budget_sample_receipts',"
                    "'kernel_store_identity','kernel_control_pause_receipts','kernel_control_pause_pages',"
                    "'kernel_run_authorities','kernel_revision_installs','kernel_legacy_imports',"
                    "'kernel_legacy_import_pages','kernel_legacy_pending_commands',"
                    "'kernel_revision_content_pages','kernel_resume_receipts','kernel_activation_receipts',"
                    "'kernel_initial_admission_bindings','kernel_budget_policies','kernel_budget_dependencies',"
                    "'kernel_supervisor_obligations','kernel_projection_declarations',"
                    "'kernel_projection_receipts','kernel_projection_requirements','kernel_control_takeovers',"
                    "'kernel_lifecycle_producers','kernel_lifecycle_outbox','kernel_lifecycle_metadata',"
                    "'kernel_lifecycle_retired','kernel_completion_authority',"
                    "'kernel_completion_intents','kernel_completion_admissions','kernel_completion_delivery_authority','kernel_completion_return_witness','kernel_copied_legacy_witness')"
                ).fetchall()
            }

    def _seed(self, schema):
        with closing(sqlite3.connect(self.source)) as connection:
            connection.executescript(schema)
            connection.execute(
                "INSERT INTO kernel_executions(execution_id,idempotency_key,"
                "registry_revision,command_json,state,attempt,redelivery_count,"
                "next_attempt_at,fence,started_at,recovery_effect_id,"
                "recovery_target_state,revision,created_at,updated_at) VALUES"
                "('execution','key','registry','{}','recovery_required',1,0,1,1,"
                "1,'effect','queued',2,1,2)"
            )
            connection.execute(
                "INSERT INTO kernel_effects(effect_id,execution_id,name,request_json,"
                "state,lease_id,claim_id,attempt,fence,prepared_at,indeterminate_at,"
                "revision) VALUES('effect','execution','external','{}',"
                "'indeterminate','lease','claim',1,1,1,2,2)"
            )
            connection.execute(
                "INSERT INTO kernel_events VALUES(1,'event','execution',2,'fixture',"
                "'running','recovery_required','{}',2)"
            )
            connection.execute("UPDATE kernel_clock SET event_sequence=1,watermark=2")
            connection.execute(
                "INSERT INTO kernel_result_outbox(result_id,execution_id,result_json,"
                "state,fence,attempts,max_attempts,next_attempt_at,revision,created_at,"
                "updated_at) VALUES('result','settled','{}','pending',0,0,5,2,1,2,2)"
            )
            connection.commit()

    def test_copy_upgrade_preserves_history_and_unresolved_obligations(self):
        self._seed(KERNEL_SCHEMA_V3)
        with closing(sqlite3.connect(self.source)) as connection:
            connection.execute("INSERT INTO kernel_run_controls VALUES('run',2,1,'pausing',9,4,500)")
            connection.execute("INSERT INTO kernel_managed_executions VALUES('sdk-managed:draining','run',1,1)")
            connection.commit()
        original = self._historical_rows(self.source)
        with self.assertRaises(StorageIsolationError):
            SQLiteKernel(self.source)
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as lease:
            report = upgrade_storage(self.source, self.destination, lease=lease)
        self.assertEqual(self._historical_rows(self.source), original)
        self.assertEqual(self._historical_rows(self.destination), original)
        self.assertEqual(report["component"], "execution_kernel")
        self.assertEqual((report["source_version"], report["target_version"]), (3, KERNEL_STORAGE_SCHEMA_VERSION))
        self.assertFalse(report["observation_journal_included"])
        with SQLiteKernel(self.destination):
            pass
        with closing(sqlite3.connect(self.destination)) as connection:
            self.assertEqual(connection.execute("SELECT schema_version FROM kernel_schema_meta").fetchone()[0], KERNEL_STORAGE_SCHEMA_VERSION)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM kernel_execution_limits").fetchone()[0], 0)

    def test_standalone_v2_and_current_sources_are_supported(self):
        for version, schema in ((2, KERNEL_SCHEMA_V2), (4, KERNEL_SCHEMA_V4),
                                (5, KERNEL_SCHEMA_V5), (6, KERNEL_SCHEMA_V6), (7, KERNEL_SCHEMA_V7),
                                (8, KERNEL_SCHEMA_V8), (9, KERNEL_SCHEMA_V9), (10, KERNEL_SCHEMA_V10),
                                (11, KERNEL_SCHEMA_V11), (12, KERNEL_SCHEMA_V12), (13, KERNEL_SCHEMA_V13), (14, KERNEL_SCHEMA_V14), (15, KERNEL_SCHEMA_V15), (16, KERNEL_SCHEMA_V16), (17, KERNEL_SCHEMA_V17), (18, KERNEL_SCHEMA_V18), (19, KERNEL_SCHEMA_V19), (KERNEL_STORAGE_SCHEMA_VERSION, SCHEMA_SQL)):
            with self.subTest(version=version):
                self.source = self.root / f"kernel-v{version}.sqlite3"
                self.destination = self.root / f"upgraded-v{version}.sqlite3"
                self._seed(schema)
                if version in (4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19):
                    with closing(sqlite3.connect(self.source)) as connection:
                        connection.execute("INSERT INTO kernel_execution_limits(execution_id,envelope_json) VALUES('execution','{}')")
                        connection.execute("INSERT INTO kernel_supervision(execution_id,attempt,fence,progress_revision,episode_id) VALUES('execution',1,1,2,'episode')")
                        connection.execute("INSERT INTO kernel_progress_keys VALUES('execution',1,'progress',2)")
                        if version == 11:
                            connection.execute("INSERT INTO kernel_lifecycle_producers VALUES('producer','execution',1,1,1,'closed')")
                            connection.execute("INSERT INTO kernel_lifecycle_outbox(sequence,token,event_id,phase,payload_json,delivered) VALUES(13,'producer','event-13','closed',NULL,1)")
                        connection.commit()
                original = self._historical_rows(self.source)
                with maintenance_lease(self.source, "tests", "kernel-upgrade") as lease:
                    report = upgrade_storage(self.source, self.destination, lease=lease)
                self.assertEqual((report["source_version"], report["target_version"]), (version, KERNEL_STORAGE_SCHEMA_VERSION))
                copied = self._historical_rows(self.destination)
                self.assertEqual({table: copied[table] for table in original}, original)
                if version in (4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19):
                    with closing(sqlite3.connect(self.source)) as source, closing(sqlite3.connect(self.destination)) as target:
                        for table in ("kernel_execution_limits", "kernel_supervision", "kernel_progress_keys"):
                            self.assertEqual(target.execute(f"SELECT * FROM {table}").fetchall(),
                                             source.execute(f"SELECT * FROM {table}").fetchall())
                if version in (11, 12, 13, 14, 15, 16, 17, 18, 19):
                    with closing(sqlite3.connect(self.source)) as source, closing(sqlite3.connect(self.destination)) as target:
                        for table in ("kernel_lifecycle_producers", "kernel_lifecycle_outbox"):
                            self.assertEqual(target.execute(f"SELECT * FROM {table}").fetchall(),
                                             source.execute(f"SELECT * FROM {table}").fetchall())
                        expected_watermark = 13 if version == 11 else source.execute(
                            "SELECT legacy_max_sequence FROM kernel_lifecycle_metadata WHERE singleton=1"
                        ).fetchone()[0]
                        self.assertEqual(target.execute(
                            "SELECT legacy_max_sequence FROM kernel_lifecycle_metadata WHERE singleton=1"
                        ).fetchone()[0], expected_watermark)
                with SQLiteKernel(self.destination) as kernel:
                    if version < 16:
                        self.assertEqual([], kernel._connection.execute(
                            "SELECT * FROM kernel_completion_delivery_authority").fetchall())

    def test_failed_private_upgrade_does_not_publish_or_change_source(self):
        self._seed(KERNEL_SCHEMA_V3)
        original = self._historical_rows(self.source)
        def failpoint(stage):
            if stage == "after_schema":
                raise RuntimeError("injected failure")
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as lease:
            with self.assertRaisesRegex(RuntimeError, "injected failure"):
                upgrade_storage(self.source, self.destination, lease=lease, failpoint=failpoint)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self._historical_rows(self.source), original)
        with closing(sqlite3.connect(self.source)) as connection:
            self.assertEqual(connection.execute("SELECT schema_version FROM kernel_schema_meta").fetchone()[0], 3)

    def test_v5_copy_preserves_membership_and_rejects_old_writer_schema(self):
        self._seed(KERNEL_SCHEMA_V5)
        with closing(sqlite3.connect(self.source)) as connection:
            connection.execute("INSERT INTO kernel_run_controls VALUES('run',2,1,'paused',9,4,500)")
            connection.execute("INSERT INTO kernel_managed_executions VALUES('sdk-managed:old','run',1,0)")
            connection.commit()
            before_tables = {name: connection.execute(f"SELECT * FROM {name}").fetchall()
                             for (name,) in connection.execute(
                                 "SELECT name FROM sqlite_master WHERE type='table' "
                                 "AND name LIKE 'kernel_%' AND name != 'kernel_schema_meta'")}
        before = self._historical_rows(self.source)
        with self.assertRaises(StorageIsolationError):
            SQLiteKernel(self.source)
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as lease:
            report = upgrade_storage(self.source, self.destination, lease=lease)
        self.assertEqual((report["source_version"], report["target_version"]), (5, KERNEL_STORAGE_SCHEMA_VERSION))
        self.assertEqual(self._historical_rows(self.source), before)
        self.assertEqual(self._historical_rows(self.destination), before)
        with closing(sqlite3.connect(self.destination)) as connection:
            for name, rows in before_tables.items():
                self.assertEqual(connection.execute(f"SELECT * FROM {name}").fetchall(), rows)
            with self.assertRaises(StorageIsolationError):
                validate_kernel_schema_v5(connection)
            connection.execute("INSERT INTO kernel_managed_executions VALUES('old-execution','run',1,0)")
            connection.rollback()
        with SQLiteKernel(self.destination):
            pass

    def test_v6_ordinary_nonprefixed_submit_and_claim(self):
        command = ExecutionCommandV2("ordinary", "ordinary-key", "test-registry",
                                     "other", None, "work", 1, RetryPolicy(), 30, {})
        with SQLiteKernel(self.source) as kernel:
            kernel.submit(command)
            lease = kernel.claim("worker", registry_revision="test-registry")
            self.assertEqual(lease.execution_id, "ordinary")

    def test_v5_weakened_schema_is_not_copied(self):
        self._seed(KERNEL_SCHEMA_V5.replace(
            "length(trim(execution_id)) > 0 AND substr(execution_id, 1, 12) = 'sdk-managed:'",
            "length(trim(execution_id)) > 0", 1))
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as lease:
            with self.assertRaises(StorageMigrationError):
                upgrade_storage(self.source, self.destination, lease=lease)
        self.assertFalse(self.destination.exists())

    def test_v4_open_budget_copy_preserves_facts_and_rejects_unproven_recovery(self):
        command = ExecutionCommandV2("parent", "parent", "registry", "migration", None,
                                     "work", 1, RetryPolicy(), 30, {})
        with SQLiteKernel(self.source) as kernel:
            kernel.submit(command)
            lease = kernel.claim_and_start("original-owner")
            envelope = kernel.prepare_execution_budget(lease).enter_handler(
                30, origin_id="execution:parent")
            kernel.confirm_handler_entry(lease, envelope)
            original = kernel.get("parent").to_dict()
        # Retain exact v4 data and layout, lacking the new sampling guard.
        with closing(sqlite3.connect(self.source)) as connection:
            connection.execute('DROP TRIGGER kernel_events_no_replace')
            connection.execute('DROP TRIGGER kernel_completion_intents_no_replace')
            connection.execute('DROP TABLE kernel_copied_legacy_witness')
            connection.execute('DROP TABLE kernel_completion_return_witness')
            connection.execute("DROP TABLE kernel_completion_delivery_authority")
            connection.execute("DROP TABLE kernel_completion_admissions")
            connection.execute("DROP TABLE kernel_completion_intents")
            connection.execute("DROP TABLE kernel_completion_authority")
            connection.execute("DROP TABLE kernel_lifecycle_outbox")
            connection.execute("DROP TABLE kernel_lifecycle_producers")
            connection.execute("DROP TABLE kernel_lifecycle_retired")
            connection.execute("DROP TABLE kernel_lifecycle_metadata")
            connection.execute("DROP TABLE kernel_control_takeovers")
            connection.execute("DROP TABLE kernel_projection_requirements")
            connection.execute("DROP TABLE kernel_projection_declarations")
            connection.execute("DROP TABLE kernel_projection_receipts")
            connection.execute("DROP TABLE kernel_supervisor_obligations")
            connection.execute("DROP TABLE kernel_control_pause_pages")
            connection.execute("DROP TABLE kernel_run_authorities")
            connection.execute("DROP TABLE kernel_revision_installs")
            connection.execute("DROP TABLE kernel_legacy_imports")
            connection.execute("DROP TABLE kernel_legacy_import_pages")
            connection.execute("DROP TABLE kernel_legacy_pending_commands")
            connection.execute("DROP TABLE kernel_revision_content_pages")
            connection.execute("DROP TABLE kernel_resume_receipts")
            connection.execute("DROP TABLE kernel_activation_receipts")
            connection.execute("DROP TABLE kernel_initial_admission_bindings")
            connection.execute("DROP TABLE kernel_budget_dependencies")
            connection.execute("DROP TABLE kernel_budget_policies")
            for idx_name in sorted(KERNEL_V20_INDEXES):
                connection.execute(f"DROP INDEX IF EXISTS {idx_name}")
            connection.execute("DROP INDEX kernel_effects_execution_state")
            connection.execute("DROP INDEX kernel_pause_membership_order")
            connection.execute("DROP TABLE kernel_control_pause_receipts")
            connection.execute("DROP TABLE kernel_store_identity")
            connection.execute("DROP TABLE kernel_budget_samples")
            connection.execute("DROP TABLE kernel_budget_sample_receipts")
            connection.execute("DROP TABLE kernel_managed_executions")
            connection.execute(_schema_statement_for("kernel_managed_executions", KERNEL_SCHEMA_V4))
            connection.execute(_schema_statement_for("kernel_managed_executions_run", KERNEL_SCHEMA_V4))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V4))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',4)")
            connection.commit()
            limits = connection.execute("SELECT * FROM kernel_execution_limits").fetchall()
        before = self._historical_rows(self.source)
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as maintenance:
            upgrade_storage(self.source, self.destination, lease=maintenance)
        self.assertEqual(before, self._historical_rows(self.source))
        with closing(sqlite3.connect(self.destination)) as connection:
            self.assertEqual(limits, connection.execute("SELECT * FROM kernel_execution_limits").fetchall())
        with SQLiteKernel(self.destination) as kernel:
            self.assertEqual(original, kernel.get("parent").to_dict())
            retained = kernel.get_execution_limits("parent")
            self.assertEqual("unknown", retained["clock_status"])
            self.assertEqual("budget_clock_sample_unresolved:legacy_unprotected",
                             retained["clock_unknown_reason"])
            with self.assertRaises(BudgetClockUnknownError):
                kernel.admission_budget(lease)
            # Uncertain sampling never prevents factual inspection or cancel.
            self.assertEqual("cancelled", kernel.cancel("parent", expected_revision=lease.revision).state)

    def test_v4_invalid_event_clock_does_not_publish_copy(self):
        self._seed(KERNEL_SCHEMA_V4)
        with closing(sqlite3.connect(self.source)) as connection:
            connection.execute("UPDATE kernel_clock SET event_sequence=2")
            connection.commit()
        before = self._historical_rows(self.source)
        with maintenance_lease(self.source, "tests", "kernel-upgrade") as maintenance:
            with self.assertRaises(StorageMigrationError):
                upgrade_storage(self.source, self.destination, lease=maintenance)
        self.assertFalse(self.destination.exists())
        self.assertEqual(before, self._historical_rows(self.source))


class StorageMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / "legacy.db"
        self.destination = self.root / "upgraded.db"

    @staticmethod
    def _stored_rows(path: Path) -> dict:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
            schema = connection.execute("SELECT name,type,sql FROM sqlite_master ORDER BY name").fetchall()
            records = {}
            for name, kind, _ in schema:
                if kind == "table":
                    quoted = '"' + name.replace('"', '""') + '"'
                    records[name] = sorted(connection.execute("SELECT * FROM " + quoted).fetchall(), key=repr)
            return {"schema": schema, "records": records}

    def _create_legacy(self) -> dict:
        blob = "stable-large-value:" + "x" * (70 * 1024)
        revision_zero = {
            "state": "running",
            "generation": 0,
            "input": {"blob": blob, "request": "initial"},
            "definition": {"kind": "fixture"},
            "application_state": {"blob": blob, "counter": 0},
        }
        current = {**revision_zero, "application_state": {"blob": blob, "counter": 1}}
        with closing(sqlite3.connect(self.source)) as connection:
            execute_schema(connection, LEGACY_SCHEMA)
            results = ResultsMixin()
            results.max_result_deliveries = 5
            results._init_results(connection)
            NotificationsMixin._init_notifications(connection)
            connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',2)")
            connection.execute("INSERT INTO sdk_runs VALUES('run',1,'running')")
            connection.executemany(
                "INSERT INTO sdk_run_revisions VALUES('run',?)", [(0,), (1,)]
            )
            for key, value in current.items():
                connection.execute(
                    "INSERT INTO sdk_run_items VALUES('run','root',?,?)",
                    (key, canonical(value)),
                )
            for key, value in revision_zero.items():
                connection.execute(
                    "INSERT INTO sdk_run_history VALUES('run','root',?,0,?)",
                    (key, canonical(value)),
                )
            connection.execute(
                "INSERT INTO sdk_run_history VALUES('run','root','application_state',1,?)",
                (canonical(current["application_state"]),),
            )
            connection.execute(
                "INSERT INTO sdk_commands VALUES('run','create','request-digest',?)",
                (canonical({"run_id": "run", "revision": 0}),),
            )
            for sequence in range(1, 4):
                connection.execute(
                    "INSERT INTO sdk_events(run_id,revision,kind,payload) VALUES('run',?,?,?)",
                    (min(sequence - 1, 1), "fixture.event", canonical({"sequence": sequence})),
                )
            connection.execute(
                "INSERT INTO sdk_recoveries("
                "recovery_id,run_id,command_id,request_digest,source_generation,target_generation,"
                "status,actor,authorization_source,reason,target_deployment,decision,application_state,"
                "owner_id,owner_fence,lease_until,waiters,manifest,error,created_at,updated_at,"
                "committed_at,activated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "recovery", "run", "recover", "digest", 0, 1, "prepared", "actor",
                    "authority", "test", "deployment", canonical({"approved": True}),
                    canonical({"blob": blob, "counter": 0}), "owner", 1, 1000.0, 0,
                    canonical({"entries": [1, 2]}), None, 1.0, 2.0, None, None,
                ),
            )
            connection.commit()
        return {"revision_zero": revision_zero, "current": current, "blob": blob}

    def test_copy_upgrade_reopens_with_equal_history_events_and_receipt(self):
        expected = self._create_legacy()
        before_rows = self._stored_rows(self.source)
        with maintenance_lease(self.source, "test", "upgrade", lease_seconds=30) as lease:
            report = upgrade_storage(self.source, self.destination, lease=lease)

        self.assertEqual(self._stored_rows(self.source), before_rows)
        self.assertEqual((report["source_version"], report["target_version"]), (2, 7))
        self.assertTrue(report["source_unchanged"])
        self.assertFalse(report["automatic_cutover"])
        self.assertFalse(report["resumable"])
        self.assertIn("134 GB", report["limitation"])
        self.assertGreater(report["converted_values"], 0)

        sdk = Orchestrator(self.destination, object())
        self.assertEqual(sdk.get_run("run")["application_state"], expected["current"]["application_state"])
        self.assertEqual(sdk.get_run_at("run", 0)["input"], expected["revision_zero"]["input"])
        self.assertEqual(
            sdk.get_command_receipt("run", "create")["application_state"],
            expected["revision_zero"]["application_state"],
        )
        self.assertEqual(
            [event["payload"] for event in sdk.read_events("run")],
            [{"generation": 0, "sequence": 1},
             {"generation": 0, "sequence": 2},
             {"generation": 0, "sequence": 3}],
        )

        with closing(sqlite3.connect(self.destination)) as connection:
            encoded = connection.execute(
                "SELECT application_state FROM sdk_recoveries WHERE recovery_id='recovery'"
            ).fetchone()[0]
            self.assertTrue(encoded.startswith(CONTENT_PREFIX))
            self.assertEqual(decode_value(connection, encoded)["blob"], expected["blob"])
            self.assertEqual(
                connection.execute("SELECT count(*) FROM sdk_retention_times").fetchone()[0], 0
            )
            self.assertEqual(
                connection.execute(
                    "SELECT high_water FROM sdk_event_watermarks WHERE run_id='run'"
                ).fetchone()[0],
                3,
            )

    def test_schema_v3_copy_upgrade_preserves_run_and_requires_explicit_cutover(self):
        with closing(sqlite3.connect(self.source)) as connection:
            execute_schema(connection, SCHEMA_V3)
            results = ResultsMixin()
            results.max_result_deliveries = 5
            results._init_results(connection)
            NotificationsMixin._init_notifications(connection)
            connection.execute("INSERT INTO sdk_storage_clock VALUES(1,0)")
            initialize_storage_tracking(connection)
            connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',3)")
            connection.execute("INSERT INTO sdk_storage_identity VALUES(1,'old-store','old-incarnation',1)")
            connection.execute("INSERT INTO sdk_runs VALUES('run',2,'running')")
            connection.execute("INSERT INTO sdk_run_items VALUES('run','root','generation','0')")
            connection.commit()
        before_rows = self._stored_rows(self.source)

        with maintenance_lease(self.source, "test", "upgrade", lease_seconds=30) as lease:
            report = upgrade_storage(self.source, self.destination, lease=lease)

        self.assertEqual((report["source_version"], report["target_version"]), (3, 7))
        self.assertEqual(self._stored_rows(self.source), before_rows)
        with self.assertRaisesRegex(ValueError, "unsupported orchestration schema"):
            Orchestrator(self.source, object())
        sdk = Orchestrator(self.destination, object())
        self.assertEqual(sdk.get_run_summary("run")["revision"], 2)
        with closing(sqlite3.connect(self.destination)) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM sdk_managed_runs").fetchone()[0], 0)

    def test_combined_v3_orchestrator_v2_kernel_copy_preserves_execution(self):
        command = ExecutionCommandV2(
            execution_id="legacy-execution", idempotency_key="legacy-key",
            registry_revision="handler-v1:legacy", correlation_id="run",
            causation_id=None, handler_id="legacy", handler_contract_version=1,
            retry_policy=RetryPolicy(), timeout_seconds=1, payload={"value": "preserved"},
        )
        with closing(sqlite3.connect(self.source)) as connection:
            execute_schema(connection, SCHEMA_V3)
            results = ResultsMixin()
            results.max_result_deliveries = 5
            results._init_results(connection)
            NotificationsMixin._init_notifications(connection)
            connection.execute("INSERT INTO sdk_storage_clock VALUES(1,0)")
            initialize_storage_tracking(connection)
            connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',3)")
            connection.execute("INSERT INTO sdk_storage_identity VALUES(1,'old-store','old-incarnation',1)")
            connection.execute("INSERT INTO sdk_runs VALUES('run',0,'running')")
            connection.commit()
            connection.executescript(KERNEL_SCHEMA_V2)
            connection.execute(
                "INSERT INTO kernel_executions "
                "(execution_id,idempotency_key,registry_revision,command_json,state,"
                "attempt,redelivery_count,next_attempt_at,lease_id,lease_owner,fence,"
                "lease_expires_at,started_at,result_json,recovery_effect_id,"
                "recovery_target_state,recovery_reason,revision,created_at,updated_at) "
                "VALUES(?,?,?,?, 'queued',0,0,1,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,1,1,1)",
                (command.execution_id, command.idempotency_key,
                 command.registry_revision, canonical(command.to_dict())),
            )
            connection.commit()
        before_rows = self._stored_rows(self.source)

        with maintenance_lease(self.source, "test", "upgrade", lease_seconds=30) as lease:
            report = upgrade_storage(self.source, self.destination, lease=lease)

        self.assertEqual((report["source_version"], report["target_version"]), (3, 7))
        self.assertEqual(self._stored_rows(self.source), before_rows)
        with self.assertRaises(StorageIsolationError):
            SQLiteKernel(self.source)
        with SQLiteKernel(self.destination) as kernel:
            self.assertEqual(kernel.get("legacy-execution").command.to_dict(), command.to_dict())
            self.assertEqual(kernel.get("legacy-execution").state, "queued")
        self.assertEqual(Orchestrator(self.destination, object()).get_run_summary("run")["revision"], 0)

    def test_failure_and_destination_collision_never_publish_partial_output(self):
        self._create_legacy()
        failed = self.root / "failed.db"

        def failpoint(stage):
            if stage == "after_backup":
                raise RuntimeError("injected failure")

        with maintenance_lease(self.source, "test", "upgrade", lease_seconds=30) as lease:
            with self.assertRaisesRegex(RuntimeError, "injected"):
                upgrade_storage(self.source, failed, lease=lease, failpoint=failpoint)
            self.assertFalse(failed.exists())

            self.destination.write_text("preserve")
            with self.assertRaises(FileExistsError):
                upgrade_storage(self.source, self.destination, lease=lease)
            self.assertEqual(self.destination.read_text(), "preserve")

    def test_stale_or_wrong_lease_is_rejected_before_destination_creation(self):
        self._create_legacy()
        class ClaimedLease:
            def check(self, path):
                pass
        with self.assertRaises(TypeError):
            upgrade_storage(self.source, self.destination, lease=ClaimedLease())
        self.assertFalse(self.destination.exists())
        with maintenance_lease(self.source, "test", "upgrade") as stale:
            pass
        with self.assertRaises(InvalidLeaseError):
            upgrade_storage(self.source, self.destination, lease=stale)
        self.assertFalse(self.destination.exists())

        other = self.root / "other.db"
        other.write_bytes(b"not used")
        with maintenance_lease(other, "test", "other") as wrong:
            with self.assertRaises(InvalidLeaseError):
                upgrade_storage(self.source, self.destination, lease=wrong)
        self.assertFalse(self.destination.exists())

    def test_live_participant_blocks_the_required_maintenance_lease(self):
        self._create_legacy()
        with storage_participant(self.source):
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(self.source, "test", "upgrade"):
                    pass
        self.assertFalse(self.destination.exists())

    def test_copy_compaction_preserves_deleted_tail_sequence_high_water(self):
        self._create_legacy()
        with maintenance_lease(self.source, "test", "upgrade", lease_seconds=30) as lease:
            upgrade_storage(self.source, self.destination, lease=lease)

        with closing(sqlite3.connect(self.destination)) as connection:
            original_high = connection.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='sdk_events'"
            ).fetchone()[0]
            connection.execute("DELETE FROM sdk_events WHERE sequence=?", (original_high,))
            connection.commit()

        compacted = self.root / "compacted.db"
        before_rows = self._stored_rows(self.destination)
        with maintenance_lease(self.destination, "test", "compact", lease_seconds=30) as lease:
            report = compact_database(self.destination, compacted, lease)
        self.assertEqual(self._stored_rows(self.destination), before_rows)
        self.assertEqual(report["operation"], "compact")
        self.assertFalse(report["automatic_activation"])

        with closing(sqlite3.connect(compacted)) as connection:
            preserved = connection.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='sdk_events'"
            ).fetchone()[0]
            self.assertEqual(preserved, original_high)
            connection.execute(
                "INSERT INTO sdk_events(run_id,revision,kind,payload) VALUES('run',1,'next',?)",
                (canonical({"next": True}),),
            )
            self.assertGreater(connection.execute("SELECT last_insert_rowid()").fetchone()[0], original_high)


if __name__ == "__main__":
    unittest.main()
