import errno
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, RetryPolicy, SQLiteKernel, settlement


class PosixSupervisorCleanupReceiptTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.journal = settlement.SettlementJournal(
            root / "settlement.db", source_id="source", kernel_path=root / "kernel.db")
        self.identity = {"execution_id": "execution", "attempt": 1, "fence": 1}
        self.supervisor = {
            "boot_id": "01234567-0123-0123-0123-0123456789ab",
            "pid_namespace": 123,
            "pid": 100,
            "launch_id": "abcdef01-0123-0123-0123-0123456789ab",
        }
        self.gone = {"state": "confirmed", "source": "posix_containment_and_supervisor_gone"}
        self.journal.note(self.identity, "supervisor_spawn_intent", {
            "source": "runtime_pre_spawn", "cleanup": "unknown"})

    def test_exact_pair_survives_reopen_and_requires_fresh_pidfd_absence(self):
        first = self.journal._record_posix_worker_tree_cleanup(
            self.identity, supervisor_identity=self.supervisor)
        self.assertEqual(first["evidence"], {
            "state": "confirmed", "source": "posix_supervisor_containment"})
        self.assertEqual(first, self.journal._record_posix_worker_tree_cleanup(
            self.identity, supervisor_identity=self.supervisor))
        with self.assertRaises(settlement.SettlementConflictError):
            self.journal._record_posix_worker_tree_cleanup(
                self.identity, supervisor_identity={**self.supervisor, "pid": 99})

        reader = settlement.SettlementJournal.open_readonly(
            self.journal.path, source_id=self.journal.source_id, kernel_path=self.journal.kernel_path)
        before = reader.inspect_notes(self.identity["execution_id"])["notes"]
        with patch.object(settlement, "_linux_supervisor_identity",
                          return_value={**self.supervisor, "pid": 101}), \
                patch.object(settlement.os, "pidfd_open", create=True,
                             side_effect=ProcessLookupError(errno.ESRCH, "missing")) as pidfd:
            self.assertIsNone(reader._inspect_process_cleanup(self.identity))
            self.assertIsNone(reader._inspect_process_cleanup(
                {**self.identity, "fence": 2}, include_posix_gone=True))
            pidfd.assert_not_called()
            proof = reader._inspect_process_cleanup(self.identity, include_posix_gone=True)
            self.assertEqual(proof["identity"], self.identity)
            self.assertEqual(proof["note_id"], first["note_id"])
            self.assertEqual(proof["evidence"], self.gone)
            pidfd.assert_called_once_with(self.supervisor["pid"])
        self.assertEqual(before, reader.inspect_notes(self.identity["execution_id"])["notes"])

    def test_existing_pid_and_unavailable_lookup_remain_unknown(self):
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        with patch.object(settlement, "_linux_supervisor_identity", return_value=self.supervisor), \
                patch.object(settlement.os, "pidfd_open", create=True) as pidfd:
            for error in (PermissionError(errno.EPERM, "denied"), OSError(errno.ENOSYS, "unsupported")):
                with self.subTest(error=error):
                    pidfd.side_effect = error
                    self.assertIsNone(self.journal._inspect_process_cleanup(
                        self.identity, include_posix_gone=True))
            pidfd.side_effect = None
            pidfd.return_value = 75
            real_close = settlement.os.close
            with patch.object(settlement.os, "close") as close:
                # A descriptor can represent any still-allocated PID, including a zombie.
                close.side_effect = lambda fd: None if fd == 75 else real_close(fd)
                self.assertIsNone(self.journal._inspect_process_cleanup(
                    self.identity, include_posix_gone=True))
                close.assert_any_call(75)

    def test_boot_and_namespace_must_match_before_pid_is_used(self):
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        for changed in (None, {**self.supervisor, "pid_namespace": 333},
                        {**self.supervisor, "boot_id": "99999999-0123-0123-0123-0123456789ab"}):
            with self.subTest(changed=changed), \
                    patch.object(settlement, "_linux_supervisor_identity", return_value=changed), \
                    patch.object(settlement.os, "pidfd_open", create=True,
                                 side_effect=ProcessLookupError(errno.ESRCH, "missing")) as pidfd:
                self.assertIsNone(self.journal._inspect_process_cleanup(
                    self.identity, include_posix_gone=True))
                pidfd.assert_not_called()

    def test_legacy_and_generic_diagnostic_notes_cannot_prove_supervisor_gone(self):
        self.journal.record_worker_tree_cleanup(self.identity)
        with self.assertRaises(settlement.SettlementConflictError):
            self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        with self.assertRaisesRegex(ValueError, "requires the containment producer"):
            self.journal.note(self.identity, "posix_supervisor_identity", self.supervisor)
        self.journal.note(self.identity, "process_cleanup", self.gone)
        with patch.object(settlement, "_linux_supervisor_identity", return_value=self.supervisor), \
                patch.object(settlement.os, "pidfd_open", create=True,
                             side_effect=ProcessLookupError(errno.ESRCH, "missing")) as pidfd:
            self.assertIsNone(self.journal._inspect_process_cleanup(
                self.identity, include_posix_gone=True))
            pidfd.assert_not_called()

    def test_direct_parent_reap_is_preferred(self):
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        direct = self.journal.note(self.identity, "process_cleanup", {
            "state": "confirmed", "source": "runtime_supervisor_reaped"})
        with patch.object(settlement.os, "pidfd_open", create=True) as pidfd:
            self.assertEqual(direct, self.journal._inspect_process_cleanup(
                self.identity, include_posix_gone=True))
            pidfd.assert_not_called()

    def test_containment_only_reader_requires_original_launch(self):
        launch_id = self.supervisor["launch_id"]
        self.assertFalse(self.journal._has_posix_containment(self.identity, launch_id=launch_id))
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        with patch.object(settlement.os, "pidfd_open", create=True) as pidfd:
            self.assertTrue(self.journal._has_posix_containment(self.identity, launch_id=launch_id))
            self.assertFalse(self.journal._has_posix_containment(
                self.identity, launch_id="99999999-0123-0123-0123-0123456789ab"))
            self.assertFalse(self.journal._has_posix_containment(
                {**self.identity, "attempt": 2}, launch_id=launch_id))
            pidfd.assert_not_called()

    def test_containment_handoff_requires_exact_kernel_lifecycle_receipt(self):
        launch_id = self.supervisor["launch_id"]
        phase = settlement._POSIX_WORKER_CONTAINMENT_HANDOFF_PHASE
        payload = {"state": "confirmed", "source": "posix_supervisor_containment", "launch_id": launch_id}
        reader = settlement.SettlementJournal.open_readonly(
            self.journal.path, source_id=self.journal.source_id, kernel_path=self.journal.kernel_path)
        kernel_path = Path(self.journal.kernel_path)
        with SQLiteKernel(kernel_path) as kernel:
            execution = self.identity["execution_id"]
            kernel.submit(ExecutionCommandV2(execution_id=execution, idempotency_key="request",
                registry_revision="fixture", correlation_id="run", causation_id=None, handler_id="echo",
                handler_contract_version=1, retry_policy=RetryPolicy(max_attempts=1), timeout_seconds=10,
                payload={}))
            lease = kernel.claim_and_start("fixture", execution_id=execution)
            self.assertEqual((lease.attempt, lease.fence), (self.identity["attempt"], self.identity["fence"]))
            self.journal.note(self.identity, phase, payload)
            self.assertFalse(reader._has_posix_containment(self.identity, launch_id=launch_id))

            token = kernel.lifecycle_reserve(execution, lease.attempt, lease.fence, "producer", slots=1)
            wrong_payload = {**payload, "source": "generic_cleanup"}
            sequence = kernel.lifecycle_append(token, "wrong-source", phase, wrong_payload)
            self.journal.lifecycle_note(lease, phase, wrong_payload, store_id=kernel.kernel_store_identity(),
                                        outbox_sequence=sequence)
            self.assertFalse(reader._has_posix_containment(self.identity, launch_id=launch_id))
            self.assertTrue(kernel.lifecycle_ack(sequence, "wrong-source"))

            sequence = kernel.lifecycle_append(token, "event", phase, payload)
            self.assertFalse(reader._has_posix_containment(self.identity, launch_id=launch_id))
            self.journal.lifecycle_note(lease, phase, payload, store_id=kernel.kernel_store_identity(),
                                        outbox_sequence=sequence)
            self.assertTrue(kernel.lifecycle_ack(sequence, "event"))
            self.assertEqual(kernel.lifecycle_prune_delivered(sequence)["pruned"], 2)
            self.assertTrue(reader._has_posix_containment(self.identity, launch_id=launch_id))
            self.assertFalse(reader._has_posix_containment({**self.identity, "fence": 2}, launch_id=launch_id))
            self.assertIsNone(reader._inspect_process_cleanup(self.identity, include_posix_gone=True))

        original = kernel_path.with_suffix(".original")
        kernel_path.rename(original)
        with SQLiteKernel(kernel_path):
            self.assertFalse(reader._has_posix_containment(self.identity, launch_id=launch_id))
        original.replace(kernel_path)
        self.assertTrue(reader._has_posix_containment(self.identity, launch_id=launch_id))

        other_launch_id = "99999999-0123-0123-0123-0123456789ab"
        self.journal._record_posix_worker_tree_cleanup(
            self.identity, supervisor_identity={**self.supervisor, "launch_id": other_launch_id})
        self.assertFalse(reader._has_posix_containment(self.identity, launch_id=launch_id))
        self.assertTrue(reader._has_posix_containment(self.identity, launch_id=other_launch_id))

    def test_malformed_identity_never_triggers_pidfd_lookup(self):
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        with self.journal._connection(.1, write=True) as connection:
            connection.execute("UPDATE settlement_notes SET evidence_json='{' "
                               "WHERE phase='posix_supervisor_identity'")
        with patch.object(settlement.os, "pidfd_open", create=True) as pidfd:
            self.assertIsNone(self.journal._inspect_process_cleanup(
                self.identity, include_posix_gone=True))
            self.assertFalse(self.journal._has_posix_containment(
                self.identity, launch_id=self.supervisor["launch_id"]))
            pidfd.assert_not_called()

    def test_missing_pidfd_capability_does_not_affect_plain_containment(self):
        self.journal._record_posix_worker_tree_cleanup(self.identity, supervisor_identity=self.supervisor)
        with patch.object(settlement.os, "pidfd_open", None, create=True):
            self.assertIsNone(self.journal._inspect_process_cleanup(
                self.identity, include_posix_gone=True))
            self.assertTrue(self.journal._has_posix_containment(
                self.identity, launch_id=self.supervisor["launch_id"]))
        with patch.object(settlement.sys, "platform", "win32"):
            self.assertIsNone(settlement._linux_supervisor_identity())
