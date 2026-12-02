"""Explicit pre-entry journal foundation; it does not authorize execution."""
import contextlib
from dataclasses import replace
from pathlib import Path
import sqlite3
import tempfile
import unittest
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
import threading
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import settlement as settlement_module
from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease
from dispatcher_sdk.execution_kernel.settlement import (
    SettlementBindingError, SettlementConflictError, SettlementJournal,
    _close_intent_connection, _UNKNOWN_INTENT_STORAGE_OWNERS,
)
from tests.test_settlement_journal import lease, result


class PreentryIntentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.kernel = self.root / 'kernel'
        self.kernel.touch()
        self.source = self.root / 'source'
        self.destination = self.root / 'destination'
        self.legacy = SettlementJournal(self.source, source_id='source', kernel_path=self.kernel)
        self.binding = dict(source_id='source', kernel_path=self.kernel,
                            kernel_store_id='kernel-id', journal_incarnation_id='incarnation')

    def upgrade(self):
        descriptor = SettlementJournal.upgrade_v4_intent_copy(self.source, self.destination, **self.binding,
            operation_id='upgrade', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.assertEqual(descriptor['path'], str(self.destination.resolve()))
        return self.open()

    def open(self, **changes):
        return SettlementJournal.open_intents(self.destination, **{**self.binding, **changes}, timeout_seconds=5)

    def test_upgrade_preserves_old_records_and_ordinary_operations(self):
        old = self.legacy.record(lease(), result('original'))
        journal = self.upgrade()
        self.assertEqual(journal.inspect('execution')[0], old)
        self.assertEqual(self.legacy.inspect('execution')[0], old)
        self.assertIsNone(journal.inspect_preentry_intent('legacy'))
        recorded = journal.settle(old, 'recorded', {'confirmed': True})
        self.assertEqual(recorded['state'], 'recorded')
        self.assertEqual(self.legacy.inspect('execution')[0]['state'], 'pending')
        self.assertEqual(journal.note(lease(), 'test', {'fact': True})['phase'], 'test')
        with self.assertRaises(FileExistsError): self.upgrade()
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.open_existing(self.destination, source_id='source', kernel_path=self.kernel)

    def test_exact_replay_reopen_and_conflicts(self):
        journal = self.upgrade()
        first = journal.record_preentry_intent('intent', lease())
        self.assertEqual(journal.record_preentry_intent('intent', lease()), first)
        reopened = self.open()
        self.assertEqual(reopened.inspect_preentry_intent('intent'), first)
        self.assertEqual(first['lease'], lease().to_dict())
        for changed in (replace(lease(), owner='different'), replace(lease(), lease_id='different')):
            with self.assertRaises(SettlementConflictError):
                reopened.record_preentry_intent('intent', changed)
        with self.assertRaises(SettlementConflictError):
            reopened.record_preentry_intent('other', lease())
        with self.assertRaises(SettlementConflictError):
            reopened.record_preentry_intent('intent', replace(lease(), fence=2))
        for key, value in (('kernel_store_id', 'other'), ('journal_incarnation_id', 'other'), ('source_id', 'other')):
            with self.assertRaises(SettlementBindingError): self.open(**{key: value})

    def test_ambiguous_commit_is_resolved_by_exact_inspection(self):
        journal = self.upgrade()
        original = journal._connection
        interrupted = [False]
        @contextmanager
        def uncertain(*args, **kwargs):
            with original(*args, **kwargs) as conn:
                yield conn
            if kwargs.get('write') and not interrupted[0]:
                interrupted[0] = True
                raise TimeoutError('ack lost after real commit')
        with patch.object(journal, '_connection', side_effect=uncertain):
            with self.assertRaises(TimeoutError): journal.record_preentry_intent('intent', lease())
        receipt = self.open().inspect_preentry_intent('intent')
        self.assertEqual(receipt['lease'], lease().to_dict())
        self.assertEqual(journal.record_preentry_intent('intent', lease()), receipt)

    def test_missing_replaced_and_old_journal_are_rejected(self):
        with self.assertRaises(sqlite3.OperationalError): self.open()
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.open_intents(self.source, **self.binding)
        self.upgrade()
        moved = self.root / 'moved'
        self.destination.rename(moved)
        with self.assertRaises(sqlite3.OperationalError): self.open()
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.open_intents(moved, **self.binding)
        self.destination.write_bytes(self.source.read_bytes())
        with self.assertRaises(SettlementBindingError): self.open()

    def test_concurrent_idempotent_replay(self):
        journal = self.upgrade()
        def record(_):
            return journal.record_preentry_intent('same', lease(), timeout_seconds=2)
        with ThreadPoolExecutor(max_workers=4) as executor:
            receipts = list(executor.map(record, range(8)))
        self.assertTrue(all(receipt == receipts[0] for receipt in receipts))

    def test_v6_lifecycle_receipts_with_real_kernel(self):
        from dispatcher_sdk.execution_kernel import SQLiteKernel
        from tests.test_execution_kernel_v2_sqlite import make_command
        with SQLiteKernel(self.kernel) as kernel:
            kernel.submit(make_command('job'))
            store = kernel.kernel_store_identity()
            journal = self.upgrade()
            identity = {'execution_id': 'job', 'attempt': 0, 'fence': 0}
            kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=1)
            seq = kernel.lifecycle_append('producer', 'event', 'phase', {'value': 1})
            saved = journal.lifecycle_note(identity, 'phase', {'value': 1}, store_id=store, outbox_sequence=seq)
            self.assertEqual(saved['phase'], 'phase')
            self.assertTrue(journal.lifecycle_receipt_committed(identity, 'phase', {'value': 1},
                store_id=store, outbox_sequence=seq))

    def test_corrupt_oversize_binding_fails_closed(self):
        self.upgrade()
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute("UPDATE settlement_intent_binding SET kernel_store_id=?", ('x' * 5000,))
        with self.assertRaises(SettlementBindingError): self.open()

    def test_maintenance_blocks_active_and_open_waits_for_handoff(self):
        journal = self.upgrade()
        entered, release = threading.Event(), threading.Event()
        errors = []
        def reader():
            try:
                with journal._connection(2):
                    entered.set()
                    if not release.wait(5):
                        raise TimeoutError('test reader gate')
            except BaseException as error:
                errors.append(error)
        worker = threading.Thread(target=reader)
        worker.start()
        try:
            self.assertTrue(entered.wait(2))
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(self.destination, 'test', 'blocked'):
                    self.fail('active connection lost participation')
        finally:
            release.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        with maintenance_lease(self.destination, 'test', 'handoff'):
            with self.assertRaises(MaintenanceBusyError):
                SettlementJournal.open_intents(self.destination, **self.binding, timeout_seconds=.05)
        self.assertIsNone(self.open().inspect_preentry_intent('absent'))

    def test_upgrade_returns_descriptor_before_host_handoff(self):
        with maintenance_lease(self.source, 'test', 'upgrade'):
            descriptor = SettlementJournal.upgrade_v4_intent_copy(self.source, self.destination,
                **self.binding, operation_id='upgrade', credential=None, verify_host=lambda *_: True,
                timeout_seconds=5)
            self.assertEqual(descriptor['path'], str(self.destination.resolve()))
            with maintenance_lease(self.destination, 'test', 'handoff'):
                with self.assertRaises(MaintenanceBusyError):
                    SettlementJournal.open_intents(self.destination, **self.binding, timeout_seconds=.05)
        self.assertIsNone(self.open().inspect_preentry_intent('absent'))

    def test_legacy_openers_respect_v6_maintenance(self):
        self.upgrade()
        binding = {'source_id': 'source', 'kernel_path': self.kernel, 'timeout_seconds': .05}
        with maintenance_lease(self.destination, 'test', 'exclusive'):
            for opener in (SettlementJournal, SettlementJournal.open_readonly,
                           SettlementJournal.open_existing, SettlementJournal.open_split):
                with self.subTest(opener=opener):
                    with self.assertRaises(MaintenanceBusyError):
                        opener(self.destination, **binding)

    def test_oversized_schema_name_is_not_decoded(self):
        journal = self.upgrade()
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('CREATE TABLE "' + 'x' * 100_000 + '" (value INTEGER)')
        open_connection = settlement_module._open_intent_connection
        def checked_open(*args, **kwargs):
            connection = open_connection(*args, **kwargs)
            def decode(value):
                if len(value) > 32768:
                    raise AssertionError('oversized schema reached Python decoding')
                return value.decode('utf-8')
            connection.text_factory = decode
            return connection
        with patch.object(settlement_module, '_open_intent_connection', side_effect=checked_open):
            with self.assertRaises(SettlementBindingError):
                journal.inspect_preentry_intent('absent', timeout_seconds=1)

    def test_oversized_column_name_is_not_decoded(self):
        journal = self.upgrade()
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('ALTER TABLE settlement_records ADD COLUMN "' + 'x' * 100_000 + '" TEXT')
        open_connection = settlement_module._open_intent_connection
        def checked_open(*args, **kwargs):
            connection = open_connection(*args, **kwargs)
            def decode(value):
                if len(value) > 32768:
                    raise AssertionError('oversized column reached Python decoding')
                return value.decode('utf-8')
            connection.text_factory = decode
            return connection
        with patch.object(settlement_module, '_open_intent_connection', side_effect=checked_open):
            with self.assertRaises(SettlementBindingError):
                journal.inspect_preentry_intent('absent', timeout_seconds=1)

    def test_oversized_numeric_scalars_never_materialized(self):
        journal = self.upgrade()
        journal.record_preentry_intent('intent', lease())
        for column in ('attempt', 'fence', 'created_at'):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('PRAGMA ignore_check_constraints=ON')
                    db.execute('UPDATE settlement_preentry_intents SET ' + column + '=? WHERE intent_id=?',
                               (sqlite3.Binary(b'x' * 1_000_000), 'intent'))
                value = journal.inspect_preentry_intent('intent', max_bytes=4096)
                self.assertTrue(value['oversized'])
                self.assertGreater(value['required_bytes'], 1_000_000)
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('UPDATE settlement_preentry_intents SET ' + column + '=? WHERE intent_id=?',
                               (1 if column != 'created_at' else 1.0, 'intent'))

    def test_oversized_metadata_is_rejected_before_text_decoding(self):
        journal = self.upgrade()
        open_connection = settlement_module._open_intent_connection

        def checked_open(*args, **kwargs):
            connection = open_connection(*args, **kwargs)
            def decode(value):
                if len(value) > 4096:
                    raise AssertionError('oversized metadata reached Python decoding')
                return value.decode('utf-8')
            connection.text_factory = decode
            return connection

        for field, original in (('source_id', 'source'), ('kernel_path', str(self.kernel))):
            with self.subTest(field=field):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('UPDATE settlement_meta SET ' + field + '=?', ('x' * 1_000_000,))
                try:
                    with patch.object(settlement_module, '_open_intent_connection', side_effect=checked_open):
                        with self.assertRaises(SettlementBindingError):
                            journal.inspect_preentry_intent('absent', timeout_seconds=1)
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute('UPDATE settlement_meta SET ' + field + '=?', (original,))

    def test_close_error_does_not_mask_original_interrupt(self):
        journal = self.upgrade()
        interrupt = KeyboardInterrupt('original interrupt')
        cleanup = RuntimeError('close result unknown')
        original_close = settlement_module._close_intent_connection

        def close_then_raise(connection):
            original_close(connection)
            raise cleanup

        with patch.object(journal, '_read_preentry_intent', side_effect=interrupt), \
                patch.object(settlement_module, '_close_intent_connection', side_effect=close_then_raise):
            with self.assertRaises(KeyboardInterrupt) as caught:
                journal.inspect_preentry_intent('absent', timeout_seconds=1)
        self.assertIs(caught.exception, interrupt)
        self.assertIs(caught.exception.__cause__, cleanup)

    def test_unknown_close_retains_exact_owner_without_retry(self):
        class FakeOwner:
            _intent_owner_path = 'fake-path'
            calls = 0
            def close(self):
                self.calls += 1
                raise KeyboardInterrupt('unknown close')
        owner = FakeOwner()
        try:
            with self.assertRaises(KeyboardInterrupt):
                _close_intent_connection(owner)
            self.assertEqual(owner.calls, 1)
            self.assertIs(_UNKNOWN_INTENT_STORAGE_OWNERS[-1][1], owner)
            self.assertEqual(_UNKNOWN_INTENT_STORAGE_OWNERS[-1][0], 'fake-path')
        finally:
            # This fake owns no actual resource; never retry its close.
            _UNKNOWN_INTENT_STORAGE_OWNERS.pop()

    def test_invalid_short_numeric_type_is_rejected(self):
        journal = self.upgrade()
        journal.record_preentry_intent('intent', lease())
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute("UPDATE settlement_preentry_intents SET created_at=? WHERE intent_id='intent'",
                       (sqlite3.Binary(b'bad'),))
        with self.assertRaises(SettlementConflictError):
            journal.inspect_preentry_intent('intent')

    def test_bounded_lengths_and_deadline(self):
        journal = self.upgrade()
        with self.assertRaises(ValueError): journal.record_preentry_intent('x' * 4097, lease())
        with self.assertRaises(ValueError): journal.inspect_preentry_intent('x', max_bytes=0)
        journal.record_preentry_intent('intent', lease())
        too_small = journal.inspect_preentry_intent('intent', max_bytes=1)
        self.assertTrue(too_small['oversized'])
        self.assertGreater(too_small['required_bytes'], 1)
        with self.assertRaises(ValueError): journal.inspect_preentry_intent('intent', timeout_seconds=0)


if __name__ == '__main__': unittest.main()
