"""Explicit v4 copy provenance is immutable and never inferred for v7."""
import contextlib
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel.contracts import ExecutionLease, ExecutionResultV2
from dispatcher_sdk.execution_kernel.settlement import (SettlementJournal, SettlementIntentActivation,
    SettlementBindingError, SettlementConflictError)

class LegacyProvenanceTests(unittest.TestCase):
    def test_recovery_scan_and_cas_use_only_original_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'v4'; target = root/'v8'; kernel = root/'kernel'
            binding = dict(source_id='source', kernel_path=kernel, kernel_store_id='store', journal_incarnation_id='inc')
            legacy = SettlementJournal(source, source_id='source', kernel_path=kernel, timeout_seconds=2)
            leases = [ExecutionLease(name, 'lease-'+name, 'owner', 1, 1, 2000000000, 2) for name in ('a', 'b')]
            originals = []
            for lease in leases:
                result = ExecutionResultV2('result-'+lease.execution_id, lease.execution_id, 'succeeded', 1, 1, [], 1, 2, 'corr', None, {}, None)
                originals.append(legacy.record(lease, result, evidence={'authority': 'original'}, timeout_seconds=2))
            SettlementJournal.upgrade_v4_provenance_copy(source, target, **binding, operation_id='copy',
                credential=None, verify_host=lambda *_: True, timeout_seconds=5)
            activation = SettlementIntentActivation.open_provenance_delivery(target, **binding, deadline_at=time.monotonic()+2)
            try:
                # Later diagnostics are never the source of recovery authority.
                with contextlib.closing(sqlite3.connect(target)) as db, db:
                    db.execute("UPDATE settlement_records SET evidence_json=? WHERE execution_id='a'", ('{"authority":"changed"}',))
                first = activation.next_copied_legacy(deadline_at=time.monotonic()+2)
                self.assertEqual(first['original'], originals[0])
                self.assertEqual(first['current']['evidence'], {'authority':'changed'})
                second = activation.next_copied_legacy(after_rowid=first['cursor'], deadline_at=time.monotonic()+2)
                self.assertEqual(second['original'], originals[1])
                self.assertEqual(activation.next_copied_legacy(after_rowid=second['cursor'], deadline_at=time.monotonic()+2)['cursor'], first['cursor'])
                forged = dict(first['original']); forged['evidence'] = {'authority':'changed'}
                with self.assertRaises(SettlementConflictError):
                    activation.settle_copied_legacy(forged, 'recorded', {}, expected_revision=1, deadline_at=time.monotonic()+2)
                settled = activation.settle_copied_legacy(first['original'], 'recorded', {'kernel':'confirmed'}, expected_revision=1, deadline_at=time.monotonic()+2)
                self.assertEqual(settled['revision'], 2)
                with self.assertRaises(SettlementConflictError):
                    activation.settle_copied_legacy(first['original'], 'recorded', {}, expected_revision=1, deadline_at=time.monotonic()+2)
                with contextlib.closing(sqlite3.connect(target)) as db, db:
                    db.execute("UPDATE settlement_records SET payload_json='{}' WHERE execution_id='b'")
                self.assertEqual(activation.next_copied_legacy(after_rowid=first['cursor'], deadline_at=time.monotonic()+2)['error'], 'invalid_or_oversized')
                with self.assertRaises(SettlementConflictError):
                    activation.settle_copied_legacy(second['original'], 'recorded', {}, expected_revision=1, deadline_at=time.monotonic()+2)
                with self.assertRaises(TimeoutError):
                    activation.next_copied_legacy(deadline_at=time.monotonic()-1)
            finally:
                activation.close(deadline_at=time.monotonic()+2)

    def test_scan_keeps_missing_and_terminal_current_records_visible(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'v4'; target = root/'v8'; kernel = root/'kernel'
            binding = dict(source_id='source', kernel_path=kernel, kernel_store_id='store', journal_incarnation_id='inc')
            legacy = SettlementJournal(source, source_id='source', kernel_path=kernel, timeout_seconds=2)
            originals = []
            for name in ('missing', 'terminal', 'normal', 'original-recovery', 'current-recovery', 'original-recorded'):
                lease = ExecutionLease(name, 'lease-'+name, 'owner', 1, 1, 2000000000, 2)
                result = ExecutionResultV2('result-'+name, name, 'succeeded', 1, 1, [], 1, 2, 'corr', None, {}, None)
                originals.append(legacy.record(lease, result, timeout_seconds=2))
            originals[3] = legacy.settle(originals[3], 'recovery_required', {}, timeout_seconds=2)
            originals[5] = legacy.settle(originals[5], 'recorded', {}, timeout_seconds=2)
            SettlementJournal.upgrade_v4_provenance_copy(source, target, **binding, operation_id='copy',
                credential=None, verify_host=lambda *_: True, timeout_seconds=5)
            activation = SettlementIntentActivation.open_provenance_delivery(target, **binding, deadline_at=time.monotonic()+2)
            try:
                with contextlib.closing(sqlite3.connect(target)) as db, db:
                    db.execute("DELETE FROM settlement_records WHERE execution_id='missing'")
                    db.execute("UPDATE settlement_records SET state='recorded' WHERE execution_id='terminal'")
                    db.execute("UPDATE settlement_records SET state='recovery_required' WHERE execution_id='current-recovery'")
                missing = activation.next_copied_legacy(deadline_at=time.monotonic()+2)
                self.assertEqual(missing['error'], 'invalid_or_oversized')
                terminal = activation.next_copied_legacy(after_rowid=missing['cursor'], deadline_at=time.monotonic()+2)
                self.assertEqual(terminal['original'], originals[1])
                self.assertEqual(terminal['current']['state'], 'recorded')
                self.assertEqual(terminal['handoff'], 'independent_verification_required')
                normal = activation.next_copied_legacy(after_rowid=terminal['cursor'], deadline_at=time.monotonic()+2)
                self.assertEqual(normal['original'], originals[2])
                self.assertEqual(normal['current']['state'], 'pending')
                cursor = normal['cursor']
                for index in (3, 4, 5):
                    handoff = activation.next_copied_legacy(after_rowid=cursor, deadline_at=time.monotonic()+2)
                    self.assertEqual(handoff['original'], originals[index])
                    self.assertEqual(handoff['handoff'], 'independent_verification_required')
                    cursor = handoff['cursor']
                self.assertEqual(activation.next_copied_legacy(after_rowid=cursor, deadline_at=time.monotonic()+2), missing)
                with self.assertRaises(SettlementConflictError):
                    activation.settle_copied_legacy(originals[0], 'recorded', {}, expected_revision=1, deadline_at=time.monotonic()+2)
            finally:
                activation.close(deadline_at=time.monotonic()+2)

    def test_copy_manifest_retains_original_and_excludes_later_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'v4'; target = root/'v8'; kernel = root/'kernel'
            binding = dict(source_id='source', kernel_path=kernel, kernel_store_id='store', journal_incarnation_id='inc')
            legacy = SettlementJournal(source, source_id='source', kernel_path=kernel, timeout_seconds=2)
            lease = ExecutionLease('old','lease','owner',1,1,2000000000,2)
            result = ExecutionResultV2('result','old','succeeded',1,1,[],1,2,'corr',None,{'ok': True},None)
            original = legacy.record(lease,result,evidence={'at_copy':'original'},timeout_seconds=2)
            SettlementJournal.upgrade_v4_provenance_copy(source,target,**binding,operation_id='copy',
                credential=None,verify_host=lambda *_: True,timeout_seconds=5)
            owners = []
            activation = SettlementIntentActivation.open_provenance_delivery(target,**binding,
                deadline_at=time.monotonic()+2,_owner_observer=owners.append)
            try:
                self.assertEqual(owners, [activation])
                provenance = activation.inspect_legacy_provenance(lease,deadline_at=time.monotonic()+2)
                self.assertEqual(provenance['original'],original)
                self.assertEqual(provenance['current'],original)
                with contextlib.closing(sqlite3.connect(target)) as db, db:
                    for sql in ('DELETE FROM settlement_legacy_provenance',
                                "UPDATE settlement_legacy_provenance SET evidence_json='{}'",
                                'INSERT INTO settlement_legacy_provenance SELECT * FROM settlement_legacy_provenance'):
                        with self.assertRaises(sqlite3.IntegrityError): db.execute(sql)
                    db.execute("UPDATE settlement_records SET payload_json='{}' WHERE execution_id='old'")
                with self.assertRaises(SettlementConflictError):
                    activation.inspect_legacy_provenance(lease,deadline_at=time.monotonic()+2)
                later = ExecutionLease('new','lease2','owner',1,1,2000000000,2)
                later_result = ExecutionResultV2('new-result','new','succeeded',1,1,[],1,2,'corr',None,{},None)
                # Even an internal ordinary write after cutover cannot acquire copy provenance.
                activation._journal.record(later,later_result,timeout_seconds=2)
                self.assertIsNone(activation.inspect_legacy_provenance(later,deadline_at=time.monotonic()+2))
                invalid = activation.next_copied_legacy(deadline_at=time.monotonic()+2)
                self.assertEqual(invalid['error'], 'invalid_or_oversized')
                self.assertEqual(activation.next_copied_legacy(after_rowid=invalid['cursor'], deadline_at=time.monotonic()+2), invalid)
                with self.assertRaises(TimeoutError):
                    activation.inspect_legacy_provenance(later,deadline_at=time.monotonic()-.001)
            finally:
                activation.close(deadline_at=time.monotonic()+2)
            with self.assertRaises(SettlementBindingError):
                SettlementIntentActivation.open_delivery(target,**binding,deadline_at=time.monotonic()+2)
            with self.assertRaises(SettlementBindingError):
                SettlementJournal.open_readonly(target,source_id='source',kernel_path=kernel)

    def test_existing_v7_is_never_treated_as_provenance_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'v4'; target = root/'v7'; kernel = root/'kernel'
            binding = dict(source_id='source', kernel_path=kernel, kernel_store_id='store', journal_incarnation_id='inc')
            SettlementJournal(source,source_id='source',kernel_path=kernel,timeout_seconds=2)
            SettlementJournal.upgrade_v4_delivery_copy(source,target,**binding,operation_id='copy',
                credential=None,verify_host=lambda *_: True,timeout_seconds=5)
            with self.assertRaises(SettlementBindingError):
                SettlementIntentActivation.open_provenance_delivery(target,**binding,deadline_at=time.monotonic()+2)
