"""A reconciler must borrow, never take ownership of, an activated v8 store."""
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.delivery_reconciliation import CompletionDeliveryReconciler
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementJournal
from tests.test_delivery_reconciliation import DeliveryReconciliationTests

_BUDGET = 5 if os.name == 'nt' else 2
_SCAN_BUDGET = 8 if os.name == 'nt' else 3
_SHORT_BUDGET = 5 if os.name == 'nt' else 1


class BorrowedDeliveryTests(unittest.TestCase):
    register = DeliveryReconciliationTests.register
    complete = DeliveryReconciliationTests.complete

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name).resolve()
        self.kernel = SQLiteKernel(root / 'kernel')
        self.addCleanup(self.kernel.close)
        self.path = root / 'journal'
        source = root / 'legacy'
        SettlementJournal(source, source_id='runtime', kernel_path=self.kernel.db_path, timeout_seconds=2)
        self.binding = {'source_id': 'runtime', 'kernel_path': self.kernel.db_path,
                        'kernel_store_id': self.kernel._completion_clock_store_id,
                        'journal_incarnation_id': 'inc'}
        SettlementJournal.upgrade_v4_provenance_copy(source, self.path, **self.binding,
            operation_id='v8', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.activation = SettlementIntentActivation.open_provenance_delivery(
            self.path, **self.binding, deadline_at=time.monotonic()+_BUDGET)
        self.addCleanup(lambda: self.activation.close(deadline_at=time.monotonic()+_BUDGET))

    def reconciler(self, **changes):
        options = {'source_id': 'runtime', 'journal_path': self.path,
                   'journal_incarnation_id': 'inc', 'journal_version': 8,
                   '_borrowed_activation': self.activation}
        options.update(changes)
        return CompletionDeliveryReconciler(self.kernel, **options)

    def test_exact_commit_reconciles_without_opening_or_closing_borrowed_owner(self):
        command, lease, intent = self.register('borrowed')
        self.complete(command, lease)
        recon = self.reconciler()
        with patch.object(SettlementIntentActivation, 'open_provenance_delivery',
                          side_effect=AssertionError('must not reopen')), \
             patch.object(self.activation, 'close', side_effect=AssertionError('must not close')):
            report = recon.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)
            self.assertEqual(report['items'][0]['state'], 'reconciled')
            self.assertEqual(report['retained_owner_count'], 0)
            self.assertEqual(recon.drain(deadline_at=time.monotonic()+_SHORT_BUDGET), 0)
        self.assertEqual(self.activation.state, 'open')
        self.assertIsNotNone(self.activation.inspect_committed_delivery(
            self.kernel, intent, deadline_at=time.monotonic()+_BUDGET))

    def test_wrong_binding_and_version_are_rejected_before_any_owner_operation(self):
        with patch.object(self.activation, '_operation', side_effect=AssertionError('must not inspect')), \
             patch.object(self.activation, 'close', side_effect=AssertionError('must not close')):
            for changes in ({'source_id': 'other'}, {'journal_incarnation_id': 'other'},
                            {'journal_path': self.path.with_name('other')}, {'journal_version': 7}):
                with self.subTest(changes=changes), self.assertRaises(ValueError):
                    self.reconciler(**changes)
        self.assertEqual(self.activation.state, 'open')

    def test_unknown_or_closed_owner_cannot_be_borrowed(self):
        with self.activation._condition:
            self.activation._state = 'unknown'
        try:
            with self.assertRaises(ValueError): self.reconciler()
        finally:
            with self.activation._condition:
                self.activation._state = 'open'
        recon = self.reconciler()
        self.activation.close(deadline_at=time.monotonic()+_BUDGET)
        with self.assertRaises(RuntimeError): recon.scan(deadline_at=time.monotonic()+_BUDGET)
        with self.assertRaises(ValueError): self.reconciler()

    def test_real_v7_owner_is_rejected_as_v8_before_journal_operations(self):
        root = Path(self.tmp.name).resolve()
        source, target = root / 'v7-source', root / 'v7-target'
        SettlementJournal(source, source_id='runtime', kernel_path=self.kernel.db_path, timeout_seconds=2)
        SettlementJournal.upgrade_v4_delivery_copy(source, target, **self.binding,
            operation_id='v7', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        owner = SettlementIntentActivation.open_delivery(target, **self.binding, deadline_at=time.monotonic()+_BUDGET)
        try:
            with patch.object(owner, '_operation', side_effect=AssertionError('must not inspect')), \
                 patch.object(owner, 'close', side_effect=AssertionError('must not close')):
                with self.assertRaises(ValueError):
                    self.reconciler(journal_path=target, _borrowed_activation=owner)
            self.assertEqual(owner.state, 'open')
        finally:
            owner.close(deadline_at=time.monotonic()+_BUDGET)

    def test_concurrent_close_does_not_allow_proof_success_or_take_owner(self):
        command, lease, _ = self.register('close-race')
        self.complete(command, lease)
        recon = self.reconciler()
        entered, release = threading.Event(), threading.Event()
        results, errors = [], []
        original = self.activation._journal._committed_delivery_proof

        def paused(*args, **kwargs):
            if kwargs.get('write'):
                entered.set()
                if not release.wait(3):
                    raise TimeoutError('test did not release proof operation')
            return original(*args, **kwargs)

        def scan():
            try:
                results.append(recon.scan(deadline_at=time.monotonic()+_SCAN_BUDGET))
            except BaseException as error:
                errors.append(error)

        def close():
            try:
                self.activation.close(deadline_at=time.monotonic()+_SCAN_BUDGET)
            except BaseException as error:
                errors.append(error)

        scan_thread = threading.Thread(target=scan, daemon=True)
        close_thread = threading.Thread(target=close, daemon=True)
        with patch.object(self.activation._journal, '_committed_delivery_proof', side_effect=paused):
            try:
                scan_thread.start()
                self.assertTrue(entered.wait(2))
                close_thread.start()
                deadline = time.monotonic()+2
                while self.activation.state == 'open' and time.monotonic() < deadline:
                    threading.Event().wait(.005)
                self.assertEqual(self.activation.state, 'closing')
            finally:
                release.set()
                scan_thread.join(4)
                if close_thread.ident is not None:
                    close_thread.join(4)
        self.assertFalse(scan_thread.is_alive())
        self.assertFalse(close_thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results[0]['items'][0]['state'], 'unknown')
        self.assertEqual(self.activation.state, 'closed')
