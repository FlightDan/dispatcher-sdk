"""Real SQLite registration-first delivery reconciliation."""
import contextlib
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.delivery_reconciliation import CompletionDeliveryReconciler
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementJournal

_BUDGET = 5 if os.name == 'nt' else 2
_SCAN_BUDGET = 8 if os.name == 'nt' else 3
_SHORT_BUDGET = 5 if os.name == 'nt' else 1


class DeliveryReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name).resolve()
        self.root = root
        self.kernel = SQLiteKernel(root/'kernel'); self.addCleanup(self.kernel.close)
        self.path = root/'journal'; source = root/'legacy'
        SettlementJournal(source, source_id='runtime', kernel_path=self.kernel.db_path, timeout_seconds=2)
        self.binding = {'source_id':'runtime', 'kernel_path':self.kernel.db_path,
                        'kernel_store_id':self.kernel._completion_clock_store_id, 'journal_incarnation_id':'inc'}
        SettlementJournal.upgrade_v4_delivery_copy(source, self.path, **self.binding, operation_id='v7',
            credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.activation = SettlementIntentActivation.open_delivery(self.path, **self.binding, deadline_at=time.monotonic()+_BUDGET)
        self.addCleanup(lambda: self.activation.close(deadline_at=time.monotonic()+_BUDGET))
        self.reconciler = CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=self.path,
                                                        journal_incarnation_id='inc')

    def register(self, job, *, intent=None, journal=True):
        intent = intent or 'intent-'+job
        command = ExecutionCommandV2(job,'key-'+job,'registry','corr',None,'work',1,RetryPolicy(),30,{})
        self.kernel.submit(command)
        lease = self.kernel.claim_and_start('owner', execution_id=job, completion_admission_version=1)
        if journal:
            self.activation.record_preentry_intent(intent, lease, deadline_at=time.monotonic()+_BUDGET)
        self.kernel._register_completion_intent(lease, intent_id=intent, kernel_store_id=self.binding['kernel_store_id'],
            runtime_source_id='runtime', journal_path=str(self.path), journal_incarnation_id='inc', timeout_seconds=_SHORT_BUDGET)
        return command, lease, intent

    def complete(self, command, lease):
        budget = self.kernel.prepare_execution_budget(lease).enter_handler(30, origin_id='execution:'+command.execution_id)
        budget = self.kernel.confirm_handler_entry(lease, budget)
        context = HandlerContext(command, lease, HandlerEffects(self.kernel, lease, lambda:True), budget_envelope=budget)
        self.addCleanup(context.close)
        active = threading.Event(); active.set()
        owner = self.kernel._register_handler_completion_owner(lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, owner)
        token, obs = self.kernel._capture_owned_completion(owner, lease, context,
            {'kind':'ok','value':{'answer':42},'effect_ids':[]})
        started = self.kernel.get(command.execution_id).started_at
        result = ExecutionResultV2('result-'+command.execution_id, command.execution_id, 'succeeded',
            lease.attempt, lease.fence, [], started, max(started,obs.completed_at), 'corr', None, {'answer':42}, None)
        self.kernel._complete_owned_handler_result(owner, lease, result, authority_lock=threading.Lock(), captured_return=token)

    def scan(self, **kwargs):
        return self.reconciler.scan(deadline_at=time.monotonic()+_SCAN_BUDGET, **kwargs)

    def test_running_never_completes_then_committed_reconciles_and_replays(self):
        command, lease, intent = self.register('running')
        report, = self.scan()['items']
        self.assertEqual((report['state'],report['reason']), ('pending','committed_authority_unavailable'))
        self.assertEqual(self.kernel.get('running').state, 'running')
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],0)
        self.complete(command,lease)
        self.assertEqual(self.scan()['items'][0]['state'], 'reconciled')
        self.assertEqual(self.scan()['items'][0]['state'], 'reconciled')
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],1)
            self.assertEqual(db.execute('select count(*) from settlement_records').fetchone()[0],1)

    def test_fair_paging_wraps_and_missing_intent_stays_unknown(self):
        self.register('missing', journal=False)
        command, lease, _ = self.register('committed'); self.complete(command, lease)
        first = self.scan(limit=1)
        self.assertEqual(first['items'][0]['reason'], 'journal_intent_unavailable')
        second = self.scan(limit=1, cursor=first['cursor'])
        self.assertEqual(second['items'][0]['state'], 'reconciled')
        wrapped = self.scan(limit=1, cursor=second['cursor'])
        self.assertEqual((wrapped['items'], wrapped['cursor']), ([], None))
        self.assertEqual(self.scan(limit=1, cursor=wrapped['cursor'])['items'][0]['reason'], 'journal_intent_unavailable')

    def test_wrong_configuration_and_absent_journal_do_not_create_or_complete(self):
        self.register('job')
        other = self.root/'missing'
        wrong = CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=other, journal_incarnation_id='inc')
        report, = wrong.scan(deadline_at=time.monotonic()+_BUDGET)['items']
        self.assertEqual(report['reason'], 'registration_binding_differs')
        self.assertFalse(other.exists())
        self.assertEqual(self.kernel.get('job').state, 'running')
        with self.assertRaises(TimeoutError): self.reconciler.scan(deadline_at=time.monotonic()-.001)

    def test_explicit_v8_reconciliation_and_version_mismatch(self):
        root = self.root
        source, target = root / 'v8-source', root / 'v8-journal'
        SettlementJournal(source, source_id='runtime', kernel_path=self.kernel.db_path, timeout_seconds=2)
        SettlementJournal.upgrade_v4_provenance_copy(source, target, **self.binding,
            operation_id='v8', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        owner = SettlementIntentActivation.open_provenance_delivery(
            target, **self.binding, deadline_at=time.monotonic()+_BUDGET)
        self.addCleanup(lambda: owner.close(deadline_at=time.monotonic()+_BUDGET))
        command = ExecutionCommandV2('v8-job', 'v8-key', 'registry', 'corr', None,
                                     'work', 1, RetryPolicy(), 30, {})
        self.kernel.submit(command)
        lease = self.kernel.claim_and_start('owner', execution_id='v8-job', completion_admission_version=1)
        owner.record_preentry_intent('v8-intent', lease, deadline_at=time.monotonic()+_BUDGET)
        self.kernel._register_completion_intent(lease, intent_id='v8-intent',
            kernel_store_id=self.binding['kernel_store_id'], runtime_source_id='runtime',
            journal_path=str(target), journal_incarnation_id='inc', timeout_seconds=_SHORT_BUDGET)
        current = CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=target,
            journal_incarnation_id='inc', journal_version=8)
        wrong = CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=target,
            journal_incarnation_id='inc', journal_version=7)
        report, = current.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)['items']
        self.assertEqual((report['state'], report['reason']), ('pending', 'committed_authority_unavailable'))
        self.complete(command, lease)
        report, = wrong.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)['items']
        self.assertEqual(report['state'], 'unknown')
        report, = current.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)['items']
        self.assertEqual(report['state'], 'reconciled')
        self.assertEqual(current.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)['items'][0]['state'], 'reconciled')
        with contextlib.closing(sqlite3.connect(target)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0], 1)
        with self.assertRaises(ValueError):
            CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=target,
                journal_incarnation_id='inc', journal_version=True)

    def test_existing_conflicting_receipt_is_not_overwritten(self):
        command, lease, _ = self.register('job'); self.complete(command,lease)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("insert into settlement_records values(?,?,?,'{}','result','{}','pending','{}',1,1,1)",
                ('job',lease.attempt,lease.fence))
        report, = self.scan()['items']
        self.assertEqual(report['state'],'unknown')
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select payload_json from settlement_records').fetchone()[0],'{}')
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],0)

    def test_missing_bound_journal_is_not_recreated(self):
        self.register('job')
        self.activation.close(deadline_at=time.monotonic()+_BUDGET)
        self.path.unlink()
        result = self.scan()
        report, = result['items']
        self.assertEqual(report['state'], 'unknown')
        self.assertEqual(result['retained_owner_count'], 0)
        self.assertEqual(self.scan()['retained_owner_count'], 0)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.kernel.get('job').state, 'running')

    def test_restored_preproof_journal_is_reconciled_on_later_scan(self):
        command, lease, _ = self.register('job'); self.complete(command, lease)
        backup = self.root/'before-proof'
        with contextlib.closing(sqlite3.connect(self.path)) as source, source, contextlib.closing(sqlite3.connect(backup)) as destination, destination:
            source.backup(destination)
        self.assertEqual(self.scan()['items'][0]['state'], 'reconciled')
        self.activation.close(deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(backup)) as source, source, contextlib.closing(sqlite3.connect(self.path)) as destination, destination:
            source.backup(destination)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0], 0)
        self.assertEqual(self.scan()['items'][0]['state'], 'reconciled')
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0], 1)

    def test_unconfirmed_close_retains_owner_until_explicit_drain(self):
        from unittest.mock import patch
        from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
        command, lease, _ = self.register('job'); self.complete(command, lease)
        self.activation.close(deadline_at=time.monotonic()+_BUDGET)
        with patch.object(SettlementIntentActivation, 'close', side_effect=TimeoutError('simulated close admission timeout')):
            result = self.scan()
            again = self.scan()
            self.assertEqual(again['items'][0]['reason'], 'activation_cleanup_pending')
            self.assertEqual(again['retained_owner_count'], 1)
        self.assertEqual(result['items'][0]['reason'], 'activation_close_unconfirmed')
        self.assertEqual(result['retained_owner_count'], 1)
        with self.assertRaises(MaintenanceBusyError):
            with maintenance_lease(self.path, 'other', 'test', timeout=0): pass
        self.assertEqual(self.reconciler.drain(deadline_at=time.monotonic()+_BUDGET), 0)
        with maintenance_lease(self.path, 'other', 'test', timeout=1): pass

    def test_interrupted_open_retains_exact_owner_and_does_not_retry(self):
        from unittest.mock import patch
        from dispatcher_sdk.execution_kernel import settlement
        from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
        self.register('job')
        self.activation.close(deadline_at=time.monotonic()+_BUDGET)
        original = settlement.storage_participant
        entered = []

        class Interrupted:
            def __init__(self, wrapped): self.wrapped = wrapped
            def __enter__(self):
                self.wrapped.__enter__()
                entered.append(self)
                raise RuntimeError('interrupted after physical acquisition')
            def __exit__(self, *args): return self.wrapped.__exit__(*args)

        baseline = len(settlement._INTENT_ACTIVATIONS)
        try:
            with patch.object(settlement, 'storage_participant',
                              side_effect=lambda *a, **k: Interrupted(original(*a, **k))):
                first = self.scan()
                second = self.scan()
                other = CompletionDeliveryReconciler(self.kernel, source_id='runtime', journal_path=self.path,
                                                      journal_incarnation_id='inc')
                third = other.scan(deadline_at=time.monotonic()+_SCAN_BUDGET)
            self.assertEqual(first['retained_owner_count'], 1)
            self.assertEqual(second['retained_owner_count'], 1)
            self.assertEqual(second['items'][0]['reason'], 'activation_cleanup_pending')
            self.assertEqual(third['items'][0]['reason'], 'activation_cleanup_pending')
            self.assertEqual(third['retained_owner_count'], 1)
            self.assertEqual(other.drain(deadline_at=time.monotonic()+_SHORT_BUDGET), 1)
            self.assertEqual(len(entered), 1)
            self.assertEqual(len(settlement._INTENT_ACTIVATIONS), baseline + 1)
            owner, = self.reconciler._retained
            self.assertIs(owner._participant, entered[0])
            self.assertEqual(owner.state, 'unknown')
            self.assertEqual(self.reconciler.drain(deadline_at=time.monotonic()+_SHORT_BUDGET), 1)
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(self.path, 'other', 'test', timeout=0): pass
        finally:
            # The fixture knows __enter__ completed; production does not.
            for participant in entered:
                participant.__exit__(None, None, None)
            for owner in self.reconciler._retained:
                settlement._INTENT_ACTIVATIONS.discard(owner)
            self.reconciler._retained.clear()
            self.reconciler._guard_release(time.monotonic()+_SHORT_BUDGET)
        with maintenance_lease(self.path, 'other', 'test', timeout=1): pass

    def test_guard_contention_respects_scan_deadline(self):
        from dispatcher_sdk.execution_kernel import delivery_reconciliation as module
        self.register('job')
        errors = []
        started = threading.Event()
        def scan():
            started.set()
            try:
                self.reconciler.scan(deadline_at=time.monotonic()+.05)
            except Exception as error:
                errors.append(error)
        with module._ACTIVATION_GUARD_LOCK:
            worker = threading.Thread(target=scan)
            worker.start()
            self.assertTrue(started.wait(1))
            worker.join(.5)
            self.assertFalse(worker.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TimeoutError)
