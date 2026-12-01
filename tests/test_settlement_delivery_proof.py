"""Journal v7 immutable receipt against actual committed Kernel authority."""
import contextlib
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import settlement as settlement_module

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementJournal, SettlementBindingError, SettlementConflictError, SettlementBusyError

_BUDGET = 5 if os.name == 'nt' else 1
_OPEN_BUDGET = 5 if os.name == 'nt' else 2

class DeliveryProofTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        root=Path(self.tmp.name).resolve(); self.root=root; self.kernel_path=root/'kernel'; self.path=root/'journal'
        self.kernel=SQLiteKernel(self.kernel_path); self.addCleanup(self.kernel.close)
        legacy=root/'legacy'; SettlementJournal(legacy, source_id='runtime', kernel_path=self.kernel_path)
        self.binding=dict(source_id='runtime', kernel_path=self.kernel_path, kernel_store_id=self.kernel._completion_clock_store_id, journal_incarnation_id='incarnation')
        SettlementJournal.upgrade_v4_delivery_copy(legacy, self.path, **self.binding, operation_id='v7', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.activation=SettlementIntentActivation.open_delivery(self.path, **self.binding, deadline_at=time.monotonic()+_OPEN_BUDGET)
        self.addCleanup(lambda: self.activation.close(deadline_at=time.monotonic()+_OPEN_BUDGET))
        self.command=ExecutionCommandV2('job','key','registry','corr',None,'work',1,RetryPolicy(),30,{})
        self.kernel.submit(self.command)
        self.lease=self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.activation.record_preentry_intent('intent',self.lease,deadline_at=time.monotonic()+_BUDGET)
        self.kernel._register_completion_intent(self.lease, intent_id='intent', kernel_store_id=self.binding['kernel_store_id'], runtime_source_id='runtime', journal_path=str(self.path), journal_incarnation_id='incarnation',timeout_seconds=_BUDGET)
        budget=self.kernel.prepare_execution_budget(self.lease).enter_handler(30,origin_id='execution:job')
        budget=self.kernel.confirm_handler_entry(self.lease,budget)
        self.context=HandlerContext(self.command,self.lease,HandlerEffects(self.kernel,self.lease,lambda:True),budget_envelope=budget)
        self.addCleanup(self.context.close)
        active=threading.Event(); active.set(); self.completion_owner=self.kernel._register_handler_completion_owner(self.lease,active,threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner,self.completion_owner)
    def complete(self):
        token, obs=self.kernel._capture_owned_completion(self.completion_owner,self.lease,self.context,{'kind':'ok','value':{'answer':42},'effect_ids':[]})
        started=self.kernel.get('job').started_at
        candidate=ExecutionResultV2('result','job','succeeded',self.lease.attempt,self.lease.fence,[],started,max(started,obs.completed_at),'corr',None,{'answer':42},None)
        self.kernel._complete_owned_handler_result(self.completion_owner,self.lease,candidate,authority_lock=threading.Lock(),captured_return=token)
    def test_reject_precommit_and_fabricated_authority_then_commit_exact_proof(self):
        with self.assertRaises(SettlementBindingError):
            self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with self.assertRaises(SettlementBindingError):
            self.activation.reconcile_committed_delivery({'registration':{}},'intent',deadline_at=time.monotonic()+_BUDGET)
        self.complete()
        first=self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        first['return']['outcome']['value']['answer']=999
        reread=self.activation.inspect_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        self.assertEqual(reread['return']['outcome']['value']['answer'],42)
        self.assertEqual(self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET),reread)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_records').fetchone()[0],1)
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],1)
            with self.assertRaises(sqlite3.DatabaseError): db.execute("update settlement_delivery_proofs set authority_json='{}'")
    def test_wrong_kernel_and_conflicting_receipt_are_rejected_without_overwrite(self):
        other=SQLiteKernel(Path(self.tmp.name)/'other'); self.addCleanup(other.close)
        self.complete()
        with self.assertRaises(SettlementBindingError):
            self.activation.reconcile_committed_delivery(other,'intent',deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("insert into settlement_records values(?,?,?,'{}','result','{}','pending','{}',1,1,1)",('job',self.lease.attempt,self.lease.fence))
        with self.assertRaises(SettlementConflictError):
            self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],0)
            self.assertEqual(db.execute('select payload_json from settlement_records').fetchone()[0],'{}')

    def test_insert_failure_rolls_back_compatible_receipt_and_proof(self):
        self.complete()
        original=SettlementJournal._read_preentry_intent
        def fail_proof(connection,*args):
            result=original(connection,*args)
            connection.execute("CREATE TEMP TRIGGER injected_failure BEFORE INSERT ON settlement_delivery_proofs BEGIN SELECT RAISE(ABORT,'injected proof failure'); END")
            return result
        with patch.object(SettlementJournal,'_read_preentry_intent',side_effect=fail_proof):
            with self.assertRaises(sqlite3.IntegrityError):
                self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_records').fetchone()[0],0)
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],0)
        self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)

    def test_deadline_includes_authority_encoding_before_write(self):
        self.complete()
        original=settlement_module._json
        def delayed(value):
            time.sleep(.06)
            return original(value)
        with patch.object(settlement_module,'_json',side_effect=delayed):
            with self.assertRaises(SettlementBusyError):
                self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+.03)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_records').fetchone()[0],0)
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],0)

    def test_proof_conflict_and_missing_receipt_are_not_overwritten(self):
        self.complete()
        self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('delete from settlement_records')
        with self.assertRaises(SettlementConflictError):
            self.activation.reconcile_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with self.assertRaises(SettlementConflictError):
            self.activation.inspect_committed_delivery(self.kernel,'intent',deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_records').fetchone()[0],0)
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0],1)

    @unittest.skipUnless(hasattr(__import__('os'), 'fork'), 'requires POSIX fork')
    def test_inherited_kernel_cannot_authorize_in_fresh_child_activation(self):
        import os
        self.complete()
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            try:
                child = SettlementIntentActivation.open_delivery(self.path, **self.binding, deadline_at=time.monotonic()+_OPEN_BUDGET)
                try:
                    child.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
                except SettlementBindingError as exc:
                    os.write(write_fd, str(exc).encode())
                else:
                    os.write(write_fd, b'UNEXPECTED SUCCESS')
                child.close(deadline_at=time.monotonic()+_OPEN_BUDGET)
            finally:
                os.close(write_fd)
                os._exit(0)
        os.close(write_fd)
        message = os.read(read_fd, 1024)
        os.close(read_fd)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(status, 0)
        self.assertIn(b'belongs to another process', message)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('select count(*) from settlement_delivery_proofs').fetchone()[0], 0)

    def test_publication_sees_complete_v7_under_exclusive_staging_and_conflict_never_replaces(self):
        from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
        import os
        legacy = self.root/'another-legacy'
        destination = self.root/'another-destination'
        SettlementJournal(legacy, source_id='runtime', kernel_path=self.kernel_path)
        real_link = os.link
        seen = []
        def observe(source, target, **kwargs):
            if str(target) != str(destination):
                return real_link(source, target, **kwargs)
            with contextlib.closing(sqlite3.connect(f'file:{source}?mode=ro', uri=True)) as db, db:
                seen.append((db.execute('select version from settlement_meta').fetchone()[0],
                             db.execute('select journal_path from settlement_intent_binding').fetchone()[0]))
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(source, 'test', 'contender', timeout=0):
                    pass
            return real_link(source, target)
        with patch.object(settlement_module.os, 'link', side_effect=observe):
            SettlementJournal.upgrade_v4_delivery_copy(legacy, destination, **self.binding, operation_id='v7b', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.assertEqual(seen, [(7, str(destination))])
        existing = self.root/'conflict'; existing.write_bytes(b'preserve')
        with self.assertRaises(FileExistsError):
            SettlementJournal.upgrade_v4_delivery_copy(legacy, existing, **self.binding, operation_id='v7c', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.assertEqual(existing.read_bytes(), b'preserve')

    def test_stage_replacement_during_last_verification_never_publishes(self):
        import os
        legacy = self.root/'replacement-legacy'
        destination = self.root/'replacement-destination'
        SettlementJournal(legacy, source_id='runtime', kernel_path=self.kernel_path)
        calls = []
        def verifier(_credential, _claim):
            calls.append(1)
            if len(calls) == 2:
                stage, = self.root.glob('.settlement-v6-*/journal.sqlite3')
                stage.unlink()
                stage.write_bytes(b'replacement')
            return True
        with self.assertRaises(SettlementBusyError):
            SettlementJournal.upgrade_v4_delivery_copy(legacy, destination, **self.binding, operation_id='replacement', credential=None, verify_host=verifier, timeout_seconds=5)
        self.assertEqual(len(calls), 2)
        self.assertFalse(os.path.lexists(destination))

    def test_publication_race_never_overwrites_destination(self):
        import os
        legacy = self.root/'race-legacy'
        destination = self.root/'race-destination'
        SettlementJournal(legacy, source_id='runtime', kernel_path=self.kernel_path)
        real_link = os.link
        def race(source, target, **kwargs):
            if str(target) == str(destination):
                destination.write_bytes(b'concurrent owner')
            return real_link(source, target, **kwargs)
        with patch.object(settlement_module.os, 'link', side_effect=race):
            with self.assertRaises(FileExistsError):
                SettlementJournal.upgrade_v4_delivery_copy(legacy, destination, **self.binding, operation_id='race', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        self.assertEqual(destination.read_bytes(), b'concurrent owner')

    def test_legacy_openers_reject_v7(self):
        for opener in (SettlementJournal, SettlementJournal.open_existing, SettlementJournal.open_readonly):
            with self.subTest(opener=opener):
                with self.assertRaises(SettlementBindingError):
                    opener(self.path, source_id='runtime', kernel_path=self.kernel_path, timeout_seconds=_BUDGET)

    def test_settled_evidence_does_not_change_or_authorize_proof(self):
        with self.assertRaises(SettlementBindingError):
            self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        self.complete()
        expected = self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        evidence = {'execution_state': 'succeeded', 'execution_revision': 1, 'result_id': 'result'}
        self.activation._journal.settle(self.lease, 'recorded', evidence, timeout_seconds=_BUDGET)
        self.assertEqual(self.activation.inspect_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET), expected)
        self.assertEqual(self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET), expected)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE settlement_records SET payload_json='{}'")
        with self.assertRaises(SettlementConflictError):
            self.activation.inspect_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT count(*) FROM settlement_delivery_proofs').fetchone()[0], 1)

    def test_malformed_or_nonobject_settled_evidence_fails_closed(self):
        self.complete()
        self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        for evidence in ('[]', '{"x":NaN}', '{broken', ' ' * 262145):
            with self.subTest(evidence=evidence[:20]):
                with contextlib.closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE settlement_records SET state='recorded',evidence_json=?", (evidence,))
                with self.assertRaises(SettlementConflictError):
                    self.activation.inspect_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)

    def test_recorded_evidence_alone_never_authorizes_proof(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO settlement_records VALUES(?,?,?,?,?,?,'recorded',?,1,1,1)",
                       ('job', self.lease.attempt, self.lease.fence, '{}', 'result', '{}', '{"claim":"success"}'))
        with self.assertRaises(SettlementBindingError):
            self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        self.complete()
        with self.assertRaises(SettlementConflictError):
            self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT count(*) FROM settlement_delivery_proofs').fetchone()[0], 0)

    def test_runtime_recovery_recorded_evidence_replays_against_proof(self):
        from dispatcher_sdk.execution_kernel.runtime import InProcessRuntime
        self.complete()
        expected = self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT state,evidence_json FROM settlement_records').fetchone(), ('pending', '{}'))
        runtime = InProcessRuntime(str(self.kernel_path), {}, isolation_mode='thread')
        self.addCleanup(runtime.close)
        # The real existing recovery code is exercised against the v7 owner;
        # this deliberate test-only injection does not claim Runtime integration.
        runtime._settlement_journal = self.activation._journal
        reports = runtime.recover_completions(timeout_seconds=2)
        self.assertTrue(any(report.get('state') == 'recorded' for report in reports), reports)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            state, evidence = db.execute('SELECT state,evidence_json FROM settlement_records').fetchone()
        self.assertEqual(state, 'recorded')
        self.assertIn('execution_state', evidence)
        self.assertEqual(self.activation.inspect_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET), expected)
        self.assertEqual(self.activation.reconcile_committed_delivery(self.kernel, 'intent', deadline_at=time.monotonic()+_BUDGET), expected)
