"""Only exact refused-and-closed participation can preserve activation health."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk import maintenance
from dispatcher_sdk.execution_kernel import settlement
from tests import test_settlement_activation_diagnostics as diagnostics


class ParticipationCleanupReceiptTests(unittest.TestCase):
    def test_actual_exclusive_lock_refusal_has_exact_closed_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'database'
            path.touch()
            receipt = maintenance._ParticipationCleanupReceipt()
            with maintenance.maintenance_lease(path, 'test', 'refusal', timeout=1):
                with self.assertRaises(maintenance.MaintenanceBusyError) as caught:
                    with maintenance.storage_participant(path, timeout=.01, _cleanup_receipt=receipt):
                        self.fail('exclusive lock was bypassed')
            self.assertIs(receipt.refusal, caught.exception)
            with maintenance.storage_participant(path, timeout=.1):
                pass

    def test_close_failure_has_no_refusal_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = maintenance._ParticipationCleanupReceipt()
            original = os.close
            open_lock = maintenance._open_lock_file
            owned = [None]
            def opened(*args, **kwargs):
                descriptor = open_lock(*args, **kwargs)
                owned[0] = descriptor
                return descriptor
            failure = OSError('close outcome unknown')
            def close(descriptor):
                original(descriptor)
                if descriptor == owned[0]:
                    raise failure
            with patch.object(maintenance, '_open_lock_file', opened), patch.object(maintenance, '_try_lock', return_value=False), patch.object(maintenance.os, 'close', close):
                with self.assertRaises(OSError) as caught:
                    with maintenance.storage_participant(Path(directory)/'database', _cleanup_receipt=receipt):
                        self.fail('refused participant entered')
            self.assertIs(caught.exception, failure)
            self.assertIsNone(receipt.refusal)
            self.assertTrue(failure.storage_participation_close_unknown)

    def test_interruption_even_after_acquisition_has_no_refusal_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = maintenance._ParticipationCleanupReceipt()
            acquire = maintenance._acquire
            def interrupted(*args, **kwargs):
                acquire(*args, **kwargs)
                raise KeyboardInterrupt('after native lock')
            with patch.object(maintenance, '_acquire', interrupted):
                with self.assertRaises(KeyboardInterrupt):
                    with maintenance.storage_participant(Path(directory)/'database', _cleanup_receipt=receipt):
                        self.fail('interrupted participant entered')
            self.assertIsNone(receipt.refusal)


class ActivationRefusalReceiptTests(unittest.TestCase):
    setUp = diagnostics.ActivationDiagnosticTests.setUp
    open = diagnostics.ActivationDiagnosticTests.open

    def test_confirmed_refusal_does_not_poison_journal_activation(self):
        owner = self.open(7)
        self.addCleanup(lambda: owner.close(deadline_at=diagnostics._deadline(1)))
        from tests.test_settlement_journal import lease
        with patch.object(maintenance, '_try_lock', return_value=False):
            with self.assertRaises(maintenance.MaintenanceBusyError):
                owner.note(lease(), 'refused', {}, note_id='refused', deadline_at=time.monotonic()+.02)
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.note(lease(), 'after', {}, note_id='after', deadline_at=diagnostics._deadline(1))['phase'], 'after')

    def test_confirmed_refusal_without_evidence_does_not_retain_closed_owner(self):
        before = list(settlement._UNKNOWN_INTENT_STORAGE_OWNERS)
        with patch.object(maintenance, '_try_lock', return_value=False):
            with self.assertRaises(maintenance.MaintenanceBusyError):
                settlement._open_intent_connection(str(self.paths[1]), 'ro', time.monotonic()+.02)
        self.assertEqual(settlement._UNKNOWN_INTENT_STORAGE_OWNERS, before)

    def test_expiry_before_commit_attempt_keeps_clean_activation_usable(self):
        owner = self.open(7)
        self.addCleanup(lambda: owner.close(deadline_at=diagnostics._deadline(1)))
        from tests.test_settlement_journal import lease
        original = settlement.retry_sqlite_admission
        intercepted, native_calls = [], []
        def expire_commit(operation, **kwargs):
            if getattr(operation, '__name__', '') != 'commit':
                return original(operation, **kwargs)
            intercepted.append(kwargs['deadline'])
            def observed():
                native_calls.append(True)
                return operation()
            with patch.object(settlement.time, 'monotonic', return_value=kwargs['deadline']):
                return original(observed, **kwargs)
        with patch.object(settlement, 'retry_sqlite_admission', expire_commit):
            with self.assertRaises(settlement.SettlementBusyError):
                owner.note(lease(), 'uncommitted', {}, note_id='uncommitted', deadline_at=diagnostics._deadline(1))
        self.assertEqual(len(intercepted), 1)
        self.assertEqual(native_calls, [])
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.inspect_notes(lease().execution_id, deadline_at=diagnostics._deadline(1))['notes'], [])
        self.assertEqual(owner.note(lease(), 'after', {}, note_id='after', deadline_at=diagnostics._deadline(1))['phase'], 'after')

    def test_interrupt_after_native_commit_retains_unknown_activation(self):
        code = """
import time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement
from dispatcher_sdk.storage_connection import _ParticipatingConnection
from tests.test_settlement_journal import lease
assert settlement.__file__ == EXPECTED_MODULE, settlement.__file__
owner = settlement.SettlementIntentActivation.open_delivery(PATH, **BINDING, deadline_at=time.monotonic()+5)
original = _ParticipatingConnection.commit
calls = []
interrupted = KeyboardInterrupt('native commit returned before interruption')
def commit(connection):
    result = original(connection)
    calls.append(result)
    raise interrupted
with patch.object(_ParticipatingConnection, 'commit', commit, create=True):
    try:
        owner.note(lease(), 'committed', {}, note_id='committed', deadline_at=time.monotonic()+5)
    except KeyboardInterrupt as error:
        assert error is interrupted
    else:
        raise AssertionError('interrupt was hidden')
assert len(calls) == 1
assert owner.state == 'unknown', owner.state
try:
    owner.close(deadline_at=time.monotonic()+.1)
except settlement.SettlementBusyError:
    pass
else:
    raise AssertionError('unknown commit released activation')
"""
        prefix = ('import sys\nsys.path.insert(0, ' + repr(str(Path(__file__).resolve().parent.parent)) + ')\n'
                  + 'PATH=' + repr(str(self.paths[1])) + '\nBINDING=' + repr(self.binding)
                  + '\nEXPECTED_MODULE=' + repr(settlement.__file__) + '\n')
        result = subprocess.run([sys.executable, '-c', prefix+code], capture_output=True, text=True, timeout=10 if os.name == 'nt' else 5)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_confirmed_kernel_participant_refusal_is_clean(self):
        owner = self.open(7)
        self.addCleanup(lambda: owner.close(deadline_at=diagnostics._deadline(1)))
        evidence = settlement._IntentOperationEvidence()
        with patch.object(maintenance, '_try_lock', return_value=False):
            with self.assertRaises(maintenance.MaintenanceBusyError):
                with owner._journal._activated_kernel_lifecycle_connection('rw', time.monotonic()+.02, evidence):
                    self.fail('refused participant entered')
        self.assertTrue(evidence.clean)
        self.assertFalse(evidence.commit_uncertain)

    def test_deadline_elapsed_at_commit_or_busy_rollback_keeps_activation_open(self):
        import sqlite3
        from dispatcher_sdk.storage_connection import _ParticipatingConnection
        from tests.test_settlement_journal import lease

        owner = self.open(7)
        self.addCleanup(lambda: owner.close(deadline_at=diagnostics._deadline(1)))
        original_commit = _ParticipatingConnection.commit
        target_deadline = time.monotonic() + (0.6 if os.name == 'nt' else 0.2)

        def commit_after_deadline(connection):
            wait_for = target_deadline - time.monotonic() + 0.02
            if wait_for > 0:
                time.sleep(wait_for)
            return original_commit(connection)

        with patch.object(_ParticipatingConnection, 'commit', commit_after_deadline, create=True):
            with self.assertRaises(settlement.SettlementBusyError):
                owner.note(lease(), 'late-commit', {}, note_id='late-commit', deadline_at=target_deadline)
        self.assertEqual(owner.state, 'open')
        notes = owner.inspect_notes(lease().execution_id, deadline_at=diagnostics._deadline(1))['notes']
        self.assertEqual([n['phase'] for n in notes], ['late-commit'])
        self.assertEqual(
            owner.note(lease(), 'after-late', {}, note_id='after-late', deadline_at=diagnostics._deadline(1))['phase'],
            'after-late',
        )

        def busy_commit(connection):
            self.assertTrue(connection.in_transaction)
            raise sqlite3.OperationalError('database is locked')

        with patch.object(_ParticipatingConnection, 'commit', busy_commit, create=True):
            with self.assertRaises(settlement.SettlementBusyError):
                owner.note(lease(), 'busy-rollback', {}, note_id='busy-rollback', deadline_at=time.monotonic() + 0.08)
        self.assertEqual(owner.state, 'open')
        notes = owner.inspect_notes(lease().execution_id, deadline_at=diagnostics._deadline(1))['notes']
        self.assertEqual([n['phase'] for n in notes], ['late-commit', 'after-late'])
        self.assertEqual(
            owner.note(lease(), 'after-busy', {}, note_id='after-busy', deadline_at=diagnostics._deadline(1))['phase'],
            'after-busy',
        )
