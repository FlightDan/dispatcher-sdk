"""Activated diagnostics keep exact journal ownership and original deadlines."""
import contextlib
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel import settlement as module
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError, SettlementIntentActivation, SettlementJournal
from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease
from tests.test_settlement_journal import lease


class ActivationDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.kernel = SQLiteKernel(root / 'kernel'); self.addCleanup(self.kernel.close)
        source = root / 'source'
        SettlementJournal(source, source_id='source', kernel_path=self.kernel.db_path, timeout_seconds=2)
        self.binding = {'source_id': 'source', 'kernel_path': self.kernel.db_path,
                        'kernel_store_id': self.kernel._completion_clock_store_id, 'journal_incarnation_id': 'inc'}
        self.paths = []
        for version in (6, 7):
            path = root / ('v' + str(version))
            upgrade = SettlementJournal.upgrade_v4_intent_copy if version == 6 else SettlementJournal.upgrade_v4_delivery_copy
            upgrade(source, path, **self.binding, operation_id='upgrade', credential=None,
                    verify_host=lambda *_: True, timeout_seconds=5)
            self.paths.append(path)

    def _deadline(self, seconds=1):
        return time.monotonic() + (max(5, seconds) if os.name == 'nt' else seconds)

    def open(self, version):
        factory = SettlementIntentActivation.open if version == 6 else SettlementIntentActivation.open_delivery
        return factory(self.paths[version-6], **self.binding, deadline_at=self._deadline(2))

    def test_v6_and_v7_notes_inspection_and_exclusion(self):
        for version in (6, 7):
            with self.subTest(version=version):
                owner = self.open(version)
                identity = lease()
                note = owner.note(identity, 'diagnostic', {'ok': True}, note_id='fixed', deadline_at=self._deadline(1))
                self.assertEqual(owner.note(identity, 'diagnostic', {'ok': True}, note_id='fixed', deadline_at=self._deadline(1)), note)
                self.assertEqual(owner.inspect_notes(identity.execution_id, deadline_at=self._deadline(1))['notes'][0]['evidence'], {'ok': True})
                self.assertEqual(owner.inspect(identity.execution_id, deadline_at=self._deadline(1)), [])
                self.assertEqual(owner.inspect_supervisor_handoff(identity, deadline_at=self._deadline(1))['authority'], 'not_established')
                self.assertIsNone(owner.inspect_script_output(identity, deadline_at=self._deadline(1)))
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(self.paths[version-6], 'other', 'test', timeout=0): pass
                owner.close(deadline_at=self._deadline(1))
                with maintenance_lease(self.paths[version-6], 'other', 'test', timeout=5 if os.name == 'nt' else 1): pass
                with self.assertRaises(SettlementBusyError):
                    owner.inspect_notes(identity.execution_id, deadline_at=self._deadline(1))

    def test_serialization_expiry_creates_no_note_and_owner_remains_usable(self):
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        original = module._activated_json
        def slow(value, deadline, **kwargs):
            time.sleep(.06)
            return original(value, deadline, **kwargs)
        with patch.object(module, '_activated_json', side_effect=slow):
            with self.assertRaises(SettlementBusyError):
                owner.note(lease(), 'diagnostic', {'ok': True}, note_id='deadline', deadline_at=time.monotonic()+.03)
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.inspect_notes(lease().execution_id, deadline_at=self._deadline(1))['notes'], [])

    def test_inflight_note_retains_owner_through_close(self):
        owner = self.open(7)
        entered, release = threading.Event(), threading.Event()
        original = module._activated_json
        def blocked(value, deadline, **kwargs):
            entered.set()
            if not release.wait(3): raise AssertionError('release not signaled')
            return original(value, deadline, **kwargs)
        failures = []
        def write():
            try:
                with patch.object(module, '_activated_json', side_effect=blocked):
                    owner.note(lease(), 'diagnostic', {'ok': True}, note_id='inflight', deadline_at=self._deadline(3))
            except BaseException as error: failures.append(error)
        worker = threading.Thread(target=write); worker.start()
        self.assertTrue(entered.wait(2))
        try:
            with self.assertRaises(SettlementBusyError): owner.close(deadline_at=time.monotonic()+.03)
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(self.paths[1], 'other', 'test', timeout=0): pass
        finally:
            release.set(); worker.join(3)
        self.assertFalse(worker.is_alive()); self.assertEqual(failures, [])
        owner.close(deadline_at=self._deadline(2))
        with maintenance_lease(self.paths[1], 'other', 'test', timeout=5 if os.name == 'nt' else 1): pass

    def test_v7_lifecycle_private_path_remains_gated(self):
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        with self.assertRaises(module.SettlementBindingError):
            owner._journal.lifecycle_note(lease(), 'diagnostic', {}, store_id=self.kernel._completion_clock_store_id,
                                          outbox_sequence=1, timeout_seconds=1)
        self.assertEqual(owner.inspect_notes(lease().execution_id, deadline_at=self._deadline(1))['notes'], [])

    def test_v6_v7_activated_lifecycle_receipt_and_batch(self):
        from tests.test_execution_kernel_v2_sqlite import make_command
        self.kernel.submit(make_command('job'))
        identity = {'execution_id': 'job', 'attempt': 0, 'fence': 0}
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=2)
        first = self.kernel.lifecycle_append('producer', 'first', 'phase', {'value': 1})
        second = self.kernel.lifecycle_append('producer', 'second', 'phase', {'value': 2})
        store = self.kernel.kernel_store_identity()
        for version in (6, 7):
            with self.subTest(version=version):
                owner = self.open(version)
                saved = owner.lifecycle_note(identity, 'phase', {'value': 1}, store_id=store,
                    outbox_sequence=first, deadline_at=self._deadline(2))
                self.assertEqual(saved['phase'], 'phase')
                self.assertTrue(owner.lifecycle_receipt_committed(identity, 'phase', {'value': 1},
                    store_id=store, outbox_sequence=first, deadline_at=self._deadline(1)))
                event = {**identity, 'phase':'phase', 'payload':{'value':2}, 'store_id':store, 'sequence':second}
                self.assertEqual(len(owner.lifecycle_note_batch([event], deadline_at=self._deadline(2))), 1)
                self.assertTrue(owner.lifecycle_receipt_committed(identity, 'phase', {'value': 2},
                    store_id=store, outbox_sequence=second, deadline_at=self._deadline(1)))
                with self.assertRaises(module.SettlementBindingError):
                    owner.lifecycle_note(identity, 'phase', {'value': 1}, store_id='wrong',
                        outbox_sequence=first, deadline_at=self._deadline(1))
                owner.close(deadline_at=self._deadline(1))

    def test_kernel_open_interrupted_after_real_open_closes_exact_owner(self):
        from tests.test_execution_kernel_v2_sqlite import make_command
        self.kernel.submit(make_command('job'))
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=1)
        sequence = self.kernel.lifecycle_append('producer', 'event', 'phase', {'value': 1})
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        original = module.sqlite3.connect
        captured = []
        def interrupted(*args, **kwargs):
            connection = original(*args, **kwargs)
            if getattr(kwargs.get('factory'), '__name__', None) == 'OwnedConnection':
                captured.append(connection)
                raise KeyboardInterrupt('after physical open')
            return connection
        with patch.object(module.sqlite3, 'connect', side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt):
                owner.lifecycle_note({'execution_id':'job','attempt':0,'fence':0}, 'phase', {'value':1},
                    store_id=self.kernel.kernel_store_identity(), outbox_sequence=sequence, deadline_at=self._deadline(2))
        self.assertEqual(owner.state, 'open')
        self.assertEqual(len(captured), 1)
        with self.assertRaises(module.sqlite3.ProgrammingError): captured[0].execute('select 1')

    def test_ambiguous_kernel_close_retains_exact_owner_and_journal_exclusion(self):
        import subprocess
        import sys
        from tests.test_execution_kernel_v2_sqlite import make_command
        self.kernel.submit(make_command('job'))
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=1)
        seq = self.kernel.lifecycle_append('producer', 'event', 'phase', {'value': 1})
        for when in ('before', 'after'):
            with self.subTest(when=when):
                script = '''
import time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement as m
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
owner=m.SettlementIntentActivation.open_delivery(PATH, **BINDING, deadline_at=time.monotonic()+5)
base=m._ParticipatingConnection.close
captured=[]
def broken(self):
    if type(self).__name__ == 'OwnedConnection':
        captured.append(self)
        if WHEN == 'after': base(self)
        raise OSError('injected kernel close uncertainty')
    return base(self)
with patch.object(m._ParticipatingConnection, 'close', broken):
    try: owner.lifecycle_note({'execution_id':'job','attempt':0,'fence':0}, 'phase', {'value':1}, store_id=BINDING['kernel_store_id'], outbox_sequence=SEQ, deadline_at=time.monotonic()+5)
    except OSError: pass
    else: raise AssertionError('close uncertainty hidden')
assert owner.state == 'unknown'
assert captured and any(isinstance(item[1], dict) and item[1].get('connection') is captured[0] for item in m._UNKNOWN_INTENT_STORAGE_OWNERS)
try:
    with maintenance_lease(PATH, 'other', 'test', timeout=0): pass
except MaintenanceBusyError: pass
else: raise AssertionError('journal activation not retained')
'''
                prefix = f'PATH={str(self.paths[1])!r}\nBINDING={self.binding!r}\nSEQ={seq!r}\nWHEN={when!r}\n'
                result = subprocess.run([sys.executable, '-c', prefix + script], capture_output=True, text=True, timeout=8)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_lifecycle_inflight_close_retains_both_database_participants(self):
        from tests.test_execution_kernel_v2_sqlite import make_command
        self.kernel.submit(make_command('job'))
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=1)
        sequence = self.kernel.lifecycle_append('producer', 'event', 'phase', {'value':1})
        owner = self.open(7)
        entered, release = threading.Event(), threading.Event()
        original = SettlementJournal._kernel_retired_watermark
        def held(journal, *args, **kwargs):
            entered.set()
            if not release.wait(3): raise AssertionError('release not signaled')
            return original(journal, *args, **kwargs)
        errors = []
        def call():
            try:
                with patch.object(SettlementJournal, '_kernel_retired_watermark', held):
                    owner.lifecycle_note({'execution_id':'job','attempt':0,'fence':0}, 'phase', {'value':1},
                        store_id=self.binding['kernel_store_id'], outbox_sequence=sequence, deadline_at=self._deadline(3))
            except BaseException as error: errors.append(error)
        worker = threading.Thread(target=call); worker.start()
        self.assertTrue(entered.wait(2))
        try:
            with self.assertRaises(SettlementBusyError): owner.close(deadline_at=time.monotonic()+.03)
            for path in (self.paths[1], self.kernel.db_path):
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(path, 'other', 'test', timeout=0): pass
        finally:
            release.set(); worker.join(3)
        self.assertFalse(worker.is_alive()); self.assertEqual(errors, [])
        owner.close(deadline_at=self._deadline(1))
        with maintenance_lease(self.paths[1], 'other', 'test', timeout=5 if os.name == 'nt' else 1): pass

    def test_lifecycle_serialization_obeys_original_deadline(self):
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        original = module._activated_json
        def slow(value, deadline, **kwargs):
            time.sleep(.06)
            return original(value, deadline, **kwargs)
        with patch.object(module, '_activated_json', side_effect=slow):
            with self.assertRaises(SettlementBusyError):
                owner.lifecycle_note({'execution_id':'job','attempt':0,'fence':0}, 'phase', {'value':1},
                    store_id=self.binding['kernel_store_id'], outbox_sequence=1, deadline_at=time.monotonic()+.03)
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.inspect_notes('job', deadline_at=self._deadline(1))['notes'], [])

    def test_large_evidence_rejected_before_storage_for_all_activated_entrypoints(self):
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        identity = {'execution_id':'job','attempt':0,'fence':0}
        value = {'large': 'x' * (30 * 1024 * 1024)}
        operations = [
            lambda deadline: owner.note(identity, 'phase', value, note_id='big', deadline_at=deadline),
            lambda deadline: owner.lifecycle_note(identity, 'phase', value, store_id=self.binding['kernel_store_id'], outbox_sequence=1, deadline_at=deadline),
            lambda deadline: owner.lifecycle_receipt_committed(identity, 'phase', value, store_id=self.binding['kernel_store_id'], outbox_sequence=1, deadline_at=deadline),
        ]
        for operation in operations:
            with self.subTest(operation=operation):
                with self.assertRaises(ValueError): operation(self._deadline(2))
                self.assertEqual(owner.state, 'open')
                with self.assertRaises(SettlementBusyError): operation(time.monotonic()-.001)
        self.assertEqual(owner.inspect_notes('job', deadline_at=self._deadline(1))['notes'], [])

    def test_legacy_note_accepts_its_existing_larger_evidence(self):
        journal = SettlementJournal(Path(self.tmp.name)/'plain', source_id='source', kernel_path=self.kernel.db_path, timeout_seconds=2)
        receipt = journal.note(lease(), 'phase', {'large':'x' * 300000}, timeout_seconds=2)
        self.assertEqual(len(receipt['evidence']['large']), 300000)

    def test_activated_lifecycle_and_note_bound_large_identifiers(self):
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        huge = 'x' * (30 * 1024 * 1024)
        identity = {'execution_id':'job','attempt':0,'fence':0}
        cases = (
            lambda: owner.note(identity, huge, {}, note_id='a', deadline_at=self._deadline(2)),
            lambda: owner.note(identity, 'phase', {}, note_id=huge, deadline_at=self._deadline(2)),
            lambda: owner.lifecycle_note({**identity, 'execution_id':huge}, 'phase', {}, store_id=self.binding['kernel_store_id'], outbox_sequence=1, deadline_at=self._deadline(2)),
            lambda: owner.lifecycle_note(identity, 'phase', {}, store_id=huge, outbox_sequence=1, deadline_at=self._deadline(2)),
            lambda: owner.lifecycle_note_batch([{**identity, 'phase':huge, 'payload':{}, 'store_id':self.binding['kernel_store_id'], 'sequence':1}], deadline_at=self._deadline(2)),
        )
        for case in cases:
            with self.subTest(case=case):
                with self.assertRaises(ValueError): case()
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.inspect_notes('job', deadline_at=self._deadline(1))['notes'], [])

    def test_single_large_batch_head_is_exactly_readable_and_replayable(self):
        from tests.test_execution_kernel_v2_sqlite import make_command
        self.kernel.submit(make_command('job'))
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=1)
        payload = {'large': 'x' * 300000}
        sequence = self.kernel.lifecycle_append('producer', 'large-event', 'phase', payload)
        identity = {'execution_id':'job', 'attempt':0, 'fence':0}
        store = self.binding['kernel_store_id']
        owner = self.open(7); self.addCleanup(lambda: owner.close(deadline_at=self._deadline(1)))
        event = {**identity, 'phase':'phase', 'payload':payload, 'store_id':store, 'sequence':sequence}
        initial, = owner.lifecycle_note_batch([event], deadline_at=time.monotonic()+4)
        self.assertTrue(owner.lifecycle_receipt_committed(identity, 'phase', payload, store_id=store,
            outbox_sequence=sequence, deadline_at=time.monotonic()+4))
        replay = owner.lifecycle_note(identity, 'phase', payload, store_id=store,
            outbox_sequence=sequence, deadline_at=time.monotonic()+4)
        self.assertEqual(replay, initial)
        self.assertFalse(owner.lifecycle_receipt_committed(identity, 'phase', {'large': 'y' * 300000}, store_id=store,
            outbox_sequence=sequence, deadline_at=time.monotonic()+4))
        import sqlite3
        with contextlib.closing(sqlite3.connect(self.paths[1])) as connection, connection:
            self.assertEqual(connection.execute('select count(*) from settlement_lifecycle_receipts').fetchone()[0], 1)
            self.assertEqual(connection.execute('select count(*) from settlement_notes').fetchone()[0], 1)
            connection.execute('update settlement_notes set evidence_json=?', ('x' * (1024 * 1024 + 1),))
        self.assertFalse(owner.lifecycle_receipt_committed(identity, 'phase', payload, store_id=store,
            outbox_sequence=sequence, deadline_at=time.monotonic()+4))
