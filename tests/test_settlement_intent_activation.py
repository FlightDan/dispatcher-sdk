"""Bounded v6 activation ownership, independent of Runtime integration."""
import os
import inspect
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from dataclasses import replace
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import settlement as module
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError, SettlementIntentActivation, SettlementJournal
from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease
from tests.test_settlement_journal import lease


class IntentActivationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self._setup_failed = False
        self.addCleanup(lambda: None if self._setup_failed else self.temp.cleanup())
        root = Path(self.temp.name)
        self.path, self.kernel = root / 'intent', root / 'kernel'
        started = time.monotonic()
        stage = 'create_kernel_placeholder'
        timings = {}
        try:
            self.kernel.touch()
            source = root / 'legacy'
            stage = 'source_journal_initialization'
            before = time.monotonic()
            SettlementJournal(source, source_id='source', kernel_path=self.kernel)
            timings[stage] = time.monotonic() - before
            self.binding = dict(source_id='source', kernel_path=self.kernel,
                                kernel_store_id='kernel-id', journal_incarnation_id='incarnation')
            stage = 'intent_upgrade'
            before = time.monotonic()
            SettlementJournal.upgrade_v4_intent_copy(source, self.path, **self.binding,
                operation_id='upgrade', credential=None, verify_host=lambda *_: True, timeout_seconds=5)
        except BaseException as error:
            self._setup_failed = True
            self.temp._finalizer.detach()
            try:
                (root / 'setup-failure.json').write_text(json.dumps({
                    'test': self.id(), 'python': sys.executable, 'stage': stage,
                    'seconds': time.monotonic() - started, 'completed_stages': timings,
                    'error_type': type(error).__name__, 'traceback': traceback.format_exc(),
                    'original_timeouts_unchanged': True,
                }, indent=2))
                print('intent_activation_setup_failure=' + str(root), flush=True)
            except BaseException as evidence_error:
                error.setup_evidence_error = evidence_error
            raise

    def open(self):
        return SettlementIntentActivation.open(self.path, **self.binding,
            deadline_at=time.monotonic() + (10 if os.name == 'nt' else 3))

    def test_operations_keep_participation_until_confirmed_close(self):
        owner = self.open()
        self.assertEqual(owner.state, 'open')
        first = owner.record_preentry_intent('intent', lease(), deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.inspect_preentry_intent('intent', deadline_at=time.monotonic() + 5), first)
        with self.assertRaises(MaintenanceBusyError):
            with maintenance_lease(self.path, 'other', 'test'):
                pass
        owner.close(deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'closed')
        with maintenance_lease(self.path, 'other', 'test'):
            pass
        with self.assertRaises(SettlementBusyError):
            owner.inspect_preentry_intent('intent', deadline_at=time.monotonic() + 5)

    def test_clean_validation_and_conflict_errors_allow_retry_and_close(self):
        owner = self.open()
        with self.assertRaises(ValueError):
            owner.inspect_preentry_intent('', deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'open')
        first = owner.record_preentry_intent('intent', lease(), deadline_at=time.monotonic() + 5)
        with self.assertRaises(module.SettlementConflictError):
            owner.record_preentry_intent('intent', replace(lease(), owner='other'), deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'open')
        self.assertEqual(owner.inspect_preentry_intent('intent', deadline_at=time.monotonic() + 5), first)
        owner.close(deadline_at=time.monotonic() + 5)
        with maintenance_lease(self.path, 'other', 'clean-error'):
            pass

    def test_wrong_binding_cleans_unreturned_owner(self):
        before = set(module._INTENT_ACTIVATIONS)
        with self.assertRaises(module.SettlementBindingError):
            SettlementIntentActivation.open(self.path, **{**self.binding, 'journal_incarnation_id': 'wrong'},
                                            deadline_at=time.monotonic() + 5)
        self.assertEqual(set(module._INTENT_ACTIVATIONS), before)
        with maintenance_lease(self.path, 'other', 'clean-binding-error'):
            pass
        owner = self.open()
        owner.close(deadline_at=time.monotonic() + 5)

    def test_expired_open_still_starts_confirmed_clean_release(self):
        original = SettlementJournal._validate
        def slow_validate(journal, connection):
            time.sleep(.08)
            return original(journal, connection)
        with patch.object(SettlementJournal, '_validate', slow_validate):
            with self.assertRaises((SettlementBusyError, module.SettlementBindingError)):
                SettlementIntentActivation.open(self.path,
                    **{**self.binding, 'journal_incarnation_id': 'wrong'},
                    deadline_at=time.monotonic() + .03)
        with maintenance_lease(self.path, 'other', 'cleanup', timeout=5):
            pass

    def test_ambiguous_commit_keeps_owner_and_exclusion(self):
        code = '''
import time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement as m
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
from tests.test_settlement_journal import lease
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
original=m.retry_sqlite_admission
def interrupted(operation, **kwargs):
    result=original(operation, **kwargs)
    if kwargs.get("transaction_retained") is not None: raise TimeoutError("commit acknowledgement lost")
    return result
with patch.object(m, "retry_sqlite_admission", side_effect=interrupted):
    try: owner.record_preentry_intent("i", lease(), deadline_at=time.monotonic()+5)
    except TimeoutError: pass
    else: raise AssertionError("commit ambiguity hidden")
assert owner.state == "unknown" and owner in m._INTENT_ACTIVATIONS
try:
    with maintenance_lease(PATH, "other", "test"): pass
except MaintenanceBusyError: pass
else: raise AssertionError("ambiguous commit released owner")
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_binding_error_with_unconfirmed_inner_close_retains_owner(self):
        code = '''
import time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement as m
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
with patch.object(m, "_close_intent_connection", side_effect=OSError("unknown close")):
    try: m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="wrong", deadline_at=time.monotonic()+5)
    except OSError: pass
    else: raise AssertionError("unknown close hidden")
assert len(m._INTENT_ACTIVATIONS)==1
assert next(iter(m._INTENT_ACTIVATIONS)).state == "unknown"
try:
    with maintenance_lease(PATH, "other", "test"): pass
except MaintenanceBusyError: pass
else: raise AssertionError("uncertain close released owner")
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_close_stops_new_operations_and_waits_for_existing_operation(self):
        owner = self.open()
        entered, release = threading.Event(), threading.Event()
        original = SettlementJournal._read_preentry_intent
        errors = []
        def gated(*args):
            entered.set()
            if not release.wait(10 if os.name == 'nt' else 3):
                raise AssertionError('worker gate timed out')
            return original(*args)
        def work():
            try:
                owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5)
            except BaseException as error:
                errors.append(error)
        with patch.object(SettlementJournal, '_read_preentry_intent', side_effect=gated):
            worker = threading.Thread(target=work)
            worker.start()
            try:
                self.assertTrue(entered.wait(5 if os.name == 'nt' else 1))
                with self.assertRaises(SettlementBusyError):
                    owner.close(deadline_at=time.monotonic() + .05)
                self.assertEqual(owner.state, 'closing')
                with self.assertRaises(SettlementBusyError):
                    owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5)
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(self.path, 'other', 'test'):
                        pass
            finally:
                release.set()
                worker.join(10 if os.name == 'nt' else 3)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        owner.close(deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'closed')

    def test_interrupt_at_admission_handoff_releases_ticket(self):
        owner = self.open()
        lines, first = inspect.getsourcelines(SettlementIntentActivation._operation)
        offset = next(i for i, line in enumerate(lines)
                      if 'remaining = self._remaining(deadline_at)' in line
                      and i and 'self._condition.release()' in lines[i - 1])
        target = first + offset
        def tracer(frame, event, arg):
            if frame.f_code is SettlementIntentActivation._operation.__code__ and event == 'line' and frame.f_lineno == target:
                sys.settrace(None)
                raise KeyboardInterrupt('admission handoff')
            return tracer
        sys.settrace(tracer)
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'admission handoff'):
                owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5)
        finally:
            sys.settrace(None)
        self.assertEqual(owner.state, 'open')
        self.assertEqual(len(owner._tickets), 0)
        owner.close(deadline_at=time.monotonic() + 5)
        with maintenance_lease(self.path, 'other', 'after-interruption'):
            pass

    def test_interrupt_after_condition_acquisition_releases_condition(self):
        owner = self.open()
        lines, first = inspect.getsourcelines(SettlementIntentActivation._operation)
        target = first + next(i for i, line in enumerate(lines) if 'if not acquired:' in line)
        def tracer(frame, event, arg):
            if frame.f_code is SettlementIntentActivation._operation.__code__ and event == 'line' and frame.f_lineno == target:
                sys.settrace(None)
                raise KeyboardInterrupt('condition handoff')
            return tracer
        sys.settrace(tracer)
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'condition handoff'):
                owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5)
        finally:
            sys.settrace(None)
        errors = []
        def close():
            try:
                owner.close(deadline_at=time.monotonic() + 5)
            except BaseException as error:
                errors.append(error)
        worker = threading.Thread(target=close)
        worker.start()
        worker.join(5 if os.name == 'nt' else 2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        with maintenance_lease(self.path, 'other', 'after-condition-interruption'):
            pass

    def test_reentrant_close_times_out_without_losing_operation_ticket(self):
        owner = self.open()
        original = SettlementJournal._read_preentry_intent
        def close_from_operation(*args):
            with self.assertRaises(SettlementBusyError):
                owner.close(deadline_at=time.monotonic() + .03)
            return original(*args)
        with patch.object(SettlementJournal, '_read_preentry_intent', side_effect=close_from_operation):
            self.assertIsNone(owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5))
        self.assertEqual(owner.state, 'closing')
        owner.close(deadline_at=time.monotonic() + 5)
        with maintenance_lease(self.path, 'other', 'after-reentrant-close'):
            pass

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires fork')
    def test_child_cannot_use_inherited_owner(self):
        owner = self.open()
        child = os.fork()
        if child == 0:
            try:
                owner.inspect_preentry_intent('absent', deadline_at=time.monotonic() + 5)
            except module.SettlementBindingError:
                os._exit(0)
            os._exit(1)
        _, status = os.waitpid(child, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        owner.close(deadline_at=time.monotonic() + 5)

    def test_original_deadline_includes_serialization(self):
        # Run uncertain-owner case in a separate process so its deliberately
        # retained lock and resources end with that process.
        code = '''
import time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement as m
from tests.test_settlement_journal import lease
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
original=m._json
def slow(value):
    time.sleep(.12)
    return original(value)
with patch.object(m, "_json", slow):
    try: owner.record_preentry_intent("late", lease(), deadline_at=time.monotonic()+.03)
    except m.SettlementBusyError: pass
    else: raise AssertionError("expired operation succeeded")
assert owner.state == "open"
owner.close(deadline_at=time.monotonic()+5)
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        journal = SettlementJournal.open_intents(self.path, **self.binding, timeout_seconds=5)
        self.assertIsNone(journal.inspect_preentry_intent('late', timeout_seconds=5))

    def test_failed_inflight_operation_keeps_owner_unknown_during_close(self):
        code = '''
import threading, time
from unittest.mock import patch
from dispatcher_sdk.execution_kernel import settlement as m
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
entered, release = threading.Event(), threading.Event()
def fail(*args):
    entered.set(); release.wait(5); raise RuntimeError("uncertain")
def fail_close(connection):
    raise OSError("unconfirmed physical close")
def work():
    try: owner.inspect_preentry_intent("x", deadline_at=time.monotonic()+5)
    except OSError: pass
with patch.object(m.SettlementJournal, "_read_preentry_intent", side_effect=fail), patch.object(m, "_close_intent_connection", side_effect=fail_close):
    t=threading.Thread(target=work); t.start(); assert entered.wait(5)
    def unblock():
        time.sleep(.05); release.set()
    u=threading.Thread(target=unblock); u.start()
    try: owner.close(deadline_at=time.monotonic()+5)
    except m.SettlementBusyError: pass
    else: raise AssertionError("unknown operation released activation")
    t.join(5); u.join(5)
assert owner.state == "unknown"
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
try:
    with maintenance_lease(PATH, "other", "test"): pass
except MaintenanceBusyError: pass
else: raise AssertionError("unknown owner lost its lock")
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_replaced_physical_journal_fails_closed(self):
        code = '''
import os,time
from dispatcher_sdk.execution_kernel import settlement as m
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
os.rename(PATH, PATH+".old")
open(PATH, "wb").close()
try: owner.inspect_preentry_intent("x", deadline_at=time.monotonic()+5)
except m.SettlementBusyError: pass
else: raise AssertionError("replacement was accepted")
assert owner.state == "unknown"
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_interrupted_activation_close_is_retained_as_unknown(self):
        for after in (False, True):
            with self.subTest(after_close=after):
                code = '''
import time
from dispatcher_sdk.execution_kernel import settlement as m
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
real=owner._participant
class Failing:
    def __exit__(self,*args):
        if AFTER: real.__exit__(*args)
        raise OSError("unknown close")
owner._participant=Failing()
try: owner.close(deadline_at=time.monotonic()+5)
except m.SettlementBusyError as error: assert isinstance(error.__cause__, OSError)
else: raise AssertionError("close error hidden")
assert owner.state == "unknown" and owner in m._INTENT_ACTIVATIONS
try: owner.close(deadline_at=time.monotonic()+5)
except m.SettlementBusyError: pass
else: raise AssertionError("uncertain close retried")
try:
    with maintenance_lease(PATH, "other", "test"): acquired=True
except MaintenanceBusyError: acquired=False
assert acquired == AFTER
'''
                code = ('PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) +
                        '\nAFTER=' + repr(after) + '\n' + code)
                completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                           timeout=20 if os.name == 'nt' else 5)
                self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_release_start_interruption_remains_owned_unknown(self):
        code = '''
import inspect,sys,time
from dispatcher_sdk.execution_kernel import settlement as m
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError
owner=m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
lines, first=inspect.getsourcelines(m.SettlementIntentActivation._start_release_locked)
target=first+next(i for i,line in enumerate(lines) if "worker = threading.Thread" in line)
def trace(frame,event,arg):
    if frame.f_code is m.SettlementIntentActivation._start_release_locked.__code__ and event == "line" and frame.f_lineno == target:
        sys.settrace(None); raise KeyboardInterrupt("release handoff")
    return trace
sys.settrace(trace)
try:
    try: owner.close(deadline_at=time.monotonic()+5)
    except KeyboardInterrupt as error: assert str(error)=="release handoff"
    else: raise AssertionError("interruption hidden")
finally: sys.settrace(None)
assert owner.state == "unknown" and owner in m._INTENT_ACTIVATIONS
try:
    with maintenance_lease(PATH, "other", "test"): pass
except MaintenanceBusyError: pass
else: raise AssertionError("uncertain release lost its owner")
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_missing_journal_is_not_recreated(self):
        code = '''
import os,time
from dispatcher_sdk.execution_kernel import settlement as m
os.unlink(PATH)
try:
    m.SettlementIntentActivation.open(PATH, source_id="source", kernel_path=KERNEL, kernel_store_id="kernel-id", journal_incarnation_id="incarnation", deadline_at=time.monotonic()+5)
except FileNotFoundError: pass
else: raise AssertionError("missing journal accepted")
assert not os.path.exists(PATH)
'''
        code = 'PATH=' + repr(str(self.path)) + '\nKERNEL=' + repr(str(self.kernel)) + '\n' + code
        completed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                   timeout=20 if os.name == 'nt' else 5)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_blocked_close_respects_deadline_and_retains_owner(self):
        owner = self.open()
        entered, release = threading.Event(), threading.Event()
        real = owner._participant
        class Gate:
            def __exit__(self, *args):
                entered.set()
                if not release.wait(10 if os.name == 'nt' else 3):
                    raise TimeoutError('close gate timed out')
                return real.__exit__(*args)
        owner._participant = Gate()
        try:
            started = time.monotonic()
            with self.assertRaises(SettlementBusyError):
                owner.close(deadline_at=started + .05)
            self.assertLess(time.monotonic() - started, 2 if os.name == 'nt' else 1)
            self.assertTrue(entered.is_set())
            self.assertEqual(owner.state, 'closing')
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(self.path, 'other', 'test'):
                    pass
        finally:
            release.set()
        owner.close(deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'closed')

    def test_delayed_close_worker_start_is_not_a_hard_timeout(self):
        owner = self.open()
        start = threading.Thread.start
        def delayed(thread):
            time.sleep(.12)
            return start(thread)
        started = time.monotonic()
        with patch.object(threading.Thread, 'start', delayed):
            with self.assertRaises(SettlementBusyError):
                owner.close(deadline_at=started + .03)
        self.assertGreaterEqual(time.monotonic() - started, .1)
        # The worker is either closing or has confirmed release. A retry is
        # only a wait for that exact worker, never a second physical close.
        owner.close(deadline_at=time.monotonic() + 5)
        self.assertEqual(owner.state, 'closed')
