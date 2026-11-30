import threading
import socket
import sys
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.application import (_InvocationContext, _ObserverCleanupUnknownError,
    _InvocationCleanupUnknownError, _raise_observer_cleanup, _raise_invocation_cleanup)
from dispatcher_sdk.agents.opencode import _ReaderStreamOwner, _raise_reader_cleanup, OpenCodePrelaunchError
from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError


_RETAINED = []


class _FixtureCleanupEvidence(RuntimeError):
    def __init__(self, primary, errors, interrupt):
        super().__init__('fixture cleanup failed')
        self.primary = primary
        self.errors = errors
        self.interrupt_cause = interrupt.__cause__
        self.interrupt_context = interrupt.__context__


class InvocationWorkerOwnershipTests(unittest.TestCase):
    def test_prelaunch_requires_producer_child_and_observer_exit(self):
        identity = {'invocation_id': 'invocation', 'execution_id': 'execution',
                    'lease_id': 'lease', 'attempt': 1, 'fence': 1,
                    'effect_id': 'effect', 'deadline': 123}
        operation = {'operation_id': 'operation', **identity, 'state': 'not_launched',
                     'receipt': {'operation_id': 'operation', **identity, 'launch': 'not_launched'}}
        class Ledger:
            def for_invocation(self, invocation_id): return [operation]
        class Budget:
            def inspect(self, *args):
                return {'admission_blocked': False, 'unknown_count': 0, 'available': 1}
        class App:
            _lock = threading.RLock()
            native_ownership, budget = Ledger(), Budget()
            def _ancestors(self, row): return []
        context = _InvocationContext(App(), {'run_id': 'run'}, object())
        context._native_identity = lambda **kwargs: identity
        producer_entered, parent_release, child_entered, child_release = (threading.Event() for _ in range(4))
        observer_entered, observer_release = threading.Event(), threading.Event()
        child = threading.Thread(target=lambda: (child_entered.set(), child_release.wait(5)), daemon=True)
        def produce():
            producer_entered.set()
            parent_release.wait(5)
            context.register_worker(child)
            child.start()
        producer = threading.Thread(target=produce, daemon=True)
        observer = threading.Thread(target=lambda: (observer_entered.set(), observer_release.wait(5)), daemon=True)
        fixture = [context, producer, child, observer, parent_release, child_release, observer_release]
        _RETAINED.append(fixture)
        context.register_worker(producer)
        try:
            producer.start()
            self.assertTrue(producer_entered.wait(2))
            with self.assertRaisesRegex(RuntimeError, 'prelaunch cleanup is unknown'):
                context.verify_prelaunch_retry('operation', set())
            parent_release.set()
            self.assertTrue(child_entered.wait(2))
            producer.join(2)
            self.assertFalse(producer.is_alive())
            with self.assertRaisesRegex(RuntimeError, 'prelaunch cleanup is unknown'):
                context.verify_prelaunch_retry('operation', set())
            child_release.set()
            child.join(2)
            self.assertFalse(child.is_alive())
            context._observer = observer
            observer.start()
            self.assertTrue(observer_entered.wait(2))
            with self.assertRaisesRegex(RuntimeError, 'prelaunch cleanup is unknown'):
                context.verify_prelaunch_retry('operation', set())
            observer_release.set()
            observer.join(2)
            self.assertFalse(observer.is_alive())
            context.verify_prelaunch_retry('operation', set())
        finally:
            primary = sys.exc_info()[1]
            parent_release.set()
            child_release.set()
            observer_release.set()
            errors = []
            for thread in (producer, child, observer):
                try:
                    if thread.ident is None:
                        raise RuntimeError('fixture thread start is unconfirmed')
                    thread.join(2)
                    if thread.is_alive():
                        raise TimeoutError('fixture thread remains active')
                except BaseException as error:
                    errors.append(error)
            fixture.extend((primary, errors))
            if not errors:
                _RETAINED.remove(fixture)
            interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]

    def test_prelaunch_decision_fences_concurrent_registration(self):
        entered, release, registered, attempting = (threading.Event() for _ in range(4))
        identity = {'invocation_id': 'invocation', 'execution_id': 'execution',
                    'lease_id': 'lease', 'attempt': 1, 'fence': 1,
                    'effect_id': 'effect', 'deadline': 123}
        operation = {'operation_id': 'operation', **identity, 'state': 'not_launched',
                     'receipt': {'operation_id': 'operation', **identity, 'launch': 'not_launched'}}
        class Ledger:
            def for_invocation(self, invocation_id):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('fixture gate timed out')
                return [operation]
        class Budget:
            def inspect(self, *args):
                return {'admission_blocked': False, 'unknown_count': 0, 'available': 1}
        class App:
            _lock = threading.RLock()
            native_ownership = Ledger()
            budget = Budget()
            def _ancestors(self, row): return []
        context = _InvocationContext(App(), {'run_id': 'run'}, object())
        context._native_identity = lambda **kwargs: identity
        errors = []
        def verify():
            try:
                context.verify_prelaunch_retry('operation', set())
            except BaseException as error:
                errors.append(error)
        child = threading.Thread(target=lambda: None)
        def register():
            try:
                attempting.set()
                context.register_worker(child)
                registered.set()
            except BaseException as error:
                errors.append(error)
        verifier = threading.Thread(target=verify, daemon=True)
        registrar = threading.Thread(target=register, daemon=True)
        fixture = [context, verifier, registrar, child, release, errors]
        _RETAINED.append(fixture)
        try:
            verifier.start()
            self.assertTrue(entered.wait(2))
            registrar.start()
            self.assertTrue(attempting.wait(2))
            self.assertFalse(registered.wait(.1))
            release.set()
            verifier.join(2)
            registrar.join(2)
            self.assertFalse(verifier.is_alive())
            self.assertFalse(registrar.is_alive())
            self.assertTrue(registered.is_set())
            self.assertEqual(errors, [])
        finally:
            primary = sys.exc_info()[1]
            release.set()
            cleanup_errors = []
            for thread in (verifier, registrar):
                try:
                    if thread.ident is None:
                        raise RuntimeError('fixture thread start is unknown')
                    thread.join(2)
                    if thread.is_alive():
                        raise TimeoutError('fixture thread remains active')
                except BaseException as error:
                    cleanup_errors.append(error)
            fixture.extend((primary, cleanup_errors))
            if not cleanup_errors:
                _RETAINED.remove(fixture)
            interrupt = next((error for error in cleanup_errors if not isinstance(error, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, cleanup_errors, interrupt)
            if primary is None and cleanup_errors:
                raise cleanup_errors[0]

    def test_invocation_cleanup_preserves_both_errors_and_interrupt_priority(self):
        for body, cleanup in ((RuntimeError('body'), RuntimeError('cleanup')),
                              (RuntimeError('body'), KeyboardInterrupt('cleanup')),
                              (KeyboardInterrupt('body'), KeyboardInterrupt('cleanup'))):
            with self.subTest(body=type(body).__name__, cleanup=type(cleanup).__name__):
                prior_body, prior_cleanup = RuntimeError('body cause'), RuntimeError('cleanup cause')
                body.__cause__, cleanup.__cause__ = prior_body, prior_cleanup
                with self.assertRaises(BaseException) as caught:
                    _raise_invocation_cleanup(body, cleanup)
                selected = (body if not isinstance(body, Exception) else
                            cleanup if not isinstance(cleanup, Exception) else None)
                if selected is None:
                    self.assertIsInstance(caught.exception, _InvocationCleanupUnknownError)
                    evidence = caught.exception
                else:
                    self.assertIs(caught.exception, selected)
                    evidence = caught.exception.__cause__
                self.assertIs(evidence.body_error, body)
                self.assertIs(evidence.cleanup_error, cleanup)
                self.assertIs(evidence.body_cause, prior_body)
                self.assertIs(evidence.cleanup_cause, prior_cleanup)

    def test_sealing_rejects_late_registration(self):
        context = self.context()
        context._seal_workers()
        self.assertTrue(context.cleanup_complete())
        late = threading.Thread(target=lambda: None)
        with self.assertRaisesRegex(RuntimeError, 'registration is closed'):
            context.register_worker(late)
        self.assertEqual(context._owned_workers, [late])
        self.assertFalse(context.cleanup_complete())

    def test_live_producer_registers_child_during_drain(self):
        context = self.context()
        entered, release = threading.Event(), threading.Event()
        child_done = threading.Event()
        child = threading.Thread(target=child_done.set, daemon=True)
        def produce():
            entered.set()
            release.wait(5)
            context.register_worker(child)
            child.start()
        producer = threading.Thread(target=produce, daemon=True)
        joining = threading.Event()
        outcomes = []
        waiter = threading.Thread(target=lambda: outcomes.append(context.wait_for_cleanup(2)), daemon=True)
        fixture = [context, producer, child, waiter, release, outcomes]
        _RETAINED.append(fixture)
        context.register_worker(producer)
        try:
            producer.start()
            self.assertTrue(entered.wait(2))
            context._seal_workers()
            self.assertFalse(context.cleanup_complete())
            real_join = threading.Thread.join
            def observed_join(thread, timeout=None):
                if thread is producer and threading.current_thread() is waiter:
                    joining.set()
                return real_join(thread, timeout)
            with patch.object(threading.Thread, 'join', new=observed_join):
                waiter.start()
                self.assertTrue(joining.wait(2))
                release.set()
                self.assertTrue(child_done.wait(2))
                waiter.join(2)
                self.assertFalse(waiter.is_alive())
            producer.join(2)
            self.assertFalse(producer.is_alive())
            child.join(2)
            self.assertTrue(context.cleanup_complete())
            self.assertIn(child, context._owned_workers)
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            for worker in (producer, child, waiter):
                try:
                    if worker.ident is not None:
                        worker.join(2)
                except BaseException as error:
                    errors.append(error)
            fixture.extend([primary, errors])
            try:
                complete = all(w.ident is not None and not w.is_alive()
                               for w in (producer, child, waiter))
            except BaseException as error:
                errors.append(error)
                complete = False
            if complete and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]

    def test_producer_late_resource_blocks_cleanup(self):
        class App:
            def __init__(self):
                self._resources_lock = threading.Lock()
                self._resources = set()
        class Resource:
            cleanup_complete = False
        context = _InvocationContext(App(), {}, object())
        resource = Resource()
        entered, release, joining = threading.Event(), threading.Event(), threading.Event()
        outcomes = []
        def produce():
            entered.set()
            release.wait(5)
            context.register_resource(resource)
        producer = threading.Thread(target=produce, daemon=True)
        waiter = threading.Thread(target=lambda: outcomes.append(context.wait_for_cleanup(2)), daemon=True)
        fixture = [context, resource, producer, waiter, release, outcomes]
        _RETAINED.append(fixture)
        context.register_worker(producer)
        try:
            producer.start()
            self.assertTrue(entered.wait(2))
            context._seal_workers()
            real_join = threading.Thread.join
            def observed_join(thread, timeout=None):
                if thread is producer and threading.current_thread() is waiter:
                    joining.set()
                return real_join(thread, timeout)
            with patch.object(threading.Thread, 'join', new=observed_join):
                waiter.start()
                self.assertTrue(joining.wait(2))
                release.set()
                waiter.join(2)
                self.assertFalse(waiter.is_alive())
            producer.join(2)
            self.assertFalse(producer.is_alive())
            self.assertEqual(outcomes, [False])
            self.assertIn(resource, context._owned_resources)
            self.assertFalse(context.cleanup_complete())
            resource.cleanup_complete = True
            self.assertTrue(context.cleanup_complete())
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            for worker in (producer, waiter):
                try:
                    if worker.ident is not None:
                        worker.join(2)
                except BaseException as error:
                    errors.append(error)
            fixture.extend([primary, errors])
            try:
                done = all(w.ident is not None and not w.is_alive() for w in (producer, waiter))
            except BaseException as error:
                errors.append(error)
                done = False
            if done and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]

    def test_thread_subclass_cannot_spoof_completion(self):
        class Spoof(threading.Thread):
            def join(self, timeout=None): pass
            def is_alive(self): return False
        context = self.context()
        worker = Spoof()
        context.register_worker(worker)
        context._seal_workers()
        self.assertFalse(context.cleanup_complete())

    def test_reader_observation_failure_is_sticky(self):
        entered = threading.Event()
        worker = threading.Thread(target=entered.set)
        worker._agent_entered = entered
        worker.start()
        worker.join(2)
        class Stream:
            def close(self):
                raise AssertionError('must not close on unknown observation')
        owner = _ReaderStreamOwner(worker, Stream())
        failure = RuntimeError('observation failed')
        with patch.object(threading.Thread, 'is_alive', side_effect=failure):
            with self.assertRaises(RuntimeError) as caught:
                owner.close()
        self.assertIs(caught.exception, failure)
        with self.assertRaises(RuntimeError) as caught:
            owner.close()
        self.assertIs(caught.exception.__cause__, failure)
        self.assertFalse(owner.cleanup_complete)

    def test_real_reader_keeps_stream_open_until_thread_exits(self):
        read_socket, write_socket = socket.socketpair()
        stream = read_socket.makefile('rb')
        entered = threading.Event()
        def read():
            entered.set()
            stream.read(1)
        worker = threading.Thread(target=read, daemon=True)
        worker._agent_entered = entered
        owner = _ReaderStreamOwner(worker, stream)
        fixture = [owner, worker, read_socket, write_socket]
        _RETAINED.append(fixture)
        try:
            worker.start()
            self.assertTrue(entered.wait(2))
            with self.assertRaises(RuntimeError):
                owner.close()
            self.assertFalse(stream.closed)
            self.assertFalse(owner.cleanup_complete)
            write_socket.sendall(b'x')
            worker.join(2)
            self.assertFalse(worker.is_alive())
            owner.close()
            self.assertTrue(owner.cleanup_complete)
            self.assertTrue(stream.closed)
        finally:
            primary = sys.exc_info()[1]
            errors = []
            def attempt(action):
                try:
                    action()
                except BaseException as exc:
                    errors.append(exc)
            attempt(write_socket.close)
            if worker.ident is not None:
                attempt(lambda: worker.join(2))
            try:
                finished = worker.ident is not None and not worker.is_alive()
            except BaseException as exc:
                errors.append(exc)
                finished = False
            try:
                owner_complete = owner.cleanup_complete
            except BaseException as exc:
                errors.append(exc)
                owner_complete = False
            if finished and owner_complete:
                attempt(read_socket.close)
                if not errors:
                    _RETAINED.remove(fixture)
            fixture.extend([primary, errors])
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]

    def test_observer_and_reader_errors_preserve_both_and_interrupt_priority(self):
        body = RuntimeError('body')
        join = RuntimeError('join')
        diagnostic = KeyboardInterrupt('diagnostic')
        with self.assertRaises(KeyboardInterrupt) as caught:
            _raise_observer_cleanup(body, join, diagnostic)
        self.assertIs(caught.exception, diagnostic)
        self.assertIs(caught.exception.__cause__.body_error, body)
        self.assertIs(caught.exception.__cause__.join_error, join)
        self.assertIs(caught.exception.__cause__.diagnostic_error, diagnostic)
        cleanup = RuntimeError('reader cleanup')
        with self.assertRaises(NativeCleanupUnknownError) as caught:
            _raise_reader_cleanup(body, cleanup)
        self.assertIs(caught.exception.__cause__.body_error, body)
        self.assertIs(caught.exception.__cause__.cleanup_error, cleanup)

    def test_observer_prelaunch_shaped_start_error_is_never_retryable(self):
        failure = OpenCodePrelaunchError('operation', True)
        with self.assertRaises(_ObserverCleanupUnknownError) as caught:
            _raise_observer_cleanup(failure, None, None)
        self.assertIs(caught.exception.body_error, failure)

    def context(self):
        return _InvocationContext(object(), {}, object())

    def test_unstarted_legacy_worker_is_unknown(self):
        context = self.context()
        worker = threading.Thread(target=lambda: None)
        context.register_worker(worker)
        context._seal_workers()
        self.assertFalse(context.cleanup_complete())
        self.assertIs(context._owned_workers[0], worker)
        # Fixture owns the exact thread and knows no start was attempted.
        worker.start()
        worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertTrue(context.cleanup_complete())

    def test_entered_observer_remains_owned_until_exact_exit(self):
        context = self.context()
        entered, release = threading.Event(), threading.Event()
        def observe():
            entered.set()
            release.wait(5)
        observer = threading.Thread(target=observe, daemon=True)
        observer._agent_entered = entered
        context._observer = observer
        context._seal_workers()
        fixture = [context, observer, release]
        _RETAINED.append(fixture)
        try:
            observer.start()
            self.assertTrue(entered.wait(2))
            self.assertFalse(context.cleanup_complete())
            release.set()
            observer.join(2)
            self.assertFalse(observer.is_alive())
            self.assertTrue(context.cleanup_complete())
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            try:
                if observer.ident is not None:
                    observer.join(2)
                finished = observer.ident is not None and not observer.is_alive()
            except BaseException as error:
                errors.append(error)
                finished = False
            fixture.extend([primary, errors])
            if finished and not errors:
                _RETAINED.remove(fixture)
            interrupt = next ( (e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]

    def test_join_failure_is_sticky_and_retains_exact_error(self):
        context = self.context()
        worker = threading.Thread(target=lambda: None)
        context.register_worker(worker)
        context._seal_workers()
        worker.start()
        worker.join(2)
        failure = RuntimeError('join outcome unknown')
        with patch.object(threading.Thread, 'join', side_effect=failure):
            self.assertFalse(context.cleanup_complete())
        self.assertIs(context._worker_join_errors[worker], failure)
        self.assertFalse(context.cleanup_complete())

    def test_launched_then_start_raises_keeps_worker_until_exit(self):
        context = self.context()
        entered, release = threading.Event(), threading.Event()
        def work():
            entered.set()
            release.wait(5)
        worker = threading.Thread(target=work, daemon=True)
        worker._agent_entered = entered
        context.register_worker(worker)
        context._seal_workers()
        original = threading.Thread.start
        failure = RuntimeError('start returned unknown')
        def start(thread):
            original(thread)
            raise failure
        fixture = [context, worker, release]
        _RETAINED.append(fixture)
        try:
            with patch.object(threading.Thread, 'start', new=start):
                with self.assertRaises(RuntimeError) as caught:
                    worker.start()
            self.assertIs(caught.exception, failure)
            self.assertTrue(entered.wait(2))
            self.assertFalse(context.cleanup_complete())
            release.set()
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertTrue(context.cleanup_complete())
        finally:
            primary = sys.exc_info()[1]
            errors = []
            release.set()
            try:
                if worker.ident is not None:
                    worker.join(2)
                finished = worker.ident is not None and not worker.is_alive()
            except BaseException as error:
                errors.append(error)
                finished = False
            fixture.extend([primary, errors])
            if finished and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _FixtureCleanupEvidence(primary, errors, interrupt)
            if primary is None and errors:
                raise errors[0]
