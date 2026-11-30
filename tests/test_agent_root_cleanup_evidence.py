"""Root admission preserves exact errors and reports unresolved cleanup."""

from pathlib import Path
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import _RootSubmissionCleanupError
from dispatcher_sdk.agents.store import AgentStore, _TransactionCleanupEvidence
from dispatcher_sdk.execution_kernel.host import RuntimeHost


class _Gate:
    """An isolated host gate: no worker or background thread is started."""
    def __init__(self, begin_error=None, end_error=None):
        self.begin_error = begin_error
        self.end_error = end_error
        self.owner = object()
        self.begins = []
        self.ends = []

    def _begin_root_commit(self, identity=None, *, _attempt=None):
        self.begins.append(identity)
        if self.begin_error is not None:
            raise self.begin_error
        return self.owner

    def _end_root_commit(self, owner, *, complete):
        self.ends.append((owner, complete))
        if self.end_error is not None:
            raise self.end_error

    def _ack_root_commit(self, owner, *, _attempt=None):
        pass


class RootTransactionEvidenceTests(unittest.TestCase):
    def _store(self, directory):
        store = object.__new__(AgentStore)
        store.path = Path(directory) / 'fixture.sqlite'
        db = sqlite3.connect(store.path)
        try:
            db.execute('CREATE TABLE fixture(value TEXT)')
            db.commit()
        finally:
            db.close()
        return store

    def _connection_patch(self, *, commit_error=None, rollback_error=None, close_error=None,
                          setup_error=None, connections=None):
        original = sqlite3.connect
        class FaultConnection(sqlite3.Connection):
            def execute(self, sql, *args):
                result = super().execute(sql, *args)
                if setup_error is not None and sql == 'PRAGMA synchronous=FULL':
                    raise setup_error
                return result

            def commit(self):
                if commit_error is not None:
                    raise commit_error
                return super().commit()

            def rollback(self):
                # Complete the physical cleanup before reporting its uncertain
                # outcome so this isolated fixture does not leak a connection.
                super().rollback()
                if rollback_error is not None:
                    raise rollback_error

            def close(self):
                super().close()
                if close_error is not None:
                    raise close_error

        def connect(*args, **kwargs):
            kwargs['factory'] = FaultConnection
            db = original(*args, **kwargs)
            if connections is not None:
                connections.append(db)
            return db
        return patch('dispatcher_sdk.agents.store.sqlite3.connect', side_effect=connect)

    def _assert_evidence(self, caught, primary, cleanup):
        evidence = caught.__cause__
        self.assertIsInstance(evidence, _TransactionCleanupEvidence)
        self.assertIs(evidence.primary, primary)
        self.assertEqual(len(evidence.cleanup_errors), len(cleanup))
        for actual, expected in zip(evidence.cleanup_errors, cleanup):
            self.assertIs(actual, expected)

    def test_commit_primary_and_all_cleanup_errors_preserve_exact_objects(self):
        primary = sqlite3.OperationalError('commit')
        rollback = sqlite3.OperationalError('rollback')
        close = sqlite3.OperationalError('close')
        release = RuntimeError('release')
        gate = _Gate(end_error=release)
        identity = ('request', 'one')
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(commit_error=primary, rollback_error=rollback, close_error=close):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    with store.transaction(_commit_gate=gate, _commit_identity=identity) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('one',))
            self.assertIs(caught.exception, primary)
            self._assert_evidence(caught.exception, primary, [rollback, close, release])
            self.assertEqual(gate.begins, [identity])
            self.assertEqual(len(gate.ends), 1)
            self.assertIs(gate.ends[0][0], gate.owner)
            self.assertIs(gate.ends[0][1], False)

    def test_cleanup_interrupt_takes_precedence_without_losing_ordinary_primary(self):
        primary = sqlite3.OperationalError('commit')
        interrupt = KeyboardInterrupt('rollback interrupt')
        close = sqlite3.OperationalError('close')
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(commit_error=primary, rollback_error=interrupt, close_error=close):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with store.transaction(_commit_gate=gate, _commit_identity='identity') as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('one',))
            self.assertIs(caught.exception, interrupt)
            self._assert_evidence(caught.exception, primary, [interrupt, close])
            self.assertEqual(gate.ends, [(gate.owner, False)])

    def test_primary_interrupt_takes_precedence_over_cleanup_interrupt(self):
        primary = SystemExit('commit interrupt')
        cleanup = KeyboardInterrupt('rollback interrupt')
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(commit_error=primary, rollback_error=cleanup):
                with self.assertRaises(SystemExit) as caught:
                    with store.transaction(_commit_gate=gate) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('one',))
            self.assertIs(caught.exception, primary)
            self._assert_evidence(caught.exception, primary, [cleanup])
            self.assertEqual(gate.ends, [(gate.owner, False)])

    def test_committed_row_with_close_error_retains_unconfirmed_owner(self):
        close = sqlite3.OperationalError('close after commit')
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(close_error=close):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    with store.transaction(_commit_gate=gate, _commit_identity='identity') as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('committed',))
            self.assertIs(caught.exception, close)
            self._assert_evidence(caught.exception, None, [close])
            self.assertEqual(gate.ends, [(gate.owner, False)])
            db = sqlite3.connect(store.path)
            try:
                self.assertEqual(db.execute('SELECT value FROM fixture').fetchall(), [('committed',)])
            finally:
                db.close()

    def test_body_failure_before_gate_preserves_primary_and_never_registers_owner(self):
        primary = ValueError('body')
        rollback = sqlite3.OperationalError('rollback')
        close = sqlite3.OperationalError('close')
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(rollback_error=rollback, close_error=close):
                with self.assertRaises(ValueError) as caught:
                    with store.transaction(_commit_gate=gate) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('uncommitted',))
                        raise primary
            self.assertIs(caught.exception, primary)
            self._assert_evidence(caught.exception, primary, [rollback, close])
            self.assertEqual(gate.begins, [])
            self.assertEqual(gate.ends, [])

    def test_gate_rejection_preserves_primary_without_releasing_nonexistent_owner(self):
        primary = RuntimeError('gate rejected')
        gate = _Gate(begin_error=primary)
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self.assertRaises(RuntimeError) as caught:
                with store.transaction(_commit_gate=gate, _commit_identity='identity') as db:
                    db.execute('INSERT INTO fixture VALUES(?)', ('uncommitted',))
            self.assertIs(caught.exception, primary)
            self.assertEqual(gate.begins, ['identity'])
            self.assertEqual(gate.ends, [])
            db = sqlite3.connect(store.path)
            try:
                self.assertEqual(db.execute('SELECT value FROM fixture').fetchall(), [])
            finally:
                db.close()

    def test_cleanup_evidence_retains_primary_original_cause_and_context(self):
        primary = ValueError('body')
        original_cause = LookupError('explicit cause')
        original_context = KeyError('original context')
        close = sqlite3.OperationalError('close')
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            with self._connection_patch(close_error=close):
                with self.assertRaises(ValueError) as caught:
                    with store.transaction(_commit_gate=gate) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('uncommitted',))
                        try:
                            raise original_context
                        except KeyError:
                            raise primary from original_cause
            self.assertIs(caught.exception, primary)
            self._assert_evidence(caught.exception, primary, [close])
            evidence = caught.exception.__cause__
            self.assertIs(evidence.primary_cause, original_cause)
            self.assertIs(evidence.primary_context, original_context)
            self.assertEqual(gate.begins, [])
            self.assertEqual(gate.ends, [])

    def test_pragma_failure_closes_connection_and_retains_both_exact_errors(self):
        primary = sqlite3.OperationalError('setup pragma')
        close = sqlite3.OperationalError('close after setup failure')
        connections = []
        gate = _Gate()
        with tempfile.TemporaryDirectory() as directory:
            store = self._store(directory)
            try:
                with self._connection_patch(setup_error=primary, close_error=close,
                                            connections=connections):
                    with self.assertRaises(sqlite3.OperationalError) as caught:
                        with store.transaction(_commit_gate=gate):
                            self.fail('failed setup must not enter transaction body')
                self.assertIs(caught.exception, primary)
                self._assert_evidence(caught.exception, primary, [close])
                self.assertEqual(gate.begins, [])
                self.assertEqual(gate.ends, [])
                self.assertEqual(len(connections), 1)
                with self.assertRaises(sqlite3.ProgrammingError):
                    connections[0].execute('SELECT 1')
            finally:
                # If product setup skipped close, close physically here so a
                # failing regression never leaks the SQLite connection.
                for db in connections:
                    sqlite3.Connection.close(db)

    def _registered_owner_interruption_child(self, directory, interrupted):
        class Runtime:
            def __init__(self):
                self.close_count = 0
            def run_once(self):
                return False
            def reap(self):
                return 0
            def close(self):
                self.close_count += 1

        class Bridge:
            def pump(self, **kwargs):
                return None
            def sweep(self, **kwargs):
                return None

        runtime = Runtime()
        host = RuntimeHost(runtime, Bridge())
        store = self._store(directory)
        error = KeyboardInterrupt('begin interrupted') if interrupted else RuntimeError('begin failed')
        owner = []
        begin = host._begin_root_commit
        identity = ('request', 'registered-before-error')
        def begin_then_raise(identity_arg=None, *, _attempt=None):
            owner.append(begin(identity_arg, _attempt=_attempt))
            raise error

        with patch.object(host, '_begin_root_commit', side_effect=begin_then_raise):
            with self.assertRaises(BaseException) as caught:
                with store.transaction(_commit_gate=host, _commit_identity=identity) as db:
                    db.execute('INSERT INTO fixture VALUES(?)', ('uncommitted',))
        self.assertIs(caught.exception, error)
        self.assertEqual(len(owner), 1)
        with host._lock:
            self.assertIn(owner[0], host._root_commit_owners)
            self.assertEqual(host._root_commit_owners[owner[0]], identity)
            self.assertTrue(host._root_commit_fenced)
        self.assertFalse(host._root_commits_settled.is_set())
        with self.assertRaises(RuntimeError):
            host._begin_root_commit(('other',))
        with host._lock:
            self.assertEqual(list(host._root_commit_owners), owner)
        self.assertFalse(host.stop(timeout=.2))
        self.assertEqual(runtime.close_count, 0)
        with host._lock:
            self.assertIn(owner[0], host._root_commit_owners)
            self.assertEqual(host._root_commit_owners[owner[0]], identity)

    def test_registered_owner_is_fenced_if_begin_raises_before_returning(self):
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                directory = tempfile.mkdtemp(prefix='root-begin-interrupt-evidence-')
                result = subprocess.run([sys.executable, __file__, '--registered-owner-child',
                                         directory, str(int(interrupted))], capture_output=True,
                                        text=True, timeout=15)
                self.assertEqual(result.returncode, 0, (directory, result.stdout, result.stderr))
                with open(Path(directory) / 'owner-evidence.json', encoding='utf-8') as stream:
                    evidence = json.load(stream)
                self.assertTrue(evidence['ok'], (directory, evidence))

    def _nested_handoff_child(self, directory, reject_nested):
        class Runtime:
            def __init__(self):
                self.close_count = 0
            def run_once(self):
                return False
            def reap(self):
                return 0
            def close(self):
                self.close_count += 1
        class Bridge:
            def pump(self, **kwargs):
                return None
            def sweep(self, **kwargs):
                return None
        runtime = Runtime()
        host = RuntimeHost(runtime, Bridge())
        store = self._store(directory)
        outer_identity = ('outer', 'request')
        nested_identity = ('nested', 'request')
        interruption = KeyboardInterrupt('outer begin interrupted')
        outer, nested = [], []
        begin = host._begin_root_commit
        def begin_nested(identity=None, *, _attempt=None):
            outer.append(begin(identity, _attempt=_attempt))
            if reject_nested:
                with self.assertRaises((TypeError, RuntimeError)):
                    begin((object(),))
                # The outer token still needs to be handed back normally.
                return outer[0]
            host._ack_root_commit(outer[0], _attempt=_attempt)
            nested_attempt = object()
            nested.append(begin(nested_identity, _attempt=nested_attempt))
            host._ack_root_commit(nested[0], _attempt=nested_attempt)
            host._end_root_commit(nested[0], complete=True)
            raise interruption

        with patch.object(host, '_begin_root_commit', side_effect=begin_nested):
            if reject_nested:
                with store.transaction(_commit_gate=host, _commit_identity=outer_identity) as db:
                    db.execute('INSERT INTO fixture VALUES(?)', ('committed',))
            else:
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with store.transaction(_commit_gate=host, _commit_identity=outer_identity) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('uncommitted',))
                self.assertIs(caught.exception, interruption)
        self.assertEqual(len(outer), 1)
        with host._lock:
            if reject_nested:
                self.assertNotIn(outer[0], host._root_commit_owners)
                self.assertFalse(host._root_commit_fenced)
            else:
                self.assertEqual(len(nested), 1)
                self.assertNotIn(nested[0], host._root_commit_owners)
                self.assertIn(outer[0], host._root_commit_owners)
                self.assertEqual(host._root_commit_owners[outer[0]], outer_identity)
                self.assertTrue(host._root_commit_fenced)
        if reject_nested:
            self.assertTrue(host.stop(timeout=3))
            self.assertEqual(runtime.close_count, 1)
        else:
            with self.assertRaises(RuntimeError):
                host._begin_root_commit(('later',))
            self.assertFalse(host.stop(timeout=.2))
            self.assertEqual(runtime.close_count, 0)

    def test_nested_handoffs_keep_exact_outer_owner_and_rejection_is_safe(self):
        for reject_nested in (False, True):
            with self.subTest(reject_nested=reject_nested):
                directory = tempfile.mkdtemp(prefix='root-nested-handoff-evidence-')
                result = subprocess.run([sys.executable, __file__, '--nested-handoff-child',
                                         directory, str(int(reject_nested))], capture_output=True,
                                        text=True, timeout=15)
                self.assertEqual(result.returncode, 0, (directory, result.stdout, result.stderr))
                with open(Path(directory) / 'owner-evidence.json', encoding='utf-8') as stream:
                    evidence = json.load(stream)
                self.assertTrue(evidence['ok'], (directory, evidence))

    def test_string_subclass_agent_name_preserves_permission_validation(self):
        class AgentName(str):
            pass
        class Adapter:
            def execute(self, request, context):
                raise AssertionError('fixture does not dispatch adapter work')
        directory = tempfile.mkdtemp(prefix='root-agent-name-subclass-')
        app = None
        try:
            spec = ApplicationSpec({'worker': {'trigger': {'mode': 'call'}}},
                defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
            app = AgentApp(spec, state_dir=directory, adapter=Adapter())
            with patch.object(app, '_submit_root') as submit:
                with self.assertRaisesRegex(ValueError, 'agent must be a nonempty string'):
                    app.invoke(AgentName('worker'), {'value': 'exact'}, request_id='subclass-name')
            row = app.store.by_request('subclass-name')
            self.assertIsNone(row)
            submit.assert_not_called()
        finally:
            if app is not None:
                primary = sys.exc_info()[1]
                try:
                    app.close(timeout=5)
                    if not app._closed:
                        raise RuntimeError('application cleanup is unconfirmed; retained ' + directory)
                    shutil.rmtree(directory)
                except BaseException as cleanup:
                    if primary is not None and (not isinstance(primary, Exception)
                                                or isinstance(cleanup, Exception)):
                        raise primary.with_traceback(primary.__traceback__) from cleanup
                    raise


class RootSubmissionEvidenceTests(unittest.TestCase):
    def _app(self, gate, body):
        return SimpleNamespace(host=SimpleNamespace(runtime_host=gate), _submit=body)

    def test_body_and_release_errors_keep_both_exact_objects(self):
        for body_error, release_error, selected in (
            (ValueError('body'), RuntimeError('release'), 'body'),
            (ValueError('body'), KeyboardInterrupt('release interrupt'), 'release'),
            (SystemExit('body interrupt'), KeyboardInterrupt('release interrupt'), 'body'),
        ):
            with self.subTest(selected=selected, body=type(body_error).__name__):
                gate = _Gate(end_error=release_error)
                def body(row):
                    raise body_error
                app = self._app(gate, body)
                row = {'request_id': 'request', 'invocation_id': 'invocation'}
                with self.assertRaises(BaseException) as caught:
                    AgentApp._submit_root(app, row)
                self.assertIs(caught.exception, body_error if selected == 'body' else release_error)
                evidence = caught.exception.__cause__
                self.assertIsInstance(evidence, _RootSubmissionCleanupError)
                self.assertIs(evidence.body_error, body_error)
                self.assertIs(evidence.cleanup_error, release_error)
                self.assertEqual(gate.begins, [('submission', 'request', 'invocation')])
                self.assertEqual(gate.ends, [(gate.owner, True)])

    def test_body_error_alone_is_propagated_unchanged(self):
        error = ValueError('submit')
        gate = _Gate()
        def body(row):
            raise error
        with self.assertRaises(ValueError) as caught:
            AgentApp._submit_root(self._app(gate, body), {'request_id': 'r', 'invocation_id': 'i'})
        self.assertIs(caught.exception, error)
        self.assertEqual(gate.ends, [(gate.owner, True)])

    def test_submission_cleanup_evidence_retains_original_body_cause_and_context(self):
        primary = ValueError('submit')
        original_cause = LookupError('explicit cause')
        original_context = KeyError('original context')
        release = RuntimeError('release')
        gate = _Gate(end_error=release)
        def body(row):
            try:
                raise original_context
            except KeyError:
                raise primary from original_cause
        with self.assertRaises(ValueError) as caught:
            AgentApp._submit_root(self._app(gate, body), {'request_id': 'r', 'invocation_id': 'i'})
        self.assertIs(caught.exception, primary)
        evidence = caught.exception.__cause__
        self.assertIsInstance(evidence, _RootSubmissionCleanupError)
        self.assertIs(evidence.body_error, primary)
        self.assertIs(evidence.cleanup_error, release)
        self.assertIs(evidence.body_cause, original_cause)
        self.assertIs(evidence.body_context, original_context)
        self.assertEqual(gate.ends, [(gate.owner, True)])

    def test_release_error_after_success_is_propagated_unchanged(self):
        error = RuntimeError('release')
        gate = _Gate(end_error=error)
        result = object()
        with self.assertRaises(RuntimeError) as caught:
            AgentApp._submit_root(self._app(gate, lambda row: result),
                                  {'request_id': 'r', 'invocation_id': 'i'})
        self.assertIs(caught.exception, error)
        self.assertEqual(gate.ends, [(gate.owner, True)])


if __name__ == '__main__' and len(sys.argv) == 4 and sys.argv[1] in {
        '--registered-owner-child', '--nested-handoff-child'}:
    directory = Path(sys.argv[2])
    try:
        case = RootTransactionEvidenceTests()
        if sys.argv[1] == '--registered-owner-child':
            case._registered_owner_interruption_child(directory, bool(int(sys.argv[3])))
        else:
            case._nested_handoff_child(directory, bool(int(sys.argv[3])))
        evidence, code = {'ok': True}, 0
    except BaseException:
        evidence, code = {'ok': False, 'traceback': traceback.format_exc()}, 1
    try:
        with (directory / 'owner-evidence.json').open('w', encoding='utf-8') as stream:
            json.dump(evidence, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        # stop() can own a non-daemon shutdown thread behind the unresolved
        # real host gate. Retain the fixture instead of inventing completion.
        os._exit(code)
