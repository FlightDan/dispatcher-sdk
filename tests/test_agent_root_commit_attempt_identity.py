"""Root commit cleanup must identify each nested attempt independently."""

from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.execution_kernel.host import RuntimeHost


class _Runtime:
    def __init__(self):
        self.close_count = 0

    def run_once(self):
        return False

    def reap(self):
        return 0

    def close(self):
        self.close_count += 1


class _Bridge:
    def pump(self, **kwargs):
        return None

    def sweep(self, **kwargs):
        return None


class RootCommitAttemptIdentityTests(unittest.TestCase):
    def _fixture(self, directory):
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge())
        store = AgentStore(Path(directory) / 'agent.sqlite3')
        return host, store, runtime

    def test_same_identity_inner_interrupt_before_registration_leaves_outer_known(self):
        with tempfile.TemporaryDirectory(prefix='root-commit-attempt-before-') as directory:
            host, store, runtime = self._fixture(directory)
            identity = ('request', 'same-root')
            outer_attempt = object()
            outer_owner = host._begin_root_commit(identity, _attempt=outer_attempt)
            host._ack_root_commit(outer_owner, _attempt=outer_attempt)
            interruption = KeyboardInterrupt('inner begin interrupted before registration')
            inner_attempts = []
            failed_attempts = []
            actual_failed = host._root_commit_begin_failed

            def interrupt_inner(identity_arg=None, *, _attempt=None):
                inner_attempts.append((identity_arg, _attempt))
                raise interruption

            def observe_failed(identity_arg=None, *, _attempt=None):
                failed_attempts.append((identity_arg, _attempt))
                return actual_failed(identity_arg, _attempt=_attempt)

            with patch.object(host, '_begin_root_commit', side_effect=interrupt_inner), \
                    patch.object(host, '_root_commit_begin_failed', side_effect=observe_failed):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with store.transaction(_commit_gate=host, _commit_identity=identity):
                        pass

            self.assertIs(caught.exception, interruption)
            self.assertEqual(len(inner_attempts), 1)
            self.assertEqual(len(failed_attempts), 1)
            inner_identity, inner_attempt = inner_attempts[0]
            failed_identity, cleaned_attempt = failed_attempts[0]
            self.assertEqual(inner_identity, identity)
            self.assertEqual(failed_identity, identity)
            self.assertIs(cleaned_attempt, inner_attempt)
            self.assertIsNot(inner_attempt, outer_attempt)

            with host._lock:
                self.assertEqual(host._root_commit_owners, {outer_owner: identity})
                self.assertEqual(host._root_commit_unknown, set())
                self.assertFalse(host._root_commit_fenced)
                self.assertFalse(host._root_failure_pending)
                self.assertEqual(host._state, 'new')
                self.assertEqual(
                    host._root_commit_begins[threading.current_thread()],
                    [(outer_attempt, outer_owner, identity)],
                )
                self.assertIs(host._root_commit_creators[outer_owner], threading.current_thread())
            self.assertFalse(host._root_commits_settled.is_set())

            host._end_root_commit(outer_owner, complete=True)
            self.assertTrue(host._root_commits_settled.wait(timeout=0.1))
            self.assertEqual(host._root_commit_owners, {})
            self.assertEqual(runtime.close_count, 0)

    def test_same_identity_failure_after_registration_marks_only_inner_unknown(self):
        with tempfile.TemporaryDirectory(prefix='root-commit-attempt-after-') as directory:
            host, store, runtime = self._fixture(directory)
            identity = ('request', 'same-root')
            outer_attempt = object()
            outer_owner = host._begin_root_commit(identity, _attempt=outer_attempt)
            host._ack_root_commit(outer_owner, _attempt=outer_attempt)
            interruption = KeyboardInterrupt('inner begin interrupted after registration')
            inner_owners = []
            failed_attempts = []
            actual_begin = host._begin_root_commit
            actual_failed = host._root_commit_begin_failed

            def register_then_interrupt(identity_arg=None, *, _attempt=None):
                owner = actual_begin(identity_arg, _attempt=_attempt)
                inner_owners.append((owner, _attempt))
                raise interruption

            def observe_failed(identity_arg=None, *, _attempt=None):
                failed_attempts.append((identity_arg, _attempt))
                return actual_failed(identity_arg, _attempt=_attempt)

            with patch.object(host, '_begin_root_commit', side_effect=register_then_interrupt), \
                    patch.object(host, '_root_commit_begin_failed', side_effect=observe_failed):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with store.transaction(_commit_gate=host, _commit_identity=identity):
                        pass

            self.assertIs(caught.exception, interruption)
            self.assertEqual(len(inner_owners), 1)
            self.assertEqual(len(failed_attempts), 1)
            inner_owner, inner_attempt = inner_owners[0]
            self.assertIs(failed_attempts[0][1], inner_attempt)
            self.assertIsNot(inner_attempt, outer_attempt)

            with host._lock:
                self.assertEqual(
                    host._root_commit_owners,
                    {outer_owner: identity, inner_owner: identity},
                )
                self.assertEqual(host._root_commit_unknown, {inner_owner})
                self.assertNotIn(outer_owner, host._root_commit_unknown)
                self.assertTrue(host._root_commit_fenced)
                self.assertTrue(host._root_failure_pending)
                self.assertEqual(host._state, 'stopping')
                self.assertEqual(
                    host._root_commit_begins[threading.current_thread()],
                    [(outer_attempt, outer_owner, identity)],
                )
            self.assertFalse(host._root_commits_settled.is_set())

            # The outer commit can still report its own completion. The lost
            # inner token remains the sole unconfirmed owner.
            host._end_root_commit(outer_owner, complete=True)
            with host._lock:
                self.assertEqual(host._root_commit_owners, {inner_owner: identity})
                self.assertEqual(host._root_commit_unknown, {inner_owner})
                self.assertTrue(host._root_commit_fenced)
            self.assertFalse(host._root_commits_settled.is_set())
            self.assertEqual(runtime.close_count, 0)

    def test_rejected_same_identity_inner_attempt_cleanup_preserves_outer_tracking(self):
        with tempfile.TemporaryDirectory(prefix='root-commit-attempt-rejected-') as directory:
            host, store, runtime = self._fixture(directory)
            identity = ('request', 'same-root')
            outer_attempt = object()
            outer_owner = host._begin_root_commit(identity, _attempt=outer_attempt)
            host._ack_root_commit(outer_owner, _attempt=outer_attempt)
            # Simulate a host failure while the outer owner is still active;
            # the real begin method will record and reject the nested attempt.
            with host._lock:
                host._fail_locked()

            inner_attempts = []
            failed_attempts = []
            actual_begin = host._begin_root_commit
            actual_failed = host._root_commit_begin_failed

            def observe_begin(identity_arg=None, *, _attempt=None):
                inner_attempts.append((identity_arg, _attempt))
                return actual_begin(identity_arg, _attempt=_attempt)

            def observe_failed(identity_arg=None, *, _attempt=None):
                failed_attempts.append((identity_arg, _attempt))
                return actual_failed(identity_arg, _attempt=_attempt)

            with patch.object(host, '_begin_root_commit', side_effect=observe_begin), \
                    patch.object(host, '_root_commit_begin_failed', side_effect=observe_failed):
                with self.assertRaisesRegex(RuntimeError, 'not accepting root commits'):
                    with store.transaction(_commit_gate=host, _commit_identity=identity):
                        pass

            self.assertEqual(len(inner_attempts), 1)
            self.assertEqual(len(failed_attempts), 1)
            inner_identity, inner_attempt = inner_attempts[0]
            self.assertEqual(inner_identity, identity)
            self.assertEqual(failed_attempts[0][0], identity)
            self.assertIs(failed_attempts[0][1], inner_attempt)
            self.assertIsNot(inner_attempt, outer_attempt)

            with host._lock:
                self.assertEqual(host._root_commit_owners, {outer_owner: identity})
                self.assertEqual(host._root_commit_unknown, set())
                self.assertTrue(host._root_commit_fenced)
                self.assertTrue(host._root_failure_pending)
                self.assertEqual(host._state, 'stopping')
                self.assertEqual(
                    host._root_commit_begins[threading.current_thread()],
                    [(outer_attempt, outer_owner, identity)],
                )
            self.assertFalse(host._root_commits_settled.is_set())

            host._end_root_commit(outer_owner, complete=True)
            with host._lock:
                self.assertEqual(host._root_commit_owners, {})
                self.assertEqual(host._root_commit_unknown, set())
                self.assertEqual(host._state, 'failed')
                self.assertFalse(host._root_failure_pending)
            self.assertTrue(host._root_commits_settled.wait(timeout=0.1))
            self.assertEqual(runtime.close_count, 0)


if __name__ == '__main__':
    unittest.main()
