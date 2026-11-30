import threading
import time
import unittest
import sys
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.host import RuntimeHost


# Keep all objects strongly owned if a test cannot establish cleanup.
_RETAINED = []


class Runtime:
    def run_once(self):
        return None

    def reap(self):
        return None

    def close(self):
        pass


class Bridge:
    def pump(self, *, limit):
        pass

    def sweep(self, *, limit):
        pass


class RuntimeHostJoinEntryTests(unittest.TestCase):
    def test_entry_wait_and_join_share_one_timeout(self):
        host = RuntimeHost(Runtime(), Bridge())
        release = threading.Event()
        def worker():
            release.wait(.12)
            host._coordinator_entered.set()
            release.wait(5)
        owner = threading.Thread(target=worker, daemon=True)
        host._coordinator = owner
        owners = [host, owner, release]
        _RETAINED.append(owners)
        join_timeouts = []
        original_join = owner.join
        def observed_join(timeout=None):
            join_timeouts.append(timeout)
            return original_join(timeout)
        try:
            owner.start()
            with patch.object(owner, 'join', observed_join):
                self.assertFalse(host.join(timeout=.25))
            self.assertTrue(host._coordinator_entered.is_set())
            self.assertEqual(len(join_timeouts), 1)
            self.assertGreaterEqual(join_timeouts[0], 0)
            self.assertLess(join_timeouts[0], .20)
        finally:
            release.set()
            if host._coordinator_entered.wait(2):
                owner.join(2)
                if not owner.is_alive():
                    _RETAINED.remove(owners)

    def test_join_waits_for_entry_with_original_timeout(self):
        host = RuntimeHost(Runtime(), Bridge())
        entry_blocked, release = threading.Event(), threading.Event()
        original_entry = host._coordinator_entry
        def delayed_entry():
            entry_blocked.set()
            release.wait(10)
            original_entry()
        host._coordinator_entry = delayed_entry
        owners = [host, release]
        _RETAINED.append(owners)
        try:
            host.start()
            owner = host._coordinator
            owners.append(owner)
            self.assertTrue(entry_blocked.wait(2))
            start = time.monotonic()
            self.assertFalse(host.join(timeout=.2))
            elapsed = time.monotonic() - start
            self.assertGreaterEqual(elapsed, .15)
            self.assertLess(elapsed, 1.5)
            self.assertIs(host._coordinator, owner)
        finally:
            release.set()
            errors = []
            def stop():
                try:
                    if not host.stop(timeout=3):
                        errors.append('stop timed out')
                except BaseException as exc:
                    errors.append(exc)
            closer = threading.Thread(target=stop, daemon=True)
            owners.extend((closer, errors))
            primary = sys.exc_info()[1]
            try:
                closer.start()
                closer.join(4)
                if not closer.is_alive() and not errors and host._coordinator is not None and not host._coordinator.is_alive():
                    _RETAINED.remove(owners)
                elif primary is None:
                    self.fail('host cleanup unconfirmed')
            except BaseException as error:
                errors.append(error)
                if primary is None or not isinstance(error, Exception):
                    raise

    def test_failed_start_join_does_not_wait_or_replace_owner(self):
        host = RuntimeHost(Runtime(), Bridge())
        _RETAINED.append(host)
        marker = RuntimeError('start outcome unknown')
        original = threading.Thread.start
        attempted = []
        def start(thread):
            if thread.name == 'runtime-host-coordinator':
                attempted.append(thread)
                raise marker
            return original(thread)
        with patch.object(threading.Thread, 'start', start):
            with self.assertRaises(RuntimeError) as caught:
                host.start()
        self.assertIs(caught.exception, marker)
        self.assertIs(host._coordinator, attempted[0])
        self.assertFalse(host.join(timeout=None))
        self.assertIs(host._coordinator, attempted[0])
        self.assertFalse(host._coordinator_entered.is_set())


if __name__ == '__main__':
    unittest.main()
