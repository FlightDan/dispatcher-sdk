"""Runtime storage remains owned while a real stall delivery can still write."""
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.runtime import _ObservationCleanupPendingError
from dispatcher_sdk.observability import ActivityRecorder, ObservationIdentity, ObservationOptions, StallPolicy


# Retain every unconfirmed owner and its files; never retry an unknown close.
_RETAINED = []


def _handler(_payload, _context):
    return None


class RuntimeDeliveryStorageLifetimeTests(unittest.TestCase):
    def test_blocked_real_delivery_retains_storage_until_exact_worker_exits(self):
        directory = Path(tempfile.mkdtemp(prefix="sdk-delivery-lifetime-"))
        owned = [directory]
        _RETAINED.append(owned)
        runtime = Kernel.open_sqlite(directory / "kernel.sqlite3", {"work": _handler},
            isolation_mode="thread", observation_options=ObservationOptions(flush_interval=.05, write_timeout=.2))
        owned.append(runtime)
        release = threading.Event()
        entered = threading.Event()
        bridge_calls = []
        owned.extend((release, entered, bridge_calls))
        close_owners = []
        owned.append(close_owners)
        success = False

        def bridge(notice):
            bridge_calls.append((threading.current_thread(), notice))
            entered.set()
            if not release.wait(30):
                raise TimeoutError("fixture delivery release not observed")

        def bounded_close():
            outcome = []
            done = threading.Event()
            def close():
                try:
                    runtime.close()
                except BaseException as error:
                    outcome.append(error)
                finally:
                    done.set()
            worker = threading.Thread(target=close, name="fixture-delivery-close", daemon=True)
            owner = (runtime, worker, outcome, done)
            owned.append(owner)
            close_owners.append(owner)
            worker.start()
            self.assertTrue(done.wait(20), "close unconfirmed; exact owners retained")
            worker.join(1)
            self.assertFalse(worker.is_alive(), "close worker unconfirmed; owners retained")
            if outcome and not isinstance(outcome[0], Exception):
                raise outcome[0]
            return outcome

        try:
            self.assertIsNotNone(runtime.observation_journal)
            runtime.set_stall_notification_bridge(bridge)
            command = runtime.command("work", execution_id="delivery-lifetime", idempotency_key="delivery-lifetime",
                correlation_id="delivery-lifetime", timeout_seconds=120, payload={})
            runtime.submit(command)
            lease = runtime.kernel.claim_and_start("fixture", lease_seconds=120,
                registry_revision=command.registry_revision, execution_id=command.execution_id)
            self.assertIsNotNone(lease)
            identity = ObservationIdentity(command.execution_id, lease.attempt, lease.fence)
            journal = runtime.observation_journal
            owned.extend((lease, identity, journal))
            journal.bind_current(identity)
            recorder = ActivityRecorder(journal, identity)
            owned.append(recorder)
            recorder.phase("handler_entered")
            self.assertEqual(recorder.flush()["state"], "persisted")
            runtime.watch_stall(command.execution_id,
                StallPolicy("delivery-lifetime", sample_interval=.1, consecutive_windows=1), target={})
            supervisor = runtime._stall_supervisor
            owned.append(supervisor)
            # A completed window needs a newly persisted observation endpoint.
            # Refresh synchronously to avoid creating another owned worker.
            deadline = time.monotonic() + 15
            while not entered.is_set():
                self.assertLess(time.monotonic(), deadline, "real stall delivery did not enter bridge")
                self.assertEqual(recorder.flush()["state"], "persisted")
                entered.wait(min(.05, max(0, deadline - time.monotonic())))
            self.assertTrue(recorder.snapshot()["complete"])
            delivery = supervisor._delivery
            owned.append(delivery)
            self.assertIs(bridge_calls[0][0], delivery)
            self.assertTrue(delivery.is_alive())
            notifications = supervisor.outbox()
            self.assertEqual(len(notifications), 1)
            notification_id = notifications[0]["notification_id"]
            self.assertEqual(notifications[0]["state"], "delivering")
            self.assertEqual(bridge_calls[0][1]["notification_id"], notification_id)
            original_kernel = runtime.kernel
            journal_path = Path(runtime.observation_storage["path"])
            first_outcome = bounded_close()
            # The first close must report pending while the original bridge owns
            # the real delivery; it cannot close the exact Kernel or its files.
            self.assertEqual(len(first_outcome), 1)
            self.assertIsInstance(first_outcome[0], _ObservationCleanupPendingError)
            self.assertIs(runtime.kernel, original_kernel)
            self.assertFalse(runtime._kernel_storage_closed)
            self.assertTrue(directory.joinpath("kernel.sqlite3").is_file())
            self.assertTrue(journal_path.is_file())
            self.assertEqual(runtime.kernel.get(command.execution_id).execution_id, command.execution_id)
            self.assertIs(supervisor._delivery, delivery)
            self.assertTrue(delivery.is_alive())
            self.assertEqual(supervisor.outbox()[0]["state"], "delivering")
            release.set()
            delivery.join(10)
            self.assertFalse(delivery.is_alive(), "delivery exit unconfirmed; owners retained")
            self.assertIs(supervisor._delivery, delivery)
            self.assertEqual(supervisor.outbox()[0]["state"], "bridged")
            self.assertEqual(bounded_close(), [])
            self.assertTrue(runtime._kernel_storage_closed)
            success = True
        finally:
            primary = sys.exc_info()[1]
            release.set()
            # Never retry an unknown close handoff. A completed close with the
            # specific pending-storage result supports Runtime's cleanup retry.
            completed = all(done.is_set() and not worker.is_alive()
                            for _, worker, _, done in close_owners)
            retryable = (not close_owners or
                         (len(close_owners[-1][2]) == 1 and
                          isinstance(close_owners[-1][2][0], _ObservationCleanupPendingError)))
            if not success and completed and retryable:
                try:
                    cleanup_outcome = bounded_close()
                    if cleanup_outcome:
                        raise cleanup_outcome[0]
                except BaseException as cleanup_error:
                    owned.append((primary, cleanup_error))
                    if primary is None or (isinstance(primary, Exception)
                                           and not isinstance(cleanup_error, Exception)):
                        raise
            # On any unconfirmed path preserve the exact objects and files.
            if success:
                shutil.rmtree(directory)
                _RETAINED.remove(owned)
