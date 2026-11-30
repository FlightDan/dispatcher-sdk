"""Authority I/O must not retain the shared capacity lock."""
import threading
import time
import unittest
from dispatcher_sdk.agents.admission import AdmissionPool, AdmissionCancelled


class AdmissionCallbackProgressTests(unittest.TestCase):
    def test_blocked_check_does_not_block_unrelated_cleanup(self):
        pool = AdmissionPool(active_capacity=1)
        pool.acquire('owner', 'worker', deadline=time.monotonic()+5, active=lambda: True)
        entered, gate, released = threading.Event(), threading.Event(), threading.Event()
        errors = []
        def active():
            entered.set()
            return gate.wait(3)
        def acquire():
            try:
                pool.acquire('child', 'worker', deadline=time.monotonic()+5, active=active)
            except BaseException as error:
                errors.append(error)
        def release():
            try:
                pool.release('owner', cleanup_confirmed=True)
                released.set()
            except BaseException as error:
                errors.append(error)
        waiter = threading.Thread(target=acquire)
        cleaner = threading.Thread(target=release)
        waiter.start()
        try:
            self.assertTrue(entered.wait(2))
            cleaner.start()
            self.assertTrue(released.wait(1), 'authority I/O retained the cleanup lock')
        finally:
            gate.set()
            waiter.join(5)
            if cleaner.ident is not None:
                cleaner.join(5)
        self.assertFalse(waiter.is_alive())
        self.assertFalse(errors)
        pool.release('child', cleanup_confirmed=True)

    def test_cleanup_during_resume_callback_cannot_reactivate_released_owner(self):
        pool = AdmissionPool(active_capacity=1)
        pool.acquire('owner', 'worker', deadline=time.monotonic()+5, active=lambda: True)
        pool.yield_slot('owner')
        entered, gate = threading.Event(), threading.Event()
        errors = []
        def active():
            entered.set()
            return gate.wait(3)
        def resume():
            try:
                pool.resume('owner', deadline=time.monotonic()+5, active=active)
            except BaseException as error:
                errors.append(error)
        waiter = threading.Thread(target=resume)
        waiter.start()
        try:
            self.assertTrue(entered.wait(2))
            pool.release('owner', cleanup_confirmed=True)
        finally:
            gate.set()
            waiter.join(5)
        self.assertFalse(waiter.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], AdmissionCancelled)
        pool.acquire('next', 'worker', deadline=time.monotonic()+1, active=lambda: True)
        pool.release('next', cleanup_confirmed=True)

    def test_callback_returning_after_deadline_cannot_grant_slot(self):
        pool = AdmissionPool(active_capacity=1)
        deadline = time.monotonic()+.03
        def active():
            time.sleep(.06)
            return True
        with self.assertRaises(AdmissionCancelled):
            pool.acquire('late', 'worker', deadline=deadline, active=active)
        pool.acquire('next', 'worker', deadline=time.monotonic()+1, active=lambda: True)
        pool.release('next', cleanup_confirmed=True)
