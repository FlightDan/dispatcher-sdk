import threading
import time
import unittest

from dispatcher_sdk.agents.admission import AdmissionCancelled, AdmissionError, AdmissionPool


def deadline():
    return time.monotonic() + 3


def acquire(pool, name, role="worker", **kwargs):
    return pool.acquire(name, role, deadline=deadline(), active=lambda: True, **kwargs)


class AdmissionTests(unittest.TestCase):
    def test_yield_retains_memory_until_confirmed_cleanup(self):
        mib = 1024 * 1024
        pool = AdmissionPool(memory_capacity=128 * mib)
        acquire(pool, "parent", memory=96 * mib, session="parent-session")
        pool.yield_slot("parent")
        entered = threading.Event()
        def child():
            acquire(pool, "child", memory=64 * mib)
            entered.set()
        thread = threading.Thread(target=child)
        thread.start()
        self.assertFalse(entered.wait(.15))
        with self.assertRaises(AdmissionError):
            pool.release("parent", cleanup_confirmed=False)
        self.assertFalse(entered.wait(.1))
        pool.release("parent", cleanup_confirmed=True)
        self.assertTrue(entered.wait(2))
        thread.join(2)
        self.assertFalse(thread.is_alive())
        pool.release("child", cleanup_confirmed=True)
        with self.assertRaises(AdmissionError):
            pool.release("child", cleanup_confirmed=True)
        with self.assertRaises(AdmissionError):
            acquire(pool, "child", memory=64 * mib)

    def test_yield_session_exclusive_and_resume_active_slot(self):
        pool = AdmissionPool(active_capacity=1)
        acquire(pool, "parent", session="session")
        pool.yield_slot("parent")
        acquire(pool, "other", session="other")
        resumed, shared = threading.Event(), threading.Event()
        def resume():
            pool.resume("parent", deadline=deadline(), active=lambda: True)
            resumed.set()
        def same_session():
            acquire(pool, "same", session="session")
            shared.set()
        t1, t2 = threading.Thread(target=resume), threading.Thread(target=same_session)
        t1.start()
        t2.start()
        self.assertFalse(resumed.wait(.1))
        self.assertFalse(shared.wait(.1))
        pool.release("other", cleanup_confirmed=True)
        self.assertTrue(resumed.wait(2))
        self.assertFalse(shared.wait(.1))
        pool.release("parent", cleanup_confirmed=True)
        self.assertTrue(shared.wait(2))
        t1.join(2)
        t2.join(2)
        pool.release("same", cleanup_confirmed=True)

    def test_cancel_wait_does_not_release_existing_reservation(self):
        pool = AdmissionPool(active_capacity=1)
        acquire(pool, "parent")
        enabled = threading.Event()
        enabled.set()
        cancelled = threading.Event()
        def wait():
            try:
                pool.acquire("child", "worker", deadline=deadline(), active=enabled.is_set)
            except AdmissionCancelled:
                cancelled.set()
        thread = threading.Thread(target=wait)
        thread.start()
        enabled.clear()
        self.assertTrue(cancelled.wait(2))
        thread.join(2)
        with self.assertRaises(AdmissionError):
            acquire(pool, "parent")
        pool.release("parent", cleanup_confirmed=True)
        acquire(pool, "child")
        pool.release("child", cleanup_confirmed=True)

    def test_resume_cancel_retains_memory_and_session(self):
        pool = AdmissionPool(active_capacity=1, memory_capacity=10)
        acquire(pool, "p", memory=7, session="s")
        pool.yield_slot("p")
        acquire(pool, "occupant", memory=3)
        with self.assertRaises(AdmissionCancelled):
            pool.resume("p", deadline=deadline(), active=lambda: False)
        pool.release("occupant", cleanup_confirmed=True)
        with self.assertRaises(AdmissionCancelled):
            pool.acquire("blocked", "worker", session="s", memory=1,
                         deadline=time.monotonic() + .05, active=lambda: True)
        with self.assertRaises(AdmissionCancelled):
            pool.acquire("blocked", "worker", memory=4,
                         deadline=time.monotonic() + .05, active=lambda: True)
        pool.resume("p", deadline=deadline(), active=lambda: True)
        pool.release("p", cleanup_confirmed=True)

    def test_cleanup_during_resume_cancels_waiter_and_releases_reservation(self):
        pool = AdmissionPool(active_capacity=1, memory_capacity=10)
        acquire(pool, "p", memory=7, session="s")
        pool.yield_slot("p")
        acquire(pool, "occupant", memory=3)
        waiting = threading.Event()
        result = []

        def active():
            waiting.set()
            return True

        def resume():
            try:
                pool.resume("p", deadline=deadline(), active=active)
            except BaseException as exc:
                result.append(exc)
            else:
                result.append(None)

        thread = threading.Thread(target=resume)
        thread.start()
        self.assertTrue(waiting.wait(2))
        with self.assertRaises(AdmissionError):
            pool.release("p", cleanup_confirmed=False)
        pool.release("p", cleanup_confirmed=True)
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], AdmissionCancelled)
        pool.release("occupant", cleanup_confirmed=True)
        acquire(pool, "new", memory=10, session="s")
        with self.assertRaises(AdmissionError):
            acquire(pool, "p", memory=1)
        pool.release("new", cleanup_confirmed=True)

    def test_role_limits_duplicate_and_validation(self):
        pool = AdmissionPool(role_limits={"writer": 1}, memory_capacity=10)
        with self.assertRaises(ValueError):
            acquire(pool, "no-memory")
        acquire(pool, "first", "writer", memory=1)
        with self.assertRaises(AdmissionError):
            acquire(pool, "first", "other", memory=1)
        acquire(pool, "different", "reader", memory=1)
        with self.assertRaises(AdmissionCancelled):
            pool.acquire("second", "writer", memory=1, deadline=time.monotonic() + .05, active=lambda: True)
        pool.release("first", cleanup_confirmed=True)
        acquire(pool, "second", "writer", memory=1)
        pool.release("second", cleanup_confirmed=True)
        pool.release("different", cleanup_confirmed=True)
        with self.assertRaises(ValueError):
            pool.acquire("bad", "worker", memory=1, deadline=float("inf"), active=lambda: True)
        disabled = AdmissionPool()
        acquire(disabled, "default")
        disabled.release("default", cleanup_confirmed=True)


if __name__ == "__main__":
    unittest.main()
