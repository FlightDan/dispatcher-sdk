import threading
import unittest

from dispatcher_sdk.agents.application import AgentApp


class PumpCloseAdmissionTests(unittest.TestCase):
    def test_waiting_pump_does_not_start_after_close_begins(self):
        app = AgentApp.__new__(AgentApp)
        app._lock = threading.RLock()
        closing = threading.Event()
        checked = threading.Event()
        samples = []
        class ClosingProbe:
            def is_set(self):
                value = closing.is_set()
                samples.append(value)
                checked.set()
                return value
        app._closing = ClosingProbe()
        result = []
        with app._lock:
            thread = threading.Thread(target=lambda: result.append(app._pump()))
            thread.start()
            self.assertTrue(checked.wait(2))
            closing.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [False])
        self.assertEqual(samples, [False, True])


if __name__ == '__main__':
    unittest.main()
