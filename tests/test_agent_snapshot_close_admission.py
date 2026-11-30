import threading
import unittest
from unittest.mock import Mock

from dispatcher_sdk.agents.application import AgentApp, Invocation


class SnapshotCloseAdmissionTests(unittest.TestCase):
    def test_snapshot_does_not_advance_after_close_begins(self):
        app = AgentApp.__new__(AgentApp)
        app._lock = threading.RLock()
        app._closing = threading.Event()
        app._closed = False
        app._host_start_attempted = False
        row_read = threading.Event()
        resume = threading.Event()
        errors = []

        def reconcile(_identity):
            with app._lock:
                app._ensure_open()

        def get(_identity):
            row_read.set()
            if not resume.wait(2):
                raise TimeoutError('snapshot test did not resume')
            return {'run_id': 'run'}

        app._reconcile_one = reconcile
        app.store = Mock()
        app.store.get.side_effect = get
        app._advance_run = Mock()

        def snapshot():
            try:
                Invocation(app, 'invocation').snapshot
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=snapshot)
        thread.start()
        try:
            self.assertTrue(row_read.wait(2))
            with app._lock:
                app._closing.set()
        finally:
            resume.set()
            thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], RuntimeError)
        self.assertIn('closed or stopping', str(errors[0]))
        app._advance_run.assert_not_called()


if __name__ == '__main__':
    unittest.main()
