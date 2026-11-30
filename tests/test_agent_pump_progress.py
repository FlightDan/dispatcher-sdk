"""Pending inventory must not claim new work on every host progress tick."""
import tempfile
import threading
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


class PumpProgressTests(unittest.TestCase):
    def test_waiting_invocation_reports_no_progress_and_later_completes(self):
        entered, release = threading.Event(), threading.Event()
        calls = []

        class Adapter:
            def execute(self, request, context):
                calls.append(request.invocation_id)
                entered.set()
                if not release.wait(15):
                    raise TimeoutError('adapter release missing')
                return RuntimeResult('DONE', None)

        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(ApplicationSpec({'worker': {}}, defaults={
                'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 30}}),
                state_dir=directory, adapter=Adapter())
            try:
                item = app.worker('input')
                self.assertTrue(entered.wait(10))
                with app._lock:
                    before = app.store.get(item.invocation_id)
                    self.assertIsNone(before['result'])
                    self.assertTrue(app.store.pending())
                    self.assertFalse(app._pump())
                    self.assertFalse(app._pump())
                    after = app.store.get(item.invocation_id)
                    self.assertEqual(before, after)
                release.set()
                item.run.wait(20)
                self.assertEqual([item.invocation_id], calls)
                self.assertEqual('succeeded', app.store.get(item.invocation_id)['state'])
            finally:
                release.set()
                app.close(timeout=10)


if __name__ == '__main__':
    unittest.main()
