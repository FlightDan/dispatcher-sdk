"""Delivery holds host ownership through the consume/submit boundary."""
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents._host_lock import acquire_host_lock
from dispatcher_sdk.agents.dependency_producer import event_id_for, target_scope


class NoModelAdapter:
    def execute(self, request, context):
        raise AssertionError('the adapter must not run in this test')


class DependencyCloseBarrierTests(unittest.TestCase):
    def test_close_timeout_retains_owner_until_delivery_finishes(self):
        spec = ApplicationSpec({
            'root': {'runtime': {'model': 'synthetic/test'}},
            'worker': {'runtime': {'model': 'synthetic/test'},
                       'inputs': {'value': {'ref': 'root.output'}}},
        })
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec, state_dir=directory, adapter=NoModelAdapter())
            entered = threading.Event()
            release = threading.Event()
            errors = []
            submitted = []
            app.config_version, app._prompt_sources = app._capture_version(app.spec)
            plan = app._plan('root', 'input')
            root = app.store.accept('request', 'root', app.config_version,
                                    plan['agents']['root']['config'], 'input',
                                    plan['agents']['root']['prompt'], plan=plan)
            app.store.finish(root['invocation_id'], 'succeeded',
                             {'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': 'done'}})
            event = event_id_for(root['invocation_id'])
            scope = target_scope(root['run_id'], 'worker')

            def submit(row):
                submitted.append(row['invocation_id'])
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('delivery gate was not released')

            def pump():
                try:
                    app._pump()
                except BaseException as error:
                    errors.append(error)

            thread = threading.Thread(target=pump, daemon=True)
            try:
                with patch.object(app, '_submit', side_effect=submit):
                    thread.start()
                    self.assertTrue(entered.wait(3))
                    with app.store.transaction() as db:
                        receipt = delivery.inspect_receipt(db, event, scope)
                    self.assertTrue(receipt['consumed'])
                    self.assertFalse(receipt['acknowledged'])
                    self.assertEqual(receipt['outcome']['node']['invocation_id'], submitted[0])
                    with self.assertRaises(TimeoutError):
                        app.close(timeout=0.05)
                    self.assertFalse(app._closed)
                    self.assertIsNotNone(app._host_lock)
                    def acquire_and_release():
                        descriptor = acquire_host_lock(directory)
                        os.close(descriptor)
                    with self.assertRaises(RuntimeError):
                        acquire_and_release()
            finally:
                release.set()
                thread.join(5)
                app.close(timeout=10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])
            with AgentApp(spec, state_dir=directory, adapter=NoModelAdapter()) as reopened:
                with reopened.store.transaction() as db:
                    receipt = delivery.inspect_receipt(db, event, scope)
                self.assertTrue(receipt['consumed'])
                self.assertTrue(receipt['acknowledged'])
                self.assertEqual(receipt['outcome']['node']['invocation_id'], submitted[0])
                rows = [row for row in reopened.store.run_rows(root['run_id']) if row['agent'] == 'worker']
                self.assertEqual([row['invocation_id'] for row in rows], submitted)


if __name__ == '__main__':
    unittest.main()
