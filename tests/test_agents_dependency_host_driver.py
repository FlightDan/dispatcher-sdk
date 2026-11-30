"""Exercise actual consumer transactions and host submit/ack boundaries."""
import contextlib
import sqlite3
import tempfile
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.dependency_host import DependencyDeliveryAttemptError, deliver_one
from dispatcher_sdk.agents.dependency_producer import record_terminal, target_scope
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.store import AgentStore


class DependencyHostDriverTests(unittest.TestCase):
    def test_empty_delivery_poll_does_not_require_writer_admission(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            app._submit = lambda row: None
            self.assertIsNotNone(deliver_one(app, owner='host', epoch=epoch))
            with contextlib.closing(sqlite3.connect(store.path, timeout=0)) as writer, writer:
                writer.execute('BEGIN IMMEDIATE')
                try:
                    with store._caller_control_deadline(time.monotonic() + .2):
                        self.assertIsNone(deliver_one(app, owner='host', epoch=epoch))
                finally:
                    writer.rollback()

    def test_empty_poll_preserves_clock_high_water_without_durable_write(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            app._submit = lambda row: None
            deliver_one(app, owner='host', epoch=epoch)
            with store.transaction(_read_only=True) as db:
                before = tuple(db.execute('SELECT epoch,last_time FROM agent_dependency_clock').fetchone())
            with patch.object(delivery, '_monotonic_time', return_value=before[1] + 10):
                self.assertIsNone(deliver_one(app, owner='host', epoch=epoch))
            with store.transaction(_read_only=True) as db:
                self.assertEqual(before, tuple(db.execute('SELECT epoch,last_time FROM agent_dependency_clock').fetchone()))
            with patch.object(delivery, '_monotonic_time', return_value=before[1] + 9):
                with self.assertRaises(DependencyDeliveryAttemptError) as caught:
                    deliver_one(app, owner='host', epoch=epoch)
                self.assertIn('clock moved backward', str(caught.exception.__cause__))

    def test_empty_poll_still_rejects_stale_epoch_and_invalid_arguments(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            app._submit = lambda row: None
            deliver_one(app, owner='host', epoch=epoch)
            for kwargs in ({'owner': 'host', 'epoch': 'stale'},
                           {'owner': '', 'epoch': epoch},
                           {'owner': 'host', 'epoch': epoch, 'lease_seconds': 0}):
                with self.subTest(kwargs=kwargs), self.assertRaises(DependencyDeliveryAttemptError):
                    deliver_one(app, **kwargs)

    def test_empty_poll_does_not_cache_absence_of_later_delivery(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            submitted = []
            app._submit = lambda row: submitted.append(row['invocation_id'])
            deliver_one(app, owner='host', epoch=epoch)
            self.assertIsNone(deliver_one(app, owner='host', epoch=epoch))
            plan = store.plan(root['run_id'])['document']
            later = store.accept('later-request', 'root', 'v', agent_defaults(), None, 'root', plan=plan)
            store.finish(later['invocation_id'], 'succeeded', {'value': {'output': 'later'}})
            with store.transaction() as db:
                later_event = record_terminal(store, db, later['invocation_id'])
            delivered = deliver_one(app, owner='host', epoch=epoch)
            self.assertEqual(later_event, delivered['event_id'])
            self.assertIsNone(deliver_one(app, owner='host', epoch=epoch))
            self.assertEqual(2, len(submitted))
            self.assertEqual(2, len(set(submitted)))

    def test_empty_poll_rejects_missing_or_corrupt_persisted_clock(self):
        for corrupt in (False, True):
            with self.subTest(corrupt=corrupt), tempfile.TemporaryDirectory() as temp:
                app, store, root, event, scope, epoch = self.make_event_app(temp)
                app._submit = lambda row: None
                deliver_one(app, owner='host', epoch=epoch)
                # Fault injection is confined to this disposable test store.
                with store.transaction() as db:
                    if corrupt:
                        db.execute('UPDATE agent_dependency_clock SET last_time=-1')
                    else:
                        db.execute('DELETE FROM agent_dependency_clock')
                with self.assertRaises(DependencyDeliveryAttemptError) as caught:
                    deliver_one(app, owner='host', epoch=epoch)
                self.assertIsInstance(caught.exception.__cause__, delivery.DependencyDeliveryError)

    def make_event_app(self, temp):
        store = AgentStore(Path(temp) / 'control.sqlite3', _initialize=delivery.initialize_dependency_store)
        app = AgentApp.__new__(AgentApp)
        app.store = store
        config = agent_defaults()
        target = agent_defaults()
        target['inputs'] = {'value': {'ref': 'root.output'}}
        plan = {'root': 'root', 'agents': {
            'root': {'config': config, 'prompt': 'root'},
            'target': {'config': target, 'prompt': 'target'}}}
        store._dependency_plan_modes = True
        root = store.accept('request', 'root', 'v', config, None, 'root', plan=plan)
        store.finish(root['invocation_id'], 'succeeded', {'value': {'output': 'ready'}})
        scope = target_scope(root['run_id'], 'target')
        with store.transaction() as db:
            epoch = delivery.begin_host_epoch(db)
            event = record_terminal(store, db, root['invocation_id'])
        return app, store, root, event, scope, epoch

    def test_lost_ack_replays_committed_intent_without_replanning(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            calls = []
            def submit(row):
                # A separate write connection succeeds only after consumer commit.
                with contextlib.closing(sqlite3.connect(store.path, timeout=0)) as check, check:
                    check.execute('BEGIN IMMEDIATE')
                    check.rollback()
                calls.append(row['invocation_id'])
            app._submit = submit
            with patch.object(delivery, 'acknowledge_delivery', side_effect=RuntimeError('lost ack')):
                with self.assertRaises(DependencyDeliveryAttemptError) as caught:
                    deliver_one(app, owner='first', epoch=epoch)
                self.assertEqual(str(caught.exception.__cause__), 'lost ack')
                self.assertNotIn('lost ack', str(caught.exception))
            with store.transaction() as db:
                receipt = delivery.inspect_receipt(db, event, scope)
                self.assertTrue(receipt['consumed'])
                self.assertFalse(receipt['acknowledged'])
                replacement_epoch = delivery.begin_host_epoch(db)
            with patch.object(app, '_stage_ready_node', side_effect=AssertionError('must not replan')):
                replay = deliver_one(app, owner='replacement', epoch=replacement_epoch)
            self.assertFalse(replay['first_consumption'])
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[0], calls[1])
            self.assertEqual(store.get(calls[0])['input'], {'value': 'ready'})
            with store.transaction() as db:
                self.assertTrue(delivery.inspect_receipt(db, event, scope)['acknowledged'])
                self.assertIsNone(delivery.claim_next_delivery(db, 'replacement', expected_epoch=replacement_epoch,
                                                              lease_seconds=30))

    def test_committed_ack_with_lost_response_is_not_redelivered(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            submitted = []
            app._submit = lambda row: submitted.append(row['invocation_id'])
            real_transaction = store.transaction
            real_ack = delivery.acknowledge_delivery
            ack_done = [False]
            def ack(*args, **kwargs):
                result = real_ack(*args, **kwargs)
                ack_done[0] = True
                return result
            @contextmanager
            def interrupt_after_commit(*args, **kwargs):
                with real_transaction(*args, **kwargs) as db:
                    yield db
                if ack_done[0]:
                    ack_done[0] = False
                    raise RuntimeError('ack response lost after commit')
            with patch.object(store, 'transaction', side_effect=interrupt_after_commit), \
                 patch.object(delivery, 'acknowledge_delivery', side_effect=ack):
                with self.assertRaises(DependencyDeliveryAttemptError) as caught:
                    deliver_one(app, owner='host', epoch=epoch)
                self.assertIn('after commit', str(caught.exception.__cause__))
                self.assertNotIn('after commit', str(caught.exception))
            with store.transaction() as db:
                self.assertTrue(delivery.inspect_receipt(db, event, scope)['acknowledged'])
            self.assertIsNone(deliver_one(app, owner='host', epoch=epoch))
            self.assertEqual(len(submitted), 1)
            # A normal return from _submit is not proof of SDK admission.
            # Its persisted intent remains eligible for host reconciliation.
            self.assertIn(submitted[0], {row['invocation_id'] for row in store.pending()})

    def test_claim_commit_with_lost_response_is_identified_and_recovered(self):
        with tempfile.TemporaryDirectory() as temp:
            app, store, root, event, scope, epoch = self.make_event_app(temp)
            real_transaction = store.transaction
            @contextmanager
            def interrupted_transaction(*args, **kwargs):
                with real_transaction(*args, **kwargs) as db:
                    yield db
                if not kwargs.get('_read_only', False):
                    raise RuntimeError('private claim failure detail')
            with patch.object(store, 'transaction', side_effect=interrupted_transaction):
                with self.assertRaises(DependencyDeliveryAttemptError) as caught:
                    deliver_one(app, owner='first', epoch=epoch)
            self.assertEqual(caught.exception.stage, 'claim')
            self.assertEqual(caught.exception.event_id, event)
            self.assertEqual(caught.exception.scope, scope)
            self.assertIn('claim outcome unknown', str(caught.exception))
            self.assertNotIn('private claim failure detail', str(caught.exception))
            self.assertEqual(str(caught.exception.__cause__), 'private claim failure detail')
            with store.transaction() as db:
                receipt = delivery.inspect_receipt(db, event, scope)
                self.assertFalse(receipt['consumed'])
                self.assertFalse(receipt['acknowledged'])
                self.assertEqual(receipt['owner'], 'first')
                replacement = delivery.begin_host_epoch(db)
            app._submit = lambda row: None
            result = deliver_one(app, owner='replacement', epoch=replacement)
            self.assertEqual(result['event_id'], event)
            with store.transaction() as db:
                self.assertTrue(delivery.inspect_receipt(db, event, scope)['acknowledged'])

    def test_submit_failure_or_expired_lease_replays_same_intent(self):
        for failure in ('submit', 'expired'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temp:
                app, store, root, event, scope, epoch = self.make_event_app(temp)
                now = [100.0]
                calls = []
                def submit(row):
                    calls.append(row['invocation_id'])
                    if len(calls) == 1:
                        if failure == 'submit':
                            raise RuntimeError('submission interrupted')
                        now[0] += 31
                app._submit = submit
                with patch.object(delivery, '_monotonic_time', side_effect=lambda: now[0]):
                    expected = RuntimeError if failure == 'submit' else delivery.DependencyDeliveryError
                    with self.assertRaises(DependencyDeliveryAttemptError) as failure_context:
                        deliver_one(app, owner='host', epoch=epoch, lease_seconds=30)
                    self.assertIsInstance(failure_context.exception.__cause__, expected)
                    self.assertEqual(failure_context.exception.event_id, event)
                    self.assertEqual(failure_context.exception.scope, scope)
                    self.assertEqual(failure_context.exception.stage,
                                     'submit' if failure == 'submit' else 'acknowledge')
                    with store.transaction() as db:
                        saved = delivery.inspect_receipt(db, event, scope)
                        self.assertTrue(saved['consumed'])
                        self.assertFalse(saved['acknowledged'])
                        replacement = delivery.begin_host_epoch(db)
                    with patch.object(app, '_stage_ready_node', side_effect=AssertionError('must not replan')):
                        replay = deliver_one(app, owner='replacement', epoch=replacement, lease_seconds=30)
                    self.assertFalse(replay['first_consumption'])
                    self.assertEqual(len(calls), 2)
                    self.assertEqual(calls[0], calls[1])
                    with store.transaction() as db:
                        self.assertTrue(delivery.inspect_receipt(db, event, scope)['acknowledged'])


if __name__ == '__main__':
    unittest.main()
