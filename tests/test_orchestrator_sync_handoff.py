"""A successful bridge pump hands off exact projections for one callback only."""
from threading import Event, Thread, RLock
from types import SimpleNamespace
import unittest
from unittest.mock import patch, Mock

from dispatcher_sdk.orchestrator.host import _Transport
from tests import test_orchestrator_sync_read as sync_read


class SyncHandoffTests(unittest.TestCase):
    setUp = sync_read.SyncReadTests.setUp

    def bridge(self):
        return _Transport(self.sdk, Event())

    def consume(self, command=None, task='task'):
        return self.sdk._consume_synchronized_projection(
            'execution', command or self.snapshot.command.to_dict(), 'run', task)

    def test_success_is_single_use_and_callback_scoped(self):
        bridge = self.bridge()
        report = bridge.pump()
        self.assertEqual(1, len(report.synchronized))
        def hook():
            self.assertIsNotNone(self.consume())
            self.assertIsNone(self.consume())
        bridge._invoke_progress_hook_after_pump(hook, report)
        self.assertIsNone(self.consume())
        bridge._invoke_progress_hook_after_pump(lambda: self.assertIsNone(self.consume()), None)

    def test_changed_projection_or_command_never_reuses(self):
        bridge = self.bridge()
        report = bridge.pump()
        self.kernel.claim_and_start('owner', execution_id='execution', lease_seconds=60)
        self.peer.sync_execution('execution')
        bridge._invoke_progress_hook_after_pump(lambda: self.assertIsNone(self.consume()), report)
        report = bridge.pump()
        command = self.snapshot.command.to_dict()
        command['payload'] = {'wrong': True}
        bridge._invoke_progress_hook_after_pump(
            lambda: self.assertIsNone(self.consume(command)), report)
        bridge._invoke_progress_hook_after_pump(
            lambda: self.assertIsNone(self.consume(task='new-task')), report)

    def test_failed_pump_and_public_override_provide_no_proof(self):
        bridge = self.bridge()
        with patch.object(self.sdk, '_notification_collection_ready', return_value=True), \
                patch.object(self.sdk, 'collect_notifications', side_effect=RuntimeError('collection failed')):
            with self.assertRaisesRegex(RuntimeError, 'collection failed'):
                bridge.pump()
        self.assertIsNone(self.consume())
        with patch.object(self.sdk, 'sync', return_value=1) as overridden:
            report = bridge.pump()
        overridden.assert_called_once_with()
        self.assertEqual((), report.synchronized)

    def test_callback_exception_resets_scope_and_threads_do_not_inherit(self):
        bridge = self.bridge()
        report = bridge.pump()
        observed = []
        def hook():
            thread = Thread(target=lambda: observed.append(self.consume()))
            thread.start()
            thread.join(2)
            self.assertFalse(thread.is_alive())
            self.assertIsNotNone(self.consume())
            raise RuntimeError('callback failed')
        with self.assertRaisesRegex(RuntimeError, 'callback failed'):
            bridge._invoke_progress_hook_after_pump(hook, report)
        self.assertEqual([None], observed)
        self.assertIsNone(self.consume())

    def test_agent_reconcile_reuses_once_then_foreground_syncs(self):
        from dispatcher_sdk.agents.application import AgentApp
        row = {'result': None, 'state': 'submitted', 'command': self.snapshot.command.to_dict(),
               'run_id': 'run', 'cancel_requested': False}
        app = SimpleNamespace(_lock=RLock(), _ensure_open=Mock(),
                              store=SimpleNamespace(get=Mock(return_value=row)),
                              coordination=SimpleNamespace(enabled=lambda _: False),
                              orchestrator=self.sdk)
        bridge = self.bridge()
        report = bridge.pump()
        with patch.object(self.sdk, 'sync_execution', wraps=self.sdk.sync_execution) as sync:
            bridge._invoke_progress_hook_after_pump(
                lambda: AgentApp._reconcile_one(app, 'task'), report)
            sync.assert_not_called()
            AgentApp._reconcile_one(app, 'task')
            sync.assert_called_once_with('execution')

    def test_sync_execution_override_cannot_supply_proof(self):
        bridge = self.bridge()
        with patch.object(self.sdk, 'sync_execution', return_value=self.snapshot):
            report = bridge.pump()
        self.assertEqual((), report.synchronized)
        bridge._invoke_progress_hook_after_pump(lambda: self.assertIsNone(self.consume()), report)
