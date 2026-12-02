"""Live monitor recovery uses its original control window and authority."""
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel


class MonitorTimeoutRecoveryTests(unittest.TestCase):
    def exercise(self, mode):
        for attempt in range(3):
            release = threading.Event()
            entered = threading.Event()
            unlock = threading.Event()
            lock_entered = threading.Event()
            timings = []
            finished = []
            calls = []
            blockers = []
            stop_checks = []
            uncommitted = []
            lock_deadlines = []

            def handler(payload, context):
                def external():
                    calls.append(context.lease.to_dict())
                    entered.set()
                    release.wait(8 if os.name == 'nt' else 5)
                    return 'external finished'
                return context.effects.execute_once('effect', 'external', {}, external)
            handler.__execution_kernel_revision__ = 'monitor-timeout-recovery-v1'

            with tempfile.TemporaryDirectory() as directory:
                runtime = Kernel.open_sqlite(Path(directory)/'kernel', {'work': handler},
                                            isolation_mode='thread', managed_delivery=True)
                command = runtime.command('work', execution_id='job', idempotency_key='job',
                                          correlation_id='job', timeout_seconds=2.5 if os.name == 'nt' else 1, payload={})
                runtime.submit(command)
                original = runtime.kernel._complete_monitor_timeout
                def park(lease, result, **kwargs):
                    self.assertEqual((result.execution_id, result.attempt, result.fence),
                                     (lease.execution_id, lease.attempt, lease.fence))
                    self.assertLessEqual(kwargs['strict_deadline'] - time.monotonic(), .1)
                    if mode == 'stop':
                        kwargs['strict_deadline'] = max(kwargs['strict_deadline'], time.monotonic() + 2.0)
                        check = kwargs['authority_check']
                        def revoke_at_precommit():
                            stop_checks.append(True)
                            if len(stop_checks) == 2:
                                uncommitted.append((runtime.kernel.get('job').state,
                                                    runtime.kernel.get_effect('effect').state))
                                runtime._stop_requested.set()
                            check()
                        kwargs['authority_check'] = revoke_at_precommit
                    if mode == 'lock':
                        def hold():
                            with runtime.kernel._control_lock(2):
                                lock_entered.set()
                                unlock.wait(2)
                        blocker = threading.Thread(target=hold)
                        blockers.append(blocker)
                        blocker.start()
                        self.assertTrue(lock_entered.wait(1))
                        # Release independently of the driver; its later reads may
                        # wait, but this recovery admission must retain its cutoff.
                        timer = threading.Timer(.6, unlock.set)
                        blockers.append(timer)
                        timer.start()
                        # Simulate scheduling/processing after the caller computed
                        # remaining time; transaction admission must recheck cutoff.
                        time.sleep(.06)
                        lock_deadlines.append(kwargs['strict_deadline'])
                    began = time.monotonic()
                    try:
                        return original(lease, result, **kwargs)
                    finally:
                        timings.append(time.monotonic()-began)
                        finished.append(time.monotonic())
                try:
                    with patch.object(runtime.kernel, '_complete_monitor_timeout', park):
                        snapshot = runtime.run_once(execution_id='job')
                    if entered.is_set() and not timings and attempt < 2:
                        continue
                    self.assertTrue(entered.is_set())
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(len(timings), 1)
                    self.assertEqual(runtime.kernel.get('job').command.deadline_at, command.deadline_at)
                    effect = runtime.kernel.get_effect('effect')
                    self.assertEqual((effect.execution_id, effect.attempt, effect.fence),
                                     ('job', calls[0]['attempt'], calls[0]['fence']))
                    if mode == 'normal':
                        self.assertEqual(snapshot.state, 'recovery_required')
                        self.assertEqual(effect.state, 'indeterminate')
                    else:
                        self.assertEqual(snapshot.state, 'running')
                        self.assertEqual(effect.state, 'performing')
                    self.assertIsNone(snapshot.result)
                    if mode == 'lock':
                        self.assertLess(finished[0], lock_deadlines[0] + .35)
                    if mode == 'stop':
                        self.assertEqual(len(stop_checks), 2)
                        self.assertTrue(runtime._stop_requested.is_set())
                        self.assertEqual(uncommitted, [('recovery_required', 'indeterminate')])
                    return
                finally:
                    unlock.set()
                    release.set()
                    for blocker in blockers:
                        blocker.join(3)
                    runtime.close()

    def test_managed_uncertain_effect_parks_without_legacy_return_clock(self):
        calls = []
        leases = []

        def handler(payload, context):
            leases.append(context.lease)
            def external():
                calls.append('external')
                raise OSError('uncertain external outcome')
            return context.effects.execute_once('uncertain', 'external', {}, external)
        handler.__execution_kernel_revision__ = 'uncertain-no-legacy-clock-v1'

        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel', {'work': handler},
                                        isolation_mode='thread', managed_delivery=True)
            command = runtime.command('work', execution_id='job', idempotency_key='job',
                                      correlation_id='job', timeout_seconds=5, payload={})
            runtime.submit(command)
            try:
                with patch('dispatcher_sdk.execution_kernel.runtime._capture_completion_time',
                           side_effect=AssertionError('recovery must not use legacy return clock')) as clock:
                    snapshot = runtime.run_once(execution_id='job')
                self.assertEqual(['external'], calls)
                self.assertEqual(1, len(leases))
                self.assertEqual('recovery_required', snapshot.state)
                self.assertIsNone(snapshot.result)
                effect = runtime.kernel.get_effect('uncertain')
                self.assertEqual('indeterminate', effect.state)
                self.assertEqual((effect.execution_id, effect.attempt, effect.fence),
                                 ('job', leases[0].attempt, leases[0].fence))
                self.assertEqual(command.deadline_at, snapshot.command.deadline_at)
                clock.assert_not_called()
            finally:
                runtime.close()

    def test_live_timeout_parks_exact_unfinished_effect(self):
        self.exercise('normal')

    def test_stop_before_recovery_commit_does_not_park(self):
        self.exercise('stop')

    def test_kernel_contention_does_not_restart_control_window(self):
        self.exercise('lock')
