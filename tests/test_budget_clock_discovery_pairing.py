"""Domain discovery must not separate the elapsed/wall clock pair."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import budget


class DiscoveryPairingTests(unittest.TestCase):
    def exercise(self, *, failed=False, override=False, windows=False):
        elapsed = [100.0]
        boot_id = '00000000-0000-0000-0000-000000000001'
        domain = ('windows-boot:' if windows else 'linux-boot:') + boot_id
        if failed:
            domain = budget._PROCESS_CLOCK_ID
        initial = budget.ClockCheckpoint(1000, 100, domain,
                                         'process' if failed else 'boot')
        envelope = budget.BudgetEnvelope(
            (budget.DeadlineConstraint('parent', 'parent', 1010),), initial)
        clock = SimpleNamespace(monotonic=lambda: elapsed[0],
                                time=lambda: elapsed[0] + 900)
        if not windows:
            clock.CLOCK_BOOTTIME = 7
            clock.clock_gettime = lambda _: elapsed[0]

        def discover(*args, **kwargs):
            elapsed[0] += .75
            if failed:
                raise OSError('domain discovery unavailable')
            return boot_id

        def native():
            elapsed[0] += .75
            return None if failed else (domain, elapsed[0])

        with patch.object(budget, 'time', clock), \
             patch.object(budget, 'os', SimpleNamespace(
                 getpid=lambda: budget._PROCESS_CLOCK_PID,
                 name='nt' if windows else 'posix')), \
             patch.object(budget.Path, 'read_text', side_effect=discover), \
             patch.object(budget, '_windows_boot_sample', side_effect=native):
            first = budget.sample_clock(**({'wall_time': 1000} if override else {}))
            retained = envelope.recheckpoint(sample=first)
            # No time passes between the next pair and projection. Discovery
            # elapsed must count once, even when wall_time is a retained floor.
            second = budget.ClockCheckpoint(1000.75, 100.75, domain,
                                           'process' if failed else 'boot')
            self.assertEqual(retained.view(sample=second).remaining_work_seconds, 9.25)
            self.assertEqual(retained.checkpoint.elapsed_at, 100.75)
            self.assertEqual(retained.checkpoint.wall_at, 1000.75)
            self.assertEqual(first.wall_at, 1000 if override else 1000.75)

    def test_linux_discovery_delay_is_counted_once(self):
        for override in (False, True):
            with self.subTest(override=override):
                self.exercise(override=override)

    def test_failed_linux_discovery_refreshes_process_sample(self):
        for override in (False, True):
            with self.subTest(override=override):
                self.exercise(failed=True, override=override)

    def test_windows_native_pair_and_failed_fallback(self):
        for failed in (False, True):
            for override in (False, True):
                with self.subTest(failed=failed, override=override):
                    self.exercise(failed=failed, override=override, windows=True)
