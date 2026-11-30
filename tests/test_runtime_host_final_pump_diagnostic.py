"""A final-pump diagnostic failure cannot prove runtime cleanup."""

import sys
import threading
import time
import unittest

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


def _contains_exception(roots, wanted):
    """Inspect retained exception evidence without depending on one API shape."""
    pending = list(roots)
    seen = set()
    while pending:
        item = pending.pop()
        if item is wanted:
            return True
        if id(item) in seen:
            continue
        seen.add(id(item))
        if isinstance(item, BaseException):
            pending.extend((item.__cause__, item.__context__))
            pending.extend(vars(item).values())
        elif isinstance(item, (list, tuple, dict)):
            pending.extend(item.values() if isinstance(item, dict) else item)
    return False


class _Runtime:
    def __init__(self):
        self.close_entered = threading.Event()
        self.close_returned = threading.Event()

    def reap(self):
        pass

    def run_once(self):
        return None

    def close(self):
        self.close_entered.set()
        self.close_returned.set()


class _Bridge:
    def sweep(self, *, limit):
        return None

    def pump(self, *, limit):
        return None


class RuntimeHostFinalPumpDiagnosticTests(unittest.TestCase):
    def test_diagnostic_failure_does_not_claim_unperformed_close(self):
        for diagnostic in (RuntimeError('diagnostic formatter'), KeyboardInterrupt('diagnostic interrupt')):
            with self.subTest(diagnostic=type(diagnostic).__name__):
                self._case(diagnostic)

    def _case(self, diagnostic):
        formatted = threading.Event()

        class PumpError(RuntimeError):
            def __str__(self):
                formatted.set()
                raise diagnostic

        original = PumpError('final pump failure')
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge(), worker_count=1)
        fixture = {'host': host, 'runtime': runtime, 'threads': [], 'coordinator_errors': [],
                   'original': original, 'diagnostic': diagnostic}
        _RETAINED.append(fixture)
        original_run = host._run
        original_pump = host._pump
        def capture_coordinator():
            try:
                original_run()
            except BaseException as error:
                fixture['coordinator_errors'].append(error)
        def fail_final_pump():
            if host._stop_event.is_set():
                raise original
            return original_pump()
        host._run = capture_coordinator
        host._pump = fail_final_pump
        outcome = []
        try:
            host.start()
            deadline = time.monotonic() + 3
            while host.health().state != 'running' and time.monotonic() < deadline:
                threading.Event().wait(.01)
            self.assertEqual(host.health().state, 'running')
            def stop():
                try:
                    outcome.append(('return', host.stop(timeout=3)))
                except BaseException as error:
                    outcome.append(('error', error))
            owner = threading.Thread(target=stop, daemon=True)
            fixture['threads'].append(owner)
            owner.start()
            owner.join(5)
            self.assertFalse(owner.is_alive(), 'bounded stop owner remained active')
            self.assertEqual(len(outcome), 1)
            self.assertTrue(formatted.is_set(), 'final-pump diagnostic was not attempted')
            coordinator = host._coordinator
            self.assertIsNotNone(coordinator)
            coordinator.join(3)
            self.assertFalse(coordinator.is_alive())
            if outcome[0] == ('return', True):
                self.assertTrue(runtime.close_returned.is_set(),
                                'stop reported success without runtime.close returning')
            roots = [outcome, fixture['coordinator_errors']]
            roots.extend(vars(host).values())
            self.assertTrue(_contains_exception(roots, original), 'original pump error was lost')
            self.assertTrue(_contains_exception(roots, diagnostic), 'diagnostic error was lost')
            self.assertFalse(runtime.close_entered.is_set() and not runtime.close_returned.is_set(),
                             'runtime.close outcome is unknown')
        finally:
            primary = sys.exc_info()[1]
            fixture['primary'] = primary
            fixture['outcome'] = outcome
            if not fixture['threads'] and host._coordinator is not None:
                def cleanup_stop():
                    try:
                        fixture['cleanup_result'] = host.stop(timeout=3)
                    except BaseException as error:
                        fixture['cleanup_error'] = error
                cleanup_owner = threading.Thread(target=cleanup_stop, daemon=True)
                fixture['threads'].append(cleanup_owner)
                cleanup_owner.start()
            for thread in fixture['threads']:
                if thread.ident is not None:
                    thread.join(5)
            coordinator = host._coordinator
            if coordinator is not None and coordinator.ident is not None:
                coordinator.join(5)
            if (all(thread.ident is not None and not thread.is_alive() for thread in fixture['threads'])
                    and coordinator is not None and coordinator.ident is not None
                    and not coordinator.is_alive() and runtime.close_returned.is_set()):
                _RETAINED.remove(fixture)
            elif primary is None and (any(thread.ident is None or thread.is_alive() for thread in fixture['threads'])
                    or coordinator is None or coordinator.ident is None or coordinator.is_alive()):
                raise AssertionError('exact host owners remain unconfirmed; fixture retained')
