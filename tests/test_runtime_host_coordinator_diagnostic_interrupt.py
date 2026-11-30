"""A coordinator diagnostic interrupt remains visible across host shutdown."""

import sys
import threading
import unittest

from dispatcher_sdk.execution_kernel.host import RuntimeHost


_RETAINED = []


def _contains_exception(roots, wanted):
    pending, seen = list(roots), set()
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
        elif isinstance(item, (tuple, list, dict)):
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


class CoordinatorDiagnosticInterruptTests(unittest.TestCase):
    def test_formatter_interrupt_is_visible_to_stop_caller(self):
        diagnostic = KeyboardInterrupt('coordinator diagnostic interrupt')
        formatted = threading.Event()

        class CoordinatorError(RuntimeError):
            def __str__(self):
                formatted.set()
                raise diagnostic

        original = CoordinatorError('coordinator failure')
        runtime = _Runtime()
        host = RuntimeHost(runtime, _Bridge(), worker_count=1)
        fixture = {'host': host, 'runtime': runtime, 'original': original,
                   'diagnostic': diagnostic, 'threads': [], 'coordinator_errors': []}
        _RETAINED.append(fixture)
        original_run = host._run
        def capture_coordinator():
            try:
                original_run()
            except BaseException as error:
                fixture['coordinator_errors'].append(error)
        def fail_wait(*args, **kwargs):
            raise original
        host._run = capture_coordinator
        host._wait = fail_wait
        outcome = []
        try:
            host.start()
            self.assertTrue(formatted.wait(3), 'coordinator error formatter did not run')
            coordinator = host._coordinator
            self.assertIsNotNone(coordinator)
            coordinator.join(5)
            self.assertFalse(coordinator.is_alive(), 'coordinator did not terminate')
            def stop():
                try:
                    outcome.append(('return', host.stop(timeout=3)))
                except BaseException as error:
                    outcome.append(('error', error))
            owner = threading.Thread(target=stop, daemon=True)
            fixture['threads'].append(owner)
            owner.start()
            owner.join(5)
            self.assertFalse(owner.is_alive(), 'stop owner did not terminate')
            self.assertEqual(len(outcome), 1)
            self.assertEqual(outcome[0][0], 'error',
                             'stop hid the coordinator diagnostic interrupt')
            self.assertIs(outcome[0][1], diagnostic)
            roots = [outcome, fixture['coordinator_errors']]
            roots.extend(vars(host).values())
            self.assertTrue(_contains_exception(roots, original), 'coordinator error was lost')
            self.assertTrue(_contains_exception(roots, diagnostic), 'diagnostic interrupt was lost')
            self.assertEqual(runtime.close_entered.is_set(), runtime.close_returned.is_set(),
                             'runtime close outcome is unconfirmed')
        finally:
            primary = sys.exc_info()[1]
            fixture['primary'], fixture['outcome'] = primary, outcome
            if not fixture['threads'] and host._coordinator is not None:
                def cleanup_stop():
                    try:
                        fixture['cleanup_result'] = host.stop(timeout=3)
                    except BaseException as error:
                        fixture['cleanup_error'] = error
                owner = threading.Thread(target=cleanup_stop, daemon=True)
                fixture['threads'].append(owner)
                owner.start()
            for thread in fixture['threads']:
                if thread.ident is not None:
                    thread.join(5)
            coordinator = host._coordinator
            if coordinator is not None and coordinator.ident is not None:
                coordinator.join(5)
            owners_done = (all(thread.ident is not None and not thread.is_alive()
                               for thread in fixture['threads'])
                           and coordinator is not None and coordinator.ident is not None
                           and not coordinator.is_alive())
            if owners_done and runtime.close_returned.is_set():
                _RETAINED.remove(fixture)
            elif primary is None and not owners_done:
                raise AssertionError('exact host owners remain unconfirmed; fixture retained')
