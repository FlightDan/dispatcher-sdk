"""A coordinator's unknown budget observation retains its control error."""
import inspect
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.budget import ClockCheckpoint
from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests.test_runtime_settlement import settlement_gated_success

_RETAINED = []


class MonitorUnknownErrorTests(unittest.TestCase):
    def test_monitor_unknown_is_a_nonretryable_control_error(self):
        root = Path(tempfile.mkdtemp(prefix='sdk-monitor-unknown-'))
        owned = {'root': root, 'threads': [], 'errors': []}
        _RETAINED.append(owned)
        runtime = Kernel.open_sqlite(root / 'kernel.sqlite3', {'work': settlement_gated_success}, isolation_mode='thread')
        owned['runtime'] = runtime
        name = 'monitor-unknown'
        ready, release, calls = (root / item for item in ('ready', 'release', 'calls'))
        monitor_seen = threading.Event()
        original = HandlerContext._monitor_budget
        results = []

        def monitor(context, *args, **kwargs):
            if context.command.execution_id == name and ready.exists() and not monitor_seen.is_set():
                caller = inspect.currentframe().f_back
                if (caller.f_code is not runtime._invoke_thread_owned.__func__.__code__
                        or caller.f_locals.get('self') is not runtime
                        or caller.f_locals.get('context') is not context):
                    raise AssertionError('unexpected monitor owner')
                owned['lease'] = context.lease
                sample = context._sample()
                unrelated = ClockCheckpoint(sample.wall_at, sample.elapsed_at, 'unrelated-test-clock')
                view = context.budget_envelope.view(sample=unrelated)
                if view.clock_status != 'unknown':
                    raise AssertionError('clock discontinuity was not unknown')
                monitor_seen.set()
                return view
            return original(context, *args, **kwargs)

        def drive():
            try:
                results.append(runtime.run_once(execution_id=name))
            except BaseException as error:
                owned['errors'].append(error)

        driver = threading.Thread(target=drive, daemon=True)
        owned['threads'].append(driver)
        started = False
        primary = None
        try:
            runtime.submit(runtime.command('work', execution_id=name, idempotency_key=name,
                correlation_id=name, timeout_seconds=5,
                payload={'ready': str(ready), 'release': str(release), 'call_log': str(calls)}))
            with patch.object(HandlerContext, '_monitor_budget', new=monitor):
                started = True
                driver.start()
                self.assertTrue(monitor_seen.wait(4))
                driver.join(4)
                self.assertFalse(driver.is_alive())
                self.assertEqual(owned['errors'], [])
                self.assertEqual(len(results), 1)
                current = runtime.kernel.get(name)
                lease = owned['lease']
                self.assertEqual((current.command.execution_id, current.attempt, current.fence),
                                 (name, lease.attempt, lease.fence))
                self.assertEqual(current.state, 'failed')
                self.assertEqual(current.result.status, 'failed')
                self.assertEqual(current.result.error.code, 'budget_clock_unknown')
                self.assertFalse(current.result.error.retryable)
                self.assertIsInstance(current.result.error.details, dict)
                json.dumps(current.result.error.details, allow_nan=False)
                self.assertIsNone(current.result.value)
                self.assertFalse(release.exists())
                self.assertEqual(calls.read_text().splitlines(), [name])
        except BaseException as error:
            primary = error
            owned['primary'] = error
            raise
        finally:
            failures = owned['cleanup_errors'] = []
            def attempt(fn):
                try:
                    return fn()
                except BaseException as error:
                    failures.append(error)
                    return None
            attempt(release.touch)
            ident = attempt(lambda: driver.ident)
            if ident is not None:
                attempt(lambda: driver.join(4))
            alive = attempt(driver.is_alive) if ident is not None else None
            if not started or (ident is not None and alive is False):
                def close():
                    try:
                        runtime.close()
                        owned['closed'] = True
                    except BaseException as error:
                        failures.append(error)
                closer = attempt(lambda: threading.Thread(target=close, daemon=True))
                if closer is not None:
                    owned['threads'].append(closer)
                    attempt(closer.start)
                    if attempt(lambda: closer.ident) is not None:
                        attempt(lambda: closer.join(4))
            states = [attempt(thread.is_alive) for thread in owned['threads']]
            errors = list(owned['errors']) + failures
            interrupts = [error for error in errors if not isinstance(error, Exception)]
            if interrupts and (primary is None or isinstance(primary, Exception)):
                selected = interrupts[0]
                owned['interrupt_context'], owned['interrupt_cause'] = selected.__context__, selected.__cause__
                raise selected.with_traceback(selected.__traceback__)
            if primary is None and errors:
                raise errors[0].with_traceback(errors[0].__traceback__)
            if primary is None and (not owned.get('closed') or any(state is not False for state in states)):
                self.fail('cleanup remains unknown; exact owners retained')
