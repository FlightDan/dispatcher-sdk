"""A retained legacy sample must not authorize a false timely completion."""
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.budget import sample_clock
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementJournal


# Access mutable fixture state through the module, rather than embedding it in
# the handler's registry revision. Each test owns and clears its fixture.
_case = None


def _return_with_retained_legacy_sample(payload, context):
    case = sys.modules[__name__]._case
    legacy = case.legacy
    sample_deadline = time.monotonic() + 3.0
    while True:
        try:
            _ = legacy.budget
            break
        except TimeoutError:
            if time.monotonic() >= sample_deadline:
                raise
    case.sampled = legacy.budget_envelope
    case.original_deadline = next(c.deadline_at for c in context.budget_envelope.constraints
                                  if c.origin_id == 'execution:job')
    case.entry_started_at = context.budget_envelope.started_at
    case.original_lease = context.lease.to_dict()
    # This ACK is committed on the actual handler thread after the legacy
    # observation but before the handler returns. Its lower floor must not
    # authenticate an earlier, still unpublished sample from another producer.
    case.wall[0] = case.base + 2
    context._kernel.submit(case.writer)
    with context._kernel._control_lock(5):
        case.markers_at_return = [tuple(row) for row in context._kernel._connection.execute(
            'SELECT execution_id,reason FROM kernel_budget_samples')]
    case.wall[0] = case.base + 1
    return 'HANDLER_RETURNED'


_return_with_retained_legacy_sample.__execution_kernel_revision__ = 'legacy-clock-order-v1'


class RuntimeLegacyClockOrderTests(unittest.TestCase):
    def test_v8_must_not_authorize_result_before_retained_legacy_sample(self):
        global _case
        with tempfile.TemporaryDirectory(prefix='sdk-v8-legacy-clock-order-') as directory:
            root = Path(directory)
            db = root / 'kernel'
            wall = [time.time()]
            case = SimpleNamespace(wall=wall, base=wall[0])
            _case = case
            initial = None
            runtime = None
            activation = None
            try:
                initial = Kernel.open_sqlite(db, {'work': _return_with_retained_legacy_sample},
                                             isolation_mode='thread', now=lambda: wall[0])
                binding = dict(source_id=initial._observation_source_id, kernel_path=db,
                    kernel_store_id=initial.kernel._completion_clock_store_id,
                    journal_incarnation_id='legacy-clock-order-v8')
                initial.close()
                initial = None
                SettlementJournal(root / 'source', source_id=binding['source_id'], kernel_path=db)
                SettlementJournal.upgrade_v4_provenance_copy(root / 'source', root / 'delivery',
                    **binding, operation_id='legacy-clock-order-copy', credential=None,
                    verify_host=lambda _credential, _claim: True)
                activation = SettlementIntentActivation.open_provenance_delivery(
                    root / 'delivery', **binding, deadline_at=time.monotonic() + (10 if os.name == 'nt' else 2))
                runtime = Kernel.open_sqlite(db, {'work': _return_with_retained_legacy_sample},
                    isolation_mode='thread', now=lambda: wall[0], lease_seconds=60,
                    delivery_activation=activation)
                def command(execution_id, timeout):
                    return runtime.command('work', execution_id=execution_id, idempotency_key=execution_id,
                        correlation_id=execution_id, timeout_seconds=timeout, payload={})
                job, sibling, case.writer = command('job', 10), command('sibling', 100), command('writer', 10)
                runtime.submit(job)
                runtime.submit(sibling)
                lease = runtime.kernel.claim_and_start('legacy-owner', execution_id='sibling', lease_seconds=60)
                envelope = runtime.kernel.prepare_execution_budget(lease, timeout_seconds=2).enter_handler(
                    100, origin_id='execution:sibling')
                envelope = runtime.kernel.confirm_handler_entry(lease, envelope, timeout_seconds=2)
                case.legacy = HandlerContext(sibling, lease,
                    HandlerEffects(runtime.kernel, lease, lambda: True), budget_envelope=envelope)
                # Controlled original wall observation, made through the real
                # public legacy budget path without changing the store clock.
                case.legacy._sample = lambda: sample_clock(wall_time=case.base + 30)

                result = runtime.run_once(execution_id='job')
                self.assertEqual(case.markers_at_return, [])
                self.assertEqual(case.sampled.checkpoint.wall_at, case.base + 30)
                self.assertGreater(case.sampled.checkpoint.wall_at, case.original_deadline)
                self.assertEqual(case.original_deadline, case.entry_started_at + 10)
                self.assertEqual((case.original_lease['execution_id'], case.original_lease['attempt'],
                                  case.original_lease['fence']), ('job', 1, 1))
                self.assertEqual(job.timeout_seconds, 10)
                # Publish the exact retained sample only after the return was
                # processed. This demonstrates the earlier undisclosed fact;
                # it must not retroactively justify a newly sampled deadline.
                retained = runtime.kernel.record_execution_budget(lease, case.sampled)
                published = runtime.kernel._sample_budget('sibling', retained, timeout_seconds=2)
                self.assertGreaterEqual(published.checkpoint.wall_at, case.sampled.checkpoint.wall_at)
                current = runtime.kernel.get('job')
                self.assertNotEqual(result.state, 'succeeded',
                    'v8 authorized a timely result despite an earlier unregistered sample past the original deadline: '
                    f'lease={case.original_lease!r}, deadline={case.original_deadline!r}, '
                    f'earlier_sample={case.sampled.checkpoint.wall_at!r}, '
                    f'published_floor={published.checkpoint.wall_at!r}, '
                    f'result={None if result.result is None else result.result.to_dict()!r}')
                self.assertNotEqual(current.state, 'succeeded')
            finally:
                if getattr(case, 'legacy', None) is not None:
                    case.legacy.close()
                if runtime is not None:
                    runtime.close()
                if activation is not None:
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))
                if initial is not None:
                    initial.close()
                _case = None


if __name__ == '__main__':
    unittest.main()
