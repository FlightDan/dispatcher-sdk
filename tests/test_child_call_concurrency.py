"""Real bounded child calls through one active handler context."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.orchestrator import Orchestrator
from tests._acceptance_evidence import retained_directory


class _ProbeHost:
    def __init__(self):
        self.runtime = None
        self.lock = threading.Lock()
        self.arrivals = []
        self.ready = threading.Event()
        self.release = threading.Event()
        self.record = {}

    def reset(self):
        self.arrivals = []
        self.ready.clear()
        self.release.clear()


_HOST = _ProbeHost()


def _child(payload, context):
    with _HOST.lock:
        _HOST.arrivals.append(context.command.execution_id)
        if len(_HOST.arrivals) == 2:
            _HOST.ready.set()
    if not _HOST.release.wait(8):
        raise RuntimeError('concurrent child gate timed out')
    return {'execution_id': context.command.execution_id, 'attempt': context.lease.attempt,
            'fence': context.lease.fence, 'correlation': context.command.correlation_id,
            'causation': context.command.causation_id}


def _controller(payload, context):
    engine = _HOST.runtime
    parent = context.command.execution_id
    _HOST.record['parent'] = {'id': parent, 'attempt': context.lease.attempt,
        'fence': context.lease.fence,
        'deadline': context.budget_envelope.view().effective_work_deadline_at}
    commands = []
    for index in range(3):
        identity = 'known-child:' + str(index)
        cmd = engine.command('child', execution_id=identity, idempotency_key=identity,
            correlation_id=context.command.correlation_id, causation_id=parent,
            timeout_seconds=12, payload={})
        # One host-side capture/submission at a time, outside concurrent waits.
        engine.submit_child(cmd, parent_lease=context.lease, budget_envelope=context.budget_envelope)
        commands.append(cmd)
    def wait_one(index):
        return context.children.wait_for(commands[index].execution_id,
                                         request_id='wait:' + str(index), timeout_seconds=12)
    _HOST.reset()
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(wait_one, index) for index in range(2)]
        try:
            if not _HOST.ready.wait(8):
                raise RuntimeError('two adopted children did not overlap')
            _HOST.record['wait_overlap'] = list(_HOST.arrivals)
            _HOST.record['parent_state'] = engine.kernel.get(parent).state
            try:
                wait_one(2)
            except Exception as exc:
                _HOST.record['wait_saturation'] = getattr(exc, 'code', type(exc).__name__)
            else:
                _HOST.record['wait_saturation'] = 'unexpected_success'
        finally:
            _HOST.release.set()
        _HOST.record['wait_results'] = [future.result(timeout=12) for future in futures]
    _HOST.reset()
    def run_one(index):
        return context.children.run('child', {}, request_id='run:' + str(index), timeout_seconds=12)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run_one, index) for index in range(2)]
        try:
            if not _HOST.ready.wait(8):
                raise RuntimeError('two run children did not overlap')
            _HOST.record['run_overlap'] = list(_HOST.arrivals)
            try:
                run_one(2)
            except Exception as exc:
                _HOST.record['run_saturation'] = getattr(exc, 'code', type(exc).__name__)
            else:
                _HOST.record['run_saturation'] = 'unexpected_success'
        finally:
            _HOST.release.set()
        _HOST.record['run_results'] = [future.result(timeout=12) for future in futures]
    return {'done': True}


_child.__execution_kernel_revision__ = 'concurrent-child-probe-v1'
_controller.__execution_kernel_revision__ = 'concurrent-controller-probe-v1'


class ConcurrentChildCallTests(unittest.TestCase):
    def test_concurrent_wait_and_run_respect_parent_and_capacity(self):
        try:
            self._exercise_concurrent_wait_and_run()
        except BaseException as error:
            try:
                facts = {'error_type': type(error).__name__, 'error': str(error),
                         'time': time.time(), 'interpreter': sys.executable,
                         'record': _HOST.record, 'arrivals': list(_HOST.arrivals),
                         'ready': _HOST.ready.is_set(), 'release': _HOST.release.is_set(),
                         'executions': {}}
                sdk = getattr(self, '_diagnostic_sdk', None)
                if sdk is not None:
                    for identity in ['parent:one'] + ['known-child:' + str(i) for i in range(3)]:
                        try:
                            facts['executions'][identity] = sdk.runtime.kernel.get(identity).to_dict()
                        except Exception as exc:
                            facts['executions'][identity] = {'error_type': type(exc).__name__}
                directory = retained_directory('sdk-child-concurrency-failure-')
                path = directory / 'evidence.json'
                path.write_text(json.dumps(facts, indent=2, default=str), encoding='utf-8')
                if hasattr(error, 'add_note'):
                    error.add_note('child concurrency evidence: ' + str(path))
                print('child_concurrency_evidence=' + str(path), flush=True)
            except BaseException:
                pass
            raise

    def _exercise_concurrent_wait_and_run(self):
        _HOST.record = {}
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        sdk = Orchestrator.open_sqlite(Path(directory.name) / 'sdk.sqlite',
            {'controller': _controller, 'child': _child}, isolation_mode='thread',
            child_capacity=2, max_child_depth=2)
        self._diagnostic_sdk = sdk
        self.addCleanup(sdk.close)
        _HOST.runtime = sdk.runtime
        sdk.create_run('run:concurrency', command_id='create')
        cmd = sdk.runtime.command('controller', execution_id='parent:one',
            idempotency_key='parent:one', correlation_id='run:concurrency',
            timeout_seconds=35, payload={})
        sdk.apply_operations('run:concurrency', command_id='dispatch', expected_revision=0,
            operations=[{'kind': 'add_task', 'task_id': 'parent', 'command': cmd.to_dict()},
                        {'kind': 'dispatch', 'task_id': 'parent'}])
        self.assertEqual(sdk.flush(), 1)
        snapshot = sdk.runtime.run_once(execution_id='parent:one')
        self.assertEqual(snapshot.state, 'succeeded', snapshot.to_dict())
        facts = _HOST.record
        self.assertEqual(len(facts['wait_overlap']), 2)
        self.assertEqual(len(facts['run_overlap']), 2)
        self.assertEqual(facts['parent_state'], 'running')
        self.assertEqual(facts['wait_saturation'], 'child_capacity_exhausted')
        self.assertEqual(facts['run_saturation'], 'child_capacity_exhausted')
        for item in facts['wait_results'] + facts['run_results']:
            self.assertEqual(item['status'], 'succeeded')
            self.assertEqual(item['correlation_id'], 'run:concurrency')
            self.assertEqual(item['causation_id'], 'parent:one')
            value = item['value']
            limits = sdk.runtime.kernel.get_execution_limits(value['execution_id'])
            self.assertEqual((limits['entry_attempt'], limits['entry_fence']),
                             (value['attempt'], value['fence']))
            self.assertEqual((limits['parent_execution_id'], limits['parent_attempt'], limits['parent_fence']),
                (facts['parent']['id'], facts['parent']['attempt'], facts['parent']['fence']))
            deadlines = [constraint['deadline_at'] for constraint in limits['envelope']['constraints']]
            self.assertLessEqual(min(deadlines), facts['parent']['deadline'])


if __name__ == '__main__':
    unittest.main()
