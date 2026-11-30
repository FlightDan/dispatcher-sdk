"""Managed delivery after a process dies at the owned-result boundary."""
import contextlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import unittest

from dispatcher_sdk.execution_kernel import Kernel
import dispatcher_sdk
from tests._acceptance_evidence import retained_directory


def handler(payload, context):
    with open(os.environ['SDK_CRASH_INVOCATIONS'], 'a', encoding='utf-8') as stream:
        stream.write(payload['label'] + '\n')
        stream.flush()
        os.fsync(stream.fileno())
    return {'answer': payload['label']}

handler.__execution_kernel_revision__ = 'managed-delivery-crash-handler-v1'


def child(mode, root):
    (root / f'{mode}-import.json').write_text(json.dumps({
        'executable': sys.executable, 'package': dispatcher_sdk.__file__,
    }), encoding='utf-8')
    path = root / 'kernel.sqlite3'
    runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
    if mode == 'crash':
        original = runtime.kernel._complete_owned_handler_result
        def crash_after_commit(*args, **kwargs):
            committed = original(*args, **kwargs)
            if committed.state == 'succeeded':
                os._exit(73)
            return committed
        runtime.kernel._complete_owned_handler_result = crash_after_commit
        runtime.submit(runtime.command('work', execution_id='original', idempotency_key='original',
            correlation_id='original', timeout_seconds=10, payload={'label': 'original'}))
        runtime.run_once(execution_id='original')
        os._exit(74)
    try:
        reports = runtime.recover_completions(timeout_seconds=5)
        snapshot = runtime.kernel.get('original')
        runtime.submit(runtime.command('work', execution_id='next', idempotency_key='next',
            correlation_id='next', timeout_seconds=10, payload={'label': 'next'}))
        next_result = runtime.run_once(execution_id='next')
        output = {'reports': reports, 'original_state': snapshot.state,
                  'original_result': snapshot.result.to_dict(), 'next_state': next_result.state,
                  'next_result': next_result.result.to_dict()}
        (root / 'recovery.json').write_text(json.dumps(output), encoding='utf-8')
    finally:
        runtime.close()


def read_one(path, sql, args=()):
    with contextlib.closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db, db:
        return db.execute(sql, args).fetchall()


def run_child(base, mode, root, env):
    try:
        result = subprocess.run(base + [mode, str(root)], env=env, timeout=30,
                                capture_output=True, text=True)
    except subprocess.TimeoutExpired as error:
        def text_output(value):
            return value.decode('utf-8', 'replace') if isinstance(value, bytes) else value
        (root / f'{mode}-process.json').write_text(json.dumps(
            {'returncode': None, 'timeout': True, 'stdout': text_output(error.stdout),
             'stderr': text_output(error.stderr)}), encoding='utf-8')
        raise
    (root / f'{mode}-process.json').write_text(json.dumps(
        {'returncode': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}), encoding='utf-8')
    return result


class ManagedDeliveryCrashTests(unittest.TestCase):
    def test_owned_result_crash_reconciles_without_reinvocation(self):
        root = retained_directory('sdk-managed-delivery-crash-')
        print(f'managed_delivery_crash_evidence={root}', flush=True)
        kernel = root / 'kernel.sqlite3'
        journal = root / 'kernel.sqlite3.delivery.sqlite3'
        env = dict(os.environ, SDK_CRASH_INVOCATIONS=str(root / 'invocations'))
        base = [sys.executable, '-m', 'tests.test_runtime_managed_delivery_crash']
        first = run_child(base, 'crash', root, env)
        self.assertEqual(first.returncode, 73, (first.stdout, first.stderr))
        before = read_one(kernel, 'SELECT state,attempt,fence,result_json FROM kernel_executions WHERE execution_id=?', ('original',))
        self.assertEqual(len(before), 1)
        self.assertEqual(before[0][0], 'succeeded')
        original_result = json.loads(before[0][3])
        intent = read_one(journal, 'SELECT intent_id,execution_id,attempt,fence FROM settlement_preentry_intents WHERE execution_id=?', ('original',))
        self.assertEqual(len(intent), 1)
        self.assertEqual(intent[0][1:], ('original', before[0][1], before[0][2]))
        committed_authority = read_one(kernel, 'SELECT intent_id,execution_id,attempt,fence,protocol_version,'
            'registration_json,return_json,decision_json,decision_budget_json,decision_clock_json '
            'FROM kernel_completion_delivery_authority WHERE execution_id=?', ('original',))
        self.assertEqual(len(committed_authority), 1)
        self.assertEqual(committed_authority[0][:4], intent[0])
        self.assertEqual(read_one(journal, 'SELECT intent_id FROM settlement_delivery_proofs WHERE execution_id=?', ('original',)), [])
        self.assertEqual((root / 'invocations').read_text().splitlines(), ['original'])
        second = run_child(base, 'recover', root, env)
        self.assertEqual(second.returncode, 0, (second.stdout, second.stderr))
        recovery = json.loads((root / 'recovery.json').read_text())
        self.assertEqual(recovery['original_state'], 'succeeded')
        self.assertEqual(recovery['original_result'], original_result)
        self.assertTrue(any(item.get('intent_id') == intent[0][0] and item.get('state') == 'reconciled'
                            for item in recovery['reports']), recovery['reports'])
        proof = read_one(journal, 'SELECT intent_id,execution_id,attempt,fence,authority_json FROM settlement_delivery_proofs WHERE execution_id=?', ('original',))
        self.assertEqual(len(proof), 1)
        self.assertEqual(proof[0][:4], intent[0])
        authority = json.loads(proof[0][4])
        self.assertEqual(authority['decision'], original_result)
        self.assertEqual(authority['protocol_version'], committed_authority[0][4])
        for name, encoded in zip(('registration', 'return', 'decision', 'decision_budget', 'decision_clock'),
                                 committed_authority[0][5:]):
            self.assertEqual(authority[name], json.loads(encoded))
        self.assertEqual(recovery['next_state'], 'succeeded')
        self.assertEqual(recovery['next_result']['value'], {'answer': 'next'})
        self.assertEqual((root / 'invocations').read_text().splitlines(), ['original', 'next'])
        self.assertEqual(read_one(kernel, 'SELECT state,attempt,fence,result_json FROM kernel_executions WHERE execution_id=?', ('original',)), before)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] in ('crash', 'recover'):
        child(sys.argv[1], Path(sys.argv[2]))
    else:
        unittest.main()
