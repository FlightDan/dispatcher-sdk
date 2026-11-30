"""Exact immutable witness for future copied legacy Kernel completions."""
import contextlib
import dataclasses
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel._sqlite_schema import (KERNEL_SCHEMA_V17,
    validate_kernel_schema_v17, upgrade_kernel_schema_v17_to_v18, KERNEL_STORAGE_SCHEMA_VERSION)
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.storage_migration import upgrade_storage
from tests.test_execution_kernel_v2_p1 import make_result


class CopiedLegacyTerminalReadbackTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)

    def claim(self, name, retry_policy=None):
        self.kernel.submit(ExecutionCommandV2(name, 'key-'+name, 'registry', 'corr', None,
            'work', 1, retry_policy or RetryPolicy(), 30, {}))
        return self.kernel.claim_and_start('owner', execution_id=name)

    def read(self, lease, result, budget=None, **kwargs):
        return self.kernel._read_copied_legacy_witness(lease, result,
            budget_envelope=budget, timeout_seconds=2, **kwargs)

    def complete(self, lease, result, budget=None):
        return self.kernel._complete_copied_legacy_result(lease, result,
            budget_envelope=budget, timeout_seconds=2)

    def test_exact_witness_reopen_and_mismatches(self):
        lease = self.claim('exact'); result = make_result(self.kernel, lease)
        self.assertIsNone(self.read(lease, result))
        self.assertEqual(self.complete(lease, result).state, 'succeeded')
        decision = self.read(lease, result)
        self.assertEqual(decision['data']['result'], result.to_dict())
        for fake_lease, fake_result, budget in (
            (dataclasses.replace(lease, lease_id='different'), result, None),
            (lease, dataclasses.replace(result, value={'ok': False}), None),
            (lease, result, BudgetEnvelope((), sample_clock())),
        ):
            with self.assertRaises(StorageIsolationError):
                self.read(fake_lease, fake_result, budget)
        with self.assertRaises(ValueError):
            self.read(lease, result, max_bytes=64)
        other = SQLiteKernel(self.path)
        try:
            self.assertEqual(other._read_copied_legacy_witness(lease, result,
                budget_envelope=None, timeout_seconds=2), decision)
            with self.assertRaises(sqlite3.DatabaseError):
                other._connection.execute("UPDATE kernel_copied_legacy_witness SET decision_json='{}'")
            with self.assertRaises(sqlite3.DatabaseError):
                other._connection.execute('DELETE FROM kernel_copied_legacy_witness')
        finally:
            other.close()

    def test_interrupted_transaction_leaves_no_witness(self):
        lease = self.claim('rollback'); result = make_result(self.kernel, lease)
        method = self.kernel._write_copied_legacy_witness
        def interrupted(*args):
            method(*args)
            raise KeyboardInterrupt('after witness insert')
        with patch.object(self.kernel, '_write_copied_legacy_witness', side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt): self.complete(lease, result)
        self.assertEqual(self.kernel.get('rollback').state, 'running')
        self.assertIsNone(self.read(lease, result))
        self.assertEqual(self.complete(lease, result).state, 'succeeded')
        self.assertIsNotNone(self.read(lease, result))

    def test_actual_non_success_transition_and_old_generation(self):
        lease = self.claim('failed'); result = make_result(self.kernel, lease, status='failed')
        self.assertEqual(self.complete(lease, result).state, 'failed')
        self.assertEqual(self.read(lease, result)['event_type'], 'failed')
        with self.assertRaises(ValueError):
            self.read(dataclasses.replace(lease, fence=lease.fence+1), result)

    def test_retry_witness_survives_successor_claim(self):
        lease = self.claim('retry', RetryPolicy(max_attempts=2))
        result = make_result(self.kernel, lease, status='failed', retryable=True)
        self.assertEqual(self.complete(lease, result).state, 'queued')
        self.assertEqual(self.read(lease, result)['event_type'], 'retry_scheduled')
        successor = self.kernel.claim_and_start('other', execution_id='retry')
        self.assertGreater(successor.attempt, lease.attempt)
        self.assertEqual(self.read(lease, result)['event_type'], 'retry_scheduled')

    def test_retry_exhaustion_and_historical_result_without_witness(self):
        lease = self.claim('exhausted', RetryPolicy(max_attempts=1))
        result = make_result(self.kernel, lease, status='failed', retryable=True)
        self.assertEqual(self.complete(lease, result).state, 'dead')
        self.assertEqual(self.read(lease, result)['event_type'], 'retry_exhausted_dead')
        old = self.claim('old'); old_result = make_result(self.kernel, old)
        self.kernel.complete(old, old_result)
        self.assertIsNone(self.read(old, old_result))

    def test_commit_refusal_rolls_back_and_postcommit_ack_loss_recovers(self):
        lease = self.claim('commit-refused'); result = make_result(self.kernel, lease)
        physical = self.kernel._connection
        class InterruptedCommit:
            def __getattr__(self, name): return getattr(physical, name)
            def commit(self): raise KeyboardInterrupt('commit interrupted before SQLite commit')
        self.kernel._connection = InterruptedCommit()
        self.kernel._delivery_connection_owner = self.kernel._connection
        try:
            with self.assertRaises(KeyboardInterrupt): self.complete(lease, result)
        finally:
            self.kernel._connection = physical
            self.kernel._delivery_connection_owner = physical
        self.assertEqual(self.kernel.get('commit-refused').state, 'running')
        self.assertIsNone(self.read(lease, result))
        # Physical commit succeeds, then interruption hides its return value.
        class CommittedThenInterrupted:
            def __getattr__(self, name): return getattr(physical, name)
            def commit(self):
                physical.commit()
                raise KeyboardInterrupt('commit interrupted after SQLite commit')
        self.kernel._connection = CommittedThenInterrupted()
        self.kernel._delivery_connection_owner = self.kernel._connection
        try:
            with self.assertRaises(KeyboardInterrupt): self.complete(lease, result)
        finally:
            self.kernel._connection = physical
            self.kernel._delivery_connection_owner = physical
        self.assertEqual(self.kernel.get('commit-refused').state, 'succeeded')
        self.assertEqual(self.read(lease, result)['event_type'], 'succeeded')

    def test_corrupt_witness_is_not_proof(self):
        lease = self.claim('corrupt'); result = make_result(self.kernel, lease)
        self.complete(lease, result)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE kernel_copied_legacy_witness SET decision_json='{}' WHERE execution_id='corrupt'")
        with self.assertRaises(StorageIsolationError): self.read(lease, result)

    def test_original_budget_and_parked_effect(self):
        lease = self.claim('budget'); result = make_result(self.kernel, lease)
        budget = BudgetEnvelope((), sample_clock())
        self.assertEqual(self.complete(lease, result, budget).state, 'succeeded')
        self.assertEqual(self.read(lease, result, budget)['event_type'], 'succeeded')
        with self.assertRaises(StorageIsolationError): self.read(lease, result)
        parked = self.claim('parked'); parked_result = make_result(self.kernel, parked)
        self.kernel.prepare_effect(parked, effect_id='unfinished', name='send', request={})
        self.assertEqual(self.complete(parked, parked_result).state, 'recovery_required')
        self.assertIsNone(self.read(parked, parked_result))

    def test_oversized_mutable_payload_rejected_before_copy(self):
        lease = self.claim('large'); result = make_result(self.kernel, lease)
        result.value['large'] = 'x' * (30 * 1024 * 1024)
        started = time.monotonic()
        with self.assertRaises(ValueError):
            self.kernel._complete_copied_legacy_result(lease, result, budget_envelope=None, timeout_seconds=.1)
        self.assertLess(time.monotonic() - started, 1)
        self.assertEqual(self.kernel.get('large').state, 'running')

    def test_read_rejects_swapped_and_inherited_connection_owner(self):
        lease = self.claim('owner'); result = make_result(self.kernel, lease)
        self.complete(lease, result)
        physical = self.kernel._connection
        self.kernel._delivery_connection_owner = object()
        try:
            with self.assertRaises(StorageIsolationError): self.read(lease, result)
        finally:
            self.kernel._delivery_connection_owner = physical
        if not hasattr(os, 'fork'):
            return
        reader, writer = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(reader)
            try:
                self.read(lease, result)
            except StorageIsolationError:
                os.write(writer, b'rejected')
            else:
                os.write(writer, b'accepted')
            os.close(writer)
            os._exit(0)
        os.close(writer)
        try:
            self.assertEqual(os.read(reader, 16), b'rejected')
        finally:
            os.close(reader)
            os.waitpid(pid, 0)

    def test_write_rejects_swapped_and_fork_inherited_connection(self):
        lease = self.claim('write-owner'); result = make_result(self.kernel, lease)
        original = self.kernel._connection
        other = SQLiteKernel(self.path)
        try:
            self.kernel._connection = other._connection
            with self.assertRaises(StorageIsolationError): self.complete(lease, result)
        finally:
            self.kernel._connection = original
            other.close()
        self.assertEqual(self.kernel.get('write-owner').state, 'running')
        self.assertIsNone(self.read(lease, result))
        if not hasattr(os, 'fork'):
            return
        reader, writer = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(reader)
            try:
                self.complete(lease, result)
            except StorageIsolationError:
                os.write(writer, b'rejected')
            else:
                os.write(writer, b'accepted')
            os.close(writer)
            os._exit(0)
        os.close(writer)
        try:
            self.assertEqual(os.read(reader, 16), b'rejected')
        finally:
            os.close(reader)
            os.waitpid(pid, 0)
        self.assertEqual(self.kernel.get('write-owner').state, 'running')
        self.assertIsNone(self.read(lease, result))
        self.assertEqual(self.complete(lease, result).state, 'succeeded')

    def test_owner_change_before_commit_rolls_back_witness(self):
        lease = self.claim('owner-race'); result = make_result(self.kernel, lease)
        original = self.kernel._delivery_connection_owner
        method = self.kernel._write_copied_legacy_witness
        def change_owner(*args):
            value = method(*args)
            self.kernel._delivery_connection_owner = object()
            return value
        try:
            with patch.object(self.kernel, '_write_copied_legacy_witness', side_effect=change_owner):
                with self.assertRaises(StorageIsolationError): self.complete(lease, result)
        finally:
            self.kernel._delivery_connection_owner = original
        self.assertEqual(self.kernel.get('owner-race').state, 'running')
        self.assertIsNone(self.read(lease, result))

    def test_v17_explicit_copy_migration_does_not_create_historical_witness(self):
        path = Path(self.tmp.name) / 'v17'
        with contextlib.closing(sqlite3.connect(path, isolation_level=None)) as db, db:
            db.executescript(KERNEL_SCHEMA_V17)
            validate_kernel_schema_v17(db)
            upgrade_kernel_schema_v17_to_v18(db)
            self.assertEqual(db.execute('SELECT schema_version FROM kernel_schema_meta').fetchone()[0], 18)
            self.assertEqual(db.execute('SELECT count(*) FROM kernel_copied_legacy_witness').fetchone()[0], 0)
        target = Path(self.tmp.name) / 'upgraded'
        # Exercise the supported host copy path using a second untouched v17 file.
        source = Path(self.tmp.name) / 'v17-source'
        with contextlib.closing(sqlite3.connect(source, isolation_level=None)) as db, db:
            db.executescript(KERNEL_SCHEMA_V17)
        with maintenance_lease(source, 'tests', 'upgrade') as owner:
            report = upgrade_storage(source, target, lease=owner)
        self.assertEqual((report['source_version'], report['target_version']), (17, KERNEL_STORAGE_SCHEMA_VERSION))
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            self.assertEqual(db.execute('SELECT schema_version FROM kernel_schema_meta').fetchone()[0], 17)
        with contextlib.closing(sqlite3.connect(target)) as db, db:
            self.assertEqual(db.execute('SELECT count(*) FROM kernel_copied_legacy_witness').fetchone()[0], 0)


if __name__ == '__main__': unittest.main()
