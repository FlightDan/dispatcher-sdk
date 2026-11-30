"""Legacy native entry uses its original window for transient storage admission."""
import contextlib
import sqlite3
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel._process_runtime import invoke_handler
from tests._acceptance_evidence import retained_directory
from tests.test_runtime_deadline_envelopes import command


class LegacyEntryAdmissionTests(unittest.TestCase):
    def make_context(self, kernel):
        cmd = command()
        kernel.submit(cmd)
        lease = kernel.claim_and_start('entry-retry-owner')
        envelope = kernel.prepare_execution_budget(lease)
        return HandlerContext(cmd, lease, HandlerEffects(kernel, lease, lambda: True),
            budget_envelope=envelope,
            service_spec={'_entry_startup_deadline': time.monotonic() + 1})

    def test_transient_real_writer_does_not_end_original_entry_window(self):
        root = retained_directory('sdk-legacy-entry-writer-')
        ready, released = threading.Event(), threading.Event()
        errors, calls = [], []
        with SQLiteKernel(str(root/'kernel.db')) as kernel:
            context = self.make_context(kernel)
            def writer():
                try:
                    with contextlib.closing(sqlite3.connect(root/'kernel.db', timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        ready.set()
                        time.sleep(.25)
                        db.rollback()
                except BaseException as error:
                    errors.append(repr(error))
                finally:
                    released.set()
            thread = threading.Thread(target=writer)
            thread.start()
            try:
                self.assertTrue(ready.wait(1))
                def handler(payload, ctx):
                    calls.append(released.is_set())
                    return 42
                outcome = invoke_handler(handler, context.command, context)
                self.assertEqual(outcome['kind'], 'ok', outcome)
                self.assertEqual(outcome['value'], 42)
                self.assertEqual(calls, [True])
                self.assertEqual(errors, [])
            finally:
                thread.join(2)
                context.close()

    def test_entry_record_ack_retry_reuses_exact_entry_envelope(self):
        root = retained_directory('sdk-legacy-entry-ack-')
        with SQLiteKernel(str(root/'kernel.db')) as kernel:
            context = self.make_context(kernel)
            original = kernel.record_execution_budget
            entries, calls = [], []
            def record(lease, envelope, **kwargs):
                entries.append(envelope)
                value = original(lease, envelope, **kwargs)
                if len(entries) == 1:
                    raise TimeoutError('committed entry acknowledgement interrupted')
                return value
            try:
                with patch.object(kernel, 'record_execution_budget', side_effect=record):
                    outcome = invoke_handler(lambda p,c: calls.append(1) or 42, context.command, context)
                self.assertEqual(outcome['kind'], 'ok', outcome)
                self.assertEqual(calls, [1])
                self.assertEqual(len(entries), 2)
                self.assertIs(entries[0], entries[1])
                self.assertEqual(kernel.get_execution_limits(context.command.execution_id)['envelope']['started_at'],
                                 entries[0].started_at)
            finally:
                context.close()

    def test_record_retry_keeps_original_startup_limit(self):
        root = retained_directory('sdk-legacy-entry-window-')
        with SQLiteKernel(str(root/'kernel.db')) as kernel:
            context = self.make_context(kernel)
            context._service_spec['_entry_startup_deadline'] = time.monotonic() + .08
            calls, entries = [], []
            def blocked_record(lease, envelope, **kwargs):
                entries.append(envelope)
                raise TimeoutError('original storage collision')
            began = time.monotonic()
            try:
                with patch.object(kernel, 'record_execution_budget', side_effect=blocked_record):
                    outcome = invoke_handler(lambda p,c: calls.append(1), context.command, context)
                self.assertEqual(outcome['kind'], 'error')
                self.assertEqual(outcome['message'], 'original storage collision')
                self.assertEqual(calls, [])
                self.assertGreater(len(entries), 1)
                self.assertTrue(all(e is entries[0] for e in entries))
                self.assertLess(time.monotonic() - began, .4)
            finally:
                context.close()

    def test_nontransient_record_error_is_not_retried(self):
        root = retained_directory('sdk-legacy-entry-invalid-')
        with SQLiteKernel(str(root/'kernel.db')) as kernel:
            context = self.make_context(kernel)
            calls = []
            try:
                with patch.object(kernel, 'record_execution_budget', side_effect=ValueError('invalid entry')) as record:
                    outcome = invoke_handler(lambda p,c: calls.append(1), context.command, context)
                self.assertEqual(outcome['message'], 'invalid entry')
                self.assertEqual(record.call_count, 1)
                self.assertEqual(calls, [])
            finally:
                context.close()
