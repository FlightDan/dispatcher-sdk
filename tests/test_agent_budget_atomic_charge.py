"""A rejected descendant must not consume another scope's allowance."""
import contextlib
import multiprocessing
import os
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.application_budget import ApplicationBudget, BudgetError


def _charge_crash_inside_transaction(path):
    class CrashBudget(ApplicationBudget):
        def _connect(self):
            db = super()._connect()
            db.create_function('crash_worker', 0, lambda: os._exit(23))
            return db
    budget = CrashBudget(path, clock=lambda: 10)
    budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                'agent_calls', 'crash', allow_settled=False)


def _charge_crash_after_commit(path):
    class CrashConnection(sqlite3.Connection):
        def commit(self):
            found = self.execute("SELECT 1 FROM application_reservations WHERE request_id='committed'").fetchone()
            super().commit()
            if found:
                os._exit(24)
    class CrashBudget(ApplicationBudget):
        def _connect(self):
            db = sqlite3.connect(self.path, timeout=5, factory=CrashConnection)
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('PRAGMA synchronous=FULL')
            return db
    budget = CrashBudget(path, clock=lambda: 10)
    budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                'agent_calls', 'committed', allow_settled=False)


class _Rows:
    def __init__(self, rows):
        self.rows = {row['invocation_id']: row for row in rows}

    def get(self, invocation_id):
        return self.rows[invocation_id]


class AgentBudgetAtomicChargeTests(unittest.TestCase):
    def test_unlimited_agent_scope_keeps_ancestor_limit_and_usage(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = ApplicationBudget(Path(directory) / 'budget.sqlite3', clock=lambda: 1)
            specifications = [
                {'run_id': 'run', 'owner': owner, 'unit': 'model_turns', 'allowance': allowance,
                 'deadline': 20}
                for owner, allowance in (('root', 1), ('child', None))
            ]
            budget._ensure_scopes(specifications)
            owners = ('root', 'child')
            budget._charge_agent_scopes('run', owners, 'model_turns', 'first', allow_settled=False)
            with self.assertRaises(BudgetError):
                budget._charge_agent_scopes('run', owners, 'model_turns', 'second', allow_settled=False)
            child = budget.inspect('run', 'child', 'model_turns')
            self.assertEqual(child['spent'], 1)
            self.assertIsNone(child['allowance'])

    @staticmethod
    def ledger(directory, *, clock=lambda: 10):
        budget = ApplicationBudget(Path(directory) / 'budget.sqlite', clock=clock)
        for owner in ('root', 'middle', 'leaf'):
            budget.create('run', owner, 'agent_calls', allowance=10, deadline=20)
        return budget

    def test_exhausted_intermediate_scope_does_not_charge_other_scopes(self):
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp.__new__(AgentApp)
            app.budget = ApplicationBudget(Path(directory) / 'budget.sqlite', clock=lambda: 10)
            rows = [
                {'run_id': 'run', 'invocation_id': 'root', 'parent_invocation_id': None},
                {'run_id': 'run', 'invocation_id': 'middle', 'parent_invocation_id': 'root'},
                {'run_id': 'run', 'invocation_id': 'leaf', 'parent_invocation_id': 'middle'},
            ]
            app.store = _Rows(rows)
            for owner, allowance in [('agents', 10), ('invocation:root', 10),
                                     ('invocation:middle', 1), ('invocation:leaf', 10)]:
                app.budget.create('run', owner, 'model_turns', allowance=allowance, deadline=100)
            app.budget.reserve('run', 'invocation:middle', 'model_turns', 'previous', amount=1)
            app.budget.settle('run', 'invocation:middle', 'model_turns', 'previous', actual=1)

            with self.assertRaises(BudgetError):
                app._charge(rows[-1], 'model_turns', 'rejected', allow_settled=False)

            for owner, spent in [('agents', 0), ('invocation:root', 0),
                                 ('invocation:middle', 1), ('invocation:leaf', 0)]:
                with self.subTest(owner=owner):
                    snapshot = app.budget.inspect('run', owner, 'model_turns')
                    self.assertEqual(snapshot['spent'], spent)
                    self.assertEqual(snapshot['reserved'], 0)

    def test_partial_legacy_receipts_with_archive_and_reservation_resume_once(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            budget.reserve('run', 'root', 'agent_calls', 'call', amount=1)
            budget.settle('run', 'root', 'agent_calls', 'call', actual=1)
            self.assertEqual(budget.archive_settled('run', 'root', 'agent_calls'), 1)
            budget.reserve('run', 'middle', 'agent_calls', 'call', amount=1)
            owners = ['root', 'middle', 'leaf']
            budget._charge_agent_scopes('run', owners, 'agent_calls', 'call', allow_settled=True)
            budget._charge_agent_scopes('run', owners, 'agent_calls', 'call', allow_settled=True)
            for owner in owners:
                snapshot = budget.inspect('run', owner, 'agent_calls')
                self.assertEqual((snapshot['spent'], snapshot['reserved']), (1, 0))

    def test_unknown_legacy_receipt_never_completes_partial_charge(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            budget.reserve('run', 'root', 'agent_calls', 'call', amount=1)
            budget.settle('run', 'root', 'agent_calls', 'call', actual=None)
            with self.assertRaises(BudgetError):
                budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                            'agent_calls', 'call', allow_settled=True)
            self.assertEqual(budget.inspect('run', 'root', 'agent_calls')['unknown_count'], 1)
            self.assertEqual(budget.inspect('run', 'middle', 'agent_calls')['spent'], 0)

    def test_exhausted_scope_does_not_extend_partial_legacy_charge(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            budget.reserve('run', 'root', 'agent_calls', 'call', amount=1)
            budget.settle('run', 'root', 'agent_calls', 'call', actual=1)
            budget.reserve('run', 'middle', 'agent_calls', 'previous', amount=10)
            budget.settle('run', 'middle', 'agent_calls', 'previous', actual=10)
            with self.assertRaisesRegex(BudgetError, 'exhausted'):
                budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                            'agent_calls', 'call', allow_settled=True)
            self.assertEqual(budget.inspect('run', 'root', 'agent_calls')['spent'], 1)
            self.assertEqual(budget.inspect('run', 'middle', 'agent_calls')['spent'], 10)
            self.assertEqual(budget.inspect('run', 'leaf', 'agent_calls')['spent'], 0)

    def test_same_model_attempt_in_two_threads_authorizes_only_once(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            barrier = threading.Barrier(2)
            results = []
            def charge():
                barrier.wait()
                try:
                    budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                                'agent_calls', 'attempt', allow_settled=False)
                except BudgetError:
                    results.append(False)
                else:
                    results.append(True)
            workers = [threading.Thread(target=charge) for _ in range(2)]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(5)
                self.assertFalse(worker.is_alive())
            self.assertEqual(sorted(results), [False, True])
            for owner in ('root', 'middle', 'leaf'):
                self.assertEqual(budget.inspect('run', owner, 'agent_calls')['spent'], 1)

    def test_deadline_crossing_rolls_back_all_new_charges_and_keeps_floor(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            samples = iter((10, 21))
            budget._clock = lambda: next(samples)
            with self.assertRaisesRegex(BudgetError, 'deadline'):
                budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                            'agent_calls', 'late', allow_settled=False)
            budget._clock = lambda: 11
            for owner in ('root', 'middle', 'leaf'):
                self.assertEqual(budget.inspect('run', owner, 'agent_calls')['spent'], 0)
                with self.assertRaisesRegex(BudgetError, 'deadline'):
                    budget.reserve('run', owner, 'agent_calls', 'after-rollback', amount=1)

    def test_process_crash_during_insert_rolls_back_all_scopes(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            with contextlib.closing(sqlite3.connect(budget.path)) as db, db:
                db.execute('CREATE TRIGGER crash_charge AFTER INSERT ON application_reservations '
                           'BEGIN SELECT crash_worker(); END')
            worker = multiprocessing.get_context('spawn').Process(
                target=_charge_crash_inside_transaction, args=(budget.path,))
            worker.start()
            worker.join(10)
            self.assertEqual(worker.exitcode, 23)
            with contextlib.closing(sqlite3.connect(budget.path)) as db, db:
                db.execute('DROP TRIGGER crash_charge')
            for owner in ('root', 'middle', 'leaf'):
                self.assertEqual(budget.inspect('run', owner, 'agent_calls')['spent'], 0)
            budget._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                        'agent_calls', 'crash', allow_settled=False)

    def test_process_loses_commit_receipt_does_not_reauthorize_send(self):
        with tempfile.TemporaryDirectory() as directory:
            budget = self.ledger(directory)
            worker = multiprocessing.get_context('spawn').Process(
                target=_charge_crash_after_commit, args=(budget.path,))
            worker.start()
            worker.join(10)
            self.assertEqual(worker.exitcode, 24)
            reopened = ApplicationBudget(budget.path, clock=lambda: 10)
            with self.assertRaisesRegex(BudgetError, 'already charged'):
                reopened._charge_agent_scopes('run', ['root', 'middle', 'leaf'],
                                              'agent_calls', 'committed', allow_settled=False)
            for owner in ('root', 'middle', 'leaf'):
                self.assertEqual(reopened.inspect('run', owner, 'agent_calls')['spent'], 1)


if __name__ == '__main__':
    unittest.main()
