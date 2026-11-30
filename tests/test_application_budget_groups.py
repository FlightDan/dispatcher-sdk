import contextlib
import multiprocessing
import os
import sqlite3
import tempfile
import unittest

from dispatcher_sdk.application_budget import ApplicationBudget, BudgetError


def reserve_race(path, request, gate, queue, amount=7, allow_pending=False):
    budget = ApplicationBudget(path, clock=lambda: 10)
    gate.wait()
    try:
        queue.put(budget.reserve_group('run', ['root', 'child'], 'tokens', request,
                                       amount=amount, allow_pending=allow_pending)['spend_authorized'])
    except BudgetError:
        queue.put(False)


def crash_during_insert(path):
    class CrashBudget(ApplicationBudget):
        def _connect(self):
            db = super()._connect()
            db.create_function('crash_worker', 0, lambda: os._exit(23))
            return db
    CrashBudget(path, clock=lambda: 10).reserve_group('run', ['root', 'child'], 'tokens', 'crash', amount=5)


def crash_after_commit(path):
    class CrashConnection(sqlite3.Connection):
        def commit(self):
            has_group = self.execute("SELECT 1 FROM application_budget_groups WHERE request_id='committed'").fetchone()
            super().commit()
            if has_group:
                os._exit(24)
    class CrashBudget(ApplicationBudget):
        def _connect(self):
            db = sqlite3.connect(self.path, timeout=5, factory=CrashConnection)
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('PRAGMA synchronous=FULL')
            return db
    CrashBudget(path, clock=lambda: 10).reserve_group('run', ['root', 'child'], 'tokens', 'committed', amount=5)


class ApplicationBudgetGroupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = os.path.join(self.temp.name, 'budget.sqlite')
        self.now = 10
        self.budget = ApplicationBudget(self.path, clock=lambda: self.now)
        for owner in ('root', 'child'):
            self.budget.create('run', owner, 'tokens', allowance=10, deadline=20)

    def reserve(self, request='one', amount=7):
        return self.budget.reserve_group('run', ['root', 'child'], 'tokens', request, amount=amount)

    def test_unknown_replay_reconcile_and_legacy_guards(self):
        self.assertTrue(self.reserve()['spend_authorized'])
        self.assertFalse(self.reserve()['spend_authorized'])
        with self.assertRaises(BudgetError):
            self.budget.reserve_group('run', ['root'], 'tokens', 'one', amount=7)
        for owner in ('root', 'child'):
            with self.assertRaises(BudgetError):
                self.budget.settle('run', owner, 'tokens', 'one', actual=1)
            with self.assertRaises(BudgetError):
                self.budget.reserve('run', owner, 'tokens', 'one', amount=7)
        with self.assertRaises(BudgetError):
            self.budget.settle_group('run', ['root', 'child'], 'tokens', 'one', actual=8)
        self.budget.settle_group('run', ['root', 'child'], 'tokens', 'one', actual=None)
        reopened = ApplicationBudget(self.path, clock=lambda: 10)
        for owner in ('root', 'child'):
            self.assertEqual(reopened.inspect('run', owner, 'tokens')['unknown_count'], 1)
        self.assertFalse(reopened.reserve_group('run', ['child', 'root'], 'tokens', 'one', amount=7)['spend_authorized'])
        with self.assertRaises(BudgetError):
            reopened.reconcile_group('run', ['root', 'child'], 'tokens', 'one', actual=8)
        reopened.reconcile_group('run', ['root', 'child'], 'tokens', 'one', actual=4)
        for owner in ('root', 'child'):
            self.assertEqual(reopened.inspect('run', owner, 'tokens')['spent'], 4)
            self.assertEqual(reopened.archive_settled('run', owner, 'tokens'), 0)
        self.assertEqual(reopened.settle_group('run', ['root', 'child'], 'tokens', 'one', actual=4)['state'], 'settled')

    def test_collision_and_legacy_shared_usage(self):
        self.budget.reserve('run', 'root', 'tokens', 'old', amount=5)
        self.budget.settle('run', 'root', 'tokens', 'old', actual=5)
        with self.assertRaises(BudgetError):
            self.reserve('old', 5)
        with self.assertRaises(BudgetError):
            self.reserve('too-large', 6)
        self.assertEqual(self.budget.inspect('run', 'child', 'tokens')['reserved'], 0)
        self.assertTrue(self.reserve('fits', 5)['spend_authorized'])
        self.budget.settle_group('run', ['child', 'root'], 'tokens', 'fits', actual=4)
        with self.assertRaises(BudgetError):
            self.budget.reserve('run', 'root', 'tokens', 'next', amount=2)
        self.assertTrue(self.budget.reserve('run', 'child', 'tokens', 'next', amount=6)['spend_authorized'])

    def test_legacy_import_collision_is_atomic_and_legacy_replay_works(self):
        original = dict(allowance=10, deadline=20, spent=0, source='source',
                        reservations=[{'request_id': 'legacy', 'amount': 2, 'state': 'unknown'}])
        self.budget.import_legacy('run', 'existing', 'tokens', **original)
        self.assertTrue(self.reserve('group', 5)['spend_authorized'])
        colliding = dict(allowance=10, deadline=20, spent=0, source='source',
                         reservations=[{'request_id': 'group', 'amount': 2, 'state': 'unknown'}])
        with self.assertRaisesRegex(BudgetError, 'belongs to a group'):
            self.budget.import_legacy('run', 'other', 'tokens', **colliding)
        with self.assertRaisesRegex(BudgetError, 'unknown'):
            self.budget.inspect('run', 'other', 'tokens')
        self.assertEqual(self.budget.import_legacy('run', 'existing', 'tokens', **original)['unknown_count'], 1)
        self.budget.settle_group('run', ['root', 'child'], 'tokens', 'group', actual=3)
        for owner in ('root', 'child'):
            self.assertEqual(self.budget.inspect('run', owner, 'tokens')['spent'], 3)

    def test_rejection_persists_clock_floor_for_all_scopes(self):
        self.now = 21
        with self.assertRaises(BudgetError):
            self.reserve()
        self.now = 11
        with self.assertRaisesRegex(BudgetError, 'deadline'):
            self.reserve()
        for owner in ('root', 'child'):
            with self.assertRaisesRegex(BudgetError, 'deadline'):
                self.budget.reserve('run', owner, 'tokens', 'legacy', amount=1)

    def test_real_concurrent_overlapping_groups(self):
        ctx = multiprocessing.get_context('spawn')
        gate, queue = ctx.Event(), ctx.Queue()
        workers = [ctx.Process(target=reserve_race, args=(self.path, str(i), gate, queue)) for i in range(2)]
        for worker in workers:
            worker.start()
        gate.set()
        results = [queue.get(timeout=10) for _ in workers]
        for worker in workers:
            worker.join(10)
            self.assertEqual(worker.exitcode, 0)
        self.assertEqual(sorted(results), [False, True])
        for owner in ('root', 'child'):
            self.assertEqual(self.budget.inspect('run', owner, 'tokens')['reserved'], 7)

    def test_pending_group_bounds_share_capacity_without_reauthorizing(self):
        self.assertTrue(self.reserve('one',4)['spend_authorized'])
        reopened=ApplicationBudget(self.path,clock=lambda:10)
        with self.assertRaises(BudgetError):
            reopened.reserve_group('run',['root','child'],'tokens','two',amount=6)
        self.assertTrue(reopened.reserve_group('run',['root','child'],'tokens','two',amount=6,allow_pending=True)['spend_authorized'])
        self.assertFalse(reopened.reserve_group('run',['root','child'],'tokens','one',amount=4,allow_pending=True)['spend_authorized'])
        with self.assertRaises(BudgetError):
            reopened.reserve_group('run',['root','child'],'tokens','overflow',amount=1,allow_pending=True)
        reopened.settle_group('run',['root','child'],'tokens','one',actual=2)
        self.assertTrue(reopened.reserve_group('run',['root','child'],'tokens','three',amount=2,allow_pending=True)['spend_authorized'])
        for owner in ('root','child'):
            value=reopened.inspect('run',owner,'tokens')
            self.assertEqual((value['spent'],value['reserved']),(2,8))

    def test_real_concurrent_pending_groups_use_sum_of_bounds(self):
        ctx=multiprocessing.get_context('spawn')
        gate,queue=ctx.Event(),ctx.Queue()
        workers=[ctx.Process(target=reserve_race,args=(self.path,str(i),gate,queue,4,True)) for i in range(3)]
        for worker in workers:
            worker.start()
        gate.set()
        results=[queue.get(timeout=10) for _ in workers]
        for worker in workers:
            worker.join(10)
            self.assertEqual(worker.exitcode,0)
        self.assertEqual(sorted(results),[False,True,True])
        for owner in ('root','child'):
            self.assertEqual(self.budget.inspect('run',owner,'tokens')['reserved'],8)

    def test_pending_legacy_and_unknown_groups_still_block(self):
        self.budget.reserve('run','root','tokens','legacy',amount=1)
        with self.assertRaises(BudgetError):
            self.budget.reserve_group('run',['root','child'],'tokens','blocked',amount=9,allow_pending=True)
        self.budget.settle('run','root','tokens','legacy',actual=1)
        self.reserve('group',4)
        self.budget.settle_group('run',['root','child'],'tokens','group',actual=None)
        with self.assertRaises(BudgetError):
            self.budget.reserve_group('run',['root','child'],'tokens','blocked',amount=1,allow_pending=True)

    def test_process_crash_inside_transaction_rolls_back_all_scopes(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TRIGGER crash_group AFTER INSERT ON application_reservations BEGIN SELECT crash_worker(); END")
        ctx = multiprocessing.get_context('spawn')
        worker = ctx.Process(target=crash_during_insert, args=(self.path,))
        worker.start()
        worker.join(10)
        self.assertEqual(worker.exitcode, 23)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('DROP TRIGGER crash_group')
            self.assertEqual(db.execute('SELECT count(*) FROM application_budget_groups').fetchone()[0], 0)
        for owner in ('root', 'child'):
            self.assertEqual(self.budget.inspect('run', owner, 'tokens')['reserved'], 0)
        self.assertTrue(self.reserve('crash', 5)['spend_authorized'])

    def test_process_loses_receipt_after_commit_never_reauthorizes(self):
        ctx = multiprocessing.get_context('spawn')
        worker = ctx.Process(target=crash_after_commit, args=(self.path,))
        worker.start()
        worker.join(10)
        self.assertEqual(worker.exitcode, 24)
        reopened = ApplicationBudget(self.path, clock=lambda: 10)
        self.assertFalse(reopened.reserve_group('run', ['root', 'child'], 'tokens', 'committed', amount=5)['spend_authorized'])
        for owner in ('root', 'child'):
            self.assertEqual(reopened.inspect('run', owner, 'tokens')['reserved'], 5)

    def test_v3_upgrade_preserves_legacy_reservations(self):
        self.budget.reserve('run', 'root', 'tokens', 'old', amount=5)
        self.budget.settle('run', 'root', 'tokens', 'old', actual=3)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('DROP TABLE application_budget_groups')
            db.execute('UPDATE application_budget_meta SET version=3')
        upgraded = ApplicationBudget(self.path, clock=lambda: 10)
        self.assertEqual(upgraded.inspect('run', 'root', 'tokens')['spent'], 3)
        self.assertTrue(upgraded.reserve_group('run', ['root', 'child'], 'tokens', 'new', amount=7)['spend_authorized'])
        self.assertFalse(ApplicationBudget(self.path, clock=lambda: 10).reserve_group('run', ['root', 'child'], 'tokens', 'new', amount=7)['spend_authorized'])

    def test_v1_upgrade_preserves_spent_and_unknown_reservations(self):
        self.budget.reserve('run', 'root', 'tokens', 'spent', amount=4)
        self.budget.settle('run', 'root', 'tokens', 'spent', actual=3)
        self.budget.reserve('run', 'child', 'tokens', 'uncertain', amount=2)
        self.budget.settle('run', 'child', 'tokens', 'uncertain', actual=None)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            for table in ('application_budget_groups', 'application_budget_archive',
                          'application_budget_archive_totals', 'application_budget_imports'):
                db.execute(f'DROP TABLE {table}')
            db.execute('UPDATE application_budget_meta SET version=1')
        upgraded = ApplicationBudget(self.path, clock=lambda: 10)
        self.assertEqual(upgraded.inspect('run', 'root', 'tokens')['spent'], 3)
        self.assertEqual(upgraded.inspect('run', 'child', 'tokens')['unknown_count'], 1)
        with self.assertRaisesRegex(BudgetError, 'unknown or reservation pending'):
            upgraded.reserve_group('run', ['root', 'child'], 'tokens', 'new', amount=5)
        upgraded.reconcile('run', 'child', 'tokens', 'uncertain', actual=2)
        self.assertTrue(upgraded.reserve_group('run', ['root', 'child'], 'tokens', 'new', amount=5)['spend_authorized'])

    def test_deadline_crossing_before_commit_removes_entire_group(self):
        times = iter((10, 21))
        budget = ApplicationBudget(self.path, clock=lambda: next(times))
        with self.assertRaisesRegex(BudgetError, 'deadline'):
            budget.reserve_group('run', ['root', 'child'], 'tokens', 'late', amount=2)
        with contextlib.closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM application_budget_groups').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT count(*) FROM application_reservations').fetchone()[0], 0)
        for owner in ('root', 'child'):
            with self.assertRaisesRegex(BudgetError, 'deadline'):
                self.budget.reserve('run', owner, 'tokens', 'legacy', amount=1)


if __name__ == '__main__':
    unittest.main()
