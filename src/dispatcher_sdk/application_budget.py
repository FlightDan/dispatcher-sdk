"""Durable application-metered reservations, separate from Kernel budgets.

Amounts are non-negative integer minor units chosen by the host. A reservation
must be durable before an external operation starts. Unknown outcomes retain
that reservation and block additional reservations in the same budget scope.
This ledger cannot meter or fence external providers by itself.
"""
from __future__ import annotations

import math
import json
import os
from contextlib import closing, contextmanager
import sqlite3
import time
from pathlib import Path
from typing import Callable
import weakref

from ._sqlite_errors import DispatcherError
from .durability import configure_sqlite_connection
from .storage_connection import SQLiteWALPool

_STDLIB_CONNECT = sqlite3.connect

_MAX_RESERVATIONS = 10_000
_MAX_IMPORT_BYTES = 1_048_576


class BudgetError(DispatcherError, RuntimeError):
    """A budget operation is invalid or cannot safely proceed."""


# Stored in the existing NOT NULL allowance column. Public create/import
# still require finite allowances. Agent scopes retain a deadline and ledger.
_UNLIMITED_AGENT_COUNT = -1
_AGENT_COUNT_UNITS = frozenset({"agent_calls", "model_turns"})


def _name(value: str, label: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode("utf-8")) > 4096:
        raise ValueError(f"{label} must be a bounded nonempty string")
    return value


def _amount(value: int, label: str) -> int:
    if type(value) is not int or not 0 <= value <= (1 << 63) - 1:
        raise ValueError(f"{label} must be a nonnegative SQLite integer")
    return value


class ApplicationBudget:
    """SQLite-backed budget ledger keyed by Run, owner and unit.

    Each public operation is a separate SQLite transaction. Host identity,
    provider idempotency and authentic usage evidence remain host obligations.
    Each scope supports at most 10,000 unarchived reservations; settled
    entries may be archived while preserving exact replay and lifetime usage.
    Deadline enforcement depends on the host clock and provider integration.
    """

    def __init__(self, path: str | Path, *, clock: Callable[[], float] = time.time):
        if str(path) == ":memory:":
            raise ValueError("application budget requires a persistent SQLite file")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self.path, self._clock = str(path), clock
        self._pool = SQLiteWALPool(
            self.path,
            durability="full",
            timeout=5.0,
            use_participant=False,
            foreign_keys=True,
            enable_wal=True,
            auto_vacuum_incremental=True,
            row_factory=None,
        )
        self._pool_finalizer = weakref.finalize(self, self._pool.close)

        def _init_schema(db) -> None:
            db.execute("BEGIN IMMEDIATE")
            names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('application_budget_meta','application_budgets','application_reservations','application_budget_imports','application_budget_archive','application_budget_archive_totals','application_budget_groups')")}
            required = {'application_budget_meta', 'application_budgets', 'application_reservations'}
            if not names:
                db.execute("CREATE TABLE application_budget_meta (version INTEGER NOT NULL)")
                db.execute("INSERT INTO application_budget_meta VALUES(4)")
            else:
                if 'application_budget_meta' not in names:
                    raise BudgetError("incomplete application budget schema")
                version = db.execute("SELECT version FROM application_budget_meta").fetchall()
                expected = required if version == [(1,)] else required | {'application_budget_imports'}
                if version in ([(3,)], [(4,)]):
                    expected |= {'application_budget_archive', 'application_budget_archive_totals'}
                if version == [(4,)]:
                    expected.add('application_budget_groups')
                if version not in ([(1,)], [(2,)], [(3,)], [(4,)]):
                    raise BudgetError("unsupported application budget schema")
                if names != expected:
                    raise BudgetError("incomplete application budget schema")
                if version != [(4,)]:
                    db.execute("UPDATE application_budget_meta SET version=4")
            db.execute("""CREATE TABLE IF NOT EXISTS application_budgets (
                    run_id TEXT NOT NULL, owner TEXT NOT NULL, unit TEXT NOT NULL,
                    allowance INTEGER NOT NULL, deadline REAL NOT NULL, observed_at REAL NOT NULL,
                    PRIMARY KEY(run_id,owner,unit))""")
            db.execute("""CREATE TABLE IF NOT EXISTS application_reservations (
                    run_id TEXT NOT NULL, owner TEXT NOT NULL, unit TEXT NOT NULL, request_id TEXT NOT NULL,
                    amount INTEGER NOT NULL, state TEXT NOT NULL, actual INTEGER,
                    PRIMARY KEY(run_id,owner,unit,request_id),
                    FOREIGN KEY(run_id,owner,unit) REFERENCES application_budgets(run_id,owner,unit))""")
            db.execute("""CREATE TABLE IF NOT EXISTS application_budget_imports (
                    run_id TEXT NOT NULL, owner TEXT NOT NULL, unit TEXT NOT NULL,
                    source TEXT NOT NULL, spent INTEGER NOT NULL, manifest TEXT NOT NULL,
                    PRIMARY KEY(run_id,owner,unit),
                    FOREIGN KEY(run_id,owner,unit) REFERENCES application_budgets(run_id,owner,unit))""")
            db.execute("""CREATE TABLE IF NOT EXISTS application_budget_archive (
                    run_id TEXT NOT NULL, owner TEXT NOT NULL, unit TEXT NOT NULL, request_id TEXT NOT NULL,
                    amount INTEGER NOT NULL, actual INTEGER NOT NULL,
                    PRIMARY KEY(run_id,owner,unit,request_id),
                    FOREIGN KEY(run_id,owner,unit) REFERENCES application_budgets(run_id,owner,unit))""")
            db.execute("""CREATE TABLE IF NOT EXISTS application_budget_archive_totals (
                    run_id TEXT NOT NULL, owner TEXT NOT NULL, unit TEXT NOT NULL, spent TEXT NOT NULL,
                    PRIMARY KEY(run_id,owner,unit),
                    FOREIGN KEY(run_id,owner,unit) REFERENCES application_budgets(run_id,owner,unit))""")
            db.execute("""CREATE TABLE IF NOT EXISTS application_budget_groups (
                    run_id TEXT NOT NULL, unit TEXT NOT NULL, request_id TEXT NOT NULL,
                    manifest TEXT NOT NULL, amount INTEGER NOT NULL,
                    PRIMARY KEY(run_id,unit,request_id))""")
            db.commit()

        zero_file = False
        if (
            self.path != ":memory:"
            and sqlite3.connect is _STDLIB_CONNECT
            and type(self)._connect is ApplicationBudget._connect
        ):
            try:
                zero_file = (
                    (not os.path.exists(self.path) or os.path.getsize(self.path) == 0)
                    and not os.path.exists(self.path + "-wal")
                )
            except OSError:
                zero_file = False
        if zero_file:
            ok = False
            try:
                with self._pool.writer(configure=False) as db:
                    try:
                        db.execute("PRAGMA synchronous = 0")
                        _init_schema(db)
                    except BaseException:
                        if db.in_transaction:
                            db.rollback()
                        raise
                    configure_sqlite_connection(db, self.path, durability="full", timeout_seconds=5.0)
                    ok = True
            finally:
                if not ok:
                    self._pool.close()
            return
        with self._writer_conn() as db:
            fast_init = False
            if sqlite3.connect is _STDLIB_CONNECT and type(self)._connect is ApplicationBudget._connect:
                fast_init = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone() is None
                if fast_init:
                    db.execute("PRAGMA synchronous = 1")
            try:
                _init_schema(db)
            finally:
                if fast_init and not db.in_transaction:
                    db.execute("PRAGMA synchronous = 2")

    def close(self) -> None:
        """Close pooled writer and reader connections."""
        self._pool.close()

    @contextmanager
    def _writer_conn(self):
        if sqlite3.connect is not _STDLIB_CONNECT or type(self)._connect is not ApplicationBudget._connect:
            with self._pool._write_lock:
                with closing(self._connect()) as db:
                    try:
                        yield db
                    finally:
                        if db.in_transaction:
                            db.rollback()
            return
        with self._pool.writer() as db:
            try:
                yield db
            finally:
                if db.in_transaction:
                    db.rollback()

    @contextmanager
    def _reader_conn(self):
        if sqlite3.connect is not _STDLIB_CONNECT or type(self)._connect is not ApplicationBudget._connect:
            with closing(self._connect()) as db:
                db.execute("PRAGMA query_only = ON")
                try:
                    yield db
                finally:
                    if db.in_transaction:
                        db.rollback()
            return
        with self._pool.reader() as db:
            yield db

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute("PRAGMA foreign_keys=ON")
        configure_sqlite_connection(db, self.path, durability="full", timeout_seconds=5.0)
        return db

    def _now(self) -> float:
        value = self._clock()
        if type(value) not in (float, int) or not math.isfinite(value) or value < 0:
            raise BudgetError("budget clock is unknown")
        return float(value)

    @staticmethod
    def _reservations(db, scope, *, include_identity=False):
        """Read at most the supported history plus one overflow marker."""
        return db.execute("SELECT " + ("request_id, " if include_identity else "") +
                          "CASE WHEN typeof(amount)='integer' THEN amount END, "
                          "CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=16 THEN state END, "
                          "CASE WHEN typeof(actual)='integer' THEN actual END "
                          "FROM application_reservations WHERE run_id=? AND owner=? AND unit=? LIMIT ?",
                          (*scope, _MAX_RESERVATIONS + 1))

    @staticmethod
    def _scope(run_id: str, owner: str, unit: str) -> tuple[str, str, str]:
        return _name(run_id, "run_id"), _name(owner, "owner"), _name(unit, "unit")

    @staticmethod
    def _archived_spent(db, scope):
        row = db.execute("SELECT CASE WHEN typeof(spent)='text' AND length(spent)<=128 THEN spent END FROM application_budget_archive_totals WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
        if row is None:
            if db.execute("SELECT 1 FROM application_budget_archive WHERE run_id=? AND owner=? AND unit=? LIMIT 1", scope).fetchone():
                raise BudgetError('archived usage is unavailable')
            return 0
        value = row[0]
        if type(value) is not str or not value.isascii() or not value.isdigit() or str(int(value)) != value:
            raise BudgetError('invalid archived usage')
        return int(value)

    def create(self, run_id: str, owner: str, unit: str, *, allowance: int, deadline: float) -> dict:
        scope = self._scope(run_id, owner, unit)
        allowance = _amount(allowance, "allowance")
        if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
            raise ValueError("deadline must be finite and positive")
        deadline = float(deadline)
        with self._writer_conn() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT allowance,deadline FROM application_budgets WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
            if old is None:
                db.execute("INSERT INTO application_budgets VALUES(?,?,?,?,?,?)", (*scope, allowance, deadline, self._now()))
            elif old != (allowance, deadline):
                raise BudgetError("budget identity already has different terms")
            db.commit()
        return self.inspect(*scope)

    def _ensure_scopes(self, specifications: list[dict]) -> None:
        """Ensure a bounded set of immutable budget scopes in one transaction."""
        if type(specifications) is not list or len(specifications) > 64:
            raise ValueError("budget scopes must be a bounded list")
        items = []
        for item in specifications:
            if type(item) is not dict or set(item) != {"run_id", "owner", "unit", "allowance", "deadline"}:
                raise ValueError("invalid budget scope specification")
            scope = self._scope(item["run_id"], item["owner"], item["unit"])
            allowance = item["allowance"]
            allowance = (_UNLIMITED_AGENT_COUNT if allowance is None and scope[2] in _AGENT_COUNT_UNITS
                         else _amount(allowance, "allowance"))
            deadline = item["deadline"]
            if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
                raise ValueError("deadline must be finite and positive")
            items.append((scope, allowance, float(deadline)))
        if not items:
            return
        with self._reader_conn() as db:
            db.execute("BEGIN")
            try:
                all_ready = True
                for scope, allowance, deadline in items:
                    old = db.execute(
                        "SELECT allowance,deadline FROM application_budgets WHERE run_id=? AND owner=? AND unit=?",
                        scope,
                    ).fetchone()
                    if old != (allowance, deadline):
                        all_ready = False
                        break
                    self._inspect_scope(db, scope)
            finally:
                if db.in_transaction:
                    db.rollback()
            if all_ready:
                return
        with self._writer_conn() as db:
            db.execute("BEGIN IMMEDIATE")
            for scope, allowance, deadline in items:
                old = db.execute(
                    "SELECT allowance,deadline FROM application_budgets WHERE run_id=? AND owner=? AND unit=?",
                    scope).fetchone()
                if old is None:
                    db.execute("INSERT INTO application_budgets VALUES(?,?,?,?,?,?)",
                               (*scope, allowance, deadline, self._now()))
                elif old != (allowance, deadline):
                    raise BudgetError("budget identity already has different terms")
            for scope, _, _ in items:
                self._inspect_scope(db, scope)
            db.commit()

    def import_legacy(self, run_id: str, owner: str, unit: str, *, allowance: int,
                      deadline: float, spent: int, source: str, reservations: list[dict]) -> dict:
        """Import host-attested prior consumption and unresolved reservations atomically.

        The host must obtain authoritative settled usage (excluding the listed
        outstanding reservations) and a complete list of those reservations
        under its own writer isolation. ``source`` is
        provenance supplied by the host, not independently verified here. Each
        reservation has request_id, amount, and state (reserved or unknown).
        Repeat exactly the same manifest to recover an interrupted response.
        """
        scope = self._scope(run_id, owner, unit)
        allowance, spent = _amount(allowance, "allowance"), _amount(spent, "spent")
        source = _name(source, "source")
        if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
            raise ValueError("deadline must be finite and positive")
        if type(reservations) is not list or len(reservations) > _MAX_RESERVATIONS:
            raise ValueError("reservations must be a bounded list")
        items = []
        for item in reservations:
            if type(item) is not dict or set(item) != {"request_id", "amount", "state"}:
                raise ValueError("invalid legacy reservation")
            request = _name(item["request_id"], "request_id")
            amount = _amount(item["amount"], "amount")
            if item["state"] not in ("reserved", "unknown"):
                raise ValueError("invalid legacy reservation state")
            items.append((request, amount, item["state"]))
        items.sort()
        if len({item[0] for item in items}) != len(items):
            raise ValueError("duplicate legacy reservation")
        manifest = json.dumps({"allowance": allowance, "deadline": float(deadline), "spent": spent,
                               "source": source, "reservations": items}, separators=(",", ":"), sort_keys=True)
        if len(manifest.encode("utf-8")) > _MAX_IMPORT_BYTES:
            raise ValueError("legacy budget manifest exceeds the byte limit")
        with self._writer_conn() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT manifest FROM application_budget_imports WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
            if old is not None:
                if old[0] != manifest:
                    raise BudgetError("legacy budget import differs")
            else:
                if db.execute("SELECT 1 FROM application_budgets WHERE run_id=? AND owner=? AND unit=?", scope).fetchone():
                    raise BudgetError("budget already exists without this legacy import")
                for request, _, _ in items:
                    if db.execute("SELECT 1 FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?", (scope[0], scope[2], request)).fetchone():
                        raise BudgetError("legacy reservation identity belongs to a group")
                db.execute("INSERT INTO application_budgets VALUES(?,?,?,?,?,?)", (*scope, allowance, float(deadline), self._now()))
                db.execute("INSERT INTO application_budget_imports VALUES(?,?,?,?,?,?)", (*scope, source, spent, manifest))
                db.executemany("INSERT INTO application_reservations VALUES(?,?,?,?,?,?,NULL)",
                               [(*scope, request, amount, state) for request, amount, state in items])
            db.commit()
        return self.inspect(*scope)

    def reserve(self, run_id: str, owner: str, unit: str, request_id: str, *, amount: int) -> dict:
        scope = self._scope(run_id, owner, unit)
        request_id, amount = _name(request_id, "request_id"), _amount(amount, "amount")
        with self._writer_conn() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?", (scope[0], scope[2], request_id)).fetchone():
                raise BudgetError("reservation identity belongs to a group")
            budget = db.execute("SELECT allowance,deadline,observed_at FROM application_budgets WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
            if budget is None:
                raise BudgetError("budget is unknown")
            row = db.execute("SELECT amount,state,actual FROM application_reservations WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (*scope, request_id)).fetchone()
            if row is None:
                archived = db.execute("SELECT amount,actual FROM application_budget_archive WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (*scope, request_id)).fetchone()
                if archived is not None:
                    row = (archived[0], 'settled', archived[1])
            if row is not None:
                if row[0] != amount:
                    raise BudgetError("reservation identity already has different amount")
                return self._receipt(scope, request_id, row)
            now = max(self._now(), budget[2])
            db.execute("UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?", (now, *scope))
            # Commit clock advancement even when the deadline has passed, so a
            # backwards clock cannot revive this scope on a later request.
            if now >= budget[1]:
                db.commit()
                raise BudgetError("budget deadline elapsed")
            entries = self._reservations(db, scope)
            imported = db.execute("SELECT spent FROM application_budget_imports WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
            used = (imported[0] if imported else 0) + self._archived_spent(db, scope)
            count = 0
            for reserved, state, actual in entries:
                count += 1
                if count > _MAX_RESERVATIONS:
                    raise BudgetError("budget reservation history exceeds the limit")
                if type(reserved) is not int or reserved < 0:
                    raise BudgetError("invalid budget reservation amount")
                if state in ("unknown", "reserved"):
                    db.commit()
                    raise BudgetError("budget usage is unknown or reservation pending")
                if state != "settled" or type(actual) is not int or actual < 0:
                    raise BudgetError("invalid budget reservation state")
                used += actual if state == "settled" else reserved
            if count >= _MAX_RESERVATIONS:
                db.commit()
                raise BudgetError("budget reservation history is full")
            if used + amount > budget[0]:
                db.commit()
                raise BudgetError("budget allowance exhausted")
            now = max(self._now(), now)
            db.execute("UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?", (now, *scope))
            if now >= budget[1]:
                db.commit()
                raise BudgetError("budget deadline elapsed")
            db.execute("INSERT INTO application_reservations VALUES(?,?,?,?,?,'reserved',NULL)", (*scope, request_id, amount))
            now = max(self._now(), now)
            db.execute("UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?", (now, *scope))
            if now >= budget[1]:
                db.execute("DELETE FROM application_reservations WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (*scope, request_id))
                db.commit()
                raise BudgetError("budget deadline elapsed")
            db.commit()
            receipt = self._receipt(scope, request_id, (amount, "reserved", None))
            receipt["spend_authorized"] = True
            return receipt

    @staticmethod
    def _receipt(scope, request_id, row):
        return {"run_id": scope[0], "owner": scope[1], "unit": scope[2], "request_id": request_id,
                "reserved": row[0], "state": row[1], "actual": row[2], "spend_authorized": False}

    def _charge_agent_scopes(self, run_id, owners, unit, request_id, *, allow_settled):
        """Atomically charge one Agent attempt to its complete ancestor chain.

        Legacy single-scope entries remain valid receipts. A partially recorded
        legacy charge is completed only if every missing scope can accept it in
        the same transaction. Model attempts never gain send authority on replay.
        This operation is internal to AgentApp, which owns the ancestor list.
        """
        run_id, unit = _name(run_id, 'run_id'), _name(unit, 'unit')
        request_id = _name(request_id, 'request_id')
        if type(owners) not in (tuple, list) or not owners or type(allow_settled) is not bool:
            raise ValueError('invalid Agent charge scopes')
        owners = [_name(owner, 'owner') for owner in owners]
        owner_set = set(owners)
        if len(owner_set) != len(owners):
            raise ValueError('Agent charge scopes must be distinct')
        with self._writer_conn() as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?',
                          (run_id, unit, request_id)).fetchone():
                raise BudgetError('reservation identity belongs to a group')
            records = db.execute(
                'SELECT owner,amount,state,actual,0 FROM application_reservations '
                'WHERE run_id=? AND unit=? AND request_id=? UNION ALL '
                "SELECT owner,amount,'settled',actual,1 FROM application_budget_archive "
                'WHERE run_id=? AND unit=? AND request_id=? LIMIT ?',
                (run_id, unit, request_id, run_id, unit, request_id, len(owners) + 1)).fetchall()
            existing = {}
            for owner, amount, state, actual, archived in records:
                if (owner not in owner_set or owner in existing or amount != 1 or
                        state not in ('reserved', 'settled') or
                        (state == 'reserved' and (actual is not None or archived)) or
                        (state == 'settled' and actual != 1)):
                    raise BudgetError('Agent charge identity has conflicting receipts')
                existing[owner] = state
            if existing and not allow_settled:
                raise BudgetError('inference request was already charged; uncertain calls cannot replay')

            missing = [owner for owner in owners if owner not in existing]
            missing_set = set(missing)
            # Existing complete receipts were accepted without a new deadline
            # check by the legacy API; dispatch separately checks authority.
            if not missing:
                db.execute("UPDATE application_reservations SET state='settled',actual=1 "
                           "WHERE run_id=? AND unit=? AND request_id=? AND state='reserved'",
                           (run_id, unit, request_id))
                db.commit()
                return

            now = self._now()
            budgets = {}
            for owner in owners:
                row = db.execute('SELECT allowance,deadline,observed_at FROM application_budgets '
                                 'WHERE run_id=? AND owner=? AND unit=?', (run_id, owner, unit)).fetchone()
                if row is not None:
                    floor = max(now, row[2])
                    db.execute('UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?',
                               (floor, run_id, owner, unit))
                    budgets[owner] = (row[0], row[1], floor)
            db.execute('SAVEPOINT agent_charge')
            try:
                if len(budgets) != len(owners):
                    raise BudgetError('budget is unknown')
                for owner in missing:
                    allowance, deadline, floor = budgets[owner]
                    if floor >= deadline:
                        raise BudgetError('budget deadline elapsed')
                    scope = (run_id, owner, unit)
                    imported = db.execute('SELECT spent FROM application_budget_imports '
                                          'WHERE run_id=? AND owner=? AND unit=?', scope).fetchone()
                    used = (imported[0] if imported else 0) + self._archived_spent(db, scope)
                    count = 0
                    for reserved, state, actual in self._reservations(db, scope):
                        count += 1
                        if count > _MAX_RESERVATIONS:
                            raise BudgetError('budget reservation history exceeds the limit')
                        if type(reserved) is not int or reserved < 0:
                            raise BudgetError('invalid budget reservation amount')
                        if state in ('unknown', 'reserved'):
                            raise BudgetError('budget usage is unknown or reservation pending')
                        if state != 'settled' or type(actual) is not int or actual < 0:
                            raise BudgetError('invalid budget reservation state')
                        used += actual
                    if count >= _MAX_RESERVATIONS:
                        raise BudgetError('budget reservation history is full')
                    if allowance != _UNLIMITED_AGENT_COUNT and used + 1 > allowance:
                        raise BudgetError('budget allowance exhausted')
                db.executemany("INSERT INTO application_reservations VALUES(?,?,?,?,1,'settled',1)",
                               [(run_id, owner, unit, request_id) for owner in missing])
                db.execute("UPDATE application_reservations SET state='settled',actual=1 "
                           "WHERE run_id=? AND unit=? AND request_id=? AND state='reserved'",
                           (run_id, unit, request_id))
                now = self._now()
                expired = False
                for owner in owners:
                    floor = max(now, budgets[owner][2])
                    db.execute('UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?',
                               (floor, run_id, owner, unit))
                    expired |= owner in missing_set and floor >= budgets[owner][1]
                if expired:
                    raise BudgetError('budget deadline elapsed')
            except BudgetError:
                db.execute('ROLLBACK TO agent_charge')
                db.execute('RELEASE agent_charge')
                # Preserve a later clock observation even if charge admission
                # failed after inserting the candidate receipts.
                for owner, (_, _, floor) in budgets.items():
                    db.execute('UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?',
                               (max(now, floor), run_id, owner, unit))
                db.commit()
                raise
            db.execute('RELEASE agent_charge')
            db.commit()

    @staticmethod
    def _group_identity(run_id, owners, unit, request_id):
        run_id = _name(run_id, 'run_id')
        unit = _name(unit, 'unit')
        request_id = _name(request_id, 'request_id')
        if type(owners) not in (list, tuple) or not 1 <= len(owners) <= 64:
            raise ValueError('owners must be a list or tuple of 1 to 64 distinct owners')
        owners = sorted(_name(owner, 'owner') for owner in owners)
        if len(set(owners)) != len(owners):
            raise ValueError('owners must be distinct')
        manifest = json.dumps(owners, ensure_ascii=True, separators=(',', ':'))
        if len(manifest.encode('utf-8')) > _MAX_IMPORT_BYTES:
            raise ValueError('group manifest exceeds the byte limit')
        return run_id, owners, unit, request_id, manifest

    def reserve_group(self, run_id: str, owners: list[str] | tuple[str, ...], unit: str,
                      request_id: str, *, amount: int, allow_pending: bool = False) -> dict:
        """Reserve one bound in every scope atomically, authorizing only the first commit.

        The host supplies the complete ancestor set and must use a unique request
        identity. A lost response is never permission to send. Group reservations
        share usage with single-scope operations but cannot be settled or archived
        by them. Group records are retained and count toward the history limit.
        With allow_pending, in-flight bounds consume their full reserved amount;
        unknown outcomes still block admission. The default remains serial.
        """
        if type(allow_pending) is not bool:
            raise ValueError('allow_pending must be a boolean')
        run_id, owners, unit, request_id, manifest = self._group_identity(run_id, owners, unit, request_id)
        amount = _amount(amount, 'amount')
        with self._writer_conn() as db:
            db.execute('BEGIN IMMEDIATE')
            budgets = {}
            now = self._now()
            for owner in owners:
                scope = (run_id, owner, unit)
                budget = db.execute('SELECT allowance,deadline,observed_at FROM application_budgets WHERE run_id=? AND owner=? AND unit=?', scope).fetchone()
                if budget is not None:
                    floor = max(now, budget[2])
                    db.execute('UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?', (floor, *scope))
                    budgets[owner] = (budget[0], budget[1], floor)
            inserted = False
            try:
                if len(budgets) != len(owners):
                    raise BudgetError('budget is unknown')
                group = db.execute('SELECT manifest,amount FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?', (run_id, unit, request_id)).fetchone()
                if group is not None:
                    if group != (manifest, amount):
                        raise BudgetError('group identity already has different terms')
                    rows = self._group_rows(db, run_id, owners, unit, request_id, amount)
                    db.commit()
                    return {'state': rows[0][1], 'actual': rows[0][2], 'reserved': amount, 'spend_authorized': False}
                if db.execute('SELECT 1 FROM application_reservations WHERE run_id=? AND unit=? AND request_id=? UNION ALL SELECT 1 FROM application_budget_archive WHERE run_id=? AND unit=? AND request_id=? LIMIT 1', (run_id, unit, request_id, run_id, unit, request_id)).fetchone():
                    raise BudgetError('reservation identity already belongs to another request')
                for owner in owners:
                    allowance, deadline, floor = budgets[owner]
                    if floor >= deadline:
                        raise BudgetError('budget deadline elapsed')
                    scope = (run_id, owner, unit)
                    imported = db.execute('SELECT spent FROM application_budget_imports WHERE run_id=? AND owner=? AND unit=?', scope).fetchone()
                    used = (imported[0] if imported else 0) + self._archived_spent(db, scope)
                    count = 0
                    for pending_id, reserved, state, actual in self._reservations(db, scope, include_identity=True):
                        count += 1
                        if count > _MAX_RESERVATIONS:
                            raise BudgetError('budget reservation history exceeds the limit')
                        if type(reserved) is not int or reserved < 0:
                            raise BudgetError('invalid budget reservation amount')
                        if state == 'reserved' and allow_pending:
                            if actual is not None:
                                raise BudgetError('invalid pending reservation state')
                            group = db.execute('SELECT manifest,amount FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?',
                                               (run_id, unit, pending_id)).fetchone()
                            if group is None:
                                raise BudgetError('budget usage is unknown or reservation pending')
                            try:
                                members = json.loads(group[0])
                                _, members, _, _, canonical = self._group_identity(run_id, members, unit, pending_id)
                            except (ValueError, TypeError, RecursionError) as exc:
                                raise BudgetError('invalid pending group manifest') from exc
                            if group != (canonical, reserved) or owner not in members:
                                raise BudgetError('invalid pending group bound')
                            self._group_rows(db, run_id, members, unit, pending_id, reserved)
                            used += reserved
                            continue
                        if state in ('unknown', 'reserved'):
                            raise BudgetError('budget usage is unknown or reservation pending')
                        if state != 'settled' or type(actual) is not int or actual < 0:
                            raise BudgetError('invalid budget reservation state')
                        used += actual
                    if count >= _MAX_RESERVATIONS:
                        raise BudgetError('budget reservation history is full')
                    if used + amount > allowance:
                        raise BudgetError('budget allowance exhausted')
                db.execute('INSERT INTO application_budget_groups VALUES(?,?,?,?,?)', (run_id, unit, request_id, manifest, amount))
                inserted = True
                db.executemany("INSERT INTO application_reservations VALUES(?,?,?,?,?,'reserved',NULL)", [(run_id, owner, unit, request_id, amount) for owner in owners])
                now = self._now()
                expired = False
                for owner in owners:
                    floor = max(now, budgets[owner][2])
                    db.execute('UPDATE application_budgets SET observed_at=? WHERE run_id=? AND owner=? AND unit=?', (floor, run_id, owner, unit))
                    expired |= floor >= budgets[owner][1]
                if expired:
                    raise BudgetError('budget deadline elapsed')
            except BudgetError:
                if inserted:
                    db.execute('DELETE FROM application_reservations WHERE run_id=? AND unit=? AND request_id=?', (run_id, unit, request_id))
                    db.execute('DELETE FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?', (run_id, unit, request_id))
                db.commit()
                raise
            db.commit()
            return {'state': 'reserved', 'actual': None, 'reserved': amount, 'spend_authorized': True}

    @staticmethod
    def _group_rows(db, run_id, owners, unit, request_id, amount):
        rows = db.execute('SELECT owner,amount,state,actual FROM application_reservations WHERE run_id=? AND unit=? AND request_id=? ORDER BY owner', (run_id, unit, request_id)).fetchall()
        if [row[0] for row in rows] != owners or any(row[1] != amount for row in rows):
            raise BudgetError('group reservation is incomplete or conflicting')
        states = {(row[2], row[3]) for row in rows}
        if len(states) != 1:
            raise BudgetError('group reservation outcomes conflict')
        state, actual = next(iter(states))
        if (state not in ('reserved', 'unknown', 'settled') or
                (state == 'settled' and (type(actual) is not int or not 0 <= actual <= amount)) or
                (state != 'settled' and actual is not None)):
            raise BudgetError('invalid group reservation outcome')
        return [(row[1], row[2], row[3]) for row in rows]

    def settle_group(self, run_id: str, owners: list[str] | tuple[str, ...], unit: str,
                     request_id: str, *, actual: int | None) -> dict:
        """Settle all scopes together, or retain an unknown outcome with None."""
        return self._settle_group(run_id, owners, unit, request_id, actual=actual, reconcile=False)

    def reconcile_group(self, run_id: str, owners: list[str] | tuple[str, ...], unit: str,
                        request_id: str, *, actual: int) -> dict:
        """Resolve an unknown group with host-authenticated authoritative usage."""
        if actual is None:
            raise ValueError('reconciliation requires an actual amount')
        return self._settle_group(run_id, owners, unit, request_id, actual=actual, reconcile=True)

    def _settle_group(self, run_id, owners, unit, request_id, *, actual, reconcile):
        run_id, owners, unit, request_id, manifest = self._group_identity(run_id, owners, unit, request_id)
        if actual is not None:
            actual = _amount(actual, 'actual')
        with self._writer_conn() as db:
            db.execute('BEGIN IMMEDIATE')
            group = db.execute('SELECT manifest,amount FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?', (run_id, unit, request_id)).fetchone()
            if group is None or group[0] != manifest:
                raise BudgetError('group identity is unknown or differs')
            amount = _amount(group[1], 'reserved amount')
            if actual is not None and actual > amount:
                raise BudgetError('actual exceeds reserved amount')
            row = self._group_rows(db, run_id, owners, unit, request_id, amount)[0]
            target = 'unknown' if actual is None else 'settled'
            if row[1:] != (target, actual):
                if row[1] == 'settled' or (row[1] == 'unknown' and not reconcile) or (reconcile and row[1] != 'unknown'):
                    raise BudgetError('reservation outcome conflicts with existing state')
                db.execute('UPDATE application_reservations SET state=?,actual=? WHERE run_id=? AND unit=? AND request_id=?', (target, actual, run_id, unit, request_id))
            db.commit()
            return {'state': target, 'actual': actual, 'reserved': amount, 'spend_authorized': False}

    def settle(self, run_id: str, owner: str, unit: str, request_id: str, *, actual: int | None) -> dict:
        """Record exact usage, or retain an unknown outcome with ``actual=None``."""
        return self._settle(run_id, owner, unit, request_id, actual=actual, reconcile=False)

    def reconcile(self, run_id: str, owner: str, unit: str, request_id: str, *, actual: int) -> dict:
        """Resolve an unknown outcome using host-provided authoritative usage."""
        if actual is None:
            raise ValueError("reconciliation requires an actual amount")
        return self._settle(run_id, owner, unit, request_id, actual=actual, reconcile=True)

    def _settle(self, run_id, owner, unit, request_id, *, actual, reconcile):
        scope, request_id = self._scope(run_id, owner, unit), _name(request_id, "request_id")
        if actual is not None:
            actual = _amount(actual, "actual")
        target = "unknown" if actual is None else "settled"
        with self._writer_conn() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM application_budget_groups WHERE run_id=? AND unit=? AND request_id=?", (scope[0], scope[2], request_id)).fetchone():
                raise BudgetError("reservation identity belongs to a group")
            row = db.execute("SELECT amount,state,actual FROM application_reservations WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (*scope, request_id)).fetchone()
            if row is None:
                archived = db.execute("SELECT amount,actual FROM application_budget_archive WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (*scope, request_id)).fetchone()
                if archived is not None:
                    row = (archived[0], 'settled', archived[1])
            if row is None:
                raise BudgetError("reservation is unknown")
            if row[1] == target and row[2] == actual:
                return self._receipt(scope, request_id, row)
            if row[1] == "settled" or (row[1] == "unknown" and not reconcile) or (reconcile and row[1] != "unknown"):
                raise BudgetError("reservation outcome conflicts with existing state")
            db.execute("UPDATE application_reservations SET state=?,actual=? WHERE run_id=? AND owner=? AND unit=? AND request_id=?", (target, actual, *scope, request_id))
            db.commit()
            return self._receipt(scope, request_id, (row[0], target, actual))

    def inspect(self, run_id: str, owner: str, unit: str) -> dict:
        scope = self._scope(run_id, owner, unit)
        with self._reader_conn() as db:
            db.execute("BEGIN")
            try:
                return self._inspect_scope(db, scope)
            finally:
                if db.in_transaction:
                    db.rollback()

    def _inspect_scope(self, db, scope):
        budget = db.execute("SELECT allowance,deadline FROM application_budgets WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
        if budget is None:
            raise BudgetError("budget is unknown")
        rows = self._reservations(db, scope)
        imported = db.execute("SELECT spent,source FROM application_budget_imports WHERE run_id=? AND owner=? AND unit=?", scope).fetchone()
        reserved = unknown = pending = 0
        spent = (imported[0] if imported else 0) + self._archived_spent(db, scope)
        for count, (amount, state, actual) in enumerate(rows, 1):
            if count > _MAX_RESERVATIONS:
                raise BudgetError("budget reservation history exceeds the limit")
            if type(amount) is not int or amount < 0:
                raise BudgetError("invalid budget reservation amount")
            if state == "settled":
                if type(actual) is not int or actual < 0:
                    raise BudgetError("invalid budget reservation state")
                spent += actual
            else:
                if state not in ("reserved", "unknown") or actual is not None:
                    raise BudgetError("invalid budget reservation state")
                reserved += amount
                unknown += state == "unknown"
                pending += 1
        allowance = None if budget[0] == _UNLIMITED_AGENT_COUNT else budget[0]
        return {"run_id": scope[0], "owner": scope[1], "unit": scope[2],
                "allowance": allowance, "deadline": budget[1], "spent": spent,
                "reserved": reserved, "unknown_count": unknown, "admission_blocked": bool(pending),
                "legacy_source": imported[1] if imported else None,
                "available": None if unknown or allowance is None else max(0, allowance - spent - reserved)}

    def archive_settled(self, run_id: str, owner: str, unit: str, *, limit: int = 100) -> int:
        """Atomically move up to 500 settled requests while retaining exact replay.

        Archive records are never deleted and disk use grows with request count.
        Pending/unknown reservations are never moved. Host storage integrity and
        writer isolation are required for the accumulated total to remain valid.
        """
        scope = self._scope(run_id, owner, unit)
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError('archive limit must be between 1 and 500')
        with self._writer_conn() as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM application_budgets WHERE run_id=? AND owner=? AND unit=?', scope).fetchone() is None:
                raise BudgetError('budget is unknown')
            total = self._archived_spent(db, scope)
            rows = db.execute("SELECT CASE WHEN typeof(r.request_id)='text' AND length(CAST(r.request_id AS BLOB))<=4096 THEN r.request_id END,r.amount,r.actual FROM application_reservations r WHERE r.run_id=? AND r.owner=? AND r.unit=? AND r.state='settled' AND NOT EXISTS (SELECT 1 FROM application_budget_groups g WHERE g.run_id=r.run_id AND g.unit=r.unit AND g.request_id=r.request_id) ORDER BY r.request_id LIMIT ?", (*scope, limit)).fetchall()
            for request_id, amount, actual in rows:
                _name(request_id, 'request_id')
                if type(amount) is not int or amount < 0 or type(actual) is not int or actual < 0:
                    raise BudgetError('invalid settled reservation')
                total += actual
            if len(str(total)) > 128:
                raise BudgetError('archived usage exceeds limit')
            for request_id, amount, actual in rows:
                db.execute('INSERT INTO application_budget_archive VALUES(?,?,?,?,?,?)', (*scope, request_id, amount, actual))
                db.execute('DELETE FROM application_reservations WHERE run_id=? AND owner=? AND unit=? AND request_id=? AND state=\'settled\'', (*scope, request_id))
            if rows:
                db.execute('INSERT INTO application_budget_archive_totals VALUES(?,?,?,?) ON CONFLICT(run_id,owner,unit) DO UPDATE SET spent=excluded.spent', (*scope, str(total)))
            db.commit()
            return len(rows)
