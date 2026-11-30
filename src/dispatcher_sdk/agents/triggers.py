"""Agent-owned trigger epochs and root-bound occurrence journal.

The caller verifies state-event authority. Journal records never constitute an
SDK receipt. All methods accept the caller's AgentStore transaction so a root
and its occurrence can commit or roll back together.
"""
from __future__ import annotations

import json
import math
import time

from .store import AgentConflictError, encode


class TriggerError(ValueError):
    pass


def _text(value, name):
    if type(value) is not str or not value.strip() or len(value) > 4096:
        raise TriggerError(name + ' must be a nonempty bounded string')
    return value


def _clock(value):
    value = time.time() if value is None else value
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise TriggerError('invalid trigger clock')
    return value


class TriggerJournal:
    def __init__(self, store):
        self.store = store
        with store.transaction() as db:
            db.execute('CREATE TABLE IF NOT EXISTS agent_trigger_schema(version INTEGER NOT NULL)')
            versions = db.execute('SELECT version FROM agent_trigger_schema').fetchall()
            if not versions:
                db.execute('INSERT INTO agent_trigger_schema VALUES(1)')
            elif len(versions) != 1 or versions[0][0] != 1:
                raise TriggerError('unsupported trigger schema')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_trigger_epochs(
                role TEXT NOT NULL, epoch INTEGER NOT NULL, config_version TEXT NOT NULL,
                policy TEXT NOT NULL, cursor INTEGER, created REAL NOT NULL, PRIMARY KEY(role,epoch))''')
            db.execute('CREATE TABLE IF NOT EXISTS agent_trigger_current(role TEXT PRIMARY KEY, epoch INTEGER NOT NULL)')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_trigger_occurrences(
                role TEXT NOT NULL, epoch INTEGER NOT NULL, source_id TEXT NOT NULL, payload TEXT NOT NULL,
                request_id TEXT NOT NULL UNIQUE, invocation_id TEXT NOT NULL UNIQUE, run_id TEXT NOT NULL UNIQUE,
                slot INTEGER, PRIMARY KEY(role,epoch,source_id))''')
            db.execute('CREATE TABLE IF NOT EXISTS agent_trigger_control(id INTEGER PRIMARY KEY CHECK(id=1), paused INTEGER NOT NULL CHECK(paused IN (0,1)))')
            db.execute('INSERT OR IGNORE INTO agent_trigger_control VALUES(1,0)')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_trigger_exclusions(
                role TEXT NOT NULL, epoch INTEGER NOT NULL, source_id TEXT NOT NULL,
                PRIMARY KEY(role,epoch,source_id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_trigger_baselines(
                role TEXT NOT NULL, epoch INTEGER NOT NULL, PRIMARY KEY(role,epoch))''')

    def get_paused(self, db):
        return bool(db.execute('SELECT paused FROM agent_trigger_control WHERE id=1').fetchone()[0])

    def set_paused(self, db, paused):
        if type(paused) is not bool:
            raise TriggerError('paused must be a boolean')
        db.execute('UPDATE agent_trigger_control SET paused=? WHERE id=1', (int(paused),))

    def baseline(self, db, role, epoch, source_ids):
        """Initialize exclusions once, including when no source has yet completed."""
        _text(role, 'role')
        row = db.execute('''SELECT e.policy FROM agent_trigger_current c JOIN agent_trigger_epochs e
            ON e.role=c.role AND e.epoch=c.epoch WHERE c.role=? AND c.epoch=?''', (role, epoch)).fetchone()
        if row is None or json.loads(row['policy'])['mode'] != 'state':
            raise TriggerError('baseline requires a current state epoch')
        ids = list(source_ids)
        for source_id in ids:
            _text(source_id, 'source id')
        inserted = db.execute('INSERT OR IGNORE INTO agent_trigger_baselines VALUES(?,?)',
                              (role, epoch)).rowcount
        if not inserted:
            return
        db.executemany('INSERT OR IGNORE INTO agent_trigger_exclusions VALUES(?,?,?)',
                       ((role, epoch, source_id) for source_id in ids))

    def excluded(self, db, role, epoch, source_id):
        _text(role, 'role'); _text(source_id, 'source id')
        return db.execute('SELECT 1 FROM agent_trigger_exclusions WHERE role=? AND epoch=? AND source_id=?',
                          (role, epoch, source_id)).fetchone() is not None

    def install_epoch(self, db, role, config_version, policy, *, now=None):
        """Install current frozen config; call for all roles at host activation."""
        _text(role, 'role'); _text(config_version, 'config version')
        if type(policy) is not dict or set(policy) != {'mode', 'events', 'interval_seconds', 'session_key'}:
            raise TriggerError('invalid trigger policy')
        encoded = encode(policy)
        mode, interval = policy['mode'], policy['interval_seconds']
        if mode not in ('inputs_ready', 'call', 'message', 'schedule', 'state'):
            raise TriggerError('invalid trigger mode')
        if mode == 'schedule' and (type(interval) is not int or interval < 1):
            raise TriggerError('invalid schedule interval')
        if mode != 'schedule' and interval is not None:
            raise TriggerError('interval requires schedule')
        row = db.execute('''SELECT e.* FROM agent_trigger_current c JOIN agent_trigger_epochs e
            ON e.role=c.role AND e.epoch=c.epoch WHERE c.role=?''', (role,)).fetchone()
        if row is not None and row['config_version'] == config_version and row['policy'] == encoded:
            return row['epoch']
        if row is None:
            previous = db.execute('SELECT MAX(epoch) FROM agent_trigger_epochs WHERE role=?', (role,)).fetchone()[0]
            epoch = 1 if previous is None else previous + 1
        else:
            epoch = row['epoch'] + 1
        created = _clock(now)
        cursor = int(created // interval) * interval if mode == 'schedule' else None
        db.execute('INSERT INTO agent_trigger_epochs VALUES(?,?,?,?,?,?)', (role, epoch, config_version, encoded, cursor, created))
        db.execute('INSERT INTO agent_trigger_current VALUES(?,?) ON CONFLICT(role) DO UPDATE SET epoch=excluded.epoch', (role, epoch))
        return epoch

    def deactivate_missing(self, db, active_roles):
        """Retire removed roles without deleting their immutable history."""
        roles = set(active_roles)
        for role in roles:
            _text(role, 'role')
        for row in db.execute('SELECT role FROM agent_trigger_current').fetchall():
            if row['role'] not in roles:
                db.execute('DELETE FROM agent_trigger_current WHERE role=?', (row['role'],))

    def get_epoch(self, db, role, epoch):
        row = db.execute('SELECT * FROM agent_trigger_epochs WHERE role=? AND epoch=?', (role, epoch)).fetchone()
        if row is None:
            raise KeyError((role, epoch))
        result = dict(row)
        result['policy'] = json.loads(result['policy'])
        return result

    def due(self, db, role, epoch, *, now=None):
        row = db.execute('''SELECT e.* FROM agent_trigger_current c JOIN agent_trigger_epochs e
            ON e.role=c.role AND e.epoch=c.epoch WHERE c.role=? AND c.epoch=?''', (role, epoch)).fetchone()
        if row is None:
            return None
        policy = json.loads(row['policy'])
        if policy['mode'] != 'schedule':
            return None
        interval = policy['interval_seconds']
        slot = int(_clock(now) // interval) * interval
        return slot if slot > row['cursor'] else None

    def lookup(self, db, role, epoch, source_id, payload):
        _text(role, 'role'); _text(source_id, 'source id')
        encoded = encode(payload)
        row = db.execute('SELECT * FROM agent_trigger_occurrences WHERE role=? AND epoch=? AND source_id=?',
                         (role, epoch, source_id)).fetchone()
        if row is None:
            return None
        if row['payload'] != encoded:
            raise AgentConflictError('trigger occurrence content differs')
        return dict(row)

    def history(self, db, *, limit=100):
        """Return bounded public occurrence identities, newest first."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise TriggerError('history limit must be between 1 and 1000')
        return [{key: row[key] for key in ('role', 'epoch', 'source_id', 'request_id',
                    'invocation_id', 'run_id', 'slot')}
                for row in db.execute('SELECT * FROM agent_trigger_occurrences ORDER BY rowid DESC LIMIT ?',
                                      (limit,))]

    def bind(self, db, role, epoch, source_id, payload, request_id, invocation_id, run_id, *, slot=None, now=None):
        """Bind an already inserted root in the same caller-owned transaction."""
        for value, name in ((role, 'role'), (source_id, 'source id'), (request_id, 'request id'),
                            (invocation_id, 'invocation id'), (run_id, 'run id')):
            _text(value, name)
        existing = self.lookup(db, role, epoch, source_id, payload)
        if existing is not None:
            if (existing['request_id'], existing['invocation_id'], existing['run_id'], existing['slot']) != (request_id, invocation_id, run_id, slot):
                raise AgentConflictError('trigger occurrence binding differs')
            return existing
        current = db.execute('''SELECT e.* FROM agent_trigger_current c JOIN agent_trigger_epochs e
            ON e.role=c.role AND e.epoch=c.epoch WHERE c.role=? AND c.epoch=?''', (role, epoch)).fetchone()
        if current is None:
            raise TriggerError('trigger epoch is not current')
        policy = json.loads(current['policy'])
        if policy['mode'] == 'schedule':
            interval = policy['interval_seconds']
            if (type(slot) is not int or slot <= current['cursor'] or slot % interval
                    or source_id != str(slot) or slot > _clock(now)):
                raise TriggerError('invalid schedule occurrence')
        elif policy['mode'] == 'state':
            if slot is not None:
                raise TriggerError('state occurrence cannot have a slot')
        else:
            raise TriggerError('trigger epoch does not admit occurrences')
        root = db.execute('SELECT request_id,run_id,agent,config_version FROM agent_requests WHERE invocation_id=?',
                          (invocation_id,)).fetchone()
        if root is None or tuple(root) != (request_id, run_id, role, current['config_version']):
            raise AgentConflictError('trigger occurrence must bind its exact frozen root')
        db.execute('INSERT INTO agent_trigger_occurrences VALUES(?,?,?,?,?,?,?,?)',
                   (role, epoch, source_id, encode(payload), request_id, invocation_id, run_id, slot))
        if slot is not None:
            db.execute('UPDATE agent_trigger_epochs SET cursor=? WHERE role=? AND epoch=?', (slot, role, epoch))
        return self.lookup(db, role, epoch, source_id, payload)
