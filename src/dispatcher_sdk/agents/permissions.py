"""Durable host decisions that revoke a role's invocation authority.

These tables are Agent-owned; SDK execution cancellation remains a separate,
receipt-aware operation performed by the host.
"""
from __future__ import annotations

import json
import sqlite3

from .store import AgentConflictError, encode


class PermissionRevokedError(PermissionError):
    code = 'agent_permissions_revoked'


def _identifier(value, label):
    if type(value) is not str or not value.strip() or len(value) > 256 or '\x00' in value:
        raise ValueError(f'{label} must be a nonempty string of at most 256 characters')
    return value


def initialize_permissions(db):
    db.execute('''CREATE TABLE IF NOT EXISTS agent_permission_roles(
        agent TEXT PRIMARY KEY, generation INTEGER NOT NULL, denied INTEGER NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS agent_permission_decisions(
        request_id TEXT PRIMARY KEY, content TEXT NOT NULL, receipt TEXT NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS agent_permission_invocations(
        invocation_id TEXT NOT NULL, request_id TEXT NOT NULL, agent TEXT NOT NULL,
        generation INTEGER NOT NULL, reason TEXT, PRIMARY KEY(invocation_id,request_id))''')


def _initialized(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='agent_permission_roles'").fetchone() is not None


def permissions_status(db, agent):
    _identifier(agent, 'agent')
    try:
        row = db.execute('SELECT generation,denied FROM agent_permission_roles WHERE agent=?', (agent,)).fetchone()
    except sqlite3.OperationalError as exc:
        if 'no such table' in str(exc):
            return {'agent': agent, 'denied': False, 'generation': 0}
        raise
    return {'agent': agent, 'denied': bool(row[1]) if row else False,
            'generation': row[0] if row else 0}


def assert_permissions(db, agent):
    if permissions_status(db, agent)['denied']:
        raise PermissionRevokedError('agent permissions have been revoked')


def invocation_revocation(db, invocation_id):
    _identifier(invocation_id, 'invocation_id')
    try:
        row = db.execute('''SELECT request_id,agent,generation,reason FROM agent_permission_invocations
                            WHERE invocation_id=? ORDER BY rowid DESC LIMIT 1''', (invocation_id,)).fetchone()
    except sqlite3.OperationalError as exc:
        if 'no such table' in str(exc):
            return None
        raise
    if row is None:
        return None
    return {'request_id': row[0], 'agent': row[1], 'generation': row[2], 'reason': row[3]}


class PermissionJournal:
    def __init__(self, store):
        self.store = store

    def decide(self, agent, *, action, request_id, reason=None):
        _identifier(agent, 'agent')
        _identifier(request_id, 'request_id')
        if action not in ('revoke', 'restore'):
            raise ValueError('action must be revoke or restore')
        if reason is not None and (type(reason) is not str or not reason.strip() or len(reason) > 4096 or '\x00' in reason):
            raise ValueError('reason must be null or a nonempty string of at most 4096 characters')
        content = encode({'agent': agent, 'action': action, 'reason': reason})
        with self.store.transaction() as db:
            initialize_permissions(db)
            old = db.execute('SELECT content,receipt FROM agent_permission_decisions WHERE request_id=?', (request_id,)).fetchone()
            if old is not None:
                if old[0] != content:
                    raise AgentConflictError('permission request_id already has different content')
                return json.loads(old[1])
            generation = permissions_status(db, agent)['generation'] + 1
            denied = action == 'revoke'
            db.execute('''INSERT INTO agent_permission_roles(agent,generation,denied) VALUES(?,?,?)
                          ON CONFLICT(agent) DO UPDATE SET generation=excluded.generation,denied=excluded.denied''',
                       (agent, generation, int(denied)))
            targets = []
            if denied:
                # Include completed matching parents in open Runs so live sent
                # descendants lose delegated authority. Never mutate terminal rows.
                rows = db.execute('''WITH RECURSIVE subtree(invocation_id) AS (
                    SELECT r.invocation_id FROM agent_requests r LEFT JOIN agent_plans p ON p.run_id=r.run_id
                        WHERE (p.run_id IS NULL OR p.closed=0) AND r.agent=?
                    UNION SELECT n.invocation_id FROM agent_nodes n JOIN agent_plans p ON p.run_id=n.run_id
                        WHERE p.closed=0 AND n.agent=?
                    UNION SELECT m.invocation_id FROM agent_node_meta m JOIN subtree s
                        ON m.parent_invocation_id=s.invocation_id
                        JOIN agent_plans p ON p.root_invocation_id=m.root_invocation_id WHERE p.closed=0
                    )
                    SELECT r.invocation_id,'agent_requests' AS source FROM agent_requests r JOIN subtree s USING(invocation_id)
                        WHERE r.state NOT IN ('succeeded','failed','cancelled')
                    UNION ALL
                    SELECT n.invocation_id,'agent_nodes' FROM agent_nodes n JOIN subtree s USING(invocation_id)
                        WHERE n.state NOT IN ('succeeded','failed','cancelled')
                    ORDER BY invocation_id''', (agent, agent)).fetchall()
                for row in rows:
                    identity, table = row[0], row[1]
                    db.execute(f'UPDATE {table} SET cancel_requested=1 WHERE invocation_id=?', (identity,))
                    db.execute('INSERT INTO agent_permission_invocations VALUES(?,?,?,?,?)',
                               (identity, request_id, agent, generation, reason))
                    targets.append(identity)
            receipt = {'request_id': request_id, 'agent': agent, 'action': action, 'reason': reason,
                       'generation': generation, 'denied': denied, 'invocation_ids': targets}
            db.execute('INSERT INTO agent_permission_decisions VALUES(?,?,?)', (request_id, content, encode(receipt)))
            return receipt


_BASE_PERMISSIONS_STATUS = permissions_status
_BASE_INVOCATION_REVOCATION = invocation_revocation
