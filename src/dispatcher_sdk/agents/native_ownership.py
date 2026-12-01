"""Agent-owned durable records for a Linux native-process cleanup guard.

The capability authenticates an exact guard receipt in the trusted same-user
adapter model. It is not a sandbox against hostile processes with the same UID.
An SDK-owned guard can also bind its operation to the original enclosing
Linux subreaper's launch before the native server gains execution authority.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import time
from uuid import UUID, uuid4

from .store import AgentConflictError, encode


class NativeCleanupUnknownError(RuntimeError):
    """Exact native-tree cleanup cannot be established."""


_IDENTITY = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')


def _validate_identity(identity):
    if type(identity) is not dict or set(identity) != set(_IDENTITY):
        raise ValueError('invalid native ownership identity')
    if any(type(identity[k]) is not str or not identity[k] or len(identity[k]) > 4096 for k in
           ('invocation_id', 'execution_id', 'lease_id', 'effect_id')):
        raise ValueError('invalid native ownership identifier')
    if any(type(identity[k]) is not int or identity[k] < 1 for k in ('attempt', 'fence')):
        raise ValueError('invalid native ownership generation')
    if type(identity['deadline']) not in (int, float) or not math.isfinite(identity['deadline']):
        raise ValueError('invalid native ownership deadline')
    return dict(identity)


def receipt_signature(capability, facts):
    return hmac.new(bytes.fromhex(capability), encode(facts).encode('utf-8'), hashlib.sha256).hexdigest()


def _validate_enclosure(value):
    if type(value) is not dict or set(value) != {'journal', 'execution_id', 'attempt', 'fence', 'launch_id'}:
        raise ValueError('invalid enclosing process identity')
    journal = value['journal']
    if type(journal) is not dict or set(journal) != {'path', 'kernel_path', 'source_id'}:
        raise ValueError('invalid enclosing settlement binding')
    if any(type(item) is not str or not item or len(item) > 4096
           for item in (*journal.values(), value['execution_id'])):
        raise ValueError('invalid enclosing process identifier')
    if any(type(value[key]) is not int or value[key] < 1 for key in ('attempt', 'fence')):
        raise ValueError('invalid enclosing process generation')
    launch_id = value['launch_id']
    if type(launch_id) is not str or len(launch_id) != 36 or str(UUID(launch_id)) != launch_id:
        raise ValueError('invalid enclosing process launch')
    return value


class NativeOwnershipLedger:
    def __init__(self, store, receipt_dir):
        self.store = store
        self.receipt_dir = Path(receipt_dir).absolute()
        self.receipt_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        info = self.receipt_dir.lstat()
        if not stat.S_ISDIR(info.st_mode) or (os.name != 'nt' and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
            raise PermissionError('native receipt directory must be owner-only')
        with self.store.transaction() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS agent_native_ownership(
                operation_id TEXT PRIMARY KEY, invocation_id TEXT NOT NULL, identity TEXT NOT NULL,
                capability TEXT NOT NULL, state TEXT NOT NULL, receipt TEXT, created REAL NOT NULL)''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_native_enclosures(
                operation_id TEXT PRIMARY KEY REFERENCES agent_native_ownership(operation_id),
                enclosure TEXT NOT NULL, tag TEXT NOT NULL)''')

    def prepare(self, identity):
        identity = _validate_identity(identity)
        operation_id, capability = uuid4().hex, secrets.token_hex(32)
        with self.store.transaction() as db:
            self.store._table(db, identity['invocation_id'])
            db.execute('INSERT INTO agent_native_ownership VALUES(?,?,?,?,?,?,?)',
                       (operation_id, identity['invocation_id'], encode(identity), capability, 'prepared', None, time.time()))
        return {**identity, 'operation_id': operation_id, 'receipt_dir': str(self.receipt_dir), 'capability': capability}

    def authorize(self, operation_id, identity):
        self._authorize(operation_id, identity, enclosure=None)

    def _authorize_linux_guard(self, operation_id, identity):
        """Enroll the guard using the worker's own authenticated custody."""
        from ..execution_kernel._process_runtime import _current_worker_containment

        self._authorize(operation_id, identity, enclosure=_current_worker_containment())

    def _authorize(self, operation_id, identity, *, enclosure):
        identity = _validate_identity(identity)
        with self.store.transaction() as db:
            row = db.execute('SELECT identity,state,capability FROM agent_native_ownership WHERE operation_id=?',
                             (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            if row['identity'] != encode(identity):
                raise AgentConflictError('native ownership identity differs')
            if enclosure is not None:
                enclosure = _validate_enclosure(enclosure)
                encoded = encode(enclosure)
                tag = receipt_signature(row['capability'], {
                    'operation_id': operation_id, 'identity': identity, 'enclosure': enclosure})
                saved = db.execute('SELECT enclosure,tag FROM agent_native_enclosures WHERE operation_id=?',
                                   (operation_id,)).fetchone()
                if saved is None and row['state'] == 'prepared':
                    db.execute('INSERT INTO agent_native_enclosures VALUES(?,?,?)', (operation_id, encoded, tag))
                elif saved is None or tuple(saved) != (encoded, tag):
                    raise AgentConflictError('native enclosing ownership differs')
            if row['state'] == 'prepared':
                db.execute("UPDATE agent_native_ownership SET state='authorized' WHERE operation_id=?", (operation_id,))
            elif row['state'] != 'authorized':
                raise AgentConflictError('native ownership is already completed')

    def abort_prelaunch(self, operation_id, identity):
        """Record a live caller's proof that guard creation was never attempted."""
        identity = _validate_identity(identity)
        with self.store.transaction() as db:
            row = db.execute('SELECT identity,state FROM agent_native_ownership WHERE operation_id=?', (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            if row['identity'] != encode(identity):
                raise AgentConflictError('native ownership identity differs')
            if row['state'] != 'prepared':
                raise AgentConflictError('native ownership is not prepared')
            facts = {'operation_id': operation_id, **identity, 'launch': 'not_launched'}
            db.execute("UPDATE agent_native_ownership SET state='not_launched',receipt=? WHERE operation_id=?",
                       (encode(facts), operation_id))
            return facts

    def get(self, operation_id):
        with self.store.transaction(_read_only=True) as db:
            row = db.execute('SELECT operation_id,identity,state,receipt FROM agent_native_ownership WHERE operation_id=?', (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            return {'operation_id': row['operation_id'], **json.loads(row['identity']), 'state': row['state'],
                    'receipt': None if row['receipt'] is None else json.loads(row['receipt'])}

    def for_invocation(self, invocation_id):
        with self.store.transaction(_read_only=True) as db:
            rows = db.execute('SELECT operation_id,identity,state,receipt FROM agent_native_ownership WHERE invocation_id=? ORDER BY created,rowid,operation_id', (invocation_id,)).fetchall()
            return [{'operation_id': row['operation_id'], **json.loads(row['identity']), 'state': row['state'],
                     'receipt': None if row['receipt'] is None else json.loads(row['receipt'])} for row in rows]

    def _complete_from_enclosure(self, db, row, identity):
        """Verify physical cleanup through the operation's enclosing launch."""
        if row['state'] != 'authorized':
            return None
        operation_id = row['operation_id']
        saved = db.execute(
            'SELECT enclosure,tag FROM agent_native_enclosures WHERE operation_id=? '
            'AND length(CAST(enclosure AS BLOB))<=65536 AND length(tag)=64', (operation_id,)).fetchone()
        if saved is None:
            return None
        enclosure = _validate_enclosure(json.loads(saved['enclosure']))
        expected = receipt_signature(row['capability'], {
            'operation_id': operation_id, 'identity': identity, 'enclosure': enclosure})
        if type(saved['tag']) is not str or not hmac.compare_digest(saved['tag'], expected):
            raise ValueError('enclosing process binding does not match exact ownership')

        from ..execution_kernel.settlement import SettlementJournal
        journal = SettlementJournal.open_readonly(**enclosure['journal'], timeout_seconds=.05)
        enclosing_identity = {key: enclosure[key] for key in ('execution_id', 'attempt', 'fence')}
        if not journal._has_posix_containment(enclosing_identity, launch_id=enclosure['launch_id'],
                                              timeout_seconds=.05):
            return None
        return {'operation_id': operation_id, **identity, 'tree_cleanup': 'confirmed',
                'cleanup_source': 'enclosing_posix_supervisor_containment'}

    def complete(self, operation_id):
        with self.store.transaction() as db:
            row = db.execute('SELECT * FROM agent_native_ownership WHERE operation_id=?', (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            if row['receipt'] is not None:
                return json.loads(row['receipt'])
            identity = json.loads(row['identity'])
            try:
                try:
                    fd = os.open(self.receipt_dir / (operation_id + '.json'), os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
                except FileNotFoundError:
                    facts = self._complete_from_enclosure(db, row, identity)
                    if facts is None:
                        raise
                else:
                    with os.fdopen(fd, 'rb') as stream:
                        info = os.fstat(stream.fileno())
                        if not stat.S_ISREG(info.st_mode) or info.st_size > 16384 or (os.name != 'nt' and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
                            raise ValueError('receipt is not owner-only')
                        document = json.load(stream)
                    facts = {'operation_id': operation_id, **identity, 'tree_cleanup': 'confirmed'}
                    if (type(document) is not dict or set(document) != {'facts', 'tag'} or document['facts'] != facts
                            or type(document['tag']) is not str
                            or not hmac.compare_digest(document['tag'], receipt_signature(row['capability'], facts))):
                        raise ValueError('receipt does not match exact ownership')
            except (OSError, ValueError, TypeError, RecursionError, sqlite3.Error) as exc:
                raise NativeCleanupUnknownError('native cleanup receipt unavailable or invalid') from exc
            db.execute("UPDATE agent_native_ownership SET state='cleaned',receipt=? WHERE operation_id=?", (encode(facts), operation_id))
            return facts
