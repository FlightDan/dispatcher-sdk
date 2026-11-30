"""Durable service mailbox in the Agent control store, not the SDK store.

The host must attach a new root inside the same transaction that accepts it,
claim before dispatch, bind a native session while the owner is live, and
settle only with independently confirmed execution and resource cleanup.
Unconfirmed cleanup quarantines the generation, including across restart.
"""
from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import stat
import time
from uuid import uuid4

from .store import AgentConflictError, encode


class ServiceError(ValueError):
    """A mailbox operation cannot be safely performed."""


def preflight_service_store(path):
    """Refuse older/partial service schemas before host initialization writes."""
    path = Path(path)
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode):
        raise PermissionError("control store must be a regular host-owned file")
    db = sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=5)
    try:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_service%'")}
        if not tables:
            return
        if "agent_service_schema" not in tables:
            raise ServiceError("incomplete service schema; explicit upgrade required")
        versions = db.execute("SELECT version FROM agent_service_schema").fetchall()
        if len(versions) != 1 or versions[0][0] != 4:
            raise ServiceError("unsupported service schema; explicit upgrade required")
        ServiceRegistry._validate_v4(db)
    finally:
        db.close()


def upgrade_service_store(state_dir, *, from_version):
    """Explicit structural upgrade under the stopped host's exclusive lock.

    Only the Agent-owned control sidecar is changed. Original queued bindings,
    unknown owners, SDK Runs and frozen budgets are retained.
    """
    if type(from_version) is not int or from_version not in (2, 3):
        raise ValueError("from_version must be 2 or 3")
    directory = Path(state_dir).absolute()
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or (os.name != "nt" and
            (info.st_uid != os.getuid() or info.st_mode & 0o077))):
        raise PermissionError("upgrade requires an existing private host state directory")
    path = directory / "control.sqlite3"
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (os.name != "nt" and info.st_uid != os.getuid()):
        raise PermissionError("upgrade requires the original host-owned control store")
    from .application import _lock_host_state
    lock = _lock_host_state(directory)
    try:
        # Do not initialize other Agent tables before this transaction: a
        # failed upgrade must leave the legacy sidecar's schema/data intact.
        db = sqlite3.connect(path, timeout=5)
        try:
            db.execute("BEGIN IMMEDIATE")
            if from_version == 2:
                ServiceRegistry._upgrade_v2(db)
            ServiceRegistry._upgrade_v3(db)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        return {"from_version": from_version, "version": 4}
    finally:
        os.close(lock)


class ServiceRegistry:
    def __init__(self, store):
        self.store = store
        with store.transaction() as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_service%'")}
            if tables:
                if 'agent_service_schema' not in tables:
                    raise ServiceError("incomplete service schema; explicit upgrade required")
                versions = db.execute("SELECT version FROM agent_service_schema").fetchall()
                if len(versions) != 1 or versions[0][0] != 4:
                    raise ServiceError("unsupported service schema; explicit upgrade required")
                self._validate_v4(db)
                return
            db.execute("CREATE TABLE agent_service_schema (version INTEGER NOT NULL)")
            db.execute("INSERT INTO agent_service_schema VALUES (3)")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_services (
                agent TEXT PRIMARY KEY, service_id TEXT NOT NULL UNIQUE, accepting INTEGER NOT NULL,
                current_config_version TEXT, config_epoch INTEGER NOT NULL DEFAULT 0,
                control_generation INTEGER NOT NULL DEFAULT 0)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_service_sessions (
                session_scope_id TEXT PRIMARY KEY, service_id TEXT NOT NULL, session_key TEXT,
                config_version TEXT NOT NULL, config_epoch INTEGER NOT NULL, session_mode TEXT NOT NULL, native_session_id TEXT,
                owner TEXT, quarantined INTEGER NOT NULL DEFAULT 0)""")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS agent_service_keyed_generation ON agent_service_sessions(service_id, session_key, config_epoch) WHERE session_mode != 'new'")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_service_messages (
                invocation_id TEXT PRIMARY KEY, session_scope_id TEXT NOT NULL, sequence INTEGER NOT NULL,
                state TEXT NOT NULL, UNIQUE(session_scope_id, sequence))""")
            self._upgrade_v3(db)

    @staticmethod
    def upgrade_v2(store):
        """Upgrade a stopped Agent-owned service store, atomically."""
        with store.transaction() as db:
            ServiceRegistry._upgrade_v2(db)
            ServiceRegistry._upgrade_v3(db)

    @staticmethod
    def _upgrade_v2(db):
        versions = db.execute("SELECT version FROM agent_service_schema").fetchall()
        columns = [row[1] for row in db.execute("PRAGMA table_info(agent_services)")]
        if len(versions) != 1 or versions[0][0] != 2 or columns != [
                'agent', 'service_id', 'accepting', 'current_config_version', 'config_epoch']:
            raise ServiceError("expected complete service schema 2")
        ServiceRegistry._validate_legacy_tables(db)
        db.execute("ALTER TABLE agent_services ADD COLUMN control_generation INTEGER NOT NULL DEFAULT 0")
        db.execute("UPDATE agent_service_schema SET version=3 WHERE version=2")

    @staticmethod
    def _validate_legacy_tables(db):
        expected = {
            'agent_service_sessions': ('session_scope_id', 'service_id', 'session_key', 'config_version', 'config_epoch', 'session_mode', 'native_session_id', 'owner', 'quarantined'),
            'agent_service_messages': ('invocation_id', 'session_scope_id', 'sequence', 'state'),
        }
        for name, columns in expected.items():
            if tuple(r[1] for r in db.execute(f'PRAGMA table_info({name})')) != columns:
                raise ServiceError('incomplete legacy service schema')
        for table, pk in (('agent_services', 'agent'), ('agent_service_sessions', 'session_scope_id'), ('agent_service_messages', 'invocation_id')):
            if tuple(r[1] for r in db.execute(f'PRAGMA table_info({table})') if r[5]) != (pk,):
                raise ServiceError('incomplete legacy service schema')
        for table, columns in (('agent_services', ('service_id',)), ('agent_service_messages', ('session_scope_id', 'sequence'))):
            indexes = db.execute(f'PRAGMA index_list({table})').fetchall()
            if not any(r[2] and not r[4] and tuple(item[2] for item in db.execute(f'PRAGMA index_info({r[1]})')) == columns for r in indexes):
                raise ServiceError('incomplete legacy service schema')
        index = db.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name='agent_service_keyed_generation'").fetchone()
        info = list(db.execute('PRAGMA index_list(agent_service_sessions)'))
        keyed = next((r for r in info if r[1] == 'agent_service_keyed_generation'), None)
        if (not index or not index[0] or not keyed or keyed[2] != 1 or keyed[4] != 1
                or tuple(r[2] for r in db.execute('PRAGMA index_info(agent_service_keyed_generation)')) != ('service_id', 'session_key', 'config_epoch')
                or "session_mode" not in index[0] or "new" not in index[0]):
            raise ServiceError('incomplete legacy service schema')
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='agent_service_instances'").fetchone():
            raise ServiceError('incomplete legacy service schema')

    @staticmethod
    def upgrade_v3(store):
        """Explicitly upgrade a complete service schema 3 atomically."""
        with store.transaction() as db:
            ServiceRegistry._upgrade_v3(db)

    @staticmethod
    def _upgrade_v3(db):
        versions = db.execute('SELECT version FROM agent_service_schema').fetchall()
        columns = tuple(r[1] for r in db.execute('PRAGMA table_info(agent_services)'))
        if len(versions) != 1 or versions[0][0] != 3 or columns != ('agent', 'service_id', 'accepting', 'current_config_version', 'config_epoch', 'control_generation'):
            raise ServiceError('expected complete service schema 3')
        ServiceRegistry._validate_legacy_tables(db)
        db.execute('''CREATE TABLE agent_service_instances (instance_id TEXT PRIMARY KEY, service_id TEXT NOT NULL,
            config_version TEXT NOT NULL, config_epoch INTEGER NOT NULL, mode TEXT NOT NULL, instance_key TEXT NOT NULL,
            owner TEXT, quarantined INTEGER NOT NULL DEFAULT 0, UNIQUE(service_id,config_epoch,mode,instance_key))''')
        db.execute('ALTER TABLE agent_service_sessions ADD COLUMN instance_id TEXT')
        db.execute('ALTER TABLE agent_service_messages ADD COLUMN instance_sequence INTEGER')
        db.execute('DROP INDEX agent_service_keyed_generation')
        db.execute("CREATE UNIQUE INDEX agent_service_keyed_generation ON agent_service_sessions(service_id,session_key,config_epoch) WHERE session_mode!='new' AND instance_id IS NULL")
        db.execute("CREATE UNIQUE INDEX agent_service_instance_keyed_generation ON agent_service_sessions(instance_id,session_key,config_epoch) WHERE session_mode!='new' AND instance_id IS NOT NULL")
        db.execute('CREATE UNIQUE INDEX agent_service_instance_sequence ON agent_service_messages(session_scope_id,instance_sequence) WHERE instance_sequence IS NOT NULL')
        db.execute('UPDATE agent_service_schema SET version=4')

    @staticmethod
    def _validate_v4(db):
        expected = {
            'agent_services': ('agent','service_id','accepting','current_config_version','config_epoch','control_generation'),
            'agent_service_sessions': ('session_scope_id','service_id','session_key','config_version','config_epoch','session_mode','native_session_id','owner','quarantined','instance_id'),
            'agent_service_messages': ('invocation_id','session_scope_id','sequence','state','instance_sequence'),
            'agent_service_instances': ('instance_id','service_id','config_version','config_epoch','mode','instance_key','owner','quarantined'),
        }
        for name, columns in expected.items():
            if tuple(r[1] for r in db.execute(f'PRAGMA table_info({name})')) != columns:
                raise ServiceError('incomplete service schema 4')
        for name in ('agent_service_keyed_generation','agent_service_instance_keyed_generation','agent_service_instance_sequence'):
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name=?", (name,)).fetchone():
                raise ServiceError('incomplete service schema 4')

    @staticmethod
    def _instance_key(row):
        instance = row['config']['instance']
        mode, field = instance['mode'], instance.get('key')
        if mode != 'keyed' and field is not None:
            raise ServiceError('instance.key applies only to keyed instances')
        if mode == 'per_task':
            return mode, None
        if mode == 'fixed':
            return mode, ''
        if mode == 'keyed':
            payload = row['input']
            key = payload.get(field) if type(payload) is dict and type(field) is str else None
            if type(key) is not str or not key.strip():
                raise ServiceError('keyed instance requires a nonempty input field')
            return mode, key
        raise ServiceError('unsupported instance mode')

    @staticmethod
    def _session_key(row, session_key, *, validate_input_conflict=True):
        config = row["config"]
        if config["lifetime"] != "service":
            if session_key is not None:
                raise ServiceError("task invocation cannot have a session key")
            return None
        mode = config["session"]["mode"]
        if mode == "new":
            if session_key is not None:
                raise ServiceError("new session cannot have a session key")
            return None
        if mode not in ("problem", "keyed"):
            raise ServiceError("unsupported session mode")
        field = config["session"].get("key")
        payload = row["input"]
        has_input_key = field is not None and type(payload) is dict and field in payload
        if (validate_input_conflict and session_key is not None and has_input_key
                and payload[field] != session_key):
            raise AgentConflictError("session key conflicts with input")
        if session_key is None and has_input_key:
            session_key = payload[field]
        if type(session_key) is not str or not session_key.strip():
            raise ServiceError("a service session key is required")
        return session_key

    @staticmethod
    def _service(db, agent):
        db.execute("INSERT OR IGNORE INTO agent_services(agent,service_id,accepting) VALUES(?,?,1)", (agent, uuid4().hex))
        return db.execute("SELECT * FROM agent_services WHERE agent=?", (agent,)).fetchone()

    @staticmethod
    def _cancel(db, invocation_id):
        ids = db.execute("""WITH RECURSIVE subtree(invocation_id) AS (
            SELECT ? UNION SELECT m.invocation_id FROM agent_node_meta m
            JOIN subtree s ON m.parent_invocation_id=s.invocation_id) SELECT invocation_id FROM subtree""", (invocation_id,)).fetchall()
        for item in ids:
            for table in ("agent_requests", "agent_nodes"):
                db.execute(f"UPDATE {table} SET cancel_requested=1 WHERE invocation_id=?", (item[0],))

    def _cancel_pending(self, db, scope):
        rows = db.execute("""SELECT m.invocation_id,r.state,r.command FROM agent_service_messages m
            JOIN agent_requests r ON r.invocation_id=m.invocation_id
            WHERE m.session_scope_id=? AND m.state='queued'""", (scope,)).fetchall()
        if any(item["command"] is not None or item["state"] not in ("accepted", "cancelled") for item in rows):
            raise ServiceError("queued service request has uncertain execution state")
        for item in rows:
            identity = item[0]
            ServiceRegistry._cancel(db, identity)
            db.execute("UPDATE agent_service_messages SET state='cancelled' WHERE invocation_id=?", (identity,))
            changed = db.execute("UPDATE agent_requests SET state='cancelled',result=? WHERE invocation_id=? AND state='accepted'",
                (encode({"status": "cancelled", "value": {"failure": {"code": "mailbox_replaced"}}}), identity))
            if changed.rowcount:
                self.store._record_terminal(db, identity)

    def attach(self, db, row, session_key):
        """Attach a just-inserted service root under the caller's transaction."""
        config = row["config"]
        session_key = self._session_key(row, session_key)
        if config["lifetime"] != "service":
            return None
        instance_mode, instance_key = self._instance_key(row)
        mode = config["session"]["mode"]
        mailbox = config["mailbox"]
        policy, capacity = mailbox["policy"], mailbox["capacity"]
        if policy not in ("queue", "reject", "replace_pending", "cancel_and_replace") or type(capacity) is not int or capacity < 1:
            raise ServiceError("invalid mailbox policy")
        service = self._service(db, row["agent"])
        if not service["accepting"]:
            raise ServiceError("service is stopped")
        if service["current_config_version"] != row["config_version"]:
            db.execute("UPDATE agent_services SET current_config_version=?,config_epoch=config_epoch+1 WHERE agent=?",
                       (row["config_version"], row["agent"]))
            service = db.execute("SELECT * FROM agent_services WHERE agent=?", (row["agent"],)).fetchone()
        instance_id = None
        if instance_mode != 'per_task':
            db.execute('''INSERT OR IGNORE INTO agent_service_instances(instance_id,service_id,config_version,config_epoch,mode,instance_key)
                VALUES(?,?,?,?,?,?)''', (uuid4().hex, service['service_id'], row['config_version'], service['config_epoch'], instance_mode, instance_key))
            instance = db.execute('SELECT * FROM agent_service_instances WHERE service_id=? AND config_epoch=? AND mode=? AND instance_key=?',
                (service['service_id'], service['config_epoch'], instance_mode, instance_key)).fetchone()
            if instance['config_version'] != row['config_version']:
                raise AgentConflictError('service instance epoch configuration differs')
            instance_id = instance['instance_id']
        session = None if mode == "new" else db.execute("""SELECT * FROM agent_service_sessions
            WHERE service_id=? AND session_key=? AND config_epoch=? AND session_mode!='new' AND instance_id IS ?""",
            (service["service_id"], session_key, service["config_epoch"], instance_id)).fetchone()
        if session is None:
            scope = uuid4().hex
            db.execute("INSERT INTO agent_service_sessions(session_scope_id,service_id,session_key,config_version,config_epoch,session_mode,instance_id) VALUES(?,?,?,?,?,?,?)",
                       (scope, service["service_id"], session_key, row["config_version"], service["config_epoch"], mode, instance_id))
            session = db.execute("SELECT * FROM agent_service_sessions WHERE session_scope_id=?", (scope,)).fetchone()
        scope = session["session_scope_id"]
        pending = db.execute("SELECT COUNT(*) FROM agent_service_messages WHERE session_scope_id=? AND state='queued'", (scope,)).fetchone()[0]
        if policy == "reject" and (pending or session["owner"] is not None or session["quarantined"]):
            raise ServiceError("service session is busy")
        if policy in ("replace_pending", "cancel_and_replace"):
            self._cancel_pending(db, scope)
            pending = 0
        if policy == "cancel_and_replace" and session["owner"] is not None:
            self._cancel(db, session["owner"])
        if pending >= capacity:
            raise ServiceError("service mailbox is full")
        sequence = db.execute("SELECT COALESCE(MAX(sequence),0)+1 FROM agent_service_messages WHERE session_scope_id=?", (scope,)).fetchone()[0]
        instance_sequence = None if instance_id is None else db.execute('''SELECT COALESCE(MAX(m.instance_sequence),0)+1
            FROM agent_service_messages m JOIN agent_service_sessions s USING(session_scope_id) WHERE s.instance_id=?''', (instance_id,)).fetchone()[0]
        db.execute("INSERT INTO agent_service_messages(invocation_id,session_scope_id,sequence,state,instance_sequence) VALUES(?,?,?,'queued',?)", (row["invocation_id"], scope, sequence, instance_sequence))
        return self.metadata(db, row["invocation_id"])

    @staticmethod
    def metadata(db, invocation_id):
        row = db.execute("""SELECT s.service_id,s.session_scope_id,s.session_key,s.config_version,s.config_epoch,s.session_mode,
            s.native_session_id,s.owner,s.quarantined,m.sequence,m.state,s.instance_id,
            i.mode AS instance_mode,i.instance_key,i.owner AS instance_owner,i.quarantined AS instance_quarantined,m.instance_sequence
            FROM agent_service_messages m JOIN agent_service_sessions s USING(session_scope_id)
            LEFT JOIN agent_service_instances i ON i.instance_id=s.instance_id
            WHERE m.invocation_id=?""", (invocation_id,)).fetchone()
        return None if row is None else dict(row)

    def validate_replay(self, row, session_key, *, db=None):
        if db is None:
            with self.store.transaction(_read_only=True) as transaction:
                return self.validate_replay(row, session_key, db=transaction)
        # Existing accepted requests retain their original binding, including
        # requests admitted before input-key conflict checking was introduced.
        session_key = self._session_key(row, session_key, validate_input_conflict=False)
        if row["config"]["lifetime"] != "service":
            return None
        instance_mode, instance_key = self._instance_key(row)
        meta = self.metadata(db, row["invocation_id"])
        if meta is None or meta["session_key"] != session_key or meta["config_version"] != row["config_version"] or (meta['instance_mode'], meta['instance_key']) != ((None, None) if instance_mode == 'per_task' else (instance_mode, instance_key)):
            raise AgentConflictError("service request replay has different session binding")
        return meta

    def claim(self, row):
        """Claim the oldest eligible message without bypassing a live owner."""
        with self.store.transaction(_read_only=True) as db:
            meta = self.metadata(db, row["invocation_id"])
            if meta is not None:
                if meta["state"] == "active":
                    return self._owns(meta, row['invocation_id']) and not meta['quarantined'] and not meta['instance_quarantined']
                if meta["state"] != "queued":
                    return False
                blocked = bool(
                    meta["owner"] is not None or meta["quarantined"]
                    or meta["instance_owner"] is not None or meta["instance_quarantined"]
                )
                clause = "s.instance_id=?" if meta['instance_id'] is not None else "m.session_scope_id=?"
                order = 'm.instance_sequence' if meta['instance_id'] is not None else 'm.sequence'
                queued = db.execute("""SELECT m.invocation_id,r.cancel_requested,r.deadline,r.state,r.command FROM agent_service_messages m
                    JOIN agent_service_sessions s USING(session_scope_id)
                    JOIN agent_requests r ON r.invocation_id=m.invocation_id
                    WHERE """ + clause + " AND m.state='queued' ORDER BY " + order,
                    (meta['instance_id'] if meta['instance_id'] is not None else meta['session_scope_id'],)).fetchall()
                now = time.time()
                needs_cancel = any(
                    item["command"] is None and item["state"] in ("accepted", "cancelled")
                    and (item["cancel_requested"] or item["deadline"] <= now
                         or item["state"] in ("cancelled", "failed", "succeeded", "recovery_required"))
                    for item in queued
                )
                if not needs_cancel and all(item["command"] is None and item["state"] in ("accepted", "cancelled") for item in queued):
                    if blocked or not queued or queued[0]["invocation_id"] != row["invocation_id"]:
                        return False
        with self.store.transaction() as db:
            meta = self.metadata(db, row["invocation_id"])
            if meta is None:
                raise KeyError(row["invocation_id"])
            if meta["state"] == "active":
                return self._owns(meta, row['invocation_id']) and not meta['quarantined'] and not meta['instance_quarantined']
            if meta["state"] != "queued":
                return False
            clause = "s.instance_id=?" if meta['instance_id'] is not None else "m.session_scope_id=?"
            order = 'm.instance_sequence' if meta['instance_id'] is not None else 'm.sequence'
            queued = db.execute("""SELECT m.invocation_id,r.cancel_requested,r.deadline,r.state,r.command FROM agent_service_messages m
                JOIN agent_service_sessions s USING(session_scope_id)
                JOIN agent_requests r ON r.invocation_id=m.invocation_id
                WHERE """ + clause + " AND m.state='queued' ORDER BY " + order, (meta['instance_id'] if meta['instance_id'] is not None else meta['session_scope_id'],)).fetchall()
            eligible = []
            for item in queued:
                if item["command"] is not None or item["state"] not in ("accepted", "cancelled"):
                    raise ServiceError("queued service request has uncertain execution state")
                if item["cancel_requested"] or item["deadline"] <= time.time() or item["state"] in ("cancelled", "failed", "succeeded", "recovery_required"):
                    db.execute("UPDATE agent_service_messages SET state='cancelled' WHERE invocation_id=?", (item["invocation_id"],))
                    changed = db.execute("UPDATE agent_requests SET state='cancelled',cancel_requested=1,result=? WHERE invocation_id=? AND state='accepted'",
                        (encode({"status": "cancelled", "value": {"failure": {"code": "service_expired_or_cancelled"}}}), item["invocation_id"]))
                    if changed.rowcount:
                        self.store._record_terminal(db, item["invocation_id"])
                    continue
                eligible.append(item["invocation_id"])
            if meta["owner"] is not None or meta["quarantined"] or meta['instance_owner'] is not None or meta['instance_quarantined'] or not eligible or eligible[0] != row["invocation_id"]:
                return False
            db.execute("UPDATE agent_service_sessions SET owner=? WHERE session_scope_id=?", (row["invocation_id"], meta["session_scope_id"]))
            if meta['instance_id'] is not None:
                db.execute('UPDATE agent_service_instances SET owner=? WHERE instance_id=?', (row['invocation_id'], meta['instance_id']))
            db.execute("UPDATE agent_service_messages SET state='active' WHERE invocation_id=?", (row["invocation_id"],))
            return True

    @staticmethod
    def _owns(meta, invocation_id):
        return meta['owner'] == invocation_id and (meta['instance_id'] is None or meta['instance_owner'] == invocation_id)

    def bind_native(self, invocation_id, native_id, *, db=None):
        if type(native_id) is not str or not native_id:
            raise ValueError("native session ID must be a nonempty string")
        if db is None:
            with self.store.transaction() as transaction:
                return self.bind_native(invocation_id, native_id, db=transaction)
        meta = self.metadata(db, invocation_id)
        if meta is None or meta["state"] != "active" or not self._owns(meta, invocation_id) or meta["quarantined"] or meta['instance_quarantined']:
            raise ServiceError("invocation does not own an active session")
        if meta["native_session_id"] not in (None, native_id):
            raise AgentConflictError("native session binding differs")
        db.execute("UPDATE agent_service_sessions SET native_session_id=? WHERE session_scope_id=?", (native_id, meta["session_scope_id"]))

    def settle(self, invocation_id, cleanup_confirmed):
        if type(cleanup_confirmed) is not bool:
            raise ValueError("cleanup confirmation must be boolean")
        if not cleanup_confirmed:
            with self.store.transaction(_read_only=True) as db:
                meta = self.metadata(db, invocation_id)
                if (meta is not None and meta["state"] == "active"
                        and self._owns(meta, invocation_id) and meta["quarantined"]
                        and (meta["instance_id"] is None or meta["instance_quarantined"])):
                    return
        with self.store.transaction() as db:
            meta = self.metadata(db, invocation_id)
            if meta is None or meta["state"] != "active" or not self._owns(meta, invocation_id):
                raise ServiceError("invocation does not own an active session")
            if cleanup_confirmed:
                db.execute("UPDATE agent_service_sessions SET owner=NULL,quarantined=0 WHERE session_scope_id=?", (meta["session_scope_id"],))
                if meta['instance_id'] is not None:
                    db.execute('UPDATE agent_service_instances SET owner=NULL,quarantined=0 WHERE instance_id=?', (meta['instance_id'],))
                db.execute("UPDATE agent_service_messages SET state='settled' WHERE invocation_id=?", (invocation_id,))
            else:
                db.execute("UPDATE agent_service_sessions SET quarantined=1 WHERE session_scope_id=?", (meta["session_scope_id"],))
                if meta['instance_id'] is not None:
                    db.execute('UPDATE agent_service_instances SET quarantined=1 WHERE instance_id=?', (meta['instance_id'],))

    def pending(self, agent=None):
        with self.store.transaction(_read_only=True) as db:
            sql = """SELECT m.invocation_id,m.state FROM agent_service_messages m JOIN agent_service_sessions s USING(session_scope_id)
                JOIN agent_services a USING(service_id) WHERE m.state IN ('queued','active')"""
            params = ()
            if agent is not None:
                sql += " AND a.agent=?"
                params = (agent,)
            return [dict(row) for row in db.execute(sql + " ORDER BY m.rowid", params)]

    def service_status(self, agent):
        with self.store.transaction(_read_only=True) as db:
            row = db.execute("SELECT * FROM agent_services WHERE agent=?", (agent,)).fetchone()
            if row is None:
                return None
            result = dict(row)
            result["accepting"] = bool(result["accepting"])
            result["sessions"] = [dict(item) for item in db.execute("SELECT * FROM agent_service_sessions WHERE service_id=?", (row["service_id"],))]
            result['instances'] = [dict(item) for item in db.execute('SELECT * FROM agent_service_instances WHERE service_id=?', (row['service_id'],))]
            return result

    def stop(self, agent, mode):
        if type(agent) is not str or not agent or mode not in ("drain", "cancel"):
            raise ValueError("invalid service stop")
        with self.store.transaction() as db:
            self._stop(db, agent, mode)

    def _stop(self, db, agent, mode):
        service = self._service(db, agent)
        db.execute("UPDATE agent_services SET accepting=0,control_generation=control_generation+1 WHERE agent=?", (agent,))
        if mode == "cancel":
            sessions = db.execute("SELECT * FROM agent_service_sessions WHERE service_id=?", (service["service_id"],)).fetchall()
            for session in sessions:
                self._cancel_pending(db, session["session_scope_id"])
                if session["owner"] is not None:
                    self._cancel(db, session["owner"])

    def stop_all(self, declared, mode):
        """Atomically stop retained services and all currently declared services."""
        names = set(declared)
        if mode not in ("drain", "cancel") or any(type(name) is not str or not name for name in names):
            raise ValueError("invalid service stop")
        with self.store.transaction() as db:
            names.update(row[0] for row in db.execute("SELECT agent FROM agent_services"))
            for name in sorted(names):
                self._stop(db, name, mode)

    def names(self):
        with self.store.transaction(_read_only=True) as db:
            return [row[0] for row in db.execute("SELECT agent FROM agent_services ORDER BY agent")]

    def resume(self, agent):
        if type(agent) is not str or not agent:
            raise ValueError("invalid service name")
        with self.store.transaction() as db:
            self._service(db, agent)
            db.execute("UPDATE agent_services SET accepting=1,control_generation=control_generation+1 WHERE agent=?", (agent,))

    def compare_and_resume(self, service_id, expected_generation, *, db=None):
        """Resume only the exact service generation captured by trusted admission."""
        if type(service_id) is not str or not service_id or type(expected_generation) is not int or expected_generation < 0:
            raise ValueError("invalid service generation")
        if db is None:
            with self.store.transaction() as transaction:
                return self.compare_and_resume(service_id, expected_generation, db=transaction)
        changed = db.execute("UPDATE agent_services SET accepting=1,control_generation=control_generation+1 "
            "WHERE service_id=? AND control_generation=?", (service_id, expected_generation)).rowcount
        return bool(changed)
