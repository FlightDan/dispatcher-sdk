"""Durable task instances and single-writer queues in the Agent-owned store.

Keyed sessions are scoped to an instance: a fresh per-task instance cannot
share a session with another invocation. Fixed or keyed instances can.
The host must independently verify child admission receipts before passing an
invocation ID in ``authorized_nodes``. This registry never grants authority.
"""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import time
from uuid import uuid4

from .defaults import agent_defaults
from .store import AgentConflictError, encode

_DEFAULTS = agent_defaults()


def workspace_binding_matches(saved_encoded: str, current_identity: object) -> bool:
    """Verify persistent task workspace continuity via canonical path + .sdk-workspace-id."""
    if current_identity is None:
        return saved_encoded == encode(None)
    try:
        saved = json.loads(saved_encoded)
    except (TypeError, ValueError):
        return False
    if isinstance(current_identity, dict) and current_identity.get("version") == "sdk-workspace-v2":
        if isinstance(saved, dict) and saved.get("version") == "sdk-workspace-v2":
            return (
                saved.get("path") == current_identity.get("path")
                and saved.get("workspace_id") == current_identity.get("workspace_id")
            )
        if isinstance(saved, list) and len(saved) == 3 and isinstance(saved[0], str):
            try:
                cur_stat = Path(current_identity["path"]).stat()
            except OSError:
                return False
            return saved == [current_identity["path"], cur_stat.st_dev, cur_stat.st_ino]
        return False
    return saved_encoded == encode(current_identity)


class TaskInstanceError(ValueError):
    pass


class TaskRegistry:
    def __init__(self, store):
        self.store = store
        with store.transaction() as db:
            db.execute('CREATE TABLE IF NOT EXISTS agent_task_schema(version INTEGER NOT NULL)')
            versions = db.execute('SELECT version FROM agent_task_schema').fetchall()
            if not versions:
                db.execute('INSERT INTO agent_task_schema VALUES(1)')
            elif len(versions) != 1 or versions[0][0] != 1:
                raise TaskInstanceError('unsupported task instance schema')
            db.execute('CREATE TABLE IF NOT EXISTS agent_task_epochs(role TEXT PRIMARY KEY, config_version TEXT NOT NULL, epoch INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS agent_task_epoch_versions(role TEXT NOT NULL, epoch INTEGER NOT NULL, config_version TEXT NOT NULL, PRIMARY KEY(role,epoch))')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_task_instances(
                instance_id TEXT PRIMARY KEY, role TEXT NOT NULL, config_version TEXT NOT NULL,
                epoch INTEGER NOT NULL, mode TEXT NOT NULL, instance_key TEXT NOT NULL,
                owner TEXT, quarantined INTEGER NOT NULL DEFAULT 0,
                UNIQUE(role,epoch,mode,instance_key))''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_task_sessions(
                session_scope_id TEXT PRIMARY KEY, instance_id TEXT NOT NULL, mode TEXT NOT NULL,
                session_key TEXT NOT NULL, native_session_id TEXT,
                UNIQUE(instance_id,mode,session_key))''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_task_messages(
                invocation_id TEXT PRIMARY KEY, instance_id TEXT NOT NULL, session_scope_id TEXT NOT NULL,
                sequence INTEGER NOT NULL, state TEXT NOT NULL, UNIQUE(instance_id,sequence))''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_task_runtime_bindings(
                invocation_id TEXT PRIMARY KEY, backend TEXT NOT NULL, workspace TEXT NOT NULL)''')
            db.execute('''CREATE TABLE IF NOT EXISTS agent_task_handoffs(
                session_scope_id TEXT PRIMARY KEY, source_scope_id TEXT NOT NULL UNIQUE,
                source_invocation_id TEXT NOT NULL, runtime_instance_id TEXT NOT NULL,
                runtime_scope_id TEXT NOT NULL, backend TEXT NOT NULL, workspace TEXT NOT NULL)''')

    @staticmethod
    def enabled(config):
        return config['lifetime'] == 'task' and any(config[k] != _DEFAULTS[k] for k in ('instance', 'session', 'mailbox'))

    def freeze_plan(self, db, plan, config_version):
        """Allocate epochs once for a new root, inside the root acceptance transaction."""
        result = deepcopy(plan)
        if 'task_epochs' in result:
            raise TaskInstanceError('plan already contains task epochs')
        roles = self._plan_roles(result)
        epochs = {}
        for role, definition in sorted(roles.items()):
            if not self.enabled(definition['config']):
                continue
            old = db.execute('SELECT config_version,epoch FROM agent_task_epochs WHERE role=?', (role,)).fetchone()
            epoch = 1 if old is None else old['epoch'] + (old['config_version'] != config_version)
            db.execute('''INSERT INTO agent_task_epochs VALUES(?,?,?) ON CONFLICT(role)
                DO UPDATE SET config_version=excluded.config_version,epoch=excluded.epoch''', (role, config_version, epoch))
            db.execute('INSERT OR IGNORE INTO agent_task_epoch_versions VALUES(?,?,?)', (role, epoch, config_version))
            epochs[role] = epoch
        result['task_epochs'] = epochs
        return result

    @staticmethod
    def _plan_roles(plan):
        if type(plan) is not dict:
            raise AgentConflictError('frozen task plan is invalid')
        role_map, agent_map = plan.get('roles', {}), plan.get('agents', {})
        if type(role_map) is not dict or type(agent_map) is not dict:
            raise AgentConflictError('frozen task roles are invalid')
        roles = dict(role_map)
        try:
            for role in roles.keys() & agent_map.keys():
                if encode(roles[role]['config']) != encode(agent_map[role]['config']):
                    raise AgentConflictError('frozen task role configurations conflict')
            roles.update(agent_map)
        except (TypeError, KeyError) as exc:
            raise AgentConflictError('frozen task role configuration is invalid') from exc
        return roles

    @staticmethod
    def _epoch_roles(plan):
        roles = TaskRegistry._plan_roles(plan)
        try:
            return {role for role, definition in roles.items() if TaskRegistry.enabled(definition['config'])}
        except (TypeError, KeyError) as exc:
            raise AgentConflictError('frozen task role configuration is invalid') from exc

    @staticmethod
    def validate_unversioned_plan(plan):
        """Allow plans created without a registry only if no task needs it."""
        if type(plan) is dict and 'task_epochs' in plan:
            raise AgentConflictError('plan already contains task epochs')
        if TaskRegistry._epoch_roles(plan):
            raise AgentConflictError('task plan has no frozen task epochs')

    def validate_frozen_plan(self, db, plan, config_version):
        """Validate saved epochs without allocating or advancing any epoch."""
        if type(plan) is not dict or type(plan.get('task_epochs')) is not dict:
            raise AgentConflictError('frozen task epochs are missing or invalid')
        expected = self._epoch_roles(plan)
        epochs = plan['task_epochs']
        if set(epochs) != expected:
            raise AgentConflictError('frozen task epoch roles differ')
        for role, epoch in epochs.items():
            if type(epoch) is not int or epoch < 1:
                raise AgentConflictError('invalid frozen task epoch')
            saved = db.execute('SELECT config_version FROM agent_task_epoch_versions WHERE role=? AND epoch=?',
                               (role, epoch)).fetchone()
            if saved is None or saved[0] != config_version:
                raise AgentConflictError('unknown frozen task epoch')

    @staticmethod
    def _input_key(row, field, label):
        payload = row['input']
        value = payload.get(field) if type(payload) is dict and type(field) is str else None
        if type(value) is not str or not value.strip():
            raise TaskInstanceError(label + ' requires a nonempty input field')
        return value

    def _keys(self, row, session_key):
        config = row['config']
        mode = config['instance']['mode']
        if mode == 'per_task':
            instance_key = row['invocation_id']
        elif mode == 'fixed':
            instance_key = ''
        elif mode == 'keyed':
            instance_key = self._input_key(row, config['instance']['key'], 'keyed instance')
        else:
            raise TaskInstanceError('unsupported instance mode')
        session_mode = config['session']['mode']
        if session_mode == 'new':
            if session_key is not None:
                raise TaskInstanceError('new session cannot have a key')
            key = row['invocation_id']
        elif session_mode == 'problem':
            if session_key is not None:
                raise TaskInstanceError('problem session cannot have a key')
            key = row['problem_id']
        elif session_mode == 'keyed':
            field = config['session']['key']
            input_key = self._input_key(row, field, 'keyed session') if field is not None else None
            if session_key is not None and (type(session_key) is not str or not session_key.strip()):
                raise TaskInstanceError('invalid session key')
            if session_key is not None and input_key is not None and session_key != input_key:
                raise AgentConflictError('session key conflicts with input')
            key = session_key if session_key is not None else input_key
            if key is None:
                raise TaskInstanceError('keyed session requires a key')
        else:
            raise TaskInstanceError('unsupported session mode')
        return mode, instance_key, session_mode, key

    def prospective_instance(self, db, row, *, frozen_epoch):
        if not self.enabled(row['config']):
            return None
        mode, key, _, _ = self._keys(row, None) if row['config']['session']['mode'] != 'keyed' else self._instance_only(row)
        found = db.execute('SELECT * FROM agent_task_instances WHERE role=? AND epoch=? AND mode=? AND instance_key=?',
                           (row['agent'], frozen_epoch, mode, key)).fetchone()
        return None if found is None else dict(found)

    def _instance_only(self, row):
        config = row['config']['instance']
        mode = config['mode']
        if mode == 'per_task': key = row['invocation_id']
        elif mode == 'fixed': key = ''
        elif mode == 'keyed': key = self._input_key(row, config['key'], 'keyed instance')
        else: raise TaskInstanceError('unsupported instance mode')
        return mode, key, None, None

    @staticmethod
    def metadata(db, invocation_id):
        row = db.execute('''SELECT m.invocation_id,m.instance_id,m.session_scope_id,m.sequence,m.state,
            i.role,i.config_version,i.epoch,i.mode AS instance_mode,i.instance_key,i.owner,i.quarantined,
            s.mode AS session_mode,s.session_key,s.native_session_id
            FROM agent_task_messages m JOIN agent_task_instances i USING(instance_id)
            JOIN agent_task_sessions s USING(session_scope_id) WHERE m.invocation_id=?''', (invocation_id,)).fetchone()
        return None if row is None else dict(row)

    def record_runtime_binding(self, invocation_id, backend, workspace):
        with self.store.transaction() as db:
            old = db.execute('SELECT backend,workspace FROM agent_task_runtime_bindings WHERE invocation_id=?',
                             (invocation_id,)).fetchone()
            binding = (backend, encode(workspace))
            if old is None:
                db.execute('INSERT INTO agent_task_runtime_bindings VALUES(?,?,?)', (invocation_id, *binding))
            elif tuple(old) != binding:
                raise AgentConflictError('task runtime binding changed')

    def runtime_handoff(self, session_scope_id):
        with self.store.transaction(_read_only=True) as db:
            row = db.execute('SELECT * FROM agent_task_handoffs WHERE session_scope_id=?',
                             (session_scope_id,)).fetchone()
            return None if row is None else dict(row)

    def handoff(self, db, row, target, source_id, backend, workspace):
        """Move a stopped, dedicated task session inside the acceptance transaction."""
        source = self.metadata(db, source_id)
        if source is None or source['role'] != row['agent'] or source['state'] not in ('settled', 'cancelled'):
            raise TaskInstanceError('session source must be a settled task of the same role')
        old = self.store._request(db.execute(
            f'SELECT * FROM {self.store._table(db, source_id)} WHERE invocation_id=?', (source_id,)).fetchone(), db)
        if (old['state'] not in ('succeeded', 'failed', 'cancelled') or not old['session_id']
                or old['session_id'] != source['native_session_id'] or source['owner'] is not None
                or source['quarantined']):
            raise TaskInstanceError('session source has no confirmed stopped native session')
        prior = db.execute('SELECT * FROM agent_task_handoffs WHERE session_scope_id=?',
                           (source['session_scope_id'],)).fetchone()
        binding = db.execute('SELECT backend,workspace FROM agent_task_runtime_bindings WHERE invocation_id=?',
                             (source_id,)).fetchone()
        release = db.execute('SELECT state,proof FROM agent_resource_ownership WHERE invocation_id=?',
                             (source_id,)).fetchall()
        inherited_unstarted = (prior is not None and old['content'].get('resume_from') is not None
                               and old['state'] == 'cancelled' and old['command'] is None
                               and not release and db.execute(
                                   'SELECT 1 FROM agent_native_ownership WHERE invocation_id=?',
                                   (source_id,)).fetchone() is None)
        released = len(release) == 1 and release[0]['state'] == 'released' and release[0]['proof'] is not None
        if not released and not inherited_unstarted:
            raise TaskInstanceError('session source lacks a durable resource release')
        if binding is None:
            binding = prior
        if binding is None or binding['backend'] != backend or not workspace_binding_matches(binding['workspace'], workspace):
            raise TaskInstanceError('session source has a different or unverified backend or workspace')
        if db.execute('SELECT 1 FROM agent_task_sessions WHERE instance_id=? AND session_scope_id<>?',
                      (source['instance_id'], source['session_scope_id'])).fetchone():
            raise TaskInstanceError('session source must have a dedicated task instance')
        if self._queued(db, source['instance_id']):
            raise TaskInstanceError('session source still has accepted work')
        if db.execute('SELECT 1 FROM agent_task_messages WHERE instance_id=? AND sequence>? LIMIT 1',
                      (source['instance_id'], source['sequence'])).fetchone():
            raise TaskInstanceError('session source is no longer the latest invocation in its instance')
        if (source['instance_id'] == target['instance_id'] or target['sequence'] != 1
                or target['native_session_id'] is not None):
            raise TaskInstanceError('session handoff requires a fresh destination instance')
        if db.execute('SELECT 1 FROM agent_task_handoffs WHERE source_scope_id=?',
                      (source['session_scope_id'],)).fetchone():
            raise TaskInstanceError('session source was already handed off')
        runtime_instance = source['instance_id'] if prior is None else prior['runtime_instance_id']
        runtime_scope = source['session_scope_id'] if prior is None else prior['runtime_scope_id']
        db.execute('INSERT INTO agent_task_handoffs VALUES(?,?,?,?,?,?,?)',
                   (target['session_scope_id'], source['session_scope_id'], source_id,
                    runtime_instance, runtime_scope, backend, binding['workspace']))
        db.execute('UPDATE agent_task_sessions SET native_session_id=? WHERE session_scope_id=?',
                   (source['native_session_id'], target['session_scope_id']))
        db.execute('UPDATE agent_requests SET session_id=? WHERE invocation_id=?',
                   (source['native_session_id'], row['invocation_id']))

    def validate_replay(self, row, session_key=None, *, frozen_epoch, db=None):
        if db is None:
            with self.store.transaction() as tx:
                return self.validate_replay(row, session_key, frozen_epoch=frozen_epoch, db=tx)
        meta = self.metadata(db, row['invocation_id'])
        if not self.enabled(row['config']):
            if meta is not None: raise AgentConflictError('task binding unexpectedly exists')
            return None
        mode, key, smode, skey = self._keys(row, session_key)
        if (meta is None or (meta['role'], meta['config_version'], meta['epoch'], meta['instance_mode'],
                meta['instance_key'], meta['session_mode'], meta['session_key']) !=
                (row['agent'], row['config_version'], frozen_epoch, mode, key, smode, skey)):
            raise AgentConflictError('task request replay has different binding')
        return meta

    def _queued(self, db, instance_id):
        messages = db.execute("SELECT * FROM agent_task_messages WHERE instance_id=? AND state IN ('queued','unadmitted') ORDER BY sequence", (instance_id,)).fetchall()
        return [(m, self.store._request(db.execute(f'SELECT * FROM {self.store._table(db, m["invocation_id"])} WHERE invocation_id=?',
                 (m['invocation_id'],)).fetchone(), db)) for m in messages]

    @staticmethod
    def _known(row, authorized_nodes):
        if row['state'] == 'admission_pending': return False
        return (row['invocation_id'] == row['root_invocation_id'] or
                row['content'].get('origin') is None or row['invocation_id'] in authorized_nodes)

    def _cancel_unstarted(self, db, row, code):
        if row['command'] is not None or row['state'] not in ('accepted', 'cancelled'):
            raise TaskInstanceError('queued invocation has uncertain execution state')
        table = self.store._table(db, row['invocation_id'])
        db.execute("UPDATE agent_task_messages SET state='cancelled' WHERE invocation_id=?", (row['invocation_id'],))
        changed = db.execute(f"UPDATE {table} SET state='cancelled',cancel_requested=1,result=? WHERE invocation_id=? AND state='accepted'",
                   (encode({'status': 'cancelled', 'value': {'failure': {'code': code}}}), row['invocation_id']))
        if changed.rowcount:
            self.store._record_terminal(db, row['invocation_id'])

    def attach(self, db, row, session_key=None, *, frozen_epoch, authorized_nodes=frozenset()):
        if not self.enabled(row['config']): return None
        if type(frozen_epoch) is not int or frozen_epoch < 1: raise TaskInstanceError('frozen epoch required')
        version = db.execute('SELECT config_version FROM agent_task_epoch_versions WHERE role=? AND epoch=?', (row['agent'], frozen_epoch)).fetchone()
        if version is None or version['config_version'] != row['config_version']:
            raise AgentConflictError('unknown task configuration epoch')
        if self.metadata(db, row['invocation_id']) is not None:
            return self.validate_replay(row, session_key, frozen_epoch=frozen_epoch, db=db)
        mode, key, smode, skey = self._keys(row, session_key)
        instance = db.execute('SELECT * FROM agent_task_instances WHERE role=? AND epoch=? AND mode=? AND instance_key=?',
                              (row['agent'], frozen_epoch, mode, key)).fetchone()
        if instance is None:
            db.execute('INSERT INTO agent_task_instances(instance_id,role,config_version,epoch,mode,instance_key) VALUES(?,?,?,?,?,?)',
                       (uuid4().hex, row['agent'], row['config_version'], frozen_epoch, mode, key))
            instance = db.execute('SELECT * FROM agent_task_instances WHERE role=? AND epoch=? AND mode=? AND instance_key=?',
                                  (row['agent'], frozen_epoch, mode, key)).fetchone()
        if instance['config_version'] != row['config_version']: raise AgentConflictError('task epoch configuration differs')
        retired = db.execute('''SELECT 1 FROM agent_task_handoffs h JOIN agent_task_sessions s
            ON h.source_scope_id=s.session_scope_id WHERE s.instance_id=? LIMIT 1''',
            (instance['instance_id'],)).fetchone()
        if retired:
            raise TaskInstanceError('task instance was retired by a session handoff')
        session = db.execute('SELECT * FROM agent_task_sessions WHERE instance_id=? AND mode=? AND session_key=?',
                             (instance['instance_id'], smode, skey)).fetchone()
        if session is None:
            db.execute('INSERT INTO agent_task_sessions VALUES(?,?,?,?,NULL)', (uuid4().hex, instance['instance_id'], smode, skey))
            session = db.execute('SELECT * FROM agent_task_sessions WHERE instance_id=? AND mode=? AND session_key=?',
                                 (instance['instance_id'], smode, skey)).fetchone()
        queued = [(m, r) for m, r in self._queued(db, instance['instance_id']) if m['session_scope_id'] == session['session_scope_id']]
        policy, capacity = row['config']['mailbox']['policy'], row['config']['mailbox']['capacity']
        if policy not in ('queue', 'reject', 'replace_pending', 'cancel_and_replace') or type(capacity) is not int or capacity < 1:
            raise TaskInstanceError('invalid mailbox policy')
        # An unclassified earlier operation is a barrier to later admissions in
        # that session, including policies that would otherwise replace it.
        if any(m['state'] == 'unadmitted' for m, _ in queued):
            raise TaskInstanceError('queued child admission is uncertain')
        deferred = row['content'].get('origin') is not None
        if not deferred:
            self._apply_policy(db, row, instance, session['session_scope_id'], queued, authorized_nodes)
        elif policy == 'queue' and len(queued) >= capacity:
            raise TaskInstanceError('task mailbox is full')
        seq = db.execute('SELECT COALESCE(MAX(sequence),0)+1 FROM agent_task_messages WHERE instance_id=?', (instance['instance_id'],)).fetchone()[0]
        db.execute('INSERT INTO agent_task_messages VALUES(?,?,?,?,?)', (row['invocation_id'], instance['instance_id'],
            session['session_scope_id'], seq, 'unadmitted' if deferred else 'queued'))
        return self.metadata(db, row['invocation_id'])

    def _apply_policy(self, db, row, instance, scope, queued, authorized_nodes):
        policy, capacity = row['config']['mailbox']['policy'], row['config']['mailbox']['capacity']
        owner_meta = self.metadata(db, instance['owner']) if instance['owner'] else None
        owner_same = owner_meta is not None and owner_meta['session_scope_id'] == scope
        if policy == 'reject' and (queued or owner_same):
            raise TaskInstanceError('task session is busy')
        if policy in ('replace_pending', 'cancel_and_replace'):
            if any(m['state'] == 'unadmitted' or not self._known(r, authorized_nodes) for m, r in queued):
                raise TaskInstanceError('queued child admission is uncertain')
            for _, pending in queued: self._cancel_unstarted(db, pending, 'mailbox_replaced')
            queued = []
        if policy == 'cancel_and_replace' and owner_same:
            ids = db.execute('''WITH RECURSIVE subtree(invocation_id) AS (SELECT ? UNION
                SELECT m.invocation_id FROM agent_node_meta m JOIN subtree s ON m.parent_invocation_id=s.invocation_id)
                SELECT invocation_id FROM subtree''', (instance['owner'],)).fetchall()
            for item in ids:
                table = self.store._table(db, item[0])
                db.execute(f'UPDATE {table} SET cancel_requested=1 WHERE invocation_id=?', (item[0],))
        if len(queued) >= capacity: raise TaskInstanceError('task mailbox is full')

    def discard_unstarted(self, row, code, *, authorized_nodes=frozenset()):
        """Terminalize an authorized, unstarted request after policy refusal."""
        if type(code) is not str or not code.strip():
            raise ValueError('a failure code is required')
        with self.store.transaction() as db:
            meta = self.metadata(db, row['invocation_id'])
            if meta is None:
                raise KeyError(row['invocation_id'])
            table = self.store._table(db, row['invocation_id'])
            current = self.store._request(db.execute(f'SELECT * FROM {table} WHERE invocation_id=?',
                                          (row['invocation_id'],)).fetchone(), db)
            if not self._known(current, authorized_nodes):
                raise TaskInstanceError('child admission is uncertain')
            if meta['state'] not in ('queued', 'unadmitted') or meta['owner'] == row['invocation_id']:
                raise TaskInstanceError('invocation is not unstarted')
            self._cancel_unstarted(db, current, code)

    def claim(self, row, *, authorized_nodes=frozenset()):
        with self.store.transaction() as db:
            meta = self.metadata(db, row['invocation_id'])
            if meta is None: raise KeyError(row['invocation_id'])
            table = self.store._table(db, row['invocation_id'])
            current = self.store._request(db.execute(f'SELECT * FROM {table} WHERE invocation_id=?',
                                          (row['invocation_id'],)).fetchone(), db)
            if not self._known(current, authorized_nodes): return False
            if meta['state'] == 'unadmitted':
                # Project the exact externally verified caller receipt before
                # performing the policy; no sidecar state grants authority.
                if current['cancel_requested'] or current['deadline'] <= time.time() or current['state'] == 'cancelled':
                    self._cancel_unstarted(db, current, 'task_expired_or_cancelled')
                    return False
                if current['state'] != 'accepted' or current['command'] is not None:
                    raise TaskInstanceError('child admission has uncertain execution state')
                instance = db.execute('SELECT * FROM agent_task_instances WHERE instance_id=?', (meta['instance_id'],)).fetchone()
                earlier = [(m, r) for m, r in self._queued(db, meta['instance_id'])
                           if m['session_scope_id'] == meta['session_scope_id'] and m['sequence'] < meta['sequence']]
                self._apply_policy(db, current, instance, meta['session_scope_id'], earlier, authorized_nodes)
                db.execute("UPDATE agent_task_messages SET state='queued' WHERE invocation_id=? AND state='unadmitted'", (row['invocation_id'],))
                meta = self.metadata(db, row['invocation_id'])
            if meta['state'] == 'active': return meta['owner'] == row['invocation_id'] and not meta['quarantined']
            if meta['state'] != 'queued': return False
            # Prune independently authorized expirations even behind uncertain
            # admissions. The FIFO dispatch scan below retains their barrier.
            for message, pending in self._queued(db, meta['instance_id']):
                if message['state'] == 'unadmitted' or not self._known(pending, authorized_nodes):
                    continue
                if pending['command'] is not None or pending['state'] not in ('accepted', 'cancelled'):
                    raise TaskInstanceError('queued invocation has uncertain execution state')
                if pending['cancel_requested'] or pending['deadline'] <= time.time() or pending['state'] == 'cancelled':
                    self._cancel_unstarted(db, pending, 'task_expired_or_cancelled')
            if meta['owner'] is not None or meta['quarantined']: return False
            for message, current in self._queued(db, meta['instance_id']):
                if message['state'] == 'unadmitted' or not self._known(current, authorized_nodes): return False
                if current['command'] is not None or current['state'] not in ('accepted', 'cancelled'):
                    raise TaskInstanceError('queued invocation has uncertain execution state')
                if current['cancel_requested'] or current['deadline'] <= time.time() or current['state'] == 'cancelled':
                    self._cancel_unstarted(db, current, 'task_expired_or_cancelled')
                    continue
                if message['invocation_id'] != row['invocation_id']: return False
                db.execute('UPDATE agent_task_instances SET owner=? WHERE instance_id=?', (row['invocation_id'], meta['instance_id']))
                db.execute("UPDATE agent_task_messages SET state='active' WHERE invocation_id=?", (row['invocation_id'],))
                return True
            return False

    def bind_native(self, invocation_id, native_id, *, db=None):
        if type(native_id) is not str or not native_id: raise ValueError('invalid native session ID')
        if db is None:
            with self.store.transaction() as tx: return self.bind_native(invocation_id, native_id, db=tx)
        meta = self.metadata(db, invocation_id)
        if meta is None or meta['state'] != 'active' or meta['owner'] != invocation_id or meta['quarantined']:
            raise TaskInstanceError('invocation does not own the instance')
        if meta['native_session_id'] not in (None, native_id): raise AgentConflictError('native session differs')
        db.execute('UPDATE agent_task_sessions SET native_session_id=? WHERE session_scope_id=?', (native_id, meta['session_scope_id']))

    def settle(self, invocation_id, cleanup_confirmed):
        if type(cleanup_confirmed) is not bool: raise ValueError('cleanup confirmation must be boolean')
        with self.store.transaction() as db:
            meta = self.metadata(db, invocation_id)
            if meta is None or meta['state'] != 'active' or meta['owner'] != invocation_id:
                raise TaskInstanceError('invocation does not own the instance')
            if cleanup_confirmed:
                db.execute('UPDATE agent_task_instances SET owner=NULL,quarantined=0 WHERE instance_id=?', (meta['instance_id'],))
                db.execute("UPDATE agent_task_messages SET state='settled' WHERE invocation_id=?", (invocation_id,))
            else:
                db.execute('UPDATE agent_task_instances SET quarantined=1 WHERE instance_id=?', (meta['instance_id'],))

    def pending(self, agent=None):
        with self.store.transaction(_read_only=True) as db:
            sql = "SELECT m.invocation_id,m.state FROM agent_task_messages m JOIN agent_task_instances i USING(instance_id) WHERE m.state IN ('unadmitted','queued','active')"
            params = ()
            if agent is not None: sql += ' AND i.role=?'; params = (agent,)
            return [dict(row) for row in db.execute(sql + ' ORDER BY m.rowid', params)]
