"""Agent-side durable dependency delivery primitives.

All mutation primitives use a caller-owned transaction. They do not schedule
work or assert atomicity with SDK execution state.
"""
from __future__ import annotations

import os
import math
import json
from pathlib import Path
import sqlite3
import stat
import tempfile
import threading
import time
from typing import NamedTuple
from uuid import uuid4

from .store import AgentConflictError, AgentStore, _group_origin, encode


class DependencyDeliveryError(ValueError):
    """Dependency storage is incomplete, incompatible, or fenced."""


_VERSION = 1
_TABLES = {
    'agent_dependency_schema': '''CREATE TABLE agent_dependency_schema(version INTEGER NOT NULL)''',
    'agent_dependency_events': '''CREATE TABLE agent_dependency_events(event_id TEXT PRIMARY KEY NOT NULL, content TEXT NOT NULL, targets TEXT)''',
    'agent_dependency_receipts': '''CREATE TABLE agent_dependency_receipts(event_id TEXT NOT NULL, scope TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 0, owner TEXT, lease_id TEXT, lease_until REAL, consumed INTEGER NOT NULL DEFAULT 0, outcome TEXT, acknowledged INTEGER NOT NULL DEFAULT 0, ack_owner TEXT, ack_generation INTEGER, ack_lease_id TEXT, ack_epoch TEXT, PRIMARY KEY(event_id, scope), FOREIGN KEY(event_id) REFERENCES agent_dependency_events(event_id))''',
    'agent_dependency_clock': '''CREATE TABLE agent_dependency_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1), epoch TEXT, last_time REAL NOT NULL)''',
    'agent_dependency_plan_modes': '''CREATE TABLE agent_dependency_plan_modes(run_id TEXT PRIMARY KEY NOT NULL, root_invocation_id TEXT NOT NULL UNIQUE, mode TEXT NOT NULL CHECK(mode IN ('legacy_scan','event')), ended INTEGER NOT NULL CHECK(ended IN (0,1)), frozen_document TEXT NOT NULL)''',
}
MAX_LEASE_SECONDS = 300.0


class LeaseToken(NamedTuple):
    epoch: str
    generation: int
    lease_id: str


_clock_lock = threading.Lock()
_clock_high_water = {}


def _objects(db):
    return dict(db.execute("SELECT name, sql FROM sqlite_master WHERE name LIKE 'agent_dependency_%' AND sql IS NOT NULL"))


def _validate(db):
    objects = _objects(db)
    if objects != _TABLES:
        raise DependencyDeliveryError('incomplete or unknown dependency schema')
    if [tuple(row) for row in db.execute('SELECT version FROM agent_dependency_schema')] != [(_VERSION,)]:
        raise DependencyDeliveryError('unsupported dependency schema')
    rows = db.execute('SELECT singleton,epoch,last_time FROM agent_dependency_clock').fetchall()
    if (len(rows) != 1 or rows[0][0] != 1 or (rows[0][1] is not None and
            (type(rows[0][1]) is not str or not rows[0][1])) or
            not isinstance(rows[0][2], (int, float)) or not math.isfinite(rows[0][2]) or rows[0][2] < 0):
        raise DependencyDeliveryError('invalid dependency clock state')


def preflight_dependency_store(path):
    """Inspect before any host initialization write, without creating a file."""
    path = Path(path)
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and info.st_uid != os.getuid()):
        raise PermissionError('control store must be a regular host-owned file')
    db = sqlite3.connect(path.absolute().as_uri() + '?mode=ro', uri=True, timeout=5)
    try:
        if not _objects(db):
            raise DependencyDeliveryError('dependency schema missing; explicit upgrade required')
        _validate(db)
        validate_plan_modes(db)
    finally:
        db.close()


def initialize_dependency_store(db):
    """Create new tables in the caller's transaction for a fresh sidecar only."""
    _transaction(db)
    if _objects(db):
        raise DependencyDeliveryError('dependency schema already exists or is partial')
    for sql in _TABLES.values():
        db.execute(sql)
    db.execute('INSERT INTO agent_dependency_schema VALUES (?)', (_VERSION,))
    db.execute('INSERT INTO agent_dependency_clock VALUES (1,NULL,0)')


def _legacy_structure(db):
    """Compare the Agent core schema (v1 or v2) to a fresh baseline."""
    versions = [tuple(row) for row in db.execute('SELECT version FROM agent_schema')]
    if versions not in ([(1,)], [(2,)]):
        raise DependencyDeliveryError('expected complete Agent schema 1 or 2')
    from .store import _AGENT_V2_INDEX_NAMES
    is_v1 = versions == [(1,)]
    # AgentStore defines the authoritative core and creates it without SDK data.
    with tempfile.TemporaryDirectory() as temp:
        baseline = AgentStore(Path(temp) / 'control.sqlite3')
        reference = sqlite3.connect(baseline.path)
        try:
            tables = [r[0] for r in reference.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_%'")]
            for table in tables:
                # Names originate exclusively from the local authoritative schema.
                quoted = '"' + table.replace('"', '""') + '"'
                expected = reference.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
                actual = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
                if actual is None or actual[0] != expected[0]:
                    raise DependencyDeliveryError('incomplete or altered legacy Agent table definition')
                expected_triggers = list(reference.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name=? ORDER BY name", (table,)))
                actual_triggers = [tuple(row) for row in db.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name=? ORDER BY name", (table,))]
                if actual_triggers != expected_triggers:
                    raise DependencyDeliveryError('unknown legacy Agent table trigger')
                if [tuple(row) for row in db.execute(f'PRAGMA table_info({quoted})')] != list(reference.execute(f'PRAGMA table_info({quoted})')):
                    raise DependencyDeliveryError('incomplete legacy Agent schema')
                def indexes(conn, *, drop_v2=False):
                    result = []
                    for row in conn.execute(f'PRAGMA index_list({quoted})'):
                        if drop_v2 and row[1] in _AGENT_V2_INDEX_NAMES:
                            continue
                        name = '"' + row[1].replace('"', '""') + '"'
                        columns = tuple(tuple(item[1:]) for item in conn.execute(f'PRAGMA index_info({name})'))
                        sql = conn.execute('SELECT sql FROM sqlite_master WHERE name=?', (row[1],)).fetchone()
                        result.append((row[2], row[3], row[4], columns, sql[0] if sql else None))
                    return sorted(result, key=repr)
                if indexes(db) != indexes(reference, drop_v2=is_v1):
                    raise DependencyDeliveryError('incomplete legacy Agent indexes')
        finally:
            try:
                reference.close()
            finally:
                baseline.close()


def upgrade_dependency_store(state_dir, *, from_version):
    """Mark open legacy plans scan-only in one stopped-host transaction.

    The host uses these persisted modes when advancing existing plans and
    creates new plans in event mode. The upgrade does not reconstruct past
    events or change SDK execution and budget stores.
    """
    if type(from_version) is not int or from_version != 1:
        raise ValueError('from_version must be 1')
    directory = Path(state_dir).absolute()
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or (os.name != 'nt' and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
        raise PermissionError('upgrade requires an existing private host state directory')
    path = directory / 'control.sqlite3'
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and info.st_uid != os.getuid()):
        raise PermissionError('upgrade requires the original host-owned control store')
    from ._host_lock import acquire_host_lock
    lock = acquire_host_lock(directory)
    try:
        db = sqlite3.connect(path, timeout=5)
        try:
            db.execute('BEGIN IMMEDIATE')
            if _objects(db):
                raise DependencyDeliveryError('dependency schema already exists or is partial')
            try:
                _legacy_structure(db)
            except sqlite3.DatabaseError as exc:
                raise DependencyDeliveryError('incomplete legacy Agent schema') from exc
            _validate_legacy_plans(db)
            initialize_dependency_store(db)
            db.execute('''INSERT INTO agent_dependency_plan_modes(run_id,root_invocation_id,mode,ended,frozen_document)
                SELECT run_id,root_invocation_id,'legacy_scan',closed,document FROM agent_plans''')
            validate_plan_modes(db)
            _validate(db)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        return {'from_version': 1, 'version': _VERSION}
    finally:
        os.close(lock)


def _id(value, label):
    if type(value) is not str or not value.strip():
        raise ValueError(f'{label} must be a nonempty string')
    return value


def _transaction(db):
    if not db.in_transaction:
        raise DependencyDeliveryError('caller must begin a transaction')


def _validate_legacy_plans(db):
    """Check exact legacy plan ownership without changing frozen documents."""
    for run_id, root, closed, document in db.execute('SELECT run_id,root_invocation_id,closed,document FROM agent_plans'):
        if (type(run_id) is not str or not run_id.strip() or type(root) is not str or not root.strip()
                or type(closed) is not int or closed not in (0, 1)):
            raise DependencyDeliveryError('invalid legacy plan identity or status')
        matches = db.execute('SELECT agent FROM agent_requests WHERE run_id=? AND invocation_id=?', (run_id, root)).fetchall()
        if len(matches) != 1:
            raise DependencyDeliveryError('legacy plan root identity is inconsistent')
        meta = db.execute('''SELECT root_invocation_id,parent_invocation_id,problem_id,round,depth,plan_key
            FROM agent_node_meta WHERE invocation_id=?''', (root,)).fetchone()
        if meta is None or tuple(meta) != (root, None, run_id, 0, 0, 'root'):
            raise DependencyDeliveryError('legacy plan root metadata is inconsistent')
        try:
            def invalid_constant(value):
                raise ValueError('non-finite JSON number')
            frozen = json.loads(document, parse_constant=invalid_constant)
        except (TypeError, ValueError) as exc:
            raise DependencyDeliveryError('legacy plan document is invalid JSON') from exc
        if type(frozen) is not dict or type(frozen.get('root')) is not str or not frozen['root'].strip():
            raise DependencyDeliveryError('legacy frozen plan is missing its root role')
        if frozen['root'] != matches[0][0]:
            raise DependencyDeliveryError('legacy plan root role is inconsistent')
        agents = frozen.get('agents')
        if type(agents) is not dict or not agents or frozen['root'] not in agents:
            raise DependencyDeliveryError('legacy frozen plan has invalid agents')
        def validate_templates(templates):
            return (type(templates) is dict and bool(templates)
                    and all(type(role) is str and bool(role.strip())
                            and type(template) is dict and type(template.get('config')) is dict
                            and type(template.get('prompt')) is str
                            for role, template in templates.items()))
        if not validate_templates(agents):
            raise DependencyDeliveryError('legacy frozen plan has invalid agent templates')
        if 'roles' in frozen and not validate_templates(frozen['roles']):
            raise DependencyDeliveryError('legacy frozen plan has invalid role templates')
        if not closed:
            for template in agents.values():
                config = template['config']
                budget = config.get('budget')
                seconds = budget.get('seconds') if type(budget) is dict else None
                if (type(config.get('inputs')) is not dict or type(config.get('dependencies')) is not list
                        or any(type(item) is not str or not item.strip() for item in config['dependencies'])
                        or type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds <= 0):
                    raise DependencyDeliveryError('open legacy plan has invalid scheduler configuration')


def validate_plan_modes(db):
    """Validate all markers and require one for every existing plan.

    Call only after plan creation/upgrade inserts its marker in the transaction.
    """
    _validate_legacy_plans(db)
    for run_id, root, mode, ended, frozen in db.execute('SELECT run_id,root_invocation_id,mode,ended,frozen_document FROM agent_dependency_plan_modes'):
        plan = db.execute('SELECT root_invocation_id,closed,document FROM agent_plans WHERE run_id=?', (run_id,)).fetchone()
        if (plan is None or plan[0] != root or mode not in ('legacy_scan', 'event')
                or type(ended) is not int or ended not in (0, 1) or plan[1] != ended or plan[2] != frozen):
            raise DependencyDeliveryError('dependency plan mode metadata is inconsistent')
    if db.execute('''SELECT 1 FROM agent_plans p LEFT JOIN agent_dependency_plan_modes m ON m.run_id=p.run_id
                     WHERE m.run_id IS NULL LIMIT 1''').fetchone():
        raise DependencyDeliveryError('plan has no dependency mode')


def plan_mode(db, run_id, root_invocation_id):
    """Read the exact required marker for a plan."""
    _id(run_id, 'run_id')
    _id(root_invocation_id, 'root_invocation_id')
    plan = db.execute('SELECT root_invocation_id,closed,document FROM agent_plans WHERE run_id=?', (run_id,)).fetchone()
    if plan is None or plan[0] != root_invocation_id or type(plan[1]) is not int or plan[1] not in (0, 1):
        raise DependencyDeliveryError('plan identity or status is inconsistent')
    row = db.execute('SELECT root_invocation_id,mode,ended,frozen_document FROM agent_dependency_plan_modes WHERE run_id=?', (run_id,)).fetchone()
    if row is None:
        raise DependencyDeliveryError('plan has no dependency mode')
    if row[0] != root_invocation_id or row[1] not in ('legacy_scan', 'event') or row[2] != plan[1] or row[3] != plan[2]:
        raise DependencyDeliveryError('dependency plan mode metadata is inconsistent')
    return {'mode': row[1], 'ended': bool(row[2])}


def create_event_plan(db, run_id, root_invocation_id, document):
    """Insert a plan and its event marker together in the caller transaction.

    Exact replay requires both the matching plan and its event marker. Never
    infer that an existing unmarked plan was created after migration.
    """
    _transaction(db)
    _id(run_id, 'run_id')
    _id(root_invocation_id, 'root_invocation_id')
    content = encode(document)
    plan = db.execute('SELECT root_invocation_id,closed,document FROM agent_plans WHERE run_id=?', (run_id,)).fetchone()
    if plan is not None:
        marker = plan_mode(db, run_id, root_invocation_id)
        if plan[2] != content or marker['mode'] != 'event':
            raise DependencyDeliveryError('dependency plan content or mode conflict')
        return False
    root = db.execute('SELECT agent FROM agent_requests WHERE run_id=? AND invocation_id=?', (run_id, root_invocation_id)).fetchone()
    if root is None or (type(document) is dict and 'root' in document and document['root'] != root[0]):
        raise DependencyDeliveryError('plan root identity or role is inconsistent')
    if db.execute('SELECT 1 FROM agent_dependency_plan_modes WHERE run_id=? OR root_invocation_id=?', (run_id, root_invocation_id)).fetchone():
        raise DependencyDeliveryError('orphan or conflicting dependency plan marker')
    db.execute('SAVEPOINT dependency_plan_creation')
    try:
        db.execute('INSERT INTO agent_plans(run_id,root_invocation_id,document,closed) VALUES (?,?,?,0)', (run_id, root_invocation_id, content))
        db.execute("INSERT INTO agent_dependency_plan_modes(run_id,root_invocation_id,mode,ended,frozen_document) VALUES (?,?,'event',0,?)", (run_id, root_invocation_id, content))
        db.execute('RELEASE SAVEPOINT dependency_plan_creation')
    except BaseException:
        db.execute('ROLLBACK TO SAVEPOINT dependency_plan_creation')
        db.execute('RELEASE SAVEPOINT dependency_plan_creation')
        raise
    return True


def end_marked_plan(db, run_id, root_invocation_id):
    """Close a marked plan and its compatibility lifecycle atomically."""
    _transaction(db)
    marker = plan_mode(db, run_id, root_invocation_id)
    if marker['ended']:
        return False
    db.execute('UPDATE agent_plans SET closed=1 WHERE run_id=?', (run_id,))
    db.execute('UPDATE agent_dependency_plan_modes SET ended=1 WHERE run_id=?', (run_id,))
    return True


def _monotonic_time():
    return time.monotonic()


def begin_host_epoch(db):
    """Rotate startup epoch and invalidate unacknowledged leases atomically.

    ONLY the active host holding the existing exclusive host lock may call this
    during startup. Commit before publishing the epoch or accepting work. This
    primitive cannot verify the host lock and is not integrated with the host.
    """
    _transaction(db)
    epoch = str(uuid4())
    cursor = db.execute('UPDATE agent_dependency_clock SET epoch=?,last_time=0 WHERE singleton=1', (epoch,))
    if cursor.rowcount != 1:
        raise DependencyDeliveryError('invalid dependency clock state')
    db.execute('UPDATE agent_dependency_receipts SET owner=NULL,lease_id=NULL,lease_until=NULL WHERE acknowledged=0')
    return epoch


def _lease_time(db, expected_epoch):
    """Acquire write ownership before sampling the monotonic clock.

    An in-process high-water mark preserves observations even when the caller
    rolls back. Durable clock values persist only on commit. A new epoch is
    mandatory at every host startup and must be committed before accepting work.
    """
    _transaction(db)
    _id(expected_epoch, 'expected_epoch')
    cursor = db.execute('UPDATE agent_dependency_clock SET last_time=last_time WHERE singleton=1')
    if cursor.rowcount != 1:
        raise DependencyDeliveryError('invalid dependency clock state')
    now = _observe_lease_clock(db, expected_epoch)
    db.execute('UPDATE agent_dependency_clock SET last_time=? WHERE singleton=1', (now,))
    return now


def _observe_lease_clock(db, expected_epoch):
    """Validate a host observation, retaining its process-local high water."""
    _transaction(db)
    _id(expected_epoch, 'expected_epoch')
    row = db.execute('SELECT epoch,last_time FROM agent_dependency_clock WHERE singleton=1').fetchone()
    if row is None:
        raise DependencyDeliveryError('invalid dependency clock state')
    epoch, previous = row
    if epoch != expected_epoch:
        raise DependencyDeliveryError('dependency host epoch is stale or not initialized')
    now = _monotonic_time()
    with _clock_lock:
        high_water = _clock_high_water.get(epoch, 0)
        if (type(now) not in (int, float) or not math.isfinite(now) or
                type(previous) not in (int, float) or not math.isfinite(previous) or previous < 0 or
                now < previous or now < high_water):
            raise DependencyDeliveryError('dependency clock moved backward or is invalid')
        _clock_high_water[epoch] = now
    return now


def _empty_delivery_poll(db, owner, *, expected_epoch, lease_seconds):
    """Read-only hint; a nonempty queue always requires fresh write admission.

    The exclusively owned host epoch retains empty observations in memory,
    just as rolled-back lease samples do. No receipt or lease is granted and
    no empty result is cached across polls.
    """
    _transaction(db)
    _id(owner, 'owner')
    if (type(lease_seconds) not in (int, float) or not math.isfinite(lease_seconds)
            or not 0 < lease_seconds <= MAX_LEASE_SECONDS):
        raise ValueError('lease duration must be positive and at most 300 seconds')
    _observe_lease_clock(db, expected_epoch)
    return db.execute('SELECT 1 FROM agent_dependency_receipts WHERE acknowledged=0 LIMIT 1').fetchone() is None


def put_event(db, event_id, content):
    """Persist immutable identity/content; return True only on first insertion."""
    _transaction(db)
    _id(event_id, 'event_id')
    if type(content) is not dict or any(type(key) is not str for key in content):
        raise ValueError('event content must be a JSON object with string keys')
    document = _group_origin(content)
    row = db.execute('SELECT content FROM agent_dependency_events WHERE event_id=?', (event_id,)).fetchone()
    if row is not None:
        if row[0] != document:
            raise AgentConflictError('dependency event identity reused with different content')
        return False
    db.execute('INSERT INTO agent_dependency_events(event_id,content) VALUES (?,?)', (event_id, document))
    return True


def _target_scopes(scopes):
    if type(scopes) not in (list, tuple, set, frozenset):
        raise ValueError('scopes must be a collection of scope strings')
    values = list(scopes)
    for scope in values:
        _id(scope, 'scope')
    if len(set(values)) != len(values):
        raise ValueError('scopes must be unique')
    return sorted(values)


def _receipt_scopes(db, event_id):
    return sorted(row[0] for row in db.execute(
        'SELECT scope FROM agent_dependency_receipts WHERE event_id=?', (event_id,)))


def seal_targets(db, event_id, scopes):
    """Atomically seal the complete target set, creating any missing receipts.

    Identical replay validates both the immutable set and all receipt rows.
    The caller must commit the transaction before publishing sealed work.
    """
    _transaction(db)
    _id(event_id, 'event_id')
    targets = _target_scopes(scopes)
    document = encode(targets)
    row = db.execute('SELECT targets FROM agent_dependency_events WHERE event_id=?', (event_id,)).fetchone()
    if row is None:
        raise DependencyDeliveryError('unknown dependency event')
    existing = _receipt_scopes(db, event_id)
    if row[0] is not None:
        if row[0] != document or existing != targets:
            raise AgentConflictError('sealed dependency targets or receipts conflict')
        return False
    if not set(existing).issubset(targets):
        raise AgentConflictError('existing receipt is outside dependency targets')
    for scope in targets:
        db.execute('INSERT OR IGNORE INTO agent_dependency_receipts(event_id,scope) VALUES (?,?)', (event_id, scope))
    db.execute('UPDATE agent_dependency_events SET targets=? WHERE event_id=?', (document, event_id))
    return True


def _sealed_targets(db, event_id):
    row = db.execute('SELECT targets FROM agent_dependency_events WHERE event_id=?', (event_id,)).fetchone()
    if row is None or row[0] is None:
        raise DependencyDeliveryError('dependency target set is not sealed')
    try:
        targets = json.loads(row[0])
        canonical = _target_scopes(targets)
    except (ValueError, TypeError) as exc:
        raise DependencyDeliveryError('invalid sealed dependency targets') from exc
    if encode(canonical) != row[0] or _receipt_scopes(db, event_id) != canonical:
        raise DependencyDeliveryError('sealed dependency receipts are inconsistent')
    return canonical


def receive_event(db, event_id, scope, content):
    """Validate event content and establish an idempotent scoped receipt."""
    _transaction(db)
    _id(scope, 'scope')
    _id(event_id, 'event_id')
    row = db.execute('SELECT content,targets FROM agent_dependency_events WHERE event_id=?', (event_id,)).fetchone()
    if row is None:
        raise DependencyDeliveryError('unknown dependency event')
    if type(content) is not dict or _group_origin(content) != row[0]:
        raise AgentConflictError('dependency event content conflict')
    if row[1] is not None:
        if scope not in _sealed_targets(db, event_id):
            raise AgentConflictError('scope is outside sealed dependency targets')
        return False
    cursor = db.execute('INSERT OR IGNORE INTO agent_dependency_receipts(event_id,scope) VALUES (?,?)', (event_id, scope))
    return cursor.rowcount == 1


def claim_delivery(db, event_id, scope, owner, *, expected_epoch, lease_seconds):
    """Acquire or replace an expired lease, returning its fencing generation."""
    _transaction(db)
    _id(owner, 'owner')
    if (type(lease_seconds) not in (int, float) or not math.isfinite(lease_seconds)
            or not 0 < lease_seconds <= MAX_LEASE_SECONDS):
        raise ValueError('lease duration must be positive and at most 300 seconds')
    now = _lease_time(db, expected_epoch)
    if scope not in _sealed_targets(db, event_id):
        raise DependencyDeliveryError('scope is outside sealed dependency targets')
    return _claim_at(db, event_id, scope, owner, expected_epoch, lease_seconds, now)


def _claim_at(db, event_id, scope, owner, epoch, lease_seconds, now):
    """Fence a selected receipt; consumption independently validates content."""
    lease_until = now + lease_seconds
    if not math.isfinite(lease_until) or lease_until <= now:
        raise DependencyDeliveryError('invalid dependency lease deadline')
    lease_id = str(uuid4())
    cursor = db.execute('''UPDATE agent_dependency_receipts
        SET generation=generation+1,owner=?,lease_id=?,lease_until=?
        WHERE event_id=? AND scope=? AND acknowledged=0
          AND (owner IS NULL OR lease_until<=?)''',
        (owner, lease_id, lease_until, event_id, scope, now))
    if cursor.rowcount != 1:
        raise DependencyDeliveryError('receipt missing, acknowledged, or already leased')
    generation = db.execute('SELECT generation FROM agent_dependency_receipts WHERE event_id=? AND scope=?', (event_id, scope)).fetchone()[0]
    return LeaseToken(epoch, generation, lease_id)


def claim_next_delivery(db, owner, *, expected_epoch, lease_seconds):
    """Claim the oldest available scoped delivery, including closed plans.

    The returned identity and token must not be used until this transaction
    commits. A leased receipt is skipped until expiry or a new host epoch.
    The selected row may be corrupt: the consumer must validate the complete
    sealed set after this lease commits so one poison row cannot starve all
    other deliveries before it can be fenced.
    """
    _transaction(db)
    _id(owner, 'owner')
    if (type(lease_seconds) not in (int, float) or not math.isfinite(lease_seconds)
            or not 0 < lease_seconds <= MAX_LEASE_SECONDS):
        raise ValueError('lease duration must be positive and at most 300 seconds')
    now = _lease_time(db, expected_epoch)
    row = db.execute('''SELECT r.event_id,r.scope FROM agent_dependency_receipts r
        LEFT JOIN agent_dependency_events e ON e.event_id=r.event_id
        WHERE r.acknowledged=0 AND (r.owner IS NULL OR r.lease_until<=?)
          AND (e.targets IS NOT NULL OR e.event_id IS NULL)
        ORDER BY r.rowid LIMIT 1''', (now,)).fetchone()
    if row is None:
        return None
    event_id, scope = row
    token = _claim_at(db, event_id, scope, owner, expected_epoch, lease_seconds, now)
    return event_id, scope, token


def validate_lease(db, event_id, scope, owner, token, *, expected_epoch):
    """Fence a live delivery before planning, without consuming its receipt.

    Clock observation is recorded in the caller's transaction. Consume must
    still recheck the lease and sealed scope after planning.
    """
    _transaction(db)
    now = _lease_time(db, expected_epoch)
    if scope not in _sealed_targets(db, event_id):
        raise DependencyDeliveryError('scope is outside sealed dependency targets')
    if not isinstance(token, LeaseToken):
        raise ValueError('token must be a LeaseToken')
    if token.epoch != expected_epoch:
        raise DependencyDeliveryError('dependency lease belongs to a stale host epoch')
    row = db.execute('''SELECT generation,owner,lease_until,acknowledged,lease_id
        FROM agent_dependency_receipts WHERE event_id=? AND scope=?''', (event_id, scope)).fetchone()
    if (row is None or row[3] or row[0] != token.generation or row[4] != token.lease_id
            or row[1] != owner or row[2] is None or row[2] <= now):
        raise DependencyDeliveryError('delivery lease is absent, expired, or fenced')


def consume_delivery(db, event_id, scope, owner, token, outcome, *, expected_epoch):
    """Record business consumption once; exact replay returns False.

    The caller must include all associated business writes in this transaction,
    and perform them only when this function returns True.
    """
    _transaction(db)
    now = _lease_time(db, expected_epoch)
    if scope not in _sealed_targets(db, event_id):
        raise DependencyDeliveryError('scope is outside sealed dependency targets')
    document = encode(outcome)
    if not isinstance(token, LeaseToken):
        raise ValueError('token must be a LeaseToken')
    if token.epoch != expected_epoch:
        raise DependencyDeliveryError('dependency lease belongs to a stale host epoch')
    row = db.execute('SELECT generation,owner,lease_until,consumed,outcome,acknowledged,lease_id FROM agent_dependency_receipts WHERE event_id=? AND scope=?', (event_id, scope)).fetchone()
    if row is None or row[5] or row[0] != token.generation or row[6] != token.lease_id or row[1] != owner or row[2] is None or row[2] <= now:
        raise DependencyDeliveryError('delivery lease is absent, expired, or fenced')
    if row[3]:
        if row[4] != document:
            raise AgentConflictError('dependency consumption outcome conflict')
        return False
    db.execute('UPDATE agent_dependency_receipts SET consumed=1,outcome=? WHERE event_id=? AND scope=?', (document, event_id, scope))
    return True


def acknowledge_delivery(db, event_id, scope, owner, token, *, expected_epoch):
    """Acknowledge a consumed receipt only under its current live lease."""
    _transaction(db)
    now = _lease_time(db, expected_epoch)
    if scope not in _sealed_targets(db, event_id):
        raise DependencyDeliveryError('scope is outside sealed dependency targets')
    if not isinstance(token, LeaseToken):
        raise ValueError('token must be a LeaseToken')
    if token.epoch != expected_epoch:
        raise DependencyDeliveryError('dependency lease belongs to a stale host epoch')
    row = db.execute('SELECT generation,owner,lease_until,consumed,acknowledged,lease_id FROM agent_dependency_receipts WHERE event_id=? AND scope=?', (event_id, scope)).fetchone()
    if (row is None or row[4] or not row[3] or row[0] != token.generation
            or row[5] != token.lease_id or row[1] != owner or row[2] is None or row[2] <= now):
        raise DependencyDeliveryError('delivery lease is absent, expired, fenced, or unconsumed')
    db.execute('''UPDATE agent_dependency_receipts SET acknowledged=1,
        ack_owner=owner,ack_generation=generation,ack_lease_id=lease_id,ack_epoch=?,
        owner=NULL,lease_id=NULL,lease_until=NULL WHERE event_id=? AND scope=?''', (expected_epoch, event_id, scope))


def inspect_receipt(db, event_id, scope):
    """Read durable scoped status to reconcile a possibly lost ack response.

    Host integration must authorize the caller and select a consistent read
    transaction when this status is used with other facts.
    """
    _id(event_id, 'event_id')
    _id(scope, 'scope')
    row = db.execute('''SELECT generation,owner,lease_until,consumed,outcome,acknowledged,
        lease_id,ack_owner,ack_generation,ack_lease_id,ack_epoch
        FROM agent_dependency_receipts WHERE event_id=? AND scope=?''', (event_id, scope)).fetchone()
    if row is None:
        return None
    return {'generation': row[0], 'owner': row[1], 'lease_until': row[2],
            'consumed': bool(row[3]), 'outcome': None if row[4] is None else json.loads(row[4]),
            'acknowledged': bool(row[5]), 'lease_id': row[6],
            'ack_owner': row[7], 'ack_generation': row[8], 'ack_lease_id': row[9], 'ack_epoch': row[10]}
