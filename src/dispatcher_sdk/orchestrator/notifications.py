"""Durable application wakeups, independent of the Kernel result outbox.

Watches bind to one application attempt. Kernel events retain short-lived
recovery transitions even if recovery finishes before this consumer runs.
Delivery is at least once: applications deduplicate by notification_id.
"""
from __future__ import annotations

import json
import math
import uuid

from ..execution_kernel import StaleFenceError
from .contracts import CommandConflict, OrchestrationError, TERMINAL, canonical, digest
from .results import _identity, _integer, _positive
from .store import execute_schema


class NotificationsMixin:
    def enqueue_stall_notification(self, payload):
        """Accept one stable SDK stall episode into the existing delivery outbox."""
        if type(payload) is not dict or payload.get("kind") != "stalled":
            raise ValueError("expected a stalled notification")
        notification_id = _identity(payload.get("notification_id"), "notification_id")
        maximum = _integer(payload.get("max_deliveries", 5), "max_deliveries")
        encoded = canonical(payload)
        target = payload.get("target")
        if type(target) is not dict or not target.get("run_id") or not target.get("task_id"):
            raise ValueError("stall target must identify a Run task")
        with self._transaction() as connection:
            self._assert_not_disposed(connection, target["run_id"])
            previous = connection.execute("SELECT payload FROM sdk_notifications WHERE notification_id=?",
                (notification_id,)).fetchone()
            if previous is not None and previous[0] != encoded:
                raise CommandConflict("stall notification identity has different content")
            connection.execute("INSERT OR IGNORE INTO sdk_notifications(notification_id,payload,max_attempts,next_attempt_at) "
                "VALUES(?,?,?,?)", (notification_id, encoded, maximum, self.clock()))
            return self._notification_record(connection.execute(
                "SELECT * FROM sdk_notifications WHERE notification_id=?", (notification_id,)).fetchone())

    @staticmethod
    def _init_notifications(connection):
        execute_schema(connection, """
            CREATE TABLE IF NOT EXISTS sdk_watches (
                run_id TEXT NOT NULL, watch_id TEXT NOT NULL, task_id TEXT NOT NULL,
                execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, generation INTEGER NOT NULL DEFAULT 0,
                target TEXT NOT NULL,
                max_deliveries INTEGER NOT NULL, cursor INTEGER NOT NULL DEFAULT 0,
                completed INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(run_id,watch_id));
            CREATE TABLE IF NOT EXISTS sdk_notifications (
                notification_id TEXT PRIMARY KEY, payload TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL, lease_id TEXT, fence INTEGER NOT NULL DEFAULT 0,
                owner TEXT, expires_at REAL, next_attempt_at REAL NOT NULL,
                last_error TEXT, revision INTEGER NOT NULL DEFAULT 1);
            CREATE INDEX IF NOT EXISTS sdk_notifications_pending
                ON sdk_notifications(state,next_attempt_at);
        """)

    @staticmethod
    def _register_watch(connection, state, op):
        if state['state'] != 'running':
            raise OrchestrationError('run is terminal')
        task = state['tasks'].get(op['task_id'])
        if task is None:
            raise OrchestrationError('unknown task')
        attempt = task['attempts'][-1]
        generation = int(attempt.get('generation', 0))
        if generation != int(state.get('generation', 0)):
            raise OrchestrationError('watch must bind the current Run generation')
        maximum = _integer(op.get('max_deliveries', 5), 'max_deliveries')
        target = canonical(op['target'])
        if op['target'] is None:
            raise OrchestrationError('target must identify an application conversation')
        if connection.execute('SELECT 1 FROM sdk_watches WHERE run_id=? AND watch_id=?',
                              (state['run_id'], op['watch_id'])).fetchone():
            raise CommandConflict('watch already exists; replay the original command')
        connection.execute(
            'INSERT INTO sdk_watches(run_id,watch_id,task_id,execution_id,attempt,generation,target,max_deliveries) '
            'VALUES(?,?,?,?,?,?,?,?)',
            (state['run_id'], op['watch_id'], op['task_id'],
             attempt['command']['execution_id'], len(task['attempts']) - 1,
             generation, target, maximum))

    def _notification_collection_ready(self):
        """Advise the Host without writing an empty watch's delivery clock.

        A false result only defers collection to the next existing poll. Events,
        planned cancellations and live delivery rows still use the ordinary
        collector's atomic cursor, notification and clock transaction.
        """
        with self._readonly() as connection:
            watches = connection.execute(
                'SELECT run_id,task_id,attempt,cursor FROM sdk_watches WHERE completed=0').fetchall()
            if not watches:
                return False
            if self._notification_delivery_pending(connection):
                return True
            for watch in watches:
                row = connection.execute(
                    "SELECT value FROM sdk_run_items WHERE run_id=? AND section='attempt' AND item_key=?",
                    (watch['run_id'], canonical([watch['task_id'], watch['attempt']]))).fetchone()
                if row is None:
                    return True
                try:
                    attempt = json.loads(row[0])
                    if type(attempt['dispatched']) is not bool or type(attempt['state']) is not str:
                        return True
                    if not attempt['dispatched'] and attempt['state'] == 'cancelled':
                        return True
                except (ValueError, TypeError, KeyError):
                    # An encoded or malformed legacy item belongs to the
                    # ordinary decoder and its existing error path.
                    return True
        # Unrelated events matter too: collection advances the global cursor.
        return bool(self.kernel.events_since(min(watch['cursor'] for watch in watches), 1))

    def collect_notifications(self, *, limit=100):
        """Read at most limit Kernel events per open watch; atomically queue/cursor.

        Registration replays the bound execution's history, including an already
        settled execution. A new application attempt needs a new watch_id.
        Kernel result deliveries are neither claimed nor acknowledged here.
        """
        _integer(limit, 'limit')
        with self._readonly() as connection:
            watches = connection.execute('SELECT * FROM sdk_watches WHERE completed=0').fetchall()
        if not watches:
            return 0
        count = 0
        events_cache: dict[int, list] = {}
        for watch in watches:
            cursor_val = watch['cursor']
            if cursor_val not in events_cache:
                events_cache[cursor_val] = self.kernel.events_since(cursor_val, limit)
            events = events_cache[cursor_val]
            has_matching_event = any(event.execution_id == watch['execution_id'] for event in events)
            if has_matching_event:
                # The notice must not outrun its attempt's durable projection.
                # Read/sync after the event page so the projected snapshot is
                # at least as recent as the facts we are about to publish.
                self.sync_execution(watch['execution_id'])
            with self._results_transaction() as (connection, now):
                current = connection.execute(
                    'SELECT * FROM sdk_watches WHERE run_id=? AND watch_id=?',
                    (watch['run_id'], watch['watch_id'])).fetchone()
                if current['completed'] or current['cursor'] != watch['cursor']:
                    continue
                if not has_matching_event:
                    item = connection.execute(
                        "SELECT value FROM sdk_run_items WHERE run_id=? AND section='attempt' AND item_key=?",
                        (watch['run_id'], canonical([watch['task_id'], watch['attempt']])),
                    ).fetchone()
                    fast_attempt = None
                    if item is not None and not str(item[0]).startswith('sdk-content-v1:'):
                        try:
                            fast_attempt = json.loads(item[0])
                        except Exception:
                            fast_attempt = None
                    if (
                        fast_attempt is not None
                        and type(fast_attempt.get('dispatched')) is bool
                        and (fast_attempt['dispatched'] or fast_attempt.get('state') != 'cancelled')
                    ):
                        new_cursor = events[-1].sequence if events else watch['cursor']
                        if new_cursor != watch['cursor']:
                            connection.execute(
                                'UPDATE sdk_watches SET cursor=?,completed=0 WHERE run_id=? AND watch_id=?',
                                (new_cursor, watch['run_id'], watch['watch_id']),
                            )
                        self._failpoint('before_notification_commit')
                        continue
                state = self._load(connection, watch['run_id'])
                attempt = state['tasks'][watch['task_id']]['attempts'][watch['attempt']]
                completed = False
                for event in events:
                    if event.execution_id != watch['execution_id'] or not attempt['dispatched']:
                        continue
                    terminal = event.to_state in TERMINAL
                    recovery = (event.to_state == 'recovery_required'
                                and event.from_state != 'recovery_required')
                    if not terminal and not recovery:
                        continue
                    payload = {
                        'notification_id': digest([watch['run_id'], watch['watch_id'], event.event_id]),
                        'run_id': watch['run_id'], 'task_id': watch['task_id'],
                        'attempt': watch['attempt'], 'execution_id': event.execution_id,
                        'generation': watch['generation'],
                        'watch_id': watch['watch_id'], 'target': json.loads(watch['target']),
                        'kind': 'terminal' if terminal else 'recovery_required',
                        'state': event.to_state, 'event': event.to_dict(),
                        'result': event.data.get('result') if terminal else None,
                    }
                    count += self._queue_notification(connection, watch, payload, now)
                    if terminal:
                        completed = True
                        break
                # A planned cancellation has no Kernel execution/result to forge.
                if not attempt['dispatched'] and attempt['state'] == 'cancelled':
                    payload = {
                        'notification_id': digest([watch['run_id'], watch['watch_id'], 'planned_cancel']),
                        'run_id': watch['run_id'], 'task_id': watch['task_id'],
                        'attempt': watch['attempt'], 'execution_id': watch['execution_id'],
                        'generation': watch['generation'],
                        'watch_id': watch['watch_id'], 'target': json.loads(watch['target']),
                        'kind': 'terminal', 'state': 'cancelled', 'event': None, 'result': None,
                        'reason': attempt['cancel_reason'],
                    }
                    count += self._queue_notification(connection, watch, payload, now)
                    completed = True
                connection.execute(
                    'UPDATE sdk_watches SET cursor=?,completed=? WHERE run_id=? AND watch_id=?',
                    (events[-1].sequence if events else watch['cursor'], int(completed),
                     watch['run_id'], watch['watch_id']))
                self._failpoint('before_notification_commit')
        return count

    @staticmethod
    def _queue_notification(connection, watch, payload, now):
        return connection.execute(
            'INSERT OR IGNORE INTO sdk_notifications(notification_id,payload,max_attempts,next_attempt_at) '
            'VALUES(?,?,?,?)', (payload['notification_id'], canonical(payload), watch['max_deliveries'], now)
        ).rowcount

    @staticmethod
    def _notification_record(row):
        value = dict(row)
        value['payload'] = json.loads(value['payload'])
        value['payload'].setdefault('generation', 0)
        value['last_error'] = json.loads(value['last_error']) if value['last_error'] else None
        return value

    def load_notification(self, notification_id):
        _identity(notification_id, 'notification_id')
        with self._readonly() as connection:
            row = connection.execute('SELECT * FROM sdk_notifications WHERE notification_id=?',
                                     (notification_id,)).fetchone()
            if row is None:
                raise KeyError(notification_id)
            return self._notification_record(row)

    def list_notifications(self, *, state=None, limit=100):
        _integer(limit, 'limit')
        if state not in (None, 'pending', 'delivering', 'delivered', 'dead'):
            raise ValueError('invalid notification state')
        with self._readonly() as connection:
            rows = connection.execute(
                'SELECT * FROM sdk_notifications WHERE (? IS NULL OR state=?) ORDER BY rowid LIMIT ?',
                (state, state, limit)).fetchall()
            return tuple(self._notification_record(row) for row in rows)

    def claim_notifications(self, *, owner, lease_seconds=30, limit=1):
        _identity(owner, 'owner')
        duration = _positive(lease_seconds, 'lease_seconds')
        _integer(limit, 'limit')
        with self._results_transaction() as (connection, now):
            if not math.isfinite(now + duration):
                raise ValueError('lease expiry must be finite')
            connection.execute(
                "UPDATE sdk_notifications SET state=CASE WHEN attempts>=max_attempts THEN 'dead' ELSE 'pending' END, "
                'expires_at=NULL,next_attempt_at=?,last_error=?,revision=revision+1 '
                "WHERE state='delivering' AND expires_at<=?",
                (now, canonical({'type': 'LeaseExpired', 'message': 'notification delivery lease expired'}), now))
            rows = connection.execute(
                "SELECT * FROM sdk_notifications WHERE state='pending' AND next_attempt_at<=? "
                'ORDER BY rowid LIMIT ?', (now, limit)).fetchall()
            claims = []
            for row in rows:
                connection.execute(
                    "UPDATE sdk_notifications SET state='delivering',attempts=attempts+1,lease_id=?,"
                    'fence=fence+1,owner=?,expires_at=?,revision=revision+1 WHERE notification_id=?',
                    (uuid.uuid4().hex, owner, now + duration, row['notification_id']))
                claims.append(self._notification_record(connection.execute(
                    'SELECT * FROM sdk_notifications WHERE notification_id=?',
                    (row['notification_id'],)).fetchone()))
            return tuple(claims)

    def _settle_notification(self, notification_id, lease_id, fence, *, error=None, retry_delay=1):
        _identity(notification_id, 'notification_id')
        _identity(lease_id, 'lease_id')
        _integer(fence, 'fence')
        delay = _positive(retry_delay, 'retry_delay')
        with self._results_transaction() as (connection, now):
            row = connection.execute('SELECT * FROM sdk_notifications WHERE notification_id=?',
                                     (notification_id,)).fetchone()
            if row is None:
                raise KeyError(notification_id)
            same = row['lease_id'] == lease_id and row['fence'] == fence
            if same and row['state'] == 'delivered' and error is None:
                return self._notification_record(row)
            if not same or row['state'] != 'delivering' or row['expires_at'] <= now:
                raise StaleFenceError('notification lease is stale')
            if not math.isfinite(now + delay):
                raise ValueError('retry time must be finite')
            state = ('delivered' if error is None else
                     'dead' if row['attempts'] >= row['max_attempts'] else 'pending')
            connection.execute(
                'UPDATE sdk_notifications SET state=?,expires_at=NULL,next_attempt_at=?,last_error=?, '
                'revision=revision+1 WHERE notification_id=?',
                (state, now + delay, canonical(error) if error is not None else None, notification_id))
            return self._notification_record(connection.execute(
                'SELECT * FROM sdk_notifications WHERE notification_id=?', (notification_id,)).fetchone())

    def acknowledge_notification(self, notification_id, *, lease_id, fence):
        return self._settle_notification(notification_id, lease_id, fence)

    def fail_notification(self, notification_id, *, lease_id, fence, error, retry_delay=1):
        if type(error) is not dict:
            raise ValueError('error must be a JSON object')
        return self._settle_notification(notification_id, lease_id, fence,
                                         error=error, retry_delay=retry_delay)

    def retry_notification(self, notification_id, *, expected_revision):
        _identity(notification_id, 'notification_id')
        _integer(expected_revision, 'expected_revision')
        with self._results_transaction() as (connection, now):
            row = connection.execute('SELECT * FROM sdk_notifications WHERE notification_id=?',
                                     (notification_id,)).fetchone()
            if row is None:
                raise KeyError(notification_id)
            if row['revision'] != expected_revision:
                raise StaleFenceError('notification retry revision is stale')
            if row['state'] != 'dead':
                raise ValueError('only dead notifications can be retried')
            connection.execute(
                "UPDATE sdk_notifications SET state='pending',attempts=0,lease_id=NULL,owner=NULL,"
                'expires_at=NULL,next_attempt_at=?,last_error=NULL,revision=revision+1 WHERE notification_id=?',
                (now, notification_id))
            return self._notification_record(connection.execute(
                'SELECT * FROM sdk_notifications WHERE notification_id=?', (notification_id,)).fetchone())

    @staticmethod
    def _notification_delivery_pending(connection):
        return connection.execute(
            "SELECT 1 FROM sdk_notifications WHERE state IN ('pending','delivering') "
            "UNION ALL SELECT 1 FROM sdk_results WHERE state IN ('pending','delivering') "
            "LIMIT 1"
        ).fetchone() is not None

    def _notification_delivery_ready(self):
        """Advise the Host whether polling needs the shared delivery clock."""
        with self._readonly() as connection:
            return self._notification_delivery_pending(connection)

    def deliver_notifications(self, callback, *, owner, lease_seconds=30, retry_delay=1, limit=1):
        """Invoke a synchronous application enqueue callback outside transactions.

        Return normally only after the application durably accepts the wakeup.
        Keep callbacks short; lease expiry/crashes can redeliver the same ID.
        """
        if not callable(callback):
            raise TypeError('callback must be callable')
        _integer(limit, 'limit')
        _positive(retry_delay, 'retry_delay')
        _identity(owner, 'owner')
        _positive(lease_seconds, 'lease_seconds')
        if not self._notification_delivery_ready():
            return 0
        delivered = 0
        for _ in range(limit):
            claims = self.claim_notifications(owner=owner, lease_seconds=lease_seconds, limit=1)
            if not claims:
                break
            claim = claims[0]
            try:
                returned = callback(claim['payload'])
                # Avoid acknowledging an unawaited async function as success.
                import inspect
                if inspect.isawaitable(returned):
                    if inspect.iscoroutine(returned):
                        returned.close()
                    raise TypeError('notification callback must be synchronous')
            except Exception as exc:
                try:
                    self.fail_notification(claim['notification_id'], lease_id=claim['lease_id'],
                                           fence=claim['fence'], retry_delay=retry_delay,
                                           error={'type': type(exc).__name__, 'message': str(exc)})
                except StaleFenceError:
                    pass
            else:
                self._failpoint('after_notification_callback')
                try:
                    self.acknowledge_notification(claim['notification_id'],
                                                 lease_id=claim['lease_id'], fence=claim['fence'])
                    delivered += 1
                except StaleFenceError:
                    pass
        return delivered
