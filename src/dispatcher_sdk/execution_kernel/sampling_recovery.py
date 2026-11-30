"""Host-attested disposition of an orphaned shared-clock sampling guard."""
from __future__ import annotations

import json
import math

from ._sqlite_base import encode_json
from .errors import CASConflictError, StorageIsolationError


class SamplingRecoveryMixin:
    def recover_orphan_budget_sample(self, credential, *, disposition):
        """Retire one exact guard using a host-certified upper clock bound.

        The host must establish sampler cleanup and clock continuity externally;
        a terminal execution or the current clock alone proves neither. The
        verifier binds the entire disposition and grants kernel:recover_sample.
        The immutable event is recovery evidence, not a sampling ACK.
        """
        if credential is None:
            raise StorageIsolationError('host did not authorize sampling recovery')
        fields = {'run_id', 'kernel_store_id', 'token', 'execution_id', 'attempt',
                  'fence', 'terminal_state', 'sampled_wall_upper_bound',
                  'cleanup_evidence', 'clock_evidence'}
        try:
            d = json.loads(encode_json(disposition))
            if (type(d) is not dict or set(d) != fields
                or any(type(d[k]) is not str or not d[k].strip() or len(d[k].encode()) > 4096
                       for k in fields - {'attempt', 'fence', 'sampled_wall_upper_bound'})
                or any(type(d[k]) is not int or d[k] < 1 for k in ('attempt', 'fence'))
                or d['terminal_state'] not in {'succeeded', 'failed', 'timed_out', 'cancelled', 'dead'}
                or type(d['sampled_wall_upper_bound']) not in (int, float)
                or not math.isfinite(d['sampled_wall_upper_bound']) or d['sampled_wall_upper_bound'] < 0
                or len(encode_json(d).encode()) > 32768):
                raise ValueError
        except Exception:
            raise ValueError('invalid orphan sampling disposition') from None
        with self._transaction(_observe_clock=False) as (db, timestamp):
            def authorize(now):
                try:
                    proof = self._authority_verifier(credential)
                    expiry = self._number(proof['expires_at'], 'authority expiry', minimum=0.0)
                    if (type(proof['principal']) is not str or not proof['principal'].strip()
                        or expiry <= now or encode_json(proof['sampling_recovery']) != encode_json(d)
                        or not any(tuple(p) == (d['run_id'], 'kernel:recover_sample') for p in proof['permissions'])):
                        raise ValueError
                    return proof['principal'], expiry
                except Exception:
                    raise StorageIsolationError('host did not authorize sampling recovery') from None
            now = max(self._advance_clock(db), d['sampled_wall_upper_bound'])
            proof = authorize(now)
            def precommit_authority():
                # The verifier itself may block. Observe and retain the clock
                # after it returns, then reject authority that expired while
                # verification was in progress.
                current = authorize(now)
                observed = self._advance_clock(db)
                if current != proof or current[1] <= max(now, observed):
                    raise StorageIsolationError('sampling recovery authority changed or expired')
            self._precommit_authority_checks.append(precommit_authority)
            identity = db.execute('SELECT store_id FROM kernel_store_identity WHERE singleton=1').fetchone()
            row = db.execute('SELECT state,attempt,fence,revision,command_json FROM kernel_executions WHERE execution_id=?', (d['execution_id'],)).fetchone()
            membership = db.execute('SELECT run_id FROM kernel_managed_executions WHERE execution_id=?', (d['execution_id'],)).fetchone()
            if (identity is None or identity[0] != d['kernel_store_id'] or row is None
                or tuple(row[:3]) != (d['terminal_state'], d['attempt'], d['fence'])
                or (membership is not None and membership[0] != d['run_id'])
                or (membership is None and json.loads(row['command_json']).get('correlation_id') != d['run_id'])):
                raise CASConflictError('sampling recovery identity differs')
            prior = db.execute("SELECT data_json FROM kernel_events WHERE execution_id=? AND event_type='budget_sample_recovered' AND json_extract(data_json, '$.token')=? LIMIT 2", (d['execution_id'], d['token'])).fetchall()
            matches = [json.loads(r[0]) for r in prior]
            marker = db.execute('SELECT execution_id,reason FROM kernel_budget_samples WHERE token=?', (d['token'],)).fetchone()
            if marker is None:
                if len(matches) != 1 or matches[0] != d:
                    raise CASConflictError('sampling recovery has no exact receipt')
                return d
            if (matches or tuple(marker) != (d['execution_id'], 'sampling')
                or db.execute('SELECT 1 FROM kernel_budget_sample_receipts WHERE token=?', (d['token'],)).fetchone()
                or d['token'] in self._budget_sample_owners):
                raise CASConflictError('sampling recovery guard is not orphaned')
            now = max(now, self._advance_clock(db))
            if authorize(now) != proof:
                raise StorageIsolationError('sampling recovery authority changed')
            db.execute('UPDATE kernel_clock SET watermark=MAX(watermark,?) WHERE singleton=1', (now,))
            revision = row['revision'] + 1
            self._cas(db.execute('UPDATE kernel_executions SET revision=? WHERE execution_id=? AND revision=?',
                                 (revision, d['execution_id'], row['revision'])), 'sampling recovery revision')
            self._event(db, execution_id=d['execution_id'], revision=revision,
                        event_type='budget_sample_recovered', from_state=d['terminal_state'],
                        to_state=d['terminal_state'], data=d, timestamp=now)
            self._cas(db.execute('DELETE FROM kernel_budget_samples WHERE token=? AND execution_id=? AND reason=?',
                                 (d['token'], d['execution_id'], 'sampling')), 'sampling recovery guard')
            return d
