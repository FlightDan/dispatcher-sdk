"""Verifier-only identity capture. This does not observe provider responses.

The wrapper never records the native capability or alters context results. An
uncertain registration or authorization makes the snapshot unusable. It is not
wired into the blocked verifier until response observation and cleanup can be
proved together.
"""
import math
import re
import threading


FIELDS = ('invocation_id', 'execution_id', 'lease_id', 'attempt', 'fence',
          'effect_id', 'deadline', 'operation_id')


def _identity(operation):
    if not isinstance(operation, dict):
        return None
    result = {key: operation.get(key) for key in FIELDS}
    if not all(type(result[k]) is str and re.fullmatch(r'[0-9a-f]{32}', result[k]) for k in
               ('invocation_id', 'lease_id', 'operation_id')):
        return None
    if (result['execution_id'] != 'agent:' + result['invocation_id'] or
            result['effect_id'] != 'runtime:' + result['invocation_id']):
        return None
    if not all(type(result[k]) is int and result[k] > 0 for k in ('attempt', 'fence')):
        return None
    deadline = result['deadline']
    if type(deadline) not in (int, float):
        return None
    try:
        if not math.isfinite(deadline) or deadline <= 0:
            return None
    except OverflowError:
        return None
    return result


class NativeIdentityObserver:
    """Delegate the context and retain only bounded, non-capability identities."""

    def __init__(self, context, invocation_id):
        self._context = context
        self._invocation_id = invocation_id
        self._lock = threading.Lock()
        self._state = 'unprepared'
        self._identity = None

    def __getattr__(self, name):
        return getattr(self._context, name)

    def prepare_native(self):
        with self._lock:
            if self._state != 'unprepared':
                self._state = 'unknown'
            else:
                self._state = 'preparing'
        try:
            result = self._context.prepare_native()
        except BaseException:
            with self._lock:
                self._state = 'unknown'
            raise
        with self._lock:
            try:
                identity = _identity(result)
            except Exception:
                identity = None
            if self._state != 'preparing' or identity is None or identity['invocation_id'] != self._invocation_id:
                self._state = 'unknown'
            else:
                self._identity = identity
                self._state = 'prepared'
        return result

    def authorize_native(self, operation_id):
        with self._lock:
            valid = (self._state == 'prepared' and self._identity is not None
                     and type(operation_id) is str and operation_id == self._identity['operation_id'])
            self._state = 'authorizing' if valid else 'unknown'
        try:
            result = self._context.authorize_native(operation_id)
        except BaseException:
            with self._lock:
                self._state = 'unknown'
            raise
        with self._lock:
            self._state = 'authorized' if valid and self._state == 'authorizing' else 'unknown'
        return result

    def snapshot(self):
        with self._lock:
            return {'state': self._state,
                    'identity': dict(self._identity) if self._identity is not None else None}

    def try_snapshot(self):
        if not self._lock.acquire(blocking=False):
            return {'state': 'unknown', 'identity': None}
        try:
            return {'state': self._state,
                    'identity': dict(self._identity) if self._identity is not None else None}
        finally:
            self._lock.release()
