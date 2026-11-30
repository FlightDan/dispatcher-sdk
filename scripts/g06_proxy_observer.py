"""Verifier-only proxy response hook; never persists raw response content.

Each instance belongs to exactly one invocation context and one SDK proxy. It
must be reconciled with the independently verified native cleanup receipt only
after proxy cleanup. Bounded partial events and tool arguments exist in memory
while parsing. This is an experimental helper, not acceptance evidence.
"""
import threading
import importlib.util
from pathlib import Path


def _load_sibling(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_identity_helper = _load_sibling('g06_native_identity_observer')
FIELDS = _identity_helper.FIELDS
ChatSSEObservation = _load_sibling('g06_stream_observer').ChatSSEObservation


class ProxyObservation:
    MAX_RESPONSES = 128

    def __init__(self, identity_observer):
        self.identity_observer = identity_observer
        self._lock = threading.Lock()
        self._recording_lost = threading.Event()
        self._proxy = None
        self._failed = False
        self._active = 0
        self._responses = []

    def bind(self, proxy):
        with self._lock:
            if self._proxy is not None:
                self._failed = True
            else:
                self._proxy = proxy

    def _failure(self):
        with self._lock:
            self._failed = True

    def acquire(self, proxy, original, connection):
        if not self._lock.acquire(blocking=False):
            self._recording_lost.set()
            return original(connection)
        try:
            identity = self.identity_observer.try_snapshot()
            capture = len(self._responses) + self._active < self.MAX_RESPONSES
            if (identity['state'] != 'authorized' or not capture or self._proxy is not proxy):
                self._failed = True
            self._active += 1
        finally:
            self._lock.release()
        try:
            response = original(connection)
        except BaseException:
            self._recording_lost.set()
            raise
        if not capture:
            self._recording_lost.set()
            return response
        try:
            parser = ChatSSEObservation(response.status, response.getheader('Content-Type'))
            read = response.read1
            record = {'identity': identity['identity'], 'parser': parser, 'active': 0}
            def observed_read(*args, **kwargs):
                if not self._lock.acquire(blocking=False):
                    self._recording_lost.set()
                    return read(*args, **kwargs)
                try:
                    record['active'] += 1
                finally:
                    self._lock.release()
                try:
                    chunk = read(*args, **kwargs)
                except BaseException:
                    if self._lock.acquire(blocking=False):
                        try:
                            parser._fail()
                            record['active'] -= 1
                            self._failed = True
                        finally:
                            self._lock.release()
                    else:
                        self._recording_lost.set()
                    raise
                if not self._lock.acquire(blocking=False):
                    self._recording_lost.set()
                    return chunk
                try:
                    try:
                        if chunk:
                            parser.feed(chunk)
                        else:
                            parser.eof()
                        record['active'] -= 1
                    except Exception:
                        parser._fail()
                        record['active'] -= 1
                        self._failed = True
                finally:
                    self._lock.release()
                return chunk
            response.read1 = observed_read
            if self._lock.acquire(blocking=False):
                try:
                    self._responses.append(record)
                finally:
                    self._lock.release()
            else:
                self._recording_lost.set()
        except Exception:
            self._recording_lost.set()
        finally:
            if self._lock.acquire(blocking=False):
                try:
                    self._active -= 1
                finally:
                    self._lock.release()
            else:
                self._recording_lost.set()
        return response

    def snapshot(self, receipt):
        """Compare receipt after shutdown; caller must authenticate it independently."""
        with self._lock:
            identity = self.identity_observer.snapshot()
            expected = identity.get('identity')
            receipt_ok = (type(receipt) is dict and expected is not None
                          and all(type(receipt.get(k)) is type(expected[k]) and receipt[k] == expected[k]
                                  for k in FIELDS) and receipt.get('tree_cleanup') == 'confirmed')
            try:
                cleanup = self._proxy is not None and self._proxy.cleanup_complete is True
            except Exception:
                cleanup = False
            complete = (not self._failed and not self._recording_lost.is_set() and self._active == 0 and cleanup and receipt_ok
                        and identity['state'] == 'authorized' and bool(self._responses)
                        and all(r['identity'] == expected and r['active'] == 0
                                for r in self._responses)
                        and any(r['parser'].snapshot()['complete_model_response']
                                for r in self._responses))
            return {'available': True, 'operation_has_model_response': bool(complete),
                    'response_count': len(self._responses), 'proxy_cleanup_confirmed': bool(cleanup),
                    'response_requirement': 'at_least_one_complete_response_per_exact_operation',
                    'diagnostic': {
                        'recording_failed': bool(self._failed),
                        'recording_lost': self._recording_lost.is_set(),
                        'active_acquisitions': self._active,
                        'receipt_matches': bool(receipt_ok),
                        'identity_authorized': identity['state'] == 'authorized',
                        'responses': [
                            {'identity_matches': r['identity'] == expected,
                             'active_reads': r['active'],
                             'complete_model_response': r['parser'].snapshot()['complete_model_response'],
                             'stream': r['parser'].snapshot()['diagnostic']}
                            for r in self._responses],
                    }}


def instrumented_proxy(base_class):
    """Build a proxy subclass; the caller owns installation and restoration."""
    class ObservedProxy(base_class):
        def __init__(self, base_url, api_key, context, deadline, *args, **kwargs):
            self._g06_observation = context._g06_proxy_observation
            if context is not self._g06_observation.identity_observer:
                self._g06_observation._failure()
            self._g06_observation.bind(self)
            super().__init__(base_url, api_key, context, deadline, *args, **kwargs)

        def _get_owned_response(self, connection):
            return self._g06_observation.acquire(self, super()._get_owned_response, connection)
    return ObservedProxy


class InvocationObservations:
    """Own per-invocation hooks and reconcile only verified native evidence."""
    MAX_INVOCATIONS = 32

    def __init__(self):
        self._lock = threading.Lock()
        self._items = {}
        self._failed = False
        self._active = 0

    def enter(self, invocation_id, context):
        # The SDK request identity is validated again against the native record.
        identity = _identity_helper.NativeIdentityObserver(context, invocation_id)
        observation = ProxyObservation(identity)
        identity._g06_proxy_observation = observation
        with self._lock:
            self._active += 1
            if (type(invocation_id) is not str or invocation_id in self._items
                    or len(self._items) >= self.MAX_INVOCATIONS):
                self._failed = True
            else:
                self._items[invocation_id] = observation
        return identity

    def leave(self):
        with self._lock:
            self._active -= 1

    def snapshot(self, native):
        """Reconcile with native_evidence's already authenticated cleanup facts."""
        with self._lock:
            items = dict(self._items)
            valid = not self._failed and self._active == 0 and bool(items)
        results = []
        operations = native.get('operations') if type(native) is dict and native.get('all_valid') is True else None
        if type(operations) is not list:
            return {'available': True, 'all_entered_operations_have_model_response': False, 'operations': []}
        entered = [item for item in operations if type(item) is dict and item.get('entered') is True]
        if len(entered) != len(items) or {x.get('invocation_id') for x in entered} != set(items):
            valid = False
        for entry in entered:
            invocation_id = entry.get('invocation_id')
            observation = items.get(invocation_id)
            details = entry.get('operations')
            if (observation is None or entry.get('valid') is not True or entry.get('count') != 1
                    or type(details) is not list or len(details) != 1 or type(details[0]) is not dict):
                valid = False
                continue
            operation, receipt = details[0].get('operation'), details[0].get('receipt')
            if (type(operation) is not dict or type(receipt) is not dict
                    or any(type(operation.get(k)) is not type(receipt.get(k))
                           or operation.get(k) != receipt.get(k) for k in FIELDS)):
                valid = False
                continue
            result = observation.snapshot(receipt)
            results.append({'invocation_id': invocation_id, **result})
            if not result['operation_has_model_response']:
                valid = False
        return {'available': True, 'all_entered_operations_have_model_response': bool(valid and len(results) == len(items)),
                'operations': results}
