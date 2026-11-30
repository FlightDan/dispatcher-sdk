import threading
import sys
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.proxy import MeteredProxy, _ProxyStartup, _FALLBACK_STARTUPS, _FALLBACK_STARTUPS_LOCK

_RETAINED = []


def _bounded_close(owner, fixture):
    record = {'owner': owner, 'errors': [], 'thread': None}
    fixture.append(record)
    def close():
        try:
            owner.close()
        except BaseException as error:
            record['errors'].append(error)
    worker = threading.Thread(target=close, daemon=True)
    record['thread'] = worker
    worker.start()
    worker.join(5)
    if worker.is_alive():
        raise TimeoutError('fixture proxy close remains active')
    if record['errors']:
        raise record['errors'][0]


class ProxyPartialConstructorTests(unittest.TestCase):
    def test_serve_start_then_raise_retains_exact_proxy(self):
        startup = _ProxyStartup()
        marker = RuntimeError('serve start raised')
        original = threading.Thread.start
        attempted = []
        def start(thread):
            if getattr(getattr(thread, '_target', None), '__qualname__', '').endswith('MeteredProxy.__init__.<locals>.serve'):
                attempted.append(thread)
                original(thread)
                raise marker
            return original(thread)
        fixture = [startup, attempted]
        _RETAINED.append(fixture)
        try:
            with patch.object(threading.Thread, 'start', new=start):
                with self.assertRaises(RuntimeError) as caught:
                    MeteredProxy('http://127.0.0.1', 'test', object(), time.time() + 10, _startup=startup)
            self.assertIs(caught.exception, marker)
            proxy = startup._proxy
            self.assertIs(proxy._thread, attempted[0])
            self.assertTrue(proxy._server_entered.wait(2))
            self.assertTrue(proxy._shutdown_entered.wait(2))
            _bounded_close(startup, fixture)
            self.assertTrue(startup.cleanup_complete)
        finally:
            # Only the retained owner can dispose the exact listener and threads.
            primary = sys.exc_info()[1]
            errors = []
            try:
                proxy = startup._proxy
                attempted_close = any(isinstance(item, dict) and item.get('owner') is startup for item in fixture)
                if proxy is not None and not startup.cleanup_complete and not attempted_close:
                    _bounded_close(startup, fixture)
                complete = startup.cleanup_complete
            except BaseException as error:
                errors.append(error)
                complete = False
            fixture.extend([primary, errors])
            if complete and not errors:
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from primary
            if primary is None and errors:
                raise errors[0]

    def test_direct_constructor_start_failure_is_retained(self):
        with _FALLBACK_STARTUPS_LOCK:
            before = set(_FALLBACK_STARTUPS)
        marker = RuntimeError('serve start raised')
        original = threading.Thread.start
        attempted = []
        def start(thread):
            if getattr(getattr(thread, '_target', None), '__qualname__', '').endswith('MeteredProxy.__init__.<locals>.serve'):
                attempted.append(thread)
                original(thread)
                raise marker
            return original(thread)
        fixture = [attempted]
        _RETAINED.append(fixture)
        try:
            with patch.object(threading.Thread, 'start', new=start):
                with self.assertRaises(RuntimeError) as caught:
                    MeteredProxy('http://127.0.0.1', 'test', object(), time.time() + 10)
            self.assertIs(caught.exception, marker)
            with _FALLBACK_STARTUPS_LOCK:
                owners = list(_FALLBACK_STARTUPS - before)
            self.assertEqual(len(owners), 1)
            owner = owners[0]
            fixture.append(owner)
            self.assertIs(owner._proxy._thread, attempted[0])
            self.assertTrue(owner._proxy._server_entered.wait(2))
            self.assertTrue(owner._proxy._shutdown_entered.wait(2))
            _bounded_close(owner, fixture)
            self.assertTrue(owner.cleanup_complete)
            with _FALLBACK_STARTUPS_LOCK:
                self.assertNotIn(owner, _FALLBACK_STARTUPS)
        finally:
            primary = sys.exc_info()[1]
            errors = []
            with _FALLBACK_STARTUPS_LOCK:
                owners = list(_FALLBACK_STARTUPS - before)
            for owner in owners:
                try:
                    attempted_close = any(isinstance(item, dict) and item.get('owner') is owner for item in fixture)
                    if not attempted_close:
                        _bounded_close(owner, fixture)
                    else:
                        raise RuntimeError('fixture previous proxy close remains unconfirmed')
                except BaseException as error:
                    errors.append(error)
            fixture.extend([primary, errors])
            if not errors and owners and all(owner.cleanup_complete for owner in owners):
                _RETAINED.remove(fixture)
            elif not errors and not owners and attempted and not attempted[0].is_alive():
                _RETAINED.remove(fixture)
            interrupt = next((e for e in errors if not isinstance(e, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from primary
            if primary is None and errors:
                raise errors[0]
