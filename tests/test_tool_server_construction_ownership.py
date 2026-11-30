"""Exact ownership across tool-server construction and shutdown failures."""

import socket
import errno
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.application import _ToolServerStartup
from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


_RETAINED = []


def _confirm_serving(server, fixture):
    with socket.create_connection(('127.0.0.1', server._server.server_port), timeout=2) as connection:
        connection.settimeout(2)
        connection.sendall(b'GET /tools HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n')
        if b' 401 ' not in connection.recv(1024):
            raise RuntimeError('exact listener did not serve the fixture probe')
    fixture['serving_confirmed'].set()


def _require_loopback(case):
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
    except OSError as error:
        if error.errno in (errno.EACCES, errno.EPERM, errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL):
            case.skipTest('loopback unavailable: ' + str(error))
        raise


def _manual_listener_cleanup(fixture):
    """Dispose only a listener whose injected failure precluded shutdown."""
    server = fixture.get('server')
    if server is None and 'startup' in fixture:
        server = fixture['startup'].attached_server()
        fixture['server'] = server
    if server is None or not hasattr(server, '_shutdown_worker'):
        raise RuntimeError('partial construction ownership is unconfirmed')
    if server._shutdown_worker.ident is None:
        raise RuntimeError('shutdown worker start is unconfirmed')
    server._shutdown_worker.join(3)
    if server._shutdown_worker.is_alive():
        raise RuntimeError('exact shutdown worker did not exit')
    if not fixture['injected'].is_set():
        raise RuntimeError('failure was not observed before listener shutdown')
    if (getattr(server, fixture['error_field'], None) is not fixture['failure']
            or fixture['shutdown_called'].is_set() or server._shutdown_complete):
        raise RuntimeError('listener shutdown history is unconfirmed')
    if (not fixture['serving_confirmed'].is_set()
            or server._thread.ident is None or not server._thread.is_alive()
            or server._server.socket.fileno() < 0):
        raise RuntimeError('exact serving thread or listener is unconfirmed')
    if hasattr(server, '_timer'):
        if not fixture['timer_started'].is_set():
            raise RuntimeError('exact timer start is unconfirmed')
        if 'startup' in fixture and server._timer is not fixture.get('exact_timer'):
            raise RuntimeError('partial construction timer identity differs')
        server._timer.join(3)
        if server._timer.is_alive():
            raise RuntimeError('exact timer did not exit')
    errors = []

    def shutdown():
        try:
            fixture['original_shutdown']()
            server._server.server_close()
        except BaseException as error:
            errors.append(error)

    owner = threading.Thread(target=shutdown, daemon=True)
    fixture['listener_cleanup_owner'] = owner
    owner.start()
    owner.join(3)
    server._thread.join(3)
    if owner.is_alive() or server._thread.is_alive():
        raise RuntimeError('exact listener cleanup did not finish')
    if errors:
        raise errors[0]


class ToolServerConstructionOwnershipTests(unittest.TestCase):
    def retain_cleanup(self, fixture):
        _RETAINED.append(fixture)

        def cleanup():
            errors = []

            def run():
                try:
                    _manual_listener_cleanup(fixture)
                except BaseException as error:
                    errors.append(error)

            owner = threading.Thread(target=run, daemon=True)
            fixture['cleanup_owner'] = owner
            owner.start()
            owner.join(10)
            if owner.is_alive():
                raise RuntimeError('fixture cleanup remains unconfirmed')
            if errors:
                raise errors[0]
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)

    def test_attached_before_acquisition_and_early_error_retained(self):
        startup = _ToolServerStartup()
        failure = RuntimeError('injected before resource acquisition')

        def fail_token(_):
            server = startup.attached_server()
            self.assertIsInstance(server, ToolServer)
            self.assertTrue(server._constructing)
            self.assertFalse(startup.cleanup_complete)
            raise failure

        with patch('dispatcher_sdk.agents.tools.secrets.token_urlsafe', side_effect=fail_token):
            with self.assertRaises(RuntimeError) as raised:
                ToolServer([], lambda *_: None, lambda: True, time.time() + 30, _startup=startup)
        self.assertIs(raised.exception, failure)
        server = startup.attached_server()
        self.assertIs(server._construction_error, failure)
        self.assertFalse(startup.cleanup_complete)
        with self.assertRaises(ToolCleanupUnknownError) as cleanup:
            startup.close()
        self.assertIs(cleanup.exception.__cause__, failure)
        self.assertIs(cleanup.exception.construction_error, failure)

    def test_exact_listener_closed_once_before_serving_start(self):
        _require_loopback(self)
        startup = _ToolServerStartup()
        failure = RuntimeError('injected before serving thread construction')
        fixture = {'startup': startup, 'listener_closes': []}
        _RETAINED.append(fixture)

        def cleanup():
            server = startup.attached_server()
            if server is None:
                raise RuntimeError('constructor owner is unconfirmed')
            worker = server._partial_cleanup_worker
            if worker is None or not server._partial_start_confirmed:
                raise RuntimeError('partial cleanup worker start is unconfirmed')
            worker.join(5)
            if worker.is_alive() or not server.cleanup_complete:
                raise RuntimeError('partial listener cleanup is unconfirmed')
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)
        original_thread = threading.Thread

        def construct_thread(*args, **kwargs):
            server = startup.attached_server()
            target = kwargs.get('target')
            listener = getattr(server, '_server', None)
            if listener is not None and getattr(target, '__self__', None) is listener:
                self.assertEqual(getattr(target, '__name__', None), 'serve_forever')
                self.assertGreaterEqual(listener.socket.fileno(), 0)
                original_close = listener.server_close

                def record_close():
                    fixture['listener_closes'].append(threading.current_thread())
                    return original_close()

                listener.server_close = record_close
                raise failure
            return original_thread(*args, **kwargs)

        with patch('dispatcher_sdk.agents.tools.threading.Thread', side_effect=construct_thread):
            with self.assertRaises(RuntimeError) as raised:
                ToolServer([], lambda *_: None, lambda: True, time.time() + 30, _startup=startup)
        self.assertIs(raised.exception, failure)
        server = startup.attached_server()
        self.assertIs(server._construction_error, failure)
        self.assertFalse(server._serve_start_attempted)
        worker = server._partial_cleanup_worker
        self.assertIsNotNone(worker)
        worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(fixture['listener_closes'], [worker])
        self.assertEqual(server._server.socket.fileno(), -1)
        self.assertTrue(startup.cleanup_complete)
        startup.close()
        self.assertIs(server._construction_error, failure)

    def test_publication_interrupt_preserves_error_and_unknown_state(self):
        for construction in (RuntimeError('construction'), SystemExit('construction interrupt')):
            with self.subTest(construction=type(construction).__name__):
                startup = _ToolServerStartup()
                publication = KeyboardInterrupt('failure publication interrupt')
                prior_cause = ValueError('publication original cause')
                prior_context = LookupError('publication original context')
                publication.__cause__ = prior_cause
                publication.__context__ = prior_context
                fixture = {}

                class FailingCondition:
                    def __enter__(self):
                        raise publication

                    def __exit__(self, *args):
                        return False

                def fail_token(_):
                    server = startup.attached_server()
                    fixture['server'] = server
                    fixture['condition'] = server._condition
                    server._condition = FailingCondition()
                    raise construction

                try:
                    with patch('dispatcher_sdk.agents.tools.secrets.token_urlsafe', side_effect=fail_token):
                        try:
                            ToolServer([], lambda *_: None, lambda: True, time.time() + 30, _startup=startup)
                        except BaseException as caught:
                            if isinstance(construction, Exception):
                                self.assertIs(caught, publication)
                                evidence = caught.__cause__
                                self.assertIsInstance(evidence, ToolCleanupUnknownError)
                                self.assertIs(evidence.construction_error, construction)
                                self.assertIs(evidence.publication_error, publication)
                                self.assertIs(evidence.publication_cause, prior_cause)
                                self.assertIs(evidence.publication_context, prior_context)
                                self.assertIs(evidence.server, fixture['server'])
                            else:
                                self.assertIs(caught, construction)
                                self.assertIs(caught.construction_publication_error, publication)
                        else:
                            self.fail('constructor failure was not propagated')
                finally:
                    fixture['server']._condition = fixture['condition']
                server = fixture['server']
                self.assertFalse(server._failure_published)
                self.assertIs(server._construction_publication_error, publication)
                self.assertFalse(startup.cleanup_complete)
                with self.assertRaises(ToolCleanupUnknownError) as unknown:
                    startup.close()
                self.assertIs(unknown.exception.construction_error, construction)
                self.assertIs(unknown.exception.publication_error, publication)

    def test_partial_cleanup_start_then_interrupt_retains_exact_owners(self):
        _require_loopback(self)
        startup = _ToolServerStartup()
        construction = RuntimeError('injected before serving start')
        interrupt = KeyboardInterrupt('injected after cleanup worker start')
        prior_cause = ValueError('original interrupt cause')
        prior_context = LookupError('original interrupt context')
        interrupt.__cause__ = prior_cause
        interrupt.__context__ = prior_context
        fixture = {'startup': startup, 'started': threading.Event(), 'closes': []}
        _RETAINED.append(fixture)

        def cleanup():
            server = startup.attached_server()
            worker = fixture.get('worker')
            if server is None or worker is None or not fixture['started'].is_set():
                raise RuntimeError('fixture cannot prove exact worker start')
            worker.join(5)
            if (worker.is_alive() or fixture['closes'] != [worker]
                    or server._server.socket.fileno() != -1):
                raise RuntimeError('exact fixture listener cleanup is unconfirmed')
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)
        original_thread = threading.Thread

        def construct_thread(*args, **kwargs):
            server = startup.attached_server()
            listener = getattr(server, '_server', None)
            target = kwargs.get('target')
            if listener is not None and getattr(target, '__self__', None) is listener:
                original_close = listener.server_close

                def record_close():
                    fixture['closes'].append(threading.current_thread())
                    return original_close()

                listener.server_close = record_close
                raise construction
            worker = original_thread(*args, **kwargs)
            if getattr(target, '__name__', None) == 'cleanup':
                fixture['worker'] = worker
                original_start = worker.start

                def start_then_interrupt():
                    original_start()
                    fixture['started'].set()
                    raise interrupt

                worker.start = start_then_interrupt
            return worker

        with patch('dispatcher_sdk.agents.tools.threading.Thread', side_effect=construct_thread):
            try:
                ToolServer([], lambda *_: None, lambda: True, time.time() + 30, _startup=startup)
            except KeyboardInterrupt as caught:
                self.assertIs(caught, interrupt)
                evidence = caught.__cause__
                self.assertIsInstance(evidence, ToolCleanupUnknownError)
                self.assertIs(evidence.construction_error, construction)
                self.assertIs(evidence.cleanup_error, interrupt)
                self.assertIs(evidence.cleanup_cause, prior_cause)
                self.assertIs(evidence.cleanup_context, prior_context)
                self.assertIs(evidence.cleanup_worker, fixture['worker'])
            else:
                self.fail('partial cleanup start interrupt was not propagated')
        server = startup.attached_server()
        self.assertIs(server._construction_error, construction)
        self.assertIs(server._partial_cleanup_worker, fixture['worker'])
        self.assertFalse(server._partial_start_confirmed)
        self.assertIn(interrupt, server._partial_cleanup_errors)
        fixture['worker'].join(5)
        self.assertFalse(fixture['worker'].is_alive())
        self.assertFalse(startup.cleanup_complete)
        with self.assertRaises(ToolCleanupUnknownError) as unknown:
            startup.close()
        self.assertIs(unknown.exception.construction_error, construction)
        self.assertIn(interrupt, unknown.exception.partial_cleanup_errors)

    def test_timer_start_then_raise_retains_exact_partial_owner(self):
        _require_loopback(self)
        startup = _ToolServerStartup()
        failure = RuntimeError('injected after actual timer start')
        fixture = {'startup': startup, 'injected': threading.Event(),
                   'shutdown_called': threading.Event(), 'timer_started': threading.Event(),
                   'serving_confirmed': threading.Event(),
                   'failure': failure, 'error_field': '_construction_error'}
        self.retain_cleanup(fixture)
        real_timer = threading.Timer

        class StartedTimer(real_timer):
            def start(self):
                server = startup.attached_server()
                original_shutdown = server._server.shutdown
                fixture['original_shutdown'] = original_shutdown
                def observe_shutdown():
                    fixture['shutdown_called'].set()
                    return original_shutdown()
                server._server.shutdown = observe_shutdown
                _confirm_serving(server, fixture)
                super().start()
                fixture['exact_timer'] = self
                fixture['timer_started'].set()
                fixture['injected'].set()
                raise failure

        with patch('dispatcher_sdk.agents.tools.threading.Timer', StartedTimer):
            with self.assertRaises(RuntimeError) as raised:
                ToolServer([], lambda *_: None, lambda: True, time.time() + 30, _startup=startup)
        server = startup.attached_server()
        fixture['server'] = server
        self.assertIs(raised.exception, failure)
        self.assertIs(server._timer, fixture['exact_timer'])
        self.assertIs(server._construction_error, failure)
        self.assertFalse(server.cleanup_complete)
        with self.assertRaises(ToolCleanupUnknownError) as cleanup:
            startup.close()
        self.assertIs(cleanup.exception.__cause__, failure)
        self.assertFalse(startup.cleanup_complete)

    def test_shutdown_worker_interrupt_retains_body_and_original_chain(self):
        _require_loopback(self)
        server = ToolServer([], lambda *_: None, lambda: True, time.time() + 30)
        interrupt = KeyboardInterrupt('injected shutdown interrupt')
        original_cause = ValueError('original interrupt cause')
        original_context = LookupError('original interrupt context')
        interrupt.__cause__ = original_cause
        interrupt.__context__ = original_context
        body = ValueError('body failure')
        original_shutdown = server._server.shutdown
        fixture = {'server': server, 'injected': threading.Event(),
                   'shutdown_called': threading.Event(), 'timer_started': threading.Event(),
                   'serving_confirmed': threading.Event(),
                   'failure': interrupt, 'error_field': '_shutdown_error',
                   'original_shutdown': original_shutdown}
        fixture['timer_started'].set()  # Constructor returned after timer.start().
        self.retain_cleanup(fixture)
        _confirm_serving(server, fixture)

        def fail_shutdown():
            fixture['injected'].set()
            raise interrupt

        server._server.shutdown = fail_shutdown
        try:
            try:
                with server:
                    raise body
            except KeyboardInterrupt as caught:
                self.assertIs(caught, interrupt)
                self.assertIs(caught.tool_body_error, body)
                evidence = caught.__cause__
                self.assertIsInstance(evidence, ToolCleanupUnknownError)
                self.assertIs(evidence.shutdown_error, interrupt)
                self.assertIs(evidence.shutdown_cause, original_cause)
                self.assertIs(evidence.shutdown_context, original_context)
            else:
                self.fail('shutdown interrupt was not propagated')
            self.assertFalse(server.cleanup_complete)
        finally:
            server._server.shutdown = original_shutdown
