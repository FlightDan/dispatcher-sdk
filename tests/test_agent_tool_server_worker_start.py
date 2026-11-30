"""Request-worker start failures must retain uncertain worker ownership."""

import socket
import sys
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


_RETAINED = []


class ToolServerWorkerStartTests(unittest.TestCase):
    def _exercise(self, starts_worker, shutdown_fails=False):
        try:
            server = ToolServer([{'name': 'example'}], lambda *_: {'ok': True},
                                lambda: True, time.time() + 60)
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        entered, release, injected, handled = (threading.Event() for _ in range(4))
        fixture = {'server': server, 'socket': None, 'worker': None,
                   'original_start_called': False, 'injection_selected': False,
                   'accepted_socket': None, 'cleanup_errors': [], 'start_error': None}
        _RETAINED.append(fixture)

        def cleanup():
            errors = fixture['cleanup_errors']
            def attempt(action):
                try:
                    action()
                except BaseException as exc:
                    errors.append(exc)
            attempt(release.set)
            connection = fixture['socket']
            if connection is not None:
                attempt(connection.close)
            worker = fixture['worker']
            if worker is not None:
                if fixture['original_start_called']:
                    if worker.ident is None:
                        errors.append(RuntimeError('worker start outcome unconfirmed'))
                    else:
                        attempt(lambda: worker.join(5))
                        def confirm_worker_exit():
                            if worker.is_alive():
                                raise RuntimeError('worker still alive')
                        attempt(confirm_worker_exit)
                elif fixture['injection_selected']:
                    # This fixture intercepted the sole start before invoking it.
                    # Only that exact known-never-started object may be removed;
                    # this is not a product recovery or cleanup proof.
                    def dispose_fixture_worker():
                        with server._condition:
                            server._handler_threads.discard(worker)
                            server._condition.notify_all()
                    attempt(dispose_fixture_worker)
            if shutdown_fails and fixture['accepted_socket'] is not None:
                # Only the exact socket whose shutdown this fixture intercepted.
                attempt(lambda: server._server.shutdown_request(fixture['accepted_socket']))
            try:
                server.close()
                if not server.cleanup_complete:
                    errors.append(RuntimeError('server cleanup unconfirmed'))
            except BaseException as exc:
                errors.append(exc)
            if errors:
                raise next((exc for exc in errors if not isinstance(exc, Exception)), errors[0])
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)
        original_start = threading.Thread.start
        original_handle_error = server._server.handle_error

        def observe_handle_error(request, address):
            try:
                fixture['handled_error'] = sys.exc_info()[1]
                return original_handle_error(request, address)
            finally:
                handled.set()

        server._server.handle_error = observe_handle_error

        def injected_start(worker):
            target = getattr(worker, '_target', None)
            if getattr(target, '__self__', None) is not server._server:
                return original_start(worker)
            if fixture['injection_selected']:
                return original_start(worker)
            fixture['worker'] = worker
            fixture['injection_selected'] = True
            if starts_worker:
                def gated(*args, **kwargs):
                    entered.set()
                    if release.wait(60):
                        target(*args, **kwargs)
                worker._target = gated
                fixture['original_start_called'] = True
                original_start(worker)
                if not entered.wait(5):
                    injected.set()
                    raise RuntimeError('fixture worker failed to reach gate')
            injected.set()
            error = RuntimeError('injected handler start failure')
            fixture['start_error'] = error
            raise error

        shutdown_error = OSError('injected shutdown failure')
        original_shutdown = server._server.shutdown_request
        def injected_shutdown(request):
            if shutdown_fails:
                fixture['accepted_socket'] = request
                raise shutdown_error
            return original_shutdown(request)

        with patch.object(threading.Thread, 'start', new=injected_start), \
             patch.object(server._server, 'shutdown_request', side_effect=injected_shutdown):
            connection = socket.create_connection(('127.0.0.1', server._server.server_address[1]), timeout=3)
            fixture['socket'] = connection
            self.assertTrue(injected.wait(5), 'handler start not intercepted')
            self.assertTrue(handled.wait(5), 'handler start failure not handled')
            self.assertIs(fixture['handled_error'], fixture['start_error'])
            worker = fixture['worker']
            self.assertIsNotNone(worker)
            if starts_worker:
                self.assertTrue(entered.is_set())
                self.assertTrue(worker.is_alive())
            else:
                self.assertFalse(fixture['original_start_called'])
                self.assertIsNone(worker.ident)
            with server._condition:
                self.assertIn(worker, server._handler_threads)
                if shutdown_fails:
                    self.assertIsNotNone(fixture['accepted_socket'])
                    self.assertIn(fixture['accepted_socket'], server._sockets)
                    self.assertIs(fixture['start_error'].request_cleanup_error, shutdown_error)
            with self.assertRaises(ToolCleanupUnknownError):
                server.close()
            self.assertFalse(server.cleanup_complete)
            if starts_worker:
                self.assertTrue(worker.is_alive())
                release.set()
                worker.join(5)
                self.assertFalse(worker.is_alive())
                server.close()
                self.assertTrue(server.cleanup_complete)

    def test_post_start_failure_keeps_live_worker_owned(self):
        self._exercise(starts_worker=True)

    def test_pre_start_failure_stays_unknown(self):
        self._exercise(starts_worker=False)

    def test_shutdown_failure_retains_socket_and_original_start_error(self):
        self._exercise(starts_worker=False, shutdown_fails=True)


class ToolServerAcceptHandoffTests(unittest.TestCase):
    def _exercise_accept(self, lost_handoff):
        calls = []
        try:
            server = ToolServer([{'name': 'example'}], lambda *args: calls.append(args),
                                lambda: True, time.time() + 60)
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        event = threading.Event()
        fixture = {'server': server, 'client': None, 'accepted': None,
                   'cleanup_errors': [], 'unknown_retained': False}
        _RETAINED.append(fixture)

        def cleanup():
            errors = fixture['cleanup_errors']
            for name in ('client', 'accepted'):
                connection = fixture[name]
                if connection is not None:
                    try:
                        connection.close()
                    except BaseException as exc:
                        errors.append(exc)
            try:
                server.close()
            except ToolCleanupUnknownError as exc:
                if not lost_handoff:
                    errors.append(exc)
                else:
                    fixture['unknown_retained'] = True
            except BaseException as exc:
                errors.append(exc)
            if lost_handoff and not fixture['unknown_retained']:
                errors.append(AssertionError('unresolved accept unexpectedly cleared'))
            if errors:
                raise next((exc for exc in errors if not isinstance(exc, Exception)), errors[0])
            if not lost_handoff:
                _RETAINED.remove(fixture)
            # For the lost handoff, retain the actual server and private state:
            # manually clearing its pending ownership would fabricate recovery.

        self.addCleanup(cleanup)
        original_accept = socket.socket.accept
        original_shutdown = server._server.shutdown_request

        class SettimeoutFailureSocket:
            def __init__(self, raw):
                self.raw = raw
            def settimeout(self, value):
                raise OSError('injected accepted socket setup failure')
            def __getattr__(self, name):
                return getattr(self.raw, name)

        def accept(listener):
            result = original_accept(listener)
            if listener is not server._server.socket:
                return result
            accepted, address = result
            fixture['accepted'] = accepted
            if lost_handoff:
                event.set()
                raise OSError('injected uncertain accept handoff')
            return SettimeoutFailureSocket(accepted), address

        def shutdown(request):
            try:
                return original_shutdown(request)
            finally:
                if isinstance(request, SettimeoutFailureSocket):
                    event.set()

        with patch.object(socket.socket, 'accept', new=accept), \
             patch.object(server._server, 'shutdown_request', side_effect=shutdown):
            fixture['client'] = socket.create_connection(
                ('127.0.0.1', server._server.server_address[1]), timeout=3)
            self.assertTrue(event.wait(5), 'accept injection not observed')
            self.assertIsNotNone(fixture['accepted'])
            self.assertEqual(calls, [])
            if lost_handoff:
                with self.assertRaises(ToolCleanupUnknownError):
                    server.close()
                self.assertFalse(server.cleanup_complete)
            else:
                self.assertEqual(fixture['accepted'].fileno(), -1)
                server.close()
                self.assertTrue(server.cleanup_complete)

    def test_accepted_socket_setup_failure_closes_exact_socket(self):
        self._exercise_accept(lost_handoff=False)

    def test_lost_accept_handoff_remains_cleanup_unknown(self):
        self._exercise_accept(lost_handoff=True)


class ToolServerThreadExitTests(unittest.TestCase):
    def test_close_waits_for_exact_serve_thread_after_shutdown_event(self):
        try:
            server = ToolServer([{'name': 'example'}], lambda *_: None,
                                lambda: True, time.time() + 60)
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        entered, release = threading.Event(), threading.Event()
        fixture = {'server': server, 'server_thread': server._thread,
                   'client': None, 'cleanup_errors': []}
        _RETAINED.append(fixture)

        def cleanup():
            errors = fixture['cleanup_errors']
            try:
                release.set()
            except BaseException as exc:
                errors.append(exc)
            if fixture['client'] is not None:
                try:
                    fixture['client'].close()
                except BaseException as exc:
                    errors.append(exc)
            try:
                server.close()
            except ToolCleanupUnknownError as exc:
                fixture['initial_cleanup_unknown'] = exc
            except BaseException as exc:
                errors.append(exc)
            thread = fixture['server_thread']
            try:
                thread.join(5)
                if thread.is_alive():
                    raise RuntimeError('exact serve thread still alive')
            except BaseException as exc:
                errors.append(exc)
            try:
                server.close()
                if not server.cleanup_complete:
                    raise RuntimeError('server cleanup unconfirmed')
            except BaseException as exc:
                errors.append(exc)
            if errors:
                raise next((exc for exc in errors if not isinstance(exc, Exception)), errors[0])
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)
        original_hook = threading.excepthook
        def exception_hook(args):
            if args.thread is fixture['server_thread']:
                entered.set()
                release.wait(60)
            else:
                original_hook(args)

        def fail_before_accept():
            raise RuntimeError('injected serve loop failure before accept')

        # The hook blocks only our exact serve thread, after serve_forever's
        # finally has signalled shutdown but before the thread itself exits.
        with patch.object(threading, 'excepthook', new=exception_hook), \
             patch.object(server._server, '_handle_request_noblock', side_effect=fail_before_accept):
            fixture['client'] = socket.create_connection(
                ('127.0.0.1', server._server.server_address[1]), timeout=3)
            self.assertTrue(entered.wait(5), 'serve exception hook did not enter')
            self.assertTrue(fixture['server_thread'].is_alive())
            with self.assertRaises(ToolCleanupUnknownError):
                server.close()
            self.assertTrue(server._shutdown_complete)
            self.assertFalse(server._shutdown_worker.is_alive())
            self.assertTrue(fixture['server_thread'].is_alive())
            self.assertFalse(server.cleanup_complete)
            release.set()
            fixture['server_thread'].join(5)
            self.assertFalse(fixture['server_thread'].is_alive())
            server.close()
            self.assertTrue(server.cleanup_complete)
