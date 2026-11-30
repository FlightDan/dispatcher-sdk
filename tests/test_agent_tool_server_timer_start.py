"""Real request-body timer startup failures retain exact timer ownership."""

import socket
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


_RETAINED = []


class ToolServerBodyTimerStartTests(unittest.TestCase):
    def _exercise(self, starts_timer, cancel_interrupt=False):
        calls = []
        try:
            server = ToolServer([{'name': 'example'}], lambda *args: calls.append(args),
                                lambda: True, time.time() + 60)
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        entered, release, injected = (threading.Event() for _ in range(3))
        fixture = {'server': server, 'client': None, 'timer': None, 'handler': None,
                   'selected': False, 'start_called': False, 'errors': []}
        _RETAINED.append(fixture)
        original_start = threading.Thread.start
        original_cancel = threading.Timer.cancel
        original_hook = threading.excepthook
        start_error = RuntimeError('injected request-body timer start failure')
        cleanup_interrupt = KeyboardInterrupt('injected timer cancellation interrupt')

        def cleanup():
            errors = fixture['errors']
            def attempt(action):
                try:
                    action()
                except BaseException as exc:
                    errors.append(exc)
            attempt(release.set)
            if fixture['client'] is not None:
                attempt(fixture['client'].close)
            timer = fixture['timer']
            if timer is not None:
                attempt(timer.cancel)
                if fixture['start_called']:
                    if timer.ident is None:
                        errors.append(RuntimeError('timer start outcome unconfirmed'))
                    else:
                        attempt(lambda: timer.join(5))
                        def confirm_timer_exit():
                            if timer.is_alive():
                                raise RuntimeError('exact timer is still alive')
                        attempt(confirm_timer_exit)
                elif fixture['selected']:
                    # The injected start never invoked the real start. Only the
                    # exact fixture-owned timer can be removed this way; this
                    # test-only disposal does not establish product recovery.
                    def dispose_never_started():
                        with server._condition:
                            server._body_timers.discard(timer)
                            server._body_timer_entered.discard(timer)
                            server._condition.notify_all()
                    attempt(dispose_never_started)
            handler = fixture['handler']
            if handler is not None:
                attempt(lambda: handler.join(5))
                def confirm_handler_exit():
                    if handler.is_alive():
                        raise RuntimeError('exact request handler is still alive')
                attempt(confirm_handler_exit)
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

        def start(timer):
            current = threading.current_thread()
            with server._condition:
                is_handler = current in server._handler_threads
            if not is_handler or fixture['selected']:
                return original_start(timer)
            fixture['selected'] = True
            fixture['timer'], fixture['handler'] = timer, current
            if starts_timer:
                actual_run = timer.run
                def gated_run():
                    entered.set()
                    if release.wait(60):
                        actual_run()
                timer.run = gated_run
                fixture['start_called'] = True
                original_start(timer)
                if not entered.wait(5):
                    injected.set()
                    raise RuntimeError('timer fixture did not enter gate')
            injected.set()
            raise start_error

        def cancel(timer):
            if (cancel_interrupt and timer is fixture['timer']
                    and threading.current_thread() is fixture['handler']):
                raise cleanup_interrupt
            return original_cancel(timer)

        def hook(args):
            if args.thread is fixture['handler']:
                fixture['handler_exception'] = args.exc_value
            else:
                original_hook(args)

        with patch.object(threading.Timer, 'start', new=start), \
             patch.object(threading.Timer, 'cancel', new=cancel), \
             patch.object(threading, 'excepthook', new=hook):
            client = socket.create_connection(('127.0.0.1', server._server.server_address[1]), timeout=3)
            fixture['client'] = client
            request = ('POST /call HTTP/1.1\r\nHost: localhost\r\n'
                       'Authorization: Bearer ' + server.token + '\r\n'
                       'Content-Length: 2\r\nConnection: close\r\n\r\n{}').encode('ascii')
            client.sendall(request)
            self.assertTrue(injected.wait(5), 'request-body timer not intercepted')
            timer, handler = fixture['timer'], fixture['handler']
            self.assertIsNotNone(timer)
            if starts_timer:
                self.assertTrue(handler.is_alive())
            else:
                handler.join(5)
                self.assertFalse(handler.is_alive())
                if cancel_interrupt:
                    self.assertIs(fixture.get('handler_exception'), cleanup_interrupt)
                    self.assertIs(cleanup_interrupt.timer_start_error, start_error)
                    self.assertIs(cleanup_interrupt.__context__, start_error)
            with server._condition:
                self.assertIn(timer, server._body_timers)
            if starts_timer:
                self.assertTrue(entered.is_set())
                self.assertTrue(timer.is_alive())
            else:
                self.assertFalse(fixture['start_called'])
                self.assertIsNone(timer.ident)
            with self.assertRaises(ToolCleanupUnknownError):
                server.close()
            self.assertFalse(server.cleanup_complete)
            self.assertEqual(calls, [])
            if starts_timer:
                self.assertTrue(timer.is_alive())
                self.assertTrue(handler.is_alive())
                release.set()
                timer.join(5)
                self.assertFalse(timer.is_alive())
                handler.join(5)
                self.assertFalse(handler.is_alive())
                server.close()
                self.assertTrue(server.cleanup_complete)

    def test_timer_start_raises_after_launch(self):
        self._exercise(starts_timer=True)

    def test_timer_start_raises_before_launch(self):
        self._exercise(starts_timer=False)

    def test_timer_start_error_and_cancel_interrupt(self):
        self._exercise(starts_timer=False, cancel_interrupt=True)
