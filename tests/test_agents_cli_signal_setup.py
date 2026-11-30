"""Foreground setup owns its server even when signal handling fails."""
import signal
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.cli import _serve_with_signals, main
from dispatcher_sdk.agents.host import HostTeardownError


class Server:
    def __init__(self, *, close_error=None, serve_error=None):
        self.close_error = close_error
        self.serve_error = serve_error
        self.closed = 0
        self.served = 0

    def close(self):
        self.closed += 1
        if self.close_error:
            raise self.close_error

    def serve_forever(self):
        self.served += 1
        if self.serve_error:
            raise self.serve_error


class ForegroundSignalSetupTests(unittest.TestCase):
    def test_interruption_before_guard_entry_does_not_construct_server(self):
        with patch('dispatcher_sdk.agents.cli.ApplicationSpec.from_yaml', return_value=object()), \
             patch('dispatcher_sdk.agents.host.AgentServer') as constructor, \
             patch('dispatcher_sdk.agents.cli._serve_with_signals', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                main(['serve', 'config.yaml', '--state-dir', '/unused'])
        constructor.assert_not_called()

    def test_real_unstarted_server_is_closed_after_setup_failure(self):
        from dispatcher_sdk.agents import ApplicationSpec
        from dispatcher_sdk.agents.host import AgentServer

        with tempfile.TemporaryDirectory() as directory:
            server = AgentServer(ApplicationSpec({'worker': {}}), state_dir=directory)
            with patch('dispatcher_sdk.agents.cli.signal.signal', side_effect=ValueError('not main thread')):
                with self.assertRaisesRegex(ValueError, 'not main thread'):
                    _serve_with_signals(lambda: server)
            self.assertEqual(server.http.socket.fileno(), -1)
            self.assertTrue(server.app._closed)

    def test_partial_install_restores_prior_handler_and_closes(self):
        server = Server()
        old = object()
        setup_error = ValueError('signal setup')
        calls = []

        def install(sig, handler):
            calls.append((sig, handler))
            if sig == signal.SIGTERM and handler is not old:
                raise setup_error
            return old

        with patch('dispatcher_sdk.agents.cli.signal.getsignal', return_value=old), \
             patch('dispatcher_sdk.agents.cli.signal.signal', side_effect=install):
            with self.assertRaises(ValueError) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, setup_error)
        self.assertEqual(server.closed, 1)
        self.assertEqual(server.served, 0)
        self.assertIn((signal.SIGINT, old), calls)
        self.assertIn((signal.SIGTERM, old), calls)

    def test_setup_error_retains_close_and_restore_failures(self):
        setup_error = ValueError('signal setup')
        restore_error = RuntimeError('restore failed')
        close_error = OSError('close failed')
        server = Server(close_error=close_error)
        old = object()

        def install(sig, handler):
            if sig == signal.SIGTERM and handler is not old:
                raise setup_error
            if handler is old and sig == signal.SIGINT:
                raise restore_error
            return old

        with patch('dispatcher_sdk.agents.cli.signal.getsignal', return_value=old), \
             patch('dispatcher_sdk.agents.cli.signal.signal', side_effect=install):
            with self.assertRaises(ValueError) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, setup_error)
        evidence = caught.exception.__cause__
        self.assertIsInstance(evidence, HostTeardownError)
        self.assertEqual(evidence.cleanup_errors,
                         (('signal_restore', restore_error), ('server_close', close_error)))
        self.assertEqual(server.closed, 1)

    def test_installer_changes_handler_then_raises_and_handler_is_restored(self):
        server = Server()
        old = object()
        installed = {}
        error = KeyboardInterrupt('after installation')

        def install(sig, handler):
            installed[sig] = handler
            if sig == signal.SIGINT and handler is not old:
                raise error

        with patch('dispatcher_sdk.agents.cli.signal.getsignal', return_value=old), \
             patch('dispatcher_sdk.agents.cli.signal.signal', side_effect=install):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, error)
        self.assertIs(installed[signal.SIGINT], old)
        self.assertEqual(server.closed, 1)

    def test_interrupt_at_serve_handoff_retains_original_cause(self):
        cause = ValueError('earlier failure')
        interrupt = KeyboardInterrupt('before serve entry')
        interrupt.__cause__ = cause
        close_error = OSError('close failed')

        class InterruptedServer(Server):
            @property
            def serve_forever(self):
                raise interrupt

        server = InterruptedServer(close_error=close_error)
        with patch('dispatcher_sdk.agents.cli.signal.signal', return_value=object()):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, interrupt)
        self.assertIsInstance(interrupt.__cause__, HostTeardownError)
        self.assertIs(interrupt.__cause__.previous_cause, cause)
        self.assertEqual(interrupt.__cause__.cleanup_errors, (('server_close', close_error),))

    def test_serving_failure_closes_through_server_guard(self):
        error = RuntimeError('serve failed')
        server = Server(serve_error=error)
        old = object()
        with patch('dispatcher_sdk.agents.cli.signal.signal', return_value=old):
            with self.assertRaises(RuntimeError) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, error)
        self.assertEqual(server.served, 1)
        self.assertEqual(server.closed, 1)

    def test_interruption_before_serve_entry_closes_server(self):
        class InterruptedServer(Server):
            @property
            def serve_forever(self):
                raise KeyboardInterrupt('before serve entry')

        server = InterruptedServer()
        with patch('dispatcher_sdk.agents.cli.signal.signal', return_value=object()):
            with self.assertRaises(KeyboardInterrupt):
                _serve_with_signals(lambda: server)
        self.assertEqual(server.closed, 1)
        self.assertEqual(server.served, 0)

    def test_uncertain_http_cleanup_is_retained_without_masking_interrupt(self):
        interrupt = KeyboardInterrupt('serve interrupted')
        uncertain = RuntimeError('HTTP handler cleanup remains unconfirmed')
        server = Server(serve_error=interrupt, close_error=uncertain)
        with patch('dispatcher_sdk.agents.cli.signal.signal', return_value=object()):
            with self.assertRaises(KeyboardInterrupt) as caught:
                _serve_with_signals(lambda: server)
        self.assertIs(caught.exception, interrupt)
        self.assertIsInstance(caught.exception.__cause__, HostTeardownError)
        self.assertEqual(caught.exception.__cause__.cleanup_errors, (('server_close', uncertain),))
        self.assertEqual(server.closed, 1)
