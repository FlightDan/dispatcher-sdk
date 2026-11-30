"""Foreground host teardown preserves ownership and failure evidence."""
import tempfile
import threading
import time
import unittest
import socket
from contextlib import ExitStack
from socketserver import BaseRequestHandler
import socketserver
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents import host
from dispatcher_sdk.agents.host import AgentServer, HostError, HostTeardownError


# Keep fixture-owned sockets reachable if thread ownership is unconfirmed.
_RETAINED_FIXTURE_OWNERS = []


class HttpStub:
    server_address = ('127.0.0.1', 12345)

    def __init__(self, error=None):
        self.error = error
        self.closed = False

    def server_close(self):
        if self.error is not None:
            raise self.error
        self.closed = True

    def close_unstarted(self):
        self.server_close()


class HostTeardownTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.safe_to_close = True
        self.addCleanup(self.cleanup_temp)
        self.state = Path(self.temp.name)
        spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'synthetic/model'}})
        self.spec = spec
        self.app = AgentApp(spec, state_dir=self.state, adapter=object())
        self.addCleanup(self.close_app)
        self.server = AgentServer.__new__(AgentServer)
        self.server.state_dir = self.state
        self.server.app = self.app
        self.server.http = HttpStub()
        self.server.token = 't' * 32
        self.server.stopping = threading.Event()
        self.server._serve_lock = threading.Lock()
        self.server._http_cleanup_uncertain = False
        self.server._http_closed = False
        self.server._foreground_released = False
        self.server._serving_started = False
        self.server.stopping.set()
        self.server._stop_timeout = 10
        self.app._retain_foreground(self.server)

    def close_app(self):
        if self.safe_to_close and not self.app._closed:
            if self.app._foreground_owner is self.server:
                # These fixtures independently establish that no handler is live.
                self.app._release_foreground(self.server)
            self.app.close(timeout=10)

    def cleanup_temp(self):
        if self.safe_to_close:
            self.temp.cleanup()
        else:
            # Do not delete state while an unconfirmed handler may use it.
            self.temp._finalizer.detach()

    def serve(self):
        with patch.object(self.app, 'start'), patch.object(self.app, '_pump'):
            self.server.serve_forever()

    def test_normal_withdraws_descriptor_then_closes_app(self):
        original = self.app.close
        def close(*args, **kwargs):
            self.assertFalse((self.state / 'agent-host.json').exists())
            self.assertIsNotNone(self.app._host_lock)
            return original(*args, **kwargs)
        with patch.object(self.app, 'close', side_effect=close):
            self.serve()
        self.assertTrue(self.app._closed)
        self.assertIsNone(self.app._host_lock)

    def test_failed_server_close_withdraws_descriptor_and_retains_app_lock(self):
        error = OSError('socket close failed')
        self.server.http = HttpStub(error)
        with patch.object(self.app, 'close', wraps=self.app.close) as close:
            with self.assertRaises(OSError) as caught:
                self.serve()
            self.assertIs(caught.exception, error)
            close.assert_not_called()
        self.assertFalse((self.state / 'agent-host.json').exists())
        self.assertFalse(self.app._closed)
        self.assertIsNotNone(self.app._host_lock)
        with self.assertRaisesRegex(RuntimeError, 'another agent host owns'):
            AgentApp(self.spec, state_dir=self.state, adapter=object())

    def test_failed_withdrawal_still_attempts_app_close(self):
        original = Path.unlink
        error = OSError('descriptor removal failed')
        def unlink(path, *args, **kwargs):
            if path.name == 'agent-host.json':
                self.assertIsNotNone(self.app._host_lock)
                raise error
            return original(path, *args, **kwargs)
        with patch.object(Path, 'unlink', unlink):
            with self.assertRaises(OSError) as caught:
                self.serve()
        self.assertIs(caught.exception, error)
        self.assertTrue(self.app._closed)
        self.assertIsNone(self.app._host_lock)

    def test_serving_and_multiple_cleanup_errors_are_retained(self):
        serving = ValueError('serving failed')
        withdrawal = OSError('withdrawal failed')
        close_error = TimeoutError('cleanup incomplete')
        original = Path.unlink
        def unlink(path, *args, **kwargs):
            if path.name == 'agent-host.json':
                raise withdrawal
            return original(path, *args, **kwargs)
        with patch.object(Path, 'unlink', unlink), \
             patch.object(self.app, '_pump', side_effect=serving), \
             patch.object(self.app, 'start'), \
             patch.object(self.app, 'close', side_effect=close_error):
            with self.assertRaises(HostTeardownError) as caught:
                self.server.serve_forever()
        self.assertIs(caught.exception.serving_error, serving)
        self.assertEqual(caught.exception.cleanup_errors,
                         (('descriptor_withdrawal', withdrawal), ('app_close', close_error)))
        self.assertIs(caught.exception.__cause__, serving)
        self.assertFalse(self.app._closed)
        self.assertIsNotNone(self.app._host_lock)

    def test_caller_handled_exception_is_not_serving_error(self):
        cleanup = OSError('socket close failed')
        self.server.http = HttpStub(cleanup)
        try:
            raise ValueError('already handled by caller')
        except ValueError:
            with self.assertRaises(OSError) as caught:
                self.serve()
        self.assertIs(caught.exception, cleanup)

    def test_interrupt_is_not_wrapped_and_retains_serving_error(self):
        serving = ValueError('serving failed')
        interrupt = KeyboardInterrupt()
        with patch.object(self.app, '_pump', side_effect=serving), \
             patch.object(self.app, 'start'), \
             patch.object(self.app, 'close', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.server.serve_forever()
        self.assertIs(caught.exception, interrupt)
        self.assertIs(interrupt.host_serving_error, serving)
        self.assertEqual(interrupt.host_cleanup_errors, (('app_close', interrupt),))
        self.assertIsNotNone(self.app._host_lock)

    def test_server_and_descriptor_failures_retain_lock(self):
        socket_error = OSError('socket failure')
        withdrawal = OSError('withdrawal failure')
        self.server.http = HttpStub(socket_error)
        original = Path.unlink
        def unlink(path, *args, **kwargs):
            if path.name == 'agent-host.json':
                raise withdrawal
            return original(path, *args, **kwargs)
        with patch.object(Path, 'unlink', unlink), \
             patch.object(self.app, 'close', wraps=self.app.close) as close:
            with self.assertRaises(HostTeardownError) as caught:
                self.serve()
            close.assert_not_called()
        self.assertEqual(caught.exception.cleanup_errors,
                         (('server_close', socket_error), ('descriptor_withdrawal', withdrawal)))
        self.assertIsNotNone(self.app._host_lock)

    def test_publication_commit_then_error_withdraws_own_descriptor(self):
        error = OSError('publication response lost')
        original = host._write_descriptor
        def write_then_fail(path, value):
            original(path, value)
            raise error
        with patch.object(host, '_write_descriptor', side_effect=write_then_fail):
            with self.assertRaises(OSError) as caught:
                self.serve()
        self.assertIs(caught.exception, error)
        self.assertFalse((self.state / 'agent-host.json').exists())
        self.assertTrue(self.app._closed)

    def test_publication_failure_does_not_remove_other_descriptor(self):
        error = OSError('publication failed')
        other = {'port': 23456, 'token': 'x' * 32}
        host._write_descriptor(self.state, other)
        with patch.object(host, '_write_descriptor', side_effect=error):
            with self.assertRaises(OSError) as caught:
                self.serve()
        self.assertIs(caught.exception, error)
        self.assertEqual(host._read_descriptor(self.state), other)

    def test_refusing_interrupt_metadata_keeps_original_and_error_chain(self):
        class FixedInterrupt(KeyboardInterrupt):
            def __setattr__(self, name, value):
                raise RuntimeError('metadata rejected')
        interrupt = FixedInterrupt()
        root_cause = OSError('original root cause')
        previous_cause = RuntimeError('original interrupt cause')
        previous_cause.__cause__ = root_cause
        BaseException.__cause__.__set__(interrupt, previous_cause)
        close_error = TimeoutError('cleanup incomplete')
        with patch.object(self.app, '_pump', side_effect=interrupt), \
             patch.object(self.app, 'start'), \
             patch.object(self.app, 'close', side_effect=close_error):
            with self.assertRaises(FixedInterrupt) as caught:
                self.server.serve_forever()
        self.assertIs(caught.exception, interrupt)
        evidence = interrupt.__cause__
        self.assertIsInstance(evidence, HostTeardownError)
        self.assertIs(evidence.serving_error, interrupt)
        self.assertEqual(evidence.cleanup_errors, (('app_close', close_error),))
        self.assertIs(evidence.previous_cause, previous_cause)
        self.assertIs(evidence.previous_cause.__cause__, root_cause)
        self.assertIsNone(evidence.__context__)
        self.assertIsNotNone(self.app._host_lock)

    def test_handler_construction_failure_preserves_capacity_and_later_admission(self):
        handled = threading.Event()

        class Handler(BaseRequestHandler):
            def handle(self):
                handled.set()

        with ExitStack() as resources:
            try:
                http = host._BoundedHTTPServer(('127.0.0.1', 0), Handler)
                def close_when_handlers_exit():
                    if http._shutdown_uncertain:
                        raise AssertionError('handler cleanup is unconfirmed')
                    for worker in list(vars(http).get('_threads', ())):
                        worker.join(timeout=5)
                        if worker.is_alive():
                            raise AssertionError('handler did not exit within fixture deadline')
                    http.server_close()
                resources.callback(close_when_handlers_exit)
                client, request = socket.socketpair()
                resources.callback(client.close)
                resources.callback(request.close)
                later_client, later_request = socket.socketpair()
                resources.callback(later_client.close)
                resources.callback(later_request.close)
            except OSError as exc:
                self.skipTest('local sockets unavailable: ' + str(exc))
            error = RuntimeError('thread construction failed')
            with patch.object(host.threading, 'Thread', side_effect=error):
                with self.assertRaises(RuntimeError) as caught:
                    http.process_request(request, ('local', 0))
            self.assertIs(caught.exception, error)
            self.assertFalse(http._shutdown_uncertain)
            acquired = [http.slots.acquire(blocking=False) for _ in range(16)]
            try:
                self.assertEqual(acquired, [True] * 16)
                self.assertFalse(http.slots.acquire(blocking=False))
            finally:
                for result in acquired:
                    if result:
                        http.slots.release()
            http.process_request(later_request, ('local', 0))
            self.assertTrue(handled.wait(5))

    def test_interrupted_real_handler_join_stays_uncertain_on_second_serve(self):
        entered, release = threading.Event(), threading.Event()
        class Handler(BaseRequestHandler):
            def handle(self):
                entered.set()
                release.wait(10)
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), Handler)
        except OSError as exc:
            self.skipTest('local sockets unavailable: ' + str(exc))
        try:
            client, request = socket.socketpair()
        except OSError as exc:
            http.server_close()
            self.skipTest('local sockets unavailable: ' + str(exc))
        self.server.http = http
        handler = None
        transferred = False
        try:
            http.process_request(request, ('local', 0))
            transferred = True
            handler = http._threads[0]
            self.assertTrue(entered.wait(5))
            with patch.object(handler, 'join', side_effect=KeyboardInterrupt):
                with patch.object(self.app, 'start', return_value=self.app):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        with self.app:
                            self.serve()
                evidence = caught.exception.__cause__
                self.assertIn('foreground HTTP cleanup', str(evidence.close_error))
                self.assertIsNone(evidence.close_error.__context__)
                self.assertIsInstance(evidence.previous_cause, HostTeardownError)
            self.assertTrue(handler.is_alive())
            self.assertTrue(self.server._http_cleanup_uncertain)
            with self.assertRaisesRegex(RuntimeError, 'foreground HTTP cleanup'):
                self.app.close()
            with patch.object(self.app, 'close', wraps=self.app.close) as close:
                with self.assertRaisesRegex(HostError, 'cleanup remains unconfirmed'):
                    self.serve()
                close.assert_not_called()
            self.assertTrue(handler.is_alive())
            self.assertIsNotNone(self.app._host_lock)
        finally:
            release.set()
            handlers = ([handler] if handler is not None else
                        list(http._threads) if isinstance(http._threads, list) else [])
            for thread in handlers:
                thread.join(10)
            if any(thread.is_alive() for thread in handlers):
                self.safe_to_close = False
            client.close()
            if not transferred:
                request.close()
            if self.safe_to_close and not http._shutdown_uncertain:
                http.server_close()
            else:
                http.socket.close()
            self.assertTrue(self.safe_to_close, 'handler did not exit; app ownership retained')

    def test_concurrent_serve_is_rejected_before_any_second_teardown(self):
        entered, release = threading.Event(), threading.Event()
        errors = []
        def pump():
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test gate expired')
        def run():
            try:
                self.server.serve_forever()
            except BaseException as error:
                errors.append(error)
        with patch.object(self.app, 'start'), patch.object(self.app, '_pump', side_effect=pump):
            thread = threading.Thread(target=run)
            thread.start()
            try:
                self.assertTrue(entered.wait(5))
                with patch.object(self.app, 'close', wraps=self.app.close) as close:
                    with self.assertRaisesRegex(HostError, 'already serving or stopping'):
                        self.server.serve_forever()
                    close.assert_not_called()
                with self.assertRaisesRegex(RuntimeError, 'foreground HTTP cleanup'):
                    self.app.close()
                self.assertFalse(self.app._closing.is_set())
                self.assertIsNotNone(self.app._host_lock)
            finally:
                release.set()
                thread.join(10)
                if thread.is_alive():
                    self.safe_to_close = False
            self.assertFalse(thread.is_alive(), 'serving thread did not exit; ownership retained')
        self.assertEqual(errors, [])
        self.assertTrue(self.app._closed)

    def test_normal_context_manager_serve_closes(self):
        with patch.object(self.app, 'start', return_value=self.app), \
             patch.object(self.app, '_pump'):
            with self.app:
                self.server.serve_forever()
        self.assertTrue(self.app._closed)
        self.assertIsNone(self.app._host_lock)

    def test_constructed_unstarted_app_close_closes_http_first(self):
        # A distinct state allows exercising the real server constructor.
        class FakeHttp(HttpStub):
            def __init__(self, address, handler):
                super().__init__()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(host, '_BoundedHTTPServer', FakeHttp):
            server = AgentServer(self.spec, state_dir=directory, adapter=object())
            try:
                server.app.close()
                self.assertTrue(server.http.closed)
                self.assertTrue(server.app._closed)
                self.assertIsNone(server.app._host_lock)
            finally:
                if not server.app._closed:
                    server.close()

    def test_legacy_manual_http_close_then_app_close(self):
        with tempfile.TemporaryDirectory() as directory:
            try:
                server = AgentServer(self.spec, state_dir=directory, adapter=object())
            except OSError as exc:
                self.skipTest('local sockets unavailable: ' + str(exc))
            try:
                server.http.server_close()
                server.app.close()
                self.assertTrue(server.app._closed)
                self.assertTrue(server._http_closed)
            finally:
                if not server.app._closed:
                    server.close()

    def test_app_close_and_serve_are_serialized_before_start(self):
        entered, release = threading.Event(), threading.Event()
        errors = []
        def close_http():
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test gate expired')
        self.server.http.server_close = close_http
        def close_app():
            try:
                self.app.close()
            except BaseException as error:
                errors.append(error)
        thread = threading.Thread(target=close_app)
        thread.start()
        try:
            self.assertTrue(entered.wait(5))
            with self.assertRaisesRegex(HostError, 'already serving or stopping'):
                self.server.serve_forever()
            self.assertIsNotNone(self.app._host_lock)
        finally:
            release.set()
            thread.join(10)
            if thread.is_alive():
                self.safe_to_close = False
        self.assertFalse(thread.is_alive(), 'closing thread did not exit; ownership retained')
        self.assertEqual(errors, [])
        self.assertTrue(self.app._closed)

    def test_release_interruption_is_retryable_after_serve(self):
        release = self.app._release_foreground
        interrupted = KeyboardInterrupt()
        def release_then_interrupt(owner):
            release(owner)
            raise interrupted
        with patch.object(self.app, '_release_foreground', side_effect=release_then_interrupt):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.serve()
        self.assertIs(caught.exception, interrupted)
        self.assertTrue(self.server._http_closed)
        self.assertFalse(self.app._closed)
        self.server.close()
        self.assertTrue(self.app._closed)

    def test_unstarted_close_release_interruption_is_retryable(self):
        release = self.app._release_foreground
        def release_then_interrupt(owner):
            release(owner)
            raise KeyboardInterrupt()
        with patch.object(self.app, '_release_foreground', side_effect=release_then_interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.server.close()
        self.assertTrue(self.server._http_closed)
        self.assertFalse(self.app._closed)
        self.server.close()
        self.assertTrue(self.app._closed)

    def test_context_body_error_survives_unstarted_http_close_error(self):
        body = ValueError('body failed')
        cleanup = OSError('socket close failed')
        self.server.http.error = cleanup
        with patch.object(self.app, 'start', return_value=self.app):
            with self.assertRaises(ValueError) as caught:
                with self.app:
                    raise body
        self.assertIs(caught.exception, body)
        self.assertIs(body.__cause__.body_error, body)
        self.assertIs(body.__cause__.close_error, cleanup)
        self.assertIsNotNone(self.app._host_lock)

    def test_context_interrupt_has_priority_over_body_error(self):
        body = ValueError('body failed')
        cleanup = KeyboardInterrupt()
        self.server.http.error = cleanup
        with patch.object(self.app, 'start', return_value=self.app):
            with self.assertRaises(KeyboardInterrupt) as caught:
                with self.app:
                    raise body
        self.assertIs(caught.exception, cleanup)
        self.assertIs(cleanup.__cause__.body_error, body)
        self.assertIs(cleanup.__cause__.close_error, cleanup)
        self.assertIsNotNone(self.app._host_lock)

    def test_constructor_token_failure_does_not_open_app(self):
        error = OSError('entropy unavailable')
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(host.secrets, 'token_urlsafe', side_effect=error), \
                 patch.object(host, 'AgentApp', wraps=AgentApp) as make_app:
                with self.assertRaises(OSError) as caught:
                    AgentServer(self.spec, state_dir=directory, adapter=object())
            self.assertIs(caught.exception, error)
            make_app.assert_not_called()
            app = AgentApp(self.spec, state_dir=directory, adapter=object())
            app.close()

    def test_constructor_failed_foreground_retain_closes_app(self):
        error = RuntimeError('retain response lost')
        retain = AgentApp._retain_foreground
        def retain_then_fail(app, owner):
            retain(app, owner)
            raise error
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(AgentApp, '_retain_foreground', retain_then_fail):
                with self.assertRaises(RuntimeError) as caught:
                    AgentServer(self.spec, state_dir=directory, adapter=object())
            self.assertIs(caught.exception, error)
            app = AgentApp(self.spec, state_dir=directory, adapter=object())
            app.close()

    def test_constructor_before_http_transport_releases_app(self):
        error = RuntimeError('HTTP semaphore unavailable')
        class FailingHttpThreading:
            def __getattr__(self, name):
                return getattr(threading, name)
            def BoundedSemaphore(self, value):
                raise error
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(host, 'threading', FailingHttpThreading()):
                with self.assertRaises(RuntimeError) as caught:
                    AgentServer(self.spec, state_dir=directory, adapter=object())
            self.assertIs(caught.exception, error)
            app = AgentApp(self.spec, state_dir=directory, adapter=object())
            app.close()

    def test_constructor_bind_and_socket_close_failure_retain_ownership(self):
        import dispatcher_sdk.agents.host as host_module
        made = []
        original_app = host_module.AgentApp
        def make_app(*args, **kwargs):
            app = original_app(*args, **kwargs)
            made.append(app)
            return app
        bind = OSError('bind failed')
        close = OSError('socket close failed')
        close_cause = OSError('original close cause')
        close.__cause__ = close_cause
        with tempfile.TemporaryDirectory() as directory:
            try:
                with patch.object(host_module, 'AgentApp', side_effect=make_app), \
                     patch.object(host._BoundedHTTPServer, 'server_bind', side_effect=bind), \
                     patch.object(socketserver.TCPServer, 'server_close', side_effect=close):
                    with self.assertRaises(OSError) as caught:
                        AgentServer(self.spec, state_dir=directory, adapter=object())
                self.assertIs(caught.exception, close)
                evidence = close.__cause__
                self.assertIsInstance(evidence, HostTeardownError)
                self.assertIs(evidence.serving_error, close)
                self.assertEqual(len(evidence.cleanup_errors), 1)
                self.assertEqual(evidence.cleanup_errors[0][0], 'constructor_cleanup')
                self.assertIsInstance(evidence.cleanup_errors[0][1], HostError)
                self.assertIs(evidence.previous_cause, close_cause)
                self.assertIsNone(evidence.__context__)
                app = made[0]
                self.assertIsNotNone(app._host_lock)
                self.assertIsNotNone(app._foreground_owner)
                self.assertTrue(app._foreground_owner.http._shutdown_uncertain)
            finally:
                if made:
                    app = made[0]
                    owner = app._foreground_owner
                    if owner is not None:
                        owner.http.socket.close()
                        app._release_foreground(owner)
                    if not app._closed:
                        app.close()

    def test_constructor_cleanup_interrupt_keeps_priority(self):
        made = []
        original_app = host.AgentApp
        error = ValueError('constructor failed')
        interrupt = KeyboardInterrupt()
        constructor_cause = OSError('original constructor cause')
        cleanup_cause = OSError('original cleanup cause')
        error.__cause__ = constructor_cause
        interrupt.__cause__ = cleanup_cause
        class FailingHttp:
            def __init__(self, *args):
                raise error
            def close_unstarted(self):
                raise interrupt
        def make_app(*args, **kwargs):
            app = original_app(*args, **kwargs)
            made.append(app)
            return app
        with tempfile.TemporaryDirectory() as directory:
            try:
                with patch.object(host, 'AgentApp', side_effect=make_app), \
                     patch.object(host, '_BoundedHTTPServer', FailingHttp):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        AgentServer(self.spec, state_dir=directory, adapter=object())
                self.assertIs(caught.exception, interrupt)
                evidence = interrupt.__cause__
                self.assertIsInstance(evidence, HostTeardownError)
                self.assertIs(evidence.serving_error, error)
                self.assertEqual(evidence.cleanup_errors, (('constructor_cleanup', interrupt),))
                self.assertIs(evidence.previous_cause, cleanup_cause)
                self.assertIs(error.__cause__, constructor_cause)
                self.assertIsNotNone(made[0]._host_lock)
            finally:
                if made:
                    app = made[0]
                    if app._foreground_owner is not None:
                        app._release_foreground(app._foreground_owner)
                    if not app._closed:
                        app.close()

    def test_close_waits_for_accepted_request_registration(self):
        registration, register = threading.Event(), threading.Event()
        entered, finish = threading.Event(), threading.Event()
        closed = threading.Event()
        class Handler(BaseRequestHandler):
            def handle(self):
                entered.set()
                finish.wait(10)
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), Handler)
            client, request = socket.socketpair()
        except OSError as exc:
            if 'http' in locals():
                http.server_close()
            self.skipTest('local sockets unavailable: ' + str(exc))
        original = host._BoundedHTTPServer._start_handler
        errors = []
        transferred = [False]
        def gated_registration(server, thread):
            registration.set()
            if not register.wait(10):
                raise TimeoutError('registration gate expired')
            return original(server, thread)
        def accept():
            try:
                http.process_request(request, ('local', 0))
                transferred[0] = True
            except BaseException as exc:
                errors.append(exc)
        def close():
            try:
                http.server_close()
                closed.set()
            except BaseException as exc:
                errors.append(exc)
        with patch.object(host._BoundedHTTPServer, '_start_handler', gated_registration):
            accept_thread = threading.Thread(target=accept)
            close_thread = threading.Thread(target=close)
            accept_thread.start()
            try:
                self.assertTrue(registration.wait(5))
                close_thread.start()
                self.assertFalse(closed.wait(.1))
                register.set()
                self.assertTrue(entered.wait(5))
                self.assertFalse(closed.wait(.1))
            finally:
                register.set()
                finish.set()
                accept_thread.join(10)
                if close_thread.ident is not None:
                    close_thread.join(10)
                client.close()
                if not transferred[0] and not entered.is_set():
                    request.close()
                if accept_thread.is_alive() or close_thread.is_alive():
                    self.safe_to_close = False
                    http.socket.close()
                elif close_thread.ident is None:
                    http.server_close()
                self.assertFalse(accept_thread.is_alive())
                self.assertFalse(close_thread.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(closed.is_set())

    def test_unstarted_app_close_does_not_wait_for_admitted_handler(self):
        entered, release = threading.Event(), threading.Event()
        class Handler(BaseRequestHandler):
            def handle(self):
                entered.set()
                release.wait(10)
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), Handler)
            client, request = socket.socketpair()
        except OSError as exc:
            if 'http' in locals():
                http.server_close()
            self.skipTest('local sockets unavailable: ' + str(exc))
        self.server.http = http
        handler = None
        transferred = False
        try:
            http.process_request(request, ('local', 0))
            transferred = True
            handler = http._threads[0]
            self.assertTrue(entered.wait(5))
            with self.assertRaisesRegex(HostError, 'admission requires confirmed shutdown'):
                self.app.close(timeout=.01)
            self.assertTrue(handler.is_alive())
            self.assertIsNotNone(self.app._host_lock)
            self.assertFalse(self.server._http_cleanup_uncertain)
            release.set()
            handler.join(10)
            self.assertFalse(handler.is_alive())
            http.server_close()
            self.app.close()
            self.assertTrue(self.app._closed)
        finally:
            release.set()
            handlers = ([handler] if handler is not None else
                        list(http._threads) if isinstance(http._threads, list) else [])
            for thread in handlers:
                thread.join(10)
            if any(thread.is_alive() for thread in handlers):
                self.safe_to_close = False
            client.close()
            if not transferred:
                request.close()
            if self.safe_to_close:
                http.server_close()
            else:
                http.socket.close()
            self.assertTrue(self.safe_to_close, 'handler did not exit; app ownership retained')

    def test_unstarted_close_refuses_busy_shutdown_and_can_retry(self):
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), BaseRequestHandler)
        except OSError as exc:
            self.skipTest('local sockets unavailable: ' + str(exc))
        self.server.http = http
        http._shutdown_lock.acquire()
        try:
            with self.assertRaisesRegex(HostError, 'shutdown is already in progress'):
                self.app.close(timeout=0)
            self.assertFalse(self.server._http_cleanup_uncertain)
            self.assertIsNotNone(self.app._host_lock)
        finally:
            http._shutdown_lock.release()
        self.app.close(timeout=10)
        self.assertTrue(self.app._closed)

    def test_interruption_after_handler_start_does_not_release_slot_early(self):
        entered, release = threading.Event(), threading.Event()
        class Handler(BaseRequestHandler):
            def handle(self):
                entered.set()
                release.wait(10)
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), Handler)
            client, request = socket.socketpair()
        except OSError as exc:
            if 'http' in locals():
                http.server_close()
            self.skipTest('local sockets unavailable: ' + str(exc))
        original = host._BoundedHTTPServer._start_handler
        started = []
        def start_then_interrupt(server, thread):
            original(server, thread)
            started.append(thread)
            raise KeyboardInterrupt()
        acquired = 0
        try:
            with patch.object(host._BoundedHTTPServer, '_start_handler', start_then_interrupt):
                with self.assertRaises(KeyboardInterrupt):
                    http.process_request(request, ('local', 0))
            self.assertTrue(entered.wait(5))
            while http.slots.acquire(blocking=False):
                acquired += 1
            self.assertEqual(acquired, 15)
            self.assertTrue(http._shutdown_uncertain)
            self.assertTrue(http._admission_closed)
        finally:
            for _ in range(acquired):
                http.slots.release()
            release.set()
            for thread in started:
                thread.join(10)
            client.close()
            if len(started) != 1 or any(thread.is_alive() for thread in started):
                self.safe_to_close = False
                _RETAINED_FIXTURE_OWNERS.append((http, request, started))
            else:
                # The injected handler actually started and has exited; this
                # fixture can now close the request retained by the server.
                request.close()
                self.assertEqual(request.fileno(), -1)
                http.socket.close()
            self.assertTrue(self.safe_to_close, 'handler did not exit; ownership retained')

    def test_ambiguous_start_failure_fences_later_admission(self):
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), BaseRequestHandler)
            first_client, first_request = socket.socketpair()
            second_client, second_request = socket.socketpair()
        except OSError as exc:
            if 'first_client' in locals():
                first_client.close()
                first_request.close()
            if 'http' in locals():
                http.socket.close()
            self.skipTest('local sockets unavailable: ' + str(exc))
        try:
            with patch.object(http, '_start_handler', side_effect=RuntimeError("can't start new thread")):
                with self.assertRaises(RuntimeError):
                    http.process_request(first_request, ('local', 0))
            tracked = list(http._threads)
            self.assertEqual(len(tracked), 1)
            self.assertTrue(http._admission_closed)
            self.assertTrue(http._shutdown_uncertain)
            http.process_request(second_request, ('local', 0))
            self.assertEqual(list(http._threads), tracked)
            with self.assertRaisesRegex(HostError, 'cleanup remains unconfirmed'):
                http.server_close()
        finally:
            first_client.close()
            first_request.close()
            second_client.close()
            second_request.close()
            http.socket.close()

    def test_real_accept_surfaces_start_failure_and_withdraws_descriptor(self):
        entered = threading.Event()
        failure = RuntimeError("can't start new thread")
        errors = []
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), BaseRequestHandler)
        except OSError as exc:
            self.skipTest('local sockets unavailable: ' + str(exc))
        self.server.http = http
        self.server.stopping.clear()
        http.timeout = .2
        def fail_start(thread):
            entered.set()
            raise failure
        def serve():
            try:
                self.server.serve_forever()
            except BaseException as exc:
                errors.append(exc)
        with patch.object(self.app, 'start'), patch.object(http, '_start_handler', side_effect=fail_start):
            thread = threading.Thread(target=serve)
            thread.start()
            try:
                deadline = time.monotonic() + 5
                while not (self.state / 'agent-host.json').exists() and thread.is_alive() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertTrue((self.state / 'agent-host.json').exists())
                with socket.create_connection(http.server_address, timeout=5):
                    self.assertTrue(entered.wait(5))
                thread.join(10)
                self.assertFalse(thread.is_alive())
                self.assertEqual(len(errors), 1)
                self.assertIsInstance(errors[0], HostTeardownError)
                self.assertIs(errors[0].serving_error, failure)
                self.assertEqual(errors[0].cleanup_errors[0][0], 'server_close')
                self.assertFalse((self.state / 'agent-host.json').exists())
                self.assertTrue(http._shutdown_uncertain)
                self.assertIsNotNone(self.app._host_lock)
            finally:
                if thread.is_alive():
                    self.server.stopping.set()
                    thread.join(5)
                if thread.is_alive():
                    self.safe_to_close = False
                    _RETAINED_FIXTURE_OWNERS.append((http, thread))
                else:
                    # The injected failure occurred before thread.start and
                    # the serving thread has exited, so this exact retained
                    # accepted request is safe for the fixture to close.
                    if http._uncertain_request is not None:
                        http._uncertain_request.close()
                        self.assertEqual(http._uncertain_request.fileno(), -1)
                    http.socket.close()
                self.assertFalse(thread.is_alive(), 'serving thread retained; app ownership preserved')


    def test_real_accept_retains_start_and_error_report_interrupt(self):
        entered = threading.Event()
        failure = RuntimeError("can't start new thread")
        report_interrupt = KeyboardInterrupt('error reporter interrupted')
        errors, accepted = [], []
        try:
            http = host._BoundedHTTPServer(('127.0.0.1', 0), BaseRequestHandler)
        except OSError as exc:
            self.skipTest('local sockets unavailable: ' + str(exc))
        self.server.http = http
        self.server.stopping.clear()
        http.timeout = .2
        get_request = http.get_request

        def capture_request():
            request, address = get_request()
            accepted.append(request)
            return request, address

        def fail_start(thread):
            entered.set()
            raise failure

        def serve():
            try:
                self.server.serve_forever()
            except BaseException as exc:
                errors.append(exc)

        with patch.object(self.app, 'start'), patch.object(http, 'get_request', side_effect=capture_request), \
                patch.object(http, '_start_handler', side_effect=fail_start), \
                patch.object(http, 'handle_error', side_effect=report_interrupt):
            thread = threading.Thread(target=serve)
            thread.start()
            try:
                deadline = time.monotonic() + 5
                while not (self.state / 'agent-host.json').exists() and thread.is_alive() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertTrue((self.state / 'agent-host.json').exists())
                with socket.create_connection(http.server_address, timeout=5):
                    self.assertTrue(entered.wait(5))
                thread.join(10)
                self.assertFalse(thread.is_alive())
                self.assertEqual(len(errors), 1)
                self.assertIs(errors[0], report_interrupt)
                evidence = report_interrupt.__cause__
                self.assertIsInstance(evidence, HostTeardownError)
                self.assertIs(evidence.serving_error, failure)
                self.assertIs(evidence.cleanup_errors[0][1], report_interrupt)
                self.assertEqual(evidence.cleanup_errors[0][0], 'handle_request')
                self.assertEqual(evidence.cleanup_errors[1][0], 'server_close')
                self.assertFalse((self.state / 'agent-host.json').exists())
                self.assertTrue(http._shutdown_uncertain)
                self.assertIsNotNone(self.app._host_lock)
                self.assertEqual(len(accepted), 1)
                self.assertIs(http._uncertain_request, accepted[0])
                self.assertGreaterEqual(accepted[0].fileno(), 0)
            finally:
                if thread.is_alive():
                    self.server.stopping.set()
                    thread.join(5)
                if thread.is_alive():
                    self.safe_to_close = False
                for request in accepted:
                    request.close()
                http.socket.close()
                self.assertFalse(thread.is_alive(), 'serving thread retained; app ownership preserved')

    def test_unstarted_server_close_and_serve_are_serialized(self):
        entered, release = threading.Event(), threading.Event()
        errors = []
        def pump():
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test gate expired')
        def run():
            try:
                self.server.serve_forever()
            except BaseException as error:
                errors.append(error)
        with patch.object(self.app, 'start'), patch.object(self.app, '_pump', side_effect=pump):
            thread = threading.Thread(target=run)
            thread.start()
            try:
                self.assertTrue(entered.wait(5))
                with self.assertRaisesRegex(HostError, 'already serving or stopping'):
                    self.server.close()
                self.assertIsNotNone(self.app._host_lock)
            finally:
                release.set()
                thread.join(10)
                if thread.is_alive():
                    self.safe_to_close = False
            self.assertFalse(thread.is_alive(), 'serving thread did not exit; ownership retained')
        self.assertEqual(errors, [])


if __name__ == '__main__':
    unittest.main()
