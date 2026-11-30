"""Ownership of a ToolServer's single shutdown attempt under contention."""

import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer


# Keep exact owners reachable if fixture cleanup cannot establish their exit.
_RETAINED = []


class ToolServerCloseOwnershipTests(unittest.TestCase):
    @staticmethod
    def start_thread(fixture, thread):
        fixture['attempted'].add(thread)
        thread.start()

    def make_server(self, lifetime=60):
        try:
            server = ToolServer([], lambda *_: None, lambda: True, time.time() + lifetime)
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        fixture = {'server': server, 'threads': [], 'attempted': set(),
                   'release': threading.Event(), 'cleanup_errors': []}
        _RETAINED.append(fixture)

        def perform_cleanup():
            errors = fixture['cleanup_errors']
            def attempt(action):
                try:
                    action()
                except BaseException as exc:
                    errors.append(exc)
            attempt(fixture['release'].set)
            for thread in fixture['threads']:
                if thread not in fixture['attempted']:
                    continue
                if thread.ident is None:
                    errors.append(RuntimeError('fixture thread start outcome unconfirmed'))
                    continue
                attempt(lambda thread=thread: thread.join(3))
                if thread.is_alive():
                    errors.append(RuntimeError('fixture close thread did not exit'))
            # Tests that inject an irreversible failure own and explicitly
            # clean up the exact listener and threads, without changing the
            # server's recorded unknown outcome.
            def cleanup_server():
                if fixture.get('failure') is not None:
                  server._shutdown_worker.join(3)
                  if server._shutdown_worker.is_alive():
                      raise RuntimeError('shutdown worker did not exit')
                  if (server._shutdown_error is not fixture['failure']
                          or not fixture['injected'].is_set()
                          or fixture['shutdown_called'].is_set()
                          or not server._thread.is_alive()
                          or server._server.socket.fileno() < 0):
                      raise RuntimeError('cannot establish safe fixture listener cleanup')
                  server._timer.cancel = fixture['original_cancel']
                  server._timer.cancel()
                  helper_errors = []
                  def shutdown_listener():
                      try:
                          server._server.shutdown()
                          server._server.server_close()
                      except BaseException as exc:
                          helper_errors.append(exc)
                  helper = threading.Thread(target=shutdown_listener, daemon=True)
                  fixture['threads'].append(helper)
                  self.start_thread(fixture, helper)
                  helper.join(3)
                  server._thread.join(3)
                  server._timer.join(3)
                  if helper.is_alive() or server._thread.is_alive() or server._timer.is_alive():
                      raise RuntimeError('manual fixture cleanup unconfirmed')
                  if helper_errors:
                      raise helper_errors[0]
                else:
                  server.close()
                  if not server.cleanup_complete:
                      raise RuntimeError('server cleanup unconfirmed')
            attempt(cleanup_server)
            if errors:
                raise next((error for error in errors if not isinstance(error, Exception)), errors[0])
            _RETAINED.remove(fixture)

        def cleanup():
            errors = []
            def run():
                try:
                    perform_cleanup()
                except BaseException as exc:
                    errors.append(exc)
            owner = threading.Thread(target=run, daemon=True)
            fixture['cleanup_owner'] = owner
            owner.start()
            owner.join(12)
            if owner.is_alive():
                raise RuntimeError('fixture cleanup owner did not exit')
            if errors:
                raise errors[0]

        self.addCleanup(cleanup)
        return fixture

    def test_concurrent_closers_share_one_initiation_and_bounded_wait(self):
        fixture = self.make_server()
        server, release = fixture['server'], fixture['release']
        entered = threading.Event()
        original_cancel = server._timer.cancel
        calls = []
        results = []
        side_effects = []
        original_set = server._shutdown_requested.set
        original_shutdown = server._server.shutdown
        original_server_close = server._server.server_close

        def record(name, operation):
            def invoke():
                side_effects.append(name)
                return operation()
            return invoke

        server._shutdown_requested.set = record('request', original_set)
        server._server.shutdown = record('shutdown', original_shutdown)
        server._server.server_close = record('server_close', original_server_close)

        def gated_cancel():
            calls.append(threading.current_thread())
            entered.set()
            if not release.wait(5):
                raise RuntimeError('fixture gate timed out')
            original_cancel()

        def close():
            try:
                server.close()
            except BaseException as exc:
                results.append(exc)
            else:
                results.append(None)

        server._timer.cancel = gated_cancel
        with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', .15):
            first = threading.Thread(target=close, daemon=True)
            second = threading.Thread(target=close, daemon=True)
            fixture['threads'].extend((first, second))
            self.start_thread(fixture, first)
            self.assertTrue(entered.wait(2))
            self.start_thread(fixture, second)
            first.join(2)
            second.join(2)
            self.assertFalse(first.is_alive())
            self.assertFalse(second.is_alive())
            self.assertEqual(len(results), 2)
            self.assertTrue(all(isinstance(result, ToolCleanupUnknownError) for result in results))
            self.assertEqual(calls, [server._shutdown_worker])
            self.assertFalse(server.cleanup_complete)
        release.set()
        server.close()
        self.assertTrue(server.cleanup_complete)
        self.assertEqual(calls, [server._shutdown_worker])
        self.assertEqual(side_effects, ['request', 'shutdown', 'server_close'])

    def test_deadline_timer_races_existing_closer_without_second_initiation(self):
        fixture = self.make_server(lifetime=.8)
        server, release = fixture['server'], fixture['release']
        entered = threading.Event()
        original_cancel = server._timer.cancel
        calls = []
        results = []

        def gated_cancel():
            calls.append(threading.current_thread())
            entered.set()
            if not release.wait(5):
                raise RuntimeError('fixture gate timed out')
            original_cancel()

        def close():
            try:
                server.close()
            except BaseException as exc:
                results.append(exc)
            else:
                results.append(None)

        server._timer.cancel = gated_cancel
        closer = threading.Thread(target=close, daemon=True)
        fixture['threads'].append(closer)
        with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', 4):
            self.start_thread(fixture, closer)
            self.assertTrue(entered.wait(2))
            # The exact deadline timer must exit while the owner is still gated;
            # otherwise an external closer joining it could deadlock.
            server._timer.join(3)
            self.assertFalse(server._timer.is_alive())
            self.assertEqual(calls, [server._shutdown_worker])
            release.set()
            closer.join(3)
            self.assertFalse(closer.is_alive())
            self.assertEqual(results, [None])
            self.assertTrue(server.cleanup_complete)

    def test_deadline_timer_initiates_before_external_closer(self):
        fixture = self.make_server(lifetime=.8)
        server, release = fixture['server'], fixture['release']
        entered = threading.Event()
        original_cancel = server._timer.cancel
        calls, results = [], []

        def gated_cancel():
            calls.append(threading.current_thread())
            entered.set()
            if not release.wait(5):
                raise RuntimeError('fixture gate timed out')
            original_cancel()

        def close():
            try:
                server.close()
            except BaseException as exc:
                results.append(exc)
            else:
                results.append(None)

        server._timer.cancel = gated_cancel
        closer = threading.Thread(target=close, daemon=True)
        fixture['threads'].append(closer)
        with patch('dispatcher_sdk.agents.tools._CLEANUP_TIMEOUT', 4):
            self.assertTrue(entered.wait(3))
            self.assertTrue(server._timer.is_alive())
            self.start_thread(fixture, closer)
            release.set()
            closer.join(3)
            self.assertFalse(closer.is_alive())
            self.assertEqual(results, [None])
            self.assertEqual(calls, [server._shutdown_worker])
            self.assertTrue(server.cleanup_complete)

    def test_initiation_failure_is_retained_and_never_repeated(self):
        fixture = self.make_server()
        server = fixture['server']
        original_cancel = server._timer.cancel
        failure = RuntimeError('injected initiation failure')
        fixture.update(failure=failure, original_cancel=original_cancel,
                       injected=threading.Event(), shutdown_called=threading.Event())
        calls = []
        original_shutdown = server._server.shutdown

        def observe_shutdown():
            fixture['shutdown_called'].set()
            return original_shutdown()

        server._server.shutdown = observe_shutdown

        def fail_cancel():
            calls.append(threading.current_thread())
            fixture['injected'].set()
            raise failure

        server._timer.cancel = fail_cancel
        with self.assertRaises(ToolCleanupUnknownError) as first:
            server.close()
        with self.assertRaises(ToolCleanupUnknownError) as second:
            server.close()
        self.assertIs(first.exception.__cause__, failure)
        self.assertIs(second.exception.__cause__, failure)
        self.assertEqual(calls, [server._shutdown_worker])
        self.assertFalse(server.cleanup_complete)
