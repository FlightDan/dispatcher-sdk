"""Tool endpoint cleanup retains the body failure without disclosing it."""

import unittest
from unittest.mock import patch
import json
import socket
import tempfile
import threading
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.opencode import OpenCodePrelaunchError
from dispatcher_sdk.agents.tools import ToolCleanupUnknownError, ToolServer

# Retain the complete fixture if a bounded cleanup cannot prove completion.
_RETAINED_FIXTURES = []


class ToolCleanupDiagnosticsTests(unittest.TestCase):
    def context_failure(self, body):
        # The context-manager contract needs no socket or background thread.
        server = object.__new__(ToolServer)
        cleanup = ToolCleanupUnknownError('tool server cleanup has not completed')
        with patch.object(ToolServer, 'close', side_effect=cleanup):
            try:
                with server:
                    raise body
            except ToolCleanupUnknownError as caught:
                self.assertIs(caught, cleanup)
                self.assertIs(caught.__context__, body)
                return caught
        self.fail('cleanup failure was not propagated')

    def test_body_classification_is_fixed_and_sanitized(self):
        class PrivateFailure(Exception):
            pass

        class PrelaunchSubclass(OpenCodePrelaunchError):
            pass

        cases = (
            (OpenCodePrelaunchError('private-operation', True), 'prelaunch'),
            (PrivateFailure('private-message'), 'exception'),
            (PrelaunchSubclass('private-operation', True), 'exception'),
            (KeyboardInterrupt('private-interrupt'), 'interrupt'),
            (SystemExit('private-exit'), 'interrupt'),
        )
        by_kind = {}
        for body, expected in cases:
            with self.subTest(kind=expected, body_type=type(body).__name__):
                cleanup = self.context_failure(body)
                self.assertEqual(cleanup.body_failure_kind, expected)
                message = str(cleanup)
                self.assertIn(expected, message)
                for private in ('private-operation', 'private-message', 'private-interrupt',
                                'private-exit', 'PrivateFailure', 'PrelaunchSubclass',
                                'OpenCodePrelaunchError', 'KeyboardInterrupt', 'SystemExit'):
                    self.assertNotIn(private, message)
                if expected in by_kind:
                    self.assertEqual(message, by_kind[expected])
                else:
                    by_kind[expected] = message

    def test_cleanup_alone_keeps_existing_error(self):
        server = object.__new__(ToolServer)
        cleanup = ToolCleanupUnknownError('tool server cleanup has not completed')
        with patch.object(ToolServer, 'close', side_effect=cleanup):
            with self.assertRaises(ToolCleanupUnknownError) as raised:
                with server:
                    pass
        self.assertIs(raised.exception, cleanup)
        self.assertEqual(str(cleanup), 'tool server cleanup has not completed')
        self.assertIsNone(getattr(cleanup, 'body_failure_kind', None))

    def test_successful_close_propagates_same_body_failure(self):
        server = object.__new__(ToolServer)
        for body in (ValueError('failure'), KeyboardInterrupt('interrupt')):
            with self.subTest(body_type=type(body).__name__):
                with patch.object(ToolServer, 'close', return_value=None) as close:
                    try:
                        with server:
                            raise body
                    except BaseException as caught:
                        self.assertIs(caught, body)
                    else:
                        self.fail('body failure was suppressed')
                    close.assert_called_once_with()

    def test_prelaunch_with_live_callback_does_not_retry_or_commit(self):
        self._check_prelaunch_cleanup(diagnostic_interrupt=False)

    def test_cleanup_diagnostic_interrupt_does_not_retry_or_commit(self):
        self._check_prelaunch_cleanup(diagnostic_interrupt=True)

    def _check_prelaunch_cleanup(self, diagnostic_interrupt):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

        entered, release = threading.Event(), threading.Event()
        fixture = {'server': None, 'client': None, 'app': None, 'calls': 0, 'diagnostic_entered': False,
                   'lease': None, 'client_errors': []}
        _RETAINED_FIXTURES.append(fixture)

        class Adapter:
            def capabilities(self):
                return {'technical_retries': 'verified_native_prelaunch', 'resume': True}

            def execute(self, request, context):
                fixture['calls'] += 1
                fixture['lease'] = context.kernel_context.lease
                server = context._owned_servers[-1]
                fixture['server'] = server

                def dispatch(name, arguments):
                    entered.set()
                    if not release.wait(60):
                        raise RuntimeError('fixture callback release timed out')
                    return {'fixture': 'released'}

                server._dispatch = dispatch

                def call():
                    try:
                        data = json.dumps({'name': 'agent_context', 'arguments': {}}).encode()
                        req = Request(context.tool_endpoint + '/call', data=data,
                                      headers={'Authorization': 'Bearer ' + context.tool_token,
                                               'Content-Type': 'application/json'})
                        with urlopen(req, timeout=20) as response:
                            response.read()
                    except Exception as exc:
                        fixture['client_errors'].append(exc)

                client = threading.Thread(target=call, daemon=True)
                fixture['client'] = client
                client.start()
                if not entered.wait(10):
                    raise RuntimeError('fixture callback never entered')
                # This deliberately has no native receipt. Cleanup failure must
                # bypass the prelaunch retry/receipt-verification branch.
                raise OpenCodePrelaunchError('synthetic-operation', True)

        def cleanup():
            release.set()
            client, server, app = fixture['client'], fixture['server'], fixture['app']
            errors = []
            try:
                if client is not None and client.ident is not None:
                    client.join(10)
                    if client.is_alive():
                        errors.append(RuntimeError('client still alive'))
                elif client is not None:
                    errors.append(RuntimeError('client startup unconfirmed'))
            except BaseException as exc:
                errors.append(exc)
            if server is not None:
                try:
                    server.close()
                    if not server.cleanup_complete:
                        errors.append(RuntimeError('server cleanup unconfirmed'))
                except BaseException as exc:
                    errors.append(exc)
            if app is not None:
                try:
                    app.close(timeout=10)
                except BaseException as exc:
                    errors.append(exc)
            if errors:
                fixture['cleanup_errors'] = errors
                interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
                raise interrupt if interrupt is not None else errors[0]
            _RETAINED_FIXTURES.remove(fixture)

        self.addCleanup(cleanup)
        directory = tempfile.mkdtemp(prefix='sdk-tool-cleanup-diagnostic-')
        fixture['directory'] = directory
        spec = ApplicationSpec({'worker': {'recovery': {'technical_retries': 2}}}, defaults={
            'runtime': {'model': 'local/model'},
            'budget': {'seconds': 40, 'agent_calls': 5, 'model_turns': 5}})
        app = AgentApp(spec, state_dir=directory, adapter=Adapter())
        fixture['app'] = app
        if diagnostic_interrupt:
            original_diagnostic = app.store.diagnostic
            sentinel = KeyboardInterrupt('private diagnostic sentinel')
            original_exit = ToolServer.__exit__

            def capture_exit(server, *args):
                try:
                    return original_exit(server, *args)
                except ToolCleanupUnknownError as error:
                    if server is fixture['server']:
                        fixture['cleanup_error'] = error
                    raise

            def diagnostic(invocation_id, payload):
                if (payload.get('phase') == 'runtime'
                        and payload.get('type') == 'ToolCleanupUnknownError'):
                    fixture['diagnostic_entered'] = True
                    raise sentinel
                return original_diagnostic(invocation_id, payload)

            diagnostic_patch = patch.object(app.store, 'diagnostic', side_effect=diagnostic)
            diagnostic_patch.start()
            self.addCleanup(diagnostic_patch.stop)
            exit_patch = patch.object(ToolServer, '__exit__', new=capture_exit)
            exit_patch.start()
            self.addCleanup(exit_patch.stop)
        item = app.worker('input', request_id='request')
        with self.assertRaises(AgentExecutionError):
            item.run.wait(30)
        self.assertTrue(entered.is_set())
        self.assertFalse(release.is_set())
        self.assertEqual(fixture['calls'], 1)
        self.assertFalse(fixture['server'].cleanup_complete)
        row = app.store.get(item.invocation_id)
        effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
        lease = fixture['lease']
        self.assertEqual(effect.state, 'indeterminate')
        self.assertEqual(effect.name, 'agent.runtime')
        self.assertEqual(effect.request, {'invocation_id': item.invocation_id})
        self.assertEqual(effect.execution_id, row['command']['execution_id'])
        self.assertEqual((effect.execution_id, effect.lease_id, effect.attempt, effect.fence),
                         (lease.execution_id, lease.lease_id, lease.attempt, lease.fence))
        self.assertIsNone(effect.committed_at)
        if diagnostic_interrupt:
            self.assertTrue(fixture['diagnostic_entered'])
            self.assertIs(fixture['cleanup_error'].diagnostic_error, sentinel)
            self.assertEqual(fixture['cleanup_error'].body_failure_kind, 'prelaunch')
        else:
            self.assertTrue(any(detail.get('body_failure_kind') == 'prelaunch'
                                for detail in app.store.diagnostics(item.invocation_id)))
        self.assertEqual(effect.response['exception_type'], 'ToolCleanupUnknownError')
        self.assertEqual(effect.response['message'], 'effect call raised; exception message unavailable')
        self.assertNotIn('synthetic-operation', effect.response['message'])
        self.assertNotIn('private diagnostic sentinel', effect.response['message'])
