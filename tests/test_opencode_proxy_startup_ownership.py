import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch, PropertyMock

from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError, OpenCodePrelaunchError
from dispatcher_sdk.agents.proxy import MeteredProxy, ProxyCleanupUnknownError, _ProxyStartup, _FALLBACK_STARTUPS, _FALLBACK_STARTUPS_LOCK
from dispatcher_sdk.agents.runtime import RuntimeRequest


_RETAINED = []


class Context:
    tool_endpoint = tool_token = None
    def __init__(self):
        self.resources = []
    def cancelled(self):
        return False
    def register_resource_before_acquire(self, owner):
        self.resources.append(owner)


def request(root):
    return RuntimeRequest('inv', 'agent', {'runtime': {'model': 'provider/model'}, 'tools': {}},
                          'prompt', {}, root, root / 'state', None, time.time() + 20)


def adapter(url='https://provider.example/v1'):
    return OpenCodeAdapter(provider_config={'provider': {'npm': '@ai-sdk/openai-compatible',
        'options': {'baseURL': url, 'apiKey': 'fixture-key'}}})


class ProxyStartupOwnershipTests(unittest.TestCase):
    def test_fallback_observation_failure_preserves_body_interrupt_and_owner(self):
        class Legacy:
            tool_endpoint = tool_token = None
            def cancelled(self): return False
        class Proxy:
            def close(self): pass
        body_error = KeyboardInterrupt('body')
        observation_error = RuntimeError('cleanup observation')
        proxy = Proxy()
        with _FALLBACK_STARTUPS_LOCK:
            before = set(_FALLBACK_STARTUPS)
        try:
            with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
                 patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=proxy), \
                 patch.object(OpenCodeAdapter, '_execute_metered', side_effect=body_error), \
                 patch.object(_ProxyStartup, 'cleanup_complete', new_callable=PropertyMock,
                              side_effect=observation_error):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    adapter().execute(request(Path(root)), Legacy())
            self.assertIs(caught.exception, body_error)
            self.assertIs(caught.exception.__cause__.body_error, body_error)
            self.assertIs(caught.exception.__cause__.cleanup_error, observation_error)
            with _FALLBACK_STARTUPS_LOCK:
                self.assertEqual(len(_FALLBACK_STARTUPS - before), 1)
        finally:
            # The fake proxy has no resources; remove only this test's owner.
            with _FALLBACK_STARTUPS_LOCK:
                _FALLBACK_STARTUPS.difference_update(
                    owner for owner in tuple(_FALLBACK_STARTUPS - before) if owner._proxy is proxy)

    def test_execution_and_cleanup_errors_preserve_identity_and_interrupt_priority(self):
        cases = ((OpenCodePrelaunchError('operation', True), RuntimeError('cleanup')),
                 (KeyboardInterrupt('body'), RuntimeError('cleanup')),
                 (RuntimeError('body'), KeyboardInterrupt('cleanup')))
        for body_error, cleanup_error in cases:
            with self.subTest(body=type(body_error).__name__, cleanup=type(cleanup_error).__name__):
                context = Context()
                class Proxy:
                    cleanup_complete = False
                    def close(self):
                        raise cleanup_error
                proxy = Proxy()
                expected = (body_error if not isinstance(body_error, Exception) else
                            cleanup_error if not isinstance(cleanup_error, Exception) else None)
                with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
                     patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=proxy), \
                     patch.object(OpenCodeAdapter, '_execute_metered', side_effect=body_error):
                    with self.assertRaises(BaseException if expected else ProxyCleanupUnknownError) as caught:
                        adapter().execute(request(Path(root)), context)
                if expected is not None:
                    self.assertIs(caught.exception, expected)
                evidence = caught.exception.__cause__
                self.assertIs(evidence.body_error, body_error)
                self.assertIs(evidence.cleanup_error, cleanup_error)
                self.assertEqual(len(context.resources), 1)
                self.assertFalse(context.resources[0].cleanup_complete)

    def test_invalid_configuration_never_registers_or_constructs(self):
        context = Context()
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
             patch('dispatcher_sdk.agents.opencode.MeteredProxy') as construct:
            with self.assertRaises(OpenCodeConfigurationError):
                adapter('invalid').execute(request(Path(root)), context)
        self.assertEqual(context.resources, [])
        construct.assert_not_called()

    def test_real_constructor_return_lost_preserves_attached_owner(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError:
            self.skipTest('loopback unavailable')
        context = Context()
        fixture = {'proxy': None, 'closed': False, 'error': None, 'worker': None}
        _RETAINED.append(fixture)
        def cleanup():
            proxy = fixture['proxy']
            if proxy is None:
                raise RuntimeError('fixture proxy acquisition remains unknown')
            def close():
                try:
                    self.assertIs(context.resources[0]._proxy, proxy)
                    context.resources[0].close()
                    fixture['closed'] = proxy.cleanup_complete
                except BaseException as error:
                    fixture['error'] = error
            worker = threading.Thread(target=close, daemon=True)
            fixture['worker'] = worker
            worker.start()
            worker.join(5)
            if worker.is_alive() or fixture['error'] is not None or not fixture['closed']:
                raise RuntimeError('fixture proxy cleanup unconfirmed') from fixture['error']
            _RETAINED.remove(fixture)
        self.addCleanup(cleanup)
        failure = ValueError('injected return handoff failure')
        def construct(*args, **kwargs):
            self.assertEqual(len(context.resources), 1)
            fixture['proxy'] = MeteredProxy(*args, **kwargs)
            raise failure
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
             patch('dispatcher_sdk.agents.opencode.MeteredProxy', side_effect=construct), \
             patch.object(OpenCodeAdapter, '_execute_metered') as execute:
            with self.assertRaises(ProxyCleanupUnknownError) as raised:
                adapter().execute(request(Path(root)), context)
            self.assertIs(raised.exception.__cause__, failure)
            execute.assert_not_called()
            self.assertFalse(context.resources[0].cleanup_complete)
            self.assertIs(context.resources[0]._proxy, fixture['proxy'])

    def test_fallback_owner_is_removed_only_after_real_close(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError:
            self.skipTest('loopback unavailable')
        class Legacy:
            tool_endpoint = tool_token = None
            def cancelled(self): return False
        with _FALLBACK_STARTUPS_LOCK:
            before = set(_FALLBACK_STARTUPS)
        with tempfile.TemporaryDirectory() as root, patch('shutil.which', return_value='/fake'), \
             patch.object(OpenCodeAdapter, '_execute_metered', return_value='done'):
            self.assertEqual(adapter().execute(request(Path(root)), Legacy()), 'done')
        with _FALLBACK_STARTUPS_LOCK:
            self.assertEqual(set(_FALLBACK_STARTUPS), before)
