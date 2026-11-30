"""Reasoning variants are host-granted and reach the native protocol."""
import io
import json
import socket
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError
from dispatcher_sdk.agents.runtime import RuntimeRequest


class Context:
    tool_endpoint = None
    tool_token = None
    def cancelled(self): return False
    def prepare_native(self): return {'operation_id': 'operation'}
    def authorize_native(self, operation_id): pass
    def complete_native(self, operation_id): pass
    def bind_session(self, session_id): pass


def config():
    return {'provider': {'npm': '@ai-sdk/openai-compatible',
        'options': {'baseURL': 'https://example.invalid/v1', 'apiKey': 'provider-secret'},
        'models': {'model': {'name': 'model', 'variants': {
            'deep': {'reasoningEffort': 'high'},
            'other': {'reasoningEffort': 'low'}}}}}}


def request(path, variant):
    return RuntimeRequest('inv', 'agent', {'runtime': {'model': 'provider/model', 'reasoning': variant},
        'tools': {}}, 'PROMPT', {}, path, path / 'state', None, time.time() + 20)


class FakeSocket:
    def fileno(self): return 123
    def close(self): pass
    def settimeout(self, timeout): pass
    def bind(self, address): pass
    def listen(self, backlog): pass
    def getsockname(self): return ("127.0.0.1", 12345)


class AdapterSocket:
    def __getattr__(self, name):
        if name == "socketpair":
            return lambda: (FakeSocket(), FakeSocket())
        if name == "socket":
            return lambda *args, **kwargs: FakeSocket()
        return getattr(socket, name)


class ReasoningTests(unittest.TestCase):
    def test_revision_required_and_configuration_is_defensively_copied(self):
        data = config()
        with self.assertRaises(OpenCodeConfigurationError):
            OpenCodeAdapter(provider_config=data)
        adapter = OpenCodeAdapter(provider_config=data, host_tools_revision='runtime-v1')
        data['provider']['models']['model']['variants']['deep']['reasoningEffort'] = 'changed'
        self.assertEqual(adapter._model_variant({'runtime': {'model': 'provider/model', 'reasoning': 'deep'}}),
                         ('deep', {'reasoningEffort': 'high'}))
        self.assertNotIn('variant-secret', repr(adapter.capabilities()))

    def test_unknown_malformed_and_untrusted_variants_fail_before_proxy(self):
        cases = [
            ({'runtime': {'model': 'provider/model', 'reasoning': 'absent'}}, config()),
            ({'runtime': {'model': 'provider/other', 'reasoning': 'deep'}}, config()),
            ({'runtime': {'model': 'provider/model', 'reasoning': ''}}, config()),
            ({'runtime': {'model': 'provider/model', 'reasoning': 1}}, config()),
            ({'runtime': {'model': 'provider/model', 'reasoning': 'deep'}}, None),
        ]
        for invalid in ({}, {'disabled': True, 'reasoningEffort': 'high'}, {'value': float('nan')}, {'nested': {1: 'x'}}, {'reasoningEffort': 'invalid'}, {'reasoningEffort': True}, {'reasoningEffort': 'low', 'extra': 'x'}):
            data = config()
            data['provider']['models']['model']['variants']['deep'] = invalid
            cases.append(({'runtime': {'model': 'provider/model', 'reasoning': 'deep'}}, data))
        anthropic = config()
        anthropic['provider']['npm'] = '@ai-sdk/anthropic'
        cases.append(({'runtime': {'model': 'provider/model', 'reasoning': 'deep'}}, anthropic))
        with tempfile.TemporaryDirectory() as directory, patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy, \
             patch('subprocess.Popen') as popen:
            for settings, data in cases:
                with self.subTest(settings=settings, provider_set=data is not None):
                    adapter = OpenCodeAdapter(provider_config=data, host_tools_revision='runtime-v1')
                    with self.assertRaises(OpenCodeConfigurationError):
                        adapter.validate_configuration(settings)
                    bad = request(Path(directory), settings['runtime']['reasoning'])
                    bad.config['runtime']['model'] = settings['runtime']['model']
                    with self.assertRaises(OpenCodeConfigurationError):
                        adapter.execute(bad, Context())
            proxy.assert_not_called()
            popen.assert_not_called()

    def test_protocol_receives_only_selected_variant_and_default_omits_it(self):
        for chosen in ('deep', None):
            with self.subTest(chosen=chosen), tempfile.TemporaryDirectory() as directory:
                captured = {'messages': []}
                proc = MagicMock()
                proc.stdout = io.BytesIO(b'opencode server listening on http://127.0.0.1:12345\n')
                proc.poll.return_value = None
                proxy = MagicMock(base_url='http://127.0.0.1:10000', token='proxy-token')
                def popen(*args, **kwargs):
                    captured['config'] = json.loads(kwargs['env']['OPENCODE_CONFIG_CONTENT'])
                    return proc
                def urlopen(req, timeout):
                    path = req.full_url
                    if path.endswith('/global/health'):
                        payload = {'healthy': True, 'version': 'test'}
                    elif path.endswith('/session'):
                        payload = {'id': 'session'}
                    elif path.endswith('/message'):
                        captured['messages'].append(json.loads(req.data))
                        payload = {'parts': [{'type': 'text', 'text': 'OK'}]}
                    else:
                        raise AssertionError('unexpected HTTP path')
                    response = MagicMock()
                    response.__enter__.return_value = io.BytesIO(json.dumps(payload).encode())
                    return response
                adapter = OpenCodeAdapter(provider_config=config(), host_tools_revision='runtime-v1')
                with patch('shutil.which', return_value='/fake'), \
                     patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=proxy), \
                     patch('dispatcher_sdk.agents.opencode.subprocess.Popen', side_effect=popen), \
                     patch('dispatcher_sdk.agents.opencode.socket', AdapterSocket()), \
                     patch('dispatcher_sdk.agents.opencode._windows_guard_connection', return_value=FakeSocket()), \
                     patch('dispatcher_sdk.agents.opencode._guard_ready'), \
                     patch('dispatcher_sdk.agents.native_guard._send'), \
                     patch('dispatcher_sdk.agents.opencode.urlopen', side_effect=urlopen):
                    result = adapter.execute(request(Path(directory), chosen), Context())
                self.assertEqual(result.output, 'OK')
                model = captured['config']['provider']['provider']['models']['model']
                self.assertEqual(len(captured['messages']), 1)
                if chosen is None:
                    self.assertNotIn('variant', captured['messages'][0])
                    self.assertNotIn('variants', model)
                else:
                    self.assertEqual(captured['messages'][0]['variant'], 'deep')
                    self.assertEqual(model['variants'], {'deep': {'reasoningEffort': 'high'}})
                proxy.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
