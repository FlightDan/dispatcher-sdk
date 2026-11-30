"""Host-declared availability selects a model once, before startup."""
import copy
import io
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError, OpenCodeUnknownResultError
from dispatcher_sdk.agents.runtime import RuntimeRequest
from tests.test_agents_reasoning import AdapterSocket, Context, FakeSocket


def catalog():
    return {'p': {'npm': '@ai-sdk/openai-compatible',
                  'options': {'baseURL': 'https://example.invalid/v1', 'apiKey': 'secret'},
                  'models': {name: {'variants': {'deep': {'reasoningEffort': 'high'}}}
                             for name in ('a', 'b', 'c')}}}


def request(path, session=None):
    return RuntimeRequest('inv', 'role', {'runtime': {'model': 'p/a', 'fallbacks': ['p/b', 'p/c'],
                          'reasoning': 'deep'}, 'tools': {}}, 'prompt', {}, path, path, session, time.time() + 20)


class FallbackTests(unittest.TestCase):
    def test_selection_and_validation_before_proxy(self):
        data = catalog()
        unavailable = ['p/a', 'p/b']
        adapter = OpenCodeAdapter(provider_config=data, host_tools_revision='v1', unavailable_models=unavailable)
        unavailable.clear()
        data['p']['models'].clear()
        with tempfile.TemporaryDirectory() as directory:
            req = request(Path(directory))
            self.assertEqual(adapter._select_model(req.config), 'p/c')
            for change in ('all', 'missing', 'variant', 'auth', 'duplicate', 'invalid_url'):
                bad = catalog()
                disabled = ['p/a', 'p/b', 'p/c'] if change == 'all' else ['p/a']
                if change == 'missing': del bad['p']['models']['c']
                if change == 'variant': bad['p']['models']['c']['variants']['deep'] = {'other': True}
                if change == 'auth': bad['p']['options']['apiKey'] = ''
                if change == 'invalid_url': bad['p']['options']['baseURL'] = 123
                test_adapter = OpenCodeAdapter(provider_config=bad, host_tools_revision='v1', unavailable_models=disabled)
                bad_req = request(Path(directory))
                if change == 'duplicate': bad_req.config['runtime']['fallbacks'].append('p/a')
                with self.subTest(change=change), patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy:
                    with self.assertRaises(OpenCodeConfigurationError): test_adapter.execute(bad_req, Context())
                    proxy.assert_not_called()
        with self.assertRaises(OpenCodeConfigurationError): OpenCodeAdapter(unavailable_models=['p/a'])
        with self.assertRaises(OpenCodeConfigurationError): OpenCodeAdapter(unavailable_models=['p/a', 'p/a'], host_tools_revision='v1')
        with self.assertRaises(OpenCodeConfigurationError): OpenCodeAdapter().validate_configuration(request(Path('/tmp')).config)

    def test_default_and_single_unavailable_model(self):
        config = {'runtime': {'model': 'openai/default', 'fallbacks': [], 'reasoning': None}, 'tools': {}}
        self.assertEqual(OpenCodeAdapter()._select_model(config), 'openai/default')
        adapter = OpenCodeAdapter(host_tools_revision='v1', unavailable_models=['openai/default'])
        with self.assertRaises(OpenCodeConfigurationError):
            adapter.validate_configuration(config)

    def test_selected_only_resume_and_no_retry_after_unknown(self):
        adapter = OpenCodeAdapter(provider_config=catalog(), host_tools_revision='v1', unavailable_models=['p/a'])
        with tempfile.TemporaryDirectory() as directory:
            req = request(Path(directory), 'previous-session')
            original = copy.deepcopy(req.config)
            seen = []
            def launch(r, context, binary, provider, model, proxy, npm):
                seen.append((r.config['runtime']['model'], r.session_id, provider, model, r.deadline))
                raise OpenCodeUnknownResultError('unknown')
            with patch('shutil.which', return_value='/fake'), patch('dispatcher_sdk.agents.opencode.MeteredProxy'), \
                 patch.object(adapter, '_execute_metered', side_effect=launch):
                with self.assertRaises(OpenCodeUnknownResultError): adapter.execute(req, Context())
                with self.assertRaises(OpenCodeUnknownResultError): adapter.execute(req, Context())
            self.assertEqual(seen, [('p/b', 'previous-session', 'p', 'b', req.deadline)] * 2)
            self.assertEqual(req.config, original)

    def test_native_config_contains_only_selected_model(self):
        adapter = OpenCodeAdapter(provider_config=catalog(), host_tools_revision='v1', unavailable_models=['p/a'])
        with tempfile.TemporaryDirectory() as directory:
            proc = MagicMock(stdout=io.BytesIO(b'opencode server listening on http://127.0.0.1:12345\n'))
            proc.poll.return_value = None
            captured = {}
            def popen(*args, **kwargs):
                captured['config'] = json.loads(kwargs['env']['OPENCODE_CONFIG_CONTENT'])
                return proc
            def urlopen(req, timeout):
                if req.full_url.endswith('/global/health'): result = {'healthy': True}
                elif req.full_url.endswith('/message'):
                    captured['message'] = json.loads(req.data)
                    result = {'parts': [{'type': 'text', 'text': 'OK'}]}
                else: raise AssertionError(req.full_url)
                response = MagicMock()
                response.__enter__.return_value = io.BytesIO(json.dumps(result).encode())
                return response
            with patch('shutil.which', return_value='/fake'), \
                 patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=MagicMock(base_url='http://127.0.0.1:1', token='token')), \
                 patch('dispatcher_sdk.agents.opencode.subprocess.Popen', side_effect=popen), \
                 patch('dispatcher_sdk.agents.opencode.socket', AdapterSocket()), \
                 patch('dispatcher_sdk.agents.opencode._windows_guard_connection', return_value=FakeSocket()), \
                 patch('dispatcher_sdk.agents.opencode._guard_ready'), \
                 patch('dispatcher_sdk.agents.native_guard._send'), patch('dispatcher_sdk.agents.opencode.urlopen', side_effect=urlopen):
                result = adapter.execute(request(Path(directory), 'session'), Context())
            self.assertEqual(list(captured['config']['provider']['p']['models']), ['b'])
            self.assertEqual(captured['message']['model'], {'providerID': 'p', 'modelID': 'b'})
            self.assertEqual(result.metadata['selected_model'], 'p/b')
