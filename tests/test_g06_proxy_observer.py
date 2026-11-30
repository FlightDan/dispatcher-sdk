"""Verifier hook tests with fake responses; no network or model calls."""
import threading
import unittest
import http.client
import io
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts.g06_native_identity_observer import NativeIdentityObserver
from scripts.g06_proxy_observer import ProxyObservation, instrumented_proxy
from scripts import verify_agent_groups_negatives_native as verifier


BODY = b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"secret"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'


class FakeResponse:
    status = 200
    def __init__(self, reads):
        self.reads = iter(reads)
    def getheader(self, name):
        return 'text/event-stream'
    def read1(self, size):
        value = next(self.reads)
        if isinstance(value, BaseException):
            raise value
        return value


class ProxyObserverTests(unittest.TestCase):
    def setUp(self):
        self.identity = {'invocation_id': 'a' * 32, 'execution_id': 'agent:' + 'a' * 32,
                         'lease_id': 'b' * 32, 'attempt': 1, 'fence': 2,
                         'effect_id': 'runtime:' + 'a' * 32, 'deadline': 1000,
                         'operation_id': 'c' * 32}
        context = SimpleNamespace(prepare_native=lambda: dict(self.identity, capability='secret'),
                                  authorize_native=lambda _: None)
        self.owner = NativeIdentityObserver(context, self.identity['invocation_id'])
        self.owner.prepare_native()
        self.owner.authorize_native(self.identity['operation_id'])
        self.observer = ProxyObservation(self.owner)
        self.proxy = SimpleNamespace(cleanup_complete=True)
        self.observer.bind(self.proxy)
        self.receipt = dict(self.identity, tree_cleanup='confirmed')

    def acquire(self, response):
        return self.observer.acquire(self.proxy, lambda _: response, None)

    def test_complete_requires_exact_receipt_and_proxy_cleanup(self):
        response = self.acquire(FakeResponse([BODY, b'']))
        self.assertEqual(response.read1(65536), BODY)
        self.assertEqual(response.read1(65536), b'')
        facts = self.observer.snapshot(self.receipt)
        self.assertTrue(facts['operation_has_model_response'])
        response_fact = facts['diagnostic']['responses'][0]
        self.assertTrue(response_fact['identity_matches'])
        self.assertEqual(response_fact['active_reads'], 0)
        self.assertTrue(response_fact['complete_model_response'])
        self.assertTrue(response_fact['stream']['eof_observed'])
        self.assertFalse(response_fact['stream']['parse_failed'])
        self.assertTrue(facts['diagnostic']['receipt_matches'])
        self.assertFalse(facts['diagnostic']['recording_lost'])
        self.assertNotIn('secret', repr(facts))
        for key in self.identity:
            with self.subTest(key=key):
                self.assertFalse(self.observer.snapshot(dict(self.receipt, **{key: 'wrong'}))
                                 ['operation_has_model_response'])
        self.proxy.cleanup_complete = False
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_complete_response_with_separate_incomplete_response(self):
        incomplete = self.acquire(FakeResponse([BODY]))
        incomplete.read1(65536)
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])
        complete = self.acquire(FakeResponse([BODY, b'']))
        complete.read1(65536)
        complete.read1(65536)
        facts = self.observer.snapshot(self.receipt)
        self.assertTrue(facts['operation_has_model_response'])
        self.assertEqual([r['complete_model_response'] for r in facts['diagnostic']['responses']],
                         [False, True])
        self.assertEqual(facts['response_requirement'],
                         'at_least_one_complete_response_per_exact_operation')
        self.observer._responses[0]['active'] = 1
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])
        self.observer._responses[0]['active'] = 0
        self.observer._responses[0]['identity'] = {}
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_late_read_and_incomplete_stream_are_unknown(self):
        entered, release = threading.Event(), threading.Event()
        class SlowResponse(FakeResponse):
            def read1(self, size):
                entered.set()
                release.wait(2)
                return BODY
        response = self.acquire(SlowResponse([]))
        thread = threading.Thread(target=lambda: response.read1(65536))
        thread.start()
        self.assertTrue(entered.wait(1))
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])
        release.set()
        thread.join(1)
        self.assertFalse(thread.is_alive())
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_acquisition_and_read_failure_preserve_original_exception(self):
        for stage in ('acquire', 'read'):
            with self.subTest(stage=stage):
                self.setUp()
                error = OSError('private error')
                def fail(_):
                    raise error
                with self.assertRaises(OSError) as caught:
                    if stage == 'acquire':
                        self.observer.acquire(self.proxy, fail, None)
                    else:
                        self.acquire(FakeResponse([error])).read1(1)
                self.assertIs(caught.exception, error)
                self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_unbound_or_unauthorized_and_multiple_proxy_fail_closed(self):
        self.observer.bind(SimpleNamespace(cleanup_complete=True))
        response = self.acquire(FakeResponse([BODY, b'']))
        response.read1(1)
        response.read1(1)
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])
        self.setUp()
        response = self.acquire(FakeResponse([BODY, b'']))
        with patch('scripts.g06_proxy_observer.ChatSSEObservation.feed', side_effect=ValueError('private')):
            self.assertEqual(response.read1(1), BODY)
        self.assertEqual(response.read1(1), b'')
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_unauthorized_identity_and_recorder_failure_fail_closed(self):
        self.owner = NativeIdentityObserver(SimpleNamespace(), self.identity['invocation_id'])
        self.observer = ProxyObservation(self.owner)
        self.observer.bind(self.proxy)
        response = self.acquire(FakeResponse([BODY, b'']))
        response.read1(1)
        response.read1(1)
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_response_limit_retains_no_extra_streams(self):
        self.observer.MAX_RESPONSES = 1
        first = self.acquire(FakeResponse([BODY, b'']))
        first.read1(1)
        first.read1(1)
        second = FakeResponse([BODY, b''])
        self.assertIs(self.acquire(second), second)
        self.assertEqual(second.read1(1), BODY)
        facts = self.observer.snapshot(self.receipt)
        self.assertEqual(facts['response_count'], 1)
        self.assertFalse(facts['operation_has_model_response'])

    def test_contended_recorder_never_waits_on_read_and_fails_closed(self):
        response = self.acquire(FakeResponse([BODY, b'']))
        self.assertTrue(self.observer._lock.acquire(blocking=False))
        try:
            self.assertEqual(response.read1(1), BODY)
        finally:
            self.observer._lock.release()
        self.assertEqual(response.read1(1), b'')
        self.assertFalse(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_isolated_interpreter_imports_sibling_helpers(self):
        helper = Path(__file__).resolve().parents[1] / 'scripts' / 'g06_proxy_observer.py'
        code = ('import importlib.util, sys; '
                's=importlib.util.spec_from_file_location("g06",sys.argv[1]); '
                'm=importlib.util.module_from_spec(s); s.loader.exec_module(m); '
                'assert m.ChatSSEObservation and m.FIELDS')
        result = subprocess.run([sys.executable, '-I', '-c', code, str(helper)],
                                capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr.decode())

    def test_subclass_delegates_acquisition(self):
        response = FakeResponse([BODY, b''])
        class Base:
            cleanup_complete = True
            def __init__(self, *args, **kwargs):
                pass
            def _get_owned_response(self, connection):
                return response
        observation = ProxyObservation(self.owner)
        context = self.owner
        context._g06_proxy_observation = observation
        proxy = instrumented_proxy(Base)('url', 'key', context, 1000)
        self.assertIs(proxy._get_owned_response(None), response)
        response.read1(1)
        response.read1(1)
        self.assertTrue(observation.snapshot(self.receipt)['operation_has_model_response'])
        wrong = ProxyObservation(self.owner)
        wrong_context = SimpleNamespace(_g06_proxy_observation=wrong)
        proxy = instrumented_proxy(Base)('url', 'key', wrong_context, 1000)
        self.assertIs(proxy._get_owned_response(None), response)
        self.assertFalse(wrong.snapshot(self.receipt)['operation_has_model_response'])

    def test_actual_http_response_read1_can_be_observed_without_network(self):
        wire = (b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: '
                + str(len(BODY)).encode() + b'\r\n\r\n' + BODY)
        class Socket:
            def makefile(self, *args, **kwargs):
                return io.BytesIO(wire)
        response = http.client.HTTPResponse(Socket())
        response.begin()
        self.assertIs(self.acquire(response), response)
        self.assertEqual(response.read1(65536), BODY)
        self.assertEqual(response.read1(65536), b'')
        self.assertTrue(self.observer.snapshot(self.receipt)['operation_has_model_response'])

    def test_verifier_hook_reconciles_all_invocations_and_restores_proxy(self):
        class Base:
            cleanup_complete = True
            def __init__(self, *args, **kwargs):
                pass
            def _get_owned_response(self, connection):
                return FakeResponse([BODY, b''])
        module = SimpleNamespace(MeteredProxy=Base)
        class Adapter:
            def execute(self, request, context):
                operation = context.prepare_native()
                proxy = module.MeteredProxy('url', 'key', context, 1000)
                context.authorize_native(operation['operation_id'])
                response = proxy._get_owned_response(None)
                self.assert_same(response.read1(65536), BODY)
                self.assert_same(response.read1(65536), b'')
                return 'success'
            assert_same = staticmethod(self.assertEqual)
        entries = []
        with verifier.verifier_provider_hook(module) as tracker:
            adapter = verifier.ObservedAdapter(Adapter())
            for letter in ('a', 'd'):
                identity = dict(self.identity, invocation_id=letter * 32,
                                execution_id='agent:' + letter * 32,
                                effect_id='runtime:' + letter * 32,
                                operation_id=letter * 32)
                context = SimpleNamespace(prepare_native=lambda i=identity: dict(i, capability='private'),
                                          authorize_native=lambda _: None)
                self.assertEqual(adapter.execute(SimpleNamespace(invocation_id=letter * 32), context), 'success')
                entries.append({'invocation_id': letter * 32, 'entered': True, 'valid': True, 'count': 1,
                                'operations': [{'operation': dict(identity, state='cleaned'),
                                                'receipt': dict(identity, tree_cleanup='confirmed')}]})
            native = {'all_valid': True, 'operations': entries}
            facts = verifier.finalize_provider_response(adapter, {'native': native})
            self.assertTrue(facts['all_entered_operations_have_model_response'])
            self.assertEqual(len(facts['operations']), 2)
            self.assertNotIn('secret', repr(facts))
            self.assertFalse(tracker.snapshot({'all_valid': False, 'operations': entries})
                             ['all_entered_operations_have_model_response'])
            entries[1]['operations'][0]['receipt']['lease_id'] = 'f' * 32
            self.assertFalse(tracker.snapshot(native)['all_entered_operations_have_model_response'])
            entries[1]['count'] = 2
            self.assertFalse(tracker.snapshot(native)['all_entered_operations_have_model_response'])
            self.assertFalse(tracker.snapshot({'all_valid': True, 'operations': entries[:1]})
                             ['all_entered_operations_have_model_response'])
        self.assertIs(module.MeteredProxy, Base)
        self.assertIsNone(verifier._PROVIDER_TRACKER)

    def test_hook_restores_after_exception(self):
        class Base:
            pass
        module = SimpleNamespace(MeteredProxy=Base)
        error = KeyboardInterrupt('stop')
        with self.assertRaises(KeyboardInterrupt) as caught:
            with verifier.verifier_provider_hook(module):
                raise error
        self.assertIs(caught.exception, error)
        self.assertIs(module.MeteredProxy, Base)
        self.assertIsNone(verifier._PROVIDER_TRACKER)


if __name__ == '__main__':
    unittest.main()
