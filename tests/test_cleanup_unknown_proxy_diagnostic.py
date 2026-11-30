"""Failure observation must preserve cleanup authority and private data."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import proxy
from scripts import verify_agent_cleanup_unknown_native as verifier


def owner():
    result = SimpleNamespace(_condition=threading.Condition(),
        _closed=True, _server_stopped=True, _accept_pending=False,
        _connection_acquisitions=0, _connection_close_errors={1: OSError('private secret')},
        _thread=None, _shutdown_worker=None,
        context=SimpleNamespace(row={'invocation_id': 'exact-invocation'}))
    for name in ('_io_threads', '_handler_requests', '_requests', '_connections',
                 '_connection_closers', '_connection_close_pending', '_response_acquisitions'):
        setattr(result, name, {})
    return result


class CleanupDiagnosticTests(unittest.TestCase):
    def test_snapshot_preserves_pending_ownership_without_private_messages(self):
        value = owner()
        value._requests = {object()}
        facts = verifier.proxy_cleanup_failure(value, 2.0)
        self.assertEqual(facts['counts']['_requests'], 1)
        self.assertEqual(facts['connection_error_types'], ['OSError'])
        self.assertNotIn('private', json.dumps(facts))
        self.assertEqual(len(value._requests), 1)

    def test_contended_snapshot_returns_without_waiting(self):
        value = owner()
        acquired, release = threading.Event(), threading.Event()
        def hold():
            with value._condition:
                acquired.set()
                release.wait(2)
        thread = threading.Thread(target=hold)
        thread.start()
        try:
            self.assertTrue(acquired.wait(1))
            self.assertEqual(verifier.proxy_cleanup_failure(value, 2)['ownership_snapshot'],
                             'lock_unavailable')
        finally:
            release.set()
            thread.join(1)
        self.assertFalse(thread.is_alive())

    def test_original_failure_propagates_and_records_once(self):
        error = RuntimeError('private secret')
        value = owner()
        with TemporaryDirectory() as directory, patch.object(proxy.MeteredProxy, 'close', side_effect=error):
            verifier.observe_proxy_cleanup(Path(directory))
            for _ in range(2):
                with self.assertRaises(RuntimeError) as caught:
                    proxy.MeteredProxy.close(value)
                self.assertIs(caught.exception, error)
            records = (Path(directory) / 'proxy-cleanup-failures.jsonl').read_text().splitlines()
            self.assertEqual(len(records), 1)
            self.assertEqual(json.loads(records[0])['invocation_id'], 'exact-invocation')
            self.assertNotIn('private', records[0])

    def test_failed_observation_does_not_replace_original_failure(self):
        error = KeyboardInterrupt()
        with TemporaryDirectory() as directory, patch.object(proxy.MeteredProxy, 'close', side_effect=error):
            verifier.observe_proxy_cleanup(Path(directory))
            with patch.object(verifier, 'proxy_cleanup_failure', side_effect=OSError('private')):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    proxy.MeteredProxy.close(owner())
            self.assertIs(caught.exception, error)


if __name__ == '__main__':
    unittest.main()
