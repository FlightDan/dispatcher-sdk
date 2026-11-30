"""No Agent is admitted without its required completion settlement storage."""
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec


class SettlementStartupTests(unittest.TestCase):
    def test_missing_completion_store_rejects_app_before_admission(self):
        calls = []
        class Adapter:
            def execute(self, request, context):
                calls.append(request.invocation_id)
                raise AssertionError('no Agent execution is authorized')
        spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'synthetic/model'}})
        app = None
        directory = tempfile.mkdtemp(prefix='agent-settlement-startup-')
        cleanup_confirmed = False
        try:
            with patch('dispatcher_sdk.execution_kernel.runtime.SettlementJournal.__init__',
                       side_effect=TimeoutError('injected settlement initialization failure')):
                with self.assertRaisesRegex(RuntimeError, 'completion settlement storage') as raised:
                    app = AgentApp(spec, state_dir=directory, adapter=Adapter())
            self.assertIsNone(raised.exception.__cause__, 'initialization cleanup was unconfirmed')
            self.assertEqual(calls, [])
            # Same-directory reopening proves the failed constructor released
            # its host lock and left storage usable before we remove evidence.
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as reopened:
                self.assertEqual(reopened.store.pending(), [])
            self.assertEqual(calls, [])
            cleanup_confirmed = True
        finally:
            primary = sys.exc_info()[1]
            close_error = None
            if app is not None:
                try:
                    app.close()
                except BaseException as error:
                    close_error = error
                    cleanup_confirmed = False
            if cleanup_confirmed:
                shutil.rmtree(directory)
            else:
                try:
                    print('retained_settlement_startup_state=' + directory, file=sys.stderr)
                except Exception:
                    pass
            if close_error is not None:
                if primary is None or (not isinstance(close_error, Exception) and isinstance(primary, Exception)):
                    raise close_error
                primary.fixture_close_error = close_error
