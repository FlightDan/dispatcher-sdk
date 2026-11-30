"""Exercise the installed-suite runner's optional diagnostics in isolation."""

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from tests import test_execution_kernel_isolated_consumer as isolated_consumer


class IsolatedConsumerDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.runner = isolated_consumer.IsolatedExecutionKernelConsumerTests()

    def test_optional_observer_preserves_output_and_command_evidence(self):
        evidence = self.root / 'evidence'
        result = self.runner._run([sys.executable, '-c', 'print("observed")'],
            cwd=self.root, evidence_directory=evidence, observe_pipes=True)
        self.assertEqual(result.stdout, 'observed\n')
        self.assertEqual((evidence / 'stdout.log').read_text(), result.stdout)
        self.assertEqual(json.loads((evidence / 'command.json').read_text())['returncode'], 0)
        self.assertEqual(len(list(evidence.glob('pipe-diagnostic-*'))), 1)

    def test_observer_setup_failure_runs_the_original_command(self):
        evidence = self.root / 'evidence'
        with patch('tests._subprocess_pipe_diagnostics.PrivateLiveSink', side_effect=OSError('unavailable')):
            result = self.runner._run([sys.executable, '-c', 'print("original")'],
                cwd=self.root, evidence_directory=evidence, observe_pipes=True)
        self.assertEqual(result.stdout, 'original\n')
        self.assertEqual((evidence / 'stdout.log').read_text(), result.stdout)

    def test_timeout_still_reports_and_retains_partial_output(self):
        evidence = self.root / 'evidence'
        code = 'import time; print("before timeout", flush=True); time.sleep(5)'
        with self.assertRaisesRegex(AssertionError, 'command timed out'):
            self.runner._run([sys.executable, '-c', code], cwd=self.root, timeout=.3,
                evidence_directory=evidence, observe_pipes=True)
        self.assertEqual((evidence / 'stdout.log').read_text(), 'before timeout\n')
        self.assertTrue(json.loads((evidence / 'command.json').read_text())['timed_out'])


if __name__ == '__main__':
    unittest.main()
