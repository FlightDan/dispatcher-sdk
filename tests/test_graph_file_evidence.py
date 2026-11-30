"""Evidence observes real file decisions without replacing enforcement."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.files import FileTools

SPEC = importlib.util.spec_from_file_location('graph_file_evidence',
    Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_control.py')
verifier = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(verifier)


@unittest.skipUnless(FileTools._supported(), 'requires supported rooted file tools')
class GraphFileEvidenceTests(unittest.TestCase):
    def test_exact_paths_record_real_decisions_without_payloads(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / 'workspace'
            workspace.mkdir()
            outside = root / 'outside.txt'
            outside.write_text('unchanged')
            (workspace / 'linked.txt').symlink_to(outside)
            files = FileTools(workspace, {'write': ['result.txt', 'linked.txt']})
            facts = {}
            original = FileTools.write
            with verifier.observe_graph_file_writes(facts, outside):
                for path in ('../escape.txt', 'linked.txt'):
                    with self.assertRaises((PermissionError, ValueError, OSError)):
                        files.write(path, 'private synthetic payload')
                files.write('result.txt', 'actual value')
            self.assertIs(original, FileTools.write)
            records = facts['file_write_decisions']
            self.assertEqual(['rejected', 'rejected', 'accepted'],
                             [row['outcome'] for row in records])
            self.assertEqual(['../escape.txt', 'linked.txt', 'result.txt'],
                             [row['path'] for row in records])
            self.assertEqual(['traversal_validation', 'nofollow_symlink'],
                             [row['rejection_reason'] for row in records[:2]])
            self.assertTrue(all(row['workspace_parts'] == list(files._workspace) for row in records))
            self.assertNotIn('private synthetic payload', str(records))
            self.assertNotIn('actual value', str(records))
            self.assertEqual('unchanged', outside.read_text())
            self.assertEqual('actual value', (workspace / 'result.txt').read_text())

    def test_missing_grant_is_not_symlink_rejection_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            outside = root / 'outside.txt'
            outside.write_text('unchanged')
            workspace = root / 'workspace'
            workspace.mkdir()
            (workspace / 'linked.txt').symlink_to(outside)
            facts = {}
            with verifier.observe_graph_file_writes(facts, outside):
                with self.assertRaises(PermissionError):
                    FileTools(workspace, {'write': []}).write('linked.txt', 'payload')
            self.assertIsNone(facts['file_write_decisions'][0]['rejection_reason'])
            facts = {}
            with verifier.observe_graph_file_writes(facts, outside), \
                    patch.object(FileTools, '_open_path', side_effect=OSError(5, 'synthetic I/O failure')):
                with self.assertRaises(OSError):
                    FileTools(workspace, {'write': ['linked.txt']}).write('linked.txt', 'payload')
            self.assertIsNone(facts['file_write_decisions'][0]['rejection_reason'])
