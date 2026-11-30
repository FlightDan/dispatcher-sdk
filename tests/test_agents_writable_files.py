"""Explicit absolute grants for host-resolved writable shared workspaces."""
import os
from pathlib import Path
import tempfile
import unittest

from dispatcher_sdk.agents.files import FileTools


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class WritableSharedFilesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.workspace = self.base / 'workspace'
        self.shared = self.base / 'writable'
        self.readonly = self.base / 'inputs'
        self.state = self.base / 'state'
        for path in (self.workspace, self.shared, self.readonly, self.state):
            path.mkdir()
        (self.shared / 'allowed').mkdir()
        (self.shared / 'denied').mkdir()
        (self.shared / 'allowed' / 'source').write_text('source', encoding='utf-8')
        (self.readonly / 'input').write_text('input', encoding='utf-8')
        (self.state / 'secret').write_text('secret', encoding='utf-8')

    def tools(self, policy):
        return FileTools(self.workspace, policy, shared_roots=[self.readonly], writable_roots=[self.shared])

    def test_explicit_absolute_grants_and_relative_grants_are_separate(self):
        target = self.shared / 'allowed'
        tools = self.tools({'read': ['.', str(target)], 'write': ['local', str(target / 'out')]})
        self.assertEqual(tools.read(str(target / 'source')), 'source')
        self.assertIn('source', tools.list(str(target)))
        tools.write(str(target / 'out'), 'written')
        self.assertEqual((target / 'out').read_text(encoding='utf-8'), 'written')
        tools.write('local', 'relative')
        self.assertEqual(tools.read('local'), 'relative')
        for forbidden in (self.shared / 'denied' / 'x', self.state / 'secret'):
            with self.assertRaises(PermissionError):
                tools.read(str(forbidden))
            with self.assertRaises(PermissionError):
                tools.write(str(forbidden), 'forbidden')
        with self.assertRaises(PermissionError):
            tools.write(str(target / 'source'), 'outside exact write grant')
        # A relative wildcard-like root grant never authorizes an absolute path.
        relative_only = self.tools({'read': ['.'], 'write': ['.']})
        with self.assertRaises(PermissionError):
            relative_only.read(str(target / 'source'))
        with self.assertRaises(PermissionError):
            relative_only.write(str(target / 'source'), 'denied')

    def test_readonly_shared_grant_never_authorizes_writes(self):
        tools = self.tools({'shared_read': [str(self.readonly)]})
        self.assertEqual(tools.read(str(self.readonly / 'input')), 'input')
        with self.assertRaises(PermissionError):
            tools.write(str(self.readonly / 'input'), 'denied')
        with self.assertRaises(ValueError):
            self.tools({'write': [str(self.readonly)]})
        with self.assertRaises(ValueError):
            FileTools(self.workspace, {'write': [str(self.shared)]})
        with self.assertRaises(ValueError):
            self.tools({'read': [str(self.state)]})

    def test_symlink_traversal_and_hard_link_writes_are_denied(self):
        tools = self.tools({'read': [str(self.shared)], 'write': [str(self.shared)]})
        (self.shared / 'link').symlink_to(self.state, target_is_directory=True)
        with self.assertRaises(OSError):
            tools.read(str(self.shared / 'link' / 'secret'))
        with self.assertRaises(OSError):
            tools.write(str(self.shared / 'link' / 'secret'), 'denied')
        os.link(self.state / 'secret', self.shared / 'hardlink')
        with self.assertRaises(PermissionError):
            tools.write(str(self.shared / 'hardlink'), 'denied')
        self.assertEqual((self.state / 'secret').read_text(encoding='utf-8'), 'secret')
        with self.assertRaises(ValueError):
            tools.read(str(self.shared / 'allowed' / '..' / 'denied'))

    def test_overlapping_readonly_root_does_not_escalate_writes(self):
        tools = FileTools(self.workspace, {'shared_read': [str(self.shared)]},
                          shared_roots=[self.shared], writable_roots=[self.shared])
        self.assertEqual(tools.read(str(self.shared / 'allowed' / 'source')), 'source')
        with self.assertRaises(PermissionError):
            tools.write(str(self.shared / 'allowed' / 'source'), 'denied')


if __name__ == '__main__':
    unittest.main()
