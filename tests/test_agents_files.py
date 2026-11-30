import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.files import FileTools


class FileToolsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.workspace = self.root / 'workspace'
        self.shared = self.root / 'shared'
        self.outside = self.root / 'outside'
        for directory in (self.workspace, self.shared, self.outside):
            directory.mkdir()
        if not FileTools._supported():
            self.skipTest('Linux openat2 unavailable')

    def tools(self, **policy):
        return FileTools(self.workspace, policy, shared_roots=[self.shared])

    def test_grants_and_shared_roots(self):
        (self.workspace / 'dir').mkdir()
        (self.workspace / 'dir' / 'a').write_text('hello', encoding='utf-8')
        (self.shared / 'input').write_text('shared', encoding='utf-8')
        tool = self.tools(write=['dir'], shared_read=[str(self.shared / 'input')])
        self.assertEqual(tool.read('dir/a'), 'hello')
        self.assertEqual(tool.list('dir'), ['a'])
        self.assertEqual(tool.read(str(self.shared / 'input')), 'shared')
        self.assertEqual(tool.write('dir/a', 'changed')['bytes_written'], 7)
        self.assertEqual(tool.read('dir/a'), 'changed')
        self.assertEqual(tool.write('dir/new', 'new')['bytes_written'], 3)
        with self.assertRaises(FileNotFoundError):
            tool.write('dir/missing/new', 'x')
        for action in (lambda: tool.read('other'), lambda: tool.write(str(self.shared / 'input'), 'bad'),
                       lambda: tool.read(str(self.outside / 'secret'))):
            with self.assertRaises(PermissionError):
                action()
        for path in ('../outside/secret', 'dir/../secret', '/etc/passwd'):
            with self.assertRaises((ValueError, PermissionError)):
                tool.read(path)
        with self.assertRaises(ValueError):
            self.tools(shared_read=[str(self.outside)])

    def test_default_deny_and_strict_fail_closed(self):
        tool = self.tools()
        for action in (lambda: tool.read('a'), lambda: tool.write('a', 'x'), lambda: tool.list()):
            with self.assertRaises(PermissionError):
                action()
        strict = self.tools(mode='strict', read=['.'])
        self.assertFalse(strict.capabilities()['strict_backend'])
        self.assertTrue(tool.capabilities()['write'])
        self.assertFalse(tool.capabilities()['atomic_write'])
        with self.assertRaises(NotImplementedError):
            strict.list()
        with patch.object(FileTools, '_supported', return_value=False):
            with self.assertRaises(NotImplementedError):
                tool.read('a')

    def test_symlinks_never_followed(self):
        (self.outside / 'secret').write_text('secret', encoding='utf-8')
        (self.workspace / 'link').symlink_to(self.outside, target_is_directory=True)
        (self.workspace / 'filelink').symlink_to(self.outside / 'secret')
        tool = self.tools(read=['.'], write=['.'])
        for action in (lambda: tool.read('link/secret'), lambda: tool.list('link'),
                       lambda: tool.read('filelink')):
            with self.assertRaises(OSError):
                action()
        with self.assertRaises(OSError):
            tool.write('filelink', 'x')
        with self.assertRaises(OSError):
            tool.write('link/secret', 'x')
        self.assertEqual((self.outside / 'secret').read_text(), 'secret')

    def test_write_rejects_hard_link(self):
        target = self.outside / 'secret'
        target.write_text('outside', encoding='utf-8')
        os.link(target, self.workspace / 'linked')
        with self.assertRaises(PermissionError):
            self.tools(write=['linked']).write('linked', 'changed')
        self.assertEqual(target.read_text(), 'outside')

    def test_concurrent_directory_symlink_swap_does_not_read_outside(self):
        directory = self.workspace / 'dir'
        held = self.workspace / 'held'
        directory.mkdir()
        (directory / 'file').write_text('inside', encoding='utf-8')
        (self.outside / 'file').write_text('outside', encoding='utf-8')
        tool = self.tools(read=['dir'], write=['dir'])
        stop = threading.Event()
        errors = []

        def swap():
            try:
                while not stop.is_set():
                    directory.rename(held)
                    directory.symlink_to(self.outside, target_is_directory=True)
                    directory.unlink()
                    held.rename(directory)
            except BaseException as exc:
                errors.append(exc)

        worker = threading.Thread(target=swap)
        worker.start()
        try:
            for _ in range(500):
                try:
                    self.assertIn(tool.read('dir/file'), ('inside', 'changed'))
                    tool.write('dir/file', 'changed')
                except OSError:
                    pass  # Missing path, symlink, or kernel detected rename race.
        finally:
            stop.set()
            worker.join()
        self.assertEqual(errors, [])
        self.assertEqual((self.outside / 'file').read_text(), 'outside')


if __name__ == '__main__':
    unittest.main()
