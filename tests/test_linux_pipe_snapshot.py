"""Tests for bounded Linux-only read-only pipe holder diagnostics."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from tests._linux_pipe_snapshot import _identity, snapshot_pipe_writers


@unittest.skipUnless(sys.platform.startswith('linux') and Path('/proc/self/fd').is_dir(),
                     'requires Linux procfs')
class LinuxPipeSnapshotTests(unittest.TestCase):
    def test_real_writer_read_end_and_closed_pipe(self):
        read_fd, write_fd = os.pipe()
        inode = os.fstat(write_fd).st_ino
        children = []
        try:
            for inherited in (write_fd, read_fd):
                child = subprocess.Popen(
                    [sys.executable, '-c', 'import sys; print("ready", flush=True); sys.stdin.buffer.read(1)'],
                    stdin=subprocess.PIPE, pass_fds=(inherited,), stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL)
                children.append(child)
                self.assertEqual(child.stdout.readline(), b'ready\n')
            identities = [(p.pid, _identity(Path('/proc') / str(p.pid))[1]) for p in children]
            result = snapshot_pipe_writers(identities, [inode], max_pids=2, max_fds=100, max_inodes=1)
            self.assertFalse(result['incomplete'], result)
            self.assertEqual({row['pid'] for row in result['writers']}, {children[0].pid})
            self.assertEqual(result['writers'][0]['pipe_inode'], inode)
            for child in children:
                child.communicate(b'x', timeout=5)
                self.assertEqual(child.returncode, 0)
            result = snapshot_pipe_writers(identities, [inode], max_pids=2, max_fds=100, max_inodes=1)
            self.assertTrue(result['incomplete'])
            self.assertEqual(result['writers'], [])
        finally:
            os.close(read_fd)
            os.close(write_fd)
            for child in children:
                if child.poll() is None:
                    child.communicate(b'x', timeout=5)

    def test_closed_child_descriptor_is_not_a_writer(self):
        read_fd, write_fd = os.pipe()
        child = None
        try:
            inode = os.fstat(write_fd).st_ino
            code = 'import os,sys; os.close(int(sys.argv[1])); print("ready",flush=True); sys.stdin.buffer.read(1)'
            child = subprocess.Popen([sys.executable, '-c', code, str(write_fd)],
                pass_fds=(write_fd,), stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            self.assertEqual(child.stdout.readline(), b'ready\n')
            start = _identity(Path('/proc') / str(child.pid))[1]
            result = snapshot_pipe_writers([(child.pid, start)], [inode], max_pids=1, max_fds=100, max_inodes=1)
            self.assertFalse(result['incomplete'], result)
            self.assertEqual(result['writers'], [])
        finally:
            if child is not None:
                child.communicate(b'x', timeout=5)
            os.close(read_fd)
            os.close(write_fd)

    def test_bounded_scans_and_invalid_selection(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            proc = root / '10'
            (proc / 'fd').mkdir(parents=True)
            (proc / 'fdinfo').mkdir()
            # stat fields 4 through 22; starttime is field 22.
            (proc / 'stat').write_text('10 (x) S 1 ' + '0 ' * 17 + '42 0', encoding='utf-8')
            for fd in range(2):
                (proc / 'fd' / str(fd)).symlink_to('pipe:[123]')
                (proc / 'fdinfo' / str(fd)).write_text('flags:\t01\n', encoding='ascii')
            result = snapshot_pipe_writers([(10, 42), (11, 42)], [123], max_pids=1, max_fds=1, max_inodes=1, proc_root=root)
            self.assertTrue(result['incomplete'])
            self.assertIn('fd_limit', result['unknown'])
            self.assertIn('pid_limit', result['unknown'])
            self.assertEqual(len(result['writers']), 1)
            result = snapshot_pipe_writers([(0, 42), (10, 42), (10, 42)], [123], max_pids=3, max_fds=10, max_inodes=1, proc_root=root)
            self.assertIn('invalid_pid_selection', result['unknown'])

    def test_inaccessible_and_malformed_data_are_unknown(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            proc = root / '10'
            (proc / 'fd').mkdir(parents=True)
            (proc / 'fdinfo').mkdir()
            (proc / 'stat').write_text('malformed secret', encoding='utf-8')
            result = snapshot_pipe_writers([(10, 42), (11, 42)], [123], max_pids=2, max_fds=5, max_inodes=1, proc_root=root)
            self.assertTrue(result['incomplete'])
            self.assertNotIn('secret', repr(result))
            (proc / 'stat').write_text('10 (x) S 1 ' + '0 ' * 17 + '42 0', encoding='utf-8')
            (proc / 'fd' / '3').symlink_to('pipe:[123]')
            (proc / 'fdinfo' / '3').write_text('flags: broken\n', encoding='ascii')
            result = snapshot_pipe_writers([(10, 42)], [123], max_pids=1, max_fds=5, max_inodes=1, proc_root=root)
            self.assertEqual(result['writers'], [])
            self.assertIn('fd_unavailable', result['unknown'])
            with mock.patch('tests._linux_pipe_snapshot.os.scandir', side_effect=PermissionError):
                result = snapshot_pipe_writers([(10, 42)], [123], max_pids=1, max_fds=5, max_inodes=1, proc_root=root)
            self.assertIn('process_unavailable', result['unknown'])

    def test_identity_reuse_flags_bounds_and_aba(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            proc = root / '10'
            (proc / 'fd').mkdir(parents=True)
            (proc / 'fdinfo').mkdir()
            (proc / 'stat').write_text('10 (x) S 1 ' + '0 ' * 17 + '42 0', encoding='utf-8')
            (proc / 'fd' / '3').symlink_to('pipe:[123]')
            info = proc / 'fdinfo' / '3'
            info.write_text('flags: 01\n', encoding='ascii')

            def inspect(processes, inodes=(123,)):
                return snapshot_pipe_writers(processes, inodes, max_pids=2, max_fds=5,
                                             max_inodes=1, proc_root=root)

            self.assertIn('invalid_pid_selection', inspect([(10, None)])['unknown'])
            result = inspect([(10, 41)])
            self.assertEqual(result['writers'], [])
            self.assertIn('process_changed', result['unknown'])
            with mock.patch('tests._linux_pipe_snapshot._identity', side_effect=[(1, 42, 'S'), (1, 43, 'S')]):
                result = inspect([(10, 42)])
            self.assertEqual(result['writers'], [])
            self.assertIn('process_changed', result['unknown'])
            for flags in ('-1', '+1', '08', '', '0o1'):
                info.write_text(f'flags: {flags}\n', encoding='ascii')
                result = inspect([(10, 42)])
                self.assertEqual(result['writers'], [])
                self.assertIn('fd_unavailable', result['unknown'])
            with self.assertRaisesRegex(ValueError, 'identity limit'):
                inspect([(10, 42)], iter((123, 124)))

            # Identical link observations cannot detect same-inode descriptor ABA.
            info.write_text('flags: 01\n', encoding='ascii')
            with mock.patch('tests._linux_pipe_snapshot.os.readlink', side_effect=['pipe:[123]', 'pipe:[123]']):
                result = inspect([(10, 42)])
            self.assertEqual(len(result['writers']), 1)
            self.assertFalse(result['incomplete'])


if __name__ == '__main__':
    unittest.main()
