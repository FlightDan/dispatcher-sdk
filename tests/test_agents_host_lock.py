"""Process-level contract for the Agent host lock."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from dispatcher_sdk.agents._host_lock import acquire_host_lock


class HostLockTests(unittest.TestCase):
    def test_competing_process_and_release(self):
        with tempfile.TemporaryDirectory() as directory:
            fd = acquire_host_lock(directory)
            code = ("import os,sys; from dispatcher_sdk.agents._host_lock import acquire_host_lock; "
                    "fd=acquire_host_lock(sys.argv[1]); os.close(fd)")
            try:
                denied = subprocess.run([sys.executable, '-c', code, directory], capture_output=True, text=True)
                self.assertNotEqual(denied.returncode, 0)
                self.assertIn('another agent host owns this state directory', denied.stderr)
                self.assertFalse(os.get_inheritable(fd))
            finally:
                os.close(fd)
            acquired = subprocess.run([sys.executable, '-c', code, directory], capture_output=True, text=True)
            self.assertEqual(acquired.returncode, 0, acquired.stderr)

    def test_owner_exit_releases_lock_without_descendant_inheriting(self):
        with tempfile.TemporaryDirectory() as directory:
            ready, finish, done = (Path(directory) / name for name in ('ready', 'finish', 'done'))
            code = ("import os,sys,time,subprocess; from pathlib import Path; "
                    "from dispatcher_sdk.agents._host_lock import acquire_host_lock; "
                    "fd=acquire_host_lock(sys.argv[1]); "
                    "subprocess.Popen([sys.executable,'-c',"
                    "'import time; from pathlib import Path; import sys; "
                    "Path(sys.argv[1]).write_text(\"ready\"); "
                    "exec(\"while not Path(sys.argv[2]).exists(): time.sleep(.02)\"); "
                    "Path(sys.argv[3]).write_text(\"done\")',"
                    "sys.argv[2],sys.argv[3],sys.argv[4]],close_fds=False); "
                    "exec('while not Path(sys.argv[2]).exists(): time.sleep(.02)'); os._exit(0)")
            owner = subprocess.Popen([sys.executable, '-c', code, directory, str(ready), str(finish), str(done)])
            try:
                self.assertEqual(owner.wait(timeout=10), 0)
                self.assertTrue(ready.exists())
                fd = acquire_host_lock(directory)
                os.close(fd)
            finally:
                finish.touch()
                until = time.monotonic() + 5
                while ready.exists() and not done.exists() and time.monotonic() < until:
                    time.sleep(.02)
                if ready.exists():
                    self.assertTrue(done.exists(), 'inherited-handle probe did not exit')
                if owner.poll() is None:
                    owner.kill()
                    owner.wait()

    @unittest.skipUnless(os.name == 'nt', 'Windows prevents replacement while a handle is held')
    def test_windows_lock_file_cannot_be_replaced_while_owned(self):
        with tempfile.TemporaryDirectory() as directory:
            fd = acquire_host_lock(directory)
            try:
                with self.assertRaises(OSError):
                    (Path(directory) / 'host.lock').rename(Path(directory) / 'old.lock')
            finally:
                os.close(fd)

    def test_final_symlink_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / 'target'
            target.touch()
            try:
                (Path(directory) / 'host.lock').symlink_to(target)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f'symlink creation unavailable: {type(exc).__name__}')
            with self.assertRaises(OSError):
                acquire_host_lock(directory)


if __name__ == '__main__':
    unittest.main()
