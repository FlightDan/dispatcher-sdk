"""Normal process exit preserves host cleanup without retaining idle hosts."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest


_RETAINED = []
_COMMON = '''
import time
from pathlib import Path
from dispatcher_sdk.execution_kernel.host import RuntimeHost
class Runtime:
    def run_once(self): pass
    def reap(self): return []
    def close(self):
        time.sleep(.4)
        Path(marker).write_text('close reached marker')
class Bridge:
    def pump(self, **kwargs): return None
    def sweep(self, **kwargs): return None
host = RuntimeHost(Runtime(), Bridge())
'''


class RuntimeHostProcessExitTests(unittest.TestCase):
    def _child(self, code):
        root = Path(tempfile.mkdtemp(prefix='sdk-host-exit-'))
        fixture = {'root': root, 'process': None, 'launch_pending': False, 'files': []}
        _RETAINED.append(fixture)
        marker = root / 'close-marker'
        program = 'marker = ' + repr(str(marker)) + '\n' + textwrap.dedent(_COMMON) + code
        env = dict(os.environ)
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (str(Path(__file__).resolve().parents[1] / 'src'), env.get('PYTHONPATH'))))
        stdout = (root / 'stdout.log').open('w+')
        fixture['files'].append(stdout)
        stderr = (root / 'stderr.log').open('w+')
        fixture['files'].append(stderr)
        fixture['launch_pending'] = True
        process = subprocess.Popen([sys.executable, '-c', program], env=env, stdout=stdout, stderr=stderr,
                                   text=True)
        fixture['process'] = process
        fixture['launch_pending'] = False
        try:
            process.wait(timeout=6)
        except subprocess.TimeoutExpired:
            self.fail('child exit was not observed within six seconds; exact process and evidence retained at ' + str(root))
        stdout.flush()
        stderr.flush()
        stdout.seek(0)
        stderr.seek(0)
        output, errors = stdout.read(), stderr.read()
        self.assertEqual(process.returncode, 0, errors)
        for stream in fixture['files']:
            stream.close()
        fixture['exit_confirmed'] = True
        return output, marker.exists()

    def test_idle_unstarted_host_does_not_hold_process_open(self):
        output, marker_seen = self._child("print('idle', flush=True)\n")
        self.assertEqual(output.strip(), 'idle')
        self.assertFalse(marker_seen)

    def test_prestart_timed_out_cleanup_reaches_close_marker_before_normal_exit(self):
        output, marker_seen = self._child("print(host.stop(timeout=.03), flush=True)\n")
        self.assertEqual(output.strip(), 'False')
        self.assertTrue(marker_seen)

    def test_started_host_timed_out_cleanup_reaches_close_marker_before_normal_exit(self):
        output, marker_seen = self._child("host.start()\nprint(host.stop(timeout=.03), flush=True)\n")
        self.assertEqual(output.strip(), 'False')
        self.assertTrue(marker_seen)

    def test_exit_does_not_wait_for_a_new_close_caller(self):
        code = '''
from dispatcher_sdk.execution_kernel.runtime import _ObservationCleanupPendingError
def pending_close():
    if Path(marker).exists():
        raise AssertionError('unexpected automatic retry')
    Path(marker).write_text('close reached marker')
    raise _ObservationCleanupPendingError('cleanup pending')
host.runtime.close = pending_close
host.start()
print(host.stop(timeout=2), host.stop_report.can_continue_waiting, flush=True)
'''
        output, marker_seen = self._child(code)
        self.assertEqual(output.strip(), 'False True')
        self.assertTrue(marker_seen)

    def test_exit_waits_known_owner_across_delayed_admission_and_late_error(self):
        for enqueue_first in (False, True):
            with self.subTest(enqueue_first=enqueue_first):
                code = '''
import threading
from unittest.mock import patch
from dispatcher_sdk.execution_kernel._host_launcher import HostOwner
original = HostOwner.begin
assert all(owner.ident is not None for owner in host._stop_launcher._owners)
def delayed(owner):
    if ENQUEUE_FIRST:
        original(owner)
    time.sleep(.2)
    if ENQUEUE_FIRST:
        raise RuntimeError('admission returned late failure')
    original(owner)
with patch.object(HostOwner, 'begin', delayed), patch.object(
        threading.Thread, 'start', side_effect=AssertionError('late thread start')):
    print(host.stop(timeout=.03), flush=True)
'''.replace('ENQUEUE_FIRST', repr(enqueue_first))
                output, marker_seen = self._child(code)
                self.assertEqual(output.strip(), 'False')
                self.assertTrue(marker_seen)
