"""Focused semantic and real-pipe checks for opt-in subprocess diagnostics."""
import os
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from tests._subprocess_pipe_diagnostics import PrivateLiveSink, RunPipeDiagnostics


class SubprocessPipeDiagnosticsTests(unittest.TestCase):
    def test_normal_capture_and_nonzero_exit_match_subprocess_run(self):
        code = 'import sys; print("OUT"); print("ERR",file=sys.stderr); sys.exit(7)'
        command = [sys.executable, '-c', code]
        expected = subprocess.run(command, capture_output=True, text=True, check=False)
        actual = RunPipeDiagnostics().run(command, capture_output=True, text=True, check=False)
        self.assertEqual((actual.args, actual.returncode, actual.stdout, actual.stderr),
                         (expected.args, expected.returncode, expected.stdout, expected.stderr))
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            RunPipeDiagnostics().run(command, capture_output=True, text=True, check=True)
        self.assertEqual((caught.exception.returncode, caught.exception.output, caught.exception.stderr),
                         (7, 'OUT\n', 'ERR\n'))

    @unittest.skipUnless(sys.platform == 'linux' and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_timeout_preserves_type_and_captured_output(self):
        code = 'import time; print("BEFORE",flush=True); time.sleep(5)'
        command = [sys.executable, '-c', code]
        with self.assertRaises(subprocess.TimeoutExpired) as caught:
            RunPipeDiagnostics(interval=.02).run(command, capture_output=True, text=True, timeout=.2)
        self.assertEqual(caught.exception.cmd, command)
        self.assertEqual(caught.exception.timeout, .2)
        self.assertEqual(caught.exception.output, b'BEFORE\n')

    @unittest.skipUnless(sys.platform == 'linux' and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_live_file_during_native_timeout_cleanup(self):
        entered = threading.Event()
        release = threading.Event()
        original_wait = subprocess.Popen.wait
        def delayed_wait(process, *args, **kwargs):
            entered.set()
            if not release.wait(3):
                raise RuntimeError('fixture cleanup gate timed out')
            return original_wait(process, *args, **kwargs)
        with tempfile.TemporaryDirectory() as directory:
            sink = PrivateLiveSink(directory=directory, max_records=100, max_bytes=200000)
            observer = RunPipeDiagnostics(interval=.01, sink=sink)
            failures = []
            def invoke():
                try:
                    observer.run([sys.executable, '-c', 'import time; time.sleep(5)'],
                                 capture_output=True, timeout=.3)
                except BaseException as exc:
                    failures.append(exc)
            with patch.object(subprocess.Popen, 'wait', delayed_wait):
                thread = threading.Thread(target=invoke)
                thread.start()
                try:
                    self.assertTrue(entered.wait(2), 'native timeout cleanup did not reach wait')
                    until = time.monotonic() + 2
                    found = False
                    while time.monotonic() < until:
                        if sink.path.exists():
                            found = any(record['sample'].get('child_state') == 'Z'
                                        for record in sink.read_complete_records())
                            if found:
                                break
                        time.sleep(.01)
                    self.assertTrue(found, 'no persisted zombie observation during cleanup wait')
                    self.assertTrue(thread.is_alive())
                finally:
                    release.set()
                    thread.join(4)
            self.assertFalse(thread.is_alive())
            self.assertEqual(len(failures), 1)
            self.assertIsInstance(failures[0], subprocess.TimeoutExpired)
            self.assertLessEqual(sink.path.stat().st_size, sink.max_bytes)
            self.assertLessEqual(len(sink.path.read_text().splitlines()), sink.max_records)
            self.assertEqual(sink.path.stat().st_mode & 0o077, 0)

    def test_private_sink_bounds_unique_binding_and_late_io_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            first = PrivateLiveSink(directory=directory, max_records=1, max_bytes=80)
            second = PrivateLiveSink(directory=directory, max_records=1, max_bytes=80)
            self.assertNotEqual(first.path, second.path)
            RunPipeDiagnostics(sink=first)
            with self.assertRaises(ValueError):
                RunPipeDiagnostics(sink=first)
            first({'state': 'observing'})
            first({'state': 'more'})
            self.assertEqual(len(first.path.read_text().splitlines()), 1)
            self.assertLessEqual(first.path.stat().st_size, 80)
            second.directory.rmdir()
            second({'state': 'late'})  # deleted directory is tolerated

    def test_private_sink_short_writes_and_incomplete_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            sink = PrivateLiveSink(directory=directory, max_records=3, max_bytes=200)
            real_write = os.write
            def short_write(fd, data):
                return real_write(fd, data[:max(1, len(data) // 3)])
            with patch('tests._subprocess_pipe_diagnostics.os.write', side_effect=short_write):
                sink({'state': 'one'})
            self.assertEqual(sink.read_complete_records(), [{'state': 'one'}])
            def partial_then_error(fd, data):
                real_write(fd, data[:4])
                raise OSError('injected write failure')
            with patch('tests._subprocess_pipe_diagnostics.os.write', side_effect=partial_then_error):
                sink({'state': 'two'})
            sink({'state': 'three'})
            self.assertEqual(sink.read_complete_records(), [{'state': 'one'}])
            self.assertLessEqual(sink.path.stat().st_size, sink.max_bytes)

    def test_unsupported_platform_uses_native_run(self):
        observer = RunPipeDiagnostics()
        expected = subprocess.CompletedProcess(['synthetic'], 0, 'out', 'err')
        with patch('tests._subprocess_pipe_diagnostics.sys.platform', 'unsupported'), \
             patch('tests._subprocess_pipe_diagnostics.subprocess.run', return_value=expected) as run:
            self.assertIs(observer.run(['synthetic'], capture_output=True), expected)
        run.assert_called_once_with(['synthetic'], capture_output=True)
        self.assertEqual(observer.snapshot()['state'], 'unsupported')

    def test_unsupported_run_implementation_falls_back_before_spawn(self):
        observer = RunPipeDiagnostics()
        expected = subprocess.CompletedProcess(['synthetic'], 0)
        with patch('tests._subprocess_pipe_diagnostics.subprocess.run', return_value=expected) as run:
            self.assertIs(observer.run(['synthetic']), expected)
        run.assert_called_once_with(['synthetic'])
        self.assertEqual(observer.snapshot()['state'], 'unsupported')

    @unittest.skipUnless(sys.platform == 'linux' and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_sink_records_during_stalled_collection_without_affecting_other_run(self):
        event = threading.Event()
        records = []
        evidence_dir = tempfile.TemporaryDirectory()
        self.addCleanup(evidence_dir.cleanup)
        evidence_path = Path(evidence_dir.name) / 'snapshots.jsonl'
        def sink(record):
            records.append(record)
            with evidence_path.open('a', encoding='utf-8') as output:
                output.write(json.dumps(record) + '\n')
            if record['state'] == 'observing' and record['sample']['child_state'] in ('Z', 'unavailable'):
                event.set()
        observer = RunPipeDiagnostics(interval=.02, sink=sink)
        code = ("import subprocess,sys,time; "
                "subprocess.Popen([sys.executable,'-c','import time; time.sleep(1.5)']); "
                "time.sleep(.4)")
        errors = []
        def invoke():
            try:
                observer.run([sys.executable, '-c', code], capture_output=True, timeout=4)
            except BaseException as exc:
                errors.append(exc)
        thread = threading.Thread(target=invoke)
        thread.start()
        try:
            self.assertTrue(event.wait(3), observer.snapshot())
            self.assertTrue(thread.is_alive())
            self.assertTrue(evidence_path.read_text(encoding='utf-8').splitlines())
            self.assertEqual(subprocess.run([sys.executable, '-c', 'print("independent")'],
                                            capture_output=True, text=True).stdout, 'independent\n')
            self.assertTrue(any('descendant_coverage_unverified' in r['sample'].get('unknown', [])
                                for r in records))
        finally:
            thread.join(4)
        self.assertFalse(thread.is_alive())
        self.assertFalse(errors)

    @unittest.skipUnless(sys.platform.startswith('linux') and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_exited_child_and_descendant_holding_output(self):
        observer = RunPipeDiagnostics(interval=.02)
        # The direct child remains alive long enough for the observer to see
        # the exact descendant, then exits while it retains stdout and stderr.
        code = ("import subprocess,sys,time; "
                "subprocess.Popen([sys.executable,'-c','import time; time.sleep(1.5)']); "
                "print('child done',flush=True); time.sleep(.4)")
        result = []
        errors = []
        def invoke():
            try:
                result.append(observer.run([sys.executable, '-c', code], capture_output=True,
                                           text=True, timeout=4))
            except BaseException as exc:
                errors.append(exc)
        thread = threading.Thread(target=invoke)
        thread.start()
        found = None
        end = time.monotonic() + 3
        try:
            while time.monotonic() < end:
                for sample in observer.snapshot()['samples']:
                    writers = [w for w in sample.get('writers', ()) if w['pid'] != sample['child_pid']]
                    if sample.get('child_state') in ('Z', 'unavailable') and writers:
                        found = sample
                        break
                if found:
                    break
                time.sleep(.02)
            self.assertIsNotNone(found, observer.snapshot())
            self.assertTrue(thread.is_alive(), 'run must still be collecting inherited pipes')
        finally:
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertFalse(errors)
        self.assertEqual(result[0].returncode, 0)
        self.assertEqual(result[0].stdout, 'child done\n')
        self.assertTrue(found['pipe_inodes'])
        self.assertTrue(any(w['pid'] != found['child_pid'] for w in found['writers']))

    @unittest.skipUnless(sys.platform == 'linux' and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_observer_start_failure_does_not_change_result(self):
        command = [sys.executable, '-c', 'print("ok")']
        observer = RunPipeDiagnostics()
        with patch('tests._subprocess_pipe_diagnostics.threading.Thread.start', side_effect=RuntimeError('no thread')):
            result = observer.run(command, capture_output=True, text=True)
        self.assertEqual((result.returncode, result.stdout), (0, 'ok\n'))
        if sys.platform == 'linux' and Path('/proc/self/fd').is_dir():
            self.assertEqual(observer.snapshot()['state'], 'unavailable')
            self.assertEqual(observer.snapshot()['samples'][0]['reason'], 'observer_start_failed')

    @unittest.skipUnless(sys.platform == 'linux' and Path('/proc/self/fd').is_dir(),
                         'requires Linux procfs')
    def test_observer_start_interrupt_propagates_after_child_cleanup(self):
        launched = []
        def interrupt(thread):
            launched.append(thread._args[0])
            raise KeyboardInterrupt()
        with patch.object(threading.Thread, 'start', interrupt):
            with self.assertRaises(KeyboardInterrupt):
                RunPipeDiagnostics().run([sys.executable, '-c', 'import time; time.sleep(10)'],
                                         capture_output=True)
        self.assertEqual(len(launched), 1)
        child = launched[0]
        self.assertIsNotNone(child.returncode)
        self.assertTrue(child.stdout.closed)
        self.assertTrue(child.stderr.closed)

    def test_instance_is_one_shot(self):
        observer = RunPipeDiagnostics()
        observer.run([sys.executable, '-c', 'pass'], capture_output=True)
        with self.assertRaisesRegex(RuntimeError, 'already used'):
            observer.run([sys.executable, '-c', 'pass'])


if __name__ == '__main__':
    unittest.main()
