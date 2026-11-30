"""A late-close completion signal does not prove its owner returned."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec


class _Adapter:
    def execute(self, request, context):
        raise AssertionError('fixture does not dispatch adapter work')


class LateCloseThreadExitTests(unittest.TestCase):
    def _child(self, directory, evidence):
        spec = ApplicationSpec({'worker': {'trigger': {'mode': 'call'}}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
        app = AgentApp(spec, state_dir=directory, adapter=_Adapter())
        released = threading.Event()
        signalled = threading.Event()
        original_set = app._late_close_done.set
        def set_then_wait():
            original_set()
            signalled.set()
            if not released.wait(8):
                raise TimeoutError('test did not release the late close owner')
        primary = None
        try:
            with patch.object(app._late_close_done, 'set', side_effect=set_then_wait):
                started = time.monotonic()
                with self.assertRaises(TimeoutError):
                    app.close(timeout=.3)
                evidence['first_close_elapsed'] = time.monotonic() - started
                self.assertTrue(signalled.wait(3))
                owner = app._late_close_thread
                self.assertIsNotNone(owner)
                self.assertTrue(owner.is_alive())
                evidence['owner_alive_after_timeout'] = owner.is_alive()
                released.set()
                app.close(timeout=5)
                self.assertIs(app._late_close_thread, owner)
                self.assertFalse(owner.is_alive())
                self.assertTrue(app._closed)
                evidence['closed_after_owner_exit'] = True
        except BaseException as error:
            primary = error
            raise
        finally:
            released.set()
            # Do not destroy the fixture or hide a failed close. Give any
            # running owner a bounded opportunity to finish before child exit.
            owner = app._late_close_thread
            if owner is not None and owner.ident is not None:
                owner.join(5)
                if owner.is_alive():
                    cleanup_error = TimeoutError('late close owner is still active')
                    if primary is not None:
                        raise primary.with_traceback(primary.__traceback__) from cleanup_error
                    raise cleanup_error

    def test_close_waits_for_signalled_owner_to_exit(self):
        directory = tempfile.mkdtemp(prefix='agent-close-thread-exit-evidence-')
        result = subprocess.run([sys.executable, __file__, '--child', directory],
                                capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, (directory, result.stdout, result.stderr))
        with (Path(directory) / 'evidence.json').open(encoding='utf-8') as stream:
            evidence = json.load(stream)
        self.assertTrue(evidence['ok'], (directory, evidence))
        self.assertTrue(evidence['facts']['owner_alive_after_timeout'])
        self.assertTrue(evidence['facts']['closed_after_owner_exit'])


if __name__ == '__main__' and len(sys.argv) == 3 and sys.argv[1] == '--child':
    directory = Path(sys.argv[2])
    facts = {}
    try:
        LateCloseThreadExitTests()._child(directory, facts)
        evidence, code = {'ok': True, 'facts': facts}, 0
    except BaseException:
        evidence, code = {'ok': False, 'facts': facts, 'traceback': traceback.format_exc()}, 1
    with (directory / 'evidence.json').open('w', encoding='utf-8') as stream:
        json.dump(evidence, stream, indent=2)
    sys.exit(code)
