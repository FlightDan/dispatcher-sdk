"""Orchestrator caller cutoffs remain isolated from unrelated operations."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.orchestrator import Orchestrator


class OrchestratorCallerDeadlineTests(unittest.TestCase):
    def test_nested_cutoff_restores_after_timeout_and_leaves_other_thread_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'kernel.db') as kernel:
                store = Orchestrator(Path(directory) / 'orchestrator.db', kernel)
                outcomes = []
                def other_thread():
                    try:
                        with store._transaction():
                            outcomes.append('admitted')
                    except BaseException as error:
                        outcomes.append(error)
                with store._caller_control_deadline(time.monotonic() - 1):
                    with store._caller_control_deadline(time.monotonic() + 1):
                        with self.assertRaises(TimeoutError):
                            with store._transaction():
                                self.fail('expired transaction admitted')
                    thread = threading.Thread(target=other_thread)
                    thread.start()
                    thread.join(2)
                    self.assertFalse(thread.is_alive())
                self.assertEqual(outcomes, ['admitted'])
                with store._transaction():
                    pass

    def test_precommit_failpoint_cannot_reset_original_cutoff(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteKernel(Path(directory) / 'kernel.db') as kernel:
                store = Orchestrator(Path(directory) / 'orchestrator.db', kernel)
                store._failpoint = lambda name: time.sleep(.04)
                with store._caller_control_deadline(time.monotonic() + .03):
                    with self.assertRaises(TimeoutError):
                        with store._transaction():
                            pass
                store._failpoint = lambda name: None
                with store._transaction():
                    pass
