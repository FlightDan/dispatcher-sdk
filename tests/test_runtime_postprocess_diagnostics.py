"""Real process completion while an optional lifecycle receiver is blocked."""
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from tests.test_lifecycle_journal_handoff import lifecycle_handler


def _exercise_process_result_publication():
    with tempfile.TemporaryDirectory() as directory:
        runtime = Kernel.open_sqlite(Path(directory) / "kernel.sqlite3",
            {"work": lifecycle_handler}, isolation_mode="process")
        release = threading.Event()
        entered = threading.Event()
        finished = threading.Event()
        returned = []
        journal = runtime._settlement_journal
        original_note = journal.lifecycle_note
        original_settle = runtime._settle_outcome
        name = "postprocess-blocked"
        try:
            runtime.submit(runtime.command("work", execution_id=name, idempotency_key=name,
                correlation_id=name, timeout_seconds=20 if os.name == "nt" else 10, payload={"value": 12}))
            original_command = runtime.kernel.get(name).command

            def blocked_note(identity, phase, evidence, **kwargs):
                if phase == "process_cleanup":
                    entered.set()
                    if not release.wait(15 if os.name == "nt" else 8):
                        raise TimeoutError("test did not release diagnostic writer")
                return original_note(identity, phase, evidence, **kwargs)

            def settle_after_writer_enters(*args, **kwargs):
                # Make the race deterministic: the ordinary result is ready,
                # and the background receiver is holding the writer lock.
                if not entered.wait(12 if os.name == "nt" else 5):
                    raise TimeoutError("background diagnostic writer did not enter")
                return original_settle(*args, **kwargs)

            def run():
                try:
                    returned.append(runtime.run_once(execution_id=name))
                except BaseException as exc:
                    returned.append(exc)
                finally:
                    finished.set()

            with patch.object(journal, "lifecycle_note", side_effect=blocked_note), \
                 patch.object(runtime, "_settle_outcome", side_effect=settle_after_writer_enters):
                worker = threading.Thread(target=run)
                worker.start()
                assert entered.wait(15 if os.name == "nt" else 6)
                assert finished.wait(6 if os.name == "nt" else 3), "result publication waited for the optional writer"
                worker.join(3 if os.name == "nt" else 1)
                result = returned[0]
                assert not isinstance(result, BaseException), repr(result)
                assert result.state == "succeeded"
                assert runtime.kernel.get(name).command == original_command
                notes = journal.inspect_notes(name, timeout_seconds=2)["notes"]
                phases = [note["phase"] for note in notes]
                assert "execution_claimed" in phases
                assert "process_cleanup" not in phases
                with runtime._diagnostic_pending_lock:
                    pending = [(note_id, item) for note_id, item in runtime._diagnostic_pending.items()
                               if item[0]["execution_id"] == name]
                    by_phase = {item[1]: note_id for note_id, item in pending}
                    assert "process_cleanup" in by_phase
                    assert "handler_outcome" in by_phase
                    producer = runtime._lifecycle_producers[(name, result.attempt, result.fence)]
                    assert all(runtime._lifecycle_note_tokens[note_id] == producer
                               for note_id, _ in pending)
                    assert producer in runtime._lifecycle_active_tokens
                release.set()
                runtime._drain_diagnostic_notes(time.monotonic() + (10 if os.name == "nt" else 5))
            notes = journal.inspect_notes(name, timeout_seconds=2)["notes"]
            phases = [note["phase"] for note in notes]
            assert phases.index("process_cleanup") < phases.index("handler_outcome")
            cleanup = next(note for note in notes if note["phase"] == "process_cleanup")
            assert cleanup["evidence"] == {"state": "confirmed", "source": "runtime_supervisor_reaped"}
            assert all(note["identity"] == {"execution_id": name, "attempt": result.attempt,
                                           "fence": result.fence} for note in notes)
            assert not runtime._diagnostics_block_admission(name)
        finally:
            release.set()
            runtime.close()


class RuntimePostprocessDiagnosticsTests(unittest.TestCase):
    def test_process_result_publishes_while_cleanup_diagnostic_is_blocked(self):
        _exercise_process_result_publication()
