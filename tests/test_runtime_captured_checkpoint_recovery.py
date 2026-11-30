"""Recover a contained result only after its exact retained clock fact is acknowledged."""
import os
import json
import time
from contextlib import nullcontext
import multiprocessing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionLease, Kernel, runtime as runtime_module
from dispatcher_sdk.execution_kernel import _process_runtime as process_runtime
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionResultV2
from tests._acceptance_evidence import retained_directory


def _handler(payload, context):
    if "entry_log" in payload:
        with Path(payload["entry_log"]).open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"pid": os.getpid(), "attempt": context.lease.attempt,
                                     "fence": context.lease.fence}) + "\n")
    return {"execution_id": context.lease.execution_id, "pid": os.getpid()}


def _supervisor_with_captured_checkpoint(*args, **kwargs):
    original_finish = process_runtime._finish_budget_capture
    injected = []
    diagnostics = []

    def blocked(*args, **kwargs):
        raise TimeoutError("supervisor checkpoint publication blocked")

    def retain(capture, envelope, *, timeout_seconds=.1):
        diagnostics.append({'capture_type': type(capture).__name__,
                            'captured': envelope is not None})
        if not injected and isinstance(capture, _KernelBudgetCapture):
            token = capture.kernel._begin_budget_sample(capture.execution_id,
                timeout_seconds=1, _owner=capture)
            capture._captured(token, envelope.recheckpoint(sample=sample_clock()))
            capture.finish_pending = blocked
            injected.append(token)
        return original_finish(capture, envelope, timeout_seconds=timeout_seconds)

    try:
        with patch.object(process_runtime, "_finish_budget_capture", side_effect=retain):
            process_runtime._supervisor_entry(*args, **kwargs)
    finally:
        Path(str(args[0]) + '.supervisor-injection.json').write_text(
            json.dumps({'calls': diagnostics, 'tokens': injected}))


def _crash_after_receipt(path, connection, captured_sample=True, deferred_receipt=False,
                         supervisor_checkpoint=False):
    original_finish = process_runtime._finish_budget_capture
    original_capture_until = process_runtime._capture_budget_until
    injected = []

    def isolate_checkpoint_fault(envelope, capture, deadline, **kwargs):
        # Keep the parent's normal bounded capture retries running when the
        # supervisor packet arrives. Otherwise a coincident SQLite writer can
        # independently make the tracker unknown before this fixture injects
        # its retained checkpoint. The original deadline and all nontransient
        # failures remain in force; no captured error is cleared here.
        kwargs["stop_retry"] = None
        return original_capture_until(envelope, capture, deadline, **kwargs)

    def inject(owner, envelope, *, timeout_seconds=.1):
        if not injected:
            token = owner.kernel._begin_budget_sample(owner.execution_id, timeout_seconds=1, _owner=owner)
            captured = envelope.recheckpoint(sample=sample_clock())
            if captured_sample:
                owner._captured(token, captured)
            owner.finish_pending = lambda *args, **kwargs: (_ for _ in ()).throw(TimeoutError("blocked"))
            injected.append(token)
        return original_finish(owner, envelope, timeout_seconds=timeout_seconds)

    def wait_for_supervisor_checkpoint(receiver, deadline, tracker, *, hard=False):
        # Keep parent sampling out of this fixture's supervisor-only fault.
        # The real supervisor and parent packet wait retain their cutoffs.
        if receiver.poll(max(0., deadline - time.monotonic())):
            return process_runtime._receive_packet(receiver), deadline
        return None, deadline

    try:
        with patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            command = runtime.command("handler", execution_id="execution", idempotency_key="execution",
                correlation_id="execution", timeout_seconds=15, payload={"entry_log": str(path)+".entries.jsonl"})
            runtime.submit(command)
            record_fact = runtime._settlement_journal.record
            deferred_originals = []

            def record_deferred(lease, result, *, evidence=None, **kwargs):
                # Construct the first immutable receipt through its API;
                # never delete or replace an existing journal fact.
                if type(result) is not ExecutionResultV2 or lease.execution_id != "execution":
                    return record_fact(lease, result, evidence=evidence, **kwargs)
                deferred_originals.append(result.to_dict())
                return record_fact(lease, {"kind": "completion_time_unknown", "outcome": {}},
                    evidence={**(evidence or {}), "resolved_result": result.to_dict()}, **kwargs)

            with (patch.object(process_runtime, "_capture_budget_until", side_effect=isolate_checkpoint_fault)
                  if not supervisor_checkpoint else nullcontext()), \
                 (patch.object(process_runtime, "_finish_budget_capture", side_effect=inject)
                  if not supervisor_checkpoint else nullcontext()), \
                 (patch.object(process_runtime, "_supervisor_entry", _supervisor_with_captured_checkpoint)
                  if supervisor_checkpoint else nullcontext()), \
                 (patch.object(process_runtime, "_wait_packet", side_effect=wait_for_supervisor_checkpoint)
                  if supervisor_checkpoint else nullcontext()), \
                 patch.object(runtime, "_settlement_loop", return_value=None), \
                 patch.object(runtime, "_finish_received_budget_checkpoints", side_effect=TimeoutError("blocked")), \
                 (patch.object(runtime._settlement_journal, "record", side_effect=record_deferred)
                  if deferred_receipt else nullcontext()):
                runtime.run_once(execution_id="execution")
            record = runtime._settlement_journal.pending(limit=10)[0]
            if deferred_receipt:
                # record() permits replay of the same immutable payload. A
                # retry after uncertain acknowledgement is not new work.
                assert deferred_originals, deferred_originals
                assert all(item == deferred_originals[0] for item in deferred_originals), deferred_originals
                assert record['deferred'] == {"kind": "completion_time_unknown", "outcome": {}}
                assert record['evidence']['resolved_result'] == deferred_originals[0]
            obligation = runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]
            if supervisor_checkpoint or deferred_receipt:
                Path(str(path) + '.receipt.json').write_text(json.dumps(
                    {'record': record, 'obligation': obligation,
                     'deferred_originals': deferred_originals}))
            connection.send((injected, record, obligation))
    except BaseException as exc:
        connection.send(("error", repr(exc)))
    finally:
        connection.close()
        os._exit(0)


class CapturedCheckpointRecoveryTests(unittest.TestCase):
    def crash_receipt(self, path, *, captured_sample=True, deferred_receipt=False,
                      supervisor_checkpoint=False):
        context = multiprocessing.get_context("spawn")
        reader, writer = context.Pipe(duplex=False)
        process = context.Process(target=_crash_after_receipt, args=(path, writer, captured_sample, deferred_receipt, supervisor_checkpoint))
        process.start()
        writer.close()
        self.assertTrue(reader.poll(30), "parent fixture did not report")
        data = reader.recv()
        process.join(10)
        self.assertEqual(process.exitcode, 0)
        self.assertNotEqual(data[0], "error", data)
        return data

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_supervisor_checkpoint_reopen_resolves_exact_result_and_obligation(self):
        directory = retained_directory('sdk-supervisor-checkpoint-reopen-')
        path = directory / 'kernel.sqlite'
        _, record, obligation = self.crash_receipt(path, supervisor_checkpoint=True)
        self.assertEqual(obligation['state'], 'unresolved')
        checkpoint = record['evidence']['budget_checkpoint']['supervisor']
        self.assertEqual(checkpoint['state'], 'unknown')
        self.assertTrue(checkpoint['owned_transient'])
        self.assertIsNotNone(checkpoint['captured_envelope'])
        self.assertIn('supervisor_completion_pending_checkpoint', record['evidence'])
        self.assertEqual(record['evidence']['budget_capture_error']['supervisor_cleanup']['pending_checkpoint_token'],
                         checkpoint['token'])
        with patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                self.assertEqual(runtime.kernel.get('execution').state, 'running')
                with patch.object(runtime.kernel, '_finish_received_budget_sample',
                                  wraps=runtime.kernel._finish_received_budget_sample) as finish:
                    deadline = time.monotonic() + 2
                    reports = []
                    while (remaining := deadline - time.monotonic()) > 0:
                        reports.extend(runtime.recover_completions(timeout_seconds=remaining))
                        if any(row['state'] == 'recorded' for row in reports):
                            break
                self.assertTrue(any(row['state'] == 'recorded' for row in reports), reports)
                self.assertTrue(any(call.args[0] == checkpoint['token'] for call in finish.call_args_list))
                self.assertEqual(runtime.kernel.get('execution').result.to_dict(), record['result'])
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations('execution')
                                 ['obligations'][0]['state'], 'resolved')
                runtime.recover_completions(timeout_seconds=2)
                self.assertEqual(runtime.kernel.get('execution').result.to_dict(), record['result'])
            finally:
                runtime.close()

    def test_supervisor_pending_requires_confirmed_parent_and_unambiguous_sampling_refusal(self):
        capture = _KernelBudgetCapture(None, 'execution')
        envelope = BudgetEnvelope((), sample_clock())
        supervisor = dict(state='unknown', token='supervisor-sample',
                          captured_envelope=envelope.to_dict(), owned_transient=True)
        checkpoints = dict(parent=dict(state='confirmed'), supervisor=supervisor)
        error = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
        errors = dict(supervisor_checkpoint=supervisor,
                      parent=dict(state='unknown', error=process_runtime._control_error_details(error)))
        check = process_runtime._recoverable_supervisor_checkpoint
        self.assertTrue(check(capture, error, checkpoints, errors))
        admission_error = TimeoutError('parent admission busy')
        self.assertTrue(check(capture, admission_error, checkpoints,
                              dict(supervisor_checkpoint=supervisor)))
        close_refusal = {**process_runtime._control_error_details(BudgetClockUnknownError(
            'budget_clock_cleanup_pending')), 'pending_checkpoint_token': supervisor['token']}
        self.assertTrue(check(capture, admission_error, checkpoints,
            dict(supervisor_checkpoint=supervisor, supervisor_cleanup=close_refusal)))
        for unrelated in ({**close_refusal, 'pending_checkpoint_token': 'foreign-token'},
                          {**close_refusal, 'error': 'physical close failed'}):
            self.assertFalse(check(capture, admission_error, checkpoints,
                dict(supervisor_checkpoint=supervisor, supervisor_cleanup=unrelated)))
        self.assertFalse(check(capture, admission_error, checkpoints, errors))
        admission_error.budget_sample_token = 'unacknowledged-parent'
        self.assertFalse(check(capture, admission_error, checkpoints,
                               dict(supervisor_checkpoint=supervisor)))
        masked = RuntimeError('cleanup failed')
        masked.__cause__ = TimeoutError('busy')
        self.assertFalse(check(capture, masked, checkpoints,
                               dict(supervisor_checkpoint=supervisor)))
        wrapped = BudgetClockUnknownError('budget_clock_capture_failed:TimeoutError: busy')
        wrapped.__cause__ = TimeoutError('busy')
        self.assertTrue(check(capture, wrapped, checkpoints,
                              dict(supervisor_checkpoint=supervisor)))
        wrapped.__context__ = RuntimeError('cleanup failed')
        self.assertFalse(check(capture, wrapped, checkpoints,
                               dict(supervisor_checkpoint=supervisor)))
        for field, value in [('token', ''), ('captured_envelope', None), ('owned_transient', False)]:
            bad = {**supervisor, field: value}
            self.assertFalse(check(capture, error, {**checkpoints, 'supervisor': bad},
                                   {**errors, 'supervisor_checkpoint': bad}))
        self.assertFalse(check(capture, error, {**checkpoints, 'parent': dict(state='unknown')}, errors))
        self.assertFalse(check(capture, error, checkpoints, {**errors, 'supervisor': dict(state='unknown')}))
        capture._pending = ('other', envelope)
        self.assertFalse(check(capture, error, checkpoints, errors))
        capture._pending = None
        error.__cause__ = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
        error.__context__ = RuntimeError('hidden cleanup failure')
        self.assertFalse(check(capture, error, checkpoints, errors))

    def test_supervisor_checkpoint_producer_rejects_masked_cleanup_error(self):
        capture = _KernelBudgetCapture(None, 'execution')
        envelope = BudgetEnvelope((), sample_clock())
        capture._pending = ('sample', envelope)
        def blocked(*args, **kwargs):
            raise TimeoutError('publication busy')
        capture.finish_pending = blocked
        _, checkpoint = process_runtime._finish_budget_capture(capture, envelope)
        self.assertTrue(checkpoint['owned_transient'])
        def ambiguous(*args, **kwargs):
            try:
                raise TimeoutError('publication busy')
            except TimeoutError as cause:
                raise RuntimeError('cleanup uncertain') from cause
        capture.finish_pending = ambiguous
        _, checkpoint = process_runtime._finish_budget_capture(capture, envelope)
        self.assertFalse(checkpoint['owned_transient'])

    def test_only_exact_transient_owned_capture_is_recoverable(self):
        capture = _KernelBudgetCapture(None, "execution")
        envelope = BudgetEnvelope((), sample_clock())
        checkpoint = {"state": "unknown", "token": "sample", "captured_envelope": envelope.to_dict(),
                      "owned_transient": True}
        error = BudgetClockUnknownError("capture failed")
        error.__cause__ = TimeoutError("blocked")
        error.__cause__.budget_sample_owner = capture
        error.budget_sample_token = "sample"
        error.budget_sample_envelope = envelope
        check = process_runtime._recoverable_captured_checkpoint
        self.assertTrue(check(capture, error, checkpoint))
        self.assertFalse(check(capture, error, {**checkpoint, "token": "other"}))
        self.assertFalse(check(capture, error, {**checkpoint, "captured_envelope": None}))
        self.assertFalse(check(capture, error, {**checkpoint, "owned_transient": False}))
        self.assertFalse(check(object(), error, checkpoint))
        error.__cause__ = ValueError("clock continuity")
        self.assertFalse(check(capture, error, checkpoint))

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_cancellation_before_recovery_wins_and_retains_receipt(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            tokens, record, _ = self.crash_receipt(path)
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                before = runtime.kernel.get("execution")
                runtime.kernel.cancel("execution", expected_revision=before.revision)
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "superseded" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").state, "cancelled")
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                receipt = runtime._settlement_journal.inspect("execution")[0]
                self.assertEqual(receipt["result"], record["result"])
                self.assertEqual(receipt["evidence"]["supervisor_completion_pending_checkpoint"],
                                 record["evidence"]["supervisor_completion_pending_checkpoint"])
            finally:
                runtime.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_new_unresolved_sample_blocks_original_result_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            tokens, record, _ = self.crash_receipt(path)
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                checkpoint = record["evidence"]["budget_checkpoint"]["parent"]
                captured = BudgetEnvelope.from_dict(checkpoint["captured_envelope"])
                runtime.kernel._finish_received_budget_sample(tokens[0], "execution", captured, timeout_seconds=1)
                other = runtime.kernel._begin_budget_sample("execution", timeout_seconds=1)
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").state, "running")
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                retained = runtime._settlement_journal.pending(limit=10)[0]
                self.assertEqual(retained["result"], record["result"])
                self.assertEqual(retained["evidence"]["budget_checkpoint"]["parent"], checkpoint)
                runtime.kernel._finish_budget_sample(other, "execution", captured, timeout_seconds=1)
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "recorded" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").result.to_dict(), record["result"])
            finally:
                runtime.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_unresolved_sample_blocks_result_without_cleanup_confirmation(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            tokens, record, _ = self.crash_receipt(path)
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                checkpoint = record["evidence"]["budget_checkpoint"]["parent"]
                captured = BudgetEnvelope.from_dict(checkpoint["captured_envelope"])
                runtime.kernel._finish_received_budget_sample(tokens[0], "execution", captured, timeout_seconds=1)
                other = runtime.kernel._begin_budget_sample("execution", timeout_seconds=1)
                # A separate capture error means this receipt cannot assert
                # the supervisor completion needed to release cleanup.
                evidence = dict(record["evidence"])
                evidence.pop("supervisor_completion_pending_checkpoint", None)
                evidence.pop("supervisor_completion", None)
                evidence["budget_capture_error"] = {"parent": {"state": "unknown"}}
                runtime._settlement_journal.settle(record, "pending", evidence, timeout_seconds=1)
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").state, "running")
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                retained = runtime._settlement_journal.pending(limit=10)[0]
                self.assertEqual(retained["result"], record["result"])
                self.assertEqual(retained["evidence"]["budget_checkpoint"]["parent"], checkpoint)
                runtime.kernel._finish_budget_sample(other, "execution", captured, timeout_seconds=1)
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "recorded" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").result.to_dict(), record["result"])
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
            finally:
                runtime.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_armed_without_sample_never_grants_native_release(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            tokens, record, _ = self.crash_receipt(path, captured_sample=False)
            checkpoint = record["evidence"]["budget_checkpoint"]["parent"]
            self.assertEqual(checkpoint["token"], tokens[0])
            self.assertIsNone(checkpoint["captured_envelope"])
            self.assertNotIn("supervisor_completion_pending_checkpoint", record["evidence"])
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                reports = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                self.assertEqual(runtime.kernel.get("execution").state, "running")
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                self.assertEqual(runtime._settlement_journal.pending(limit=10)[0]["result"], record["result"])
            finally:
                runtime.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_mixed_receipt_replays_captured_ack_before_missing_sample_blocks(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            tokens, record, _ = self.crash_receipt(path)
            runtime = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                checkpoint = record["evidence"]["budget_checkpoint"]["parent"]
                captured = BudgetEnvelope.from_dict(checkpoint["captured_envelope"])
                runtime.kernel._finish_received_budget_sample(tokens[0], "execution", captured, timeout_seconds=1)
                missing = runtime.kernel._begin_budget_sample("execution", timeout_seconds=1)
                # Model a receipt containing an ACK-lost captured fact and a
                # subsequently armed but uncaptured independent fact.
                evidence = {**record["evidence"], "budget_checkpoint": {
                    "parent": checkpoint, "supervisor": {"state": "unknown", "token": missing,
                                                           "captured_envelope": None}}}
                runtime._settlement_journal.settle(record, "pending", evidence, timeout_seconds=1)
                with patch.object(runtime.kernel, "_finish_received_budget_sample",
                                  wraps=runtime.kernel._finish_received_budget_sample) as finish:
                    reports = runtime.recover_completions(timeout_seconds=2)
                    repeated = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                self.assertTrue(any(item["state"] == "pending" for item in repeated), repeated)
                self.assertEqual(finish.call_count, 2)
                self.assertTrue(all(call.args[0] == tokens[0] for call in finish.call_args_list))
                self.assertEqual(runtime.kernel.get("execution").state, "running")
                self.assertEqual(runtime.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                retained = runtime._settlement_journal.pending(limit=10)[0]
                self.assertEqual(retained["result"], record["result"])
                self.assertEqual(retained["evidence"]["budget_checkpoint"], evidence["budget_checkpoint"])
                row = runtime.kernel._connection.execute(
                    "SELECT token FROM kernel_budget_samples WHERE execution_id=?", ("execution",)).fetchall()
                self.assertEqual([item[0] for item in row], [missing])
            finally:
                runtime.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_deferred_resolved_result_stays_pending_with_uncaptured_marker_after_reopen(self):
        with nullcontext(str(retained_directory('sdk-deferred-checkpoint-reopen-'))) as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            _, original, _ = self.crash_receipt(path, captured_sample=False, deferred_receipt=True)
            deferred = original
            reopened = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            try:
                reports = reopened.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                snapshot = reopened.kernel.get("execution")
                self.assertEqual(snapshot.state, "running")
                self.assertIsNone(snapshot.result)
                self.assertEqual(reopened.kernel.inspect_supervisor_obligations("execution")["obligations"][0]["state"], "unresolved")
                retained = reopened._settlement_journal.pending(limit=10)[0]
                self.assertEqual(retained["deferred"], deferred["deferred"])
                self.assertEqual(retained["evidence"]["resolved_result"], original["evidence"]["resolved_result"])
                self.assertEqual(retained["evidence"]["budget_checkpoint"], original["evidence"]["budget_checkpoint"])
            finally:
                reopened.close()

    @unittest.skipUnless(os.name == "posix", "requires POSIX process containment")
    def test_reopen_acknowledges_original_sample_and_settles_original_result(self):
        with nullcontext(str(retained_directory('sdk-captured-checkpoint-reopen-'))) as directory, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(directory) / "kernel.sqlite"
            injected, record, obligation = self.crash_receipt(path)
            self.assertEqual(len(injected), 1)
            result = record["result"]
            self.assertIn("supervisor_completion_pending_checkpoint", record["evidence"], record)
            self.assertEqual(record["evidence"]["supervisor_completion_pending_checkpoint"]["result"], "captured")
            self.assertEqual(obligation["state"], "unresolved")
            reopened = Kernel.open_sqlite(path, {"handler": _handler}, isolation_mode="process")
            diagnostics = {'timeout_seconds': 2, 'original_result': result}
            try:
                original_settle = reopened._settlement_journal.settle
                def lose_ack(record, state, evidence, **kwargs):
                    if state == "recorded":
                        raise TimeoutError("injected lost journal acknowledgement")
                    return original_settle(record, state, evidence, **kwargs)
                with patch.object(reopened._settlement_journal, "settle", side_effect=lose_ack):
                    reports = reopened.recover_completions(timeout_seconds=2)
                self.assertTrue(any(item["state"] == "pending" for item in reports), reports)
                self.assertEqual(reopened.kernel.get("execution").result.to_dict(), result)
                started = time.monotonic()
                reports = reopened.recover_completions(timeout_seconds=2)
                diagnostics['second_recovery'] = {'seconds': time.monotonic() - started, 'reports': reports}
                self.assertTrue(any(item["state"] == "recorded" for item in reports), reports)
                snapshot = reopened.kernel.get("execution")
                self.assertEqual(snapshot.state, "succeeded")
                self.assertEqual(snapshot.result.to_dict(), result)
                obligation = reopened.kernel.inspect_supervisor_obligations("execution")["obligations"][0]
                self.assertEqual(obligation["resolution"]["result_id"], result["result_id"])
                self.assertEqual(reopened.recover_completions(timeout_seconds=2), ())
                entries = [json.loads(line) for line in Path(str(path)+".entries.jsonl").read_text().splitlines()]
                diagnostics['entries'] = entries
                self.assertEqual(entries, [{"pid": result["value"]["pid"],
                                            "attempt": result["attempt"], "fence": result["fence"]}])
            finally:
                try:
                    diagnostics['snapshot'] = reopened.kernel.get('execution').to_dict()
                    diagnostics['obligations'] = reopened.kernel.inspect_supervisor_obligations('execution')
                    diagnostics['receipts'] = reopened._settlement_journal.inspect('execution', timeout_seconds=.5)
                except Exception as error:
                    diagnostics['inspection_error'] = repr(error)
                Path(directory, 'evidence.json').write_text(json.dumps(diagnostics, indent=2))
                print('captured_checkpoint_reopen_evidence=' + str(Path(directory, 'evidence.json')), flush=True)
                reopened.close()
