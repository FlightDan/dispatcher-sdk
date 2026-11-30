"""The original native caller receives a failed child claim's exact result."""

import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.children import ChildExecutionError
from tests._acceptance_evidence import retained_directory


def _parent(payload, context):
    try:
        context.children.run("child", payload, request_id="original", timeout_seconds=8)
    except ChildExecutionError as error:
        return {"pid": os.getpid(), "code": error.code, "message": str(error), "result": error.result}
    raise AssertionError("expected the child claim failure")


def _child(payload, context):
    Path(payload["marker"]).touch(exist_ok=False)
    return "entered"


_parent.__execution_kernel_revision__ = "postclaim-failure-parent-v1"
_child.__execution_kernel_revision__ = "postclaim-failure-child-v1"


@unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux process isolation")
class ChildPostclaimFailureTests(unittest.TestCase):
    def test_original_caller_reads_the_failed_claim_and_reopen_preserves_it(self):
        root = retained_directory("sdk-child-postclaim-failure-")
        path, marker = root / "kernel.sqlite3", root / "child-entered"
        def open_runtime():
            return Kernel.open_sqlite(path, {"parent": _parent, "child": _child}, isolation_mode="process")

        readback_error = OSError("fixture interrupted the original child claim readback")
        injected = []
        retained = []
        failed_publications = []
        armed = None
        with open_runtime() as runtime:
            claim, get = runtime.kernel.claim_and_start, runtime.kernel.get
            record = runtime._settlement_journal.record
            complete = runtime.kernel._complete_sdk_result

            def claim_and_start(*args, **kwargs):
                nonlocal armed
                lease = claim(*args, **kwargs)
                if lease is not None and kwargs.get("child_pool"):
                    armed = lease
                return lease

            def read(execution_id):
                if armed is not None and armed.execution_id == execution_id:
                    injected.append(armed)
                    raise readback_error
                return get(execution_id)

            def record_result(lease, result, **kwargs):
                nonlocal armed
                receipt = record(lease, result, **kwargs)
                if armed == lease:
                    retained.append(receipt)
                    armed = None
                return receipt

            def publish(lease, result, **kwargs):
                if (result.error is not None and result.error.code == "claim_snapshot_unavailable"
                        and not failed_publications):
                    failed_publications.append(lease.to_dict())
                    raise OSError("fixture interrupted failure publication after recording")
                return complete(lease, result, **kwargs)

            runtime.submit(runtime.command("parent", execution_id="parent", idempotency_key="parent",
                correlation_id="original-caller", timeout_seconds=14, payload={"marker": str(marker)}))
            with patch.object(runtime.kernel, "claim_and_start", side_effect=claim_and_start), \
                    patch.object(runtime.kernel, "get", side_effect=read), \
                    patch.object(runtime._settlement_journal, "record", side_effect=record_result), \
                    patch.object(runtime.kernel, "_complete_sdk_result", side_effect=publish):
                caller = runtime.run_once(execution_id="parent").result.value
            claim_receipt = injected[0]
            child = runtime.kernel.get(claim_receipt.execution_id)
            facts = {"import": sys.modules["dispatcher_sdk"].__file__, "claim": claim_receipt.to_dict(),
                     "caller": caller, "child": child.to_dict(), "retained": retained,
                     "failed_publications": failed_publications,
                     "handler_entered": marker.exists()}
            (root / "evidence.json").write_text(json.dumps(facts, indent=2), encoding="utf-8")
            print(f"child_postclaim_failure_evidence={root / 'evidence.json'}", flush=True)
            self.assertNotEqual(caller["pid"], os.getpid())
            self.assertEqual(caller["code"], "claim_snapshot_unavailable")
            self.assertEqual(caller["message"], str(readback_error))
            self.assertEqual((child.state, child.attempt, child.fence),
                             ("failed", claim_receipt.attempt, claim_receipt.fence))
            self.assertEqual(caller["result"], child.result.to_dict())
            self.assertEqual([item["result"] for item in retained], [caller["result"]])
            self.assertEqual(failed_publications, [claim_receipt.to_dict()])
            self.assertFalse(marker.exists())

        with open_runtime() as reopened:
            reopened.recover_completions(timeout_seconds=2)
            self.assertEqual(reopened.kernel.get(claim_receipt.execution_id).result, child.result)
            self.assertEqual(reopened.recover_completions(timeout_seconds=2), ())
            self.assertEqual(reopened.kernel.get(claim_receipt.execution_id).result, child.result)
            self.assertFalse(marker.exists())
