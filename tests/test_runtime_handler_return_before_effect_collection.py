"""A returned handler's result survives delayed SDK effect collection."""

import shutil
import tempfile
import threading
import time
import traceback
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.context import HandlerEffects


class HandlerReturnBeforeEffectCollectionTests(unittest.TestCase):
    def test_return_before_deadline_is_not_a_timeout_when_collection_is_delayed(self):
        root = Path(tempfile.mkdtemp(prefix="sdk-return-before-effects-"))
        returned = threading.Event()
        collecting = threading.Event()
        release = threading.Event()
        gate_lock = threading.Lock()
        facts = {"errors": []}
        runtime = None
        driver = None
        cleanup_confirmed = False

        def handler(payload, context):
            facts["handler_thread"] = threading.current_thread()
            facts["return_wall"] = time.time()
            facts["deadline"] = next(
                item.deadline_at for item in context.budget_envelope.constraints
                if item.source == "execution"
            )
            returned.set()
            return {"ok": True}

        handler.__execution_kernel_revision__ = "return-before-effects-v1"
        original_effect_ids = HandlerEffects.effect_ids.fget

        def delayed_effect_ids(effects):
            claimed = False
            if (effects._lease.execution_id == "return-before-effects" and returned.is_set()
                    and threading.current_thread() is facts.get("handler_thread")):
                with gate_lock:
                    if not collecting.is_set():
                        facts["collection_wall"] = time.time()
                        collecting.set()
                        claimed = True
            if claimed:
                if not release.wait(8):
                    raise TimeoutError("effect collection gate was not released")
            return original_effect_ids(effects)

        try:
            runtime = Kernel.open_sqlite(root / "kernel.sqlite", {"work": handler}, isolation_mode="thread")
            runtime.submit(runtime.command("work", execution_id="return-before-effects",
                idempotency_key="return-before-effects", correlation_id="return-before-effects",
                timeout_seconds=2, payload={}))

            def drive():
                try:
                    facts["run"] = runtime.run_once(execution_id="return-before-effects")
                except BaseException:
                    facts["errors"].append(traceback.format_exc())

            with patch.object(HandlerEffects, "effect_ids", property(delayed_effect_ids)):
                driver = threading.Thread(target=drive, name="return-before-effects-driver")
                driver.start()
                handler_returned = returned.wait(5)
                collection_started = collecting.wait(5)
                if handler_returned and collection_started:
                    # Collection begins only after the actual handler call
                    # returned. Keep it blocked past the original deadline.
                    remaining = max(0.0, facts["deadline"] - time.time()) + .3
                    release.wait(remaining)
                    facts["before_release"] = runtime.kernel.get("return-before-effects")
                release.set()
                driver.join(10)
                if not driver.is_alive():
                    facts["after_release"] = runtime.kernel.get("return-before-effects")
        finally:
            release.set()
            if driver is not None:
                driver.join(10)
            if runtime is not None:
                try:
                    runtime.close()
                    cleanup_confirmed = driver is None or not driver.is_alive()
                except BaseException:
                    facts["errors"].append(traceback.format_exc())
            if cleanup_confirmed:
                shutil.rmtree(root)

        self.assertTrue(cleanup_confirmed, f"runtime cleanup unconfirmed; retained {root}: {facts['errors']}")
        self.assertEqual([], facts["errors"])
        self.assertTrue(handler_returned, "handler did not return")
        self.assertTrue(collection_started, "effect collection did not follow handler return")
        self.assertLess(facts["return_wall"], facts["deadline"], "handler returned after its deadline")
        self.assertLess(facts["collection_wall"], facts["deadline"],
                        "handler return was not observed before its deadline")
        self.assertIsNotNone(facts.get("run"), "runtime did not return a result")
        final = facts["after_release"]
        self.assertEqual("succeeded", final.state, f"returned handler was misclassified: {final.result}")
        self.assertIsNotNone(final.result)
        self.assertEqual({"ok": True}, final.result.value)
        self.assertEqual([], final.result.effect_ids)


if __name__ == "__main__":
    unittest.main()
