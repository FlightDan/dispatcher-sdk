"""The supervisor and Kernel can be imported in either order in a fresh process."""
import subprocess
import sys
import unittest


class StallSupervisionImportTests(unittest.TestCase):
    def test_import_orders_in_fresh_interpreters(self):
        for first, second in (
            ("dispatcher_sdk.observability.supervision", "dispatcher_sdk.execution_kernel"),
            ("dispatcher_sdk.execution_kernel", "dispatcher_sdk.observability.supervision"),
        ):
            with self.subTest(first=first):
                code = (
                    "import importlib\n"
                    f"importlib.import_module({first!r})\n"
                    f"importlib.import_module({second!r})\n"
                    "from dispatcher_sdk.observability.supervision import StallSupervisor\n"
                    "from dispatcher_sdk.execution_kernel import Kernel, Runtime\n"
                    "assert StallSupervisor and Kernel and Runtime\n"
                )
                result = subprocess.run([sys.executable, "-c", code], capture_output=True,
                                        text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
