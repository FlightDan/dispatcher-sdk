import unittest
from dataclasses import FrozenInstanceError
import tempfile
from pathlib import Path
from unittest.mock import patch
import time

from dispatcher_sdk.agents.capabilities import (
    CapabilityError, IsolationRequirement, RuntimeCapabilities, negotiate_isolation,
)


class CapabilityTests(unittest.TestCase):
    def test_actual_host_and_adapter_refuse_before_any_runtime_launch(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeRequest
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        calls = []
        class ClaimedBackend:
            def capabilities(self):
                return {"strict": True, "backend": "untrusted-claim"}
            def execute(self, request, context):
                calls.append(request.invocation_id)
                raise AssertionError("strict business execution must not start")
        spec = ApplicationSpec({"role": {"runtime": {"model": "test/model"}, "files": {"mode": "strict"}}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=Path(directory) / "app", adapter=ClaimedBackend()) as app:
                with self.assertRaises(CapabilityError) as error:
                    app.role("task", request_id="strict-refused")
                self.assertEqual(error.exception.code, "strict_backend_unavailable")
                self.assertIsNone(app.store.by_request("strict-refused"))
                self.assertEqual(calls, [])
            request = RuntimeRequest("test", "role", spec.agent("role").to_dict(), "task", {},
                Path(directory), Path(directory) / "runtime", None, time.time() + 10)
            with patch("subprocess.Popen") as launch, self.assertRaises(CapabilityError):
                OpenCodeAdapter().execute(request, object())
            launch.assert_not_called()

    def test_typed_roundtrip_and_tools_boundary(self):
        caps = RuntimeCapabilities.from_mapping({"schema_version": 1, "sdk_file_tools": True})
        self.assertEqual(RuntimeCapabilities.from_mapping(caps.to_mapping()), caps)
        grant = negotiate_isolation(IsolationRequirement(), caps)
        self.assertEqual((grant.mode, grant.guarantee), ("tools", "sdk_file_tools_only"))
        with self.assertRaises(FrozenInstanceError):
            caps.sdk_file_tools = False

    def test_strict_refuses_before_execute(self):
        calls = []
        def launch(requirement, caps):
            negotiate_isolation(requirement, caps)
            calls.append("execute")
        with self.assertRaises(CapabilityError) as error:
            launch(IsolationRequirement("strict"), RuntimeCapabilities(True))
        self.assertEqual(error.exception.code, "strict_backend_unavailable")
        self.assertEqual(calls, [])

    def test_bad_reports_and_claims_fail_closed(self):
        bad = [None, {}, {"sdk_file_tools": True},
               {"schema_version": 2, "sdk_file_tools": True},
               {"schema_version": True, "sdk_file_tools": True},
               {"schema_version": 1, "sdk_file_tools": 1},
               {"schema_version": 1, "sdk_file_tools": True, "strict": True},
               {"schema_version": 1, "sdk_file_tools": True, "backend": "fake"}]
        for report in bad:
            with self.subTest(report=report), self.assertRaises(CapabilityError) as error:
                RuntimeCapabilities.from_mapping(report)
            self.assertEqual(error.exception.code, "invalid_runtime_capabilities")
        with self.assertRaises(CapabilityError):
            negotiate_isolation(IsolationRequirement(), {"sdk_file_tools": True})
        with self.assertRaises(CapabilityError):
            IsolationRequirement("unknown")
        with self.assertRaises(CapabilityError) as error:
            negotiate_isolation(IsolationRequirement(), RuntimeCapabilities(False))
        self.assertEqual(error.exception.code, "sdk_file_tools_unavailable")


if __name__ == "__main__":
    unittest.main()
