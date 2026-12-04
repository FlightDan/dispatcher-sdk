"""Smoke test for the segmented Orchestrator and AgentApp phase latency benchmark."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "benchmark_entrypoint_phases.py"


class EntrypointPhaseBenchmarkTests(unittest.TestCase):
    def test_benchmark_entrypoint_phases_smoke(self) -> None:
        env = os.environ.copy()
        src = str(ROOT / "src")
        existing = env.get("PYTHONPATH")
        env["PYTHONPATH"] = src if not existing else src + os.pathsep + existing

        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "phase-bench.json"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--iterations",
                    "2",
                    "--warmup",
                    "1",
                    "--durability",
                    "tiered",
                    "--json-out",
                    str(out_path),
                ],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr or proc.stdout)
            report = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(report, json.loads(proc.stdout))
            workloads = report["workloads"]
            self.assertEqual(set(workloads), {"orchestrator_two_task", "agent_two_role"})
            for name, entry in workloads.items():
                self.assertEqual(len(entry["samples"]), 2, name)
                summary = entry["summary_ms"]
                for phase in (
                    "submit_or_invoke_ms",
                    "first_step_ms",
                    "handoff_and_second_step_ms",
                    "caller_result_read_ms",
                    "total_ms",
                ):
                    self.assertGreater(summary[phase]["mean"], 0.0, (name, phase))
                    self.assertGreater(summary[phase]["p50"], 0.0, (name, phase))


if __name__ == "__main__":
    unittest.main()
