"""Verify duration-balanced installed-suite shard parsing and partitioning."""
from __future__ import annotations

from collections import Counter
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tests._suite_shards import (
    LOCAL_PERF_AND_CONTENTION_MODULES,
    _iter_leaves,
    _leaf_module,
    filter_ci_suite,
    main as shard_cli_main,
    parse_shard_spec,
    partition_suite,
    plan_shards,
    select_perf_suite,
)


class SuiteShardTests(unittest.TestCase):
    def test_parse_shard_spec_accepts_empty_legacy_and_explicit_specs(self):
        self.assertIsNone(parse_shard_spec(None))
        self.assertIsNone(parse_shard_spec(""))
        self.assertEqual(parse_shard_spec("1"), (1, 2))
        self.assertEqual(parse_shard_spec("2"), (2, 2))
        self.assertEqual(parse_shard_spec("1/1"), (1, 1))
        self.assertEqual(parse_shard_spec("1/2"), (1, 2))
        self.assertEqual(parse_shard_spec("2/2"), (2, 2))
        self.assertEqual(parse_shard_spec("1/4"), (1, 4))
        self.assertEqual(parse_shard_spec("4/4"), (4, 4))

    def test_parse_shard_spec_rejects_malformed_and_out_of_range_specs(self):
        for bad in ("0", "3", "0/2", "3/2", "1/0", "1/33", " 1/2", "1/2 ", "abc", "1/", "/2"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    parse_shard_spec(bad)

    def test_partition_suite_preserves_module_grouping_and_non_empty_small_shards(self):
        class _DummyCaseA(unittest.TestCase):
            def test_one(self):
                pass

            def test_two(self):
                pass

        class _DummyCaseB(unittest.TestCase):
            def test_one(self):
                pass

        class _DummyCaseC(unittest.TestCase):
            def test_one(self):
                pass

        class _DummyCaseD(unittest.TestCase):
            def test_one(self):
                pass

        _DummyCaseA.__module__ = "test_synthetic_alpha"
        _DummyCaseB.__module__ = "test_synthetic_beta"
        _DummyCaseC.__module__ = "test_synthetic_gamma"
        _DummyCaseD.__module__ = "test_synthetic_delta"

        loader = unittest.TestLoader()
        module_suites = [
            loader.loadTestsFromTestCase(cls)
            for cls in (_DummyCaseA, _DummyCaseB, _DummyCaseC, _DummyCaseD)
        ]
        full = unittest.TestSuite(module_suites)

        for total_shards in (2, 4):
            for os_name in ("posix", "nt"):
                with self.subTest(total_shards=total_shards, os_name=os_name):
                    shards, _, head_start = plan_shards(full, total_shards, os_name=os_name)
                    self.assertEqual(head_start, 0.0)
                    self.assertEqual(len(shards), total_shards)
                    seen_ids = []
                    for idx in range(1, total_shards + 1):
                        selected = partition_suite(full, f"{idx}/{total_shards}", os_name=os_name)
                        self.assertGreater(selected.countTestCases(), 0)
                        self.assertEqual(
                            [t.id() for t in _iter_leaves(selected)],
                            [t.id() for t in _iter_leaves(shards[idx - 1])],
                        )
                        shard_ids = [t.id() for t in _iter_leaves(selected)]
                        # Module fixtures stay together on one shard.
                        alpha_ids = [tid for tid in shard_ids if tid.startswith("test_synthetic_alpha.")]
                        if alpha_ids:
                            self.assertEqual(len(alpha_ids), 2)
                        seen_ids.extend(shard_ids)
                    self.assertEqual(Counter(seen_ids), Counter(t.id() for t in _iter_leaves(full)))

        with self.assertRaises(ValueError):
            partition_suite(full, "1/5", os_name="posix")
        with self.assertRaises(ValueError):
            partition_suite(full, "", os_name="posix")

    def test_discovered_installed_suite_partitions_completely_and_balances_loads(self):
        tests_dir = Path(__file__).resolve().parent
        excluded = {
            "test_packaging",
            "test_execution_kernel_isolated_consumer",
            "test_isolated_consumer_diagnostics",
        }
        discovered = unittest.TestLoader().discover(str(tests_dir))
        installed_items = []
        for item in discovered:
            leaves = _iter_leaves(item)
            mods = {_leaf_module(leaf) for leaf in leaves}
            if mods and mods <= excluded:
                continue
            installed_items.append(item)
        full = unittest.TestSuite(installed_items)
        full_counter = Counter(t.id() for t in _iter_leaves(full))
        self.assertGreater(len(installed_items), 100)

        for total_shards, os_name in ((2, "posix"), (4, "nt")):
            with self.subTest(total_shards=total_shards, os_name=os_name):
                shards, loads, head_start = plan_shards(full, total_shards, os_name=os_name)
                self.assertGreater(head_start, 0.0)
                self.assertEqual(len(shards), total_shards)
                combined = Counter()
                for idx in range(1, total_shards + 1):
                    selected = partition_suite(full, f"{idx}/{total_shards}", os_name=os_name)
                    self.assertGreater(selected.countTestCases(), 0)
                    leaves = _iter_leaves(selected)
                    self.assertEqual(
                        [t.id() for t in leaves],
                        [t.id() for t in _iter_leaves(shards[idx - 1])],
                    )
                    combined.update(t.id() for t in leaves)
                self.assertEqual(combined, full_counter)
                self.assertLessEqual(max(loads) - min(loads), 30.0, loads)

    def test_ci_perf_filter_partitions_cleanly_and_balances_shards(self):
        tests_dir = Path(__file__).resolve().parent
        existing_modules = {path.stem for path in tests_dir.glob("test_*.py")}
        missing = LOCAL_PERF_AND_CONTENTION_MODULES - existing_modules
        self.assertEqual(missing, frozenset(), f"Unknown modules in perf list: {sorted(missing)}")

        excluded = {
            "test_packaging",
            "test_execution_kernel_isolated_consumer",
            "test_isolated_consumer_diagnostics",
        }
        discovered = unittest.TestLoader().discover(str(tests_dir))
        installed_items = []
        for item in discovered:
            leaves = _iter_leaves(item)
            mods = {_leaf_module(leaf) for leaf in leaves}
            if mods and mods <= excluded:
                continue
            installed_items.append(item)
        full = unittest.TestSuite(installed_items)

        ci_suite = filter_ci_suite(full)
        perf_suite = select_perf_suite(full)
        ci_ids = Counter(t.id() for t in _iter_leaves(ci_suite))
        perf_ids = Counter(t.id() for t in _iter_leaves(perf_suite))
        full_ids = Counter(t.id() for t in _iter_leaves(full))

        self.assertFalse(ci_ids.keys() & perf_ids.keys())
        self.assertEqual(ci_ids + perf_ids, full_ids)
        self.assertGreaterEqual(len(list(ci_suite)), 400)
        self.assertEqual(len(list(perf_suite)), len(LOCAL_PERF_AND_CONTENTION_MODULES))

        for total_shards, os_name in ((2, "posix"), (4, "nt")):
            with self.subTest(total_shards=total_shards, os_name=os_name):
                shards, loads, head_start = plan_shards(ci_suite, total_shards, os_name=os_name)
                self.assertGreater(head_start, 0.0)
                self.assertEqual(len(shards), total_shards)
                combined = Counter()
                for idx in range(1, total_shards + 1):
                    selected = partition_suite(ci_suite, f"{idx}/{total_shards}", os_name=os_name)
                    self.assertGreater(selected.countTestCases(), 0)
                    combined.update(t.id() for t in _iter_leaves(selected))
                self.assertEqual(combined, ci_ids)
                self.assertLessEqual(max(loads) - min(loads), 30.0, loads)

    def test_cli_list_perf_prints_all_local_perf_modules(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            rc = shard_cli_main(["--list-perf"])
        self.assertEqual(rc, 0)
        lines = [line.strip() for line in buffer.getvalue().splitlines() if line.strip()]
        self.assertEqual(lines, sorted(LOCAL_PERF_AND_CONTENTION_MODULES))

    def test_cli_run_perf_writes_structured_json_report(self):
        class _MiniPerfCase(unittest.TestCase):
            def test_ok(self):
                pass

            def test_skip(self):
                self.skipTest("optional hardware absent")

        _MiniPerfCase.__module__ = "test_wal_concurrency_perf"
        mini_suite = unittest.defaultTestLoader.loadTestsFromTestCase(_MiniPerfCase)

        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "nested" / "perf-report.json"
            stderr_buf = io.StringIO()
            with (
                patch("tests._suite_shards.unittest.defaultTestLoader.discover", return_value=mini_suite),
                patch("tests._suite_shards.select_perf_suite", return_value=mini_suite),
                contextlib.redirect_stderr(stderr_buf),
            ):
                rc = shard_cli_main(["--run-perf", "--json-report", str(report_path)])
            self.assertEqual(rc, 0)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"])
            self.assertEqual(report["tests_run"], 2)
            self.assertEqual(report["passed"], 1)
            self.assertEqual(report["skipped"], 1)
            self.assertEqual(report["failures"], 0)
            self.assertEqual(report["errors"], 0)
            self.assertEqual(report["modules"], sorted(LOCAL_PERF_AND_CONTENTION_MODULES))
            self.assertEqual([case["status"] for case in report["cases"]], ["passed", "skipped"])
            self.assertIn("optional hardware absent", report["cases"][1]["detail"])


if __name__ == "__main__":
    unittest.main()
