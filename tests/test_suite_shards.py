"""Verify duration-balanced installed-suite shard parsing and partitioning."""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import unittest

from tests._suite_shards import (
    _iter_leaves,
    _leaf_module,
    parse_shard_spec,
    partition_suite,
    plan_shards,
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


if __name__ == "__main__":
    unittest.main()
