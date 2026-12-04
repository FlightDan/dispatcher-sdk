"""Dedicated large-scale streaming retention benchmark/scale test."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

from dispatcher_sdk.content import CONTENT_PREFIX, _object_digest
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.retention import RetentionPolicy, apply_retention, plan_retention


def _echo_handler(payload, context):
    del context
    return {"echo": payload}


def _canonical_blob(text: str) -> tuple[str, str, int]:
    encoded = json.dumps(["string", text], separators=(",", ":"), ensure_ascii=True)
    return _object_digest(encoded), encoded, len(json.dumps(text, separators=(",", ":"), ensure_ascii=True).encode("utf-8"))


class SlidingWindowScalePerfTests(unittest.TestCase):
    def test_streaming_retention_bypasses_100k_rows_and_64mib_cliffs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "big.sqlite3"
            with Orchestrator.open_sqlite(db, {"echo": _echo_handler}, isolation_mode="thread") as orch:
                orch.create_run("run-big", command_id="create")
                orch.create_run("run-keep", command_id="create")
                orch.apply_operations(
                    "run-keep",
                    command_id="keep-state",
                    expected_revision=0,
                    operations=[],
                    application_state={"keep": True},
                )

                # Bulk-insert >100,000 revisions + history rows and >64 MiB canonical content objects.
                conn = sqlite3.connect(db, timeout=30)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    now = time.time()
                    rev_rows = [("run-big", rev) for rev in range(1, 100_051)]
                    conn.executemany("INSERT INTO sdk_run_revisions VALUES(?,?)", rev_rows)
                    rev_time_rows = [
                        ("revision", json.dumps(["run-big", rev], separators=(",", ":")), now)
                        for rev in range(1, 100_051)
                    ]
                    conn.executemany(
                        "INSERT OR IGNORE INTO sdk_retention_times(category,record_key,created_at) VALUES(?,?,?)",
                        rev_time_rows,
                    )
                    # Build >64 MiB of canonical content objects (135 x 520 KiB ~ 70 MiB).
                    obj_rows = []
                    digests = []
                    for i in range(135):
                        d, enc, lbytes = _canonical_blob(f"{i:04d}:" + ("A" * 520_000))
                        obj_rows.append((d, enc, lbytes))
                        digests.append((d, lbytes))
                    conn.executemany(
                        "INSERT OR IGNORE INTO sdk_content_objects(digest,encoded,logical_bytes) VALUES(?,?,?)",
                        obj_rows,
                    )
                    # Point revisions 1..134 to content refs, and latest revision 100050 to digest[-1].
                    hist_rows = []
                    for idx in range(134):
                        d, lbytes = digests[idx]
                        ref_str = CONTENT_PREFIX + json.dumps(["ref", d, lbytes], separators=(",", ":"))
                        hist_rows.append(("run-big", "root", "application_state", idx + 1, ref_str))
                    retained_d, retained_lb = digests[-1]
                    retained_ref = CONTENT_PREFIX + json.dumps(["ref", retained_d, retained_lb], separators=(",", ":"))
                    hist_rows.append(("run-big", "root", "application_state", 100_050, retained_ref))
                    conn.executemany(
                        "INSERT OR REPLACE INTO sdk_run_history(run_id,section,item_key,revision,value) VALUES(?,?,?,?,?)",
                        hist_rows,
                    )
                    conn.execute(
                        "INSERT OR REPLACE INTO sdk_run_items(run_id,section,item_key,value) VALUES('run-big','root','application_state',?)",
                        (retained_ref,),
                    )
                    conn.execute("UPDATE sdk_runs SET revision=100050 WHERE run_id='run-big'")
                    conn.commit()
                finally:
                    conn.close()

            policy = RetentionPolicy.sliding_window(
                history_revisions=2,
                decision_events=2,
                command_receipts=None,
                observation_events=None,
            )
            plan = plan_retention(db, "run-big", policy)
            self.assertTrue(plan["applicable"], plan)
            self.assertTrue(plan["scan"].get("streaming"))
            self.assertEqual(plan["scan"]["limit"], 0)
            self.assertGreater(plan["scan"]["rows_scanned"], 100_000)
            self.assertGreater(plan["scan"]["stored_bytes_scanned"], 64 * 1024 * 1024)
            # history_revisions=2 retains revision 100049 and its baseline object at revision 134, leaving 133 GC candidates.
            self.assertEqual(len(plan["candidates"]["content_objects"]), 133)

            with maintenance_lease(db, "test-gc", "sliding_window_big") as lease:
                res = apply_retention(db, plan, lease=lease)
            self.assertEqual(res["deleted"]["content_objects"], 133)
            self.assertGreater(res["deleted"]["revisions"], 100_000)

            with Orchestrator.open_sqlite(db, {"echo": _echo_handler}, isolation_mode="thread") as orch2:
                self.assertEqual(orch2.get_run("run-keep")["application_state"], {"keep": True})
                snap = orch2.get_run("run-big")
                self.assertEqual(snap["revision"], 100_050)
                self.assertTrue(snap["application_state"].startswith("0134:"))


if __name__ == "__main__":
    unittest.main()
