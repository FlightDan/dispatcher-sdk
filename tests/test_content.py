import json
import sqlite3
import unittest

from dispatcher_sdk.content import (
    CONTENT_PREFIX,
    CONTENT_SCHEMA,
    ContentIntegrityError,
    ContentReadBudget,
    ContentSizeLimitError,
    MAX_DEPTH,
    decode_value,
    encode_value,
    _object_digest,
)
from dispatcher_sdk.orchestrator.contracts import canonical


class ContentCodecTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.addCleanup(self.connection.close)
        self.connection.executescript(CONTENT_SCHEMA)

    def object_count(self):
        return self.connection.execute(
            "SELECT count(*) FROM sdk_content_objects"
        ).fetchone()[0]

    def test_read_budget_is_shared_between_root_decodes(self):
        budget = ContentReadBudget(2)
        self.assertEqual(decode_value(self.connection, "1", read_budget=budget), 1)
        self.assertEqual(decode_value(self.connection, "2", read_budget=budget), 2)
        with self.assertRaises(ContentSizeLimitError):
            decode_value(self.connection, "3", read_budget=budget)

    def test_read_budget_rejects_an_object_before_fetching_its_body(self):
        encoded = encode_value(self.connection, {"value": "x" * 100}, threshold=1)
        statements = []
        self.connection.set_trace_callback(statements.append)
        with self.assertRaises(ContentSizeLimitError):
            decode_value(self.connection, encoded,
                         read_budget=ContentReadBudget(len(encoded.encode("utf-8"))))
        self.assertFalse(any(statement.startswith("SELECT encoded FROM sdk_content_objects")
                             for statement in statements))

    def test_round_trip_is_deterministic_and_uses_canonical_json_semantics(self):
        value = {
            "unicode": "雪とé",
            "values": [None, False, True, -3, 1.25, {"z": 1, "a": "first"}],
        }
        first = encode_value(self.connection, value, threshold=10_000)
        second = encode_value(self.connection, value, threshold=10_000)
        self.assertTrue(first.startswith(CONTENT_PREFIX))
        self.assertEqual(first, second)
        decoded = decode_value(self.connection, first)
        self.assertEqual(decoded, json.loads(canonical(value)))
        self.assertEqual(canonical(decoded), canonical(value))

    def test_stable_large_child_is_reused_when_a_sibling_changes(self):
        stable = "high-entropy-ish:" + "".join(chr(33 + index % 80) for index in range(300))
        first = encode_value(self.connection, {"blob": stable, "counter": "A"}, threshold=64)
        count_after_a = self.object_count()
        second = encode_value(self.connection, {"blob": stable, "counter": "B"}, threshold=64)
        count_after_b = self.object_count()
        third = encode_value(self.connection, {"blob": stable, "counter": "A"}, threshold=64)
        self.assertEqual(count_after_a, 2)
        self.assertEqual(count_after_b, 3)
        self.assertEqual(self.object_count(), 3)
        self.assertNotEqual(first, second)
        self.assertEqual(first, third)
        self.assertEqual(decode_value(self.connection, second)["blob"], stable)

    def test_typed_nodes_cannot_collide_with_user_reference_markers(self):
        value = {
            "ref": "0" * 64,
            "logical_bytes": 123,
            "nested": {"tag": "ref", "digest": "1" * 64},
            "list": ["ref", "2" * 64, 4],
        }
        encoded = encode_value(self.connection, value, threshold=20)
        self.assertEqual(decode_value(self.connection, encoded), value)

    def test_plain_json_is_a_legacy_fallback(self):
        encoded = canonical({"unencoded": ["legacy", 1], "雪": True})
        self.assertEqual(decode_value(self.connection, encoded), json.loads(encoded))
        self.assertEqual(self.object_count(), 0)

    def test_missing_object_is_an_integrity_error(self):
        encoded = encode_value(self.connection, "large value" * 20, threshold=16)
        self.connection.execute("DELETE FROM sdk_content_objects")
        with self.assertRaisesRegex(ContentIntegrityError, "missing"):
            decode_value(self.connection, encoded)

    def test_digest_and_length_metadata_are_verified(self):
        encoded = encode_value(self.connection, "large value" * 20, threshold=16)
        digest = self.connection.execute(
            "SELECT digest FROM sdk_content_objects"
        ).fetchone()[0]
        original = self.connection.execute(
            "SELECT encoded, logical_bytes FROM sdk_content_objects WHERE digest=?",
            (digest,),
        ).fetchone()

        self.connection.execute(
            "UPDATE sdk_content_objects SET encoded=? WHERE digest=?",
            (canonical(["string", "different large value"]), digest),
        )
        with self.assertRaisesRegex(ContentIntegrityError, "digest"):
            decode_value(self.connection, encoded)

        self.connection.execute(
            "UPDATE sdk_content_objects SET encoded=?, logical_bytes=? WHERE digest=?",
            (original[0], original[1] + 1, digest),
        )
        with self.assertRaisesRegex(ContentIntegrityError, "length"):
            decode_value(self.connection, encoded)

    def test_depth_and_logical_size_limits_apply_to_encode_and_decode(self):
        value = "payload" * 20
        encoded = encode_value(self.connection, value, threshold=16)
        with self.assertRaisesRegex(ContentIntegrityError, "maximum"):
            decode_value(self.connection, encoded, max_logical_bytes=32)
        with self.assertRaisesRegex(ValueError, "maximum"):
            encode_value(
                self.connection,
                value,
                threshold=16,
                max_logical_bytes=32,
            )

        nested = 0
        for _ in range(8):
            nested = [nested]
        deep_encoded = encode_value(
            self.connection, nested, threshold=10_000, max_depth=10
        )
        with self.assertRaisesRegex(ContentIntegrityError, "depth"):
            decode_value(self.connection, deep_encoded, max_depth=4)
        with self.assertRaisesRegex(ValueError, "depth"):
            encode_value(self.connection, nested, threshold=10_000, max_depth=4)

    def test_bad_typed_reference_is_rejected_without_marker_confusion(self):
        malformed = CONTENT_PREFIX + canonical(["ref", "not-a-digest", 1])
        with self.assertRaisesRegex(ContentIntegrityError, "reference"):
            decode_value(self.connection, malformed)

    def test_noncyclic_reference_chain_has_a_depth_limit(self):
        logical_bytes = len(canonical("end").encode("utf-8"))
        object_encoded = canonical(["string", "end"])
        digest = _object_digest(object_encoded)
        self.connection.execute(
            "INSERT INTO sdk_content_objects VALUES(?,?,?)",
            (digest, object_encoded, logical_bytes),
        )
        for _ in range(5):
            object_encoded = canonical(["ref", digest, logical_bytes])
            digest = _object_digest(object_encoded)
            self.connection.execute(
                "INSERT INTO sdk_content_objects VALUES(?,?,?)",
                (digest, object_encoded, logical_bytes),
            )
        root = CONTENT_PREFIX + canonical(["ref", digest, logical_bytes])
        with self.assertRaisesRegex(ContentIntegrityError, "reference chain"):
            decode_value(self.connection, root, max_depth=2)

    def test_oversized_stored_body_is_rejected_before_body_selection(self):
        digest = "a" * 64
        self.connection.execute(
            "INSERT INTO sdk_content_objects VALUES(?,?,?)",
            (digest, " " * 5000, 1),
        )
        root = CONTENT_PREFIX + canonical(["ref", digest, 1])
        statements = []
        self.connection.set_trace_callback(statements.append)
        try:
            with self.assertRaisesRegex(ContentIntegrityError, "encoded size"):
                decode_value(
                    self.connection,
                    root,
                    max_logical_bytes=1,
                    max_encoded_bytes=10_000,
                )
        finally:
            self.connection.set_trace_callback(None)
        self.assertTrue(any("length(CAST(encoded AS BLOB))" in sql for sql in statements))
        self.assertFalse(any("SELECT encoded FROM sdk_content_objects" in sql for sql in statements))

    def test_oversized_malformed_root_is_rejected_before_json_parsing(self):
        malformed = CONTENT_PREFIX + ("[" + " " * 1000)
        with self.assertRaisesRegex(ContentIntegrityError, "encoded size"):
            decode_value(
                self.connection,
                malformed,
                max_logical_bytes=100,
                max_encoded_bytes=100,
            )

    def test_threshold_one_reference_tree_round_trips_with_wire_budget(self):
        value = list(range(100))
        encoded = encode_value(
            self.connection,
            value,
            threshold=1,
            max_logical_bytes=1000,
            max_encoded_bytes=20_000,
        )
        self.assertEqual(
            decode_value(
                self.connection,
                encoded,
                max_logical_bytes=1000,
                max_encoded_bytes=20_000,
            ),
            value,
        )

    def test_depth_limit_round_trips_with_exact_reference_budget(self):
        value = None
        for _ in range(MAX_DEPTH):
            value = [value]

        encoded = encode_value(self.connection, value, threshold=1)

        self.assertEqual(self.object_count(), MAX_DEPTH)
        self.assertEqual(decode_value(self.connection, encoded), value)

    def test_object_writes_are_owned_by_the_callers_transaction(self):
        self.connection.commit()
        encode_value(self.connection, {"blob": "x" * 200}, threshold=16)
        self.assertTrue(self.connection.in_transaction)
        self.assertGreater(self.object_count(), 0)
        self.connection.rollback()
        self.assertEqual(self.object_count(), 0)

    def test_cycles_are_rejected_before_any_object_is_inserted(self):
        value = []
        value.append(value)
        with self.assertRaisesRegex(ValueError, "acyclic"):
            encode_value(self.connection, value, threshold=16)
        self.assertEqual(self.object_count(), 0)

    def test_scalar_canonical_bytes_matches_reference_semantics(self):
        import math
        import random
        import struct
        import sys

        from dispatcher_sdk.content import _canonical, _canonical_bytes

        class IntSub(int):
            pass

        class FloatSub(float):
            pass

        class StrSub(str):
            pass

        def ref_bytes(value):
            return len(_canonical(value).encode("utf-8"))

        scalars = [
            None,
            True,
            False,
            0,
            -0,
            1,
            -1,
            2**63 - 1,
            -(2**63),
            2**200,
            -(2**200),
            0.0,
            -0.0,
            1.0,
            -1.0,
            1e20,
            -1e-20,
            sys.float_info.min,
            sys.float_info.max,
            float.fromhex("0x1.0000000000001p-1022"),
            5e-324,
            "",
            "abc",
            'quote"slash\\back\b\f\n\r\t\x00\x1f',
            "".join(chr(i) for i in range(128)),
            "中文🐆",
            "mix\"\\中文\n\t\x07\u2028\u2029",
        ]
        for value in scalars:
            with self.subTest(value=repr(value)):
                self.assertEqual(_canonical_bytes(value), ref_bytes(value))

        for bad in (IntSub(42), FloatSub(1.5), StrSub("sub"), float("nan"), float("inf"), float("-inf"), object()):
            with self.subTest(bad=repr(bad)):
                with self.assertRaises(ValueError):
                    ref_bytes(bad)
                with self.assertRaises(ValueError):
                    _canonical_bytes(bad)

        rng = random.Random(20261130)
        for _ in range(1000):
            bits = rng.getrandbits(64)
            flt = struct.unpack("!d", struct.pack("!Q", bits))[0]
            if math.isfinite(flt):
                self.assertEqual(_canonical_bytes(flt), ref_bytes(flt))
            else:
                with self.assertRaises(ValueError):
                    _canonical_bytes(flt)

        with self.assertRaises(UnicodeEncodeError):
            _canonical_bytes("\ud800")

        old_limit = sys.get_int_max_str_digits() if hasattr(sys, "get_int_max_str_digits") else None
        if old_limit is not None:
            big = 10**641
            try:
                sys.set_int_max_str_digits(640)
                with self.assertRaises(ValueError) as ref_cm:
                    ref_bytes(big)
                with self.assertRaises(ValueError) as fast_cm:
                    _canonical_bytes(big)
                self.assertEqual(str(fast_cm.exception), str(ref_cm.exception))
                self.assertIsInstance(fast_cm.exception.__cause__, ValueError)
                self.assertIsInstance(ref_cm.exception.__cause__, ValueError)
            finally:
                sys.set_int_max_str_digits(old_limit)

    def test_differential_nested_values_and_chunked_containers(self):
        import random
        from dispatcher_sdk.content import (
            _canonical_bytes,
            _canonical_bytes_reference,
            decode_value_with_size,
        )

        rng = random.Random(20261130)

        def make_val(depth=0):
            if depth >= 4:
                choice = rng.randrange(5)
            else:
                choice = rng.randrange(7)
            if choice == 0:
                return None
            if choice == 1:
                return rng.choice([True, False])
            if choice == 2:
                return rng.randint(-10**9, 10**9)
            if choice == 3:
                return round(rng.uniform(-1e6, 1e6), 4)
            if choice == 4:
                chars = "abcXYZ0123\"\\\n\t雪🐆"
                return "".join(rng.choice(chars) for _ in range(rng.randrange(0, 24)))
            if choice == 5:
                return [make_val(depth + 1) for _ in range(rng.randrange(0, 5))]
            return {
                f"k{rng.randrange(0, 20)}_{i}": make_val(depth + 1)
                for i in range(rng.randrange(0, 5))
            }

        conn_fast = sqlite3.connect(":memory:")
        conn_ref = sqlite3.connect(":memory:")
        self.addCleanup(conn_fast.close)
        self.addCleanup(conn_ref.close)
        conn_fast.executescript(CONTENT_SCHEMA)
        conn_ref.executescript(CONTENT_SCHEMA)

        for idx in range(300):
            val = make_val()
            threshold = rng.choice([16, 64, 512, 4096])
            enc_fast = encode_value(conn_fast, val, threshold=threshold)
            # Compare against reference canonical byte sizing
            expected_size = _canonical_bytes_reference(val)
            decoded, measured_size = decode_value_with_size(conn_fast, enc_fast)
            self.assertEqual(decoded, val, f"mismatch at seed index {idx}")
            self.assertEqual(measured_size, expected_size, f"size mismatch at seed index {idx}")
            # Re-encode into second DB and verify identical root + object rows + cross-decode
            enc_ref = encode_value(conn_ref, val, threshold=threshold)
            self.assertEqual(enc_fast, enc_ref)
            self.assertEqual(decode_value(conn_ref, enc_fast), val)
        rows_fast = conn_fast.execute(
            "SELECT digest, encoded, logical_bytes FROM sdk_content_objects ORDER BY digest"
        ).fetchall()
        rows_ref = conn_ref.execute(
            "SELECT digest, encoded, logical_bytes FROM sdk_content_objects ORDER BY digest"
        ).fetchall()
        self.assertEqual(rows_fast, rows_ref)

        # Large chunked list & dict round-trip, exact logical size, and key-order tamper detection
        big_list = list(range(3500))
        enc_list = encode_value(self.connection, big_list)
        dec_list, size_list = decode_value_with_size(self.connection, enc_list)
        self.assertEqual(dec_list, big_list)
        self.assertEqual(size_list, _canonical_bytes_reference(big_list))
        # Verify chunked representation is actually used
        root_digest = json.loads(enc_list[len(CONTENT_PREFIX):])[1]
        root_obj = self.connection.execute(
            "SELECT encoded FROM sdk_content_objects WHERE digest=?", (root_digest,)
        ).fetchone()[0]
        self.assertEqual(json.loads(root_obj)[0], "list_chunks")

        big_dict = {f"key-{i:04d}": i for i in range(1500)}
        enc_dict = encode_value(self.connection, big_dict)
        dec_dict, size_dict = decode_value_with_size(self.connection, enc_dict)
        self.assertEqual(dec_dict, big_dict)
        self.assertEqual(size_dict, _canonical_bytes_reference(big_dict))
        dict_digest = json.loads(enc_dict[len(CONTENT_PREFIX):])[1]
        dict_obj = self.connection.execute(
            "SELECT encoded FROM sdk_content_objects WHERE digest=?", (dict_digest,)
        ).fetchone()[0]
        self.assertEqual(json.loads(dict_obj)[0], "dict_chunks")

        # Tamper a dict_chunks object with out-of-order chunks -> must fail closed!
        parsed_chunks = json.loads(dict_obj)
        swapped = ["dict_chunks", list(reversed(parsed_chunks[1]))]
        swapped_enc = canonical(swapped)
        swapped_dig = _object_digest(swapped_enc)
        self.connection.execute(
            "INSERT OR REPLACE INTO sdk_content_objects VALUES(?,?,?)",
            (swapped_dig, swapped_enc, size_dict),
        )
        bad_root = CONTENT_PREFIX + canonical(["ref", swapped_dig, size_dict])
        with self.assertRaisesRegex(ContentIntegrityError, "canonically ordered"):
            decode_value(self.connection, bad_root)

    def test_overflow_float_literal_rejected_and_deep_chunked_round_trip(self):
        from dispatcher_sdk import retention
        from dispatcher_sdk.content import _decode_plain_json
        from dispatcher_sdk.orchestrator.store import SCHEMA, execute_schema, initialize_storage_tracking

        # Overflowing float literals must never bypass strict finite JSON checks.
        for bad_json in ("1e1000", "-1e1000", "[1e500]", '{"x":1e400}'):
            with self.assertRaises(ContentIntegrityError):
                decode_value(self.connection, bad_json)
            with self.assertRaises(ContentIntegrityError):
                _decode_plain_json(bad_json)

        # Small-count list with large inline items (>64 KiB total) must still chunk.
        inline_conn = sqlite3.connect(":memory:")
        self.addCleanup(inline_conn.close)
        inline_conn.executescript(CONTENT_SCHEMA)
        items19 = ["x" * 3500 for _ in range(19)]
        enc19 = encode_value(inline_conn, items19)
        self.assertEqual(decode_value(inline_conn, enc19), items19)
        max_obj_bytes = inline_conn.execute(
            "SELECT MAX(length(CAST(encoded AS BLOB))) FROM sdk_content_objects"
        ).fetchone()[0]
        self.assertLessEqual(max_obj_bytes, 65536)

        # Deeply nested (depth 99) 2-level chunked list must encode, decode, and pass retention scan.
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        execute_schema(db, SCHEMA)
        initialize_storage_tracking(db)
        val = [0] * 140_000
        for _ in range(98):
            val = [val]
        enc_deep = encode_value(db, val)
        dec_deep = decode_value(db, enc_deep)
        cur = dec_deep
        for _ in range(98):
            self.assertEqual(len(cur), 1)
            cur = cur[0]
        self.assertEqual(len(cur), 140_000)
        db.execute("INSERT INTO sdk_runs(run_id, revision, state) VALUES ('r-deep', 1, 'running')")
        db.execute(
            "INSERT INTO sdk_run_items(run_id, section, item_key, value) "
            "VALUES ('r-deep', 'root', 'application_state', ?)",
            (enc_deep,),
        )
        scanner = retention._Scanner(db, None, byte_limit=None)
        meta, reachable = retention._scan_content_reachability(db, scanner, set(), set())
        self.assertEqual(set(meta), reachable)


if __name__ == "__main__":
    unittest.main()
