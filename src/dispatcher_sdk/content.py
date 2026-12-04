"""Content-addressed storage for strict JSON values.

The codec deliberately has no schema-management or transaction-management
side effects.  Callers install ``CONTENT_SCHEMA`` and commit or roll back the
transaction containing :func:`encode_value`.
"""

from __future__ import annotations

import hashlib
import json
from json.encoder import encode_basestring
import math
import re
import sqlite3
from typing import Any

from ._sqlite_errors import DispatcherError


class ContentReadBudget:
    """A cumulative encoded-byte allowance shared across decoded values.

    Each root, fetched object body, and re-materialized object consumes bytes.
    This complements the per-value logical/depth limits and changes no encoding.
    """

    def __init__(self, max_encoded_bytes: int):
        self.remaining = _positive_integer(max_encoded_bytes, "max_encoded_bytes")

    def consume(self, byte_count: int) -> None:
        if type(byte_count) is not int or byte_count < 0:
            raise ValueError("byte_count must be a nonnegative integer")
        if byte_count > self.remaining:
            raise ContentSizeLimitError("content exceeds maximum cumulative encoded read budget")
        self.remaining -= byte_count

CONTENT_SCHEMA = """
CREATE TABLE sdk_content_objects(
    digest TEXT PRIMARY KEY,
    encoded TEXT NOT NULL,
    logical_bytes INTEGER NOT NULL
);
"""

CONTENT_PREFIX = "sdk-content-v1:"
DEFAULT_THRESHOLD = 4 * 1024
MAX_LOGICAL_BYTES = 128 * 1024 * 1024
MAX_ENCODED_BYTES = 256 * 1024 * 1024
MAX_DEPTH = 100

_CHUNK_MAX_ITEMS = 512
_CHUNK_TRIGGER_ITEMS = 512
_CHUNK_TARGET_ENCODED_BYTES = 64 * 1024
_CHUNK_MAX_REFS = 256
_MAX_CHUNK_TREE_DEPTH = 16

_DIGEST_DOMAIN = b"dispatcher-sdk-content-object-v1\x00"
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")


class ContentIntegrityError(DispatcherError, ValueError):
    """Stored content is missing, malformed, or fails an integrity check."""


class ContentSizeLimitError(ContentIntegrityError):
    """A logical, encoded or cumulative byte allowance was exceeded."""


def _positive_integer(value: Any, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{label} must be a positive integer")
    return value


def _canonical(value: Any) -> str:
    """Match orchestrator.contracts.canonical without importing that package."""

    def validate(item: Any) -> None:
        if item is None or type(item) in {bool, str, int, float}:
            return
        if type(item) is list:
            for child in item:
                validate(child)
            return
        if type(item) is dict and all(type(key) is str for key in item):
            for child in item.values():
                validate(child)
            return
        raise ValueError("value must be strict JSON with string object keys")

    try:
        validate(value)
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (RecursionError, ValueError, TypeError) as exc:
        raise ValueError("value must be finite, acyclic strict JSON") from exc


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non-finite JSON constant: {token}")


def _parse_finite_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        raise ValueError(f"non-finite JSON float: {token}")
    return value


def _dump_trusted_ast(node: Any) -> str:
    """Serialize an already-validated strict JSON AST without pure-Python re-validation."""
    return json.dumps(
        node,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _canonical_bytes_reference(value: Any) -> int:
    return len(_canonical(value).encode("utf-8"))


def _canonical_bytes(value: Any) -> int:
    value_type = type(value)
    if value_type is str:
        encoded = encode_basestring(value)
        if encoded.isascii():
            return len(encoded)
        return len(encoded.encode("utf-8"))
    if value_type is int:
        try:
            return len(str(value))
        except ValueError as exc:
            raise ValueError("value must be finite, acyclic strict JSON") from exc
    if value is None:
        return 4
    if value_type is bool:
        return 4 if value else 5
    if value_type is float and math.isfinite(value):
        return len(repr(value))
    return _canonical_bytes_reference(value)


def _object_digest(encoded: str) -> str:
    return hashlib.sha256(_DIGEST_DOMAIN + encoded.encode("utf-8")).hexdigest()


def _encoded_limit(maximum: int, requested: int) -> int:
    # Tiny logical budgets should also impose a small physical budget, while
    # retaining enough headroom for typed/ref nodes at threshold=1.
    derived = max(4096, maximum * 128 + 1024)
    return min(requested, derived)


def _utf8_size_with_limit(value: str, limit: int) -> int:
    """Measure UTF-8 without allocating one encoded copy of the whole string."""
    if len(value) > limit:
        return limit + 1
    if value.isascii():
        return len(value)
    total = 0
    for offset in range(0, len(value), 64 * 1024):
        total += len(value[offset : offset + 64 * 1024].encode("utf-8"))
        if total > limit:
            return total
    return total


class _Encoder:
    def __init__(
        self,
        threshold: int,
        maximum: int,
        encoded_limit: int,
        max_depth: int,
        *,
        allow_chunks: bool = True,
    ):
        self.threshold = threshold
        self.maximum = maximum
        self.encoded_limit = encoded_limit
        self.max_depth = max_depth
        self.allow_chunks = allow_chunks
        self.active: set[int] = set()
        self.objects: dict[str, tuple[str, int]] = {}

    def build(self, value: Any, depth: int = 0) -> tuple[list[Any], int, int]:
        if depth > self.max_depth:
            raise ValueError(f"JSON value exceeds maximum depth {self.max_depth}")

        value_type = type(value)
        ref_height = 0
        if value is None:
            node: list[Any] = ["null"]
            logical_bytes = 4
        elif value_type is bool:
            node = ["bool", value]
            logical_bytes = 4 if value else 5
        elif value_type is int:
            node = ["int", value]
            logical_bytes = _canonical_bytes(value)
        elif value_type is float:
            if not math.isfinite(value):
                raise ValueError("value must be finite, acyclic strict JSON")
            node = ["float", value]
            logical_bytes = len(repr(value))
        elif value_type is str:
            node = ["string", value]
            logical_bytes = _canonical_bytes(value)
        elif value_type is list:
            node, logical_bytes, ref_height = self._list(value, depth)
        elif value_type is dict:
            node, logical_bytes, ref_height = self._dict(value, depth)
        else:
            raise ValueError("value must be strict JSON with string object keys")

        if logical_bytes > self.maximum:
            raise ValueError(
                f"JSON value is {logical_bytes} bytes; maximum is {self.maximum}"
            )
        # Keep the deepest logical node (and chunked trees near max_depth)
        # inline so total reference-chain depth never exceeds max_depth.
        if logical_bytes >= self.threshold and depth + 1 + ref_height <= self.max_depth:
            return self._store_object(node, logical_bytes), logical_bytes, ref_height + 1
        return node, logical_bytes, ref_height

    def _store_object(self, node: list[Any], logical_bytes: int) -> list[Any]:
        encoded = _dump_trusted_ast(node)
        if _utf8_size_with_limit(encoded, self.encoded_limit) > self.encoded_limit:
            raise ValueError(
                f"encoded content exceeds maximum size {self.encoded_limit} bytes"
            )
        digest = _object_digest(encoded)
        existing = self.objects.get(digest)
        record = (encoded, logical_bytes)
        if existing is not None and existing != record:
            raise ContentIntegrityError("content digest collision")
        self.objects[digest] = record
        return ["ref", digest, logical_bytes]

    @staticmethod
    def _estimate_node_encoded_bytes(node: list[Any], logical_bytes: int) -> int:
        tag = node[0]
        if tag == "ref":
            return 84
        if tag in ("list", "dict", "list_chunks", "dict_chunks"):
            return logical_bytes * 2 + 32
        return logical_bytes + 12

    def _group_chunk_refs(
        self, tag: str, chunk_refs: list[list[Any]], *, max_extra_levels: int
    ) -> tuple[list[list[Any]], int]:
        extra = 0
        while len(chunk_refs) > _CHUNK_MAX_REFS and extra < max_extra_levels:
            next_level: list[list[Any]] = []
            for start in range(0, len(chunk_refs), _CHUNK_MAX_REFS):
                grp = chunk_refs[start : start + _CHUNK_MAX_REFS]
                grp_bytes = 2
                for idx, ref_node in enumerate(grp):
                    grp_bytes += (ref_node[2] - 2) + (1 if idx else 0)
                next_level.append(self._store_object([tag, grp], grp_bytes))
            chunk_refs = next_level
            extra += 1
        return chunk_refs, extra

    def _list(self, value: list[Any], depth: int) -> tuple[list[Any], int, int]:
        identity = id(value)
        if identity in self.active:
            raise ValueError("value must be finite, acyclic strict JSON")
        self.active.add(identity)
        try:
            n = len(value)
            if n == 0:
                return ["list", []], 2, 0
            children: list[list[Any]] = []
            maximum = self.maximum
            next_depth = depth + 1
            build = self.build
            child_ref_height = 0
            if n <= _CHUNK_TRIGGER_ITEMS or not self.allow_chunks:
                logical_bytes = 2
                child_sizes: list[int] | None = None
                for index, item in enumerate(value):
                    child, child_bytes, c_ref_h = build(item, next_depth)
                    if c_ref_h > child_ref_height:
                        child_ref_height = c_ref_h
                    children.append(child)
                    logical_bytes += child_bytes + (1 if index else 0)
                    if logical_bytes > maximum:
                        raise ValueError(
                            f"JSON value exceeds maximum size {maximum} bytes"
                        )
                    if self.allow_chunks:
                        if child_sizes is not None:
                            child_sizes.append(child_bytes)
                        elif logical_bytes > _CHUNK_TARGET_ENCODED_BYTES // 2 and n > 1:
                            # Switch to tracking sizes only if this small-count list has large inline elements
                            child_sizes = [0] * index + [child_bytes]
                available_chunk_levels = self.max_depth - depth - child_ref_height
                if not self.allow_chunks or child_sizes is None or available_chunk_levels < 1:
                    return ["list", children], logical_bytes, child_ref_height
                # Re-measure exact logical sizes for the prefix before checking chunk threshold
                exact_sizes = [
                    c[2] if c[0] == "ref" else (b if b else _node_logical_size(c))
                    for c, b in zip(children, child_sizes)
                ]
                if (
                    sum(self._estimate_node_encoded_bytes(c, b) + 1 for c, b in zip(children, exact_sizes)) + 16
                    <= _CHUNK_TARGET_ENCODED_BYTES
                ):
                    return ["list", children], logical_bytes, child_ref_height
                chunk_node, chunk_bytes, chunk_levels = self._chunk_list(
                    children, exact_sizes, logical_bytes, max_ref_levels=available_chunk_levels
                )
                return chunk_node, chunk_bytes, child_ref_height + chunk_levels
            child_sizes_large: list[int] = []
            logical_bytes = 2
            for index, item in enumerate(value):
                child, child_bytes, c_ref_h = build(item, next_depth)
                if c_ref_h > child_ref_height:
                    child_ref_height = c_ref_h
                children.append(child)
                child_sizes_large.append(child_bytes)
                logical_bytes += child_bytes + (1 if index else 0)
                if logical_bytes > maximum:
                    raise ValueError(
                        f"JSON value exceeds maximum size {maximum} bytes"
                    )
            available_chunk_levels = self.max_depth - depth - child_ref_height
            if available_chunk_levels >= 1:
                chunk_node, chunk_bytes, chunk_levels = self._chunk_list(
                    children, child_sizes_large, logical_bytes, max_ref_levels=available_chunk_levels
                )
                return chunk_node, chunk_bytes, child_ref_height + chunk_levels
            return ["list", children], logical_bytes, child_ref_height
        finally:
            self.active.remove(identity)

    def _chunk_list(
        self,
        children: list[list[Any]],
        child_sizes: list[int],
        logical_bytes: int,
        *,
        max_ref_levels: int,
    ) -> tuple[list[Any], int, int]:
        chunk_refs: list[list[Any]] = []
        cur_items: list[list[Any]] = []
        cur_logical = 2
        cur_est = 16
        est_fn = self._estimate_node_encoded_bytes
        for child, c_bytes in zip(children, child_sizes):
            c_est = est_fn(child, c_bytes)
            if cur_items and (
                len(cur_items) >= _CHUNK_MAX_ITEMS
                or cur_est + c_est + 1 > _CHUNK_TARGET_ENCODED_BYTES
            ):
                chunk_refs.append(self._store_object(["list", cur_items], cur_logical))
                cur_items = []
                cur_logical = 2
                cur_est = 16
            cur_logical += c_bytes + (1 if cur_items else 0)
            cur_est += c_est + 1
            cur_items.append(child)
        if cur_items:
            chunk_refs.append(self._store_object(["list", cur_items], cur_logical))
        chunk_refs, extra_levels = self._group_chunk_refs(
            "list_chunks", chunk_refs, max_extra_levels=max(0, min(_MAX_CHUNK_TREE_DEPTH - 1, max_ref_levels - 1))
        )
        return ["list_chunks", chunk_refs], logical_bytes, 1 + extra_levels

    def _dict(self, value: dict[str, Any], depth: int) -> tuple[list[Any], int, int]:
        for key in value:
            if type(key) is not str:
                raise ValueError("value must be strict JSON with string object keys")
        identity = id(value)
        if identity in self.active:
            raise ValueError("value must be finite, acyclic strict JSON")
        self.active.add(identity)
        try:
            n = len(value)
            if n == 0:
                return ["dict", []], 2, 0
            entries: list[list[Any]] = []
            maximum = self.maximum
            next_depth = depth + 1
            build = self.build
            sorted_keys = sorted(value)
            child_ref_height = 0
            if n <= _CHUNK_TRIGGER_ITEMS or not self.allow_chunks:
                logical_bytes = 2
                entry_sizes: list[int] | None = None
                for index, key in enumerate(sorted_keys):
                    child, child_bytes, c_ref_h = build(value[key], next_depth)
                    if c_ref_h > child_ref_height:
                        child_ref_height = c_ref_h
                    entries.append([key, child])
                    e_bytes = _canonical_bytes(key) + 1 + child_bytes
                    logical_bytes += e_bytes + (1 if index else 0)
                    if logical_bytes > maximum:
                        raise ValueError(
                            f"JSON value exceeds maximum size {maximum} bytes"
                        )
                    if self.allow_chunks:
                        if entry_sizes is not None:
                            entry_sizes.append(e_bytes)
                        elif logical_bytes > _CHUNK_TARGET_ENCODED_BYTES // 2 and n > 1:
                            entry_sizes = [0] * index + [e_bytes]
                available_chunk_levels = self.max_depth - depth - child_ref_height
                if not self.allow_chunks or entry_sizes is None or available_chunk_levels < 1:
                    return ["dict", entries], logical_bytes, child_ref_height
                exact_entry_sizes = [
                    b if b else (_canonical_bytes(e[0]) + 1 + (e[1][2] if e[1][0] == "ref" else _node_logical_size(e[1])))
                    for e, b in zip(entries, entry_sizes)
                ]
                if (
                    sum(
                        _canonical_bytes(e[0]) + 5 + self._estimate_node_encoded_bytes(e[1], b - _canonical_bytes(e[0]) - 1)
                        for e, b in zip(entries, exact_entry_sizes)
                    )
                    + 16
                    <= _CHUNK_TARGET_ENCODED_BYTES
                ):
                    return ["dict", entries], logical_bytes, child_ref_height
                chunk_node, chunk_bytes, chunk_levels = self._chunk_dict(
                    entries, exact_entry_sizes, logical_bytes, max_ref_levels=available_chunk_levels
                )
                return chunk_node, chunk_bytes, child_ref_height + chunk_levels
            entry_sizes_large: list[int] = []
            logical_bytes = 2
            for index, key in enumerate(sorted_keys):
                child, child_bytes, c_ref_h = build(value[key], next_depth)
                if c_ref_h > child_ref_height:
                    child_ref_height = c_ref_h
                entries.append([key, child])
                e_bytes = _canonical_bytes(key) + 1 + child_bytes
                entry_sizes_large.append(e_bytes)
                logical_bytes += e_bytes + (1 if index else 0)
                if logical_bytes > maximum:
                    raise ValueError(
                        f"JSON value exceeds maximum size {maximum} bytes"
                    )
            available_chunk_levels = self.max_depth - depth - child_ref_height
            if available_chunk_levels >= 1:
                chunk_node, chunk_bytes, chunk_levels = self._chunk_dict(
                    entries, entry_sizes_large, logical_bytes, max_ref_levels=available_chunk_levels
                )
                return chunk_node, chunk_bytes, child_ref_height + chunk_levels
            return ["dict", entries], logical_bytes, child_ref_height
        finally:
            self.active.remove(identity)

    def _chunk_dict(
        self,
        entries: list[list[Any]],
        entry_sizes: list[int],
        logical_bytes: int,
        *,
        max_ref_levels: int,
    ) -> tuple[list[Any], int, int]:
        chunk_refs: list[list[Any]] = []
        cur_entries: list[list[Any]] = []
        cur_logical = 2
        cur_est = 16
        est_fn = self._estimate_node_encoded_bytes
        for entry, e_bytes in zip(entries, entry_sizes):
            key_bytes = _canonical_bytes(entry[0])
            c_bytes = e_bytes - key_bytes - 1
            e_est = key_bytes + 4 + est_fn(entry[1], c_bytes)
            if cur_entries and (
                len(cur_entries) >= _CHUNK_MAX_ITEMS
                or cur_est + e_est + 1 > _CHUNK_TARGET_ENCODED_BYTES
            ):
                chunk_refs.append(self._store_object(["dict", cur_entries], cur_logical))
                cur_entries = []
                cur_logical = 2
                cur_est = 16
            cur_logical += e_bytes + (1 if cur_entries else 0)
            cur_est += e_est + 1
            cur_entries.append(entry)
        if cur_entries:
            chunk_refs.append(self._store_object(["dict", cur_entries], cur_logical))
        chunk_refs, extra_levels = self._group_chunk_refs(
            "dict_chunks", chunk_refs, max_extra_levels=max(0, min(_MAX_CHUNK_TREE_DEPTH - 1, max_ref_levels - 1))
        )
        return ["dict_chunks", chunk_refs], logical_bytes, 1 + extra_levels


def _node_logical_size(node: list[Any]) -> int:
    tag = node[0]
    if tag == "null":
        return 4
    if tag == "bool":
        return 4 if node[1] else 5
    if tag in ("int", "float", "string"):
        return _canonical_bytes(node[1])
    if tag == "ref":
        return int(node[2])
    if tag == "list":
        return 2 + sum(_node_logical_size(c) for c in node[1]) + max(0, len(node[1]) - 1)
    if tag == "dict":
        return 2 + sum(_canonical_bytes(e[0]) + 1 + _node_logical_size(e[1]) for e in node[1]) + max(0, len(node[1]) - 1)
    if tag in ("list_chunks", "dict_chunks"):
        return 2 + sum((_node_logical_size(c) - 2) for c in node[1]) + max(0, len(node[1]) - 1)
    raise ContentIntegrityError(f"invalid node tag {tag!r}")


def _insert_objects(
    connection: sqlite3.Connection, objects: dict[str, tuple[str, int]]
) -> None:
    for digest, (encoded, logical_bytes) in objects.items():
        cursor = connection.execute(
            "INSERT OR IGNORE INTO sdk_content_objects(digest, encoded, logical_bytes) "
            "VALUES(?,?,?)",
            (digest, encoded, logical_bytes),
        )
        if cursor.rowcount == 1:
            continue
        row = connection.execute(
            "SELECT encoded, logical_bytes FROM sdk_content_objects WHERE digest=?",
            (digest,),
        ).fetchone()
        if row is None or row[0] != encoded or row[1] != logical_bytes:
            raise ContentIntegrityError(
                f"existing content object {digest} does not match its digest"
            )


def encode_value(
    connection: sqlite3.Connection,
    value: Any,
    threshold: int = DEFAULT_THRESHOLD,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
    allow_chunks: bool = True,
) -> str:
    """Encode a strict JSON value and insert large nodes into ``connection``.

    The function neither creates the object table nor commits the transaction.
    Object rows use ``INSERT OR IGNORE`` and are verified after insertion.
    """

    if type(allow_chunks) is not bool:
        raise TypeError("allow_chunks must be a bool")
    threshold = _positive_integer(threshold, "threshold")
    maximum = _positive_integer(max_logical_bytes, "max_logical_bytes")
    requested_encoded = _positive_integer(max_encoded_bytes, "max_encoded_bytes")
    encoded_limit = _encoded_limit(maximum, requested_encoded)
    depth_limit = _positive_integer(max_depth, "max_depth")
    encoder = _Encoder(threshold, maximum, encoded_limit, depth_limit, allow_chunks=allow_chunks)
    root, _, _ = encoder.build(value)
    root_encoded = _dump_trusted_ast(root)
    root_bytes = _utf8_size_with_limit(root_encoded, encoded_limit)
    if len(CONTENT_PREFIX.encode("utf-8")) + root_bytes > encoded_limit:
        raise ValueError(f"encoded content exceeds maximum size {encoded_limit} bytes")
    encoded = CONTENT_PREFIX + root_encoded
    _insert_objects(connection, encoder.objects)
    return encoded


class _Decoder:
    def __init__(
        self,
        connection: sqlite3.Connection,
        maximum: int,
        max_depth: int,
        encoded_limit: int | None = None,
        read_budget: ContentReadBudget | None = None,
    ):
        self.connection = connection
        self.read_budget = read_budget
        self.maximum = maximum
        self.encoded_limit = (
            _encoded_limit(maximum, MAX_ENCODED_BYTES)
            if encoded_limit is None
            else encoded_limit
        )
        self.max_depth = max_depth
        self.active: set[str] = set()
        self.verified: dict[str, tuple[list[Any], int, int]] = {}

    def parse(self, encoded: str, label: str) -> list[Any]:
        if _utf8_size_with_limit(encoded, self.encoded_limit) > self.encoded_limit:
            raise ContentSizeLimitError(
                f"{label} exceeds maximum encoded size {self.encoded_limit} bytes"
            )
        try:
            node = json.loads(
                encoded,
                parse_constant=_reject_json_constant,
                parse_float=_parse_finite_float,
            )
        except (json.JSONDecodeError, RecursionError, ValueError, TypeError) as exc:
            raise ContentIntegrityError(f"{label} is not valid encoded content") from exc
        try:
            if _dump_trusted_ast(node) != encoded:
                raise ContentIntegrityError(f"{label} is not canonically encoded")
        except (RecursionError, ValueError, TypeError) as exc:
            if isinstance(exc, ContentIntegrityError):
                raise
            raise ContentIntegrityError(f"{label} is not strict JSON") from exc
        if type(node) is not list:
            raise ContentIntegrityError(f"{label} has an invalid typed node")
        return node

    def measure(self, node: list[Any], depth: int = 0, _chunk_depth: int = 0) -> int:
        if depth > self.max_depth:
            raise ContentIntegrityError(
                f"encoded content exceeds maximum depth {self.max_depth}"
            )
        if not node or type(node[0]) is not str:
            raise ContentIntegrityError("encoded content has an invalid typed node")
        tag = node[0]
        if tag == "null" and len(node) == 1:
            return 4
        if tag == "bool" and len(node) == 2 and type(node[1]) is bool:
            return 4 if node[1] else 5
        if tag == "int" and len(node) == 2 and type(node[1]) is int:
            return _canonical_bytes(node[1])
        if (
            tag == "float"
            and len(node) == 2
            and type(node[1]) is float
            and math.isfinite(node[1])
        ):
            return _canonical_bytes(node[1])
        if tag == "string" and len(node) == 2 and type(node[1]) is str:
            return _canonical_bytes(node[1])
        if tag == "ref":
            return self._reference_fields(node)[1]
        if tag == "list" and len(node) == 2 and type(node[1]) is list:
            total = 2
            for index, child in enumerate(node[1]):
                if type(child) is not list:
                    raise ContentIntegrityError("list contains an invalid typed node")
                total += self.measure(child, depth + 1) + (1 if index else 0)
                self._check_bound(total)
            return total
        if tag == "dict" and len(node) == 2 and type(node[1]) is list:
            total = 2
            previous: str | None = None
            for index, entry in enumerate(node[1]):
                if (
                    type(entry) is not list
                    or len(entry) != 2
                    or type(entry[0]) is not str
                    or type(entry[1]) is not list
                ):
                    raise ContentIntegrityError("object contains an invalid entry")
                key = entry[0]
                if previous is not None and key <= previous:
                    raise ContentIntegrityError(
                        "object keys are duplicated or not canonically ordered"
                    )
                previous = key
                total += _canonical_bytes(key) + 1
                total += self.measure(entry[1], depth + 1) + (1 if index else 0)
                self._check_bound(total)
            return total
        if tag in ("list_chunks", "dict_chunks") and len(node) == 2 and type(node[1]) is list and node[1]:
            if _chunk_depth >= _MAX_CHUNK_TREE_DEPTH:
                raise ContentIntegrityError("chunked content exceeds maximum chunk nesting depth")
            min_chunk_bytes = 3 if tag == "list_chunks" else 6
            allowed_inline = ("list", "list_chunks") if tag == "list_chunks" else ("dict", "dict_chunks")
            total = 2
            for index, chunk in enumerate(node[1]):
                if type(chunk) is not list or not chunk or type(chunk[0]) is not str:
                    raise ContentIntegrityError("chunked container has an invalid chunk node")
                if chunk[0] == "ref":
                    c_bytes = self._reference_fields(chunk)[1]
                elif chunk[0] in allowed_inline:
                    c_bytes = self.measure(chunk, depth, _chunk_depth + 1)
                else:
                    raise ContentIntegrityError(f"chunked container has invalid child tag {chunk[0]!r}")
                if c_bytes < min_chunk_bytes:
                    raise ContentIntegrityError("chunked container has an empty or malformed chunk")
                total += (c_bytes - 2) + (1 if index else 0)
                self._check_bound(total)
            return total
        raise ContentIntegrityError(f"encoded content has invalid node tag {tag!r}")

    def _decode_and_measure(
        self, node: list[Any], depth: int = 0, _chunk_depth: int = 0
    ) -> tuple[Any, int]:
        if depth > self.max_depth:
            raise ContentIntegrityError(
                f"encoded content exceeds maximum depth {self.max_depth}"
            )
        if not node or type(node[0]) is not str:
            raise ContentIntegrityError("encoded content has an invalid typed node")
        tag = node[0]
        if tag == "null" and len(node) == 1:
            self._check_bound(4)
            return None, 4
        if tag == "bool" and len(node) == 2 and type(node[1]) is bool:
            size = 4 if node[1] else 5
            self._check_bound(size)
            return node[1], size
        if tag == "int" and len(node) == 2 and type(node[1]) is int:
            size = _canonical_bytes(node[1])
            self._check_bound(size)
            return node[1], size
        if (
            tag == "float"
            and len(node) == 2
            and type(node[1]) is float
            and math.isfinite(node[1])
        ):
            size = _canonical_bytes(node[1])
            self._check_bound(size)
            return node[1], size
        if tag == "string" and len(node) == 2 and type(node[1]) is str:
            size = _canonical_bytes(node[1])
            self._check_bound(size)
            return node[1], size
        if tag == "ref":
            digest, expected = self._reference_fields(node)
            self._check_bound(expected)
            return self._load(digest, expected, depth, _chunk_depth=_chunk_depth), expected
        if tag == "list" and len(node) == 2 and type(node[1]) is list:
            total = 2
            items = []
            for index, child in enumerate(node[1]):
                if type(child) is not list:
                    raise ContentIntegrityError("list contains an invalid typed node")
                decoded_child, child_size = self._decode_and_measure(child, depth + 1)
                total += child_size + (1 if index else 0)
                self._check_bound(total)
                items.append(decoded_child)
            self._check_bound(total)
            return items, total
        if tag == "dict" and len(node) == 2 and type(node[1]) is list:
            total = 2
            previous: str | None = None
            result: dict[str, Any] = {}
            for index, entry in enumerate(node[1]):
                if (
                    type(entry) is not list
                    or len(entry) != 2
                    or type(entry[0]) is not str
                    or type(entry[1]) is not list
                ):
                    raise ContentIntegrityError("object contains an invalid entry")
                key = entry[0]
                if previous is not None and key <= previous:
                    raise ContentIntegrityError(
                        "object keys are duplicated or not canonically ordered"
                    )
                previous = key
                total += _canonical_bytes(key) + 1
                decoded_val, val_size = self._decode_and_measure(entry[1], depth + 1)
                total += val_size + (1 if index else 0)
                self._check_bound(total)
                result[key] = decoded_val
            self._check_bound(total)
            return result, total
        if tag == "list_chunks" and len(node) == 2 and type(node[1]) is list and node[1]:
            if _chunk_depth >= _MAX_CHUNK_TREE_DEPTH:
                raise ContentIntegrityError("chunked content exceeds maximum chunk nesting depth")
            items = []
            total = 2
            for index, chunk in enumerate(node[1]):
                if type(chunk) is not list or not chunk or type(chunk[0]) is not str:
                    raise ContentIntegrityError("list_chunks contains an invalid chunk node")
                if chunk[0] == "ref":
                    digest, expected = self._reference_fields(chunk)
                    self._check_bound(expected)
                    chunk_val = self._load(
                        digest,
                        expected,
                        depth,
                        expected_tags=("list", "list_chunks"),
                        _chunk_depth=_chunk_depth + 1,
                    )
                    chunk_size = expected
                elif chunk[0] in ("list", "list_chunks"):
                    chunk_val, chunk_size = self._decode_and_measure(chunk, depth, _chunk_depth + 1)
                else:
                    raise ContentIntegrityError(f"list_chunks has invalid child tag {chunk[0]!r}")
                if type(chunk_val) is not list or not chunk_val or chunk_size < 3:
                    raise ContentIntegrityError("list_chunks contains an empty or malformed chunk")
                total += (chunk_size - 2) + (1 if index else 0)
                self._check_bound(total)
                items.extend(chunk_val)
            self._check_bound(total)
            return items, total
        if tag == "dict_chunks" and len(node) == 2 and type(node[1]) is list and node[1]:
            if _chunk_depth >= _MAX_CHUNK_TREE_DEPTH:
                raise ContentIntegrityError("chunked content exceeds maximum chunk nesting depth")
            result = {}
            total = 2
            previous = None
            for index, chunk in enumerate(node[1]):
                if type(chunk) is not list or not chunk or type(chunk[0]) is not str:
                    raise ContentIntegrityError("dict_chunks contains an invalid chunk node")
                if chunk[0] == "ref":
                    digest, expected = self._reference_fields(chunk)
                    self._check_bound(expected)
                    chunk_val = self._load(
                        digest,
                        expected,
                        depth,
                        expected_tags=("dict", "dict_chunks"),
                        _chunk_depth=_chunk_depth + 1,
                    )
                    chunk_size = expected
                elif chunk[0] in ("dict", "dict_chunks"):
                    chunk_val, chunk_size = self._decode_and_measure(chunk, depth, _chunk_depth + 1)
                else:
                    raise ContentIntegrityError(f"dict_chunks has invalid child tag {chunk[0]!r}")
                if type(chunk_val) is not dict or not chunk_val or chunk_size < 6:
                    raise ContentIntegrityError("dict_chunks contains an empty or malformed chunk")
                first_key = next(iter(chunk_val))
                if previous is not None and first_key <= previous:
                    raise ContentIntegrityError(
                        "object keys are duplicated or not canonically ordered"
                    )
                previous = next(reversed(chunk_val))
                total += (chunk_size - 2) + (1 if index else 0)
                self._check_bound(total)
                result.update(chunk_val)
            self._check_bound(total)
            return result, total
        raise ContentIntegrityError(f"encoded content has invalid node tag {tag!r}")

    def decode(self, node: list[Any], depth: int = 0) -> Any:
        decoded, logical_bytes = self._decode_and_measure(node, depth)
        self._check_bound(logical_bytes)
        return decoded

    def _load(
        self,
        digest: str,
        expected: int,
        depth: int,
        *,
        expected_tags: tuple[str, ...] | None = None,
        _chunk_depth: int = 0,
    ) -> Any:
        self._check_bound(expected)
        if digest in self.active:
            raise ContentIntegrityError(f"content object cycle detected at {digest}")
        if len(self.active) >= self.max_depth:
            raise ContentIntegrityError(
                f"content reference chain exceeds maximum depth {self.max_depth}"
            )
        verified = self.verified.get(digest)
        if verified is None:
            row = self.connection.execute(
                "SELECT logical_bytes,length(CAST(encoded AS BLOB)) "
                "FROM sdk_content_objects WHERE digest=?",
                (digest,),
            ).fetchone()
            if row is None:
                raise ContentIntegrityError(f"content object {digest} is missing")
            logical_bytes, encoded_bytes = row[0], row[1]
            if (
                type(logical_bytes) is not int
                or logical_bytes < 0
                or type(encoded_bytes) is not int
                or encoded_bytes < 0
            ):
                raise ContentIntegrityError(
                    f"content object {digest} has invalid metadata"
                )
            if logical_bytes != expected:
                raise ContentIntegrityError(
                    f"content object {digest} logical length does not match reference"
                )
            if encoded_bytes > self.encoded_limit:
                raise ContentSizeLimitError(
                    f"content object {digest} exceeds maximum encoded size "
                    f"{self.encoded_limit} bytes"
                )
            if self.read_budget is not None:
                self.read_budget.consume(encoded_bytes)
            body = self.connection.execute(
                "SELECT encoded FROM sdk_content_objects WHERE digest=? "
                "AND length(CAST(encoded AS BLOB))<=?",
                (digest, self.encoded_limit),
            ).fetchone()
            if body is None or type(body[0]) is not str:
                raise ContentIntegrityError(
                    f"content object {digest} has invalid encoded content"
                )
            encoded = body[0]
            node = self.parse(encoded, f"content object {digest}")
            if _object_digest(encoded) != digest:
                raise ContentIntegrityError(
                    f"content object {digest} failed digest verification"
                )
            if expected_tags is not None and (not node or node[0] not in expected_tags):
                raise ContentIntegrityError(
                    f"content object {digest} has unexpected chunk tag {node[0] if node else None!r}"
                )
            self.active.add(digest)
            try:
                decoded, measured = self._decode_and_measure(node, depth, _chunk_depth)
            finally:
                self.active.remove(digest)
            if measured != logical_bytes:
                raise ContentIntegrityError(
                    f"content object {digest} logical length metadata is invalid"
                )
            self.verified[digest] = (node, logical_bytes, encoded_bytes)
            return decoded
        if verified[1] != expected:
            raise ContentIntegrityError(
                f"content object {digest} logical length does not match reference"
            )
        if expected_tags is not None and (not verified[0] or verified[0][0] not in expected_tags):
            raise ContentIntegrityError(
                f"content object {digest} has unexpected chunk tag {verified[0][0] if verified[0] else None!r}"
            )
        if self.read_budget is not None:
            self.read_budget.consume(verified[2])
        self.active.add(digest)
        try:
            decoded, _ = self._decode_and_measure(verified[0], depth, _chunk_depth)
            return decoded
        finally:
            self.active.remove(digest)

    def _reference_fields(self, node: list[Any]) -> tuple[str, int]:
        if (
            len(node) != 3
            or type(node[1]) is not str
            or _DIGEST_RE.fullmatch(node[1]) is None
            or type(node[2]) is not int
            or node[2] < 0
        ):
            raise ContentIntegrityError("encoded content has an invalid reference")
        return node[1], node[2]

    def _check_bound(self, logical_bytes: int) -> None:
        if logical_bytes > self.maximum:
            raise ContentSizeLimitError(
                f"content is {logical_bytes} bytes; maximum is {self.maximum}"
            )


def _check_json_depth(value: Any, max_depth: int, depth: int = 0) -> None:
    """Fast depth check for strict JSON parsed via json.loads(..., parse_constant=...)."""
    value_type = type(value)
    if value_type is list:
        if not value:
            return
        next_depth = depth + 1
        if next_depth > max_depth:
            raise ContentIntegrityError(f"legacy JSON exceeds maximum depth {max_depth}")
        for child in value:
            child_type = type(child)
            if child_type is list or child_type is dict:
                _check_json_depth(child, max_depth, next_depth)
    elif value_type is dict:
        if not value:
            return
        next_depth = depth + 1
        if next_depth > max_depth:
            raise ContentIntegrityError(f"legacy JSON exceeds maximum depth {max_depth}")
        for child in value.values():
            child_type = type(child)
            if child_type is list or child_type is dict:
                _check_json_depth(child, max_depth, next_depth)


def _legacy_measure(value: Any, maximum: int, max_depth: int, depth: int = 0) -> int:
    if depth > max_depth:
        raise ContentIntegrityError(f"legacy JSON exceeds maximum depth {max_depth}")
    value_type = type(value)
    if value is None:
        size = 4
    elif value_type is bool:
        size = 4 if value else 5
    elif value_type is int or value_type is float or value_type is str:
        try:
            size = _canonical_bytes(value)
        except ValueError as exc:
            raise ContentIntegrityError("legacy value is not strict JSON") from exc
    elif value_type is list:
        size = 2
        for index, child in enumerate(value):
            size += _legacy_measure(child, maximum, max_depth, depth + 1)
            size += 1 if index else 0
            if size > maximum:
                break
    elif value_type is dict:
        size = 2
        for index, (key, child) in enumerate(value.items()):
            if type(key) is not str:
                raise ContentIntegrityError("legacy value is not strict JSON")
            try:
                size += _canonical_bytes(key) + 1
            except ValueError as exc:
                raise ContentIntegrityError("legacy value is not strict JSON") from exc
            size += _legacy_measure(child, maximum, max_depth, depth + 1)
            size += 1 if index else 0
            if size > maximum:
                break
    else:
        raise ContentIntegrityError("legacy value is not strict JSON")
    if size > maximum:
        raise ContentSizeLimitError(f"content is {size} bytes; maximum is {maximum}")
    return size


def _verify_stored_content_refs(
    connection: sqlite3.Connection,
    encoded: str,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
) -> None:
    """Verify root AST structure and that top-level content refs exist without full decode."""
    if not encoded.startswith(CONTENT_PREFIX):
        return
    maximum = _positive_integer(max_logical_bytes, "max_logical_bytes")
    encoded_limit = _encoded_limit(maximum, _positive_integer(max_encoded_bytes, "max_encoded_bytes"))
    depth_limit = _positive_integer(max_depth, "max_depth")
    if _utf8_size_with_limit(encoded, encoded_limit) > encoded_limit:
        raise ContentSizeLimitError(
            f"encoded root exceeds maximum encoded size {encoded_limit} bytes"
        )
    decoder = _Decoder(connection, maximum, depth_limit, encoded_limit=encoded_limit)
    root = decoder.parse(encoded[len(CONTENT_PREFIX) :], "encoded root")
    decoder.measure(root)
    stack: list[list[Any]] = [root]
    seen_refs: dict[str, int] = {}
    while stack:
        node = stack.pop()
        tag = node[0]
        if tag == "ref":
            digest_val, expected_len = decoder._reference_fields(node)
            prev = seen_refs.get(digest_val)
            if prev is not None and prev != expected_len:
                raise ContentIntegrityError(
                    f"content object {digest_val} logical length does not match reference"
                )
            seen_refs[digest_val] = expected_len
        elif tag in ("list", "list_chunks", "dict_chunks"):
            for child in node[1]:
                if type(child) is list:
                    stack.append(child)
        elif tag == "dict":
            for entry in node[1]:
                if type(entry) is list and len(entry) == 2 and type(entry[1]) is list:
                    stack.append(entry[1])
    for digest_val, expected_len in seen_refs.items():
        row = connection.execute(
            "SELECT logical_bytes FROM sdk_content_objects WHERE digest=?",
            (digest_val,),
        ).fetchone()
        if row is None:
            raise ContentIntegrityError(f"content object {digest_val} is missing")
        if type(row[0]) is not int or row[0] != expected_len:
            raise ContentIntegrityError(
                f"content object {digest_val} logical length does not match reference"
            )


def _decode_internal(
    connection: sqlite3.Connection,
    encoded: str,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
    read_budget: ContentReadBudget | None = None,
    need_size: bool = False,
) -> tuple[Any, int | None]:
    maximum = _positive_integer(max_logical_bytes, "max_logical_bytes")
    requested_encoded = _positive_integer(max_encoded_bytes, "max_encoded_bytes")
    encoded_limit = _encoded_limit(maximum, requested_encoded)
    depth_limit = _positive_integer(max_depth, "max_depth")
    if type(encoded) is not str:
        raise TypeError("encoded must be a string")
    raw_utf8 = _utf8_size_with_limit(encoded, encoded_limit)
    if read_budget is not None:
        if not isinstance(read_budget, ContentReadBudget):
            raise TypeError("read_budget must be a ContentReadBudget")
        read_budget.consume(raw_utf8)
    if not encoded.startswith(CONTENT_PREFIX):
        if raw_utf8 > encoded_limit:
            raise ContentSizeLimitError(
                f"legacy encoded content exceeds maximum encoded size {encoded_limit} bytes"
            )
        try:
            value = json.loads(
                encoded,
                parse_constant=_reject_json_constant,
                parse_float=_parse_finite_float,
            )
        except (json.JSONDecodeError, RecursionError, ValueError, TypeError) as exc:
            raise ContentIntegrityError("legacy value is not valid JSON") from exc
        if not need_size and raw_utf8 * 5 <= maximum and "\\u" not in encoded:
            if encoded.count("[") + encoded.count("{") > depth_limit:
                _check_json_depth(value, depth_limit)
            return value, None
        size = _legacy_measure(value, maximum, depth_limit)
        return value, size

    if raw_utf8 > encoded_limit:
        raise ContentSizeLimitError(
            f"encoded root exceeds maximum encoded size {encoded_limit} bytes"
        )
    decoder = _Decoder(
        connection, maximum, depth_limit, encoded_limit=encoded_limit, read_budget=read_budget
    )
    root_encoded = encoded[len(CONTENT_PREFIX) :]
    root = decoder.parse(root_encoded, "encoded root")
    decoded, logical_bytes = decoder._decode_and_measure(root)
    decoder._check_bound(logical_bytes)
    return decoded, logical_bytes


def _decode_plain_json(
    encoded: str,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
) -> Any:
    """Decode a plain JSON (non-codec) value without needing a SQLite connection."""
    maximum = _positive_integer(max_logical_bytes, "max_logical_bytes")
    requested_encoded = _positive_integer(max_encoded_bytes, "max_encoded_bytes")
    encoded_limit = _encoded_limit(maximum, requested_encoded)
    depth_limit = _positive_integer(max_depth, "max_depth")
    if type(encoded) is not str:
        raise TypeError("encoded must be a string")
    raw_utf8 = _utf8_size_with_limit(encoded, encoded_limit)
    if raw_utf8 > encoded_limit:
        raise ContentSizeLimitError(
            f"legacy encoded content exceeds maximum encoded size {encoded_limit} bytes"
        )
    try:
        value = json.loads(
            encoded,
            parse_constant=_reject_json_constant,
            parse_float=_parse_finite_float,
        )
    except (json.JSONDecodeError, RecursionError, ValueError, TypeError) as exc:
        raise ContentIntegrityError("legacy value is not valid JSON") from exc
    if raw_utf8 * 5 <= maximum and "\\u" not in encoded:
        if encoded.count("[") + encoded.count("{") > depth_limit:
            _check_json_depth(value, depth_limit)
        return value
    _legacy_measure(value, maximum, depth_limit)
    return value


def decode_value_with_size(
    connection: sqlite3.Connection,
    encoded: str,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
    read_budget: ContentReadBudget | None = None,
) -> tuple[Any, int]:
    """Decode a codec value (or legacy JSON) and return ``(value, canonical_logical_bytes)``."""
    value, size = _decode_internal(
        connection,
        encoded,
        max_logical_bytes=max_logical_bytes,
        max_encoded_bytes=max_encoded_bytes,
        max_depth=max_depth,
        read_budget=read_budget,
        need_size=True,
    )
    assert size is not None
    return value, size


def decode_value(
    connection: sqlite3.Connection,
    encoded: str,
    *,
    max_logical_bytes: int = MAX_LOGICAL_BYTES,
    max_encoded_bytes: int = MAX_ENCODED_BYTES,
    max_depth: int = MAX_DEPTH,
    read_budget: ContentReadBudget | None = None,
) -> Any:
    """Decode a codec value, or plain legacy JSON, under logical and wire limits."""
    value, _ = _decode_internal(
        connection,
        encoded,
        max_logical_bytes=max_logical_bytes,
        max_encoded_bytes=max_encoded_bytes,
        max_depth=max_depth,
        read_budget=read_budget,
        need_size=False,
    )
    return value


__all__ = [
    "CONTENT_SCHEMA",
    "CONTENT_PREFIX",
    "DEFAULT_THRESHOLD",
    "MAX_LOGICAL_BYTES",
    "MAX_ENCODED_BYTES",
    "MAX_DEPTH",
    "ContentIntegrityError",
    "ContentSizeLimitError",
    "ContentReadBudget",
    "encode_value",
    "decode_value",
    "decode_value_with_size",
]
