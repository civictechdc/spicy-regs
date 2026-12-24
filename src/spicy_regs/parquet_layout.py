"""Physical layout for Parquet tables read over HTTP range requests.

Standardizes ZSTD-3 compression, 256 KiB data pages, page indexes on every
column, selective min/max statistics, byte- and row-bounded row groups, atomic
``.partial`` writes, and footer-size warnings.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import Iterable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from functools import lru_cache
from os import PathLike
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from loguru import logger
from pyarrow import types as pat

__all__ = [
    "BufferedParquetWriter",
    "FOOTER_WARNING_BYTES",
    "MAX_ROW_GROUP_BYTES",
    "PAGE_BYTES",
    "ParquetWriter",
    "ROW_GROUP_BYTES",
    "ROW_GROUP_ROWS",
    "write_queries",
    "write_query",
    "write_table",
]

# Uncompressed Arrow bytes per row group before ZSTD compression. A single row is indivisible.
ROW_GROUP_BYTES = 32 * 1024**2
MAX_ROW_GROUP_BYTES = 64 * 1024**2
ROW_GROUP_ROWS = 128 * 1024
PAGE_BYTES = 256 * 1024
# Keep Thrift footers small enough for single HTTP range tail fetches in browser readers.
FOOTER_WARNING_BYTES = 14 * 1024**2

# Omit min/max bounds on wide text/HTML/JSON/binary payloads; OffsetIndex stays on every column.
_PAYLOAD_NAME_RE = re.compile(
    r"(?:^|_)(?:json|text|body|content|comment|description|abstract|summary|html|markdown|raw|blob|xml)(?:_|$)"
)
_METADATA_SUFFIXES = ("_date", "_at", "_status", "_scope", "_id", "_code", "_type", "_count", "_url")
_KEEP_STATISTICS = frozenset({"express_comment"})

_STRING_TYPES = (pat.is_string, pat.is_large_string, pat.is_string_view)
_BINARY_TYPES = (pat.is_binary, pat.is_large_binary, pat.is_binary_view)
_LIST_TYPES = (pat.is_list, pat.is_large_list, pat.is_fixed_size_list)
_CONTAINER_TYPES = (pat.is_struct, pat.is_map, *_LIST_TYPES)
_LIST_ARRAY_TYPES = (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray)

_Metadata = Mapping[str | bytes, str | bytes] | None
_PathArg = str | PathLike[str]


def _statistics_column_paths(schema: pa.Schema) -> list[str]:
    """Return Parquet dot-paths that should record min/max statistics (and ColumnIndex)."""

    def iter_leaf_paths(path: str, data_type: pa.DataType, name: str) -> Iterator[str]:
        if pat.is_dictionary(data_type):
            yield from iter_leaf_paths(path, data_type.value_type, name)
        elif pat.is_struct(data_type):
            for child in data_type:
                yield from iter_leaf_paths(f"{path}.{child.name}", child.type, child.name)
        elif pat.is_map(data_type):
            # Map keys are lookup identifiers; map values inherit the parent column's payload check.
            yield from iter_leaf_paths(f"{path}.key_value.key", data_type.key_type, "key")
            yield from iter_leaf_paths(f"{path}.key_value.value", data_type.item_type, name)
        elif any(check(data_type) for check in _LIST_TYPES):
            yield from iter_leaf_paths(f"{path}.list.element", data_type.value_type, name)
        elif any(check(data_type) for check in _BINARY_TYPES):
            return
        elif any(check(data_type) for check in _STRING_TYPES):
            lower = name.lower()
            if lower in _KEEP_STATISTICS or lower.endswith(_METADATA_SUFFIXES) or not _PAYLOAD_NAME_RE.search(lower):
                yield path
        else:
            yield path

    return [path for field in schema for path in iter_leaf_paths(field.name, field.type, field.name)]


def _narrow_physical_width(data_type: pa.DataType) -> int:
    """Parquet PLAIN widens <32-bit integers to 4-byte INT32 and expands bit-packed booleans."""
    if pat.is_integer(data_type) and data_type.bit_width < 32:
        return 4
    if pat.is_boolean(data_type):
        return 1
    return 0


@lru_cache(maxsize=256)
def _needs_plain_size_adjustment(data_type: pa.DataType) -> bool:
    if pat.is_dictionary(data_type) or _narrow_physical_width(data_type) > 0:
        return True
    if any(check(data_type) for check in _CONTAINER_TYPES):
        return any(_needs_plain_size_adjustment(data_type.field(i).type) for i in range(data_type.num_fields))
    return False


def _dictionary_plain_bytes(array: pa.DictionaryArray) -> int:
    value_type = array.dictionary.type
    if any(check(value_type) for check in _STRING_TYPES + _BINARY_TYPES):
        values = array.dictionary
        if pat.is_string_view(value_type) or pat.is_binary_view(value_type):
            values = values.cast(pa.large_binary())
        lengths = pc.take(pc.call_function("binary_length", [values]), array.indices)
        # Parquet PLAIN prefixes each non-null BYTE_ARRAY value with a 4-byte length.
        return (pc.call_function("sum", [lengths]).as_py() or 0) + 4 * (len(array) - array.null_count)
    width = _narrow_physical_width(value_type)
    if width > 0:
        return width * len(array)
    decoded = array.dictionary_decode()
    return decoded.nbytes + (_plain_size_delta(decoded) if _needs_plain_size_adjustment(value_type) else 0)


def _plain_size_delta(array: Any) -> int:
    """Signed delta from Arrow ``array.nbytes`` to Parquet PLAIN bytes (negative on dict slices)."""
    if isinstance(array, pa.ChunkedArray):
        return sum(_plain_size_delta(chunk) for chunk in array.chunks)
    width = _narrow_physical_width(array.type)
    if width > 0:
        return max(0, width * len(array) - array.nbytes)
    if isinstance(array, pa.DictionaryArray):
        return _dictionary_plain_bytes(array) - array.nbytes
    if isinstance(array, pa.StructArray):
        return sum(
            _plain_size_delta(array.field(index))
            for index, field in enumerate(array.type)
            if _needs_plain_size_adjustment(field.type)
        )
    # Check MapArray before _LIST_ARRAY_TYPES because MapArray subclasses ListArray.
    if isinstance(array, pa.MapArray):
        start = array.offsets[0].as_py()
        return _plain_size_delta(array.values.slice(start, array.offsets[-1].as_py() - start))
    if isinstance(array, _LIST_ARRAY_TYPES):
        return _plain_size_delta(array.flatten())
    return 0


def _group_bytes(table: pa.Table) -> int:
    delta = sum(
        _plain_size_delta(table.column(index))
        for index, field in enumerate(table.schema)
        if _needs_plain_size_adjustment(field.type)
    )
    return max(0, table.nbytes + delta)


def _clamp_row_group_size(row_group_size: int | None) -> int:
    if row_group_size is None:
        return ROW_GROUP_ROWS
    if row_group_size < 1:
        raise ValueError("row_group_size must be positive")
    return min(row_group_size, ROW_GROUP_ROWS)


def _row_group_slices(table: pa.Table, max_rows: int, max_bytes: int) -> Iterator[tuple[pa.Table, int]]:
    offset = 0
    while offset < table.num_rows:
        remaining = min(max_rows, table.num_rows - offset)
        part = table.slice(offset, remaining)
        part_bytes = _group_bytes(part)
        if part_bytes <= max_bytes or remaining == 1:
            yield part, part_bytes
            offset += remaining
            continue
        # A single row is indivisible; binary search only when row 0 alone fits max_bytes.
        best_part = table.slice(offset, 1)
        best_bytes = _group_bytes(best_part)
        if best_bytes <= max_bytes:
            low, high = 1, remaining - 1
            while low < high:
                mid = (low + high + 1) // 2
                candidate = table.slice(offset, mid)
                candidate_bytes = _group_bytes(candidate)
                if candidate_bytes <= max_bytes:
                    low = mid
                    best_part = candidate
                    best_bytes = candidate_bytes
                else:
                    high = mid - 1
        yield best_part, best_bytes
        offset += best_part.num_rows


class ParquetWriter(pq.ParquetWriter):
    """ParquetWriter with ZSTD-3, page indexes, selective stats, and byte-bounded row groups.

    Clamps ``max_bytes`` to ``MAX_ROW_GROUP_BYTES`` (64 MiB) and ``row_group_size``
    to ``ROW_GROUP_ROWS`` (128 Ki). Enforces ``write_page_index=True`` and defaults
    ``data_page_size`` to ``PAGE_BYTES`` (256 KiB).
    """

    def __init__(self, where: Any, schema: pa.Schema, *, max_bytes: int = ROW_GROUP_BYTES, **options: Any) -> None:
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self._max_bytes = min(max_bytes, MAX_ROW_GROUP_BYTES)
        if options.pop("write_page_index", True) is not True:
            raise ValueError("ParquetWriter always writes page indexes; write_page_index must be True")
        compression = options.setdefault("compression", "zstd")
        if options.get("compression_level") is None and isinstance(compression, str) and compression.lower() == "zstd":
            options["compression_level"] = 3
        options.setdefault("data_page_size", PAGE_BYTES)
        options.setdefault("write_statistics", _statistics_column_paths(schema))
        super().__init__(where, schema, write_page_index=True, **options)

    def write_table(self, table: pa.Table, row_group_size: int | None = None) -> None:
        limit = _clamp_row_group_size(row_group_size)
        if table.num_rows == 0:
            super().write_table(table, row_group_size=limit)
            return
        for part, _ in _row_group_slices(table, limit, self._max_bytes):
            super().write_table(part, row_group_size=part.num_rows)


class BufferedParquetWriter(ParquetWriter):
    """Pack small streaming batches into byte- and row-bounded row groups before encoding."""

    def __init__(self, where: Any, schema: pa.Schema, **options: Any) -> None:
        super().__init__(where, schema, **options)
        self._parts: list[pa.Table] = []
        self._buffered_rows = 0
        self._buffered_bytes = 0

    def _clear_buffer(self) -> list[pa.Table]:
        parts = self._parts
        self._parts = []
        self._buffered_rows = 0
        self._buffered_bytes = 0
        return parts

    def _flush(self) -> None:
        # Clear buffer before writing so a failed write cannot re-flush during close/__exit__.
        parts = self._clear_buffer()
        if not parts:
            return
        combined = parts[0] if len(parts) == 1 else pa.concat_tables(parts)
        # Buffered slices are already bounded by max_bytes and row_group_size; skip re-slicing.
        pq.ParquetWriter.write_table(self, combined, row_group_size=combined.num_rows)

    def write_table(self, table: pa.Table, row_group_size: int | None = None) -> None:
        if not self.is_open:
            raise ValueError("ParquetWriter is closed")
        if not self.schema_changed and not table.schema.equals(self.schema, check_metadata=False):
            raise ValueError(
                "Table schema does not match schema used to create file: \n"
                f"table:\n{table.schema!s} vs. \nfile:\n{self.schema!s}"
            )
        limit = _clamp_row_group_size(row_group_size)
        for part, part_bytes in _row_group_slices(table, limit, self._max_bytes):
            if self._parts and (
                self._buffered_bytes + part_bytes > self._max_bytes or self._buffered_rows + part.num_rows > limit
            ):
                self._flush()
            self._parts.append(part)
            self._buffered_rows += part.num_rows
            self._buffered_bytes += part_bytes
            if self._buffered_bytes >= self._max_bytes or self._buffered_rows >= limit:
                self._flush()

    def close(self, *, flush: bool = True) -> None:
        if not self.is_open:
            return
        try:
            if flush:
                self._flush()
            else:
                self._clear_buffer()
        finally:
            super().close()

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close(flush=exc_type is None)
        return False


@contextmanager
def _destination(where: Any, *, stacklevel: int = 4) -> Iterator[Any]:
    if not isinstance(where, (str, PathLike)):
        yield where
        return
    path = Path(where)
    staged = path.with_name(f".{path.name}.{uuid4().hex}.partial")
    try:
        yield staged
        with staged.open("rb") as handle:
            # Last 8 bytes of a Parquet file: 4-byte LE FileMetaData length + PAR1 magic.
            handle.seek(-8, 2)
            footer_bytes = int.from_bytes(handle.read(4), "little")
        if footer_bytes > FOOTER_WARNING_BYTES:
            message = (
                f"{path}: Parquet footer is {footer_bytes / 1024**2:.2f} MiB "
                f"(threshold {FOOTER_WARNING_BYTES / 1024**2:g} MiB)"
            )
            logger.warning("{}", message)
            warnings.warn(message, UserWarning, stacklevel=stacklevel)
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def _open_arrow_reader(relation: Any, batch_size: int) -> Any:
    for method_name in ("to_arrow_reader", "fetch_arrow_reader", "fetch_record_batch"):
        method = getattr(relation, method_name, None)
        if method is not None:
            return method(batch_size)
    raise TypeError(f"Expected a DuckDB relation or query result, got {type(relation).__name__}")


def write_table(table: pa.Table, where: Any, *, row_group_size: int | None = None, **options: Any) -> None:
    """Write an Arrow table with page indexes, atomic ``.partial`` staging, and ``store_schema=True``."""
    with _destination(where, stacklevel=4) as staged, ParquetWriter(staged, table.schema, **options) as writer:
        writer.write_table(table, row_group_size=row_group_size)


def _write_queries(
    relations: Iterable[Any],
    path: _PathArg,
    metadata: _Metadata,
    row_group_size: int,
    max_bytes: int,
    batch_size: int | None,
    stacklevel: int,
) -> None:
    stream_batch = min(row_group_size, 1024) if batch_size is None else batch_size
    if row_group_size < 1 or max_bytes < 1 or stream_batch < 1:
        raise ValueError("row_group_size, max_bytes, and batch_size must be positive")
    with _destination(path, stacklevel=stacklevel) as staged, ExitStack() as stack:
        writer: BufferedParquetWriter | None = None
        for relation in relations:
            with _open_arrow_reader(relation, stream_batch) as batches:
                if writer is None:
                    # Match DuckDB COPY's metadata convention (store_schema=False).
                    buffered = BufferedParquetWriter(staged, batches.schema, store_schema=False, max_bytes=max_bytes)
                    writer = stack.enter_context(buffered)
                    if metadata:
                        writer.add_key_value_metadata(dict(metadata))
                for batch in batches:
                    writer.write_batch(batch, row_group_size=row_group_size)
        if writer is None:
            raise ValueError("write_queries requires at least one relation")


def write_queries(
    relations: Iterable[Any],
    path: _PathArg,
    *,
    metadata: _Metadata = None,
    row_group_size: int = ROW_GROUP_ROWS,
    max_bytes: int = ROW_GROUP_BYTES,
    batch_size: int | None = None,
) -> None:
    """Stream DuckDB relations/results atomically into one indexed Parquet file (``store_schema=False``).

    Clamps ``row_group_size`` to ``ROW_GROUP_ROWS`` (128 Ki) and ``max_bytes`` to
    ``MAX_ROW_GROUP_BYTES`` (64 MiB).
    """
    _write_queries(relations, path, metadata, row_group_size, max_bytes, batch_size, 5)


def write_query(
    relation: Any,
    path: _PathArg,
    *,
    metadata: _Metadata = None,
    row_group_size: int = ROW_GROUP_ROWS,
    max_bytes: int = ROW_GROUP_BYTES,
    batch_size: int | None = None,
) -> None:
    """Stream a DuckDB relation or result into an indexed Parquet file; see :func:`write_queries`."""
    _write_queries((relation,), path, metadata, row_group_size, max_bytes, batch_size, 5)
