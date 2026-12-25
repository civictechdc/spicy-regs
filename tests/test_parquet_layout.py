"""Tests for byte-bounded Parquet layout and page-index emission."""

from __future__ import annotations

import io
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from loguru import logger

from spicy_regs import parquet_layout
from spicy_regs.parquet_layout import BufferedParquetWriter, ParquetWriter, write_queries, write_query, write_table


def _row_group_columns(source: Path | io.BytesIO, group: int = 0) -> dict[str, pq.ColumnChunkMetaData]:
    rg = pq.read_metadata(source).row_group(group)
    return {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}


def _row_group_sizes(path: Path) -> list[int]:
    metadata = pq.read_metadata(path)
    return [metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups)]


def test_writer_defaults_and_option_overrides(tmp_path):
    table = pa.table({"id": [1, 2]})
    with patch.object(pq.ParquetWriter, "__init__", autospec=True, side_effect=pq.ParquetWriter.__init__) as init_spy:
        write_table(table, tmp_path / "default.parquet")
        assert init_spy.call_args.kwargs["compression"] == "zstd"
        assert init_spy.call_args.kwargs["compression_level"] == 3
        assert init_spy.call_args.kwargs["data_page_size"] == parquet_layout.PAGE_BYTES
        assert init_spy.call_args.kwargs["write_page_index"] is True

        write_table(table, tmp_path / "custom.parquet", compression_level=7, data_page_size=64 * 1024)
        assert init_spy.call_args.kwargs["compression_level"] == 7
        assert init_spy.call_args.kwargs["data_page_size"] == 64 * 1024

        write_table(table, tmp_path / "snappy.parquet", compression="snappy", write_page_index=True)
        assert init_spy.call_args.kwargs["compression"] == "snappy"
        assert init_spy.call_args.kwargs.get("compression_level") is None
        assert _row_group_columns(tmp_path / "snappy.parquet")["id"].compression == "SNAPPY"

    with pytest.raises(ValueError, match="write_page_index"):
        ParquetWriter(tmp_path / "no_index.parquet", table.schema, write_page_index=False)


def test_selective_statistics_flat_nested_case_and_all_payload(tmp_path):
    keep_cols = ("docket_id", "modify_date", "express_comment", "url", "source_url", "html_url", "DOCKET_ID")
    omit_cols = ("text", "comment", "body_json", "text_content", "abstract", "COMMENT", "TEXT_DATA")
    table = pa.table(
        {
            **{name: ["v", "w"] for name in keep_cols},
            **{name: ["payload", "payload2"] for name in omit_cols},
            "raw_bytes": pa.array([b"a", b"b"], type=pa.binary()),
            "raw": [{"ok": "x", "body_text": "y"}, {"ok": "z", "body_text": "w"}],
            "tag_dict": pa.DictionaryArray.from_arrays(pa.array([0, 1]), pa.array(["a", "b"])),
            "list_id": pa.array([[1, 2], [3]], type=pa.list_(pa.int64())),
            "list_comment": pa.array([["long"], ["text"]], type=pa.large_list(pa.string())),
            "raw_map": pa.array([[("k", "v")], [("k2", "v2")]], type=pa.map_(pa.string(), pa.string())),
            "meta_map": pa.array([[("k", "v")], [("k2", "v2")]], type=pa.map_(pa.string(), pa.string())),
        }
    )
    out_path = tmp_path / "stats.parquet"
    write_table(table, out_path)

    expected_stats = set(keep_cols) | {
        "raw.ok",
        "tag_dict",
        "list_id.list.element",
        "raw_map.key_value.key",
        "meta_map.key_value.key",
        "meta_map.key_value.value",
    }
    for col_path, col in _row_group_columns(out_path).items():
        should_have_stats = col_path in expected_stats
        assert col.has_offset_index is True, col_path
        assert col.is_stats_set is should_have_stats, col_path
        assert col.has_column_index is should_have_stats, col_path
        assert col.compression == "ZSTD", col_path

    payload_only = tmp_path / "payload_only.parquet"
    write_table(pa.table({"comment": ["a", "b"], "raw_bytes": [b"x", b"y"]}), payload_only)
    for col_path, col in _row_group_columns(payload_only).items():
        assert col.has_offset_index is True, col_path
        assert col.is_stats_set is False, col_path
        assert col.has_column_index is False, col_path


def test_byte_bounded_skewed_strings(tmp_path):
    values = ["s"] * 200 + ["x" * 1024 + str(i) for i in range(250)]
    table = pa.table({"id": range(len(values)), "wide_value": values})
    out_path = tmp_path / "skewed.parquet"
    write_table(table, out_path, max_bytes=64 * 1024)

    sizes = _row_group_sizes(out_path)
    assert 5 <= len(sizes) <= 7
    assert sum(sizes) > 10 * out_path.stat().st_size
    assert max(sizes) < 72 * 1024
    assert pq.read_table(out_path).equals(table, check_metadata=True)


@pytest.mark.parametrize(
    ("name", "indices", "dictionary"),
    [
        ("low_card", [0, 1] * 100, ["x" * 1024, "y" * 1024]),
        # Dictionary alone is ~200 KiB (> 64 KiB max_bytes); slices must not collapse to 1-row groups.
        ("high_card", list(range(200)), [f"{i:04d}_" + ("z" * 1000) for i in range(200)]),
    ],
)
def test_dictionary_byte_accounting(tmp_path, name, indices, dictionary):
    arr = pa.DictionaryArray.from_arrays(pa.array(indices, type=pa.int32()), pa.array(dictionary))
    out_path = tmp_path / f"{name}.parquet"
    write_table(pa.table({"payload": arr}), out_path, max_bytes=64 * 1024, use_dictionary=False)

    sizes = _row_group_sizes(out_path)
    assert 3 <= len(sizes) <= 5
    assert max(sizes) < 72 * 1024
    assert pq.read_table(out_path)["payload"].to_pylist() == arr.to_pylist()


def test_narrow_and_nested_byte_accounting(tmp_path):
    lists = pa.ListArray.from_arrays(pa.array(range(0, 64 * 1024 + 1, 4096)), pa.array(np.zeros(64 * 1024, np.int8)))
    list_path = tmp_path / "list.parquet"
    write_table(pa.table({"values": lists}), list_path, max_bytes=64 * 1024, use_dictionary=False)
    list_sizes = _row_group_sizes(list_path)
    assert 4 <= len(list_sizes) <= 6
    assert max(list_sizes) < 80 * 1024

    bool_path = tmp_path / "bools.parquet"
    write_table(pa.table({"flag": pa.array([True, False] * 60_000)}), bool_path, max_bytes=64 * 1024)
    assert 2 <= pq.read_metadata(bool_path).num_row_groups <= 4

    struct_arr = pa.StructArray.from_arrays([pa.array(np.zeros(40_000, np.int8))], names=["code"])
    map_arr = pa.array([[("k", i % 100)] * 16 for i in range(2_000)], type=pa.map_(pa.string(), pa.int8()))
    int_dict = pa.DictionaryArray.from_arrays(
        pa.array([i % 50 for i in range(30_000)], type=pa.int16()),
        pa.array(range(50), type=pa.int8()),
    )
    view_dict = pa.DictionaryArray.from_arrays(
        pa.array([0, 1] * 50, type=pa.int32()),
        pa.array(["a" * 1024, "b" * 1024], type=pa.string_view()),
    )
    assert parquet_layout._group_bytes(pa.table({"item": struct_arr})) >= 40_000 * 4
    assert parquet_layout._group_bytes(pa.table({"attrs": map_arr})) >= 32_000 * 4
    assert parquet_layout._group_bytes(pa.table({"d": int_dict})) >= 30_000 * 4
    assert parquet_layout._group_bytes(pa.table({"v": view_dict})) >= 100 * 1024


@pytest.mark.parametrize(
    ("texts", "expected_rows", "min_probes"),
    [
        (["x" * (100 * 1024)] + ["s"] * 5_000, [1, 5_000], 2),
        # Row 0 (50 KiB) fits alone, but row 0 + row 1 (70 KiB) exceeds 64 KiB, exercising binary search.
        (["x" * (50 * 1024), "y" * (20 * 1024)] + ["s"] * 5_000, [1, 5_001], 10),
    ],
)
def test_front_loaded_skew_uses_logarithmic_probes(tmp_path, texts, expected_rows, min_probes):
    out_path = tmp_path / "skew.parquet"
    with patch.object(parquet_layout, "_group_bytes", wraps=parquet_layout._group_bytes) as size_spy:
        write_table(pa.table({"text": texts}), out_path, max_bytes=64 * 1024)

    metadata = pq.read_metadata(out_path)
    assert [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)] == expected_rows
    assert min_probes <= size_spy.call_count <= 20


def test_validation_errors_and_ceiling_clamps(tmp_path, monkeypatch):
    schema = pa.schema([("id", pa.int64())])
    max_bytes = parquet_layout.MAX_ROW_GROUP_BYTES

    with pytest.raises(ValueError, match="max_bytes"):
        ParquetWriter(tmp_path / "bad.parquet", schema, max_bytes=0)

    with ParquetWriter(tmp_path / "clamp.parquet", schema, max_bytes=max_bytes * 2) as writer:
        assert writer._max_bytes == max_bytes
        with pytest.raises(ValueError, match="row_group_size"):
            writer.write_table(pa.table({"id": [1]}), row_group_size=0)

    monkeypatch.setattr(parquet_layout, "ROW_GROUP_ROWS", 2)
    clamped = tmp_path / "clamped_rows.parquet"
    write_table(pa.table({"id": [1, 2, 3, 4, 5]}), clamped, row_group_size=10)
    assert pq.read_metadata(clamped).num_row_groups == 3

    invalid = tmp_path / "invalid.parquet"
    for call in (
        lambda: write_queries([], invalid, row_group_size=0),
        lambda: write_queries([], invalid, max_bytes=0),
        lambda: write_queries([], invalid, batch_size=0),
    ):
        with pytest.raises(ValueError, match="positive"):
            call()


def test_buffered_writer_packs_without_recounting_and_flushes_oversized(tmp_path):
    schema = pa.schema([("id", pa.int64()), ("comment", pa.string())])
    buf_path = tmp_path / "buf.parquet"
    with patch.object(parquet_layout, "_group_bytes", wraps=parquet_layout._group_bytes) as size_spy:
        with BufferedParquetWriter(buf_path, schema, max_bytes=16 * 1024) as writer:
            for start in range(0, 100, 10):
                batch = pa.record_batch({"id": list(range(start, start + 10)), "comment": ["a" * 300] * 10}, schema)
                writer.write_batch(batch, row_group_size=80)

    assert 2 <= pq.read_metadata(buf_path).num_row_groups <= 4
    assert pq.read_table(buf_path)["id"].to_pylist() == list(range(100))
    assert size_spy.call_count == 10

    wide = pa.table({"id": [1, 2, 3], "comment": ["a", "x" * 4096, None]})
    with patch.object(
        pq.ParquetWriter, "write_table", autospec=True, side_effect=pq.ParquetWriter.write_table
    ) as write_spy:
        with BufferedParquetWriter(tmp_path / "wide.parquet", wide.schema, max_bytes=1024) as writer:
            writer.write_table(wide)
            assert [call.args[1].num_rows for call in write_spy.call_args_list] == [1, 1]
        assert [call.args[1].num_rows for call in write_spy.call_args_list] == [1, 1, 1]


def test_buffered_writer_errors_and_safe_unwind(tmp_path):
    schema = pa.schema([("id", pa.int64()), ("comment", pa.string())])
    wrong_schema = pa.schema([("id", pa.string()), ("other", pa.int64())])
    batch = pa.record_batch({"id": [1, 2], "comment": ["a", "b"]}, schema=schema)

    with BufferedParquetWriter(tmp_path / "mismatch.parquet", schema) as writer:
        with pytest.raises(ValueError, match="does not match") as exc_info:
            writer.write_table(wrong_schema.empty_table())
        assert "other" in str(exc_info.value)
        assert "comment" in str(exc_info.value)

    with pytest.raises(ValueError, match="closed"):
        writer.write_table(schema.empty_table())

    with patch.object(pq.ParquetWriter, "write_table", side_effect=RuntimeError("disk full")) as write_spy:
        with pytest.raises(RuntimeError, match="disk full"), BufferedParquetWriter(tmp_path / "f.parquet", schema) as w:
            w.write_batch(batch, row_group_size=2)
    assert write_spy.call_count == 1
    assert not w.is_open

    target = tmp_path / "existing.parquet"
    write_table(pa.Table.from_batches([batch]), target)

    def broken_stream():
        yield batch
        raise RuntimeError("stream broke")

    rel = SimpleNamespace(to_arrow_reader=lambda _n: pa.RecordBatchReader.from_batches(schema, broken_stream()))
    with pytest.raises(RuntimeError, match="stream broke"):
        write_query(rel, target, row_group_size=100)
    assert not list(tmp_path.glob(".*.partial"))
    assert pq.read_metadata(target).num_rows == 2


def test_atomic_partial_cleanup_and_file_like_target(tmp_path):
    target = tmp_path / "target.parquet"
    old_table = pa.table({"id": [1]})
    new_table = pa.table({"id": [2]})
    write_table(old_table, target)

    orig_write = ParquetWriter.write_table

    def fail_after_write(self, *args, **kwargs):
        orig_write(self, *args, **kwargs)
        assert list(tmp_path.glob(".target.parquet.*.partial"))
        raise RuntimeError("boom")

    with patch.object(ParquetWriter, "write_table", autospec=True, side_effect=fail_after_write):
        with pytest.raises(RuntimeError, match="boom"):
            write_table(new_table, target)
    assert list(tmp_path.iterdir()) == [target]
    assert pq.read_table(target).equals(old_table)

    buf = io.BytesIO()
    write_table(new_table, buf)
    buf.seek(0)
    assert pq.read_table(buf).equals(new_table)
    assert _row_group_columns(buf)["id"].has_offset_index is True


def test_footer_warning_stacklevel_and_loguru(tmp_path, monkeypatch):
    log_messages: list[str] = []
    sink_id = logger.add(log_messages.append, level="WARNING")
    monkeypatch.setattr(parquet_layout, "FOOTER_WARNING_BYTES", 1)
    try:
        with pytest.warns(UserWarning, match=r"tbl\.parquet: Parquet footer is") as caught:
            write_table(pa.table({"id": [1]}), tmp_path / "tbl.parquet")
        assert caught[0].filename == __file__

        with duckdb.connect() as con:
            with pytest.warns(UserWarning, match=r"single\.parquet: Parquet footer is") as caught:
                write_query(con.sql("SELECT 1 AS id"), tmp_path / "single.parquet")
            assert caught[0].filename == __file__

            with pytest.warns(UserWarning, match=r"multi\.parquet: Parquet footer is") as caught:
                write_queries([con.sql("SELECT 1 AS id")], tmp_path / "multi.parquet")
            assert caught[0].filename == __file__
    finally:
        logger.remove(sink_id)

    assert len(log_messages) == 3


def test_write_query_and_write_queries_end_to_end(tmp_path):
    with duckdb.connect() as con:
        empty_path = tmp_path / "empty.parquet"
        write_query(con.sql("SELECT CAST('A' AS VARCHAR) AS docket_id WHERE FALSE"), empty_path, metadata={"k": "v"})
        assert pq.read_metadata(empty_path).num_rows == 0
        assert pq.read_metadata(empty_path).metadata == {b"k": b"v"}

        sorted_path = tmp_path / "sorted.parquet"
        sql = "SELECT i % 20 AS docket_id, i AS id, repeat('z', 128) AS comment FROM range(300) t(i) ORDER BY 1, 2"
        write_query(con.sql(sql), sorted_path, row_group_size=160)
        sorted_md = pq.read_metadata(sorted_path)
        sorted_cols = _row_group_columns(sorted_path)
        sorted_out = pq.read_table(sorted_path)
        assert sorted_md.num_rows == 300
        assert sorted_md.num_row_groups == 2
        assert sorted_md.metadata is None
        assert sorted_cols["docket_id"].has_column_index is True
        assert sorted_cols["comment"].is_stats_set is False
        assert all(col.has_offset_index for col in sorted_cols.values())
        keys = list(zip(sorted_out["docket_id"].to_pylist(), sorted_out["id"].to_pylist(), strict=True))
        assert keys == sorted(keys)

        multi_path = tmp_path / "multi.parquet"
        relations = [
            con.execute("SELECT i AS id FROM range(5) t(i)"),
            con.sql("SELECT i AS id FROM range(5, 10) t(i)"),
        ]
        write_queries(relations, multi_path, batch_size=3)
        assert pq.read_table(multi_path)["id"].to_pylist() == list(range(10))

    with pytest.raises(ValueError, match="at least one relation"):
        write_queries([], tmp_path / "none.parquet")
    assert not list(tmp_path.glob(".*.partial"))

    with pytest.raises(TypeError, match="DuckDB relation"):
        write_query("SELECT 1", tmp_path / "invalid.parquet")
