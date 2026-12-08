"""Hermetic offline unit tests for scripts/profile_iceberg_catalog.py."""

from __future__ import annotations

import json
from typing import Any

import duckdb
import httpx
import pytest

from scripts import profile_iceberg_catalog as profiler

MIB = 1024 * 1024
BASE_URI = "https://catalog.cloudflarestorage.com/acct/bkt"
_META_COLS = ["manifest_path", "status", "content", "file_path"]


@pytest.fixture(autouse=True)
def _block_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent a developer's local .env from leaking into offline CLI tests."""
    monkeypatch.setattr(profiler, "load_dotenv", lambda *args, **kwargs: False)


def _sample_meta(
    *,
    fmt: int = 2,
    partition_fields: list[dict[str, Any]] | None = None,
    sort_orders: list[dict[str, Any]] | None = None,
    sort_id: int | None = 0,
    snapshots: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    specs = [{"spec-id": 0, "fields": []}]
    if partition_fields is not None:
        specs.append({"spec-id": 1, "fields": partition_fields})
    default_snaps = [{"timestamp-ms": 1_764_547_200_000}, {"timestamp-ms": 1_764_720_000_000}]
    return {
        "format-version": fmt,
        "schemas": [{"schema-id": 0, "fields": [{"id": 2, "name": "agency_code"}]}],
        "default-spec-id": 1 if partition_fields is not None else 0,
        "partition-specs": specs,
        "default-sort-order-id": sort_id,
        "sort-orders": sort_orders or [{"order-id": 0, "fields": []}],
        "snapshots": default_snaps if snapshots is None else snapshots,
    }


class _FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]], columns: list[str]) -> None:
        self._rows = rows
        self.description = [(col,) for col in columns]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeCon:
    """Minimal DuckDB connection fake recording executed SQL and bound parameters."""

    def __init__(
        self,
        files: list[tuple[Any, ...]] | None = None,
        columns: list[str] | None = None,
        snap_count: int = 2,
        props: list[tuple[str, str]] | None = None,
        meta: dict[str, Any] | None = None,
        **overrides: Any,
    ) -> None:
        meta_json = json.dumps(_sample_meta() if meta is None else meta)
        self.handlers: dict[str, Any] = {
            "iceberg_load_table_response": ([(meta_json,)], ["metadata"]),
            "iceberg_snapshots": ([(snap_count,)], ["count"]),
            "iceberg_metadata": (list(files or ()), list(_META_COLS if columns is None else columns)),
            "iceberg_table_properties": (list(props or ()), ["key", "value"]),
            **overrides,
        }
        self.calls: list[tuple[str, Any]] = []
        self.closed = False

    def execute(self, sql: str, params: Any = None) -> _FakeCursor:
        param = params[0] if params else None
        self.calls.append((sql, param))
        handler = next(value for key, value in self.handlers.items() if key in sql)
        result = handler(sql, param) if callable(handler) else handler
        if isinstance(result, Exception):
            raise result
        return _FakeCursor(result[0], result[1])

    def close(self) -> None:
        self.closed = True


def _cf_response(
    status_code: int = 200, *, result: Any = None, errors: list[Any] | None = None, text: str | None = None
) -> httpx.Response:
    if text is not None:
        return httpx.Response(status_code, text=text)
    if errors is not None:
        return httpx.Response(status_code, json={"success": False, "errors": errors})
    return httpx.Response(status_code, json={"success": True, "result": result})


def _setup_cli(
    monkeypatch: pytest.MonkeyPatch, *, con: _FakeCon | None = None, props: list[tuple[str, str]] | None = None
) -> tuple[dict[str, str], _FakeCon]:
    secrets = {
        "R2_CATALOG_TOKEN": "cat-secret-111",
        "CLOUDFLARE_API_TOKEN": "cf-admin-token-222",
        "R2_ACCESS_KEY_ID": "r2-access-key-333",
        "R2_SECRET_ACCESS_KEY": "r2-secret-key-444",
    }
    monkeypatch.setenv("R2_CATALOG_URI", BASE_URI)
    monkeypatch.setenv("R2_CATALOG_WAREHOUSE", "w")
    for key, value in secrets.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(profiler, "ensure_duckdb_15", lambda: "1.5.5")
    active_con = con or _FakeCon(
        [("m.avro", "ADDED", "DATA", "f.parquet", 4 * MIB)], [*_META_COLS, "file_size_in_bytes"], props=props
    )
    monkeypatch.setattr(profiler.iceberg, "_connect", lambda: active_con)
    return secrets, active_con


def _forbid_non_get(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError("Non-GET HTTP method is forbidden in read-only profiler")


# --- Validation, DuckDB version guard, and secret redaction ----------------


def test_parse_r2_catalog_uri_accepts_valid_forms() -> None:
    assert profiler.parse_r2_catalog_uri(BASE_URI) == ("acct", "bkt")
    assert profiler.parse_r2_catalog_uri(f"{BASE_URI}/") == ("acct", "bkt")


_INVALID_URIS = [
    "",
    "http://catalog.cloudflarestorage.com/a/b",
    "https://evil.com/a/b",
    "https://catalog.cloudflarestorage.com.evil.com/a/b",
    "https://user:pass@catalog.cloudflarestorage.com/a/b",
    *[
        f"https://catalog.cloudflarestorage.com{suffix}"
        for suffix in (":443/a/b", "/a", "/a/b/c", "/../b", "/a/..", "/a/b..c", "/a/b?x=1", "/a/b#f", "/a/b;", "/a/b\n")
    ],
]


@pytest.mark.parametrize("bad_uri", _INVALID_URIS)
def test_parse_r2_catalog_uri_rejects_invalid_uris(bad_uri: str) -> None:
    with pytest.raises(ValueError, match="Invalid R2_CATALOG_URI"):
        profiler.parse_r2_catalog_uri(bad_uri)


def test_validate_identifier_accepts_hyphenated_and_reports_label() -> None:
    assert profiler.validate_identifier("comments_probe-1", "table") == "comments_probe-1"
    with pytest.raises(ValueError, match="Invalid namespace"):
        profiler.validate_identifier("bad.ns", "namespace")


@pytest.mark.parametrize("bad_ident", ["", "a; DROP TABLE x", "a.b", "../x", "comments\n", "-bad"])
def test_validate_identifier_rejects_unsafe_values(bad_ident: str) -> None:
    with pytest.raises(ValueError, match="Invalid table"):
        profiler.validate_identifier(bad_ident, "table")


@pytest.mark.parametrize("good_version", ["1.5", "1.5.5", "v1.5.5-dev3", "V1.5.0", "2.0.1"])
def test_ensure_duckdb_15_accepts_supported_versions(good_version: str) -> None:
    assert profiler.ensure_duckdb_15(good_version) == good_version


@pytest.mark.parametrize("bad_version", ["1.4.4", "V1.4.4", "duckdb-1.4.4", "", "   ", "unknown"])
def test_ensure_duckdb_15_rejects_old_or_malformed_versions(monkeypatch, bad_version: str) -> None:
    monkeypatch.setattr(profiler.duckdb, "__version__", "1.5.5")
    with pytest.raises(RuntimeError, match=r"uv run --with 'duckdb>=1\.5\.5'"):
        profiler.ensure_duckdb_15(bad_version)


def test_redact_replaces_longest_secrets_first() -> None:
    redacted = profiler._redact("leaked abcdef-suffix and abc", ("abc", "abcdef-suffix", ""))
    assert redacted == "leaked [REDACTED] and [REDACTED]"
    assert "suffix" not in redacted


# --- Metadata parsing & file summary ---------------------------------------


def test_parse_table_metadata_v2_partitioned_and_snapshot_span() -> None:
    summary = profiler.parse_table_metadata(
        json.dumps(_sample_meta(partition_fields=[{"source-id": 2, "transform": "identity"}]))
    )
    assert summary["format_version"] == 2
    assert summary["warnings"] == []
    assert summary["partition"] == {"spec": ["identity(agency_code)"], "active": True, "has_void": False}
    assert summary["snapshots"]["span_hours"] == 48.0


def test_parse_table_metadata_warnings_and_edge_cases() -> None:
    v3 = profiler.parse_table_metadata(_sample_meta(fmt=3))
    assert any("format-version=3" in warning for warning in v3["warnings"])

    void_part = profiler.parse_table_metadata(_sample_meta(partition_fields=[{"source-id": 2, "transform": "void"}]))
    assert void_part["partition"]["active"] is False
    assert void_part["partition"]["has_void"] is True
    assert any("void" in warning for warning in void_part["warnings"])

    non_zero = [{"order-id": 1, "fields": [{"source-id": 2, "transform": "identity", "direction": "asc"}]}]
    assert profiler.parse_table_metadata(_sample_meta(sort_orders=non_zero, sort_id=0))["sort"]["active"] is False
    assert profiler.parse_table_metadata(_sample_meta(sort_orders=non_zero, sort_id=None))["sort"]["active"] is False
    sorted_meta = profiler.parse_table_metadata(_sample_meta(sort_orders=non_zero, sort_id=1))
    assert sorted_meta["sort"]["active"] is True
    assert any("sort-order" in warning for warning in sorted_meta["warnings"])

    null_fields = _sample_meta(snapshots=[])
    null_fields["schemas"][0]["fields"] = None
    assert profiler.parse_table_metadata(null_fields)["snapshots"] == {
        "count": 0,
        "oldest_at": None,
        "newest_at": None,
        "span_hours": None,
    }
    with pytest.raises(ValueError, match="metadata JSON object"):
        profiler.parse_table_metadata("[1, 2]")


def test_summarize_files_quantiles_codes_and_empty_states() -> None:
    entries: list[dict[str, Any]] = [
        {"status": "ADDED", "content": "DATA", "file_size_in_bytes": 4 * MIB},
        {"status": "ADDED", "content": "EXISTING", "file_size_in_bytes": 16 * MIB},  # DuckDB 1.5.5 DATA quirk
        {"status": 1, "content": 0, "file_size_in_bytes": 40 * MIB},
        {"status": "ADDED", "content": "DATA", "file_size_in_bytes": 256 * MIB},
        {"status": "ADDED", "content": "DATA", "file_size_in_bytes": 300 * MIB},
        {"status": 1, "content": 1},
        {"status": "ADDED", "content": 2},
        {"status": 2, "content": 0, "file_size_in_bytes": 999 * MIB},
    ]
    summary = profiler.summarize_files(entries)
    assert summary["size_source"] == "iceberg_metadata"
    assert summary["sized_data_files"] == 5
    assert summary["counts"] == {"DATA": 5, "POSITION_DELETES": 1, "EQUALITY_DELETES": 1}
    assert summary["median_bytes"] == 40 * MIB
    assert summary["p95_bytes"] == pytest.approx(291.2 * MIB)
    assert summary["histogram"] == {"<16M": 1, "16-64M": 2, "64-256M": 1, ">256M": 1}

    even = profiler.summarize_files(
        [{"status": "ADDED", "content": "DATA", "file_size_in_bytes": mb * MIB} for mb in (10, 20, 40, 80)]
    )
    assert even["median_bytes"] == 30 * MIB
    single = profiler.summarize_files([{"status": "ADDED", "content": "DATA", "file_size_in_bytes": 10 * MIB}])
    assert single["median_bytes"] == 10 * MIB
    assert single["p95_bytes"] == 10 * MIB
    assert profiler.summarize_files([])["size_source"] == "empty"
    unavail = profiler.summarize_files([{"status": "ADDED", "content": "DATA", "file_path": "f.parquet"}])
    assert unavail["size_source"] == "unavailable"
    assert unavail["sized_data_files"] == 0


# --- profile_table SQL contracts and Avro / column_stats fallbacks ---------


def test_profile_table_metadata_error_paths() -> None:
    con_missing = _FakeCon(
        iceberg_load_table_response=duckdb.CatalogException("Function iceberg_load_table_response does not exist")
    )
    with pytest.raises(RuntimeError, match="iceberg_load_table_response"):
        profiler.profile_table(con_missing, "comments")

    with pytest.raises(duckdb.HTTPException):
        profiler.profile_table(_FakeCon(iceberg_load_table_response=duckdb.HTTPException("HTTP 500")), "comments")

    for empty_rows in ([], [(None,)]):
        with pytest.raises(RuntimeError, match="returned no metadata"):
            profiler.profile_table(_FakeCon(iceberg_load_table_response=(empty_rows, ["metadata"])), "comments")


def test_profile_table_duckdb_155_plain_batch_and_s3_secret(monkeypatch) -> None:
    s3_secret_calls: list[Any] = []
    monkeypatch.setattr(profiler.iceberg, "create_s3_secret", lambda con: s3_secret_calls.append(con))
    for var in profiler.iceberg._REQUIRED_S3_ENV:
        monkeypatch.setenv(var, "configured")

    rows = [
        ("s3://bkt/m0.avro", "ADDED", "EXISTING", "s3://bkt/f0.parquet"),
        ("s3://bkt/m1.avro", "ADDED", "EXISTING", "s3://bkt/f1.parquet"),
    ]

    def fake_avro(sql: str, param: Any) -> Any:
        if "union_by_name=true" in sql:
            return duckdb.NotImplementedException("'union_by_name' not implemented for Avro reader yet")
        assert isinstance(param, list)
        return ([("s3://bkt/f0.parquet", 12 * MIB), ("s3://bkt/f1.parquet", 140 * MIB)], ["p", "s"])

    con = _FakeCon(rows, snap_count=2, props=[("write.parquet.compression-codec", "zstd")], read_avro=fake_avro)
    report = profiler.profile_table(con, "comments_probe-1")

    assert len(s3_secret_calls) == 1
    assert any(param == 'reg_catalog."default"."comments_probe-1"' for _, param in con.calls)
    assert report["files"]["size_source"] == "manifest_avro"
    assert report["files"]["sized_data_files"] == 2
    assert report["properties"] == {"write.parquet.compression-codec": "zstd"}
    assert report["warnings"] == []
    assert sum(1 for sql, _ in con.calls if "read_avro" in sql) == 2


def test_profile_table_mixed_schema_per_manifest_and_partial_warning() -> None:
    rows = [("m0.avro", "EXISTING", "DATA", "old.parquet"), ("m1.avro", "ADDED", "DATA", "new.parquet")]

    def mixed_avro(sql: str, param: Any) -> Any:
        if isinstance(param, list):
            return duckdb.BinderException("Avro schema mismatch across manifests")
        if param == "m0.avro":
            return ([("old.parquet", 12 * MIB)], ["p", "s"])
        return duckdb.InvalidInputException("corrupt avro schema")

    con = _FakeCon(rows, snap_count=1, read_avro=mixed_avro)
    report = profiler.profile_table(con, "comments")

    assert report["files"]["size_source"] == "manifest_avro"
    assert report["files"]["sized_data_files"] == 1
    assert any("snapshot count mismatch" in warning for warning in report["warnings"])
    assert any("partial file-size coverage: sized 1 of 2" in warning for warning in report["warnings"])
    assert any("manifest Avro read failed on 1/2" in warning for warning in report["warnings"])


def test_profile_table_per_manifest_aborts_early_and_reports_unread_count() -> None:
    rows = [(f"m{i}.avro", "ADDED", "DATA", f"f{i}.parquet") for i in range(4)]

    def abort_avro(sql: str, param: Any) -> Any:
        if isinstance(param, list):
            return duckdb.BinderException("Avro schema mismatch")
        if param == "m0.avro":
            return ([("f0.parquet", 20 * MIB)], ["p", "s"])
        return duckdb.HTTPException("HTTP 403 Forbidden")

    con = _FakeCon(rows, read_avro=abort_avro)
    report = profiler.profile_table(con, "comments")

    assert sum(1 for sql, _ in con.calls if "read_avro" in sql) == 3
    assert report["files"]["sized_data_files"] == 1
    assert any("aborted after 2/4 manifest(s) (3 unread;" in warning for warning in report["warnings"])


def test_profile_table_auth_error_skips_manifest_storm_and_uses_column_stats() -> None:
    rows = [(f"m{i}.avro", "ADDED", "DATA", f"f{i}.parquet") for i in range(4)]
    stats = ([(f"f{i}.parquet", (i + 1) * 20 * MIB) for i in range(4)], ["file_path", "bytes"])
    con = _FakeCon(rows, read_avro=duckdb.HTTPException("HTTP 403 Forbidden"), iceberg_column_stats=stats)

    report = profiler.profile_table(con, "comments")
    avro_calls = [sql for sql, _ in con.calls if "read_avro" in sql]
    stats_calls = [sql for sql, _ in con.calls if "iceberg_column_stats" in sql]

    assert len(avro_calls) == 1
    assert len(stats_calls) == 1
    assert "status" not in stats_calls[0].lower()
    assert report["files"]["size_source"] == "iceberg_column_stats_approx"
    assert report["files"]["sized_data_files"] == 4
    assert report["files"]["median_bytes"] == 50 * MIB
    assert report["files"]["histogram"] == {"<16M": 0, "16-64M": 3, "64-256M": 1, ">256M": 0}


def test_profile_table_single_manifest_and_unavailable_fallback() -> None:
    rows = [("m0.avro", "ADDED", "DATA", "f0.parquet")]
    con_single = _FakeCon(rows, read_avro=([("f0.parquet", 24 * MIB)], ["p", "s"]))
    assert profiler.profile_table(con_single, "dockets")["files"]["size_source"] == "manifest_avro"
    assert not any("union_by_name" in sql for sql, _ in con_single.calls)

    con_fail = _FakeCon(
        rows, read_avro=duckdb.HTTPException("403"), iceberg_column_stats=duckdb.CatalogException("missing")
    )
    unavail = profiler.profile_table(con_fail, "dockets")
    assert unavail["files"]["size_source"] == "unavailable"
    assert any("file sizes unavailable" in warning for warning in unavail["warnings"])


# --- Maintenance API & CLI end-to-end --------------------------------------


def test_fetch_maintenance_config_catalog_and_table(monkeypatch) -> None:
    token = "cf-secret-token-999"
    for method in ("post", "put", "patch", "delete"):
        monkeypatch.setattr(httpx, method, _forbid_non_get)

    seen_calls: list[tuple[str, dict[str, str], bool]] = []

    def fake_get(url: str, *, headers: dict[str, str], timeout: float, follow_redirects: bool) -> httpx.Response:
        seen_calls.append((url, headers, follow_redirects))
        if url.endswith("/r2-catalog/bkt/maintenance-configs"):
            cfg = {
                "compaction": {"state": "enabled", "target_size_mb": 128},
                "snapshot_expiration": {"state": "enabled"},
            }
            return _cf_response(result={"credential_status": "present", "maintenance_config": cfg})
        return _cf_response(result={"compaction": {"state": "disabled"}})

    monkeypatch.setattr(httpx, "get", fake_get)
    catalog = profiler.fetch_maintenance_config(BASE_URI, token)
    assert catalog["status"] == "ok"
    assert catalog["scope"] == "catalog"
    assert catalog["credential_status"] == "present"
    assert catalog["compaction"]["target_size_mb"] == 128
    assert seen_calls[0][2] is False
    assert seen_calls[0][1]["User-Agent"] == "spicy-regs-iceberg-profiler"

    table = profiler.fetch_maintenance_config(BASE_URI, token, "default", "comments")
    assert table["status"] == "ok"
    assert table["scope"] == "table"
    assert table["compaction"] == {"state": "disabled"}


def test_fetch_maintenance_config_validation() -> None:
    with pytest.raises(ValueError, match="required for --check-maintenance"):
        profiler.fetch_maintenance_config(BASE_URI, "")
    with pytest.raises(ValueError, match="both be provided"):
        profiler.fetch_maintenance_config(BASE_URI, "tok", namespace="default")


@pytest.mark.parametrize(
    ("responder", "expected_status", "expected_fragment"),
    [
        (lambda _tok: httpx.ConnectError("failed with cf-secret-token-999"), None, "[REDACTED]"),
        (lambda tok: _cf_response(403, errors=[{"message": f"bad {tok}"}]), 403, "[REDACTED]"),
        (lambda _tok: _cf_response(502, text="Bad Gateway"), 502, "HTTP 502"),
        (lambda _tok: _cf_response(200, errors=["denied"]), 200, "denied"),
    ],
)
def test_fetch_maintenance_config_error_responses(
    responder, expected_status: int | None, expected_fragment: str
) -> None:
    token = "cf-secret-token-999"

    def fake_get(url: str, **kwargs: Any) -> httpx.Response:
        outcome = responder(token)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    result = profiler.fetch_maintenance_config(BASE_URI, token, http_get=fake_get)
    assert result["status"] == "error"
    assert result["status_code"] == expected_status
    assert expected_fragment in result["error"]
    assert token not in json.dumps(result)


def test_main_cli_defaults_and_text_output(monkeypatch, capsys) -> None:
    _, con = _setup_cli(monkeypatch, props=[("k", "v")])

    assert profiler.main([]) == 0
    assert con.closed is True
    text_out = capsys.readouterr().out
    assert "=== default.comments ===" in text_out
    assert "=== default.dockets ===" in text_out
    assert "Properties:  k=v" in text_out


def test_main_cli_check_maintenance_token_precedence_and_exit_codes(monkeypatch, capsys) -> None:
    secrets, _ = _setup_cli(monkeypatch)
    cf_tok = secrets["CLOUDFLARE_API_TOKEN"]
    auth_headers: list[str] = []

    def ok_get(url: str, *, headers: dict[str, str], timeout: float, follow_redirects: bool) -> httpx.Response:
        auth_headers.append(headers["Authorization"])
        if url.endswith("/r2-catalog/bkt/maintenance-configs"):
            return _cf_response(
                result={"credential_status": "absent", "maintenance_config": {"compaction": {"state": "enabled"}}}
            )
        return _cf_response(result={"maintenance_config": {}})

    monkeypatch.setattr(httpx, "get", ok_get)
    assert profiler.main(["--table", "comments", "--check-maintenance", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert all(header == f"Bearer {cf_tok}" for header in auth_headers)
    assert payload["catalog"]["maintenance"]["credential_status"] == "absent"
    assert any("credentials absent" in warning for warning in payload["catalog"]["warnings"])

    monkeypatch.setattr(httpx, "get", lambda *a, **k: _cf_response(403, errors=[{"message": f"denied {cf_tok}"}]))
    assert profiler.main(["--table", "comments", "--check-maintenance"]) == 1
    maint_err_out = capsys.readouterr().out
    assert "Catalog maintenance: error" in maint_err_out
    assert cf_tok not in maint_err_out


def test_main_cli_redacts_secrets_and_handles_empty_error_message(monkeypatch, capsys) -> None:
    secrets, _ = _setup_cli(monkeypatch)

    def fail_connect() -> Any:
        raise duckdb.HTTPException("401 " + " ".join(secrets.values()))

    monkeypatch.setattr(profiler.iceberg, "_connect", fail_connect)
    assert profiler.main(["--table", "comments"]) == 1
    stderr = capsys.readouterr().err
    assert "[REDACTED]" in stderr
    for secret in secrets.values():
        assert secret not in stderr

    def fail_empty() -> Any:
        raise RuntimeError()

    monkeypatch.setattr(profiler.iceberg, "_connect", fail_empty)
    assert profiler.main(["--table", "comments"]) == 1
    assert capsys.readouterr().err.strip() == "ERROR: RuntimeError"

    cat_tok = secrets["R2_CATALOG_TOKEN"]
    monkeypatch.setenv("R2_CATALOG_URI", f"https://catalog.cloudflarestorage.com/{cat_tok}$/bkt")
    assert profiler.main(["--table", "comments", "--check-maintenance"]) == 1
    assert cat_tok not in capsys.readouterr().err


def test_main_exits_nonzero_on_old_duckdb(monkeypatch, capsys) -> None:
    monkeypatch.setattr(profiler.duckdb, "__version__", "1.4.4")
    assert profiler.main(["--table", "comments"]) == 1
    assert "DuckDB >= 1.5" in capsys.readouterr().err


def test_format_report_empty_snapshots_and_void_partition() -> None:
    con = _FakeCon(
        files=[],
        snap_count=0,
        meta=_sample_meta(snapshots=[], partition_fields=[{"source-id": 2, "transform": "void"}]),
    )
    rendered = profiler.format_report(
        {"namespace": "default", "duckdb": "1.5.5"}, [profiler.profile_table(con, "empty_tbl")]
    )
    assert "Snapshots:   0 (none)" in rendered
    assert "Partition:   void(agency_code) (void/inactive)" in rendered
    assert "Files:       DATA=0 (empty)" in rendered
    assert "Properties:  none" in rendered
