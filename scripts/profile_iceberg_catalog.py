#!/usr/bin/env python3
"""Read-only profiler for Cloudflare Basin Catalog (R2 Data Catalog) Iceberg tables.

Inspects metadata, snapshots, file counts, DATA-file size distributions, table
properties, and optional Basin Catalog maintenance configs (zero writes).

Usage (requires DuckDB >= 1.5; use ``uv run --with`` while lockfile pins 1.4.x):
    uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py [--table NAME ...]
    uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --check-maintenance --json

Env: R2_CATALOG_URI, R2_CATALOG_WAREHOUSE, R2_CATALOG_TOKEN (+ optional R2_CATALOG_NAMESPACE);
optional R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY / R2_ENDPOINT for exact Avro manifest sizes;
optional CLOUDFLARE_API_TOKEN or R2_CATALOG_ADMIN_TOKEN (Workers R2 Data Catalog Read) for
--check-maintenance (falls back to R2_CATALOG_TOKEN). Exits 0 on success, 1 on error.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from datetime import datetime, timezone
from os import getenv
from typing import Any

import duckdb
import httpx
from dotenv import load_dotenv
from duckdb import BinderException, ConversionException, InvalidInputException, NotImplementedException

from spicy_regs.sources import iceberg

_MIB = 1024 * 1024
_HISTOGRAM_BUCKETS = ("<16M", "16-64M", "64-256M", ">256M")
_SIZE_LIMITS = ((16 * _MIB, "<16M"), (64 * _MIB, "16-64M"), (256 * _MIB + 1, "64-256M"))
_USER_AGENT = "spicy-regs-iceberg-profiler"
_SECRET_VARS = (
    "R2_CATALOG_TOKEN",
    "CLOUDFLARE_API_TOKEN",
    "R2_CATALOG_ADMIN_TOKEN",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
)
_AVRO_SQL = "SELECT data_file.file_path, data_file.file_size_in_bytes FROM read_avro({src}) WHERE status != 2"
_AVRO_SCHEMA_ERRORS = (NotImplementedException, BinderException, ConversionException, InvalidInputException)
HttpGet = Callable[..., httpx.Response]


def ensure_duckdb_15(version: str | None = None) -> str:
    """Return the DuckDB version string, raising RuntimeError if older than 1.5."""
    raw_version = duckdb.__version__ if version is None else version
    match = re.match(r"\Av?(\d+)\.(\d+)", raw_version.strip(), re.IGNORECASE)
    if match is None or (int(match.group(1)), int(match.group(2))) < (1, 5):
        raise RuntimeError(
            f"DuckDB >= 1.5 required (found {raw_version!r}); "
            "run via `uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py ...`."
        )
    return raw_version


def validate_identifier(value: str, label: str) -> str:
    """Validate an Iceberg namespace or table identifier."""
    if not re.match(r"\A[A-Za-z0-9_][A-Za-z0-9_-]*\Z", value):
        raise ValueError(f"Invalid {label}: {value!r}")
    return value


def parse_r2_catalog_uri(uri: str) -> tuple[str, str]:
    """Extract ``(account_id, bucket_name)`` from a Cloudflare R2 Data Catalog URI."""
    pattern = r"\Ahttps://catalog\.cloudflarestorage\.com/([A-Za-z0-9_-]+)/([A-Za-z0-9][A-Za-z0-9._-]*)/?\Z"
    match = re.match(pattern, uri)
    if match is None or ".." in match.group(2):
        raise ValueError("Invalid R2_CATALOG_URI: expected https://catalog.cloudflarestorage.com/<account>/<bucket>")
    return match.group(1), match.group(2)


def _redact(text: str, secrets: Sequence[str]) -> str:
    for secret in sorted({value for value in secrets if value}, key=len, reverse=True):
        text = text.replace(secret, "[REDACTED]")
    return text


def _live_content(entry: Mapping[str, Any]) -> str | None:
    if str(entry.get("status")).strip().upper() in ("2", "DELETED"):
        return None
    raw = entry.get("content")
    normalized = "" if raw is None else str(raw).strip().upper()
    # DuckDB 1.5.5 renders content code 0 (DATA) as 'EXISTING' in iceberg_metadata() (fixed in 2.0).
    if normalized in ("", "0", "DATA", "EXISTING"):
        return "DATA"
    return {"1": "POSITION_DELETES", "2": "EQUALITY_DELETES"}.get(normalized, normalized)


def _percentile(sorted_values: Sequence[int], quantile: float) -> float:
    position = quantile * (len(sorted_values) - 1)
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    return round(sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * (position - lower), 2)


def _by_id(items: Sequence[Mapping[str, Any]], key: str, target: Any, fallback_last: bool = True) -> Mapping[str, Any]:
    return next((item for item in items if item.get(key) == target), items[-1] if fallback_last and items else {})


def _filter_sizes(rows: Sequence[tuple[Any, Any]], active_paths: set[str]) -> dict[str, int]:
    return {str(path): int(size) for path, size in rows if path and size is not None and str(path) in active_paths}


def _maintenance_token() -> str:
    return getenv("CLOUDFLARE_API_TOKEN") or getenv("R2_CATALOG_ADMIN_TOKEN") or getenv("R2_CATALOG_TOKEN") or ""


def parse_table_metadata(raw: Mapping[str, Any] | str) -> dict[str, Any]:
    """Parse Iceberg table metadata JSON into format, partition, sort, and snapshot summaries."""
    parsed: Any = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(parsed, Mapping):
        raise ValueError(f"Expected Iceberg table metadata JSON object, got {type(parsed).__name__}")

    schema = _by_id(parsed.get("schemas") or [], "schema-id", parsed.get("current-schema-id"))
    field_names = {field["id"]: field["name"] for field in (schema.get("fields") or [])}
    warnings: list[str] = []
    format_version = parsed.get("format-version")
    if format_version != 2:
        warnings.append(f"format-version={format_version} (expected 2; Basin Catalog does not declare v3 compaction)")

    default_spec = _by_id(parsed.get("partition-specs") or [], "spec-id", parsed.get("default-spec-id"))
    partition_exprs = [
        f"{field.get('transform', 'identity')}({field_names.get(field.get('source-id'), field.get('name', '?'))})"
        for field in (default_spec.get("fields") or [])
    ]
    has_void = any(expr.lower().startswith("void(") for expr in partition_exprs)
    active_partition = any(not expr.lower().startswith("void(") for expr in partition_exprs)
    if has_void:
        warnings.append(f"partition-spec has void transform(s): {', '.join(partition_exprs)}")

    order_id = parsed.get("default-sort-order-id")
    matched_order = (
        {} if order_id in (None, 0) else _by_id(parsed.get("sort-orders") or [], "order-id", order_id, False)
    )
    sort_exprs = [
        f"{field.get('transform', 'identity')}({field_names.get(field.get('source-id'), '?')})"
        for field in (matched_order.get("fields") or [])
    ]
    if sort_exprs:
        warnings.append(f"active sort-order ({', '.join(sort_exprs)}); DuckDB 1.5.5 DML rejects sorted tables")

    snapshots = parsed.get("snapshots") or []
    timestamps = [snap["timestamp-ms"] for snap in snapshots if isinstance(snap.get("timestamp-ms"), (int, float))]
    snap_info: dict[str, Any] = {"count": len(snapshots), "oldest_at": None, "newest_at": None, "span_hours": None}
    if timestamps:
        min_ts = min(timestamps)
        max_ts = max(timestamps)
        snap_info["oldest_at"] = datetime.fromtimestamp(min_ts / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        snap_info["newest_at"] = datetime.fromtimestamp(max_ts / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        snap_info["span_hours"] = round((max_ts - min_ts) / 3_600_000, 2)
    return {
        "format_version": format_version,
        "warnings": warnings,
        "partition": {"spec": partition_exprs, "active": active_partition, "has_void": has_void},
        "sort": {"order": sort_exprs, "active": bool(sort_exprs)},
        "snapshots": snap_info,
    }


def summarize_files(
    entries: Sequence[Mapping[str, Any]], size_map: Mapping[str, int] | None = None, size_source: str = ""
) -> dict[str, Any]:
    """Aggregate live file counts and DATA-file size percentiles and histogram."""
    counts = {"DATA": 0, "POSITION_DELETES": 0, "EQUALITY_DELETES": 0}
    sizes: list[int] = []
    used_direct = False
    for entry in entries:
        content = _live_content(entry)
        if content is None:
            continue
        counts[content] = counts.get(content, 0) + 1
        if content != "DATA":
            continue
        file_size = entry.get("file_size_in_bytes")
        if file_size is not None:
            used_direct = True
        elif size_map is not None:
            file_size = size_map.get(str(entry.get("file_path") or ""))
        if file_size is not None:
            sizes.append(int(file_size))

    histogram = dict.fromkeys(_HISTOGRAM_BUCKETS, 0)
    for size_bytes in sizes:
        histogram[next((label for limit, label in _SIZE_LIMITS if size_bytes < limit), ">256M")] += 1
    sorted_sizes = sorted(sizes)
    if counts["DATA"] == 0:
        resolved_source = "empty"
    elif used_direct:
        resolved_source = "iceberg_metadata"
    else:
        resolved_source = size_source if sorted_sizes and size_source else "unavailable"
    return {
        "size_source": resolved_source,
        "sized_data_files": len(sorted_sizes),
        "counts": counts,
        "median_bytes": _percentile(sorted_sizes, 0.5) if sorted_sizes else None,
        "p95_bytes": _percentile(sorted_sizes, 0.95) if sorted_sizes else None,
        "histogram": histogram,
    }


def fetch_maintenance_config(
    uri: str,
    token: str,
    namespace: str | None = None,
    table: str | None = None,
    http_get: HttpGet | None = None,
) -> dict[str, Any]:
    """Read-only GET of Cloudflare Basin Catalog catalog-level or table-level maintenance config."""
    account_id, bucket = parse_r2_catalog_uri(uri)
    if (namespace is None) != (table is None):
        raise ValueError("namespace and table must either both be provided or both be omitted")
    if not token:
        raise ValueError(
            "CLOUDFLARE_API_TOKEN, R2_CATALOG_ADMIN_TOKEN, or R2_CATALOG_TOKEN is required for --check-maintenance"
        )
    base_url = f"https://api.cloudflare.com/client/v4/accounts/{account_id}/r2-catalog/{bucket}"
    if namespace is not None and table is not None:
        validate_identifier(namespace, "namespace")
        validate_identifier(table, "table")
        url = f"{base_url}/namespaces/{namespace}/tables/{table}/maintenance-configs"
        scope = "table"
    else:
        url = f"{base_url}/maintenance-configs"
        scope = "catalog"

    headers = {"Authorization": f"Bearer {token}", "User-Agent": _USER_AGENT}
    try:
        response = (
            httpx.get(url, headers=headers, timeout=15.0, follow_redirects=False)
            if http_get is None
            else http_get(url, headers=headers, timeout=15.0)
        )
    except httpx.HTTPError as exc:
        return {
            "status": "error",
            "scope": scope,
            "status_code": None,
            "error": _redact(f"{type(exc).__name__}: {exc}", (token,)),
        }

    body: Any = {}
    with suppress(ValueError):
        body = response.json()
    if response.status_code != 200 or not isinstance(body, Mapping) or not body.get("success"):
        raw_errors = body.get("errors") if isinstance(body, Mapping) and isinstance(body.get("errors"), list) else ()
        messages = [str(err.get("message", err) if isinstance(err, Mapping) else err) for err in raw_errors]
        detail = _redact("; ".join(messages) or f"HTTP {response.status_code}", (token,))
        return {"status": "error", "scope": scope, "status_code": response.status_code, "error": detail}

    result = body["result"] if isinstance(body.get("result"), Mapping) else {}
    config = result["maintenance_config"] if isinstance(result.get("maintenance_config"), Mapping) else result
    out: dict[str, Any] = {
        "status": "ok",
        "scope": scope,
        "compaction": config.get("compaction") or {},
        "snapshot_expiration": config.get("snapshot_expiration") or {},
    }
    if "credential_status" in result:
        out["credential_status"] = result["credential_status"]
    return out


def _resolve_manifest_sizes(
    con: Any, manifests: Sequence[str], active_paths: set[str]
) -> tuple[dict[str, int], list[str]]:
    """Read DATA file sizes from Avro manifests without storming on auth/network errors."""
    if not manifests:
        return {}, []

    def is_schema_error(exc: Exception) -> bool:
        return isinstance(exc, _AVRO_SCHEMA_ERRORS) or any(
            word in str(exc).lower() for word in ("union_by_name", "schema", "mismatch")
        )

    single_sql = _AVRO_SQL.format(src="?")
    attempts: list[tuple[str, Any]] = (
        [(single_sql, manifests[0])]
        if len(manifests) == 1
        else [(_AVRO_SQL.format(src="?, union_by_name=true"), list(manifests)), (single_sql, list(manifests))]
    )
    for idx, (sql, param) in enumerate(attempts):
        try:
            return _filter_sizes(con.execute(sql, [param]).fetchall(), active_paths), []
        except Exception as exc:
            if not is_schema_error(exc) or len(manifests) == 1:
                return {}, [f"manifest Avro read failed ({type(exc).__name__}: {exc})"]
            # DuckDB 1.5.5 rejects union_by_name on read_avro while plain multi-file batch succeeds.
            if idx == 0 and "union_by_name" not in str(exc).lower():
                break

    rows: list[tuple[Any, Any]] = []
    failed = 0
    aborted_after: int | None = None
    last_error = ""
    for idx, manifest_path in enumerate(manifests):
        try:
            rows.extend(con.execute(single_sql, [manifest_path]).fetchall())
        except Exception as exc:
            failed += 1
            last_error = f"{type(exc).__name__}: {exc}"
            if not is_schema_error(exc):
                aborted_after = idx + 1
                break
    if not failed:
        return _filter_sizes(rows, active_paths), []
    if aborted_after is not None:
        unread = failed + (len(manifests) - aborted_after)
        msg = (
            f"manifest Avro read aborted after {aborted_after}/{len(manifests)} manifest(s) "
            f"({unread} unread; {last_error})"
        )
    else:
        msg = f"manifest Avro read failed on {failed}/{len(manifests)} manifest(s) ({last_error})"
    return _filter_sizes(rows, active_paths), [msg]


def _resolve_file_sizes(
    con: Any, table_ref: str, entries: Sequence[Mapping[str, Any]], columns: Sequence[str]
) -> tuple[dict[str, int], str, list[str]]:
    """Resolve DATA file sizes via Avro manifests, falling back to ``iceberg_column_stats()``."""
    if not entries or "file_size_in_bytes" in columns:
        return {}, "", []
    live_data = [entry for entry in entries if entry.get("file_path") and _live_content(entry) == "DATA"]
    active_paths = {str(entry["file_path"]) for entry in live_data}
    if not active_paths:
        return {}, "", []

    manifests = sorted({str(entry["manifest_path"]) for entry in live_data if entry.get("manifest_path")})
    if any(path.startswith("s3://") for path in manifests) and all(getenv(var) for var in iceberg._REQUIRED_S3_ENV):
        with suppress(Exception):
            iceberg.create_s3_secret(con)

    sizes, avro_warnings = _resolve_manifest_sizes(con, manifests, active_paths)
    if sizes:
        return sizes, "manifest_avro", avro_warnings

    stats_sql = (
        "SELECT file_path, SUM(column_size) FROM iceberg_column_stats(?) "
        "WHERE column_size IS NOT NULL GROUP BY file_path"
    )
    try:
        approx_sizes = _filter_sizes(con.execute(stats_sql, [table_ref]).fetchall(), active_paths)
    except Exception as exc:
        return {}, "", [*avro_warnings, f"iceberg_column_stats() fallback failed ({type(exc).__name__}: {exc})"]
    if approx_sizes:
        extra = avro_warnings if len(approx_sizes) < len(active_paths) else []
        return approx_sizes, "iceberg_column_stats_approx", extra
    return {}, "", avro_warnings


def profile_table(
    con: Any,
    table: str,
    namespace: str = "default",
    check_maintenance: bool = False,
    http_get: HttpGet | None = None,
) -> dict[str, Any]:
    """Collect read-only Iceberg metadata, file stats, properties, and optional maintenance config."""
    validate_identifier(namespace, "namespace")
    validate_identifier(table, "table")
    table_ref = f'{iceberg._CATALOG_ALIAS}."{namespace}"."{table}"'
    try:
        meta_rows = con.execute(
            "SELECT CAST(metadata AS JSON) FROM iceberg_load_table_response(?)", [table_ref]
        ).fetchall()
    except Exception as exc:
        if "iceberg_load_table_response" in str(exc):
            raise RuntimeError(
                "iceberg_load_table_response() unavailable; "
                "run via `uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py ...`."
            ) from exc
        raise
    if not meta_rows or meta_rows[0][0] is None:
        raise RuntimeError(f"iceberg_load_table_response({table_ref!r}) returned no metadata")

    meta_summary = parse_table_metadata(meta_rows[0][0])
    snap_rows = con.execute("SELECT count(*) FROM iceberg_snapshots(?)", [table_ref]).fetchall()
    snap_count = int(snap_rows[0][0]) if snap_rows and snap_rows[0][0] is not None else 0
    if meta_summary["snapshots"]["count"] != snap_count:
        meta_summary["warnings"].append(
            f"snapshot count mismatch: metadata={meta_summary['snapshots']['count']}, iceberg_snapshots={snap_count}"
        )

    meta_cur = con.execute("SELECT * FROM iceberg_metadata(?)", [table_ref])
    meta_cols = [col[0].lower() for col in (meta_cur.description or ())]
    entries = [dict(zip(meta_cols, row, strict=False)) for row in meta_cur.fetchall()]

    size_map, size_source, size_warnings = _resolve_file_sizes(con, table_ref, entries, meta_cols)
    file_summary = summarize_files(entries, size_map=size_map, size_source=size_source)
    data_count = file_summary["counts"]["DATA"]
    sized_count = file_summary["sized_data_files"]
    if data_count > 0 and sized_count < data_count:
        source_label = file_summary["size_source"]
        msg = (
            f"partial file-size coverage: sized {sized_count} of {data_count} DATA file(s) ({source_label})"
            if sized_count > 0
            else f"file sizes unavailable for {data_count} DATA file(s)"
        )
        meta_summary["warnings"].extend([msg, *size_warnings])

    prop_rows = con.execute("SELECT key, value FROM iceberg_table_properties(?)", [table_ref]).fetchall()
    report: dict[str, Any] = {
        "table": table,
        "namespace": namespace,
        **meta_summary,
        "files": file_summary,
        "properties": dict(sorted((str(key), str(value)) for key, value in prop_rows)),
    }
    if check_maintenance:
        maint = fetch_maintenance_config(getenv("R2_CATALOG_URI", ""), _maintenance_token(), namespace, table, http_get)
        report["maintenance"] = maint
        if maint["status"] == "error":
            report["warnings"].append(f"table maintenance check failed: {maint['error']}")
    return report


def _format_maintenance(maintenance: Mapping[str, Any]) -> str:
    if maintenance.get("status") != "ok":
        return f"error ({maintenance.get('error', 'unknown error')})"

    def policy_text(policy: Mapping[str, Any]) -> str:
        if not policy:
            return "unset"
        extras = [f"{key}={value}" for key, value in sorted(policy.items()) if key != "state"]
        state = str(policy.get("state", "configured"))
        return f"{state} ({', '.join(extras)})" if extras else state

    parts = [f"credentials={maintenance['credential_status']}"] if "credential_status" in maintenance else []
    parts.append(f"compaction={policy_text(maintenance.get('compaction') or {})}")
    parts.append(f"snapshot_expiration={policy_text(maintenance.get('snapshot_expiration') or {})}")
    return ", ".join(parts)


def format_report(catalog_info: Mapping[str, Any], reports: Sequence[Mapping[str, Any]]) -> str:
    """Render the profile payload as a readable multi-line operator report."""
    lines = [f"Iceberg Profile (namespace={catalog_info['namespace']}, duckdb={catalog_info['duckdb']})"]
    if "maintenance" in catalog_info:
        lines.append(f"Catalog maintenance: {_format_maintenance(catalog_info['maintenance'])}")
    lines.extend(f"WARNING: {warning}" for warning in (catalog_info.get("warnings") or ()))

    for report in reports:
        part = report["partition"]
        snaps = report["snapshots"]
        files = report["files"]
        counts = files["counts"]
        part_text = (
            "unpartitioned"
            if not part["spec"]
            else ", ".join(part["spec"]) + ("" if part["active"] else " (void/inactive)")
        )
        snap_text = (
            f"{snaps['count']} (none)"
            if snaps["count"] == 0 or snaps["oldest_at"] is None
            else f"{snaps['count']} ({snaps['oldest_at']} .. {snaps['newest_at']}, {snaps['span_hours']}h)"
        )
        deletes = f"POSITION_DELETES={counts['POSITION_DELETES']}, EQUALITY_DELETES={counts['EQUALITY_DELETES']}"
        if counts["DATA"] == 0:
            files_text = f"DATA=0 (empty), {deletes}"
            sizes_text = "n/a"
        else:
            sized = files["sized_data_files"]
            total = counts["DATA"]
            files_text = f"DATA={total} (sized {sized}/{total} via {files['size_source']}), {deletes}"
            med = f"{files['median_bytes'] / _MIB:.1f}M" if files["median_bytes"] is not None else "n/a"
            p95 = f"{files['p95_bytes'] / _MIB:.1f}M" if files["p95_bytes"] is not None else "n/a"
            hist = " ".join(f"{bucket}:{files['histogram'][bucket]}" for bucket in _HISTOGRAM_BUCKETS)
            sizes_text = f"median={med}, p95={p95} [{hist}]"

        props = report.get("properties") or {}
        props_text = ", ".join(f"{key}={value}" for key, value in props.items()) if props else "none"
        sort_text = ", ".join(report["sort"]["order"]) if report["sort"]["order"] else "unsorted"
        lines.append(
            f"\n=== {report['namespace']}.{report['table']} ===\n"
            f"  Format:      v{report['format_version']}\n"
            f"  Partition:   {part_text}\n"
            f"  Sort order:  {sort_text}\n"
            f"  Snapshots:   {snap_text}\n"
            f"  Files:       {files_text}\n"
            f"  DATA sizes:  {sizes_text}\n"
            f"  Properties:  {props_text}"
        )
        if "maintenance" in report:
            lines.append(f"  Maintenance: {_format_maintenance(report['maintenance'])}")
        lines.extend(f"  WARNING: {warning}" for warning in report["warnings"])
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for read-only Basin Catalog Iceberg profiling."""
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--table", action="append", dest="tables", help="Table to profile (default: comments, dockets)."
    )
    parser.add_argument("--check-maintenance", action="store_true", help="Read-only GET of catalog/table maintenance.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON report to stdout.")
    args = parser.parse_args(argv)

    tables = args.tables or ["comments", "dockets"]
    secrets = tuple(getenv(var, "") for var in _SECRET_VARS)
    con = None
    try:
        duckdb_version = ensure_duckdb_15()
        namespace = validate_identifier(iceberg._namespace(), "namespace")
        for table in tables:
            validate_identifier(table, "table")
        if args.check_maintenance and (catalog_uri := getenv("R2_CATALOG_URI")):
            parse_r2_catalog_uri(catalog_uri)

        catalog_info: dict[str, Any] = {"namespace": namespace, "duckdb": duckdb_version}
        con = iceberg._connect()
        if args.check_maintenance:
            catalog_maint = fetch_maintenance_config(getenv("R2_CATALOG_URI", ""), _maintenance_token())
            catalog_info["maintenance"] = catalog_maint
            if catalog_maint["status"] == "error":
                catalog_info["warnings"] = [f"catalog maintenance check failed: {catalog_maint['error']}"]
            elif catalog_maint.get("credential_status") not in (None, "present"):
                catalog_info["warnings"] = [
                    f"catalog maintenance credentials {catalog_maint['credential_status']}; "
                    "managed compaction will not run"
                ]
        reports = [profile_table(con, table, namespace, args.check_maintenance) for table in tables]
    except Exception as exc:
        detail = str(exc) or type(exc).__name__
        print(f"ERROR: {_redact(detail, secrets)}", file=sys.stderr)
        return 1
    finally:
        if con is not None:
            con.close()

    output = (
        json.dumps({"catalog": catalog_info, "tables": reports}, indent=2, default=str)
        if args.as_json
        else format_report(catalog_info, reports)
    )
    print(_redact(output, secrets))
    failed = catalog_info.get("maintenance", {}).get("status") == "error" or any(
        report.get("maintenance", {}).get("status") == "error" for report in reports
    )
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
