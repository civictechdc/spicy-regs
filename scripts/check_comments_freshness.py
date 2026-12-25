#!/usr/bin/env python3
"""Flag staleness between ``comments_index`` and the row-level ``comments`` surface.

Use --public to verify the published release independently of the live catalog.
Compare the flat file and index by agency, docket, year and month. Recheck the
release metadata after reading to catch a publication in progress.

For catalog diagnostics the default mode retains two checks:

1. Freshness — per ``agency_code``, the latest ``(year, month)`` in
   ``comments_index`` vs the latest ``posted_date`` month actually materialized in
   the ``comments`` read surface; flags agencies whose rows lag the index.
2. Uniqueness — per ``agency_code``, ``count(*)`` vs ``count(distinct comment_id)``
   in the ``comments`` surface; flags agencies carrying duplicate rows (which
   inflate counts and repeat comments — the one-time seed did this for agencies it
   loaded more than once, and the freshness check alone can't see it).

Both run against whatever the MCP server is configured to read: the R2 Data
Catalog (Iceberg) when ``R2_CATALOG_*`` is set, otherwise the public monolithic
``comments.parquet``. So they validate the *actual* surface users query.

Usage:
    uv run python scripts/check_comments_freshness.py --public
    uv run python scripts/check_comments_freshness.py
    uv run python scripts/check_comments_freshness.py --agency OMB
    uv run python scripts/check_comments_freshness.py --limit 50

Exit code is 1 when any agency is flagged (so it can drive a cron/CI alert), 0
otherwise.
"""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import mcp_server
from spicy_regs.sources.iceberg import comments_index_sql
from spicy_regs.sources.r2 import COMMENTS_DAILY, COMMENTS_ETAGS, mirror_owns_daily
from spicy_regs.transforms.build_docket_daily_comment_volume import (
    AGENCY_ROWS,
    SCHEMA,
    daily_sql,
    group_postings,
    monthly_sql,
)

# Per-agency: index's latest (year, month) as YYYYMM vs the latest posted_date
# month actually present in the comments rows. A frugal aggregation — MAX is
# streaming and the GROUP BY is ~hundreds of agencies — so it stays well within
# memory even over tens of millions of comment rows.
_FRESHNESS_SQL = """
WITH idx AS (
    SELECT agency_code,
           MAX(year * 100 + month) AS idx_max_ym,
           CAST(SUM(row_count) AS BIGINT) AS idx_rows
    FROM comments_index
    {idx_where}
    GROUP BY agency_code
),
rows AS (
    SELECT agency_code,
           MAX(
               EXTRACT(YEAR FROM CAST(posted_date AS TIMESTAMP)) * 100
               + EXTRACT(MONTH FROM CAST(posted_date AS TIMESTAMP))
           ) AS rows_max_ym,
           COUNT(*) AS actual_rows
    FROM comments
    WHERE posted_date IS NOT NULL
    {rows_where}
    GROUP BY agency_code
)
SELECT i.agency_code,
       i.idx_max_ym,
       r.rows_max_ym,
       i.idx_rows,
       COALESCE(r.actual_rows, 0) AS actual_rows
FROM idx i
LEFT JOIN rows r USING (agency_code)
WHERE r.agency_code IS NULL
   OR r.rows_max_ym IS NULL
   OR r.rows_max_ym < i.idx_max_ym
ORDER BY i.idx_rows DESC
"""


# Per-agency duplication: the row-level surface should hold exactly one row per
# comment_id. When count(*) exceeds count(distinct comment_id) the table carries
# duplicate rows (the one-time seed did this for agencies loaded more than once),
# which inflates counts and repeats comments. This catches that class of bug that
# the month-lag freshness check above can't see.
_DUP_SQL = """
SELECT agency_code,
       count(*) AS rows,
       count(DISTINCT comment_id) AS distinct_ids
FROM comments
WHERE agency_code IS NOT NULL
{rows_where}
GROUP BY agency_code
ORDER BY count(*) - count(DISTINCT comment_id) DESC
"""


def _fmt_ym(ym: int | None) -> str:
    if ym is None:
        return "—"
    return f"{ym // 100:04d}-{ym % 100:02d}"


def _check_freshness(con, idx_where: str, rows_where: str, limit: int) -> bool:
    """Report agencies whose comment rows lag the index. Returns True if any flagged."""
    flagged = con.execute(_FRESHNESS_SQL.format(idx_where=idx_where, rows_where=rows_where)).fetchall()
    if not flagged:
        print("OK (freshness): every agency's comment rows are at least as current as the index.")
        return False

    print(f"STALE: {len(flagged)} agency partition(s) lag the comments index\n")
    print(f"{'agency':<10} {'index_to':<9} {'rows_to':<9} {'index_rows':>12} {'actual_rows':>12}")
    print("-" * 56)
    for agency, idx_ym, rows_ym, idx_rows, actual_rows in flagged[:limit]:
        print(f"{agency:<10} {_fmt_ym(idx_ym):<9} {_fmt_ym(rows_ym):<9} {idx_rows:>12,} {actual_rows:>12,}")
    if len(flagged) > limit:
        print(f"... and {len(flagged) - limit} more (raise --limit to see them)")
    return True


def _agency_counts(con, rows_where: str):
    return con.execute(_DUP_SQL.format(rows_where=rows_where)).fetchall()


def _check_duplicates(counts, limit: int) -> bool:
    """Report agencies with duplicate comment_id rows."""
    flagged = [row for row in counts if row[1] > row[2]]
    if not flagged:
        print("OK (uniqueness): every agency's comment rows are unique by comment_id.")
        return False

    total_dupes = sum(rows - distinct for _, rows, distinct in flagged)
    print(f"\nDUPLICATED: {len(flagged)} agency(ies) carry duplicate comment rows ({total_dupes:,} duplicate rows)\n")
    print(f"{'agency':<10} {'rows':>14} {'distinct_ids':>14} {'factor':>8}")
    print("-" * 48)
    for agency, rows, distinct in flagged[:limit]:
        factor = rows / distinct if distinct else 0
        print(f"{agency:<10} {rows:>14,} {distinct:>14,} {factor:>7.2f}x")
    if len(flagged) > limit:
        print(f"... and {len(flagged) - limit} more (raise --limit to see them)")
    return True


def _check_groups(con, agency: str | None, limit: int, *, grouped: bool = False) -> bool:
    """Check both directions, including equal totals with different docket counts."""
    rows = con.execute(
        f"""
        WITH actual AS ({monthly_sql("posting_groups") if grouped else comments_index_sql("comments")}),
        idx AS (
            SELECT agency_code, docket_id, year, month, sum(row_count) AS row_count, count(*) AS copies
            FROM comments_index GROUP BY 1, 2, 3, 4
        ),
        mismatches AS (
            SELECT agency_code, docket_id, year, month, i.row_count AS indexed, a.row_count AS observed
            FROM idx i FULL OUTER JOIN actual a USING (agency_code, docket_id, year, month)
            WHERE i.copies <> 1 OR i.row_count IS DISTINCT FROM a.row_count
               OR i.agency_code IS NULL OR a.agency_code IS NULL
        )
        SELECT *, count(*) OVER () FROM mismatches
        WHERE (? IS NULL OR agency_code = ?) ORDER BY 1,2,3,4 LIMIT ?
    """,
        [agency, agency, max(1, limit)],
    ).fetchall()
    if not rows:
        print("OK (public counts): every indexed group matches the public rows.")
        return False
    print(f"Public comments differ in {rows[0][-1]} groups (agency, docket, year, month, index, rows)")
    for row in rows:
        print(*row[:-1])
    return True


def _verify_etag(client, key: str, expected: str | None) -> None:
    response = client.head(f"{mcp_server.R2_BASE_URL}/{quote(key, safe='/=')}")
    response.raise_for_status()
    if not expected or not expected.strip() or response.headers.get("etag") != expected:
        raise RuntimeError(f"Missing or mismatched ETag for {key}. Check the comments mirror and retry.")


def _check_daily(con, client, expected: str) -> bool:
    """Compare each daily row, including duplicate rows and the selected agency."""
    response = client.get(f"{mcp_server.R2_BASE_URL}/{COMMENTS_DAILY}")
    response.raise_for_status()
    if not expected or response.headers.get("etag") != expected:
        raise RuntimeError("Missing or mismatched ETag for daily counts")
    daily = pq.ParquetFile(pa.BufferReader(response.content)).read()
    if daily.schema.remove_metadata() != SCHEMA:
        raise RuntimeError("Unexpected daily counts schema")
    con.register("daily", daily)
    difference = con.execute(f"""
        WITH actual AS ({daily_sql("posting_groups")})
        (FROM daily EXCEPT ALL FROM actual)
        UNION ALL
        (FROM actual EXCEPT ALL FROM daily)
        LIMIT 1
    """).fetchone()
    if difference:
        print("Public daily count differs from posted comments:", difference)
    return difference is not None


def _check_public(agency: str | None, rows_where: str, limit: int) -> int:
    """Check the selected public objects even when the catalog has moved on."""
    with (
        httpx.Client(timeout=60, follow_redirects=True) as client,
        duckdb.connect(config={"threads": 2, "memory_limit": "6GB"}) as con,
    ):
        response = client.get(f"{mcp_server.R2_BASE_URL}/comments_index.parquet")
        response.raise_for_status()
        index = pq.ParquetFile(pa.BufferReader(response.content)).read()
        metadata = index.schema.metadata or {}
        if COMMENTS_ETAGS not in metadata:
            raise RuntimeError("Public index lacks ETags. Publish a full comments mirror first.")
        etags = json.loads(metadata[COMMENTS_ETAGS])
        combined = COMMENTS_DAILY in etags
        if mirror_owns_daily() and not combined:
            raise RuntimeError("Missing daily ETag in the combined comments index")
        _verify_etag(client, "comments.parquet", etags.get("comments.parquet"))
        con.register("comments_index", index)
        con.read_parquet(f"{mcp_server.R2_BASE_URL}/comments.parquet").create_view("comments")
        # Daily rows can combine agencies. Only a full check can compare them.
        grouped = combined and not agency
        if grouped:
            group_postings(con, "comments")
        drift = _check_groups(con, agency, limit, grouped=grouped)
        if grouped and _check_daily(con, client, etags[COMMENTS_DAILY]):
            drift = True
        counts = _agency_counts(con, rows_where)
        duplicates = _check_duplicates(counts, limit)
        if not agency and AGENCY_ROWS.encode() in metadata:
            if json.loads(metadata[AGENCY_ROWS.encode()]) != {code: rows for code, rows, _ in counts}:
                raise RuntimeError("Agency row counts in the index do not match the flat file")

        parts = {f"comments/agency/agency_code={code}/part-0.parquet" for code, _, _ in counts}
        if agency and not parts:
            raise RuntimeError(f"No public comment partition for {agency}")
        if combined:
            parts.add(COMMENTS_DAILY)
        if not agency and set(etags) != {"comments.parquet", *parts}:
            raise RuntimeError("The index ETag list does not match the flat file's agencies and counts")

        def verify_part(key):
            _verify_etag(client, key, etags.get(key))

        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(verify_part, parts))
        _verify_etag(client, "comments.parquet", etags.get("comments.parquet"))
        _verify_etag(client, "comments_index.parquet", response.headers.get("etag"))
    return int(drift or duplicates)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--public", action="store_true", help="Check the public counts and file ETags")
    parser.add_argument("--agency", help="Restrict the check to a single agency_code")
    parser.add_argument("--limit", type=int, default=100, help="Max flagged agencies to print (default 100)")
    args = parser.parse_args()

    if args.agency:
        safe = args.agency.replace("'", "''")
        idx_where = f"WHERE agency_code = '{safe}'"
        rows_where = f"AND agency_code = '{safe}'"
    else:
        idx_where = ""
        rows_where = ""

    if args.public:
        return _check_public(args.agency, rows_where, args.limit)

    # A one-off script that owns and closes its own connection — use the builder
    # directly, not the shared cached connection the MCP tools reuse.
    con = mcp_server._build_connection()
    try:
        stale = _check_freshness(con, idx_where, rows_where, args.limit)
        duplicated = _check_duplicates(_agency_counts(con, rows_where), args.limit)
    finally:
        con.close()

    return 1 if (stale or duplicated) else 0


if __name__ == "__main__":
    sys.exit(main())
