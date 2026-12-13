#!/usr/bin/env python3
"""Flag staleness between ``comments_index`` and the row-level ``comments`` surface.

The comment *counts* (``comments_index``, ``feed_summary``, ``agency_stats``) and
the row-level ``comments`` table are produced by different steps. If they drift —
the index advertises comments for a month the row data doesn't actually contain —
then count queries look current while ``SELECT ... FROM comments`` returns nothing
for recent dockets. That exact gap (OMB-2026-0034 showed ~39k June-2026 comments
in the index but zero rows in ``comments``) is what this check catches.

It runs three checks, each of which can independently flag:

1. Freshness — per ``agency_code``, the latest ``(year, month)`` in
   ``comments_index`` vs the latest ``posted_date`` month actually materialized in
   the ``comments`` read surface; flags agencies whose rows lag the index.
2. Uniqueness — per ``agency_code``, ``count(*)`` vs ``count(distinct comment_id)``
   in the ``comments`` surface; flags agencies carrying duplicate rows (which
   inflate counts and repeat comments — the one-time seed did this for agencies it
   loaded more than once, and the freshness check alone can't see it).
3. Mirror age — the public ``comments.parquet`` object's ``Last-Modified`` vs now;
   flags when the mirror is older than a threshold (default 48h). The index-vs-rows
   freshness check (1) is *relative*: when the "Publish comments mirror" job stops
   (e.g. a runner lost communication, #263), the index and the rows freeze together
   so they stay mutually consistent and (1) passes green on days-old data. This
   absolute-age guard catches that regardless of why the publish stalled. The
   object is rewritten every publish, so its age tracks the job, not comment volume.

Both run against whatever the MCP server is configured to read: the R2 Data
Catalog (Iceberg) when ``R2_CATALOG_*`` is set, otherwise the public monolithic
``comments.parquet``. So they validate the *actual* surface users query.

Usage:
    uv run python scripts/check_comments_freshness.py
    uv run python scripts/check_comments_freshness.py --agency OMB
    uv run python scripts/check_comments_freshness.py --limit 50

Exit code is 1 when any agency is flagged (so it can drive a cron/CI alert), 0
otherwise.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx

from spicy_regs import mcp_server

# One missed daily publish is tolerated before paging; two is a stall. Override
# with COMMENTS_MIRROR_MAX_AGE_HOURS or --max-age-hours.
DEFAULT_MIRROR_MAX_AGE_HOURS = 48.0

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
HAVING count(*) > count(DISTINCT comment_id)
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


def _check_duplicates(con, rows_where: str, limit: int) -> bool:
    """Report agencies with duplicate comment_id rows. Returns True if any flagged."""
    flagged = con.execute(_DUP_SQL.format(rows_where=rows_where)).fetchall()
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


def evaluate_mirror_age(last_modified: str | None, now: datetime, max_age_hours: float) -> str | None:
    """Return a failure message if the published mirror is missing a Last-Modified
    or is older than ``max_age_hours``; else None. Pure (no I/O) so it is tested
    without a network, like the ``evaluate_*`` helpers in check_rollup_freshness."""
    if not last_modified:
        return "comments.parquet served no Last-Modified header; cannot confirm the publish ran"
    try:
        published = parsedate_to_datetime(last_modified)
    except (TypeError, ValueError):
        return f"comments.parquet Last-Modified is unparseable: {last_modified!r}"
    if published.tzinfo is None:
        published = published.replace(tzinfo=timezone.utc)
    age_hours = (now - published).total_seconds() / 3600
    if age_hours > max_age_hours:
        return (
            f"comments.parquet is {age_hours:.1f}h old (published {published.isoformat()}, "
            f"threshold {max_age_hours:.0f}h) — the Publish comments mirror job may have stopped"
        )
    return None


def _check_mirror_age(max_age_hours: float) -> bool:
    """HEAD the public comments.parquet and flag if it is too old. Returns True if flagged.

    A transient HEAD failure (R2 blip) is warned, not flagged, so a network blip
    does not page; only a mirror that is confirmed served-but-stale fails the job.
    """
    url = f"{mcp_server.R2_BASE_URL}/comments.parquet"
    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.head(url)
            response.raise_for_status()
            last_modified = response.headers.get("last-modified")
    except httpx.HTTPError as exc:
        print(f"WARN (mirror age): HEAD {url} failed ({type(exc).__name__}); not flagging a transient error.")
        return False

    failure = evaluate_mirror_age(last_modified, datetime.now(timezone.utc), max_age_hours)
    if failure:
        print(f"STALE (mirror age): {failure}")
        return True
    print(f"OK (mirror age): comments.parquet published within {max_age_hours:.0f}h (Last-Modified {last_modified}).")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agency", help="Restrict the check to a single agency_code")
    parser.add_argument("--limit", type=int, default=100, help="Max flagged agencies to print (default 100)")
    parser.add_argument(
        "--max-age-hours",
        type=float,
        default=float(os.environ.get("COMMENTS_MIRROR_MAX_AGE_HOURS", DEFAULT_MIRROR_MAX_AGE_HOURS)),
        help="Flag when the public comments.parquet is older than this (default 48).",
    )
    args = parser.parse_args()

    if args.agency:
        safe = args.agency.replace("'", "''")
        idx_where = f"WHERE agency_code = '{safe}'"
        rows_where = f"AND agency_code = '{safe}'"
    else:
        idx_where = ""
        rows_where = ""

    # A one-off script that owns and closes its own connection — use the builder
    # directly, not the shared cached connection the MCP tools reuse.
    con = mcp_server._build_connection()
    try:
        stale = _check_freshness(con, idx_where, rows_where, args.limit)
        duplicated = _check_duplicates(con, rows_where, args.limit)
    finally:
        con.close()

    # Mirror age is a global property of the published object, so skip it for a
    # scoped --agency debug run and only gate the full scheduled check on it.
    aged = _check_mirror_age(args.max_age_hours) if not args.agency else False

    return 1 if (stale or duplicated or aged) else 0


if __name__ == "__main__":
    sys.exit(main())
