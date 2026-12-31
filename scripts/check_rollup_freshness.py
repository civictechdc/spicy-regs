#!/usr/bin/env python3
"""Check published tables for stale watermarks and stalled growth.

Covers both the base tables the daily ETL publishes (``dockets``, ``documents``)
and the external-source rollups. Date-backed sources are checked against
source-appropriate age budgets. Sources without a meaningful update date are
either tracked by row-count change (``usaspending_recipients``) or explicitly
skipped with a reason. The state file lets the daily workflow remember when a row
count last changed.

The comment corpus gets a coverage check instead of a date watermark: per-agency
row counts from ``comments_index.parquet``, compared with the last known-good
counts in the state file (see :func:`evaluate_comment_coverage`). The public
comments mirror also gets an age check on its last publish (see
:func:`evaluate_mirror_age`).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import duckdb
import httpx

DEFAULT_BASE_URL = "https://data.spicy-regs.dev"
FreshnessRow = tuple[str, str, str | None, int]
FreshnessState = dict[str, dict]


@dataclass(frozen=True)
class DateCheck:
    table: str
    column: str
    budget_days: int
    label: str | None = None


# Base tables published by the daily ETL (etl-new-pipeline.yml). They are not
# external rollups, but they share this machinery — a max watermark over the
# published Parquet on R2 — and nothing else was watching them. A silently
# swallowed upload failure froze `dockets` at 2026-07-02 for ~8 weeks without a
# single alert, while `comments` (covered by check-comments-freshness.yml) and
# every external rollup stayed green.
#
# `modify_date` is the watermark for both, NOT `posted_date`: documents carry
# future effective dates (months ahead of today), so max(posted_date) reads as
# fresh forever and can never detect a stall.
#
# 4-day budget: enough slack to ride out a three-day federal holiday weekend
# without paging, tight enough that a real break surfaces the same week.
BASE_TABLE_CHECKS = (
    DateCheck("dockets", "modify_date", 4),
    DateCheck("documents", "modify_date", 4),
)

EXTERNAL_DATE_CHECKS = (
    # The Federal Register publishes no edition on weekends, federal holidays or
    # closures. A Thursday closure plus a Friday holiday leaves four days with no
    # edition (2026-12-24 to 12-27: the 12-27 check paged on age 4 with the job
    # healthy), so use the same 4-day budget as the base tables.
    DateCheck("federal_register", "publication_date", 4),
    DateCheck("lobbying_filings", "dt_posted", 3),
    # Both metrics matter: update_date alone can stay green while recent
    # legislative actions are missing from an incompletely seeded congress.
    DateCheck("congress_bills", "update_date", 7, "update watermark"),
    DateCheck("congress_bills", "latest_action_date", 7, "latest action"),
    DateCheck("cfr_sections", "last_modified", 45),
    DateCheck("fec_committees", "last_file_date", 14),
    DateCheck("court_dockets", "date_filed", 14),
    DateCheck("gao_reports", "published_date", 14),
    DateCheck("crs_reports", "published_date", 14),
    # OIRA receives rules most weeks. The longest gaps since 2018 were 18 days
    # (2018-19 shutdown) and 14 days (Jan 2025 regulatory freeze), so 21 days
    # avoids paging on a freeze but still catches a stalled ingest.
    DateCheck("oira_reviews", "received_date", 21),
    # SEC issues rulemakings in batches around open meetings, with quiet
    # summer/shutdown stretches up to ~73–95 days since 2020 (36d max in 2026).
    # Unchanged activity pages do not rewrite fetched_at once backfill finishes,
    # so watch issue_date with a 90-day budget rather than fetched_at.
    DateCheck("sec_rulemakings", "issue_date", 90),
    # FDIC publishes Federal Register notices regularly (max gap since 2020 is
    # 30 days, 27 days in 2026) and every daily crawl refreshes the current
    # year's index page, updating fetched_at. Watch both so a broken workflow
    # pages within 4 days and a silent parser stall surfaces within 45 days.
    DateCheck("fdic_rulemakings", "publication_date", 45),
    DateCheck("fdic_rulemakings", "fetched_at", 4),
    # PCAOB and FEC go quiet for too long to watch an agency date: since 2020,
    # PCAOB's latest_release_date has gone 611 days without advancing and FEC's
    # last_updated 330. Watch fetched_at instead. Every nightly crawl rewrites it
    # for all FEC rulemakings and for each PCAOB docket whose status is not final,
    # so it stalls if the workflow stops or the source page no longer parses.
    # If every PCAOB docket ever becomes final and over a year old, this check
    # would page on a healthy crawl.
    DateCheck("pcaob_rulemakings", "fetched_at", 4),
    DateCheck("fec_rulemakings", "fetched_at", 4),
    # CRB re-reads both case indexes nightly, which rewrites fetched_at. Filings
    # arrive most weeks (max gap since 2020 is 26 days), so filing_date also
    # catches a case-page stall that the index refresh would hide.
    DateCheck("crb_proceedings", "fetched_at", 4),
    DateCheck("crb_filings", "filing_date", 45),
    # Every Federal Reserve run re-reads the open and recently closed proposals
    # plus a rotation of older ones, which rewrites fetched_at.
    DateCheck("frb_proposals", "fetched_at", 4),
    # Each state has its own files and its own job, so each gets its own check
    # and can't hide behind another state. Virginia's nightly run refetches
    # stages whose comment forum is open, which rewrites fetched_at.
    DateCheck("state_va_stages", "fetched_at", 4),
    # The DC Register comes out weekly and nearly every issue has a rule in it.
    # A run with nothing new rewrites no rows, so watch the issue date.
    DateCheck("state_dc_notices", "register_date", 21),
    # Maryland's daily run reads the latest issues again, which rewrites fetched_at.
    DateCheck("state_md_notices", "fetched_at", 4),
)

DATE_CHECKS = BASE_TABLE_CHECKS + EXTERNAL_DATE_CHECKS

ROW_CHANGE_BUDGETS = {"usaspending_recipients": 14}
SKIPPED = {
    "unified_agenda": "semiannual edition, not a daily date watermark",
    "sam_entities": "registration_date does not change when an existing entity is refreshed",
    # Promote these to DateChecks (date_created / date_received) once the first
    # publish lands — checking before then would 404 the whole freshness query.
    "fcc_proceedings": "not yet published to R2; first backfill pending",
    "fcc_filings": "not yet published to R2; first backfill pending",
    # reginfo.gov's bulk meeting export covers 2024 only, so there is no
    # watermark that should advance.
    "oira_meetings": "static 2024 export; no advancing date watermark",
    # Derived from comments + fec_committees, so it carries no date watermark of
    # its own; both of its sources are already watched above. Its row count is a
    # better signal — promote it to ROW_CHANGE_BUDGETS once the first publish
    # lands and a steady-state row count is known.
    "org_committee_links": "derived link table; no date watermark of its own",
    # Derived from comments.parquet, which publish-comments-mirror already
    # guards (row floor + agency coverage), and its own build refuses output
    # under a row floor. max(day) is not a staleness signal either: comment
    # posting is bursty and dockets go quiet for weeks.
    "docket_daily_comment_volume": "derived from comments; guarded by its build-time row floor",
    # Promote to a DateCheck on publication_date (EPA publishes SIP actions most
    # weeks) once the first publish lands.
    "state_program_approvals": "not yet published to R2; first build pending",
    # Virginia's comments are bursty (forums go quiet for weeks) and an action
    # changes only when a stage is refetched, so neither has a date that must
    # keep advancing. The same job writes all three, and state_va_stages is
    # watched in EXTERNAL_DATE_CHECKS.
    "state_va_actions": "written by the same job as state_va_stages, which is watched",
    "state_va_comments": "bursty public comments; state_va_stages is watched",
    # SEC and FDIC public comments are bursty (dockets go quiet for weeks);
    # their parent *_rulemakings tables are watched in EXTERNAL_DATE_CHECKS.
    "sec_comments": "bursty public comments; parent sec_rulemakings table is watched",
    "fdic_comments": "bursty public comments; parent fdic_rulemakings table is watched",
    # PCAOB comments and FEC documents are as bursty as their parent tables,
    # which are watched in EXTERNAL_DATE_CHECKS.
    "pcaob_comments": "bursty public comments; parent pcaob_rulemakings table is watched",
    "fec_rulemaking_documents": "bursty documents; parent fec_rulemakings table is watched",
    "frb_comments": "bursty public comments; parent frb_proposals table is watched",
}


def _query(base_url: str) -> str:
    branches = []
    for check in DATE_CHECKS:
        label = check.label or check.column
        branches.append(
            f"""SELECT '{check.table}' AS table_name, '{label}' AS metric,
                       CAST(MAX(TRY_CAST({check.column} AS TIMESTAMP)) AS VARCHAR) AS latest,
                       COUNT(*)::BIGINT AS row_count
                FROM read_parquet('{base_url}/{check.table}.parquet')"""
        )
    for table in ROW_CHANGE_BUDGETS:
        branches.append(
            f"""SELECT '{table}' AS table_name, 'row count' AS metric,
                       NULL::VARCHAR AS latest, COUNT(*)::BIGINT AS row_count
                FROM read_parquet('{base_url}/{table}.parquet')"""
        )
    return "\nUNION ALL\n".join(branches)


# Comment coverage. A dedupe swap that died mid-refill left `comments` with 103 of
# 179 agencies (#197), and nothing alerted for weeks: check-comments-freshness
# only compares agencies present in both the index and the rows, and the lost
# agencies were gone from both, so it stayed green. Knowing an agency *should*
# exist takes memory, which is what the state file is for. It holds the last
# known-good per-agency counts, and flags an agency that vanished, one that lost
# at least half its rows (and at least COVERAGE_MIN_AGENCY_DROP rows, so small
# agencies and the dedupe trickle don't page), or a corpus-wide drop beyond
# COVERAGE_MAX_TOTAL_DROP. On a failure the baseline is left alone, so the alert
# keeps firing until the rows come back or --accept-comment-coverage rebaselines.
COMMENTS_INDEX = "comments_index"
COVERAGE_STATE_KEY = "comments_coverage"
COVERAGE_MAX_AGENCY_DROP = 0.5
COVERAGE_MIN_AGENCY_DROP = 1_000
COVERAGE_MAX_TOTAL_DROP = 0.02


def _comment_counts_query(base_url: str) -> str:
    return f"""SELECT agency_code, CAST(SUM(row_count) AS BIGINT)
               FROM read_parquet('{base_url}/{COMMENTS_INDEX}.parquet')
               WHERE agency_code IS NOT NULL
               GROUP BY agency_code"""


def evaluate_comment_coverage(
    counts: dict[str, int],
    state: FreshnessState,
    today: date,
    accept: bool = False,
) -> list[str]:
    """Flag agencies that vanished or lost most of their comments since the baseline.

    Updates the baseline in ``state`` only when nothing is flagged, or when
    ``accept`` is set (a deliberate change being rebaselined).
    """
    baseline = state.get(COVERAGE_STATE_KEY, {}).get("agencies", {})
    failures: list[str] = []
    for agency, before in sorted(baseline.items(), key=lambda kv: -kv[1]):
        after = counts.get(agency)
        if after is None:
            failures.append(f"comments: agency {agency} vanished (had {before:,} rows)")
        elif before - after >= COVERAGE_MIN_AGENCY_DROP and after < before * (1 - COVERAGE_MAX_AGENCY_DROP):
            failures.append(f"comments: agency {agency} fell {before:,} -> {after:,} rows")
    before_total, after_total = sum(baseline.values()), sum(counts.values())
    if before_total and after_total < before_total * (1 - COVERAGE_MAX_TOTAL_DROP):
        failures.append(f"comments: total fell {before_total:,} -> {after_total:,} rows")

    if failures and not accept:
        print(f"FAIL: comments coverage — {len(failures)} problem(s); baseline kept")
    else:
        if failures:
            print(f"ACCEPTED: comments coverage rebaselined over {len(failures)} problem(s)")
            failures = []
        state[COVERAGE_STATE_KEY] = {"agencies": dict(counts), "as_of": today.isoformat()}
        print(f"OK: comments coverage agencies={len(counts)} rows={after_total:,}")
    return failures


# Public comments mirror age. The comment rows land in the Iceberg catalog, and
# publish-comments-mirror.yml copies them nightly into the public comments.parquet
# the UI and the MCP read. When that publish died on Nov 28 and 29, 2026 (the
# runner ran out of memory), the catalog kept growing, so check-comments-freshness
# stayed green while the public comments sat at Nov 27 for two days. Nothing
# above notices either: its comment checks read comments_index.parquet, which the
# ETL republishes on its own. Read `generations/comments/manifest.json` first
# (falling back to HEAD `comments.parquet` on 404). The publish runs daily at
# 21:30 UTC and this check at 23:50 UTC, so 36 hours rides out one late or
# retried publish and fails on the second missed night.
MIRROR_FILE = "comments.parquet"
MIRROR_MANIFEST = "generations/comments/manifest.json"
MIRROR_BUDGET_HOURS = 36


def _mirror_last_modified(base_url: str) -> str | None:
    """Return the mirror's publish timestamp from its generation manifest, or HEAD fallback on 404."""
    base = base_url.rstrip("/")
    with httpx.Client(timeout=20.0, follow_redirects=True) as client:
        resp = client.get(f"{base}/{MIRROR_MANIFEST}")
        if resp.status_code == 200:
            try:
                payload = resp.json()
            except ValueError:
                return None
            raw = payload.get("published_at") if isinstance(payload, dict) else None
            return raw.strip() if isinstance(raw, str) and raw.strip() else None
        if resp.status_code != 404:
            resp.raise_for_status()
        response = client.head(f"{base}/{MIRROR_FILE}")
        response.raise_for_status()
        return response.headers.get("last-modified")


def evaluate_mirror_age(raw_last_modified: str | None, now: datetime) -> list[str]:
    """Flag the public comments mirror when its last publish is older than the budget."""
    published = None
    for parser in (lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")), parsedate_to_datetime):
        try:
            published = parser(raw_last_modified) if raw_last_modified else None
            break
        except (TypeError, ValueError):
            continue
    if published is None:
        return [
            f"comments mirror: no parseable publish timestamp in {MIRROR_MANIFEST} "
            f"or {MIRROR_FILE} Last-Modified ({raw_last_modified!r})"
        ]
    if published.tzinfo is None:
        published = published.replace(tzinfo=timezone.utc)
    age_hours = (now - published).total_seconds() / 3600
    status = "OK" if age_hours <= MIRROR_BUDGET_HOURS else "STALE"
    print(
        f"{status}: comments mirror ({MIRROR_FILE}) published={published.isoformat()} "
        f"age={age_hours:.1f}h budget={MIRROR_BUDGET_HOURS}h"
    )
    if age_hours > MIRROR_BUDGET_HOURS:
        return [
            f"comments mirror ({MIRROR_FILE}) last published {age_hours:.0f}h ago "
            f"(budget {MIRROR_BUDGET_HOURS}h); check publish-comments-mirror.yml"
        ]
    return []


def _parse_latest(raw: str | None) -> date | None:
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).date()
    except ValueError:
        try:
            return date.fromisoformat(raw[:10])
        except ValueError:
            return None


def evaluate_date_rows(rows: Sequence[FreshnessRow], today: date) -> list[str]:
    """Return human-readable failures for the date-backed result rows."""
    budgets = {(c.table, c.label or c.column): c.budget_days for c in DATE_CHECKS}
    failures: list[str] = []
    for table, metric, raw_latest, row_count in rows:
        budget = budgets.get((table, metric))
        if budget is None:
            continue
        latest = _parse_latest(raw_latest)
        if latest is None:
            failures.append(f"{table} ({metric}): no parseable watermark across {row_count:,} rows")
            continue
        age = (today - latest).days
        status = "OK" if age <= budget else "STALE"
        print(f"{status}: {table} ({metric}) latest={latest} age={age}d budget={budget}d rows={row_count:,}")
        if age > budget:
            failures.append(f"{table} ({metric}) is {age}d old (budget {budget}d)")
    return failures


def evaluate_row_changes(
    rows: Sequence[FreshnessRow],
    state: FreshnessState,
    today: date,
) -> list[str]:
    """Update row-count state and flag tables unchanged beyond their budget."""
    failures: list[str] = []
    for table, metric, _latest, row_count in rows:
        if metric != "row count" or table not in ROW_CHANGE_BUDGETS:
            continue
        previous = state.get(table, {})
        previous_count = previous.get("count")
        if previous_count != row_count:
            state[table] = {"count": row_count, "last_changed": today.isoformat()}
            print(f"OK: {table} row count changed {previous_count!r} -> {row_count:,}")
            continue
        raw_changed = str(previous.get("last_changed", today.isoformat()))
        try:
            last_changed = date.fromisoformat(raw_changed)
        except ValueError:
            last_changed = today
        age = (today - last_changed).days
        budget = ROW_CHANGE_BUDGETS[table]
        status = "OK" if age <= budget else "STALE"
        print(f"{status}: {table} rows={row_count:,} unchanged={age}d budget={budget}d")
        if age > budget:
            failures.append(f"{table} row count has not changed for {age}d (budget {budget}d)")
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=os.environ.get("SPICY_REGS_R2_URL", DEFAULT_BASE_URL))
    parser.add_argument("--state-file", type=Path, default=Path(".rollup-freshness-state.json"))
    parser.add_argument("--today", type=date.fromisoformat, default=date.today(), help="Testing override (YYYY-MM-DD)")
    parser.add_argument(
        "--accept-comment-coverage",
        action="store_true",
        help="Rebaseline comment coverage to today's counts (after a deliberate removal)",
    )
    args = parser.parse_args()

    try:
        state = json.loads(args.state_file.read_text()) if args.state_file.exists() else {}
    except (OSError, json.JSONDecodeError):
        state = {}

    con = duckdb.connect()
    try:
        rows = con.execute(_query(args.base_url)).fetchall()
        comment_counts = dict(con.execute(_comment_counts_query(args.base_url)).fetchall())
    finally:
        con.close()

    try:
        mirror_last_modified = _mirror_last_modified(args.base_url)
        mirror_failures = evaluate_mirror_age(mirror_last_modified, datetime.now(timezone.utc))
    except httpx.HTTPError as exc:
        mirror_failures = [
            f"comments mirror: could not read {MIRROR_MANIFEST} (or {MIRROR_FILE} fallback) ({type(exc).__name__}: {exc})"
        ]

    failures = evaluate_date_rows(rows, args.today)
    failures.extend(evaluate_row_changes(rows, state, args.today))
    failures.extend(evaluate_comment_coverage(comment_counts, state, args.today, args.accept_comment_coverage))
    failures.extend(mirror_failures)
    args.state_file.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")

    for table, reason in SKIPPED.items():
        print(f"SKIP: {table} — {reason}")
    if failures:
        print("\nFreshness failures:")
        for failure in failures:
            print(f"- {failure}")
        return 1
    print("\nAll monitored base tables and external-source rollups are within budget.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
