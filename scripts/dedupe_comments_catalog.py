#!/usr/bin/env python3
"""Audit, deduplicate and compact an Iceberg catalog table (``comments`` or ``dockets``).

The one-time seed that loaded the pre-existing R2 partition tree into the catalog
duplicated ``comments`` rows for agencies that were loaded more than once — its
per-agency ``DELETE`` did not remove prior rows on the R2 Data Catalog, so re-loads
accumulated exact copies (e.g. OMB ~2.5x, NARA ~3.8x; FWS/EPA/DOT clean).

The daily merge is affected by the *same* unreliable ``DELETE`` (see
``iceberg._merge``), just at a far smaller scale: only keys that are re-merged can
leave their old row behind, so a handful of near-1.00x duplicates trickle in per
run. The read surface hides them (``mcp_server`` dedups the ``comments`` view on
read); this job is how the physical rows are reclaimed.

The rebuild is also the table's **compaction**. Every merge commits a new data
file plus delete files, and DuckDB's Iceberg engine cannot rewrite or expire
them, so a table that is never rebuilt makes every scan pay for every merge since
it was created. ``comments`` is rebuilt weekly and merges in about a minute;
``dockets`` (281k rows) had never been rebuilt and took 26-63 minutes per merge.
``--compact`` rebuilds even when there are no duplicates, for that reason.

Default mode is a **read-only audit**: it reports every agency whose row count
exceeds its distinct key count, plus totals. Nothing is written.

``--apply`` rebuilds the table deduplicated (one row per key, latest
``modify_date``) through a sibling table and a ``DROP`` + ``INSERT`` swap (DuckDB's
Iceberg REST integration does not support ``ALTER TABLE RENAME``). ``comments`` is
rebuilt one agency at a time, since one statement over it OOMs the runner;
``dockets`` is small enough to rebuild in one commit (see
``iceberg.dedupe_table``). It never uses ``DELETE``, and the sibling is kept until
the rebuilt table's row count is verified, so an interrupted swap loses nothing and
re-running resumes it. The nightly ``publish-comments-mirror.yml`` refreshes the
public comments files; the next ETL run refreshes ``dockets.parquet``.

Reads/writes the catalog via ``R2_CATALOG_*``. See
``.github/workflows/dedupe-comments-catalog.yml``.

Usage:
    uv run python scripts/dedupe_comments_catalog.py                               # audit comments
    uv run python scripts/dedupe_comments_catalog.py --apply                       # dedupe comments
    uv run python scripts/dedupe_comments_catalog.py --table dockets               # audit dockets
    uv run python scripts/dedupe_comments_catalog.py --table dockets --apply --compact
"""

from __future__ import annotations

import argparse
import tempfile
import time
from os import getenv

from loguru import logger

from spicy_regs.schemas.regulations import RECORD_TYPES
from spicy_regs.sources import iceberg

# Tables small enough to rebuild in one commit (iceberg.dedupe_table whole_table).
WHOLE_TABLE = {"dockets"}


def _timed_audit(con, record_type, label: str):
    """Run the audit and log how long its full scan took (the compaction signal)."""
    started = time.monotonic()
    dupes = iceberg.audit_duplicates(con, record_type)
    logger.info("{} scan of {} took {:.1f}s", label, record_type.name, time.monotonic() - started)
    return dupes


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--table",
        choices=sorted(RECORD_TYPES.keys() & {"comments", "dockets"}),
        default="comments",
        help="Catalog table to audit and rebuild (default: comments).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Rebuild the table deduplicated. Without this flag the script only audits.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="With --apply, rebuild even when there are no duplicates, to compact the table's files.",
    )
    args = parser.parse_args()

    if not iceberg.is_configured():
        logger.error("R2 Data Catalog is not configured (R2_CATALOG_*); cannot proceed")
        return 1

    rt = RECORD_TYPES[args.table]
    key = rt.dedup_key
    con = iceberg._connect()
    try:
        # Keep peak memory bounded: fewer threads, a firm memory cap, and on-disk
        # spill for the per-agency dedup windows. The defaults suit the CI runner;
        # override via DEDUP_MEMORY_LIMIT / DEDUP_THREADS on a bigger host (a large
        # agency's window sort buffers whole rows, comment text included, so 5GB is
        # tight for the worst agency).
        mem_limit = getenv("DEDUP_MEMORY_LIMIT", "5GB")
        threads = getenv("DEDUP_THREADS", "2")
        logger.info("duckdb dedup limits: memory_limit={} threads={}", mem_limit, threads)
        con.execute("SET preserve_insertion_order=false")
        con.execute(f"SET memory_limit='{mem_limit}'")
        con.execute(f"SET threads={threads}")
        con.execute(f"SET temp_directory='{tempfile.gettempdir()}/duckdb_dedup_spill'")

        if args.apply and args.compact:
            # Straight to the rebuild: dedupe_table also resumes an interrupted
            # swap, when the live table may be missing and an audit would fail.
            try:
                _timed_audit(con, rt, "Pre-compaction")
            except Exception as e:
                logger.warning("pre-compaction scan of {} failed ({}); rebuilding anyway", rt.name, e)
            logger.info("Compacting {} (rebuild keeping latest modify_date per {})...", rt.name, key)
            before, after = iceberg.dedupe_table(con, rt, whole_table=args.table in WHOLE_TABLE)
            logger.info("Rebuilt: {:,} rows -> {:,} rows ({:,} duplicates removed)", before, after, before - after)
            remaining = _timed_audit(con, rt, "Post-compaction")
            if remaining:
                logger.error("Rebuild did NOT fully take: {} agency(ies) still show duplicates.", len(remaining))
                return 1
            logger.info("Verified clean: rows now equal distinct {} counts for every agency.", key)
            return 0

        dupes = _timed_audit(con, rt, "Audit")
        if not dupes:
            logger.info("No duplication: every agency's {} rows are unique by {}.", rt.name, key)
            return 0

        total_dupe_rows = sum(rows - distinct for _, rows, distinct in dupes)
        logger.warning(
            "{} agency(ies) carry duplicate {} rows ({:,} duplicate rows total):", len(dupes), rt.name, total_dupe_rows
        )
        logger.warning("{:<10} {:>14} {:>14} {:>8}", "agency", "rows", "distinct_ids", "factor")
        for agency, rows, distinct in dupes:
            factor = rows / distinct if distinct else 0
            logger.warning("{:<10} {:>14,} {:>14,} {:>7.2f}x", agency, rows, distinct, factor)

        if not args.apply:
            logger.info("Audit only (pass --apply to rebuild the table deduplicated).")
            return 0

        logger.info("Rebuilding {} deduplicated (keeping latest modify_date per {})...", rt.name, key)
        before, after = iceberg.dedupe_table(con, rt, whole_table=args.table in WHOLE_TABLE)
        logger.info("Rebuilt: {:,} rows -> {:,} rows ({:,} duplicates removed)", before, after, before - after)

        remaining = _timed_audit(con, rt, "Post-rebuild")
        if remaining:
            logger.error(
                "Dedup did NOT fully take: {} agency(ies) still show duplicates; investigate before re-running.",
                len(remaining),
            )
            return 1
        logger.info("Verified clean: rows now equal distinct {} counts for every agency.", key)
        return 0
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
