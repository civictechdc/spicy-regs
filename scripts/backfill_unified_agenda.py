#!/usr/bin/env python3
"""Backfill historical ``unified_agenda`` editions from reginfo.gov (#172).

The nightly ``run-rollup-unified-agenda`` cron only ever moves the table
*forward* — it discovers editions newer than the newest one already stored — so a
table that starts at a single edition (e.g. ``202510``) never gains history. But
the agenda's analytic value is the *comparison across editions* (schedule slip:
"the agency said March; how many editions has that date moved?"), which needs the
back-catalog.

This one-off backfill enumerates the Spring/Fall editions from ``--oldest``
through the current year, probes which reginfo.gov actually publishes, and runs
the ordinary Unified Agenda rollup over exactly those. The transform merges them
into the prior published table and dedups on ``(rin, agenda_edition)``, so rows
for new editions sit alongside the existing one with no schema change. reginfo.gov
is fully open (no API key).

Retention (#172 step 3): ``--oldest`` is the window. It defaults to ~10 years
back, which is enough for slip analysis and keeps the file small (~4K rows per
edition, so ~20 editions is ~80K rows). Pass ``199504`` for the full history.

Usage:
    # Build locally and inspect first (default: no upload, like the rollup):
    uv run python scripts/backfill_unified_agenda.py
    uv run python scripts/backfill_unified_agenda.py --oldest 201504
    # Publish the backfilled table to R2:
    uv run python scripts/backfill_unified_agenda.py --upload
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

import httpx
from dotenv import load_dotenv
from loguru import logger

from spicy_regs.pipelines.rollups.unified_agenda import UnifiedAgendaRollup
from spicy_regs.sources.unified_agenda import (
    UnifiedAgendaUnavailable,
    editions_since,
    probe_edition,
)


def _default_oldest() -> str:
    """~10 years back, as a Spring (``YYYY04``) edition."""
    return f"{date.today().year - 10}04"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--oldest",
        default=_default_oldest(),
        help="Oldest edition to backfill, YYYYMM with month 04 (Spring) or 10 (Fall). Default ~10 years back.",
    )
    parser.add_argument("--output-dir", type=Path, default=None, help="Output directory (default ./output)")
    parser.add_argument("--upload", action="store_true", help="Upload the backfilled table to R2 (default: off)")
    args = parser.parse_args()

    load_dotenv()

    candidates = editions_since(args.oldest)
    logger.info("Unified Agenda backfill: {} candidate editions from {}", len(candidates), args.oldest)

    with httpx.Client(follow_redirects=True) as client:  # probe_edition sets its own per-request timeout
        published = tuple(ed for ed in candidates if probe_edition(client, ed))
    if not published:
        logger.error("No published editions among {} candidates — is {} too recent?", len(candidates), args.oldest)
        return 1
    logger.info("Backfilling {} published editions: {}", len(published), ", ".join(published))

    try:
        UnifiedAgendaRollup(editions=published, output_dir=args.output_dir, skip_upload=not args.upload).run()
    except UnifiedAgendaUnavailable as exc:
        logger.error("Backfill failed: {}", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
