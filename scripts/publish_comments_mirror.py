#!/usr/bin/env python3
"""Publish the public comments read-mirror from the Iceberg catalog.

Export the catalog once. Build monthly counts, daily counts, and per-agency
shards from that exact frozen Parquet file, then publish immutable generations
and legacy aliases together:

* ``comments/agency/agency_code={X}/part-<sha12>.parquet`` + ``manifest.json``
  (plus legacy ``part-0.parquet``) — per-agency tree
* ``comments.parquet`` + ``generations/comments/manifest.json`` — flat monolith
  (also the freshness heartbeat for ``check_rollup_freshness``)
* ``comments_index.parquet`` + ``generations/comments_index/manifest.json`` —
  committed last with ``IfMatch`` and every member's verified ETag

Only this job publishes ``comments_index.parquet``. Ingestion and seed
operations can advance the catalog without changing the published baseline.
``COMMENTS_MIRROR_DAILY=true`` transfers ``docket_daily_comment_volume.parquet``
to this job.

Reads the catalog (``R2_CATALOG_*``) and writes public Parquet (``R2_*``). It is
read-only against the catalog; the only writes are the public mirror files. Runs
on a daily cron after the ETL batches settle, plus manual dispatch — see
``.github/workflows/publish-comments-mirror.yml``.

Two checks run before anything is uploaded: a total row-count floor, and an
agency-set guard that refuses to publish when an agency in the currently
published ``comments_index.parquet`` is absent from the new export. The second
exists because a dedupe swap that died mid-refill left the catalog holding 103 of
179 agencies, and the mirror republished that for weeks with nothing noticing
(#197). A deliberate removal is let through with ``--allow-missing-agency``. The
same comparison also refuses an agency that loses most of its rows (override:
``--allow-agency-shrink``).

Usage:
    uv run python scripts/publish_comments_mirror.py
    uv run python scripts/publish_comments_mirror.py --skip-upload   # build locally only
    uv run python scripts/publish_comments_mirror.py --allow-missing-agency ERULE
"""

from __future__ import annotations

import argparse
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.pipelines.rollups.docket_daily_comment_volume import check_row_floor
from spicy_regs.schemas.regulations import RECORD_TYPES
from spicy_regs.sources import iceberg, immutable_publish, r2
from spicy_regs.transforms import partition_comments
from spicy_regs.transforms.build_docket_daily_comment_volume import AGENCY_ROWS

# The mirror runs with R2_ALLOW_SHRINK=1 (see the workflow): re-exporting from the
# catalog legitimately changes on-disk size — the sorted, freshly-compressed
# partitions can be several times *smaller* than the old published files while
# holding *more* rows — so r2's byte-size shrink guard produces false positives.
# This row-count floor replaces that protection with one appropriate for a full
# export: a catastrophically empty/broken catalog read (which would otherwise wipe
# the public files) is caught here before anything is uploaded. The live table is
# tens of millions of rows; a floor well below that only trips on real breakage.
MIN_EXPECTED_ROWS = 1_000_000


# Per-agency shrink guard: the agency-set check alone passes an agency that is
# still present but holds a sliver of its rows. After #197's recovery started,
# VA reappeared with 12 comments of its ~386k, and publishing overwrote its full
# partition with that stub. An agency trips only when it loses at least half its
# rows *and* at least MIN_AGENCY_DROP rows, so small agencies and the normal
# dedupe trickle (a handful of duplicate rows) never do. A dedupe that
# legitimately collapses a heavily duplicated agency needs --allow-agency-shrink.
MAX_AGENCY_DROP_RATIO = 0.5
MIN_AGENCY_DROP = 1_000


def _index_counts(index_file: Path) -> dict[str, int]:
    # Full partition counts include rows with no posting date or docket.
    # Older indexes only have the monthly groups.
    metadata = pq.read_schema(index_file).metadata or {}
    if AGENCY_ROWS.encode() in metadata:
        return json.loads(metadata[AGENCY_ROWS.encode()])
    table = pq.read_table(index_file, columns=["agency_code", "row_count"])
    counts: dict[str, int] = {}
    for agency, n in zip(table.column("agency_code").to_pylist(), table.column("row_count").to_pylist()):
        if agency is not None:
            counts[agency] = counts.get(agency, 0) + (n or 0)
    return counts


def missing_agencies(published_index: Path, new_index: Path, allowed: set[str]) -> list[str]:
    """Agencies in the published index but absent from the new one, minus ``allowed``."""
    return sorted(_index_counts(published_index).keys() - _index_counts(new_index).keys() - allowed)


def shrunken_agencies(published_index: Path, new_index: Path, allowed: set[str]) -> list[tuple[str, int, int]]:
    """``(agency, published_rows, new_rows)`` for agencies that lost most of their rows.

    Only agencies present in both indexes; absent ones are :func:`missing_agencies`.
    """
    old, new = _index_counts(published_index), _index_counts(new_index)
    shrunk = []
    for agency, before in old.items():
        after = new.get(agency)
        if after is None or agency in allowed:
            continue
        if before - after >= MIN_AGENCY_DROP and after < before * (1 - MAX_AGENCY_DROP_RATIO):
            shrunk.append((agency, before, after))
    return sorted(shrunk, key=lambda r: r[1] - r[2], reverse=True)


def check_agencies(published: Path, new_index: Path, allow_missing: set[str], allow_shrink: set[str]) -> bool:
    """False when the new export drops or guts an agency the live mirror publishes.

    A real publish requires a prior index. Dry runs can proceed without R2.
    """
    missing = missing_agencies(published, new_index, allow_missing)
    shrunk = shrunken_agencies(published, new_index, allow_shrink)
    ok = True
    if missing:
        logger.error(
            "Export drops {} agency(ies) the live mirror still publishes: {}. The catalog has "
            "likely lost rows (see #197) — refusing to publish. If the removal is deliberate, "
            "re-run with --allow-missing-agency for each code.",
            len(missing),
            " ".join(missing),
        )
        ok = False
    if shrunk:
        logger.error(
            "Export shrinks {} agency(ies) by more than half: {}. Refusing to publish. If the "
            "shrink is deliberate (e.g. a dedupe of a heavily duplicated agency), re-run with "
            "--allow-agency-shrink for each code.",
            len(shrunk),
            ", ".join(f"{a} {b:,} -> {n:,}" for a, b, n in shrunk),
        )
        ok = False
    if ok:
        logger.info("Agency checks passed: no published agency is missing or gutted in the export")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--skip-upload", action="store_true", help="Build the mirror locally but don't publish to R2")
    parser.add_argument(
        "--allow-missing-agency",
        action="append",
        default=[],
        metavar="CODE",
        help="Publish even though this agency is absent from the export (repeatable)",
    )
    parser.add_argument(
        "--allow-agency-shrink",
        action="append",
        default=[],
        metavar="CODE",
        help="Publish even though this agency loses most of its rows in the export (repeatable)",
    )
    args = parser.parse_args()

    if not iceberg.is_configured():
        logger.error("R2 Data Catalog is not configured (R2_CATALOG_*); cannot export the mirror")
        return 1

    output_dir: Path = args.output_dir
    comments_rt = RECORD_TYPES["comments"]

    # 1. Freeze the catalog rows before counting them.
    result = iceberg.export_public_comments(output_dir, comments_rt)

    # Floor check (replaces the bypassed byte-size shrink guard): refuse to publish
    # a catastrophically small export that would wipe the live public files.
    n_rows = pq.ParquetFile(result["comments"]).metadata.num_rows
    if n_rows < MIN_EXPECTED_ROWS:
        logger.error(
            "Exported monolith has only {:,} rows (< {:,} floor); the catalog read looks "
            "broken — refusing to publish and overwrite the live files",
            n_rows,
            MIN_EXPECTED_ROWS,
        )
        return 1
    logger.info("Exported monolith has {:,} rows", n_rows)

    allow_missing = {a.upper() for a in args.allow_missing_agency}
    allow_shrink = {a.upper() for a in args.allow_agency_shrink}
    if r2.mirror_owns_daily():
        check_row_floor(result["daily"])
    prior_etag = ""
    with tempfile.TemporaryDirectory() as tmp:
        published = Path(tmp) / r2.COMMENTS_INDEX
        if args.skip_upload:
            if not r2.download_from_r2(published.name, published):
                logger.warning("No prior index for dry run")
        else:
            prior_etag = r2.comments_baseline(published)
        if published.exists() and not check_agencies(published, result["index"], allow_missing, allow_shrink):
            return 1

    # 2. Derive the per-agency tree the UI reads for scoped queries from that monolith.
    partition_comments(output_dir)
    agency_files = r2.comments_partitions(result["index"])

    if args.skip_upload:
        logger.info("--skip-upload set; mirror left in {}", output_dir)
        return 0

    # 3. Publish agency shards, optional daily chart, and the monolith through
    # immutable_publish (skipping unchanged files while keeping legacy aliases'
    # sha256 metadata and manifests fresh), then commit comments_index.parquet
    # last with IfMatch and every member's verified ETag before archiving the
    # stamped index generation.
    ingested_at = datetime.now(timezone.utc).isoformat()
    immutable_publish.publish_agency_shards(output_dir, agency_files, ingested_at=ingested_at)
    if r2.mirror_owns_daily():
        immutable_publish.publish_table_generation(
            result["daily"], "docket_daily_comment_volume", ingested_at=ingested_at
        )
    immutable_publish.publish_table_generation(
        result["comments"], "comments", ingested_at=ingested_at, touch_manifest_on_noop=True
    )
    stamped_index = r2.commit_comments_index(
        output_dir, agency_files, prior_etag=prior_etag, ingested_at=ingested_at
    )
    immutable_publish.publish_table_generation(
        stamped_index, "comments_index", ingested_at=ingested_at, write_legacy_alias=False
    )
    logger.info("Published comments mirror: {} partition(s) + monolith + stamped index", len(agency_files))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
