"""Compare processed Mirrulations keys to the catalog. Only --apply reads source JSON or inserts rows."""

from __future__ import annotations

import argparse
import csv
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.schemas.regulations import COMMENT
from spicy_regs.sources import iceberg, mirrulations, r2


def audit(con, manifest: Path, agency: str, docket: str | None, report: Path) -> int:
    """Only canonical, processed comment paths are evidence. A manifest may repeat a key."""
    for value in (agency, docket):
        if value is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", value):
            raise ValueError("Expected an agency code and optional docket ID")
    prefix = f"{mirrulations.PREFIX}/{agency}/"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE missing_comments AS
        WITH paths AS (
            SELECT DISTINCT key, split_part(key, '/', 3) AS docket,
                   regexp_extract(key, '/comments/([A-Za-z0-9._-]+)[.]json$', 1) AS comment_id
            FROM read_parquet(?) WHERE starts_with(key, ?) AND contains(key, '/comments/')
        ), candidates AS (
            SELECT *, count(*) OVER (PARTITION BY comment_id) AS paths_per_id
            FROM paths
            WHERE comment_id <> '' AND docket <> ''
              AND key = ? || docket || '/text-' || docket || '/comments/' || comment_id || '.json'
        )
        SELECT c.* FROM candidates c
        WHERE (? IS NULL OR docket = ?)
          AND NOT EXISTS (SELECT 1 FROM {iceberg._qualified(COMMENT)} t WHERE t.comment_id = c.comment_id)
        """,
        [str(manifest), prefix, prefix, docket, docket],
    )
    con.sql("SELECT * FROM missing_comments ORDER BY key").write_csv(str(report), header=True)
    return con.execute("SELECT count(*) FROM missing_comments").fetchone()[0]


def _read(s3, agency, item):
    key, docket, comment_id, paths = item
    if paths != 1:
        return None, "ambiguous_path"
    try:
        row = mirrulations.download_and_parse(s3, mirrulations.BUCKET, key, COMMENT.extract)
    except mirrulations.TransientDownloadError:
        return None, "download"
    except mirrulations.PayloadParseError:
        return None, "parse"
    if row["comment_id"] != comment_id or row["agency_code"] != agency:
        return None, "identity"
    if row["docket_id"] is not None and row["docket_id"] != docket:
        return None, "docket"
    try:
        for value in row.values():
            if value is not None:
                if not isinstance(value, str):
                    return None, "schema"
                value.encode("utf-8")
    except UnicodeError:
        return None, "encoding"
    return row, None


def _check_swap(con):
    # A pre-marker interrupted swap can leave the sibling as the only
    # complete copy (#197). One new row could mask a missing agency.
    tables = {r[0] for r in con.execute(f"SHOW TABLES FROM {iceberg._schema_ref()}").fetchall()}
    if tables & {"comments_dedup_swap", "comments_dedup"}:
        raise RuntimeError("Finish the interrupted comments dedupe swap first")
    if "comments" not in tables:
        raise RuntimeError("Cannot confirm the live comments table")


def reconcile(con, manifest: Path, agency: str, docket: str | None, reports: Path, *, apply: bool = False) -> int:
    """Keep the plan and per-key failures outside scratch space, even after a partial repair."""
    reports.mkdir(parents=True, exist_ok=False)
    _check_swap(con)
    missing = audit(con, manifest, agency, docket, reports / "missing.csv")
    logger.info("{} processed keys absent from comments, see {}", missing, reports)
    if not apply or not missing:
        return 0
    if missing > 50_000:
        raise ValueError("Over 50,000 candidates. Narrow the scope with --docket before applying.")

    # Stage bounded batches, then do one insert with a fresh, global ID check.
    # Re-reading the whole catalog for each batch is prohibitively expensive.
    schema = pa.schema([(name, pa.string()) for name in COMMENT.schema])
    failed = 0
    with TemporaryDirectory() as scratch:
        stage = Path(scratch) / "repair.parquet"
        s3 = mirrulations.s3_resource()
        with (
            (reports / "rejected.csv").open("w", newline="") as errors,
            pq.ParquetWriter(stage, schema, compression="zstd") as writer,
            ThreadPoolExecutor(max_workers=mirrulations.DEFAULT_DOWNLOAD_WORKERS) as pool,
        ):
            log = csv.writer(errors)
            log.writerow(["key", "reason"])
            candidates = con.execute("SELECT * FROM missing_comments ORDER BY key").fetchall()
            for start in range(0, len(candidates), 256):
                batch = candidates[start : start + 256]
                records = []
                results = pool.map(lambda item: _read(s3, agency, item), batch)
                for item, (row, reason) in zip(batch, results, strict=True):
                    if reason:
                        log.writerow([item[0], reason])
                        failed += 1
                    else:
                        records.append(row)
                errors.flush()
                if records:
                    writer.write_table(pa.Table.from_pylist(records, schema=schema))
        if failed < missing:
            _check_swap(con)
            inserted, _ = iceberg.backfill_missing_from_parquet(con, str(stage), COMMENT)
            logger.info("Inserted {} comments", inserted)
            invalid = con.execute(
                f"""
                SELECT s.comment_id FROM read_parquet(?) s
                LEFT JOIN {iceberg._qualified(COMMENT)} t USING (comment_id)
                GROUP BY s.comment_id HAVING count(t.comment_id) <> 1 LIMIT 1
                """,
                [str(stage)],
            ).fetchone()
            if invalid:
                raise RuntimeError(f"Expected exactly one catalog row for {invalid[0]}. Re-audit before retrying.")
    if failed:
        logger.error("{} unresolved keys. See rejected.csv and re-audit.", failed)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agency", required=True)
    parser.add_argument("--docket")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--reports", type=Path, default=Path("reconciliation"))
    args = parser.parse_args()
    with TemporaryDirectory() as scratch, iceberg._connect() as con:
        con.execute("SET threads=2")
        con.execute("SET memory_limit='4GB'")
        con.execute("SET temp_directory=?", [scratch])
        manifest = Path(scratch) / "manifest.parquet"
        if not r2.download("manifest.parquet", manifest):
            raise RuntimeError("Cannot reconcile without the published manifest")
        return reconcile(con, manifest, args.agency, args.docket, args.reports, apply=args.apply)


if __name__ == "__main__":
    raise SystemExit(main())
