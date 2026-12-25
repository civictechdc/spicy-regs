"""Transform: build the per-docket daily comment-volume rollup.

Produces ``docket_daily_comment_volume.parquet``: one row per
``(docket_id, day)`` with the number of comments posted to that docket that day.
It replaces the browser-side scan the docket Comments tab and the /lab volume
curve run today (``getCommentVolumeByDay`` / the ``volumeByDay`` branch of the
docket comment summary in ``spicy-regs-ui``), which read a whole agency's comment
partition just to draw one docket's series.

The mirror groups three columns from the frozen download once. Monthly counts
use the month as written, retaining separate agency groups. Daily counts use
the UTC posting day (naive timestamps and dates mean UTC), so an offset near
midnight can move a posting to another month. Both count every occurrence,
trim stray double quotes from docket IDs and require non-null agency, docket
and posting date. Invalid timestamps refuse a monthly publication. The daily
chart omits unparseable days and days before 1900, including the year-zero
sentinel that Python dates cannot represent.

**Key.** Exactly one row per ``(docket_id, day)``: ``agency_code`` is carried as
``MIN(agency_code)`` rather than grouped on, so a docket whose comments ever carry
two agency codes (none do today) can't split a day into two rows.

**Layout.** ~375K rows / ~1.4 MB today (60K dockets). Sorted by
``(docket_id, day)`` with small row groups so a reader filtering one docket over
HTTP prunes on the row-group ``docket_id`` min/max stats and fetches only the
footer plus one (rarely two) small row group.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.transforms.comments_source import resolve_comments_source

AGENCY_ROWS = "spicy_regs.comments_agency_rows"
OUTPUT = "docket_daily_comment_volume.parquet"

# Earliest day kept. Excludes the 0000-12-30 "no date" sentinel (see module
# docstring) while keeping every genuine historical posting date.
MIN_DAY = "1900-01-01"

# Small row groups keep a single-docket read to a few tens of KB: the footer
# plus the one row group whose docket_id range covers the requested docket.
ROW_GROUP_SIZE = 16_384

# The published schema, in a fixed order.
SCHEMA = pa.schema(
    [
        ("docket_id", pa.string()),
        ("agency_code", pa.string()),
        ("day", pa.date32()),
        ("comment_count", pa.int64()),
    ]
)


def posting_groups_sql(source: str) -> str:
    """Keep both calendars and every exclusion until after the narrow scan.

    Callers set UTC for timestamps without an explicit offset.
    """
    return f"""
        SELECT agency_code, TRIM(docket_id, '"') AS docket_id,
               date_trunc('month', TRY_CAST(posted_date AS TIMESTAMP)) AS written_month,
               TRY_CAST(posted_date AS TIMESTAMPTZ)::DATE AS utc_day,
               posted_date IS NULL AS missing_date, count(*)::BIGINT AS n
        FROM {source}
        GROUP BY 1, 2, 3, 4, 5
    """


def daily_sql(groups: str) -> str:
    return f"""
        SELECT docket_id, min(agency_code) AS agency_code, utc_day AS day, sum(n)::BIGINT AS comment_count
        FROM {groups}
        WHERE agency_code IS NOT NULL AND docket_id IS NOT NULL
          AND isfinite(utc_day) AND utc_day >= DATE '{MIN_DAY}'
        GROUP BY docket_id, utc_day
    """


def monthly_sql(groups: str) -> str:
    return f"""
        SELECT agency_code, docket_id, year(written_month)::BIGINT AS year,
               month(written_month)::BIGINT AS month, sum(n)::BIGINT AS row_count
        FROM {groups}
        WHERE agency_code IS NOT NULL AND docket_id IS NOT NULL AND NOT missing_date
        GROUP BY 1, 2, 3, 4
    """


def _write_daily(con, groups: str, path: Path) -> None:
    con.execute(
        f"""
        COPY ({daily_sql(groups)} ORDER BY docket_id, day)
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {ROW_GROUP_SIZE})
    """,
        [str(path)],
    )


def group_postings(con, source: str) -> None:
    """Materialize small grouped totals for both outputs, including unindexed rows."""
    con.execute("SET TimeZone='UTC'")
    con.execute(f"CREATE OR REPLACE TEMP TABLE posting_groups AS {posting_groups_sql(source)}")
    dispositions = dict(
        con.execute(f"""
        SELECT CASE
            WHEN agency_code IS NULL THEN 'missing agency'
            WHEN docket_id IS NULL THEN 'missing docket'
            WHEN missing_date THEN 'missing posting date'
            WHEN written_month IS NULL OR NOT isfinite(written_month) THEN 'invalid posting month'
            WHEN utc_day IS NULL OR NOT isfinite(utc_day) THEN 'no usable UTC day'
            WHEN utc_day < DATE '{MIN_DAY}' THEN 'before 1900 UTC'
            WHEN date_trunc('month', utc_day) <> written_month THEN 'UTC month differs'
            ELSE 'same month'
        END AS reason, sum(n)::BIGINT
        FROM posting_groups GROUP BY reason
    """).fetchall()
    )
    logger.info("Comment posting counts by disposition: {}", dispositions)
    if invalid := dispositions.get("invalid posting month"):
        raise ValueError(f"Cannot index {invalid} comments with invalid posting month")


def build_mirror_counts(con, snapshot: Path) -> tuple[Path, Path]:
    """Write both count files from one frozen export. Advance the local index last."""
    index = snapshot.with_name("comments_index.parquet")
    daily = snapshot.with_name(OUTPUT)
    source = str(snapshot).replace("'", "''")
    group_postings(con, f"read_parquet('{source}', hive_partitioning=false)")
    # The index excludes missing dockets/dates. Partition membership must include
    # those rows too, including agencies with no indexable postings at all.
    counts = dict(
        con.execute("""
        SELECT agency_code, sum(n)::BIGINT FROM posting_groups
        WHERE agency_code IS NOT NULL GROUP BY agency_code
    """).fetchall()
    )
    rows = json.dumps(counts, sort_keys=True).replace("'", "''")
    tmp_daily = daily.with_suffix(".tmp.parquet")
    tmp_index = index.with_suffix(".tmp.parquet")
    _write_daily(con, "posting_groups", tmp_daily)
    con.execute(
        f"""
        COPY ({monthly_sql("posting_groups")}) TO ?
        (FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {{'{AGENCY_ROWS}': '{rows}'}})
    """,
        [str(tmp_index)],
    )
    tmp_daily.replace(daily)
    tmp_index.replace(index)
    return index, daily


def build_docket_daily_comment_volume(output_dir: Path) -> Path:
    """Build ``docket_daily_comment_volume.parquet`` from ``comments.parquet``.

    Reads a local ``comments.parquet`` in ``output_dir`` when present, otherwise
    the public R2 copy (projecting only the three columns it needs).
    """
    import duckdb

    comments_source = resolve_comments_source(output_dir, consumer="docket_daily_comment_volume")
    out_file = output_dir / OUTPUT

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)

    with duckdb.connect(config={"memory_limit": "4GB", "threads": 2}) as con:
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET TimeZone='UTC'")
        con.execute("SET temp_directory=?", [str(spill_dir)])
        if comments_source.startswith("https://"):
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
        source = comments_source.replace("'", "''")
        groups = posting_groups_sql(f"read_parquet('{source}', hive_partitioning=false)")
        _write_daily(con, f"({groups})", out_file)

    meta = pq.ParquetFile(out_file).metadata
    logger.info(
        "Docket daily comment volume: {:,} rows in {} row groups, {:.2f} MB",
        meta.num_rows,
        meta.num_row_groups,
        out_file.stat().st_size / (1024 * 1024),
    )
    return out_file
