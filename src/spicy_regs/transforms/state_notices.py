"""Shared shape and merge for ``state_<xx>_notices``: one row per state register notice.

Every state gets its own file and its own job, so one state's run can never
overwrite another's rows (see :mod:`spicy_regs.transforms.build_va_townhall`).
States whose only source is a printed register publish one row per notice. The
columns in :data:`COMMON_FIELDS` mean the same thing in every such file, so a
query can line two states up; a state adds the columns its register has beyond
those with :func:`notice_schema`.

Register notices carry no docket number that follows a rule from proposal to
adoption, so none is invented here. Comments go to the agency named in the
notice, never to regulations.gov.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.sources import r2

PROPOSED = "proposed"
FINAL = "final"
EMERGENCY = "emergency"
EMERGENCY_AND_PROPOSED = "emergency_and_proposed"
OTHER = "other"

COMMON_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("jurisdiction", pa.string()),  # two-letter code, the same on every row of a file
    ("notice_id", pa.string()),  # the register's own ID, unique in the file
    ("notice_type", pa.string()),  # proposed, final, emergency, ... (constants above)
    ("agency", pa.string()),
    ("title", pa.string()),
    ("comment_end_date", pa.string()),
    ("comment_end_date_flag", pa.string()),  # why the date may be wrong; null when it looks fine
    ("emergency_expires_date", pa.string()),
    ("register_volume", pa.int64()),
    ("register_issue", pa.int64()),
    ("register_date", pa.string()),
    ("url", pa.string()),
    ("fetched_at", pa.string()),
)


@dataclass
class NoticesBuild:
    """The table one build wrote, and whether the read behind it fell short."""

    table: Path
    new_rows: int = 0
    error: str | None = None


def notice_schema(*extra: tuple[str, pa.DataType]) -> pa.Schema:
    """The common columns followed by a state's own."""
    return pa.schema([*COMMON_FIELDS, *extra])


def prior_notices(output_dir: Path, name: str) -> Path | None:
    """The prior copy of ``name``: a local file from an earlier run, else R2, else None."""
    local = output_dir / name
    if local.exists():
        logger.info("Using local {} as the prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    # r2.download returns False only for a missing file and raises on anything
    # else, so an outage can't make a run start the table over.
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("No prior {}; starting it fresh", name)
    return None


def merge_notices(output_dir: Path, name: str, schema: pa.Schema, rows: Iterable[dict], prior: Path | None) -> Path:
    """Write ``rows`` over ``prior`` to ``name``, keeping the newest row for each notice."""
    import duckdb

    from spicy_regs.parquet_layout import write_query

    out_file = output_dir / name
    new_file = output_dir / f"_new_{name}"
    merged = output_dir / f"_merged_{name}"
    pq.write_table(pa.Table.from_pylist(list(rows), schema=schema), new_file, compression="zstd")

    cols = ", ".join(schema.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{new_file}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{prior}')")
    con = duckdb.connect()
    try:
        rel = con.sql(
            f"""
            SELECT {cols} FROM ({" UNION ALL BY NAME ".join(sources)})
            QUALIFY row_number() OVER (PARTITION BY notice_id ORDER BY _src DESC, _ord DESC) = 1
            ORDER BY register_date DESC, notice_id DESC
            """
        )
        write_query(rel, merged)
    finally:
        con.close()
    merged.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file:
        prior.unlink()
    return out_file
