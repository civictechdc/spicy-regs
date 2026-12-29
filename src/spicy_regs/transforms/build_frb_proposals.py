"""Incremental build of the Federal Reserve proposal and public-comment tables.

Crawls ``federalreserve.gov/apps/proposals`` via :class:`FrbProposalsReader`
within a time budget, merges the result over the prior Parquet files (from
``output_dir`` or R2), and persists crawl progress to
``<output_dir>/crawl_state/frb_proposals.json``.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import write_query
from spicy_regs.sources import r2
from spicy_regs.sources.frb_proposals import (
    FrbKnownState,
    FrbProposalsReader,
    StoredProposal,
    comment_document_url,
    comments_url,
    details_url,
    parse_cover_page,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text

PROPOSALS_OUTPUT = "frb_proposals.parquet"
COMMENTS_OUTPUT = "frb_comments.parquet"
OUTPUTS = (PROPOSALS_OUTPUT, COMMENTS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted crawl progress.
STATE_KEY = "crawl_state/frb_proposals.json"

#: Default crawl budget per run (leaves headroom under the 50-min CI timeout).
DEFAULT_MAX_MINUTES = 30.0

#: Fail the run if at least this many pages fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 5
MAX_PARSE_FAILURE_RATE = 0.05

PROPOSAL_SCHEMA = pa.schema(
    [
        ("proposal_id", pa.string()),
        ("docket_number", pa.string()),
        ("title", pa.string()),
        ("proposal_type", pa.string()),
        ("abstract", pa.string()),
        ("closing_date", pa.string()),
        ("comments_due_text", pa.string()),
        ("fr_document_numbers_json", pa.string()),
        ("links_json", pa.string()),
        ("proposal_url", pa.string()),
        ("comments_url", pa.string()),
        ("listed_comment_count", pa.int64()),
        ("comment_count", pa.int64()),
        ("first_comment_date", pa.string()),
        ("latest_comment_date", pa.string()),
        ("fetched_at", pa.string()),
    ]
)

COMMENT_SCHEMA = pa.schema(
    [
        ("comment_id", pa.string()),
        ("proposal_id", pa.string()),
        ("comment_number", pa.int64()),
        ("commenter", pa.string()),
        ("organization", pa.string()),
        ("organization_type", pa.string()),
        ("comment_date", pa.string()),
        ("posted_date", pa.string()),
        ("document_url", pa.string()),
        ("source_filename", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)


@dataclass
class FrbProposalsBuild:
    """Result of one Federal Reserve build."""

    tables: list[Path]
    state_file: Path
    new_rows: dict[str, int] = field(default_factory=dict)
    error: str | None = None


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _extract_pdf_tuple(data: bytes) -> tuple[str | None, str]:
    res = extract_pdf_text(data)
    return (res.text or None), res.status.value


# --------------------------------------------------------------------------- #
# Shaping
# --------------------------------------------------------------------------- #


def _shape_proposal(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "proposal_id": doc["proposal_id"],
        "docket_number": doc["docket_number"],
        "title": doc["title"],
        "proposal_type": doc["proposal_type"],
        "abstract": doc["abstract"],
        "closing_date": doc["closing_date"],
        "comments_due_text": doc["comments_due_text"],
        "fr_document_numbers_json": json.dumps(doc["fr_document_numbers"]),
        "links_json": json.dumps(doc["links"], ensure_ascii=False),
        "proposal_url": details_url(doc["proposal_id"]),
        "comments_url": comments_url(doc["proposal_id"]),
        "listed_comment_count": doc["listed_comment_count"],
        "fetched_at": fetched_at,
    }


def _shape_comment(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    row = {name: doc.get(name) for name in COMMENT_SCHEMA.names}
    return {**row, "document_url": comment_document_url(doc["comment_id"]), "fetched_at": fetched_at}


# --------------------------------------------------------------------------- #
# Priors & crawl state
# --------------------------------------------------------------------------- #


def _prior(output_dir: Path, name: str) -> Path | None:
    local = output_dir / name
    if local.exists():
        logger.info("FRB: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("FRB: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path, priors: dict[str, Path | None]) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if not (path.exists() or r2.download(STATE_KEY, path)):
        logger.info("FRB: no crawl state; starting fresh")
        return path, {}
    state = json.loads(path.read_text(encoding="utf-8"))
    # Progress is only meaningful alongside the rows it produced. Without them,
    # keeping it would skip that content for good.
    if priors[PROPOSALS_OUTPUT] is None:
        state["checked"] = {}
    if priors[COMMENTS_OUTPUT] is None:
        state["sweeps"] = {}
    return path, state


def _known(priors: dict[str, Path | None]) -> FrbKnownState:
    known = FrbKnownState()
    con = duckdb.connect()
    try:
        if path := priors[PROPOSALS_OUTPUT]:
            for pid, kind, closing, listed in con.execute(
                f"""
                SELECT proposal_id, proposal_type, closing_date, listed_comment_count
                FROM read_parquet('{_sql_path(path)}')
                """
            ).fetchall():
                known.proposals[pid] = StoredProposal(kind, closing, listed)
        if path := priors[COMMENTS_OUTPUT]:
            for pid, number, done in con.execute(
                f"""
                SELECT proposal_id, comment_number, text_extraction_status IS NOT NULL
                FROM read_parquet('{_sql_path(path)}')
                """
            ).fetchall():
                (known.downloaded if done else known.pending).setdefault(pid, set()).add(number)
    finally:
        con.close()
    logger.info(
        "FRB: prior tables hold {:,} proposals and {:,} downloaded comments",
        len(known.proposals),
        sum(len(numbers) for numbers in known.downloaded.values()),
    )
    return known


def _reparse_unnamed(prior: Path | None) -> list[dict[str, Any]]:
    """Name stored comments whose text the current parser can read but an earlier one could not.

    Comments are downloaded once, so without this a parser fix would never reach
    existing rows. Columns left null keep their stored value when merged.
    """
    if prior is None:
        return []
    con = duckdb.connect()
    try:
        unnamed = con.execute(
            f"""
            SELECT comment_id, text_content FROM read_parquet('{_sql_path(prior)}')
            WHERE commenter IS NULL AND text_content IS NOT NULL
            """
        ).fetchall()
    finally:
        con.close()
    rows = []
    for comment_id, text in unnamed:
        if commenter := parse_cover_page(text, comment_id).get("commenter"):
            rows.append({"comment_id": comment_id, "commenter": commenter})
    if rows:
        logger.info("FRB: named {:,} stored comments from their text", len(rows))
    return rows


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def _merge(
    output_dir: Path,
    name: str,
    schema: pa.Schema,
    rows: list[dict[str, Any]],
    prior: Path | None,
    select: str,
) -> Path:
    """Write ``select`` over ``combined``: the new rows plus ``prior``, where a higher ``_rank`` is newer."""
    out_file = output_dir / name
    new_file = output_dir / f"_new_{name}"
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), new_file, compression="zstd")

    cols = ", ".join(schema.names)
    sources = [f"SELECT {cols}, row_number() OVER () AS _rank FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _rank FROM read_parquet('{_sql_path(prior)}')")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    tmp = output_dir / f"_merged_{name}"
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        rel = con.sql(f"WITH combined AS ({' UNION ALL BY NAME '.join(sources)}) {select}")
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("FRB: wrote {} ({:,} new/updated rows)", name, len(rows))
    return out_file


def _merge_comments(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None) -> Path:
    # A listing gives the posted date and a download gives the text, so take the
    # newest non-null value of each column (arg_max skips rows where it is null).
    merged = ", ".join(f"arg_max({col}, _rank) AS {col}" for col in COMMENT_SCHEMA.names if col != "comment_id")
    return _merge(
        output_dir,
        COMMENTS_OUTPUT,
        COMMENT_SCHEMA,
        rows,
        prior,
        f"""
        SELECT comment_id, {merged}
        FROM combined
        GROUP BY comment_id
        ORDER BY proposal_id DESC, comment_number DESC
        """,
    )


def _merge_proposals(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None, comments_file: Path) -> Path:
    """Keep the newest row per proposal and recompute comment totals from ``frb_comments``."""
    derived = {"comment_count", "first_comment_date", "latest_comment_date"}
    cols = ", ".join(
        f"CAST(COALESCE(c.{col}, 0) AS BIGINT) AS {col}"
        if col == "comment_count"
        else f"c.{col}"
        if col in derived
        else f"p.{col}"
        for col in PROPOSAL_SCHEMA.names
    )
    return _merge(
        output_dir,
        PROPOSALS_OUTPUT,
        PROPOSAL_SCHEMA,
        rows,
        prior,
        f""",
        newest AS (
            SELECT * FROM combined
            QUALIFY row_number() OVER (PARTITION BY proposal_id ORDER BY _rank DESC) = 1
        ),
        comments AS (
            SELECT proposal_id,
                   COUNT(*) AS comment_count,
                   MIN(comment_date) AS first_comment_date,
                   MAX(comment_date) AS latest_comment_date
            FROM read_parquet('{_sql_path(comments_file)}')
            GROUP BY proposal_id
        )
        SELECT {cols}
        FROM newest p LEFT JOIN comments c USING (proposal_id)
        ORDER BY p.closing_date DESC NULLS LAST, p.proposal_id DESC
        """,
    )


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_frb_proposals(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    reader: FrbProposalsReader | None = None,
    max_proposal_pages: int | None = None,
    max_comment_fetches: int | None = None,
) -> FrbProposalsBuild:
    """Crawl Federal Reserve proposals and comments within ``max_minutes`` and merge into Parquet."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir, priors)

    if reader is None:
        reader = FrbProposalsReader(
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            pdf_extractor=_extract_pdf_tuple,
            max_proposal_pages=max_proposal_pages,
            max_comment_fetches=max_comment_fetches,
        )

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    proposal_rows: list[dict[str, Any]] = []
    comment_rows: list[dict[str, Any]] = []
    for doc in reader.iter_records():
        if doc["kind"] == "proposal":
            proposal_rows.append(_shape_proposal(doc, fetched_at))
        else:
            comment_rows.append(_shape_comment(doc, fetched_at))

    # First, so anything read from the site in this run takes precedence.
    named = _reparse_unnamed(priors[COMMENTS_OUTPUT])
    comments_out = _merge_comments(output_dir, named + comment_rows, priors[COMMENTS_OUTPUT])
    proposals_out = _merge_proposals(output_dir, proposal_rows, priors[PROPOSALS_OUTPUT], comments_out)

    new_state = {**reader.export_state(), "updated_at": fetched_at}
    state_file.write_text(json.dumps(new_state, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    error: str | None = None
    if reader.error is not None:
        error = f"crawl stopped early: {reader.error}"
    elif len(reader.parse_failures) >= max(MIN_PARSE_FAILURES_TO_FAIL, MAX_PARSE_FAILURE_RATE * reader.pages):
        error = (
            f"{len(reader.parse_failures)} of {reader.pages} pages failed to parse "
            f"(e.g. {reader.parse_failures[:5]}); has the Federal Reserve markup changed?"
        )

    new_rows = {PROPOSALS_OUTPUT: len(proposal_rows), COMMENTS_OUTPUT: len(comment_rows)}
    logger.info("FRB: new/updated rows {}; state updated_at={}", new_rows, fetched_at)
    return FrbProposalsBuild(
        tables=[proposals_out, comments_out], state_file=state_file, new_rows=new_rows, error=error
    )
