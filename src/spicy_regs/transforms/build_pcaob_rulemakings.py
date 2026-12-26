"""Incremental build of the PCAOB rulemaking and public-comment tables.

Crawls ``pcaobus.org`` via :class:`PcaobRulemakingsReader` within a time
budget, merges new and updated rows over the prior Parquet files (from
``output_dir`` or R2), preserves previously extracted comment text and resolved
document formats across active-docket refreshes, recomputes ``comment_count``
on ``pcaob_rulemakings`` directly from ``pcaob_comments``, and persists crawl
state to ``<output_dir>/crawl_state/pcaob_rulemakings.json``.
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
from spicy_regs.sources.pcaob_rulemakings import (
    PcaobKnownState,
    PcaobRulemakingsReader,
    PendingPcaobDocument,
    StoredDocket,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text

RULEMAKINGS_OUTPUT = "pcaob_rulemakings.parquet"
COMMENTS_OUTPUT = "pcaob_comments.parquet"
OUTPUTS = (RULEMAKINGS_OUTPUT, COMMENTS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted PCAOB crawl cursors.
STATE_KEY = "crawl_state/pcaob_rulemakings.json"

#: Default crawl budget per run (leaves headroom under the 35-min CI timeout).
DEFAULT_MAX_MINUTES = 20.0

#: Fail the run if at least this many pages fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 5
MAX_PARSE_FAILURE_RATE = 0.05

RULEMAKING_SCHEMA = pa.schema(
    [
        ("docket_id", pa.string()),
        ("docket_number", pa.string()),
        ("title", pa.string()),
        ("status", pa.string()),
        ("release_numbers_json", pa.string()),
        ("sec_file_numbers_json", pa.string()),
        ("sec_release_numbers_json", pa.string()),
        ("sec_approval_date", pa.string()),
        ("first_release_date", pa.string()),
        ("latest_release_date", pa.string()),
        ("releases_json", pa.string()),
        ("docket_url", pa.string()),
        ("comments_url", pa.string()),
        ("comments_urls_json", pa.string()),
        ("comment_count", pa.int64()),
        ("fetched_at", pa.string()),
    ]
)

COMMENT_SCHEMA = pa.schema(
    [
        ("comment_id", pa.string()),
        ("docket_id", pa.string()),
        ("docket_number", pa.string()),
        ("comment_number", pa.int64()),
        ("comment_round", pa.string()),
        ("author", pa.string()),
        ("organization", pa.string()),
        ("comment_date", pa.string()),
        ("comments_url", pa.string()),
        ("document_url", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)


@dataclass
class PcaobRulemakingsBuild:
    """Result of one PCAOB rulemaking build."""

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


def _shape_rulemaking(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "docket_id": doc["docket_id"],
        "docket_number": doc.get("docket_number"),
        "title": doc.get("title"),
        "status": doc.get("status"),
        "release_numbers_json": json.dumps(doc.get("release_numbers") or []),
        "sec_file_numbers_json": json.dumps(doc.get("sec_file_numbers") or []),
        "sec_release_numbers_json": json.dumps(doc.get("sec_release_numbers") or []),
        "sec_approval_date": doc.get("sec_approval_date"),
        "first_release_date": doc.get("first_release_date"),
        "latest_release_date": doc.get("latest_release_date"),
        "releases_json": json.dumps(doc.get("releases") or []),
        "docket_url": doc["docket_url"],
        "comments_url": doc.get("comments_url"),
        "comments_urls_json": json.dumps(doc.get("comments_urls") or []),
        "comment_count": 0,
        "fetched_at": fetched_at,
    }


def _shape_comment(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "comment_id": doc["comment_id"],
        "docket_id": doc["docket_id"],
        "docket_number": doc.get("docket_number"),
        "comment_number": int(doc["comment_number"]) if doc.get("comment_number") is not None else None,
        "comment_round": doc.get("comment_round"),
        "author": doc.get("author"),
        "organization": doc.get("organization"),
        "comment_date": doc.get("comment_date"),
        "comments_url": doc.get("comments_url"),
        "document_url": doc.get("document_url"),
        "document_format": doc.get("document_format"),
        "text_content": doc.get("text_content"),
        "text_extraction_status": doc.get("text_extraction_status"),
        "fetched_at": fetched_at,
    }


# --------------------------------------------------------------------------- #
# Priors & crawl state
# --------------------------------------------------------------------------- #


def _prior(output_dir: Path, name: str) -> Path | None:
    local = output_dir / name
    if local.exists():
        logger.info("PCAOB: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("PCAOB: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or r2.download(STATE_KEY, path):
        state = json.loads(path.read_text(encoding="utf-8"))
        logger.info(
            "PCAOB: resuming with {} dockets crawled, {} comment pages crawled",
            len(state.get("dockets_crawled") or ()),
            len(state.get("comment_pages_crawled") or ()),
        )
        return path, state
    logger.info("PCAOB: no crawl state; starting fresh")
    return path, {}


def _known(priors: dict[str, Path | None]) -> PcaobKnownState:
    known = PcaobKnownState()
    con = duckdb.connect()
    try:
        if rm_path := priors.get(RULEMAKINGS_OUTPUT):
            rows = con.execute(
                f"""
                SELECT docket_id, docket_number, status, latest_release_date,
                       docket_url, comments_urls_json
                FROM read_parquet('{_sql_path(rm_path)}')
                """
            ).fetchall()
            for did, dnum, status, latest_d, durl, curls_json in rows:
                try:
                    curls = tuple(str(u) for u in json.loads(curls_json or "[]") if u)
                except ValueError:
                    curls = ()
                known.dockets[str(did)] = StoredDocket(
                    docket_number=dnum,
                    status=status,
                    latest_release_date=latest_d,
                    docket_url=str(durl),
                    comments_urls=curls,
                )

        if c_path := priors.get(COMMENTS_OUTPUT):
            c_sql = _sql_path(c_path)
            known.comment_ids = {
                str(cid) for (cid,) in con.execute(f"SELECT comment_id FROM read_parquet('{c_sql}')").fetchall()
            }
            pending = con.execute(
                f"""
                SELECT comment_id, docket_id, docket_number, comment_number,
                       comment_round, author, organization, comment_date,
                       comments_url, document_url, document_format
                FROM read_parquet('{c_sql}')
                WHERE text_extraction_status IS NULL AND document_url IS NOT NULL
                """
            ).fetchall()
            known.pending_documents = [
                PendingPcaobDocument(
                    comment_id=str(row[0]),
                    docket_id=str(row[1]),
                    docket_number=row[2],
                    comment_number=int(row[3]) if row[3] is not None else None,
                    comment_round=row[4],
                    author=row[5],
                    organization=row[6],
                    comment_date=row[7],
                    comments_url=row[8],
                    document_url=str(row[9]),
                    document_format=row[10],
                )
                for row in pending
            ]
    finally:
        con.close()

    logger.info(
        "PCAOB: prior tables hold {:,} dockets, {:,} comments ({:,} pending text extraction)",
        len(known.dockets),
        len(known.comment_ids),
        len(known.pending_documents),
    )
    return known


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def _merge_comments(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None) -> Path:
    """Merge new comment rows over ``prior``, preserving extracted text & resolved format on refreshes."""
    out_file = output_dir / COMMENTS_OUTPUT
    new_file = output_dir / f"_new_{COMMENTS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=COMMENT_SCHEMA), new_file, compression="zstd")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(COMMENT_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{_sql_path(prior)}')")
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{COMMENTS_OUTPUT}"
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_meta AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY comment_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            best_text AS (
                SELECT comment_id, text_content, text_extraction_status, document_format
                FROM combined
                WHERE text_extraction_status IS NOT NULL
                QUALIFY row_number() OVER (PARTITION BY comment_id ORDER BY _src DESC, _ord DESC) = 1
            )
            SELECT
                m.comment_id,
                m.docket_id,
                m.docket_number,
                m.comment_number,
                m.comment_round,
                m.author,
                m.organization,
                m.comment_date,
                m.comments_url,
                m.document_url,
                COALESCE(m.document_format, t.document_format) AS document_format,
                COALESCE(m.text_content, t.text_content) AS text_content,
                COALESCE(m.text_extraction_status, t.text_extraction_status) AS text_extraction_status,
                m.fetched_at
            FROM best_meta m
            LEFT JOIN best_text t USING (comment_id)
            ORDER BY
                m.docket_id DESC,
                m.comment_date DESC NULLS LAST,
                m.comment_round NULLS LAST,
                m.comment_number NULLS LAST,
                m.comment_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("PCAOB: wrote {} ({:,} new/updated rows)", COMMENTS_OUTPUT, len(rows))
    return out_file


def _merge_rulemakings(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    comments_file: Path,
) -> Path:
    """Merge docket rows over ``prior`` and recompute ``comment_count`` directly from ``pcaob_comments``."""
    out_file = output_dir / RULEMAKINGS_OUTPUT
    new_file = output_dir / f"_new_{RULEMAKINGS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=RULEMAKING_SCHEMA), new_file, compression="zstd")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(RULEMAKING_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{_sql_path(prior)}')")
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{RULEMAKINGS_OUTPUT}"
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_docket AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY docket_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            comment_counts AS (
                SELECT
                    docket_id,
                    CAST(COUNT(*) AS BIGINT) AS comment_count
                FROM read_parquet('{_sql_path(comments_file)}')
                GROUP BY docket_id
            )
            SELECT
                d.docket_id,
                d.docket_number,
                d.title,
                d.status,
                d.release_numbers_json,
                d.sec_file_numbers_json,
                d.sec_release_numbers_json,
                d.sec_approval_date,
                d.first_release_date,
                d.latest_release_date,
                d.releases_json,
                d.docket_url,
                d.comments_url,
                d.comments_urls_json,
                CAST(COALESCE(c.comment_count, 0) AS BIGINT) AS comment_count,
                d.fetched_at
            FROM best_docket d
            LEFT JOIN comment_counts c USING (docket_id)
            ORDER BY d.latest_release_date DESC NULLS LAST, d.docket_id DESC
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("PCAOB: wrote {} ({:,} new/updated rows)", RULEMAKINGS_OUTPUT, len(rows))
    return out_file


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_pcaob_rulemakings(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    reader: PcaobRulemakingsReader | None = None,
    max_dockets: int | None = None,
    max_comment_pages: int | None = None,
    max_document_fetches: int | None = None,
) -> PcaobRulemakingsBuild:
    """Crawl PCAOB rulemaking dockets and comments within ``max_minutes`` and merge into Parquet."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir)

    if reader is None:
        reader = PcaobRulemakingsReader(
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            pdf_extractor=_extract_pdf_tuple,
            max_dockets=max_dockets,
            max_comment_pages=max_comment_pages,
            max_document_fetches=max_document_fetches,
        )

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rulemaking_rows: list[dict[str, Any]] = []
    comment_rows: list[dict[str, Any]] = []
    for doc in reader.iter_records():
        if doc["kind"] == "rulemaking":
            rulemaking_rows.append(_shape_rulemaking(doc, fetched_at))
        elif doc["kind"] == "comment":
            comment_rows.append(_shape_comment(doc, fetched_at))

    comments_out = _merge_comments(output_dir, comment_rows, priors[COMMENTS_OUTPUT])
    rulemakings_out = _merge_rulemakings(
        output_dir,
        rulemaking_rows,
        priors[RULEMAKINGS_OUTPUT],
        comments_out,
    )

    new_state = {
        **reader.export_state(),
        "updated_at": fetched_at,
    }
    state_file.write_text(json.dumps(new_state, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    error: str | None = None
    if reader.error is not None:
        error = f"crawl stopped early: {reader.error}"
    elif len(reader.parse_failures) >= max(MIN_PARSE_FAILURES_TO_FAIL, MAX_PARSE_FAILURE_RATE * reader.pages):
        error = (
            f"{len(reader.parse_failures)} of {reader.pages} pages failed to parse "
            f"(e.g. {reader.parse_failures[:5]}); has the PCAOB markup changed?"
        )

    new_rows = {
        RULEMAKINGS_OUTPUT: len(rulemaking_rows),
        COMMENTS_OUTPUT: len(comment_rows),
    }
    logger.info("PCAOB: new/updated rows {}; state updated_at={}", new_rows, fetched_at)
    return PcaobRulemakingsBuild(
        tables=[rulemakings_out, comments_out],
        state_file=state_file,
        new_rows=new_rows,
        error=error,
    )
