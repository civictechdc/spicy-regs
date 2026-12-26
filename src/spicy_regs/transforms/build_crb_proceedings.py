"""Incremental build of the Copyright Royalty Board proceedings and filings tables.

Crawls ``https://app.crb.gov`` (eCRB) via :class:`CrbProceedingsReader` within a
time budget, merges new and updated rows over the prior Parquet files (from
``output_dir`` or R2), preserves previously extracted filing text and resolved
document formats across refreshes, recomputes ``first_filing_date``,
``latest_filing_date``, ``filing_count``, and ``comment_count`` on
``crb_proceedings`` directly from ``crb_filings``, and persists resumable
pagination cursors to ``<output_dir>/crawl_state/crb_proceedings.json``.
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
from spicy_regs.sources.crb_proceedings import (
    DEFAULT_REQUEST_DELAY_S,
    DEFAULT_USER_AGENT,
    CrbKnownState,
    CrbProceedingsClient,
    CrbProceedingsReader,
    PendingCrbFiling,
    StoredProceeding,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text

PROCEEDINGS_OUTPUT = "crb_proceedings.parquet"
FILINGS_OUTPUT = "crb_filings.parquet"
OUTPUTS = (PROCEEDINGS_OUTPUT, FILINGS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted CRB crawl cursors.
STATE_KEY = "crawl_state/crb_proceedings.json"

#: Default crawl budget per run (leaves headroom under the 35-min CI timeout).
DEFAULT_MAX_MINUTES = 20.0

#: Fail the run if at least this many pages fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 10
MAX_PARSE_FAILURE_RATE = 0.05

PROCEEDING_SCHEMA = pa.schema(
    [
        ("docket_number", pa.string()),
        ("docket_id", pa.string()),
        ("caption", pa.string()),
        ("short_name", pa.string()),
        ("proceeding_type", pa.string()),
        ("status", pa.string()),
        ("phase", pa.string()),
        ("consolidated_into", pa.string()),
        ("consolidated_dockets_json", pa.string()),
        ("case_url", pa.string()),
        ("first_filing_date", pa.string()),
        ("latest_filing_date", pa.string()),
        ("filing_count", pa.int64()),
        ("comment_count", pa.int64()),
        ("fetched_at", pa.string()),
    ]
)

FILING_SCHEMA = pa.schema(
    [
        ("doc_id", pa.string()),
        ("docket_number", pa.string()),
        ("title", pa.string()),
        ("filing_type", pa.string()),
        ("party", pa.string()),
        ("filing_date", pa.string()),
        ("filing_timestamp", pa.string()),
        ("document_url", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)


@dataclass
class CrbProceedingsBuild:
    """Result of one CRB proceedings and filings build."""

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


def _shape_proceeding(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "docket_number": doc["docket_number"],
        "docket_id": doc.get("docket_id"),
        "caption": doc.get("caption"),
        "short_name": doc.get("short_name"),
        "proceeding_type": doc.get("proceeding_type"),
        "status": doc.get("status"),
        "phase": doc.get("phase"),
        "consolidated_into": doc.get("consolidated_into"),
        "consolidated_dockets_json": json.dumps(doc.get("consolidated_dockets") or []),
        "case_url": doc.get("case_url"),
        "first_filing_date": None,
        "latest_filing_date": None,
        "filing_count": 0,
        "comment_count": 0,
        "fetched_at": fetched_at,
    }


def _shape_filing(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "doc_id": doc["doc_id"],
        "docket_number": doc["docket_number"],
        "title": doc.get("title"),
        "filing_type": doc.get("filing_type"),
        "party": doc.get("party"),
        "filing_date": doc.get("filing_date"),
        "filing_timestamp": doc.get("filing_timestamp"),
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
        logger.info("CRB: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("CRB: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or r2.download(STATE_KEY, path):
        state = json.loads(path.read_text(encoding="utf-8"))
        cases = state.get("cases") or {}
        completed = sum(1 for v in cases.values() if isinstance(v, dict) and v.get("complete"))
        logger.info(
            "CRB: resuming with {} tracked cases ({} complete)",
            len(cases),
            completed,
        )
        return path, state
    logger.info("CRB: no crawl state; starting fresh")
    return path, {}


def _known(priors: dict[str, Path | None]) -> CrbKnownState:
    known = CrbKnownState()
    con = duckdb.connect()
    try:
        if p_path := priors.get(PROCEEDINGS_OUTPUT):
            rows = con.execute(
                f"""
                SELECT docket_number, docket_id, status, phase, consolidated_into, case_url
                FROM read_parquet('{_sql_path(p_path)}')
                """
            ).fetchall()
            for dn, did, status, phase, cons_into, curl in rows:
                known.proceedings[str(dn)] = StoredProceeding(
                    docket_id=did,
                    status=status,
                    phase=phase,
                    consolidated_into=cons_into,
                    case_url=curl,
                )

        if f_path := priors.get(FILINGS_OUTPUT):
            f_sql = _sql_path(f_path)
            known.filing_ids = {
                str(did) for (did,) in con.execute(f"SELECT doc_id FROM read_parquet('{f_sql}')").fetchall()
            }
            pending = con.execute(
                f"""
                SELECT doc_id, docket_number, title, filing_type, party,
                       filing_date, filing_timestamp, document_url, document_format
                FROM read_parquet('{f_sql}')
                WHERE text_extraction_status IS NULL AND document_url IS NOT NULL
                """
            ).fetchall()
            known.pending_filings = [
                PendingCrbFiling(
                    doc_id=str(row[0]),
                    docket_number=str(row[1]),
                    title=row[2],
                    filing_type=row[3],
                    party=row[4],
                    filing_date=row[5],
                    filing_timestamp=row[6],
                    document_url=str(row[7]),
                    document_format=row[8],
                )
                for row in pending
            ]
    finally:
        con.close()

    logger.info(
        "CRB: prior tables hold {:,} proceedings, {:,} filings ({:,} pending text extraction)",
        len(known.proceedings),
        len(known.filing_ids),
        len(known.pending_filings),
    )
    return known


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def _merge_filings(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None) -> Path:
    """Merge new filing rows over ``prior``, preserving extracted text & format across refreshes."""
    out_file = output_dir / FILINGS_OUTPUT
    new_file = output_dir / f"_new_{FILINGS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=FILING_SCHEMA), new_file, compression="zstd")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(FILING_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{_sql_path(prior)}')")
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{FILINGS_OUTPUT}"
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
                QUALIFY row_number() OVER (PARTITION BY doc_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            best_text AS (
                SELECT doc_id, text_content, text_extraction_status, document_format
                FROM combined
                WHERE text_extraction_status IS NOT NULL
                  AND text_extraction_status != 'restricted'
                QUALIFY row_number() OVER (PARTITION BY doc_id ORDER BY _src DESC, _ord DESC) = 1
            )
            SELECT
                m.doc_id,
                m.docket_number,
                m.title,
                m.filing_type,
                m.party,
                m.filing_date,
                m.filing_timestamp,
                m.document_url,
                COALESCE(m.document_format, t.document_format) AS document_format,
                COALESCE(m.text_content, t.text_content) AS text_content,
                COALESCE(m.text_extraction_status, t.text_extraction_status) AS text_extraction_status,
                m.fetched_at
            FROM best_meta m
            LEFT JOIN best_text t USING (doc_id)
            ORDER BY
                m.docket_number,
                m.filing_date DESC NULLS LAST,
                TRY_CAST(m.doc_id AS BIGINT) DESC NULLS LAST,
                m.doc_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("CRB: wrote {} ({:,} new/updated rows)", FILINGS_OUTPUT, len(rows))
    return out_file


def _merge_proceedings(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    filings_file: Path,
) -> Path:
    """Merge proceeding rows over ``prior`` and recompute filing dates & counts from ``crb_filings``."""
    out_file = output_dir / PROCEEDINGS_OUTPUT
    new_file = output_dir / f"_new_{PROCEEDINGS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=PROCEEDING_SCHEMA), new_file, compression="zstd")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(PROCEEDING_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{_sql_path(prior)}')")
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{PROCEEDINGS_OUTPUT}"
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_proc AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY docket_number ORDER BY _src DESC, _ord DESC) = 1
            ),
            filing_stats AS (
                SELECT
                    docket_number,
                    MIN(filing_date) AS first_filing_date,
                    MAX(filing_date) AS latest_filing_date,
                    CAST(COUNT(*) AS BIGINT) AS filing_count,
                    CAST(
                        COUNT(*) FILTER (WHERE lower(COALESCE(filing_type, '')) LIKE '%comment%')
                        AS BIGINT
                    ) AS comment_count
                FROM read_parquet('{_sql_path(filings_file)}')
                GROUP BY docket_number
            )
            SELECT
                p.docket_number,
                p.docket_id,
                p.caption,
                p.short_name,
                p.proceeding_type,
                p.status,
                p.phase,
                p.consolidated_into,
                p.consolidated_dockets_json,
                p.case_url,
                fs.first_filing_date,
                fs.latest_filing_date,
                CAST(COALESCE(fs.filing_count, 0) AS BIGINT) AS filing_count,
                CAST(COALESCE(fs.comment_count, 0) AS BIGINT) AS comment_count,
                p.fetched_at
            FROM best_proc p
            LEFT JOIN filing_stats fs USING (docket_number)
            ORDER BY fs.latest_filing_date DESC NULLS LAST, p.docket_number
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("CRB: wrote {} ({:,} new/updated rows)", PROCEEDINGS_OUTPUT, len(rows))
    return out_file


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_crb_proceedings(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    request_delay_s: float = DEFAULT_REQUEST_DELAY_S,
    user_agent: str = DEFAULT_USER_AGENT,
    reader: CrbProceedingsReader | None = None,
    max_case_pages: int | None = None,
    max_document_fetches: int | None = None,
) -> CrbProceedingsBuild:
    """Crawl eCRB proceedings and filings within ``max_minutes`` and merge into Parquet."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir)

    if reader is None:
        client = CrbProceedingsClient(user_agent=user_agent, delay=request_delay_s)
        reader = CrbProceedingsReader(
            client=client,
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            pdf_extractor=_extract_pdf_tuple,
            max_case_pages=max_case_pages,
            max_document_fetches=max_document_fetches,
        )
        reader._owns_client = True

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    proceeding_rows: list[dict[str, Any]] = []
    filing_rows: list[dict[str, Any]] = []
    for doc in reader.iter_records():
        if doc["kind"] == "proceeding":
            proceeding_rows.append(_shape_proceeding(doc, fetched_at))
        elif doc["kind"] == "filing":
            filing_rows.append(_shape_filing(doc, fetched_at))

    filings_out = _merge_filings(output_dir, filing_rows, priors[FILINGS_OUTPUT])
    proceedings_out = _merge_proceedings(output_dir, proceeding_rows, priors[PROCEEDINGS_OUTPUT], filings_out)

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
            f"(e.g. {reader.parse_failures[:5]}); has the eCRB markup changed?"
        )

    new_rows = {
        PROCEEDINGS_OUTPUT: len(proceeding_rows),
        FILINGS_OUTPUT: len(filing_rows),
    }
    logger.info("CRB: new/updated rows {}; state updated_at={}", new_rows, fetched_at)
    return CrbProceedingsBuild(
        tables=[proceedings_out, filings_out],
        state_file=state_file,
        new_rows=new_rows,
        error=error,
    )
