"""Incremental build of the FDIC rulemaking and public-comment tables.

Crawls ``www.fdic.gov`` via :class:`FdicRulemakingsReader` within a time
budget, merges new and updated rows over the prior Parquet files (from
``output_dir`` or R2), normalizes redirected legacy comment URLs across both
new and prior rulemaking rows, recomputes comment/memo/form-letter counts on
``fdic_rulemakings`` directly from ``fdic_comments``, and persists crawl state
to ``<output_dir>/crawl_state/fdic_rulemakings.json``.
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
from spicy_regs.sources.fdic_rulemakings import (
    MIN_ARCHIVE_YEAR,
    FdicKnownState,
    FdicRulemakingsReader,
    PendingFdicDocument,
    StoredPublication,
    make_comment_page_id,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text, scrub_surrogates

RULEMAKINGS_OUTPUT = "fdic_rulemakings.parquet"
COMMENTS_OUTPUT = "fdic_comments.parquet"
OUTPUTS = (RULEMAKINGS_OUTPUT, COMMENTS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted FDIC crawl cursors.
STATE_KEY = "crawl_state/fdic_rulemakings.json"

#: Default crawl budget per run (leaves headroom under the 35-min CI timeout).
DEFAULT_MAX_MINUTES = 20.0

#: Fail the run if at least this many pages fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 10
MAX_PARSE_FAILURE_RATE = 0.05

RULEMAKING_SCHEMA = pa.schema(
    [
        ("publication_id", pa.string()),
        ("fdic_node_id", pa.string()),
        ("source_year", pa.int64()),
        ("publication_date", pa.string()),
        ("title", pa.string()),
        ("summary", pa.string()),
        ("document_type", pa.string()),
        ("cfr_parts_json", pa.string()),
        ("rin", pa.string()),
        ("rins_json", pa.string()),
        ("omb_numbers_json", pa.string()),
        ("fr_citation", pa.string()),
        ("fr_document_number", pa.string()),
        ("fr_pdf_url", pa.string()),
        ("comment_end_date", pa.string()),
        ("extended_comment_end_date", pa.string()),
        ("effective_date", pa.string()),
        ("comment_page_id", pa.string()),
        ("comments_url", pa.string()),
        ("comments_last_updated", pa.string()),
        ("comment_count", pa.int64()),
        ("meeting_memo_count", pa.int64()),
        ("form_letter_type_count", pa.int64()),
        ("form_letter_total", pa.int64()),
        ("fetched_at", pa.string()),
    ]
)

COMMENT_SCHEMA = pa.schema(
    [
        ("comment_id", pa.string()),
        ("comment_page_id", pa.string()),
        ("publication_id", pa.string()),
        ("rin", pa.string()),
        ("comments_url", pa.string()),
        ("comment_number", pa.int64()),
        ("comment_type", pa.string()),
        ("commenter_name", pa.string()),
        ("submission_count", pa.int64()),
        ("document_url", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)

_REDIRECT_SCHEMA = pa.schema(
    [
        ("old_url", pa.string()),
        ("new_url", pa.string()),
        ("new_page_id", pa.string()),
    ]
)

_PAGE_META_SCHEMA = pa.schema(
    [
        ("comments_url", pa.string()),
        ("meta_last_updated", pa.string()),
        ("meta_summary", pa.string()),
    ]
)

_RECRAWLED_PAGE_SCHEMA = pa.schema([("comment_page_id", pa.string())])


@dataclass
class FdicRulemakingsBuild:
    """Result of one FDIC rulemaking build."""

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
        "publication_id": doc["publication_id"],
        "fdic_node_id": doc.get("fdic_node_id"),
        "source_year": int(doc["source_year"]) if doc.get("source_year") is not None else None,
        "publication_date": doc.get("publication_date"),
        "title": doc.get("title"),
        "summary": doc.get("summary"),
        "document_type": doc.get("document_type"),
        "cfr_parts_json": json.dumps(doc.get("cfr_parts") or []),
        "rin": doc.get("rin"),
        "rins_json": json.dumps(doc.get("rins") or []),
        "omb_numbers_json": json.dumps(doc.get("omb_numbers") or []),
        "fr_citation": doc.get("fr_citation"),
        "fr_document_number": doc.get("fr_document_number"),
        "fr_pdf_url": doc.get("fr_pdf_url"),
        "comment_end_date": doc.get("comment_end_date"),
        "extended_comment_end_date": doc.get("extended_comment_end_date"),
        "effective_date": doc.get("effective_date"),
        "comment_page_id": doc.get("comment_page_id"),
        "comments_url": doc.get("comments_url"),
        "comments_last_updated": doc.get("comments_last_updated"),
        "comment_count": 0,
        "meeting_memo_count": 0,
        "form_letter_type_count": 0,
        "form_letter_total": 0,
        "fetched_at": fetched_at,
    }


def _shape_comment(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "comment_id": doc["comment_id"],
        "comment_page_id": doc["comment_page_id"],
        "publication_id": doc["publication_id"],
        "rin": doc.get("rin"),
        "comments_url": doc.get("comments_url"),
        "comment_number": int(doc["comment_number"]) if doc.get("comment_number") is not None else None,
        "comment_type": doc["comment_type"],
        "commenter_name": doc.get("commenter_name"),
        "submission_count": int(doc.get("submission_count") or 1),
        "document_url": doc.get("document_url"),
        "document_format": doc.get("document_format"),
        # Scrub here too: a lone surrogate from any extractor fails the whole write.
        "text_content": scrub_surrogates(text) if (text := doc.get("text_content")) else text,
        "text_extraction_status": doc.get("text_extraction_status"),
        "fetched_at": fetched_at,
    }


# --------------------------------------------------------------------------- #
# Priors & crawl state
# --------------------------------------------------------------------------- #


def _prior(output_dir: Path, name: str) -> Path | None:
    local = output_dir / name
    if local.exists():
        logger.info("FDIC: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("FDIC: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or r2.download(STATE_KEY, path):
        state = json.loads(path.read_text(encoding="utf-8"))
        logger.info(
            "FDIC: resuming with {} archive years indexed, {} comment pages crawled",
            len(state.get("years_indexed") or ()),
            len(state.get("comment_pages_crawled") or ()),
        )
        return path, state
    logger.info("FDIC: no crawl state; starting fresh")
    return path, {}


def _known(priors: dict[str, Path | None]) -> FdicKnownState:
    known = FdicKnownState()
    con = duckdb.connect()
    try:
        pub_year_by_page: dict[str, int] = {}
        if rm_path := priors.get(RULEMAKINGS_OUTPUT):
            rows = con.execute(
                f"""
                SELECT publication_id, source_year, publication_date, rin,
                       comment_end_date, extended_comment_end_date,
                       comment_page_id, comments_url
                FROM read_parquet('{_sql_path(rm_path)}')
                """
            ).fetchall()
            for pid, yr, pdate, rin, end_d, ext_d, cpid, curl in rows:
                known.publications[str(pid)] = StoredPublication(
                    source_year=int(yr) if yr is not None else None,
                    publication_date=pdate,
                    rin=rin,
                    comment_end_date=end_d,
                    extended_comment_end_date=ext_d,
                    comment_page_id=cpid,
                    comments_url=curl,
                )
                if cpid and yr is not None:
                    pub_year_by_page[str(cpid)] = max(pub_year_by_page.get(str(cpid), 0), int(yr))

        if c_path := priors.get(COMMENTS_OUTPUT):
            c_sql = _sql_path(c_path)
            known.comment_ids = {
                str(cid) for (cid,) in con.execute(f"SELECT comment_id FROM read_parquet('{c_sql}')").fetchall()
            }
            pending = con.execute(
                f"""
                SELECT comment_id, comment_page_id, publication_id, rin, comments_url,
                       comment_number, comment_type, commenter_name, submission_count,
                       document_url,
                       CASE
                           WHEN lower(document_url) LIKE '%.pdf'
                                AND lower(COALESCE(document_format, '')) IN ('html', 'htm')
                           THEN 'pdf'
                           ELSE document_format
                       END AS document_format
                FROM read_parquet('{c_sql}')
                WHERE document_url IS NOT NULL
                  AND (
                      text_extraction_status IS NULL
                      OR (
                          lower(document_url) LIKE '%.pdf'
                          AND lower(COALESCE(document_format, '')) IN ('html', 'htm')
                          AND text_extraction_status = 'ok'
                      )
                  )
                """
            ).fetchall()
            known.pending_documents = [
                PendingFdicDocument(
                    comment_id=str(row[0]),
                    comment_page_id=str(row[1]),
                    publication_id=str(row[2]),
                    rin=row[3],
                    comments_url=row[4],
                    comment_number=int(row[5]) if row[5] is not None else None,
                    comment_type=str(row[6]),
                    commenter_name=row[7],
                    submission_count=int(row[8] or 1),
                    document_url=str(row[9]),
                    document_format=row[10],
                    source_year=pub_year_by_page.get(str(row[1])),
                )
                for row in pending
            ]
    finally:
        con.close()

    logger.info(
        "FDIC: prior tables hold {:,} publications, {:,} comments ({:,} pending text extraction)",
        len(known.publications),
        len(known.comment_ids),
        len(known.pending_documents),
    )
    return known


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def _merge_comments(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    *,
    recrawled_page_ids: set[str] | None = None,
) -> Path:
    """Merge new comment rows over ``prior``, preserving extracted text & resolved format on refreshes."""
    out_file = output_dir / COMMENTS_OUTPUT
    new_file = output_dir / f"_new_{COMMENTS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=COMMENT_SCHEMA), new_file, compression="zstd")

    recrawled_tbl = pa.Table.from_pylist(
        [{"comment_page_id": cpid} for cpid in sorted(recrawled_page_ids or ())],
        schema=_RECRAWLED_PAGE_SCHEMA,
    )

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(COMMENT_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        # Repair any prior rows where an explicit .pdf URL was previously mis-tagged as HTML
        # (drop bogus HTML error-page text if status='ok'; restore document_format='pdf').
        sources.append(
            f"""
            SELECT
                comment_id,
                comment_page_id,
                publication_id,
                rin,
                comments_url,
                comment_number,
                comment_type,
                commenter_name,
                submission_count,
                document_url,
                CASE
                    WHEN lower(COALESCE(document_url, '')) LIKE '%.pdf'
                         AND lower(COALESCE(document_format, '')) IN ('html', 'htm')
                    THEN 'pdf'
                    ELSE document_format
                END AS document_format,
                CASE
                    WHEN lower(COALESCE(document_url, '')) LIKE '%.pdf'
                         AND lower(COALESCE(document_format, '')) IN ('html', 'htm')
                         AND text_extraction_status = 'ok'
                    THEN NULL
                    ELSE text_content
                END AS text_content,
                CASE
                    WHEN lower(COALESCE(document_url, '')) LIKE '%.pdf'
                         AND lower(COALESCE(document_format, '')) IN ('html', 'htm')
                         AND text_extraction_status = 'ok'
                    THEN NULL
                    ELSE text_extraction_status
                END AS text_extraction_status,
                fetched_at,
                0 AS _src,
                0 AS _ord
            FROM read_parquet('{_sql_path(prior)}')
            """
        )
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{COMMENTS_OUTPUT}"
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        con.register("_recrawled_pages", recrawled_tbl)
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_meta AS (
                SELECT * FROM combined
                WHERE _src = 1
                   OR comment_page_id NOT IN (SELECT comment_page_id FROM _recrawled_pages)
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
                m.comment_page_id,
                m.publication_id,
                m.rin,
                m.comments_url,
                m.comment_number,
                m.comment_type,
                m.commenter_name,
                m.submission_count,
                m.document_url,
                COALESCE(m.document_format, t.document_format) AS document_format,
                COALESCE(m.text_content, t.text_content) AS text_content,
                COALESCE(m.text_extraction_status, t.text_extraction_status) AS text_extraction_status,
                m.fetched_at
            FROM best_meta m
            LEFT JOIN best_text t USING (comment_id)
            ORDER BY m.comment_page_id, m.comment_type, m.comment_number NULLS LAST, m.comment_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("FDIC: wrote {} ({:,} new/updated rows)", COMMENTS_OUTPUT, len(rows))
    return out_file


def _merge_rulemakings(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    comments_file: Path,
    *,
    url_redirects: dict[str, str],
    page_metadata: dict[str, tuple[str, str | None, str | None]],
) -> Path:
    """Merge publication rows, normalize redirected comment URLs, and recompute comment counts."""
    out_file = output_dir / RULEMAKINGS_OUTPUT
    new_file = output_dir / f"_new_{RULEMAKINGS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=RULEMAKING_SCHEMA), new_file, compression="zstd")

    redirect_tbl = pa.Table.from_pylist(
        [
            {"old_url": old_u, "new_url": new_u, "new_page_id": make_comment_page_id(new_u)}
            for old_u, new_u in url_redirects.items()
        ],
        schema=_REDIRECT_SCHEMA,
    )
    meta_tbl = pa.Table.from_pylist(
        [
            {"comments_url": curl, "meta_last_updated": last_up, "meta_summary": summ}
            for curl, (_cpid, last_up, summ) in page_metadata.items()
        ],
        schema=_PAGE_META_SCHEMA,
    )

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
        con.register("_redirects", redirect_tbl)
        con.register("_page_meta", meta_tbl)
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_rule AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY publication_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            normalized AS (
                SELECT
                    r.*,
                    COALESCE(red.new_url, r.comments_url) AS canon_comments_url,
                    COALESCE(red.new_page_id, r.comment_page_id) AS canon_comment_page_id
                FROM best_rule r
                LEFT JOIN _redirects red ON r.comments_url = red.old_url
            ),
            comment_counts AS (
                SELECT
                    comment_page_id,
                    CAST(COUNT(*) FILTER (WHERE comment_type = 'Public Comment') AS BIGINT)
                        AS comment_count,
                    CAST(COUNT(*) FILTER (WHERE comment_type = 'Meeting Memorandum') AS BIGINT)
                        AS meeting_memo_count,
                    CAST(COUNT(*) FILTER (WHERE comment_type = 'Form Letter') AS BIGINT)
                        AS form_letter_type_count,
                    CAST(COALESCE(SUM(submission_count) FILTER (WHERE comment_type = 'Form Letter'), 0) AS BIGINT)
                        AS form_letter_total
                FROM read_parquet('{_sql_path(comments_file)}')
                GROUP BY comment_page_id
            )
            SELECT
                n.publication_id,
                n.fdic_node_id,
                n.source_year,
                n.publication_date,
                n.title,
                COALESCE(pm.meta_summary, n.summary) AS summary,
                n.document_type,
                n.cfr_parts_json,
                n.rin,
                n.rins_json,
                n.omb_numbers_json,
                n.fr_citation,
                n.fr_document_number,
                n.fr_pdf_url,
                n.comment_end_date,
                n.extended_comment_end_date,
                n.effective_date,
                n.canon_comment_page_id AS comment_page_id,
                n.canon_comments_url AS comments_url,
                COALESCE(pm.meta_last_updated, n.comments_last_updated) AS comments_last_updated,
                CAST(COALESCE(c.comment_count, 0) AS BIGINT) AS comment_count,
                CAST(COALESCE(c.meeting_memo_count, 0) AS BIGINT) AS meeting_memo_count,
                CAST(COALESCE(c.form_letter_type_count, 0) AS BIGINT) AS form_letter_type_count,
                CAST(COALESCE(c.form_letter_total, 0) AS BIGINT) AS form_letter_total,
                n.fetched_at
            FROM normalized n
            LEFT JOIN _page_meta pm ON n.canon_comments_url = pm.comments_url
            LEFT JOIN comment_counts c ON n.canon_comment_page_id = c.comment_page_id
            ORDER BY n.publication_date DESC NULLS LAST, n.publication_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("FDIC: wrote {} ({:,} new/updated rows)", RULEMAKINGS_OUTPUT, len(rows))
    return out_file


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_fdic_rulemakings(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    min_year: int = MIN_ARCHIVE_YEAR,
    reader: FdicRulemakingsReader | None = None,
    max_archive_years: int | None = None,
    max_comment_pages: int | None = None,
    max_document_fetches: int | None = None,
) -> FdicRulemakingsBuild:
    """Crawl FDIC publications and comments within ``max_minutes`` and merge into Parquet."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir)

    if reader is None:
        reader = FdicRulemakingsReader(
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            min_year=min_year,
            pdf_extractor=_extract_pdf_tuple,
            max_archive_years=max_archive_years,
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

    comments_out = _merge_comments(
        output_dir,
        comment_rows,
        priors[COMMENTS_OUTPUT],
        recrawled_page_ids=reader.recrawled_page_ids,
    )
    rulemakings_out = _merge_rulemakings(
        output_dir,
        rulemaking_rows,
        priors[RULEMAKINGS_OUTPUT],
        comments_out,
        url_redirects=reader.url_redirects,
        page_metadata=reader.page_metadata,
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
            f"(e.g. {reader.parse_failures[:5]}); has the FDIC markup changed?"
        )

    new_rows = {
        RULEMAKINGS_OUTPUT: len(rulemaking_rows),
        COMMENTS_OUTPUT: len(comment_rows),
    }
    logger.info("FDIC: new/updated rows {}; state updated_at={}", new_rows, fetched_at)
    return FdicRulemakingsBuild(
        tables=[rulemakings_out, comments_out],
        state_file=state_file,
        new_rows=new_rows,
        error=error,
    )
