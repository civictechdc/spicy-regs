"""Incremental build of the SEC rulemaking and public-comment tables.

Crawls ``www.sec.gov`` via :class:`SecRulemakingsReader` within a time budget,
merges new and updated rows over the prior Parquet files (from ``output_dir``
or R2), updates comment counts on ``sec_rulemakings`` directly from the merged
``sec_comments`` table, and writes the crawl state to
``<output_dir>/crawl_state/sec_rulemakings.json``.

The caller (:mod:`spicy_regs.pipelines.rollups.sec_rulemakings`) publishes the
Parquet tables before uploading the crawl state so a failed publish never
advances the persisted cursors past unpublished data.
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
from spicy_regs.sources.sec_rulemakings import (
    PendingDocument,
    SecKnownState,
    SecRulemakingsReader,
    StoredRulemaking,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text

RULEMAKINGS_OUTPUT = "sec_rulemakings.parquet"
COMMENTS_OUTPUT = "sec_comments.parquet"
OUTPUTS = (RULEMAKINGS_OUTPUT, COMMENTS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted SEC crawl cursors.
STATE_KEY = "crawl_state/sec_rulemakings.json"

#: Default crawl budget per run (leaves headroom under the 30-min CI timeout).
DEFAULT_MAX_MINUTES = 20.0

#: Fail the run if at least this many pages fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 10
MAX_PARSE_FAILURE_RATE = 0.05

RULEMAKING_SCHEMA = pa.schema(
    [
        ("rulemaking_id", pa.string()),
        ("file_number", pa.string()),
        ("title", pa.string()),
        ("overview", pa.string()),
        ("status", pa.string()),
        ("division_office", pa.string()),
        ("issue_date", pa.string()),
        ("fr_publish_date", pa.string()),
        ("effective_date", pa.string()),
        ("last_updated", pa.string()),
        ("rin", pa.string()),
        ("rins_json", pa.string()),
        ("release_numbers_json", pa.string()),
        ("fr_document_numbers_json", pa.string()),
        ("actions_json", pa.string()),
        ("rule_url", pa.string()),
        ("comments_url", pa.string()),
        ("comment_count", pa.int64()),
        ("form_letter_type_count", pa.int64()),
        ("form_letter_total", pa.int64()),
        ("fetched_at", pa.string()),
    ]
)

COMMENT_SCHEMA = pa.schema(
    [
        ("comment_id", pa.string()),
        ("rulemaking_id", pa.string()),
        ("file_number", pa.string()),
        ("date_received", pa.string()),
        ("letter_type", pa.string()),
        ("release_number", pa.string()),
        ("commenter_name", pa.string()),
        ("form_letter_type", pa.string()),
        ("submission_count", pa.int64()),
        ("document_url", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)


@dataclass
class SecRulemakingsBuild:
    """Result of one SEC rulemaking build."""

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
        "rulemaking_id": doc["rulemaking_id"],
        "file_number": doc.get("file_number"),
        "title": doc.get("title"),
        "overview": doc.get("overview"),
        "status": doc.get("status"),
        "division_office": doc.get("division_office"),
        "issue_date": doc.get("issue_date"),
        "fr_publish_date": doc.get("fr_publish_date"),
        "effective_date": doc.get("effective_date"),
        "last_updated": doc.get("last_updated"),
        "rin": doc.get("rin"),
        "rins_json": json.dumps(doc.get("rins") or []),
        "release_numbers_json": json.dumps(doc.get("release_numbers") or []),
        "fr_document_numbers_json": json.dumps(doc.get("fr_document_numbers") or []),
        "actions_json": json.dumps(doc.get("actions") or []),
        "rule_url": doc.get("rule_url"),
        "comments_url": doc.get("comments_url"),
        "comment_count": 0,
        "form_letter_type_count": 0,
        "form_letter_total": 0,
        "fetched_at": fetched_at,
    }


def _shape_comment(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "comment_id": doc["comment_id"],
        "rulemaking_id": doc["rulemaking_id"],
        "file_number": doc.get("file_number"),
        "date_received": doc.get("date_received"),
        "letter_type": doc.get("letter_type"),
        "release_number": doc.get("release_number"),
        "commenter_name": doc.get("commenter_name"),
        "form_letter_type": doc.get("form_letter_type"),
        "submission_count": int(doc.get("submission_count") or 1),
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
        logger.info("SEC: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("SEC: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or r2.download(STATE_KEY, path):
        state = json.loads(path.read_text(encoding="utf-8"))
        logger.info(
            "SEC: resuming from activity_cursor={} (complete={}), {} comment backfills done",
            state.get("activity_cursor", 0),
            state.get("activity_backfill_complete", False),
            len(state.get("comments_backfilled") or ()),
        )
        return path, state
    logger.info("SEC: no crawl state; starting fresh")
    return path, {}


def _known(priors: dict[str, Path | None]) -> SecKnownState:
    known = SecKnownState()
    con = duckdb.connect()
    try:
        if rm_path := priors.get(RULEMAKINGS_OUTPUT):
            rows = con.execute(
                f"""
                SELECT rulemaking_id, issue_date, status, release_numbers_json,
                       rule_url, comments_url, file_number, division_office
                FROM read_parquet('{_sql_path(rm_path)}')
                """
            ).fetchall()
            for rid, issue_date, status, rels, rule_url, comments_url, file_number, div in rows:
                known.rulemakings[str(rid)] = StoredRulemaking(
                    issue_date=issue_date,
                    status=status,
                    release_numbers_json=rels,
                    rule_url=rule_url,
                    comments_url=comments_url,
                    file_number=file_number,
                    division_office=div,
                )
        if c_path := priors.get(COMMENTS_OUTPUT):
            c_sql = _sql_path(c_path)
            for rid, cid in con.execute(f"SELECT rulemaking_id, comment_id FROM read_parquet('{c_sql}')").fetchall():
                known.comment_ids_by_rule.setdefault(str(rid), set()).add(str(cid))

            pending = con.execute(
                f"""
                SELECT comment_id, rulemaking_id, file_number, date_received, letter_type,
                       release_number, commenter_name, form_letter_type, submission_count,
                       document_url, document_format
                FROM read_parquet('{c_sql}')
                WHERE text_extraction_status IS NULL AND document_url IS NOT NULL
                """
            ).fetchall()
            known.pending_documents = [
                PendingDocument(
                    comment_id=str(row[0]),
                    rulemaking_id=str(row[1]),
                    file_number=row[2],
                    date_received=row[3],
                    letter_type=row[4],
                    release_number=row[5],
                    commenter_name=row[6],
                    form_letter_type=row[7],
                    submission_count=int(row[8] or 1),
                    document_url=str(row[9]),
                    document_format=row[10],
                )
                for row in pending
            ]
    finally:
        con.close()

    total_comments = sum(len(v) for v in known.comment_ids_by_rule.values())
    logger.info(
        "SEC: prior tables hold {:,} rulemakings, {:,} comments ({:,} pending text extraction)",
        len(known.rulemakings),
        total_comments,
        len(known.pending_documents),
    )
    return known


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def _merge_comments(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None) -> Path:
    """Merge new comment rows over ``prior``, preserving extracted text on index refreshes."""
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
                SELECT comment_id, text_content, text_extraction_status
                FROM combined
                WHERE text_extraction_status IS NOT NULL
                QUALIFY row_number() OVER (PARTITION BY comment_id ORDER BY _src DESC, _ord DESC) = 1
            )
            SELECT
                m.comment_id,
                m.rulemaking_id,
                m.file_number,
                m.date_received,
                m.letter_type,
                m.release_number,
                m.commenter_name,
                m.form_letter_type,
                m.submission_count,
                m.document_url,
                m.document_format,
                COALESCE(m.text_content, t.text_content) AS text_content,
                COALESCE(m.text_extraction_status, t.text_extraction_status) AS text_extraction_status,
                m.fetched_at
            FROM best_meta m
            LEFT JOIN best_text t USING (comment_id)
            ORDER BY m.rulemaking_id, m.date_received DESC NULLS LAST, m.comment_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("SEC: wrote {} ({:,} new/updated rows)", COMMENTS_OUTPUT, len(rows))
    return out_file


def _merge_rulemakings(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    comments_file: Path,
) -> Path:
    """Merge new rulemaking rows over ``prior`` and recompute comment counts from ``comments_file``."""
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
            best_rule AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY rulemaking_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            best_division AS (
                SELECT rulemaking_id, division_office
                FROM combined
                WHERE division_office IS NOT NULL
                QUALIFY row_number() OVER (PARTITION BY rulemaking_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            comment_counts AS (
                SELECT
                    rulemaking_id,
                    CAST(COUNT(*) FILTER (WHERE letter_type IS DISTINCT FROM 'Form Letter') AS BIGINT)
                        AS comment_count,
                    CAST(COUNT(*) FILTER (WHERE letter_type = 'Form Letter') AS BIGINT)
                        AS form_letter_type_count,
                    CAST(COALESCE(SUM(submission_count) FILTER (WHERE letter_type = 'Form Letter'), 0) AS BIGINT)
                        AS form_letter_total
                FROM read_parquet('{_sql_path(comments_file)}')
                GROUP BY rulemaking_id
            )
            SELECT
                r.rulemaking_id,
                r.file_number,
                r.title,
                r.overview,
                r.status,
                COALESCE(r.division_office, d.division_office) AS division_office,
                r.issue_date,
                r.fr_publish_date,
                r.effective_date,
                r.last_updated,
                r.rin,
                r.rins_json,
                r.release_numbers_json,
                r.fr_document_numbers_json,
                r.actions_json,
                r.rule_url,
                r.comments_url,
                CAST(COALESCE(c.comment_count, 0) AS BIGINT) AS comment_count,
                CAST(COALESCE(c.form_letter_type_count, 0) AS BIGINT) AS form_letter_type_count,
                CAST(COALESCE(c.form_letter_total, 0) AS BIGINT) AS form_letter_total,
                r.fetched_at
            FROM best_rule r
            LEFT JOIN best_division d USING (rulemaking_id)
            LEFT JOIN comment_counts c USING (rulemaking_id)
            ORDER BY r.issue_date DESC NULLS LAST, r.rulemaking_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("SEC: wrote {} ({:,} new/updated rows)", RULEMAKINGS_OUTPUT, len(rows))
    return out_file


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_sec_rulemakings(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    reader: SecRulemakingsReader | None = None,
    max_activity_pages: int | None = None,
    max_comment_pages_per_rule: int | None = None,
    max_document_fetches: int | None = None,
) -> SecRulemakingsBuild:
    """Crawl SEC rulemakings and public comments within ``max_minutes`` and merge into Parquet."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir)

    if reader is None:
        reader = SecRulemakingsReader(
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            pdf_extractor=_extract_pdf_tuple,
            max_activity_pages=max_activity_pages,
            max_comment_pages_per_rule=max_comment_pages_per_rule,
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
    rulemakings_out = _merge_rulemakings(output_dir, rulemaking_rows, priors[RULEMAKINGS_OUTPUT], comments_out)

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
            f"(e.g. {reader.parse_failures[:5]}); has the SEC markup changed?"
        )

    new_rows = {
        RULEMAKINGS_OUTPUT: len(rulemaking_rows),
        COMMENTS_OUTPUT: len(comment_rows),
    }
    logger.info("SEC: new/updated rows {}; state updated_at={}", new_rows, fetched_at)
    return SecRulemakingsBuild(
        tables=[rulemakings_out, comments_out],
        state_file=state_file,
        new_rows=new_rows,
        error=error,
    )
