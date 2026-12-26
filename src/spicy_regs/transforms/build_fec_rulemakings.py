"""Incremental build of the FEC rulemakings and rulemaking documents tables.

Queries the official OpenFEC ``/v1/rulemaking/search/`` API via
:class:`FecRulemakingsReader` within a time budget, flattens each rulemaking's
full document tree into ``fec_rulemaking_documents.parquet``, preserves
previously extracted PDF text across refreshes, incrementally extracts pending
PDFs (prioritizing Public Comments and Federal Register Documents, newest
rulemakings first), enriches CFR parts / FR citations / RINs from document
metadata and extracted Federal Register PDF headers, recomputes
``document_count`` and ``comment_count`` on ``fec_rulemakings.parquet`` directly
from ``fec_rulemaking_documents.parquet``, and persists crawl state to
``<output_dir>/crawl_state/fec_rulemakings.json``.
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
from spicy_regs.sources.fec_rulemakings import (
    DEFAULT_HITS_RETURNED,
    FecKnownState,
    FecRulemakingsReader,
    PendingFecDocument,
    extract_cfr_parts,
    extract_fr_citations,
    extract_rins,
    slice_fec_notice_preamble,
)
from spicy_regs.transforms.pdf_text import extract_pdf_text

RULEMAKINGS_OUTPUT = "fec_rulemakings.parquet"
DOCUMENTS_OUTPUT = "fec_rulemaking_documents.parquet"
OUTPUTS = (RULEMAKINGS_OUTPUT, DOCUMENTS_OUTPUT)

#: R2 key (and path under ``output_dir``) for persisted FEC rulemaking crawl state.
STATE_KEY = "crawl_state/fec_rulemakings.json"

#: Default crawl budget per run (leaves headroom under the 35-min CI timeout).
DEFAULT_MAX_MINUTES = 20.0

#: Fail the run if at least this many rulemakings fail to parse AND exceed the rate cap.
MIN_PARSE_FAILURES_TO_FAIL = 5
MAX_PARSE_FAILURE_RATE = 0.05

RULEMAKING_SCHEMA = pa.schema(
    [
        ("rm_id", pa.int64()),
        ("rm_no", pa.string()),
        ("rm_number", pa.string()),
        ("rm_year", pa.int64()),
        ("rm_name", pa.string()),
        ("description", pa.string()),
        ("is_open_for_comment", pa.bool_()),
        ("comment_close_date", pa.string()),
        ("calculated_comment_close_date", pa.string()),
        ("admin_close_date", pa.string()),
        ("fr_publication_dates_json", pa.string()),
        ("hearing_dates_json", pa.string()),
        ("vote_dates_json", pa.string()),
        ("petitioner_names_json", pa.string()),
        ("commenter_names_json", pa.string()),
        ("counsel_names_json", pa.string()),
        ("cfr_parts_json", pa.string()),
        ("fr_citations_json", pa.string()),
        ("rin", pa.string()),
        ("last_updated", pa.string()),
        ("rulemaking_url", pa.string()),
        ("document_count", pa.int64()),
        ("comment_count", pa.int64()),
        ("fetched_at", pa.string()),
    ]
)

DOCUMENT_SCHEMA = pa.schema(
    [
        ("doc_id", pa.int64()),
        ("rm_id", pa.int64()),
        ("rm_no", pa.string()),
        ("rm_year", pa.int64()),
        ("doc_date", pa.string()),
        ("doc_category_label", pa.string()),
        ("doc_type_label", pa.string()),
        ("level_1_label", pa.string()),
        ("level_2_label", pa.string()),
        ("is_public_comment", pa.bool_()),
        ("is_key_document", pa.bool_()),
        ("is_comment_eligible", pa.bool_()),
        ("filename", pa.string()),
        ("doc_description", pa.string()),
        ("entities_json", pa.string()),
        ("document_url", pa.string()),
        ("document_format", pa.string()),
        ("text_content", pa.string()),
        ("text_extraction_status", pa.string()),
        ("fetched_at", pa.string()),
    ]
)

_ENRICH_SCHEMA = pa.schema(
    [
        ("rm_id", pa.int64()),
        ("doc_cfr_parts_json", pa.string()),
        ("doc_fr_citations_json", pa.string()),
        ("doc_rin", pa.string()),
    ]
)


@dataclass
class FecRulemakingsBuild:
    """Result of one FEC rulemaking build."""

    tables: list[Path]
    state_file: Path
    new_rows: dict[str, int] = field(default_factory=dict)
    error: str | None = None


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _extract_pdf_tuple(data: bytes) -> tuple[str | None, str]:
    res = extract_pdf_text(data)
    return (res.text or None), res.status.value


def _dedupe_json_lists(a_json: str | None, b_json: str | None) -> str:
    seen: set[str] = set()
    out: list[str] = []
    for raw in (a_json, b_json):
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(parsed, list):
            continue
        for item in parsed:
            text = str(item).strip()
            if text and text not in seen:
                seen.add(text)
                out.append(text)
    return json.dumps(out)


# --------------------------------------------------------------------------- #
# Shaping
# --------------------------------------------------------------------------- #


def _shape_rulemaking(rec: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "rm_id": int(rec["rm_id"]),
        "rm_no": rec["rm_no"],
        "rm_number": rec.get("rm_number"),
        "rm_year": int(rec["rm_year"]) if rec.get("rm_year") is not None else None,
        "rm_name": rec.get("rm_name"),
        "description": rec.get("description"),
        "is_open_for_comment": bool(rec.get("is_open_for_comment")),
        "comment_close_date": rec.get("comment_close_date"),
        "calculated_comment_close_date": rec.get("calculated_comment_close_date"),
        "admin_close_date": rec.get("admin_close_date"),
        "fr_publication_dates_json": json.dumps(rec.get("fr_publication_dates") or []),
        "hearing_dates_json": json.dumps(rec.get("hearing_dates") or []),
        "vote_dates_json": json.dumps(rec.get("vote_dates") or []),
        "petitioner_names_json": json.dumps(rec.get("petitioner_names") or []),
        "commenter_names_json": json.dumps(rec.get("commenter_names") or []),
        "counsel_names_json": json.dumps(rec.get("counsel_names") or []),
        "cfr_parts_json": json.dumps(rec.get("cfr_parts") or []),
        "fr_citations_json": json.dumps(rec.get("fr_citations") or []),
        "rin": rec.get("rin"),
        "last_updated": rec.get("last_updated"),
        "rulemaking_url": rec.get("rulemaking_url"),
        "document_count": int(rec.get("document_count") or 0),
        "comment_count": int(rec.get("comment_count") or 0),
        "fetched_at": fetched_at,
    }


def _shape_document(doc: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    return {
        "doc_id": int(doc["doc_id"]),
        "rm_id": int(doc["rm_id"]),
        "rm_no": doc["rm_no"],
        "rm_year": int(doc["rm_year"]) if doc.get("rm_year") is not None else None,
        "doc_date": doc.get("doc_date"),
        "doc_category_label": doc.get("doc_category_label"),
        "doc_type_label": doc.get("doc_type_label"),
        "level_1_label": doc.get("level_1_label"),
        "level_2_label": doc.get("level_2_label"),
        "is_public_comment": bool(doc.get("is_public_comment")),
        "is_key_document": bool(doc.get("is_key_document")),
        "is_comment_eligible": bool(doc.get("is_comment_eligible")),
        "filename": doc.get("filename"),
        "doc_description": doc.get("doc_description"),
        "entities_json": json.dumps(doc.get("entities") or []),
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
        logger.info("FEC rulemakings: using local {} as prior table", name)
        return local
    prior = output_dir / f"_prior_{name}"
    if prior.exists() or r2.download(name, prior):
        return prior
    logger.info("FEC rulemakings: no prior {}; starting fresh", name)
    return None


def _load_state(output_dir: Path) -> tuple[Path, dict[str, Any]]:
    path = output_dir / STATE_KEY
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or r2.download(STATE_KEY, path):
        state = json.loads(path.read_text(encoding="utf-8"))
        logger.info(
            "FEC rulemakings: resuming (prior documents_extracted={:,}, documents_pending={:,})",
            int(state.get("documents_extracted") or 0),
            int(state.get("documents_pending") or 0),
        )
        return path, state
    logger.info("FEC rulemakings: no crawl state; starting fresh")
    return path, {}


def _known(priors: dict[str, Path | None]) -> FecKnownState:
    known = FecKnownState()
    docs_path = priors.get(DOCUMENTS_OUTPUT)
    if docs_path is None:
        return known

    con = duckdb.connect()
    try:
        d_sql = _sql_path(docs_path)
        known.extracted_doc_ids = {
            int(did)
            for (did,) in con.execute(
                f"SELECT doc_id FROM read_parquet('{d_sql}') WHERE text_extraction_status IS NOT NULL"
            ).fetchall()
        }
        pending = con.execute(
            f"""
            SELECT doc_id, rm_id, rm_no, rm_year, doc_date,
                   doc_category_label, doc_type_label, level_1_label, level_2_label,
                   is_public_comment, is_key_document, is_comment_eligible,
                   filename, doc_description, entities_json,
                   document_url, document_format
            FROM read_parquet('{d_sql}')
            WHERE text_extraction_status IS NULL AND document_url IS NOT NULL
            """
        ).fetchall()
        for row in pending:
            try:
                entities = json.loads(row[14]) if row[14] else []
            except ValueError:
                entities = []
            known.pending_documents.append(
                PendingFecDocument(
                    doc_id=int(row[0]),
                    rm_id=int(row[1]),
                    rm_no=str(row[2]),
                    rm_year=int(row[3]) if row[3] is not None else None,
                    doc_date=row[4],
                    doc_category_label=row[5],
                    doc_type_label=row[6],
                    level_1_label=row[7],
                    level_2_label=row[8],
                    is_public_comment=bool(row[9]),
                    is_key_document=bool(row[10]),
                    is_comment_eligible=bool(row[11]),
                    filename=row[12],
                    doc_description=row[13],
                    entities=entities if isinstance(entities, list) else [],
                    document_url=str(row[15]),
                    document_format=row[16],
                )
            )
    finally:
        con.close()

    logger.info(
        "FEC rulemakings: prior documents table holds {:,} extracted, {:,} pending extraction",
        len(known.extracted_doc_ids),
        len(known.pending_documents),
    )
    return known


# --------------------------------------------------------------------------- #
# Merging & citation enrichment
# --------------------------------------------------------------------------- #


def _merge_documents(output_dir: Path, rows: list[dict[str, Any]], prior: Path | None) -> Path:
    """Merge new document rows over ``prior``, preserving extracted text & format on refreshes."""
    out_file = output_dir / DOCUMENTS_OUTPUT
    new_file = output_dir / f"_new_{DOCUMENTS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=DOCUMENT_SCHEMA), new_file, compression="zstd")

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    cols = ", ".join(DOCUMENT_SCHEMA.names)
    sources = [f"SELECT {cols}, 1 AS _src, row_number() OVER () AS _ord FROM read_parquet('{_sql_path(new_file)}')"]
    if prior is not None:
        sources.append(f"SELECT {cols}, 0 AS _src, 0 AS _ord FROM read_parquet('{_sql_path(prior)}')")
    union = " UNION ALL BY NAME ".join(sources)

    tmp = output_dir / f"_merged_{DOCUMENTS_OUTPUT}"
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
                QUALIFY row_number() OVER (PARTITION BY doc_id ORDER BY _src DESC, _ord DESC) = 1
            )
            SELECT
                m.doc_id,
                m.rm_id,
                m.rm_no,
                m.rm_year,
                m.doc_date,
                m.doc_category_label,
                m.doc_type_label,
                m.level_1_label,
                m.level_2_label,
                m.is_public_comment,
                m.is_key_document,
                m.is_comment_eligible,
                m.filename,
                m.doc_description,
                m.entities_json,
                m.document_url,
                COALESCE(m.document_format, t.document_format) AS document_format,
                COALESCE(m.text_content, t.text_content) AS text_content,
                COALESCE(m.text_extraction_status, t.text_extraction_status) AS text_extraction_status,
                m.fetched_at
            FROM best_meta m
            LEFT JOIN best_text t USING (doc_id)
            ORDER BY m.rm_year DESC NULLS LAST, m.rm_no DESC NULLS LAST, m.doc_date DESC NULLS LAST, m.doc_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("FEC rulemakings: wrote {} ({:,} new/updated rows)", DOCUMENTS_OUTPUT, len(rows))
    return out_file


def _collect_doc_citations(documents_file: Path) -> pa.Table:
    """Scan ``fec_rulemaking_documents`` metadata & FR/Commencing PDF preambles for CFR/FR/RIN join keys."""
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            SELECT
                rm_id,
                doc_category_label,
                filename,
                doc_description,
                CASE
                    WHEN doc_category_label IN ('Federal Register Document', 'Commencing Document')
                         AND text_content IS NOT NULL
                    THEN left(text_content, 12000)
                    ELSE NULL
                END AS preamble
            FROM read_parquet('{_sql_path(documents_file)}')
            ORDER BY rm_id, doc_date DESC NULLS LAST, doc_id
            """
        ).fetchall()
    finally:
        con.close()

    by_rm: dict[int, tuple[list[str], list[str], list[str]]] = {}
    for rm_id, cat, filename, doc_desc, preamble in rows:
        rm_i = int(rm_id)
        cfrs, frs, rins = by_rm.setdefault(rm_i, ([], [], []))
        meta = "\n".join(x for x in (filename, doc_desc) if x)
        if meta:
            cfrs.extend(extract_cfr_parts(meta))
            frs.extend(extract_fr_citations(meta))
            rins.extend(extract_rins(meta))
        if preamble:
            is_fr = (cat or "").strip().lower() == "federal register document"
            fec_body = slice_fec_notice_preamble(preamble) if is_fr else preamble
            cfrs.extend(extract_cfr_parts(fec_body))
            # Page-1 FR header sits at the top of `preamble`, while body FR citations come from `fec_body`.
            frs.extend(extract_fr_citations(preamble[:600], include_page_header=is_fr))
            frs.extend(extract_fr_citations(fec_body, include_page_header=False))
            rins.extend(extract_rins(fec_body))

    enrich_rows: list[dict[str, Any]] = []
    for rm_i, (cfrs, frs, rins) in by_rm.items():
        dedup_cfrs = list(dict.fromkeys(cfrs))
        dedup_frs = list(dict.fromkeys(frs))
        dedup_rins = list(dict.fromkeys(rins))
        if dedup_cfrs or dedup_frs or dedup_rins:
            enrich_rows.append(
                {
                    "rm_id": rm_i,
                    "doc_cfr_parts_json": json.dumps(dedup_cfrs),
                    "doc_fr_citations_json": json.dumps(dedup_frs),
                    "doc_rin": dedup_rins[0] if dedup_rins else None,
                }
            )
    return pa.Table.from_pylist(enrich_rows, schema=_ENRICH_SCHEMA)


def _merge_rulemakings(
    output_dir: Path,
    rows: list[dict[str, Any]],
    prior: Path | None,
    documents_file: Path,
) -> Path:
    """Merge rulemaking rows, enrich CFR/FR/RIN join keys, and recompute document/comment counts."""
    out_file = output_dir / RULEMAKINGS_OUTPUT
    new_file = output_dir / f"_new_{RULEMAKINGS_OUTPUT}"
    pq.write_table(pa.Table.from_pylist(rows, schema=RULEMAKING_SCHEMA), new_file, compression="zstd")

    enrich_tbl = _collect_doc_citations(documents_file)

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
        con.register("_doc_enrich", enrich_tbl)
        con.create_function("_merge_json_lists", _dedupe_json_lists, [str, str], str)
        rel = con.sql(
            f"""
            WITH combined AS ({union}),
            best_rm AS (
                SELECT * FROM combined
                QUALIFY row_number() OVER (PARTITION BY rm_id ORDER BY _src DESC, _ord DESC) = 1
            ),
            doc_counts AS (
                SELECT
                    rm_id,
                    CAST(COUNT(*) AS BIGINT) AS document_count,
                    CAST(COUNT(*) FILTER (WHERE is_public_comment) AS BIGINT) AS comment_count
                FROM read_parquet('{_sql_path(documents_file)}')
                GROUP BY rm_id
            )
            SELECT
                r.rm_id,
                r.rm_no,
                r.rm_number,
                r.rm_year,
                r.rm_name,
                r.description,
                r.is_open_for_comment,
                r.comment_close_date,
                r.calculated_comment_close_date,
                r.admin_close_date,
                r.fr_publication_dates_json,
                r.hearing_dates_json,
                r.vote_dates_json,
                r.petitioner_names_json,
                r.commenter_names_json,
                r.counsel_names_json,
                _merge_json_lists(
                    COALESCE(r.cfr_parts_json, '[]'), COALESCE(e.doc_cfr_parts_json, '[]')
                ) AS cfr_parts_json,
                _merge_json_lists(
                    COALESCE(r.fr_citations_json, '[]'), COALESCE(e.doc_fr_citations_json, '[]')
                ) AS fr_citations_json,
                COALESCE(r.rin, e.doc_rin) AS rin,
                r.last_updated,
                r.rulemaking_url,
                CAST(COALESCE(d.document_count, 0) AS BIGINT) AS document_count,
                CAST(COALESCE(d.comment_count, 0) AS BIGINT) AS comment_count,
                r.fetched_at
            FROM best_rm r
            LEFT JOIN doc_counts d USING (rm_id)
            LEFT JOIN _doc_enrich e USING (rm_id)
            ORDER BY r.rm_year DESC NULLS LAST, r.rm_no DESC NULLS LAST, r.rm_id
            """
        )
        write_query(rel, tmp, row_group_size=50_000)
    finally:
        con.close()

    tmp.replace(out_file)
    new_file.unlink()
    if prior is not None and prior != out_file and prior.name.startswith("_prior_"):
        prior.unlink()
    logger.info("FEC rulemakings: wrote {} ({:,} new/updated rows)", RULEMAKINGS_OUTPUT, len(rows))
    return out_file


def _table_summary_counts(rulemakings_file: Path, documents_file: Path) -> dict[str, int]:
    con = duckdb.connect()
    try:
        rm_row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{_sql_path(rulemakings_file)}')").fetchone()
        doc_stats = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE text_extraction_status IS NOT NULL),
                COUNT(*) FILTER (WHERE text_extraction_status IS NULL AND document_url IS NOT NULL)
            FROM read_parquet('{_sql_path(documents_file)}')
            """
        ).fetchone()
    finally:
        con.close()
    assert rm_row is not None and doc_stats is not None
    return {
        "rulemakings_indexed": int(rm_row[0]),
        "documents_indexed": int(doc_stats[0]),
        "documents_extracted": int(doc_stats[1]),
        "documents_pending": int(doc_stats[2]),
    }


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #


def build_fec_rulemakings(
    output_dir: Path,
    *,
    max_minutes: float = DEFAULT_MAX_MINUTES,
    page_size: int = DEFAULT_HITS_RETURNED,
    reader: FecRulemakingsReader | None = None,
    max_rulemakings: int | None = None,
    max_document_fetches: int | None = None,
) -> FecRulemakingsBuild:
    """Ingest OpenFEC rulemakings & extract document PDF text within ``max_minutes``."""
    output_dir.mkdir(parents=True, exist_ok=True)
    priors = {name: _prior(output_dir, name) for name in OUTPUTS}
    state_file, state = _load_state(output_dir)

    if reader is None:
        reader = FecRulemakingsReader(
            known=_known(priors),
            state=state,
            deadline=time.monotonic() + max_minutes * 60,
            pdf_extractor=_extract_pdf_tuple,
            page_size=page_size,
            max_rulemakings=max_rulemakings,
            max_document_fetches=max_document_fetches,
        )

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rulemaking_rows: list[dict[str, Any]] = []
    document_rows: list[dict[str, Any]] = []
    for rec in reader.iter_records():
        if rec["kind"] == "rulemaking":
            rulemaking_rows.append(_shape_rulemaking(rec, fetched_at))
        elif rec["kind"] == "document":
            document_rows.append(_shape_document(rec, fetched_at))

    documents_out = _merge_documents(output_dir, document_rows, priors[DOCUMENTS_OUTPUT])
    rulemakings_out = _merge_rulemakings(output_dir, rulemaking_rows, priors[RULEMAKINGS_OUTPUT], documents_out)

    counts = _table_summary_counts(rulemakings_out, documents_out)
    new_state: dict[str, Any] = {
        **reader.export_state(),
        **counts,
        "last_api_sync": fetched_at if reader.api_sync_complete else state.get("last_api_sync"),
        "updated_at": fetched_at,
    }
    state_file.write_text(json.dumps(new_state, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    error: str | None = None
    if reader.error is not None:
        error = f"crawl stopped early: {reader.error}"
    elif len(reader.parse_failures) >= max(
        MIN_PARSE_FAILURES_TO_FAIL, MAX_PARSE_FAILURE_RATE * max(1, reader.rulemakings_fetched)
    ):
        error = (
            f"{len(reader.parse_failures)} of {reader.rulemakings_fetched} rulemakings failed to parse "
            f"(e.g. {reader.parse_failures[:5]}); has the OpenFEC rulemaking payload changed?"
        )

    new_rows = {
        RULEMAKINGS_OUTPUT: len(rulemaking_rows),
        DOCUMENTS_OUTPUT: len(document_rows),
    }
    logger.info("FEC rulemakings: new/updated rows {}; totals {}; state updated_at={}", new_rows, counts, fetched_at)
    return FecRulemakingsBuild(
        tables=[rulemakings_out, documents_out],
        state_file=state_file,
        new_rows=new_rows,
        error=error,
    )
