"""Transform: build ``federal_register.parquet`` from the FR REST API.

A document can print one docket label and supply a different Regulations.gov
ID. Preserve the original array and the separately supplied ID.

A normal refresh revisits a short overlap. An explicit closed date range
repairs history without fetching newer years. Both replace only the same
(document_number, publication_date) in the prior release. The same number
can appear in more than one issue.

``modify_date`` is not exposed by the REST API; freshly fetched rows carry NULL
for it while the merge preserves whatever the prior table already had. No current
consumer reads it.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.sources import r2
from spicy_regs.sources.federal_register import FR_EPOCH, FederalRegisterReader

OUTPUT = "federal_register.parquet"

# Re-scan this many days before the last stored publication_date on each run, so
# documents added/corrected after their nominal publication date are picked up.
OVERLAP_DAYS = 7

# Append fields so the original columns keep their positions.
COLUMNS = (
    "document_number",
    "title",
    "abstract",
    "document_type",
    "publication_date",
    "effective_on",
    "comments_close_on",
    "signing_date",
    "agencies_json",
    "agency_slugs",
    "docket_ids_json",
    "regulation_id_numbers_json",
    "cfr_references_json",
    "html_url",
    "pdf_url",
    "body_html_url",
    "volume",
    "start_page",
    "end_page",
    "subtype",
    "executive_order_number",
    "modify_date",
    "regulations_dot_gov_docket_id",
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])
_FRESH_SCHEMA = _SCHEMA.append(pa.field("_has_info", pa.bool_()))


def _s(value: object) -> str | None:
    """Coerce a scalar to str, preserving NULL. (volume/pages/EO # come as ints.)"""
    if value is None:
        return None
    return str(value)


def _shape(doc: dict) -> dict:
    """Map one raw FR API document onto the published column shape."""
    info = doc.get("regulations_dot_gov_info")
    if info is not None and not isinstance(info, dict):
        raise ValueError("Expected an object or null for regulations_dot_gov_info")
    docket = (info or {}).get("docket_id")
    if docket is not None and not isinstance(docket, str):
        raise ValueError("Expected a string or null for regulations_dot_gov_info.docket_id")
    agencies = doc.get("agencies") or []
    slugs = ",".join(a["slug"] for a in agencies if isinstance(a, dict) and a.get("slug"))
    return {
        "document_number": doc.get("document_number"),
        "title": doc.get("title"),
        "abstract": doc.get("abstract"),
        "document_type": doc.get("type"),
        "publication_date": doc.get("publication_date"),
        "effective_on": doc.get("effective_on"),
        "comments_close_on": doc.get("comments_close_on"),
        "signing_date": doc.get("signing_date"),
        "agencies_json": json.dumps(agencies),
        "agency_slugs": slugs or None,
        "docket_ids_json": json.dumps(doc.get("docket_ids") or []),
        "regulation_id_numbers_json": json.dumps(doc.get("regulation_id_numbers") or []),
        "cfr_references_json": json.dumps(doc.get("cfr_references") or []),
        "html_url": doc.get("html_url"),
        "pdf_url": doc.get("pdf_url"),
        "body_html_url": doc.get("body_html_url"),
        "volume": _s(doc.get("volume")),
        "start_page": _s(doc.get("start_page")),
        "end_page": _s(doc.get("end_page")),
        "subtype": doc.get("subtype"),
        "executive_order_number": _s(doc.get("executive_order_number")),
        "modify_date": None,
        "regulations_dot_gov_docket_id": docket if docket and docket.strip() else None,
    }


def build_federal_register(output_dir: Path, *, since: date | None = None, until: date | None = None) -> Path:
    """Merge an inclusive window with the public table. Never publish a slice by itself."""
    import duckdb

    if until is not None and (since is None or since < FR_EPOCH or since > until or until > date.today()):
        raise ValueError("Expected 1994-01-01 <= FR_SINCE <= FR_UNTIL <= today")

    out_file = output_dir / OUTPUT
    with TemporaryDirectory(dir=output_dir) as scratch, duckdb.connect() as con:
        work = Path(scratch)
        prior, fresh, candidate = work / "prior.parquet", work / "fresh.parquet", work / OUTPUT
        con.execute("SET memory_limit='4GB'")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET threads=2")
        con.execute("SET temp_directory = ?", [str(work / "spill")])
        have_prior = r2.download(OUTPUT, prior)
        if not have_prior and (until is not None or (since is not None and since > FR_EPOCH)):
            raise RuntimeError("A bounded Federal Register repair requires the existing public table")

        if have_prior:
            held = con.read_parquet(str(prior))
            if "regulations_dot_gov_docket_id" not in held.columns:
                held = held.project("*, NULL::VARCHAR AS regulations_dot_gov_docket_id")
            held.create_view("held")
            # Check only the identity columns. A malformed prior must not silently
            # trigger a full download or make the anti-join retain ambiguous rows.
            summary = con.execute("""
                SELECT max(publication_date),
                       count(*) FILTER (WHERE nullif(trim(document_number), '') IS NULL
                           OR publication_date IS NULL
                           OR try_cast(publication_date AS DATE) IS NULL
                           OR cast(try_cast(publication_date AS DATE) AS VARCHAR) <> publication_date),
                       count(*) - count(DISTINCT (document_number, publication_date))
                FROM held
            """).fetchone()
            assert summary is not None
            latest, invalid, duplicates = summary
            if not latest or invalid or duplicates:
                raise ValueError("Empty, invalid or repeated Federal Register keys in prior table")
            if since is None:
                since = max(FR_EPOCH, date.fromisoformat(latest) - timedelta(days=OVERLAP_DAYS))

        reader = FederalRegisterReader(since=since or FR_EPOCH, until=until)
        batch = []
        with pq.ParquetWriter(fresh, _FRESH_SCHEMA, compression="zstd") as writer:
            for doc in reader.iter_records():
                batch.append({**_shape(doc), "_has_info": "regulations_dot_gov_info" in doc})
                if len(batch) == 2_000:
                    writer.write_table(pa.Table.from_pylist(batch, schema=_FRESH_SCHEMA))
                    batch.clear()
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=_FRESH_SCHEMA))
        if not pq.ParquetFile(fresh).metadata.num_rows and (not have_prior or until is not None):
            raise ValueError("Federal Register import returned no records")

        # Nonoverlapping windows guarantee unique fresh keys. Keep the hash
        # table narrow instead of ranking every column of the historical file.
        con.read_parquet(str(fresh)).create_view("fresh")
        cols = ", ".join(COLUMNS)
        merged = f"SELECT {cols} FROM fresh"
        if have_prior:
            # The API omits modify_date. Preserve the old docket ID only when
            # the entire field is absent. Explicit nulls clear it on this issue.
            merged = f"""SELECT f.* EXCLUDE (_has_info) REPLACE (
                               h.modify_date AS modify_date,
                               IF(f._has_info, f.regulations_dot_gov_docket_id,
                                  h.regulations_dot_gov_docket_id) AS regulations_dot_gov_docket_id)
                           FROM fresh f LEFT JOIN held h USING (document_number, publication_date)
                           UNION ALL SELECT {cols} FROM held
                           ANTI JOIN fresh USING (document_number, publication_date)"""
        # Arrow includes string bounds for the sorted dates. A remote reader
        # can skip unrelated issues instead of downloading the full history.
        batches = con.execute(f"{merged} ORDER BY publication_date DESC, document_number").fetch_record_batch(16_384)
        with pq.ParquetWriter(
            candidate, batches.schema, compression="zstd", compression_level=8, use_dictionary=False
        ) as writer:
            for records in batches:
                writer.write_batch(records)
        logger.info("Federal Register: {:,} rows", pq.ParquetFile(candidate).metadata.num_rows)
        candidate.replace(out_file)
    return out_file
