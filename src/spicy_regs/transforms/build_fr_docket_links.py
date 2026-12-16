"""Build docket lookups without changing the labels printed on each document.

Keep every nonblank occurrence, including repeats. Append an explicit
Regulations.gov ID once if the array doesn't already contain it. Agency-wide
_FRDOC_ collections stay on the source document. Never derive a docket from
a document ID or split a printed label into guessed IDs.
"""

from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
from loguru import logger


def build_fr_docket_links(output_dir: Path) -> Path:
    """Build ``fr_docket_links.parquet`` (exploded FR→docket links + display cols)."""
    import duckdb

    fr_file = output_dir / "federal_register.parquet"
    if not fr_file.exists():
        raise FileNotFoundError(f"federal_register.parquet not found in {output_dir}")

    logger.info("Building FR docket links via DuckDB...")

    out_file = output_dir / "fr_docket_links.parquet"

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)

    con = duckdb.connect()
    con.execute("SET memory_limit='4GB'")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET threads=2")
    con.execute("SET temp_directory = ?", [str(spill_dir)])

    # Carries the columns the docket page's FR section renders (normalizeFRRow
    # rebuilds `docket_ids` from docket_ids_json, so keep that column). Sorted by
    # docket_id with a small row-group size so per-docket lookups prune.
    source = con.read_parquet(str(fr_file))
    if "regulations_dot_gov_docket_id" not in source.columns:
        source = source.project("*, NULL::VARCHAR AS regulations_dot_gov_docket_id")
    source.create_view("documents")
    query = """
        WITH fr AS (
            SELECT *,
                   coalesce(CAST(json_extract(docket_ids_json, '$') AS VARCHAR[]), []) AS printed,
                   regulations_dot_gov_docket_id AS stated
            FROM documents
        )
        SELECT
            link.docket_id AS docket_id,
            fr.document_number,
            fr.title,
            fr.abstract,
            fr.document_type,
            fr.subtype,
            fr.publication_date,
            fr.effective_on,
            fr.comments_close_on,
            fr.signing_date,
            fr.agency_slugs,
            fr.docket_ids_json,
            fr.regulation_id_numbers_json,
            fr.html_url,
            fr.pdf_url,
            fr.executive_order_number,
            CASE WHEN link.pos <= len(fr.printed) THEN link.pos - 1 END AS docket_source_ordinal,
            CASE WHEN link.pos > len(fr.printed) THEN 'regulations_dot_gov_info'
                 WHEN link.docket_id = fr.stated THEN 'both'
                 ELSE 'printed' END AS link_source
        FROM fr, UNNEST(list_append(fr.printed,
            CASE WHEN NOT list_contains(fr.printed, fr.stated)
                      AND NOT contains(upper(fr.stated), '_FRDOC_') THEN fr.stated END
        )) WITH ORDINALITY AS link(docket_id, pos)
        WHERE link.docket_id IS NOT NULL AND TRIM(link.docket_id) <> ''
        ORDER BY docket_id, fr.publication_date DESC, fr.document_number, docket_source_ordinal
    """
    # Arrow includes string bounds for the sorted docket IDs. Readers can
    # skip unrelated groups without fetching the document text in each one.
    try:
        with TemporaryDirectory(dir=output_dir) as scratch:
            candidate = Path(scratch) / out_file.name
            batches = con.execute(query).fetch_record_batch(16_384)
            with pq.ParquetWriter(
                candidate, batches.schema, compression="zstd", compression_level=8, use_dictionary=False
            ) as writer:
                for batch in batches:
                    writer.write_batch(batch)
            candidate.replace(out_file)
    finally:
        con.close()

    rows = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("FR docket links: {:,} rows", rows)

    return out_file
