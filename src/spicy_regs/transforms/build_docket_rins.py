"""Transform: build the docket ↔ RIN link table.

``dockets.rin`` is 99.9% empty and holds only the newest RIN of a docket that
may span many rulemaking actions (issue #170). The viable direction is the
Federal Register side: explode each FR document's ``docket_ids_json`` alongside
``regulation_id_numbers_json`` to get the many-to-many ``(docket_id, rin)`` edge,
carrying ``document_number`` and ``publication_date`` so an edge is traceable to
the publication that asserts it. Sorted by ``docket_id`` so per-docket lookups
prune row groups.

``federal_register.parquet`` is produced by a **separate** federalregister.gov
ingestion path (not this repo's ETL); this rollup reads it from R2 as a base
input, the same way ``build_fr_docket_links`` does.
"""

from pathlib import Path

import pyarrow.parquet as pq
from loguru import logger


def build_docket_rins(output_dir: Path) -> Path:
    """Build ``docket_rins.parquet`` (FR-derived docket↔RIN edges)."""
    import duckdb

    fr_file = output_dir / "federal_register.parquet"
    if not fr_file.exists():
        raise FileNotFoundError(f"federal_register.parquet not found in {output_dir}")

    logger.info("Building docket RINs via DuckDB...")

    out_file = output_dir / "docket_rins.parquet"

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)

    con = duckdb.connect()
    con.execute("SET memory_limit='4GB'")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{spill_dir}'")

    # Cross-join the two unnested arrays: a document with N dockets and M RINs
    # yields the N×M edges. DISTINCT collapses an array that repeats a value.
    query = f"""
    COPY (
        SELECT DISTINCT
            dk.docket_id AS docket_id,
            rin.rin AS rin,
            fr.document_number,
            fr.publication_date
        FROM read_parquet('{fr_file}') fr,
             UNNEST(CAST(json_extract(fr.docket_ids_json, '$') AS VARCHAR[])) AS dk(docket_id),
             UNNEST(CAST(json_extract(fr.regulation_id_numbers_json, '$') AS VARCHAR[])) AS rin(rin)
        WHERE fr.docket_ids_json IS NOT NULL
          AND fr.regulation_id_numbers_json IS NOT NULL
          AND dk.docket_id IS NOT NULL
          AND TRIM(dk.docket_id) <> ''
          AND rin.rin IS NOT NULL
          AND TRIM(rin.rin) <> ''
        ORDER BY docket_id, rin, fr.publication_date DESC
    ) TO '{out_file}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000);
    """
    con.execute(query)
    con.close()

    rows = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("Docket RINs: {:,} rows", rows)

    return out_file
