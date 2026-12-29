-- Reference bootstrap DDL for Spicy Regs SereneDB (v26.12.1+) R2-Tablespace Index.
-- Generated and executed programmatically with real credentials/endpoints by:
--   scripts/build_serenedb_index.py (via spicy_regs.serenedb.render_bootstrap_sql)
--
-- Phase 0 verified invariants preserved here:
--   1. S3 persistent secret uses URL_STYLE 'path', USE_SSL true, REGION 'auto' for R2.
--   2. Basin Catalog uses iceberg_fdw with authorization_type 'oauth2' + 3-part table names.
--   3. Text dictionary uses stem_words('en') and WITH (frequency, position) — omitting
--      `offset` halves disk (~10.05 GiB across all 30.74M rows) while keeping BM25 + ts_phrase.
--   4. Every inverted index uses covering INCLUDE (...) columns and TABLESPACE r2_idx
--      so 100% of segments live in R2 while local /var/lib/serenedb stays ~16 MiB (~5 KiB zstd).
--   5. Multi-chunk 384d vectors use CAST(embedding AS FLOAT[384]) + IVF (cosine, sq8).
--   6. Read-only role `spicy_mcp_ro` receives GRANT SELECT on views (indexes inherit),
--      REVOKE TEMP ON DATABASE postgres FROM PUBLIC, default_transaction_read_only = on,
--      and hard statement_timeout.

-- 1. Build uses a NON-PERSISTENT `CREATE SECRET r2_build_s3` for RW credentials so
--    write keys never enter SereneDB's WAL or snapshot; after index build completes,
--    `DROP SECRET r2_build_s3` + `CREATE PERSISTENT SECRET r2_s3_secret` stores ONLY
--    read-only R2 credentials (`R2_RO_*`).
CREATE SECRET r2_build_s3 (
    TYPE s3,
    KEY_ID '${R2_ACCESS_KEY_ID}',
    SECRET '${R2_SECRET_ACCESS_KEY}',
    ENDPOINT '${R2_ENDPOINT_HOST}',
    URL_STYLE 'path',
    USE_SSL true,
    REGION 'auto'
);

-- Disable background compaction by default for single-segment FTS indexes
-- (keep enable_external_file_cache = on so Iceberg MOR scans can spill to temp/).
SET compaction_interval = 0;

CREATE TEXT SEARCH DICTIONARY english_pos AS
    split_text(case := 'lower')
    | normalize_tokens('en_US.UTF-8', accent := false)
    | stem_words('en')
    WITH (frequency, position);

CREATE TABLESPACE r2_idx LOCATION 's3://${R2_SERENEDB_BUCKET}/serenedb/${INDEX_VERSION}';

CREATE SERVER r2_basin FOREIGN DATA WRAPPER iceberg_fdw OPTIONS (
    warehouse '${R2_CATALOG_WAREHOUSE}',
    uri '${R2_CATALOG_URI}',
    authorization_type 'oauth2',
    token '${R2_RO_CATALOG_TOKEN}'
);

-- Core curated views (all tables in spicy_regs.mcp_server.TABLES are created by bootstrap)
-- Iceberg MERGE INTO MOR deletes already deduplicate comments; avoid QUALIFY
-- window functions in indexed views (SereneDB 26.12.1 rejects CREATE INDEX over them).
CREATE OR REPLACE VIEW public."comments" AS
    SELECT * FROM r2_basin."default"."comments";

CREATE OR REPLACE VIEW public."dockets" AS
    SELECT * FROM r2_basin."default"."dockets";

CREATE OR REPLACE VIEW public."documents" AS
    SELECT * FROM read_parquet('s3://${R2_BUCKET_NAME}/documents.parquet');

-- Covering FTS inverted index example (all 11 text corpora created by render_bootstrap_sql).
-- Huge corpora (comments, vec_chunks) use 2 GiB-capped tiered compaction during build
-- (staying safely under SereneDB's uint32_t::max ~4.29B per-segment term-freq limit)
-- followed by ALTER INDEX ... SET (compaction_interval = 0) before CHECKPOINT;
-- smaller corpora use compaction_interval = 0 + VACUUM (COMPACT_INDEX) into 1 segment.
CREATE INDEX idx_comments ON public."comments" USING inverted (
    "comment_id", "docket_id", "agency_code", "posted_date",
    "organization" english_pos, "title" english_pos,
    "comment" english_pos, "text_content" english_pos
) INCLUDE ("comment_id", "docket_id", "agency_code", "organization", "title", "posted_date")
WITH (compaction_interval = 500, compaction_max_segments = 16, compaction_max_segments_bytes = 2147483648, segment_memory_max = 1073741824)
TABLESPACE r2_idx;

-- Freeze background compaction on comments before building the 26M+ vector index
ALTER INDEX idx_comments SET (compaction_interval = 0);

-- Multi-chunk deduplicated 384d vector + lexical index (built with bounded
-- concurrency, 250k-doc/128 MiB segment caps, and deferred tiered compaction)
SET threads = 2;
SET sdb_ivf_sample_factor = 0.05;
CREATE OR REPLACE VIEW public."vec_chunks" AS
    SELECT chunk_id, corpus, parent_id, chunk_index,
           COALESCE(
               NULLIF(agency_code, ''),
               NULLIF(regexp_extract(filename, 'agency_code=([^/]+)\.parquet$', 1), '')
           ) AS agency_code,
           docket_id, posted_date, title, chunk_text, snippet, submission_count,
           CAST(embedding AS FLOAT[384]) AS embedding
    FROM read_parquet('s3://${R2_BUCKET_NAME}/embeddings/chunks/**/*.parquet', union_by_name=true, filename=true);

CREATE INDEX idx_vec_chunks ON public."vec_chunks" USING inverted (
    chunk_id, corpus, parent_id, agency_code, docket_id, posted_date,
    title english_pos, chunk_text english_pos,
    embedding ivf (metric = 'cosine', quant = 'sq8')
) INCLUDE (
    chunk_id, corpus, parent_id, chunk_index, agency_code, docket_id,
    posted_date, title, snippet, submission_count
) WITH (compaction_interval = 0, compaction_max_segments = 16, compaction_max_segments_bytes = 2147483648, segment_memory_max = 134217728, segment_docs_max = 250000)
TABLESPACE r2_idx;

-- Run tiered compaction after scan/build buffers free up, then freeze
ALTER INDEX idx_vec_chunks SET (compaction_interval = 500);
ALTER INDEX idx_vec_chunks SET (compaction_interval = 0);

-- Drop ephemeral RW build secret and persist ONLY read-only R2 credentials
DROP SECRET r2_build_s3;
CREATE PERSISTENT SECRET r2_s3_secret (
    TYPE s3,
    KEY_ID '${R2_RO_ACCESS_KEY_ID}',
    SECRET '${R2_RO_SECRET_ACCESS_KEY}',
    ENDPOINT '${R2_ENDPOINT_HOST}',
    URL_STYLE 'path',
    USE_SSL true,
    REGION 'auto'
);

-- Hardened read-only serving role & lock superuser before CHECKPOINT
CREATE ROLE spicy_mcp_ro LOGIN PASSWORD '${SERENEDB_RO_PASSWORD}';
ALTER ROLE spicy_mcp_ro SET default_transaction_read_only = on;
ALTER ROLE spicy_mcp_ro SET statement_timeout = '60s';
ALTER ROLE spicy_mcp_ro SET sdb_ivf_search_nprobe = 2;
REVOKE TEMP ON DATABASE postgres FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO spicy_mcp_ro;
-- GRANT SELECT ON public."<table>" TO spicy_mcp_ro; (applied for every published view)
ALTER ROLE postgres NOLOGIN;
CHECKPOINT;
