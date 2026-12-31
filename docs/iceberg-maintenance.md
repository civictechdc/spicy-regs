# Iceberg Catalog Maintenance & Partitioning

Runbook for inspecting and maintaining the `spicy-regs` Iceberg tables (`comments`, `dockets`) on **Cloudflare Basin Catalog** (formerly R2 Data Catalog; `wrangler basin catalog` commands also work via the legacy `wrangler r2 bucket catalog` alias).

## Before deploying the comment target document field

For an existing catalog, have the catalog operator add the nullable string
column `comment_on_document_id` to `comments` before deploying the updated
ETL and mirror jobs. Verify the column is visible to DuckDB. New catalogs
get the column at creation, but `CREATE TABLE IF NOT EXISTS` leaves existing
schemas unchanged. Finish old staging batches before switching versions.

Existing rows remain null until reprocessed. The incremental merge skips
unchanged `modify_date` values, so historical coverage needs a separate
backfill keyed by `comment_id`.

## 1. Inspect Catalog Health (Read-Only)

Run the read-only profiler (issues zero writes; requires DuckDB `>= 1.5`, so pass `--with 'duckdb>=1.5.5'` while the project lockfile pins DuckDB `1.4.x`):

```bash
uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --table comments --table dockets
uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --table comments --json
uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --table comments --check-maintenance
```

Environment variables:
- **Catalog reads (required):** `R2_CATALOG_URI`, `R2_CATALOG_WAREHOUSE`, `R2_CATALOG_TOKEN`, and optional `R2_CATALOG_NAMESPACE` (default `default`).
- **Exact manifest sizes (optional):** `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT` allow reading Avro manifests directly via S3 (otherwise falls back to `iceberg_column_stats()`).
- **Maintenance check (`--check-maintenance`):** Set `CLOUDFLARE_API_TOKEN` or `R2_CATALOG_ADMIN_TOKEN` with **`Workers R2 Data Catalog Read`** permission (falls back to `R2_CATALOG_TOKEN` if unset). Queries both catalog-level settings (including `credential_status`) and per-table overrides, exiting `1` if any lookup fails.

Key signals to watch:
- **`Format` (`format-version`)**: Keep on `v2` — Basin Catalog does not yet declare Iceberg v3 deletion-vector compaction.
- **`Sort order`**: Keep `unsorted` (`default-sort-order-id: 0`, empty fields) — DuckDB `1.5.5` DML rejects sorted Iceberg tables.
- **Delete & small-file accumulation**: Daily Merge-on-Read upserts accumulate `POSITION_DELETES` and `< 16M` data files until compaction folds them.
- **Write guards**: `spicy_regs.sources.iceberg._connect()` automatically enables `ignore_target_file_size_for_partitioned_tables` and `ignore_row_group_size_for_partitioned_tables` on DuckDB `1.5` (harmless no-ops on unpartitioned tables, skipped cleanly on versions without them).

## 2. Managed Compaction & Snapshot Expiration

- **Bin-pack compaction (`--target-size 128`, valid `64–512` MB):** Reduces small-file amplification and folds MOR positional deletes. Monthly free tier covers 10 GB and 1M objects processed (overage: USD 0.005/GB + USD 2.00/M objects).
- **Snapshot expiration (`--older-than-days 7 --retain-last 10`):** **Free of charge**; stops snapshot bloat and deletes unreferenced data files from expired snapshots.
- **Token permissions:** `$R2_MAINTENANCE_TOKEN` must be a Cloudflare API token with **`Workers R2 Data Catalog Edit`** (Write) and **`Workers R2 Storage Edit`** (Write) permissions so Basin Catalog can rewrite compacted files and expire snapshots.

```bash
# Enable automatic compaction (128 MB target file size)
npx wrangler basin catalog compaction enable spicy-regs \
  --target-size 128 \
  --token "$R2_MAINTENANCE_TOKEN"

# Enable free snapshot expiration (omit --token once credentials are configured above)
npx wrangler basin catalog snapshot-expiration enable spicy-regs \
  --older-than-days 7 \
  --retain-last 10 \
  --token "$R2_MAINTENANCE_TOKEN"
```

Verify active catalog settings and `credentials=present` read-only with `uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --check-maintenance`. Compaction commits a logical-no-op `replace` snapshot, so concurrent read-only snapshot scans in `publish-comments-mirror.yml` remain consistent.

### Orphan-File Caveat

Managed maintenance and snapshot expiration only delete files referenced by expired snapshots — they do **not** sweep unreferenced orphan files left behind in R2 by crashed or aborted writes.

**Important:** `iceberg_metadata('reg_catalog."default"."comments"')` without `snapshot_from_id` inspects **only the current snapshot**. Never use a single-snapshot `iceberg_metadata(...)` query to identify orphan R2 objects, or you risk deleting data/delete files still referenced by older retained snapshots (or concurrent snapshot-pinned mirror reads). Before considering any manual R2 deletion, wait past the maximum in-flight job duration and union all referenced data, delete, manifest, and manifest-list paths across **every retained snapshot**:

```python
# Enumerate all live data, delete, manifest, and manifest-list paths across EVERY retained snapshot (also keep metadata/*.metadata.json).
table_ref = 'reg_catalog."default"."comments"'
referenced_paths: set[str] = set()
for snapshot_id, manifest_list in con.execute(
    "SELECT snapshot_id, manifest_list FROM iceberg_snapshots(?)", [table_ref]
).fetchall():
    if manifest_list:
        referenced_paths.add(manifest_list)
    for file_path, manifest_path in con.execute(
        "SELECT DISTINCT file_path, manifest_path FROM iceberg_metadata(?, snapshot_from_id => ?) "
        "WHERE status != 'DELETED'",
        [table_ref, snapshot_id],
    ).fetchall():
        referenced_paths.update(p for p in (file_path, manifest_path) if p)
```

## 3. Scratch-Table Gate for `agency_code` Partitioning

Partitioning `comments` by `agency_code` (~180–330 agencies) aligns with `WHERE agency_code = ...` filters in text backfills and analytics without causing small-file explosion. Validate all steps on a scratch table (`reg_catalog."default"."comments_partition_probe"`) before touching live `comments`, and never automate step 6 in CI:

1. **Create & seed scratch table** with the `COMMENT` schema (`VARCHAR` columns, unpartitioned, unsorted) for two agencies (e.g., `EPA` and `DOL`).
2. **Evolve partition spec in-place:**
   ```sql
   ALTER TABLE reg_catalog."default"."comments_partition_probe" SET PARTITIONED BY (agency_code);
   ```
3. **Profile metadata:** Run `uv run --with 'duckdb>=1.5.5' python scripts/profile_iceberg_catalog.py --table comments_partition_probe` and confirm `Format: v2`, `Partition: identity(agency_code)`, and `Sort order: unsorted` with zero warnings.
4. **Verify writes against the scratch table ONLY:** **Never pass `COMMENT` directly** to `iceberg._merge`, `iceberg.upsert_comment_text`, or `iceberg.audit_duplicates` — those functions target `record_type.name` and would mutate live `comments`. Wrap `COMMENT` first:
   ```python
   from dataclasses import replace
   from spicy_regs.schemas import COMMENT

   probe = replace(COMMENT, name="comments_partition_probe")
   ```
   Pass `probe` to `iceberg._merge` (update pre-partition `EPA`, insert new `EPA` and `CMS`) and `iceberg.upsert_comment_text` on `EPA`; confirm zero errors and clean `iceberg.audit_duplicates(con, probe)`.
5. **Verify pruning & compaction:** Run `EXPLAIN ANALYZE SELECT count(*) FROM reg_catalog."default"."comments_partition_probe" WHERE agency_code = 'CMS'` to confirm non-`CMS` files are skipped, then observe one compaction cycle and verify row counts match.
6. **Cut over manually:** Drop the scratch table, then evolve live `comments` (metadata-only; existing unpartitioned files remain readable while subsequent writes and compactions emit partitioned files):
   ```sql
   DROP TABLE reg_catalog."default"."comments_partition_probe";
   ALTER TABLE reg_catalog."default"."comments" SET PARTITIONED BY (agency_code);
   ```
