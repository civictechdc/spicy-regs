# Spicy Regs Data Layout

Use this reference when you need a quick map of the remote or local data files before issuing SQL.

> Looking for full, column-by-column descriptions of every table? See the
> [Spicy Regs Data Dictionary](https://civictechdc.github.io/spicy-regs/). This
> page is the terse SQL cheat sheet; the dictionary is the complete reference.

## Common locations

- Default public R2 bucket: `https://data.spicy-regs.dev`
- Default local parquet directory: `./spicy-regs-data/`
- Sample JSON for offline examples: `sample-data/mirrulations/`

## Expected parquet files

Core regulations.gov tables + rollups:

- `dockets.parquet`
- `documents.parquet`
- `comments.parquet`
- `comments_index.parquet`
- `feed_summary.parquet`
- `agency_stats.parquet`
- `agency_monthly_volume.parquet`
- `docket_daily_comment_volume.parquet`
- Local-only: `comments/` partitioned comment parquet files may exist instead of a monolithic `comments.parquet`

Complementary federal sources (each also queryable by name via the MCP server):

- Rulemaking lifecycle: `federal_register.parquet`, `unified_agenda.parquet`, `oira_reviews.parquet`, `oira_meetings.parquet`, `state_program_approvals.parquet`, `congress_bills.parquet`, `cfr_sections.parquet`
- State rulemaking, separate files per state. Virginia: `state_va_actions.parquet`, `state_va_stages.parquet`, `state_va_comments.parquet`. DC: `state_dc_notices.parquet`. Maryland: `state_md_notices.parquet`
- Organizations & influence: `sam_entities.parquet`, `lobbying_filings.parquet`, `fec_committees.parquet`, `org_committee_links.parquet`
- Outcomes & context: `usaspending_recipients.parquet`, `court_dockets.parquet`, `gao_reports.parquet`, `crs_reports.parquet`

See the [Data Dictionary](https://civictechdc.github.io/spicy-regs/) for each table's columns, keys, and coverage/scope notes.

> **Comments read surface.** `comments_index.parquet` (per-partition counts) is
> always the source for comment *counts*. The row-level `comments` table is
> served either from the monolithic `comments.parquet` snapshot or, when the
> deployment has the R2 Data Catalog configured (`R2_CATALOG_*`), directly from
> the Iceberg `comments` table in the catalog — which is kept current by the
> ETL's row-level `MERGE`. Either way you query the `comments` table by name;
> the MCP server picks the surface.

## Immutable content-addressed manifests

Downstream consumers that want pinned, torn-read-safe Parquet URLs with SHA-256 verification can resolve content-addressed objects from two control manifests (served with `Cache-Control: public, no-cache, must-revalidate`):

- **Per-agency comment shards (`comments/agency/manifest.json`, format `spicy-regs-immutable-shards/1`):** maps each `agency_code` to an immutable shard at `comments/agency/agency_code=<CODE>/part-<sha12>.parquet` (widening `12 -> 16 -> 64` hex on prefix collision) with `relative_path` (`agency_code=<CODE>/part-<sha>.parquet`), `sha256`, `rows`, `bytes`, `max_modify_date`, and optional full-bucket `legacy_key` (`comments/agency/agency_code=<CODE>/part-0.parquet`, omitted when `write_legacy_alias=False`). Superseded shards stay live under `retired` for a 7-day grace window (`delete_after`) before cleanup.
- **Single-file table generations (`generations/<table>/manifest.json`, format `spicy-regs-table-generation/1`):** maps each published table (`dockets`, `documents`, `comments`, `comments_index`, `state_va_comments`, `fcc_filings`, and all `RollupPipeline` Parquet outputs) to `current.key` (`generations/<table>/<table>-<sha12>.parquet`, widening `12 -> 16 -> 64` hex on collision) with `sha256`, `rows`, `bytes`, `published_at`, optional `legacy_key` (`<table>.parquet`), and a 7-day `history` retention window.

Immutable objects are published with `Cache-Control: public, max-age=31536000, immutable`. Legacy mutable paths (`<table>.parquet` and `comments/agency/agency_code=<CODE>/part-0.parquet`) continue to be updated when content changes and remain served with `public, no-cache, must-revalidate` during transition.

## Practical schema hints

These fields are stable enough to start with, but use `--describe` for the actual schema.

### dockets

- `docket_id`
- `agency_code`
- `title`
- `docket_type`
- `modify_date`
- `abstract`
- `rin` (Regulation Identifier Number, often null)

### documents

- `document_id`
- `docket_id`
- `agency_code`
- `title`
- `document_type`
- `subtype` (finer kind within `document_type`, e.g. NPRM vs. extension of comment period; often null)
- `posted_date`
- `modify_date`
- `comment_start_date`
- `comment_end_date`
- `file_url`
- `withdrawn` (`"true"`/`"false"`, often null)
- `reason_withdrawn` (often null)
- `additional_rins` (JSON array of extra RINs, often null)

### comments

- `comment_id`
- `docket_id`
- `comment_on_document_id` (nullable, joins to `documents.document_id`)
- `agency_code`
- `first_name`
- `last_name`
- `organization`
- `category`
- `title`
- `comment`
- `document_type`
- `posted_date`
- `modify_date`
- `receive_date`
- `attachments_json`

## Handy SQL starters

```sql
SELECT agency_code, COUNT(*) AS docket_count
FROM dockets
GROUP BY agency_code
ORDER BY docket_count DESC
LIMIT 20;
```

```sql
SELECT d.docket_id, d.title, doc.comment_start_date, doc.comment_end_date
FROM dockets d
LEFT JOIN documents doc USING (docket_id)
WHERE d.agency_code = 'EPA'
ORDER BY doc.comment_end_date DESC NULLS LAST
LIMIT 20;
```

```sql
SELECT docket_id, COUNT(*) AS comment_count
FROM comments
GROUP BY docket_id
ORDER BY comment_count DESC
LIMIT 20;
```

## Duplicate-detection helper

For cross-agency duplicate or coordinated rulemaking, use:

```bash
uv run --script plugins/spicyregs/skills/spicyregs/scripts/find_duplicate_regulations.py --source r2 --limit 20
```

Useful flags:

- `--min-year 2020` to focus on recent activity
- `--min-agencies 3` to require broader cross-agency overlap
- `--format json` or `--format csv` for downstream analysis
- `--include-boilerplate` if you intentionally want administrative repeat families like information collections
