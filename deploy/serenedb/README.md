# SereneDB R2-Tablespace Index & Serving Architecture

Spicy Regs uses **SereneDB 26.12+** (`PostgreSQL 18.6`) as the hosted MCP v2 (`/v2/mcp`) SQL, full-text, and hybrid vector engine on Cloudflare Containers — with **100% of search & vector index segments stored directly in Cloudflare R2** via `CREATE TABLESPACE ... LOCATION 's3://...'`.

## How It Works

1. **Nightly ephemeral builder (`scripts/build_serenedb_index.py`):**
   - Starts an ephemeral SereneDB instance with write R2 credentials (`spicy_admin`).
   - Executes `spicy_regs.serenedb.render_bootstrap_sql(...)` to build all 42 curated views, 11 covering full-text inverted indexes (`~10.05 GiB`), and the multi-chunk 384d IVF vector index (`idx_vec_chunks`) into an immutable versioned R2 prefix: `s3://<bucket>/serenedb/vYYYY-MM-DD/`.
   - Verifies read-only queries as `spicy_mcp_ro`, then packages the tiny local `/var/lib/serenedb` catalog directory (`~16 MiB` raw -> `~5–50 KiB` `meta.tar.zst`) and atomically updates `serenedb/latest.json` on R2.
2. **Stateless read-only Cloudflare Containers (`deploy/cloudflare/`):**
   - On cold start (`<1s`), each replica fetches `serenedb/latest.json` + `meta.tar.zst` (~50 KiB), extracts it to `/var/lib/serenedb`, and starts `serened` on `127.0.0.1:7890` alongside FastMCP on `:8080`.
   - Containers use **read-only** R2 credentials (zero index mutations) and lazily cache hot 128 KiB byte ranges from R2 via `sdb_external_file_cache()`.
   - Because index storage lives in R2 rather than local container disk, replicas scale horizontally, sleep on idle (`sleepAfter: "15m"`), and never hit Cloudflare Containers' 20 GB Snapshot or 40 GB disk limits.

## Local Dry-Run / Build

```bash
# Print generated bootstrap DDL without connecting
uv run python scripts/build_serenedb_index.py --dry-run

# Build against a local SereneDB instance (skipping R2 metadata upload)
uv run --extra serenedb python scripts/build_serenedb_index.py \
  --admin-dsn postgresql://postgres:dev@127.0.0.1:7890/postgres \
  --ro-password dev-ro \
  --corpora dockets \
  --skip-upload
```
