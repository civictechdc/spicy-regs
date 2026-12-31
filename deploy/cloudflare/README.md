# MCP Server on Cloudflare Containers (SereneDB + FastMCP + Workers AI)

Runs **Spicy Regs MCP (`https://mcp.spicy-regs.dev/mcp`, with `/v2/mcp` kept as an alias)** 100% inside Cloudflare:

- **Co-located container (`Dockerfile.v2` + `start-v2.sh`):** runs `serened` (SereneDB 26.12.1) bound strictly to `127.0.0.1:7890` alongside canonical `spicy_regs.mcp_server:build_app` (`uvicorn` on `:8080`).
- **R2 Tablespace storage:** 100% of full-text & multi-chunk IVF vector segments live in the **private** `spicy-regs-serenedb` R2 bucket. On cold start (`<1s`), `fetch_serenedb_meta.py` fetches `serenedb/latest.json` + `meta.tar.zst` (~5–50 KiB) using read-only R2 credentials, verifies SHA-256, and starts `serened --require_existing` with a lazy 128 KiB local block cache (`sdb_external_file_cache`).
- **Workers AI query encoder (`worker/index.ts`):** `POST /v2/_internal/embed` (protected by `EMBED_INTERNAL_SECRET` via timing-safe SHA-256 comparison, 512-char cap, 24h edge Cache API, and a global SQLite Durable Object `EmbedBudget` tracking the `9,000 neurons/day` UTC free-tier circuit breaker across all container replicas) calls Cloudflare Workers AI `@cf/baai/bge-small-en-v1.5`, automatically degrading to BM25 when exhausted.
- **Parallel blue/green cutover:** `Dockerfile` (v1 DuckDB image used by Cloud Run `/mcp`) is left untouched until Phase 3 switchover.

## Files

- `Dockerfile.v2` — co-located SereneDB 26.12.1 + FastMCP image (used by `wrangler.jsonc`).
- `Dockerfile` — legacy v1 DuckDB-only image (still used by `deploy/cloudrun/deploy.sh` for `/mcp`).
- `start-v2.sh` & `fetch_serenedb_meta.py` — `<1s` private-R2 metadata boot + loopback process supervisor. `fetch_serenedb_meta.py --watch` checks `serenedb/latest.json` about every five minutes (`SERENEDB_WATCH_SECONDS`) and stops the container when an index build publishes a new version, so the next request boots it on that version. Idle sleep alone is not enough: a replica can stay awake for hours on an old index.
- `wrangler.jsonc` — Container (`standard-3`, `max_instances: 10`), Durable Object binding, and Workers `AI` binding.
- `worker/index.ts` — load-balances `/mcp`, `/v2/mcp` (alias → `/mcp`), `/`, `/icon.png` across containers via `getRandom(...)` and serves `/v2/_internal/embed` (`/_internal/embed`) backed by `EmbedBudget`.

## Secrets (One-Time Setup Before First Deploy)

```bash
cd deploy/cloudflare
npx wrangler secret put R2_ENDPOINT                # https://<account>.r2.cloudflarestorage.com
npx wrangler secret put R2_RO_ACCESS_KEY_ID        # Read-only R2 token (spicy-regs + spicy-regs-serenedb)
npx wrangler secret put R2_RO_SECRET_ACCESS_KEY
npx wrangler secret put SERENEDB_RO_PASSWORD       # Password for spicy_mcp_ro role
npx wrangler secret put EMBED_INTERNAL_SECRET      # Random 32-byte hex shared between Worker & container
npx wrangler secret put SPICY_REGS_EMBED_URL       # https://mcp.spicy-regs.dev/v2/_internal/embed (or *.workers.dev during smoke test)
```

## Validate & Deploy

```bash
cd deploy/cloudflare
npm ci
npm run check          # wrangler types + tsc --noEmit + wrangler deploy --dry-run
npm run deploy         # builds Dockerfile.v2, pushes, rolls out to *.workers.dev
```

## Parallel `/v2/mcp` Cutover Checklist (Phase 3)

1. Ensure the private `spicy-regs-serenedb` bucket exists (`deploy/terraform`) and `.github/workflows/build-serenedb-index.yml` has published `serenedb/latest.json`.
2. Smoke-test `POST https://<your-worker>.workers.dev/v2/mcp` (`list_sources`, `query_sql`, `search_comments`, `semantic_search`).
3. Uncomment BOTH `routes` (`mcp.spicy-regs.dev/v2/*`) AND `"workers_dev": false` in `wrangler.jsonc`, update `SPICY_REGS_EMBED_URL` to `https://mcp.spicy-regs.dev/v2/_internal/embed`, and redeploy so `/v2/mcp` enforces Cloudflare WAF rate limits and edge Cache API side-by-side with Cloud Run `/mcp`.
4. Run the `c=100` load test against `https://mcp.spicy-regs.dev/v2/mcp`.
5. Once verified, switch `SPICY_REGS_MCP_PATH` / route to `/mcp` and retire GCP Cloud Run.
