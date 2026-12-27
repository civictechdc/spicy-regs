terraform {
  required_version = ">= 1.9"
  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 5"
    }
  }
}

# CLOUDFLARE_API_TOKEN in the environment. Needs account-level R2 edit + zone
# Cache Rules edit on spicy-regs.dev (broader than the cache-purge token used by
# the ETL). See README for the import-first workflow — these resources already
# exist in production, so this config ADOPTS them; a clean `plan` shows no change.
provider "cloudflare" {}

# The R2 bucket that holds the public corpus (parquet + the Iceberg mirror).
resource "cloudflare_r2_bucket" "corpus" {
  account_id = var.cloudflare_account_id
  name       = var.bucket_name
  location   = var.bucket_location
}

# NOTE — the public custom domain (data.spicy-regs.dev) and the bucket CORS config
# also exist in production, but the Cloudflare provider does NOT support
# `terraform import` for `cloudflare_r2_custom_domain` or `cloudflare_r2_bucket_cors`
# (confirmed against the provider docs). Adopting the existing ones into state is
# therefore impossible, so they stay dashboard/API-managed here. For a FRESH
# environment, `fresh-environment.tf.example` has Terraform create them.

# R2 Data Catalog (Apache Iceberg) on the bucket — the system of record for the
# comments table (R2_CATALOG_*). Enabling it is idempotent; the REST endpoint and
# credentials are managed in the Cloudflare dashboard / via R2 API tokens.
resource "cloudflare_r2_data_catalog" "corpus" {
  account_id  = var.cloudflare_account_id
  bucket_name = cloudflare_r2_bucket.corpus.name
}

# Edge cache rule for the corpus — DISABLED. Edge-caching parquet corrupts
# DuckDB's concurrent byte-range reads (utf-8/ETag failures at scale; see
# sources/r2.py, which serves parquet no-cache). Kept as a resource (rather than
# deleted) so Terraform owns the disabled state and a future apply can't silently
# re-enable it. Once immutable content-addressed publishing is live, a follow-up
# can narrow and enable this rule ONLY for immutable Parquet paths (excluding
# `manifest.json` and legacy mutable `*.parquet` aliases). Note: Cloudflare's
# regex `matches` operator requires Business/Enterprise plans; on Free/Pro zones
# use prefix/suffix predicates instead:
#   (http.host eq "data.spicy-regs.dev" and (
#     (starts_with(http.request.uri.path, "/generations/") and ends_with(http.request.uri.path, ".parquet"))
#     or (
#       starts_with(http.request.uri.path, "/comments/agency/agency_code=")
#       and ends_with(http.request.uri.path, ".parquet")
#       and not ends_with(http.request.uri.path, "/part-0.parquet")
#     )
#   ))
resource "cloudflare_ruleset" "r2_cache" {
  zone_id = var.cloudflare_zone_id
  name    = "default"
  kind    = "zone"
  phase   = "http_request_cache_settings"

  rules = [{
    ref         = "cache_public_corpus"
    description = "Cache public data corpus at edge; respect origin Cache-Control (purge-on-publish invalidates)"
    expression  = "(http.host eq \"${var.custom_domain}\")"
    action      = "set_cache_settings"
    enabled     = false
    action_parameters = {
      cache = true
      edge_ttl = {
        mode = "respect_origin"
      }
      browser_ttl = {
        mode = "respect_origin"
      }
    }
  }]
}

# Private R2 bucket for SereneDB R2-tablespace segments and meta.tar.zst.
# MUST stay private (no custom domain, no CORS) because meta.tar.zst holds
# SereneDB's local catalog state (with read-only R2 secret).
resource "cloudflare_r2_bucket" "serenedb" {
  account_id = var.cloudflare_account_id
  name       = var.serenedb_bucket_name
  location   = var.bucket_location
}

# R2 lifecycle hygiene for SereneDB S3 tablespaces:
#   1. Abort incomplete multipart uploads after 1 day (prevents billed orphans).
#   2. Expire old immutable index generations under serenedb/v* after 14 days
#      (serenedb/latest.json sits outside serenedb/v* and never expires).
# Note: Cloudflare Terraform provider v5 `max_age` is in SECONDS, not days.
resource "cloudflare_r2_bucket_lifecycle" "serenedb" {
  account_id  = var.cloudflare_account_id
  bucket_name = cloudflare_r2_bucket.serenedb.name

  rules = [
    {
      id      = "abort-incomplete-serenedb-multipart-uploads"
      enabled = true
      conditions = {
        prefix = ""
      }
      abort_multipart_uploads_transition = {
        condition = {
          type    = "Age"
          max_age = 86400
        }
      }
    },
    {
      id      = "expire-old-serenedb-index-versions"
      enabled = true
      conditions = {
        prefix = "serenedb/v"
      }
      delete_objects_transition = {
        condition = {
          type    = "Age"
          max_age = 1209600
        }
      }
    },
  ]
}

# Edge WAF rate limiting on public unauthenticated MCP endpoints (/v2/mcp and /mcp)
# to throttle bot floods before requests reach Workers AI or containers.
# Uses Free-plan-compatible predicates (no regex `matches`), ip.src tracking,
# and 10s period/mitigation window.
resource "cloudflare_ruleset" "mcp_ratelimit" {
  zone_id = var.cloudflare_zone_id
  name    = "default"
  kind    = "zone"
  phase   = "http_ratelimit"

  rules = [{
    ref         = "ratelimit_mcp_per_ip"
    description = "Throttle per-IP request floods on public MCP v1/v2 endpoints"
    expression  = "(http.host eq \"${var.mcp_custom_domain}\" and (starts_with(http.request.uri.path, \"/v2/mcp\") or starts_with(http.request.uri.path, \"/mcp\")))"
    action      = "block"
    enabled     = true
    ratelimit = {
      characteristics     = ["ip.src"]
      period              = 10
      requests_per_period = var.mcp_ratelimit_requests_per_10s
      mitigation_timeout  = 10
    }
  }]
}
