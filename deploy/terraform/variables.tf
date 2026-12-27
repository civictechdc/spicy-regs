variable "cloudflare_account_id" {
  type        = string
  description = "Cloudflare account ID that owns the R2 bucket."
}

variable "cloudflare_zone_id" {
  type        = string
  description = "Zone ID for spicy-regs.dev (the cache rule + custom domain live here)."
}

variable "bucket_name" {
  type        = string
  default     = "spicy-regs"
  description = "R2 bucket name (matches R2_BUCKET_NAME)."
}

variable "bucket_location" {
  type        = string
  default     = "ENAM"
  description = "R2 location hint used only when Terraform CREATES the bucket. Ignored for an already-existing (imported) bucket. ENAM = eastern North America."
}

variable "custom_domain" {
  type        = string
  default     = "data.spicy-regs.dev"
  description = "Public custom domain bound to the bucket (matches R2_PUBLIC_URL host)."
}

variable "cors_allowed_origins" {
  type = list(string)
  default = [
    "https://spicy-regs.dev",
    "https://app.spicy-regs.dev",
    "https://*.vercel.app",
    "http://localhost:3000",
  ]
  description = "Origins allowed to read the corpus from a browser (DuckDB-WASM in spicy-regs-ui)."
}

variable "serenedb_bucket_name" {
  type        = string
  default     = "spicy-regs-serenedb"
  description = "Private R2 bucket for SereneDB R2-tablespace index segments and meta.tar.zst (never expose via custom domain)."
}

variable "mcp_custom_domain" {
  type        = string
  default     = "mcp.spicy-regs.dev"
  description = "Hostname serving the public Spicy Regs MCP endpoint (protected by WAF rate limiting)."
}

variable "mcp_ratelimit_requests_per_10s" {
  type        = number
  default     = 30
  description = "Max requests per 10-second window per source IP on MCP routes (Cloudflare Free plan requires 10s period)."
}
