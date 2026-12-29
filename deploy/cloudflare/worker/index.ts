// Worker entrypoint fronting the Spicy Regs MCP containers (Cloudflare Containers)
// and providing the authenticated, globally-budgeted Workers AI query-embedding endpoint.
//
// Routing:
//   - /mcp (and /mcp/*), /v2/mcp (alias -> /mcp), /, /icon.png -> load-balanced
//     FastMCP + SereneDB containers
//   - POST /_internal/embed (and legacy /v2/_internal/embed) -> shared-secret protected
//     Workers AI (@cf/baai/bge-small-en-v1.5) with 512-char cap, 24h edge Cache API
//     caching, and a global SQLite Durable Object UTC daily neuron budget.
import { Container, getRandom, type StopParams } from "@cloudflare/containers";
import { DurableObject } from "cloudflare:workers";

const EMBED_MODEL = "@cf/baai/bge-small-en-v1.5" as const;
const EMBED_DIMS = 384;
const MAX_EMBED_CHARS = 512;
const EMBED_CACHE_TTL_SECONDS = 86400;
const DEFAULT_DAILY_NEURON_BUDGET = 9000;
const NEURONS_PER_MILLION_TOKENS = 1841;
const DEFAULT_CONTAINER_INSTANCES = 2;
const MAX_CONTAINER_INSTANCES = 10;

interface WorkerSecretsEnv extends Env {
  R2_ENDPOINT?: string;
  R2_SERENEDB_BUCKET?: string;
  R2_RO_ACCESS_KEY_ID?: string;
  R2_RO_SECRET_ACCESS_KEY?: string;
  SERENEDB_RO_PASSWORD?: string;
  SPICY_REGS_SQL_BACKEND?: string;
  SPICY_REGS_DAILY_NEURON_BUDGET?: string;
  SPICY_REGS_EMBED_URL?: string;
  EMBED_INTERNAL_SECRET?: string;
  MCP_CONTAINER_INSTANCES?: string;
}

export class EmbedBudget extends DurableObject<WorkerSecretsEnv> {
  private initialized = false;

  private ensureSchema(): void {
    if (this.initialized) return;
    this.ctx.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS daily_usage (utc_day TEXT PRIMARY KEY, used INTEGER NOT NULL)",
    );
    this.initialized = true;
  }

  private todayUtc(): string {
    return new Date().toISOString().slice(0, 10);
  }

  consume(neurons: number, limit: number): { allowed: boolean; used: number; limit: number } {
    this.ensureSchema();
    const day = this.todayUtc();
    const rows = this.ctx.storage.sql
      .exec<{ used: number }>("SELECT used FROM daily_usage WHERE utc_day = ?", day)
      .toArray();
    const current = rows.length > 0 ? Number(rows[0].used) : 0;
    if (current + neurons > limit) {
      return { allowed: false, used: current, limit };
    }
    const next = current + neurons;
    this.ctx.storage.sql.exec(
      "INSERT INTO daily_usage (utc_day, used) VALUES (?, ?) " +
        "ON CONFLICT(utc_day) DO UPDATE SET used = excluded.used",
      day,
      next,
    );
    return { allowed: true, used: next, limit };
  }

  refund(neurons: number): void {
    this.ensureSchema();
    const day = this.todayUtc();
    this.ctx.storage.sql.exec(
      "UPDATE daily_usage SET used = MAX(0, used - ?) WHERE utc_day = ?",
      neurons,
      day,
    );
  }
}

export class McpContainer extends Container<WorkerSecretsEnv> {
  defaultPort = 8080;
  // Stateless R2-tablespace replica boots in <1s from ~50 KiB catalog metadata,
  // so sleeping after 15m keeps idle cost near zero.
  sleepAfter = "15m";

  constructor(ctx: DurableObjectState<{}>, env: WorkerSecretsEnv) {
    super(ctx, env);
    const vars: Record<string, string> = {
      SPICY_REGS_MCP_PATH: "/mcp",
      SPICY_REGS_SQL_BACKEND: env.SPICY_REGS_SQL_BACKEND || "serenedb",
      SPICY_REGS_DAILY_NEURON_BUDGET: env.SPICY_REGS_DAILY_NEURON_BUDGET || String(DEFAULT_DAILY_NEURON_BUDGET),
      SPICY_REGS_STATEMENT_TIMEOUT: "60s",
      SPICY_REGS_MEMORY_LIMIT: "6GB",
      SPICY_REGS_TEMP_DIR: "/tmp",
      SPICY_REGS_HOME_DIR: "/tmp",
      SPICY_REGS_R2_URL: "https://data.spicy-regs.dev",
      R2_SERENEDB_BUCKET: env.R2_SERENEDB_BUCKET || "spicy-regs-serenedb",
    };
    const optional: Array<[string, string | undefined]> = [
      ["R2_ENDPOINT", env.R2_ENDPOINT],
      ["R2_RO_ACCESS_KEY_ID", env.R2_RO_ACCESS_KEY_ID],
      ["R2_RO_SECRET_ACCESS_KEY", env.R2_RO_SECRET_ACCESS_KEY],
      ["SERENEDB_RO_PASSWORD", env.SERENEDB_RO_PASSWORD],
      ["SPICY_REGS_EMBED_URL", env.SPICY_REGS_EMBED_URL],
      ["SPICY_REGS_EMBED_SECRET", env.EMBED_INTERNAL_SECRET],
    ];
    for (const [key, val] of optional) {
      if (val) {
        vars[key] = val;
      }
    }
    this.envVars = vars;
  }

  override onStart(): void {
    console.log("McpContainer started");
  }

  override onStop(params: StopParams): void {
    console.error("McpContainer stopped", JSON.stringify(params));
  }

  override onError(error: unknown): never {
    console.error("McpContainer error", error instanceof Error ? error.message : String(error));
    throw error;
  }
}

async function sha256Bytes(text: string): Promise<Uint8Array> {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return new Uint8Array(buf);
}

async function sha256Hex(text: string): Promise<string> {
  const bytes = await sha256Bytes(text);
  return Array.from(bytes)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function timingSafeTokenEqual(provided: string, expected: string): Promise<boolean> {
  // Hash both values to fixed 32-byte digests first so secret length cannot leak.
  const [a, b] = await Promise.all([sha256Bytes(provided), sha256Bytes(expected)]);
  return crypto.subtle.timingSafeEqual(a, b);
}

function estimateQueryNeurons(text: string): number {
  const estTokens = Math.max(16, Math.ceil(text.length / 4));
  return Math.max(1, Math.ceil((estTokens * NEURONS_PER_MILLION_TOKENS) / 1_000_000));
}

async function handleInternalEmbed(
  request: Request,
  env: WorkerSecretsEnv,
  ctx: ExecutionContext,
): Promise<Response> {
  if (request.method !== "POST") {
    return new Response("Method not allowed", { status: 405 });
  }
  const expected = env.EMBED_INTERNAL_SECRET;
  const provided = request.headers.get("X-Embed-Token") || "";
  if (!expected || !(await timingSafeTokenEqual(provided, expected))) {
    return new Response(JSON.stringify({ error: "Unauthorized" }), {
      status: 401,
      headers: { "Content-Type": "application/json" },
    });
  }

  let body: unknown;
  try {
    body = await request.json();
  } catch {
    return new Response(JSON.stringify({ error: "Invalid JSON body" }), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    });
  }

  const texts =
    typeof body === "object" && body !== null && Array.isArray((body as { text?: unknown }).text)
      ? (body as { text: unknown[] }).text
      : null;
  if (!texts || texts.length !== 1 || typeof texts[0] !== "string") {
    return new Response(JSON.stringify({ error: 'Expected {"text": ["<single query>"]}' }), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    });
  }

  const normalized = texts[0].trim().replace(/\s+/g, " ").slice(0, MAX_EMBED_CHARS).trim();
  if (!normalized) {
    return new Response(JSON.stringify({ error: "Query text must not be empty" }), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    });
  }

  // Include model + pooling mode in cache key and key against the active zone origin so
  // Cloudflare caches.default works on the custom domain (mcp.spicy-regs.dev).
  const reqUrl = new URL(request.url);
  const cacheKeyHash = await sha256Hex(`${EMBED_MODEL}:cls\0${normalized.toLowerCase()}`);
  const cacheUrl = new URL(`/v2/_internal/embed-cache/${cacheKeyHash}`, reqUrl.origin);
  const cacheKey = new Request(cacheUrl.toString(), { method: "GET" });
  const cache = caches.default;
  const cached = await cache.match(cacheKey);
  if (cached) {
    return new Response(cached.body, {
      status: 200,
      headers: { "Content-Type": "application/json", "X-Embed-Cache": "HIT" },
    });
  }

  const rawLimit = Number(env.SPICY_REGS_DAILY_NEURON_BUDGET || DEFAULT_DAILY_NEURON_BUDGET);
  const dailyLimit = Number.isFinite(rawLimit) && rawLimit >= 0 ? Math.floor(rawLimit) : DEFAULT_DAILY_NEURON_BUDGET;
  const neurons = estimateQueryNeurons(normalized);
  const budgetStub = env.EMBED_BUDGET.get(env.EMBED_BUDGET.idFromName("global"));
  const budgetRes = await budgetStub.consume(neurons, dailyLimit);
  if (!budgetRes.allowed) {
    return new Response(
      JSON.stringify({
        error: "daily_neuron_budget_exceeded",
        used: budgetRes.used,
        limit: budgetRes.limit,
      }),
      { status: 429, headers: { "Content-Type": "application/json" } },
    );
  }

  let aiResult: unknown;
  try {
    // Explicit pooling: "cls" is required for exact (0.999999 cosine) parity with
    // HuggingFace BAAI/bge-small-en-v1.5; Workers AI defaults to mean pooling (~0.934).
    aiResult = await env.AI.run(EMBED_MODEL, { text: [normalized], pooling: "cls" });
  } catch {
    ctx.waitUntil(budgetStub.refund(neurons));
    return new Response(JSON.stringify({ error: "embedding_provider_error" }), {
      status: 503,
      headers: { "Content-Type": "application/json" },
    });
  }

  const data =
    typeof aiResult === "object" && aiResult !== null && Array.isArray((aiResult as { data?: unknown }).data)
      ? (aiResult as { data: unknown[] }).data
      : null;
  if (!data || !Array.isArray(data[0]) || data[0].length !== EMBED_DIMS) {
    ctx.waitUntil(budgetStub.refund(neurons));
    return new Response(JSON.stringify({ error: "invalid_embedding_response" }), {
      status: 502,
      headers: { "Content-Type": "application/json" },
    });
  }

  const payload = JSON.stringify({ data: [data[0]] });
  const response = new Response(payload, {
    status: 200,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": `public, max-age=${EMBED_CACHE_TTL_SECONDS}`,
      "X-Embed-Cache": "MISS",
    },
  });
  ctx.waitUntil(cache.put(cacheKey, response.clone()));
  return response;
}

export default {
  async fetch(request: Request, env: WorkerSecretsEnv, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const { pathname } = url;
    if (pathname === "/v2/_internal/embed" || pathname === "/_internal/embed") {
      return handleInternalEmbed(request, env, ctx);
    }
    if (
      pathname === "/mcp" ||
      pathname.startsWith("/mcp/") ||
      pathname === "/v2/mcp" ||
      pathname.startsWith("/v2/mcp/") ||
      pathname === "/" ||
      pathname === "/icon.png"
    ) {
      // Normalize trailing slashes and rewrite the /v2/mcp transition alias onto
      // canonical /mcp so POST requests never suffer a 307 redirect.
      let targetPath = pathname;
      if (pathname === "/mcp/" || pathname === "/v2/mcp" || pathname === "/v2/mcp/") {
        targetPath = "/mcp";
      } else if (pathname.startsWith("/v2/mcp/")) {
        targetPath = "/mcp/" + pathname.slice("/v2/mcp/".length);
      }
      const forwarded =
        targetPath !== pathname
          ? new Request(new URL(targetPath + url.search, url.origin).toString(), request)
          : request;
      const rawInstances = Number(env.MCP_CONTAINER_INSTANCES || DEFAULT_CONTAINER_INSTANCES);
      const instances =
        Number.isFinite(rawInstances) && rawInstances >= 1
          ? Math.min(MAX_CONTAINER_INSTANCES, Math.floor(rawInstances))
          : DEFAULT_CONTAINER_INSTANCES;
      const container = await getRandom(env.MCP_CONTAINER, instances);
      return container.fetch(forwarded);
    }
    return new Response("Not found", { status: 404 });
  },
} satisfies ExportedHandler<WorkerSecretsEnv>;
