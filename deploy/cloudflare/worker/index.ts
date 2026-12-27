// Worker entrypoint fronting the Spicy Regs MCP v2 container (Cloudflare Containers)
// and providing the internal Cloudflare Workers AI query-embedding endpoint.
//
// Routing:
//   - /v2/mcp (and /v2/mcp/*), /, /icon.png -> co-located FastMCP + SereneDB container
//   - POST /_internal/embed -> shared-secret protected Workers AI (@cf/baai/bge-small-en-v1.5)
//     with 512-char cap and 24h edge Cache API caching (0 AI calls on repeat queries).
import { Container, getContainer } from "@cloudflare/containers";

const EMBED_MODEL = "@cf/baai/bge-small-en-v1.5" as const;
const MAX_EMBED_CHARS = 512;
const EMBED_CACHE_TTL_SECONDS = 86400;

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
}

export class McpContainer extends Container<WorkerSecretsEnv> {
  defaultPort = 8080;
  // Stateless R2-tablespace replica boots in <1s from ~50 KiB catalog metadata,
  // so sleeping after 15m keeps idle cost near zero.
  sleepAfter = "15m";

  constructor(ctx: DurableObjectState<{}>, env: WorkerSecretsEnv) {
    super(ctx, env);
    const vars: Record<string, string> = {
      SPICY_REGS_MCP_PATH: "/v2/mcp",
      SPICY_REGS_SQL_BACKEND: env.SPICY_REGS_SQL_BACKEND || "serenedb",
      SPICY_REGS_DAILY_NEURON_BUDGET: env.SPICY_REGS_DAILY_NEURON_BUDGET || "9000",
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
}

function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.byteLength !== bb.byteLength) {
    return false;
  }
  let diff = 0;
  for (let i = 0; i < ab.byteLength; i++) {
    diff |= ab[i] ^ bb[i];
  }
  return diff === 0;
}

async function sha256Hex(text: string): Promise<string> {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(buf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function handleInternalEmbed(request: Request, env: WorkerSecretsEnv): Promise<Response> {
  if (request.method !== "POST") {
    return new Response("Method not allowed", { status: 405 });
  }
  const expected = env.EMBED_INTERNAL_SECRET;
  const provided = request.headers.get("X-Embed-Token") || "";
  if (!expected || !timingSafeEqual(provided, expected)) {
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
    return new Response(JSON.stringify({ error: "Expected {\"text\": [\"<single query>\"]}" }), {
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

  const cacheKeyHash = await sha256Hex(normalized.toLowerCase());
  const cacheUrl = new URL(`https://embed-cache.internal/${cacheKeyHash}`);
  const cacheKey = new Request(cacheUrl.toString(), { method: "GET" });
  const cache = caches.default;
  const cached = await cache.match(cacheKey);
  if (cached) {
    return new Response(cached.body, {
      status: 200,
      headers: { "Content-Type": "application/json", "X-Embed-Cache": "HIT" },
    });
  }

  const aiResult = await env.AI.run(EMBED_MODEL, { text: [normalized] });
  const payload = JSON.stringify(aiResult);
  const response = new Response(payload, {
    status: 200,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": `public, max-age=${EMBED_CACHE_TTL_SECONDS}`,
      "X-Embed-Cache": "MISS",
    },
  });
  await cache.put(cacheKey, response.clone());
  return response;
}

export default {
  async fetch(request: Request, env: WorkerSecretsEnv): Promise<Response> {
    const { pathname } = new URL(request.url);
    if (pathname === "/_internal/embed") {
      return handleInternalEmbed(request, env);
    }
    if (
      pathname === "/v2/mcp" ||
      pathname.startsWith("/v2/mcp/") ||
      pathname === "/" ||
      pathname === "/icon.png"
    ) {
      return getContainer(env.MCP_CONTAINER).fetch(request);
    }
    return new Response("Not found", { status: 404 });
  },
} satisfies ExportedHandler<WorkerSecretsEnv>;
