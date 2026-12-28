import { classify, type Kind } from "./classify.ts";
import { verdict, type Verdict } from "./verdict.ts";

interface Env {
  DB: D1Database;
  API_KEY: string;
}

const RETENTION_DAYS = 180;
/** Stops a leaked pixel URL from filling the database. */
const MAX_EVENTS_PER_MESSAGE = 300;
/** D1 allows 100 bound parameters per query. */
const MAX_STATUS_IDS = 90;

const ID = /^[A-Za-z0-9_-]{22}$/;
const PIXEL_PATH = /^\/p\/([A-Za-z0-9_-]{22})\/(img|picture|bg)\.png$/;

const TRANSPARENT_PNG = Uint8Array.from(
  atob("iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAYAAAD0In+KAAAAC0lEQVR4nGNggAIAAAkAAftSuKkAAAAASUVORK5CYII="),
  (c) => c.charCodeAt(0),
);

export default {
  async fetch(request, env, ctx): Promise<Response> {
    const url = new URL(request.url);

    const pixel = PIXEL_PATH.exec(url.pathname);
    if (pixel && (request.method === "GET" || request.method === "HEAD")) {
      ctx.waitUntil(
        recordEvent(request, env, pixel[1], pixel[2]).catch((error) =>
          console.error(JSON.stringify({ message: "event not recorded", error: String(error) })),
        ),
      );
      return new Response(TRANSPARENT_PNG, {
        headers: { "content-type": "image/png", "cache-control": "no-store, no-cache, max-age=0" },
      });
    }

    if (!url.pathname.startsWith("/api/")) return new Response("Not found", { status: 404 });
    if (!env.API_KEY) return json({ error: "API_KEY is not configured" }, 500);
    if (!(await authorized(request, env.API_KEY))) return json({ error: "unauthorized" }, 401);
    return api(request, env, url);
  },

  async scheduled(_controller, env): Promise<void> {
    const cutoff = Date.now() - RETENTION_DAYS * 86_400_000;
    await env.DB.prepare("DELETE FROM messages WHERE sent_at < ?").bind(cutoff).run();
  },
} satisfies ExportedHandler<Env>;

async function recordEvent(request: Request, env: Env, id: string, layer: string): Promise<void> {
  const header = (name: string) => (request.headers.get(name) ?? "").slice(0, 400);
  const traits = {
    userAgent: header("user-agent"),
    referer: header("referer"),
    fetchDest: header("sec-fetch-dest"),
    purpose: header("sec-purpose") || header("purpose"),
    asn: typeof request.cf?.asn === "number" ? request.cf.asn : null,
  };
  // The SELECT drops unknown ids and messages that already have too many events.
  // The visitor's IP address is deliberately never stored.
  await env.DB.prepare(
    `INSERT INTO events (message_id, at, layer, kind, user_agent, referer, fetch_dest, asn)
     SELECT id, ?2, ?3, ?4, ?5, ?6, ?7, ?8 FROM messages
     WHERE id = ?1 AND (SELECT COUNT(*) FROM events WHERE message_id = ?1) < ${MAX_EVENTS_PER_MESSAGE}`,
  )
    .bind(id, Date.now(), layer, classify(traits), traits.userAgent, traits.referer, traits.fetchDest, traits.asn)
    .run();
}

async function api(request: Request, env: Env, url: URL): Promise<Response> {
  const route = `${request.method} ${url.pathname}`;

  if (route === "GET /api/ping") {
    await env.DB.prepare("SELECT id FROM messages LIMIT 1").first();
    return json({ ok: true });
  }

  const inspect = /^GET \/api\/events\/([A-Za-z0-9_-]{22})$/.exec(route);
  if (inspect) {
    const { results } = await env.DB.prepare(
      "SELECT at, layer, kind, user_agent, referer, fetch_dest, asn FROM events WHERE message_id = ? ORDER BY at",
    ).bind(inspect[1]).all();
    return json({ events: results });
  }

  if (request.method !== "POST") return json({ error: "not found" }, 404);
  const body = await request.json<Record<string, unknown>>().catch(() => null);
  if (!body || typeof body !== "object") return json({ error: "invalid JSON" }, 400);

  if (url.pathname === "/api/messages") {
    if (!isId(body.id) || !isAgo(body.ago)) return json({ error: "id and ago are required" }, 400);
    await env.DB.prepare("INSERT OR IGNORE INTO messages (id, sent_at) VALUES (?, ?)").bind(body.id, Date.now() - body.ago).run();
    return json({ ok: true });
  }

  if (url.pathname === "/api/self-views") {
    if (!isId(body.id) || !isAgo(body.ago)) return json({ error: "id and ago are required" }, 400);
    await env.DB.prepare("INSERT INTO self_views (message_id, at) SELECT id, ? FROM messages WHERE id = ?")
      .bind(Date.now() - body.ago, body.id).run();
    return json({ ok: true });
  }

  if (url.pathname === "/api/status") {
    const ids = body.ids;
    if (!Array.isArray(ids) || ids.length > MAX_STATUS_IDS || !ids.every(isId)) {
      return json({ error: `ids must be an array of at most ${MAX_STATUS_IDS} ids` }, 400);
    }
    return json({ statuses: ids.length ? await statuses(env, ids) : {} });
  }

  return json({ error: "not found" }, 404);
}

async function statuses(env: Env, ids: string[]): Promise<Record<string, Verdict>> {
  const marks = ids.map(() => "?").join(",");
  const [messages, events, selfViews] = await env.DB.batch([
    env.DB.prepare(`SELECT id, sent_at FROM messages WHERE id IN (${marks})`).bind(...ids),
    env.DB.prepare(`SELECT message_id, at, kind FROM events WHERE message_id IN (${marks})`).bind(...ids),
    env.DB.prepare(`SELECT message_id, at FROM self_views WHERE message_id IN (${marks})`).bind(...ids),
  ]);
  const eventRows = events.results as { message_id: string; at: number; kind: Kind }[];
  const viewRows = selfViews.results as { message_id: string; at: number }[];
  const now = Date.now();
  return Object.fromEntries(
    (messages.results as { id: string; sent_at: number }[]).map(({ id, sent_at }) => [
      id,
      verdict({
        sentAt: sent_at,
        events: eventRows.filter((e) => e.message_id === id),
        selfViews: viewRows.filter((v) => v.message_id === id).map((v) => v.at),
        now,
      }),
    ]),
  );
}

async function authorized(request: Request, key: string): Promise<boolean> {
  const given = (request.headers.get("authorization") ?? "").replace(/^Bearer /, "");
  const digest = (text: string) => crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  const [a, b] = await Promise.all([digest(given), digest(key)]);
  return crypto.subtle.timingSafeEqual(a, b);
}

const isId = (value: unknown): value is string => typeof value === "string" && ID.test(value);
/** Clients send "milliseconds ago", so a wrong clock on their side does not matter. */
const isAgo = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) >= 0;

function json(data: unknown, status = 200): Response {
  return Response.json(data, { status, headers: { "cache-control": "no-store" } });
}
