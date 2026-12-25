import { DomainSyncWorkflow } from "./workflow.ts";
import { countFreeTierStats } from "./db-free.ts";
import { listSources, loadFailedChanges } from "./db.ts";
import { notifySyncFailure, sendTelegramMessage } from "./notify.ts";
import { reconcileSourcesWithKv, readSourceList, writeSourceList } from "./sources-kv.ts";
import { unpackLines } from "./sync-planner.ts";
import { loadConfig, type Env, type WorkflowParams } from "./types.ts";

export { DomainSyncWorkflow };

function jsonResponse(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data, null, 2), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= ab[i] ^ bb[i];
  }
  return diff === 0;
}

function requireAdminAuth(request: Request, env: Env): Response | null {
  const configured = env.ADMIN_TOKEN?.trim();
  if (!configured) {
    return jsonResponse(
      {
        error: "ADMIN_TOKEN secret is not configured. Set it with `wrangler secret put ADMIN_TOKEN`.",
      },
      503,
    );
  }
  const auth = request.headers.get("Authorization") ?? "";
  const expected = `Bearer ${configured}`;
  if (!timingSafeEqual(auth, expected)) {
    return jsonResponse({ error: "Unauthorized" }, 401);
  }
  return null;
}

function parsePagination(url: URL, defaultLimit = 50, maxLimit = 500): { limit: number; offset: number } {
  const rawLimit = Number.parseInt(url.searchParams.get("limit") ?? String(defaultLimit), 10);
  const rawOffset = Number.parseInt(url.searchParams.get("offset") ?? "0", 10);
  const limit = Number.isFinite(rawLimit) ? Math.min(Math.max(1, rawLimit), maxLimit) : defaultLimit;
  const offset = Number.isFinite(rawOffset) ? Math.max(0, rawOffset) : 0;
  return { limit, offset };
}

function isValidHttpUrl(value: string): boolean {
  try {
    const parsed = new URL(value);
    return parsed.protocol === "https:" || parsed.protocol === "http:";
  } catch {
    return false;
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const { pathname } = url;
    const method = request.method.toUpperCase();

    if (method === "GET" && pathname === "/health") {
      return jsonResponse({ ok: true, service: "hana-domain-sync-worker" });
    }

    if (!pathname.startsWith("/api/")) {
      return jsonResponse({ error: "Not Found" }, 404);
    }

    const authError = requireAdminAuth(request, env);
    if (authError) return authError;

    // POST /api/sync — trigger a new workflow instance
    if (method === "POST" && pathname === "/api/sync") {
      let body: Partial<WorkflowParams> = {};
      try {
        const text = await request.text();
        if (text.trim()) body = JSON.parse(text) as Partial<WorkflowParams>;
      } catch {
        return jsonResponse({ error: "Invalid JSON body" }, 400);
      }

      const instance = await env.DOMAIN_SYNC_WORKFLOW.create({
        params: {
          trigger: "api",
          forcePolicySync: Boolean(body.forcePolicySync),
          forceRefreshSources: Boolean(body.forceRefreshSources),
        },
      });
      return jsonResponse({ id: instance.id, status: "queued" }, 202);
    }

    // GET /api/sync/:id — check workflow instance status
    const syncIdMatch = pathname.match(/^\/api\/sync\/([^/]+)$/);
    if (method === "GET" && syncIdMatch) {
      const instance = await env.DOMAIN_SYNC_WORKFLOW.get(decodeURIComponent(syncIdMatch[1]));
      const status = await instance.status();
      return jsonResponse({ id: instance.id, ...status });
    }

    // POST /api/notify/test — send a test alert to the configured Telegram chat
    if (method === "POST" && pathname === "/api/notify/test") {
      const result = await sendTelegramMessage(
        env,
        `✅ Hana Domain Sync test alert\nworker: ${url.hostname}\nat: ${new Date().toISOString()}`,
      );
      return jsonResponse(result, result.ok ? 200 : 502);
    }

    // GET /api/status — overall D1 stats & latest run
    if (method === "GET" && pathname === "/api/status") {
      // Reflect KV edits made in the dashboard before reporting counts.
      await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);
      const config = loadConfig(env);
      const [syncState, failedChanges, latestRun] = await Promise.all([
        env.DB.prepare("SELECT * FROM sync_state WHERE id = 1").first(),
        loadFailedChanges(env.DB),
        env.DB.prepare("SELECT * FROM sync_runs ORDER BY started_at DESC LIMIT 1").first(),
      ]);

      let countsData: Record<string, number>;
      if (config.freeTierMode) {
        countsData = await countFreeTierStats(env.DB);
      } else {
        const counts = await env.DB.batch([
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM sources WHERE enabled = 1"),
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM desired_domains"),
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM malformed_lines"),
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM cf_lists"),
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM cf_list_items"),
          env.DB.prepare("SELECT COUNT(*) AS cnt FROM cf_policies"),
        ]);
        const countAt = (idx: number): number => {
          const res = counts[idx]?.results?.[0] as { cnt?: number } | undefined;
          return res?.cnt ?? 0;
        };
        countsData = {
          enabledSources: countAt(0),
          desiredDomains: countAt(1),
          malformedLines: countAt(2),
          cfLists: countAt(3),
          cfListItems: countAt(4),
          cfPolicies: countAt(5),
        };
      }

      return jsonResponse({
        mode: config.freeTierMode ? "free" : "paid",
        maxManagedLists: config.maxManagedLists,
        listItemLimit: config.listItemLimit,
        syncState,
        failedChanges,
        latestRun,
        counts: countsData,
      });
    }

    // GET /api/sources
    if (method === "GET" && pathname === "/api/sources") {
      await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);
      const sources = await listSources(env.DB, false);
      return jsonResponse({ sources });
    }

    // POST /api/sources — add or update source URL (KV is the source of truth)
    if (method === "POST" && pathname === "/api/sources") {
      let body: { url?: string; enabled?: boolean };
      try {
        body = (await request.json()) as { url?: string; enabled?: boolean };
      } catch {
        return jsonResponse({ error: "Invalid JSON body" }, 400);
      }

      const sourceUrl = (body.url ?? "").trim();
      if (!isValidHttpUrl(sourceUrl)) {
        return jsonResponse({ error: "A valid http(s) URL is required." }, 400);
      }
      const enabled = body.enabled === false ? 0 : 1;

      // Bootstraps KV from D1 on first use, so nothing already configured is lost.
      await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);
      const list = (await readSourceList(env.SOURCES_KV)) ?? [];
      const index = list.findIndex((source) => source.url === sourceUrl);
      if (index >= 0) {
        list[index] = { url: sourceUrl, enabled };
      } else {
        list.push({ url: sourceUrl, enabled });
      }
      await writeSourceList(env.SOURCES_KV, list);
      const summary = await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);

      const row = await env.DB.prepare("SELECT * FROM sources WHERE url = ?1").bind(sourceUrl).first();
      return jsonResponse({ source: row, kv: summary }, 201);
    }

    // DELETE /api/sources/:id — removes the URL from KV and drops its D1 state
    const sourceIdMatch = pathname.match(/^\/api\/sources\/(\d+)$/);
    if (method === "DELETE" && sourceIdMatch) {
      const id = Number.parseInt(sourceIdMatch[1], 10);
      const row = (await env.DB
        .prepare("SELECT id, url FROM sources WHERE id = ?1")
        .bind(id)
        .first()) as { id: number; url: string } | null;
      if (!row) {
        return jsonResponse({ error: `No source with id ${id}.` }, 404);
      }

      await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);
      const list = (await readSourceList(env.SOURCES_KV)) ?? [];
      const next = list.filter((source) => source.url !== row.url);
      await writeSourceList(env.SOURCES_KV, next);
      const summary = await reconcileSourcesWithKv(env.DB, env.SOURCES_KV);

      return jsonResponse({ ok: true, deletedId: id, url: row.url, kv: summary });
    }

    // GET /api/domains?q=...&limit=...&offset=...
    if (method === "GET" && pathname === "/api/domains") {
      const config = loadConfig(env);
      const { limit, offset } = parsePagination(url, 100, 1000);
      const q = (url.searchParams.get("q") ?? "").trim().toLowerCase();

      if (config.freeTierMode) {
        const bucketRows = await env.DB.prepare(
          q
            ? "SELECT domains_text FROM desired_buckets WHERE instr(domains_text, ?1) > 0 ORDER BY bucket ASC"
            : "SELECT domains_text FROM desired_buckets ORDER BY bucket ASC",
        )
          .bind(...(q ? [q] : []))
          .all<{ domains_text: string }>();

        const matched: string[] = [];
        for (const row of bucketRows.results ?? []) {
          for (const d of unpackLines(row.domains_text)) {
            if (!q || d.includes(q)) {
              matched.push(d);
            }
          }
        }
        matched.sort();
        return jsonResponse({
          domains: matched.slice(offset, offset + limit),
          totalMatched: matched.length,
          limit,
          offset,
        });
      }

      const rows = q
        ? await env.DB.prepare(
            "SELECT domain FROM desired_domains WHERE domain LIKE ?1 ORDER BY domain ASC LIMIT ?2 OFFSET ?3",
          )
            .bind(`%${q}%`, limit, offset)
            .all<{ domain: string }>()
        : await env.DB.prepare(
            "SELECT domain FROM desired_domains ORDER BY domain ASC LIMIT ?1 OFFSET ?2",
          )
            .bind(limit, offset)
            .all<{ domain: string }>();

      return jsonResponse({
        domains: (rows.results ?? []).map((r) => r.domain),
        limit,
        offset,
      });
    }

    // GET /api/malformed?limit=...&offset=...
    if (method === "GET" && pathname === "/api/malformed") {
      const { limit, offset } = parsePagination(url, 100, 1000);
      const rows = await env.DB.prepare(
        "SELECT line FROM malformed_lines ORDER BY line ASC LIMIT ?1 OFFSET ?2",
      )
        .bind(limit, offset)
        .all<{ line: string }>();

      return jsonResponse({
        lines: (rows.results ?? []).map((r) => r.line),
        limit,
        offset,
      });
    }

    // GET /api/runs?limit=...
    if (method === "GET" && pathname === "/api/runs") {
      const { limit } = parsePagination(url, 20, 100);
      const rows = await env.DB.prepare(
        "SELECT * FROM sync_runs ORDER BY started_at DESC LIMIT ?1",
      )
        .bind(limit)
        .all();
      return jsonResponse({ runs: rows.results ?? [] });
    }

    return jsonResponse({ error: "Not Found" }, 404);
  },

  /**
   * Cron Triggers (available on Workers Free: 5/account). Workflow-level
   * `schedules` are Paid-only, so the schedule lives here instead: this handler
   * only creates the instance and returns — the 40-minute sync runs inside the
   * Workflow, well past this invocation's 10 ms CPU budget.
   */
  async scheduled(_controller: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(startScheduledSync(env));
  },
} satisfies ExportedHandler<Env>;

async function startScheduledSync(env: Env): Promise<void> {
  try {
    const instance = await env.DOMAIN_SYNC_WORKFLOW.create({
      params: { trigger: "schedule", forcePolicySync: false, forceRefreshSources: false },
    });
    console.log(`[cron] scheduled sync started: ${instance.id}`);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[cron] failed to start scheduled sync: ${message}`);
    // A cron that silently stops firing is exactly what the alert exists for.
    await notifySyncFailure(env, { runId: "cron", phase: "schedule", error: message });
  }
}
