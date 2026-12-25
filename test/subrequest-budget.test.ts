import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import {
  CloudflareGatewayClient,
  SubrequestBudgetExhaustedError,
} from "../src/cloudflare-api.ts";
import { runFreeTierDomainSyncWorkflow } from "../src/free-sync-runner.ts";
import type { StepRunner } from "../src/sync-runner.ts";
import { loadConfig, type Env, type GatewayRule, type WorkflowParams } from "../src/types.ts";
import { createKvMock } from "./kv-mock.ts";

test("CloudflareGatewayClient stops at the subrequest budget instead of retrying past it", async () => {
  const config = loadConfig({
    DB: {} as D1Database,
    SOURCES_KV: createKvMock(),
    DOMAIN_SYNC_WORKFLOW: {} as Workflow<WorkflowParams>,
    CF_ACCOUNT_ID: "acc",
    CF_API_TOKEN: "tok",
    API_REQUEST_DELAY_MS: "0",
    LIST_SYNC_REQUEST_DELAY_MS: "0",
  });

  // Every response is a healthy 200: three pages of one item each. Without budget
  // enforcement the client would happily fetch all three; with a budget of 2 it
  // must abort on page 3 before issuing the third subrequest.
  let fetches = 0;
  const fetchImpl: typeof fetch = async () => {
    fetches++;
    const page = fetches;
    return new Response(
      JSON.stringify({
        success: true,
        result: [{ id: `L-${page}` }],
        result_info: { page, per_page: 100, total_count: 3, total_pages: 3 },
      }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  };

  let used = 0;
  const client = new CloudflareGatewayClient(config, fetchImpl, () => {
    if (used >= 2) throw new SubrequestBudgetExhaustedError(used, 2);
    used++;
  });

  const startedAt = Date.now();
  let caught: unknown;
  try {
    await client.listGatewayLists();
  } catch (err) {
    caught = err;
  }

  assert.ok(caught instanceof SubrequestBudgetExhaustedError, `unexpected error: ${String(caught)}`);
  assert.equal((caught as SubrequestBudgetExhaustedError).retryable, false);
  assert.equal(fetches, 2, "must stop issuing subrequests exactly at the budget");
  assert.ok(
    Date.now() - startedAt < 1000,
    "must propagate immediately without transport backoff/retries",
  );
});

test("free-tier runner chains to a fresh instance when the budget runs out mid-phase", async () => {
  const sqlite = new DatabaseSync(":memory:");
  const migrationsDir = path.resolve(import.meta.dirname, "../migrations");
  for (const file of fs
    .readdirSync(migrationsDir)
    .filter((f) => f.endsWith(".sql") && !f.includes("_seed_"))
    .sort()) {
    sqlite.exec(fs.readFileSync(path.join(migrationsDir, file), "utf8"));
  }

  const makeStatement = (sql: string, binds: unknown[] = []): D1PreparedStatement => {
    const obj = {
      sql,
      binds,
      bind(...values: unknown[]) {
        return makeStatement(sql, values);
      },
      async first<T = Record<string, unknown>>() {
        const row = sqlite.prepare(sql).get(...(binds as [])) as T | undefined;
        return row ?? null;
      },
      async all<T = Record<string, unknown>>() {
        const results = sqlite.prepare(sql).all(...(binds as [])) as T[];
        return { success: true, results, meta: {} };
      },
      async run() {
        const info = sqlite.prepare(sql).run(...(binds as []));
        return { success: true, results: [], meta: { changes: Number(info.changes) } };
      },
    };
    return obj as unknown as D1PreparedStatement;
  };

  const db = {
    prepare(sql: string) {
      return makeStatement(sql);
    },
    async batch(statements: D1PreparedStatement[]) {
      const results = [];
      sqlite.exec("BEGIN");
      try {
        for (const s of statements) {
          const internal = s as unknown as { sql: string; binds: unknown[] };
          const info = sqlite.prepare(internal.sql).run(...(internal.binds as []));
          results.push({ success: true, results: [], meta: { changes: Number(info.changes) } });
        }
        sqlite.exec("COMMIT");
      } catch (err) {
        sqlite.exec("ROLLBACK");
        throw err;
      }
      return results;
    },
  } as unknown as D1Database;

  sqlite
    .prepare("INSERT INTO sources (url, enabled) VALUES (?1, 1)")
    .run("https://example.test/a.txt");

  // 250 non-managed lists so /gateway/lists needs 3 pages (per_page=100).
  const lists = new Map<
    string,
    { id: string; name: string; type: string; items: string[]; updated_at: string }
  >();
  for (let i = 1; i <= 250; i++) {
    lists.set(`O-${i}`, {
      id: `O-${i}`,
      name: `Other List ${i}`,
      type: "DOMAIN",
      items: [],
      updated_at: "2026-01-01T00:00:00.000Z",
    });
  }
  const rules = new Map<string, GatewayRule>();
  let listSeq = 1;
  let ruleSeq = 1;

  // First 4 GET /gateway/lists calls are rate limited (Retry-After: 0), so page 1
  // burns 5 attempts and consumes the entire budget of 5 before page 2 starts.
  let listsGetCalls = 0;
  const STORM = 4;
  const BUDGET = 5;

  let instanceFetches = 0;
  const jsonRes = (data: unknown, status = 200) =>
    new Response(JSON.stringify(data), {
      status,
      headers: { "Content-Type": "application/json" },
    });

  const fetchImpl: typeof fetch = async (input, init) => {
    instanceFetches++;
    const urlStr = typeof input === "string" ? input : input.toString();
    const method = (init?.method ?? "GET").toUpperCase();

    if (urlStr.startsWith("https://example.test/")) {
      return new Response("x1.bad.test\nx2.bad.test\nx3.bad.test\n", {
        status: 200,
        headers: { etag: '"v1"' },
      });
    }

    const p = new URL(urlStr).pathname;
    if (method === "GET" && p.endsWith("/gateway/lists")) {
      listsGetCalls++;
      if (listsGetCalls <= STORM) {
        return new Response(null, { status: 429, headers: { "Retry-After": "0" } });
      }
      const page = Number(new URL(urlStr).searchParams.get("page") ?? "1");
      const perPage = Number(new URL(urlStr).searchParams.get("per_page") ?? "100");
      const all = Array.from(lists.values()).map((l) => ({
        id: l.id,
        name: l.name,
        type: l.type,
        count: l.items.length,
        updated_at: l.updated_at,
      }));
      const slice = all.slice((page - 1) * perPage, page * perPage);
      return jsonRes({
        success: true,
        result: slice,
        result_info: {
          page,
          per_page: perPage,
          total_count: all.length,
          total_pages: Math.max(1, Math.ceil(all.length / perPage)),
        },
      });
    }
    if (method === "POST" && p.endsWith("/gateway/lists")) {
      const body = JSON.parse(String(init?.body)) as {
        name: string;
        type: string;
        items: Array<{ value: string }>;
      };
      const id = `L-${listSeq++}`;
      const lst = {
        id,
        name: body.name,
        type: body.type,
        items: body.items.map((i) => i.value),
        updated_at: new Date().toISOString(),
      };
      lists.set(id, lst);
      return jsonRes({
        success: true,
        result: { id, name: lst.name, type: lst.type, count: lst.items.length, updated_at: lst.updated_at },
      });
    }
    const listMatch = p.match(/\/gateway\/lists\/([^/]+)$/);
    if (method === "PATCH" && listMatch) {
      const lst = lists.get(listMatch[1])!;
      const body = JSON.parse(String(init?.body)) as {
        remove?: string[];
        append?: Array<{ value: string }>;
      };
      const set = new Set(lst.items);
      for (const r of body.remove ?? []) set.delete(r);
      for (const a of body.append ?? []) set.add(a.value);
      lst.items = Array.from(set).sort();
      lst.updated_at = new Date().toISOString();
      return jsonRes({ success: true, result: { id: lst.id } });
    }
    if (method === "DELETE" && listMatch) {
      lists.delete(listMatch[1]);
      return jsonRes({ success: true, result: { id: listMatch[1] } });
    }
    if (method === "GET" && p.endsWith("/gateway/rules")) {
      return jsonRes({ success: true, result: Array.from(rules.values()) });
    }    if (method === "POST" && p.endsWith("/gateway/rules")) {
      const body = JSON.parse(String(init?.body)) as Omit<GatewayRule, "id">;
      const rule: GatewayRule = { ...body, id: `R-${ruleSeq++}` };
      rules.set(rule.id, rule);
      return jsonRes({ success: true, result: rule });
    }
    const ruleMatch = p.match(/\/gateway\/rules\/([^/]+)$/);
    if (method === "PUT" && ruleMatch) {
      const body = JSON.parse(String(init?.body)) as Omit<GatewayRule, "id">;
      const rule: GatewayRule = { ...body, id: ruleMatch[1] };
      rules.set(rule.id, rule);
      return jsonRes({ success: true, result: rule });
    }
    if (method === "DELETE" && ruleMatch) {
      rules.delete(ruleMatch[1]);
      return jsonRes({ success: true, result: { id: ruleMatch[1] } });
    }
    throw new Error(`Unexpected fetch: ${method} ${urlStr}`);
  };

  const env: Env = {
    DB: db,
    SOURCES_KV: createKvMock(),
    DOMAIN_SYNC_WORKFLOW: {} as Workflow<WorkflowParams>,
    CF_ACCOUNT_ID: "acc",
    CF_API_TOKEN: "tok",
    FREE_TIER_MODE: "true",
    MAX_MANAGED_LISTS: "300",
    LIST_ITEM_LIMIT: "1000",
    MAX_DOMAIN_COUNT: "300000",
    MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE: String(BUDGET),
    DEDUPE_BUCKETS: "64",
    RAW_CHUNK_BYTES: "131072",
    API_REQUEST_DELAY_MS: "0",
    LIST_SYNC_REQUEST_DELAY_MS: "0",
  };

  const queue: WorkflowParams[] = [{ trigger: "schedule" }];
  const phases: string[] = [];
  let result: Awaited<ReturnType<typeof runFreeTierDomainSyncWorkflow>> | null = null;

  while (queue.length > 0) {
    const p = queue.shift()!;
    phases.push(p.phase ?? "init");
    instanceFetches = 0;
    const step: StepRunner = {
      async do<T>(name: string, configOrFn: unknown, maybeFn?: () => Promise<T>): Promise<T> {
        const fn = (typeof configOrFn === "function" ? configOrFn : maybeFn) as () => Promise<T>;
        try {
          return await fn();
        } catch (err) {
          // Simulate Cloudflare's Workflow engine: an error thrown inside a step
          // is re-created when it crosses the `step.do` boundary. The prototype
          // chain is lost — the object is not even `instanceof Error` — but `name`
          // and `message` survive (this is exactly how the production bug slipped
          // past an `instanceof`-only catch). Re-throw a bare object so the test
          // exercises the structural match the runner needs in production.
          if (err !== null && typeof err === "object") {
            const e = err as { name?: unknown; message?: unknown; stack?: unknown };
            const reCreated: Record<string, unknown> = {
              name: e.name,
              message: e.message,
              stack: e.stack,
            };
            Object.defineProperty(reCreated, "toString", {
              value(this: Record<string, unknown>) {
                return `${String(this.name)}: ${String(this.message)}`;
              },
            });
            throw reCreated;
          }
          throw err;
        }
      },
    };
    result = await runFreeTierDomainSyncWorkflow(env, "budget-run-1", p, step, {
      fetchImpl,
      dispatcher: async (next) => {
        queue.push(next);
      },
    });
    assert.ok(
      instanceFetches <= BUDGET,
      `Instance '${p.phase}' used ${instanceFetches} subrequests (budget ${BUDGET}, Workers hard cap 50)`,
    );
  }

  assert.equal(result?.status, "success", `run failed: ${result && "error" in result ? result.error : ""}`);
  assert.ok(listsGetCalls > STORM, "the rate-limit storm must actually have been hit");
  assert.ok(
    phases.filter((x) => x === "sync_cf_lists_meta").length >= 2,
    `expected a budget-driven chain of sync_cf_lists_meta, got phases: ${phases.join(" -> ")}`,
  );
  assert.ok(
    phases.includes("finalize"),
    `run must reach finalize, got phases: ${phases.join(" -> ")}`,
  );
});
