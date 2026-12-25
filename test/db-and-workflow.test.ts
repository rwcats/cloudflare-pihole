import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { runDomainSyncWorkflow, type StepRunner } from "../src/sync-runner.ts";
import type { Env, GatewayRule } from "../src/types.ts";
import { createKvMock } from "./kv-mock.ts";

/**
 * D1-compatible wrapper around Node 24's built-in `node:sqlite`,
 * enforcing D1's 100 bound parameter limit and 100 KB SQL statement limit.
 */
function createD1Mock(sqlite: DatabaseSync): D1Database {
  const assertD1Limits = (sql: string, binds: unknown[]) => {
    const byteLen = Buffer.byteLength(sql, "utf8");
    assert.ok(byteLen <= 100_000, `SQL exceeded D1 100KB limit: ${byteLen} bytes`);
    assert.ok(binds.length <= 100, `Bound params exceeded D1 100 limit: ${binds.length}`);
  };

  const makeStatement = (sql: string, binds: unknown[] = []): D1PreparedStatement => {
    const stmtObj = {
      sql,
      binds,
      bind(...values: unknown[]) {
        return makeStatement(sql, values);
      },
      async first<T = Record<string, unknown>>() {
        assertD1Limits(sql, binds);
        const stmt = sqlite.prepare(sql);
        const row = stmt.get(...(binds as [])) as T | undefined;
        return row ?? null;
      },
      async all<T = Record<string, unknown>>() {
        assertD1Limits(sql, binds);
        const stmt = sqlite.prepare(sql);
        const results = stmt.all(...(binds as [])) as T[];
        return { success: true, results, meta: {} };
      },
      async run() {
        assertD1Limits(sql, binds);
        const stmt = sqlite.prepare(sql);
        const info = stmt.run(...(binds as []));
        return { success: true, results: [], meta: { changes: Number(info.changes) } };
      },
    };
    return stmtObj as unknown as D1PreparedStatement;
  };

  return {
    prepare(sql: string) {
      return makeStatement(sql);
    },
    async batch(statements: D1PreparedStatement[]) {
      const results = [];
      sqlite.exec("BEGIN");
      try {
        for (const s of statements) {
          const internal = s as unknown as { sql: string; binds: unknown[] };
          assertD1Limits(internal.sql, internal.binds);
          const trimmed = internal.sql.trimStart().toUpperCase();
          const prepared = sqlite.prepare(internal.sql);
          if (trimmed.startsWith("SELECT")) {
            results.push({ success: true, results: prepared.all(...(internal.binds as [])), meta: {} });
          } else {
            const info = prepared.run(...(internal.binds as []));
            results.push({ success: true, results: [], meta: { changes: Number(info.changes) } });
          }
        }
        sqlite.exec("COMMIT");
      } catch (err) {
        sqlite.exec("ROLLBACK");
        throw err;
      }
      return results as D1Result[];
    },
  } as unknown as D1Database;
}

interface MockCfList {
  id: string;
  name: string;
  type: string;
  items: string[];
  updated_at: string;
}

function createHarness() {
  const sqlite = new DatabaseSync(":memory:");
  const initSql = fs.readFileSync(
    path.resolve(import.meta.dirname, "../migrations/0001_init.sql"),
    "utf8",
  );
  sqlite.exec(initSql);

  const db = createD1Mock(sqlite);

  const lists = new Map<string, MockCfList>();
  const rules = new Map<string, GatewayRule>();
  let listSeq = 1;
  let ruleSeq = 1;
  let cfPatchCalls = 0;

  const sources = new Map<string, { status: number; body: string; etag?: string }>([
    [
      "https://example.test/hosts.txt",
      {
        status: 200,
        etag: '"v1"',
        body: [
          "0.0.0.0 a.com b.com",
          "0.0.0.0 c.com",
          "0.0.0.0 allowed.com",
          "||ad-*.track.com^",
        ].join("\n"),
      },
    ],
    [
      "https://example.test/allow.txt",
      {
        status: 200,
        etag: '"a1"',
        body: [
          "@@||allowed.com^|",
          "@@||ok-*.safe.com^",
        ].join("\n"),
      },
    ],
    [
      "https://example.test/block.txt",
      {
        status: 200,
        etag: '"b1"',
        body: ["d.com", "e.com"].join("\n"),
      },
    ],
  ]);

  sqlite
    .prepare("INSERT INTO sources (url, enabled) VALUES (?1, 1), (?2, 1), (?3, 1)")
    .run(
      "https://example.test/hosts.txt",
      "https://example.test/allow.txt",
      "https://example.test/block.txt",
    );

  // Add a manual rule with precedence 500 to verify precedence offset
  rules.set("manual-1", {
    id: "manual-1",
    name: "User Custom Rule",
    action: "allow",
    enabled: true,
    traffic: 'any(dns.domains[*] in {"corp.internal"})',
    precedence: 500,
  });

  const jsonRes = (data: unknown, status = 200) =>
    new Response(JSON.stringify(data), {
      status,
      headers: { "Content-Type": "application/json" },
    });

  const fetchImpl: typeof fetch = async (input, init) => {
    const urlStr = typeof input === "string" ? input : input.toString();
    const method = (init?.method ?? "GET").toUpperCase();

    // Source fetches
    if (sources.has(urlStr)) {
      const src = sources.get(urlStr)!;
      const headers = new Headers(init?.headers);
      if (src.status === 200 && src.etag && headers.get("If-None-Match") === src.etag) {
        return new Response(null, { status: 304 });
      }
      if (src.status !== 200) {
        return new Response("Upstream error", { status: src.status, statusText: "Server Error" });
      }
      return new Response(src.body, {
        status: 200,
        headers: src.etag ? { etag: src.etag } : undefined,
      });
    }

    const parsed = new URL(urlStr);
    const p = parsed.pathname;

    // GET /gateway/lists
    if (method === "GET" && p.endsWith("/gateway/lists")) {
      const arr = Array.from(lists.values()).map((l) => ({
        id: l.id,
        name: l.name,
        type: l.type,
        count: l.items.length,
        updated_at: l.updated_at,
      }));
      return jsonRes({
        success: true,
        result: arr,
        result_info: { page: 1, per_page: 100, total_count: arr.length, total_pages: 1 },
      });
    }

    // POST /gateway/lists
    if (method === "POST" && p.endsWith("/gateway/lists")) {
      const body = JSON.parse(String(init?.body)) as {
        name: string;
        type: string;
        items: Array<{ value: string }>;
      };
      const id = `list-${listSeq++}`;
      const created: MockCfList = {
        id,
        name: body.name,
        type: body.type,
        items: body.items.map((i) => i.value),
        updated_at: new Date().toISOString(),
      };
      lists.set(id, created);
      return jsonRes({
        success: true,
        result: { id, name: created.name, type: created.type, count: created.items.length, updated_at: created.updated_at },
      });
    }

    // GET /gateway/lists/:id/items
    const itemsMatch = p.match(/\/gateway\/lists\/([^/]+)\/items$/);
    if (method === "GET" && itemsMatch) {
      const lst = lists.get(itemsMatch[1]);
      if (!lst) return jsonRes({ success: false, result: null }, 404);
      const items = lst.items.map((value) => ({ value }));
      return jsonRes({
        success: true,
        result: items,
        result_info: { page: 1, per_page: 1000, total_count: items.length, total_pages: 1 },
      });
    }

    // PATCH /gateway/lists/:id
    const listMatch = p.match(/\/gateway\/lists\/([^/]+)$/);
    if (method === "PATCH" && listMatch) {
      cfPatchCalls++;
      const lst = lists.get(listMatch[1]);
      if (!lst) return jsonRes({ success: false, result: null }, 404);
      const body = JSON.parse(String(init?.body)) as {
        remove?: string[];
        append?: Array<{ value: string }>;
      };
      const set = new Set(lst.items);
      for (const rem of body.remove ?? []) set.delete(rem);
      for (const app of body.append ?? []) set.add(app.value);
      lst.items = Array.from(set).sort();
      lst.updated_at = new Date().toISOString();
      return jsonRes({ success: true, result: { id: lst.id } });
    }

    // DELETE /gateway/lists/:id
    if (method === "DELETE" && listMatch) {
      const id = listMatch[1];
      // Verify master rule does not still reference the deleted list
      for (const r of rules.values()) {
        if ((r.traffic ?? "").includes(`$${id}`)) {
          return jsonRes({ success: false, errors: [{ message: "List is used in a policy" }] }, 400);
        }
      }
      lists.delete(id);
      return jsonRes({ success: true, result: { id } });
    }

    // GET /gateway/rules
    if (method === "GET" && p.endsWith("/gateway/rules")) {
      return jsonRes({ success: true, result: Array.from(rules.values()) });
    }

    // POST /gateway/rules
    if (method === "POST" && p.endsWith("/gateway/rules")) {
      const body = JSON.parse(String(init?.body)) as Omit<GatewayRule, "id">;
      const id = `rule-${ruleSeq++}`;
      const rule: GatewayRule = { ...body, id };
      rules.set(id, rule);
      return jsonRes({ success: true, result: rule });
    }

    // PUT /gateway/rules/:id
    const ruleMatch = p.match(/\/gateway\/rules\/([^/]+)$/);
    if (method === "PUT" && ruleMatch) {
      const body = JSON.parse(String(init?.body)) as Omit<GatewayRule, "id">;
      const rule: GatewayRule = { ...body, id: ruleMatch[1] };
      rules.set(rule.id, rule);
      return jsonRes({ success: true, result: rule });
    }

    // DELETE /gateway/rules/:id
    if (method === "DELETE" && ruleMatch) {
      rules.delete(ruleMatch[1]);
      return jsonRes({ success: true, result: { id: ruleMatch[1] } });
    }

    throw new Error(`Unexpected fetch: ${method} ${urlStr}`);
  };

  const stepResults = new Map<string, number>();
  const step: StepRunner = {
    async do<T>(name: string, configOrFn: unknown, maybeFn?: () => Promise<T>): Promise<T> {
      const fn = (typeof configOrFn === "function" ? configOrFn : maybeFn) as () => Promise<T>;
      const res = await fn();
      const serialized = JSON.stringify(res ?? null);
      const byteSize = Buffer.byteLength(serialized, "utf8");
      assert.ok(byteSize < 1_048_576, `Step '${name}' result exceeded 1 MiB: ${byteSize} bytes`);
      stepResults.set(name, byteSize);
      return res;
    },
  };

  const env: Env = {
    DB: db,
    SOURCES_KV: createKvMock(),
    DOMAIN_SYNC_WORKFLOW: {} as Workflow<Record<string, unknown>>,
    CF_ACCOUNT_ID: "test-account",
    CF_API_TOKEN: "test-token",
    LIST_ITEM_LIMIT: "2",
    API_REQUEST_DELAY_MS: "0",
    LIST_SYNC_REQUEST_DELAY_MS: "0",
  };

  return {
    sqlite,
    env,
    lists,
    rules,
    sources,
    fetchImpl,
    step,
    getCfPatchCalls: () => cfPatchCalls,
    resetCfPatchCalls: () => {
      cfPatchCalls = 0;
    },
  };
}

test("end-to-end workflow: initial sync, 304 cache hit, shrink + delete empty list, and failure abort", async () => {
  const h = createHarness();

  // 1) Initial sync: desired domains = {a.com, b.com, c.com, d.com, e.com} (allowed.com removed!)
  //    LIST_ITEM_LIMIT = 2 -> splits across 3 Gateway lists!
  const run1 = await runDomainSyncWorkflow(
    h.env,
    "run-1",
    { trigger: "manual" },
    h.step,
    { fetchImpl: h.fetchImpl },
  );
  assert.equal(run1.status, "success");
  assert.equal(run1.sourcesChanged, 3);
  assert.equal(run1.desiredCount, 5);
  assert.equal(run1.managedLists, 3);
  assert.equal(h.lists.size, 3);

  const allCloudflareDomains = Array.from(h.lists.values())
    .flatMap((l) => l.items)
    .sort();
  assert.deepEqual(allCloudflareDomains, ["a.com", "b.com", "c.com", "d.com", "e.com"]);

  // Verify policies and precedence offset (> 500 from manual rule!)
  const ruleList = Array.from(h.rules.values());
  const allowDomainRule = ruleList.find((r) => r.name.startsWith("Hana's Whitelist Domain Allow Rule"));
  const allowRegexRule = ruleList.find((r) => r.name.startsWith("Hana's Whitelist Regex Allow Rule"));
  const blockRegexRule = ruleList.find((r) => r.name.startsWith("Hana's Regex Block Rule"));
  const masterRule = ruleList.find((r) => r.name === "Hana's Master Block Rule");

  assert.ok(allowDomainRule?.traffic?.includes('"allowed.com"'));
  assert.ok(allowRegexRule?.traffic?.includes("ok\\-.*\\.safe\\.com"));
  assert.ok(blockRegexRule?.traffic?.includes("ad\\-.*\\.track\\.com"));
  assert.equal(allowDomainRule?.precedence, 501);
  assert.equal(allowRegexRule?.precedence, 601);
  assert.equal(blockRegexRule?.precedence, 1001);
  assert.equal(masterRule?.precedence, 1400);
  // Temp test rules must all be cleaned up
  assert.equal(ruleList.some((r) => r.name.startsWith("Test_")), false);

  // 2) Second run with identical ETag -> 304 Not Modified, zero source changes & zero PATCH calls!
  h.resetCfPatchCalls();
  const run2 = await runDomainSyncWorkflow(
    h.env,
    "run-2",
    { trigger: "schedule" },
    h.step,
    { fetchImpl: h.fetchImpl },
  );
  assert.equal(run2.status, "success");
  assert.equal(run2.sourcesChanged, 0);
  assert.equal(run2.domainsAdded, 0);
  assert.equal(run2.domainsRemoved, 0);
  assert.equal(h.getCfPatchCalls(), 0);

  // 3) Shrink blocklist to 2 domains -> empties 2 lists, updates master rule BEFORE deleting them!
  h.sources.set("https://example.test/hosts.txt", {
    status: 200,
    etag: '"v2"',
    body: "0.0.0.0 a.com\n||ad-*.track.com^",
  });
  h.sources.set("https://example.test/block.txt", {
    status: 200,
    etag: '"b2"',
    body: "z.com",
  });
  const run3 = await runDomainSyncWorkflow(
    h.env,
    "run-3",
    { trigger: "api" },
    h.step,
    { fetchImpl: h.fetchImpl },
  );
  assert.equal(run3.status, "success");
  assert.equal(run3.desiredCount, 2);
  assert.equal(h.lists.size, 1);
  assert.deepEqual(Array.from(h.lists.values())[0].items, ["a.com", "z.com"]);

  // 4) Failed source fetch -> abort cleanly without altering D1 desired_domains or Cloudflare lists!
  h.sources.set("https://example.test/block.txt", {
    status: 500,
    body: "",
  });
  const run4 = await runDomainSyncWorkflow(
    h.env,
    "run-4",
    { trigger: "schedule" },
    h.step,
    { fetchImpl: h.fetchImpl },
  );
  assert.equal(run4.status, "failed");
  assert.deepEqual(Array.from(h.lists.values())[0].items, ["a.com", "z.com"]);
  const desiredCountAfterFail = h.sqlite
    .prepare("SELECT COUNT(*) AS cnt FROM desired_domains")
    .get() as { cnt: number };
  assert.equal(desiredCountAfterFail.cnt, 2);
  const stagingLeft = h.sqlite
    .prepare("SELECT COUNT(*) AS cnt FROM staging_source_domains")
    .get() as { cnt: number };
  assert.equal(stagingLeft.cnt, 0);
});

test("0002_seed_sources.sql matches listurl.txt and bulk D1 staging handles 10k domains cleanly", async () => {
  const sqlite = new DatabaseSync(":memory:");
  const initSql = fs.readFileSync(
    path.resolve(import.meta.dirname, "../migrations/0001_init.sql"),
    "utf8",
  );
  const seedSql = fs.readFileSync(
    path.resolve(import.meta.dirname, "../migrations/0002_seed_sources.sql"),
    "utf8",
  );
  sqlite.exec(initSql);
  sqlite.exec(seedSql);

  const listUrlLines = fs
    .readFileSync(path.resolve(import.meta.dirname, "fixtures/listurl.txt"), "utf8")
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l && !l.startsWith("#"));
  const seeded = sqlite.prepare("SELECT url FROM sources ORDER BY id ASC").all() as Array<{ url: string }>;
  assert.deepEqual(
    seeded.map((r) => r.url),
    listUrlLines,
  );

  // Bulk insert 10,000 domains through our exact D1 layer (enforces 100 params / 100 KB limits)
  const db = createD1Mock(sqlite);
  const { stageSourceResult, commitStagedSources, rebuildDesiredDomains } = await import("../src/db.ts");
  const manyDomains = Array.from({ length: 10_000 }, (_, i) => `ad-${i}.example.test`);
  await stageSourceResult(db, {
    runId: "bulk-test",
    sourceId: 1,
    changed: true,
    etag: null,
    lastModified: null,
    contentHash: "hash-bulk",
    domains: manyDomains,
    malformedLines: [],
    domainCount: manyDomains.length,
    malformedCount: 0,
  });
  const changed = await commitStagedSources(db, "bulk-test");
  assert.equal(changed, 1);
  const rebuilt = await rebuildDesiredDomains(db, ["ad-0.example.test"]);
  assert.equal(rebuilt.desiredCount, 9_999);
  assert.equal(rebuilt.conflictsRemoved, 1);
});
