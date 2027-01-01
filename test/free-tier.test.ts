import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { runFreeTierDomainSyncWorkflow } from "../src/free-sync-runner.ts";
import {
  diffSortedDomains,
  fnv1aBucket,
  splitTextAtNewlineChunks,
  SubrequestBudget,
} from "../src/sync-planner.ts";
import type { StepRunner } from "../src/sync-runner.ts";
import type { Env, GatewayRule, WorkflowParams } from "../src/types.ts";
import { createKvMock } from "./kv-mock.ts";

function createMeteredD1(sqlite: DatabaseSync) {
  let rowsWritten = 0;
  let rowsRead = 0;

  const assertD1Limits = (sql: string, binds: unknown[]) => {
    assert.ok(Buffer.byteLength(sql, "utf8") <= 100_000, "SQL > 100KB");
    assert.ok(binds.length <= 100, "binds > 100");
  };

  const makeStmt = (sql: string, binds: unknown[] = []): D1PreparedStatement => {
    const obj = {
      sql,
      binds,
      bind(...values: unknown[]) {
        return makeStmt(sql, values);
      },
      async first<T = Record<string, unknown>>() {
        assertD1Limits(sql, binds);
        const row = sqlite.prepare(sql).get(...(binds as [])) as T | undefined;
        rowsRead += row ? 1 : 0;
        return row ?? null;
      },
      async all<T = Record<string, unknown>>() {
        assertD1Limits(sql, binds);
        const results = sqlite.prepare(sql).all(...(binds as [])) as T[];
        rowsRead += results.length;
        return { success: true, results, meta: {} };
      },
      async run() {
        assertD1Limits(sql, binds);
        const info = sqlite.prepare(sql).run(...(binds as []));
        rowsWritten += Number(info.changes);
        return { success: true, results: [], meta: { changes: Number(info.changes) } };
      },
    };
    return obj as unknown as D1PreparedStatement;
  };

  const db = {
    prepare(sql: string) {
      return makeStmt(sql);
    },
    async batch(statements: D1PreparedStatement[]) {
      const out = [];
      sqlite.exec("BEGIN");
      try {
        for (const s of statements) {
          const inner = s as unknown as { sql: string; binds: unknown[] };
          assertD1Limits(inner.sql, inner.binds);
          const isSelect = inner.sql.trimStart().toUpperCase().startsWith("SELECT");
          const prepared = sqlite.prepare(inner.sql);
          if (isSelect) {
            const results = prepared.all(...(inner.binds as []));
            rowsRead += results.length;
            out.push({ success: true, results, meta: {} });
          } else {
            const info = prepared.run(...(inner.binds as []));
            rowsWritten += Number(info.changes);
            out.push({ success: true, results: [], meta: { changes: Number(info.changes) } });
          }
        }
        sqlite.exec("COMMIT");
      } catch (err) {
        sqlite.exec("ROLLBACK");
        throw err;
      }
      return out as D1Result[];
    },
  } as unknown as D1Database;

  return {
    db,
    getRowsWritten: () => rowsWritten,
    getRowsRead: () => rowsRead,
    resetMeters: () => {
      rowsWritten = 0;
      rowsRead = 0;
    },
  };
}

test("bucketing, newline chunking, sorted diff, and subrequest budget helpers", () => {
  const b1 = fnv1aBucket("ads.example.com", 64);
  assert.equal(b1, fnv1aBucket("ads.example.com", 64));
  assert.ok(b1 >= 0 && b1 < 64);

  const text = "alpha.com\nbeta.com\ngamma.com\ndelta.com\n";
  const chunks = splitTextAtNewlineChunks(text, 12);
  assert.equal(chunks.join(""), text);
  for (const c of chunks) {
    assert.ok(c.endsWith("\n"), `Chunk must end on newline boundary: ${JSON.stringify(c)}`);
  }

  const diff = diffSortedDomains(["a.com", "c.com", "d.com"], ["a.com", "b.com", "d.com", "e.com"]);
  assert.deepEqual(diff.toAdd, ["c.com"]);
  assert.deepEqual(diff.toRemove, ["b.com", "e.com"]);

  const budget = new SubrequestBudget(35);
  budget.consume(30);
  assert.equal(budget.hasCapacity(5), true);
  assert.equal(budget.hasCapacity(6), false);
});

test("Free-tier chained workflow manages 300 lists while staying under 50 subrequests/instance and D1 Free write limits", async () => {
  const sqlite = new DatabaseSync(":memory:");
  const migrationsDir = path.resolve(import.meta.dirname, "../migrations");
  for (const file of fs
    .readdirSync(migrationsDir)
    .filter((f) => f.endsWith(".sql") && !f.includes("_seed_"))
    .sort()) {
    sqlite.exec(fs.readFileSync(path.join(migrationsDir, file), "utf8"));
  }

  const metered = createMeteredD1(sqlite);

  // Build 3,000 unique domains (with LIST_ITEM_LIMIT = 10 -> EXACTLY 300 Gateway lists!)
  const all3000 = Array.from({ length: 3000 }, (_, i) => `d${String(i).padStart(4, "0")}.bad.test`);
  const sources = new Map<string, { status: number; body: string; etag: string }>([
    [
      "https://example.test/big.txt",
      {
        status: 200,
        etag: '"v1"',
        body: [...all3000, "allowed.bad.test", "||ad-*.track.test^"].join("\n"),
      },
    ],
    [
      "https://example.test/allow.txt",
      {
        status: 200,
        etag: '"a1"',
        body: "@@||allowed.bad.test^|\n@@||ok-*.safe.test^",
      },
    ],
  ]);

  sqlite
    .prepare("INSERT INTO sources (url, enabled) VALUES (?1, 1), (?2, 1)")
    .run("https://example.test/big.txt", "https://example.test/allow.txt");

  interface CfList {
    id: string;
    name: string;
    type: string;
    items: string[];
    updated_at: string;
  }
  const lists = new Map<string, CfList>();
  const rules = new Map<string, GatewayRule>();
  let listSeq = 1;
  let ruleSeq = 1;
  let patchCalls = 0;
  // When set, the mock applies the PATCH to its own state and *then* returns 400 —
  // exactly what a Workflow step dying between a successful Cloudflare PATCH and the
  // D1 mirror write looks like, leaving the mirror one item behind Cloudflare.
  let failNextPatch = false;

  let instanceFetches = 0;
  let maxInstanceFetches = 0;
  let totalSteps = 0;

  const jsonRes = (data: unknown, status = 200) =>
    new Response(JSON.stringify(data), {
      status,
      headers: { "Content-Type": "application/json" },
    });

  const fetchImpl: typeof fetch = async (input, init) => {
    instanceFetches++;
    const urlStr = typeof input === "string" ? input : input.toString();
    const method = (init?.method ?? "GET").toUpperCase();

    if (sources.has(urlStr)) {
      const src = sources.get(urlStr)!;
      const headers = new Headers(init?.headers);
      if (src.status === 200 && headers.get("If-None-Match") === src.etag) {
        return new Response(null, { status: 304 });
      }
      if (src.status !== 200) return new Response("err", { status: src.status });
      return new Response(src.body, { status: 200, headers: { etag: src.etag } });
    }

    const p = new URL(urlStr).pathname;
    if (method === "GET" && p.endsWith("/gateway/lists")) {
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
      const body = JSON.parse(String(init?.body)) as { name: string; type: string; items: Array<{ value: string }> };
      const id = `L-${listSeq++}`;
      const lst: CfList = {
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
    const itemsMatch = p.match(/\/gateway\/lists\/([^/]+)\/items$/);
    if (method === "GET" && itemsMatch) {
      const lst = lists.get(itemsMatch[1])!;
      return jsonRes({
        success: true,
        result: lst.items.map((value) => ({ value })),
        result_info: { page: 1, per_page: 1000, total_count: lst.items.length, total_pages: 1 },
      });
    }
    const listMatch = p.match(/\/gateway\/lists\/([^/]+)$/);
    if (method === "PATCH" && listMatch) {
      patchCalls++;
      const lst = lists.get(listMatch[1])!;
      const body = JSON.parse(String(init?.body)) as { remove?: string[]; append?: Array<{ value: string }> };
      const set = new Set(lst.items);
      for (const r of body.remove ?? []) set.delete(r);
      for (const a of body.append ?? []) set.add(a.value);
      lst.items = Array.from(set).sort();
      lst.updated_at = new Date().toISOString();
      if (failNextPatch) {
        failNextPatch = false;
        return jsonRes(
          { success: false, errors: [{ code: 0, message: "simulated lost response" }] },
          400,
        );
      }
      return jsonRes({ success: true, result: { id: lst.id } });
    }
    if (method === "DELETE" && listMatch) {
      lists.delete(listMatch[1]);
      return jsonRes({ success: true, result: { id: listMatch[1] } });
    }
    if (method === "GET" && p.endsWith("/gateway/rules")) {
      return jsonRes({ success: true, result: Array.from(rules.values()) });
    }
    if (method === "POST" && p.endsWith("/gateway/rules")) {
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
    DB: metered.db,
    SOURCES_KV: createKvMock(),
    DOMAIN_SYNC_WORKFLOW: {} as Workflow<WorkflowParams>,
    CF_ACCOUNT_ID: "acc",
    CF_API_TOKEN: "tok",
    FREE_TIER_MODE: "true",
    MAX_MANAGED_LISTS: "300",
    LIST_ITEM_LIMIT: "10",
    MAX_DOMAIN_COUNT: "300000",
    MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE: "35",
    DEDUPE_BUCKETS: "64",
    RAW_CHUNK_BYTES: "131072",
    API_REQUEST_DELAY_MS: "0",
    LIST_SYNC_REQUEST_DELAY_MS: "0",
  };

  const runFullChain = async (initialParams: WorkflowParams, runId: string) => {
    const queue: WorkflowParams[] = [initialParams];
    let lastResult = null;
    while (queue.length > 0) {
      const p = queue.shift()!;
      instanceFetches = 0;
      const step: StepRunner = {
        async do<T>(name: string, configOrFn: unknown, maybeFn?: () => Promise<T>): Promise<T> {
          totalSteps++;
          const fn = (typeof configOrFn === "function" ? configOrFn : maybeFn) as () => Promise<T>;
          const out = await fn();
          assert.ok(
            Buffer.byteLength(JSON.stringify(out ?? null), "utf8") < 1_048_576,
            `Step '${name}' exceeded 1 MiB`,
          );
          return out;
        },
      };
      lastResult = await runFreeTierDomainSyncWorkflow(env, runId, p, step, {
        fetchImpl,
        dispatcher: async (next) => {
          queue.push(next);
        },
      });
      if (instanceFetches > maxInstanceFetches) {
        maxInstanceFetches = instanceFetches;
      }
      assert.ok(
        instanceFetches <= 35,
        `Instance ${p.phase} used ${instanceFetches} external subrequests (must be <= 35, Free cap is 50)`,
      );
    }
    return lastResult!;
  };

  // 1) Initial bootstrap -> EXACTLY 300 lists, 3,000 domains!
  const run1 = await runFullChain({ trigger: "schedule" }, "free-run-1");
  assert.equal(run1.status, "success");
  assert.equal(lists.size, 300, `Expected 300 lists, got ${lists.size}`);
  const actualDomains = Array.from(lists.values()).flatMap((l) => l.items).sort();
  assert.equal(actualDomains.length, 3000);
  assert.deepEqual(actualDomains, all3000);
  assert.ok(maxInstanceFetches <= 35, `Max external fetches/instance was ${maxInstanceFetches}`);
  assert.ok(totalSteps < 3000, `Total steps ${totalSteps} exceeded Free 3,000/day`);
  // Row writes must be drastically below 100,000/day Free limit
  assert.ok(
    metered.getRowsWritten() < 10_000,
    `Expected <10k D1 row writes for 300-list bootstrap, got ${metered.getRowsWritten()}`,
  );

  // Verify Master rule references all 300 lists & whitelist rule removed conflict
  const master = Array.from(rules.values()).find((r) => r.name === "Master Block Rule");
  assert.ok(master?.traffic?.split(" or ").length === 300);
  const wlRule = Array.from(rules.values()).find((r) => r.name.startsWith("Whitelist Domain Allow Rule"));
  assert.ok(wlRule?.traffic?.includes('"allowed.bad.test"'));

  // 2) Second run with identical ETag (304) -> 0 PATCH calls!
  patchCalls = 0;
  metered.resetMeters();
  const run2 = await runFullChain({ trigger: "schedule" }, "free-run-2");
  assert.equal(run2.status, "success");
  assert.equal(run2.sourcesChanged, 0);
  assert.equal(patchCalls, 0);

  // 2b) Regression (observed in production on 2027-01-01): a transient upstream
  //     failure — a GitHub raw 404, a timeout — sets last_status = "error" while the
  //     cached etag stays valid. The next run then receives 304, which means "your
  //     copy is current" and must count as unchanged. Gating that on last_status made
  //     every subsequent cron abort with "Failed to fetch N source(s)" until upstream
  //     content happened to change, i.e. one blip bricked the sync indefinitely.
  sqlite
    .prepare("UPDATE sources SET last_status = 'error', last_error = 'HTTP 404 Not Found'")
    .run();

  const runAfterError = await runFullChain({ trigger: "schedule" }, "free-run-after-error");
  assert.equal(runAfterError.status, "success", runAfterError.error ?? "");
  assert.equal(runAfterError.sourcesChanged, 0, "a 304 must not count as a changed source");

  const stillErrored = sqlite
    .prepare("SELECT COUNT(*) AS n FROM sources WHERE last_status <> 'ok'")
    .get() as { n: number };
  assert.equal(stillErrored.n, 0, "a 304 must clear the sticky error status on commit");

  // 2c) Regression (observed in production on 2027-01-01): a step died between a
  //     successful Cloudflare PATCH and the D1 mirror write, so Cloudflare held one
  //     more item than the mirror. The next append then computed a free slot Cloudflare
  //     no longer had, the PATCH came back 400, and every later cron failed the same way.
  //     The runner must re-read the list from Cloudflare and recover.
  const victim = Array.from(lists.values())[0];
  const lost = victim.items[0];

  // Cloudflare loses the domain…
  victim.items = victim.items.filter((d) => d !== lost);
  // …and so does the mirror. item_count must still equal Cloudflare's count, otherwise
  // phase 7's cacheHit check repairs the row before apply_ops ever runs.
  sqlite
    .prepare("UPDATE cf_list_chunks SET items_text = ?, item_count = ? WHERE list_id = ?")
    .run(victim.items.join("\n"), victim.items.length, victim.id);
  // …and applied_buckets must stop claiming it, or build_buckets queues no append at all.
  // content_hash must change too: the diff is skipped when it still matches desired's.
  const lostBucket = fnv1aBucket(lost, 64);
  const appliedRow = sqlite
    .prepare("SELECT domains_text FROM applied_buckets WHERE bucket = ?")
    .get(lostBucket) as { domains_text: string };
  const appliedRest = appliedRow.domains_text.split("\n").filter((d) => d && d !== lost);
  sqlite
    .prepare(
      "UPDATE applied_buckets SET domains_text = ?, domain_count = ?, content_hash = ? WHERE bucket = ?",
    )
    .run(appliedRest.join("\n"), appliedRest.length, "stale-after-simulated-drift", lostBucket);

  failNextPatch = true;
  const runAfterDrift = await runFullChain({ trigger: "api" }, "free-run-after-drift");
  assert.equal(runAfterDrift.status, "success", runAfterDrift.error ?? "");
  assert.equal(failNextPatch, false, "the simulated lost response must have been consumed");
  assert.ok(victim.items.includes(lost), "the lost domain must be back in Cloudflare");
  assert.equal(victim.items.length, 10, "Cloudflare must be back to a full list");

  const repaired = sqlite
    .prepare("SELECT item_count, items_text FROM cf_list_chunks WHERE list_id = ?")
    .get(victim.id) as { item_count: number; items_text: string };
  assert.equal(repaired.item_count, 10, "the D1 mirror must be re-read from Cloudflare");
  assert.ok(
    repaired.items_text.split("\n").includes(lost),
    "the repaired mirror must contain the lost domain",
  );

  // 3) Dashboard hand edits must converge back to D1 (the CF -> D1 half).
  //    Without mirror reconciliation both edits would stick forever: applied_buckets
  //    still claims the deleted domain is enforced and knows nothing about the extra one.
  patchCalls = 0;
  const handEdited = Array.from(lists.values()).find((l) => l.items.length > 0)!;
  const stolen = handEdited.items[0];
  const survivor = handEdited.items[1];
  handEdited.items = handEdited.items.filter((d) => d !== stolen);
  handEdited.items = [...handEdited.items, "intruder.bad.test"].sort();
  // count happens to stay at 10, so updated_at is what must betray the edit.
  handEdited.updated_at = new Date(Date.now() + 1_000).toISOString();

  const runHandEdit = await runFullChain({ trigger: "api" }, "free-run-hand-edit");
  assert.equal(runHandEdit.status, "success");
  assert.ok(patchCalls > 0, "hand edits must produce corrective PATCH calls");

  const converged = Array.from(lists.values()).flatMap((l) => l.items);
  assert.ok(
    converged.includes(stolen),
    `${stolen} was deleted on the Dashboard and must be re-added by the next run`,
  );
  assert.ok(
    !converged.includes("intruder.bad.test"),
    "a domain added on the Dashboard must be removed again",
  );
  assert.ok(converged.includes(survivor), "untouched domains must survive");
  assert.equal(converged.length, 3000, `expected 3,000 domains, got ${converged.length}`);
  assert.equal(lists.size, 300, "no extra list may be created while a slot frees up");

  // 4) A list deleted on the Dashboard must come back. Its domains are otherwise lost
  //    forever: applied_buckets still claims they are enforced, so build_buckets never
  //    queues an append for them. This also covers routing to reconcile_applied when
  //    no list needed fetching — pruning alone leaves deltas behind.
  patchCalls = 0;
  const doomed = Array.from(lists.values())[0];
  const rescued = [...doomed.items];
  assert.equal(rescued.length, 10, "fixture list must be full");
  lists.delete(doomed.id);

  const runDeletedList = await runFullChain({ trigger: "api" }, "free-run-deleted-list");
  assert.equal(runDeletedList.status, "success");

  const afterDelete = Array.from(lists.values()).flatMap((l) => l.items);
  for (const domain of rescued) {
    assert.ok(afterDelete.includes(domain), `${domain} belonged to a deleted list and must be restored`);
  }
  assert.equal(afterDelete.length, 3000, `expected 3,000 domains, got ${afterDelete.length}`);
  assert.equal(lists.size, 300, "the deleted list must be recreated");

  // 5) Overflow test: adding 3,001st domain exceeds 300 x 10 -> aborts cleanly keeping 300 lists!
  sources.set("https://example.test/big.txt", {
    status: 200,
    etag: '"v2"',
    body: [...all3000, "overflow.bad.test", "allowed.bad.test"].join("\n"),
  });
  const run3 = await runFullChain({ trigger: "api" }, "free-run-3");
  assert.equal(run3.status, "failed");
  assert.match(run3.error ?? "", /3000|300 lists/);
  assert.equal(lists.size, 300);
});
