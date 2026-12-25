import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import {
  readSourceList,
  reconcileSourcesWithKv,
  SOURCES_LIST_KEY,
  writeSourceList,
} from "../src/sources-kv.ts";
import { createKvMock } from "./kv-mock.ts";

interface MockKv {
  kv: KVNamespace;
  store: Map<string, string>;
  puts: () => number;
}

function makeKv(initial: Record<string, string> = {}): MockKv {
  const kv = createKvMock(initial) as unknown as {
    kv?: never;
    __store: Map<string, string>;
    __puts: number;
  };
  return {
    kv: kv as unknown as KVNamespace,
    store: kv.__store,
    puts: () => kv.__puts,
  };
}

function createDb() {
  const sqlite = new DatabaseSync(":memory:");
  const migrationsDir = path.resolve(import.meta.dirname, "../migrations");
  for (const file of fs
    .readdirSync(migrationsDir)
    .filter((f) => f.endsWith(".sql") && !f.includes("_seed_"))
    .sort()) {
    sqlite.exec(fs.readFileSync(path.join(migrationsDir, file), "utf8"));
  }

  const makeStatement = (sql: string, binds: unknown[] = []) => ({
    sql,
    binds,
    bind(...values: unknown[]) {
      return makeStatement(sql, values);
    },
    async first() {
      return (sqlite.prepare(sql).get(...(binds as [])) as Record<string, unknown>) ?? null;
    },
    async all() {
      return { success: true, results: sqlite.prepare(sql).all(...(binds as [])), meta: {} };
    },
    async run() {
      const info = sqlite.prepare(sql).run(...(binds as []));
      return { success: true, results: [], meta: { changes: Number(info.changes) } };
    },
  });

  const db = {
    prepare(sql: string) {
      return makeStatement(sql);
    },
    async batch(statements: D1PreparedStatement[]) {
      const results = [];
      sqlite.exec("BEGIN");
      try {
        for (const statement of statements) {
          const internal = statement as unknown as { sql: string; binds: unknown[] };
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

  return { sqlite, db };
}

function sourceUrls(sqlite: DatabaseSync): string[] {
  return (sqlite.prepare("SELECT url FROM sources ORDER BY id ASC").all() as Array<{ url: string }>)
    .map((row) => row.url);
}

test("reconcile bootstraps KV from D1 when the key has never been written", async () => {
  const { sqlite, db } = createDb();
  sqlite.exec(`INSERT INTO sources (url, enabled) VALUES ('https://a.test/list', 1), ('https://b.test/list', 1)`);
  const { kv, store } = makeKv();

  const summary = await reconcileSourcesWithKv(db, kv);

  assert.equal(summary.bootstrapped, true);
  assert.equal(summary.total, 2);
  assert.ok(store.has(SOURCES_LIST_KEY), "KV key should be written during bootstrap");
  assert.deepEqual(
    (await readSourceList(kv))?.map((s) => s.url),
    ["https://a.test/list", "https://b.test/list"],
  );
  assert.deepEqual(sourceUrls(sqlite), ["https://a.test/list", "https://b.test/list"]);
});

test("a URL added to KV becomes a D1 row on the next reconcile", async () => {
  const { sqlite, db } = createDb();
  sqlite.exec(`INSERT INTO sources (url, enabled) VALUES ('https://a.test/list', 1)`);
  const { kv } = makeKv();

  await reconcileSourcesWithKv(db, kv);
  const list = (await readSourceList(kv)) ?? [];
  await writeSourceList(kv, [...list, { url: "https://c.test/list", enabled: 1 }]);

  const summary = await reconcileSourcesWithKv(db, kv);

  assert.equal(summary.bootstrapped, false);
  assert.equal(summary.added, 1);
  assert.equal(summary.removed, 0);
  assert.deepEqual(sourceUrls(sqlite), ["https://a.test/list", "https://c.test/list"]);
});

test("removing a URL from KV drops its D1 row together with all of its state", async () => {
  const { sqlite, db } = createDb();
  sqlite.exec(
    `INSERT INTO sources (url, enabled) VALUES ('https://a.test/list', 1), ('https://b.test/list', 1)`,
  );
  const rows = sqlite.prepare("SELECT id FROM sources ORDER BY id ASC").all() as Array<{ id: number }>;
  const doomedId = rows[1].id;
  sqlite.exec(
    `INSERT INTO source_domains (source_id, domain) VALUES (${doomedId}, 'x.test');
     INSERT INTO source_malformed (source_id, line) VALUES (${doomedId}, 'junk');
     INSERT INTO source_bucket_chunks (source_id, bucket, chunk_idx, domains_text)
       VALUES (${doomedId}, 0, 0, 'x.test')`,
  );

  const { kv } = makeKv();
  await reconcileSourcesWithKv(db, kv);
  const list = (await readSourceList(kv)) ?? [];
  await writeSourceList(
    kv,
    list.filter((s) => s.url !== "https://b.test/list"),
  );

  const summary = await reconcileSourcesWithKv(db, kv);

  assert.equal(summary.removed, 1);
  assert.deepEqual(sourceUrls(sqlite), ["https://a.test/list"]);
  assert.equal(
    (sqlite.prepare("SELECT COUNT(*) AS c FROM source_domains").get() as { c: number }).c,
    0,
  );
  assert.equal(
    (sqlite.prepare("SELECT COUNT(*) AS c FROM source_malformed").get() as { c: number }).c,
    0,
  );
  assert.equal(
    (sqlite.prepare("SELECT COUNT(*) AS c FROM source_bucket_chunks").get() as { c: number }).c,
    0,
  );
});

test("toggling enabled in KV updates D1 without touching anything else", async () => {
  const { sqlite, db } = createDb();
  sqlite.exec(`INSERT INTO sources (url, enabled) VALUES ('https://a.test/list', 1)`);
  const { kv } = makeKv();

  await reconcileSourcesWithKv(db, kv);
  await writeSourceList(kv, [{ url: "https://a.test/list", enabled: 0 }]);

  const summary = await reconcileSourcesWithKv(db, kv);

  assert.equal(summary.updated, 1);
  assert.equal(summary.added, 0);
  assert.equal(summary.removed, 0);
  const row = sqlite.prepare("SELECT enabled FROM sources").get() as { enabled: number };
  assert.equal(row.enabled, 0);
});

test("an unchanged list writes nothing to KV (free-tier write budget)", async () => {
  const { sqlite, db } = createDb();
  sqlite.exec(`INSERT INTO sources (url, enabled) VALUES ('https://a.test/list', 1)`);
  const { kv, puts } = makeKv();

  await reconcileSourcesWithKv(db, kv);
  const afterBootstrap = puts();

  await reconcileSourcesWithKv(db, kv);
  await reconcileSourcesWithKv(db, kv);

  assert.equal(afterBootstrap, 1, "bootstrap should write exactly once");
  assert.equal(puts(), afterBootstrap, "steady-state reconciles must not write to KV");
  assert.equal(sourceUrls(sqlite).length, 1);
});

test("a hand-edited KV document with a string entry is accepted", async () => {
  const { sqlite, db } = createDb();
  const { kv } = makeKv({
    [SOURCES_LIST_KEY]: JSON.stringify({ version: 1, sources: ["https://plain.test/list"] }),
  });

  const summary = await reconcileSourcesWithKv(db, kv);

  assert.equal(summary.added, 1);
  assert.deepEqual(sourceUrls(sqlite), ["https://plain.test/list"]);
});

test("malformed KV JSON surfaces an error instead of silently syncing nothing", async () => {
  const { db } = createDb();
  const { kv } = makeKv({ [SOURCES_LIST_KEY]: "{ not json" });

  await assert.rejects(() => reconcileSourcesWithKv(db, kv), /does not contain valid JSON/);
});
