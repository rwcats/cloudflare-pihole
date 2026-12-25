/**
 * Source URL list stored in KV (easy to edit/add/delete from the Cloudflare dashboard),
 * while per-source runtime state (etag, content_hash, counts, last_status) stays in D1.
 *
 * KV is the authoring surface; D1 is the runtime surface. `reconcileSourcesWithKv` copies
 * KV's intent into the `sources` table on every run start and on every admin API call.
 */

export interface SourceConfig {
  url: string;
  enabled: 0 | 1;
}

export interface SourceListDocument {
  version: 1;
  sources: SourceConfig[];
}

export interface ReconcileSummary {
  bootstrapped: boolean;
  added: number;
  removed: number;
  updated: number;
  total: number;
}

/** Single key holding the whole list — one JSON document, pretty-printed for hand-editing. */
export const SOURCES_LIST_KEY = "sources:list";

/** Tables whose rows belong to a source and must disappear with it. */
const SOURCE_STATE_TABLES = [
  "source_domains",
  "source_malformed",
  "source_bucket_chunks",
  "source_malformed_chunks",
  "raw_source_chunks",
];

/** D1 allows a bounded number of statements per batch; chunk to stay well under it. */
const MAX_STATEMENTS_PER_BATCH = 50;

interface SourceRowLike {
  id: number;
  url: string;
  enabled: number;
}

function normalizeSource(entry: unknown): SourceConfig | null {
  if (typeof entry === "string") {
    const url = entry.trim();
    return url ? { url, enabled: 1 } : null;
  }
  if (entry !== null && typeof entry === "object") {
    const record = entry as Record<string, unknown>;
    const url = typeof record.url === "string" ? record.url.trim() : "";
    if (!url) return null;
    const rawEnabled = record.enabled;
    const disabled =
      rawEnabled === false || rawEnabled === 0 || rawEnabled === "0" || rawEnabled === "false";
    return { url, enabled: disabled ? 0 : 1 };
  }
  return null;
}

function parseEntries(parsed: unknown): unknown[] | null {
  if (Array.isArray(parsed)) return parsed;
  if (parsed !== null && typeof parsed === "object") {
    const sources = (parsed as Record<string, unknown>).sources;
    if (Array.isArray(sources)) return sources;
  }
  return null;
}

/**
 * Read the authored list from KV.
 * Returns `null` when the key has never been written (caller should bootstrap from D1).
 * Throws on malformed JSON so a hand-edit mistake is surfaced instead of silently ignored.
 */
export async function readSourceList(kv: KVNamespace): Promise<SourceConfig[] | null> {
  const raw = await kv.get(SOURCES_LIST_KEY, "text");
  if (raw === null) return null;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`KV key '${SOURCES_LIST_KEY}' does not contain valid JSON.`);
  }

  const entries = parseEntries(parsed);
  if (entries === null) {
    throw new Error(
      `KV key '${SOURCES_LIST_KEY}' must be an array of { "url": "...", "enabled": true }.`,
    );
  }

  const seen = new Set<string>();
  const list: SourceConfig[] = [];
  for (const entry of entries) {
    const source = normalizeSource(entry);
    if (!source || seen.has(source.url)) continue;
    seen.add(source.url);
    list.push(source);
  }
  return list;
}

export async function writeSourceList(
  kv: KVNamespace,
  sources: readonly SourceConfig[],
): Promise<void> {
  const document: SourceListDocument = { version: 1, sources: [...sources] };
  await kv.put(SOURCES_LIST_KEY, JSON.stringify(document, null, 2));
}

async function runBatched(
  db: D1Database,
  statements: D1PreparedStatement[],
): Promise<void> {
  for (let i = 0; i < statements.length; i += MAX_STATEMENTS_PER_BATCH) {
    await db.batch(statements.slice(i, i + MAX_STATEMENTS_PER_BATCH));
  }
}

/**
 * Make the D1 `sources` table match the KV list.
 * - KV key missing → bootstrap KV from whatever D1 already has (one-time migration path)
 * - URL in KV but not D1 → insert a fresh row (state will be fetched on the next run)
 * - URL in D1 but not KV → delete the row together with all of its state tables
 * - enabled flipped → update in place
 *
 * Returns a summary so callers can log/report what changed. Writes nothing when unchanged,
 * which keeps KV's 1,000 writes/day free-tier budget untouched during steady-state runs.
 */
export async function reconcileSourcesWithKv(
  db: D1Database,
  kv: KVNamespace,
): Promise<ReconcileSummary> {
  const result = await db
    .prepare("SELECT id, url, enabled FROM sources ORDER BY id ASC")
    .all<SourceRowLike>();
  const rows = result.results ?? [];

  const list = await readSourceList(kv);

  if (list === null) {
    await writeSourceList(
      kv,
      rows.map((row) => ({ url: row.url, enabled: row.enabled === 0 ? 0 : 1 })),
    );
    return { bootstrapped: true, added: 0, removed: 0, updated: 0, total: rows.length };
  }

  const existingByUrl = new Map(rows.map((row) => [row.url, row]));
  const wantedUrls = new Set(list.map((source) => source.url));

  const removedRows = rows.filter((row) => !wantedUrls.has(row.url));
  const upserts: SourceConfig[] = [];
  for (const source of list) {
    const existing = existingByUrl.get(source.url);
    if (existing === undefined) {
      upserts.push(source);
    } else if ((existing.enabled === 0 ? 0 : 1) !== source.enabled) {
      upserts.push(source);
    }
  }

  const added = upserts.filter((source) => existingByUrl.has(source.url) === false).length;
  const updated = upserts.length - added;

  if (removedRows.length > 0 || upserts.length > 0) {
    const statements: D1PreparedStatement[] = [];
    for (const row of removedRows) {
      for (const table of SOURCE_STATE_TABLES) {
        statements.push(db.prepare(`DELETE FROM ${table} WHERE source_id = ?1`).bind(row.id));
      }
      statements.push(db.prepare("DELETE FROM sources WHERE id = ?1").bind(row.id));
    }
    for (const source of upserts) {
      statements.push(
        db
          .prepare(
            `INSERT INTO sources (url, enabled, updated_at)
             VALUES (?1, ?2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
             ON CONFLICT(url) DO UPDATE SET
               enabled = excluded.enabled,
               updated_at = excluded.updated_at`,
          )
          .bind(source.url, source.enabled),
      );
    }
    await runBatched(db, statements);
  }

  return {
    bootstrapped: false,
    added,
    removed: removedRows.length,
    updated,
    total: list.length,
  };
}
