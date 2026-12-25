import { fnv1aBucket, packLines, unpackLines } from "./sync-planner.ts";
import type { WorkflowPhase } from "./types.ts";

export interface WorkflowJobRow {
  run_id: string;
  phase: WorkflowPhase;
  cursor_json: string;
  chain_depth: number;
  status: string;
  started_at: string;
  updated_at: string;
}

export interface CfListChunkRow {
  list_id: string;
  name: string;
  part_number: number;
  items_text: string;
  item_count: number;
  updated_at: string | null;
  synced_at: string;
}

export interface BucketRow {
  bucket: number;
  domains_text: string;
  domain_count: number;
  content_hash: string;
}

export interface PendingBatchRow {
  id: number;
  run_id: string;
  op: "remove" | "append";
  bucket: number;
  domains_text: string;
  domain_count: number;
  applied: number;
}

function nowIso(): string {
  return new Date().toISOString();
}

export async function upsertWorkflowJob(
  db: D1Database,
  runId: string,
  phase: WorkflowPhase,
  cursor: Record<string, unknown>,
  chainDepth: number,
  status: "running" | "success" | "failed" = "running",
): Promise<void> {
  const ts = nowIso();
  await db
    .prepare(
      `INSERT INTO workflow_jobs (run_id, phase, cursor_json, chain_depth, status, started_at, updated_at)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
       ON CONFLICT(run_id) DO UPDATE SET
         phase = excluded.phase,
         cursor_json = excluded.cursor_json,
         chain_depth = excluded.chain_depth,
         status = excluded.status,
         updated_at = excluded.updated_at`,
    )
    .bind(runId, phase, JSON.stringify(cursor), chainDepth, status, ts)
    .run();
}

export async function getWorkflowJob(db: D1Database, runId: string): Promise<WorkflowJobRow | null> {
  return db
    .prepare("SELECT * FROM workflow_jobs WHERE run_id = ?1")
    .bind(runId)
    .first<WorkflowJobRow>();
}

export function parseJobCursor<T extends Record<string, unknown>>(job: WorkflowJobRow | null): T {
  if (!job?.cursor_json) return {} as T;
  try {
    return JSON.parse(job.cursor_json) as T;
  } catch {
    return {} as T;
  }
}

export async function writeRawSourceChunks(
  db: D1Database,
  runId: string,
  sourceId: number,
  chunks: readonly string[],
): Promise<void> {
  await db
    .prepare("DELETE FROM raw_source_chunks WHERE run_id = ?1 AND source_id = ?2")
    .bind(runId, sourceId)
    .run();

  const stmts = chunks.map((body, idx) =>
    db
      .prepare(
        `INSERT INTO raw_source_chunks (run_id, source_id, chunk_idx, body_text)
         VALUES (?1, ?2, ?3, ?4)`,
      )
      .bind(runId, sourceId, idx, body),
  );
  if (stmts.length > 0) {
    // Batch safely (max ~20 per batch to keep payload tidy)
    for (let i = 0; i < stmts.length; i += 20) {
      await db.batch(stmts.slice(i, i + 20));
    }
  }
}

export async function listRawChunkRefs(
  db: D1Database,
  runId: string,
): Promise<Array<{ source_id: number; chunk_idx: number }>> {
  const res = await db
    .prepare(
      `SELECT source_id, chunk_idx FROM raw_source_chunks
       WHERE run_id = ?1
       ORDER BY source_id ASC, chunk_idx ASC`,
    )
    .bind(runId)
    .all<{ source_id: number; chunk_idx: number }>();
  return res.results ?? [];
}

export async function readRawChunk(
  db: D1Database,
  runId: string,
  sourceId: number,
  chunkIdx: number,
): Promise<string | null> {
  const row = await db
    .prepare(
      `SELECT body_text FROM raw_source_chunks
       WHERE run_id = ?1 AND source_id = ?2 AND chunk_idx = ?3`,
    )
    .bind(runId, sourceId, chunkIdx)
    .first<{ body_text: string }>();
  return row?.body_text ?? null;
}

export async function deleteRawChunk(
  db: D1Database,
  runId: string,
  sourceId: number,
  chunkIdx: number,
): Promise<void> {
  await db
    .prepare(
      `DELETE FROM raw_source_chunks
       WHERE run_id = ?1 AND source_id = ?2 AND chunk_idx = ?3`,
    )
    .bind(runId, sourceId, chunkIdx)
    .run();
}

export async function writeStagingMetaOnly(
  db: D1Database,
  params: {
    runId: string;
    sourceId: number;
    changed: boolean;
    etag: string | null;
    lastModified: string | null;
    contentHash: string | null;
    domainCount: number;
    malformedCount: number;
  },
): Promise<void> {
  await db
    .prepare(
      `INSERT INTO staging_source_meta
         (run_id, source_id, changed, etag, last_modified, content_hash, domain_count, malformed_count, fetched_at)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
       ON CONFLICT(run_id, source_id) DO UPDATE SET
         changed = excluded.changed,
         etag = excluded.etag,
         last_modified = excluded.last_modified,
         content_hash = excluded.content_hash,
         domain_count = excluded.domain_count,
         malformed_count = excluded.malformed_count,
         fetched_at = excluded.fetched_at`,
    )
    .bind(
      params.runId,
      params.sourceId,
      params.changed ? 1 : 0,
      params.etag,
      params.lastModified,
      params.contentHash,
      params.domainCount,
      params.malformedCount,
      nowIso(),
    )
    .run();
}

export async function writeParsedChunkBuckets(
  db: D1Database,
  runId: string,
  sourceId: number,
  chunkIdx: number,
  buckets: Map<number, string[]>,
  malformedLines: readonly string[],
): Promise<void> {
  const stmts: D1PreparedStatement[] = [];
  for (const [bucket, domains] of buckets.entries()) {
    if (domains.length === 0) continue;
    stmts.push(
      db
        .prepare(
          `INSERT INTO staging_bucket_chunks (run_id, source_id, bucket, chunk_idx, domains_text)
           VALUES (?1, ?2, ?3, ?4, ?5)
           ON CONFLICT(run_id, source_id, bucket, chunk_idx) DO UPDATE SET
             domains_text = excluded.domains_text`,
        )
        .bind(runId, sourceId, bucket, chunkIdx, packLines(domains)),
    );
  }
  if (malformedLines.length > 0) {
    stmts.push(
      db
        .prepare(
          `INSERT INTO staging_malformed_chunks (run_id, source_id, chunk_idx, lines_text)
           VALUES (?1, ?2, ?3, ?4)
           ON CONFLICT(run_id, source_id, chunk_idx) DO UPDATE SET
             lines_text = excluded.lines_text`,
        )
        .bind(runId, sourceId, chunkIdx, packLines(malformedLines)),
    );
  }

  for (let i = 0; i < stmts.length; i += 40) {
    await db.batch(stmts.slice(i, i + 40));
  }
}

export async function clearFreeStagingForRun(db: D1Database, runId: string): Promise<void> {
  await db.batch([
    db.prepare("DELETE FROM raw_source_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_bucket_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_malformed_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_source_meta WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM pending_domain_batches WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM mirror_deltas WHERE run_id = ?1").bind(runId),
  ]);
}

export async function commitFreeStagedSources(db: D1Database, runId: string): Promise<number> {
  const metas = await db
    .prepare("SELECT * FROM staging_source_meta WHERE run_id = ?1 ORDER BY source_id ASC")
    .bind(runId)
    .all<{
      source_id: number;
      changed: number;
      etag: string | null;
      last_modified: string | null;
      content_hash: string | null;
      domain_count: number;
      malformed_count: number;
      fetched_at: string;
    }>();

  let changedCount = 0;
  for (const meta of metas.results ?? []) {
    if (meta.changed === 1) {
      changedCount++;
      await db.batch([
        db.prepare("DELETE FROM source_bucket_chunks WHERE source_id = ?1").bind(meta.source_id),
        db
          .prepare(
            `INSERT INTO source_bucket_chunks (source_id, bucket, chunk_idx, domains_text)
             SELECT source_id, bucket, chunk_idx, domains_text
             FROM staging_bucket_chunks
             WHERE run_id = ?1 AND source_id = ?2`,
          )
          .bind(runId, meta.source_id),
        db.prepare("DELETE FROM source_malformed_chunks WHERE source_id = ?1").bind(meta.source_id),
        db
          .prepare(
            `INSERT INTO source_malformed_chunks (source_id, chunk_idx, lines_text)
             SELECT source_id, chunk_idx, lines_text
             FROM staging_malformed_chunks
             WHERE run_id = ?1 AND source_id = ?2`,
          )
          .bind(runId, meta.source_id),
        db
          .prepare(
            `UPDATE sources
             SET etag = ?1, last_modified = ?2, content_hash = ?3,
                 domain_count = ?4, malformed_count = ?5,
                 last_fetched_at = ?6, last_status = 'ok', last_error = NULL, updated_at = ?6
             WHERE id = ?7`,
          )
          .bind(
            meta.etag,
            meta.last_modified,
            meta.content_hash,
            meta.domain_count,
            meta.malformed_count,
            meta.fetched_at,
            meta.source_id,
          ),
      ]);
    } else {
      await db
        .prepare(
          `UPDATE sources
           SET last_fetched_at = ?1, last_status = 'ok', last_error = NULL, updated_at = ?1
           WHERE id = ?2`,
        )
        .bind(meta.fetched_at, meta.source_id)
        .run();
    }
  }

  await db.batch([
    db.prepare("DELETE FROM raw_source_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_bucket_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_malformed_chunks WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_source_meta WHERE run_id = ?1").bind(runId),
  ]);

  return changedCount;
}

export async function getCommittedMalformedLinesFromChunks(db: D1Database): Promise<string[]> {
  const res = await db
    .prepare(
      `SELECT smc.lines_text
       FROM source_malformed_chunks smc
       INNER JOIN sources s ON s.id = smc.source_id
       WHERE s.enabled = 1`,
    )
    .all<{ lines_text: string }>();

  const unique = new Set<string>();
  for (const row of res.results ?? []) {
    for (const line of unpackLines(row.lines_text)) {
      unique.add(line);
    }
  }
  return Array.from(unique).sort();
}

export async function getSourceBucketDomains(db: D1Database, bucket: number): Promise<string[]> {
  const res = await db
    .prepare(
      `SELECT sbc.domains_text
       FROM source_bucket_chunks sbc
       INNER JOIN sources s ON s.id = sbc.source_id
       WHERE s.enabled = 1 AND sbc.bucket = ?1`,
    )
    .bind(bucket)
    .all<{ domains_text: string }>();

  const out: string[] = [];
  for (const row of res.results ?? []) {
    for (const d of unpackLines(row.domains_text)) {
      out.push(d);
    }
  }
  return out;
}

export async function getDesiredBucket(db: D1Database, bucket: number): Promise<BucketRow | null> {
  return db
    .prepare("SELECT * FROM desired_buckets WHERE bucket = ?1")
    .bind(bucket)
    .first<BucketRow>();
}

export async function getAppliedBucket(db: D1Database, bucket: number): Promise<BucketRow | null> {
  return db
    .prepare("SELECT * FROM applied_buckets WHERE bucket = ?1")
    .bind(bucket)
    .first<BucketRow>();
}

export async function upsertDesiredBucket(
  db: D1Database,
  bucket: number,
  sortedDomains: readonly string[],
  contentHash: string,
): Promise<void> {
  await db
    .prepare(
      `INSERT INTO desired_buckets (bucket, domains_text, domain_count, content_hash)
       VALUES (?1, ?2, ?3, ?4)
       ON CONFLICT(bucket) DO UPDATE SET
         domains_text = excluded.domains_text,
         domain_count = excluded.domain_count,
         content_hash = excluded.content_hash`,
    )
    .bind(bucket, packLines(sortedDomains), sortedDomains.length, contentHash)
    .run();
}

export async function queuePendingDomainBatches(
  db: D1Database,
  runId: string,
  op: "remove" | "append",
  bucket: number,
  domains: readonly string[],
  batchSize = 1000,
): Promise<void> {
  const stmts: D1PreparedStatement[] = [];
  for (let i = 0; i < domains.length; i += batchSize) {
    const slice = domains.slice(i, i + batchSize);
    stmts.push(
      db
        .prepare(
          `INSERT INTO pending_domain_batches (run_id, op, bucket, domains_text, domain_count, applied)
           VALUES (?1, ?2, ?3, ?4, ?5, 0)`,
        )
        .bind(runId, op, bucket, packLines(slice), slice.length),
    );
  }
  for (let i = 0; i < stmts.length; i += 40) {
    await db.batch(stmts.slice(i, i + 40));
  }
}

export async function getNextPendingBatch(
  db: D1Database,
  runId: string,
  op: "remove" | "append",
): Promise<PendingBatchRow | null> {
  return db
    .prepare(
      `SELECT * FROM pending_domain_batches
       WHERE run_id = ?1 AND applied = 0 AND op = ?2
       ORDER BY id ASC
       LIMIT 1`,
    )
    .bind(runId, op)
    .first<PendingBatchRow>();
}

export async function updatePendingBatch(
  db: D1Database,
  id: number,
  remainingDomains: readonly string[],
): Promise<void> {
  if (remainingDomains.length === 0) {
    await db
      .prepare("UPDATE pending_domain_batches SET domains_text = '', domain_count = 0, applied = 1 WHERE id = ?1")
      .bind(id)
      .run();
  } else {
    await db
      .prepare("UPDATE pending_domain_batches SET domains_text = ?1, domain_count = ?2 WHERE id = ?3")
      .bind(packLines(remainingDomains), remainingDomains.length, id)
      .run();
  }
}

export async function sumDesiredBucketCount(db: D1Database): Promise<number> {
  const row = await db
    .prepare("SELECT COALESCE(SUM(domain_count), 0) AS cnt FROM desired_buckets")
    .first<{ cnt: number }>();
  return row?.cnt ?? 0;
}

export async function listCfListChunksMeta(
  db: D1Database,
): Promise<Array<Omit<CfListChunkRow, "items_text">>> {
  const res = await db
    .prepare(
      `SELECT list_id, name, part_number, item_count, updated_at, synced_at
       FROM cf_list_chunks
       ORDER BY part_number ASC`,
    )
    .all<Omit<CfListChunkRow, "items_text">>();
  return res.results ?? [];
}

export async function upsertCfListChunk(db: D1Database, row: CfListChunkRow): Promise<void> {
  await db
    .prepare(
      `INSERT INTO cf_list_chunks (list_id, name, part_number, items_text, item_count, updated_at, synced_at)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
       ON CONFLICT(list_id) DO UPDATE SET
         name = excluded.name,
         part_number = excluded.part_number,
         items_text = excluded.items_text,
         item_count = excluded.item_count,
         updated_at = excluded.updated_at,
         synced_at = excluded.synced_at`,
    )
    .bind(
      row.list_id,
      row.name,
      row.part_number,
      row.items_text,
      row.item_count,
      row.updated_at,
      row.synced_at,
    )
    .run();
}

export async function pruneMissingCfListChunks(
  db: D1Database,
  validIds: readonly string[],
  limit = Number.POSITIVE_INFINITY,
): Promise<{ pruned: Array<{ list_id: string; items_text: string }>; remaining: number }> {
  const existing = await listCfListChunksMeta(db);
  const validSet = new Set(validIds);
  const stale = existing.filter((r) => !validSet.has(r.list_id));
  if (stale.length === 0) return { pruned: [], remaining: 0 };

  // Bounded per call: each pruned list costs unpacking + bucketing its ~1,000 domains,
  // so a bulk prune (e.g. lowering MAX_MANAGED_LISTS) chains instead of blowing the
  // 10 ms CPU budget of a single step.
  const batch = stale.slice(0, limit);
  const pruned: Array<{ list_id: string; items_text: string }> = [];
  for (let i = 0; i < batch.length; i += 20) {
    const ids = batch.slice(i, i + 20).map((r) => r.list_id);
    const placeholders = ids.map((_, n) => `?${n + 1}`).join(",");
    const res = await db
      .prepare(`SELECT list_id, items_text FROM cf_list_chunks WHERE list_id IN (${placeholders})`)
      .bind(...ids)
      .all<{ list_id: string; items_text: string }>();
    const rows = res.results ?? [];
    pruned.push(...rows);
    await db.batch(
      rows.map((row) => db.prepare("DELETE FROM cf_list_chunks WHERE list_id = ?1").bind(row.list_id)),
    );
  }
  return { pruned, remaining: stale.length - batch.length };
}

export async function findCfListWithFreeSlot(
  db: D1Database,
  listItemLimit: number,
): Promise<CfListChunkRow | null> {
  return db
    .prepare(
      `SELECT * FROM cf_list_chunks
       WHERE item_count < ?1
       ORDER BY part_number ASC
       LIMIT 1`,
    )
    .bind(listItemLimit)
    .first<CfListChunkRow>();
}

export async function findCfListChunksContainingAny(
  db: D1Database,
  domains: readonly string[],
): Promise<CfListChunkRow[]> {
  if (domains.length === 0) return [];
  const matchedById = new Map<string, CfListChunkRow>();
  // Query in chunks of 30 domains using SQLite instr() so JS doesn't scan 300 lists unnecessarily
  for (let i = 0; i < domains.length; i += 30) {
    const slice = domains.slice(i, i + 30);
    const clauses = slice.map((_, idx) => `instr(items_text, ?${idx + 1}) > 0`).join(" OR ");
    const res = await db
      .prepare(`SELECT * FROM cf_list_chunks WHERE ${clauses} ORDER BY part_number ASC`)
      .bind(...slice)
      .all<CfListChunkRow>();
    for (const row of res.results ?? []) {
      matchedById.set(row.list_id, row);
    }
  }
  return Array.from(matchedById.values()).sort((a, b) => a.part_number - b.part_number);
}

export async function commitAppliedBucketsFromDesired(db: D1Database): Promise<void> {
  await db.batch([
    db.prepare("DELETE FROM applied_buckets"),
    db.prepare(
      `INSERT INTO applied_buckets (bucket, domains_text, domain_count, content_hash)
       SELECT bucket, domains_text, domain_count, content_hash FROM desired_buckets`,
    ),
  ]);
}

export async function upsertAppliedBucket(
  db: D1Database,
  bucket: number,
  sortedDomains: readonly string[],
  contentHash: string,
): Promise<void> {
  await db
    .prepare(
      `INSERT INTO applied_buckets (bucket, domains_text, domain_count, content_hash)
       VALUES (?1, ?2, ?3, ?4)
       ON CONFLICT(bucket) DO UPDATE SET
         domains_text = excluded.domains_text,
         domain_count = excluded.domain_count,
         content_hash = excluded.content_hash`,
    )
    .bind(bucket, packLines(sortedDomains), sortedDomains.length, contentHash)
    .run();
}

/**
 * Records the difference between two snapshots of one Gateway list, partitioned into
 * dedupe buckets so `reconcile_applied` can fold each bucket into `applied_buckets`
 * with a single row rewrite.
 *
 * The ON CONFLICT replace (rather than append) makes a retried Workflow step safe:
 * a retry recomputes the same delta from the same previous snapshot.
 */
export async function queueMirrorDeltas(
  db: D1Database,
  runId: string,
  listId: string,
  bucketCount: number,
  added: readonly string[],
  dropped: readonly string[],
): Promise<void> {
  const groups = new Map<string, string[]>();
  const collect = (op: "add" | "drop", domains: readonly string[]) => {
    for (const domain of domains) {
      const key = `${fnv1aBucket(domain, bucketCount)}:${op}`;
      const existing = groups.get(key);
      if (existing) existing.push(domain);
      else groups.set(key, [domain]);
    }
  };
  collect("drop", dropped);
  collect("add", added);
  if (groups.size === 0) return;

  const stmts: D1PreparedStatement[] = [];
  for (const [key, domains] of groups) {
    const sep = key.lastIndexOf(":");
    stmts.push(
      db
        .prepare(
          `INSERT INTO mirror_deltas (run_id, list_id, bucket, op, domains_text, domain_count)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6)
           ON CONFLICT(run_id, list_id, bucket, op) DO UPDATE SET
             domains_text = excluded.domains_text,
             domain_count = excluded.domain_count`,
        )
        .bind(runId, listId, Number(key.slice(0, sep)), key.slice(sep + 1), packLines(domains), domains.length),
    );
  }
  for (let i = 0; i < stmts.length; i += 40) {
    await db.batch(stmts.slice(i, i + 40));
  }
}

/** Buckets still holding unreconciled mirror deltas, strictly above `afterBucket`. */
export async function listMirrorDeltaBucketsAfter(
  db: D1Database,
  runId: string,
  afterBucket: number,
): Promise<number[]> {
  const res = await db
    .prepare(
      `SELECT DISTINCT bucket FROM mirror_deltas
       WHERE run_id = ?1 AND bucket > ?2
       ORDER BY bucket ASC`,
    )
    .bind(runId, afterBucket)
    .all<{ bucket: number }>();
  return (res.results ?? []).map((r) => r.bucket);
}

/** Everything a single bucket still owes to `applied_buckets`. */
export async function takeMirrorDeltas(
  db: D1Database,
  runId: string,
  bucket: number,
): Promise<{ dropped: string[]; added: string[] }> {
  const res = await db
    .prepare(`SELECT op, domains_text FROM mirror_deltas WHERE run_id = ?1 AND bucket = ?2`)
    .bind(runId, bucket)
    .all<{ op: string; domains_text: string }>();

  const dropped: string[] = [];
  const added: string[] = [];
  for (const row of res.results ?? []) {
    const target = row.op === "drop" ? dropped : added;
    for (const domain of unpackLines(row.domains_text)) target.push(domain);
  }
  return { dropped, added };
}

export async function deleteMirrorDeltas(db: D1Database, runId: string, bucket: number): Promise<void> {
  await db
    .prepare("DELETE FROM mirror_deltas WHERE run_id = ?1 AND bucket = ?2")
    .bind(runId, bucket)
    .run();
}

/** Leftovers from a crashed run must never leak into the next one. */
export async function clearAllMirrorDeltas(db: D1Database): Promise<void> {
  await db.prepare("DELETE FROM mirror_deltas").run();
}

export async function countFreeTierStats(db: D1Database): Promise<{
  enabledSources: number;
  desiredDomains: number;
  malformedLines: number;
  cfLists: number;
  cfListItems: number;
  cfPolicies: number;
}> {
  const counts = await db.batch([
    db.prepare("SELECT COUNT(*) AS cnt FROM sources WHERE enabled = 1"),
    db.prepare("SELECT COALESCE(SUM(domain_count), 0) AS cnt FROM desired_buckets"),
    db.prepare("SELECT COUNT(*) AS cnt FROM malformed_lines"),
    db.prepare("SELECT COUNT(*) AS cnt FROM cf_list_chunks"),
    db.prepare("SELECT COALESCE(SUM(item_count), 0) AS cnt FROM cf_list_chunks"),
    db.prepare("SELECT COUNT(*) AS cnt FROM cf_policies"),
  ]);
  const at = (idx: number): number => {
    const res = counts[idx]?.results?.[0] as { cnt?: number } | undefined;
    return res?.cnt ?? 0;
  };
  return {
    enabledSources: at(0),
    desiredDomains: at(1),
    malformedLines: at(2),
    cfLists: at(3),
    cfListItems: at(4),
    cfPolicies: at(5),
  };
}
