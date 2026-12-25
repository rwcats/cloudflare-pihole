import { normalizeFailedChanges } from "./sync-planner.ts";
import type {
  CfListRow,
  CfPolicyRow,
  FailedChanges,
  SourceRow,
} from "./types.ts";

// D1 enforces max 100 bound parameters per statement and 100 KB SQL statement length.
// Using ?1, ?2 parameter reuse for fixed columns lets us insert 90 rows per statement safely.
const ROWS_PER_STATEMENT = 90;
const STATEMENTS_PER_BATCH = 50;

function nowIso(): string {
  return new Date().toISOString();
}

function chunk<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    out.push(items.slice(i, i + size));
  }
  return out;
}

async function execInBatches(db: D1Database, statements: D1PreparedStatement[]): Promise<void> {
  for (const group of chunk(statements, STATEMENTS_PER_BATCH)) {
    if (group.length > 0) {
      await db.batch(group);
    }
  }
}

export async function logSync(
  db: D1Database,
  runId: string,
  level: "INFO" | "WARN" | "ERROR",
  message: string,
): Promise<void> {
  await db
    .prepare("INSERT INTO sync_logs (run_id, level, message, created_at) VALUES (?1, ?2, ?3, ?4)")
    .bind(runId, level, message.slice(0, 4000), nowIso())
    .run();
}

export async function createSyncRun(
  db: D1Database,
  runId: string,
  trigger: string,
  forcePolicySync: boolean,
  sourcesTotal: number,
): Promise<void> {
  await db
    .prepare(
      `INSERT INTO sync_runs (id, trigger, status, force_policy_sync, sources_total, started_at)
       VALUES (?1, ?2, 'running', ?3, ?4, ?5)`,
    )
    .bind(runId, trigger, forcePolicySync ? 1 : 0, sourcesTotal, nowIso())
    .run();
}

export interface SyncRunUpdate {
  status?: "running" | "success" | "failed";
  force_policy_sync?: boolean;
  sources_total?: number;
  sources_changed?: number;
  desired_count?: number;
  malformed_count?: number;
  whitelist_domain_count?: number;
  whitelist_regex_count?: number;
  block_regex_count?: number;
  conflicts_removed?: number;
  domains_added?: number;
  domains_removed?: number;
  managed_lists?: number;
  error?: string | null;
  finished?: boolean;
}

export async function updateSyncRun(
  db: D1Database,
  runId: string,
  patch: SyncRunUpdate,
): Promise<void> {
  const sets: string[] = [];
  const binds: unknown[] = [];
  let idx = 1;

  const push = (col: string, val: unknown) => {
    sets.push(`${col} = ?${idx++}`);
    binds.push(val);
  };

  if (patch.status !== undefined) push("status", patch.status);
  if (patch.force_policy_sync !== undefined) push("force_policy_sync", patch.force_policy_sync ? 1 : 0);
  if (patch.sources_total !== undefined) push("sources_total", patch.sources_total);
  if (patch.sources_changed !== undefined) push("sources_changed", patch.sources_changed);
  if (patch.desired_count !== undefined) push("desired_count", patch.desired_count);
  if (patch.malformed_count !== undefined) push("malformed_count", patch.malformed_count);
  if (patch.whitelist_domain_count !== undefined) push("whitelist_domain_count", patch.whitelist_domain_count);
  if (patch.whitelist_regex_count !== undefined) push("whitelist_regex_count", patch.whitelist_regex_count);
  if (patch.block_regex_count !== undefined) push("block_regex_count", patch.block_regex_count);
  if (patch.conflicts_removed !== undefined) push("conflicts_removed", patch.conflicts_removed);
  if (patch.domains_added !== undefined) push("domains_added", patch.domains_added);
  if (patch.domains_removed !== undefined) push("domains_removed", patch.domains_removed);
  if (patch.managed_lists !== undefined) push("managed_lists", patch.managed_lists);
  if (patch.error !== undefined) push("error", patch.error);
  if (patch.finished) push("finished_at", nowIso());

  if (sets.length === 0) return;
  binds.push(runId);
  await db
    .prepare(`UPDATE sync_runs SET ${sets.join(", ")} WHERE id = ?${idx}`)
    .bind(...binds)
    .run();
}

export async function getSyncRunsLeft(db: D1Database, defaultMaxRuns: number): Promise<number> {
  const row = await db
    .prepare("SELECT sync_runs_left FROM sync_state WHERE id = 1")
    .first<{ sync_runs_left: number }>();
  if (!row || typeof row.sync_runs_left !== "number" || !Number.isFinite(row.sync_runs_left)) {
    await db
      .prepare(
        `INSERT INTO sync_state (id, sync_runs_left, updated_at) VALUES (1, ?1, ?2)
         ON CONFLICT(id) DO UPDATE SET sync_runs_left = excluded.sync_runs_left, updated_at = excluded.updated_at`,
      )
      .bind(defaultMaxRuns, nowIso())
      .run();
    return defaultMaxRuns;
  }
  return row.sync_runs_left;
}

export async function updateSyncState(
  db: D1Database,
  syncRunsLeft: number,
  extra?: { lastSuccessAt?: string; lastRunId?: string; sourcesChangedAt?: string },
): Promise<void> {
  const ts = nowIso();
  await db
    .prepare(
      `INSERT INTO sync_state (id, sync_runs_left, last_success_at, last_run_id, sources_changed_at, updated_at)
       VALUES (1, ?1, ?2, ?3, ?4, ?5)
       ON CONFLICT(id) DO UPDATE SET
         sync_runs_left = excluded.sync_runs_left,
         last_success_at = COALESCE(excluded.last_success_at, sync_state.last_success_at),
         last_run_id = COALESCE(excluded.last_run_id, sync_state.last_run_id),
         sources_changed_at = COALESCE(excluded.sources_changed_at, sync_state.sources_changed_at),
         updated_at = excluded.updated_at`,
    )
    .bind(
      syncRunsLeft,
      extra?.lastSuccessAt ?? null,
      extra?.lastRunId ?? null,
      extra?.sourcesChangedAt ?? null,
      ts,
    )
    .run();
}

export async function loadFailedChanges(db: D1Database): Promise<FailedChanges> {
  const row = await db
    .prepare("SELECT domains_json, regex_json, errors_json, state_uncertain FROM failed_changes WHERE id = 1")
    .first<{
      domains_json: string;
      regex_json: string;
      errors_json: string;
      state_uncertain: number;
    }>();

  if (!row) {
    return { domains: [], regex: [], errors: [], state_uncertain: false };
  }

  const safeParseArray = (raw: string): string[] => {
    try {
      const parsed = JSON.parse(raw);
      return Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === "string") : [];
    } catch {
      return [];
    }
  };

  return normalizeFailedChanges({
    domains: safeParseArray(row.domains_json),
    regex: safeParseArray(row.regex_json),
    errors: safeParseArray(row.errors_json),
    state_uncertain: Boolean(row.state_uncertain),
  });
}

export async function saveFailedChanges(db: D1Database, data: FailedChanges): Promise<void> {
  const normalized = normalizeFailedChanges(data);
  await db
    .prepare(
      `INSERT INTO failed_changes (id, domains_json, regex_json, errors_json, state_uncertain, updated_at)
       VALUES (1, ?1, ?2, ?3, ?4, ?5)
       ON CONFLICT(id) DO UPDATE SET
         domains_json = excluded.domains_json,
         regex_json = excluded.regex_json,
         errors_json = excluded.errors_json,
         state_uncertain = excluded.state_uncertain,
         updated_at = excluded.updated_at`,
    )
    .bind(
      JSON.stringify(normalized.domains),
      JSON.stringify(normalized.regex),
      JSON.stringify(normalized.errors),
      normalized.state_uncertain ? 1 : 0,
      nowIso(),
    )
    .run();
}

export async function listSources(db: D1Database, onlyEnabled = false): Promise<SourceRow[]> {
  const sql = onlyEnabled
    ? "SELECT * FROM sources WHERE enabled = 1 ORDER BY id ASC"
    : "SELECT * FROM sources ORDER BY id ASC";
  const res = await db.prepare(sql).all<SourceRow>();
  return res.results ?? [];
}

export async function clearStagingForSource(
  db: D1Database,
  runId: string,
  sourceId: number,
): Promise<void> {
  await db.batch([
    db
      .prepare("DELETE FROM staging_source_domains WHERE run_id = ?1 AND source_id = ?2")
      .bind(runId, sourceId),
    db
      .prepare("DELETE FROM staging_source_malformed WHERE run_id = ?1 AND source_id = ?2")
      .bind(runId, sourceId),
    db
      .prepare("DELETE FROM staging_source_meta WHERE run_id = ?1 AND source_id = ?2")
      .bind(runId, sourceId),
  ]);
}

export async function clearStagingForRun(db: D1Database, runId: string): Promise<void> {
  await db.batch([
    db.prepare("DELETE FROM staging_source_domains WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_source_malformed WHERE run_id = ?1").bind(runId),
    db.prepare("DELETE FROM staging_source_meta WHERE run_id = ?1").bind(runId),
  ]);
}

export async function stageSourceResult(
  db: D1Database,
  params: {
    runId: string;
    sourceId: number;
    changed: boolean;
    etag: string | null;
    lastModified: string | null;
    contentHash: string | null;
    domains: readonly string[];
    malformedLines: readonly string[];
    domainCount: number;
    malformedCount: number;
  },
): Promise<void> {
  await clearStagingForSource(db, params.runId, params.sourceId);

  if (params.changed) {
    const domainStmts: D1PreparedStatement[] = [];
    for (const group of chunk(params.domains, ROWS_PER_STATEMENT)) {
      const placeholders = group.map((_, i) => `(?1, ?2, ?${i + 3})`).join(", ");
      domainStmts.push(
        db
          .prepare(
            `INSERT OR IGNORE INTO staging_source_domains (run_id, source_id, domain) VALUES ${placeholders}`,
          )
          .bind(params.runId, params.sourceId, ...group),
      );
    }
    await execInBatches(db, domainStmts);

    const malformedStmts: D1PreparedStatement[] = [];
    for (const group of chunk(params.malformedLines, ROWS_PER_STATEMENT)) {
      const placeholders = group.map((_, i) => `(?1, ?2, ?${i + 3})`).join(", ");
      malformedStmts.push(
        db
          .prepare(
            `INSERT OR IGNORE INTO staging_source_malformed (run_id, source_id, line) VALUES ${placeholders}`,
          )
          .bind(params.runId, params.sourceId, ...group),
      );
    }
    await execInBatches(db, malformedStmts);
  }

  await db
    .prepare(
      `INSERT INTO staging_source_meta
         (run_id, source_id, changed, etag, last_modified, content_hash, domain_count, malformed_count, fetched_at)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)`,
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

export async function markSourceError(
  db: D1Database,
  sourceId: number,
  error: string,
): Promise<void> {
  await db
    .prepare(
      `UPDATE sources
       SET last_status = 'error', last_error = ?1, last_fetched_at = ?2, updated_at = ?2
       WHERE id = ?3`,
    )
    .bind(error.slice(0, 2000), nowIso(), sourceId)
    .run();
}

export async function commitStagedSources(db: D1Database, runId: string): Promise<number> {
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

  const rows = metas.results ?? [];
  let changedCount = 0;

  for (const meta of rows) {
    if (meta.changed === 1) {
      changedCount++;
      await db.batch([
        db.prepare("DELETE FROM source_domains WHERE source_id = ?1").bind(meta.source_id),
        db
          .prepare(
            `INSERT INTO source_domains (source_id, domain)
             SELECT source_id, domain FROM staging_source_domains
             WHERE run_id = ?1 AND source_id = ?2`,
          )
          .bind(runId, meta.source_id),
        db.prepare("DELETE FROM source_malformed WHERE source_id = ?1").bind(meta.source_id),
        db
          .prepare(
            `INSERT INTO source_malformed (source_id, line)
             SELECT source_id, line FROM staging_source_malformed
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

  await clearStagingForRun(db, runId);
  return changedCount;
}

export async function rebuildMalformedLines(db: D1Database): Promise<number> {
  await db.batch([
    db.prepare("DELETE FROM malformed_lines"),
    db.prepare(
      `INSERT OR IGNORE INTO malformed_lines (line)
       SELECT DISTINCT sm.line
       FROM source_malformed sm
       INNER JOIN sources s ON s.id = sm.source_id
       WHERE s.enabled = 1`,
    ),
  ]);
  const row = await db.prepare("SELECT COUNT(*) AS cnt FROM malformed_lines").first<{ cnt: number }>();
  return row?.cnt ?? 0;
}

export async function getAllMalformedLines(db: D1Database): Promise<string[]> {
  const res = await db
    .prepare("SELECT line FROM malformed_lines ORDER BY line ASC")
    .all<{ line: string }>();
  return (res.results ?? []).map((r) => r.line);
}

export async function rebuildDesiredDomains(
  db: D1Database,
  whitelistDomains: readonly string[],
): Promise<{ desiredCount: number; conflictsRemoved: number }> {
  await db.batch([
    db.prepare("DELETE FROM desired_domains"),
    db.prepare(
      `INSERT OR IGNORE INTO desired_domains (domain)
       SELECT DISTINCT sd.domain
       FROM source_domains sd
       INNER JOIN sources s ON s.id = sd.source_id
       WHERE s.enabled = 1`,
    ),
  ]);

  const beforeRow = await db
    .prepare("SELECT COUNT(*) AS cnt FROM desired_domains")
    .first<{ cnt: number }>();
  const beforeCount = beforeRow?.cnt ?? 0;

  if (whitelistDomains.length > 0) {
    const deleteStmts: D1PreparedStatement[] = [];
    for (const group of chunk(whitelistDomains, ROWS_PER_STATEMENT)) {
      const placeholders = group.map((_, i) => `?${i + 1}`).join(", ");
      deleteStmts.push(
        db
          .prepare(`DELETE FROM desired_domains WHERE domain IN (${placeholders})`)
          .bind(...group),
      );
    }
    await execInBatches(db, deleteStmts);
  }

  const afterRow = await db
    .prepare("SELECT COUNT(*) AS cnt FROM desired_domains")
    .first<{ cnt: number }>();
  const afterCount = afterRow?.cnt ?? 0;

  return {
    desiredCount: afterCount,
    conflictsRemoved: Math.max(0, beforeCount - afterCount),
  };
}

export async function countDesiredDomains(db: D1Database): Promise<number> {
  const row = await db.prepare("SELECT COUNT(*) AS cnt FROM desired_domains").first<{ cnt: number }>();
  return row?.cnt ?? 0;
}

export async function getCfLists(db: D1Database): Promise<CfListRow[]> {
  const res = await db
    .prepare("SELECT * FROM cf_lists ORDER BY part_number ASC")
    .all<CfListRow>();
  return res.results ?? [];
}

export async function replaceCfListItems(
  db: D1Database,
  listId: string,
  items: readonly string[],
): Promise<void> {
  await db.prepare("DELETE FROM cf_list_items WHERE list_id = ?1").bind(listId).run();
  const insertStmts: D1PreparedStatement[] = [];
  for (const group of chunk(items, ROWS_PER_STATEMENT)) {
    const placeholders = group.map((_, i) => `(?${i + 2}, ?1)`).join(", ");
    insertStmts.push(
      db
        .prepare(`INSERT OR REPLACE INTO cf_list_items (domain, list_id) VALUES ${placeholders}`)
        .bind(listId, ...group),
    );
  }
  await execInBatches(db, insertStmts);
}

export async function upsertCfListMeta(db: D1Database, row: CfListRow): Promise<void> {
  await db
    .prepare(
      `INSERT INTO cf_lists (id, name, part_number, item_count, updated_at, synced_at)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6)
       ON CONFLICT(id) DO UPDATE SET
         name = excluded.name,
         part_number = excluded.part_number,
         item_count = excluded.item_count,
         updated_at = excluded.updated_at,
         synced_at = excluded.synced_at`,
    )
    .bind(row.id, row.name, row.part_number, row.item_count, row.updated_at, row.synced_at)
    .run();
}

export async function pruneMissingCfLists(db: D1Database, validIds: readonly string[]): Promise<void> {
  const existing = await getCfLists(db);
  const validSet = new Set(validIds);
  const toDelete = existing.filter((l) => !validSet.has(l.id)).map((l) => l.id);
  for (const id of toDelete) {
    await db.batch([
      db.prepare("DELETE FROM cf_list_items WHERE list_id = ?1").bind(id),
      db.prepare("DELETE FROM cf_lists WHERE id = ?1").bind(id),
    ]);
  }
}

export async function applyLocalListPatch(
  db: D1Database,
  listId: string,
  removed: readonly string[],
  appended: readonly string[],
): Promise<number> {
  if (removed.length > 0) {
    const stmts: D1PreparedStatement[] = [];
    for (const group of chunk(removed, ROWS_PER_STATEMENT)) {
      const placeholders = group.map((_, i) => `?${i + 2}`).join(", ");
      stmts.push(
        db
          .prepare(`DELETE FROM cf_list_items WHERE list_id = ?1 AND domain IN (${placeholders})`)
          .bind(listId, ...group),
      );
    }
    await execInBatches(db, stmts);
  }

  if (appended.length > 0) {
    const stmts: D1PreparedStatement[] = [];
    for (const group of chunk(appended, ROWS_PER_STATEMENT)) {
      const placeholders = group.map((_, i) => `(?${i + 2}, ?1)`).join(", ");
      stmts.push(
        db
          .prepare(`INSERT OR REPLACE INTO cf_list_items (domain, list_id) VALUES ${placeholders}`)
          .bind(listId, ...group),
      );
    }
    await execInBatches(db, stmts);
  }

  const cntRow = await db
    .prepare("SELECT COUNT(*) AS cnt FROM cf_list_items WHERE list_id = ?1")
    .bind(listId)
    .first<{ cnt: number }>();
  const count = cntRow?.cnt ?? 0;

  await db
    .prepare("UPDATE cf_lists SET item_count = ?1, synced_at = ?2 WHERE id = ?3")
    .bind(count, nowIso(), listId)
    .run();
  return count;
}

export async function deleteCfListLocal(db: D1Database, listId: string): Promise<void> {
  await db.batch([
    db.prepare("DELETE FROM cf_list_items WHERE list_id = ?1").bind(listId),
    db.prepare("DELETE FROM cf_lists WHERE id = ?1").bind(listId),
  ]);
}

export async function countBlocklistDiff(
  db: D1Database,
): Promise<{ missingCount: number; extraCount: number }> {
  const missingRow = await db
    .prepare(
      `SELECT COUNT(*) AS cnt
       FROM desired_domains d
       LEFT JOIN cf_list_items c ON c.domain = d.domain
       WHERE c.domain IS NULL`,
    )
    .first<{ cnt: number }>();

  const extraRow = await db
    .prepare(
      `SELECT COUNT(*) AS cnt
       FROM cf_list_items c
       LEFT JOIN desired_domains d ON d.domain = c.domain
       WHERE d.domain IS NULL`,
    )
    .first<{ cnt: number }>();

  return {
    missingCount: missingRow?.cnt ?? 0,
    extraCount: extraRow?.cnt ?? 0,
  };
}

export async function getMissingDomainsPage(
  db: D1Database,
  limit: number,
  offset = 0,
): Promise<string[]> {
  const res = await db
    .prepare(
      `SELECT d.domain
       FROM desired_domains d
       LEFT JOIN cf_list_items c ON c.domain = d.domain
       WHERE c.domain IS NULL
       ORDER BY d.domain ASC
       LIMIT ?1 OFFSET ?2`,
    )
    .bind(limit, offset)
    .all<{ domain: string }>();
  return (res.results ?? []).map((r) => r.domain);
}

export async function getExtraDomainsForList(
  db: D1Database,
  listId: string,
  limit = 1000,
): Promise<string[]> {
  const res = await db
    .prepare(
      `SELECT c.domain
       FROM cf_list_items c
       LEFT JOIN desired_domains d ON d.domain = c.domain
       WHERE c.list_id = ?1 AND d.domain IS NULL
       ORDER BY c.domain ASC
       LIMIT ?2`,
    )
    .bind(listId, limit)
    .all<{ domain: string }>();
  return (res.results ?? []).map((r) => r.domain);
}

export async function listCfPolicies(db: D1Database): Promise<CfPolicyRow[]> {
  const res = await db
    .prepare("SELECT * FROM cf_policies ORDER BY name ASC")
    .all<CfPolicyRow>();
  return res.results ?? [];
}

export async function replaceCfPolicies(db: D1Database, rows: readonly CfPolicyRow[]): Promise<void> {
  const stmts: D1PreparedStatement[] = [db.prepare("DELETE FROM cf_policies")];
  for (const row of rows) {
    stmts.push(
      db
        .prepare(
          `INSERT INTO cf_policies (name, id, action, precedence, traffic, expressions_json, updated_at)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)`,
        )
        .bind(
          row.name,
          row.id,
          row.action,
          row.precedence,
          row.traffic,
          row.expressions_json,
          row.updated_at,
        ),
    );
  }
  await execInBatches(db, stmts);
}
