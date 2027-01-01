import { CloudflareApiError, CloudflareGatewayClient, SubrequestBudgetExhaustedError } from "./cloudflare-api.ts";
import { reconcileSourcesWithKv } from "./sources-kv.ts";
import {
  clearAllMirrorDeltas,
  clearFreeStagingForRun,
  commitAppliedBucketsFromDesired,
  commitFreeStagedSources,
  deleteMirrorDeltas,
  deleteRawChunk,
  findCfListChunksContainingAny,
  findCfListWithFreeSlot,
  getAppliedBucket,
  getCommittedMalformedLinesFromChunks,
  getDesiredBucket,
  getNextPendingBatch,
  getSourceBucketDomains,
  getWorkflowJob,
  listCfListChunksMeta,
  listMirrorDeltaBucketsAfter,
  listRawChunkRefs,
  parseJobCursor,
  pruneMissingCfListChunks,
  queueMirrorDeltas,
  queuePendingDomainBatches,
  readRawChunk,
  sumDesiredBucketCount,
  takeMirrorDeltas,
  updatePendingBatch,
  upsertAppliedBucket,
  upsertCfListChunk,
  upsertDesiredBucket,
  upsertWorkflowJob,
  writeParsedChunkBuckets,
  writeRawSourceChunks,
  writeStagingMetaOnly,
} from "./db-free.ts";
import {
  createSyncRun,
  getSyncRunsLeft,
  listCfPolicies,
  listSources,
  loadFailedChanges,
  logSync,
  markSourceError,
  replaceCfPolicies,
  saveFailedChanges,
  updateSyncRun,
  updateSyncState,
} from "./db.ts";
import { extractRulesFromMalformedLines, parseSourceContent } from "./parser.ts";
import {
  buildInlineWhitelistExpression,
  buildMasterTrafficExpression,
  chunkArray,
  chunkExpressionsByBytes,
  computeSafePrecedenceOffset,
  diffSortedDomains,
  extractListIdsFromMasterTraffic,
  fnv1aBucket,
  getNextSyncCounter,
  isManagedBlocklistName,
  packLines,
  parseListPartNumber,
  sha256Hex,
  shouldForcePolicySync,
  splitTextAtNewlineChunks,
  SubrequestBudget,
  unpackLines,
} from "./sync-planner.ts";
import type { StepRunner, SyncRunSummary } from "./sync-runner.ts";
import {
  loadConfig,
  PRECEDENCE_BASE_ALLOW_DOMAIN,
  PRECEDENCE_BASE_ALLOW_REGEX,
  PRECEDENCE_BASE_BLOCK_MASTER,
  PRECEDENCE_BASE_BLOCK_REGEX,
  TEST_RULE_PRECEDENCE,
  type CfPolicyRow,
  type Env,
  type GatewayRule,
  type SyncConfig,
  type WorkflowParams,
  type WorkflowPhase,
} from "./types.ts";

const SOURCE_USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)";
const BUCKETS_PER_STEP = 4;
const RAW_CHUNKS_PER_INSTANCE = 25;
const SAFETY_SUBREQUEST_RESERVE = 4;
/** Dedupe buckets folded into applied_buckets by one reconcile_applied step/instance. */
const RECONCILE_BUCKETS_PER_STEP = 2;
const RECONCILE_BUCKETS_PER_INSTANCE = 8;
/** Lists dropped from D1 per step — each costs unpacking + bucketing ~1,000 domains. */
const PRUNED_LISTS_PER_STEP = 4;

interface JobCursor extends Record<string, unknown> {
  sourceIdx?: number;
  sourcesTotal?: number;
  sourcesChanged?: number;
  failedSources?: Array<{ id: number; url: string; error: string }>;
  totalRawChunks?: number;
  bucketIdx?: number;
  desiredCount?: number;
  malformedCount?: number;
  conflictsRemoved?: number;
  domainsAdded?: number;
  domainsRemoved?: number;
  listsToFetch?: Array<{ id: string; name: string; partNumber: number; count: number | null; updatedAt: string | null }>;
  listFetchIdx?: number;
  /** Highest dedupe bucket already folded into applied_buckets by reconcile_applied. */
  reconcileAfter?: number;
  /** Lists pruned from D1 because Cloudflare no longer has them (bounded per step). */
  prunedCount?: number;
  policyStage?: number;
  policyPartIdx?: number;
  syncRunsLeft?: number;
  forcePolicySync?: boolean;
  forceRefreshSources?: boolean;
  malformedLinesUpdated?: boolean;
  /** Consecutive chains that moved the cursor nowhere (spin detection). */
  stallCount?: number;
  /** Fingerprint of the previous chain's phase + cursor, used to detect stalls. */
  lastChainKey?: string;
}

/**
 * How many identical, progress-free chains in a row we tolerate before giving
 * up. One stall can be transient (rate limiting); repeating it forever would
 * burn MAX_CHAIN_DEPTH instances — hours of runtime — to reach the same failure.
 */
const MAX_NO_PROGRESS_CHAINS = 5;

/**
 * Phases whose real progress lives in Cloudflare/D1 rather than in the cursor:
 * they delete lists and consume pending batches, so every instance does useful
 * work while handing an unchanged cursor to the next one. Spin detection must
 * ignore them or it would abort a legitimate large shrink.
 */
const CURSOR_BLIND_PHASES = new Set<WorkflowPhase>(["clean_empty", "apply_ops"]);

export type ChainDispatcher = (params: WorkflowParams) => Promise<void>;

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function isBudgetExhausted(err: unknown): boolean {
  if (err instanceof SubrequestBudgetExhaustedError) return true;
  if (err === null || err === undefined) return false;
  // Cloudflare's Workflow engine re-creates thrown errors across the `step.do`
  // boundary: the prototype chain is lost (the object may not even be `instanceof
  // Error`), but `name` and `message` survive — either as properties or only via
  // the object's `toString()`. Match structurally AND on `String(err)` so the
  // catch still fires in production, not just in-process tests.
  if (typeof err !== "object" && typeof err !== "function" && typeof err !== "string") return false;
  const candidate = err as { name?: unknown; message?: unknown };
  if (candidate.name === "SubrequestBudgetExhaustedError") return true;
  const message =
    typeof candidate.message === "string"
      ? candidate.message
      : typeof err === "string"
        ? err
        : "";
  if (message.includes("Subrequest budget exhausted")) return true;
  return String(err).includes("Subrequest budget exhausted");
}

/**
 * Records why the current instance is chaining away before the chain happens,
 * so budget-driven chains are visible in /api/runs logs like any other event.
 */
async function logBudgetChain(
  db: D1Database,
  runId: string,
  phase: WorkflowPhase,
  chainDepth: number,
  step: StepRunner,
): Promise<void> {
  await step.do(`budget-chain-log-${phase}-${chainDepth}`, async () => {
    await logSync(
      db,
      runId,
      "INFO",
      `Subrequest budget exhausted in '${phase}'; chaining to a fresh instance.`,
    );
  });
}

async function appendFailedError(db: D1Database, message: string): Promise<void> {
  const fc = await loadFailedChanges(db);
  fc.errors.push(message);
  await saveFailedChanges(db, fc);
}

async function chainNext(
  env: Env,
  db: D1Database,
  runId: string,
  nextPhase: WorkflowPhase,
  cursor: JobCursor,
  chainDepth: number,
  config: SyncConfig,
  step: StepRunner,
  dispatcher?: ChainDispatcher,
): Promise<SyncRunSummary> {
  const nextDepth = chainDepth + 1;
  if (nextDepth > config.maxChainDepth) {
    const msg = `Exceeded MAX_CHAIN_DEPTH (${config.maxChainDepth}) at phase '${nextPhase}'.`;
    await step.do("abort-chain-depth", async () => {
      await appendFailedError(db, msg);
      await logSync(db, runId, "ERROR", msg);
      await upsertWorkflowJob(db, runId, nextPhase, cursor, nextDepth, "failed");
      await updateSyncRun(db, runId, { status: "failed", error: msg, finished: true });
    });
    throw new Error(msg);
  }

  // Spin detection: chaining to the same phase with an otherwise identical
  // cursor proves the instance did no work (e.g. an endpoint that never
  // advances). Fail fast instead of repeating it until MAX_CHAIN_DEPTH.
  const { stallCount, lastChainKey, ...progress } = cursor;
  const chainKey = JSON.stringify([nextPhase, progress]);
  const tracked = !CURSOR_BLIND_PHASES.has(nextPhase);
  const nextStall = tracked && lastChainKey === chainKey ? (stallCount ?? 0) + 1 : 0;
  if (nextStall >= MAX_NO_PROGRESS_CHAINS) {
    const msg = `No progress after ${nextStall} chained instances at phase '${nextPhase}'; aborting run.`;
    return abortFreeRun(db, runId, cursor, chainDepth, config, msg, step);
  }
  const nextCursor: JobCursor = { ...cursor, stallCount: nextStall, lastChainKey: chainKey };

  await step.do(`chain-${nextPhase}-${nextDepth}`, async () => {
    await upsertWorkflowJob(db, runId, nextPhase, nextCursor, nextDepth, "running");
    const nextParams: WorkflowParams = {
      trigger: "chain",
      runId,
      phase: nextPhase,
      chainDepth: nextDepth,
      forcePolicySync: cursor.forcePolicySync,
      forceRefreshSources: cursor.forceRefreshSources,
    };
    if (dispatcher) {
      await dispatcher(nextParams);
    } else {
      await env.DOMAIN_SYNC_WORKFLOW.create({
        id: `${runId}-${nextPhase}-${nextDepth}`,
        params: nextParams,
      });
    }
    return { nextPhase, nextDepth };
  });

  return {
    runId,
    status: "success",
    sourcesTotal: cursor.sourcesTotal ?? 0,
    sourcesChanged: cursor.sourcesChanged ?? 0,
    desiredCount: cursor.desiredCount ?? 0,
    malformedCount: cursor.malformedCount ?? 0,
    domainsAdded: cursor.domainsAdded ?? 0,
    domainsRemoved: cursor.domainsRemoved ?? 0,
    managedLists: 0,
  };
}

async function abortFreeRun(
  db: D1Database,
  runId: string,
  cursor: JobCursor,
  chainDepth: number,
  config: SyncConfig,
  msg: string,
  step: StepRunner,
): Promise<SyncRunSummary> {
  await step.do("abort-free-run", async () => {
    await clearFreeStagingForRun(db, runId);
    const fc = await loadFailedChanges(db);
    fc.errors.push(msg);
    for (const f of cursor.failedSources ?? []) {
      fc.errors.push(`${f.url}: ${f.error}`);
    }
    await saveFailedChanges(db, fc);
    await logSync(db, runId, "ERROR", msg);
    await upsertWorkflowJob(db, runId, "finalize", cursor, chainDepth, "failed");
    await updateSyncRun(db, runId, { status: "failed", error: msg, finished: true });
    await updateSyncState(
      db,
      getNextSyncCounter(cursor.syncRunsLeft ?? config.maxSyncRuns, config.maxSyncRuns),
    );
  });

  return {
    runId,
    status: "failed",
    error: msg,
    sourcesTotal: cursor.sourcesTotal ?? 0,
    sourcesChanged: cursor.sourcesChanged ?? 0,
    desiredCount: cursor.desiredCount ?? 0,
    malformedCount: cursor.malformedCount ?? 0,
    domainsAdded: cursor.domainsAdded ?? 0,
    domainsRemoved: cursor.domainsRemoved ?? 0,
    managedLists: 0,
  };
}

/**
 * Re-read one Gateway list from Cloudflare and overwrite the D1 mirror with what it
 * actually holds, returning the fresh item list. Called only when a PATCH is rejected:
 * the mirror is then provably wrong, and every slot calculation derived from it
 * (`freeSlots`, `findCfListWithFreeSlot`) is wrong too.
 *
 * `updated_at` is deliberately left at Cloudflare's pre-drift value so the next run's
 * cacheHit check still sees a difference and refreshes the row through phase 7.
 */
async function refreshCfListMirror(
  db: D1Database,
  client: CloudflareGatewayClient,
  listId: string,
): Promise<string[] | null> {
  const previous = await db
    .prepare("SELECT name, part_number, updated_at FROM cf_list_chunks WHERE list_id = ?1")
    .bind(listId)
    .first<{ name: string; part_number: number; updated_at: string | null }>();
  if (!previous) return null;

  const items = await client.fetchListItems(listId);
  await upsertCfListChunk(db, {
    list_id: listId,
    name: previous.name,
    part_number: previous.part_number,
    items_text: packLines(items),
    item_count: items.length,
    updated_at: previous.updated_at,
    synced_at: new Date().toISOString(),
  });
  return items;
}

function isManagedPolicyName(name: string, config: SyncConfig): boolean {
  return (
    name.startsWith(config.regexRuleName) ||
    name.startsWith(config.whitelistRegexRuleName) ||
    name.startsWith(config.whitelistDomainRuleName)
  );
}

function policyRowFromRule(rule: GatewayRule, traffic: string, expressions: string[]): CfPolicyRow {
  return {
    name: rule.name,
    id: rule.id,
    action: rule.action,
    precedence: typeof rule.precedence === "number" ? rule.precedence : null,
    traffic,
    expressions_json: JSON.stringify(expressions),
    updated_at: new Date().toISOString(),
  };
}

/**
 * Free-tier-safe chained Workflow runner:
 * - Caps external HTTP subrequests per Workflow instance (default <= 35, under Free's 50 limit)
 * - Packs domains into D1 chunks (64 dedupe buckets, 1 row per Gateway list, 1,000 domains/op batch)
 *   so 300,000 domains across 300 lists stay well under D1 Free's 100,000 row writes/day
 * - Parses raw source files in 128 KB newline-aligned chunks to respect Free's 10 ms CPU/step budget
 * - Supports up to MAX_MANAGED_LISTS (default 300) Gateway lists
 */
export async function runFreeTierDomainSyncWorkflow(
  env: Env,
  instanceId: string,
  params: WorkflowParams,
  step: StepRunner,
  options?: { fetchImpl?: typeof fetch; dispatcher?: ChainDispatcher },
): Promise<SyncRunSummary> {
  const config = loadConfig(env);
  const db = env.DB;
  const fetchImpl = options?.fetchImpl ?? fetch;
  const dispatcher = options?.dispatcher;

  if (!config.accountId || !config.apiToken) {
    throw new CloudflareApiError("Missing CF_ACCOUNT_ID or CF_API_TOKEN configuration.");
  }

  const budget = new SubrequestBudget(config.maxExternalSubrequestsPerInstance);
  // Enforced before EVERY fetch attempt (including retries and pagination), so a
  // single invocation can never exceed the budget and hit Workers' hard
  // 50-subrequest cap. Exhaustion throws a non-retryable error that phases catch
  // and convert into a chain to a fresh instance (fresh budget).
  const client = new CloudflareGatewayClient(config, fetchImpl, () => {
    if (!budget.hasCapacity(1)) {
      throw new SubrequestBudgetExhaustedError(budget.used, budget.limit);
    }
    budget.consume(1);
  });

  const runId = params.runId ?? instanceId;
  const phase: WorkflowPhase = params.phase ?? "init";
  const chainDepth = params.chainDepth ?? 0;

  try {
    // --- PHASE 1: INIT ---
    if (phase === "init") {
      const initResult = await step.do("init-free-run", async () => {
        // Only one run is active at a time (workflow concurrency: 1), so leftovers
        // from a crashed run can be dropped wholesale before anything reads them.
        await clearAllMirrorDeltas(db);
        await reconcileSourcesWithKv(db, env.SOURCES_KV);
        const sources = await listSources(db, true);
        const syncRunsLeft = await getSyncRunsLeft(db, config.maxSyncRuns);
        const failedChanges = await loadFailedChanges(db);
        const forcePolicySync =
          Boolean(params.forcePolicySync) || shouldForcePolicySync(syncRunsLeft, failedChanges);

        if (!failedChanges.state_uncertain) {
          failedChanges.state_uncertain = true;
          await saveFailedChanges(db, failedChanges);
        }

        await createSyncRun(db, runId, params.trigger ?? "schedule", forcePolicySync, sources.length);
        await logSync(
          db,
          runId,
          "INFO",
          `[Free Mode] Run started. Sources: ${sources.length}, maxLists: ${config.maxManagedLists}, budget/instance: ${config.maxExternalSubrequestsPerInstance}.`,
        );

        const cursor: JobCursor = {
          sourceIdx: 0,
          sourcesTotal: sources.length,
          sourcesChanged: 0,
          failedSources: [],
          totalRawChunks: 0,
          bucketIdx: 0,
          desiredCount: 0,
          malformedCount: 0,
          conflictsRemoved: 0,
          domainsAdded: 0,
          domainsRemoved: 0,
          listsToFetch: [],
          listFetchIdx: 0,
          policyStage: 0,
          policyPartIdx: 0,
          syncRunsLeft,
          forcePolicySync,
          forceRefreshSources: Boolean(params.forceRefreshSources),
        };
        await upsertWorkflowJob(db, runId, "fetch_sources", cursor, chainDepth, "running");
        return { cursor };
      });

      if ((initResult.cursor.sourcesTotal ?? 0) === 0) {
        return abortFreeRun(
          db,
          runId,
          initResult.cursor,
          chainDepth,
          config,
          "No enabled source URLs found in D1 'sources' table.",
          step,
        );
      }

      return chainNext(env, db, runId, "fetch_sources", initResult.cursor, chainDepth, config, step, dispatcher);
    }

    const job = await step.do("load-job", async () => getWorkflowJob(db, runId));
    const cursor = parseJobCursor<JobCursor>(job);

    // --- PHASE 2: FETCH SOURCES (chunked raw text into D1, <= budget subrequests/instance) ---
    if (phase === "fetch_sources") {
      const sources = await step.do("list-enabled-sources", async () => listSources(db, true));
      let idx = cursor.sourceIdx ?? 0;
      const failedSources = [...(cursor.failedSources ?? [])];
      let totalRawChunks = cursor.totalRawChunks ?? 0;

      while (idx < sources.length) {
        if (!budget.hasCapacity(1 + SAFETY_SUBREQUEST_RESERVE)) {
          const nextCursor: JobCursor = {
            ...cursor,
            sourceIdx: idx,
            failedSources,
            totalRawChunks,
          };
          return chainNext(env, db, runId, "fetch_sources", nextCursor, chainDepth, config, step, dispatcher);
        }

        const source = sources[idx];
        const res = await step.do(`fetch-raw-source-${source.id}`, async () => {
          try {
            const headers: Record<string, string> = { "User-Agent": SOURCE_USER_AGENT };
            if (!cursor.forceRefreshSources) {
              if (source.etag) headers["If-None-Match"] = source.etag;
              if (source.last_modified) headers["If-Modified-Since"] = source.last_modified;
            }

            budget.consume(1);
            const response = await fetchImpl(source.url, {
              method: "GET",
              headers,
              signal: AbortSignal.timeout(config.sourceRequestTimeoutMs),
            });

            // 304 means the validator we sent matched, i.e. our cached copy IS current.
            // Deliberately NOT gated on `last_status`: a transient upstream failure (a
            // GitHub raw 404, a timeout) sets last_status = "error" while etag and
            // content_hash stay valid, so gating here turned every later 304 into a
            // failure — the run then aborted on every cron until the source's content
            // happened to change upstream.
            if (response.status === 304 && !cursor.forceRefreshSources) {
              await writeStagingMetaOnly(db, {
                runId,
                sourceId: source.id,
                changed: false,
                etag: source.etag,
                lastModified: source.last_modified,
                contentHash: source.content_hash,
                domainCount: source.domain_count,
                malformedCount: source.malformed_count,
              });
              return { ok: true as const, rawChunks: 0 };
            }

            if (!response.ok) {
              const msg = `HTTP ${response.status} ${response.statusText}`;
              await markSourceError(db, source.id, msg);
              return { ok: false as const, error: msg };
            }

            const bodyText = await response.text();
            const contentHash = await sha256Hex(bodyText);
            const etag = response.headers.get("etag");
            const lastModified = response.headers.get("last-modified");

            // A matching hash means the staged bucket/malformed data still describes
            // exactly this content, whatever last_status says — skipping here lets a
            // source that previously errored recover without re-downloading and
            // re-parsing (commit resets last_status to ok for unchanged sources).
            if (!cursor.forceRefreshSources && source.content_hash === contentHash) {
              await writeStagingMetaOnly(db, {
                runId,
                sourceId: source.id,
                changed: false,
                etag: etag ?? source.etag,
                lastModified: lastModified ?? source.last_modified,
                contentHash,
                domainCount: source.domain_count,
                malformedCount: source.malformed_count,
              });
              return { ok: true as const, rawChunks: 0 };
            }

            const rawChunks = splitTextAtNewlineChunks(bodyText, config.rawChunkBytes);
            await writeRawSourceChunks(db, runId, source.id, rawChunks);
            await writeStagingMetaOnly(db, {
              runId,
              sourceId: source.id,
              changed: true,
              etag,
              lastModified,
              contentHash,
              domainCount: 0,
              malformedCount: 0,
            });
            return { ok: true as const, rawChunks: rawChunks.length };
          } catch (err) {
            const msg = errorMessage(err);
            await markSourceError(db, source.id, msg);
            return { ok: false as const, error: msg };
          }
        });

        if (!res.ok) {
          failedSources.push({ id: source.id, url: source.url, error: res.error });
        } else {
          totalRawChunks += res.rawChunks;
        }
        idx++;
      }

      if (failedSources.length > 0) {
        return abortFreeRun(
          db,
          runId,
          { ...cursor, failedSources },
          chainDepth,
          config,
          `Failed to fetch ${failedSources.length} source(s); keeping previous D1 & Cloudflare state.`,
          step,
        );
      }

      const nextPhase: WorkflowPhase = totalRawChunks > 0 ? "parse_sources" : "commit_sources";
      return chainNext(
        env,
        db,
        runId,
        nextPhase,
        { ...cursor, sourceIdx: idx, failedSources: [], totalRawChunks },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 3: PARSE RAW CHUNKS (1 chunk / step for 10 ms CPU safety) ---
    if (phase === "parse_sources") {
      const refs = await step.do("list-raw-chunks", async () => listRawChunkRefs(db, runId));
      const slice = refs.slice(0, RAW_CHUNKS_PER_INSTANCE);

      for (const ref of slice) {
        await step.do(`parse-chunk-${ref.source_id}-${ref.chunk_idx}`, async () => {
          const text = await readRawChunk(db, runId, ref.source_id, ref.chunk_idx);
          if (text !== null) {
            const parsed = parseSourceContent(text);
            const buckets = new Map<number, string[]>();
            for (const domain of parsed.domains) {
              const b = fnv1aBucket(domain, config.dedupeBuckets);
              let arr = buckets.get(b);
              if (!arr) {
                arr = [];
                buckets.set(b, arr);
              }
              arr.push(domain);
            }
            const malformed = Array.from(parsed.malformedLines).sort();
            await writeParsedChunkBuckets(db, runId, ref.source_id, ref.chunk_idx, buckets, malformed);
            await deleteRawChunk(db, runId, ref.source_id, ref.chunk_idx);
            return { domains: parsed.domains.size, malformed: malformed.length };
          }
          return { domains: 0, malformed: 0 };
        });
      }

      if (refs.length > slice.length) {
        return chainNext(env, db, runId, "parse_sources", cursor, chainDepth, config, step, dispatcher);
      }
      return chainNext(env, db, runId, "commit_sources", cursor, chainDepth, config, step, dispatcher);
    }

    // --- PHASE 4: COMMIT STAGED SOURCES + REBUILD MALFORMED ---
    if (phase === "commit_sources") {
      const stats = await step.do("commit-free-sources", async () => {
        const sourcesChanged = await commitFreeStagedSources(db, runId);
        const malformedLines = await getCommittedMalformedLinesFromChunks(db);
        const extracted = extractRulesFromMalformedLines(malformedLines);

        // Refresh small malformed_lines table (~800 rows)
        const stmts: D1PreparedStatement[] = [db.prepare("DELETE FROM malformed_lines")];
        for (let i = 0; i < malformedLines.length; i += 90) {
          const group = malformedLines.slice(i, i + 90);
          const placeholders = group.map((_, j) => `(?${j + 1})`).join(", ");
          stmts.push(
            db.prepare(`INSERT OR IGNORE INTO malformed_lines (line) VALUES ${placeholders}`).bind(...group),
          );
        }
        for (let i = 0; i < stmts.length; i += 50) {
          await db.batch(stmts.slice(i, i + 50));
        }

        await updateSyncRun(db, runId, {
          sources_changed: sourcesChanged,
          malformed_count: malformedLines.length,
          whitelist_domain_count: extracted.whitelistDomains.length,
          whitelist_regex_count: extracted.whitelistRegexExpressions.length,
          block_regex_count: extracted.blockRegexExpressions.length,
        });

        if (sourcesChanged > 0) {
          await updateSyncState(db, cursor.syncRunsLeft ?? config.maxSyncRuns, {
            sourcesChangedAt: new Date().toISOString(),
          });
        }

        return {
          sourcesChanged,
          malformedCount: malformedLines.length,
        };
      });

      const nextCursor: JobCursor = {
        ...cursor,
        sourcesChanged: stats.sourcesChanged,
        malformedCount: stats.malformedCount,
        bucketIdx: 0,
        conflictsRemoved: 0,
      };
      return chainNext(env, db, runId, "build_buckets", nextCursor, chainDepth, config, step, dispatcher);
    }

    // --- PHASE 5: BUILD & DIFF 64 DEDUPE BUCKETS (4 buckets/step, low CPU + minimal D1 writes) ---
    if (phase === "build_buckets") {
      const startBucket = cursor.bucketIdx ?? 0;
      const whitelistByBucket = await step.do("load-whitelist-buckets", async () => {
        const lines = await db.prepare("SELECT line FROM malformed_lines").all<{ line: string }>();
        const extracted = extractRulesFromMalformedLines((lines.results ?? []).map((r) => r.line));
        const map: Record<number, string[]> = {};
        for (const d of extracted.whitelistDomains) {
          const b = fnv1aBucket(d, config.dedupeBuckets);
          (map[b] ??= []).push(d);
        }
        return map;
      });

      let conflictsRemoved = cursor.conflictsRemoved ?? 0;
      let endBucket = Math.min(config.dedupeBuckets, startBucket + BUCKETS_PER_STEP * 8);

      for (let b = startBucket; b < endBucket; b += BUCKETS_PER_STEP) {
        const batchEnd = Math.min(endBucket, b + BUCKETS_PER_STEP);
        const res = await step.do(`build-buckets-${b}-${batchEnd - 1}`, async () => {
          let batchConflicts = 0;
          for (let bucket = b; bucket < batchEnd; bucket++) {
            const rawDomains = await getSourceBucketDomains(db, bucket);
            const unique = new Set<string>(rawDomains);
            const wl = whitelistByBucket[bucket] ?? [];
            for (const w of wl) {
              if (unique.delete(w)) {
                batchConflicts++;
              }
            }
            const sorted = Array.from(unique).sort();
            const hash = await sha256Hex(packLines(sorted));

            const prevApplied = await getAppliedBucket(db, bucket);
            const prevDesired = await getDesiredBucket(db, bucket);
            if (!prevDesired || prevDesired.content_hash !== hash) {
              await upsertDesiredBucket(db, bucket, sorted, hash);
            }

            if (!prevApplied || prevApplied.content_hash !== hash) {
              const appliedDomains = prevApplied ? unpackLines(prevApplied.domains_text) : [];
              const { toAdd, toRemove } = diffSortedDomains(sorted, appliedDomains);
              if (toRemove.length > 0) {
                await queuePendingDomainBatches(db, runId, "remove", bucket, toRemove, config.listItemLimit);
              }
              if (toAdd.length > 0) {
                await queuePendingDomainBatches(db, runId, "append", bucket, toAdd, config.listItemLimit);
              }
            }
          }
          return { batchConflicts };
        });
        conflictsRemoved += res.batchConflicts;
      }

      if (endBucket < config.dedupeBuckets) {
        return chainNext(
          env,
          db,
          runId,
          "build_buckets",
          { ...cursor, bucketIdx: endBucket, conflictsRemoved },
          chainDepth,
          config,
          step,
          dispatcher,
        );
      }

      const totalDesired = await step.do("count-desired-total", async () => sumDesiredBucketCount(db));
      if (totalDesired === 0) {
        return abortFreeRun(
          db,
          runId,
          { ...cursor, conflictsRemoved, desiredCount: 0 },
          chainDepth,
          config,
          "No valid blocklist domains remain after filtering and whitelist removal.",
          step,
        );
      }
      const maxAllowed = Math.min(config.maxDomainCount, config.maxManagedLists * config.listItemLimit);
      if (totalDesired > maxAllowed) {
        return abortFreeRun(
          db,
          runId,
          { ...cursor, conflictsRemoved, desiredCount: totalDesired },
          chainDepth,
          config,
          `Domain count (${totalDesired}) exceeds limit (${maxAllowed} for ${config.maxManagedLists} lists x ${config.listItemLimit}/list).`,
          step,
        );
      }

      await step.do("record-desired-stats", async () => {
        await updateSyncRun(db, runId, {
          desired_count: totalDesired,
          conflicts_removed: conflictsRemoved,
        });
      });

      return chainNext(
        env,
        db,
        runId,
        "sync_cf_lists_meta",
        { ...cursor, bucketIdx: endBucket, conflictsRemoved, desiredCount: totalDesired },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 6: SYNC CLOUDFLARE GATEWAY LIST METADATA (respects 300-list quota cap) ---
    if (phase === "sync_cf_lists_meta") {
      const fetchMeta = async () => {
        const allLists = await client.listGatewayLists();
        const managed = allLists.filter((lst) => isManagedBlocklistName(lst.name, config.baseListName));

        if (managed.length > config.maxManagedLists) {
          throw new Error(
            `Account has ${managed.length} managed lists, exceeding MAX_MANAGED_LISTS (${config.maxManagedLists}).`,
          );
        }

        const names = managed.map((lst) => lst.name);
        if (new Set(names).size !== names.length) {
          throw new Error("Duplicate managed Cloudflare list names detected.");
        }
        if (managed.some((lst) => lst.type !== "DOMAIN")) {
          throw new Error("A managed Cloudflare list has a non-DOMAIN type.");
        }

        const cached = await listCfListChunksMeta(db);
        const cachedById = new Map(cached.map((c) => [c.list_id, c]));
        const listsToFetch: NonNullable<JobCursor["listsToFetch"]> = [];

        for (const lst of managed) {
          const partNumber = parseListPartNumber(lst.name);
          const count = typeof lst.count === "number" ? lst.count : null;
          const updatedAt = typeof lst.updated_at === "string" && lst.updated_at ? lst.updated_at : null;
          const c = cachedById.get(lst.id);
          const cacheHit =
            c !== undefined &&
            count !== null &&
            updatedAt !== null &&
            c.name === lst.name &&
            c.updated_at === updatedAt &&
            c.item_count === count;
          if (!cacheHit) {
            listsToFetch.push({ id: lst.id, name: lst.name, partNumber, count, updatedAt });
          }
        }

        // Lists Cloudflare no longer has: their domains vanished from CF too, so record
        // them as drops while the rows still exist — otherwise applied_buckets would go
        // on claiming those domains are enforced and they would never be re-added.
        const { pruned, remaining } = await pruneMissingCfListChunks(
          db,
          managed.map((l) => l.id),
          PRUNED_LISTS_PER_STEP,
        );
        let prunedCount = cursor.prunedCount ?? 0;
        for (const row of pruned) {
          const dropped = unpackLines(row.items_text);
          if (dropped.length > 0) {
            await queueMirrorDeltas(db, runId, row.list_id, config.dedupeBuckets, [], dropped);
          }
          prunedCount++;
        }

        listsToFetch.sort((a, b) => a.partNumber - b.partNumber);
        return { totalManaged: managed.length, listsToFetch, remainingPrunes: remaining, prunedCount };
      };

      let meta: {
        totalManaged: number;
        listsToFetch: NonNullable<JobCursor["listsToFetch"]>;
        remainingPrunes: number;
        prunedCount: number;
      };
      try {
        meta = await step.do("fetch-cf-lists-metadata", fetchMeta);
      } catch (err) {
        if (!isBudgetExhausted(err)) throw err;
        await logBudgetChain(db, runId, phase, chainDepth, step);
        return chainNext(
          env,
          db,
          runId,
          "sync_cf_lists_meta",
          cursor,
          chainDepth,
          config,
          step,
          dispatcher,
        );
      }

      if (meta.remainingPrunes > 0) {
        // More lists to drop than one step can bucket — chain back and continue.
        // prunedCount changes the cursor, so this counts as progress, not a spin.
        return chainNext(
          env,
          db,
          runId,
          "sync_cf_lists_meta",
          { ...cursor, prunedCount: meta.prunedCount },
          chainDepth,
          config,
          step,
          dispatcher,
        );
      }

      // reconcile_applied must run even when no list needed fetching: pruning alone
      // can have left mirror deltas behind.
      const nextPhase: WorkflowPhase = meta.listsToFetch.length > 0 ? "sync_cf_list_items" : "reconcile_applied";
      return chainNext(
        env,
        db,
        runId,
        nextPhase,
        { ...cursor, listsToFetch: meta.listsToFetch, listFetchIdx: 0 },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 7: SYNC CHANGED LIST ITEMS INTO cf_list_chunks (1 row/list, chained by budget) ---
    if (phase === "sync_cf_list_items") {
      const listsToFetch = cursor.listsToFetch ?? [];
      let idx = cursor.listFetchIdx ?? 0;

      while (idx < listsToFetch.length) {
        if (!budget.hasCapacity(2 + SAFETY_SUBREQUEST_RESERVE)) {
          return chainNext(
            env,
            db,
            runId,
            "sync_cf_list_items",
            { ...cursor, listFetchIdx: idx },
            chainDepth,
            config,
            step,
            dispatcher,
          );
        }

        const lst = listsToFetch[idx];
        try {
          await step.do(`fetch-cf-list-${lst.partNumber}`, async () => {
            // Read the previous snapshot BEFORE overwriting it: the difference between
            // it and Cloudflare's current content is exactly what applied_buckets is
            // missing, and it is the only place that difference is still observable.
            const previous = await db
              .prepare("SELECT items_text FROM cf_list_chunks WHERE list_id = ?1")
              .bind(lst.id)
              .first<{ items_text: string }>();

            const items = await client.fetchListItems(lst.id);

            if (previous) {
              const before = unpackLines(previous.items_text);
              const beforeSet = new Set(before);
              const nowSet = new Set(items);
              const dropped = before.filter((d) => !nowSet.has(d));
              const added = items.filter((d) => !beforeSet.has(d));
              if (dropped.length > 0 || added.length > 0) {
                await queueMirrorDeltas(db, runId, lst.id, config.dedupeBuckets, added, dropped);
              }
            }

            await upsertCfListChunk(db, {
              list_id: lst.id,
              name: lst.name,
              part_number: lst.partNumber,
              items_text: packLines(items),
              item_count: items.length,
              updated_at: lst.updatedAt,
              synced_at: new Date().toISOString(),
            });
            return { count: items.length };
          });
        } catch (err) {
          if (!isBudgetExhausted(err)) throw err;
          await logBudgetChain(db, runId, phase, chainDepth, step);
          return chainNext(
            env,
            db,
            runId,
            "sync_cf_list_items",
            { ...cursor, listFetchIdx: idx },
            chainDepth,
            config,
            step,
            dispatcher,
          );
        }
        idx++;
      }

      return chainNext(
        env,
        db,
        runId,
        "reconcile_applied",
        { ...cursor, listFetchIdx: idx },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 7.5: FOLD CLOUDFLARE'S REAL CONTENT BACK INTO applied_buckets, THEN RE-DIFF ---
    // Everything before this point only ever pushed D1 -> Cloudflare. This is the half
    // that makes Dashboard hand edits converge: a list that lost domains has them
    // re-queued for append, one that gained domains has them queued for removal.
    // Only buckets that actually carry deltas are touched; the rest were already
    // queued correctly by build_buckets.
    if (phase === "reconcile_applied") {
      let after = cursor.reconcileAfter ?? -1;
      let processed = 0;

      while (processed < RECONCILE_BUCKETS_PER_INSTANCE) {
        const res = await step.do("reconcile-applied-batch", async () => {
          const batch = (await listMirrorDeltaBucketsAfter(db, runId, after)).slice(
            0,
            RECONCILE_BUCKETS_PER_STEP,
          );

          for (const bucket of batch) {
            const { dropped, added } = await takeMirrorDeltas(db, runId, bucket);

            const prevApplied = await getAppliedBucket(db, bucket);
            const current = prevApplied ? unpackLines(prevApplied.domains_text) : [];
            const mergedSet = new Set(current);
            // Drops first, then adds: a domain merely moved between lists must end up
            // still present rather than removed by the drop it also carries.
            for (const domain of dropped) mergedSet.delete(domain);
            for (const domain of added) mergedSet.add(domain);
            const merged = Array.from(mergedSet).sort();

            await upsertAppliedBucket(db, bucket, merged, await sha256Hex(packLines(merged)));
            await deleteMirrorDeltas(db, runId, bucket);

            const desired = await getDesiredBucket(db, bucket);
            const desiredList = desired ? unpackLines(desired.domains_text) : [];
            const { toAdd, toRemove } = diffSortedDomains(desiredList, merged);
            if (toRemove.length > 0) {
              await queuePendingDomainBatches(db, runId, "remove", bucket, toRemove, config.listItemLimit);
            }
            if (toAdd.length > 0) {
              await queuePendingDomainBatches(db, runId, "append", bucket, toAdd, config.listItemLimit);
            }
          }

          return { count: batch.length, last: batch.length > 0 ? batch[batch.length - 1] : after };
        });

        if (res.count === 0) break;
        after = res.last;
        processed += res.count;
      }

      const more = await step.do("check-more-mirror-deltas", async () =>
        (await listMirrorDeltaBucketsAfter(db, runId, after)).length > 0,
      );

      // `more` can only be true when `after` advanced, so a self-chain here always
      // carries a changed cursor and never trips the spin detector.
      return chainNext(
        env,
        db,
        runId,
        more ? "reconcile_applied" : "apply_ops",
        { ...cursor, reconcileAfter: after },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 8: APPLY DELTA OPS (removes first, then appends/creates up to MAX_MANAGED_LISTS=300) ---
    if (phase === "apply_ops") {
      let added = cursor.domainsAdded ?? 0;
      let removed = cursor.domainsRemoved ?? 0;

      // 8a) Process pending removals
      while (budget.hasCapacity(1 + SAFETY_SUBREQUEST_RESERVE)) {
        const pendingRemove = await step.do("next-pending-remove", async () =>
          getNextPendingBatch(db, runId, "remove"),
        );
        if (!pendingRemove) break;

        const res = await step.do(`apply-remove-${pendingRemove.id}`, async () => {
          const targetDomains = unpackLines(pendingRemove.domains_text);
          if (targetDomains.length === 0) {
            await updatePendingBatch(db, pendingRemove.id, []);
            return { removedCount: 0, remaining: 0, hitBudget: false };
          }

          const targetSet = new Set(targetDomains);
          const candidateLists = await findCfListChunksContainingAny(db, targetDomains);
          let removedCount = 0;

          for (const lst of candidateLists) {
            if (!budget.hasCapacity(1 + SAFETY_SUBREQUEST_RESERVE)) {
              await updatePendingBatch(db, pendingRemove.id, Array.from(targetSet).sort());
              return { removedCount, remaining: targetSet.size, hitBudget: true };
            }

            const existingItems = unpackLines(lst.items_text);
            const toRemoveHere = existingItems.filter((d) => targetSet.has(d));
            if (toRemoveHere.length === 0) continue;

            const ok = await client.patchGatewayList(lst.list_id, { remove: toRemoveHere });
            if (!ok) {
              throw new Error(`Failed to remove items from list '${lst.name}'.`);
            }

            const removeSet = new Set(toRemoveHere);
            const updatedItems = existingItems.filter((d) => !removeSet.has(d));
            await upsertCfListChunk(db, {
              ...lst,
              items_text: packLines(updatedItems),
              item_count: updatedItems.length,
              synced_at: new Date().toISOString(),
            });
            for (const d of toRemoveHere) targetSet.delete(d);
            removedCount += toRemoveHere.length;
          }

          // Any domain not present in any CF list is already absent
          await updatePendingBatch(db, pendingRemove.id, []);
          return { removedCount, remaining: 0, hitBudget: false };
        });

        removed += res.removedCount;
        if (res.hitBudget) {
          return chainNext(
            env,
            db,
            runId,
            "apply_ops",
            { ...cursor, domainsAdded: added, domainsRemoved: removed },
            chainDepth,
            config,
            step,
            dispatcher,
          );
        }
      }

      // 8b) Process pending appends (fill existing free slots, then create new Part N up to 300)
      while (budget.hasCapacity(1 + SAFETY_SUBREQUEST_RESERVE)) {
        const pendingAppend = await step.do("next-pending-append", async () =>
          getNextPendingBatch(db, runId, "append"),
        );
        if (!pendingAppend) break;

        const res = await step.do(`apply-append-${pendingAppend.id}`, async () => {
          const domains = unpackLines(pendingAppend.domains_text);
          if (domains.length === 0) {
            await updatePendingBatch(db, pendingAppend.id, []);
            return { addedCount: 0, hitBudget: false };
          }

          const freeList = await findCfListWithFreeSlot(db, config.listItemLimit);
          if (freeList) {
            let existingItems = unpackLines(freeList.items_text);
            let existingSet = new Set(existingItems);
            let toAppend: string[] = [];
            let leftover: string[] = [];

            const fill = () => {
              existingSet = new Set(existingItems);
              const freeSlots = Math.max(0, config.listItemLimit - existingItems.length);
              toAppend = [];
              leftover = [];
              for (const d of domains) {
                if (existingSet.has(d)) continue;
                if (toAppend.length < freeSlots) {
                  toAppend.push(d);
                  existingSet.add(d);
                } else {
                  leftover.push(d);
                }
              }
            };
            fill();

            for (let attempt = 0; ; attempt++) {
              if (toAppend.length === 0) break;
              try {
                const ok = await client.patchGatewayList(freeList.list_id, {
                  append: toAppend.map((value) => ({ value })),
                });
                if (!ok) {
                  throw new Error(`Cloudflare accepted no items for list '${freeList.name}'.`);
                }
                break;
              } catch (err) {
                if (isBudgetExhausted(err) || attempt > 0) throw err;
                // Cloudflare is the authority on list contents. A rejection here means the
                // mirror drifted — most often a step that died between a successful PATCH
                // and its mirror write, leaving `item_count` one item behind, so this
                // attempt computed a free slot Cloudflare no longer had. Re-read the list
                // and retry once with what Cloudflare actually holds; if there is no room
                // left, `fill()` empties `toAppend` and the batch is left for another list
                // instead of failing the whole run.
                const fresh = await refreshCfListMirror(db, client, freeList.list_id);
                if (fresh === null) throw err;
                existingItems = fresh;
                fill();
              }
            }

            if (toAppend.length > 0) {
              const merged = Array.from(existingSet).sort();
              await upsertCfListChunk(db, {
                ...freeList,
                items_text: packLines(merged),
                item_count: merged.length,
                synced_at: new Date().toISOString(),
              });
            }

            await updatePendingBatch(db, pendingAppend.id, leftover);
            return { addedCount: toAppend.length, hitBudget: false };
          }

          // No list with free slots -> create a new (Part N) list up to MAX_MANAGED_LISTS (300)
          const existingMeta = await listCfListChunksMeta(db);
          if (existingMeta.length >= config.maxManagedLists) {
            throw new Error(
              `Reached MAX_MANAGED_LISTS (${config.maxManagedLists}). Cannot create another list.`,
            );
          }

          const nextPart = existingMeta.reduce((max, l) => Math.max(max, l.part_number), 0) + 1;
          const listName = `${config.baseListName} (Part ${nextPart})`;
          const chunk = domains.slice(0, config.listItemLimit);
          const leftover = domains.slice(config.listItemLimit);

          const created = await client.createGatewayList(listName, chunk);
          await upsertCfListChunk(db, {
            list_id: created.id,
            name: listName,
            part_number: nextPart,
            items_text: packLines([...chunk].sort()),
            item_count: chunk.length,
            updated_at: created.updated_at ?? null,
            synced_at: new Date().toISOString(),
          });
          await updatePendingBatch(db, pendingAppend.id, leftover);
          return { addedCount: chunk.length, hitBudget: false };
        });

        added += res.addedCount;
      }

      // Check if more pending ops remain
      const morePending = await step.do("check-more-pending-ops", async () => {
        const rem = await getNextPendingBatch(db, runId, "remove");
        const app = await getNextPendingBatch(db, runId, "append");
        return Boolean(rem || app);
      });

      const nextPhase: WorkflowPhase = morePending ? "apply_ops" : "clean_empty";
      return chainNext(
        env,
        db,
        runId,
        nextPhase,
        { ...cursor, domainsAdded: added, domainsRemoved: removed },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 9: CLEAN EMPTY LISTS (updates Master Rule BEFORE deleting empty list IDs) ---
    if (phase === "clean_empty") {
      const runCleanEmpty = async () => {
        const meta = await listCfListChunksMeta(db);
        const empty = meta.filter((l) => l.item_count === 0);
        if (empty.length === 0) return { done: true };

        const idsToRemove = new Set(empty.map((l) => l.list_id));
        const allRules = await client.listGatewayRules();
        const precedenceOffset = computeSafePrecedenceOffset(allRules, config);
        const masterRule = allRules.find((r) => r.name === config.masterRuleName);

        if (masterRule) {
          const remainingIds = extractListIdsFromMasterTraffic(masterRule.traffic ?? "").filter(
            (id) => !idsToRemove.has(id),
          );
          if (remainingIds.length === 0) {
            await client.deleteGatewayRule(masterRule.id);
          } else {
            await client.updateGatewayRule(masterRule.id, {
              name: config.masterRuleName,
              description: "Master rule managed by this Worker.",
              action: "block",
              enabled: true,
              traffic: buildMasterTrafficExpression(remainingIds),
              rule_settings: { block_page_enabled: false },
              precedence: precedenceOffset + PRECEDENCE_BASE_BLOCK_MASTER,
            });
          }
        }

        for (const lst of empty) {
          if (!budget.hasCapacity(1 + SAFETY_SUBREQUEST_RESERVE)) {
            return { done: false };
          }
          const ok = await client.deleteGatewayList(lst.list_id);
          if (ok) {
            await db.prepare("DELETE FROM cf_list_chunks WHERE list_id = ?1").bind(lst.list_id).run();
          }
        }
        return { done: true };
      };

      let done: { done: boolean };
      try {
        done = await step.do("clean-empty-free-lists", runCleanEmpty);
      } catch (err) {
        if (!isBudgetExhausted(err)) throw err;
        await logBudgetChain(db, runId, phase, chainDepth, step);
        return chainNext(env, db, runId, "clean_empty", cursor, chainDepth, config, step, dispatcher);
      }

      const nextPhase: WorkflowPhase = done.done ? "sync_policies" : "clean_empty";
      return chainNext(env, db, runId, nextPhase, cursor, chainDepth, config, step, dispatcher);
    }

    // --- PHASE 10: SYNC GATEWAY POLICIES (split cleanly across chained instances if needed) ---
    if (phase === "sync_policies") {
      const stage = cursor.policyStage ?? 0;

      const runPolicyStage = async () => {
        const allRules = await client.listGatewayRules();
        const precedenceOffset = computeSafePrecedenceOffset(allRules, config);

        let policyState: CfPolicyRow[];
        if (cursor.forcePolicySync && stage === 0) {
          policyState = allRules
            .filter((r) => isManagedPolicyName(r.name, config))
            .map((r) => {
              const traffic = r.traffic ?? "";
              return policyRowFromRule(r, traffic, traffic ? traffic.split(" or ") : []);
            });
          await replaceCfPolicies(db, policyState);
        } else {
          policyState = await listCfPolicies(db);
        }

        const malformedRows = await db
          .prepare("SELECT line FROM malformed_lines ORDER BY line ASC")
          .all<{ line: string }>();
        const extracted = extractRulesFromMalformedLines((malformedRows.results ?? []).map((r) => r.line));

        const syncRuleChunks = async (
          expressions: string[],
          action: "allow" | "block",
          prefix: string,
          basePrecedence: number,
          isInlineDomain: boolean,
        ) => {
          const existingMap = new Map(
            policyState.filter((p) => p.name.startsWith(prefix)).map((p) => [p.name, p]),
          );
          const next = policyState.filter((p) => !p.name.startsWith(prefix));
          const desiredNames = new Set<string>();

          for (let i = 0; i < expressions.length; i++) {
            const policyName = `${prefix} (Part ${i + 1})`;
            desiredNames.add(policyName);
            const expr = expressions[i];

            // Validate via temp disabled rule only if budget allows
            if (budget.hasCapacity(3)) {
              let testId: string | null = null;
              let valid = false;
              try {
                const testRule = await client.createGatewayRule({
                  name: `Test_${policyName}_${i + 1}`,
                  description: "Testing expression group",
                  action: "allow",
                  enabled: false,
                  traffic: expr,
                  precedence: TEST_RULE_PRECEDENCE,
                });
                testId = testRule.id;
                valid = true;
              } catch (err) {
                const fc = await loadFailedChanges(db);
                fc.regex.push(expr);
                fc.errors.push(`Error validating '${policyName}': ${errorMessage(err)}`);
                await saveFailedChanges(db, fc);
              } finally {
                if (testId) {
                  await client.deleteGatewayRule(testId).catch(() => {});
                }
              }
              if (!valid) continue;
            }

            const precedence = precedenceOffset + basePrecedence + (isInlineDomain ? i : i + 1);
            const payload = {
              name: policyName,
              description: `${action === "allow" ? "Allow" : "Block"} regex/wildcard rule, part ${policyName}.`,
              action,
              enabled: true,
              traffic: expr,
              rule_settings: { block_page_enabled: false },
              precedence,
            };
            const existing = existingMap.get(policyName);
            const saved = existing
              ? await client.updateGatewayRule(existing.id, payload)
              : await client.createGatewayRule(payload);
            next.push(policyRowFromRule(saved, expr, expr.split(" or ")));
          }

          for (const [name, rule] of existingMap.entries()) {
            if (!desiredNames.has(name)) {
              await client.deleteGatewayRule(rule.id);
            }
          }
          policyState = next;
        };

        if (stage === 0) {
          const chunks = chunkArray(extracted.whitelistDomains, config.maxInlineValues).map((c) =>
            buildInlineWhitelistExpression(c),
          );
          await syncRuleChunks(
            chunks,
            "allow",
            config.whitelistDomainRuleName,
            PRECEDENCE_BASE_ALLOW_DOMAIN,
            true,
          );
          await replaceCfPolicies(db, policyState);
          return { nextStage: 1 };
        }

        if (stage === 1) {
          const activeLists = (await listCfListChunksMeta(db)).filter((l) => l.item_count > 0);
          const masterRule = allRules.find((r) => r.name === config.masterRuleName);
          if (activeLists.length === 0) {
            if (masterRule) await client.deleteGatewayRule(masterRule.id);
          } else {
            const payload = {
              name: config.masterRuleName,
              description: "Master rule managed by this Worker.",
              action: "block" as const,
              enabled: true,
              traffic: buildMasterTrafficExpression(activeLists.map((l) => l.list_id)),
              rule_settings: { block_page_enabled: false },
              precedence: precedenceOffset + PRECEDENCE_BASE_BLOCK_MASTER,
            };
            if (masterRule) {
              await client.updateGatewayRule(masterRule.id, payload);
            } else {
              await client.createGatewayRule(payload);
            }
          }
          return { nextStage: 2 };
        }

        if (stage === 2) {
          const blockChunks = chunkArray(extracted.blockRegexExpressions, config.maxSelectorCount).map(
            (group) => chunkExpressionsByBytes(group).flat().join(" or "),
          );
          await syncRuleChunks(
            blockChunks,
            "block",
            config.regexRuleName,
            PRECEDENCE_BASE_BLOCK_REGEX,
            false,
          );
          await replaceCfPolicies(db, policyState);
          return { nextStage: 3 };
        }

        const allowRegexChunks = chunkArray(
          extracted.whitelistRegexExpressions,
          config.maxSelectorCount,
        ).map((group) => chunkExpressionsByBytes(group).flat().join(" or "));
        await syncRuleChunks(
          allowRegexChunks,
          "allow",
          config.whitelistRegexRuleName,
          PRECEDENCE_BASE_ALLOW_REGEX,
          false,
        );
        await replaceCfPolicies(db, policyState);
        return { nextStage: 4 };
      };

      let policyOutcome: { nextStage: number };
      try {
        policyOutcome = await step.do(`sync-policies-stage-${stage}`, runPolicyStage);
      } catch (err) {
        if (!isBudgetExhausted(err)) throw err;
        await logBudgetChain(db, runId, phase, chainDepth, step);
        // A mid-stage abort may have created rules in Cloudflare that D1 has not
        // recorded yet (cf_policies is only replaced at stage end). Restart at
        // stage 0 with forcePolicySync so policy state is rebuilt from
        // Cloudflare's authoritative rule list instead of duplicating rules.
        return chainNext(
          env,
          db,
          runId,
          "sync_policies",
          { ...cursor, policyStage: 0, forcePolicySync: true },
          chainDepth,
          config,
          step,
          dispatcher,
        );
      }

      if (policyOutcome.nextStage < 4) {
        return chainNext(
          env,
          db,
          runId,
          "sync_policies",
          { ...cursor, policyStage: policyOutcome.nextStage },
          chainDepth,
          config,
          step,
          dispatcher,
        );
      }

      return chainNext(
        env,
        db,
        runId,
        "finalize",
        { ...cursor, policyStage: 4 },
        chainDepth,
        config,
        step,
        dispatcher,
      );
    }

    // --- PHASE 11: FINALIZE ---
    const summary = await step.do("finalize-free-run", async () => {
      await commitAppliedBucketsFromDesired(db);
      await db.prepare("DELETE FROM pending_domain_batches WHERE run_id = ?1").bind(runId).run();

      const lists = await listCfListChunksMeta(db);
      const fc = await loadFailedChanges(db);
      fc.domains = [];
      fc.errors = [];
      fc.state_uncertain = false;
      await saveFailedChanges(db, fc);

      const nextCounter = cursor.forcePolicySync
        ? config.maxSyncRuns
        : getNextSyncCounter(cursor.syncRunsLeft ?? config.maxSyncRuns, config.maxSyncRuns);
      await updateSyncState(db, nextCounter, {
        lastSuccessAt: new Date().toISOString(),
        lastRunId: runId,
      });

      await upsertWorkflowJob(db, runId, "finalize", cursor, chainDepth, "success");
      await updateSyncRun(db, runId, {
        status: "success",
        domains_added: cursor.domainsAdded ?? 0,
        domains_removed: cursor.domainsRemoved ?? 0,
        managed_lists: lists.length,
        finished: true,
      });
      await logSync(
        db,
        runId,
        "INFO",
        `[Free Mode] Sync complete. Desired: ${cursor.desiredCount ?? 0}, lists: ${lists.length}/${config.maxManagedLists}, added: ${cursor.domainsAdded ?? 0}, removed: ${cursor.domainsRemoved ?? 0}, chains: ${chainDepth}.`,
      );

      return {
        runId,
        status: "success" as const,
        sourcesTotal: cursor.sourcesTotal ?? 0,
        sourcesChanged: cursor.sourcesChanged ?? 0,
        desiredCount: cursor.desiredCount ?? 0,
        malformedCount: cursor.malformedCount ?? 0,
        domainsAdded: cursor.domainsAdded ?? 0,
        domainsRemoved: cursor.domainsRemoved ?? 0,
        managedLists: lists.length,
      };
    });

    return summary;
  } catch (err) {
    const msg = errorMessage(err);
    await step.do("record-free-failure", async () => {
      await appendFailedError(db, `Phase '${phase}' failed: ${msg}`);
      await logSync(db, runId, "ERROR", `Phase '${phase}' failed: ${msg}`);
      await upsertWorkflowJob(db, runId, phase, {}, chainDepth, "failed");
      await updateSyncRun(db, runId, { status: "failed", error: msg, finished: true });
    });
    throw err;
  }
}
