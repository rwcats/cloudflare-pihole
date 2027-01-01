import { CloudflareApiError, CloudflareGatewayClient } from "./cloudflare-api.ts";
import { reconcileSourcesWithKv } from "./sources-kv.ts";
import {
  applyLocalListPatch,
  clearStagingForRun,
  commitStagedSources,
  countBlocklistDiff,
  createSyncRun,
  deleteCfListLocal,
  getAllMalformedLines,
  getCfLists,
  getExtraDomainsForList,
  getMissingDomainsPage,
  getSyncRunsLeft,
  listCfPolicies,
  listSources,
  loadFailedChanges,
  logSync,
  markSourceError,
  pruneMissingCfLists,
  rebuildDesiredDomains,
  rebuildMalformedLines,
  replaceCfListItems,
  replaceCfPolicies,
  saveFailedChanges,
  stageSourceResult,
  updateSyncRun,
  updateSyncState,
  upsertCfListMeta,
} from "./db.ts";
import { extractRulesFromMalformedLines, parseSourceContent } from "./parser.ts";
import {
  buildInlineWhitelistExpression,
  buildMasterTrafficExpression,
  chunkArray,
  chunkExpressionsByBytes,
  computeSafePrecedenceOffset,
  extractFallbackDomainsFromExpressions,
  extractListIdsFromMasterTraffic,
  getNextSyncCounter,
  isManagedBlocklistName,
  parseListPartNumber,
  sha256Hex,
  shouldForcePolicySync,
} from "./sync-planner.ts";
import {
  loadConfig,
  PRECEDENCE_BASE_ALLOW_DOMAIN,
  PRECEDENCE_BASE_ALLOW_REGEX,
  PRECEDENCE_BASE_BLOCK_MASTER,
  PRECEDENCE_BASE_BLOCK_REGEX,
  TEST_RULE_PRECEDENCE,
  type CfListRow,
  type CfPolicyRow,
  type Env,
  type FailedChanges,
  type GatewayRule,
  type SyncConfig,
  type WorkflowParams,
} from "./types.ts";

export interface StepRetryConfig {
  retries?: {
    limit: number;
    delay: string | number;
    backoff?: "constant" | "linear" | "exponential";
  };
  timeout?: string | number;
}

/**
 * Minimal subset of Cloudflare `WorkflowStep` used by the orchestrator.
 * Keeping this structural interface allows direct end-to-end testing in Node.
 */
export interface StepRunner {
  do<T>(name: string, callback: () => Promise<T>): Promise<T>;
  do<T>(name: string, config: StepRetryConfig, callback: () => Promise<T>): Promise<T>;
}

const SOURCE_USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)";
const LIST_FETCH_BATCH_SIZE = 10;
const LIST_PATCH_BATCH_SIZE = 10;
const LIST_CREATE_BATCH_SIZE = 5;

const RETRY_TRANSIENT: StepRetryConfig = {
  retries: { limit: 3, delay: "10 seconds", backoff: "exponential" },
  timeout: "10 minutes",
};

interface ManagedListMeta {
  id: string;
  name: string;
  partNumber: number;
  count: number | null;
  updatedAt: string | null;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}

async function appendFailedError(db: D1Database, message: string): Promise<FailedChanges> {
  const fc = await loadFailedChanges(db);
  fc.errors.push(message);
  await saveFailedChanges(db, fc);
  return fc;
}

async function runStep<T>(
  step: StepRunner,
  name: string,
  fn: () => Promise<T>,
  config?: StepRetryConfig,
): Promise<T> {
  if (config) {
    return step.do(name, config, fn);
  }
  return step.do(name, fn);
}

async function syncGatewayListsToD1(
  db: D1Database,
  client: CloudflareGatewayClient,
  config: SyncConfig,
  step: StepRunner,
  stepPrefix: string,
  refreshItems: boolean,
): Promise<{ totalLists: number; fetchedLists: number }> {
  const meta = await runStep(
    step,
    `${stepPrefix}-metadata`,
    async () => {
      const allLists = await client.listGatewayLists();
      const managed = allLists.filter((lst) => isManagedBlocklistName(lst.name, config.baseListName));

      const names = managed.map((lst) => lst.name);
      if (new Set(names).size !== names.length) {
        throw new Error(
          "Duplicate managed Cloudflare list names detected; refusing to sync an ambiguous snapshot.",
        );
      }
      if (managed.some((lst) => lst.type !== "DOMAIN")) {
        throw new Error("A managed Cloudflare list has a non-DOMAIN type; refusing to update it.");
      }

      if (managed.length === 0) {
        const listName = `${config.baseListName} (Part 1)`;
        const created = await client.createGatewayList(listName, []);
        const ts = new Date().toISOString();
        await upsertCfListMeta(db, {
          id: created.id,
          name: listName,
          part_number: 1,
          item_count: 0,
          updated_at: created.updated_at ?? null,
          synced_at: ts,
        });
        await replaceCfListItems(db, created.id, []);
        await pruneMissingCfLists(db, [created.id]);
        return {
          managedMeta: [
            {
              id: created.id,
              name: listName,
              partNumber: 1,
              count: 0,
              updatedAt: created.updated_at ?? null,
            },
          ] as ManagedListMeta[],
          toFetch: [] as ManagedListMeta[],
        };
      }

      const cachedLists = await getCfLists(db);
      const cachedById = new Map(cachedLists.map((l) => [l.id, l]));

      const managedMeta: ManagedListMeta[] = managed
        .map((lst) => ({
          id: lst.id,
          name: lst.name,
          partNumber: parseListPartNumber(lst.name),
          count: typeof lst.count === "number" ? lst.count : null,
          updatedAt: typeof lst.updated_at === "string" && lst.updated_at ? lst.updated_at : null,
        }))
        .sort((a, b) => a.partNumber - b.partNumber);

      const toFetch: ManagedListMeta[] = [];
      const ts = new Date().toISOString();

      for (const lst of managedMeta) {
        const cached = cachedById.get(lst.id);
        const cacheMatches =
          !refreshItems &&
          cached !== undefined &&
          lst.count !== null &&
          lst.updatedAt !== null &&
          cached.name === lst.name &&
          cached.updated_at === lst.updatedAt &&
          cached.item_count === lst.count;

        if (cacheMatches) {
          await upsertCfListMeta(db, {
            id: lst.id,
            name: lst.name,
            part_number: lst.partNumber,
            item_count: cached.item_count,
            updated_at: lst.updatedAt,
            synced_at: ts,
          });
        } else {
          toFetch.push(lst);
        }
      }

      await pruneMissingCfLists(
        db,
        managedMeta.map((l) => l.id),
      );

      return { managedMeta, toFetch };
    },
    RETRY_TRANSIENT,
  );

  const fetchBatches = chunkArray(meta.toFetch, LIST_FETCH_BATCH_SIZE);
  for (let i = 0; i < fetchBatches.length; i++) {
    const batch = fetchBatches[i];
    await runStep(
      step,
      `${stepPrefix}-items-batch-${i + 1}`,
      async () => {
        const ts = new Date().toISOString();
        for (const lst of batch) {
          const items = await client.fetchListItems(lst.id);
          if (lst.count !== null && lst.count !== items.length) {
            throw new Error(
              `List '${lst.name}' changed while fetching: metadata count ${lst.count}, fetched ${items.length} items.`,
            );
          }
          await replaceCfListItems(db, lst.id, items);
          await upsertCfListMeta(db, {
            id: lst.id,
            name: lst.name,
            part_number: lst.partNumber,
            item_count: items.length,
            updated_at: lst.updatedAt,
            synced_at: ts,
          });
        }
        return { batch: i + 1, count: batch.length };
      },
      RETRY_TRANSIENT,
    );
  }

  return {
    totalLists: meta.managedMeta.length,
    fetchedLists: meta.toFetch.length,
  };
}

async function applyBlocklistPlan(
  db: D1Database,
  client: CloudflareGatewayClient,
  config: SyncConfig,
  step: StepRunner,
  stepPrefix: string,
): Promise<{ added: number; removed: number; changed: boolean }> {
  const diff = await runStep(step, `${stepPrefix}-diff`, async () => countBlocklistDiff(db));
  if (diff.missingCount === 0 && diff.extraCount === 0) {
    return { added: 0, removed: 0, changed: false };
  }

  const existingListIds = await runStep(step, `${stepPrefix}-list-ids`, async () => {
    const lists = await getCfLists(db);
    return lists.map((l) => l.id);
  });

  let totalAdded = 0;
  let totalRemoved = 0;

  const patchBatches = chunkArray(existingListIds, LIST_PATCH_BATCH_SIZE);
  for (let i = 0; i < patchBatches.length; i++) {
    const batchIds = patchBatches[i];
    const batchStats = await runStep(step, `${stepPrefix}-patch-batch-${i + 1}`, async () => {
      let added = 0;
      let removed = 0;
      const currentLists = new Map((await getCfLists(db)).map((l) => [l.id, l]));

      for (const listId of batchIds) {
        const listMeta = currentLists.get(listId);
        if (!listMeta) continue;

        const toRemove = await getExtraDomainsForList(db, listId, config.listItemLimit);
        const remainingCount = Math.max(0, listMeta.item_count - toRemove.length);
        const freeSlots = Math.max(0, config.listItemLimit - remainingCount);
        const toAppend = freeSlots > 0 ? await getMissingDomainsPage(db, freeSlots, 0) : [];

        if (toRemove.length === 0 && toAppend.length === 0) {
          continue;
        }

        const payload: { remove?: string[]; append?: Array<{ value: string }> } = {};
        if (toRemove.length > 0) payload.remove = toRemove;
        if (toAppend.length > 0) payload.append = toAppend.map((value) => ({ value }));

        try {
          const ok = await client.patchGatewayList(listId, payload);
          if (!ok) {
            const fc = await loadFailedChanges(db);
            fc.domains.push(...toAppend);
            fc.errors.push(`Failed to update list '${listMeta.name}'.`);
            await saveFailedChanges(db, fc);
            continue;
          }
          await applyLocalListPatch(db, listId, toRemove, toAppend);
          added += toAppend.length;
          removed += toRemove.length;
        } catch (err) {
          const fc = await loadFailedChanges(db);
          fc.domains.push(...toAppend);
          fc.errors.push(`Error updating list '${listMeta.name}': ${errorMessage(err)}`);
          await saveFailedChanges(db, fc);
          throw err;
        }
      }

      return { added, removed };
    });

    totalAdded += batchStats.added;
    totalRemoved += batchStats.removed;
  }

  // Create new lists for any remaining missing domains
  const remainingMissing = await runStep(step, `${stepPrefix}-remaining-missing`, async () => {
    const d = await countBlocklistDiff(db);
    return d.missingCount;
  });

  if (remainingMissing > 0) {
    const estimatedNewLists = Math.ceil(remainingMissing / config.listItemLimit);
    const numBatches = Math.ceil(estimatedNewLists / LIST_CREATE_BATCH_SIZE);

    for (let batchIdx = 0; batchIdx < numBatches; batchIdx++) {
      const batchStats = await runStep(
        step,
        `${stepPrefix}-create-batch-${batchIdx + 1}`,
        async () => {
          let added = 0;
          const existing = await getCfLists(db);
          let nextPart = existing.reduce((max, l) => Math.max(max, l.part_number), 0) + 1;

          for (let j = 0; j < LIST_CREATE_BATCH_SIZE; j++) {
            const chunk = await getMissingDomainsPage(db, config.listItemLimit, 0);
            if (chunk.length === 0) break;

            const listName = `${config.baseListName} (Part ${nextPart})`;
            nextPart++;

            const remoteLists = await client.listGatewayLists();
            const existingRemote = remoteLists.find((lst) => lst.name === listName);
            const ts = new Date().toISOString();

            if (existingRemote) {
              const existingItems = await client.fetchListItems(existingRemote.id);
              const existingSet = new Set(existingItems);
              const appendItems = chunk.filter((d) => !existingSet.has(d));
              if (existingSet.size + appendItems.length > config.listItemLimit) {
                throw new Error(
                  `Existing list '${listName}' has insufficient capacity; refusing oversized update.`,
                );
              }
              if (appendItems.length > 0) {
                const ok = await client.patchGatewayList(existingRemote.id, {
                  append: appendItems.map((value) => ({ value })),
                });
                if (!ok) {
                  const fc = await loadFailedChanges(db);
                  fc.domains.push(...appendItems);
                  await saveFailedChanges(db, fc);
                  throw new Error(`Failed to append items to existing list '${listName}'.`);
                }
              }
              const merged = await client.fetchListItems(existingRemote.id);
              await replaceCfListItems(db, existingRemote.id, merged);
              await upsertCfListMeta(db, {
                id: existingRemote.id,
                name: listName,
                part_number: parseListPartNumber(listName),
                item_count: merged.length,
                updated_at: existingRemote.updated_at ?? null,
                synced_at: ts,
              });
              added += appendItems.length;
            } else {
              const created = await client.createGatewayList(listName, chunk);
              await replaceCfListItems(db, created.id, chunk);
              await upsertCfListMeta(db, {
                id: created.id,
                name: listName,
                part_number: parseListPartNumber(listName),
                item_count: chunk.length,
                updated_at: created.updated_at ?? null,
                synced_at: ts,
              });
              added += chunk.length;
            }
          }
          return { added };
        },
      );
      totalAdded += batchStats.added;
    }
  }

  // Clean empty lists (update master rule before deleting list references)
  await runStep(step, `${stepPrefix}-clean-empty`, async () => {
    const lists = await getCfLists(db);
    const emptyLists = lists.filter((l) => l.item_count === 0);
    if (emptyLists.length === 0) return { deleted: 0 };

    const idsToRemove = new Set(emptyLists.map((l) => l.id));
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

    let deleted = 0;
    for (const lst of emptyLists) {
      try {
        const ok = await client.deleteGatewayList(lst.id);
        if (ok) {
          await deleteCfListLocal(db, lst.id);
          deleted++;
        } else {
          await appendFailedError(db, `Failed to delete list '${lst.name}'.`);
        }
      } catch (err) {
        const msg = errorMessage(err);
        await appendFailedError(db, `Error deleting list '${lst.name}': ${msg}`);
        if (!msg.toLowerCase().includes("used in a policy")) {
          throw err;
        }
      }
    }
    return { deleted };
  });

  return {
    added: totalAdded,
    removed: totalRemoved,
    changed: totalAdded > 0 || totalRemoved > 0,
  };
}

async function validateExpressionGroup(
  client: CloudflareGatewayClient,
  db: D1Database,
  expressions: readonly string[],
  policyName: string,
): Promise<{ validExpressions: string[]; fallbackDomains: string[] }> {
  const validExpressions: string[] = [];
  const fallbackDomains: string[] = [];
  const chunks = chunkExpressionsByBytes(expressions);

  for (const group of chunks) {
    let testRuleId: string | null = null;
    try {
      const created = await client.createGatewayRule({
        name: `Test_${policyName}_${validExpressions.length + 1}`,
        description: "Testing expression group",
        action: "allow",
        enabled: false,
        traffic: group.join(" or "),
        precedence: TEST_RULE_PRECEDENCE,
      });
      testRuleId = created.id;
      validExpressions.push(...group);
    } catch (err) {
      const fc = await loadFailedChanges(db);
      fc.regex.push(...group);
      fc.errors.push(`Error validating group for '${policyName}': ${errorMessage(err)}`);
      await saveFailedChanges(db, fc);
      fallbackDomains.push(...extractFallbackDomainsFromExpressions(group));
    } finally {
      if (testRuleId) {
        try {
          await client.deleteGatewayRule(testRuleId);
        } catch {
          // Best-effort cleanup matching tailencf.py
        }
      }
    }
  }

  return { validExpressions, fallbackDomains };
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

async function syncRegexPolicies(
  client: CloudflareGatewayClient,
  db: D1Database,
  expressions: readonly string[],
  action: "block" | "allow",
  ruleNamePrefix: string,
  precedenceBase: number,
  precedenceOffset: number,
  currentPolicies: CfPolicyRow[],
  config: SyncConfig,
): Promise<CfPolicyRow[]> {
  const existingMap = new Map(
    currentPolicies.filter((p) => p.name.startsWith(ruleNamePrefix)).map((p) => [p.name, p]),
  );
  const finalExpressions = Array.from(new Set(expressions)).sort();

  if (finalExpressions.length === 0 && existingMap.size === 0) {
    return currentPolicies;
  }

  const desiredChunks = chunkArray(finalExpressions, config.maxSelectorCount);
  const nextPolicies = currentPolicies.filter((p) => !p.name.startsWith(ruleNamePrefix));
  const desiredNames = new Set<string>();

  for (let i = 0; i < desiredChunks.length; i++) {
    const policyName = `${ruleNamePrefix} (Part ${i + 1})`;
    desiredNames.add(policyName);
    const { validExpressions } = await validateExpressionGroup(
      client,
      db,
      desiredChunks[i],
      policyName,
    );
    if (validExpressions.length === 0) continue;

    const traffic = validExpressions.join(" or ");
    const precedence = precedenceOffset + precedenceBase + i + 1;
    const payload = {
      name: policyName,
      description: `${action === "allow" ? "Allow" : "Block"} regex/wildcard rule, part ${policyName}.`,
      action,
      enabled: true,
      traffic,
      rule_settings: { block_page_enabled: false },
      precedence,
    };

    const existing = existingMap.get(policyName);
    const saved = existing
      ? await client.updateGatewayRule(existing.id, payload)
      : await client.createGatewayRule(payload);
    nextPolicies.push(policyRowFromRule(saved, traffic, validExpressions));
  }

  for (const [name, rule] of existingMap.entries()) {
    if (!desiredNames.has(name)) {
      await client.deleteGatewayRule(rule.id);
    }
  }

  return nextPolicies;
}

async function syncWhitelistDomainPolicies(
  client: CloudflareGatewayClient,
  db: D1Database,
  domains: readonly string[],
  precedenceOffset: number,
  currentPolicies: CfPolicyRow[],
  config: SyncConfig,
): Promise<CfPolicyRow[]> {
  const prefix = config.whitelistDomainRuleName;
  const existingMap = new Map(
    currentPolicies.filter((p) => p.name.startsWith(prefix)).map((p) => [p.name, p]),
  );
  const finalDomains = Array.from(new Set(domains)).sort();

  if (finalDomains.length === 0 && existingMap.size === 0) {
    return currentPolicies;
  }

  const chunks = chunkArray(finalDomains, config.maxInlineValues);
  const nextPolicies = currentPolicies.filter((p) => !p.name.startsWith(prefix));
  const desiredNames = new Set<string>();

  for (let i = 0; i < chunks.length; i++) {
    const policyName = `${prefix} (Part ${i + 1})`;
    desiredNames.add(policyName);
    const expr = buildInlineWhitelistExpression(chunks[i]);
    const { validExpressions } = await validateExpressionGroup(client, db, [expr], policyName);
    if (validExpressions.length === 0) {
      const fc = await loadFailedChanges(db);
      fc.domains.push(...chunks[i]);
      await saveFailedChanges(db, fc);
      continue;
    }

    const traffic = validExpressions[0];
    const precedence = precedenceOffset + PRECEDENCE_BASE_ALLOW_DOMAIN + i;
    const payload = {
      name: policyName,
      description: `Allow regex/wildcard rule, part ${policyName}.`,
      action: "allow",
      enabled: true,
      traffic,
      rule_settings: { block_page_enabled: false },
      precedence,
    };

    const existing = existingMap.get(policyName);
    const saved = existing
      ? await client.updateGatewayRule(existing.id, payload)
      : await client.createGatewayRule(payload);
    nextPolicies.push(policyRowFromRule(saved, traffic, [traffic]));
  }

  for (const [name, rule] of existingMap.entries()) {
    if (!desiredNames.has(name)) {
      await client.deleteGatewayRule(rule.id);
    }
  }

  return nextPolicies;
}

async function syncMasterBlockRule(
  client: CloudflareGatewayClient,
  config: SyncConfig,
  allRules: GatewayRule[],
  listIds: readonly string[],
  precedenceOffset: number,
): Promise<void> {
  const existing = allRules.find((r) => r.name === config.masterRuleName);

  if (listIds.length === 0) {
    if (existing) {
      await client.deleteGatewayRule(existing.id);
    }
    return;
  }

  const payload = {
    name: config.masterRuleName,
    description: "Master rule managed by this Worker.",
    action: "block",
    enabled: true,
    traffic: buildMasterTrafficExpression(listIds),
    rule_settings: { block_page_enabled: false },
    precedence: precedenceOffset + PRECEDENCE_BASE_BLOCK_MASTER,
  };

  if (existing) {
    await client.updateGatewayRule(existing.id, payload);
  } else {
    await client.createGatewayRule(payload);
  }
}

export interface SyncRunSummary {
  runId: string;
  status: "success" | "failed";
  error?: string;
  sourcesTotal: number;
  sourcesChanged: number;
  desiredCount: number;
  malformedCount: number;
  domainsAdded: number;
  domainsRemoved: number;
  managedLists: number;
}

/**
 * Full durable orchestration for downloading, filtering, storing in D1,
 * and syncing Cloudflare Gateway lists & policies.
 */
export async function runDomainSyncWorkflow(
  env: Env,
  runId: string,
  params: WorkflowParams,
  step: StepRunner,
  options?: { fetchImpl?: typeof fetch },
): Promise<SyncRunSummary> {
  const config = loadConfig(env);
  const fetchImpl = options?.fetchImpl ?? fetch;
  const db = env.DB;

  if (!config.accountId || !config.apiToken) {
    throw new CloudflareApiError("Missing CF_ACCOUNT_ID or CF_API_TOKEN configuration.");
  }

  const client = new CloudflareGatewayClient(config, fetchImpl);

  const init = await runStep(step, "init-run", async () => {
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
      `Run started. Sources: ${sources.length}, counter: ${syncRunsLeft}, forcePolicySync: ${forcePolicySync}`,
    );

    return {
      sources,
      syncRunsLeft,
      forcePolicySync,
    };
  });

  if (init.sources.length === 0) {
    const msg = "No enabled source URLs found in D1 'sources' table.";
    await runStep(step, "abort-no-sources", async () => {
      await appendFailedError(db, msg);
      await logSync(db, runId, "ERROR", msg);
      await updateSyncRun(db, runId, { status: "failed", error: msg, finished: true });
      await updateSyncState(db, getNextSyncCounter(init.syncRunsLeft, config.maxSyncRuns));
    });
    return {
      runId,
      status: "failed",
      error: msg,
      sourcesTotal: 0,
      sourcesChanged: 0,
      desiredCount: 0,
      malformedCount: 0,
      domainsAdded: 0,
      domainsRemoved: 0,
      managedLists: 0,
    };
  }

  const failedSources: Array<{ id: number; url: string; error: string }> = [];
  let totalStagedDomains = 0;

  for (const source of init.sources) {
    const result = await runStep(
      step,
      `fetch-source-${source.id}`,
      async () => {
        try {
          const headers: Record<string, string> = { "User-Agent": SOURCE_USER_AGENT };
          if (!params.forceRefreshSources) {
            if (source.etag) headers["If-None-Match"] = source.etag;
            if (source.last_modified) headers["If-Modified-Since"] = source.last_modified;
          }

          const res = await fetchImpl(source.url, {
            method: "GET",
            headers,
            signal: AbortSignal.timeout(config.sourceRequestTimeoutMs),
          });

          // See free-sync-runner.ts: a 304 proves our cached copy is current and must
          // not be gated on last_status, or one transient upstream error turns every
          // later 304 into a failed run.
          if (res.status === 304 && !params.forceRefreshSources) {
            await stageSourceResult(db, {
              runId,
              sourceId: source.id,
              changed: false,
              etag: source.etag,
              lastModified: source.last_modified,
              contentHash: source.content_hash,
              domains: [],
              malformedLines: [],
              domainCount: source.domain_count,
              malformedCount: source.malformed_count,
            });
            return {
              ok: true as const,
              changed: false,
              domainCount: source.domain_count,
              malformedCount: source.malformed_count,
            };
          }

          if (!res.ok) {
            const msg = `HTTP ${res.status} ${res.statusText}`;
            await markSourceError(db, source.id, msg);
            return { ok: false as const, error: msg };
          }

          const bodyText = await res.text();
          const contentHash = await sha256Hex(bodyText);
          const etag = res.headers.get("etag");
          const lastModified = res.headers.get("last-modified");

          // Matching hash ⇒ the staged data still describes this content regardless of
          // last_status; see free-sync-runner.ts for why the gate must not be there.
          if (!params.forceRefreshSources && source.content_hash === contentHash) {
            await stageSourceResult(db, {
              runId,
              sourceId: source.id,
              changed: false,
              etag: etag ?? source.etag,
              lastModified: lastModified ?? source.last_modified,
              contentHash,
              domains: [],
              malformedLines: [],
              domainCount: source.domain_count,
              malformedCount: source.malformed_count,
            });
            return {
              ok: true as const,
              changed: false,
              domainCount: source.domain_count,
              malformedCount: source.malformed_count,
            };
          }

          const parsed = parseSourceContent(bodyText);
          const domains = Array.from(parsed.domains).sort();
          const malformedLines = Array.from(parsed.malformedLines).sort();

          await stageSourceResult(db, {
            runId,
            sourceId: source.id,
            changed: true,
            etag,
            lastModified,
            contentHash,
            domains,
            malformedLines,
            domainCount: domains.length,
            malformedCount: malformedLines.length,
          });

          return {
            ok: true as const,
            changed: true,
            domainCount: domains.length,
            malformedCount: malformedLines.length,
          };
        } catch (err) {
          const msg = errorMessage(err);
          await markSourceError(db, source.id, msg);
          return { ok: false as const, error: msg };
        }
      },
      RETRY_TRANSIENT,
    );

    if (!result.ok) {
      failedSources.push({ id: source.id, url: source.url, error: result.error });
    } else {
      totalStagedDomains += result.domainCount;
    }
  }

  // All-or-nothing safety matching locdomain.py: abort before committing if any source failed
  if (failedSources.length > 0 || totalStagedDomains === 0) {
    const msg =
      failedSources.length > 0
        ? `Failed to fetch ${failedSources.length} source(s); keeping previous D1 & Cloudflare state.`
        : "No domains extracted from any source; keeping previous D1 & Cloudflare state.";

    await runStep(step, "abort-sources", async () => {
      await clearStagingForRun(db, runId);
      const fc = await loadFailedChanges(db);
      fc.errors.push(msg);
      for (const f of failedSources) {
        fc.errors.push(`${f.url}: ${f.error}`);
      }
      await saveFailedChanges(db, fc);
      await logSync(db, runId, "ERROR", msg);
      await updateSyncRun(db, runId, {
        status: "failed",
        error: msg,
        finished: true,
      });
      await updateSyncState(db, getNextSyncCounter(init.syncRunsLeft, config.maxSyncRuns));
    });

    return {
      runId,
      status: "failed",
      error: msg,
      sourcesTotal: init.sources.length,
      sourcesChanged: 0,
      desiredCount: 0,
      malformedCount: 0,
      domainsAdded: 0,
      domainsRemoved: 0,
      managedLists: 0,
    };
  }

  try {
    const buildStats = await runStep(step, "commit-sources-and-build-desired", async () => {
      const sourcesChanged = await commitStagedSources(db, runId);
      const malformedCount = await rebuildMalformedLines(db);
      const malformedLines = await getAllMalformedLines(db);
      const rules = extractRulesFromMalformedLines(malformedLines);

      const { desiredCount, conflictsRemoved } = await rebuildDesiredDomains(
        db,
        rules.whitelistDomains,
      );

      if (desiredCount === 0) {
        throw new Error("No valid blocklist domains remain after filtering and whitelist removal.");
      }
      if (desiredCount > config.maxDomainCount) {
        throw new Error(
          `Domain count (${desiredCount}) exceeds MAX_DOMAIN_COUNT limit (${config.maxDomainCount}).`,
        );
      }

      await updateSyncRun(db, runId, {
        sources_changed: sourcesChanged,
        desired_count: desiredCount,
        malformed_count: malformedCount,
        whitelist_domain_count: rules.whitelistDomains.length,
        whitelist_regex_count: rules.whitelistRegexExpressions.length,
        block_regex_count: rules.blockRegexExpressions.length,
        conflicts_removed: conflictsRemoved,
      });

      if (sourcesChanged > 0) {
        await updateSyncState(db, init.syncRunsLeft, { sourcesChangedAt: new Date().toISOString() });
      }

      await logSync(
        db,
        runId,
        "INFO",
        `Committed ${sourcesChanged} changed sources. Desired domains: ${desiredCount}, malformed: ${malformedCount}, whitelist conflicts removed: ${conflictsRemoved}.`,
      );

      return {
        sourcesChanged,
        desiredCount,
        malformedCount,
        conflictsRemoved,
      };
    });

    // Sync Cloudflare Gateway list snapshot into D1 (uses cached D1 items when metadata unchanged)
    await syncGatewayListsToD1(db, client, config, step, "sync-cf-lists", false);

    // Execute blocklist diff & apply plan
    const applyResult = await applyBlocklistPlan(db, client, config, step, "apply-plan");

    let managedListsCount = 0;
    if (applyResult.changed) {
      // Authoritative verification from Cloudflare
      const verifySync = await syncGatewayListsToD1(db, client, config, step, "verify-cf-lists", true);
      managedListsCount = verifySync.totalLists;

      const verifyDiff = await runStep(step, "verify-diff", async () => countBlocklistDiff(db));
      if (verifyDiff.missingCount > 0 || verifyDiff.extraCount > 0) {
        await runStep(step, "log-corrective-pass", async () => {
          await logSync(
            db,
            runId,
            "WARN",
            `Post-sync desync detected (missing: ${verifyDiff.missingCount}, extra: ${verifyDiff.extraCount}). Running one corrective pass.`,
          );
        });
        await applyBlocklistPlan(db, client, config, step, "corrective-plan");
        const reverify = await syncGatewayListsToD1(db, client, config, step, "reverify-cf-lists", true);
        managedListsCount = reverify.totalLists;
      }

      const finalDiff = await runStep(step, "final-diff-check", async () => countBlocklistDiff(db));
      await runStep(step, "record-blocklist-verification", async () => {
        const fc = await loadFailedChanges(db);
        if (finalDiff.missingCount > 0 || finalDiff.extraCount > 0) {
          const errMsg = `Blocklist still out of sync. Missing: ${finalDiff.missingCount}, extra: ${finalDiff.extraCount}.`;
          fc.errors.push(errMsg);
          const missingSample = await getMissingDomainsPage(db, 1000, 0);
          fc.domains = missingSample;
          await logSync(db, runId, "ERROR", errMsg);
        } else {
          fc.domains = [];
          fc.errors = [];
        }
        await saveFailedChanges(db, fc);
      });
    } else {
      const listsMeta = await runStep(step, "read-managed-list-count", async () => {
        const lists = await getCfLists(db);
        return { count: lists.length };
      });
      managedListsCount = listsMeta.count;
      await runStep(step, "clear-unchanged-errors", async () => {
        const fc = await loadFailedChanges(db);
        fc.domains = [];
        fc.errors = [];
        await saveFailedChanges(db, fc);
      });
    }

    // Sync policies (whitelist domains, master block rule, block regex, whitelist regex)
    await runStep(
      step,
      "sync-gateway-policies",
      async () => {
        const allRules = await client.listGatewayRules();
        const precedenceOffset = computeSafePrecedenceOffset(allRules, config);

        let policyState: CfPolicyRow[];
        if (init.forcePolicySync) {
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

        const malformedLines = await getAllMalformedLines(db);
        const extracted = extractRulesFromMalformedLines(malformedLines);

        if (extracted.invalidRegexLines.length > 0) {
          const fc = await loadFailedChanges(db);
          fc.regex.push(...extracted.invalidRegexLines);
          await saveFailedChanges(db, fc);
        }

        policyState = await syncWhitelistDomainPolicies(
          client,
          db,
          extracted.whitelistDomains,
          precedenceOffset,
          policyState,
          config,
        );

        const activeLists = await getCfLists(db);
        await syncMasterBlockRule(
          client,
          config,
          allRules,
          activeLists.filter((l) => l.item_count > 0).map((l) => l.id),
          precedenceOffset,
        );

        policyState = await syncRegexPolicies(
          client,
          db,
          extracted.blockRegexExpressions,
          "block",
          config.regexRuleName,
          PRECEDENCE_BASE_BLOCK_REGEX,
          precedenceOffset,
          policyState,
          config,
        );

        policyState = await syncRegexPolicies(
          client,
          db,
          extracted.whitelistRegexExpressions,
          "allow",
          config.whitelistRegexRuleName,
          PRECEDENCE_BASE_ALLOW_REGEX,
          precedenceOffset,
          policyState,
          config,
        );

        await replaceCfPolicies(db, policyState);
        await logSync(
          db,
          runId,
          "INFO",
          `Synced ${policyState.length} policies (precedence offset: ${precedenceOffset}).`,
        );

        return { policies: policyState.length, precedenceOffset };
      },
      RETRY_TRANSIENT,
    );

    // Finalize run state
    await runStep(step, "finalize-run", async () => {
      const fc = await loadFailedChanges(db);
      fc.state_uncertain = false;
      await saveFailedChanges(db, fc);

      const nextCounter = init.forcePolicySync
        ? config.maxSyncRuns
        : getNextSyncCounter(init.syncRunsLeft, config.maxSyncRuns);
      await updateSyncState(db, nextCounter, {
        lastSuccessAt: new Date().toISOString(),
        lastRunId: runId,
      });

      await updateSyncRun(db, runId, {
        status: "success",
        domains_added: applyResult.added,
        domains_removed: applyResult.removed,
        managed_lists: managedListsCount,
        finished: true,
      });
      await logSync(db, runId, "INFO", "Domain sync completed successfully.");
    });

    return {
      runId,
      status: "success",
      sourcesTotal: init.sources.length,
      sourcesChanged: buildStats.sourcesChanged,
      desiredCount: buildStats.desiredCount,
      malformedCount: buildStats.malformedCount,
      domainsAdded: applyResult.added,
      domainsRemoved: applyResult.removed,
      managedLists: managedListsCount,
    };
  } catch (err) {
    const msg = errorMessage(err);
    await runStep(step, "record-failure", async () => {
      await appendFailedError(db, `Unexpected error: ${msg}`);
      await logSync(db, runId, "ERROR", `Unexpected error: ${msg}`);
      await updateSyncRun(db, runId, { status: "failed", error: msg, finished: true });
      await updateSyncState(db, getNextSyncCounter(init.syncRunsLeft, config.maxSyncRuns));
    });
    throw err;
  }
}
