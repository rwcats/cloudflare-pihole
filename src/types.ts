export interface Env {
  DB: D1Database;
  /** Authoritative list of source URLs (JSON document, see sources-kv.ts). */
  SOURCES_KV: KVNamespace;
  DOMAIN_SYNC_WORKFLOW: Workflow<WorkflowParams>;

  // Required secrets / account identifiers (configure via wrangler secret put / vars)
  CF_ACCOUNT_ID: string;
  CF_API_TOKEN: string;
  ADMIN_TOKEN?: string;

  // Optional Telegram alerting — set as secrets, never as plain vars:
  //   npx wrangler secret put TELEGRAM_BOT_TOKEN
  //   npx wrangler secret put TELEGRAM_CHAT_ID
  TELEGRAM_BOT_TOKEN?: string;
  TELEGRAM_CHAT_ID?: string;

  // Optional tuning vars (defined in wrangler.jsonc)
  FREE_TIER_MODE?: string;
  MAX_MANAGED_LISTS?: string;
  MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE?: string;
  DEDUPE_BUCKETS?: string;
  RAW_CHUNK_BYTES?: string;
  MAX_CHAIN_DEPTH?: string;
  BASE_LIST_NAME?: string;
  MASTER_RULE_NAME?: string;
  REGEX_RULE_NAME?: string;
  WHITELIST_REGEX_RULE_NAME?: string;
  WHITELIST_DOMAIN_RULE_NAME?: string;
  LIST_ITEM_LIMIT?: string;
  MAX_DOMAIN_COUNT?: string;
  MAX_SYNC_RUNS?: string;
  MAX_SELECTOR_COUNT?: string;
  MAX_INLINE_VALUES?: string;
  SOURCE_REQUEST_TIMEOUT_MS?: string;
  CF_API_TIMEOUT_MS?: string;
  API_REQUEST_DELAY_MS?: string;
  LIST_SYNC_REQUEST_DELAY_MS?: string;
}

export type WorkflowPhase =
  | "init"
  | "fetch_sources"
  | "parse_sources"
  | "commit_sources"
  | "build_buckets"
  | "sync_cf_lists_meta"
  | "sync_cf_list_items"
  | "reconcile_applied"
  | "apply_ops"
  | "clean_empty"
  | "sync_policies"
  | "finalize";

export interface WorkflowParams {
  trigger?: "schedule" | "manual" | "api" | "chain";
  forcePolicySync?: boolean;
  forceRefreshSources?: boolean;
  // Chained Free-tier continuation metadata
  runId?: string;
  phase?: WorkflowPhase;
  chainDepth?: number;
}

export interface SyncConfig {
  accountId: string;
  apiToken: string;
  freeTierMode: boolean;
  maxManagedLists: number;
  maxExternalSubrequestsPerInstance: number;
  dedupeBuckets: number;
  rawChunkBytes: number;
  maxChainDepth: number;
  baseListName: string;
  masterRuleName: string;
  regexRuleName: string;
  whitelistRegexRuleName: string;
  whitelistDomainRuleName: string;
  listItemLimit: number;
  maxDomainCount: number;
  maxSyncRuns: number;
  maxSelectorCount: number;
  maxInlineValues: number;
  sourceRequestTimeoutMs: number;
  cfApiTimeoutMs: number;
  apiRequestDelayMs: number;
  listSyncRequestDelayMs: number;
}

export const PRECEDENCE_BASE_ALLOW_DOMAIN = 1;
export const PRECEDENCE_BASE_ALLOW_REGEX = 100;
export const PRECEDENCE_BASE_BLOCK_REGEX = 500;
export const PRECEDENCE_BASE_BLOCK_MASTER = 900;
export const TEST_RULE_PRECEDENCE = 99999;
export const MAX_EXPRESSION_CHUNK_BYTES = 100_000;

export const TRANSIENT_ERROR_MARKERS = [
  "503 server error",
  "service unavailable",
  "upstream connect error",
  "connection termination",
  "timed out",
  "connection reset",
] as const;

export const IGNORED_HOSTS = new Set<string>([
  "localhost",
  "localhost.localdomain",
  "local",
  "broadcasthost",
  "ip6-localhost",
  "ip6-loopback",
  "ip6-localnet",
  "ip6-mcastprefix",
  "ip6-allnodes",
  "ip6-allrouters",
  "ip6-allhosts",
]);

function parsePositiveInt(value: string | undefined, fallback: number): number {
  if (!value) return fallback;
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parseNonNegativeInt(value: string | undefined, fallback: number): number {
  if (value === undefined || value === "") return fallback;
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

export function loadConfig(env: Env): SyncConfig {
  const freeTierRaw = env.FREE_TIER_MODE?.trim().toLowerCase();
  const freeTierMode = freeTierRaw === undefined || freeTierRaw === "" ? true : freeTierRaw !== "false" && freeTierRaw !== "0";

  return {
    accountId: (env.CF_ACCOUNT_ID ?? "").trim(),
    apiToken: (env.CF_API_TOKEN ?? "").trim(),
    freeTierMode,
    maxManagedLists: parsePositiveInt(env.MAX_MANAGED_LISTS, 300),
    maxExternalSubrequestsPerInstance: parsePositiveInt(env.MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE, 35),
    dedupeBuckets: parsePositiveInt(env.DEDUPE_BUCKETS, 64),
    rawChunkBytes: parsePositiveInt(env.RAW_CHUNK_BYTES, 131_072),
    maxChainDepth: parsePositiveInt(env.MAX_CHAIN_DEPTH, 100),
    baseListName: env.BASE_LIST_NAME?.trim() || "Hana's Fortress",
    masterRuleName: env.MASTER_RULE_NAME?.trim() || "Hana's Master Block Rule",
    regexRuleName: env.REGEX_RULE_NAME?.trim() || "Hana's Regex Block Rule",
    whitelistRegexRuleName:
      env.WHITELIST_REGEX_RULE_NAME?.trim() || "Hana's Whitelist Regex Allow Rule",
    whitelistDomainRuleName:
      env.WHITELIST_DOMAIN_RULE_NAME?.trim() || "Hana's Whitelist Domain Allow Rule",
    listItemLimit: parsePositiveInt(env.LIST_ITEM_LIMIT, 1000),
    maxDomainCount: parsePositiveInt(env.MAX_DOMAIN_COUNT, 300_000),
    maxSyncRuns: parsePositiveInt(env.MAX_SYNC_RUNS, 100),
    maxSelectorCount: parsePositiveInt(env.MAX_SELECTOR_COUNT, 500),
    maxInlineValues: parsePositiveInt(env.MAX_INLINE_VALUES, 100),
    sourceRequestTimeoutMs: parsePositiveInt(env.SOURCE_REQUEST_TIMEOUT_MS, 20_000),
    cfApiTimeoutMs: parsePositiveInt(env.CF_API_TIMEOUT_MS, 45_000),
    apiRequestDelayMs: parseNonNegativeInt(env.API_REQUEST_DELAY_MS, 200),
    listSyncRequestDelayMs: parseNonNegativeInt(env.LIST_SYNC_REQUEST_DELAY_MS, 250),
  };
}

export interface SourceRow {
  id: number;
  url: string;
  enabled: number;
  etag: string | null;
  last_modified: string | null;
  content_hash: string | null;
  domain_count: number;
  malformed_count: number;
  last_fetched_at: string | null;
  last_status: string | null;
  last_error: string | null;
}

export interface FailedChanges {
  domains: string[];
  regex: string[];
  errors: string[];
  state_uncertain: boolean;
}

export interface CfListRow {
  id: string;
  name: string;
  part_number: number;
  item_count: number;
  updated_at: string | null;
  synced_at: string;
}

export interface CfPolicyRow {
  name: string;
  id: string;
  action: string;
  precedence: number | null;
  traffic: string;
  expressions_json: string;
  updated_at: string;
}

export interface GatewayListSummary {
  id: string;
  name: string;
  type: string;
  count?: number;
  updated_at?: string;
}

export interface GatewayListItem {
  value: string;
  description?: string;
}

export interface GatewayRule {
  id: string;
  name: string;
  description?: string;
  action: string;
  enabled?: boolean;
  traffic?: string;
  precedence?: number;
  rule_settings?: Record<string, unknown>;
}
