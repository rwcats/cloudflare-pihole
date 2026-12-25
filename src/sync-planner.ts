import {
  MAX_EXPRESSION_CHUNK_BYTES,
  TRANSIENT_ERROR_MARKERS,
  type CfListRow,
  type FailedChanges,
  type GatewayRule,
  type SyncConfig,
} from "./types.ts";

export function dedupeStrings(values: readonly string[] | undefined, lowercase = false): string[] {
  const result: string[] = [];
  const seen = new Set<string>();
  for (const raw of values ?? []) {
    if (typeof raw !== "string") continue;
    let cleaned = raw.trim();
    if (!cleaned) continue;
    if (lowercase) cleaned = cleaned.toLowerCase();
    if (seen.has(cleaned)) continue;
    seen.add(cleaned);
    result.push(cleaned);
  }
  return result;
}

export function normalizeFailedChanges(input: Partial<FailedChanges> | null | undefined): FailedChanges {
  return {
    domains: dedupeStrings(input?.domains, true),
    regex: dedupeStrings(input?.regex),
    errors: dedupeStrings(input?.errors),
    state_uncertain: Boolean(input?.state_uncertain),
  };
}

export function hasNonTransientErrors(errors: readonly string[]): boolean {
  for (const error of errors) {
    const normalized = String(error).toLowerCase();
    if (TRANSIENT_ERROR_MARKERS.some((marker) => normalized.includes(marker))) {
      continue;
    }
    return true;
  }
  return false;
}

export function shouldForcePolicySync(syncRunsLeft: number, failedChanges: FailedChanges): boolean {
  if (syncRunsLeft <= 0) return true;
  return (
    failedChanges.domains.length > 0 ||
    failedChanges.regex.length > 0 ||
    failedChanges.state_uncertain ||
    hasNonTransientErrors(failedChanges.errors)
  );
}

export function getNextSyncCounter(syncRunsLeft: number, maxSyncRuns: number): number {
  if (!Number.isFinite(syncRunsLeft)) return maxSyncRuns - 1;
  return Math.trunc(syncRunsLeft) - 1;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function isManagedBlocklistName(name: string, baseListName: string): boolean {
  if (typeof name !== "string") return false;
  const pattern = new RegExp(`^${escapeRegExp(baseListName)} \\(Part \\d+\\)$`);
  return pattern.test(name);
}

export function parseListPartNumber(name: string): number {
  const match = name.match(/\(Part (\d+)\)$/);
  if (match) return Number.parseInt(match[1], 10);
  const digits = name.replace(/\D+/g, "");
  return digits ? Number.parseInt(digits, 10) : 0;
}

export function computeSafePrecedenceOffset(
  rules: readonly GatewayRule[],
  config: SyncConfig,
): number {
  const scriptPrefixes = [
    config.regexRuleName,
    config.whitelistRegexRuleName,
    config.whitelistDomainRuleName,
    config.masterRuleName,
  ];
  let maxManual = 0;
  for (const rule of rules) {
    const name = rule.name ?? "";
    if (scriptPrefixes.some((prefix) => name.startsWith(prefix))) {
      continue;
    }
    if (typeof rule.precedence === "number" && Number.isInteger(rule.precedence) && rule.precedence > maxManual) {
      maxManual = rule.precedence;
    }
  }
  return maxManual;
}

export function buildMasterTrafficExpression(listIds: readonly string[]): string {
  return listIds.map((id) => `any(dns.domains[*] in $${id})`).join(" or ");
}

export function extractListIdsFromMasterTraffic(traffic: string): string[] {
  const ids: string[] = [];
  for (const expr of traffic.split(" or ")) {
    if (!expr.includes("any(dns.domains[*] in $")) continue;
    const afterDollar = expr.split("$")[1];
    if (!afterDollar) continue;
    const id = afterDollar.split(")")[0]?.trim();
    if (id) ids.push(id);
  }
  return ids;
}

export function chunkArray<T>(items: readonly T[], size: number): T[][] {
  if (size <= 0) throw new Error("Chunk size must be positive");
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

const textEncoder = new TextEncoder();

export function chunkExpressionsByBytes(
  expressions: readonly string[],
  maxBytes = MAX_EXPRESSION_CHUNK_BYTES,
): string[][] {
  const chunks: string[][] = [];
  let current: string[] = [];
  let currentSize = 0;

  for (const expr of expressions) {
    const size = textEncoder.encode(expr).byteLength;
    if (current.length > 0 && currentSize + size > maxBytes) {
      chunks.push(current);
      current = [expr];
      currentSize = size;
    } else {
      current.push(expr);
      currentSize += size;
    }
  }

  if (current.length > 0) {
    chunks.push(current);
  }
  return chunks;
}

export function buildInlineWhitelistExpression(domains: readonly string[]): string {
  return `any(dns.domains[*] in {${domains.map((d) => `"${d}"`).join(" ")}})`;
}

export function extractFallbackDomainsFromExpressions(expressions: readonly string[]): string[] {
  const fallbacks: string[] = [];
  for (const expr of expressions) {
    const candidate = expr
      .replace(/^any\(dns\.domains\[\*\] matches "([^"]+)"\)$/, "$1")
      .replace(/\\\./g, ".")
      .replace(/\.\*/g, "example");
    if (/^[a-zA-Z0-9\-.]+$/.test(candidate)) {
      fallbacks.push(candidate);
    }
  }
  return fallbacks;
}

export interface ListPatchPlan {
  patches: Array<{
    listId: string;
    name: string;
    remove: string[];
    append: string[];
    expectedFinalCount: number;
  }>;
  newLists: Array<{
    name: string;
    partNumber: number;
    items: string[];
  }>;
  emptyListIds: string[];
}

/**
 * Compute per-list PATCH plans and new `(Part N)` lists from diff arrays.
 * Pure helper used by both tests and the workflow (with D1 supplying the exact diffs).
 */
export function buildBlocklistPatchPlan(
  existingLists: readonly CfListRow[],
  removalsByList: Map<string, string[]>,
  domainsToAdd: readonly string[],
  listItemLimit: number,
  baseListName: string,
): ListPatchPlan {
  const sortedLists = [...existingLists].sort((a, b) => a.part_number - b.part_number);
  const patches: ListPatchPlan["patches"] = [];
  const emptyListIds: string[] = [];

  let addCursor = 0;
  let maxPart = 0;

  for (const list of sortedLists) {
    if (list.part_number > maxPart) maxPart = list.part_number;
    const toRemove = removalsByList.get(list.id) ?? [];
    const remainingAfterRemove = Math.max(0, list.item_count - toRemove.length);
    const freeSlots = Math.max(0, listItemLimit - remainingAfterRemove);
    const toAppend =
      addCursor < domainsToAdd.length && freeSlots > 0
        ? domainsToAdd.slice(addCursor, addCursor + freeSlots)
        : [];
    addCursor += toAppend.length;

    const expectedFinalCount = remainingAfterRemove + toAppend.length;
    if (toRemove.length > 0 || toAppend.length > 0) {
      patches.push({
        listId: list.id,
        name: list.name,
        remove: toRemove,
        append: toAppend,
        expectedFinalCount,
      });
    }
    if (expectedFinalCount === 0) {
      emptyListIds.push(list.id);
    }
  }

  const newLists: ListPatchPlan["newLists"] = [];
  if (addCursor < domainsToAdd.length) {
    const remainingChunks = chunkArray(domainsToAdd.slice(addCursor), listItemLimit);
    for (let i = 0; i < remainingChunks.length; i++) {
      const partNumber = maxPart + i + 1;
      newLists.push({
        name: `${baseListName} (Part ${partNumber})`,
        partNumber,
        items: remainingChunks[i],
      });
    }
  }

  return { patches, newLists, emptyListIds };
}

export async function sha256Hex(text: string): Promise<string> {
  const data = textEncoder.encode(text);
  const digest = await crypto.subtle.digest("SHA-256", data);
  const bytes = new Uint8Array(digest);
  let hex = "";
  for (let i = 0; i < bytes.length; i++) {
    hex += bytes[i].toString(16).padStart(2, "0");
  }
  return hex;
}

/**
 * Deterministic fast FNV-1a 32-bit hash bucket assignment.
 * Partitioning 300k domains into 64 buckets (~4,700 domains/bucket) lets each
 * Workers Free step dedupe, sort, and diff within the 10 ms CPU budget.
 */
export function fnv1aBucket(value: string, bucketCount: number): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < value.length; i++) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0) % bucketCount;
}

/**
 * Split raw source text into chunks of roughly `maxChunkChars` on newline
 * boundaries so no domain line is cut in half.
 */
export function splitTextAtNewlineChunks(text: string, maxChunkChars: number): string[] {
  if (!text) return [];
  if (text.length <= maxChunkChars) return [text];

  const chunks: string[] = [];
  let start = 0;
  while (start < text.length) {
    let end = start + maxChunkChars;
    if (end >= text.length) {
      chunks.push(text.slice(start));
      break;
    }
    const nextNewline = text.indexOf("\n", end);
    if (nextNewline === -1) {
      chunks.push(text.slice(start));
      break;
    }
    chunks.push(text.slice(start, nextNewline + 1));
    start = nextNewline + 1;
  }
  return chunks;
}

export function packLines(lines: readonly string[]): string {
  return lines.length > 0 ? lines.join("\n") : "";
}

export function unpackLines(text: string): string[] {
  if (!text) return [];
  return text.split("\n").filter((line) => line.length > 0);
}

/**
 * Compute exact delta between two sorted unique string arrays in O(n + m).
 */
export function diffSortedDomains(
  desired: readonly string[],
  applied: readonly string[],
): { toAdd: string[]; toRemove: string[] } {
  const toAdd: string[] = [];
  const toRemove: string[] = [];
  let i = 0;
  let j = 0;
  while (i < desired.length && j < applied.length) {
    const a = desired[i];
    const b = applied[j];
    if (a === b) {
      i++;
      j++;
    } else if (a < b) {
      toAdd.push(a);
      i++;
    } else {
      toRemove.push(b);
      j++;
    }
  }
  while (i < desired.length) toAdd.push(desired[i++]);
  while (j < applied.length) toRemove.push(applied[j++]);
  return { toAdd, toRemove };
}

/**
 * Tracks external HTTP subrequests used within a single Workflow instance.
 * Workers Free allows at most 50 external subrequests per instance; we enforce
 * a lower safe budget (default 35) and chain to a fresh instance before hitting 50.
 */
export class SubrequestBudget {
  private usedCount = 0;
  readonly limit: number;

  constructor(limit: number) {
    this.limit = Math.max(1, limit);
  }

  get used(): number {
    return this.usedCount;
  }

  get remaining(): number {
    return Math.max(0, this.limit - this.usedCount);
  }

  hasCapacity(needed = 1): boolean {
    return this.usedCount + needed <= this.limit;
  }

  consume(count = 1): void {
    this.usedCount += count;
  }
}
