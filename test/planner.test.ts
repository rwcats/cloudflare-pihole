import assert from "node:assert/strict";
import test from "node:test";
import {
  buildBlocklistPatchPlan,
  buildInlineWhitelistExpression,
  buildMasterTrafficExpression,
  chunkExpressionsByBytes,
  computeSafePrecedenceOffset,
  extractListIdsFromMasterTraffic,
  isManagedBlocklistName,
  normalizeFailedChanges,
  parseListPartNumber,
  shouldForcePolicySync,
} from "../src/sync-planner.ts";
import { loadConfig, type CfListRow, type Env } from "../src/types.ts";
import { createKvMock } from "./kv-mock.ts";

const config = loadConfig({
  DB: {} as D1Database,
  SOURCES_KV: createKvMock(),
  DOMAIN_SYNC_WORKFLOW: {} as Workflow<Record<string, unknown>>,
  CF_ACCOUNT_ID: "acc",
  CF_API_TOKEN: "tok",
});

test("managed blocklist name matching and part parsing", () => {
  assert.equal(isManagedBlocklistName("Hana's Fortress (Part 1)", "Hana's Fortress"), true);
  assert.equal(isManagedBlocklistName("Hana's Fortress (Part 289)", "Hana's Fortress"), true);
  assert.equal(isManagedBlocklistName("Hana's Fortress Manual", "Hana's Fortress"), false);
  assert.equal(isManagedBlocklistName("Hana's Fortress (Part A)", "Hana's Fortress"), false);
  assert.equal(parseListPartNumber("Hana's Fortress (Part 42)"), 42);
});

test("shouldForcePolicySync handles counter, pending retries, and transient errors", () => {
  assert.equal(
    shouldForcePolicySync(10, normalizeFailedChanges({ errors: ["503 Server Error"] })),
    false,
  );
  assert.equal(
    shouldForcePolicySync(0, normalizeFailedChanges({})),
    true,
  );
  assert.equal(
    shouldForcePolicySync(10, normalizeFailedChanges({ domains: ["a.com"] })),
    true,
  );
  assert.equal(
    shouldForcePolicySync(10, normalizeFailedChanges({ state_uncertain: true })),
    true,
  );
  assert.equal(
    shouldForcePolicySync(10, normalizeFailedChanges({ errors: ["Fatal schema mismatch"] })),
    true,
  );
});

test("computeSafePrecedenceOffset ignores script-managed rules", () => {
  const offset = computeSafePrecedenceOffset(
    [
      { id: "1", name: "My Manual Rule", action: "allow", precedence: 1500 },
      { id: "2", name: "Hana's Master Block Rule", action: "block", precedence: 9900 },
      { id: "3", name: "Hana's Regex Block Rule (Part 1)", action: "block", precedence: 5500 },
      { id: "4", name: "Another Manual", action: "block", precedence: 2200 },
    ],
    config,
  );
  assert.equal(offset, 2200);
});

test("master traffic expression round-trip and inline whitelist formatting", () => {
  const traffic = buildMasterTrafficExpression(["id-1", "id-2", "id-3"]);
  assert.equal(
    traffic,
    "any(dns.domains[*] in $id-1) or any(dns.domains[*] in $id-2) or any(dns.domains[*] in $id-3)",
  );
  assert.deepEqual(extractListIdsFromMasterTraffic(traffic), ["id-1", "id-2", "id-3"]);
  assert.equal(
    buildInlineWhitelistExpression(["a.com", "b.com"]),
    'any(dns.domains[*] in {"a.com" "b.com"})',
  );
});

test("chunkExpressionsByBytes respects byte limit", () => {
  const exprs = Array.from({ length: 10 }, (_, i) => `"${"a".repeat(20)}${i}"`);
  const chunks = chunkExpressionsByBytes(exprs, 55);
  assert.equal(chunks.length, 5);
  assert.deepEqual(chunks.flat(), exprs);
});

test("buildBlocklistPatchPlan reuses freed slots, creates new parts, and flags empty lists", () => {
  const existing: CfListRow[] = [
    { id: "L1", name: "Hana's Fortress (Part 1)", part_number: 1, item_count: 3, updated_at: null, synced_at: "" },
    { id: "L2", name: "Hana's Fortress (Part 2)", part_number: 2, item_count: 2, updated_at: null, synced_at: "" },
  ];
  const removals = new Map<string, string[]>([
    ["L1", ["old1.com"]],
    ["L2", ["old2.com", "old3.com"]],
  ]);
  const plan = buildBlocklistPatchPlan(
    existing,
    removals,
    ["new1.com", "new2.com", "new3.com", "new4.com", "new5.com"],
    3,
    "Hana's Fortress",
  );
  assert.equal(plan.patches.length, 2);
  assert.deepEqual(plan.patches[0].append, ["new1.com"]);
  assert.deepEqual(plan.patches[1].append, ["new2.com", "new3.com", "new4.com"]);
  assert.equal(plan.newLists.length, 1);
  assert.equal(plan.newLists[0].name, "Hana's Fortress (Part 3)");
  assert.deepEqual(plan.newLists[0].items, ["new5.com"]);
  assert.deepEqual(plan.emptyListIds, []);

  const shrinkPlan = buildBlocklistPatchPlan(
    existing,
    new Map([["L2", ["x.com", "y.com"]]]),
    [],
    3,
    "Hana's Fortress",
  );
  assert.deepEqual(shrinkPlan.emptyListIds, ["L2"]);
});
