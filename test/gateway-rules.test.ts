import assert from "node:assert/strict";
import test from "node:test";
import { CloudflareGatewayClient } from "../src/cloudflare-api.ts";
import { loadConfig, type Env } from "../src/types.ts";

const env = {
  CF_ACCOUNT_ID: "acc",
  CF_API_TOKEN: "tok",
  API_REQUEST_DELAY_MS: "0",
  LIST_SYNC_REQUEST_DELAY_MS: "0",
} as unknown as Env;

const MISSING_RULE_404 = JSON.stringify({
  success: false,
  errors: [{ code: 1102, message: "No rule with given ID found -> invalid rule id" }],
});

function json(body: string, status: number): Response {
  return new Response(body, { status, headers: { "Content-Type": "application/json" } });
}

// Production failure of 2027-01-01: the rules were purged from Cloudflare but D1's
// cf_policies still held their ids, so sync_policies PUT'd a dead id and the whole
// run died one phase before finalize.
test("updating a rule whose id Cloudflare no longer knows recreates it", async () => {
  const methods: string[] = [];
  const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
    const method = (init?.method ?? "GET").toUpperCase();
    methods.push(method);
    if (method === "PUT") return json(MISSING_RULE_404, 404);
    if (method === "POST") {
      const payload = JSON.parse(String(init?.body)) as Record<string, unknown>;
      return json(JSON.stringify({ success: true, result: { id: "fresh-id", ...payload } }), 200);
    }
    throw new Error(`unexpected ${method}`);
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  const rule = await client.updateGatewayRule("stale-id", {
    name: "Master Block Rule",
    action: "block",
    traffic: "true",
  });

  assert.deepEqual(methods, ["PUT", "POST"], "must fall back to creating, not just fail");
  assert.equal(rule.id, "fresh-id");
  assert.equal(rule.name, "Master Block Rule");
});

test("deleting a rule Cloudflare no longer has counts as done", async () => {
  const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
    assert.equal((init?.method ?? "GET").toUpperCase(), "DELETE");
    return json(MISSING_RULE_404, 404);
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  assert.equal(await client.deleteGatewayRule("stale-id"), true);
});

test("an unrelated 404 is still an error, not a silent recreate", async () => {
  const methods: string[] = [];
  const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
    methods.push((init?.method ?? "GET").toUpperCase());
    return json(JSON.stringify({ success: false, errors: [{ code: 7000, message: "not found" }] }), 404);
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  await assert.rejects(() => client.updateGatewayRule("stale-id", { name: "x", action: "block" }));
  assert.deepEqual(methods, ["PUT"], "must not create a duplicate for an unrelated failure");
});
