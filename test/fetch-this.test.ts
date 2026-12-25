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

/**
 * Regression test: `fetch` must never be invoked as a method of the client.
 * Calling `this.fetchImpl(...)` passes the client instance as `this`, which workerd
 * rejects with `TypeError: Illegal invocation` (the sync then dies after ~42 s of
 * GET retries/backoff at phase `sync_cf_lists_meta`).
 */
test("CloudflareGatewayClient calls fetch without a receiver", async () => {
  const receivers: unknown[] = [];

  const fetchImpl = function (this: unknown): Promise<Response> {
    receivers.push(this);
    return Promise.resolve(
      new Response(JSON.stringify({ success: true, result: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
  } as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  const lists = await client.listGatewayLists();

  assert.deepEqual(lists, []);
  assert.equal(receivers.length, 1, "expected exactly one fetch call");
  assert.ok(
    receivers[0] === undefined || receivers[0] === globalThis,
    `fetch was called with a receiver (${String(receivers[0])}), which triggers ` +
      `"Illegal invocation" on Workers`,
  );
});
