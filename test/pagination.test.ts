import assert from "node:assert/strict";
import test from "node:test";
import { CloudflareApiError, CloudflareGatewayClient } from "../src/cloudflare-api.ts";
import { loadConfig, type Env } from "../src/types.ts";

const env = {
  CF_ACCOUNT_ID: "acc",
  CF_API_TOKEN: "tok",
  API_REQUEST_DELAY_MS: "0",
  LIST_SYNC_REQUEST_DELAY_MS: "0",
} as unknown as Env;

function jsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

/**
 * Regression: `GET /gateway/lists` honours neither `page` nor `per_page` and
 * answers with every list plus `result_info: null`. The original termination
 * check (`result.length < perPage`) is false for 291 lists, so the loop never
 * stopped: each Workflow instance burned its whole 35-subrequest budget in
 * ~45 s, chained, and the run died on MAX_CHAIN_DEPTH after ~10 hours.
 */
test("an endpoint that ignores page and reports no result_info is read exactly once", async () => {
  const lists = Array.from({ length: 291 }, (_, i) => ({
    id: `id-${i}`,
    name: `Pihole Blocklist (Part ${i + 1})`,
    type: "DOMAIN",
  }));

  let calls = 0;
  const fetchImpl = (async () => {
    calls++;
    return jsonResponse({ success: true, result: lists, result_info: null });
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  const got = await client.listGatewayLists();

  assert.equal(got.length, 291);
  assert.equal(calls, 1, "an endpoint without result_info must not be paginated");
});

test("a genuinely paginated endpoint is still walked to the last page", async () => {
  const fetchImpl = (async (input: RequestInfo | URL) => {
    const page = Number(new URL(String(input)).searchParams.get("page"));
    const records =
      page === 1
        ? [{ value: "a0" }, { value: "a1" }]
        : [{ value: "b0" }];
    return jsonResponse({
      success: true,
      result: records,
      result_info: {
        page,
        per_page: 2,
        count: records.length,
        total_count: 3,
        total_pages: 2,
      },
    });
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  const items = await client.fetchListItems("list-1");

  // fetchListItems normalizes: trim, lowercase, dedupe, sort.
  assert.deepEqual(items, ["a0", "a1", "b0"]);
});

test("an endpoint that keeps handing back the same page fails loudly instead of spinning", async () => {
  const records = [{ value: "x0" }, { value: "x1" }, { value: "x2" }];
  let calls = 0;
  const fetchImpl = (async () => {
    calls++;
    // Claims 33 pages but returns the same records every time, and omits the
    // `page` field that would otherwise be caught by the page-mismatch check.
    return jsonResponse({
      success: true,
      result: records,
      result_info: { per_page: 3, count: 3, total_count: 99, total_pages: 33 },
    });
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);

  // Silently returning 6 of the claimed 99 records would corrupt the sync, so
  // the non-advancing page must surface as an error instead.
  await assert.rejects(
    () => client.listGatewayLists(),
    (err: unknown) =>
      err instanceof CloudflareApiError && /identical to page/.test(err.message),
  );
  assert.equal(calls, 2, "the second identical page is the signal to stop");
});

test("pagination is capped so a runaway endpoint cannot spend the subrequest budget", async () => {
  let calls = 0;
  const fetchImpl = (async () => {
    calls++;
    return jsonResponse({
      success: true,
      result: [{ value: `v${calls}` }],
      // Never-ending, but every page is distinct so the repeat guard won't fire.
      result_info: { page: calls, per_page: 1, count: 1, total_count: 10_000, total_pages: 10_000 },
    });
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);

  await assert.rejects(
    () => client.listGatewayLists(),
    (err: unknown) => err instanceof CloudflareApiError && /Stopped after \d+ pages/.test(err.message),
  );
  assert.ok(calls > 1 && calls <= 51, `expected the page ceiling to fire, got ${calls} calls`);
});

test("an empty page reported as result: null is treated as an empty page", async () => {
  const fetchImpl = (async (input: RequestInfo | URL) => {
    const page = Number(new URL(String(input)).searchParams.get("page"));
    if (page === 1) {
      return jsonResponse({
        success: true,
        result: [{ value: "only" }],
        // Contrived but legal: the endpoint claims a second page that is empty.
        result_info: { page: 1, per_page: 1, count: 1, total_count: 1, total_pages: 2 },
      });
    }
    // Cloudflare answers an empty page with `result: null`, not `[]`.
    return jsonResponse({
      success: true,
      result: null,
      result_info: { page: 2, per_page: 1, count: 0, total_count: 1, total_pages: 1 },
    });
  }) as unknown as typeof fetch;

  const client = new CloudflareGatewayClient(loadConfig(env), fetchImpl);
  const got = await client.fetchListItems("list-1");

  assert.deepEqual(got, ["only"]);
});
