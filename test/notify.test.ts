import assert from "node:assert/strict";
import test from "node:test";
import { formatFailureNotice, notifySyncFailure, sendTelegramMessage } from "../src/notify.ts";
import type { Env } from "../src/types.ts";

const configuredEnv = {
  TELEGRAM_BOT_TOKEN: "bot-token",
  TELEGRAM_CHAT_ID: "999999999",
} as unknown as Env;

test("a failure notice carries the run id, phase and error", () => {
  const text = formatFailureNotice({
    runId: "7d6fa2d0",
    phase: "sync_cf_lists_meta",
    chainDepth: 9,
    error: "Exceeded MAX_CHAIN_DEPTH (100) at phase 'sync_cf_lists_meta'.",
    summary: {
      runId: "7d6fa2d0",
      status: "failed",
      sourcesTotal: 14,
      sourcesChanged: 3,
      desiredCount: 290043,
      malformedCount: 786,
      domainsAdded: 648,
      domainsRemoved: 940,
      managedLists: 291,
    },
  });

  assert.match(text, /7d6fa2d0/);
  assert.match(text, /sync_cf_lists_meta \(chain 9\)/);
  assert.match(text, /Exceeded MAX_CHAIN_DEPTH/);
  assert.match(text, /290043 domains, lists: 291/);
  assert.match(text, /added: 648, removed: 940/);
});

test("a failure notice stays inside Telegram's message limit", () => {
  const text = formatFailureNotice({ runId: "r", error: "x".repeat(10_000) });
  assert.ok(text.length <= 4000, `expected <= 4000 chars, got ${text.length}`);
});

test("sending without configured secrets is a no-op that reports why", async () => {
  let called = 0;
  const fetchImpl = (async () => {
    called++;
    return new Response("{}");
  }) as unknown as typeof fetch;

  const result = await sendTelegramMessage({} as Env, "hello", fetchImpl);

  assert.equal(result.ok, false);
  assert.match(result.error ?? "", /not configured/);
  assert.equal(called, 0, "no network call must be made without credentials");
});

test("a message is posted to the bot endpoint with the configured chat id", async () => {
  const seen: { url: string; body: unknown }[] = [];
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    seen.push({ url: String(input), body: JSON.parse(String(init?.body)) });
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  }) as unknown as typeof fetch;

  const result = await sendTelegramMessage(configuredEnv, "boom", fetchImpl);

  assert.equal(result.ok, true);
  assert.equal(seen.length, 1);
  assert.match(seen[0].url, /api\.telegram\.org\/botbot-token\/sendMessage$/);
  assert.deepEqual(seen[0].body, { chat_id: "999999999", text: "boom" });
});

test("a Telegram HTTP error is reported, not thrown", async () => {
  const fetchImpl = (async () =>
    new Response("Bad Request", { status: 400 })) as unknown as typeof fetch;

  const result = await sendTelegramMessage(configuredEnv, "boom", fetchImpl);

  assert.equal(result.ok, false);
  assert.match(result.error ?? "", /HTTP 400/);
});

test("notifySyncFailure never throws, even when the network is down", async () => {
  const fetchImpl = (async () => {
    throw new Error("network down");
  }) as unknown as typeof fetch;

  const result = await sendTelegramMessage(configuredEnv, "boom", fetchImpl);
  assert.equal(result.ok, false);
  assert.match(result.error ?? "", /network down/);

  await assert.doesNotReject(() =>
    notifySyncFailure(configuredEnv, { runId: "r", error: "e" }, fetchImpl),
  );
});
