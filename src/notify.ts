import type { Env } from "./types.ts";
import type { SyncRunSummary } from "./sync-runner.ts";

const TELEGRAM_SEND_URL = "https://api.telegram.org/bot";
/** Telegram hard-caps messages at 4096 characters. */
const MAX_MESSAGE_CHARS = 4000;

export interface FailureNotice {
  runId: string;
  phase?: string;
  chainDepth?: number;
  error: string;
  summary?: SyncRunSummary;
}

export function formatFailureNotice(notice: FailureNotice): string {
  const lines = [
    "🚨 Cloudflare Pihole — RUN FAILED",
    `run: ${notice.runId}`,
    `phase: ${notice.phase ?? "init"} (chain ${notice.chainDepth ?? 0})`,
    `error: ${notice.error}`,
  ];

  const summary = notice.summary;
  if (summary) {
    lines.push(
      `sources: ${summary.sourcesChanged}/${summary.sourcesTotal} changed`,
      `desired: ${summary.desiredCount} domains, lists: ${summary.managedLists}`,
      `added: ${summary.domainsAdded}, removed: ${summary.domainsRemoved}`,
    );
  }

  lines.push(`at: ${new Date().toISOString()}`);
  return lines.join("\n").slice(0, MAX_MESSAGE_CHARS);
}

/**
 * Sends one Telegram message. Returns a result instead of throwing so callers
 * can decide whether a delivery failure matters; the alert itself must never
 * replace or swallow the original sync error.
 */
export async function sendTelegramMessage(
  env: Env,
  text: string,
  fetchImpl: typeof fetch = fetch,
): Promise<{ ok: boolean; error?: string }> {
  const token = env.TELEGRAM_BOT_TOKEN?.trim();
  const chatId = env.TELEGRAM_CHAT_ID?.trim();
  if (!token || !chatId) {
    return { ok: false, error: "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not configured." };
  }

  try {
    const res = await fetchImpl(`${TELEGRAM_SEND_URL}${token}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      // Plain text on purpose: sync errors contain characters that would need
      // HTML escaping under parse_mode.
      body: JSON.stringify({ chat_id: chatId, text: text.slice(0, MAX_MESSAGE_CHARS) }),
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) {
      const body = await res.text().catch(() => "");
      return { ok: false, error: `Telegram sendMessage failed: HTTP ${res.status} ${body.slice(0, 300)}` };
    }
    return { ok: true };
  } catch (err) {
    return { ok: false, error: `Telegram sendMessage failed: ${err instanceof Error ? err.message : String(err)}` };
  }
}

/**
 * Best-effort alert for a failed sync run. Deliberately not wrapped in
 * `step.do`: it runs once, at the very end of the instance, and must not turn
 * into a retried step that could hide the real result.
 *
 * Costs one external subrequest, only ever on a failed run (the instance budget
 * leaves headroom under Workers' hard 50-subrequest cap).
 */
export async function notifySyncFailure(
  env: Env,
  notice: FailureNotice,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  const result = await sendTelegramMessage(env, formatFailureNotice(notice), fetchImpl);
  if (!result.ok) {
    console.error(`[notify] ${result.error}`);
  }
}
