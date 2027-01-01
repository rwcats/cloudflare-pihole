import type {
  GatewayListItem,
  GatewayListSummary,
  GatewayRule,
  SyncConfig,
} from "./types.ts";

export interface CloudflareEnvelope<T> {
  success: boolean;
  result: T;
  errors?: Array<{ code?: number; message?: string }>;
  result_info?: {
    page?: number;
    per_page?: number;
    total_count?: number;
    total_pages?: number;
  };
}

export class CloudflareApiError extends Error {
  status?: number;
  details?: unknown;
  retryable: boolean;

  constructor(message: string, options?: { status?: number; details?: unknown; retryable?: boolean }) {
    super(message);
    this.name = "CloudflareApiError";
    this.status = options?.status;
    this.details = options?.details;
    this.retryable = options?.retryable ?? false;
  }
}

/**
 * Thrown by the injected `onExternalRequest` hook when this Worker instance's
 * subrequest budget is spent. Deliberately non-retryable: retrying would keep
 * issuing subrequests from the same invocation and trip Workers' hard cap
 * ("Too many subrequests by single Worker invocation"). Callers should chain
 * to a fresh Workflow instance instead, which gets a fresh budget.
 */
export class SubrequestBudgetExhaustedError extends CloudflareApiError {
  constructor(used: number, limit: number) {
    super(`Subrequest budget exhausted (${used}/${limit}); chain to a fresh instance to continue.`, {
      retryable: false,
    });
    this.name = "SubrequestBudgetExhaustedError";
  }
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Hard page ceiling: far more than any Gateway list collection legitimately needs. */
const MAX_FETCH_PAGES = 50;

function parseRetryAfterMs(header: string | null, attempt: number): number {
  if (header !== null) {
    const seconds = Number(header);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return Math.min(seconds * 1000, 60_000);
    }
  }
  return Math.min(2 ** (attempt + 1) * 1000, 30_000);
}

/**
 * Cloudflare's `{ success: false, errors: [{ code, message }] }` body is the only
 * place the real reason lives — "limit exceeded", "value already exists",
 * "invalid item" all come back as the same bare HTTP 400. `details` keeps the full
 * body, but every logger in this project records only `error.message`, so the code
 * and message were being dropped and HTTP 400s were undiagnosable.
 */
function summarizeCloudflareErrors(details: unknown): string {
  if (typeof details === "string") {
    return details ? `: ${details.slice(0, 300)}` : "";
  }
  if (details && typeof details === "object") {
    const errors = (details as { errors?: unknown }).errors;
    if (Array.isArray(errors) && errors.length > 0) {
      const parts = errors.map((error) => {
        if (error && typeof error === "object") {
          const { code, message } = error as { code?: unknown; message?: unknown };
          return `${code ?? "?"} ${message ?? JSON.stringify(error)}`;
        }
        return String(error);
      });
      return `: ${parts.join("; ").slice(0, 400)}`;
    }
    return `: ${JSON.stringify(details).slice(0, 300)}`;
  }
  return "";
}

export class CloudflareGatewayClient {
  private readonly baseUrl: string;
  private readonly config: SyncConfig;
  private readonly fetchImpl: typeof fetch;
  private readonly onExternalRequest?: () => void;

  constructor(
    config: SyncConfig,
    fetchImpl: typeof fetch = fetch,
    onExternalRequest?: () => void,
  ) {
    if (!config.accountId) {
      throw new CloudflareApiError("CF_ACCOUNT_ID is required.");
    }
    if (!config.apiToken) {
      throw new CloudflareApiError("CF_API_TOKEN is required.");
    }
    this.config = config;
    this.fetchImpl = fetchImpl;
    this.onExternalRequest = onExternalRequest;
    this.baseUrl = `https://api.cloudflare.com/client/v4/accounts/${config.accountId}/gateway`;
  }

  get listsUrl(): string {
    return `${this.baseUrl}/lists`;
  }

  get rulesUrl(): string {
    return `${this.baseUrl}/rules`;
  }

  async request<T>(
    method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE",
    url: string,
    body?: unknown,
    postCallSleepMs?: number,
  ): Promise<CloudflareEnvelope<T>> {
    const delayMs = postCallSleepMs ?? this.config.apiRequestDelayMs;
    const isGet = method === "GET";
    const maxTransportAttempts = isGet ? 5 : 1;
    const maxRateLimitAttempts = 5;

    let transportAttempt = 0;
    while (true) {
      transportAttempt++;
      try {
        let response: Response | null = null;
        for (let rlAttempt = 0; rlAttempt < maxRateLimitAttempts; rlAttempt++) {
          const headers: Record<string, string> = {
            Authorization: `Bearer ${this.config.apiToken}`,
            "Content-Type": "application/json",
          };
          const init: RequestInit = {
            method,
            headers,
            signal: AbortSignal.timeout(this.config.cfApiTimeoutMs),
          };
          if (body !== undefined) {
            init.body = JSON.stringify(body);
          }

          this.onExternalRequest?.();
          // Call fetch detached: invoking it as a method (`this.fetchImpl(...)`) passes the
          // client instance as `this` and workerd rejects it with "Illegal invocation".
          const doFetch: typeof fetch = this.fetchImpl;
          response = await doFetch(url, init);
          if (response.status !== 429) {
            break;
          }

          if (rlAttempt < maxRateLimitAttempts - 1) {
            const waitMs = parseRetryAfterMs(response.headers.get("Retry-After"), rlAttempt);
            await sleep(waitMs);
            continue;
          }

          const errBody = await response.text().catch(() => "");
          throw new CloudflareApiError(
            `Cloudflare API rate limited ${method} ${url} after ${maxRateLimitAttempts} attempts.`,
            { status: 429, details: errBody, retryable: true },
          );
        }

        if (!response) {
          throw new CloudflareApiError(`No response from ${method} ${url}`);
        }

        if (response.status === 401) {
          throw new CloudflareApiError("Authentication error: Invalid CF_API_TOKEN.", {
            status: 401,
            retryable: false,
          });
        }

        const remainingHeader = response.headers.get("X-RateLimit-Remaining");
        if (remainingHeader !== null) {
          const remaining = Number.parseInt(remainingHeader, 10);
          if (Number.isFinite(remaining) && remaining < 10) {
            await sleep(60_000);
          }
        }

        if (!response.ok) {
          let details: unknown;
          const rawText = await response.text().catch(() => "");
          try {
            details = JSON.parse(rawText);
          } catch {
            details = rawText;
          }
          const isRetryable = isGet && response.status >= 500;
          throw new CloudflareApiError(
            `Cloudflare API ${method} ${url} failed with HTTP ${response.status}${summarizeCloudflareErrors(details)}`,
            { status: response.status, details, retryable: isRetryable },
          );
        }

        if (delayMs > 0) {
          await sleep(delayMs);
        }

        if (response.status === 204) {
          return { success: true, result: undefined as T };
        }

        return (await response.json()) as CloudflareEnvelope<T>;
      } catch (error) {
        const shouldRetry =
          isGet &&
          transportAttempt < maxTransportAttempts &&
          (!(error instanceof CloudflareApiError) || error.retryable);

        if (!shouldRetry) {
          throw error;
        }
        const backoffMs = Math.min(4000 * 2 ** (transportAttempt - 1), 15_000);
        await sleep(backoffMs);
      }
    }
  }

  /**
   * Fetch every result page and reject incomplete/drifting Cloudflare snapshots.
   *
   * Guards against endpoints that ignore `page`/`per_page` entirely (observed on
   * `GET /gateway/lists`, which returns every list with no `result_info`): such a
   * response would otherwise never satisfy the "short page" termination check for
   * collections larger than `perPage`, so the loop ran until the Workflow's
   * subrequest budget was gone and the run chained forever.
   */
  async fetchAllPages<T>(url: string, perPage: number, context: string): Promise<T[]> {
    const allResults: T[] = [];
    let page = 1;
    let expectedTotal: number | null = null;
    let previousFirstKey: string | null = null;

    while (true) {
      if (page > MAX_FETCH_PAGES) {
        throw new CloudflareApiError(
          `Stopped after ${MAX_FETCH_PAGES} pages while ${context} (endpoint may be ignoring the page parameter).`,
        );
      }
      const separator = url.includes("?") ? "&" : "?";
      const response = await this.request<T[]>(
        "GET",
        `${url}${separator}page=${page}&per_page=${perPage}`,
        undefined,
        this.config.listSyncRequestDelayMs,
      );

      if (!response || !response.success) {
        throw new CloudflareApiError(`Failed to fetch page ${page} while ${context}.`);
      }

      // Cloudflare answers an empty page with `result: null` (observed on
      // /gateway/lists/{id}/items), which is not a malformed response.
      if (response.result !== null && response.result !== undefined && !Array.isArray(response.result)) {
        throw new CloudflareApiError(`Invalid paginated response on page ${page} while ${context}.`);
      }
      const pageResults: T[] = Array.isArray(response.result) ? response.result : [];

      const rawResultInfo = response.result_info;
      const info = rawResultInfo ?? {};
      if (typeof info.total_count === "number") {
        if (expectedTotal !== null && expectedTotal !== info.total_count) {
          throw new CloudflareApiError(`Cloudflare result count changed while ${context}.`);
        }
        expectedTotal = info.total_count;
      }

      const reportedPerPage =
        typeof info.per_page === "number" && info.per_page >= 1 ? info.per_page : perPage;

      if (typeof info.page === "number" && info.page !== page) {
        throw new CloudflareApiError(
          `Cloudflare returned page ${info.page} when page ${page} was requested while ${context}.`,
        );
      }

      allResults.push(...pageResults);

      // No pagination metadata at all => the endpoint handed back its complete
      // collection in one response, so there is no page 2 to ask for.
      if (rawResultInfo == null) break;

      // Endpoints that ignore the `page` parameter return the same first record
      // every time. Fail loudly rather than either spinning to the budget cap or
      // silently returning a truncated collection.
      const firstKey = JSON.stringify(pageResults[0] ?? null);
      if (page > 1 && firstKey === previousFirstKey) {
        throw new CloudflareApiError(
          `Page ${page} of ${context} is identical to page ${page - 1}; the page parameter appears to be ignored.`,
        );
      }
      previousFirstKey = firstKey;

      let isLastPage: boolean;
      if (typeof info.total_pages === "number") {
        isLastPage = page >= info.total_pages;
      } else if (expectedTotal !== null) {
        const pageCount = Math.ceil(expectedTotal / reportedPerPage);
        isLastPage = page >= pageCount;
      } else {
        isLastPage = pageResults.length < reportedPerPage;
      }

      if (isLastPage) {
        break;
      }
      if (pageResults.length === 0) {
        throw new CloudflareApiError(`Cloudflare returned an empty page before the end while ${context}.`);
      }
      page += 1;
    }

    if (expectedTotal !== null && allResults.length !== expectedTotal) {
      throw new CloudflareApiError(
        `Incomplete Cloudflare snapshot while ${context}: fetched ${allResults.length}/${expectedTotal} records.`,
      );
    }

    return allResults;
  }

  async listGatewayLists(): Promise<GatewayListSummary[]> {
    return this.fetchAllPages<GatewayListSummary>(
      this.listsUrl,
      100,
      "fetching Cloudflare lists",
    );
  }

  async fetchListItems(listId: string): Promise<string[]> {
    const items = await this.fetchAllPages<GatewayListItem>(
      `${this.listsUrl}/${listId}/items`,
      1000,
      `fetching items for list ${listId}`,
    );
    const normalized = new Set<string>();
    for (const item of items) {
      if (item && typeof item.value === "string") {
        const trimmed = item.value.trim().toLowerCase();
        if (trimmed) normalized.add(trimmed);
      }
    }
    return Array.from(normalized).sort();
  }

  async createGatewayList(name: string, items: readonly string[]): Promise<GatewayListSummary> {
    const res = await this.request<GatewayListSummary>("POST", this.listsUrl, {
      name,
      type: "DOMAIN",
      items: items.map((value) => ({ value })),
    });
    if (!res.success || !res.result?.id) {
      throw new CloudflareApiError(`Failed to create list '${name}'.`, { details: res });
    }
    return res.result;
  }

  async patchGatewayList(
    listId: string,
    payload: { append?: Array<{ value: string }>; remove?: string[] },
  ): Promise<boolean> {
    const res = await this.request<unknown>("PATCH", `${this.listsUrl}/${listId}`, payload);
    return Boolean(res.success);
  }

  async deleteGatewayList(listId: string): Promise<boolean> {
    const res = await this.request<unknown>("DELETE", `${this.listsUrl}/${listId}`);
    return Boolean(res.success);
  }

  async listGatewayRules(): Promise<GatewayRule[]> {
    const res = await this.request<GatewayRule[]>("GET", this.rulesUrl);
    if (!res.success || !Array.isArray(res.result)) {
      throw new CloudflareApiError("Failed to fetch policies from Cloudflare.", { details: res });
    }
    return res.result;
  }

  async createGatewayRule(payload: Omit<GatewayRule, "id">): Promise<GatewayRule> {
    const res = await this.request<GatewayRule>("POST", this.rulesUrl, payload);
    if (!res.success || !res.result?.id) {
      throw new CloudflareApiError(`Failed to create rule '${payload.name}'.`, { details: res });
    }
    return res.result;
  }

  async updateGatewayRule(ruleId: string, payload: Omit<GatewayRule, "id">): Promise<GatewayRule> {
    try {
      const res = await this.request<GatewayRule>("PUT", `${this.rulesUrl}/${ruleId}`, payload);
      if (!res.success) {
        throw new CloudflareApiError(`Failed to update rule '${payload.name}'.`, { details: res });
      }
      return res.result ?? { ...payload, id: ruleId };
    } catch (err) {
      // The id came from D1's cf_policies cache and the rule has since disappeared
      // (Dashboard edit, or a bulk purge). Cloudflare answers 404/1102 "No rule with
      // given ID" — the rule still has to exist, so create it rather than failing the
      // whole run on a stale cache entry.
      if (!isMissingRuleError(err)) throw err;
      return this.createGatewayRule(payload);
    }
  }

  async deleteGatewayRule(ruleId: string): Promise<boolean> {
    try {
      const res = await this.request<unknown>("DELETE", `${this.rulesUrl}/${ruleId}`);
      return Boolean(res.success);
    } catch (err) {
      // Already gone is the desired end state for a delete.
      if (!isMissingRuleError(err)) throw err;
      return true;
    }
  }
}

/**
 * Cloudflare's "this id does not exist" answer: HTTP 404 carrying error 1102,
 * `No rule with given ID found -> invalid rule id`.
 */
function isMissingRuleError(err: unknown): boolean {
  if (!(err instanceof CloudflareApiError) || err.status !== 404) return false;
  const details = err.details;
  if (details && typeof details === "object") {
    const errors = (details as { errors?: Array<{ code?: number; message?: string }> }).errors;
    if (Array.isArray(errors)) {
      return errors.some(
        (e) => e?.code === 1102 || /no rule with given id/i.test(e?.message ?? ""),
      );
    }
  }
  return /no rule with given id/i.test(err.message);
}
