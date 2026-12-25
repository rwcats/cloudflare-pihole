# Cloudflare Pihole

> Aggregate ad-block domain lists from multiple sources, deduplicate them, and push the result into **Cloudflare Gateway blocklists** — automatically every 12 hours. Runs entirely on the **Workers Free** tier.

This is a serverless rewrite of two legacy Python scripts (`locdomain.py`, `tailencf.py`) into **Cloudflare Worker** + **Cloudflare Workflows** + **Cloudflare D1** + **Workers KV**. No server, no external cron — everything lives in a single Worker.

**Features**

- 📥 Reads **14 sources** (hosts / ABP / wildcard) and extracts clean domains (drops IPs, junk hosts, inline comments)
- 🚫 **Two-way sync** with Cloudflare — hand edits on the Dashboard (add/remove a domain, delete a list) are repaired on the next run
- 🪣 Deduplicates with **64 FNV-1a buckets**, packing **290,000+ domains** into **291 lists × 1,000**
- 🛍️ Splits **whitelists** (`@@` lines) into a Gateway *Allow* rule and regexes into *Block* rules
- 🔗 **Self-chaining workflows**: each Workflow instance stays ≤ 35 subrequests (the Free cap is 50), then hands its cursor to a fresh instance
- 🛡️ Data guards: if D1 looks broken the run **aborts** — it never wipes Cloudflare from bad data
- 🔔 Failure alerts via **Telegram**
- ⏰ **12-hour Cron Trigger** (available on the Free plan — unlike Workflow `schedules`, which are Paid-only)

**Architecture**

```
14 URLs (KV) ──► fetch ──► parse ──► build_buckets ──► Cloudflare Gateway
                128 KB    hosts/ABP   dedupe 64 buckets  291 lists × 1,000
                   └──────────┴────── D1 ──────┘
              desired_buckets · applied_buckets · cf_list_chunks
```

A 12-phase pipeline that chains itself whenever the subrequest budget runs out:

```
init → fetch_sources → parse_sources → commit_sources → build_buckets
     → sync_cf_lists_meta → sync_cf_list_items → reconcile_applied
     → apply_ops → clean_empty → sync_policies → finalize
```

**Project layout**

```
├── src/
│   ├── index.ts              # HTTP API + scheduled() handler (cron)
│   ├── workflow.ts           # Workflow entry point; catches errors → Telegram
│   ├── free-sync-runner.ts   # 12-phase orchestrator (Free mode, default)
│   ├── sync-runner.ts        # orchestrator for Paid mode
│   ├── cloudflare-api.ts     # Gateway API client + subrequest budget
│   ├── db.ts / db-free.ts    # D1 access (paid / free chunked)
│   ├── parser.ts             # domain, whitelist and regex extraction
│   ├── sync-planner.ts       # FNV-1a bucketing, diff, precedence, chunking
│   ├── sources-kv.ts         # source URL list stored in KV
│   └── notify.ts             # Telegram alerts
├── migrations/               # 0001 init · 0002 seed · 0003 free chunks · 0004 mirror deltas
├── test/                     # 35 tests (node:test) + fixtures/
├── .github/workflows/ci.yml  # typecheck + tests on every push
└── wrangler.jsonc            # Worker, cron and tuning variables
```

**Tests:** `npm test` — 35 tests including a full simulated Cloudflare API (300 lists, subrequest budget, two-way sync, Telegram alerts, pagination).

The project defaults to **Workers Free mode (`FREE_TIER_MODE = "true"`)** and supports up to **`MAX_MANAGED_LISTS = 300`** lists (300 × 1,000 = **300,000 domains**). To move to Workers Paid later, just flip `FREE_TIER_MODE` to `"false"` in `wrangler.jsonc`.

## Designed around the Free-tier limits

| Cloudflare Free limit | How the code handles it |
| --- | --- |
| **50 external subrequests / Workflow instance** | `free-sync-runner.ts` caps each instance at **35** external subrequests (`SubrequestBudget`), then chains itself (`DOMAIN_SYNC_WORKFLOW.create(...)`) with a cursor stored in D1 (`workflow_jobs`). The budget is enforced **before every fetch** (including 429/5xx retries and pagination) via `SubrequestBudgetExhaustedError`; when it runs out, the phase (`sync_cf_lists_meta`, `sync_cf_list_items`, `clean_empty`, `sync_policies`) catches the error and chains instead of letting the runtime throw `Too many subrequests by single Worker invocation`. |
| **100,000 D1 rows written / day** | Domains are packed into **one D1 row** (table `0003_free_tier_chunks.sql`): **64 buckets** for `desired_buckets`/`applied_buckets`, **one row per Gateway list** in `cf_list_chunks` (max 300 rows), and **1,000 domains per row** in `pending_domain_batches`. |
| **5,000,000 D1 rows read / day** | Sources are compared via `If-None-Match` / `If-Modified-Since` / `SHA-256` plus a per-bucket hash; lists to delete are found with `instr()` directly inside SQLite. |
| **3,000 Workflow steps / day** | Buckets are batched (4 per step), raw chunks batched (25 per instance), and phases chain compactly (`init` → `fetch_sources` → `parse_sources` → `commit_sources` → `build_buckets` → `sync_cf_lists_meta` → `sync_cf_list_items` → `reconcile_applied` → `apply_ops` → `clean_empty` → `sync_policies` → `finalize`). |
| **10 ms CPU / step** | Source files are split on `\n` boundaries every **128 KB** (`RAW_CHUNK_BYTES`) so parsing is incremental, and **64 FNV-1a buckets** (`DEDUPE_BUCKETS`, ~4,500 domains each) keep dedupe/sort/diff cheap. |
| **1 MiB / step output** | Every `step.do()` returns only small metadata/counters; all bulk data lives in D1. |
| **300-list limit** | `MAX_MANAGED_LISTS = "300"` × `LIST_ITEM_LIMIT = "1000"` = 300,000 domains; the run stops cleanly if that ceiling is exceeded. |

> **Two practical caveats on the Free plan:**
> 1. **Gateway list quota is an account-level setting.** Cloudflare Zero Trust grants **300 lists/account** by default (1,000 items/list on Standard, 5,000 on Enterprise). The code allows 300 lists, but **your Cloudflare account must be granted a quota ≥ 300** before the API will accept list #101–#300 (or raise `LIST_ITEM_LIMIT` to `5000` on Enterprise). Exceeding it fails with HTTP 400 on `POST /gateway/lists`.
> 2. **10 ms CPU on very large source files.** Even with 128 KB chunking and 64-bucket dedupe, calling `response.text()` on a ~4–6 MB file can still brush the 10 ms CPU limit on Workers Free. If you hit `exceededCpu` (Error 1102) for one URL, split that source into smaller files or switch to `FREE_TIER_MODE = "false"` on Workers Paid.

## Mapping from the original Python implementation

| Legacy Python file | D1 table (Paid mode) | D1 table (Free mode, default) |
| --- | --- | --- |
| `listurl.txt` | `sources` | `sources` |
| `listdomain.txt` | `source_domains` → `desired_domains` | `source_bucket_chunks` → `desired_buckets` / `applied_buckets` |
| `domainloi.txt` | `source_malformed` → `malformed_lines` | `source_malformed_chunks` → `malformed_lines` |
| `cloudflare_state.json` | `cf_lists` + `cf_list_items` | `cf_list_chunks` (1 row / list, max 300 rows) |
| `regex_state.json` | `cf_policies` | `cf_policies` |
| `sync_counter.json` | `sync_state` | `sync_state` |
| `failed_changes.json` | `failed_changes` | `failed_changes` |
| `sync.log` | `sync_runs` + `sync_logs` | `sync_runs` + `sync_logs` + `workflow_jobs` |

> Note: the Python sources themselves are not part of this repository; `boqua.txt` was never read by either script and is therefore outside the sync flow.

## Main configuration (`wrangler.jsonc`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `FREE_TIER_MODE` | `"true"` | `"true"` = chained instances + chunked D1; `"false"` = Paid mode |
| `MAX_MANAGED_LISTS` | `"300"` | ceiling on Gateway lists |
| `LIST_ITEM_LIMIT` | `"1000"` | items per list (raise to `"5000"` on Enterprise) |
| `MAX_DOMAIN_COUNT` | `"300000"` | absolute domain ceiling; clamped by `MAX_MANAGED_LISTS × LIST_ITEM_LIMIT` |
| `MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE` | `"35"` | safety margin under the Free cap of 50 |
| `DEDUPE_BUCKETS` | `"64"` | raise this if you raise the domain ceiling (CPU scales with domains/bucket) |
| `RAW_CHUNK_BYTES` | `"131072"` | 128 KB parse chunks |
| `MAX_CHAIN_DEPTH` | `"100"` | hard stop on chained instances |
| `BASE_LIST_NAME` | `"Pihole Blocklist"` | prefix for managed lists → `Pihole Blocklist (Part N)` |
| `MASTER_RULE_NAME` | `"Master Block Rule"` | rule that references every list ID |

## Deployment

```bash
npm install

# 1) Create the D1 database
npx wrangler d1 create cloudflare-pihole-db
# Copy `database_id` into wrangler.jsonc -> d1_databases[0].database_id

# 2) Apply all migrations (0001_init, 0002_seed_sources, 0003_free_tier_chunks, 0004_mirror_deltas)
npx wrangler d1 migrations apply cloudflare-pihole-db --remote

# 3) Secrets
npx wrangler secret put CF_ACCOUNT_ID
npx wrangler secret put CF_API_TOKEN
npx wrangler secret put ADMIN_TOKEN

# 3b) (Optional) Telegram alerts — token from @BotFather, chat id from @userinfobot
npx wrangler secret put TELEGRAM_BOT_TOKEN
npx wrangler secret put TELEGRAM_CHAT_ID

# 4) Typecheck & deploy
npm run typecheck
npm run deploy
```

> **Scheduling (every 12 hours):** this uses **Cron Triggers**, which **are available on Workers Free** (5 triggers/account, 10 ms CPU per firing, 15-minute wall time). This is *different* from `schedules` inside the `workflows` binding, which is Paid-only — adding that on Free makes `wrangler deploy` report `Trigger configuration ... only partially updated` and leaves the Workflow undeployed.
>
> ```jsonc
> // wrangler.jsonc
> "triggers": { "crons": ["0 */12 * * *"] }   // 00:00 & 12:00 UTC
> ```
>
> The `scheduled()` handler in `src/index.ts` only calls `DOMAIN_SYNC_WORKFLOW.create()` and returns — the full sync runs inside the Workflow, far away from cron's 10 ms CPU budget. If the instance cannot be created, a Telegram alert is sent. `concurrency: { limit: 1 }` stays in place, so the next run queues instead of running in parallel.
>
> To change the hour, edit the cron (UTC): `"0 1,13 * * *"` = 08:00 & 20:00, `"30 2 * * *"` = 09:30. You can always trigger manually with `POST /api/sync`.

## Local testing

```bash
npm run typecheck
npm test
```

CI runs both on every push (`.github/workflows/ci.yml`, Node 24).

## HTTP API (protected by `Authorization: Bearer <ADMIN_TOKEN>`)

- `GET /health` — liveness check (public)
- `POST /api/sync` — trigger a run now (`{ "forcePolicySync": false, "forceRefreshSources": false }`)
- `GET /api/sync/:id` — Workflow instance status
- `POST /api/notify/test` — send a test message to the configured Telegram chat
- `GET /api/status` — mode (`free`/`paid`), `maxManagedLists`, D1 stats, `sync_state`, `failed_changes`, last run
- `GET /api/sources` — list source URLs (reconciles KV → D1 first)
- `POST /api/sources` — add/update a source URL (`{ "url": "https://...", "enabled": true }`) — writes to KV
- `DELETE /api/sources/:id` — remove a source URL (drops it from KV plus its D1 state)
- `GET /api/domains?q=...&limit=100&offset=0` — look up clean domains (reads `desired_buckets` in Free mode)
- `GET /api/malformed?limit=100&offset=0` — inspect `malformed_lines`
- `GET /api/runs?limit=20` — run history

## Telegram failure alerts

When a sync **fails** (domain-limit abort, `MAX_CHAIN_DEPTH` exhausted, spin detector, Cloudflare API error, unexpected error…), the Worker sends:

```
🚨 Cloudflare Pihole — RUN FAILED
run: <instance id>
phase: <phase> (chain <n>)
error: <error>
sources: 3/14 changed
desired: 290043 domains, lists: 291
added: 648, removed: 940
at: 2026-12-25T15:42:00.000Z
```

- **Placement:** `src/workflow.ts` wraps *both* runners (free and paid), so every failure path goes through a single place.
- **Terminal failures only:** intermediate chained instances return `status: "success"` when handing off, so there is no spam — only the instance that ends the run alerts.
- **Never breaks the run:** the sender swallows every network error and returns `{ ok, error }`; a send failure only writes `console.error` and never replaces the original error.
- **Costs 1 subrequest**, and only on failure (well inside the hard 50-subrequest cap).
- **Not configured = silently skipped:** without `TELEGRAM_BOT_TOKEN` or `TELEGRAM_CHAT_ID` it just logs.

Verify with `POST /api/notify/test` (needs `Authorization: Bearer <ADMIN_TOKEN>`) — it returns `{ "ok": true }` when Telegram accepts the message.

> Both values are **secrets**, never stored in `wrangler.jsonc`. If a token leaks, rotate it at @BotFather and run `wrangler secret put` again.

## Two-way sync (D1 ↔ Cloudflare)

Previously the Cloudflare → D1 direction was **record-only**: `applied_buckets` was always committed from `desired_buckets` at `finalize`, so every Dashboard hand edit was ignored — a manually deleted domain stayed gone forever, a manually added domain stayed forever, and a deleted list silently dropped ~1,000 domains from blocking.

The **`reconcile_applied`** phase (migration `0004_mirror_deltas.sql`) makes the reverse direction real:

```
sync_cf_lists_meta   detects a drifted list (count / updated_at) or a deleted one → pruned
sync_cf_list_items   refetches items, diffs against the previous snapshot → writes mirror_deltas
reconcile_applied    folds deltas into applied_buckets → re-diffs that bucket → queues batches
apply_ops            applies them (remove first, then append) → Cloudflare matches D1 again
```

| Hand edit on the Dashboard | Result on the next sync |
| --- | --- |
| **Delete** a domain from a list | domain is **appended again** |
| **Add** a domain to a list | domain is **removed** |
| **Delete an entire list** | list is **recreated** and its domains restored |
| **Empty a list** | domains restored → `clean_empty` sees a non-empty list and does **not** delete it |

Worth knowing:

- **No change = no cost.** When no list drifted, `reconcile_applied` runs a single `SELECT` and moves on — no `applied_buckets` writes, no batches, no PATCH calls.
- **Cost scales with the change, not the size:** a drifted list writes at most 64 `mirror_deltas` rows (typically 0–3 lists), instead of rewriting all 64 `applied_buckets` rows.
- **Retry-safe:** `mirror_deltas` uses `ON CONFLICT … DO UPDATE` with a recomputed snapshot, so a re-run step cannot double-apply a delta.
- **What it cannot see:** a list must change `count` or `updated_at` to be refetched — that is the necessary signal that something changed. Edits made while a run is in flight are caught on the following run.
- **The guard remains:** if `desired_buckets` is empty (D1 is broken) the run **aborts** at `build_buckets` and never wipes Cloudflare from bad data.

Covered by `test/free-tier.test.ts`, which simulates deleting a domain by hand, adding one, and deleting a whole list, then asserts all three are repaired and the totals are still exactly 3,000 domains / 300 lists.

## Managing the source URL list (stored in KV)

The source list lives in **Workers KV** for easy add/remove; per-source runtime state (`etag`, `content_hash`, `domain_count`, `last_status`, …) stays in the D1 `sources` table.

- **Key:** `sources:list` (binding `SOURCES_KV`)
- **Edit in the Dashboard:** Cloudflare Dashboard → Workers & Pages → your Worker → Settings → Bindings → `SOURCES_KV` → Open editor → edit the `sources` array → Save
- **Edit with the CLI:**

```bash
npx wrangler kv key get "sources:list" --binding SOURCES_KV --remote
npx wrangler kv key put "sources:list" --binding SOURCES_KV --path ./sources.json --remote
```

- **Edit with the API:** `POST /api/sources` / `DELETE /api/sources/:id` (writes to KV, then reconciles into D1)

### KV → D1 reconciliation

Runs at the start of every sync (phase `init`) and from the `/api/sources` and `/api/status` endpoints:

| Change in KV | Effect |
| --- | --- |
| Add a URL | creates a `sources` row → downloaded on the next sync |
| Remove a URL | drops the `sources` row **and** all its state (`source_domains`, `source_bucket_chunks`, …) → domains are removed from the Gateway lists on the next sync |
| Toggle `enabled` | updates the matching row |
| Broken JSON | surfaces a clear error, **never** silently syncs an empty list |

### Format

```json
{
  "version": 1,
  "sources": [
    { "url": "https://example.com/hosts.txt", "enabled": 1 },
    "https://other.example/hosts.txt"
  ]
}
```

> Plain-string entries (`"https://..."`) are accepted and default to `enabled = 1`; duplicate URLs are de-duplicated automatically.

### Notes

- The first read **bootstraps** KV from D1, so upgrading from an older version keeps the existing source list.
- Free KV: 1,000 writes/day. When the list is unchanged the reconcile **writes nothing** → no quota consumed (covered by a test).
- KV is eventually consistent — changes can take up to ~60 s to propagate globally (usually much faster).
- After editing KV, domains only reach the Gateway lists on the **next `POST /api/sync`**.
- `migrations/0002_seed_sources.sql` + `test/fixtures/listurl.txt` remain the seed for fresh installs (a test asserts the two files are identical); KV is bootstrapped from them after the first migration.
