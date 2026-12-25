-- Schema for Hana Domain Sync (Cloudflare Worker + Workflows + D1)
-- Replaces local files:
--   listurl.txt            -> sources
--   listdomain.txt         -> desired_domains (built from source_domains)
--   domainloi.txt          -> malformed_lines (built from source_malformed)
--   cloudflare_state.json  -> cf_lists + cf_list_items
--   regex_state.json       -> cf_policies
--   sync_counter.json      -> sync_state
--   failed_changes.json    -> failed_changes
--   hana_sync.log          -> sync_runs + sync_logs

CREATE TABLE IF NOT EXISTS sources (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  url TEXT NOT NULL UNIQUE,
  enabled INTEGER NOT NULL DEFAULT 1,
  etag TEXT,
  last_modified TEXT,
  content_hash TEXT,
  domain_count INTEGER NOT NULL DEFAULT 0,
  malformed_count INTEGER NOT NULL DEFAULT 0,
  last_fetched_at TEXT,
  last_status TEXT,
  last_error TEXT,
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- Committed per-source domains (only swapped in once ALL enabled sources fetch cleanly)
CREATE TABLE IF NOT EXISTS source_domains (
  source_id INTEGER NOT NULL,
  domain TEXT NOT NULL,
  PRIMARY KEY (source_id, domain)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_source_domains_domain ON source_domains(domain);

-- Committed per-source malformed/regex/wildcard/whitelist lines (equivalent to domainloi.txt)
CREATE TABLE IF NOT EXISTS source_malformed (
  source_id INTEGER NOT NULL,
  line TEXT NOT NULL,
  PRIMARY KEY (source_id, line)
) WITHOUT ROWID;

-- Temporary staging tables for the currently running workflow instance
CREATE TABLE IF NOT EXISTS staging_source_domains (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  domain TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id, domain)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS staging_source_malformed (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  line TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id, line)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS staging_source_meta (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  changed INTEGER NOT NULL DEFAULT 0,
  etag TEXT,
  last_modified TEXT,
  content_hash TEXT,
  domain_count INTEGER NOT NULL DEFAULT 0,
  malformed_count INTEGER NOT NULL DEFAULT 0,
  fetched_at TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id)
) WITHOUT ROWID;

-- Effective deduplicated desired blocklist (after removing whitelist domain conflicts)
CREATE TABLE IF NOT EXISTS desired_domains (
  domain TEXT PRIMARY KEY
) WITHOUT ROWID;

-- Effective deduplicated malformed/regex/wildcard/whitelist lines (equivalent to domainloi.txt)
CREATE TABLE IF NOT EXISTS malformed_lines (
  line TEXT PRIMARY KEY
) WITHOUT ROWID;

-- Snapshot of Cloudflare Gateway managed blocklists (replaces cloudflare_state.json metadata)
CREATE TABLE IF NOT EXISTS cf_lists (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  part_number INTEGER NOT NULL,
  item_count INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT,
  synced_at TEXT NOT NULL
);

-- Snapshot of Cloudflare Gateway list entries (replaces cloudflare_state.json items[])
CREATE TABLE IF NOT EXISTS cf_list_items (
  domain TEXT PRIMARY KEY,
  list_id TEXT NOT NULL
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_cf_list_items_list_id ON cf_list_items(list_id);

-- Snapshot of Cloudflare Gateway managed policies (replaces regex_state.json)
CREATE TABLE IF NOT EXISTS cf_policies (
  name TEXT PRIMARY KEY,
  id TEXT NOT NULL,
  action TEXT NOT NULL,
  precedence INTEGER,
  traffic TEXT NOT NULL,
  expressions_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

-- Sync metadata & counter (replaces sync_counter.json)
CREATE TABLE IF NOT EXISTS sync_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  sync_runs_left INTEGER NOT NULL DEFAULT 100,
  last_success_at TEXT,
  last_run_id TEXT,
  sources_changed_at TEXT,
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT OR IGNORE INTO sync_state (id, sync_runs_left) VALUES (1, 100);

-- Pending retries & uncertainty flag (replaces failed_changes.json)
CREATE TABLE IF NOT EXISTS failed_changes (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  domains_json TEXT NOT NULL DEFAULT '[]',
  regex_json TEXT NOT NULL DEFAULT '[]',
  errors_json TEXT NOT NULL DEFAULT '[]',
  state_uncertain INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT OR IGNORE INTO failed_changes (id, domains_json, regex_json, errors_json, state_uncertain)
VALUES (1, '[]', '[]', '[]', 0);

-- Workflow execution history & logs (replaces hana_sync.log)
CREATE TABLE IF NOT EXISTS sync_runs (
  id TEXT PRIMARY KEY,
  trigger TEXT NOT NULL DEFAULT 'schedule',
  status TEXT NOT NULL,
  force_policy_sync INTEGER NOT NULL DEFAULT 0,
  sources_total INTEGER NOT NULL DEFAULT 0,
  sources_changed INTEGER NOT NULL DEFAULT 0,
  desired_count INTEGER NOT NULL DEFAULT 0,
  malformed_count INTEGER NOT NULL DEFAULT 0,
  whitelist_domain_count INTEGER NOT NULL DEFAULT 0,
  whitelist_regex_count INTEGER NOT NULL DEFAULT 0,
  block_regex_count INTEGER NOT NULL DEFAULT 0,
  conflicts_removed INTEGER NOT NULL DEFAULT 0,
  domains_added INTEGER NOT NULL DEFAULT 0,
  domains_removed INTEGER NOT NULL DEFAULT 0,
  managed_lists INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  started_at TEXT NOT NULL,
  finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_sync_runs_started_at ON sync_runs(started_at DESC);

CREATE TABLE IF NOT EXISTS sync_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL,
  level TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_sync_logs_run_id ON sync_logs(run_id);
