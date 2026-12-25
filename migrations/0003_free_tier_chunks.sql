-- Free-tier chunked storage for Workers Free + Workflows Free + D1 Free (up to 300 lists)
-- Packs up to ~1,000-4,500 domains per D1 row (well under 2 MB row limit) so a 300,000-domain
-- sync uses only hundreds/low-thousands of D1 row writes instead of ~865,000 row writes/day.

-- Raw fetched source text split at newline boundaries (~128 KB/row) for 10 ms CPU parsing
CREATE TABLE IF NOT EXISTS raw_source_chunks (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  chunk_idx INTEGER NOT NULL,
  body_text TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id, chunk_idx)
) WITHOUT ROWID;

-- Staging bucketed domains extracted from raw chunks (before all-or-nothing commit)
CREATE TABLE IF NOT EXISTS staging_bucket_chunks (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  bucket INTEGER NOT NULL,
  chunk_idx INTEGER NOT NULL,
  domains_text TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id, bucket, chunk_idx)
) WITHOUT ROWID;

-- Committed per-source bucketed domains
CREATE TABLE IF NOT EXISTS source_bucket_chunks (
  source_id INTEGER NOT NULL,
  bucket INTEGER NOT NULL,
  chunk_idx INTEGER NOT NULL,
  domains_text TEXT NOT NULL,
  PRIMARY KEY (source_id, bucket, chunk_idx)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_source_bucket_chunks_bucket ON source_bucket_chunks(bucket);

-- Staging & committed malformed/regex/whitelist lines packed per source chunk
CREATE TABLE IF NOT EXISTS staging_malformed_chunks (
  run_id TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  chunk_idx INTEGER NOT NULL,
  lines_text TEXT NOT NULL,
  PRIMARY KEY (run_id, source_id, chunk_idx)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS source_malformed_chunks (
  source_id INTEGER NOT NULL,
  chunk_idx INTEGER NOT NULL,
  lines_text TEXT NOT NULL,
  PRIMARY KEY (source_id, chunk_idx)
) WITHOUT ROWID;

-- Deduplicated, whitelist-filtered desired domains partitioned into DEDUPE_BUCKETS rows (default 64)
CREATE TABLE IF NOT EXISTS desired_buckets (
  bucket INTEGER PRIMARY KEY,
  domains_text TEXT NOT NULL,
  domain_count INTEGER NOT NULL DEFAULT 0,
  content_hash TEXT NOT NULL
) WITHOUT ROWID;

-- Last domain buckets verified as applied to Cloudflare Gateway lists
CREATE TABLE IF NOT EXISTS applied_buckets (
  bucket INTEGER PRIMARY KEY,
  domains_text TEXT NOT NULL,
  domain_count INTEGER NOT NULL DEFAULT 0,
  content_hash TEXT NOT NULL
) WITHOUT ROWID;

-- Packed delta operations queued across chained Workflow instances (1 row = up to 1,000 domains)
CREATE TABLE IF NOT EXISTS pending_domain_batches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL,
  op TEXT NOT NULL,          -- 'remove' or 'append'
  bucket INTEGER NOT NULL,
  domains_text TEXT NOT NULL,
  domain_count INTEGER NOT NULL DEFAULT 0,
  applied INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_pending_domain_batches_run ON pending_domain_batches(run_id, applied, op, id);

-- Packed Gateway list items (1 row per list, max 300 rows for 300 lists!)
CREATE TABLE IF NOT EXISTS cf_list_chunks (
  list_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  part_number INTEGER NOT NULL,
  items_text TEXT NOT NULL DEFAULT '',
  item_count INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT,
  synced_at TEXT NOT NULL
);

-- Chained Workflow job tracking (keeps payloads tiny and resume-safe)
CREATE TABLE IF NOT EXISTS workflow_jobs (
  run_id TEXT PRIMARY KEY,
  phase TEXT NOT NULL,
  cursor_json TEXT NOT NULL DEFAULT '{}',
  chain_depth INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'running',
  started_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
