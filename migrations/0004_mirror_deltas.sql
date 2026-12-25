-- Two-way reconciliation support (option B): the delta between what Cloudflare Gateway
-- actually holds and what applied_buckets believes was pushed.
--
-- Written when a Gateway list is refreshed (phase sync_cf_list_items) or pruned (phase
-- sync_cf_lists_meta), consumed by the reconcile_applied phase which folds them back
-- into applied_buckets before re-diffing that bucket against desired_buckets.
--
-- One row per (run, list, bucket, op) rather than one per (run, bucket): a refreshed
-- list then costs a handful of rows instead of rewriting all 64 applied_buckets rows,
-- and the ON CONFLICT replace keeps step retries idempotent.
CREATE TABLE IF NOT EXISTS mirror_deltas (
  run_id TEXT NOT NULL,
  list_id TEXT NOT NULL,
  bucket INTEGER NOT NULL,
  op TEXT NOT NULL,               -- 'add' = in Cloudflare but not in applied_buckets
                                  -- 'drop' = in applied_buckets but no longer in Cloudflare
  domains_text TEXT NOT NULL,
  domain_count INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, list_id, bucket, op)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_mirror_deltas_run_bucket ON mirror_deltas(run_id, bucket);
