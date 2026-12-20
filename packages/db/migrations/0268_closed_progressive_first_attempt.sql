-- Prepare these exact indexes concurrently on populated installations through
-- migrate.ts before the transactional migration. IF NOT EXISTS permits reruns
-- and unqualified names also support an isolated copied-schema migration.
ALTER TABLE sweeper_state ADD COLUMN IF NOT EXISTS
  closed_progressive_retention_prefer_first_attempt boolean NOT NULL DEFAULT true;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS sim_jobs_closed_progressive_first_attempt_idx
  ON sim_jobs ("ingestedAt", id)
  WHERE stripped_at IS NULL AND "ingestedAt" IS NOT NULL
    AND engine_job_id = id::text
    AND request_payload ? 'remoteProgressiveExecution'
    AND NOT (coalesce(strip_report, '{}'::jsonb) ?|
      ARRAY['closedProgressiveFiles', 'closedProgressiveScan']);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS progressive_worker_archive_reclaims_completed_owner_idx
  ON progressive_worker_archive_reclaims (sim_job_id)
  WHERE completed_at IS NOT NULL;
