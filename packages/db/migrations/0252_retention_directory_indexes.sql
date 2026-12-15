-- Populated installations prepare these indexes concurrently before entering
-- the migration transaction; fresh installations create the same indexes here.
-- Keep the literal predicates identical to protectedDirectory. Matching engine
-- IDs use the existing engine_job_id index; only NULL/disagreeing path owners
-- enter the artifact expression index. No ownership or retention rule changes.
CREATE INDEX IF NOT EXISTS solver_evidence_artifacts_path_job_idx
  ON public.solver_evidence_artifacts (split_part(storage_key,'/',2))
  WHERE starts_with(storage_key,'jobs/')
    AND engine_job_id IS DISTINCT FROM split_part(storage_key,'/',2);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS result_media_path_job_idx
  ON public.result_media (split_part(storage_key,'/',2))
  WHERE starts_with(storage_key,'jobs/');
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS field_render_cache_path_job_idx
  ON public.field_render_cache (split_part(storage_key,'/',2))
  WHERE starts_with(storage_key,'jobs/');
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS remote_asset_references_local_path_job_idx
  ON public.remote_asset_references (split_part(local_storage_key,'/',2))
  WHERE starts_with(local_storage_key,'jobs/');
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS remote_asset_references_cached_path_job_idx
  ON public.remote_asset_references (split_part(cached_storage_key,'/',2))
  WHERE starts_with(cached_storage_key,'jobs/');
