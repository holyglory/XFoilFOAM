-- The archive lane must discover manifest-bearing attempts without reading
-- every failed RANS evidence payload. Status and validity are deliberately not
-- predicates: failed attempts with manifests still require archive custody.
-- Populated installations prepare both indexes concurrently before this
-- transaction; fresh installations create them here.
CREATE INDEX IF NOT EXISTS result_attempts_archive_manifest_idx
  ON public.result_attempts (sim_job_id, id)
  WHERE evidence_payload @> '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb;
--> statement-breakpoint

-- Keep the custody anti-join on receipt headers, without fetching their JSONB.
CREATE INDEX IF NOT EXISTS progressive_worker_hub_archive_candidates_idx
  ON public.progressive_worker_hub_receipts (sim_job_id, point_content_signature)
  INCLUDE (result_attempt_id, delivered_at);
