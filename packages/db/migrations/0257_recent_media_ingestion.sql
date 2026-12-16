-- On populated installations prepare the same index concurrently before
-- migration. A backward scan orders both keys newest first, including ties.
CREATE INDEX IF NOT EXISTS sim_jobs_recent_media_ingestion_idx
  ON public.sim_jobs ("ingestedAt", id)
  WHERE "ingestedAt" IS NOT NULL;
