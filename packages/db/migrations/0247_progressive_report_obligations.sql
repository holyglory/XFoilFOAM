-- Execution metadata only: no signed bodies, evidence or authority is copied.
-- Take the writer fence before installing triggers or reading any source keys.
-- SHARE ROW EXCLUSIVE permits ordinary SELECTs throughout the one-time backfill.
-- Deploy this migration before the new readers; old writers need no changes.
LOCK TABLE public.progressive_remote_reports, public.progressive_remote_progress_receipts,
  public.progressive_remote_report_inventories IN SHARE ROW EXCLUSIVE MODE;
--> statement-breakpoint
CREATE TABLE public.progressive_remote_report_obligations (
  sim_job_id uuid NOT NULL,
  sequence bigint NOT NULL,
  missing_side text NOT NULL CHECK (missing_side IN ('applied', 'inventory')),
  PRIMARY KEY (sim_job_id, sequence, missing_side),
  FOREIGN KEY (sim_job_id, sequence)
    REFERENCES public.progressive_remote_reports(sim_job_id, sequence) ON DELETE CASCADE
);
--> statement-breakpoint
-- Discover the complete-report/no-engine lane from pending job keys, not history.
-- Ordinary index creation also pauses sim_jobs writes until migration commits.
CREATE INDEX IF NOT EXISTS sim_jobs_progressive_unassigned_pending_idx
  ON public.sim_jobs (id) WHERE status = 'pending' AND engine_job_id IS NULL;
--> statement-breakpoint
-- Each side owns a different primary-key row. Never reconcile both sides from
-- a child trigger's snapshot: independent receipt/inventory commits must commute.
-- Recheck this side's final statement state for data-modifying CTE siblings.
CREATE FUNCTION public.refresh_progressive_report_obligation(p_job uuid, p_sequence bigint, p_side text)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
  present boolean;
BEGIN
  IF p_side = 'applied' THEN
    present := EXISTS (SELECT FROM public.progressive_remote_progress_receipts
      WHERE sim_job_id=p_job AND sequence=p_sequence);
  ELSIF p_side = 'inventory' THEN
    present := EXISTS (SELECT FROM public.progressive_remote_report_inventories
      WHERE sim_job_id=p_job AND sequence=p_sequence);
  ELSE
    RAISE EXCEPTION 'Unknown progressive report obligation side';
  END IF;
  IF present THEN
    -- A same-side delete/reinsert can start from an older repeatable-read
    -- snapshot. UPSERT must encounter even an invisible newly reopened row:
    -- it serializes/retries rather than silently leaving that obligation behind.
    -- The transient row is removed before the source statement returns.
    INSERT INTO public.progressive_remote_report_obligations AS obligation(sim_job_id,sequence,missing_side)
      SELECT sim_job_id,sequence,p_side FROM public.progressive_remote_reports
      WHERE sim_job_id=p_job AND sequence=p_sequence
      ON CONFLICT (sim_job_id,sequence,missing_side)
      DO UPDATE SET missing_side=EXCLUDED.missing_side;
    DELETE FROM public.progressive_remote_report_obligations
      WHERE sim_job_id=p_job AND sequence=p_sequence AND missing_side=p_side;
  ELSE
    -- A cascading parent delete must not resurrect work or violate its FK.
    INSERT INTO public.progressive_remote_report_obligations(sim_job_id,sequence,missing_side)
      SELECT sim_job_id,sequence,p_side FROM public.progressive_remote_reports
      WHERE sim_job_id=p_job AND sequence=p_sequence
      ON CONFLICT DO NOTHING;
  END IF;
END $$;
--> statement-breakpoint
CREATE FUNCTION public.track_progressive_report_obligations() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  IF TG_TABLE_NAME = 'progressive_remote_reports' THEN
    PERFORM public.refresh_progressive_report_obligation(NEW.sim_job_id,NEW.sequence,'applied');
    PERFORM public.refresh_progressive_report_obligation(NEW.sim_job_id,NEW.sequence,'inventory');
  ELSIF TG_OP = 'INSERT' THEN
    PERFORM public.refresh_progressive_report_obligation(NEW.sim_job_id,NEW.sequence,TG_ARGV[0]);
  ELSE
    PERFORM public.refresh_progressive_report_obligation(OLD.sim_job_id,OLD.sequence,TG_ARGV[0]);
  END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_report_obligations_created AFTER INSERT ON public.progressive_remote_reports
FOR EACH ROW EXECUTE FUNCTION public.track_progressive_report_obligations();
--> statement-breakpoint
CREATE TRIGGER progressive_report_applied_obligation AFTER INSERT OR DELETE ON public.progressive_remote_progress_receipts
FOR EACH ROW EXECUTE FUNCTION public.track_progressive_report_obligations('applied');
--> statement-breakpoint
CREATE TRIGGER progressive_report_inventory_obligation AFTER INSERT OR DELETE ON public.progressive_remote_report_inventories
FOR EACH ROW EXECUTE FUNCTION public.track_progressive_report_obligations('inventory');
--> statement-breakpoint
-- Merge the three existing PK indexes once; per-report probes hold the writer
-- fence too long on archived/live history. Materialize only genuine missing
-- keys before splitting sides, so complete reports never enter that expansion.
-- Function-local planner settings are restored automatically on return/error.
CREATE FUNCTION public.restore_progressive_report_obligations(p_side text DEFAULT NULL)
RETURNS void LANGUAGE sql SET search_path=pg_catalog,public
SET jit=off SET enable_seqscan=off SET enable_nestloop=off SET enable_hashjoin=off
SET max_parallel_workers_per_gather=0 AS $$
  WITH missing AS MATERIALIZED (
    SELECT report.sim_job_id,report.sequence,
      receipt.sequence IS NULL AS needs_receipt,
      inventory.sequence IS NULL AS needs_inventory
    FROM public.progressive_remote_reports report
    LEFT JOIN public.progressive_remote_progress_receipts receipt
      ON receipt.sim_job_id=report.sim_job_id AND receipt.sequence=report.sequence
    LEFT JOIN public.progressive_remote_report_inventories inventory
      ON inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence
    WHERE ((p_side IS NULL OR p_side='applied') AND receipt.sequence IS NULL)
      OR ((p_side IS NULL OR p_side='inventory') AND inventory.sequence IS NULL)
  )
  INSERT INTO public.progressive_remote_report_obligations(sim_job_id,sequence,missing_side)
  SELECT sim_job_id,sequence,'applied' FROM missing
    WHERE needs_receipt AND (p_side IS NULL OR p_side='applied')
  UNION ALL
  SELECT sim_job_id,sequence,'inventory' FROM missing
    WHERE needs_inventory AND (p_side IS NULL OR p_side='inventory')
  ON CONFLICT DO NOTHING
$$;
--> statement-breakpoint
CREATE FUNCTION public.reset_progressive_report_obligations() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  -- TRUNCATE is not MVCC-safe: an older repeatable-read snapshot can miss
  -- reports created before the table lock was obtained. Refuse that reset
  -- atomically rather than committing a projection built from stale sources.
  IF current_setting('transaction_isolation') IN ('repeatable read','serializable') THEN
    RAISE EXCEPTION 'Progressive report truncation requires READ COMMITTED'
      USING ERRCODE='0A000';
  END IF;
  -- AFTER TRUNCATE observes every table in the statement already empty. Thus
  -- report/dispatch/job CASCADE leaves no work, while child-only TRUNCATE
  -- reopens exactly that side. Truncating only the projection rebuilds it.
  PERFORM public.restore_progressive_report_obligations(CASE TG_TABLE_NAME
    WHEN 'progressive_remote_progress_receipts' THEN 'applied'
    WHEN 'progressive_remote_report_inventories' THEN 'inventory' END);
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_report_applied_truncated AFTER TRUNCATE ON public.progressive_remote_progress_receipts
FOR EACH STATEMENT EXECUTE FUNCTION public.reset_progressive_report_obligations();
--> statement-breakpoint
CREATE TRIGGER progressive_report_inventory_truncated AFTER TRUNCATE ON public.progressive_remote_report_inventories
FOR EACH STATEMENT EXECUTE FUNCTION public.reset_progressive_report_obligations();
--> statement-breakpoint
CREATE TRIGGER progressive_report_obligations_truncated AFTER TRUNCATE ON public.progressive_remote_report_obligations
FOR EACH STATEMENT EXECUTE FUNCTION public.reset_progressive_report_obligations();
--> statement-breakpoint
SELECT public.restore_progressive_report_obligations();
--> statement-breakpoint
ANALYZE public.progressive_remote_report_obligations;
