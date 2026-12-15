-- Operational rearm history only. Submitted requests and solver evidence are
-- immutable inputs, and rebinding the same extension never creates a new grant.
CREATE TABLE public.progressive_unused_start_extension_receipts (
  unit_id uuid PRIMARY KEY REFERENCES public.progressive_cfd_budget_extensions(unit_id),
  failed_attempt_token uuid NOT NULL UNIQUE REFERENCES public.progressive_cfd_attempts(token),
  failed_job_id uuid NOT NULL UNIQUE REFERENCES public.sim_jobs(id),
  receipt jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (unit_id) REFERENCES public.progressive_cfd_units(id),
  CONSTRAINT unused_start_extension_receipt_metadata_check CHECK (COALESCE(
    jsonb_typeof(receipt)='object' AND octet_length(receipt::text)<=32768
    AND receipt->>'kind'='progressive-unused-start-extension-v1'
    AND receipt->>'signature' ~ '^[0-9a-f]{64}$'
    AND receipt#>>'{manifest,selection,unitId}'=unit_id::text
    AND receipt#>>'{manifest,selection,failedAttemptToken}'=failed_attempt_token::text
    AND receipt#>>'{manifest,selection,failedJobId}'=failed_job_id::text,
    false))
);
--> statement-breakpoint
-- Seal both direct writes and cascades. Parent deletion cannot erase the
-- once-per-extension authorization; transaction rollback needs no exception.
CREATE FUNCTION public.guard_unused_start_extension_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF TG_OP <> 'INSERT' THEN
    RAISE EXCEPTION 'unused start extension receipts are immutable';
  END IF;
  IF NOT EXISTS (
    SELECT FROM public.progressive_cfd_budget_extensions extension
    JOIN public.progressive_cfd_attempts child ON child.unit_id=extension.unit_id
    WHERE extension.unit_id=NEW.unit_id AND child.token=NEW.failed_attempt_token
      AND child.sim_job_id=NEW.failed_job_id AND child.outcome='cancelled'
      AND child.finished_at IS NOT NULL AND child.active_seconds=0
      AND extension.state='exhausted' AND extension.claim_attempt_token=child.token
      AND extension.claimed_at IS NOT NULL AND extension.consumed_at IS NOT NULL
      AND extension.source_attempt_token::text=NEW.receipt#>>'{manifest,selection,sourceAttemptToken}'
      AND extension.source_result_attempt_id::text=NEW.receipt#>>'{manifest,selection,sourceResultAttemptId}'
      AND extension.source_engine_job_id=NEW.receipt#>>'{manifest,selection,sourceJobId}'
      AND extension.source_evidence_signature=NEW.receipt#>>'{manifest,selection,sourceEvidenceSignature}'
  ) THEN
    RAISE EXCEPTION 'unused start extension receipt changed its original extension or child allocation';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER unused_start_extension_receipt_guard
  BEFORE INSERT OR UPDATE OR DELETE ON public.progressive_unused_start_extension_receipts
  FOR EACH ROW EXECUTE FUNCTION public.guard_unused_start_extension_receipt();
--> statement-breakpoint
CREATE TRIGGER unused_start_extension_receipt_no_truncate
  BEFORE TRUNCATE ON public.progressive_unused_start_extension_receipts
  FOR EACH STATEMENT EXECUTE FUNCTION public.guard_unused_start_extension_receipt();
