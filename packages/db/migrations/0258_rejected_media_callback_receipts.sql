-- Operator settlement of an already-rendered, rejected attempt's callback.
-- This append-only operational receipt grants no rendering, solver, selection,
-- or publication allowance. The settlement operation authenticates the exact
-- terminal lifecycle and preserved bytes before inserting it atomically with
-- the downstream marker. Existing selected-media recovery receipts retain
-- their separate extra-attempt meaning.
CREATE TABLE public.rejected_media_callback_receipts (
  repair_id uuid PRIMARY KEY NOT NULL,
  result_id uuid NOT NULL,
  result_attempt_id uuid NOT NULL,
  unit_id uuid NOT NULL,
  job_id uuid NOT NULL,
  proof_hash text NOT NULL,
  proof jsonb NOT NULL,
  settled_at timestamp with time zone NOT NULL DEFAULT now(),
  CONSTRAINT rejected_media_callback_receipts_repair_fk
    FOREIGN KEY (repair_id) REFERENCES public.result_media_repairs(id),
  CONSTRAINT rejected_media_callback_receipts_result_fk
    FOREIGN KEY (result_id) REFERENCES public.results(id),
  CONSTRAINT rejected_media_callback_receipts_attempt_owner_fk
    FOREIGN KEY (result_attempt_id, result_id)
    REFERENCES public.result_attempts(id, result_id),
  CONSTRAINT rejected_media_callback_receipts_unit_fk
    FOREIGN KEY (unit_id) REFERENCES public.progressive_cfd_units(id),
  CONSTRAINT rejected_media_callback_receipts_job_fk
    FOREIGN KEY (job_id) REFERENCES public.sim_jobs(id),
  CONSTRAINT rejected_media_callback_receipts_proof_hash_uq UNIQUE (proof_hash),
  CONSTRAINT rejected_media_callback_receipts_proof_hash_check
    CHECK (proof_hash ~ '^[0-9a-f]{64}$'),
  CONSTRAINT rejected_media_callback_receipts_proof_check
    CHECK (jsonb_typeof(proof) = 'object')
);
--> statement-breakpoint
-- The stable FKs above preserve every referenced identity. Check their exact
-- relationship at insertion without binding the mutable repair queue forever
-- to its historical attempt: a later legitimate retry may advance that row.
CREATE FUNCTION public.assert_rejected_media_callback_receipt_owner() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF NOT EXISTS (
    SELECT FROM public.result_media_repairs repair
    JOIN public.result_attempts raw
      ON raw.id = NEW.result_attempt_id AND raw.result_id = NEW.result_id
    JOIN public.progressive_cfd_evidence evidence ON evidence.result_attempt_id = raw.id
    JOIN public.progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
    WHERE repair.id = NEW.repair_id AND repair.result_id = NEW.result_id
      AND repair.result_attempt_id = NEW.result_attempt_id
      AND attempt.unit_id = NEW.unit_id AND attempt.sim_job_id = NEW.job_id
      AND (raw.sim_job_id IS NULL OR raw.sim_job_id = NEW.job_id)
  ) THEN
    RAISE EXCEPTION 'Rejected media callback receipt requires its exact repair and execution owners'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER rejected_media_callback_receipts_owner
  BEFORE INSERT ON public.rejected_media_callback_receipts
  FOR EACH ROW EXECUTE FUNCTION public.assert_rejected_media_callback_receipt_owner();
--> statement-breakpoint
CREATE FUNCTION public.reject_rejected_media_callback_receipt_mutation() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  RAISE EXCEPTION 'Rejected media callback receipts are immutable';
END $$;
--> statement-breakpoint
CREATE TRIGGER rejected_media_callback_receipts_immutable
  BEFORE UPDATE OR DELETE ON public.rejected_media_callback_receipts
  FOR EACH ROW EXECUTE FUNCTION public.reject_rejected_media_callback_receipt_mutation();
--> statement-breakpoint
CREATE TRIGGER rejected_media_callback_receipts_no_truncate
  BEFORE TRUNCATE ON public.rejected_media_callback_receipts
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_rejected_media_callback_receipt_mutation();
