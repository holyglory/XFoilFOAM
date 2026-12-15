-- Explicit presentation-only recovery for selected legacy result attempts.
-- Preserve the ordinary repair budget (max 3) and all solver evidence. A
-- separate 0/1 allowance is backed by an immutable before receipt, even after
-- the mutable queue row is retired or advances to another result attempt.
CREATE TABLE public.result_media_recovery_receipts (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
  recovery_receipt_id uuid,
  repair_id uuid NOT NULL,
  result_id uuid NOT NULL,
  result_attempt_id uuid NOT NULL,
  event text NOT NULL,
  payload jsonb NOT NULL,
  signature text NOT NULL,
  created_at timestamp with time zone NOT NULL DEFAULT now(),
  CONSTRAINT result_media_recovery_receipts_result_id_results_id_fk
    FOREIGN KEY (result_id) REFERENCES public.results(id),
  CONSTRAINT result_media_recovery_receipts_attempt_owner_fk
    FOREIGN KEY (result_attempt_id, result_id)
    REFERENCES public.result_attempts(id, result_id),
  CONSTRAINT result_media_recovery_receipts_owner_uq
    UNIQUE (id, repair_id, result_id, result_attempt_id),
  CONSTRAINT result_media_recovery_receipts_recovery_owner_fk
    FOREIGN KEY (recovery_receipt_id, repair_id, result_id, result_attempt_id)
    REFERENCES public.result_media_recovery_receipts(id, repair_id, result_id, result_attempt_id),
  CONSTRAINT result_media_recovery_receipts_event_check
    CHECK (event IN ('before', 'queued', 'started', 'completed', 'blocked', 'storage_wait')),
  CONSTRAINT result_media_recovery_receipts_owner_check
    CHECK ((event = 'before') = (recovery_receipt_id IS NULL)),
  CONSTRAINT result_media_recovery_receipts_payload_check
    CHECK (jsonb_typeof(payload) = 'object'),
  CONSTRAINT result_media_recovery_receipts_signature_check
    CHECK (signature ~ '^[0-9a-f]{64}$')
);
--> statement-breakpoint
-- The attempt key, rather than a mutable queue id or timestamp, prevents
-- another operator grant after queue retirement/recreation or clock changes.
CREATE UNIQUE INDEX result_media_recovery_receipts_grant_uq
  ON public.result_media_recovery_receipts (result_attempt_id) WHERE event = 'before';
--> statement-breakpoint
CREATE INDEX result_media_recovery_receipts_repair_idx
  ON public.result_media_recovery_receipts (repair_id, created_at);
--> statement-breakpoint
-- Started/storage_wait may repeat when a proven storage dependency refunds
-- the allowance. Queued and each terminal event are retained at most once.
CREATE UNIQUE INDEX result_media_recovery_receipts_event_uq
  ON public.result_media_recovery_receipts (recovery_receipt_id, event)
  WHERE event IN ('queued', 'completed', 'blocked');
--> statement-breakpoint
CREATE TABLE public.result_media_selected_recovery_grants (
  id uuid PRIMARY KEY NOT NULL,
  repair_id uuid NOT NULL,
  result_id uuid NOT NULL,
  result_attempt_id uuid NOT NULL,
  attempt_count integer NOT NULL DEFAULT 0,
  created_at timestamp with time zone NOT NULL DEFAULT now(),
  updated_at timestamp with time zone NOT NULL DEFAULT now(),
  CONSTRAINT result_media_selected_recovery_grants_receipt_owner_fk
    FOREIGN KEY (id, repair_id, result_id, result_attempt_id)
    REFERENCES public.result_media_recovery_receipts(id, repair_id, result_id, result_attempt_id),
  CONSTRAINT result_media_selected_recovery_grants_owner_uq
    UNIQUE (id, repair_id, result_id, result_attempt_id),
  CONSTRAINT result_media_selected_recovery_grants_attempt_uq
    UNIQUE (result_attempt_id),
  CONSTRAINT result_media_selected_recovery_grants_attempts_check
    CHECK (attempt_count BETWEEN 0 AND 1)
);
--> statement-breakpoint
ALTER TABLE public.result_media_repairs
  ADD COLUMN selected_recovery_receipt_id uuid,
  ADD CONSTRAINT result_media_repairs_selected_recovery_owner_fk
    FOREIGN KEY (selected_recovery_receipt_id, id, result_id, result_attempt_id)
    REFERENCES public.result_media_selected_recovery_grants(id, repair_id, result_id, result_attempt_id);
--> statement-breakpoint
CREATE UNIQUE INDEX result_media_repairs_selected_recovery_uq
  ON public.result_media_repairs (selected_recovery_receipt_id)
  WHERE selected_recovery_receipt_id IS NOT NULL;
--> statement-breakpoint
-- The composite FK proves owner identity. It cannot express the parent's
-- event, so reject children that point to queued/started/terminal receipts.
CREATE FUNCTION public.assert_result_media_recovery_receipt_parent() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF NEW.recovery_receipt_id IS NOT NULL AND NOT EXISTS (
    SELECT FROM public.result_media_recovery_receipts parent
    WHERE parent.id = NEW.recovery_receipt_id AND parent.event = 'before'
      AND parent.repair_id = NEW.repair_id AND parent.result_id = NEW.result_id
      AND parent.result_attempt_id = NEW.result_attempt_id
  ) THEN
    RAISE EXCEPTION 'Result media recovery receipt requires its exact before receipt'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER result_media_recovery_receipts_parent
  BEFORE INSERT ON public.result_media_recovery_receipts
  FOR EACH ROW EXECUTE FUNCTION public.assert_result_media_recovery_receipt_parent();
--> statement-breakpoint
CREATE FUNCTION public.reject_result_media_recovery_history_mutation() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  RAISE EXCEPTION '% recovery history is immutable', TG_TABLE_NAME;
END $$;
--> statement-breakpoint
CREATE TRIGGER result_media_recovery_receipts_immutable
  BEFORE UPDATE OR DELETE ON public.result_media_recovery_receipts
  FOR EACH ROW EXECUTE FUNCTION public.reject_result_media_recovery_history_mutation();
--> statement-breakpoint
CREATE TRIGGER result_media_recovery_receipts_no_truncate
  BEFORE TRUNCATE ON public.result_media_recovery_receipts
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_result_media_recovery_history_mutation();
--> statement-breakpoint
CREATE FUNCTION public.guard_result_media_selected_recovery_grant() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    -- Only the allowance counter and updated_at are mutable. A storage wait
    -- may refund 1 to 0; a completed-media crash can settle without spending it.
    IF ROW(NEW.id, NEW.repair_id, NEW.result_id, NEW.result_attempt_id, NEW.created_at)
      IS DISTINCT FROM ROW(OLD.id, OLD.repair_id, OLD.result_id, OLD.result_attempt_id, OLD.created_at) THEN
      RAISE EXCEPTION 'Result media recovery grant identity is immutable';
    END IF;
  ELSIF NOT EXISTS (
    SELECT FROM public.result_media_recovery_receipts parent
    WHERE parent.id = NEW.id AND parent.event = 'before'
      AND parent.repair_id = NEW.repair_id AND parent.result_id = NEW.result_id
      AND parent.result_attempt_id = NEW.result_attempt_id
  ) THEN
    RAISE EXCEPTION 'Result media recovery grant requires its exact before receipt'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER result_media_selected_recovery_grants_guard
  BEFORE INSERT OR UPDATE ON public.result_media_selected_recovery_grants
  FOR EACH ROW EXECUTE FUNCTION public.guard_result_media_selected_recovery_grant();
--> statement-breakpoint
CREATE TRIGGER result_media_selected_recovery_grants_no_delete
  BEFORE DELETE ON public.result_media_selected_recovery_grants
  FOR EACH ROW EXECUTE FUNCTION public.reject_result_media_recovery_history_mutation();
--> statement-breakpoint
CREATE TRIGGER result_media_selected_recovery_grants_no_truncate
  BEFORE TRUNCATE ON public.result_media_selected_recovery_grants
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_result_media_recovery_history_mutation();
