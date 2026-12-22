-- Negative publication authority only. One immutable receipt per exact
-- result attempt. Neither the physical target nor the CFD unit is a key.
CREATE TABLE public.result_wall_withdrawals (
  result_attempt_id uuid PRIMARY KEY,
  result_id uuid NOT NULL,
  review_signature text NOT NULL,
  audit_sha256 text NOT NULL,
  proof jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT wall_withdrawal_owner FOREIGN KEY (result_attempt_id,result_id)
    REFERENCES public.result_attempts(id,result_id) ON DELETE CASCADE,
  CONSTRAINT wall_withdrawal_proof CHECK (COALESCE(
    review_signature ~ '^[0-9a-f]{64}$' AND audit_sha256 ~ '^[0-9a-f]{64}$'
    AND jsonb_typeof(proof)='object' AND octet_length(proof::text)<=16384
    AND proof->>'resultAttemptId'=result_attempt_id::text AND proof->>'resultId'=result_id::text
    AND proof->>'auditSha256'=audit_sha256
    AND proof->>'wallSha256' ~ '^[0-9a-f]{64}$' AND proof->>'evidenceSignature' ~ '^[0-9a-f]{64}$'
    AND proof->>'sourceSignature' ~ '^[0-9a-f]{64}$'
    AND jsonb_array_length(proof->'crossedFaces')>0, false))
);
--> statement-breakpoint
CREATE INDEX result_wall_withdrawals_result_idx ON public.result_wall_withdrawals(result_id);
--> statement-breakpoint
CREATE TRIGGER result_wall_withdrawals_immutable BEFORE UPDATE OR DELETE ON public.result_wall_withdrawals
  FOR EACH ROW EXECUTE FUNCTION public.reject_result_interpretation_ledger_mutation();
--> statement-breakpoint
CREATE TRIGGER result_wall_withdrawals_no_truncate BEFORE TRUNCATE ON public.result_wall_withdrawals
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_result_interpretation_ledger_mutation();
--> statement-breakpoint
-- Fence a stale classifier or publisher which started before the decision.
-- A different attempt on this same cell remains independently selectable.
CREATE FUNCTION public.check_withdrawn_wall_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  IF TG_TABLE_NAME='results' THEN
    IF EXISTS (SELECT FROM public.result_wall_withdrawals w
        WHERE w.result_attempt_id=NEW.current_result_attempt_id)
      OR EXISTS (SELECT FROM public.result_interpretations i JOIN public.result_wall_withdrawals w
        ON w.result_attempt_id=i.result_attempt_id WHERE i.id=NEW.current_result_interpretation_id)
    THEN RAISE EXCEPTION 'Cannot select withdrawn wall evidence'; END IF;
  ELSIF EXISTS (SELECT FROM public.result_wall_withdrawals w WHERE w.result_attempt_id=NEW.result_attempt_id)
    OR (NEW.result_attempt_id IS NULL AND EXISTS (
      SELECT FROM public.result_wall_withdrawals w JOIN public.results r ON r.id=w.result_id
      WHERE w.result_id=NEW.result_id AND r.current_result_attempt_id IS NULL))
  THEN RAISE EXCEPTION 'Cannot publish withdrawn wall evidence'; END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER wall_result_publication AFTER INSERT OR UPDATE OF current_result_attempt_id,
  current_result_interpretation_id,current_canonical_selection_id ON public.results
  FOR EACH ROW WHEN (NEW.current_result_attempt_id IS NOT NULL OR NEW.current_result_interpretation_id IS NOT NULL)
  EXECUTE FUNCTION public.check_withdrawn_wall_publication();
--> statement-breakpoint
CREATE TRIGGER wall_classification_publication AFTER INSERT OR UPDATE OF result_attempt_id,result_id,state
  ON public.result_classifications FOR EACH ROW WHEN (NEW.state IN ('accepted','needs_urans'))
  EXECUTE FUNCTION public.check_withdrawn_wall_publication();
