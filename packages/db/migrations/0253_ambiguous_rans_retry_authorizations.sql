-- Scheduling authority only: no solver evidence, historical outcome, or result
-- projection changes. One immutable review per unit authorizes its exact next
-- ordinal; monotonically retained attempt history consumes that ordinal even
-- when submission never starts or composition is retried.
CREATE TABLE progressive_ambiguous_rans_retry_authorizations (
  -- Only the scheduling unit owns the grant's lifetime. Secondary owners are
  -- checked at COMMIT so a work/generation/campaign cascade may remove the
  -- unit and grant in either FK-trigger order. Deleting evidence alone still
  -- fails while its grant and unit survive; it never cascades away authority.
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  work_id uuid NOT NULL REFERENCES progressive_work(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  target_id text NOT NULL REFERENCES polar_analysis_targets(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  result_id uuid NOT NULL REFERENCES results(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  source_attempt_token uuid NOT NULL REFERENCES progressive_cfd_attempts(token) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  source_result_attempt_id uuid NOT NULL REFERENCES result_attempts(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  source_job_id uuid NOT NULL REFERENCES sim_jobs(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  execution_recipe_id text NOT NULL REFERENCES progressive_cfd_execution_recipes(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
  next_attempt_ordinal smallint NOT NULL,
  active_seconds double precision NOT NULL,
  active_budget_seconds double precision NOT NULL,
  evidence_signature text NOT NULL,
  raw_payload_sha256 text NOT NULL,
  review_signature text NOT NULL,
  withdrawal_signature text NOT NULL,
  lineage jsonb NOT NULL,
  operator_verification jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  database_actor text NOT NULL DEFAULT current_user,
  CONSTRAINT ambiguous_rans_retry_ordinal_check CHECK (next_attempt_ordinal IN (2,3)),
  CONSTRAINT ambiguous_rans_retry_budget_check CHECK (
    active_seconds > 0 AND active_seconds < active_budget_seconds AND active_budget_seconds <= 43200),
  CONSTRAINT ambiguous_rans_retry_signatures_check CHECK (
    evidence_signature ~ '^[a-f0-9]{64}$' AND raw_payload_sha256 ~ '^[a-f0-9]{64}$'
    AND review_signature ~ '^[a-f0-9]{64}$' AND withdrawal_signature ~ '^[a-f0-9]{64}$'),
  CONSTRAINT ambiguous_rans_retry_lineage_check CHECK (COALESCE(
    jsonb_typeof(lineage)='object' AND octet_length(lineage::text)<=8192
    AND lineage->>'kind' IN ('retry-withdrawn-ambiguous-rans-v1','retry-stale-selected-ambiguous-rans-v2')
    AND lineage->>'campaignId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
    AND lineage->>'epochId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
    AND lineage->>'generationId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
    AND lineage->>'planRevisionId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
    AND lineage->>'sourceSignature' ~ '^[a-f0-9]{64}$'
    AND lineage->>'stopProofSignature' ~ '^[a-f0-9]{64}$'
    AND lineage->>'jobPayloadSha256' ~ '^[a-f0-9]{64}$'
    AND lineage->>'physicalSha256' ~ '^[a-f0-9]{64}$', false)),
  CONSTRAINT ambiguous_rans_retry_verification_check CHECK (COALESCE(
    jsonb_typeof(operator_verification)='object' AND octet_length(operator_verification::text)<=8192
    AND operator_verification->>'kind'='operator-verified-corrected-rans-engines-v1', false))
);
--> statement-breakpoint
CREATE FUNCTION guard_ambiguous_rans_retry_authorization() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  -- A unit's removal ends its scheduling identity, including fixture cleanup.
  -- While that identity exists, deleting a grant must not renew its allowance.
  IF TG_OP='DELETE' THEN
    IF EXISTS (SELECT FROM public.progressive_cfd_units WHERE id=OLD.unit_id) THEN
      RAISE EXCEPTION 'ambiguous RANS retry authorizations are immutable';
    END IF;
    RETURN OLD;
  END IF;
  IF TG_OP<>'INSERT' THEN
    RAISE EXCEPTION 'ambiguous RANS retry authorizations are immutable';
  END IF;
  IF NOT EXISTS (
    SELECT FROM public.progressive_cfd_units unit
    JOIN public.progressive_work work ON work.id=unit.work_id
    JOIN public.polar_analysis_targets target ON target.id=work.target_id
    JOIN public.progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
    JOIN public.sim_jobs job ON job.id=attempt.sim_job_id
    JOIN public.progressive_cfd_execution_stops stopped ON stopped.sim_job_id=job.id AND stopped.engine_job_id=job.engine_job_id
    JOIN public.result_attempts raw ON raw.id=NEW.source_result_attempt_id
    JOIN public.results cell ON cell.id=raw.result_id
    JOIN public.progressive_cfd_evidence receipt ON receipt.attempt_token=attempt.token AND receipt.result_attempt_id=raw.id
    JOIN public.result_classifications quality ON quality.result_attempt_id=raw.id
    WHERE unit.id=NEW.unit_id AND unit.work_id=NEW.work_id AND work.target_id=NEW.target_id AND work.stage=3
      AND unit.purpose='precise' AND unit.state IN ('gap','pending')
      AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
      AND unit.attempts+1=NEW.next_attempt_ordinal AND unit.active_seconds=NEW.active_seconds
      AND unit.active_budget_seconds=NEW.active_budget_seconds
      AND attempt.token=NEW.source_attempt_token AND attempt.outcome='complete' AND attempt.finished_at IS NOT NULL
      AND attempt.execution_recipe_id=NEW.execution_recipe_id AND job.id=NEW.source_job_id
      AND job.status='done' AND job."ingestedAt" IS NOT NULL AND job.ingest_lease_token IS NULL
      AND job.ingest_lease_expires_at IS NULL AND stopped.proof_signature=NEW.lineage->>'stopProofSignature'
      AND encode(sha256(convert_to(job.request_payload::text,'UTF8')),'hex')=NEW.lineage->>'jobPayloadSha256'
      AND encode(sha256(convert_to(target.physical::text,'UTF8')),'hex')=NEW.lineage->>'physicalSha256'
      AND cell.id=NEW.result_id AND cell.status='done' AND cell.sim_job_id=job.id
      AND cell.current_result_attempt_id IS NULL AND cell.current_result_interpretation_id IS NULL
      AND cell.current_canonical_selection_id IS NULL AND raw.status='done' AND raw.regime='rans' AND NOT raw.unsteady
      AND quality.state='rejected' AND quality.reasons=ARRAY['ambiguous-rans-force-generation']::text[]
      AND receipt.evidence_signature=NEW.evidence_signature
      AND encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex')=NEW.raw_payload_sha256
      AND (SELECT count(*) FROM public.progressive_cfd_attempts history WHERE history.unit_id=unit.id)=unit.attempts
      AND NOT EXISTS (SELECT FROM public.progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
        AND (newer.started_at,newer.token)>(attempt.started_at,attempt.token))
  ) THEN
    RAISE EXCEPTION 'ambiguous RANS retry authorization changed its reviewed source';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER ambiguous_rans_retry_authorization_guard
  BEFORE INSERT OR UPDATE OR DELETE ON progressive_ambiguous_rans_retry_authorizations
  FOR EACH ROW EXECUTE FUNCTION guard_ambiguous_rans_retry_authorization();
--> statement-breakpoint
CREATE TRIGGER ambiguous_rans_retry_authorization_no_truncate
  BEFORE TRUNCATE ON progressive_ambiguous_rans_retry_authorizations
  FOR EACH STATEMENT EXECUTE FUNCTION guard_ambiguous_rans_retry_authorization();
