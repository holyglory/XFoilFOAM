-- Scheduling correction only. The original attempt, claim, budget, reports
-- and aerodynamic evidence remain unchanged.
CREATE TABLE progressive_unused_material_claims (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  unit_id uuid NOT NULL UNIQUE REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_recovery_claims(attempt_token) ON DELETE CASCADE,
  recovery_plan_id uuid NOT NULL UNIQUE REFERENCES progressive_cfd_recovery_plans(id) ON DELETE CASCADE,
  source_execution_id uuid NOT NULL REFERENCES sim_jobs(id) ON DELETE CASCADE,
  source_sequence bigint NOT NULL CHECK (source_sequence BETWEEN 1 AND 5120),
  source_signature text NOT NULL CHECK (source_signature ~ '^[a-f0-9]{64}$'),
  source_runtime_sha256 text NOT NULL CHECK (source_runtime_sha256 ~ '^[a-f0-9]{64}$'),
  source_identity jsonb NOT NULL CHECK (jsonb_typeof(source_identity) = 'object' AND octet_length(source_identity::text) <= 8192),
  source_identity_sha256 text NOT NULL CHECK (source_identity_sha256 ~ '^[a-f0-9]{64}$'),
  preview_signature text NOT NULL UNIQUE CHECK (preview_signature ~ '^[a-f0-9]{64}$'),
  proof jsonb NOT NULL CHECK (jsonb_typeof(proof) = 'object' AND octet_length(proof::text) <= 16384),
  operator text NOT NULL CHECK (length(btrim(operator)) BETWEEN 1 AND 200),
  reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 1000),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (source_execution_id, source_sequence)
    REFERENCES progressive_remote_reports(sim_job_id, sequence) ON DELETE CASCADE
);
--> statement-breakpoint
-- The operator authenticates the canonical observation signature. Pin the
-- entire row too, including the microsecond instant independent of time zone.
CREATE FUNCTION progressive_unused_material_runtime_pin(r progressive_cfd_runtime_progress)
RETURNS text LANGUAGE sql STABLE STRICT AS $$
  SELECT encode(sha256(convert_to(jsonb_build_array(
    (r).attempt_token, (r).engine_job_id, extract(epoch FROM (r).observed_at),
    (r).active_seconds, (r).limit_seconds, (r).solver_running, (r).observation, (r).observation_signature
  )::text, 'UTF8')), 'hex')
$$;
--> statement-breakpoint
-- Evaluate only for an exact receipt. The source PK and partial archive index
-- cover the head and bounded prefix. No report bodies or archive I/O here.
CREATE FUNCTION progressive_unused_material_claim_current(c progressive_unused_material_claims)
RETURNS boolean LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, public AS $$
  SELECT EXISTS (
    SELECT FROM public.progressive_cfd_attempts a
    JOIN public.progressive_cfd_units u ON u.id = a.unit_id
    JOIN public.progressive_cfd_runtime_progress r ON r.attempt_token = a.token
    JOIN public.progressive_remote_reports head ON head.sim_job_id = a.sim_job_id
      AND head.sequence = (c).source_sequence AND head.content_signature = (c).source_signature
    WHERE a.token = (c).attempt_token AND a.unit_id = (c).unit_id AND a.sim_job_id = (c).source_execution_id
      AND a.outcome = 'failed' AND a.finished_at IS NOT NULL AND a.active_seconds = 0
      AND a.error = 'terminal execution has no measured case evidence'
      AND r.engine_job_id = a.sim_job_id::text AND r.active_seconds = 0 AND r.solver_running IS FALSE
      AND r.observation #> '{case,solver_active_seconds}' = '0'::jsonb
      AND r.observation #> '{case,solver_running}' = 'false'::jsonb
      AND public.progressive_unused_material_runtime_pin(r) = (c).source_runtime_sha256
      AND NOT EXISTS (SELECT FROM public.progressive_cfd_evidence e WHERE e.attempt_token = a.token)
      AND NOT EXISTS (SELECT FROM public.result_attempts raw WHERE raw.sim_job_id = a.sim_job_id AND raw.aoa_deg = u.aoa_deg)
      AND NOT EXISTS (SELECT FROM public.solver_evidence_artifacts artifact
        WHERE artifact.sim_job_id = a.sim_job_id AND artifact.aoa_deg = u.aoa_deg)
      AND NOT EXISTS (SELECT FROM public.progressive_remote_reports later
        WHERE later.sim_job_id = a.sim_job_id AND later.sequence > (c).source_sequence)
      AND NOT EXISTS (SELECT FROM public.progressive_report_archive_members later
        WHERE later.source_kind = 'remote' AND later.sim_job_id = a.sim_job_id AND later.member_kind = 'report'
          AND later.sequence > (c).source_sequence)
      AND (SELECT count(*) FROM public.progressive_remote_reports prefix
        WHERE prefix.sim_job_id = a.sim_job_id AND prefix.archive_bundle_id IS NOT NULL
          AND prefix.sequence <= (c).source_sequence) = (c).source_sequence
  )
$$;
--> statement-breakpoint
CREATE FUNCTION guard_progressive_unused_material_claim() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF TG_OP = 'DELETE' AND pg_trigger_depth() > 1 THEN RETURN OLD; END IF;
  IF TG_OP <> 'INSERT' THEN
    RAISE EXCEPTION 'unused material claim receipts are immutable';
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM progressive_cfd_recovery_claims claim
    JOIN progressive_cfd_recovery_plans plan ON plan.id = claim.recovery_plan_id
    JOIN progressive_cfd_attempts attempt ON attempt.token = claim.attempt_token
    WHERE claim.attempt_token = NEW.attempt_token AND plan.id = NEW.recovery_plan_id
      AND plan.unit_id = NEW.unit_id AND attempt.unit_id = NEW.unit_id
      AND plan.ordinal = 1 AND plan.reason = 'material_domain'
      AND attempt.sim_job_id = NEW.source_execution_id
  ) OR public.progressive_unused_material_claim_current(NEW) IS NOT TRUE THEN
    RAISE EXCEPTION 'unused material receipt changed its exact claim, report or zero-work proof';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_unused_material_claim_guard BEFORE INSERT OR UPDATE OR DELETE
  ON progressive_unused_material_claims FOR EACH ROW EXECUTE FUNCTION guard_progressive_unused_material_claim();
--> statement-breakpoint
-- Admission selects a unit and writes the new claim in separate statements.
-- Serialize the last check with report publication and evidence ingestion.
-- A checkpoint extension consumes its own independent authorization.
CREATE FUNCTION guard_progressive_unused_material_admission() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
DECLARE permit public.progressive_unused_material_claims%ROWTYPE;
BEGIN
  SELECT * INTO permit FROM public.progressive_unused_material_claims WHERE recovery_plan_id = NEW.recovery_plan_id;
  IF NOT FOUND THEN RETURN NEW; END IF;
  IF EXISTS (SELECT FROM public.progressive_cfd_budget_extensions
    WHERE unit_id = permit.unit_id AND state = 'claimed' AND claim_attempt_token = NEW.attempt_token)
  THEN RETURN NEW; END IF;
  PERFORM 1 FROM public.progressive_cfd_attempts a
    JOIN public.sim_jobs j ON j.id = a.sim_job_id
    JOIN public.progressive_remote_dispatches d ON d.sim_job_id = j.id
    JOIN public.progressive_cfd_runtime_progress r ON r.attempt_token = a.token
    WHERE a.token = permit.attempt_token AND j.id = permit.source_execution_id
    FOR UPDATE OF a,j,d NOWAIT FOR SHARE OF r NOWAIT;
  IF NOT FOUND OR public.progressive_unused_material_claim_current(permit) IS NOT TRUE THEN
    RAISE EXCEPTION 'unused material proof changed before admission';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_unused_material_admission_guard BEFORE INSERT ON progressive_cfd_recovery_claims
  FOR EACH ROW EXECUTE FUNCTION guard_progressive_unused_material_admission();
