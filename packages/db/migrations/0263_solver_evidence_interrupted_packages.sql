-- A cancelled registered HZ job can leave one next, unpublished evidence
-- directory with a truncated zstd source archive.  This catalog is a private
-- preservation acknowledgement only.  It has no result, attempt, artifact,
-- publication, or deletion authority and deliberately does not reuse the
-- complete-evidence/quarantine guards from 0077 or 0193.
CREATE TABLE public.solver_evidence_interrupted_packages (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  sim_job_id uuid NOT NULL REFERENCES public.sim_jobs(id) ON DELETE RESTRICT,
  dispatch_epoch_id uuid NOT NULL REFERENCES public.calculation_epochs(id) ON DELETE RESTRICT,
  dispatch_generation_id uuid NOT NULL REFERENCES public.progressive_generations(id) ON DELETE RESTRICT,
  promise_id uuid NOT NULL REFERENCES public.sync_sweep_promises(id) ON DELETE RESTRICT,
  registered_solver_id uuid NOT NULL REFERENCES public.registered_remote_solvers(id) ON DELETE RESTRICT,
  source_instance_id text NOT NULL,
  engine_job_id text NOT NULL,
  engine_case_slug text NOT NULL,
  scope_cases_path text NOT NULL,
  interrupted_aoa_deg double precision NOT NULL,
  delivered_case_count integer NOT NULL,
  dispatch_signature text NOT NULL,
  scope_sha256 text NOT NULL,
  proof_sha256 text NOT NULL,
  proof_byte_size bigint NOT NULL,
  proof_object_bucket text NOT NULL,
  proof_object_key text NOT NULL,
  proof_object_generation text NOT NULL,
  proof_object_crc32c text NOT NULL,
  original_manifest_sha256 text NOT NULL,
  original_manifest_byte_size bigint NOT NULL,
  truncated_original_sha256 text NOT NULL,
  truncated_original_byte_size bigint NOT NULL,
  declared_member_set_sha256 text NOT NULL,
  declared_member_count integer NOT NULL,
  retained_member_set_sha256 text NOT NULL,
  retained_member_count integer NOT NULL,
  missing_member_set_sha256 text NOT NULL,
  missing_member_count integer NOT NULL,
  sibling_derived_member_count integer NOT NULL,
  package_member_set_sha256 text NOT NULL,
  package_member_count integer NOT NULL,
  object_sha256 text NOT NULL,
  object_byte_size bigint NOT NULL,
  object_crc32c text NOT NULL,
  object_bucket text NOT NULL,
  object_key text NOT NULL,
  object_generation text NOT NULL,
  verification_mode text NOT NULL,
  restored_member_count integer NOT NULL,
  generation_pinned boolean NOT NULL DEFAULT true,
  all_members_restored boolean NOT NULL DEFAULT true,
  provenance jsonb NOT NULL,
  verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT solver_evidence_interrupted_packages_identity_uq
    UNIQUE (sim_job_id, scope_cases_path),
  CONSTRAINT solver_evidence_interrupted_packages_object_uq
    UNIQUE (object_bucket, object_key, object_generation),
  CONSTRAINT solver_evidence_interrupted_packages_source_check CHECK (
    source_instance_id ~ '^[A-Za-z0-9._:-]{1,200}$'
    AND engine_job_id = sim_job_id::text
    AND btrim(engine_case_slug) <> ''
    AND engine_case_slug !~ '[/\\]'
    AND engine_case_slug NOT IN ('.', '..')
    AND scope_cases_path = 'cases/' || engine_case_slug || '/a' || delivered_case_count::text || '/evidence'
    AND delivered_case_count >= 0
    AND interrupted_aoa_deg BETWEEN -180 AND 180
  ),
  CONSTRAINT solver_evidence_interrupted_packages_signature_check CHECK (
    dispatch_signature ~ '^[a-f0-9]{64}$'
    AND scope_sha256 ~ '^[a-f0-9]{64}$'
    AND proof_sha256 ~ '^[a-f0-9]{64}$'
    AND original_manifest_sha256 ~ '^[a-f0-9]{64}$'
    AND truncated_original_sha256 ~ '^[a-f0-9]{64}$'
    AND declared_member_set_sha256 ~ '^[a-f0-9]{64}$'
    AND retained_member_set_sha256 ~ '^[a-f0-9]{64}$'
    AND missing_member_set_sha256 ~ '^[a-f0-9]{64}$'
    AND package_member_set_sha256 ~ '^[a-f0-9]{64}$'
    AND object_sha256 ~ '^[a-f0-9]{64}$'
  ),
  CONSTRAINT solver_evidence_interrupted_packages_size_check CHECK (
    -- hz_cancelled_forensic.py MAX_JSON: only detached proof metadata is kept here.
    proof_byte_size BETWEEN 1 AND 67108864
    AND original_manifest_byte_size > 0
    AND truncated_original_byte_size > 0
    AND object_byte_size > 0
  ),
  CONSTRAINT solver_evidence_interrupted_packages_member_check CHECK (
    declared_member_count > 0
    AND retained_member_count = declared_member_count
    AND retained_member_set_sha256 = declared_member_set_sha256
    AND missing_member_count = 0
    AND missing_member_set_sha256 = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
    AND sibling_derived_member_count = 0
    AND package_member_count > 0
    AND restored_member_count >= package_member_count
  ),
  CONSTRAINT solver_evidence_interrupted_packages_object_check CHECK (
    object_bucket ~ '^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$'
    AND object_key = 'solver-evidence-partial/v1/sha256/' || left(object_sha256, 2) || '/' || object_sha256 || '.tar.zst'
    AND object_generation ~ '^[1-9][0-9]{0,19}$'
    AND object_crc32c ~ '^[A-Za-z0-9+/]{6}==$'
    AND encode(decode(object_crc32c, 'base64'), 'base64') = object_crc32c
    AND proof_object_bucket = object_bucket
    AND proof_object_key = 'solver-evidence-partial/v1/proofs/sha256/' || left(proof_sha256, 2) || '/' || proof_sha256 || '.json'
    AND proof_object_generation ~ '^[1-9][0-9]{0,19}$'
    AND proof_object_crc32c ~ '^[A-Za-z0-9+/]{6}==$'
    AND encode(decode(proof_object_crc32c, 'base64'), 'base64') = proof_object_crc32c
  ),
  CONSTRAINT solver_evidence_interrupted_packages_verification_check CHECK (
    generation_pinned
    AND all_members_restored
    AND verification_mode = 'archive+manifest+all-members-restore:' || package_member_count::text
  ),
  CONSTRAINT solver_evidence_interrupted_packages_provenance_check CHECK (
    jsonb_typeof(provenance) = 'object'
    AND octet_length(provenance::text) <= 65536
    AND provenance->>'codec' = 'hz_cancelled_forensic'
    AND provenance->>'codecVersion' = '1'
    AND provenance->>'sourceInstanceId' = source_instance_id
    AND btrim(COALESCE(provenance->>'operationId', '')) <> ''
    AND btrim(COALESCE(provenance->>'actor', '')) <> ''
    AND btrim(COALESCE(provenance->>'reason', '')) <> ''
  )
);
--> statement-breakpoint
CREATE INDEX solver_evidence_interrupted_packages_job_idx
  ON public.solver_evidence_interrupted_packages (sim_job_id, delivered_case_count);
--> statement-breakpoint
CREATE INDEX solver_evidence_interrupted_packages_source_idx
  ON public.solver_evidence_interrupted_packages (source_instance_id, registered_solver_id);
--> statement-breakpoint
CREATE OR REPLACE FUNCTION public.enforce_solver_evidence_interrupted_package_owner()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
DECLARE
  assignment record;
  expected_alpha double precision;
BEGIN
  SELECT job.id, job.engine_job_id, job.completed_cases, job.total_cases,
    dispatch.promise_id, dispatch.solver_id, dispatch.content_signature,
    dispatch.envelope, promise.source_instance_id,
    generation.id AS generation_id, generation.epoch_id,
    generation.campaign_id, generation.status AS generation_status,
    epoch.id AS epoch_id, campaign.id AS campaign_id,
    campaign.status AS campaign_status
  INTO assignment
  FROM public.sim_jobs job
  JOIN public.progressive_remote_dispatches dispatch
    ON dispatch.sim_job_id = job.id
  JOIN public.sync_sweep_promises promise
    ON promise.id = dispatch.promise_id
    AND promise.registered_solver_id = dispatch.solver_id
    AND promise.source_instance_id IS NOT NULL
  JOIN public.registered_remote_solvers solver
    ON solver.id = dispatch.solver_id
    AND solver.instance_id = promise.source_instance_id
  JOIN public.progressive_generations generation
    ON generation.id::text = dispatch.envelope#>>'{scope,generationId}'
    AND generation.campaign_id = job.campaign_id
  JOIN public.calculation_epochs epoch
    ON epoch.id::text = dispatch.envelope#>>'{scope,epochId}'
    AND generation.epoch_id = epoch.id
  JOIN public.sim_campaigns campaign
    ON campaign.id = job.campaign_id
    AND campaign.id = generation.campaign_id
  JOIN public.sync_api_settings settings
    ON settings.id = 1
    AND settings.remote_solver_enabled = false
  WHERE job.id = NEW.sim_job_id
    AND job.engine_job_id = job.id::text
    AND job.status = 'failed'
    AND job.engine_state = 'failed'
    AND job.campaign_id IS NOT NULL
    AND campaign.status IN ('active', 'attention', 'paused')
    AND generation.status IN ('active', 'attention')
    AND job.completed_cases = NEW.delivered_case_count
    AND job.total_cases = jsonb_array_length(dispatch.envelope#>'{scope,units}')
    AND job.request_payload->'engineRequest' = dispatch.envelope->'request'
    AND jsonb_typeof(job.request_payload->'remoteStartAuthorization') = 'object'
    AND (job.request_payload->'remoteStartAuthorization')-
      ARRAY['kind','executionId','contentSignature','authorizedAt','expiresAt'] = '{}'::jsonb
    AND job.request_payload#>>'{remoteStartAuthorization,kind}' = 'authorized'
    AND job.request_payload#>>'{remoteStartAuthorization,executionId}' = job.id::text
    AND job.request_payload#>>'{remoteStartAuthorization,contentSignature}' = dispatch.content_signature
    AND jsonb_typeof(job.request_payload#>'{remoteStartAuthorization,authorizedAt}') = 'string'
    AND jsonb_typeof(job.request_payload#>'{remoteStartAuthorization,expiresAt}') = 'string'
    AND btrim(job.request_payload#>>'{remoteStartAuthorization,authorizedAt}') <> ''
    AND btrim(job.request_payload#>>'{remoteStartAuthorization,expiresAt}') <> ''
    AND NEW.dispatch_epoch_id = epoch.id
    AND NEW.dispatch_generation_id = generation.id
    AND NEW.promise_id = dispatch.promise_id
    AND NEW.registered_solver_id = dispatch.solver_id
    AND NEW.source_instance_id = promise.source_instance_id
    AND NEW.engine_job_id = job.engine_job_id
    AND NEW.dispatch_signature = dispatch.content_signature;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'Interrupted HZ package has no exact live registered terminal owner';
  END IF;

  SELECT (item.unit->>'alpha')::double precision
  INTO expected_alpha
  FROM jsonb_array_elements(assignment.envelope#>'{scope,units}') WITH ORDINALITY AS item(unit, ordinal)
  WHERE item.ordinal = NEW.delivered_case_count + 1;
  IF expected_alpha IS NULL OR NEW.interrupted_aoa_deg IS DISTINCT FROM expected_alpha THEN
    RAISE EXCEPTION 'Interrupted HZ package does not name the exact next scope case';
  END IF;

  IF EXISTS (
    SELECT FROM public.result_attempts attempt
    WHERE (attempt.sim_job_id = NEW.sim_job_id OR attempt.engine_job_id = NEW.engine_job_id)
      AND attempt.aoa_deg = NEW.interrupted_aoa_deg
  ) OR EXISTS (
    SELECT FROM public.results result
    WHERE (result.sim_job_id = NEW.sim_job_id OR result.engine_job_id = NEW.engine_job_id)
      AND result.aoa_deg = NEW.interrupted_aoa_deg
  ) OR EXISTS (
    SELECT FROM public.solver_evidence_artifacts artifact
    WHERE (artifact.sim_job_id = NEW.sim_job_id OR artifact.engine_job_id = NEW.engine_job_id)
      AND artifact.aoa_deg = NEW.interrupted_aoa_deg
  ) THEN
    RAISE EXCEPTION 'Interrupted HZ package angle already has scientific ownership';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER solver_evidence_interrupted_packages_owner
  BEFORE INSERT ON public.solver_evidence_interrupted_packages
  FOR EACH ROW EXECUTE FUNCTION public.enforce_solver_evidence_interrupted_package_owner();
--> statement-breakpoint
CREATE OR REPLACE FUNCTION public.reject_solver_evidence_interrupted_package_mutation()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  RAISE EXCEPTION 'Interrupted HZ package acknowledgements are immutable';
END $$;
--> statement-breakpoint
CREATE TRIGGER solver_evidence_interrupted_packages_immutable
  BEFORE UPDATE OR DELETE ON public.solver_evidence_interrupted_packages
  FOR EACH ROW EXECUTE FUNCTION public.reject_solver_evidence_interrupted_package_mutation();
--> statement-breakpoint
CREATE TRIGGER solver_evidence_interrupted_packages_no_truncate
  BEFORE TRUNCATE ON public.solver_evidence_interrupted_packages
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_solver_evidence_interrupted_package_mutation();
