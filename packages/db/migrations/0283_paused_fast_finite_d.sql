-- Only a separate, reviewed cold finite-D window can spend a new zero.
-- No data, registration, scheduling switch, window or grant is installed.
-- Retain the V4/V5 checks, plan/policy uniqueness and immutable predecessor FK.
ALTER TABLE progressive_fast_rho_cohorts
  DROP CONSTRAINT progressive_fast_rho_cohorts_identity,
  ADD CONSTRAINT progressive_fast_rho_cohorts_identity CHECK ((
    header->>'generationId'=generation_id::text AND header->>'planRevisionId'=plan_revision_id::text
    AND header->>'solverId'=solver_id::text AND header->>'pilotWindowId'=pilot_window_id::text
    AND (header->>'expiresAt')::timestamptz=expires_at AND (header->>'memberCount')::int=cardinality(member_hashes)
    AND ((header->>'policy'='paused-fast-rho-cohort-v4' AND header->>'recipe'='openfoam-fast-rho-tail-v1'
      AND header->>'pilotReviewSha256'=pilot_review_sha256 AND predecessor_review_sha256 IS NULL)
    OR (header->>'policy'='paused-fast-rho-compact-v5' AND header->>'recipe'='openfoam-fast-rho-tail-v2'
      AND header->>'pilotReviewSha256'=predecessor_review_sha256 AND pilot_review_sha256 IS NULL
      AND header->>'pilotProofSha256' ~ '^[0-9a-f]{64}$')
    OR (header->>'policy'='paused-fast-finite-d-v6' AND header->>'recipe'='openfoam-fast-finite-d-v1'
      AND header->>'pilotReviewSha256'=predecessor_review_sha256 AND pilot_review_sha256 IS NULL
      AND header->>'pilotProofSha256' ~ '^[0-9a-f]{64}$' AND header->>'scopeSignature' ~ '^[0-9a-f]{64}$'
      AND jsonb_typeof(header->'applicationSha256')='string' AND header->>'applicationSha256' ~ '^[0-9a-f]{64}$'
      AND jsonb_typeof(header->'engineBuild')='string' AND header->>'engineBuild' ~ '^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$'
      AND header->'worker' @> '{"cpuCapacity":96,"cpuBudget":96}'::jsonb
      AND jsonb_typeof(header#>'{worker,workerBuild}')='string' AND header#>>'{worker,workerBuild}'<>''
      AND array_to_string(member_hashes,',') ~ '^[0-9a-f]{64}(,[0-9a-f]{64})*$'
      AND header->>'membersSha256'=encode(sha256(convert_to(array_to_json(member_hashes)::text,'UTF8')),'hex')))
  ) IS TRUE);
--> statement-breakpoint
-- The operator authenticates the signed predecessor, stops, exact archives
-- and receipts at review, activation and open. Bind the same ended V5 window
-- here, without tying a historical V5 worker build to the new experiment.
CREATE OR REPLACE FUNCTION guard_fast_rho_compact_predecessor() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.header->>'policy' IN ('paused-fast-rho-compact-v5','paused-fast-finite-d-v6') AND NOT EXISTS (
    SELECT FROM progressive_fast_rho_cohorts prior
    JOIN progressive_fast_rho_cohort_disables d USING(review_sha256)
    JOIN registered_short_work_only_windows w ON w.id=NEW.pilot_window_id AND w.solver_id=prior.solver_id
    WHERE prior.review_sha256=NEW.predecessor_review_sha256 AND prior.solver_id=NEW.solver_id
      AND prior.generation_id=NEW.generation_id AND prior.plan_revision_id=NEW.plan_revision_id
      AND ((NEW.header->>'policy'='paused-fast-rho-compact-v5'
            AND prior.header->>'policy'='paused-fast-rho-cohort-v4' AND w.plan->'version'='4'::jsonb)
        OR (NEW.header->>'policy'='paused-fast-finite-d-v6'
            AND prior.header->>'policy'='paused-fast-rho-compact-v5' AND w.plan->'version'='5'::jsonb
            AND w.plan @> (prior.header->'worker') AND w.expires_at<=prior.expires_at
            AND w.plan @> jsonb_build_object('maxCases',1,'maxActiveSeconds',900,
              'memberCount',cardinality(prior.member_hashes),'solverId',prior.solver_id,'generationId',prior.generation_id,
              'planRevisionId',prior.plan_revision_id,'campaignId',prior.header->>'campaignId','epochId',prior.header->>'epochId')))
      AND prior.header->>'scopeSignature'=NEW.header->>'scopeSignature'
      AND prior.header->>'campaignId'=NEW.header->>'campaignId' AND prior.header->>'epochId'=NEW.header->>'epochId'
      AND w.plan->>'cohortReviewSha256'=prior.review_sha256 AND w.plan->>'policy'=prior.header->>'policy'
      AND w.ended_at>=d.disabled_at
      AND cardinality(prior.member_hashes)=(SELECT count(*) FROM progressive_fast_rho_cohort_members m
        JOIN progressive_cfd_attempts a ON a.token=m.attempt_token AND a.unit_id=m.unit_id
        WHERE m.review_sha256=prior.review_sha256 AND m.window_id=w.id
          AND a.finished_at IS NOT NULL AND a.outcome IN ('complete','failed'))
  ) THEN
    IF NEW.header->>'policy'='paused-fast-finite-d-v6' THEN
      RAISE EXCEPTION 'FAST finite D requires the exact disabled and ended V5 cohort';
    END IF;
    RAISE EXCEPTION 'FAST compact requires the exact ended v4 cohort';
  END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE OR REPLACE FUNCTION guard_fast_rho_cohort_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='INSERT' THEN
    IF NEW.attempt_token IS NOT NULL OR NOT EXISTS (
      SELECT FROM progressive_fast_rho_cohorts c WHERE c.review_sha256=NEW.review_sha256
      AND c.member_hashes[NEW.position+1]=NEW.receipt_sha256
      AND (c.header->>'policy'='paused-fast-rho-cohort-v4' OR
        (c.header->>'policy'='paused-fast-rho-compact-v5' AND
         NEW.receipt @> '{"fastRhoTailVersion":2,"speedMps":90,"targetYPlus":40,
          "actualMesher":"blockmesh-cgrid-finite-compact-v1","meshCacheVersion":"finite-edge-compact-v1"}'::jsonb) OR
        (c.header->>'policy'='paused-fast-finite-d-v6'
         AND NEW.receipt @> '{"fastFiniteDVersion":1,"speedMps":166,"alpha":0,"quota":2,"targetYPlus":40,
          "actualMesher":"blockmesh-cgrid-finite-compact-v1","meshCacheVersion":"finite-edge-compact-v1"}'::jsonb
         AND NOT (NEW.receipt ?| ARRAY['fastRhoTailVersion','fastGasSelectorVersion','fastWakeVersion'])
         AND NEW.receipt->'credited' IN ('0'::jsonb,'1'::jsonb)
         AND NEW.receipt->>'sourceSha256' ~ '^[0-9a-f]{64}$' AND NEW.receipt->>'originalRecipeId' ~ '^[0-9a-f]{64}$'
         AND NEW.receipt->>'originalRecipeId'<>NEW.receipt->>'recipeId'
         AND EXISTS (SELECT FROM progressive_cfd_units u JOIN progressive_work work ON work.id=u.work_id
           WHERE u.id=NEW.unit_id AND u.aoa_deg=0 AND u.state='pending' AND u.attempts=0 AND u.active_seconds=0
             AND u.active_budget_seconds=900 AND u.lease_token IS NULL AND u.lease_owner IS NULL AND u.lease_until IS NULL
             AND work.id=NEW.work_id AND work.target_id=NEW.target_id AND work.stage=2 AND work.state='pending'
             AND work.generation_id=c.generation_id AND NOT EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=u.id))))
    ) THEN RAISE EXCEPTION 'Invalid FAST cohort member'; END IF;
  ELSIF OLD.attempt_token IS NOT NULL OR NEW.attempt_token IS NULL OR
      to_jsonb(OLD)-'window_id'-'attempt_token' IS DISTINCT FROM to_jsonb(NEW)-'window_id'-'attempt_token' THEN
    RAISE EXCEPTION 'FAST cohort membership and issued claims are immutable';
  ELSIF NOT EXISTS (
    SELECT FROM progressive_fast_rho_cohorts c
    JOIN registered_short_work_only_windows w ON w.id=NEW.window_id AND w.solver_id=c.solver_id
    JOIN progressive_cfd_attempts a ON a.token=NEW.attempt_token AND a.unit_id=NEW.unit_id
    WHERE c.review_sha256=NEW.review_sha256 AND w.plan->>'cohortReviewSha256'=c.review_sha256
      AND w.plan->>'policy'=c.header->>'policy' AND w.ended_at IS NULL
      AND ((w.plan->>'policy'='paused-fast-rho-cohort-v4' AND w.plan->'version'='4'::jsonb)
        OR (w.plan->>'policy'='paused-fast-rho-compact-v5'
          AND w.plan @> jsonb_build_object('version',5,'maxCases',1,'maxActiveSeconds',900,
            'memberCount',cardinality(c.member_hashes),'solverId',c.solver_id,'generationId',c.generation_id,
            'planRevisionId',c.plan_revision_id,'campaignId',c.header->>'campaignId','epochId',c.header->>'epochId'))
        OR (w.plan->>'policy'='paused-fast-finite-d-v6'
          AND w.plan @> (c.header->'worker')
          AND w.plan @> jsonb_build_object('version',6,'maxCases',1,'maxActiveSeconds',900,
            'engineBuild',c.header->>'engineBuild','applicationSha256',c.header->>'applicationSha256',
            'memberCount',cardinality(c.member_hashes),'solverId',c.solver_id,'generationId',c.generation_id,
            'planRevisionId',c.plan_revision_id,'campaignId',c.header->>'campaignId','epochId',c.header->>'epochId')
          AND EXISTS (SELECT FROM progressive_cfd_units u JOIN progressive_work work ON work.id=u.work_id
            WHERE u.id=NEW.unit_id AND u.aoa_deg=0 AND u.state='leased' AND u.attempts=1 AND u.active_seconds=0
              AND u.active_budget_seconds=900 AND u.lease_token=a.token AND u.lease_owner=a.owner
              AND u.lease_until=a.lease_until AND a.lease_until>clock_timestamp() AND a.active_seconds=0
              AND work.id=NEW.work_id AND work.target_id=NEW.target_id AND work.stage=2 AND work.generation_id=c.generation_id
              AND NOT EXISTS (SELECT FROM progressive_cfd_attempts other WHERE other.unit_id=u.id AND other.token<>a.token))))
      AND w.expires_at>clock_timestamp() AND w.expires_at<=c.expires_at AND a.outcome='running'
      AND a.owner='remote-progressive-'||c.solver_id::text
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
  ) THEN
    RAISE EXCEPTION 'FAST cohort spend requires its exact open window and registered attempt';
  END IF;
  RETURN NEW;
END;
$$;
