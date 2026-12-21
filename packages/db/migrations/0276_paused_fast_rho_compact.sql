-- V4 retains the original v3 policy FK and signed header. Only v5 can
-- reference a v4 cohort. No authority, memberships or windows are seeded.
DO $$
DECLARE original_check text;
BEGIN
  SELECT conname INTO STRICT original_check FROM pg_constraint
    WHERE conrelid='progressive_fast_rho_cohorts'::regclass AND contype='c'
      AND pg_get_constraintdef(oid) LIKE '%paused-fast-rho-cohort-v4%';
  EXECUTE format('ALTER TABLE progressive_fast_rho_cohorts DROP CONSTRAINT %I',original_check);
END;
$$;
--> statement-breakpoint
ALTER TABLE progressive_fast_rho_cohorts
  DROP CONSTRAINT progressive_fast_rho_cohorts_plan_revision_id_key,
  ALTER COLUMN pilot_review_sha256 DROP NOT NULL,
  ADD COLUMN predecessor_review_sha256 text UNIQUE REFERENCES progressive_fast_rho_cohorts(review_sha256) ON DELETE CASCADE,
  ADD CONSTRAINT progressive_fast_rho_cohorts_identity CHECK ((
    header->>'generationId'=generation_id::text AND header->>'planRevisionId'=plan_revision_id::text
    AND header->>'solverId'=solver_id::text AND header->>'pilotWindowId'=pilot_window_id::text
    AND (header->>'expiresAt')::timestamptz=expires_at AND (header->>'memberCount')::int=cardinality(member_hashes)
    AND ((header->>'policy'='paused-fast-rho-cohort-v4' AND header->>'recipe'='openfoam-fast-rho-tail-v1'
      AND header->>'pilotReviewSha256'=pilot_review_sha256 AND predecessor_review_sha256 IS NULL)
    OR (header->>'policy'='paused-fast-rho-compact-v5' AND header->>'recipe'='openfoam-fast-rho-tail-v2'
      AND header->>'pilotReviewSha256'=predecessor_review_sha256 AND pilot_review_sha256 IS NULL
      AND header->>'pilotProofSha256' ~ '^[0-9a-f]{64}$'))
  ) IS TRUE);
CREATE UNIQUE INDEX progressive_fast_rho_cohorts_plan_policy_idx
  ON progressive_fast_rho_cohorts(plan_revision_id,(header->>'policy'));
--> statement-breakpoint
-- The operator verifies and hashes all retained terminal outcomes before
-- approval and again on open. Reject an unended or unrelated predecessor
-- even on a direct insert.
CREATE FUNCTION guard_fast_rho_compact_predecessor() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.header->>'policy'='paused-fast-rho-compact-v5' AND NOT EXISTS (
    SELECT FROM progressive_fast_rho_cohorts prior
    JOIN progressive_fast_rho_cohort_disables d USING(review_sha256)
    JOIN registered_short_work_only_windows w ON w.id=NEW.pilot_window_id AND w.solver_id=prior.solver_id
    WHERE prior.review_sha256=NEW.predecessor_review_sha256 AND prior.solver_id=NEW.solver_id
      AND prior.generation_id=NEW.generation_id AND prior.plan_revision_id=NEW.plan_revision_id
      AND prior.header->>'policy'='paused-fast-rho-cohort-v4'
      AND prior.header->>'scopeSignature'=NEW.header->>'scopeSignature'
      AND prior.header->>'campaignId'=NEW.header->>'campaignId' AND prior.header->>'epochId'=NEW.header->>'epochId'
      AND w.plan->>'cohortReviewSha256'=prior.review_sha256 AND w.plan->>'policy'=prior.header->>'policy'
      AND w.plan->'version'='4'::jsonb AND w.ended_at>=d.disabled_at
      AND cardinality(prior.member_hashes)=(SELECT count(*) FROM progressive_fast_rho_cohort_members m
        JOIN progressive_cfd_attempts a ON a.token=m.attempt_token AND a.unit_id=m.unit_id
        WHERE m.review_sha256=prior.review_sha256 AND m.window_id=w.id
          AND a.finished_at IS NOT NULL AND a.outcome IN ('complete','failed'))
  ) THEN RAISE EXCEPTION 'FAST compact requires the exact ended v4 cohort'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER progressive_fast_rho_compact_predecessor BEFORE INSERT ON progressive_fast_rho_cohorts
  FOR EACH ROW EXECUTE FUNCTION guard_fast_rho_compact_predecessor();
--> statement-breakpoint
CREATE OR REPLACE FUNCTION guard_fast_rho_cohort_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='INSERT' THEN
    IF NEW.attempt_token IS NOT NULL OR NOT EXISTS (
      SELECT FROM progressive_fast_rho_cohorts c WHERE c.review_sha256=NEW.review_sha256
      AND c.member_hashes[NEW.position+1]=NEW.receipt_sha256
      AND (c.header->>'policy'='paused-fast-rho-cohort-v4' OR
        NEW.receipt @> '{"fastRhoTailVersion":2,"speedMps":90,"targetYPlus":40,
          "actualMesher":"blockmesh-cgrid-finite-compact-v1","meshCacheVersion":"finite-edge-compact-v1"}'::jsonb)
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
            'planRevisionId',c.plan_revision_id,'campaignId',c.header->>'campaignId','epochId',c.header->>'epochId')))
      AND w.expires_at>clock_timestamp() AND w.expires_at<=c.expires_at AND a.outcome='running'
      AND a.owner='remote-progressive-'||c.solver_id::text
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
  ) THEN
    RAISE EXCEPTION 'FAST cohort spend requires its exact open window and registered attempt';
  END IF;
  RETURN NEW;
END;
$$;
