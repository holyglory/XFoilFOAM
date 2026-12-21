-- Separate research authority. No migration of existing lists, units or leases.
-- Recheck the nominated angle across every generation. The existing unique
-- work index begins with generation_id and cannot probe by target alone.
CREATE INDEX progressive_work_target_owner_idx ON progressive_work(target_id,id);
--> statement-breakpoint
CREATE TABLE progressive_fast_rho_cohorts (
  review_sha256 text PRIMARY KEY CHECK (review_sha256 ~ '^[0-9a-f]{64}$'),
  plan_revision_id uuid NOT NULL UNIQUE REFERENCES sim_campaign_plan_revisions(id) ON DELETE CASCADE,
  generation_id uuid NOT NULL REFERENCES progressive_generations(id) ON DELETE CASCADE,
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id),
  pilot_window_id uuid NOT NULL UNIQUE REFERENCES registered_short_work_only_windows(id),
  pilot_review_sha256 text NOT NULL UNIQUE REFERENCES progressive_fast_rho_tail_policies(review_sha256) ON DELETE CASCADE,
  header jsonb NOT NULL,
  member_hashes text[] NOT NULL,
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (expires_at > activated_at AND expires_at <= activated_at + interval '24 hours'),
  CHECK (cardinality(member_hashes) BETWEEN 1 AND 96 AND array_ndims(member_hashes)=1
    AND array_lower(member_hashes,1)=1 AND array_position(member_hashes,NULL) IS NULL),
  CHECK ((header->>'policy'='paused-fast-rho-cohort-v4' AND header->>'recipe'='openfoam-fast-rho-tail-v1'
    AND header->>'generationId'=generation_id::text AND header->>'planRevisionId'=plan_revision_id::text
    AND header->>'solverId'=solver_id::text AND header->>'pilotWindowId'=pilot_window_id::text
    AND header->>'pilotReviewSha256'=pilot_review_sha256 AND (header->>'expiresAt')::timestamptz=expires_at
    AND (header->>'memberCount')::int=cardinality(member_hashes)) IS TRUE)
);
CREATE INDEX progressive_fast_rho_cohorts_probe_idx ON progressive_fast_rho_cohorts(solver_id,expires_at);
CREATE TABLE progressive_fast_rho_cohort_disables (
  review_sha256 text PRIMARY KEY REFERENCES progressive_fast_rho_cohorts(review_sha256) ON DELETE CASCADE,
  disabled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE progressive_fast_rho_cohort_members (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  review_sha256 text NOT NULL REFERENCES progressive_fast_rho_cohorts(review_sha256) ON DELETE CASCADE,
  position integer NOT NULL CHECK (position BETWEEN 0 AND 95),
  work_id uuid NOT NULL REFERENCES progressive_work(id) ON DELETE CASCADE,
  target_id text NOT NULL REFERENCES polar_analysis_targets(id),
  receipt jsonb NOT NULL,
  receipt_sha256 text NOT NULL CHECK (receipt_sha256 ~ '^[0-9a-f]{64}$'),
  window_id uuid REFERENCES registered_short_work_only_windows(id),
  attempt_token uuid UNIQUE REFERENCES progressive_cfd_attempts(token),
  UNIQUE (review_sha256,position),
  UNIQUE (review_sha256,target_id),
  UNIQUE (review_sha256,work_id),
  CHECK ((window_id IS NULL)=(attempt_token IS NULL)),
  CHECK ((receipt->>'unitId'=unit_id::text AND receipt->>'workId'=work_id::text
    AND receipt->>'targetId'=target_id AND receipt->>'recipeId' ~ '^[0-9a-f]{64}$'
    AND receipt->'remainingSeconds'='900'::jsonb) IS TRUE)
);
CREATE INDEX progressive_fast_rho_cohort_ready_idx ON progressive_fast_rho_cohort_members(review_sha256,position)
  WHERE attempt_token IS NULL;
CREATE TRIGGER progressive_fast_rho_cohorts_immutable BEFORE UPDATE ON progressive_fast_rho_cohorts
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_rho_cohort_disables_immutable BEFORE UPDATE ON progressive_fast_rho_cohort_disables
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
--> statement-breakpoint
-- The only transition is one atomic spend. Keep a partial index of unspent
-- members so the last assignment need not read all the preceding attempts.
CREATE FUNCTION guard_fast_rho_cohort_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='INSERT' THEN
    IF NEW.attempt_token IS NOT NULL OR NOT EXISTS (
      SELECT FROM progressive_fast_rho_cohorts c WHERE c.review_sha256=NEW.review_sha256
      AND c.member_hashes[NEW.position+1]=NEW.receipt_sha256
    ) THEN RAISE EXCEPTION 'Invalid FAST cohort member'; END IF;
  ELSIF OLD.attempt_token IS NOT NULL OR NEW.attempt_token IS NULL OR
      to_jsonb(OLD)-'window_id'-'attempt_token' IS DISTINCT FROM to_jsonb(NEW)-'window_id'-'attempt_token' THEN
    RAISE EXCEPTION 'FAST cohort membership and issued claims are immutable';
  ELSIF NOT EXISTS (
    SELECT FROM progressive_fast_rho_cohorts c
    JOIN registered_short_work_only_windows w ON w.id=NEW.window_id AND w.solver_id=c.solver_id
    JOIN progressive_cfd_attempts a ON a.token=NEW.attempt_token AND a.unit_id=NEW.unit_id
    WHERE c.review_sha256=NEW.review_sha256 AND w.plan->>'cohortReviewSha256'=c.review_sha256
      AND w.plan->>'policy'='paused-fast-rho-cohort-v4' AND w.ended_at IS NULL
      AND w.expires_at>clock_timestamp() AND w.expires_at<=c.expires_at AND a.outcome='running'
      AND a.owner='remote-progressive-'||c.solver_id::text
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
  ) THEN
    RAISE EXCEPTION 'FAST cohort spend requires its exact open window and registered attempt';
  END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER progressive_fast_rho_cohort_member_guard BEFORE INSERT OR UPDATE ON progressive_fast_rho_cohort_members
  FOR EACH ROW EXECUTE FUNCTION guard_fast_rho_cohort_member();
