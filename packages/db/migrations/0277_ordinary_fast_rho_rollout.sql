-- No rows are seeded or carried over from V5. One bounded decision per plan.
CREATE TABLE progressive_fast_rho_rollouts (
  review_sha256 text PRIMARY KEY CHECK (review_sha256 ~ '^[0-9a-f]{64}$'),
  plan_revision_id uuid NOT NULL UNIQUE REFERENCES sim_campaign_plan_revisions(id) ON DELETE CASCADE,
  generation_id uuid NOT NULL REFERENCES progressive_generations(id) ON DELETE CASCADE,
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id),
  pilot_window_id uuid NOT NULL UNIQUE REFERENCES registered_short_work_only_windows(id),
  pilot_review_sha256 text NOT NULL UNIQUE REFERENCES progressive_fast_rho_cohorts(review_sha256) ON DELETE CASCADE,
  header jsonb NOT NULL,
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (expires_at>activated_at AND expires_at<=activated_at+interval '24 hours'),
  CHECK ((header->>'policy'='ordinary-fast-rho-compact-v1' AND header->>'recipe'='openfoam-fast-rho-tail-v2'
    AND header->>'generationId'=generation_id::text AND header->>'planRevisionId'=plan_revision_id::text
    AND header->>'solverId'=solver_id::text AND header->>'pilotWindowId'=pilot_window_id::text
    AND header->>'pilotReviewSha256'=pilot_review_sha256 AND (header->>'expiresAt')::timestamptz=expires_at
    AND header->>'pilotProofSha256' ~ '^[0-9a-f]{64}$' AND header->>'scopeSignature' ~ '^[0-9a-f]{64}$'
    AND header->>'engineBuild' ~ '^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$'
    AND header->>'applicationSha256' ~ '^[0-9a-f]{64}$'
    AND (header->>'maxAttempts')::int BETWEEN 1 AND 96
    AND (header->>'maxSuccesses')::int BETWEEN 1 AND (header->>'maxAttempts')::int
    AND (header->>'maxInFlight')::int BETWEEN 1 AND least(8,(header->>'maxSuccesses')::int)
    AND header->'maxFailures'='1'::jsonb) IS TRUE)
);
CREATE INDEX progressive_fast_rho_rollouts_probe_idx ON progressive_fast_rho_rollouts(solver_id,expires_at);
CREATE TABLE progressive_fast_rho_rollout_disables (
  review_sha256 text PRIMARY KEY REFERENCES progressive_fast_rho_rollouts(review_sha256) ON DELETE CASCADE,
  reason text NOT NULL CHECK (reason IN ('operator','failed','expired','cancelled')),
  disabled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE progressive_fast_rho_rollout_members (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  review_sha256 text NOT NULL REFERENCES progressive_fast_rho_rollouts(review_sha256) ON DELETE CASCADE,
  position integer NOT NULL CHECK (position BETWEEN 0 AND 95),
  work_id uuid NOT NULL REFERENCES progressive_work(id) ON DELETE CASCADE,
  target_id text NOT NULL REFERENCES polar_analysis_targets(id),
  receipt jsonb NOT NULL,
  receipt_sha256 text NOT NULL CHECK (receipt_sha256 ~ '^[0-9a-f]{64}$'),
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token),
  claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (review_sha256,position),
  CHECK ((receipt->>'unitId'=unit_id::text AND receipt->>'workId'=work_id::text
    AND receipt->>'targetId'=target_id AND receipt->>'recipeId' ~ '^[0-9a-f]{64}$'
    AND receipt @> '{"remainingSeconds":900,"fastRhoTailVersion":2,"speedMps":90,"targetYPlus":40,
      "actualMesher":"blockmesh-cgrid-finite-compact-v1","meshCacheVersion":"finite-edge-compact-v1"}'::jsonb) IS TRUE)
);
CREATE TRIGGER progressive_fast_rho_rollouts_immutable BEFORE UPDATE ON progressive_fast_rho_rollouts
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_rho_rollout_members_immutable BEFORE UPDATE ON progressive_fast_rho_rollout_members
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_rho_rollout_disables_immutable BEFORE UPDATE ON progressive_fast_rho_rollout_disables
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
-- Do not let a direct deletion reopen the decision or erase a spend.
-- Preserve normal referential cleanup of a whole parent campaign.
CREATE TRIGGER progressive_fast_rho_rollouts_keep BEFORE DELETE ON progressive_fast_rho_rollouts
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_rho_rollout_members_keep BEFORE DELETE ON progressive_fast_rho_rollout_members
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_rho_rollout_disables_keep BEFORE DELETE ON progressive_fast_rho_rollout_disables
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION reject_progressive_artifact_update();
--> statement-breakpoint
-- The claim transaction already holds the campaign and policy. Recheck the
-- exact token, counter and withdrawal at the last possible write.
CREATE FUNCTION guard_fast_rho_rollout_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE policy progressive_fast_rho_rollouts%ROWTYPE;
BEGIN
  SELECT * INTO STRICT policy FROM progressive_fast_rho_rollouts
    WHERE review_sha256=NEW.review_sha256 FOR UPDATE;
  IF policy.expires_at<=clock_timestamp()
    OR EXISTS (SELECT FROM progressive_fast_rho_rollout_disables d WHERE d.review_sha256=NEW.review_sha256)
    OR EXISTS (SELECT FROM progressive_fast_rho_cohort_members c WHERE c.unit_id=NEW.unit_id)
    OR NEW.position>=least((policy.header->>'maxAttempts')::int,(policy.header->>'maxSuccesses')::int)
    OR NOT EXISTS (
      SELECT FROM progressive_fast_rho_rollout_members m JOIN progressive_cfd_attempts a ON a.token=m.attempt_token
      WHERE m.review_sha256=NEW.review_sha256
      HAVING count(*)=NEW.position AND count(*) FILTER (WHERE a.outcome='running')<(policy.header->>'maxInFlight')::int
        AND count(*) FILTER (WHERE a.outcome NOT IN ('running','complete'))=0
    ) OR NOT EXISTS (
      SELECT FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_work w ON w.id=u.work_id
      WHERE a.token=NEW.attempt_token AND a.unit_id=NEW.unit_id AND a.outcome='running'
        AND a.owner='remote-progressive-'||policy.solver_id::text AND a.owner=u.lease_owner
        AND a.sim_job_id IS NULL AND a.finished_at IS NULL AND a.active_seconds=0
        AND u.state='leased' AND u.lease_token=a.token AND u.lease_until>clock_timestamp()
        AND u.attempts=1 AND u.active_seconds=0 AND u.active_budget_seconds=900
        AND w.id=NEW.work_id AND w.target_id=NEW.target_id AND w.generation_id=policy.generation_id AND w.stage=2
    ) THEN RAISE EXCEPTION 'Compact rollout requires a fresh registered spend'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER progressive_fast_rho_rollout_guard BEFORE INSERT ON progressive_fast_rho_rollout_members
  FOR EACH ROW EXECUTE FUNCTION guard_fast_rho_rollout_member();
--> statement-breakpoint
-- Latch the first non-success even for a lost lease or a no-start. A later
-- reconciliation of the attempt cannot silently reopen the authorization.
CREATE FUNCTION stop_failed_fast_rho_rollout() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO progressive_fast_rho_rollout_disables(review_sha256,reason)
    SELECT r.review_sha256,NEW.outcome FROM progressive_fast_rho_rollout_members m
      JOIN progressive_fast_rho_rollouts r USING(review_sha256) WHERE m.attempt_token=NEW.token FOR UPDATE OF r
    ON CONFLICT DO NOTHING;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER progressive_fast_rho_rollout_failure AFTER UPDATE OF outcome ON progressive_cfd_attempts
  FOR EACH ROW WHEN (OLD.outcome IS DISTINCT FROM NEW.outcome AND NEW.outcome IN ('failed','expired','cancelled'))
  EXECUTE FUNCTION stop_failed_fast_rho_rollout();
