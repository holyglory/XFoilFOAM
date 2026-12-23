-- Independent, opt-in authority. Installs no nominations, grants or windows.
CREATE INDEX progressive_first_wake_work_target_idx ON progressive_work(target_id,id) WHERE stage IN (2,3);
CREATE INDEX progressive_first_wake_source_target_idx ON progressive_generation_targets(target_id,revision_id);
--> statement-breakpoint
CREATE TABLE progressive_first_wake_policies (
  review_sha256 text PRIMARY KEY CHECK (review_sha256 ~ '^[0-9a-f]{64}$'),
  generation_id uuid NOT NULL UNIQUE REFERENCES progressive_generations(id) ON DELETE CASCADE,
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id),
  review jsonb NOT NULL,
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (expires_at>activated_at AND expires_at<=activated_at+interval '24 hours'),
  CHECK ((review->>'version'='1' AND review->>'policy'='paused-first-attempt-wake-v1'
    AND review->>'mesher'='blockmesh-cgrid-fast-wake-v1'
    AND review#>>'{scope,generationId}'=generation_id::text
    AND review#>>'{scope,solverId}'=solver_id::text
    AND (review#>>'{scope,expiresAt}')::timestamptz=expires_at
    AND jsonb_array_length(review->'units') BETWEEN 1 AND 48
    AND jsonb_array_length(review#>'{scope,unitIds}')=jsonb_array_length(review->'units')
    AND (review#>>'{scope,capacity}')::int BETWEEN 1 AND jsonb_array_length(review->'units')
    AND (review#>>'{scope,capacity}')::int <= (review#>>'{worker,cpuCapacity}')::int
    AND (review#>>'{scope,capacity}')::int <= (review#>>'{worker,cpuBudget}')::int
    AND jsonb_typeof(review#>'{worker,workerBuild}')='string'
    AND review#>>'{worker,workerBuild}'<>'') IS TRUE)
);
CREATE TABLE progressive_first_wake_grants (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  target_id text NOT NULL UNIQUE REFERENCES polar_analysis_targets(id),
  work_id uuid NOT NULL REFERENCES progressive_work(id) ON DELETE CASCADE,
  review_sha256 text NOT NULL REFERENCES progressive_first_wake_policies(review_sha256) ON DELETE CASCADE,
  position integer NOT NULL CHECK (position BETWEEN 0 AND 47),
  recipe_id text NOT NULL CHECK (recipe_id ~ '^[0-9a-f]{64}$'),
  receipt jsonb NOT NULL,
  receipt_sha256 text NOT NULL CHECK (receipt_sha256 ~ '^[0-9a-f]{64}$'),
  UNIQUE(review_sha256,position)
);
CREATE TABLE progressive_first_wake_claims (
  unit_id uuid PRIMARY KEY REFERENCES progressive_first_wake_grants(unit_id) ON DELETE CASCADE,
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token),
  window_id uuid NOT NULL REFERENCES registered_short_work_only_windows(id),
  claimed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE progressive_first_wake_disables (
  review_sha256 text PRIMARY KEY REFERENCES progressive_first_wake_policies(review_sha256) ON DELETE CASCADE,
  disabled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER first_wake_policy_immutable BEFORE UPDATE ON progressive_first_wake_policies
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER first_wake_grant_immutable BEFORE UPDATE ON progressive_first_wake_grants
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER first_wake_claim_immutable BEFORE UPDATE ON progressive_first_wake_claims
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER first_wake_disable_immutable BEFORE UPDATE ON progressive_first_wake_disables
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
--> statement-breakpoint
CREATE FUNCTION keep_first_wake_authority() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'First-attempt wake authority is immutable'; END;
$$;
CREATE TRIGGER first_wake_policy_keep BEFORE DELETE ON progressive_first_wake_policies
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_first_wake_authority();
CREATE TRIGGER first_wake_grant_keep BEFORE DELETE ON progressive_first_wake_grants
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_first_wake_authority();
CREATE TRIGGER first_wake_claim_keep BEFORE DELETE ON progressive_first_wake_claims
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_first_wake_authority();
CREATE TRIGGER first_wake_disable_keep BEFORE DELETE ON progressive_first_wake_disables
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_first_wake_authority();
