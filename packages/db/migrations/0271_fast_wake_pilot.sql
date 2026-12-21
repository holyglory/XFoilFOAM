-- No enrollment or scheduling on migration. An operator must review the exact
-- source proofs first. Closing a policy never rewrites an issued attempt.
CREATE TABLE progressive_fast_wake_policies (
  review_sha256 text PRIMARY KEY CHECK (review_sha256 ~ '^[0-9a-f]{64}$'),
  generation_id uuid NOT NULL REFERENCES progressive_generations(id) ON DELETE CASCADE,
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id),
  review jsonb NOT NULL,
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (expires_at > activated_at AND expires_at <= activated_at + interval '24 hours'),
  CHECK ((review->>'mesher' = 'blockmesh-cgrid-fast-wake-v1'
    AND review#>>'{scope,generationId}' = generation_id::text
    AND review#>>'{scope,solverId}' = solver_id::text
    AND jsonb_array_length(review->'units') BETWEEN 1 AND 8
    AND jsonb_array_length(review#>'{scope,unitIds}') = jsonb_array_length(review->'units')) IS TRUE)
);
CREATE INDEX progressive_fast_wake_generation_idx ON progressive_fast_wake_policies(generation_id);
CREATE TABLE progressive_fast_wake_disables (
  review_sha256 text PRIMARY KEY REFERENCES progressive_fast_wake_policies(review_sha256) ON DELETE CASCADE,
  disabled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
--> statement-breakpoint
-- A unit cannot be authorized by a second list, even after expiry or disable.
CREATE TABLE progressive_fast_wake_grants (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  review_sha256 text NOT NULL REFERENCES progressive_fast_wake_policies(review_sha256) ON DELETE CASCADE,
  parent_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token),
  recipe_id text NOT NULL CHECK (recipe_id ~ '^[0-9a-f]{64}$')
);
CREATE INDEX progressive_fast_wake_review_idx ON progressive_fast_wake_grants(review_sha256);
CREATE TABLE progressive_fast_wake_claims (
  unit_id uuid PRIMARY KEY REFERENCES progressive_fast_wake_grants(unit_id) ON DELETE CASCADE,
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token)
);
CREATE TRIGGER progressive_fast_wake_policies_immutable BEFORE UPDATE ON progressive_fast_wake_policies
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_wake_disables_immutable BEFORE UPDATE ON progressive_fast_wake_disables
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_wake_grants_immutable BEFORE UPDATE ON progressive_fast_wake_grants
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_wake_claims_immutable BEFORE UPDATE ON progressive_fast_wake_claims
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
