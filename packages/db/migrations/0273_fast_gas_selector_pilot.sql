-- Paused, dedicated, exact closed-endpoint pilot only. One immutable review per campaign plan, at most eight
-- new stage-two units. No automatic enrollment and no retry authority.
CREATE TABLE progressive_fast_gas_selector_policies (
  review_sha256 text PRIMARY KEY CHECK (review_sha256 ~ '^[0-9a-f]{64}$'),
  generation_id uuid NOT NULL REFERENCES progressive_generations(id) ON DELETE CASCADE,
  plan_revision_id uuid NOT NULL UNIQUE REFERENCES sim_campaign_plan_revisions(id) ON DELETE CASCADE,
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id),
  review jsonb NOT NULL,
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (expires_at > activated_at AND expires_at <= activated_at + interval '24 hours'),
  CHECK ((review->>'recipe' = 'openfoam-fast-gas-selector-v1'
    AND review#>>'{scope,planRevisionId}' = plan_revision_id::text
    AND (review#>>'{scope,expiresAt}')::timestamptz = expires_at
    AND review#>>'{scope,generationId}' = generation_id::text
    AND review#>>'{scope,solverId}' = solver_id::text
    AND jsonb_array_length(review->'units') BETWEEN 1 AND 8
    AND jsonb_array_length(review#>'{scope,unitIds}') = jsonb_array_length(review->'units')) IS TRUE)
);
CREATE INDEX progressive_fast_gas_selector_generation_idx ON progressive_fast_gas_selector_policies(generation_id);
CREATE TABLE progressive_fast_gas_selector_disables (
  review_sha256 text PRIMARY KEY REFERENCES progressive_fast_gas_selector_policies(review_sha256) ON DELETE CASCADE,
  disabled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
--> statement-breakpoint
-- A unit cannot be authorized by a second list, even after expiry or disable.
CREATE TABLE progressive_fast_gas_selector_grants (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  review_sha256 text NOT NULL REFERENCES progressive_fast_gas_selector_policies(review_sha256) ON DELETE CASCADE,
  position integer NOT NULL CHECK (position BETWEEN 0 AND 7),
  UNIQUE(review_sha256,position),
  recipe_id text NOT NULL CHECK (recipe_id ~ '^[0-9a-f]{64}$')
);
CREATE INDEX progressive_fast_gas_selector_review_idx ON progressive_fast_gas_selector_grants(review_sha256);
CREATE TABLE progressive_fast_gas_selector_claims (
  unit_id uuid PRIMARY KEY REFERENCES progressive_fast_gas_selector_grants(unit_id) ON DELETE CASCADE,
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token)
);
CREATE TRIGGER progressive_fast_gas_selector_policies_immutable BEFORE UPDATE ON progressive_fast_gas_selector_policies
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_gas_selector_disables_immutable BEFORE UPDATE ON progressive_fast_gas_selector_disables
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_gas_selector_grants_immutable BEFORE UPDATE ON progressive_fast_gas_selector_grants
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
CREATE TRIGGER progressive_fast_gas_selector_claims_immutable BEFORE UPDATE ON progressive_fast_gas_selector_claims
  FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
