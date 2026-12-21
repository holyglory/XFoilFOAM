-- Keep one immutable list per plan and the same per-unit and per-attempt
-- uniqueness across versions. Replace only the recipe check, including all
-- existing scope checks. PostgreSQL generated the original constraint name.
DO $$
DECLARE old_check name;
BEGIN
  SELECT conname INTO STRICT old_check FROM pg_constraint
    WHERE conrelid='progressive_fast_gas_selector_policies'::regclass
      AND contype='c' AND strpos(pg_get_constraintdef(oid),'openfoam-fast-gas-selector-v1')>0;
  EXECUTE format('ALTER TABLE progressive_fast_gas_selector_policies DROP CONSTRAINT %I',old_check);
  ALTER TABLE progressive_fast_gas_selector_policies
    ADD CONSTRAINT progressive_fast_gas_selector_review_check
    CHECK ((review->>'recipe' IN ('openfoam-fast-gas-selector-v1','openfoam-fast-gas-selector-v2')
    AND review#>>'{scope,planRevisionId}' = plan_revision_id::text
    AND (review#>>'{scope,expiresAt}')::timestamptz = expires_at
    AND review#>>'{scope,generationId}' = generation_id::text
    AND review#>>'{scope,solverId}' = solver_id::text
    AND jsonb_array_length(review->'units') BETWEEN 1 AND 8
    AND jsonb_array_length(review#>'{scope,unitIds}') = jsonb_array_length(review->'units')) IS TRUE);
END $$;
