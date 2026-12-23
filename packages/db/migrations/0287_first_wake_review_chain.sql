-- Explicit, disjoint reviewed successors only. Never rewrite historical
-- roots, review JSON, grants, claims, disables, or their content digests.
ALTER TABLE progressive_first_wake_policies ADD COLUMN predecessor_review_sha256 text;
ALTER TABLE progressive_first_wake_policies ADD CONSTRAINT first_wake_chain_parent_identity_uq
  UNIQUE(review_sha256,generation_id,solver_id);
ALTER TABLE progressive_first_wake_policies ADD CONSTRAINT first_wake_chain_parent_fk
  FOREIGN KEY(predecessor_review_sha256,generation_id,solver_id)
  REFERENCES progressive_first_wake_policies(review_sha256,generation_id,solver_id);
ALTER TABLE progressive_first_wake_policies ADD CONSTRAINT first_wake_chain_review_check CHECK ((
  (predecessor_review_sha256 IS NULL AND NOT (review ? 'predecessor')) OR
  (predecessor_review_sha256 ~ '^[0-9a-f]{64}$' AND predecessor_review_sha256<>review_sha256
    AND review#>>'{predecessor,reviewSha256}'=predecessor_review_sha256
    AND review#>>'{predecessor,proofSha256}' ~ '^[0-9a-f]{64}$'
    AND review#>>'{predecessor,windowPlanSha256}' ~ '^[0-9a-f]{64}$'
    AND (review#>>'{predecessor,windowId}')::uuid IS NOT NULL
    AND review#>'{predecessor,claimed}'=to_jsonb((review#>>'{predecessor,claimed}')::integer)
    AND (review#>>'{predecessor,claimed}')::integer BETWEEN 0 AND 48)
) IS TRUE);
CREATE UNIQUE INDEX first_wake_chain_one_root_uq ON progressive_first_wake_policies(generation_id)
  WHERE predecessor_review_sha256 IS NULL;
CREATE UNIQUE INDEX first_wake_chain_one_successor_uq ON progressive_first_wake_policies(predecessor_review_sha256)
  WHERE predecessor_review_sha256 IS NOT NULL;
CREATE UNIQUE INDEX first_wake_chain_disjoint_work_uq ON progressive_first_wake_grants(work_id);
--> statement-breakpoint
-- Require an already existing closed parent, even for direct multi-row
-- inserts. A self-referencing foreign key alone would admit a cycle.
CREATE FUNCTION check_first_wake_parent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE link jsonb := NEW.review->'predecessor';
BEGIN
  PERFORM 1 FROM progressive_first_wake_policies p
    JOIN progressive_first_wake_disables d USING (review_sha256)
    JOIN registered_short_work_only_windows w ON w.id=(link->>'windowId')::uuid
      AND w.solver_id=p.solver_id AND w.plan->>'firstWakeReviewSha256'=p.review_sha256
    WHERE p.review_sha256=NEW.predecessor_review_sha256 AND p.generation_id=NEW.generation_id
      AND p.solver_id=NEW.solver_id AND p.review->'worker'=NEW.review->'worker'
      AND ((p.review->'scope') - ARRAY['unitIds','capacity','expiresAt'])
         =((NEW.review->'scope') - ARRAY['unitIds','capacity','expiresAt'])
      AND w.plan->'version'='7'::jsonb AND w.plan->>'policy'=p.review->>'policy'
      AND w.plan_sha256=link->>'windowPlanSha256' AND w.opened_at>=p.activated_at AND w.expires_at<=p.expires_at
      AND w.opened_at<=d.disabled_at AND d.disabled_at<=w.ended_at AND w.ended_at<=NEW.activated_at
      AND extract(epoch FROM d.disabled_at)::text=link->>'disabledAt'
      AND extract(epoch FROM w.ended_at)::text=link->>'closedAt'
      AND (SELECT count(*)=(link->>'claimed')::integer AND coalesce(bool_and(
        c.window_id=w.id AND a.unit_id=g.unit_id AND a.outcome<>'running' AND a.finished_at IS NOT NULL),true)
        FROM progressive_first_wake_grants g JOIN progressive_first_wake_claims c USING (unit_id)
        JOIN progressive_cfd_attempts a ON a.token=c.attempt_token WHERE g.review_sha256=p.review_sha256)
    FOR SHARE OF w;
  IF NOT FOUND THEN RAISE EXCEPTION 'A prior closed first-wake review on the same worker and scope is required'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER first_wake_chain_parent BEFORE INSERT ON progressive_first_wake_policies
  FOR EACH ROW WHEN (NEW.predecessor_review_sha256 IS NOT NULL) EXECUTE FUNCTION check_first_wake_parent();
--> statement-breakpoint
-- Install the stronger root/successor fences before replacing the old
-- one-policy cardinality rule. All immutable history stays in place.
ALTER TABLE progressive_first_wake_policies DROP CONSTRAINT progressive_first_wake_policies_generation_id_key;
