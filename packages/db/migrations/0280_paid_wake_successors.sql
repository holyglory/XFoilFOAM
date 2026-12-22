-- Scheduling authority only. Neither migration nor a completed trial issues a
-- new grant. Preserve 0278's installation-wide singleton and per-unit spends.
-- Replace the unnamed size check from 0271 atomically, retaining both identity
-- constraints and the original eight-member ceiling for every other review.
DO $$
DECLARE old_check name;
BEGIN
  SELECT conname INTO STRICT old_check FROM pg_constraint
    WHERE conrelid='progressive_fast_wake_policies'::regclass AND contype='c'
      AND pg_get_constraintdef(oid) LIKE '%jsonb_array_length%';
  ALTER TABLE progressive_fast_wake_policies ADD CONSTRAINT fast_wake_review_members CHECK ((
    review->>'mesher'='blockmesh-cgrid-fast-wake-v1'
    AND review#>>'{scope,generationId}'=generation_id::text
    AND review#>>'{scope,solverId}'=solver_id::text
    AND jsonb_array_length(review#>'{scope,unitIds}')=jsonb_array_length(review->'units')
    AND CASE WHEN review#>>'{scope,history}'='two-paid-hard-v2' THEN
      jsonb_array_length(review->'units') BETWEEN 1 AND 16
      AND review#>>'{scope,scopeSignature}' ~ '^[0-9a-f]{64}$'
      AND (review#>>'{scope,predecessorWindowId}')::uuid IS NOT NULL
      AND review#>>'{predecessor,reviewSha256}' ~ '^[0-9a-f]{64}$'
      AND review#>>'{predecessor,proofSha256}' ~ '^[0-9a-f]{64}$'
      AND review#>>'{predecessor,workerSha256}' ~ '^[0-9a-f]{64}$'
      AND review#>'{predecessor,maxInFlight}'='4'::jsonb
      AND review#>'{predecessor,verifiedMembers}'=to_jsonb((review#>>'{predecessor,verifiedMembers}')::int)
      AND (review#>>'{predecessor,verifiedMembers}')::int BETWEEN 1 AND 16
      AND jsonb_array_length(review->'units')<=2*(review#>>'{predecessor,verifiedMembers}')::int
    ELSE jsonb_array_length(review->'units') BETWEEN 1 AND 8 END
  ) IS TRUE);
  EXECUTE format('ALTER TABLE progressive_fast_wake_policies DROP CONSTRAINT %I',old_check);
END;
$$;
--> statement-breakpoint
-- No fork or re-arm, including a changed expiry, disable, or a new window.
CREATE UNIQUE INDEX fast_wake_one_successor ON progressive_fast_wake_policies
  ((review#>>'{predecessor,reviewSha256}')) WHERE review#>>'{scope,history}'='two-paid-hard-v2';
--> statement-breakpoint
-- As for ordinary compact grants, preserve parent cascades but forbid a
-- direct delete from erasing a successor approval, withdrawal or spend.
CREATE FUNCTION keep_paid_wake_successor() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE digest text;
BEGIN
  IF TG_TABLE_NAME='progressive_fast_wake_claims' THEN
    SELECT review_sha256 INTO STRICT digest FROM progressive_fast_wake_grants WHERE unit_id=OLD.unit_id;
  ELSE
    digest := OLD.review_sha256;
  END IF;
  IF EXISTS (SELECT FROM progressive_fast_wake_policies p WHERE p.review_sha256=digest
    AND p.review#>>'{scope,history}'='two-paid-hard-v2') THEN
    RAISE EXCEPTION 'Paid wake successor authority is immutable';
  END IF;
  RETURN OLD;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER fast_wake_policy_keep BEFORE DELETE ON progressive_fast_wake_policies
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_paid_wake_successor();
CREATE TRIGGER fast_wake_disable_keep BEFORE DELETE ON progressive_fast_wake_disables
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_paid_wake_successor();
CREATE TRIGGER fast_wake_grant_keep BEFORE DELETE ON progressive_fast_wake_grants
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_paid_wake_successor();
CREATE TRIGGER fast_wake_claim_keep BEFORE DELETE ON progressive_fast_wake_claims
  FOR EACH ROW WHEN (pg_trigger_depth()=0) EXECUTE FUNCTION keep_paid_wake_successor();
--> statement-breakpoint
CREATE OR REPLACE FUNCTION fence_fast_wake_paid_history() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  owner_id uuid;
  held_id uuid;
BEGIN
  IF TG_TABLE_NAME = 'progressive_cfd_recovery_claims' THEN
    SELECT unit_id INTO owner_id FROM progressive_cfd_recovery_plans WHERE id=NEW.recovery_plan_id;
  ELSE
    owner_id := NEW.unit_id;
  END IF;
  SELECT p.id INTO held_id FROM progressive_fast_wake_grants g
    JOIN progressive_fast_wake_policies w USING(review_sha256)
    JOIN progressive_cfd_recovery_plans p ON p.unit_id=g.unit_id AND p.ordinal=1
      AND p.parent_attempt_token=g.parent_token
    WHERE g.unit_id=owner_id AND w.review#>>'{scope,history}' IN ('two-paid-hard-v1','two-paid-hard-v2')
    FOR UPDATE OF p;
  IF held_id IS NOT NULL THEN
    IF TG_TABLE_NAME = 'progressive_cfd_recovery_claims' THEN
      IF EXISTS (SELECT FROM progressive_fast_wake_claims WHERE unit_id=owner_id) THEN
        RAISE EXCEPTION 'Paid-history FAST opportunity already consumed';
      END IF;
    ELSIF EXISTS (SELECT FROM progressive_cfd_recovery_claims c
      JOIN progressive_cfd_recovery_plans p ON p.id=c.recovery_plan_id WHERE p.unit_id=owner_id) THEN
      RAISE EXCEPTION 'Recovery already claimed for paid-history FAST unit';
    END IF;
  END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
-- Claim and first adverse settlement serialize on the same small policy row.
-- The four-slot cap includes reservations still waiting for a native start.
CREATE FUNCTION guard_paid_wake_successor_claim() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE policy progressive_fast_wake_policies%ROWTYPE;
BEGIN
  SELECT p.* INTO policy FROM progressive_fast_wake_grants g
    JOIN progressive_fast_wake_policies p USING(review_sha256)
    WHERE g.unit_id=NEW.unit_id AND p.review#>>'{scope,history}'='two-paid-hard-v2' FOR UPDATE OF p;
  IF NOT FOUND THEN RETURN NEW; END IF;
  IF policy.expires_at<=clock_timestamp()
    OR EXISTS (SELECT FROM progressive_fast_wake_disables d WHERE d.review_sha256=policy.review_sha256)
    OR NOT EXISTS (
      SELECT FROM progressive_fast_wake_grants g JOIN progressive_fast_wake_claims c USING(unit_id)
      JOIN progressive_cfd_attempts a ON a.token=c.attempt_token AND a.unit_id=c.unit_id
      WHERE g.review_sha256=policy.review_sha256
      HAVING count(*) FILTER (WHERE a.outcome='running')<4
        AND count(*) FILTER (WHERE a.outcome NOT IN ('running','complete'))=0
    ) OR NOT EXISTS (
      SELECT FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_work w ON w.id=u.work_id
      JOIN registered_short_work_only_windows win ON win.solver_id=policy.solver_id
        AND win.ended_at IS NULL AND win.expires_at>clock_timestamp() AND win.expires_at<=policy.expires_at
        AND win.plan->>'wakeReviewSha256'=policy.review_sha256 AND win.plan->>'policy'='paused-fast-pilot-only-v3'
        AND win.plan->'version'='3'::jsonb AND win.plan->'wakeUnitIds'=policy.review#>'{scope,unitIds}'
      WHERE a.token=NEW.attempt_token AND a.unit_id=NEW.unit_id AND a.outcome='running'
        AND a.owner='remote-progressive-'||policy.solver_id::text AND a.owner=u.lease_owner
        AND a.sim_job_id IS NULL AND a.finished_at IS NULL AND a.active_seconds=0
        AND u.state='leased' AND u.lease_token=a.token AND u.lease_until>clock_timestamp()
        AND u.attempts=3 AND u.active_seconds>0 AND u.active_seconds<900 AND u.active_budget_seconds=900
        AND w.generation_id=policy.generation_id AND w.stage=2
    ) THEN RAISE EXCEPTION 'Paid wake successor needs an open, healthy, bounded pilot'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER fast_wake_successor_claim_guard BEFORE INSERT ON progressive_fast_wake_claims
  FOR EACH ROW EXECUTE FUNCTION guard_paid_wake_successor_claim();
--> statement-breakpoint
-- A late reconciliation cannot reopen a disabled cohort. Old claims retain
-- their independent authority to deliver, stop and settle.
CREATE FUNCTION stop_failed_paid_wake_successor() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO progressive_fast_wake_disables(review_sha256)
    SELECT p.review_sha256 FROM progressive_fast_wake_claims c
      JOIN progressive_fast_wake_grants g USING(unit_id)
      JOIN progressive_fast_wake_policies p USING(review_sha256)
    WHERE c.attempt_token=NEW.token AND p.review#>>'{scope,history}'='two-paid-hard-v2' FOR UPDATE OF p
    ON CONFLICT DO NOTHING;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER fast_wake_successor_failure AFTER UPDATE OF outcome ON progressive_cfd_attempts
  FOR EACH ROW WHEN (OLD.outcome IS DISTINCT FROM NEW.outcome AND NEW.outcome IN ('failed','expired','cancelled'))
  EXECUTE FUNCTION stop_failed_paid_wake_successor();
