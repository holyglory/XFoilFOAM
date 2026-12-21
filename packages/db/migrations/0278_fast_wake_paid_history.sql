-- One bounded experiment across the entire installation. Closing, expiring
-- or changing solver/generation does not rearm the paid-history list.
CREATE UNIQUE INDEX progressive_fast_wake_paid_history_once
  ON progressive_fast_wake_policies ((true))
  WHERE review#>>'{scope,history}' = 'two-paid-hard-v1';
--> statement-breakpoint
-- The normal claim path already locks the unit. Also serialize competing
-- inserts against the same immutable plan, including a different claim token.
CREATE FUNCTION fence_fast_wake_paid_history() RETURNS trigger LANGUAGE plpgsql AS $$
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
    WHERE g.unit_id=owner_id AND w.review#>>'{scope,history}'='two-paid-hard-v1'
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
CREATE TRIGGER fast_wake_paid_history_exclusive BEFORE INSERT ON progressive_fast_wake_claims
  FOR EACH ROW EXECUTE FUNCTION fence_fast_wake_paid_history();
CREATE TRIGGER recovery_paid_history_exclusive BEFORE INSERT ON progressive_cfd_recovery_claims
  FOR EACH ROW EXECUTE FUNCTION fence_fast_wake_paid_history();
