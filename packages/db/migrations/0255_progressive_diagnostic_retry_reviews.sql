-- Ephemeral scheduling obligations for NEW requeues only. This migration does
-- not inspect/backfill the backlog and does not create solver work or evidence.
-- Only unit deletion cascades: losing a source/receipt must retain the claim
-- fence so the reviewer can explicitly refuse that exact lost identity.
CREATE TABLE progressive_diagnostic_retry_reviews (
  unit_id uuid PRIMARY KEY REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  review_id uuid NOT NULL DEFAULT gen_random_uuid(),
  parent_attempt_token uuid NOT NULL,
  parent_job_id uuid NOT NULL,
  last_attempt_token uuid NOT NULL,
  point_content_signature text NOT NULL,
  unit_version text NOT NULL,
  state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'refused')),
  next_review_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  review_attempts integer NOT NULL DEFAULT 0 CHECK (review_attempts >= 0),
  lease_token uuid,
  lease_until timestamptz,
  reason text,
  requeued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);
CREATE INDEX progressive_diagnostic_retry_reviews_due_idx
  ON progressive_diagnostic_retry_reviews(next_review_at, parent_job_id, unit_id) WHERE state = 'pending';
CREATE INDEX progressive_diagnostic_retry_reviews_parent_idx
  ON progressive_diagnostic_retry_reviews(parent_job_id, unit_id);
--> statement-breakpoint
CREATE FUNCTION record_progressive_diagnostic_retry_review() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- A fresh transition supersedes only this unit's old scheduling obligation.
  -- Refusals otherwise remain fenced until an explicit reviewed action or a
  -- genuine subsequent transition; a failed proof never permits a blind retry.
  DELETE FROM progressive_diagnostic_retry_reviews WHERE unit_id = NEW.id;
  IF NEW.state <> 'pending' OR NEW.purpose NOT IN ('initial','precise') OR NEW.attempts NOT BETWEEN 1 AND 3
    OR NEW.lease_token IS NOT NULL OR NEW.lease_owner IS NOT NULL OR NEW.lease_until IS NOT NULL
    OR NEW.active_seconds >= NEW.active_budget_seconds
    OR coalesce(NEW.recipe#>>'{selection,solver}','') NOT IN ('simpleFoam','rhoSimpleFoam') THEN
    RETURN NEW;
  END IF;

  -- Only four indexed history rows and receipt/source metadata are read here.
  -- Bodies, archives, authentication and recipe construction belong to the
  -- bounded unlocked reviewer. This is an opportunity, never authorization.
  -- Enroll deferred transitions now; time passing will not fire this trigger.
  -- The review must retain the unit's retry delay before selecting any plan.
  INSERT INTO progressive_diagnostic_retry_reviews
    (unit_id, parent_attempt_token, parent_job_id, last_attempt_token, point_content_signature, unit_version, next_review_at)
  WITH history AS MATERIALIZED (
    SELECT attempt.*, stopped.proof->>'ownership_basis' AS stop_basis
    FROM progressive_cfd_attempts attempt
    LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = attempt.sim_job_id
    WHERE attempt.unit_id = NEW.id ORDER BY attempt.started_at DESC, attempt.token DESC LIMIT 4
  ), parent AS MATERIALIZED (
    SELECT * FROM history WHERE outcome = 'failed' ORDER BY started_at DESC, token DESC LIMIT 1
  ), latest AS MATERIALIZED (
    SELECT * FROM history ORDER BY started_at DESC, token DESC LIMIT 1
  ), diagnosis AS MATERIALIZED (
    SELECT diagnostic.*, source.aoa_deg FROM parent
    JOIN progressive_remote_diagnostic_receipts diagnostic ON diagnostic.sim_job_id = parent.sim_job_id
    JOIN progressive_remote_report_sources source ON source.sim_job_id = diagnostic.sim_job_id
      AND source.sequence = diagnostic.sequence AND source.point_content_signature = diagnostic.point_content_signature
    WHERE source.aoa_deg = NEW.aoa_deg
  )
  SELECT NEW.id, parent.token, parent.sim_job_id, latest.token, diagnosis.point_content_signature,
    concat_ws(':', unit.tableoid, unit.xmin, unit.ctid), greatest(clock_timestamp(), NEW.retry_after)
  FROM parent CROSS JOIN latest CROSS JOIN diagnosis
  JOIN progressive_cfd_units unit ON unit.id = NEW.id
  JOIN progressive_work work ON work.id = unit.work_id
  JOIN progressive_generations generation ON generation.id = work.generation_id
  JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
  JOIN progressive_cfd_execution_recipes executed ON executed.id = parent.execution_recipe_id
  JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = parent.sim_job_id
  JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
  JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
  JOIN polar_analysis_targets target ON target.id = work.target_id
  JOIN sim_jobs job ON job.id = parent.sim_job_id AND job.campaign_id = campaign.id
  WHERE ((work.stage = 2 AND NEW.purpose = 'initial') OR (work.stage = 3 AND NEW.purpose = 'precise'))
    AND work.state IN ('pending','gap') AND generation.status = 'active'
    AND generation.plan_revision_id = campaign.current_plan_revision_id
    AND campaign.status IN ('active','attention','paused') AND target.mach >= 0 AND target.mach < 1
    AND (work.stage = 2 OR EXISTS (
      SELECT FROM progressive_work fast_work WHERE fast_work.generation_id = generation.id
        AND fast_work.target_id = work.target_id AND fast_work.stage = 2
        AND EXISTS (SELECT FROM progressive_cfd_units fast_unit WHERE fast_unit.work_id = fast_work.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_units fast_unit WHERE fast_unit.work_id = fast_work.id
          AND fast_unit.state NOT IN ('complete','gap'))
    ))
    -- Mirror current-stage selection, including the settled fast-target overlap
    -- for a precise target in a campaign whose cohort is still at stage two.
    AND CASE WHEN EXISTS (SELECT FROM campaign_progressive_execution_policies policy
      WHERE policy.campaign_id = campaign.id AND policy.policy = 'subsonic-through-precise-v1') THEN (
        SELECT CASE WHEN cursor.stage = 2 AND work.stage = 3 THEN 3 ELSE cursor.stage END
        FROM progressive_generation_cohorts cursor
        JOIN progressive_generation_cohort_targets member ON member.generation_id = cursor.generation_id AND member.cohort = cursor.cohort
        WHERE cursor.generation_id = generation.id AND member.target_id = work.target_id
      ) ELSE generation.stage END = work.stage
    AND NEW.aoa_deg = ANY(scope.angles)
    AND NEW.recipe - 'selection' - 'turbulentPrandtl' =
      (scope.recipes->(CASE WHEN work.stage = 2 THEN 'fast' ELSE 'precise' END)) - 'selection' - 'turbulentPrandtl'
    AND executed.recipe = NEW.recipe AND executed.source_revision_id = scope.revision_id
    AND dispatch.envelope#>>'{scope,stage}' = work.stage::text
    AND dispatch.envelope#>>'{scope,generationId}' = generation.id::text
    AND dispatch.envelope#>>'{scope,epochId}' = epoch.id::text
    AND dispatch.envelope#>>'{scope,targetId}' = work.target_id
    AND dispatch.envelope#>>'{scope,recipeId}' = parent.execution_recipe_id
    AND NULLIF(dispatch.envelope#>'{scope,continuation}','null'::jsonb) IS NULL
    AND jsonb_typeof(dispatch.envelope#>'{scope,units}') = 'array'
    -- A v1 material receipt is an opportunity to prove the complete original
    -- sweep outside locks, never proof that a promotion was absent. Hard-solver
    -- diagnoses retain the original-sweep exclusion in both stages.
    AND ((CASE WHEN jsonb_typeof(dispatch.envelope#>'{scope,units}') = 'array'
      THEN jsonb_array_length(dispatch.envelope#>'{scope,units}') ELSE 0 END > 1 AND NEW.aoa_deg BETWEEN 0 AND 5
      AND dispatch.envelope#>>'{request,solver,rans_failure_policy}' = 'abort_for_precalc') IS NOT TRUE
      OR (diagnosis.receipt->>'version' = '1' AND NEW.recipe#>>'{selection,solver}' = 'rhoSimpleFoam'
        AND (SELECT count(*) FROM history WHERE outcome = 'failed') = 1))
    AND job.engine_job_id = job.id::text AND job.status IN ('done','failed','cancelled')
    AND (SELECT count(*) FROM history) = NEW.attempts
    AND NOT EXISTS (SELECT FROM history WHERE finished_at IS NULL OR sim_job_id IS NULL OR execution_recipe_id IS NULL
      OR (outcome = 'failed' AND execution_recipe_id = parent.execution_recipe_id
        OR outcome = 'cancelled' AND active_seconds = 0 AND stop_basis = 'never_started_cancellation_fence'
          AND ((started_at,token) > (parent.started_at,parent.token) OR diagnosis.receipt->>'version' = '1')) IS NOT TRUE)
    AND (SELECT count(*) FROM history WHERE outcome = 'cancelled') <= 1
    AND (SELECT sum(active_seconds) FROM history) <= NEW.active_seconds
    AND (SELECT count(*) FROM diagnosis) = 1
    AND (work.stage = 2 AND diagnosis.receipt->>'version' = '2' AND diagnosis.receipt->>'failureKind' = 'hard_solver'
      OR diagnosis.receipt->>'version' = '1' AND NEW.recipe#>>'{selection,solver}' = 'rhoSimpleFoam'
        AND (SELECT count(*) FROM history WHERE outcome = 'failed') = 1)
    AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id = NEW.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id = NEW.id)
    AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id = NEW.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_evidence evidence JOIN history ON history.token = evidence.attempt_token)
    AND NOT EXISTS (SELECT FROM history JOIN result_attempts raw
      ON (raw.sim_job_id = history.sim_job_id OR raw.engine_job_id = history.sim_job_id::text) AND raw.aoa_deg = NEW.aoa_deg)
    AND NOT EXISTS (SELECT FROM history JOIN solver_evidence_artifacts artifact
      ON (artifact.sim_job_id = history.sim_job_id OR artifact.engine_job_id = history.sim_job_id::text) AND artifact.aoa_deg = NEW.aoa_deg);
  RETURN NEW;
END $$;
CREATE TRIGGER progressive_diagnostic_retry_review_requeue
  AFTER UPDATE OF state ON progressive_cfd_units
  FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state)
  EXECUTE FUNCTION record_progressive_diagnostic_retry_review();
CREATE TRIGGER progressive_diagnostic_retry_review_changed
  AFTER INSERT ON progressive_diagnostic_retry_reviews
  FOR EACH STATEMENT EXECUTE FUNCTION notify_progressive_work_changed();
