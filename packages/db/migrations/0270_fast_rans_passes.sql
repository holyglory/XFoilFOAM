-- Scheduling projection only. Activation and evidence verification belong to
-- the application. In particular no existing campaign opts in on migration.
CREATE TABLE public.campaign_fast_pass_policies (
  campaign_id uuid PRIMARY KEY REFERENCES public.sim_campaigns(id) ON DELETE CASCADE,
  policy text NOT NULL DEFAULT 'steady-fast-passes-v1',
  activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT campaign_fast_pass_policy_check CHECK (policy = 'steady-fast-passes-v1')
);
--> statement-breakpoint
CREATE TABLE public.progressive_fast_pass_targets (
  work_id uuid PRIMARY KEY REFERENCES public.progressive_work(id) ON DELETE CASCADE,
  campaign_id uuid NOT NULL,
  generation_id uuid NOT NULL,
  target_id text NOT NULL,
  high boolean NOT NULL,
  required integer NOT NULL,
  credited integer NOT NULL DEFAULT 0,
  ready_ids uuid[] NOT NULL DEFAULT '{}',
  dirty boolean NOT NULL DEFAULT true,
  checked_at timestamptz,
  CONSTRAINT progressive_fast_pass_counts_check CHECK (required > 0
    AND credited BETWEEN 0 AND required AND cardinality(ready_ids) <= required - credited),
  CONSTRAINT progressive_fast_pass_ready_check CHECK (coalesce(array_ndims(ready_ids),1) = 1
    AND array_position(ready_ids,NULL) IS NULL
    AND CASE WHEN dirty THEN cardinality(ready_ids) = 0 ELSE checked_at IS NOT NULL END)
);
--> statement-breakpoint
CREATE UNIQUE INDEX progressive_fast_pass_targets_scope_idx
  ON public.progressive_fast_pass_targets(generation_id,target_id);
--> statement-breakpoint
CREATE INDEX progressive_fast_pass_targets_dirty_idx
  ON public.progressive_fast_pass_targets(campaign_id,high,generation_id,work_id) WHERE dirty;
--> statement-breakpoint
-- Finish the low-speed cohort first. Within a cohort incomplete single-angle
-- targets share the first pass with two-angle targets.
CREATE INDEX progressive_fast_pass_targets_next_idx ON public.progressive_fast_pass_targets
  (campaign_id,high,(greatest(2,credited+1)),generation_id,work_id)
  WHERE NOT dirty AND credited < required;
--> statement-breakpoint
CREATE FUNCTION public.check_fast_pass_target_scope() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  IF NOT EXISTS (
    SELECT FROM public.progressive_work w
    JOIN public.progressive_generations g ON g.id=w.generation_id
    JOIN public.progressive_generation_targets scope
      ON scope.generation_id=w.generation_id AND scope.target_id=w.target_id
    JOIN public.polar_analysis_targets t ON t.id=w.target_id
    WHERE w.id=NEW.work_id AND w.stage=2 AND NOT g.benchmark_only
      AND g.campaign_id=NEW.campaign_id AND w.generation_id=NEW.generation_id
      AND w.target_id=NEW.target_id AND NEW.high=(t.mach >= 1)
      AND NEW.required=cardinality(scope.angles)
  ) THEN RAISE EXCEPTION 'FAST pass target differs from its stage 2 campaign scope'; END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER fast_pass_target_scope
  BEFORE INSERT OR UPDATE OF work_id,campaign_id,generation_id,target_id,high,required
  ON public.progressive_fast_pass_targets FOR EACH ROW EXECUTE FUNCTION public.check_fast_pass_target_scope();
--> statement-breakpoint
-- Only follow indexed ownership edges. No report, request, evidence payload or
-- archive body is read. In particular a cancelled source can still supply an
-- accepted point to a different generation through an explicit reuse link.
CREATE FUNCTION public.invalidate_fast_pass_targets() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
  work_ids uuid[];
  unit_ids uuid[];
  tokens uuid[];
  jobs uuid[];
  raw_ids uuid[];
  result_ids uuid[];
  target record;
BEGIN
  -- Cheap empty path on workers and installations without adopted campaigns.
  IF NOT EXISTS (SELECT FROM public.campaign_fast_pass_policies) THEN RETURN NULL; END IF;
  CASE TG_TABLE_NAME
    WHEN 'progressive_work' THEN work_ids := ARRAY[OLD.id,NEW.id];
    WHEN 'progressive_cfd_units' THEN
      work_ids := ARRAY[OLD.work_id,NEW.work_id];
      IF TG_OP='UPDATE' THEN
        tokens := ARRAY(SELECT a.token FROM public.progressive_cfd_attempts a WHERE a.unit_id=NEW.id);
      END IF;
    WHEN 'progressive_cfd_attempts' THEN
      unit_ids := ARRAY[OLD.unit_id,NEW.unit_id];
      tokens := ARRAY[OLD.token,NEW.token];
      -- Any running sibling prevents verified reuse of that execution.
      jobs := ARRAY[OLD.sim_job_id,NEW.sim_job_id];
    WHEN 'progressive_cfd_evidence', 'progressive_cfd_recovery_claims', 'progressive_cfd_local_step_claims' THEN
      tokens := ARRAY[OLD.attempt_token,NEW.attempt_token];
    WHEN 'progressive_cfd_evidence_reuses' THEN
      unit_ids := ARRAY[OLD.successor_unit_id,NEW.successor_unit_id];
    WHEN 'progressive_cfd_recovery_plans', 'progressive_cfd_budget_extensions',
         'progressive_publication_recoveries', 'progressive_publication_recovery_claims',
         'progressive_ambiguous_rans_retry_authorizations', 'progressive_ingestion_ownership_recoveries' THEN
      unit_ids := ARRAY[OLD.unit_id,NEW.unit_id];
      tokens := ARRAY(SELECT a.token FROM public.progressive_cfd_attempts a WHERE a.unit_id=ANY(unit_ids));
    WHEN 'progressive_diagnostic_retry_reviews' THEN
      unit_ids := ARRAY[OLD.unit_id,NEW.unit_id];
      jobs := ARRAY[OLD.parent_job_id,NEW.parent_job_id];
    WHEN 'sim_jobs' THEN jobs := ARRAY[OLD.id,NEW.id];
    WHEN 'progressive_cfd_execution_stops', 'progressive_remote_dispatches' THEN
      jobs := ARRAY[OLD.sim_job_id,NEW.sim_job_id];
    WHEN 'sync_sweep_promises' THEN
      jobs := ARRAY(SELECT d.sim_job_id FROM public.progressive_remote_dispatches d WHERE d.promise_id=NEW.id);
    WHEN 'results' THEN result_ids := ARRAY[OLD.id,NEW.id];
    WHEN 'result_review_verdicts' THEN result_ids := ARRAY[OLD.result_id,NEW.result_id];
    WHEN 'result_attempts' THEN raw_ids := ARRAY[OLD.id,NEW.id];
    WHEN 'result_classifications' THEN
      raw_ids := ARRAY[OLD.result_attempt_id,NEW.result_attempt_id];
      result_ids := ARRAY[CASE WHEN OLD.result_attempt_id IS NULL THEN OLD.result_id END,
                          CASE WHEN NEW.result_attempt_id IS NULL THEN NEW.result_id END];
    WHEN 'solver_evidence_archives', 'progressive_remote_evidence_receipts',
         'attempt_evidence_storage_events', 'attempt_evidence_history_projections' THEN
      raw_ids := ARRAY[OLD.result_attempt_id,NEW.result_attempt_id];
    ELSE RAISE EXCEPTION 'Unknown FAST pass dependency';
  END CASE;
  IF cardinality(array_remove(jobs,NULL))>0 THEN
    tokens := tokens || ARRAY(SELECT a.token FROM public.progressive_cfd_attempts a
      WHERE a.sim_job_id IS NOT NULL AND a.sim_job_id=ANY(jobs));
  END IF;
  IF cardinality(array_remove(result_ids,NULL))>0 THEN
    raw_ids := raw_ids || ARRAY(SELECT a.id FROM public.result_attempts a WHERE a.result_id=ANY(result_ids));
  END IF;
  IF cardinality(array_remove(raw_ids,NULL))>0 THEN
    tokens := tokens || ARRAY(SELECT e.attempt_token FROM public.progressive_cfd_evidence e
      WHERE e.result_attempt_id=ANY(raw_ids));
    unit_ids := unit_ids || ARRAY(SELECT r.successor_unit_id FROM public.progressive_cfd_evidence_reuses r
      WHERE r.source_result_attempt_id=ANY(raw_ids));
  END IF;
  IF cardinality(tokens)>0 THEN
    unit_ids := unit_ids || ARRAY(SELECT a.unit_id FROM public.progressive_cfd_attempts a WHERE a.token=ANY(tokens))
      || ARRAY(SELECT r.successor_unit_id FROM public.progressive_cfd_evidence_reuses r
        WHERE r.source_attempt_token=ANY(tokens));
  END IF;
  IF cardinality(unit_ids)>0 THEN
    work_ids := work_ids || ARRAY(SELECT u.work_id FROM public.progressive_cfd_units u WHERE u.id=ANY(unit_ids));
  END IF;
  IF cardinality(work_ids)>0 THEN
    -- Lock even already-dirty rows. A concurrent refresher may be about to
    -- publish a clean snapshot. It locks first, then reads sources in a new
    -- READ COMMITTED statement. Never skip a lock or filter dirty before it.
    FOR target IN
      SELECT t.work_id,t.dirty FROM public.progressive_fast_pass_targets t
      JOIN public.campaign_fast_pass_policies p ON p.campaign_id=t.campaign_id
      WHERE t.work_id=ANY(work_ids) ORDER BY t.work_id FOR NO KEY UPDATE OF t
    LOOP
      IF NOT target.dirty THEN
        UPDATE public.progressive_fast_pass_targets SET dirty=true,ready_ids='{}',credited=0
          WHERE work_id=target.work_id;
      END IF;
    END LOOP;
  END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
-- Scope and recipes are immutable. Omit heartbeat-only lease renewals and
-- elapsed time while running. Neither makes a leased angle eligible.
CREATE TRIGGER fast_pass_work AFTER UPDATE OF state,stage,generation_id,target_id ON public.progressive_work
  FOR EACH ROW WHEN ((OLD.stage=2 OR NEW.stage=2) AND
    (OLD.state,OLD.stage,OLD.generation_id,OLD.target_id) IS DISTINCT FROM
    (NEW.state,NEW.stage,NEW.generation_id,NEW.target_id))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_units AFTER INSERT OR DELETE ON public.progressive_cfd_units
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_unit_change AFTER UPDATE ON public.progressive_cfd_units
  FOR EACH ROW WHEN (
    (OLD.state,OLD.lease_token,OLD.lease_owner,OLD.retry_after,OLD.attempts,OLD.error) IS DISTINCT FROM
    (NEW.state,NEW.lease_token,NEW.lease_owner,NEW.retry_after,NEW.attempts,NEW.error)
    OR (NEW.state<>'leased' AND (OLD.lease_until,OLD.active_seconds)
      IS DISTINCT FROM (NEW.lease_until,NEW.active_seconds)))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_attempts AFTER INSERT OR DELETE ON public.progressive_cfd_attempts
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_attempt_change AFTER UPDATE ON public.progressive_cfd_attempts
  FOR EACH ROW WHEN (
    (OLD.token,OLD.unit_id,OLD.owner,OLD.sim_job_id,OLD.execution_recipe_id,OLD.outcome,OLD.started_at,OLD.finished_at)
      IS DISTINCT FROM
    (NEW.token,NEW.unit_id,NEW.owner,NEW.sim_job_id,NEW.execution_recipe_id,NEW.outcome,NEW.started_at,NEW.finished_at)
    OR (NEW.outcome<>'running' AND (OLD.active_seconds,OLD.error) IS DISTINCT FROM (NEW.active_seconds,NEW.error)))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
-- Stopped execution identity and ownership. Never inspect a job's JSON to
-- detect an edit: UPDATE OF covers replacement of the actual request.
CREATE TRIGGER fast_pass_job AFTER UPDATE ON public.sim_jobs
  FOR EACH ROW WHEN ((OLD.status IN ('done','cancelled','failed') OR NEW.status IN ('done','cancelled','failed')) AND
    (OLD.status,OLD.engine_state,OLD.engine_job_id,OLD."ingestedAt",OLD.ingest_lease_token,
      coalesce(OLD.ingest_lease_expires_at>statement_timestamp(),false),
      OLD.campaign_id,OLD.airfoil_id,OLD.simulation_preset_revision_id) IS DISTINCT FROM
    (NEW.status,NEW.engine_state,NEW.engine_job_id,NEW."ingestedAt",NEW.ingest_lease_token,
      coalesce(NEW.ingest_lease_expires_at>statement_timestamp(),false),
      NEW.campaign_id,NEW.airfoil_id,NEW.simulation_preset_revision_id))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_job_request AFTER UPDATE OF request_payload ON public.sim_jobs
  FOR EACH ROW WHEN (NEW.status IN ('done','cancelled','failed'))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_promise AFTER UPDATE OF status ON public.sync_sweep_promises
  FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status)
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_stops AFTER INSERT OR DELETE ON public.progressive_cfd_execution_stops
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_dispatches AFTER INSERT OR DELETE ON public.progressive_remote_dispatches
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_receipts AFTER INSERT OR DELETE ON public.progressive_remote_evidence_receipts
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_evidence AFTER INSERT OR DELETE ON public.progressive_cfd_evidence
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_reuse AFTER INSERT OR DELETE OR UPDATE ON public.progressive_cfd_evidence_reuses
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
-- Raw attempts only acquire a FAST owner when evidence or reuse is inserted.
-- Cover both inline and archived identity without detoasting either payload.
CREATE TRIGGER fast_pass_raw AFTER UPDATE OF result_id,sim_job_id,engine_job_id,engine_case_slug,
    airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,method_key,solver_implementation_id,solver_runtime_build_id,
    status,source,regime,valid_for_polar,cl,cd,cm,stalled,unsteady,converged,first_order_fallback,error,
    evidence_payload,evidence_archive_id,evidence_storage_event_id ON public.result_attempts
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_history AFTER INSERT OR DELETE ON public.attempt_evidence_history_projections
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_storage AFTER UPDATE OF completed,app_readback_at ON public.attempt_evidence_storage_events
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_archives AFTER INSERT OR DELETE OR UPDATE OF state,result_attempt_id,blob_id
  ON public.solver_evidence_archives FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_results AFTER UPDATE OF current_result_attempt_id,sim_job_id,engine_job_id,
    airfoil_id,simulation_preset_revision_id,aoa_deg,method_key,status,source,regime,cl,cd,cm,stalled,unsteady,
    converged,first_order_fallback,error ON public.results
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_review AFTER INSERT OR DELETE OR UPDATE OF result_id,verdict,"createdAt","revokedAt"
  ON public.result_review_verdicts FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_classifications AFTER INSERT OR DELETE ON public.result_classifications
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_classification_change AFTER UPDATE ON public.result_classifications
  FOR EACH ROW WHEN (
    (OLD.result_id,OLD.result_attempt_id,OLD.state,OLD.regime,OLD.superseded_by_result_id,OLD.classifier_version,
      OLD.airfoil_id,OLD.simulation_preset_revision_id,OLD.aoa_deg,OLD.reasons) IS DISTINCT FROM
    (NEW.result_id,NEW.result_attempt_id,NEW.state,NEW.regime,NEW.superseded_by_result_id,NEW.classifier_version,
      NEW.airfoil_id,NEW.simulation_preset_revision_id,NEW.aoa_deg,NEW.reasons))
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
-- Recovery decisions can change effective eligibility without a unit edit.
CREATE TRIGGER fast_pass_plans AFTER INSERT OR DELETE ON public.progressive_cfd_recovery_plans
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_claims AFTER INSERT OR DELETE ON public.progressive_cfd_recovery_claims
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_local_step AFTER INSERT OR DELETE ON public.progressive_cfd_local_step_claims
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_retry AFTER INSERT OR DELETE ON public.progressive_ambiguous_rans_retry_authorizations
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_ownership AFTER INSERT OR DELETE ON public.progressive_ingestion_ownership_recoveries
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_publication AFTER INSERT OR DELETE ON public.progressive_publication_recoveries
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_publication_claims AFTER INSERT OR DELETE ON public.progressive_publication_recovery_claims
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_extension AFTER INSERT OR DELETE OR UPDATE OF unit_id,state,claim_attempt_token,extension_seconds
  ON public.progressive_cfd_budget_extensions FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_diagnostic AFTER INSERT OR DELETE OR UPDATE OF unit_id,parent_job_id,state
  ON public.progressive_diagnostic_retry_reviews FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
