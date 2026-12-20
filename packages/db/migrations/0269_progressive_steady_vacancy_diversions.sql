-- Scheduling order only: no allocation, solver evidence or publication authority.
-- Opaque identity pins deliberately do not keep retired/reset solver rows alive.
CREATE TABLE public.progressive_steady_vacancy_diversions (
  recovery_plan_id uuid PRIMARY KEY,
  deferred_unit_id uuid NOT NULL,
  solver_id uuid NOT NULL,
  generation_id uuid NOT NULL,
  steady_job_id uuid NOT NULL UNIQUE,
  receipt jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  resolved_at timestamptz,
  resolution text,
  CONSTRAINT steady_vacancy_receipt_check CHECK (COALESCE(
    jsonb_typeof(receipt)='object' AND octet_length(receipt::text)<=8192
    AND receipt->>'kind'='progressive-steady-vacancy-v1'
    AND receipt->>'signature' ~ '^[a-f0-9]{64}$'
    AND receipt#>>'{diversion,recoveryPlanId}'=recovery_plan_id::text
    AND receipt#>>'{diversion,deferredUnitId}'=deferred_unit_id::text
    AND receipt#>>'{diversion,pressure,solverId}'=solver_id::text
    AND receipt->>'generationId'=generation_id::text
    AND receipt->>'jobId'=steady_job_id::text,false)),
  CONSTRAINT steady_vacancy_resolution_check CHECK (
    (resolved_at IS NULL AND resolution IS NULL) OR
    (resolved_at IS NOT NULL AND resolution IN ('recovery_claimed','scope_ended')))
);
--> statement-breakpoint
CREATE UNIQUE INDEX steady_vacancy_one_owed_offer_per_solver
  ON public.progressive_steady_vacancy_diversions(solver_id) WHERE resolved_at IS NULL;
--> statement-breakpoint
-- Bound the due-work veto independently of the size of untouched precise work.
CREATE INDEX progressive_cfd_units_pending_retry_due
  ON public.progressive_cfd_units(retry_after,work_id) WHERE state='pending' AND retry_after IS NOT NULL;
--> statement-breakpoint
CREATE FUNCTION public.guard_steady_vacancy_diversion() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  IF TG_OP='UPDATE' THEN
    IF OLD.resolved_at IS NOT NULL OR NEW.resolved_at IS NULL
      OR (to_jsonb(OLD)-'resolved_at'-'resolution') IS DISTINCT FROM (to_jsonb(NEW)-'resolved_at'-'resolution') THEN
      RAISE EXCEPTION 'Steady vacancy diversion identity is immutable';
    END IF;
    IF NEW.resolution='recovery_claimed' AND EXISTS (
      SELECT FROM public.progressive_cfd_recovery_claims claim
      JOIN public.progressive_cfd_attempts attempt ON attempt.token=claim.attempt_token
      JOIN public.progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE claim.recovery_plan_id=OLD.recovery_plan_id AND unit.id=OLD.deferred_unit_id
        AND attempt.outcome='running' AND unit.state='leased' AND unit.lease_token=attempt.token
        AND unit.lease_owner=attempt.owner) THEN RETURN NEW; END IF;
    IF NEW.resolution='scope_ended' AND NOT EXISTS (
      SELECT FROM public.progressive_generations generation
      JOIN public.sim_campaigns campaign ON campaign.id=generation.campaign_id
      JOIN public.calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
      WHERE generation.id=OLD.generation_id AND generation.status='active'
        AND generation.plan_revision_id=campaign.current_plan_revision_id
        AND campaign.status IN ('active','attention','paused')) THEN RETURN NEW; END IF;
    RAISE EXCEPTION 'Steady vacancy debt has no exact discharge';
  ELSIF TG_OP<>'INSERT' THEN
    RAISE EXCEPTION 'Steady vacancy diversion receipts are immutable';
  END IF;
  IF NEW.resolved_at IS NOT NULL OR NEW.resolution IS NOT NULL OR NOT EXISTS (
    SELECT FROM public.progressive_cfd_recovery_plans plan
    JOIN public.progressive_cfd_units deferred ON deferred.id=plan.unit_id
    JOIN public.progressive_work work ON work.id=deferred.work_id
    JOIN public.progressive_generations generation ON generation.id=work.generation_id
    JOIN public.sim_campaigns campaign ON campaign.id=generation.campaign_id
    JOIN public.calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN public.progressive_remote_dispatches dispatch ON dispatch.sim_job_id=NEW.steady_job_id
    JOIN public.sim_jobs job ON job.id=dispatch.sim_job_id
    WHERE plan.id=NEW.recovery_plan_id AND deferred.id=NEW.deferred_unit_id
      AND plan.ordinal=1 AND plan.reason IN ('hard_solver','needs_urans')
      AND deferred.state='pending' AND deferred.retry_after IS NULL
      AND deferred.attempts::text=NEW.receipt#>>'{diversion,deferredAttempts}'
      AND deferred.active_seconds=(NEW.receipt#>>'{diversion,deferredActiveSeconds}')::double precision
      AND NOT EXISTS (SELECT FROM public.progressive_cfd_recovery_plans newer WHERE newer.unit_id=deferred.id AND newer.ordinal>1)
      AND NOT EXISTS (SELECT FROM public.progressive_cfd_recovery_claims claim WHERE claim.recovery_plan_id=plan.id)
      AND work.stage=3 AND deferred.purpose='precise' AND generation.id=NEW.generation_id
      AND generation.status='active' AND generation.plan_revision_id=campaign.current_plan_revision_id
      AND campaign.id::text=NEW.receipt->>'campaignId'
      AND campaign.status IN ('active','attention')
      AND dispatch.solver_id=NEW.solver_id AND job.campaign_id=campaign.id AND job.status='pending'
      AND job.engine_job_id IS NULL AND job.engine_state IS NULL
      AND dispatch.envelope#>>'{scope,generationId}'=generation.id::text
      AND dispatch.envelope#>>'{scope,epochId}'=epoch.id::text
      AND dispatch.envelope#>>'{scope,stage}'='3'
      AND dispatch.envelope#>>'{request,solver,flow_solver_family}' IN ('simpleFoam','rhoSimpleFoam')
      AND dispatch.envelope#>>'{request,solver,force_transient}'='false'
      AND dispatch.cpu_slots<=least((NEW.receipt#>>'{diversion,pressure,free}')::integer,
        8-(NEW.receipt#>>'{diversion,pressure,steady}')::integer)
      AND (NEW.receipt#>>'{diversion,pressure,free}')::integer IN (1,2)
      AND (NEW.receipt#>>'{diversion,pressure,steady}')::integer BETWEEN 0 AND 7
      AND (NEW.receipt#>>'{diversion,pressure,reserved}')::integer+
          (NEW.receipt#>>'{diversion,pressure,free}')::integer=96
  ) THEN RAISE EXCEPTION 'Steady vacancy diversion has no exact unclaimed recovery and signed steady dispatch'; END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER steady_vacancy_diversion_guard BEFORE INSERT OR UPDATE OR DELETE
  ON public.progressive_steady_vacancy_diversions FOR EACH ROW EXECUTE FUNCTION public.guard_steady_vacancy_diversion();
--> statement-breakpoint
CREATE TRIGGER steady_vacancy_diversion_no_truncate BEFORE TRUNCATE
  ON public.progressive_steady_vacancy_diversions FOR EACH STATEMENT EXECUTE FUNCTION public.guard_steady_vacancy_diversion();
--> statement-breakpoint
-- The old claimant already inserts this exact claim. It need not understand
-- the new receipt or preserve a new JSON cursor field to discharge its debt.
CREATE FUNCTION public.discharge_steady_vacancy_diversion() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  UPDATE public.progressive_steady_vacancy_diversions SET resolved_at=clock_timestamp(),resolution='recovery_claimed'
    WHERE recovery_plan_id=NEW.recovery_plan_id AND resolved_at IS NULL
      AND EXISTS (SELECT FROM public.progressive_cfd_attempts attempt JOIN public.progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.token=NEW.attempt_token AND unit.id=deferred_unit_id AND attempt.outcome='running'
          AND unit.state='leased' AND unit.lease_token=attempt.token AND unit.lease_owner=attempt.owner);
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER steady_vacancy_recovery_claimed AFTER INSERT ON public.progressive_cfd_recovery_claims
  FOR EACH ROW EXECUTE FUNCTION public.discharge_steady_vacancy_diversion();
