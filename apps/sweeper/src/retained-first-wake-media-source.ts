import { firstWakeBindingSql } from "@aerodb/db/progressive-first-wake";
import { FAST_WAKE_MESHER_V1 } from "@aerodb/engine-client";
import { sql, type SQL } from "drizzle-orm";

/** A spent V7 authority is evidence of this calculation, never permission to
 * start another one. Expiry/disable must not discard a late authentic receipt.
 * This only permits diagnostics for the failed single cold zero-degree source;
 * the caller still owns current-source, archive and publication fencing. */
export function retainedFirstWakeDiagnosticSql(raw: SQL): SQL {
  return sql`(${raw}.aoa_deg=0 AND ${raw}.status='done' AND ${raw}.source='solved'
    AND ${raw}.regime='rans' AND NOT ${raw}.unsteady AND ${raw}.stalled
    AND NOT ${raw}.valid_for_polar AND ${raw}.converged IS FALSE AND ${raw}.iterations=1500
    AND ${raw}.cl>'-Infinity'::float8 AND ${raw}.cl<'Infinity'::float8
    AND ${raw}.cd>'-Infinity'::float8 AND ${raw}.cd<'Infinity'::float8
    AND ${raw}.cm>'-Infinity'::float8 AND ${raw}.cm<'Infinity'::float8
    AND EXISTS (
      SELECT FROM progressive_cfd_evidence basis
      JOIN progressive_cfd_attempts issued ON issued.token=basis.attempt_token AND issued.sim_job_id=${raw}.sim_job_id
      JOIN progressive_cfd_units issued_unit ON issued_unit.id=issued.unit_id AND issued_unit.purpose='adaptive'
      JOIN progressive_work issued_work ON issued_work.id=issued_unit.work_id AND issued_work.stage=2
      JOIN progressive_generations issued_generation ON issued_generation.id=issued_work.generation_id
        AND issued_generation.status='active' AND issued_generation.stage=2 AND NOT issued_generation.benchmark_only
        AND issued_generation.retained_benchmark_campaign_id IS NULL
      JOIN calculation_epochs epoch ON epoch.id=issued_generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id=issued_generation.campaign_id
        AND campaign.current_plan_revision_id=issued_generation.plan_revision_id AND campaign.status IN ('active','attention','paused')
      JOIN polar_analysis_targets physical ON physical.id=issued_work.target_id AND physical.airfoil_id=${raw}.airfoil_id
      JOIN progressive_generation_targets sealed ON sealed.generation_id=issued_generation.id AND sealed.target_id=issued_work.target_id
      JOIN progressive_cfd_execution_recipes execution ON execution.id=issued.execution_recipe_id
        AND execution.source_revision_id=sealed.revision_id AND execution.execution_revision_id=${raw}.simulation_preset_revision_id
      JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=issued.sim_job_id
      JOIN sim_jobs job ON job.id=issued.sim_job_id AND job.campaign_id=campaign.id AND job.engine_job_id=${raw}.engine_job_id
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=job.id AND stopped.engine_job_id=job.engine_job_id
      WHERE basis.result_attempt_id=${raw}.id
        AND issued_unit.state IN ('pending','gap') AND issued_work.state IN ('pending','gap')
        AND issued_unit.lease_token IS NULL AND issued_unit.lease_owner IS NULL AND issued_unit.lease_until IS NULL
        AND issued.outcome IN ('complete','failed','cancelled') AND ${raw}.aoa_deg=ANY(sealed.angles)
        AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
        AND (job.ingest_lease_expires_at<=clock_timestamp() OR (job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL))
        AND job.request_payload#>>'{progressive,generationId}'=issued_generation.id::text
        AND job.request_payload#>>'{progressive,stage}'='2'
        AND job.request_payload->'engineRequest'=dispatch.envelope->'request'
        AND job.request_payload->'progressive'=dispatch.envelope->'scope'
        AND NOT EXISTS (SELECT FROM result_attempts sibling WHERE sibling.sim_job_id=job.id AND sibling.id<>${raw}.id)
        AND physical.physical#>'{flow,speedMps}'='30'::jsonb
        AND physical.physical#>'{flow,temperatureK}'='288.15'::jsonb
        AND physical.physical#>'{flow,pressurePa}'='101325'::jsonb
        AND physical.physical#>'{reference,referenceLengthM}' IN ('0.5'::jsonb,'1'::jsonb,'2'::jsonb)
        AND dispatch.envelope#>'{request,aoa,angles}'='[0]'::jsonb
        AND dispatch.envelope#>'{request,speeds}'='[30]'::jsonb
        AND dispatch.envelope#>'{request,chord_lengths}'=jsonb_build_array(physical.physical#>'{reference,referenceLengthM}')
        AND dispatch.envelope#>>'{request,mesh,mesher}'=${FAST_WAKE_MESHER_V1}
        AND dispatch.envelope#>>'{request,solver,flow_solver_family}'='simpleFoam'
        AND dispatch.envelope#>>'{request,solver,n_iterations}'='1500'
        AND coalesce(dispatch.envelope#>>'{request,solver,force_transient}','false')='false'
        AND coalesce(dispatch.envelope#>>'{request,solver,transient_fallback}','false')='false'
        AND (dispatch.envelope#>'{request,continue_from}' IS NULL OR dispatch.envelope#>'{request,continue_from}'='null'::jsonb)
        AND NOT (dispatch.envelope#>'{request,solver}' ?| ARRAY[
          'fast_rho_tail_version','fast_finite_d_version','fast_gas_selector_version'])
        AND ${firstWakeBindingSql(sql`issued.token`,sql`issued_unit`,sql`issued_work`,sql`issued_generation`,
          sql`issued.execution_recipe_id`,sql`dispatch.solver_id`)}
    ))`;
}
