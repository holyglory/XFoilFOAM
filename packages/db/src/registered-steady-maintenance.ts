import { PRECISE_SOLVER_SELECTION_POLICY, PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { sql } from "drizzle-orm";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import type { DB } from "./client";
import {
  effectiveProgressiveStageSql, progressiveSpeedAdmissionSql, progressiveCohortInitializedSql,
  progressiveCohortReadinessSql, progressiveIssuedFastTargetSettledSql,
} from "./progressive-execution-policy";
import { observedProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";
import type { ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";

export const REGISTERED_STEADY_MAINTENANCE = "subsonic-steady-maintenance-v2";
export const STEADY_MAINTENANCE_MAX_CASES = 4;
export const STEADY_MAINTENANCE_WINDOW_SECONDS = 86_400;
export type SteadyMaintenanceBinding = NonNullable<Awaited<ReturnType<typeof steadyMaintenanceBinding>>>;

/** Rebuild the exact plan from live registration facts. Observation times and
 * changing occupancy gate eligibility but do not change the reviewed digest. */
export async function steadyMaintenanceBinding(db: DB, solverId: string, until: Date) {
  const [solver] = await db.execute(sql`
    SELECT solver.instance_id, solver.instance_name, solver.credential_version, solver.build_version,
      solver.cpu_capacity, solver.cpu_budget, solver.max_active_polar_promises, clock_timestamp() AS checked_at,
      jsonb_build_object('progressiveExecution',solver.metadata->'progressiveExecution',
        'progressiveExecutionObservedAt',solver.metadata->'progressiveExecutionObservedAt') AS metadata
    FROM registered_remote_solvers solver JOIN sync_api_settings cfg ON cfg.id=1
    WHERE solver.id=${solverId}::uuid AND solver.revoked_at IS NULL
      AND solver.auth_token_hash IS NOT NULL AND solver.credential_version>0
      AND solver.last_heartbeat_at>clock_timestamp()-interval '2 minutes'
      AND cfg.enabled AND NOT cfg.remote_solver_enabled
      AND ${until.toISOString()}::timestamptz>clock_timestamp()
      AND ${until.toISOString()}::timestamptz<=clock_timestamp()+${STEADY_MAINTENANCE_WINDOW_SECONDS}*interval '1 second'
      AND NOT EXISTS (SELECT FROM registered_short_work_windows other WHERE other.solver_id=solver.id
        AND other.ended_at IS NULL AND other.expires_at>clock_timestamp())
  `);
  if (!solver) return null;
  const capabilities = observedProgressiveRemoteCapabilities(solver.metadata, new Date(String(solver.checked_at)));
  if (!capabilities) return null;
  // Ordinary compact protocol advertisements must never change a previously
  // reviewed maintenance digest or act as a grant within such a window.
  const {fastFiniteDGatewayVersion:_dGateway,fastFiniteDVersion:_dWorkers,fastFiniteDEngineBuild:_dBuild,
    fastRhoRolloutVersion:_ordinaryProtocol,fastRhoRolloutEngineBuild:_ordinaryGateway,...maintenance} = capabilities;
  const plan = {
    version: 2, policy: REGISTERED_STEADY_MAINTENANCE, solverId,
    workerInstanceId: String(solver.instance_id), workerName: String(solver.instance_name),
    credentialVersion: Number(solver.credential_version),
    workerBuild: solver.build_version == null ? null : String(solver.build_version),
    cpuCapacity: Number(solver.cpu_capacity), cpuBudget: Number(solver.cpu_budget),
    maxActivePolarPromises: Number(solver.max_active_polar_promises),
    workerCapabilitiesSha256: analysisContentHash(maintenance),
    expiresAt: until.toISOString(), maxWindowSeconds: STEADY_MAINTENANCE_WINDOW_SECONDS,
    maxCases: STEADY_MAINTENANCE_MAX_CASES, computePolicy: PROGRESSIVE_COMPUTE_POLICY.version,
    fastCaseMaxActiveSeconds: PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds,
    preciseCaseMaxActiveSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
  } as const;
  return { plan, capabilities };
}

/** Cheap superset for the ordinary ordered prefix. Leave all recipe and
 * history reads to actual candidates. FAST and precise use their own units. */
export function steadyMaintenanceHeadSql() {
  return sql`NOT generation.benchmark_only AND unit.attempts=0 AND unit.active_seconds=0
    AND unit.retry_after IS NULL AND unit.error IS NULL
    AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
    AND ((work.stage=2 AND unit.purpose='initial') OR (work.stage=3 AND unit.purpose='precise'))`;
}

// Neither recovery overrides nor density-only local step policies can apply.
// Thus the only permissible effective recipe is the immutable unit recipe.
function ordinarySteadySql() {
  return sql`NOT generation.benchmark_only AND unit.policy_version=${PROGRESSIVE_COMPUTE_POLICY.version}
    AND unit.active_seconds=0 AND unit.retry_after IS NULL AND unit.error IS NULL
    AND ((work.stage=2 AND unit.purpose='initial'
        AND unit.active_budget_seconds<=${PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds})
      OR (work.stage=3 AND unit.purpose='precise'
        AND unit.recipe->>'selectionPolicy'=${PRECISE_SOLVER_SELECTION_POLICY}
        AND unit.active_budget_seconds<=${PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds}))
    AND unit.recipe#>>'{selection,solver}' IN ('simpleFoam','rhoSimpleFoam')
    AND NOT (unit.recipe ? 'timeCoordinate')
    AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id=unit.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id)
    AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=unit.id)
    AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id=unit.id)`;
}

export function steadyMaintenanceCandidateSql() {
  return sql`${steadyMaintenanceHeadSql()} AND ${ordinarySteadySql()}
    AND EXISTS (SELECT FROM polar_analysis_targets bounded WHERE bounded.id=work.target_id
      AND bounded.mach>=0 AND bounded.mach<1)
    AND NOT EXISTS (SELECT FROM progressive_cfd_attempts history WHERE history.unit_id=unit.id)`;
}

/** Only for a NEW binding, under the ordinary solver, job, work, unit and
 * attempt locks. Validate every selected token, including all filled angles. */
export async function matchesSteadyMaintenanceDispatch(
  db: DB, envelope: ProgressiveRemoteExecutionEnvelope,
  binding: SteadyMaintenanceBinding, windowId: string,
) {
  const { scope, request } = envelope;
  const { plan, capabilities } = binding;
  const solver = request.solver;
  const family = solver?.flow_solver_family;
  if (!solver || scope.units.length < 1 || scope.units.length > plan.maxCases || scope.continuation || request.continue_from
      || (family !== "simpleFoam" && family !== "rhoSimpleFoam")
      || solver.force_transient !== false || solver.transient_fallback !== false
      || solver.urans_fidelity !== undefined || solver.urans_quality_recovery !== undefined
      || !request.expected_engine || canonicalAnalysisJson(request.expected_engine) !== canonicalAnalysisJson(capabilities.engine)
      || !request.expected_execution_pool || !capabilities.executionPools.includes(request.expected_execution_pool)
      || request.expected_mesh_recovery_version !== capabilities.meshRecoveryVersion) return false;
  const rows = await db.execute(sql`
    ${scope.stage === 2 ? sql`WITH ${progressiveCohortReadinessSql(scope.epochId, sql`generation.id=${scope.generationId}::uuid`)}` : sql``}
    SELECT unit.id,unit.aoa_deg,unit.active_budget_seconds,attempt.token
    FROM progressive_cfd_attempts attempt
    JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id AND unit.lease_token=attempt.token
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_generation_targets source ON source.generation_id=generation.id AND source.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN progressive_cfd_execution_recipes execution ON execution.id=attempt.execution_recipe_id
    JOIN sim_jobs job ON job.id=attempt.sim_job_id
    JOIN sync_sweep_promises promise ON promise.id=${envelope.promiseId}::uuid
      AND promise.registered_solver_id=${envelope.solverId}::uuid
      AND promise.source_instance_id=${plan.workerInstanceId}
    JOIN registered_short_work_only_windows window_row ON window_row.id=${windowId}::uuid
    WHERE attempt.sim_job_id=${scope.executionId}::uuid AND attempt.outcome='running' AND attempt.active_seconds=0
      AND attempt.owner=unit.lease_owner AND attempt.owner=${`remote-progressive-${envelope.solverId}`}
      AND attempt.lease_until>clock_timestamp()
      AND attempt.started_at>=window_row.opened_at AND window_row.ended_at IS NULL AND window_row.expires_at>clock_timestamp()
      AND window_row.solver_id=${envelope.solverId}::uuid AND window_row.plan_sha256=${analysisContentHash(plan)}
      AND unit.state='leased' AND unit.attempts=1 AND unit.lease_until>clock_timestamp()
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts prior WHERE prior.unit_id=unit.id AND prior.token<>attempt.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims claim WHERE claim.attempt_token=attempt.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_local_step_claims claim WHERE claim.attempt_token=attempt.token)
      AND generation.id=${scope.generationId}::uuid AND generation.epoch_id=${scope.epochId}::uuid
      AND work.target_id=${scope.targetId} AND work.stage=${scope.stage} AND work.stage=${effectiveProgressiveStageSql()}
      AND ${progressiveSpeedAdmissionSql()}
      AND ${scope.stage === 2 ? progressiveCohortInitializedSql() : progressiveIssuedFastTargetSettledSql()}
      AND target.mach>=0 AND target.mach<1 AND ${ordinarySteadySql()}
      AND job.parent_job_id IS NULL AND job.method_key='openfoam.rans' AND job.wave=1
      AND execution.id=${scope.recipeId} AND execution.source_revision_id=source.revision_id
      AND execution.execution_revision_id=job.simulation_preset_revision_id
      AND execution.recipe=unit.recipe AND execution.recipe#>>'{selection,solver}'=${family}
    LIMIT ${STEADY_MAINTENANCE_MAX_CASES + 1}
  `);
  return rows.length === scope.units.length && scope.units.every(unit => rows.some(row =>
    row.id === unit.unitId && row.token === unit.token && row.aoa_deg === unit.alpha
      && row.active_budget_seconds === unit.activeBudgetSeconds));
}
