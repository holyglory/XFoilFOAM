import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { progressiveRemoteAdmissionReservationsSql } from "./progressive-remote-dispatch";

export interface SteadyVacancyPressure {
  solverId: string;
  sampledAt: string;
  reserved: number;
  steady: number;
  free: 1 | 2;
}
export interface SteadyVacancyDiversion {
  recoveryPlanId: string;
  deferredUnitId: string;
  deferredAttempts: number;
  deferredActiveSeconds: number;
  pressure: SteadyVacancyPressure;
}

const object = (v: unknown): v is Record<string, unknown> =>
  v !== null && typeof v === "object" && !Array.isArray(v);

/** The same reservation predicate as admission, once per assignment, not AoA.
 * Unknown telemetry or a queued assignment disables ordering, never capacity. */
export async function readSteadyVacancyReservations(db: DB, solverId: string, excludeJobId?: string) {
  const rows = await db.execute(sql`
    WITH live AS MATERIALIZED (${progressiveRemoteAdmissionReservationsSql(sql`${solverId}::uuid`)})
    SELECT live.sim_job_id, live.cpu_slots, job.admission_cpu_slots,
      job.status, job.engine_job_id, job.engine_state,
      dispatch.envelope#>'{request,solver}' AS solver,
      dispatch.envelope#>'{request,resources,solver_processes}' AS ranks,
      dispatch.envelope#>'{request,expected_engine}' AS engine,
      dispatch.envelope#>>'{request,expected_execution_pool}' AS pool
    FROM live JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=live.sim_job_id
    JOIN sim_jobs job ON job.id=live.sim_job_id
    WHERE ${excludeJobId ? sql`live.sim_job_id<>${excludeJobId}::uuid` : sql`true`}
  `);
  const reserved = rows.reduce((sum, row) => sum + Number(row.cpu_slots), 0);
  const [registered] = await db.execute(sql`SELECT
    least(cpu_capacity,CASE WHEN cpu_budget>0 THEN cpu_budget ELSE cpu_capacity END) AS capacity,
    metadata->'health' AS health,metadata->'progressiveExecution' AS capabilities,
    clock_timestamp() AS checked_at
    FROM registered_remote_solvers WHERE id=${solverId}::uuid AND revoked_at IS NULL
      AND credential_version>0 AND auth_token_hash IS NOT NULL
      AND last_heartbeat_at>clock_timestamp()-interval '2 minutes'`);
  let pressure: SteadyVacancyPressure | undefined;
  if (!registered || Number(registered.capacity)!==96 || !object(registered.health) ||
      !object(registered.health.execution) || !object(registered.health.storage) ||
      !object(registered.capabilities)) return { reserved, pressure };
  const { health, capabilities } = registered;
  const execution = health.execution as Record<string, unknown>;
  const age = new Date(registered.checked_at as string | Date).getTime() - Date.parse(String(health.sampledAt));
  if (typeof health.sampledAt!=="string" || !Number.isFinite(age) || age < -30_000 || age>=60_000 ||
      execution.capacityCpuSlots!==96 || execution.reservedCpuSlots!==reserved ||
      !Number.isSafeInteger(reserved) || reserved<94 || reserved>95 ||
      (health.storage as Record<string, unknown>).admissionBlocked!==false ||
      !object(capabilities.engine) || !Array.isArray(capabilities.executionPools)) return { reserved, pressure };
  let steady = 0;
  for (const row of rows) {
    const slots = Number(row.cpu_slots);
    const solver = row.solver;
    if (!Number.isSafeInteger(slots) || slots<1 || slots!==Number(row.admission_cpu_slots) ||
        (row.ranks ?? 1)!==slots || !object(solver) ||
        canonicalAnalysisJson(row.engine)!==canonicalAnalysisJson(capabilities.engine) ||
        !capabilities.executionPools.includes(row.pool) ||
        row.engine_job_id===null || !["running", "ingesting"].includes(String(row.status)) ||
        row.engine_state!=="running") return { reserved, pressure };
    const family = solver.flow_solver_family;
    if (["simpleFoam", "rhoSimpleFoam"].includes(String(family)) && solver.force_transient===false) steady+=slots;
    else if (!["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(String(family)) ||
             solver.force_transient!==true) return { reserved, pressure };
  }
  if (steady<8) pressure={ solverId, sampledAt: health.sampledAt, reserved, steady, free: (96-reserved) as 1 | 2 };
  return { reserved, pressure };
}

/** Recovery plans have no latest-start deadline. Only first, unissued ordinary
 * plans with no retry timestamp or other protected obligation may be diverted.
 * This is a conservative veto over small indexed policy sets, not a second
 * eligibility selector over the pending scientific workload. */
export async function firstOrdinaryRecoveryDiversion(db: DB, input: {
  unitId: string; campaignId: string; generationId: string; pressure: SteadyVacancyPressure;
  excludeJobId?: string;
}): Promise<SteadyVacancyDiversion | undefined> {
  await db.execute(sql`UPDATE progressive_steady_vacancy_diversions debt
    SET resolved_at=clock_timestamp(),resolution='scope_ended'
    WHERE solver_id=${input.pressure.solverId}::uuid AND resolved_at IS NULL
      AND NOT EXISTS (SELECT FROM progressive_generations generation
        JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
        JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
        WHERE generation.id=debt.generation_id AND generation.status='active'
          AND generation.plan_revision_id=campaign.current_plan_revision_id
          AND campaign.status IN ('active','attention','paused'))`);
  const [row] = await db.execute(sql`SELECT plan.id,unit.attempts,unit.active_seconds
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_cfd_recovery_plans plan ON plan.unit_id=unit.id
    WHERE unit.id=${input.unitId}::uuid AND work.generation_id=${input.generationId}::uuid
      AND generation.campaign_id=${input.campaignId}::uuid
      AND work.stage=3 AND unit.purpose='precise' AND unit.state='pending' AND unit.retry_after IS NULL
      AND plan.ordinal=1 AND plan.reason IN ('hard_solver','needs_urans')
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans newer WHERE newer.unit_id=unit.id AND newer.ordinal>1)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims claimed WHERE claimed.recovery_plan_id=plan.id)
      AND NOT EXISTS (SELECT FROM progressive_steady_vacancy_diversions debt
        WHERE debt.recovery_plan_id=plan.id OR (debt.solver_id=${input.pressure.solverId}::uuid AND debt.resolved_at IS NULL))
      AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery
        JOIN progressive_cfd_units protected_unit ON protected_unit.id=recovery.unit_id
        JOIN progressive_work protected_work ON protected_work.id=protected_unit.work_id
        WHERE protected_work.generation_id=work.generation_id
          AND NOT EXISTS (SELECT FROM progressive_publication_recovery_claims claimed WHERE claimed.unit_id=recovery.unit_id))
      AND NOT EXISTS (SELECT FROM progressive_cfd_units due
        JOIN progressive_work due_work ON due_work.id=due.work_id
        WHERE due.state='pending' AND due.retry_after IS NOT NULL AND due.retry_after<=clock_timestamp()
          AND due_work.generation_id=work.generation_id)
      AND NOT EXISTS (SELECT FROM progressive_remote_dispatches issued
        JOIN sync_sweep_promises promise ON promise.id=issued.promise_id
        JOIN sim_jobs job ON job.id=issued.sim_job_id
        WHERE issued.solver_id=${input.pressure.solverId}::uuid AND promise.status='active'
          ${input.excludeJobId ? sql`AND issued.sim_job_id<>${input.excludeJobId}::uuid` : sql``}
          AND promise."expiresAt">clock_timestamp() AND job.status IN ('pending','submitted')
          AND NOT EXISTS (SELECT FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id=job.id))
  `);
  return row ? { recoveryPlanId: String(row.id), deferredUnitId: input.unitId,
    deferredAttempts: Number(row.attempts), deferredActiveSeconds: Number(row.active_seconds), pressure: input.pressure } : undefined;
}

/** Called after normal signed binding in the SAME outer transaction. A refused
 * offer leaves neither debt, turn, lease, promise nor dispatch behind. */
export async function recordSteadyVacancyDiversion(db: DB, input: {
  diversion: SteadyVacancyDiversion; jobId: string; campaignId: string; generationId: string;
}) {
  const { diversion } = input;
  const current = await readSteadyVacancyReservations(db, diversion.pressure.solverId, input.jobId);
  if (!current.pressure || canonicalAnalysisJson(current.pressure)!==canonicalAnalysisJson(diversion.pressure))
    throw new Error("Steady vacancy reservation proof changed before binding");
  const checked = await firstOrdinaryRecoveryDiversion(db, { unitId: diversion.deferredUnitId,
    campaignId: input.campaignId, generationId: input.generationId, pressure: current.pressure,excludeJobId: input.jobId });
  if (!checked || canonicalAnalysisJson(checked)!==canonicalAnalysisJson(diversion))
    throw new Error("Steady vacancy recovery priority changed before binding");
  const manifest = { kind: "progressive-steady-vacancy-v1", diversion, jobId: input.jobId, campaignId: input.campaignId, generationId: input.generationId };
  await db.execute(sql`INSERT INTO progressive_steady_vacancy_diversions
    (recovery_plan_id,deferred_unit_id,solver_id,generation_id,steady_job_id,receipt)
    VALUES (${diversion.recoveryPlanId}::uuid,${diversion.deferredUnitId}::uuid,${diversion.pressure.solverId}::uuid,
      ${input.generationId}::uuid,${input.jobId}::uuid,
      ${JSON.stringify({ ...manifest, signature: analysisContentHash(manifest) })}::jsonb)`);
}
