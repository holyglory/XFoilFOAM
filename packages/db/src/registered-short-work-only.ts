import { randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import type { ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import { progressiveSolverOwnerLock } from "./progressive-solver-lock";

export const REGISTERED_SHORT_WORK_ONLY_POLICY = "subsonic-fast-whole-group-v1";
export const SHORT_WORK_ONLY_MAX_SECONDS = 3600;
export const SHORT_WORK_ONLY_MAX_CASES = 4;
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export class RegisteredShortWorkOnlyWait extends Error {}

export interface RegisteredShortWorkOnlyPlan {
  version: 1;
  policy: typeof REGISTERED_SHORT_WORK_ONLY_POLICY;
  solverId: string;
  workerInstanceId: string;
  workerName: string;
  credentialVersion: number;
  workerBuild: string | null;
  cpuCapacity: number;
  cpuBudget: number;
  maxActivePolarPromises: number;
  expiresAt: string;
  maxActiveSeconds: number;
  maxCases: number;
}

function hubOperator() {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub")
    throw new Error("Registered short-work-only mode requires the configured hub role");
}

function solverIdentity(solverId: string) {
  if (!UUID.test(solverId)) throw new Error("An exact registered solver UUID is required");
  return solverId.toLowerCase();
}

/** Read-only policy preview, not a reservation or a claim that work is eligible. */
export async function previewRegisteredShortWorkOnly(db: DB, solverId: string, until: Date) {
  hubOperator();
  solverId = solverIdentity(solverId);
  if (!Number.isFinite(until.getTime())) throw new Error("An absolute expiry is required");
  const [solver] = await db.execute(sql`
    SELECT solver.instance_id, solver.instance_name, solver.credential_version, solver.build_version,
      solver.cpu_capacity, solver.cpu_budget, solver.max_active_polar_promises
    FROM registered_remote_solvers solver JOIN sync_api_settings cfg ON cfg.id=1
    WHERE solver.id=${solverId}::uuid AND solver.revoked_at IS NULL
      AND solver.auth_token_hash IS NOT NULL AND solver.credential_version>0
      AND solver.last_heartbeat_at>clock_timestamp()-interval '2 minutes'
      AND cfg.enabled AND NOT cfg.remote_solver_enabled
      AND ${until.toISOString()}::timestamptz>clock_timestamp()
      AND ${until.toISOString()}::timestamptz<=clock_timestamp()+interval '7 days'
  `);
  if (!solver) throw new Error("A current authenticated hub registration and expiry within seven days are required");
  const [preference] = await db.execute(sql`
    SELECT id FROM registered_short_work_windows WHERE solver_id=${solverId}::uuid
      AND ended_at IS NULL AND expires_at>clock_timestamp()
  `);
  if (preference) throw new Error("End the solver's other short-work preference before enabling short-work-only mode");
  const plan: RegisteredShortWorkOnlyPlan = {
    version: 1, policy: REGISTERED_SHORT_WORK_ONLY_POLICY, solverId,
    workerInstanceId: String(solver.instance_id), workerName: String(solver.instance_name),
    credentialVersion: Number(solver.credential_version),
    workerBuild: solver.build_version == null ? null : String(solver.build_version),
    cpuCapacity: Number(solver.cpu_capacity), cpuBudget: Number(solver.cpu_budget),
    maxActivePolarPromises: Number(solver.max_active_polar_promises),
    expiresAt: until.toISOString(), maxActiveSeconds: SHORT_WORK_ONLY_MAX_SECONDS,
    maxCases: SHORT_WORK_ONLY_MAX_CASES,
  };
  return { plan, planSha256: analysisContentHash(plan) };
}

export async function registeredShortWorkOnlyStatus(db: DB, solverId: string) {
  hubOperator();
  solverId = solverIdentity(solverId);
  const [row] = await db.execute(sql`
    SELECT id,solver_id,plan,plan_sha256,opened_at,expires_at,ended_at,
      ended_at IS NULL AND expires_at>clock_timestamp() AS current
    FROM registered_short_work_only_windows WHERE solver_id=${solverId}::uuid
    ORDER BY opened_at DESC,id LIMIT 1
  `);
  return row ?? null;
}

export async function enableRegisteredShortWorkOnly(
  db: DB, solverId: string, until: Date, digest: string,
) {
  hubOperator();
  solverId = solverIdentity(solverId);
  if (!/^[a-f0-9]{64}$/.test(digest) || !Number.isFinite(until.getTime()))
    throw new Error("An exact preview digest and absolute expiry are required");
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='15s'`);
    // Same preference mutex as the one-shot operator. The solver lock also
    // serializes activation with every new exact dispatch binding.
    await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('short-work:' || ${solverId}::text,0))`);
    await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid ${progressiveSolverOwnerLock}`);
    const [replay] = await tx.execute(sql`
      SELECT id,solver_id,plan,plan_sha256,opened_at,expires_at,ended_at,
        ended_at IS NULL AND expires_at>clock_timestamp() AS current
      FROM registered_short_work_only_windows WHERE solver_id=${solverId}::uuid AND plan_sha256=${digest}
    `);
    if (replay && new Date(replay.expires_at as Date | string).getTime() === until.getTime()) return replay;
    // A replay never extends, reopens or replaces an ended/expired window.
    const prior = await registeredShortWorkOnlyStatus(tx, solverId);
    if (prior?.current) throw new Error("The solver already has an active short-work-only mode");
    const preview = await previewRegisteredShortWorkOnly(tx, solverId, until);
    if (preview.planSha256 !== digest) throw new Error("The short-work-only preview changed");
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET ended_at=clock_timestamp()
      WHERE solver_id=${solverId}::uuid AND ended_at IS NULL AND expires_at<=clock_timestamp()`);
    await tx.execute(sql`
      INSERT INTO registered_short_work_only_windows(id,solver_id,plan,plan_sha256,expires_at)
      VALUES(${randomUUID()}::uuid,${solverId}::uuid,${JSON.stringify(preview.plan)}::jsonb,${digest},${until.toISOString()}::timestamptz)
    `);
    return registeredShortWorkOnlyStatus(tx, solverId);
  });
}

export async function endRegisteredShortWorkOnly(db: DB, solverId: string, windowId: string) {
  hubOperator();
  solverId = solverIdentity(solverId);
  if (!UUID.test(windowId)) throw new Error("An exact short-work-only window UUID is required");
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='15s'`);
    await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('short-work:' || ${solverId}::text,0))`);
    await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid ${progressiveSolverOwnerLock}`);
    const [row] = await tx.execute(sql`
      UPDATE registered_short_work_only_windows w SET ended_at=coalesce(ended_at,clock_timestamp())
      FROM sync_api_settings cfg WHERE cfg.id=1 AND NOT cfg.remote_solver_enabled
        AND w.id=${windowId}::uuid AND w.solver_id=${solverId}::uuid
      RETURNING w.id,w.solver_id,w.opened_at,w.expires_at,w.ended_at
    `);
    if (!row) throw new Error("No matching hub-owned short-work-only window");
    return row;
  });
}

/** Scheduling checks are independent of process role and cannot be disabled by
 * a caller omitting an option. No locks are held during candidate scans. */
export async function activeRegisteredShortWorkOnly(db: DB, solverId: string) {
  const [row] = await db.execute(sql`
    SELECT id,plan,plan_sha256,expires_at FROM registered_short_work_only_windows
    WHERE solver_id=${solverId}::uuid AND ended_at IS NULL AND expires_at>clock_timestamp()
  `);
  if (!row) return null;
  const plan = row.plan as RegisteredShortWorkOnlyPlan;
  if (!plan || plan.version !== 1 || plan.policy !== REGISTERED_SHORT_WORK_ONLY_POLICY
      || plan.solverId !== solverId || plan.maxCases !== SHORT_WORK_ONLY_MAX_CASES
      || plan.maxActiveSeconds !== SHORT_WORK_ONLY_MAX_SECONDS
      || plan.expiresAt !== new Date(row.expires_at as Date | string).toISOString()
      || analysisContentHash(plan) !== row.plan_sha256)
    throw new RegisteredShortWorkOnlyWait("The registered short-work-only policy binding is invalid");
  return { id: String(row.id), plan };
}

/** Use the claimant's real eligibility predicates for EVERY remaining member.
 * Blocked siblings remain in the group and fail eligibility without mutation.
 * Five indexed members suffice to reject an oversized group without truncating
 * its dispatch. The inner unit alias deliberately applies the same guards to
 * each sibling; the captured recipe belongs to the outer candidate. */
export function registeredShortWorkOnlyCandidateSql(input: {
  eligibleUnit: SQL;
  recipe: SQL;
  budget: SQL;
  recoveryParent: SQL;
  allowClaimed: SQL;
  maximumCases: number;
}) {
  return sql`work.stage=2 AND EXISTS (SELECT FROM polar_analysis_targets bounded_target
      WHERE bounded_target.id=work.target_id AND bounded_target.mach>=0 AND bounded_target.mach<1)
    AND EXISTS (SELECT FROM (SELECT ${input.recipe} AS value) original_recipe WHERE (
      SELECT count(*) BETWEEN 1 AND ${input.maximumCases}
        AND bool_and(coalesce(${input.budget}-unit.active_seconds>0
          AND ${input.budget}-unit.active_seconds<=${SHORT_WORK_ONLY_MAX_SECONDS}
          AND ${input.recipe}=original_recipe.value AND ${input.recoveryParent} IS NULL
          AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id
            AND extension.state IN ('pending','claimed','consumed'))
          AND ((unit.state='pending' AND ${input.eligibleUnit}) OR (${input.allowClaimed})),false))
        AND sum(${input.budget}-unit.active_seconds)<=${SHORT_WORK_ONLY_MAX_SECONDS}
      FROM (SELECT member.* FROM progressive_cfd_units member
        WHERE member.work_id=work.id AND member.state IN ('pending','leased','blocked')
        LIMIT ${SHORT_WORK_ONLY_MAX_CASES + 1}) unit
    ))`;
}

/** Called under the ordinary solver owner lock, immediately before a NEW
 * dispatch is inserted. Existing assignments bypass this restriction on replay. */
export async function assertRegisteredShortWorkOnlyDispatch(db: DB, envelope: ProgressiveRemoteExecutionEnvelope) {
  const active = await activeRegisteredShortWorkOnly(db, envelope.solverId);
  if (!active) return;
  const { scope, request } = envelope;
  const total = scope.units.reduce((sum, unit) => sum + unit.activeBudgetSeconds, 0);
  if (scope.stage !== 2 || scope.continuation || request.continue_from
      || scope.units.length < 1 || scope.units.length > SHORT_WORK_ONLY_MAX_CASES
      || !Number.isFinite(total) || total > SHORT_WORK_ONLY_MAX_SECONDS
      || scope.units.some(unit => !Number.isFinite(unit.activeBudgetSeconds) || unit.activeBudgetSeconds <= 0))
    throw new RegisteredShortWorkOnlyWait("Short-work-only mode admits only complete subsonic FAST groups with at most 3600 remaining active seconds");
  const [registration] = await db.execute(sql`
    SELECT id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid
      AND instance_id=${active.plan.workerInstanceId} AND credential_version=${active.plan.credentialVersion}
      AND build_version IS NOT DISTINCT FROM ${active.plan.workerBuild}::text
      AND NOT EXISTS (SELECT FROM registered_short_work_windows preference
        WHERE preference.solver_id=${envelope.solverId}::uuid AND preference.ended_at IS NULL AND preference.expires_at>clock_timestamp())
  `);
  const group = await db.execute(sql`
    SELECT unit.id,unit.aoa_deg,unit.state,unit.lease_token,unit.lease_until>clock_timestamp() AS live,
      target.mach,${progressiveCfdEffectiveBudgetSql(sql`unit`)}-unit.active_seconds AS seconds,
      EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id
        AND extension.state IN ('pending','claimed','consumed')) AS continuation,
      (SELECT parent_job_id FROM progressive_cfd_recovery_plans WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1) AS parent_id
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    WHERE work.generation_id=${scope.generationId}::uuid AND work.target_id=${scope.targetId}
      AND work.stage=2 AND unit.state IN ('pending','leased','blocked')
    ORDER BY unit.id LIMIT ${SHORT_WORK_ONLY_MAX_CASES + 1}
  `);
  if (!registration || group.length !== scope.units.length || group.some(row => {
    const owned = scope.units.find(unit => unit.unitId === row.id);
    return !owned || row.state !== "leased" || !row.live || row.lease_token !== owned.token
      || Number(row.aoa_deg) !== owned.alpha || row.mach == null || !Number.isFinite(Number(row.mach))
      || Number(row.mach) < 0 || Number(row.mach) >= 1 || row.continuation || row.parent_id != null
      || Number(row.seconds) !== owned.activeBudgetSeconds;
  })) throw new RegisteredShortWorkOnlyWait("Short-work-only mode requires the unchanged whole eligible FAST group and registered owner");
}
