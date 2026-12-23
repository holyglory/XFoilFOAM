import { usesFastWake } from "../../engine-client/src/fast-wake";
import { FIRST_WAKE_POLICY } from "./progressive-first-wake";
import { assertFirstWakeOpening } from "./progressive-first-wake-policy";
import { assertPaidWakeOpening, paidWakePolicySql, paidWakeSpentSql, PAID_WAKE_SUCCESSOR, PAID_WAKE_SUCCESSOR_LIMIT } from "./progressive-fast-wake-history";
import { randomUUID } from "node:crypto";
import { usesFastFiniteD, usesFastGasSelector } from "../../engine-client/src/fast-rho-tail";
import { eq, sql, type SQL } from "drizzle-orm";
import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import type { ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import {
  REGISTERED_FAST_PILOT, fastPilotBinding, fastPilotDrained, fastPilotDrainProbes, fastPilotFenceSql, matchesFastPilotDispatch,
  type FastPilotReviews, type FastPilotBinding,
} from "./registered-fast-pilot";
import { checkUnopenedRhoCohort, isRhoCohortPolicy, REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT } from "./progressive-fast-rho-cohort";
import { observedProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";
import { registeredRemoteSolvers } from "./schema";
import { progressiveSolverOwnerLock } from "./progressive-solver-lock";
import { normalizeProgressiveMaterialDomainRecoveryRecipeSql } from "./progressive-cfd-numerical-recovery";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import {
  REGISTERED_STEADY_MAINTENANCE, STEADY_MAINTENANCE_WINDOW_SECONDS,
  matchesSteadyMaintenanceDispatch, steadyMaintenanceBinding, type SteadyMaintenanceBinding,
} from "./registered-steady-maintenance";

export const REGISTERED_SHORT_WORK_ONLY_POLICY = "subsonic-fast-whole-group-v1";
export const REGISTERED_SHORT_WORK_ONLY_TARGETED_POLICY = "subsonic-fast-targeted-only-v1";
export const REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY = "subsonic-fast-targeted-rho-only-v1";
export const SHORT_WORK_ONLY_MAX_SECONDS = 3600;
export const SHORT_WORK_ONLY_MAX_CASES = 4;
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export class RegisteredShortWorkOnlyWait extends Error {}

export interface RegisteredShortWorkOnlyPlan {
  version: 1;
  policy: typeof REGISTERED_SHORT_WORK_ONLY_POLICY | typeof REGISTERED_SHORT_WORK_ONLY_TARGETED_POLICY
    | typeof REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY;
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

export function isRegisteredShortWorkOnlyTargetedPolicy(
  policy: string,
): policy is typeof REGISTERED_SHORT_WORK_ONLY_TARGETED_POLICY | typeof REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY {
  return policy === REGISTERED_SHORT_WORK_ONLY_TARGETED_POLICY || policy === REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY;
}

function shortWorkOnlyPolicy(policy: string = REGISTERED_SHORT_WORK_ONLY_POLICY): RegisteredShortWorkOnlyPlan["policy"] {
  if (policy !== REGISTERED_SHORT_WORK_ONLY_POLICY && !isRegisteredShortWorkOnlyTargetedPolicy(policy))
    throw new Error("Unknown registered short-work-only policy");
  return policy;
}

function windowPolicy(policy?: string) {
  return policy === FIRST_WAKE_POLICY || policy === REGISTERED_STEADY_MAINTENANCE || policy === REGISTERED_FAST_PILOT ||
    isRhoCohortPolicy(policy) ? policy : shortWorkOnlyPolicy(policy);
}

/** Read-only policy preview, not a reservation or a claim that work is eligible. */
export async function previewRegisteredShortWorkOnly(
  db: DB, solverId: string, until: Date, policy?: string, reviews?: FastPilotReviews,
) {
  hubOperator();
  const selectedPolicy = windowPolicy(policy);
  solverId = solverIdentity(solverId);
  if (!Number.isFinite(until.getTime())) throw new Error("An absolute expiry is required");
  if (selectedPolicy === FIRST_WAKE_POLICY || selectedPolicy === REGISTERED_FAST_PILOT || isRhoCohortPolicy(selectedPolicy)) {
    const binding = reviews && await fastPilotBinding(db,solverId,until,reviews);
    if (!binding || binding.plan.policy!==selectedPolicy ||
        (binding.plan.version===4 && binding.fastRhoTailVersion!==1) ||
        (binding.plan.version===6 && binding.fastFiniteDVersion!==1) ||
        (binding.plan.version===5 && binding.fastRhoTailV2Version!==2) ||
        (binding.plan.version===7 && binding.fastWakeVersion!==1) ||
        (binding.plan.wakeReviewSha256 && binding.fastWakeVersion!==1) ||
        (binding.plan.rhoReviewSha256 && binding.fastRhoTailVersion!==1) ||
        (binding.plan.gasReviewSha256 && binding.fastGasSelectorVersion!==1) ||
        (binding.plan.gasV2ReviewSha256 && binding.fastGasSelectorV2Version!==2))
      throw new Error("Dedicated FAST requires matching active reviews, a paused campaign and a current capable worker");
    if (binding.plan.version===3 && binding.plan.wakeReviewSha256)
      await assertPaidWakeOpening(db,binding.plan.wakeReviewSha256,solverId,binding.plan.epochId,binding.plan.wakeUnitIds);
    if (binding.plan.version===7) await assertFirstWakeOpening(db,binding.plan.firstWakeReviewSha256,solverId,until);
    else if (binding.plan.version!==3) await checkUnopenedRhoCohort(db,binding.plan.cohortReviewSha256,solverId,until);
    const prior = await registeredShortWorkOnlyStatus(db,solverId);
    if (prior?.current || prior?.pilot_hold || !await fastPilotDrained(db,solverId))
      throw new Error("Dedicated FAST requires an idle registered solver with no outstanding window, promise or unstopped assignment");
    return { plan:binding.plan,planSha256:analysisContentHash(binding.plan) };
  }
  if (reviews) throw new Error("Review hashes require dedicated FAST mode");
  if (selectedPolicy === REGISTERED_STEADY_MAINTENANCE) {
    const binding = await steadyMaintenanceBinding(db, solverId, until);
    if (!binding) throw new Error("Steady maintenance requires a current authenticated worker, no competing preference and expiry within 24 hours");
    if ((await registeredShortWorkOnlyStatus(db, solverId))?.current)
      throw new Error("The solver already has an active short-work-only mode");
    return { plan: binding.plan, planSha256: analysisContentHash(binding.plan) };
  }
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
    version: 1, policy: selectedPolicy, solverId,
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
      ended_at IS NULL AND expires_at>clock_timestamp() AS current,
      ended_at IS NULL AND coalesce(${fastPilotFenceSql},false) AS pilot_hold
    FROM registered_short_work_only_windows WHERE solver_id=${solverId}::uuid
    ORDER BY opened_at DESC,id LIMIT 1
  `);
  return row ?? null;
}

/** Pre-resume readback. The worker may already have mirrored the first
 * pilot, so revalidate the live binding independently of the pre-open idle sample. */
export async function verifyRegisteredFastPilot(
  db: DB, solverId: string, windowId: string, digest: string,
) {
  hubOperator();
  solverId = solverIdentity(solverId);
  if (!UUID.test(windowId) || !/^[a-f0-9]{64}$/.test(digest))
    throw new Error("An exact window UUID and preview SHA-256 are required");
  const active = await registeredWindowForNewClaim(db, solverId, true);
  const row = await registeredShortWorkOnlyStatus(db, solverId);
  if (!active || !("pilot" in active) || active.id !== windowId || row?.id !== windowId ||
      !row.current || !row.pilot_hold || row.plan_sha256 !== digest ||
      analysisContentHash(active.pilot.plan) !== digest ||
      (active.pilot.plan.version===4 && active.pilot.fastRhoTailVersion !== 1) ||
      (active.pilot.plan.version===6 && active.pilot.fastFiniteDVersion !== 1) ||
      (active.pilot.plan.version===5 && active.pilot.fastRhoTailV2Version !== 2) ||
      (active.pilot.plan.version===7 && active.pilot.fastWakeVersion !== 1) ||
      (active.pilot.plan.wakeReviewSha256 && active.pilot.fastWakeVersion !== 1) ||
      (active.pilot.plan.rhoReviewSha256 && active.pilot.fastRhoTailVersion !== 1) ||
      (active.pilot.plan.gasReviewSha256 && active.pilot.fastGasSelectorVersion !== 1) ||
      (active.pilot.plan.gasV2ReviewSha256 && active.pilot.fastGasSelectorV2Version !== 2))
    throw new Error("The reviewed dedicated FAST window is not current and bound");
  return row;
}

export async function enableRegisteredShortWorkOnly(
  db: DB, solverId: string, until: Date, digest: string, policy?: string, reviews?: FastPilotReviews,
) {
  hubOperator();
  const selectedPolicy = windowPolicy(policy);
  solverId = solverIdentity(solverId);
  const cohortPolicy = isRhoCohortPolicy(selectedPolicy);
  if ((selectedPolicy===FIRST_WAKE_POLICY || selectedPolicy===REGISTERED_FAST_PILOT || cohortPolicy)!==Boolean(reviews) ||
      cohortPolicy!==Boolean(reviews?.cohortReviewSha256) ||
      (selectedPolicy===FIRST_WAKE_POLICY)!==Boolean(reviews?.firstWakeReviewSha256))
    throw new Error("Dedicated FAST requires its exact policy and review hashes");
  if (!/^[a-f0-9]{64}$/.test(digest) || !Number.isFinite(until.getTime()))
    throw new Error("An exact preview digest and absolute expiry are required");
  const enable = () => db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='15s'`);
    // Same preference mutex as the one-shot operator. The solver lock also
    // serializes activation with every new exact dispatch binding.
    await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('short-work:' || ${solverId}::text,0))`);
    await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid ${progressiveSolverOwnerLock}`);
    const [replay] = await tx.execute(sql`
      SELECT id,solver_id,plan,plan_sha256,opened_at,expires_at,ended_at,
        ended_at IS NULL AND expires_at>clock_timestamp() AS current,
        ended_at IS NULL AND coalesce(${fastPilotFenceSql},false) AS pilot_hold
      FROM registered_short_work_only_windows WHERE solver_id=${solverId}::uuid AND plan_sha256=${digest}
    `);
    if (replay && (replay.plan as { policy?: unknown })?.policy !== selectedPolicy)
      throw new Error("The short-work-only preview changed: policy mismatch");
    if ((selectedPolicy===FIRST_WAKE_POLICY || selectedPolicy===REGISTERED_FAST_PILOT || cohortPolicy) && replay) {
      const prior = replay.plan as FastPilotBinding["plan"];
      if (!reviews || (prior.version!==3 && prior.version!==7 ? prior.cohortReviewSha256 : undefined)!==reviews.cohortReviewSha256 ||
          (prior.version===7 ? prior.firstWakeReviewSha256 : undefined)!==reviews.firstWakeReviewSha256 ||
          prior.wakeReviewSha256!==(reviews.wakeReviewSha256 ?? null) ||
          prior.rhoReviewSha256!==(reviews.rhoReviewSha256 ?? null) ||
          (prior.gasReviewSha256 ?? null)!==(reviews.gasReviewSha256 ?? null) ||
          (prior.gasV2ReviewSha256 ?? null)!==(reviews.gasV2ReviewSha256 ?? null) || analysisContentHash(prior)!==digest ||
          prior.expiresAt!==until.toISOString() || prior.solverId!==solverId)
        throw new Error("Dedicated FAST preview changed");
    }
    if (replay && new Date(replay.expires_at as Date | string).getTime() === until.getTime()) {
      if (selectedPolicy === REGISTERED_STEADY_MAINTENANCE && replay.current
          && (await registeredWindowForNewClaim(tx, solverId))?.id !== replay.id)
        throw new Error("The steady maintenance preview changed");
      return replay;
    }
    // A replay never extends, reopens or replaces an ended/expired window.
    const prior = await registeredShortWorkOnlyStatus(tx, solverId);
    if (prior?.current || prior?.pilot_hold) throw new Error("The solver already has an active short-work-only mode");
    // Serialize the second approval with disable, planner invalidation and
    // campaign edits. Never wait for these locks while owning the solver.
    if (reviews?.firstWakeReviewSha256) {
      const locks=await tx.execute(sql`SELECT u.id FROM progressive_first_wake_policies p
        JOIN progressive_first_wake_grants g USING(review_sha256)
        JOIN progressive_generations gen ON gen.id=p.generation_id JOIN sim_campaigns c ON c.id=gen.campaign_id
        JOIN progressive_work w ON w.id=g.work_id JOIN progressive_cfd_units u ON u.id=g.unit_id
        JOIN progressive_fast_pass_targets page ON page.work_id=w.id
        WHERE p.review_sha256=${reviews.firstWakeReviewSha256} ORDER BY g.position
        LIMIT 48 FOR UPDATE OF p,c,gen,w,u,page NOWAIT`);
      if (!locks.length) throw Error("Missing first-attempt nominations");
    }
    if (reviews?.wakeReviewSha256) {
      // Serialize paid-history opening with disable and page invalidation.
      // No archive work or waiting for admission owners under the solver lock.
      await tx.execute(sql`SELECT u.id FROM progressive_fast_wake_policies p
        JOIN progressive_fast_wake_grants g USING(review_sha256)
        JOIN progressive_generations gen ON gen.id=p.generation_id
        JOIN sim_campaigns campaign ON campaign.id=gen.campaign_id
        JOIN progressive_cfd_units u ON u.id=g.unit_id
        JOIN progressive_work w ON w.id=u.work_id
        JOIN progressive_fast_pass_targets page ON page.work_id=w.id
        WHERE p.review_sha256=${reviews.wakeReviewSha256} AND ${paidWakePolicySql(sql`p`)}
        ORDER BY u.id LIMIT ${PAID_WAKE_SUCCESSOR_LIMIT} FOR UPDATE OF campaign,gen,w,u,page NOWAIT`);
    }
    if (cohortPolicy) {
      const locks = await tx.execute(sql`
        SELECT m.position FROM progressive_fast_rho_cohorts c
        JOIN progressive_generations g ON g.id=c.generation_id JOIN sim_campaigns campaign ON campaign.id=g.campaign_id
        JOIN progressive_fast_rho_cohort_members m USING(review_sha256)
        JOIN progressive_work w ON w.id=m.work_id JOIN progressive_cfd_units u ON u.id=m.unit_id
        JOIN progressive_fast_pass_targets page ON page.work_id=m.work_id
        WHERE c.solver_id=${solverId}::uuid AND c.review_sha256=${reviews!.cohortReviewSha256!}
          AND c.header->>'policy'=${selectedPolicy}
        ORDER BY m.position LIMIT 96 FOR UPDATE OF campaign,g,w,u,page NOWAIT`);
      if (!locks.length) throw Error("Missing cohort nominations");
    }
    const preview = await previewRegisteredShortWorkOnly(tx, solverId, until, selectedPolicy, reviews);
    if (preview.planSha256 !== digest) throw new Error("The short-work-only preview changed");
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET ended_at=clock_timestamp()
      WHERE solver_id=${solverId}::uuid AND ended_at IS NULL AND expires_at<=clock_timestamp()
        AND NOT coalesce(${fastPilotFenceSql},false)`);
    await tx.execute(sql`
      INSERT INTO registered_short_work_only_windows(id,solver_id,plan,plan_sha256,expires_at)
      VALUES(${randomUUID()}::uuid,${solverId}::uuid,${JSON.stringify(preview.plan)}::jsonb,${digest},${until.toISOString()}::timestamptz)
    `);
    return registeredShortWorkOnlyStatus(tx, solverId);
  });
  if (selectedPolicy !== FIRST_WAKE_POLICY || !reviews?.firstWakeReviewSha256) return enable();
  const { withFirstWakeDiagnostics } = await import("./progressive-first-wake-diagnostic");
  return withFirstWakeDiagnostics(db, solverId, { child: reviews.firstWakeReviewSha256 }, enable);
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
    const activeFirst=await activeRegisteredShortWorkOnly(tx,solverId,true);
    if (activeFirst?.id===windowId && activeFirst.plan.version===7) {
      const [worker]=await tx.select().from(registeredRemoteSolvers).where(eq(registeredRemoteSolvers.id,solverId));
      const [closed]=await tx.execute(sql`SELECT FROM progressive_first_wake_disables d
        JOIN registered_remote_solvers s ON s.id=${solverId}::uuid
        WHERE d.review_sha256=${activeFirst.plan.firstWakeReviewSha256}
          AND s.last_heartbeat_at>=d.disabled_at AND (s.metadata->>'fastPilotDrainedAt')::timestamptz>=d.disabled_at
          AND NOT EXISTS (SELECT FROM progressive_first_wake_grants g JOIN progressive_first_wake_claims c USING(unit_id)
            JOIN progressive_cfd_attempts a ON a.token=c.attempt_token
            WHERE g.review_sha256=d.review_sha256 AND (a.outcome='running' OR a.finished_at IS NULL))`);
      const probes=closed && worker && await fastPilotDrainProbes(tx,activeFirst.plan,worker,worker.metadata);
      if (!probes?.wake || observedProgressiveRemoteCapabilities(worker.metadata,new Date())?.fastWakeVersion!==1 ||
          !await fastPilotDrained(tx,solverId)) throw Error("Disable the first-attempt list and verify a fresh disabled worker drain before closing");
    }
    const [successor] = await tx.execute(sql`
      SELECT p.review_sha256 FROM registered_short_work_only_windows w
      JOIN progressive_fast_wake_policies p ON p.review_sha256=w.plan->>'wakeReviewSha256'
      WHERE w.id=${windowId}::uuid AND w.solver_id=${solverId}::uuid AND w.ended_at IS NULL
        AND p.review#>>'{scope,history}'=${PAID_WAKE_SUCCESSOR} FOR UPDATE OF w`);
    if (successor) {
      // Observation must remain possible after automatic withdrawal or expiry.
      // Never use the observation binding as a substitute for admission.
      const active = await activeRegisteredShortWorkOnly(tx,solverId,true);
      if (active?.id!==windowId || active.plan.version!==3 || active.plan.wakeReviewSha256!==successor.review_sha256)
        throw Error("Invalid paid wake successor window");
      const [worker] = await tx.select().from(registeredRemoteSolvers).where(eq(registeredRemoteSolvers.id,solverId));
      const [closed] = await tx.execute(sql`
        SELECT FROM progressive_fast_wake_disables d JOIN registered_remote_solvers s ON s.id=${solverId}::uuid
        WHERE d.review_sha256=${successor.review_sha256} AND s.last_heartbeat_at>=d.disabled_at
          AND (s.metadata->>'fastPilotDrainedAt')::timestamptz>=d.disabled_at
          AND NOT EXISTS (SELECT FROM progressive_fast_wake_grants g JOIN progressive_fast_wake_claims c USING(unit_id)
            JOIN progressive_cfd_attempts a ON a.token=c.attempt_token
            WHERE g.review_sha256=d.review_sha256 AND (a.outcome='running' OR a.finished_at IS NULL))`);
      const probes = closed && worker && await fastPilotDrainProbes(tx,active.plan,worker,worker.metadata);
      if (!probes?.wake || observedProgressiveRemoteCapabilities(worker.metadata,new Date())?.fastWakeVersion!==1 ||
          !await fastPilotDrained(tx,solverId))
        throw Error("Disable the wake successor and verify a fresh disabled worker drain before ending the window");
      // An adverse settlement disables admission atomically. Retire any
      // unspent stale nominations on close without locking other works in
      // the settlement transaction or disturbing later planner refreshes.
      await tx.execute(sql`UPDATE progressive_fast_pass_targets page SET dirty=true,ready_ids='{}'
        FROM progressive_fast_wake_grants gr JOIN progressive_cfd_units u ON u.id=gr.unit_id
        WHERE gr.review_sha256=${successor.review_sha256} AND page.work_id=u.work_id
          AND u.id=ANY(page.ready_ids)
          AND NOT EXISTS (SELECT FROM progressive_fast_wake_claims c WHERE c.unit_id=u.id)`);
    }
    const [cohort] = await tx.execute(sql`
      SELECT id FROM registered_short_work_only_windows WHERE id=${windowId}::uuid AND solver_id=${solverId}::uuid
        AND ended_at IS NULL AND (plan->>'version' IN ('4','5','6')
          OR plan->>'policy' IN (${REGISTERED_RHO_COHORT},${REGISTERED_RHO_COMPACT},${REGISTERED_FINITE_D})) FOR UPDATE`);
    if (cohort) {
      const active = await activeRegisteredShortWorkOnly(tx,solverId,true);
      if (active?.id!==windowId || (active.plan.version!==4 && active.plan.version!==5 && active.plan.version!==6)) throw Error("Invalid dedicated cohort");
      const [worker] = await tx.select().from(registeredRemoteSolvers).where(eq(registeredRemoteSolvers.id,solverId));
      const [closed] = await tx.execute(sql`
        SELECT 1 FROM progressive_fast_rho_cohort_disables disabled
        JOIN registered_remote_solvers s ON s.id=${solverId}::uuid
        WHERE disabled.review_sha256=${active.plan.cohortReviewSha256}
          AND s.last_heartbeat_at>=disabled.disabled_at
          AND (s.metadata->>'fastPilotDrainedAt')::timestamptz>=disabled.disabled_at
          AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_members m
            JOIN progressive_cfd_attempts a ON a.token=m.attempt_token
            WHERE m.review_sha256=disabled.review_sha256 AND (a.outcome='running' OR a.finished_at IS NULL))`);
      const caps = worker && observedProgressiveRemoteCapabilities(worker.metadata,new Date());
      const probes = closed && caps && await fastPilotDrainProbes(tx,active.plan,worker,worker.metadata);
      const drained = active.plan.version===6 ? caps?.fastFiniteDVersion===1 && probes?.finiteD
        : active.plan.version===5 ? caps?.fastRhoTailV2Version===2 && probes?.rhoV2
        : caps?.fastRhoTailVersion===1 && probes?.rho;
      if (!drained || !await fastPilotDrained(tx,solverId))
        throw Error("Disable the cohort and verify a fresh disabled worker drain before ending the window");
    }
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

/** The legacy claim route must still return an empty offer when a worker's
 * capabilities go stale. Presence of an active plan only fences that route. */
export async function activeRegisteredShortWorkOnly(db: DB, solverId: string, pilotOnly = false) {
  const [row] = await db.execute(sql`
    SELECT id,plan,plan_sha256,expires_at,
      expires_at<=opened_at+${STEADY_MAINTENANCE_WINDOW_SECONDS}*interval '1 second'
        AND expires_at=date_trunc('milliseconds',expires_at) AND opened_at<=clock_timestamp() AS maintenance_deadline
    FROM registered_short_work_only_windows
    WHERE solver_id=${solverId}::uuid AND ended_at IS NULL
      AND (${fastPilotFenceSql} ${pilotOnly ? sql`` : sql`OR expires_at>clock_timestamp()`})
  `);
  if (!row) return null;
  if ([3,4,5,6,7].includes((row.plan as { version: number })?.version)) {
    const plan = row.plan as FastPilotBinding["plan"];
    const policy = plan.version===7 ? FIRST_WAKE_POLICY : plan.version===6 ? REGISTERED_FINITE_D : plan.version===5 ? REGISTERED_RHO_COMPACT : plan.version===4 ? REGISTERED_RHO_COHORT : REGISTERED_FAST_PILOT;
    if (!row.maintenance_deadline || plan.policy!==policy ||
        plan.solverId!==solverId ||
        plan.expiresAt!==new Date(row.expires_at as Date | string).toISOString() || analysisContentHash(plan)!==row.plan_sha256)
      throw new RegisteredShortWorkOnlyWait("Invalid dedicated FAST window");
    return {id:String(row.id),plan};
  }
  if ((row.plan as { version?: unknown })?.version === 2) {
    const plan = row.plan as SteadyMaintenanceBinding["plan"];
    if (!row.maintenance_deadline || plan.policy !== REGISTERED_STEADY_MAINTENANCE || plan.solverId !== solverId
        || plan.expiresAt !== new Date(row.expires_at as Date | string).toISOString()
        || analysisContentHash(plan) !== row.plan_sha256)
      throw new RegisteredShortWorkOnlyWait("Invalid steady maintenance window");
    return { id: String(row.id), plan };
  }
  const plan = row.plan as RegisteredShortWorkOnlyPlan;
  if (!plan || plan.version !== 1
      || (plan.policy !== REGISTERED_SHORT_WORK_ONLY_POLICY && !isRegisteredShortWorkOnlyTargetedPolicy(plan.policy))
      || plan.solverId !== solverId || plan.maxCases !== SHORT_WORK_ONLY_MAX_CASES
      || plan.maxActiveSeconds !== SHORT_WORK_ONLY_MAX_SECONDS
      || plan.expiresAt !== new Date(row.expires_at as Date | string).toISOString()
      || analysisContentHash(plan) !== row.plan_sha256)
    throw new RegisteredShortWorkOnlyWait("The registered short-work-only policy binding is invalid");
  return { id: String(row.id), plan };
}

/** Rebuild all signed fields at discovery, fill and binding. A stale worker
 * cannot claim progressive work or fall back to a legacy assignment. */
export async function registeredWindowForNewClaim(db: DB, solverId: string, pilotOnly = false): Promise<
  | { id: string; pilot: FastPilotBinding }
  | { id: string; plan: RegisteredShortWorkOnlyPlan }
  | ({ id: string } & SteadyMaintenanceBinding)
  | null
> {
  const active = await activeRegisteredShortWorkOnly(db, solverId, pilotOnly);
  if (!active) return null;
  if (active.plan.version===3 || active.plan.version===4 || active.plan.version===5 || active.plan.version===6 || active.plan.version===7) {
    const pilot = await fastPilotBinding(db,solverId,new Date(active.plan.expiresAt),active.plan);
    if (!pilot || analysisContentHash(pilot.plan)!==analysisContentHash(active.plan))
      throw new RegisteredShortWorkOnlyWait("Dedicated FAST paused or unavailable. Ordinary work remains fenced");
    return { id:active.id,pilot };
  }
  if (active.plan.version === 1) return { id: active.id, plan: active.plan };
  const binding = await steadyMaintenanceBinding(db, solverId, new Date(active.plan.expiresAt));
  if (!binding || analysisContentHash(binding.plan) !== analysisContentHash(active.plan))
    throw new RegisteredShortWorkOnlyWait("Steady maintenance requires the unchanged policy and fresh registered worker binding");
  return { id: active.id, ...binding };
}

/** Include an exhausted targeted sibling so it cannot disappear from a batch.
 * Completed evidence and terminal ordinary work are not remaining recovery work. */
function targetedRemainingSql(alias: string) {
  const unit = sql.identifier(alias);
  return sql`(${unit}.state IN ('pending','leased','blocked') OR (${unit}.state='gap' AND EXISTS (
    SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id=${unit}.id
      AND recovery.scope='targeted' AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans successor
        WHERE successor.unit_id=recovery.unit_id AND successor.ordinal>recovery.ordinal))))`;
}

/** Extra restrictions only: the claimant still applies its original attempt,
 * history, capability, budget, campaign and stage gates to every pending unit. */
function targetedRecoveryReadySql(recipe: SQL, solverId: string, policy: RegisteredShortWorkOnlyPlan["policy"]) {
  return sql`unit.attempts BETWEEN 1 AND CASE WHEN unit.state='leased' THEN 4 ELSE 3 END
    ${policy === REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY
      ? sql`AND (${recipe})->'selection'->>'solver'='rhoPimpleFoam'` : sql``}
    AND (unit.retry_after IS NULL OR unit.retry_after<=clock_timestamp())
    AND EXISTS (
      SELECT FROM progressive_cfd_recovery_plans recovery
      JOIN progressive_cfd_attempts parent_attempt ON parent_attempt.token=recovery.parent_attempt_token
        AND parent_attempt.unit_id=unit.id AND parent_attempt.sim_job_id=recovery.parent_job_id
        AND parent_attempt.outcome<>'running'
      JOIN progressive_cfd_evidence diagnostic ON diagnostic.attempt_token=parent_attempt.token
        AND diagnostic.result_attempt_id=recovery.diagnostic_attempt_id
        AND diagnostic.evidence_signature=recovery.diagnostic_signature
      JOIN sim_jobs parent ON parent.id=recovery.parent_job_id AND parent.status IN ('done','failed','cancelled')
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=parent.id AND stopped.engine_job_id=parent.engine_job_id
      JOIN progressive_remote_dispatches owner ON owner.sim_job_id=parent.id AND owner.solver_id=${solverId}::uuid
      WHERE recovery.unit_id=unit.id AND recovery.scope='targeted'
        AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans successor
          WHERE successor.unit_id=recovery.unit_id AND successor.ordinal>recovery.ordinal)
        AND ${normalizeProgressiveMaterialDomainRecoveryRecipeSql(sql`recovery.recipe`)}=${recipe}
        AND ((unit.state='pending' AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL)
          OR (unit.state='leased' AND unit.lease_until>clock_timestamp() AND EXISTS (
            SELECT FROM progressive_cfd_recovery_claims claim JOIN progressive_cfd_attempts attempt ON attempt.token=claim.attempt_token
            WHERE claim.recovery_plan_id=recovery.id AND claim.attempt_token=unit.lease_token
              AND attempt.unit_id=unit.id AND attempt.owner=unit.lease_owner AND attempt.outcome='running')))
    ) AND (SELECT count(*)=unit.attempts AND bool_and(coalesce(
        history.outcome<>'running' OR (unit.state='leased' AND history.token=unit.lease_token), false))
      FROM (SELECT token,outcome FROM progressive_cfd_attempts WHERE unit_id=unit.id LIMIT 5) history)`;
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
  policy?: string;
  solverId?: string;
  /** Older workers cannot execute unequal per-case allocations in one batch. */
  requireUniformBudget?: boolean;
}) {
  const policy = shortWorkOnlyPolicy(input.policy);
  if (isRegisteredShortWorkOnlyTargetedPolicy(policy)) {
    if (!input.solverId || !UUID.test(input.solverId))
      throw new Error("Targeted short-work-only admission requires the exact registered solver");
    return sql`work.stage=2 AND ${effectiveProgressiveStageSql()}=2
      AND EXISTS (SELECT FROM polar_analysis_targets bounded_target
        WHERE bounded_target.id=work.target_id AND bounded_target.mach>=0 AND bounded_target.mach<1)
      AND EXISTS (SELECT FROM (SELECT ${input.recipe} AS value, ${input.recoveryParent} AS parent_id,
        ${input.budget}-unit.active_seconds AS seconds) original_recipe WHERE (
        SELECT count(*) BETWEEN 1 AND ${Math.min(input.maximumCases, SHORT_WORK_ONLY_MAX_CASES)}
          AND bool_and(coalesce(${input.budget}-unit.active_seconds>0
            AND ${input.budget}-unit.active_seconds<=${PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds}
            AND ${input.recipe}=original_recipe.value AND ${input.recoveryParent}=original_recipe.parent_id
            ${input.requireUniformBudget ? sql`AND ${input.budget}-unit.active_seconds=original_recipe.seconds` : sql``}
            AND ${targetedRecoveryReadySql(input.recipe, input.solverId, policy)}
            AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id
              AND extension.state IN ('pending','claimed','consumed'))
            AND ((unit.state='pending' AND ${input.eligibleUnit}) OR (${input.allowClaimed})),false))
          AND sum(${input.budget}-unit.active_seconds)<=${SHORT_WORK_ONLY_MAX_SECONDS}
        FROM (SELECT member.* FROM progressive_cfd_units member
          WHERE member.work_id=work.id AND ${targetedRemainingSql("member")}
          LIMIT ${SHORT_WORK_ONLY_MAX_CASES + 1}) unit
      ))`;
  }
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
export async function assertRegisteredShortWorkOnlyDispatch(
  db: DB, envelope: ProgressiveRemoteExecutionEnvelope, steadyMaintenanceWindowId?: string,
  pilotWindowId?: unknown, pilotOnly = false,
) {
  const active = await registeredWindowForNewClaim(db, envelope.solverId, pilotOnly && !envelope.fastRhoRollout);
  if (envelope.fastRhoRollout) {
    if (active || steadyMaintenanceWindowId!==undefined || pilotWindowId!==undefined ||
        envelope.request.solver?.fast_rho_tail_version!==2)
      throw new RegisteredShortWorkOnlyWait("Ordinary compact FAST excludes every restricted window");
    const {ordinaryCompactDeadline} = await import("./progressive-fast-rho-rollout");
    const deadline = await ordinaryCompactDeadline(db,envelope);
    if (deadline===null) throw new RegisteredShortWorkOnlyWait("Ordinary compact FAST approval or worker changed");
    return deadline;
  }
  if (active && "pilot" in active) {
    if (steadyMaintenanceWindowId !== undefined || pilotWindowId!==active.id ||
        !await matchesFastPilotDispatch(db,envelope,active.pilot))
      throw new RegisteredShortWorkOnlyWait("Only an exact dedicated FAST grant can start on this solver");
    return Date.parse(active.pilot.plan.expiresAt);
  }
  if (usesFastWake(envelope.request)) {
    const [claimed] = await db.execute(sql`SELECT 1 WHERE ${paidWakeSpentSql(sql`${envelope.scope.units[0].unitId}::uuid`)}`);
    if (claimed) throw new RegisteredShortWorkOnlyWait("Paid-history FAST requires its dedicated V3 window");
  }
  if (pilotWindowId!==undefined || usesFastFiniteD(envelope.request) || usesFastGasSelector(envelope.request) ||
      envelope.request.solver?.fast_rho_tail_version===2)
    throw new RegisteredShortWorkOnlyWait("Dedicated FAST window is no longer open");
  if (steadyMaintenanceWindowId !== undefined && (active?.id !== steadyMaintenanceWindowId || active.plan.version !== 2))
    throw new RegisteredShortWorkOnlyWait("Steady maintenance changed before assignment");
  if (!active) return;
  if ("capabilities" in active) {
    if (steadyMaintenanceWindowId !== active.id || !await matchesSteadyMaintenanceDispatch(db, envelope, active, active.id))
      throw new RegisteredShortWorkOnlyWait("Steady maintenance requires fresh ordinary subsonic steady cases and the exact registered execution");
    return;
  }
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
  if (isRegisteredShortWorkOnlyTargetedPolicy(active.plan.policy)) {
    if (active.plan.policy === REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY
        && request.solver?.flow_solver_family !== "rhoPimpleFoam")
      throw new RegisteredShortWorkOnlyWait("Rho-only targeted short-work-only mode requires rhoPimpleFoam");
    await assertTargetedShortWorkOnlyDispatch(db, envelope, Boolean(registration), active.plan.policy);
    return;
  }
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

/** The binder holds the solver, campaign, work and unit locks before this read.
 * Its solver lock also serializes policy activation. Never trust a claim's old
 * plan alone: compare it with the latest plan and the sealed execution recipe. */
async function assertTargetedShortWorkOnlyDispatch(
  db: DB, envelope: ProgressiveRemoteExecutionEnvelope, registrationMatches: boolean,
  policy: RegisteredShortWorkOnlyPlan["policy"],
) {
  const { scope } = envelope;
  const recipe = sql`(SELECT ${normalizeProgressiveMaterialDomainRecoveryRecipeSql(sql`recovery.recipe`)}
    FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id=unit.id ORDER BY recovery.ordinal DESC LIMIT 1)`;
  const group = await db.execute(sql`
    SELECT unit.id,unit.aoa_deg,unit.state,unit.lease_token,unit.lease_until>clock_timestamp() AS live,
      target.mach,${progressiveCfdEffectiveBudgetSql(sql`unit`)}-unit.active_seconds AS seconds,
      (${targetedRecoveryReadySql(recipe, envelope.solverId, policy)}) AS ready,
      EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id
        AND extension.state IN ('pending','claimed','consumed')) AS continuation,
      (SELECT parent_job_id FROM progressive_cfd_recovery_plans WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1) AS parent_id,
      EXISTS (SELECT FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_execution_recipes execution ON execution.id=attempt.execution_recipe_id
        JOIN progressive_generation_targets source ON source.generation_id=work.generation_id AND source.target_id=work.target_id
        JOIN sim_jobs child ON child.id=attempt.sim_job_id
        JOIN progressive_cfd_recovery_claims claim ON claim.attempt_token=attempt.token
        JOIN progressive_cfd_recovery_plans claimed_plan ON claimed_plan.id=claim.recovery_plan_id AND claimed_plan.unit_id=unit.id
        WHERE attempt.token=unit.lease_token AND attempt.unit_id=unit.id AND attempt.owner=unit.lease_owner
          AND attempt.outcome='running' AND attempt.sim_job_id=${scope.executionId}::uuid
          AND execution.id=${scope.recipeId} AND execution.source_revision_id=source.revision_id
          AND execution.recipe=${recipe} AND child.parent_job_id=claimed_plan.parent_job_id
          AND claimed_plan.id=(SELECT id FROM progressive_cfd_recovery_plans WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1)) AS current_claim
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    WHERE work.generation_id=${scope.generationId}::uuid AND work.target_id=${scope.targetId}
      AND work.stage=2 AND ${effectiveProgressiveStageSql()}=2 AND ${targetedRemainingSql("unit")}
    ORDER BY unit.id LIMIT ${SHORT_WORK_ONLY_MAX_CASES + 1}
  `);
  const parent = group[0]?.parent_id;
  if (!registrationMatches || !parent || group.length !== scope.units.length || group.some(row => {
    const owned = scope.units.find(unit => unit.unitId === row.id);
    return !owned || row.state !== "leased" || !row.live || row.lease_token !== owned.token
      || Number(row.aoa_deg) !== owned.alpha || row.mach == null || !Number.isFinite(Number(row.mach))
      || Number(row.mach)<0 || Number(row.mach)>=1 || row.continuation || row.parent_id !== parent
      || row.ready !== true || row.current_claim !== true
      || Number(row.seconds) > PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds
      || Number(row.seconds) !== owned.activeBudgetSeconds;
  })) throw new RegisteredShortWorkOnlyWait("Targeted short-work-only mode requires the unchanged whole ready targeted FAST recovery group and registered parent owner");
}
