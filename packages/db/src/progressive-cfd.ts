import { randomUUID } from "node:crypto";
import { FAST_FINITE_D_RECIPE, gasSelectorRecipeVersion, rhoTailRecipeVersion, rhoPilot, type RhoPilotKind, RHO_TAIL_LIMIT, rhoTailOffersSql } from "./progressive-fast-rho-tail";
import { paidWakeHasRoom, paidWakeOfferSql, paidWakePolicySql, paidWakeSpentSql } from "./progressive-fast-wake-history";
import { fastWakeCandidateSql, fastWakeHeadsSql, fastWakeRecipeSql, FAST_WAKE_MESHER } from "./progressive-fast-wake";
import { firstWakeFreshSql, firstWakeHasRoom } from "./progressive-first-wake";
import {
  effectiveProgressiveStageSql,
  progressiveFastTargetSettledSql,
  progressiveAdmissionFrontierSql,
  progressiveCfdAdmissionSql,
  progressiveCohortInitializedSql,
  progressiveCohortReadinessSql,
  progressiveInitialCoverageCompleteSql,
  progressiveExecutionPolicySql,
} from "./progressive-execution-policy";
import {
  fastPassAllowsUnitSql,
  fastPassFrontierSql,
  fastPassReadySourceSql,
} from "./progressive-fast-pass-admission";
import {
  initialFastAnchors,
  PRECISE_SOLVER_SELECTION_POLICY,
  PROGRESSIVE_COMPUTE_POLICY,
  selectProgressiveSolver,
  type ProgressiveSolverFamily,
} from "@aerodb/core";
import { sql, type SQL } from "drizzle-orm";
import {
  canonicalAnalysisJson,
  type AnalysisPhysical,
} from "./analysis-target";
import type { DB } from "./client";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { FIRST_COMPLETION_RETRY_ADMITTED } from "./progressive-completion-retry";
import { firstOrdinaryRecoveryDiversion, type SteadyVacancyPressure, type SteadyVacancyDiversion } from "./progressive-steady-vacancy";
import {
  currentLocalStepPolicySql,
  localStepRecipeSql,
} from "./campaign-local-step-policy";
import {
  progressiveCfdBoundedNoEvidenceRecoveryAvailableSql,
  progressiveCfdOrdinaryAttemptCountSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
  progressiveCfdCompletionRetryAvailableSql,
  progressiveCfdMaterialDomainRecoveryAvailableSql,
  progressiveCfdMaterialPlanAllowsAttemptSql,
  progressiveAvailableMaterialUnitIds,
  progressiveCfdPreciseVerificationAvailableSql,
} from "./progressive-attempt-budget";
import {
  progressiveCfdBudgetExtensionPendingSql,
  progressiveCfdEffectiveBudgetSql,
} from "./progressive-cfd-budget-extension";
import { normalizeProgressiveMaterialDomainRecoveryRecipeSql } from "./progressive-cfd-numerical-recovery";
import type { SealedPolarTarget } from "./progressive-campaigns";
import { progressiveCheckpointOwnerSql } from "./progressive-checkpoint-authority";
import {
  registeredWindowForNewClaim,
  registeredShortWorkOnlyCandidateSql,
  RegisteredShortWorkOnlyWait,
  isRegisteredShortWorkOnlyTargetedPolicy,
  SHORT_WORK_ONLY_MAX_CASES,
} from "./registered-short-work-only";
import {
  STEADY_MAINTENANCE_MAX_CASES, steadyMaintenanceCandidateSql, steadyMaintenanceHeadSql,
} from "./registered-steady-maintenance";

interface WorkScope {
  id: string;
  generation_id: string;
  target_id: string;
  stage: 2 | 3;
  angles: number[];
  recipes: SealedPolarTarget["recipes"];
  physical: AnalysisPhysical;
  prediction: {
    alpha: number[];
    coefficients: number[][];
    compressibility_diagnostics?: { critical_mach?: Array<number | null> };
  } | null;
}

export interface ProgressiveCfdLease {
  id: string;
  workId: string;
  generationId: string;
  campaignId: string;
  epochId: string;
  targetId: string;
  revisionId: string;
  stage: 2 | 3;
  alpha: number;
  token: string;
  owner: string;
  recipe: Record<string, unknown>;
  physical: AnalysisPhysical;
  remainingActiveSeconds: number;
  recoveryPlanId?: string | null;
  recoveryParentJobId?: string | null;
  localStepPolicyId?: string | null;
  /** Private scheduling receipt input; never part of a solver request. */
  steadyVacancyDiversion?: SteadyVacancyDiversion;
  /** Private admission identity, never included in the numerical request. */
  steadyMaintenanceWindowId?: string;
  /** Scheduling only. Every use rechecks the registered window and spent token. */
  fastPilot?: { windowId: string; solverId: string; finiteD?: import("./progressive-remote-execution").FastFiniteDRuntime };
  fastRhoRollout?: import("./progressive-remote-execution").FastRhoRolloutBinding;
  budgetExtension?: {
    id: string;
    sourceResultAttemptId: string;
    engineJobId: string;
    engineCaseSlug: string;
    extensionSeconds: number;
  } | null;
}

export const MAX_PRECISE_CFD_BATCH_UNITS = 8;

// A query-cost bound only; a prefix miss always runs the unrestricted selector.
export const PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE = 64;
// Registered workers can skip entire groups of retries owned by a different
// solver. Give the ordered index probes more room before ranking the full
// campaign. Each candidate still goes through the same eligibility and locks.
const REMOTE_CFD_CANDIDATE_PREFIX_SIZE = 512;
export const PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT = 64;
export const PROGRESSIVE_CFD_COMPLETION_EXACT_LIMIT = 3;
// Only the bounded completion probe uses this ceiling; ordinary claims retain
// their full fallback for larger grids.
const COMPLETION_GRID_LIMIT = 512;
interface PreciseCompletionCursor {
  version: 1;
  epochId: string;
  planRevisionId: string;
  lastCompletion: boolean;
  generationId: string | null;
  targetId: string | null;
}

function fittingSpareSteady(recipe: Record<string, unknown>, processes: unknown, slots: number): boolean {
  const family = (recipe.selection as { solver?: unknown } | undefined)?.solver;
  const ranks = processes ?? 1;
  return (family === "simpleFoam" || family === "rhoSimpleFoam") && recipe.timeCoordinate === undefined
    && typeof ranks === "number" && Number.isSafeInteger(ranks) && ranks > 0 && ranks <= slots;
}
export class ProgressiveCfdAdmissionBusy extends Error {}
const emptyRegisteredBatch = Symbol("empty registered campaign claim");

export function preciseProgressiveSolverSelection(
  selection: Record<string, unknown>,
  policy?: unknown,
): Record<string, unknown> {
  if (policy === PRECISE_SOLVER_SELECTION_POLICY) return { ...selection };
  if (policy !== undefined)
    throw new Error("Unknown precise solver selection policy");
  const family = selection.solver;
  if (family === "simpleFoam")
    return {
      ...selection,
      solver: "pimpleFoam",
      reason: "precise_transient_refinement",
    };
  if (family === "rhoSimpleFoam")
    return {
      ...selection,
      solver: "rhoPimpleFoam",
      reason: "precise_compressible_transient_refinement",
    };
  return { ...selection };
}

export function progressiveCfdBatchMaximum(stage: number): number {
  return stage === 3 ? MAX_PRECISE_CFD_BATCH_UNITS : 64;
}

export async function initializeProgressiveCfdWork(
  db: DB,
  campaignId?: string,
): Promise<number> {
  const { fastPassInitializationSql, initialEvenFastAnchors } =
    await import("./progressive-fast-pass-planner");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    if (!(await tryProgressiveAdmissionLock(connection))) return 0;
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (!epoch) throw new Error("Calculation epoch is missing");
    const pass = fastPassInitializationSql(String(epoch.id));
    const [campaign] = await connection.execute(sql`
      WITH ${pass.frontier}
      SELECT campaign.id FROM sim_campaigns campaign WHERE campaign.status IN ('active', 'attention', 'paused')
        ${campaignId ? sql`AND campaign.id = ${campaignId}::uuid` : sql``}
        AND EXISTS (
          SELECT 1 FROM progressive_generations generation JOIN progressive_work work ON work.generation_id = generation.id
          WHERE generation.campaign_id = campaign.id AND generation.epoch_id = ${epoch.id}
            AND generation.plan_revision_id = campaign.current_plan_revision_id AND generation.status = 'active'
            AND work.stage IN (2, 3) AND ${pass.eligible} AND work.state = 'pending'
            AND (generation.benchmark_only = false OR work.stage = 2)
            AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id)
        ) ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id LIMIT 1 FOR UPDATE SKIP LOCKED
    `);
    if (!campaign) return 0;
    const scopes = (await connection.execute(sql`
      WITH ${pass.frontier}
      SELECT work.id, work.generation_id, work.target_id, work.stage, scope.angles, scope.recipes, target.physical,
        ${pass.managed} AS managed,
        prediction.payload AS prediction
      FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
      JOIN polar_analysis_targets target ON target.id = work.target_id
      LEFT JOIN progressive_work baseline ON baseline.generation_id = generation.id AND baseline.target_id = work.target_id AND baseline.stage = 1
      LEFT JOIN progressive_prediction_links link ON link.work_id = baseline.id
      LEFT JOIN neuralfoil_predictions prediction ON prediction.id = link.prediction_id AND prediction.epoch_id = generation.epoch_id
      WHERE generation.campaign_id = ${campaign.id} AND generation.epoch_id = ${epoch.id}
        AND generation.plan_revision_id = (SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${campaign.id})
        AND generation.status = 'active' AND work.stage IN (2, 3) AND ${pass.eligible} AND work.state = 'pending'
        AND (generation.benchmark_only = false OR work.stage = 2)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id)
        ORDER BY generation.created_at, generation.id, work.target_id LIMIT 8192 FOR UPDATE OF generation, work SKIP LOCKED
    `)) as unknown as Array<WorkScope & { managed: boolean }>;
    let inserted = 0;
    for (const scope of scopes) {
      const anchors =
        scope.stage === 3
          ? { angles: scope.angles, reason: "precise_requested_grid" }
          : scope.managed
            ? initialEvenFastAnchors(scope.angles)
            : initialFastAnchors(
                scope.angles,
                scope.prediction?.alpha.map((alpha, index) => ({
                  alpha,
                  cl: scope.prediction!.coefficients[index][0],
                  cd: scope.prediction!.coefficients[index][1],
                })) ?? null,
              );
      const critical =
        scope.prediction?.compressibility_diagnostics?.critical_mach;
      const minimumCriticalMach =
        critical?.length &&
        critical.every(
          (value) => value !== null && Number.isFinite(value) && value > 0,
        )
          ? Math.min(...(critical as number[]))
          : null;
      const selection = selectProgressiveSolver({
        mach: scope.physical.derived.mach!,
        minimumCriticalMach,
        diagnosedUnsteadiness: false,
        diagnosedShockInstability: false,
      });
      const recipe = {
        ...(scope.stage === 2 ? scope.recipes.fast : scope.recipes.precise),
        selection:
          scope.stage === 2
            ? selection
            : preciseProgressiveSolverSelection(
                selection,
                scope.recipes.precise.selectionPolicy,
              ),
        turbulentPrandtl:
          selection.pressureKind === "absolute"
            ? PROGRESSIVE_COMPUTE_POLICY.turbulentPrandtl
            : null,
      };
      const budget =
        scope.stage === 2
          ? PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds
          : PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds;
      const units = anchors.angles.map((alpha, ordinal) => ({
        alpha,
        ordinal,
      }));
      await connection.execute(sql`
        INSERT INTO progressive_cfd_units (work_id, aoa_deg, ordinal, purpose, recipe, reason, active_budget_seconds, policy_version)
        SELECT ${scope.id}, source.alpha, source.ordinal, ${scope.stage === 2 ? "initial" : "precise"},
          ${canonicalAnalysisJson(recipe)}::jsonb, ${anchors.reason}, ${budget}, ${PROGRESSIVE_COMPUTE_POLICY.version}
        FROM jsonb_to_recordset(${canonicalAnalysisJson(units)}::jsonb) AS source(alpha double precision, ordinal integer)
      `);
      inserted += units.length;
    }
    return inserted;
  });
}

/** The exact effective numerical recipe used by the ordinary claimant. */
export function progressiveCfdUnitRecipeSql(localStepPolicy = currentLocalStepPolicySql()) {
  return sql`coalesce((SELECT ${normalizeProgressiveMaterialDomainRecoveryRecipeSql(sql`recovery.recipe`)}
      FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id = unit.id ORDER BY recovery.ordinal DESC LIMIT 1),
      (SELECT ${localStepRecipeSql(sql`unit.recipe`, sql`policy.smoothing`)} FROM campaign_local_step_policies policy WHERE policy.id=(${localStepPolicy})), unit.recipe)`;
}

export async function claimProgressiveCfdUnit(
  db: DB,
  input: {
    owner: string;
    leaseSeconds: number;
    requireSweeperEnabled?: boolean;
    allowedSolverFamilies?: readonly ProgressiveSolverFamily[];
    allowPhysicalTime?: boolean;
    solverBudgetVersion?: number | null;
    localTimeStepVersion?: number | null;
    fastWakeVersion?: number | null;
    fastFiniteDVersion?: number | null;
    fastRhoTailVersion?: number | null;
    fastRhoTailV2Version?: number | null;
    fastRhoRolloutVersion?: number | null;
    fastGasSelectorVersion?: number | null;
    fastGasSelectorV2Version?: number | null;
    remoteSolverId?: string;
    checkpointContinuationsOnly?: boolean;
    allowCheckpointContinuations?: boolean;
    campaignLockMode?: "skip" | "wait";
    acquireAdmissionAfterCampaign?: boolean;
    preferredWorkId?: string;
    /** Fresh registered-worker headroom; ordinary callers leave this absent. */
    remoteSpareSlots?: number;
    remoteSteadyVacancyPressure?: SteadyVacancyPressure;
    /** Actual first-batch capacity; a standalone unit claim has capacity one. */
    maximumUnits?: number;
    sameTarget?: {
      generationId: string;
      targetId: string;
      recipe: Record<string, unknown>;
      remainingActiveSeconds: number;
      recoveryParentJobId?: string | null;
    };
  },
): Promise<ProgressiveCfdLease | null> {
  if (
    !input.owner.trim() ||
    !Number.isInteger(input.leaseSeconds) ||
    input.leaseSeconds < 10 ||
    input.leaseSeconds > 3600
  )
    throw new Error("Invalid bounded CFD lease request");
  if (
    input.allowedSolverFamilies?.some(
      (family) =>
        ![
          "simpleFoam",
          "pimpleFoam",
          "rhoSimpleFoam",
          "rhoPimpleFoam",
          "rhoCentralFoam",
        ].includes(family),
    )
  )
    throw new Error("Unknown progressive solver capability");
  if (input.maximumUnits !== undefined &&
      (!Number.isInteger(input.maximumUnits) || input.maximumUnits < 1 || input.maximumUnits > 512))
    throw new Error("Invalid bounded CFD batch size");
  if (input.allowedSolverFamilies?.length === 0) return null;
  if (
    input.remoteSolverId !== undefined &&
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(
      input.remoteSolverId,
    )
  )
    throw new Error(
      "Recovery ownership requires an exact registered worker identity",
    );
  if (
    input.preferredWorkId !== undefined &&
    !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(input.preferredWorkId)
  )
    throw new Error("Preferred CFD admission requires an exact work id");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [epoch] = await connection.execute(
      sql`SELECT id, current_setting('jit') AS admission_jit FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (!epoch) throw new Error("Calculation epoch is missing");
    // The combined policy already supplies both frontiers.
    const admission = progressiveAdmissionFrontierSql(String(epoch.id));
    const managedFast = sql`(work.stage = 2 AND NOT generation.benchmark_only AND EXISTS (
      SELECT FROM fast_pass_frontier pass WHERE pass.campaign_id = generation.campaign_id))`;
    const registered = input.remoteSolverId
      ? await registeredWindowForNewClaim(connection, input.remoteSolverId)
      : null;
    const pilot = registered && "pilot" in registered ? registered.pilot : null;
    const shortOnly = registered && !("pilot" in registered) ? registered : null;
    if (pilot && (!input.requireSweeperEnabled || input.owner!==`remote-progressive-${input.remoteSolverId}` ||
        input.sameTarget || input.preferredWorkId || input.checkpointContinuationsOnly)) return null;
    if (shortOnly && input.preferredWorkId !== undefined)
      throw new RegisteredShortWorkOnlyWait("Short-work-only mode cannot use another work preference");
    const maintenance = shortOnly?.plan.version === 2;
    const firstWake = pilot?.plan.version===7 ? pilot.plan.firstWakeReviewSha256 : undefined;
    // A reviewed cold retry runs alone on the pinned registered worker.
    // Never inject it into a fill, checkpoint or restricted window.
    const wakeSolver = (!pilot || ((firstWake || pilot.plan.wakeReviewSha256) && pilot.fastWakeVersion===1)) &&
      !shortOnly && !input.sameTarget && !input.checkpointContinuationsOnly &&
      input.solverBudgetVersion === 2 && input.fastWakeVersion === 1 ? input.remoteSolverId ?? "" : "";
    const paidWake = wakeSolver && pilot?.plan.version===3 && pilot.plan.wakeReviewSha256 &&
        !pilot.plan.rhoReviewSha256 && !pilot.plan.gasReviewSha256 && !pilot.plan.gasV2ReviewSha256
      ? paidWakeOfferSql(pilot.plan.wakeReviewSha256,wakeSolver) : undefined;
    if (pilot?.wakeSuccessor && (!paidWake || !pilot.plan.wakeReviewSha256 ||
        !await paidWakeHasRoom(connection,pilot.plan.wakeReviewSha256,true))) return null;
    // A full list cannot admit a head. Avoid probing its 48 nominations;
    // the actual spend repeats this count under the policy lock.
    if (firstWake && !await firstWakeHasRoom(connection,firstWake,true,false)) return null;
    const passGuard = fastPassAllowsUnitSql(false,paidWake);
    // A selector claim requires its own exclusive paused window.
    const rhoKind: RhoPilotKind = pilot?.plan.version===6 ? "finite_d" : pilot?.plan.version===5 ? "rho_tail_v2" :
      pilot?.plan.gasV2ReviewSha256 ? "gas_selector_v2" : pilot?.plan.gasReviewSha256 ? "gas_selector" : "rho_tail";
    const family = rhoPilot(rhoKind);
    const cohortDigest = pilot && pilot.plan.version!==3 && pilot.plan.version!==7 ? pilot.plan.cohortReviewSha256 : undefined;
    const rhoDigest = family.selector ? pilot?.plan.gasV2ReviewSha256 ?? pilot?.plan.gasReviewSha256
      : cohortDigest ?? pilot?.plan.rhoReviewSha256;
    const rhoSolver = (!pilot || (rhoDigest && pilot[family.capability]===family.version)) &&
      !shortOnly && !input.sameTarget && !input.checkpointContinuationsOnly &&
      input.solverBudgetVersion===2 && input[family.capability]===family.version ? input.remoteSolverId ?? "" : "";
    if (pilot && !wakeSolver && !rhoSolver) return null;
    // A cohort offer is never a v3 grant. Probe the indexed member for the exact
    // candidate. Do not fetch a list or rehash other members on a claim.
    const cohortOffer = sql`EXISTS (SELECT FROM progressive_fast_rho_cohort_members m
      JOIN progressive_fast_rho_cohorts c USING(review_sha256)
      WHERE m.unit_id=unit.id AND m.attempt_token IS NULL AND c.expires_at>clock_timestamp()
        ${cohortDigest ? sql`AND m.review_sha256=${cohortDigest} AND c.solver_id=${rhoSolver}::uuid` : sql``}
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=m.review_sha256))`;
    const ordinaryFresh = sql`(unit.id NOT IN (${rhoTailOffersSql()}) AND
      unit.id NOT IN (${rhoTailOffersSql(undefined,"gas_selector")}) AND NOT ${cohortOffer}
      ${firstWake ? sql`` : sql`AND NOT EXISTS (SELECT FROM progressive_first_wake_grants first_grant WHERE first_grant.unit_id=unit.id)`})`;
    const fastCandidate = cohortDigest ? sql`unit.state='pending' AND unit.attempts=0 AND unit.active_seconds=0 AND ${cohortOffer}`
      : sql`(${fastWakeCandidateSql(wakeSolver)} AND
      (unit.attempts<>0 OR ${ordinaryFresh} ${rhoSolver ? sql`OR unit.id IN (${rhoTailOffersSql(rhoSolver,rhoKind)})` : sql``})
      ${firstWake ? sql`` : sql`AND NOT EXISTS (SELECT FROM progressive_first_wake_grants first_grant WHERE first_grant.unit_id=unit.id)`})`;
    const localStepPolicy = currentLocalStepPolicySql();
    const ordinaryRecipe = progressiveCfdUnitRecipeSql(localStepPolicy);
    const effectiveRecipe = firstWake ? fastWakeRecipeSql(sql`unit.recipe`) : paidWake
      ? sql`CASE WHEN ${paidWake} THEN ${fastWakeRecipeSql(sql`unit.recipe`)} ELSE ${ordinaryRecipe} END`
      : ordinaryRecipe;
    const effectiveBudget = progressiveCfdEffectiveBudgetSql(sql`unit`);
    const pendingBudgetExtension = progressiveCfdBudgetExtensionPendingSql(
      sql`unit`,
    );
    const recoveryParent = sql`(SELECT recovery.parent_job_id FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id = unit.id ORDER BY recovery.ordinal DESC LIMIT 1)`;
    const remoteOwner = input.remoteSolverId
      ? sql`EXISTS (SELECT 1 FROM registered_remote_solvers solver
          WHERE solver.id = ${input.remoteSolverId}::uuid AND solver.revoked_at IS NULL)`
      : sql`true`;
    const recoveryPlanOwner = input.remoteSolverId
      ? sql`(${remoteOwner} AND (${recoveryParent} IS NULL
          OR EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id = ${recoveryParent} AND dispatch.solver_id = ${input.remoteSolverId}::uuid)
          OR EXISTS (SELECT 1 FROM sim_jobs parent
            WHERE parent.id = ${recoveryParent} AND parent.engine_job_id = parent.id::text
              AND parent.status IN ('done', 'failed', 'cancelled')
              AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
                WHERE stopped.sim_job_id = parent.id AND stopped.engine_job_id = parent.engine_job_id)
              AND NOT EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch
                WHERE dispatch.sim_job_id = parent.id))) )`
      : sql`(${recoveryParent} IS NULL OR NOT EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id = ${recoveryParent}))`;
    const checkpointOwner = input.allowCheckpointContinuations === false
      ? sql`false` : progressiveCheckpointOwnerSql(input.remoteSolverId);
    const recoveryOwner = sql`(${remoteOwner} AND CASE WHEN ${pendingBudgetExtension}
      THEN ${checkpointOwner} ELSE ${recoveryPlanOwner} END
      ${input.checkpointContinuationsOnly ? sql`AND ${pendingBudgetExtension}` : sql``})`;
    const publicationRecovery = sql`EXISTS(SELECT 1 FROM progressive_publication_recoveries recovery
      WHERE recovery.unit_id=unit.id AND recovery.attempts_before=unit.attempts AND unit.active_seconds>=recovery.active_seconds
        AND NOT EXISTS(SELECT 1 FROM progressive_publication_recovery_claims claimed WHERE claimed.unit_id=recovery.unit_id))`;
    const ordinaryAttempts = progressiveCfdOrdinaryAttemptCountSql();
    // Every ordinary retry, including the raw-three no-evidence exception,
    // retains the independent no-start ceiling and complete-history guard.
    // Explicit recovery grants and saved-case continuations keep their own gates.
    // The requeue transaction records this fence before either local or
    // registered claimers can see the pending unit. No report/body reads here.
    // Plans are prepared in bounded pages. A child must not start until every
    // pending review for its exact latest parent settles, including reviews
    // with an active lease or future retry. Refusals keep their own unit fenced.
    const diagnosticReviewsCleared = sql`(NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review
        WHERE review.unit_id = unit.id)
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review
        WHERE review.parent_job_id = ${recoveryParent} AND review.state = 'pending'))`;
    // One compact attempt is final for this unit, even if an ordinary
    // recovery path later returns it to pending. V4 and V3 are unchanged.
    const compactUnspent = sql`(NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_members spent
      WHERE spent.unit_id=unit.id AND spent.attempt_token IS NOT NULL
        AND (spent.receipt->'fastRhoTailVersion'='2'::jsonb OR spent.receipt ? 'fastFiniteDVersion'))
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_rollout_members spent WHERE spent.unit_id=unit.id))`;
    const attemptAvailable = sql`(${diagnosticReviewsCleared}
      AND (unit.attempts=0 OR work.stage<>2 OR ${compactUnspent})
      AND (unit.attempts<3 OR work.stage<>2 OR NOT ${paidWakeSpentSql(sql`unit.id`)})
      AND ${progressiveCfdMaterialPlanAllowsAttemptSql()}
      AND CASE WHEN unit.attempts = 0 THEN true ELSE (
      unit.attempts < 4 AND ((${progressiveCfdOrdinaryRetryHistoryAvailableSql()}
        AND (unit.attempts < 2 OR ${ordinaryAttempts} < 2
          OR ${progressiveCfdBoundedNoEvidenceRecoveryAvailableSql()} OR ${progressiveCfdCompletionRetryAvailableSql()}))
      OR ${publicationRecovery} OR ${progressiveCfdMaterialDomainRecoveryAvailableSql("unit")} OR (${ordinaryAttempts} = 2
      AND work.stage = 3 AND unit.policy_version = ${PROGRESSIVE_COMPUTE_POLICY.version}
      AND ${progressiveCfdPreciseVerificationAvailableSql()}) OR (${ordinaryAttempts} = 2
      AND ((work.stage = 2 AND unit.purpose = 'initial')
        OR (work.stage = 3 AND unit.purpose = 'precise'))
      AND ${pendingBudgetExtension}))
      OR (work.stage = 3 AND unit.purpose = 'precise' AND unit.attempts < 5
        AND ${pendingBudgetExtension})
    ) END)`;
    // A saved-case continuation must be claimed alone, never as an ordinary fill.
    const targetFilter = input.sameTarget
      ? sql`generation.id = ${input.sameTarget.generationId} AND work.target_id = ${input.sameTarget.targetId}
          AND NOT ${pendingBudgetExtension}
          AND ${effectiveRecipe} = ${JSON.stringify(input.sameTarget.recipe)}::jsonb
          AND ${recoveryParent} IS NOT DISTINCT FROM ${input.sameTarget.recoveryParentJobId ?? null}::uuid
          AND (${input.solverBudgetVersion === 2} OR unit.active_budget_seconds - unit.active_seconds = ${input.sameTarget.remainingActiveSeconds})`
      : sql`true`;
    const selectedFamilies = input.allowedSolverFamilies
      ? sql`(${effectiveRecipe})->'selection'->>'solver' IN (${sql.join(
          input.allowedSolverFamilies.map((family) => sql`${family}`),
          sql`, `,
        )})`
      : sql`true`;
    const preciseTargetReady = sql`(${progressiveFastTargetSettledSql(
      "generation",
      sql`work.target_id`,
    )})`;
    const familyFilter = sql`(${selectedFamilies})
      AND (${input.localTimeStepVersion === 1} OR NULLIF((${effectiveRecipe})->'solver'->'localTimeStepSmoothing', 'null'::jsonb) IS NULL)
      AND (${input.allowPhysicalTime !== false}
      OR (${effectiveRecipe})->'selection'->>'solver' IN ('simpleFoam', 'rhoSimpleFoam')
      OR ((${effectiveRecipe})->'selection'->>'solver' = 'rhoCentralFoam'
        AND (${effectiveRecipe})->>'timeCoordinate' = 'local_pseudo_time_iterations'))`;
    const previousExecutionStopped = sql`NOT EXISTS (
      SELECT 1
      FROM progressive_cfd_attempts previous_attempt
      JOIN progressive_cfd_units previous_unit ON previous_unit.id = previous_attempt.unit_id
      JOIN progressive_work previous_work ON previous_work.id = previous_unit.work_id
      JOIN progressive_generations previous_generation
        ON previous_generation.id = previous_work.generation_id
        AND previous_generation.campaign_id = generation.campaign_id
        AND previous_generation.id <> generation.id
        AND previous_generation.status IN ('active', 'attention', 'paused')
      JOIN sim_jobs previous_job ON previous_job.id = previous_attempt.sim_job_id
      WHERE previous_work.target_id = work.target_id
        AND generation.epoch_id = ${epoch.id} AND generation.status = 'active'
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
          WHERE stopped.sim_job_id = previous_job.id AND stopped.engine_job_id = previous_job.engine_job_id)
    )`;
    // V1 admits complete FAST groups. Maintenance instead restricts each
    // ordinary candidate and each fill, without overriding its sealed recipe.
    const shortOnlyFilter = pilot && cohortDigest ? sql`generation.id=${pilot.plan.generationId}::uuid`
      : pilot ? sql`generation.id=${pilot.plan.generationId}::uuid
      AND unit.id=ANY(${sql.param([...pilot.plan.wakeUnitIds,...pilot.plan.rhoUnitIds,...(pilot.plan.gasUnitIds ?? [])])}::uuid[])`
      : maintenance ? steadyMaintenanceCandidateSql() : shortOnly ? sql`(${managedFast} OR ${progressiveCohortInitializedSql()}) AND (
      ${registeredShortWorkOnlyCandidateSql({
        recipe: effectiveRecipe, budget: effectiveBudget, recoveryParent,
        policy: shortOnly.plan.policy, solverId: input.remoteSolverId,
        requireUniformBudget: input.solverBudgetVersion !== 2,
        maximumCases: Math.min(input.sameTarget ? SHORT_WORK_ONLY_MAX_CASES : input.maximumUnits ?? 1, SHORT_WORK_ONLY_MAX_CASES),
        eligibleUnit: sql`(${passGuard}) AND (${attemptAvailable}) AND (${familyFilter}) AND (${recoveryOwner})
          AND (unit.retry_after IS NULL OR unit.retry_after<=clock_timestamp())
          AND (unit.purpose<>'adaptive' OR ${managedFast} OR ${progressiveInitialCoverageCompleteSql()})`,
        allowClaimed: input.sameTarget
          ? sql`unit.state='leased' AND unit.lease_owner=${input.owner} AND unit.lease_until>clock_timestamp()
              ${isRegisteredShortWorkOnlyTargetedPolicy(shortOnly.plan.policy) ? sql`AND EXISTS (
                SELECT FROM progressive_cfd_attempts claimed WHERE claimed.token=unit.lease_token
                  AND claimed.unit_id=unit.id AND claimed.sim_job_id IS NULL)` : sql``}`
          : sql`false`,
      })})` : sql`true`;
    const campaignWindowFilter = maintenance
      ? sql`${shortOnlyFilter} AND ((work.stage=2 AND (${managedFast} OR ${progressiveCohortInitializedSql()}))
          OR (work.stage=3 AND ${preciseTargetReady}))`
      : shortOnlyFilter;
    if (input.requireSweeperEnabled) {
      const [state] = await connection.execute(
        sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
      );
      if (!state?.enabled) return null;
    }
    const ordinarySource = sql`FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id`;
    // A managed campaign that is still in FAST must not search the precise
    // backlog, even on a capability miss or a completely empty ready list.
    const campaignCandidate = (mode: "ordinary" | "stage2" | "ready") => {
      const probe = sql`SELECT 1 ${ordinarySource}
      WHERE generation.campaign_id = campaign.id AND generation.epoch_id = ${epoch.id}
        AND generation.plan_revision_id = campaign.current_plan_revision_id AND generation.status = 'active'
        AND work.state = 'pending' AND ${mode === "ready" ? fastCandidate : sql`unit.state='pending'`}
        AND ${mode === "ready" ? sql`unit.id = nominee.id AND work.id = ready.work_id
          AND work.stage = 2 AND NOT generation.benchmark_only` : sql`
          ${mode === "stage2" ? sql`work.stage = 2` : sql`work.stage IN (2, 3)`}
          AND (managed.campaign_id IS NULL OR work.stage = 3)
          AND work.stage = ${effectiveProgressiveStageSql()} AND (NOT generation.benchmark_only OR work.stage = 2)`}
        AND ${passGuard}
        AND ${progressiveCfdAdmissionSql("generation", sql`work.target_id`, true)}
        AND ${targetFilter} AND ${familyFilter} AND ${recoveryOwner}
        AND ${previousExecutionStopped} AND ${campaignWindowFilter}
        AND ${attemptAvailable} AND unit.active_seconds < ${effectiveBudget}
        AND (unit.retry_after IS NULL OR unit.retry_after <= clock_timestamp())
      `;
      if (mode !== "ready") return probe;
      if (input.checkpointContinuationsOnly || input.allowedSolverFamilies?.every(family =>
        family === "pimpleFoam" || family === "rhoPimpleFoam")) return sql`SELECT 1 WHERE false`;
      return sql`SELECT 1 ${fastPassReadySourceSql(input.sameTarget)}
        CROSS JOIN LATERAL (${probe} LIMIT 1) eligible
        WHERE pass.campaign_id = campaign.id`;
    };
    // Both targeted and steady maintenance windows repeat the full campaign
    // predicates for each admission path. Avoid compiling those branches for
    // a one-row lookup, including empty offers. Sweeper calls already enter
    // with JIT off. Leave ordinary and whole-group V1 callers unchanged.
    const suspendJit = epoch.admission_jit === "on" && shortOnly !== null &&
      (maintenance || isRegisteredShortWorkOnlyTargetedPolicy(shortOnly.plan.policy));
    if (suspendJit) await connection.execute(sql`SET LOCAL jit = off`);
    const [campaign] = await connection.execute(sql`
      WITH ${admission}
        ${shortOnly ? sql`, ${progressiveCohortReadinessSql(String(epoch.id))}` : sql``}
      SELECT campaign.id, campaign.current_plan_revision_id,
        EXISTS (SELECT 1 FROM progressive_admission_frontier frontier
          WHERE frontier.campaign_id = campaign.id) AS subsonic_first,
        coalesce((SELECT high_allowed FROM progressive_admission_frontier frontier
          WHERE frontier.campaign_id = campaign.id), true) AS high_allowed,
        managed.campaign_id IS NOT NULL AS fast_pass, managed.high AS fast_high,
        ${pilot ? sql`managed.fast_complete` : sql`CASE WHEN managed.campaign_id IS NOT NULL THEN managed.fast_complete
          ELSE NOT EXISTS (${campaignCandidate("stage2")}) END`} AS all_stage3
      FROM sim_campaigns campaign
      LEFT JOIN fast_pass_frontier managed ON managed.campaign_id = campaign.id
      WHERE ${pilot ? sql`campaign.id=${pilot.plan.campaignId}::uuid AND campaign.status='paused'
        AND campaign.current_plan_revision_id=${pilot.plan.planRevisionId}::uuid
        AND managed.quota IS NOT NULL AND NOT managed.high AND NOT managed.fast_complete`
        : sql`campaign.status IN ('active', 'attention') AND CASE
        WHEN managed.campaign_id IS NOT NULL AND NOT managed.fast_complete
          THEN managed.quota IS NOT NULL AND EXISTS (${campaignCandidate("ready")})
        ELSE EXISTS (${campaignCandidate("ordinary")}) END`}
      -- Composition needs this same mutex. Acquire it before generation/work
      -- locks instead of upgrading a shared campaign lock afterwards.
      ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id LIMIT 1 FOR UPDATE OF campaign ${input.campaignLockMode === "wait" ? sql`` : sql`SKIP LOCKED`}
    `);
    // Restore before a miss or the next query. An error rolls back this
    // transaction or savepoint, including SET LOCAL, with its original SQLSTATE.
    if (suspendJit) await connection.execute(sql`SET LOCAL jit = on`);
    if (!campaign) return null;
    // A registered claimant can queue fairly for the campaign without blocking
    // other campaigns' admission or maintenance. Never wait for the advisory
    // mutex in this lock order. A busy mutex unwinds the campaign lock.
    if (input.acquireAdmissionAfterCampaign && !(await tryProgressiveAdmissionLock(connection)))
      throw new ProgressiveCfdAdmissionBusy("Progressive admission is busy with another campaign maintenance pass");
    // One durable turn per first claim, serialized by the campaign mutex. Do
    // not derive turns from heartbeat time, scan attempt history, or rotate
    // while filling the rest of a homogeneous same-target batch.
    // A maintenance assignment cannot spend a shared retry, measured repair
    // or completion turn, or create a steady vacancy diversion.
    const fastOnly = campaign.fast_pass === true && !campaign.all_stage3;
    const firstLowClaim = !fastOnly && !maintenance && !input.sameTarget && campaign.subsonic_first === true;
    const alternateLowStages = firstLowClaim && !campaign.all_stage3;
    const alternateLowPrecise = firstLowClaim && !input.preferredWorkId;
    const spareHint = alternateLowPrecise && !shortOnly && input.remoteSolverId != null
      && (input.remoteSpareSlots === 1 || input.remoteSpareSlots === 2);
    const [turn] = alternateLowStages || alternateLowPrecise ? await connection.execute(sql`
      SELECT last_stage, last_precise_measured, precise_completion_cursor FROM progressive_cfd_claim_turns
      WHERE campaign_id=${campaign.id}::uuid AND epoch_id=${epoch.id}::uuid
        AND plan_revision_id=${campaign.current_plan_revision_id}::uuid
    `) : [];
    const lowPrecise = sql`target.mach >= 0 AND target.mach < 1
      AND work.stage = 3 AND unit.purpose = 'precise'`;
    // The operator validated the stopped history before setting this marker.
    // Check the effective solver only for marked first retries with measured time.
    const measuredSteady = sql`CASE WHEN ${lowPrecise} AND unit.attempts = 1
      AND unit.error = ${FIRST_COMPLETION_RETRY_ADMITTED} AND unit.active_seconds >= 3600
      AND unit.active_seconds < unit.active_budget_seconds
      THEN coalesce((${effectiveRecipe})#>>'{selection,solver}' IN ('simpleFoam','rhoSimpleFoam'), false)
      ELSE false END`;
    const lastMeasured = turn?.last_precise_measured === true;
    const preciseClassOrder = alternateLowPrecise
      ? sql`CASE WHEN ${measuredSteady} THEN ${lastMeasured ? 1 : 0}::int ELSE ${lastMeasured ? 0 : 1}::int END,`
      : sql``;
    let lowClaimPriority = maintenance ? sql`work.stage,` : sql``;
    if (alternateLowStages) {
      const preferInitialRetry = Number(turn?.last_stage) !== 2;
      lowClaimPriority = sql`CASE
        WHEN target.mach >= 0 AND target.mach < 1 AND work.stage = 2
          AND unit.purpose = 'initial' AND unit.attempts = 0 THEN -1
        WHEN target.mach >= 0 AND target.mach < 1 AND work.stage = 2
          AND unit.purpose = 'initial' AND unit.attempts > 0 THEN ${preferInitialRetry ? 0 : 1}::int
        WHEN target.mach >= 0 AND target.mach < 1 AND work.stage = 3
          AND unit.purpose = 'precise' THEN ${preferInitialRetry ? 1 : 0}::int
        ELSE 2 END,`;
    }
    // Choose the winning campaign with the ordinary policy first. A preference
    // within that campaign cannot advance a lower-priority campaign or stage.
    const preferredWork = input.preferredWorkId
      ? sql`AND work.id = ${input.preferredWorkId}::uuid AND target.mach > 0 AND target.mach < 1`
      : sql``;
    const preciseOnly = campaign.all_stage3 && (!maintenance || campaign.fast_pass === true);
    const cohortReadiness = preciseOnly || (fastOnly && !shortOnly)
      ? sql``
      : sql`, ${progressiveCohortReadinessSql(
          String(epoch.id),
          sql`generation.campaign_id = ${campaign.id}`,
          true,
          input.preferredWorkId,
        )}`;
    const cohortInitialized = preciseOnly || fastOnly
      ? sql`true`
      : progressiveCohortInitializedSql();
    const initialCoverageComplete = preciseOnly || fastOnly
      ? sql`true`
      : progressiveInitialCoverageCompleteSql();
    let selected: SQL;
    let candidatePrefix: { heads: SQL; selected: SQL } | undefined;
    // Global rankings hash the small priority sets once. Pinned/fill claims
    // retain their indexed per-unit checks and do not use precise class ordering.
    const globalRank = !input.preferredWorkId && !input.sameTarget;
    const materialPriority = globalRank ? sql`unit.id IN (${progressiveAvailableMaterialUnitIds()})`
      : progressiveCfdMaterialDomainRecoveryAvailableSql("unit");
    const extensionPriority = globalRank ? sql`unit.id IN (SELECT extension.unit_id FROM progressive_cfd_budget_extensions extension
      WHERE extension.state='pending')` : pendingBudgetExtension;
    // Hash only real pending precise continuations, once per global ranking.
    // The pair keeps a checkpoint in another generation or target from lending
    // priority. This changes retry order only; all admission guards still run.
    const preciseBlockerPriority = globalRank ? sql`CASE WHEN work.stage = 2 AND unit.purpose = 'initial'
      AND unit.attempts > 0 AND target.mach >= 0 AND target.mach < 1
      AND (work.generation_id, work.target_id) IN (
        SELECT precise_work.generation_id, precise_work.target_id
        FROM progressive_cfd_budget_extensions extension
        JOIN progressive_cfd_units precise_unit ON precise_unit.id = extension.unit_id
        JOIN progressive_work precise_work ON precise_work.id = precise_unit.work_id
        WHERE extension.state = 'pending' AND precise_work.stage = 3 AND precise_work.state = 'pending'
          AND precise_unit.purpose = 'precise' AND precise_unit.state = 'pending' AND precise_unit.attempts < 5
          AND precise_unit.active_seconds < precise_unit.active_budget_seconds + extension.extension_seconds
          AND (precise_unit.retry_after IS NULL OR precise_unit.retry_after <= clock_timestamp())
      ) THEN 0 ELSE 1 END,` : sql``;
    // Break otherwise equal global FAST retry ties using the stored no-start
    // deadline. Admission still verifies history only for candidates, not heads.
    const dueUnstartedRetryOrder = globalRank ? sql`CASE WHEN work.stage = 2 AND unit.purpose = 'initial'
      AND unit.attempts > 0 AND target.mach >= 0 AND target.mach < 1
      AND unit.error = 'unstarted submission retry budget exhausted or history incomplete'
      AND unit.retry_after <= clock_timestamp()
      THEN unit.retry_after END ASC NULLS LAST,` : sql``;
    const candidateFrom = sql`${ordinarySource} JOIN polar_analysis_targets target ON target.id = work.target_id`;
    const candidateGuard = sql`generation.campaign_id = ${campaign.id} AND generation.epoch_id = ${epoch.id}
      ${preferredWork}
      AND (work.stage = 3 OR ${cohortInitialized})
      AND ${targetFilter}
      AND ${familyFilter}
      AND ${recoveryOwner}
      AND ${previousExecutionStopped}
      AND ${shortOnlyFilter}
      AND generation.plan_revision_id = (SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${campaign.id})
      AND generation.status = 'active' AND work.state = 'pending' AND ${passGuard}
      AND ${fastOnly ? sql`work.stage = 2 AND NOT generation.benchmark_only` :
        sql`work.stage = ${effectiveProgressiveStageSql()} AND work.stage IN (2, 3)`}
      AND (generation.benchmark_only = false OR work.stage = 2)
      AND (work.stage <> 3 OR ${preciseTargetReady})
      AND ${progressiveCfdAdmissionSql("generation", sql`work.target_id`, true)}
      AND ${fastOnly ? fastCandidate : sql`unit.state='pending'`} AND ${attemptAvailable} AND unit.active_seconds < ${effectiveBudget}
      AND (unit.retry_after IS NULL OR unit.retry_after <= clock_timestamp())
      AND (unit.purpose <> 'adaptive' OR ${initialCoverageComplete})`;
    if (fastOnly) {
      // The ordinary fallback remains fresh first. A reviewed candidate
      // rejected by the bounded probe cannot re-enter through this path.
      selected = sql`selected AS MATERIALIZED (
        SELECT candidate.id
        FROM (SELECT fresh FROM (VALUES (true),(false)) classes(fresh) ORDER BY fresh DESC OFFSET 0) priority
        CROSS JOIN LATERAL (
          SELECT admitted.id ${fastPassReadySourceSql(input.sameTarget, input.preferredWorkId)}
          CROSS JOIN LATERAL (
            SELECT unit.id ${candidateFrom}
            WHERE unit.id = nominee.id AND work.id = ready.work_id
              AND (unit.attempts = 0 AND unit.active_seconds = 0) = priority.fresh
              ${rhoSolver ? sql`AND (unit.attempts<>0 OR ${ordinaryFresh})` : sql``}
              ${wakeSolver ? sql`AND (unit.attempts<>1 OR NOT EXISTS (
                SELECT FROM progressive_fast_wake_grants permit WHERE permit.unit_id=unit.id))` : sql``}
              ${paidWake ? sql`AND unit.attempts<>2` : sql``}
              AND ${candidateGuard}
            LIMIT 1 FOR UPDATE OF generation, work, unit SKIP LOCKED
          ) admitted
          WHERE pass.campaign_id = ${campaign.id}::uuid
          LIMIT 1
        ) candidate
        LIMIT 1
      )`;
    } else if (preciseOnly) {
      const selectStage3Candidate = async (
        machPredicate: SQL,
        orderBy: SQL,
      ) => {
        const [candidate] = await connection.execute(sql`
          WITH ${admission}
          SELECT unit.id
          FROM progressive_cfd_units unit
          JOIN progressive_work work ON work.id = unit.work_id
          JOIN progressive_generations generation ON generation.id = work.generation_id
          JOIN polar_analysis_targets target ON target.id = work.target_id
          WHERE generation.campaign_id = ${campaign.id} AND generation.epoch_id = ${epoch.id}
            AND generation.plan_revision_id = (SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${campaign.id})
            AND generation.status = 'active' AND work.stage = 3
            AND (generation.benchmark_only = false OR work.stage = 2)
            AND work.stage = ${effectiveProgressiveStageSql()} AND work.stage IN (2, 3) AND work.state = 'pending'
            AND ${preciseTargetReady} AND ${passGuard}
            AND ${progressiveCfdAdmissionSql("generation", sql`work.target_id`, true)}
            AND (${machPredicate})
            ${preferredWork}
            AND ${targetFilter}
            AND ${familyFilter}
            AND ${recoveryOwner}
            AND ${previousExecutionStopped}
            AND ${shortOnlyFilter}
            AND unit.state = 'pending'
            AND ${attemptAvailable}
            AND unit.active_seconds < ${effectiveBudget}
            AND (unit.retry_after IS NULL OR unit.retry_after <= clock_timestamp())
            AND (unit.purpose <> 'adaptive' OR ${initialCoverageComplete})
          ORDER BY ${orderBy} LIMIT 1 FOR UPDATE OF generation, work, unit SKIP LOCKED
        `);
        return candidate?.id ? String(candidate.id) : null;
      };
      let selectedId = campaign.fast_high === true ? null : await selectStage3Candidate(
        sql`target.mach < 1.0`,
        sql`${alternateLowPrecise ? sql`CASE WHEN ${materialPriority} THEN 0 ELSE 1 END,
          CASE WHEN ${extensionPriority} THEN 0 ELSE 1 END, ${preciseClassOrder}` : sql``}
          generation.created_at, generation.id, CASE WHEN unit.purpose = 'initial' THEN 0 ELSE 1 END,
          unit.retry_after NULLS FIRST, unit.retry_after, unit.ordinal, work.target_id`,
      );
      if (!selectedId && campaign.high_allowed && campaign.fast_high !== false)
        selectedId = await selectStage3Candidate(
          sql`target.mach >= 1.0 OR target.mach IS NULL`,
          sql`target.mach, generation.created_at, generation.id,
            CASE WHEN unit.purpose = 'initial' THEN 0 ELSE 1 END,
            unit.retry_after NULLS FIRST, unit.retry_after, unit.ordinal, work.target_id`,
        );
      if (!selectedId) return null;
      selected = sql`selected AS MATERIALIZED (
        SELECT ${selectedId}::uuid AS id
      )`;
    } else {
      const candidateOrder = sql`CASE WHEN ${materialPriority} THEN 0 ELSE 1 END,
        CASE WHEN target.mach < 1.0 THEN 0 WHEN target.mach >= 1.0 THEN 1 ELSE 2 END,
        CASE WHEN target.mach >= 1.0 THEN target.mach END ASC NULLS LAST,
        CASE WHEN ${extensionPriority} THEN 0 ELSE 1 END,
        ${lowClaimPriority} ${preciseClassOrder}
        generation.created_at, generation.id,
        CASE WHEN work.stage = 2 AND unit.purpose = 'initial' AND unit.attempts = 0 THEN 0 ELSE 1 END,
        CASE WHEN work.stage = 3 THEN 0 ELSE 1 END,
        CASE WHEN unit.purpose = 'initial' THEN 0 ELSE 1 END,
        ${preciseBlockerPriority}
        ${dueUnstartedRetryOrder}
        unit.retry_after NULLS FIRST, unit.retry_after, unit.ordinal, work.target_id`;
      const candidateQuery = (headId?: SQL) => sql`
        SELECT unit.id ${candidateFrom}
        WHERE ${headId ? sql`unit.id = ${headId} AND` : sql``} ${candidateGuard}
        ORDER BY ${candidateOrder}
        LIMIT 1 FOR UPDATE OF generation, work, unit SKIP LOCKED
      `;
      selected = sql`selected AS MATERIALIZED (${candidateQuery()})`;
      if (globalRank) {
        // These cheap heads are an ordered superset, never an eligibility test.
        // Ineligible or locked heads cannot hide work beyond the prefix: the
        // complete selector below is executed separately on every prefix miss.
        // Number the bounded, ordered result rather than windowing the entire
        // pending population. ARRAY preserves the exact candidate order and
        // lets PostgreSQL use a top-N sort before WITH ORDINALITY enumerates it.
        const heads = sql`candidate_heads AS MATERIALIZED (
          SELECT head.id, head.head_order
          FROM unnest(ARRAY(
          SELECT unit.id
          ${candidateFrom}
          WHERE generation.campaign_id = ${campaign.id} AND generation.epoch_id = ${epoch.id}
            AND generation.plan_revision_id = (SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${campaign.id})
            AND generation.status = 'active' AND work.stage IN (2, 3) AND work.state = 'pending'
            AND unit.state = 'pending'
            AND ${maintenance ? sql`target.mach>=0 AND target.mach<1 AND ${steadyMaintenanceHeadSql()}` : shortOnlyFilter}
            AND (work.stage <> 3 OR (work.generation_id, work.target_id) IN (
              SELECT fast.generation_id, fast.target_id
              FROM progressive_work fast JOIN progressive_generations fg ON fg.id=fast.generation_id
              JOIN progressive_cfd_units fast_unit ON fast_unit.work_id=fast.id
              WHERE fg.campaign_id=${campaign.id} AND fg.epoch_id=${epoch.id} AND fg.status='active' AND fast.stage=2
              GROUP BY fast.generation_id, fast.target_id
              HAVING bool_and(fast_unit.state IN ('complete','gap'))
            ))
          ORDER BY ${candidateOrder}
          LIMIT ${input.remoteSolverId ? REMOTE_CFD_CANDIDATE_PREFIX_SIZE : PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE}
          )) WITH ORDINALITY AS head(id, head_order)
        )`;
        candidatePrefix = {
          heads,
          selected: sql`selected AS MATERIALIZED (
            SELECT candidate.id
            FROM (SELECT id, head_order FROM candidate_heads ORDER BY head_order OFFSET 0) heads
            JOIN LATERAL (${candidateQuery(sql`heads.id`)}) candidate ON true
            ORDER BY heads.head_order LIMIT 1
          )`,
        };
        // The ordered lateral join drives at most one primary-key lookup per
        // head before applying full guards and the original row locks. A plain
        // join can be reordered behind the expensive unrestricted scan.
      }
    }
    const readSelectedUnit = (selection: SQL, heads?: SQL, includeAdmission = true, reader = connection) => reader.execute(sql`
      WITH ${includeAdmission ? sql`${admission}${cohortReadiness}, ` : sql``}${heads ? sql`${heads}, ` : sql``}${selection}
      SELECT unit.id, unit.work_id, work.generation_id, work.target_id, scope.revision_id, unit.active_seconds,
        ${spareHint ? sql`unit.retry_after,
          (SELECT revision.snapshot FROM simulation_preset_revisions revision WHERE revision.id=scope.revision_id) AS source_snapshot,
          (${progressiveExecutionPolicySql()} AND EXISTS (SELECT FROM registered_remote_solvers solver
            WHERE solver.id=${input.remoteSolverId!}::uuid AND solver.revoked_at IS NULL
              AND least(solver.cpu_capacity,CASE WHEN solver.cpu_budget>0 THEN solver.cpu_budget ELSE solver.cpu_capacity END)=96)) AS spare_scope,` : sql``}
        work.stage, unit.purpose, unit.attempts, unit.aoa_deg, ${effectiveRecipe} AS recipe, target.physical,
        ${firstWake ? sql`true` : fastOnly ? sql`CASE WHEN unit.attempts=1 ${paidWake ? sql`OR ${paidWake}` : sql``} THEN EXISTS (
          SELECT FROM progressive_fast_wake_grants permit WHERE permit.unit_id=unit.id) END` : sql`false`} AS wake,
        ${alternateLowPrecise ? sql`CASE WHEN ${lowPrecise} AND NOT ${pendingBudgetExtension}
          AND NOT ${progressiveCfdMaterialDomainRecoveryAvailableSql("unit")} THEN ${measuredSteady} END` : sql`NULL::boolean`} AS precise_turn_measured,
        (SELECT recovery.id FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id = unit.id ORDER BY recovery.ordinal DESC LIMIT 1) AS recovery_plan_id,
        (${localStepPolicy}) AS local_step_policy_id,
        ${recoveryParent} AS recovery_parent_job_id,${publicationRecovery} AS publication_recovery,
        CASE WHEN ${pendingBudgetExtension}
          THEN LEAST(
            ${effectiveBudget} - unit.active_seconds,
            (SELECT extension.extension_seconds
             FROM progressive_cfd_budget_extensions extension
             WHERE extension.unit_id = unit.id AND extension.state = 'pending'
             LIMIT 1)
          )
          ELSE ${effectiveBudget} - unit.active_seconds
        END AS remaining_active_seconds,
        (SELECT extension.unit_id FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id AND extension.state = 'pending' LIMIT 1) AS budget_extension_id,
        (SELECT extension.source_result_attempt_id FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id AND extension.state = 'pending' LIMIT 1) AS budget_extension_result_attempt_id,
        (SELECT extension.source_engine_job_id FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id AND extension.state = 'pending' LIMIT 1) AS budget_extension_engine_job_id,
        (SELECT extension.source_engine_case_slug FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id AND extension.state = 'pending' LIMIT 1) AS budget_extension_case_slug,
        (SELECT extension.extension_seconds FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id AND extension.state = 'pending' LIMIT 1) AS budget_extension_seconds
      FROM selected JOIN progressive_cfd_units unit ON unit.id = selected.id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
      JOIN polar_analysis_targets target ON target.id = work.target_id
    `);
    let candidates: Record<string,unknown>[] = !firstWake && candidatePrefix
      ? await readSelectedUnit(candidatePrefix.selected, candidatePrefix.heads)
      : [];
    // Probe only exact reviewed IDs in the winning low FAST campaign. The
    // shared guard rechecks its actual page, quota, ownership and all ordinary
    // fences. Finding a grant never requires sorting the fresh queue.
    if (firstWake && fastOnly && campaign.fast_high===false && wakeSolver &&
        (!input.allowedSolverFamilies || input.allowedSolverFamilies.includes("simpleFoam"))) {
      const {tryFirstWakeGrant}=await import("./progressive-first-wake-policy");
      const heads=await connection.execute(sql`SELECT g.unit_id FROM progressive_first_wake_grants g
        WHERE g.review_sha256=${firstWake} AND NOT EXISTS (SELECT FROM progressive_first_wake_claims c WHERE c.unit_id=g.unit_id)
        ORDER BY g.position LIMIT 48`);
      for (const head of heads) {
        const reviewed=await tryFirstWakeGrant(connection,firstWake,wakeSolver,String(head.unit_id),async tx=>{
          const [offer]=await readSelectedUnit(sql`selected AS MATERIALIZED (
            SELECT unit.id ${candidateFrom} WHERE unit.id=${head.unit_id}::uuid
              AND ${firstWakeFreshSql(firstWake)} AND ${candidateGuard}
            LIMIT 1 FOR UPDATE OF generation,work,unit SKIP LOCKED)`,undefined,true,tx);
          return offer;
        });
        if (reviewed) { candidates=[reviewed]; break; }
      }
    }
    if (!firstWake && fastOnly && campaign.fast_high===false && wakeSolver &&
        (!input.allowedSolverFamilies || input.allowedSolverFamilies.includes("simpleFoam"))) {
      const heads = await connection.execute(fastWakeHeadsSql(
        String(campaign.id),String(campaign.current_plan_revision_id),String(epoch.id),wakeSolver,pilot?.plan.wakeReviewSha256));
      if (heads.length) {
        const { tryFastWakeGrant } = await import("./progressive-fast-wake-policy");
        for (const head of heads) {
          const reviewed = await tryFastWakeGrant(connection,wakeSolver,async tx => {
            const [offer] = await readSelectedUnit(sql`selected AS MATERIALIZED (
              SELECT unit.id ${candidateFrom}
              WHERE unit.id=${head.unit_id}::uuid AND (unit.attempts=1 ${paidWake ? sql`OR ${paidWake}` : sql``}) AND target.mach>=0 AND target.mach<1
                AND ${candidateGuard}
              LIMIT 1 FOR UPDATE OF generation, work, unit SKIP LOCKED
            )`,undefined,true,tx);
            return offer;
          }, registered && "pilot" in registered ? registered.id : null);
          if (reviewed) {
            candidates = [reviewed];
            break;
          }
        }
      }
    }
    // A grant can only select a current clean nomination in the winning
    // low campaign. All ordinary guards, including a preferred work ID,
    // are repeated before the pilot gets a single fresh attempt.
    if (!candidates.length && fastOnly && campaign.fast_high===false && rhoSolver &&
        (!input.allowedSolverFamilies || input.allowedSolverFamilies.includes("rhoSimpleFoam"))) {
      const heads = await connection.execute(cohortDigest ? sql`
        SELECT m.unit_id FROM progressive_fast_rho_cohort_members m
        JOIN progressive_fast_pass_targets page ON page.work_id=m.work_id AND NOT page.dirty
          AND NOT page.high AND m.unit_id=ANY(page.ready_ids)
        JOIN progressive_cfd_units u ON u.id=m.unit_id AND u.work_id=m.work_id
          AND u.state='pending' AND u.attempts=0 AND u.active_seconds=0
        WHERE m.review_sha256=${cohortDigest} AND m.attempt_token IS NULL
        ORDER BY m.position LIMIT ${RHO_TAIL_LIMIT}` : sql`
        SELECT permit.unit_id FROM ${family.policies} policy
        JOIN ${family.grants} permit USING(review_sha256)
        WHERE policy.plan_revision_id=${campaign.current_plan_revision_id}::uuid
          AND policy.review->>'recipe'=${family.recipe}
          ${pilot ? sql`AND policy.review_sha256=${rhoDigest}` : sql``}
          AND permit.unit_id IN (${rhoTailOffersSql(rhoSolver,rhoKind)})
        ORDER BY permit.position LIMIT ${RHO_TAIL_LIMIT}`);
      if (heads.length) {
        const { tryRhoTailGrant } = await import("./progressive-fast-rho-tail-policy");
        for (const head of heads) {
          const reviewed = await tryRhoTailGrant(connection,rhoSolver,async tx => {
            const [offer] = await readSelectedUnit(sql`selected AS MATERIALIZED (
              SELECT unit.id ${candidateFrom}
              WHERE unit.id=${head.unit_id}::uuid AND unit.attempts=0 AND unit.active_seconds=0
                AND ${candidateGuard}
              LIMIT 1 FOR UPDATE OF generation, work, unit SKIP LOCKED
            )`,undefined,true,tx);
            return offer;
          },rhoKind,cohortDigest);
          if (reviewed) {
            candidates = [reviewed];
            break;
          }
        }
      }
    }
    // Never enter the general fresh/retry selector from a dedicated window,
    // including when a reviewed head was locked, stale, disabled or exhausted.
    if (!candidates.length && !pilot) candidates = await readSelectedUnit(selected);
    let [unit] = candidates as unknown as Array<{
      id: string;
      work_id: string;
      generation_id: string;
      target_id: string;
      revision_id: string;
      stage: 2 | 3;
      purpose: string;
      attempts: number;
      active_seconds: number;
      precise_turn_measured: boolean | null;
      aoa_deg: number;
      recipe: Record<string, unknown>;
      physical: AnalysisPhysical;
      remaining_active_seconds: number;
      recovery_plan_id: string | null;
      local_step_policy_id: string | null;
      recovery_parent_job_id: string | null;
      publication_recovery: boolean;
      budget_extension_id: string | null;
      budget_extension_result_attempt_id: string | null;
      budget_extension_engine_job_id: string | null;
      budget_extension_case_slug: string | null;
      budget_extension_seconds: number | null;
      wake: boolean | null;
      rhoPilot?: RhoPilotKind;
      retry_after?: string | Date | null;
      source_snapshot?: { engine?: unknown; scheduling?: { solverProcesses?: number | null } };
      spare_scope?: boolean;
    }>;
    if (!unit) return null;
    if (pilot) {
      if (!fastOnly || campaign.fast_high!==false || unit.stage!==2 || unit.generation_id!==pilot.plan.generationId ||
          (unit.wake ? unit.rhoPilot || !pilot.plan.wakeUnitIds.includes(unit.id)
                     : unit.rhoPilot!==rhoKind || (!cohortDigest &&
                       !(family.selector ? pilot.plan.gasUnitIds : pilot.plan.rhoUnitIds)?.includes(unit.id)))) return null;
      // Serialize with end/replacement, including a standalone claim. Do not
      // wait for a solver lock while holding the campaign and admission gate.
      const [locked] = await connection.execute(sql`SELECT id FROM registered_remote_solvers
        WHERE id=${pilot.plan.solverId}::uuid FOR UPDATE SKIP LOCKED`);
      if (!locked) return null;
      const current = await registeredWindowForNewClaim(connection,pilot.plan.solverId,true);
      if (!current || !("pilot" in current) || current.id!==registered!.id ||
          (cohortDigest && (current.pilot.plan.version===3 || current.pilot.plan.version===7 || current.pilot.plan.version!==pilot.plan.version ||
            current.pilot.plan.cohortReviewSha256!==cohortDigest)) ||
          (unit.wake ? current.pilot.fastWakeVersion!==1 : current.pilot[family.capability]!==family.version)) return null;
    }
    // Resolve ALL policy keys through the unchanged ordinary selector first.
    // Only its ordinary low-precise partition may exchange ordinal order for
    // a completion opportunity. Checkpoint/material and measured turns never
    // consume this cursor, nor do pinned claims or same-target batch fills.
    const completionTurn = alternateLowPrecise && unit.precise_turn_measured === false;
    let steadyVacancyDiversion: SteadyVacancyDiversion | undefined;
    let nextCompletionCursor: PreciseCompletionCursor | null = null;
    if (completionTurn) {
      const saved = turn?.precise_completion_cursor as Partial<PreciseCompletionCursor> | undefined;
      // Independent scope tags matter during rolling upgrades: older apps
      // update the stage/class row's plan/epoch without knowing this column.
      const current = saved?.version === 1 && saved.epochId === String(epoch.id)
        && saved.planRevisionId === String(campaign.current_plan_revision_id) ? saved : undefined;
      const completionOpportunity = current?.lastCompletion !== true;
      nextCompletionCursor = {
        version: 1, epochId: String(epoch.id), planRevisionId: String(campaign.current_plan_revision_id),
        lastCompletion: completionOpportunity,
        generationId: current?.generationId ?? null, targetId: current?.targetId ?? null,
      };
      if (completionOpportunity) {
        const winner = unit;
        const family = (winner.recipe.selection as { solver?: unknown } | undefined)?.solver;
        const pressure = input.remoteSteadyVacancyPressure;
        const freshWinner = winner.attempts === 0 && winner.active_seconds === 0
          && winner.recovery_plan_id === null && winner.recovery_parent_job_id === null;
        const spareWinner = spareHint && pressure!==undefined && pressure.solverId===input.remoteSolverId
          && pressure.free===input.remoteSpareSlots && pressure.steady<8 && winner.spare_scope === true
          && winner.publication_recovery !== true
          && winner.retry_after === null && winner.source_snapshot?.engine != null && winner.source_snapshot.scheduling != null
          && winner.source_snapshot.scheduling.solverProcesses == null
          && ["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(String(family))
          && (winner.recipe.timeCoordinate === undefined || winner.recipe.timeCoordinate === "physical_time_seconds");
        const diversion = spareWinner && !freshWinner && winner.recovery_plan_id !== null
          && ["pimpleFoam","rhoPimpleFoam"].includes(String(family))
          ? await firstOrdinaryRecoveryDiversion(connection, { unitId: String(winner.id),
              campaignId: String(campaign.id),generationId: String(winner.generation_id),pressure: pressure! }) : undefined;
        const spareSlots = spareWinner && (freshWinner || diversion)
          ? Math.min(input.remoteSpareSlots!, 8-pressure!.steady) : null;
        const capacity = Math.min(input.maximumUnits ?? 1, MAX_PRECISE_CFD_BATCH_UNITS);
        const cursor = current?.generationId === winner.generation_id ? current.targetId : null;
        // Two disjoint index ranges implement wrap, with at most 64 work
        // scopes in total. Expensive unit/attempt predicates run only AFTER
        // this bounded discovery, never in the traversal or a campaign sort.
        const scopes = async (after: boolean, limit: number) => connection.execute(sql`
          SELECT work.id, work.target_id FROM progressive_work work
          WHERE work.generation_id=${winner.generation_id}::uuid AND work.stage=3 AND work.state='pending'
            ${cursor ? (after ? sql`AND work.target_id > ${cursor}` : sql`AND work.target_id <= ${cursor}`) : sql``}
          ORDER BY work.target_id, work.id LIMIT ${limit}
        `);
        const heads = [...await scopes(true, PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT)];
        if (cursor && heads.length < PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT)
          heads.push(...await scopes(false, PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT - heads.length));
        nextCompletionCursor.generationId = winner.generation_id;
        nextCompletionCursor.targetId = cursor ?? null;
        if (heads.length) {
          const summaries = await connection.execute(sql`
            /* bounded precise completion summaries: indexed per-work counts */
            SELECT work.id, work.target_id, cardinality(scope.angles) AS total,
              ${spareSlots !== null ? sql`revision.snapshot->'engine' AS spare_engine,
                revision.snapshot#>'{scheduling,solverProcesses}' AS spare_processes,
                (SELECT ${effectiveRecipe} FROM progressive_cfd_units unit WHERE unit.work_id=work.id
                  AND unit.state='pending' ORDER BY unit.ordinal LIMIT 1) AS spare_recipe,` : sql``}
              (SELECT count(*)::int FROM (SELECT 1 FROM progressive_cfd_units done
                WHERE done.work_id=work.id AND done.state='complete' LIMIT ${COMPLETION_GRID_LIMIT + 1}) completed) AS completed,
              (SELECT count(*)::int FROM (SELECT 1 FROM progressive_cfd_units pending
                WHERE pending.work_id=work.id AND pending.state='pending' LIMIT ${COMPLETION_GRID_LIMIT + 1}) remaining) AS remaining
            FROM unnest(ARRAY[${sql.join(heads.map(head => sql`${head.id}::uuid`), sql`, `)}]) head(id)
            JOIN progressive_work work ON work.id=head.id
            JOIN progressive_generation_targets scope ON scope.generation_id=work.generation_id AND scope.target_id=work.target_id
            JOIN polar_analysis_targets target ON target.id=work.target_id
            ${spareSlots !== null ? sql`JOIN progressive_generations generation ON generation.id=work.generation_id
              JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id` : sql``}
            WHERE cardinality(scope.angles) BETWEEN ${spareSlots !== null ? 1 : 2} AND ${COMPLETION_GRID_LIMIT}
              AND target.mach >= 0 AND target.mach < 1
          `);
          const spareCandidates = new Set(spareSlots === null ? [] : summaries.filter(row => row.spare_recipe != null
            && canonicalAnalysisJson(row.spare_engine) === canonicalAnalysisJson(winner.source_snapshot!.engine)
            && fittingSpareSteady(row.spare_recipe as Record<string, unknown>, row.spare_processes, spareSlots))
            .map(row => String(row.id)));
          const ranked = summaries.filter(row => (Number(row.completed) > 0 || spareCandidates.has(String(row.id))) && Number(row.remaining) > 0
            && Number(row.completed) + Number(row.remaining) === Number(row.total));
          ranked.sort((a, b) => Number(spareCandidates.has(String(b.id))) - Number(spareCandidates.has(String(a.id)))
            || Number(Number(b.remaining) <= capacity) - Number(Number(a.remaining) <= capacity)
            || (Number(a.remaining) <= capacity ? Number(a.remaining) - Number(b.remaining)
              : Number(b.completed) / Number(b.total) - Number(a.completed) / Number(a.total))
            || String(a.target_id).localeCompare(String(b.target_id)));
          const potential = new Set(ranked.map(row => String(row.id)));
          const oldest = heads.find(head => potential.has(String(head.id)));
          // Spend one exact probe on the oldest undispatched candidate, then
          // at most two on the best completion alternatives. Ranking alone can
          // repeatedly rediscover the same unclaimable leaders. Advancing only
          // the examined/cheaply rejected contiguous prefix guarantees progress
          // through them without hiding a later target behind that prefix.
          const alternatives = oldest ? [ranked.find(row => row.id === oldest.id)!,
            ...ranked.filter(row => row.id !== oldest.id).slice(0, PROGRESSIVE_CFD_COMPLETION_EXACT_LIMIT - 1)] : [];
          const examined = new Set<string>();
          const qualified = new Map<string, string>();
          const unavailable = new Error("completion remainder no longer homogeneous and claimable");
          for (const scope of alternatives) {
            const spareCandidate = spareCandidates.has(String(scope.id));
            examined.add(String(scope.id));
            try {
              const id = await connection.transaction(async tx => {
                // Exact guards and row locks for EVERY remaining angle. A
                // nonlocal checkpoint, foreign owner, future retry, exhausted
                // allocation, leased/locked angle, class or purpose mismatch
                // rejects the entire opportunity and releases its probe locks.
                const remainder = await tx.execute(sql`
                  /* bounded precise completion exact alternative */
                  WITH ${admission}${cohortReadiness}
                  SELECT unit.id, unit.ordinal, unit.aoa_deg, unit.attempts, scope.angles, ${effectiveRecipe} AS recipe,
                    ${effectiveBudget} - unit.active_seconds AS remaining_active_seconds,
                    unit.active_budget_seconds - unit.active_seconds AS ordinary_fill_seconds,
                    ${recoveryParent} AS recovery_parent_job_id
                  ${candidateFrom}
                  JOIN progressive_generation_targets scope ON scope.generation_id=work.generation_id AND scope.target_id=work.target_id
                  WHERE work.id=${scope.id}::uuid AND ${candidateGuard}
                    AND work.generation_id=${winner.generation_id}::uuid AND work.stage=3
                    AND target.mach >= 0 AND target.mach < 1 AND unit.purpose='precise'
                    AND NOT ${pendingBudgetExtension} AND NOT ${progressiveCfdMaterialDomainRecoveryAvailableSql("unit")}
                    AND NOT ${measuredSteady}
                    ${spareCandidate ? sql`AND unit.attempts=0 AND unit.active_seconds=0
                      AND ${recoveryParent} IS NULL AND NOT ${publicationRecovery}` : sql``}
                    AND unit.retry_after IS NOT DISTINCT FROM
                      (SELECT retry_after FROM progressive_cfd_units WHERE id=${winner.id}::uuid)
                  ORDER BY unit.ordinal LIMIT ${COMPLETION_GRID_LIMIT + 1}
                  FOR UPDATE OF generation, work, unit SKIP LOCKED
                `);
                const first = remainder[0];
                if (!first || remainder.length !== Number(scope.remaining)
                    || remainder.some(row => row.aoa_deg !== (row.angles as number[])[Number(row.ordinal)]))
                  throw unavailable;
                if (spareCandidate && remainder.some(row => !fittingSpareSteady(
                  row.recipe as Record<string, unknown>, scope.spare_processes, spareSlots!))) throw unavailable;
                const compatible = remainder.filter(row => canonicalAnalysisJson(row.recipe) === canonicalAnalysisJson(first.recipe)
                  && row.recovery_parent_job_id === first.recovery_parent_job_id
                  && (input.solverBudgetVersion === 2 || row.ordinary_fill_seconds === first.remaining_active_seconds));
                if (compatible.length < Math.min(capacity, remainder.length)) throw unavailable;
                return String(first.id);
              });
              qualified.set(String(scope.id), id);
            } catch (error) {
              if (error !== unavailable) throw error;
            }
          }
          for (const head of heads) {
            if (potential.has(String(head.id)) && !examined.has(String(head.id))) break;
            nextCompletionCursor.targetId = String(head.target_id);
          }
          const chosen = ranked.find(row => qualified.has(String(row.id)));
          if (chosen) {
            // Qualifying probes hold locks on this same backend, including
            // any original ordinary head. SKIP LOCKED skips other backends'
            // locks, so these locks neither remove nor reorder normal fills.
            // Only the chosen target is leased by the unchanged batch filler.
            const [replacement] = await readSelectedUnit(sql`selected AS MATERIALIZED (
              SELECT ${qualified.get(String(chosen.id))!}::uuid AS id)`, undefined, false);
            if (replacement) {
              unit = replacement as typeof winner;
              if (spareCandidates.has(String(chosen.id))) steadyVacancyDiversion=diversion;
            }
          }
        }
        // A recovery miss must not spend its diversion or completion turn.
        if (diversion && !steadyVacancyDiversion) nextCompletionCursor=null;
      }
    }
    // Only specialize the ordinary winner, never reorder or rescan for it.
    // No restricted window, fill, diversion, extension or retry can opt in.
    const rollout = !registered && !input.sameTarget && !input.preferredWorkId && !input.checkpointContinuationsOnly &&
      input.requireSweeperEnabled && input.remoteSolverId && input.owner===`remote-progressive-${input.remoteSolverId}` &&
      input.solverBudgetVersion===2 && input.fastRhoTailV2Version===2 && input.fastRhoRolloutVersion===1 &&
      fastOnly && campaign.fast_high===false && unit.stage===2 && !unit.wake && !unit.rhoPilot && !steadyVacancyDiversion &&
      !unit.budget_extension_id && !unit.local_step_policy_id && !unit.recovery_plan_id && !unit.recovery_parent_job_id &&
      !unit.publication_recovery && unit.attempts===0 && unit.remaining_active_seconds===900 &&
      unit.physical.flow.speedMps===90 && (unit.recipe.selection as {solver?:string})?.solver==="rhoSimpleFoam"
      ? await (await import("./progressive-fast-rho-rollout")).ordinaryCompactOffer(
        connection,input.remoteSolverId,unit.generation_id,unit.id) : null;
    const token = randomUUID();
    const enabledGuard = input.requireSweeperEnabled
      ? sql`AND EXISTS (SELECT 1 FROM sweeper_state WHERE id = 1 AND enabled)`
      : sql``;
    // Revalidate after the campaign, generation, work and unit locks. A
    // planner refresh or lease-triggered invalidation requires a new clean
    // page. This applies to same-target fills just like the first claim.
    const recheckPass = campaign.fast_pass === true ? sql`AND EXISTS (
      SELECT FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
      WHERE work.id = unit.work_id AND generation.campaign_id = ${campaign.id}::uuid
        AND ${fastPassAllowsUnitSql(true,paidWake)}
    )` : sql``;
    const [leased] = await connection.execute(sql`
      ${campaign.fast_pass === true ? sql`WITH ${fastPassFrontierSql(String(epoch.id))}` : sql``}
      UPDATE progressive_cfd_units AS unit SET state = 'leased', lease_token = ${token}, lease_owner = ${input.owner},
        lease_until = clock_timestamp() + ${input.leaseSeconds} * interval '1 second', attempts = attempts + 1,
        error = CASE WHEN retry_after IS NOT NULL THEN NULL ELSE error END, retry_after = NULL
      WHERE unit.id = ${unit.id} AND ${unit.wake ? sql`unit.state IN ('pending','gap') AND unit.attempts=${unit.attempts}` : sql`unit.state='pending'`}
        ${unit.rhoPilot ? sql`AND unit.attempts=0 AND unit.active_seconds=0 AND
          ${cohortDigest ? cohortOffer : sql`unit.id IN (${rhoTailOffersSql(rhoSolver,rhoKind)})`}`
          : fastOnly && unit.attempts===0 ? sql`AND ${ordinaryFresh}` : sql``}
        AND ${diagnosticReviewsCleared} ${enabledGuard} ${recheckPass}
        ${unit.stage===2 ? sql`AND ${compactUnspent}` : sql``}
      RETURNING unit.id
    `);
    if (!leased) return null;
    await connection.execute(sql`
      INSERT INTO progressive_cfd_attempts (token, unit_id, owner, lease_until)
      SELECT ${token}, id, lease_owner, lease_until FROM progressive_cfd_units WHERE id = ${unit.id}
    `);
    if (rollout) {
      await (await import("./progressive-fast-rho-rollout")).spendOrdinaryCompact(connection,rollout,token);
    } else if (cohortDigest && pilot && (unit.rhoPilot==="rho_tail" || unit.rhoPilot==="rho_tail_v2" || unit.rhoPilot==="finite_d")) {
      const [spent] = await connection.execute(sql`
        UPDATE progressive_fast_rho_cohort_members m
        SET window_id=${registered!.id}::uuid,attempt_token=${token}::uuid
        FROM progressive_fast_rho_cohorts c
        WHERE m.unit_id=${unit.id}::uuid AND m.review_sha256=${cohortDigest} AND m.attempt_token IS NULL
          AND c.review_sha256=m.review_sha256 AND c.solver_id=${rhoSolver}::uuid
          AND c.header->>'policy'=${pilot.plan.policy} AND c.header->>'recipe'=${family.recipe}
          AND clock_timestamp()<${pilot.plan.expiresAt}::timestamptz AND c.expires_at>clock_timestamp()
          AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
        RETURNING m.attempt_token`);
      if (!spent) throw Error("FAST rho cohort closed before attempt creation");
    } else if (unit.rhoPilot) {
      if (unit.rhoPilot==="rho_tail_v2" || unit.rhoPilot==="finite_d") throw Error("Compact FAST requires an exact cohort spend");
      const [spent] = await connection.execute(sql`
        INSERT INTO ${family.claims}(unit_id,attempt_token)
        SELECT permit.unit_id,${token}::uuid FROM ${family.grants} permit
        JOIN ${family.policies} policy USING(review_sha256)
        WHERE permit.unit_id=${unit.id}::uuid AND policy.solver_id=${rhoSolver}::uuid
          ${pilot ? sql`AND policy.review_sha256=${rhoDigest} AND clock_timestamp()<${pilot.plan.expiresAt}::timestamptz` : sql``}
          AND policy.expires_at>clock_timestamp() AND NOT EXISTS (
            SELECT FROM ${family.disables} closed WHERE closed.review_sha256=permit.review_sha256)
        RETURNING attempt_token`);
      if (!spent) throw Error("FAST rho tail review closed before attempt creation");
    }
    if (unit.wake && firstWake && pilot?.plan.version===7) {
      const [spent]=await connection.execute(sql`INSERT INTO progressive_first_wake_claims(unit_id,attempt_token,window_id)
        SELECT g.unit_id,${token}::uuid,${registered!.id}::uuid FROM progressive_first_wake_grants g
        JOIN progressive_first_wake_policies p USING(review_sha256)
        WHERE g.unit_id=${unit.id}::uuid AND g.review_sha256=${firstWake} AND p.solver_id=${wakeSolver}::uuid
          AND p.expires_at>clock_timestamp() AND ${pilot.plan.expiresAt}::timestamptz>clock_timestamp()
          AND NOT EXISTS (SELECT FROM progressive_first_wake_disables d WHERE d.review_sha256=p.review_sha256)
        RETURNING attempt_token`);
      if (!spent) throw Error("First-attempt list closed before atomic spend");
    } else if (unit.wake) {
      const [spent] = await connection.execute(sql`
        INSERT INTO progressive_fast_wake_claims(unit_id,attempt_token)
        SELECT permit.unit_id,${token}::uuid FROM progressive_fast_wake_grants permit
        JOIN progressive_fast_wake_policies policy USING(review_sha256)
        WHERE permit.unit_id=${unit.id}::uuid AND policy.solver_id=${wakeSolver}::uuid
          AND ${unit.attempts===2 && paidWake ? paidWakePolicySql(sql`policy`)
            : sql`NOT (policy.review->'scope' ? 'history')`}
          ${pilot ? sql`AND policy.review_sha256=${pilot.plan.wakeReviewSha256} AND clock_timestamp()<${pilot.plan.expiresAt}::timestamptz` : sql``}
          AND policy.expires_at>clock_timestamp() AND NOT EXISTS (
            SELECT FROM progressive_fast_wake_disables closed WHERE closed.review_sha256=permit.review_sha256)
        RETURNING attempt_token`);
      if (!spent) throw Error("FAST wake review closed before attempt creation");
    }
    if (unit.budget_extension_id) {
      const [claimedExtension] = await connection.execute(sql`
        UPDATE progressive_cfd_budget_extensions
        SET state = 'claimed', claim_attempt_token = ${token}::uuid, claimed_at = clock_timestamp()
        WHERE unit_id = ${unit.id}::uuid AND state = 'pending'
        RETURNING unit_id
      `);
      if (!claimedExtension)
        throw new Error(
          "Progressive budget extension was claimed by another attempt",
        );
    }
    if (unit.recovery_plan_id)
      await connection.execute(sql`
        INSERT INTO progressive_cfd_recovery_claims (attempt_token, recovery_plan_id)
        VALUES (${token}, ${unit.recovery_plan_id})
      `);
    if (unit.local_step_policy_id)
      await connection.execute(sql`
        INSERT INTO progressive_cfd_local_step_claims(attempt_token,policy_id)
        VALUES(${token},${unit.local_step_policy_id})
      `);
    if (unit.publication_recovery)
      await connection.execute(sql`INSERT INTO progressive_publication_recovery_claims(unit_id,attempt_token)
        VALUES(${unit.id}::uuid,${token}::uuid)`);
    const mach = unit.physical.derived.mach;
    const stageTurn = alternateLowStages && mach != null && mach >= 0 && mach < 1
      && ((unit.stage === 2 && unit.purpose === "initial" && unit.attempts > 0)
        || (unit.stage === 3 && unit.purpose === "precise"));
    if (stageTurn || unit.precise_turn_measured !== null)
      await connection.execute(sql`
        INSERT INTO progressive_cfd_claim_turns(campaign_id,epoch_id,plan_revision_id,last_stage,last_precise_measured,precise_completion_cursor)
        VALUES(${campaign.id}::uuid,${epoch.id}::uuid,${campaign.current_plan_revision_id}::uuid,
          ${stageTurn ? unit.stage : turn?.last_stage ?? 3}, ${unit.precise_turn_measured ?? lastMeasured},
          ${JSON.stringify(nextCompletionCursor ?? {})}::jsonb)
        ON CONFLICT(campaign_id) DO UPDATE SET epoch_id=excluded.epoch_id,
          plan_revision_id=excluded.plan_revision_id,last_stage=excluded.last_stage,
          last_precise_measured=excluded.last_precise_measured,
          precise_completion_cursor=CASE WHEN ${nextCompletionCursor !== null}
            THEN excluded.precise_completion_cursor ELSE progressive_cfd_claim_turns.precise_completion_cursor END
        WHERE (progressive_cfd_claim_turns.epoch_id, progressive_cfd_claim_turns.plan_revision_id,
          progressive_cfd_claim_turns.last_stage, progressive_cfd_claim_turns.last_precise_measured) IS DISTINCT FROM
          (excluded.epoch_id, excluded.plan_revision_id, excluded.last_stage, excluded.last_precise_measured)
          OR (${nextCompletionCursor !== null} AND progressive_cfd_claim_turns.precise_completion_cursor IS DISTINCT FROM excluded.precise_completion_cursor)
      `);
    return {
      id: unit.id,
      workId: unit.work_id,
      generationId: unit.generation_id,
      campaignId: String(campaign.id),
      epochId: String(epoch.id),
      targetId: unit.target_id,
      revisionId: unit.revision_id,
      stage: unit.stage,
      alpha: unit.aoa_deg,
      token,
      owner: input.owner,
      recipe: rollout?.variant ?? unit.recipe,
      ...(rollout ? {fastRhoRollout:rollout.binding} : {}),
      physical: unit.physical,
      remainingActiveSeconds: unit.remaining_active_seconds,
      recoveryPlanId: unit.recovery_plan_id,
      recoveryParentJobId: unit.recovery_parent_job_id,
      localStepPolicyId: unit.local_step_policy_id,
      ...(steadyVacancyDiversion ? { steadyVacancyDiversion } : {}),
      ...(maintenance ? { steadyMaintenanceWindowId: shortOnly.id } : {}),
      ...(pilot ? {fastPilot:{windowId:registered!.id,solverId:pilot.plan.solverId,
        ...(pilot.plan.version===6 ? {finiteD:{engineBuild:pilot.plan.engineBuild,
          applicationSha256:pilot.plan.applicationSha256}} : {})}} : {}),
      budgetExtension: unit.budget_extension_id
        ? {
            id: unit.budget_extension_id,
            sourceResultAttemptId: unit.budget_extension_result_attempt_id!,
            engineJobId: unit.budget_extension_engine_job_id!,
            engineCaseSlug: unit.budget_extension_case_slug!,
            extensionSeconds: Number(unit.budget_extension_seconds),
          }
        : null,
    };
  });
}

export async function claimProgressiveCfdBatch(
  db: DB,
  input: {
    owner: string;
    leaseSeconds: number;
    maximumUnits?: number;
    requireSweeperEnabled?: boolean;
    allowedSolverFamilies?: readonly ProgressiveSolverFamily[];
    allowPhysicalTime?: boolean;
    solverBudgetVersion?: number | null;
    localTimeStepVersion?: number | null;
    fastWakeVersion?: number | null;
    fastFiniteDVersion?: number | null;
    fastRhoTailVersion?: number | null;
    fastRhoTailV2Version?: number | null;
    fastRhoRolloutVersion?: number | null;
    fastGasSelectorVersion?: number | null;
    fastGasSelectorV2Version?: number | null;
    remoteSolverId?: string;
    checkpointContinuationsOnly?: boolean;
    allowCheckpointContinuations?: boolean;
    campaignLockMode?: "skip" | "wait";
    acquireAdmissionAfterCampaign?: boolean;
    preferredWorkId?: string;
    remoteSpareSlots?: number;
    remoteSteadyVacancyPressure?: SteadyVacancyPressure;
  },
): Promise<ProgressiveCfdLease[]> {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    if (!input.acquireAdmissionAfterCampaign && !(await tryProgressiveAdmissionLock(connection))) return [];
    const first = await claimProgressiveCfdUnit(connection, {
      ...input, maximumUnits: input.maximumUnits ?? MAX_PRECISE_CFD_BATCH_UNITS,
    });
    if (!first) {
      // Release any campaign/advisory locks from the empty first pass before
      // its caller retries using the normal waiting campaign selector.
      if (input.acquireAdmissionAfterCampaign) throw emptyRegisteredBatch;
      return [];
    }
    const requested =
      input.maximumUnits ?? progressiveCfdBatchMaximum(first.stage);
    if (!Number.isInteger(requested) || requested < 1 || requested > 512)
      throw new Error("Invalid bounded CFD batch size");
    const maximum = first.steadyMaintenanceWindowId
      ? Math.min(requested, STEADY_MAINTENANCE_MAX_CASES) : requested;
    const batch = [first];
    while (!first.budgetExtension && first.recipe.recipe_id!==FAST_FINITE_D_RECIPE && !rhoTailRecipeVersion(first.recipe.recipe_id) &&
           !gasSelectorRecipeVersion(first.recipe.recipe_id) &&
      (first.recipe.mesh as { mesher?: string } | undefined)?.mesher !== FAST_WAKE_MESHER &&
      batch.length < maximum) {
      const next = await claimProgressiveCfdUnit(connection, {
        ...input,
        acquireAdmissionAfterCampaign: false,
        sameTarget: {
          generationId: first.generationId,
          targetId: first.targetId,
          recipe: first.recipe,
          remainingActiveSeconds: first.remainingActiveSeconds,
          recoveryParentJobId: first.recoveryParentJobId,
        },
      });
      if (!next) break;
      if (next.steadyMaintenanceWindowId !== first.steadyMaintenanceWindowId
          || (first.steadyMaintenanceWindowId && next.workId !== first.workId))
        throw emptyRegisteredBatch;
      batch.push(next);
      if (next.budgetExtension) break;
    }
    const registered = input.remoteSolverId
      ? await registeredWindowForNewClaim(connection, input.remoteSolverId)
      : null;
    if (registered && "pilot" in registered) {
      if (first.fastPilot?.windowId!==registered.id || batch.length!==1) throw emptyRegisteredBatch;
      return batch;
    }
    if (first.fastPilot || (first.fastRhoRollout && (registered || batch.length!==1))) throw emptyRegisteredBatch;
    const shortOnly = registered;
    if ((shortOnly?.plan.version === 2 ? shortOnly.id : undefined) !== first.steadyMaintenanceWindowId)
      throw emptyRegisteredBatch;
    if (shortOnly && isRegisteredShortWorkOnlyTargetedPolicy(shortOnly.plan.policy)) {
      // SKIP LOCKED may have left an otherwise eligible sibling unclaimed.
      // Recheck every remaining member against this batch's exact unbound
      // tokens before committing any lease, attempt, recovery claim or turn.
      const [group] = await connection.execute(sql`
        SELECT (${registeredShortWorkOnlyCandidateSql({
          policy: shortOnly.plan.policy, solverId: input.remoteSolverId,
          recipe: progressiveCfdUnitRecipeSql(), budget: progressiveCfdEffectiveBudgetSql(sql`unit`),
          recoveryParent: sql`(SELECT recovery.parent_job_id FROM progressive_cfd_recovery_plans recovery
            WHERE recovery.unit_id=unit.id ORDER BY recovery.ordinal DESC LIMIT 1)`,
          maximumCases: Math.min(maximum, SHORT_WORK_ONLY_MAX_CASES),
          requireUniformBudget: input.solverBudgetVersion !== 2,
          eligibleUnit: sql`false`,
          allowClaimed: sql`unit.state='leased' AND unit.lease_owner=${input.owner}
            AND unit.lease_until>clock_timestamp()
            AND unit.lease_token IN (${sql.join(batch.map(lease => sql`${lease.token}::uuid`), sql`, `)})
            AND EXISTS (SELECT FROM progressive_cfd_attempts claimed
              WHERE claimed.token=unit.lease_token AND claimed.unit_id=unit.id
                AND claimed.owner=unit.lease_owner AND claimed.outcome='running' AND claimed.sim_job_id IS NULL)`,
        })}) AS eligible
        FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        WHERE unit.id=${first.id}::uuid AND work.id=${first.workId}::uuid
      `);
      if (group?.eligible !== true) throw emptyRegisteredBatch;
    }
    return batch.sort((left, right) => left.alpha - right.alpha);
  }).catch((error: unknown) => {
    if (error === emptyRegisteredBatch) return [];
    throw error;
  });
}

export async function cancelObsoleteProgressiveCfdUnits(
  db: DB,
  campaignId?: string,
): Promise<void> {
  await db.execute(sql`
    UPDATE progressive_cfd_attempts attempt SET outcome = 'cancelled', finished_at = clock_timestamp(),
      error = 'campaign stopped, plan superseded or calculation epoch replaced'
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_generations generation ON generation.id = work.generation_id
    WHERE attempt.unit_id = unit.id AND attempt.outcome = 'running' AND generation.status = 'cancelled'
      AND attempt.sim_job_id IS NULL
      ${campaignId ? sql`AND generation.campaign_id = ${campaignId}` : sql``}
  `);
  await db.execute(sql`
    UPDATE progressive_cfd_units unit SET state = 'cancelled', lease_token = NULL, lease_owner = NULL, lease_until = NULL,
      error = 'campaign stopped, plan superseded or calculation epoch replaced'
    FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
    WHERE unit.work_id = work.id AND generation.status = 'cancelled' AND unit.state IN ('pending', 'leased', 'blocked')
      ${campaignId ? sql`AND generation.campaign_id = ${campaignId}` : sql``}
  `);
}

export async function heartbeatProgressiveCfdUnit(
  db: DB,
  lease: ProgressiveCfdLease,
  input: {
    attemptActiveSeconds: number;
    leaseSeconds: number;
  },
): Promise<{ remainingActiveSeconds: number; stopRequired: boolean }> {
  if (
    !Number.isFinite(input.attemptActiveSeconds) ||
    input.attemptActiveSeconds < 0 ||
    !Number.isInteger(input.leaseSeconds) ||
    input.leaseSeconds < 10 ||
    input.leaseSeconds > 3600
  )
    throw new Error("Invalid measured CFD progress");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (epoch?.id !== lease.epochId)
      throw new Error("Obsolete CFD calculation epoch");
    const [campaign] = await connection.execute(sql`
      SELECT status, current_plan_revision_id FROM sim_campaigns WHERE id = ${lease.campaignId} FOR UPDATE
    `);
    if (
      !campaign ||
      ["cancelled", "archived"].includes(String(campaign.status))
    )
      throw new Error("Campaign no longer accepts CFD progress");
    const [unit] = await connection.execute(sql`
      SELECT unit.active_seconds, attempt.active_seconds AS attempt_seconds,
        ${progressiveCfdEffectiveBudgetSql(sql`unit`)} AS effective_budget_seconds
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_cfd_attempts attempt ON attempt.token = unit.lease_token AND attempt.unit_id = unit.id
      WHERE unit.id = ${lease.id} AND unit.work_id = ${lease.workId} AND unit.aoa_deg = ${lease.alpha}
        AND unit.state = 'leased' AND unit.lease_token = ${lease.token} AND unit.lease_owner = ${lease.owner}
        AND unit.lease_until > clock_timestamp() AND attempt.outcome = 'running'
        AND generation.id = ${lease.generationId} AND generation.epoch_id = ${lease.epochId}
        AND generation.campaign_id = ${lease.campaignId} AND generation.plan_revision_id = ${campaign.current_plan_revision_id}
        AND generation.status = 'active' AND ${effectiveProgressiveStageSql()} = work.stage AND work.stage = ${lease.stage}
      AND (generation.benchmark_only = false OR work.stage = 2)
        AND work.target_id = ${lease.targetId}
      FOR UPDATE OF generation, work, unit, attempt
    `);
    if (!unit) throw new Error("Obsolete or expired CFD work lease");
    const previous = Number(unit.attempt_seconds);
    if (input.attemptActiveSeconds < previous)
      throw new Error("Measured active solver time cannot decrease");
    const total =
      Number(unit.active_seconds) + input.attemptActiveSeconds - previous;
    const remaining = Math.max(
      0,
      Number(unit.effective_budget_seconds) - total,
    );
    await connection.execute(sql`
      UPDATE progressive_cfd_attempts SET active_seconds = ${input.attemptActiveSeconds},
        lease_until = clock_timestamp() + ${input.leaseSeconds} * interval '1 second' WHERE token = ${lease.token}
    `);
    await connection.execute(sql`
      UPDATE progressive_cfd_units SET active_seconds = ${total},
        state = ${remaining > 0 ? "leased" : "blocked"},
        lease_token = ${remaining > 0 ? lease.token : null}::uuid,
        lease_owner = ${remaining > 0 ? lease.owner : null},
        lease_until = CASE WHEN ${remaining > 0} THEN clock_timestamp() + ${input.leaseSeconds} * interval '1 second' ELSE NULL END,
        error = CASE WHEN ${remaining > 0} THEN NULL ELSE 'active compute budget exhausted; execution stop acknowledgement required' END
      WHERE id = ${lease.id}
    `);
    return { remainingActiveSeconds: remaining, stopRequired: remaining === 0 };
  });
}
