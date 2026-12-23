import { and, eq, sql } from "drizzle-orm";
import {
  progressiveSolverIsTransient,
  type ProgressiveSolverFamily,
  type ProgressiveTimeCoordinate,
} from "@aerodb/core";
import {
  analysisContentHash,
  canonicalAnalysisJson,
  createAnalysisTarget,
} from "./analysis-target";
import { legacyBoundaryValuesFromSnapshot } from "./campaigns";
import type { DB } from "./client";
import { effectiveProgressiveStageSql, progressiveFastBindingSql } from "./progressive-execution-policy";
import { localStepRecipeSql } from "./campaign-local-step-policy";
import { FAST_FINITE_D_RECIPE, gasSelectorRecipeVersion, rhoTailRecipeVersion, rhoTailBindingSql, rhoTailRecipeSql } from "./progressive-fast-rho-tail";
import { paidWakeSpentSql } from "./progressive-fast-wake-history";
import { fastWakeBindingSql, fastWakeRecipeSql } from "./progressive-fast-wake";
import { firstWakeBindingSql } from "./progressive-first-wake";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import {
  normalizeProgressiveMaterialDomainRecoveryRecipe,
  normalizeProgressiveMaterialDomainRecoveryRecipeSql,
} from "./progressive-cfd-numerical-recovery";
import { registeredWindowForNewClaim, RegisteredShortWorkOnlyWait } from "./registered-short-work-only";
import { ownsFastPilotClaim } from "./registered-fast-pilot";
import type { ProgressiveCfdLease } from "./progressive-cfd";
import { progressiveContinuationExecutionRecipe } from "./progressive-cfd-continuation-recipe";
import {
  boundaryConditions,
  meshProfiles,
  progressiveCfdAttempts,
  progressiveCfdExecutionRecipes,
  simulationPresets,
  simulationPresetRevisions,
  solverProfiles,
} from "./schema";
import { METHOD_COMPATIBILITY_HASH_VERSION } from "./solver-implementations";
import {
  methodCompatibilityHashForSnapshot,
  physicsHashForSnapshot,
  simulationSetupSignature,
  type SimulationSetupSnapshot,
} from "./simulation-setup";

function numericalValues<T extends Record<string, unknown>>(profile: T) {
  const {
    id: _id,
    slug: _slug,
    name: _name,
    createdAt: _createdAt,
    updatedAt: _updatedAt,
    isSeeded: _isSeeded,
    solverImplementationId: _implementation,
    localTimeStepSmoothing,
    ...values
  } = profile;
  return {
    ...values,
    ...(localTimeStepSmoothing != null && localTimeStepSmoothing !== 0.02
      ? { localTimeStepSmoothing }
      : {}),
  };
}

export async function lockProgressiveCfdExecution(
  db: DB,
  lease: ProgressiveCfdLease,
) {
  const [epoch] = await db.execute(
    sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
  );
  if (epoch?.id !== lease.epochId)
    throw new Error("Obsolete CFD calculation epoch");
  const [campaign] = await db.execute(
    sql`SELECT status, current_plan_revision_id FROM sim_campaigns WHERE id = ${lease.campaignId} FOR UPDATE`,
  );
  const selectorVersion = gasSelectorRecipeVersion(lease.recipe.recipe_id);
  const selector = selectorVersion !== undefined;
  const selectorKind = selectorVersion===2 ? "gas_selector_v2" : "gas_selector";
  const tail = rhoTailRecipeVersion(lease.recipe.recipe_id);
  const compact = tail===2;
  const finite = lease.recipe.recipe_id===FAST_FINITE_D_RECIPE;
  const tailKind = finite ? "finite_d" : compact ? "rho_tail_v2" : "rho_tail";
  const rollout = lease.fastRhoRollout;
  if (rollout && (!compact || lease.fastPilot || lease.steadyMaintenanceWindowId || lease.budgetExtension ||
      lease.stage!==2 || rollout.version!==1))
    throw new Error("Ordinary compact receipt conflicts with execution scope");
  if (lease.fastPilot) {
    const {windowId,solverId} = lease.fastPilot;
    const window = await registeredWindowForNewClaim(db,solverId,true);
    if (!window || !("pilot" in window) || window.id!==windowId || campaign?.status!=="paused" ||
        lease.owner!==`remote-progressive-${solverId}` || lease.stage!==2 || lease.budgetExtension ||
        window.pilot.plan.generationId!==lease.generationId || window.pilot.plan.campaignId!==lease.campaignId ||
        (window.pilot.plan.version===5)!==compact || (window.pilot.plan.version===6)!==finite ||
        (window.pilot.plan.version===6 && (window.pilot.plan.engineBuild!==lease.fastPilot.finiteD?.engineBuild ||
          window.pilot.plan.applicationSha256!==lease.fastPilot.finiteD.applicationSha256)) ||
        !await ownsFastPilotClaim(db,window.pilot,selector ? selectorKind : tail || finite ? tailKind : "wake",
          lease.id,lease.token))
      throw new RegisteredShortWorkOnlyWait("Dedicated FAST lease no longer matches the paused study");
  } else if (selector || finite || (compact && !rollout) || !campaign || !["active", "attention"].includes(String(campaign.status)))
    throw new Error("Campaign does not admit new CFD execution");
  const [unit] = await db.execute(sql`
    SELECT coalesce(${normalizeProgressiveMaterialDomainRecoveryRecipeSql(sql`recovery.recipe`)}, CASE WHEN local_policy.id IS NOT NULL
      THEN ${localStepRecipeSql(sql`unit.recipe`, sql`local_policy.smoothing`)} END,
      CASE WHEN selector.attempt_token IS NOT NULL THEN ${rhoTailRecipeSql(sql`unit.recipe`,selectorKind)} END,
      CASE WHEN tail.attempt_token IS NOT NULL OR cohort.attempt_token IS NOT NULL OR rollout.attempt_token IS NOT NULL
        THEN ${rhoTailRecipeSql(sql`unit.recipe`,tailKind)} END,
      CASE WHEN wake.attempt_token IS NOT NULL OR first_wake.attempt_token IS NOT NULL
        THEN ${fastWakeRecipeSql(sql`unit.recipe`)} END, unit.recipe) AS recipe,
      local_policy.id AS local_step_policy_id, recovery.id AS recovery_plan_id,
      recovery.parent_job_id AS recovery_parent_job_id, target.physical, scope.revision_id, attempt.sim_job_id, attempt.execution_recipe_id,
      CASE WHEN extension.unit_id IS NOT NULL
        THEN LEAST(
          ${progressiveCfdEffectiveBudgetSql(sql`unit`)} - unit.active_seconds,
          extension.extension_seconds
        )
        ELSE ${progressiveCfdEffectiveBudgetSql(sql`unit`)} - unit.active_seconds
      END AS remaining_active_seconds,
      extension.unit_id AS budget_extension_id, extension.source_result_attempt_id AS budget_extension_result_attempt_id,
      extension.source_engine_job_id AS budget_extension_engine_job_id,
      extension.source_engine_case_slug AS budget_extension_case_slug,
      extension.extension_seconds AS budget_extension_seconds
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_generations generation ON generation.id = work.generation_id
    JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
    JOIN polar_analysis_targets target ON target.id = work.target_id
    JOIN progressive_cfd_attempts attempt ON attempt.token = unit.lease_token AND attempt.unit_id = unit.id
    LEFT JOIN progressive_fast_gas_selector_claims selector ON selector.attempt_token=attempt.token
    LEFT JOIN progressive_fast_rho_tail_claims tail ON tail.attempt_token=attempt.token
    LEFT JOIN progressive_fast_rho_cohort_members cohort ON cohort.attempt_token=attempt.token
    LEFT JOIN progressive_fast_rho_rollout_members rollout ON rollout.attempt_token=attempt.token
    LEFT JOIN progressive_fast_wake_claims wake ON wake.attempt_token=attempt.token
    LEFT JOIN progressive_first_wake_claims first_wake ON first_wake.attempt_token=attempt.token
    LEFT JOIN progressive_cfd_recovery_claims recovery_claim ON recovery_claim.attempt_token = attempt.token
    LEFT JOIN progressive_cfd_recovery_plans recovery ON recovery.id = recovery_claim.recovery_plan_id AND recovery.unit_id = unit.id
    LEFT JOIN progressive_cfd_budget_extensions extension
      ON extension.unit_id = unit.id AND extension.state = 'claimed' AND extension.claim_attempt_token = attempt.token
    LEFT JOIN progressive_cfd_local_step_claims local_claim ON local_claim.attempt_token=attempt.token
    LEFT JOIN campaign_local_step_policies local_policy ON local_policy.id=local_claim.policy_id
      AND local_policy.campaign_id=generation.campaign_id AND local_policy.plan_revision_id=generation.plan_revision_id
    WHERE unit.id = ${lease.id} AND unit.work_id = ${lease.workId} AND unit.aoa_deg = ${lease.alpha}
      AND unit.state = 'leased' AND unit.lease_token = ${lease.token} AND unit.lease_owner = ${lease.owner}
      AND unit.lease_until > clock_timestamp() AND attempt.outcome = 'running'
      AND generation.id = ${lease.generationId} AND generation.epoch_id = ${lease.epochId}
      AND generation.campaign_id = ${lease.campaignId} AND generation.plan_revision_id = ${campaign.current_plan_revision_id}
      AND generation.status = 'active' AND ${effectiveProgressiveStageSql()} = work.stage AND work.stage = ${lease.stage}
      AND (attempt.sim_job_id IS NOT NULL OR ${progressiveFastBindingSql()})
      AND (selector.attempt_token IS NOT NULL)=${selector}
      AND (rollout.attempt_token IS NOT NULL)=${Boolean(rollout)}
      ${rollout ? sql`AND cohort.attempt_token IS NULL AND tail.attempt_token IS NULL
        AND rollout.review_sha256=${rollout.reviewSha256} AND rollout.receipt_sha256=${rollout.receiptSha256}
        AND EXISTS (SELECT FROM progressive_fast_rho_rollouts rp WHERE rp.review_sha256=rollout.review_sha256
          AND rp.header->>'engineBuild'=${rollout.engineBuild}
          AND rp.header->>'applicationSha256'=${rollout.applicationSha256}
          AND (attempt.sim_job_id IS NOT NULL OR (rp.expires_at>clock_timestamp() AND NOT EXISTS (
            SELECT FROM progressive_fast_rho_rollout_disables d WHERE d.review_sha256=rp.review_sha256))))` : sql``}
      ${compact || finite ? sql`AND (cohort.attempt_token IS NOT NULL OR rollout.attempt_token IS NOT NULL) AND unit.attempts=1
        AND unit.active_seconds=0 AND unit.active_budget_seconds=900 AND attempt.active_seconds=0
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts prior WHERE prior.unit_id=unit.id AND prior.token<>attempt.token)` : sql``}
      AND (selector.attempt_token IS NULL OR (tail.attempt_token IS NULL AND wake.attempt_token IS NULL
        AND recovery_claim.attempt_token IS NULL AND extension.unit_id IS NULL AND local_claim.attempt_token IS NULL
        AND ${rhoTailBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,undefined,undefined,selectorKind)}))
      AND (cohort.attempt_token IS NULL OR (selector.attempt_token IS NULL AND tail.attempt_token IS NULL
        AND cohort.window_id=${lease.fastPilot?.windowId ?? null}::uuid))
      AND ((tail.attempt_token IS NULL AND cohort.attempt_token IS NULL AND rollout.attempt_token IS NULL)
        OR (wake.attempt_token IS NULL AND recovery_claim.attempt_token IS NULL
        AND extension.unit_id IS NULL AND local_claim.attempt_token IS NULL
        AND ${rhoTailBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,undefined,undefined,tailKind)}))
      AND (wake.attempt_token IS NULL OR (recovery_claim.attempt_token IS NULL AND extension.unit_id IS NULL
        AND local_claim.attempt_token IS NULL
        AND (${!!lease.fastPilot} OR NOT ${paidWakeSpentSql(sql`unit.id`)})
        AND ${fastWakeBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`)}))
      AND (first_wake.attempt_token IS NULL OR (wake.attempt_token IS NULL AND recovery_claim.attempt_token IS NULL
        AND extension.unit_id IS NULL AND local_claim.attempt_token IS NULL AND selector.attempt_token IS NULL
        AND tail.attempt_token IS NULL AND cohort.attempt_token IS NULL AND rollout.attempt_token IS NULL
        AND first_wake.window_id=${lease.fastPilot?.windowId ?? null}::uuid
        AND ${firstWakeBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`)}))
      AND work.state = 'pending' AND work.target_id = ${lease.targetId} AND scope.revision_id = ${lease.revisionId}
    FOR UPDATE OF generation, work, unit, attempt
  `);
  if (!unit) throw new Error("Obsolete or expired CFD execution lease");
  if (
    !unit.sim_job_id &&
    unit.remaining_active_seconds !== lease.remainingActiveSeconds
  )
    throw new Error("CFD lease budget differs from its remaining allocation");
  if (
    (unit.recovery_plan_id ?? null) !== (lease.recoveryPlanId ?? null) ||
    (unit.local_step_policy_id ?? null) !== (lease.localStepPolicyId ?? null) ||
    (unit.recovery_parent_job_id ?? null) !==
      (lease.recoveryParentJobId ?? null) ||
    canonicalAnalysisJson(
      normalizeProgressiveMaterialDomainRecoveryRecipe(
        unit.recipe as Record<string, unknown>,
      ),
    ) !==
      canonicalAnalysisJson(
        normalizeProgressiveMaterialDomainRecoveryRecipe(lease.recipe),
      ) ||
    canonicalAnalysisJson(unit.physical) !==
      canonicalAnalysisJson(lease.physical)
  )
    throw new Error("CFD lease payload differs from its sealed scope");
  const extension = lease.budgetExtension;
  if (
    Boolean(extension) !== Boolean(unit.budget_extension_id) ||
    (extension != null &&
      (extension.id !== unit.budget_extension_id ||
        extension.sourceResultAttemptId !== unit.budget_extension_result_attempt_id ||
        extension.engineJobId !== unit.budget_extension_engine_job_id ||
        extension.engineCaseSlug !== unit.budget_extension_case_slug ||
        Number(extension.extensionSeconds) !== Number(unit.budget_extension_seconds)))
  )
    throw new Error("CFD lease budget extension differs from its sealed scope");
  return unit;
}

export async function materializeProgressiveCfdExecution(
  db: DB,
  lease: ProgressiveCfdLease,
) {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await lockProgressiveCfdExecution(connection, lease);
    const { recipe, continuationRequest } = await progressiveContinuationExecutionRecipe(connection, lease);
    const identity = analysisContentHash({
      sourceRevisionId: lease.revisionId,
      recipe,
    });
    await connection.execute(
      sql`SELECT pg_advisory_xact_lock(hashtextextended(${identity}, 0))`,
    );
    const existing = await connection
      .select({
        id: progressiveCfdExecutionRecipes.id,
        revision: simulationPresetRevisions,
      })
      .from(progressiveCfdExecutionRecipes)
      .innerJoin(
        simulationPresetRevisions,
        eq(
          simulationPresetRevisions.id,
          progressiveCfdExecutionRecipes.executionRevisionId,
        ),
      )
      .where(eq(progressiveCfdExecutionRecipes.id, identity))
      .limit(1);
    if (existing[0]) {
      await connection
        .update(progressiveCfdAttempts)
        .set({ executionRecipeId: identity })
        .where(eq(progressiveCfdAttempts.token, lease.token));
      return {
        recipeId: identity,
        revision: existing[0].revision,
        snapshot: existing[0].revision
          .snapshot as unknown as SimulationSetupSnapshot,
        continuationRequest,
      };
    }
    const [source] = await connection
      .select()
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, lease.revisionId))
      .limit(1);
    if (!source) throw new Error("CFD source revision is missing");
    const frozen = source.snapshot as unknown as SimulationSetupSnapshot;
    if (!frozen.material || !frozen.engine)
      throw new Error(
        "CFD source has no immutable material or engine identity",
      );
    const physical = createAnalysisTarget({
      airfoilId: lease.physical.airfoilId,
      points: lease.physical.geometry.map(([x, y]) => ({ x, y })),
      snapshot: frozen,
      material: {
        ...frozen.material,
        speedOfSound: frozen.material.speedOfSound ?? null,
      },
      transition: lease.physical.transition,
      branch: lease.physical.branch,
    });
    if (physical.signature !== lease.targetId)
      throw new Error("CFD source revision does not match the physical target");
    const mesh = recipe.mesh as
      | Omit<SimulationSetupSnapshot["mesh"], "id" | "slug" | "name">
      | undefined;
    const solver = recipe.solver as
      | Omit<SimulationSetupSnapshot["solver"], "id" | "slug" | "name">
      | undefined;
    const selection = recipe.selection as
      | { solver?: ProgressiveSolverFamily; pressureKind?: string }
      | undefined;
    const family = selection?.solver;
    const timeCoordinate = recipe.timeCoordinate as
      | ProgressiveTimeCoordinate
      | undefined;
    const turbulentPrandtl = recipe.turbulentPrandtl;
    const compressibleFarfieldBoundary = recipe
      .compressibleFarfieldBoundary as
      | "static_freestream"
      | "density_static_freestream"
      | "total_inlet_static_outlet"
      | undefined;
    if (
      !mesh ||
      !solver ||
      !family ||
      ![
        "simpleFoam",
        "pimpleFoam",
        "rhoSimpleFoam",
        "rhoPimpleFoam",
        "rhoCentralFoam",
      ].includes(family)
    )
      throw new Error("CFD numerical recipe is incomplete");
    progressiveSolverIsTransient(family, timeCoordinate);
    if (
      selection?.pressureKind !==
      (family.startsWith("rho") ? "absolute" : "kinematic")
    )
      throw new Error("CFD pressure convention does not match its solver");
    if (
      family.startsWith("rho") &&
      (typeof turbulentPrandtl !== "number" ||
        !Number.isFinite(turbulentPrandtl) ||
        turbulentPrandtl <= 0)
    )
      throw new Error(
        "Compressible CFD requires a pinned turbulent Prandtl number",
      );
    if (
      solver.localTimeStepSmoothing != null &&
      (family !== "rhoCentralFoam" ||
        timeCoordinate !== "local_pseudo_time_iterations" ||
        !Number.isFinite(solver.localTimeStepSmoothing) ||
        solver.localTimeStepSmoothing < 0 ||
        solver.localTimeStepSmoothing > 1)
    )
      throw new Error(
        "Local time-step smoothing requires a finite local-steady numerical recipe",
      );
    for (const [values, template] of [
      [mesh, numericalValues(frozen.mesh)],
      [
        {
          ...solver,
          localTimeStepSmoothing: solver.localTimeStepSmoothing ?? null,
        },
        { ...numericalValues(frozen.solver), localTimeStepSmoothing: null },
      ],
    ] as const) {
      if (
        Object.keys(values).some((key) => !(key in template)) ||
        Object.keys(template).some((key) => !(key in values))
      )
        throw new Error("CFD numerical recipe has unknown or missing settings");
    }
    const meshSlug = `progressive-mesh-${analysisContentHash(mesh).slice(0, 24)}`;
    const solverSlug = `progressive-solver-${analysisContentHash({ solver, family, implementation: frozen.engine.implementationId }).slice(0, 24)}`;
    await connection
      .insert(meshProfiles)
      .values({
        ...mesh,
        slug: meshSlug,
        name: `${lease.stage === 2 ? "Fast" : "Precise"} CFD mesh`,
      })
      .onConflictDoNothing({ target: meshProfiles.slug });
    await connection
      .insert(solverProfiles)
      .values({
        ...solver,
        slug: solverSlug,
        name: `${family} ${lease.stage === 2 ? "fast" : "precise"}`,
        solverImplementationId: frozen.engine.implementationId,
      })
      .onConflictDoNothing({ target: solverProfiles.slug });
    const [meshRow] = await connection
      .select()
      .from(meshProfiles)
      .where(eq(meshProfiles.slug, meshSlug));
    const [solverRow] = await connection
      .select()
      .from(solverProfiles)
      .where(eq(solverProfiles.slug, solverSlug));
    if (
      !meshRow ||
      !solverRow ||
      canonicalAnalysisJson(numericalValues(meshRow)) !==
        canonicalAnalysisJson(mesh) ||
      canonicalAnalysisJson(numericalValues(solverRow)) !==
        canonicalAnalysisJson(
          numericalValues({
            ...solver,
            uransInitializationIterations:
              solver.uransInitializationIterations ?? null,
          }),
        )
    )
      throw new Error(
        "A content-addressed CFD profile was changed; refusing to overwrite it",
      );
    const slug = `${frozen.preset.slug}-progressive-${identity.slice(0, 16)}`;
    const presetValues = {
      slug,
      name: `${frozen.preset.name} — ${lease.stage === 2 ? "fast" : "precise"} ${family}`,
      enabled: false,
      flowConditionId: frozen.flowState.id,
      referenceGeometryProfileId: frozen.referenceGeometry.id,
      boundaryProfileId: frozen.boundary.id,
      meshProfileId: meshRow.id,
      solverProfileId: solverRow.id,
      uransMeshProfileId: meshRow.id,
      uransPrecalcMeshProfileId: meshRow.id,
      schedulingProfileId: frozen.scheduling.id,
      outputProfileId: frozen.output.id,
      sweepDefinitionId: frozen.sweep.id,
      targetScope: "airfoils" as const,
      origin: "library" as const,
    };
    const [insertedPreset] = await connection
      .insert(simulationPresets)
      .values(presetValues)
      .onConflictDoNothing({ target: simulationPresets.slug })
      .returning();
    const [preset] = insertedPreset
      ? [insertedPreset]
      : await connection
          .select()
          .from(simulationPresets)
          .where(eq(simulationPresets.slug, slug));
    if (
      !preset ||
      Object.entries(presetValues).some(
        ([key, value]) => (preset as Record<string, unknown>)[key] !== value,
      )
    )
      throw new Error(
        "A preserved CFD preset conflicts with its sealed numerical recipe",
      );
    const selectorVersion = gasSelectorRecipeVersion(recipe.recipe_id);
    const tailVersion = rhoTailRecipeVersion(recipe.recipe_id);
    const snapshot: SimulationSetupSnapshot = {
      ...structuredClone(frozen),
      preset: {
        id: preset.id,
        slug: preset.slug,
        name: preset.name,
        enabled: false,
        legacyBoundaryConditionId: null,
      },
      mesh: { ...mesh, id: meshRow.id, slug: meshRow.slug, name: meshRow.name },
      solver: {
        ...solver,
        id: solverRow.id,
        slug: solverRow.slug,
        name: solverRow.name,
        flowSolverFamily: family,
        ...(selectorVersion ? { fastGasSelectorVersion: selectorVersion } : {}),
        ...(recipe.recipe_id===FAST_FINITE_D_RECIPE ? { fastFiniteDVersion: 1 as const } : {}),
        ...(tailVersion ? { fastRhoTailVersion: tailVersion } : {}),
        ...(timeCoordinate ? { timeCoordinate } : {}),
        ...(family.startsWith("rho")
          ? { turbulentPrandtl: turbulentPrandtl as number }
          : {}),
        ...(compressibleFarfieldBoundary
          ? { compressibleFarfieldBoundary }
          : {}),
      },
    };
    snapshot.uransMesh = snapshot.mesh;
    snapshot.uransPrecalcMesh = snapshot.mesh;
    const boundaryValues = {
      ...legacyBoundaryValuesFromSnapshot(snapshot),
      slug,
    };
    const [boundary] = insertedPreset
      ? await connection
          .insert(boundaryConditions)
          .values(boundaryValues)
          .returning()
      : await connection
          .select()
          .from(boundaryConditions)
          .where(eq(boundaryConditions.id, preset.legacyBoundaryConditionId!));
    if (
      !boundary ||
      Object.entries(boundaryValues).some(
        ([key, value]) =>
          canonicalAnalysisJson((boundary as Record<string, unknown>)[key]) !==
          canonicalAnalysisJson(value),
      )
    )
      throw new Error(
        "A preserved CFD boundary conflicts with its sealed numerical recipe",
      );
    snapshot.preset.legacyBoundaryConditionId = boundary.id;
    if (insertedPreset)
      await connection
        .update(simulationPresets)
        .set({ legacyBoundaryConditionId: boundary.id })
        .where(eq(simulationPresets.id, preset.id));
    const [revision] = insertedPreset
      ? await connection
          .insert(simulationPresetRevisions)
          .values({
            presetId: preset.id,
            revisionNumber: 1,
            signatureHash: simulationSetupSignature(snapshot),
            reynolds: snapshot.derived.reynolds,
            mach: snapshot.derived.mach,
            referenceLengthM: snapshot.referenceGeometry.referenceLengthM,
            snapshot: snapshot as unknown as Record<string, unknown>,
            solverImplementationId: frozen.engine.implementationId,
            physicsHash: physicsHashForSnapshot(snapshot),
            methodCompatibilityHashVersion: METHOD_COMPATIBILITY_HASH_VERSION,
            methodCompatibilityHash:
              methodCompatibilityHashForSnapshot(snapshot),
          })
          .returning()
      : await connection
          .select()
          .from(simulationPresetRevisions)
          .where(
            and(
              eq(simulationPresetRevisions.presetId, preset.id),
              eq(simulationPresetRevisions.revisionNumber, 1),
            ),
          );
    if (
      !revision ||
      revision.signatureHash !== simulationSetupSignature(snapshot) ||
      canonicalAnalysisJson(revision.snapshot) !==
        canonicalAnalysisJson(snapshot)
    )
      throw new Error(
        "A preserved CFD revision conflicts with its sealed numerical recipe",
      );
    await connection.insert(progressiveCfdExecutionRecipes).values({
      id: identity,
      sourceRevisionId: source.id,
      recipe,
      executionRevisionId: revision.id,
    });
    await connection
      .update(progressiveCfdAttempts)
      .set({ executionRecipeId: identity })
      .where(
        and(
          eq(progressiveCfdAttempts.token, lease.token),
          eq(progressiveCfdAttempts.outcome, "running"),
        ),
      );
    return { recipeId: identity, revision, snapshot, continuationRequest };
  });
}
