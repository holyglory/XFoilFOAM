import { paidWakeSpentSql } from "./progressive-fast-wake-history";
import { fastWakeBindingSql } from "./progressive-fast-wake";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { sql, type SQL } from "drizzle-orm";
import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { FAST_FINITE_D_RECIPE, FAST_RHO_TAIL_RECIPE_V2 } from "../../engine-client/src/fast-rho-tail";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import type { DB } from "./client";
import { assertProgressiveCfdEvidenceJob, readProgressiveDiagnosticRecoveryTrigger } from "./progressive-cfd-evidence";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import type { ProgressiveDiagnosticRecoveryReference } from "./progressive-cfd-diagnostic-recovery";
import { progressiveFastPassPolicySql } from "./progressive-execution-policy";

export type ProgressiveRansPromotion = {
  revisionId: string;
  triggerAoaDeg: number;
  attemptedAoas: number[];
  intentionallyOmittedAoas: number[];
} & (
  { triggerResultAttemptId: string; triggerDiagnosticReceipt?: never } |
  { triggerResultAttemptId?: never; triggerDiagnosticReceipt: ProgressiveDiagnosticRecoveryReference }
);

export function progressiveMaterialDomainRecipe(
  recipe: Record<string, unknown>,
  stage: 2 | 3,
): Record<string, unknown> | null {
  // The compact experiment has exactly one steady trajectory. Its terminal
  // diagnosis remains evidence, including when a later reader replays it.
  if (recipe.recipe_id === FAST_RHO_TAIL_RECIPE_V2 || recipe.recipe_id === FAST_FINITE_D_RECIPE) return null;
  const selection = recipe.selection as Record<string, unknown> | undefined;
  if (selection?.solver !== "rhoSimpleFoam") return null;
  const solver = { ...(recipe.solver as Record<string, unknown> | undefined) };
  const configuredCourant = Number(
    solver.transientMaxCourant ?? solver.transient_max_courant,
  );
  const stabilizedSolver: Record<string, unknown> = {
    ...solver,
    momentumScheme: "upwind",
    transientMaxCourant: Number.isFinite(configuredCourant)
      ? Math.min(configuredCourant, 0.2)
      : 0.2,
  };
  if (Object.hasOwn(solver, "momentum_scheme"))
    stabilizedSolver.momentum_scheme = "upwind";
  if (Object.hasOwn(solver, "transient_max_courant"))
    stabilizedSolver.transient_max_courant = stabilizedSolver.transientMaxCourant;
  return {
    ...recipe,
    uransFidelity: stage === 2 ? "precalc" : "full",
    solver: stabilizedSolver,
    selection: {
      ...selection,
      solver: "rhoPimpleFoam",
      reason: "bounded_material_domain_recovery",
    },
  };
}

/** Normalize recovery plans created before the canonical transient numerics
 * fields were added. The immutable plan remains unchanged; execution uses the
 * same bounded material fallback semantics for both representations. */
export function normalizeProgressiveMaterialDomainRecoveryRecipe(
  recipe: Record<string, unknown>,
): Record<string, unknown> {
  const selection = recipe.selection as Record<string, unknown> | undefined;
  if (
    selection?.solver !== "rhoPimpleFoam" ||
    selection.reason !== "bounded_material_domain_recovery"
  )
    return recipe;
  const solver = { ...(recipe.solver as Record<string, unknown> | undefined) };
  const configuredCourant = Number(
    solver.transientMaxCourant ?? solver.transient_max_courant,
  );
  const normalized: Record<string, unknown> = {
    ...recipe,
    solver: {
      ...solver,
      momentumScheme: "upwind",
      transientMaxCourant: Number.isFinite(configuredCourant)
      ? Math.min(configuredCourant, 0.2)
      : 0.2,
    },
  };
  if (Object.hasOwn(solver, "momentum_scheme"))
    (normalized.solver as Record<string, unknown>).momentum_scheme = "upwind";
  if (Object.hasOwn(solver, "transient_max_courant"))
    (normalized.solver as Record<string, unknown>).transient_max_courant =
      (normalized.solver as Record<string, unknown>).transientMaxCourant;
  return normalized;
}

export function normalizeProgressiveMaterialDomainRecoveryRecipeSql(
  recipe: SQL,
): SQL {
  return sql`CASE WHEN ${recipe}->'selection'->>'reason' = 'bounded_material_domain_recovery'
    AND ${recipe}->'selection'->>'solver' = 'rhoPimpleFoam'
    THEN jsonb_set(
      jsonb_set(${recipe}, '{solver,momentumScheme}', '"upwind"'::jsonb),
      '{solver,transientMaxCourant}', to_jsonb(least(coalesce(
        (${recipe}->'solver'->>'transientMaxCourant')::double precision,
        (${recipe}->'solver'->>'transient_max_courant')::double precision,
        0.2
      ), 0.2))
    ) ELSE ${recipe} END`;
}

interface RecoveryUnit {
  paid_wake: boolean;
  steady_fast: boolean;
  id: string;
  token: string;
  aoa_deg: number;
  recipe: Record<string, unknown>;
  executed_solver: string | null;
  execution_revision_id: string;
  recovery_plan_id: string | null;
  stage: number;
  policy_version: string;
  recovery_ordinal: number | null;
  recovery_scope: string | null;
  recovery_recipe: Record<string, unknown> | null;
}

interface RecoveryEvidence {
  id: string;
  attempt_token: string;
  aoa_deg: number;
  regime: string;
  classification: string | null;
  evidence_payload: Record<string, unknown>;
  evidence_signature: string;
  accepted: boolean;
}

export function progressiveUnsteadyRecipe(
  recipe: Record<string, unknown>,
  reason: "hard_solver" | "needs_urans",
): Record<string, unknown> | null {
  if (recipe.recipe_id === FAST_RHO_TAIL_RECIPE_V2 || recipe.recipe_id === FAST_FINITE_D_RECIPE) return null;
  const selection = recipe.selection as Record<string, unknown> | undefined;
  const family = selection?.solver;
  if (selection?.reason === "bounded_hard_solver_recovery") return null;
  if (family === "rhoPimpleFoam" && reason === "hard_solver") {
    const solver = { ...(recipe.solver as Record<string, unknown>) };
    const configuredCourant = Number(solver.transientMaxCourant);
    return {
      ...recipe,
      solver: {
        ...solver,
        momentumScheme: "upwind",
        transientMaxCourant: Number.isFinite(configuredCourant)
          ? Math.min(configuredCourant, 0.2)
          : 0.2,
      },
      selection: {
        ...selection,
        solver: "rhoPimpleFoam",
        reason: "bounded_hard_solver_recovery",
      },
    };
  }
  const localDensity =
    family === "rhoCentralFoam" &&
    recipe.timeCoordinate === "local_pseudo_time_iterations";
  if (family !== "simpleFoam" && family !== "rhoSimpleFoam" && !localDensity)
    return null;
  const solver = { ...(recipe.solver as Record<string, unknown>) };
  delete solver.localTimeStepSmoothing;
  return {
    ...recipe,
    ...(localDensity &&
    Object.hasOwn(recipe.solver ?? {}, "localTimeStepSmoothing")
      ? { solver }
      : {}),
    ...(localDensity ? { timeCoordinate: "physical_time_seconds" } : {}),
    selection: {
      ...selection,
      solver: localDensity
        ? "rhoCentralFoam"
        : family === "simpleFoam"
          ? "pimpleFoam"
          : "rhoPimpleFoam",
      reason: `bounded_${reason}_recovery`,
    },
  };
}

export async function recordProgressiveCfdRecoveryPlans(
  db: DB,
  simJobId: string,
  promotions: ProgressiveRansPromotion[] = [],
): Promise<number> {
  if (promotions.length > 1)
    throw new Error(
      "Progressive recovery requires one exact physical condition",
    );
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [job] = await connection.execute(sql`
      SELECT job.engine_job_id, job.request_payload->'engineRequest' AS request,
        EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
          WHERE stopped.sim_job_id = job.id AND stopped.engine_job_id = job.engine_job_id) AS stopped
      FROM sim_jobs job WHERE job.id = ${simJobId}
    `);
    if (!job?.stopped || typeof job.engine_job_id !== "string")
      throw new Error(
        "Numerical recovery requires a physically stopped parent execution",
      );
    const promotion = promotions[0];
    if (promotion && ((typeof promotion.triggerResultAttemptId === "string") ===
      (promotion.triggerDiagnosticReceipt != null)))
      throw new Error("Numerical recovery requires one exclusive trigger source");
    if (promotion?.triggerDiagnosticReceipt &&
      ![promotion.triggerDiagnosticReceipt.receiptSignature, promotion.triggerDiagnosticReceipt.historySignature]
        .every((signature) => typeof signature === "string" && /^[a-f0-9]{64}$/.test(signature)))
      throw new Error("Numerical recovery requires exact diagnostic receipt and history hashes");
    const remoteTrigger = promotion?.triggerDiagnosticReceipt
      ? await readProgressiveDiagnosticRecoveryTrigger(connection, simJobId, promotion.triggerDiagnosticReceipt)
      : null;
    if (promotion?.triggerDiagnosticReceipt && !remoteTrigger)
      throw new Error("Numerical recovery is missing its exact diagnostic receipt or stopped producer");
    if (
      !remoteTrigger &&
      !(await assertProgressiveCfdEvidenceJob(
        connection,
        simJobId,
        job.engine_job_id,
      ))
    )
      throw new Error(
        "Numerical recovery requires a progressive parent execution",
      );
    const units = (await connection.execute(sql`
      SELECT unit.id, attempt.token, unit.aoa_deg, recipe.recipe,
        (work.stage = 2 AND ${progressiveFastPassPolicySql()}) AS steady_fast,
        ${paidWakeSpentSql(sql`unit.id`,sql`attempt.token`)} AS paid_wake,
        job.request_payload->'engineRequest'->'solver'->>'flow_solver_family' AS executed_solver,
        recipe.execution_revision_id,
        claim.recovery_plan_id, work.stage, unit.policy_version, recovery.ordinal AS recovery_ordinal,
        recovery.scope AS recovery_scope, recovery.recipe AS recovery_recipe
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_cfd_execution_recipes recipe ON recipe.id = attempt.execution_recipe_id
      JOIN sim_jobs job ON job.id = attempt.sim_job_id
      LEFT JOIN progressive_cfd_recovery_claims claim ON claim.attempt_token = attempt.token
      LEFT JOIN progressive_cfd_recovery_plans recovery ON recovery.id = claim.recovery_plan_id
      WHERE attempt.sim_job_id = ${simJobId} ORDER BY unit.ordinal, unit.id
    `)) as unknown as RecoveryUnit[];
    if (!units.length || units.length > 512)
      throw new Error("Numerical recovery has no bounded parent unit scope");
    if (units.some((unit) => unit.recovery_plan_id)) {
      if (promotions.length)
        throw new Error("An unsteady recovery cannot promote another sweep");
      if (units.some((unit) => !unit.recovery_plan_id))
        throw new Error(
          "Numerical recovery mixes base and replacement ownership",
        );
    }
    const evidence = (await connection.execute(sql`
      SELECT raw.id, receipt.attempt_token, raw.aoa_deg, raw.regime, ${attemptDigestColumns(sql`raw`, true)},
        receipt.evidence_signature, classification.state AS classification,
        (raw.status = 'done' AND raw.valid_for_polar AND classification.state = 'accepted'
          AND coalesce((SELECT review.verdict FROM result_review_verdicts review WHERE review.result_id = raw.result_id
            AND review."revokedAt" IS NULL ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '') NOT IN ('exclude', 'defer')) AS accepted
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
      JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
      LEFT JOIN result_classifications classification ON classification.result_attempt_id = raw.id
      WHERE attempt.sim_job_id = ${simJobId} ORDER BY raw."createdAt", raw.id LIMIT 2049
    `)) as unknown as RecoveryEvidence[];
    if (
      evidence.length > 2048 ||
      evidence.some(
        (item) =>
          !matchesOriginalAttemptDigest(item, item.evidence_signature),
      )
    )
      throw new Error(
        "Numerical recovery has changed or unbounded diagnostic evidence",
      );
    let trigger: RecoveryEvidence | undefined;
    if (promotion) {
      const request = job.request as {
        aoa?: { angles?: number[] };
        solver?: { rans_failure_policy?: string };
      };
      const requested = request?.aoa?.angles;
      const angles = units
        .map((unit) => unit.aoa_deg)
        .sort((left, right) => left - right);
      const ordered = angles.includes(0)
        ? [
            0,
            ...angles.filter((angle) => angle > 0),
            ...angles.filter((angle) => angle < 0).reverse(),
          ]
        : angles;
      const triggerIndex = ordered.indexOf(promotion.triggerAoaDeg);
      const attempted = ordered.slice(0, triggerIndex + 1);
      const omitted = angles.filter((angle) => !attempted.includes(angle));
      trigger = evidence.find(
        (item) => item.id === promotion.triggerResultAttemptId,
      );
      const triggerUnit = units.find(
        (unit) => unit.token === (trigger?.attempt_token ?? remoteTrigger?.attemptToken),
      );
      if (
        units.length < 2 ||
        !requested ||
        requested.length !== units.length ||
        canonicalAnalysisJson(
          [...requested].sort((left, right) => left - right),
        ) !== canonicalAnalysisJson(angles) ||
        request.solver?.rans_failure_policy !== "abort_for_precalc" ||
        (!trigger && !remoteTrigger) ||
        (trigger && (trigger.regime !== "rans" || trigger.aoa_deg !== promotion.triggerAoaDeg ||
          trigger.evidence_payload.failure_disposition !== "hard_solver")) ||
        (remoteTrigger && (remoteTrigger.revisionId !== promotion.revisionId ||
          remoteTrigger.triggerAoaDeg !== promotion.triggerAoaDeg ||
          canonicalAnalysisJson(remoteTrigger.attemptedAoas) !== canonicalAnalysisJson(promotion.attemptedAoas) ||
          canonicalAnalysisJson(remoteTrigger.intentionallyOmittedAoas) !== canonicalAnalysisJson(promotion.intentionallyOmittedAoas))) ||
        !Number.isFinite(promotion.triggerAoaDeg) ||
        promotion.triggerAoaDeg < 0 ||
        promotion.triggerAoaDeg > 5 ||
        triggerIndex < 0 ||
        triggerUnit?.execution_revision_id !== promotion.revisionId ||
        canonicalAnalysisJson(promotion.attemptedAoas) !==
          canonicalAnalysisJson(attempted) ||
        canonicalAnalysisJson(promotion.intentionallyOmittedAoas) !==
          canonicalAnalysisJson(omitted) ||
        canonicalAnalysisJson(
          [...new Set([...evidence.map((item) => item.aoa_deg), ...(remoteTrigger?.diagnosticAoas ?? [])])].sort(
            (left, right) => left - right,
          ),
        ) !==
          canonicalAnalysisJson(
            [...attempted].sort((left, right) => left - right),
          )
      )
        throw new Error(
          "Numerical recovery changed the exact original RANS promotion scope",
        );
    }
    // A paid-history wake already has a deferred ordinal-one plan. Never
    // manufacture another on rejection or claim the existing plan. Run all
    // stopped-owner, promotion and raw evidence validation above first.
    if (units.some(u=>u.paid_wake)) {
      const [bound] = await connection.execute(sql`
        SELECT unit.id FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=attempt.sim_job_id
        WHERE attempt.token=${units[0].token}::uuid AND attempt.sim_job_id=${simJobId}::uuid
          AND ${fastWakeBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,
            sql`attempt.execution_recipe_id`,sql`dispatch.solver_id`)}
      `);
      if (promotion || units.length!==1 || !bound || units[0].recovery_plan_id)
        throw Error("Paid-history wake lost exclusive stopped ownership");
      return 0;
    }
    let inserted = 0;
    for (const unit of units) {
      // Diagnosis is retained independently of permission to launch. Steady
      // FAST passes cannot acquire a transient replacement obligation, including
      // when an old stopped execution is replayed after policy adoption.
      if (unit.steady_fast) continue;
      const verification = unit.recovery_plan_id !== null;
      if (
        verification &&
        (unit.stage !== 3 ||
          unit.policy_version !== PROGRESSIVE_COMPUTE_POLICY.version ||
          unit.recovery_ordinal !== 1 ||
          unit.recovery_scope !== "original_sweep" ||
          unit.recovery_recipe?.uransFidelity !== "precalc")
      )
        continue;
      const diagnostic = verification
        ? evidence.find(
            (item) =>
              item.attempt_token === unit.token &&
              item.regime === "urans" &&
              item.accepted === true &&
              item.evidence_payload.fidelity === "urans_precalc",
          )
        : (trigger ??
          evidence.find(
            (item) =>
              item.attempt_token === unit.token &&
              ((item.regime === "rans" &&
                ![
                  "infrastructure",
                  "deterministic_mesh",
                  "material_domain",
                ].includes(String(item.evidence_payload.failure_disposition)) &&
                (item.evidence_payload.failure_disposition === "hard_solver" ||
                  item.classification === "needs_urans")) ||
                (unit.executed_solver === "rhoPimpleFoam" &&
                  item.regime === "urans" &&
                  item.evidence_payload.failure_disposition === "hard_solver")),
          ));
      if (!diagnostic && !remoteTrigger) continue;
      const reason = verification
        ? "accepted_precalc"
        : remoteTrigger || diagnostic!.evidence_payload.failure_disposition === "hard_solver"
          ? "hard_solver"
          : "needs_urans";
      const executedRecipe = reason === "hard_solver" && unit.executed_solver
        ? {
            ...unit.recipe,
            selection: {
              ...(unit.recipe.selection as Record<string, unknown>),
              solver: unit.executed_solver,
            },
          }
        : unit.recipe;
      const recipe = verification
        ? { ...unit.recovery_recipe!, uransFidelity: "full" }
        : progressiveUnsteadyRecipe(
            executedRecipe,
            reason as "hard_solver" | "needs_urans",
          );
      if (!recipe) continue;
      if (!verification)
        recipe.uransFidelity = trigger || remoteTrigger || unit.stage === 2 ? "precalc" : "full";
      const scope = trigger || remoteTrigger || verification ? "original_sweep" : "targeted";
      const ordinal = verification ? 2 : 1;
      const values = {
        unit_id: unit.id,
        ordinal,
        parent_attempt_token: unit.token,
        parent_job_id: simJobId,
        diagnostic_attempt_id: remoteTrigger ? null : diagnostic!.id,
        diagnostic_point_content_signature: remoteTrigger?.reference.pointContentSignature ?? null,
        diagnostic_signature: remoteTrigger ? analysisContentHash(remoteTrigger.reference) : diagnostic!.evidence_signature,
        scope,
        reason,
        recipe,
      };
      const [existing] = await connection.execute(sql`
        SELECT unit_id, ordinal, parent_attempt_token, parent_job_id, diagnostic_attempt_id,
          diagnostic_point_content_signature, diagnostic_signature, scope, reason, recipe
        FROM progressive_cfd_recovery_plans WHERE unit_id = ${unit.id} AND ordinal = ${ordinal}
      `);
      if (existing) {
        if (canonicalAnalysisJson(existing) !== canonicalAnalysisJson(values))
          throw new Error(
            "Numerical recovery conflicts with the immutable existing plan",
          );
        continue;
      }
      await connection.execute(sql`
        INSERT INTO progressive_cfd_recovery_plans
          (unit_id, ordinal, parent_attempt_token, parent_job_id, diagnostic_attempt_id, diagnostic_point_content_signature,
            diagnostic_signature, scope, reason, recipe)
        VALUES (${unit.id}, ${ordinal}, ${unit.token}, ${simJobId}, ${values.diagnostic_attempt_id},
          ${values.diagnostic_point_content_signature}, ${values.diagnostic_signature},
          ${scope}, ${reason}, ${canonicalAnalysisJson(recipe)}::jsonb)
      `);
      inserted += 1;
    }
    return inserted;
  });
}

export async function recordProgressiveCfdMaterialDomainRecoveryPlans(
  db: DB,
  simJobId: string,
): Promise<number> {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [job] = await connection.execute(sql`
      SELECT job.engine_job_id, job.campaign_id, job.request_payload,
        EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
          WHERE stopped.sim_job_id = job.id AND stopped.engine_job_id = job.engine_job_id) AS stopped
      FROM sim_jobs job WHERE job.id = ${simJobId}
    `);
    if (!job?.stopped || typeof job.engine_job_id !== "string")
      throw new Error(
        "Material-domain recovery requires a physically stopped parent execution",
      );
    const metadata = (job.request_payload as Record<string, unknown> | null)
      ?.progressive as
      | Record<string, unknown>
      | undefined;
    if (!metadata || job.engine_job_id !== simJobId)
      throw new Error(
        "Material-domain recovery requires a progressive parent execution",
      );
    assertProgressiveExecutionIdentity(
      simJobId,
      job.engine_job_id,
      job.request_payload,
    );
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    const [campaign] = await connection.execute(sql`
      SELECT status, current_plan_revision_id
      FROM sim_campaigns WHERE id = ${job.campaign_id} FOR UPDATE
    `);
    const [generation] = await connection.execute(sql`
      SELECT id, epoch_id, plan_revision_id, status
      FROM progressive_generations WHERE id = ${String(metadata.generationId)}::uuid
    `);
    if (
      !epoch ||
      !campaign ||
      !generation ||
      !["active", "attention", "paused"].includes(String(campaign.status)) ||
      generation.status !== "active" ||
      String(generation.epoch_id) !== String(epoch.id) ||
      String(generation.plan_revision_id) !== String(campaign.current_plan_revision_id) ||
      String(metadata.epochId) !== String(epoch.id) ||
      (metadata.campaignId != null &&
        String(metadata.campaignId) !== String(job.campaign_id))
    )
      throw new Error(
        "Material-domain recovery requires the current campaign generation",
      );
    const units = (await connection.execute(sql`
      SELECT unit.id, attempt.token, unit.state, unit.active_seconds,
        unit.active_budget_seconds, work.id AS work_id, work.state AS work_state,
        work.stage, recipe.recipe,
        (work.stage = 2 AND ${progressiveFastPassPolicySql()}) AS steady_fast,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans existing
          WHERE existing.unit_id = unit.id) AS has_recovery_plan
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_cfd_execution_recipes recipe ON recipe.id = attempt.execution_recipe_id
      WHERE attempt.sim_job_id = ${simJobId}
        AND work.stage IN (2, 3)
      ORDER BY unit.ordinal, unit.id
    `)) as unknown as Array<{
      id: string;
      token: string;
      state: string;
      active_seconds: number;
      active_budget_seconds: number;
      work_id: string;
      work_state: string;
      stage: 2 | 3;
      steady_fast: boolean;
      recipe: Record<string, unknown>;
      has_recovery_plan: boolean;
    }>;
    if (!units.length) return 0;
    if (units.length > 512)
      throw new Error(
        "Material-domain recovery has no bounded parent unit scope",
      );
    const evidence = (await connection.execute(sql`
      SELECT attempt.unit_id, raw.id, receipt.evidence_signature,
        ${attemptDigestColumns(sql`raw`, true)}, raw.status, raw.valid_for_polar, raw.regime
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
      JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
      WHERE attempt.sim_job_id = ${simJobId}
        AND raw.status = 'failed'
        AND raw.valid_for_polar = false
        AND raw.regime = 'rans'
        AND raw.evidence_payload->>'failure_disposition' = 'material_domain'
      ORDER BY raw."createdAt", raw.id
      LIMIT 513
    `)) as unknown as Array<{
      unit_id: string;
      id: string;
      evidence_signature: string;
      evidence_payload: Record<string, unknown> | null;
      status: string;
      valid_for_polar: boolean;
      regime: string;
    }>;
    if (evidence.length > 512)
      throw new Error(
        "Material-domain recovery has unbounded diagnostic evidence",
      );
    const evidenceByUnit = new Map<string, (typeof evidence)[number]>();
    for (const item of evidence) {
      if (
        !item.evidence_payload ||
        !matchesOriginalAttemptDigest(item, item.evidence_signature)
      )
        throw new Error(
          "Material-domain recovery has changed diagnostic evidence",
        );
      if (evidenceByUnit.has(item.unit_id))
        throw new Error(
          "Material-domain recovery has competing diagnostic attempts",
        );
      evidenceByUnit.set(item.unit_id, item);
    }
    let inserted = 0;
    for (const unit of units) {
      if (unit.steady_fast) continue;
      if (unit.has_recovery_plan) {
        if (
          unit.state === "gap" &&
          Number(unit.active_seconds) < Number(unit.active_budget_seconds) &&
          ["pending", "gap"].includes(unit.work_state)
        ) {
          await connection.execute(sql`
            UPDATE progressive_cfd_units
            SET state = 'pending', lease_token = NULL, lease_owner = NULL,
              lease_until = NULL,
              error = 'material-domain failure; bounded rhoPimpleFoam fallback admitted'
            WHERE id = ${unit.id}::uuid AND state = 'gap'
              AND active_seconds < active_budget_seconds
              AND NOT EXISTS (
                SELECT 1 FROM progressive_cfd_attempts running
                WHERE running.unit_id = progressive_cfd_units.id
                  AND running.outcome = 'running'
              )
          `);
          await connection.execute(sql`
            UPDATE progressive_work SET state = 'pending', error = NULL,
              completed_at = NULL
            WHERE id = ${unit.work_id}::uuid AND state = 'gap'
          `);
        }
        continue;
      }
      const diagnostic = evidenceByUnit.get(unit.id);
      if (
        !diagnostic ||
        diagnostic.status !== "failed" ||
        diagnostic.valid_for_polar ||
        diagnostic.regime !== "rans"
      )
        continue;
      const recipe = progressiveMaterialDomainRecipe(unit.recipe, unit.stage);
      if (!recipe) continue;
      const values = {
        unit_id: unit.id,
        ordinal: 1,
        parent_attempt_token: unit.token,
        parent_job_id: simJobId,
        diagnostic_attempt_id: diagnostic.id,
        diagnostic_signature: diagnostic.evidence_signature,
        scope: "targeted",
        reason: "material_domain",
        recipe,
      };
      const [existing] = await connection.execute(sql`
        SELECT unit_id, ordinal, parent_attempt_token, parent_job_id,
          diagnostic_attempt_id, diagnostic_signature, scope, reason, recipe
        FROM progressive_cfd_recovery_plans
        WHERE unit_id = ${unit.id} AND ordinal = 1
      `);
      if (existing) {
        if (canonicalAnalysisJson(existing) !== canonicalAnalysisJson(values))
          throw new Error(
            "Material-domain recovery conflicts with the immutable existing plan",
          );
        continue;
      }
      await connection.execute(sql`
        INSERT INTO progressive_cfd_recovery_plans
          (unit_id, ordinal, parent_attempt_token, parent_job_id,
           diagnostic_attempt_id, diagnostic_signature, scope, reason, recipe)
        VALUES (${unit.id}, 1, ${unit.token}, ${simJobId}, ${diagnostic.id},
          ${diagnostic.evidence_signature}, 'targeted', 'material_domain',
          ${canonicalAnalysisJson(recipe)}::jsonb)
      `);
      inserted += 1;
    }
    return inserted;
  });
}

export async function supersedeProgressivePriorEvidence(
  db: DB,
  airfoilId: string,
  revisionId: string,
): Promise<void> {
  await db.execute(sql`
    WITH replacements AS (
      SELECT DISTINCT ON (prior.id) prior.id AS prior_id, prior.result_id AS prior_result_id,
        prior_cell.current_result_attempt_id AS current_prior_id, newer.result_id AS replacement_id
      FROM result_attempts prior
      JOIN results prior_cell ON prior_cell.id = prior.result_id
      JOIN progressive_cfd_evidence prior_receipt ON prior_receipt.result_attempt_id = prior.id
      JOIN progressive_cfd_attempts prior_execution ON prior_execution.token = prior_receipt.attempt_token
      JOIN progressive_cfd_attempts newer_execution ON newer_execution.unit_id = prior_execution.unit_id
      JOIN progressive_cfd_recovery_claims claim ON claim.attempt_token = newer_execution.token
      JOIN progressive_cfd_recovery_plans plan ON plan.id = claim.recovery_plan_id AND plan.unit_id = newer_execution.unit_id
      JOIN progressive_cfd_evidence newer_receipt ON newer_receipt.attempt_token = newer_execution.token
      JOIN result_attempts newer ON newer.id = newer_receipt.result_attempt_id
      JOIN result_classifications accepted ON accepted.result_attempt_id = newer.id
      WHERE prior.airfoil_id = ${airfoilId} AND prior.simulation_preset_revision_id = ${revisionId}
        AND newer.airfoil_id = prior.airfoil_id AND newer.aoa_deg = prior.aoa_deg AND newer.id <> prior.id
        AND newer.regime = 'urans' AND newer.status = 'done' AND newer.valid_for_polar AND accepted.state = 'accepted'
        AND newer.evidence_payload->>'fidelity' IN ('urans_precalc', 'urans_full')
        AND (prior.regime = 'rans' OR (prior.regime = 'urans' AND prior.evidence_payload->>'fidelity' = 'urans_precalc'
          AND newer.evidence_payload->>'fidelity' = 'urans_full' AND plan.ordinal = 2))
        AND coalesce((SELECT review.verdict FROM result_review_verdicts review WHERE review.result_id = newer.result_id
          AND review."revokedAt" IS NULL ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '') NOT IN ('exclude', 'defer')
      ORDER BY prior.id, CASE WHEN newer.evidence_payload->>'fidelity' = 'urans_full' THEN 0 ELSE 1 END,
        newer_execution.started_at DESC, newer."createdAt" DESC, newer.id
    )
    UPDATE result_classifications classification SET state = 'superseded_by_urans',
      superseded_by_result_id = replacements.replacement_id,
      reasons = array(SELECT DISTINCT unnest(classification.reasons || ARRAY['progressive-urans-replacement']::text[])),
      "updatedAt" = clock_timestamp()
    FROM replacements WHERE (classification.result_attempt_id = replacements.prior_id
      OR (classification.result_attempt_id IS NULL AND classification.result_id = replacements.prior_result_id
        AND replacements.current_prior_id = replacements.prior_id))
      AND classification.state IN ('accepted', 'needs_urans', 'superseded_by_urans')
  `);
}

export async function progressiveParentRevisionIds(
  db: DB,
  airfoilId: string,
  revisionId: string,
): Promise<string[]> {
  const parents = await db.execute(sql`
    SELECT DISTINCT parent_recipe.execution_revision_id AS id
    FROM progressive_cfd_execution_recipes child_recipe
    JOIN progressive_cfd_attempts child ON child.execution_recipe_id = child_recipe.id
    JOIN sim_jobs child_job ON child_job.id = child.sim_job_id
    JOIN progressive_cfd_recovery_claims child_claim ON child_claim.attempt_token = child.token
    JOIN progressive_cfd_recovery_plans child_plan ON child_plan.id = child_claim.recovery_plan_id AND child_plan.unit_id = child.unit_id
    JOIN progressive_cfd_attempts parent ON parent.token = child_plan.parent_attempt_token AND parent.unit_id = child.unit_id
    JOIN progressive_cfd_execution_recipes parent_recipe ON parent_recipe.id = parent.execution_recipe_id
    LEFT JOIN progressive_cfd_recovery_claims parent_claim ON parent_claim.attempt_token = parent.token
    LEFT JOIN progressive_cfd_recovery_plans parent_plan ON parent_plan.id = parent_claim.recovery_plan_id
    WHERE child_recipe.execution_revision_id = ${revisionId} AND child_job.airfoil_id = ${airfoilId}
      AND coalesce(parent_plan.ordinal, 0) < child_plan.ordinal
      AND parent_recipe.execution_revision_id <> child_recipe.execution_revision_id
    ORDER BY parent_recipe.execution_revision_id LIMIT 17
  `);
  if (parents.length > 16)
    throw new Error("Progressive cache recovery ancestry is unbounded");
  return parents.map((parent) => String(parent.id));
}
