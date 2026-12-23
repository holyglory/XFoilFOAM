import { paidWakeSpentSql } from "./progressive-fast-wake-history";
import { fastWakeBindingSql } from "./progressive-fast-wake";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2, rhoCohortBindingSql } from "./progressive-fast-rho-tail";
import { rhoRolloutBindingSql, rhoRolloutRuntimeSql } from "./progressive-fast-rho-rollout-binding";
import { hasFastFiniteDHoldProof, hasFastGasSelectorHoldProof, hasFastGasSelectorHoldProofV2, hasFastRhoTailHoldProof, hasFastRhoTailHoldProofV2, hasFastWakeHoldProof } from "../../engine-client/src/fast-wake-hold";
import { FAST_WAKE_MESHER_V1, isFastWakeMesher } from "../../engine-client/src/fast-wake";
import { fastFiniteDArchivedHoldSql, fastGasSelectorArchivedHoldSql, fastRhoTailArchivedHoldSql, fastWakeArchivedHoldSql } from "./progressive-fast-wake-hold";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { requestedOrderEligibleSql, requestedOrderModelSql } from "./steady-scheme";
import { effectiveProgressiveStageSql, progressiveFastPassPolicySql } from "./progressive-execution-policy";
import {
  classifyPolarEvidence,
  hasAmbiguousRansForceGeneration,
  PROGRESSIVE_COMPUTE_POLICY,
  type PolarEvidencePoint,
} from "@aerodb/core";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { validateProgressiveExecutionStopProof } from "./progressive-execution-stop-proof";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson, createAnalysisTarget, type AnalysisPhysical } from "./analysis-target";
import type { DB } from "./client";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { progressiveUnsteadyRecipe } from "./progressive-cfd-numerical-recovery";
import { verifyRepairedOriginalSweepFull } from "./progressive-repaired-full-verification";
import { unclaimedPreciseCompletionRetrySql } from "./progressive-completion-retry";
import { assertProgressiveRemoteEvidenceAttempt } from "./progressive-remote-evidence-receipts";
import { readSelectedPrecisePointSource } from "./progressive-remote-retention";
import { resolveProgressiveRemoteEvidence } from "./progressive-remote-evidence";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { assertProgressiveRemotePhysicalCase, precisePointMatchesSignedSolver } from "./progressive-remote-point-projection";
import type { SimulationSetupSnapshot } from "./simulation-setup";
import { precalcCellLockKey } from "./precalc-cell-lock";
import { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } from "./polar-compatibility-cache";
import { SOURCE_GEOMETRY_POLICY_VERSION } from "./progressive-evidence-geometry";
import {
  progressiveCfdNeverStartedAttemptCountSql,
  progressiveCfdOrdinaryAttemptCountSql,
  progressiveCfdMaterialDomainRecoveryAvailableSql,
  progressiveCfdMaterialPlanConsumptionAllowsAttemptSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
  progressiveCfdRepeatedMaterialFailureSql,
  progressiveCfdPreciseVerificationAvailableSql,
} from "./progressive-attempt-budget";
import {
  admitProgressiveCfdBudgetExtension,
  PROGRESSIVE_FAST_BUDGET_EXTENSION_SECONDS,
  PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS,
  progressiveCfdEffectiveBudgetSql,
} from "./progressive-cfd-budget-extension";

export type RepairedResultPublication = "published" | "rejected" | "waiting";
const STEADY_FAST_DIAGNOSIS = "stored RANS diagnosis; steady FAST excludes URANS recovery";

export interface RepairedProgressiveCfdEvidence {
  repairId: string;
  resultId: string;
  resultAttemptId: string;
  evidenceSignature: string;
}

export async function withRepairedProgressiveCfdEvidence(
  db: DB,
  input: RepairedProgressiveCfdEvidence,
  publish: (
    connection: DB,
    progressive: boolean,
  ) => Promise<RepairedResultPublication>,
): Promise<RepairedResultPublication> {
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
  if (
    ![input.repairId, input.resultId, input.resultAttemptId].every((id) =>
      uuid.test(id),
    ) ||
    !input.evidenceSignature
  )
    throw new Error(
      "Repaired progressive evidence requires exact repair identities",
    );
  const lost = new Error(
    "Repaired progressive evidence changed during publication",
  );
  let campaignLockTimeout: unknown = null;
  try {
    return await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [source] = await connection.execute(sql`
        SELECT job.id, job.request_payload->'progressive' AS progressive,
          EXISTS (SELECT FROM progressive_remote_evidence_receipts receipt
            WHERE receipt.sim_job_id = raw.sim_job_id AND receipt.result_attempt_id = raw.id) AS remote_source,
          evidence.attempt_token AS progressive_attempt_token,
          generation.epoch_id, generation.campaign_id
        FROM result_attempts raw
        LEFT JOIN sim_jobs job ON job.id = raw.sim_job_id
        LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id = raw.id
        LEFT JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
        LEFT JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
        LEFT JOIN progressive_work work ON work.id = unit.work_id
        LEFT JOIN progressive_generations generation ON generation.id = work.generation_id
        WHERE raw.id = ${input.resultAttemptId}::uuid AND raw.result_id = ${input.resultId}::uuid
      `);
      if (!source) return "waiting";
      if (!source.progressive) {
        if (
          source.progressive_attempt_token ||
          source.epoch_id ||
          source.campaign_id
        )
          return "waiting";
        return publish(connection, false);
      }
      if (!source.epoch_id || !source.campaign_id) return "waiting";
      if (!(await tryProgressiveAdmissionLock(connection))) return "waiting";
      const [epoch] = await connection.execute(sql`
        SELECT id, current FROM calculation_epochs WHERE id = ${source.epoch_id}::uuid FOR SHARE
      `);
      if (!epoch?.current) return "waiting";
      const [previousTimeout] = await connection.execute(sql`
        SELECT current_setting('lock_timeout') AS value, setting::integer AS milliseconds
        FROM pg_settings WHERE name = 'lock_timeout'
      `);
      const campaignWaitMilliseconds = Math.min(
        Number(previousTimeout.milliseconds) || 2_000,
        2_000,
      );
      await connection.execute(sql`
        SELECT set_config('lock_timeout', ${`${campaignWaitMilliseconds}ms`}, true)
      `);
      let campaign;
      try {
        [campaign] = await connection.execute(sql`
          SELECT id, status, current_plan_revision_id FROM sim_campaigns
          WHERE id = ${source.campaign_id}::uuid FOR UPDATE
        `);
      } catch (error) {
        const failure = error as { code?: string; cause?: { code?: string } };
        if (failure?.code === "55P03" || failure?.cause?.code === "55P03")
          campaignLockTimeout = error;
        throw error;
      }
      await connection.execute(sql`
        SELECT set_config('lock_timeout', ${String(previousTimeout.value)}, true)
      `);
      if (!campaign) return "waiting";
      const [scope] = await connection.execute(sql`
        SELECT generation.id AS generation_id, generation.epoch_id, generation.plan_revision_id,
          generation.status AS generation_status, generation.benchmark_only, work.id AS work_id, work.target_id, target.physical,
          work.stage, work.state AS work_state, ${effectiveProgressiveStageSql()} AS effective_stage,
          unit.id AS unit_id, unit.aoa_deg, unit.state AS unit_state, unit.recipe, unit.lease_token,
          unit.lease_owner, unit.lease_until, attempt.token, attempt.outcome,
          ${unclaimedPreciseCompletionRetrySql()} AS unclaimed_completion_retry,
          attempt.sim_job_id, attempt.execution_recipe_id, attempt.finished_at,
          recipe.source_revision_id, recipe.execution_revision_id, recipe.recipe AS execution_recipe,
          generation_scope.revision_id AS scope_revision_id,
          raw.id AS result_attempt_id, raw.result_id, raw.airfoil_id, raw.engine_job_id, raw.engine_case_slug, ${attemptDigestColumns(sql`raw`, true)},
          evidence.evidence_signature AS payload_signature,
          raw.status AS raw_status, raw.source AS raw_source, raw.valid_for_polar, ${requestedOrderEligibleSql(sql`raw.id`)} AS order_eligible,
          raw.converged, raw.stalled, raw.unsteady, raw.cl, raw.cd, raw.cm,
          classification.state AS classification_state,
          raw.error AS raw_error, raw.first_order_fallback, raw.final_residual, raw.iterations,
          revision.snapshot, airfoil.points,
          raw.regime, raw.evidence_payload->>'fidelity' AS fidelity,
          raw.airfoil_id = target.airfoil_id AND raw.aoa_deg = unit.aoa_deg AND raw.aoa_deg = ANY(generation_scope.angles)
            AND raw.simulation_preset_revision_id = recipe.execution_revision_id AS exact_cell,
          NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts newer
            WHERE newer.unit_id = unit.id
              AND (newer.started_at, newer.token) > (attempt.started_at, attempt.token)) AS latest,
          NOT EXISTS (SELECT 1 FROM result_attempts newer_raw
            WHERE newer_raw.result_id = raw.result_id
              AND (newer_raw."createdAt", newer_raw.id) > (raw."createdAt", raw.id)) AS latest_raw,
          NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts live
            JOIN progressive_cfd_units live_unit ON live_unit.id = live.unit_id
            JOIN progressive_work live_work ON live_work.id = live_unit.work_id
            WHERE live_work.generation_id = generation.id AND live_work.target_id = work.target_id
              AND live_unit.aoa_deg = unit.aoa_deg AND live.outcome = 'running') AS unowned,
          NOT EXISTS (SELECT FROM progressive_cfd_units owned
            JOIN progressive_work owned_work ON owned_work.id = owned.work_id
            WHERE owned_work.target_id = work.target_id AND owned.aoa_deg = unit.aoa_deg
              AND (owned.lease_token IS NOT NULL OR owned.lease_owner IS NOT NULL OR owned.lease_until IS NOT NULL))
          AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point
            JOIN sync_sweep_promises promise ON promise.id = point.promise_id
            WHERE point.airfoil_id = raw.airfoil_id
              AND point.simulation_preset_revision_id = raw.simulation_preset_revision_id
              AND point.aoa_deg = raw.aoa_deg AND point.status = 'active'
              AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp())
          AND NOT EXISTS (SELECT FROM progressive_remote_dispatches dispatch
            JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
            WHERE dispatch.sim_job_id = attempt.sim_job_id AND promise.status = 'active') AS unreserved,
          EXISTS (SELECT 1 FROM solver_evidence_archives archive
            WHERE archive.result_id = raw.result_id AND archive.result_attempt_id = raw.id
              AND archive.state = 'current') AS archived,
          NOT EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans recovery
            WHERE recovery.unit_id = unit.id AND recovery.parent_attempt_token = attempt.token) AS final_recipe,
          NOT EXISTS (SELECT 1 FROM result_review_verdicts review
            WHERE review.result_id = raw.result_id AND review."revokedAt" IS NULL
              AND review.verdict IN ('exclude', 'defer')) AS review_allowed,
          EXISTS (SELECT FROM results cell WHERE cell.id = raw.result_id
            AND cell.airfoil_id = raw.airfoil_id AND cell.aoa_deg = raw.aoa_deg
            AND cell.simulation_preset_revision_id = raw.simulation_preset_revision_id) AS steady_cell,
          NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id = unit.id)
          AND NOT EXISTS (SELECT FROM progressive_cfd_attempts live
            JOIN progressive_cfd_units owned ON owned.id = live.unit_id
            JOIN progressive_work owned_work ON owned_work.id = owned.work_id
            WHERE owned_work.target_id = work.target_id AND owned.aoa_deg = unit.aoa_deg AND live.outcome = 'running')
          AND NOT EXISTS (SELECT FROM sim_precalc_obligations obligation
            WHERE obligation.airfoil_id = raw.airfoil_id AND obligation.revision_id = raw.simulation_preset_revision_id
              AND obligation.aoa_deg = raw.aoa_deg AND obligation.state IN ('pending', 'running', 'blocked')) AS steady_unreserved
        FROM progressive_cfd_evidence evidence
        JOIN result_attempts raw ON raw.id = evidence.result_attempt_id
        JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
          AND attempt.sim_job_id = raw.sim_job_id
        JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
        JOIN progressive_work work ON work.id = unit.work_id
        JOIN progressive_generations generation ON generation.id = work.generation_id
          AND generation.campaign_id = ${campaign.id}::uuid
        JOIN progressive_generation_targets generation_scope
          ON generation_scope.generation_id = generation.id AND generation_scope.target_id = work.target_id
        JOIN polar_analysis_targets target ON target.id = work.target_id
        JOIN progressive_cfd_execution_recipes recipe ON recipe.id = attempt.execution_recipe_id
        JOIN simulation_preset_revisions revision ON revision.id = recipe.execution_revision_id
        JOIN airfoils airfoil ON airfoil.id = raw.airfoil_id
        LEFT JOIN result_classifications classification ON classification.result_attempt_id = raw.id
        WHERE raw.id = ${input.resultAttemptId}::uuid AND raw.result_id = ${input.resultId}::uuid
        FOR UPDATE OF generation, work, unit, attempt SKIP LOCKED
      `);
      if (!scope) return "waiting";
      const steady = scope.fidelity === "rans" && scope.regime === "rans";
      const [reuse] = await connection.execute(sql`
        SELECT source_attempt_token, source_result_attempt_id, source_evidence_signature,
          source_generation_id, source_execution_recipe_id
        FROM progressive_cfd_evidence_reuses WHERE successor_unit_id = ${scope.unit_id}::uuid
      `);
      const replay = scope.unit_state === "complete" && reuse != null;
      if (
        scope.epoch_id !== epoch.id ||
        scope.plan_revision_id !== campaign.current_plan_revision_id ||
        scope.stage !== 3 ||
        scope.benchmark_only !== false ||
        analysisContentHash(scope.physical) !== scope.target_id ||
        !scope.latest ||
        !scope.latest_raw ||
        !scope.unowned ||
        !scope.unreserved ||
        !scope.archived ||
        !scope.exact_cell ||
        !scope.review_allowed ||
        !scope.final_recipe ||
        scope.raw_status !== "done" ||
        scope.raw_source !== "solved" ||
        !scope.valid_for_polar || scope.order_eligible !== true ||
        (!steady && (scope.fidelity !== "urans_full" || scope.regime !== "urans")) ||
        (steady && (hasAmbiguousRansForceGeneration(scope.evidence_payload) ||
          scope.classification_state !== "accepted" || !scope.converged || scope.stalled === true || scope.unsteady === true ||
          !scope.finished_at || !scope.steady_cell || !scope.steady_unreserved ||
          analysisContentHash(scope.execution_recipe) !== analysisContentHash(scope.recipe))) ||
        scope.outcome !== "failed" ||
        scope.lease_token != null ||
        scope.lease_owner != null ||
        scope.lease_until != null ||
        (!replay &&
          ((scope.unit_state !== "gap" && scope.unclaimed_completion_retry !== true) ||
            !["pending", "gap"].includes(String(scope.work_state)) ||
            scope.generation_status !== "active" ||
            scope.effective_stage !== 3 ||
            !["active", "attention", "paused"].includes(
              String(campaign.status),
            ))) ||
        (replay &&
          (!["active", "complete"].includes(String(scope.generation_status)) ||
            !["active", "attention", "paused", "completed"].includes(
              String(campaign.status),
            ))) ||
        (reuse &&
          (reuse.source_attempt_token !== scope.token ||
            reuse.source_result_attempt_id !== input.resultAttemptId ||
            reuse.source_evidence_signature !== scope.payload_signature ||
            reuse.source_generation_id !== scope.generation_id ||
            reuse.source_execution_recipe_id !== scope.execution_recipe_id)) ||
        scope.source_revision_id !== scope.scope_revision_id ||
        analysisContentHash({
          sourceRevisionId: scope.source_revision_id,
          recipe: scope.execution_recipe,
        }) !== scope.execution_recipe_id ||
        !matchesOriginalAttemptDigest(scope, scope.payload_signature)
      )
        return "waiting";
      let originalSweepVerification = false;
      const changedRecipe = analysisContentHash(scope.execution_recipe) !== analysisContentHash(scope.recipe);
      if (changedRecipe) {
        const [claimedPlan] = await connection.execute(sql`
          SELECT plan.ordinal FROM progressive_cfd_recovery_claims claim
          JOIN progressive_cfd_recovery_plans plan ON plan.id=claim.recovery_plan_id
          WHERE claim.attempt_token=${scope.token}::uuid FOR SHARE OF claim,plan
        `);
        if (claimedPlan?.ordinal === 2) {
          if (!(await verifyRepairedOriginalSweepFull(connection, scope, String(campaign.id), String(epoch.id))))
            return "waiting";
          originalSweepVerification = true;
        }
      }
      if (changedRecipe && !originalSweepVerification) {
        const [recovery] = await connection.execute(sql`
          SELECT plan.reason, plan.recipe, plan.diagnostic_signature,
            parent.token, parent.execution_recipe_id,
            parent_recipe.recipe AS parent_recipe, parent_recipe.source_revision_id,
            parent_job.id AS parent_job_id, parent_job.engine_job_id, parent_job.request_payload,
            ${attemptDigestColumns(sql`diagnostic`, true)}, classification.state AS classification,
            evidence.evidence_signature, stopped.proof, stopped.proof_signature
          FROM progressive_cfd_recovery_claims claim
          JOIN progressive_cfd_recovery_plans plan ON plan.id = claim.recovery_plan_id
            AND plan.unit_id = ${scope.unit_id}::uuid
          JOIN progressive_cfd_attempts parent ON parent.token = plan.parent_attempt_token
            AND parent.unit_id = plan.unit_id AND parent.sim_job_id = plan.parent_job_id
            AND parent.token <> ${scope.token}::uuid AND parent.outcome IN ('complete', 'failed', 'cancelled')
          JOIN progressive_cfd_execution_recipes parent_recipe ON parent_recipe.id = parent.execution_recipe_id
          JOIN sim_jobs parent_job ON parent_job.id = parent.sim_job_id
            AND parent_job.campaign_id = ${campaign.id}::uuid AND parent_job.airfoil_id = ${scope.airfoil_id}::uuid
            AND parent_job.simulation_preset_revision_id = parent_recipe.execution_revision_id
            AND parent_job.status IN ('done', 'failed', 'cancelled')
          JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = parent_job.id
            AND stopped.engine_job_id = parent_job.engine_job_id AND stopped.epoch_id = ${epoch.id}::uuid
          JOIN result_attempts diagnostic ON diagnostic.id = plan.diagnostic_attempt_id
            AND diagnostic.sim_job_id = parent_job.id AND diagnostic.airfoil_id = ${scope.airfoil_id}::uuid
            AND diagnostic.simulation_preset_revision_id = parent_recipe.execution_revision_id
            AND diagnostic.aoa_deg = ${scope.aoa_deg} AND diagnostic.regime = 'rans'
            AND diagnostic.source = 'solved' AND diagnostic.status IN ('done', 'failed')
            AND diagnostic.engine_job_id = parent_job.engine_job_id
            AND jsonb_typeof(diagnostic.evidence_payload) = 'object'
          JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id = diagnostic.id
            AND evidence.attempt_token = parent.token
          LEFT JOIN result_classifications classification ON classification.result_attempt_id = diagnostic.id
          WHERE claim.attempt_token = ${scope.token}::uuid AND plan.ordinal = 1 AND plan.scope = 'targeted'
            -- Diagnostic-backed original sweeps never authorize targeted repaired-evidence publication.
            AND plan.diagnostic_point_content_signature IS NULL
            AND plan.reason IN ('needs_urans', 'hard_solver')
            AND NOT EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans newer
              WHERE newer.unit_id = plan.unit_id AND newer.ordinal > plan.ordinal)
          ORDER BY plan.ordinal, plan.id, parent.token, diagnostic.id
          FOR SHARE OF claim, plan, parent, parent_recipe, parent_job, diagnostic, evidence, stopped
        `);
        if (
          !recovery ||
          recovery.source_revision_id !== scope.source_revision_id ||
          analysisContentHash(recovery.parent_recipe) !==
            analysisContentHash(scope.recipe) ||
          analysisContentHash({
            sourceRevisionId: recovery.source_revision_id,
            recipe: recovery.parent_recipe,
          }) !== recovery.execution_recipe_id ||
          !matchesOriginalAttemptDigest(recovery, recovery.evidence_signature) ||
          recovery.evidence_signature !== recovery.diagnostic_signature ||
          analysisContentHash(recovery.proof) !== recovery.proof_signature
        )
          return "waiting";
        const diagnosis = recovery.evidence_payload as Record<string, unknown>;
        const reason = recovery.reason;
        if (
          (reason !== "needs_urans" && reason !== "hard_solver") ||
          ["infrastructure", "deterministic_mesh", "material_domain"].includes(
            String(diagnosis.failure_disposition),
          ) ||
          (reason === "hard_solver"
            ? diagnosis.failure_disposition !== "hard_solver"
            : diagnosis.failure_disposition === "hard_solver" ||
              !["needs_urans", "superseded_by_urans"].includes(
                String(recovery.classification),
              ))
        )
          return "waiting";
        const expected = progressiveUnsteadyRecipe(
          recovery.parent_recipe as Record<string, unknown>,
          reason,
        );
        if (!expected) return "waiting";
        expected.uransFidelity = "full";
        if (
          analysisContentHash(expected) !== analysisContentHash(recovery.recipe) ||
          analysisContentHash(recovery.recipe) !==
            analysisContentHash(scope.execution_recipe)
        )
          return "waiting";
        assertProgressiveExecutionIdentity(
          String(recovery.parent_job_id),
          recovery.engine_job_id as string | null,
          recovery.request_payload,
        );
        const parentMetadata = (
          recovery.request_payload as { progressive: Record<string, unknown> }
        ).progressive;
        const parentProof = recovery.proof as EngineExecutionStopProof;
        validateProgressiveExecutionStopProof(parentProof);
        if (
          parentMetadata.epochId !== epoch.id ||
          parentMetadata.generationId !== scope.generation_id ||
          parentMetadata.targetId !== scope.target_id ||
          parentMetadata.stage !== 3 ||
          parentMetadata.recipeId !== recovery.execution_recipe_id ||
          !Array.isArray(parentMetadata.tokens) ||
          !parentMetadata.tokens.includes(recovery.token) ||
          parentProof.job_id !== recovery.engine_job_id ||
          parentProof.ownership_basis === "never_started_cancellation_fence"
        )
          return "waiting";
      }
      const [job] = await connection.execute(sql`
        SELECT id, campaign_id, airfoil_id, simulation_preset_revision_id, engine_job_id, request_payload, status, "ingestedAt",
          (ingest_lease_expires_at <= clock_timestamp()
            OR (ingest_lease_token IS NULL AND ingest_lease_expires_at IS NULL)) AS ingestion_released
        FROM sim_jobs WHERE id = ${scope.sim_job_id}::uuid FOR UPDATE
      `);
      if (
        !job ||
        !["done", "failed", "cancelled"].includes(String(job.status)) ||
        !job.ingestedAt ||
        job.campaign_id !== campaign.id ||
        job.airfoil_id !== scope.airfoil_id ||
        job.simulation_preset_revision_id !== scope.execution_revision_id ||
        job.ingestion_released !== true
      )
        return "waiting";
      assertProgressiveExecutionIdentity(
        String(job.id),
        job.engine_job_id as string | null,
        job.request_payload,
      );
      const metadata = (
        job.request_payload as { progressive: Record<string, unknown> }
      ).progressive;
      if (
        metadata.epochId !== epoch.id ||
        metadata.generationId !== scope.generation_id ||
        metadata.targetId !== scope.target_id ||
        metadata.stage !== 3 ||
        metadata.recipeId !== scope.execution_recipe_id ||
        !Array.isArray(metadata.tokens) ||
        !metadata.tokens.includes(scope.token) ||
        scope.engine_job_id !== job.engine_job_id
      )
        return "waiting";
      const [stop] = await connection.execute(sql`
        SELECT proof, proof_signature FROM progressive_cfd_execution_stops
        WHERE sim_job_id = ${job.id}::uuid AND engine_job_id = ${job.engine_job_id}
          AND epoch_id = ${epoch.id}::uuid FOR SHARE
      `);
      if (!stop || analysisContentHash(stop.proof) !== stop.proof_signature)
        return "waiting";
      validateProgressiveExecutionStopProof(
        stop.proof as EngineExecutionStopProof,
      );
      if ((stop.proof as EngineExecutionStopProof).job_id !== job.engine_job_id)
        return "waiting";
      if ((stop.proof as EngineExecutionStopProof).ownership_basis === "never_started_cancellation_fence")
        return "waiting";
      if (steady) {
        const method = await resolveRevisionMethodCompatibilityHash(connection, String(scope.execution_revision_id));
        if (!method) return "waiting";
        // Match normal cell/cache/evidence ownership. Try-locking every key
        // prevents this repair from waiting behind an inverse publication order.
        for (const key of [precalcCellLockKey({ airfoilId: String(scope.airfoil_id),
          revisionId: String(scope.execution_revision_id), aoaDeg: Number(scope.aoa_deg) }),
          `polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${scope.airfoil_id}:${method}`,
          `polar-revision:${scope.airfoil_id}:${scope.execution_revision_id}`,
          `result-evidence:${input.resultId}`, `result-review-verdict:${input.resultId}`]) {
          const [lock] = await connection.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${key},0)) AS acquired`);
          if (lock?.acquired !== true) return "waiting";
        }
        const [reservation] = await connection.execute(sql`SELECT
          EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
            WHERE point.airfoil_id=${scope.airfoil_id}::uuid AND point.simulation_preset_revision_id=${scope.execution_revision_id}::uuid
              AND point.aoa_deg=${scope.aoa_deg} AND point.status='active' AND promise.status='active'
              AND promise."expiresAt">clock_timestamp()) OR
          EXISTS (SELECT FROM sim_precalc_obligations obligation WHERE obligation.airfoil_id=${scope.airfoil_id}::uuid
            AND obligation.revision_id=${scope.execution_revision_id}::uuid AND obligation.aoa_deg=${scope.aoa_deg}
            AND obligation.state IN ('pending','running','blocked')) AS present`);
        if (reservation?.present !== false) return "waiting";
        await connection.execute(sql`SELECT id FROM result_attempts WHERE id=${input.resultAttemptId}::uuid FOR SHARE`);
        const [geometry] = await connection.execute(sql`SELECT points FROM airfoils WHERE id=${scope.airfoil_id}::uuid FOR SHARE`);
        if (!geometry || canonicalAnalysisJson(geometry.points) !== canonicalAnalysisJson(scope.points)) return "waiting";
      }
      // A remote original remains authoritative through its registered signed
      // point receipt, including historical FULL URANS dispatched from an older
      // steady recipe. Never rewrite that recipe or infer a new steady solve.
      // Assignment and report hashes identify different signed documents; keep
      // separate SQL names so the driver cannot overwrite one with the other.
      const [remote] = await connection.execute(sql`
        SELECT dispatch.solver_id, dispatch.promise_id, dispatch.envelope,
          dispatch.content_signature AS assignment_signature, receipt.remote_result_id,
          receipt.remote_result_attempt_id, receipt.sequence, receipt.point_content_signature,
          report.content_signature AS report_signature, sender.revoked_at, promise.status AS promise_status,
          promise.registered_solver_id AS promise_solver_id
        FROM progressive_remote_dispatches dispatch
        JOIN registered_remote_solvers sender ON sender.id = dispatch.solver_id
        JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
        LEFT JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id = dispatch.sim_job_id
          AND receipt.result_attempt_id = ${input.resultAttemptId}::uuid AND NOT receipt.storage_only
        LEFT JOIN progressive_remote_reports report ON report.sim_job_id = receipt.sim_job_id AND report.sequence = receipt.sequence
        WHERE dispatch.sim_job_id = ${job.id}::uuid
        FOR SHARE OF dispatch, sender, promise
      `);
      // Steady recovery is admitted only through the original authenticated
      // remote source. Local or legacy guesses must retain the existing gap.
      if (steady && !remote) return "waiting";
      if (remote || source.remote_source || (job.request_payload as { remoteProgressiveExecution?: unknown }).remoteProgressiveExecution) {
        if (!remote?.remote_result_attempt_id || !remote.assignment_signature || !remote.report_signature || remote.revoked_at != null ||
            remote.promise_status === "active" || remote.promise_solver_id !== remote.solver_id) return "waiting";
        const envelope = remote.envelope as { scope: unknown; request: { solver?: {
          flow_solver_family?: string; force_transient?: boolean; urans_fidelity?: string;
        } } };
        const request = job.request_payload as { progressive: unknown; engineRequest: unknown };
        if (canonicalAnalysisJson(request.progressive) !== canonicalAnalysisJson(envelope.scope) ||
            canonicalAnalysisJson(request.engineRequest) !== canonicalAnalysisJson(envelope.request)) return "waiting";
        const actual = envelope.request.solver;
        if (!steady && (actual?.force_transient !== true || actual.urans_fidelity !== "full" ||
            !["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(actual.flow_solver_family ?? ""))) return "waiting";
        try { await assertProgressiveRemoteEvidenceAttempt(connection, {
          solverId: String(remote.solver_id), promiseId: String(remote.promise_id), engineJobId: String(job.id),
          resultAttemptId: input.resultAttemptId, remoteResultId: String(remote.remote_result_id),
          remoteResultAttemptId: String(remote.remote_result_attempt_id), aoaDeg: Number(scope.aoa_deg),
          engineCaseSlug: scope.engine_case_slug == null ? null : String(scope.engine_case_slug),
          progressiveEvidence: { sequence: Number(remote.sequence), reportContentSignature: String(remote.report_signature),
            pointContentSignature: String(remote.point_content_signature) },
        }); } catch (error) {
          const failure = error as { code?: unknown; cause?: { code?: unknown } };
          if (error instanceof Error && ["Error", "ProgressiveRemoteEvidenceConflict"].includes(error.name) &&
              !failure.code && !failure.cause?.code) return "waiting";
          throw error;
        }
        if (steady || originalSweepVerification) {
          try {
            const signed = verifyProgressiveRemoteExecution(remote.envelope, {
              executionId: String(job.id), solverId: String(remote.solver_id),
              promiseId: String(remote.promise_id), contentSignature: String(remote.assignment_signature),
            });
            const snapshot = scope.snapshot as SimulationSetupSnapshot;
            const physical = scope.physical as AnalysisPhysical;
            if (!snapshot.material || !precisePointMatchesSignedSolver(steady ? "rans" : "urans", snapshot, scope.execution_recipe, signed.request) ||
                !signed.scope.units.some(unit => unit.unitId === scope.unit_id && unit.token === scope.token && unit.alpha === scope.aoa_deg) ||
                createAnalysisTarget({ airfoilId: String(scope.airfoil_id), points: scope.points as Array<{ x: number; y: number }>,
                  snapshot, material: { ...snapshot.material, speedOfSound: snapshot.material.speedOfSound ?? null },
                  transition: physical.transition, branch: physical.branch }).signature !== scope.target_id ||
                canonicalAnalysisJson(signed.request.airfoil.points) !== canonicalAnalysisJson(physical.geometry)) return "waiting";
            // This reader authenticates final-report membership, the exact
            // generation-pinned archive and custody. Cold sources must have
            // been prepared outside these publication locks by the caller.
            const point = await readSelectedPrecisePointSource(connection, String(job.id), input.resultAttemptId);
            const finalStop = point?.report.stopProof;
            if (!point || !finalStop || point.report.assignmentSignature !== signed.contentSignature ||
                finalStop.job_id !== job.engine_job_id || finalStop.ownership_basis === "never_started_cancellation_fence" ||
                analysisContentHash(finalStop) !== stop.proof_signature) return "waiting";
            const reported = await resolveProgressiveRemoteEvidence(connection, point.source.delivery);
            if (!reported) return "waiting";
            assertProgressiveRemotePhysicalCase(reported, snapshot);
            const verified = await assertProgressiveRemoteEvidenceAttempt(connection, {
              ...point.source.delivery, resultAttemptId: input.resultAttemptId,
            }, true);
            if (steady) {
              const payload = verified.payload as Record<string, unknown>;
              if (hasAmbiguousRansForceGeneration(payload)) return "waiting";
              const hold =
                payload.rans_hold_certificate ?? payload.ransHoldCertificate ?? null;
              const classification = classifyPolarEvidence([
                {
                  a: Number(scope.aoa_deg),
                  cl: scope.cl as number | null,
                  cd: scope.cd as number | null,
                  cm: scope.cm as number | null,
                  status: "done",
                  source: "solved",
                  regime: "rans",
                  fidelity: "rans",
                  validForPolar: true,
                  converged: true,
                  stalled: false,
                  unsteady: false,
                  error: scope.raw_error as string | null,
                  firstOrderFallback: scope.first_order_fallback as boolean | null,
                  finalResidual: scope.final_residual as number | null,
                  iterations: scope.iterations as number | null,
                  ransHoldCertificate: hold as PolarEvidencePoint["ransHoldCertificate"],
                },
              ]).classifications[0];
              if (classification?.state !== "accepted") return "waiting";
            }
          } catch (error) {
            const failure = error as { code?: unknown; cause?: { code?: unknown } };
            if (error instanceof Error && ["Error", "ProgressiveRemoteEvidenceConflict"].includes(error.name) &&
                !failure.code && !failure.cause?.code) return "waiting";
            throw error;
          }
        }
      }
      if (steady) {
        // A review mutation uses this same advisory. Refuse contention rather
        // than hold an inverse cache/review lock order or publish past a veto.
        const [reviewLock] = await connection.execute(sql`SELECT pg_try_advisory_xact_lock(
          hashtextextended(${`result-review-verdict:${input.resultId}`}, 0)) AS acquired`);
        if (reviewLock?.acquired !== true) return "waiting";
        const [veto] = await connection.execute(sql`SELECT id FROM result_review_verdicts
          WHERE result_id = ${input.resultId}::uuid AND "revokedAt" IS NULL AND verdict IN ('exclude', 'defer') LIMIT 1`);
        if (veto) return "waiting";
      }
      const publication = await publish(connection, true);
      if (publication !== "published") return publication;
      const [accepted] = await connection.execute(sql`
        SELECT raw.id FROM result_attempts raw
        JOIN results cell ON cell.id = raw.result_id AND cell.current_result_attempt_id = raw.id
          AND cell.sim_job_id = raw.sim_job_id AND cell.status = 'done'
        JOIN result_classifications classification ON classification.result_attempt_id = raw.id
          AND classification.state = 'accepted' AND ${requestedOrderEligibleSql(sql`raw.id`)}
        JOIN result_media_repairs repair ON repair.id = ${input.repairId}::uuid
          AND repair.result_id = cell.id AND repair.result_attempt_id = raw.id
          AND repair.state = 'done' AND repair.evidence_signature = ${input.evidenceSignature}
        WHERE raw.id = ${input.resultAttemptId}::uuid AND raw.result_id = ${input.resultId}::uuid
          AND (${!steady} OR EXISTS (SELECT FROM result_classifications public_classification
            WHERE public_classification.result_id = cell.id AND public_classification.state = 'accepted'))
      `);
      if (!accepted) throw lost;
      await connection.execute(sql`
        INSERT INTO progressive_cfd_evidence_reuses (successor_unit_id, source_attempt_token,
          source_result_attempt_id, source_evidence_signature, source_generation_id, source_execution_recipe_id)
        VALUES (${scope.unit_id}::uuid, ${scope.token}::uuid, ${input.resultAttemptId}::uuid,
          ${scope.payload_signature}, ${scope.generation_id}::uuid, ${scope.execution_recipe_id})
        ON CONFLICT (successor_unit_id) DO NOTHING
      `);
      if (!replay) {
        const updated = await connection.execute(sql`
          UPDATE progressive_cfd_units SET state = 'complete', error = NULL
          WHERE id = ${scope.unit_id}::uuid AND state = ${scope.unit_state}
            AND lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL RETURNING id
        `);
        if (updated.length !== 1) throw lost;
        await connection.execute(sql`
          UPDATE progressive_work SET state = 'pending', error = NULL, completed_at = NULL
          WHERE id = ${scope.work_id}::uuid AND state = 'gap'
        `);
      }
      return "published";
    });
  } catch (error) {
    if (
      error === lost ||
      (campaignLockTimeout !== null && error === campaignLockTimeout)
    )
      return "waiting";
    throw error;
  }
}

export { validateProgressiveExecutionStopProof };

export async function acknowledgeProgressiveCfdExecutionStop(
  db: DB,
  input: { simJobId: string; proof: EngineExecutionStopProof },
): Promise<{ epochId: string; replayed: boolean }> {
  validateProgressiveExecutionStopProof(input.proof);
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [job] = await connection.execute(sql`
      SELECT campaign_id, engine_job_id, request_payload, request_payload->'progressive' AS progressive FROM sim_jobs WHERE id = ${input.simJobId}
    `);
    const metadata = job?.progressive as Record<string, unknown> | null;
    if (!metadata || job.engine_job_id !== input.proof.job_id)
      throw new Error(
        "Execution-stop proof does not belong to this progressive engine job",
      );
    assertProgressiveExecutionIdentity(
      input.simJobId,
      input.proof.job_id,
      job.request_payload,
    );
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE id = ${String(metadata.epochId)} FOR SHARE`,
    );
    if (!epoch)
      throw new Error("Execution-stop proof has no calculation epoch");
    const [campaign] = await connection.execute(
      sql`SELECT id FROM sim_campaigns WHERE id = ${job.campaign_id} FOR UPDATE`,
    );
    if (!campaign)
      throw new Error("Execution-stop proof has no campaign ownership");
    const units = await connection.execute(sql`
      SELECT attempt.token, attempt.execution_recipe_id, generation.id AS generation_id, generation.epoch_id,
        generation.campaign_id, work.target_id, work.stage
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      WHERE attempt.sim_job_id = ${input.simJobId}
      ORDER BY unit.ordinal, unit.id FOR UPDATE OF generation, work, unit, attempt
    `);
    const tokens = metadata.tokens;
    if (
      !units.length ||
      !Array.isArray(tokens) ||
      tokens.length !== units.length ||
      new Set(tokens).size !== units.length ||
      units.some(
        (unit) =>
          unit.generation_id !== metadata.generationId ||
          unit.epoch_id !== epoch.id ||
          unit.campaign_id !== campaign.id ||
          unit.target_id !== metadata.targetId ||
          unit.stage !== metadata.stage ||
          unit.execution_recipe_id !== metadata.recipeId ||
          !tokens.includes(unit.token),
      )
    )
      throw new Error(
        "Execution-stop proof differs from its immutable progressive unit scope",
      );
    const [lockedJob] = await connection.execute(sql`
      SELECT engine_job_id, request_payload->'progressive' AS progressive FROM sim_jobs WHERE id = ${input.simJobId} FOR UPDATE
    `);
    if (
      !lockedJob ||
      lockedJob.engine_job_id !== input.proof.job_id ||
      analysisContentHash(lockedJob.progressive) !==
        analysisContentHash(metadata)
    )
      throw new Error(
        "Progressive execution ownership changed while acknowledging its stop",
      );
    if (input.proof.ownership_basis === "never_started_cancellation_fence") {
      const [evidence] = await connection.execute(sql`
        SELECT EXISTS (SELECT 1 FROM result_attempts WHERE sim_job_id = ${input.simJobId})
          OR EXISTS (SELECT 1 FROM progressive_cfd_runtime_progress runtime JOIN progressive_cfd_attempts attempt
            ON attempt.token = runtime.attempt_token WHERE attempt.sim_job_id = ${input.simJobId} AND runtime.active_seconds > 0) AS present
      `);
      if (evidence?.present)
        throw new Error(
          "Never-started execution proof conflicts with stored solver attempts",
        );
    }
    const [existing] = await connection.execute(
      sql`SELECT engine_job_id, epoch_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${input.simJobId}`,
    );
    if (existing) {
      if (
        existing.engine_job_id !== input.proof.job_id ||
        existing.epoch_id !== epoch.id
      )
        throw new Error(
          "Execution-stop acknowledgement conflicts with its original ownership",
        );
      return { epochId: String(epoch.id), replayed: true };
    }
    await connection.execute(sql`
      INSERT INTO progressive_cfd_execution_stops(sim_job_id, engine_job_id, epoch_id, proof, proof_signature, observed_at)
      VALUES (${input.simJobId}, ${input.proof.job_id}, ${epoch.id}, ${canonicalAnalysisJson(input.proof)}::jsonb,
        ${analysisContentHash(input.proof)}, ${input.proof.observed_at}::timestamptz)
    `);
    return { epochId: String(epoch.id), replayed: false };
  });
}

export async function settleProgressiveCfdExecution(
  db: DB,
  simJobId: string,
  options: {
    recoverNeverStarted?: boolean;
    recoverStoredEvidence?: {
      resultAttemptIds: string[];
      scope: import("./progressive-cfd-evidence").ProgressiveStorageEvidenceRecoveryScope;
    };
  } = {},
): Promise<{
  complete: number;
  retry: number;
  gaps: number;
  cancelled: number;
  waiting: number;
}> {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const counts = { complete: 0, retry: 0, gaps: 0, cancelled: 0, waiting: 0 };
    if (options.recoverStoredEvidence) {
      const { assertProgressiveStorageEvidenceRecoveryJob } =
        await import("./progressive-cfd-evidence");
      await assertProgressiveStorageEvidenceRecoveryJob(
        connection,
        simJobId,
        options.recoverStoredEvidence.scope,
        options.recoverStoredEvidence.resultAttemptIds,
      );
    }
    const [stop] = await connection.execute(
      sql`SELECT proof FROM progressive_cfd_execution_stops WHERE sim_job_id = ${simJobId}`,
    );
    if (!stop)
      throw new Error(
        "Progressive CFD execution has no persisted stop acknowledgement",
      );
    await acknowledgeProgressiveCfdExecutionStop(connection, {
      simJobId,
      proof: stop.proof as EngineExecutionStopProof,
    });
    await connection.execute(sql`UPDATE progressive_cfd_units unit SET state = 'blocked',
        lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        error = 'Physical stop acknowledged after the execution lease expired'
      FROM progressive_cfd_attempts attempt
      WHERE attempt.unit_id = unit.id AND attempt.sim_job_id = ${simJobId}
        AND attempt.outcome = 'running' AND unit.state = 'leased'
        AND unit.lease_token = attempt.token AND unit.lease_until <= clock_timestamp()`);
    const [job] = await connection.execute(
      sql`SELECT status, engine_state, "ingestedAt", current_setting('jit') AS settlement_jit,
        request_payload#>>'{engineRequest,mesh,mesher}' AS mesher,
        request_payload#>'{engineRequest,solver,fast_finite_d_version}' AS finite_d,
        request_payload#>'{engineRequest,solver,fast_rho_tail_version}' AS rho_tail,
        request_payload#>'{engineRequest,solver,fast_gas_selector_version}' AS gas_selector
        FROM sim_jobs WHERE id = ${simJobId}`,
    );
    if (
      !job ||
      !["done", "failed", "cancelled", "ingesting"].includes(String(job.status))
    )
      return { ...counts, waiting: 1 };
    const storedEvidenceIds = [
      ...new Set(options.recoverStoredEvidence?.resultAttemptIds ?? []),
    ];
    if (storedEvidenceIds.length > 2048)
      throw new Error(
        "Progressive stored-evidence recovery exceeds its bounded case scope",
      );
    const historicalEvidence = storedEvidenceIds.length
      ? sql`EXISTS (SELECT 1 FROM progressive_cfd_evidence historical_evidence
          WHERE historical_evidence.attempt_token = attempt.token
            AND historical_evidence.result_attempt_id IN (${sql.join(
              storedEvidenceIds.map((id) => sql`${id}::uuid`),
              sql`, `,
            )}))`
      : sql`false`;
    const selectedReceiptScope = options.recoverStoredEvidence
      ? sql`AND receipt.result_attempt_id IN (${sql.join(
          storedEvidenceIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )})`
      : sql``;
    if (!job.ingestedAt) {
      const [current] = await connection.execute(sql`
      SELECT EXISTS (
        SELECT 1 FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
          JOIN progressive_work work ON work.id = unit.work_id
          JOIN progressive_generations generation ON generation.id = work.generation_id
          JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id
          JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
          WHERE attempt.sim_job_id = ${simJobId} AND attempt.outcome = 'running' AND epoch.current
            AND generation.status = 'active' AND generation.plan_revision_id = campaign.current_plan_revision_id
            AND campaign.status IN ('active', 'attention', 'paused')
        ) AS value,
        EXISTS (
          SELECT 1 FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
          WHERE attempt.sim_job_id = ${simJobId} AND attempt.outcome = 'running'
            AND unit.state = 'blocked' AND unit.lease_token IS NULL AND unit.lease_until IS NULL
        ) AS stopped_pending,
        NOT EXISTS (
          SELECT 1 FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
          WHERE attempt.sim_job_id = ${simJobId} AND attempt.outcome = 'running'
            AND NOT (unit.state = 'blocked' AND unit.lease_token IS NULL AND unit.lease_until IS NULL)
        ) AS no_active_running_lease
      `);
      if (
        current?.value &&
        !(
          job.status === "ingesting" &&
          current.stopped_pending &&
          current.no_active_running_lease
        )
      )
        return { ...counts, waiting: 1 };
    }
    const wake = isFastWakeMesher(job.mesher);
    const finite = job.finite_d != null;
    const rho = job.rho_tail != null || finite;
    const compact = job.rho_tail === 2;
    const gas = job.gas_selector != null;
    const pilot = wake || rho || gas;
    const archived = finite ? fastFiniteDArchivedHoldSql : gas ? fastGasSelectorArchivedHoldSql : rho ? fastRhoTailArchivedHoldSql : fastWakeArchivedHoldSql;
    const sources = await connection.execute(sql`
      SELECT receipt.result_attempt_id, raw.regime, raw.unsteady,
        ${compact || finite ? sql`raw.sim_job_id = attempt.sim_job_id AND raw.status = 'failed'
          AND NOT raw.valid_for_polar AND NOT raw.converged AS failed_compact,` : sql``}
        ${pilot ? sql`raw.sim_job_id=attempt.sim_job_id AND
          ${archived(sql`raw`)}` : sql`false`} AS archived_hold,
        receipt.evidence_signature, ${attemptDigestColumns(sql`raw`, true)} FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
      JOIN result_attempts raw ON raw.id = receipt.result_attempt_id WHERE attempt.sim_job_id = ${simJobId}
        ${selectedReceiptScope} LIMIT 2049
    `);
    if (
      sources.length > 2048 ||
      sources.some(
        (source) =>
          !matchesOriginalAttemptDigest(source, source.evidence_signature),
      )
    )
      throw new Error(
        "Progressive CFD settlement has changed or unbounded receipt evidence",
      );
    // Classification and old fit contributors can predate the provenance guard.
    // Compact archived payloads retain the artifact paths and fallback metadata.
    const ambiguousAttempts = sources
      .filter((source) =>
        source.regime === "rans" && source.unsteady !== true &&
        hasAmbiguousRansForceGeneration(source.evidence_payload))
      .map((source) => String(source.result_attempt_id));
    const proof = finite ? hasFastFiniteDHoldProof : job.gas_selector === 2 ? hasFastGasSelectorHoldProofV2 : gas ? hasFastGasSelectorHoldProof :
      compact ? hasFastRhoTailHoldProofV2 : rho ? hasFastRhoTailHoldProof : hasFastWakeHoldProof;
    const proved = pilot ? sources.filter(source => source.archived_hold === true &&
      proof(source.evidence_payload)).map(source => String(source.result_attempt_id)) : [];
    // Keep the spent-token joins even when the request marker is missing or
    // wrong. Such an attempt cannot earn ordinary credit or get another try.
    // Build only applicable proofs: SQL CASE alone still plans both subtrees.
    const solverId = sql`(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=attempt.sim_job_id)`;
    const cohortValid = job.rho_tail === 1 || compact || job.finite_d === 1
      ? sql`(cohort.attempt_token IS NULL OR ${rhoCohortBindingSql(sql`attempt.token`, sql`unit`, sql`work`,
          sql`generation`, sql`attempt.execution_recipe_id`, solverId, finite ? "finite_d" : compact ? "rho_tail_v2" : "rho_tail")})`
      : sql`false`;
    const rolloutValid = compact
      ? sql`cohort.attempt_token IS NULL AND
          ${rhoRolloutBindingSql(sql`attempt.token`, sql`unit`, sql`work`, sql`generation`, sql`attempt.execution_recipe_id`, solverId)}
          AND EXISTS (SELECT FROM progressive_cfd_evidence re JOIN result_attempts rr_raw ON rr_raw.id=re.result_attempt_id
            WHERE re.attempt_token=attempt.token AND ${rhoRolloutRuntimeSql(sql`attempt.token`, sql`rr_raw`)})`
      : sql`false`;
    const wakeValid = wake
      ? fastWakeBindingSql(sql`attempt.token`, sql`unit`, sql`work`, sql`generation`, sql`attempt.execution_recipe_id`, solverId)
      : sql`false`;
    // This one-job read cannot amortize compiling all recovery and proof
    // predicates. Restore the caller on success (including nested calls).
    // On error the enclosing transaction/savepoint rolls back SET LOCAL.
    const suspendJit = job.settlement_jit === "on";
    if (suspendJit) await connection.execute(sql`SET LOCAL jit = off`);
    const units = await connection.execute(sql`
      SELECT attempt.token, attempt.outcome, attempt.active_seconds AS attempt_active_seconds,
        (SELECT policy.review->>'recipe'
          FROM progressive_fast_gas_selector_claims spent
          JOIN progressive_fast_gas_selector_grants permit USING(unit_id)
          JOIN progressive_fast_gas_selector_policies policy USING(review_sha256)
          WHERE spent.unit_id=unit.id AND spent.attempt_token=attempt.token AND permit.recipe_id=attempt.execution_recipe_id
        ) AS gas_recipe,
        EXISTS (SELECT FROM progressive_fast_gas_selector_claims permit WHERE permit.unit_id=unit.id
          AND permit.attempt_token=attempt.token) AS gas_claim,
        (rollout.attempt_token IS NOT NULL OR cohort.attempt_token IS NOT NULL OR EXISTS (SELECT FROM progressive_fast_rho_tail_claims permit
          WHERE permit.unit_id=unit.id AND permit.attempt_token=attempt.token)) AS rho_claim,
        cohort.receipt ? 'fastFiniteDVersion' AS finite_claim,
        (rollout.attempt_token IS NOT NULL OR cohort.receipt->'fastRhoTailVersion'='2'::jsonb) AS compact_claim,
        CASE WHEN rollout.attempt_token IS NOT NULL THEN ${rolloutValid} ELSE ${cohortValid} END AS cohort_valid,
        ${paidWakeSpentSql(sql`unit.id`, sql`attempt.token`)} AS paid_wake,
        ${wakeValid} AS bound_wake,
        (EXISTS (SELECT FROM progressive_fast_wake_claims permit WHERE permit.unit_id=unit.id
          AND permit.attempt_token=attempt.token) OR EXISTS (SELECT FROM progressive_first_wake_claims permit
          WHERE permit.unit_id=unit.id AND permit.attempt_token=attempt.token)) AS wake_claim,
        unit.id, unit.state, unit.error, unit.lease_token, unit.lease_owner, unit.lease_until, unit.attempts, unit.active_seconds, unit.active_budget_seconds,
        ${progressiveCfdEffectiveBudgetSql(sql`unit`)} AS effective_budget_seconds, work.id AS work_id,
        (SELECT extension.state FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id LIMIT 1) AS budget_extension_state,
        (SELECT extension.claim_attempt_token FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id LIMIT 1) AS budget_extension_claim_attempt_token,
        ${effectiveProgressiveStageSql()} = work.stage AND work.state IN ('pending', 'gap') AS recoverable_stage,
        NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts newer WHERE newer.unit_id = unit.id
          AND (newer.started_at, newer.token) > (attempt.started_at, attempt.token)) AS latest_attempt,
        ${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary_attempts,
        ${progressiveCfdNeverStartedAttemptCountSql()} AS never_started_attempts,
        ${progressiveCfdOrdinaryRetryHistoryAvailableSql()} AS ordinary_retry_history_available,
        (SELECT count(*)::int FROM progressive_cfd_attempts history WHERE history.unit_id = unit.id) AS recorded_attempts,
        work.stage, epoch.current AND generation.status = 'active' AND generation.plan_revision_id = campaign.current_plan_revision_id
          AND campaign.status IN ('active', 'attention', 'paused') AS current_scope,
        (work.stage = 2 AND ${progressiveFastPassPolicySql()}) AS steady_fast,
        evidence.count, evidence.accepted, evidence.ambiguous, evidence.infrastructure_only,
        evidence.rans_diagnosis, fitted.state AS fit_state,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans recovery
          WHERE recovery.unit_id = unit.id AND recovery.parent_attempt_token = attempt.token) AS numerical_recovery,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans recovery
          WHERE recovery.unit_id = unit.id AND recovery.parent_attempt_token = attempt.token
            AND recovery.parent_job_id = attempt.sim_job_id AND recovery.ordinal = 1
            AND recovery.scope = 'original_sweep' AND recovery.reason = 'hard_solver'
            AND recovery.diagnostic_attempt_id IS NULL
            AND recovery.diagnostic_point_content_signature IS NOT NULL) AS diagnostic_recovery,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans recovery
          WHERE recovery.unit_id = unit.id AND recovery.parent_attempt_token = attempt.token AND recovery.ordinal = 2) AS precise_verification,
        (unit.policy_version = ${PROGRESSIVE_COMPUTE_POLICY.version}
          AND ${progressiveCfdPreciseVerificationAvailableSql("unit", "attempt")}) AS unused_precise_verification,
        ${progressiveCfdMaterialDomainRecoveryAvailableSql("unit", "attempt")} AS unused_material_recovery,
        ${progressiveCfdMaterialPlanConsumptionAllowsAttemptSql("unit", "attempt")} AS material_plan_consumption_allows_attempt,
        ${progressiveCfdRepeatedMaterialFailureSql("unit", "attempt")} AS repeated_material_failure,
        ${historicalEvidence} AS historical_recovery,
        EXISTS (SELECT 1 FROM progressive_cfd_evidence receipt,
          jsonb_array_elements(coalesce(fitted.response->'estimate'->'contributors', '[]'::jsonb)) contributor
          WHERE receipt.attempt_token = attempt.token AND receipt.result_attempt_id::text = contributor->>'attempt_id' AND ${requestedOrderEligibleSql(sql`receipt.result_attempt_id`)}
            AND NOT (receipt.result_attempt_id = ANY(${sql.param(ambiguousAttempts)}::uuid[]))
            ${selectedReceiptScope}) AS informative
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      LEFT JOIN progressive_fast_rho_cohort_members cohort ON cohort.attempt_token=attempt.token
      LEFT JOIN progressive_fast_rho_rollout_members rollout ON rollout.attempt_token=attempt.token
      LEFT JOIN LATERAL (
        SELECT count(*)::int AS count,
          coalesce(bool_or(raw.status = 'done' AND raw.valid_for_polar AND classification.state = 'accepted' AND ${requestedOrderEligibleSql(sql`raw.id`)}
            ${pilot ? sql`AND raw.id=ANY(${sql.param(proved)}::uuid[])` : sql``}
            AND NOT (raw.id = ANY(${sql.param(ambiguousAttempts)}::uuid[]))
            AND (work.stage = 2 OR raw.regime = 'rans' OR raw.evidence_payload->>'fidelity' = 'urans_full')
            AND coalesce((SELECT review.verdict FROM result_review_verdicts review WHERE review.result_id = raw.result_id
              AND review."revokedAt" IS NULL ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '') NOT IN ('exclude', 'defer')), false) AS accepted,
          coalesce(bool_or(raw.id = ANY(${sql.param(ambiguousAttempts)}::uuid[])), false) AS ambiguous,
          coalesce(bool_or(raw.regime = 'rans' AND (classification.state = 'needs_urans'
            OR raw.evidence_payload->>'failure_disposition' IN ('hard_solver','material_domain'))), false) AS rans_diagnosis,
          coalesce(bool_and(coalesce(raw.evidence_payload->>'failure_disposition', '') = 'infrastructure'), false) AS infrastructure_only
        FROM progressive_cfd_evidence receipt JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
        LEFT JOIN result_classifications classification ON classification.result_attempt_id = raw.id
        WHERE receipt.attempt_token = attempt.token ${selectedReceiptScope}
      ) evidence ON true
      LEFT JOIN LATERAL (
        SELECT fit.state, model.response FROM neuralfoil_predictions prediction
        JOIN progressive_polar_fit_work fit ON fit.prediction_id = prediction.id
        LEFT JOIN progressive_polar_geometry_verifications verification ON verification.model_id = fit.model_id
          AND verification.policy_version = ${SOURCE_GEOMETRY_POLICY_VERSION} AND verification.source_geometry_compatible
        LEFT JOIN progressive_polar_models model ON model.id = verification.model_id AND fit.state = 'ready' AND ${requestedOrderModelSql()}
        WHERE prediction.target_id = work.target_id AND prediction.epoch_id = generation.epoch_id
        ORDER BY prediction.created_at DESC, prediction.id DESC LIMIT 1
      ) fitted ON true
      WHERE attempt.sim_job_id = ${simJobId} ORDER BY unit.ordinal, unit.id
    `);
    if (suspendJit) await connection.execute(sql`SET LOCAL jit = on`);
    for (const unit of units) {
      if (options.recoverStoredEvidence && unit.historical_recovery !== true)
        continue;
      // An execution marker and the spent cohort token must agree. Neither a
      // missing marker nor a failed proof can give this unit another try.
      const paidWake = unit.paid_wake===true;
      const finiteUse = finite || unit.finite_claim === true;
      const singleUse = finiteUse || compact || unit.compact_claim === true || paidWake;
      if (paidWake && (units.length!==1 || !unit.bound_wake || unit.attempts!==3 || unit.recorded_attempts!==3 ||
          !unit.latest_attempt || unit.numerical_recovery || unit.rho_claim || unit.gas_claim))
        throw Error("Paid-history wake has inconsistent attempt or recovery ownership");
      const exactCompact = (finiteUse ? job.finite_d===1 && job.rho_tail == null &&
        unit.finite_claim===true && unit.compact_claim!==true : compact && unit.compact_claim===true) &&
        unit.cohort_valid === true &&
        units.length === 1 && unit.attempts === 1 && unit.recorded_attempts === 1 && unit.count === 1;
      const neverStarted =
        (stop.proof as EngineExecutionStopProof).ownership_basis ===
          "never_started_cancellation_fence" &&
        Number(unit.count) === 0 &&
        Number(unit.attempt_active_seconds) === 0;
      const recovering =
        options.recoverNeverStarted === true &&
        job.status === "cancelled" &&
        unit.outcome === "failed" &&
        unit.state === "gap" &&
        unit.current_scope === true &&
        unit.recoverable_stage === true &&
        unit.latest_attempt === true &&
        neverStarted;
      const recoveringStoredEvidence =
        options.recoverStoredEvidence != null &&
        unit.historical_recovery === true &&
        job.ingestedAt != null &&
        unit.current_scope === true &&
        unit.recoverable_stage === true &&
        unit.latest_attempt === true &&
        ["gap", "leased", "blocked"].includes(String(unit.state)) &&
        (unit.state !== "leased"
          ? unit.lease_token == null && unit.lease_until == null
          : unit.lease_token === unit.token &&
            unit.lease_until != null &&
            new Date(String(unit.lease_until)).getTime() <= Date.now()) &&
        ["complete", "failed", "cancelled"].includes(String(unit.outcome));
      const recoverableStoredEvidence = recoveringStoredEvidence;
      const steadyFastDiagnosis = unit.steady_fast === true &&
        (unit.numerical_recovery === true || unit.rans_diagnosis === true);
      // Replaying an old false admission closes scheduling metadata only. The
      // immutable plan and its diagnostic evidence remain intact. Never steal
      // a newer attempt or an issued execution, or repeatedly restamp a hold.
      const recoveringSteadyFastDiagnosis = steadyFastDiagnosis && unit.latest_attempt === true &&
        unit.current_scope === true && unit.recoverable_stage === true && unit.outcome === "failed" &&
        ["pending", "gap"].includes(String(unit.state)) &&
        unit.lease_token == null && unit.lease_owner == null && unit.lease_until == null &&
        (unit.state !== "gap" || unit.error !== STEADY_FAST_DIAGNOSIS);
      // A stopped original sweep may have been settled before its authenticated
      // diagnostic plan was admitted. Reuse the ordinary retry/budget gates;
      // neither terminal ownership nor a pending state alone grants a retry.
      const recoveringDiagnosticPromotion =
        !steadyFastDiagnosis && unit.diagnostic_recovery === true && unit.latest_attempt === true &&
        unit.current_scope === true && unit.recoverable_stage === true &&
        unit.outcome === "failed" && ["gap", "pending"].includes(String(unit.state)) &&
        unit.lease_token == null && unit.lease_owner == null && unit.lease_until == null;
      const staleTerminalUnit =
        unit.latest_attempt === true &&
        unit.outcome !== "running" &&
        ((unit.state === "leased" &&
          unit.lease_token === unit.token &&
          unit.lease_until != null &&
          new Date(String(unit.lease_until)).getTime() <= Date.now()) ||
          (unit.state === "blocked" &&
            unit.lease_token == null &&
            unit.lease_until == null));
      if (staleTerminalUnit) {
        await connection.execute(sql`UPDATE progressive_cfd_units SET state = 'gap',
          lease_token = NULL, lease_owner = NULL, lease_until = NULL,
          error = 'Terminal progressive execution released a stale unit lease'
          WHERE id = ${unit.id}`);
        counts.gaps += 1;
        continue;
      }
      if (
        unit.outcome !== "running" &&
        !recovering &&
        !recoveringDiagnosticPromotion &&
        !recoveringSteadyFastDiagnosis &&
        !recoverableStoredEvidence
      )
        continue;
      if (!unit.current_scope || unit.state === "cancelled") {
        await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome = 'cancelled', finished_at = clock_timestamp(),
          error = 'obsolete execution physically stopped' WHERE token = ${unit.token}`);
        await connection.execute(sql`UPDATE progressive_cfd_units SET state = 'cancelled', lease_token = NULL, lease_owner = NULL,
          lease_until = NULL, error = 'obsolete execution physically stopped' WHERE id = ${unit.id}`);
        counts.cancelled += 1;
        continue;
      }
      if (
        !recovering &&
        !recoveringDiagnosticPromotion &&
        !recoveringSteadyFastDiagnosis &&
        !recoverableStoredEvidence &&
        !["leased", "blocked"].includes(String(unit.state))
      )
        throw new Error(
          "Progressive CFD settlement has no exclusive current unit ownership",
        );
      // A fitted contributor or a stale classification alone cannot complete
      // this registered-only experiment. Keep rejected attempts and receipts.
      const complete = !steadyFastDiagnosis && unit.numerical_recovery !== true &&
        (gas || unit.gas_claim
          ? ((job.gas_selector === 1 && unit.gas_recipe === FAST_GAS_SELECTOR_RECIPE) ||
             (job.gas_selector === 2 && unit.gas_recipe === FAST_GAS_SELECTOR_RECIPE_V2)) &&
            job.mesher === "blockmesh-cgrid" && !rho && !unit.rho_claim && !unit.wake_claim &&
            unit.gas_claim === true && unit.stage === 2 && unit.accepted === true
          : rho || unit.rho_claim
          ? (singleUse ? exactCompact : job.rho_tail === 1) && job.mesher === "blockmesh-cgrid" && !unit.wake_claim &&
            (!finiteUse || (job.status==="done" && job.engine_state==="completed" && job.ingestedAt != null &&
              (stop.proof as EngineExecutionStopProof).fence==="terminal_result" &&
              !neverStarted && Number(unit.attempt_active_seconds)>0)) &&
            unit.rho_claim === true && unit.cohort_valid === true && unit.stage === 2 && unit.accepted === true
          : wake || unit.wake_claim
          ? job.mesher === FAST_WAKE_MESHER_V1 && unit.wake_claim === true && unit.stage === 2 && unit.accepted === true &&
            (!paidWake || (unit.count===1 && unit.outcome==="running" && !neverStarted && Number(unit.attempt_active_seconds)>0))
          : unit.accepted === true || (unit.stage === 2 && unit.informative === true));
      // A fit cannot credit a failed single-use cohort result. Leave the fit
      // queued independently when closing this exact stopped attempt.
      const failedCompact = exactCompact && job.mesher === "blockmesh-cgrid" && !gas &&
        !unit.gas_claim && !unit.wake_claim && unit.outcome === "running" && job.ingestedAt != null &&
        sources.length === 1 && sources[0].failed_compact === true;
      if (
        (!complete || recoverableStoredEvidence) && !failedCompact && !paidWake && !steadyFastDiagnosis &&
        unit.numerical_recovery !== true &&
        unit.stage === 2 &&
        Number(unit.count) > 0 &&
        ["pending", "leased"].includes(String(unit.fit_state))
      ) {
        counts.waiting += 1;
        continue;
      }
      const budgetExtensionAdmitted =
        !singleUse && !complete && !steadyFastDiagnosis &&
        unit.repeated_material_failure !== true &&
        (unit.stage === 2 || unit.stage === 3) &&
        unit.latest_attempt === true &&
        Number(unit.attempts) === 2 &&
        (await admitProgressiveCfdBudgetExtension(connection, {
          unitId: String(unit.id),
          attemptToken: String(unit.token),
        }));
      const effectiveBudget =
        Number(unit.effective_budget_seconds) +
        (budgetExtensionAdmitted
          ? unit.stage === 3
            ? PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS
            : PROGRESSIVE_FAST_BUDGET_EXTENSION_SECONDS
          : 0);
      const budgetExtensionPending =
        budgetExtensionAdmitted || unit.budget_extension_state === "pending";
      const exhausted =
        Number(unit.active_seconds) >= effectiveBudget;
      const ordinaryAttempts =
        Number(unit.ordinary_attempts) - (neverStarted ? 1 : 0);
      // Match the ordinary admission guard. Independently authenticated
      // material, budget-extension and precise-verification branches below
      // remain separate grants and are not narrowed by this check.
      const ordinaryRetryHistoryAvailable =
        unit.ordinary_retry_history_available === true;
      const budgetExtensionRetry =
        !singleUse && !complete &&
        budgetExtensionPending &&
        (budgetExtensionAdmitted || unit.material_plan_consumption_allows_attempt === true) &&
        (unit.stage === 2 || unit.stage === 3) &&
        ordinaryAttempts === 2 &&
        Number(unit.active_seconds) < effectiveBudget;
      const retry =
        !singleUse && !steadyFastDiagnosis && unit.repeated_material_failure !== true && (budgetExtensionRetry ||
        (!complete &&
        unit.material_plan_consumption_allows_attempt === true &&
        !exhausted &&
        (!neverStarted ||
          (Number(unit.never_started_attempts) < 1 &&
            Number(unit.recorded_attempts) === Number(unit.attempts))) &&
        ((ordinaryRetryHistoryAvailable && ordinaryAttempts < 2) ||
          (ordinaryAttempts === 2 &&
            Number(unit.attempts) < 4 &&
            unit.numerical_recovery === true &&
            unit.unused_material_recovery === true) ||
          (ordinaryAttempts === 2 &&
            unit.stage === 3 &&
            (unit.precise_verification === true ||
              (neverStarted && unit.unused_precise_verification === true)))) &&
        (unit.numerical_recovery === true ||
          neverStarted ||
          (Number(unit.count) > 0 && unit.infrastructure_only === true))));
      const reason = complete
        ? null
        : unit.ambiguous === true && !retry
          ? "ambiguous-rans-force-generation"
        : paidWake
          ? "single-use paid-history FAST wake closed without an accepted hold"
        : finiteUse
          ? "single-use finite D FAST attempt closed without an accepted hold"
        : singleUse
          ? "single-use compact FAST attempt closed without an accepted hold"
        : steadyFastDiagnosis
          ? STEADY_FAST_DIAGNOSIS
        : budgetExtensionRetry
          ? "bounded URANS budget continuation admitted"
        : retry
          ? unit.numerical_recovery === true
            ? unit.precise_verification === true
              ? "accepted preliminary URANS; bounded precise verification admitted"
              : "stored RANS diagnosis; bounded immutable URANS recovery admitted"
            : neverStarted
              ? "engine proved submission never started; bounded retry admitted"
              : "diagnosed infrastructure failure; bounded retry admitted"
          : exhausted
            ? "active compute budget exhausted"
            : neverStarted
              ? "unstarted submission retry budget exhausted or history incomplete"
              : Number(unit.count) === 0
                ? "terminal execution has no measured case evidence"
                : unit.stage === 3
                  ? "precise evidence remains unresolved"
                  : "fast pass has no informative accepted evidence";
      await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome = ${complete ? "complete" : neverStarted ? "cancelled" : "failed"},
        finished_at = ${recoveringSteadyFastDiagnosis ? sql`coalesce(finished_at, clock_timestamp())` : sql`clock_timestamp()`},
        error = ${reason} WHERE token = ${unit.token}`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET state = ${complete ? "complete" : retry ? "pending" : "gap"},
        lease_token = NULL, lease_owner = NULL, lease_until = NULL, error = ${reason} WHERE id = ${unit.id}`);
      if (unit.budget_extension_state === "claimed" &&
          unit.budget_extension_claim_attempt_token === unit.token) {
        await connection.execute(sql`UPDATE progressive_cfd_budget_extensions
          SET state = ${complete ? "consumed" : "exhausted"}, consumed_at = clock_timestamp()
          WHERE unit_id = ${unit.id} AND state = 'claimed'
            AND claim_attempt_token = ${unit.token}::uuid`);
      }
      if ((recovering || recoveringDiagnosticPromotion || budgetExtensionRetry) && retry)
        await connection.execute(sql`UPDATE progressive_work SET state = 'pending', error = NULL, completed_at = NULL
          WHERE id = ${unit.work_id} AND state = 'gap'`);
      if (complete) counts.complete += 1;
      else if (retry) counts.retry += 1;
      else counts.gaps += 1;
    }
    return counts;
  });
}

export type OperatorStaleRemoteDispatch = {
  jobId: string;
  promiseId: string;
};

export async function recoverOperatorVerifiedStaleRemoteDispatches(
  db: DB,
  input: {
    solverId: string;
    dispatches: readonly OperatorStaleRemoteDispatch[];
    expectedCount: number;
    operator: string;
    crossHostAbsenceConfirmed: true;
  },
): Promise<{ recoveredJobs: number; settledUnits: number }> {
  const uuid =
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  if (
    !uuid.test(input.solverId) ||
    !input.operator.trim() ||
    input.crossHostAbsenceConfirmed !== true ||
    !Number.isSafeInteger(input.expectedCount) ||
    input.expectedCount < 1 ||
    input.expectedCount > 256 ||
    input.dispatches.length !== input.expectedCount ||
    new Set(input.dispatches.map((item) => item.jobId)).size !== input.expectedCount ||
    new Set(input.dispatches.map((item) => item.promiseId)).size !== input.expectedCount ||
    input.dispatches.some((item) => !uuid.test(item.jobId) || !uuid.test(item.promiseId))
  )
    throw new Error("Invalid bounded stale remote dispatch recovery scope");
  const batchId = randomUUID();
  let recoveredJobs = 0;
  let settledUnits = 0;
  for (const dispatch of input.dispatches) {
    const counts = await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [owned] = await connection.execute(sql`
        SELECT job.id, job.campaign_id, job.engine_job_id, job.status,
          job.request_payload, promise.status AS promise_status,
          campaign.status AS campaign_status
        FROM progressive_remote_dispatches remote_dispatch
        JOIN sync_sweep_promises promise ON promise.id = remote_dispatch.promise_id
        JOIN sim_jobs job ON job.id = remote_dispatch.sim_job_id
        JOIN sim_campaigns campaign ON campaign.id = job.campaign_id
        WHERE remote_dispatch.sim_job_id = ${dispatch.jobId}::uuid
          AND remote_dispatch.promise_id = ${dispatch.promiseId}::uuid
          AND remote_dispatch.solver_id = ${input.solverId}::uuid
          AND promise.registered_solver_id = remote_dispatch.solver_id
          AND promise.status IN ('expired', 'cancelled')
          AND job.status = 'pending' AND job.engine_job_id IS NULL
          AND job.engine_state IS NULL
          AND campaign.status IN ('active', 'attention', 'paused')
        FOR UPDATE OF promise, job, campaign
      `);
      if (
        !owned ||
        !["expired", "cancelled"].includes(String(owned.promise_status)) ||
        owned.status !== "pending" ||
        owned.engine_job_id !== null
      )
        throw new Error(`Stale remote recovery ownership changed for ${dispatch.jobId}`);
      const attempts = await connection.execute(sql`
        SELECT token, outcome, active_seconds FROM progressive_cfd_attempts
        WHERE sim_job_id = ${dispatch.jobId}::uuid FOR UPDATE
      `);
      const [evidence] = await connection.execute(sql`
        SELECT
          EXISTS (SELECT 1 FROM progressive_remote_reports WHERE sim_job_id = ${dispatch.jobId}::uuid) AS reports,
          EXISTS (SELECT 1 FROM result_attempts WHERE sim_job_id = ${dispatch.jobId}::uuid) AS results,
          EXISTS (SELECT 1 FROM progressive_cfd_runtime_progress runtime
            JOIN progressive_cfd_attempts attempt ON attempt.token = runtime.attempt_token
            WHERE attempt.sim_job_id = ${dispatch.jobId}::uuid) AS runtime,
          EXISTS (SELECT 1 FROM progressive_cfd_execution_stops WHERE sim_job_id = ${dispatch.jobId}::uuid) AS stops
      `);
      if (
        !attempts.length ||
        attempts.some((attempt) => attempt.outcome !== "running" || Number(attempt.active_seconds) !== 0) ||
        evidence?.reports || evidence?.results || evidence?.runtime || evidence?.stops
      )
        throw new Error(`Stale remote recovery evidence guard failed for ${dispatch.jobId}`);
      const marker = {
        kind: "expired-remote-never-started",
        operator: input.operator,
        batchId,
        expectedCount: input.expectedCount,
        crossHostAbsenceConfirmed: true,
        dispatches: input.dispatches,
        markedAt: new Date().toISOString(),
      };
      await connection.execute(sql`
        UPDATE sync_sweep_promises SET status = 'cancelled',
          "cancelledAt" = coalesce("cancelledAt", clock_timestamp()),
          response_payload = coalesce(response_payload, '{}'::jsonb) ||
            jsonb_build_object('operatorRecovery', ${JSON.stringify(marker)}::jsonb),
          "updatedAt" = clock_timestamp()
        WHERE id = ${dispatch.promiseId}::uuid AND status IN ('expired', 'cancelled')
      `);
      await connection.execute(sql`
        UPDATE sync_sweep_promise_points SET status = 'cancelled', "updatedAt" = clock_timestamp()
        WHERE promise_id = ${dispatch.promiseId}::uuid AND status IN ('active', 'expired')
      `);
      await connection.execute(sql`
        UPDATE sim_jobs SET engine_job_id = ${dispatch.jobId}::uuid, status = 'cancelled',
          engine_state = 'cancelled', "ingestedAt" = clock_timestamp(), "finishedAt" = clock_timestamp(),
          "updatedAt" = clock_timestamp(),
          error = 'Operator-verified expired remote execution never started; no remote mirror or evidence'
        WHERE id = ${dispatch.jobId}::uuid AND status = 'pending' AND engine_job_id IS NULL
      `);
      await acknowledgeProgressiveCfdExecutionStop(connection, {
        simJobId: dispatch.jobId,
        proof: {
          version: 1,
          job_id: dispatch.jobId,
          execution_stopped: true,
          producer_stopped: true,
          namespace_verified: true,
          remaining: [],
          observed_at: new Date().toISOString(),
          error: null,
          fence: "cancel_marker",
          ownership_basis: "never_started_cancellation_fence",
        },
      });
      return settleProgressiveCfdExecution(connection, dispatch.jobId);
    });
    recoveredJobs += 1;
    settledUnits += Number(counts.complete ?? 0) + Number(counts.retry ?? 0) + Number(counts.gaps ?? 0) + Number(counts.cancelled ?? 0);
  }
  return { recoveredJobs, settledUnits };
}

const STALE_REMOTE_DISPATCH_RECOVERY_KEY =
  "progressiveStaleRemoteDispatchRecovery";
const STALE_REMOTE_DISPATCH_RECOVERY_KIND =
  "stale_remote_dispatch_recovery_v1";
const MAX_STALE_REMOTE_DISPATCH_RECOVERY_COUNT = 256;
const UUID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export type StaleRemoteDispatchRecoveryPair = {
  jobId: string;
  promiseId: string;
};

type StaleRemoteDispatchRecoveryMarker = {
  version: 1;
  kind: typeof STALE_REMOTE_DISPATCH_RECOVERY_KIND;
  batchId: string;
  expectedCount: number;
  operator: string;
  crossHostAbsenceConfirmed: true;
  dispatches: StaleRemoteDispatchRecoveryPair[];
  markedAt: string;
  recoveredAt?: string;
  disposition?: string;
};

function validateStaleRemoteDispatchRecoveryInput(input: {
  dispatches: readonly StaleRemoteDispatchRecoveryPair[];
  expectedCount: number;
  operator: string;
  crossHostAbsenceConfirmed: boolean;
}) {
  if (
    !Number.isSafeInteger(input.expectedCount) ||
    input.expectedCount < 1 ||
    input.expectedCount > MAX_STALE_REMOTE_DISPATCH_RECOVERY_COUNT ||
    input.dispatches.length !== input.expectedCount ||
    new Set(input.dispatches.map((dispatch) => dispatch.jobId)).size !==
      input.expectedCount ||
    new Set(input.dispatches.map((dispatch) => dispatch.promiseId)).size !==
      input.expectedCount ||
    input.dispatches.some(
      (dispatch) =>
        !UUID_RE.test(dispatch.jobId) || !UUID_RE.test(dispatch.promiseId),
    )
  )
    throw new Error(
      "Stale remote recovery requires an exact bounded job/promise list and expected count",
    );
  if (!input.operator.trim())
    throw new Error("Stale remote recovery requires an operator identity");
  if (input.crossHostAbsenceConfirmed !== true)
    throw new Error(
      "Stale remote recovery requires an explicit cross-host absence confirmation",
    );
}

function parseStaleRemoteDispatchRecoveryMarker(
  value: unknown,
): StaleRemoteDispatchRecoveryMarker | null {
  if (!value || typeof value !== "object") return null;
  const candidate = value as Partial<StaleRemoteDispatchRecoveryMarker>;
  const expectedCount = candidate.expectedCount;
  if (
    candidate.version !== 1 ||
    candidate.kind !== STALE_REMOTE_DISPATCH_RECOVERY_KIND ||
    typeof candidate.batchId !== "string" ||
    !UUID_RE.test(candidate.batchId) ||
    typeof expectedCount !== "number" ||
    !Number.isSafeInteger(expectedCount) ||
    expectedCount < 1 ||
    expectedCount > MAX_STALE_REMOTE_DISPATCH_RECOVERY_COUNT ||
    typeof candidate.operator !== "string" ||
    candidate.crossHostAbsenceConfirmed !== true ||
    !Array.isArray(candidate.dispatches) ||
    candidate.dispatches.length !== expectedCount ||
    candidate.dispatches.some(
      (dispatch) =>
        !dispatch ||
        typeof dispatch !== "object" ||
        typeof (dispatch as StaleRemoteDispatchRecoveryPair).jobId !== "string" ||
        typeof (dispatch as StaleRemoteDispatchRecoveryPair).promiseId !==
          "string" ||
        !UUID_RE.test((dispatch as StaleRemoteDispatchRecoveryPair).jobId) ||
        !UUID_RE.test((dispatch as StaleRemoteDispatchRecoveryPair).promiseId),
    )
  )
    return null;
  return candidate as StaleRemoteDispatchRecoveryMarker;
}

async function selectGuardedStaleRemoteDispatch(
  db: DB,
  dispatch: StaleRemoteDispatchRecoveryPair,
  batchId?: string,
) {
  const batchFilter =
    batchId == null
      ? sql``
      : sql`AND promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,batchId}' = ${batchId}`;
  return db.execute(sql`
    SELECT dispatch.sim_job_id, dispatch.promise_id, dispatch.solver_id,
      promise.status AS promise_status, promise.response_payload,
      job.campaign_id, job.status AS job_status, job.engine_job_id, job.engine_state,
      job.request_payload,
      attempt.token, attempt.outcome, attempt.active_seconds AS attempt_active_seconds,
      unit.id AS unit_id, unit.state AS unit_state, unit.lease_token,
      unit.active_seconds AS unit_active_seconds,
      generation.id AS generation_id, generation.epoch_id,
      generation.campaign_id AS generation_campaign_id,
      generation.plan_revision_id AS generation_plan_revision_id,
      generation.status AS generation_status, generation.stage,
      epoch.current AS epoch_current, campaign.status AS campaign_status,
      campaign.current_plan_revision_id,
      work.id AS work_id, work.target_id, work.stage AS work_stage,
      attempt_counts.total_attempts, attempt_counts.running_attempts
    FROM progressive_remote_dispatches dispatch
    JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
    JOIN sim_jobs job ON job.id = dispatch.sim_job_id
    CROSS JOIN LATERAL (
      SELECT count(*)::integer AS total_attempts,
        count(*) FILTER (WHERE candidate.outcome = 'running')::integer AS running_attempts
      FROM progressive_cfd_attempts candidate
      WHERE candidate.sim_job_id = job.id
    ) attempt_counts
    JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id = job.id
    JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
    JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_generations generation ON generation.id = work.generation_id
    JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id
    JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
    WHERE dispatch.sim_job_id = ${dispatch.jobId}::uuid
      AND dispatch.promise_id = ${dispatch.promiseId}::uuid
      AND promise.registered_solver_id = dispatch.solver_id
      AND promise.status IN ('expired', 'cancelled')
      AND job.status = 'pending'
      AND job.engine_job_id IS NULL
      AND job.engine_state IS NULL
      AND job.request_payload->'progressive'->>'generationId' = generation.id::text
      AND job.request_payload->'progressive'->>'epochId' = generation.epoch_id::text
      AND job.request_payload->'progressive'->>'targetId' = work.target_id
      AND job.request_payload->'progressive'->>'stage' = work.stage::text
      AND job.request_payload->'progressive'->>'recipeId' = attempt.execution_recipe_id
      AND jsonb_typeof(job.request_payload->'progressive'->'tokens') = 'array'
      AND EXISTS (
        SELECT 1
        FROM jsonb_array_elements_text(job.request_payload->'progressive'->'tokens') token_value
        WHERE token_value = attempt.token::text
      )
      AND generation.status = 'active'
      AND epoch.current
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND campaign.status IN ('active', 'attention', 'paused')
      AND work.state = 'pending'
      AND unit.state = 'leased'
      AND unit.lease_token = attempt.token
      AND attempt.active_seconds = 0
      AND unit.active_seconds = 0
      AND attempt_counts.total_attempts > 0
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_reports report
        WHERE report.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
        WHERE receipt.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
        WHERE inventory.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_sources source
        WHERE source.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
        WHERE evidence.sim_job_id = job.id)
      AND NOT EXISTS (
        SELECT 1 FROM progressive_cfd_evidence evidence
        JOIN progressive_cfd_attempts evidence_attempt
          ON evidence_attempt.token = evidence.attempt_token
        WHERE evidence_attempt.sim_job_id = job.id)
      AND NOT EXISTS (
        SELECT 1 FROM progressive_cfd_runtime_progress runtime
        JOIN progressive_cfd_attempts runtime_attempt
          ON runtime_attempt.token = runtime.attempt_token
        WHERE runtime_attempt.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM result_attempts raw
        WHERE raw.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM results result
        WHERE result.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_worker_reports worker_report
        WHERE worker_report.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
        WHERE stopped.sim_job_id = job.id)
      ${batchFilter}
    FOR UPDATE OF promise, job, campaign, generation, work, unit, attempt
  `);
}

function dispatchPairKey(dispatch: StaleRemoteDispatchRecoveryPair) {
  return dispatch.jobId + ":" + dispatch.promiseId;
}

export async function markProgressiveStaleRemoteDispatchRecovery(
  db: DB,
  input: {
    dispatches: readonly StaleRemoteDispatchRecoveryPair[];
    expectedCount: number;
    operator: string;
    crossHostAbsenceConfirmed: boolean;
  },
): Promise<{ batchId: string; marked: number }> {
  validateStaleRemoteDispatchRecoveryInput(input);
  const dispatches = input.dispatches.map((dispatch) => ({ ...dispatch }));
  const marker: StaleRemoteDispatchRecoveryMarker = {
    version: 1,
    kind: STALE_REMOTE_DISPATCH_RECOVERY_KIND,
    batchId: randomUUID(),
    expectedCount: input.expectedCount,
    operator: input.operator.trim(),
    crossHostAbsenceConfirmed: true,
    dispatches,
    markedAt: new Date().toISOString(),
  };
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    for (const dispatch of dispatches) {
      const rows = await selectGuardedStaleRemoteDispatch(connection, dispatch);
      if (
        !rows.length ||
        Number(rows[0].total_attempts) !== rows.length ||
        Number(rows[0].running_attempts) !== rows.length ||
        rows.some((row) => row.outcome !== "running")
      )
        {
          const diagnostics = await connection.execute(sql`
            SELECT promise.status AS promise_status, job.status AS job_status,
              job.engine_state, job.request_payload->'progressive' AS progressive,
              attempt.outcome, attempt.active_seconds AS attempt_active_seconds,
              unit.state AS unit_state, unit.lease_token,
              unit.active_seconds AS unit_active_seconds,
              generation.id AS generation_id, generation.epoch_id,
              generation.status AS generation_status, epoch.current AS epoch_current,
              campaign.status AS campaign_status,
              campaign.current_plan_revision_id,
              generation.plan_revision_id AS generation_plan_revision_id,
              work.target_id, work.stage,
              attempt.execution_recipe_id
            FROM progressive_remote_dispatches dispatch
            JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
            JOIN sim_jobs job ON job.id = dispatch.sim_job_id
            JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id = job.id
            JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
            JOIN progressive_work work ON work.id = unit.work_id
            JOIN progressive_generations generation ON generation.id = work.generation_id
            JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id
            JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
            WHERE dispatch.sim_job_id = ${dispatch.jobId}::uuid
              AND dispatch.promise_id = ${dispatch.promiseId}::uuid
          `);
          throw new Error(
            "Stale remote recovery guard failed for " +
              dispatch.jobId +
              "/" +
              dispatch.promiseId +
              ": " +
              JSON.stringify(diagnostics).slice(0, 4000),
          );
        }
      const payload = rows[0].response_payload as
        | Record<string, unknown>
        | null
        | undefined;
      if (
        parseStaleRemoteDispatchRecoveryMarker(
          payload?.[STALE_REMOTE_DISPATCH_RECOVERY_KEY],
        )
      )
        throw new Error(
          "Stale remote recovery is already marked for " +
            dispatch.jobId +
            "/" +
            dispatch.promiseId,
        );
    }
    for (const dispatch of dispatches)
      await connection.execute(sql`
        UPDATE sync_sweep_promises
        SET response_payload = coalesce(response_payload, '{}'::jsonb)
          || jsonb_build_object(
            ${STALE_REMOTE_DISPATCH_RECOVERY_KEY},
            ${JSON.stringify(marker)}::jsonb
          ),
          "updatedAt" = clock_timestamp()
        WHERE id = ${dispatch.promiseId}::uuid
          AND status IN ('expired', 'cancelled')
      `);
    return { batchId: marker.batchId, marked: dispatches.length };
  });
}

export async function recoverMarkedProgressiveStaleRemoteDispatches(
  db: DB,
  options: { maxBatches?: number } = {},
): Promise<{
  batches: number;
  recovered: number;
  cpuSlotsReleased: number;
  skipped: Array<{ batchId: string; reason: string }>;
}> {
  const maxBatches = options.maxBatches ?? 1;
  if (!Number.isSafeInteger(maxBatches) || maxBatches < 1 || maxBatches > 8)
    throw new Error("Invalid stale remote recovery batch limit");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const batches = await connection.execute(sql`
      SELECT promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,batchId}' AS batch_id
      FROM sync_sweep_promises promise
      JOIN progressive_remote_dispatches dispatch ON dispatch.promise_id = promise.id
      WHERE promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,kind}' = ${STALE_REMOTE_DISPATCH_RECOVERY_KIND}
        AND promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,version}' = '1'
        AND promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,recoveredAt}' IS NULL
        AND promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,expectedCount}' ~ '^[1-9][0-9]{0,2}$'
      GROUP BY promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,batchId}'
      ORDER BY promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,batchId}'
      LIMIT ${maxBatches}
    `);
    const receipt = {
      batches: 0,
      recovered: 0,
      cpuSlotsReleased: 0,
      skipped: [] as Array<{ batchId: string; reason: string }>,
    };
    for (const batch of batches) {
      const batchId = String(batch.batch_id);
      const markedRows = await connection.execute(sql`
        SELECT dispatch.sim_job_id, dispatch.promise_id, dispatch.cpu_slots,
          promise.response_payload
        FROM progressive_remote_dispatches dispatch
        JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
        JOIN sim_jobs job ON job.id = dispatch.sim_job_id
        WHERE promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,batchId}' = ${batchId}
          AND promise.response_payload#>>'{progressiveStaleRemoteDispatchRecovery,recoveredAt}' IS NULL
        FOR UPDATE OF promise, job
      `);
      const firstPayload = markedRows[0]?.response_payload as
        | Record<string, unknown>
        | null
        | undefined;
      const marker = parseStaleRemoteDispatchRecoveryMarker(
        firstPayload?.[STALE_REMOTE_DISPATCH_RECOVERY_KEY],
      );
      const markedPairs = new Set(
        markedRows.map((row) =>
          dispatchPairKey({
            jobId: String(row.sim_job_id),
            promiseId: String(row.promise_id),
          }),
        ),
      );
      const markerPairs = marker
        ? new Set(marker.dispatches.map(dispatchPairKey))
        : new Set<string>();
      if (
        !marker ||
        marker.batchId !== batchId ||
        marker.dispatches.length !== marker.expectedCount ||
        markedRows.length !== marker.expectedCount ||
        markedPairs.size !== marker.expectedCount ||
        markerPairs.size !== marker.expectedCount ||
        [...markedPairs].some((pair) => !markerPairs.has(pair))
      ) {
        receipt.skipped.push({
          batchId,
          reason: "marker does not cover the exact current dispatch set",
        });
        continue;
      }
      const guarded = new Map<
        string,
        Awaited<ReturnType<typeof selectGuardedStaleRemoteDispatch>>
      >();
      let guardFailure: string | null = null;
      for (const dispatch of marker.dispatches) {
        const rows = await selectGuardedStaleRemoteDispatch(
          connection,
          dispatch,
          batchId,
        );
        if (
          !rows.length ||
          Number(rows[0].total_attempts) !== rows.length ||
          Number(rows[0].running_attempts) !== rows.length ||
          rows.some((row) => row.outcome !== "running")
        ) {
          guardFailure =
            "guard failed for " + dispatch.jobId + "/" + dispatch.promiseId;
          break;
        }
        guarded.set(dispatch.jobId, rows);
      }
      if (guardFailure || guarded.size !== marker.expectedCount) {
        receipt.skipped.push({
          batchId,
          reason: guardFailure ?? "guarded dispatch set is incomplete",
        });
        continue;
      }
      let batchSlots = 0;
      for (const dispatch of marker.dispatches) {
        const rows = guarded.get(dispatch.jobId)!;
        const proof: EngineExecutionStopProof = {
          version: 1,
          job_id: dispatch.jobId,
          execution_stopped: true,
          producer_stopped: true,
          namespace_verified: true,
          remaining: [],
          observed_at: new Date().toISOString(),
          error: null,
          fence: "cancel_marker",
          ownership_basis: "never_started_cancellation_fence",
        };
        await connection.execute(sql`
          UPDATE sim_jobs
          SET engine_job_id = ${dispatch.jobId},
            status = 'cancelled',
            engine_state = 'cancelled',
            "finishedAt" = coalesce("finishedAt", clock_timestamp()),
            "updatedAt" = clock_timestamp(),
            error = 'Operator-authorized recovery of a stale unstarted remote dispatch'
          WHERE id = ${dispatch.jobId}::uuid
            AND status = 'pending'
            AND engine_job_id IS NULL
            AND engine_state IS NULL
        `);
        await acknowledgeProgressiveCfdExecutionStop(connection, {
          simJobId: dispatch.jobId,
          proof,
        });
        await connection.execute(sql`
          UPDATE progressive_cfd_attempts
          SET outcome = 'failed',
            finished_at = clock_timestamp(),
            error = 'Stale remote dispatch was cancelled before engine submission'
          WHERE sim_job_id = ${dispatch.jobId}::uuid AND outcome = 'running'
        `);
        await connection.execute(sql`
          UPDATE progressive_cfd_units unit
          SET state = 'gap',
            lease_token = NULL,
            lease_owner = NULL,
            lease_until = NULL,
            error = 'Stale remote dispatch was cancelled before engine submission'
          FROM progressive_cfd_attempts attempt
          WHERE attempt.unit_id = unit.id
            AND attempt.sim_job_id = ${dispatch.jobId}::uuid
            AND attempt.outcome = 'failed'
        `);
        const settled = await settleProgressiveCfdExecution(
          connection,
          dispatch.jobId,
          { recoverNeverStarted: true },
        );
        if (
          settled.retry + settled.gaps !== rows.length ||
          settled.waiting !== 0
        )
          throw new Error(
            "Stale remote recovery did not settle every unit for " +
              dispatch.jobId,
          );
        batchSlots += Number(
          markedRows.find(
            (row) => String(row.sim_job_id) === dispatch.jobId,
          )?.cpu_slots ?? 0,
        );
      }
      for (const dispatch of marker.dispatches) {
        await connection.execute(sql`
          UPDATE sync_sweep_promises
          SET status = 'cancelled',
            "cancelledAt" = coalesce("cancelledAt", clock_timestamp()),
            "updatedAt" = clock_timestamp(),
            response_payload = jsonb_set(
              coalesce(response_payload, '{}'::jsonb),
              '{progressiveStaleRemoteDispatchRecovery}',
              coalesce(
                response_payload->'progressiveStaleRemoteDispatchRecovery',
                '{}'::jsonb
              ) || jsonb_build_object(
                'recoveredAt', clock_timestamp(),
                'disposition', 'never_started_cancelled'
              ),
              true
            )
          WHERE id = ${dispatch.promiseId}::uuid
        `);
        await connection.execute(sql`
          UPDATE sync_sweep_promise_points
          SET status = 'cancelled', "updatedAt" = clock_timestamp()
          WHERE promise_id = ${dispatch.promiseId}::uuid AND status = 'active'
        `);
      }
      receipt.batches += 1;
      receipt.recovered += marker.expectedCount;
      receipt.cpuSlotsReleased += batchSlots;
    }
    return receipt;
  });
}
