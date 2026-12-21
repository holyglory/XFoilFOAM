import { sql, type SQL } from "drizzle-orm";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import type { DB } from "./client";
import { usesFastWake } from "../../engine-client/src/fast-wake";
import { assertFastWakeExecutionOwner, FastWakeAuthorityError } from "./progressive-fast-wake";

export class ProgressiveCheckpointAuthorityError extends Error {}

export const CHECKPOINT_RETENTION_HEADER = "x-xfoilfoam-checkpoint-retention";
export const CHECKPOINT_RETENTION_CAPABILITY = "v1";

/** Preserve a potentially usable source until the bounded re-arm controller
 * can inspect it. This is only a retention hold, never permission to re-arm,
 * spend another allocation, or change the source's scientific classification. */
function unspentCheckpointHoldSql(): SQL {
  return sql`(checkpoint.state = 'exhausted'
    AND checkpoint.policy_version IN ('progressive-precise-budget-extension-v1', 'progressive-precise-budget-legacy-recovery-v1')
    AND source_receipt.result_attempt_id = checkpoint.source_result_attempt_id
    AND source_receipt.evidence_signature = checkpoint.source_evidence_signature
    AND source_result.regime = 'urans'
    AND EXISTS (
      SELECT 1 FROM progressive_cfd_attempts failed
      JOIN progressive_cfd_units retained_unit ON retained_unit.id = failed.unit_id
      JOIN progressive_work retained_work ON retained_work.id = retained_unit.work_id
      JOIN progressive_generations retained_generation ON retained_generation.id = retained_work.generation_id
      JOIN calculation_epochs retained_epoch ON retained_epoch.id = retained_generation.epoch_id AND retained_epoch.current
      JOIN sim_campaigns retained_campaign ON retained_campaign.id = retained_generation.campaign_id
      JOIN sim_jobs failed_job ON failed_job.id = failed.sim_job_id
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = failed_job.id
        AND stopped.engine_job_id = failed_job.engine_job_id
      LEFT JOIN progressive_remote_dispatches source_dispatch ON source_dispatch.sim_job_id = source_result.sim_job_id
      LEFT JOIN progressive_remote_dispatches failed_dispatch ON failed_dispatch.sim_job_id = failed_job.id
      WHERE failed.token = checkpoint.claim_attempt_token AND failed.unit_id = checkpoint.unit_id
        AND failed.outcome = 'failed' AND failed.active_seconds = 0 AND failed.finished_at IS NOT NULL
        AND failed_job.status IN ('failed', 'cancelled') AND failed_job."ingestedAt" IS NOT NULL
        AND source_dispatch.solver_id IS DISTINCT FROM failed_dispatch.solver_id
        AND failed_job.request_payload#>>'{engineRequest,continue_from,engine_job_id}' = checkpoint.source_engine_job_id
        AND failed_job.request_payload#>>'{engineRequest,continue_from,case_slug}' = checkpoint.source_engine_case_slug
        AND failed_job.request_payload#>>'{progressive,continuation,extensionId}' = checkpoint.unit_id::text
        AND failed_job.request_payload#>>'{progressive,continuation,sourceResultAttemptId}' = checkpoint.source_result_attempt_id::text
        AND retained_generation.status = 'active'
        AND retained_work.stage = 3 AND retained_unit.purpose = 'precise'
        AND retained_unit.attempts < 5
        AND retained_generation.plan_revision_id = retained_campaign.current_plan_revision_id
        AND retained_campaign.status IN ('active', 'attention', 'paused')
        AND retained_unit.state IN ('gap', 'pending', 'blocked')
        AND retained_unit.active_seconds < retained_unit.active_budget_seconds + checkpoint.extension_seconds
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts later WHERE later.unit_id = failed.unit_id
          AND (later.started_at, later.token) > (failed.started_at, failed.token))
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence measured WHERE measured.attempt_token = failed.token)
        AND NOT EXISTS (SELECT 1 FROM result_attempts measured WHERE measured.sim_job_id = failed_job.id)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_runtime_progress progress
          WHERE progress.attempt_token = failed.token AND progress.active_seconds > 0)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence accepted_receipt
          JOIN progressive_cfd_attempts accepted_attempt ON accepted_attempt.token = accepted_receipt.attempt_token
          JOIN result_classifications accepted ON accepted.result_attempt_id = accepted_receipt.result_attempt_id
          WHERE accepted_attempt.unit_id = failed.unit_id AND accepted.state = 'accepted')
    ))`;
}

/** A continuation belongs to the execution which produced its exact saved
 * attempt, even when an earlier numerical recovery had a different owner. */
export function progressiveCheckpointOwnerSql(
  remoteSolverId?: string,
  unitAlias = "unit",
): SQL {
  const unit = sql.identifier(unitAlias);
  return sql`EXISTS (
    SELECT 1 FROM progressive_cfd_budget_extensions checkpoint
    JOIN progressive_cfd_attempts source_attempt
      ON source_attempt.token = checkpoint.source_attempt_token
      AND source_attempt.unit_id = checkpoint.unit_id
    JOIN sim_jobs source_job ON source_job.id = source_attempt.sim_job_id
      AND source_job.engine_job_id = checkpoint.source_engine_job_id
    JOIN progressive_cfd_evidence source_receipt
      ON source_receipt.attempt_token = source_attempt.token
      AND source_receipt.result_attempt_id = checkpoint.source_result_attempt_id
      AND source_receipt.evidence_signature = checkpoint.source_evidence_signature
    JOIN result_attempts source_result ON source_result.id = source_receipt.result_attempt_id
      AND source_result.sim_job_id = source_job.id
      AND source_result.engine_job_id = source_job.engine_job_id
      AND source_result.engine_case_slug = checkpoint.source_engine_case_slug
      AND source_result.aoa_deg = ${unit}.aoa_deg
    LEFT JOIN progressive_remote_dispatches source_dispatch ON source_dispatch.sim_job_id = source_job.id
    WHERE checkpoint.unit_id = ${unit}.id
      AND checkpoint.state IN ('pending', 'claimed', 'consumed', 'exhausted')
      AND ${remoteSolverId
        ? sql`source_dispatch.solver_id = ${remoteSolverId}::uuid
          AND EXISTS (SELECT 1 FROM registered_remote_solvers source_solver
            WHERE source_solver.id = source_dispatch.solver_id AND source_solver.revoked_at IS NULL)`
        : sql`source_dispatch.sim_job_id IS NULL
          AND NOT coalesce(source_job.request_payload ? 'remoteProgressiveExecution', false)`}
  )`;
}

/** Checkpoint promises protect their producer before a child job is composed.
 * Match both recorded engine identity and the actual source attempt so damaged
 * metadata cannot accidentally release the producer's files. */
export function progressiveCheckpointRetentionHoldSql(
  sourceJobId: SQL,
  sourceEngineJobId: SQL = sourceJobId,
): SQL {
  return sql`EXISTS (
    SELECT 1 FROM progressive_cfd_budget_extensions checkpoint
    LEFT JOIN progressive_cfd_evidence source_receipt ON source_receipt.attempt_token = checkpoint.source_attempt_token
    LEFT JOIN result_attempts source_result ON source_result.id = source_receipt.result_attempt_id
    WHERE (checkpoint.state IN ('pending', 'claimed') OR ${unspentCheckpointHoldSql()})
      AND (source_result.sim_job_id = ${sourceJobId}::uuid
        OR checkpoint.source_engine_job_id = ${sourceEngineJobId}::text)
  )`;
}

/** Recheck the sealed continuation at composition, binding and start. No
 * numerical, credential, lease or allocation check is replaced by this check. */
export async function assertProgressiveCheckpointExecutionOwner(
  db: DB,
  input: { request: PolarRequest; scope: unknown; remoteSolverId?: string },
): Promise<void> {
  if (usesFastWake(input.request)) {
    try { return await assertFastWakeExecutionOwner(db,input); }
    catch (error) {
      if (error instanceof FastWakeAuthorityError) throw new ProgressiveCheckpointAuthorityError(error.message);
      throw error;
    }
  }
  if (!input.request.continue_from &&
      !(input.scope && typeof input.scope === "object" && "continuation" in input.scope)) return;
  const scope = validateProgressiveExecutionScope(input.request, input.scope);
  const checkpoint = scope.continuation;
  if (!checkpoint) throw new ProgressiveCheckpointAuthorityError("Continuation has no exact checkpoint authority");
  const expected = scope.units[0];
  const [owned] = await db.execute(sql`
    SELECT unit.id FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_cfd_attempts attempt ON attempt.token = ${expected.token}::uuid AND attempt.unit_id = unit.id
    JOIN progressive_cfd_budget_extensions checkpoint ON checkpoint.unit_id = unit.id
    WHERE unit.id = ${checkpoint.extensionId}::uuid AND unit.id = ${expected.unitId}::uuid
      AND work.generation_id = ${scope.generationId}::uuid AND work.target_id = ${scope.targetId}
      AND work.stage = ${scope.stage} AND unit.aoa_deg = ${expected.alpha}
      AND (attempt.sim_job_id IS NULL OR attempt.sim_job_id = ${scope.executionId}::uuid)
      AND checkpoint.claim_attempt_token = attempt.token
      AND checkpoint.state IN ('claimed', 'consumed', 'exhausted')
      AND checkpoint.source_result_attempt_id = ${checkpoint.sourceResultAttemptId}::uuid
      AND checkpoint.source_engine_job_id = ${checkpoint.engineJobId}
      AND checkpoint.source_engine_case_slug = ${checkpoint.engineCaseSlug}
      AND checkpoint.extension_seconds = ${checkpoint.extensionSeconds}
      AND ${progressiveCheckpointOwnerSql(input.remoteSolverId)}
  `);
  if (!owned)
    throw new ProgressiveCheckpointAuthorityError("Continuation checkpoint belongs to a different or unavailable execution authority");
}
