import {
  AMBIGUOUS_RANS_FORCE_GENERATION_REASON,
  POLAR_CLASSIFIER_VERSION,
  PROGRESSIVE_COMPUTE_POLICY,
} from "@aerodb/core";
import { archivedAttemptApplicationSha256Sql } from "@aerodb/db/attempt-receipt-source";
import { sql, type SQL } from "drizzle-orm";

export interface ProgressiveResultClaimUnit {
  id: string;
  alpha: number;
  token: string;
}

type ProgressiveResultClaimReference = {
  [Key in keyof ProgressiveResultClaimUnit]:
    | ProgressiveResultClaimUnit[Key]
    | SQL;
};

/** Correlated only from a genuinely completed previous owner. Ordinary failed
 * retries keep their existing predicate and never need this review lookup.
 * The retained next ordinal plus the full, unreduced attempt count permits
 * re-composition of the same claim, never a later allowance or a new claim. */
function reviewedWithdrawnCompletionSql(simJobId: string) {
  return sql`EXISTS (
    SELECT 1 FROM progressive_ambiguous_rans_retry_authorizations reviewed_retry
    JOIN progressive_work reviewed_work ON reviewed_work.id=reviewed_retry.work_id
    JOIN progressive_generations reviewed_generation ON reviewed_generation.id=reviewed_work.generation_id
    JOIN sim_campaigns reviewed_campaign ON reviewed_campaign.id=reviewed_generation.campaign_id
    JOIN calculation_epochs reviewed_epoch ON reviewed_epoch.id=reviewed_generation.epoch_id AND reviewed_epoch.current
    JOIN progressive_generation_targets reviewed_scope ON reviewed_scope.generation_id=reviewed_generation.id
      AND reviewed_scope.target_id=reviewed_work.target_id
    JOIN polar_analysis_targets reviewed_target ON reviewed_target.id=reviewed_work.target_id
    JOIN progressive_cfd_execution_recipes reviewed_recipe ON reviewed_recipe.id=reviewed_retry.execution_recipe_id
    JOIN result_attempts withdrawn ON withdrawn.id=reviewed_retry.source_result_attempt_id
    JOIN progressive_cfd_evidence reviewed_evidence ON reviewed_evidence.attempt_token=reviewed_retry.source_attempt_token
      AND reviewed_evidence.result_attempt_id=withdrawn.id
    JOIN result_classifications withdrawn_quality ON withdrawn_quality.result_attempt_id=withdrawn.id
    JOIN sim_jobs successor ON successor.id=${simJobId}::uuid
    WHERE reviewed_retry.unit_id=owned.id AND reviewed_retry.work_id=owned.work_id
      AND reviewed_retry.target_id=reviewed_work.target_id AND reviewed_work.stage=3 AND reviewed_work.state='pending'
      AND encode(sha256(convert_to(reviewed_target.physical::text,'UTF8')),'hex')=reviewed_retry.lineage->>'physicalSha256'
      AND reviewed_generation.id::text=reviewed_retry.lineage->>'generationId'
      AND reviewed_generation.epoch_id::text=reviewed_retry.lineage->>'epochId'
      AND reviewed_generation.plan_revision_id::text=reviewed_retry.lineage->>'planRevisionId'
      AND reviewed_campaign.id::text=reviewed_retry.lineage->>'campaignId'
      AND reviewed_generation.plan_revision_id=reviewed_campaign.current_plan_revision_id
      AND reviewed_generation.status='active' AND reviewed_campaign.status IN ('active','attention')
      AND successor.airfoil_id=results.airfoil_id AND successor.campaign_id=reviewed_campaign.id
      AND successor.simulation_preset_revision_id=reviewed_recipe.execution_revision_id
      AND successor.status='pending' AND successor.engine_job_id IS NULL AND successor."ingestedAt" IS NULL
      AND successor.method_key='openfoam.rans' AND successor.wave=1
      AND successor.request_payload->'progressive' @> jsonb_build_object(
        'executionContract','progressive-cfd-v1','executionId',successor.id::text,
        'epochId',reviewed_epoch.id::text,'generationId',reviewed_generation.id::text,
        'targetId',reviewed_work.target_id,'stage',3,'recipeId',reviewed_recipe.id,
        'tokens',jsonb_build_array(current_attempt.token::text),
        'units',jsonb_build_array(jsonb_build_object('unitId',owned.id::text,'token',current_attempt.token::text,
          'alpha',owned.aoa_deg,'activeBudgetSeconds',reviewed_retry.active_budget_seconds-reviewed_retry.active_seconds)))
      AND owned.purpose='precise' AND owned.policy_version=${PROGRESSIVE_COMPUTE_POLICY.version}
      AND owned.attempts=reviewed_retry.next_attempt_ordinal
      AND owned.active_seconds=reviewed_retry.active_seconds AND owned.active_budget_seconds=reviewed_retry.active_budget_seconds
      AND current_attempt.active_seconds=0 AND current_attempt.finished_at IS NULL
      AND current_attempt.started_at>=reviewed_retry.created_at
      AND previous.token=reviewed_retry.source_attempt_token AND previous.sim_job_id=reviewed_retry.source_job_id
      AND previous.finished_at IS NOT NULL AND previous.finished_at<=reviewed_retry.created_at
      AND previous.execution_recipe_id=reviewed_recipe.id AND current_attempt.execution_recipe_id=reviewed_recipe.id
      AND reviewed_recipe.source_revision_id=reviewed_scope.revision_id
      AND reviewed_recipe.execution_revision_id=results.simulation_preset_revision_id
      AND previous_job.simulation_preset_revision_id=reviewed_recipe.execution_revision_id
      AND previous_job.id=reviewed_retry.source_job_id AND previous_job.status='done'
      AND previous_job.airfoil_id=results.airfoil_id AND previous_job.campaign_id=reviewed_campaign.id
      AND previous_job.bc_ids @> jsonb_build_array(withdrawn.bc_id::text) AND withdrawn.bc_id=results.bc_id
      AND encode(sha256(convert_to(previous_job.request_payload::text,'UTF8')),'hex')=reviewed_retry.lineage->>'jobPayloadSha256'
      AND previous_job.engine_state IN ('completed','done') AND previous_job.engine_job_id=previous_job.id::text
      AND previous_job.ingest_lease_token IS NULL AND previous_job.ingest_lease_expires_at IS NULL
      AND stopped.epoch_id=reviewed_epoch.id AND stopped.proof_signature=reviewed_retry.lineage->>'stopProofSignature'
      AND reviewed_retry.result_id=results.id AND results.sim_job_id=previous_job.id AND results.status='done'
      AND results.current_result_attempt_id IS NULL AND results.current_result_interpretation_id IS NULL
      AND results.current_canonical_selection_id IS NULL
      AND withdrawn.result_id=results.id AND withdrawn.airfoil_id=results.airfoil_id AND withdrawn.aoa_deg=owned.aoa_deg
      AND withdrawn.simulation_preset_revision_id=results.simulation_preset_revision_id
      AND withdrawn.engine_job_id=previous_job.engine_job_id
      AND (withdrawn.sim_job_id=previous_job.id OR (withdrawn.sim_job_id IS NULL AND EXISTS (
        SELECT FROM attempt_evidence_archives archive WHERE archive.id=withdrawn.evidence_archive_id
          AND archive.result_attempt_id=withdrawn.id AND archive.result_id=results.id AND archive.sim_job_id=previous_job.id)))
      AND withdrawn.status='done' AND withdrawn.source='solved' AND withdrawn.regime='rans'
      AND withdrawn.valid_for_polar AND withdrawn.converged AND NOT withdrawn.unsteady AND NOT withdrawn.stalled
      AND reviewed_evidence.evidence_signature=reviewed_retry.evidence_signature
      AND reviewed_evidence.solver_active_seconds=previous.active_seconds AND NOT reviewed_evidence.budget_guard_exhausted
      AND withdrawn_quality.state='rejected' AND withdrawn_quality.classifier_version=${POLAR_CLASSIFIER_VERSION}
      AND withdrawn_quality.reasons=ARRAY[${AMBIGUOUS_RANS_FORCE_GENERATION_REASON}]::text[]
      AND CASE WHEN withdrawn.evidence_archive_id IS NULL THEN
        encode(sha256(convert_to(withdrawn.evidence_payload::text,'UTF8')),'hex')=reviewed_retry.raw_payload_sha256
      ELSE ${archivedAttemptApplicationSha256Sql(sql`withdrawn`)}=reviewed_retry.evidence_signature
        AND EXISTS (SELECT FROM attempt_evidence_history_projections projection
          WHERE projection.result_attempt_id=withdrawn.id AND projection.archive_id=withdrawn.evidence_archive_id
            AND projection.projection->>'compactSha256'=encode(sha256(convert_to(withdrawn.evidence_payload::text,'UTF8')),'hex')) END
      AND (SELECT count(*) FROM (SELECT token FROM progressive_cfd_attempts history
        WHERE history.unit_id=owned.id LIMIT 4) reviewed_history)=reviewed_retry.next_attempt_ordinal
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts intervening WHERE intervening.unit_id=owned.id
        AND intervening.token<>current_attempt.token
        AND (intervening.started_at,intervening.token)>(previous.started_at,previous.token))
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence other_receipt
        WHERE other_receipt.attempt_token=previous.token AND other_receipt.result_attempt_id<>withdrawn.id)
      AND NOT EXISTS (SELECT FROM result_classifications other_quality
        WHERE (other_quality.result_id=results.id OR other_quality.result_attempt_id=withdrawn.id)
          AND (other_quality.state<>'rejected'
            OR other_quality.reasons IS DISTINCT FROM ARRAY[${AMBIGUOUS_RANS_FORCE_GENERATION_REASON}]::text[]))
      AND NOT EXISTS (SELECT FROM result_attempts other_raw
        LEFT JOIN result_classifications other_quality ON other_quality.result_attempt_id=other_raw.id
        WHERE other_raw.result_id=results.id AND other_raw.id<>withdrawn.id AND
          ((other_raw."createdAt",other_raw.id)>(withdrawn."createdAt",withdrawn.id)
            OR other_raw.valid_for_polar OR other_quality.state IN ('accepted','needs_urans','superseded_by_urans')))
      AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=results.id AND review."revokedAt" IS NULL)
      AND NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=results.id
        AND (repair.state<>'done' OR repair.completed_at IS NULL OR repair.downstream_finalized_at IS NULL OR repair.claim_token IS NOT NULL))
      AND NOT EXISTS (SELECT FROM progressive_cfd_units sibling
        JOIN progressive_work sibling_work ON sibling_work.id=sibling.work_id
        WHERE sibling_work.target_id=reviewed_work.target_id AND sibling.aoa_deg=owned.aoa_deg AND sibling.id<>owned.id
          AND (sibling.state='leased' OR sibling.lease_token IS NOT NULL OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL))
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts active
        JOIN progressive_cfd_units active_unit ON active_unit.id=active.unit_id
        JOIN progressive_work active_work ON active_work.id=active_unit.work_id
        WHERE active_work.target_id=reviewed_work.target_id AND active_unit.aoa_deg=owned.aoa_deg
          AND active.token<>current_attempt.token AND (active.outcome='running' OR active.finished_at IS NULL))
      AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.parent_job_id=previous_job.id
        OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=previous_job.id::text)
      AND NOT EXISTS (SELECT FROM progressive_remote_dispatches source_dispatch
        JOIN sync_sweep_promises source_promise ON source_promise.id=source_dispatch.promise_id
        WHERE source_dispatch.sim_job_id=previous_job.id AND source_promise.status='active')
      AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims delivery WHERE delivery.sim_job_id=previous_job.id)
      AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivery WHERE delivery.sim_job_id=previous_job.id
        AND delivery.state NOT IN ('delivered','superseded'))
      AND NOT EXISTS (SELECT FROM progressive_worker_reports report WHERE report.sim_job_id=previous_job.id AND report.acknowledged_at IS NULL)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id=owned.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=owned.id)
      AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=owned.id)
  )`;
}

export function progressiveRetryClaimSql(
  unit: ProgressiveResultClaimReference | undefined,
  simJobId: string,
) {
  if (!unit) return sql`false`;
  return sql`(
    results.status IN ('queued', 'done', 'failed', 'pending', 'stale')
    AND NOT EXISTS (SELECT 1 FROM result_classifications classification
      WHERE classification.result_id = results.id AND classification.state = 'accepted')
    AND EXISTS (
      SELECT 1 FROM progressive_cfd_units owned
      JOIN progressive_cfd_attempts current_attempt ON current_attempt.unit_id = owned.id
        AND current_attempt.token = owned.lease_token
      JOIN progressive_cfd_attempts previous ON previous.unit_id = owned.id
        AND previous.token <> current_attempt.token
      JOIN sim_jobs previous_job ON previous_job.id = previous.sim_job_id
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = previous_job.id
        AND stopped.engine_job_id = previous_job.engine_job_id
      WHERE owned.id = ${unit.id}::uuid AND owned.aoa_deg = ${unit.alpha}
        AND owned.state = 'leased' AND owned.lease_until > clock_timestamp()
        AND current_attempt.token = ${unit.token}::uuid AND current_attempt.outcome = 'running'
        AND (current_attempt.sim_job_id IS NULL OR current_attempt.sim_job_id = ${simJobId}::uuid)
        AND previous_job.status IN ('done', 'failed', 'cancelled') AND previous_job."ingestedAt" IS NOT NULL
        AND (previous.outcome IN ('failed', 'expired', 'cancelled')
          OR (previous.outcome='complete' AND ${reviewedWithdrawnCompletionSql(simJobId)}))
        AND (results.sim_job_id = previous_job.id OR (results.sim_job_id IS NULL AND EXISTS (
          SELECT 1 FROM progressive_cfd_evidence receipt JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
          WHERE receipt.attempt_token = previous.token AND raw.result_id = results.id
        )))
    )
  )`;
}
