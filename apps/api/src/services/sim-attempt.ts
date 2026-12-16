import { airfoils, resultAttempts, results } from "@aerodb/db";
import { and, eq, isNull, or, sql } from "drizzle-orm";
import { db } from "../db";

/** The existing public diagnostic scope, shared by detail and stored-media reads. */
export function publicSimAttemptVisibleSql(resultId: string, resultAttemptId: string) {
  return sql`EXISTS (
        SELECT 1 FROM progressive_cfd_evidence evidence
        JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
        JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
        JOIN progressive_work work ON work.id = unit.work_id
        JOIN progressive_generations generation ON generation.id = work.generation_id
        JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
        JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
        WHERE evidence.result_attempt_id = ${resultAttemptId}::uuid
          AND attempt.sim_job_id = ${resultAttempts.simJobId}
          AND ((generation.status <> 'cancelled' OR EXISTS (
            SELECT 1 FROM progressive_recipe_adoptions adoption
            JOIN progressive_generations successor ON successor.id=adoption.generation_id
            JOIN progressive_generation_targets inherited ON inherited.generation_id=successor.id AND inherited.target_id=work.target_id
            WHERE generation.id=ANY(adoption.previous_generation_ids)
              AND adoption.epoch_id=epoch.id AND successor.epoch_id=epoch.id
              AND adoption.campaign_id=campaign.id AND successor.campaign_id=campaign.id
              AND adoption.plan_revision_id=campaign.current_plan_revision_id
              AND successor.plan_revision_id=campaign.current_plan_revision_id AND successor.status<>'cancelled'
          )) AND generation.plan_revision_id = campaign.current_plan_revision_id
          AND campaign.status IN ('active', 'attention', 'paused', 'completed')
          OR EXISTS (
            SELECT 1 FROM progressive_polar_model_evidence member
            JOIN progressive_polar_models model ON model.id = member.model_id
            JOIN progressive_polar_fit_work fit ON fit.model_id = model.id
              AND fit.prediction_id = model.prediction_id AND fit.state = 'ready'
            JOIN neuralfoil_predictions prediction ON prediction.id = model.prediction_id
              AND prediction.epoch_id = epoch.id AND prediction.target_id = work.target_id
            WHERE member.result_attempt_id = ${resultAttemptId}::uuid
              AND member.attempt_token = attempt.token
              AND prediction.id = (
                SELECT latest.id FROM neuralfoil_predictions latest
                WHERE latest.target_id = work.target_id AND latest.epoch_id = epoch.id
                ORDER BY latest.created_at DESC, latest.id LIMIT 1
              )
              AND model.response->'estimate'->'contributors' @> jsonb_build_array(
                jsonb_build_object('result_id', ${resultId}::text, 'attempt_id', ${resultAttemptId}::text)
              )
          ))
      )`;
}

/** Resolve an explicit pair without falling back to the selected or a sibling attempt.
 * Reads without an attempt continue to use only the selected generation. */
export async function resolvePublicMediaAttempt(
  resultId: string,
  resultAttemptId?: string,
): Promise<{ id: string; resultAttemptId: string | null } | null> {
  const [row] = await db
    .select({
      id: results.id,
      resultAttemptId: resultAttempts.id,
    })
    .from(results)
    .leftJoin(
      resultAttempts,
      and(
        eq(resultAttempts.id, resultAttemptId ?? results.currentResultAttemptId),
        eq(resultAttempts.resultId, results.id),
        eq(resultAttempts.airfoilId, results.airfoilId),
        sql`${resultAttempts.bcId} IS NOT DISTINCT FROM ${results.bcId}`,
        sql`${resultAttempts.simulationPresetRevisionId} IS NOT DISTINCT FROM ${results.simulationPresetRevisionId}`,
        eq(resultAttempts.aoaDeg, results.aoaDeg),
      ),
    )
    .leftJoin(airfoils, eq(airfoils.id, results.airfoilId))
    .where(and(
      eq(results.id, resultId),
      resultAttemptId
        ? or(
            eq(resultAttempts.id, results.currentResultAttemptId),
            and(
              eq(airfoils.id, results.airfoilId),
              isNull(airfoils.archivedAt),
              isNull(airfoils.deletedAt),
              publicSimAttemptVisibleSql(resultId, resultAttemptId),
            ),
          )
        : undefined,
    ))
    .limit(1);
  if (!row || (resultAttemptId && row.resultAttemptId !== resultAttemptId)) return null;
  return row;
}
