import { sql, type SQLWrapper } from "drizzle-orm";
import { requestedOrderModelSql } from "./steady-scheme";
import { publishedModelSql } from "./progressive-model-policy";
import { resultAttempts } from "./schema";

/** The existing public diagnostic scope, shared by detail and stored-media reads.
 * Raw SQL callers pass the sim_job_id expression for their exact outer attempt. */
export function publicSimAttemptVisibleSql(
  resultId: string,
  resultAttemptId: string,
  attemptSimJobId: SQLWrapper = resultAttempts.simJobId,
) {
  return sql`EXISTS (
        SELECT 1 FROM progressive_cfd_evidence evidence
        JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
        JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
        JOIN progressive_work work ON work.id = unit.work_id
        JOIN progressive_generations generation ON generation.id = work.generation_id
        JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
        JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
        WHERE evidence.result_attempt_id = ${resultAttemptId}::uuid
          AND attempt.sim_job_id = ${attemptSimJobId}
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
              AND ${publishedModelSql()} AND ${requestedOrderModelSql()}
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
