import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { ADAPTIVE_FAST_REFINEMENT_DEFERRED_ERROR } from "./progressive-cfd-stages";
import { SUBSONIC_THROUGH_PRECISE_POLICY } from "./progressive-execution-policy";

export async function deferProgressiveAdaptiveFastUnits(
  db: DB,
  campaignId: string,
) {
  if (!/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(campaignId))
    throw new Error("Adaptive fast deferral requires an exact campaign UUID");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await connection.execute(sql`SET LOCAL lock_timeout = '5s'`);
    await connection.execute(sql`SET LOCAL statement_timeout = '30s'`);
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    const [campaign] = await connection.execute(sql`
      SELECT status, current_plan_revision_id FROM sim_campaigns
      WHERE id = ${campaignId}::uuid FOR UPDATE
    `);
    // Read again after the campaign lock. Activation may have committed
    // while this transaction was waiting for the same campaign.
    const [policy] = await connection.execute(sql`
      SELECT (SELECT policy FROM campaign_progressive_execution_policies
        WHERE campaign_id = ${campaignId}::uuid) AS policy,
        EXISTS (SELECT FROM campaign_fast_pass_policies
          WHERE campaign_id = ${campaignId}::uuid) AS managed
    `);
    if (policy?.managed !== false)
      throw new Error("Adaptive fast deferral is unavailable for steady FAST pass campaigns");
    if (
      !epoch ||
      !campaign ||
      String(policy.policy) !== SUBSONIC_THROUGH_PRECISE_POLICY ||
      !["active", "attention", "paused"].includes(String(campaign.status))
    )
      throw new Error(
        "Adaptive fast deferral requires an active subsonic-priority campaign",
      );
    const generations = await connection.execute(sql`
      SELECT generation.id FROM progressive_generations generation
      WHERE generation.campaign_id = ${campaignId}::uuid
        AND generation.epoch_id = ${epoch.id}
        AND generation.plan_revision_id = ${campaign.current_plan_revision_id}
        AND generation.status = 'active'
      ORDER BY generation.created_at, generation.id FOR UPDATE
    `);
    let deferred = 0;
    const generationIds: string[] = [];
    for (const generation of generations) {
      const [cursor] = await connection.execute(sql`
        SELECT stage, status, adaptive_fast_deferred FROM progressive_generation_cohorts
        WHERE generation_id = ${generation.id} AND cohort = 'low' FOR UPDATE
      `);
      if (!cursor || Number(cursor.stage) !== 2) continue;
      await connection.execute(sql`
        UPDATE progressive_generation_cohorts
        SET adaptive_fast_deferred = true, updated_at = clock_timestamp()
        WHERE generation_id = ${generation.id} AND cohort = 'low'
      `);
      const rows = await connection.execute(sql`
        UPDATE progressive_cfd_units unit SET state = 'gap',
          lease_token = NULL, lease_owner = NULL, lease_until = NULL,
          error = ${ADAPTIVE_FAST_REFINEMENT_DEFERRED_ERROR}
        FROM progressive_work work
        JOIN progressive_generation_cohort_targets member
          ON member.generation_id = work.generation_id AND member.target_id = work.target_id
        WHERE unit.work_id = work.id
          AND work.generation_id = ${generation.id}
          AND work.stage = 2 AND work.state = 'pending'
          AND member.cohort = 'low' AND unit.purpose = 'adaptive' AND unit.state = 'pending'
          AND NOT EXISTS (
            SELECT 1 FROM progressive_cfd_attempts attempt
            LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = attempt.sim_job_id
            WHERE attempt.unit_id = unit.id
              AND (attempt.outcome = 'running'
                OR (attempt.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL))
          )
        RETURNING unit.id, unit.work_id
      `);
      if (rows.length) {
        const workIds = [
          ...new Set(rows.map((row) => String(row.work_id ?? ""))),
        ].filter(Boolean);
        if (workIds.length)
          await connection.execute(sql`
            UPDATE progressive_work SET error = ${ADAPTIVE_FAST_REFINEMENT_DEFERRED_ERROR}
            WHERE id IN (${sql.join(
              workIds.map((id) => sql`${id}::uuid`),
              sql`, `,
            )})
              AND state = 'pending'
          `);
        deferred += rows.length;
        generationIds.push(String(generation.id));
      }
    }
    if (deferred)
      await connection.execute(
        sql`SELECT pg_notify('progressive_work_changed', ${campaignId})`,
      );
    return { campaignId, generationIds, deferred };
  });
}
