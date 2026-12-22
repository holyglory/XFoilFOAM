import { nextFastAnchor, PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import type { ProgressivePolarEstimate } from "../../engine-client/src/progressive-polar";
import { sql, type SQL } from "drizzle-orm";
import { requestedOrderModelSql } from "./steady-scheme";
import { canonicalAnalysisJson } from "./analysis-target";
import type { DB } from "./client";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { advanceGeneration } from "./progressive-campaigns";
import { fastPassFrontierSql } from "./progressive-fast-pass-admission";
import { FAST_PASS_POLICY } from "./progressive-fast-pass-policy";
import { SOURCE_GEOMETRY_POLICY_VERSION } from "./progressive-evidence-geometry";
import {
  effectiveProgressiveStageSql,
  progressiveCfdAdmissionSql,
  progressiveCohortReadinessSql,
  progressiveExecutionPolicySql,
  progressiveFastTargetSettledSql,
  progressiveInitialCoverageCompleteSql,
  progressiveLowPreciseOutstandingSql,
  progressiveTargetCohortSql,
} from "./progressive-execution-policy";

export const ADAPTIVE_FAST_REFINEMENT_DEFERRED_ERROR =
  "adaptive fast refinement deferred before precise low-Mach stage";
const PROGRESSIVE_STAGE_OPEN_UNIT_THRESHOLD = 8192;

async function finishCampaigns(db: DB, epochId: string, campaignId?: string): Promise<number> {
  const completed = await db.execute(sql`
    WITH settled AS (
      SELECT campaign.id, CASE WHEN EXISTS (
        SELECT 1 FROM progressive_generations generation WHERE generation.campaign_id = campaign.id
          AND generation.epoch_id = ${epochId} AND generation.plan_revision_id = campaign.current_plan_revision_id
          AND generation.status = 'attention'
      ) THEN 'attention' ELSE 'completed' END AS status
      FROM sim_campaigns campaign WHERE campaign.status IN ('active', 'attention')
        ${campaignId ? sql`AND campaign.id=${campaignId}::uuid` : sql``}
        AND (campaign.status = 'active' OR NOT EXISTS (SELECT 1 FROM progressive_generations generation
          WHERE generation.campaign_id = campaign.id AND generation.epoch_id = ${epochId}
            AND generation.plan_revision_id = campaign.current_plan_revision_id AND generation.status = 'attention'))
        AND EXISTS (SELECT 1 FROM progressive_generations generation WHERE generation.campaign_id = campaign.id
          AND generation.epoch_id = ${epochId} AND generation.plan_revision_id = campaign.current_plan_revision_id
          AND generation.status IN ('complete', 'attention'))
        AND NOT EXISTS (SELECT 1 FROM progressive_generations generation WHERE generation.campaign_id = campaign.id
          AND generation.epoch_id = ${epochId} AND generation.plan_revision_id = campaign.current_plan_revision_id AND generation.status = 'active')
        AND NOT EXISTS (SELECT 1 FROM progressive_scope_requests request WHERE request.campaign_id = campaign.id
          AND (request.requested_version > request.processed_version OR request.error IS NOT NULL))
      ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id LIMIT 32 FOR UPDATE SKIP LOCKED
    ) UPDATE sim_campaigns campaign SET status = settled.status, "updatedAt" = clock_timestamp(),
      "completedAt" = CASE WHEN settled.status = 'completed' THEN clock_timestamp() ELSE NULL END
      FROM settled WHERE campaign.id = settled.id AND campaign.status <> settled.status RETURNING campaign.id
  `);
  return completed.length;
}

/** Keep the large-backlog benchmark pass on its existing work scope.
 * The trailing comma allows ordinary selection to omit this optional CTE. */
function benchmarkStageInputs(epochId: string, benchmarkCampaigns?: SQL) {
  return benchmarkCampaigns ? sql`benchmark_stage_work AS MATERIALIZED (
        SELECT work.id, work.target_id FROM progressive_generations generation
        JOIN progressive_work work ON work.generation_id=generation.id
        JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
        WHERE generation.benchmark_only AND generation.epoch_id=${epochId}::uuid AND generation.status='active'
          AND generation.plan_revision_id=campaign.current_plan_revision_id AND generation.campaign_id IN (${benchmarkCampaigns})
          AND work.stage=2 AND work.state='pending'
      ),` : sql``;
}

/** Map the exact unsettled-attempt predicate to work IDs once per statement. */
function stageUnsettledWorkInputs(benchmarkCampaigns?: SQL) {
  return sql`progressive_stage_unsettled_units AS MATERIALIZED (
        SELECT DISTINCT stop_attempt.unit_id
        FROM progressive_cfd_attempts stop_attempt
        ${benchmarkCampaigns ? sql`JOIN progressive_cfd_units selected_unit ON selected_unit.id = stop_attempt.unit_id
        JOIN benchmark_stage_work selected_work ON selected_work.id = selected_unit.work_id` : sql``}
        LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = stop_attempt.sim_job_id
        WHERE stop_attempt.outcome = 'running'
          OR (stop_attempt.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL)
      ), progressive_stage_unsettled_work AS MATERIALIZED (
        SELECT DISTINCT stop_unit.work_id
        FROM progressive_stage_unsettled_units unsettled
        JOIN progressive_cfd_units stop_unit ON stop_unit.id = unsettled.unit_id
      )`;
}

// An adopted FAST target is never a candidate for legacy adaptive
// refinement or gap closure. Stage 3 settlement remains independent of new
// admissions so earlier signed work can finish under its original lease.
const legacyStageWork = sql`(work.stage <> 2 OR generation.benchmark_only OR NOT EXISTS (
  SELECT FROM campaign_fast_pass_policies passes WHERE passes.campaign_id = generation.campaign_id
))`;

/** Run before the old open-unit shortcut, fit waits and 128-work probe.
 * A covered straggler behind any number of ineligible rows must remain visible.
 * Page credits are supplied only by the verified steady planner. A live or
 * physically unstopped attempt is an independent veto, including legacy work. */
async function closeFastPassWork(db: DB, epochId: string) {
  const [present] = await db.execute(sql`SELECT 1 FROM campaign_fast_pass_policies LIMIT 1`);
  if (!present) return 0;
  const [campaign] = await db.execute(sql`
    WITH ${fastPassFrontierSql(epochId)}
    SELECT c.id,c.current_plan_revision_id,f.high FROM sim_campaigns c
    JOIN campaign_fast_pass_policies policy ON policy.campaign_id=c.id AND policy.policy=${FAST_PASS_POLICY}
    JOIN fast_pass_frontier f ON f.campaign_id=c.id AND f.fast_complete
    CROSS JOIN LATERAL (SELECT c.id AS campaign_id,${epochId}::uuid AS epoch_id) owner
    WHERE c.status IN ('active','attention','paused') AND f.high IS NOT NULL
      AND (NOT f.high OR NOT ${progressiveLowPreciseOutstandingSql("owner")})
      AND NOT EXISTS (SELECT FROM progressive_scope_requests r WHERE r.campaign_id=c.id
        AND (r.requested_version<>r.processed_version OR r.error IS NOT NULL))
      AND EXISTS (
        SELECT FROM progressive_generations g JOIN progressive_work w ON w.generation_id=g.id
        JOIN progressive_fast_pass_targets p ON p.work_id=w.id AND p.high=f.high
        JOIN progressive_generation_cohorts cursor ON cursor.generation_id=g.id
          AND cursor.cohort=CASE WHEN f.high THEN 'high' ELSE 'low' END
        WHERE g.campaign_id=c.id AND g.epoch_id=${epochId}::uuid AND g.plan_revision_id=c.current_plan_revision_id
          AND g.status='active' AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
          AND w.stage=2 AND w.state IN ('pending','complete') AND cursor.stage=2 AND cursor.status='active'
      )
    ORDER BY c.priority DESC,c."createdAt",c.id LIMIT 1 FOR UPDATE OF c SKIP LOCKED
  `);
  if (!campaign) return 0;
  // Determine membership from the sealed physical targets, not the page
  // cache. A missing low-speed page must hold low. An open high-speed page
  // never holds low. Recheck new scope and the low precise barrier under lock.
  const cohort = campaign.high ? "high" : "low";
  // A state change invalidates its credit page. After the planner verifies
  // the completed work again, recount the cursor even if no pending rows
  // remain. Only a pending work row earns a decision or a closure receipt.
  const selected = await db.execute(sql`
    WITH ${fastPassFrontierSql(epochId)}, fast_scope AS MATERIALIZED (
      SELECT g.id AS generation_id,t.target_id,w.id AS work_id,w.state,cardinality(t.angles) AS required,
        p.credited,p.required AS recorded,p.dirty,p.checked_at,p.ready_ids,
        g.stage,member.cohort,cursor.stage AS cohort_stage,cursor.status AS cohort_status,
        w.lease_token,w.lease_owner,w.lease_until
      FROM progressive_generations g JOIN progressive_generation_targets t ON t.generation_id=g.id
      JOIN polar_analysis_targets physical ON physical.id=t.target_id
      LEFT JOIN progressive_generation_cohort_targets member ON member.generation_id=g.id AND member.target_id=t.target_id
      LEFT JOIN progressive_generation_cohorts cursor ON cursor.generation_id=g.id AND cursor.cohort=member.cohort
      LEFT JOIN progressive_work w ON w.generation_id=g.id AND w.target_id=t.target_id AND w.stage=2
      LEFT JOIN progressive_fast_pass_targets p ON p.work_id=w.id AND p.campaign_id=g.campaign_id
        AND p.generation_id=g.id AND p.target_id=t.target_id AND p.high=${campaign.high}
      WHERE g.campaign_id=${campaign.id}::uuid AND g.epoch_id=${epochId}::uuid
        AND g.plan_revision_id=${campaign.current_plan_revision_id}::uuid
        AND g.status<>'cancelled' AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
        AND ${progressiveTargetCohortSql(sql`physical.physical`)}=${cohort}
    ), selected AS MATERIALIZED (
      SELECT w.id,w.generation_id,w.state,s.required FROM fast_scope s
      JOIN progressive_work w ON w.id=s.work_id
      JOIN progressive_generations g ON g.id=s.generation_id
      JOIN progressive_fast_pass_targets p ON p.work_id=w.id
      WHERE w.state IN ('pending','complete') AND s.cohort_stage=2 AND s.cohort_status='active'
        AND g.status='active' AND ${progressiveExecutionPolicySql("g")}
        AND EXISTS (SELECT FROM fast_pass_frontier f WHERE f.campaign_id=${campaign.id}::uuid
          AND f.fast_complete AND f.high=${campaign.high})
        AND p.dirty=false AND p.credited=p.required AND p.required=s.required AND p.high=${campaign.high}
        AND (${!campaign.high} OR NOT ${progressiveLowPreciseOutstandingSql("g")})
        AND NOT EXISTS (SELECT FROM fast_scope check_page WHERE check_page.dirty IS DISTINCT FROM false
          OR check_page.cohort IS DISTINCT FROM ${cohort}::text OR check_page.stage=1
          OR check_page.cohort_stage IS NULL OR (check_page.state='pending' AND
            (check_page.cohort_stage<>2 OR check_page.cohort_status<>'active'))
          OR check_page.checked_at IS NULL OR check_page.recorded IS DISTINCT FROM check_page.required
          OR check_page.credited IS DISTINCT FROM check_page.required OR check_page.ready_ids IS DISTINCT FROM '{}'::uuid[]
          OR check_page.state NOT IN ('pending','complete')
          OR check_page.lease_token IS NOT NULL OR check_page.lease_owner IS NOT NULL OR check_page.lease_until IS NOT NULL)
        AND NOT EXISTS (
          SELECT FROM fast_scope current_work
          JOIN progressive_cfd_units u ON u.work_id=current_work.work_id
          LEFT JOIN progressive_cfd_attempts a ON a.unit_id=u.id
          LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=a.sim_job_id
            AND stopped.epoch_id=${epochId}::uuid
          WHERE u.state='leased' OR a.outcome='running'
            OR (a.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL)
        )
        AND NOT EXISTS (SELECT FROM progressive_scope_requests r WHERE r.campaign_id=${campaign.id}::uuid
          AND (r.requested_version<>r.processed_version OR r.error IS NOT NULL))
      ORDER BY (w.state='pending') DESC,g.created_at,g.id,w.target_id
      LIMIT 512 FOR UPDATE OF g,w,p SKIP LOCKED
    ), decisions AS (
      INSERT INTO progressive_cfd_stage_decisions(work_id,ordinal,kind,reason,summary)
      SELECT s.id, 1 + greatest(coalesce((SELECT max(d.ordinal) FROM progressive_cfd_stage_decisions d
          WHERE d.work_id=s.id),-1),coalesce((SELECT max(u.ordinal) FROM progressive_cfd_units u WHERE u.work_id=s.id),-1)),
        'close_fast','verified_steady_fast_grid',
        jsonb_build_object('policy',${FAST_PASS_POLICY}::text,'cohort',${cohort}::text,'required',s.required,'credited',s.required)
      FROM selected s WHERE s.state='pending' RETURNING work_id
    ), closed AS (
      UPDATE progressive_work w SET state='complete',error=NULL,completed_at=clock_timestamp()
      FROM decisions d WHERE w.id=d.work_id RETURNING w.id
    )
    SELECT s.generation_id,c.id IS NOT NULL AS closed FROM selected s LEFT JOIN closed c ON c.id=s.id
  `);
  for (const id of new Set(selected.map(row => String(row.generation_id))))
    await advanceGeneration(db, id);
  return selected.filter(row => row.closed).length;
}

export async function advanceProgressiveCfdStages(db: DB) {
  // Preserve epoch-wide target evidence across plans and campaigns. Direct
  // evidence includes cancelled sources; reuse excludes cancelled successors.
  const hasEvidence = sql`(EXISTS (
    SELECT 1 FROM progressive_generations source_generation
    JOIN progressive_work source_work ON source_work.generation_id = source_generation.id
    JOIN progressive_cfd_units source_unit ON source_unit.work_id = source_work.id
    JOIN progressive_cfd_attempts source_attempt ON source_attempt.unit_id = source_unit.id
    JOIN progressive_cfd_evidence evidence ON evidence.attempt_token = source_attempt.token
    WHERE source_generation.epoch_id = generation.epoch_id
      AND source_work.target_id = work.target_id
  ) OR EXISTS (
    SELECT 1 FROM progressive_generations successor_generation
    JOIN progressive_work successor_work ON successor_work.generation_id = successor_generation.id
    JOIN progressive_cfd_units successor_unit ON successor_unit.work_id = successor_work.id
    JOIN progressive_cfd_evidence_reuses reuse ON reuse.successor_unit_id = successor_unit.id
    WHERE successor_generation.epoch_id = generation.epoch_id
      AND successor_generation.status <> 'cancelled'
      AND successor_work.target_id = work.target_id
  ))`;
  const ready = sql`
      NOT EXISTS (
        SELECT 1 FROM progressive_stage_unsettled_work unsettled
        WHERE unsettled.work_id = work.id
      ) AND (work.stage = 3 OR (
      (
        ${progressiveInitialCoverageCompleteSql()} OR
        (${progressiveExecutionPolicySql()} AND ${progressiveFastTargetSettledSql()})
      ) AND NOT EXISTS (
        SELECT 1 FROM progressive_work baseline JOIN progressive_prediction_links link ON link.work_id = baseline.id
        JOIN progressive_polar_fit_work fit ON fit.prediction_id = link.prediction_id
        WHERE baseline.generation_id = generation.id AND baseline.target_id = work.target_id AND baseline.stage = 1
          AND fit.state IN ('pending', 'leased') AND ${hasEvidence}
      )
    ))
  `;
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const receipt = {
      admitted: 0,
      closed: 0,
      waiting: 0,
      campaignsCompleted: 0,
    };
    if (!(await tryProgressiveAdmissionLock(connection)))
      return receipt;
    const generationsToAdvance = new Set<string>();
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (!epoch) throw new Error("Calculation epoch is missing");
    receipt.closed = await closeFastPassWork(connection, String(epoch.id));
    await connection.execute(sql`
      UPDATE progressive_cfd_units unit
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL,
        error = 'Blocked unit has no retained execution attempt'
      FROM progressive_work work
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE unit.work_id = work.id
        AND generation.epoch_id = ${epoch.id}
        AND generation.status = 'active'
        AND generation.plan_revision_id = campaign.current_plan_revision_id
        AND campaign.status IN ('active', 'attention', 'paused')
        AND work.stage IN (2, 3)
        AND ${legacyStageWork}
        AND unit.state = 'blocked'
        AND unit.lease_token IS NULL
        AND unit.lease_until IS NULL
        AND NOT EXISTS (
          SELECT 1 FROM progressive_cfd_attempts attempt
          WHERE attempt.unit_id = unit.id
        )
    `);
    const [settledCurrentStage] = await connection.execute(sql`
      SELECT 1
      FROM progressive_work work
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE generation.epoch_id = ${epoch.id}
        AND generation.status = 'active'
        AND generation.plan_revision_id = campaign.current_plan_revision_id
        AND campaign.status IN ('active', 'attention', 'paused')
        AND work.stage = ${effectiveProgressiveStageSql()}
        AND work.state = 'pending'
        AND ${legacyStageWork}
        AND (
          NOT EXISTS (
            SELECT 1 FROM campaign_progressive_execution_policies policy
            WHERE policy.campaign_id = campaign.id
          )
          OR work.stage = 3
        )
        AND EXISTS (
          SELECT 1 FROM progressive_cfd_units unit
          WHERE unit.work_id = work.id
        )
        AND NOT EXISTS (
          SELECT 1 FROM progressive_cfd_units unit
          WHERE unit.work_id = work.id
            AND unit.state NOT IN ('complete', 'gap')
        )
      LIMIT 1
    `);
    const [largeOpenCurrentStage] = await connection.execute(sql`
      SELECT 1
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE generation.epoch_id = ${epoch.id}
        AND generation.status = 'active'
        AND generation.plan_revision_id = campaign.current_plan_revision_id
        AND campaign.status IN ('active', 'attention', 'paused')
        AND work.stage = ${effectiveProgressiveStageSql()}
        AND work.state = 'pending'
        AND ${legacyStageWork}
        AND unit.state NOT IN ('complete', 'gap')
      OFFSET ${PROGRESSIVE_STAGE_OPEN_UNIT_THRESHOLD} LIMIT 1
    `);
    let benchmarkCampaigns: SQL | undefined;
    if (largeOpenCurrentStage && !settledCurrentStage) {
      // Fast-only benchmarks have no later precise work to wake this pass.
      const candidates = await connection.execute<{ id: string }>(sql`
        SELECT campaign.id FROM sim_campaigns campaign
        WHERE campaign.status IN ('active','attention','paused') AND EXISTS (
          SELECT 1 FROM progressive_generations generation
          JOIN progressive_work work ON work.generation_id=generation.id
          WHERE generation.campaign_id=campaign.id AND generation.epoch_id=${epoch.id}
            AND generation.plan_revision_id=campaign.current_plan_revision_id
            AND generation.status='active' AND generation.benchmark_only
            AND work.stage=2 AND work.state='pending' AND work.stage=${effectiveProgressiveStageSql()}
            AND EXISTS (SELECT 1 FROM progressive_cfd_units u WHERE u.work_id=work.id)
            AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units u WHERE u.work_id=work.id AND u.state NOT IN ('complete','gap'))
            AND NOT EXISTS (
              SELECT 1 FROM progressive_cfd_units u JOIN progressive_cfd_attempts attempt ON attempt.unit_id=u.id
              LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=attempt.sim_job_id
              WHERE u.work_id=work.id AND (attempt.outcome='running'
                OR (attempt.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL))
            )
        ) ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id LIMIT 16
      `);
      if (!candidates.length) return { ...receipt, waiting: 1 };
      benchmarkCampaigns = sql.join(candidates.map(c => sql`${c.id}::uuid`), sql`,`);
    }
    const withinBenchmark = benchmarkCampaigns ? sql`AND work.id IN (SELECT id FROM benchmark_stage_work)` : sql``;
    const [campaign] = await connection.execute(sql`
      WITH ${benchmarkStageInputs(String(epoch.id), benchmarkCampaigns)} ${stageUnsettledWorkInputs(benchmarkCampaigns)}, candidate_campaigns AS MATERIALIZED (
        SELECT campaign.id, campaign.priority, campaign."createdAt"
        FROM sim_campaigns campaign
        WHERE campaign.status IN ('active', 'attention', 'paused')
          ${benchmarkCampaigns ? sql`AND campaign.id IN (${benchmarkCampaigns})` : sql``}
          AND EXISTS (
          SELECT 1
          FROM progressive_generations generation
          JOIN progressive_generation_targets scope
            ON scope.generation_id = generation.id
          JOIN progressive_work work
            ON work.generation_id = generation.id AND work.target_id = scope.target_id
          WHERE generation.campaign_id = campaign.id AND generation.epoch_id = ${epoch.id}
            AND generation.plan_revision_id = campaign.current_plan_revision_id
            AND generation.status = 'active'
            AND work.stage IN (2, 3) AND work.stage = ${effectiveProgressiveStageSql()}
            AND work.state = 'pending' AND ${legacyStageWork} ${withinBenchmark}
            AND EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id)
            AND NOT EXISTS (
              SELECT 1 FROM progressive_cfd_units unit
              WHERE unit.work_id = work.id AND unit.state NOT IN ('complete', 'gap')
            )
            AND NOT EXISTS (
              SELECT 1 FROM progressive_stage_unsettled_work unsettled
              WHERE unsettled.work_id = work.id
            )
        )
        ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id
        LIMIT 16
      ), ${progressiveCohortReadinessSql(
        String(epoch.id),
        sql`EXISTS (
          SELECT 1 FROM candidate_campaigns candidate
          WHERE candidate.id = generation.campaign_id
        )`,
        false,
        undefined,
        "split_cohort",
      )}
      SELECT campaign.id FROM sim_campaigns campaign
      JOIN candidate_campaigns candidate ON candidate.id = campaign.id
      WHERE campaign.status IN ('active', 'attention', 'paused') AND EXISTS (
        SELECT 1 FROM progressive_generations generation JOIN progressive_work work ON work.generation_id = generation.id
        WHERE generation.campaign_id = campaign.id AND generation.epoch_id = ${epoch.id}
          AND generation.plan_revision_id = campaign.current_plan_revision_id AND generation.status = 'active'
          AND work.stage IN (2, 3) AND work.stage = ${effectiveProgressiveStageSql()} AND work.state = 'pending'
          AND ${legacyStageWork} ${withinBenchmark}
          AND EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id)
          AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id AND unit.state NOT IN ('complete', 'gap'))
          AND ${ready}
      ) ORDER BY campaign.priority DESC, campaign."createdAt", campaign.id LIMIT 1 FOR UPDATE SKIP LOCKED
    `);
    if (!campaign) {
      if (benchmarkCampaigns) return { ...receipt, waiting: 1 };
      receipt.campaignsCompleted = await finishCampaigns(
        connection,
        String(epoch.id),
      );
      return receipt;
    }
    const scopes = await connection.execute(sql`
      WITH ${benchmarkStageInputs(String(epoch.id), benchmarkCampaigns && sql`${campaign.id}::uuid`)} ${stageUnsettledWorkInputs(benchmarkCampaigns)}, ${progressiveCohortReadinessSql(
        String(epoch.id),
        sql`generation.campaign_id = ${campaign.id}`,
        false,
        undefined,
        "split_cohort",
      )}
      SELECT work.id, work.generation_id, work.target_id, work.stage, work.error AS work_error, generation.benchmark_only,
        EXISTS (
          SELECT 1 FROM progressive_generation_cohorts deferred
          WHERE deferred.generation_id = generation.id AND deferred.cohort = 'low'
            AND deferred.adaptive_fast_deferred
        ) AS adaptive_fast_deferred,
        scope.angles,
        ${hasEvidence} AS has_cfd_evidence,
        EXISTS (
          SELECT 1
          FROM progressive_prediction_links baseline_link
          JOIN neuralfoil_predictions baseline_prediction
            ON baseline_prediction.id = baseline_link.prediction_id
          WHERE baseline_link.work_id = baseline.id
            AND baseline_prediction.epoch_id = generation.epoch_id
        ) AS has_neuralfoil_baseline,
        fit.state AS fit_state, model.id AS model_id, model.response,
        ${progressiveInitialCoverageCompleteSql()} AS initial_coverage_complete,
        ${progressiveCfdAdmissionSql()} AS admits_new_unit
      FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
      LEFT JOIN progressive_work baseline ON baseline.generation_id = generation.id AND baseline.target_id = work.target_id AND baseline.stage = 1
      LEFT JOIN progressive_prediction_links link ON link.work_id = baseline.id
        LEFT JOIN progressive_polar_fit_work fit ON fit.prediction_id = link.prediction_id
      LEFT JOIN progressive_polar_geometry_verifications verification ON verification.model_id = fit.model_id
        AND verification.policy_version = ${SOURCE_GEOMETRY_POLICY_VERSION} AND verification.source_geometry_compatible
      LEFT JOIN progressive_polar_models model ON model.id = verification.model_id AND fit.state = 'ready' AND ${requestedOrderModelSql()}
      WHERE generation.campaign_id = ${campaign.id} AND generation.epoch_id = ${epoch.id}
        AND generation.plan_revision_id = (SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${campaign.id})
        AND generation.status = 'active' AND work.stage IN (2, 3) AND work.stage = ${effectiveProgressiveStageSql()} AND work.state = 'pending'
        AND ${legacyStageWork} ${withinBenchmark}
        AND EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units unit WHERE unit.work_id = work.id AND unit.state NOT IN ('complete', 'gap'))
        AND ${ready}
      ORDER BY generation.created_at, generation.id, work.target_id LIMIT 128 FOR UPDATE OF generation, work SKIP LOCKED
    `);
    for (const scope of scopes) {
      const units = await connection.execute(sql`
        SELECT unit.id, unit.aoa_deg, unit.ordinal, unit.recipe, unit.state,
          EXISTS (SELECT 1 FROM progressive_cfd_attempts attempt
            WHERE attempt.unit_id = unit.id) AS has_attempt,
          EXISTS (SELECT 1 FROM progressive_cfd_attempts attempt
            LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = attempt.sim_job_id
            WHERE attempt.unit_id = unit.id AND (attempt.outcome = 'running' OR
              (attempt.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL))) AS unsettled
        FROM progressive_cfd_units unit WHERE unit.work_id = ${scope.id} ORDER BY unit.ordinal FOR UPDATE OF unit
      `);
      for (const unit of units) {
        const hasAttempt =
          unit.has_attempt === true ||
          String(unit.has_attempt) === "true" ||
          String(unit.has_attempt) === "t";
        const unsettled =
          unit.unsettled === true ||
          String(unit.unsettled) === "true" ||
          String(unit.unsettled) === "t";
        if (String(unit.state) === "blocked" && !hasAttempt && !unsettled) {
          await connection.execute(sql`
            UPDATE progressive_cfd_units
            SET state = 'gap', lease_token = NULL, lease_owner = NULL,
              lease_until = NULL,
              error = 'Blocked unit has no retained execution attempt'
            WHERE id = ${unit.id} AND state = 'blocked'
          `);
          unit.state = "gap";
        }
      }
      if (
        !units.length ||
        units.some(
          (unit) =>
            unit.unsettled || !["complete", "gap"].includes(String(unit.state)),
        )
      ) {
        receipt.waiting += 1;
        continue;
      }
      const requestedAngles = scope.angles as number[];
      let alpha: number | null = null;
      let reason = "precise_requested_grid_complete";
      let costId: string | null = null;
      let costSeconds: number | null = null;
      let modelId: string | null = null;
      let candidates: Array<{
        alpha: number;
        integratedVarianceReductionFraction: number;
        expectedActiveSeconds: number;
        modelId: string;
        costEvidenceId: string;
      }> = [];
      if (Number(scope.stage) === 2) {
        const adaptiveFastDeferred =
          scope.adaptive_fast_deferred === true ||
          String(scope.adaptive_fast_deferred) === "true" ||
          String(scope.adaptive_fast_deferred) === "t";
        if (
          adaptiveFastDeferred ||
          scope.work_error === ADAPTIVE_FAST_REFINEMENT_DEFERRED_ERROR
        ) {
          reason = "adaptive_fast_refinement_deferred";
        } else {
          if (!scope.initial_coverage_complete) {
            receipt.waiting += 1;
            continue;
          }
          if (
            scope.has_cfd_evidence &&
            ["pending", "leased"].includes(String(scope.fit_state))
          ) {
            receipt.waiting += 1;
            continue;
          }
          const model = (
            scope.response as { estimate?: ProgressivePolarEstimate } | null
          )?.estimate;
          if (
            !model ||
            model.version !== "progressive-polar-gp-v2" ||
            model.target_signature !== scope.target_id ||
            model.acquisition?.version !== "fixed-posterior-coverage-v1"
          ) {
            if (!scope.has_neuralfoil_baseline) {
              reason = units.some((unit) => unit.state === "gap")
                ? "fast_prior_unavailable_with_gaps"
                : "fast_prior_unavailable_after_initial_coverage";
            } else if (
              scope.fit_state === "gap" ||
              units.every((unit) => unit.state === "gap")
            )
              reason = "fast_model_unavailable_after_bounded_work";
            else {
              receipt.waiting += 1;
              continue;
            }
          } else if (!model.contributors.length) {
            reason = "fast_evidence_uninformative";
            modelId = String(scope.model_id);
          } else {
            modelId = String(scope.model_id);
            const costs = await connection.execute(sql`
            SELECT measured.result_attempt_id, max(measured.solver_active_seconds) AS solver_active_seconds
            FROM (
              SELECT evidence.result_attempt_id, evidence.solver_active_seconds
              FROM progressive_cfd_evidence evidence
              JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token
              JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
              WHERE unit.work_id = ${scope.id}
                AND evidence.solver_active_seconds > 0
                AND evidence.solver_active_seconds < 'Infinity'::double precision
              UNION ALL
              SELECT source_evidence.result_attempt_id, source_evidence.solver_active_seconds
              FROM progressive_cfd_evidence_reuses reuse
              JOIN progressive_cfd_units unit ON unit.id = reuse.successor_unit_id
              JOIN progressive_cfd_evidence source_evidence
                ON source_evidence.attempt_token = reuse.source_attempt_token
                AND source_evidence.result_attempt_id = reuse.source_result_attempt_id
                AND source_evidence.evidence_signature = reuse.source_evidence_signature
              WHERE unit.work_id = ${scope.id}
                AND source_evidence.solver_active_seconds > 0
                AND source_evidence.solver_active_seconds < 'Infinity'::double precision
            ) measured
            GROUP BY measured.result_attempt_id
            ORDER BY solver_active_seconds, measured.result_attempt_id
          `);
            if (costs.length) {
              const cost = costs[Math.floor(costs.length / 2)];
              costId = String(cost.result_attempt_id);
              costSeconds = Number(cost.solver_active_seconds);
              candidates = model.acquisition.candidates
                .filter((candidate) =>
                  requestedAngles.includes(candidate.alpha),
                )
                .map((candidate) => ({
                  alpha: candidate.alpha,
                  integratedVarianceReductionFraction:
                    candidate.integrated_variance_reduction_fraction,
                  expectedActiveSeconds: costSeconds!,
                  modelId: modelId!,
                  costEvidenceId: costId!,
                }));
            }
            const decision = nextFastAnchor({
              requestedAngles,
              attemptedAngles: units.map((unit) => Number(unit.aoa_deg)),
              initialCoverageComplete: true,
              candidates,
            });
            if (decision.reason === "no_measured_candidate") {
              const unobserved = new Set(
                model.acquisition.candidates.map(
                  (candidate) => candidate.alpha,
                ),
              );
              if (
                requestedAngles.every(
                  (angle) =>
                    model.alpha.includes(angle) && !unobserved.has(angle),
                )
              )
                reason = "requested_grid_already_observed";
              else if (
                scope.benchmark_only === true &&
                model.acquisition.status === "available" &&
                candidates.length > 0 &&
                requestedAngles.every((angle) => model.alpha.includes(angle)) &&
                candidates.every((candidate) =>
                  units.some((unit) => unit.has_attempt === true && Number(unit.aoa_deg) === candidate.alpha),
                )
              ) {
                // Failed anchors remain gaps. The fitted grid has no further
                // measured, unattempted candidate in the sealed request.
                reason = "fast_acquisition_candidates_already_attempted";
              } else {
                receipt.waiting += 1;
                continue;
              }
            } else {
              alpha = decision.alpha;
              reason = decision.reason;
            }
          }
        }
      } else if (
        requestedAngles.length !== units.length ||
        units.some((unit) => !requestedAngles.includes(Number(unit.aoa_deg)))
      ) {
        throw new Error(
          "Precise CFD closure does not cover the sealed requested angle list",
        );
      } else if (units.some((unit) => unit.state === "gap")) {
        reason = "precise_requested_grid_with_gaps";
      }
      if (alpha !== null && !scope.admits_new_unit) {
        receipt.waiting += 1;
        continue;
      }
      const [previousDecision] = await connection.execute(sql`
        SELECT ordinal FROM progressive_cfd_stage_decisions
        WHERE work_id = ${scope.id} ORDER BY ordinal DESC LIMIT 1
      `);
      const ordinal =
        Math.max(
          Number(previousDecision?.ordinal ?? -1),
          ...units.map((unit) => Number(unit.ordinal)),
        ) + 1;
      const summary = {
        policyVersion: PROGRESSIVE_COMPUTE_POLICY.version,
        modelId,
        costEvidenceId: costId,
        expectedActiveSeconds: costSeconds,
        costPolicy: costId ? "observed_upper_median_same_target" : null,
        attemptedAngles: units.map((unit) => Number(unit.aoa_deg)),
        candidates,
      };
      await connection.execute(sql`
        INSERT INTO progressive_cfd_stage_decisions(work_id, ordinal, kind, reason, model_id, cost_evidence_id, candidate_alpha, summary)
        VALUES (${scope.id}, ${ordinal}, ${alpha !== null ? "adaptive" : Number(scope.stage) === 2 ? "close_fast" : "close_precise"},
          ${reason}, ${modelId}, ${costId}, ${alpha}, ${canonicalAnalysisJson(summary)}::jsonb)
      `);
      if (alpha !== null) {
        await connection.execute(sql`
          INSERT INTO progressive_cfd_units(work_id, aoa_deg, ordinal, purpose, recipe, reason, active_budget_seconds, policy_version)
          VALUES (${scope.id}, ${alpha}, ${ordinal}, 'adaptive', ${canonicalAnalysisJson(units[0].recipe)}::jsonb,
            ${reason}, ${PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds}, ${PROGRESSIVE_COMPUTE_POLICY.version})
        `);
        receipt.admitted += 1;
      } else {
        const gap =
          units.some((unit) => unit.state === "gap") ||
          reason === "adaptive_fast_refinement_deferred" ||
          reason.startsWith("fast_model_unavailable") ||
          reason === "fast_evidence_uninformative" ||
          reason === "fast_prior_unavailable_with_gaps";
        await connection.execute(sql`
          UPDATE progressive_work SET state = ${gap ? "gap" : "complete"}, error = ${gap ? reason : null}, completed_at = clock_timestamp()
          WHERE id = ${scope.id}
        `);
        generationsToAdvance.add(String(scope.generation_id));
        receipt.closed += 1;
      }
    }
    for (const generationId of generationsToAdvance)
      await advanceGeneration(connection, generationId);
    receipt.campaignsCompleted = await finishCampaigns(
      connection,
      String(epoch.id),
      benchmarkCampaigns ? String(campaign.id) : undefined,
    );
    return receipt;
  });
}
