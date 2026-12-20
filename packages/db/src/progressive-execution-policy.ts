import { sql, type SQL } from "drizzle-orm";
import type { DB } from "./client";
import { fastPassFrontierSql } from "./progressive-fast-pass-admission";

export const SUBSONIC_THROUGH_PRECISE_POLICY = "subsonic-through-precise-v1";
const STEADY_FAST_PASSES = "steady-fast-passes-v1";

function fastPassCampaignSql(campaignId: SQL) {
  return sql`EXISTS (SELECT FROM campaign_fast_pass_policies fp_policy
    WHERE fp_policy.campaign_id = ${campaignId} AND fp_policy.policy = ${STEADY_FAST_PASSES})`;
}

export function progressiveFastPassPolicySql(generation = "generation") {
  return sql`(${sql.raw(generation)}.benchmark_only IS FALSE AND ${sql.raw(generation)}.retained_benchmark_campaign_id IS NULL AND
    ${fastPassCampaignSql(sql`${sql.raw(generation)}.campaign_id`)})`;
}

function noScopeChangeSql(campaignId: SQL) {
  return sql`NOT EXISTS (SELECT FROM progressive_scope_requests fp_request
    WHERE fp_request.campaign_id = ${campaignId}
      AND (fp_request.requested_version > fp_request.processed_version OR fp_request.error IS NOT NULL))`;
}

// For a single campaign outside the claimant (including paused progress reads).
// Start with the sealed grid: missing work, absent pages and new baselines are
// obligations too. The admission query uses its materialized frontier instead.
function currentFastCohortSql(campaignId: SQL) {
  return sql`
    SELECT high, fast_complete, precise_complete FROM (
    SELECT fp_member.cohort = 'high' AS high,
      bool_and(coalesce(fp_cursor.stage >= 2 AND NOT fp.dirty AND fp.required = cardinality(fp_scope.angles)
        AND fp.credited = fp.required AND fp.high = (fp_member.cohort = 'high'), false)) AS fast_complete,
      bool_and(coalesce(fp_cursor.status = 'complete' AND fp_precise.state = 'complete', false)) AS precise_complete
    FROM progressive_generations fp_generation
    JOIN calculation_epochs fp_epoch ON fp_epoch.id = fp_generation.epoch_id AND fp_epoch.current
    JOIN sim_campaigns fp_campaign ON fp_campaign.id = fp_generation.campaign_id
      AND fp_campaign.current_plan_revision_id = fp_generation.plan_revision_id
    JOIN progressive_generation_targets fp_scope ON fp_scope.generation_id = fp_generation.id
    LEFT JOIN progressive_generation_cohort_targets fp_member ON fp_member.generation_id = fp_scope.generation_id
      AND fp_member.target_id = fp_scope.target_id
    LEFT JOIN progressive_generation_cohorts fp_cursor ON fp_cursor.generation_id = fp_member.generation_id
      AND fp_cursor.cohort = fp_member.cohort
    LEFT JOIN progressive_work fp_precise ON fp_precise.generation_id = fp_scope.generation_id
      AND fp_precise.target_id = fp_scope.target_id AND fp_precise.stage = 3
    LEFT JOIN progressive_work fp_work ON fp_work.generation_id = fp_scope.generation_id
      AND fp_work.target_id = fp_scope.target_id AND fp_work.stage = 2
    LEFT JOIN progressive_fast_pass_targets fp ON fp.work_id = fp_work.id
      AND fp.generation_id = fp_scope.generation_id AND fp.target_id = fp_scope.target_id
      AND fp.campaign_id = fp_generation.campaign_id
    WHERE fp_generation.campaign_id = ${campaignId} AND fp_generation.status <> 'cancelled'
      AND NOT fp_generation.benchmark_only AND fp_generation.retained_benchmark_campaign_id IS NULL
    GROUP BY fp_member.cohort) cohort_progress
    WHERE high IS DISTINCT FROM false OR NOT (fast_complete AND precise_complete)
    ORDER BY high NULLS FIRST LIMIT 1`;
}

export function progressiveFastPassCompleteSql(
  generation = "generation", frontier = false, targetId: SQL = sql`work.target_id`,
) {
  const campaignId = sql`${sql.raw(generation)}.campaign_id`;
  const band = frontier
    ? sql`(SELECT high, fast_complete FROM fast_pass_frontier WHERE campaign_id = ${campaignId})`
    : sql`(${currentFastCohortSql(campaignId)})`;
  return sql`(CASE WHEN ${progressiveFastPassPolicySql(generation)} THEN
    ${noScopeChangeSql(campaignId)} AND EXISTS (
      SELECT FROM ${band} fp_band
      JOIN progressive_generation_cohort_targets fp_target ON (fp_target.cohort = 'high') = fp_band.high
      WHERE fp_target.generation_id = ${sql.raw(generation)}.id AND fp_target.target_id = ${targetId}
        AND fp_band.fast_complete
    ) ELSE true END)`;
}

export function progressiveTargetMachSql(physical: SQL = sql`target.physical`) {
  return sql`CASE WHEN jsonb_typeof(${physical}->'derived'->'mach') = 'number'
    THEN (${physical}->'derived'->>'mach')::double precision ELSE NULL END`;
}

export function progressiveTargetCohortSql(physical: SQL) {
  const mach = progressiveTargetMachSql(physical);
  return sql`CASE WHEN ${mach} >= 0 AND ${mach} < 1 THEN 'low' ELSE 'high' END`;
}

export function progressiveExecutionPolicySql(generation = "generation") {
  return sql`(EXISTS (SELECT 1 FROM campaign_progressive_execution_policies execution_policy
    WHERE execution_policy.campaign_id = ${sql.raw(generation)}.campaign_id
      AND execution_policy.policy = ${SUBSONIC_THROUGH_PRECISE_POLICY})
    OR ${progressiveFastPassPolicySql(generation)})`;
}

export function progressiveFastTargetSettledSql(
  generation = "generation",
  targetId: SQL = sql`work.target_id`,
) {
  return sql`CASE WHEN ${progressiveFastPassPolicySql(generation)} THEN EXISTS (
    SELECT FROM progressive_work fast_work
    JOIN progressive_fast_pass_targets fp ON fp.work_id = fast_work.id
      AND fp.campaign_id = ${sql.raw(generation)}.campaign_id AND fp.generation_id = fast_work.generation_id
      AND fp.target_id = fast_work.target_id
    JOIN progressive_generation_targets fp_scope ON fp_scope.generation_id = fast_work.generation_id
      AND fp_scope.target_id = fast_work.target_id
    WHERE fast_work.generation_id = ${sql.raw(generation)}.id AND fast_work.target_id = ${targetId}
      AND fast_work.stage = 2 AND NOT fp.dirty AND fp.required = cardinality(fp_scope.angles)
      AND fp.credited = fp.required
  ) ELSE ${legacyFastTargetSettledSql(generation, targetId)} END`;
}

function legacyFastTargetSettledSql(generation: string, targetId: SQL) {
  return sql`EXISTS (
    SELECT 1
    FROM progressive_work fast_work
    WHERE fast_work.generation_id = ${sql.raw(generation)}.id
      AND fast_work.target_id = ${targetId}
      AND fast_work.stage = 2
      AND EXISTS (
        SELECT 1 FROM progressive_cfd_units fast_unit
        WHERE fast_unit.work_id = fast_work.id
      )
      AND NOT EXISTS (
        SELECT 1 FROM progressive_cfd_units fast_unit
        WHERE fast_unit.work_id = fast_work.id
          AND fast_unit.state NOT IN ('complete', 'gap')
      )
  )`;
}

export function effectiveProgressiveStageSql(
  generation = "generation",
  targetId: SQL = sql`work.target_id`,
  workStage: SQL | null = sql`work.stage`,
) {
  const preciseTargetStarted = sql`EXISTS (
    SELECT 1 FROM progressive_work precise_work
    WHERE precise_work.generation_id = ${sql.raw(generation)}.id
      AND precise_work.target_id = ${targetId}
      AND precise_work.stage = 3
      AND (EXISTS (SELECT FROM progressive_cfd_units precise_unit WHERE precise_unit.work_id = precise_work.id)
        OR (precise_work.state = 'leased' AND EXISTS (
          SELECT FROM progressive_work_attempts issued
          JOIN campaign_fast_pass_policies fp_policy ON fp_policy.campaign_id = ${sql.raw(generation)}.campaign_id
            AND issued.started_at < fp_policy.activated_at
          WHERE issued.token = precise_work.lease_token AND issued.work_id = precise_work.id
            AND issued.owner = precise_work.lease_owner AND issued.outcome = 'running'
        )))
  )`;
  // An existing precise execution must still start, heartbeat, ingest and
  // settle if activation or later enrollment moves the cursor back to FAST.
  // This overlap is never a grant to claim another unit.
  const preciseTargetReady = sql`(${preciseTargetStarted} OR ${progressiveFastTargetSettledSql(generation, targetId)})`;
  const preciseOverlap = workStage
    ? sql`${workStage} = 3 AND ${preciseTargetReady}`
    : preciseTargetReady;
  return sql`CASE WHEN ${progressiveExecutionPolicySql(generation)} THEN (
    SELECT CASE
      WHEN cursor.stage = 2 AND ${preciseOverlap}
      THEN 3
      ELSE cursor.stage
    END FROM progressive_generation_cohorts cursor
    JOIN progressive_generation_cohort_targets member ON member.generation_id = cursor.generation_id AND member.cohort = cursor.cohort
    WHERE cursor.generation_id = ${sql.raw(generation)}.id AND member.target_id = ${targetId}
  ) ELSE ${sql.raw(generation)}.stage END`;
}

export function progressiveSameCohortSql(
  siblingTargetId: SQL,
  targetId: SQL = sql`work.target_id`,
  generation = "generation",
) {
  return sql`(NOT ${progressiveExecutionPolicySql(generation)} OR (
    SELECT sibling_target.cohort = cohort_target.cohort
    FROM progressive_generation_cohort_targets sibling_target, progressive_generation_cohort_targets cohort_target
    WHERE sibling_target.generation_id = ${sql.raw(generation)}.id AND sibling_target.target_id = ${siblingTargetId}
      AND cohort_target.generation_id = ${sql.raw(generation)}.id AND cohort_target.target_id = ${targetId}
  ))`;
}

export function progressiveInitialCoverageCompleteSql() {
  return progressiveCohortReadySql("initial_coverage_complete");
}

export function progressiveCohortInitializedSql() {
  return progressiveCohortReadySql("initialized");
}

function progressiveCohortReadySql(field: "initialized" | "initial_coverage_complete") {
  return sql`EXISTS (SELECT 1 FROM progressive_cohort_readiness readiness
    WHERE readiness.generation_id = generation.id AND readiness.stage = work.stage AND readiness.${sql.raw(field)}
      AND (readiness.cohort IS NULL OR EXISTS (
        SELECT 1 FROM progressive_generation_cohort_targets member
        WHERE member.generation_id = generation.id AND member.target_id = work.target_id AND member.cohort = readiness.cohort)))`;
}

export function progressiveCohortReadinessSql(
  epochId: string,
  generationFilter: SQL = sql`TRUE`,
  includeInitialized = true,
  requestedWorkId?: string,
  initialCoverageMode: "default" | "split_cohort" = "default",
) {
  const fullInitialCoverage = initialCoverageMode === "split_cohort"
    ? progressiveStageInitialCoverageSql()
    : sql`NOT EXISTS (
        SELECT 1 FROM progressive_work sibling
        LEFT JOIN progressive_generation_cohort_targets member ON member.generation_id = sibling.generation_id AND member.target_id = sibling.target_id
        WHERE sibling.generation_id = generation.id AND sibling.stage = 2
          AND (active.cohort IS NULL OR member.cohort = active.cohort) AND ${initialCoverageGapSql()}
      )`;
  // A work-scoped candidate consumes initial coverage only for a pending
  // adaptive unit. When it does, evaluate the same whole-cohort condition.
  const coverage = requestedWorkId
    ? sql`CASE WHEN EXISTS (SELECT FROM progressive_cfd_units requested
        WHERE requested.work_id=${requestedWorkId}::uuid AND requested.purpose='adaptive' AND requested.state='pending')
        THEN ${fullInitialCoverage} END`
    : fullInitialCoverage;
  return sql`progressive_cohort_readiness AS MATERIALIZED (
    SELECT generation.id AS generation_id, active.cohort, active.stage,
      ${
        includeInitialized
          ? sql`NOT EXISTS (
        SELECT 1 FROM progressive_work sibling
        LEFT JOIN progressive_generation_cohort_targets member ON member.generation_id = sibling.generation_id AND member.target_id = sibling.target_id
        WHERE sibling.generation_id = generation.id AND sibling.stage = active.stage
          AND (active.cohort IS NULL OR member.cohort = active.cohort) AND sibling.state = 'pending'
          AND NOT EXISTS (SELECT 1 FROM progressive_cfd_units initialized WHERE initialized.work_id = sibling.id)
      ) AS initialized,`
          : sql``
      }
      ${coverage} AS initial_coverage_complete
    FROM progressive_generations generation JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
    LEFT JOIN campaign_progressive_execution_policies execution_policy ON execution_policy.campaign_id = campaign.id
    LEFT JOIN campaign_fast_pass_policies fp_policy ON fp_policy.campaign_id = campaign.id
      AND fp_policy.policy = ${STEADY_FAST_PASSES} AND NOT generation.benchmark_only
      AND generation.retained_benchmark_campaign_id IS NULL
    CROSS JOIN LATERAL (
      SELECT cursor.cohort, cursor.stage FROM progressive_generation_cohorts cursor
      WHERE cursor.generation_id = generation.id
        AND (execution_policy.campaign_id IS NOT NULL OR fp_policy.campaign_id IS NOT NULL)
      UNION ALL SELECT NULL::text, generation.stage
        WHERE execution_policy.campaign_id IS NULL AND fp_policy.campaign_id IS NULL
    ) active
    WHERE generation.epoch_id = ${epochId}::uuid AND generation.status = 'active'
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND ${generationFilter}
      ${
        requestedWorkId
          ? sql`AND EXISTS (
        SELECT FROM progressive_work pinned LEFT JOIN progressive_generation_cohort_targets pinned_member
          ON pinned_member.generation_id=pinned.generation_id AND pinned_member.target_id=pinned.target_id
        WHERE pinned.id=${requestedWorkId}::uuid AND pinned.generation_id=generation.id AND pinned.stage=active.stage
          AND (active.cohort IS NULL OR pinned_member.cohort=active.cohort))`
          : sql``
      }
  )`;
}

/** Shared by the default and split-cohort query shapes. */
function initialCoverageGapSql() {
  return sql`sibling.state NOT IN ('complete', 'gap')
          AND (NOT EXISTS (SELECT 1 FROM progressive_cfd_units initial WHERE initial.work_id = sibling.id AND initial.purpose = 'initial')
            OR EXISTS (SELECT 1 FROM progressive_cfd_units initial WHERE initial.work_id = sibling.id
              AND initial.purpose = 'initial' AND initial.state NOT IN ('complete', 'gap')))`;
}

/** Keep full-generation fallback distinct from exact cohort membership. */
function progressiveStageInitialCoverageSql() {
  return sql`NOT EXISTS (
        SELECT 1 FROM progressive_work sibling
        WHERE active.cohort IS NULL
          AND sibling.generation_id = generation.id AND sibling.stage = 2
          AND ${initialCoverageGapSql()}
        UNION ALL
        SELECT 1
        FROM progressive_generation_cohort_targets member
        JOIN progressive_work sibling
          ON sibling.generation_id = member.generation_id AND sibling.target_id = member.target_id
        WHERE active.cohort IS NOT NULL
          AND member.generation_id = generation.id AND member.cohort = active.cohort
          AND sibling.stage = 2 AND ${initialCoverageGapSql()}
      )`;
}

export function progressiveLowPreciseOutstandingSql(generation = "generation") {
  return sql`EXISTS (
    SELECT 1 FROM progressive_generations low_generation
    JOIN sim_campaigns low_campaign ON low_campaign.id = low_generation.campaign_id
    JOIN progressive_generation_cohorts low_cursor ON low_cursor.generation_id = low_generation.id AND low_cursor.cohort = 'low'
    WHERE low_generation.campaign_id = ${sql.raw(generation)}.campaign_id
      AND low_generation.epoch_id = ${sql.raw(generation)}.epoch_id
      AND low_generation.plan_revision_id = low_campaign.current_plan_revision_id
      AND low_generation.status <> 'cancelled'
      AND low_cursor.status <> 'complete'
  )`;
}

export function progressiveAdmissionFrontierSql(epochId: string) {
  return sql`progressive_admission_frontier AS MATERIALIZED (
    SELECT execution_policy.campaign_id,
      NOT EXISTS (
        SELECT 1 FROM progressive_generations low_generation
        JOIN sim_campaigns low_campaign ON low_campaign.id = low_generation.campaign_id
        JOIN progressive_generation_cohorts low_cursor ON low_cursor.generation_id = low_generation.id AND low_cursor.cohort = 'low'
        WHERE low_generation.campaign_id = execution_policy.campaign_id AND low_generation.epoch_id = ${epochId}::uuid
          AND low_generation.plan_revision_id = low_campaign.current_plan_revision_id AND low_generation.status <> 'cancelled'
          AND low_cursor.status <> 'complete'
      ) AND NOT EXISTS (
        SELECT 1 FROM progressive_scope_requests request WHERE request.campaign_id = execution_policy.campaign_id
          AND (request.requested_version > request.processed_version OR request.error IS NOT NULL)
      ) AS high_allowed
    FROM (
      SELECT campaign_id FROM campaign_progressive_execution_policies WHERE policy = ${SUBSONIC_THROUGH_PRECISE_POLICY}
      UNION
      SELECT campaign_id FROM campaign_fast_pass_policies WHERE policy = ${STEADY_FAST_PASSES}
    ) execution_policy
  ), ${fastPassFrontierSql(epochId)}`;
}

export function progressiveSpeedAdmissionSql(
  generation = "generation",
  targetId: SQL = sql`work.target_id`,
  frontier = false,
) {
  const highAllowed = frontier
    ? sql`coalesce((SELECT high_allowed FROM progressive_admission_frontier frontier WHERE frontier.campaign_id = ${sql.raw(generation)}.campaign_id), false)`
    : sql`NOT ${progressiveLowPreciseOutstandingSql(generation)}
        AND ${noScopeChangeSql(sql`${sql.raw(generation)}.campaign_id`)}`;
  return sql`(NOT ${progressiveExecutionPolicySql(generation)} OR (
    SELECT admission_target.cohort = 'low' OR (${highAllowed})
    FROM progressive_generation_cohort_targets admission_target
    WHERE admission_target.generation_id = ${sql.raw(generation)}.id AND admission_target.target_id = ${targetId}
  ))`;
}

export function progressiveCfdAdmissionSql(
  generation = "generation",
  targetId: SQL = sql`work.target_id`,
  frontier = false,
) {
  // Both FAST and precise retain the low-precise and enrollment barriers.
  // The claimant also checks each unit against ready_ids and its steady recipe.
  const fastBand = frontier
    ? sql`EXISTS (
        SELECT FROM fast_pass_frontier band
        JOIN progressive_fast_pass_targets fp ON fp.campaign_id = band.campaign_id AND fp.high = band.high
        JOIN progressive_generation_cohort_targets member ON member.generation_id = fp.generation_id
          AND member.target_id = fp.target_id AND (member.cohort = 'high') = band.high
        WHERE band.campaign_id = ${sql.raw(generation)}.campaign_id AND NOT band.fast_complete
          AND ${noScopeChangeSql(sql`band.campaign_id`)}
          AND fp.work_id = work.id AND fp.generation_id = ${sql.raw(generation)}.id AND fp.target_id = ${targetId}
          AND NOT fp.dirty AND fp.credited < fp.required AND band.quota > 0
          AND greatest(2, fp.credited + 1) = greatest(2, band.quota)
      )`
    : sql`false`;
  return sql`(${progressiveSpeedAdmissionSql(generation, targetId, frontier)}
    AND CASE WHEN ${progressiveFastPassPolicySql(generation)} AND work.stage = 2 THEN ${fastBand}
    ELSE ${progressiveFastPassCompleteSql(generation, frontier, targetId)} END)`;
}

function issuedUnderFastPassesSql() {
  return sql`(NOT generation.benchmark_only AND generation.retained_benchmark_campaign_id IS NULL AND EXISTS (
    SELECT FROM campaign_fast_pass_policies fp_policy WHERE fp_policy.campaign_id = generation.campaign_id
      AND fp_policy.policy = ${STEADY_FAST_PASSES} AND fp_policy.activated_at <= attempt.started_at
  ))`;
}

export function progressiveIssuedFastTargetSettledSql() {
  return sql`CASE WHEN ${issuedUnderFastPassesSql()} THEN ${progressiveFastTargetSettledSql()}
    ELSE ${legacyFastTargetSettledSql("generation", sql`work.target_id`)} END`;
}

// Only NEW compositions/bindings. A lease minted before adoption keeps its
// original numerical contract. After adoption the unit has left ready_ids, so
// validate the owned attempt and steady recipe, never re-run pending selection.
export function progressiveFastBindingSql(requestMatches: SQL = sql`true`) {
  return sql`(work.stage <> 2 OR NOT ${issuedUnderFastPassesSql()} OR (
    unit.purpose IN ('initial', 'adaptive') AND (
      (unit.recipe#>>'{selection,solver}' IN ('simpleFoam','rhoSimpleFoam') AND NOT (unit.recipe ? 'timeCoordinate'))
      OR (unit.recipe#>>'{selection,solver}' = 'rhoCentralFoam'
        AND unit.recipe->>'timeCoordinate' = 'local_pseudo_time_iterations')
    )
    AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims claim WHERE claim.attempt_token = attempt.token)
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id = unit.id
      AND extension.claim_attempt_token = attempt.token)
    AND ${requestMatches}
  ))`;
}

export function progressiveCampaignActiveStageSql(campaignId: SQL, fallback: SQL) {
  return sql`CASE WHEN ${fastPassCampaignSql(campaignId)} THEN
      CASE WHEN NOT ${noScopeChangeSql(campaignId)} THEN 2 ELSE (
      SELECT CASE WHEN NOT band.fast_complete THEN 2
        WHEN NOT band.precise_complete THEN 3 END
      FROM (${currentFastCohortSql(campaignId)}) band
    ) END WHEN EXISTS (SELECT 1 FROM campaign_progressive_execution_policies policy
    WHERE policy.campaign_id = ${campaignId} AND policy.policy = ${SUBSONIC_THROUGH_PRECISE_POLICY}) THEN (
    SELECT coalesce(min(cursor.stage) FILTER (WHERE cursor.stage = 1),
      min(cursor.stage) FILTER (WHERE cursor.cohort = 'low' AND cursor.status <> 'complete'),
      min(cursor.stage) FILTER (WHERE cursor.status <> 'complete'))::int
    FROM progressive_generations generation JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
    JOIN progressive_generation_cohorts cursor ON cursor.generation_id = generation.id
    WHERE generation.campaign_id = ${campaignId} AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND generation.status <> 'cancelled'
  ) ELSE ${fallback} END`;
}

export async function initializeProgressiveGenerationCohorts(db: DB, generationId: string) {
  await db.execute(sql`
    INSERT INTO progressive_generation_cohorts(generation_id, cohort)
    SELECT generation.id, ${progressiveTargetCohortSql(sql`target.physical`)}
    FROM progressive_generations generation
    JOIN progressive_generation_targets scope ON scope.generation_id = generation.id
    JOIN polar_analysis_targets target ON target.id = scope.target_id
    WHERE generation.id = ${generationId}::uuid AND ${progressiveExecutionPolicySql()}
    GROUP BY generation.id, ${progressiveTargetCohortSql(sql`target.physical`)}
    ON CONFLICT (generation_id, cohort) DO NOTHING
  `);
  await db.execute(sql`
    INSERT INTO progressive_generation_cohort_targets(generation_id, target_id, cohort)
    SELECT generation.id, target.id, ${progressiveTargetCohortSql(sql`target.physical`)}
    FROM progressive_generations generation
    JOIN progressive_generation_targets scope ON scope.generation_id = generation.id
    JOIN polar_analysis_targets target ON target.id = scope.target_id
    WHERE generation.id = ${generationId}::uuid AND ${progressiveExecutionPolicySql()}
    ON CONFLICT (generation_id, target_id) DO NOTHING
  `);
}

export async function advanceProgressiveGenerationCohorts(db: DB, generationId: string) {
  const [generation] = await db.execute(sql`
    SELECT generation.id, generation.campaign_id, generation.benchmark_only, generation.status,
      ${progressiveFastPassPolicySql()} AS managed,
      ${progressiveExecutionPolicySql()} AS cohort_policy
    FROM progressive_generations generation WHERE generation.id = ${generationId}::uuid FOR UPDATE
  `);
  if (!generation?.cohort_policy) return false;
  if (generation.managed && generation.status === "cancelled") return true;
  const benchmarkOnly = generation.benchmark_only === true;
  const [baseline] = await db.execute(sql`
    SELECT EXISTS (SELECT 1 FROM progressive_work WHERE generation_id = ${generationId}::uuid
      AND stage = 1 AND state NOT IN ('complete', 'gap')) AS pending
  `);
  if (baseline.pending) return true;
  const cursors = await db.execute(sql`
    SELECT cohort FROM progressive_generation_cohorts WHERE generation_id = ${generationId}::uuid ORDER BY cohort FOR UPDATE
  `);
  for (const cursor of cursors) {
    // In a managed generation a terminal legacy work row may represent a fit,
    // a gap or only two initial angles. Check the whole sealed cohort before
    // moving its cursor. Other cohorts may already have active precise jobs.
    const [counts] = await db.execute(generation.managed ? sql`
      SELECT count(*) FILTER (WHERE fast.state IS DISTINCT FROM 'complete'
          OR fp.dirty IS DISTINCT FROM false OR fp.required IS DISTINCT FROM cardinality(scope.angles)
          OR fp.credited IS DISTINCT FROM fp.required)::int AS fast_open,
        0::int AS fast_gaps,
        count(*) FILTER (WHERE precise.state IS NULL OR precise.state NOT IN ('complete', 'gap'))::int AS precise_open,
        count(*) FILTER (WHERE precise.state = 'gap')::int AS precise_gaps
      FROM progressive_generation_targets scope
      LEFT JOIN progressive_generation_cohort_targets member ON scope.generation_id = member.generation_id AND scope.target_id = member.target_id
      LEFT JOIN progressive_work fast ON fast.generation_id = member.generation_id AND fast.target_id = member.target_id AND fast.stage = 2
      LEFT JOIN progressive_fast_pass_targets fp ON fp.work_id = fast.id AND fp.generation_id = member.generation_id
        AND fp.campaign_id = ${generation.campaign_id}::uuid AND fp.target_id = member.target_id
        AND fp.high = (member.cohort = 'high')
      LEFT JOIN progressive_work precise ON precise.generation_id = member.generation_id AND precise.target_id = member.target_id AND precise.stage = 3
      WHERE scope.generation_id = ${generationId}::uuid AND (member.cohort IS NULL OR member.cohort = ${cursor.cohort})
      HAVING count(*) > 0
    ` : sql`
      SELECT count(*) FILTER (WHERE work.stage = 2 AND work.state NOT IN ('complete', 'gap'))::int AS fast_open,
        count(*) FILTER (WHERE work.stage = 2 AND work.state = 'gap')::int AS fast_gaps,
        count(*) FILTER (WHERE work.stage = 3 AND work.state NOT IN ('complete', 'gap'))::int AS precise_open,
        count(*) FILTER (WHERE work.stage = 3 AND work.state = 'gap')::int AS precise_gaps
      FROM progressive_generation_cohort_targets member
      JOIN progressive_work work ON work.generation_id = member.generation_id AND work.target_id = member.target_id
      WHERE member.generation_id = ${generationId}::uuid AND member.cohort = ${cursor.cohort}
    `);
    if (!counts) throw new Error("Missing FAST pass cohort membership");
    const stage = benchmarkOnly || Number(counts.fast_open) ? 2 : 3;
    const open = stage === 2 ? Number(counts.fast_open) : Number(counts.precise_open);
    const gaps = stage === 2 ? Number(counts.fast_gaps) : Number(counts.precise_gaps);
    const status = open ? "active" : gaps ? "attention" : "complete";
    await db.execute(sql`
      UPDATE progressive_generation_cohorts SET stage = ${stage}, status = ${status}, updated_at = clock_timestamp()
      WHERE generation_id = ${generationId}::uuid AND cohort = ${cursor.cohort}
        AND (stage, status) IS DISTINCT FROM (${stage}::smallint, ${status}::text)
    `);
  }
  await db.execute(sql`
    UPDATE progressive_generations generation SET stage = summary.stage,
      status = summary.status, completed_at = CASE WHEN summary.status = 'complete'
        THEN coalesce(generation.completed_at, clock_timestamp()) ELSE NULL END
    FROM (SELECT min(stage)::smallint AS stage,
      CASE WHEN bool_or(status = 'active') THEN 'active'
        WHEN bool_or(status = 'attention') THEN 'attention' ELSE 'complete' END AS status
      FROM progressive_generation_cohorts WHERE generation_id = ${generationId}::uuid) summary
    WHERE generation.id = ${generationId}::uuid AND generation.status <> 'cancelled'
      AND summary.stage IS NOT NULL AND (generation.stage, generation.status) IS DISTINCT FROM (summary.stage, summary.status)
  `);
  return true;
}

export async function adoptProgressiveSubsonicPriority(db: DB, campaignId: string) {
  if (!/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(campaignId))
    throw new Error("Subsonic priority requires an exact campaign UUID");
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await connection.execute(sql`SET LOCAL lock_timeout = '5s'`);
    await connection.execute(sql`SET LOCAL statement_timeout = '30s'`);
    const [epoch] = await connection.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
    const [campaign] = await connection.execute(sql`
      SELECT status, current_plan_revision_id FROM sim_campaigns WHERE id = ${campaignId}::uuid FOR UPDATE
    `);
    if (!epoch || !campaign || !["active", "attention", "paused", "completed"].includes(String(campaign.status)))
      throw new Error("Subsonic priority requires a current, non-cancelled campaign");
    const inserted = await connection.execute(sql`
      INSERT INTO campaign_progressive_execution_policies(campaign_id, policy)
      VALUES (${campaignId}::uuid, ${SUBSONIC_THROUGH_PRECISE_POLICY}) ON CONFLICT (campaign_id) DO NOTHING RETURNING campaign_id
    `);
    const [policy] = await connection.execute(sql`
      SELECT policy, adopted_at FROM campaign_progressive_execution_policies WHERE campaign_id = ${campaignId}::uuid
    `);
    const generations = await connection.execute(sql`
      SELECT id, benchmark_only FROM progressive_generations WHERE campaign_id = ${campaignId}::uuid AND epoch_id = ${epoch.id}
        AND plan_revision_id = ${campaign.current_plan_revision_id} AND status <> 'cancelled' ORDER BY id FOR UPDATE
    `);
    for (const generation of generations) {
      if (inserted.length || generation.benchmark_only === true) {
        await initializeProgressiveGenerationCohorts(connection, String(generation.id));
        await advanceProgressiveGenerationCohorts(connection, String(generation.id));
      }
    }
    return {
      campaignId, epochId: String(epoch.id), planRevisionId: String(campaign.current_plan_revision_id),
      policy: String(policy.policy), adoptedAt: policy.adopted_at,
      generationIds: generations.map((generation) => String(generation.id)), replayed: !inserted.length,
    };
  });
}
