import { sql, type SQL } from "drizzle-orm";
import { progressiveCfdBudgetExtensionPendingSql } from "./progressive-cfd-budget-extension";
import { progressiveLowPreciseOutstandingSql } from "./progressive-execution-policy";

/**
 * Compute the two minima over this plan's requested polar grids, including
 * stage 1. Never walk the CFD unit queue to find a pass. Single-angle targets
 * join quota two. Missing or invalid projections contribute no verified credit.
 */
export function fastPassFrontierSql(epochId: string): SQL {
  return sql`fast_pass_frontier AS MATERIALIZED (
    SELECT managed.campaign_id, active.quota, active.high,
      active.quota IS NULL AND barrier.resolved AS fast_complete
    FROM (
      SELECT policy.campaign_id, campaign.current_plan_revision_id, ${epochId}::uuid AS epoch_id
      FROM campaign_fast_pass_policies policy JOIN sim_campaigns campaign ON campaign.id = policy.campaign_id
      WHERE policy.policy = 'steady-fast-passes-v1'
    ) managed
    CROSS JOIN LATERAL (
      SELECT min(due) FILTER (WHERE NOT high) AS low_quota, min(due) FILTER (WHERE high) AS high_quota,
        bool_or(high) AS has_high, bool_or(NOT high AND low_incomplete) AS low_incomplete
      FROM (
        SELECT coalesce(target.mach >= 1, false) AS high,
          low_cursor.status IS DISTINCT FROM 'complete' OR low_cursor.stage IS DISTINCT FROM 3 AS low_incomplete,
          CASE WHEN page.dirty IS FALSE AND page.credited BETWEEN 0 AND page.required
            THEN CASE WHEN page.credited < page.required THEN greatest(2, page.credited + 1) END
            ELSE 2 END AS due
        FROM progressive_generations current_generation
        LEFT JOIN progressive_generation_cohorts low_cursor ON low_cursor.generation_id = current_generation.id
          AND low_cursor.cohort = 'low'
        LEFT JOIN progressive_generation_targets scope ON scope.generation_id = current_generation.id
        LEFT JOIN polar_analysis_targets target ON target.id = scope.target_id
        LEFT JOIN progressive_work fast ON fast.generation_id = scope.generation_id
          AND fast.target_id = scope.target_id AND fast.stage = 2
        LEFT JOIN progressive_fast_pass_targets page ON page.work_id = fast.id
          AND page.campaign_id = current_generation.campaign_id AND page.generation_id = current_generation.id
          AND page.target_id = scope.target_id AND page.required = cardinality(scope.angles)
          AND target.mach >= 0 AND page.high = (target.mach >= 1)
        WHERE current_generation.campaign_id = managed.campaign_id AND current_generation.epoch_id = managed.epoch_id
          AND current_generation.plan_revision_id = managed.current_plan_revision_id
          AND current_generation.status <> 'cancelled' AND NOT current_generation.benchmark_only
      ) quotas
      HAVING count(*) > 0
    ) grid
    CROSS JOIN LATERAL (
      SELECT NOT EXISTS (SELECT FROM progressive_scope_requests request
        WHERE request.campaign_id = managed.campaign_id
          AND (request.requested_version > request.processed_version OR request.error IS NOT NULL)) AS resolved,
        NOT ${progressiveLowPreciseOutstandingSql("managed")} AS low_settled
      OFFSET 0
    ) barrier
    CROSS JOIN LATERAL (
      SELECT grid.has_high AND grid.low_quota IS NULL AND NOT grid.low_incomplete
        AND barrier.resolved AND barrier.low_settled AS high OFFSET 0
    ) speed
    CROSS JOIN LATERAL (
      SELECT speed.high, CASE WHEN speed.high THEN grid.high_quota ELSE grid.low_quota END AS quota
    ) active
  )`;
}

// Only the latest recovery can override the solver or time coordinate. Local
// smoothing and material-domain normalization preserve these two fields.
function steadyFastRecipeSql(): SQL {
  return sql`(SELECT CASE recipe.value #>> '{selection,solver}'
      WHEN 'simpleFoam' THEN NOT (recipe.value ? 'timeCoordinate')
      WHEN 'rhoSimpleFoam' THEN NOT (recipe.value ? 'timeCoordinate')
      WHEN 'rhoCentralFoam' THEN recipe.value->>'timeCoordinate' = 'local_pseudo_time_iterations'
      ELSE false END
    FROM (SELECT coalesce((SELECT recovery.recipe FROM progressive_cfd_recovery_plans recovery
      WHERE recovery.unit_id = unit.id ORDER BY recovery.ordinal DESC LIMIT 1), unit.recipe) AS value OFFSET 0) recipe)`;
}

/** The page is an allow-list for new claims only. Attempts, ownership,
 * deadlines and execution stops remain independently guarded by the caller.
 * Requires fast_pass_frontier and the generation, work and unit aliases. */
export function fastPassAllowsUnitSql(lockPage = false): SQL {
  return sql`(CASE WHEN generation.benchmark_only OR NOT EXISTS (
      SELECT FROM fast_pass_frontier pass WHERE pass.campaign_id = generation.campaign_id
    ) THEN true
    WHEN work.stage = 3 THEN EXISTS (SELECT FROM fast_pass_frontier pass
      JOIN polar_analysis_targets actual ON actual.id = work.target_id
      WHERE pass.campaign_id = generation.campaign_id AND pass.fast_complete
        AND actual.mach >= 0 AND (actual.mach >= 1) = pass.high)
    WHEN work.stage = 2 THEN EXISTS (
      SELECT FROM progressive_fast_pass_targets page
      JOIN fast_pass_frontier pass ON pass.campaign_id = page.campaign_id
      JOIN progressive_generation_targets scope ON scope.generation_id = page.generation_id AND scope.target_id = page.target_id
      JOIN polar_analysis_targets actual ON actual.id = page.target_id
      WHERE unit.work_id = work.id AND page.work_id = work.id AND page.campaign_id = generation.campaign_id
        AND page.generation_id = generation.id AND page.target_id = work.target_id
        AND page.required = cardinality(scope.angles) AND unit.aoa_deg = ANY(scope.angles)
        AND actual.mach >= 0 AND page.high = (actual.mach >= 1)
        AND ${readyPageSql()} AND unit.id = ANY(page.ready_ids)
        ${lockPage ? sql`FOR UPDATE OF page SKIP LOCKED` : sql``}
    ) AND NOT ${progressiveCfdBudgetExtensionPendingSql(sql`unit`)} AND ${steadyFastRecipeSql()}
    ELSE false END)`;
}

function readyPageSql(): SQL {
  return sql`page.dirty IS FALSE AND page.credited >= 0 AND page.credited < page.required
    AND page.high = pass.high AND greatest(2, page.credited + 1) = pass.quota
    AND cardinality(page.ready_ids) BETWEEN 1 AND least(pass.quota, page.required) - page.credited`;
}

/** Drive a managed FAST claim from the ready UUIDs. The full predicate
 * independently checks every selected unit. Keep the pending lookup
 * parameterized by page, even on large backlogs of unrelated precise work. */
export function fastPassReadySourceSql(): SQL {
  return sql`FROM progressive_fast_pass_targets page
    JOIN fast_pass_frontier pass ON pass.campaign_id = page.campaign_id AND ${readyPageSql()}
    JOIN LATERAL (
      SELECT pending.* FROM progressive_cfd_units pending
      WHERE pending.id = ANY(page.ready_ids) AND pending.work_id = page.work_id AND pending.state = 'pending'
      OFFSET 0
    ) unit ON true
    JOIN progressive_work work ON work.id = unit.work_id AND work.stage = 2
    JOIN progressive_generations generation ON generation.id = work.generation_id
      AND generation.id = page.generation_id AND generation.campaign_id = page.campaign_id`;
}
