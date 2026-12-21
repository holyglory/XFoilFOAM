import { sql, type SQL } from "drizzle-orm";
import { progressiveCfdBudgetExtensionPendingSql } from "./progressive-cfd-budget-extension";
import { progressiveFastPassPolicySql, progressiveLowPreciseOutstandingSql } from "./progressive-execution-policy";

// The expression and predicates match the two partial indexes in 0270.
// Dirty means no usable credit, even when a previous check had full coverage.
function nextQuotaSql(high: boolean) {
  const speed = high ? sql`p.high` : sql`NOT p.high`;
  return sql`CASE WHEN EXISTS (SELECT FROM progressive_fast_pass_targets p
    WHERE p.campaign_id = g.campaign_id AND ${speed} AND p.generation_id = g.id AND p.dirty)
    THEN 2 ELSE (
      SELECT greatest(2, p.credited + 1) FROM progressive_fast_pass_targets p
      WHERE p.campaign_id = g.campaign_id AND ${speed} AND NOT p.dirty
        AND p.credited < p.required AND p.generation_id = g.id
      ORDER BY greatest(2, p.credited + 1) LIMIT 1
    ) END`;
}

/**
 * The lowest possible quota is two, including for a one-angle grid. Finding
 * that quota in low FAST is conclusive even if another page is missing.
 *
 * Before advancing, compare exact grid and projection populations per sealed
 * generation. The scope trigger in 0270 proves each page belongs to a grid,
 * with unique (generation_id,target_id), immutable grid and cascading FK via
 * its stage-2 work. Only incomplete inventories need the missing-key lookup.
 * No unit, evidence, work or payload scan participates in this calculation.
 */
export function fastPassFrontierSql(epochId: string): SQL {
  return sql`fast_pass_frontier AS MATERIALIZED (
    WITH probes AS MATERIALIZED (
      SELECT g.id, g.campaign_id, g.epoch_id, low_band.stage AS low_stage, low_band.status AS low_status,
        high_band.stage AS high_stage, ${nextQuotaSql(false)} AS low_next, ${nextQuotaSql(true)} AS high_next
      FROM campaign_fast_pass_policies policy JOIN sim_campaigns campaign ON campaign.id = policy.campaign_id
      JOIN progressive_generations g ON g.campaign_id = policy.campaign_id
        AND g.epoch_id = ${epochId}::uuid AND g.plan_revision_id = campaign.current_plan_revision_id
        AND g.status <> 'cancelled' AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
      LEFT JOIN progressive_generation_cohorts low_band ON low_band.generation_id = g.id AND low_band.cohort = 'low'
      LEFT JOIN progressive_generation_cohorts high_band ON high_band.generation_id = g.id AND high_band.cohort = 'high'
      WHERE policy.policy = 'steady-fast-passes-v1'
    ), inventory AS MATERIALIZED (
      SELECT probes.*, CASE
        WHEN low_next = 2 THEN NULL
        WHEN (SELECT count(*) FROM progressive_fast_pass_targets p WHERE p.generation_id = probes.id)
          = nullif((SELECT count(*) FROM progressive_generation_targets s WHERE s.generation_id = probes.id), 0)
          THEN NULL
        ELSE coalesce((
          SELECT bool_and(coalesce(actual.mach >= 1, false))
          FROM (
            SELECT s.target_id FROM progressive_generation_targets s WHERE s.generation_id = probes.id
              AND NOT EXISTS (SELECT FROM progressive_fast_pass_targets p
                WHERE p.generation_id = s.generation_id AND p.target_id = s.target_id)
            OFFSET 0
          ) missing LEFT JOIN polar_analysis_targets actual ON actual.id = missing.target_id
        ), false)
      END AS missing_high_only
      FROM probes
    ), grid AS (
      SELECT campaign_id, epoch_id,
        min(CASE WHEN missing_high_only IS FALSE OR low_stage = 1 THEN 2 ELSE low_next END) AS low_quota,
        min(CASE WHEN missing_high_only IS TRUE OR high_stage = 1 THEN 2 ELSE high_next END) AS high_quota,
        bool_or(high_stage IS NOT NULL OR high_next IS NOT NULL OR missing_high_only IS TRUE) AS has_high,
        bool_or(CASE WHEN low_stage IS NOT NULL THEN low_stage <> 3 OR low_status <> 'complete'
          WHEN low_next = 2 THEN true ELSE EXISTS (SELECT FROM progressive_fast_pass_targets p
            WHERE p.generation_id = inventory.id AND NOT p.high) END) AS low_incomplete
      FROM inventory GROUP BY campaign_id, epoch_id
    )
    SELECT grid.campaign_id, CASE WHEN barrier.resolved THEN active.quota END AS quota, active.high,
      active.quota IS NULL AND barrier.resolved AS fast_complete
    FROM grid
    CROSS JOIN LATERAL (
      SELECT NOT EXISTS (SELECT FROM progressive_scope_requests request
        WHERE request.campaign_id = grid.campaign_id
          AND (request.requested_version > request.processed_version OR request.error IS NOT NULL)) AS resolved,
        NOT ${progressiveLowPreciseOutstandingSql("grid")} AS low_settled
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

// A recovery plan would normally create a recovery claim. The only exception
// is an explicitly deferred, unclaimed targeted plan in the paid wake pilot.
function steadyFastRecipeSql(deferred?: SQL): SQL {
  return sql`((NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id = unit.id) ${deferred ? sql`OR ${deferred}` : sql``})
    AND CASE unit.recipe #>> '{selection,solver}'
      WHEN 'simpleFoam' THEN NOT (unit.recipe ? 'timeCoordinate')
      WHEN 'rhoSimpleFoam' THEN NOT (unit.recipe ? 'timeCoordinate')
      WHEN 'rhoCentralFoam' THEN unit.recipe->>'timeCoordinate' = 'local_pseudo_time_iterations'
      ELSE false END)`;
}

/** The page is an allow-list for new claims only. Attempts, ownership,
 * deadlines and execution stops remain independently guarded by the caller.
 * Requires fast_pass_frontier and the generation, work and unit aliases. */
export function fastPassAllowsUnitSql(lockPage = false, deferred?: SQL): SQL {
  return sql`(CASE WHEN NOT ${progressiveFastPassPolicySql()} THEN true
    WHEN work.stage = 3 THEN EXISTS (SELECT FROM fast_pass_frontier pass
      JOIN polar_analysis_targets actual ON actual.id = work.target_id
      WHERE pass.campaign_id = generation.campaign_id AND pass.fast_complete
        AND actual.mach >= 0 AND (actual.mach >= 1) = pass.high)
    WHEN work.stage = 2 THEN generation.stage >= 2 AND unit.purpose IN ('initial','adaptive') AND EXISTS (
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
    ) AND NOT ${progressiveCfdBudgetExtensionPendingSql(sql`unit`)} AND ${steadyFastRecipeSql(deferred)}
    ELSE false END)`;
}

function readyPageSql(): SQL {
  return sql`NOT page.dirty AND page.credited >= 0 AND page.credited < page.required
    AND page.high = pass.high AND greatest(2, page.credited + 1) = pass.quota
    AND cardinality(page.ready_ids) BETWEEN 1 AND least(pass.quota, page.required) - page.credited`;
}

/** Stream at most two nominated UUIDs per clean page. Both consumers attach
 * a correlated, single-ID probe so a miss never opens the general queue.
 * A fill goes straight to the unique (generation_id, target_id) entry. */
export function fastPassReadySourceSql(
  sameTarget?: { generationId: string; targetId: string },
  preferredWorkId?: string,
): SQL {
  return sql`FROM fast_pass_frontier pass
    CROSS JOIN LATERAL (
      SELECT page.work_id, page.ready_ids FROM progressive_fast_pass_targets page
      WHERE page.campaign_id = pass.campaign_id AND ${readyPageSql()}
        ${sameTarget ? sql`AND page.generation_id = ${sameTarget.generationId}::uuid
          AND page.target_id = ${sameTarget.targetId}` : sql``}
        ${preferredWorkId ? sql`AND page.work_id = ${preferredWorkId}::uuid` : sql``}
      OFFSET 0
    ) ready
    CROSS JOIN LATERAL unnest(ready.ready_ids) AS nominee(id)`;
}
