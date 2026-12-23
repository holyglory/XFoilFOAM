import { nextEvenFastAngle, PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { sql, type SQL } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import {
  progressiveCfdBoundedNoEvidenceRecoveryAvailableSql,
  progressiveCfdCompletionRetryAvailableSql,
  progressiveCfdMaterialPlanAllowsAttemptSql,
  progressiveCfdOrdinaryAttemptCountSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
} from "./progressive-attempt-budget";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import {
  effectiveProgressiveStageSql,
  progressiveCfdAdmissionSql,
  progressiveLowPreciseOutstandingSql,
  progressiveSpeedAdmissionSql,
  SUBSONIC_THROUGH_PRECISE_POLICY,
} from "./progressive-execution-policy";
import { fastPassAllowsUnitSql, fastPassFrontierSql } from "./progressive-fast-pass-admission";
import { fastRansCreditSql } from "./progressive-fast-rans-credit";
import { paidWakeOfferSql, paidWakeSpentSql } from "./progressive-fast-wake-history";
import { fastWakeOfferSql, fastWakeRecipeSql } from "./progressive-fast-wake";
import { assertProgressiveStorageEvidenceRecoveryHost } from "./progressive-storage-recovery-scope";

const POLICY = "steady-fast-passes-v1";
const PROJECT_PAGE = 256;
const CHECK_PAGE = 32;
const MAX_PAGE_ANGLES = 2048;
// Budget the expensive proof by completed positions, including unverified
// completions and reuse. Two full 26-angle grids still fit in one turn.
const MAX_CREDIT_CANDIDATES = 52;

const PERCENTAGES = [20, 50, 80];

function nearest(angles: number[], target: number) {
  return angles.reduce((best, angle) =>
    Math.abs(angle - target) < Math.abs(best - target) ? angle : best);
}

export function initialEvenFastAnchors(angles: number[]) {
  // Sealed target grids are finite, unique, and in increasing degree order.
  const low = angles[0];
  const span = angles.at(-1)! - low;
  const first = nearest(angles, low + span / 5);
  const rest = angles.filter(angle => angle !== first);
  return {
    angles: rest.length ? [first, nearest(rest, low + span / 2)] : [first],
    reason: POLICY,
  };
}

const settledScope = sql`NOT EXISTS (SELECT FROM progressive_scope_requests request
  WHERE request.campaign_id = generation.campaign_id
    AND (request.requested_version > request.processed_version OR request.error IS NOT NULL))`;

// The planner produces clean pages. Only the claimant can require an existing
// clean page. Retain the exact speed membership and both admission barriers.
const allowedCohort = sql`(${progressiveSpeedAdmissionSql()} AND ${settledScope} AND EXISTS (
    SELECT FROM progressive_generation_cohort_targets member
    WHERE member.generation_id = generation.id AND member.target_id = work.target_id
      AND (member.cohort = 'high') = frontier.high
  ) AND (NOT frontier.high OR NOT ${progressiveLowPreciseOutstandingSql()}))`;

// Both the campaign probe and the locked work query use the same frontier.
// An absent frontier for an adopted campaign is a hold, never legacy fallback.
export function fastPassInitializationSql(epochId: string) {
  const managed = sql`(NOT generation.benchmark_only
    AND generation.retained_benchmark_campaign_id IS NULL
    AND EXISTS (SELECT FROM campaign_fast_pass_policies policy
      WHERE policy.campaign_id = generation.campaign_id AND policy.policy = ${POLICY}))`;
  const eligible = sql`(CASE WHEN ${managed} THEN EXISTS (
    SELECT FROM fast_pass_frontier frontier
    JOIN polar_analysis_targets physical ON physical.id = work.target_id
    JOIN progressive_generation_targets sealed ON sealed.target_id = physical.id
      AND sealed.generation_id = generation.id
    WHERE frontier.campaign_id = generation.campaign_id
      AND physical.mach >= 0 AND (physical.mach >= 1) = frontier.high
      AND ${allowedCohort} AND (
        (work.stage = 2 AND generation.stage >= 2 AND frontier.quota = 2
          AND NOT frontier.fast_complete
          AND physical.mach < ${PROGRESSIVE_COMPUTE_POLICY.densityBasedMachThreshold}
          AND NOT ((sealed.recipes->'fast') ? 'timeCoordinate'))
        OR (work.stage = 3 AND frontier.fast_complete AND ${progressiveCfdAdmissionSql()}
          AND work.stage = ${effectiveProgressiveStageSql()})
      )
  ) ELSE work.stage = ${effectiveProgressiveStageSql()} END)`;
  return { frontier: fastPassFrontierSql(epochId), managed, eligible };
}

const current = (epochId: string, paused = false) => sql`
  FROM campaign_fast_pass_policies policy
  JOIN sim_campaigns campaign ON campaign.id = policy.campaign_id
    AND policy.policy = ${POLICY} AND ${paused ? sql`campaign.status = 'paused'` : sql`campaign.status IN ('active', 'attention')`}
  JOIN progressive_generations generation ON generation.campaign_id = campaign.id
    AND generation.epoch_id = ${epochId}::uuid
    AND generation.plan_revision_id = campaign.current_plan_revision_id
    AND generation.status <> 'cancelled' AND NOT generation.benchmark_only
    AND generation.retained_benchmark_campaign_id IS NULL
  JOIN progressive_work work ON work.generation_id = generation.id AND work.stage = 2`;

const projected = sql`JOIN progressive_fast_pass_targets pass
  ON pass.work_id = work.id AND pass.generation_id = generation.id
    AND pass.campaign_id = campaign.id AND pass.target_id = work.target_id`;

const scoped = sql`JOIN progressive_generation_targets scope
  ON scope.generation_id = generation.id AND scope.target_id = work.target_id`;

// Stage 1 and already closed targets must both be visible to the campaign-wide
// barrier. Do not fetch an evidence payload to establish that a target exists.
async function projectMissing(db: DB, epochId: string) {
  const rows = await db.execute(sql`
    INSERT INTO progressive_fast_pass_targets
      (work_id, campaign_id, generation_id, target_id, high, required)
    SELECT work.id, campaign.id, generation.id, work.target_id,
      target.mach >= 1, cardinality(scope.angles)
    ${current(epochId)}
    ${scoped}
    JOIN polar_analysis_targets target ON target.id = work.target_id
    WHERE target.mach BETWEEN 0 AND ${PROGRESSIVE_COMPUTE_POLICY.maximumMach}
      AND NOT EXISTS (SELECT FROM progressive_fast_pass_targets seen WHERE seen.work_id = work.id)
    LIMIT ${PROJECT_PAGE} FOR UPDATE OF campaign, generation, work SKIP LOCKED
    ON CONFLICT (work_id) DO NOTHING RETURNING work_id
  `);
  return rows.length;
}

// Only effective steady recipes can reserve pending slots. In particular an
// immutable steady initial recipe can have a physical-time recovery plan.
function steady(recipe: SQL): SQL {
  return sql`((${recipe}#>>'{selection,solver}' IN ('simpleFoam','rhoSimpleFoam')
      AND NOT (${recipe} ? 'timeCoordinate'))
    OR (${recipe}#>>'{selection,solver}' = 'rhoCentralFoam'
      AND ${recipe}->>'timeCoordinate' = 'local_pseudo_time_iterations'))`;
}

// This is a supply filter. The ordinary claimant must still revalidate all
// owner, solver capability, history, budget and stop predicates at lease time.
function pendingSlotSql() {
  return sql`((unit.state = 'pending' OR effective.wake) AND unit.lease_token IS NULL
    AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
    AND unit.active_seconds < unit.active_budget_seconds
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension
      WHERE extension.unit_id = unit.id AND extension.state IN ('pending','claimed'))
    AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id = unit.id)
    AND (unit.retry_after IS NULL OR unit.retry_after <= statement_timestamp())
    AND ((effective.wake AND unit.attempts=2)
      OR NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id = unit.id))
    AND ${retryProvenSql()}
    AND ${progressiveCfdMaterialPlanAllowsAttemptSql()}
    AND CASE WHEN unit.attempts = 0 THEN true ELSE unit.attempts < 4 AND (
      (${progressiveCfdOrdinaryRetryHistoryAvailableSql()}
        AND (unit.attempts < 2 OR ${progressiveCfdOrdinaryAttemptCountSql()} < 2
          OR ${progressiveCfdBoundedNoEvidenceRecoveryAvailableSql()}
          OR ${progressiveCfdCompletionRetryAvailableSql()}))
      OR EXISTS (SELECT FROM progressive_publication_recoveries recovery
        WHERE recovery.unit_id = unit.id AND recovery.attempts_before = unit.attempts
          AND unit.active_seconds >= recovery.active_seconds
          AND NOT EXISTS (SELECT FROM progressive_publication_recovery_claims claimed
            WHERE claimed.unit_id = recovery.unit_id))
    ) END)`;
}

interface Target {
  work_id: string;
  required: number;
  credited: number;
  ready_ids: string[];
  dirty: boolean;
  quota: number | null;
  candidates: number;
}

interface RotatingTarget extends Target {
  active_band: boolean;
  overdue: boolean;
}

const atFrontier = sql`generation.stage >= 2
  AND work.state = 'pending' AND NOT frontier.fast_complete
  AND frontier.high = pass.high AND frontier.quota = greatest(2, pass.credited + 1)
  AND pass.credited < pass.required`;

async function targetsToCheck(db: DB, epochId: string) {
  // Keep the page search on scalar projection fields. Recheck the full
  // existing admission barriers for the selected targets before supply.
  const frontier = sql`(generation.status = 'active' AND ${atFrontier})`;
  const rows = await db.execute<RotatingTarget & Record<string, unknown>>(sql`
    WITH ${fastPassFrontierSql(epochId)}, locked_page AS MATERIALIZED (
    SELECT pass.work_id, pass.required, pass.credited, to_jsonb(pass.ready_ids) AS ready_ids, pass.dirty,
      pass.checked_at, (pass.checked_at < statement_timestamp() - interval '30 seconds') IS TRUE AS overdue,
      (frontier.high = pass.high AND generation.stage >= 2 AND (pass.dirty OR ${frontier})) IS TRUE AS active_band,
      CASE WHEN ${frontier} AND ${allowedCohort} THEN least(pass.required, frontier.quota) END AS quota
    ${current(epochId)}
    ${projected}
    LEFT JOIN fast_pass_frontier frontier ON frontier.campaign_id = campaign.id
    WHERE pass.dirty OR pass.checked_at IS NULL
      OR (cardinality(pass.ready_ids) > 0 AND ${frontier} IS NOT TRUE)
      OR pass.checked_at < statement_timestamp() - interval '10 minutes'
      OR (${frontier} AND ${settledScope}
        AND cardinality(pass.ready_ids) + pass.credited < least(pass.required, frontier.quota)
        AND EXISTS (SELECT FROM progressive_cfd_units base
          WHERE base.work_id = work.id AND base.purpose = 'initial' AND ${steady(sql`base.recipe`)})
        AND (EXISTS (SELECT FROM progressive_cfd_units waiting
          WHERE waiting.work_id = work.id AND waiting.state = 'pending'
            AND NOT (waiting.id = ANY(pass.ready_ids))
            AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id = waiting.id)
            AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id = waiting.id)
            AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension
              WHERE extension.unit_id = waiting.id AND extension.state IN ('pending','claimed'))
            AND (waiting.retry_after IS NULL OR waiting.retry_after <= statement_timestamp())
            AND (waiting.attempts = 0 OR waiting.active_seconds = 0 OR waiting.retry_after > pass.checked_at
              OR pass.checked_at < statement_timestamp() - interval '30 seconds'))
          OR ((SELECT count(*) FROM progressive_cfd_units taken WHERE taken.work_id = work.id) < pass.required
            AND NOT EXISTS (SELECT FROM progressive_cfd_units live
              WHERE live.work_id = work.id AND live.state = 'leased'))))
    -- A newly dirty inactive cohort must not bury supply at the current
    -- frontier. Rotate rechecks by age even if the same targets keep changing.
    ORDER BY active_band DESC, pass.checked_at NULLS FIRST, pass.work_id
    LIMIT ${CHECK_PAGE + 1} FOR UPDATE OF campaign, generation, work, pass SKIP LOCKED
    )
    SELECT p.*, (SELECT count(*)::int FROM progressive_cfd_units done
      WHERE done.work_id = p.work_id AND done.state = 'complete') AS candidates
    FROM locked_page p ORDER BY active_band DESC, checked_at NULLS FIRST, work_id
  `);
  // Count with the complete-unit index only after the bounded lock probe.
  // A large first grid is indivisible for publication, but not for proof reads.
  let angles = 0;
  let candidates = 0;
  const page: RotatingTarget[] = [];
  for (const row of rows) {
    if (page.length && (page.length === CHECK_PAGE || angles + row.required > MAX_PAGE_ANGLES
      || candidates + row.candidates > MAX_CREDIT_CANDIDATES)) break;
    page.push(row);
    angles += row.required;
    candidates += row.candidates;
  }
  const remaining = rows.slice(page.length);
  return { page, more: remaining.length > 0, dirtyAhead: remaining.some(row => row.active_band && row.dirty) };
}

interface Position {
  id: string;
  angle: number;
  ordinal: number;
  complete: boolean;
  credited: boolean;
  leased: boolean;
  pending: boolean;
  fresh: boolean;
  wake: boolean;
  held: boolean;
}

interface Grid {
  work_id: string;
  angles: number[];
  template_id: string | null;
  unit_count: number;
  positions: Position[];
  last_decision: number | null;
  upperMiss?: boolean;
}

// Compare numerical inputs, not labels, recovery reasons or new recipe IDs.
// A later zero-start must not hide an earlier execution of this same recipe.
function retryProvenSql() {
  return sql`NOT EXISTS (
    SELECT FROM progressive_cfd_attempts prior
    LEFT JOIN progressive_cfd_execution_recipes executed ON executed.id = prior.execution_recipe_id
    LEFT JOIN sim_jobs job ON job.id = prior.sim_job_id
    LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = prior.sim_job_id
      AND stopped.engine_job_id = job.engine_job_id AND stopped.epoch_id = generation.epoch_id
    WHERE prior.unit_id = unit.id AND (
      prior.outcome = 'running' OR prior.finished_at IS NULL
      OR (prior.sim_job_id IS NOT NULL AND stopped.sim_job_id IS NULL)
      OR NOT ((
        prior.active_seconds = 0 AND NOT EXISTS (
          SELECT FROM progressive_cfd_evidence evidence WHERE evidence.attempt_token = prior.token)
        AND ((prior.sim_job_id IS NULL AND prior.execution_recipe_id IS NULL
            AND prior.outcome = 'expired' AND prior.error = 'unbound claim expired before engine submission')
          OR (prior.outcome = 'cancelled' AND job.status = 'cancelled' AND job.engine_state = 'cancelled'
            AND stopped.proof->>'ownership_basis' = 'never_started_cancellation_fence'))
      ) IS TRUE OR (
        stopped.sim_job_id IS NOT NULL AND executed.source_revision_id = scope.revision_id
        AND executed.execution_revision_id = job.simulation_preset_revision_id
        AND (executed.recipe->'mesh' <> effective.recipe->'mesh'
          OR executed.recipe->'solver' <> effective.recipe->'solver')
      ) IS TRUE)
    )
  )`;
}

// Recheck only the locked page. Do not copy solver evidence, reports or full
// execution recipes to JavaScript. Never reconcile a partially locked grid.
async function readGrids(db: DB, page: Target[]) {
  const grids = await db.execute<Grid & Record<string, unknown>>(sql`
    SELECT work.id AS work_id, to_jsonb(scope.angles) AS angles, template.id AS template_id,
      (SELECT count(*)::int FROM progressive_cfd_units all_units
        WHERE all_units.work_id = work.id) AS unit_count,
      (SELECT max(ordinal) FROM progressive_cfd_stage_decisions decision
        WHERE decision.work_id = work.id) AS last_decision,
      coalesce((
        SELECT jsonb_agg(jsonb_build_object(
          'id', unit.id, 'angle', unit.aoa_deg, 'ordinal', unit.ordinal,
          'complete', unit.state = 'complete', 'credited', false,
          'held', unit.state = 'gap' AND unit.attempts > 0 AND unit.active_seconds > 0,
          'leased', unit.state = 'leased' AND ${steady(sql`effective.recipe`)},
          'fresh', unit.attempts = 0 AND unit.active_seconds = 0,
          'wake', effective.wake,
          'pending', CASE WHEN (unit.state = 'pending' OR effective.wake) AND ${steady(sql`effective.recipe`)}
            THEN ${pendingSlotSql()} ELSE false END
        ) ORDER BY unit.ordinal)
        FROM (SELECT * FROM progressive_cfd_units locked WHERE locked.work_id = work.id
          FOR SHARE OF locked SKIP LOCKED) unit
        CROSS JOIN LATERAL (SELECT CASE WHEN unit.attempts=1 AND unit.state IN ('pending','gap')
          THEN ${fastWakeOfferSql()} IS TRUE WHEN unit.attempts=2 THEN ${paidWakeOfferSql()}
          ELSE false END AS wake OFFSET 0) pilot
        CROSS JOIN LATERAL (SELECT pilot.wake, CASE WHEN pilot.wake OR
          (unit.state='leased' AND unit.attempts=3 AND ${paidWakeSpentSql(sql`unit.id`,sql`unit.lease_token`)})
          THEN ${fastWakeRecipeSql(sql`unit.recipe`)}
          WHEN unit.state IN ('pending','leased')
          THEN ${progressiveCfdUnitRecipeSql()} END AS recipe OFFSET 0) effective
      ), '[]'::jsonb) AS positions
    FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
    ${scoped}
    LEFT JOIN LATERAL (
      SELECT base.id FROM progressive_cfd_units base
      WHERE base.work_id = work.id AND base.purpose = 'initial' AND ${steady(sql`base.recipe`)}
        AND base.recipe - 'selection' - 'turbulentPrandtl' = scope.recipes->'fast'
        AND base.active_budget_seconds = ${PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds}
        AND base.policy_version = ${PROGRESSIVE_COMPUTE_POLICY.version}
        AND NOT EXISTS (SELECT FROM progressive_cfd_units sibling
          WHERE sibling.work_id = work.id AND sibling.purpose = 'initial'
            AND (sibling.recipe, sibling.policy_version, sibling.active_budget_seconds)
              IS DISTINCT FROM (base.recipe, base.policy_version, base.active_budget_seconds))
      ORDER BY base.ordinal LIMIT 1
    ) template ON true
    WHERE work.id IN (${sql.join(page.map(p => sql`${p.work_id}::uuid`), sql`,`)})
  `);
  // The full witness already requires a complete unit. Keep it out of the
  // metadata query entirely for empty grids, pending anchors and held gaps.
  const locked = grids.filter(grid => grid.unit_count === grid.positions.length);
  const candidates = locked.flatMap(grid => grid.positions.filter(position => position.complete));
  if (!candidates.length) return locked;

  // Constrain join search only for the exact witness, after locking the page
  // and all its units. Save the caller's values before changing either one.
  // A failure rolls back the enclosing transaction (or nested savepoint),
  // including SET LOCAL. Do not mask an aborted statement with another query.
  const [prior] = await db.execute(sql`
    WITH saved AS MATERIALIZED (SELECT current_setting('join_collapse_limit') AS joins,
      current_setting('from_collapse_limit') AS sources)
    SELECT saved.*, set_config('join_collapse_limit','1',true) AS local_joins,
      set_config('from_collapse_limit','1',true) AS local_sources FROM saved
  `);
  for (let offset = 0; offset < candidates.length; offset += MAX_CREDIT_CANDIDATES) {
    const chunk = candidates.slice(offset, offset + MAX_CREDIT_CANDIDATES);
    const verified = await db.execute<{ id: string; credited: boolean }>(sql`
      SELECT unit.id, (${fastRansCreditSql()}) IS TRUE AS credited
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      WHERE unit.id = ANY(${sql.param(chunk.map(position => position.id))}::uuid[]) AND unit.state = 'complete'
    `);
    const credits = new Map(verified.map(row => [row.id, row.credited]));
    for (const position of chunk) {
      const credited = credits.get(position.id);
      if (credited === undefined) throw new Error("Missing locked FAST pass position");
      position.credited = credited;
    }
  }
  await identifyUpperMisses(db, locked, page);
  await db.execute(sql`SELECT set_config('join_collapse_limit',${prior.joins},true),
    set_config('from_collapse_limit',${prior.sources},true)`);
  return locked;
}

// Keep exactly the selector's degree arithmetic, including floating-point
// boundary values. A separately added cutoff can round to another third.
function fastPassThird(grid: number[], angle: number) {
  const offset = angle - grid[0], span = grid.at(-1)! - grid[0];
  return offset < span / 3 ? 0 : offset < 2 * span / 3 ? 1 : 2;
}

// Only inspect gaps on a locked grid with a proven pair. A reservation, lost
// lease, material error or old attempt must not change the angle priority.
async function identifyUpperMisses(db: DB, grids: Grid[], page: Target[]) {
  const passes = new Map(page.map(pass => [pass.work_id, pass]));
  const held = new Map<string, Grid>();
  for (const grid of grids) {
    const pass = passes.get(grid.work_id)!;
    const { occupied, canAdd } = reserveTarget(pass, grid);
    if (!canAdd || grid.positions.filter(p => p.credited).length < 2 ||
        occupied.some(angle => fastPassThird(grid.angles, angle) === 2)) continue;
    // Outside the current quota, beside a reserved fresh/wake position, or
    // after lower-range exhaustion this proof cannot affect the next choice.
    const unavailable = new Set(grid.positions.map(p => p.angle));
    if (!grid.angles.some(angle => fastPassThird(grid.angles, angle) !== 2 &&
        !unavailable.has(angle) && !occupied.includes(angle))) continue;
    const next = nextFastPassAngle(grid.angles, occupied, unavailable);
    if (next === null || fastPassThird(grid.angles, next) !== 2) continue;
    for (const p of grid.positions) {
      if (p.held && fastPassThird(grid.angles, p.angle) === 2) held.set(p.id, grid);
    }
  }
  const ids = [...held.keys()];
  for (let offset = 0; offset < ids.length; offset += MAX_CREDIT_CANDIDATES) {
    const chunk = ids.slice(offset, offset + MAX_CREDIT_CANDIDATES);
    const misses = await db.execute<{ id: string }>(sql`
      WITH held_attempts AS MATERIALIZED (
        -- Freeze only the bounded reference shortlist. Otherwise a cheaper
        -- tiny recipe/source join can repeat these probes once per grid.
        SELECT unit.id,unit.work_id,unit.aoa_deg,attempt.token,attempt.execution_recipe_id,attempt.sim_job_id
        FROM progressive_cfd_units unit JOIN LATERAL (
          SELECT a.token,a.execution_recipe_id,a.sim_job_id,a.outcome,a.finished_at,a.active_seconds
          FROM progressive_cfd_attempts a WHERE a.unit_id = unit.id
          ORDER BY a.started_at DESC, a.token DESC LIMIT 1
        ) attempt ON attempt.outcome = 'failed' AND attempt.finished_at IS NOT NULL AND attempt.active_seconds > 0
        WHERE unit.id = ANY(${sql.param(chunk)}::uuid[]) AND unit.state = 'gap'
          AND unit.lease_token IS NULL AND unit.lease_until IS NULL AND unit.lease_owner IS NULL
      )
      SELECT /* FAST held upper miss: exact stopped attempt */ unit.id FROM held_attempts unit
      JOIN progressive_work work ON work.id = unit.work_id AND work.stage = 2
      JOIN progressive_generations generation ON generation.id = work.generation_id
      ${scoped}
      JOIN polar_analysis_targets target ON target.id = work.target_id
      JOIN progressive_cfd_execution_recipes executed ON executed.id = unit.execution_recipe_id
        AND executed.source_revision_id = scope.revision_id AND ${steady(sql`executed.recipe`)}
      JOIN sim_jobs job ON job.id = unit.sim_job_id
        AND job.simulation_preset_revision_id = executed.execution_revision_id
        AND job.campaign_id = generation.campaign_id AND job.airfoil_id = target.airfoil_id
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = job.id
        AND stopped.engine_job_id = job.engine_job_id AND stopped.epoch_id = generation.epoch_id
      JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = unit.token
      JOIN result_attempts raw ON raw.id = receipt.result_attempt_id AND raw.sim_job_id = job.id
        AND raw.engine_job_id = job.engine_job_id AND raw.simulation_preset_revision_id = executed.execution_revision_id
        AND raw.airfoil_id = job.airfoil_id AND job.bc_ids @> jsonb_build_array(raw.bc_id)
        AND raw.aoa_deg = unit.aoa_deg AND raw.regime = 'rans'
      LEFT JOIN result_classifications verdict ON verdict.result_attempt_id = raw.id
        AND verdict.airfoil_id = raw.airfoil_id AND verdict.simulation_preset_revision_id = raw.simulation_preset_revision_id
        AND verdict.aoa_deg = raw.aoa_deg AND verdict.superseded_by_result_id IS NULL
      WHERE raw.status IN ('done','failed') AND NOT raw.unsteady
        AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
        AND (job.engine_state IS NULL OR job.engine_state IN ('completed','failed','cancelled'))
        AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at IS NOT NULL)
        AND (job.ingest_lease_expires_at IS NULL OR job.ingest_lease_expires_at <= statement_timestamp())
        AND stopped.proof @> jsonb_build_object('version',1,'job_id',job.engine_job_id,'execution_stopped',true,
          'producer_stopped',true,'namespace_verified',true,'error',NULL)
        AND stopped.proof->'remaining' = '[]'::jsonb AND stopped.proof->>'fence' IN ('terminal_result','cancel_marker')
        AND coalesce(stopped.proof->>'ownership_basis','recorded_execution_namespace') = 'recorded_execution_namespace'
        AND ((raw.evidence_payload->>'failure_disposition' = 'hard_solver' AND NOT raw.valid_for_polar
            AND NOT EXISTS (SELECT FROM result_classifications accepted WHERE accepted.result_attempt_id = raw.id AND accepted.state = 'accepted'))
          OR (verdict.state = 'needs_urans' AND coalesce(raw.evidence_payload->>'failure_disposition', 'none') = 'none'))
    `);
    for (const miss of misses) held.get(miss.id)!.upperMiss = true;
  }
}

// Keep the full physical range when a failed endpoint drops out of the
// candidates. Failed positions never act as measurements or consume a slot.
export function nextFastPassAngle(
  grid: number[], occupied: number[], unavailable: ReadonlySet<number>,
  upperMiss = false,
): number | null {
  const anchors = new Set(occupied);
  const available = grid.filter(angle => !unavailable.has(angle) && !anchors.has(angle));
  if (!available.length) return null;
  const low = grid[0];
  const span = grid.at(-1)! - low;
  const third = (angle: number) => fastPassThird(grid, angle);
  const covered = new Set<number>(occupied.map(third));
  const distance = (angle: number) => occupied.reduce(
    (gap, anchor) => Math.min(gap, Math.abs(anchor - angle)), Infinity);
  let best: number | null = null;
  if (covered.size < 3) {
    // Prefer a different neighborhood after a failed interior trial. When a
    // third is sparse, its last remaining neighbor is still a valid choice.
    const neighbors = new Set<number>();
    for (let i = 0; i < grid.length; i++) {
      if (!unavailable.has(grid[i]) || anchors.has(grid[i])) continue;
      if (i) neighbors.add(grid[i - 1]);
      if (i + 1 < grid.length) neighbors.add(grid[i + 1]);
    }
    for (const [index, percent] of PERCENTAGES.entries()) {
      if (covered.has(index)) continue;
      const options = available.filter(angle => third(angle) === index);
      if (!options.length) continue;
      const separated = options.filter(angle => !neighbors.has(angle));
      const candidate = nearest(separated.length ? separated : options, low + span * percent / 100);
      // Fill the initial pair in low, center, then upper priority even on
      // adopted grids. Only later passes maximize distance between thirds.
      if (anchors.size < 2) return candidate;
      if (best === null || distance(candidate) > distance(best)) best = candidate;
    }
    if (best !== null) {
      if (!upperMiss || third(best) !== 2 || anchors.size < 2) return best;
      // After a high-angle miss, spread new probes across the rest of the
      // polar. Keep one upper probe per four further positions after the
      // initial three. Exhaustion always returns to the original selector.
      const seen = new Set([...unavailable, ...anchors]);
      const high = [...seen].filter(angle => third(angle) === 2).length;
      if (high === 0) return best;
      if (anchors.size > 2 && 4 * high < seen.size - 3) return best;
      const middle = low + span / 2;
      let widest = -1;
      for (const candidate of available) {
        if (third(candidate) === 2) continue;
        // Failed positions only measure where we already spent effort.
        // Only actual anchors define the unsupported span in the tie break.
        let gap = Infinity;
        for (const tried of seen) gap = Math.min(gap, Math.abs(tried - candidate));
        if (gap > widest || (gap === widest && (distance(candidate) > distance(best) ||
            (distance(candidate) === distance(best) && Math.abs(candidate - middle) < Math.abs(best - middle))))) {
          widest = gap;
          best = candidate;
        }
      }
      return best;
    }
  }

  // On the occupied interval the core selector computes the farthest interior
  // point. Outside it only the lowest and highest unused angles can win.
  if (!occupied.length) return available[0];
  const first = Math.min(...occupied);
  const last = Math.max(...occupied);
  const inside = grid.filter(angle => angle >= first && angle <= last
    && (anchors.has(angle) || !unavailable.has(angle)));
  best = nextEvenFastAngle(inside, occupied);
  for (const angle of [available[0], available.at(-1)!]) {
    if (angle >= first && angle <= last) continue;
    if (best === null || distance(angle) > distance(best)) best = angle;
  }
  return best;
}

interface Addition {
  work_id: string;
  template_id: string;
  angle: number;
  ordinal: number;
}

// Reuse the planner's exact reservations before reading any held-miss proof.
// A pending fresh position and an offered wake both own their original slot.
function reserveTarget(pass: Target, grid: Grid) {
  const occupied = grid.positions.filter(p => p.credited || p.leased).map(p => p.angle);
  const credited = grid.positions.filter(p => p.credited).length;
  const ready: string[] = [];
  const projection = { work_id: grid.work_id, credited, ready_ids: ready };
  const pending = grid.positions.filter(p => p.pending && !p.credited);
  const reserved = () => ({ projection, occupied, pending, canAdd: pass.quota !== null && occupied.length < pass.quota });
  // If the fresh proof changes the next quota, let the campaign frontier
  // recompute it before creating or offering work in the new pass.
  if (pass.quota !== Math.min(pass.required, Math.max(2, credited + 1))
    || !grid.template_id || occupied.length >= pass.quota) return { ...reserved(), canAdd: false };
  for (const unit of pending) {
    if (!unit.fresh) continue;
    ready.push(unit.id);
    occupied.push(unit.angle);
    if (occupied.length >= pass.quota) return reserved();
  }
  // Never displace a waiting fresh position. Reserve at most one remaining
  // vacancy before creating further adaptive angles, otherwise a reviewed
  // repair on a long grid could never be tried until the last pass.
  const wake = pending.find(unit => unit.wake);
  if (wake) {
    ready.push(wake.id);
    occupied.push(wake.angle);
  }
  return reserved();
}

function planTarget(pass: Target, grid: Grid, additions: Addition[]) {
  const requested = new Set(grid.angles);
  if (pass.required !== requested.size || grid.positions.some(p => !requested.has(p.angle)))
    throw new Error("FAST pass projection differs from the sealed requested grid");
  const { projection, occupied, pending, canAdd } = reserveTarget(pass, grid);
  const quota = pass.quota, templateId = grid.template_id;
  if (!canAdd || quota === null || templateId === null) return projection;
  const ready = projection.ready_ids;
  const unavailable = new Set(grid.positions.map(p => p.angle));
  let ordinal = Math.max(grid.last_decision ?? -1, grid.positions.at(-1)?.ordinal ?? -1);
  while (occupied.length < quota) {
    const angle = nextFastPassAngle(grid.angles, occupied, unavailable, grid.upperMiss);
    if (angle === null) break;
    additions.push({ work_id: grid.work_id, template_id: templateId, angle, ordinal: ++ordinal });
    occupied.push(angle);
  }
  // Existing legitimate steady retries may fill a remaining vacancy. Never
  // manufacture a second unit or reset the allocation at an attempted angle.
  for (const unit of pending) {
    if (occupied.length >= quota) break;
    if (!unit.fresh && !unit.wake) {
      ready.push(unit.id);
      occupied.push(unit.angle);
    }
  }
  return projection;
}

async function preparePage<T extends Target>(db: DB, selected: T[]) {
  const grids = new Map((await readGrids(db, selected)).map(row => [row.work_id, row]));
  const page = selected.filter(pass => grids.has(pass.work_id));
  const additions: Addition[] = [];
  const plans = page.map(pass => planTarget(pass, grids.get(pass.work_id)!, additions));
  return { page, grids, additions, plans };
}

async function publishPage(db: DB, { plans, additions }: Awaited<ReturnType<typeof preparePage>>) {
  if (additions.length) {
    const inserted = await db.execute(sql`
      INSERT INTO progressive_cfd_units
        (work_id, aoa_deg, ordinal, purpose, recipe, reason, active_budget_seconds, policy_version)
      SELECT request.work_id, request.angle, request.ordinal, 'adaptive', base.recipe,
        ${POLICY}, base.active_budget_seconds, base.policy_version
      FROM jsonb_to_recordset(${JSON.stringify(additions)}::jsonb)
        AS request(work_id uuid, template_id uuid, angle double precision, ordinal int)
      JOIN progressive_cfd_units base ON base.id = request.template_id
        AND base.work_id = request.work_id AND base.purpose = 'initial'
      ORDER BY request.work_id, request.ordinal
      RETURNING id, work_id
    `);
    if (inserted.length !== additions.length) throw new Error("Missing FAST pass recipe");
    for (const unit of inserted)
      plans.find(plan => plan.work_id === unit.work_id)!.ready_ids.push(String(unit.id));
  }
  // The added units are fresh pending rows with the same locked base recipe.
  // Their INSERT may have invalidated this page. Publish ready IDs last, in
  // the same transaction, after all unit and proof reads and inserts.
  const updated = await db.execute(sql`
    UPDATE progressive_fast_pass_targets pass
    SET dirty = false, credited = plan.credited, ready_ids = plan.ready_ids,
        checked_at = statement_timestamp()
    FROM jsonb_to_recordset(${JSON.stringify(plans)}::jsonb)
      AS plan(work_id uuid, credited int, ready_ids uuid[])
    WHERE pass.work_id = plan.work_id RETURNING pass.work_id
  `);
  if (updated.length !== plans.length) throw new Error("Missing FAST pass projection");
}

async function refreshPage(db: DB, epochId: string): Promise<number> {
  const { page: selected, more, dirtyAhead } = await targetsToCheck(db, epochId);
  if (!selected.length) return 0;
  const prepared = await preparePage(db, selected);
  const { page, additions, plans } = prepared;
  if (!page.length) return 0;
  await publishPage(db, prepared);
  const changed = additions.length + plans.filter((plan, index) => {
    const prior = page[index];
    return prior.dirty || prior.credited !== plan.credited ||
      prior.ready_ids.length !== plan.ready_ids.length ||
      prior.ready_ids.some((id, i) => id !== plan.ready_ids[i]);
  }).length;
  // An unchanged prefix may hide a runnable target beyond the proof budget.
  // Continue if dirty active work is waiting or this turn retired overdue
  // checks. Freshly inspected but unfillable targets cannot self-schedule.
  return changed || (dirtyAhead || (more && page.some(pass => pass.overdue)) ? 1 : 0);
}

async function plannerLimits(connection: DB) {
  const settings = await connection.execute(sql`
    SELECT name, current_setting(name) AS value, setting FROM pg_settings
    WHERE name IN ('lock_timeout','statement_timeout','jit')
  `);
  const cap = (name: string, maximum: number) =>
    Math.min(maximum, Number(settings.find(row => row.name === name)!.setting) || maximum) + "ms";
  await connection.execute(sql`SELECT set_config('jit','off',true),
    set_config('lock_timeout',${cap("lock_timeout", 50)},true),
    set_config('statement_timeout',${cap("statement_timeout", 2000)},true)`);
  // Nested transactions may commit a savepoint. Restore successful calls too.
  return () => connection.execute(sql`SELECT ${sql.join(settings.map(row =>
    sql`set_config(${row.name},${row.value},true)`), sql`,`)}`);
}

export async function refreshFastPassTargets(db: DB, epochId: string): Promise<number> {
  try {
    return await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      if (!(await tryProgressiveAdmissionLock(connection))) return 0;
      const [epoch] = await connection.execute(sql`
        SELECT id FROM calculation_epochs WHERE current AND id = ${epochId}::uuid
          AND EXISTS (SELECT FROM campaign_fast_pass_policies policy
            JOIN sim_campaigns campaign ON campaign.id = policy.campaign_id
            WHERE policy.policy = ${POLICY} AND campaign.status IN ('active', 'attention'))
        FOR SHARE SKIP LOCKED
      `);
      if (!epoch) return 0;
      const restore = await plannerLimits(connection);
      const refreshed = await refreshPage(connection, epochId);
      // Other transactions cannot invalidate a projection that is still
      // invisible to them. Commit new rows dirty, then lock and verify them
      // on a later turn in a fresh READ COMMITTED statement.
      const projectedCount = await projectMissing(connection, epochId);
      await restore();
      return refreshed + projectedCount;
    });
  } catch (error) {
    const failure = error as { code?: string; cause?: { code?: string } };
    if ((failure.code ?? failure.cause?.code) === "55P03") return 0;
    throw error;
  }
}

export interface PausedFastPassScope {
  campaignId: string;
  epochId: string;
  generationId: string;
  planRevisionId: string;
  scopeSignature: string;
  workIds: readonly string[];
  expiresAt: string;
}

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA256 = /^[a-f0-9]{64}$/;

export function validatePausedFastPassScope(input: PausedFastPassScope): PausedFastPassScope {
  if (Object.keys(input).sort().join() !== "campaignId,epochId,expiresAt,generationId,planRevisionId,scopeSignature,workIds" ||
      !Array.isArray(input.workIds) || !input.workIds.length || input.workIds.length > 8 ||
      new Set(input.workIds).size !== input.workIds.length ||
      ![input.campaignId, input.epochId, input.generationId, input.planRevisionId, ...input.workIds]
        .every(id => typeof id === "string" && UUID.test(id)) ||
      typeof input.scopeSignature !== "string" || !SHA256.test(input.scopeSignature) ||
      typeof input.expiresAt !== "string" || !Number.isFinite(Date.parse(input.expiresAt)) ||
      new Date(input.expiresAt).toISOString() !== input.expiresAt)
    throw Error("Exact paused FAST scope and 1–8 distinct work IDs required");
  return { ...input, workIds: [...input.workIds] };
}

// No sweep, initialization or fallback. A missing, locked or ineligible member
// refuses the whole list. Only already adopted dirty low pages can be refreshed.
async function pausedTargets(tx: DB, s: PausedFastPassScope) {
  await assertProgressiveStorageEvidenceRecoveryHost(tx);
  const [epoch] = await tx.execute(sql`SELECT id FROM calculation_epochs
    WHERE current AND id = ${s.epochId}::uuid FOR SHARE NOWAIT`);
  if (!epoch || !await tryProgressiveAdmissionLock(tx)) throw Error("Obsolete epoch or busy FAST admission");
  const [owner] = await tx.execute(sql`
    SELECT concat_ws('/', c.xmin, c.ctid, g.xmin, g.ctid, p.xmin, e.xmin) AS version
    FROM sim_campaigns c JOIN progressive_generations g ON g.campaign_id = c.id
    JOIN campaign_fast_pass_policies p ON p.campaign_id = c.id AND p.policy = ${POLICY}
    JOIN campaign_progressive_execution_policies e ON e.campaign_id = c.id
      AND e.policy = ${SUBSONIC_THROUGH_PRECISE_POLICY}
    WHERE c.id = ${s.campaignId}::uuid AND c.status = 'paused'
      AND c.current_plan_revision_id = ${s.planRevisionId}::uuid
      AND g.id = ${s.generationId}::uuid AND g.epoch_id = ${s.epochId}::uuid
      AND g.plan_revision_id = c.current_plan_revision_id AND g.scope_signature = ${s.scopeSignature}
      AND g.status = 'active' AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
      AND ${s.expiresAt}::timestamptz > clock_timestamp()
      AND ${s.expiresAt}::timestamptz <= clock_timestamp() + interval '10 minutes'
    FOR UPDATE OF c, g NOWAIT FOR SHARE OF p, e NOWAIT`);
  if (!owner) throw Error("Current paused FAST scope and fresh expiry required");
  const [request] = await tx.execute(sql`SELECT requested_version, processed_version, error
    FROM progressive_scope_requests WHERE campaign_id = ${s.campaignId}::uuid FOR SHARE NOWAIT`);
  if (request && (request.error !== null || request.requested_version !== request.processed_version))
    throw Error("Unresolved FAST scope request");

  const rows = await tx.execute<Target & Record<string, unknown> & {
    target_id: string; revision_id: string; version: string;
  }>(sql`
    WITH ${fastPassFrontierSql(s.epochId)}
    SELECT pass.work_id, pass.target_id, pass.required, pass.credited, pass.dirty,
      to_jsonb(pass.ready_ids) AS ready_ids, least(pass.required, frontier.quota) AS quota,
      scope.revision_id, concat_ws('/', work.xmin, work.ctid, pass.xmin, pass.ctid, scope.xmin) AS version,
      (SELECT count(*)::int FROM progressive_cfd_units u
        WHERE u.work_id = work.id AND u.state = 'complete') AS candidates
    ${current(s.epochId, true)}
    ${projected}
    ${scoped}
    JOIN fast_pass_frontier frontier ON frontier.campaign_id = campaign.id
    JOIN polar_analysis_targets physical ON physical.id = work.target_id
    WHERE campaign.id = ${s.campaignId}::uuid AND generation.id = ${s.generationId}::uuid
      AND work.id = ANY(${sql.param(s.workIds)}::uuid[]) AND pass.dirty AND NOT pass.high
      AND physical.mach >= 0 AND physical.mach < 1 AND pass.required = cardinality(scope.angles)
      AND work.lease_token IS NULL AND work.lease_owner IS NULL AND work.lease_until IS NULL
      AND ${atFrontier} AND ${allowedCohort}
    ORDER BY work.id FOR UPDATE OF work, pass NOWAIT FOR SHARE OF scope, physical NOWAIT`);
  if (rows.length !== s.workIds.length ||
      rows.reduce((n, p) => n + p.required, 0) > MAX_PAGE_ANGLES ||
      rows.reduce((n, p) => n + p.candidates, 0) > MAX_CREDIT_CANDIDATES)
    throw Error("Exact dirty low FAST pages within one proof budget required");
  return {
    version: [owner.version, request?.requested_version ?? null],
    selected: s.workIds.map(id => rows.find(p => p.work_id === id)!),
  };
}

async function pausedRefresh(db: DB, scope: PausedFastPassScope, approval?: string) {
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    const restore = await plannerLimits(tx);
    const { selected, version } = await pausedTargets(tx, scope);
    const prepared = await preparePage(tx, selected);
    if (prepared.page.length !== selected.length) throw Error("Incomplete locked FAST grid");
    const units = await tx.execute(sql`
      SELECT id, work_id, recipe, concat_ws('/', xmin, ctid) AS version,
        state = 'leased' OR lease_token IS NOT NULL OR lease_owner IS NOT NULL OR lease_until IS NOT NULL AS busy
      FROM progressive_cfd_units WHERE work_id = ANY(${sql.param(scope.workIds)}::uuid[]) ORDER BY id`);
    const targets = selected.map((pass, index) => {
      const grid = prepared.grids.get(pass.work_id)!;
      const source = units.filter(u => u.work_id === pass.work_id);
      if (!grid.template_id || source.length !== grid.positions.length || source.some(u => u.busy))
        throw Error("Unleased FAST grid with exact initial template required");
      const plan = prepared.plans[index];
      const recipeId = (id: string) => analysisContentHash({
        sourceRevisionId: pass.revision_id, recipe: source.find(u => u.id === id)!.recipe,
      });
      const nominations = [
        ...plan.ready_ids.map(id => ({
          unitId: id as string | null, alpha: grid.positions.find(p => p.id === id)!.angle,
          originalRecipeId: recipeId(id),
        })),
        ...prepared.additions.filter(a => a.work_id === pass.work_id).map(a => ({
          unitId: null, alpha: a.angle, originalRecipeId: recipeId(a.template_id),
        })),
      ];
      return {
        workId: pass.work_id, targetId: pass.target_id, sourceRevisionId: pass.revision_id,
        required: pass.required, quota: pass.quota, credited: plan.credited, nominations,
        sourceSha256: analysisContentHash({ version, pass, grid, source }),
      };
    });
    const review = { operation: "paused-fast-pass-refresh-v1", scope, targets };
    const reviewSha256 = analysisContentHash(review);
    if (approval !== undefined && approval !== reviewSha256) throw Error("Paused FAST review changed");
    const fresh = async () => {
      const [row] = await tx.execute(sql`SELECT 1 WHERE clock_timestamp() < ${scope.expiresAt}::timestamptz`);
      if (!row) throw Error("Paused FAST review expired");
    };
    await fresh();
    if (approval === undefined) {
      await restore();
      return { applied: false as const, review, reviewSha256 };
    }
    await publishPage(tx, prepared);
    // Resolve every generated UUID from actual clean membership. Never predict
    // UUIDs, rely on INSERT order, or substitute a template for an angle.
    const ready = await tx.execute(sql`
      WITH ${fastPassFrontierSql(scope.epochId)}
      SELECT unit.id, unit.work_id, unit.aoa_deg, unit.recipe
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      WHERE work.id = ANY(${sql.param(scope.workIds)}::uuid[]) AND ${fastPassAllowsUnitSql(false,paidWakeOfferSql())}`);
    const nominations = targets.flatMap(t => t.nominations.map(n => {
      const matches = ready.filter(u => u.work_id === t.workId && u.aoa_deg === n.alpha);
      if (matches.length !== 1 || (n.unitId !== null && n.unitId !== matches[0].id) ||
          analysisContentHash({ sourceRevisionId: t.sourceRevisionId, recipe: matches[0].recipe }) !== n.originalRecipeId)
        throw Error("Paused FAST nomination changed");
      return { workId: t.workId, targetId: t.targetId, ...n, unitId: String(matches[0].id) };
    }));
    if (ready.length !== nominations.length) throw Error("Unexpected paused FAST nomination");
    await fresh();
    await restore();
    return { applied: true as const, review, reviewSha256, nominations };
  });
}

export function previewPausedFastPassRefresh(db: DB, input: PausedFastPassScope) {
  return pausedRefresh(db, validatePausedFastPassScope(input));
}

export function applyPausedFastPassRefresh(db: DB, input: PausedFastPassScope, reviewSha256: string) {
  if (typeof reviewSha256 !== "string" || !SHA256.test(reviewSha256)) throw Error("Exact paused FAST digest required");
  return pausedRefresh(db, validatePausedFastPassScope(input), reviewSha256);
}
