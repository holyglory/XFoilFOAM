import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { FAST_WAKE_POOL, isFastWakeEngine } from "../../engine-client/src/fast-wake";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { FAST_WAKE_MESHER, FAST_WAKE_REVIEW_LIMIT, FastWakeAuthorityError } from "./progressive-fast-wake";
import { withRequiredPreparedRemoteReportReads } from "./progressive-report-reader";
import {
  diagnosticExecution, diagnosticPhysicalTarget, prepareTargetedDiagnosticSources,
} from "./progressive-targeted-diagnostic-source";
import {
  readTargetedDiagnosticState, sameDiagnosticValue as same, targetedDiagnosticTransaction,
  TARGETED_DIAGNOSTIC_SHA, TARGETED_DIAGNOSTIC_UUID, TargetedDiagnosticRecoveryBusy,
  TargetedDiagnosticRecoveryRefused, type TargetedDiagnosticState,
} from "./progressive-targeted-diagnostic-state";

export interface FastWakePolicyScope {
  campaignId: string;
  generationId: string;
  planRevisionId: string;
  epochId: string;
  solverId: string;
  unitIds: readonly string[];
  expiresAt: string;
}

function requireWake(condition: unknown, message: string): asserts condition {
  if (!condition) throw new FastWakeAuthorityError(`FAST wake pilot: ${message}`);
}

function validateScope(scope: FastWakePolicyScope) {
  requireWake(Object.keys(scope).sort().join() === "campaignId,epochId,expiresAt,generationId,planRevisionId,solverId,unitIds" &&
    Array.isArray(scope.unitIds) && scope.unitIds.length >= 1 && scope.unitIds.length <= FAST_WAKE_REVIEW_LIMIT &&
    new Set(scope.unitIds).size === scope.unitIds.length &&
    [scope.campaignId, scope.generationId, scope.planRevisionId, scope.epochId, scope.solverId, ...scope.unitIds]
      .every(id => typeof id === "string" && TARGETED_DIAGNOSTIC_UUID.test(id)) &&
    typeof scope.expiresAt === "string" && Number.isFinite(Date.parse(scope.expiresAt)) &&
    new Date(scope.expiresAt).toISOString() === scope.expiresAt, "exact scope, 1–8 distinct units and UTC expiry required");
  return { ...scope, unitIds: [...scope.unitIds] };
}

function requireDigest(value: string) {
  requireWake(typeof value === "string" && TARGETED_DIAGNOSTIC_SHA.test(value), "review digest required");
}

// Metadata only. Re-run under the ordinary admission and owner locks on apply
// and on the selected retry. The full signed reports are prepared outside them.
async function inspectUnit(db: DB, scope: FastWakePolicyScope, state: TargetedDiagnosticState, unitId: string) {
  const row = state.units.find(entry => entry.unit.id === unitId);
  const context = state.context;
  requireWake(row && context && state.campaign?.id === scope.campaignId &&
    state.campaign.current_plan_revision_id === scope.planRevisionId &&
    ["active","attention","paused"].includes(state.campaign.status) && state.epoch?.id === scope.epochId,
  "obsolete campaign, epoch or plan");
  const { generation, work, target, scope: sealed } = context;
  const unit = row.unit;
  const mach = target.physical.derived.mach;
  requireWake(generation.id === scope.generationId && generation.campaign_id === scope.campaignId &&
    generation.plan_revision_id === scope.planRevisionId && generation.epoch_id === scope.epochId &&
    (generation.status === "active" || (generation.status === "paused" && state.campaign.status === "paused")) &&
    !generation.benchmark_only && generation.retained_benchmark_campaign_id === null &&
    work.stage === 2 && generation.stage >= 2 && context.effective_stage === 2 && work.state === "pending" &&
    work.lease_token === null && work.lease_owner === null && work.lease_until === null &&
    typeof mach === "number" && mach >= 0 && mach < PROGRESSIVE_COMPUTE_POLICY.incompressibleMachLimit &&
    target.mach === mach && analysisContentHash(target.physical) === target.id &&
    diagnosticPhysicalTarget(target.physical,context.source_snapshot) === target.id &&
    sealed.angles.includes(unit.aoa_deg), "requires the current subsonic stage-two target");
  const recipe = unit.recipe;
  const history = state.attempts.filter(entry => entry.unit_id === unitId);
  const parent = history[0];
  requireWake(["initial","adaptive"].includes(unit.purpose) && ["pending","gap"].includes(unit.state) &&
    unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null &&
    row.retry_ready && row.retry_available && !row.extension && !row.publication_recovery &&
    !row.physical_receipt && !row.raw_attempt && !row.artifact && !row.competing_owner && !row.canonical_owner && !row.reserved &&
    !state.plans.some(plan => plan.unit_id === unitId) && !state.claims.some(claim => claim.attempt_token === row.parent_attempt_token) &&
    unit.attempts === 1 && history.length === 1 && parent.token === row.parent_attempt_token &&
    parent.outcome === "failed" && parent.finished_at !== null && parent.active_seconds === unit.active_seconds &&
    unit.active_seconds > 0 && unit.active_seconds < unit.active_budget_seconds &&
    unit.policy_version === PROGRESSIVE_COMPUTE_POLICY.version &&
    unit.active_budget_seconds === PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds,
  "requires exactly one settled, uncredited failure with remaining ordinary allocation");
  requireWake(["openfoam-fast-v1","openfoam-fast-wall-v2"].includes(recipe.recipe_id) &&
    recipe.mesh?.mesher === "blockmesh-cgrid" && !("timeCoordinate" in recipe) && !("publication" in recipe) &&
    same(recipe, { ...sealed.recipes.fast, selection: {
      solver: "simpleFoam", reason: "low_mach_with_sonic_margin", pressureKind: "kinematic",
    }, turbulentPrandtl: null }), "only an unmodified sealed steady FAST recipe is eligible");
  const executed = diagnosticExecution(state, state.simJobId);
  const request = executed.envelope.request;
  const assigned = executed.envelope.scope.units.find(member => member.token === parent.token);
  requireWake(executed.dispatch.solver_id === scope.solverId && parent.sim_job_id === state.simJobId &&
    !executed.job.parent_job_id && executed.stop.proof.ownership_basis === "recorded_execution_namespace" &&
    assigned?.unitId === unitId && assigned.activeBudgetSeconds === unit.active_budget_seconds &&
    same(executed.recipe.recipe,recipe) && same(request.airfoil.points,target.physical.geometry) &&
    request.mesh?.mesher === recipe.mesh.mesher && executed.recipe.snapshot.mesh.mesher === recipe.mesh.mesher &&
    isFastWakeEngine(request.expected_engine) && request.expected_execution_pool === FAST_WAKE_POOL &&
    request.expected_solver_budget_version === 2 && request.expected_local_time_step_version == null &&
    request.solver?.local_time_step_smoothing == null &&
    (request.resources?.solver_processes == null || request.resources.solver_processes === 1) &&
    !request.continue_from && request.budget_override_s == null && request.solver?.force_transient === false &&
    request.solver.transient_fallback === false && request.solver.urans_fidelity === undefined &&
    request.solver.urans_quality_recovery === undefined && request.solver.flow_solver_family === "simpleFoam",
  "historical assignment is not the exact registered cold steady execution");
  const diagnostics = state.diagnostics.filter(entry => entry.sim_job_id === state.simJobId && entry.aoa_deg === unit.aoa_deg);
  requireWake(diagnostics.length === 1 && diagnostics[0].receipt.version === 2 &&
    diagnostics[0].receipt.failureKind === "hard_solver", "requires one structured hard-solver diagnosis");
  const variant = { ...recipe, mesh: { ...recipe.mesh, mesher: FAST_WAKE_MESHER } };
  const recipeId = analysisContentHash({ sourceRevisionId: sealed.revision_id, recipe: variant });
  const [allowed] = await db.execute(sql`
    SELECT 1 FROM campaign_fast_pass_policies policy
    JOIN sim_campaign_airfoils membership ON membership.campaign_id=policy.campaign_id
      AND membership.airfoil_id=${target.airfoil_id}::uuid
    JOIN airfoils airfoil ON airfoil.id=membership.airfoil_id
      AND airfoil."deletedAt" IS NULL AND airfoil."archivedAt" IS NULL
    JOIN sim_jobs original ON original.id=${state.simJobId}::uuid
      AND original.method_key='openfoam.rans' AND original.wave=1
    JOIN progressive_generation_cohort_targets member ON member.generation_id=${scope.generationId}::uuid
      AND member.target_id=${target.id} AND member.cohort='low'
    WHERE policy.campaign_id=${scope.campaignId}::uuid AND policy.policy='steady-fast-passes-v1'
      AND polar_geometry_requires_preservation(${JSON.stringify(target.physical.geometry)}::jsonb)
      AND NOT EXISTS (SELECT FROM progressive_scope_requests changes WHERE changes.campaign_id=policy.campaign_id
        AND (changes.requested_version>changes.processed_version OR changes.error IS NOT NULL))
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id=${unitId}::uuid)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses reuse WHERE reuse.successor_unit_id=${unitId}::uuid)
      AND NOT EXISTS (SELECT FROM progressive_cfd_local_step_claims step WHERE step.attempt_token=${parent.token}::uuid)
      AND NOT EXISTS (SELECT FROM progressive_cfd_execution_recipes prior
        JOIN results cell ON cell.simulation_preset_revision_id=prior.execution_revision_id
        WHERE prior.id=${recipeId} AND cell.airfoil_id=${target.airfoil_id}::uuid AND cell.aoa_deg=${unit.aoa_deg}
          AND (cell.status IN ('queued','running','done') OR cell.current_result_attempt_id IS NOT NULL
            OR cell.current_canonical_selection_id IS NOT NULL))
      AND NOT EXISTS (SELECT FROM progressive_cfd_execution_recipes prior
        JOIN sync_sweep_promise_points point ON point.simulation_preset_revision_id=prior.execution_revision_id
        JOIN sync_sweep_promises promise ON promise.id=point.promise_id
        WHERE prior.id=${recipeId} AND point.airfoil_id=${target.airfoil_id}::uuid AND point.aoa_deg=${unit.aoa_deg}
          AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp())
  `);
  requireWake(allowed, "requires a finite trailing edge, clean FAST membership and no competing owner");
  const unitReview = {
    unitId, workId: String(work.id), targetId: String(target.id), alpha: Number(unit.aoa_deg),
    parentToken: String(parent.token), executionId: state.simJobId, parentRecipeId: String(parent.execution_recipe_id),
    recipeId, remainingSeconds: Number(unit.active_budget_seconds) - Number(unit.active_seconds),
    pointContentSignature: String(diagnostics[0].point_content_signature),
    historySha256: analysisContentHash({
      generation: generation.scope_signature, unit, parent, receipt: diagnostics[0],
      stop: executed.stop.proof_signature, assignment: executed.envelope.contentSignature,
      reports: executed.reports.map(report => [report.sequence,report.content_signature,report.sources_sha256,
        report.inventory.inventory_signature,report.applied.content_signature]),
    }),
  };
  return { unitReview, parent, variant };
}

type ReviewUnit = Awaited<ReturnType<typeof inspectUnit>>["unitReview"];
interface Review { scope: FastWakePolicyScope; mesher: string; units: ReviewUnit[] }

async function prepare(db: DB, scope: FastWakePolicyScope) {
  requireWake(!is(db,PgTransaction), "signed report preparation requires an unlocked root DB");
  const rows = await db.execute(sql`
    SELECT unit.id, parent.sim_job_id FROM progressive_cfd_units unit
    JOIN progressive_cfd_attempts parent ON parent.unit_id=unit.id AND parent.outcome='failed'
    WHERE unit.id=ANY(${sql.param(scope.unitIds)}::uuid[]) AND unit.attempts=1
      AND ${scope.expiresAt}::timestamptz>clock_timestamp()
      AND ${scope.expiresAt}::timestamptz<=clock_timestamp()+interval '24 hours'
    LIMIT ${FAST_WAKE_REVIEW_LIMIT + 1}`);
  requireWake(rows.length === scope.unitIds.length && rows.every(row => row.sim_job_id),
    "missing failed parent, expired scope or expiry beyond 24 hours");
  const jobs = [...new Set(rows.map(row => String(row.sim_job_id)))].sort();
  const units: ReviewUnit[] = [];
  for (const job of jobs) {
    const ids = scope.unitIds.filter(id => rows.some(row => row.id===id && row.sim_job_id===job));
    const { state, inspected } = await targetedDiagnosticTransaction(db, async tx => {
      const state = await readTargetedDiagnosticState(tx,job,false);
      const inspected = [];
      for (const id of ids) inspected.push(await inspectUnit(tx,scope,state,id));
      return { state, inspected };
    });
    await prepareTargetedDiagnosticSources(db,state,job,inspected.map(entry => entry.parent),(point,version) => {
      // Only cold steady solves perform the recorded fallback to upwind. A
      // failure string or merely being the first requested angle proves none of this.
      requireWake(point.first_order_fallback === true && point.converged === false && point.unsteady === false &&
        point.failure_disposition === "hard_solver" && point.fidelity === "rans" && point.method_key === "openfoam.rans" &&
        (point.solver_active_seconds ?? 0)>0 && typeof version === "number" && Number.isInteger(version) && version>=3,
      "missing signed cold steady fallback or source-preserving mesh proof");
    });
    units.push(...inspected.map(entry => entry.unitReview));
  }
  requireWake(units.length===scope.unitIds.length, "incomplete unit list");
  const review: Review = { scope, mesher: FAST_WAKE_MESHER, units: scope.unitIds.map(id => units.find(unit => unit.unitId===id)!) };
  return { review, reviewSha256: analysisContentHash(review) };
}

async function current(db: DB, scope: FastWakePolicyScope, digest: string) {
  const [row] = await db.execute(sql`
    SELECT policy.review, policy.expires_at>clock_timestamp() AND closed.review_sha256 IS NULL AS enabled
    FROM progressive_fast_wake_policies policy LEFT JOIN progressive_fast_wake_disables closed USING(review_sha256)
    WHERE policy.review_sha256=${digest}`);
  if (!row) return null;
  const review = row.review as unknown as Review;
  requireWake(analysisContentHash(review)===digest && same(review.scope,scope) && review.mesher===FAST_WAKE_MESHER,
    "reviewed scope changed");
  return { review, reviewSha256: digest, activated: false, enabled: row.enabled === true };
}

export async function previewFastWakePolicy(db: DB, input: FastWakePolicyScope) {
  return prepare(db,validateScope(input));
}

async function invalidate(db: DB, review: Review) {
  await db.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}'
    WHERE work_id=ANY(${sql.param(review.units.map(unit => unit.workId))}::uuid[])`);
  await db.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
}

export async function activateFastWakePolicy(db: DB, input: FastWakePolicyScope, reviewSha256: string) {
  const scope = validateScope(input);
  requireDigest(reviewSha256);
  const replay = await current(db,scope,reviewSha256);
  if (replay) return replay;
  const { review, reviewSha256: prepared } = await prepare(db,scope);
  requireWake(prepared===reviewSha256, "reviewed scope or source changed");
  return withRequiredPreparedRemoteReportReads(() => targetedDiagnosticTransaction(db, async tx => {
    for (const job of [...new Set(review.units.map(unit => unit.executionId))].sort()) {
      const state = await readTargetedDiagnosticState(tx,job,true);
      const duplicate = await current(tx,scope,reviewSha256);
      if (duplicate) return duplicate;
      for (const unit of review.units.filter(member => member.executionId===job)) {
        const { unitReview } = await inspectUnit(tx,scope,state,unit.unitId);
        requireWake(same(unitReview,unit), "signed history or ownership changed during approval");
      }
    }
    await tx.execute(sql`INSERT INTO progressive_fast_wake_policies
      (review_sha256,generation_id,solver_id,review,expires_at)
      VALUES (${reviewSha256},${scope.generationId}::uuid,${scope.solverId}::uuid,${JSON.stringify(review)}::jsonb,${scope.expiresAt}::timestamptz)`);
    for (const unit of review.units) await tx.execute(sql`
      INSERT INTO progressive_fast_wake_grants(unit_id,review_sha256,parent_token,recipe_id)
      VALUES (${unit.unitId}::uuid,${reviewSha256},${unit.parentToken}::uuid,${unit.recipeId})`);
    await invalidate(tx,review);
    return { review, reviewSha256, activated: true, enabled: true };
  }));
}

export async function disableFastWakePolicy(db: DB, input: FastWakePolicyScope, reviewSha256: string) {
  const scope = validateScope(input);
  requireDigest(reviewSha256);
  return targetedDiagnosticTransaction(db, async tx => {
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${scope.campaignId}::uuid FOR UPDATE`);
    const match = await current(tx,scope,reviewSha256);
    requireWake(match, "no matching activation");
    const inserted = await tx.execute(sql`INSERT INTO progressive_fast_wake_disables(review_sha256)
      VALUES (${reviewSha256}) ON CONFLICT DO NOTHING RETURNING review_sha256`);
    if (inserted.length) await invalidate(tx,match.review);
    return { reviewSha256, disabled: inserted.length===1, enabled: false };
  });
}

// Only the selected, locked retry enters here. No body restoration or new
// scheduling decision is permitted at this point.
async function lockFastWakeGrant(db: DB, unitId: string, workId: string, solverId: string, pilotWindowId: string | null) {
  const [row] = await db.execute(sql`
    SELECT policy.review, policy.review_sha256, permit.recipe_id, permit.parent_token,
      EXISTS (SELECT FROM unnest(page.ready_ids) nominee(id)
        JOIN progressive_cfd_units fresh ON fresh.id=nominee.id
        WHERE fresh.work_id=page.work_id AND fresh.state='pending' AND fresh.attempts=0 AND fresh.active_seconds=0) AS has_fresh
    FROM progressive_fast_wake_grants permit JOIN progressive_fast_wake_policies policy USING(review_sha256)
    JOIN progressive_fast_pass_targets page ON page.work_id=${workId}::uuid
    WHERE permit.unit_id=${unitId}::uuid AND policy.solver_id=${solverId}::uuid
      AND NOT page.dirty AND NOT page.high AND permit.unit_id=ANY(page.ready_ids)
      AND policy.expires_at>clock_timestamp()
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_disables closed WHERE closed.review_sha256=policy.review_sha256)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_claims spent WHERE spent.unit_id=permit.unit_id)
    FOR SHARE OF permit,policy FOR UPDATE OF page SKIP LOCKED`);
  if (!row) return null;
  if (row.has_fresh) {
    // An ordinary worker must take the fresh position first. Only the exact
    // paused window can make that position unavailable to this executor.
    // Rebuild its binding here and recheck under the solver lock before lease.
    if (!pilotWindowId) return null;
    const { registeredWindowForNewClaim } = await import("./registered-short-work-only");
    const current = await registeredWindowForNewClaim(db,solverId,true);
    if (!current || !("pilot" in current) || current.id!==pilotWindowId || current.pilot.fastWakeVersion!==1) return null;
    const plan = current.pilot.plan;
    if (plan.wakeReviewSha256!==row.review_sha256 || !plan.wakeUnitIds.includes(unitId)) return null;
    // Both positions must already fit the clean first pass. Do not remove,
    // reorder or spend the planner's other nomination, even temporarily.
    const [sibling] = await db.execute(sql`
      SELECT fresh.id FROM progressive_fast_pass_targets page
      JOIN progressive_generation_targets scope ON scope.generation_id=page.generation_id AND scope.target_id=page.target_id
      JOIN progressive_cfd_units wake ON wake.work_id=page.work_id AND wake.id=${unitId}::uuid
      JOIN progressive_cfd_units fresh ON fresh.work_id=page.work_id AND fresh.id=ANY(page.ready_ids)
      WHERE page.work_id=${workId}::uuid AND page.generation_id=${plan.generationId}::uuid
        AND page.campaign_id=${plan.campaignId}::uuid AND page.credited=0 AND page.required>2
        AND cardinality(page.ready_ids)=2 AND fresh.id<>wake.id AND fresh.aoa_deg=ANY(scope.angles)
        AND fresh.purpose='adaptive' AND fresh.reason='steady-fast-passes-v1' AND fresh.recipe=wake.recipe
        AND fresh.policy_version=wake.policy_version AND fresh.active_budget_seconds=wake.active_budget_seconds
        AND fresh.state='pending' AND fresh.attempts=0 AND fresh.active_seconds=0
        AND fresh.lease_token IS NULL AND fresh.lease_owner IS NULL AND fresh.lease_until IS NULL
        AND fresh.error IS NULL AND fresh.retry_after IS NULL
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=fresh.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans p WHERE p.unit_id=fresh.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions e WHERE e.unit_id=fresh.id)
        AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews r WHERE r.unit_id=fresh.id)
      FOR SHARE OF fresh SKIP LOCKED`);
    if (!sibling || plan.wakeUnitIds.includes(String(sibling.id)) || plan.rhoUnitIds.includes(String(sibling.id))) return null;
  }
  const review = row.review as unknown as Review;
  const unit = review.units.find(entry => entry.unitId===unitId);
  requireWake(unit && unit.recipeId===row.recipe_id && unit.parentToken===row.parent_token &&
    review.mesher===FAST_WAKE_MESHER && review.scope.solverId===solverId && analysisContentHash(review)===row.review_sha256,
  "missing immutable grant identity");
  const state = await readTargetedDiagnosticState(db,unit.executionId,true);
  const { unitReview,variant } = await inspectUnit(db,review.scope,state,unitId);
  requireWake(same(unitReview,unit), "reviewed ownership or failure changed before lease");
  return variant;
}

// Release only this candidate's locks on proof drift. A stale page or a
// newly conflicting parent must neither spend the grant nor hide fresh work.
// Unexpected database failures still abort the caller's transaction.
export async function tryFastWakeGrant(
  db: DB, solverId: string, read: (tx: DB) => Promise<Record<string, unknown> | undefined>,
  pilotWindowId: string | null,
) {
  try {
    return await db.transaction(async transaction => {
      const tx = transaction as unknown as DB;
      const selected = await read(tx);
      if (!selected) return null;
      requireWake(selected.wake && !selected.local_step_policy_id && !selected.budget_extension_id &&
        !selected.recovery_plan_id && !selected.publication_recovery && selected.stage===2,
      "competing claim authority");
      const recipe = await lockFastWakeGrant(tx,String(selected.id),String(selected.work_id),solverId,pilotWindowId);
      requireWake(recipe, "no exclusive reviewed position");
      return { ...selected,recipe };
    });
  } catch (error) {
    if (error instanceof FastWakeAuthorityError ||
        (error instanceof TargetedDiagnosticRecoveryRefused && !(error instanceof TargetedDiagnosticRecoveryBusy)))
      return null;
    throw error;
  }
}
