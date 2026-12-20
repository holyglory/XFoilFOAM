import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import {
  progressiveMaterialDomainRecipe,
  progressiveUnsteadyRecipe,
} from "./progressive-cfd-numerical-recovery";
import { withRequiredPreparedRemoteReportReads } from "./progressive-report-reader";
import {
  diagnosticExecution,
  diagnosticPhysicalTarget,
  prepareDiagnosticNoStart,
  prepareTargetedDiagnosticSources,
  type TargetedDiagnosticSource,
} from "./progressive-targeted-diagnostic-source";
import {
  diagnosticJson,
  readTargetedDiagnosticState,
  requireTargetedDiagnostic as requireRecovery,
  sameDiagnosticValue as same,
  targetedDiagnosticStateSignature,
  targetedDiagnosticTransaction,
  TARGETED_DIAGNOSTIC_SHA,
  TARGETED_DIAGNOSTIC_UUID,
  TargetedDiagnosticRecoveryRefused,
  type DiagnosticRow,
  type TargetedDiagnosticState,
} from "./progressive-targeted-diagnostic-state";

interface Candidate {
  unit: DiagnosticRow;
  parentAttempt: DiagnosticRow;
  physical: DiagnosticRow[];
  noStarts: DiagnosticRow[];
}
interface RecoveryPlan {
  unit_id: string;
  ordinal: 1;
  parent_attempt_token: string;
  parent_job_id: string;
  diagnostic_attempt_id: null;
  diagnostic_point_content_signature: string;
  diagnostic_signature: string;
  scope: "targeted";
  reason: "hard_solver" | "material_domain";
  recipe: Record<string, unknown>;
}
const planValues = (row: DiagnosticRow): RecoveryPlan => ({
  unit_id:row.unit_id,ordinal:row.ordinal,parent_attempt_token:row.parent_attempt_token,parent_job_id:row.parent_job_id,
  diagnostic_attempt_id:row.diagnostic_attempt_id,diagnostic_point_content_signature:row.diagnostic_point_content_signature,
  diagnostic_signature:row.diagnostic_signature,scope:row.scope,reason:row.reason,recipe:row.recipe,
});

export interface DiagnosticRetryReviewIdentity extends Record<string,unknown> {
  unit_id: string;
  review_id: string;
  parent_attempt_token: string;
  parent_job_id: string;
  last_attempt_token: string;
  point_content_signature: string;
  unit_version: string;
  review_attempts: number;
  reason: string | null;
  due_parent_count: number;
}
interface AutomaticReview { reviews: readonly DiagnosticRetryReviewIdentity[] }
interface ReviewLease { token: string; signal: AbortSignal }

// A stale preparation grants nothing. Automatic review must discard it and
// authenticate a fresh snapshot outside the locks on a later bounded pass.
export class TargetedDiagnosticPreparationStale extends Error {}

function onlyAutomaticSiblingStateChanged(
  prepared: TargetedDiagnosticState, current: TargetedDiagnosticState, automatic: AutomaticReview,
) {
  const reviewed = new Set(automatic.reviews.map(row => row.unit_id));
  const attemptTokens = new Set(prepared.attempts.map(row => row.token));
  for (const attempt of current.attempts) if (reviewed.has(attempt.unit_id)) attemptTokens.add(attempt.token);
  const jobIds = new Set(prepared.jobs.map(row => row.id));
  const recipeIds = new Set(prepared.recipes.map(row => row.id));
  const comparison = (state: TargetedDiagnosticState): TargetedDiagnosticState => ({
    ...state,
    units:state.units.map(row => {
      if (reviewed.has(row.unit.id)) return row;
      const identity = { ...row.unit };
      for (const key of ["state","active_seconds","retry_after","lease_token","lease_owner","lease_until","attempts","error"])
        delete identity[key];
      return { unit:identity,parent_attempt_token:row.parent_attempt_token,
        generation_id:row.generation_id,target_id:row.target_id,stage:row.stage };
    }),
    // Keep every original attempt and source, including those of siblings.
    // Only new sibling work and its new execution metadata may be omitted from
    // this classification. Reviewed-unit history and sealed identities stay exact.
    attempts:state.attempts.filter(row => attemptTokens.has(row.token)),
    recipes:state.recipes.filter(row => recipeIds.has(row.id)),
    jobs:state.jobs.filter(row => jobIds.has(row.id)),
    stops:state.stops.filter(row => jobIds.has(row.sim_job_id)),
    dispatches:state.dispatches.filter(row => jobIds.has(row.sim_job_id)),
    diagnostics:state.diagnostics.filter(row => jobIds.has(row.sim_job_id)),
    reports:state.reports.filter(row => jobIds.has(row.sim_job_id)),
    claims:state.claims.filter(row => attemptTokens.has(row.attempt_token)),
  });
  return targetedDiagnosticStateSignature(comparison(prepared))===targetedDiagnosticStateSignature(comparison(current));
}

function candidates(state: TargetedDiagnosticState, automatic?: AutomaticReview): Candidate[] {
  const context = state.context;
  if (!context || !state.epoch || !state.campaign) return [];
  const { work,generation,scope,target } = context;
  const stage = work.stage;
  const mach = target.physical?.derived?.mach;
  if (![2,3].includes(stage) || context.effective_stage!==stage || context.admitted!==true || work.state!=="pending" ||
    (stage===3 && context.fast_target_settled!==true) ||
    work.lease_token!==null || work.lease_owner!==null || work.lease_until!==null ||
    generation.status!=="active" || generation.epoch_id!==state.epoch.id || generation.campaign_id!==state.campaign.id ||
    generation.plan_revision_id!==state.campaign.current_plan_revision_id ||
    !["active","attention","paused"].includes(state.campaign.status) ||
    typeof mach!=="number" || !Number.isFinite(mach) || mach<0 || mach>=1) return [];
  requireRecovery(analysisContentHash(target.physical)===target.id &&
    diagnosticPhysicalTarget(target.physical,context.source_snapshot)===target.id,
  "the current source revision changed the sealed physical target");
  const selected: Candidate[] = [];
  for (const row of state.units) {
    const unit = row.unit;
    const review = automatic?.reviews.find(entry => entry.unit_id===unit.id);
    if (automatic && (!review || review.unit_version!==row.unit_version ||
      review.parent_job_id!==state.simJobId || review.parent_attempt_token!==row.parent_attempt_token)) continue;
    if (unit.state!=="pending" || unit.lease_token!==null || unit.lease_owner!==null || unit.lease_until!==null ||
      unit.purpose!==(stage===2 ? "initial" : "precise") || row.retry_ready!==true || row.retry_available!==true ||
      unit.active_seconds>=unit.active_budget_seconds || row.extension || row.publication_recovery ||
      row.physical_receipt || row.raw_attempt || row.artifact || row.competing_owner || row.canonical_owner || row.reserved ||
      !scope.angles.includes(unit.aoa_deg) || !same(unit.recipe, {
        ...(stage===2 ? scope.recipes.fast : scope.recipes.precise),
        selection:unit.recipe.selection,turbulentPrandtl:unit.recipe.turbulentPrandtl,
      }) || state.claims.some(claim =>
        state.attempts.some(attempt => attempt.unit_id===unit.id && attempt.token===claim.attempt_token))) continue;
    const history = state.attempts.filter(attempt => attempt.unit_id===unit.id);
    if (history.length!==unit.attempts || history.some(attempt => !attempt.sim_job_id || !attempt.execution_recipe_id ||
      !["failed","cancelled"].includes(attempt.outcome) || attempt.finished_at===null)) continue;
    const noStarts = history.filter(attempt => state.stops.some(stop => stop.sim_job_id===attempt.sim_job_id &&
      stop.proof.ownership_basis==="never_started_cancellation_fence"));
    const physical = history.filter(attempt => !noStarts.includes(attempt));
    const parentAttempt = physical.at(-1);
    // Select the latest real physical failure, never an old receipt masked by a
    // later physical attempt. A single zero-work cancellation may trail it.
    if (!parentAttempt || parentAttempt.sim_job_id!==state.simJobId || parentAttempt.token!==row.parent_attempt_token ||
      noStarts.length>1 || noStarts.some(attempt => attempt.outcome!=="cancelled" || attempt.active_seconds!==0) ||
      physical.some(attempt => attempt.outcome!=="failed" || attempt.execution_recipe_id!==parentAttempt.execution_recipe_id) ||
      history.reduce((total,attempt) => total+Number(attempt.active_seconds),0)>unit.active_seconds ||
      state.plans.some(plan => plan.unit_id===unit.id &&
        (plan.ordinal!==1 || plan.scope!=="targeted" || plan.diagnostic_attempt_id!==null ||
          plan.parent_attempt_token!==parentAttempt.token || plan.parent_job_id!==state.simJobId))) continue;
    // Omitted and nonphysical failures have no qualifying receipt. Excluding
    // them from preparation cannot authorize another angle in their place.
    const diagnostic = state.diagnostics.filter(receipt => receipt.sim_job_id===state.simJobId && receipt.aoa_deg===unit.aoa_deg);
    if (diagnostic.length!==1 || (review && diagnostic[0].point_content_signature!==review.point_content_signature) ||
      !((stage===2 && diagnostic[0].receipt.version===2 && diagnostic[0].receipt.failureKind==="hard_solver") ||
      (diagnostic[0].receipt.version===1 && physical.length===1 && unit.recipe.selection?.solver==="rhoSimpleFoam"))) continue;
    // Material history may have one independently proven zero-start on either
    // side of its first physical failure. Keep the hard-solver trailing rule.
    if (review && (history.at(-1)?.token!==review.last_attempt_token ||
      (diagnostic[0].receipt.version!==1 &&
        noStarts.some(attempt => history.indexOf(attempt)<history.indexOf(parentAttempt))))) continue;
    // These are current-state checks, not a way to infer a diagnostic from an
    // error string. Authentication of every physical/no-start source follows.
    for (const attempt of history) diagnosticExecution(state,String(attempt.sim_job_id));
    selected.push({ unit,parentAttempt,physical,noStarts });
  }
  return selected;
}

/** Explicit one-execution operator action. The caller must install the genuine
 * remote report archive reader (and retention reader for archived raw siblings).
 * It must pass an unlocked root DB: cold source preparation precedes every lock.
 *
 * The result counts matching existing plans as eligible, with inserted=0. Thus
 * an exact apply replay is idempotent until ownership/history changes. This
 * action never requeues, refunds, adds a claim or solver time, or changes any
 * original recipe, historical attempt, result or error. Ordinary admission and
 * execution composition consume the appended plan through their existing gates.
 */
export async function recoverTargetedDiagnosticRetries(
  db: DB,
  options: { simJobId:string; mode:"dry-run" | "apply"; expectedSignature?:string },
): Promise<{ eligible:number; inserted:number; scopeSignature:string }> {
  requireRecovery(options && TARGETED_DIAGNOSTIC_UUID.test(options.simJobId) &&
    ["dry-run","apply"].includes(options.mode), "an exact execution ID and explicit dry-run/apply mode are required");
  requireRecovery(options.expectedSignature===undefined || TARGETED_DIAGNOSTIC_SHA.test(options.expectedSignature),
    "the reviewed scope signature is invalid");
  requireRecovery(options.mode!=="apply" || options.expectedSignature!==undefined, "apply requires a fresh dry-run scope signature");
  requireRecovery(!is(db,PgTransaction), "use an unlocked root DB so report preparation cannot run under caller locks");
  const apply = await prepareTargetedDiagnosticRetries(db,options);
  const { eligible,inserted,scopeSignature } = await apply();
  return { eligible,inserted,scopeSignature };
}

/** Internal automatic path: only database-owned NEW requeue identities may
 * participate. It shares all operator proof/recipe/signature checks, prepares
 * once, and can retry a short final comparison after admission contention. */
export async function prepareDiagnosticRetryReviewPlans(
  db: DB, reviews: readonly DiagnosticRetryReviewIdentity[], signal: AbortSignal,
) {
  requireRecovery(!is(db,PgTransaction), "automatic review requires an unlocked root DB");
  requireRecovery(reviews.length>0 && reviews.length<=512 && reviews.every(row =>
    row.parent_job_id===reviews[0].parent_job_id), "automatic review requires one bounded exact parent group");
  const apply = await prepareTargetedDiagnosticRetries(db,
    { simJobId:reviews[0].parent_job_id,mode:"apply" }, { reviews },signal);
  return (token: string, currentSignal: AbortSignal) => apply({ token,signal:currentSignal });
}

async function prepareTargetedDiagnosticRetries(
  db: DB,
  options: { simJobId:string; mode:"dry-run" | "apply"; expectedSignature?:string },
  automatic?: AutomaticReview,
  signal?: AbortSignal,
) {
  const state = await targetedDiagnosticTransaction(db,
    connection => readTargetedDiagnosticState(connection,options.simJobId,false,signal),signal);
  signal?.throwIfAborted();
  let selected: Candidate[];
  try { selected = candidates(state,automatic); }
  catch (error) {
    // Candidate inspection is synchronous metadata/signature validation, with
    // no archive or database failure to confuse with a changed identity.
    if (automatic && error instanceof Error) throw new TargetedDiagnosticRecoveryRefused(error.message);
    throw error;
  }
  const physicalJobs = new Map<string,DiagnosticRow[]>();
  const noStartJobs = new Set<string>();
  for (const candidate of selected) {
    for (const attempt of candidate.physical) {
      const entries = physicalJobs.get(attempt.sim_job_id) ?? [];
      if (!entries.some(entry => entry.token===attempt.token)) entries.push(attempt);
      physicalJobs.set(attempt.sim_job_id,entries);
    }
    for (const attempt of candidate.noStarts) noStartJobs.add(attempt.sim_job_id);
  }
  const sources = new Map<string,TargetedDiagnosticSource>();
  const noStartSignatures = new Map<string,string>();
  // Distinct executions have independent immutable bodies. All preparations
  // finish (including failures) before the one fresh locked comparison.
  const preparations = [
    ...[...physicalJobs].map(([jobId,attempts]) => async () => {
      for (const source of await prepareTargetedDiagnosticSources(db,state,jobId,attempts)) sources.set(source.attemptToken,source);
    }),
    ...[...noStartJobs].map(jobId => async () => {
      noStartSignatures.set(jobId,await prepareDiagnosticNoStart(db,state,jobId));
    }),
  ];
  const prepared: PromiseSettledResult<void>[] = [];
  if (automatic) {
    // Keep this small automatic pass on one client's transaction boundary;
    // independent reviewer processes remain coordinated by the parent lease.
    for (const prepare of preparations) {
      try { await prepare(); prepared.push({ status:"fulfilled",value:undefined }); }
      catch (reason) { prepared.push({ status:"rejected",reason }); }
    }
  } else prepared.push(...await Promise.allSettled(preparations.map(prepare => prepare())));
  const failures = prepared.filter((result): result is PromiseRejectedResult => result.status==="rejected");
  if (failures.length) throw failures[0].reason;
  signal?.throwIfAborted();
  const plans: RecoveryPlan[] = [];
  const sourceSignatures: Array<{ unitId:string; physical:string[]; noStarts:string[] }> = [];
  for (const candidate of selected) {
    const source = sources.get(candidate.parentAttempt.token)!;
    requireRecovery(source && candidate.physical.every(attempt => sources.get(attempt.token)?.failureKind===source.failureKind),
      "the latest physical failure has missing, changed or incompatible earlier diagnostic history");
    // A material fallback belongs only to the first actual rhoSimpleFoam
    // material-domain failure, irrespective of how many no-starts preceded it.
    if (source.failureKind==="material_domain" && candidate.physical.length!==1) continue;
    const stage = state.context!.work.stage as 2 | 3;
    if (stage===3 && source.failureKind!=="material_domain") continue;
    const recipe = source.failureKind==="material_domain"
      ? progressiveMaterialDomainRecipe(source.recipe,stage)
      : progressiveUnsteadyRecipe(source.recipe,"hard_solver");
    requireRecovery(recipe, "the structured diagnostic has no existing bounded recovery recipe");
    if (stage===2) recipe.uransFidelity="precalc";
    const plan: RecoveryPlan = {
      unit_id:String(candidate.unit.id),ordinal:1,parent_attempt_token:String(candidate.parentAttempt.token),
      parent_job_id:source.executionId,diagnostic_attempt_id:null,
      // Pin the full prepared proof, including its receipt, assignment and stop;
      // the receipt hash alone does not identify this exact recovery source.
      diagnostic_point_content_signature:source.pointContentSignature,diagnostic_signature:source.signature,
      scope:"targeted",reason:source.failureKind,recipe,
    };
    const existing = state.plans.filter(row => row.unit_id===candidate.unit.id);
    if (existing.length && !(existing.length===1 && same(planValues(existing[0]),plan))) continue;
    plans.push(plan);
    sourceSignatures.push({ unitId:plan.unit_id,
      physical:candidate.physical.map(attempt => sources.get(attempt.token)!.signature),
      noStarts:candidate.noStarts.map(attempt => noStartSignatures.get(attempt.sim_job_id)!),
    });
  }
  // A plan inserted by this exact operation does not invalidate its own replay.
  // Other existing plans and all claims remain part of the scope signature.
  const withoutMatchingPlans = (value: TargetedDiagnosticState) => ({ ...value,plans:value.plans.filter(existing =>
    !plans.some(plan => same(planValues(existing),plan))) });
  const normalized = withoutMatchingPlans(state);
  const scopeSignature = analysisContentHash({ kind:"progressive-targeted-diagnostic-retries-v1",simJobId:options.simJobId,
    stateSignature:targetedDiagnosticStateSignature(normalized),
    groupedUnits:state.units.map(row => ({ unitId:row.unit.id,signature:analysisContentHash(row),
      historySignature:analysisContentHash(state.attempts.filter(attempt => attempt.unit_id===row.unit.id)) })),
    sources:sourceSignatures,plans });
  requireRecovery(options.expectedSignature===undefined || options.expectedSignature===scopeSignature,
    "the reviewed source, eligibility, ownership or grouped units changed; nothing was applied");
  return (lease?: ReviewLease) => withRequiredPreparedRemoteReportReads(() => targetedDiagnosticTransaction(db,async connection => {
    lease?.signal.throwIfAborted();
    const current = await readTargetedDiagnosticState(connection,options.simJobId,true,lease?.signal);
    if (automatic) {
      requireRecovery(lease, "the automatic review lost its lease");
      const owned = await connection.execute<DiagnosticRetryReviewIdentity>(sql`SELECT review.*
        FROM progressive_diagnostic_retry_reviews review
        WHERE review.unit_id IN (${sql.join(automatic.reviews.map(row => sql`${row.unit_id}::uuid`),sql`,`)})
          AND review.state='pending' AND review.lease_token=${lease.token}::uuid AND review.lease_until>clock_timestamp()
        ORDER BY review.unit_id FOR UPDATE`);
      requireRecovery(owned.length===automatic.reviews.length && automatic.reviews.every(row =>
        owned.some(entry => entry.unit_id===row.unit_id && entry.review_id===row.review_id &&
          entry.unit_version===row.unit_version && entry.parent_attempt_token===row.parent_attempt_token &&
          entry.parent_job_id===row.parent_job_id && entry.last_attempt_token===row.last_attempt_token &&
          entry.point_content_signature===row.point_content_signature)),
        "the exact requeue review identity or lease changed; nothing was applied");
    }
    const currentNormalized = withoutMatchingPlans(current);
    if (targetedDiagnosticStateSignature(currentNormalized)!==targetedDiagnosticStateSignature(normalized)) {
      const reason = "the prepared source or database scope changed before the final comparison; nothing was applied";
      if (automatic && onlyAutomaticSiblingStateChanged(normalized,currentNormalized,automatic))
        throw new TargetedDiagnosticPreparationStale(`Targeted diagnostic recovery: ${reason}; prepare again outside locks`);
      requireRecovery(false,reason);
    }
    const missing = plans.filter(plan => !current.plans.some(existing => same(planValues(existing),plan)));
    if (options.mode==="dry-run") return { eligible:plans.length,inserted:0,scopeSignature,stale:0 };
    lease?.signal.throwIfAborted();
    const inserted = missing.length ? await connection.execute(sql`INSERT INTO progressive_cfd_recovery_plans
      (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_point_content_signature,
        diagnostic_signature,scope,reason,recipe)
      SELECT unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_point_content_signature,
        diagnostic_signature,scope,reason,recipe
      FROM jsonb_to_recordset(${JSON.stringify(diagnosticJson(missing))}::jsonb) AS plan(
        unit_id uuid,ordinal integer,parent_attempt_token uuid,parent_job_id uuid,diagnostic_attempt_id uuid,
        diagnostic_point_content_signature text,diagnostic_signature text,scope text,reason text,recipe jsonb)
      RETURNING id`) : [];
    requireRecovery(inserted.length===missing.length, "the immutable plan insert did not retain the exact reviewed count");
    // Explicit apply/replay also discharges its exact matching scheduling fence;
    // dry-run retains every obligation and all historical operator semantics.
    if (plans.length) await connection.execute(sql`DELETE FROM progressive_diagnostic_retry_reviews review
      WHERE ${sql.join(plans.map(plan => sql`(review.unit_id=${plan.unit_id}::uuid
        AND review.parent_attempt_token=${plan.parent_attempt_token}::uuid AND review.parent_job_id=${plan.parent_job_id}::uuid
        AND review.point_content_signature=${plan.diagnostic_point_content_signature})`),sql` OR `)}`);
    const stale = automatic ? automatic.reviews.length-plans.length : 0;
    if (automatic && stale) await connection.execute(sql`UPDATE progressive_diagnostic_retry_reviews
      SET state='refused',lease_token=NULL,lease_until=NULL,
        reason='The exact requeued unit is no longer an eligible diagnostic-only retry'
      WHERE lease_token=${lease!.token}::uuid AND unit_id IN
        (${sql.join(automatic.reviews.map(row => sql`${row.unit_id}::uuid`),sql`,`)})`);
    lease?.signal.throwIfAborted();
    return { eligible:plans.length,inserted:inserted.length,scopeSignature,stale };
  },lease?.signal));
}
