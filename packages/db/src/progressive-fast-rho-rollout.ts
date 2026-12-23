import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { SUBSONIC_THROUGH_PRECISE_POLICY } from "./progressive-execution-policy";
import { cohortRegistration } from "./progressive-fast-rho-cohort";
import { successfulCompactCohort } from "./progressive-fast-rho-predecessor";
import { ORDINARY_FAST_RHO_ROLLOUT } from "./progressive-fast-rho-rollout-binding";
import { FAST_RHO_TAIL_RECIPE_V2, REGISTERED_RHO_COMPACT, RhoTailAuthorityError } from "./progressive-fast-rho-tail";
import { inspectOrdinaryCompactUnit, type FastRhoTailScope } from "./progressive-fast-rho-tail-policy";
import type { FastRhoRolloutBinding, ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import { assertProgressiveStorageEvidenceRecoveryHost } from "./progressive-storage-recovery-scope";
import { targetedDiagnosticTransaction, TARGETED_DIAGNOSTIC_SHA, TARGETED_DIAGNOSTIC_UUID,
  sameDiagnosticValue as same } from "./progressive-targeted-diagnostic-state";
import { steadyMaintenanceBinding } from "./registered-steady-maintenance";

export interface FastRhoRolloutScope extends Omit<FastRhoTailScope,"unitIds"> {
  scopeSignature: string;
  pilotWindowId: string;
  engineBuild: string;
  applicationSha256: string;
  maxAttempts: number;
  maxSuccesses: number;
  maxInFlight: number;
}

function check(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new RhoTailAuthorityError("Ordinary compact FAST: "+reason);
}

export function validateFastRhoRollout(s: FastRhoRolloutScope) {
  check(Object.keys(s).sort().join()===
    "applicationSha256,campaignId,engineBuild,epochId,expiresAt,generationId,maxAttempts,maxInFlight,maxSuccesses,pilotWindowId,planRevisionId,scopeSignature,solverId" &&
    [s.campaignId,s.generationId,s.epochId,s.solverId,s.planRevisionId,s.pilotWindowId]
      .every(id=>typeof id==="string" && TARGETED_DIAGNOSTIC_UUID.test(id)) &&
    [s.scopeSignature,s.applicationSha256].every(id=>typeof id==="string" && TARGETED_DIAGNOSTIC_SHA.test(id)) &&
    typeof s.engineBuild==="string" && /^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(s.engineBuild) &&
    typeof s.expiresAt==="string" && Number.isFinite(Date.parse(s.expiresAt)) &&
    s.expiresAt===new Date(s.expiresAt).toISOString() &&
    [s.maxAttempts,s.maxSuccesses,s.maxInFlight].every(n=>Number.isSafeInteger(n) && n>=1) &&
    s.maxAttempts<=96 && s.maxSuccesses<=s.maxAttempts && s.maxInFlight<=Math.min(8,s.maxSuccesses),
    "exact scope, runtime, deadline and bounded limits required");
  return {...s};
}

async function currentWorker(db:DB,s:FastRhoRolloutScope,live:boolean) {
  const [scope] = await db.execute(sql`
    SELECT g.id FROM progressive_generations g JOIN sim_campaigns c ON c.id=g.campaign_id
    JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
    JOIN campaign_fast_pass_policies passes ON passes.campaign_id=c.id AND passes.policy='steady-fast-passes-v1'
    JOIN campaign_progressive_execution_policies ordering ON ordering.campaign_id=c.id AND ordering.policy=${SUBSONIC_THROUGH_PRECISE_POLICY}
    JOIN registered_remote_solvers worker ON worker.id=${s.solverId}::uuid
    JOIN registered_short_work_only_windows prior ON prior.solver_id=worker.id AND prior.id=${s.pilotWindowId}::uuid
      AND prior.ended_at IS NOT NULL AND prior.plan->>'policy'=${REGISTERED_RHO_COMPACT}
      AND EXISTS (SELECT FROM progressive_fast_rho_cohort_disables disabled
        WHERE disabled.review_sha256=prior.plan->>'cohortReviewSha256' AND disabled.disabled_at<=prior.ended_at)
      AND prior.plan->>'workerInstanceId'=worker.instance_id::text
      AND prior.plan->>'credentialVersion'=worker.credential_version::text
    WHERE c.id=${s.campaignId}::uuid AND ${live ? sql`c.status IN ('active','attention')` : sql`c.status='paused'`}
      AND c.current_plan_revision_id=g.plan_revision_id AND g.id=${s.generationId}::uuid AND g.status='active'
      AND g.scope_signature=${s.scopeSignature} AND g.plan_revision_id=${s.planRevisionId}::uuid AND e.id=${s.epochId}::uuid
      AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
      AND NOT EXISTS (SELECT FROM progressive_scope_requests r WHERE r.campaign_id=c.id
        AND (r.requested_version<>r.processed_version OR r.error IS NOT NULL))
      AND NOT EXISTS (SELECT FROM registered_short_work_only_windows other WHERE other.solver_id=worker.id
        AND other.ended_at IS NULL AND (other.expires_at>clock_timestamp() OR other.plan->>'version' IN ('3','4','5','6','7')))
      AND EXISTS (SELECT FROM sync_api_permissions WHERE data_type='sweeps' AND can_fetch)
      AND EXISTS (SELECT FROM sync_api_permissions WHERE data_type='polars' AND can_push)
    FOR SHARE OF c,g,passes,ordering,worker SKIP LOCKED`);
  if (!scope) {
    if (!live) throw new RhoTailAuthorityError("Ordinary compact FAST requires current paused scope, closed V5 and sync ownership");
    return null;
  }
  const worker = await steadyMaintenanceBinding(db,s.solverId,new Date(s.expiresAt));
  if (!worker || !worker.plan.workerBuild?.trim() || worker.plan.maxActivePolarPromises<1 || worker.plan.cpuCapacity<1 ||
      worker.capabilities.fastRhoRolloutVersion!==1 || worker.capabilities.fastRhoRolloutEngineBuild!==s.engineBuild ||
      (live && (worker.capabilities.fastRhoTailV2Version!==2 || worker.capabilities.fastGasProjectionVersion!==1))) return null;
  return {...cohortRegistration(worker.plan),engine:worker.capabilities.engine,executionPools:worker.capabilities.executionPools};
}

async function review(db:DB,s:FastRhoRolloutScope) {
  const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
  check(epoch?.id===s.epochId && await tryProgressiveAdmissionLock(db),"obsolete epoch or admission busy");
  const [campaign] = await db.execute(sql`SELECT id FROM sim_campaigns WHERE id=${s.campaignId}::uuid FOR UPDATE NOWAIT`);
  const worker = campaign && await currentWorker(db,s,false);
  check(worker,"matching gateway build, ordinary protocol, fresh registration and bounded expiry required");
  const proof = await successfulCompactCohort(db,s);
  const header = {...s,policy:ORDINARY_FAST_RHO_ROLLOUT,recipe:FAST_RHO_TAIL_RECIPE_V2,worker,...proof,
    maxFailures:1,activeSeconds:900,version:1};
  return {header,reviewSha256:analysisContentHash(header)};
}
type Header = Awaited<ReturnType<typeof review>>["header"];

export function previewFastRhoRollout(db:DB,input:FastRhoRolloutScope) {
  const scope = validateFastRhoRollout(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    return review(tx,scope);
  });
}

function requireDigest(digest:string) {
  check(typeof digest==="string" && TARGETED_DIAGNOSTIC_SHA.test(digest),"review SHA-256 required");
}

async function stored(tx:DB,s:FastRhoRolloutScope,digest:string) {
  requireDigest(digest);
  const [row] = await tx.execute(sql`
    SELECT r.header,r.review_sha256,r.expires_at>clock_timestamp() AS fresh,d.reason
    FROM progressive_fast_rho_rollouts r LEFT JOIN progressive_fast_rho_rollout_disables d USING(review_sha256)
    WHERE r.plan_revision_id=${s.planRevisionId}::uuid`);
  if (!row) return null;
  const header = row.header as Header;
  check(row.review_sha256===digest && analysisContentHash(header)===digest && same({...header,...s},header),
    "different authorization already owns this plan");
  return {header,reviewSha256:digest,withdrawn:row.reason??null,fresh:row.fresh===true};
}

export function activateFastRhoRollout(db:DB,input:FastRhoRolloutScope,digest:string) {
  const s = validateFastRhoRollout(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    if (await stored(tx,s,digest)) return {reviewSha256:digest,activated:false};
    const {header,reviewSha256} = await review(tx,s);
    check(reviewSha256===digest,"verified V5 evidence, limits or worker changed");
    await tx.execute(sql`INSERT INTO progressive_fast_rho_rollouts
      (review_sha256,plan_revision_id,generation_id,solver_id,pilot_window_id,pilot_review_sha256,header,expires_at)
      VALUES (${digest},${s.planRevisionId}::uuid,${s.generationId}::uuid,${s.solverId}::uuid,${s.pilotWindowId}::uuid,
        ${header.pilotReviewSha256},${JSON.stringify(header)}::jsonb,${s.expiresAt}::timestamptz)`);
    await tx.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
    return {reviewSha256,activated:true};
  });
}

export function disableFastRhoRollout(db:DB,input:FastRhoRolloutScope,digest:string) {
  const s = validateFastRhoRollout(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    // Withdrawal remains possible after expiry, hardware or plan changes.
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${s.campaignId}::uuid FOR UPDATE`);
    check(await stored(tx,s,digest),"no matching approval");
    const rows = await tx.execute(sql`INSERT INTO progressive_fast_rho_rollout_disables(review_sha256,reason)
      VALUES (${digest},'operator') ON CONFLICT DO NOTHING RETURNING review_sha256`);
    if (rows.length) await tx.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
    return {reviewSha256:digest,disabled:rows.length===1};
  });
}

export function inspectFastRhoRollout(db:DB,input:FastRhoRolloutScope,digest:string) {
  const s = validateFastRhoRollout(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    const activation = await stored(tx,s,digest);
    check(activation,"no matching approval");
    const members = await tx.execute(sql`
      SELECT m.position,m.receipt,m.receipt_sha256,m.attempt_token,m.claimed_at,a.outcome,a.sim_job_id,a.finished_at,
        a.execution_recipe_id,d.content_signature,st.proof_signature
      FROM progressive_fast_rho_rollout_members m JOIN progressive_cfd_attempts a ON a.token=m.attempt_token
      LEFT JOIN progressive_remote_dispatches d ON d.sim_job_id=a.sim_job_id
      LEFT JOIN progressive_cfd_execution_stops st ON st.sim_job_id=a.sim_job_id
      WHERE m.review_sha256=${digest} ORDER BY m.position LIMIT 97`);
    check(members.length<=s.maxAttempts && members.every((m,i)=>m.position===i && analysisContentHash(m.receipt)===m.receipt_sha256),
      "usage receipts changed");
    return {...activation,members};
  });
}

// Keep this independent of pilot registration. A policy never supplies a
// candidate. It can only specialize an already locked ordinary nomination.
async function livePolicy(db:DB,solverId:string,generationId:string,claim:boolean) {
  const [policy] = await db.execute(sql`
    SELECT r.review_sha256,r.header FROM progressive_fast_rho_rollouts r
    WHERE r.solver_id=${solverId}::uuid AND r.generation_id=${generationId}::uuid AND r.expires_at>clock_timestamp()
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_rollout_disables d WHERE d.review_sha256=r.review_sha256)
    ${claim ? sql`FOR UPDATE OF r SKIP LOCKED` : sql`FOR SHARE OF r SKIP LOCKED`}`);
  if (!policy) return null;
  const header = policy.header as Header;
  const digest = String(policy.review_sha256);
  check(analysisContentHash(header)===digest && header.policy===ORDINARY_FAST_RHO_ROLLOUT &&
    header.solverId===solverId && header.generationId===generationId && header.recipe===FAST_RHO_TAIL_RECIPE_V2,
    "policy digest or owner changed");
  const worker = await currentWorker(db,header,true);
  if (!worker || !same(worker,header.worker)) return null;
  const [usage] = await db.execute(sql`
    SELECT count(*)::int AS issued,count(*) FILTER (WHERE a.outcome='running')::int AS running
    FROM progressive_fast_rho_rollout_members m
    JOIN progressive_cfd_attempts a ON a.token=m.attempt_token AND a.unit_id=m.unit_id
    WHERE m.review_sha256=${digest}
    HAVING NOT EXISTS (SELECT FROM progressive_fast_rho_rollout_disables d WHERE d.review_sha256=${digest})
      AND count(*) FILTER (WHERE NOT ((a.outcome='running' AND a.finished_at IS NULL)
      OR (a.outcome='complete' AND a.finished_at IS NOT NULL)))=0`);
  if (!usage) return null;
  const issued = Number(usage.issued);
  // Each in-flight attempt reserves one possible success. Starts of those
  // members remain legal at (but never above) the reservation limit.
  if (issued+Number(claim)>Math.min(header.maxAttempts,header.maxSuccesses) ||
      Number(usage.running)+Number(claim)>header.maxInFlight) return null;
  return {header,digest,issued};
}

export async function ordinaryCompactOffer(db:DB,solverId:string,generationId:string,unitId:string) {
  const policy = await livePolicy(db,solverId,generationId,true);
  if (!policy) return null;
  try {
    const {variant,receipt} = await inspectOrdinaryCompactUnit(db,policy.header,unitId);
    const binding:FastRhoRolloutBinding = {version:1,reviewSha256:policy.digest,
      receiptSha256:analysisContentHash(receipt),engineBuild:policy.header.engineBuild,
      applicationSha256:policy.header.applicationSha256};
    return {variant,receipt,binding,position:policy.issued};
  } catch (error) {
    // An ordinary candidate need not have the V5 geometry/history. The caller
    // still independently rechecks its unmodified ordinary offer before lease.
    if (error instanceof RhoTailAuthorityError) return null;
    throw error;
  }
}

export async function spendOrdinaryCompact(db:DB,offer:NonNullable<Awaited<ReturnType<typeof ordinaryCompactOffer>>>,token:string) {
  const {binding,receipt,position} = offer;
  await db.execute(sql`INSERT INTO progressive_fast_rho_rollout_members
    (unit_id,review_sha256,position,work_id,target_id,receipt,receipt_sha256,attempt_token)
    VALUES (${receipt.unitId}::uuid,${binding.reviewSha256},${position},${receipt.workId}::uuid,
      ${receipt.targetId},${JSON.stringify(receipt)}::jsonb,${binding.receiptSha256},${token}::uuid)`);
}

// Under the solver/campaign locks on dispatch and every /start (including
// retries of that endpoint). The original deadline also caps the start token.
export async function ordinaryCompactDeadline(db:DB,envelope:ProgressiveRemoteExecutionEnvelope) {
  const {solverId,fastRhoRollout:binding,scope} = envelope;
  const policy = await livePolicy(db,solverId,scope.generationId,false);
  if (!binding || !policy || policy.digest!==binding.reviewSha256 || binding.engineBuild!==policy.header.engineBuild ||
      binding.applicationSha256!==policy.header.applicationSha256 ||
      scope.epochId!==policy.header.epochId || scope.units.length!==1 || scope.units[0].activeBudgetSeconds!==900) return null;
  const [member] = await db.execute(sql`
    SELECT m.receipt FROM progressive_fast_rho_rollout_members m
    JOIN progressive_cfd_attempts a ON a.unit_id=m.unit_id AND a.token=m.attempt_token
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.id=${scope.executionId}::uuid
      AND j.request_payload->'fastRhoRollout'=${JSON.stringify(binding)}::jsonb
      AND NOT (j.request_payload ? 'fastPilotWindowId') AND j.admission_cpu_slots=1
    WHERE m.unit_id=${scope.units[0].unitId}::uuid AND m.review_sha256=${policy.digest}
      AND m.attempt_token=${scope.units[0].token}::uuid AND a.outcome='running' AND a.finished_at IS NULL
      AND m.receipt_sha256=${binding.receiptSha256} AND m.receipt->>'recipeId'=${scope.recipeId}
      AND m.target_id=${scope.targetId} AND ${policy.header.expiresAt}::timestamptz>clock_timestamp()`);
  if (!member || analysisContentHash(member.receipt)!==binding.receiptSha256) return null;
  return Date.parse(policy.header.expiresAt);
}
