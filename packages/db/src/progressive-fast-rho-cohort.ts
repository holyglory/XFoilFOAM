import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { SUBSONIC_THROUGH_PRECISE_POLICY } from "./progressive-execution-policy";
import { fastRansCreditSql } from "./progressive-fast-rans-credit";
import {
  FAST_RHO_TAIL_RECIPE, cohortKind, rhoPilot, REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT,
  RHO_TAIL_LIMIT, RhoTailAuthorityError, isRhoCohortPolicy, type RhoCohortPolicy,
} from "./progressive-fast-rho-tail";
import { previousCompactCohort, previousRhoCohort } from "./progressive-fast-rho-predecessor";
import { inspectRhoCohort, type FastRhoTailScope } from "./progressive-fast-rho-tail-policy";
import { assertProgressiveStorageEvidenceRecoveryHost } from "./progressive-storage-recovery-scope";
import { targetedDiagnosticTransaction, TARGETED_DIAGNOSTIC_SHA, TARGETED_DIAGNOSTIC_UUID } from "./progressive-targeted-diagnostic-state";
import { steadyMaintenanceBinding } from "./registered-steady-maintenance";

export { REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT, isRhoCohortPolicy };
export interface FastRhoCohortScope extends FastRhoTailScope {
  scopeSignature: string;
  pilotWindowId: string;
  // Omission preserves the original V4 operator input and digest.
  policy?: RhoCohortPolicy;
  applicationSha256?: string;
}
type Registration = {
  workerInstanceId: string; workerName: string; credentialVersion: number; workerBuild: string | null;
  cpuCapacity: number; cpuBudget: number; maxActivePolarPromises: number;
};
export function cohortRegistration(worker: Registration): Registration {
  const {workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,cpuBudget,maxActivePolarPromises} = worker;
  return {workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,cpuBudget,maxActivePolarPromises};
}
function requireCohort(value: unknown, reason: string): asserts value {
  if (!value) throw new RhoTailAuthorityError("FAST cohort: " + reason);
}

export function validateFastRhoCohort(input: FastRhoCohortScope): FastRhoCohortScope {
  const {policy,applicationSha256,...scope} = input;
  requireCohort(policy===REGISTERED_FINITE_D
    ? typeof applicationSha256==="string" && TARGETED_DIAGNOSTIC_SHA.test(applicationSha256)
    : !Object.hasOwn(input,"applicationSha256"),"only finite D requires an exact reviewed application digest");
  requireCohort((Object.hasOwn(input,"policy") ? isRhoCohortPolicy(policy) : policy===undefined) &&
    Object.keys(scope).sort().join() ===
      "campaignId,epochId,expiresAt,generationId,pilotWindowId,planRevisionId,scopeSignature,solverId,unitIds" &&
    Array.isArray(input.unitIds) && input.unitIds.length>=1 && input.unitIds.length<=96 &&
    new Set(input.unitIds).size===input.unitIds.length &&
    [input.campaignId,input.epochId,input.generationId,input.planRevisionId,input.solverId,input.pilotWindowId,...input.unitIds]
      .every(id=>typeof id==="string" && TARGETED_DIAGNOSTIC_UUID.test(id)) &&
    typeof input.scopeSignature==="string" && TARGETED_DIAGNOSTIC_SHA.test(input.scopeSignature) &&
    typeof input.expiresAt==="string" && Number.isFinite(Date.parse(input.expiresAt)) &&
    new Date(input.expiresAt).toISOString()===input.expiresAt,
    "exact pilot, paused scope, UTC expiry and 1–96 distinct unit IDs required");
  return {...scope,...(policy && policy!==REGISTERED_RHO_COHORT ? {policy} : {}),
    ...(policy===REGISTERED_FINITE_D ? {applicationSha256} : {}),unitIds:[...scope.unitIds]};
}

// A completed window is not scientific proof. Require the exact v3 list, every
// original spend, its execution and stop, and the same current archived FAST
// credit used by the planner. Only the operator paths reconstruct this proof.
async function previousPilot(db: DB, s: FastRhoCohortScope) {
  const [pilot] = await db.execute(sql`
    SELECT w.plan,w.plan_sha256,p.review,p.review_sha256
    FROM registered_short_work_only_windows w
    JOIN progressive_fast_rho_tail_policies p ON p.review_sha256=w.plan->>'rhoReviewSha256'
      AND p.solver_id=w.solver_id AND p.generation_id=${s.generationId}::uuid
      AND p.plan_revision_id=${s.planRevisionId}::uuid
    WHERE w.id=${s.pilotWindowId}::uuid AND w.solver_id=${s.solverId}::uuid AND w.ended_at IS NOT NULL
      AND w.plan->>'policy'='paused-fast-pilot-only-v3' AND w.plan->'version'='3'::jsonb
      AND w.plan->>'generationId'=p.generation_id::text AND w.plan->>'solverId'=w.solver_id::text
      AND w.plan->>'campaignId'=${s.campaignId} AND w.plan->>'epochId'=${s.epochId}
      AND w.plan->>'planRevisionId'=p.plan_revision_id::text AND p.review->>'recipe'=${FAST_RHO_TAIL_RECIPE}
      AND p.review#>>'{scope,campaignId}'=${s.campaignId} AND p.review#>>'{scope,epochId}'=${s.epochId}
      AND p.review#>>'{scope,planRevisionId}'=p.plan_revision_id::text
      AND w.plan->'rhoUnitIds'=p.review#>'{scope,unitIds}'`);
  requireCohort(pilot && analysisContentHash(pilot.plan)===pilot.plan_sha256 &&
    analysisContentHash(pilot.review)===pilot.review_sha256,"closed exact v3 rho-tail pilot required");
  const units = (pilot.review as {units: {unitId:string; recipeId:string}[]}).units;
  const rows = await db.execute(sql`
    SELECT permit.unit_id,permit.position,permit.recipe_id,a.token,a.sim_job_id,e.result_attempt_id,e.evidence_signature,
      d.content_signature,st.proof_signature,ar.id AS archive_id,ar.blob_id,
      ${fastRansCreditSql()} AS eligible
    FROM progressive_fast_rho_tail_grants permit
    JOIN progressive_fast_rho_tail_claims spent USING(unit_id)
    JOIN progressive_cfd_attempts a ON a.token=spent.attempt_token AND a.unit_id=permit.unit_id
      AND a.outcome='complete' AND a.execution_recipe_id=permit.recipe_id AND a.finished_at IS NOT NULL
    JOIN progressive_cfd_units unit ON unit.id=permit.unit_id AND unit.attempts=1
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.request_payload->>'fastPilotWindowId'=${s.pilotWindowId}
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.solver_id=${s.solverId}::uuid
    JOIN progressive_cfd_execution_stops st ON st.sim_job_id=j.id
    JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
    JOIN solver_evidence_archives ar ON ar.result_attempt_id=e.result_attempt_id AND ar.state='current'
    WHERE permit.review_sha256=${pilot.review_sha256} AND generation.id=${s.generationId}::uuid
    ORDER BY permit.position LIMIT 9`);
  requireCohort(Array.isArray(units) && units.length>=1 && units.length<=RHO_TAIL_LIMIT &&
    rows.length===units.length && rows.every((r,i)=>r.position===i && r.unit_id===units[i].unitId &&
      r.recipe_id===units[i].recipeId && r.eligible===true) &&
    analysisContentHash(units.map(u=>u.unitId))===analysisContentHash((pilot.plan as {rhoUnitIds:string[]}).rhoUnitIds),
    "every previous tail grant must have spent, accepted, stopped and current evidence");
  return {pilotReviewSha256:String(pilot.review_sha256),pilotProofSha256:analysisContentHash([pilot.plan_sha256,rows])};
}

async function prepare(db: DB, scope: FastRhoCohortScope, lock: boolean) {
  const {unitIds,policy=REGISTERED_RHO_COHORT,...identity} = scope;
  const finite = policy===REGISTERED_FINITE_D;
  const compact = policy===REGISTERED_RHO_COMPACT;
  const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current AND id=${scope.epochId}::uuid FOR SHARE`);
  requireCohort(epoch && await tryProgressiveAdmissionLock(db),"obsolete epoch or admission busy");
  const [current] = await db.execute(sql`
    SELECT g.id FROM progressive_generations g JOIN sim_campaigns c ON c.id=g.campaign_id
    JOIN campaign_fast_pass_policies passes ON passes.campaign_id=c.id AND passes.policy='steady-fast-passes-v1'
    JOIN campaign_progressive_execution_policies ordering ON ordering.campaign_id=c.id AND ordering.policy=${SUBSONIC_THROUGH_PRECISE_POLICY}
    WHERE c.id=${scope.campaignId}::uuid AND c.status='paused' AND g.status='active'
      AND g.id=${scope.generationId}::uuid AND g.epoch_id=${scope.epochId}::uuid
      AND g.scope_signature=${scope.scopeSignature} AND c.current_plan_revision_id=g.plan_revision_id
      AND g.plan_revision_id=${scope.planRevisionId}::uuid AND NOT g.benchmark_only
      AND g.retained_benchmark_campaign_id IS NULL
      AND NOT EXISTS (SELECT FROM progressive_scope_requests r WHERE r.campaign_id=c.id
        AND (r.requested_version<>r.processed_version OR r.error IS NOT NULL))
    FOR UPDATE OF c,g NOWAIT FOR SHARE OF passes,ordering NOWAIT`);
  requireCohort(current,"current paused subsonic FAST plan required");
  const worker = await steadyMaintenanceBinding(db,scope.solverId,new Date(scope.expiresAt));
  requireCohort(worker && (finite ? worker.capabilities.fastFiniteDGatewayVersion===1 &&
    !!worker.capabilities.fastFiniteDEngineBuild && !!worker.plan.workerBuild &&
    worker.plan.cpuCapacity===96 && worker.plan.cpuBudget===96 : worker.capabilities.fastRhoTailGatewayVersion===1) &&
    (!compact || worker.capabilities.fastRhoTailV2GatewayVersion===2) &&
    worker.plan.maxActivePolarPromises>0 && worker.plan.cpuCapacity>0,"registered rho gateway or capacity unavailable");
  const pilot = await (finite ? previousCompactCohort : compact ? previousRhoCohort : previousPilot)(db,scope);
  const members = await inspectRhoCohort(db,scope,lock,cohortKind(policy));
  const units = members.map(m=>m.receipt);
  requireCohort(new Set(units.map(u=>u.targetId)).size===units.length,"one unit per target required");
  const memberHashes = units.map(receipt=>analysisContentHash(receipt));
  const header = {...identity,policy,recipe:rhoPilot(cohortKind(policy)).recipe,...pilot,
    ...(finite ? {engineBuild:worker.capabilities.fastFiniteDEngineBuild!} : {}),
    worker:cohortRegistration(worker.plan),memberCount:units.length,membersSha256:analysisContentHash(memberHashes)};
  return {review:{header,units},reviewSha256:analysisContentHash(header),memberHashes};
}

export type RhoCohortHeader = Awaited<ReturnType<typeof prepare>>["review"]["header"];

// The signed header is constant size. Do not fetch any member list on a
// heartbeat, claim, execution binding, start or terminal receipt.
export async function rhoCohortHeader(db: DB, digest: string, solverId: string, until: Date, observation: boolean) {
  if (!TARGETED_DIAGNOSTIC_SHA.test(digest)) return null;
  const [row] = await db.execute(sql`
    SELECT c.header FROM progressive_fast_rho_cohorts c
    JOIN progressive_generations g ON g.id=c.generation_id AND g.plan_revision_id=c.plan_revision_id
    JOIN sim_campaigns campaign ON campaign.id=g.campaign_id
    WHERE c.review_sha256=${digest} AND c.solver_id=${solverId}::uuid
      AND c.expires_at>=${until.toISOString()}::timestamptz
      AND c.header->>'campaignId'=campaign.id::text AND c.header->>'epochId'=g.epoch_id::text
      ${observation ? sql`` : sql`AND c.expires_at>clock_timestamp() AND campaign.status='paused'
        AND campaign.current_plan_revision_id=g.plan_revision_id AND g.status='active'
        AND g.scope_signature=c.header->>'scopeSignature' AND NOT g.benchmark_only
        AND g.retained_benchmark_campaign_id IS NULL
        AND EXISTS (SELECT FROM calculation_epochs e WHERE e.id=g.epoch_id AND e.current)
        AND EXISTS (SELECT FROM campaign_fast_pass_policies p WHERE p.campaign_id=campaign.id AND p.policy='steady-fast-passes-v1')
        AND EXISTS (SELECT FROM campaign_progressive_execution_policies e
          WHERE e.campaign_id=campaign.id AND e.policy=${SUBSONIC_THROUGH_PRECISE_POLICY})
        AND NOT EXISTS (SELECT FROM progressive_scope_requests r WHERE r.campaign_id=campaign.id
          AND (r.requested_version<>r.processed_version OR r.error IS NOT NULL))
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)`}`);
  const h = row?.header as RhoCohortHeader | undefined;
  return h && isRhoCohortPolicy(h.policy) && analysisContentHash(h)===digest &&
    h.recipe===rhoPilot(cohortKind(h.policy)).recipe ? h : null;
}

// Operator window preview/open only. Require a fully intact approval with no
// previous spend, and re-prove the predecessor and the current nominations.
export async function checkUnopenedRhoCohort(db: DB, digest: string, solverId: string, until: Date) {
  const h = await rhoCohortHeader(db,digest,solverId,until,false);
  requireCohort(h,"missing or closed cohort");
  const rows = await db.execute(sql`
    SELECT m.unit_id,m.position,m.receipt_sha256,m.receipt
    FROM progressive_fast_rho_cohort_members m JOIN progressive_fast_rho_cohorts c USING(review_sha256)
    WHERE m.review_sha256=${digest} AND m.attempt_token IS NULL
      AND m.receipt_sha256=c.member_hashes[m.position+1]
    ORDER BY m.position LIMIT 97`);
  const hashes = rows.map(r=>analysisContentHash(r.receipt));
  requireCohort(rows.length===h.memberCount && rows.every((r,i)=>r.position===i && hashes[i]===r.receipt_sha256) &&
    analysisContentHash(hashes)===h.membersSha256,"incomplete or previously spent cohort");
  const scope = {...h,unitIds:rows.map(r=>String(r.unit_id))};
  const finite = h.policy===REGISTERED_FINITE_D;
  const compact = h.policy===REGISTERED_RHO_COMPACT;
  const pilot = await (finite ? previousCompactCohort : compact ? previousRhoCohort : previousPilot)(db,scope);
  requireCohort(pilot.pilotReviewSha256===h.pilotReviewSha256 &&
    pilot.pilotProofSha256===h.pilotProofSha256,"previous pilot evidence changed");
  const members = await inspectRhoCohort(db,scope,false,cohortKind(h.policy));
  requireCohort(members.every((m,i)=>analysisContentHash(m.receipt)===hashes[i]),"approved nominations changed");
}

export function previewFastRhoCohort(db: DB, input: FastRhoCohortScope) {
  const scope = validateFastRhoCohort(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    const {review,reviewSha256} = await prepare(tx,scope,false);
    return {review,reviewSha256};
  });
}

async function stored(db: DB, scope: FastRhoCohortScope, digest: string) {
  requireCohort(typeof digest==="string" && TARGETED_DIAGNOSTIC_SHA.test(digest),"review digest required");
  const [row] = await db.execute(sql`
    SELECT c.header,c.review_sha256,c.expires_at>clock_timestamp() AND d.review_sha256 IS NULL AS enabled,
      to_jsonb(ARRAY(SELECT unit_id FROM progressive_fast_rho_cohort_members m
        WHERE m.review_sha256=c.review_sha256 ORDER BY position LIMIT 97)) AS ids
    FROM progressive_fast_rho_cohorts c LEFT JOIN progressive_fast_rho_cohort_disables d USING(review_sha256)
    WHERE c.plan_revision_id=${scope.planRevisionId}::uuid AND c.header->>'policy'=${scope.policy ?? REGISTERED_RHO_COHORT}`);
  if (!row) return null;
  const h = row.header as RhoCohortHeader;
  requireCohort(row.review_sha256===digest && analysisContentHash(h)===digest &&
    analysisContentHash(scope)===analysisContentHash({...(h.policy!==REGISTERED_RHO_COHORT ? {policy:h.policy} : {}),
      ...(h.policy===REGISTERED_FINITE_D ? {applicationSha256:h.applicationSha256} : {}),
      campaignId:h.campaignId,epochId:h.epochId,
      generationId:h.generationId,planRevisionId:h.planRevisionId,solverId:h.solverId,pilotWindowId:h.pilotWindowId,
      scopeSignature:h.scopeSignature,expiresAt:h.expiresAt,unitIds:row.ids}),"different cohort or unit order");
  return {reviewSha256:digest,enabled:row.enabled===true,activated:false};
}

export function activateFastRhoCohort(db: DB, input: FastRhoCohortScope, digest: string) {
  const s = validateFastRhoCohort(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    const replay = await stored(tx,s,digest);
    if (replay) return replay;
    const {review,reviewSha256,memberHashes} = await prepare(tx,s,true);
    requireCohort(reviewSha256===digest,"review changed");
    await tx.execute(sql`INSERT INTO progressive_fast_rho_cohorts
      (review_sha256,plan_revision_id,generation_id,solver_id,pilot_window_id,pilot_review_sha256,
       predecessor_review_sha256,header,member_hashes,expires_at)
      VALUES (${digest},${s.planRevisionId}::uuid,${s.generationId}::uuid,${s.solverId}::uuid,${s.pilotWindowId}::uuid,
        ${s.policy && s.policy!==REGISTERED_RHO_COHORT ? null : review.header.pilotReviewSha256},
        ${s.policy && s.policy!==REGISTERED_RHO_COHORT ? review.header.pilotReviewSha256 : null},
        ${JSON.stringify(review.header)}::jsonb,${sql.param(memberHashes)}::text[],${s.expiresAt}::timestamptz)`);
    const grants = await tx.execute(sql`INSERT INTO progressive_fast_rho_cohort_members
      (unit_id,review_sha256,position,work_id,target_id,receipt,receipt_sha256)
      SELECT (r->>'unitId')::uuid,${digest},i-1,(r->>'workId')::uuid,r->>'targetId',r,c.member_hashes[i]
      FROM progressive_fast_rho_cohorts c CROSS JOIN
        jsonb_array_elements(${JSON.stringify(review.units)}::jsonb) WITH ORDINALITY AS members(r,i)
      WHERE c.review_sha256=${digest} AND c.expires_at>clock_timestamp() RETURNING unit_id`);
    requireCohort(grants.length===s.unitIds.length,"approval expired");
    return {reviewSha256,activated:true,enabled:true};
  });
}

export function disableFastRhoCohort(db: DB, input: FastRhoCohortScope, digest: string) {
  const s = validateFastRhoCohort(input);
  return targetedDiagnosticTransaction(db,async tx=>{
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    // Keep withdrawal possible after expiry or source replacement. Serialize
    // with both the paused claim and the last pre-start authorization check.
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${s.campaignId}::uuid FOR UPDATE`);
    requireCohort(await stored(tx,s,digest),"no matching approval");
    const rows = await tx.execute(sql`INSERT INTO progressive_fast_rho_cohort_disables(review_sha256)
      VALUES (${digest}) ON CONFLICT DO NOTHING RETURNING review_sha256`);
    return {reviewSha256:digest,disabled:rows.length===1,enabled:false};
  });
}
