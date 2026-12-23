import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { sql } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { steadyMaintenanceBinding, type SteadyMaintenanceBinding } from "./registered-steady-maintenance";
import { observedProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";
import type { registeredRemoteSolvers } from "./schema";
import { isPaidWake, paidWakeCapacity, PAID_WAKE_SUCCESSOR, PAID_WAKE_SUCCESSOR_LIMIT } from "./progressive-fast-wake-history";
import { stablePilotCapabilities, wakeWorkerSha256 } from "./progressive-fast-wake-predecessor";
import { FAST_WAKE_MESHER, FAST_WAKE_REVIEW_LIMIT } from "./progressive-fast-wake";
import { gasSelectorRequestVersion, rhoTailRequestVersion, rhoPilot, type RhoPilotKind, RHO_TAIL_LIMIT } from "./progressive-fast-rho-tail";
import type { ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import { isFastFiniteDRequest } from "../../engine-client/src/fast-rho-tail";
import { isFastWakeRequestV1 } from "../../engine-client/src/fast-wake";
import { pilotDispatchesClosed } from "./registered-fast-pilot-drain";
import { cohortRegistration, REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT, rhoCohortHeader } from "./progressive-fast-rho-cohort";
import { FIRST_WAKE_POLICY, firstWakeHasRoom } from "./progressive-first-wake";
import { readFirstWakeReview, firstWakeWorker } from "./progressive-first-wake-policy";

export const REGISTERED_FAST_PILOT = "paused-fast-pilot-only-v3";
export interface FastPilotReviews {
  firstWakeReviewSha256?: string;
  cohortReviewSha256?: string;
  wakeReviewSha256?: string | null;
  rhoReviewSha256?: string | null;
  gasReviewSha256?: string | null;
  gasV2ReviewSha256?: string | null;
}

// Expiry closes permission to start. Only an explicit end releases exclusivity.
// Also hold on a partially malformed tag, before interpreting the plan itself.
export const fastPilotFenceSql = sql`(plan->>'version' IN ('3','4','5','6','7') OR
  plan->>'policy' IN (${REGISTERED_FAST_PILOT},${REGISTERED_RHO_COHORT},${REGISTERED_RHO_COMPACT},${REGISTERED_FINITE_D},${FIRST_WAKE_POLICY}))`;

type PilotKind = "wake" | RhoPilotKind;
const table = (kind: PilotKind, name: "policies" | "disables" | "claims" | "grants") =>
  kind==="wake" ? sql.identifier(`progressive_fast_wake_${name}`) : rhoPilot(kind)[name];

type Purpose = "admission" | "observation";
async function reviewedList(db: DB, kind: PilotKind, digest: string, solverId: string, until: Date, purpose: Purpose) {
  if (!/^[0-9a-f]{64}$/.test(digest)) return null;
  const [row] = await db.execute(sql`
    SELECT policy.review, generation.scope_signature, campaign.id AS campaign_id, generation.id AS generation_id,
      epoch.id AS epoch_id, generation.plan_revision_id,
      to_jsonb(ARRAY(SELECT permit.unit_id FROM ${table(kind,"grants")} permit
        WHERE permit.review_sha256=policy.review_sha256 ORDER BY permit.unit_id LIMIT ${kind==="wake" ? PAID_WAKE_SUCCESSOR_LIMIT+1 : 9})) AS ids
    FROM ${table(kind,"policies")} policy
    JOIN progressive_generations generation ON generation.id=policy.generation_id
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id ${purpose==="observation" ? sql`` : sql`AND epoch.current`}
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
    JOIN campaign_fast_pass_policies passes ON passes.campaign_id=campaign.id AND passes.policy='steady-fast-passes-v1'
    WHERE policy.review_sha256=${digest} AND policy.solver_id=${solverId}::uuid
      AND policy.expires_at>=${until.toISOString()}::timestamptz
      AND policy.expires_at=(policy.review#>>'{scope,expiresAt}')::timestamptz
      ${purpose==="observation" ? sql`` : sql`AND policy.expires_at>clock_timestamp()
        AND NOT EXISTS (SELECT FROM ${table(kind,"disables")} closed WHERE closed.review_sha256=policy.review_sha256)
        AND generation.status='active' AND NOT generation.benchmark_only AND generation.retained_benchmark_campaign_id IS NULL
        AND campaign.status='paused' AND campaign.current_plan_revision_id=generation.plan_revision_id
        AND NOT EXISTS (SELECT FROM progressive_scope_requests pending WHERE pending.campaign_id=campaign.id
          AND (pending.requested_version>pending.processed_version OR pending.error IS NOT NULL))`}
  `);
  if (!row) return null;
  const review = row.review as {scope?: Record<string, unknown>; predecessor?: {workerSha256:string}; units?: {unitId:string}[]; mesher?:string; recipe?:string};
  const ids = review.scope?.unitIds;
  const successor = kind==="wake" && review.scope?.history===PAID_WAKE_SUCCESSOR;
  if (successor && (!review.predecessor?.workerSha256 ||
      (purpose==="admission" && review.scope?.scopeSignature!==row.scope_signature))) return null;
  if (analysisContentHash(review)!==digest || review.scope?.solverId!==solverId ||
      review.scope.campaignId!==row.campaign_id || review.scope.generationId!==row.generation_id ||
      review.scope.planRevisionId!==row.plan_revision_id || review.scope.epochId!==row.epoch_id ||
      (kind==="wake" ? review.mesher!==FAST_WAKE_MESHER : review.recipe!==rhoPilot(kind).recipe) ||
      !Array.isArray(ids) || !ids.length || ids.length>(successor ? PAID_WAKE_SUCCESSOR_LIMIT : kind==="wake" ? FAST_WAKE_REVIEW_LIMIT : RHO_TAIL_LIMIT) ||
      !Array.isArray(review.units) || review.units.length!==ids.length ||
      !review.units.every((entry,index) => entry.unitId===ids[index]) ||
      analysisContentHash([...ids].sort())!==analysisContentHash(row.ids)) return null;
  if (kind==="wake" && "history" in review.scope && !isPaidWake(review.scope.history)) return null;
  return { paidWake:kind==="wake" && isPaidWake(review.scope.history),
    previousWorker:successor ? review.predecessor!.workerSha256 : undefined,
    campaignId: String(row.campaign_id), generationId: String(row.generation_id),
    epochId: String(row.epoch_id), planRevisionId: String(row.plan_revision_id), ids: ids as string[] };
}

/** The window restricts existing immutable grants. It cannot grant an attempt.
 * Admission always requires live registration and current, enabled reviews. */
export async function fastPilotBinding(db: DB, solverId: string, until: Date, reviews: FastPilotReviews) {
  const worker = await steadyMaintenanceBinding(db,solverId,until);
  return worker && buildPilotBinding(db,solverId,until,reviews,worker,"admission");
}

type PilotWorker = {
  plan: Pick<SteadyMaintenanceBinding["plan"], "workerInstanceId" | "workerName" | "credentialVersion" |
    "workerBuild" | "cpuCapacity" | "cpuBudget" | "maxActivePolarPromises" | "computePolicy" | "fastCaseMaxActiveSeconds">;
  capabilities: SteadyMaintenanceBinding["capabilities"];
};

async function buildPilotBinding(db: DB, solverId: string, until: Date, reviews: FastPilotReviews,
  worker: PilotWorker, purpose: Purpose) {
  const {wakeReviewSha256: wakeDigest, rhoReviewSha256: rhoDigest, gasReviewSha256: gasDigest} = reviews;
  const v2Digest = reviews.gasV2ReviewSha256;
  const selectorDigest = v2Digest ?? gasDigest;
  const cohortDigest = reviews.cohortReviewSha256;
  const firstDigest = reviews.firstWakeReviewSha256;
  if ((firstDigest!==undefined && (!/^[0-9a-f]{64}$/.test(firstDigest) ||
      [wakeDigest,rhoDigest,gasDigest,v2Digest,cohortDigest].some(v=>v!=null))) ||
      (!wakeDigest && !rhoDigest && !selectorDigest && !cohortDigest && !firstDigest) || (gasDigest && v2Digest) ||
      (cohortDigest!==undefined && (!cohortDigest || [wakeDigest,rhoDigest,gasDigest,v2Digest].some(v=>v!=null))) ||
      (selectorDigest && (wakeDigest || rhoDigest)) ||
      [wakeDigest,rhoDigest,gasDigest,v2Digest].some(value =>
      value!=null && (typeof value!=="string" || !/^[0-9a-f]{64}$/.test(value)))) return null;
  const wake = wakeDigest ? await reviewedList(db,"wake",wakeDigest,solverId,until,purpose) : null;
  const rho = rhoDigest ? await reviewedList(db,"rho_tail",rhoDigest,solverId,until,purpose) : null;
  const gas = selectorDigest ? await reviewedList(db,v2Digest ? "gas_selector_v2" : "gas_selector",
    selectorDigest,solverId,until,purpose) : null;
  const cohort = cohortDigest ? await rhoCohortHeader(db,cohortDigest,solverId,until,purpose==="observation") : null;
  const first = firstDigest ? await readFirstWakeReview(db,firstDigest,solverId,until,purpose==="observation") : null;
  if (firstDigest && (!first || worker.capabilities.fastWakeGatewayVersion!==1 ||
      (purpose==="admission" && worker.capabilities.fastWakeVersion!==1) ||
      analysisContentHash(first.review.worker)!==analysisContentHash(firstWakeWorker({...worker.plan,solverId},worker.capabilities))))
    return null;
  const compact = cohort?.policy===REGISTERED_RHO_COMPACT;
  const finite = cohort?.policy===REGISTERED_FINITE_D;
  if (cohortDigest && (!cohort || (finite ? worker.capabilities.fastFiniteDGatewayVersion!==1 ||
      !cohort.engineBuild || cohort.engineBuild!==worker.capabilities.fastFiniteDEngineBuild ||
      !cohort.applicationSha256 || !/^[0-9a-f]{64}$/.test(cohort.applicationSha256) ||
      worker.plan.cpuCapacity!==96 || worker.plan.cpuBudget!==96 || !worker.plan.workerBuild
      : worker.capabilities.fastRhoTailGatewayVersion!==1) ||
      (compact && worker.capabilities.fastRhoTailV2GatewayVersion!==2) ||
      analysisContentHash(cohort.worker)!==analysisContentHash(cohortRegistration(worker.plan)))) return null;
  const scope = first ? first.review.scope : cohort ?? gas ?? wake ?? rho;
  if (!scope || (wake?.paidWake && rhoDigest) || (wakeDigest && !wake) || (rhoDigest && !rho) ||
      (wake && rho && (wake.generationId!==rho.generationId || wake.ids.some(id=>rho.ids.includes(id))))) return null;
  const {stable,fastWakeVersion,fastRhoTailVersion,fastRhoTailV2Version,fastRhoTailV2GatewayVersion,
    fastGasSelectorVersion,fastGasSelectorGatewayVersion,fastGasSelectorV2Version,fastGasSelectorV2GatewayVersion} =
    stablePilotCapabilities(worker.capabilities);
  if (gas && (v2Digest ? fastGasSelectorV2GatewayVersion!==2 : fastGasSelectorGatewayVersion!==1)) return null;
  const registration = worker.plan;
  const plan = {
    ...(first ? {version:7 as const,policy:FIRST_WAKE_POLICY,firstWakeReviewSha256:firstDigest!,
      capacity:first.review.scope.capacity,scopeSignature:first.review.scope.scopeSignature} : cohort ? {
      ...(finite ? {version:6 as const,policy:REGISTERED_FINITE_D,engineBuild:cohort.engineBuild!,
        applicationSha256:cohort.applicationSha256!} :
        compact ? {version:5 as const,policy:REGISTERED_RHO_COMPACT} : {version:4 as const,policy:REGISTERED_RHO_COHORT}),
      cohortReviewSha256:cohortDigest!,memberCount:cohort.memberCount}
      : {version:3 as const,policy:REGISTERED_FAST_PILOT}),
    solverId, expiresAt: until.toISOString(),
    workerInstanceId: registration.workerInstanceId, workerName: registration.workerName,
    credentialVersion: registration.credentialVersion, workerBuild: registration.workerBuild,
    cpuCapacity: registration.cpuCapacity, cpuBudget: registration.cpuBudget,
    maxActivePolarPromises: registration.maxActivePolarPromises, maxCases: 1,
    computePolicy: registration.computePolicy, maxActiveSeconds: registration.fastCaseMaxActiveSeconds,
    // Pin the required contract, not the transient probe. The corresponding
    // worker readiness above is only emitted after a fresh positive probe.
    workerCapabilitiesSha256: analysisContentHash({...stable, ...(v2Digest ? {fastGasSelectorV2GatewayVersion} : gas ? {fastGasSelectorGatewayVersion} : {}),
      ...(compact ? {fastRhoTailV2GatewayVersion} : {}),
      ...(finite ? {fastFiniteDGatewayVersion:1,engineBuild:cohort.engineBuild} :
        gas || rho || cohort ? {requiredGasProjectionVersion:1} : {})}),
    campaignId:scope.campaignId,epochId:scope.epochId,generationId:scope.generationId,planRevisionId:scope.planRevisionId,
    wakeReviewSha256:wakeDigest ?? null, wakeUnitIds:first?.review.scope.unitIds ?? wake?.ids ?? [],
    rhoReviewSha256:rhoDigest ?? null, rhoUnitIds:rho?.ids ?? [],
    ...(gasDigest ? {gasReviewSha256:gasDigest} : {}),
    ...(v2Digest ? {gasV2ReviewSha256:v2Digest} : {}),
    ...(gas ? {gasUnitIds:gas.ids} : {}),
  } as const;
  if (wake?.previousWorker && (plan.version!==3 || wakeWorkerSha256(plan)!==wake.previousWorker)) return null;
  return {plan,fastFiniteDVersion:worker.capabilities.fastFiniteDVersion,wakeSuccessor:!!wake?.previousWorker,fastWakeVersion,fastRhoTailVersion,fastRhoTailV2Version,fastGasSelectorVersion,fastGasSelectorV2Version};
}

export type FastPilotBinding = NonNullable<Awaited<ReturnType<typeof fastPilotBinding>>>;

/** Observation only, for the authenticated heartbeat's unended dedicated window.
 * Rebuild the immutable binding even after expiry or withdrawal. A gateway
 * can bootstrap a lost probe, but cannot attest pool readiness or idleness. */
export async function fastPilotDrainProbes(db: DB, plan: FastPilotBinding["plan"],
  solver: typeof registeredRemoteSolvers.$inferSelect, metadata: unknown) {
  const capabilities = observedProgressiveRemoteCapabilities(metadata,new Date());
  if (!capabilities || solver.id!==plan.solverId || solver.revokedAt || !solver.authTokenHash ||
      solver.credentialVersion<=0 || !solver.lastHeartbeatAt || Date.now()-solver.lastHeartbeatAt.getTime()>=120_000)
    return null;
  const binding = await buildPilotBinding(db,solver.id,new Date(plan.expiresAt),plan,{
    capabilities,plan:{
      workerInstanceId:solver.instanceId,workerName:solver.instanceName,credentialVersion:solver.credentialVersion,
      workerBuild:solver.buildVersion,cpuCapacity:solver.cpuCapacity,cpuBudget:solver.cpuBudget,
      maxActivePolarPromises:solver.maxActivePolarPromises,computePolicy:PROGRESSIVE_COMPUTE_POLICY.version,
      fastCaseMaxActiveSeconds:PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds,
    },
  },"observation");
  if (!binding || analysisContentHash(binding.plan)!==analysisContentHash(plan)) return null;
  return {
    wake: (!!plan.wakeReviewSha256 || plan.version===7) && capabilities.fastWakeGatewayVersion===1,
    rho: (plan.version===4 || !!plan.rhoReviewSha256) && capabilities.fastRhoTailGatewayVersion===1,
    finiteD: plan.version===6 && capabilities.fastFiniteDGatewayVersion===1 && capabilities.fastFiniteDEngineBuild===plan.engineBuild,
    rhoV2: plan.version===5 && capabilities.fastRhoTailV2GatewayVersion===2,
    gas: !!plan.gasReviewSha256 && capabilities.fastGasSelectorGatewayVersion===1,
    gasV2: !!plan.gasV2ReviewSha256 && capabilities.fastGasSelectorV2GatewayVersion===2,
  };
}

/** Only at operator preview/enable. Activation and both legacy and progressive
 * promise creation serialize on the same solver row. Never recall an issued
 * authorization or infer a physical stop from an expired promise. */
export async function fastPilotDrained(db: DB, solverId: string) {
  if (!await pilotDispatchesClosed(db, solverId)) return false;
  const [idle] = await db.execute(sql`
    SELECT solver.metadata->>'fastPilotDrainedAt' AS observed_at,clock_timestamp() AS checked_at
    FROM registered_remote_solvers solver
    WHERE solver.id=${solverId}::uuid AND solver.status='idle'
      AND solver.active_promise_count=0 AND solver.active_aoa_count=0
      AND solver.metadata->>'fastPilotDrainedAt'=solver.metadata#>>'{health,sampledAt}'
      AND solver.metadata#>'{health,execution}' @> '{"activeJobs":0,"reservedCpuSlots":0,"activeAoaCount":0}'::jsonb
      AND NOT EXISTS (SELECT FROM sync_sweep_promises p
        WHERE (p.registered_solver_id=solver.id OR (p.registered_solver_id IS NULL
          AND p.request_payload->>'solverId'=solver.id::text))
        AND p.status='active' AND p."expiresAt">clock_timestamp())
  `);
  if (!idle || typeof idle.observed_at!=="string") return false;
  const age = new Date(idle.checked_at as string | Date).getTime()-Date.parse(idle.observed_at);
  return Number.isFinite(age) && age>=-30_000 && age<60_000;
}

export async function ownsFastPilotClaim(
  db: DB, binding: FastPilotBinding, kind: PilotKind, unitId: string, token: string,
) {
  const {plan} = binding;
  if (plan.version===7) {
    if (kind!=="wake" || binding.fastWakeVersion!==1 || !plan.wakeUnitIds.includes(unitId) ||
        !await firstWakeHasRoom(db,plan.firstWakeReviewSha256,false)) return false;
    const [row]=await db.execute(sql`SELECT FROM progressive_first_wake_claims c
      JOIN progressive_first_wake_grants g USING(unit_id)
      JOIN registered_short_work_only_windows w ON w.id=c.window_id
      WHERE c.unit_id=${unitId}::uuid AND c.attempt_token=${token}::uuid
        AND g.review_sha256=${plan.firstWakeReviewSha256} AND w.plan_sha256=${analysisContentHash(plan)}
        AND w.solver_id=${plan.solverId}::uuid AND w.ended_at IS NULL AND w.expires_at>clock_timestamp()`);
    return !!row;
  }
  if (plan.version===4 || plan.version===5 || plan.version===6) {
    if (plan.version===6 ? kind!=="finite_d" || binding.fastFiniteDVersion!==1 :
        plan.version===5 ? kind!=="rho_tail_v2" || binding.fastRhoTailV2Version!==2
                         : kind!=="rho_tail" || binding.fastRhoTailVersion!==1) return false;
    const [row] = await db.execute(sql`
      SELECT m.receipt,m.receipt_sha256 FROM progressive_fast_rho_cohort_members m
      JOIN progressive_fast_rho_cohorts c USING(review_sha256)
      JOIN registered_short_work_only_windows w ON w.id=m.window_id AND w.solver_id=c.solver_id
      WHERE m.unit_id=${unitId}::uuid AND m.attempt_token=${token}::uuid
        AND c.review_sha256=${plan.cohortReviewSha256} AND c.solver_id=${plan.solverId}::uuid
        AND c.header->>'policy'=${plan.policy} AND c.member_hashes[m.position+1]=m.receipt_sha256
        AND w.plan_sha256=${analysisContentHash(plan)}
        AND w.ended_at IS NULL AND w.expires_at>clock_timestamp() AND c.expires_at>=w.expires_at
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)`);
    return !!row && analysisContentHash(row.receipt)===row.receipt_sha256;
  }
  if (kind==="rho_tail_v2" || kind==="finite_d") return false;
  const wake = kind==="wake";
  const v2 = kind==="gas_selector_v2";
  const gas = v2 || kind==="gas_selector";
  const digest = v2 ? plan.gasV2ReviewSha256 : gas ? plan.gasReviewSha256 : wake ? plan.wakeReviewSha256 : plan.rhoReviewSha256;
  const ids = gas ? plan.gasUnitIds : wake ? plan.wakeUnitIds : plan.rhoUnitIds;
  const version = wake ? binding.fastWakeVersion : binding[rhoPilot(kind).capability];
  if (!digest || version!==(v2 ? 2 : 1) || !ids?.includes(unitId)) return false;
  if (wake && binding.wakeSuccessor && !await paidWakeCapacity(db,digest,false)) return false;
  const [owner] = await db.execute(sql`
    SELECT FROM ${table(kind,"claims")} spent JOIN ${table(kind,"grants")} permit USING(unit_id)
    WHERE spent.unit_id=${unitId}::uuid AND spent.attempt_token=${token}::uuid AND permit.review_sha256=${digest}
      AND ${plan.expiresAt}::timestamptz>clock_timestamp()
  `);
  return !!owner;
}

/** Supplement the existing exact recipe / scope / token checks at both
 * dispatch and start. A different window cannot inherit this job. */
export async function matchesFastPilotDispatch(
  db: DB, envelope: ProgressiveRemoteExecutionEnvelope, binding: FastPilotBinding,
) {
  const {scope,request} = envelope;
  const {plan} = binding;
  if (envelope.solverId!==plan.solverId || scope.generationId!==plan.generationId || scope.epochId!==plan.epochId ||
      scope.stage!==2 || scope.units.length!==1 || scope.continuation || request.continue_from) return false;
  if (plan.version===7) return isFastWakeRequestV1(request) && !envelope.fastFiniteD && !envelope.fastRhoRollout &&
    scope.units[0].alpha===0 && scope.units[0].activeBudgetSeconds===900 &&
    request.resources?.case_solver_budget_seconds===900 && ownsFastPilotClaim(db,binding,"wake",scope.units[0].unitId,scope.units[0].token);
  if (plan.version===6) {
    const [unit] = scope.units;
    return !envelope.fastRhoRollout && envelope.fastFiniteD?.engineBuild===plan.engineBuild &&
      envelope.fastFiniteD.applicationSha256===plan.applicationSha256 && unit.alpha===0 && unit.activeBudgetSeconds===900 &&
      isFastFiniteDRequest(request) && ownsFastPilotClaim(db,binding,"finite_d",unit.unitId,unit.token);
  }
  if (plan.gasV2ReviewSha256 || plan.gasReviewSha256) {
    const v2 = !!plan.gasV2ReviewSha256;
    return gasSelectorRequestVersion(request)===(v2 ? 2 : 1) &&
      ownsFastPilotClaim(db,binding,v2 ? "gas_selector_v2" : "gas_selector",scope.units[0].unitId,scope.units[0].token);
  }
  const wake = isFastWakeRequestV1(request);
  const tail = rhoTailRequestVersion(request);
  if (wake===Boolean(tail)) return false;
  const [unit] = scope.units;
  if (plan.version===5 && (tail!==2 || unit.activeBudgetSeconds!==900)) return false;
  return ownsFastPilotClaim(db,binding,wake ? "wake" : tail===2 ? "rho_tail_v2" : "rho_tail",unit.unitId,unit.token);
}
