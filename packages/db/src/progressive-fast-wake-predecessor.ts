import { sql, type SQL } from "drizzle-orm";
import { isFastWakeRequestV1 } from "../../engine-client/src/fast-wake";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { validateProgressiveExecutionStopProof } from "./progressive-execution-stop-proof";
import { fastRansCreditSql } from "./progressive-fast-rans-credit";
import { FAST_WAKE_MESHER, FAST_WAKE_REVIEW_LIMIT, FastWakeAuthorityError } from "./progressive-fast-wake";
import { PAID_WAKE_HISTORY, PAID_WAKE_IN_FLIGHT, PAID_WAKE_SUCCESSOR, PAID_WAKE_SUCCESSOR_LIMIT } from "./progressive-fast-wake-history";
import type { FastWakePolicyScope, WakeReview } from "./progressive-fast-wake-policy";
import { FastWakeWorkerIdentityError } from "./progressive-fast-wake-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { steadyMaintenanceBinding, type SteadyMaintenanceBinding } from "./registered-steady-maintenance";

function requirePrior(ok:unknown, reason:string): asserts ok {
  if (!ok) throw new FastWakeAuthorityError("Paid wake successor: "+reason);
}

export type WakePredecessor = {
  reviewSha256:string; proofSha256:string; workerSha256:string; verifiedMembers:number; maxInFlight:number;
};

// Same advertised contract as V3, including the wake gateway. The
// on-demand live probe is separately required at dispatch and drain.
export function stablePilotCapabilities(capabilities:SteadyMaintenanceBinding["capabilities"]) {
  const {fastFiniteDGatewayVersion:_dGateway, fastFiniteDVersion:_dWorkers, fastFiniteDEngineBuild:_dBuild,
    fastWakeVersion, fastRhoTailVersion, fastRhoTailV2Version, fastRhoTailV2GatewayVersion,
    fastRhoRolloutVersion:_ordinaryProtocol,fastRhoRolloutEngineBuild:_ordinaryGateway,
    fastGasSelectorVersion, fastGasSelectorGatewayVersion,
    fastGasSelectorV2Version, fastGasSelectorV2GatewayVersion, fastGasProjectionVersion: _liveProjection, ...stable} = capabilities;
  return {stable,fastWakeVersion,fastRhoTailVersion,fastRhoTailV2Version,fastRhoTailV2GatewayVersion,
    fastGasSelectorVersion,fastGasSelectorGatewayVersion,fastGasSelectorV2Version,fastGasSelectorV2GatewayVersion};
}

// Bound planning of the full credit predicate to the membership-first join
// order. Savepoint rollback restores caller settings on statement failure.
async function previousCredits(db:DB, query:SQL) {
  return db.transaction(async tx=>{
    const [prior] = await tx.execute(sql`
      WITH saved AS MATERIALIZED (SELECT current_setting('join_collapse_limit') AS joins,
        current_setting('from_collapse_limit') AS sources,current_setting('jit') AS jit)
      SELECT saved.*,set_config('join_collapse_limit','1',true),set_config('from_collapse_limit','1',true),
        set_config('jit','off',true) FROM saved`);
    const rows = await tx.execute(query);
    await tx.execute(sql`SELECT set_config('join_collapse_limit',${prior.joins},true),
      set_config('from_collapse_limit',${prior.sources},true),set_config('jit',${prior.jit},true)`);
    return rows;
  });
}

// Keep the V3 wire contract. Pin the deployment, registration and stable
// capabilities, excluding the previous window's dates and approved unit IDs.
export function wakeWorkerSha256(plan: Record<string,unknown>) {
  const {solverId,workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,cpuBudget,
    maxActivePolarPromises,computePolicy,workerCapabilitiesSha256} = plan;
  return analysisContentHash({solverId,workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,
    cpuBudget,maxActivePolarPromises,computePolicy,workerCapabilitiesSha256});
}

// This is an operator-only check at preview, activation and window opening.
// A short claim or heartbeat never restores an archive or scans old campaigns.
export async function verifyWakePredecessor(db:DB, s:FastWakePolicyScope, expected?:WakePredecessor,
  openingDigest?:string):Promise<WakePredecessor> {
  requirePrior(s.history===PAID_WAKE_SUCCESSOR && s.predecessorWindowId && s.scopeSignature,
    "missing reviewed predecessor or current generation signature");
  const [prior] = await db.execute(sql`
    SELECT w.plan,w.plan_sha256,p.review,p.review_sha256,
      extract(epoch FROM w.ended_at)::text AS ended_at,extract(epoch FROM disabled.disabled_at)::text AS disabled_at
    FROM registered_short_work_only_windows w
    JOIN progressive_fast_wake_policies p ON p.review_sha256=w.plan->>'wakeReviewSha256'
      AND p.solver_id=w.solver_id AND p.generation_id=${s.generationId}::uuid
    JOIN progressive_fast_wake_disables disabled ON disabled.review_sha256=p.review_sha256
    JOIN progressive_generations gen ON gen.id=p.generation_id AND gen.scope_signature=${s.scopeSignature}
    JOIN sim_campaigns campaign ON campaign.id=gen.campaign_id AND campaign.status='paused'
      AND campaign.current_plan_revision_id=gen.plan_revision_id AND campaign.id=${s.campaignId}::uuid
    JOIN calculation_epochs epoch ON epoch.id=gen.epoch_id AND epoch.current
    WHERE w.id=${s.predecessorWindowId}::uuid AND w.solver_id=${s.solverId}::uuid
      AND w.opened_at>=p.activated_at AND w.expires_at<=p.expires_at
      AND disabled.disabled_at>=w.opened_at AND w.ended_at>=disabled.disabled_at AND w.ended_at<=clock_timestamp()
      AND gen.status='active' AND gen.plan_revision_id=${s.planRevisionId}::uuid AND gen.epoch_id=${s.epochId}::uuid
      AND w.plan @> jsonb_build_object('policy','paused-fast-pilot-only-v3','version',3,'solverId',w.solver_id,
        'generationId',gen.id,'planRevisionId',gen.plan_revision_id,'campaignId',gen.campaign_id,'epochId',epoch.id,
        'maxCases',1,'maxActiveSeconds',900,'rhoUnitIds','[]'::jsonb)
      AND (w.plan->>'expiresAt')::timestamptz=w.expires_at AND (p.review#>>'{scope,expiresAt}')::timestamptz=p.expires_at
      AND w.plan->>'rhoReviewSha256' IS NULL AND w.plan->>'gasReviewSha256' IS NULL
      AND w.plan->>'gasV2ReviewSha256' IS NULL AND w.plan->>'cohortReviewSha256' IS NULL
      AND w.plan->'wakeUnitIds'=p.review#>'{scope,unitIds}'
      AND (SELECT count(*) FROM progressive_fast_wake_grants gr WHERE gr.review_sha256=p.review_sha256)
        =jsonb_array_length(p.review->'units')
      AND p.review->'scope' @> jsonb_build_object('solverId',w.solver_id,'generationId',gen.id,
        'planRevisionId',gen.plan_revision_id,'campaignId',gen.campaign_id,'epochId',epoch.id)
      AND NOT EXISTS (SELECT FROM registered_short_work_only_windows other
        WHERE other.solver_id=w.solver_id AND other.ended_at IS NULL)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_policies child
        WHERE child.review#>>'{scope,history}'='two-paid-hard-v2'
          AND child.review#>>'{predecessor,reviewSha256}'=p.review_sha256
          ${openingDigest ? sql`AND child.review_sha256<>${openingDigest}` : sql``})
  `);
  const review = prior?.review as WakeReview | undefined;
  const plan = prior?.plan as Record<string,unknown> | undefined;
  requirePrior(review && plan && analysisContentHash(review)===prior.review_sha256 &&
    analysisContentHash(plan)===prior.plan_sha256 && review.mesher===FAST_WAKE_MESHER &&
    Array.isArray(review.units) && Array.isArray(review.scope.unitIds) &&
    review.units.length===review.scope.unitIds.length && review.units.every((u,i)=>u.unitId===review.scope.unitIds[i]) &&
    new Set(review.units.map(u=>u.targetId)).size===review.units.length &&
    (review.scope.history===PAID_WAKE_HISTORY ? review.units.length===FAST_WAKE_REVIEW_LIMIT :
      review.scope.history===PAID_WAKE_SUCCESSOR && review.scope.scopeSignature===s.scopeSignature &&
      review.units.length>0 && review.units.length<=PAID_WAKE_SUCCESSOR_LIMIT) &&
    s.unitIds.length<=Math.min(PAID_WAKE_SUCCESSOR_LIMIT,review.units.length*2),
    "expected a disabled, ended, unspent predecessor on the current paused scope");
  const worker = await steadyMaintenanceBinding(db,s.solverId,new Date(s.expiresAt));
  const workerSha256 = wakeWorkerSha256(plan);
  const currentWorker = worker ? {...worker.plan,workerCapabilitiesSha256:
    analysisContentHash(stablePilotCapabilities(worker.capabilities).stable)} : null;
  if (!(worker?.capabilities.fastWakeGatewayVersion===1 && !!worker.plan.workerBuild &&
      currentWorker && wakeWorkerSha256(currentWorker)===workerSha256))
    throw new FastWakeWorkerIdentityError(plan,currentWorker,worker?.capabilities.fastWakeGatewayVersion===1);

  // Keep the entire custody join correlated to one reviewed position.
  // Two matches suffice to reject an ambiguous position. Never pick an
  // arbitrary first archive or restore the same credit for a second unit.
  const rows = await previousCredits(db,sql`
    WITH custody AS MATERIALIZED (
      SELECT witness.*
      FROM unnest(${sql.param(review.scope.unitIds)}::uuid[]) AS reviewed(id)
      CROSS JOIN LATERAL (
        SELECT u.id,u.aoa_deg,work.target_id,work.id AS work_id,a.token,a.execution_recipe_id,a.sim_job_id,a.active_seconds,
          d.envelope,d.promise_id,d.content_signature,j.request_payload->'remoteStartAuthorization' AS authorization,
          st.proof,st.proof_signature,e.result_attempt_id,e.evidence_signature,u.active_seconds AS charged,
          runtime.id AS runtime_id,runtime.build_id,runtime.application_source_sha256,
          receipt.point_content_signature,ar.id AS archive_id,ar.blob_id,b.generation,b.sha256,
          scheme.id AS dictionary_id,scheme.sha256 AS dictionary_sha256,scheme.byte_size AS dictionary_bytes
        FROM progressive_fast_wake_grants gr
        JOIN progressive_fast_wake_claims claim ON claim.unit_id=gr.unit_id
        JOIN progressive_cfd_units u ON u.id=claim.unit_id AND u.attempts=3 AND u.state='complete'
        JOIN progressive_work work ON work.id=u.work_id AND work.stage=2
        JOIN progressive_generations g ON g.id=work.generation_id AND g.id=${s.generationId}::uuid
        JOIN progressive_cfd_attempts a ON a.token=claim.attempt_token AND a.unit_id=u.id AND a.outcome='complete'
          AND a.owner='remote-progressive-'||${s.solverId}::text AND a.execution_recipe_id=gr.recipe_id
          AND a.active_seconds>0 AND a.finished_at IS NOT NULL
        JOIN registered_short_work_only_windows win ON win.id=${s.predecessorWindowId}::uuid
          AND a.started_at>=win.opened_at AND a.started_at<win.expires_at AND a.finished_at<=win.ended_at
        JOIN sim_jobs j ON j.id=a.sim_job_id AND j.engine_job_id=j.id::text AND j.campaign_id=g.campaign_id
          AND j.request_payload->>'fastPilotWindowId'=win.id::text AND j.status='done' AND j.engine_state='completed'
          AND j.total_cases=1 AND j.completed_cases=1 AND j."ingestedAt" IS NOT NULL
          AND NOT (j.request_payload ? 'fastRhoRollout')
        JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.solver_id=win.solver_id
          AND d.envelope->'request'=j.request_payload->'engineRequest' AND d.envelope->'scope'=j.request_payload->'progressive'
          AND NOT (d.envelope ? 'fastRhoRollout')
          AND j.request_payload#>>'{remoteStartAuthorization,kind}'='authorized'
          AND j.request_payload#>>'{remoteStartAuthorization,executionId}'=j.id::text
          AND j.request_payload#>>'{remoteStartAuthorization,contentSignature}'=d.content_signature
          AND (j.request_payload#>>'{remoteStartAuthorization,authorizedAt}')::timestamptz>=date_trunc('milliseconds',a.started_at)
          AND (j.request_payload#>>'{remoteStartAuthorization,authorizedAt}')::timestamptz
            < (j.request_payload#>>'{remoteStartAuthorization,expiresAt}')::timestamptz
          AND (j.request_payload#>>'{remoteStartAuthorization,expiresAt}')::timestamptz<=win.expires_at
        JOIN progressive_cfd_execution_stops st ON st.sim_job_id=j.id AND st.engine_job_id=j.engine_job_id AND st.epoch_id=g.epoch_id
        JOIN progressive_cfd_evidence e ON e.attempt_token=a.token AND e.solver_active_seconds=a.active_seconds
        JOIN result_attempts raw ON raw.id=e.result_attempt_id AND raw.sim_job_id=j.id AND raw.engine_job_id=j.engine_job_id
          AND raw.aoa_deg=u.aoa_deg AND raw.airfoil_id=j.airfoil_id AND raw.simulation_preset_revision_id=j.simulation_preset_revision_id
        JOIN solver_runtime_builds runtime ON runtime.id=raw.solver_runtime_build_id
          AND btrim(runtime.build_id)<>'' AND runtime.application_source_sha256 ~ '^[0-9a-f]{64}$'
        JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=j.id
          AND receipt.result_attempt_id=raw.id AND NOT receipt.storage_only
        JOIN solver_evidence_archives ar ON ar.result_attempt_id=raw.id AND ar.result_id=raw.result_id AND ar.state='current'
        JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b."verifiedAt" IS NOT NULL
        -- The ordinary credit predicate checks the effective momentum order
        -- against this attempt's witnessed dictionary. Bind its exact member
        -- in the review digest as well, including on an R101 predecessor.
        JOIN solver_evidence_artifact_members member ON member.archive_id=ar.id
          AND member.member_path='openfoam/system/fvSchemes'
        JOIN solver_evidence_artifacts scheme ON scheme.id=member.artifact_id
          AND scheme.result_attempt_id=raw.id AND scheme.result_id=raw.result_id
        WHERE gr.unit_id=reviewed.id AND gr.review_sha256=${prior.review_sha256}
          AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses adopted WHERE adopted.successor_unit_id=u.id)
          AND NOT EXISTS (SELECT FROM progressive_cfd_attempts other
            WHERE other.unit_id=u.id AND other.outcome='complete' AND other.token<>a.token)
        LIMIT 2
      ) witness
    )
    SELECT custody.*, (${fastRansCreditSql()}) IS TRUE AS credited
    FROM custody JOIN progressive_cfd_units unit ON unit.id=custody.id
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    ORDER BY custody.id LIMIT 17`);
  requirePrior(rows.length===review.units.length && new Set(rows.map(r=>r.id)).size===rows.length &&
    rows.every(r=>r.credited===true && r.build_id===rows[0].build_id && r.application_source_sha256===rows[0].application_source_sha256),
    "every previous member needs its exact signed, stopped, currently credited archive");
  const pins = rows.map(({envelope,proof,credited:_credited,...pin})=>{
    const stop = proof as EngineExecutionStopProof;
    validateProgressiveExecutionStopProof(stop);
    const execution = verifyProgressiveRemoteExecution(envelope,{executionId:String(pin.sim_job_id),solverId:s.solverId,
      promiseId:String(pin.promise_id),contentSignature:String(pin.content_signature)});
    const {scope,request} = execution;
    const [unit] = scope.units;
    const member = review.units.find(u=>u.unitId===pin.id);
    requirePrior(member?.deferred && member.deferred.firstSeconds+member.deferred.secondSeconds+Number(pin.active_seconds)===pin.charged &&
      member.recipeId===pin.execution_recipe_id && member.workId===pin.work_id &&
      member.alpha===pin.aoa_deg && member.targetId===pin.target_id && stop.job_id===pin.sim_job_id &&
      stop.ownership_basis==="recorded_execution_namespace" && stop.fence==="terminal_result" &&
      analysisContentHash(stop)===pin.proof_signature &&
      scope.generationId===s.generationId && scope.epochId===s.epochId && scope.targetId===pin.target_id &&
      scope.recipeId===pin.execution_recipe_id && scope.stage===2 && !scope.continuation && scope.units.length===1 &&
      unit.unitId===pin.id && unit.token===pin.token && unit.alpha===pin.aoa_deg &&
      unit.activeBudgetSeconds===member.remainingSeconds && Number(pin.active_seconds)<=unit.activeBudgetSeconds &&
      isFastWakeRequestV1(request) && request.speeds?.length===1 && request.speeds[0]===30,
      "prior signed execution, allocation or physical stop differs");
    return pin;
  });
  const result = {reviewSha256:String(prior.review_sha256),workerSha256,verifiedMembers:pins.length,
    proofSha256:analysisContentHash([s.predecessorWindowId,prior.plan_sha256,prior.disabled_at,prior.ended_at,pins]),
    maxInFlight:PAID_WAKE_IN_FLIGHT};
  if (expected || openingDigest) requirePrior(expected && analysisContentHash(expected)===analysisContentHash(result),
    "predecessor evidence changed after review");
  return result;
}
