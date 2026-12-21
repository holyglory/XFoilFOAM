import { sql } from "drizzle-orm";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { validateProgressiveExecutionStopProof } from "./progressive-execution-stop-proof";
import type { FastRhoCohortScope } from "./progressive-fast-rho-cohort";
import {
  FAST_RHO_TAIL_RECIPE, REGISTERED_RHO_COHORT, rhoCohortBindingSql, rhoTailRequestVersion, RhoTailAuthorityError,
} from "./progressive-fast-rho-tail";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";

// Operator review/open only. The predecessor needs a real stopped and
// retained outcome for every member, including rejected points. Never use
// this proof for scientific credit or as authority to retry a V4 unit.
export async function previousRhoCohort(db: DB, s: FastRhoCohortScope) {
  const [prior] = await db.execute(sql`
    SELECT w.plan,w.plan_sha256,c.header,c.review_sha256,to_jsonb(c.member_hashes) AS member_hashes,c.header->>'membersSha256' AS members_sha256
    FROM registered_short_work_only_windows w
    JOIN progressive_fast_rho_cohorts c ON c.review_sha256=w.plan->>'cohortReviewSha256' AND c.solver_id=w.solver_id
    JOIN progressive_fast_rho_cohort_disables disabled ON disabled.review_sha256=c.review_sha256
    WHERE w.id=${s.pilotWindowId}::uuid AND w.solver_id=${s.solverId}::uuid AND w.ended_at>=disabled.disabled_at
      AND c.generation_id=${s.generationId}::uuid AND c.plan_revision_id=${s.planRevisionId}::uuid
      AND c.header->>'scopeSignature'=${s.scopeSignature} AND c.header->>'campaignId'=${s.campaignId}
      AND c.header->>'epochId'=${s.epochId} AND c.header->>'policy'=${REGISTERED_RHO_COHORT}
      AND c.header->>'recipe'=${FAST_RHO_TAIL_RECIPE} AND w.expires_at<=c.expires_at
      AND w.plan @> (c.header->'worker') AND (w.plan->>'expiresAt')::timestamptz=w.expires_at
      AND w.plan @> jsonb_build_object('policy',c.header->>'policy','version',4,'solverId',c.solver_id,
        'generationId',c.generation_id,'planRevisionId',c.plan_revision_id,'campaignId',c.header->>'campaignId',
        'epochId',c.header->>'epochId','memberCount',cardinality(c.member_hashes),'maxCases',1,'maxActiveSeconds',900)`);
  if (!prior || analysisContentHash(prior.plan)!==prior.plan_sha256 || analysisContentHash(prior.header)!==prior.review_sha256 ||
      !Array.isArray(prior.member_hashes) || prior.member_hashes.length<1 || prior.member_hashes.length>96 ||
      analysisContentHash(prior.member_hashes)!==prior.members_sha256)
    throw new RhoTailAuthorityError("FAST compact requires the exact ended v4 window and approved membership");

  const rows = await db.execute(sql`
    SELECT m.unit_id,m.position,m.receipt,m.receipt_sha256,m.target_id,u.aoa_deg,a.token,a.outcome,a.sim_job_id,
      a.execution_recipe_id,d.envelope,d.content_signature,d.promise_id,st.proof,st.proof_signature,
      e.result_attempt_id,e.evidence_signature,receipt.point_content_signature,ar.id AS archive_id,ar.blob_id,
      blob.generation,blob.sha256,manifest.sha256 AS manifest_sha256
    FROM progressive_fast_rho_cohort_members m
    JOIN progressive_cfd_units u ON u.id=m.unit_id AND u.attempts=1
      AND u.lease_token IS NULL AND u.lease_owner IS NULL AND u.lease_until IS NULL
    JOIN progressive_work work ON work.id=u.work_id
    JOIN progressive_generations g ON g.id=work.generation_id AND g.id=${s.generationId}::uuid
    JOIN progressive_cfd_attempts a ON a.token=m.attempt_token AND a.unit_id=m.unit_id AND a.finished_at IS NOT NULL
      AND ((a.outcome='complete' AND u.state='complete') OR (a.outcome='failed' AND u.state='gap'))
      AND a.owner='remote-progressive-'||${s.solverId}::text
    JOIN progressive_cfd_execution_recipes recipe ON recipe.id=a.execution_recipe_id
      AND recipe.recipe->>'recipe_id'=${FAST_RHO_TAIL_RECIPE}
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.engine_job_id=j.id::text AND j.campaign_id=g.campaign_id
      AND j.simulation_preset_revision_id=recipe.execution_revision_id AND j."ingestedAt" IS NOT NULL
      AND j.status IN ('done','failed','cancelled') AND j.engine_state IN ('completed','failed','cancelled')
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.solver_id=${s.solverId}::uuid
      AND d.envelope->'request'=j.request_payload->'engineRequest' AND d.envelope->'scope'=j.request_payload->'progressive'
    JOIN progressive_cfd_execution_stops st ON st.sim_job_id=j.id AND st.engine_job_id=j.engine_job_id AND st.epoch_id=g.epoch_id
    JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
    JOIN result_attempts raw ON raw.id=e.result_attempt_id AND raw.sim_job_id=j.id AND raw.engine_job_id=j.engine_job_id
      AND raw.aoa_deg=u.aoa_deg AND raw.airfoil_id=j.airfoil_id AND raw.simulation_preset_revision_id=recipe.execution_revision_id
    JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=j.id AND receipt.result_attempt_id=raw.id
    JOIN solver_evidence_archives ar ON ar.result_attempt_id=raw.id AND ar.result_id=raw.result_id AND ar.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=ar.blob_id AND blob."verifiedAt" IS NOT NULL
    JOIN solver_evidence_artifact_members member ON member.archive_id=ar.id AND member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id AND manifest.kind='manifest'
      AND manifest.result_id=raw.result_id AND manifest.result_attempt_id=raw.id
      AND manifest.sha256 ~ '^[0-9a-f]{64}$' AND manifest.byte_size>0
    JOIN sync_brokered_evidence_uploads b ON b.canonical_artifact_id=ar.source_artifact_id AND b.state='bound'
      AND b.verified_at IS NOT NULL AND b.bound_at IS NOT NULL AND b.solver_id=d.solver_id AND b.promise_id=d.promise_id
      AND b.canonical_result_attempt_id=raw.id AND b.canonical_result_id=raw.result_id
      AND b.remote_result_id=receipt.remote_result_id AND b.remote_result_attempt_id=receipt.remote_result_attempt_id
      AND b.engine_job_id=raw.engine_job_id AND b.engine_case_slug=raw.engine_case_slug AND b.aoa_deg=raw.aoa_deg
      AND b.manifest_sha256=manifest.sha256 AND b.manifest_byte_size=manifest.byte_size
      AND b.bucket=blob.bucket AND b.object_key=blob.object_key AND b.generation=blob.generation
      AND b.stored_sha256=blob.sha256 AND b.stored_byte_size=blob.byte_size AND b.crc32c=blob.crc32c
      AND b.tar_sha256=blob.uncompressed_tar_sha256 AND b.tar_byte_size=blob.uncompressed_tar_byte_size
    WHERE m.review_sha256=${prior.review_sha256} AND m.window_id=${s.pilotWindowId}::uuid
      AND ${rhoCohortBindingSql(sql`a.token`,sql`u`,sql`work`,sql`g`,sql`a.execution_recipe_id`,sql`d.solver_id`)}
    ORDER BY m.position LIMIT 97`);
  const hashes = prior.member_hashes;
  if (rows.length!==hashes.length) throw new RhoTailAuthorityError("Every v4 member needs a terminal retained execution");
  const pins = rows.map(({envelope,receipt,proof,...pin},i)=>{
    const stop = proof as EngineExecutionStopProof;
    validateProgressiveExecutionStopProof(stop);
    const execution = verifyProgressiveRemoteExecution(envelope,{executionId:String(pin.sim_job_id),solverId:s.solverId,
      promiseId:String(pin.promise_id),contentSignature:String(pin.content_signature)});
    const {scope,request} = execution;
    const [unit] = scope.units;
    if (pin.position!==i || pin.receipt_sha256!==hashes[i] || analysisContentHash(receipt)!==hashes[i] ||
        stop.job_id!==pin.sim_job_id || stop.ownership_basis==="never_started_cancellation_fence" ||
        analysisContentHash(stop)!==pin.proof_signature || rhoTailRequestVersion(request)!==1 ||
        scope.epochId!==s.epochId || scope.generationId!==s.generationId || scope.targetId!==pin.target_id ||
        scope.stage!==2 || scope.continuation || scope.recipeId!==pin.execution_recipe_id || scope.units.length!==1 ||
        unit.unitId!==pin.unit_id || unit.token!==pin.token || unit.alpha!==pin.aoa_deg || unit.activeBudgetSeconds!==900)
      throw new RhoTailAuthorityError("V4 execution, stop or retained membership changed");
    return pin;
  });
  return {pilotReviewSha256:String(prior.review_sha256),pilotProofSha256:analysisContentHash([prior.plan_sha256,pins])};
}
