import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { FAST_RHO_TAIL_RECIPE_V2 } from "../../engine-client/src/fast-rho-tail";

export const ORDINARY_FAST_RHO_ROLLOUT = "ordinary-fast-rho-compact-v1";

// Receipt provenance survives expiry/withdrawal. New starts must separately
// check the live policy. This is never an alternative to a V5 window binding
// on a paused campaign, or a grant for another attempt on the same unit.
export function rhoRolloutBindingSql(token: SQL, u: SQLWrapper, w: SQLWrapper, g: SQLWrapper,
                                    recipeId?: SQL, solverId?: SQL) {
  return sql`EXISTS (
    SELECT FROM progressive_fast_rho_rollout_members rr
    JOIN progressive_fast_rho_rollouts rp USING(review_sha256)
    JOIN progressive_cfd_attempts ra ON ra.token=rr.attempt_token AND ra.unit_id=rr.unit_id
      AND ra.owner='remote-progressive-'||rp.solver_id::text
    LEFT JOIN sim_jobs rj ON rj.id=ra.sim_job_id
    WHERE rr.attempt_token=${token} AND rr.unit_id=${u}.id AND rr.work_id=${u}.work_id AND rr.work_id=${w}.id
      AND rr.target_id=${w}.target_id AND ${w}.stage=2 AND ${w}.generation_id=${g}.id
      AND rp.generation_id=${g}.id AND rp.plan_revision_id=${g}.plan_revision_id
      AND rp.header->>'campaignId'=${g}.campaign_id::text AND rp.header->>'epochId'=${g}.epoch_id::text
      AND rp.header->>'policy'=${ORDINARY_FAST_RHO_ROLLOUT} AND rp.header->>'recipe'=${FAST_RHO_TAIL_RECIPE_V2}
      AND rr.claimed_at>=rp.activated_at AND rr.claimed_at<rp.expires_at
      AND rr.receipt @> jsonb_build_object('unitId',${u}.id,'workId',${w}.id,'targetId',${w}.target_id,
        'alpha',${u}.aoa_deg,'remainingSeconds',900,'fastRhoTailVersion',2,'speedMps',90,'targetYPlus',40,
        'actualMesher','blockmesh-cgrid-finite-compact-v1','meshCacheVersion','finite-edge-compact-v1')
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_members prior WHERE prior.unit_id=rr.unit_id)
      AND (ra.sim_job_id IS NULL OR (rj.admission_cpu_slots=1 AND NOT (rj.request_payload ? 'fastPilotWindowId')
        AND ra.execution_recipe_id=rr.receipt->>'recipeId'
        AND rj.request_payload->'fastRhoRollout'=jsonb_build_object('version',1,'reviewSha256',rp.review_sha256,
          'receiptSha256',rr.receipt_sha256,'engineBuild',rp.header->>'engineBuild',
          'applicationSha256',rp.header->>'applicationSha256')))
      ${recipeId ? sql`AND rr.receipt->>'recipeId'=${recipeId}` : sql``}
      ${solverId ? sql`AND rp.solver_id=${solverId}` : sql``})`;
}

// A gateway health build is necessary before submission but cannot substitute
// for the actual worker runtime in a retained result.
export function rhoRolloutRuntimeSql(token: SQL, raw: SQL) {
  return sql`EXISTS (SELECT FROM progressive_fast_rho_rollout_members rr
    JOIN progressive_fast_rho_rollouts rp USING(review_sha256)
    JOIN solver_runtime_builds rb ON rb.id=${raw}.solver_runtime_build_id
      AND rb.build_id=rp.header->>'engineBuild' AND rb.application_source_sha256=rp.header->>'applicationSha256'
    JOIN progressive_remote_dispatches rd ON rd.sim_job_id=${raw}.sim_job_id AND rd.solver_id=rp.solver_id
    WHERE rr.attempt_token=${token} AND rd.envelope->'fastRhoRollout'=jsonb_build_object('version',1,
      'reviewSha256',rp.review_sha256,'receiptSha256',rr.receipt_sha256,'engineBuild',rb.build_id,
      'applicationSha256',rb.application_source_sha256))`;
}
