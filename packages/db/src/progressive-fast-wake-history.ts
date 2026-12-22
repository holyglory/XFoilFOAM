import { sql, type SQL } from "drizzle-orm";
import type { DB } from "./client";

export const PAID_WAKE_HISTORY = "two-paid-hard-v1";

// Only the paused page builder and the selected V3 window can present this
// offer. The plan is a historical witness. It must never become this lease.
export function paidWakeOfferSql(digest?: string, solverId?: string): SQL {
  return sql`(unit.attempts=2 AND unit.state='pending' AND work.stage=2
    AND EXISTS (SELECT FROM sim_campaigns paused WHERE paused.id=generation.campaign_id AND paused.status='paused')
    AND unit.error='terminal execution has no measured case evidence'
    AND unit.active_budget_seconds=900 AND unit.active_seconds>0 AND unit.active_seconds<900
    AND EXISTS (
      SELECT FROM progressive_fast_wake_grants g
      JOIN progressive_fast_wake_policies p USING(review_sha256)
      JOIN progressive_cfd_recovery_plans deferred ON deferred.unit_id=g.unit_id
        AND deferred.parent_attempt_token=g.parent_token AND deferred.ordinal=1
      WHERE g.unit_id=unit.id AND p.review#>>'{scope,history}'=${PAID_WAKE_HISTORY}
        ${digest ? sql`AND p.review_sha256=${digest} AND p.solver_id=${solverId}::uuid` : sql``}
        AND p.generation_id=generation.id AND p.review#>>'{scope,epochId}'=generation.epoch_id::text
        AND p.review#>>'{scope,campaignId}'=generation.campaign_id::text
        AND p.review#>>'{scope,planRevisionId}'=generation.plan_revision_id::text
        AND p.expires_at>clock_timestamp() AND deferred.scope='targeted' AND deferred.reason='hard_solver'
        AND deferred.diagnostic_attempt_id IS NULL AND deferred.recipe#>>'{selection,solver}'='pimpleFoam'
        AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans extra
          WHERE extra.unit_id=g.unit_id AND extra.id<>deferred.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims taken WHERE taken.recovery_plan_id=deferred.id)
        AND NOT EXISTS (SELECT FROM progressive_fast_wake_disables closed WHERE closed.review_sha256=p.review_sha256)
        AND NOT EXISTS (SELECT FROM progressive_fast_wake_claims spent WHERE spent.unit_id=g.unit_id)
        AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=g.unit_id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=g.unit_id)
    ))`;
}

export function paidWakeSpentSql(unitId: SQL, token?: SQL) {
  return sql`EXISTS (SELECT FROM progressive_fast_wake_claims spent
    JOIN progressive_fast_wake_grants permit USING(unit_id)
    JOIN progressive_fast_wake_policies policy USING(review_sha256)
    WHERE spent.unit_id=${unitId} ${token ? sql`AND spent.attempt_token=${token}` : sql``}
      AND policy.review#>>'{scope,history}'=${PAID_WAKE_HISTORY})`;
}

// Correlated with the immutable wake grant. No reliance on a live window for
// late reports or credit. Both stopped stock attempts and the unclaimed plan
// must still belong to this exact unit and solver.
export function paidWakeBindingSql() {
  return sql`EXISTS (
    SELECT FROM jsonb_array_elements(policy.review->'units') item
    JOIN progressive_cfd_attempts first_paid ON first_paid.token=(item#>>'{deferred,firstToken}')::uuid
    JOIN progressive_cfd_recovery_plans held ON held.id=(item#>>'{deferred,planId}')::uuid
    JOIN progressive_cfd_attempts last_paid ON last_paid.token=held.parent_attempt_token
    JOIN progressive_cfd_units owner ON owner.id=held.unit_id
    JOIN progressive_cfd_attempts issued ON issued.unit_id=owner.id
    WHERE item->>'unitId'=permit.unit_id::text AND item->>'recipeId'=permit.recipe_id
      AND item->>'workId'=owner.work_id::text AND owner.id=permit.unit_id AND owner.attempts=3
      AND issued.token=spent.attempt_token AND issued.token NOT IN (first_paid.token,last_paid.token)
      AND (SELECT count(*) FROM progressive_cfd_attempts a WHERE a.unit_id=owner.id)=3
      AND held.ordinal=1 AND held.scope='targeted' AND held.reason='hard_solver'
      AND held.parent_attempt_token=permit.parent_token AND held.parent_job_id=last_paid.sim_job_id
      AND held.diagnostic_attempt_id IS NULL AND held.diagnostic_signature=item#>>'{deferred,diagnosticSignature}'
      AND held.diagnostic_point_content_signature=item->>'pointContentSignature'
      AND first_paid.unit_id=owner.id AND last_paid.unit_id=owner.id
      AND first_paid.sim_job_id::text=item#>>'{deferred,firstJob}' AND last_paid.sim_job_id::text=item->>'executionId'
      AND first_paid.sim_job_id<>last_paid.sim_job_id AND first_paid.finished_at<=last_paid.started_at
      AND first_paid.outcome='failed' AND last_paid.outcome='failed' AND last_paid.finished_at<=issued.started_at
      AND first_paid.execution_recipe_id=last_paid.execution_recipe_id AND last_paid.execution_recipe_id=item->>'parentRecipeId'
      AND first_paid.active_seconds=(item#>>'{deferred,firstSeconds}')::float8
      AND last_paid.active_seconds=(item#>>'{deferred,secondSeconds}')::float8
      AND first_paid.active_seconds>0 AND last_paid.active_seconds>0
      AND issued.active_seconds>=0
      AND owner.active_budget_seconds=900 AND (item->>'remainingSeconds')::float8 =
        owner.active_budget_seconds-(first_paid.active_seconds+last_paid.active_seconds)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans other WHERE other.unit_id=owner.id AND other.id<>held.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims c
        WHERE c.recovery_plan_id=held.id OR c.attempt_token IN (issued.token,first_paid.token,last_paid.token))
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence receipt
        WHERE receipt.attempt_token IN (first_paid.token,last_paid.token))
      AND NOT EXISTS (
        SELECT FROM (VALUES
          (first_paid.sim_job_id,item#>>'{deferred,firstStop}',item#>>'{deferred,firstAssignment}',item#>>'{deferred,firstPoint}'),
          (last_paid.sim_job_id,item#>>'{deferred,secondStop}',item#>>'{deferred,secondAssignment}',item->>'pointContentSignature')
        ) pin(job_id,stop_sha,assignment_sha,point_sha)
        WHERE NOT EXISTS (SELECT FROM progressive_cfd_execution_stops s
          JOIN progressive_remote_dispatches d USING(sim_job_id)
          JOIN progressive_remote_diagnostic_receipts r USING(sim_job_id)
          WHERE s.sim_job_id=pin.job_id AND s.proof_signature=pin.stop_sha AND d.solver_id=policy.solver_id
            AND d.content_signature=pin.assignment_sha AND r.point_content_signature=pin.point_sha)
      )
  )`;
}

// Only before opening a new window. After a successful claim its page is
// deliberately dirty and must not prevent start, restart or safe closure.
export async function assertPaidWakeOpening(db: DB, digest: string, solverId: string, epochId: string, ids: readonly string[]) {
  const [policy] = await db.execute(sql`SELECT review#>>'{scope,history}' AS history
    FROM progressive_fast_wake_policies WHERE review_sha256=${digest}`);
  if (!policy) throw Error("Missing FAST wake review");
  if (policy.history==null) return;
  const {fastPassAllowsUnitSql,fastPassFrontierSql} = await import("./progressive-fast-pass-admission");
  const ready = await db.execute(sql`WITH ${fastPassFrontierSql(epochId)}
    SELECT unit.id FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_fast_pass_targets clean ON clean.work_id=work.id
    WHERE unit.id=ANY(${sql.param([...ids])}::uuid[]) AND work.state='pending'
      AND unit.lease_token IS NULL AND unit.lease_until IS NULL AND unit.lease_owner IS NULL
      AND (unit.retry_after IS NULL OR unit.retry_after<=statement_timestamp())
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id=unit.id)
      AND NOT clean.high AND clean.credited=0
      AND clean.checked_at IS NOT NULL AND clean.checked_at>=(SELECT activated_at FROM progressive_fast_wake_policies WHERE review_sha256=${digest})
      AND NOT EXISTS (SELECT FROM registered_short_work_only_windows prior WHERE prior.plan->>'wakeReviewSha256'=${digest})
      AND ${paidWakeOfferSql(digest,solverId)}
      AND ${fastPassAllowsUnitSql(false,paidWakeOfferSql(digest,solverId))}`);
  if (policy.history!==PAID_WAKE_HISTORY || !ids.length || ready.length!==ids.length)
    throw Error("Paid-history wake requires one unopened list of clean current nominations");
}
