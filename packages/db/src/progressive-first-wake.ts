import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import type { DB } from "./client";
import { FAST_WAKE_MESHER_V1 } from "../../engine-client/src/fast-wake";

export const FIRST_WAKE_POLICY = "paused-first-attempt-wake-v1";
export const FIRST_WAKE_LIMIT = 48;

/** Ordinary nominations and every ownership check remain the caller's gate.
 * This predicate only excludes debt, including debt hidden by zero counters. */
export function firstWakeFreshSql(ownReview?: string): SQL {
  return sql`unit.state='pending' AND unit.attempts=0 AND unit.active_seconds=0
    AND unit.active_budget_seconds=900 AND unit.aoa_deg=0
    AND unit.error IS NULL AND unit.retry_after IS NULL
    AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
    AND work.state='pending' AND work.lease_token IS NULL AND work.lease_owner IS NULL AND work.lease_until IS NULL
    AND NOT EXISTS (SELECT FROM progressive_work other WHERE other.target_id=work.target_id
      AND (other.lease_token IS NOT NULL OR other.lease_owner IS NOT NULL OR other.lease_until IS NOT NULL
        OR other.state='leased'))
    AND NOT EXISTS (SELECT FROM progressive_cfd_units live JOIN progressive_work other ON other.id=live.work_id
      WHERE other.target_id=work.target_id AND other.stage IN (2,3) AND (live.lease_token IS NOT NULL OR live.lease_owner IS NOT NULL
        OR live.lease_until IS NOT NULL OR live.state='leased'
        OR EXISTS (SELECT FROM progressive_cfd_attempts a LEFT JOIN sim_jobs job ON job.id=a.sim_job_id
          WHERE a.unit_id=live.id AND (a.outcome='running' OR a.finished_at IS NULL OR job.status IN ('pending','running')))))
    AND NOT EXISTS (SELECT FROM progressive_cfd_units sibling JOIN progressive_work other ON other.id=sibling.work_id
      WHERE other.target_id=work.target_id AND other.stage IN (2,3) AND sibling.aoa_deg=0 AND (sibling.attempts<>0 OR sibling.active_seconds<>0
        OR sibling.retry_after IS NOT NULL
        OR sibling.lease_token IS NOT NULL OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL
        OR sibling.state NOT IN ('pending','cancelled')
        OR EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_cfd_recovery_plans p WHERE p.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_cfd_budget_extensions e WHERE e.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_publication_recoveries p WHERE p.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_diagnostic_retry_reviews r WHERE r.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_cfd_evidence_reuses r WHERE r.successor_unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_fast_wake_grants g WHERE g.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_fast_rho_tail_grants g WHERE g.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_fast_gas_selector_grants g WHERE g.unit_id=sibling.id)
        OR EXISTS (SELECT FROM progressive_fast_rho_cohort_members m WHERE m.unit_id=sibling.id)))
    AND NOT EXISTS (SELECT FROM progressive_first_wake_grants g WHERE g.target_id=work.target_id
      ${ownReview ? sql`AND g.review_sha256<>${ownReview}` : sql``})
    AND NOT EXISTS (SELECT FROM progressive_scope_requests changes WHERE changes.campaign_id=generation.campaign_id
      AND (changes.requested_version>changes.processed_version OR changes.error IS NOT NULL))`;
}

/** Immutable spent-token witness. Expiry/disable affect new work, never late
 * reports or the proof of an issued calculation. No failed parent is involved. */
export function firstWakeBindingSql(token: SQL, unit: SQLWrapper, work: SQLWrapper, generation: SQLWrapper,
  recipeId?: SQL, solverId?: SQL): SQL {
  return sql`EXISTS (
    SELECT FROM progressive_first_wake_claims spent
    JOIN progressive_first_wake_grants permit USING(unit_id)
    JOIN progressive_first_wake_policies policy USING(review_sha256)
    JOIN progressive_cfd_attempts issued ON issued.token=spent.attempt_token AND issued.unit_id=permit.unit_id
    JOIN registered_short_work_only_windows window_row ON window_row.id=spent.window_id
    LEFT JOIN progressive_cfd_execution_recipes executed ON executed.id=issued.execution_recipe_id
    WHERE spent.unit_id=${unit}.id AND spent.attempt_token=${token}
      AND permit.work_id=${work}.id AND permit.target_id=${work}.target_id
      AND ${work}.stage=2 AND ${unit}.work_id=${work}.id AND ${work}.generation_id=${generation}.id
      AND ${unit}.attempts=1 AND ${unit}.aoa_deg=0 AND ${unit}.active_budget_seconds=900
      AND (SELECT count(*) FROM progressive_cfd_attempts a WHERE a.unit_id=permit.unit_id)=1
      AND policy.generation_id=${generation}.id AND policy.review->>'policy'=${FIRST_WAKE_POLICY}
      AND policy.review#>>'{scope,campaignId}'=${generation}.campaign_id::text
      AND policy.review#>>'{scope,epochId}'=${generation}.epoch_id::text
      AND policy.review#>>'{scope,planRevisionId}'=${generation}.plan_revision_id::text
      AND policy.review#>>'{scope,scopeSignature}'=${generation}.scope_signature
      AND policy.review->'units'->permit.position=permit.receipt
      AND permit.receipt->>'unitId'=permit.unit_id::text AND permit.receipt->>'recipeId'=permit.recipe_id
      AND window_row.solver_id=policy.solver_id AND window_row.plan->>'policy'=${FIRST_WAKE_POLICY}
      AND window_row.plan->'version'='7'::jsonb AND window_row.plan @> (policy.review->'worker')
      AND window_row.plan->>'firstWakeReviewSha256'=policy.review_sha256
      AND window_row.plan->'wakeUnitIds'=policy.review#>'{scope,unitIds}'
      AND window_row.plan->'capacity'=policy.review#>'{scope,capacity}'
      AND window_row.plan->>'scopeSignature'=policy.review#>>'{scope,scopeSignature}'
      AND window_row.expires_at<=policy.expires_at
      AND spent.claimed_at>=window_row.opened_at AND spent.claimed_at<window_row.expires_at
      AND issued.started_at>=window_row.opened_at AND issued.started_at<window_row.expires_at
      AND (issued.execution_recipe_id IS NULL OR (executed.id=permit.recipe_id
        AND executed.recipe=jsonb_set(${unit}.recipe,'{mesh,mesher}',to_jsonb(${FAST_WAKE_MESHER_V1}::text),false)))
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims c WHERE c.attempt_token=issued.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_local_step_claims c WHERE c.attempt_token=issued.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions e WHERE e.unit_id=permit.unit_id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses r WHERE r.successor_unit_id=permit.unit_id)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_grants g WHERE g.unit_id=permit.unit_id)
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_tail_grants g WHERE g.unit_id=permit.unit_id)
      AND NOT EXISTS (SELECT FROM progressive_fast_gas_selector_grants g WHERE g.unit_id=permit.unit_id)
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_members m WHERE m.unit_id=permit.unit_id)
      ${recipeId ? sql`AND permit.recipe_id=${recipeId}` : sql``}
      ${solverId ? sql`AND policy.solver_id=${solverId}` : sql``})`;
}

export async function firstWakeHasRoom(db: DB, digest: string, claim: boolean, lock=true) {
  const [policy] = await db.execute(sql`SELECT review FROM progressive_first_wake_policies
    WHERE review_sha256=${digest} AND expires_at>clock_timestamp()
      AND NOT EXISTS (SELECT FROM progressive_first_wake_disables d WHERE d.review_sha256=${digest})
    ${!lock ? sql`` : claim ? sql`FOR UPDATE SKIP LOCKED` : sql`FOR SHARE SKIP LOCKED`}`);
  if (!policy) return false;
  const [count] = await db.execute(sql`SELECT count(*)::int AS n FROM progressive_first_wake_grants g
    JOIN progressive_first_wake_claims c USING(unit_id)
    JOIN progressive_cfd_attempts a ON a.token=c.attempt_token
    WHERE g.review_sha256=${digest} AND (a.outcome='running' OR a.finished_at IS NULL)`);
  const capacity = (policy.review as {scope:{capacity:number}}).scope.capacity;
  return Number.isInteger(capacity) && capacity>0 && Number(count.n)+(claim ? 1 : 0)<=capacity;
}
