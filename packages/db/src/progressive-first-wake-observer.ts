import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { readFirstWakeReview, requireFirstWake } from "./progressive-first-wake-policy";
import { firstWakeBindingSql } from "./progressive-first-wake";
import { fastRansCreditSql } from "./progressive-fast-rans-credit";
import { analysisContentHash } from "./analysis-target";

/** Observation only. No planner, policy mutation, retry or launch import.
 * Run under a read-only transaction; a receipt never grants execution. */
export async function observeFirstWake(db:DB,digest:string,solverId:string) {
  const stored=await readFirstWakeReview(db,digest,solverId,undefined,true);
  requireFirstWake(stored,"matching immutable review required for observation");
  const members=await db.execute(sql`SELECT g.position,g.unit_id,g.target_id,g.receipt_sha256,g.recipe_id,
      c.attempt_token,c.window_id,a.outcome,a.active_seconds,a.started_at,a.finished_at,a.sim_job_id,
      job.engine_job_id,job.status AS job_status,job.engine_state,dispatch.content_signature AS assignment_sha256,
      stop.proof_signature AS stop_sha256,window_row.ended_at,window_row.plan_sha256,
      ${firstWakeBindingSql(sql`a.token`,sql`unit`,sql`work`,sql`generation`,sql`a.execution_recipe_id`,sql`policy.solver_id`)} AS bound,
      ${fastRansCreditSql()} AS credited,
      ARRAY(SELECT e.result_attempt_id FROM progressive_cfd_evidence e WHERE e.attempt_token=a.token ORDER BY e.result_attempt_id) AS result_attempt_ids,
      clock_timestamp() AS checked_at
    FROM progressive_first_wake_grants g JOIN progressive_first_wake_policies policy USING(review_sha256)
    JOIN progressive_cfd_units unit ON unit.id=g.unit_id JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    LEFT JOIN progressive_first_wake_claims c USING(unit_id)
    LEFT JOIN progressive_cfd_attempts a ON a.token=c.attempt_token
    LEFT JOIN sim_jobs job ON job.id=a.sim_job_id LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
    LEFT JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id
    LEFT JOIN registered_short_work_only_windows window_row ON window_row.id=c.window_id
    WHERE g.review_sha256=${digest} ORDER BY g.position LIMIT 48`);
  requireFirstWake(members.length===stored.review.units.length,"incomplete immutable list");
  const observation={version:1,kind:"first-wake-observation",reviewSha256:digest,enabled:stored.enabled,
    scope:stored.review.scope,worker:stored.review.worker,members,
    ...(stored.review.predecessor ? {predecessor:stored.review.predecessor} : {}),
    counts:{reviewed:members.length,claimed:members.filter(m=>m.attempt_token).length,
      running:members.filter(m=>m.outcome==="running").length,
      credited:members.filter(m=>m.credited===true).length,
      activeSeconds:members.reduce((n,m)=>n+Number(m.active_seconds??0),0)}};
  // PostgreSQL timestamps are serialized as their actual UTC values before
  // hashing; this proof describes an observation, never execution authority.
  return {...observation,observationSha256:analysisContentHash(JSON.parse(JSON.stringify(observation)))};
}
