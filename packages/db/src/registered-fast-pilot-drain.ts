import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { STALE_HZ_RESET_REASON } from "./progressive-remote-stale-recovery";

/** Operator preview/enable only. A durable stop is the normal proof. Inspect
 * the exceptional rows only, never decode every historical assignment. The
 * reset writer can also retire jobs that DID run, so its release marker by
 * itself is insufficient. Nothing here settles an attempt or creates a stop. */
export async function pilotDispatchesClosed(db: DB, solverId: string): Promise<boolean> {
  const missing = await db.execute(sql`
    SELECT d.sim_job_id
    FROM progressive_remote_dispatches d
    LEFT JOIN sim_jobs j ON j.id=d.sim_job_id
    LEFT JOIN progressive_cfd_execution_stops s ON s.sim_job_id=d.sim_job_id
    WHERE d.solver_id=${solverId}::uuid
      AND (s.engine_job_id IS DISTINCT FROM d.sim_job_id::text
        OR j.engine_job_id IS DISTINCT FROM s.engine_job_id
        OR j.status NOT IN ('done','failed','cancelled')
        OR EXISTS (SELECT FROM progressive_cfd_attempts a
          WHERE a.sim_job_id=d.sim_job_id AND a.outcome='running'))
    LIMIT 101`);
  if (!missing.length) return true;
  // Same maximum reviewed population as stale-dispatch recovery. Never
  // interpret a prefix or the disappearance of a candidate as clearance.
  if (missing.length > 100) return false;
  const ids = missing.map(row => String(row.sim_job_id));
  const rows = await db.execute(sql`
    SELECT d.sim_job_id, d.promise_id, d.content_signature, d.envelope
    FROM progressive_remote_dispatches d
    JOIN sim_jobs j ON j.id=d.sim_job_id
    JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=d.solver_id
    JOIN registered_remote_solvers worker ON worker.id=d.solver_id AND worker.instance_id=p.source_instance_id
    WHERE d.sim_job_id=ANY(${sql.param(ids)}::uuid[]) AND d.solver_id=${solverId}::uuid
      AND j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id IS NULL
      AND j.error=${STALE_HZ_RESET_REASON} AND j."finishedAt" IS NOT NULL
      AND j."submittedAt" IS NULL AND j."ingestedAt" IS NULL AND j.solver_runtime_build_id IS NULL
      AND j.ingest_lease_token IS NULL AND j.ingest_lease_claimed_at IS NULL
      AND j.ingest_lease_expires_at IS NULL AND j.ingest_lease_previous_status IS NULL
      AND j.completed_cases=0 AND j.total_cases BETWEEN 1 AND 512
      AND NOT (j.request_payload ? 'remoteStartAuthorization')
      AND j.request_payload->'progressive'=d.envelope->'scope'
      AND j.request_payload->'engineRequest'=d.envelope->'request'
      AND p.status='cancelled' AND p."cancelledAt" IS NOT NULL AND p.aoa_count=j.total_cases
      AND p.airfoil_id=j.airfoil_id AND p.simulation_preset_revision_id=j.simulation_preset_revision_id
      AND p.request_payload->>'solverId'=d.solver_id::text
      AND p.request_payload->>'progressiveExecutionId'=j.id::text
      AND p.request_payload->>'executionContract'='progressive-cfd-v1'
      AND p.response_payload->'authoritativeLeaseLoss'='true'::jsonb
      AND p.response_payload#>>'{remoteCancellation,disposition}'='operator_release'
      AND p.response_payload#>>'{remoteCancellation,reason}'=j.error
      AND NOT EXISTS (SELECT FROM progressive_cfd_execution_stops s WHERE s.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM sim_jobs other WHERE other.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM progressive_remote_reports r WHERE r.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_submission_intents i WHERE i.sim_job_id=j.id)
      -- claimAoas reserves a cell before dispatch. Only an unchanged empty
      -- reservation for this exact promised angle is compatible with no run.
      AND NOT EXISTS (SELECT FROM results r WHERE r.sim_job_id=j.id AND (
        r.status='queued' AND r.source='queued' AND r.airfoil_id=j.airfoil_id
        AND r.simulation_preset_revision_id=j.simulation_preset_revision_id
        AND j.bc_ids=jsonb_build_array(r.bc_id)
        AND EXISTS (SELECT FROM sync_sweep_promise_points point
          WHERE point.promise_id=p.id AND point.aoa_deg=r.aoa_deg)
        AND r.engine_job_id IS NULL AND r.engine_case_slug IS NULL AND r."solvedAt" IS NULL
        AND r.current_result_attempt_id IS NULL AND r.current_result_interpretation_id IS NULL
        AND r.current_canonical_selection_id IS NULL AND r.solver_runtime_build_id IS NULL
        AND ROW(r.regime,r.fidelity,r.reynolds,r.speed,r.chord,r.mach,r.iterations,r.error,
                r.cl,r.cd,r.cm,r.cl_cd,r.cl_std,r.cd_std,r.cm_std,r.final_residual,
                r.y_plus_avg,r.y_plus_max,r.n_cells,r.strouhal,r.quality_warnings,r.auto_retried_at) IS NULL
        AND NOT r.converged AND NOT r.stalled AND NOT r.unsteady AND NOT r.first_order_fallback
        AND r.frame_track IS NULL AND r.frame_track_archive_id IS NULL AND r.frame_track_subtree_id IS NULL
        AND r.steady_history IS NULL AND r.steady_history_archive_id IS NULL AND r.steady_history_subtree_id IS NULL
      ) IS NOT TRUE)
      AND NOT EXISTS (SELECT FROM results r WHERE r.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM result_attempts r WHERE r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM solver_evidence_artifacts r WHERE r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM sync_remote_promise_cancellations c WHERE c.promise_id=p.id AND c.state<>'delivered')
      AND (SELECT count(*)=j.total_cases AND bool_and((
        point.status IN ('cancelled','expired') AND point.airfoil_id=j.airfoil_id
        AND point.simulation_preset_revision_id=j.simulation_preset_revision_id
        AND point.result_id IS NULL AND point.result_attempt_id IS NULL) IS TRUE)
        FROM sync_sweep_promise_points point WHERE point.promise_id=p.id)
      AND j.total_cases=CASE WHEN jsonb_typeof(d.envelope#>'{scope,units}')='array'
        THEN jsonb_array_length(d.envelope#>'{scope,units}') END
      AND (SELECT count(*)=j.total_cases AND count(DISTINCT a.token)=j.total_cases AND bool_and((
          point.id IS NOT NULL AND a.outcome='failed' AND a.error=j.error AND a.finished_at IS NOT NULL
          AND a.active_seconds=0 AND a.owner='remote-progressive-'||d.solver_id::text
          AND a.execution_recipe_id=d.envelope#>>'{scope,recipeId}'
          AND u.lease_token IS DISTINCT FROM a.token
          AND g.campaign_id=j.campaign_id AND g.id::text=d.envelope#>>'{scope,generationId}'
          AND g.epoch_id::text=d.envelope#>>'{scope,epochId}'
          AND w.target_id=d.envelope#>>'{scope,targetId}' AND w.stage::text=d.envelope#>>'{scope,stage}'
          AND d.envelope#>'{scope,units}' @> jsonb_build_array(jsonb_build_object(
            'token',a.token,'unitId',u.id,'alpha',u.aoa_deg))
          AND NOT EXISTS (SELECT FROM progressive_cfd_runtime_progress r WHERE r.attempt_token=a.token)
          AND NOT EXISTS (SELECT FROM progressive_cfd_evidence e WHERE e.attempt_token=a.token)) IS TRUE)
        FROM progressive_cfd_attempts a
        LEFT JOIN progressive_cfd_units u ON u.id=a.unit_id
        LEFT JOIN progressive_work w ON w.id=u.work_id
        LEFT JOIN progressive_generations g ON g.id=w.generation_id
        LEFT JOIN sync_sweep_promise_points point ON point.promise_id=p.id AND point.aoa_deg=u.aoa_deg
        WHERE a.sim_job_id=j.id)
  `);
  if (rows.length !== ids.length) return false;
  for (const row of rows) {
    verifyProgressiveRemoteExecution(row.envelope, {
      solverId, executionId:String(row.sim_job_id), promiseId:String(row.promise_id),
      contentSignature:String(row.content_signature),
    });
  }
  return true;
}
