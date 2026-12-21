import { sql } from "drizzle-orm";

// Cache reuse can pair an unrelated legacy result with this promise. Check
// the destination independently of the source job, including the interval
// between mirroring the contract and creating its job, and older job-only mirrors.
export function legacyPromiseDestinationSql(tableAlias = "sync_sweep_promises") {
  const promise = sql.raw(tableAlias);
  return sql`(
    ${promise}.request_payload->>'executionContract' IS DISTINCT FROM 'progressive-cfd-v1'
    AND ${promise}.request_payload->>'progressiveExecutionId' IS NULL
    AND NOT EXISTS (
      SELECT 1 FROM sim_jobs assigned_job
      WHERE assigned_job.request_payload->>'syncPromiseId' = ${promise}.id::text
        AND assigned_job.request_payload ? 'remoteProgressiveExecution'
    )
  )`;
}
