import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { verifyProgressiveRemoteExecution, type ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import { resolveStoredProgressiveReport } from "./progressive-report-reader";
import { isFinalProgressiveRemoteReport, validateProgressiveRemoteReport } from "./progressive-remote-report";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";

export class ProgressiveLateStopStorageRefused extends Error {}

// Releasing a cancelled execution may leave its completed results in place or
// return unfinished cells to pending with no owner. Neither is a live claim.
const noLiveResultClaims = sql`NOT EXISTS (
  SELECT FROM results result WHERE result.sim_job_id=job.id
    AND result.status IN ('pending','queued','running','stale')
)`;
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/;
const SUB_MILLISECOND_TIMESTAMP = /\.\d{4,6}(?:Z|[+-]\d{2}:\d{2})$/;
const LEGACY_STOP_OBSERVED_AT_PROJECTION_VERSION = "legacy-js-date-ms-v1" as const;
type StopObservedAtProjection = "exact" | typeof LEGACY_STOP_OBSERVED_AT_PROJECTION_VERSION;

/** Use PostgreSQL's timestamp precision; Date.parse would hide microsecond drift.
 * The only non-exact match is the bounded projection emitted by the former
 * JS-Date writer. It is derived from the authenticated signed proof, never a
 * general timestamp tolerance. */
async function assertStopProofTiming(
  db: DB,
  proof: EngineExecutionStopProof,
  observedAt: unknown,
  acknowledgedAt: unknown,
) {
  if ([proof.observed_at,observedAt,acknowledgedAt].some(value =>
    typeof value !== "string" || !TIMESTAMP.test(value) || !Number.isFinite(Date.parse(value))))
    throw new ProgressiveLateStopStorageRefused("Late-stop storage stop proof or immutable dispatch differs");
  const legacyObservedAtProjection = SUB_MILLISECOND_TIMESTAMP.test(proof.observed_at)
    ? sql`${String(observedAt)}::timestamptz=date_trunc('milliseconds',${proof.observed_at}::timestamptz)`
    : sql`FALSE`;
  const [time] = await db.execute(sql`SELECT
    ${String(observedAt)}::timestamptz=${proof.observed_at}::timestamptz AS exact_observed_at,
    ${legacyObservedAtProjection} AS legacy_observed_at,
    ${String(acknowledgedAt)}::timestamptz>=${proof.observed_at}::timestamptz AS acknowledged_after_proof,
    ${String(observedAt)}::timestamptz>'1970-01-01T00:00:00Z'::timestamptz
      AND ${String(acknowledgedAt)}::timestamptz<=clock_timestamp() AS valid_clock`);
  const projection: StopObservedAtProjection | null =
    time?.exact_observed_at === true ? "exact" :
      time?.legacy_observed_at === true ? LEGACY_STOP_OBSERVED_AT_PROJECTION_VERSION : null;
  if (projection === null || time?.acknowledged_after_proof !== true || time?.valid_clock !== true)
    throw new ProgressiveLateStopStorageRefused("Late-stop storage stop proof or immutable dispatch differs");
  return projection;
}

/** Prepare the signed terminal body before taking write locks. The returned
 * guard rechecks its exact stored generation and stop receipt, without archive
 * I/O, in every transaction that retains a newly delivered closed source. */
export async function prepareProgressiveStoppedStorageProofGuard(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  const ownerQuery = (includeReport: boolean) => sql`
    SELECT stop.epoch_id,stop.proof,stop.proof_signature,job.request_payload,
      dispatch.envelope AS dispatch_envelope,promise.status AS promise_status,
      job.status AS job_status,job.airfoil_id,job.simulation_preset_revision_id,
      solver.instance_id,solver.credential_version,
      to_char(stop.observed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS observed_at,
      to_char(stop.acknowledged_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS acknowledged_at,
      concat(stop.tableoid::text,'/',stop.xmin::text,'/',stop.ctid::text) AS stop_version,
      latest.sequence,latest.content_signature,latest.storage_version,
      ${includeReport ? sql`latest.report` : sql`NULL::jsonb AS report`}
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
      AND dispatch.solver_id=${envelope.solverId}::uuid AND dispatch.promise_id=${envelope.promiseId}::uuid
      AND dispatch.content_signature=${envelope.contentSignature}
    JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=solver.id
      AND promise.source_instance_id=solver.instance_id
    JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.id::text
    JOIN LATERAL (SELECT sequence,content_signature,
      concat(r.tableoid::text,'/',r.xmin::text,'/',r.ctid::text) AS storage_version,
      ${includeReport ? sql`resolve_progressive_report(to_jsonb(r.*))` : sql`NULL::jsonb`} AS report
      FROM progressive_remote_reports r WHERE r.sim_job_id=job.id ORDER BY sequence DESC LIMIT 1 FOR SHARE) latest ON true
    WHERE job.id=${envelope.scope.executionId}::uuid AND job.engine_job_id=job.id::text
      AND promise.status IN ('cancelled','expired','fulfilled') AND ${noLiveResultClaims}
      AND NOT EXISTS (SELECT FROM sync_import_conflicts conflict WHERE conflict.status='pending' AND (
        conflict.incoming_payload->>'engineJobId'=job.id::text
        OR conflict.incoming_payload->>'promiseId'=promise.id::text
        OR conflict.artifact_manifest->>'promiseId'=promise.id::text))
    FOR SHARE OF job,dispatch,solver,promise,stop
  `;
  const [owner] = await db.execute(ownerQuery(true));
  if (!owner)
    throw new ProgressiveLateStopStorageRefused("Stopped storage requires closed ownership and its exact stop acknowledgement");
  const proof = owner.proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  const payload = owner.request_payload as Record<string,unknown>;
  if (proof.job_id !== envelope.scope.executionId || owner.epoch_id !== envelope.scope.epochId ||
      analysisContentHash(proof) !== owner.proof_signature ||
      canonicalAnalysisJson(owner.dispatch_envelope) !== canonicalAnalysisJson(envelope) ||
      canonicalAnalysisJson(payload.engineRequest) !== canonicalAnalysisJson(envelope.request) ||
      canonicalAnalysisJson(payload.progressive) !== canonicalAnalysisJson(envelope.scope))
    throw new ProgressiveLateStopStorageRefused("Late-stop storage stop proof or immutable dispatch differs");
  const final = validateProgressiveRemoteReport(
    await resolveStoredProgressiveReport(db,"remote",owner,envelope.scope.executionId),envelope);
  if (final.contentSignature !== owner.content_signature || final.report.sequence !== Number(owner.sequence) ||
      !isFinalProgressiveRemoteReport(final.report) || !final.report.stopProof ||
      analysisContentHash(final.report.stopProof) !== owner.proof_signature)
    throw new ProgressiveLateStopStorageRefused("Late-stop final hub report and acknowledged stop are not paired");
  await assertStopProofTiming(db,proof,owner.observed_at,owner.acknowledged_at);
  const signature = analysisContentHash({...owner,report:null});
  return async (connection: DB) => {
    const [current] = await connection.execute(ownerQuery(false));
    if (!current || analysisContentHash(current) !== signature)
      throw new ProgressiveLateStopStorageRefused("Late-stop ownership changed while authenticating reports");
  };
}

/** Read-only operator evidence. This grants no delivery, claim or publication
 * authority; retained storage repeats its original admission on every POST. */
export async function readProgressiveLateStopStorageInspection(
  db: DB,
  input: { solverId: string; executionId: string; failedSequences: number[] },
) {
  const sequences = [...new Set(input.failedSequences)].sort((a, b) => a - b);
  if (!sequences.length || sequences.length > 8 || sequences.length !== input.failedSequences.length ||
      sequences.some(sequence => !Number.isSafeInteger(sequence) || sequence < 1))
    throw new ProgressiveLateStopStorageRefused("Late-stop inspection requires 1..8 exact failed report sequences");
  const ownerQuery = sql`
    SELECT dispatch.promise_id,dispatch.content_signature,dispatch.envelope,job.request_payload,
      job.status AS job_status,job.airfoil_id,job.simulation_preset_revision_id,
      solver.instance_id,solver.credential_version,
      concat(stop.tableoid::text,'/',stop.xmin::text,'/',stop.ctid::text) AS stop_version,
      stop.epoch_id,stop.proof,stop.proof_signature,
      to_char(stop.observed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS observed_at,
      to_char(stop.acknowledged_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS acknowledged_at,
      stop.acknowledged_at >= stop.observed_at AS ordered_stop,
      latest.sequence,latest.content_signature AS report_signature,latest.storage_version
    FROM progressive_remote_dispatches dispatch
    JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=solver.id
      AND promise.source_instance_id=solver.instance_id
    JOIN sim_jobs job ON job.id=dispatch.sim_job_id AND job.engine_job_id=job.id::text
      AND job.airfoil_id=promise.airfoil_id
      AND job.simulation_preset_revision_id=promise.simulation_preset_revision_id
    JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.id::text
    JOIN LATERAL (SELECT sequence,content_signature,
      concat(tableoid::text,'/',xmin::text,'/',ctid::text) AS storage_version FROM progressive_remote_reports
      WHERE sim_job_id=job.id ORDER BY sequence DESC LIMIT 1) latest ON true
    WHERE dispatch.solver_id=${input.solverId}::uuid AND dispatch.sim_job_id=${input.executionId}::uuid
      AND promise.status='cancelled'
      AND (
        (job.status IN ('done','failed','cancelled') AND NOT EXISTS (
          SELECT FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=job.id AND attempt.outcome='running'))
        OR (job.status='ingesting' AND EXISTS (
          SELECT FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=job.id AND attempt.outcome='running'))
      )
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND ${noLiveResultClaims}
      AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=promise.id AND point.status='active')
      AND EXISTS (SELECT FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=job.id)
      AND NOT EXISTS (
        SELECT FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=job.id AND (
          (unit.lease_token IS NOT NULL AND (unit.lease_until IS NULL OR unit.lease_until>clock_timestamp()))
          OR (attempt.outcome='running' AND NOT coalesce(
            (unit.state='blocked' AND unit.lease_token IS NULL AND unit.lease_until IS NULL)
            OR (unit.state='leased' AND unit.lease_token=attempt.token AND unit.lease_until<=clock_timestamp()),false))))
      AND NOT EXISTS (SELECT FROM sync_import_conflicts conflict WHERE conflict.status='pending' AND (
        conflict.incoming_payload->>'engineJobId'=job.id::text
        OR conflict.incoming_payload->>'promiseId'=promise.id::text
        OR conflict.artifact_manifest->>'promiseId'=promise.id::text))
  `;
  const [owner] = await db.execute(ownerQuery);
  if (!owner)
    throw new ProgressiveLateStopStorageRefused("Late-stop storage requires the original cancelled owner without active work, leases or import conflicts");
  const envelope = verifyProgressiveRemoteExecution(owner.envelope, {
    solverId: input.solverId, executionId: input.executionId,
    promiseId: String(owner.promise_id), contentSignature: String(owner.content_signature),
  });
  const payload = owner.request_payload as Record<string, unknown>;
  const proof = owner.proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  if (owner.epoch_id !== envelope.scope.epochId || proof.job_id !== input.executionId ||
      proof.ownership_basis === "never_started_cancellation_fence" || owner.ordered_stop !== true ||
      analysisContentHash(proof) !== owner.proof_signature ||
      canonicalAnalysisJson(payload.engineRequest) !== canonicalAnalysisJson(envelope.request) ||
      canonicalAnalysisJson(payload.progressive) !== canonicalAnalysisJson(envelope.scope))
    throw new ProgressiveLateStopStorageRefused("Late-stop storage stop proof or immutable dispatch differs");
  const finalSequence = Number(owner.sequence);
  if (sequences.some(sequence => sequence > finalSequence))
    throw new ProgressiveLateStopStorageRefused("Late-stop failed source is later than the final report");
  const reportQuery = (includeReport: boolean) => sql`SELECT sequence,content_signature,
    concat(tableoid::text,'/',xmin::text,'/',ctid::text) AS storage_version,
    ${includeReport ? sql`resolve_progressive_report(to_jsonb(report.*))` : sql`NULL::jsonb`} AS report
    FROM progressive_remote_reports report WHERE sim_job_id=${input.executionId}::uuid
      AND sequence IN (${sql.join([...new Set([...sequences,finalSequence])].map(sequence => sql`${sequence}::bigint`),sql`,`)})
    ORDER BY sequence`;
  const rows = await db.execute(reportQuery(true));
  if (rows.length !== new Set([...sequences,finalSequence]).size)
    throw new ProgressiveLateStopStorageRefused("Late-stop original or final hub report is missing");
  const reports = [];
  for (const row of rows) {
    const validated = validateProgressiveRemoteReport(
      await resolveStoredProgressiveReport(db,"remote",row,input.executionId),envelope);
    if (validated.contentSignature !== row.content_signature || validated.report.sequence !== Number(row.sequence) ||
        validated.report.result === null)
      throw new ProgressiveLateStopStorageRefused("Late-stop hub report differs from its signed original");
    if (Number(row.sequence) === finalSequence &&
        (!isFinalProgressiveRemoteReport(validated.report) || !validated.report.stopProof ||
          analysisContentHash(validated.report.stopProof) !== owner.proof_signature || row.content_signature !== owner.report_signature))
      throw new ProgressiveLateStopStorageRefused("Late-stop final hub report and acknowledged stop are not paired");
    reports.push({ sequence:Number(row.sequence),reportContentSignature:String(row.content_signature) });
  }
  await assertStopProofTiming(db,proof,owner.observed_at,owner.acknowledged_at);
  const [current] = await db.execute(ownerQuery);
  const currentReports = await db.execute(reportQuery(false));
  if (!current || analysisContentHash(current) !== analysisContentHash(owner) ||
      analysisContentHash(currentReports) !== analysisContentHash(rows.map(row => ({...row,report:null}))))
    throw new ProgressiveLateStopStorageRefused("Late-stop ownership changed while authenticating reports");
  return {
    version: 1 as const, executionId: input.executionId, promiseId: envelope.promiseId,
    assignmentSignature: envelope.contentSignature, closedOwner: true as const,
    stop: { proof, proofSignature:String(owner.proof_signature), acknowledgedAt:String(owner.acknowledged_at) },
    finalReport: { sequence:finalSequence,reportContentSignature:String(owner.report_signature) }, reports,
  };
}
