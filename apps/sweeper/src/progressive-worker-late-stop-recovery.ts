import { readProgressiveAssignment } from "./progressive-assignment-read";
import type { DB } from "@aerodb/db/client";
import { analysisContentHash, canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import { assertAttemptSourcePins, loadAttemptSourcePins, prepareAttemptSources } from "@aerodb/db/attempt-receipt-source";
import { verifyProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { isFinalProgressiveRemoteReport, resolveProgressiveReportedPoint, validateProgressiveRemoteReport } from "@aerodb/db/progressive-remote-report";
import { progressiveRemotePointProjection } from "@aerodb/db/progressive-remote-point-projection";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-cfd-settlement";
import { resolveStoredProgressiveReport, withProgressiveReportReadSignal, withWorkerReportDeliveryConnection, withWorkerReportDeliveryReads } from "@aerodb/db/progressive-report-reader";
import type { readProgressiveLateStopStorageInspection } from "@aerodb/db/progressive-late-stop-storage";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core/remote-hub-url";
import { validForPolarPoint } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { configuredDeploymentRole } from "./config";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { workerEvidenceStorageColumns } from "./progressive-delivery-selection";
import { recordProgressiveWorkerEvidenceReceipt } from "./progressive-worker-evidence-delivery";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/;
const FRESH_MS = 5 * 60_000;
export const LATE_STOP_STORAGE_REFUSAL =
  "Stopped progressive storage delivery failed (409): Stopped storage requires closed ownership and its exact stop acknowledgement";
const SPENT_STORAGE_ATTEMPT = "Operator late-stop retained storage blocked";

export class ProgressiveWorkerLateStopRecoveryRefused extends Error {}
interface ReportPin { sequence: number; reportContentSignature: string }
export interface ProgressiveWorkerLateStopRecoveryInput {
  version: 1;
  executionId: string;
  promiseId: string;
  assignmentSignature: string;
  finalReport: ReportPin;
  points: Array<{
    resultId: string;
    resultAttemptId: string;
    pointContentSignature: string;
    failedReport: ReportPin;
  }>;
  dryRun?: { inspectedAt: string; manifestSignature: string };
}
function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function refuse(message: string): never { throw new ProgressiveWorkerLateStopRecoveryRefused(message); }
async function cancellable<T>(signal: AbortSignal, action: () => Promise<T>): Promise<T> {
  signal.throwIfAborted();
  let abort!: () => void;
  const cancelled = new Promise<never>((_resolve,reject) => {
    abort = () => reject(new ProgressiveWorkerLateStopRecoveryRefused("Late-stop exchange was cancelled or exceeded its deadline"));
    signal.addEventListener("abort",abort,{once:true});
    if (signal.aborted) abort();
  });
  try { return await Promise.race([action(),cancelled]); }
  finally { signal.removeEventListener("abort",abort); }
}
function reportPin(value: unknown): ReportPin {
  if (!record(value) || Object.keys(value).length !== 2 || !Number.isSafeInteger(value.sequence) ||
      Number(value.sequence) < 1 || typeof value.reportContentSignature !== "string" || !SHA.test(value.reportContentSignature))
    refuse("Late-stop recovery requires exact report sequence and content signature pins");
  return { sequence:Number(value.sequence), reportContentSignature:value.reportContentSignature };
}
export function parseProgressiveWorkerLateStopRecoveryInput(value: unknown): ProgressiveWorkerLateStopRecoveryInput {
  if (!record(value) || Object.keys(value).some(key => ![
    "version","executionId","promiseId","assignmentSignature","finalReport","points","dryRun",
  ].includes(key)) || value.version !== 1 || typeof value.executionId !== "string" || !UUID.test(value.executionId) ||
      typeof value.promiseId !== "string" || !UUID.test(value.promiseId) ||
      typeof value.assignmentSignature !== "string" || !SHA.test(value.assignmentSignature) ||
      !Array.isArray(value.points) || value.points.length < 1 || value.points.length > 8)
    refuse("Late-stop recovery requires one exact execution, promise, assignment and 1..8 exact points");
  const finalReport = reportPin(value.finalReport);
  const attempts = new Set<string>(), signatures = new Set<string>(), results = new Set<string>();
  const points = value.points.map(point => {
    if (!record(point) || Object.keys(point).length !== 4 ||
        typeof point.resultId !== "string" || !UUID.test(point.resultId) || results.has(point.resultId) ||
        typeof point.resultAttemptId !== "string" || !UUID.test(point.resultAttemptId) || attempts.has(point.resultAttemptId) ||
        typeof point.pointContentSignature !== "string" || !SHA.test(point.pointContentSignature) || signatures.has(point.pointContentSignature))
      refuse("Late-stop recovery points require distinct exact original result, attempt and point identities");
    const failedReport = reportPin(point.failedReport);
    if (failedReport.sequence > finalReport.sequence || (failedReport.sequence === finalReport.sequence &&
        failedReport.reportContentSignature !== finalReport.reportContentSignature))
      refuse("Late-stop failed and final report pins are inconsistent");
    attempts.add(point.resultAttemptId); signatures.add(point.pointContentSignature); results.add(point.resultId);
    return { resultId:point.resultId, resultAttemptId:point.resultAttemptId, pointContentSignature:point.pointContentSignature, failedReport };
  }).sort((a,b) => a.pointContentSignature.localeCompare(b.pointContentSignature));
  let dryRun: ProgressiveWorkerLateStopRecoveryInput["dryRun"];
  if (value.dryRun !== undefined) {
    if (!record(value.dryRun) || Object.keys(value.dryRun).length !== 2 ||
        typeof value.dryRun.manifestSignature !== "string" || !SHA.test(value.dryRun.manifestSignature) ||
        typeof value.dryRun.inspectedAt !== "string" || !Number.isFinite(Date.parse(value.dryRun.inspectedAt)) ||
        new Date(value.dryRun.inspectedAt).toISOString() !== value.dryRun.inspectedAt)
      refuse("Late-stop apply requires the exact dry-run signature and inspection time");
    dryRun = { inspectedAt:value.dryRun.inspectedAt, manifestSignature:value.dryRun.manifestSignature };
  }
  const reports = new Map<number,string>();
  for (const pin of [finalReport,...points.map(point => point.failedReport)]) {
    if (reports.has(pin.sequence) && reports.get(pin.sequence) !== pin.reportContentSignature)
      refuse("Late-stop report sequence has competing signature pins");
    reports.set(pin.sequence,pin.reportContentSignature);
  }
  return { version:1,executionId:value.executionId,promiseId:value.promiseId,assignmentSignature:value.assignmentSignature,
    finalReport,points,...(dryRun ? {dryRun} : {}) };
}

async function prepareSources(db: DB, input: ProgressiveWorkerLateStopRecoveryInput, signal: AbortSignal) {
  const sequences = [...new Set([input.finalReport.sequence,...input.points.map(point => point.failedReport.sequence)])];
  const rows = await db.execute(sql`SELECT sequence,content_signature,resolve_progressive_report(to_jsonb(r.*)) AS report,
    concat(tableoid::text,'/',xmin::text,'/',ctid::text) AS storage_version
    FROM progressive_worker_reports r WHERE sim_job_id=${input.executionId}::uuid
      AND sequence IN (${sql.join(sequences.map(sequence => sql`${sequence}::bigint`),sql`,`)}) AND acknowledged_at IS NOT NULL`);
  if (rows.length !== sequences.length) refuse("Late-stop original or final acknowledged worker report is missing");
  const reports = new Map<number,{ body:Awaited<ReturnType<typeof resolveStoredProgressiveReport>>; version:string }>();
  for (const row of rows) {
    signal.throwIfAborted();
    reports.set(Number(row.sequence),{ body:await resolveStoredProgressiveReport(db,"worker",row,input.executionId),version:String(row.storage_version) });
  }
  const columns = await workerEvidenceStorageColumns(db);
  const cold = columns.attempts ? await db.execute(sql`SELECT id FROM result_attempts
    WHERE id IN (${sql.join(input.points.map(point => sql`${point.resultAttemptId}::uuid`),sql`,`)})
      AND sim_job_id=${input.executionId}::uuid AND engine_job_id=${input.executionId} AND evidence_archive_id IS NOT NULL`) : [];
  const pins = await loadAttemptSourcePins(db,cold.map(row => String(row.id)));
  const attempts = await prepareAttemptSources(db,sweeperAttemptArchiveReader(),[...pins.values()],{signal});
  return { reports,attempts,columns };
}
type Prepared = Awaited<ReturnType<typeof prepareSources>>;
interface ReservedFailure {
  pointContentSignature: string;
  original: Record<string,unknown>;
  signature: string;
}

/** Restore only the exact row this process reserved when the retained POST was
 * never invoked. A changed row is a durable-spent/CAS failure and must remain
 * untouched for receipt-history recovery. */
async function restorePreSendFailure(
  connection: DB,
  executionId: string,
  reservation: ReservedFailure,
) {
  const [current] = await connection.execute(sql`
    SELECT sequence,result_attempt_id,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids,
      to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at
    FROM progressive_worker_delivery_failures
    WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${reservation.pointContentSignature}
    FOR UPDATE`);
  if (!current || analysisContentHash(current) !== reservation.signature) return false;
  const original = reservation.original;
  const [restored] = await connection.execute(sql`
    UPDATE progressive_worker_delivery_failures
    SET sequence=${original.sequence},result_attempt_id=${original.result_attempt_id}::uuid,
      state=${original.state},attempt_count=${Number(original.attempt_count)},
      retry_after=${original.retry_after === null ? sql`NULL` : sql`${String(original.retry_after)}::timestamptz`},
      last_http_status=${original.last_http_status === null ? sql`NULL` : sql`${Number(original.last_http_status)}::integer`},
      last_error=${String(original.last_error)},remote_conflict_ids=${JSON.stringify(original.remote_conflict_ids)}::jsonb,
      updated_at=${String(original.updated_at)}::timestamptz
    WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${reservation.pointContentSignature}
      AND state='conflict' AND attempt_count=${Number(original.attempt_count)+1}
      AND retry_after IS NULL AND last_http_status IS NULL
      AND last_error=${SPENT_STORAGE_ATTEMPT} AND remote_conflict_ids='[]'::jsonb
      AND updated_at=${String(original.updated_at)}::timestamptz
    RETURNING sequence,result_attempt_id,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids,
      to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at`);
  return restored !== undefined && analysisContentHash(restored) === analysisContentHash(original);
}

async function inspectLocal(db: DB, input: ProgressiveWorkerLateStopRecoveryInput, prepared: Prepared, reservation?: ReservedFailure) {
  const [owner] = await db.execute(sql`
    SELECT settings.remote_solver_registered_id AS solver_id,settings.upstream_base_url,settings.remote_solver_auth_token,
      settings.instance_id,settings.instance_name,job.request_payload,job.airfoil_id,job.bc_ids,
      job.simulation_preset_revision_id,job.status,intent.authorization
    FROM sync_api_settings settings
    JOIN registered_remote_solvers solver ON solver.id=settings.remote_solver_registered_id
      AND solver.instance_id=settings.instance_id::text AND solver.revoked_at IS NULL
    JOIN sim_jobs job ON job.id=${input.executionId}::uuid AND job.engine_job_id=job.id::text
    JOIN sync_sweep_promises promise ON promise.id=${input.promiseId}::uuid
      AND promise.id::text=job.request_payload->>'syncPromiseId' AND promise.status='cancelled'
      AND promise.registered_solver_id=solver.id AND promise.source_base_url=settings.upstream_base_url
      AND promise.airfoil_id=job.airfoil_id AND promise.simulation_preset_revision_id=job.simulation_preset_revision_id
    JOIN progressive_worker_submission_intents intent ON intent.sim_job_id=job.id AND intent.assignment_signature=${input.assignmentSignature}
    WHERE settings.id=1 AND settings.remote_solver_enabled AND settings.remote_solver_transfer_paused=false
      AND btrim(settings.remote_solver_auth_token)<>'' AND job.status IN ('done','failed','cancelled')
      AND job.request_payload->>'remoteSolver'='true' AND job.request_payload->>'upstreamBaseUrl'=settings.upstream_base_url
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND NOT EXISTS (SELECT FROM results result WHERE result.sim_job_id=job.id
        AND result.status IN ('pending','queued','running','stale'))
      AND NOT EXISTS (SELECT FROM sim_jobs other WHERE other.id<>job.id AND other.request_payload->>'syncPromiseId'=promise.id::text)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts conflict WHERE conflict.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_reports report WHERE report.sim_job_id=job.id AND report.acknowledged_at IS NULL)
      AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=promise.id AND point.status='active')
      AND NOT EXISTS (SELECT FROM sync_import_conflicts conflict WHERE conflict.status='pending' AND (
        conflict.incoming_payload->>'engineJobId'=job.id::text OR conflict.incoming_payload->>'promiseId'=promise.id::text
        OR conflict.artifact_manifest->>'promiseId'=promise.id::text))
    FOR SHARE OF settings,solver,promise,intent FOR UPDATE OF job
  `);
  if (!owner) refuse("Late-stop recovery has no unchanged cancelled worker owner, or transfers/work are active");
  const payload = owner.request_payload as Record<string,unknown>;
  const envelope = verifyProgressiveRemoteExecution(payload.remoteProgressiveExecution,{
    solverId:String(owner.solver_id),promiseId:input.promiseId,executionId:input.executionId,contentSignature:input.assignmentSignature,
  });
  if (canonicalRemoteHubBaseUrl(String(owner.upstream_base_url)) !== owner.upstream_base_url ||
      canonicalAnalysisJson(payload.engineRequest) !== canonicalAnalysisJson(envelope.request) ||
      !record(owner.authorization) || owner.authorization.kind !== "authorized" ||
      owner.authorization.executionId !== input.executionId || owner.authorization.contentSignature !== input.assignmentSignature ||
      !Array.isArray(owner.bc_ids) || owner.bc_ids.length !== 1 || typeof owner.bc_ids[0] !== "string" || !UUID.test(owner.bc_ids[0]))
    refuse("Late-stop worker authorization or immutable physical request differs");
  const boundaryConditionId = owner.bc_ids[0];
  const [latest] = await db.execute(sql`SELECT sequence FROM progressive_worker_reports
    WHERE sim_job_id=${input.executionId}::uuid ORDER BY sequence DESC LIMIT 1`);
  if (Number(latest?.sequence) !== input.finalReport.sequence) refuse("Late-stop final worker report is no longer the latest report");
  // Lock the selector's existing rows without creating or replacing claims.
  const deliveryPoints = await db.execute(sql`SELECT point_content_signature,received FROM progressive_worker_delivery_points
    WHERE sim_job_id=${input.executionId}::uuid ORDER BY point_content_signature FOR UPDATE`);
  if (input.points.some(point => !deliveryPoints.some(row => row.point_content_signature === point.pointContentSignature && row.received === false)))
    refuse("Late-stop delivery selection is missing or already received");
  const claims = await db.execute(sql`SELECT claim_expires_at FROM progressive_worker_evidence_delivery_claims
    WHERE sim_job_id=${input.executionId}::uuid AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp()
      OR point_content_signature IN (${sql.join(input.points.map(point => sql`${point.pointContentSignature}`),sql`,`)})) FOR UPDATE`);
  const [otherClaims] = await db.execute(sql`SELECT
    EXISTS (SELECT FROM progressive_worker_archive_deliveries WHERE sim_job_id=${input.executionId}::uuid
      AND claim_token IS NOT NULL AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp()))
    OR EXISTS (SELECT FROM progressive_worker_archive_reclaims WHERE sim_job_id=${input.executionId}::uuid
      AND claim_token IS NOT NULL AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp())) AS active`);
  if (claims.length || otherClaims?.active !== false) refuse("Late-stop recovery has an active delivery, archive or reclaim claim");
  const final = prepared.reports.get(input.finalReport.sequence);
  if (!final) refuse("Late-stop final report preparation is missing");
  const finalValidated = validateProgressiveRemoteReport(final.body,envelope);
  if (finalValidated.contentSignature !== input.finalReport.reportContentSignature || !isFinalProgressiveRemoteReport(final.body) ||
      !final.body.stopProof || final.body.stopProof.job_id !== input.executionId || final.body.result === null ||
      final.body.stopProof.ownership_basis === "never_started_cancellation_fence")
    refuse("Late-stop storage requires an exact measured terminal report and physical stop");
  validateProgressiveExecutionStopProof(final.body.stopProof);
  const points = [];
  for (const point of input.points) {
    const [source] = await db.execute(sql`
      SELECT failed.content_signature AS failed_signature,terminal.content_signature AS final_signature,
        concat(failed.tableoid::text,'/',failed.xmin::text,'/',failed.ctid::text) AS failed_version,
        concat(terminal.tableoid::text,'/',terminal.xmin::text,'/',terminal.ctid::text) AS final_version,
        ${prepared.columns.attempts ? sql`attempt.evidence_archive_id,attempt.evidence_storage_event_id` : sql`NULL::uuid AS evidence_archive_id,NULL::uuid AS evidence_storage_event_id`},
        attempt.evidence_payload,to_jsonb(attempt.*)-'evidence_payload' AS attempt,
        jsonb_build_object('airfoil_id',result.airfoil_id,'bc_id',result.bc_id,'simulation_preset_revision_id',result.simulation_preset_revision_id,
          'aoa_deg',result.aoa_deg,'reynolds',result.reynolds,'speed',result.speed,'chord',result.chord,'mach',result.mach) AS result
      FROM progressive_worker_evidence_attempts original
      JOIN progressive_worker_evidence_attempts destination ON destination.sim_job_id=original.sim_job_id
        AND destination.sequence=${input.finalReport.sequence} AND destination.result_attempt_id=original.result_attempt_id
        AND destination.point_content_signature=original.point_content_signature
      JOIN progressive_worker_reports failed ON failed.sim_job_id=original.sim_job_id AND failed.sequence=original.sequence
        AND failed.acknowledged_at IS NOT NULL AND failed.assignment_signature=${input.assignmentSignature}
      JOIN progressive_worker_reports terminal ON terminal.sim_job_id=destination.sim_job_id AND terminal.sequence=destination.sequence
        AND terminal.acknowledged_at IS NOT NULL AND terminal.assignment_signature=${input.assignmentSignature}
        AND terminal.stopped_engine_job_id=${input.executionId}
      JOIN progressive_worker_evidence_receipts original_staged ON original_staged.sim_job_id=original.sim_job_id
        AND original_staged.sequence=original.sequence AND original_staged.content_signature=failed.content_signature
      JOIN progressive_worker_evidence_receipts final_staged ON final_staged.sim_job_id=destination.sim_job_id
        AND final_staged.sequence=destination.sequence AND final_staged.content_signature=terminal.content_signature
      JOIN result_attempts attempt ON attempt.id=original.result_attempt_id AND attempt.sim_job_id=original.sim_job_id
        AND attempt.engine_job_id=${input.executionId} AND attempt.result_id=${point.resultId}::uuid
      JOIN results result ON result.id=attempt.result_id
        AND result.status NOT IN ('running','stale')
        AND (result.sim_job_id IS NULL OR result.status NOT IN ('pending','queued'))
      WHERE original.sim_job_id=${input.executionId}::uuid AND original.sequence=${point.failedReport.sequence}
        AND original.result_attempt_id=${point.resultAttemptId}::uuid AND original.point_content_signature=${point.pointContentSignature}
      FOR SHARE OF original,destination,failed,terminal,original_staged,final_staged,attempt,result
    `);
    const original = prepared.reports.get(point.failedReport.sequence);
    if (!source || !original || source.failed_signature !== point.failedReport.reportContentSignature ||
        source.final_signature !== input.finalReport.reportContentSignature || source.failed_version !== original.version || source.final_version !== final.version)
      refuse("Late-stop original and final report associations are incomplete or changed");
    const first = validateProgressiveRemoteReport(original.body,envelope);
    if (first.contentSignature !== point.failedReport.reportContentSignature || first.report.result === null)
      refuse("Late-stop failed report differs from the pinned original");
    const attempt = source.attempt as Record<string,unknown>, result = source.result as Record<string,unknown>;
    const full = prepared.attempts.get(point.resultAttemptId);
    if ((source.evidence_archive_id ?? null) !== (full?.pin.archiveId ?? null) ||
        (full && source.evidence_storage_event_id !== full.pin.storageEventId))
      refuse("Late-stop original attempt storage changed");
    if (full) await assertAttemptSourcePins(db,[full.pin]);
    let identity: string | undefined;
    let selected: ReturnType<typeof resolveProgressiveReportedPoint> | undefined;
    for (const report of [first.report,final.body]) {
      const reported = resolveProgressiveReportedPoint(report.result!,{
        alpha:Number(attempt.aoa_deg),caseSlug:attempt.engine_case_slug as string|null,
        speed:envelope.request.speeds![0],chord:envelope.request.chord_lengths![0],
      });
      const projection = progressiveRemotePointProjection({...reported,envelope,report});
      const signedIdentity = analysisContentHash({engine:report.status.engine ?? null,resultEngine:report.result!.engine ?? null,
        mesh:report.result!.mesh_recovery_version ?? null,point:reported.contentSignature,evidence:projection.evidencePayload});
      if (reported.contentSignature !== point.pointContentSignature || (identity !== undefined && identity !== signedIdentity) ||
          projection.status !== "done" || projection.source !== "solved" || projection.regime !== "urans" ||
          projection.converged !== true || !validForPolarPoint(reported.point) ||
          attempt.status !== "done" || attempt.source !== "solved" || attempt.regime !== "urans" ||
          attempt.valid_for_polar !== true || attempt.converged !== true ||
          [attempt,result].some(row => row.airfoil_id !== owner.airfoil_id || row.bc_id !== boundaryConditionId ||
            row.simulation_preset_revision_id !== owner.simulation_preset_revision_id || row.aoa_deg !== projection.aoaDeg) ||
          Number(result.reynolds) !== Math.round(projection.reynolds) || result.speed !== projection.speed || result.chord !== projection.chord ||
          (projection.mach !== null && result.mach !== projection.mach) ||
          ["cl","cd","cm"].some(key => typeof attempt[key] !== "number" || !Number.isFinite(attempt[key]) || attempt[key] !== projection[key as "cl"|"cd"|"cm"]) ||
          attempt.unsteady !== projection.unsteady ||
          analysisContentHash(full ? full.payload : source.evidence_payload) !== analysisContentHash(projection.evidencePayload))
        refuse("Late-stop recovery requires unchanged genuinely solved, valid, converged URANS originals in both signed reports");
      identity = signedIdentity; selected = reported;
    }
    const [receipt] = await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
      WHERE sim_job_id=${input.executionId}::uuid AND point_content_signature=${point.pointContentSignature} FOR SHARE`);
    if (receipt) refuse("Late-stop point already has a worker receipt; use its existing receipt history");
    const [storedFailure] = await db.execute(sql`SELECT sequence,result_attempt_id,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids,
      to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at
      FROM progressive_worker_delivery_failures WHERE sim_job_id=${input.executionId}::uuid
        AND point_content_signature=${point.pointContentSignature} FOR UPDATE`);
    const reserved = reservation?.pointContentSignature === point.pointContentSignature ? reservation : undefined;
    if (reserved && (!storedFailure || analysisContentHash(storedFailure) !== reserved.signature))
      refuse("Late-stop reserved delivery attempt changed before direct storage");
    const failure = reserved ? reserved.original : storedFailure;
    if (!failure || Number(failure.sequence) !== point.failedReport.sequence || failure.result_attempt_id !== point.resultAttemptId ||
        failure.state !== "conflict" || failure.retry_after !== null || failure.last_http_status !== 409 || failure.last_error !== LATE_STOP_STORAGE_REFUSAL ||
        !Number.isSafeInteger(failure.attempt_count) || Number(failure.attempt_count) < 1 || Number(failure.attempt_count) >= 5 ||
        typeof failure.updated_at !== "string" || !TIMESTAMP.test(failure.updated_at) || !(Date.parse(failure.updated_at)>0) ||
        !Array.isArray(failure.remote_conflict_ids) || failure.remote_conflict_ids.length !== 0)
      refuse("Late-stop recovery requires the exact missing-stop-ack refusal, its original sequence, no import conflicts and fewer than five attempts");
    points.push({ point,source:selected!,failure:{updatedAt:String(failure.updated_at),attemptCount:Number(failure.attempt_count),row:failure},
      signature:analysisContentHash({point,attempt,result,identity,failedVersion:source.failed_version,finalVersion:source.final_version,
        storage:full?.pin ?? null,failure}) });
  }
  return { owner,envelope,points,stopProofSignature:analysisContentHash(final.body.stopProof),
    signature:analysisContentHash({solver:owner.solver_id,upstream:owner.upstream_base_url,instance:owner.instance_id,
      instanceName:owner.instance_name,status:owner.status,authorization:owner.authorization,request:payload,
      credentialSignature:analysisContentHash(owner.remote_solver_auth_token)}) };
}
type LocalInspection = Awaited<ReturnType<typeof inspectLocal>>;

async function readHubInspection(db: DB, input: ProgressiveWorkerLateStopRecoveryInput, local: LocalInspection, fetcher: typeof fetch, signal: AbortSignal) {
  const sequences = [...new Set(input.points.map(point => point.failedReport.sequence))].sort((a,b) => a-b);
  const body: unknown = await cancellable(signal, () => readProgressiveAssignment(
    db, String(local.owner.upstream_base_url), signal,
    () => fetcher(`${local.owner.upstream_base_url}/progressive-executions/${input.executionId}?lateStopStorageSequences=${sequences.join(",")}`, {
      headers: { "x-xfoilfoam-solver-token": String(local.owner.remote_solver_auth_token) }, redirect: "error", signal,
    }), async (response) => {
      if (!response.ok) refuse("Authenticated hub late-stop inspection refused or is unavailable");
      return response.json();
    }, "background"));
  signal.throwIfAborted();
  const hub = record(body) ? body.lateStopStorage : undefined;
  if (!record(hub) || hub.version !== 1 || hub.closedOwner !== true || hub.executionId !== input.executionId ||
      hub.promiseId !== input.promiseId || hub.assignmentSignature !== input.assignmentSignature ||
      !record(hub.stop) || typeof hub.stop.acknowledgedAt !== "string" || !TIMESTAMP.test(hub.stop.acknowledgedAt) ||
      !Number.isFinite(Date.parse(hub.stop.acknowledgedAt)) ||
      hub.stop.proofSignature !== local.stopProofSignature || analysisContentHash(hub.stop.proof) !== local.stopProofSignature ||
      analysisContentHash(hub.finalReport) !== analysisContentHash(input.finalReport) || !Array.isArray(hub.reports))
    refuse("Authenticated hub stop acknowledgement is missing or differs from the pinned final report");
  const reportPins = [...new Map([input.finalReport,...input.points.map(point => point.failedReport)].map(pin => [pin.sequence,pin])).values()]
    .sort((a,b) => a.sequence-b.sequence);
  if (analysisContentHash(hub.reports) !== analysisContentHash(reportPins))
    refuse("Authenticated hub original and final report associations differ");
  const [stopTime] = await db.execute(sql`SELECT
    ${hub.stop.acknowledgedAt}::timestamptz>=${(hub.stop.proof as {observed_at:string}).observed_at}::timestamptz
      AND ${hub.stop.acknowledgedAt}::timestamptz<=clock_timestamp() AS valid`);
  if (stopTime?.valid !== true)
    refuse("Authenticated hub stop acknowledgement predates its physical stop or is in the future");
  // Compare the actual database timestamps without truncating microseconds.
  for (const selected of local.points) {
    const [ordered] = await db.execute(sql`SELECT ${hub.stop.acknowledgedAt}::timestamptz > ${selected.failure.updatedAt}::timestamptz AS later`);
    if (ordered?.later !== true) refuse("Hub physical-stop acknowledgement must be strictly later than every selected last failure");
  }
  return hub as unknown as Awaited<ReturnType<typeof readProgressiveLateStopStorageInspection>>;
}

function assertFresh(inspectedAt: string) {
  const elapsed = Date.now()-Date.parse(inspectedAt);
  if (elapsed < 0 || elapsed > FRESH_MS) refuse("Late-stop dry-run is stale; inspect the exact selection again");
}

/** Explicit operator entrypoint. Never called by the delivery selector or
 * automatic retry. Only the authenticated retained endpoint can mint receipts. */
export function recoverProgressiveWorkerLateStopStorage(
  db: DB,
  supplied: ProgressiveWorkerLateStopRecoveryInput,
  options: { apply?: boolean; fetcher?: typeof fetch; signal?: AbortSignal } = {},
) {
  const input = parseProgressiveWorkerLateStopRecoveryInput(supplied);
  if (configuredDeploymentRole() !== "remote-solver") refuse("Late-stop storage recovery requires the registered remote-solver role");
  if (options.apply && !input.dryRun) refuse("Late-stop apply requires a fresh exact dry-run signature");
  if (options.apply && input.dryRun) assertFresh(input.dryRun.inspectedAt);
  const signal = AbortSignal.any([AbortSignal.timeout(120_000),...(options.signal ? [options.signal] : [])]);
  const fetcher = options.fetcher ?? fetch;
  return withWorkerReportDeliveryReads(db,async () => {
    signal.throwIfAborted();
    const [transfers] = await db.execute(sql`SELECT remote_solver_enabled AS enabled,
      remote_solver_transfer_paused AS paused,btrim(remote_solver_auth_token)<>'' AS authenticated
      FROM sync_api_settings WHERE id=1`);
    if (transfers?.enabled !== true || transfers.paused !== false || transfers.authenticated !== true)
      refuse("Late-stop worker transfers are paused, disabled or unauthenticated");
    const prepared = await withProgressiveReportReadSignal(signal,() => prepareSources(db,input,signal));
    const transact = <T>(action: (connection: DB) => Promise<T>) => db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      return withWorkerReportDeliveryConnection(db,connection,async () => {
        await connection.execute(sql`SET LOCAL lock_timeout='2s'`);
        await connection.execute(sql`SET LOCAL statement_timeout='10s'`);
        return action(connection);
      });
    });
    const {local,hub,inspectedAt,manifest,dryRun} = await transact(async connection => {
      signal.throwIfAborted();
      const local = await inspectLocal(connection,input,prepared);
      const hub = await readHubInspection(connection,input,local,fetcher,signal);
      const inspectedAt = options.apply ? input.dryRun!.inspectedAt : new Date().toISOString();
      assertFresh(inspectedAt);
      const {dryRun:_previous,...manifest} = input;
      const manifestSignature = analysisContentHash({kind:"progressive-worker-late-stop-storage-v1",manifest,inspectedAt,
        owner:local.signature,points:local.points.map(point => point.signature),hub});
      if (options.apply && input.dryRun!.manifestSignature !== manifestSignature)
        refuse("Late-stop exact dry-run state changed; inspect the original selection again");
      return {local,hub,inspectedAt,manifest,dryRun:{inspectedAt,manifestSignature}};
    });
    if (!options.apply) return {mode:"dry-run" as const,manifest:{...manifest,dryRun},selectedCount:input.points.length,storedCount:0,
      points:input.points.map(point => ({...point,outcome:"would_store" as const}))};
    const outcomes: Array<{pointContentSignature:string;outcome:"stored"|"blocked"|"not_sent";reason?:string}> = [];
    for (let index=0;index<input.points.length;index++) {
      const point = input.points[index];
      const remaining = {...input,points:input.points.slice(index)};
      let reservation: ReservedFailure|undefined, responseStatus: number|null = null;
      let conflicts: string[] = [];
      let retainedPostInvoked = false;
      const revalidate = async (connection: DB, reserved?: ReservedFailure) => {
        signal.throwIfAborted(); assertFresh(inspectedAt);
        const current = await inspectLocal(connection,remaining,prepared,reserved);
        const currentHub = await readHubInspection(connection,input,current,fetcher,signal);
        if (current.signature !== local.signature || analysisContentHash(currentHub) !== analysisContentHash(hub) ||
            current.points.some((selected,i) => selected.signature !== local.points[index+i].signature))
          refuse("Late-stop ownership, failure or original source changed before direct storage");
        signal.throwIfAborted(); assertFresh(inspectedAt);
        return current;
      };
      try {
        // Commit the spent marker before any remote write. A lost response,
        // crashed process or rolled-back receipt transaction cannot undo it.
        reservation = await transact(async connection => {
          const current = await revalidate(connection);
          const selected = current.points[0];
          const [updated] = await connection.execute(sql`UPDATE progressive_worker_delivery_failures
            -- A reservation is not a new failure: keep the actual refusal time
            -- for the authenticated stop-acknowledgement ordering check.
            SET attempt_count=attempt_count+1,retry_after=NULL,last_http_status=NULL,last_error=${SPENT_STORAGE_ATTEMPT}
            WHERE sim_job_id=${input.executionId}::uuid AND point_content_signature=${point.pointContentSignature}
              AND state='conflict' AND sequence=${point.failedReport.sequence} AND result_attempt_id=${point.resultAttemptId}::uuid
              AND last_http_status=409 AND last_error=${LATE_STOP_STORAGE_REFUSAL} AND remote_conflict_ids='[]'::jsonb
              AND retry_after IS NULL AND attempt_count=${selected.failure.attemptCount} AND attempt_count<5
              AND updated_at=${selected.failure.updatedAt}::timestamptz
            RETURNING sequence,result_attempt_id,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids,
              to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at`);
          if (!updated) refuse("Late-stop failure changed before its bounded delivery attempt");
          return {pointContentSignature:point.pointContentSignature,original:selected.failure.row,signature:analysisContentHash(updated)};
        });
        await transact(async connection => {
          const current = await revalidate(connection,reservation);
          const selected = current.points[0];
          const requestBody = JSON.stringify({promiseId:input.promiseId,sourceInstanceId:current.owner.instance_id,
            sourceInstanceName:current.owner.instance_name,results:[{aoaDeg:selected.source.point.aoa_deg,engineJobId:input.executionId,
              engineCaseSlug:selected.source.point.case_slug ?? null,remoteResultId:point.resultId,remoteResultAttemptId:point.resultAttemptId,
              progressiveEvidence:{...input.finalReport,pointContentSignature:point.pointContentSignature}}]});
          const response = await cancellable(signal,() => {
            retainedPostInvoked = true;
            return fetcher(`${current.owner.upstream_base_url}/retained-progressive-evidence`,{
              method:"POST",headers:{"content-type":"application/json","x-xfoilfoam-solver-token":String(current.owner.remote_solver_auth_token)},
              redirect:"error",signal,body:requestBody,
            });
          });
          responseStatus = response.status;
          const responseBody: unknown = await cancellable(signal,() => response.json());
          if (record(responseBody) && Array.isArray(responseBody.conflictIds) &&
              responseBody.conflictIds.every(id => typeof id === "string" && UUID.test(id)) && responseBody.conflictIds.length<=128)
            conflicts = [...new Set(responseBody.conflictIds as string[])];
          signal.throwIfAborted();
          if (!response.ok || !record(responseBody) || !Array.isArray(responseBody.conflictIds) || responseBody.conflictIds.length !== 0 ||
              !Array.isArray(responseBody.progressiveEvidenceReceipts) || responseBody.progressiveEvidenceReceipts.length !== 1)
            refuse("Late-stop retained storage refused or returned import conflicts");
          const receipt: unknown = responseBody.progressiveEvidenceReceipts[0];
          if (!record(receipt) || receipt.storageOnly !== true || receipt.sequence !== input.finalReport.sequence ||
              receipt.kind !== "retained-progressive-attempt")
            refuse("Late-stop retained endpoint did not acknowledge the exact storage-only final source");
          await recordProgressiveWorkerEvidenceReceipt(connection,receipt,{
            executionId:input.executionId,pointContentSignature:point.pointContentSignature,resultId:point.resultId,resultAttemptId:point.resultAttemptId,
          });
          signal.throwIfAborted();
        });
        outcomes.push({pointContentSignature:point.pointContentSignature,outcome:"stored"});
      } catch (error) {
        const spent = reservation;
        let restored = false;
        if (spent && !retainedPostInvoked) {
          // A revalidation/claim refusal before the actual retained POST must
          // not consume a send attempt. Restore only the exact reserved row;
          // a CAS miss or database error deliberately leaves it spent.
          try {
            restored = await transact(connection => restorePreSendFailure(connection,input.executionId,spent));
          } catch {
            restored = false;
          }
        }
        if (spent && (retainedPostInvoked || !restored)) {
          // POST invocation, timeout, uncertain response, crash recovery, and a
          // failed CAS all retain the durable spent marker. Only enrich it when
          // this process definitely invoked the retained endpoint.
          if (retainedPostInvoked) await transact(async connection => connection.execute(sql`UPDATE progressive_worker_delivery_failures
            SET state='conflict',retry_after=NULL,last_http_status=${responseStatus},last_error=${SPENT_STORAGE_ATTEMPT},
              remote_conflict_ids=${JSON.stringify(conflicts)}::jsonb,updated_at=clock_timestamp()
            WHERE sim_job_id=${input.executionId}::uuid AND point_content_signature=${point.pointContentSignature}
              AND state='conflict' AND last_error=${SPENT_STORAGE_ATTEMPT}
              AND sequence=${point.failedReport.sequence} AND result_attempt_id=${point.resultAttemptId}::uuid
              AND retry_after IS NULL AND last_http_status IS NULL AND remote_conflict_ids='[]'::jsonb
              AND updated_at=${String(spent.original.updated_at)}::timestamptz
              AND attempt_count=${Number(spent.original.attempt_count)+1}`));
        }
        const reason = error instanceof ProgressiveWorkerLateStopRecoveryRefused ? error.message
          : signal.aborted ? "Late-stop exchange was cancelled or exceeded its deadline"
          : "Late-stop exchange did not produce an authenticated exact storage-only receipt";
        outcomes.push({pointContentSignature:point.pointContentSignature,outcome:"blocked",reason},
          ...input.points.slice(index+1).map(remaining => ({pointContentSignature:remaining.pointContentSignature,outcome:"not_sent" as const})));
        break;
      }
    }
    return {mode:"apply" as const,manifest:{...manifest,dryRun},selectedCount:input.points.length,
      storedCount:outcomes.filter(point => point.outcome === "stored").length,points:outcomes};
  });
}
