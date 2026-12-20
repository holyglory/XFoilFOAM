import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import {
  analysisContentHash, verifyProgressiveEvidenceCustodyReceipt,
  type DB, type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import {
  installProgressiveReportArchiveReader,
  withProgressiveReportReadSignal,
} from "@aerodb/db/progressive-report-reader";
import { sql } from "drizzle-orm";
import { configuredDeploymentRole } from "./config";
import { preflightProgressiveArchive } from "./progressive-archive-reclaim";
import { assertProgressiveWorkerReportSignature } from "./progressive-remote-jobs";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { makeWorkerDeliveryArchiveReader } from "./progressive-worker-report-read";

const ARCHIVED_REPORT_READ_TIMEOUT = "Archived progressive full report read timed out";

type RetryTarget = {
  jobId: string;
  pointSignature: string;
  uploadId: string;
  attemptCount: number;
};

export type ProgressiveArchiveReadbackReaderKind = "bucket" | "broker" | "none";

/** Select the same authenticated archive reader used by the sweeper process.
 * Remote-solver mode always uses its registered broker; a hub may use its
 * configured bucket, while a bucketless hub remains deliberately refused. */
export function installProgressiveArchiveReadbackReader(
  db: DB,
): ProgressiveArchiveReadbackReaderKind {
  if (configuredDeploymentRole() === "remote-solver") {
    installProgressiveReportArchiveReader(makeWorkerDeliveryArchiveReader(db));
    return "broker";
  }
  const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
  if (bucket) {
    installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(bucket));
    return "bucket";
  }
  installProgressiveReportArchiveReader(null);
  return "none";
}

/** Bring one deferred queue entry forward after an authenticated complete read.
 * The normal claim service retains exclusive ownership of filesystem reclamation.
 */
export async function recheckDeferredProgressiveArchive(db: DB, target: RetryTarget, signal: AbortSignal) {
  const pending = sql`SELECT q.retry_after::text AS retry, q.last_error, ar.receipt AS signed,
    h.result_attempt_id::text AS attempt, h.receipt->>'resultAttemptId' AS canonical_attempt,
    sp.id::text AS promise, s.remote_solver_registered_id::text AS solver, s.remote_solver_auth_token AS token,
    s.upstream_base_url AS base
    FROM progressive_worker_archive_reclaims q JOIN progressive_worker_archive_receipts ar USING(sim_job_id,point_content_signature)
    JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
    JOIN sim_jobs j ON j.id=q.sim_job_id AND j.engine_job_id=j.id::text
    JOIN sync_sweep_promises sp ON sp.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND sp.registered_solver_id=s.remote_solver_registered_id AND sp.source_base_url=s.upstream_base_url
    WHERE q.sim_job_id=${target.jobId}::uuid AND q.point_content_signature=${target.pointSignature}
      AND ar.brokered_upload_id=${target.uploadId}::uuid AND q.attempt_count=${target.attemptCount}
      AND q.completed_at IS NULL AND q.claim_token IS NULL AND q.claim_expires_at IS NULL AND q.retry_after>clock_timestamp()
      AND q.last_error IN ('Progressive archive readback returned HTTP 503','Registered archive admission remains busy (HTTP 503)',${ARCHIVED_REPORT_READ_TIMEOUT})
      AND j.status IN ('cancelled','done','failed') AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND j.request_payload?'remoteProgressiveExecution' AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
      AND NOT s.remote_solver_transfer_paused AND s.remote_solver_auth_token<>''
      AND EXISTS(SELECT FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id AND wr.stopped_engine_job_id=j.engine_job_id)
      AND NOT EXISTS(SELECT FROM sync_remote_hub_binding_receipts l WHERE l.result_attempt_id=h.result_attempt_id)`;
  // The timeout path must pin the exact acknowledged source report for this
  // point before any cloud I/O. This is deliberately separate from `pending`
  // so existing HTTP-503 retries keep their established, archive-only path.
  const reportSource = sql`SELECT source.sequence::text AS report_sequence,
      report.content_signature AS report_signature
    FROM progressive_worker_hub_receipts h
    JOIN progressive_worker_evidence_attempts source
      ON source.sim_job_id=h.sim_job_id AND source.sequence=h.sequence
      AND source.result_attempt_id=h.result_attempt_id
      AND source.point_content_signature=h.point_content_signature
    JOIN result_attempts attempt
      ON attempt.id=source.result_attempt_id AND attempt.sim_job_id=source.sim_job_id
      AND attempt.engine_job_id=source.sim_job_id::text
    JOIN progressive_worker_reports report
      ON report.sim_job_id=source.sim_job_id AND report.sequence=source.sequence
    WHERE h.sim_job_id=${target.jobId}::uuid
      AND h.point_content_signature=${target.pointSignature}
      AND report.acknowledged_at IS NOT NULL
      AND report.archived_at IS NOT NULL AND report.archive_bundle_id IS NOT NULL`;
  const rows = await db.execute(pending);
  if (!rows.length) return { status: "unchanged" } as const;
  if (rows.length !== 1) throw Error("Ambiguous registered point retry");
  const row = rows[0]!;
  const signed = row.signed as {receipt: ProgressiveEvidenceCustodyReceipt; receiptHmac: string};
  const result = verifyProgressiveEvidenceCustodyReceipt(signed, String(row.token), signed.receipt);
  if (result.source.engineJobId !== target.jobId || result.brokeredUploadId !== target.uploadId ||
      result.source.solverId !== row.solver || result.source.promiseId !== row.promise ||
      result.source.remoteResultAttemptId !== row.attempt || result.canonical.resultAttemptId !== row.canonical_attempt ||
      result.source.progressiveEvidence.pointContentSignature !== target.pointSignature)
    throw Error("Registered retry differs from its signed point owner");
  const timedOutReport = row.last_error === ARCHIVED_REPORT_READ_TIMEOUT;
  let reportBinding: Record<string, unknown> | undefined;
  if (timedOutReport) {
    const reportRows = await db.execute(reportSource);
    if (reportRows.length !== 1)
      throw Error("Archived timeout has no exact acknowledged point report");
    reportBinding = reportRows[0]!;
    const sequence = Number(reportBinding.report_sequence);
    const signature = String(reportBinding.report_signature);
    if (!Number.isSafeInteger(sequence) || sequence < 1 || !/^[a-f0-9]{64}$/.test(signature))
      throw Error("Archived timeout has a malformed point report binding");
    if (result.source.progressiveEvidence.reportContentSignature !== signature)
      throw Error("Archived timeout differs from its signed report owner");
    // b42fc28f's unscoped verifier performs the fresh full report read and
    // checks the worker HMAC, immutable assignment, request and result owner.
    // It runs before the transaction so no SQL lock spans cloud I/O.
    await withProgressiveReportReadSignal(signal, () =>
      assertProgressiveWorkerReportSignature(db, target.jobId, sequence, signature));
  }
  const base = canonicalRemoteHubBaseUrl(String(row.base));
  const url = new URL(`/api/sync/v1/evidence-uploads/${target.uploadId}/download`, base);
  await preflightProgressiveArchive(url.toString(), String(row.token), result.remote, signal);
  const moved = await db.transaction(async (tx) => {
    signal.throwIfAborted();
    const locked = await tx.execute(sql`${pending} FOR UPDATE OF q SKIP LOCKED`);
    if (locked.length !== 1 || analysisContentHash(locked[0]) !== analysisContentHash(row)) return false;
    if (reportBinding) {
      const currentReport = await tx.execute(reportSource);
      if (currentReport.length !== 1 || analysisContentHash(currentReport[0]) !== analysisContentHash(reportBinding))
        return false;
    }
    const updated = await tx.execute(sql`UPDATE progressive_worker_archive_reclaims SET retry_after=clock_timestamp()
      WHERE sim_job_id=${target.jobId}::uuid AND point_content_signature=${target.pointSignature}
        AND attempt_count=${target.attemptCount} AND completed_at IS NULL AND claim_token IS NULL
      RETURNING sim_job_id`);
    return updated.length === 1;
  });
  return {
    status: moved ? "rescheduled" as const : "unchanged" as const, uploadId: target.uploadId,
    generation: result.remote.generation, storedSha256: result.remote.storedSha256,
    storedByteSize: result.remote.storedByteSize, previousRetry: String(row.retry),
  };
}
