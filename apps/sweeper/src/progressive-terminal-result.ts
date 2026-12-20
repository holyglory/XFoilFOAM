import {
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  validateProgressiveRemoteReport,
  verifyProgressiveEvidenceCustodyReceipt,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { sql, type SQL } from "drizzle-orm";

// These immutable receipts are written only after the normal signed delivery
// and physical archive verification. Protect their exact current result from
// the legacy unaccepted-result requeue. This is custody, not CFD acceptance.
export function retainedCompletedWorkerResult(
  result: SQL,
  options: { allowProvisionalSteady?: boolean } = {},
) {
  // Only terminal mirror settlement may retain a provisional steady point.
  // The ordinary unaccepted-result release keeps its accepted-only guard.
  const provisional = options.allowProvisionalSteady === true
    ? sql`classification.state='needs_urans' AND ${result}.status='stale'
      AND classification.airfoil_id=a.airfoil_id
      AND classification.simulation_preset_revision_id=a.simulation_preset_revision_id
      AND classification.aoa_deg=a.aoa_deg AND classification.regime::text=a.regime::text
      AND (classification.result_id IS NULL OR classification.result_id=${result}.id)
      AND classification.superseded_by_result_id IS NULL
      AND a.regime='rans' AND a.unsteady IS FALSE AND ${result}.unsteady IS FALSE
      AND ${result}.fidelity='rans' AND a.evidence_payload->>'fidelity'='rans'
      AND NOT EXISTS (SELECT FROM result_classifications other WHERE other.result_id=${result}.id
        AND other.id<>classification.id AND (
          other.result_attempt_id IS NULL AND other.state='needs_urans'
          AND other.airfoil_id=classification.airfoil_id
          AND other.simulation_preset_revision_id=classification.simulation_preset_revision_id
          AND other.aoa_deg=classification.aoa_deg AND other.regime::text=classification.regime::text
          AND other.superseded_by_result_id IS NULL
          AND other.classifier_version=classification.classifier_version AND other.reasons=classification.reasons
        ) IS NOT TRUE)`
    : sql`false`;
  return sql`EXISTS (SELECT FROM result_attempts a
    JOIN sim_jobs job ON job.id=a.sim_job_id AND job.engine_job_id=job.id::text
    JOIN sync_sweep_promises owned ON owned.id=CASE WHEN job.request_payload->>'syncPromiseId' ~ '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$'
      THEN (job.request_payload->>'syncPromiseId')::uuid END
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=job.id AND h.result_attempt_id=a.id
    JOIN progressive_worker_evidence_attempts link ON (link.sim_job_id,link.sequence,link.result_attempt_id,link.point_content_signature)=
      (h.sim_job_id,h.sequence,h.result_attempt_id,h.point_content_signature)
    JOIN progressive_worker_evidence_receipts staged ON (staged.sim_job_id,staged.sequence)=(h.sim_job_id,h.sequence)
    JOIN progressive_worker_reports reported ON reported.sim_job_id=h.sim_job_id AND reported.sequence=h.sequence
    JOIN progressive_worker_archive_receipts ar ON (ar.sim_job_id,ar.point_content_signature)=(h.sim_job_id,h.point_content_signature)
    JOIN progressive_worker_archive_reclaims reclaimed ON (reclaimed.sim_job_id,reclaimed.point_content_signature)=(ar.sim_job_id,ar.point_content_signature)
    WHERE a.id=${result}.current_result_attempt_id AND a.result_id=${result}.id
      AND ${result}.status IN ('done','stale') AND a.status='done' AND a.valid_for_polar IS TRUE AND a.converged IS TRUE
      AND a.evidence_archive_id IS NULL AND a.cl IS NOT NULL AND a.cd IS NOT NULL AND a.cm IS NOT NULL
      AND a.regime::text IS NOT DISTINCT FROM ${result}.regime::text AND a.evidence_payload->>'fidelity' IS NOT DISTINCT FROM ${result}.fidelity
      AND a.source='solved'
      AND (a.cl,a.cd,a.cm) IS NOT DISTINCT FROM (${result}.cl,${result}.cd,${result}.cm)
      AND a.airfoil_id=${result}.airfoil_id AND a.bc_id=${result}.bc_id
      AND a.simulation_preset_revision_id=${result}.simulation_preset_revision_id AND a.aoa_deg=${result}.aoa_deg
      AND a.sim_job_id=${result}.sim_job_id AND a.engine_job_id=${result}.engine_job_id
      AND a.engine_case_slug IS NOT DISTINCT FROM ${result}.engine_case_slug AND a.engine_job_id=job.id::text
      AND a.airfoil_id=job.airfoil_id AND a.simulation_preset_revision_id=job.simulation_preset_revision_id
      AND job.bc_ids ? a.bc_id::text AND job.request_payload ? 'remoteProgressiveExecution'
      AND owned.status='active' AND owned.request_payload->>'progressiveExecutionId'=job.id::text
      AND owned.airfoil_id=job.airfoil_id AND owned.simulation_preset_revision_id=job.simulation_preset_revision_id
      AND owned.registered_solver_id::text=job.request_payload#>>'{remoteProgressiveExecution,solverId}'
      AND owned.source_base_url=job.request_payload->>'upstreamBaseUrl'
      AND job.status IN ('done','failed','cancelled') AND job.engine_state IN ('completed','failed','cancelled')
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND reported.assignment_signature=job.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
      AND reported.acknowledged_at IS NOT NULL AND reported.archive_bundle_id IS NULL
      AND staged.content_signature=reported.content_signature AND reclaimed.completed_at IS NOT NULL
      AND h.receipt->>'kind'='retained-progressive-attempt' AND h.receipt->>'version'='1'
      AND h.receipt->>'executionId'=job.id::text AND h.receipt->>'sequence'=h.sequence::text
      AND h.receipt->>'pointContentSignature'=h.point_content_signature
      AND h.receipt->>'remoteResultId'=${result}.id::text AND h.receipt->>'remoteResultAttemptId'=a.id::text
      AND ar.brokered_upload_id::text=ar.receipt#>>'{receipt,brokeredUploadId}'
      AND ar.receipt#>>'{receipt,source,engineJobId}'=job.id::text
      AND ar.receipt#>>'{receipt,source,promiseId}'=job.request_payload->>'syncPromiseId'
      AND ar.receipt#>>'{receipt,source,solverId}'=job.request_payload#>>'{remoteProgressiveExecution,solverId}'
      AND ar.receipt#>>'{receipt,source,remoteResultId}'=${result}.id::text
      AND ar.receipt#>>'{receipt,source,remoteResultAttemptId}'=a.id::text
      AND ar.receipt#>>'{receipt,source,progressiveEvidence,sequence}'=h.sequence::text
      AND ar.receipt#>>'{receipt,source,progressiveEvidence,reportContentSignature}'=reported.content_signature
      AND ar.receipt#>>'{receipt,source,progressiveEvidence,pointContentSignature}'=h.point_content_signature
      AND ar.receipt#>>'{receipt,canonical,resultId}'=h.receipt->>'resultId'
      AND ar.receipt#>>'{receipt,canonical,resultAttemptId}'=h.receipt->>'resultAttemptId'
      AND EXISTS (SELECT FROM solver_evidence_artifacts manifest WHERE manifest.result_attempt_id=a.id
        AND manifest.result_id=${result}.id AND manifest.engine_job_id=job.id::text AND manifest.kind='manifest'
        AND manifest.sha256=ar.receipt#>>'{receipt,remote,manifestSha256}'
        AND manifest.byte_size::text=ar.receipt#>>'{receipt,remote,manifestByteSize}')
      AND NOT EXISTS (SELECT FROM result_classifications classification WHERE classification.result_attempt_id=a.id
        AND classification.state<>'accepted' AND (${provisional}) IS NOT TRUE)
      AND NOT EXISTS (SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=job.id AND r.acknowledged_at IS NULL)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_failures d WHERE d.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries d WHERE d.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_staging_failures d WHERE d.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts d WHERE d.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims d WHERE d.sim_job_id=job.id AND d.claim_expires_at>clock_timestamp())
      AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries d WHERE d.sim_job_id=job.id AND d.state NOT IN ('delivered','superseded'))
      AND NOT EXISTS (SELECT FROM sync_remote_promise_cancellations d WHERE d.promise_id::text=job.request_payload->>'syncPromiseId' AND d.state<>'delivered')
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts d WHERE d.sim_job_id=job.id AND d.outcome='running')
      AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=job.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=job.id::text))
      AND NOT EXISTS (SELECT FROM sim_urans_requests request WHERE request.continue_from_result_id=${result}.id
        AND request.state IN ('pending','submitted','running','ingesting'))
      AND NOT EXISTS (SELECT FROM sim_urans_verify_queue request WHERE request.latest_result_attempt_id=a.id AND request.state IN ('pending','running'))
      AND NOT EXISTS (SELECT FROM sim_precalc_obligation_attempts source JOIN sim_precalc_obligations obligation ON obligation.id=source.obligation_id
        WHERE source.result_attempt_id=a.id AND obligation.state IN ('pending','running')))`;
}

type CompletedPin = {
  result: string;
  attempt: string;
  point: string;
  sequence: number;
  resultVersion: string;
  attemptVersion: string;
  reportVersion: string;
  classificationVersion: string | null;
  resultClassificationVersion: string | null;
  receipt: unknown;
  custody: unknown;
};
export type TerminalCompletedResults = CompletedPin[];

// The mirror must additionally authenticate the full signed point and archive
// receipt before a historical stale projection can cease blocking settlement.
export async function readTerminalCompletedResults(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  token: string,
): Promise<TerminalCompletedResults> {
  const rows =
    await db.execute(sql`SELECT r.id,a.id AS attempt,h.point_content_signature,h.sequence,h.receipt,ar.receipt AS custody,
    ar.brokered_upload_id,a.evidence_payload,a.aoa_deg,a.engine_case_slug,a.regime,r.speed,r.chord,r.mach,r.reynolds,
    r.xmin::text||'/'||r.ctid::text AS result_version,a.xmin::text||'/'||a.ctid::text AS attempt_version,
    reported.tableoid::text||'/'||reported.xmin::text||'/'||reported.ctid::text AS report_version,
    classification.xmin::text||'/'||classification.ctid::text AS classification_version,
    result_classification.xmin::text||'/'||result_classification.ctid::text AS result_classification_version
    FROM results r JOIN result_attempts a ON a.id=r.current_result_attempt_id
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.id
    JOIN progressive_worker_archive_receipts ar ON (ar.sim_job_id,ar.point_content_signature)=(h.sim_job_id,h.point_content_signature)
    JOIN progressive_worker_reports reported ON reported.sim_job_id=h.sim_job_id AND reported.sequence=h.sequence
    LEFT JOIN result_classifications classification ON classification.result_attempt_id=a.id
    LEFT JOIN result_classifications result_classification ON result_classification.result_id=r.id
    WHERE r.sim_job_id=${execution}::uuid AND r.status='stale'
      AND ${retainedCompletedWorkerResult(sql`r`, { allowProvisionalSteady: true })} ORDER BY r.id LIMIT 65`);
  if (rows.length > 64) return [];
  const reports = new Map<
    number,
    ReturnType<typeof validateProgressiveRemoteReport> | null
  >();
  const pins: TerminalCompletedResults = [];
  for (const row of rows) {
    const sequence = Number(row.sequence);
    if (!reports.has(sequence)) {
      const [stored] =
        await db.execute(sql`SELECT resolve_progressive_report(r.report,r.result_payload_hash) AS original,r.content_signature
        FROM progressive_worker_reports r WHERE r.sim_job_id=${execution}::uuid AND r.sequence=${sequence}
          AND r.assignment_signature=${envelope.contentSignature} AND r.acknowledged_at IS NOT NULL AND r.archive_bundle_id IS NULL`);
      let verified: ReturnType<typeof validateProgressiveRemoteReport> | null =
        null;
      try {
        if (stored) {
          const value = validateProgressiveRemoteReport(
            stored.original,
            envelope,
          );
          if (
            value.report.sequence === sequence &&
            value.contentSignature === stored.content_signature
          )
            verified = value;
        }
      } catch {
        /* An unverifiable original remains unfinished. */
      }
      reports.set(sequence, verified);
    }
    const verified = reports.get(sequence);
    const source =
      verified?.report.result &&
      progressiveReportedPointSources(verified.report.result).find(
        (s) => s.contentSignature === row.point_content_signature,
      );
    if (!verified || !source) continue;
    const projection = progressiveRemotePointProjection({
      ...source,
      envelope,
      report: verified.report,
    });
    if (
      projection.status !== "done" ||
      projection.converged !== true ||
      projection.regime !== row.regime ||
      projection.speed !== row.speed ||
      projection.chord !== row.chord ||
      (projection.mach !== null && projection.mach !== row.mach) ||
      Math.round(projection.reynolds) !== Number(row.reynolds) ||
      analysisContentHash(projection.evidencePayload) !==
        analysisContentHash(row.evidence_payload)
    )
      continue;
    const signed = row.custody as {
      receipt?: ProgressiveEvidenceCustodyReceipt;
    };
    if (!signed?.receipt) continue;
    try {
      verifyProgressiveEvidenceCustodyReceipt(signed, token, {
        source: {
          solverId: envelope.solverId,
          promiseId: envelope.promiseId,
          engineJobId: execution,
          aoaDeg: Number(row.aoa_deg),
          engineCaseSlug: row.engine_case_slug as string | null,
          remoteResultId: String(row.id),
          remoteResultAttemptId: String(row.attempt),
          progressiveEvidence: {
            sequence,
            reportContentSignature: verified.contentSignature,
            pointContentSignature: source.contentSignature,
          },
        },
        brokeredUploadId: String(row.brokered_upload_id),
        remote: signed.receipt.remote,
      });
    } catch {
      continue;
    }
    pins.push({
      result: String(row.id),
      attempt: String(row.attempt),
      point: source.contentSignature,
      sequence,
      resultVersion: String(row.result_version),
      attemptVersion: String(row.attempt_version),
      reportVersion: String(row.report_version),
      classificationVersion: row.classification_version == null ? null : String(row.classification_version),
      resultClassificationVersion: row.result_classification_version == null ? null : String(row.result_classification_version),
      receipt: row.receipt,
      custody: row.custody,
    });
  }
  return pins;
}

export function provenTerminalCompletedResult(
  pins: TerminalCompletedResults,
  result: SQL,
) {
  if (!pins.length) return sql`false`;
  return sql`${retainedCompletedWorkerResult(result, { allowProvisionalSteady: true })} AND EXISTS (
    SELECT FROM jsonb_to_recordset(${JSON.stringify(pins)}::jsonb) proof(result uuid,attempt uuid,point text,sequence bigint,
      "resultVersion" text,"attemptVersion" text,"reportVersion" text,"classificationVersion" text,"resultClassificationVersion" text,receipt jsonb,custody jsonb)
    JOIN result_attempts a ON a.id=proof.attempt
    LEFT JOIN result_classifications classification ON classification.result_attempt_id=a.id
    LEFT JOIN result_classifications result_classification ON result_classification.result_id=proof.result
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.id
      AND h.point_content_signature=proof.point AND h.sequence=proof.sequence AND h.receipt=proof.receipt
    JOIN progressive_worker_archive_receipts ar ON (ar.sim_job_id,ar.point_content_signature)=(h.sim_job_id,h.point_content_signature) AND ar.receipt=proof.custody
    JOIN progressive_worker_reports reported ON reported.sim_job_id=h.sim_job_id AND reported.sequence=h.sequence
    WHERE proof.result=${result}.id AND proof.attempt=${result}.current_result_attempt_id
      AND ${result}.xmin::text||'/'||${result}.ctid::text=proof."resultVersion"
      AND a.xmin::text||'/'||a.ctid::text=proof."attemptVersion"
      AND (classification.xmin::text||'/'||classification.ctid::text) IS NOT DISTINCT FROM proof."classificationVersion"
      AND (result_classification.xmin::text||'/'||result_classification.ctid::text) IS NOT DISTINCT FROM proof."resultClassificationVersion"
      AND reported.tableoid::text||'/'||reported.xmin::text||'/'||reported.ctid::text=proof."reportVersion")`;
}
