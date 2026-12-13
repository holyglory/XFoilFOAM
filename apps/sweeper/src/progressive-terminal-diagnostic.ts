import { createHash } from "node:crypto";
import {
  analysisContentHash,
  isFinalProgressiveRemoteReport,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  validateProgressiveRemoteReport,
  validateProgressiveRemoteReportOrder,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { progressiveReportedDiagnosticFailureKind } from "@aerodb/db/progressive-remote-retention";
import { sql } from "drizzle-orm";

type DiagnosticPin = {
  point: string;
  attempt: string;
  sequence: number;
  receipt: unknown;
  version: string;
  originalSequence: number;
  originalSignature: string;
  originalVersion: string;
  reportSignature: string;
  reportVersion: string;
  assignmentSignature: string;
  terminalSequence?: number;
  terminalSignature?: string;
  terminalVersion?: string;
};
export type TerminalDiagnostics = {
  pins: DiagnosticPin[];
  signature: string | null;
};
type VerifiedReport = {
  verified: ReturnType<typeof validateProgressiveRemoteReport>;
  version: string;
};
export type DiagnosticTerminalReport = {
  sequence: number;
  signature: string;
  stopSignature: string;
};

// The broker supplies raw custody for real artifacts. A signed, metadata-only
// diagnostic has a separate canonical receipt and no archive to deliver.
const unpackaged = sql`a.status='failed' AND a.valid_for_polar IS FALSE AND a.converged IS FALSE
  AND a.cl IS NULL AND a.cd IS NULL AND a.cm IS NULL AND a.evidence_archive_id IS NULL
  AND NOT EXISTS(SELECT FROM solver_evidence_artifacts art WHERE art.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM result_media media WHERE media.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM force_history force WHERE force.result_attempt_id=a.id)`;
const rowVersion = sql`a.xmin::text||'/'||a.ctid::text`;
const reportVersion = sql`r.tableoid::text||'/'||r.xmin::text||'/'||r.ctid::text`;

function matchesFailure(
  receipt: Record<string, unknown>,
  source: ReturnType<typeof progressiveReportedPointSources>[number],
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  const kind = progressiveReportedDiagnosticFailureKind(source.point);
  if (!kind) return false;
  switch (receipt.version) {
    case 1:
      return kind === "material_domain";
    case 2:
      return (
        (kind === "infrastructure" || kind === "hard_solver") &&
        receipt.failureKind === kind
      );
    case 3:
      return (
        kind === "infrastructure" &&
        receipt.failureKind === kind &&
        receipt.custody === "terminal_history" &&
        envelope.scope.units.some(
          (u) =>
            u.alpha === source.point.aoa_deg &&
            u.token === receipt.attemptToken,
        )
      );
    default:
      return false;
  }
}

export async function readTerminalDiagnostics(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal?: DiagnosticTerminalReport,
): Promise<TerminalDiagnostics> {
  const rows =
    await db.execute(sql`SELECT h.sequence,h.result_attempt_id,h.point_content_signature,h.receipt,
      encode(sha256(convert_to(h.receipt::text,'UTF8')),'hex') AS receipt_sha,
      ${rowVersion} AS version, a.evidence_payload,e.content_signature AS report_signature
    FROM progressive_worker_hub_receipts h
    JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=h.sim_job_id AND a.engine_job_id=h.sim_job_id::text
    JOIN progressive_worker_evidence_attempts link ON (link.sim_job_id,link.sequence,link.result_attempt_id,link.point_content_signature)=
      (h.sim_job_id,h.sequence,h.result_attempt_id,h.point_content_signature)
    JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(h.sim_job_id,h.sequence)
    WHERE h.sim_job_id=${execution}::uuid AND h.receipt->>'kind'='retained-progressive-diagnostic'
      AND ${unpackaged}
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=h.sim_job_id AND ar.point_content_signature=h.point_content_signature)
    ORDER BY h.point_content_signature COLLATE "C"`);
  const pins: DiagnosticPin[] = [];
  const digest = createHash("sha256");
  const reports = new Map<number, VerifiedReport | null>();
  async function readReport(sequence: number) {
    if (!reports.has(sequence)) {
      // All worker archive writers lock a terminal local promise before
      // compaction. This verifier serves active mirrors (see the storage contract).
      const [stored] =
        await db.execute(sql`SELECT resolve_progressive_report(r.report,r.result_payload_hash) AS original,r.content_signature,
          e.content_signature AS staged_signature,${reportVersion} AS version
        FROM progressive_worker_reports r
        JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
        WHERE r.sim_job_id=${execution}::uuid AND r.sequence=${sequence}
          AND r.assignment_signature=${envelope.contentSignature} AND r.acknowledged_at IS NOT NULL AND r.archive_bundle_id IS NULL`);
      let verified: VerifiedReport | null = null;
      if (stored) {
        try {
          const value = validateProgressiveRemoteReport(
            stored.original,
            envelope,
          );
          if (
            value.report.sequence === sequence &&
            value.contentSignature === stored.content_signature &&
            value.contentSignature === stored.staged_signature
          )
            verified = { verified: value, version: String(stored.version) };
        } catch {
          // A malformed or changed signed source cannot discharge custody.
        }
      }
      reports.set(sequence, verified);
    }
    return reports.get(sequence) ?? null;
  }
  for (const row of rows) {
    const sequence = Number(row.sequence);
    const receipt = row.receipt as Record<string, unknown> | null;
    const originalSequence = receipt?.sequence;
    if (
      !receipt ||
      !Number.isSafeInteger(sequence) ||
      sequence < 1 ||
      typeof originalSequence !== "number" ||
      !Number.isSafeInteger(originalSequence) ||
      originalSequence < 1 ||
      (sequence !== originalSequence && sequence !== originalSequence + 1)
    )
      continue;
    const anchor = await readReport(originalSequence);
    const delivered = await readReport(sequence);
    if (!anchor || !delivered) continue;
    const { report, contentSignature } = anchor.verified;
    const source =
      report.result &&
      progressiveReportedPointSources(report.result).find(
        (s) => s.contentSignature === row.point_content_signature,
      );
    if (
      !source ||
      receipt.executionId !== execution ||
      receipt.pointContentSignature !== source.contentSignature ||
      receipt.reportContentSignature !== contentSignature ||
      row.report_signature !== delivered.verified.contentSignature
    )
      continue;
    if (!matchesFailure(receipt, source, envelope)) continue;
    let stopped: VerifiedReport | null = null;
    if (sequence !== originalSequence) {
      // The hub returns its original immutable receipt when the next signed
      // report repeats the same point. Authenticate both occurrences;
      // never retarget the receipt to the worker's later delivery sequence.
      const repeated = delivered.verified.report;
      const samePoint =
        repeated.result &&
        progressiveReportedPointSources(repeated.result).find(
          (s) => s.contentSignature === source.contentSignature,
        );
      if (!samePoint || !matchesFailure(receipt, samePoint, envelope)) continue;
      try {
        validateProgressiveRemoteReportOrder(repeated, report);
      } catch {
        continue;
      }
      if (!isFinalProgressiveRemoteReport(repeated)) {
        // A running repeat is covered only by its immediately following,
        // independently signed terminal report, pinned to the mirror's head.
        if (
          repeated.status.state !== "running" ||
          repeated.stopProof !== null ||
          !terminal ||
          terminal.sequence !== sequence + 1
        )
          continue;
        stopped = await readReport(terminal.sequence);
        const final = stopped?.verified;
        const finalPoint =
          final?.report.result &&
          progressiveReportedPointSources(final.report.result).find(
            (s) => s.contentSignature === source.contentSignature,
          );
        if (
          !final ||
          final.contentSignature !== terminal.signature ||
          !isFinalProgressiveRemoteReport(final.report) ||
          analysisContentHash(final.report.stopProof) !==
            terminal.stopSignature ||
          !finalPoint ||
          !matchesFailure(receipt, finalPoint, envelope) ||
          analysisContentHash(
            progressiveRemotePointProjection({
              ...finalPoint,
              envelope,
              report: final.report,
            }).evidencePayload,
          ) !== analysisContentHash(row.evidence_payload)
        )
          continue;
        try {
          validateProgressiveRemoteReportOrder(final.report, repeated);
        } catch {
          continue;
        }
        const [finalAssociation] =
          await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_attempts
          WHERE sim_job_id=${execution}::uuid AND sequence=${terminal.sequence}
            AND result_attempt_id=${row.result_attempt_id}::uuid AND point_content_signature=${source.contentSignature}`);
        if (!finalAssociation) continue;
      }
      const [association] =
        await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_attempts
        WHERE sim_job_id=${execution}::uuid AND sequence=${originalSequence}
          AND result_attempt_id=${row.result_attempt_id}::uuid AND point_content_signature=${source.contentSignature}`);
      if (
        !association ||
        analysisContentHash(
          progressiveRemotePointProjection({
            ...samePoint,
            envelope,
            report: repeated,
          }).evidencePayload,
        ) !== analysisContentHash(row.evidence_payload)
      )
        continue;
    }
    if (
      analysisContentHash(
        progressiveRemotePointProjection({ ...source, envelope, report })
          .evidencePayload,
      ) !== analysisContentHash(row.evidence_payload)
    )
      continue;
    pins.push({
      point: source.contentSignature,
      attempt: String(row.result_attempt_id),
      sequence,
      receipt,
      version: String(row.version),
      originalSequence,
      originalSignature: contentSignature,
      originalVersion: anchor.version,
      reportSignature: delivered.verified.contentSignature,
      reportVersion: delivered.version,
      assignmentSignature: envelope.contentSignature,
      ...(stopped && terminal
        ? {
            terminalSequence: terminal.sequence,
            terminalSignature: terminal.signature,
            terminalVersion: stopped.version,
          }
        : {}),
    });
    digest.update(Buffer.from(String(row.receipt_sha), "hex"));
  }
  return { pins, signature: pins.length ? digest.digest("hex") : null };
}

export function provenTerminalDiagnostic(verified: TerminalDiagnostics) {
  if (!verified.pins.length) return sql`false`;
  return sql`EXISTS(SELECT FROM jsonb_to_recordset(${JSON.stringify(verified.pins)}::jsonb)
      proof(point text,attempt uuid,sequence bigint,receipt jsonb,version text,
        "originalSequence" bigint,"originalSignature" text,"originalVersion" text,
        "reportSignature" text,"reportVersion" text,"assignmentSignature" text,
        "terminalSequence" bigint,"terminalSignature" text,"terminalVersion" text)
    JOIN result_attempts a ON a.id=proof.attempt
    WHERE proof.point=h.point_content_signature AND proof.attempt=h.result_attempt_id
      AND proof.sequence=h.sequence AND proof.receipt=h.receipt AND ${rowVersion}=proof.version
      AND a.sim_job_id=h.sim_job_id AND a.engine_job_id=h.sim_job_id::text AND ${unpackaged}
      AND NOT EXISTS (SELECT FROM (VALUES
        (proof."originalSequence",proof."originalSignature",proof."originalVersion"),
        (proof.sequence,proof."reportSignature",proof."reportVersion"),
        (proof."terminalSequence",proof."terminalSignature",proof."terminalVersion")) source(sequence,signature,version)
        WHERE source.sequence IS NOT NULL AND NOT EXISTS (SELECT FROM progressive_worker_reports r
          JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
          JOIN progressive_worker_evidence_attempts link ON (link.sim_job_id,link.sequence)=(r.sim_job_id,r.sequence)
          WHERE r.sim_job_id=h.sim_job_id AND r.sequence=source.sequence
            AND r.content_signature=source.signature AND e.content_signature=source.signature
            AND r.assignment_signature=proof."assignmentSignature" AND ${reportVersion}=source.version
            AND r.acknowledged_at IS NOT NULL AND r.archive_bundle_id IS NULL
            AND link.result_attempt_id=proof.attempt AND link.point_content_signature=proof.point)))`;
}
