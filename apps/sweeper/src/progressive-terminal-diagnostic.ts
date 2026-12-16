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

type DiagnosticReportPin = {
  sequence: number;
  signature: string;
  version: string;
  stagedVersion: string | null;
  associationVersion: string | null;
};
type DiagnosticPin = {
  point: string;
  attempt: string;
  sequence: number;
  receipt: unknown;
  version: string;
  assignmentSignature: string;
  reports: DiagnosticReportPin[];
};
export type TerminalDiagnostics = {
  pins: DiagnosticPin[];
  signature: string | null;
};
type VerifiedReport = {
  verified: ReturnType<typeof validateProgressiveRemoteReport>;
  version: string;
  stagedVersion: string | null;
  associations: { attempt: string; point: string; version: string }[];
  shared: boolean;
  stoppedEngineJobId: string | null;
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
const stagedVersion = sql`e.tableoid::text||'/'||e.xmin::text||'/'||e.ctid::text`;
const associationVersion = sql`link.tableoid::text||'/'||link.xmin::text||'/'||link.ctid::text`;
// Count the whole receipt-to-stop span, including intervening heartbeats.
const maxRepeatGap = 8;
const maxMaintenanceRepeatGap = 16;
const maxExtendedMaintenanceRepeatGap = 32;
const maxCompleteMaintenanceRepeatGap = 63;
const maxReportReads = 64;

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
  return readDiagnostics(db, execution, envelope, terminal, maxRepeatGap);
}

// Only the explicitly named maintenance operation may prove a longer chain.
// This does not change the online verifier's eight-sequence limit or read cap.
export async function readLongTerminalDiagnostics(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport,
  promiseId: string,
): Promise<TerminalDiagnostics> {
  if (
    envelope.promiseId !== promiseId ||
    envelope.scope.executionId !== execution
  )
    throw new Error(
      "Long diagnostic proof requires the exact local promise and execution",
    );
  return readDiagnostics(
    db,
    execution,
    envelope,
    terminal,
    maxMaintenanceRepeatGap,
  );
}

// Separate operator-only proof; the online and long-chain lanes keep their
// existing bounds. All points still share the same 64-report read budget.
export async function readExtendedTerminalDiagnostics(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport,
  promiseId: string,
): Promise<TerminalDiagnostics> {
  if (
    envelope.promiseId !== promiseId ||
    envelope.scope.executionId !== execution
  )
    throw new Error(
      "Extended diagnostic proof requires the exact local promise and execution",
    );
  return readDiagnostics(
    db,
    execution,
    envelope,
    terminal,
    maxExtendedMaintenanceRepeatGap,
    true,
  );
}

// Explicit single-promise operator proof through stop. A distance of 63 uses
// all 64 unique reads, including both endpoints, shared across every point.
// Only this mode can prove an identical failed observation next to the stop.
export async function readCompleteTerminalDiagnostics(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport,
  promiseId: string,
): Promise<TerminalDiagnostics> {
  if (
    envelope.promiseId !== promiseId ||
    envelope.scope.executionId !== execution
  )
    throw new Error(
      "Complete diagnostic proof requires the exact local promise and execution",
    );
  return readDiagnostics(
    db,
    execution,
    envelope,
    terminal,
    maxCompleteMaintenanceRepeatGap,
    true,
    true,
  );
}

async function readDiagnostics(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport | undefined,
  maxSequenceDistance:
    | typeof maxRepeatGap
    | typeof maxMaintenanceRepeatGap
    | typeof maxExtendedMaintenanceRepeatGap
    | typeof maxCompleteMaintenanceRepeatGap,
  verifyThroughStop = false,
  allowAdjacentTerminalObservation = false,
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
      // Share reads across points, but never expand a pass into an unbounded
      // historical scan. Exhaustion leaves the remaining obligations open.
      if (reports.size >= maxReportReads) return null;
      // All worker archive writers lock a terminal local promise before
      // compaction. This verifier serves active mirrors (see the storage contract).
      const [stored] =
        await db.execute(sql`SELECT resolve_progressive_report(r.report,r.result_payload_hash) AS original,r.content_signature,r.stopped_engine_job_id,
          e.content_signature AS staged_signature,${reportVersion} AS version,${stagedVersion} AS staged_version,
          r.result_payload_hash IS NOT NULL AS shared,
          (SELECT coalesce(jsonb_agg(jsonb_build_object('attempt',link.result_attempt_id::text,
            'point',link.point_content_signature,'version',${associationVersion})),'[]'::jsonb)
            FROM progressive_worker_evidence_attempts link
            WHERE link.sim_job_id=r.sim_job_id AND link.sequence=r.sequence) AS associations
        FROM progressive_worker_reports r
        LEFT JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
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
            (stored.staged_signature == null ||
              value.contentSignature === stored.staged_signature)
          )
            verified = {
              verified: value,
              version: String(stored.version),
              stagedVersion:
                stored.staged_version == null
                  ? null
                  : String(stored.staged_version),
              associations: stored.associations as VerifiedReport["associations"],
              shared: stored.shared === true,
              stoppedEngineJobId:
                stored.stopped_engine_job_id == null
                  ? null
                  : String(stored.stopped_engine_job_id),
            };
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
      sequence < originalSequence ||
      sequence - originalSequence > maxSequenceDistance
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
    const sources: DiagnosticReportPin[] = [];
    const pointSignature = source.contentSignature;
    const payloadSignature = analysisContentHash(row.evidence_payload);
    function occurrence(value: VerifiedReport): DiagnosticReportPin | null {
      const current = value.verified.report;
      const samePoint =
        current.result &&
        progressiveReportedPointSources(current.result).find(
          (s) => s.contentSignature === pointSignature,
        );
      const association = value.associations.find(
        (a) => a.attempt === row.result_attempt_id && a.point === pointSignature,
      );
      if (
        !samePoint ||
        !matchesFailure(receipt!, samePoint, envelope) ||
        !value.stagedVersion ||
        !association ||
        analysisContentHash(
          progressiveRemotePointProjection({
            ...samePoint,
            envelope,
            report: current,
          }).evidencePayload,
        ) !== payloadSignature
      )
        return null;
      return {
        sequence: current.sequence,
        signature: value.verified.contentSignature,
        version: value.version,
        stagedVersion: value.stagedVersion,
        associationVersion: association.version,
      };
    }
    if (sequence !== originalSequence || verifyThroughStop) {
      // The extended and complete lanes also prove first-occurrence tails.
      // Existing online and long-chain first-occurrence behavior is unchanged.
      // The receipt always identifies the first occurrence. Every sequence to
      // the current stop must independently prove a repeat or an empty heartbeat.
      // Maintenance checks the entire longer span in this same pass, retaining
      // the adjacent-pair state and one shared read budget across all points.
      // This verifies every <=8-transition segment and its boundary pair:
      // previous is never reset at a segment boundary or an empty heartbeat.
      if (
        !terminal ||
        !Number.isSafeInteger(terminal.sequence) ||
        terminal.sequence < sequence ||
        terminal.sequence - originalSequence > maxSequenceDistance
      )
        continue;
      let previous: VerifiedReport["verified"]["report"] | null = null;
      let valid = true;
      for (
        let current = originalSequence;
        current <= terminal.sequence;
        current++
      ) {
        const value = await readReport(current);
        if (!value) {
          valid = false;
          break;
        }
        const next = value.verified.report;
        try {
          if (previous) validateProgressiveRemoteReportOrder(next, previous);
        } catch {
          valid = false;
          break;
        }
        // Only complete-mode maintenance may observe failure immediately
        // before the real stop. It is never a stop itself: both entire signed
        // status/result values and this point's immutable staging must match
        // the authenticated final terminal_result report in this same pass.
        let adjacentFailure = false;
        if (
          allowAdjacentTerminalObservation &&
          current === terminal.sequence - 1 &&
          next.status.state === "failed" &&
          next.result?.state === "failed" &&
          next.status.total_cases > 0 &&
          next.status.completed_cases === next.status.total_cases &&
          next.status.active_solver == null &&
          (next.status.active_pids == null ||
            (Array.isArray(next.status.active_pids) &&
              next.status.active_pids.length === 0)) &&
          !next.status.solver_budget_progress?.cases.some(
            (item) => item.solver_running,
          ) &&
          next.stopProof === null &&
          value.stoppedEngineJobId === null &&
          occurrence(value) !== null
        ) {
          const stopped = await readReport(terminal.sequence);
          const final = stopped?.verified.report;
          adjacentFailure = Boolean(
            stopped &&
              final &&
              final.status.state === "failed" &&
              final.result?.state === "failed" &&
              final.stopProof?.fence === "terminal_result" &&
              stopped.stoppedEngineJobId === execution &&
              isFinalProgressiveRemoteReport(final) &&
              stopped.verified.contentSignature === terminal.signature &&
              analysisContentHash(final.stopProof) === terminal.stopSignature &&
              analysisContentHash(next.status) ===
                analysisContentHash(final.status) &&
              analysisContentHash(next.result) ===
                analysisContentHash(final.result) &&
              occurrence(stopped) !== null,
          );
        }
        if (
          next.status.total_cases !== report.status.total_cases ||
          (next.status.started_at ?? null) !== (report.status.started_at ?? null) ||
          (next.status.task_id ?? null) !== (report.status.task_id ?? null) ||
          analysisContentHash(next.status.engine ?? null) !==
            analysisContentHash(report.status.engine ?? null) ||
          // A point may override the projected engine, and evidencePayload
          // does not inherit result.engine. Authenticate the entire signed
          // report-level identity on every result-bearing repeat, including stop.
          (next.result !== null &&
            analysisContentHash(next.result.engine ?? null) !==
              analysisContentHash(report.result?.engine ?? null)) ||
          (current < terminal.sequence
            ? (next.status.state !== "running" && !adjacentFailure) ||
              next.stopProof !== null
            : !isFinalProgressiveRemoteReport(next) ||
              value.verified.contentSignature !== terminal.signature ||
              analysisContentHash(next.stopProof) !== terminal.stopSignature)
        ) {
          valid = false;
          break;
        }
        const point = occurrence(value);
        if (point) sources.push(point);
        else if (
          current !== originalSequence &&
          current !== sequence &&
          current !== terminal.sequence &&
          next.result === null &&
          value.stagedVersion === null &&
          !value.shared &&
          !value.associations.length
        ) {
          sources.push({
            sequence: current,
            signature: value.verified.contentSignature,
            version: value.version,
            stagedVersion: null,
            associationVersion: null,
          });
        } else {
          valid = false;
          break;
        }
        previous = next;
      }
      if (!valid) continue;
    } else {
      const point = occurrence(anchor);
      if (!point) continue;
      sources.push(point);
    }
    pins.push({
      point: source.contentSignature,
      attempt: String(row.result_attempt_id),
      sequence,
      receipt,
      version: String(row.version),
      assignmentSignature: envelope.contentSignature,
      reports: sources,
    });
    digest.update(Buffer.from(String(row.receipt_sha), "hex"));
  }
  return { pins, signature: pins.length ? digest.digest("hex") : null };
}

export function provenTerminalDiagnostic(verified: TerminalDiagnostics) {
  if (!verified.pins.length) return sql`false`;
  return sql`EXISTS(SELECT FROM jsonb_to_recordset(${JSON.stringify(verified.pins)}::jsonb)
      proof(point text,attempt uuid,sequence bigint,receipt jsonb,version text,"assignmentSignature" text,reports jsonb)
    JOIN result_attempts a ON a.id=proof.attempt
    WHERE proof.point=h.point_content_signature AND proof.attempt=h.result_attempt_id
      AND proof.sequence=h.sequence AND proof.receipt=h.receipt AND ${rowVersion}=proof.version
      AND a.sim_job_id=h.sim_job_id AND a.engine_job_id=h.sim_job_id::text AND ${unpackaged}
      AND NOT EXISTS (SELECT FROM jsonb_to_recordset(proof.reports)
        source(sequence bigint,signature text,version text,"stagedVersion" text,"associationVersion" text)
        WHERE NOT EXISTS (SELECT FROM progressive_worker_reports r
          LEFT JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
          WHERE r.sim_job_id=h.sim_job_id AND r.sequence=source.sequence
            AND r.content_signature=source.signature
            AND r.assignment_signature=proof."assignmentSignature" AND ${reportVersion}=source.version
            AND r.acknowledged_at IS NOT NULL AND r.archive_bundle_id IS NULL
            AND ((source."stagedVersion" IS NOT NULL AND e.content_signature=source.signature
              AND ${stagedVersion}=source."stagedVersion"
              AND EXISTS(SELECT FROM progressive_worker_evidence_attempts link
                WHERE link.sim_job_id=r.sim_job_id AND link.sequence=r.sequence
                  AND link.result_attempt_id=proof.attempt AND link.point_content_signature=proof.point
                  AND ${associationVersion}=source."associationVersion"))
              OR (source."stagedVersion" IS NULL AND source."associationVersion" IS NULL
                AND e.sim_job_id IS NULL AND r.result_payload_hash IS NULL AND r.report->'result'='null'::jsonb
                AND NOT EXISTS(SELECT FROM progressive_worker_evidence_attempts link
                  WHERE link.sim_job_id=r.sim_job_id AND link.sequence=r.sequence))))))`;
}
