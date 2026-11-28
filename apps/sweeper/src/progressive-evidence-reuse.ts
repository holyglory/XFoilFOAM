import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import {
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  resolveProgressiveReportedPoint,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
  type ProgressiveRemoteReport,
} from "@aerodb/db";
import { sql } from "drizzle-orm";
import { readSweeperAttemptEvidence } from "./attempt-evidence-consumer-reader";
import { workerEvidenceStorageColumns } from "./progressive-delivery-selection";

const fields = [
  "aoaDeg",
  "status",
  "source",
  "regime",
  "cl",
  "cd",
  "cm",
  "clCd",
  "clStd",
  "cdStd",
  "cmStd",
  "stalled",
  "unsteady",
  "converged",
  "finalResidual",
  "iterations",
  "yPlusAvg",
  "yPlusMax",
  "nCells",
  "firstOrderFallback",
  "strouhal",
  "error",
  "methodKey",
  "engineJobId",
  "engineCaseSlug",
] as const;

export async function existingProgressiveReportAttempts(
  db: DB,
  report: ProgressiveRemoteReport,
  envelope: ProgressiveRemoteExecutionEnvelope,
): Promise<string[] | null> {
  const reuse = await reusableProgressiveReportAttempts(db, report, envelope);
  return reuse?.complete ? [...reuse.bySignature.values()] : null;
}

export async function reusableProgressiveReportAttempts(
  db: DB,
  report: ProgressiveRemoteReport,
  envelope: ProgressiveRemoteExecutionEnvelope,
): Promise<{ complete: boolean; bySignature: Map<string, string> } | null> {
  if (
    !report.result ||
    !Number.isSafeInteger(report.sequence) ||
    report.sequence < 1
  )
    return null;
  const sources = progressiveReportedPointSources(report.result);
  if (!sources.length || sources.length > 512) return null;
  const columns = await workerEvidenceStorageColumns(db);
  // Bound distinct evidence identities, not the number of heartbeat reports
  // repeating them. Different attempts for one point must remain distinguishable.
  const rows = await db.execute(sql`WITH candidates AS MATERIALIZED (
    SELECT DISTINCT ON (association.point_content_signature, association.result_attempt_id)
      association.sim_job_id,association.sequence,association.point_content_signature,association.result_attempt_id,
      original.content_signature
    FROM progressive_worker_evidence_attempts association
    JOIN progressive_worker_evidence_receipts receipt ON receipt.sim_job_id=association.sim_job_id AND receipt.sequence=association.sequence
    JOIN progressive_worker_reports original ON original.sim_job_id=association.sim_job_id AND original.sequence=association.sequence
      AND original.content_signature=receipt.content_signature AND original.acknowledged_at IS NOT NULL
    JOIN result_attempts attempt ON attempt.id=association.result_attempt_id AND attempt.sim_job_id=association.sim_job_id
      AND attempt.engine_job_id=association.sim_job_id::text
    WHERE association.sim_job_id=${report.executionId}::uuid AND association.sequence<>${report.sequence}
      AND association.point_content_signature IN (${sql.join(
        sources.map((source) => sql`${source.contentSignature}`),
        sql`, `,
      )})
    ORDER BY association.point_content_signature, association.result_attempt_id, association.sequence DESC LIMIT 2049
    ), chosen AS MATERIALIZED (
      SELECT DISTINCT ON (candidate.point_content_signature) candidate.*
      FROM candidates candidate
      WHERE (SELECT count(*) FROM candidates) <= 2048
        AND NOT EXISTS (SELECT 1 FROM candidates other
          WHERE other.point_content_signature=candidate.point_content_signature
            AND other.result_attempt_id<>candidate.result_attempt_id)
      ORDER BY candidate.point_content_signature,candidate.sequence DESC
    )
    SELECT chosen.point_content_signature,chosen.result_attempt_id,
      resolve_progressive_report(to_jsonb(original.*)) AS report,chosen.content_signature,
      attempt.result_id,attempt.sim_job_id,
      ${columns.attempts ? sql`attempt.evidence_archive_id,attempt.evidence_storage_event_id` : sql`NULL::uuid AS evidence_archive_id,NULL::uuid AS evidence_storage_event_id`},
      attempt.evidence_payload,attempt.quality_warnings,
      ${sql.join(fields.map((field) => sql`attempt.${sql.identifier(field.replace(/[A-Z]/g, letter => "_" + letter.toLowerCase()))}`), sql`, `)}
    FROM chosen
    JOIN progressive_worker_reports original ON original.sim_job_id=chosen.sim_job_id
      AND original.sequence=chosen.sequence AND original.content_signature=chosen.content_signature
      AND original.acknowledged_at IS NOT NULL
    JOIN result_attempts attempt ON attempt.id=chosen.result_attempt_id AND attempt.sim_job_id=chosen.sim_job_id
      AND attempt.engine_job_id=chosen.sim_job_id::text`);
  if (rows.length > 2048) return null;
  const bySignature = new Map<string, string>();
  const originals = new Map<string, ReturnType<typeof validateProgressiveRemoteReport>>();
  for (const source of sources) {
    const candidates = rows.filter(
      (row) => row.point_content_signature === source.contentSignature,
    );
    if (!candidates.length) continue;
    if (new Set(candidates.map((row) => row.result_attempt_id)).size !== 1) return null;
    const candidate = candidates[0];
    const signature = String(candidate.content_signature);
    let previous = originals.get(signature);
    if (!previous) {
      previous = validateProgressiveRemoteReport(
        await resolveStoredProgressiveReport(db, "worker", candidate, report.executionId), envelope,
      );
      if (previous.contentSignature !== signature) return null;
      originals.set(signature, previous);
    }
    if (
      previous.contentSignature !== candidate.content_signature ||
      !previous.report.result
    )
      return null;
    const original = resolveProgressiveReportedPoint(previous.report.result, {
      alpha: source.point.aoa_deg,
      caseSlug: source.point.case_slug ?? null,
      speed: source.polar.speed,
      chord: source.polar.chord,
    });
    if (original.contentSignature !== source.contentSignature) return null;
    const projection = progressiveRemotePointProjection({
      ...source,
      report,
      envelope,
    });
    const oldProjection = progressiveRemotePointProjection({
      ...original,
      report: previous.report,
      envelope,
    });
    if (
      (Object.keys(projection) as Array<keyof typeof projection>).some(
        (key) =>
          analysisContentHash(projection[key] ?? null) !==
          analysisContentHash(oldProjection[key] ?? null),
      )
    )
      return null;
    const attempt = candidate;
    const expectedWarnings = projection.qualityWarnings ?? [];
    const storedWarnings = attempt.quality_warnings ?? [];
    if (
      !Array.isArray(storedWarnings) ||
      storedWarnings.some((value) => typeof value !== "string") ||
      analysisContentHash(storedWarnings.slice(0, expectedWarnings.length)) !==
        analysisContentHash(expectedWarnings) ||
      storedWarnings
        .slice(expectedWarnings.length)
        .some(
          (value) => !value.startsWith("released-cell failure quarantined: "),
        )
    )
      return null;
    if (!attempt.result_id) return null;
    const hydrated = await readSweeperAttemptEvidence(db, { id: String(attempt.result_attempt_id),
      resultId: String(attempt.result_id), simJobId: String(attempt.sim_job_id),
      evidenceArchiveId: attempt.evidence_archive_id == null ? null : String(attempt.evidence_archive_id),
      evidenceStorageEventId: attempt.evidence_storage_event_id == null ? null : String(attempt.evidence_storage_event_id),
      evidencePayload: attempt.evidence_payload });
    if (
      analysisContentHash(hydrated.evidencePayload) !==
        analysisContentHash(projection.evidencePayload)
    )
      return null;
    for (const field of fields) {
      const key = field.replace(
        /[A-Z]/g,
        (letter) => `_${letter.toLowerCase()}`,
      );
      if (
        analysisContentHash(attempt[key] ?? null) !==
        analysisContentHash(projection[field] ?? null)
      )
        return null;
    }
    bySignature.set(source.contentSignature, String(candidate.result_attempt_id));
  }
  if (new Set(bySignature.values()).size !== bySignature.size) return null;
  return { complete: bySignature.size === sources.length, bySignature };
}
