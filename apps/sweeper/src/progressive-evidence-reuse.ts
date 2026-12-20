import { isDeepStrictEqual } from "node:util";
import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import type { DB } from "@aerodb/db/client";
import { analysisContentHash } from "@aerodb/db/analysis-target";
import { freezePreparedProgressiveReportSources } from "@aerodb/db/progressive-remote-evidence";
import { progressiveRemotePointProjection } from "@aerodb/db/progressive-remote-point-projection";
import {
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db/progressive-remote-execution";
import {
  progressiveReportedPointSources,
  resolveProgressiveReportedPoint,
  validateHistoricalProgressiveReport,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteReport,
} from "@aerodb/db/progressive-remote-report";
import { sql } from "drizzle-orm";
import {
  readSweeperAttemptEvidence,
  sweeperAttemptArchiveReader,
} from "./attempt-evidence-consumer-reader";
import {
  assertAttemptSourcePins,
  loadAttemptSourcePins,
  prepareAttemptSources,
  type PreparedAttemptSource,
} from "@aerodb/db/attempt-receipt-source";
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

// Pin every mutable SQL input used by the ordinary projection/payload checks.
// Cold catalogs/projections are immutable, but include them as well so deletion
// or a changed storage generation cannot reuse a prepared success.
const reuseRowIdentity = sql`encode(sha256(convert_to(jsonb_build_array(
  to_jsonb(original.*),to_jsonb(attempt.*),
  (SELECT to_jsonb(e.*) FROM progressive_worker_evidence_receipts e
    WHERE e.sim_job_id=chosen.sim_job_id AND e.sequence=chosen.sequence),
  (SELECT jsonb_agg(to_jsonb(h.*) ORDER BY h.sequence,h.result_attempt_id) FROM progressive_worker_hub_receipts h
    WHERE h.sim_job_id=chosen.sim_job_id AND h.result_attempt_id=chosen.result_attempt_id AND h.point_content_signature=chosen.point_content_signature),
  (SELECT to_jsonb(p.*) FROM progressive_worker_report_science_proofs p
    WHERE p.sim_job_id=chosen.sim_job_id AND p.sequence=chosen.sequence),
  (SELECT to_jsonb(ar.*) FROM attempt_evidence_archives ar WHERE ar.id=attempt.evidence_archive_id),
  (SELECT to_jsonb(ev.*) FROM attempt_evidence_storage_events ev WHERE ev.id=attempt.evidence_storage_event_id),
  (SELECT to_jsonb(pr.*) FROM attempt_evidence_history_projections pr
    WHERE pr.result_attempt_id=attempt.id AND pr.archive_id=attempt.evidence_archive_id),
  (SELECT to_jsonb(cf.*) FROM progressive_cfd_evidence cf WHERE cf.result_attempt_id=attempt.id)
)::text,'UTF8')),'hex')`;

async function progressiveReportReuseRows(
  db: DB,
  report: Pick<ProgressiveRemoteReport, "executionId" | "sequence" | "result">,
  sourceSequence?: number,
  metadataOnly = false,
  pointSignatures?: readonly string[],
) {
  const signatures =
    pointSignatures ??
    progressiveReportedPointSources(report.result!).map(
      (s) => s.contentSignature,
    );
  const columns = await workerEvidenceStorageColumns(db);
  const bounded =
    sourceSequence === undefined
      ? sql``
      : sql`AND (
    SELECT coalesce(sum(octet_length(to_jsonb(bounded_attempt.*)::text)),0)
    FROM chosen bounded_source JOIN result_attempts bounded_attempt ON bounded_attempt.id=bounded_source.result_attempt_id
  ) <= ${64 * 1024 ** 2}`;
  // Bound distinct evidence identities, not the number of heartbeat reports
  // repeating them. Different attempts for one point must remain distinguishable.
  return db.execute(sql`WITH candidate_sources AS MATERIALIZED (
    SELECT DISTINCT ON (association.point_content_signature, association.result_attempt_id)
      association.sim_job_id,association.sequence,association.point_content_signature,association.result_attempt_id,
      original.content_signature,original.result_payload_hash,original.archived_at,original.archive_bundle_id
    FROM progressive_worker_evidence_attempts association
    JOIN progressive_worker_evidence_receipts receipt ON receipt.sim_job_id=association.sim_job_id AND receipt.sequence=association.sequence
    JOIN progressive_worker_reports original ON original.sim_job_id=association.sim_job_id AND original.sequence=association.sequence
      AND original.content_signature=receipt.content_signature AND original.acknowledged_at IS NOT NULL
    JOIN result_attempts attempt ON attempt.id=association.result_attempt_id AND attempt.sim_job_id=association.sim_job_id
      AND attempt.engine_job_id=association.sim_job_id::text
    WHERE association.sim_job_id=${report.executionId}::uuid AND association.sequence<>${report.sequence}
      AND association.point_content_signature IN (${sql.join(
        signatures.map((signature) => sql`${signature}`),
        sql`, `,
      )})
    ORDER BY association.point_content_signature, association.result_attempt_id,
      ${sourceSequence === undefined ? sql`` : sql`(association.sequence=${sourceSequence}) DESC,`} association.sequence DESC LIMIT 2049
    ), hot_equivalents AS MATERIALIZED (
      -- Ordinary reuse may replace only an archived newest source whose exact
      -- non-null result payload is also held by an acknowledged hot original.
      -- Pinned preparation keeps the selected source unchanged.
      SELECT DISTINCT ON (source.point_content_signature,source.result_attempt_id)
        source.point_content_signature,source.result_attempt_id,
        hot_association.sim_job_id AS hot_sim_job_id,
        hot_association.sequence AS hot_sequence,
        hot_original.content_signature AS hot_content_signature
      FROM candidate_sources source
      JOIN progressive_worker_evidence_attempts hot_association
        ON hot_association.sim_job_id=source.sim_job_id
        AND hot_association.point_content_signature=source.point_content_signature
        AND hot_association.result_attempt_id=source.result_attempt_id
        AND hot_association.sequence<>${report.sequence}
      JOIN progressive_worker_evidence_receipts hot_receipt
        ON hot_receipt.sim_job_id=hot_association.sim_job_id AND hot_receipt.sequence=hot_association.sequence
      JOIN progressive_worker_reports hot_original
        ON hot_original.sim_job_id=hot_association.sim_job_id AND hot_original.sequence=hot_association.sequence
        AND hot_original.content_signature=hot_receipt.content_signature AND hot_original.acknowledged_at IS NOT NULL
      WHERE ${sourceSequence === undefined ? sql`source.result_payload_hash IS NOT NULL
        AND (source.archived_at IS NOT NULL OR source.archive_bundle_id IS NOT NULL)
        AND hot_original.result_payload_hash=source.result_payload_hash
        AND hot_original.archived_at IS NULL AND hot_original.archive_bundle_id IS NULL` : sql`FALSE`}
      ORDER BY source.point_content_signature,source.result_attempt_id,hot_association.sequence DESC,hot_original.content_signature
    ), candidates AS MATERIALIZED (
      SELECT
        CASE WHEN hot.hot_sequence IS NULL THEN source.sim_job_id ELSE hot.hot_sim_job_id END AS sim_job_id,
        CASE WHEN hot.hot_sequence IS NULL THEN source.sequence ELSE hot.hot_sequence END AS sequence,
        source.point_content_signature,
        source.result_attempt_id,
        CASE WHEN hot.hot_sequence IS NULL THEN source.content_signature ELSE hot.hot_content_signature END AS content_signature
      FROM candidate_sources source
      LEFT JOIN hot_equivalents hot
        ON hot.point_content_signature=source.point_content_signature
        AND hot.result_attempt_id=source.result_attempt_id
    ), chosen AS MATERIALIZED (
      SELECT DISTINCT ON (candidate.point_content_signature) candidate.*
      FROM candidates candidate
      WHERE (SELECT count(*) FROM candidates) <= 2048
        AND NOT EXISTS (SELECT 1 FROM candidates other
          WHERE other.point_content_signature=candidate.point_content_signature
            AND other.result_attempt_id<>candidate.result_attempt_id)
      ORDER BY candidate.point_content_signature,candidate.sequence DESC
    )
    SELECT chosen.point_content_signature,chosen.result_attempt_id,chosen.sequence::float8 AS source_sequence,
      ${sourceSequence === undefined ? sql`resolve_progressive_report(to_jsonb(original.*))` : sql`NULL::jsonb`} AS report,chosen.content_signature,
      ${sourceSequence === undefined ? sql`NULL::text` : reuseRowIdentity} AS identity
      ${
        metadataOnly
          ? sql``
          : sql`,
      attempt.result_id,attempt.sim_job_id,
      ${columns.attempts ? sql`attempt.evidence_archive_id,attempt.evidence_storage_event_id` : sql`NULL::uuid AS evidence_archive_id,NULL::uuid AS evidence_storage_event_id`},
      ${sourceSequence === undefined ? sql`attempt.evidence_payload` : sql`NULL::jsonb AS evidence_payload`},attempt.quality_warnings,
      ${sql.join(
        fields.map(
          (field) =>
            sql`attempt.${sql.identifier(field.replace(/[A-Z]/g, (letter) => "_" + letter.toLowerCase()))}`,
        ),
        sql`, `,
      )}
      `
      }
    FROM chosen
    JOIN progressive_worker_reports original ON original.sim_job_id=chosen.sim_job_id
      AND original.sequence=chosen.sequence AND original.content_signature=chosen.content_signature
      AND original.acknowledged_at IS NOT NULL
    JOIN result_attempts attempt ON attempt.id=chosen.result_attempt_id AND attempt.sim_job_id=chosen.sim_job_id
      AND attempt.engine_job_id=chosen.sim_job_id::text
    ${bounded}`);
}

interface HistoricalReuseContext {
  original: Readonly<ReturnType<typeof validateProgressiveRemoteReport>>;
  signal: AbortSignal;
  rows?: {
    point: string;
    attempt: string;
    sequence: number;
    signature: string;
    identity: string;
  }[];
  evidence?: ReadonlyMap<string, PreparedAttemptSource>;
}
const rowPins = (
  rows: Awaited<ReturnType<typeof progressiveReportReuseRows>>,
) =>
  rows
    .map((r) => ({
      point: String(r.point_content_signature),
      attempt: String(r.result_attempt_id),
      sequence: Number(r.source_sequence),
      signature: String(r.content_signature),
      identity: String(r.identity),
    }))
    .sort((a, b) => a.point.localeCompare(b.point));

/** Full ordinary attempt/projection/rejected-point verification, outside owner
 * locks. The preferred source is still subject to the all-history ambiguity
 * check; selecting a source never hides a second attempt for the same point. */
export async function prepareHistoricalProgressiveReportAttempts(
  db: DB,
  report: ProgressiveRemoteReport,
  envelope: ProgressiveRemoteExecutionEnvelope,
  source: unknown,
  sourceSignature: string,
  signal: AbortSignal,
) {
  // Validate this source independently against the assignment. Keep the
  // validator's own signature and private immutable copy together across I/O.
  let original: ReturnType<typeof validateProgressiveRemoteReport>;
  try {
    original = validateHistoricalProgressiveReport(source, envelope);
  } catch {
    return null;
  }
  if (original.contentSignature !== sourceSignature || !original.report.result)
    return null;
  freezePreparedProgressiveReportSources(original.report);
  const context: HistoricalReuseContext = {
    original: Object.freeze(original),
    signal,
  };
  const reuse = await matchReportAttempts(db, report, envelope, context);
  if (!reuse?.complete || !context.rows || !context.evidence) return null;
  // Transfer only locked identities out of cold preparation. Retaining full
  // report/history objects here multiplies memory across equivalent members.
  return {
    ids: [...reuse.bySignature.values()],
    scope: {
      executionId: report.executionId,
      sequence: report.sequence,
      result: null,
    },
    sourceSequence: original.report.sequence,
    rows: context.rows,
    pins: [...context.evidence.values()].map((s) => s.pin),
  };
}

export async function recheckHistoricalProgressiveReportAttempts(
  connection: DB,
  prepared: NonNullable<
    Awaited<ReturnType<typeof prepareHistoricalProgressiveReportAttempts>>
  >,
  signal: AbortSignal,
): Promise<boolean> {
  signal.throwIfAborted();
  const { scope, sourceSequence, rows, pins } = prepared;
  // Match the existing owner -> source receipt -> association/attempt order.
  const held =
    await connection.execute(sql`SELECT a.point_content_signature AS point,a.result_attempt_id::text AS id
    FROM progressive_worker_evidence_receipts e JOIN progressive_worker_reports r
      ON r.sim_job_id=e.sim_job_id AND r.sequence=e.sequence AND r.content_signature=e.content_signature
    JOIN progressive_worker_evidence_attempts a ON a.sim_job_id=e.sim_job_id AND a.sequence=e.sequence
    JOIN result_attempts t ON t.id=a.result_attempt_id
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.result_attempt_id
      AND h.point_content_signature=a.point_content_signature
    WHERE e.sim_job_id=${scope.executionId}::uuid AND e.sequence=${sourceSequence}
    ORDER BY a.point_content_signature COLLATE "C" FOR SHARE OF e,r,a,t,h SKIP LOCKED`);
  if (
    held.length !== rows.length ||
    held.some(
      (r) => !rows.some((p) => p.point === r.point && p.attempt === r.id),
    )
  )
    return false;
  const cold = pins.filter((p) => p.archiveId !== null);
  if (cold.length) {
    const locked =
      await connection.execute(sql`SELECT a.id FROM result_attempts a
      JOIN attempt_evidence_archives ar ON ar.id=a.evidence_archive_id AND ar.result_attempt_id=a.id
      JOIN attempt_evidence_storage_events ev ON ev.id=a.evidence_storage_event_id AND ev.archive_id=ar.id AND ev.result_attempt_id=a.id
      JOIN attempt_evidence_history_projections pr ON pr.result_attempt_id=a.id AND pr.archive_id=ar.id
      WHERE a.id IN (${sql.join(
        cold.map((p) => sql`${p.attemptId}::uuid`),
        sql`,`,
      )})
      ORDER BY a.id FOR SHARE OF ar,ev,pr NOWAIT`);
    if (locked.length !== cold.length) return false;
  }
  await assertAttemptSourcePins(connection, pins);
  const current = rowPins(
    await progressiveReportReuseRows(
      connection,
      scope,
      sourceSequence,
      true,
      rows.map((r) => r.point),
    ),
  );
  // Exact locked identities revalidate every earlier payload/projection
  // comparison. This path performs SQL only, with no codec or object read.
  return JSON.stringify(current) === JSON.stringify(rows);
}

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
) {
  return matchReportAttempts(db, report, envelope);
}

// Only the preparation above can provide a validated historical original.
async function matchReportAttempts(
  db: DB,
  report: ProgressiveRemoteReport,
  envelope: ProgressiveRemoteExecutionEnvelope,
  preparation?: HistoricalReuseContext,
): Promise<{ complete: boolean; bySignature: Map<string, string> } | null> {
  if (
    !report.result ||
    !Number.isSafeInteger(report.sequence) ||
    report.sequence < 1
  )
    return null;
  const sources = progressiveReportedPointSources(report.result);
  if (!sources.length || sources.length > 512) return null;
  const rows = await progressiveReportReuseRows(
    db,
    report,
    preparation?.original.report.sequence,
    false,
    sources.map((s) => s.contentSignature),
  );
  if (rows.length > 2048) return null;
  if (preparation) {
    const { report: original, contentSignature } = preparation.original;
    if (
      !rows.length ||
      rows.some(
        (r) =>
          Number(r.source_sequence) !== original.sequence ||
          r.content_signature !== contentSignature,
      )
    )
      return null;
    preparation.rows = rowPins(rows);
    const pins = await loadAttemptSourcePins(db, [
      ...new Set(rows.map((r) => String(r.result_attempt_id))),
    ]);
    if (
      [...pins.values()].reduce((n, p) => n + (p.sourceByteSize ?? 0), 0) >
      64 * 1024 ** 2
    )
      return null;
    preparation.evidence = await prepareAttemptSources(
      db,
      sweeperAttemptArchiveReader(),
      [...pins.values()],
      { signal: preparation.signal },
    );
    preparation.signal.throwIfAborted();
    // The report is frozen, but the assignment is an independent input.
    // Recheck its owner and complete signed contents after attempt I/O.
    verifyProgressiveRemoteExecution(envelope, {
      solverId: original.solverId,
      promiseId: original.promiseId,
      executionId: original.executionId,
      contentSignature: original.assignmentSignature,
    });
  }
  const bySignature = new Map<string, string>();
  const originals = new Map<
    string,
    ReturnType<typeof validateProgressiveRemoteReport>
  >();
  for (const source of sources) {
    const candidates = rows.filter(
      (row) => row.point_content_signature === source.contentSignature,
    );
    if (!candidates.length) continue;
    if (new Set(candidates.map((row) => row.result_attempt_id)).size !== 1)
      return null;
    const candidate = candidates[0];
    const signature = String(candidate.content_signature);
    let previous = preparation?.original ?? originals.get(signature);
    if (!previous) {
      previous = validateProgressiveRemoteReport(
        await resolveStoredProgressiveReport(
          db,
          "worker",
          candidate,
          report.executionId,
        ),
        envelope,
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
    // Both projections are still computed from their own independently
    // verified reports. For one private, frozen result the large numeric
    // vectors are identical references. Compare the wrappers and every field
    // directly before reusing a digest, including all force-history metadata.
    const shared = preparation && report.result === previous.report.result &&
      source.point === original.point && source.polar === original.polar;
    // Only the private frozen preparation can retain a projection digest.
    // Ordinary callers still compare their current value after the read.
    const projectedEvidence = analysisContentHash(projection.evidencePayload);
    for (const key of Object.keys(projection) as Array<keyof typeof projection>) {
      const digest = key === "evidencePayload"
        ? projectedEvidence
        : analysisContentHash(projection[key] ?? null);
      const identical = shared && (key === "forceHistory" || key === "evidencePayload") &&
        isDeepStrictEqual(projection[key], oldProjection[key]);
      if (!identical && digest !== analysisContentHash(oldProjection[key] ?? null)) return null;
    }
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
    // prepareAttemptSources hashes the actual decoded payload (including
    // inline evidence) and rechecks the exact attempt owner after reading it.
    if (preparation) {
      const stored = preparation.evidence?.get(String(attempt.result_attempt_id));
      if (!stored || stored.pin.applicationSha256 !== projectedEvidence) return null;
    } else {
      const hydrated = await readSweeperAttemptEvidence(db, {
        id: String(attempt.result_attempt_id),
        resultId: String(attempt.result_id),
        simJobId: String(attempt.sim_job_id),
        evidenceArchiveId:
          attempt.evidence_archive_id == null
            ? null
            : String(attempt.evidence_archive_id),
        evidenceStorageEventId:
          attempt.evidence_storage_event_id == null
            ? null
            : String(attempt.evidence_storage_event_id),
        evidencePayload: attempt.evidence_payload,
      });
      if (
        analysisContentHash(hydrated.evidencePayload) !==
        analysisContentHash(projection.evidencePayload)
      )
        return null;
    }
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
    bySignature.set(
      source.contentSignature,
      String(candidate.result_attempt_id),
    );
  }
  if (new Set(bySignature.values()).size !== bySignature.size) return null;
  return { complete: bySignature.size === sources.length, bySignature };
}
