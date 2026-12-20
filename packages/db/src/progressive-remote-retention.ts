import { freezeProgressiveReport, progressiveReportIdentityError, resolveStoredProgressiveReport, withPreparedRemoteReportReads, verifiedProgressiveReportMember } from "./progressive-report-reader";
import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { readProgressiveEvidenceCustodyReceipt } from "./progressive-evidence-custody";
import { pinPreparedProgressiveRemoteReport, withPreparedProgressiveRemoteEvidenceReports, withSharedProgressiveRemoteEvidencePreparation, preparedProgressiveRemoteEvidenceValidation, freezePreparedProgressiveReportSources, recheckPreparedEvidenceReport, prepareProgressiveRemoteEvidence, preparedProgressiveRemoteEvidenceApplicationSha256, resolveProgressiveRemoteEvidence, ProgressiveRemoteEvidenceConflict } from "./progressive-remote-evidence";
import { prepareProgressiveRemoteReceiptReplay, readProgressiveRemoteEvidenceReceipt, type ProgressiveRemoteEvidenceDelivery } from "./progressive-remote-evidence-receipts";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { hasAttemptEvidenceStoragePointer } from "./attempt-evidence-storage";
import { progressiveRemotePointProjection } from "./progressive-remote-point-projection";
import { AsyncLocalStorage } from "node:async_hooks";
import {
  isFinalProgressiveRemoteReport,
  progressiveReportedPointSourceSets,
  progressiveReportedPointSources,
  validateProgressiveRemoteReport,
} from "./progressive-remote-report";
import { verifyProgressiveRemoteExecution, type ProgressiveRemoteExecutionEnvelope } from "./progressive-remote-execution";
import type { ProgressiveRemoteReport } from "./progressive-remote-report";
import { progressiveRemoteReportInventory } from "./progressive-remote-inventory";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";

export type ProgressiveDiagnosticFailureKind = "material_domain" | "infrastructure" | "hard_solver";

interface RetentionPreparation {
  executionId: string;
  selectedAttempts?: ReadonlySet<string>;
  additionalExecutionIds: ReadonlySet<string>;
  requirePrepared: boolean;
  preparationFailures: Map<string, Error>;
  reportFailures: Map<string, Error>;
  deliveries: Map<string, ProgressiveRemoteEvidenceDelivery>;
  reports: Map<string, {
    report: ProgressiveRemoteReport;
    assignment: string;
    validated: ReturnType<typeof validateProgressiveRemoteReport>;
    inventory: ReturnType<typeof progressiveRemoteReportInventory>;
    sources: ReturnType<typeof progressiveReportedPointSources>;
    finalPointSignatures: ReadonlySet<string>;
    noPhysicalEvidenceSignatures: ReadonlySet<string>;
    diagnostics: ReadonlySet<string>;
    current: (connection: DB) => Promise<boolean>;
  }>;
}
const retentionContext = new AsyncLocalStorage<RetentionPreparation>();
let retentionReader: AttemptEvidenceArchiveReader | undefined;
export function installProgressiveRetentionReader(
  reader: AttemptEvidenceArchiveReader,
) {
  retentionReader = reader;
}
export function progressiveRetentionReader() {
  return retentionReader;
}

function reportKey(executionId: string, sequence: number) {
  return `${executionId}:${sequence}`;
}

// A diagnostic point may first appear before its RANS promotion. In that case
// neither its earliest report nor its receipt nor the final report necessarily
// carries the signed transition. Never resolve a missing body under job locks.
export class MissingProgressivePromotionReport extends ProgressiveRemoteEvidenceConflict {
  constructor(readonly executionId: string, readonly sequence: number, readonly signature: string) {
    super("Prepare the exact intermediate promotion report before settlement");
  }
}

function preparedReportEntry(report: ProgressiveRemoteReport) {
  if (!report || typeof report !== "object") return undefined;
  const entry = retentionContext.getStore()?.reports.get(reportKey(report.executionId, report.sequence));
  return entry && (entry.report === report || entry.validated.report === report) ? entry : undefined;
}

/** Only an exact, deeply frozen prepared body can skip repeated full-body
 * hashing. The caller first resolves its fresh stored row/member; the current
 * signed execution envelope is still verified on every use. */
export function validatePreparedProgressiveRemoteReport(
  report: ProgressiveRemoteReport,
  assignment: ProgressiveRemoteExecutionEnvelope,
) {
  const entry = preparedReportEntry(report);
  if (!entry) return validateProgressiveRemoteReport(report, assignment);
  const envelope = verifyProgressiveRemoteExecution(assignment, {
    executionId: report.executionId, solverId: report.solverId, promiseId: report.promiseId,
    contentSignature: report.assignmentSignature,
  });
  if (canonicalAnalysisJson(envelope) !== entry.assignment)
    throw new ProgressiveRemoteEvidenceConflict("Prepared report current execution envelope changed; prepare again");
  return entry.validated;
}

/** Do external reads at the outer operation, before taking any scientific
 * locks. The normal retention pass repeats source, receipt and custody checks. */
export async function withPreparedProgressiveRemoteRetention<T>(
  db: DB,
  executionId: string,
  reader: AttemptEvidenceArchiveReader | undefined,
  action: () => Promise<T>,
  selectedAttempts?: readonly string[],
  additionalExecutionIds?: readonly string[],
  promotionReport?: MissingProgressivePromotionReport,
): Promise<T> {
  if (promotionReport && (selectedAttempts || additionalExecutionIds || promotionReport.executionId !== executionId ||
      !Number.isSafeInteger(promotionReport.sequence) || promotionReport.sequence < 1))
    throw new ProgressiveRemoteEvidenceConflict("Promotion report is outside the settlement scope");
  if (selectedAttempts && (selectedAttempts.length === 0 || selectedAttempts.length > 512))
    throw new Error("Selected retention preparation requires a bounded point scope");
  if (additionalExecutionIds && (!selectedAttempts || additionalExecutionIds.length > 4096))
    throw new Error("Additional retention reports require a bounded selected point scope");
  const current = retentionContext.getStore();
  const available = current?.selectedAttempts;
  if (!promotionReport && current?.executionId === executionId && (!available || selectedAttempts?.every(id => available.has(id))) &&
      (additionalExecutionIds === undefined || (current.requirePrepared &&
        additionalExecutionIds.every(id => current.additionalExecutionIds.has(id))))) return action();
  const attemptPointer=await hasAttemptEvidenceStoragePointer(db);
  const archivedAttempt=attemptPointer?sql`a.evidence_archive_id`:sql`NULL::uuid`;
  const rows=await db.execute(sql`SELECT e.result_attempt_id,e.remote_result_id,e.remote_result_attempt_id,e.point_content_signature,
    e.sequence,r.content_signature,a.aoa_deg,a.engine_case_slug,d.solver_id,d.promise_id,${archivedAttempt} AS archived_attempt
    FROM progressive_remote_evidence_receipts e JOIN result_attempts a ON a.id=e.result_attempt_id
    JOIN progressive_remote_reports r ON r.sim_job_id=e.sim_job_id AND r.sequence=e.sequence
    JOIN progressive_remote_dispatches d ON d.sim_job_id=e.sim_job_id
    WHERE e.sim_job_id=${executionId}::uuid
      ${selectedAttempts ? sql`AND NOT e.storage_only AND e.result_attempt_id IN
        (${sql.join(selectedAttempts.map(id => sql`${id}::uuid`), sql`,`)})` : sql``}
    ORDER BY e.result_attempt_id LIMIT 2049`);
  if (rows.length > 2048)
    throw new Error(
      "Remote retention exceeds the bounded source-attempt inventory",
    );
  const prepared: RetentionPreparation = {
    executionId,
    selectedAttempts: selectedAttempts && new Set(selectedAttempts),
    additionalExecutionIds: new Set(additionalExecutionIds),
    requirePrepared: additionalExecutionIds !== undefined,
    preparationFailures: new Map(),
    reportFailures: new Map(),
    deliveries: new Map(),
    reports: new Map(),
  };
  const remember = (report: ProgressiveRemoteReport, assignment: ProgressiveRemoteExecutionEnvelope,
    signature: string, current: (connection: DB) => Promise<boolean>,
    authenticated?: ReturnType<typeof preparedProgressiveRemoteEvidenceValidation>) => {
    const key = reportKey(report.executionId, report.sequence);
    if (prepared.reports.has(key)) {
      if (prepared.reports.get(key)!.validated.contentSignature !== signature)
        throw new ProgressiveRemoteEvidenceConflict("Prepared retention report signature changed");
      return;
    }
    let validated: ReturnType<typeof validateProgressiveRemoteReport>;
    try { validated = authenticated?.report === report ? authenticated : validateProgressiveRemoteReport(report, assignment); }
    catch (error) {
      // Validation here is synchronous, after the body read succeeded. A bad
      // signed identity is a conflict, never an unknown transport failure.
      throw error instanceof Error ? progressiveReportIdentityError(error) : error;
    }
    if (validated.contentSignature !== signature)
      throw progressiveReportIdentityError(new Error("Remote retention has changed prepared report bytes"));
    // Keep the original object's verified archive-member pin available to
    // consumers which prepare another exact source inside the operation.
    freezeProgressiveReport(report);
    freezeProgressiveReport(validated.report);
    Object.freeze(validated);
    const sourceSets = freezePreparedProgressiveReportSources(validated.report);
    const inventory = progressiveRemoteReportInventory(validated.report, validated.contentSignature);
    for (const source of inventory.sources) Object.freeze(source);
    Object.freeze(inventory.sources);
    Object.freeze(inventory);
    prepared.reports.set(key, { report, validated,
      assignment: canonicalAnalysisJson(assignment), current,
      inventory,
      sources: sourceSets?.all ?? [],
      finalPointSignatures: new Set(sourceSets?.points.map(source => source.contentSignature) ?? []),
      noPhysicalEvidenceSignatures: terminalReportNoPhysicalEvidenceSignatures(validated.report, sourceSets),
      diagnostics: diagnosticSignatures(validated.report, sourceSets?.attempts),
    });
  };
  const prepareDeliveries = async () => {
    for (const row of rows) {
      const delivery: ProgressiveRemoteEvidenceDelivery = {
        engineJobId: executionId,
        solverId: String(row.solver_id),
        promiseId: String(row.promise_id),
        remoteResultId: String(row.remote_result_id),
        remoteResultAttemptId: String(row.remote_result_attempt_id),
        aoaDeg: Number(row.aoa_deg),
        engineCaseSlug:
          row.engine_case_slug == null ? null : String(row.engine_case_slug),
        progressiveEvidence: {
          sequence: Number(row.sequence),
          reportContentSignature: String(row.content_signature),
          pointContentSignature: String(row.point_content_signature),
        },
      };
      const id = String(row.result_attempt_id);
      try {
        const source = await prepareProgressiveRemoteEvidence(db, delivery);
        if (!source) throw new Error("Remote retention source changed during preparation");
        if (row.archived_attempt) {
          if (!reader) throw new Error("Original attempt reader is unavailable for retention preparation");
          const receipt = await prepareProgressiveRemoteReceiptReplay(db, delivery, reader);
          if (receipt?.resultAttemptId !== id) throw new Error("Remote retention attempt changed during preparation");
        }
        prepared.deliveries.set(id, delivery);
        remember(source.report, source.envelope, String(row.content_signature),
          connection => recheckPreparedEvidenceReport(connection, delivery.progressiveEvidence),
          preparedProgressiveRemoteEvidenceValidation(delivery.progressiveEvidence));
      } catch (error) {
        // A damaged selected member refuses its own unit. Whole-job retention
        // and operational database errors still propagate to the caller.
        if (!selectedAttempts || !(error instanceof Error) || error.name !== "Error" || "code" in error ||
            (error.cause instanceof Error && "code" in error.cause)) throw error;
        prepared.preparationFailures.set(id, error);
      }
    }
  };
  // Full closed-retention preparation can have many independent receipts in one
  // signed cumulative report. Selected/alternate-execution preparation keeps its
  // existing path. Neither context survives the operation or caches authority.
  if (!selectedAttempts && additionalExecutionIds === undefined)
    await withSharedProgressiveRemoteEvidencePreparation(prepareDeliveries);
  else await prepareDeliveries();
  const latest = sql`(SELECT sequence FROM progressive_remote_reports
    WHERE sim_job_id=${executionId}::uuid ORDER BY sequence DESC LIMIT 1)`;
  // A reuse pass needs the selected receipt anchors (prepared above) and the
  // signed final report. Other physical or diagnostic deliveries may be absent.
  const keys = selectedAttempts ? latest : sql`
    (SELECT DISTINCT ON(point_content_signature) sequence FROM progressive_remote_report_sources
      WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature,sequence LIMIT 2049)
    UNION SELECT sequence FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid
    UNION SELECT sequence FROM progressive_remote_evidence_receipts WHERE sim_job_id=${executionId}::uuid
    ${promotionReport ? sql`UNION SELECT ${promotionReport.sequence}::bigint AS sequence` : sql``}
    UNION ${latest}`;
  const others = await db.execute(sql`WITH keys AS (${keys})
    SELECT r.sim_job_id,r.sequence,r.content_signature,resolve_progressive_report(to_jsonb(r.*)) AS report,
      concat(r.tableoid::text,'/',r.xmin::text,'/',r.ctid::text) AS source_version,dispatch.envelope
    FROM keys JOIN progressive_remote_reports r USING(sequence)
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=r.sim_job_id
    WHERE r.sim_job_id=${executionId}::uuid
      ${prepared.reports.size ? sql`AND r.sequence NOT IN (${sql.join([...prepared.reports.values()]
        .map(entry => sql`${entry.report.sequence}`), sql`,`)})` : sql``}
    LIMIT 4099`);
  // Up to 2048 first sources, 2048 receipt anchors, the final report and at
  // most one separately identified intermediate promotion.
  if (prepared.reports.size + others.length > (promotionReport ? 4098 : 4097))
    throw new Error("Remote retention exceeds the bounded report inventory");
  if (additionalExecutionIds?.length) others.push(...await db.execute(sql`SELECT latest.*,dispatch.envelope
    FROM progressive_remote_dispatches dispatch JOIN LATERAL (
      SELECT sim_job_id,sequence,content_signature,resolve_progressive_report(to_jsonb(progressive_remote_reports.*)) AS report,
        concat(tableoid::text,'/',xmin::text,'/',ctid::text) AS source_version FROM progressive_remote_reports
      WHERE sim_job_id=dispatch.sim_job_id ORDER BY sequence DESC LIMIT 1
    ) latest ON true
    WHERE dispatch.sim_job_id IN (${sql.join([...prepared.additionalExecutionIds].map(id => sql`${id}::uuid`), sql`,`)})`));
  for (const row of others) {
    const owner=String(row.sim_job_id);
    const signature=String(row.content_signature);
    if (prepared.reports.has(reportKey(owner, Number(row.sequence)))) continue;
    try {
      const report=await resolveStoredProgressiveReport(db, "remote", row, owner);
      const pin=verifiedProgressiveReportMember(report);
      const version=String(row.source_version);
      remember(report, row.envelope as ProgressiveRemoteExecutionEnvelope, signature,
        connection=>pinPreparedProgressiveRemoteReport(connection,report,signature,version,pin));
    } catch (error) {
      if (owner === executionId || !(error instanceof Error) || error.name !== "Error" || "code" in error ||
          (error.cause instanceof Error && "code" in error.cause)) throw error;
      prepared.reportFailures.set(owner, error);
    }
  }
  if (promotionReport &&
      prepared.reports.get(reportKey(executionId, promotionReport.sequence))?.validated.contentSignature !== promotionReport.signature)
    throw new ProgressiveRemoteEvidenceConflict("Intermediate promotion report changed during preparation");
  const read = async (connection:DB, sequence:number, signature:string, owner:string) => {
    const failure=prepared.reportFailures.get(owner);
    if (failure) throw failure;
    const key=reportKey(owner,sequence);
    const entry=prepared.reports.get(key);
    if (!entry || entry.validated.contentSignature!==signature || !await entry.current(connection) ||
        prepared.reports.get(key)!==entry)
      throw new ProgressiveRemoteEvidenceConflict("Prepared retention report changed; prepare again");
    return entry.report;
  };
  return retentionContext.run(prepared, async () => {
    try {
      return await withPreparedProgressiveRemoteEvidenceReports(async (connection, owner, reference) => {
        if (owner !== executionId && !prepared.additionalExecutionIds.has(owner)) return undefined;
        if (!selectedAttempts && !promotionReport && owner === executionId &&
            !prepared.reports.has(reportKey(owner, reference.sequence)))
          throw new MissingProgressivePromotionReport(owner, reference.sequence, reference.reportContentSignature);
        const report = await read(connection, reference.sequence, reference.reportContentSignature, owner);
        return { report, sources: prepared.reports.get(reportKey(owner, reference.sequence))!.sources };
      }, () => withPreparedRemoteReportReads({executionId,read,
        additionalExecutionIds:prepared.additionalExecutionIds,requirePrepared:prepared.requirePrepared},action));
    } finally {
      prepared.reports.clear();
      prepared.deliveries.clear();
      prepared.preparationFailures.clear();
      prepared.reportFailures.clear();
    }
  });
}

async function retentionReport(
  db: DB,
  row: { report?: unknown; content_signature?: unknown; sequence?: unknown },
  executionId: string,
) {
  const prepared = retentionContext.getStore();
  if (prepared && (prepared.executionId === executionId || prepared.additionalExecutionIds.has(executionId))) {
    const key = reportKey(executionId, Number(row.sequence));
    const entry = prepared.reports.get(key);
    if (!entry || entry.validated.contentSignature !== row.content_signature || !await entry.current(db))
      throw new ProgressiveRemoteEvidenceConflict("Prepared retention report changed; prepare again");
    return entry.report;
  }
  return resolveStoredProgressiveReport(db, "remote", row, executionId);
}

function hasPreparedRetention(executionId: string) {
  const prepared = retentionContext.getStore();
  return prepared && (prepared.executionId === executionId || prepared.additionalExecutionIds.has(executionId));
}

export function progressivePointHasRetainedHistory(point: ReturnType<typeof progressiveReportedPointSources>[number]["point"]) {
  return [point.force_history, point.steady_history, point.frame_track,
    point.urans_cycle_certificate, point.aperiodic_mean_certificate,
    point.no_shedding_certificate, point.rans_hold_certificate].some((history) => history != null) ||
    [point.images, point.video, point.mean_images].some((media) => media != null && Object.keys(media).length > 0);
}

export function progressiveReportedDiagnosticFailureKind(
  point: ReturnType<typeof progressiveReportedPointSources>[number]["point"],
): ProgressiveDiagnosticFailureKind | null {
  if (!["material_domain", "infrastructure", "hard_solver"].includes(String(point.failure_disposition)) ||
    point.converged !== false || [point.cl, point.cd, point.cm].some((value) => value != null) ||
    (point.evidence_artifacts?.length ?? 0) > 0 || progressivePointHasRetainedHistory(point))
    return null;
  return point.failure_disposition as ProgressiveDiagnosticFailureKind;
}

function diagnosticSignatures(
  report: ProgressiveRemoteReport,
  attempts?: ReturnType<typeof progressiveReportedPointSources>,
) {
  const prepared = preparedReportEntry(report);
  if (prepared) return new Set(prepared.diagnostics);
  if (!report.result) return new Set<string>();
  const reportAttempts = attempts ?? progressiveReportedPointSourceSets(report.result).attempts;
  return new Set(reportAttempts.filter(({ point }) => progressiveReportedDiagnosticFailureKind(point) !== null)
    .map((source) => source.contentSignature));
}

export async function readProgressiveRemoteSourceClassifications(
  db: DB,
  executionId: string,
  aoas?: readonly number[],
) {
  const [stored] = await db.execute(sql`SELECT dispatch.envelope,dispatch.solver_id,dispatch.promise_id,
    dispatch.content_signature AS assignment_signature,job.request_payload,
    latest.report,latest.content_signature,latest.sequence,
    stopped.proof,stopped.proof_signature,stopped.engine_job_id AS stopped_engine_job_id
    FROM progressive_remote_dispatches dispatch JOIN sim_jobs job ON job.id=dispatch.sim_job_id
    JOIN LATERAL (SELECT ${hasPreparedRetention(executionId) ? sql`NULL::jsonb` : sql`resolve_progressive_report(to_jsonb(progressive_remote_reports.*))`} AS report,content_signature,sequence FROM progressive_remote_reports
      WHERE sim_job_id=dispatch.sim_job_id ORDER BY sequence DESC LIMIT 1) latest ON true
    LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=dispatch.sim_job_id
    WHERE dispatch.sim_job_id=${executionId}::uuid`);
  if (!stored) return [];
  const envelope = verifyProgressiveRemoteExecution(stored.envelope, {
    executionId,
    solverId: String(stored.solver_id),
    promiseId: String(stored.promise_id),
    contentSignature: String(stored.assignment_signature),
  });
  const payload = stored.request_payload as Record<string, unknown>;
  if (canonicalAnalysisJson(payload.engineRequest) !== canonicalAnalysisJson(envelope.request) ||
    canonicalAnalysisJson(payload.progressive) !== canonicalAnalysisJson(envelope.scope))
    throw new ProgressiveRemoteEvidenceConflict("Remote diagnostic history differs from immutable execution ownership");
  const latest = validatePreparedProgressiveRemoteReport(await retentionReport(db, stored, executionId), envelope);
  if (latest.contentSignature !== stored.content_signature)
    throw new Error("Remote diagnostic history changed its final report bytes");
  if (!isFinalProgressiveRemoteReport(latest.report) || !stored.proof) return [];
  if (stored.stopped_engine_job_id !== executionId ||
    analysisContentHash(stored.proof) !== stored.proof_signature ||
    (stored.proof as { job_id?: unknown }).job_id !== executionId)
    throw new Error("Remote diagnostic history has no exact stop acknowledgement");
  validateProgressiveExecutionStopProof(stored.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0]);
  validateProgressiveExecutionStopProof(latest.report.stopProof!);
  const [missing] = await db.execute(sql`SELECT report.sequence FROM progressive_remote_reports report
    LEFT JOIN progressive_remote_report_inventories inventory USING (sim_job_id,sequence)
    WHERE report.sim_job_id=${executionId}::uuid AND report.sequence<=${latest.report.sequence}
      AND (inventory.sequence IS NULL OR inventory.report_content_signature<>report.content_signature
        OR inventory.source_count<>(SELECT count(*) FROM progressive_remote_report_sources source
          WHERE source.sim_job_id=inventory.sim_job_id AND source.sequence=inventory.sequence)) LIMIT 1`);
  if (missing) throw new Error("Remote diagnostic history has an incomplete authenticated inventory");
  const selected = aoas?.length
    ? sql`AND source.aoa_deg IN (${sql.join(aoas.map((alpha) => sql`${alpha}`), sql`, `)})`
    : sql``;
  const sources = await db.execute(sql`SELECT DISTINCT ON (source.point_content_signature)
    source.point_content_signature,source.aoa_deg,source.case_slug,source.sequence
    FROM progressive_remote_report_sources source
    WHERE source.sim_job_id=${executionId}::uuid AND source.sequence<=${latest.report.sequence}
      ${selected}
    ORDER BY source.point_content_signature,source.sequence LIMIT 2049`);
  if (sources.length > 2048) throw new Error("Remote diagnostic history exceeds its bounded source inventory");
  if (!sources.length) return [];
  const sequences = [...new Set(sources.map((source) => Number(source.sequence)))];
  const reports = await db.execute(sql`SELECT report.sequence,${hasPreparedRetention(executionId) ? sql`NULL::jsonb` : sql`resolve_progressive_report(to_jsonb(report.*))`} AS report,report.content_signature,
    inventory.inventory_signature,inventory.source_count
    FROM progressive_remote_reports report JOIN progressive_remote_report_inventories inventory USING (sim_job_id,sequence)
    WHERE report.sim_job_id=${executionId}::uuid AND report.sequence IN (
      ${sql.join(sequences.map((sequence) => sql`${sequence}`), sql`, `)})`);
  const verified = new Map<number, {
    signature: string;
    inventory: ReturnType<typeof progressiveRemoteReportInventory>;
    diagnostics: Set<string>;
    failureKinds: Map<string, ProgressiveDiagnosticFailureKind | null>;
  }>();
  for (const entry of reports) {
    const validated = validatePreparedProgressiveRemoteReport(await retentionReport(db, entry, executionId), envelope);
    const prepared = preparedReportEntry(validated.report);
    const sourceSets = validated.report.result
      ? progressiveReportedPointSourceSets(validated.report.result)
      : undefined;
    const inventory = prepared?.inventory ?? progressiveRemoteReportInventory(validated.report, validated.contentSignature);
    if (validated.contentSignature !== entry.content_signature ||
      inventory.inventorySignature !== entry.inventory_signature ||
      inventory.sources.length !== Number(entry.source_count) ||
      validated.report.sequence !== Number(entry.sequence))
      throw new Error("Remote diagnostic history changed its authenticated report inventory");
    verified.set(validated.report.sequence, {
      signature: validated.contentSignature,
      inventory,
      diagnostics: diagnosticSignatures(validated.report, sourceSets?.attempts),
      failureKinds: new Map(validated.report.result ? (prepared?.sources ?? sourceSets?.all ?? [])
        .map((source) => [source.contentSignature, progressiveReportedDiagnosticFailureKind(source.point)]) : []),
    });
  }
  return sources.map((source) => {
    const report = verified.get(Number(source.sequence));
    const signature = String(source.point_content_signature);
    if (!report || !report.inventory.sources.some((entry) =>
      entry.point_content_signature === signature && entry.aoa_deg === Number(source.aoa_deg) &&
      entry.case_slug === source.case_slug))
      throw new Error("Remote diagnostic history has no exact authenticated point source");
    const failureKind = report.diagnostics.has(signature) ? report.failureKinds.get(signature) ?? null : null;
    return {
      kind: failureKind === "material_domain" ? "material_diagnostic" as const
        : failureKind !== null ? "failure_diagnostic" as const : "requires_evidence" as const,
      failureKind,
      executionId,
      sequence: Number(source.sequence),
      reportContentSignature: report.signature,
      pointContentSignature: signature,
      aoaDeg: Number(source.aoa_deg),
      engineCaseSlug: source.case_slug == null ? null : String(source.case_slug),
    };
  });
}

export function terminalReportHasNoPhysicalEvidence(
  report: ProgressiveRemoteReport,
): boolean {
  if (!report.result) {
    // A worker may terminate before it has a polar object to serialize. A
    // terminal zero-case report is still truthful no-evidence evidence; it
    // must not wait forever for raw evidence that cannot exist.
    return (
      ["failed", "cancelled"].includes(report.status.state) &&
      report.status.completed_cases === 0
    );
  }
  if (!["failed", "cancelled"].includes(report.result.state)) return false;
  const polars = report.result.polars ?? [];
  const points = polars.flatMap((polar) => polar.points ?? []);
  const attempts = polars.flatMap((polar) => polar.attempts ?? []);
  return (
    points.length === 0 &&
    attempts.length > 0 &&
    attempts.every(
      (attempt) =>
        (!attempt.evidence_artifacts ||
          attempt.evidence_artifacts.length === 0) &&
        (attempt.failure_disposition != null || attempt.error != null) &&
        [attempt.cl, attempt.cd, attempt.cm].every((value) => value == null) &&
        !progressivePointHasRetainedHistory(attempt),
    )
  );
}

export function terminalReportNoPhysicalEvidenceSignatures(
  report: ProgressiveRemoteReport,
  sourceSets?: ReturnType<typeof progressiveReportedPointSourceSets>,
) {
  const prepared = preparedReportEntry(report);
  if (prepared) return new Set(prepared.noPhysicalEvidenceSignatures);
  const reportSourceSets = sourceSets ?? (report.result
    ? progressiveReportedPointSourceSets(report.result)
    : undefined);
  if (report.result?.state === "completed" && isFinalProgressiveRemoteReport(report))
    return diagnosticSignatures(report, reportSourceSets?.attempts);
  if (!report.result || !["failed", "cancelled"].includes(report.result.state))
    return new Set<string>();
  return new Set(
    (reportSourceSets?.all ?? progressiveReportedPointSources(report.result))
      .filter(({ point }) => {
        const coefficients = [point.cl, point.cd, point.cm];
        return (
          coefficients.every((value) => value == null) &&
          (!point.evidence_artifacts ||
            point.evidence_artifacts.length === 0) &&
          (point.failure_disposition != null || point.error != null) &&
          !progressivePointHasRetainedHistory(point)
        );
      })
      .map((source) => source.contentSignature),
  );
}

export async function readProgressiveRemoteRetention(
  db: DB,
  executionId: string,
  reader = retentionReader,
) {
  const inspect = async () => {
    const result = await inspectRemoteSources(db, executionId, false);
    if (result.kind !== "verified_sources") return result;
    return { kind: "retained" as const, report: result.report, sources: result.sources };
  };
  if (reader && !is(db, PgTransaction))
    return withPreparedProgressiveRemoteRetention(db, executionId, reader, inspect);
  return inspect();
}

// Canonical publication can consume independently verified sources.
// An incomplete inventory of delivered evidence never settles the job.
export async function readStoppedPublicationSources(db: DB, executionId: string) {
  const result = await inspectRemoteSources(db, executionId, true);
  return result.kind === "verified_sources" ? result : null;
}

/** Authenticate custody of one final-report point without making any claim about its siblings. */
export async function readSelectedPrecisePointSource(db: DB, executionId: string, resultAttemptId: string) {
  const checked = await inspectRemoteSources(db, executionId, true, resultAttemptId);
  if (checked.kind !== "verified_sources" || !checked.report.result || checked.sources.length !== 1) return null;
  const [source] = checked.sources;
  const result = checked.report.result;
  const prepared = preparedReportEntry(checked.report);
  const signature = source.delivery.progressiveEvidence.pointContentSignature;
  const finalPoint = prepared ? prepared.finalPointSignatures.has(signature)
    : progressiveReportedPointSources({ ...result, polars: result.polars.map(polar => ({ ...polar, attempts: [] })) })
      .some(point => point.contentSignature === signature);
  if (source.resultAttemptId !== resultAttemptId || source.storageOnly || !source.archived ||
      !finalPoint) return null;
  return { source, report: checked.report };
}

async function inspectRemoteSources(db: DB, executionId: string, allowMissingSiblings: boolean, resultAttemptId?: string) {
  const prepared = retentionContext.getStore();
  if (prepared?.executionId === executionId && prepared.selectedAttempts &&
      (!resultAttemptId || !prepared.selectedAttempts.has(resultAttemptId)))
    throw new Error("Selected point preparation cannot authorize another point or whole-job retention");
  const failure = resultAttemptId && prepared?.executionId === executionId && prepared.preparationFailures.get(resultAttemptId);
  if (failure) throw failure;
  const [latest] =
    await db.execute(sql`SELECT report.report, report.sequence, report.content_signature,
      dispatch.envelope FROM progressive_remote_dispatches dispatch
    JOIN LATERAL (SELECT ${hasPreparedRetention(executionId) ? sql`NULL::jsonb` : sql`resolve_progressive_report(to_jsonb(progressive_remote_reports.*))`} AS report, sequence, content_signature FROM progressive_remote_reports
      WHERE sim_job_id = dispatch.sim_job_id ORDER BY sequence DESC LIMIT 1) report ON true
    WHERE dispatch.sim_job_id = ${executionId}::uuid`);
  if (!latest)
    return { kind: "waiting" as const, reason: "final_report" as const };
  const { report, contentSignature } = validatePreparedProgressiveRemoteReport(
    await retentionReport(db, latest, executionId),
    latest.envelope as ProgressiveRemoteExecutionEnvelope,
  );
  if (contentSignature !== latest.content_signature)
    throw new Error("Remote retention has changed final report bytes");
  if (!isFinalProgressiveRemoteReport(report))
    return { kind: "waiting" as const, reason: "final_report" as const };
  const [missingInventory] =
    await db.execute(sql`SELECT report.sequence FROM progressive_remote_reports report
    LEFT JOIN progressive_remote_report_inventories inventory USING (sim_job_id, sequence)
    WHERE report.sim_job_id = ${executionId}::uuid AND report.sequence <= ${report.sequence}
      ${resultAttemptId ? sql`AND (report.sequence=${report.sequence} OR EXISTS (SELECT FROM progressive_remote_evidence_receipts selected
        WHERE selected.result_attempt_id=${resultAttemptId}::uuid AND selected.sim_job_id=report.sim_job_id AND selected.sequence=report.sequence))` : sql``}
      AND (inventory.sequence IS NULL OR inventory.report_content_signature <> report.content_signature
        OR inventory.source_count <> (SELECT count(*) FROM progressive_remote_report_sources source
          WHERE source.sim_job_id = inventory.sim_job_id AND source.sequence = inventory.sequence)) LIMIT 1`);
  if (missingInventory)
    return { kind: "waiting" as const, reason: "source_inventory" as const };
  const archivePointer = await hasAttemptEvidenceStoragePointer(db) ? sql`raw.evidence_archive_id` : sql`NULL::uuid`;
  const sources = await db.execute(sql`WITH source_identities AS MATERIALIZED (
      SELECT DISTINCT source.point_content_signature, source.aoa_deg, source.case_slug
      FROM progressive_remote_report_sources source
      WHERE source.sim_job_id = ${executionId}::uuid AND source.sequence <= ${report.sequence}
        ${resultAttemptId ? sql`AND EXISTS (SELECT FROM progressive_remote_evidence_receipts selected
          WHERE selected.result_attempt_id=${resultAttemptId}::uuid AND selected.sim_job_id=source.sim_job_id
            AND selected.point_content_signature=source.point_content_signature AND NOT selected.storage_only)` : sql``}
      ORDER BY source.point_content_signature, source.aoa_deg, source.case_slug LIMIT 2049
    )
    SELECT source.point_content_signature, source.aoa_deg, source.case_slug,
      receipt.sequence, receipt.remote_result_id, receipt.remote_result_attempt_id, receipt.result_attempt_id, receipt.storage_only,
      owned_report.content_signature AS report_content_signature, ${archivePointer} AS archive_id,
      CASE WHEN ${archivePointer} IS NULL THEN raw.evidence_payload END AS evidence_payload, evidence.evidence_signature
    FROM source_identities source
    LEFT JOIN progressive_remote_evidence_receipts receipt
      ON receipt.sim_job_id = ${executionId}::uuid AND receipt.point_content_signature = source.point_content_signature
    LEFT JOIN progressive_remote_reports owned_report ON owned_report.sim_job_id = receipt.sim_job_id
      AND owned_report.sequence = receipt.sequence
    LEFT JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
    LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id = raw.id
    ORDER BY source.point_content_signature, source.aoa_deg, source.case_slug`);
  if (sources.length > 2048)
    throw new Error(
      "Remote retention exceeds the bounded source-attempt inventory",
    );
  const missingAoas = [...new Set(sources.filter((source) => source.result_attempt_id == null)
    .map((source) => Number(source.aoa_deg)))];
  const classifications = missingAoas.length
    ? await readProgressiveRemoteSourceClassifications(db, executionId, missingAoas)
    : [];
  const terminalNoEvidence = new Set([
    ...terminalReportNoPhysicalEvidenceSignatures(report),
    ...classifications.filter((source) => source.kind === "material_diagnostic" || source.kind === "failure_diagnostic")
      .map((source) => source.pointContentSignature),
  ]);
  const missingEvidence = sources.filter(
    (source) =>
      source.result_attempt_id == null &&
      !terminalNoEvidence.has(String(source.point_content_signature)),
  ).length;
  if (missingEvidence && terminalReportHasNoPhysicalEvidence(report))
    return { kind: "verified_sources" as const, report, sources: [], incomplete: false };
  if (missingEvidence && !allowMissingSiblings)
    return {
      kind: "waiting" as const,
      reason: "raw_evidence" as const,
      sourceCount: sources.length,
      pendingCount: missingEvidence,
    };
  const retained: Array<{
    delivery: ProgressiveRemoteEvidenceDelivery;
    resultAttemptId: string;
    archived: boolean;
    storageOnly: boolean;
  }> = [];
  let pendingArchives = 0;
  for (const source of sources) {
    if (source.result_attempt_id == null) continue;
    const delivery: ProgressiveRemoteEvidenceDelivery = {
      solverId: report.solverId,
      promiseId: report.promiseId,
      engineJobId: executionId,
      aoaDeg: Number(source.aoa_deg),
      engineCaseSlug:
        source.case_slug == null ? null : String(source.case_slug),
      remoteResultId: String(source.remote_result_id),
      remoteResultAttemptId: String(source.remote_result_attempt_id),
      progressiveEvidence: {
        sequence: Number(source.sequence),
        reportContentSignature: String(source.report_content_signature),
        pointContentSignature: String(source.point_content_signature),
      },
    };
    const prepared = retentionContext.getStore()?.deliveries.get(String(source.result_attempt_id));
    if (source.archive_id == null && source.storage_only !== true &&
      (!source.evidence_signature || analysisContentHash(source.evidence_payload) !== source.evidence_signature))
      throw new Error(
        "Remote retention differs from its immutable CFD evidence receipt",
      );
    if (source.archive_id || prepared) {
      if (!prepared || canonicalAnalysisJson(prepared) !== canonicalAnalysisJson(delivery))
        throw new Error("Cold remote retention requires its current original delivery to be prepared before locking");
      delivery.progressiveEvidence = prepared.progressiveEvidence;
      const receipt = await readProgressiveRemoteEvidenceReceipt(db, delivery);
      if (receipt?.resultAttemptId !== source.result_attempt_id) throw new Error("Cold retained attempt changed");
    }
    const reported = await resolveProgressiveRemoteEvidence(db, delivery);
    if (!reported)
      throw new Error("Remote retention has no exact source report");
    if (source.archive_id && source.storage_only !== true &&
      (preparedProgressiveRemoteEvidenceApplicationSha256(delivery.progressiveEvidence) ??
        analysisContentHash(progressiveRemotePointProjection(reported).evidencePayload)) !== source.evidence_signature)
      throw new Error("Remote retention differs from its original CFD evidence receipt");
    const hasManifest =
      reported.point.evidence_artifacts?.some(
        (artifact) => artifact.kind === "manifest",
      ) ?? false;
    if (hasManifest) {
      const [upload] =
        await db.execute(sql`SELECT upload.id FROM sync_brokered_evidence_uploads upload
        WHERE upload.engine_job_id = ${executionId} AND upload.solver_id = ${report.solverId}::uuid
          AND upload.promise_id = ${report.promiseId}::uuid
          AND upload.canonical_result_attempt_id = ${source.result_attempt_id}::uuid AND upload.state = 'bound'
          AND EXISTS (SELECT 1 FROM solver_evidence_archives archive WHERE archive.result_attempt_id = upload.canonical_result_attempt_id
            AND archive.source_artifact_id = upload.canonical_artifact_id AND archive.state = 'current')
        ORDER BY upload.bound_at DESC, upload.id LIMIT 1`);
      if (!upload) {
        pendingArchives += 1;
        continue;
      }
      await readProgressiveEvidenceCustodyReceipt(
        db,
        delivery,
        String(upload.id),
      );
    }
    retained.push({
      delivery,
      resultAttemptId: String(source.result_attempt_id),
      archived: hasManifest,
      storageOnly: source.storage_only === true,
    });
  }
  if (pendingArchives && !allowMissingSiblings)
    return {
      kind: "waiting" as const,
      reason: "archives" as const,
      sourceCount: sources.length,
      pendingCount: pendingArchives,
    };
  return { kind: "verified_sources" as const, report, sources: retained, incomplete: missingEvidence > 0 || pendingArchives > 0 };
}
