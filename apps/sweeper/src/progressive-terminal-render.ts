import {
  analysisContentHash,
  assertProgressivePointMatchesAttempt,
  isFinalProgressiveRemoteReport,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  resultAttempts,
  storedProgressivePointReceipt,
  validateProgressiveRemoteReport,
  validateProgressiveRemoteReportOrder,
  verifyProgressiveRemoteExecution,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
  type ProgressiveRemoteReport,
} from "@aerodb/db";
import {
  failedContinuationCustodyUnchanged,
  isIntermediateRenderHeartbeat,
  isProgressiveFailedContinuationSource,
  progressiveFailedReceiptHashExtras,
  progressiveFailedContinuationCase,
  type ProgressiveFailedReceiptProof,
  type FailedReceiptKind,
} from "@aerodb/db/progressive-render-receipts";
import { eq, sql, type SQL } from "drizzle-orm";
import type {
  DiagnosticTerminalReport,
  TerminalDiagnostics,
} from "./progressive-terminal-diagnostic";

type Row = Record<string, unknown>;
const record = (value: unknown): value is Row =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
const renderError =
  "ValueError: z array must not contain non-finite values within the triangulation";
const maxPositions = 8;
const maxHeaders = 128;
const maxOriginals = 64;
type Receipt = ReturnType<typeof storedProgressivePointReceipt>;
type OriginalReport = { original: unknown; version: string; body: string | null };
type LocalFailedReceiptProof = ProgressiveFailedReceiptProof & { cellVersion: string; releasedOwnerVersion?: string };
type OrdinaryReceiptOwner = {
  jobVersion: string;
  promiseVersion: string;
  solverVersion: string;
  envelope: ProgressiveRemoteExecutionEnvelope;
};
type Association = { attempt: string; point: string; version: string };
type ReportPin = {
  sequence: number;
  signature: string;
  version: string;
  stagedVersion: string | null;
  associations: Association[];
};
type RenderPin = {
  point: string;
  attempt: string;
  result: string;
  sequence: number;
  receipt: Row;
  version: string;
  receiptVersion: string;
  proof?: LocalFailedReceiptProof;
};
export type TerminalRenderReceipts = {
  kind: FailedReceiptKind;
  execution: string;
  assignmentSignature: string;
  signature: string;
  pins: RenderPin[];
  reports: ReportPin[];
  ordinaryOwner?: OrdinaryReceiptOwner;
  /** Exact PostgreSQL JSON text, reused by the existing report/staging proof. */
  bodies: Map<number, string>;
};

/** Share complete-diagnostic originals with the additional render proof. The
 * existing reader still executes all its checks. This read-only projection
 * adds the original's exact PG result text in the same statement, so neither
 * verifier nor the report/staging proof needs another scientific body read.
 * This facade is passed only to readCompleteTerminalDiagnostics. */
export function terminalRenderDiagnosticReads(db: DB, execution: string) {
  const originals = new Map<number, OriginalReport>();
  const reader = new Proxy(db, {
    get(target, property, receiver) {
      if (property !== "execute") return Reflect.get(target, property, receiver);
      return async (query: SQL) => {
        const rows = await target.execute(sql`SELECT source.*,
          (to_jsonb(source)->'original'->'result')::text AS terminal_render_body
          FROM (${query}) source
          ORDER BY (to_jsonb(source)->>'point_content_signature') COLLATE "C"`);
        for (const row of rows) {
          if (!record(row.original) || row.original.executionId !== execution ||
            !Number.isSafeInteger(row.original.sequence) || typeof row.version !== "string") continue;
          const sequence = Number(row.original.sequence);
          if (!originals.has(sequence) && originals.size >= maxOriginals)
            throw new Error("Failed render originals exceed their shared read bound");
          if (row.terminal_render_body != null && typeof row.terminal_render_body !== "string")
            throw new Error("Failed render original has no exact result text");
          originals.set(sequence, { original: row.original, version: row.version,
            body: row.terminal_render_body as string | null });
        }
        return rows;
      };
    },
  });
  return { db: reader, originals };
}

const attemptVersion = sql`a.xmin::text||'/'||a.ctid::text`;
const reportVersion = sql`r.tableoid::text||'/'||r.xmin::text||'/'||r.ctid::text`;
const stagedVersion = sql`e.tableoid::text||'/'||e.xmin::text||'/'||e.ctid::text`;
const associationVersion = sql`link.tableoid::text||'/'||link.xmin::text||'/'||link.ctid::text`;
const receiptVersion = sql`h.xmin::text||'/'||h.ctid::text`;
const reportAssociations = sql`(SELECT coalesce(jsonb_agg(to_jsonb(bounded_link)
    ORDER BY bounded_link.point COLLATE "C",bounded_link.attempt),'[]'::jsonb)
  FROM (SELECT link.result_attempt_id::text AS attempt,link.point_content_signature AS point,
      ${associationVersion} AS version FROM progressive_worker_evidence_attempts link
    WHERE link.sim_job_id=r.sim_job_id AND link.sequence=r.sequence
    ORDER BY link.point_content_signature COLLATE "C",link.result_attempt_id LIMIT ${maxPositions + 1}) bounded_link)`;

// A retained database history is evidence, not a physical field archive. On
// this worker the complete original must still be inline; never shorten it.
const rejectedAttempt = sql`a.status='failed' AND a.valid_for_polar IS FALSE AND a.converged IS FALSE
  AND a.regime='rans' AND a.unsteady IS FALSE AND a.source='queued'
  AND a.cl IS NOT NULL AND a.cd IS NOT NULL AND a.cm IS NOT NULL
  AND a.cl::text NOT IN ('NaN','Infinity','-Infinity')
  AND a.cd::text NOT IN ('NaN','Infinity','-Infinity')
  AND a.cm::text NOT IN ('NaN','Infinity','-Infinity')
  AND a.evidence_payload->>'failure_disposition'='infrastructure'
  AND a.evidence_archive_id IS NULL AND a.evidence_storage_event_id IS NULL
  AND NOT EXISTS(SELECT FROM solver_evidence_artifacts art WHERE art.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM result_media media WHERE media.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM force_history force WHERE force.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM result_classifications c WHERE
    (c.result_attempt_id=a.id OR (c.result_id=a.result_id AND c.result_attempt_id IS NULL))
    AND c.state IN ('accepted','needs_urans'))
  AND NOT EXISTS(SELECT FROM result_interpretations interpretation
    WHERE interpretation.result_attempt_id=a.id AND interpretation.state='accepted')`;
const rejectedRender = sql`${rejectedAttempt}
  AND a.error=${renderError} AND a.evidence_payload->>'error'=${renderError}`;
const rejectedContinuation = sql`${rejectedAttempt} AND a.stalled IS TRUE AND a.method_key='openfoam.urans'
  AND a.aoa_deg=-5 AND a.evidence_payload->>'fidelity'='rans'
  AND a.evidence_payload->>'method_key'='openfoam.urans'
  AND a.evidence_payload->'solver_active_seconds'='0'::jsonb
  AND a.error=${"FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/"}
    ||a.engine_job_id||'/cases/'||a.engine_case_slug||${"/transient'"}
  AND a.evidence_payload->>'error'=a.error`;
const rejectedFor = (kind: FailedReceiptKind) =>
  kind === "failed-continuation-receipts" ? rejectedContinuation : rejectedRender;

function normalizedReceipt(value: unknown): Receipt | null {
  const keys = ["version", "kind", "executionId", "sequence", "pointContentSignature",
    "resultId", "resultAttemptId", "remoteResultId", "remoteResultAttemptId", "storageOnly", "receivedAt"];
  if (!record(value) || Object.keys(value).length !== keys.length ||
    !keys.every(key => Object.hasOwn(value, key)) || value.version !== 1 ||
    value.kind !== "retained-progressive-attempt" ||
    (value.storageOnly !== true && value.storageOnly !== false) ||
    !Number.isSafeInteger(value.sequence) || Number(value.sequence) < 1 ||
    ![value.executionId, value.resultId, value.resultAttemptId, value.remoteResultId, value.remoteResultAttemptId]
      .every(id => typeof id === "string" && uuid.test(id)) ||
    typeof value.pointContentSignature !== "string" || !/^[a-f0-9]{64}$/.test(value.pointContentSignature) ||
    typeof value.receivedAt !== "string" || !Number.isFinite(Date.parse(value.receivedAt)))
    return null;
  if (value.storageOnly === false && new Date(value.receivedAt).toISOString() !== value.receivedAt)
    return null;
  return storedProgressivePointReceipt({
    sequence: value.sequence,
    result_id: value.resultId,
    result_attempt_id: value.resultAttemptId,
    remote_result_id: value.remoteResultId,
    remote_result_attempt_id: value.remoteResultAttemptId,
    storage_only: value.storageOnly,
    received_at: value.receivedAt,
  }, String(value.executionId), value.pointContentSignature);
}

function isRenderSource(source: ReturnType<typeof progressiveReportedPointSources>[number]) {
  const point = source.point;
  return point.error === renderError && point.failure_disposition === "infrastructure" &&
    point.converged === false && point.unsteady === false &&
    [point.cl, point.cd, point.cm].every(n => typeof n === "number" && Number.isFinite(n)) &&
    (point.fidelity == null || point.fidelity === "rans") &&
    record(point.steady_history) && Object.keys(point.steady_history).length > 0 &&
    [point.force_history, point.frame_track, point.urans_cycle_certificate, point.aperiodic_mean_certificate,
      point.no_shedding_certificate, point.rans_hold_certificate].every(value => value == null) &&
    (point.evidence_artifacts === undefined || (Array.isArray(point.evidence_artifacts) && !point.evidence_artifacts.length)) &&
    [point.images, point.mean_images, point.video].every(media =>
      media == null || (record(media) && !Object.keys(media).length));
}

// ingest.ts appends this exact local annotation outside the signed payload
// when ensureIngestCell finds another owner. Never infer ownership from text.
const releasedWarning = "released-cell failure quarantined: cell was failed under another job at ingest; canonical row not changed";
const releasedOwnerVersion = sql`concat_ws('/',other.id,other.xmin,other.ctid,prior.xmin,prior.ctid)`;

async function pinReleasedRenderOwner(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  attempt: typeof resultAttempts.$inferSelect,
  proof: LocalFailedReceiptProof,
) {
  const { scope } = envelope;
  const unit = scope.units.find(item => item.token === proof.attemptToken);
  if (!unit || scope.stage !== 2 || scope.continuation || envelope.request.continue_from ||
    attempt.methodKey !== "openfoam.rans" || attempt.stalled !== true) return null;
  const [owner] = await db.execute(sql`SELECT other.id,other.request_payload->>'syncPromiseId' AS promise,
      other.request_payload->'remoteProgressiveExecution' AS assignment,prior.assignment_signature,
      ${releasedOwnerVersion} AS version
    FROM results cell JOIN sim_jobs other ON other.id=cell.sim_job_id
    JOIN progressive_worker_submission_intents prior ON prior.sim_job_id=other.id
    WHERE cell.id=${attempt.resultId}::uuid AND cell.xmin::text||'/'||cell.ctid::text=${proof.cellVersion}
      AND cell.status='failed' AND cell.source='queued' AND cell.regime='rans'
      AND cell.converged IS FALSE AND cell.unsteady IS FALSE AND cell.bc_id=${attempt.bcId}::uuid
      AND other.id<>${scope.executionId}::uuid AND other.engine_job_id=other.id::text
      AND cell.engine_job_id=other.engine_job_id AND other.status='cancelled' AND other.engine_state='failed'
      AND other."ingestedAt" IS NOT NULL AND other.airfoil_id=cell.airfoil_id
      AND other.simulation_preset_revision_id=cell.simulation_preset_revision_id AND other.bc_ids ? cell.bc_id::text
      AND other.request_payload->'engineRequest'=other.request_payload#>'{remoteProgressiveExecution,request}'`);
  if (!owner || typeof owner.version !== "string" || owner.promise === envelope.promiseId) return null;
  const previous = verifyProgressiveRemoteExecution(owner.assignment, {
    executionId: String(owner.id), solverId: envelope.solverId, promiseId: String(owner.promise),
    contentSignature: String(owner.assignment_signature),
  }).scope;
  if (previous.epochId !== scope.epochId || previous.generationId !== scope.generationId ||
    previous.stage !== scope.stage || previous.targetId !== scope.targetId || previous.recipeId !== scope.recipeId ||
    !previous.units.some(item => item.unitId === unit.unitId && item.alpha === unit.alpha && item.token !== unit.token))
    return null;
  return owner.version;
}

function localOrdinaryReceiptProof(
  row: Row,
  receipt: Receipt,
  attempt: typeof resultAttempts.$inferSelect,
  expectedToken: string | undefined,
  execution: string,
  payloadHash: string | undefined,
): LocalFailedReceiptProof | null {
  // Progressive paid-time/lease rows belong to the hub. This side binds the
  // complete local payload to the signed source; the joint hash checks the hub.
  const activeSeconds = record(attempt.evidencePayload) ? attempt.evidencePayload.solver_active_seconds : null;
  if (
    receipt.storageOnly !== false ||
    attempt.resultId !== receipt.remoteResultId || attempt.id !== receipt.remoteResultAttemptId ||
    attempt.simJobId !== execution ||
    attempt.engineJobId !== execution || attempt.status !== "failed" ||
    attempt.validForPolar !== false || attempt.source !== "queued" || attempt.regime !== "rans" ||
    attempt.converged !== false || attempt.unsteady !== false ||
    attempt.evidenceArchiveId !== null || attempt.evidenceStorageEventId !== null ||
    expectedToken === undefined || payloadHash === undefined ||
    typeof activeSeconds !== "number" || !Number.isFinite(activeSeconds) || activeSeconds < 0 ||
    row.cell_id !== attempt.resultId || row.cell_airfoil_id !== attempt.airfoilId ||
    row.cell_revision_id !== attempt.simulationPresetRevisionId || row.cell_aoa_deg == null ||
    Number(row.cell_aoa_deg) !== Number(attempt.aoaDeg) ||
    typeof row.cell_version !== "string" || row.cell_version.length === 0 ||
    !["pending", "failed"].includes(String(row.result_status)) ||
    row.selected !== false || row.accepted !== false
  ) return null;
  return {
    pointContentSignature: receipt.pointContentSignature,
    attemptToken: expectedToken,
    evidenceSignature: payloadHash,
    solverActiveSeconds: activeSeconds,
    receivedAt: receipt.receivedAt,
    cellVersion: row.cell_version,
  };
}

/** Bound the existing diagnostic reader before entering this operator lane. */
export async function terminalRenderReceiptBounds(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport,
  kind: FailedReceiptKind = "rejected-render-receipts",
) {
  const continuation = kind === "failed-continuation-receipts";
  if (envelope.scope.executionId !== execution || !Number.isSafeInteger(terminal.sequence) ||
    terminal.sequence < 1 || terminal.sequence > maxHeaders || !envelope.scope.units.length ||
    envelope.scope.units.length > maxPositions ||
    new Set(envelope.scope.units.map(unit => unit.alpha)).size !== envelope.scope.units.length ||
    continuation && progressiveFailedContinuationCase(envelope) === undefined) return false;
  const [counts] = await db.execute(sql`SELECT
    (SELECT count(*) FROM (SELECT 1 FROM progressive_worker_hub_receipts
      WHERE sim_job_id=${execution}::uuid LIMIT ${maxPositions + 1}) h) AS receipts,
    (SELECT count(*) FROM (SELECT 1 FROM result_attempts
      WHERE sim_job_id=${execution}::uuid LIMIT ${maxPositions + 1}) a) AS attempts,
    (SELECT count(*) FROM (SELECT 1 FROM progressive_worker_reports
      WHERE sim_job_id=${execution}::uuid LIMIT ${maxHeaders + 1}) r) AS reports`);
  return Boolean(counts && Number(counts.receipts) > 0 && Number(counts.receipts) <= maxPositions &&
    (!continuation || Number(counts.receipts) === 1) && Number(counts.attempts) === Number(counts.receipts) &&
    Number(counts.reports) === (continuation ? 1 : terminal.sequence));
}

/** Additional scheduling proof only. No archive, acceptance or cleanup receipt
 * is created, and every original, including steady_history, stays untouched. */
export async function readTerminalRenderReceipts(
  db: DB,
  execution: string,
  envelope: ProgressiveRemoteExecutionEnvelope,
  terminal: DiagnosticTerminalReport,
  promiseId: string,
  diagnostics: TerminalDiagnostics,
  preparedOriginals: ReadonlyMap<number, OriginalReport> = new Map(),
  kind: FailedReceiptKind = "rejected-render-receipts",
): Promise<TerminalRenderReceipts | null> {
  const continuation = kind === "failed-continuation-receipts";
  if (envelope.promiseId !== promiseId || envelope.scope.executionId !== execution ||
    !Number.isSafeInteger(terminal.sequence) || terminal.sequence < 1 || terminal.sequence > maxHeaders ||
    !envelope.scope.units.length || envelope.scope.units.length > maxPositions ||
    new Set(envelope.scope.units.map(unit => unit.alpha)).size !== envelope.scope.units.length ||
    continuation && (progressiveFailedContinuationCase(envelope) === undefined || diagnostics.pins.length !== 0 || diagnostics.signature !== null))
    return null;
  // Metadata is bounded separately from original scientific bodies. Empty
  // pre-source reports are authenticated in full here without reading a cold
  // result or consuming the original-payload budget (GOE369 starts at seq 18).
  const headers = await db.execute(sql`SELECT r.sequence,r.content_signature,r.assignment_signature,
    ${reportVersion} AS version,e.content_signature AS staged_signature,${stagedVersion} AS staged_version,
    r.archive_bundle_id,r.result_payload_hash,r.acknowledged_at,r.stopped_engine_job_id,
    CASE WHEN r.archive_bundle_id IS NULL AND r.result_payload_hash IS NULL AND
      (r.report->'result'='null'::jsonb OR r.report#>'{result,polars}'='[]'::jsonb) THEN r.report END AS empty_report,
    ${reportAssociations} AS associations
    FROM progressive_worker_reports r LEFT JOIN progressive_worker_evidence_receipts e
      ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
    WHERE r.sim_job_id=${execution}::uuid ORDER BY r.sequence LIMIT ${maxHeaders + 1}`);
  if (headers.length !== (continuation ? 1 : terminal.sequence)) return null;
  const firstIndexedSource = headers.findIndex(header => Array.isArray(header.associations) && header.associations.length > 0);
  if (firstIndexedSource < 0 || headers.length - firstIndexedSource > maxOriginals) return null;
  const rows = await db.select({ attempt: resultAttempts,
    version: sql<string>`${resultAttempts}.xmin::text||'/'||${resultAttempts}.ctid::text`,
  }).from(resultAttempts)
    .where(eq(resultAttempts.simJobId, execution)).limit(maxPositions + 1);
  const receipts = await db.execute(sql`SELECT h.sequence,h.point_content_signature,h.result_attempt_id,h.receipt,
      ${receiptVersion} AS receipt_version,${attemptVersion} AS version,${rejectedFor(kind)} AS rejected,
      cell.id AS cell_id,cell.airfoil_id AS cell_airfoil_id,
      cell.simulation_preset_revision_id AS cell_revision_id,cell.aoa_deg AS cell_aoa_deg,
      cell.xmin::text||'/'||cell.ctid::text AS cell_version,
      cell.status AS result_status,
      (cell.current_result_attempt_id IS NOT NULL OR cell.current_result_interpretation_id IS NOT NULL OR
        cell.current_canonical_selection_id IS NOT NULL OR EXISTS(SELECT FROM result_canonical_selections selection
          WHERE selection.result_id=a.result_id OR selection.result_attempt_id=a.id)) AS selected,
      (EXISTS(SELECT FROM result_classifications classification WHERE classification.state IN ('accepted','needs_urans') AND
        (classification.result_attempt_id=a.id OR classification.result_id=a.result_id AND classification.result_attempt_id IS NULL))
        OR EXISTS(SELECT FROM result_interpretations interpretation
          WHERE interpretation.result_attempt_id=a.id AND interpretation.state='accepted')) AS accepted
    FROM progressive_worker_hub_receipts h
    JOIN result_attempts a ON a.id=h.result_attempt_id
    LEFT JOIN results cell ON cell.id=a.result_id
    WHERE h.sim_job_id=${execution}::uuid
    ORDER BY h.point_content_signature COLLATE "C" LIMIT ${maxPositions + 1}`);
  if (!rows.length || rows.length > maxPositions || receipts.length !== rows.length || continuation && rows.length !== 1) return null;
  const attempts = new Map(rows.map(row => [row.attempt.id, row.attempt]));
  const versions = new Map(rows.map(row => [row.attempt.id, row.version]));
  const payloadHashes = new Map(rows.map(row => [row.attempt.id, analysisContentHash(row.attempt.evidencePayload)]));
  const known = new Set<string>();
  const byAngle = new Map<number, string>();
  const raw = new Map<string, Receipt>();
  const pins: RenderPin[] = [];
  const reports: ReportPin[] = [];
  const bodies = new Map<number, string>();
  const receiptIdentities = new Set<string>();
  const attemptIds = new Set<string>();
  const ordinaryProofs: ProgressiveFailedReceiptProof[] = [];
  for (const row of receipts) {
    if (attemptIds.has(String(row.result_attempt_id)) || versions.get(String(row.result_attempt_id)) !== row.version) return null;
    attemptIds.add(String(row.result_attempt_id));
    if (record(row.receipt) && row.receipt.kind === "retained-progressive-diagnostic") {
      if (continuation) return null;
      if (!diagnostics.pins.some(pin => pin.point === row.point_content_signature &&
        pin.attempt === row.result_attempt_id && pin.sequence === Number(row.sequence) &&
        analysisContentHash(pin.receipt) === analysisContentHash(row.receipt))) return null;
      continue;
    }
    const receipt = normalizedReceipt(row.receipt);
    const attempt = attempts.get(String(row.result_attempt_id));
    if (!receipt || !attempt || row.rejected !== true ||
      receipt.executionId !== execution || receipt.pointContentSignature !== row.point_content_signature ||
      receipt.remoteResultId !== attempt.resultId || receipt.remoteResultAttemptId !== attempt.id ||
      Number(row.sequence) < receipt.sequence || Number(row.sequence) > terminal.sequence ||
      continuation && (Number(row.sequence) !== terminal.sequence || receipt.sequence !== terminal.sequence) ||
      raw.has(receipt.pointContentSignature)) return null;
    let ordinaryProof: LocalFailedReceiptProof | undefined;
    if (receipt.storageOnly === false) {
      const expectedToken = envelope.scope.units.find(unit =>
        unit.alpha === Number(attempt.aoaDeg))?.token;
      const proof = localOrdinaryReceiptProof(row, receipt, attempt, expectedToken, execution, payloadHashes.get(attempt.id));
      if (!proof) return null;
      ordinaryProof = proof;
      ordinaryProofs.push({
        pointContentSignature: proof.pointContentSignature,
        attemptToken: proof.attemptToken,
        evidenceSignature: proof.evidenceSignature,
        solverActiveSeconds: proof.solverActiveSeconds,
        receivedAt: proof.receivedAt,
      });
    }
    for (const key of ["resultId", "resultAttemptId", "remoteResultId", "remoteResultAttemptId"] as const) {
      const identity = `${key}:${receipt[key]}`;
      if (receiptIdentities.has(identity)) return null;
      receiptIdentities.add(identity);
    }
    raw.set(receipt.pointContentSignature, receipt);
    pins.push({ point: receipt.pointContentSignature, attempt: attempt.id, result: receipt.remoteResultId,
      sequence: Number(row.sequence), receipt: row.receipt as Row, version: String(row.version),
      receiptVersion: String(row.receipt_version), ...(ordinaryProof ? { proof: ordinaryProof } : {}) });
  }
  if (!raw.size) return null;
  let ordinaryOwner: OrdinaryReceiptOwner | undefined;
  if (ordinaryProofs.length) {
    const [owner] = await db.execute(sql`SELECT job.xmin::text||'/'||job.ctid::text AS job_version,
        promise.xmin::text||'/'||promise.ctid::text AS promise_version,
        solver.xmin::text||'/'||solver.ctid::text AS solver_version
      FROM sim_jobs job JOIN sync_sweep_promises promise ON promise.id=${promiseId}::uuid
      JOIN registered_remote_solvers solver ON solver.id=promise.registered_solver_id
      WHERE job.id=${execution}::uuid AND job.engine_job_id=${execution}
        AND solver.id=${envelope.solverId}::uuid AND solver.revoked_at IS NULL AND promise.status='active'
        AND promise.request_payload->>'progressiveExecutionId'=${execution}
        AND job.request_payload->>'syncPromiseId'=promise.id::text
        AND job.request_payload->'remoteProgressiveExecution'=${JSON.stringify(envelope)}::jsonb
        AND job.request_payload->'engineRequest'=${JSON.stringify(envelope.request)}::jsonb`);
    if (!owner || typeof owner.job_version !== "string" || typeof owner.promise_version !== "string" ||
      typeof owner.solver_version !== "string") return null;
    ordinaryOwner = { jobVersion: owner.job_version, promiseVersion: owner.promise_version,
      solverVersion: owner.solver_version, envelope };
  }
  let firstSource: ProgressiveRemoteReport | null = null;
  let previous: ProgressiveRemoteReport | null = null;
  let originals = 0;
  const validated: ProgressiveRemoteReport[] = [];
  for (const [index, header] of headers.entries()) {
    const sequence = continuation ? terminal.sequence : index + 1;
    if (Number(header.sequence) !== sequence || header.assignment_signature !== envelope.contentSignature ||
      header.archive_bundle_id != null || header.acknowledged_at == null ||
      !Array.isArray(header.associations) || header.associations.length > maxPositions ||
      (header.staged_signature != null && header.staged_signature !== header.content_signature)) return null;
    let original = header.empty_report;
    if (original == null) {
      if (++originals > maxOriginals) return null;
      const cached = preparedOriginals.get(sequence);
      const stored = cached ?? (await db.execute(sql`SELECT resolve_progressive_report(r.report,r.result_payload_hash) AS original,
          (CASE WHEN r.result_payload_hash IS NULL THEN r.report->'result' ELSE payload.result END)::text AS body,
          ${reportVersion} AS version
        FROM progressive_worker_reports r LEFT JOIN progressive_report_result_payloads payload ON payload.content_hash=r.result_payload_hash
        WHERE r.sim_job_id=${execution}::uuid AND r.sequence=${sequence} AND r.archive_bundle_id IS NULL`))[0];
      if (!stored || stored.version !== header.version || typeof stored.body !== "string") return null;
      original = stored.original;
      bodies.set(sequence, stored.body);
    }
    let value: ReturnType<typeof validateProgressiveRemoteReport>;
    try {
      value = validateProgressiveRemoteReport(original, envelope);
      if (value.contentSignature !== header.content_signature || value.report.sequence !== sequence) return null;
      validateProgressiveRemoteReportOrder(value.report, previous);
    } catch { return null; }
    const report = value.report;
    const sources = report.result ? progressiveReportedPointSources(report.result) : [];
    const occurrences = report.result?.polars.reduce((count, polar) => count + polar.points.length + (polar.attempts?.length ?? 0), 0) ?? 0;
    const associations = header.associations as Association[];
    if (occurrences !== sources.length || sources.length !== associations.length || sources.length > maxPositions ||
      (sources.length > 0 && header.staged_version == null) ||
      (report.result === null && (associations.length || header.staged_version != null || header.result_payload_hash != null))) return null;
    if (known.size && report.result === null &&
      !isIntermediateRenderHeartbeat(report, previous, known.size, terminal.sequence)) return null;
    if (report.result && [...known].some(point => !sources.some(source => source.contentSignature === point))) return null;
    const present = new Set<string>();
    for (const source of sources) {
      const point = source.contentSignature;
      const link = associations.filter(link => link.point === point);
      if (link.length !== 1 || present.has(point)) return null;
      present.add(point);
      const row = receipts.find(receipt => receipt.point_content_signature === point && receipt.result_attempt_id === link[0]!.attempt);
      const attempt = attempts.get(link[0]!.attempt);
      if (!row || !attempt || !envelope.scope.units.some(unit => unit.alpha === source.point.aoa_deg) ||
        (byAngle.has(source.point.aoa_deg) && byAngle.get(source.point.aoa_deg) !== point)) return null;
      known.add(point);
      byAngle.set(source.point.aoa_deg, point);
      if (raw.has(point)) {
        if (!continuation && !isRenderSource(source)) return null;
        try {
          const projection = progressiveRemotePointProjection({ ...source, envelope, report });
          if (projection.regime !== "rans" || projection.status !== "failed" || projection.converged !== false) return null;
          if (continuation && !isProgressiveFailedContinuationSource({ ...source, envelope, report }, projection)) return null;
          // Reconstruct only the worker column for an ordinary failed render.
          // The complete signed payload and all other fields still compare exactly.
          const warnings = projection.qualityWarnings;
          if (!continuation && warnings?.length && attempt.qualityWarnings?.length === warnings.length + 1 &&
            attempt.qualityWarnings.at(-1) === releasedWarning) {
            const proof = pins.find(pin => pin.point === point)?.proof;
            if (!proof || warnings.some(warning => warning.startsWith("released-cell failure quarantined")) ||
              analysisContentHash(warnings) !== analysisContentHash(source.point.quality_warnings ?? null)) return null;
            const owner = proof.releasedOwnerVersion ?? await pinReleasedRenderOwner(db, envelope, attempt, proof);
            if (!owner) return null;
            proof.releasedOwnerVersion = owner;
            assertProgressivePointMatchesAttempt(attempt, { ...projection, qualityWarnings: [...warnings, releasedWarning] },
              payloadHashes.get(attempt.id));
          } else assertProgressivePointMatchesAttempt(attempt, projection, payloadHashes.get(attempt.id));
        } catch { return null; }
      } else if (!diagnostics.pins.some(pin => pin.point === point && pin.attempt === attempt.id &&
        pin.reports.some(report => report.sequence === sequence && report.signature === value.contentSignature))) return null;
    }
    if (sources.length) {
      firstSource ??= report;
    }
    if (firstSource && (report.status.total_cases !== firstSource.status.total_cases ||
      (report.status.started_at ?? null) !== (firstSource.status.started_at ?? null) ||
      (report.status.task_id ?? null) !== (firstSource.status.task_id ?? null) ||
      analysisContentHash(report.status.engine ?? null) !== analysisContentHash(firstSource.status.engine ?? null) ||
      (report.result !== null && analysisContentHash(report.result.engine ?? null) !== analysisContentHash(firstSource.result?.engine ?? null)))) return null;
    validated.push(report);
    reports.push({ sequence, signature: value.contentSignature, version: String(header.version),
      stagedVersion: header.staged_version == null ? null : String(header.staged_version), associations });
    previous = report;
  }
  const final = validated.at(-1)!;
  if (!firstSource || known.size !== receipts.length || byAngle.size !== envelope.scope.units.length ||
    final.status.state !== "failed" || final.result?.state !== "failed" ||
    final.status.active_solver != null || Boolean(final.status.active_pids?.length) ||
    final.status.solver_budget_progress?.cases.some(item => item.solver_running) ||
    final.status.completed_cases !== final.status.total_cases || !isFinalProgressiveRemoteReport(final) ||
    final.stopProof?.fence !== "terminal_result" || headers.at(-1)!.stopped_engine_job_id !== execution ||
    reports.at(-1)!.signature !== terminal.signature || analysisContentHash(final.stopProof) !== terminal.stopSignature ||
    progressiveReportedPointSources(final.result).length !== known.size) return null;
  for (const report of validated.slice(0, -1)) {
    // Match complete-diagnostic maintenance's narrowly proved adjacent failed
    // observation. It is never a substitute for the actual terminal stop.
    const adjacent = report.sequence === terminal.sequence - 1 && report.status.state === "failed" &&
      report.result?.state === "failed" && report.status.active_solver == null && !report.status.active_pids?.length &&
      !report.status.solver_budget_progress?.cases.some(item => item.solver_running) &&
      analysisContentHash(report.status) === analysisContentHash(final.status) &&
      analysisContentHash(report.result) === analysisContentHash(final.result);
    const emptyBeforeSource = report.sequence < firstSource.sequence && report.status.state === "pending";
    if (report.stopProof !== null || headers[report.sequence - 1]!.stopped_engine_job_id != null ||
      (report.status.state !== "running" && !adjacent && !emptyBeforeSource)) return null;
  }
  for (const pin of pins) {
    for (const sequence of [raw.get(pin.point)!.sequence, pin.sequence]) {
      if (!reports.find(report => report.sequence === sequence)?.associations.some(link => link.point === pin.point && link.attempt === pin.attempt)) return null;
    }
  }
  const normalized = [...raw.values()].sort((a, b) => a.pointContentSignature < b.pointContentSignature ? -1 : 1);
  return { kind, execution, assignmentSignature: envelope.contentSignature, pins, reports, bodies,
    ...(ordinaryOwner ? { ordinaryOwner } : {}),
    signature: analysisContentHash({ version: 1, kind, executionId: execution,
      promiseId, solverId: envelope.solverId, assignmentSignature: envelope.contentSignature, sequence: terminal.sequence,
      reportSignature: terminal.signature, stopProofSignature: terminal.stopSignature,
      ...(continuation ? { continuation: envelope.scope.continuation } : {}), receipts: normalized,
      ...progressiveFailedReceiptHashExtras(ordinaryProofs) }) };
}

function ordinaryReceiptOwnerUnchanged(owner: OrdinaryReceiptOwner | undefined) {
  if (!owner) return sql`false`;
  const { envelope } = owner;
  return sql`EXISTS(SELECT FROM sim_jobs job
    JOIN sync_sweep_promises promise ON promise.id=${envelope.promiseId}::uuid
    JOIN registered_remote_solvers solver ON solver.id=promise.registered_solver_id
    WHERE job.id=${envelope.scope.executionId}::uuid AND job.engine_job_id=${envelope.scope.executionId}
      AND job.xmin::text||'/'||job.ctid::text=${owner.jobVersion}
      AND promise.xmin::text||'/'||promise.ctid::text=${owner.promiseVersion}
      AND solver.xmin::text||'/'||solver.ctid::text=${owner.solverVersion}
      AND solver.id=${envelope.solverId}::uuid AND solver.revoked_at IS NULL AND promise.status='active'
      AND promise.request_payload->>'progressiveExecutionId'=${envelope.scope.executionId}
      AND job.request_payload->>'syncPromiseId'=promise.id::text
      AND job.request_payload->'remoteProgressiveExecution'=${JSON.stringify(envelope)}::jsonb
      AND job.request_payload->'engineRequest'=${JSON.stringify(envelope.request)}::jsonb)`;
}

/** Correlated with h in the unchanged missing-archive obligation. Application
 * digests are checked above; xmin AND ctid preserve that exact payload here. */
export function provenTerminalRenderReceipt(verified: TerminalRenderReceipts | null) {
  if (!verified) return sql`false`;
  return sql`EXISTS(SELECT FROM jsonb_to_recordset(${JSON.stringify(verified.pins)}::jsonb)
      proof(point text,attempt uuid,result uuid,sequence bigint,receipt jsonb,version text,"receiptVersion" text,proof jsonb)
    JOIN result_attempts a ON a.id=proof.attempt
    WHERE h.sim_job_id=${verified.execution}::uuid AND h.point_content_signature=proof.point
      AND h.result_attempt_id=proof.attempt AND h.sequence=proof.sequence AND h.receipt=proof.receipt
      AND ${receiptVersion}=proof."receiptVersion" AND ${attemptVersion}=proof.version
      AND a.result_id=proof.result AND a.sim_job_id=h.sim_job_id AND a.engine_job_id=h.sim_job_id::text
      AND ${rejectedFor(verified.kind)}
      AND (
        (proof.proof IS NULL AND h.receipt->'storageOnly'='true'::jsonb)
        OR (proof.proof IS NOT NULL AND h.receipt->'storageOnly'='false'::jsonb
          AND ${ordinaryReceiptOwnerUnchanged(verified.ordinaryOwner)} AND EXISTS(
          SELECT FROM results cell JOIN sim_jobs job ON job.id=a.sim_job_id
          CROSS JOIN LATERAL jsonb_to_recordset(${JSON.stringify(verified.ordinaryOwner?.envelope.scope.units ?? [])}::jsonb)
            unit(token uuid,alpha double precision)
          WHERE cell.id=a.result_id
            AND cell.xmin::text||'/'||cell.ctid::text=proof.proof->>'cellVersion'
            AND (NOT (proof.proof ? 'releasedOwnerVersion') OR EXISTS(
              SELECT FROM sim_jobs other JOIN progressive_worker_submission_intents prior ON prior.sim_job_id=other.id
              WHERE other.id=cell.sim_job_id AND ${releasedOwnerVersion}=proof.proof->>'releasedOwnerVersion'))
            AND cell.airfoil_id=a.airfoil_id AND cell.simulation_preset_revision_id=a.simulation_preset_revision_id
            AND cell.aoa_deg=a.aoa_deg
            AND unit.token=(proof.proof->>'attemptToken')::uuid AND unit.alpha=a.aoa_deg
            AND a.evidence_payload->'solver_active_seconds'=proof.proof->'solverActiveSeconds'
            AND h.receipt->>'receivedAt'=proof.proof->>'receivedAt'
            AND h.receipt->>'remoteResultId'=a.result_id::text AND h.receipt->>'remoteResultAttemptId'=a.id::text
            AND cell.status IN ('pending','failed')
            AND cell.current_result_attempt_id IS NULL AND cell.current_result_interpretation_id IS NULL
            AND cell.current_canonical_selection_id IS NULL
            AND NOT EXISTS(SELECT FROM result_canonical_selections selection
              WHERE selection.result_id=a.result_id OR selection.result_attempt_id=a.id)
            AND NOT EXISTS(SELECT FROM result_classifications classification
              WHERE (classification.result_attempt_id=a.id OR
                classification.result_id=a.result_id AND classification.result_attempt_id IS NULL)
                AND classification.state IN ('accepted','needs_urans'))
            AND NOT EXISTS(SELECT FROM result_interpretations interpretation
              WHERE interpretation.result_attempt_id=a.id AND interpretation.state='accepted')
          )
        )
      )
    )`;
}

/** Only row identities and bounded metadata are rechecked under worker locks.
 * Full report/history hashing and all remote I/O happen in the preflight. */
export function terminalRenderReceiptsUnchanged(verified: TerminalRenderReceipts | null) {
  if (!verified) return sql`true`;
  const execution = verified.execution;
  return sql`(SELECT count(*) FROM (SELECT 1 FROM progressive_worker_reports r
      WHERE r.sim_job_id=${execution}::uuid LIMIT ${maxHeaders + 1}) bounded_reports)=${verified.reports.length}
    AND NOT EXISTS(SELECT FROM jsonb_to_recordset(${JSON.stringify(verified.reports)}::jsonb)
      proof(sequence bigint,signature text,version text,"stagedVersion" text,associations jsonb)
      WHERE NOT EXISTS(SELECT FROM progressive_worker_reports r
        LEFT JOIN progressive_worker_evidence_receipts e ON (e.sim_job_id,e.sequence)=(r.sim_job_id,r.sequence)
        WHERE r.sim_job_id=${execution}::uuid AND r.sequence=proof.sequence AND ${reportVersion}=proof.version
          AND r.content_signature=proof.signature AND r.assignment_signature=${verified.assignmentSignature}
          AND r.archive_bundle_id IS NULL AND r.acknowledged_at IS NOT NULL
          AND (${stagedVersion}) IS NOT DISTINCT FROM proof."stagedVersion"
          AND (e.content_signature IS NULL OR e.content_signature=proof.signature)
          AND ${reportAssociations}=proof.associations))
    AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=${execution}::uuid
      AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.id))
    AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${execution}::uuid
      AND h.receipt->>'kind'='retained-progressive-attempt' AND NOT ${provenTerminalRenderReceipt(verified)})
    AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=${execution}::uuid)
    AND NOT EXISTS(SELECT FROM results result WHERE result.sim_job_id=${execution}::uuid AND result.status='done')
    AND NOT EXISTS(SELECT FROM result_classifications c JOIN result_attempts a
      ON c.result_attempt_id=a.id OR (c.result_id=a.result_id AND c.result_attempt_id IS NULL)
      WHERE a.sim_job_id=${execution}::uuid AND c.state IN ('accepted','needs_urans'))
    AND NOT EXISTS(SELECT FROM result_interpretations interpretation JOIN result_attempts a ON a.id=interpretation.result_attempt_id
      WHERE a.sim_job_id=${execution}::uuid AND interpretation.state='accepted')
    AND NOT EXISTS(SELECT FROM solver_evidence_artifacts art WHERE art.sim_job_id=${execution}::uuid OR art.engine_job_id=${execution})
    AND NOT EXISTS(SELECT FROM result_media media JOIN result_attempts a ON a.id=media.result_attempt_id WHERE a.sim_job_id=${execution}::uuid)
    AND NOT EXISTS(SELECT FROM result_media media JOIN results result ON result.id=media.result_id
      WHERE result.sim_job_id=${execution}::uuid OR result.engine_job_id=${execution})
    AND NOT EXISTS(SELECT FROM result_media_repairs repair JOIN result_attempts a ON a.id=repair.result_attempt_id WHERE a.sim_job_id=${execution}::uuid)
    AND NOT EXISTS(SELECT FROM force_history force JOIN result_attempts a ON a.id=force.result_attempt_id WHERE a.sim_job_id=${execution}::uuid)
    AND NOT EXISTS(SELECT FROM force_history force JOIN results result ON result.id=force.result_id
      WHERE result.sim_job_id=${execution}::uuid OR result.engine_job_id=${execution})
    AND ${verified.kind === "failed-continuation-receipts" ? sql`${failedContinuationCustodyUnchanged(execution)}
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims claim WHERE claim.sim_job_id=${execution}::uuid)` : sql`true`}`;
}
