import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { archivedAttemptApplicationSha256Sql } from "./attempt-receipt-source";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import {
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "./progressive-remote-execution";
import {
  isFinalProgressiveRemoteReport,
  progressiveReportedPointSources,
  validateProgressiveRemoteReportOrder,
  validateStoredProgressiveReport,
  type ProgressiveRemoteReport,
} from "./progressive-remote-report";
import {
  readProgressiveReport,
  recheckRemoteReportMember,
  verifiedProgressiveReportMember,
  withProgressiveReportReadSignal,
} from "./progressive-report-reader";
import { progressiveRemoteReportInventory } from "./progressive-remote-inventory";
import { withPreparedProgressiveRemoteEvidenceReports } from "./progressive-remote-evidence";
import {
  assertProgressiveRemoteEvidenceAttempt,
  prepareProgressiveRemoteReceiptReplay,
  storedProgressivePointReceipt,
  type ProgressiveRemoteEvidenceDelivery,
} from "./progressive-remote-evidence-receipts";
import {
  progressiveRemotePointProjection,
  assertProgressiveRemotePhysicalCase,
} from "./progressive-remote-point-projection";
import {
  progressiveReportedDiagnosticFailureKind,
  progressiveRetentionReader,
} from "./progressive-remote-retention";

const MAX_POSITIONS = 8;
const MAX_HEADERS = 128;
const MAX_BODIES = 64;
const SHA = /^[a-f0-9]{64}$/;
const RENDER_ERROR =
  "ValueError: z array must not contain non-finite values within the triangulation";
type Row = Record<string, unknown>;
type Source = ReturnType<typeof progressiveReportedPointSources>[number];
type PointReceipt = ReturnType<typeof storedProgressivePointReceipt>;

/** Additional authenticated state carried only by the ordinary failed-attempt
 * proof. Storage-only signatures retain their established hash shape. */
export interface ProgressiveFailedReceiptProof {
  pointContentSignature: string;
  attemptToken: string;
  evidenceSignature: string;
  solverActiveSeconds: number;
  receivedAt: string;
}

export function progressiveFailedReceiptHashExtras(
  proofs: readonly ProgressiveFailedReceiptProof[],
) {
  const ordinaryProofs = [...proofs].sort((left, right) =>
    left.pointContentSignature < right.pointContentSignature ? -1 :
      left.pointContentSignature > right.pointContentSignature ? 1 : 0);
  return ordinaryProofs.length ? { ordinaryProofs } : {};
}

interface FailedRenderHead {
  envelope: ProgressiveRemoteExecutionEnvelope;
  sequence: number;
  reportSignature: string;
  stopProofSignature: string;
  diagnosticReceiptSetSignature?: string;
}

export type FailedReceiptKind = "rejected-render-receipts" | "failed-continuation-receipts";

// A signed running observation may omit the result between cumulative
// snapshots. It cannot change execution identity, advance the completed
// count, replace a snapshot or stand in for the final stopped report.
export function isIntermediateRenderHeartbeat(
  report: ProgressiveRemoteReport,
  previous: ProgressiveRemoteReport | null,
  points: number,
  terminalSequence: number,
) {
  return previous !== null && previous.sequence + 1 === report.sequence && report.sequence < terminalSequence &&
    previous.status.state === "running" && previous.stopProof === null &&
    report.result === null && report.stopProof === null && report.status.state === "running" &&
    points > 0 && report.status.completed_cases === points && previous.status.completed_cases === points &&
    report.status.total_cases === previous.status.total_cases &&
    (report.status.started_at ?? null) === (previous.status.started_at ?? null) &&
    (report.status.task_id ?? null) === (previous.status.task_id ?? null) &&
    analysisContentHash(report.status.engine ?? null) === analysisContentHash(previous.status.engine ?? null);
}

/** Identity of the reviewed one-angle startup failure, not checkpoint usability
 * or proof that the requested transient ran. The predecessor may be remote. */
export function progressiveFailedContinuationCase(envelope: ProgressiveRemoteExecutionEnvelope): string | undefined {
  const { request, scope } = envelope;
  const continuation = scope.continuation;
  const unit = scope.units[0];
  const source = request.continue_from;
  const cases = [
    [0.1, 90, "c0p1_u90"], [0.05, 90, "c0p05_u90"],
    [0.5, 90, "c0p5_u90"], [0.5, 30, "c0p5_u30"],
  ] as const;
  const base = cases.find(([chord, speed]) => request.chord_lengths?.length === 1 &&
    request.chord_lengths[0] === chord && request.speeds?.length === 1 && request.speeds[0] === speed)?.[2];
  if (!base || !continuation || !source || !exactKeys(source as unknown as Row, ["engine_job_id", "case_slug"]) ||
    scope.stage !== 3 || scope.units.length !== 1 || unit.alpha !== -5 || continuation.extensionId !== unit.unitId ||
    continuation.engineJobId === scope.executionId || source.engine_job_id !== continuation.engineJobId ||
    source.case_slug !== base || continuation.engineCaseSlug !== base ||
    continuation.extensionSeconds !== 43200 || request.budget_override_s !== 43200 ||
    request.corrective_tail_periods != null || request.solver?.force_transient !== true ||
    request.solver.urans_fidelity !== "full" || !("angles" in request.aoa) ||
    request.aoa.angles?.length !== 1 || request.aoa.angles[0] !== -5) return undefined;
  return `${base}_am5`;
}

/** Shared by the two independent custody verifiers. No scientific status is
 * inferred from resolving the continuation's signed context. */
export function isProgressiveFailedContinuationSource(
  source: Parameters<typeof progressiveRemotePointProjection>[0],
  projection: ReturnType<typeof progressiveRemotePointProjection>,
) {
  const { point, envelope, report, polar } = source;
  const slug = progressiveFailedContinuationCase(envelope);
  const required = ["aoa_deg", "case_slug", "cl", "cd", "cm", "cl_cd", "n_cells", "error", "fidelity", "unsteady",
    "converged", "method_key", "first_order_fallback", "images", "video", "mean_images", "engine", "solver_budget",
    "quality_warnings", "evidence_artifacts", "failure_disposition", "solver_active_seconds"];
  // PolarPoint serialization retains these unused fields as null. A populated
  // value would describe another evidence shape and still excludes this lane.
  const absent = ["cl_std", "cd_std", "cm_std", "final_residual", "iterations", "y_plus_avg", "y_plus_max", "strouhal",
    "force_history", "steady_history", "frame_track", "urans_cycle_certificate", "aperiodic_mean_certificate",
    "no_shedding_certificate", "rans_hold_certificate", "continuation_transient_subdir"];
  const raw = point as unknown as Row;
  const guard = point.solver_budget;
  const progress = report.status.solver_budget_progress;
  return slug !== undefined && required.every(key => Object.hasOwn(point, key)) &&
    Object.keys(point).every(key => required.includes(key) || absent.includes(key) || key === "mesh_recovery_version") &&
    absent.every(key => raw[key] == null) && (!Object.hasOwn(point, "mesh_recovery_version") || raw.mesh_recovery_version === 3) &&
    point.aoa_deg === -5 && point.case_slug === slug &&
    point.error === `FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${envelope.scope.executionId}/cases/${slug}/transient'` &&
    point.failure_disposition === "infrastructure" && point.method_key === "openfoam.urans" && point.fidelity === "rans" &&
    point.converged === false && point.unsteady === false && point.first_order_fallback === false && point.solver_active_seconds === 0 &&
    [point.cl, point.cd, point.cm, point.cl_cd].every(value => typeof value === "number" && Number.isFinite(value)) &&
    Number.isSafeInteger(point.n_cells) && Number(point.n_cells) > 0 && object(point.engine) &&
    Array.isArray(point.quality_warnings) && point.quality_warnings.every(value => typeof value === "string") &&
    Array.isArray(point.evidence_artifacts) && point.evidence_artifacts.length === 0 &&
    [point.images, point.video, point.mean_images].every(value => object(value) && Object.keys(value).length === 0) &&
    guard != null && exactKeys(guard, ["version", "scope", "limit_seconds", "exhausted"]) &&
    guard.version === 1 && guard.scope === "physical_case_v1" && guard.exhausted === false &&
    guard.limit_seconds === envelope.scope.units[0].activeBudgetSeconds &&
    projection.status === "failed" && projection.source === "queued" && projection.stalled === true &&
    projection.regime === "rans" && projection.fidelity === "rans" && projection.forceHistory === undefined &&
    projection.steadyHistory === null && projection.frameTrack === null &&
    report.status.state === "failed" && report.status.total_cases === 1 && report.status.completed_cases === 1 &&
    report.status.active_solver == null && !report.status.active_pids?.length &&
    (report.status.cpu_tokens_held == null || report.status.cpu_tokens_held === 0) &&
    (report.status.cpu_tokens_waiting == null || report.status.cpu_tokens_waiting === 0) &&
    report.status.solver_budget_error == null &&
    (progress == null || progress.cases.length === 1 && progress.cases.every(item => item.chord === polar.chord &&
      item.speed === polar.speed && item.aoa_deg === -5 && item.solver_active_seconds === 0 &&
      item.limit_seconds === guard.limit_seconds && item.solver_running === false)) &&
    report.result?.state === "failed" && report.result.mesh_recovery_version === 3 && report.result.polars.length === 1;
}

/** Additional absence checks for this startup-only class, reused at the hub
 * and under the worker's existing final owner locks. They grant no cleanup.
 * Polar validity belongs to result_attempts; results own canonical pointers. */
export function failedContinuationCustodyUnchanged(executionId: string) {
  return sql`NOT EXISTS(SELECT FROM sim_jobs job WHERE job.id=${executionId}::uuid
      AND (job.ingest_lease_token IS NOT NULL OR job.ingest_lease_expires_at IS NOT NULL))
    AND NOT EXISTS(SELECT FROM result_attempts attempt WHERE attempt.engine_job_id=${executionId}
      AND attempt.sim_job_id IS DISTINCT FROM ${executionId}::uuid)
    AND NOT EXISTS(SELECT FROM progressive_cfd_runtime_progress progress JOIN progressive_cfd_attempts attempt
      ON attempt.token=progress.attempt_token WHERE attempt.sim_job_id=${executionId}::uuid
        AND (progress.active_seconds<>0 OR progress.solver_running OR progress.engine_job_id<>${executionId}))
    AND NOT EXISTS(SELECT FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt
      ON attempt.token=evidence.attempt_token WHERE attempt.sim_job_id=${executionId}::uuid
        AND (evidence.solver_active_seconds<>0 OR evidence.budget_guard_exhausted))
    AND NOT EXISTS(SELECT FROM progressive_cfd_attempts owned JOIN progressive_cfd_units unit ON unit.id=owned.unit_id
      JOIN progressive_work work ON work.id=unit.work_id JOIN progressive_work other_work
        ON other_work.target_id=work.target_id AND other_work.generation_id=work.generation_id
      JOIN progressive_cfd_units other_unit ON other_unit.work_id=other_work.id AND other_unit.aoa_deg=unit.aoa_deg
      WHERE owned.sim_job_id=${executionId}::uuid AND (other_unit.lease_token IS NOT NULL
        OR other_unit.lease_owner IS NOT NULL OR other_unit.lease_until IS NOT NULL
        OR EXISTS(SELECT FROM progressive_cfd_attempts other WHERE other.unit_id=other_unit.id AND other.outcome='running')))
    AND NOT EXISTS(SELECT FROM result_attempts owned JOIN results cell ON cell.id=owned.result_id
      WHERE (owned.sim_job_id=${executionId}::uuid OR owned.engine_job_id=${executionId})
        AND (cell.current_result_attempt_id IS NOT NULL OR cell.current_result_interpretation_id IS NOT NULL
          OR cell.current_canonical_selection_id IS NOT NULL OR cell.status NOT IN ('pending','failed')))
    AND NOT EXISTS(SELECT FROM results cell WHERE (cell.sim_job_id=${executionId}::uuid OR cell.engine_job_id=${executionId})
      AND (cell.current_result_attempt_id IS NOT NULL OR cell.current_result_interpretation_id IS NOT NULL
        OR cell.current_canonical_selection_id IS NOT NULL OR cell.status NOT IN ('pending','failed')))
    AND NOT EXISTS(SELECT FROM result_attempts owned JOIN result_attempts other ON other.id<>owned.id
      AND (other.result_id=owned.result_id OR (other.airfoil_id=owned.airfoil_id AND other.bc_id=owned.bc_id
        AND other.simulation_preset_revision_id=owned.simulation_preset_revision_id AND other.aoa_deg=owned.aoa_deg))
      WHERE owned.sim_job_id=${executionId}::uuid AND (other.valid_for_polar OR other.status='done'
        OR EXISTS(SELECT FROM result_classifications c WHERE (c.result_attempt_id=other.id OR
          c.result_id=other.result_id AND c.result_attempt_id IS NULL) AND c.state IN ('accepted','needs_urans'))
        OR EXISTS(SELECT FROM result_interpretations i WHERE i.result_attempt_id=other.id AND i.state='accepted')))
    AND NOT EXISTS(SELECT FROM solver_evidence_artifacts artifact WHERE artifact.sim_job_id=${executionId}::uuid
      OR artifact.engine_job_id=${executionId} OR artifact.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid)
      OR artifact.result_id IN (SELECT result_id FROM result_attempts WHERE sim_job_id=${executionId}::uuid))
    AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads upload WHERE upload.engine_job_id=${executionId})
    AND NOT EXISTS(SELECT FROM result_attempts owned JOIN force_history history
      ON history.result_attempt_id=owned.id OR history.result_id=owned.result_id WHERE owned.sim_job_id=${executionId}::uuid)
    AND NOT EXISTS(SELECT FROM result_attempts owned JOIN result_media media
      ON media.result_attempt_id=owned.id OR media.result_id=owned.result_id WHERE owned.sim_job_id=${executionId}::uuid)
    AND NOT EXISTS(SELECT FROM result_attempts owned JOIN result_media_repairs repair
      ON repair.result_attempt_id=owned.id OR repair.result_id=owned.result_id WHERE owned.sim_job_id=${executionId}::uuid)
    AND NOT EXISTS(SELECT FROM sim_jobs job JOIN sim_jobs sibling ON sibling.id<>job.id
      AND (sibling.parent_job_id=job.id OR sibling.engine_job_id=job.id::text
        OR sibling.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=job.id::text
        OR (sibling.request_payload#>'{engineRequest,continue_from}'=job.request_payload#>'{engineRequest,continue_from}'
          AND sibling.request_payload#>'{engineRequest,aoa}'=job.request_payload#>'{engineRequest,aoa}'))
      WHERE job.id=${executionId}::uuid)`;
}

class FailedRenderProofRefused extends Error {}
function requireProof(value: unknown, message: string): asserts value {
  if (!value) throw new FailedRenderProofRefused(message);
}
function object(value: unknown): value is Row {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function exactKeys(value: Row, keys: string[]) {
  return Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

/** Ordinary failed receipts arrived under the original attempt lease. This is
 * independent of the closed-scope storage-only admission and never authorizes
 * a new receipt, archive, retry, or cleanup. */
function isOrdinaryFailedReceipt(row: Row, executionId: string, original: Row | undefined) {
  if (!original || original.attempt_version !== row.attempt_version ||
    original.archived_application_sha256 !== row.archived_application_sha256) return false;
  const activeSeconds = row.cfd_active_seconds;
  const evidenceActiveSeconds = row.evidence_solver_active_seconds;
  return row.storage_only === false && row.attempt_job_id === executionId &&
    row.engine_job_id === executionId && row.result_id != null &&
    row.status === "failed" && row.valid_for_polar === false && row.source === "queued" &&
    row.regime === "rans" && row.converged === false && row.unsteady === false &&
    row.evidence_attempt_token != null && row.evidence_attempt_token === row.cfd_token &&
    row.cfd_job_id === executionId && row.cfd_outcome === "failed" && row.cfd_finished_at != null &&
    typeof activeSeconds === "number" && Number.isFinite(activeSeconds) && activeSeconds >= 0 &&
    typeof evidenceActiveSeconds === "number" && Number.isFinite(evidenceActiveSeconds) &&
    activeSeconds === evidenceActiveSeconds && row.evidence_budget_guard_exhausted === false &&
    row.received_within_attempt_lease === true &&
    typeof row.evidence_version === "string" && row.evidence_version.length > 0 &&
    matchesOriginalAttemptDigest(original, row.evidence_signature) &&
    row.cell_id === row.result_id && row.cell_airfoil_id === row.airfoil_id &&
    row.cell_revision_id === row.simulation_preset_revision_id && row.cell_aoa_deg === row.aoa_deg &&
    typeof row.cell_version === "string" && row.cell_version.length > 0 &&
    ["pending", "failed"].includes(String(row.result_status)) && row.selected === false &&
    row.accepted === false;
}

/** Small MVCC snapshots only. No original report/attempt or object-store reads
 * occur while this transaction is open, and no scheduling/data rows are changed. */
async function readProofState(db: DB, head: FailedRenderHead, kind: FailedReceiptKind) {
  const { envelope } = head;
  const executionId = envelope.scope.executionId;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as DB;
    await tx.execute(sql`SET LOCAL statement_timeout = '3000ms'`);
    const [owner] = await tx.execute(sql`SELECT dispatch.envelope,dispatch.content_signature,
      job.request_payload,job.status,job.engine_state,job."ingestedAt" AS ingested_at,
      job.engine_job_id,job.airfoil_id,job.simulation_preset_revision_id,
      revision.snapshot,stop.proof,stop.proof_signature,stop.epoch_id,
      concat_ws(':',job.tableoid,job.xmin,job.ctid) AS job_version,
      concat_ws(':',dispatch.tableoid,dispatch.xmin,dispatch.ctid) AS dispatch_version,
      concat_ws(':',solver.tableoid,solver.xmin,solver.ctid) AS solver_version,
      concat_ws(':',promise.tableoid,promise.xmin,promise.ctid) AS promise_version,
      concat_ws(':',stop.tableoid,stop.xmin,stop.ctid) AS stop_version,
      (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp()) AS no_ingest_writer,
      (SELECT encode(sha256(string_agg(sha256(convert_to(d.receipt::text,'UTF8')),''::bytea
        ORDER BY d.point_content_signature COLLATE "C")),'hex')
        FROM (SELECT receipt,point_content_signature FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=job.id ORDER BY point_content_signature COLLATE "C"
          LIMIT ${MAX_POSITIONS + 1}) d) AS diagnostic_signature
      FROM progressive_remote_dispatches dispatch
      JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id AND solver.revoked_at IS NULL
      JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id
        AND promise.registered_solver_id=solver.id AND promise.status='cancelled'
      JOIN sim_jobs job ON job.id=dispatch.sim_job_id
      JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
      JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.id::text
      WHERE dispatch.sim_job_id=${executionId}::uuid AND dispatch.solver_id=${envelope.solverId}::uuid
        AND dispatch.promise_id=${envelope.promiseId}::uuid`);
    requireProof(owner && ["done", "failed", "cancelled"].includes(String(owner.status)) &&
      owner.engine_job_id === executionId && owner.no_ingest_writer === true,
    "Rejected render custody requires an ingested, stopped, cancelled hub execution");
    const headers = await tx.execute(sql`SELECT r.sequence,r.content_signature,r.archive_bundle_id,
      r.archived_at,r.result_payload_hash,concat_ws(':',r.tableoid,r.xmin,r.ctid) AS report_version,
      inventory.report_content_signature,inventory.inventory_signature,inventory.source_count,
      progress.content_signature AS progress_signature,
      (SELECT coalesce(jsonb_agg(to_jsonb(source) ORDER BY source.point_content_signature COLLATE "C"),'[]'::jsonb)
        FROM (SELECT point_content_signature,aoa_deg,case_slug FROM progressive_remote_report_sources
          WHERE sim_job_id=r.sim_job_id AND sequence=r.sequence
          ORDER BY point_content_signature COLLATE "C" LIMIT ${MAX_POSITIONS + 1}) source) AS sources
      FROM progressive_remote_reports r
      LEFT JOIN progressive_remote_report_inventories inventory USING(sim_job_id,sequence)
      LEFT JOIN progressive_remote_progress_receipts progress USING(sim_job_id,sequence)
      WHERE r.sim_job_id=${executionId}::uuid ORDER BY r.sequence LIMIT ${MAX_HEADERS + 1}`);
    requireProof(headers.length > 0 && headers.length <= MAX_HEADERS,
      "Rejected render report headers exceed their bounded proof");
    const units = await tx.execute(sql`SELECT attempt.token,attempt.unit_id,attempt.outcome,attempt.finished_at,
      attempt.execution_recipe_id,attempt.active_seconds,unit.aoa_deg,
      unit.lease_token,unit.lease_owner,unit.lease_until,work.generation_id,work.target_id,work.stage
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      JOIN progressive_work work ON work.id=unit.work_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token LIMIT ${MAX_POSITIONS + 1}`);
    const raw = await tx.execute(sql`SELECT receipt.*,attempt.result_id,attempt.sim_job_id AS attempt_job_id,
      attempt.engine_job_id,attempt.engine_case_slug,attempt.aoa_deg,attempt.status,attempt.regime,
      attempt.valid_for_polar,attempt.converged,attempt.source,attempt.unsteady,attempt.stalled,attempt.method_key,
      attempt.airfoil_id,attempt.simulation_preset_revision_id,
      attempt.evidence_archive_id,attempt.evidence_storage_event_id,
      ${archivedAttemptApplicationSha256Sql(sql`attempt`)} AS archived_application_sha256,
      concat_ws(':',attempt.tableoid,attempt.xmin,attempt.ctid) AS attempt_version,
      concat_ws(':',receipt.tableoid,receipt.xmin,receipt.ctid) AS receipt_version,
      result.id AS cell_id,result.airfoil_id AS cell_airfoil_id,
      result.simulation_preset_revision_id AS cell_revision_id,result.aoa_deg AS cell_aoa_deg,
      result.xmin::text||'/'||result.ctid::text AS cell_version,
      result.status AS result_status,result.current_result_attempt_id,result.current_result_interpretation_id,
      result.current_canonical_selection_id,
      (result.current_result_attempt_id IS NOT NULL OR result.current_result_interpretation_id IS NOT NULL OR
        result.current_canonical_selection_id IS NOT NULL OR EXISTS(SELECT FROM result_canonical_selections selection
          WHERE selection.result_id=attempt.result_id OR selection.result_attempt_id=attempt.id)) AS selected,
      evidence.attempt_token AS evidence_attempt_token,evidence.evidence_signature,
      evidence.solver_active_seconds AS evidence_solver_active_seconds,
      evidence.budget_guard_exhausted AS evidence_budget_guard_exhausted,
      concat_ws(':',evidence.tableoid,evidence.xmin,evidence.ctid) AS evidence_version,
      cfd.token AS cfd_token,cfd.sim_job_id AS cfd_job_id,cfd.active_seconds AS cfd_active_seconds,
      cfd.outcome AS cfd_outcome,cfd.finished_at AS cfd_finished_at,cfd.lease_until AS cfd_lease_until,
      concat_ws(':',cfd.tableoid,cfd.xmin,cfd.ctid) AS cfd_version,
      -- Keep the original microseconds; JavaScript Date would truncate them.
      (receipt.received_at<=cfd.lease_until) AS received_within_attempt_lease,
      (EXISTS(SELECT FROM result_classifications c WHERE c.state IN ('accepted','needs_urans') AND
        (c.result_attempt_id=attempt.id OR c.result_id=attempt.result_id AND c.result_attempt_id IS NULL))
        OR EXISTS(SELECT FROM result_interpretations i WHERE i.result_attempt_id=attempt.id AND i.state='accepted')) AS accepted
      FROM progressive_remote_evidence_receipts receipt
      LEFT JOIN result_attempts attempt ON attempt.id=receipt.result_attempt_id
      LEFT JOIN results result ON result.id=attempt.result_id
      LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=attempt.id
      LEFT JOIN progressive_cfd_attempts cfd ON cfd.token=evidence.attempt_token
      WHERE receipt.sim_job_id=${executionId}::uuid
      ORDER BY receipt.point_content_signature COLLATE "C" LIMIT ${MAX_POSITIONS + 1}`);
    const diagnostics = await tx.execute(sql`SELECT sequence,point_content_signature,receipt
      FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid
      ORDER BY point_content_signature COLLATE "C" LIMIT ${MAX_POSITIONS + 1}`);
    requireProof(raw.length > 0 && raw.length + diagnostics.length <= MAX_POSITIONS,
      "Rejected render custody needs a bounded RAW-only receipt set");
    // Keep the remaining absence proof on narrow, indexable statements. The
    // old single SELECT combined job, artifact, media, transfer and archive
    // predicates with ORs and nested receipt scans. On HZ-sized histories that
    // made PostgreSQL plan the unrelated tables together and exceed the local
    // three-second proof budget. Every statement below is bounded by the
    // already authenticated receipt set or uses one owner key, and a missing
    // row is treated as an unresolved proof rather than as an absence.
    const receiptAttemptIds = raw.map(row => row.result_attempt_id);
    requireProof(receiptAttemptIds.every(id => typeof id === "string"),
      "Rejected render receipt has no bounded attempt identity");
    const receiptAttemptList = sql.join(
      receiptAttemptIds.map(id => sql`${id}::uuid`),
      sql`, `,
    );
    const [extraSimulationAttempt] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM result_attempts a
      WHERE a.sim_job_id=${executionId}::uuid AND a.id NOT IN (${receiptAttemptList})
      LIMIT 1) AS value`);
    const [extraEngineAttempt] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM result_attempts a
      WHERE a.engine_job_id=${executionId} AND a.id NOT IN (${receiptAttemptList})
      LIMIT 1) AS value`);
    const [artifactBySimulationJob] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM solver_evidence_artifacts artifact
      WHERE artifact.sim_job_id=${executionId}::uuid LIMIT 1) AS value`);
    const [artifactByEngineJob] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM solver_evidence_artifacts artifact
      WHERE artifact.engine_job_id=${executionId} LIMIT 1) AS value`);
    const [artifactByReceiptAttempt] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM solver_evidence_artifacts artifact
      WHERE artifact.result_attempt_id IN (${receiptAttemptList}) LIMIT 1) AS value`);
    const [media] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM result_media media
      WHERE media.result_attempt_id IN (${receiptAttemptList}) LIMIT 1) AS value`);
    const [forceHistory] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM force_history history
      WHERE history.result_attempt_id IN (${receiptAttemptList}) LIMIT 1) AS value`);
    const [mediaRepair] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM result_media_repairs repair
      WHERE repair.result_attempt_id IN (${receiptAttemptList}) LIMIT 1) AS value`);
    const [physicalTransfer] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM sync_brokered_evidence_uploads upload
      WHERE upload.promise_id=${envelope.promiseId}::uuid
        AND upload.solver_id=${envelope.solverId}::uuid LIMIT 1) AS value`);
    const [activePoint] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM sync_sweep_promise_points point
      WHERE point.promise_id=${envelope.promiseId}::uuid AND point.status='active'
      LIMIT 1) AS value`);
    const [unindexedReport] = await tx.execute(sql`SELECT EXISTS(
      SELECT 1 FROM progressive_report_archive_members member
      WHERE member.source_kind='remote' AND member.member_kind='report'
        AND member.sim_job_id=${executionId}::uuid
        AND NOT EXISTS(
          SELECT 1 FROM progressive_remote_reports report
          WHERE report.sim_job_id=member.sim_job_id AND report.sequence=member.sequence
            AND report.content_signature=member.content_signature)
      LIMIT 1) AS value`);
    requireProof([
      extraSimulationAttempt,
      extraEngineAttempt,
      artifactBySimulationJob,
      artifactByEngineJob,
      artifactByReceiptAttempt,
      media,
      forceHistory,
      mediaRepair,
      physicalTransfer,
      activePoint,
      unindexedReport,
    ].every(row => row?.value === false),
    "Physical evidence, unfinished transfer or unindexed history excludes rejected render custody");
    if (kind === "failed-continuation-receipts") {
      const [unchanged] = await tx.execute(sql`SELECT ${failedContinuationCustodyUnchanged(executionId)} AS value`);
      requireProof(owner.status === "failed" && owner.engine_state === "failed" && owner.ingested_at != null &&
        headers.length === 1 && raw.length === 1 && diagnostics.length === 0 && unchanged?.value === true &&
        raw[0].evidence_archive_id == null && raw[0].evidence_storage_event_id == null &&
        Number(raw[0].sequence) === head.sequence && raw[0].source === "queued" && raw[0].unsteady === false &&
        raw[0].stalled === true && raw[0].method_key === "openfoam.urans" &&
        units.length === 1 && Number(units[0].active_seconds) === 0 &&
        units[0].lease_token == null && units[0].lease_owner == null && units[0].lease_until == null,
      "Failed continuation custody has another owner, receipt, physical activity or stored artifact");
    }
    return { owner, headers: [...headers], units: [...units], raw: [...raw], diagnostics: [...diagnostics] };
  }, { isolationLevel: "repeatable read", accessMode: "read only" });
}

function verifyState(state: Awaited<ReturnType<typeof readProofState>>, head: FailedRenderHead, kind: FailedReceiptKind) {
  const { envelope } = head;
  const executionId = envelope.scope.executionId;
  const { owner, headers, units } = state;
  verifyProgressiveRemoteExecution(owner.envelope, {
    executionId, solverId: envelope.solverId, promiseId: envelope.promiseId,
    contentSignature: envelope.contentSignature,
  });
  const request = owner.request_payload as Row;
  requireProof(owner.content_signature === envelope.contentSignature &&
    canonicalAnalysisJson(request.engineRequest) === canonicalAnalysisJson(envelope.request) &&
    canonicalAnalysisJson(request.progressive) === canonicalAnalysisJson(envelope.scope),
  "Rejected render execution differs from its immutable assignment");
  validateProgressiveExecutionStopProof(owner.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0]);
  requireProof((owner.proof as Row).job_id === executionId && owner.epoch_id === envelope.scope.epochId &&
    (owner.proof as Row).ownership_basis !== "never_started_cancellation_fence" &&
    analysisContentHash(owner.proof) === head.stopProofSignature && owner.proof_signature === head.stopProofSignature &&
    (owner.diagnostic_signature ?? undefined) === head.diagnosticReceiptSetSignature,
  "Rejected render terminal authentication changed");
  const latest = headers.at(-1)!;
  requireProof(Number(latest.sequence) === head.sequence && latest.content_signature === head.reportSignature &&
    latest.progress_signature === head.reportSignature,
  "Rejected render terminal head has not been ingested exactly");
  requireProof(units.length === envelope.scope.units.length && units.every(unit =>
    ["failed", "cancelled", "expired"].includes(String(unit.outcome)) && unit.finished_at != null &&
    unit.execution_recipe_id === envelope.scope.recipeId && unit.generation_id === envelope.scope.generationId &&
    unit.target_id === envelope.scope.targetId && Number(unit.stage) === envelope.scope.stage &&
    envelope.scope.units.some(expected => expected.token === unit.token && expected.unitId === unit.unit_id &&
      expected.alpha === Number(unit.aoa_deg))),
  "Rejected render execution still has running or changed case ownership");
  for (const [index, header] of headers.entries()) {
    const sequence = Number(header.sequence);
    const sources = header.sources as ReturnType<typeof progressiveRemoteReportInventory>["sources"];
    requireProof(Number.isSafeInteger(sequence) && sequence === (kind === "failed-continuation-receipts" ? head.sequence : index + 1) &&
      sequence <= head.sequence &&
      SHA.test(String(header.content_signature)) && header.report_content_signature === header.content_signature &&
      Array.isArray(sources) && sources.length <= MAX_POSITIONS && sources.length === Number(header.source_count) &&
      analysisContentHash({ kind: "progressive-remote-report-inventory-v1", executionId, sequence,
        reportContentSignature: header.content_signature, sources }) === header.inventory_signature,
    "Rejected render report inventory is missing or changed");
  }
}

function isRejectedRender(source: Source, projection: ReturnType<typeof progressiveRemotePointProjection>) {
  const { point } = source;
  return point.error === RENDER_ERROR && point.failure_disposition === "infrastructure" &&
    point.converged === false && point.unsteady === false &&
    [point.cl, point.cd, point.cm].every(value => typeof value === "number" && Number.isFinite(value)) &&
    projection.status === "failed" && projection.regime === "rans" && projection.fidelity === "rans" &&
    object(point.steady_history) &&
    (point.evidence_artifacts == null || Array.isArray(point.evidence_artifacts) && point.evidence_artifacts.length === 0) &&
    [point.images, point.video, point.mean_images].every(value => value == null || object(value) && Object.keys(value).length === 0) &&
    [point.force_history, point.frame_track, point.urans_cycle_certificate, point.aperiodic_mean_certificate,
      point.no_shedding_certificate, point.rans_hold_certificate].every(value => value == null);
}

/** Additional joint-custody proof only: this never issues a receipt, changes
 * acceptance, settles a hub job, or authorizes archival/cleanup. Default reads
 * never call it. Full originals are authenticated outside all SQL locks. */
async function readProgressiveFailedReceiptSetSignature(
  db: DB,
  head: FailedRenderHead,
  kind: FailedReceiptKind,
): Promise<string | undefined> {
  // A caller-owned transaction may already hold worker locks.
  if (is(db, PgTransaction)) return undefined;
  try {
    requireProof(head.envelope.scope.units.length > 0 && head.envelope.scope.units.length <= MAX_POSITIONS &&
      new Set(head.envelope.scope.units.map(unit => unit.alpha)).size === head.envelope.scope.units.length &&
      Number.isSafeInteger(head.sequence) && head.sequence > 0 && SHA.test(head.reportSignature) && SHA.test(head.stopProofSignature),
    "Rejected render custody exceeds its exact position/head bounds");
    if (kind === "failed-continuation-receipts")
      requireProof(progressiveFailedContinuationCase(head.envelope) !== undefined && head.sequence <= MAX_HEADERS &&
        head.diagnosticReceiptSetSignature === undefined,
      "Failed continuation requires its single exact startup-only assignment and no diagnostic receipts");
    const signal = AbortSignal.timeout(30_000);
    return await withProgressiveReportReadSignal(signal, async () => {
      const state = await readProofState(db, head, kind);
      verifyState(state, head, kind);
      const { envelope } = head;
      const executionId = envelope.scope.executionId;
      const firstSource = state.headers.findIndex(header => Number(header.source_count) > 0);
      requireProof(firstSource >= 0 && state.headers.length - firstSource <= MAX_BODIES,
        "Rejected render source history exceeds its original-report budget");
      const ordinaryAttempts = state.raw.filter(row => row.storage_only === false).map(row => String(row.result_attempt_id));
      // Full warm payloads are read without a transaction or worker locks.
      // Cold sources keep the authenticated original application digest.
      const originals = ordinaryAttempts.length ? await db.execute(sql`SELECT attempt.id,
          ${attemptDigestColumns(sql`attempt`)},
          concat_ws(':',attempt.tableoid,attempt.xmin,attempt.ctid) AS attempt_version
        FROM result_attempts attempt WHERE attempt.id IN (${sql.join(ordinaryAttempts.map(id => sql`${id}::uuid`), sql`, `)})
          AND attempt.sim_job_id=${executionId}::uuid AND attempt.engine_job_id=${executionId}
        LIMIT ${MAX_POSITIONS + 1}`) : [];
      requireProof(originals.length === ordinaryAttempts.length,
        "Ordinary failed receipt original attempt is missing or changed");
      const ordinaryOriginals = new Map(originals.map(row => [String(row.id), row]));
      // Earlier sealed empty inventories prove absence without reading their
      // full originals. Every report from the first source through stop is read.
      const reports = new Map<number, { report: ProgressiveRemoteReport; sources: Source[]; signature: string }>();
      const sources = new Map<string, { source: Source; report: ProgressiveRemoteReport;
        contextSignature: string; render: boolean; failureKind: ReturnType<typeof progressiveReportedDiagnosticFailureKind> }>();
      const angles = new Map<number, string>();
      let previousReport: ProgressiveRemoteReport | null = null;
      let finalSources: Source[] = [];
      for (const header of state.headers.slice(firstSource)) {
        signal.throwIfAborted();
        const sequence = Number(header.sequence);
        const original = await readProgressiveReport(db, { sourceKind: "remote", executionId,
          sequence, contentSignature: String(header.content_signature) });
        requireProof(kind !== "failed-continuation-receipts" || header.archive_bundle_id == null || verifiedProgressiveReportMember(original),
          "Failed continuation cold report lacks its verified original member");
        const validated = await validateStoredProgressiveReport(original, envelope);
        const report = validated.report;
        if (previousReport) validateProgressiveRemoteReportOrder(report, previousReport);
        const inventory = progressiveRemoteReportInventory(report);
        requireProof(validated.contentSignature === header.content_signature && report.sequence === sequence &&
          inventory.inventorySignature === header.inventory_signature &&
          canonicalAnalysisJson(inventory.sources) === canonicalAnalysisJson(header.sources),
        "Rejected render original differs from its sealed inventory");
        // Keep the reader's original object so its cold-member pin is retained.
        const reportSources = report.result ? progressiveReportedPointSources(report.result) : [];
        if (sources.size && report.result === null) {
          requireProof(kind === "rejected-render-receipts" && header.progress_signature === header.content_signature &&
            header.result_payload_hash == null && Number(header.source_count) === 0 && !reportSources.length &&
            isIntermediateRenderHeartbeat(report, previousReport, sources.size, head.sequence),
          "Rejected render heartbeat lacks its exact running observation");
        } else {
          requireProof([...sources.keys()].every(signature => reportSources.some(source => source.contentSignature === signature)),
            "Rejected render report dropped an earlier immutable source");
        }
        previousReport = report;
        reports.set(sequence, { report: original, sources: reportSources, signature: validated.contentSignature });
        if (sequence === head.sequence) {
          requireProof(isFinalProgressiveRemoteReport(report) && report.status.state === "failed" && report.result?.state === "failed",
            "Rejected render custody requires an actually failed terminal sweep");
          requireProof(report.status.completed_cases === report.status.total_cases &&
            report.status.total_cases === envelope.scope.units.length,
          "Rejected render terminal sweep has unfinished assigned positions");
          finalSources = reportSources;
          validateProgressiveExecutionStopProof(report.stopProof!);
          requireProof(report.stopProof!.job_id === executionId &&
            report.stopProof!.ownership_basis !== "never_started_cancellation_fence" &&
            analysisContentHash(report.stopProof) === head.stopProofSignature,
          "Rejected render terminal report has no actual execution stop");
        }
        const occurrences = report.result?.polars.reduce((count, polar) => count + polar.points.length + (polar.attempts?.length ?? 0), 0) ?? 0;
        requireProof(occurrences === reportSources.length && occurrences <= MAX_POSITIONS,
          "Rejected render report has duplicate or excessive point occurrences");
        for (const source of reportSources) {
          requireProof(envelope.scope.units.some(unit => unit.alpha === source.point.aoa_deg),
            "Rejected render report contains an unassigned angle");
          const signedSource = { ...source, report, envelope };
          const projection = progressiveRemotePointProjection(signedSource);
          assertProgressiveRemotePhysicalCase(signedSource, state.owner.snapshot as Parameters<typeof assertProgressiveRemotePhysicalCase>[1]);
          const failureKind = progressiveReportedDiagnosticFailureKind(source.point);
          const render = kind === "failed-continuation-receipts"
            ? isProgressiveFailedContinuationSource(signedSource, projection)
            : isRejectedRender(source, projection);
          requireProof(render || kind === "rejected-render-receipts" && failureKind !== null,
            "A declared archive or another physical RAW class excludes rejected render custody");
          const contextSignature = analysisContentHash({ payload: projection.evidencePayload,
            resultEngine: report.result?.engine ?? null, statusEngine: report.status.engine ?? null });
          const previous = sources.get(source.contentSignature);
          requireProof(!previous || previous.contextSignature === contextSignature,
            "Repeated rejected render source changed its signed report context");
          const previousAngle = angles.get(source.point.aoa_deg);
          requireProof(previousAngle === undefined || previousAngle === source.contentSignature,
            "Rejected render angle has competing source generations");
          angles.set(source.point.aoa_deg, source.contentSignature);
          if (!previous) sources.set(source.contentSignature, { source, report, contextSignature, render, failureKind });
        }
      }
      requireProof(sources.size === envelope.scope.units.length && sources.size === finalSources.length &&
        sources.size === state.raw.length + state.diagnostics.length,
        "Rejected render receipts do not cover the complete stopped source set");
      const covered = new Set<string>();
      const receipts: PointReceipt[] = [];
      const ordinaryProofs: ProgressiveFailedReceiptProof[] = [];
      const deliveries: Array<{ delivery: ProgressiveRemoteEvidenceDelivery; cold: boolean }> = [];
      for (const row of state.raw) {
        const signature = String(row.point_content_signature);
        const source = sources.get(signature);
        const anchor = reports.get(Number(row.sequence));
        requireProof(source && anchor, "Rejected render RAW receipt has no original report source");
        const receipt = storedProgressivePointReceipt(row, executionId, signature);
        const ordinary = row.storage_only === false;
        const signedSource = { ...source.source, report: source.report, envelope };
        const applicationSignature = ordinary
          ? analysisContentHash(progressiveRemotePointProjection(signedSource).evidencePayload)
          : undefined;
        const activeSeconds = source.source.point.solver_active_seconds;
        const expectedUnit = envelope.scope.units.find(unit => unit.alpha === source.source.point.aoa_deg);
        requireProof(!ordinary || expectedUnit?.token === row.evidence_attempt_token &&
          isOrdinaryFailedReceipt(row, executionId, ordinaryOriginals.get(String(row.result_attempt_id))) &&
          typeof activeSeconds === "number" && Number.isFinite(activeSeconds) && activeSeconds >= 0 &&
          activeSeconds === row.evidence_solver_active_seconds &&
          row.evidence_signature === applicationSignature,
          "Ordinary failed receipt has no exact leased progressive attempt evidence");
        requireProof(source.render && anchor.sources.some(entry => entry.contentSignature === signature) &&
          !covered.has(signature) && row.attempt_job_id === executionId && row.engine_job_id === executionId &&
          row.airfoil_id === state.owner.airfoil_id && row.simulation_preset_revision_id === state.owner.simulation_preset_revision_id &&
          row.status === "failed" && row.regime === "rans" && row.valid_for_polar === false && row.converged === false &&
          row.accepted === false && (row.storage_only === true || ordinary) &&
          row.result_id === receipt.resultId &&
          Number(row.aoa_deg) === source.source.point.aoa_deg && row.engine_case_slug === (source.source.point.case_slug ?? null),
        "Rejected render RAW receipt is not its exact unaccepted report/attempt");
        requireProof(exactKeys(receipt, ["version", "kind", "executionId", "sequence", "pointContentSignature", "resultId",
          "resultAttemptId", "remoteResultId", "remoteResultAttemptId", "storageOnly", "receivedAt"]) &&
          !receipts.some(previous => previous.resultAttemptId === receipt.resultAttemptId ||
            previous.remoteResultAttemptId === receipt.remoteResultAttemptId),
        "Rejected render receipts have duplicate identities or extra fields");
        covered.add(signature);
        receipts.push(receipt);
        if (ordinary) ordinaryProofs.push({
          pointContentSignature: signature,
          attemptToken: expectedUnit!.token,
          evidenceSignature: applicationSignature!,
          solverActiveSeconds: activeSeconds!,
          receivedAt: receipt.receivedAt,
        });
        deliveries.push({ cold: row.evidence_archive_id != null, delivery: {
          solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
          aoaDeg: source.source.point.aoa_deg, engineCaseSlug: source.source.point.case_slug ?? null,
          remoteResultId: receipt.remoteResultId, remoteResultAttemptId: receipt.remoteResultAttemptId,
          progressiveEvidence: { sequence: receipt.sequence, reportContentSignature: anchor.signature, pointContentSignature: signature },
        } });
      }
      for (const row of state.diagnostics) {
        const signature = String(row.point_content_signature);
        const source = sources.get(signature);
        const anchor = reports.get(Number(row.sequence));
        const receipt = row.receipt;
        requireProof(source && !source.render && source.failureKind !== null && object(receipt) &&
          anchor?.sources.some(entry => entry.contentSignature === signature) && !covered.has(signature) &&
          receipt.kind === "retained-progressive-diagnostic" && receipt.executionId === executionId &&
          receipt.sequence === Number(row.sequence) && receipt.pointContentSignature === signature &&
          receipt.reportContentSignature === anchor.signature && typeof receipt.receivedAt === "string" &&
          Number.isFinite(Date.parse(receipt.receivedAt)),
        "Rejected render diagnostic is not its original authenticated receipt");
        const keys = ["version", "kind", "executionId", "sequence", "reportContentSignature", "pointContentSignature", "receivedAt"];
        requireProof((receipt.version === 1 && source.failureKind === "material_domain" && exactKeys(receipt, keys)) ||
          (receipt.version === 2 && ["infrastructure", "hard_solver"].includes(source.failureKind) &&
            receipt.failureKind === source.failureKind && exactKeys(receipt, [...keys, "failureKind"])) ||
          (receipt.version === 3 && source.failureKind === "infrastructure" && receipt.failureKind === "infrastructure" &&
            receipt.custody === "terminal_history" && envelope.scope.units.some(unit => unit.alpha === source.source.point.aoa_deg &&
              unit.token === receipt.attemptToken) && exactKeys(receipt, [...keys, "failureKind", "custody", "attemptToken"])),
        "Rejected render diagnostic changed its failure/custody contract");
        covered.add(signature);
      }
      requireProof(covered.size === sources.size && receipts.length > 0,
        "Rejected render source custody is incomplete");
      await withPreparedProgressiveRemoteEvidenceReports(async (_connection, owner, reference) => {
        const entry = reports.get(reference.sequence);
        requireProof(owner === executionId && entry?.signature === reference.reportContentSignature,
          "Rejected render receipt requested an unprepared source");
        return entry;
      }, async () => {
        for (let index = 0; index < deliveries.length; index++) {
          signal.throwIfAborted();
          const { delivery, cold } = deliveries[index];
          if (cold) {
            const reader = progressiveRetentionReader();
            requireProof(reader, "Rejected render cold original reader is unavailable");
            const retained = await prepareProgressiveRemoteReceiptReplay(db, delivery, reader, { signal });
            requireProof(analysisContentHash(retained) === analysisContentHash(receipts[index]),
              "Rejected render cold original receipt changed");
          }
          // Warm originals are compared in full; cold originals must first
          // pass the production generation/hash reader above. This comparison
          // includes the entire real steady_history, never its compact stub.
          await assertProgressiveRemoteEvidenceAttempt(db, { ...delivery, resultAttemptId: receipts[index].resultAttemptId });
        }
      });
      for (const { report } of reports.values()) {
        const member = verifiedProgressiveReportMember(report);
        requireProof(!member || await recheckRemoteReportMember(db, member),
          "Rejected render original report generation changed during proof");
      }
      const rechecked = await readProofState(db, head, kind);
      verifyState(rechecked, head, kind);
      // SQL adapters may return Date values. Serialize them explicitly so a
      // changed receipt/finish timestamp cannot collapse to an empty object.
      requireProof(analysisContentHash(JSON.parse(JSON.stringify(rechecked))) ===
        analysisContentHash(JSON.parse(JSON.stringify(state))),
        "Rejected render owner, head, receipts or raw storage changed during proof");
      receipts.sort((left, right) => left.pointContentSignature < right.pointContentSignature ? -1 :
        left.pointContentSignature > right.pointContentSignature ? 1 : 0);
      return analysisContentHash({ version: 1, kind, executionId,
        promiseId: envelope.promiseId, solverId: envelope.solverId, assignmentSignature: envelope.contentSignature,
        sequence: head.sequence, reportSignature: head.reportSignature, stopProofSignature: head.stopProofSignature,
        ...(kind === "failed-continuation-receipts" ? { continuation: envelope.scope.continuation } : {}),
        receipts, ...progressiveFailedReceiptHashExtras(ordinaryProofs) });
    });
  } catch (error) {
    // A transient PostgreSQL statement timeout is an unproved custody result,
    // not an API error and never authorizes settlement. Keep the explicit
    // receipt request fail closed while allowing the caller's preview to
    // report its bounded hold code.
    if (error instanceof FailedRenderProofRefused ||
      error !== null && typeof error === "object" && (error as { code?: unknown }).code === "57014")
      return undefined;
    throw error;
  }
}

export function readProgressiveFailedRenderSetSignature(db: DB, head: FailedRenderHead) {
  return readProgressiveFailedReceiptSetSignature(db, head, "rejected-render-receipts");
}

export function readProgressiveFailedContinuationSetSignature(db: DB, head: FailedRenderHead) {
  return readProgressiveFailedReceiptSetSignature(db, head, "failed-continuation-receipts");
}
