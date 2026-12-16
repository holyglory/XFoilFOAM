import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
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

interface FailedRenderHead {
  envelope: ProgressiveRemoteExecutionEnvelope;
  sequence: number;
  reportSignature: string;
  stopProofSignature: string;
  diagnosticReceiptSetSignature?: string;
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

/** Small MVCC snapshots only. No original report/attempt or object-store reads
 * occur while this transaction is open, and no scheduling/data rows are changed. */
async function readProofState(db: DB, head: FailedRenderHead) {
  const { envelope } = head;
  const executionId = envelope.scope.executionId;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as DB;
    await tx.execute(sql`SET LOCAL statement_timeout = '3000ms'`);
    const [owner] = await tx.execute(sql`SELECT dispatch.envelope,dispatch.content_signature,
      job.request_payload,job.status,job.engine_job_id,job.airfoil_id,job.simulation_preset_revision_id,
      revision.snapshot,stop.proof,stop.proof_signature,stop.epoch_id,
      concat_ws(':',job.tableoid,job.xmin,job.ctid) AS job_version,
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
      attempt.execution_recipe_id,unit.aoa_deg,work.generation_id,work.target_id,work.stage
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      JOIN progressive_work work ON work.id=unit.work_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token LIMIT ${MAX_POSITIONS + 1}`);
    const raw = await tx.execute(sql`SELECT receipt.*,attempt.result_id,attempt.sim_job_id AS attempt_job_id,
      attempt.engine_job_id,attempt.engine_case_slug,attempt.aoa_deg,attempt.status,attempt.regime,
      attempt.valid_for_polar,attempt.converged,attempt.airfoil_id,attempt.simulation_preset_revision_id,
      attempt.evidence_archive_id,attempt.evidence_storage_event_id,
      concat_ws(':',attempt.tableoid,attempt.xmin,attempt.ctid) AS attempt_version,
      evidence.attempt_token,evidence.evidence_signature,
      (EXISTS(SELECT FROM result_classifications c WHERE c.state IN ('accepted','needs_urans') AND
        (c.result_attempt_id=attempt.id OR c.result_id=attempt.result_id AND c.result_attempt_id IS NULL))
        OR EXISTS(SELECT FROM result_interpretations i WHERE i.result_attempt_id=attempt.id AND i.state='accepted')) AS accepted
      FROM progressive_remote_evidence_receipts receipt
      LEFT JOIN result_attempts attempt ON attempt.id=receipt.result_attempt_id
      LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=attempt.id
      WHERE receipt.sim_job_id=${executionId}::uuid
      ORDER BY receipt.point_content_signature COLLATE "C" LIMIT ${MAX_POSITIONS + 1}`);
    const diagnostics = await tx.execute(sql`SELECT sequence,point_content_signature,receipt
      FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid
      ORDER BY point_content_signature COLLATE "C" LIMIT ${MAX_POSITIONS + 1}`);
    requireProof(raw.length > 0 && raw.length + diagnostics.length <= MAX_POSITIONS,
      "Rejected render custody needs a bounded RAW-only receipt set");
    const [excluded] = await tx.execute(sql`SELECT
      EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=${executionId}::uuid OR a.engine_job_id=${executionId})
        AND NOT EXISTS(SELECT FROM progressive_remote_evidence_receipts r
          WHERE r.sim_job_id=${executionId}::uuid AND r.result_attempt_id=a.id)) AS extra_raw,
      EXISTS(SELECT FROM solver_evidence_artifacts a
        WHERE a.sim_job_id=${executionId}::uuid OR a.engine_job_id=${executionId}
          OR a.result_attempt_id IN (SELECT result_attempt_id FROM progressive_remote_evidence_receipts
            WHERE sim_job_id=${executionId}::uuid)) AS physical_artifact,
      EXISTS(SELECT FROM result_media m JOIN progressive_remote_evidence_receipts r ON r.result_attempt_id=m.result_attempt_id
        WHERE r.sim_job_id=${executionId}::uuid) AS media,
      EXISTS(SELECT FROM force_history h JOIN progressive_remote_evidence_receipts r ON r.result_attempt_id=h.result_attempt_id
        WHERE r.sim_job_id=${executionId}::uuid) AS force_history,
      EXISTS(SELECT FROM result_media_repairs m JOIN progressive_remote_evidence_receipts r ON r.result_attempt_id=m.result_attempt_id
        WHERE r.sim_job_id=${executionId}::uuid) AS media_repair,
      EXISTS(SELECT FROM sync_brokered_evidence_uploads u
        WHERE u.promise_id=${envelope.promiseId}::uuid AND u.solver_id=${envelope.solverId}::uuid) AS physical_transfer,
      EXISTS(SELECT FROM sync_sweep_promise_points p WHERE p.promise_id=${envelope.promiseId}::uuid AND p.status='active') AS active_point,
      EXISTS(SELECT FROM progressive_report_archive_members m WHERE m.source_kind='remote'
        AND m.member_kind='report' AND m.sim_job_id=${executionId}::uuid AND NOT EXISTS(
          SELECT FROM progressive_remote_reports r WHERE r.sim_job_id=m.sim_job_id AND r.sequence=m.sequence
            AND r.content_signature=m.content_signature)) AS unindexed_report`);
    requireProof(excluded && Object.values(excluded).every(value => value === false),
      "Physical evidence, unfinished transfer or unindexed history excludes rejected render custody");
    return { owner, headers: [...headers], units: [...units], raw: [...raw], diagnostics: [...diagnostics] };
  }, { isolationLevel: "repeatable read", accessMode: "read only" });
}

function verifyState(state: Awaited<ReturnType<typeof readProofState>>, head: FailedRenderHead) {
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
    requireProof(Number.isSafeInteger(sequence) && sequence === index + 1 && sequence <= head.sequence &&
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
export async function readProgressiveFailedRenderSetSignature(
  db: DB,
  head: FailedRenderHead,
): Promise<string | undefined> {
  // A caller-owned transaction may already hold worker locks.
  if (is(db, PgTransaction)) return undefined;
  try {
    requireProof(head.envelope.scope.units.length > 0 && head.envelope.scope.units.length <= MAX_POSITIONS &&
      new Set(head.envelope.scope.units.map(unit => unit.alpha)).size === head.envelope.scope.units.length &&
      Number.isSafeInteger(head.sequence) && head.sequence > 0 && SHA.test(head.reportSignature) && SHA.test(head.stopProofSignature),
    "Rejected render custody exceeds its exact position/head bounds");
    const signal = AbortSignal.timeout(30_000);
    return await withProgressiveReportReadSignal(signal, async () => {
      const state = await readProofState(db, head);
      verifyState(state, head);
      const { envelope } = head;
      const executionId = envelope.scope.executionId;
      const firstSource = state.headers.findIndex(header => Number(header.source_count) > 0);
      requireProof(firstSource >= 0 && state.headers.length - firstSource <= MAX_BODIES,
        "Rejected render source history exceeds its original-report budget");
      // Earlier sealed empty inventories prove absence without reading their
      // full originals. Every report from the first source through stop is read.
      const reports = new Map<number, { report: ProgressiveRemoteReport; sources: Source[]; signature: string }>();
      const sources = new Map<string, { source: Source; report: ProgressiveRemoteReport;
        contextSignature: string; render: boolean; failureKind: ReturnType<typeof progressiveReportedDiagnosticFailureKind> }>();
      const angles = new Map<number, string>();
      let previousReport: ProgressiveRemoteReport | undefined;
      let finalSources: Source[] = [];
      for (const header of state.headers.slice(firstSource)) {
        signal.throwIfAborted();
        const sequence = Number(header.sequence);
        const original = await readProgressiveReport(db, { sourceKind: "remote", executionId,
          sequence, contentSignature: String(header.content_signature) });
        const validated = await validateStoredProgressiveReport(original, envelope);
        const report = validated.report;
        if (previousReport) validateProgressiveRemoteReportOrder(report, previousReport);
        previousReport = report;
        const inventory = progressiveRemoteReportInventory(report);
        requireProof(validated.contentSignature === header.content_signature && report.sequence === sequence &&
          inventory.inventorySignature === header.inventory_signature &&
          canonicalAnalysisJson(inventory.sources) === canonicalAnalysisJson(header.sources),
        "Rejected render original differs from its sealed inventory");
        // Keep the reader's original object so its cold-member pin is retained.
        const reportSources = report.result ? progressiveReportedPointSources(report.result) : [];
        requireProof([...sources.keys()].every(signature => reportSources.some(source => source.contentSignature === signature)),
          "Rejected render report dropped an earlier immutable source");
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
          const render = isRejectedRender(source, projection);
          requireProof(render || failureKind !== null,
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
      const deliveries: Array<{ delivery: ProgressiveRemoteEvidenceDelivery; cold: boolean }> = [];
      for (const row of state.raw) {
        const signature = String(row.point_content_signature);
        const source = sources.get(signature);
        const anchor = reports.get(Number(row.sequence));
        requireProof(source && anchor, "Rejected render RAW receipt has no original report source");
        requireProof(source.render && anchor.sources.some(entry => entry.contentSignature === signature) &&
          !covered.has(signature) && row.attempt_job_id === executionId && row.engine_job_id === executionId &&
          row.airfoil_id === state.owner.airfoil_id && row.simulation_preset_revision_id === state.owner.simulation_preset_revision_id &&
          row.status === "failed" && row.regime === "rans" && row.valid_for_polar === false && row.converged === false &&
          row.accepted === false && row.storage_only === true &&
          Number(row.aoa_deg) === source.source.point.aoa_deg && row.engine_case_slug === (source.source.point.case_slug ?? null),
        "Rejected render RAW receipt is not its exact unaccepted report/attempt");
        const receipt = storedProgressivePointReceipt(row, executionId, signature);
        requireProof(exactKeys(receipt, ["version", "kind", "executionId", "sequence", "pointContentSignature", "resultId",
          "resultAttemptId", "remoteResultId", "remoteResultAttemptId", "storageOnly", "receivedAt"]) &&
          !receipts.some(previous => previous.resultAttemptId === receipt.resultAttemptId ||
            previous.remoteResultAttemptId === receipt.remoteResultAttemptId),
        "Rejected render receipts have duplicate identities or extra fields");
        covered.add(signature);
        receipts.push(receipt);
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
      const rechecked = await readProofState(db, head);
      verifyState(rechecked, head);
      // SQL adapters may return Date values. Serialize them explicitly so a
      // changed receipt/finish timestamp cannot collapse to an empty object.
      requireProof(analysisContentHash(JSON.parse(JSON.stringify(rechecked))) ===
        analysisContentHash(JSON.parse(JSON.stringify(state))),
        "Rejected render owner, head, receipts or raw storage changed during proof");
      receipts.sort((left, right) => left.pointContentSignature < right.pointContentSignature ? -1 :
        left.pointContentSignature > right.pointContentSignature ? 1 : 0);
      return analysisContentHash({ version: 1, kind: "rejected-render-receipts", executionId,
        promiseId: envelope.promiseId, solverId: envelope.solverId, assignmentSignature: envelope.contentSignature,
        sequence: head.sequence, reportSignature: head.reportSignature, stopProofSignature: head.stopProofSignature, receipts });
    });
  } catch (error) {
    if (error instanceof FailedRenderProofRefused) return undefined;
    throw error;
  }
}
