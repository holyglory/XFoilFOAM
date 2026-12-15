import { randomUUID } from "node:crypto";
import { isEngineRuntimeIdentity } from "../../engine-client/src/engine-identity";
import { sql } from "drizzle-orm";
import type { DB } from "./client";
import type { SavedCheckpointConfirmation, UnusedCheckpointSelection } from "./progressive-unused-checkpoint-rearm";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { type ProgressiveRemoteReport, validateProgressiveRemoteReport, resolveProgressiveReportedPoint } from "./progressive-remote-report";
import { projectSignedProgressivePoint } from "./progressive-remote-point-projection";
import { readProgressiveReport, verifiedProgressiveReportMember, recheckRemoteReportMember } from "./progressive-report-reader";

type Row = Record<string, any>;
const SHA = /^[a-f0-9]{64}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export const LEGACY_CHECKPOINT_REARM = "legacy-same-owner-destination-v1" as const;
/** Reviewed precise retry of an unused compressible source-reader failure.
 * This is not a general cancellation, infrastructure or FAST retry policy. */
export const PRECISE_SAME_OWNER_CHECKPOINT_REARM = "precise-same-owner-source-validation-v1" as const;
function requireLegacy(value: unknown, detail: string): asserts value {
  if (!value) throw new Error("Legacy checkpoint rearm refused: " + detail);
}
const json = (v: unknown) => JSON.parse(JSON.stringify(v));
const same = (a: unknown, b: unknown) => canonicalAnalysisJson(json(a)) === canonicalAnalysisJson(json(b));

function hasMeasuredCoefficientHistory(value: unknown, coordinate: "iterations" | "t") {
  const history = value as Row | null | undefined;
  const samples = history?.[coordinate];
  return Array.isArray(samples) && samples.length >= 2 &&
    samples.every((n, i) => Number.isFinite(n) && (i === 0 || n > samples[i - 1])) &&
    ["cl", "cd", "cm"].every(key => Array.isArray(history![key]) &&
      history![key].length === samples.length && history![key].every(Number.isFinite));
}

/** These exact-identity checks do not benefit from compiling their expanded
 * custody expressions or searching permutations of every joined relation.
 * Keep the limits local to this operation, including when it is a savepoint:
 * RELEASE SAVEPOINT alone does not restore successful SET LOCAL changes. */
export async function checkpointRearmTransaction<T>(db: DB, run: (tx: DB) => Promise<T>): Promise<T> {
  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    const settings = await tx.execute<{ name: string; setting: string; value: string }>(sql`
      SELECT name,setting,current_setting(name) AS value FROM pg_settings
      WHERE name IN ('statement_timeout','lock_timeout','jit','join_collapse_limit','from_collapse_limit')`);
    const milliseconds = (name: string, maximum: number) =>
      `${Math.min(Number(settings.find(s => s.name === name)!.setting) || maximum, maximum)}ms`;
    await tx.execute(sql`SELECT
      set_config('statement_timeout',${milliseconds("statement_timeout", 15_000)},true),
      set_config('lock_timeout',${milliseconds("lock_timeout", 2_000)},true),
      set_config('jit','off',true),set_config('join_collapse_limit','1',true),set_config('from_collapse_limit','1',true)`);
    const result = await run(tx);
    // On failure the transaction/savepoint rollback restores all settings. Do
    // not issue restoration SQL against an aborted transaction and mask it.
    await tx.execute(sql`SELECT ${sql.join(settings.map(s => sql`set_config(${s.name},${s.value},true)`), sql`,`)}`);
    return result;
  });
}

export interface CanonicalCheckpointDeployment {
  sourceRevision: string;
  sourceIdentitySha256: string;
  workerContainerId: string;
  workerImageId: string;
  workerStartedAt: string;
  engine: { family: string; distribution: string; version: string; numerics_revision: string;
    adapter_contract_version: number; build_id: string; application_source_sha256: string };
}
export interface OrdinaryCheckpointArchive {
  uploadId: string; sourceSolverId: string; sourceInstanceId: string; sourceJobId: string;
  /** Worker-local identifiers. Canonical hub identifiers stay separate. */
  sourceResultAttemptId: string; sourceResultId: string;
  canonicalResultAttemptId: string; canonicalResultId: string;
  engineCaseSlug: string; evidenceBase: string; bucket: string; objectKey: string;
  generation: string; storedSha256: string; storedByteSize: number; tarSha256: string; tarByteSize: number;
  crc32c: string; manifestSha256: string; manifestByteSize: number; bundledFileCount: number; memberSetSha256: string;
}
export interface CanonicalCheckpointSetup {
  revisionId: string;
  signatureHash: string;
  snapshotSha256: string;
}
export interface LegacyCheckpointLiveRequest {
  version: 1;
  kind: "legacy-checkpoint-live-request-v1";
  nonce: string;
  selection: UnusedCheckpointSelection;
  ordinaryArchive: OrdinaryCheckpointArchive;
  canonicalSetup: CanonicalCheckpointSetup;
  expectedDeployment: CanonicalCheckpointDeployment;
}
/** Trusted transport adapter, installed by the operator CLI. Never populate
 * this from a saved JSON assertion. It must invoke the fixed verifier through
 * authenticated SSH and return the response to this fresh challenge. */
export interface LegacyCheckpointLiveLease {
  proof: unknown;
  assertActive(): void;
  release(outcome: "committed" | "refused"): Promise<void>;
}
export type LegacyCheckpointLiveVerifier = (request: LegacyCheckpointLiveRequest) => Promise<LegacyCheckpointLiveLease>;

export function assertCheckpointDeployment(value: CanonicalCheckpointDeployment | undefined): asserts value is CanonicalCheckpointDeployment {
  requireLegacy(value && /^[a-f0-9]{40}$/.test(value.sourceRevision) && SHA.test(value.sourceIdentitySha256) &&
    SHA.test(value.workerContainerId) && /^sha256:[a-f0-9]{64}$/.test(value.workerImageId) &&
    Number.isFinite(Date.parse(value.workerStartedAt)) && isEngineRuntimeIdentity(value.engine) &&
    SHA.test(value.engine.application_source_sha256), "exact canonical deployment pins are required");
}

/** No writes or network reads while the admission mutex is held. Original
 * archived reports are opened here by the canonical generation/member reader;
 * its private verified-member capability is checked again inside the mutation. */
interface CheckpointReportPin {
  header: Row;
  member: ReturnType<typeof verifiedProgressiveReportMember>;
  readValue: ProgressiveRemoteReport;
  report: ProgressiveRemoteReport;
  envelope: ReturnType<typeof verifyProgressiveRemoteExecution>;
}
export interface PreparedLegacyCheckpointRearm {
  history: Row[];
  reports: Array<{ header: Row; member: ReturnType<typeof verifiedProgressiveReportMember>;
    readValue: ProgressiveRemoteReport; projectionSignature: string; report: ProgressiveRemoteReport; raw: Row;
    point: NonNullable<ProgressiveRemoteReport["result"]>["polars"][number]["points"][number];
    envelope: ReturnType<typeof verifyProgressiveRemoteExecution> }>;
  ordinaryArchive: OrdinaryCheckpointArchive;
  canonicalSetup: CanonicalCheckpointSetup;
  custodyPin: string;
  originalRawId: string;
  diagnosticRawId: string | null;
  /** The empty child has no raw attempt. Delivery anchors may precede the
   * final report, but both retain their independent canonical member pins. */
  additionalReports?: CheckpointReportPin[];
  deliveryReceipts?: Row[];
}
export async function prepareLegacyCheckpointRearm(db: DB, chosen: UnusedCheckpointSelection,
  cached?: PreparedLegacyCheckpointRearm): Promise<PreparedLegacyCheckpointRearm> {
  assertCheckpointDeployment(chosen.expectedDeployment);
  return checkpointRearmTransaction(db, tx => prepareLegacyCheckpointRearmState(tx, chosen, cached));
}

/** A final cancelled report may follow the point's original delivery. Read
 * that immutable receipt's exact anchor, never search by rounded values or
 * replace the receipt with the newest report. Both reports must name the same
 * signed point and reproduce the original application evidence digest. */
async function prepareCheckpointDeliveryReport(db: DB, owner: Row, raw: Row, terminalPointSignature: string,
  terminal: Row, cachedReports?: CheckpointReportPin[], cachedReceipts?: Row[]) {
  const rows = await db.execute<Row>(sql`SELECT to_jsonb(receipt) AS receipt,
    report.sequence,report.content_signature,report.archive_bundle_id,report.archived_at,report.result_payload_hash
    FROM progressive_remote_evidence_receipts receipt JOIN progressive_remote_reports report
      ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
    WHERE receipt.result_attempt_id=${raw.id}::uuid AND receipt.sim_job_id=${owner.job.id}::uuid
    LIMIT 2 ${cachedReports ? sql`FOR SHARE OF receipt,report` : sql``}`);
  requireLegacy(rows.length === 1, "exact immutable point delivery receipt or its original report is missing");
  const { receipt, ...header } = rows[0];
  requireLegacy(receipt.point_content_signature === terminalPointSignature &&
    Number.isSafeInteger(Number(header.sequence)) && Number(header.sequence) > 0 &&
    Number(header.sequence) <= Number(terminal.sequence) && UUID.test(receipt.remote_result_id) &&
    UUID.test(receipt.remote_result_attempt_id), "point delivery changed its signed identity or terminal ordering");
  const cached = cachedReports?.find(r => r.report.executionId === owner.job.id && r.report.sequence === Number(header.sequence));
  if (cachedReports) requireLegacy(cached && same(cached.header, header) &&
    same(cachedReceipts?.find(r => r.result_attempt_id === raw.id), receipt), "point delivery custody drifted");
  const restored = cached?.readValue ?? await readProgressiveReport(db, {
    sourceKind: "remote", executionId: owner.job.id, sequence: Number(header.sequence), contentSignature: header.content_signature,
  }, { solverId: owner.solver_id, promiseId: owner.promise_id, assignmentSignature: owner.content_signature });
  const member = verifiedProgressiveReportMember(restored);
  requireLegacy(!header.archive_bundle_id || member, "point delivery archive has no canonical verified member capability");
  const envelope = verifyProgressiveRemoteExecution(owner.envelope, { executionId: owner.job.id,
    solverId: owner.solver_id, promiseId: owner.promise_id, contentSignature: owner.content_signature });
  const verified = cached ? { report: cached.report, contentSignature: header.content_signature }
    : validateProgressiveRemoteReport(restored, envelope);
  requireLegacy(verified.contentSignature === header.content_signature && verified.report.result,
    "original point delivery report or signature changed");
  const selected = resolveProgressiveReportedPoint(verified.report.result!, { alpha: raw.aoa_deg,
    speed: envelope.request.speeds![0], chord: envelope.request.chord_lengths![0], caseSlug: raw.engine_case_slug });
  const projected = projectSignedProgressivePoint(selected.point, selected.polar, envelope,
    verified.report.result!.engine, verified.report.result!.mesh_recovery_version);
  requireLegacy(selected.contentSignature === terminalPointSignature &&
    projected.status === raw.status && projected.regime === raw.regime && projected.error === raw.error &&
    analysisContentHash(projected.evidencePayload) === raw.evidence_signature,
  "delivery and final report do not reproduce the same immutable selected point");
  return { receipt, pin: { header, member, readValue: restored, report: verified.report, envelope } };
}

async function prepareLegacyCheckpointRearmState(db: DB, chosen: UnusedCheckpointSelection,
  cached?: PreparedLegacyCheckpointRearm): Promise<PreparedLegacyCheckpointRearm> {
  const sameOwner = chosen.recoveryKind === PRECISE_SAME_OWNER_CHECKPOINT_REARM;
  const [available] = await db.execute<Row>(sql`SELECT u.id,u.aoa_deg FROM progressive_cfd_units u
    JOIN progressive_work w ON w.id=u.work_id JOIN progressive_generations g ON g.id=w.generation_id
    JOIN sim_campaigns c ON c.id=g.campaign_id JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
    WHERE u.id=${chosen.unitId}::uuid AND c.id=${chosen.campaignId}::uuid AND g.status='active'
      AND c.current_plan_revision_id=g.plan_revision_id AND c.status IN ('active','attention','paused')
      AND w.stage=3 AND w.state IN ('gap','pending') AND u.purpose='precise' AND u.state IN ('gap','pending')
      AND u.attempts=3 AND u.lease_token IS NULL AND u.lease_owner IS NULL AND u.lease_until IS NULL
      AND NOT EXISTS(SELECT 1 FROM progressive_cfd_units sibling WHERE sibling.work_id=u.work_id
        AND sibling.aoa_deg=u.aoa_deg AND sibling.id<>u.id AND (sibling.state='leased' OR sibling.lease_token IS NOT NULL))`);
  requireLegacy(available, "unit is active, completed, superseded or no longer the exact unused legacy attempt");
  const history = await db.execute<Row>(sql`SELECT to_jsonb(a) AS attempt,to_jsonb(j) AS job,
    d.envelope,d.solver_id,d.promise_id,d.content_signature,p.status AS promise_status,
    s.revoked_at,s.instance_id,stop.epoch_id AS stop_epoch_id,stop.proof,stop.proof_signature
    FROM progressive_cfd_attempts a JOIN sim_jobs j ON j.id=a.sim_job_id
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=d.solver_id
    JOIN registered_remote_solvers s ON s.id=d.solver_id
    JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=j.id AND stop.engine_job_id=j.engine_job_id
    WHERE a.unit_id=${chosen.unitId}::uuid ORDER BY a.started_at,a.token LIMIT 4 ${cached ? sql`FOR SHARE OF a,j,d,p,s,stop` : sql``}`);
  requireLegacy(history.length === 3 && history[1].attempt.token === chosen.sourceAttemptToken &&
    history[2].attempt.token === chosen.failedAttemptToken && history[2].job.id === chosen.failedJobId,
  "requires exactly the original attempt, its one saved URANS recovery and its one unused continuation");
  const [first, source, failed] = history;
  // The failed-source exception is independent of the older cancelled shape.
  // Authenticate its complete request/report pair below before using it.
  const failedSource = sameOwner && source.job.status === "failed";
  const sourceState = failedSource ? "failed" : "cancelled";
  if (sameOwner) requireLegacy(available.aoa_deg === -5 || failedSource && available.aoa_deg === -4,
    "source-reader recovery is limited to the reviewed precise source angles");
  requireLegacy(history.every(h => h.solver_id === first.solver_id && h.revoked_at === null &&
    ["cancelled", "expired", "fulfilled"].includes(h.promise_status) && h.attempt.outcome === "failed" &&
    h.attempt.finished_at !== null && h.job.campaign_id === chosen.campaignId && h.job.ingestedAt !== null &&
    (sameOwner ? h.job.status === (h === first ? "done" : h === source ? sourceState : "failed")
      : ["done", "failed"].includes(h.job.status)) && h.job.ingest_lease_token === null &&
    (!sameOwner || h.job.ingest_lease_expires_at === null || new Date(h.job.ingest_lease_expires_at).getTime() <= Date.now())) &&
    first.attempt.active_seconds > 0 && source.attempt.active_seconds > 0 && failed.attempt.active_seconds === 0 &&
    source.job.parent_job_id === first.job.id && failed.job.parent_job_id === source.job.id,
  "original through failed child must retain the same stopped registered owner");
  const reports: PreparedLegacyCheckpointRearm["reports"] = [];
  const additionalReports: CheckpointReportPin[] = [];
  const deliveryReceipts: Row[] = [];
  for (const [index,h] of history.entries()) {
    assertProgressiveExecutionIdentity(h.job.id, h.job.engine_job_id, h.job.request_payload);
    validateProgressiveExecutionStopProof(h.proof);
    requireLegacy(h.proof.job_id === h.job.id && h.proof.fence === (sameOwner && !failedSource && index === 1 ? "cancel_marker" : "terminal_result") &&
      h.proof.ownership_basis === "recorded_execution_namespace" && analysisContentHash(h.proof) === h.proof_signature,
    "original terminal stop differs");
    const envelope = verifyProgressiveRemoteExecution(h.envelope, { executionId: h.job.id,
      solverId: h.solver_id, promiseId: h.promise_id, contentSignature: h.content_signature });
    requireLegacy(same(envelope.request, h.job.request_payload.engineRequest) &&
      same(envelope.scope, h.job.request_payload.progressive) && h.stop_epoch_id === envelope.scope.epochId, "signed assignment or stop epoch changed");
    // Retention may leave sparse progress/terminal history. Select the newest
    // original report, then authenticate its terminal stop and exact point below.
    // The unused child must still have only one retained, zero-work report.
    const rows = await db.execute<Row>(sql`SELECT sequence,content_signature,archive_bundle_id,archived_at,result_payload_hash
      FROM progressive_remote_reports WHERE sim_job_id=${h.job.id}::uuid
      ORDER BY sequence DESC LIMIT ${index === 2 ? 2 : 1} ${cached ? sql`FOR SHARE` : sql``}`);
    const header = rows[0];
    const sequence = Number(header?.sequence);
    requireLegacy(header && Number.isSafeInteger(sequence) && sequence > 0 && (index !== 2 || rows.length === 1),
      "legacy terminal history is missing or the unused child has another report");
    const cachedReport = sameOwner && index === 2 ? cached?.additionalReports?.find(r => r.report.executionId === h.job.id) : cached?.reports[index];
    const restored = cachedReport?.readValue ?? await readProgressiveReport(db, { sourceKind: "remote", executionId: h.job.id,
      sequence, contentSignature: header.content_signature }, {
      solverId: h.solver_id, promiseId: h.promise_id, assignmentSignature: h.content_signature,
    });
    const member = verifiedProgressiveReportMember(restored);
    requireLegacy(!header.archive_bundle_id || member, "archive has no canonical verified member capability");
    const verified = cachedReport ? { report: cachedReport.report, contentSignature: header.content_signature }
      : validateProgressiveRemoteReport(restored, envelope);
    if (cached) requireLegacy(cachedReport && same(cachedReport.header, header), "report custody drifted");
    requireLegacy(verified.contentSignature === header.content_signature &&
      analysisContentHash(verified.report.stopProof) === h.proof_signature && verified.report.result &&
      (sameOwner ? verified.report.status.state === ["completed", sourceState, "failed"][index]
        : ["completed", "failed"].includes(verified.report.status.state)) &&
      h.job.engine_state === verified.report.status.state &&
      h.job.completed_cases === verified.report.status.completed_cases, "signed terminal report, counters or stop differs");
    const scope = envelope.scope;
    const unit = scope.units.find(u => u.unitId === chosen.unitId && u.token === h.attempt.token);
    requireLegacy(unit && scope.recipeId === h.attempt.execution_recipe_id && scope.stage === 3 && scope.generationId === source.envelope.scope.generationId &&
      scope.targetId === source.envelope.scope.targetId && scope.epochId === source.envelope.scope.epochId,
    "original scope or attempt token changed");
    if (sameOwner) {
      const sourceCount = failedSource ? source.envelope.scope.units.length : 3;
      const total = [8, sourceCount, 1][index], completed = [8, failedSource ? sourceCount : 1, 0][index];
      requireLegacy(unit.alpha === available.aoa_deg && scope.units.length === total &&
        verified.report.status.total_cases === total && verified.report.status.completed_cases === completed &&
        verified.report.result!.state === ["completed", sourceState, "failed"][index],
      "reviewed precise execution shape, terminal state or counters changed");
      if (failedSource) {
        requireLegacy(h.job.total_cases === total, "failed-source stored total differs from its signed request and status");
        const angles = scope.units.map(u => u.alpha).sort((a, b) => a - b);
        requireLegacy(index === 0 ? same(angles, [-5, -4, -3, -2, -1, 0, 1, 2]) : index === 1
          ? same(angles, [-5]) || same(angles, [-5, -4]) : same(angles, [available.aoa_deg]),
        "failed source changed its complete reviewed angle set");
        requireLegacy(same(envelope.request.chord_lengths, source.envelope.request.chord_lengths) &&
          same(envelope.request.speeds, source.envelope.request.speeds) &&
          scope.units.every(u => first.envelope.scope.units.some((original: Row) => original.unitId === u.unitId && original.alpha === u.alpha)),
        "failed source changed original physical coordinates or angle ownership");
        // Validate the entire signed report above, including every historical
        // sibling attempt. Count physical angles, preserving genuine retry
        // history; the selected point still requires one exact generation.
        const reportedAngles = new Set(verified.report.result!.polars.flatMap(polar =>
          [...polar.points, ...(polar.attempts ?? [])].map(point => point.aoa_deg)));
        requireLegacy(reportedAngles.size === completed && (index === 2 || scope.units.every(u => reportedAngles.has(u.alpha))),
        "failed-source signed sibling evidence differs from its completed counter");
      }
      if (index === 2) {
        const report = verified.report, polar = report.result!.polars[0];
        const progress = report.status.solver_budget_progress;
        const sourceRaw = reports[1].raw;
        const reason = `continuation_source_permanent: continuation source is not restartable (saved transient ${sourceRaw.engine_case_slug}/${sourceRaw.evidence_payload.continuation_transient_subdir} is missing required constant dictionaries transportProperties; not restartable)`;
        requireLegacy(sequence === 1 && report.status.continuation_failure_kind === "permanent" &&
          typeof report.status.message === "string" && report.status.message.includes(reason) &&
          typeof h.job.error === "string" && h.job.error.includes(reason) &&
          report.result!.polars.length === 1 && polar.points.length === 0 && (polar.attempts?.length ?? 0) === 0 &&
          progress?.cases.length === 1 && progress.cases[0].aoa_deg === unit.alpha &&
          progress.cases[0].solver_active_seconds === 0 && progress.cases[0].solver_running === false,
        "child is not the exact unused missing-transportProperties source-reader failure");
        const [empty] = await db.execute<Row>(sql`SELECT
          NOT EXISTS(SELECT 1 FROM result_attempts WHERE sim_job_id=${h.job.id}::uuid) AND
          NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence WHERE attempt_token=${h.attempt.token}::uuid) AND
          NOT EXISTS(SELECT 1 FROM solver_evidence_artifacts WHERE sim_job_id=${h.job.id}::uuid) AND
          NOT EXISTS(SELECT 1 FROM progressive_remote_evidence_receipts WHERE sim_job_id=${h.job.id}::uuid) AND
          NOT EXISTS(SELECT 1 FROM progressive_cfd_runtime_progress WHERE attempt_token=${h.attempt.token}::uuid
            AND (active_seconds<>0 OR solver_running OR engine_job_id<>${h.job.id} OR limit_seconds<>${unit.activeBudgetSeconds})) AS value`);
        requireLegacy(empty?.value === true, "unused child has evidence, artifacts or a point delivery");
        additionalReports.push({ header, member, readValue: restored, report, envelope });
        continue;
      }
    }
    // A shortened attempt retains scalar metadata. Authenticate that representation
    // separately from the original application digest reproduced by the signed point.
    const rawRows = await db.execute<Row>(sql`SELECT raw.*,${attemptDigestColumns(sql`raw`, true)},e.evidence_signature,
      e.solver_active_seconds AS receipt_active_seconds,e.budget_guard_exhausted,
      ${sameOwner ? sql`(raw.evidence_archive_id IS NULL OR EXISTS (
        SELECT FROM attempt_evidence_history_projections projection
        WHERE projection.result_attempt_id=raw.id AND projection.archive_id=raw.evidence_archive_id
          AND projection.projection->>'compactSha256'=encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex')
      )) AS compact_verified,` : sql``}
      (SELECT c.state FROM result_classifications c WHERE c.result_attempt_id=raw.id
        ${sameOwner && cached ? sql`FOR SHARE` : sql``}) AS classification
      FROM progressive_cfd_evidence e JOIN result_attempts raw ON raw.id=e.result_attempt_id
      WHERE e.attempt_token=${h.attempt.token}::uuid LIMIT 2
      ${sameOwner && cached ? sql`FOR SHARE OF raw,e` : sql``}`);
    requireLegacy(rawRows.length === 1, "one exact retained attempt receipt is required");
    const raw = rawRows[0];
    const [executed] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes
      WHERE id=${h.attempt.execution_recipe_id}`);
    requireLegacy(executed && analysisContentHash({sourceRevisionId:executed.source_revision_id,recipe:executed.recipe})===executed.id &&
      executed.execution_revision_id===raw.simulation_preset_revision_id &&
      raw.simulation_preset_revision_id===h.job.simulation_preset_revision_id,
    "original execution recipe or revision changed");
    const selected = resolveProgressiveReportedPoint(verified.report.result!, { alpha: unit.alpha,
      speed: envelope.request.speeds![0], chord: envelope.request.chord_lengths![0], caseSlug: raw.engine_case_slug });
    const projectionSignature = cached ? cached.reports[index].projectionSignature : analysisContentHash(
      projectSignedProgressivePoint(selected.point, selected.polar, envelope,
        verified.report.result!.engine, verified.report.result!.mesh_recovery_version).evidencePayload);
    requireLegacy(matchesOriginalAttemptDigest(raw, raw.evidence_signature) &&
      projectionSignature === raw.evidence_signature &&
      raw.sim_job_id === h.job.id && raw.engine_job_id === h.job.id && raw.aoa_deg === unit.alpha,
    "signed report point does not reproduce its original immutable attempt");
    if (sameOwner) {
      requireLegacy(raw.compact_verified === true && raw.airfoil_id === h.job.airfoil_id &&
        raw.airfoil_id === source.job.airfoil_id, "stored point metadata or airfoil identity changed");
      requireLegacy(raw.receipt_active_seconds === h.attempt.active_seconds &&
        selected.point.solver_active_seconds === h.attempt.active_seconds,
      "selected point and immutable receipt differ from measured attempt billing");
      const delivery = await prepareCheckpointDeliveryReport(db, h, raw, selected.contentSignature, header,
        cached?.additionalReports, cached?.deliveryReceipts);
      additionalReports.push(delivery.pin);
      deliveryReceipts.push(delivery.receipt);
    }
    reports.push({ header, member, readValue: restored, projectionSignature, report: verified.report, raw, point: selected.point, envelope });
  }
  const [original, checkpoint, diagnostic] = reports;
  requireLegacy(original.raw.status === "done" && original.raw.regime === "rans" &&
    (sameOwner || original.raw.classification === "needs_urans") &&
    checkpoint.raw.id === chosen.sourceResultAttemptId &&
    checkpoint.raw.regime === "urans" && checkpoint.raw.status === "failed" && !checkpoint.raw.valid_for_polar,
  "original completed RANS and failed saved URANS must remain distinct from accepted history");
  const [plan] = await db.execute<Row>(sql`SELECT p.* FROM progressive_cfd_recovery_claims c
    JOIN progressive_cfd_recovery_plans p ON p.id=c.recovery_plan_id
    WHERE c.attempt_token=${chosen.sourceAttemptToken}::uuid AND p.unit_id=${chosen.unitId}::uuid
      AND NOT EXISTS(SELECT 1 FROM progressive_cfd_recovery_plans newer WHERE newer.unit_id=p.unit_id AND newer.ordinal>p.ordinal)`);
  requireLegacy(plan && plan.ordinal === 1 && (sameOwner || plan.reason === "needs_urans") &&
    plan.parent_job_id === first.job.id && plan.parent_attempt_token === first.attempt.token &&
    plan.diagnostic_attempt_id === original.raw.id && plan.diagnostic_signature === original.raw.evidence_signature,
  "original diagnosis no longer authorizes this exact saved recovery");
  if (sameOwner) {
    // A failed campaign attempt can contain a completed RANS point. Only the
    // two reviewed diagnoses authorize the original plan. A provisional point's
    // validity flag alone does not make it accepted CFD.
    const { raw, point } = original;
    requireLegacy(point.error == null && raw.error === null && raw.budget_guard_exhausted === false &&
      ((raw.valid_for_polar === false && raw.classification === "rejected" &&
        point.failure_disposition === "hard_solver" && plan.reason === "hard_solver") ||
       (!failedSource && raw.valid_for_polar === true && raw.classification === "needs_urans" &&
        point.failure_disposition === "none" && plan.reason === "needs_urans")),
    "completed RANS point does not match its reviewed classification and recovery plan");
    if (failedSource) requireLegacy(point.converged === false && point.unsteady === false &&
      point.solver_budget?.exhausted === false &&
      hasMeasuredCoefficientHistory(point.steady_history, "iterations") &&
      hasMeasuredCoefficientHistory(checkpoint.point.force_history, "t"),
    "failed-source recovery requires real RANS diagnostics and saved URANS history");
    const solver = source.envelope.request.solver;
    const budget = checkpoint.point.solver_budget;
    const selected = source.envelope.scope.units.find((u: Row) => u.unitId === chosen.unitId)!;
    requireLegacy(solver.flow_solver_family === "rhoPimpleFoam" && solver.force_transient === true &&
      solver.urans_fidelity === "full" && source.envelope.request.expected_engine?.distribution === "opencfd" &&
      source.envelope.request.expected_engine.version === "2606" && checkpoint.raw.budget_guard_exhausted === true &&
      budget?.version === 1 && budget.scope === "physical_case_v1" && budget.exhausted === true &&
      budget.limit_seconds === selected.activeBudgetSeconds && checkpoint.point.solver_active_seconds! > budget.limit_seconds,
    "source is not the exact measured budget-exhausted compressible full-URANS checkpoint");
  } else {
    const point = diagnostic.point;
    const slug = diagnostic.raw.engine_case_slug;
    const missing = `/data/airfoilfoam/jobs/${chosen.failedJobId}/cases/${slug}/transient`;
    requireLegacy(typeof slug === "string" && /^[A-Za-z0-9_.-]+$/.test(slug) &&
      point.error === `FileNotFoundError: [Errno 2] No such file or directory: '${missing}'` &&
      point.failure_disposition === "infrastructure" && point.solver_active_seconds === 0 &&
      point.force_history == null && point.steady_history == null && point.frame_track == null &&
      !(point.evidence_artifacts?.length) && Object.keys(point.images ?? {}).length === 0 &&
      Object.keys(point.video ?? {}).length === 0 && diagnostic.raw.status === "failed" &&
      diagnostic.raw.valid_for_polar === false && diagnostic.raw.evidence_archive_id === null &&
      diagnostic.report.status.completed_cases === 1 && diagnostic.report.status.total_cases === 1 &&
      diagnostic.report.result!.state === "failed" && diagnostic.report.result!.polars.length === 1 &&
      diagnostic.report.result!.polars[0].points.length + (diagnostic.report.result!.polars[0].attempts?.length ?? 0) === 1 &&
      (diagnostic.report.status.solver_budget_progress?.cases ?? []).every(c => c.solver_active_seconds === 0 && !c.solver_running),
    "child is not the exact zero-runtime legacy destination failure");
  }
  // Follow the exact attempt -> current archive -> artifact -> bound upload
  // indexes in production, rather than starting with the whole upload catalog.
  const archives = await db.execute<Row>(sql`SELECT u.id AS "uploadId",u.solver_id AS "sourceSolverId",
    u.source_instance_id AS "sourceInstanceId",u.engine_job_id AS "sourceJobId",u.remote_result_attempt_id AS "sourceResultAttemptId",u.remote_result_id AS "sourceResultId",
    u.canonical_result_attempt_id AS "canonicalResultAttemptId",u.canonical_result_id AS "canonicalResultId",
    u.engine_case_slug AS "engineCaseSlug",a.metadata->>'evidenceBase' AS "evidenceBase",
    u.bucket,u.object_key AS "objectKey",u.generation,u.stored_sha256 AS "storedSha256",u.stored_byte_size::float8 AS "storedByteSize",
    u.tar_sha256 AS "tarSha256",u.tar_byte_size::float8 AS "tarByteSize",u.crc32c,
    u.manifest_sha256 AS "manifestSha256",u.manifest_byte_size::float8 AS "manifestByteSize",
    u.bundled_file_count AS "bundledFileCount"
    FROM result_attempts source_raw
    JOIN solver_evidence_archives ar ON ar.result_attempt_id=source_raw.id AND ar.result_id=source_raw.result_id AND ar.state='current'
    JOIN solver_evidence_artifacts a ON a.id=ar.source_artifact_id AND a.result_attempt_id=ar.result_attempt_id
      AND a.result_id=ar.result_id AND a.sim_job_id=${source.job.id}::uuid
      AND a.sim_job_id=source_raw.sim_job_id AND a.engine_job_id=source_raw.engine_job_id
    JOIN sync_brokered_evidence_uploads u ON u.canonical_artifact_id=a.id AND u.canonical_result_attempt_id=source_raw.id
      AND u.canonical_result_attempt_id=a.result_attempt_id AND u.engine_job_id=a.engine_job_id AND u.engine_case_slug=a.engine_case_slug
    JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b.backend='gcs' AND b.bucket=u.bucket AND b.object_key=u.object_key
      AND b.generation=u.generation AND b.sha256=u.stored_sha256 AND b.byte_size=u.stored_byte_size
      AND b.uncompressed_tar_sha256=u.tar_sha256 AND b.uncompressed_tar_byte_size=u.tar_byte_size AND b.crc32c=u.crc32c
      AND b."verifiedAt" IS NOT NULL AND b.compression='zstd' AND b.mime_type='application/zstd'
    WHERE source_raw.id=${chosen.sourceResultAttemptId}::uuid
      AND u.canonical_result_id=source_raw.result_id AND u.state='bound' AND u.revoked_at IS NULL AND u.verified_at IS NOT NULL AND u.bound_at IS NOT NULL
      AND u.solver_id=${source.solver_id}::uuid AND u.source_instance_id=${source.instance_id}
      AND u.promise_id=${source.promise_id}::uuid AND u.engine_case_slug=${checkpoint.raw.engine_case_slug}
      AND a.kind='engine_bundle' AND a.mime_type='application/zstd'
      AND u.engine_job_id=${source.job.id} AND u.canonical_result_attempt_id=${chosen.sourceResultAttemptId}::uuid
      AND a.sha256=u.stored_sha256 AND a.byte_size=u.stored_byte_size
      AND a.metadata->>'manifestSha256'=u.manifest_sha256 AND (a.metadata->>'manifestByteSize')::bigint=u.manifest_byte_size
    LIMIT 2 ${cached ? sql`FOR SHARE OF u,a,source_raw,ar,b` : sql``}`);
  requireLegacy(archives.length === 1, "exact ordinary bound GCS custody is missing or superseded");
  const ordinaryArchive = { ...archives[0], memberSetSha256: chosen.expectedOrdinaryMemberSetSha256 } as OrdinaryCheckpointArchive;
  if (sameOwner) {
    const delivery = deliveryReceipts.find(r => r.result_attempt_id === checkpoint.raw.id)!;
    requireLegacy(ordinaryArchive.sourceResultAttemptId === delivery.remote_result_attempt_id &&
      ordinaryArchive.sourceResultId === delivery.remote_result_id,
    "ordinary archive changed the selected point's immutable worker-to-hub result mapping");
  }
  requireLegacy([ordinaryArchive.storedSha256,ordinaryArchive.tarSha256,ordinaryArchive.manifestSha256,ordinaryArchive.memberSetSha256].every(s => SHA.test(s)) &&
    [ordinaryArchive.uploadId,ordinaryArchive.sourceSolverId,ordinaryArchive.sourceJobId,ordinaryArchive.sourceResultAttemptId,
      ordinaryArchive.sourceResultId,ordinaryArchive.canonicalResultAttemptId,ordinaryArchive.canonicalResultId].every(id => UUID.test(id)) &&
    ordinaryArchive.bucket?.trim() && ordinaryArchive.sourceInstanceId?.trim() &&
    ordinaryArchive.objectKey === `solver-evidence/v1/sha256/${ordinaryArchive.storedSha256.slice(0,2)}/${ordinaryArchive.storedSha256}.tar.zst` &&
    /^[1-9][0-9]{0,19}$/.test(ordinaryArchive.generation) && BigInt(ordinaryArchive.generation)<2n**64n &&
    Number.isSafeInteger(ordinaryArchive.bundledFileCount) && ordinaryArchive.bundledFileCount > 0 &&
    ordinaryArchive.storedByteSize<=1024**3 && ordinaryArchive.manifestByteSize<=8*1024**2 &&
    /^[A-Za-z0-9_.-]+$/.test(ordinaryArchive.engineCaseSlug) &&
    /^[A-Za-z0-9][A-Za-z0-9_.-]*(?:\/[A-Za-z0-9][A-Za-z0-9_.-]*)*$/.test(ordinaryArchive.evidenceBase) &&
    !ordinaryArchive.evidenceBase.split("/").some((x: string) => x === "." || x === "..") && /^[A-Za-z0-9+/]{6}==$/.test(ordinaryArchive.crc32c) &&
    [ordinaryArchive.storedByteSize,ordinaryArchive.tarByteSize,ordinaryArchive.manifestByteSize].every(n => Number.isSafeInteger(n) && n > 0),
  "ordinary archive pins are incomplete");
  const [setup] = await db.execute<Row>(sql`SELECT id,signature_hash,snapshot FROM simulation_preset_revisions
    WHERE id=${checkpoint.raw.simulation_preset_revision_id}::uuid ${cached ? sql`FOR SHARE` : sql``}`);
  requireLegacy(setup && UUID.test(setup.id) && typeof setup.signature_hash === "string" && setup.signature_hash.length > 0 &&
    setup.snapshot && typeof setup.snapshot === "object" && !Array.isArray(setup.snapshot),
    "canonical source setup is missing");
  const canonicalSetup = { revisionId: setup.id, signatureHash: setup.signature_hash,
    snapshotSha256: analysisContentHash(setup.snapshot) };
  const custodyPin = analysisContentHash(json({ history, headers: reports.map(r => r.header), ordinaryArchive, canonicalSetup, plan,
    ...(sameOwner ? { additionalHeaders: additionalReports.map(r => r.header), deliveryReceipts,
      attempts: reports.map(({ raw }) => ({ id: raw.id, result: raw.result_id, classification: raw.classification,
        archive: raw.evidence_archive_id, event: raw.evidence_storage_event_id, signature: raw.evidence_signature })) } : {}) }));
  return { history, reports, ordinaryArchive, canonicalSetup, custodyPin, originalRawId: original.raw.id,
    diagnosticRawId: sameOwner ? null : diagnostic.raw.id, ...(sameOwner ? { additionalReports, deliveryReceipts } : {}) };
}

export async function recheckLegacyCheckpointRearm(db: DB, chosen: UnusedCheckpointSelection,
  prepared: Awaited<ReturnType<typeof prepareLegacyCheckpointRearm>>) {
  const current = await prepareLegacyCheckpointRearm(db, chosen, prepared);
  requireLegacy(current.custodyPin === prepared.custodyPin, "original authority or ordinary custody changed before apply");
  // Re-select all authority without re-opening remote storage. Dispatch and job
  // row locks owned by the caller fence normal report publication and claims.
  for (const r of [...prepared.reports, ...(prepared.additionalReports ?? [])]) {
    if (r.member) requireLegacy(await recheckRemoteReportMember(db, r.member), "verified archive member changed before apply");
    const [row] = await db.execute<Row>(sql`SELECT sequence,content_signature,archive_bundle_id,archived_at,result_payload_hash
      FROM progressive_remote_reports WHERE sim_job_id=${r.envelope.scope.executionId}::uuid
        AND sequence=${Number(r.header.sequence)} FOR SHARE`);
    requireLegacy(row && same(row, r.header), "signed report custody changed before apply");
  }
  const [extra] = await db.execute<Row>(sql`SELECT
    EXISTS(SELECT 1 FROM solver_evidence_artifacts WHERE sim_job_id=${chosen.failedJobId}::uuid) OR
    EXISTS(SELECT 1 FROM force_history WHERE result_attempt_id=${prepared.diagnosticRawId}::uuid) OR
    EXISTS(SELECT 1 FROM progressive_cfd_units sibling JOIN progressive_cfd_units selected ON selected.id=${chosen.unitId}::uuid
      WHERE sibling.work_id=selected.work_id AND sibling.aoa_deg=selected.aoa_deg AND sibling.id<>selected.id AND
        (sibling.state='leased' OR sibling.lease_token IS NOT NULL OR EXISTS(SELECT 1 FROM progressive_cfd_attempts later
          WHERE later.unit_id=sibling.id AND later.started_at>=${prepared.history[2].attempt.started_at}::timestamptz))) AS measured`);
  requireLegacy(extra?.measured === false, "child has physical artifacts or history");
}

export async function proveLegacyCheckpointUsable(chosen: UnusedCheckpointSelection,
  prepared: Awaited<ReturnType<typeof prepareLegacyCheckpointRearm>>, verifier: LegacyCheckpointLiveVerifier | undefined,
  manual: SavedCheckpointConfirmation | undefined) {
  requireLegacy(typeof verifier === "function" && manual, "authenticated live checkpoint verifier and separate manual confirmation are required");
  const request: LegacyCheckpointLiveRequest = { version: 1, kind: "legacy-checkpoint-live-request-v1", nonce: randomUUID(),
    selection: chosen, ordinaryArchive: prepared.ordinaryArchive, canonicalSetup: prepared.canonicalSetup,
    expectedDeployment: chosen.expectedDeployment! };
  const lease = await verifier(request);
  try {
  requireLegacy(lease && typeof lease.release === "function" && typeof lease.assertActive === "function", "live verifier must retain its source/deployment lock lease");
  lease.assertActive();
  const proof = lease.proof as Row;
  const source = prepared.history[1], raw = prepared.reports[1].raw;
  requireLegacy(proof?.version === 1 && proof.kind === "ordinary-archive-local-usability" && proof.state === "already-present" && proof.nonce === request.nonce &&
    same(proof.deployment, request.expectedDeployment) && same(proof.archive, request.ordinaryArchive) &&
    Date.parse(proof.checkedAt) <= Date.now() && Date.now()-Date.parse(proof.checkedAt) <= 15*60*1000 &&
    proof.source?.solverId === source.solver_id && proof.source.jobId === source.job.id && proof.source.resultAttemptId === request.ordinaryArchive.sourceResultAttemptId &&
    proof.source.canonicalResultAttemptId === raw.id &&
    proof.source.caseSlug === raw.engine_case_slug && proof.source.evidenceBase === request.ordinaryArchive.evidenceBase && proof.source.transientSubdir === raw.evidence_payload.continuation_transient_subdir &&
    proof.source.restoredArchivePath === `/data/airfoilfoam/jobs/${source.job.id}/cases/${raw.engine_case_slug}/${request.ordinaryArchive.evidenceBase}/engine_evidence.tar.zst` &&
    proof.source.manifestPostPath === `/data/airfoilfoam/jobs/${source.job.id}/cases/${raw.engine_case_slug}/${raw.evidence_payload.continuation_transient_subdir}` &&
    proof.source.sourceInstanceId === request.ordinaryArchive.sourceInstanceId &&
    typeof proof.source.setupRevisionId === "string" && UUID.test(proof.source.setupRevisionId) &&
    proof.source.canonicalSetup && typeof proof.source.canonicalSetup === "object" &&
    same(proof.source.canonicalSetup, request.canonicalSetup) &&
    proof.source.canonicalSetup.revisionId === raw.simulation_preset_revision_id &&
    typeof proof.source.setupSnapshotSha256 === "string" && SHA.test(proof.source.setupSnapshotSha256) &&
    proof.source.assignmentSignature === source.content_signature &&
    manual.readerBuildId === proof.deployment.engine.build_id &&
    ["family","distribution","version","numerics_revision","adapter_contract_version"].every(k =>
      proof.deployment.engine[k] === source.envelope.request.expected_engine[k]) &&
    typeof proof.verification?.stagedTransientSubdir === "string" && /^transient[A-Za-z0-9_-]*$/.test(proof.verification.stagedTransientSubdir) &&
    ["jobs","job","lock"].every(k => Number.isSafeInteger(proof.owner?.[k]?.device) && proof.owner[k].device>=0 &&
      Number.isSafeInteger(proof.owner[k].inode) && proof.owner[k].inode>0) &&
    proof.verification?.sourceRequestSha256 === analysisContentHash(source.envelope.request) &&
    proof.verification.ranCfd === false && proof.verification.checkpointReader === "stage_continuation_case" &&
    proof.verification.missingMemberCount === 0 && proof.verification.authenticatedMemberCount === request.ordinaryArchive.bundledFileCount + 1 &&
    proof.verification.memberSetSha256 === request.ordinaryArchive.memberSetSha256 &&
    SHA.test(proof.verification.sourceRequestFileSha256) &&
    (["storedSha256","storedByteSize","tarSha256","tarByteSize","manifestSha256","manifestByteSize","crc32c"] as const).every(k =>
      proof.verification[k] === request.ordinaryArchive[k]) &&
    Number.isFinite(proof.verification.transientStart) && Number.isFinite(proof.verification.resumeFrom) &&
    proof.verification.resumeFrom > proof.verification.transientStart,
  "fresh live proof differs from its challenge, canonical deployment, original request, archive or actual saved trajectory");
  return { proof, assertActive: lease.assertActive.bind(lease), release: lease.release.bind(lease) };
  } catch (error) {
    if (typeof lease?.release === "function") await lease.release("refused");
    throw error;
  }
}
