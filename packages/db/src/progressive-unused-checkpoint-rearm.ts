import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { EngineExecutionStopProof, PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { progressiveCheckpointOwnerSql } from "./progressive-checkpoint-authority";
import { progressiveCfdNoAcceptedHistoryAndSettledSql } from "./progressive-attempt-budget";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import { normalizeProgressiveMaterialDomainRecoveryRecipe } from "./progressive-cfd-numerical-recovery";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { validateProgressiveRemoteReport } from "./progressive-remote-report";
import { readProgressiveReport, recheckRemoteReportMember, verifiedProgressiveReportMember } from "./progressive-report-reader";
import type { DB } from "./client";
import { LEGACY_CHECKPOINT_REARM, PRECISE_SAME_OWNER_CHECKPOINT_REARM, assertCheckpointDeployment, prepareLegacyCheckpointRearm,
  recheckLegacyCheckpointRearm, proveLegacyCheckpointUsable, checkpointRearmTransaction,
  type CanonicalCheckpointDeployment, type LegacyCheckpointLiveVerifier } from "./progressive-legacy-checkpoint-rearm";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const SHA = /^[a-f0-9]{64}$/;
const REARMED = "Explicitly rearmed unused cross-host checkpoint allocation v1:";
const CHECKPOINT_CONFIRMATION_MAX_AGE_MS = 15 * 60 * 1000;
const MAX_UNUSED_REPORTS = 64;
const MAX_UNUSED_REPORT_BYTES = 1024 * 1024;
// Raw SQL uses stored snake_case names (unlike Drizzle's mapped schema rows).
type StoredRow = Record<string, any>;

export class ProgressiveCheckpointRearmRefused extends Error {}
function requireProof(value: unknown, reason: string): asserts value {
  if (!value) throw new ProgressiveCheckpointRearmRefused(reason);
}

export interface UnusedCheckpointSelection {
  campaignId: string;
  unitId: string;
  sourceAttemptToken: string;
  sourceResultAttemptId: string;
  failedAttemptToken: string;
  failedJobId: string;
  expectedExtensionSeconds: number;
  recoveryKind?: typeof LEGACY_CHECKPOINT_REARM | typeof PRECISE_SAME_OWNER_CHECKPOINT_REARM;
  expectedDeployment?: CanonicalCheckpointDeployment;
  expectedOrdinaryMemberSetSha256?: string;
}
export interface UnusedCheckpointManifest {
  version: 1;
  selection: UnusedCheckpointSelection;
  stateSignature: string;
  signature: string;
}

/** An explicit operator attestation to a separately retained engine/readback
 * check. This API does not inspect files, restore archives or mint that proof.
 * An archive pointer or a claim that the source used to exist is insufficient. */
export interface SavedCheckpointConfirmation {
  kind: "operator-verified-local-checkpoint-v1";
  operator: string;
  evidenceRef: string;
  evidenceSha256: string;
  checkedAt: string;
  readerBuildId: string;
  sourceJobId: string;
  sourceResultAttemptId: string;
  sourceEvidenceSignature: string;
  sourceSolverId: string | null;
  engineCaseSlug: string;
  transientSubdir: string;
}

function selection(input: UnusedCheckpointSelection) {
  requireProof(input && [input.campaignId, input.unitId, input.sourceAttemptToken,
    input.sourceResultAttemptId, input.failedAttemptToken, input.failedJobId]
    .every(id => typeof id === "string" && UUID.test(id)), "Exact checkpoint recovery identities are required");
  requireProof(input.expectedExtensionSeconds === PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
    "Recovery cannot grant or change a continuation allowance");
  requireProof(input.recoveryKind === undefined || input.recoveryKind === LEGACY_CHECKPOINT_REARM ||
    input.recoveryKind === PRECISE_SAME_OWNER_CHECKPOINT_REARM,
    "Unknown checkpoint recovery kind");
  if (input.recoveryKind === LEGACY_CHECKPOINT_REARM || input.recoveryKind === PRECISE_SAME_OWNER_CHECKPOINT_REARM) {
    assertCheckpointDeployment(input.expectedDeployment);
    requireProof(SHA.test(input.expectedOrdinaryMemberSetSha256 ?? ""), "Exact reviewed ordinary manifest member-set pin is required");
  }
  else requireProof(input.expectedDeployment === undefined && input.expectedOrdinaryMemberSetSha256 === undefined,
    "Deployment pins require an explicit closed-proof checkpoint recovery kind");
  return { ...input };
}

function stopped(value: unknown, signature: unknown, jobId: string) {
  const proof = value as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  requireProof(proof.job_id === jobId && proof.ownership_basis === "recorded_execution_namespace" &&
    proof.fence === "terminal_result" && analysisContentHash(proof) === signature,
  "Exact authenticated terminal stop is required");
}

function ownedRequest(job: Record<string, any>, dispatch: Record<string, any> | undefined) {
  const payload = job.request_payload;
  assertProgressiveExecutionIdentity(job.id, job.engine_job_id, payload);
  const scope = validateProgressiveExecutionScope(payload.engineRequest as PolarRequest, payload.progressive);
  if (dispatch) {
    const sealed = verifyProgressiveRemoteExecution(dispatch.envelope, {
      executionId: job.id, solverId: dispatch.solver_id,
      promiseId: dispatch.promise_id, contentSignature: dispatch.content_signature,
    });
    requireProof(canonicalAnalysisJson(sealed.request) === canonicalAnalysisJson(payload.engineRequest) &&
      canonicalAnalysisJson(sealed.scope) === canonicalAnalysisJson(scope), "Remote checkpoint execution changed its signed scope");
  } else requireProof(!Object.hasOwn(payload, "remoteProgressiveExecution"), "Checkpoint source authority is ambiguous");
  return scope;
}

function unusedReport(report: ReturnType<typeof validateProgressiveRemoteReport>["report"],
  assignment: ReturnType<typeof verifyProgressiveRemoteExecution>, singleArchivedReport = false): boolean {
  const polar = report.result?.polars[0];
  const progress = report.status.solver_budget_progress;
  // jobs.build_polars emits a condition shell even before the first case runs.
  // Admit only that exact archived terminal shape, never omitted evidence arrays
  // or unknown fields. FluidProperties.nu gives kinematic viscosity precedence.
  const fluid = assignment.request.fluid;
  const nu = fluid?.kinematic_viscosity ?? (fluid?.dynamic_viscosity ?? 1.81e-5) / (fluid?.density ?? 1.225);
  const emptyArchivedShell = singleArchivedReport && report.sequence === 1 &&
    assignment.scope.units.length === 1 && report.status.total_cases === 1 && report.status.state === "failed" &&
    report.status.continuation_failure_kind === "permanent" && report.result?.state === "failed" &&
    report.result.polars.length === 1 && polar !== undefined && Object.keys(polar).length === 7 &&
    ["attempts", "points", "chord", "mach", "rans_precalc_promotion", "reynolds", "speed"]
      .every(key => Object.hasOwn(polar, key)) &&
    Array.isArray(polar.points) && polar.points.length === 0 &&
    Array.isArray(polar.attempts) && polar.attempts.length === 0 &&
    polar.chord === assignment.request.chord_lengths![0] && polar.speed === assignment.request.speeds![0] &&
    Number.isFinite(nu) && nu > 0 && Number.isFinite(polar.reynolds) && polar.reynolds > 0 &&
    polar.reynolds === polar.speed * polar.chord / nu && polar.mach === null && polar.rans_precalc_promotion === null &&
    progress?.cases.length === 1;
  return report.status.completed_cases === 0 &&
    (report.result === null || report.result.polars.length === 0 || emptyArchivedShell) &&
    (progress == null || progress.cases.every(
      c => c.solver_active_seconds === 0 && c.solver_running === false));
}

/** Only SQL representations are read here. In particular, rechecking a prepared
 * cold report under the recovery locks must never call the archive reader. */
async function unusedReportHistory(db: DB, jobId: string, lock = false) {
  const rows = await db.execute<StoredRow>(sql`SELECT sequence,content_signature,archive_bundle_id,
    archived_at::text AS archived_at,result_payload_hash,
    octet_length(report::text) AS representation_bytes,
    CASE WHEN octet_length(report::text)<=${MAX_UNUSED_REPORT_BYTES}
      THEN encode(sha256(convert_to(report::text,'UTF8')),'hex') END AS representation_sha256
    FROM progressive_remote_reports WHERE sim_job_id=${jobId}::uuid
    ORDER BY sequence LIMIT ${MAX_UNUSED_REPORTS + 1} ${lock ? sql`FOR SHARE` : sql``}`);
  requireProof(rows.length > 0 && rows.length <= MAX_UNUSED_REPORTS && rows.every(row =>
    row.result_payload_hash === null && Number.isSafeInteger(Number(row.representation_bytes)) &&
    Number(row.representation_bytes) > 0 && Number(row.representation_bytes) <= MAX_UNUSED_REPORT_BYTES &&
    SHA.test(row.representation_sha256) &&
    ((row.archive_bundle_id === null && row.archived_at === null) ||
      (row.archive_bundle_id !== null && row.archived_at !== null))),
  "Original signed zero-work report history is unavailable or exceeds the recovery bound");
  requireProof(rows.every((row, index) => Number(row.sequence) === index + 1),
    "Signed report history contains work, missing sequences or changed evidence");
  return rows;
}

/** Authenticate the full bounded history before opening the recovery transaction.
 * Short headers are representation pins, never proof that no physical work ran. */
async function prepareUnusedCrossHostReports(db: DB, chosen: UnusedCheckpointSelection) {
  const [dispatch] = await db.execute<StoredRow>(sql`SELECT * FROM progressive_remote_dispatches
    WHERE sim_job_id=${chosen.failedJobId}::uuid`);
  if (!dispatch) return null;
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
    executionId: chosen.failedJobId, solverId: String(dispatch.solver_id),
    promiseId: String(dispatch.promise_id), contentSignature: String(dispatch.content_signature),
  });
  const history = await unusedReportHistory(db, chosen.failedJobId);
  // Opening our own transaction later does not release locks already owned by
  // a caller transaction. Keep DB-only callers, but refuse before any cold I/O.
  requireProof(!history.some(pin => pin.archive_bundle_id !== null) || !is(db, PgTransaction),
    "Archived checkpoint reports must be prepared outside a caller transaction");
  // The extra inventory row above detects an over-bound history without loading
  // its bodies. Warm originals are fetched only after that count/size check.
  const warm = history.some(pin => pin.archive_bundle_id === null)
    ? await db.execute<StoredRow>(sql`SELECT sequence,content_signature,
      CASE WHEN octet_length(report::text)<=${MAX_UNUSED_REPORT_BYTES} THEN report END AS report
      FROM progressive_remote_reports WHERE sim_job_id=${chosen.failedJobId}::uuid
        AND archive_bundle_id IS NULL AND archived_at IS NULL AND result_payload_hash IS NULL
      ORDER BY sequence LIMIT ${MAX_UNUSED_REPORTS}`) : [];
  const reports = [];
  for (const pin of history) {
    const inlineReport = warm.find(row => row.sequence === pin.sequence && row.content_signature === pin.content_signature)?.report;
    const restored = pin.archive_bundle_id === null ? inlineReport : await readProgressiveReport(db, {
      sourceKind: "remote", executionId: chosen.failedJobId,
      sequence: Number(pin.sequence), contentSignature: pin.content_signature,
    }, { solverId: String(dispatch.solver_id), promiseId: String(dispatch.promise_id),
      assignmentSignature: String(dispatch.content_signature) }, { maxArchiveReportBytes: MAX_UNUSED_REPORT_BYTES });
    const member = verifiedProgressiveReportMember(restored);
    requireProof(pin.archive_bundle_id === null || member && member.bundleId === pin.archive_bundle_id &&
      member.identity.reportByteSize <= MAX_UNUSED_REPORT_BYTES,
    "Original signed zero-work report lacks exact verified archive custody");
    const verified = validateProgressiveRemoteReport(restored, envelope);
    requireProof(verified.contentSignature === pin.content_signature &&
      verified.report.sequence === Number(pin.sequence) && unusedReport(verified.report, envelope,
        history.length === 1 && pin.archive_bundle_id !== null && Boolean(member)),
    "Signed report history contains work, missing sequences or changed evidence");
    reports.push({ pin, verified, member });
  }
  return { envelope, reports };
}

/** Explicit operator action only; no scheduler/maintenance caller. Preview is
 * read-only. Apply reuses the same allocation and retains every failed attempt.
 * One prior continuation is allowed, so a second unused failure cannot become
 * an unlimited retry loop. FAST rearm is refused: its existing claim ceiling
 * does not admit another extension claim without a separate policy change. */
export async function rearmUnusedProgressiveCheckpoint(
  db: DB,
  input: UnusedCheckpointSelection,
  options: { apply?: boolean; manifest?: UnusedCheckpointManifest; checkpoint?: SavedCheckpointConfirmation;
    verifyLegacyCheckpoint?: LegacyCheckpointLiveVerifier } = {},
) {
  const chosen = selection(input);
  if (options.apply) requireProof(options.manifest && options.checkpoint,
    "Apply requires a reviewed preview manifest and a separately verified saved checkpoint");
  if (options.manifest) {
    const m = options.manifest;
    requireProof(m.version === 1 && SHA.test(m.stateSignature) && SHA.test(m.signature) &&
      canonicalAnalysisJson(m.selection) === canonicalAnalysisJson(chosen) &&
      analysisContentHash({ version: 1, selection: chosen, stateSignature: m.stateSignature }) === m.signature,
    "Recovery manifest changed");
  }
  const legacy = chosen.recoveryKind === LEGACY_CHECKPOINT_REARM;
  const sameOwner = chosen.recoveryKind === PRECISE_SAME_OWNER_CHECKPOINT_REARM;
  const preparedReports = !legacy && !sameOwner ? await prepareUnusedCrossHostReports(db, chosen) : null;
  const preparedLegacy = legacy || sameOwner ? await prepareLegacyCheckpointRearm(db, chosen) : null;
  const liveLease = preparedLegacy && options.apply
    ? await proveLegacyCheckpointUsable(chosen, preparedLegacy, options.verifyLegacyCheckpoint, options.checkpoint) : null;
  let committed = false;
  try {
  const result = await checkpointRearmTransaction(db, async tx => {
    const [epoch] = await tx.execute<StoredRow>(sql`SELECT id FROM calculation_epochs WHERE current ${options.apply ? sql`FOR SHARE` : sql``}`);
    requireProof(epoch, "Current calculation epoch is missing");
    if (options.apply) await acquireProgressiveAdmissionLock(tx);
    const [campaign] = await tx.execute<StoredRow>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
      WHERE id=${chosen.campaignId}::uuid ${options.apply ? sql`FOR UPDATE` : sql``}`);
    requireProof(campaign && ["active", "attention", "paused"].includes(String(campaign.status)), "Campaign does not accept recovery");
    const [scope] = await tx.execute<StoredRow>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
      generation.id AS generation_id,generation.epoch_id,generation.plan_revision_id,generation.status,
      ${effectiveProgressiveStageSql()} AS effective_stage,${progressiveCfdUnitRecipeSql()} AS claim_recipe
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE unit.id=${chosen.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
      ${options.apply ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
    requireProof(scope && scope.epoch_id === epoch.id && scope.status === "active" &&
      scope.plan_revision_id === campaign.current_plan_revision_id && scope.effective_stage === 3,
    "Checkpoint recovery is outside the current precise scope");
    const unit = scope.unit as Record<string, any>, work = scope.work as Record<string, any>;
    requireProof(work.stage === 3 && ["pending", "gap"].includes(work.state) && unit.purpose === "precise" &&
      unit.attempts >= 2 && unit.attempts < 5 && unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null &&
      unit.active_budget_seconds === PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds &&
      (legacy ? unit.active_seconds > 0 : unit.active_seconds >= unit.active_budget_seconds),
    "Only an unleased precise allocation below the existing claim ceiling can be rearmed");
    const attempts = await tx.execute<StoredRow>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${chosen.unitId}::uuid
      ORDER BY started_at,token ${options.apply ? sql`FOR UPDATE` : sql``}`);
    const source = attempts.find(a => a.token === chosen.sourceAttemptToken);
    const failed = attempts.find(a => a.token === chosen.failedAttemptToken);
    requireProof(source && failed && failed.sim_job_id === chosen.failedJobId && failed.outcome === "failed" &&
      failed.finished_at !== null && Number(failed.active_seconds) === 0 && source.outcome === "failed" &&
      source.finished_at !== null && Number(source.active_seconds) > 0 && attempts.at(-1)?.token === failed.token &&
      attempts.length === unit.attempts && !attempts.some(a => a.outcome === "running" || a.finished_at === null),
    "Failed continuation is not the latest stopped zero-work attempt");
    // Exactly one attempt after the approved source; a later claim, even with
    // no job yet, closes this original recovery forever.
    requireProof(attempts.slice(attempts.findIndex(a => a.token === source.token) + 1).length === 1,
    "Allocation already has another continuation or later claim");
    requireProof(Math.abs(attempts.reduce((seconds, a) => seconds + Number(a.active_seconds), 0) - Number(unit.active_seconds)) < 0.000001,
    "Accumulated runtime differs from the original attempt accounting");
    const jobs = await tx.execute<StoredRow>(sql`SELECT * FROM sim_jobs WHERE id IN (${source.sim_job_id}::uuid,${chosen.failedJobId}::uuid)
      ORDER BY id ${options.apply ? sql`FOR UPDATE` : sql``}`);
    const sourceJob = jobs.find(j => j.id === source.sim_job_id), failedJob = jobs.find(j => j.id === chosen.failedJobId);
    requireProof(sourceJob && failedJob && [sourceJob, failedJob].every(j =>
      (sameOwner && j.id === sourceJob.id ? j.status === preparedLegacy!.history[1].job.status && j.engine_state === j.status
        : j.status === "failed" && j.engine_state === "failed") &&
      j.ingestedAt !== null && j.campaign_id === chosen.campaignId &&
      j.ingest_lease_token === null),
    "Source or child is not terminal ingested work without a competing writer");
    const [extension] = await tx.execute<StoredRow>(sql`SELECT * FROM progressive_cfd_budget_extensions WHERE unit_id=${chosen.unitId}::uuid
      ${options.apply ? sql`FOR UPDATE` : sql``}`);
    requireProof(extension && extension.source_attempt_token === chosen.sourceAttemptToken &&
      extension.source_result_attempt_id === chosen.sourceResultAttemptId &&
      extension.source_engine_job_id === sourceJob.id && extension.extension_seconds === chosen.expectedExtensionSeconds &&
      ["progressive-precise-budget-extension-v1", "progressive-precise-budget-legacy-recovery-v1"].includes(String(extension.policy_version)),
    "The original approved allocation changed");
    const dispatches = await tx.execute<StoredRow>(sql`SELECT d.*,p.id AS valid_promise_id,s.id AS valid_solver_id,
      p.status AS promise_status,s.revoked_at FROM progressive_remote_dispatches d
      LEFT JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=d.solver_id
      LEFT JOIN registered_remote_solvers s ON s.id=d.solver_id
      WHERE d.sim_job_id IN (${sourceJob.id}::uuid,${failedJob.id}::uuid)
      ORDER BY d.sim_job_id ${options.apply ? sql`FOR SHARE OF d` : sql``}`);
    const sourceDispatch = dispatches.find(d => d.sim_job_id === sourceJob.id);
    const failedDispatch = dispatches.find(d => d.sim_job_id === failedJob.id);
    requireProof((legacy || sameOwner || (sourceDispatch?.solver_id ?? null) !== (failedDispatch?.solver_id ?? null)) &&
      dispatches.every(d => d.valid_solver_id === d.solver_id && d.valid_promise_id === d.promise_id &&
        d.revoked_at === null && ["cancelled", "expired", "fulfilled"].includes(String(d.promise_status))),
    "Failure was not an exact settled cross-host continuation");
    const originalScope = ownedRequest(sourceJob, sourceDispatch), childScope = ownedRequest(failedJob, failedDispatch);
    const originalUnit = originalScope.units.find(u => u.unitId === chosen.unitId && u.token === source.token);
    const childUnit = childScope.units[0], continuation = childScope.continuation;
    requireProof(originalUnit && originalUnit.alpha === Number(unit.aoa_deg) && childScope.units.length === 1 &&
      childUnit.unitId === chosen.unitId && childUnit.token === failed.token && childUnit.alpha === originalUnit.alpha &&
      [originalScope, childScope].every(s => s.epochId === epoch.id && s.generationId === scope.generation_id &&
        s.targetId === work.target_id && s.stage === 3) &&
      originalScope.recipeId === source.execution_recipe_id && childScope.recipeId === source.execution_recipe_id &&
      failed.execution_recipe_id === source.execution_recipe_id && failedJob.parent_job_id === sourceJob.id &&
      continuation?.extensionId === chosen.unitId && continuation.sourceResultAttemptId === chosen.sourceResultAttemptId &&
      continuation.engineJobId === sourceJob.id && continuation.engineCaseSlug === extension.source_engine_case_slug &&
      continuation.extensionSeconds === extension.extension_seconds &&
      childUnit.activeBudgetSeconds === (legacy
        ? Math.min(Number(extension.extension_seconds), Number(unit.active_budget_seconds) + Number(extension.extension_seconds) - Number(unit.active_seconds))
        : Number(unit.active_budget_seconds) + Number(extension.extension_seconds) - Number(unit.active_seconds)),
    "Continuation changed its original source, scope, recipe or unspent allocation");
    if (sameOwner) {
      // The first point spent part of the initial grant. Only accumulated
      // measurements allow floating-point drift. The child grant above and
      // each signed physical-case limit must still match exactly.
      const firstUnit = preparedLegacy!.reports[0].envelope.scope.units.find(u => u.unitId === chosen.unitId);
      requireProof(firstUnit?.activeBudgetSeconds === unit.active_budget_seconds &&
        Math.abs(originalUnit.activeBudgetSeconds + Number(attempts[0].active_seconds) - unit.active_budget_seconds) < 0.000001 &&
        unit.active_seconds > unit.active_budget_seconds,
      "The full URANS timeout must exceed the remaining original precise allowance");
    }
    const stops = await tx.execute<StoredRow>(sql`SELECT * FROM progressive_cfd_execution_stops
      WHERE sim_job_id IN (${sourceJob.id}::uuid,${failedJob.id}::uuid) ORDER BY sim_job_id
      ${options.apply ? sql`FOR SHARE` : sql``}`);
    for (const job of [sourceJob, failedJob]) {
      const proof = stops.find(s => s.sim_job_id === job.id);
      requireProof(proof && proof.epoch_id === epoch.id && proof.engine_job_id === job.id, "Exact terminal stop is missing");
      if (sameOwner && job.id === sourceJob.id && sourceJob.status === "cancelled") {
        validateProgressiveExecutionStopProof(proof.proof);
        requireProof(proof.proof.job_id === job.id && proof.proof.fence === "cancel_marker" &&
          proof.proof.ownership_basis === "recorded_execution_namespace" &&
          analysisContentHash(proof.proof) === proof.proof_signature, "Exact authenticated cancelled-source stop is required");
      } else stopped(proof.proof, proof.proof_signature, job.id);
    }
    if (!legacy && !sameOwner) requireProof(Number(failedJob.completed_cases) === 0 &&
      String(failedJob.error).includes("continuation_source_permanent:") &&
      String(failedJob.error).includes("continuation source case directory not found"),
    "Continuation did not fail before physical work on the wrong host");
    const reportPins: Array<{ sequence: number; contentSignature: string; representation: StoredRow;
      archiveMember?: ReturnType<typeof verifiedProgressiveReportMember> }> = [];
    if (!legacy && !sameOwner) requireProof(Boolean(failedDispatch) === Boolean(preparedReports),
      "Signed report owner changed during recovery preparation");
    if (failedDispatch && !legacy && !sameOwner) {
      const reports = await unusedReportHistory(tx, failedJob.id, Boolean(options.apply));
      const sealed = verifyProgressiveRemoteExecution(failedDispatch.envelope, {
        executionId: failedJob.id, solverId: String(failedDispatch.solver_id),
        promiseId: String(failedDispatch.promise_id), contentSignature: String(failedDispatch.content_signature),
      });
      requireProof(preparedReports && canonicalAnalysisJson(sealed) === canonicalAnalysisJson(preparedReports.envelope) &&
        canonicalAnalysisJson(reports) === canonicalAnalysisJson(preparedReports.reports.map(row => row.pin)),
      "Signed report custody changed during recovery preparation");
      const verifiedReports = [];
      for (const { pin, verified, member } of preparedReports.reports) {
        if (member) requireProof(await recheckRemoteReportMember(tx, member, Boolean(options.apply)),
          "Verified zero-work report archive member changed during recovery preparation");
        reportPins.push({ sequence: verified.report.sequence, contentSignature: verified.contentSignature,
          representation: pin, ...(member ? { archiveMember: member } : {}) });
        verifiedReports.push(verified);
      }
      const verified = verifiedReports.at(-1)!;
      requireProof(verified.report.status.state === "failed" &&
        verified.report.status.continuation_failure_kind === "permanent" && verified.report.status.completed_cases === 0 &&
        verified.report.result?.state === "failed" && unusedReport(verified.report, sealed,
          preparedReports.reports.length === 1 && Boolean(preparedReports.reports[0].member)) &&
        analysisContentHash(verified.report.stopProof) === stops.find(s => s.sim_job_id === failedJob.id)?.proof_signature,
      "Signed terminal report does not prove the exact unused failed continuation");
    }
    const [raw] = await tx.execute<StoredRow>(sql`SELECT raw.*,${attemptDigestColumns(sql`raw`, true)},receipt.evidence_signature
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      WHERE raw.id=${chosen.sourceResultAttemptId}::uuid AND receipt.attempt_token=${chosen.sourceAttemptToken}::uuid
      ${options.apply ? sql`FOR SHARE OF raw,receipt` : sql``}`);
    requireProof(raw && matchesOriginalAttemptDigest(raw, extension.source_evidence_signature) &&
      raw.evidence_signature === extension.source_evidence_signature && raw.sim_job_id === sourceJob.id &&
      raw.airfoil_id === sourceJob.airfoil_id && failedJob.airfoil_id === sourceJob.airfoil_id &&
      raw.engine_job_id === sourceJob.id && raw.engine_case_slug === extension.source_engine_case_slug &&
      raw.aoa_deg === originalUnit.alpha && raw.regime === "urans" && raw.status === "failed" && raw.valid_for_polar === false &&
      raw.evidence_payload?.fidelity === "urans_full" &&
      (String(raw.error).includes("stopped by the wall-clock budget guard") ||
        (raw.quality_warnings as string[] | null)?.includes("stopped by the wall-clock budget guard")),
    "Original checkpoint attempt custody or scientific identity changed");
    const [recipe] = await tx.execute<StoredRow>(sql`SELECT recipe.*,
      EXISTS(SELECT 1 FROM progressive_generation_targets scope
        WHERE scope.generation_id=${scope.generation_id}::uuid AND scope.target_id=${work.target_id}
          AND scope.revision_id=recipe.source_revision_id AND EXISTS(SELECT 1 FROM polar_analysis_targets target
            WHERE target.id=scope.target_id AND target.airfoil_id=${sourceJob.airfoil_id}::uuid)) AS current_target
      FROM progressive_cfd_execution_recipes recipe WHERE recipe.id=${source.execution_recipe_id}`);
    requireProof(recipe && recipe.current_target === true &&
      analysisContentHash({ sourceRevisionId: recipe.source_revision_id, recipe: recipe.recipe }) === recipe.id &&
      canonicalAnalysisJson(normalizeProgressiveMaterialDomainRecoveryRecipe(recipe.recipe)) ===
        canonicalAnalysisJson(normalizeProgressiveMaterialDomainRecoveryRecipe(scope.claim_recipe)) &&
      recipe.execution_revision_id === raw.simulation_preset_revision_id &&
      raw.simulation_preset_revision_id === sourceJob.simulation_preset_revision_id &&
      failedJob.simulation_preset_revision_id === sourceJob.simulation_preset_revision_id,
    "Original checkpoint recipe or current target revision changed");
    const solver = sourceJob.request_payload.engineRequest.solver;
    requireProof(solver?.force_transient === true && solver.transient_fallback === true && solver.urans_fidelity === "full" &&
      ["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(String(solver.flow_solver_family)) &&
      recipe.recipe.timeCoordinate !== "local_pseudo_time_iterations",
    "Original request is not a supported physical-time checkpoint continuation");
    const transient = (raw.evidence_payload as Record<string, unknown> | null)?.continuation_transient_subdir;
    requireProof(typeof transient === "string" && /^[A-Za-z0-9_-]+$/.test(transient), "Exact saved transient identity is unavailable");
    const provisionalId = preparedLegacy?.reports[0].raw.classification === "needs_urans" ? preparedLegacy.originalRawId : null;
    const [safe] = await tx.execute<StoredRow>(sql`SELECT
      NOT EXISTS(SELECT 1 FROM result_attempts a WHERE a.sim_job_id=${failedJob.id}::uuid
        ${preparedLegacy?.diagnosticRawId ? sql`AND a.id<>${preparedLegacy.diagnosticRawId}::uuid` : sql``}) AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence e WHERE e.attempt_token=${failed.token}::uuid
        ${preparedLegacy?.diagnosticRawId ? sql`AND e.result_attempt_id<>${preparedLegacy.diagnosticRawId}::uuid` : sql``}) AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence e WHERE e.attempt_token=${source.token}::uuid
        AND e.result_attempt_id<>${chosen.sourceResultAttemptId}::uuid) AND
      NOT EXISTS(SELECT 1 FROM result_attempts extra WHERE extra.sim_job_id=${sourceJob.id}::uuid
        AND extra.aoa_deg=${unit.aoa_deg} AND extra.id<>${chosen.sourceResultAttemptId}::uuid) AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_runtime_progress p WHERE p.attempt_token=${failed.token}::uuid AND
        (p.active_seconds<>0 OR p.engine_job_id<>${failedJob.id})) AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts a JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
        JOIN result_attempts r ON r.id=e.result_attempt_id LEFT JOIN result_classifications c ON c.result_attempt_id=r.id
        LEFT JOIN result_review_verdicts review ON review.result_id=r.result_id AND review."revokedAt" IS NULL
        WHERE a.unit_id=${chosen.unitId}::uuid AND ((r.valid_for_polar
          ${provisionalId ? sql`AND r.id<>${provisionalId}::uuid` : sql``}) OR c.state='accepted' OR review.id IS NOT NULL)) AND
      NOT EXISTS(SELECT 1 FROM results r WHERE r.airfoil_id=${sourceJob.airfoil_id}::uuid AND r.aoa_deg=${unit.aoa_deg}
        AND r.simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid AND r.current_result_attempt_id IS NOT NULL) AND
      ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AND
      ${progressiveCheckpointOwnerSql(sourceDispatch?.solver_id == null ? undefined : String(sourceDispatch.solver_id))}
      AS value FROM progressive_cfd_units unit WHERE unit.id=${chosen.unitId}::uuid`);
    requireProof(safe?.value === true, "New evidence, review, billed runtime or checkpoint authority prevents rearm");
    if (preparedLegacy && options.apply) await recheckLegacyCheckpointRearm(tx, chosen, preparedLegacy);
    const checkpoint = options.checkpoint;
    if (options.apply) {
      requireProof(checkpoint?.kind === "operator-verified-local-checkpoint-v1" && checkpoint.operator?.trim() &&
        checkpoint.evidenceRef?.trim() && checkpoint.readerBuildId?.trim() && SHA.test(checkpoint.evidenceSha256) &&
        Number.isFinite(Date.parse(checkpoint.checkedAt)) && Date.parse(checkpoint.checkedAt) <= Date.now() &&
        Date.parse(checkpoint.checkedAt) >= new Date(String(failed.finished_at)).getTime() &&
        checkpoint.sourceJobId === sourceJob.id && checkpoint.sourceResultAttemptId === raw.id &&
        checkpoint.sourceEvidenceSignature === extension.source_evidence_signature &&
        checkpoint.sourceSolverId === (sourceDispatch?.solver_id ?? null) &&
        checkpoint.engineCaseSlug === extension.source_engine_case_slug && checkpoint.transientSubdir === transient,
      "Operator must separately prove this exact local saved checkpoint usable with the deployed reader");
    }
    const marker = options.manifest && checkpoint ? (sameOwner
      ? "Explicitly rearmed unused precise same-owner checkpoint allocation v1:" : legacy
        ? "Explicitly rearmed unused legacy destination checkpoint allocation v1:" : REARMED) + options.manifest.signature + ":" + analysisContentHash(checkpoint) : null;
    if (options.apply && extension.state === "pending" && extension.claim_attempt_token === null &&
      extension.claimed_at === null && extension.consumed_at === null && unit.state === "pending" && unit.error === marker)
      return { outcome: "already_rearmed" as const, manifest: options.manifest!, sourceSolverId: sourceDispatch?.solver_id ?? null };
    if (options.apply) requireProof(Date.now() - Date.parse(checkpoint!.checkedAt) <= CHECKPOINT_CONFIRMATION_MAX_AGE_MS,
      "Operator checkpoint usability confirmation must be refreshed within 15 minutes of explicit use");
    requireProof(unit.state === "gap" && extension.state === "exhausted" &&
      extension.claim_attempt_token === chosen.failedAttemptToken && extension.claimed_at !== null && extension.consumed_at !== null,
    "Allocation is not the exact exhausted unused claim");
    // Raw postgres timestamps are Dates; canonical scientific JSON intentionally
    // accepts JSON values only. Retain the timestamp values in this state pin.
    const stateSignature = analysisContentHash(JSON.parse(JSON.stringify({ unit, work, extension, campaign, source, failed,
      sourceJob, failedJob, sourceSignature: extension.source_evidence_signature,
      stops, dispatches, reportPins, claimRecipe: scope.claim_recipe,
      ...(preparedLegacy ? { legacyCustody: preparedLegacy.custodyPin } : {}),
      sourcePin: { id: raw.id, archiveId: raw.evidence_archive_id, eventId: raw.evidence_storage_event_id,
        ...(!legacy && !sameOwner ? {
          originalDigest: raw.archived_application_sha256 ?? analysisContentHash(raw.evidence_payload),
          representationSignature: analysisContentHash(raw.evidence_payload),
        } : {}) },
      sourceAuthority: sourceDispatch?.content_signature ?? "hub" })));
    const unsigned = { version: 1 as const, selection: chosen, stateSignature };
    const manifest = { ...unsigned, signature: analysisContentHash(unsigned) };
    if (options.manifest) requireProof(options.manifest.signature === manifest.signature, "Recovery preview drifted; nothing changed");
    if (!options.apply) return { outcome: "eligible" as const, manifest,
      sourceSolverId: sourceDispatch?.solver_id ?? null, sourceJobId: sourceJob.id,
      sourceEvidenceSignature: extension.source_evidence_signature,
      engineCaseSlug: extension.source_engine_case_slug, transientSubdir: transient,
      remainingActiveSeconds: childUnit.activeBudgetSeconds,
      checkpointUsabilityVerified: false as const };
    liveLease?.assertActive();
    await tx.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='pending',claim_attempt_token=NULL,
      claimed_at=NULL,consumed_at=NULL WHERE unit_id=${chosen.unitId}::uuid`);
    await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',retry_after=NULL,error=${marker}
      WHERE id=${chosen.unitId}::uuid`);
    await tx.execute(sql`UPDATE progressive_work SET state='pending',error=NULL,completed_at=NULL
      WHERE id=${work.id}::uuid AND state='gap'`);
    liveLease?.assertActive();
    return { outcome: "rearmed" as const, manifest, sourceSolverId: sourceDispatch?.solver_id ?? null,
      priorAllocation: extension, checkpointConfirmation: checkpoint,
      ...(liveLease ? { authenticatedLiveProof: liveLease.proof } : {}) };
  });
  committed = true;
  return result;
  } finally {
    await liveLease?.release(committed ? "committed" : "refused");
  }
}
