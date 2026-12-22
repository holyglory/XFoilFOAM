import {
  AMBIGUOUS_RANS_FORCE_GENERATION_REASON as REASON,
  hasAmbiguousRansForceGeneration,
  POLAR_CLASSIFIER_VERSION,
  PROGRESSIVE_COMPUTE_POLICY,
} from "@aerodb/core";
import { eq, sql } from "drizzle-orm";
import { progressiveAmbiguousRansRetryAuthorizations } from "./schema";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import type { DB } from "./client";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { progressiveCfdNoAcceptedHistoryAndSettledSql } from "./progressive-attempt-budget";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { effectiveProgressiveStageSql, progressiveCfdAdmissionSql,
  progressiveFastTargetSettledSql, progressiveFastPassCompleteSql, progressiveFastPassPolicySql } from "./progressive-execution-policy";
import { inspectArchivedMomentumMismatch } from "./steady-scheme";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import {
  verifyStaleSelectedRansAcceptance,
  SCHEME_WITHDRAWAL,
  checkedMomentumScope,
  type SchemeWithdrawalManifest,
  AmbiguousRansForceGenerationRecoveryRefused,
  type AmbiguousRansForceGenerationManifest,
} from "./recover-ambiguous-rans-force-generations";

const KIND = "retry-withdrawn-ambiguous-rans-v1";
const STALE_PAIR_KIND = "retry-stale-selected-ambiguous-rans-v2";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
// This exact existing reason admits attempts=2 through the NORMAL completion
// retry predicate. A new display marker would silently strand those units.
const RETRY_REASON = "precise evidence remains unresolved";
const MAX_AGE_MS = 15 * 60 * 1000;
type Row = Record<string, any>;
const json = (value: unknown) => JSON.parse(JSON.stringify(value));
const same = (left: unknown, right: unknown) => canonicalAnalysisJson(json(left)) === canonicalAnalysisJson(json(right));

export class AmbiguousRansRetryRefused extends Error {}
function requireRetry(value: unknown, reason: string): asserts value {
  if (!value) throw new AmbiguousRansRetryRefused(reason);
}

/** Engine worker identities read back by the parent operator on BOTH hosts.
 * A control-plane deployment revision is deliberately insufficient. */
export interface CorrectedRansEngineBuild {
  host: string;
  solverId: string | null;
  buildId: string;
  applicationSourceSha256: string;
}
export interface CorrectedRansEngineVerification {
  kind: "operator-verified-corrected-rans-engines-v1";
  operator: string;
  checkedAt: string;
  evidenceRef: string;
  evidenceSha256: string;
  engines: CorrectedRansEngineBuild[];
}
export interface AmbiguousRansRetrySelection {
  campaignId: string;
  epochId: string;
  generationId: string;
  planRevisionId: string;
  correctedEngines: CorrectedRansEngineBuild[];
  /** The original reviewed containment plan, not a fresh post-withdrawal scan. */
  withdrawal: AmbiguousRansForceGenerationManifest;
  units: Array<{ unitId: string; attemptToken: string; resultAttemptId: string }>;
}
export interface AmbiguousRansRetryPlan {
  unitId: string;
  workId: string;
  attemptToken: string;
  resultAttemptId: string;
  resultId: string;
  simJobId: string;
  sourceSolverId: string | null;
  attempts: number;
  activeSeconds: number;
  activeBudgetSeconds: number;
  remainingActiveSeconds: number;
  recipeSignature: string;
}
export interface AmbiguousRansRetryManifest {
  kind: typeof KIND | typeof STALE_PAIR_KIND;
  selection: AmbiguousRansRetrySelection;
  plan: AmbiguousRansRetryPlan[];
  stateSignature: string;
  admittedStateSignature: string;
  signature: string;
}

function engineBuilds(value: CorrectedRansEngineBuild[]) {
  requireRetry(Array.isArray(value) && value.length === 2 && value.every(build => build &&
    Object.keys(build).sort().join(",") === "applicationSourceSha256,buildId,host,solverId" &&
    typeof build.host === "string" && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(build.host) &&
    (build.solverId === null || typeof build.solverId === "string" && UUID.test(build.solverId)) &&
    typeof build.buildId === "string" && /^[A-Za-z0-9][A-Za-z0-9._:+-]{0,255}$/.test(build.buildId) &&
    SHA.test(build.applicationSourceSha256)) && new Set(value.map(build => build.host)).size === 2 &&
    value.filter(build => build.solverId === null).length === 1,
  "Pin the corrected engine build and application source on both distinct local and registered-worker hosts");
  return value.map(build => ({ ...build })).sort((a, b) => a.host.localeCompare(b.host));
}

export type MomentumReopenSelection = Omit<AmbiguousRansRetrySelection, "withdrawal"> & { withdrawal: SchemeWithdrawalManifest };
type Selection = AmbiguousRansRetrySelection | MomentumReopenSelection;

function selection(input: AmbiguousRansRetrySelection): AmbiguousRansRetrySelection {
  // Never allow momentum containment to authorize a force-generation retry.
  return checkedSelection(input, false);
}

function checkedSelection<T extends Selection>(input: T, momentum: boolean): T {
  requireRetry(input && Object.keys(input).sort().join(",") ===
    "campaignId,correctedEngines,epochId,generationId,planRevisionId,units,withdrawal" &&
    [input.campaignId, input.epochId, input.generationId, input.planRevisionId]
      .every(id => typeof id === "string" && UUID.test(id)) &&
    Array.isArray(input.units) && input.units.length > 0 && input.units.length <= 128 &&
    input.units.every(unit => unit && Object.keys(unit).sort().join(",") === "attemptToken,resultAttemptId,unitId" &&
      [unit.unitId, unit.attemptToken, unit.resultAttemptId].every(id => typeof id === "string" && UUID.test(id))) &&
    ["unitId", "attemptToken", "resultAttemptId"].every(key =>
      new Set(input.units.map(unit => unit[key as keyof typeof unit])).size === input.units.length),
  "Select 1–128 unique exact unit, attempt and result-attempt IDs in one current campaign generation");
  const withdrawal = input.withdrawal;
  if (momentum) {
    requireRetry(withdrawal?.kind === SCHEME_WITHDRAWAL, "Require a reviewed momentum withdrawal");
    const scope = checkedMomentumScope(withdrawal.selection);
    requireRetry(scope.campaignId === input.campaignId && scope.generationId === input.generationId &&
      scope.planRevisionId === input.planRevisionId && scope.epochId === input.epochId, "Momentum withdrawal scope changed");
  } else {
    requireRetry(withdrawal && (withdrawal.kind === "withdraw-ambiguous-rans-force-generations-v1" &&
      withdrawal.selection?.recovery === undefined || withdrawal.kind === "withdraw-stale-selected-ambiguous-rans-v2" &&
      withdrawal.selection?.recovery === "stale-selected-rans-v2") && withdrawal.selection?.scope === "hub",
    "Original reviewed hub withdrawal manifest is required");
  }
  requireRetry(Object.keys(withdrawal).sort().join(",") === "kind,plan,selection,signature,stateSignature" &&
    Array.isArray(withdrawal.selection.attempts) && Array.isArray(withdrawal.plan) &&
    withdrawal.plan.length > 0 && withdrawal.plan.length <= 128 && withdrawal.plan.length === withdrawal.selection.attempts.length &&
    SHA.test(withdrawal.signature) && SHA.test(withdrawal.stateSignature), "Original reviewed hub withdrawal manifest is required");
  const { signature, ...unsigned } = withdrawal;
  requireRetry(analysisContentHash(unsigned) === signature, "Original withdrawal manifest changed");
  for (const unit of input.units) {
    const plans = withdrawal.plan.filter(plan => plan.resultAttemptId === unit.resultAttemptId);
    const sources = withdrawal.selection.attempts.filter(source => source.resultAttemptId === unit.resultAttemptId);
    const plan = plans[0], acceptance = plan?.historicalAcceptance;
    const authority = momentum || withdrawal.kind === "withdraw-ambiguous-rans-force-generations-v1"
      ? plan?.classificationBefore === "accepted" && plan.rejectAttempt && plan.clearCurrentPointer &&
        plan.currentResultAttemptId === unit.resultAttemptId && acceptance === undefined
      : plan?.classificationBefore === "rejected" && !plan.rejectAttempt && !plan.clearCurrentPointer &&
        plan.currentResultAttemptId === null && acceptance &&
        [acceptance.resultInterpretationId, acceptance.canonicalSelectionId].every(id => typeof id === "string" && UUID.test(id)) &&
        SHA.test(acceptance.inputEvidenceSignature) && SHA.test(acceptance.lineageSignature) &&
        same(plan.clearCurrentProjection, { resultInterpretationId: acceptance.resultInterpretationId,
          canonicalSelectionId: acceptance.canonicalSelectionId });
    requireRetry(plans.length === 1 && sources.length === 1 && plan.gapUnitId === unit.unitId && authority &&
      plan.resultId === sources[0].resultId &&
      plans[0].simJobId === sources[0].simJobId && SHA.test(sources[0].evidenceSignature),
    "Only a previously accepted closed completion explicitly withdrawn by the original plan may retry");
  }
  return { ...input, withdrawal: json(withdrawal), correctedEngines: engineBuilds(input.correctedEngines),
    units: input.units.map(unit => ({ ...unit })).sort((a, b) => a.unitId.localeCompare(b.unitId)) };
}

function verifyEngines(chosen: Selection, proof: CorrectedRansEngineVerification | undefined) {
  const checkedAt = Date.parse(proof?.checkedAt ?? "");
  requireRetry(proof && proof.kind === "operator-verified-corrected-rans-engines-v1" &&
    typeof proof.operator === "string" && proof.operator.trim().length > 0 && proof.operator.length <= 128 &&
    typeof proof.evidenceRef === "string" && proof.evidenceRef.trim().length > 0 && proof.evidenceRef.length <= 512 &&
    SHA.test(proof.evidenceSha256) && Number.isFinite(checkedAt) && checkedAt <= Date.now() &&
    Date.now() - checkedAt <= MAX_AGE_MS && same(engineBuilds(proof.engines), chosen.correctedEngines),
  "Apply requires a fresh separate operator verification of these exact corrected engine builds on BOTH hosts");
}

export type MomentumEngineVerification = CorrectedRansEngineVerification & {
  repair: "steady-march-restores-requested-order-v1";
};

/** Read-only, advisory preparation. No token, retry row, new attempt,
 * publication, or release of an existing budget. Always re-evaluate before
 * a future independently authorized recovery. */
export async function prepareSteadyMomentumReopen(
  db: DB, input: MomentumReopenSelection, verification: MomentumEngineVerification,
) {
  const chosen = checkedSelection(input, true);
  requireRetry(verification?.repair === "steady-march-restores-requested-order-v1",
    "Require separate verification of the corrected steady momentum engine on both hosts");
  verifyEngines(chosen, verification);
  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    const { plan, pins } = await inspect(tx, chosen, false, false);
    verifyEngines(chosen, verification);
    const summary = { kind: "steady-momentum-reopen-assessment-v1", authorizesRetry: false,
      withdrawalSignature: chosen.withdrawal.signature, engineVerificationSignature: analysisContentHash(verification),
      plan, stateSignature: analysisContentHash(pins) };
    return { ...summary, signature: analysisContentHash(summary) };
  });
}

async function inspect(db: DB, chosen: Selection, lock: boolean, replay: boolean) {
  const scheme = chosen.withdrawal.kind === SCHEME_WITHDRAWAL ? chosen.withdrawal : null;
  requireRetry(!scheme || !lock && !replay, "Momentum reopen preparation is read-only");
  const [epoch] = await db.execute<Row>(sql`SELECT id FROM calculation_epochs WHERE current ${lock ? sql`FOR SHARE` : sql``}`);
  const [campaign] = await db.execute<Row>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
    WHERE id=${chosen.campaignId}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  requireRetry(epoch?.id === chosen.epochId && campaign && ["active", "attention"].includes(campaign.status) &&
    campaign.current_plan_revision_id === chosen.planRevisionId, "Campaign or current epoch/plan is inactive or changed");
  const pins: Row[] = [];
  const plan: AmbiguousRansRetryPlan[] = [];
  for (const selected of chosen.units) {
    const original = chosen.withdrawal.selection.attempts.find(source => source.resultAttemptId === selected.resultAttemptId)!;
    let reason: string = REASON;
    if (scheme) {
      const pin = scheme.selection.attempts.find(row => row.resultAttemptId === selected.resultAttemptId);
      const reviewed = scheme.plan.find(row => row.resultAttemptId === selected.resultAttemptId);
      requireRetry(pin?.unitId === selected.unitId && reviewed?.scheme, "Momentum withdrawal unit or archive pin changed");
      const proof = await inspectArchivedMomentumMismatch(db, pin, false);
      requireRetry(proof && same(proof, reviewed.scheme), "Current dictionary or engine identity changed");
      requireRetry(proof.applicationSourceSha256 && chosen.correctedEngines.every(engine =>
        engine.applicationSourceSha256 !== proof.applicationSourceSha256 && engine.buildId !== proof.buildId),
      "Both corrected engine identities must differ from the original producer");
      reason = proof.reason;
    }
    const [context] = await db.execute<Row>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
      ${scheme ? sql`(${progressiveFastPassPolicySql()} AND ${progressiveFastPassCompleteSql()}) AS approved_fast_band,` : sql``}
      generation.id,generation.epoch_id,generation.plan_revision_id,generation.status,generation.benchmark_only,
      scope.revision_id,scope.angles,target.airfoil_id,target.physical,
      ${effectiveProgressiveStageSql()} AS effective_stage,${progressiveCfdAdmissionSql()} AS band_allowed,
      ${progressiveFastTargetSettledSql()} AS fast_settled,${progressiveCfdUnitRecipeSql()} AS claim_recipe
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      JOIN progressive_generation_targets scope ON scope.generation_id=generation.id AND scope.target_id=work.target_id
      JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE unit.id=${selected.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
      ${lock ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
    requireRetry(!scheme || context?.approved_fast_band === true, "Current FAST passes are not proven complete");
    requireRetry(context && context.id === chosen.generationId && context.epoch_id === chosen.epochId &&
      context.plan_revision_id === chosen.planRevisionId && context.status === "active" && context.benchmark_only === false &&
      context.effective_stage === 3 && context.band_allowed === true && context.fast_settled === true,
    "Unit is outside the active current precise campaign band");
    const { unit, work } = context;
    requireRetry(work.stage === 3 && ["gap", "pending"].includes(work.state) && unit.purpose === "precise" &&
      (unit.state === "gap" && unit.error === reason || replay && unit.state === "pending" && unit.error === RETRY_REASON) &&
      [unit, work].every(row => row.lease_token === null && row.lease_owner === null && row.lease_until === null) &&
      unit.retry_after === null && [1, 2].includes(unit.attempts) &&
      unit.policy_version === PROGRESSIVE_COMPUTE_POLICY.version &&
      unit.active_budget_seconds === PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds &&
      Number.isFinite(unit.active_seconds) && unit.active_seconds > 0 && unit.active_seconds < unit.active_budget_seconds,
    "Unit is not an exact unleased withdrawal with attempts and active-time budget remaining");
    const history = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${unit.id}::uuid
      ORDER BY started_at,token ${lock ? sql`FOR UPDATE` : sql``}`);
    const latest = history.at(-1);
    requireRetry(history.length === unit.attempts && latest?.token === selected.attemptToken &&
      latest.sim_job_id === original.simJobId && latest.outcome === "complete" && latest.finished_at !== null &&
      history.every(attempt => attempt.finished_at !== null && attempt.outcome !== "running" &&
        Number.isFinite(attempt.active_seconds) && attempt.active_seconds >= 0) &&
      history.reduce((total, attempt) => total + attempt.active_seconds, 0) === unit.active_seconds,
    "Latest attempt is no longer the original completed attempt or its measured accounting changed");
    const [raw] = await db.execute<Row>(sql`SELECT a.*,${attemptDigestColumns(sql`a`, true)},
      archive.sim_job_id AS original_job,
      CASE WHEN a.evidence_archive_id IS NOT NULL THEN EXISTS (SELECT FROM attempt_evidence_history_projections projection
        WHERE projection.result_attempt_id=a.id AND projection.archive_id=a.evidence_archive_id AND
          projection.projection->>'compactSha256'=encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex'))
        ELSE true END AS compact_verified
      FROM result_attempts a LEFT JOIN attempt_evidence_archives archive ON archive.id=a.evidence_archive_id AND archive.result_attempt_id=a.id
      WHERE a.id=${selected.resultAttemptId}::uuid AND octet_length(a.evidence_payload::text)<=2097152
      ${lock ? sql`FOR SHARE OF a` : sql``}`);
    const [cell] = await db.execute<Row>(sql`SELECT * FROM results WHERE id=${original.resultId}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
    const classifications = await db.execute<Row>(sql`SELECT * FROM result_classifications
      WHERE result_attempt_id=${selected.resultAttemptId}::uuid OR result_id=${original.resultId}::uuid ORDER BY id
      ${lock ? sql`FOR SHARE` : sql``}`);
    const quality = classifications.find(row => row.result_attempt_id === selected.resultAttemptId);
    requireRetry(raw && raw.result_id === original.resultId && (raw.sim_job_id ?? raw.original_job) === original.simJobId &&
      raw.engine_job_id === original.simJobId && raw.airfoil_id === context.airfoil_id && raw.aoa_deg === unit.aoa_deg &&
      raw.regime === "rans" && raw.unsteady === false && raw.status === "done" && raw.source === "solved" &&
      raw.converged === true && raw.stalled === false && raw.valid_for_polar === true &&
      [undefined, null, "rans"].includes(raw.evidence_payload?.fidelity) &&
      matchesOriginalAttemptDigest(raw, original.evidenceSignature) && raw.compact_verified === true &&
      hasAmbiguousRansForceGeneration(raw.evidence_payload) === !scheme &&
      cell?.current_result_attempt_id === null && cell.current_result_interpretation_id === null &&
      cell.current_canonical_selection_id === null && cell.sim_job_id === original.simJobId &&
      cell.status === "done" && cell.airfoil_id === raw.airfoil_id && cell.aoa_deg === raw.aoa_deg &&
      cell.simulation_preset_revision_id === raw.simulation_preset_revision_id &&
      quality?.state === "rejected" && quality.classifier_version === POLAR_CLASSIFIER_VERSION &&
      same(quality.reasons, [reason]) && classifications.every(row => row.state === "rejected" && same(row.reasons, [reason])),
    scheme ? "Original steady evidence, exact withdrawal rejection or empty canonical pointer changed"
      : "Original ambiguous evidence, exact withdrawal rejection or empty canonical pointer changed");
    const receipts = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_evidence WHERE attempt_token=${latest.token}::uuid
      ORDER BY result_attempt_id ${lock ? sql`FOR SHARE` : sql``}`);
    requireRetry(receipts.length === 1 && receipts[0].result_attempt_id === raw.id &&
      receipts[0].evidence_signature === original.evidenceSignature && receipts[0].solver_active_seconds === latest.active_seconds &&
      receipts[0].budget_guard_exhausted === false,
    "Completed source no longer has its sole exact immutable evidence receipt");
    const [recipe] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes
      WHERE id=${latest.execution_recipe_id} ${lock ? sql`FOR SHARE` : sql``}`);
    requireRetry(recipe && recipe.source_revision_id === context.revision_id &&
      recipe.execution_revision_id === raw.simulation_preset_revision_id &&
      analysisContentHash({ sourceRevisionId: recipe.source_revision_id, recipe: recipe.recipe }) === recipe.id &&
      same(recipe.recipe, context.claim_recipe), "Exact source or ordinary retry recipe changed");
    const jobs = await db.execute<Row>(sql`SELECT job.id,job.engine_job_id,job.campaign_id,job.airfoil_id,job.bc_ids,
      job.simulation_preset_revision_id,job.status,job.engine_state,job."ingestedAt",job.ingest_lease_token,job.ingest_lease_expires_at,
      job.request_payload,stop.epoch_id AS stop_epoch,stop.proof,stop.proof_signature
      FROM sim_jobs job JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id=job.id
      JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.engine_job_id
      WHERE attempt.unit_id=${unit.id}::uuid ORDER BY attempt.started_at,attempt.token
      ${lock ? sql`FOR SHARE OF job,stop` : sql``}`);
    requireRetry(jobs.length === history.length && jobs.every(job => job.engine_job_id === job.id &&
      job.campaign_id === chosen.campaignId && ["done", "failed", "cancelled"].includes(job.status) &&
      ["completed", "done", "failed", "cancelled"].includes(job.engine_state) && job.ingestedAt !== null &&
      job.ingest_lease_token === null && job.ingest_lease_expires_at === null && job.stop_epoch === chosen.epochId &&
      analysisContentHash(job.proof) === job.proof_signature), "Attempt history has an in-flight or unsettled execution owner");
    for (const job of jobs) {
      validateProgressiveExecutionStopProof(job.proof);
      requireRetry(job.proof.job_id === job.id, "Execution stop belongs to another job");
    }
    const job = jobs.at(-1)!;
    requireRetry(job.status === "done" && job.airfoil_id === raw.airfoil_id && job.bc_ids.includes(raw.bc_id) &&
      job.simulation_preset_revision_id === raw.simulation_preset_revision_id, "Completed job no longer owns the exact evidence cell");
    assertProgressiveExecutionIdentity(job.id, job.engine_job_id, job.request_payload);
    const scope = validateProgressiveExecutionScope(job.request_payload.engineRequest as PolarRequest, job.request_payload.progressive);
    requireRetry(scope.stage === 3 && scope.generationId === chosen.generationId && scope.epochId === chosen.epochId &&
      scope.targetId === work.target_id &&
      scope.recipeId === latest.execution_recipe_id && scope.units.some(source => source.unitId === unit.id &&
        source.token === latest.token && source.alpha === unit.aoa_deg) && context.angles.includes(unit.aoa_deg) &&
      analysisContentHash(context.physical) === work.target_id, "Original immutable execution scope changed");
    const [dispatch] = await db.execute<Row>(sql`SELECT * FROM progressive_remote_dispatches
      WHERE sim_job_id=${job.id}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
    let remoteOwner: Row | null = null;
    if (dispatch) {
      const [owner] = await db.execute<Row>(sql`SELECT solver.id,solver.instance_id,solver.revoked_at,promise.registered_solver_id,promise.status
        FROM registered_remote_solvers solver JOIN sync_sweep_promises promise ON promise.id=${dispatch.promise_id}::uuid
        WHERE solver.id=${dispatch.solver_id}::uuid ${lock ? sql`FOR SHARE OF solver,promise` : sql``}`);
      requireRetry(owner && owner.revoked_at === null && owner.registered_solver_id === owner.id &&
        ["fulfilled", "expired", "cancelled"].includes(owner.status) && chosen.correctedEngines.some(build => build.solverId === owner.id),
      "Registered execution owner is conflicting, reserved or absent from the corrected engine pins");
      const sealed = verifyProgressiveRemoteExecution(dispatch.envelope, { executionId: job.id, solverId: owner.id,
        promiseId: dispatch.promise_id, contentSignature: dispatch.content_signature });
      requireRetry(same(sealed.scope, scope) && same(sealed.request, job.request_payload.engineRequest), "Signed execution owner changed");
      remoteOwner = owner;
    } else requireRetry(!job.request_payload.remoteProgressiveExecution && job.request_payload.remoteSolver !== true,
      "Local execution has conflicting remote ownership");
    // Bind back to the ORIGINAL containment review's immutable producer pin,
    // independently of the rejected classification and cleared public cell.
    const [stop] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${job.id}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
    const { stop_epoch: _epoch, proof: _proof, proof_signature: _proofSignature, ...originalJob } = job;
    const owner = dispatch ? { sim_job_id: dispatch.sim_job_id, solver_id: dispatch.solver_id,
      promise_id: dispatch.promise_id, content_signature: dispatch.content_signature, envelope: dispatch.envelope } : { local: true };
    const originalPlan = chosen.withdrawal.plan.find(item => item.resultAttemptId === raw.id)!;
    let historicalAcceptance: AmbiguousRansForceGenerationManifest["plan"][number]["historicalAcceptance"];
    if (chosen.withdrawal.kind === "withdraw-stale-selected-ambiguous-rans-v2") {
      try {
        historicalAcceptance = await verifyStaleSelectedRansAcceptance(db, raw, originalPlan.historicalAcceptance!, lock);
      } catch (error) {
        if (error instanceof AmbiguousRansForceGenerationRecoveryRefused) throw new AmbiguousRansRetryRefused(error.message);
        throw error;
      }
      requireRetry(same(historicalAcceptance, originalPlan.historicalAcceptance), "Original historical acceptance lineage changed");
    }
    requireRetry(analysisContentHash(json({ raw: { ...raw, reviewed_job: job.id },
      source: { job: originalJob, owner, stop, scope } })) === originalPlan.sourceSignature,
    "Original withdrawal producer or immutable source pin changed");
    const [archive] = await db.execute<Row>(sql`SELECT to_jsonb(archive) AS archive,to_jsonb(blob) AS blob,
      to_jsonb(source) AS source,count(member.artifact_id)::int AS member_count,
      count(*) FILTER (WHERE member.member_path='evidence_manifest.json')::int AS manifest_count,
      encode(sha256(convert_to(jsonb_agg(to_jsonb(member) ORDER BY member.member_path)::text,'UTF8')),'hex') AS member_signature
      FROM solver_evidence_archives archive JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
      JOIN solver_evidence_artifacts source ON source.id=archive.source_artifact_id
      LEFT JOIN solver_evidence_artifact_members member ON member.archive_id=archive.id
      WHERE archive.result_attempt_id=${raw.id}::uuid AND archive.result_id=${raw.result_id}::uuid AND archive.state='current'
      GROUP BY archive.id,blob.id,source.id`);
    requireRetry(archive && archive.blob.verifiedAt && archive.member_count >= 2 && archive.manifest_count === 1 &&
      (archive.blob.metadata.manifestMemberCount == null || archive.member_count === archive.blob.metadata.manifestMemberCount) &&
      (archive.source.metadata.bundledFileCount == null || archive.member_count === archive.source.metadata.bundledFileCount + 1),
    "Original full evidence archive or settled manifest members are missing");
    const [safe] = await db.execute<Row>(sql`SELECT ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AND
      NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans p WHERE p.unit_id=unit.id) AND
      NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions p WHERE p.unit_id=unit.id) AND
      NOT EXISTS(SELECT FROM progressive_publication_recoveries p WHERE p.unit_id=unit.id) AND
      NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses p WHERE p.successor_unit_id=unit.id) AND
      NOT EXISTS(SELECT FROM progressive_cfd_attempts old JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=old.token
        JOIN result_classifications quality ON quality.result_attempt_id=evidence.result_attempt_id
        WHERE old.unit_id=unit.id AND old.token<>${latest.token}::uuid AND old.outcome='complete'
          AND quality.state='rejected' AND ${reason}=ANY(quality.reasons)) AND
      NOT EXISTS(SELECT FROM result_attempts newer WHERE newer.result_id=${raw.result_id}::uuid
        AND (newer."createdAt",newer.id)>(${raw.createdAt}::timestamptz,${raw.id}::uuid)) AND
      NOT EXISTS(SELECT FROM result_attempts other LEFT JOIN result_classifications quality ON quality.result_attempt_id=other.id
        WHERE other.result_id=${raw.result_id}::uuid AND other.id<>${raw.id}::uuid AND
          (other.valid_for_polar OR quality.state IN ('accepted','needs_urans','superseded_by_urans'))) AND
      NOT EXISTS(SELECT FROM result_review_verdicts review WHERE review.result_id=${raw.result_id}::uuid AND review."revokedAt" IS NULL) AND
      NOT EXISTS(SELECT FROM progressive_cfd_attempts history JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=history.token
        JOIN result_attempts retained ON retained.id=evidence.result_attempt_id JOIN result_review_verdicts review
          ON review.result_id=retained.result_id AND review."revokedAt" IS NULL WHERE history.unit_id=unit.id) AND
      NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_id=${raw.result_id}::uuid
        AND (repair.state<>'done' OR repair.completed_at IS NULL OR repair.downstream_finalized_at IS NULL OR repair.claim_token IS NOT NULL)) AND
      NOT EXISTS(SELECT FROM progressive_cfd_units sibling JOIN progressive_work owned ON owned.id=sibling.work_id
        WHERE owned.target_id=work.target_id AND sibling.aoa_deg=unit.aoa_deg AND sibling.id<>unit.id
          AND (sibling.state='leased' OR sibling.lease_token IS NOT NULL OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL)) AND
      NOT EXISTS(SELECT FROM progressive_cfd_attempts active JOIN progressive_cfd_units owned ON owned.id=active.unit_id
        JOIN progressive_work owner_work ON owner_work.id=owned.work_id WHERE owner_work.target_id=work.target_id
          AND owned.aoa_deg=unit.aoa_deg AND (active.outcome='running' OR active.finished_at IS NULL)) AND
      NOT EXISTS(SELECT FROM sim_precalc_obligations o WHERE o.airfoil_id=${raw.airfoil_id}::uuid
        AND o.revision_id=${raw.simulation_preset_revision_id}::uuid AND o.aoa_deg=${unit.aoa_deg} AND o.state IN ('pending','running','blocked')) AND
      NOT EXISTS(SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
        WHERE point.airfoil_id=${raw.airfoil_id}::uuid AND point.simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid
          AND point.aoa_deg=${unit.aoa_deg} AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp()) AND
      NOT EXISTS(SELECT FROM progressive_cfd_attempts history JOIN sim_jobs parent ON parent.id=history.sim_job_id
        WHERE history.unit_id=unit.id AND (
          EXISTS(SELECT FROM sim_jobs child WHERE child.parent_job_id=parent.id OR
            child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=parent.id::text) OR
          EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=parent.id) OR
          EXISTS(SELECT FROM sync_remote_result_deliveries d WHERE d.sim_job_id=parent.id AND d.state NOT IN ('delivered','superseded')) OR
          EXISTS(SELECT FROM progressive_worker_reports report WHERE report.sim_job_id=parent.id AND report.acknowledged_at IS NULL) OR
          EXISTS(SELECT FROM progressive_worker_delivery_failures d WHERE d.sim_job_id=parent.id) OR
          EXISTS(SELECT FROM progressive_worker_archive_deliveries d WHERE d.sim_job_id=parent.id AND
            (d.claim_token IS NOT NULL OR NOT EXISTS(SELECT FROM progressive_worker_archive_receipts receipt
              WHERE receipt.sim_job_id=d.sim_job_id AND receipt.point_content_signature=d.point_content_signature))) OR
          EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=parent.id::text) OR
          EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=parent.id::text) OR
          EXISTS(SELECT FROM progressive_worker_report_conflicts q WHERE q.sim_job_id=parent.id) OR
          EXISTS(SELECT FROM progressive_report_archive_members q WHERE q.sim_job_id=parent.id AND q.member_kind='conflict')))
      AS safe FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id WHERE unit.id=${unit.id}::uuid`);
    requireRetry(safe?.safe === true, "New evidence, manual review, recovery, delivery or conflicting execution ownership prevents retry");
    pins.push(json({ context, history, raw, cell, classifications, receipts, recipe, jobs, dispatch: dispatch ?? null, remoteOwner, archive,
      ...(historicalAcceptance ? { historicalAcceptance } : {}) }));
    plan.push({ unitId: unit.id, workId: work.id, attemptToken: latest.token, resultAttemptId: raw.id,
      resultId: raw.result_id, simJobId: job.id, sourceSolverId: remoteOwner?.id ?? null,
      attempts: unit.attempts, activeSeconds: unit.active_seconds, activeBudgetSeconds: unit.active_budget_seconds,
      remainingActiveSeconds: unit.active_budget_seconds - unit.active_seconds, recipeSignature: analysisContentHash(context.claim_recipe) });
  }
  return { plan, pins: json({ epoch, campaign, units: pins }) };
}

/** Retain only the reviewed scheduling identity, not another result or a
 * mutable retry marker. Existing manifests retain their original signatures:
 * this receipt is written only after their unchanged inspection succeeds. */
async function retainRetryAuthorization(
  tx: DB,
  inspected: Awaited<ReturnType<typeof inspect>>,
  manifest: AmbiguousRansRetryManifest,
  verification: CorrectedRansEngineVerification,
) {
  for (const [index, item] of inspected.plan.entries()) {
    const pin = inspected.pins.units[index];
    const source = manifest.selection.withdrawal.plan.find(row => row.resultAttemptId === item.resultAttemptId)!;
    const [payload] = await tx.execute<{ digest: string; job_digest: string; physical_digest: string }>(sql`SELECT
      encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex') AS digest,
      encode(sha256(convert_to(job.request_payload::text,'UTF8')),'hex') AS job_digest,
      encode(sha256(convert_to(target.physical::text,'UTF8')),'hex') AS physical_digest
      FROM result_attempts raw JOIN sim_jobs job ON job.id=${item.simJobId}::uuid
      JOIN polar_analysis_targets target ON target.id=${pin.context.work.target_id}
      WHERE raw.id=${item.resultAttemptId}::uuid`);
    requireRetry(payload, "Reviewed retry source disappeared before authorization");
    const identity = {
      unitId: item.unitId, workId: item.workId, targetId: pin.context.work.target_id,
      resultId: item.resultId, sourceAttemptToken: item.attemptToken,
      sourceResultAttemptId: item.resultAttemptId, sourceJobId: item.simJobId,
      executionRecipeId: pin.recipe.id, nextAttemptOrdinal: item.attempts + 1,
      activeSeconds: item.activeSeconds, activeBudgetSeconds: item.activeBudgetSeconds,
      evidenceSignature: manifest.selection.withdrawal.selection.attempts
        .find(row => row.resultAttemptId === item.resultAttemptId)!.evidenceSignature,
      rawPayloadSha256: payload.digest, reviewSignature: manifest.signature,
      withdrawalSignature: manifest.selection.withdrawal.signature,
      lineage: { kind: manifest.kind, campaignId: manifest.selection.campaignId,
        epochId: manifest.selection.epochId, generationId: manifest.selection.generationId,
        planRevisionId: manifest.selection.planRevisionId, sourceSignature: source.sourceSignature,
        stopProofSignature: pin.jobs.at(-1)!.proof_signature,
        jobPayloadSha256: payload.job_digest, physicalSha256: payload.physical_digest,
        historicalAcceptance: source.historicalAcceptance ?? null },
    };
    const [existing] = await tx.select().from(progressiveAmbiguousRansRetryAuthorizations)
      .where(eq(progressiveAmbiguousRansRetryAuthorizations.unitId, item.unitId));
    if (existing) {
      const { createdAt: _createdAt, databaseActor: _actor, operatorVerification: _verification, ...retained } = existing;
      requireRetry(same(retained, identity), "Unit already has a different immutable reviewed retry authorization");
    } else {
      await tx.insert(progressiveAmbiguousRansRetryAuthorizations)
        .values({ ...identity, operatorVerification: json(verification) });
    }
  }
}

function admittedPins(before: Row) {
  const after = json(before);
  for (const pin of after.units) {
    Object.assign(pin.context.unit, { state: "pending", error: RETRY_REASON, retry_after: null });
    if (pin.context.work.state === "gap") Object.assign(pin.context.work, { state: "pending", error: null, completed_at: null });
  }
  return after;
}

/** Operator-only admission. No caller in the controller, no new job, no
 * historical outcome/charge/receipt or attempt/budget limit is changed. The
 * ordinary scheduler alone consumes the remaining existing allocation.
 * Replay is a no-op ONLY while the exact admitted state remains unclaimed;
 * a later claim closes this manifest permanently, including failed retries.
 * An older withdrawn completion also prevents granting another correction to
 * the same unit via a new manifest after a later ambiguous completion. */
export async function retryWithdrawnAmbiguousRans(
  db: DB,
  input: AmbiguousRansRetrySelection,
  options: { apply?: boolean; manifest?: AmbiguousRansRetryManifest; engineVerification?: CorrectedRansEngineVerification } = {},
) {
  const chosen = selection(input), reviewed = options.manifest;
  const kind = chosen.withdrawal.kind === "withdraw-stale-selected-ambiguous-rans-v2" ? STALE_PAIR_KIND : KIND;
  requireRetry(!options.apply || reviewed, "Apply requires its reviewed preview manifest");
  if (reviewed) {
    const { signature, ...unsigned } = reviewed;
    requireRetry(reviewed.kind === kind && SHA.test(reviewed.stateSignature) && SHA.test(reviewed.admittedStateSignature) &&
      SHA.test(signature) && same(reviewed.selection, chosen) && Array.isArray(reviewed.plan) &&
      analysisContentHash(unsigned) === signature, "Reviewed retry manifest changed");
  }
  if (options.apply) verifyEngines(chosen, options.engineVerification);
  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(options.apply ? sql`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`
      : sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    if (options.apply) await acquireProgressiveAdmissionLock(tx);
    const inspected = await inspect(tx, chosen, options.apply === true, Boolean(options.apply && reviewed));
    const stateSignature = analysisContentHash(inspected.pins);
    if (reviewed && options.apply && stateSignature === reviewed.admittedStateSignature && same(inspected.plan, reviewed.plan)) {
      await retainRetryAuthorization(tx, inspected, reviewed, options.engineVerification!);
      return { applied: true, unchanged: true, manifest: reviewed };
    }
    requireRetry(inspected.pins.units.every((pin: Row) => pin.context.unit.state === "gap"), "Admission was already consumed or changed; preview again");
    const unsigned: Omit<AmbiguousRansRetryManifest, "signature"> = {
      kind, selection: chosen, plan: inspected.plan, stateSignature,
      admittedStateSignature: analysisContentHash(admittedPins(inspected.pins)) };
    const manifest: AmbiguousRansRetryManifest = { ...unsigned, signature: analysisContentHash(unsigned) };
    if (!options.apply) return { applied: false, unchanged: false, manifest };
    requireRetry(same(manifest, reviewed), "Reviewed retry state changed; preview again");
    // Recheck freshness immediately before the short atomic mutation too.
    verifyEngines(chosen, options.engineVerification);
    await retainRetryAuthorization(tx, inspected, manifest, options.engineVerification!);
    for (const item of inspected.plan) {
      const changed = await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',error=${RETRY_REASON},retry_after=NULL
        WHERE id=${item.unitId}::uuid AND state='gap' AND error=${REASON} AND attempts=${item.attempts}
          AND active_seconds=${item.activeSeconds} AND active_budget_seconds=${item.activeBudgetSeconds}
          AND lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL RETURNING id`);
      requireRetry(changed.length === 1, "Exact withdrawn unit changed during admission");
    }
    await tx.execute(sql`UPDATE progressive_work SET state='pending',error=NULL,completed_at=NULL
      WHERE id IN (${sql.join([...new Set(inspected.plan.map(item => item.workId))].map(id => sql`${id}::uuid`), sql`,`)}) AND state='gap'`);
    return { applied: true, unchanged: false, manifest };
  });
}
