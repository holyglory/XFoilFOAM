import type { EngineExecutionStopProof, PolarPoint } from "../../engine-client/src/types";
import type { DB } from "./client";
import { analysisContentHash, createAnalysisTarget, type AnalysisPhysical } from "./analysis-target";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { progressiveMaterialDomainRecipe, progressiveUnsteadyRecipe } from "./progressive-cfd-numerical-recovery";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import {
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "./progressive-remote-execution";
import { resolveProgressiveRemoteEvidence } from "./progressive-remote-evidence";
import { progressiveRemoteReportInventory } from "./progressive-remote-inventory";
import type { ProgressiveRemoteDiagnosticReceipt } from "./progressive-remote-diagnostic-receipts";
import {
  assertProgressiveRemotePhysicalCase,
  progressiveRemotePointProjection,
} from "./progressive-remote-point-projection";
import {
  isFinalProgressiveRemoteReport,
  progressiveReportedPointSources,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteReport,
} from "./progressive-remote-report";
import {
  progressiveReportedDiagnosticFailureKind,
  progressiveRetentionReader,
  readProgressiveRemoteSourceClassifications,
  validatePreparedProgressiveRemoteReport,
  withPreparedProgressiveRemoteRetention,
} from "./progressive-remote-retention";
import { readProgressiveReport } from "./progressive-report-reader";
import type { SimulationSetupSnapshot } from "./simulation-setup";
import {
  diagnosticJson,
  requireTargetedDiagnostic as requireProof,
  sameDiagnosticValue as same,
  type DiagnosticRow,
  type TargetedDiagnosticState,
} from "./progressive-targeted-diagnostic-state";

export interface TargetedDiagnosticSource {
  attemptToken: string;
  executionId: string;
  pointContentSignature: string;
  receiptSignature: string;
  failureKind: "hard_solver" | "material_domain";
  recipe: Record<string, unknown>;
  signature: string;
}

export function diagnosticPhysicalTarget(physical: AnalysisPhysical, snapshot: SimulationSetupSnapshot) {
  requireProof(snapshot.material && snapshot.engine, "the immutable physical setup is incomplete");
  return createAnalysisTarget({
    airfoilId: physical.airfoilId,
    points: physical.geometry.map(([x,y]) => ({ x,y })),
    snapshot,material: { ...snapshot.material,speedOfSound:snapshot.material.speedOfSound ?? null },
    transition: physical.transition,branch: physical.branch,
  }).signature;
}

/** Validate every execution's stopped identity without assuming an old receipt
 * still owns the current recipe or physical target. No external I/O is done. */
export function diagnosticExecution(state: TargetedDiagnosticState, jobId: string) {
  const context = state.context!;
  const job = state.jobs.find(row => row.id===jobId);
  const dispatch = state.dispatches.find(row => row.sim_job_id===jobId);
  const stop = state.stops.find(row => row.sim_job_id===jobId);
  requireProof(job && dispatch && stop, "a historical execution lost its job, registered dispatch or stop");
  requireProof(["done","failed","cancelled"].includes(job.status) && job.ingested_at!==null &&
    job.ingest_lease_token===null && job.ingest_lease_expires_at===null && !job.unsettled_sibling &&
    !job.pending_report && !job.archive_tail && !job.conflict && !job.result_owner && !job.child && !job.runtime_owner && !job.runtime_charge,
  "an execution is not fully settled or has competing ownership, reports, evidence or a conflict");
  requireProof(dispatch.solver.revoked_at===null && dispatch.promise.registered_solver_id===dispatch.solver_id &&
    ["cancelled","expired","fulfilled"].includes(dispatch.promise.status) && !dispatch.active_point && !dispatch.cancellation_pending &&
    dispatch.promise.airfoil_id===job.airfoil_id && dispatch.promise.simulation_preset_revision_id===job.simulation_preset_revision_id,
  "the registered solver or settled promise changed ownership");
  assertProgressiveExecutionIdentity(jobId,job.engine_job_id,job.request_payload);
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
    executionId:jobId,solverId:dispatch.solver_id,promiseId:dispatch.promise_id,contentSignature:dispatch.content_signature,
  });
  requireProof(same(envelope.request,job.request_payload.engineRequest) && same(envelope.scope,job.request_payload.progressive) &&
    envelope.scope.epochId===state.epoch?.id && envelope.scope.generationId===context.generation.id &&
    envelope.scope.targetId===context.target.id && envelope.scope.stage===context.work.stage && !envelope.scope.continuation &&
    dispatch.promise.aoa_count===envelope.scope.units.length &&
    job.campaign_id===state.campaign?.id && job.airfoil_id===context.target.airfoil_id &&
    job.reference_chord_m===envelope.request.chord_lengths![0] &&
    envelope.request.speeds![0]===context.target.physical.flow.speedMps &&
    envelope.request.chord_lengths![0]===context.target.physical.reference.referenceLengthM,
  "the signed execution changed its current stage, plan, target or physical request");
  const owned = job.owned_units as DiagnosticRow[] | null;
  requireProof(owned && owned.length===envelope.scope.units.length && owned.every(attempt =>
    attempt.generation_id===context.generation.id && attempt.target_id===context.target.id && attempt.stage===context.work.stage &&
    attempt.execution_recipe_id===envelope.scope.recipeId && envelope.scope.units.some(unit =>
      unit.unitId===attempt.unit_id && unit.token===attempt.token && unit.alpha===attempt.aoa_deg)) &&
    (jobId!==state.simJobId || (owned.length===state.units.length && state.units.every(row =>
      owned.some(attempt => attempt.token===row.parent_attempt_token && attempt.unit_id===row.unit.id)))),
  "the signed group differs from the exact stored unit and attempt owners");
  validateProgressiveExecutionStopProof(stop.proof as EngineExecutionStopProof);
  requireProof(stop.engine_job_id===jobId && stop.epoch_id===state.epoch?.id && stop.proof.job_id===jobId &&
    analysisContentHash(stop.proof)===stop.proof_signature, "the exact stopped execution proof changed");
  const recipe = state.recipes.find(row => row.id===envelope.scope.recipeId);
  requireProof(recipe && recipe.source_revision_id===context.scope.revision_id &&
    recipe.execution_revision_id===job.simulation_preset_revision_id &&
    analysisContentHash({ sourceRevisionId:recipe.source_revision_id,recipe:recipe.recipe })===recipe.id &&
    diagnosticPhysicalTarget(context.target.physical,recipe.snapshot)===context.target.id,
  "the immutable executed recipe no longer matches the original physical setup");
  requireProof(["simpleFoam","rhoSimpleFoam"].includes(envelope.request.solver?.flow_solver_family ?? "") &&
    envelope.request.solver?.flow_solver_family===recipe.recipe.selection?.solver &&
    envelope.request.solver?.force_transient!==true,
  "the physical failure did not run the exact original steady recipe");
  const reports = state.reports.filter(row => row.sim_job_id===jobId);
  requireProof(reports.length>0 && reports.every((row,index) => Number(row.sequence)===index+1 && row.inventory && row.applied &&
    row.applied.content_signature===row.content_signature && row.inventory.report_content_signature===row.content_signature &&
    Number(row.inventory.source_count)===Number(row.source_count) &&
    ((row.archive_bundle_id===null && row.archived_at===null) || (row.bundle && row.member && row.archived_at!==null))),
  "signed report history is missing, unapplied, inconsistent or lacks archive custody");
  return { job,dispatch,stop,recipe,envelope,reports };
}

type Execution = ReturnType<typeof diagnosticExecution>;
function finalReport(report: ProgressiveRemoteReport, execution: Execution) {
  const last = execution.reports.at(-1)!;
  requireProof(report.sequence===Number(last.sequence) && isFinalProgressiveRemoteReport(report) &&
    same(report.stopProof,execution.stop.proof) && report.status.completed_cases===execution.job.completed_cases,
  "the final signed report changed its stopped execution or completed-case count");
}

function isOriginalSweep(envelope: ProgressiveRemoteExecutionEnvelope, report: ProgressiveRemoteReport, alpha: number,
  materialSweepProven = false) {
  return report.result?.polars.some(polar => polar.rans_precalc_promotion!=null) ||
    (!materialSweepProven && envelope.scope.units.length>1 && envelope.request.solver?.rans_failure_policy==="abort_for_precalc" && alpha>=0 && alpha<=5);
}

function targetedDiagnosticSource(
  execution: Execution, attemptToken: string,
  source: Awaited<ReturnType<typeof readProgressiveRemoteSourceClassifications>>[number],
  receipt: ProgressiveRemoteDiagnosticReceipt,
): TargetedDiagnosticSource {
  const receiptSignature = analysisContentHash(receipt);
  const unsigned = { attemptToken,executionId:execution.job.id,
    pointContentSignature:receipt.pointContentSignature,receiptSignature,
    failureKind:source.failureKind as TargetedDiagnosticSource["failureKind"],recipe:execution.recipe.recipe,
    reference:source,receipt,assignmentSignature:execution.envelope.contentSignature,
    stopSignature:execution.stop.proof_signature };
  return diagnosticJson({ attemptToken,executionId:unsigned.executionId,
    pointContentSignature:unsigned.pointContentSignature,receiptSignature,failureKind:unsigned.failureKind,
    recipe:unsigned.recipe,signature:analysisContentHash(unsigned) });
}

/** A material failure does not trigger hard-solver promotion. Prove the whole
 * original sweep instead of inferring that distinction from a missing marker.
 * Every report is authenticated outside admission locks, including intermediate
 * reports whose promotion markers need not survive into the final result. */
async function prepareMaterialSweep(
  db: DB, state: TargetedDiagnosticState, execution: Execution,
  classifications: Awaited<ReturnType<typeof readProgressiveRemoteSourceClassifications>>,
  terminal: ProgressiveRemoteReport, requireCompleteSweep: boolean,
  pairedHistory = false,
) {
  const { envelope,job } = execution;
  const completeSweepRequired = requireCompleteSweep && envelope.scope.units.length>1 &&
    envelope.request.solver?.rans_failure_policy==="abort_for_precalc";
  requireProof(!job.child && !state.plans.some(plan => plan.scope==="original_sweep" ||
    (plan.reason==="hard_solver" && !completeSweepRequired)),
  "the material sweep has a competing hard-solver promotion");
  const current = terminal.result ? progressiveReportedPointSources(terminal.result) : [];
  const original = envelope.scope.units;
  requireProof(!completeSweepRequired || (classifications.length===original.length && current.length===original.length && original.every(unit => {
    const sources = classifications.filter(source => source.aoaDeg===unit.alpha);
    const points = current.filter(source => source.point.aoa_deg===unit.alpha);
    return sources.length===1 && points.length===1 && sources[0].kind!=="requires_evidence" &&
      (["material_domain","infrastructure"].includes(sources[0].failureKind ?? "") ||
        (sources[0].failureKind==="hard_solver" && (unit.alpha<0 || unit.alpha>5))) &&
      points[0].contentSignature===sources[0].pointContentSignature;
  }) && state.units.every(row => !row.physical_receipt && !row.raw_attempt && !row.artifact)),
  "the material sweep lacks complete unambiguous original diagnostic coverage");
  if (completeSweepRequired) for (const source of classifications) {
    const stored = state.diagnostics.filter(row => row.sim_job_id===job.id && row.aoa_deg===source.aoaDeg &&
      row.point_content_signature===source.pointContentSignature);
    requireProof(stored.length===1, "an original-sweep position lacks its exact diagnostic acknowledgement");
    const receipt = stored[0].receipt as ProgressiveRemoteDiagnosticReceipt;
    requireProof(receipt.kind==="retained-progressive-diagnostic" && receipt.executionId===job.id &&
      receipt.sequence===Number(stored[0].sequence) && receipt.pointContentSignature===source.pointContentSignature &&
      typeof receipt.receivedAt==="string" && Number.isFinite(Date.parse(receipt.receivedAt)) &&
      ((source.failureKind==="material_domain" && receipt.version===1 && !Object.hasOwn(receipt,"failureKind")) ||
        (receipt.version===2 && receipt.failureKind===source.failureKind &&
          (source.failureKind==="infrastructure" || (source.failureKind==="hard_solver" && (source.aoaDeg<0 || source.aoaDeg>5))))),
    "an original-sweep diagnostic acknowledgement changed its identity or failure kind");
    const anchor = await resolveProgressiveRemoteEvidence(db,{ engineJobId:job.id,solverId:execution.dispatch.solver_id,
      promiseId:execution.dispatch.promise_id,aoaDeg:source.aoaDeg,engineCaseSlug:source.engineCaseSlug,progressiveEvidence:receipt });
    requireProof(anchor && anchor.contentSignature===source.pointContentSignature &&
      progressiveReportedDiagnosticFailureKind(anchor.point)===source.failureKind,
    "an original-sweep position lacks its authenticated diagnostic source");
    assertProgressiveRemotePhysicalCase(anchor,execution.recipe.snapshot as SimulationSetupSnapshot);
    // A previous bounded page may already have planned a sibling. Reconstruct
    // its exact proof and recipe; a targeted hard failure is not promotion, and
    // neither a changed plan nor a consumed plan can authorize this recovery.
    const assigned = original.find(unit => unit.alpha===source.aoaDeg)!;
    const plans = state.plans.filter(plan => plan.unit_id===assigned.unitId &&
      (!pairedHistory || plan.parent_job_id===job.id));
    requireProof(plans.length<=1, "an original-sweep position has competing recovery plans");
    if (plans.length) {
      const plan = plans[0];
      const stage = envelope.scope.stage as 2 | 3;
      const proof = targetedDiagnosticSource(execution,assigned.token,source,receipt);
      const recipe = source.failureKind==="material_domain"
        ? progressiveMaterialDomainRecipe(execution.recipe.recipe,stage)
        : stage===2 && source.failureKind==="hard_solver" && (assigned.alpha<0 || assigned.alpha>5)
          ? progressiveUnsteadyRecipe(execution.recipe.recipe,"hard_solver") : null;
      if (recipe && stage===2) recipe.uransFidelity="precalc";
      requireProof(plan.ordinal===1 && plan.scope==="targeted" && plan.reason===source.failureKind &&
        plan.parent_job_id===job.id && plan.parent_attempt_token===assigned.token && plan.diagnostic_attempt_id===null &&
        plan.diagnostic_point_content_signature===source.pointContentSignature && plan.diagnostic_signature===proof.signature &&
        recipe && same(recipe,plan.recipe) && !state.claims.some(claim => claim.recovery_plan_id===plan.id),
      "an original-sweep sibling plan changed its authenticated targeted source or bounded recipe, or has competing work");
    }
  }
  for (const header of execution.reports) {
    const report = await readProgressiveReport(db,{ sourceKind:"remote",executionId:job.id,
      sequence:Number(header.sequence),contentSignature:header.content_signature });
    const validated = validatePreparedProgressiveRemoteReport(report,envelope);
    const inventory = progressiveRemoteReportInventory(report);
    requireProof(validated.contentSignature===header.content_signature && report.sequence===Number(header.sequence) &&
      inventory.inventorySignature===header.inventory.inventory_signature && inventory.sources.length===Number(header.source_count) &&
      !report.result?.polars.some(polar => polar.rans_precalc_promotion!=null) &&
      (!report.result || progressiveReportedPointSources(report.result).every(source =>
        classifications.some(classification => classification.pointContentSignature===source.contentSignature))) &&
      (!completeSweepRequired || !report.result || (
        same(report.result.engine ?? null,terminal.result?.engine ?? null) &&
        same(report.status.engine ?? null,terminal.status.engine ?? null) &&
        same(report.result.mesh_recovery_version ?? null,terminal.result?.mesh_recovery_version ?? null))),
    "the signed original sweep has a promotion, changed source or incomplete report history");
  }
  return completeSweepRequired;
}

/** Authenticate zero-work history independently, including every report rather
 * than treating a null terminal result or an old stop row as proof of no work. */
export async function prepareDiagnosticNoStart(db: DB, state: TargetedDiagnosticState, jobId: string) {
  const execution = diagnosticExecution(state,jobId);
  requireProof(execution.stop.proof.ownership_basis==="never_started_cancellation_fence" && execution.job.status==="cancelled" &&
    execution.job.engine_state==="cancelled" && execution.job.completed_cases===0 && !execution.job.no_start_contradiction &&
    state.diagnostics.every(row => row.sim_job_id!==jobId), "the later execution is not an exact never-started cancellation");
  const attempts = state.attempts.filter(row => row.sim_job_id===jobId);
  requireProof(attempts.length===execution.envelope.scope.units.length && attempts.every(attempt =>
    attempt.outcome==="cancelled" && attempt.active_seconds===0 && attempt.finished_at!==null &&
    execution.envelope.scope.units.some(unit => unit.unitId===attempt.unit_id && unit.token===attempt.token &&
      attempt.execution_recipe_id===execution.envelope.scope.recipeId)), "no-start history changed its exact zero-work attempts");
  const signed: Array<{ sequence:number; signature:string }> = [];
  for (const header of execution.reports) {
    const report = await readProgressiveReport(db, { sourceKind:"remote",executionId:jobId,
      sequence:Number(header.sequence),contentSignature:header.content_signature });
    const validated = validateProgressiveRemoteReport(report,execution.envelope);
    requireProof(validated.contentSignature===header.content_signature && report.sequence===Number(header.sequence) &&
      report.status.completed_cases===0 && (report.result===null ||
        report.result.polars.every(polar => polar.points.length===0 && (polar.attempts?.length ?? 0)===0)) &&
      (report.status.solver_budget_progress==null || report.status.solver_budget_progress.cases.every(entry =>
        entry.solver_active_seconds===0 && entry.solver_running===false)),
    "a signed no-start report contains work, unknown accounting or solver evidence");
    if (header===execution.reports.at(-1)) {
      finalReport(report,execution);
      requireProof(report.status.state==="cancelled" && (report.result===null || report.result.state==="cancelled"),
        "the last report is not the exact cancelled terminal generation");
    }
    signed.push({ sequence:report.sequence,signature:validated.contentSignature });
  }
  return analysisContentHash({ jobId,assignmentSignature:execution.envelope.contentSignature,
    stopSignature:execution.stop.proof_signature,reports:signed });
}

/** The outer operation supplies the installed archive readers. All full report
 * restoration and validation completes before the final admission transaction.
 * Resolving both the earliest point and its receipt anchor preserves the normal
 * replay checks for report-level engine identities that point hashes omit. */
export async function prepareTargetedDiagnosticSources(
  db: DB,
  state: TargetedDiagnosticState,
  jobId: string,
  attempts: DiagnosticRow[],
  checkPoint?: (point: Readonly<PolarPoint>, meshRecoveryVersion: unknown) => void,
  sweep?: "paired-hard-history",
): Promise<TargetedDiagnosticSource[]> {
  const execution = diagnosticExecution(state,jobId);
  requireProof(execution.stop.proof.ownership_basis!=="never_started_cancellation_fence",
    "a no-start cancellation cannot establish a physical diagnosis");
  return withPreparedProgressiveRemoteRetention(db,jobId,progressiveRetentionReader(),async () => {
    const classifications = await readProgressiveRemoteSourceClassifications(db,jobId);
    const last = execution.reports.at(-1)!;
    const terminal = await readProgressiveReport(db, { sourceKind:"remote",executionId:jobId,
      sequence:Number(last.sequence),contentSignature:last.content_signature });
    const checked = validatePreparedProgressiveRemoteReport(terminal,execution.envelope);
    requireProof(checked.contentSignature===last.content_signature, "the terminal signed bytes changed");
    finalReport(terminal,execution);
    const currentSources = terminal.result ? progressiveReportedPointSources(terminal.result) : [];
    if (sweep==="paired-hard-history") {
      // Both stock sweeps must be complete, including the sibling and every
      // intermediate report. Only the later sweep owns the deferred plan.
      requireProof(execution.envelope.scope.units.length===2 &&
        execution.envelope.request.solver?.rans_failure_policy==="abort_for_precalc" &&
        !state.claims.length && state.plans.every(plan=>plan.scope==="targeted" && plan.parent_job_id===state.simJobId),
      "expected two original assignments without a promotion or a claimed recovery");
      await prepareMaterialSweep(db,state,execution,classifications,terminal,true,true);
    }
    // Preserve existing stage-two eligibility outside the promotion interval.
    // The new precise path and a material-specific interval exemption require
    // complete original coverage, rather than permission from an absent point.
    // Attempt history owns unit IDs and tokens; its exact AoA belongs to the
    // authenticated assignment, not to the progressive_cfd_attempts row.
    const requireCompleteSweep = execution.envelope.scope.stage===3 || execution.envelope.scope.units.some(unit =>
      unit.alpha>=0 && unit.alpha<=5 && attempts.some(attempt => attempt.unit_id===unit.unitId && attempt.token===unit.token) &&
      classifications.some(source => source.aoaDeg===unit.alpha && source.failureKind==="material_domain"));
    let materialSweepProven: boolean | undefined;
    const prepared: TargetedDiagnosticSource[] = [];
    for (const attempt of attempts) {
      const unit = state.units.find(row => row.unit.id===attempt.unit_id)!.unit;
      const assigned = execution.envelope.scope.units.find(owned => owned.unitId===unit.id && owned.token===attempt.token && owned.alpha===unit.aoa_deg);
      requireProof(assigned && attempt.execution_recipe_id===execution.envelope.scope.recipeId &&
        attempt.outcome==="failed" && attempt.finished_at!==null && same(execution.recipe.recipe,unit.recipe) &&
        attempt.active_seconds<=assigned.activeBudgetSeconds,
      "the physical attempt changed its exact unit, recipe or allocation");
      const sources = classifications.filter(entry => entry.aoaDeg===unit.aoa_deg);
      requireProof(sources.length===1 && sources[0].kind!=="requires_evidence" &&
        ["hard_solver","material_domain"].includes(sources[0].failureKind ?? ""),
      "the attempted angle has omitted, competing, raw or ineligible diagnostic history");
      const source = sources[0];
      const stored = state.diagnostics.filter(row => row.sim_job_id===jobId && row.point_content_signature===source.pointContentSignature);
      requireProof(stored.length===1, "the exact attempted point has no unique diagnostic receipt");
      const receipt = stored[0].receipt as ProgressiveRemoteDiagnosticReceipt;
      requireProof(receipt.kind==="retained-progressive-diagnostic" && receipt.executionId===jobId &&
        receipt.sequence===Number(stored[0].sequence) && receipt.pointContentSignature===source.pointContentSignature &&
        typeof receipt.receivedAt==="string" && Number.isFinite(Date.parse(receipt.receivedAt)) &&
        ((execution.envelope.scope.stage===2 && receipt.version===2 && receipt.failureKind==="hard_solver" && source.failureKind==="hard_solver") ||
          (receipt.version===1 && !Object.hasOwn(receipt,"failureKind") && source.failureKind==="material_domain" &&
            execution.recipe.recipe.selection.solver==="rhoSimpleFoam")),
      "the receipt version, structured failure kind or original solver is ineligible");
      const input = { engineJobId:jobId,solverId:execution.dispatch.solver_id,promiseId:execution.dispatch.promise_id,
        aoaDeg:unit.aoa_deg,engineCaseSlug:source.engineCaseSlug };
      // A later cumulative progress sample may charge more than the retained
      // point. It may never charge less: recovery cannot spend unaccounted time.
      const anchor = await resolveProgressiveRemoteEvidence(db,{ ...input,progressiveEvidence:receipt });
      // When the receipt and source point are the same immutable report member,
      // the anchor already authenticated the exact first source. Avoid a second
      // dispatch/report verification round trip while retaining the distinct
      // read for cumulative later receipts.
      const first = source.sequence===receipt.sequence && source.pointContentSignature===receipt.pointContentSignature
        ? anchor : await resolveProgressiveRemoteEvidence(db,{ ...input,progressiveEvidence:source });
      requireProof(anchor && first && source.sequence<=receipt.sequence &&
        anchor.contentSignature===receipt.pointContentSignature &&
        progressiveReportedDiagnosticFailureKind(anchor.point)===source.failureKind &&
        progressiveRemotePointProjection(anchor).regime==="rans" && anchor.point.unsteady===false &&
        typeof anchor.point.solver_active_seconds==="number" && Number.isFinite(anchor.point.solver_active_seconds) &&
        anchor.point.solver_active_seconds<=attempt.active_seconds &&
        same(progressiveRemotePointProjection(anchor).evidencePayload,progressiveRemotePointProjection(first).evidencePayload) &&
        same(anchor.report.result?.engine ?? null,first.report.result?.engine ?? null) &&
        same(anchor.report.status.engine ?? null,first.report.status.engine ?? null) &&
        same(anchor.report.result?.mesh_recovery_version ?? null,first.report.result?.mesh_recovery_version ?? null) &&
        same(anchor.report.result?.engine ?? null,terminal.result?.engine ?? null) &&
        same(anchor.report.status.engine ?? null,terminal.status.engine ?? null) &&
        same(anchor.report.result?.mesh_recovery_version ?? null,terminal.result?.mesh_recovery_version ?? null),
      "diagnostic replay changed its exact RANS point, engine or report context");
      assertProgressiveRemotePhysicalCase(anchor,execution.recipe.snapshot as SimulationSetupSnapshot);
      if (source.failureKind==="material_domain" && materialSweepProven===undefined)
        materialSweepProven = await prepareMaterialSweep(db,state,execution,classifications,terminal,requireCompleteSweep);
      const current = currentSources.filter(entry => entry.point.aoa_deg===unit.aoa_deg);
      requireProof(current.length===1 && current[0].contentSignature===source.pointContentSignature &&
        !isOriginalSweep(execution.envelope,terminal,unit.aoa_deg,source.failureKind==="material_domain" && materialSweepProven) &&
        !isOriginalSweep(execution.envelope,anchor.report,unit.aoa_deg,source.failureKind==="material_domain" && materialSweepProven) &&
        !isOriginalSweep(execution.envelope,first.report,unit.aoa_deg,source.failureKind==="material_domain" && materialSweepProven),
      "the diagnostic was omitted, superseded or belongs to original-sweep promotion");
      checkPoint?.(anchor.point, anchor.report.result?.mesh_recovery_version);
      prepared.push(targetedDiagnosticSource(execution,String(attempt.token),source,receipt));
    }
    return prepared;
  });
}
