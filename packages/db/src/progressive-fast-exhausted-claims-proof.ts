import { sql } from "drizzle-orm";
import type { DB } from "./client";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { analysisContentHash } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { fastNoStartGapProof } from "./progressive-fast-no-start-gap-recovery";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { progressiveUnsteadyRecipe } from "./progressive-cfd-numerical-recovery";
import { readProgressiveDiagnosticRecoverySources } from "./progressive-cfd-diagnostic-recovery";
import { diagnosticPhysicalTarget } from "./progressive-targeted-diagnostic-source";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { resolveProgressiveRemoteEvidence } from "./progressive-remote-evidence";
import { assertProgressiveRemotePhysicalCase, progressiveRemotePointProjection } from "./progressive-remote-point-projection";
import { progressiveReportedDiagnosticFailureKind, readProgressiveRemoteSourceClassifications,
  withPreparedProgressiveRemoteRetention, progressiveRetentionReader } from "./progressive-remote-retention";
import { readProgressiveReport } from "./progressive-report-reader";
import { validateProgressiveRemoteReport, isFinalProgressiveRemoteReport, progressiveReportedPointSources } from "./progressive-remote-report";
import type { ProgressiveRemoteDiagnosticReceipt } from "./progressive-remote-diagnostic-receipts";
import {
  diagnosticJson, sameDiagnosticValue as same, readTargetedDiagnosticState,
  type DiagnosticRow, type TargetedDiagnosticState,
} from "./progressive-targeted-diagnostic-state";
import {
  progressiveCfdNeverStartedAttemptCountSql, progressiveCfdNoAcceptedHistoryAndSettledSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
} from "./progressive-attempt-budget";
import type { SimulationSetupSnapshot } from "./simulation-setup";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";

export class FastExhaustedClaimsRefused extends Error {}
export function requireExhausted(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new FastExhaustedClaimsRefused(`FAST exhausted claims: ${reason}`);
}
const uuidList = (values: readonly string[]) => sql.join(values.map(id => sql`${id}::uuid`), sql`, `);

export interface ExhaustedGroup {
  state: TargetedDiagnosticState;
  members: DiagnosticRow[];
  candidates: DiagnosticRow[];
  histories: Array<{ unitId: string; history: Awaited<ReturnType<typeof fastNoStartGapProof.readHistory>> }>;
  raw: DiagnosticRow[];
  children: DiagnosticRow[];
  planClaims: DiagnosticRow[];
  cells: DiagnosticRow[];
}

/** Reuse the bounded diagnostic snapshot, including every original member and
 * its historical jobs. Also pin the whole work group: a different pending
 * original sweep is still a FAST barrier, even if it shares no parent job. */
export async function readExhaustedGroup(db: DB, parentId: string, reviewed: readonly string[], lock: boolean, signal?: AbortSignal): Promise<ExhaustedGroup> {
  signal?.throwIfAborted();
  const state = await readTargetedDiagnosticState(db, parentId, lock,signal);
  const workId = state.context?.work.id;
  requireExhausted(workId, "missing current work group");
  const members = await db.execute<DiagnosticRow>(sql`SELECT to_jsonb(unit) AS unit,
      EXISTS (SELECT FROM progressive_cfd_attempts attempt WHERE attempt.unit_id=unit.id
        AND (attempt.outcome='running' OR attempt.finished_at IS NULL)) AS unsettled
    FROM progressive_cfd_units unit WHERE unit.work_id=${workId}::uuid
    ORDER BY unit.id LIMIT 513 ${lock ? sql`FOR UPDATE OF unit` : sql``}`);
  requireExhausted(members.length>0 && members.length<=512, "unbounded or empty work membership");
  const selected = state.units.filter(row => reviewed.includes(row.unit.id)).map(row => String(row.unit.id));
  requireExhausted(selected.length>0, "parent no longer contains reviewed units");
  if (lock) await db.execute(sql`SELECT runtime.attempt_token FROM progressive_cfd_runtime_progress runtime
    WHERE runtime.attempt_token IN (${uuidList(state.attempts.map(row => String(row.token)))}) FOR SHARE`);
  const candidates = await db.execute<DiagnosticRow>(sql`SELECT unit.*,work.state AS work_state,work.stage,
      work.target_id,generation.id AS generation_id,generation.epoch_id,generation.campaign_id,
      ${state.context!.effective_stage}::integer AS effective_stage,
      ${progressiveCfdNeverStartedAttemptCountSql()} AS never_started_attempts,
      (SELECT count(*)::integer FROM progressive_cfd_attempts history WHERE history.unit_id=unit.id) AS recorded_attempts,
      ${progressiveCfdOrdinaryRetryHistoryAvailableSql()} AS ordinary_retry_history_available,
      ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AS no_accepted_history_and_settled
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
    WHERE unit.id IN (${uuidList(selected)}) ORDER BY unit.id`);
  const histories: ExhaustedGroup["histories"] = [];
  for (const candidate of candidates) {
    signal?.throwIfAborted();
    histories.push({ unitId:candidate.id,history:await fastNoStartGapProof.readHistory(db, fastNoStartGapProof.asCandidate(candidate)) });
  }
  const raw = await db.execute<DiagnosticRow>(sql`SELECT raw.id,raw.result_id,raw.sim_job_id,raw.engine_job_id,raw.airfoil_id,
      raw.simulation_preset_revision_id,raw.aoa_deg,raw.regime,raw.status,raw.valid_for_polar,
      ${attemptDigestColumns(sql`raw`, true)},receipt.attempt_token,receipt.evidence_signature,
      to_jsonb(classification) AS classification
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=attempt.token
    JOIN result_attempts raw ON raw.id=receipt.result_attempt_id
    LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
    WHERE attempt.sim_job_id=${parentId}::uuid ORDER BY raw.id LIMIT 2049
    ${lock ? sql`FOR UPDATE OF raw,receipt` : sql``}`);
  requireExhausted(raw.length<=2048, "unbounded parent diagnostic inventory");
  if (raw.length) {
    const classifications = await db.execute<DiagnosticRow>(sql`SELECT * FROM result_classifications
      WHERE result_attempt_id IN (${uuidList(raw.map(row => String(row.id)))}) ORDER BY result_attempt_id
      ${lock ? sql`FOR SHARE` : sql``}`);
    for (const row of raw) row.classification=classifications.find(item => item.result_attempt_id===row.id) ?? null;
    if (lock) await db.execute(sql`SELECT id FROM results
      WHERE id IN (${uuidList(raw.map(row => String(row.result_id)))}) ORDER BY id FOR UPDATE`);
  }
  // These negative gates are part of the CAS snapshot, not merely a check made
  // before external reads. The locked unit/attempt parents fence new grants.
  for (const row of candidates) row.protected_state=await fastNoStartGapProof.hasProtectedState(db,
    fastNoStartGapProof.asCandidate(row),state.plans.find(plan => plan.unit_id===row.id)?.id);
  const planIds = state.plans.map(row => String(row.id));
  if (lock && planIds.length) await db.execute(sql`SELECT id FROM progressive_cfd_recovery_plans
    WHERE id IN (${uuidList(planIds)}) ORDER BY id FOR UPDATE`);
  const planClaims = planIds.length ? await db.execute<DiagnosticRow>(sql`SELECT claim.*,attempt.unit_id
    FROM progressive_cfd_recovery_claims claim JOIN progressive_cfd_attempts attempt ON attempt.token=claim.attempt_token
    WHERE claim.recovery_plan_id IN (${uuidList(planIds)}) ORDER BY claim.attempt_token LIMIT 2561
    ${lock ? sql`FOR SHARE OF claim` : sql``}`) : [];
  requireExhausted(planClaims.length<=2560, "unbounded or foreign recovery claims");
  const revisions = [...new Set<string>([String(state.context!.scope.revision_id),
    ...state.recipes.map(row => String(row.execution_revision_id))])];
  const cells = await db.execute<DiagnosticRow>(sql`SELECT to_jsonb(cell) AS cell,
      EXISTS (SELECT FROM result_classifications classification WHERE classification.state='accepted'
        AND (classification.result_id=cell.id OR classification.result_attempt_id=cell.current_result_attempt_id)) AS accepted
    FROM results cell WHERE cell.airfoil_id=${state.context!.target.airfoil_id}::uuid
      AND cell.simulation_preset_revision_id IN (${uuidList(revisions)})
      AND cell.aoa_deg IN (${sql.join(members.map(row => sql`${row.unit.aoa_deg}::double precision`),sql`, `)})
    ORDER BY cell.id LIMIT 2049 ${lock ? sql`FOR UPDATE OF cell` : sql``}`);
  requireExhausted(cells.length<=2048, "unbounded canonical cell inventory");
  const children = await db.execute<DiagnosticRow>(sql`SELECT id,parent_job_id FROM sim_jobs
    WHERE parent_job_id IN (${uuidList(state.jobs.map(row => String(row.id)))}) ORDER BY id LIMIT 513
    ${lock ? sql`FOR SHARE` : sql``}`);
  requireExhausted(children.length<=512, "unbounded child ownership");
  signal?.throwIfAborted();
  return diagnosticJson({ state,members,candidates,histories,raw,children,planClaims,cells });
}

export function exhaustedGroupBlockers(group: ExhaustedGroup, reviewed: ReadonlySet<string>) {
  return group.members.filter(({unit,unsettled}) => unsettled || unit.lease_token!==null ||
    unit.lease_owner!==null || unit.lease_until!==null ||
    (!reviewed.has(unit.id) && !["complete","gap"].includes(unit.state))).map(row => String(row.unit.id));
}

function execution(group: ExhaustedGroup, jobId: string) {
  const { state } = group;
  const context = state.context!;
  const job = state.jobs.find(row => row.id===jobId);
  const dispatch = state.dispatches.find(row => row.sim_job_id===jobId);
  const stop = state.stops.find(row => row.sim_job_id===jobId);
  requireExhausted(job && dispatch && stop, "missing registered execution, assignment or native stop");
  requireExhausted(job.ingested_at!==null && job.ingest_lease_token===null && job.ingest_lease_expires_at===null &&
    !job.unsettled_sibling && !job.pending_report && !job.archive_tail && !job.conflict &&
    !job.result_owner && !job.runtime_owner && !job.runtime_charge,
  "execution has incomplete ingestion, pending replay or competing ownership");
  requireExhausted(dispatch.solver.revoked_at===null && dispatch.promise.registered_solver_id===dispatch.solver_id &&
    ["cancelled","expired","fulfilled"].includes(dispatch.promise.status) && !dispatch.active_point && !dispatch.cancellation_pending &&
    dispatch.promise.airfoil_id===job.airfoil_id && dispatch.promise.simulation_preset_revision_id===job.simulation_preset_revision_id,
  "registered assignment or promise is not settled");
  assertProgressiveExecutionIdentity(jobId,job.engine_job_id,job.request_payload);
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
    executionId:jobId,solverId:dispatch.solver_id,promiseId:dispatch.promise_id,contentSignature:dispatch.content_signature,
  });
  requireExhausted(same(envelope.request,job.request_payload.engineRequest) && same(envelope.scope,job.request_payload.progressive) &&
    envelope.scope.epochId===state.epoch?.id && envelope.scope.generationId===context.generation.id &&
    envelope.scope.targetId===context.target.id && envelope.scope.stage===2 && !envelope.scope.continuation &&
    dispatch.promise.aoa_count===envelope.scope.units.length && job.campaign_id===state.campaign?.id &&
    job.airfoil_id===context.target.airfoil_id && job.reference_chord_m===envelope.request.chord_lengths![0] &&
    envelope.request.speeds![0]===context.target.physical.flow.speedMps &&
    envelope.request.chord_lengths![0]===context.target.physical.reference.referenceLengthM,
  "signed launch changed its current epoch, generation, target, stage or physical setup");
  const owned = job.owned_units as DiagnosticRow[] | null;
  requireExhausted(owned && owned.length===envelope.scope.units.length && owned.every(attempt =>
    state.units.some(row => row.unit.id===attempt.unit_id) &&
    state.attempts.some(row => row.token===attempt.token && row.sim_job_id===jobId) &&
    attempt.generation_id===context.generation.id && attempt.target_id===context.target.id && attempt.stage===2 &&
    attempt.execution_recipe_id===envelope.scope.recipeId && envelope.scope.units.some(unit =>
      unit.unitId===attempt.unit_id && unit.token===attempt.token && unit.alpha===attempt.aoa_deg)),
  "signed launch differs from complete original job membership");
  const proof = stop.proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  requireExhausted(stop.engine_job_id===jobId && stop.epoch_id===state.epoch?.id && proof.job_id===jobId &&
    analysisContentHash(proof)===stop.proof_signature &&
    new Date(stop.observed_at).getTime()===Date.parse(proof.observed_at), "native stop identity, time or signature changed");
  const recipe = state.recipes.find(row => row.id===envelope.scope.recipeId);
  requireExhausted(recipe && recipe.source_revision_id===context.scope.revision_id &&
    recipe.execution_revision_id===job.simulation_preset_revision_id &&
    analysisContentHash({ sourceRevisionId:recipe.source_revision_id,recipe:recipe.recipe })===recipe.id &&
    diagnosticPhysicalTarget(context.target.physical,recipe.snapshot as SimulationSetupSnapshot)===context.target.id,
  "execution recipe or immutable source setup changed");
  const reports = state.reports.filter(row => row.sim_job_id===jobId);
  requireExhausted(reports.every((row,index) => Number(row.sequence)===index+1 && row.inventory && row.applied &&
    row.applied.content_signature===row.content_signature && row.inventory.report_content_signature===row.content_signature &&
    Number(row.inventory.source_count)===Number(row.source_count) &&
    ((row.archive_bundle_id===null && row.archived_at===null) || (row.bundle && row.member && row.archived_at!==null))),
  "report history is unapplied, incomplete, changed or missing archive custody");
  const noStart = proof.ownership_basis==="never_started_cancellation_fence";
  if (noStart) requireExhausted(job.status==="cancelled" && job.engine_state==="cancelled" &&
    job.completed_cases===0 && !job.no_start_contradiction &&
    !state.diagnostics.some(row => row.sim_job_id===jobId) &&
    state.attempts.filter(row => row.sim_job_id===jobId).every(row =>
      row.outcome==="cancelled" && row.active_seconds===0 && row.finished_at!==null),
  "a no-start job or a shared member contains work or output");
  else requireExhausted(proof.ownership_basis==="recorded_execution_namespace" &&
    ((job.status==="done" && job.engine_state==="completed") || (job.status==="failed" && job.engine_state==="failed")),
  "physical parent is not an authenticated terminal execution");
  return { job,dispatch,stop,recipe,envelope,reports,noStart };
}

async function prepareNoStart(db: DB, value: ReturnType<typeof execution>) {
  const signed: unknown[] = [];
  for (const header of value.reports) {
    const report = await readProgressiveReport(db,{ sourceKind:"remote",executionId:value.job.id,
      sequence:Number(header.sequence),contentSignature:header.content_signature });
    const checked = validateProgressiveRemoteReport(report,value.envelope);
    requireExhausted(checked.contentSignature===header.content_signature && report.sequence===Number(header.sequence) &&
      report.status.completed_cases===0 && (report.result===null || report.result.polars.every(polar =>
        polar.points.length===0 && (polar.attempts?.length ?? 0)===0)) &&
      (report.status.solver_budget_progress==null || report.status.solver_budget_progress.cases.every(row =>
        row.solver_active_seconds===0 && row.solver_running===false)), "signed no-start history contains work or output");
    if (header===value.reports.at(-1)) requireExhausted(isFinalProgressiveRemoteReport(report) &&
      report.status.state==="cancelled" && same(report.stopProof,value.stop.proof) &&
      (report.result===null || report.result.state==="cancelled"), "last no-start report does not match the native stop");
    signed.push({ sequence:report.sequence,signature:checked.contentSignature });
  }
  // A native pre-submission cancellation can have no worker reports. Its
  // authenticated cancellation fence and complete job-wide zero-work inventory
  // above are still required; an absent report is never a substitute for them.
  return analysisContentHash(signed);
}

/** The ordinary targeted planner deliberately refuses a parent with children.
 * Here execution() has proved the complete closed child membership and the
 * caller has proved the exact two claims. Reuse its signed point/receipt
 * comparison and exact signature construction without reopening that planner. */
async function proveTargetedDiagnostic(db: DB, group: ExhaustedGroup,
  parent: ReturnType<typeof execution>, original: DiagnosticRow, plan: DiagnosticRow, alpha: number,
  attemptReader?: AttemptEvidenceArchiveReader) {
  return withPreparedProgressiveRemoteRetention(db,parent.job.id,attemptReader ?? progressiveRetentionReader(),async () => {
    const sources = (await readProgressiveRemoteSourceClassifications(db,parent.job.id)).filter(row => row.aoaDeg===alpha);
    const stored = group.state.diagnostics.filter(row => row.sim_job_id===parent.job.id &&
      row.point_content_signature===plan.diagnostic_point_content_signature);
    requireExhausted(sources.length===1 && sources[0].kind!=="requires_evidence" && sources[0].failureKind==="hard_solver" &&
      stored.length===1 && parent.reports.length>0, "targeted diagnosis lacks unique retained source history");
    const source = sources[0];
    const receipt = stored[0].receipt as ProgressiveRemoteDiagnosticReceipt;
    requireExhausted(receipt.version===2 && receipt.kind==="retained-progressive-diagnostic" && receipt.failureKind==="hard_solver" &&
      receipt.executionId===parent.job.id && receipt.sequence===Number(stored[0].sequence) &&
      receipt.pointContentSignature===source.pointContentSignature && typeof receipt.receivedAt==="string" &&
      Number.isFinite(Date.parse(receipt.receivedAt)), "targeted diagnostic receipt identity or version changed");
    const input = { engineJobId:parent.job.id,solverId:parent.dispatch.solver_id,promiseId:parent.dispatch.promise_id,
      aoaDeg:alpha,engineCaseSlug:source.engineCaseSlug };
    const anchor = await resolveProgressiveRemoteEvidence(db,{ ...input,progressiveEvidence:receipt });
    const first = source.sequence===receipt.sequence ? anchor : await resolveProgressiveRemoteEvidence(db,{ ...input,progressiveEvidence:source });
    const last = parent.reports.at(-1)!;
    const terminal = await readProgressiveReport(db,{ sourceKind:"remote",executionId:parent.job.id,
      sequence:Number(last.sequence),contentSignature:last.content_signature });
    const checked = validateProgressiveRemoteReport(terminal,parent.envelope);
    requireExhausted(anchor && first && source.sequence<=receipt.sequence && checked.contentSignature===last.content_signature &&
      terminal.sequence===Number(last.sequence) && isFinalProgressiveRemoteReport(terminal) && same(terminal.stopProof,parent.stop.proof) &&
      terminal.status.completed_cases===parent.job.completed_cases &&
      anchor.contentSignature===receipt.pointContentSignature && progressiveReportedDiagnosticFailureKind(anchor.point)==="hard_solver" &&
      progressiveRemotePointProjection(anchor).regime==="rans" && anchor.point.unsteady===false &&
      typeof anchor.point.solver_active_seconds==="number" && Number.isFinite(anchor.point.solver_active_seconds) &&
      anchor.point.solver_active_seconds<=original.active_seconds &&
      same(progressiveRemotePointProjection(anchor).evidencePayload,progressiveRemotePointProjection(first).evidencePayload) &&
      [first.report,terminal].every(report => same(anchor.report.result?.engine ?? null,report.result?.engine ?? null) &&
        same(anchor.report.status.engine ?? null,report.status.engine ?? null) &&
        same(anchor.report.result?.mesh_recovery_version ?? null,report.result?.mesh_recovery_version ?? null)),
    "targeted diagnostic replay changed its exact raw warning, engine, point or terminal generation");
    assertProgressiveRemotePhysicalCase(anchor,parent.recipe.snapshot as SimulationSetupSnapshot);
    const current = terminal.result ? progressiveReportedPointSources(terminal.result).filter(row => row.point.aoa_deg===alpha) : [];
    requireExhausted(current.length===1 && current[0].contentSignature===source.pointContentSignature &&
      [first.report,anchor.report,terminal].every(report => !report.result?.polars.some(polar => polar.rans_precalc_promotion!=null)) &&
      !(parent.envelope.scope.units.length>1 && parent.envelope.request.solver?.rans_failure_policy==="abort_for_precalc" && alpha>=0 && alpha<=5),
    "targeted diagnosis is superseded, omitted or belongs to whole-sweep promotion");
    const unsigned = { attemptToken:String(original.token),executionId:parent.job.id,
      pointContentSignature:receipt.pointContentSignature,receiptSignature:analysisContentHash(receipt),
      failureKind:"hard_solver",recipe:parent.recipe.recipe,reference:source,receipt,
      assignmentSignature:parent.envelope.contentSignature,stopSignature:parent.stop.proof_signature };
    requireExhausted(analysisContentHash(unsigned)===plan.diagnostic_signature, "targeted diagnostic signature no longer matches its immutable plan");
    return analysisContentHash(unsigned);
  });
}

/** Full external authentication happens before the final admission transaction.
 * That transaction compares the entire pinned DB snapshot without cold reads. */
export async function proveExhaustedGroup(db: DB, group: ExhaustedGroup,
  options: { attemptReader?: AttemptEvidenceArchiveReader; signal?: AbortSignal } = {}) {
  options.signal?.throwIfAborted();
  const { state } = group;
  const context = state.context!;
  requireExhausted(state.epoch && state.campaign && ["active","attention","paused"].includes(state.campaign.status) &&
    context.generation.status==="active" && context.generation.epoch_id===state.epoch.id &&
    context.generation.campaign_id===state.campaign.id &&
    context.generation.plan_revision_id===state.campaign.current_plan_revision_id && !context.generation.benchmark_only &&
    context.work.stage===2 && context.work.state==="pending" && context.effective_stage===2 &&
    context.work.lease_token===null && context.work.lease_owner===null && context.work.lease_until===null,
  "scope is not a current unowned initial FAST work group");
  requireExhausted(group.children.every(child => state.jobs.some(job => job.id===child.id)),
    "an additional child execution exists outside the settled history");
  const executions = new Map(state.jobs.map(job => [String(job.id),execution(group,job.id)]));
  const parent = executions.get(state.simJobId)!;
  requireExhausted(!parent.noStart && parent.job.status==="done" && parent.job.engine_state==="completed",
    "failed attempt does not belong to the exact completed parent job");
  const sources: unknown[] = [];
  const sweepSources = new Map<string,Awaited<ReturnType<typeof readProgressiveDiagnosticRecoverySources>>>();
  for (const value of executions.values()) if (value.noStart)
    sources.push({ jobId:value.job.id,noStartSignature:await prepareNoStart(db,value) });
  for (const candidateRow of group.candidates) {
    options.signal?.throwIfAborted();
    const candidate = fastNoStartGapProof.asCandidate(candidateRow);
    const position = state.units.find(row => row.unit.id===candidate.id)!;
    const history = group.histories.find(row => row.unitId===candidate.id)!.history;
    const plans = state.plans.filter(row => row.unit_id===candidate.id);
    requireExhausted(plans.length===1, "reviewed unit needs one immutable recovery plan");
    const plan = plans[0];
    requireExhausted(plan.ordinal===1 && ["hard_solver","needs_urans"].includes(plan.reason) &&
      (plan.scope==="targeted" || (plan.scope==="original_sweep" && plan.reason==="hard_solver")) &&
      plan.parent_job_id===state.simJobId && plan.parent_attempt_token===position.parent_attempt_token,
    "plan type, original parent or ordinal changed");
    const claims = state.claims.filter(row => state.attempts.some(attempt =>
      attempt.unit_id===candidate.id && attempt.token===row.attempt_token));
    const children = history.filter(row => row.proof &&
      (row.proof as EngineExecutionStopProof).ownership_basis==="never_started_cancellation_fence");
    requireExhausted(claims.length===2 && children.length===2 && claims.every(claim =>
      claim.recovery_plan_id===plan.id && children.some(child => child.token===claim.attempt_token)) &&
      group.planClaims.filter(row => row.recovery_plan_id===plan.id).length===2 &&
      group.planClaims.filter(row => row.recovery_plan_id===plan.id).every(row => row.unit_id===candidate.id) &&
      history.some(row => row.token===plan.parent_attempt_token && row.sim_job_id===plan.parent_job_id && row.outcome==="failed") &&
      history.length===3 && candidate.attempts===3 && candidate.recorded_attempts===3 && candidate.never_started_attempts===2 &&
      candidate.ordinary_retry_history_available===false && candidate.no_accepted_history_and_settled===true &&
      fastNoStartGapProof.validateHistory(candidate,history,"completed"), "history or exact exhausted claim pair failed proof");
    const original = state.attempts.find(row => row.token===plan.parent_attempt_token)!;
    requireExhausted(children.every(child => {
      const attempt = state.attempts.find(row => row.token===child.token)!;
      const childExecution = executions.get(child.sim_job_id!)!;
      return new Date(attempt.started_at).getTime()>=new Date(original.started_at).getTime() &&
        childExecution.noStart && same(childExecution.recipe.recipe,plan.recipe) &&
        childExecution.envelope.scope.units.find(unit => unit.token===child.token)?.activeBudgetSeconds===
          candidate.active_budget_seconds-candidate.active_seconds;
    }), "a claim predates its parent or changed the authorized execution recipe");
    requireExhausted(candidate.state==="pending" && candidate.purpose==="initial" && candidate.active_seconds>=0 &&
      candidate.active_seconds<candidate.active_budget_seconds && candidateRow.lease_token===null &&
      candidateRow.lease_owner===null && candidateRow.lease_until===null && position.retry_ready===true &&
      candidate.error==="unstarted submission retry budget exhausted or history incomplete" &&
      !group.cells.some(row => row.cell.aoa_deg===candidate.aoa_deg &&
        (row.accepted || ["queued","running"].includes(row.cell.status))) &&
      !position.extension && !position.publication_recovery && !position.reserved && !position.competing_owner &&
      context.scope.angles.includes(candidate.aoa_deg) && same(position.unit.recipe,parent.recipe.recipe) &&
      same(position.unit.recipe,{ ...context.scope.recipes.fast,
        selection:position.unit.recipe.selection,turbulentPrandtl:position.unit.recipe.turbulentPrandtl }) &&
      candidateRow.protected_state===false, "unit is leased, protected, retryable or outside its original FAST recipe");
    const executedSolver = parent.envelope.request.solver?.flow_solver_family;
    const baseRecipe = plan.reason==="hard_solver" && executedSolver
      ? { ...parent.recipe.recipe,selection:{ ...parent.recipe.recipe.selection,solver:executedSolver } }
      : parent.recipe.recipe;
    const expectedRecipe = progressiveUnsteadyRecipe(baseRecipe,plan.reason);
    requireExhausted(expectedRecipe && same({ ...expectedRecipe,uransFidelity:"precalc" },plan.recipe),
      "immutable plan differs from the original bounded recovery recipe");
    if (plan.diagnostic_attempt_id!==null) {
      requireExhausted(plan.diagnostic_point_content_signature===null && group.raw.every(raw =>
        matchesOriginalAttemptDigest(raw,raw.evidence_signature)), "parent raw evidence changed or diagnostic authority is ambiguous");
      const raw = group.raw.find(row => row.id===plan.diagnostic_attempt_id);
      const trigger = state.attempts.find(row => row.token===raw?.attempt_token);
      const physical = state.units.find(row => row.unit.id===trigger?.unit_id);
      requireExhausted(raw && trigger && physical && raw.sim_job_id===state.simJobId && raw.engine_job_id===state.simJobId &&
        raw.airfoil_id===context.target.airfoil_id && raw.simulation_preset_revision_id===parent.recipe.execution_revision_id &&
        raw.aoa_deg===physical.unit.aoa_deg && raw.evidence_signature===plan.diagnostic_signature &&
        !(raw.status==="done" && raw.valid_for_polar && raw.classification?.state==="accepted") &&
        (plan.reason==="hard_solver" ? raw.evidence_payload?.failure_disposition==="hard_solver" :
          raw.regime==="rans" && raw.classification?.state==="needs_urans" &&
          !["infrastructure","deterministic_mesh","material_domain"].includes(raw.evidence_payload?.failure_disposition)) &&
        (plan.scope==="targeted" ? raw.attempt_token===plan.parent_attempt_token :
          raw.regime==="rans" && raw.aoa_deg>=0 && raw.aoa_deg<=5 &&
          parent.envelope.scope.units.length>1 && parent.envelope.request.solver?.rans_failure_policy==="abort_for_precalc"),
      "raw diagnostic differs from the exact authorized parent, failure or original sweep");
      sources.push({ unitId:candidate.id,rawSignature:analysisContentHash(raw) });
      if (plan.scope==="original_sweep") {
        const angles = parent.envelope.request.aoa!.angles!;
        const sorted = [...angles].sort((a,b) => a-b);
        const ordered = sorted.includes(0) ? [0,...sorted.filter(a => a>0),...sorted.filter(a => a<0).reverse()] : sorted;
        const attempted = ordered.slice(0,ordered.indexOf(raw.aoa_deg)+1);
        requireExhausted(same([...new Set(group.raw.map(row => row.aoa_deg))].sort((a,b) => a-b),[...attempted].sort((a,b) => a-b)),
          "raw original-sweep history changed its exact attempted and omitted members");
      }
    } else {
      requireExhausted(plan.reason==="hard_solver" && typeof plan.diagnostic_point_content_signature==="string",
        "missing exclusive hard-solver diagnostic receipt");
      if (plan.scope==="targeted") {
        sources.push(await proveTargetedDiagnostic(db,group,parent,original,plan,candidate.aoa_deg,options.attemptReader));
      } else {
        const receipt = state.diagnostics.find(row => row.sim_job_id===state.simJobId &&
          row.point_content_signature===plan.diagnostic_point_content_signature);
        const reference = receipt?.receipt;
        const key = `${plan.diagnostic_point_content_signature}:${plan.diagnostic_signature}`;
        if (!sweepSources.has(key)) sweepSources.set(key,reference
          ? await withPreparedProgressiveRemoteRetention(db,state.simJobId,options.attemptReader ?? progressiveRetentionReader(),
            () => readProgressiveDiagnosticRecoverySources(db,state.simJobId,reference)) : null);
        const trigger = sweepSources.get(key);
        requireExhausted(trigger && analysisContentHash(trigger.reference)===plan.diagnostic_signature,
          "original-sweep diagnostic or complete retained source history changed");
        sources.push({ unitId:candidate.id,reference:trigger.reference });
      }
    }
  }
  options.signal?.throwIfAborted();
  return analysisContentHash(sources);
}
