import { sql } from "drizzle-orm";
import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { progressiveCfdNoAcceptedHistoryAndSettledSql } from "./progressive-attempt-budget";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { effectiveProgressiveStageSql, progressiveFastTargetSettledSql, progressiveTargetMachSql } from "./progressive-execution-policy";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { validateProgressiveRemoteReport, type ProgressiveRemoteReport } from "./progressive-remote-report";
import { projectSignedProgressivePoint } from "./progressive-remote-point-projection";
import { visitInstalledRemoteJsonl } from "./progressive-report-reader";
import { assertProgressiveReportArchiveIdentity, parseReportJson, reportTextIdentity, reportValidationValue,
  type ProgressiveReportArchiveReadIdentity } from "./progressive-report-archive";

const KIND = "progressive-unused-material-claim-v1" as const;
const NO_EVIDENCE = "terminal execution has no measured case evidence";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
const MAX_REPORTS = 5120;
const MAX_BUNDLES = 40;
const MAX_REPORT_BYTES = 8 * 1024 * 1024;
const MAX_HISTORY_BYTES = 64 * 1024 * 1024;
type Row = Record<string, any>;
const json = (value: unknown) => JSON.parse(JSON.stringify(value));
const same = (a: unknown, b: unknown) => canonicalAnalysisJson(json(a)) === canonicalAnalysisJson(json(b));
function requireUnused(value: unknown, message: string): asserts value {
  if (!value) throw new Error("Unused material claim refused: " + message);
}

export interface UnusedMaterialClaimSelection {
  campaignId: string;
  unitId: string;
  attemptToken: string;
  recoveryPlanId: string;
  executionId: string;
  operator: string;
  reason: string;
}
export interface UnusedMaterialClaimManifest {
  kind: typeof KIND;
  selection: UnusedMaterialClaimSelection;
  stateSignature: string;
  source: Record<string, unknown>;
  signature: string;
}

function selection(input: UnusedMaterialClaimSelection): UnusedMaterialClaimSelection {
  requireUnused(input && Object.keys(input).sort().join(",") ===
    "attemptToken,campaignId,executionId,operator,reason,recoveryPlanId,unitId" &&
    [input.campaignId, input.unitId, input.attemptToken, input.recoveryPlanId, input.executionId]
      .every(id => typeof id === "string" && UUID.test(id)) &&
    typeof input.operator === "string" && input.operator.trim().length > 0 && input.operator.length <= 200 &&
    typeof input.reason === "string" && input.reason.trim().length > 0 && input.reason.length <= 1000,
  "select one exact campaign, unit, consumed claim, plan and execution with operator/reason");
  return { ...input };
}

/** Local limits are restored even inside a caller's savepoint. No test,
 * scheduler, submission, solver control or external read is started here. */
async function bounded<T>(db: DB, run: (tx: DB) => Promise<T>): Promise<T> {
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    const settings = await tx.execute<{ name: string; setting: string; value: string }>(sql`
      SELECT name,setting,current_setting(name) AS value FROM pg_settings
      WHERE name IN ('statement_timeout','lock_timeout','jit','join_collapse_limit','from_collapse_limit')`);
    const cap = (name: string, maximum: number) => `${Math.min(Number(settings.find(s => s.name === name)!.setting) || maximum, maximum)}ms`;
    await tx.execute(sql`SELECT set_config('statement_timeout',${cap("statement_timeout", 15_000)},true),
      set_config('lock_timeout',${cap("lock_timeout", 2_000)},true),set_config('jit','off',true),
      set_config('join_collapse_limit','1',true),set_config('from_collapse_limit','1',true)`);
    const result = await run(tx);
    await tx.execute(sql`SELECT ${sql.join(settings.map(s => sql`set_config(${s.name},${s.value},true)`), sql`,`)}`);
    return result;
  });
}

/** A descendant is normally newer work. The sole exception is a separately
 * stopped, never-started continuation of another angle in this exact work.
 * Parent/child job locks fence FK-linked insertions; all reads remain bounded
 * and archived report bodies are deliberately not read here. */
async function unrelatedCancelledContinuation(db: DB, context: {
  epoch: Row; campaign: Row; scope: Row; producer: Row; dispatch: Row; recipe: Row;
}, lock: boolean) {
  const { epoch, campaign, scope, producer } = context;
  const children = await db.execute<Row>(sql`SELECT * FROM sim_jobs
    WHERE parent_job_id=${producer.id}::uuid ORDER BY id LIMIT 2 ${lock ? sql`FOR UPDATE` : sql``}`);
  if (!children.length) return null;
  requireUnused(children.length === 1, "only one independently proven unused sibling continuation is permitted");
  const job = children[0];
  requireUnused(job.id !== producer.id && job.engine_job_id === job.id && job.campaign_id === campaign.id &&
    job.airfoil_id === producer.airfoil_id && job.status === "cancelled" && job.engine_state === "cancelled" &&
    job.ingestedAt !== null && job.ingest_lease_token === null && job.ingest_lease_claimed_at === null &&
    job.ingest_lease_expires_at === null && job.completed_cases === 0 && job.total_cases === 1,
  "sibling continuation is not an idle, ingested, exact cancelled one-case execution");
  const claims = await db.execute<Row>(sql`SELECT *,started_at::text AS exact_started_at,finished_at::text AS exact_finished_at,
      lease_until::text AS exact_lease_until FROM progressive_cfd_attempts WHERE sim_job_id=${job.id}::uuid
    ORDER BY token LIMIT 2 ${lock ? sql`FOR UPDATE` : sql``}`);
  requireUnused(claims.length === 1 && claims[0].outcome === "cancelled" && claims[0].active_seconds === 0 &&
    claims[0].finished_at !== null && claims[0].unit_id !== scope.unit.id,
  "sibling continuation requires its own sole cancelled zero-time claim");
  const claim = claims[0];
  const [unit] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_units WHERE id=${claim.unit_id}::uuid
    ${lock ? sql`FOR UPDATE` : sql``}`);
  requireUnused(unit && unit.work_id === scope.work.id && unit.aoa_deg !== scope.unit.aoa_deg &&
    unit.purpose === "precise" && unit.policy_version === scope.unit.policy_version && unit.state !== "leased" &&
    unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null,
  "sibling continuation is not a different unleased angle of the same work");
  const [extension] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_budget_extensions WHERE unit_id=${unit.id}::uuid
    ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(extension && extension.state === "exhausted" && extension.claim_attempt_token === claim.token &&
    extension.claimed_at !== null && extension.consumed_at !== null && extension.source_engine_job_id === producer.id,
  "sibling continuation has no exact exhausted extension owned by its cancelled claim");
  // raw.source is a column, so source.* must explicitly select the attempt row.
  const sources = await db.execute<Row>(sql`SELECT to_jsonb(source.*) AS attempt,source.unit_id,source.execution_recipe_id,
      source.outcome AS source_outcome,source.finished_at IS NOT NULL AS source_finished,
      receipt.result_attempt_id,receipt.attempt_token,receipt.evidence_signature,receipt.solver_active_seconds,
      receipt.budget_guard_exhausted,raw.aoa_deg,raw.engine_job_id,raw.engine_case_slug,raw.simulation_preset_revision_id,
      raw.regime,${attemptDigestColumns(sql`raw`, true)}
    FROM progressive_cfd_attempts source JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=source.token
    JOIN result_attempts raw ON raw.id=receipt.result_attempt_id AND raw.sim_job_id=source.sim_job_id
    WHERE source.token=${extension.source_attempt_token}::uuid AND receipt.result_attempt_id=${extension.source_result_attempt_id}::uuid
      AND source.sim_job_id=${producer.id}::uuid ORDER BY receipt.result_attempt_id LIMIT 2
    ${lock ? sql`FOR SHARE OF source,receipt,raw` : sql``}`);
  requireUnused(sources.length === 1, "sibling continuation lacks its own exact source attempt and receipt");
  const { source_outcome: sourceOutcome, source_finished: sourceFinished, ...source } = sources[0];
  requireUnused(source.unit_id === unit.id && source.aoa_deg === unit.aoa_deg,
    "sibling continuation changed its source unit or angle");
  requireUnused(source.engine_job_id === producer.id && source.engine_case_slug === extension.source_engine_case_slug,
    "sibling continuation changed its source execution or case");
  requireUnused(source.regime === "urans", "sibling continuation requires a URANS source");
  requireUnused(source.execution_recipe_id === context.dispatch.envelope.scope.recipeId,
    "sibling source recipe differs from the signed dispatch");
  requireUnused(source.simulation_preset_revision_id === producer.simulation_preset_revision_id,
    "sibling source revision differs from its producer");
  requireUnused(["failed", "complete"].includes(sourceOutcome) && sourceFinished === true,
    "sibling source attempt lacks a finished failure or completion");
  requireUnused(source.budget_guard_exhausted === true, "sibling source did not exhaust its case budget");
  requireUnused(source.evidence_signature === extension.source_evidence_signature &&
    matchesOriginalAttemptDigest(source, extension.source_evidence_signature),
    "sibling source evidence differs from its immutable receipt or extension");
  const [disarmed] = await db.execute(sql`SELECT
    NOT EXISTS(SELECT 1 FROM sim_jobs descendant WHERE descendant.parent_job_id=${job.id}::uuid) AND
    NOT EXISTS(SELECT 1 FROM result_attempts raw WHERE raw.sim_job_id=${job.id}::uuid OR raw.engine_job_id=${job.id}) AND
    NOT EXISTS(SELECT 1 FROM solver_evidence_artifacts artifact WHERE artifact.sim_job_id=${job.id}::uuid OR artifact.engine_job_id=${job.id}) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence WHERE attempt_token=${claim.token}::uuid) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_runtime_progress WHERE attempt_token=${claim.token}::uuid
      AND (active_seconds<>0 OR solver_running)) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts later
      JOIN progressive_cfd_attempts cancelled ON cancelled.token=${claim.token}::uuid
      WHERE later.unit_id=${unit.id}::uuid AND
        (later.started_at,later.token)>(cancelled.started_at,cancelled.token)) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_units owned WHERE owned.lease_token=${claim.token}::uuid) AS value`);
  requireUnused(disarmed?.value === true, "sibling continuation has evidence, descendants, runtime or newer ownership");
  const [dispatch] = await db.execute<Row>(sql`SELECT d.*,p.status AS promise_status,p.registered_solver_id,p.airfoil_id,
      p.simulation_preset_revision_id,p.aoa_count,p.response_payload,s.instance_id,s.revoked_at
    FROM progressive_remote_dispatches d JOIN sync_sweep_promises p ON p.id=d.promise_id
    JOIN registered_remote_solvers s ON s.id=d.solver_id WHERE d.sim_job_id=${job.id}::uuid
    ${lock ? sql`FOR UPDATE OF d,p FOR SHARE OF s` : sql``}`);
  requireUnused(dispatch && dispatch.solver_id === context.dispatch.solver_id && dispatch.registered_solver_id === dispatch.solver_id &&
    dispatch.revoked_at === null && dispatch.promise_status === "cancelled" && dispatch.aoa_count === 1 &&
    dispatch.airfoil_id === job.airfoil_id && dispatch.simulation_preset_revision_id === job.simulation_preset_revision_id,
  "sibling continuation changed its registered solver or cancelled physical promise");
  assertProgressiveExecutionIdentity(job.id, job.engine_job_id, job.request_payload);
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, { executionId: job.id, solverId: dispatch.solver_id,
    promiseId: dispatch.promise_id, contentSignature: dispatch.content_signature });
  const owned = envelope.scope.units[0], continuation = envelope.scope.continuation;
  requireUnused(continuation, "sibling child is not an explicitly assigned continuation");
  requireUnused(envelope.scope.units.length === 1 && owned.unitId === unit.id && owned.alpha === unit.aoa_deg && owned.token === claim.token &&
    envelope.scope.epochId === epoch.id && envelope.scope.generationId === scope.generation_id &&
    envelope.scope.targetId === scope.work.target_id && envelope.scope.stage === scope.work.stage && envelope.scope.stage === 3 &&
    envelope.scope.recipeId === claim.execution_recipe_id && same(envelope.scope, job.request_payload.progressive) &&
    same(envelope.request, job.request_payload.engineRequest) && same(envelope.request.aoa, { angles: [unit.aoa_deg] }) &&
    continuation.extensionId === unit.id && continuation.sourceResultAttemptId === source.result_attempt_id &&
    continuation.engineJobId === producer.id && continuation.engineCaseSlug === source.engine_case_slug &&
    continuation.extensionSeconds === extension.extension_seconds,
  "sibling continuation changed its single-angle signed assignment or exact saved source");
  const [recipe] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes WHERE id=${claim.execution_recipe_id}
    ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(recipe && recipe.execution_revision_id === job.simulation_preset_revision_id &&
    recipe.source_revision_id === scope.source_revision_id && recipe.recipe.selection?.solver === context.recipe.recipe.selection?.solver &&
    analysisContentHash({ sourceRevisionId: recipe.source_revision_id, recipe: recipe.recipe }) === recipe.id,
  "sibling continuation changed its independently bound execution recipe");
  for (const key of ["expected_engine", "airfoil", "fluid", "flow_state", "roughness", "mesh", "urans_mesh", "urans_precalc_mesh",
    "solver", "speeds", "chord_lengths"] as const)
    requireUnused(same(envelope.request[key] ?? null, context.dispatch.envelope.request[key] ?? null),
      "sibling continuation differs from its producer's physical or numerical request");
  const [runtime] = await db.execute<Row>(sql`SELECT r.*,progressive_unused_material_runtime_pin(r) AS runtime_pin,
      r.observed_at=(r.observation->>'observed_at')::timestamptz AS exact_time FROM progressive_cfd_runtime_progress r
    WHERE attempt_token=${claim.token}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
  // A no-start cancellation need not emit runtime progress. If a row exists,
  // pin and authenticate that child's own zero observation, never its parent's.
  requireUnused(!runtime || (runtime.engine_job_id === job.id && runtime.active_seconds === 0 && runtime.solver_running === false &&
    runtime.limit_seconds === owned.activeBudgetSeconds && runtime.observation.job_id === job.id &&
    runtime.observation.case?.aoa_deg === unit.aoa_deg && runtime.observation.case?.chord === envelope.request.chord_lengths![0] &&
    runtime.observation.case?.speed === envelope.request.speeds![0] && runtime.observation.case?.limit_seconds === owned.activeBudgetSeconds &&
    runtime.observation.case?.solver_active_seconds === 0 && runtime.observation.case?.solver_running === false &&
    runtime.exact_time === true && SHA.test(runtime.runtime_pin) && analysisContentHash(runtime.observation) === runtime.observation_signature),
  "sibling continuation has a changed or foreign runtime observation");
  const stops = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops WHERE sim_job_id=${job.id}::uuid
    LIMIT 2 ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(stops.length === 1, "sibling continuation requires one independent stopped assignment");
  const stop = stops[0];
  validateProgressiveExecutionStopProof(stop.proof);
  requireUnused(stop.engine_job_id === job.id && stop.epoch_id === epoch.id && stop.proof.job_id === job.id &&
    stop.proof.ownership_basis === "never_started_cancellation_fence" && stop.proof.fence === "cancel_marker" &&
    analysisContentHash(stop.proof) === stop.proof_signature,
  "sibling continuation lacks its exact authenticated never-started cancellation fence");
  const [promiseIdle] = await db.execute(sql`SELECT
    NOT EXISTS(SELECT 1 FROM sync_sweep_promise_points WHERE promise_id=${dispatch.promise_id}::uuid AND status='active') AND
    NOT EXISTS(SELECT 1 FROM sync_remote_promise_cancellations WHERE promise_id=${dispatch.promise_id}::uuid AND state<>'delivered') AS value`);
  requireUnused(promiseIdle?.value === true, "sibling continuation promise is not disarmed");
  const headers = await db.execute<Row>(sql`SELECT r.sequence,r.content_signature,r.archive_bundle_id,r.archived_at,r.result_payload_hash,
      concat_ws(':',r.tableoid,r.xmin,r.ctid) AS tuple_version FROM progressive_remote_reports r
    WHERE r.sim_job_id=${job.id}::uuid ORDER BY r.sequence LIMIT 2 ${lock ? sql`FOR SHARE OF r` : sql``}`);
  const bundles = await db.execute<Row>(sql`SELECT * FROM public.progressive_report_archive_bundles
    WHERE source_kind='remote' AND sim_job_id=${job.id}::uuid ORDER BY id LIMIT 2 ${lock ? sql`FOR SHARE` : sql``}`);
  const members = await db.execute<Row>(sql`SELECT * FROM public.progressive_report_archive_members
    WHERE source_kind='remote' AND member_kind='report' AND sim_job_id=${job.id}::uuid
    ORDER BY sequence LIMIT 2 ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(headers.length === 1 && bundles.length === 1 && members.length === 1,
    "sibling continuation requires exactly one archived cancellation report");
  const header = headers[0], bundle = bundles[0], member = members[0];
  requireUnused(Number(header.sequence) === 1 && header.archive_bundle_id === bundle.id && header.archived_at !== null &&
    header.result_payload_hash === null && member.bundle_id === bundle.id && Number(member.sequence) === 1 &&
    member.content_signature === header.content_signature && bundle.archive_format === "jsonl" && bundle.verified_at !== null &&
    Number(bundle.member_count) === 1 && Number(bundle.first_sequence) === 1 && Number(bundle.last_sequence) === 1 &&
    Number.isSafeInteger(Number(member.report_byte_size)) && Number(member.report_byte_size) > 0 &&
    Number(member.report_byte_size) <= MAX_REPORT_BYTES && Number(bundle.stored_byte_size) <= MAX_HISTORY_BYTES,
  "sibling continuation changed its exact sequence-one archived member custody");
  memberIdentity(bundle, member);
  return { job, claim, unit, extension, source, dispatch, recipe, runtime: runtime ?? null, stop, header, bundle, member };
}

/** Cheap indexed, bounded reads also serve as the locked compare-and-swap.
 * The report headers pin heap/storage identity without expanding cold bodies. */
async function state(db: DB, chosen: UnusedMaterialClaimSelection, lock: boolean) {
  const [epoch] = await db.execute<Row>(sql`SELECT id FROM calculation_epochs WHERE current ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(epoch, "current calculation epoch is missing");
  if (lock) {
    const [admission] = await db.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) AS acquired`);
    requireUnused(admission?.acquired === true, "admission is busy; no receipt was appended");
  }
  const [campaign] = await db.execute<Row>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
    WHERE id=${chosen.campaignId}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  requireUnused(campaign?.status === "active", "campaign is not active");
  const [scope] = await db.execute<Row>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
    generation.id AS generation_id,generation.epoch_id,generation.plan_revision_id,generation.status,
    generation.benchmark_only,enrolled.revision_id AS source_revision_id,${effectiveProgressiveStageSql()} AS effective_stage,
    ${progressiveFastTargetSettledSql()} AS fast_settled,${progressiveTargetMachSql()} AS mach,
    ${progressiveCfdUnitRecipeSql()} AS claim_recipe,
    ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AS settled
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN progressive_generation_targets enrolled ON enrolled.generation_id=generation.id AND enrolled.target_id=work.target_id
    WHERE unit.id=${chosen.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
    ${lock ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
  requireUnused(scope && scope.epoch_id === epoch.id && scope.status === "active" &&
    scope.plan_revision_id === campaign.current_plan_revision_id && scope.benchmark_only === false &&
    scope.effective_stage === 3 && scope.fast_settled === true && scope.settled === true &&
    typeof scope.mach === "number" && scope.mach >= 0 && scope.mach < 1,
  "requires the current active subsonic precise generation with fast work settled and no accepted history");
  const { unit, work } = scope;
  requireUnused(unit.state === "gap" && unit.purpose === "precise" && unit.attempts === 2 &&
    unit.error === NO_EVIDENCE && unit.policy_version === PROGRESSIVE_COMPUTE_POLICY.version &&
    unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null &&
    unit.active_budget_seconds === PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds &&
    unit.active_seconds >= 0 && unit.active_seconds < unit.active_budget_seconds &&
    work.stage === 3 && ["gap", "pending"].includes(work.state), "unit is not an unleased two-attempt no-evidence precise gap");
  const attempts = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${chosen.unitId}::uuid
    ORDER BY started_at,token LIMIT 3 ${lock ? sql`FOR UPDATE` : sql``}`);
  requireUnused(attempts.length === 2 && attempts.every(a => a.outcome === "failed" && a.finished_at !== null && UUID.test(a.sim_job_id)) &&
    attempts[1].token === chosen.attemptToken && attempts[1].sim_job_id === chosen.executionId &&
    attempts[1].error === NO_EVIDENCE && attempts[1].active_seconds === 0 &&
    attempts[0].active_seconds === unit.active_seconds && attempts[0].sim_job_id !== chosen.executionId,
  "latest attempt is not the sole unused material claim or newer work exists");
  const [first, latest] = attempts;
  const plans = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE unit_id=${chosen.unitId}::uuid
    ORDER BY ordinal LIMIT 3 ${lock ? sql`FOR SHARE` : sql``}`);
  const plan = plans[0];
  requireUnused(plans.length === 1 && plan.id === chosen.recoveryPlanId && plan.ordinal === 1 && plan.reason === "material_domain" &&
    plan.parent_attempt_token === first.token && plan.parent_job_id === first.sim_job_id && plan.scope === "targeted",
  "requires exactly the original targeted ordinal-1 material-domain plan");
  const claims = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_recovery_claims
    WHERE recovery_plan_id=${plan.id}::uuid ORDER BY attempt_token LIMIT 3 ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(claims.length === 1 && claims[0].attempt_token === latest.token, "plan has another consumed claim");
  const [exclusions] = await db.execute(sql`SELECT
    EXISTS(SELECT 1 FROM progressive_unused_material_claims WHERE unit_id=${chosen.unitId}::uuid) AS replay,
    EXISTS(SELECT 1 FROM progressive_cfd_budget_extensions WHERE unit_id=${chosen.unitId}::uuid) AS extension,
    EXISTS(SELECT 1 FROM progressive_publication_recoveries WHERE unit_id=${chosen.unitId}::uuid) AS publication,
    EXISTS(SELECT 1 FROM progressive_cfd_evidence WHERE attempt_token=${latest.token}::uuid) AS evidence,
    EXISTS(SELECT 1 FROM result_attempts WHERE sim_job_id=${latest.sim_job_id}::uuid AND aoa_deg=${unit.aoa_deg}) AS raw,
    EXISTS(SELECT 1 FROM result_attempts raw
      LEFT JOIN result_classifications accepted ON accepted.result_attempt_id=raw.id
      LEFT JOIN result_classifications result_accepted ON result_accepted.result_id=raw.result_id
      WHERE raw.sim_job_id IN (${first.sim_job_id}::uuid,${latest.sim_job_id}::uuid) AND raw.aoa_deg=${unit.aoa_deg}
        AND (raw.valid_for_polar OR accepted.state='accepted' OR result_accepted.state='accepted')) AS accepted,
    EXISTS(SELECT 1 FROM solver_evidence_artifacts WHERE sim_job_id=${latest.sim_job_id}::uuid AND aoa_deg=${unit.aoa_deg}) AS artifacts,
    EXISTS(SELECT 1 FROM progressive_cfd_units sibling WHERE sibling.work_id=${work.id}::uuid AND sibling.aoa_deg=${unit.aoa_deg}
      AND sibling.id<>${unit.id}::uuid) AS duplicate`);
  requireUnused(exclusions?.replay === false, "receipt already exists; replay is forbidden");
  requireUnused(exclusions && Object.values(exclusions).every(v => v === false), "extension, evidence, duplicate angle or newer work exists");
  const recipes = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes
    WHERE id IN (${first.execution_recipe_id},${latest.execution_recipe_id}) ORDER BY id ${lock ? sql`FOR SHARE` : sql``}`);
  const originalRecipe = recipes.find(r => r.id === first.execution_recipe_id);
  const currentRecipe = recipes.find(r => r.id === latest.execution_recipe_id);
  requireUnused(originalRecipe?.recipe?.selection?.solver === "rhoSimpleFoam" && currentRecipe &&
    originalRecipe.source_revision_id === scope.source_revision_id && currentRecipe.source_revision_id === scope.source_revision_id &&
    currentRecipe.recipe.selection?.solver === "rhoPimpleFoam" &&
    currentRecipe.recipe.selection?.reason === "bounded_material_domain_recovery" && same(currentRecipe.recipe, scope.claim_recipe),
  "original RANS or current bounded material recipe changed");
  const jobs = await db.execute<Row>(sql`SELECT * FROM sim_jobs
    WHERE id IN (${first.sim_job_id}::uuid,${latest.sim_job_id}::uuid) ORDER BY id ${lock ? sql`FOR UPDATE` : sql``}`);
  requireUnused(jobs.length === 2 && jobs.every(j => j.campaign_id === campaign.id && j.ingestedAt !== null &&
    ["done", "failed", "cancelled"].includes(j.status) && ["completed", "failed", "cancelled"].includes(j.engine_state) &&
    j.ingest_lease_token === null && j.ingest_lease_claimed_at === null && j.ingest_lease_expires_at === null),
  "both executions must be terminal, ingested and disarmed without an ingestion lease");
  const child = jobs.find(j => j.id === latest.sim_job_id)!;
  requireUnused(child.parent_job_id === first.sim_job_id && child.status === "cancelled" && child.engine_state === "cancelled",
    "latest execution is not the cancelled child of the original material failure");
  const dispatches = await db.execute<Row>(sql`SELECT d.*,p.status AS promise_status,p.registered_solver_id,
    p.airfoil_id,p.simulation_preset_revision_id,p.response_payload,p."expiresAt" AS expires_at,
    s.instance_id,s.revoked_at FROM progressive_remote_dispatches d
    JOIN sync_sweep_promises p ON p.id=d.promise_id JOIN registered_remote_solvers s ON s.id=d.solver_id
    WHERE d.sim_job_id IN (${first.sim_job_id}::uuid,${latest.sim_job_id}::uuid)
    ORDER BY d.sim_job_id ${lock ? sql`FOR UPDATE OF d,p FOR SHARE OF s` : sql``}`);
  requireUnused(dispatches.length === 2 && dispatches.every(d => d.registered_solver_id === d.solver_id && d.revoked_at === null &&
    ["cancelled", "expired", "fulfilled"].includes(d.promise_status)), "historical promises are not all terminal under their exact registered owners");
  const stops = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops
    WHERE sim_job_id IN (${first.sim_job_id}::uuid,${latest.sim_job_id}::uuid) ORDER BY sim_job_id ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(stops.length === 2, "both executions require exact stop receipts");
  for (const a of attempts) {
    const job = jobs.find(j => j.id === a.sim_job_id)!;
    const d = dispatches.find(d => d.sim_job_id === job.id)!;
    const stop = stops.find(s => s.sim_job_id === job.id)!;
    assertProgressiveExecutionIdentity(job.id, job.engine_job_id, job.request_payload);
    const envelope = verifyProgressiveRemoteExecution(d.envelope, { executionId: job.id, solverId: d.solver_id,
      promiseId: d.promise_id, contentSignature: d.content_signature });
    const owned = envelope.scope.units.find(u => u.unitId === unit.id && u.token === a.token && u.alpha === unit.aoa_deg);
    requireUnused(owned && envelope.scope.epochId === epoch.id && envelope.scope.generationId === scope.generation_id &&
      envelope.scope.targetId === work.target_id && envelope.scope.stage === 3 && envelope.scope.recipeId === a.execution_recipe_id &&
      !envelope.scope.continuation && same(envelope.request, job.request_payload.engineRequest) &&
      same(envelope.scope, job.request_payload.progressive) && d.airfoil_id === job.airfoil_id &&
      d.simulation_preset_revision_id === job.simulation_preset_revision_id,
    "signed dispatch changed its exact unit, physical setup, recipe or lineage");
    validateProgressiveExecutionStopProof(stop?.proof);
    requireUnused(stop.engine_job_id === job.id && stop.epoch_id === epoch.id && stop.proof.job_id === job.id &&
      stop.proof.ownership_basis === "recorded_execution_namespace" && analysisContentHash(stop.proof) === stop.proof_signature &&
      (a !== latest || stop.proof.fence === "cancel_marker"), "exact execution namespace/cancellation fence changed");
    const [disarmed] = await db.execute(sql`SELECT
      NOT EXISTS(SELECT 1 FROM sync_sweep_promise_points WHERE promise_id=${d.promise_id}::uuid AND status='active') AND
      NOT EXISTS(SELECT 1 FROM sync_remote_promise_cancellations WHERE promise_id=${d.promise_id}::uuid AND state<>'delivered') AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts other WHERE other.sim_job_id=${job.id}::uuid AND other.outcome='running') AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_units other WHERE other.lease_token IN
        (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${job.id}::uuid)) AS value`);
    requireUnused(disarmed?.value === true, "historical dispatch is not exactly disarmed");
  }
  const [runtime] = await db.execute<Row>(sql`SELECT r.*,progressive_unused_material_runtime_pin(r) AS runtime_pin,
    r.observed_at=(r.observation->>'observed_at')::timestamptz AS exact_time FROM progressive_cfd_runtime_progress r
    WHERE attempt_token=${latest.token}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
  const d = dispatches.find(d => d.sim_job_id === latest.sim_job_id)!;
  const assigned = d.envelope.scope.units.find((u: Row) => u.token === latest.token)!;
  requireUnused(runtime && runtime.engine_job_id === child.id && runtime.active_seconds === 0 && runtime.solver_running === false &&
    runtime.limit_seconds === assigned.activeBudgetSeconds && analysisContentHash(runtime.observation) === runtime.observation_signature &&
    runtime.observation.job_id === child.id && runtime.observation.case?.solver_active_seconds === 0 &&
    runtime.observation.case?.solver_running === false && runtime.observation.case?.aoa_deg === unit.aoa_deg &&
    runtime.observation.case?.chord === d.envelope.request.chord_lengths[0] &&
    runtime.observation.case?.speed === d.envelope.request.speeds[0] &&
    runtime.observation.case?.limit_seconds === assigned.activeBudgetSeconds &&
    runtime.exact_time === true && SHA.test(runtime.runtime_pin) &&
    assigned.activeBudgetSeconds === unit.active_budget_seconds - unit.active_seconds,
  "latest runtime lacks an exact authenticated zero-seconds false observation");
  const [diagnostic] = await db.execute<Row>(sql`SELECT raw.id,raw.sim_job_id,raw.engine_job_id,raw.aoa_deg,raw.regime,raw.simulation_preset_revision_id,
    raw.valid_for_polar,receipt.evidence_signature,${attemptDigestColumns(sql`raw`, true)}
    FROM progressive_cfd_evidence receipt JOIN result_attempts raw ON raw.id=receipt.result_attempt_id
    WHERE receipt.attempt_token=${first.token}::uuid AND raw.id=${plan.diagnostic_attempt_id}::uuid
    ${lock ? sql`FOR SHARE OF receipt,raw` : sql``}`);
  requireUnused(diagnostic && diagnostic.sim_job_id === first.sim_job_id && diagnostic.engine_job_id === first.sim_job_id &&
    diagnostic.aoa_deg === unit.aoa_deg && diagnostic.regime === "rans" && diagnostic.valid_for_polar === false &&
    diagnostic.simulation_preset_revision_id === originalRecipe.execution_revision_id &&
    diagnostic.evidence_payload.failure_disposition === "material_domain" &&
    diagnostic.evidence_signature === plan.diagnostic_signature && matchesOriginalAttemptDigest(diagnostic, plan.diagnostic_signature),
  "first attempt lacks its immutable rejected material RANS diagnostic");
  const guards = await db.execute<Row>(sql`SELECT other.unit_id,other.execution_recipe_id,receipt.result_attempt_id,receipt.attempt_token,receipt.evidence_signature,
    receipt.solver_active_seconds,raw.aoa_deg,raw.engine_case_slug,raw.simulation_preset_revision_id,${attemptDigestColumns(sql`raw`, true)}
    FROM progressive_cfd_attempts other JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=other.token
    JOIN result_attempts raw ON raw.id=receipt.result_attempt_id
    WHERE other.sim_job_id=${latest.sim_job_id}::uuid AND other.unit_id<>${unit.id}::uuid AND receipt.budget_guard_exhausted
      AND raw.sim_job_id=${latest.sim_job_id}::uuid AND raw.engine_job_id=${latest.sim_job_id} AND raw.aoa_deg<>${unit.aoa_deg}
    ORDER BY receipt.result_attempt_id LIMIT 9 ${lock ? sql`FOR SHARE OF other,receipt,raw` : sql``}`);
  requireUnused(guards.length > 0 && guards.length <= 8 && guards.every(g => matchesOriginalAttemptDigest(g, g.evidence_signature)),
    "same execution lacks a bounded immutable budget_guard_exhausted sibling");
  // Dispatch publication takes the same d lock above. Its receivedSequence
  // comes from the last report, so also read the immutable archive catalog
  // independently. Starting from the surviving headers would hide a lost tail.
  const headers = await db.execute<Row>(sql`SELECT r.sequence,r.content_signature,r.archive_bundle_id,r.archived_at,r.result_payload_hash,
    concat_ws(':',r.tableoid,r.xmin,r.ctid) AS tuple_version
    FROM progressive_remote_reports r
    WHERE r.sim_job_id=${latest.sim_job_id}::uuid ORDER BY r.sequence LIMIT ${MAX_REPORTS + 1}
    ${lock ? sql`FOR SHARE OF r` : sql``}`);
  requireUnused(headers.length > 0 && headers.length <= MAX_REPORTS, "signed report history is missing or exceeds 5120 reports");
  requireUnused(headers.every((h, i) => Number(h.sequence) === i + 1), "signed report history must be contiguous from sequence 1");
  requireUnused(headers.every(h => h.archive_bundle_id !== null && h.archived_at !== null && h.result_payload_hash === null),
    "only fully archived JSONL report histories are supported");
  // Set-based locks in deterministic order. No per-report SQL/remote reads are
  // performed in the locked recheck, including for all 4345 historical reports.
  const bundles = await db.execute<Row>(sql`SELECT * FROM public.progressive_report_archive_bundles
    WHERE source_kind='remote' AND sim_job_id=${chosen.executionId}::uuid ORDER BY id LIMIT ${MAX_BUNDLES + 1}
    ${lock ? sql`FOR SHARE` : sql``}`);
  requireUnused(bundles.length > 0 && bundles.length <= MAX_BUNDLES, "signed history requires 1 to 40 archive bundles");
  requireUnused(bundles.every(b => b.archive_format === "jsonl"), "unsupported report archive format; only JSONL is supported");
  const members = await db.execute<Row>(sql`SELECT m.* FROM public.progressive_report_archive_members m
    WHERE m.sim_job_id=${chosen.executionId}::uuid AND m.source_kind='remote' AND m.member_kind='report'
    ORDER BY m.bundle_id,m.sequence,m.content_signature LIMIT ${MAX_REPORTS + 1} ${lock ? sql`FOR SHARE OF m` : sql``}`);
  const bySequence = new Map(members.map(m => [Number(m.sequence), m]));
  requireUnused(members.length === headers.length && bySequence.size === members.length &&
    Math.max(...bundles.map(b => Number(b.last_sequence))) === headers.length &&
    bundles.length === new Set(headers.map(h => h.archive_bundle_id)).size &&
    headers.every(h => {
      const m = bySequence.get(Number(h.sequence));
      return m && m.bundle_id === h.archive_bundle_id && m.content_signature === h.content_signature;
    }), "signed report history differs from the independent archive high watermark or member catalog");
  const bytes = members.map(m => Number(m.report_byte_size));
  requireUnused(bytes.every(n => Number.isSafeInteger(n) && n > 0 && n <= MAX_REPORT_BYTES) &&
    bytes.reduce((n, size) => n + size, 0) <= MAX_HISTORY_BYTES, "report history exceeds 64 MiB total or 8 MiB per member");
  for (const b of bundles) {
    const group = members.filter(m => m.bundle_id === b.id);
    requireUnused(b.verified_at !== null && group.length > 0 && Number(b.member_count) === group.length &&
      Number(b.first_sequence) === Number(group[0].sequence) && Number(b.last_sequence) === Number(group.at(-1)!.sequence),
    "bundle lacks complete verified remote JSONL member custody");
  }
  // The producer has already been locked above on apply. Rechecking children
  // here cannot miss a child inserted between the early exclusions and that lock.
  const sibling = await unrelatedCancelledContinuation(db, { epoch, campaign, scope, producer: child, dispatch: d,
    recipe: currentRecipe }, lock);
  if (sibling) requireUnused(headers.length + 1 <= MAX_REPORTS && bundles.length + 1 <= MAX_BUNDLES &&
    bytes.reduce((n, size) => n + size, 0) + Number(sibling.member.report_byte_size) <= MAX_HISTORY_BYTES,
  "combined sibling and producer proof exceeds the existing history bounds");
  return { epoch, campaign, scope, attempts, plans, claims, recipes, jobs, dispatches, stops, runtime, diagnostic, guards, headers, bundles, members,
    ...(sibling ? { sibling } : {}) };
}

/** Same fields as the canonical registered reader, including the selected
 * member, exact object generation and authenticated root. Never caller input. */
function memberIdentity(bundle: Row, member: Row): ProgressiveReportArchiveReadIdentity {
  const identity: ProgressiveReportArchiveReadIdentity = {
    sourceKind: "remote", memberKind: "report", executionId: member.sim_job_id, sequence: Number(member.sequence),
    signature: member.content_signature, reportSha256: member.report_sha256, reportByteSize: Number(member.report_byte_size),
    bucket: bundle.bucket, objectKey: bundle.object_key, generation: bundle.generation, mimeType: bundle.mime_type,
    compression: bundle.compression, archiveFormat: bundle.archive_format, storedSha256: bundle.stored_sha256,
    storedByteSize: Number(bundle.stored_byte_size), crc32c: bundle.crc32c, memberCount: Number(bundle.member_count),
    firstSequence: Number(bundle.first_sequence), lastSequence: Number(bundle.last_sequence),
  };
  assertProgressiveReportArchiveIdentity(identity);
  requireUnused(UUID.test(identity.executionId) && Number.isSafeInteger(identity.sequence) && identity.sequence > 0 &&
    SHA.test(identity.signature) && SHA.test(identity.reportSha256) &&
    identity.sequence >= identity.firstSequence! && identity.sequence <= identity.lastSequence!, "member changed its exact archive range or digest");
  return identity;
}

function unusedTarget(report: ProgressiveRemoteReport, envelope: ReturnType<typeof verifyProgressiveRemoteExecution>, alpha: number, terminal: boolean) {
  const matches = report.status.solver_budget_progress?.cases.filter(c => c.aoa_deg === alpha &&
    c.chord === envelope.request.chord_lengths![0] && c.speed === envelope.request.speeds![0]) ?? [];
  requireUnused((!terminal || matches.length === 1) && matches.every(c => c.solver_active_seconds === 0 && c.solver_running === false),
    "signed target accounting must be exact zero seconds and literal false in every report");
  requireUnused(!report.result?.polars.some(p => [...p.points, ...(p.attempts ?? [])].some(point => point.aoa_deg === alpha)),
    "signed report contains a point or attempt for the omitted target");
}

/** Explicit preview/apply only. It appends scheduling proof, never requeues,
 * changes evidence, refunds seconds or starts a solver. Ordinary terminal gap
 * recovery and real admission remain responsible for the subsequent claim. */
export async function recoverUnusedProgressiveMaterialClaim(db: DB, input: UnusedMaterialClaimSelection,
  options: { apply?: boolean; manifest?: UnusedMaterialClaimManifest } = {}) {
  const chosen = selection(input);
  requireUnused(options.apply === undefined || typeof options.apply === "boolean", "apply must be an explicit boolean");
  const apply = options.apply === true;
  requireUnused(!apply || options.manifest, "apply requires the reviewed preview manifest");
  if (options.manifest) {
    const { signature, ...unsigned } = options.manifest;
    requireUnused(unsigned.kind === KIND && SHA.test(unsigned.stateSignature) && SHA.test(signature) &&
      same(unsigned.selection, chosen) && analysisContentHash(unsigned) === signature, "preview manifest changed");
  }
  const prepared = await bounded(db, tx => state(tx, chosen, false));
  const dispatch = prepared.dispatches.find(d => d.sim_job_id === chosen.executionId)!;
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, { executionId: chosen.executionId,
    solverId: dispatch.solver_id, promiseId: dispatch.promise_id, contentSignature: dispatch.content_signature });
  const last = prepared.headers.at(-1)!;
  type MemberPin = { bundleId: string; identity: ProgressiveReportArchiveReadIdentity };
  let terminal: { report: ProgressiveRemoteReport; member: MemberPin } | undefined;
  const checked = new Set<number>();
  const accept = (report: ProgressiveRemoteReport, header: Row, member: MemberPin) => {
    const validated = validateProgressiveRemoteReport(report, envelope);
    requireUnused(validated.report.sequence === Number(header.sequence) &&
      validated.contentSignature === header.content_signature && !checked.has(Number(header.sequence)), "signed source sequence, digest or unique member changed");
    unusedTarget(validated.report, envelope, prepared.scope.unit.aoa_deg, header.sequence === last.sequence);
    checked.add(Number(header.sequence));
    if (header.sequence === last.sequence) terminal = { report: validated.report, member };
  };
  // All object reads and signature validation precede the admission/campaign
  // locks. Even a compact historical progress header cannot prove zero work.
  for (const bundle of prepared.bundles) {
    const members = prepared.members.filter(m => m.bundle_id === bundle.id);
    const bySequence = new Map(members.map(m => [Number(m.sequence), m]));
    const headers = new Map(prepared.headers.filter(h => h.archive_bundle_id === bundle.id).map(h => [Number(h.sequence), h]));
    const root = memberIdentity(bundle, members[0]);
    const visited = await visitInstalledRemoteJsonl(root, { executionId: chosen.executionId, solverId: dispatch.solver_id,
      promiseId: dispatch.promise_id, assignmentSignature: dispatch.content_signature }, entry => {
      const m = bySequence.get(entry.sequence), header = headers.get(entry.sequence);
      requireUnused(m && header && entry.kind === "report" && entry.sourceKind === "remote" && entry.executionId === chosen.executionId &&
        entry.contentSignature === m.content_signature, "archive contains a foreign or unregistered member");
      const raw = reportTextIdentity(entry.reportText);
      requireUnused(raw.sha256 === m.report_sha256 && raw.byteSize === Number(m.report_byte_size) && raw.byteSize <= MAX_REPORT_BYTES,
        "archive member changed its exact bytes");
      accept(reportValidationValue(parseReportJson(entry.reportText)) as ProgressiveRemoteReport, header,
        { bundleId: bundle.id, identity: memberIdentity(bundle, m) });
    });
    requireUnused(visited, "registered batch archive reader is not installed");
    requireUnused(members.every(m => checked.has(Number(m.sequence))), "archive ended without every registered member");
  }
  requireUnused(terminal && checked.size === prepared.headers.length, "terminal proof or signed history is incomplete");
  const finalReport = terminal.report;
  const stop = prepared.stops.find(s => s.sim_job_id === chosen.executionId)!;
  const job = prepared.jobs.find(j => j.id === chosen.executionId)!;
  requireUnused(terminal.report.status.state === "cancelled" && terminal.report.result?.state === "cancelled" &&
    terminal.report.status.completed_cases === job.completed_cases && same(terminal.report.stopProof, stop.proof),
  "latest signed report is not the exact cancelled terminal stop/counter");
  // A real exhausted other angle explains the batch stop; no whole-job
  // never-started exception is used, since other angles did run.
  const authenticGuard = (g: Row) => finalReport.result!.polars.some(p =>
    [...p.points, ...(p.attempts ?? [])].some(point => {
      const allocated = envelope.scope.units.find(u => u.token === g.attempt_token && u.alpha === g.aoa_deg);
      return allocated && allocated.unitId === g.unit_id && g.execution_recipe_id === envelope.scope.recipeId &&
        point.aoa_deg === g.aoa_deg && point.case_slug === g.engine_case_slug &&
        typeof point.solver_active_seconds === "number" && point.solver_active_seconds === g.solver_active_seconds &&
        point.solver_active_seconds >= allocated.activeBudgetSeconds &&
        point.solver_budget?.version === 1 && point.solver_budget.scope === "physical_case_v1" &&
        point.solver_budget.exhausted === true && point.solver_budget.limit_seconds === allocated.activeBudgetSeconds &&
        g.simulation_preset_revision_id === prepared.recipes.find(r => r.id === envelope.scope.recipeId)?.execution_revision_id &&
        analysisContentHash(projectSignedProgressivePoint(point, p, envelope, finalReport.result!.engine,
          finalReport.result!.mesh_recovery_version).evidencePayload) === g.evidence_signature;
    }));
  const guard = prepared.guards.find(authenticGuard);
  requireUnused(guard, "cancelled report does not authenticate the other angle's exhausted physical budget guard");
  let siblingProof: Record<string, unknown> | undefined;
  if (prepared.sibling) {
    const sibling = prepared.sibling;
    requireUnused(authenticGuard(sibling.source), "sibling continuation source is not authenticated by its producer's signed exhausted point");
    const assignment = verifyProgressiveRemoteExecution(sibling.dispatch.envelope, { executionId: sibling.job.id,
      solverId: sibling.dispatch.solver_id, promiseId: sibling.dispatch.promise_id, contentSignature: sibling.dispatch.content_signature });
    const identity = memberIdentity(sibling.bundle, sibling.member);
    let checkedSibling = false;
    const visited = await visitInstalledRemoteJsonl(identity, { executionId: sibling.job.id, solverId: sibling.dispatch.solver_id,
      promiseId: sibling.dispatch.promise_id, assignmentSignature: sibling.dispatch.content_signature }, entry => {
      requireUnused(!checkedSibling && entry.kind === "report" && entry.sourceKind === "remote" && entry.executionId === sibling.job.id &&
        entry.sequence === 1 && entry.contentSignature === sibling.header.content_signature,
      "sibling continuation archive contains a foreign or duplicate cancellation report");
      const bytes = reportTextIdentity(entry.reportText);
      requireUnused(bytes.sha256 === sibling.member.report_sha256 && bytes.byteSize === Number(sibling.member.report_byte_size) &&
        bytes.byteSize <= MAX_REPORT_BYTES, "sibling cancellation report changed its authenticated bytes");
      const validated = validateProgressiveRemoteReport(reportValidationValue(parseReportJson(entry.reportText)), assignment);
      const report = validated.report;
      requireUnused(validated.contentSignature === sibling.header.content_signature && report.sequence === 1 &&
        report.status.state === "cancelled" && report.status.completed_cases === 0 && report.status.total_cases === 0 &&
        report.result === null && same(report.stopProof, sibling.stop.proof) &&
        (!report.status.solver_budget_progress || report.status.solver_budget_progress.cases.every(c =>
          c.solver_active_seconds === 0 && c.solver_running === false)),
      "sibling continuation report does not independently prove its exact never-started cancellation");
      checkedSibling = true;
    });
    requireUnused(visited && checkedSibling, "registered sibling cancellation archive proof is incomplete");
    siblingProof = json({ executionId: sibling.job.id, unitId: sibling.unit.id, attemptToken: sibling.claim.token,
      sourceAttemptToken: sibling.source.attempt_token, sourceResultAttemptId: sibling.source.result_attempt_id,
      sourceEvidenceSignature: sibling.source.evidence_signature, producerExecutionId: sibling.source.engine_job_id,
      solverId: sibling.dispatch.solver_id, promiseId: sibling.dispatch.promise_id,
      assignmentSignature: sibling.dispatch.content_signature, stopSignature: sibling.stop.proof_signature,
      archive: { bundleId: sibling.bundle.id, identity }, stateSignature: analysisContentHash(json(sibling)) });
  }
  const header = prepared.headers.at(-1)!;
  const source = json({ executionId: chosen.executionId, sequence: Number(header.sequence), contentSignature: header.content_signature,
    solverId: dispatch.solver_id, instanceId: dispatch.instance_id, promiseId: dispatch.promise_id,
    assignmentSignature: dispatch.content_signature, archive: terminal.member, runtimeSha256: prepared.runtime.runtime_pin,
    history: { reportCount: prepared.headers.length, bundleCount: prepared.bundles.length,
      rootIds: prepared.bundles.map(b => b.id), rootsSha256: analysisContentHash(json(prepared.bundles)),
      headersSha256: analysisContentHash(json(prepared.headers)), membersSha256: analysisContentHash(json(prepared.members)) },
    ...(siblingProof ? { siblingContinuation: siblingProof } : {}) });
  const unsigned = { kind: KIND, selection: chosen, stateSignature: analysisContentHash(json(prepared)), source };
  const manifest: UnusedMaterialClaimManifest = { ...unsigned, signature: analysisContentHash(unsigned) };
  if (options.manifest) requireUnused(same(options.manifest, manifest), "preview pins changed; nothing was applied");
  return bounded(db, async tx => {
    const current = await state(tx, chosen, apply);
    requireUnused(same(current, prepared), "database or archived member pins changed before apply");
    if (!apply) return { outcome: "eligible" as const, manifest, requeued: false as const };
    const [receipt] = await tx.execute(sql`INSERT INTO progressive_unused_material_claims
      (unit_id,attempt_token,recovery_plan_id,source_execution_id,source_sequence,source_signature,source_runtime_sha256,
        source_identity,source_identity_sha256,preview_signature,proof,operator,reason)
      VALUES(${chosen.unitId}::uuid,${chosen.attemptToken}::uuid,${chosen.recoveryPlanId}::uuid,${chosen.executionId}::uuid,
        ${header.sequence},${header.content_signature},${prepared.runtime.runtime_pin},${JSON.stringify(source)}::jsonb,${analysisContentHash(source)},
        ${manifest.signature},${JSON.stringify({ manifest, guardResultAttemptId: guard.result_attempt_id,
          guardEvidenceSignature: guard.evidence_signature })}::jsonb,${chosen.operator},${chosen.reason})
      RETURNING id`);
    requireUnused(receipt, "receipt append failed");
    return { outcome: "recorded" as const, receiptId: String(receipt.id), manifest, requeued: false as const };
  });
}
