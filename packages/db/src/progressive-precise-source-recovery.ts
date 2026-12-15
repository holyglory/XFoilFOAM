import { sql } from "drizzle-orm";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { hydrateAttemptEvidenceBatch, type AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { MAX_ATTEMPT_EVIDENCE_BYTES } from "./attempt-evidence-storage";
import { assertAttemptSourcePins, loadAttemptSourcePins } from "./attempt-receipt-source";
import { progressiveCfdNoAcceptedHistoryAndSettledSql } from "./progressive-attempt-budget";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import { progressiveContinuationSourceRecipe } from "./progressive-cfd-continuation-recipe";
import { PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS,
  progressivePreciseBudgetRecoverySourceSql } from "./progressive-cfd-budget-extension";
import { normalizeProgressiveMaterialDomainRecoveryRecipe } from "./progressive-cfd-numerical-recovery";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import type { SavedCheckpointConfirmation } from "./progressive-unused-checkpoint-rearm";
import type { DB } from "./client";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
const KIND = "precise-source-budget-extension-v1";
const POLICY = "progressive-precise-budget-legacy-recovery-v1";
const INSPECTION_MAX_AGE_MS = 15 * 60 * 1000;
const MAX_INLINE_BYTES = 2 * 1024 ** 2;
const MAX_PREPARED_BYTES = 64 * 1024 ** 2;
const PREPARATION_TIMEOUT_MS = 30_000;
type Row = Record<string, any>;
const json = (value: unknown) => JSON.parse(JSON.stringify(value));
const same = (left: unknown, right: unknown) => canonicalAnalysisJson(json(left)) === canonicalAnalysisJson(json(right));

export class PreciseSourceRecoveryRefused extends Error {}
function requireSource(value: unknown, reason: string): asserts value {
  if (!value) throw new PreciseSourceRecoveryRefused(reason);
}

export interface PreciseSourceRecoverySelection {
  campaignId: string;
  generationId: string;
  planRevisionId: string;
  epochId: string;
  sourceJobId: string;
  /** null means the native local engine; never infer or retarget an owner. */
  sourceSolverId: string | null;
  units: Array<{ unitId: string; alpha: number; sourceAttemptToken: string;
    sourceResultAttemptId: string; sourceEvidenceSignature: string }>;
}
export interface PreciseSourceRecoveryManifest {
  kind: typeof KIND;
  selection: PreciseSourceRecoverySelection;
  extensionSeconds: number;
  policyVersion: typeof POLICY;
  stateSignature: string;
  signature: string;
}

function selection(input: PreciseSourceRecoverySelection): PreciseSourceRecoverySelection {
  requireSource(input && Object.keys(input).sort().join(",") ===
    "campaignId,epochId,generationId,planRevisionId,sourceJobId,sourceSolverId,units" &&
    [input.campaignId, input.epochId, input.generationId, input.planRevisionId, input.sourceJobId]
      .every(id => typeof id === "string" && UUID.test(id)) &&
    (input.sourceSolverId === null || typeof input.sourceSolverId === "string" && UUID.test(input.sourceSolverId)) &&
    Array.isArray(input.units) && input.units.length > 0 && input.units.length <= 16,
  "Recovery requires one exact source, campaign, current generation/plan/epoch and 1–16 reviewed units");
  for (const unit of input.units) requireSource(unit && Object.keys(unit).sort().join(",") ===
    "alpha,sourceAttemptToken,sourceEvidenceSignature,sourceResultAttemptId,unitId" &&
    [unit.unitId, unit.sourceAttemptToken, unit.sourceResultAttemptId].every(id => typeof id === "string" && UUID.test(id)) &&
    typeof unit.sourceEvidenceSignature === "string" && SHA.test(unit.sourceEvidenceSignature) && Number.isFinite(unit.alpha),
  "Each reviewed angle requires its exact unit, source attempt, raw identity and evidence signature");
  for (const key of ["unitId", "sourceAttemptToken", "sourceResultAttemptId", "alpha"] as const)
    requireSource(new Set(input.units.map(unit => unit[key])).size === input.units.length, "Duplicate source recovery identity or angle");
  return { ...input, units: input.units.map(unit => ({ ...unit })).sort((a, b) => a.unitId.localeCompare(b.unitId)) };
}

function retainedHistory(value: unknown) {
  const history = value as { t?: unknown[]; cl?: unknown[]; cd?: unknown[]; cm?: unknown[] } | null;
  const t = history?.t;
  // Presence of real finite history, not a new quality/period acceptance rule.
  return Array.isArray(t) && t.length >= 2 && t.length <= 100000 &&
    [t, history!.cl, history!.cd, history!.cm].every(values => Array.isArray(values) && values.length === t.length &&
      values.every(v => typeof v === "number" && Number.isFinite(v))) &&
    t.every((value, index) => index === 0 || Number(value) > Number(t[index - 1]));
}

/** Hash the complete representation/custody records, including compact metadata.
 * Source pins separately check the scientific digest and original owner. No
 * archive I/O is permitted at this locked recheck boundary. */
async function archiveBindings(db: DB, ids: string[], lock: boolean) {
  if (!ids.length) return [];
  return db.execute<Row>(sql`SELECT raw.id,
    octet_length(raw.evidence_payload::text) AS metadata_bytes,
    encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex') AS metadata_sha256,
    encode(sha256(convert_to(to_jsonb(archive)::text,'UTF8')),'hex') AS archive_sha256,
    encode(sha256(convert_to(to_jsonb(event)::text,'UTF8')),'hex') AS event_sha256,
    encode(sha256(convert_to(to_jsonb(projection)::text,'UTF8')),'hex') AS projection_sha256
    FROM result_attempts raw
    JOIN attempt_evidence_archives archive ON archive.id=raw.evidence_archive_id
      AND archive.result_attempt_id=raw.id AND archive.result_id IS NOT DISTINCT FROM raw.result_id
      AND archive.sim_job_id=raw.sim_job_id
    JOIN attempt_evidence_storage_events event ON event.id=raw.evidence_storage_event_id
      AND event.result_attempt_id=raw.id AND event.archive_id=archive.id AND event.completed AND event.action='shorten'
    JOIN attempt_evidence_history_projections projection ON projection.result_attempt_id=raw.id AND projection.archive_id=archive.id
    WHERE raw.id IN (${sql.join(ids.map(id => sql`${id}::uuid`), sql`,`)})
      AND octet_length(raw.evidence_payload::text) BETWEEN 1 AND ${MAX_ATTEMPT_EVIDENCE_BYTES}::integer
    ORDER BY raw.id ${lock ? sql`FOR SHARE OF raw,archive,event,projection` : sql``}`);
}

/** Only this function prepares originals; callers can inject the canonical
 * archive transport, never a payload or a caller-authored prepared descriptor.
 * Exact IDs, per-original/aggregate byte limits and one deadline precede I/O. */
async function prepareSourceArchives(db: DB, chosen: PreciseSourceRecoverySelection,
  reader: AttemptEvidenceArchiveReader | undefined, signal: AbortSignal) {
  signal.throwIfAborted();
  const pins = await loadAttemptSourcePins(db, chosen.units.map(unit => unit.sourceResultAttemptId));
  signal.throwIfAborted();
  const archived = [...pins.values()].filter(pin => pin.archiveId !== null);
  if (archived.length) {
    requireSource(typeof (db as DB & { rollback?: unknown }).rollback !== "function",
      "Archived recovery must prepare originals outside a caller transaction");
    requireSource(reader, "Archived source history requires the canonical sweeper archive reader; compact metadata is insufficient");
  }
  let bytes = 0;
  for (const pin of archived) {
    const expected = chosen.units.find(unit => unit.sourceResultAttemptId === pin.attemptId)!;
    requireSource(pin.simJobId === chosen.sourceJobId && pin.originalSimJobId === chosen.sourceJobId &&
      pin.cfdAttemptToken === expected.sourceAttemptToken && pin.cfdEvidenceSignature === expected.sourceEvidenceSignature &&
      pin.applicationSha256 === expected.sourceEvidenceSignature && Number.isSafeInteger(pin.sourceByteSize) &&
      pin.sourceByteSize! > 0 && pin.sourceByteSize! <= MAX_ATTEMPT_EVIDENCE_BYTES,
    "Archived original digest, source owner or bounded byte size changed");
    bytes += pin.sourceByteSize!;
  }
  requireSource(bytes <= MAX_PREPARED_BYTES, "Original archive preparation exceeds the 64 MiB total byte limit");
  const bindings = await archiveBindings(db, archived.map(pin => pin.attemptId), false);
  signal.throwIfAborted();
  requireSource(bindings.length === archived.length && bindings.every(row => {
    const pin = pins.get(row.id);
    return pin && row.metadata_bytes <= pin.sourceByteSize!;
  }), "Archived custody or bounded compact metadata changed");
  const originals = archived.length ? await hydrateAttemptEvidenceBatch(db, reader!, archived.map(pin => ({
    id: pin.attemptId, resultId: pin.resultId, simJobId: pin.simJobId,
    evidenceArchiveId: pin.archiveId, evidenceStorageEventId: pin.storageEventId, evidencePayload: null as unknown,
  })), { signal, requireArchiveRead: true }) : [];
  signal.throwIfAborted();
  return { pins: archived, bindings, originals: new Map(originals.map(row => [row.id, row.evidencePayload])) };
}

async function prepareWithDeadline(db: DB, chosen: PreciseSourceRecoverySelection,
  reader: AttemptEvidenceArchiveReader | undefined, callerSignal?: AbortSignal) {
  const deadline = AbortSignal.timeout(PREPARATION_TIMEOUT_MS);
  const signal = callerSignal ? AbortSignal.any([callerSignal, deadline]) : deadline;
  signal.throwIfAborted();
  let abort!: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => reject(new PreciseSourceRecoveryRefused("Original archive preparation timed out or was cancelled; nothing reopened"));
    signal.addEventListener("abort", abort, { once: true });
  });
  try {
    // Fail closed even if an unavailable transport ignores AbortSignal. The
    // outstanding preparation is read-only and can never enter admission.
    return await Promise.race([prepareSourceArchives(db, chosen, reader, signal), cancelled]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

/** Explicit admission of the EXISTING one-time precise allowance. This is not
 * a campaign scan, charge reset, continuation claim or new scheduling policy.
 * Preview is read-only; apply locks the normal admission boundary and rechecks
 * the complete reviewed state before atomically opening only these units. */
export async function recoverProgressivePreciseSource(
  db: DB,
  input: PreciseSourceRecoverySelection,
  options: { apply?: boolean; manifest?: PreciseSourceRecoveryManifest;
    checkpoints?: SavedCheckpointConfirmation[]; archiveReader?: AttemptEvidenceArchiveReader; signal?: AbortSignal } = {},
) {
  const chosen = selection(input);
  if (options.apply) requireSource(options.manifest && Array.isArray(options.checkpoints) &&
    options.checkpoints.length === chosen.units.length && options.checkpoints.every(c => c && typeof c === "object"),
  "Apply requires the reviewed preview and a separate saved-source inspection for every angle");
  if (options.manifest) {
    const m = options.manifest;
    requireSource(m.kind === KIND && m.extensionSeconds === PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS && m.policyVersion === POLICY &&
      SHA.test(m.stateSignature) && SHA.test(m.signature) && same(m.selection, chosen) &&
      analysisContentHash({ kind: KIND, selection: chosen, extensionSeconds: PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS,
        policyVersion: POLICY, stateSignature: m.stateSignature }) === m.signature,
    "Reviewed source recovery manifest changed");
  }
  const archives = await prepareWithDeadline(db, chosen, options.archiveReader, options.signal);
  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    // Apply is one fresh serializable transaction. A serialization refusal is
    // never retried automatically with a different reviewed state.
    if (options.apply) await tx.execute(sql`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    const [epoch] = await tx.execute<Row>(sql`SELECT id FROM calculation_epochs WHERE current
      ${options.apply ? sql`FOR SHARE` : sql``}`);
    requireSource(epoch?.id === chosen.epochId, "Reviewed calculation epoch is no longer current");
    if (options.apply) await acquireProgressiveAdmissionLock(tx);
    const [campaign] = await tx.execute<Row>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
      WHERE id=${chosen.campaignId}::uuid ${options.apply ? sql`FOR UPDATE` : sql``}`);
    requireSource(campaign && ["active", "attention", "paused"].includes(campaign.status) &&
      campaign.current_plan_revision_id === chosen.planRevisionId, "Reviewed campaign plan or lifecycle changed");
    const [job] = await tx.execute<Row>(sql`SELECT id,engine_job_id,campaign_id,airfoil_id,simulation_preset_revision_id,
      status,engine_state,"ingestedAt",ingest_lease_token,ingest_lease_expires_at,request_payload,stripped_at,strip_report
      FROM sim_jobs WHERE id=${chosen.sourceJobId}::uuid ${options.apply ? sql`FOR UPDATE` : sql``}`);
    requireSource(job && job.engine_job_id === chosen.sourceJobId && job.campaign_id === chosen.campaignId &&
      ["done", "failed", "cancelled"].includes(job.status) && ["done", "completed", "failed", "cancelled"].includes(job.engine_state) &&
      job.ingestedAt !== null && job.ingest_lease_token === null &&
      (job.ingest_lease_expires_at === null || new Date(job.ingest_lease_expires_at).getTime() <= Date.now()),
    "Source must be the exact terminal ingested execution without an ingest reservation");
    assertProgressiveExecutionIdentity(job.id, job.engine_job_id, job.request_payload);
    const request = job.request_payload.engineRequest as PolarRequest;
    const scope = validateProgressiveExecutionScope(request, job.request_payload.progressive);
    requireSource(scope.epochId === chosen.epochId && scope.generationId === chosen.generationId && scope.stage === 3 &&
      request.solver?.force_transient === true && request.solver.transient_fallback === true && request.solver.urans_fidelity === "full" &&
      ["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(String(request.solver.flow_solver_family)),
    "Source is not the reviewed physical-time precise URANS execution");
    const [stop] = await tx.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${job.id}::uuid ${options.apply ? sql`FOR SHARE` : sql``}`);
    requireSource(stop && stop.epoch_id === chosen.epochId && stop.engine_job_id === job.id,
      "Exact current-epoch source stop is missing");
    validateProgressiveExecutionStopProof(stop.proof);
    requireSource(stop.proof.job_id === job.id && stop.proof.fence === "terminal_result" &&
      stop.proof.ownership_basis === "recorded_execution_namespace" && analysisContentHash(stop.proof) === stop.proof_signature,
    "Source terminal stop proof changed");
    const [dispatch] = await tx.execute<Row>(sql`SELECT * FROM progressive_remote_dispatches
      WHERE sim_job_id=${job.id}::uuid ${options.apply ? sql`FOR SHARE` : sql``}`);
    requireSource((dispatch?.solver_id ?? null) === chosen.sourceSolverId, "Source host differs from the reviewed owner");
    let owner: unknown = null;
    if (dispatch) {
      const [solver] = await tx.execute<Row>(sql`SELECT id,revoked_at FROM registered_remote_solvers
        WHERE id=${chosen.sourceSolverId}::uuid ${options.apply ? sql`FOR SHARE` : sql``}`);
      const [promise] = await tx.execute<Row>(sql`SELECT id,registered_solver_id,status FROM sync_sweep_promises
        WHERE id=${dispatch.promise_id}::uuid ${options.apply ? sql`FOR SHARE` : sql``}`);
      requireSource(solver && solver.revoked_at === null && promise?.registered_solver_id === solver.id &&
        ["cancelled", "expired", "fulfilled"].includes(promise.status), "Source owner is revoked or its promise remains reserved");
      const sealed = verifyProgressiveRemoteExecution(dispatch.envelope, { executionId: job.id,
        solverId: solver.id, promiseId: promise.id, contentSignature: dispatch.content_signature });
      requireSource(same(sealed.request, request) && same(sealed.scope, scope), "Source signed assignment changed its request or unit scope");
      owner = { dispatch, solver, promise };
    } else requireSource(!Object.hasOwn(job.request_payload, "remoteProgressiveExecution"), "Local source has ambiguous registered ownership");
    const [sourceSafety] = await tx.execute<Row>(sql`SELECT
      NOT EXISTS(SELECT 1 FROM sim_jobs child WHERE (child.parent_job_id=${job.id}::uuid OR
        child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${job.id})
        AND child.status IN ('pending','submitted','running','ingesting')) AND
      NOT EXISTS(SELECT 1 FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=${job.id}) AND
      NOT EXISTS(SELECT 1 FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=${job.id}) AND
      NOT EXISTS(SELECT 1 FROM progressive_worker_report_conflicts q WHERE q.sim_job_id=${job.id}::uuid) AND
      NOT EXISTS(SELECT 1 FROM progressive_report_archive_members q WHERE q.sim_job_id=${job.id}::uuid AND q.member_kind='conflict') AND
      NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts a WHERE a.sim_job_id=${job.id}::uuid
        AND a.unit_id NOT IN (${sql.join(scope.units.map(u => sql`${u.unitId}::uuid`), sql`,`)})) AS safe`);
    requireSource(sourceSafety?.safe === true, "Source has live dependent work or quarantined evidence");

    // Enumerate only this signed origin's unit headers, never the campaign.
    // A seventeenth eligible angle refuses the entire operation. The explicit
    // expected set must also stay complete between preview and apply.
    const inventory = await tx.execute<Row>(sql`SELECT unit.id AS unit_id,unit.aoa_deg,source.*
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      JOIN LATERAL (${progressivePreciseBudgetRecoverySourceSql()}) source ON true
      WHERE unit.id IN (${sql.join(scope.units.map(u => sql`${u.unitId}::uuid`), sql`,`)})
        AND generation.campaign_id=${chosen.campaignId}::uuid AND generation.id=${chosen.generationId}::uuid
        AND generation.epoch_id=${chosen.epochId}::uuid AND generation.status='active'
        AND generation.plan_revision_id=${chosen.planRevisionId}::uuid
        AND work.stage=3 AND work.state IN ('pending','gap') AND unit.purpose='precise' AND unit.state='gap'
        AND unit.attempts BETWEEN 2 AND 4 AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
        AND source.engine_job_id=${chosen.sourceJobId}
        AND EXISTS(SELECT 1 FROM progressive_cfd_attempts a WHERE a.token=source.attempt_token AND a.active_seconds>0 AND a.finished_at IS NOT NULL)
        AND NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts later WHERE later.unit_id=unit.id
          AND (later.started_at,later.token)>(source.started_at,source.attempt_token))
        AND NOT EXISTS(SELECT 1 FROM progressive_cfd_budget_extensions existing WHERE existing.unit_id=unit.id)
      ORDER BY unit.id LIMIT 17 ${options.apply ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
    requireSource(inventory.length <= 16 && same(inventory.map(row => ({ unitId: row.unit_id, alpha: row.aoa_deg,
      sourceAttemptToken: row.attempt_token, sourceResultAttemptId: row.result_attempt_id,
      sourceEvidenceSignature: row.evidence_signature })), chosen.units),
    "Reviewed source eligible set changed or exceeds sixteen angles; nothing reopened");

    if (archives.pins.length) await assertAttemptSourcePins(tx, archives.pins, { lock: options.apply === true });
    const currentArchives = await archiveBindings(tx, archives.pins.map(pin => pin.attemptId), options.apply === true);
    requireSource(same(currentArchives, archives.bindings), "Original archive custody, pointer or compact metadata drifted; nothing reopened");

    const pins: unknown[] = [];
    const candidates: Array<{ unitId: string; workId: string; resultId: string; token: string;
      signature: string; caseSlug: string; transient: string; activeSeconds: number; remainingActiveSeconds: number }> = [];
    for (const expected of chosen.units) {
      const [row] = await tx.execute<Row>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
        to_jsonb(generation) AS generation,${effectiveProgressiveStageSql()} AS effective_stage,
        ${progressiveCfdUnitRecipeSql()} AS claim_recipe,source.*
        FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        JOIN LATERAL (${progressivePreciseBudgetRecoverySourceSql()}) source ON true
        WHERE unit.id=${expected.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
        ${options.apply ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
      requireSource(row, "Reviewed unit no longer has an eligible retained precise source");
      const { unit, work, generation } = row;
      requireSource(generation.id === chosen.generationId && generation.epoch_id === chosen.epochId && generation.status === "active" &&
        generation.plan_revision_id === chosen.planRevisionId && row.effective_stage === 3 && work.stage === 3 &&
        ["pending", "gap"].includes(work.state) && work.target_id === scope.targetId && unit.purpose === "precise" && unit.state === "gap" &&
        unit.aoa_deg === expected.alpha && unit.attempts >= 2 && unit.attempts <= 4 &&
        unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null &&
        unit.active_budget_seconds === PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS && Number.isFinite(unit.active_seconds) && unit.active_seconds > 0 &&
        row.attempt_token === expected.sourceAttemptToken && row.result_attempt_id === expected.sourceResultAttemptId &&
        row.evidence_signature === expected.sourceEvidenceSignature && row.engine_job_id === chosen.sourceJobId,
      "Reviewed angle changed its current scope, source, lease or truthful accounting");
      const attempts = await tx.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${unit.id}::uuid
        ORDER BY started_at,token LIMIT 6 ${options.apply ? sql`FOR UPDATE` : sql``}`);
      const source = attempts.at(-1);
      requireSource(attempts.length === unit.attempts && source?.token === expected.sourceAttemptToken && source.sim_job_id === job.id &&
        source.outcome === "failed" && Number(source.active_seconds) > 0 && attempts.every(a => a.finished_at !== null && a.outcome !== "running" &&
          Number.isFinite(Number(a.active_seconds)) && Number(a.active_seconds) >= 0) &&
        Math.abs(attempts.reduce((sum, a) => sum + Number(a.active_seconds), 0) - unit.active_seconds) < 0.000001 &&
        source.execution_recipe_id === scope.recipeId && scope.units.some(u => u.unitId === unit.id && u.token === source.token && u.alpha === unit.aoa_deg),
      "Source is not the latest settled measured attempt or another attempt/reservation changed accounting");
      const [raw] = await tx.execute<Row>(sql`SELECT raw.*,${attemptDigestColumns(sql`raw`, true)},receipt.evidence_signature,
        receipt.solver_active_seconds FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        WHERE raw.id=${expected.sourceResultAttemptId}::uuid AND receipt.attempt_token=${source.token}::uuid
          AND octet_length(raw.evidence_payload::text) BETWEEN 1 AND
            CASE WHEN raw.evidence_archive_id IS NULL THEN ${MAX_INLINE_BYTES}::integer ELSE ${MAX_ATTEMPT_EVIDENCE_BYTES}::integer END
          ${options.apply ? sql`FOR UPDATE OF raw,receipt` : sql``}`);
      const payload = (raw?.evidence_archive_id === null ? raw.evidence_payload : archives.originals.get(raw?.id)) as Row | undefined;
      requireSource(raw && matchesOriginalAttemptDigest(raw, expected.sourceEvidenceSignature) && raw.evidence_signature === expected.sourceEvidenceSignature &&
        raw.sim_job_id === job.id && raw.engine_job_id === job.id && raw.airfoil_id === job.airfoil_id && raw.aoa_deg === unit.aoa_deg &&
        raw.engine_case_slug === row.engine_case_slug && raw.status === "failed" && raw.regime === "urans" && raw.valid_for_polar === false &&
        payload?.fidelity === "urans_full" && analysisContentHash(payload) === expected.sourceEvidenceSignature &&
        raw.solver_active_seconds === source.active_seconds &&
        (!Object.hasOwn(payload, "case_slug") || payload.case_slug === raw.engine_case_slug) &&
        (!Object.hasOwn(payload, "aoa_deg") || payload.aoa_deg === unit.aoa_deg) &&
        retainedHistory(payload.force_history), "Retained source history, original digest or measured evidence changed");
      const transient = payload.continuation_transient_subdir;
      requireSource(typeof transient === "string" && /^transient[A-Za-z0-9_-]*$/.test(transient) &&
        typeof raw.engine_case_slug === "string" && /^[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/.test(raw.engine_case_slug),
      "Source lacks exact safe continuation metadata");
      requireSource(!candidates.some(c => c.caseSlug === raw.engine_case_slug && c.transient === transient),
        "Different reviewed angles cannot share one saved trajectory");
      const [recipe] = await tx.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes
        WHERE id=${source.execution_recipe_id} ${options.apply ? sql`FOR SHARE` : sql``}`);
      const [target] = await tx.execute<Row>(sql`SELECT target.generation_id,target.target_id,target.revision_id,physical.airfoil_id
        FROM progressive_generation_targets target JOIN polar_analysis_targets physical ON physical.id=target.target_id
        WHERE target.generation_id=${chosen.generationId}::uuid AND target.target_id=${work.target_id}
        ${options.apply ? sql`FOR SHARE OF target,physical` : sql``}`);
      requireSource(recipe && target && target.revision_id === recipe.source_revision_id && target.airfoil_id === job.airfoil_id &&
        analysisContentHash({ sourceRevisionId: recipe.source_revision_id, recipe: recipe.recipe }) === recipe.id &&
        same(normalizeProgressiveMaterialDomainRecoveryRecipe(recipe.recipe), normalizeProgressiveMaterialDomainRecoveryRecipe(row.claim_recipe)) &&
        recipe.execution_revision_id === job.simulation_preset_revision_id && raw.simulation_preset_revision_id === recipe.execution_revision_id,
      "Current target or exact executed continuation recipe changed");
      progressiveContinuationSourceRecipe(request, { stage: 3, recipe: recipe.recipe });
      const progress = await tx.execute<Row>(sql`SELECT * FROM progressive_cfd_runtime_progress WHERE attempt_token=${source.token}::uuid
        ${options.apply ? sql`FOR SHARE` : sql``}`);
      requireSource(progress.every(p => p.engine_job_id === job.id && p.solver_running === false && p.active_seconds === source.active_seconds &&
        analysisContentHash(p.observation) === p.observation_signature && p.observation?.job_id === job.id &&
        p.observation.case?.aoa_deg === unit.aoa_deg && p.observation.case.solver_active_seconds === p.active_seconds &&
        p.observation.case.limit_seconds === p.limit_seconds && p.observation.case.solver_running === false &&
        p.limit_seconds === scope.units.find(u => u.unitId === unit.id)!.activeBudgetSeconds &&
        new Date(p.observed_at).getTime() === Date.parse(p.observation.observed_at)),
        "Source runtime is still running, stale or differs from its final measured charge");
      const [safe] = await tx.execute<Row>(sql`SELECT ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AND
        NOT EXISTS(SELECT 1 FROM progressive_cfd_budget_extensions e WHERE e.unit_id=unit.id) AND
        NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence e WHERE e.attempt_token=${source.token}::uuid AND e.result_attempt_id<>${raw.id}::uuid) AND
        NOT EXISTS(SELECT 1 FROM result_attempts r WHERE r.sim_job_id=${job.id}::uuid AND r.aoa_deg=${unit.aoa_deg} AND r.id<>${raw.id}::uuid) AND
        NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts a JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
          JOIN result_attempts r ON r.id=e.result_attempt_id LEFT JOIN result_review_verdicts review ON review.result_id=r.result_id AND review."revokedAt" IS NULL
          WHERE a.unit_id=unit.id AND (r.valid_for_polar OR review.id IS NOT NULL)) AND
        NOT EXISTS(SELECT 1 FROM results r WHERE r.airfoil_id=${job.airfoil_id}::uuid AND r.aoa_deg=${unit.aoa_deg}
          AND r.simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid AND r.current_result_attempt_id IS NOT NULL)
        AS safe FROM progressive_cfd_units unit WHERE unit.id=${unit.id}::uuid`);
      requireSource(safe?.safe === true, "Existing extension, unsettled history or conflicting accepted/reviewed evidence prevents recovery");
      const remaining = Math.min(PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS,
        unit.active_budget_seconds + PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS - unit.active_seconds);
      requireSource(remaining > 0, "Existing measured charge leaves no bounded continuation allowance");
      candidates.push({ unitId: unit.id, workId: work.id, resultId: raw.id, token: source.token,
        signature: expected.sourceEvidenceSignature, caseSlug: raw.engine_case_slug, transient,
        activeSeconds: unit.active_seconds, remainingActiveSeconds: remaining });
      pins.push({ row, attempts, raw, recipe, target, progress });
      if (options.apply) {
        const checks = options.checkpoints!.filter(c => c.sourceResultAttemptId === raw.id);
        const c = checks[0], checked = Date.parse(c?.checkedAt);
        requireSource(checks.length === 1 && c.kind === "operator-verified-local-checkpoint-v1" &&
          typeof c.operator === "string" && c.operator.trim() && typeof c.evidenceRef === "string" && c.evidenceRef.trim() &&
          typeof c.readerBuildId === "string" && c.readerBuildId.trim() && SHA.test(c.evidenceSha256) &&
          Number.isFinite(checked) && checked <= Date.now() && Date.now() - checked <= INSPECTION_MAX_AGE_MS &&
          checked >= new Date(source.finished_at).getTime() && c.sourceJobId === job.id && c.sourceResultAttemptId === raw.id &&
          c.sourceEvidenceSignature === expected.sourceEvidenceSignature && c.sourceSolverId === chosen.sourceSolverId &&
          c.engineCaseSlug === raw.engine_case_slug && c.transientSubdir === transient,
        "Operator must separately inspect this exact saved source and deployed reader within 15 minutes of apply");
      }
    }
    const stateSignature = analysisContentHash(json({ epoch, campaign, job, stop, owner, inventory, pins, archives: currentArchives }));
    const unsigned = { kind: KIND as typeof KIND, selection: chosen,
      extensionSeconds: PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS, policyVersion: POLICY as typeof POLICY, stateSignature };
    const manifest: PreciseSourceRecoveryManifest = { ...unsigned, signature: analysisContentHash(unsigned) };
    if (options.manifest) requireSource(options.manifest.signature === manifest.signature, "Source recovery preview drifted; nothing reopened");
    const sourceIdentity = { sourceJobId: job.id, sourceSolverId: chosen.sourceSolverId,
      executionRecipeId: scope.recipeId, executionRevisionId: job.simulation_preset_revision_id,
      requestSha256: analysisContentHash(request), scopeSha256: analysisContentHash(scope),
      stopProofSignature: stop.proof_signature, requestedEngine: request.expected_engine };
    const reviewedCandidates = candidates.map(c => ({ unitId: c.unitId,
      sourceAttemptToken: c.token, sourceResultAttemptId: c.resultId, sourceEvidenceSignature: c.signature,
      engineCaseSlug: c.caseSlug, transientSubdir: c.transient,
      activeSeconds: c.activeSeconds, remainingActiveSeconds: c.remainingActiveSeconds }));
    if (!options.apply) return { outcome: "eligible" as const, manifest, sourceIdentity,
      candidates: reviewedCandidates, checkpointUsabilityVerified: false as const };
    for (const candidate of candidates) {
      const [inserted] = await tx.execute(sql`INSERT INTO progressive_cfd_budget_extensions
        (unit_id,source_attempt_token,source_result_attempt_id,source_evidence_signature,source_engine_job_id,
         source_engine_case_slug,extension_seconds,policy_version)
        VALUES (${candidate.unitId}::uuid,${candidate.token}::uuid,${candidate.resultId}::uuid,${candidate.signature},
          ${chosen.sourceJobId},${candidate.caseSlug},${PROGRESSIVE_PRECISE_BUDGET_EXTENSION_SECONDS},${POLICY})
        ON CONFLICT (unit_id) DO NOTHING RETURNING unit_id`);
      requireSource(inserted, "Another extension won admission; entire source recovery rolled back");
      const [opened] = await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',retry_after=NULL,
        error='bounded precise URANS continuation admitted from retained wall-clock evidence'
        WHERE id=${candidate.unitId}::uuid AND state='gap' AND lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL
          AND active_seconds=${candidate.activeSeconds} RETURNING id`);
      requireSource(opened, "Reviewed unit changed before reopen; entire source recovery rolled back");
      await tx.execute(sql`UPDATE progressive_work SET state='pending',error=NULL,completed_at=NULL
        WHERE id=${candidate.workId}::uuid AND state='gap'`);
    }
    return { outcome: "reopened" as const, manifest, sourceIdentity,
      candidates: reviewedCandidates, operatorConfirmedCheckpoints: options.checkpoints };
  });
}
