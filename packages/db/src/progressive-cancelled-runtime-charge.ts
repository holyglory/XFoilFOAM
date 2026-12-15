import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { validateProgressiveRemoteReport } from "./progressive-remote-report";
import { readProgressiveReport, recheckRemoteReportMember, verifiedProgressiveReportMember } from "./progressive-report-reader";
import { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } from "./polar-compatibility-cache";
import { METHOD_COMPATIBILITY_HASH_VERSION } from "./solver-implementations";

const KIND = "progressive-cancelled-runtime-charge-v1" as const;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
// Preserve microseconds when comparing the last heartbeat with the independent
// producer fence. Date.parse alone cannot distinguish these instants.
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/;
type Row = Record<string, any>;
const json = (value: unknown) => JSON.parse(JSON.stringify(value));
const same = (a: unknown, b: unknown) => canonicalAnalysisJson(json(a)) === canonicalAnalysisJson(json(b));
function requireCharge(value: unknown, message: string): asserts value {
  if (!value) throw new Error("Cancelled runtime charge refused: " + message);
}
const finite = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value) && value >= 0;

export interface CancelledRuntimeChargeSelection {
  campaignId: string;
  unitId: string;
  attemptToken: string;
  executionId: string;
  operator: string;
  reason: string;
}
export interface CancelledRuntimeChargeManifest {
  kind: typeof KIND;
  selection: CancelledRuntimeChargeSelection;
  stateSignature: string;
  source: Record<string, unknown>;
  counters: {
    attemptBefore: number;
    attemptAfter: number;
    unitBefore: number;
    unitAfter: number;
    addedSeconds: number;
  };
  signature: string;
}

function selection(input: CancelledRuntimeChargeSelection): CancelledRuntimeChargeSelection {
  requireCharge(input && Object.keys(input).sort().join(",") === "attemptToken,campaignId,executionId,operator,reason,unitId" &&
    [input.campaignId, input.unitId, input.attemptToken, input.executionId].every(id => typeof id === "string" && UUID.test(id)) &&
    typeof input.operator === "string" && input.operator.trim().length > 0 && input.operator.length <= 200 &&
    typeof input.reason === "string" && input.reason.trim().length > 0 && input.reason.length <= 1000,
  "select one exact original campaign, unit, attempt and execution with operator/reason");
  return { ...input };
}

async function bounded<T>(db: DB, action: (tx: DB) => Promise<T>): Promise<T> {
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    const settings = await tx.execute<{ name: string; setting: string; value: string }>(sql`
      SELECT name,setting,current_setting(name) AS value FROM pg_settings
      WHERE name IN ('statement_timeout','lock_timeout','jit')`);
    const cap = (name: string, maximum: number) => `${Math.min(Number(settings.find(s => s.name === name)!.setting) || maximum, maximum)}ms`;
    await tx.execute(sql`SELECT set_config('statement_timeout',${cap("statement_timeout",15000)},true),
      set_config('lock_timeout',${cap("lock_timeout",2000)},true),set_config('jit','off',true)`);
    const result = await action(tx);
    await tx.execute(sql`SELECT ${sql.join(settings.map(s => sql`set_config(${s.name},${s.value},true)`),sql`,`)}`);
    return result;
  });
}

/** Local, bounded snapshots only. Report publication locks the dispatch;
 * admission and recovery share the advisory/campaign/unit locks. Taking those
 * locks again after the external read makes this the compare-and-swap boundary. */
async function state(db: DB, chosen: CancelledRuntimeChargeSelection, lock: boolean) {
  if (lock) {
    const [admission] = await db.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) AS acquired`);
    requireCharge(admission?.acquired === true,"admission is busy; no charge was recorded");
  }
  const [epoch] = await db.execute<Row>(sql`SELECT id FROM calculation_epochs WHERE current ${lock ? sql`FOR SHARE` : sql``}`);
  const [campaign] = await db.execute<Row>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
    WHERE id=${chosen.campaignId}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  requireCharge(epoch && campaign?.status === "active","current epoch or active campaign is missing");
  const [scope] = await db.execute<Row>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
    to_jsonb(generation) AS generation,target.airfoil_id,enrolled.revision_id AS source_revision_id,
    ${progressiveCfdEffectiveBudgetSql(sql`unit`)} AS effective_budget
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN progressive_generation_targets enrolled ON enrolled.generation_id=generation.id AND enrolled.target_id=work.target_id
    WHERE unit.id=${chosen.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
    ${lock ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
  requireCharge(scope && scope.generation.epoch_id === epoch.id && scope.generation.status === "active" &&
    scope.generation.plan_revision_id === campaign.current_plan_revision_id && scope.generation.benchmark_only === false &&
    [2,3].includes(scope.work.stage),"generation, plan or physical scope is obsolete");
  const { unit, work } = scope;
  requireCharge(["pending","gap","blocked"].includes(unit.state) && unit.lease_token === null && unit.lease_owner === null &&
    unit.lease_until === null && finite(unit.active_seconds),"original unit is not settled and unclaimed");
  const attempts = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${chosen.unitId}::uuid
    ORDER BY started_at,token LIMIT 33 ${lock ? sql`FOR UPDATE` : sql``}`);
  const attempt = attempts.at(-1);
  requireCharge(attempts.length > 0 && attempts.length <= 32 && attempts.every(a => a.outcome !== "running" &&
    a.finished_at !== null && finite(a.active_seconds)) && attempt?.token === chosen.attemptToken &&
    attempt.sim_job_id === chosen.executionId && attempt.outcome === "failed" && unit.active_seconds >= attempt.active_seconds,
  "attempt is not the latest fully settled original no-evidence cancellation");
  const sum = attempts.reduce((total,a) => total + a.active_seconds,0);
  requireCharge(Math.abs(sum-unit.active_seconds) <= Number.EPSILON*Math.max(1,sum,unit.active_seconds)*(attempts.length+1)*8,
    "cumulative unit accounting differs from its original attempts");
  const ids = [...new Set(attempts.map(a => a.sim_job_id).filter(Boolean))];
  requireCharge(attempts.every(a => a.sim_job_id || a.active_seconds === 0),"unbound historical attempt claims measured work");
  const jobs = await db.execute<Row>(sql`SELECT * FROM sim_jobs WHERE id IN
    (${sql.join(ids.map(id => sql`${id}::uuid`),sql`,`)}) ORDER BY id ${lock ? sql`FOR UPDATE` : sql``}`);
  const stops = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops WHERE sim_job_id IN
    (${sql.join(ids.map(id => sql`${id}::uuid`),sql`,`)}) ORDER BY sim_job_id ${lock ? sql`FOR SHARE` : sql``}`);
  requireCharge(jobs.length === ids.length && stops.length === ids.length && jobs.every(j =>
    j.campaign_id === campaign.id && ["done","failed","cancelled"].includes(j.status) &&
    ["completed","failed","cancelled"].includes(j.engine_state) && j.ingestedAt !== null && j.finishedAt !== null &&
    j.ingest_lease_token === null && j.ingest_lease_claimed_at === null && j.ingest_lease_expires_at === null),
  "all historical executions must be ingested, stopped and free of ingestion ownership");
  for (const stop of stops) {
    validateProgressiveExecutionStopProof(stop.proof);
    requireCharge(stop.engine_job_id === stop.sim_job_id && stop.proof.job_id === stop.sim_job_id &&
      stop.epoch_id === epoch.id && analysisContentHash(stop.proof) === stop.proof_signature,
    "historical stop changed its exact execution, epoch or proof hash");
  }
  const job = jobs.find(j => j.id === chosen.executionId)!;
  const stop = stops.find(s => s.sim_job_id === chosen.executionId)!;
  requireCharge(job.status === "cancelled" && job.engine_state === "cancelled" &&
    stop.proof.ownership_basis === "recorded_execution_namespace" && stop.proof.fence === "cancel_marker",
  "original execution lacks a recorded physical cancellation fence");
  // Pin registration identity, credentials and policy, not another job's
  // heartbeat/progress counters. Keep unknown metadata and capability values;
  // only the known health sample and capability-observation time are telemetry.
  const [dispatch] = await db.execute<Row>(sql`SELECT d.*,to_jsonb(p) AS promise,jsonb_build_object(
      'id',s.id,'instance_id',s.instance_id,'instance_name',s.instance_name,
      'public_endpoint',s.public_endpoint,'local_endpoint',s.local_endpoint,
      'cpu_capacity',s.cpu_capacity,'cpu_budget',s.cpu_budget,'build_version',s.build_version,
      'auth_token_hash',s.auth_token_hash,'credential_version',s.credential_version,'revoked_at',s.revoked_at,
      'status',s.status,'max_active_polar_promises',s.max_active_polar_promises,'createdAt',s."createdAt",
      'metadata',s.metadata-ARRAY['health','progressiveExecutionObservedAt']::text[]) AS solver
    FROM progressive_remote_dispatches d JOIN sync_sweep_promises p ON p.id=d.promise_id
    JOIN registered_remote_solvers s ON s.id=d.solver_id WHERE d.sim_job_id=${chosen.executionId}::uuid
    ${lock ? sql`FOR UPDATE OF d,p FOR SHARE OF s` : sql``}`);
  requireCharge(dispatch && dispatch.promise.registered_solver_id === dispatch.solver_id && dispatch.solver.revoked_at === null &&
    ["cancelled","expired","fulfilled"].includes(dispatch.promise.status),"promise is not settled under its registered solver");
  assertProgressiveExecutionIdentity(job.id,job.engine_job_id,job.request_payload);
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope,{ executionId:job.id,solverId:dispatch.solver_id,
    promiseId:dispatch.promise_id,contentSignature:dispatch.content_signature });
  const assigned = envelope.scope.units.find(u => u.unitId === unit.id && u.token === attempt.token && u.alpha === unit.aoa_deg);
  requireCharge(assigned && envelope.scope.epochId === epoch.id && envelope.scope.generationId === scope.generation.id &&
    envelope.scope.targetId === work.target_id && envelope.scope.stage === work.stage &&
    envelope.scope.recipeId === attempt.execution_recipe_id && !envelope.scope.continuation &&
    same(envelope.request,job.request_payload.engineRequest) && same(envelope.scope,job.request_payload.progressive) &&
    job.airfoil_id === scope.airfoil_id && job.reference_chord_m === envelope.request.chord_lengths![0] &&
    dispatch.promise.airfoil_id === job.airfoil_id &&
    dispatch.promise.simulation_preset_revision_id === job.simulation_preset_revision_id &&
    assigned.activeBudgetSeconds <= scope.effective_budget-(unit.active_seconds-attempt.active_seconds),
  "signed assignment changed its original case, token, setup or physical grant");
  const [recipe] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes
    WHERE id=${attempt.execution_recipe_id} ${lock ? sql`FOR SHARE` : sql``}`);
  requireCharge(recipe && recipe.source_revision_id === scope.source_revision_id &&
    recipe.execution_revision_id === job.simulation_preset_revision_id,"immutable execution recipe changed");
  const siblings = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts
    WHERE sim_job_id=${job.id}::uuid ORDER BY unit_id,token LIMIT 2049 ${lock ? sql`FOR UPDATE` : sql``}`);
  requireCharge(siblings.length === envelope.scope.units.length && siblings.length <= 2048 &&
    siblings.every(a => a.outcome !== "running" && a.finished_at !== null && envelope.scope.units.some(u =>
      u.token === a.token && u.unitId === a.unit_id) && a.execution_recipe_id === envelope.scope.recipeId),
  "execution still owns running or ambiguous sibling attempts");
  const plans = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE unit_id=${unit.id}::uuid
    ORDER BY ordinal ${lock ? sql`FOR SHARE` : sql``}`);
  const claims = await db.execute<Row>(sql`SELECT c.* FROM progressive_cfd_recovery_claims c
    JOIN progressive_cfd_recovery_plans p ON p.id=c.recovery_plan_id WHERE p.unit_id=${unit.id}::uuid
    ORDER BY c.attempt_token ${lock ? sql`FOR SHARE OF c` : sql``}`);
  requireCharge(!plans.some(p => p.parent_attempt_token === attempt.token) &&
    claims.every(c => attempts.some(a => a.token === c.attempt_token)),"original claim has been superseded");
  const [excluded] = await db.execute(sql`SELECT
    EXISTS(SELECT FROM progressive_cancelled_runtime_charges WHERE attempt_token=${attempt.token}::uuid) AS charged,
    EXISTS(SELECT FROM progressive_unused_material_claims WHERE unit_id=${unit.id}::uuid) AS unused_material,
    EXISTS(SELECT FROM progressive_cfd_evidence WHERE attempt_token=${attempt.token}::uuid) AS evidence,
    EXISTS(SELECT FROM result_attempts raw WHERE (raw.sim_job_id=${job.id}::uuid OR raw.engine_job_id=${job.id})
      AND raw.aoa_deg=${unit.aoa_deg}) AS raw,
    EXISTS(SELECT FROM solver_evidence_artifacts artifact WHERE (artifact.sim_job_id=${job.id}::uuid OR artifact.engine_job_id=${job.id})
      AND artifact.aoa_deg=${unit.aoa_deg}) AS artifact,
    EXISTS(SELECT FROM results r WHERE r.sim_job_id=${job.id}::uuid AND r.status IN ('queued','running')) AS result_owner,
    EXISTS(SELECT FROM sim_jobs child WHERE child.parent_job_id=${job.id}::uuid) AS child,
    EXISTS(SELECT FROM progressive_cfd_units owned JOIN progressive_work w ON w.id=owned.work_id
      WHERE (w.target_id=${work.target_id} AND owned.aoa_deg=${unit.aoa_deg}
        OR owned.lease_token IN (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${job.id}::uuid))
        AND (owned.lease_token IS NOT NULL OR owned.lease_owner IS NOT NULL OR owned.lease_until IS NOT NULL)) AS owned,
    EXISTS(SELECT FROM progressive_cfd_attempts newer JOIN progressive_cfd_units u ON u.id=newer.unit_id
      JOIN progressive_work w ON w.id=u.work_id WHERE w.target_id=${work.target_id} AND u.aoa_deg=${unit.aoa_deg}
        AND newer.token<>${attempt.token}::uuid AND (newer.outcome='running' OR newer.started_at>=
          (SELECT started_at FROM progressive_cfd_attempts WHERE token=${attempt.token}::uuid))) AS newer,
    EXISTS(SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=${dispatch.promise_id}::uuid AND point.status='active') AS active_point,
    EXISTS(SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises p ON p.id=point.promise_id
      WHERE point.airfoil_id=${job.airfoil_id}::uuid AND point.simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid
        AND point.aoa_deg=${unit.aoa_deg} AND point.status='active' AND p.status='active' AND p."expiresAt">clock_timestamp()) AS reserved,
    EXISTS(SELECT FROM sync_remote_promise_cancellations WHERE promise_id=${dispatch.promise_id}::uuid AND state<>'delivered') AS cancellation`);
  requireCharge(excluded?.charged === false,"original attempt already has a charge receipt");
  requireCharge(excluded && Object.values(excluded).every(v => v === false),
    "evidence, running ownership, newer work or a permitted unused-material claim conflicts");
  const [head] = await db.execute<Row>(sql`SELECT r.sequence,r.content_signature,r.archive_bundle_id,r.archived_at,r.result_payload_hash,
    encode(sha256(convert_to(r.report::text,'UTF8')),'hex') AS stored_body_sha256,
    concat_ws(':',r.tableoid,r.xmin,r.ctid) AS tuple_version
    FROM progressive_remote_reports r WHERE r.sim_job_id=${job.id}::uuid ORDER BY r.sequence DESC LIMIT 1
    ${lock ? sql`FOR SHARE OF r` : sql``}`);
  requireCharge(head,"latest report is missing");
  const [applied] = await db.execute<Row>(sql`SELECT * FROM progressive_remote_progress_receipts
    WHERE sim_job_id=${job.id}::uuid AND sequence=${head.sequence} ${lock ? sql`FOR SHARE` : sql``}`);
  const [tail] = await db.execute(sql`SELECT EXISTS(SELECT FROM progressive_report_archive_members
    WHERE source_kind='remote' AND member_kind='report' AND sim_job_id=${job.id}::uuid AND sequence>${head.sequence}) AS missing`);
  requireCharge(applied?.content_signature === head.content_signature && tail?.missing === false,
    "latest report is not already applied or its archive has a newer head");
  let archive: Row | null = null;
  requireCharge((head.archive_bundle_id === null) === (head.archived_at === null),"report has partial archive custody");
  if (head.archive_bundle_id !== null) {
    const rows = await db.execute<Row>(sql`SELECT to_jsonb(b) AS bundle,to_jsonb(m) AS member
      FROM progressive_report_archive_bundles b JOIN progressive_report_archive_members m ON m.bundle_id=b.id
      WHERE b.id=${head.archive_bundle_id}::uuid AND b.source_kind='remote' AND b.sim_job_id=${job.id}::uuid
        AND b.verified_at IS NOT NULL AND m.source_kind='remote' AND m.sim_job_id=b.sim_job_id
        AND m.member_kind='report' AND m.sequence=${head.sequence} AND m.content_signature=${head.content_signature}
      LIMIT 2 ${lock ? sql`FOR SHARE OF b,m` : sql``}`);
    requireCharge(rows.length === 1,"report lacks one verified current archive member");
    archive = rows[0];
  }
  const [runtime] = await db.execute<Row>(sql`SELECT r.*,r.observed_at::text AS observed_at_exact FROM progressive_cfd_runtime_progress r
    WHERE attempt_token=${attempt.token}::uuid ${lock ? sql`FOR SHARE OF r` : sql``}`);
  return { epoch,campaign,scope,attempts,jobs,stops,dispatch,recipe,siblings,plans,claims,head,applied,archive,runtime:runtime ?? null };
}

/** Canonical publication does not require a progressive ledger entry. Use the
 * same value identity and mutexes as polar publication and sync imports. All
 * acquisition is nonblocking, before the admission mutex; no cold reads or
 * compatibility backfills are allowed inside this boundary. */
async function canonicalState(db: DB, prepared: Awaited<ReturnType<typeof state>>, lock: boolean) {
  const airfoilId = prepared.scope.airfoil_id, alpha = prepared.scope.unit.aoa_deg;
  const originals = [...new Set<string>([prepared.recipe.execution_revision_id,prepared.scope.source_revision_id])].sort();
  const hashes: string[] = [];
  for (const id of originals) {
    const hash = await resolveRevisionMethodCompatibilityHash(db,id);
    requireCharge(typeof hash === "string" && SHA.test(hash),"canonical setup compatibility is unavailable");
    if (!hashes.includes(hash)) hashes.push(hash);
  }
  hashes.sort();
  const tryLock = async (key: string) => {
    const [row] = await db.execute(sql`SELECT pg_try_advisory_xact_lock_shared(hashtextextended(${key},0)) AS acquired`);
    requireCharge(row?.acquired === true,"canonical publication or import is busy; no charge was recorded");
  };
  if (lock) for (const hash of hashes)
    await tryLock(`polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${airfoilId}:${hash}`);
  // Bound evidence for this physical cell, not the global population of
  // same-value revisions. Known unrelated setups cannot supply its winner.
  // importPolarPush stages a pending row and immutable attempts; selection
  // happens under refreshPolarCacheForRevision's compatibility -> revision
  // locks, including a newly inserted revision.
  // Legacy identities are derived only for bounded canonical result cells;
  // never backfill them or silently truncate an unresolved candidate set.
  // Keep pointerless cells too: archive recovery may select their exact
  // terminal attempt under a result row lock rather than the aggregate lock.
  const readCells = () => db.execute<Row>(sql`SELECT r.id,r.simulation_preset_revision_id,r.current_result_attempt_id,
    r.current_result_interpretation_id,revision.method_compatibility_hash_version,revision.method_compatibility_hash,
    (coalesce(a.valid_for_polar,false) OR EXISTS(SELECT FROM result_classifications c WHERE c.state='accepted'
      AND (c.result_attempt_id=r.current_result_attempt_id OR
        c.result_id=r.id AND c.result_attempt_id IS NULL)) OR
      EXISTS(SELECT FROM result_interpretations i WHERE i.id=r.current_result_interpretation_id
        AND i.result_id=r.id AND i.result_attempt_id=r.current_result_attempt_id AND i.state='accepted')) AS accepted
    FROM results r LEFT JOIN result_attempts a ON a.id=r.current_result_attempt_id AND a.result_id=r.id
    LEFT JOIN simulation_preset_revisions revision ON revision.id=r.simulation_preset_revision_id
    WHERE r.airfoil_id=${airfoilId}::uuid AND r.aoa_deg=${alpha}
      AND (r.simulation_preset_revision_id IN (${sql.join(originals.map(id => sql`${id}::uuid`),sql`,`)}) OR
        revision.method_compatibility_hash_version IS DISTINCT FROM ${METHOD_COMPATIBILITY_HASH_VERSION} OR
        revision.method_compatibility_hash IS NULL OR
        revision.method_compatibility_hash IN (${sql.join(hashes.map(hash => sql`${hash}`),sql`,`)}))
    ORDER BY r.id LIMIT 65`);
  const cells = await readCells();
  requireCharge(cells.length <= 64,"canonical result scope exceeds its bounded selection");
  requireCharge(!cells.some(row => row.accepted && !row.simulation_preset_revision_id),
    "existing accepted canonical cell has no immutable setup identity");
  const ids = new Set(originals);
  for (const id of new Set<string>(cells.map(row => row.simulation_preset_revision_id).filter(Boolean))) {
    if (ids.has(id)) continue;
    const hash = await resolveRevisionMethodCompatibilityHash(db,id);
    requireCharge(hash !== null,"existing canonical cell has unresolved setup compatibility");
    if (hashes.includes(hash)) ids.add(id);
  }
  const revisionIds = [...ids].sort();
  if (lock) {
    // At most 64 evidence cells plus the two original revisions own locks.
    for (const id of revisionIds) {
      await tryLock(`polar-revision:${airfoilId}:${id}`);
      await tryLock(`sync-polar-cell:${airfoilId}:${id}:${alpha}`);
    }
    const matchedIds = cells.filter(row => ids.has(row.simulation_preset_revision_id)).map(row => row.id);
    if (matchedIds.length) await db.execute(sql`SELECT id FROM results
      WHERE id IN (${sql.join(matchedIds.map(id => sql`${id}::uuid`),sql`,`)}) ORDER BY id FOR SHARE NOWAIT`);
  }
  const current = lock ? await readCells() : cells;
  requireCharge(current.length <= 64 && same(current,cells),"canonical cells changed before apply");
  const matching = current.filter(row => ids.has(row.simulation_preset_revision_id));
  requireCharge(!matching.some(row => row.accepted === true),"matching accepted canonical result already exists");
  return { hashes,revisionIds,cells:matching };
}

/** Explicit operator preview/apply. Never submits work, changes a lease or
 * budget, rewrites an observation, or promotes rejected solver evidence. */
export async function recoverProgressiveCancelledRuntimeCharge(db: DB, input: CancelledRuntimeChargeSelection,
  options: { apply?: boolean; manifest?: CancelledRuntimeChargeManifest } = {}) {
  const chosen = selection(input);
  requireCharge(options.apply === undefined || typeof options.apply === "boolean","apply must be an explicit boolean");
  const apply = options.apply === true;
  requireCharge(!apply || options.manifest,"apply requires the reviewed preview manifest");
  if (options.manifest) {
    const { signature,...unsigned } = options.manifest;
    requireCharge(unsigned.kind === KIND && SHA.test(unsigned.stateSignature) && SHA.test(signature) &&
      same(unsigned.selection,chosen) && analysisContentHash(unsigned) === signature,"preview manifest changed");
  }
  const prepared = await bounded(db,async tx => {
    const original = await state(tx,chosen,false);
    return { ...original,canonical:await canonicalState(tx,original,false) };
  });
  const { scope,dispatch,head,runtime } = prepared;
  const attempt = prepared.attempts.at(-1)!;
  const stop = prepared.stops.find(s => s.sim_job_id === chosen.executionId)!;
  const envelope = verifyProgressiveRemoteExecution(dispatch.envelope,{ executionId:chosen.executionId,
    solverId:dispatch.solver_id,promiseId:dispatch.promise_id,contentSignature:dispatch.content_signature });
  // This is the only cold/object read. The registered reader authenticates
  // inline originals or exact generation/member bytes, before any apply lock.
  const original = await readProgressiveReport(db,{ sourceKind:"remote",executionId:chosen.executionId,
    sequence:Number(head.sequence),contentSignature:head.content_signature },
  { solverId:dispatch.solver_id,promiseId:dispatch.promise_id,assignmentSignature:dispatch.content_signature });
  const member = verifiedProgressiveReportMember(original);
  const validated = validateProgressiveRemoteReport(original,envelope);
  const report = validated.report;
  const progress = report.status.solver_budget_progress;
  const proof = report.stopProof;
  requireCharge(validated.contentSignature === head.content_signature && report.sequence === Number(head.sequence) &&
    report.status.state === "cancelled" && (!report.result || report.result.state === "cancelled") &&
    report.status.completed_cases === prepared.jobs.find(j => j.id === chosen.executionId)!.completed_cases &&
    report.status.total_cases === prepared.jobs.find(j => j.id === chosen.executionId)!.total_cases &&
    progress && proof && proof.ownership_basis === "recorded_execution_namespace" && proof.fence === "cancel_marker" &&
    [progress.observed_at,proof.observed_at,stop.proof.observed_at].every(t => TIMESTAMP.test(t)),
  "latest authenticated report is not a precisely stopped cancellation");
  const matches = progress.cases.filter(c => c.aoa_deg === scope.unit.aoa_deg &&
    c.chord === envelope.request.chord_lengths![0] && c.speed === envelope.request.speeds![0]);
  const measured = matches[0];
  const assigned = envelope.scope.units.find(u => u.token === chosen.attemptToken)!;
  requireCharge(matches.length === 1 && measured.limit_seconds === assigned.activeBudgetSeconds &&
    measured.solver_active_seconds > attempt.active_seconds && !report.result?.polars.some(p =>
      [...p.points,...(p.attempts ?? [])].some(point => point.aoa_deg === scope.unit.aoa_deg)),
  "target lacks a positive measured shortfall or already has signed solver evidence");
  const observation = { job_id:chosen.executionId,observed_at:progress.observed_at,case:measured };
  if (runtime) {
    requireCharge(runtime.engine_job_id === chosen.executionId && runtime.limit_seconds === measured.limit_seconds &&
      runtime.observation_signature === analysisContentHash(runtime.observation) &&
      runtime.observation.job_id === chosen.executionId && TIMESTAMP.test(runtime.observation.observed_at) &&
      runtime.observation.case?.aoa_deg === measured.aoa_deg && runtime.observation.case?.chord === measured.chord &&
      runtime.observation.case?.speed === measured.speed && runtime.observation.case?.limit_seconds === measured.limit_seconds &&
      runtime.observation.case?.solver_active_seconds === runtime.active_seconds &&
      runtime.observation.case?.solver_running === runtime.solver_running && runtime.active_seconds <= measured.solver_active_seconds,
    "stored runtime changed its authenticated case, elapsed seconds or physical grant");
  }
  const counters = { attemptBefore:attempt.active_seconds,attemptAfter:measured.solver_active_seconds,
    unitBefore:scope.unit.active_seconds,unitAfter:scope.unit.active_seconds+(measured.solver_active_seconds-attempt.active_seconds),
    addedSeconds:measured.solver_active_seconds-attempt.active_seconds };
  requireCharge(Number.isFinite(counters.unitAfter) && counters.unitAfter > counters.unitBefore,
    "increment cannot be represented without losing cumulative accounting");
  const source = json({ executionId:chosen.executionId,sequence:Number(head.sequence),contentSignature:head.content_signature,
    storedBodySha256:head.stored_body_sha256,unitState:scope.unit.state,attemptOutcome:attempt.outcome,
    solverId:dispatch.solver_id,instanceId:dispatch.solver.instance_id,promiseId:dispatch.promise_id,
    assignmentSignature:dispatch.content_signature,stopSignature:stop.proof_signature,reportStopSignature:analysisContentHash(proof),
    observationSignature:analysisContentHash(observation),priorRuntimeSignature:runtime?.observation_signature ?? null,
    archive:member ?? null,case:{ unitId:chosen.unitId,attemptToken:chosen.attemptToken,...measured } });
  requireCharge(Boolean(member) === Boolean(prepared.archive),"reader did not authenticate the current archive member");
  const unsigned = { kind:KIND,selection:chosen,stateSignature:analysisContentHash(json(prepared)),source,counters };
  const manifest: CancelledRuntimeChargeManifest = { ...unsigned,signature:analysisContentHash(unsigned) };
  if (options.manifest) requireCharge(same(options.manifest,manifest),"preview pins changed; nothing was applied");
  return bounded(db,async tx => {
    const canonical = await canonicalState(tx,prepared,apply);
    const current = { ...await state(tx,chosen,apply),canonical };
    requireCharge(same(current,prepared),"database or archive pins changed before apply");
    if (member) requireCharge(await recheckRemoteReportMember(tx,member),"verified archive member changed before apply");
    const [time] = await tx.execute(sql`SELECT
      ${progress.observed_at}::timestamptz <= least(${proof.observed_at}::timestamptz,${stop.proof.observed_at}::timestamptz) AND
      (${!progress.cases.some(c => c.solver_running)} OR ${progress.observed_at}::timestamptz <
        least(${proof.observed_at}::timestamptz,${stop.proof.observed_at}::timestamptz)) AS stopped,
      ${runtime ? sql`${progress.observed_at}::timestamptz >= ${runtime.observed_at_exact}::timestamptz AND
        ${runtime.observed_at_exact}::timestamptz = ${runtime.observation.observed_at}::timestamptz AND
        (${progress.observed_at}::timestamptz <> ${runtime.observed_at_exact}::timestamptz OR
          ${runtime.observation_signature}=${analysisContentHash(observation)})` : sql`true`} AS monotone`);
    requireCharge(time?.stopped === true && time.monotone === true,"runtime is stale, contradictory or not stopped at the exact fence");
    if (!apply) return { outcome:"eligible" as const,manifest };
    const [receipt] = await tx.execute(sql`INSERT INTO progressive_cancelled_runtime_charges
      (campaign_id,unit_id,attempt_token,source_execution_id,source_sequence,source_signature,assignment_signature,
        stop_signature,report_stop_signature,observation_signature,attempt_seconds_before,unit_seconds_before,target_seconds,
        attempt_seconds_after,unit_seconds_after,preview_signature,proof,operator,reason)
      VALUES(${chosen.campaignId}::uuid,${chosen.unitId}::uuid,${chosen.attemptToken}::uuid,${chosen.executionId}::uuid,
        ${head.sequence},${head.content_signature},${dispatch.content_signature},${stop.proof_signature},${analysisContentHash(proof)},
        ${analysisContentHash(observation)},${counters.attemptBefore},${counters.unitBefore},${counters.attemptAfter},
        ${counters.attemptAfter},${counters.unitAfter},${manifest.signature},${JSON.stringify(manifest)}::jsonb,${chosen.operator},${chosen.reason})
      RETURNING id`);
    requireCharge(receipt,"receipt append failed");
    return { outcome:"recorded" as const,receiptId:String(receipt.id),manifest };
  });
}
