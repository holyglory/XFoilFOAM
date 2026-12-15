import { sql } from "drizzle-orm";
import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { loadAttemptSourcePins, prepareAttemptSources, assertAttemptSourcePins } from "./attempt-receipt-source";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { MAX_ATTEMPT_EVIDENCE_BYTES } from "./attempt-evidence-storage";
import { progressiveCfdNoAcceptedHistoryAndSettledSql } from "./progressive-attempt-budget";
import { progressiveCheckpointOwnerSql } from "./progressive-checkpoint-authority";
import { progressiveCfdUnitRecipeSql } from "./progressive-cfd";
import { normalizeProgressiveMaterialDomainRecoveryRecipe } from "./progressive-cfd-numerical-recovery";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { validateProgressiveRemoteReport, resolveProgressiveReportedPoint } from "./progressive-remote-report";
import { projectSignedProgressivePoint, precisePointMatchesSignedSolver } from "./progressive-remote-point-projection";
import { readProgressiveReport, verifiedProgressiveReportMember, recheckRemoteReportMember } from "./progressive-report-reader";
import { assertCheckpointDeployment, checkpointRearmTransaction, proveLegacyCheckpointUsable,
  type CanonicalCheckpointDeployment, type OrdinaryCheckpointArchive, type PreparedLegacyCheckpointRearm,
  type LegacyCheckpointLiveVerifier } from "./progressive-legacy-checkpoint-rearm";
import type { SavedCheckpointConfirmation } from "./progressive-unused-checkpoint-rearm";

const KIND = "progressive-unused-start-extension-v1" as const;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
const GRANT = PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds;
const json = <T>(value: T): T => JSON.parse(JSON.stringify(value));
const same = (a: unknown, b: unknown) => canonicalAnalysisJson(json(a)) === canonicalAnalysisJson(json(b));
type Row = Record<string, any>;

export class UnusedStartExtensionRefused extends Error {}
function requireProof(value: unknown, reason: string): asserts value {
  if (!value) throw new UnusedStartExtensionRefused("Unused start extension refused: " + reason);
}

export interface UnusedStartExtensionSelection {
  campaignId: string; generationId: string; planRevisionId: string; epochId: string;
  unitId: string; alpha: number; sourceSolverId: string; sourceJobId: string;
  sourceAttemptToken: string; sourceResultAttemptId: string; sourceEvidenceSignature: string;
  failedAttemptToken: string; failedJobId: string; expectedExtensionSeconds: number;
  expectedDeployment: CanonicalCheckpointDeployment; expectedOrdinaryMemberSetSha256: string;
  operator: string; reason: string;
}
export interface UnusedStartExtensionManifest {
  kind: typeof KIND; selection: UnusedStartExtensionSelection; stateSignature: string; signature: string;
}
interface RearmReceipt {
  kind: typeof KIND; manifest: UnusedStartExtensionManifest; checkpoint: SavedCheckpointConfirmation;
  liveProofSha256: string; appliedAt: string;
  prior: { extension: Row; unit: Row; work: Row };
  signature: string;
}

function selection(input: UnusedStartExtensionSelection) {
  requireProof(input && Object.keys(input).sort().join(",") ===
    "alpha,campaignId,epochId,expectedDeployment,expectedExtensionSeconds,expectedOrdinaryMemberSetSha256,failedAttemptToken,failedJobId,generationId,operator,planRevisionId,reason,sourceAttemptToken,sourceEvidenceSignature,sourceJobId,sourceResultAttemptId,sourceSolverId,unitId" &&
    [input.campaignId,input.generationId,input.planRevisionId,input.epochId,input.unitId,input.sourceSolverId,
      input.sourceJobId,input.sourceAttemptToken,input.sourceResultAttemptId,input.failedAttemptToken,input.failedJobId]
      .every(id => typeof id === "string" && UUID.test(id)) &&
    Number.isFinite(input.alpha) && input.expectedExtensionSeconds === GRANT &&
    SHA.test(input.sourceEvidenceSignature) && SHA.test(input.expectedOrdinaryMemberSetSha256) &&
    typeof input.operator === "string" && input.operator.trim().length > 0 && input.operator.length <= 200 &&
    typeof input.reason === "string" && input.reason.trim().length > 0 && input.reason.length <= 1000,
  "select one exact registered source, current scope and cancelled claim with operator/reason");
  assertCheckpointDeployment(input.expectedDeployment);
  return json(input);
}

/** Indexed DB observations only. No archived report, source history or physical
 * checkpoint is opened here, including on the locked compare-and-swap pass. */
async function state(db: DB, chosen: UnusedStartExtensionSelection, lock: boolean) {
  const [epoch] = await db.execute<Row>(sql`SELECT id FROM calculation_epochs WHERE current ${lock ? sql`FOR SHARE` : sql``}`);
  requireProof(epoch?.id === chosen.epochId, "current epoch changed");
  if (lock) {
    const [admission] = await db.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) AS acquired`);
    requireProof(admission?.acquired === true, "admission is busy; nothing changed");
  }
  const [campaign] = await db.execute<Row>(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
    WHERE id=${chosen.campaignId}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  requireProof(campaign && ["active","attention","paused"].includes(campaign.status) &&
    campaign.current_plan_revision_id === chosen.planRevisionId, "campaign no longer owns the reviewed plan");
  const [scope] = await db.execute<Row>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
    generation.id AS generation_id,generation.epoch_id,generation.plan_revision_id,generation.status,
    ${effectiveProgressiveStageSql()} AS effective_stage,${progressiveCfdUnitRecipeSql()} AS claim_recipe
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    WHERE unit.id=${chosen.unitId}::uuid AND generation.campaign_id=${chosen.campaignId}::uuid
    ${lock ? sql`FOR UPDATE OF generation,work,unit` : sql``}`);
  requireProof(scope && scope.generation_id === chosen.generationId && scope.epoch_id === epoch.id &&
    scope.plan_revision_id === chosen.planRevisionId && scope.status === "active" && scope.effective_stage === 3,
  "recovery is outside the current precise scope");
  const { unit, work } = scope;
  requireProof(work.stage === 3 && ["gap","pending"].includes(work.state) && unit.purpose === "precise" &&
    ["gap","pending"].includes(unit.state) && unit.aoa_deg === chosen.alpha && unit.attempts === 3 &&
    unit.lease_token === null && unit.lease_owner === null && unit.lease_until === null &&
    unit.active_budget_seconds === GRANT && Number.isFinite(unit.active_seconds) &&
    unit.active_seconds > GRANT && unit.active_seconds < 2 * GRANT,
  "requires exactly three unleased precise attempts with the original positive residual");
  const attempts = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_attempts WHERE unit_id=${chosen.unitId}::uuid
    ORDER BY started_at,token LIMIT 4 ${lock ? sql`FOR UPDATE` : sql``}`);
  requireProof(attempts.length === 3 && attempts[1].token === chosen.sourceAttemptToken &&
    attempts[1].sim_job_id === chosen.sourceJobId && attempts[2].token === chosen.failedAttemptToken &&
    attempts[2].sim_job_id === chosen.failedJobId &&
    attempts.every(a => a.finished_at !== null && a.sim_job_id !== null) &&
    attempts.slice(0,2).every(a => a.outcome === "failed" && Number.isFinite(a.active_seconds) && a.active_seconds > 0) &&
    attempts[2].outcome === "cancelled" && attempts[2].active_seconds === 0 &&
    Math.abs(attempts.reduce((sum,a) => sum + a.active_seconds,0) - unit.active_seconds) < 0.000001,
  "latest claim is not the sole never-started cancellation after two measured attempts");
  const history: Row[] = [];
  for (const [index,attempt] of attempts.entries()) {
    const [job] = await db.execute<Row>(sql`SELECT * FROM sim_jobs WHERE id=${attempt.sim_job_id}::uuid
      AND octet_length(request_payload::text)<=2097152 ${lock ? sql`FOR UPDATE` : sql``}`);
    requireProof(job && job.campaign_id === campaign.id && job.engine_job_id === job.id &&
      job.status === (index === 0 ? "done" : "cancelled") && job.engine_state === (index === 0 ? "completed" : "cancelled") &&
      job.ingestedAt !== null && job.ingest_lease_token === null && job.ingest_lease_claimed_at === null &&
      job.ingest_lease_expires_at === null && (index === 0 || job.parent_job_id === history[index - 1].job.id),
    "original through cancelled child must remain terminal, ingested and without another writer");
    if (index) requireProof(job.airfoil_id === history[0].job.airfoil_id, "source airfoil changed");
    const [dispatch] = await db.execute<Row>(sql`SELECT d.*,p.status AS promise_status,p.registered_solver_id,
      s.instance_id,s.revoked_at FROM progressive_remote_dispatches d
      JOIN sync_sweep_promises p ON p.id=d.promise_id JOIN registered_remote_solvers s ON s.id=d.solver_id
      WHERE d.sim_job_id=${job.id}::uuid ${lock ? sql`FOR UPDATE OF d,p FOR SHARE OF s` : sql``}`);
    requireProof(dispatch && dispatch.solver_id === chosen.sourceSolverId && dispatch.registered_solver_id === dispatch.solver_id &&
      dispatch.revoked_at === null && typeof dispatch.instance_id === "string" && dispatch.instance_id.length > 0 &&
      (index === 2 ? dispatch.promise_status === "cancelled" : ["cancelled","expired","fulfilled"].includes(dispatch.promise_status)),
    "original registered checkpoint owner or settled promise changed");
    assertProgressiveExecutionIdentity(job.id,job.engine_job_id,job.request_payload);
    const envelope = verifyProgressiveRemoteExecution(dispatch.envelope,{ executionId: job.id,
      solverId: dispatch.solver_id,promiseId: dispatch.promise_id,contentSignature: dispatch.content_signature });
    requireProof(same(envelope.scope,job.request_payload.progressive) && same(envelope.request,job.request_payload.engineRequest) &&
      envelope.scope.epochId === epoch.id && envelope.scope.generationId === scope.generation_id &&
      envelope.scope.targetId === work.target_id && envelope.scope.stage === 3 && envelope.scope.recipeId === attempt.execution_recipe_id &&
      envelope.scope.units.length<=16,
    "signed assignment changed its exact scope or recipe");
    const allocated = envelope.scope.units.find(u => u.unitId === chosen.unitId && u.token === attempt.token);
    requireProof(allocated && allocated.alpha === chosen.alpha, "signed allocation changed its exact physical cell");
    const [stop] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops WHERE sim_job_id=${job.id}::uuid
      ${lock ? sql`FOR SHARE` : sql``}`);
    requireProof(stop && stop.engine_job_id === job.id && stop.epoch_id === epoch.id, "exact execution stop is missing");
    validateProgressiveExecutionStopProof(stop.proof);
    requireProof(stop.proof.job_id === job.id && analysisContentHash(stop.proof) === stop.proof_signature &&
      stop.proof.ownership_basis === (index === 2 ? "never_started_cancellation_fence" : "recorded_execution_namespace") &&
      stop.proof.fence === (index === 0 ? "terminal_result" : "cancel_marker"), "exact authenticated stop fence changed");
    const headers = await db.execute<Row>(sql`SELECT r.sequence,r.content_signature,r.archive_bundle_id,r.archived_at,r.result_payload_hash,
      concat_ws(':',r.tableoid,r.xmin,r.ctid) AS tuple_version
      FROM progressive_remote_reports r WHERE r.sim_job_id=${job.id}::uuid ORDER BY r.sequence DESC LIMIT ${index === 2 ? 2 : 1}
      ${lock ? sql`FOR SHARE OF r` : sql``}`);
    requireProof(headers.length > 0 && (index !== 2 || headers.length === 1 && Number(headers[0].sequence) === 1),
      "cancelled child requires one positive sequence-one signed report");
    history.push({ attempt,job,...dispatch,envelope,allocated,stop,header: headers[0] });
  }
  const [first,source,child] = history;
  requireProof(child.job.completed_cases === 0 && child.job.total_cases === 1 &&
    child.job.request_payload.remoteStartAuthorization == null && child.envelope.scope.units.length === 1,
  "cancelled continuation was authorized, measured, or is not one physical cell");
  const [extension] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_budget_extensions WHERE unit_id=${chosen.unitId}::uuid
    ${lock ? sql`FOR UPDATE` : sql``}`);
  requireProof(extension && extension.source_attempt_token === chosen.sourceAttemptToken &&
    extension.source_result_attempt_id === chosen.sourceResultAttemptId && extension.source_evidence_signature === chosen.sourceEvidenceSignature &&
    extension.source_engine_job_id === chosen.sourceJobId && extension.extension_seconds === GRANT &&
    ["progressive-precise-budget-extension-v1","progressive-precise-budget-legacy-recovery-v1"].includes(extension.policy_version),
  "original extension identity, source or allowance changed");
  const continuation = child.envelope.scope.continuation;
  const remaining = 2 * GRANT - unit.active_seconds;
  requireProof(continuation?.extensionId === unit.id && continuation.sourceResultAttemptId === chosen.sourceResultAttemptId &&
    continuation.engineJobId === chosen.sourceJobId && continuation.engineCaseSlug === extension.source_engine_case_slug &&
    continuation.extensionSeconds === GRANT && child.allocated.activeBudgetSeconds === remaining &&
    first.allocated.activeBudgetSeconds === GRANT && source.allocated.activeBudgetSeconds === GRANT - first.attempt.active_seconds &&
    child.attempt.execution_recipe_id === source.attempt.execution_recipe_id &&
    child.job.simulation_preset_revision_id === source.job.simulation_preset_revision_id,
  "continuation changed the saved source, measured grant, recipe or residual");
  for (const key of ["airfoil","expected_engine","expected_execution_pool","expected_solver_budget_version",
    "expected_local_time_step_version","expected_mesh_recovery_version","expected_urans_recovery_version",
    "fluid","flow_state","roughness","mesh","urans_mesh","urans_precalc_mesh","solver","speeds","chord_lengths"] as const)
    requireProof(same(child.envelope.request[key] ?? null,source.envelope.request[key] ?? null),
      "cancelled child changed the source's physical or numerical request");
  const raws: Row[] = [], receipts: Row[] = [], recipes: Row[] = [], deliveries: Row[] = [];
  for (const h of [first,source]) {
    const rows = await db.execute<Row>(sql`SELECT raw.*,${attemptDigestColumns(sql`raw`,true)},
      receipt.evidence_signature,receipt.solver_active_seconds AS receipt_active_seconds,receipt.budget_guard_exhausted,
      (raw.evidence_archive_id IS NULL OR EXISTS(SELECT 1 FROM attempt_evidence_history_projections p
        WHERE p.result_attempt_id=raw.id AND p.archive_id=raw.evidence_archive_id
          AND p.projection->>'compactSha256'=encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex'))) AS compact_verified,
      (SELECT c.state FROM result_classifications c WHERE c.result_attempt_id=raw.id) AS classification
      FROM progressive_cfd_evidence receipt JOIN result_attempts raw ON raw.id=receipt.result_attempt_id
      WHERE receipt.attempt_token=${h.attempt.token}::uuid AND octet_length(raw.evidence_payload::text)<=2097152
      ORDER BY raw.id LIMIT 2 ${lock ? sql`FOR SHARE OF raw,receipt` : sql``}`);
    requireProof(rows.length === 1, "one bounded immutable point receipt is required for each measured attempt");
    const raw = rows[0];
    requireProof(raw.compact_verified===true && raw.sim_job_id === h.job.id && raw.engine_job_id === h.job.id && raw.airfoil_id === h.job.airfoil_id &&
      raw.aoa_deg === chosen.alpha && raw.receipt_active_seconds === h.attempt.active_seconds &&
      raw.simulation_preset_revision_id === h.job.simulation_preset_revision_id && matchesOriginalAttemptDigest(raw,raw.evidence_signature),
    "immutable point identity, original digest or billed runtime changed");
    const [recipe] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_recipes WHERE id=${h.attempt.execution_recipe_id}
      ${lock ? sql`FOR SHARE` : sql``}`);
    requireProof(recipe && recipe.execution_revision_id === raw.simulation_preset_revision_id &&
      analysisContentHash({sourceRevisionId:recipe.source_revision_id,recipe:recipe.recipe}) === recipe.id,
    "original execution recipe changed");
    const delivered = await db.execute<Row>(sql`SELECT to_jsonb(d) AS receipt,r.sequence,r.content_signature,r.archive_bundle_id,r.archived_at,r.result_payload_hash,
      concat_ws(':',r.tableoid,r.xmin,r.ctid) AS tuple_version
      FROM progressive_remote_evidence_receipts d JOIN progressive_remote_reports r ON r.sim_job_id=d.sim_job_id AND r.sequence=d.sequence
      WHERE d.sim_job_id=${h.job.id}::uuid AND d.result_attempt_id=${raw.id}::uuid LIMIT 2
      ${lock ? sql`FOR SHARE OF d,r` : sql``}`);
    requireProof(delivered.length === 1 && Number(delivered[0].sequence) <= Number(h.header.sequence), "original point delivery receipt is missing");
    const { receipt,...header } = delivered[0];
    raws.push(raw); recipes.push(recipe); receipts.push(receipt); deliveries.push(header);
  }
  requireProof(raws[0].status === "done" && raws[0].regime === "rans" && raws[0].budget_guard_exhausted === false &&
    raws[1].id === chosen.sourceResultAttemptId && raws[1].status === "failed" && raws[1].regime === "urans" &&
    raws[1].valid_for_polar === false && raws[1].budget_guard_exhausted === true &&
    raws[1].evidence_signature === chosen.sourceEvidenceSignature && raws[1].engine_case_slug === extension.source_engine_case_slug,
  "requires original RANS diagnosis and the exact receipted full-URANS budget guard");
  const plans = await db.execute<Row>(sql`SELECT p.*,c.attempt_token AS claimed_by FROM progressive_cfd_recovery_plans p
    LEFT JOIN progressive_cfd_recovery_claims c ON c.recovery_plan_id=p.id WHERE p.unit_id=${unit.id}::uuid
    ORDER BY p.ordinal,c.attempt_token LIMIT 3 ${lock ? sql`FOR SHARE OF p` : sql``}`);
  requireProof(plans.length === 1 && plans[0].ordinal === 1 && plans[0].claimed_by === source.attempt.token &&
    plans[0].parent_job_id === first.job.id && plans[0].parent_attempt_token === first.attempt.token &&
    plans[0].diagnostic_attempt_id === raws[0].id && plans[0].diagnostic_signature === raws[0].evidence_signature &&
    same(plans[0].recipe,recipes[1].recipe) &&
    ((plans[0].reason === "hard_solver" && raws[0].valid_for_polar === false && raws[0].classification === "rejected") ||
      (plans[0].reason === "needs_urans" && raws[0].valid_for_polar === true && raws[0].classification === "needs_urans")),
  "newer or conflicting recovery, material plan or original diagnosis prevents rearm");
  requireProof(same(normalizeProgressiveMaterialDomainRecoveryRecipe(recipes[1].recipe),
    normalizeProgressiveMaterialDomainRecoveryRecipe(scope.claim_recipe)), "current claim recipe differs from the original checkpoint");
  const solver = source.envelope.request.solver;
  requireProof(solver.flow_solver_family === "rhoPimpleFoam" && solver.force_transient === true &&
    solver.transient_fallback === true && solver.urans_fidelity === "full" &&
    source.envelope.request.expected_engine?.distribution === "opencfd" && source.envelope.request.expected_engine.version === "2606" &&
    recipes[1].recipe.timeCoordinate !== "local_pseudo_time_iterations", "source is not the known supported physical-time checkpoint");
  const [safe] = await db.execute<Row>(sql`SELECT
    EXISTS(SELECT 1 FROM progressive_generation_targets t JOIN polar_analysis_targets target ON target.id=t.target_id
      WHERE t.generation_id=${scope.generation_id}::uuid AND t.target_id=${work.target_id} AND t.revision_id=${recipes[1].source_revision_id}::uuid
        AND target.airfoil_id=${source.job.airfoil_id}::uuid) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_units sibling WHERE sibling.work_id=unit.work_id AND sibling.aoa_deg=unit.aoa_deg AND sibling.id<>unit.id) AND
    NOT EXISTS(SELECT 1 FROM sim_jobs j WHERE j.parent_job_id=${child.job.id}::uuid OR
      (j.parent_job_id=${source.job.id}::uuid AND j.id<>${child.job.id}::uuid)) AND
    NOT EXISTS(SELECT 1 FROM result_attempts a WHERE a.sim_job_id=${child.job.id}::uuid OR a.engine_job_id=${child.job.id}) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_evidence e WHERE e.attempt_token=${child.attempt.token}::uuid) AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_runtime_progress r WHERE r.attempt_token=${child.attempt.token}::uuid) AND
    NOT EXISTS(SELECT 1 FROM solver_evidence_artifacts a WHERE a.sim_job_id=${child.job.id}::uuid OR a.engine_job_id=${child.job.id}) AND
    NOT EXISTS(SELECT 1 FROM progressive_remote_evidence_receipts r WHERE r.sim_job_id=${child.job.id}::uuid) AND
    NOT EXISTS(SELECT 1 FROM progressive_worker_submission_intents i WHERE i.sim_job_id=${child.job.id}::uuid) AND
    NOT EXISTS(SELECT 1 FROM progressive_cancelled_runtime_charges c WHERE c.unit_id=unit.id) AND
    NOT EXISTS(SELECT 1 FROM progressive_unused_material_claims c WHERE c.unit_id=unit.id) AND
    NOT EXISTS(SELECT 1 FROM sync_sweep_promise_points p WHERE p.promise_id=${child.promise_id}::uuid AND p.status='active') AND
    NOT EXISTS(SELECT 1 FROM sync_remote_promise_cancellations c WHERE c.promise_id=${child.promise_id}::uuid AND c.state<>'delivered') AND
    NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts a JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
      JOIN result_attempts r ON r.id=e.result_attempt_id JOIN result_review_verdicts review ON review.result_id=r.result_id
      WHERE a.unit_id=unit.id AND review."revokedAt" IS NULL) AND
    NOT EXISTS(SELECT 1 FROM results r WHERE r.airfoil_id=${source.job.airfoil_id}::uuid AND r.aoa_deg=unit.aoa_deg
      AND r.simulation_preset_revision_id=${raws[1].simulation_preset_revision_id}::uuid AND r.current_result_attempt_id IS NOT NULL) AND
    ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AND ${progressiveCheckpointOwnerSql(chosen.sourceSolverId)} AS value
    FROM progressive_cfd_units unit WHERE unit.id=${chosen.unitId}::uuid`);
  requireProof(safe?.value === true, "new work, evidence, start authorization, runtime or a winner prevents recovery");
  const archives = await db.execute<Row>(sql`SELECT u.id AS "uploadId",u.solver_id AS "sourceSolverId",u.source_instance_id AS "sourceInstanceId",
    u.engine_job_id AS "sourceJobId",u.remote_result_attempt_id AS "sourceResultAttemptId",u.remote_result_id AS "sourceResultId",
    u.canonical_result_attempt_id AS "canonicalResultAttemptId",u.canonical_result_id AS "canonicalResultId",
    u.engine_case_slug AS "engineCaseSlug",a.metadata->>'evidenceBase' AS "evidenceBase",u.bucket,u.object_key AS "objectKey",
    u.generation,u.stored_sha256 AS "storedSha256",u.stored_byte_size::float8 AS "storedByteSize",u.tar_sha256 AS "tarSha256",
    u.tar_byte_size::float8 AS "tarByteSize",u.crc32c,u.manifest_sha256 AS "manifestSha256",u.manifest_byte_size::float8 AS "manifestByteSize",
    u.bundled_file_count AS "bundledFileCount"
    FROM solver_evidence_archives ar JOIN solver_evidence_artifacts a ON a.id=ar.source_artifact_id
      AND a.result_attempt_id=ar.result_attempt_id AND a.result_id=ar.result_id
    JOIN sync_brokered_evidence_uploads u ON u.canonical_artifact_id=a.id AND u.canonical_result_attempt_id=a.result_attempt_id
      AND u.canonical_result_id=a.result_id AND u.engine_job_id=a.engine_job_id AND u.engine_case_slug=a.engine_case_slug
    JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b.backend='gcs' AND b.bucket=u.bucket AND b.object_key=u.object_key
      AND b.generation=u.generation AND b.sha256=u.stored_sha256 AND b.byte_size=u.stored_byte_size
      AND b.uncompressed_tar_sha256=u.tar_sha256 AND b.uncompressed_tar_byte_size=u.tar_byte_size AND b.crc32c=u.crc32c
      AND b."verifiedAt" IS NOT NULL AND b.compression='zstd' AND b.mime_type='application/zstd'
    WHERE ar.result_attempt_id=${chosen.sourceResultAttemptId}::uuid AND ar.result_id=${raws[1].result_id}::uuid AND ar.state='current'
      AND a.sim_job_id=${source.job.id}::uuid AND a.engine_job_id=${source.job.id} AND a.kind='engine_bundle' AND a.mime_type='application/zstd'
      AND a.sha256=u.stored_sha256 AND a.byte_size=u.stored_byte_size AND a.metadata->>'manifestSha256'=u.manifest_sha256
      AND (a.metadata->>'manifestByteSize')::bigint=u.manifest_byte_size AND u.state='bound' AND u.revoked_at IS NULL
      AND u.verified_at IS NOT NULL AND u.bound_at IS NOT NULL AND u.solver_id=${chosen.sourceSolverId}::uuid
      AND u.source_instance_id=${source.instance_id} AND u.promise_id=${source.promise_id}::uuid
      AND u.remote_result_attempt_id=${receipts[1].remote_result_attempt_id}::uuid AND u.remote_result_id=${receipts[1].remote_result_id}::uuid
      AND u.engine_case_slug=${extension.source_engine_case_slug} LIMIT 2 ${lock ? sql`FOR SHARE OF ar,a,u,b` : sql``}`);
  requireProof(archives.length === 1, "exact immutable ordinary archive custody is missing");
  const ordinaryArchive = { ...archives[0],memberSetSha256: chosen.expectedOrdinaryMemberSetSha256 } as OrdinaryCheckpointArchive;
  requireProof([ordinaryArchive.storedSha256,ordinaryArchive.tarSha256,ordinaryArchive.manifestSha256].every(s => SHA.test(s)) &&
    ordinaryArchive.bucket?.trim() && ordinaryArchive.objectKey === `solver-evidence/v1/sha256/${ordinaryArchive.storedSha256.slice(0,2)}/${ordinaryArchive.storedSha256}.tar.zst` &&
    /^[1-9][0-9]{0,19}$/.test(ordinaryArchive.generation) && BigInt(ordinaryArchive.generation)<2n**64n &&
    ordinaryArchive.storedByteSize<=1024**3 && ordinaryArchive.manifestByteSize<=8*1024**2 &&
    [ordinaryArchive.storedByteSize,ordinaryArchive.tarByteSize,ordinaryArchive.manifestByteSize,ordinaryArchive.bundledFileCount].every(n => Number.isSafeInteger(n) && n>0) &&
    /^[A-Za-z0-9_.-]+$/.test(ordinaryArchive.engineCaseSlug) &&
    /^[A-Za-z0-9][A-Za-z0-9_.-]*(?:\/[A-Za-z0-9][A-Za-z0-9_.-]*)*$/.test(ordinaryArchive.evidenceBase) &&
    !ordinaryArchive.evidenceBase.split("/").some(s => s === "." || s === "..") && /^[A-Za-z0-9+/]{6}==$/.test(ordinaryArchive.crc32c),
  "ordinary archive pins are incomplete or exceed the existing verification bounds");
  const [setup] = await db.execute<Row>(sql`SELECT id,signature_hash,snapshot FROM simulation_preset_revisions
    WHERE id=${raws[1].simulation_preset_revision_id}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
  requireProof(setup && setup.signature_hash && setup.snapshot && typeof setup.snapshot === "object" &&
    precisePointMatchesSignedSolver("urans",setup.snapshot,recipes[1].recipe,source.envelope.request),
  "canonical checkpoint setup is unavailable or differs from the signed physical-time solver");
  const canonicalSetup = { revisionId: setup.id,signatureHash: setup.signature_hash,snapshotSha256: analysisContentHash(setup.snapshot) };
  // Hash all custody rows, including compact metadata, without reopening storage
  // under locks. The canonical loader independently authenticates the originals.
  const bindings = await db.execute<Row>(sql`SELECT raw.id,to_jsonb(ar) AS archive,to_jsonb(ev) AS event,to_jsonb(p) AS projection,
    encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex') AS compact_sha256
    FROM result_attempts raw JOIN attempt_evidence_archives ar ON ar.id=raw.evidence_archive_id AND ar.result_attempt_id=raw.id
    JOIN attempt_evidence_storage_events ev ON ev.id=raw.evidence_storage_event_id AND ev.archive_id=ar.id AND ev.result_attempt_id=raw.id
    JOIN attempt_evidence_history_projections p ON p.archive_id=ar.id AND p.result_attempt_id=raw.id
    WHERE raw.id=${chosen.sourceResultAttemptId}::uuid ${lock ? sql`FOR SHARE OF raw,ar,ev,p` : sql``}`);
  requireProof(bindings.length === 1 && bindings[0].event.completed === true && bindings[0].event.action === "shorten" &&
    bindings[0].projection.projection?.compactSha256 === bindings[0].compact_sha256,
  "archived immutable source or compact representation is not authenticated");
  const runtime = await db.execute<Row>(sql`SELECT r.* FROM progressive_cfd_runtime_progress r
    WHERE r.attempt_token IN (${sql.join(attempts.map(a => sql`${a.token}::uuid`),sql`,`)})
    ORDER BY r.attempt_token LIMIT 4 ${lock ? sql`FOR SHARE OF r` : sql``}`);
  requireProof(runtime.length<=2 && runtime.every(r => {
    const owner=history.find(h => h.attempt.token===r.attempt_token);
    return owner && owner!==child && r.engine_job_id===owner.job.id && Number.isFinite(r.active_seconds) &&
      r.active_seconds>=0 && r.active_seconds<=owner.attempt.active_seconds;
  }), "runtime observations exceed the exact original measured accounting");
  for (const h of history) {
    const [newer] = await db.execute(sql`SELECT 1 FROM public.progressive_report_archive_members
      WHERE source_kind='remote' AND member_kind='report' AND sim_job_id=${h.job.id}::uuid AND sequence>${Number(h.header.sequence)} LIMIT 1`);
    requireProof(!newer, "a newer archived report superseded the reviewed terminal history");
  }
  const [rearm] = await db.execute<Row>(sql`SELECT unit_id,failed_attempt_token,failed_job_id,receipt
    FROM progressive_unused_start_extension_receipts WHERE unit_id=${chosen.unitId}::uuid
    ${lock ? sql`FOR SHARE` : sql``}`);
  return { epoch,campaign,scope,extension,history,raws,recipes,plans,receipts,deliveries,ordinaryArchive,canonicalSetup,bindings,runtime,remaining,rearm };
}

type State = Awaited<ReturnType<typeof state>>;
function manifestFor(chosen: UnusedStartExtensionSelection, observed: State, receipt?: RearmReceipt): UnusedStartExtensionManifest {
  // The append-only receipt authenticates the original observation; including
  // the receipt itself would make that observation's signature circular.
  const { rearm: _rearm,...observation } = observed;
  const pinned = json(observation);
  if (receipt) {
    Object.assign(pinned.extension,receipt.prior.extension);
    Object.assign(pinned.scope.unit,receipt.prior.unit);
    Object.assign(pinned.scope.work,receipt.prior.work);
  }
  const unsigned = { kind: KIND,selection: chosen,stateSignature: analysisContentHash(pinned) };
  return { ...unsigned,signature: analysisContentHash(unsigned) };
}

function exactReplay(chosen: UnusedStartExtensionSelection, observed: State,
  manifest: UnusedStartExtensionManifest | undefined, checkpoint: SavedCheckpointConfirmation | undefined) {
  const audit = observed.rearm;
  if (!audit) return undefined;
  const stored = audit.receipt as RearmReceipt;
  requireProof(stored && typeof stored === "object" && stored.prior?.extension && stored.prior.unit && stored.prior.work,
    "prior rearm receipt is incomplete");
  const { signature,...unsigned } = stored;
  const work = observed.scope.work;
  requireProof(audit.unit_id===chosen.unitId && audit.failed_attempt_token===chosen.failedAttemptToken &&
    audit.failed_job_id===chosen.failedJobId && stored.kind===KIND && SHA.test(signature) &&
    analysisContentHash(unsigned)===signature && manifest && checkpoint &&
    same(stored.manifest,manifest) && same(stored.checkpoint,checkpoint) && SHA.test(stored.liveProofSha256) &&
    observed.extension.state==="pending" && observed.extension.claim_attempt_token===null &&
    observed.extension.claimed_at===null && observed.extension.consumed_at===null && observed.scope.unit.state==="pending" &&
    observed.scope.unit.error===KIND+":"+signature && observed.scope.unit.retry_after===null &&
    (stored.prior.work.state==="gap" ? work.state==="pending" && work.error===null && work.completed_at===null
      : same({state:work.state,error:work.error,completed_at:work.completed_at},stored.prior.work)) &&
    same(manifestFor(chosen,observed,stored),manifest),
  "prior rearm receipt changed or this allocation has already been used");
  return stored;
}

async function prepare(db: DB, chosen: UnusedStartExtensionSelection, observed: State,
  archiveReader: AttemptEvidenceArchiveReader | undefined, signal: AbortSignal) {
  requireProof(archiveReader, "canonical archive reader is required for the original checkpoint attempt");
  const pins = await loadAttemptSourcePins(db,[chosen.sourceResultAttemptId]);
  const pin = pins.get(chosen.sourceResultAttemptId)!;
  requireProof(pin.archiveId && pin.originalSimJobId === chosen.sourceJobId && pin.simJobId === chosen.sourceJobId &&
    pin.cfdAttemptToken === chosen.sourceAttemptToken && pin.applicationSha256 === chosen.sourceEvidenceSignature &&
    pin.cfdEvidenceSignature === chosen.sourceEvidenceSignature && Number.isSafeInteger(pin.sourceByteSize) &&
    pin.sourceByteSize!>0 && pin.sourceByteSize!<=MAX_ATTEMPT_EVIDENCE_BYTES, "original archived source owner, digest or byte bound changed");
  const originals = await prepareAttemptSources(db,archiveReader,[pin],{ signal });
  const original = originals.get(chosen.sourceResultAttemptId)!;
  const payload = original.payload as Row, history = payload.force_history;
  requireProof(payload.fidelity === "urans_full" && typeof payload.continuation_transient_subdir === "string" &&
    /^transient[A-Za-z0-9_-]*$/.test(payload.continuation_transient_subdir) &&
    Array.isArray(history?.t) && history.t.length>=2 && history.t.length<=100000 &&
    [history.t,history.cl,history.cd,history.cm].every(values => Array.isArray(values) && values.length===history.t.length &&
      values.every((v: unknown) => typeof v === "number" && Number.isFinite(v))) &&
    history.t.every((v: number,i: number) => i===0 || v>history.t[i-1]), "full archived source lacks real finite physical-time history");
  const reports: PreparedLegacyCheckpointRearm["reports"] = [], additionalReports: NonNullable<PreparedLegacyCheckpointRearm["additionalReports"]> = [];
  const read = async (h: Row,header: Row) => {
    signal.throwIfAborted();
    requireProof(header.result_payload_hash === null, "split report storage is outside this bounded recovery");
    if (header.archive_bundle_id) {
      const [size] = await db.execute<Row>(sql`SELECT m.report_byte_size,b.stored_byte_size FROM public.progressive_report_archive_members m
        JOIN public.progressive_report_archive_bundles b ON b.id=m.bundle_id AND b.verified_at IS NOT NULL
        WHERE m.source_kind='remote' AND m.member_kind='report' AND m.sim_job_id=${h.job.id}::uuid AND m.sequence=${Number(header.sequence)}
          AND m.bundle_id=${header.archive_bundle_id}::uuid AND m.content_signature=${header.content_signature}`);
      requireProof(size && Number(size.report_byte_size)>0 && Number(size.report_byte_size)<=8*1024**2 &&
        Number(size.stored_byte_size)>0 && Number(size.stored_byte_size)<=64*1024**2, "report archive exceeds the bounded authenticated loader");
    }
    const restored = await readProgressiveReport(db,{ sourceKind: "remote",executionId: h.job.id,
      sequence: Number(header.sequence),contentSignature: header.content_signature },
    { solverId: h.solver_id,promiseId: h.promise_id,assignmentSignature: h.content_signature });
    signal.throwIfAborted();
    const member = verifiedProgressiveReportMember(restored);
    requireProof(!header.archive_bundle_id || member, "report archive has no canonical verified-member proof");
    const verified = validateProgressiveRemoteReport(restored,h.envelope);
    requireProof(verified.contentSignature === header.content_signature && verified.report.sequence === Number(header.sequence), "signed report changed");
    return { header,member,readValue: restored,report: verified.report,envelope: h.envelope };
  };
  for (const [index,h] of observed.history.entries()) {
    const terminal = await read(h,h.header), report = terminal.report;
    requireProof(same(report.stopProof,h.stop.proof) && report.status.state === (index===0 ? "completed" : "cancelled"), "signed stop differs from the stored fence");
    if (index===2) {
      requireProof(report.sequence===1 && report.status.total_cases===0 && report.status.completed_cases===0 && report.result===null &&
        (!report.status.solver_budget_progress || report.status.solver_budget_progress.cases.length===0),
      "single signed cancellation report does not positively prove no start, cases, result or runtime");
      additionalReports.push(terminal);
      continue;
    }
    const raw = observed.raws[index];
    requireProof(report.result && report.result.state===report.status.state && report.status.completed_cases===h.job.completed_cases &&
      report.status.total_cases===h.envelope.scope.units.length, "source terminal counters changed");
    const selected = resolveProgressiveReportedPoint(report.result!,{ alpha: chosen.alpha,
      chord: h.envelope.request.chord_lengths![0],speed: h.envelope.request.speeds![0],caseSlug: raw.engine_case_slug });
    const projected = projectSignedProgressivePoint(selected.point,selected.polar,h.envelope,report.result!.engine,report.result!.mesh_recovery_version);
    const projectionSignature = analysisContentHash(projected.evidencePayload);
    requireProof(projectionSignature===raw.evidence_signature && projected.status===raw.status && projected.regime===raw.regime &&
      projected.error===raw.error && selected.point.solver_active_seconds===h.attempt.active_seconds,
    "signed point does not reproduce the original immutable receipt and billing");
    if (index===0) requireProof(selected.point.error==null && selected.point.solver_budget?.exhausted===false &&
      selected.point.solver_budget.limit_seconds===GRANT &&
      selected.point.failure_disposition===(observed.plans[0].reason==="hard_solver" ? "hard_solver" : "none"), "original RANS diagnosis changed");
    else {
      const budget = selected.point.solver_budget;
      requireProof(same(projected.evidencePayload,payload) && budget?.version===1 && budget.scope==="physical_case_v1" &&
        budget.exhausted===true && budget.limit_seconds===h.allocated.activeBudgetSeconds &&
        selected.point.solver_active_seconds!>budget.limit_seconds && String(raw.error).includes("stopped by the wall-clock budget guard"),
      "source lacks its exact signed and archived physical-case budget guard");
    }
    const delivery = same(observed.deliveries[index],h.header) ? terminal : await read(h,observed.deliveries[index]);
    requireProof(delivery.report.result, "original delivered point is unavailable");
    const delivered = resolveProgressiveReportedPoint(delivery.report.result!,{ alpha: chosen.alpha,
      chord: h.envelope.request.chord_lengths![0],speed: h.envelope.request.speeds![0],caseSlug: raw.engine_case_slug });
    requireProof(selected.contentSignature===observed.receipts[index].point_content_signature &&
      delivered.contentSignature===selected.contentSignature, "immutable point delivery differs from terminal evidence");
    if (delivery!==terminal) additionalReports.push(delivery);
    reports.push({ ...terminal,projectionSignature,raw: index===1 ? { ...raw,evidence_payload: payload } : raw,point: selected.point });
  }
  const prepared: PreparedLegacyCheckpointRearm = { history: observed.history,reports,additionalReports,
    deliveryReceipts: observed.receipts,ordinaryArchive: observed.ordinaryArchive,canonicalSetup: observed.canonicalSetup,
    custodyPin: analysisContentHash(json(observed)),originalRawId: observed.raws[0].id,diagnosticRawId: null };
  return { prepared,pin: original.pin };
}

async function recheckPrepared(db: DB, prepared: Awaited<ReturnType<typeof prepare>>) {
  await assertAttemptSourcePins(db,[prepared.pin]);
  for (const r of [...prepared.prepared.reports,...(prepared.prepared.additionalReports ?? [])]) {
    if (r.member) requireProof(await recheckRemoteReportMember(db,r.member), "verified report archive changed before apply");
  }
}

/** Explicit native operator import only. Preview performs no writes. This is
 * one rearm of the SAME exhausted allocation, never another grant or general
 * cancellation retry. Existing claim/admission/settlement paths are untouched.
 *
 * The source and report loaders and authenticated physical checkpoint lease
 * run before admission/row locks. Apply rechecks only DB pins under those locks.
 * A separate append-only operational receipt pins the original allocation;
 * every request field, stop, report, attempt and evidence row is conserved.
 * This preserves security-assumptions.md: the registered upstream identity
 * owns scheduling, closed promises stay closed, and archive custody stays exact.
 */
export async function recoverUnusedProgressiveStartExtension(db: DB,input: UnusedStartExtensionSelection,
  options: { apply?: boolean; manifest?: UnusedStartExtensionManifest; checkpoint?: SavedCheckpointConfirmation;
    archiveReader?: AttemptEvidenceArchiveReader; verifyCheckpoint?: LegacyCheckpointLiveVerifier; signal?: AbortSignal } = {}) {
  const chosen = selection(input), manifest = options.manifest && json(options.manifest), checkpoint = options.checkpoint && json(options.checkpoint);
  if (options.apply) requireProof(manifest && checkpoint, "apply requires a reviewed preview and separate physical checkpoint confirmation");
  if (manifest) {
    const { signature,...unsigned } = manifest;
    requireProof(manifest.kind===KIND && same(manifest.selection,chosen) && SHA.test(manifest.stateSignature) &&
      analysisContentHash(unsigned)===signature, "preview manifest was tampered with");
  }
  const observed = await checkpointRearmTransaction(db,tx => state(tx,chosen,false));
  const stored = exactReplay(chosen,observed,manifest,checkpoint);
  if (!stored) requireProof(observed.scope.unit.state==="gap" && observed.extension.state==="exhausted" &&
    observed.extension.claim_attempt_token===chosen.failedAttemptToken && observed.extension.claimed_at!==null && observed.extension.consumed_at!==null,
  "allocation is not the exact exhausted unused claim");
  const preview = manifestFor(chosen,observed,stored);
  if (manifest) requireProof(same(manifest,preview), "reviewed preview drifted; nothing changed");
  const deadline = AbortSignal.timeout(30_000), signal = options.signal ? AbortSignal.any([options.signal,deadline]) : deadline;
  // Race the whole preparation as well as passing cancellation to the canonical
  // attempt reader. A broken transport cannot hold an operator call forever.
  let abort!: () => void;
  const cancelled = new Promise<never>((_,reject) => { abort=()=>reject(new UnusedStartExtensionRefused("Archive preparation timed out or was cancelled"));
    signal.addEventListener("abort",abort,{once:true}); if(signal.aborted) abort(); });
  let prepared: Awaited<ReturnType<typeof prepare>>;
  try { prepared = await Promise.race([prepare(db,chosen,observed,options.archiveReader,signal),cancelled]); }
  finally { signal.removeEventListener("abort",abort); }
  if (!options.apply) return { outcome: "eligible" as const,manifest: preview,remainingActiveSeconds: observed.remaining,checkpointUsabilityVerified: false as const };
  if (stored) return checkpointRearmTransaction(db,async tx => {
    const current=await state(tx,chosen,true), replay=exactReplay(chosen,current,manifest,checkpoint);
    requireProof(replay,"prior rearm changed during authenticated preparation");
    await recheckPrepared(tx,prepared);
    return { outcome: "already_rearmed" as const,manifest: preview,receipt: replay };
  });
  requireProof(checkpoint?.kind==="operator-verified-local-checkpoint-v1" && checkpoint.operator===chosen.operator &&
    checkpoint.evidenceRef?.trim() && SHA.test(checkpoint.evidenceSha256) && checkpoint.sourceJobId===chosen.sourceJobId &&
    checkpoint.sourceResultAttemptId===chosen.sourceResultAttemptId && checkpoint.sourceEvidenceSignature===chosen.sourceEvidenceSignature &&
    checkpoint.sourceSolverId===chosen.sourceSolverId && checkpoint.engineCaseSlug===observed.extension.source_engine_case_slug &&
    checkpoint.transientSubdir===prepared.prepared.reports[1].raw.evidence_payload.continuation_transient_subdir &&
    Date.parse(checkpoint.checkedAt)>=new Date(observed.history[2].attempt.finished_at).getTime() &&
    Date.parse(checkpoint.checkedAt)<=Date.now() && Date.now()-Date.parse(checkpoint.checkedAt)<=15*60*1000,
  "fresh separate confirmation of this exact physical checkpoint is required");
  // Reuse the existing authenticated challenge/lease verifier, not a saved JSON
  // assertion. Its genuine source/report/archive objects were prepared above.
  const lease = await proveLegacyCheckpointUsable(chosen,prepared.prepared,options.verifyCheckpoint,checkpoint);
  let committed = false;
  try {
    const result = await checkpointRearmTransaction(db,async tx => {
      const current = await state(tx,chosen,true);
      const replay = exactReplay(chosen,current,manifest,checkpoint);
      if (replay) {
        await recheckPrepared(tx,prepared);
        return { outcome: "already_rearmed" as const,manifest: preview,receipt: replay };
      }
      requireProof(same(manifestFor(chosen,current),preview), "preview drifted before apply; nothing changed");
      await recheckPrepared(tx,prepared);
      requireProof(Date.now()-Date.parse(checkpoint.checkedAt)<=15*60*1000,"checkpoint confirmation expired before application");
      lease.assertActive();
      const unsigned = { kind: KIND,manifest: preview,checkpoint,liveProofSha256: analysisContentHash(lease.proof),appliedAt: new Date().toISOString(),
        prior: { extension: { state: current.extension.state,claim_attempt_token: current.extension.claim_attempt_token,
          claimed_at: current.extension.claimed_at,consumed_at: current.extension.consumed_at },
        unit: { state: current.scope.unit.state,retry_after: current.scope.unit.retry_after,error: current.scope.unit.error },
        work: { state: current.scope.work.state,error: current.scope.work.error,completed_at: current.scope.work.completed_at } } };
      const receipt: RearmReceipt = json({ ...unsigned,signature: analysisContentHash(json(unsigned)) });
      requireProof(Buffer.byteLength(JSON.stringify(receipt),"utf8")<=32768, "rearm provenance exceeds its fixed bound");
      const saved = await tx.execute(sql`INSERT INTO progressive_unused_start_extension_receipts
        (unit_id,failed_attempt_token,failed_job_id,receipt)
        VALUES (${chosen.unitId}::uuid,${chosen.failedAttemptToken}::uuid,${chosen.failedJobId}::uuid,${JSON.stringify(receipt)}::jsonb)
        ON CONFLICT (unit_id) DO NOTHING RETURNING unit_id`);
      requireProof(saved.length===1, "append-once recovery provenance already exists");
      await tx.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='pending',claim_attempt_token=NULL,claimed_at=NULL,consumed_at=NULL
        WHERE unit_id=${chosen.unitId}::uuid`);
      await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',retry_after=NULL,error=${KIND+":"+receipt.signature} WHERE id=${chosen.unitId}::uuid`);
      await tx.execute(sql`UPDATE progressive_work SET state='pending',error=NULL,completed_at=NULL WHERE id=${current.scope.work.id}::uuid AND state='gap'`);
      lease.assertActive();
      return { outcome: "rearmed" as const,manifest: preview,receipt,remainingActiveSeconds: current.remaining,authenticatedLiveProof: lease.proof };
    });
    committed = true;
    return result;
  } finally { await lease.release(committed ? "committed" : "refused"); }
}
