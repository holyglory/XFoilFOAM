import { CROSSED_WALL_REASON } from "@aerodb/core/polar-fit";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import {
  AMBIGUOUS_RANS_FORCE_GENERATION_REASON as REASON,
  hasAmbiguousRansForceGeneration,
  POLAR_CLASSIFIER_VERSION,
  PROGRESSIVE_COMPUTE_POLICY,
} from "@aerodb/core";
import { sql } from "drizzle-orm";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { createClient, type DB } from "./client";
import { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } from "./polar-compatibility-cache";
import { precalcCellLockKey } from "./precalc-cell-lock";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { precisePointMatchesSignedSolver } from "./progressive-remote-point-projection";
import { inspectArchivedMomentumMismatch, type ReviewedMomentumAttempt } from "./steady-scheme";
import { inspectArchivedFieldLag, readFieldClocks, type FieldClockMembers } from "./steady-field-endpoint";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";

const KIND = "withdraw-ambiguous-rans-force-generations-v1";
const STALE_PAIR_KIND = "withdraw-stale-selected-ambiguous-rans-v2";
// Complete immutable reducer policies, not instance/attempt identities. The
// pre-5b0fb88d writer omitted exactly four inputs; 5b0fb88d added them with
// the force-generation policy. A different policy/build requires review.
const LEGACY_RANS_INPUT_POLICY = "32c7ed4673e3587aa756b846e7fe4ab8ae5e643223af3bece5dd666d7b55335b";
const CURRENT_RANS_INPUT_POLICY = "de915449a953d7cf5b5eb27c1125992b7c204b00ce0cc9f8bd43ab41368f6c88";
const RANS_INPUT_BUILD = "clean-cycle-v3";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/;
const TERMINAL = ["done", "failed", "cancelled"];
type Row = Record<string, any>;
const json = (value: unknown) => JSON.parse(JSON.stringify(value));
const same = (left: unknown, right: unknown) =>
  canonicalAnalysisJson(json(left)) === canonicalAnalysisJson(json(right));

export class AmbiguousRansForceGenerationRecoveryRefused extends Error {}

function requireMatch(value: unknown, reason: string): asserts value {
  if (!value) throw new AmbiguousRansForceGenerationRecoveryRefused(reason);
}

export interface AmbiguousRansForceGenerationSelection {
  /** HZ is the producing worker's local mirror, not a hub campaign scope. */
  scope: "hub" | "hz";
  /** Separate authority: never inferred when replaying a legacy withdrawal. */
  recovery?: "stale-selected-rans-v2";
  attempts: Array<{
    resultAttemptId: string;
    resultId: string;
    simJobId: string;
    /** Canonical application digest of the ORIGINAL point, including cold rows. */
    evidenceSignature: string;
  }>;
}

export interface AmbiguousRansForceGenerationPlan {
  resultAttemptId: string;
  resultId: string;
  simJobId: string;
  scheme?: NonNullable<Awaited<ReturnType<typeof inspectArchivedMomentumMismatch>>>;
  endpoint?: Awaited<ReturnType<typeof inspectArchivedFieldLag>>;
  classificationBefore: string | null;
  rejectAttempt: boolean;
  currentResultAttemptId: string | null;
  clearCurrentPointer: boolean;
  /** Omitted for legacy/no-projection plans; immutable history is never removed. */
  clearCurrentProjection?: {
    resultInterpretationId: string;
    canonicalSelectionId: string;
  };
  /** Verified historical acceptance; classificationBefore remains truthful. */
  historicalAcceptance?: {
    resultInterpretationId: string;
    canonicalSelectionId: string;
    inputEvidenceSignature: string;
    lineageSignature: string;
  };
  rejectResultProjection: boolean;
  progressiveFits: Array<{
    predictionId: string;
    modelId: string | null;
    fallbackModelId: string | null;
    sourceVersion: number;
    via: "classification-trigger" | "model-contributor";
  }>;
  retirePolarFitIds: string[];
  retireCompatibilityFitIds: string[];
  gapUnitId: string | null;
  gapWorkId: string | null;
  attentionGenerationId: string | null;
  attentionCampaignId: string | null;
  unitRepair: string;
  /** Pins the attempt, compact representation and producer independently of derived state. */
  sourceSignature: string;
}

export interface AmbiguousRansForceGenerationManifest {
  kind: typeof KIND | typeof STALE_PAIR_KIND;
  selection: AmbiguousRansForceGenerationSelection;
  plan: AmbiguousRansForceGenerationPlan[];
  stateSignature: string;
  signature: string;
}

// The reviewed list is authoritative. Never discover candidates by result,
// adjacent angle, solver generation or by the presence of a fallback flag.
export type SchemeReview = {
  campaignId: string;
  epochId: string;
  generationId: string;
  planRevisionId: string;
  attempts: ReviewedMomentumAttempt[];
};
export const SCHEME_WITHDRAWAL = "withdraw-verified-steady-momentum-mismatches-v1" as const;
export type SchemeWithdrawalManifest = Omit<AmbiguousRansForceGenerationManifest, "kind" | "selection"> & {
  kind: typeof SCHEME_WITHDRAWAL;
  selection: SchemeReview;
};
const REUSED_SCHEME_WITHDRAWAL = "withdraw-verified-reused-steady-momentum-v1";
export type ReusedSchemeReview = SchemeReview & {
  reuse: {
    successorUnitId: string;
    sourceAttemptToken: string;
    sourceGenerationId: string;
    sourceExecutionRecipeId: string;
    targetId: string;
    aoaDeg: number;
    archiveSha256: string;
    archiveBytes: number;
    generation: string;
    crc32c: string;
  };
};
type ReusedSchemeManifest = Omit<SchemeWithdrawalManifest, "kind" | "selection"> & {
  kind: typeof REUSED_SCHEME_WITHDRAWAL;
  selection: ReusedSchemeReview;
};
const FIELD_WITHDRAWAL = "withdraw-verified-steady-field-lags-v1" as const;
type FieldWithdrawalManifest = Omit<SchemeWithdrawalManifest, "kind"> & { kind: typeof FIELD_WITHDRAWAL };
type FieldClocks = Map<string, ReturnType<typeof readFieldClocks>>;

export function checkedMomentumScope(input: SchemeReview) {
  requireMatch(input && Object.keys(input).sort().join(",") === "attempts,campaignId,epochId,generationId,planRevisionId" &&
    [input.campaignId, input.epochId, input.generationId, input.planRevisionId].every(value => typeof value === "string" && UUID.test(value))
    && Array.isArray(input.attempts) && input.attempts.length > 0 && input.attempts.length <= 16,
    "Provide 1–16 distinct exact attempts in one reviewed campaign, epoch, generation and plan");
  for (const entry of input.attempts) {
    requireMatch(entry && Object.keys(entry).sort().join(",") ===
      "archiveId,blobId,dictionaryId,dictionarySha256,evidenceSignature,resultAttemptId,resultId,simJobId,unitId" &&
      [entry.resultAttemptId, entry.resultId, entry.simJobId, entry.unitId, entry.archiveId, entry.blobId, entry.dictionaryId].every(
        value => typeof value === "string" && UUID.test(value)) &&
      [entry.dictionarySha256, entry.evidenceSignature].every(value => typeof value === "string" && SHA.test(value)),
      "Every reviewed attempt requires exact producer, receipt, archive and physical dictionary identities");
  }
  for (const key of ["resultAttemptId", "resultId", "unitId"] as const) {
    requireMatch(new Set(input.attempts.map(row => row[key])).size === input.attempts.length,
      "Only one exact attempt per result and unit may be reviewed together");
  }
  return { ...input, attempts: input.attempts.map(row => ({ ...row })).sort((a, b) => a.resultAttemptId.localeCompare(b.resultAttemptId)) };
}

function select(input: AmbiguousRansForceGenerationSelection) {
  requireMatch(input && (Object.keys(input).sort().join(",") === "attempts,scope" ||
    Object.keys(input).sort().join(",") === "attempts,recovery,scope" &&
      input.recovery === "stale-selected-rans-v2" && input.scope === "hub") &&
    ["hub", "hz"].includes(input.scope) && Array.isArray(input.attempts) &&
    input.attempts.length > 0 && input.attempts.length <= 128,
  "Select one hub or HZ scope and 1–128 explicitly reviewed attempts");
  for (const item of input.attempts) {
    requireMatch(item && Object.keys(item).sort().join(",") ===
      "evidenceSignature,resultAttemptId,resultId,simJobId" &&
      [item.resultAttemptId, item.resultId, item.simJobId].every(id => typeof id === "string" && UUID.test(id)) &&
      typeof item.evidenceSignature === "string" && SHA.test(item.evidenceSignature),
    "Every attempt requires exact attempt/result/job IDs and its original evidence signature");
  }
  requireMatch(new Set(input.attempts.map(item => item.resultAttemptId)).size === input.attempts.length,
    "Duplicate reviewed attempt");
  return { scope: input.scope, ...(input.recovery ? { recovery: input.recovery } : {}),
    attempts: input.attempts.map(item => ({ ...item }))
    .sort((a, b) => a.resultAttemptId.localeCompare(b.resultAttemptId)) };
}

function needsRejection(classification: Row | null | undefined, reason: string) {
  return classification?.state !== "rejected" || !classification.reasons?.includes(reason);
}

/** Membership alone is not contribution: a corrected refit retains excluded
 * source membership for replay. Do not repeatedly invalidate that safe model. */
function usesWithdrawnSource(model: Row, attemptId: string, reason: string, jointlyWithdrawn = false) {
  // A joint wall + order exclusion can already be reflected in the current
  // fit. It has exactly one empty observation and no history or contribution.
  if (jointlyWithdrawn) {
    const direct = model.request?.observations?.filter((item: Row) => item.attempt_id === attemptId);
    if (direct?.length === 1 && direct[0].exclusion_reason === CROSSED_WALL_REASON &&
      direct[0].eligible === false && direct[0].coefficients === null && direct[0].standard_error === null &&
      Array.isArray(model.request?.histories) && !model.request.histories.some((h: Row) => h.observation?.attempt_id === attemptId) &&
      Array.isArray(model.response?.estimate?.contributors) &&
      !model.response.estimate.contributors.some((c: Row) => c.attempt_id === attemptId)) return false;
  }
  const observations = [
    ...(Array.isArray(model.request?.observations) ? model.request.observations : []),
    ...(Array.isArray(model.request?.histories) ? model.request.histories.map((h: Row) => h.observation) : []),
  ].filter((value): value is Row => Boolean(value && typeof value === "object" && value.attempt_id === attemptId));
  return model.response?.estimate?.contributors?.some((value: Row) => value.attempt_id === attemptId) === true ||
    observations.length === 0 || observations.some(value => value.eligible !== false || value.exclusion_reason !== reason);
}

/** Verify the historical engine-reported RANS input contract independently of
 * mutable job/classification state. A compact source is usable only when its
 * retained inputs reproduce the ORIGINAL immutable interpretation signature.
 * This proves former selection, never present scientific eligibility. */
export async function verifyStaleSelectedRansAcceptance(
  db: DB, raw: Row,
  pair: { resultInterpretationId: string; canonicalSelectionId: string },
  lock: boolean,
) {
  const [lineage] = await db.execute<Row>(sql`SELECT to_jsonb(interpretation) AS interpretation,
    to_jsonb(selection) AS selection,to_jsonb(reducer) AS reducer,
    NOT EXISTS (SELECT FROM result_canonical_selections newer WHERE newer.result_id=selection.result_id
      AND (newer."createdAt",newer.id)>(selection."createdAt",selection.id)) AS latest_selection,
    EXISTS (SELECT FROM result_classifications quality WHERE quality.result_attempt_id=interpretation.result_attempt_id
      AND quality.state='rejected' AND selection."createdAt"<=quality."updatedAt") AS precedes_rejection
    FROM result_interpretations interpretation JOIN result_canonical_selections selection
      ON selection.result_interpretation_id=interpretation.id AND selection.result_id=interpretation.result_id
      AND selection.result_attempt_id=interpretation.result_attempt_id
    JOIN result_reducer_versions reducer ON reducer.id=interpretation.reducer_version_id
    WHERE interpretation.id=${pair.resultInterpretationId}::uuid AND selection.id=${pair.canonicalSelectionId}::uuid
      AND interpretation.result_id=${raw.result_id}::uuid AND interpretation.result_attempt_id=${raw.id}::uuid
    ${lock ? sql`FOR SHARE OF interpretation,selection,reducer` : sql``}`);
  const point = raw.evidence_payload;
  requireMatch(point && typeof point === "object" && !Array.isArray(point) &&
    (point.evidence_artifacts === undefined || Array.isArray(point.evidence_artifacts)), `${raw.id}: original RANS inputs are unavailable`);
  const reducer = lineage?.reducer;
  requireMatch(reducer && reducer.reducer_key === "airfoilfoam" &&
    reducer.reducer_version === "result-interpretation-v1" && reducer.source === "application" &&
    reducer.build_id === RANS_INPUT_BUILD &&
    [LEGACY_RANS_INPUT_POLICY, CURRENT_RANS_INPUT_POLICY].includes(reducer.policy_sha256) &&
    analysisContentHash(reducer.policy) === reducer.policy_sha256,
  `${raw.id}: previously accepted RANS selection or exact verified input lineage is missing`);
  // Select exactly the authenticated writer's input contract before hashing.
  // Never retry with the older fields when a current signature has drifted.
  // This is distinct from the original whole-point/source digest checked by
  // both callers, including after verified history shortening.
  const inputSignature = analysisContentHash(json({
    ...(reducer.policy_sha256 === CURRENT_RANS_INPUT_POLICY ? {
      fidelity: "rans", unsteady: point.unsteady ?? null,
      firstOrderFallback: point.first_order_fallback ?? null, iterations: point.iterations ?? null,
    } : {}),
    forceHistory: point.force_history ?? null, frameTrack: point.frame_track ?? null,
    cycleCertificate: point.urans_cycle_certificate ?? null,
    noSheddingCertificatePresent: Object.hasOwn(point, "no_shedding_certificate"),
    noSheddingCertificate: point.no_shedding_certificate ?? null,
    ransHoldCertificatePresent: Object.hasOwn(point, "rans_hold_certificate"),
    ransHoldCertificate: point.rans_hold_certificate ?? null,
    evidenceArtifacts: (point.evidence_artifacts ?? []).map((artifact: Row) => ({
      kind: artifact.kind, path: artifact.path, sha256: artifact.sha256, byteSize: artifact.byte_size,
    })),
  }));
  requireMatch(lineage && lineage.latest_selection && lineage.precedes_rejection && lineage.interpretation.state === "accepted" &&
    lineage.interpretation.source === "engine_reported" && lineage.interpretation.regime === "rans_hold" &&
    lineage.interpretation.source_archive_id === null && lineage.interpretation.input_evidence_signature === inputSignature &&
    ["cl", "cd", "cm"].every(key => Number.isFinite(raw[key]) && raw[key] === point[key] && raw[key] === lineage.interpretation[key]) &&
    lineage.selection.selection_namespace === "engine-proven-steady-v1" && lineage.selection.backfill_run_id === null &&
    new Date(lineage.interpretation.createdAt).getTime() <= new Date(lineage.selection.createdAt).getTime(),
  `${raw.id}: previously accepted RANS selection or exact verified input lineage is missing`);
  return { resultInterpretationId: pair.resultInterpretationId, canonicalSelectionId: pair.canonicalSelectionId,
    inputEvidenceSignature: inputSignature, lineageSignature: analysisContentHash(json(lineage)) };
}

/** Production custody for an independently reviewed hub attempt, without granting a retry. */
export function reviewedHubProducer(db: DB, raw: Row, lock: boolean) {
  return producer(db, { scope: "hub" }, { ...raw, reviewed_job: raw.sim_job_id }, lock);
}

async function producer(db: DB, chosen: Pick<AmbiguousRansForceGenerationSelection, "scope">, raw: Row, lock: boolean) {
  const [job] = await db.execute<Row>(sql`SELECT id,engine_job_id,campaign_id,airfoil_id,bc_ids,
    simulation_preset_revision_id,status,engine_state,"ingestedAt",ingest_lease_token,ingest_lease_expires_at,request_payload
    FROM sim_jobs WHERE id=${raw.reviewed_job}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  requireMatch(job && job.id === raw.reviewed_job && job.engine_job_id === job.id &&
    raw.engine_job_id === job.id && raw.airfoil_id === job.airfoil_id &&
    raw.simulation_preset_revision_id === job.simulation_preset_revision_id &&
    job.bc_ids?.includes(raw.bc_id) && TERMINAL.includes(job.status) &&
    ["done", "completed", "failed", "cancelled"].includes(job.engine_state) &&
    job.ingestedAt !== null && job.ingest_lease_token === null &&
    (job.ingest_lease_expires_at === null || new Date(job.ingest_lease_expires_at).getTime() <= Date.now()),
  `${raw.id}: producing job is not an exact terminal ingested owner without reservations`);
  const payload = job.request_payload;
  let owner: unknown;
  let stop: Row;
  let scope: ReturnType<typeof validateProgressiveExecutionScope>;
  if (chosen.scope === "hub") {
    assertProgressiveExecutionIdentity(job.id, job.engine_job_id, payload);
    scope = validateProgressiveExecutionScope(payload.engineRequest as PolarRequest, payload.progressive);
    const [fence] = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${job.id}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
    requireMatch(fence && fence.engine_job_id === job.id && fence.epoch_id === scope.epochId &&
      analysisContentHash(fence.proof) === fence.proof_signature, `${raw.id}: exact execution stop proof is missing or changed`);
    validateProgressiveExecutionStopProof(fence.proof);
    requireMatch(fence.proof.job_id === job.id, `${raw.id}: stop proof belongs to another execution`);
    stop = fence;
    const [dispatch] = await db.execute<Row>(sql`SELECT sim_job_id,solver_id,promise_id,content_signature,envelope
      FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid ${lock ? sql`FOR SHARE` : sql``}`);
    if (dispatch) {
      const [registered] = await db.execute<Row>(sql`SELECT solver.id,promise.registered_solver_id
        FROM registered_remote_solvers solver JOIN sync_sweep_promises promise ON promise.id=${dispatch.promise_id}::uuid
        WHERE solver.id=${dispatch.solver_id}::uuid ${lock ? sql`FOR SHARE OF solver,promise` : sql``}`);
      requireMatch(registered?.registered_solver_id === dispatch.solver_id,
        `${raw.id}: dispatch has no exact registered promise owner`);
      const sealed = verifyProgressiveRemoteExecution(dispatch.envelope, {
        executionId: job.id, solverId: dispatch.solver_id, promiseId: dispatch.promise_id,
        contentSignature: dispatch.content_signature,
      });
      requireMatch(same(sealed.scope, scope) && same(sealed.request, payload.engineRequest),
        `${raw.id}: registered dispatch changed the producing scope`);
      owner = dispatch;
    } else {
      requireMatch(!payload.remoteProgressiveExecution && payload.remoteSolver !== true,
        `${raw.id}: hub execution has unknown remote ownership`);
      owner = { local: true };
    }
  } else {
    const [mirror] = await db.execute<Row>(sql`SELECT cfg.instance_id,worker.id AS solver_id,worker.revoked_at,
      promise.id AS promise_id,promise.status AS promise_status,intent.assignment_signature,intent.authorization
      FROM sync_api_settings cfg
      JOIN registered_remote_solvers worker ON worker.id=cfg.remote_solver_registered_id
        AND worker.instance_id=cfg.instance_id::text AND worker.revoked_at IS NULL
      JOIN sync_sweep_promises promise ON promise.id::text=${payload?.syncPromiseId ?? ""}
        AND promise.registered_solver_id=worker.id AND promise.source_base_url=cfg.upstream_base_url
        AND promise.airfoil_id=${raw.airfoil_id}::uuid
        AND promise.simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid
      JOIN progressive_worker_submission_intents intent ON intent.sim_job_id=${job.id}::uuid
      WHERE cfg.id=1 AND cfg.upstream_base_url=${payload?.upstreamBaseUrl ?? ""}
      ${lock ? sql`FOR SHARE OF cfg,worker,promise,intent` : sql``}`);
    requireMatch(mirror && payload.remoteSolver === true && job.campaign_id === null &&
      mirror.authorization?.kind === "authorized" && mirror.authorization.executionId === job.id &&
      mirror.authorization.contentSignature === mirror.assignment_signature &&
      ["fulfilled", "cancelled", "expired"].includes(mirror.promise_status),
    `${raw.id}: HZ mirror lacks its exact registered, authorized, closed owner`);
    const sealed = verifyProgressiveRemoteExecution(payload.remoteProgressiveExecution, {
      executionId: job.id, solverId: mirror.solver_id, promiseId: mirror.promise_id,
      contentSignature: mirror.assignment_signature,
    });
    requireMatch(same(sealed.request, payload.engineRequest), `${raw.id}: HZ request differs from its signed assignment`);
    scope = sealed.scope;
    const [fence] = await db.execute<Row>(sql`SELECT sequence,content_signature,assignment_signature,report->'stopProof' AS proof
      FROM progressive_worker_reports WHERE sim_job_id=${job.id}::uuid AND stopped_engine_job_id=${job.id}
        AND acknowledged_at IS NOT NULL AND assignment_signature=${mirror.assignment_signature}
      ORDER BY sequence DESC LIMIT 1 ${lock ? sql`FOR SHARE` : sql``}`);
    requireMatch(fence, `${raw.id}: HZ execution has no acknowledged physical stop`);
    validateProgressiveExecutionStopProof(fence.proof);
    requireMatch(fence.proof.job_id === job.id, `${raw.id}: HZ stop belongs to another execution`);
    const associations = await db.execute<Row>(sql`SELECT association.*,report.content_signature,hub.receipt
      FROM progressive_worker_evidence_attempts association
      JOIN progressive_worker_reports report ON report.sim_job_id=association.sim_job_id
        AND report.sequence=association.sequence AND report.assignment_signature=${mirror.assignment_signature}
        AND report.acknowledged_at IS NOT NULL
      LEFT JOIN progressive_worker_hub_receipts hub ON hub.sim_job_id=association.sim_job_id
        AND hub.point_content_signature=association.point_content_signature AND hub.result_attempt_id=association.result_attempt_id
      WHERE association.sim_job_id=${job.id}::uuid AND association.result_attempt_id=${raw.id}::uuid
      ORDER BY association.sequence LIMIT 129`);
    requireMatch(associations.length > 0 && associations.length <= 128,
      `${raw.id}: HZ attempt has no bounded acknowledged source association`);
    stop = fence;
    owner = { mirror, associations };
  }
  requireMatch(scope.executionId === job.id && [2, 3].includes(scope.stage) &&
    scope.units.some(unit => unit.alpha === raw.aoa_deg), `${raw.id}: source is not exact progressive CFD work`);
  const [safety] = await db.execute<Row>(sql`SELECT
    NOT EXISTS (SELECT FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
      AND (child.parent_job_id=${job.id}::uuid OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${job.id}))
    AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims claim WHERE claim.sim_job_id=${job.id}::uuid)
    AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivery WHERE delivery.sim_job_id=${job.id}::uuid AND delivery.state='pushing')
    AS safe`);
  // A known terminal source can still contaminate a fit while a later job or
  // transfer is active. Contain its science without changing that ownership;
  // defer the optional unit repair until the separate reservation is settled.
  return { job, owner, stop, scope, repairSafe: safety?.safe === true };
}

// A publisher can already have computed a fit before we clear the selected
// cell. Take the same locks as precise reuse, before any result row locks.
async function fenceReusedCell(tx: DB, selection: ReusedSchemeReview) {
  const { resultId } = selection.attempts[0];
  const [cell] = await tx.execute<{ airfoil: string; revision: string }>(sql`SELECT airfoil_id AS airfoil,
    simulation_preset_revision_id AS revision FROM results WHERE id=${resultId}::uuid AND aoa_deg=${selection.reuse.aoaDeg}`);
  const method = cell && await resolveRevisionMethodCompatibilityHash(tx, cell.revision);
  requireMatch(method, "Reused result or numerical method changed");
  for (const key of [precalcCellLockKey({ airfoilId: cell.airfoil, revisionId: cell.revision, aoaDeg: selection.reuse.aoaDeg }),
    `polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${cell.airfoil}:${method}`,
    `polar-revision:${cell.airfoil}:${cell.revision}`, `result-evidence:${resultId}`, `result-review-verdict:${resultId}`]) {
    const [held] = await tx.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${key},0)) AS ok`);
    requireMatch(held?.ok === true, "Reused result, review or fit is busy");
  }
}

// Do not look for a replacement by angle or by campaign. Validate the one
// existing edge in both directions, including the recipe and physical target.
async function reviewedReuse(db: DB, selection: ReusedSchemeReview, raw: Row, receipt: Row,
  source: Awaited<ReturnType<typeof producer>>, order: NonNullable<AmbiguousRansForceGenerationPlan["scheme"]>,
  lock: boolean) {
  const { reuse } = selection;
  const { unit, work, attempt, generation, campaign, evidence } = receipt;
  requireMatch(campaign.status === "paused" && generation.status === "active",
    "A current active generation of a paused campaign is required");
  requireMatch(generation.id === reuse.sourceGenerationId && unit.id === reuse.successorUnitId &&
    work.target_id === reuse.targetId && work.stage === 3 && unit.purpose === "precise" &&
    unit.aoa_deg === reuse.aoaDeg && unit.retry_after === null && attempt.token === reuse.sourceAttemptToken &&
    attempt.execution_recipe_id === reuse.sourceExecutionRecipeId && receipt.only_accepted_receipt &&
    source.scope.units.some(u => u.unitId === unit.id && u.token === attempt.token && u.alpha === reuse.aoaDeg) &&
    source.stop.proof.ownership_basis !== "never_started_cancellation_fence",
  "Reused completion has a different precise scope or execution owner");
  requireMatch(raw.status === "done" && raw.source === "solved" && raw.valid_for_polar === true &&
    raw.converged === true && raw.stalled === false && raw.error === null &&
    raw.first_order_fallback === false && !order.declared && order.family === "simpleFoam",
  "Require a solved simpleFoam point with an undisclosed order mismatch");
  requireMatch(order.archiveSha256 === reuse.archiveSha256 && order.archiveBytes === reuse.archiveBytes &&
    order.generation === reuse.generation && order.crc32c === reuse.crc32c,
  "Reused archive generation or content changed");
  const edges = await db.execute<Row>(sql`SELECT * FROM progressive_cfd_evidence_reuses
    WHERE successor_unit_id=${unit.id}::uuid OR source_attempt_token=${attempt.token}::uuid
      OR source_result_attempt_id=${raw.id}::uuid LIMIT 2 ${lock ? sql`FOR SHARE` : sql``}`);
  const [edge] = edges;
  requireMatch(edges.length === 1 && edge.successor_unit_id === unit.id && edge.source_attempt_token === attempt.token &&
    edge.source_result_attempt_id === raw.id && edge.source_evidence_signature === evidence.evidence_signature &&
    edge.source_generation_id === generation.id && edge.source_execution_recipe_id === attempt.execution_recipe_id,
  "Missing, conflicting or shared reuse receipt");
  const [binding] = await db.execute<Row>(sql`SELECT target.physical, recipe.source_revision_id, recipe.recipe, revision.snapshot
    FROM progressive_generation_targets scope
    JOIN polar_analysis_targets target ON target.id=scope.target_id AND target.airfoil_id=${raw.airfoil_id}::uuid
    JOIN progressive_cfd_execution_recipes recipe ON recipe.id=${attempt.execution_recipe_id}
      AND recipe.source_revision_id=scope.revision_id AND recipe.execution_revision_id=${raw.simulation_preset_revision_id}::uuid
    JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
    WHERE scope.generation_id=${generation.id}::uuid AND scope.target_id=${work.target_id} AND ${unit.aoa_deg}=ANY(scope.angles)
      AND EXISTS (SELECT FROM progressive_scope_requests request WHERE request.campaign_id=${campaign.id}::uuid
        AND request.error IS NULL AND request.requested_version=request.processed_version AND request.generation_id=scope.generation_id)
      AND NOT EXISTS (SELECT FROM registered_short_work_only_windows WHERE ended_at IS NULL)
      AND NOT EXISTS (SELECT FROM progressive_generation_cohort_targets t JOIN progressive_generation_cohorts c
        USING(generation_id,cohort) WHERE t.generation_id=scope.generation_id AND t.target_id=scope.target_id AND c.status<>'active')
      AND NOT EXISTS (SELECT FROM result_wall_withdrawals WHERE result_attempt_id=${raw.id}::uuid)
    ${lock ? sql`FOR SHARE OF scope,target,recipe,revision` : sql``}`);
  requireMatch(binding, "Reused credit has a stale scope, outstanding pilot or conflicting hold");
  requireMatch(analysisContentHash(binding.physical) === work.target_id && same(binding.recipe, unit.recipe) &&
    analysisContentHash({ sourceRevisionId: binding.source_revision_id, recipe: unit.recipe }) === edge.source_execution_recipe_id &&
    precisePointMatchesSignedSolver("rans", binding.snapshot, unit.recipe, source.job.request_payload.engineRequest),
  "Physical target or precise execution recipe changed");
  return edge;
}

async function inspect(db: DB, chosen: AmbiguousRansForceGenerationSelection, lock: boolean,
  reviewed?: AmbiguousRansForceGenerationManifest, pendingCallbackRepairId?: string, scheme?: SchemeReview | ReusedSchemeReview,
  clocks?: FieldClocks) {
  const reused = scheme && "reuse" in scheme ? scheme : undefined;
  const staleRecovery = chosen.recovery === "stale-selected-rans-v2";
  const plans: AmbiguousRansForceGenerationPlan[] = [];
  const pins: unknown[] = [];
  const sources: Array<{ raw: Row; receipt: Row | undefined; source: Awaited<ReturnType<typeof producer>>;
    history: Row[]; classifications: Row[] }> = [];
  for (const expected of chosen.attempts) {
    const [raw] = await db.execute<Row>(sql`SELECT a.*,${attemptDigestColumns(sql`a`, true)},
      to_jsonb(cell) AS cell,archive.sim_job_id AS original_job,
      CASE WHEN a.evidence_archive_id IS NOT NULL THEN EXISTS (
        SELECT FROM attempt_evidence_history_projections projection
        WHERE projection.result_attempt_id=a.id AND projection.archive_id=a.evidence_archive_id
          AND projection.projection->>'compactSha256'=encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex')
      ) ELSE true END AS compact_verified
      FROM result_attempts a JOIN results cell ON cell.id=a.result_id
      LEFT JOIN attempt_evidence_archives archive ON archive.id=a.evidence_archive_id AND archive.result_attempt_id=a.id
      WHERE a.id=${expected.resultAttemptId}::uuid AND octet_length(a.evidence_payload::text)<=2097152
      ${lock ? sql`FOR UPDATE OF a,cell` : sql``}`);
    // The shared scientific digest helper intentionally admits a narrower
    // verifier set than the HZ storage readers. A standalone worker source may
    // instead carry one of those existing, sealed worker-consumer receipts.
    if (chosen.scope === "hz" && raw?.evidence_archive_id && !raw.archived_application_sha256) {
      const [sealed] = await db.execute<Row>(sql`SELECT event.verification#>>'{dependencies,applicationSha256}' AS digest
        FROM attempt_evidence_storage_events event JOIN attempt_evidence_archives archive
          ON archive.id=event.archive_id AND archive.result_attempt_id=event.result_attempt_id
        JOIN attempt_evidence_history_projections projection ON projection.archive_id=archive.id
          AND projection.result_attempt_id=archive.result_attempt_id
        WHERE event.id=${raw.evidence_storage_event_id}::uuid AND event.archive_id=${raw.evidence_archive_id}::uuid
          AND event.result_attempt_id=${raw.id}::uuid AND event.completed AND event.action='shorten'
          AND archive.result_id=${expected.resultId}::uuid AND archive.sim_job_id=${expected.simJobId}::uuid
          AND event.verification#>>'{dependencies,verifier}' IN ('server-consumers/hz-worker-steady-rans-v1',
            'server-consumers/hz-retained-original-v2','server-consumers/hz-settled-receipt-v3')
          AND event.verification#>>'{dependencies,sourceSha256}'=archive.source_sha256
          AND projection.projection->>'sourceSha256'=archive.source_sha256
          AND (projection.projection->>'sourceByteSize')::bigint=archive.source_byte_size`);
      raw.archived_application_sha256 = sealed?.digest ?? null;
    }
    requireMatch(raw && raw.result_id === expected.resultId &&
      (raw.sim_job_id ?? raw.original_job) === expected.simJobId &&
      raw.cell.airfoil_id === raw.airfoil_id && raw.cell.simulation_preset_revision_id === raw.simulation_preset_revision_id &&
      raw.cell.aoa_deg === raw.aoa_deg && raw.regime === "rans" && raw.unsteady === false &&
      ["done", "failed"].includes(raw.status) &&
      [undefined, null, "rans"].includes(raw.evidence_payload?.fidelity) && raw.evidence_payload?.unsteady !== true &&
      matchesOriginalAttemptDigest(raw, expected.evidenceSignature) && raw.compact_verified === true,
    `${expected.resultAttemptId}: exact steady RANS owner or original evidence changed`);
    const pin = scheme?.attempts.find(row => row.resultAttemptId === raw.id);
    const order = pin && !clocks ? await inspectArchivedMomentumMismatch(db, pin, lock) : null;
    if (clocks) {
      requireMatch(pin && clocks.has(raw.id) && !hasAmbiguousRansForceGeneration(raw.evidence_payload),
        `${raw.id}: field witness missing or independent force ambiguity`);
    } else if (scheme) {
      requireMatch(order && !hasAmbiguousRansForceGeneration(raw.evidence_payload),
        `${raw.id}: exact requested-order mismatch is unproved or has independent force ambiguity`);
    } else {
      requireMatch(hasAmbiguousRansForceGeneration(raw.evidence_payload),
        `${raw.id}: newest force segment is valid, resolved, or has no machine-proven ambiguity`);
    }
    raw.reviewed_job = expected.simJobId;
    const source = await producer(db, chosen, raw, lock);
    const endpoint = clocks && pin ? await inspectArchivedFieldLag(db, pin, raw,
      source.job.request_payload.engineRequest, clocks.get(raw.id)!, lock) : null;
    const reason = endpoint?.reason ?? order?.reason ?? REASON;
    const classifications = await db.execute<Row>(sql`SELECT * FROM result_classifications
      WHERE result_attempt_id=${raw.id}::uuid OR result_id=${raw.result_id}::uuid ORDER BY id
      ${lock ? sql`FOR UPDATE` : sql``}`);
    const classification = classifications.find(row => row.result_attempt_id === raw.id);
    requireMatch(!classification || classification.airfoil_id === raw.airfoil_id &&
      classification.simulation_preset_revision_id === raw.simulation_preset_revision_id && classification.aoa_deg === raw.aoa_deg,
    `${raw.id}: classification belongs to another physical cell`);
    requireMatch(!classification?.result_id || raw.cell.current_result_attempt_id === null || raw.cell.current_result_attempt_id === raw.id,
      `${raw.id}: combined legacy classification also owns a newer result projection; separate that ownership first`);
    const [receipt] = await db.execute<Row>(sql`SELECT to_jsonb(evidence) AS evidence,to_jsonb(attempt) AS attempt,
      to_jsonb(unit) AS unit,to_jsonb(work) AS work,to_jsonb(generation) AS generation,to_jsonb(campaign) AS campaign,
      epoch.current AS current_epoch,
      NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
        AND (newer.started_at,newer.token)>(attempt.started_at,attempt.token)) AS latest,
      NOT EXISTS (SELECT FROM progressive_cfd_evidence other JOIN result_classifications quality
        ON quality.result_attempt_id=other.result_attempt_id AND quality.state='accepted'
        WHERE other.attempt_token=attempt.token AND other.result_attempt_id<>evidence.result_attempt_id) AS only_accepted_receipt
      FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id
      WHERE evidence.result_attempt_id=${raw.id}::uuid
      ${lock ? sql`FOR UPDATE OF attempt,unit,work,generation,campaign ${reused ? sql`FOR SHARE OF evidence` : sql``}` : sql``}`);
    requireMatch(chosen.scope === "hub" ? receipt && receipt.evidence.evidence_signature === expected.evidenceSignature &&
      receipt.attempt.sim_job_id === expected.simJobId && receipt.unit.aoa_deg === raw.aoa_deg && receipt.work.stage === source.scope.stage &&
      receipt.generation.id === source.scope.generationId && receipt.generation.epoch_id === source.scope.epochId &&
      receipt.generation.campaign_id === source.job.campaign_id && receipt.work.target_id === source.scope.targetId &&
      receipt.attempt.execution_recipe_id === source.scope.recipeId &&
      source.scope.units.some(unit => unit.unitId === receipt.unit.id && unit.token === receipt.attempt.token)
      : !receipt, `${raw.id}: hub receipt or standalone mirror ownership is missing or inconsistent`);
    if (scheme) {
      requireMatch(receipt && receipt.current_epoch && receipt.generation.id === scheme.generationId &&
        receipt.generation.epoch_id === scheme.epochId && receipt.generation.campaign_id === scheme.campaignId &&
        receipt.generation.plan_revision_id === scheme.planRevisionId && receipt.campaign.current_plan_revision_id === scheme.planRevisionId &&
        receipt.generation.benchmark_only === false && receipt.generation.retained_benchmark_campaign_id == null &&
        ["active", "attention", "complete"].includes(receipt.generation.status) &&
        ["active", "paused", "attention", "completed"].includes(receipt.campaign.status) &&
        source.repairSafe && receipt.unit.id === pin?.unitId && receipt.attempt.finished_at !== null &&
        receipt.attempt.outcome !== "running" &&
        [receipt.unit, receipt.work].every(row => row.lease_token === null && row.lease_owner === null && row.lease_until === null),
      `${raw.id}: historical repair requires the reviewed current plan and closed, unleased receipt`);
    }
    if (endpoint) requireMatch(receipt?.work.stage === 3 && receipt.unit.purpose === "precise" &&
      (classification?.state === "accepted" || !needsRejection(classification, reason)),
    `${raw.id}: field repair requires an accepted or already withdrawn precise receipt`);
    const edge = reused && await reviewedReuse(db, reused, raw, receipt!, source, order!, lock);
    if (scheme && !clocks && !reused) {
      const conflict = await db.execute(sql`SELECT FROM progressive_cfd_evidence_reuses
        WHERE successor_unit_id=${receipt!.unit.id}::uuid OR source_attempt_token=${receipt!.attempt.token}::uuid
           OR source_result_attempt_id=${raw.id}::uuid LIMIT 1`);
      requireMatch(!conflict.length, "A reuse receipt requires independent review");
    }
    const rejectAttempt = needsRejection(classification, reason);
    const clearCurrentPointer = raw.cell.current_result_attempt_id === raw.id;
    let currentProjection: Row | undefined;
    // V1 needs the current raw pointer. V2 separately verifies the exact
    // historical accepted pair; neither path may adopt somebody else's pair.
    if ((clearCurrentPointer || staleRecovery) && (raw.cell.current_result_interpretation_id !== null ||
      raw.cell.current_canonical_selection_id !== null)) {
      requireMatch(raw.cell.current_result_interpretation_id && raw.cell.current_canonical_selection_id,
        `${raw.id}: current interpretation and selection must be an exact pair`);
      [currentProjection] = await db.execute<Row>(sql`SELECT to_jsonb(interpretation) AS interpretation,
        to_jsonb(selection) AS selection
        FROM result_interpretations interpretation JOIN result_canonical_selections selection
          ON selection.result_interpretation_id=interpretation.id AND selection.result_id=interpretation.result_id
          AND selection.result_attempt_id=interpretation.result_attempt_id
        WHERE interpretation.id=${raw.cell.current_result_interpretation_id}::uuid
          AND selection.id=${raw.cell.current_canonical_selection_id}::uuid
          AND interpretation.result_id=${raw.result_id}::uuid AND interpretation.result_attempt_id=${raw.id}::uuid
        ${lock ? sql`FOR SHARE OF interpretation,selection` : sql``}`);
      requireMatch(currentProjection, `${raw.id}: current interpretation/selection pair does not own the withdrawn attempt`);
    }
    let historicalAcceptance: AmbiguousRansForceGenerationPlan["historicalAcceptance"];
    let history: Row[] = [];
    const stalePair = staleRecovery && Boolean(currentProjection);
    if (staleRecovery) {
      const previous = reviewed?.plan.find(plan => plan.resultAttemptId === raw.id)?.historicalAcceptance;
      const pair = currentProjection ? { resultInterpretationId: currentProjection.interpretation.id,
        canonicalSelectionId: currentProjection.selection.id } : previous;
      requireMatch(raw.cell.current_result_attempt_id === null && pair &&
        (stalePair || Boolean(reviewed && raw.cell.current_result_interpretation_id === null &&
          raw.cell.current_canonical_selection_id === null && receipt?.unit.state === "gap")) &&
        classification?.state === "rejected" && classification.classifier_version === POLAR_CLASSIFIER_VERSION &&
        same(classification.reasons, [REASON]) && raw.status === "done" && raw.source === "solved" &&
        raw.converged === true && raw.stalled === false && raw.valid_for_polar === true,
      `${raw.id}: explicit stale-pair recovery requires a rejected, previously selected closed RANS completion`);
      requireMatch(receipt && [1, 2].includes(receipt.unit.attempts) &&
        receipt.unit.policy_version === PROGRESSIVE_COMPUTE_POLICY.version &&
        receipt.unit.active_budget_seconds === PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds &&
        Number.isFinite(receipt.unit.active_seconds) && receipt.unit.active_seconds > 0 &&
        receipt.unit.active_seconds < receipt.unit.active_budget_seconds,
      `${raw.id}: stale completion has no ordinary retry allocation remaining`);
      historicalAcceptance = await verifyStaleSelectedRansAcceptance(db, raw, pair, lock);
      if (previous) requireMatch(same(previous, historicalAcceptance), `${raw.id}: reviewed historical acceptance changed`);
    }
    if (staleRecovery || reused) {
      requireMatch(receipt, "Missing precise receipt");
      history = await db.execute<Row>(sql`SELECT attempt.*,to_jsonb(job) AS job,to_jsonb(stop) AS stop
        FROM progressive_cfd_attempts attempt JOIN sim_jobs job ON job.id=attempt.sim_job_id
        JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.engine_job_id
        WHERE attempt.unit_id=${receipt?.unit.id}::uuid ORDER BY attempt.started_at,attempt.token
        LIMIT 4 ${lock ? sql`FOR UPDATE OF attempt,job FOR SHARE OF stop` : sql``}`);
      requireMatch(history.length === receipt?.unit.attempts && history.at(-1)?.token === receipt.attempt.token &&
        history.every(attempt => attempt.finished_at !== null && attempt.outcome !== "running" &&
          Number.isFinite(attempt.active_seconds) && attempt.active_seconds >= 0 && attempt.job && attempt.stop &&
          attempt.job.engine_job_id === attempt.job.id && TERMINAL.includes(attempt.job.status) &&
          ["done", "completed", "failed", "cancelled"].includes(attempt.job.engine_state) && attempt.job.ingestedAt !== null &&
          attempt.job.ingest_lease_token === null && attempt.job.ingest_lease_expires_at === null &&
          attempt.stop.epoch_id === receipt.generation.epoch_id && analysisContentHash(attempt.stop.proof) === attempt.stop.proof_signature) &&
        history.reduce((total, attempt) => total + attempt.active_seconds, 0) === receipt.unit.active_seconds,
      `${raw.id}: completed attempt history has unsettled execution or measured accounting`);
      for (const attempt of history) {
        validateProgressiveExecutionStopProof(attempt.stop.proof);
        requireMatch(attempt.stop.proof.job_id === attempt.job.id, `${raw.id}: historical stop proof belongs to another execution`);
      }
      pins.push(json({ history }));
      const [closed] = await db.execute<Row>(sql`SELECT
        NOT EXISTS (SELECT FROM progressive_cfd_evidence other WHERE other.attempt_token=${receipt?.attempt.token}::uuid
          AND other.result_attempt_id<>${raw.id}::uuid) AND
        NOT EXISTS (SELECT FROM result_attempts newer WHERE newer.result_id=${raw.result_id}::uuid
          AND (newer."createdAt",newer.id)>(${raw.createdAt}::timestamptz,${raw.id}::uuid)) AND
        NOT EXISTS (SELECT FROM progressive_cfd_units sibling JOIN progressive_work owned ON owned.id=sibling.work_id
          WHERE owned.target_id=${receipt?.work.target_id ?? ""} AND sibling.aoa_deg=${raw.aoa_deg}
            AND sibling.id<>${receipt?.unit.id}::uuid AND (sibling.state='leased' OR sibling.lease_token IS NOT NULL
              OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL)) AND
        NOT EXISTS (SELECT FROM progressive_cfd_attempts active JOIN progressive_cfd_units owned ON owned.id=active.unit_id
          JOIN progressive_work work ON work.id=owned.work_id WHERE work.target_id=${receipt?.work.target_id ?? ""}
            AND owned.aoa_deg=${raw.aoa_deg} AND (active.outcome='running' OR active.finished_at IS NULL)) AND
        NOT EXISTS (SELECT FROM result_attempts other LEFT JOIN result_classifications quality ON quality.result_attempt_id=other.id
          WHERE other.result_id=${raw.result_id}::uuid AND other.id<>${raw.id}::uuid AND
            (other.valid_for_polar OR quality.state IN ('accepted','needs_urans','superseded_by_urans'))) AND
        NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id=${receipt.unit.id}::uuid) AND
        NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=${receipt.unit.id}::uuid) AND
        NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=${receipt.unit.id}::uuid) AND
        ${reused ? sql`NOT EXISTS (SELECT FROM progressive_ambiguous_rans_retry_authorizations auth
          WHERE auth.unit_id=${receipt.unit.id}::uuid)` :
          sql`NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses reuse WHERE reuse.successor_unit_id=${receipt.unit.id}::uuid)`} AND
        NOT EXISTS (SELECT FROM progressive_cfd_attempts old JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=old.token
          JOIN result_classifications quality ON quality.result_attempt_id=evidence.result_attempt_id
          WHERE old.unit_id=${receipt.unit.id}::uuid AND old.token<>${receipt.attempt.token}::uuid
            AND (quality.state IN ('accepted','needs_urans','superseded_by_urans') OR
              old.outcome='complete' AND quality.state='rejected' AND ${REASON}=ANY(quality.reasons))) AND
        NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=${raw.result_id}::uuid AND review."revokedAt" IS NULL) AND
        NOT EXISTS (SELECT FROM progressive_cfd_attempts history JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=history.token
          JOIN result_attempts retained ON retained.id=evidence.result_attempt_id JOIN result_review_verdicts review
            ON review.result_id=retained.result_id AND review."revokedAt" IS NULL WHERE history.unit_id=${receipt.unit.id}::uuid) AND
        NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=${raw.result_id}::uuid
          AND (repair.state<>'done' OR repair.completed_at IS NULL OR
            ${pendingCallbackRepairId
              ? sql`(repair.downstream_finalized_at IS NULL AND repair.id<>${pendingCallbackRepairId}::uuid)`
              : sql`repair.downstream_finalized_at IS NULL`} OR repair.claim_token IS NOT NULL)) AND
        NOT EXISTS (SELECT FROM sim_precalc_obligations obligation WHERE obligation.airfoil_id=${raw.airfoil_id}::uuid
          AND obligation.revision_id=${raw.simulation_preset_revision_id}::uuid AND obligation.aoa_deg=${raw.aoa_deg}
          AND obligation.state IN ('pending','running','blocked')) AND
        NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
          WHERE point.airfoil_id=${raw.airfoil_id}::uuid AND point.simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid
            AND point.aoa_deg=${raw.aoa_deg} AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp()) AND
        NOT EXISTS (SELECT FROM progressive_cfd_attempts history JOIN sim_jobs parent ON parent.id=history.sim_job_id
          WHERE history.unit_id=${receipt?.unit.id}::uuid AND (
            EXISTS (SELECT FROM progressive_remote_dispatches dispatch JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id
              WHERE dispatch.sim_job_id=parent.id AND promise.status='active') OR
            EXISTS (SELECT FROM sim_jobs child WHERE child.parent_job_id=parent.id) OR
            -- 0261 indexes the bounded continuation ID. A UUID text match
            -- necessarily has 36 bytes, including for a historical parent.
            EXISTS (SELECT FROM sim_jobs child WHERE
              CASE WHEN octet_length(child.request_payload#>>'{engineRequest,continue_from,engine_job_id}')<=36
                THEN child.request_payload#>>'{engineRequest,continue_from,engine_job_id}' END=parent.id::text) OR
            EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims claim WHERE claim.sim_job_id=parent.id) OR
            EXISTS (SELECT FROM sync_remote_result_deliveries delivery WHERE delivery.sim_job_id=parent.id
              AND delivery.state NOT IN ('delivered','superseded')) OR
            EXISTS (SELECT FROM progressive_worker_reports report WHERE report.sim_job_id=parent.id AND report.acknowledged_at IS NULL) OR
            EXISTS (SELECT FROM progressive_worker_delivery_failures failure WHERE failure.sim_job_id=parent.id) OR
            EXISTS (SELECT FROM progressive_worker_archive_deliveries delivery WHERE delivery.sim_job_id=parent.id AND
              (delivery.claim_token IS NOT NULL OR NOT EXISTS (SELECT FROM progressive_worker_archive_receipts ack
                WHERE ack.sim_job_id=delivery.sim_job_id AND ack.point_content_signature=delivery.point_content_signature))) OR
            EXISTS (SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=parent.id::text) OR
            EXISTS (SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=parent.id::text) OR
            EXISTS (SELECT FROM progressive_worker_report_conflicts q WHERE q.sim_job_id=parent.id) OR
            EXISTS (SELECT FROM progressive_report_archive_members q WHERE q.sim_job_id=parent.id AND q.member_kind='conflict')))
        AS safe`);
      requireMatch(closed?.safe === true && source.repairSafe && receipt.latest &&
        (reused ? ["failed", "complete"].includes(receipt.attempt.outcome) : receipt.attempt.outcome === "complete") &&
        receipt.evidence.budget_guard_exhausted === false && receipt.attempt.finished_at !== null &&
        raw.cell.sim_job_id === expected.simJobId && raw.cell.status === "done",
      `${raw.id}: stale completion has newer evidence, unsettled delivery or conflicting execution ownership`);
    }
    const noNewerPointer = raw.cell.current_result_attempt_id === null || clearCurrentPointer;
    const projection = classifications.find(row => row.result_id === raw.result_id);
    const rejectResultProjection = noNewerPointer && projection !== undefined && projection.id !== classification?.id &&
      (projection.result_attempt_id === raw.id || (clearCurrentPointer || stalePair) && projection.result_attempt_id === null) && needsRejection(projection, reason);
    const fits = await db.execute<Row>(sql`SELECT fit.*,prediction.target_id,prediction.epoch_id,
      coalesce((SELECT jsonb_agg(jsonb_build_object('id',model.id,'request',model.request,'response',model.response) ORDER BY model.id)
        FROM progressive_polar_models model JOIN progressive_polar_model_evidence member ON member.model_id=model.id
        WHERE member.result_attempt_id=${raw.id}::uuid AND model.id IN (fit.model_id,fit.policy_refresh_model_id)), '[]'::jsonb) AS attached
      FROM progressive_polar_fit_work fit JOIN neuralfoil_predictions prediction ON prediction.id=fit.prediction_id
      WHERE (${rejectAttempt && Boolean(receipt)} AND prediction.target_id=${receipt?.work.target_id ?? ""}
          AND prediction.epoch_id=${receipt?.generation.epoch_id ?? "00000000-0000-0000-0000-000000000000"}::uuid)
        OR EXISTS (SELECT FROM progressive_polar_model_evidence member WHERE member.result_attempt_id=${raw.id}::uuid
          AND member.model_id IN (fit.model_id,fit.policy_refresh_model_id))
      ORDER BY fit.prediction_id LIMIT 513 ${lock ? sql`FOR UPDATE OF fit` : sql``}`);
    requireMatch(fits.length <= 512, `${raw.id}: affected fits exceed the reviewed bound`);
    const jointlyWithdrawn = order && !rejectAttempt && classification?.reasons?.includes(CROSSED_WALL_REASON) &&
      (await db.execute(sql`SELECT FROM result_wall_withdrawals WHERE result_attempt_id=${raw.id}::uuid
        AND proof->'order'->>'reason'=${reason}`)).length === 1;
    const affectedFits = fits.filter(fit => rejectAttempt && receipt && fit.target_id === receipt.work.target_id &&
      fit.epoch_id === receipt.generation.epoch_id || fit.attached.some((model: Row) => usesWithdrawnSource(model, raw.id, reason, !!jointlyWithdrawn)));
    const retireCanonicalCaches = clearCurrentPointer || stalePair || rejectResultProjection;
    const revisionFits = retireCanonicalCaches ? await db.execute<Row>(sql`SELECT id FROM polar_fit_sets
      WHERE airfoil_id=${raw.airfoil_id}::uuid AND simulation_preset_revision_id=${raw.simulation_preset_revision_id}::uuid
        AND is_current ORDER BY id ${lock ? sql`FOR UPDATE` : sql``}`) : [];
    const compatibilityFits = retireCanonicalCaches ? await db.execute<Row>(sql`SELECT fit.id FROM polar_compatibility_fit_sets fit
      WHERE fit.is_current AND EXISTS (SELECT FROM polar_compatibility_fit_members member
        WHERE member.fit_set_id=fit.id AND member.result_id=${raw.result_id}::uuid)
      ORDER BY fit.id ${lock ? sql`FOR UPDATE OF fit` : sql``}`) : [];
    // Classification and refit are safe for retained historical contributors.
    // A unit is different: prove its current receipt even when ordinary
    // reclassification has already withdrawn the public pointer.
    const projectionRepairAllowed = clearCurrentPointer || stalePair ||
      raw.cell.current_result_interpretation_id === null && raw.cell.current_canonical_selection_id === null;
    const gap = Boolean(receipt && source.repairSafe && noNewerPointer && projectionRepairAllowed && raw.cell.sim_job_id === expected.simJobId &&
      receipt.unit.state === "complete" && receipt.latest &&
      receipt.only_accepted_receipt && receipt.current_epoch && receipt.work.stage === 3 && receipt.unit.purpose === "precise" &&
      receipt.attempt.finished_at !== null && receipt.attempt.outcome !== "running" &&
      receipt.evidence.solver_active_seconds === receipt.attempt.active_seconds &&
      Number.isFinite(receipt.unit.active_seconds) && receipt.unit.active_seconds >= receipt.attempt.active_seconds &&
      receipt.unit.lease_token === null && receipt.unit.lease_owner === null && receipt.unit.lease_until === null &&
      receipt.work.lease_token === null && receipt.work.lease_owner === null && receipt.work.lease_until === null &&
      receipt.generation.plan_revision_id === receipt.campaign.current_plan_revision_id &&
      ["active", "complete", "attention"].includes(receipt.generation.status) &&
      ["active", "paused", "attention", "completed"].includes(receipt.campaign.status));
    if (staleRecovery) requireMatch((gap || Boolean(reviewed && !stalePair && receipt?.unit.state === "gap")) &&
      receipt?.unit.lease_token === null && receipt.unit.lease_owner === null && receipt.unit.lease_until === null &&
      receipt.work.lease_token === null && receipt.work.lease_owner === null && receipt.work.lease_until === null,
    `${raw.id}: stale pair is not an unleased current closed precise completion`);
    const { repairSafe, ...origin } = source;
    if (reused) {
      const replay = receipt?.unit.state === "gap" && receipt.unit.error === reason &&
        classification?.state === "rejected" && !rejectAttempt && raw.cell.current_result_attempt_id === null &&
        projectionRepairAllowed && (!projection || !needsRejection(projection, reason));
      requireMatch(classification && !classification.superseded_by_result_id &&
        (!projection || !projection.superseded_by_result_id && (!projection.result_attempt_id || projection.result_attempt_id === raw.id)) &&
        (replay || gap && !receipt?.unit.error && clearCurrentPointer && classification.state === "accepted" &&
          (!projection || projection.state === "accepted")),
      "Reused completion has conflicting classification, selection or accounting");
    }
    const sourceSignature = analysisContentHash(json({ raw: { ...raw, cell: undefined }, source: origin,
      ...(edge ? { edge, history, evidence: receipt!.evidence } : {}) }));
    plans.push({
      resultAttemptId: raw.id, resultId: raw.result_id, simJobId: expected.simJobId,
      ...(order ? { scheme: order } : {}),
      ...(endpoint ? { endpoint } : {}),
      classificationBefore: classification?.state ?? null, rejectAttempt,
      currentResultAttemptId: raw.cell.current_result_attempt_id, clearCurrentPointer, rejectResultProjection,
      ...(currentProjection ? { clearCurrentProjection: {
        resultInterpretationId: currentProjection.interpretation.id,
        canonicalSelectionId: currentProjection.selection.id,
      } } : {}),
      ...(historicalAcceptance ? { historicalAcceptance } : {}),
      progressiveFits: affectedFits.map(fit => ({ predictionId: fit.prediction_id, modelId: fit.model_id,
        fallbackModelId: fit.policy_refresh_model_id, sourceVersion: Number(fit.source_version),
        via: rejectAttempt && receipt && fit.target_id === receipt.work.target_id && fit.epoch_id === receipt.generation.epoch_id
          ? "classification-trigger" as const : "model-contributor" as const })),
      retirePolarFitIds: revisionFits.map(fit => fit.id), retireCompatibilityFitIds: compatibilityFits.map(fit => fit.id),
      gapUnitId: gap ? receipt!.unit.id : null,
      gapWorkId: gap && receipt!.work.state === "complete" ? receipt!.work.id : null,
      attentionGenerationId: gap && receipt!.generation.status === "complete" ? receipt!.generation.id : null,
      attentionCampaignId: gap && receipt!.campaign.status === "completed" ? receipt!.campaign.id : null,
      unitRepair: chosen.scope === "hz" ? "standalone mirror; canonical repair belongs to hub"
        : gap && reused ? "withdraw only this precise completion; retain the reuse receipt and all accounting, no retry"
        : gap ? "closed current precise receipt becomes a gap; separate corrected-engine recovery required"
          : !source.repairSafe ? "unit retained; dependent execution or delivery owns separate work"
            : "unit retained; not a current closed completion receipt",
      sourceSignature,
    });
    pins.push(json({ sourceSignature, repairSafe, classifications, receipt: receipt ?? null,
      ...(order ? { scheme: order } : {}),
      ...(endpoint ? { endpoint } : {}),
      cell: raw.cell, fits, revisionFits, compatibilityFits,
      ...(currentProjection ? { currentProjection } : {}),
      ...(historicalAcceptance ? { historicalAcceptance } : {}) }));
    sources.push({ raw, receipt, source, history, classifications });
  }
  return { plans, sources, stateSignature: analysisContentHash(pins) };
}

/** Read-only reuse of the V2 ownership proof for the separate rejected-media
 * callback operation. Only that exact repair's unfinished marker is deferred
 * to the caller's media/receipt proof. Withdrawal never passes this exception
 * and still refuses every unfinished callback. This grants no retry or write. */
export async function inspectRejectedMediaCallbackOwnership(
  db: DB,
  target: { repairId: string; resultId: string; resultAttemptId: string; unitId: string; jobId: string },
  lock: boolean,
) {
  requireMatch(Object.values(target).every(id => typeof id === "string" && UUID.test(id)),
    "Rejected media callback requires exact repair/result/attempt/unit/job IDs");
  const evidence = await db.execute<Row>(sql`SELECT evidence.evidence_signature
    FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
    WHERE evidence.result_attempt_id=${target.resultAttemptId}::uuid AND attempt.unit_id=${target.unitId}::uuid
      AND attempt.sim_job_id=${target.jobId}::uuid`);
  requireMatch(evidence.length === 1, "Rejected media callback has no unique exact progressive evidence owner");
  const chosen = select({ scope: "hub", recovery: "stale-selected-rans-v2", attempts: [{
    resultAttemptId: target.resultAttemptId, resultId: target.resultId, simJobId: target.jobId,
    evidenceSignature: evidence[0].evidence_signature,
  }] });
  const inspected = await inspect(db, chosen, lock, undefined, target.repairId);
  const plan = inspected.plans[0], { raw, receipt, source, history, classifications } = inspected.sources[0];
  requireMatch(receipt?.unit.id === target.unitId && plan.gapUnitId === target.unitId &&
    plan.classificationBefore === "rejected" && !plan.rejectAttempt &&
    plan.currentResultAttemptId === null && !plan.clearCurrentPointer &&
    plan.clearCurrentProjection && plan.historicalAcceptance,
  "Rejected media callback requires the unchanged rejected completion and its stale accepted selection pair");
  if (lock) {
    await db.execute(sql`SELECT result_attempt_id FROM progressive_cfd_evidence
      WHERE attempt_token=${receipt.attempt.token}::uuid FOR SHARE`);
  }
  return { plan, raw, receipt: receipt!, source, history, classifications, stateSignature: inspected.stateSignature };
}

function hasWrites(plan: AmbiguousRansForceGenerationPlan) {
  return plan.rejectAttempt || plan.clearCurrentPointer || Boolean(plan.clearCurrentProjection) || plan.rejectResultProjection || plan.progressiveFits.length > 0 ||
    plan.retirePolarFitIds.length > 0 || plan.retireCompatibilityFitIds.length > 0 || plan.gapUnitId !== null;
}

/** Containment only. No raw evidence, receipts, runtime totals, immutable model
 * manifests or execution outcomes are rewritten. A gap is never a new claim. */
export async function recoverAmbiguousRansForceGenerations(
  db: DB,
  input: AmbiguousRansForceGenerationSelection,
  options: { apply?: boolean; manifest?: AmbiguousRansForceGenerationManifest } = {},
) {
  const chosen = select(input);
  return runWithdrawal<AmbiguousRansForceGenerationManifest>(
    db, chosen, chosen.recovery ? STALE_PAIR_KIND : KIND, options);
}

/** Separate authority for exact executed dictionary mismatches only. */
export async function withdrawSteadyMomentum(
  db: DB,
  input: SchemeReview,
  options: { apply?: boolean; manifest?: SchemeWithdrawalManifest } = {},
) {
  const scheme = checkedMomentumScope(input);
  const chosen = select({ scope: "hub", attempts: scheme.attempts.map(
    ({ resultAttemptId, resultId, simJobId, evidenceSignature }) =>
      ({ resultAttemptId, resultId, simJobId, evidenceSignature })) });
  return runWithdrawal<SchemeWithdrawalManifest>(db, chosen, SCHEME_WITHDRAWAL, options, scheme);
}

/** A reviewed reuse edge is a separate authority, never a retry approval. */
export async function withdrawReusedSteadyMomentum(
  db: DB, input: ReusedSchemeReview,
  options: { apply?: boolean; manifest?: ReusedSchemeManifest } = {},
) {
  requireMatch(input?.reuse, "Supply one exact reviewed reuse");
  const { reuse, ...scope } = input;
  const scheme = checkedMomentumScope(scope);
  requireMatch(scheme.attempts.length === 1 && Object.keys(reuse).sort().join(",") ===
    "aoaDeg,archiveBytes,archiveSha256,crc32c,generation,sourceAttemptToken,sourceExecutionRecipeId,sourceGenerationId,successorUnitId,targetId" &&
    [reuse.successorUnitId, reuse.sourceAttemptToken, reuse.sourceGenerationId].every(v => typeof v === "string" && UUID.test(v)) &&
    [reuse.sourceExecutionRecipeId, reuse.targetId, reuse.archiveSha256].every(v => typeof v === "string" && SHA.test(v)) &&
    Number.isFinite(reuse.aoaDeg) && Number.isSafeInteger(reuse.archiveBytes) && reuse.archiveBytes > 0 &&
    typeof reuse.generation === "string" && /^[1-9][0-9]{0,19}$/.test(reuse.generation) &&
    typeof reuse.crc32c === "string" && /^[A-Za-z0-9+/]{6}==$/.test(reuse.crc32c),
  "Supply one exact reuse, angle, recipe and generation-pinned archive");
  const { resultAttemptId, resultId, simJobId, evidenceSignature } = scheme.attempts[0];
  const chosen = select({ scope: "hub", attempts: [{ resultAttemptId, resultId, simJobId, evidenceSignature }] });
  return runWithdrawal<ReusedSchemeManifest>(db, chosen, REUSED_SCHEME_WITHDRAWAL, options, { ...scheme, reuse: { ...reuse } });
}

/** Independent review. A field lag is neither an order mismatch nor a retry grant. */
export async function withdrawStaleRansFields(
  db: DB, input: SchemeReview, members: Record<string, FieldClockMembers>,
  options: { apply?: boolean; manifest?: FieldWithdrawalManifest } = {},
) {
  const scheme = checkedMomentumScope(input);
  requireMatch(scheme.attempts.length <= 4 && members && same(Object.keys(members).sort(),
    scheme.attempts.map(entry => entry.resultAttemptId)), "Supply 1–4 exact field witness sets");
  const clocks = new Map(scheme.attempts.map(({ resultAttemptId }) =>
    [resultAttemptId, readFieldClocks(members[resultAttemptId])] as const));
  const chosen = select({ scope: "hub", attempts: scheme.attempts.map(
    ({ resultAttemptId, resultId, simJobId, evidenceSignature }) =>
      ({ resultAttemptId, resultId, simJobId, evidenceSignature })) });
  return runWithdrawal<FieldWithdrawalManifest>(db, chosen, FIELD_WITHDRAWAL, options, scheme, clocks);
}

async function runWithdrawal<T extends AmbiguousRansForceGenerationManifest | SchemeWithdrawalManifest | ReusedSchemeManifest | FieldWithdrawalManifest>(
  db: DB, chosen: AmbiguousRansForceGenerationSelection, kind: T["kind"],
  options: { apply?: boolean; manifest?: T }, scheme?: SchemeReview | ReusedSchemeReview, clocks?: FieldClocks,
) {
  const reviewed = options.manifest;
  const selection = scheme ?? chosen;
  requireMatch(!options.apply || reviewed, "Apply requires its reviewed dry-run manifest");
  if (reviewed) {
    const { signature, ...unsigned } = reviewed;
    requireMatch(Object.keys(reviewed).sort().join(",") === "kind,plan,selection,signature,stateSignature" &&
      reviewed.kind === kind && SHA.test(reviewed.stateSignature) && SHA.test(signature) &&
      same(reviewed.selection, selection) && Array.isArray(reviewed.plan) && analysisContentHash(unsigned) === signature,
    "Reviewed withdrawal manifest changed");
  }
  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(options.apply ? sql`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`
      : sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    if (options.apply && scheme && "reuse" in scheme) {
      // Protect the absence of even an expired but unended pilot before
      // taking a snapshot. Never wait behind a window open or close.
      await tx.execute(sql`LOCK TABLE registered_short_work_only_windows IN SHARE MODE NOWAIT`);
      await tx.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
      await acquireProgressiveAdmissionLock(tx);
      await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${scheme.campaignId}::uuid FOR UPDATE NOWAIT`);
      await fenceReusedCell(tx, scheme);
    } else if (options.apply) await acquireProgressiveAdmissionLock(tx);
    const inspected = await inspect(tx, chosen, options.apply === true,
      reviewed?.kind === STALE_PAIR_KIND || reviewed?.kind === KIND ? reviewed : undefined,
      undefined, scheme, clocks);
    const unsigned = { kind, selection, plan: inspected.plans, stateSignature: inspected.stateSignature };
    const manifest = { ...unsigned, signature: analysisContentHash(unsigned) } as T;
    const unchanged = inspected.plans.every(plan => !hasWrites(plan));
    if (!options.apply) return { applied: false, unchanged, manifest };
    // A replay of this exact operation may see its own completed derived state.
    // Original source/representation/owner pins must still match in that case.
    requireMatch(reviewed!.plan.length === manifest.plan.length && reviewed!.plan.every((plan, index) =>
      plan.resultAttemptId === manifest.plan[index].resultAttemptId && plan.sourceSignature === manifest.plan[index].sourceSignature &&
      same(plan.scheme ?? null, manifest.plan[index].scheme ?? null) &&
      same(plan.endpoint ?? null, manifest.plan[index].endpoint ?? null)),
    "Reviewed attempt, evidence representation or producing ownership changed");
    if (unchanged) return { applied: true, unchanged: true, manifest };
    requireMatch(reviewed!.stateSignature === manifest.stateSignature && same(reviewed!.plan, manifest.plan),
      "Reviewed classifications, pointers, units or live fits changed; preview again");
    for (let index = 0; index < manifest.plan.length; index += 1) {
      const plan = manifest.plan[index];
      const reason = plan.endpoint?.reason ?? plan.scheme?.reason ?? REASON;
      const { raw } = inspected.sources[index];
      if (plan.rejectAttempt) await tx.execute(sql`INSERT INTO result_classifications
        (result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
        VALUES (${raw.id}::uuid,${raw.airfoil_id}::uuid,${raw.simulation_preset_revision_id}::uuid,${raw.aoa_deg},'rans',
          ${POLAR_CLASSIFIER_VERSION},'rejected',ARRAY[${reason}]::text[])
        ON CONFLICT (result_attempt_id) DO UPDATE SET state='rejected',classifier_version=${POLAR_CLASSIFIER_VERSION},
          reasons=CASE WHEN ${reason}=ANY(result_classifications.reasons) THEN result_classifications.reasons
            ELSE array_append(result_classifications.reasons,${reason}) END,"updatedAt"=clock_timestamp()`);
      // 0113 + 0157 invalidate the original target on a classification change,
      // including policy_refresh_model_id. Explicitly cover unchanged rejected
      // contributors and reused models under OTHER prediction targets too.
      for (const fit of plan.progressiveFits) await tx.execute(sql`UPDATE progressive_polar_fit_work
        SET source_version=source_version+1,state='pending',model_id=NULL,policy_refresh_model_id=NULL,
          policy_refresh_policy_id=NULL,lease_token=NULL,lease_owner=NULL,lease_until=NULL,
          attempts=0,error=NULL,updated_at=clock_timestamp()
        WHERE prediction_id=${fit.predictionId} AND (model_id IS NOT NULL OR policy_refresh_model_id IS NOT NULL)
          AND (model_id IN (${fit.modelId},${fit.fallbackModelId}) OR policy_refresh_model_id IN (${fit.modelId},${fit.fallbackModelId}))`);
      if (plan.rejectResultProjection) await tx.execute(sql`UPDATE result_classifications
        SET state='rejected',classifier_version=${POLAR_CLASSIFIER_VERSION},
          reasons=CASE WHEN ${reason}=ANY(reasons) THEN reasons ELSE array_append(reasons,${reason}) END,
          "updatedAt"=clock_timestamp()
        WHERE result_id=${raw.result_id}::uuid AND (result_attempt_id IS NULL OR result_attempt_id=${raw.id}::uuid)`);
      if (plan.retirePolarFitIds.length) await tx.execute(sql`UPDATE polar_fit_sets SET is_current=false
        WHERE id=ANY(${sql.param(plan.retirePolarFitIds)}::uuid[]) AND is_current`);
      if (plan.retireCompatibilityFitIds.length) await tx.execute(sql`UPDATE polar_compatibility_fit_sets SET is_current=false
        WHERE id=ANY(${sql.param(plan.retireCompatibilityFitIds)}::uuid[]) AND is_current`);
      if (plan.clearCurrentPointer || plan.clearCurrentProjection) {
        const cleared = await tx.execute(sql`UPDATE results SET current_result_attempt_id=NULL,
          current_result_interpretation_id=NULL,current_canonical_selection_id=NULL,"updatedAt"=clock_timestamp()
          WHERE id=${raw.result_id}::uuid AND current_result_attempt_id IS NOT DISTINCT FROM ${plan.currentResultAttemptId}::uuid
            AND current_result_interpretation_id IS NOT DISTINCT FROM ${plan.clearCurrentProjection?.resultInterpretationId ?? null}::uuid
            AND current_canonical_selection_id IS NOT DISTINCT FROM ${plan.clearCurrentProjection?.canonicalSelectionId ?? null}::uuid
            AND ${plan.clearCurrentProjection ? sql`EXISTS (
              SELECT FROM result_interpretations interpretation JOIN result_canonical_selections selection
                ON selection.result_interpretation_id=interpretation.id AND selection.result_id=interpretation.result_id
                AND selection.result_attempt_id=interpretation.result_attempt_id
              WHERE interpretation.id=${plan.clearCurrentProjection.resultInterpretationId}::uuid
                AND selection.id=${plan.clearCurrentProjection.canonicalSelectionId}::uuid
                AND interpretation.result_id=${raw.result_id}::uuid AND interpretation.result_attempt_id=${raw.id}::uuid
            )` : sql`true`} RETURNING id`);
        requireMatch(cleared.length === 1, `${raw.id}: current attempt/projection CAS failed`);
      }
      if (plan.gapUnitId) {
        const changed = await tx.execute(sql`UPDATE progressive_cfd_units SET state='gap',
          error=CASE WHEN coalesce(error,'')='' THEN ${reason} ELSE error || E'\n' || ${reason} END
          WHERE id=${plan.gapUnitId}::uuid AND state='complete' AND lease_token IS NULL AND lease_owner IS NULL
            AND lease_until IS NULL RETURNING id`);
        requireMatch(changed.length === 1, `${raw.id}: closed completion CAS failed`);
        if (plan.gapWorkId) await tx.execute(sql`UPDATE progressive_work SET state='gap',completed_at=NULL,
          error=CASE WHEN coalesce(error,'')='' THEN ${reason} ELSE error || E'\n' || ${reason} END
          WHERE id=${plan.gapWorkId}::uuid AND state='complete'`);
        // Attention remains unschedulable until the separate normal repair.
        if (plan.attentionGenerationId) await tx.execute(sql`UPDATE progressive_generations SET status='attention',completed_at=NULL
          WHERE id=${plan.attentionGenerationId}::uuid AND status='complete'`);
        if (plan.attentionCampaignId) await tx.execute(sql`UPDATE sim_campaigns SET status='attention',"completedAt"=NULL,"updatedAt"=clock_timestamp()
          WHERE id=${plan.attentionCampaignId}::uuid AND status='completed'`);
      }
    }
    return { applied: true, unchanged: false, manifest };
  });
}

async function main() {
  const [mode, inputPath, ...extra] = process.argv.slice(2);
  requireMatch(["--preview", "--apply"].includes(mode) && inputPath && extra.length === 0,
    "Usage: recover-ambiguous-rans-force-generations --preview SELECTION_JSON | --apply MANIFEST_JSON");
  const bytes = await readFile(inputPath);
  requireMatch(bytes.length <= 4194304, "Withdrawal input exceeds 4 MiB");
  const input = JSON.parse(bytes.toString("utf8"));
  const apply = mode === "--apply";
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    const result = await recoverAmbiguousRansForceGenerations(db, apply ? input.selection : input,
      apply ? { apply: true, manifest: input } : {});
    console.log(JSON.stringify(result));
  } finally {
    await connection.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    // Database/connection errors can contain private configuration. The CLI
    // prints only our deliberately bounded maintenance refusal messages.
    console.error(error instanceof AmbiguousRansForceGenerationRecoveryRefused ? error.message
      : "Ambiguous RANS withdrawal failed; inspect privately before retrying");
    process.exitCode = 1;
  });
}
