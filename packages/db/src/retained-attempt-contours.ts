/**
 * Private operator import, never ordinary result_media or public evidence.
 *
 * Interface: prepareRetainedAttemptContourScope(db, input, readers) returns a
 * dry-run signature. registerRetainedAttemptContours(db, input, signature,
 * verifiedObjects, readers) prepares again, locks/rechecks the exact owners,
 * and appends one immutable eight-PNG inventory. readRetainedAttemptContours
 * and readRetainedAttemptContour require exact hub result/attempt identities.
 * registerRetainedContourSource seals a separately authenticated existing
 * worker's metadata; readRetainedContourSource rechecks that exact attestation.
 *
 * The registration caller authenticates original HZ media IDs and source bytes,
 * fully decodes PNGs, and performs create-only private GCS upload plus complete
 * generation-pinned readback. This module checks the supplied identities and
 * existing signed report/receipt/manifest/archive; it never reads or uploads
 * PNG bytes. Existing archive readers authenticate signed sources in preparation.
 * Private image readers use existing requireAdmin and proxy bytes server-side;
 * source registration uses existing registered-solver authentication. Never
 * put bucket/object keys in browser DTOs, public media, or anonymous URLs.
 *
 * security-assumptions.md: trusted upstream owns remote identity; closed
 * promises never reopen; preserve full origin/size/hash and immutable receipts;
 * existing API auth stays server-side; retained history grants no acceptance,
 * canonical selection, public exposure, or archive-member claim for a PNG.
 */
import { and, eq, sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import type { ProgressiveEvidenceCustodyReceipt } from "./progressive-evidence-custody";
import { readBoundProgressiveRawArchive } from "./progressive-evidence-custody";
import {
  assertProgressiveReportedManifest,
  prepareProgressiveRemoteEvidence,
  recheckPreparedEvidenceReport,
} from "./progressive-remote-evidence";
import {
  prepareProgressiveRemoteReceiptReplay,
  assertProgressiveRemoteEvidenceAttempt,
  readProgressiveRemoteEvidenceReceipt,
  recheckPreparedProgressiveRemoteReceipt,
  type storedProgressivePointReceipt,
  type ProgressiveRemoteEvidenceDelivery,
} from "./progressive-remote-evidence-receipts";
import { acquireResultEvidenceLock } from "./result-evidence-lock";
import { exactValidSolverManifestSql } from "./evidence-manifest";
import { assertProgressiveStorageEvidenceRecoveryRole } from "./progressive-storage-recovery-scope";
import { ALL_IMAGE_FIELDS, retainedAttemptContours, retainedContourSources } from "./schema";

export type RetainedAttemptContourField = (typeof ALL_IMAGE_FIELDS)[number];
export type RetainedAttemptContourReceipt = ReturnType<typeof storedProgressivePointReceipt>;

export interface RetainedAttemptContourScopeInput {
  campaignId: string;
  resultId: string;
  resultAttemptId: string;
  sourceInstanceId: string;
  /** Progressive CFD attempt token, not a credential. */
  executionToken: string;
  delivery: ProgressiveRemoteEvidenceDelivery;
  /** Original hub receipt, including its original sequence and receivedAt. */
  receipt: RetainedAttemptContourReceipt;
  /** Existing bound custody receipt; no HMAC or credential is stored here. */
  custody: ProgressiveEvidenceCustodyReceipt;
  sourceManifest: {
    artifactId: string;
    originalPath: string;
    sha256: string;
    byteSize: number;
  };
}

export interface RetainedAttemptContourImageInput {
  remoteMediaId: string;
  field: RetainedAttemptContourField;
  role: "instantaneous";
  originalPath: string;
  mimeType: "image/png";
  sha256: string;
  byteSize: number;
  width: 990;
  height: 660;
  metadata: Record<string, unknown>;
}

export interface RetainedAttemptContourImportInput {
  scope: RetainedAttemptContourScopeInput;
  /** Exactly one image for each of the eight ALL_IMAGE_FIELDS. */
  images: readonly RetainedAttemptContourImageInput[];
  provenance: { operationId: string; actor: string; reason: string };
}

/** Output of source/PNG verification and private object custody, never input
 * evidence. verifiedAt must represent a fresh complete source and GCS readback. */
export interface VerifiedRetainedAttemptContourObject {
  remoteMediaId: string;
  backend: "gcs";
  bucket: string;
  objectKey: string;
  generation: string;
  crc32c: string;
  mimeType: "image/png";
  sha256: string;
  byteSize: number;
  width: 990;
  height: 660;
  verifiedAt: string;
}

export interface RetainedAttemptContourReaders {
  /** Required only if the retained attempt payload has already been archived.
   * Signed report archives use the existing installed progressive reader. */
  attemptReader?: AttemptEvidenceArchiveReader;
}

export interface PreparedRetainedAttemptContourScope {
  version: 1;
  signature: string;
  scopeSignature: string;
  inventorySignature: string;
}

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const HASH = /^[0-9a-f]{64}$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;
const CRC32C = /^[A-Za-z0-9+/]{6}==$/;
const CONTRACT = "retained-attempt-contours-v1";
const SOURCE_CONTRACT = "registered-retained-contour-source-v1";
export const RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX = "retained-attempt-contours/v1";

export class RetainedAttemptContourConflict extends Error {}

function requireValue(condition: unknown, message: string): asserts condition {
  if (!condition) throw new RetainedAttemptContourConflict(message);
}

function exactKeys(value: object, keys: string[]) {
  requireValue(value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key)),
  "Retained contour input has an unexpected shape");
}

function relativePath(value: string) {
  requireValue(typeof value === "string" && value.length <= 2048 &&
    /^[A-Za-z0-9_./-]+$/.test(value) &&
    value.split("/").every((part) => part !== "" && part !== "." && part !== ".."),
  "Retained contour path must be an exact relative source path");
}

function positiveBytes(value: number) {
  return Number.isSafeInteger(value) && value > 0;
}

function normalizedInput(input: RetainedAttemptContourImportInput): RetainedAttemptContourImportInput {
  // Clone once so caller mutation during source/object I/O cannot retarget an import.
  const copy = JSON.parse(canonicalAnalysisJson(input)) as RetainedAttemptContourImportInput;
  exactKeys(copy, ["scope", "images", "provenance"]);
  const s = copy.scope;
  exactKeys(s, ["campaignId", "resultId", "resultAttemptId", "sourceInstanceId", "executionToken",
    "delivery", "receipt", "custody", "sourceManifest"]);
  const d = s.delivery;
  exactKeys(d, ["solverId", "promiseId", "engineJobId", "aoaDeg", "engineCaseSlug",
    "progressiveEvidence", "remoteResultId", "remoteResultAttemptId"]);
  exactKeys(d.progressiveEvidence, ["sequence", "reportContentSignature", "pointContentSignature"]);
  exactKeys(s.sourceManifest, ["artifactId", "originalPath", "sha256", "byteSize"]);
  requireValue([s.campaignId, s.resultId, s.resultAttemptId, s.executionToken, d.solverId, d.promiseId,
    d.engineJobId, d.remoteResultId, d.remoteResultAttemptId, s.sourceManifest.artifactId,
    s.custody?.brokeredUploadId, s.custody?.canonical?.archiveId].every((id) => typeof id === "string" && UUID.test(id)),
  "Retained contours require exact hub and original remote identities");
  requireValue(typeof s.sourceInstanceId === "string" && /^[A-Za-z0-9._:-]{1,200}$/.test(s.sourceInstanceId),
    "Retained contours require their trusted original instance");
  requireValue(Number.isFinite(d.aoaDeg) && d.aoaDeg >= -180 && d.aoaDeg <= 180 &&
    typeof d.engineCaseSlug === "string" && /^[A-Za-z0-9_.-]{1,200}$/.test(d.engineCaseSlug) &&
    d.engineCaseSlug !== "." && d.engineCaseSlug !== ".." &&
    Number.isSafeInteger(d.progressiveEvidence.sequence) && d.progressiveEvidence.sequence > 0 &&
    HASH.test(d.progressiveEvidence.reportContentSignature) && HASH.test(d.progressiveEvidence.pointContentSignature) &&
    HASH.test(s.sourceManifest.sha256) && positiveBytes(s.sourceManifest.byteSize),
  "Retained contours require an exact signed point and source manifest");
  relativePath(s.sourceManifest.originalPath);
  const prefix = `jobs/${d.engineJobId}/cases/${d.engineCaseSlug}/`;
  const tail = s.sourceManifest.originalPath.slice(prefix.length);
  requireValue(s.sourceManifest.originalPath.startsWith(prefix) &&
    /^[A-Za-z0-9_.-]+\/evidence\/evidence_manifest\.json$/.test(tail),
  "Source manifest must own the exact execution, case and angle directory");
  const root = s.sourceManifest.originalPath.slice(0, -"evidence/evidence_manifest.json".length);
  requireValue(Array.isArray(copy.images) && copy.images.length === ALL_IMAGE_FIELDS.length &&
    new Set(copy.images.map((image) => image.field)).size === ALL_IMAGE_FIELDS.length &&
    new Set(copy.images.map((image) => image.remoteMediaId)).size === ALL_IMAGE_FIELDS.length,
  "Retained contour inventory requires eight distinct original media IDs and fields");
  for (const image of copy.images) {
    exactKeys(image, ["remoteMediaId", "field", "role", "originalPath", "mimeType", "sha256", "byteSize", "width", "height", "metadata"]);
    requireValue(UUID.test(image.remoteMediaId) && ALL_IMAGE_FIELDS.includes(image.field) &&
      image.role === "instantaneous" && image.mimeType === "image/png" && image.width === 990 && image.height === 660 &&
      HASH.test(image.sha256) && positiveBytes(image.byteSize) && image.metadata !== null &&
      typeof image.metadata === "object" && !Array.isArray(image.metadata),
    "Retained contours require original 990x660 instantaneous PNG metadata");
    relativePath(image.originalPath);
    requireValue(image.originalPath === `${root}images/${image.field}.png` ||
      image.originalPath === `${root}evidence/scaled_media/default_v1_zoom2/v16/${image.field}.png`,
    "Retained contour path differs from its manifest's exact physical case");
  }
  exactKeys(copy.provenance, ["operationId", "actor", "reason"]);
  requireValue(UUID.test(copy.provenance.operationId) &&
    typeof copy.provenance.actor === "string" && copy.provenance.actor.trim() === copy.provenance.actor &&
    copy.provenance.actor.length > 0 && copy.provenance.actor.length <= 200 &&
    typeof copy.provenance.reason === "string" && copy.provenance.reason.trim() === copy.provenance.reason &&
    copy.provenance.reason.length > 0 && copy.provenance.reason.length <= 2000,
  "Retained contour import requires explicit operator provenance");
  requireValue(Buffer.byteLength(canonicalAnalysisJson(copy)) <= 131072, "Retained contour inventory is oversized");
  copy.images = [...copy.images].sort((a, b) => a.field.localeCompare(b.field, "en"));
  return copy;
}

/** Small mutable ownership surface; the report/receipt and complete archive
 * identities are independently authenticated below. No numerical state changes. */
async function ownedScope(db: DB, input: RetainedAttemptContourImportInput, lock: boolean) {
  const s = input.scope;
  const d = s.delivery;
  // The attempt's validity is immutable solver evidence, not a result selection.
  // Only an unclassified, pending cell with no selection may retain these images.
  const [row] = await db.execute(sql`
    SELECT jsonb_build_object('epochId',epoch.id,'generationId',generation.id,'planRevisionId',generation.plan_revision_id,
      'workId',work.id,'unitId',unit.id,'executionToken',execution.token,'targetId',work.target_id,
      'stage',work.stage,
      'assignmentSignature',dispatch.content_signature,'sourceInstanceId',solver.instance_id,
      'selectedAttemptId',result.current_result_attempt_id,'evidenceArchiveId',attempt.evidence_archive_id,
      'evidenceStorageEventId',attempt.evidence_storage_event_id) AS ownership
    FROM result_attempts attempt
    JOIN results result ON result.id=attempt.result_id AND result.airfoil_id=attempt.airfoil_id
      AND result.bc_id=attempt.bc_id AND result.aoa_deg=attempt.aoa_deg
      AND result.simulation_preset_revision_id=attempt.simulation_preset_revision_id
    JOIN sim_jobs job ON job.id=attempt.sim_job_id AND job.id::text=attempt.engine_job_id AND job.engine_job_id=attempt.engine_job_id
      AND job.airfoil_id=attempt.airfoil_id AND job.simulation_preset_revision_id=attempt.simulation_preset_revision_id
      AND job.bc_ids ? attempt.bc_id::text
    JOIN progressive_remote_evidence_receipts receipt ON receipt.result_attempt_id=attempt.id AND receipt.sim_job_id=job.id
    JOIN progressive_remote_reports report ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
    JOIN progressive_remote_report_sources source ON source.sim_job_id=report.sim_job_id AND source.sequence=report.sequence
      AND source.point_content_signature=receipt.point_content_signature AND source.aoa_deg=attempt.aoa_deg
      AND source.case_slug=attempt.engine_case_slug
    JOIN progressive_remote_report_inventories inventory ON inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence
      AND inventory.report_content_signature=report.content_signature AND inventory.source_count>0
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
    JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id
      AND solver.revoked_at IS NULL AND solver.auth_token_hash IS NOT NULL
    JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=solver.id
      AND promise.source_instance_id=solver.instance_id
    JOIN progressive_cfd_attempts execution ON execution.sim_job_id=job.id AND execution.token=${s.executionToken}::uuid
    JOIN progressive_cfd_units unit ON unit.id=execution.unit_id AND unit.aoa_deg=attempt.aoa_deg
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=job.campaign_id
      AND campaign.current_plan_revision_id=generation.plan_revision_id
    JOIN sync_api_settings settings ON settings.id=1 AND NOT settings.remote_solver_enabled
    WHERE attempt.id=${s.resultAttemptId}::uuid AND result.id=${s.resultId}::uuid AND job.id=${d.engineJobId}::uuid
      AND campaign.id=${s.campaignId}::uuid AND campaign.status NOT IN ('cancelled','archived')
      AND generation.retained_benchmark_campaign_id IS NULL AND NOT generation.benchmark_only
      AND dispatch.solver_id=${d.solverId}::uuid AND dispatch.promise_id=${d.promiseId}::uuid
      AND solver.instance_id=${s.sourceInstanceId} AND promise.status IN ('cancelled','expired','fulfilled')
      AND receipt.storage_only AND receipt.sequence=${d.progressiveEvidence.sequence}
      AND receipt.point_content_signature=${d.progressiveEvidence.pointContentSignature}
      AND receipt.remote_result_id=${d.remoteResultId}::uuid AND receipt.remote_result_attempt_id=${d.remoteResultAttemptId}::uuid
      AND report.content_signature=${d.progressiveEvidence.reportContentSignature}
      AND attempt.aoa_deg=${d.aoaDeg} AND attempt.engine_case_slug=${d.engineCaseSlug}
      AND attempt.status='done' AND attempt.source='solved' AND attempt.converged AND NOT attempt.stalled
      AND attempt.regime='urans' AND NOT attempt.unsteady AND attempt.valid_for_polar
      AND result.status='pending' AND result.current_result_attempt_id IS NULL
      AND job.status IN ('done','failed','cancelled') AND execution.outcome<>'running'
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND ${exactValidSolverManifestSql(s.resultId, s.resultAttemptId)}
      AND NOT EXISTS(SELECT FROM result_classifications classification
        WHERE classification.result_id=result.id OR classification.result_attempt_id=attempt.id)
      AND NOT EXISTS(SELECT FROM result_canonical_selections selection WHERE selection.result_id=result.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence evidence WHERE evidence.result_attempt_id=attempt.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses reuse WHERE reuse.source_result_attempt_id=attempt.id)
      AND NOT EXISTS(SELECT FROM progressive_polar_model_evidence evidence WHERE evidence.result_attempt_id=attempt.id)
    ${lock ? sql`FOR SHARE OF attempt,result,job,receipt,report,source,inventory,dispatch,solver,promise,execution,unit,work,generation,epoch,campaign,settings` : sql``}
  `);
  requireValue(row?.ownership && typeof row.ownership === "object", "Retained contour scope is no longer an exact private closed attempt in the current campaign");
  return row.ownership as Record<string, unknown>;
}

async function checkedCustody(db: DB, input: RetainedAttemptContourImportInput, lock: boolean) {
  const s = input.scope;
  if (lock) {
    // Keep every existing binding and member stable through append. These are
    // read locks only; a closed promise or canonical result is never rewritten.
    await db.execute(sql`SELECT upload.id FROM sync_brokered_evidence_uploads upload
      JOIN sync_sweep_promise_points point ON point.id=upload.promise_point_id
      JOIN solver_evidence_archives archive ON archive.id=${s.custody.canonical.archiveId}::uuid
        AND archive.source_artifact_id=upload.canonical_artifact_id
      JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
      JOIN solver_evidence_artifacts artifact ON artifact.id=archive.source_artifact_id
      WHERE upload.id=${s.custody.brokeredUploadId}::uuid FOR SHARE OF upload,point,archive,blob,artifact`);
    await db.execute(sql`SELECT member.artifact_id FROM solver_evidence_artifact_members member
      JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
      WHERE member.archive_id=${s.custody.canonical.archiveId}::uuid
      ORDER BY member.artifact_id FOR SHARE OF member,artifact`);
  }
  const receipt = await readProgressiveRemoteEvidenceReceipt(db, s.delivery);
  requireValue(receipt?.storageOnly === true && analysisContentHash(receipt) === analysisContentHash(s.receipt) &&
    receipt.resultId === s.resultId && receipt.resultAttemptId === s.resultAttemptId &&
    receipt.sequence === s.delivery.progressiveEvidence.sequence,
  "Original storage-only receipt identity changed");
  const raw = await readBoundProgressiveRawArchive(db, s.delivery, receipt, s.custody.brokeredUploadId, (manifest) => {
    requireValue(manifest.manifestSha256 === s.sourceManifest.sha256 && manifest.manifestByteSize === s.sourceManifest.byteSize,
      "Bound archive differs from the original source manifest");
  });
  requireValue(analysisContentHash({ schemaVersion: 1, kind: "hub-progressive-evidence-custody", source: s.delivery,
    brokeredUploadId: s.custody.brokeredUploadId, ...raw }) === analysisContentHash(s.custody),
  "Retained contour custody differs from the exact existing archive receipt");
  const [bound] = await db.execute(sql`SELECT manifest.id FROM solver_evidence_artifact_members member
    JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id
    JOIN sync_brokered_evidence_uploads upload ON upload.id=${s.custody.brokeredUploadId}::uuid
    WHERE member.archive_id=${raw.canonical.archiveId}::uuid AND member.member_path='evidence_manifest.json'
      AND manifest.id=${s.sourceManifest.artifactId}::uuid AND manifest.kind='manifest'
      AND manifest.result_id=${s.resultId}::uuid AND manifest.result_attempt_id=${s.resultAttemptId}::uuid
      AND manifest.sha256=${s.sourceManifest.sha256} AND manifest.byte_size=${s.sourceManifest.byteSize}
      AND upload.source_instance_id=${s.sourceInstanceId}
      AND retained_contour_bound_upload_valid(upload)`);
  requireValue(bound, "Source manifest or bound archive no longer has the exact retained remote owner");
}

async function prepareSignedScope(db: DB, input: RetainedAttemptContourImportInput) {
  assertProgressiveStorageEvidenceRecoveryRole();
  const ownership = await ownedScope(db, input, false);
  const s = input.scope;
  const source = await prepareProgressiveRemoteEvidence(db, s.delivery);
  requireValue(source, "Retained contour signed source is missing");
  requireValue(source.envelope.scope.units.some((unit) => unit.token === s.executionToken &&
    unit.unitId === ownership.unitId && unit.alpha === s.delivery.aoaDeg) &&
    source.envelope.scope.epochId === ownership.epochId && source.envelope.scope.generationId === ownership.generationId &&
    source.envelope.scope.targetId === ownership.targetId && source.envelope.scope.stage === ownership.stage &&
    source.report.assignmentSignature === ownership.assignmentSignature,
  "Retained contour source differs from its original execution token or campaign");
  assertProgressiveReportedManifest(source, { manifestSha256: s.sourceManifest.sha256, manifestByteSize: s.sourceManifest.byteSize });
  const manifests = source.point.evidence_artifacts?.filter((artifact) => artifact.kind === "manifest") ?? [];
  requireValue(manifests.length === 1 && manifests[0]!.path === s.sourceManifest.originalPath,
  "Signed report does not contain the exact original manifest path");
  return ownership;
}

async function prepareSourceEvidence(db: DB, input: RetainedAttemptContourImportInput, readers: RetainedAttemptContourReaders) {
  const ownership = await prepareSignedScope(db, input);
  const s = input.scope;
  if (ownership.evidenceArchiveId !== null) {
    requireValue(readers.attemptReader, "Archived retained attempt requires the authenticated original-attempt reader");
    await prepareProgressiveRemoteReceiptReplay(db, s.delivery, readers.attemptReader);
  } else {
    // Also authenticate every numerical scalar and the original application
    // digest for an inline receipt, using the existing replay validator.
    await assertProgressiveRemoteEvidenceAttempt(db, { ...s.delivery, resultAttemptId: s.resultAttemptId });
  }
  await checkedCustody(db, input, false);
  return ownership;
}

async function recheckSourceScope(db: DB, input: RetainedAttemptContourImportInput, ownership: Record<string, unknown>) {
  const s = input.scope;
  await acquireResultEvidenceLock(db, s.resultId);
  requireValue(analysisContentHash(await ownedScope(db, input, true)) === analysisContentHash(ownership),
    "Retained contour ownership changed after preparation");
  requireValue(await recheckPreparedEvidenceReport(db, s.delivery.progressiveEvidence), "Original signed report changed after preparation");
  await recheckPreparedProgressiveRemoteReceipt(db, s.delivery);
  await assertProgressiveRemoteEvidenceAttempt(db, { ...s.delivery, resultAttemptId: s.resultAttemptId }, true);
  await checkedCustody(db, input, true);
}

function retainedSourceSha256(input: RetainedAttemptContourImportInput, ownership: Record<string, unknown>) {
  return analysisContentHash({ contract: SOURCE_CONTRACT, input, ownership });
}

/** Server-only append from the existing registered-solver authenticated POST.
 * solverId and sourceInstanceId MUST come from that authentication, never the
 * body. The caller also matches the route execution ID to delivery.engineJobId
 * and authenticates these original worker media rows before calling. This is
 * a new source attestation; it never adds records to an original manifest or
 * signed point. Every supplied image identity and metadata value is sealed. */
export async function registerRetainedContourSource(
  db: DB,
  input: RetainedAttemptContourImportInput,
  solverId: string,
  sourceInstanceId: string,
  readers: RetainedAttemptContourReaders = {},
): Promise<{ version: 1; sourceSha256: string }> {
  const normalized = normalizedInput(input);
  const s = normalized.scope;
  requireValue(typeof solverId === "string" && UUID.test(solverId) &&
    solverId === s.delivery.solverId && sourceInstanceId === s.sourceInstanceId,
  "Authenticated registered worker does not own this retained contour source");
  const ownership = await prepareSourceEvidence(db, normalized, readers);
  const sourceSha256 = retainedSourceSha256(normalized, ownership);
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    await recheckSourceScope(tx, normalized, ownership);
    // Same lock as the inventory trigger: a media UUID cannot acquire another
    // original owner through two concurrent registrations.
    await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('retained-attempt-contour-import-v1',0))`);
    const [existing] = await tx.select().from(retainedContourSources)
      .where(eq(retainedContourSources.resultAttemptId, s.resultAttemptId));
    if (existing) {
      requireValue(existing.sourceSha256 === sourceSha256 &&
        analysisContentHash(existing.input) === analysisContentHash(normalized) &&
        analysisContentHash(existing.ownership) === analysisContentHash(ownership),
      "Retained contour source conflicts with its immutable registration");
      return { version: 1 as const, sourceSha256 };
    }
    await tx.insert(retainedContourSources).values({
      campaignId: s.campaignId, resultId: s.resultId, resultAttemptId: s.resultAttemptId,
      simJobId: s.delivery.engineJobId, executionToken: s.executionToken,
      solverId, promiseId: s.delivery.promiseId, sourceInstanceId,
      remoteResultId: s.delivery.remoteResultId, remoteResultAttemptId: s.delivery.remoteResultAttemptId,
      sequence: s.delivery.progressiveEvidence.sequence, pointContentSignature: s.delivery.progressiveEvidence.pointContentSignature,
      reportContentSignature: s.delivery.progressiveEvidence.reportContentSignature,
      manifestArtifactId: s.sourceManifest.artifactId, archiveId: s.custody.canonical.archiveId,
      brokeredUploadId: s.custody.brokeredUploadId, sourceSha256, input: normalized, ownership,
    });
    return { version: 1 as const, sourceSha256 };
  });
}

/** Exact server-side source recheck for worker-backed dry-run/apply/readback.
 * Callers must also obtain the same SHA from a fresh authenticated current
 * worker request. CLI input or a remembered worker response is not authority.
 * Replaying the stored source does not require copying PNG bytes or modifying
 * the original report/manifest, and cannot authorize a different generation. */
export async function readRetainedContourSource(
  db: DB,
  input: RetainedAttemptContourImportInput,
): Promise<{ version: 1; sourceSha256: string }> {
  const normalized = normalizedInput(input);
  const ownership = await prepareSignedScope(db, normalized);
  const sourceSha256 = retainedSourceSha256(normalized, ownership);
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    await recheckSourceScope(tx, normalized, ownership);
    const [stored] = await tx.select().from(retainedContourSources)
      .where(and(eq(retainedContourSources.resultAttemptId, normalized.scope.resultAttemptId),
        eq(retainedContourSources.resultId, normalized.scope.resultId)));
    requireValue(stored && stored.version === 1 && stored.sourceSha256 === sourceSha256 &&
      analysisContentHash(stored.input) === analysisContentHash(normalized) &&
      analysisContentHash(stored.ownership) === analysisContentHash(ownership),
    "Exact authenticated retained contour source is missing or changed");
    return { version: 1 as const, sourceSha256 };
  });
}

async function prepareImport(db: DB, input: RetainedAttemptContourImportInput, readers: RetainedAttemptContourReaders) {
  const ownership = await prepareSourceEvidence(db, input, readers);
  const s = input.scope;
  const scopeSignature = analysisContentHash({ contract: CONTRACT, scope: s, ownership });
  const inventorySignature = analysisContentHash({ contract: CONTRACT, images: input.images });
  const signature = analysisContentHash({ contract: CONTRACT, scopeSignature, inventorySignature, provenance: input.provenance });
  const mediaIds = input.images.map((image) => image.remoteMediaId);
  // Legacy document proofs remain usable without a registered source. Once a
  // worker attests this owner/media, every import mode must agree with it.
  const sources = await db.execute(sql`SELECT result_attempt_id,source_sha256,input,ownership FROM retained_contour_sources previous
    WHERE previous.result_attempt_id=${s.resultAttemptId}::uuid OR (previous.source_instance_id=${s.sourceInstanceId}
      AND (previous.remote_result_attempt_id=${s.delivery.remoteResultAttemptId}::uuid
        OR EXISTS(SELECT FROM jsonb_array_elements(previous.input->'images') image
          WHERE image->>'remoteMediaId' IN (${sql.join(mediaIds.map((id) => sql`${id}`), sql`, `)}))))`);
  requireValue(sources.every((row) => row.result_attempt_id === s.resultAttemptId &&
    row.source_sha256 === retainedSourceSha256(input, ownership) &&
    analysisContentHash(row.input) === analysisContentHash(input) && analysisContentHash(row.ownership) === analysisContentHash(ownership)),
  "Retained contour dry run conflicts with its authenticated worker source");
  const existing = await db.execute(sql`SELECT result_attempt_id,import_signature,input FROM retained_attempt_contours previous
    WHERE previous.result_attempt_id=${s.resultAttemptId}::uuid OR (previous.source_instance_id=${s.sourceInstanceId}
      AND (previous.remote_result_attempt_id=${s.delivery.remoteResultAttemptId}::uuid
        OR EXISTS(SELECT FROM jsonb_array_elements(previous.input->'images') image
          WHERE image->>'remoteMediaId' IN (${sql.join(mediaIds.map((id) => sql`${id}`), sql`, `)}))))`);
  requireValue(existing.every((row) => row.result_attempt_id === s.resultAttemptId && row.import_signature === signature &&
    analysisContentHash(row.input) === analysisContentHash(input)),
  "Retained contour dry run conflicts with an existing immutable inventory or original media identity");
  requireValue(analysisContentHash(await ownedScope(db, input, false)) === analysisContentHash(ownership),
    "Retained contour ownership changed while authenticating its sources");
  return { ownership, plan: { version: 1 as const, signature, scopeSignature, inventorySignature } };
}

/** Read-only dry run. Apply must present this signature and prepare again. */
export async function prepareRetainedAttemptContourScope(
  db: DB,
  input: RetainedAttemptContourImportInput,
  readers: RetainedAttemptContourReaders = {},
): Promise<PreparedRetainedAttemptContourScope> {
  return (await prepareImport(db, normalizedInput(input), readers)).plan;
}

function objectIdentity(object: VerifiedRetainedAttemptContourObject) {
  const { verifiedAt: _verifiedAt, ...identity } = object;
  return identity;
}

function checkedObjects(input: RetainedAttemptContourImportInput, objects: readonly VerifiedRetainedAttemptContourObject[]) {
  const copied = JSON.parse(canonicalAnalysisJson(objects)) as VerifiedRetainedAttemptContourObject[];
  requireValue(copied.length === 8 && new Set(copied.map((object) => object.remoteMediaId)).size === 8,
    "Registration requires eight independently verified PNG objects");
  const ordered = input.images.map((image) => {
    const object = copied.find((item) => item.remoteMediaId === image.remoteMediaId);
    requireValue(object, "Verified object lacks its original media identity");
    exactKeys(object, ["remoteMediaId", "backend", "bucket", "objectKey", "generation", "crc32c", "mimeType", "sha256", "byteSize", "width", "height", "verifiedAt"]);
    const age = Date.now() - Date.parse(object.verifiedAt);
    requireValue(object.backend === "gcs" && typeof object.bucket === "string" &&
      /^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$/.test(object.bucket) &&
      typeof object.objectKey === "string" &&
      object.objectKey === `${RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX}/sha256/${image.sha256.slice(0, 2)}/${image.sha256}` &&
      typeof object.generation === "string" && GENERATION.test(object.generation) &&
      BigInt(object.generation) <= 18446744073709551615n && typeof object.crc32c === "string" && CRC32C.test(object.crc32c) &&
      Buffer.from(object.crc32c, "base64").toString("base64") === object.crc32c &&
      object.mimeType === image.mimeType && object.sha256 === image.sha256 && object.byteSize === image.byteSize &&
      object.width === image.width && object.height === image.height && typeof object.verifiedAt === "string" &&
      Number.isFinite(age) && new Date(object.verifiedAt).toISOString() === object.verifiedAt && age >= -5000 && age <= 120000,
    "Retained contour object requires fresh exact source and private generation-pinned readback");
    return object;
  });
  return ordered;
}

/** Append only. Output custody is distinct from the dry-run source inventory;
 * retries may refresh verification times but may never replace any identity. */
export async function registerRetainedAttemptContours(
  db: DB,
  input: RetainedAttemptContourImportInput,
  expectedSignature: string,
  verifiedObjects: readonly VerifiedRetainedAttemptContourObject[],
  readers: RetainedAttemptContourReaders = {},
) {
  requireValue(HASH.test(expectedSignature), "Registration requires its exact dry-run signature");
  const normalized = normalizedInput(input);
  const { ownership, plan } = await prepareImport(db, normalized, readers);
  requireValue(plan.signature === expectedSignature, "Retained contour dry-run source changed; prepare again");
  const objects = checkedObjects(normalized, verifiedObjects);
  const registrationSignature = analysisContentHash({ contract: CONTRACT, signature: plan.signature, objects: objects.map(objectIdentity) });
  const s = normalized.scope;
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    await recheckSourceScope(tx, normalized, ownership);
    checkedObjects(normalized, objects);
    const [existing] = await tx.select().from(retainedAttemptContours)
      .where(eq(retainedAttemptContours.resultAttemptId, s.resultAttemptId));
    if (existing) {
      requireValue(existing.importSignature === plan.signature && existing.registrationSignature === registrationSignature &&
        analysisContentHash(existing.input) === analysisContentHash(normalized) &&
        analysisContentHash(existing.objects.map(objectIdentity)) === analysisContentHash(objects.map(objectIdentity)),
      "Retained contour inventory conflicts with its immutable registration");
      return { inventoryId: existing.id, inserted: false, ...plan, registrationSignature };
    }
    const [inserted] = await tx.insert(retainedAttemptContours).values({
      campaignId: s.campaignId, resultId: s.resultId, resultAttemptId: s.resultAttemptId,
      simJobId: s.delivery.engineJobId, executionToken: s.executionToken,
      solverId: s.delivery.solverId, promiseId: s.delivery.promiseId, sourceInstanceId: s.sourceInstanceId,
      remoteResultId: s.delivery.remoteResultId, remoteResultAttemptId: s.delivery.remoteResultAttemptId,
      sequence: s.delivery.progressiveEvidence.sequence, pointContentSignature: s.delivery.progressiveEvidence.pointContentSignature,
      reportContentSignature: s.delivery.progressiveEvidence.reportContentSignature,
      manifestArtifactId: s.sourceManifest.artifactId, archiveId: s.custody.canonical.archiveId,
      brokeredUploadId: s.custody.brokeredUploadId, scopeSignature: plan.scopeSignature, inventorySignature: plan.inventorySignature,
      importSignature: plan.signature, registrationSignature, input: normalized, ownership, objects,
    }).returning({ id: retainedAttemptContours.id });
    requireValue(inserted, "Retained contour inventory was not registered");
    return { inventoryId: inserted.id, inserted: true, ...plan, registrationSignature };
  });
}

export interface RetainedAttemptContourReadInput {
  resultId: string;
  resultAttemptId: string;
}

/** Server-only read. The caller must enforce existing requireAdmin before
 * assembling a DTO or proxying a generation-pinned object. No URL is returned. */
export async function readRetainedAttemptContours(db: DB, input: RetainedAttemptContourReadInput) {
  requireValue(UUID.test(input.resultId) && UUID.test(input.resultAttemptId), "Private contour reads require exact result and attempt IDs");
  const [row] = await db.select().from(retainedAttemptContours).where(and(
    eq(retainedAttemptContours.resultId, input.resultId), eq(retainedAttemptContours.resultAttemptId, input.resultAttemptId),
  ));
  if (!row) return null;
  const original = normalizedInput(row.input);
  const scopeSignature = analysisContentHash({ contract: CONTRACT, scope: original.scope, ownership: row.ownership });
  const inventorySignature = analysisContentHash({ contract: CONTRACT, images: original.images });
  const signature = analysisContentHash({ contract: CONTRACT, scopeSignature, inventorySignature, provenance: original.provenance });
  requireValue(row.scopeSignature === scopeSignature && row.inventorySignature === inventorySignature && row.importSignature === signature &&
    row.registrationSignature === analysisContentHash({ contract: CONTRACT, signature, objects: row.objects.map(objectIdentity) }),
  "Stored private contour inventory failed its immutable identity check");
  return { version: 1 as const, inventoryId: row.id, signature, registrationSignature: row.registrationSignature,
    scope: original.scope, provenance: original.provenance,
    attachments: original.images.map((image) => {
      const object = row.objects.find((candidate) => candidate.remoteMediaId === image.remoteMediaId);
      requireValue(object && object.sha256 === image.sha256 && object.byteSize === image.byteSize,
        "Stored contour attachment differs from its original image identity");
      return { ...image, id: image.remoteMediaId, object };
    }),
  };
}

export async function readRetainedAttemptContour(
  db: DB, input: RetainedAttemptContourReadInput & { attachmentId: string },
) {
  requireValue(UUID.test(input.attachmentId), "Private contour read requires its exact attachment ID");
  const inventory = await readRetainedAttemptContours(db, input);
  return inventory?.attachments.find((attachment) => attachment.id === input.attachmentId) ?? null;
}
