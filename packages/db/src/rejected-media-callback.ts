import { sql } from "drizzle-orm";

import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { exactValidSolverManifestSql } from "./evidence-manifest";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { inspectRejectedMediaCallbackOwnership } from "./recover-ambiguous-rans-force-generations";
import { acquireResultEvidenceLock } from "./result-evidence-lock";
import { ALL_IMAGE_FIELDS } from "./schema";

const KIND = "settle-rejected-media-callback-v1";
const PROFILE = "default:v1:zoom2";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA = /^[a-f0-9]{64}$/i;
// Ingestion identifies the sorted field extents with stableHash's 24 hex
// characters. Keep previously accepted full signatures, including imports.
// The complete scale row is pinned in the reviewed proof in either case.
const SCALE_CONTENT_ID = /^[a-f0-9]{24}$/;
type Row = Record<string, any>;
const json = <T>(value: T): T => JSON.parse(JSON.stringify(value));

export interface RejectedMediaCallbackTarget {
  repairId: string;
  resultId: string;
  resultAttemptId: string;
  unitId: string;
  jobId: string;
}

export interface RejectedMediaCallbackByteItem {
  id: string;
  storageKey: string;
  sha256: string;
  byteSize: number;
  mimeType: string;
}

export interface RejectedMediaCallbackByteProof {
  id: string;
  sha256: string;
  byteSize: number;
}

export interface RejectedMediaCallbackOptions extends RejectedMediaCallbackTarget {
  mode: "dry-run" | "apply";
  expectedProofHash?: string;
  /** Read and authenticate preserved bytes only. Never invoke the ordinary
   * verifier which may delete media or change scientific classification. */
  verifyBytes: (items: ReadonlyArray<RejectedMediaCallbackByteItem>) =>
    Promise<ReadonlyArray<RejectedMediaCallbackByteProof>>;
}

interface FieldProof {
  extent: Row;
  media: Row;
  scale: Row;
  binding: Row | null;
  blob: Row | null;
  upload: Row | null;
}

export interface RejectedMediaCallbackProof {
  kind: typeof KIND;
  selection: RejectedMediaCallbackTarget;
  repair: Row;
  ownership: Row;
  evidence: Row;
  fields: FieldProof[];
  byteProofs: RejectedMediaCallbackByteProof[];
  downstreamDecision: {
    publication: "inapplicable_rejected_attempt";
    acceptanceDependentCallbacks: "inapplicable_rejected_attempt";
    selectionAndRetry: "separate_review_required";
  };
}

export interface RejectedMediaCallbackReport {
  mode: "dry-run" | "apply";
  outcome: "eligible" | "settled" | "already-settled";
  changed: boolean;
  proofHash: string;
  proof: RejectedMediaCallbackProof;
  settledAt: string | null;
}

export class RejectedMediaCallbackRefused extends Error {}

function requireMatch(value: unknown, reason: string): asserts value {
  if (!value) throw new RejectedMediaCallbackRefused(`Rejected media callback refused: ${reason}`);
}

function positiveBytes(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

function unclaimed(repair: Row) {
  return repair.claim_token === null && repair.claimed_at === null && repair.claim_expires_at === null &&
    repair.selected_recovery_receipt_id === null;
}

/** An exact prior receipt is historical completion evidence, even after the
 * separately authorized withdrawal/retry has changed the public projection.
 * It permits no new write and must still own the original repair marker. */
async function existingReceipt(
  db: DB, target: RejectedMediaCallbackTarget, mode: RejectedMediaCallbackOptions["mode"],
  expectedProofHash: string | undefined, lock: boolean,
): Promise<RejectedMediaCallbackReport | null> {
  const [row] = await db.execute<Row>(sql`SELECT to_jsonb(receipt) AS receipt,to_jsonb(repair) AS repair,
    receipt.settled_at::text AS settled_at,
    receipt.settled_at=repair.downstream_finalized_at AS marker_matches,
    NOT EXISTS (SELECT FROM result_media_selected_recovery_grants grant_row
      WHERE grant_row.result_attempt_id=repair.result_attempt_id OR grant_row.repair_id=repair.id) AND
    NOT EXISTS (SELECT FROM result_media_recovery_receipts prior
      WHERE prior.result_attempt_id=repair.result_attempt_id AND prior.event='before') AS no_grant
    FROM rejected_media_callback_receipts receipt JOIN result_media_repairs repair ON repair.id=receipt.repair_id
    WHERE receipt.repair_id=${target.repairId}::uuid
    ${lock ? sql`FOR UPDATE OF repair FOR SHARE OF receipt` : sql``}`);
  if (!row) return null;
  const { receipt, repair } = row;
  const proof = receipt.proof as RejectedMediaCallbackProof;
  requireMatch(receipt.result_id === target.resultId && receipt.result_attempt_id === target.resultAttemptId &&
    receipt.unit_id === target.unitId && receipt.job_id === target.jobId &&
    proof?.kind === KIND && analysisContentHash(proof.selection) === analysisContentHash(target) &&
    analysisContentHash(proof) === receipt.proof_hash &&
    (expectedProofHash === undefined || expectedProofHash === receipt.proof_hash),
  "existing settlement receipt does not match the reviewed target and proof");
  requireMatch(repair.result_id === target.resultId && repair.result_attempt_id === target.resultAttemptId &&
    repair.state === "done" && unclaimed(repair) && row.no_grant === true && row.marker_matches === true &&
    repair.completed_at !== null && repair.completed_at === proof.repair.completed_at &&
    repair.evidence_signature === proof.repair.evidence_signature,
  "existing settlement receipt no longer owns its original completed repair and callback marker");
  return json<RejectedMediaCallbackReport>({ mode, outcome: "already-settled", changed: false, proofHash: receipt.proof_hash,
    proof, settledAt: row.settled_at });
}

/** All predicates and immutable views are collected in one database snapshot.
 * On apply the caller holds admission, epoch, result-evidence and result-row locks;
 * the original V2 inspector then locks its attempt/job/classification owners
 * before we lock the repair and its evidence-derived presentation rows. */
async function inspectCandidate(db: DB, target: RejectedMediaCallbackTarget, lock: boolean) {
  const owner = await inspectRejectedMediaCallbackOwnership(db, target, lock);
  const { raw, receipt, plan } = owner;
  requireMatch(raw.cell.source === "solved" && raw.cell.regime === "rans" && raw.cell.unsteady === false &&
    raw.cell.bc_id === raw.bc_id,
  "original result projection does not own the exact steady RANS physical cell");
  const [repairRow] = await db.execute<Row>(sql`SELECT to_jsonb(repair) AS repair,
    NOT EXISTS (SELECT FROM result_media_selected_recovery_grants grant_row
      WHERE grant_row.result_attempt_id=repair.result_attempt_id OR grant_row.repair_id=repair.id) AND
    NOT EXISTS (SELECT FROM result_media_recovery_receipts prior
      WHERE prior.result_attempt_id=repair.result_attempt_id AND prior.event='before') AS no_grant
    FROM result_media_repairs repair WHERE repair.id=${target.repairId}::uuid
      AND repair.result_id=${target.resultId}::uuid AND repair.result_attempt_id=${target.resultAttemptId}::uuid
    ${lock ? sql`FOR UPDATE OF repair` : sql``}`);
  const repair = repairRow?.repair;
  requireMatch(repair && repairRow.no_grant === true && repair.state === "done" && repair.completed_at !== null &&
    repair.downstream_finalized_at === null && unclaimed(repair),
  "target is not a completed, unclaimed repair with an unfinished callback and no selected-recovery grant");
  requireMatch(owner.history.every(attempt => attempt.job.ingest_lease_claimed_at === null),
    "execution history retains an ingestion claim");

  const [evidence] = await db.execute<Row>(sql`SELECT to_jsonb(revision) AS revision,
    to_jsonb(manifest) AS manifest,to_jsonb(archive) AS archive,to_jsonb(blob) AS blob,to_jsonb(bundle) AS bundle,
    encode(sha256(convert_to(foil.points::text,'UTF8')),'hex') AS geometry_sha256,
    NOT EXISTS (SELECT FROM sim_urans_verify_queue owned WHERE owned.airfoil_id=cell.airfoil_id
      AND owned.revision_id=cell.simulation_preset_revision_id AND owned.aoa_deg=cell.aoa_deg
      AND owned.state IN ('pending','running')) AS no_verification_owner
    FROM results cell JOIN simulation_preset_revisions revision ON revision.id=cell.simulation_preset_revision_id
    JOIN airfoils foil ON foil.id=cell.airfoil_id
    JOIN solver_evidence_archives archive ON archive.result_id=cell.id
      AND archive.result_attempt_id=${target.resultAttemptId}::uuid AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs' AND blob.compression='zstd'
      AND blob.mime_type='application/zstd' AND btrim(blob.bucket)<>'' AND btrim(blob.object_key)<>''
      AND blob."verifiedAt" IS NOT NULL AND blob.generation ~ '^[1-9][0-9]{0,19}$'
      AND blob.sha256 ~ '^[0-9a-f]{64}$' AND blob.byte_size>0
      AND blob.uncompressed_tar_sha256 ~ '^[0-9a-f]{64}$' AND blob.uncompressed_tar_byte_size>0
    JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id
      AND bundle.result_id=cell.id AND bundle.result_attempt_id=archive.result_attempt_id
      AND bundle.kind IN ('engine_bundle','openfoam_bundle') AND bundle.airfoil_id=cell.airfoil_id
      AND bundle.aoa_deg=cell.aoa_deg AND bundle.engine_job_id=${raw.engine_job_id}
      AND bundle.engine_case_slug=${raw.engine_case_slug}
      AND bundle.sim_job_id IS NOT DISTINCT FROM ${raw.sim_job_id}::uuid
    JOIN solver_evidence_artifact_members manifest_member ON manifest_member.archive_id=archive.id
      AND manifest_member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=manifest_member.artifact_id
      AND manifest.result_id=cell.id AND manifest.result_attempt_id=archive.result_attempt_id AND manifest.kind='manifest'
    WHERE cell.id=${target.resultId}::uuid
      AND ${exactValidSolverManifestSql(target.resultId, target.resultAttemptId)}
      AND (bundle.metadata->>'manifestSha256' IS NULL OR bundle.metadata->>'manifestSha256'=manifest.sha256)
      AND (bundle.metadata->>'manifestByteSize' IS NULL OR bundle.metadata->>'manifestByteSize'=manifest.byte_size::text)
    ${lock ? sql`FOR SHARE OF revision,foil,archive,blob,bundle,manifest_member,manifest` : sql``}`);
  requireMatch(evidence && evidence.no_verification_owner === true,
    "exact manifest, immutable revision, verified archive or settled verification ownership is missing");
  const { manifest, revision } = evidence;
  requireMatch(repair.evidence_signature === `${raw.engine_job_id}:${raw.engine_case_slug}:${manifest.sha256}`,
    "repair signature differs from the original engine case and exact manifest");
  const originalManifests = raw.evidence_payload.evidence_artifacts?.filter((item: Row) => item.kind === "manifest");
  requireMatch(originalManifests?.length === 1 && originalManifests[0].sha256 === manifest.sha256 &&
    originalManifests[0].byte_size === manifest.byte_size,
  "stored manifest is not the original scientifically authenticated attempt manifest");
  const chord = revision.snapshot?.referenceGeometry?.referenceLengthM;
  const speed = revision.snapshot?.flowState?.speedMps;
  requireMatch(revision.snapshot?.referenceGeometry?.referenceLengthKind === "chord" &&
    typeof chord === "number" && Number.isFinite(chord) && chord > 0 &&
    typeof speed === "number" && Number.isFinite(speed) && speed > 0 &&
    (raw.cell.chord === null || raw.cell.chord === chord) && (raw.cell.speed === null || raw.cell.speed === speed),
  "immutable physical context is invalid or conflicts with the original result projection");
  const members = await db.execute<Row>(sql`SELECT to_jsonb(member) AS member,to_jsonb(artifact) AS artifact
    FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
    WHERE member.archive_id=${evidence.archive.id}::uuid ORDER BY member.member_path
    ${lock ? sql`FOR SHARE OF member,artifact` : sql``}`);
  requireMatch(members.length > 0 && members.every(({ artifact }) =>
    artifact.result_id === raw.result_id && artifact.result_attempt_id === raw.id &&
    artifact.airfoil_id === raw.airfoil_id && artifact.sim_job_id === raw.sim_job_id &&
    artifact.engine_job_id === raw.engine_job_id && artifact.engine_case_slug === raw.engine_case_slug &&
    artifact.aoa_deg === raw.aoa_deg && typeof artifact.sha256 === "string" && SHA.test(artifact.sha256) &&
    Number.isSafeInteger(artifact.byte_size) && artifact.byte_size >= 0),
  "archive member identities differ from the original attempt");
  const inventory = await db.execute<Row>(sql`SELECT * FROM result_evidence_field_inventory
    WHERE result_attempt_id=${raw.id}::uuid ORDER BY field ${lock ? sql`FOR SHARE` : sql``}`);
  requireMatch(inventory.every(item => item.result_id === raw.result_id && item.airfoil_id === raw.airfoil_id &&
    item.simulation_preset_revision_id === raw.simulation_preset_revision_id && item.evidence_sha256 === manifest.sha256),
  "field inventory belongs to another evidence generation");

  const extents = await db.execute<Row>(sql`SELECT to_jsonb(extent) AS extent FROM result_field_extents extent
    WHERE extent.result_id=${raw.result_id}::uuid AND extent.result_attempt_id=${raw.id}::uuid
      AND extent.render_profile_key=${PROFILE} ORDER BY extent.field ${lock ? sql`FOR SHARE OF extent` : sql``}`);
  const mediaRows = await db.execute<Row>(sql`SELECT to_jsonb(media) AS media FROM result_media media
    WHERE media.result_id=${raw.result_id}::uuid AND media.result_attempt_id=${raw.id}::uuid
      AND media.render_profile_key=${PROFILE} ORDER BY media.id ${lock ? sql`FOR SHARE OF media` : sql``}`);
  requireMatch(extents.length === ALL_IMAGE_FIELDS.length && mediaRows.length === ALL_IMAGE_FIELDS.length &&
    ALL_IMAGE_FIELDS.every(field => extents.filter(row => row.extent.field === field).length === 1 &&
      mediaRows.filter(row => row.media.field === field && row.media.kind === "image" && row.media.role === "instantaneous").length === 1),
  "every required RANS field must have exactly one default instantaneous image and one extent");
  const fields: FieldProof[] = [];
  for (const { media } of mediaRows) {
    const extent = extents.find(row => row.extent.field === media.field)!.extent;
    requireMatch(extent.airfoil_id === raw.airfoil_id && extent.simulation_preset_revision_id === raw.simulation_preset_revision_id &&
      extent.evidence_sha256 === manifest.sha256 && Number.isFinite(extent.vmin) && Number.isFinite(extent.vmax) &&
      extent.vmin <= extent.vmax && Number.isSafeInteger(extent.finite_count) && extent.finite_count > 0 &&
      media.evidence_sha256 === manifest.sha256 && typeof media.sha256 === "string" && SHA.test(media.sha256) &&
      positiveBytes(media.byte_size) && typeof media.storage_key === "string" && media.storage_key.trim() !== "" &&
      typeof media.mime_type === "string" && media.mime_type.startsWith("image/"),
    `${media.field}: field extent or media identity is not complete for this manifest`);
    const [scaleRow] = await db.execute<Row>(sql`SELECT to_jsonb(scale) AS scale FROM field_color_scales scale
      WHERE scale.id=${media.color_scale_id}::uuid ${lock ? sql`FOR SHARE OF scale` : sql``}`);
    const scale = scaleRow?.scale;
    requireMatch(scale && scale.airfoil_id === raw.airfoil_id &&
      scale.simulation_preset_revision_id === raw.simulation_preset_revision_id && scale.field === media.field &&
      scale.render_profile_key === PROFILE && scale.status === "active" &&
      Number.isSafeInteger(scale.version) && scale.version > 0 && scale.version === media.color_scale_version &&
      Number.isFinite(scale.vmin) && Number.isFinite(scale.vmax) && scale.vmin <= scale.vmax &&
      scale.vmin === media.scale_vmin && scale.vmax === media.scale_vmax && scale.scale_policy === media.scale_policy &&
      ["sequential_zero", "diverging_zero"].includes(scale.scale_policy) &&
      typeof scale.evidence_signature === "string" &&
      (SCALE_CONTENT_ID.test(scale.evidence_signature) || SHA.test(scale.evidence_signature)),
    `${media.field}: historical color-scale identity, bounds, policy or evidence signature changed`);
    // Historical scale.active may be false. This proves preserved rendering
    // only; satisfiedResultMediaRepairs still requires today's active scale.
    const [bindingRow] = await db.execute<Row>(sql`SELECT to_jsonb(binding) AS binding FROM result_media_storage_bindings binding
      WHERE binding.result_media_id=${media.id}::uuid ${lock ? sql`FOR SHARE OF binding` : sql``}`);
    const binding = bindingRow?.binding ?? null;
    let blob: Row | null = null;
    if (binding) {
      const [blobRow] = await db.execute<Row>(sql`SELECT to_jsonb(blob) AS blob FROM result_media_blobs blob
        WHERE blob.id=${binding.blob_id}::uuid ${lock ? sql`FOR SHARE OF blob` : sql``}`);
      blob = blobRow?.blob ?? null;
      requireMatch(binding.local_storage_key === media.storage_key && binding.claim_token === null &&
        binding.claim_expires_at === null && ["pending", "retry_wait", "reclaimed"].includes(binding.state) &&
        blob && blob.backend === "gcs" && blob.verifiedAt !== null &&
        typeof blob.bucket === "string" && blob.bucket.trim() !== "" &&
        typeof blob.object_key === "string" && blob.object_key.trim() !== "" &&
        /^[1-9][0-9]{0,19}$/.test(blob.generation) && /^[A-Za-z0-9+/]{6}==$/.test(blob.crc32c) &&
        blob.sha256.toLowerCase() === media.sha256.toLowerCase() && blob.byte_size === media.byte_size && blob.mime_type === media.mime_type,
      `${media.field}: pinned stored media bytes have conflicting identity or live storage ownership`);
    }
    const [uploadRow] = await db.execute<Row>(sql`SELECT to_jsonb(upload) AS upload FROM result_media_storage_uploads upload
      WHERE upload.result_media_id=${media.id}::uuid ${lock ? sql`FOR SHARE OF upload` : sql``}`);
    const upload = uploadRow?.upload ?? null;
    requireMatch(!upload || upload.state === "bound" && upload.claim_token === null && upload.claim_expires_at === null &&
      upload.error === null && upload.bound_at !== null && binding !== null,
    `${media.field}: media storage delivery is unsettled`);
    fields.push({ extent, media, scale, binding, blob, upload });
  }
  const proof = json<Omit<RejectedMediaCallbackProof, "byteProofs">>({
    kind: KIND, selection: target, repair,
    ownership: { stateSignature: owner.stateSignature, sourceSignature: plan.sourceSignature,
      historicalAcceptance: plan.historicalAcceptance, classifications: owner.classifications,
      source: owner.source, history: owner.history, receipt },
    evidence: { ...evidence, members, inventory, originalEvidenceSignature: receipt.evidence.evidence_signature,
      resultProjection: raw.cell },
    fields,
    downstreamDecision: { publication: "inapplicable_rejected_attempt",
      acceptanceDependentCallbacks: "inapplicable_rejected_attempt", selectionAndRetry: "separate_review_required" },
  });
  const items: RejectedMediaCallbackByteItem[] = fields.map(({ media }) => ({ id: media.id,
    storageKey: media.storage_key, sha256: media.sha256.toLowerCase(), byteSize: media.byte_size, mimeType: media.mime_type }));
  return { proof, items };
}

/** Operator-only, one exact rejected completion. Byte I/O finishes outside
 * every transaction. A second complete view under locks must still equal the
 * reviewed proof before the immutable receipt and callback marker commit.
 * This operation never publishes, withdraws a selection, changes evidence or
 * budgets, or schedules/reopens work. */
export async function settleRejectedMediaCallback(
  db: DB, options: RejectedMediaCallbackOptions,
): Promise<RejectedMediaCallbackReport> {
  const target: RejectedMediaCallbackTarget = { repairId: options.repairId, resultId: options.resultId,
    resultAttemptId: options.resultAttemptId, unitId: options.unitId, jobId: options.jobId };
  const { mode, expectedProofHash, verifyBytes } = options;
  requireMatch(Object.values(target).every(id => typeof id === "string" && UUID.test(id)) &&
    ["dry-run", "apply"].includes(mode) && typeof verifyBytes === "function" &&
    (expectedProofHash === undefined || /^[a-f0-9]{64}$/.test(expectedProofHash)) &&
    (mode !== "apply" || expectedProofHash !== undefined),
  "select one exact repair/result/attempt/unit/job; apply requires the reviewed dry-run proof hash");
  const initial = await db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    const existing = await existingReceipt(tx, target, mode, expectedProofHash, false);
    return existing ? { existing } : { candidate: await inspectCandidate(tx, target, false) };
  });
  if (initial.existing) return initial.existing;
  const candidate = initial.candidate!;
  let verified: ReadonlyArray<RejectedMediaCallbackByteProof>;
  try {
    verified = await verifyBytes(Object.freeze(candidate.items.map(item => Object.freeze({ ...item }))));
  } catch (error) {
    throw new RejectedMediaCallbackRefused(`Rejected media callback byte authentication failed: ${error instanceof Error ? error.message : String(error)}`);
  }
  requireMatch(Array.isArray(verified) && verified.length === candidate.items.length &&
    new Set(verified.map(item => item?.id)).size === candidate.items.length &&
    candidate.items.every(expected => verified.some(item => item?.id === expected.id &&
      typeof item.sha256 === "string" && SHA.test(item.sha256) && item.sha256.toLowerCase() === expected.sha256 &&
      positiveBytes(item.byteSize) && item.byteSize === expected.byteSize)),
  "byte verifier did not authenticate every exact media ID, checksum and size");
  const byteProofs = candidate.items.map(item => ({ id: item.id, sha256: item.sha256, byteSize: item.byteSize }));
  const proof: RejectedMediaCallbackProof = { ...candidate.proof, byteProofs };
  const proofHash = analysisContentHash(proof);
  requireMatch(expectedProofHash === undefined || expectedProofHash === proofHash,
    "reviewed identities, ownership, preserved media or byte proofs changed; preview again");
  if (mode === "dry-run") return { mode, outcome: "eligible", changed: false, proofHash, proof, settledAt: null };

  return db.transaction<RejectedMediaCallbackReport>(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await acquireProgressiveAdmissionLock(tx);
    // Epoch replacement locks the epoch before generation/unit owners too.
    // Take its shared fence before the result and V2 ownership row locks.
    const [epoch] = await tx.execute(sql`SELECT id FROM calculation_epochs
      WHERE id=${proof.ownership.receipt.generation.epoch_id}::uuid FOR SHARE`);
    requireMatch(epoch, "reviewed calculation epoch disappeared");
    await acquireResultEvidenceLock(tx, target.resultId);
    await tx.execute(sql`SELECT id FROM results WHERE id=${target.resultId}::uuid FOR UPDATE`);
    const existing = await existingReceipt(tx, target, mode, expectedProofHash, true);
    if (existing) return existing;
    const current = await inspectCandidate(tx, target, true);
    requireMatch(analysisContentHash({ ...current.proof, byteProofs }) === proofHash,
      "complete immutable view changed during byte authentication; preview again");
    const [receipt] = await tx.execute<Row>(sql`INSERT INTO rejected_media_callback_receipts
      (repair_id,result_id,result_attempt_id,unit_id,job_id,proof_hash,proof,settled_at)
      VALUES (${target.repairId}::uuid,${target.resultId}::uuid,${target.resultAttemptId}::uuid,${target.unitId}::uuid,
        ${target.jobId}::uuid,${proofHash},${JSON.stringify(proof)}::jsonb,clock_timestamp())
      RETURNING settled_at::text AS settled_at`);
    requireMatch(receipt, "immutable settlement receipt was not inserted");
    const updated = await tx.execute(sql`UPDATE result_media_repairs SET downstream_finalized_at=${receipt.settled_at}::timestamptz,
      "updatedAt"=clock_timestamp() WHERE id=${target.repairId}::uuid AND result_id=${target.resultId}::uuid
      AND result_attempt_id=${target.resultAttemptId}::uuid AND evidence_signature=${proof.repair.evidence_signature}
      AND state='done' AND completed_at=${proof.repair.completed_at}::timestamptz AND downstream_finalized_at IS NULL
      AND claim_token IS NULL AND claimed_at IS NULL AND claim_expires_at IS NULL AND selected_recovery_receipt_id IS NULL
      RETURNING id`);
    requireMatch(updated.length === 1, "completed repair callback compare-and-set failed");
    return { mode, outcome: "settled", changed: true, proofHash, proof, settledAt: receipt.settled_at };
  });
}
