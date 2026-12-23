import {
  acquireResultEvidenceLock,
  analysisContentHash,
  exactValidSolverManifestSql,
  fieldColorScales,
  resultFieldExtents,
  resultMedia,
} from "@aerodb/db";
import type { DB, Sql } from "@aerodb/db/client";
import * as schema from "@aerodb/db/schema";
import type { SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { pinExactGcsGeneration } from "@aerodb/core/gcs-exact-generation";
import {
  ALL_IMAGE_FIELDS,
  ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS,
  type EngineClient,
  type FieldExtent,
  type ImageFieldName,
  type RemoteEvidencePointerPayload,
  type RenderedDefaultMedia,
} from "@aerodb/engine-client";
import { Storage } from "@google-cloud/storage";
import { and, eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { retainedFirstWakeDiagnosticSql } from "./retained-first-wake-media-source";
import { createHash, randomUUID } from "node:crypto";
import { open } from "node:fs/promises";
import {
  manifestMemberSetSha256,
  parseEvidenceManifest,
  type EvidenceManifestEntry,
} from "./evidence-manifest";
import {
  attemptMediaStorageKey,
  exactAttemptMediaArchivePointer,
  exactAttemptMediaManifest,
  normalizeAttemptMediaScale,
  probeAttemptMediaVideo,
  readableAttemptMediaPath,
  requireCompleteAttemptMedia,
  verifyAttemptMediaBytes,
} from "./ingest";
import {
  bindResultMediaObject,
  configuredResultMediaObjectStore,
  loadResultMediaObjectBinding,
  resultMediaLocalPath,
  type StoredResultMediaObject,
} from "./media-object-store";

const KIND = "unselected-attempt-media-only-v1";
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
// Match the engine's manifest and extent limits; these are not new allowances.
const MAX_MANIFEST_BYTES = 64 * 1024 * 1024;
const MAX_EXTENT_FRAMES = 220;
const RENDER_VERSION = 1;

export interface UnselectedAttemptMediaTarget {
  resultId: string;
  resultAttemptId: string;
  expectedClassification: "needs_urans" | "rejected";
}

interface RecoveryContext {
  resultId: string;
  resultAttemptId: string;
  airfoilId: string;
  revisionId: string;
  engineJobId: string;
  engineCaseSlug: string;
  unsteady: boolean;
  chord: number;
  speed: number;
  points: [number, number][];
  identity: Record<string, unknown>;
  archiveId: string;
  blobId: string;
  manifest: { id: string; storageKey: string; sha256: string; byteSize: number; evidenceBase: string };
  remote: RemoteEvidencePointerPayload;
  members: EvidenceManifestEntry[];
}

export interface UnselectedAttemptMediaPlan {
  kind: typeof KIND;
  target: UnselectedAttemptMediaTarget;
  signature: string;
  renderProfileKey: string;
  archiveId: string;
  blobId: string;
  remote: RemoteEvidencePointerPayload;
  manifestSha256: string;
  manifestByteSize: number;
  simulationPresetRevisionId: string;
  chord: number;
  speed: number;
  unsteady: boolean;
  windowStart: number | null;
  windowEnd: number | null;
  fields: Array<{
    field: ImageFieldName;
    extent: FieldExtent;
    vmin: number;
    vmax: number;
    policy: string;
  }>;
  unavailableFields: ImageFieldName[];
}

export interface UnselectedAttemptMediaRecoveryOptions {
  /** The pool must have at least two connections: one reserved operator lock
   * session and one for short database-only transactions. It owns this DB. */
  sql: Sql;
  engine: EngineClient;
  mode: "dry-run" | "apply";
  target: UnselectedAttemptMediaTarget;
  expectedSignature?: string;
  /** Optional exact retained manifest, useful when the producing engine's
   * local manifest has gone. This is untrusted input: DB hash/size, complete
   * member associations and a fresh full GCS restore must all authenticate it. */
  manifestBytes?: Buffer;
  /** Internal existing-worker claim only; ordinary operator calls still refuse
   * every queue row. The separate failed-FAST handler supplies its source guard. */
  repairFence?: { id: string; claimToken: string; evidenceSignature: string };
  /** Internal V7 fallback only: the caller proved a nonaccepted verdict but
   * cannot INSERT it without invalidating an existing public fit/owner. No
   * classification is written; every transaction rechecks the spent authority. */
  unclassifiedFirstWake?: true;
  beforeWrite?: (tx: DB) => Promise<void>;
  /** Internal claimed repair only. Complete accounting in the same guarded
   * transaction that saves new media or rechecks an existing verified profile.
   * No I/O or second source-guard transaction belongs in this callback. */
  completeRepair?: (tx: DB) => Promise<void>;
  heartbeat?: () => Promise<void>;
}

function refused(message: string): never {
  throw new Error(`Unselected attempt media recovery refused: ${message}`);
}

function validateOptions(opts: UnselectedAttemptMediaRecoveryOptions): void {
  const target = opts.target;
  if (!target || Object.keys(target).sort().join(",") !== "expectedClassification,resultAttemptId,resultId" ||
      ![target.resultId, target.resultAttemptId].every(id => typeof id === "string" && UUID.test(id)) ||
      !["needs_urans", "rejected"].includes(target.expectedClassification) ||
      !["dry-run", "apply"].includes(opts.mode) ||
      (opts.mode === "apply" && (typeof opts.expectedSignature !== "string" || !SHA256.test(opts.expectedSignature))) ||
      (opts.manifestBytes !== undefined && (!Buffer.isBuffer(opts.manifestBytes) || opts.manifestBytes.length > MAX_MANIFEST_BYTES)))
    refused("require one exact diagnosed result/attempt and, for apply, its dry-run signature");
  const capacity = (opts.sql as unknown as { options?: { max?: number } }).options?.max;
  if (!Number.isInteger(capacity) || capacity! < 2) refused("operator pool needs at least two connections");
  if (opts.repairFence && (!UUID.test(opts.repairFence.id) || !UUID.test(opts.repairFence.claimToken) ||
      !/^retained-failed-fast-media:v1:[a-f0-9]{64}$/.test(opts.repairFence.evidenceSignature) ||
      typeof opts.beforeWrite!=="function")) refused("invalid internal failed FAST media claim");
  if (opts.unclassifiedFirstWake!==undefined && (opts.unclassifiedFirstWake!==true || !opts.repairFence))
    refused("unclassified first-wake diagnostics require the exact internal claim and source guard");
  if (opts.completeRepair!==undefined && (typeof opts.completeRepair!=="function" || !opts.repairFence || opts.mode!=="apply"))
    refused("completion requires the exact internal apply claim and source guard");
}

/** No network/filesystem I/O here. Every invocation and final write takes the
 * ordinary result-evidence lock and locks the exact original rows. Hashes pin
 * the whole projection, verdict, setup, geometry, archive and public scales;
 * none of those rows is ever changed by this module. */
async function loadContext(tx: DB, target: UnselectedAttemptMediaTarget,
  fence?: UnselectedAttemptMediaRecoveryOptions["repairFence"], unclassifiedFirstWake=false): Promise<RecoveryContext> {
  await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
  await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
  await acquireResultEvidenceLock(tx, target.resultId);
  const rows = await tx.execute(sql`
    SELECT r.id AS "resultId", a.id AS "resultAttemptId", r.airfoil_id AS "airfoilId",
      r.simulation_preset_revision_id AS "revisionId", a.engine_job_id AS "engineJobId",
      a.engine_case_slug AS "engineCaseSlug", a.unsteady, r.chord, r.speed, revision.snapshot, foil.points,
      archive.id AS "archiveId", archive.blob_id AS "blobId",
      manifest.id AS "manifestId", manifest.storage_key AS "manifestStorageKey",
      manifest.sha256 AS "manifestSha256", manifest.byte_size::float8 AS "manifestByteSize",
      jsonb_build_object(
        'result',encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex'),
        'attempt',encode(sha256(convert_to(to_jsonb(a)::text,'UTF8')),'hex'),
        'classification',${unclassifiedFirstWake ? sql`NULL::jsonb` : sql`to_jsonb(quality)`},
        'setup',encode(sha256(convert_to(to_jsonb(revision)::text,'UTF8')),'hex'),
        'geometry',encode(sha256(convert_to(foil.points::text,'UTF8')),'hex'),
        'archive',to_jsonb(archive),'blob',to_jsonb(blob),'source',to_jsonb(bundle),'manifest',to_jsonb(manifest),
        'members',(SELECT encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_object(
          'member',to_jsonb(member),'artifact',to_jsonb(artifact)) ORDER BY member.member_path COLLATE "C"),'[]'::jsonb)::text,'UTF8')),'hex')
          FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
          WHERE member.archive_id=archive.id),
        'reviews',(SELECT coalesce(jsonb_agg(to_jsonb(review) ORDER BY review.id),'[]'::jsonb)
          FROM result_review_verdicts review WHERE review.result_id=r.id AND review."revokedAt" IS NULL),
        'publicScales',(SELECT coalesce(jsonb_agg(to_jsonb(scale) ORDER BY scale.id),'[]'::jsonb)
          FROM field_color_scales scale WHERE scale.airfoil_id=r.airfoil_id
            AND scale.simulation_preset_revision_id=r.simulation_preset_revision_id
            AND scale.render_profile_key='default:v1:zoom2' AND scale.active)
      ) AS identity
    FROM results r
    JOIN result_attempts a ON a.id=${target.resultAttemptId}::uuid AND a.result_id=r.id
      AND a.airfoil_id=r.airfoil_id AND a.bc_id=r.bc_id AND a.aoa_deg=r.aoa_deg
      AND a.simulation_preset_revision_id=r.simulation_preset_revision_id
    ${unclassifiedFirstWake ? sql`` : sql`JOIN result_classifications quality ON quality.result_attempt_id=a.id
      AND (quality.result_id IS NULL OR quality.result_id=r.id) AND quality.airfoil_id=a.airfoil_id
      AND quality.simulation_preset_revision_id=a.simulation_preset_revision_id
      AND quality.aoa_deg=a.aoa_deg AND quality.regime IS NOT DISTINCT FROM a.regime`}
    JOIN simulation_preset_revisions revision ON revision.id=a.simulation_preset_revision_id
    JOIN airfoils foil ON foil.id=a.airfoil_id
    JOIN solver_evidence_archives archive ON archive.result_id=r.id AND archive.result_attempt_id=a.id AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs'
      AND blob.compression='zstd' AND blob.mime_type='application/zstd' AND blob."verifiedAt" IS NOT NULL
    JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id
      AND bundle.result_id=r.id AND bundle.result_attempt_id=a.id AND bundle.kind IN ('engine_bundle','openfoam_bundle')
      AND bundle.airfoil_id=a.airfoil_id AND bundle.aoa_deg=a.aoa_deg
      AND bundle.engine_job_id=a.engine_job_id AND bundle.engine_case_slug=a.engine_case_slug
      AND bundle.sim_job_id IS NOT DISTINCT FROM a.sim_job_id
      AND bundle.method_key IS NOT DISTINCT FROM a.method_key
      AND bundle.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND bundle.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
    JOIN solver_evidence_artifact_members manifest_member ON manifest_member.archive_id=archive.id
      AND manifest_member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=manifest_member.artifact_id
      AND manifest.result_id=r.id AND manifest.result_attempt_id=a.id AND manifest.kind='manifest'
      AND manifest.method_key IS NOT DISTINCT FROM a.method_key
      AND manifest.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND manifest.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
    WHERE r.id=${target.resultId}::uuid AND r.current_result_attempt_id IS DISTINCT FROM a.id
      AND a.status='done' AND a.source='solved'
      AND ${unclassifiedFirstWake ? sql`NOT EXISTS (SELECT FROM result_classifications quality WHERE quality.result_attempt_id=a.id)
        AND r.status='pending' AND r.sim_job_id IS NULL AND r.current_result_attempt_id IS NULL
        AND r.current_result_interpretation_id IS NULL AND r.current_canonical_selection_id IS NULL
        AND ${retainedFirstWakeDiagnosticSql(sql`a`)}` : sql`quality.state=${target.expectedClassification}`}
      AND btrim(a.engine_job_id)<>'' AND btrim(a.engine_case_slug)<>''
      AND ${exactValidSolverManifestSql(sql`r.id`, sql`a.id`)}
      AND NOT EXISTS (SELECT FROM result_interpretations selected
        WHERE selected.id=r.current_result_interpretation_id AND selected.result_attempt_id=a.id)
      AND NOT EXISTS (SELECT FROM result_canonical_selections selected
        WHERE selected.id=r.current_canonical_selection_id AND selected.result_attempt_id=a.id)
      AND ${fence ? sql`EXISTS (SELECT FROM result_media_repairs repair WHERE repair.id=${fence.id}::uuid
        AND repair.result_id=r.id AND repair.result_attempt_id=a.id AND repair.state='running'
        AND repair.claim_token=${fence.claimToken}::uuid AND repair.evidence_signature=${fence.evidenceSignature}
        AND repair.claim_expires_at>clock_timestamp() AND repair.selected_recovery_receipt_id IS NULL)`
        : sql`NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=r.id)`}
      AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine
        WHERE quarantine.engine_job_id=a.engine_job_id AND quarantine.engine_case_slug=a.engine_case_slug)
      AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine
        WHERE quarantine.engine_job_id=a.engine_job_id AND quarantine.engine_case_slug=a.engine_case_slug)
    FOR UPDATE OF r FOR SHARE OF a,${unclassifiedFirstWake ? sql`` : sql`quality,`}revision,foil,archive,blob,bundle,manifest
  `) as unknown as Array<Omit<RecoveryContext, "manifest" | "remote" | "members" | "points"> & {
    snapshot: Partial<SimulationSetupSnapshot>;
    points: Array<{ x: number; y: number }>;
    manifestId: string; manifestStorageKey: string; manifestSha256: string; manifestByteSize: number;
  }>;
  if (rows.length !== 1) refused("attempt is selected, unfinished, verdict/setup/archive changed, or the result already has a repair row");
  const row = rows[0];
  const chord = row.snapshot?.referenceGeometry?.referenceLengthM;
  const speed = row.snapshot?.flowState?.speedMps;
  if (row.snapshot?.referenceGeometry?.referenceLengthKind !== "chord" ||
      typeof chord !== "number" || !Number.isFinite(chord) || chord <= 0 ||
      typeof speed !== "number" || !Number.isFinite(speed) || speed <= 0 ||
      (row.chord !== null && row.chord !== chord) || (row.speed !== null && row.speed !== speed))
    refused("stored immutable setup has no valid chord/speed or conflicts with the projection");
  if (!Array.isArray(row.points) || row.points.length < 3 ||
      row.points.some(point => !Number.isFinite(point.x) || !Number.isFinite(point.y)) ||
      row.points.every(point => point.x === row.points[0].x)) refused("stored airfoil geometry is unavailable");
  const manifest = await exactAttemptMediaManifest(tx, target.resultId, target.resultAttemptId);
  const remote = await exactAttemptMediaArchivePointer(tx, target.resultId, target.resultAttemptId);
  if (!manifest || manifest.sha256 !== row.manifestSha256 || !remote || !SHA256.test(manifest.sha256) ||
      !Number.isSafeInteger(row.manifestByteSize) || row.manifestByteSize <= 0 || row.manifestByteSize > MAX_MANIFEST_BYTES)
    refused("one exact manifest and a generation-pinned GCS archive are required");
  const members = await tx.execute(sql`
    SELECT member.member_path AS path, artifact.sha256, artifact.byte_size::float8 AS "byteSize"
    FROM solver_evidence_artifact_members member
    JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
    JOIN result_attempts a ON a.id=${target.resultAttemptId}::uuid
    WHERE member.archive_id=${row.archiveId}::uuid AND artifact.result_id=${target.resultId}::uuid
      AND artifact.result_attempt_id=a.id AND artifact.airfoil_id=a.airfoil_id
      AND artifact.sim_job_id IS NOT DISTINCT FROM a.sim_job_id
      AND artifact.engine_job_id IS NOT DISTINCT FROM a.engine_job_id
      AND artifact.engine_case_slug IS NOT DISTINCT FROM a.engine_case_slug
      AND artifact.method_key IS NOT DISTINCT FROM a.method_key
      AND artifact.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND artifact.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
      AND artifact.aoa_deg IS NOT DISTINCT FROM a.aoa_deg
    ORDER BY member.member_path COLLATE "C" FOR SHARE OF member,artifact
  `) as unknown as EvidenceManifestEntry[];
  // An extra/misowned association must not disappear behind the owner filter.
  const [count] = await tx.execute(sql`SELECT count(*)::int AS count FROM solver_evidence_artifact_members WHERE archive_id=${row.archiveId}::uuid`);
  if (Number(count?.count) !== members.length || !members.length) refused("archive member provenance is incomplete");
  return {
    ...row, chord, speed, points: row.points.map(point => [point.x, point.y]), remote, members,
    manifest: { ...manifest, id: row.manifestId, storageKey: row.manifestStorageKey, byteSize: row.manifestByteSize },
    identity: { ...row.identity, membersSha256: manifestMemberSetSha256(members) },
  };
}

async function manifestBytesForContext(opts: UnselectedAttemptMediaRecoveryOptions, context: RecoveryContext): Promise<Buffer> {
  let bytes = opts.manifestBytes && Buffer.from(opts.manifestBytes);
  if (!bytes) {
    const localPath = await readableAttemptMediaPath(context.manifest.storageKey);
    if (localPath) {
      const handle = await open(localPath, "r");
      try {
        const info = await handle.stat();
        if (!info.isFile() || info.size !== context.manifest.byteSize) refused("retained manifest byte size changed");
        // Bound the read even if a writer changes the file after stat.
        const buffer = Buffer.alloc(context.manifest.byteSize + 1);
        let length = 0;
        while (length < buffer.length) {
          const read = await handle.read(buffer, length, buffer.length - length, length);
          if (!read.bytesRead) break;
          length += read.bytesRead;
        }
        bytes = buffer.subarray(0, length);
      } finally { await handle.close(); }
    } else {
      // Only the configured engine's exact original case, never an artifact's
      // arbitrary engineUrl, a rounded setup, or another attempt's manifest.
      const path = `cases/${context.engineCaseSlug}/${context.manifest.evidenceBase}/evidence_manifest.json`;
      const response = await fetch(opts.engine.fileUrl(context.engineJobId, path), { signal: AbortSignal.timeout(30_000) });
      if (!response.ok || !response.body) refused("retained manifest is unavailable; supply its exact bytes as manifestBytes");
      const reader = response.body.getReader(), chunks: Buffer[] = [];
      let size = 0;
      try {
        for (;;) {
          const next = await reader.read();
          if (next.done) break;
          size += next.value.byteLength;
          if (size > context.manifest.byteSize) refused("engine manifest exceeded its pinned byte size");
          chunks.push(Buffer.from(next.value));
        }
        bytes = Buffer.concat(chunks);
      } finally { try { await reader.cancel(); } finally { reader.releaseLock(); } }
    }
  }
  if (bytes.length !== context.manifest.byteSize || createHash("sha256").update(bytes).digest("hex") !== context.manifest.sha256)
    refused("manifest bytes do not match the stored exact attempt");
  const parsed = parseEvidenceManifest(bytes);
  if (parsed.memberSet.length !== context.members.length ||
      manifestMemberSetSha256(parsed.memberSet) !== manifestMemberSetSha256(context.members))
    refused("manifest members do not match the exact archive associations");
  return bytes;
}

function windowForManifest(bytes: Buffer): { windowStart: number | null; windowEnd: number | null } {
  const manifest = JSON.parse(bytes.toString("utf8")) as Record<string, unknown>;
  const start = manifest.windowStart ?? null, end = manifest.windowEnd ?? null;
  if ((start !== null && (typeof start !== "number" || !Number.isFinite(start))) ||
      (end !== null && (typeof end !== "number" || !Number.isFinite(end))) ||
      (typeof start === "number" && typeof end === "number" && start > end)) refused("archive has an invalid stored time window");
  return { windowStart: start as number | null, windowEnd: end as number | null };
}

function assertWindow(response: { window_start?: number | null; window_end?: number | null }, plan: Pick<UnselectedAttemptMediaPlan, "windowStart" | "windowEnd">): void {
  if ((response.window_start ?? null) !== plan.windowStart || (response.window_end ?? null) !== plan.windowEnd)
    refused("renderer used a different time window than the immutable archive");
}

/** Recheck GCS metadata AND stream the exact generation to EOF. In particular,
 * do not accept a database binding or custom SHA metadata as byte proof. */
async function verifyMediaObject(object: StoredResultMediaObject): Promise<void> {
  if (object.backend !== "gcs" || !SHA256.test(object.sha256) || !Number.isSafeInteger(object.byteSize) || object.byteSize <= 0 ||
      !/^[A-Za-z0-9+/]{6}==$/.test(object.crc32c)) refused("media object identity is incomplete");
  const file = pinExactGcsGeneration(new Storage().bucket(object.bucket).file(object.objectKey, { generation: object.generation }), object.generation);
  file.interceptors.push({ request(options) {
    if (!("uri" in options) || typeof options.uri !== "string") refused("media readback request URI is missing");
    return { ...options, uri: options.uri, timeout: 30_000 };
  } });
  const [metadata] = await file.getMetadata();
  if (String(metadata.generation) !== object.generation || String(metadata.size) !== String(object.byteSize) ||
      metadata.contentType !== object.mimeType || metadata.contentEncoding || metadata.crc32c !== object.crc32c)
    refused("media generation metadata changed");
  const stream = file.createReadStream({ validation: "crc32c", decompress: false });
  const timer = setTimeout(() => stream.destroy(new Error("Attempt media readback timed out")), ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS);
  const hash = createHash("sha256");
  let size = 0;
  try {
    for await (const raw of stream) {
      const chunk = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      size += chunk.length;
      if (size > object.byteSize) refused("media generation exceeded its pinned byte size");
      hash.update(chunk);
    }
  } finally { clearTimeout(timer); stream.destroy(); }
  if (size !== object.byteSize || hash.digest("hex") !== object.sha256) refused("media generation checksum/bytes changed");
}

type MediaRow = typeof resultMedia.$inferSelect;

async function profileRows(db: DB, context: RecoveryContext, plan: UnselectedAttemptMediaPlan) {
  const [scales, extents, media] = await Promise.all([
    db.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId, context.airfoilId),
      eq(fieldColorScales.simulationPresetRevisionId, context.revisionId), eq(fieldColorScales.renderProfileKey, plan.renderProfileKey))).for("share"),
    db.select().from(resultFieldExtents).where(and(eq(resultFieldExtents.resultAttemptId, context.resultAttemptId), eq(resultFieldExtents.renderProfileKey, plan.renderProfileKey))).for("share"),
    db.select().from(resultMedia).where(and(eq(resultMedia.resultAttemptId, context.resultAttemptId), eq(resultMedia.renderProfileKey, plan.renderProfileKey))).for("share"),
  ]);
  return { scales, extents, media };
}

function profileSignature(rows: Awaited<ReturnType<typeof profileRows>>): string {
  // PostgreSQL timestamps are Dates through the typed reader. Preserve their
  // exact JSON form and sort rows before hashing, independent of query order.
  return analysisContentHash(JSON.parse(JSON.stringify(Object.fromEntries(
    Object.entries(rows).map(([key, values]) => [key, [...values].sort((a, b) => a.id.localeCompare(b.id))]),
  ))));
}

function scaleEvidence(context: RecoveryContext, plan: UnselectedAttemptMediaPlan, field: UnselectedAttemptMediaPlan["fields"][number]): string {
  // Existing isolated scale metadata retains the exact archive generation and
  // input signature without inventing a solver-evidence or repair-queue row.
  return JSON.stringify({ kind: KIND, target: plan.target, signature: plan.signature,
    archiveId: context.archiveId, blobId: context.blobId, remote: context.remote,
    manifestSha256: context.manifest.sha256, manifestByteSize: context.manifest.byteSize,
    revisionId: context.revisionId, inputIdentity: context.identity, field });
}

async function verifyExistingProfile(db: DB, context: RecoveryContext, plan: UnselectedAttemptMediaPlan): Promise<{
  media: MediaRow[]; signature: string; bindings: Map<string, { localStorageKey: string; blob: StoredResultMediaObject }>;
} | null> {
  const rows = await profileRows(db, context, plan);
  if (!rows.scales.length && !rows.extents.length && !rows.media.length) return null;
  const perField = context.unsteady ? 3 : 1;
  if (rows.scales.length !== plan.fields.length || rows.extents.length !== plan.fields.length || rows.media.length !== plan.fields.length * perField)
    refused("existing attempt media profile is incomplete; preserve it for diagnosis");
  const bindings = new Map<string, { localStorageKey: string; blob: StoredResultMediaObject }>();
  for (const field of plan.fields) {
    const scale = rows.scales.find(row => row.field === field.field);
    const extent = rows.extents.find(row => row.field === field.field);
    if (!scale || !scale.active || scale.status !== "active" || scale.version !== RENDER_VERSION ||
        scale.vmin !== field.vmin || scale.vmax !== field.vmax || scale.scalePolicy !== field.policy ||
        scale.evidenceSignature !== scaleEvidence(context, plan, field) ||
        !extent || extent.resultId !== context.resultId || extent.airfoilId !== context.airfoilId ||
        extent.simulationPresetRevisionId !== context.revisionId || extent.evidenceSha256 !== context.manifest.sha256 ||
        extent.vmin !== field.extent.min || extent.vmax !== field.extent.max || extent.finiteCount !== field.extent.finite_count ||
        extent.sourceTimeStart !== plan.windowStart || extent.sourceTimeEnd !== plan.windowEnd)
      refused("existing attempt scale/extent identity changed");
    const required = [{ kind: "image", role: "instantaneous" }, ...(context.unsteady
      ? [{ kind: "image", role: "mean" }, { kind: "video", role: "instantaneous" }] : [])];
    for (const expected of required) {
      const media = rows.media.find(row => row.field === field.field && row.kind === expected.kind && row.role === expected.role);
      if (!media || media.resultId !== context.resultId || media.evidenceSha256 !== context.manifest.sha256 ||
          media.colorScaleId !== scale.id || media.colorScaleVersion !== scale.version || media.scaleVmin !== scale.vmin ||
          media.scaleVmax !== scale.vmax || media.scalePolicy !== scale.scalePolicy || !media.sha256 || !media.byteSize ||
          !media.mimeType.startsWith(`${expected.kind}/`) || (expected.kind === "video" && (!media.frameCount || media.frameCount < 2 || !(media.durationS! > 0))))
        refused("existing attempt media has no complete exact evidence/scale identity");
      const binding = await loadResultMediaObjectBinding(db, media.id);
      if (!binding || binding.localStorageKey !== media.storageKey || binding.blob.mimeType !== media.mimeType ||
          binding.blob.sha256 !== media.sha256 || binding.blob.byteSize !== media.byteSize) refused("existing attempt media has no exact GCS binding");
      await verifyMediaObject(binding.blob);
      bindings.set(media.id, { localStorageKey: binding.localStorageKey, blob: binding.blob });
    }
  }
  return { media: rows.media, signature: profileSignature(rows), bindings };
}

/** Explicit, one-attempt operator entry point. Dry run authenticates the full
 * archive and measures real fields but never renders/registers media. Apply
 * requires that preview's signature. Nothing here changes result selection,
 * solver evidence, verdicts, public scales, polar caches or
 * scheduling. It is intentionally not called from reads or the normal queue. */
export async function recoverUnselectedAttemptMedia(opts: UnselectedAttemptMediaRecoveryOptions): Promise<{
  mode: "dry-run" | "apply";
  plan: UnselectedAttemptMediaPlan;
  idempotent: boolean;
  media: MediaRow[];
}> {
  validateOptions(opts);
  opts = { ...opts, target: { ...opts.target },repairFence:opts.repairFence&&{...opts.repairFence} };
  // A reserved session keeps the operator mutex across slow external I/O,
  // while all row/evidence locks live only in short transactions. Each render
  // also gets its own output directory: a timed-out engine request cannot
  // overwrite a successor invocation's bytes after its session disappears.
  const session = await opts.sql.reserve();
  const db = drizzle(opts.sql, { schema });
  const leaseKey = `${KIND}:${opts.target.resultId}`;
  let backendId: number | null = null;
  try {
    const [lease] = await session`SELECT pg_try_advisory_lock(hashtextextended(${leaseKey},0)) AS acquired,pg_backend_pid() AS pid`;
    if (lease?.acquired !== true) refused("another operator owns this result's media recovery");
    backendId = Number(lease.pid);
    const assertLease = async (tx: DB) => {
      const [lease] = await tx.execute(sql`SELECT EXISTS (SELECT FROM pg_locks
        WHERE locktype='advisory' AND pid=${backendId} AND granted AND objsubid=1
          AND classid=((hashtextextended(${leaseKey},0)>>32)&4294967295)::oid
          AND objid=(hashtextextended(${leaseKey},0)&4294967295)::oid) AS held`);
      if (lease?.held !== true) refused("operator session/lock was lost");
    };
    const locked = async <T>(operation: (tx: DB, context: RecoveryContext) => Promise<T>): Promise<T> => db.transaction(async rawTx => {
      const tx = rawTx as unknown as DB;
      await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
      await assertLease(tx);
      await opts.beforeWrite?.(tx);
      const value = await operation(tx, await loadContext(tx, opts.target, opts.repairFence, opts.unclassifiedFirstWake));
      await assertLease(tx);
      return value;
    });
    const context = await locked(async (_tx, context) => context);
    await opts.heartbeat?.();
    const contextSignature = analysisContentHash(context.identity);
    const bytes = await manifestBytesForContext(opts, context);
    const parsed = parseEvidenceManifest(bytes);
    // This existing internal verifier performs a fresh generation-pinned GCS
    // download, authenticating compressed/tar bytes and EVERY manifest member.
    const verification = { remote: context.remote, manifestBase64: bytes.toString("base64"),
      manifestSha256: context.manifest.sha256, manifestByteSize: bytes.length,
      manifestMemberSetSha256: manifestMemberSetSha256(parsed.memberSet), manifestMemberCount: parsed.memberSet.length,
    };
    const verified = await opts.engine.verifyRemoteEvidenceManifest(verification, { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
    await opts.heartbeat?.();
    if (!verified || verified.state !== "verified" || analysisContentHash(verified.remote) !== analysisContentHash(context.remote) ||
        verified.manifestSha256 !== verification.manifestSha256 || verified.manifestByteSize !== verification.manifestByteSize ||
        verified.manifestMemberSetSha256 !== verification.manifestMemberSetSha256 || verified.manifestMemberCount !== verification.manifestMemberCount)
      refused("archive verifier did not prove the exact generation and complete manifest");
    const window = windowForManifest(bytes);
    if (context.unsteady && (window.windowStart === null || window.windowEnd === null || window.windowEnd <= window.windowStart))
      refused("unsteady media requires an authentic stored time window");
    // A separate output base also ensures the engine reads its time window
    // from the authenticated archive, never a mutable local case manifest.
    const outputBase = `attempt_media_recovery/${context.resultAttemptId}/${randomUUID()}`;
    const renderProfileKey = `attempt-media:v1:${context.resultAttemptId}:${contextSignature}`;
    const request = { case_slug: context.engineCaseSlug, evidence_base: outputBase,
      airfoil_points: context.points, chord: context.chord, speed: context.speed,
      source_mode: "archive" as const, remote: context.remote, zoom_chords: 2 };
    const extents = await opts.engine.computeFieldExtents(context.engineJobId, {
      ...request, fields: [...ALL_IMAGE_FIELDS], max_frames: MAX_EXTENT_FRAMES,
    }, { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
    await opts.heartbeat?.();
    if (!extents?.fields || typeof extents.fields !== "object" || Array.isArray(extents.fields)) refused("field extents are unavailable");
    assertWindow(extents, window);
    if (Object.keys(extents.fields).some(field => !(ALL_IMAGE_FIELDS as readonly string[]).includes(field))) refused("engine returned an unknown field");
    const fields: UnselectedAttemptMediaPlan["fields"] = [];
    for (const field of ALL_IMAGE_FIELDS) {
      const extent = extents.fields[field];
      if (extent === undefined) continue;
      if (!extent || !Number.isFinite(extent.min) || !Number.isFinite(extent.max) || extent.min > extent.max ||
          !Number.isSafeInteger(extent.finite_count) || extent.finite_count <= 0 || extent.finite_count > 2_147_483_647)
        refused(`invalid raw field extent for ${field}`);
      fields.push({ field, extent: { min: extent.min, max: extent.max, finite_count: extent.finite_count }, ...normalizeAttemptMediaScale(field, extent.min, extent.max) });
    }
    if (!fields.length) refused("archive has no usable raw fields");
    const unsigned: Omit<UnselectedAttemptMediaPlan, "signature"> = { kind: KIND, target: opts.target, renderProfileKey,
      archiveId: context.archiveId, blobId: context.blobId, remote: context.remote,
      manifestSha256: context.manifest.sha256, manifestByteSize: context.manifest.byteSize,
      simulationPresetRevisionId: context.revisionId, chord: context.chord, speed: context.speed,
      unsteady: context.unsteady, ...window, fields,
      unavailableFields: ALL_IMAGE_FIELDS.filter(field => !fields.some(item => item.field === field)),
    };
    const plan: UnselectedAttemptMediaPlan = { ...unsigned, signature: analysisContentHash(unsigned) };
    const recheck = async (_tx: DB, current: RecoveryContext) => {
      if (analysisContentHash(current.identity) !== contextSignature) refused("selection, verdict, setup, geometry, archive or public scales changed since preview");
    };
    await locked(recheck);
    if (opts.mode === "dry-run") return { mode: opts.mode, plan, idempotent: false, media: [] };
    if (opts.expectedSignature !== plan.signature) refused("dry-run signature changed; obtain a new preview");
    const existing = await verifyExistingProfile(db, context, plan);
    if (existing) {
      await locked(async (tx, current) => {
        await recheck(tx, current);
        if (profileSignature(await profileRows(tx, current, plan)) !== existing.signature) refused("attempt media changed during idempotent verification");
        await tx.execute(sql`SELECT binding.result_media_id FROM result_media_storage_bindings binding
          JOIN result_media media ON media.id=binding.result_media_id JOIN result_media_blobs blob ON blob.id=binding.blob_id
          WHERE media.result_attempt_id=${current.resultAttemptId}::uuid AND media.render_profile_key=${plan.renderProfileKey}
          ORDER BY media.id FOR SHARE OF binding,blob`);
        for (const media of existing.media) {
          const currentBinding = await loadResultMediaObjectBinding(tx, media.id);
          const expected = existing.bindings.get(media.id)!;
          if (!currentBinding || currentBinding.localStorageKey !== expected.localStorageKey ||
              analysisContentHash(JSON.parse(JSON.stringify(currentBinding.blob))) !== analysisContentHash(JSON.parse(JSON.stringify(expected.blob))))
            refused("attempt media binding changed during idempotent verification");
        }
        await opts.completeRepair?.(tx);
      });
      return { mode: opts.mode, plan, idempotent: true, media: existing.media };
    }
    const store = configuredResultMediaObjectStore();
    if (!store) refused("verified immutable GCS media storage is required");
    const rendered = await opts.engine.renderDefaultMedia(context.engineJobId, { ...request,
      fields: fields.map(item => item.field), scales: Object.fromEntries(fields.map(item => [item.field, { vmin: item.vmin, vmax: item.vmax }])),
      unsteady: context.unsteady, scale_version: RENDER_VERSION, render_profile_key: renderProfileKey,
    }, { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
    await opts.heartbeat?.();
    if (!rendered || rendered.scale_version !== RENDER_VERSION || rendered.render_profile_key !== renderProfileKey ||
        !Array.isArray(rendered.images) || !Array.isArray(rendered.mean_images) || !Array.isArray(rendered.videos))
      refused("renderer changed the requested profile/version or returned malformed media");
    assertWindow(rendered, plan);
    const artifacts = fields.flatMap(item => requireCompleteAttemptMedia(rendered, item.field, context.unsteady));
    const expectedCount = fields.length * (context.unsteady ? 3 : 1);
    if (artifacts.length !== expectedCount || [...rendered.images, ...rendered.mean_images, ...rendered.videos].length !== expectedCount)
      refused("renderer returned duplicate or unexpected artifacts");
    await locked(recheck);
    const prepared: Array<{ artifact: RenderedDefaultMedia; storageKey: string; object: StoredResultMediaObject;
      video: Awaited<ReturnType<typeof probeAttemptMediaVideo>> }> = [];
    const outputPrefix = `cases/${context.engineCaseSlug}/${outputBase}/scaled_media/${renderProfileKey.replace(/[^\w.-]/g, "_")}/v${RENDER_VERSION}/`;
    for (const artifact of artifacts) {
      if (!artifact.path.startsWith(outputBase + "/scaled_media/") ||
          !artifact.url.startsWith(`/jobs/${context.engineJobId}/files/${outputPrefix}`) ||
          artifact.url.split("/").some(part => part === "." || part === "..") || artifact.url.includes("\\") || artifact.url.includes("%"))
        refused("rendered artifact escaped the exact invocation's output directory");
      const storageKey = attemptMediaStorageKey(artifact.url);
      await verifyAttemptMediaBytes(storageKey, artifact.sha256, artifact.byte_size);
      const video = artifact.kind === "video" ? await probeAttemptMediaVideo(storageKey) : {};
      if (artifact.kind === "video" && (!Number.isInteger(video.frameCount) || video.frameCount! < 2 ||
          !(video.durationS! > 0) || !Number.isInteger(video.width) || !Number.isInteger(video.height) || !(video.width! > 0) || !(video.height! > 0)))
        refused("URANS clip has no verifiable real frames/duration");
      const object = await store.putFile({ localPath: resultMediaLocalPath(storageKey), mimeType: artifact.mime_type,
        sha256: artifact.sha256, byteSize: artifact.byte_size });
      await verifyMediaObject(object);
      prepared.push({ artifact, storageKey, object, video });
    }
    const media = await locked(async (tx, current) => {
      await recheck(tx, current);
      const prior = await profileRows(tx, current, plan);
      if (prior.scales.length || prior.extents.length || prior.media.length) refused("attempt profile appeared during rendering; no existing rows were replaced");
      const committed: MediaRow[] = [];
      for (const field of fields) {
        const [scale] = await tx.insert(fieldColorScales).values({ airfoilId: current.airfoilId,
          simulationPresetRevisionId: current.revisionId, field: field.field, renderProfileKey,
          scalePolicy: field.policy, vmin: field.vmin, vmax: field.vmax, evidenceSignature: scaleEvidence(current, plan, field),
          version: RENDER_VERSION, active: true, status: "active", activatedAt: new Date(),
        }).returning();
        await tx.insert(resultFieldExtents).values({ resultId: current.resultId, resultAttemptId: current.resultAttemptId,
          airfoilId: current.airfoilId, simulationPresetRevisionId: current.revisionId, field: field.field, renderProfileKey,
          vmin: field.extent.min, vmax: field.extent.max, finiteCount: field.extent.finite_count,
          sourceTimeStart: plan.windowStart, sourceTimeEnd: plan.windowEnd, evidenceSha256: current.manifest.sha256 });
        for (const item of prepared.filter(item => item.artifact.field === field.field)) {
          const { artifact, object, storageKey, video } = item;
          const [media] = await tx.insert(resultMedia).values({ resultId: current.resultId, resultAttemptId: current.resultAttemptId,
            kind: artifact.kind, field: artifact.field, role: artifact.role, storageKey, mimeType: artifact.mime_type,
            width: video.width ?? null, height: video.height ?? null, frameCount: video.frameCount ?? null, durationS: video.durationS ?? null,
            colorScaleId: scale.id, colorScaleVersion: scale.version, scaleVmin: scale.vmin, scaleVmax: scale.vmax,
            scalePolicy: scale.scalePolicy, renderProfileKey, evidenceSha256: current.manifest.sha256,
            sha256: artifact.sha256, byteSize: artifact.byte_size, engineUrl: `${opts.engine.baseUrl}${artifact.url}`,
          }).returning();
          await bindResultMediaObject(tx, { resultMediaId: media.id, localStorageKey: storageKey,
            localPath: resultMediaLocalPath(storageKey), mimeType: media.mimeType, sha256: media.sha256!, byteSize: media.byteSize! }, object);
          committed.push(media);
        }
      }
      await opts.completeRepair?.(tx);
      return committed;
    });
    return { mode: opts.mode, plan, idempotent: false, media };
  } finally {
    try {
      if (backendId !== null) {
        const [lease] = await session`SELECT pg_backend_pid() AS pid,pg_advisory_unlock(hashtextextended(${leaseKey},0)) AS released`;
        if (Number(lease?.pid) !== backendId || lease?.released !== true) refused("operator session/lock was lost before release");
      }
    } finally { session.release(); }
  }
}
