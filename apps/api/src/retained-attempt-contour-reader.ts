import type { FieldId, FieldMedia } from "@aerodb/core";
import { pinExactGcsGeneration } from "@aerodb/core/gcs-exact-generation";
import type { DB } from "@aerodb/db/client";
import {
  readRetainedAttemptContours,
  RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX,
  RetainedAttemptContourConflict,
  type RetainedAttemptContourReadInput,
  type VerifiedRetainedAttemptContourObject,
} from "@aerodb/db/retained-attempt-contours";
import { CRC32C, Storage } from "@google-cloud/storage";
import { createHash } from "node:crypto";
import { addAbortSignal } from "node:stream";
import { and, eq, inArray, sql } from "drizzle-orm";
import { resultAttempts, results, retainedAttemptContours, solverEvidenceArchives, solverEvidenceArtifacts, syncBrokeredEvidenceUploads } from "@aerodb/db/schema";
import { env } from "./env";

const HASH = /^[a-f0-9]{64}$/;
const CRC = /^[A-Za-z0-9+/]{6}==$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;
const MAX_PNG_BYTES = 64 * 1024 * 1024;
const READ_TIMEOUT_MS = 30_000;
let storage: Storage | undefined;

export class RetainedAttemptContourReadError extends Error {
  constructor(readonly statusCode: 409 | 502 | 503, message: string) {
    super(message);
  }
}

function identityValid(object: VerifiedRetainedAttemptContourObject) {
  return object.backend === "gcs" && typeof object.bucket === "string" &&
    /^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$/.test(object.bucket) &&
    typeof object.sha256 === "string" && HASH.test(object.sha256) &&
    object.objectKey === `${RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX}/sha256/${object.sha256.slice(0, 2)}/${object.sha256}` &&
    typeof object.generation === "string" && GENERATION.test(object.generation) &&
    BigInt(object.generation) <= 18_446_744_073_709_551_615n &&
    typeof object.crc32c === "string" && CRC.test(object.crc32c) &&
    Buffer.from(object.crc32c, "base64").toString("base64") === object.crc32c &&
    object.mimeType === "image/png" && object.width === 990 && object.height === 660 &&
    Number.isSafeInteger(object.byteSize) && object.byteSize > 0 && object.byteSize <= MAX_PNG_BYTES;
}

function inventoryFailure(error: unknown): never {
  if (error instanceof RetainedAttemptContourReadError) throw error;
  // Neither SQL errors nor upstream errors may disclose object keys or source
  // metadata through the application's default error handler.
  throw new RetainedAttemptContourReadError(
    error instanceof RetainedAttemptContourConflict ? 409 : 503,
    "The exact retained contour inventory is unavailable or inconsistent",
  );
}

export function retainedAttemptContourUrl(
  scope: RetainedAttemptContourReadInput,
  attachmentId: string,
): string {
  return `/api/admin/point-history/${scope.resultId}/attempts/${scope.resultAttemptId}/contours/${attachmentId}`;
}

export function retainedAttemptArtifactUrl(resultId: string, artifactId: string): string {
  return `/api/admin/point-history/${resultId}/retained-artifacts/${artifactId}`;
}

/** Resolve the attempt from the artifact's stored owner, never a browser
 * attempt hint or a rounded physical value. Keep the detail's artifact kinds
 * and exact result/attempt ownership checks on this private read boundary. */
export async function retainedAttemptArtifactOwner(db: DB, resultId: string, artifactId: string) {
  try {
    const [row] = await db.select({ artifact: solverEvidenceArtifacts, retained: retainedAttemptContours })
      .from(solverEvidenceArtifacts)
      .innerJoin(retainedAttemptContours, and(
        eq(retainedAttemptContours.resultId, solverEvidenceArtifacts.resultId),
        eq(retainedAttemptContours.resultAttemptId, solverEvidenceArtifacts.resultAttemptId),
      ))
      .innerJoin(syncBrokeredEvidenceUploads, and(
        eq(syncBrokeredEvidenceUploads.id, retainedAttemptContours.brokeredUploadId),
        sql`retained_contour_bound_upload_valid(${syncBrokeredEvidenceUploads})`,
      ))
      .innerJoin(solverEvidenceArchives, and(
        eq(solverEvidenceArchives.id, retainedAttemptContours.archiveId),
        eq(solverEvidenceArchives.resultId, retainedAttemptContours.resultId),
        eq(solverEvidenceArchives.resultAttemptId, retainedAttemptContours.resultAttemptId),
        eq(solverEvidenceArchives.sourceArtifactId, syncBrokeredEvidenceUploads.canonicalArtifactId),
        eq(solverEvidenceArchives.state, "current"),
      ))
      .innerJoin(resultAttempts, and(
        eq(resultAttempts.id, solverEvidenceArtifacts.resultAttemptId),
        eq(resultAttempts.resultId, solverEvidenceArtifacts.resultId),
        eq(resultAttempts.source, "solved"),
      ))
      .innerJoin(results, and(
        eq(results.id, resultAttempts.resultId),
        eq(results.airfoilId, resultAttempts.airfoilId),
        eq(results.bcId, resultAttempts.bcId),
        eq(results.simulationPresetRevisionId, resultAttempts.simulationPresetRevisionId),
        eq(results.aoaDeg, resultAttempts.aoaDeg),
      ))
      .where(and(
        eq(solverEvidenceArtifacts.id, artifactId), eq(solverEvidenceArtifacts.resultId, resultId),
        inArray(solverEvidenceArtifacts.kind, ["manifest", "engine_bundle", "openfoam_bundle", "vtk_window", "log", "force_coefficients", "field_data"]),
        // A retained inventory is immutable history, not permission to serve a
        // cell after its private, current-campaign visibility has changed.
        sql`${results.status}='pending' AND ${results.currentResultAttemptId} IS NULL
          AND ${resultAttempts.status}='done' AND ${resultAttempts.converged} AND NOT ${resultAttempts.stalled}
          AND ${resultAttempts.regime}='urans' AND NOT ${resultAttempts.unsteady} AND ${resultAttempts.validForPolar}
          AND NOT EXISTS(SELECT FROM result_classifications c WHERE c.result_id=${results.id} OR c.result_attempt_id=${resultAttempts.id})
          AND NOT EXISTS(SELECT FROM result_canonical_selections s WHERE s.result_id=${results.id})
          AND NOT EXISTS(SELECT FROM progressive_cfd_evidence e WHERE e.result_attempt_id=${resultAttempts.id})
          AND NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses e WHERE e.source_result_attempt_id=${resultAttempts.id})
          AND NOT EXISTS(SELECT FROM progressive_polar_model_evidence e WHERE e.result_attempt_id=${resultAttempts.id})
          AND EXISTS(SELECT FROM progressive_cfd_attempts execution
            JOIN progressive_cfd_units unit ON unit.id=execution.unit_id AND unit.aoa_deg=${resultAttempts.aoaDeg}
            JOIN progressive_work work ON work.id=unit.work_id
            JOIN progressive_generations generation ON generation.id=work.generation_id
            JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
            JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
              AND campaign.current_plan_revision_id=generation.plan_revision_id
            JOIN sim_jobs job ON job.id=execution.sim_job_id AND job.campaign_id=campaign.id
            JOIN sync_sweep_promises promise ON promise.id=${retainedAttemptContours.promiseId}
              AND promise.registered_solver_id=${retainedAttemptContours.solverId}
              AND promise.source_instance_id=${retainedAttemptContours.sourceInstanceId}
            JOIN sync_api_settings settings ON settings.id=1 AND NOT settings.remote_solver_enabled
            WHERE execution.token=${retainedAttemptContours.executionToken} AND execution.sim_job_id=${retainedAttemptContours.simJobId}
              AND execution.sim_job_id=${resultAttempts.simJobId} AND execution.outcome<>'running'
              AND campaign.id=${retainedAttemptContours.campaignId} AND campaign.status NOT IN ('cancelled','archived')
              AND generation.retained_benchmark_campaign_id IS NULL AND NOT generation.benchmark_only
              AND job.status IN ('done','failed','cancelled') AND promise.status IN ('cancelled','expired','fulfilled')
              AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
              AND epoch.id::text=${retainedAttemptContours.ownership}->>'epochId'
              AND generation.id::text=${retainedAttemptContours.ownership}->>'generationId'
              AND unit.id::text=${retainedAttemptContours.ownership}->>'unitId'
              AND work.id::text=${retainedAttemptContours.ownership}->>'workId')`,
        sql`(${solverEvidenceArtifacts.airfoilId},${solverEvidenceArtifacts.simJobId},${solverEvidenceArtifacts.engineJobId},
          ${solverEvidenceArtifacts.engineCaseSlug},${solverEvidenceArtifacts.methodKey},${solverEvidenceArtifacts.solverImplementationId},
          ${solverEvidenceArtifacts.solverRuntimeBuildId},${solverEvidenceArtifacts.aoaDeg}) IS NOT DISTINCT FROM
          (${resultAttempts.airfoilId},${resultAttempts.simJobId},${resultAttempts.engineJobId},${resultAttempts.engineCaseSlug},
          ${resultAttempts.methodKey},${resultAttempts.solverImplementationId},${resultAttempts.solverRuntimeBuildId},${resultAttempts.aoaDeg})`,
      )).limit(1);
    if (!row) return null;
    const inventory = await exactInventory(db, { resultId, resultAttemptId: row.retained.resultAttemptId });
    if (!inventory) return null;
    if (inventory.scope.resultId !== row.artifact.resultId || inventory.scope.resultAttemptId !== row.artifact.resultAttemptId)
      throw new RetainedAttemptContourReadError(409, "Retained artifact owner is inconsistent");
    return { artifact: row.artifact, inventory };
  } catch (error) {
    return inventoryFailure(error);
  }
}

async function exactInventory(db: DB, scope: RetainedAttemptContourReadInput) {
  try {
    const inventory = await readRetainedAttemptContours(db, scope);
    if (inventory && (inventory.scope.resultId !== scope.resultId ||
        inventory.scope.resultAttemptId !== scope.resultAttemptId))
      throw new RetainedAttemptContourReadError(409, "Retained contour owner differs from the exact attempt");
    return inventory;
  } catch (error) {
    return inventoryFailure(error);
  }
}

/** Only the authenticated admin assembly calls this. Keep original paths,
 * metadata, receipt bodies and GCS locations in the isolated registry. See
 * security-assumptions.md: historical custody never grants public visibility,
 * canonical selection, acceptance, or a reopened promise. */
export async function retainedAttemptContourMedia(
  db: DB,
  scope: RetainedAttemptContourReadInput,
): Promise<Partial<Record<FieldId, FieldMedia>> | null> {
  try {
    const inventory = await exactInventory(db, scope);
    if (!inventory) return null;
    const media: Partial<Record<FieldId, FieldMedia>> = {};
    for (const attachment of inventory.attachments) {
      if (!identityValid(attachment.object) || attachment.object.remoteMediaId !== attachment.id ||
          attachment.object.sha256 !== attachment.sha256 || attachment.object.byteSize !== attachment.byteSize)
        throw new RetainedAttemptContourReadError(409, "Retained contour attachment identity is inconsistent");
      const url = retainedAttemptContourUrl(scope, attachment.id);
      media[attachment.field] = { field: attachment.field, kind: "image", url, imageUrl: url };
    }
    return media;
  } catch (error) {
    return inventoryFailure(error);
  }
}

/** Read exactly one already registered object. No bucket, key, generation or
 * origin URL comes from the browser; this never delegates to public media or
 * asks a solver to render missing bytes. Full verification precedes response. */
export async function readRetainedAttemptContourBytes(
  db: DB,
  scope: RetainedAttemptContourReadInput & { attachmentId: string },
): Promise<{ bytes: Buffer; field: FieldId; sha256: string } | null> {
  const inventory = await exactInventory(db, scope);
  const attachment = inventory?.attachments.find((candidate) => candidate.id === scope.attachmentId);
  if (!attachment) return null;
  const object = attachment.object;
  if (!identityValid(object) || object.remoteMediaId !== scope.attachmentId ||
      object.sha256 !== attachment.sha256 || object.byteSize !== attachment.byteSize)
    throw new RetainedAttemptContourReadError(409, "Retained contour attachment identity is inconsistent");
  const bucket = env.evidenceBucket?.trim();
  if (!bucket || object.bucket !== bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE === "remote-solver")
    throw new RetainedAttemptContourReadError(503, "Private retained contour storage is unavailable");

  const signal = AbortSignal.timeout(READ_TIMEOUT_MS);
  try {
    storage ??= new Storage({ retryOptions: { maxRetries: 2, totalTimeout: 30 } });
    const file = pinExactGcsGeneration(
      storage.bucket(bucket).file(object.objectKey, { generation: object.generation }),
      object.generation,
    );
    const [metadata] = await file.getMetadata({ timeout: READ_TIMEOUT_MS });
    signal.throwIfAborted();
    if (metadata.generation !== object.generation || String(metadata.size) !== String(object.byteSize) ||
        metadata.crc32c !== object.crc32c || metadata.contentType !== "image/png" || metadata.contentEncoding)
      throw new RetainedAttemptContourReadError(502, "Retained contour object identity verification failed");
    const stream = addAbortSignal(signal, file.createReadStream({ validation: "crc32c", decompress: false }));
    const hash = createHash("sha256"), crc = new CRC32C();
    const chunks: Buffer[] = [];
    let size = 0;
    try {
      for await (const raw of stream) {
        signal.throwIfAborted();
        const chunk = Buffer.from(raw);
        size += chunk.length;
        if (size > object.byteSize || size > MAX_PNG_BYTES)
          throw new RetainedAttemptContourReadError(502, "Retained contour exceeds its immutable byte bound");
        hash.update(chunk);
        crc.update(chunk);
        chunks.push(chunk);
      }
    } finally {
      stream.destroy();
    }
    signal.throwIfAborted();
    if (size !== object.byteSize || hash.digest("hex") !== object.sha256 || crc.toString() !== object.crc32c)
      throw new RetainedAttemptContourReadError(502, "Retained contour failed full byte verification");
    const bytes = Buffer.concat(chunks, size);
    // Import owns full PNG decoding. These bytes must also retain the exact
    // registered PNG header/dimensions after the complete digest check.
    if (bytes.length < 33 || !bytes.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex")) ||
        bytes.readUInt32BE(8) !== 13 || bytes.toString("ascii", 12, 16) !== "IHDR" ||
        bytes.readUInt32BE(16) !== 990 || bytes.readUInt32BE(20) !== 660)
      throw new RetainedAttemptContourReadError(502, "Retained contour PNG identity verification failed");
    return { bytes, field: attachment.field, sha256: object.sha256 };
  } catch (error) {
    if (error instanceof RetainedAttemptContourReadError) throw error;
    throw new RetainedAttemptContourReadError(503, "The exact retained contour bytes are unavailable");
  }
}
