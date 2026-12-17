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
