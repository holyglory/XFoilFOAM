import { createHash, randomUUID } from "node:crypto";
import { CRC32C } from "@google-cloud/storage";
import {
  RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX,
  type RetainedAttemptContourImageInput,
  type VerifiedRetainedAttemptContourObject,
} from "@aerodb/db/retained-attempt-contours";
import { canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import { HubWorkloadGcs, boundedHubBody } from "./hub-workload-gcs";
import { decodeRetainedContourPng, MAX_RETAINED_CONTOUR_PNG_BYTES } from "./retained-attempt-contour-png";
import { RetainedContourOperatorError } from "./retained-attempt-contour-error";

const CONTRACT = "retained-attempt-contours-v1";
const HASH = /^[a-f0-9]{64}$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;

export interface RetainedContourDestination {
  backend: "gcs";
  bucket: string;
  objectPrefix: typeof RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX;
  workloadIdentitySha256: string;
}

/** Server/operator-only interface. Never return object identities to a browser.
 * Browser downloads belong behind the existing requireAdmin exact-attempt API. */
export interface RetainedContourObjectStore {
  readonly destination: RetainedContourDestination;
  assertPrivate(): Promise<void>;
  putOriginal(image: RetainedAttemptContourImageInput, bytes: Buffer): Promise<VerifiedRetainedAttemptContourObject>;
  readOriginal(object: VerifiedRetainedAttemptContourObject): Promise<Buffer>;
}

function requireObject(condition: unknown, message: string): asserts condition {
  if (!condition) throw new RetainedContourOperatorError("private-storage-conflict", `Private retained contour storage: ${message}`);
}

function keyFor(hash: string) {
  requireObject(HASH.test(hash), "invalid original digest");
  return `${RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX}/sha256/${hash.slice(0, 2)}/${hash}`;
}

function checkBytes(bytes: Buffer, expected: { sha256: string; byteSize: number }) {
  requireObject(Number.isSafeInteger(expected.byteSize) && expected.byteSize > 0 &&
    expected.byteSize <= MAX_RETAINED_CONTOUR_PNG_BYTES && bytes.length === expected.byteSize &&
    createHash("sha256").update(bytes).digest("hex") === expected.sha256, "original bytes differ from inventory");
  decodeRetainedContourPng(bytes);
}

/** Uses the existing pinned hub metadata identity. No key files, signed URLs,
 * worker credentials, public ACLs, IAM mutations, deletion or overwrites. */
export class RetainedAttemptContourGcsStore extends HubWorkloadGcs implements RetainedContourObjectStore {
  readonly destination: RetainedContourDestination;

  constructor(bucket: string, hubAccount: string, request: typeof fetch = fetch) {
    super(bucket, hubAccount, request);
    this.destination = Object.freeze({ backend: "gcs" as const, bucket,
      objectPrefix: RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX,
      workloadIdentitySha256: createHash("sha256").update(hubAccount).digest("hex") });
  }

  async assertPrivate() {
    const url = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(this.bucket)}?fields=name,iamConfiguration`;
    const info = JSON.parse((await boundedHubBody(await this.call(url), 65536)).toString("utf8"));
    // "inherited" does not prove that the bucket is private. Refuse rather
    // than changing the bucket's controls or relying on object cache headers.
    requireObject(info.name === this.bucket && info.iamConfiguration?.uniformBucketLevelAccess?.enabled === true &&
      info.iamConfiguration?.publicAccessPrevention === "enforced", "bucket must already enforce private uniform access");
  }

  private async metadata(key: string, generation?: string) {
    return JSON.parse((await boundedHubBody(await this.call(this.url(key, generation).toString()), 65536)).toString("utf8")) as Record<string, unknown>;
  }

  private identity(metadata: Record<string, unknown>, expected: { objectKey: string; sha256: string; byteSize: number; generation?: string; crc32c?: string }) {
    const custom = metadata.metadata as Record<string, unknown> | undefined;
    const generation = metadata.generation;
    const crc32c = metadata.crc32c;
    requireObject(metadata.bucket === this.bucket && metadata.name === expected.objectKey &&
      typeof generation === "string" && GENERATION.test(generation) && BigInt(generation) <= 18446744073709551615n &&
      (!expected.generation || generation === expected.generation) &&
      typeof metadata.metageneration === "string" && GENERATION.test(metadata.metageneration) &&
      typeof crc32c === "string" && /^[A-Za-z0-9+/]{6}==$/.test(crc32c) && Buffer.from(crc32c, "base64").toString("base64") === crc32c &&
      (!expected.crc32c || crc32c === expected.crc32c) &&
      metadata.size === String(expected.byteSize) && metadata.contentType === "image/png" && !metadata.contentEncoding &&
      metadata.cacheControl === "private, no-store" && custom?.contract === CONTRACT &&
      custom.sha256 === expected.sha256 && custom.byteSize === String(expected.byteSize), "object metadata or pinned generation differs");
    return { generation, crc32c, metageneration: metadata.metageneration };
  }

  async putOriginal(image: RetainedAttemptContourImageInput, bytes: Buffer): Promise<VerifiedRetainedAttemptContourObject> {
    // Authenticate/decode the exact Buffer used as the HTTP body. There is no
    // filename reopen between validation and upload.
    bytes = Buffer.from(bytes);
    image = structuredClone(image);
    checkBytes(bytes, image);
    await this.assertPrivate();
    const objectKey = keyFor(image.sha256);
    let boundary: string;
    do { boundary = `retained-contour-${randomUUID()}`; } while (bytes.includes(boundary));
    const metadata = { name: objectKey, contentType: "image/png", cacheControl: "private, no-store",
      metadata: { contract: CONTRACT, sha256: image.sha256, byteSize: String(image.byteSize) } };
    const body = Buffer.concat([
      Buffer.from(`--${boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify(metadata)}\r\n--${boundary}\r\nContent-Type: image/png\r\n\r\n`),
      bytes, Buffer.from(`\r\n--${boundary}--\r\n`),
    ]);
    const url = `https://storage.googleapis.com/upload/storage/v1/b/${encodeURIComponent(this.bucket)}/o?uploadType=multipart&ifGenerationMatch=0`;
    const response = await this.call(url, { method: "POST", headers: { "Content-Type": `multipart/related; boundary=${boundary}` }, body });
    let stored: Record<string, unknown>;
    if (response.status === 412) {
      await response.body?.cancel();
      stored = await this.metadata(objectKey);
    } else {
      stored = JSON.parse((await boundedHubBody(response, 65536)).toString("utf8"));
    }
    const identity = this.identity(stored, { objectKey, sha256: image.sha256, byteSize: image.byteSize });
    const object: VerifiedRetainedAttemptContourObject = { remoteMediaId: image.remoteMediaId,
      backend: "gcs", bucket: this.bucket, objectKey, generation: identity.generation, crc32c: identity.crc32c,
      mimeType: "image/png", sha256: image.sha256, byteSize: image.byteSize, width: 990, height: 660, verifiedAt: new Date().toISOString() };
    const readback = await this.readOriginal(object);
    requireObject(readback.equals(bytes), "complete readback differs from the original upload");
    return { ...object, verifiedAt: new Date().toISOString() };
  }

  async readOriginal(object: VerifiedRetainedAttemptContourObject): Promise<Buffer> {
    object = structuredClone(object);
    requireObject(object.backend === "gcs" && object.bucket === this.bucket && object.objectKey === keyFor(object.sha256) &&
      typeof object.generation === "string" && GENERATION.test(object.generation) && BigInt(object.generation) <= 18446744073709551615n &&
      object.mimeType === "image/png" && object.width === 990 && object.height === 660 &&
      Number.isSafeInteger(object.byteSize) && object.byteSize > 0 && object.byteSize <= MAX_RETAINED_CONTOUR_PNG_BYTES,
    "read requires the exact isolated object identity");
    await this.assertPrivate();
    const before = this.identity(await this.metadata(object.objectKey, object.generation), object);
    const url = this.url(object.objectKey, object.generation);
    url.searchParams.set("alt", "media");
    const response = await this.call(url.toString());
    requireObject(!response.headers.get("content-encoding"), "encoded object response is not original PNG bytes");
    const bytes = await boundedHubBody(response, object.byteSize);
    checkBytes(bytes, object);
    const crc = new CRC32C();
    crc.update(bytes);
    requireObject(crc.toString() === object.crc32c, "full readback CRC32C mismatch");
    const after = this.identity(await this.metadata(object.objectKey, object.generation), object);
    requireObject(canonicalAnalysisJson(before) === canonicalAnalysisJson(after), "object metadata changed during readback");
    await this.assertPrivate();
    return bytes;
  }
}
