import {
  FRAME_IMAGE_MAX_BYTES,
  FRAME_IMAGE_SOURCE_HEADER,
  frameImageSource,
  frameImageSourceHeader,
  type FrameImageCustodyReceipt,
  type FrameImageSource,
} from "@aerodb/core/frame-image-custody";
import {
  analysisContentHash,
  registeredWorkerArchiveOwner,
  type DB,
} from "@aerodb/db";
import { sql } from "drizzle-orm";
import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { isAbsolute, resolve, sep } from "node:path";
import { ownReadable } from "./owned-readable";
import { readArchiveBrokerResponse } from "./report-archive-broker-client";
import {
  prepareFrameImageCustody,
  readFrameImageCustody,
  recordFrameImageCustody,
  recheckFrameImageCustody,
  type FrameImageOwner,
} from "@aerodb/db/frame-image-custody";

export type WorkerRetirementFrameImageRow = {
  id: string;
  result_id: string;
  result_attempt_id: string;
  storage_key: string;
  mime_type: string;
  sha256: string;
  byte_size: number | string;
  engine_case_slug: string | null;
  aoa_deg: number | string | null;
  field: string | null;
  role: string | null;
  metadata: Record<string, unknown> | null;
};

export type WorkerRetirementFrameImage = {
  receipt: FrameImageCustodyReceipt;
  challengeId: string;
  readback: FrameImageCustodyReceipt & { challengeId: string };
};

export type WorkerRetirementFrameImageFile = {
  path: string;
  sha256: string;
  byteSize: number;
};
export type WorkerRetirementFrameImagePoint = {
  attemptId: string;
  resultId: string | null;
  pointSignature: string;
};
const MAX_TRANSFER_FILES = 512;
const MAX_TRANSFER_BYTES = 256 * 1024 * 1024;
const content = ({ verifiedAt: _at, ...object }: FrameImageCustodyReceipt["object"]) => object;

/** A bounded turn made authenticated progress but still has a missing tail.
 * Existing hub receipts make the next turn idempotent and allow it to advance
 * without authorizing local deletion from a partial set. */
export class WorkerFrameImageTransferBudget extends Error {
  constructor(
    readonly successfulFiles: number,
    readonly successfulBytes: number,
  ) {
    super("Frame image custody preparation reached its transfer budget");
    this.name = "WorkerFrameImageTransferBudget";
  }
}

export async function workerFrameImageSource(
  db: DB,
  executionId: string,
  artifactId: string,
): Promise<FrameImageSource> {
  const owner = await registeredWorkerArchiveOwner(db, executionId);
  const rows = await db.execute(sql`SELECT artifact.id,artifact.result_id,artifact.result_attempt_id,
    artifact.storage_key,artifact.sha256,artifact.byte_size,artifact.mime_type,artifact.engine_case_slug,
    artifact.aoa_deg,artifact.field,artifact.role,artifact.metadata,manifest.sha256 AS manifest_sha256,
    report.sequence,report.content_signature,association.point_content_signature
    FROM solver_evidence_artifacts artifact
    JOIN result_attempts attempt ON attempt.id=artifact.result_attempt_id AND attempt.result_id=artifact.result_id
    JOIN sim_jobs job ON job.id=attempt.sim_job_id AND job.id::text=attempt.engine_job_id AND job.engine_job_id=attempt.engine_job_id
      AND job.status IN ('done','failed','cancelled') AND job.engine_state IN ('completed','failed','cancelled')
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
    JOIN solver_evidence_artifacts manifest ON manifest.result_attempt_id=artifact.result_attempt_id
      AND manifest.result_id=artifact.result_id AND manifest.engine_job_id=job.id::text AND manifest.kind='manifest'
    JOIN progressive_worker_evidence_attempts association ON association.sim_job_id=job.id AND association.result_attempt_id=attempt.id
    JOIN progressive_worker_reports report ON report.sim_job_id=association.sim_job_id AND report.sequence=association.sequence
      AND report.acknowledged_at IS NOT NULL AND report.assignment_signature=${owner.envelope.contentSignature}
    JOIN progressive_worker_hub_receipts retained ON retained.sim_job_id=association.sim_job_id
      AND retained.sequence=association.sequence AND retained.result_attempt_id=association.result_attempt_id
      AND retained.point_content_signature=association.point_content_signature
    WHERE artifact.id=${artifactId}::uuid AND job.id=${executionId}::uuid AND artifact.kind='frame_image'`);
  if (rows.length !== 1) throw Error("No exact closed worker frame image source");
  const r = rows[0]!, metadata = r.metadata as Record<string, unknown> | null;
  if (typeof r.engine_case_slug !== "string" || typeof r.storage_key !== "string" ||
      typeof r.field !== "string" || r.aoa_deg === null || r.aoa_deg === undefined)
    throw Error("Frame image source metadata is incomplete");
  const frameIndex = Number(metadata?.frameIndex);
  const source = frameImageSource({
    version: 1,
    solverId: owner.envelope.solverId,
    sourceInstanceId: owner.workerInstance,
    promiseId: owner.envelope.promiseId,
    executionId,
    assignmentSignature: owner.envelope.contentSignature,
    sequence: Number(r.sequence),
    reportSignature: String(r.content_signature),
    pointSignature: String(r.point_content_signature),
    remoteResultId: String(r.result_id),
    remoteAttemptId: String(r.result_attempt_id),
    artifactId: String(r.id),
    caseSlug: String(r.engine_case_slug),
    aoaDeg: Number(r.aoa_deg),
    manifestSha256: String(r.manifest_sha256),
    path: String(r.storage_key),
    field: String(r.field),
    frameIndex,
    role: "frame_image",
    mimeType: "image/png",
    sha256: String(r.sha256),
    byteSize: Number(r.byte_size),
  });
  if (
    r.mime_type !== "image/png" ||
    r.role !== "frame_image" ||
    metadata?.frameIndex !== frameIndex ||
    !source.path.startsWith(`jobs/${executionId}/cases/${source.caseSlug}/`)
  )
    throw Error("Frame image source metadata differs from its registered artifact");
  return source;
}

function custodyUrl(base: string, source: FrameImageSource) {
  return `${base}/progressive-executions/${source.executionId}/frame-images/${source.artifactId}`;
}

function exactReceipt(value: unknown, source: FrameImageSource, started?: number): FrameImageCustodyReceipt {
  const r = value as FrameImageCustodyReceipt;
  if (
    !r || r.version !== 1 || analysisContentHash(frameImageSource(r.source)) !== analysisContentHash(source) ||
    r.sourceSha256 !== analysisContentHash(source) || r.object?.backend !== "gcs" ||
    typeof r.object.bucket !== "string" || !r.object.bucket ||
    r.object.objectKey !== `worker-frame-images/v1/sha256/${source.sha256.slice(0, 2)}/${source.sha256}` ||
    typeof r.object.generation !== "string" || !/^[1-9][0-9]{0,19}$/.test(r.object.generation) ||
    BigInt(r.object.generation) > 18_446_744_073_709_551_615n ||
    !/^[A-Za-z0-9+/]{6}==$/.test(r.object.crc32c) || r.object.mimeType !== "image/png" ||
    r.object.sha256 !== source.sha256 || r.object.byteSize !== source.byteSize ||
    !Number.isFinite(Date.parse(r.object.verifiedAt)) ||
    (started !== undefined && Date.parse(r.object.verifiedAt) < started - 60_000) ||
    Date.parse(r.object.verifiedAt) > Date.now() + 60_000
  )
    throw Error("Frame image acknowledgement differs from its exact source or fresh readback");
  return r;
}

async function responseReceipt(response: Response) {
  if (!response.ok) {
    await response.body?.cancel();
    throw Error(`Frame image custody request failed (${response.status})`);
  }
  return readArchiveBrokerResponse(response);
}

export async function readWorkerFrameImageCustody(db: DB, source: FrameImageSource, signal?: AbortSignal) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Frame image acknowledgement requires the registered worker");
  frameImageSource(source);
  const owner = await registeredWorkerArchiveOwner(db, source.executionId);
  const response = await fetch(custodyUrl(owner.baseUrl, source) + "/upload/receipt", {
    method: "POST",
    redirect: "error",
    signal: AbortSignal.any([AbortSignal.timeout(10_000), ...(signal ? [signal] : [])]),
    headers: {
      "x-xfoilfoam-solver-token": owner.authToken,
      "content-type": "application/json",
      [FRAME_IMAGE_SOURCE_HEADER]: frameImageSourceHeader(source),
    },
    body: JSON.stringify({ sourceSha256: analysisContentHash(source) }),
  });
  return exactReceipt(await responseReceipt(response), source);
}

export async function putWorkerFrameImageCustody(db: DB, mediaRoot: string, executionId: string, artifactId: string) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Frame image upload requires the registered worker");
  const source = await workerFrameImageSource(db, executionId, artifactId);
  const owner = await registeredWorkerArchiveOwner(db, executionId);
  const root = await realpath(mediaRoot), path = resolve(root, source.path);
  if (!path.startsWith(root + sep) || (await realpath(path)) !== path)
    throw Error("Frame image path leaves its exact local root");
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  let body: ReturnType<typeof ownReadable> | undefined;
  try {
    const before = await file.stat();
    if (!before.isFile() || before.size !== source.byteSize) throw Error("Frame image size changed");
    const hash = createHash("sha256"); let size = 0;
    for await (const chunk of file.createReadStream({ start: 0, autoClose: false })) {
      size += chunk.length;
      if (size > source.byteSize) throw Error("Frame image grew during verification");
      hash.update(chunk);
    }
    if (size !== source.byteSize || hash.digest("hex") !== source.sha256)
      throw Error("Frame image SHA-256 differs");
    const started = Date.now();
    body = ownReadable(file.createReadStream({ start: 0, end: size - 1, autoClose: false }));
    const response = await fetch(custodyUrl(owner.baseUrl, source), {
      method: "PUT", redirect: "error", signal: AbortSignal.timeout(10 * 60_000),
      headers: {
        "x-xfoilfoam-solver-token": owner.authToken,
        "content-type": "image/png", "content-length": String(size),
        [FRAME_IMAGE_SOURCE_HEADER]: frameImageSourceHeader(source),
      }, body: body.stream as unknown as RequestInit["body"], duplex: "half",
    } as RequestInit & { duplex: "half" });
    const receipt = exactReceipt(await responseReceipt(response), source, started);
    body.throwIfFailed();
    const after = await file.stat(), currentPath = await lstat(path);
    if (before.size !== after.size || before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs ||
        !currentPath.isFile() || currentPath.dev !== before.dev || currentPath.ino !== before.ino ||
        currentPath.size !== before.size || currentPath.mtimeMs !== before.mtimeMs || currentPath.ctimeMs !== before.ctimeMs ||
        (await realpath(path)) !== path ||
        analysisContentHash(await workerFrameImageSource(db, executionId, artifactId)) !== receipt.sourceSha256)
      throw Error("Frame image source changed during custody");
    return receipt;
  } finally {
    try { await body?.close(); } finally { await file.close(); }
  }
}

export async function verifyWorkerFrameImageCustody(db: DB, prior: FrameImageCustodyReceipt, signal?: AbortSignal) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Frame image verification requires the registered worker");
  const source = await workerFrameImageSource(db, prior.source.executionId, prior.source.artifactId);
  if (analysisContentHash(source) !== prior.sourceSha256) throw Error("Frame image source differs from its acknowledgement");
  const owner = await registeredWorkerArchiveOwner(db, source.executionId), challengeId = randomUUID(), started = Date.now();
  const response = await fetch(custodyUrl(owner.baseUrl, source) + "/upload/verify", {
    method: "POST", redirect: "error", signal: AbortSignal.any([AbortSignal.timeout(10 * 60_000), ...(signal ? [signal] : [])]),
    headers: {
      "x-xfoilfoam-solver-token": owner.authToken,
      "content-type": "application/json",
      [FRAME_IMAGE_SOURCE_HEADER]: frameImageSourceHeader(source),
    },
    body: JSON.stringify({ sourceSha256: prior.sourceSha256, generation: prior.object.generation, challengeId }),
  });
  const raw = await responseReceipt(response) as FrameImageCustodyReceipt & { challengeId: string };
  const fresh = exactReceipt(raw, source, started);
  if (raw.challengeId !== challengeId || analysisContentHash(content(fresh.object)) !== analysisContentHash(content(prior.object)) ||
      analysisContentHash(await workerFrameImageSource(db, source.executionId, source.artifactId)) !== prior.sourceSha256)
    throw Error("Frame image proof changed its source, challenge or immutable generation");
  return { ...fresh, challengeId };
}

function allowsPreparation(error: unknown) {
  return error instanceof Error && error.message === "Frame image custody request failed (409)";
}

export async function prepareWorkerRetirementFrameImages(
  db: DB,
  job: string,
  input: {
    rows: WorkerRetirementFrameImageRow[];
    files?: WorkerRetirementFrameImageFile[];
    points?: WorkerRetirementFrameImagePoint[];
    prior?: FrameImageCustodyReceipt[];
    transfer?: { mediaRoot: string };
    signal: AbortSignal;
  },
): Promise<WorkerRetirementFrameImage[]> {
  const { rows, files, points, prior, transfer, signal } = input;
  if (!rows.length || rows.length > 4096 || new Set(rows.map((r) => r.id)).size !== rows.length ||
      new Set(rows.map((r) => r.storage_key)).size !== rows.length ||
      (!files && !prior) || (transfer && (prior !== undefined || !files || !points || !isAbsolute(transfer.mediaRoot))))
    throw Error("Incomplete exact frame image retirement inventory");
  if (
    files &&
    (new Set(files.map((file) => file.path)).size !== files.length ||
      files.some(
        (file) =>
          !file.path ||
          !/^[a-f0-9]{64}$/.test(file.sha256) ||
          !Number.isSafeInteger(file.byteSize) ||
          file.byteSize <= 0,
      ))
  )
    throw Error("Invalid frame image native file inventory");
  if (
    points &&
    (new Set(points.map((point) => point.attemptId)).size !== points.length ||
      points.some(
        (point) =>
          !point.attemptId ||
          (point.resultId !== null && !point.resultId) ||
          !/^[a-f0-9]{64}$/.test(point.pointSignature),
      ))
  )
    throw Error("Invalid frame image scientific point inventory");
  const originals = files?.filter((f) => f.path.includes("/frames/"));
  if (originals && (originals.length !== rows.length || new Set(originals.map((f) => f.path)).size !== rows.length))
    throw Error("Frame image inventory differs from native files");
  if (prior && (prior.length !== rows.length || new Set(prior.map((p) => p.source.artifactId)).size !== rows.length))
    throw Error("Frame image inventory differs from retirement authority");
  const sources: FrameImageSource[] = [];
  for (const row of rows) {
    signal.throwIfAborted();
    const source = await workerFrameImageSource(db, job, row.id);
    const path = source.path.slice(`jobs/${job}/`.length), file = originals?.find((f) => f.path === path), point = points?.find((p) => p.attemptId === row.result_attempt_id);
    if (source.executionId !== job || source.artifactId !== row.id || source.path !== row.storage_key ||
        source.sha256 !== row.sha256 || source.byteSize !== Number(row.byte_size) || source.mimeType !== row.mime_type ||
        source.remoteResultId !== row.result_id || source.remoteAttemptId !== row.result_attempt_id ||
        source.field !== row.field || source.role !== row.role ||
        (originals && (!file || file.sha256 !== source.sha256 || file.byteSize !== source.byteSize)) ||
        (points && (!point || point.resultId !== source.remoteResultId || point.pointSignature !== source.pointSignature)))
      throw Error("Frame image differs from its acknowledged scientific source");
    sources.push(source);
  }
  const receipts: FrameImageCustodyReceipt[] = [];
  let copied = 0, bytes = 0;
  for (const source of sources) {
    signal.throwIfAborted();
    let receipt: FrameImageCustodyReceipt;
    try { receipt = await readWorkerFrameImageCustody(db, source, signal); }
    catch (error) {
      if (!transfer || !allowsPreparation(error)) throw error;
      if (copied >= MAX_TRANSFER_FILES || bytes + source.byteSize > MAX_TRANSFER_BYTES) {
        if (copied > 0) {
          throw new WorkerFrameImageTransferBudget(copied, bytes);
        }
        throw Error("Frame image custody preparation reached its transfer budget");
      }
      receipt = await putWorkerFrameImageCustody(db, transfer.mediaRoot, job, source.artifactId);
      copied++; bytes += source.byteSize;
    }
    const pinned = prior?.find((p) => p.source.artifactId === source.artifactId);
    if (prior && (!pinned || pinned.sourceSha256 !== receipt.sourceSha256 || analysisContentHash(content(pinned.object)) !== analysisContentHash(content(receipt.object))))
      throw Error("Frame image custody differs from retirement authority");
    receipts.push(receipt);
  }
  const result: WorkerRetirementFrameImage[] = [];
  for (const receipt of receipts) {
    signal.throwIfAborted();
    const readback = await verifyWorkerFrameImageCustody(db, receipt, signal);
    result.push({ receipt, challengeId: readback.challengeId, readback });
  }
  if (new Set(result.map((p) => p.challengeId)).size !== result.length) throw Error("Frame image challenges were repeated");
  return result;
}

export { prepareFrameImageCustody, readFrameImageCustody, recordFrameImageCustody, recheckFrameImageCustody, type FrameImageOwner };
