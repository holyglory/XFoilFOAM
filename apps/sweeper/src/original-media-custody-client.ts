import {
  originalMediaSource,
  originalMediaSourceHeader,
  ORIGINAL_MEDIA_SOURCE_HEADER,
  ORIGINAL_MEDIA_RECEIPT_LOOKUP_LIMIT,
  type OriginalMediaCustodyReceipt,
  type OriginalMediaSource,
} from "@aerodb/core/original-media-custody";
import {
  analysisContentHash,
  registeredWorkerArchiveOwner,
  type DB,
} from "@aerodb/db";
import { sql } from "drizzle-orm";
import { setTimeout as delay } from "node:timers/promises";
import { registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { resolve, sep } from "node:path";
import { ownReadable } from "./owned-readable";
import { readArchiveBrokerResponse } from "./report-archive-broker-client";
import { inRetirementPhase, markRetirementFailure, retirementFailure, type RetirementPhase } from "./worker-retirement-diagnostics";

/** Load the actual original row, not a hub presentation variant or a rounded
 * physical lookup. This function never mutates or retires worker state. */
export async function workerOriginalMediaSource(
  db: DB,
  executionId: string,
  mediaId: string,
): Promise<OriginalMediaSource> {
  return (await workerOriginalMediaContext(db, executionId, mediaId)).source;
}

/** One source check and its authenticated transport owner, used only for that
 * operation's request. The post-I/O source check still loads current state. */
export async function workerOriginalMediaContext(db: DB, executionId: string, mediaId: string) {
  const { owner, sources } = await loadMediaSources(db, executionId, [mediaId]);
  return { owner, source: sources[0]! };
}

/** Initial inventory only. Never carry the transport owner across an upload
 * or a challenge. Each request and post-I/O check still loads current state. */
export async function workerOriginalMediaSources(
  db: DB, executionId: string, mediaIds: readonly string[], signal: AbortSignal,
): Promise<OriginalMediaSource[]> {
  return (await loadMediaSources(db, executionId, mediaIds, signal)).sources;
}

async function loadMediaSources(db: DB, executionId: string, mediaIds: readonly string[], signal?: AbortSignal) {
  signal?.throwIfAborted();
  if (!mediaIds.length || mediaIds.length > 256 || new Set(mediaIds).size !== mediaIds.length)
    throw retirementFailure("source", "source-changed", "Invalid worker media inventory");
  const owner = await registeredWorkerArchiveOwner(db, executionId);
  signal?.throwIfAborted();
  const selector = mediaIds.length === 1 ? sql`media.id=${mediaIds[0]}::uuid` :
    sql`media.id IN (${sql.join(mediaIds.map(id => sql`${id}::uuid`), sql`,`)})`;
  const rows =
    await db.execute(sql`SELECT media.id,media.result_id,media.result_attempt_id,media.storage_key,
    media.sha256,media.byte_size,media.mime_type,attempt.aoa_deg,attempt.engine_case_slug,
    report.sequence,report.content_signature,report.assignment_signature,association.point_content_signature,retained.receipt
    FROM result_media media
    JOIN result_attempts attempt ON attempt.id=media.result_attempt_id AND attempt.result_id=media.result_id
    JOIN sim_jobs job ON job.id=attempt.sim_job_id AND job.id::text=attempt.engine_job_id AND job.engine_job_id=attempt.engine_job_id
      AND job.status IN ('done','failed','cancelled') AND job.engine_state IN ('completed','failed','cancelled')
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
    JOIN progressive_worker_evidence_attempts association ON association.sim_job_id=job.id AND association.result_attempt_id=attempt.id
    JOIN progressive_worker_reports report ON report.sim_job_id=association.sim_job_id AND report.sequence=association.sequence
      AND report.acknowledged_at IS NOT NULL AND report.assignment_signature=${owner.envelope.contentSignature}
    JOIN progressive_worker_hub_receipts retained ON retained.sim_job_id=association.sim_job_id
      AND retained.sequence=association.sequence AND retained.result_attempt_id=association.result_attempt_id
      AND retained.point_content_signature=association.point_content_signature
    WHERE ${selector} AND job.id=${executionId}::uuid LIMIT ${mediaIds.length + 1}`);
  signal?.throwIfAborted();
  // A duplicate association could mask a missing member even at the exact
  // requested count. Bind by ID and restore the caller's transfer order.
  const byId = new Map(rows.map(row => [String(row.id), row]));
  if (rows.length !== mediaIds.length || byId.size !== mediaIds.length)
    throw retirementFailure("source", "source-changed", "No exact closed worker media source");
  const sources = mediaIds.map(id => {
    const row = byId.get(id.toLowerCase());
    if (!row) throw retirementFailure("source", "source-changed", "No exact closed worker media source");
    return checkedMediaSource(owner, executionId, row);
  });
  return { owner, sources };
}

function checkedMediaSource(
  owner: Awaited<ReturnType<typeof registeredWorkerArchiveOwner>>,
  executionId: string, r: Record<string, unknown>,
) {
  const receipt = r.receipt as Record<string, unknown>;
  if (
    !receipt ||
    receipt.version !== 1 ||
    receipt.kind !== "retained-progressive-attempt" ||
    receipt.executionId !== executionId ||
    receipt.sequence !== Number(r.sequence) ||
    receipt.pointContentSignature !== r.point_content_signature ||
    receipt.remoteResultId !== r.result_id ||
    receipt.remoteResultAttemptId !== r.result_attempt_id
  )
    throw retirementFailure("source", "source-changed", "Original worker media differs from its retained hub receipt");
  return originalMediaSource({
    version: 1,
    solverId: owner.envelope.solverId,
    sourceInstanceId: owner.workerInstance,
    promiseId: owner.envelope.promiseId,
    executionId,
    assignmentSignature: owner.envelope.contentSignature,
    sequence: Number(r.sequence),
    reportSignature: String(r.content_signature),
    pointSignature: receipt.pointContentSignature,
    remoteResultId: String(r.result_id),
    remoteAttemptId: String(r.result_attempt_id),
    mediaId: String(r.id),
    caseSlug: String(r.engine_case_slug),
    aoaDeg: Number(r.aoa_deg),
    path: String(r.storage_key),
    sha256: r.sha256,
    byteSize: Number(r.byte_size),
    mimeType: r.mime_type,
  });
}
function custodyUrl(base: string, s: OriginalMediaSource) {
  return `${base}/progressive-executions/${s.executionId}/original-media/${s.mediaId}`;
}
export function exactReceipt(
  value: unknown,
  source: OriginalMediaSource,
  started?: number,
  phase: RetirementPhase = "receipt",
): OriginalMediaCustodyReceipt {
  const r = value as OriginalMediaCustodyReceipt;
  if (
    !r ||
    r.version !== 1 ||
    analysisContentHash(originalMediaSource(r.source)) !==
      analysisContentHash(source) ||
    r.sourceSha256 !== analysisContentHash(source) ||
    r.object?.backend !== "gcs" ||
    typeof r.object.bucket !== "string" ||
    !r.object.bucket ||
    r.object.objectKey !==
      `worker-original-media/v1/sha256/${source.sha256.slice(0, 2)}/${source.sha256}` ||
    typeof r.object.generation !== "string" ||
    !/^[1-9][0-9]{0,19}$/.test(r.object.generation) ||
    BigInt(r.object.generation) > 18_446_744_073_709_551_615n ||
    !/^[A-Za-z0-9+/]{6}==$/.test(r.object.crc32c) ||
    r.object.sha256 !== source.sha256 ||
    r.object.byteSize !== source.byteSize ||
    r.object.mimeType !== source.mimeType ||
    !Number.isFinite(Date.parse(r.object.verifiedAt)) ||
    (started !== undefined &&
      Date.parse(r.object.verifiedAt) < started - 60_000) ||
    Date.parse(r.object.verifiedAt) > Date.now() + 60_000
  )
    throw retirementFailure(phase, "receipt-mismatch",
      "Original media acknowledgement differs from its exact source or fresh readback",
    );
  return r;
}
const ORIGINAL_MEDIA_ADMISSION_MAX_REPLAYS = 8;
const ORIGINAL_MEDIA_ADMISSION_MAX_RETRY_AFTER_MS = 30_000;
type MediaResponseContext = { phase: RetirementPhase; code?: "admission-replay-limit" | "admission-wait-limit";
  httpStatus: number; admissionReplays: number; admissionWaitMs: number };
const mediaResponses = new WeakMap<Response, MediaResponseContext>();

// Only retry read-only requests the hub explicitly rejected *before*
// admission. Keep the same challenge, source, generation and absolute
// deadline. Uploads and ambiguous cloud/transport failures stay single-shot.
export async function readOriginalMediaMetadata(
  url: string,
  request: RequestInit & { method: "POST"; body: string; signal: AbortSignal },
  phase: "receipt" | "fresh-verification" = "receipt",
): Promise<Response> {
  if (request.method !== "POST")
    throw retirementFailure(phase, "protocol", "Original media metadata admission requires a read-only POST");
  let replays = 0;
  let retryAfterTotalMs = 0;
  let lastStatus: number | undefined;
  try {
    for (;;) {
      request.signal.throwIfAborted();
      lastStatus = undefined;
      const response = await fetch(url, request);
      lastStatus = response.status;
      const context: MediaResponseContext = { phase, httpStatus: response.status,
        admissionReplays: replays, admissionWaitMs: retryAfterTotalMs };
      mediaResponses.set(response, context);
      const wait = await registeredArchiveAdmissionDelay(response);
      if (wait === null) return response;
      await response.body?.cancel();
      if (replays >= ORIGINAL_MEDIA_ADMISSION_MAX_REPLAYS) {
        context.code = "admission-replay-limit";
        return response;
      }
      if (retryAfterTotalMs + wait > ORIGINAL_MEDIA_ADMISSION_MAX_RETRY_AFTER_MS) {
        context.code = "admission-wait-limit";
        return response;
      }
      replays++;
      retryAfterTotalMs += wait;
      await delay(wait, undefined, { signal: request.signal });
    }
  } catch (error) {
    throw markRetirementFailure(error, { phase, ...(lastStatus ? { httpStatus: lastStatus } : {}),
      admissionReplays: replays, admissionWaitMs: retryAfterTotalMs });
  }
}

export async function originalMediaResponseReceipt(response: Response, phase: RetirementPhase = "receipt") {
  const context: Partial<MediaResponseContext> & { phase: RetirementPhase; httpStatus: number } =
    mediaResponses.get(response) ?? { phase, httpStatus: response.status };
  if (!response.ok) {
    await response.body?.cancel();
    throw markRetirementFailure(Error(`Original media custody request failed (${response.status})`), {
      ...context, code: context.code ?? ([401, 403].includes(response.status) ? "authentication"
        : response.status === 503 ? "http-503" : response.status === 409 ? "source-changed" : "http-error"),
    });
  }
  return inRetirementPhase(context.phase, () => readArchiveBrokerResponse(response));
}

/** Load the immutable hub acknowledgement through the authenticated evidence
 * push lane. This is intentionally not fresh cloud proof, and cannot create
 * custody for a missing original. */
export async function readWorkerOriginalMediaCustody(
  db: DB,
  source: OriginalMediaSource,
  signal?: AbortSignal,
): Promise<OriginalMediaCustodyReceipt> {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error(
      "Original media acknowledgement requires the registered worker",
    );
  originalMediaSource(source);
  const owner = await registeredWorkerArchiveOwner(db, source.executionId);
  return readOriginalMediaAcknowledgement(source, owner, signal);
}

/** Load the current registered source and transport owner together. The Hub
 * still performs its full current authority check for this single receipt. */
export async function readCurrentWorkerOriginalMediaCustody(
  db: DB, executionId: string, mediaId: string, signal: AbortSignal,
) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Original media acknowledgement requires the registered worker");
  const { source, owner } = await workerOriginalMediaContext(db, executionId, mediaId);
  return readOriginalMediaAcknowledgement(source, owner, signal);
}

async function readOriginalMediaAcknowledgement(
  source: OriginalMediaSource,
  owner: Awaited<ReturnType<typeof registeredWorkerArchiveOwner>>,
  signal?: AbortSignal,
) {
  const response = await readOriginalMediaMetadata(
    custodyUrl(owner.baseUrl, source) + "/upload/receipt",
    {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.any([
        // A cold signed report can take seconds to authenticate. The caller's
        // retirement budget/cancellation still caps this individual request.
        AbortSignal.timeout(75_000),
        ...(signal ? [signal] : []),
      ]),
      headers: {
        "x-xfoilfoam-solver-token": owner.authToken,
        "content-type": "application/json",
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
      },
      body: JSON.stringify({ sourceSha256: analysisContentHash(source) }),
    },
  );
  return exactReceipt(await originalMediaResponseReceipt(response), source);
}

/** Bounded acknowledgement discovery, never fresh proof. An older hub's absent
 * collection route falls back to the existing single-source contract. Faults,
 * malformed/oversize responses and per-source failures never trigger fallback. */
export async function readWorkerOriginalMediaCustodies(
  db: DB,
  raw: OriginalMediaSource[],
  signal: AbortSignal,
): Promise<(OriginalMediaCustodyReceipt | Error)[] | null> {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Original media acknowledgement requires the registered worker");
  const sources = raw.map(originalMediaSource), first = sources[0];
  if (!first || sources.length > ORIGINAL_MEDIA_RECEIPT_LOOKUP_LIMIT ||
      new Set(sources.map(s => s.mediaId)).size !== sources.length ||
      new Set(sources.map(s => s.path)).size !== sources.length ||
      sources.some(s => s.executionId !== first.executionId || s.solverId !== first.solverId ||
        s.sourceInstanceId !== first.sourceInstanceId))
    throw Error("Invalid bounded original media lookup");
  const owner = await registeredWorkerArchiveOwner(db, first.executionId);
  const response = await readOriginalMediaMetadata(
    `${owner.baseUrl}/progressive-executions/${first.executionId}/original-media/upload/receipts`,
    {
      method: "POST", redirect: "error",
      signal: AbortSignal.any([signal, AbortSignal.timeout(75_000)]),
      headers: { "x-xfoilfoam-solver-token": owner.authToken, "content-type": "application/json" },
      body: JSON.stringify({ sources: sources.map(source => ({ source, sourceSha256: analysisContentHash(source) })) }),
    },
  );
  if (response.status === 404) {
    await response.body?.cancel();
    signal.throwIfAborted();
    return null;
  }
  const result = await originalMediaResponseReceipt(response) as { version: number; items: Record<string, unknown>[] };
  if (!result || result.version !== 1 || !Array.isArray(result.items) || result.items.length !== sources.length)
    throw Error("Original media lookup differs from its exact inventory");
  return result.items.map((item, index) => {
    const source = sources[index]!;
    if (!item || item.sourceSha256 !== analysisContentHash(source))
      throw Error("Original media lookup differs from its exact source");
    if (item.status === 200) return exactReceipt(item.receipt, source);
    if ((item.status !== 409 && item.status !== 503) || Object.hasOwn(item, "receipt"))
      throw Error("Invalid original media lookup outcome");
    return markRetirementFailure(Error(`Original media custody request failed (${item.status})`), {
      ...mediaResponses.get(response), phase: "receipt", code: item.status === 503 ? "receipt-item-held" : "source-changed",
      httpStatus: response.status, itemStatus: item.status,
    });
  });
}

export async function putWorkerOriginalMediaCustody(
  db: DB,
  mediaRoot: string,
  executionId: string,
  mediaId: string,
): Promise<OriginalMediaCustodyReceipt> {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Original media upload requires the registered worker");
  const { source, owner } = await workerOriginalMediaContext(db, executionId, mediaId);
  const root = await realpath(mediaRoot),
    path = resolve(root, source.path);
  if (!path.startsWith(root + sep) || (await realpath(path)) !== path)
    throw Error("Original media path leaves its exact local root");
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  let body: ReturnType<typeof ownReadable> | undefined;
  try {
    const before = await file.stat();
    if (!before.isFile() || before.size !== source.byteSize)
      throw Error("Original worker media size changed");
    const hash = createHash("sha256");
    let size = 0;
    for await (const chunk of file.createReadStream({
      start: 0,
      autoClose: false,
    })) {
      size += chunk.length;
      if (size > source.byteSize)
        throw Error("Original worker media grew during verification");
      hash.update(chunk);
    }
    if (size !== source.byteSize || hash.digest("hex") !== source.sha256)
      throw Error("Original worker media SHA-256 differs");
    const started = Date.now();
    body = ownReadable(
      file.createReadStream({ start: 0, end: size - 1, autoClose: false }),
    );
    const response = await fetch(custodyUrl(owner.baseUrl, source), {
      method: "PUT",
      redirect: "error",
      signal: AbortSignal.timeout(10 * 60_000),
      headers: {
        "x-xfoilfoam-solver-token": owner.authToken,
        "content-type": "application/octet-stream",
        "content-length": String(size),
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
      },
      body: body.stream as unknown as RequestInit["body"],
      duplex: "half",
    } as RequestInit & { duplex: "half" });
    const receipt = exactReceipt(
      await originalMediaResponseReceipt(response, "upload"),
      source,
      started,
      "upload",
    );
    body.throwIfFailed();
    const after = await file.stat();
    const currentPath = await lstat(path);
    if (
      before.size !== after.size ||
      before.mtimeMs !== after.mtimeMs ||
      before.ctimeMs !== after.ctimeMs ||
      !currentPath.isFile() ||
      currentPath.dev !== before.dev ||
      currentPath.ino !== before.ino ||
      currentPath.size !== before.size ||
      currentPath.mtimeMs !== before.mtimeMs ||
      currentPath.ctimeMs !== before.ctimeMs ||
      (await realpath(path)) !== path ||
      analysisContentHash(
        await workerOriginalMediaSource(db, executionId, mediaId),
      ) !== receipt.sourceSha256
    )
      throw retirementFailure("upload", "source-changed", "Original worker media source changed during custody");
    return receipt;
  } finally {
    try {
      await body?.close();
    } finally {
      await file.close();
    }
  }
}

/** A new nonce and a full hub read of the recorded generation on every call.
 * This is proof for a later cleanup caller, never permission to delete here. */
export async function verifyWorkerOriginalMediaCustody(
  db: DB,
  prior: OriginalMediaCustodyReceipt,
  signal?: AbortSignal,
): Promise<OriginalMediaCustodyReceipt & { challengeId: string }> {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Original media verification requires the registered worker");
  const { source, owner } = await workerOriginalMediaContext(
    db,
    prior.source.executionId,
    prior.source.mediaId,
  );
  if (analysisContentHash(source) !== prior.sourceSha256)
    throw retirementFailure("fresh-verification", "source-changed", "Original media source differs from its acknowledgement");
  const challengeId = randomUUID(),
    started = Date.now();
  const response = await readOriginalMediaMetadata(
    custodyUrl(owner.baseUrl, source) + "/upload/verify",
    {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.any([
        AbortSignal.timeout(10 * 60_000),
        ...(signal ? [signal] : []),
      ]),
      headers: {
        "x-xfoilfoam-solver-token": owner.authToken,
        "content-type": "application/json",
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
      },
      body: JSON.stringify({
        sourceSha256: prior.sourceSha256,
        generation: prior.object.generation,
        challengeId,
      }),
    },
    "fresh-verification",
  );
  const raw = (await originalMediaResponseReceipt(
    response,
    "fresh-verification",
  )) as OriginalMediaCustodyReceipt & { challengeId: string };
  const fresh = exactReceipt(raw, source, started, "fresh-verification");
  const content = ({
    verifiedAt: _verifiedAt,
    ...rest
  }: OriginalMediaCustodyReceipt["object"]) => rest;
  if (raw.challengeId !== challengeId)
    throw retirementFailure("fresh-verification", "challenge-mismatch",
      "Fresh original media proof changed its source, challenge or immutable generation");
  if (fresh.object.generation !== prior.object.generation)
    throw retirementFailure("fresh-verification", "generation-mismatch",
      "Fresh original media proof changed its source, challenge or immutable generation");
  if (
    analysisContentHash(content(fresh.object)) !==
      analysisContentHash(content(prior.object)) ||
    analysisContentHash(
      await workerOriginalMediaSource(db, source.executionId, source.mediaId),
    ) !== prior.sourceSha256
  )
    throw retirementFailure("fresh-verification", "source-changed",
      "Fresh original media proof changed its source, challenge or immutable generation",
    );
  return { ...fresh, challengeId };
}
