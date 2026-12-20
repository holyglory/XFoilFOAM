/** Private native originals have their own identities, never rendition UUIDs.
 * The ordinary native replay authenticates the complete file roster against
 * the saved aggregate before constructing these bindings. No media row is
 * inserted or changed, and the existing registered custody API remains owner. */
import {
  originalMediaSource,
  originalMediaSourceHeader,
  ORIGINAL_MEDIA_SOURCE_HEADER,
  type OriginalMediaSource,
  type OriginalMediaCustodyReceipt,
} from "@aerodb/core/original-media-custody";
import { analysisContentHash, simJobs, type DB } from "@aerodb/db";
import { eq } from "drizzle-orm";
import { sql } from "drizzle-orm";
import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { resolve, sep } from "node:path";
import { workerOriginalMediaContext, readWorkerOriginalMediaCustody, readOriginalMediaMetadata,
  originalMediaResponseReceipt } from "./original-media-custody-client";
import { ownReadable } from "./owned-readable";
import { inRetirementPhase, retirementFailure, type RetirementPhase } from "./worker-retirement-diagnostics";

export type NativeMediaAggregate = {
  planSha256: string;
  scientificSha256: string;
  mediaSha256: string;
};
export type NativeMediaFile = { path: string; sha256: string; byteSize: number };
export type NativeOriginalBinding = {
  aggregate: NativeMediaAggregate;
  representativeMediaId: string;
  file: NativeMediaFile;
  source: OriginalMediaSource;
  legacy?: LegacyNativeOriginalAuthority;
};

/** A legacy stripped job has no closedProgressiveFiles aggregate. Its native
 * source identity is instead bound to the complete authenticated strip,
 * scientific point set and retained filesystem inventory. */
export type LegacyNativeOriginalAuthority = {
  inventorySha256: string;
  scientificSha256: string;
  originalStripSha256: string;
  strippedAt: string;
};

export function nativeOriginalSource(
  point: OriginalMediaSource,
  file: NativeMediaFile,
  aggregate: NativeMediaAggregate,
): OriginalMediaSource {
  const prefix = "jobs/" + point.executionId + "/";
  const angle = /^(.*\/a[0-9]+)\/(?:images\/|evidence\/scaled_media\/)/.exec(point.path)?.[1];
  if (!angle || !file.path.startsWith("cases/") ||
      !/^[a-f0-9]{64}$/.test(file.sha256) ||
      Object.keys(aggregate).sort().join(",") !== "mediaSha256,planSha256,scientificSha256" ||
      Object.values(aggregate).some(value => typeof value !== "string" || !/^[a-f0-9]{64}$/.test(value)) ||
      prefix + file.path !== angle + "/images/" + point.path.split("/").at(-1))
    throw Error("Native original is outside its exact signed point image");
  const identity = {
    ...point, path: prefix + file.path, sha256: file.sha256, byteSize: file.byteSize,
  };
  // An aggregate-bound artifact namespace, distinct from every registered
  // rendition UUID. The full aggregate also remains in the durable authority.
  const { mediaId: _rendition, ...native } = identity;
  const digest = analysisContentHash({ kind: "native-worker-original-v1", aggregate, source: native });
  const mediaId = digest.slice(0, 8) + "-" + digest.slice(8, 12) + "-8" + digest.slice(13, 16) +
    "-a" + digest.slice(17, 20) + "-" + digest.slice(20, 32);
  return originalMediaSource({ ...native, mediaId });
}

export function legacyNativeOriginalSource(
  point: OriginalMediaSource,
  file: NativeMediaFile,
  authority: LegacyNativeOriginalAuthority,
): OriginalMediaSource {
  const prefix = "jobs/" + point.executionId + "/";
  const angle = /^(.*\/a[0-9]+)\/(?:images\/|evidence\/scaled_media\/)/.exec(point.path)?.[1];
  if (!angle || !file.path.startsWith("cases/") ||
      !/^[a-f0-9]{64}$/.test(file.sha256) ||
      Object.keys(authority).sort().join(",") !==
        "inventorySha256,originalStripSha256,scientificSha256,strippedAt" ||
      Object.entries(authority).some(([key, value]) =>
        key.endsWith("Sha256")
          ? typeof value !== "string" || !/^[a-f0-9]{64}$/.test(value)
          : typeof value !== "string" || !value) ||
      prefix + file.path !== angle + "/images/" + point.path.split("/").at(-1))
    throw Error("Legacy native original is outside its exact signed point image");
  const identity = { ...point, path: prefix + file.path, sha256: file.sha256, byteSize: file.byteSize };
  const digest = analysisContentHash({
    kind: "legacy-closed-rans-native-original-v1", authority, source: (() => {
      const { mediaId: _rendition, ...native } = identity;
      return native;
    })(),
  });
  const mediaId = digest.slice(0, 8) + "-" + digest.slice(8, 12) + "-8" + digest.slice(13, 16) +
    "-a" + digest.slice(17, 20) + "-" + digest.slice(20, 32);
  return originalMediaSource({ ...identity, mediaId });
}

export async function assertNativeOriginalBinding(db: DB, binding: NativeOriginalBinding) {
  return (await nativeOriginalBindingContext(db, binding)).source;
}

async function nativeOriginalBindingContext(db: DB, binding: NativeOriginalBinding) {
  const source = originalMediaSource(binding.source);
  const { source: point, owner } = await workerOriginalMediaContext(db, source.executionId, binding.representativeMediaId);
  const expected = binding.legacy
    ? legacyNativeOriginalSource(point, binding.file, binding.legacy)
    : nativeOriginalSource(point, binding.file, binding.aggregate);
  if (binding.legacy) {
    const [job] = await db.execute(sql`SELECT stripped_at::text AS "strippedAt",strip_report
      FROM sim_jobs WHERE id=${source.executionId}::uuid`);
    const report = job?.strip_report;
    if (!report || typeof report !== "object" || Array.isArray(report))
      throw Error("Legacy native original strip authority is missing");
    const current = { ...(report as Record<string, unknown>) };
    delete current.legacyClosedRansRetirement;
    if (job?.strippedAt !== binding.legacy.strippedAt ||
        analysisContentHash({strippedAt: job?.strippedAt, report: current}) !== binding.legacy.originalStripSha256)
      throw Error("Legacy native original strip authority changed");
  } else {
    const [job] = await db.select({ strip: simJobs.stripReport }).from(simJobs)
      .where(eq(simJobs.id, source.executionId)).limit(1);
    const saved = (job?.strip as { closedProgressiveFiles?: NativeMediaAggregate } | undefined)?.closedProgressiveFiles;
    if (!saved || Object.entries(binding.aggregate).some(([key, value]) =>
      saved[key as keyof NativeMediaAggregate] !== value))
      throw Error("Native original replay aggregate changed");
  }
  if (analysisContentHash(expected) !== analysisContentHash(source) || source.mediaId === point.mediaId)
    throw Error("Native original differs from its aggregate and scientific identity");
  return { source, owner };
}

function url(base: string, source: OriginalMediaSource) {
  return base + "/progressive-executions/" + source.executionId + "/original-media/" + source.mediaId;
}
const pin = (receipt: OriginalMediaCustodyReceipt) => {
  const { verifiedAt: _at, ...object } = receipt.object;
  return analysisContentHash({ ...receipt, object });
};
async function response(response: Response, phase: RetirementPhase) {
  return await originalMediaResponseReceipt(response, phase) as OriginalMediaCustodyReceipt & { challengeId?: string };
}
function fresh(
  value: OriginalMediaCustodyReceipt,
  acknowledged: OriginalMediaCustodyReceipt,
  source: OriginalMediaSource,
  started: number,
  phase: RetirementPhase = "fresh-verification",
) {
  if (value?.object?.generation !== acknowledged.object.generation)
    throw retirementFailure(phase, "generation-mismatch", "Native original custody changed its source, generation or fresh readback");
  if (value.version !== 1 || analysisContentHash(originalMediaSource(value.source)) !== analysisContentHash(source) ||
      value.sourceSha256 !== analysisContentHash(source) || pin(value) !== pin(acknowledged) ||
      !Number.isFinite(Date.parse(value.object.verifiedAt)) ||
      Date.parse(value.object.verifiedAt) < started - 60_000 ||
      Date.parse(value.object.verifiedAt) > Date.now() + 60_000)
    throw retirementFailure(phase, "receipt-mismatch", "Native original custody changed its source, generation or fresh readback");
  return value;
}

/** Authenticate the physical file before a roster transfer and again before PUT. */
async function openNativeOriginal(mediaRoot: string, source: OriginalMediaSource, signal?: AbortSignal) {
  const root = await realpath(mediaRoot), path = resolve(root, source.path);
  if (!path.startsWith(root + sep) || await realpath(path) !== path)
    throw retirementFailure("local-ownership", "local-ownership", "Native original path leaves its exact local root");
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const before = await file.stat();
    if (!before.isFile() || before.nlink !== 1 || before.size !== source.byteSize)
      throw retirementFailure("local-ownership", "source-changed", "Native original file identity changed");
    const digest = createHash("sha256");
    let size = 0;
    for await (const chunk of file.createReadStream({ start: 0, autoClose: false })) {
      signal?.throwIfAborted();
      size += chunk.length;
      if (size > source.byteSize) throw retirementFailure("local-ownership", "source-changed", "Native original grew during verification");
      digest.update(chunk);
    }
    const current = await lstat(path);
    if (size !== source.byteSize || digest.digest("hex") !== source.sha256)
      throw retirementFailure("local-ownership", "source-changed", "Native original SHA-256 differs");
    if (!current.isFile() || current.nlink !== 1 || before.dev !== current.dev || before.ino !== current.ino ||
        before.size !== current.size || before.mtimeMs !== current.mtimeMs || before.ctimeMs !== current.ctimeMs ||
        await realpath(path) !== path)
      throw retirementFailure("local-ownership", "source-changed", "Native original changed during verification");
    return { file, before, path };
  } catch (error) {
    await file.close();
    throw error;
  }
}

export async function preflightNativeOriginalMedia(
  mediaRoot: string, binding: NativeOriginalBinding, signal: AbortSignal,
) {
  const { file } = await openNativeOriginal(mediaRoot, binding.source, signal);
  await file.close();
}

/** One create-only transfer. Admission/retries stay with the existing custody
 * protocol and its caller; this interface never retries or retargets a receipt. */
export async function putNativeOriginalMediaCustody(
  db: DB, mediaRoot: string, binding: NativeOriginalBinding, signal?: AbortSignal,
) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Native original custody requires the registered worker");
  const { source, owner } = await inRetirementPhase("source", () => nativeOriginalBindingContext(db, binding));
  const { file, before, path } = await openNativeOriginal(mediaRoot, source, signal);
  let body: ReturnType<typeof ownReadable> | undefined;
  try {
    const size = source.byteSize;
    const started = Date.now();
    body = ownReadable(file.createReadStream({ start: 0, end: size - 1, autoClose: false }));
    const uploadBody = body.stream;
    const raw = await response(await inRetirementPhase("upload", () => fetch(url(owner.baseUrl, source), {
      method: "PUT", redirect: "error", signal: AbortSignal.timeout(10 * 60_000),
      headers: { "x-xfoilfoam-solver-token": owner.authToken, "content-type": "application/octet-stream",
        "content-length": String(size), [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source) },
      body: uploadBody as unknown as RequestInit["body"], duplex: "half",
    } as RequestInit & { duplex: "half" })), "upload");
    body.throwIfFailed();
    // Reuse the existing receipt reader's complete source/object validation.
    const acknowledged = await readWorkerOriginalMediaCustody(db, source, signal);
    const receipt = fresh(raw, acknowledged, source, started, "upload");
    const after = await file.stat(), current = await lstat(path);
    if (!current.isFile() || current.nlink !== 1 || before.dev !== current.dev || before.ino !== current.ino ||
        before.size !== after.size || before.size !== current.size ||
        before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs ||
        before.mtimeMs !== current.mtimeMs || before.ctimeMs !== current.ctimeMs ||
        await realpath(path) !== path ||
        analysisContentHash(await assertNativeOriginalBinding(db, binding)) !== receipt.sourceSha256)
      throw retirementFailure("upload", "source-changed", "Native original source changed during custody");
    return receipt;
  } finally {
    try { await body?.close(); } finally { await file.close(); }
  }
}

export async function verifyNativeOriginalMediaCustody(
  db: DB, binding: NativeOriginalBinding, prior: OriginalMediaCustodyReceipt, signal: AbortSignal,
) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Native original custody requires the registered worker");
  const { source, owner } = await inRetirementPhase("source", () => nativeOriginalBindingContext(db, binding));
  if (analysisContentHash(source) !== prior.sourceSha256)
    throw retirementFailure("fresh-verification", "source-changed", "Native original differs from its acknowledgement");
  const challengeId = randomUUID(), started = Date.now();
  const raw = await response(await readOriginalMediaMetadata(url(owner.baseUrl, source) + "/upload/verify", {
    method: "POST", redirect: "error",
    signal: AbortSignal.any([signal, AbortSignal.timeout(10 * 60_000)]),
    headers: { "x-xfoilfoam-solver-token": owner.authToken, "content-type": "application/json",
      [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source) },
    body: JSON.stringify({ sourceSha256: prior.sourceSha256, generation: prior.object.generation, challengeId }),
  }, "fresh-verification"), "fresh-verification");
  // The challenge is outside the immutable receipt pin.
  const { challengeId: observed, ...receipt } = raw;
  fresh(receipt, prior, source, started);
  if (observed !== challengeId)
    throw retirementFailure("fresh-verification", "challenge-mismatch", "Native original changed its source or fresh challenge");
  if (analysisContentHash(await assertNativeOriginalBinding(db, binding)) !== prior.sourceSha256)
    throw retirementFailure("fresh-verification", "source-changed", "Native original changed its source or fresh challenge");
  return { ...receipt, challengeId };
}
