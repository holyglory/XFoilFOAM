import { readProgressiveAssignment } from "./progressive-assignment-read";
import {
  ArchiveAdmissionBusy,
  assertOrdinaryRegisteredCustody,
  assertRegisteredCheckpointReleased,
} from "./registered-retention-owner";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import { createHash } from "node:crypto";
import { posix } from "node:path";
import { EngineError } from "@aerodb/engine-client";
import { canonicalRemoteHubBaseUrl, frameImageSource, type FrameImageCustodyReceipt, type FrameImageObject } from "@aerodb/core";
import {
  analysisContentHash,
  canonicalAnalysisJson,
  registeredWorkerArchiveOwner,
  verifyProgressiveEvidenceCustodyReceipt,
  verifyProgressiveRemoteExecution,
  workerEvidenceDeliverySettled,
  type DB,
  type ProgressiveCancelledPartialAuthority,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import type { Sql } from "@aerodb/db/client";
import { CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE } from "@aerodb/db/online-partial-indexes";
import { sql, type SQL } from "drizzle-orm";
import {
  knownTerminalRankForeignOwner,
  normalizedTerminalRankIndexExpression,
  terminalRankInventoryIndexes,
  terminalRankPathReaders,
  terminalRankReferenceIndexes,
} from "./terminal-rank-reference-contracts";
import { configuredControlPlaneToken, configuredDeploymentRole } from "./config";
import { affirmClosedWorkingFileEpoch } from "./closed-working-file-epoch";
import { WorkerFrameImageTransferBudget } from "./frame-image-custody-client";
import {
  openProgressiveArchive,
  preflightProgressiveArchive,
  verifyProgressiveArchiveResponse,
} from "./progressive-archive-reclaim";
import { progressiveReportedPointSources } from "@aerodb/db/progressive-remote-report";
import { setTimeout as delay } from "node:timers/promises";

const CLOSED_PROGRESSIVE_ARCHIVE_ADMISSION_PASSES = 3;
const CLOSED_WORKER_RETENTION_LEASE_PREFIX =
  "airfoils-pro:closed-worker-retention:v1:";

export class ClosedWorkerRetentionBusy extends Error {
  constructor() {
    super("Closed worker retention is already running for this job");
  }
}

/**
 * Coordinate one complete closed-worker operation across processes without
 * holding a transaction or database row/table lock over archive or native I/O.
 * The reserved session is deliberately supplied by a separate pool: callers
 * using a one-slot work pool must never reserve that pool's only connection.
 */
export async function withClosedWorkerRetentionLease<T>(
  rawSql: Sql | undefined,
  job: string,
  signal: AbortSignal,
  operation: () => Promise<T>,
): Promise<T> {
  if (!rawSql) return operation();
  signal.throwIfAborted();
  const session = await rawSql.reserve();
  const leaseKey = CLOSED_WORKER_RETENTION_LEASE_PREFIX + job;
  let acquired = false;
  let backendId: number | null = null;
  let failure: unknown;
  try {
    signal.throwIfAborted();
    const [lease] = await session`
      SELECT pg_try_advisory_lock(hashtextextended(${leaseKey},0)) AS acquired,
        pg_backend_pid() AS pid`;
    if (lease?.acquired !== true) throw new ClosedWorkerRetentionBusy();
    acquired = true;
    backendId = Number(lease.pid);
    if (!Number.isSafeInteger(backendId) || backendId <= 0)
      throw Error("Closed worker retention lease omitted its session identity");
    signal.throwIfAborted();
    return await operation();
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    let releaseError: unknown;
    if (acquired) {
      try {
        const [released] = await session`
          SELECT pg_backend_pid() AS pid,
            pg_advisory_unlock(hashtextextended(${leaseKey},0)) AS released`;
        if (
          Number(released?.pid) !== backendId ||
          released?.released !== true
        )
          releaseError = Error(
            "Closed worker retention lease was lost before release",
          );
      } catch (error) {
        releaseError = error;
      }
    }
    try {
      session.release();
    } finally {
      // Preserve the operation's real custody/authority failure. A successful
      // operation must prove that its cross-process lease was released.
      if (releaseError !== undefined && failure === undefined)
        throw Error("Closed worker retention lease could not be released");
    }
  }
}

type ClosedProgressiveArchiveAdmissionWait = (
  retryAfterMs: number,
  signal: AbortSignal,
) => Promise<void>;

const waitForClosedProgressiveArchiveAdmission: ClosedProgressiveArchiveAdmissionWait = (
  retryAfterMs,
  signal,
) => delay(retryAfterMs, undefined, { signal });

/** Retry only the pre-body archive admission phase for long-lived closed-job
 * restore/adoption. The underlying reader already owns one bounded four-request
 * pass; a final busy response is the only point that can safely start another
 * pass. The caller's signal remains the sole operation deadline, and the
 * returned stream is handed to its consumer without another retry boundary. */
export async function withClosedProgressiveArchiveAdmissionRetry<T>(
  open: () => Promise<T>,
  signal: AbortSignal,
  wait: ClosedProgressiveArchiveAdmissionWait =
    waitForClosedProgressiveArchiveAdmission,
): Promise<T> {
  for (
    let pass = 0;
    pass < CLOSED_PROGRESSIVE_ARCHIVE_ADMISSION_PASSES;
    pass += 1
  ) {
    signal.throwIfAborted();
    try {
      return await open();
    } catch (error) {
      if (
        !(error instanceof ArchiveAdmissionBusy) ||
        pass + 1 >= CLOSED_PROGRESSIVE_ARCHIVE_ADMISSION_PASSES
      )
        throw error;
      await wait(error.retryAfterMs, signal);
    }
  }
  throw new Error("Closed progressive archive admission retry loop exhausted");
}

type HistoricalReceipt = {
  sim_job_id: string;
  sequence: number;
  point_content_signature: string;
  report_signature: string;
  solver_id: string;
  source_instance_id: string;
  promise_id: string;
  assignment_signature: string;
  stop_signature: string;
  stored_sha256: string;
  stored_bytes: number;
  tar_sha256: string;
  tar_bytes: number;
  manifest_sha256: string;
  manifest_bytes: number;
  manifest_set_sha256: string;
  bundled_file_count: number;
  zstd_level: number;
  bucket: string;
  object_key: string;
  generation: string;
  crc32c: string;
  verified_at: string;
};
export interface ClosedProgressiveManifest {
  directory: string;
  catalogSha256: string;
  manifestSha256: string;
  manifestByteSize: number;
  brokeredUploadId?: string;
  generation: string;
  receiptHmac?: string;
  historicalRaw?: HistoricalReceipt;
  keepMedia?: KeptImage[];
  /** Separate custody for frame_image evidence excluded from the engine bundle.
   * This is a retention proof field and never changes evidence_manifest.json. */
  frameImages?: ClosedProgressiveFrameImage[];
  regime?: "urans";
}

export type ClosedProgressiveFrameImage = {
  artifactId: string;
  path: string;
  sha256: string;
  byteSize: number;
  manifestSha256: string;
  field: string;
  frameIndex: number;
  object: FrameImageObject;
};

export type ClosedProgressiveNativeOwner = { jobs: [string, string]; job: [string, string]; lock: [string, string] };
export type VerifiedArchiveRestore = {
  manifestSha256: string; memberSetSha256: string; memberCount: number; sample: MediaFile;
};
type AutomaticVerification = {
  state: "awaiting-readback" | "verified"; owner: ClosedProgressiveNativeOwner; restoreSha256: string; verifiedAt?: string;
};

export interface ClosedProgressiveReadback {
  restored?: VerifiedArchiveRestore;
  historicalPointSignature?: string;
  verifiedMember?: MediaFile | null;
  brokeredUploadId?: string;
  generation: string;
  storedSha256: string;
  storedByteSize: number;
  verifiedAt: string;
}

type PreservedTree = { directory: string; treeSha256: string; entries: number; files: number;
  byteSize: number; allocatedBytes: number };
type PreservedSolver = PreservedTree & {
  linkedContinuation?: {jobId: string; caseSlug: string; sharedFiles: number; otherLinks: number; pathSetSha256: string};
} & ({ sample: MediaFile; startupWitness?: never; startupCase?: never } |
     { sample?: never; startupWitness: MediaFile; startupCase?: PreservedTree });

/** Present only for the explicitly signed standalone startup preservation path. */
export type ClosedProgressiveReclaimScope = { startupOnly: true };

export interface ClosedProgressiveReclaimResponse {
  startupOnly?: true;
  nativeOwner?: ClosedProgressiveNativeOwner;
  preservedSolver?: PreservedSolver;
  job_id: string;
  state: "absent" | "planned" | "reclaimed";
  replayed?: boolean;
  mediaFiles?: MediaFile[];
  workingPaths?: string[];
  workingFilesSha256?: string;
  historicalPathsSha256?: string;
  historicalSamples?: Record<string, MediaFile | null>;
  plannedAllocatedBytes?: number;
  allocation?: {
    fileAllocatedBytes: number;
    netAttributedAllocatedBytes?: number;
    filesystemFreeDelta?: number;
  } | null;
  plan: string | null;
  bytes: number;
  files: number;
}

/** A separate native plan; it never replaces ordinary working-file custody. */
export interface ClosedTerminalRankScratchResponse extends Omit<ClosedProgressiveReclaimResponse, "preservedSolver" | "startupOnly"> {
  version: 1;
  purpose: "closed-hz-terminal-rank-scratch-v1";
  status: "planned" | "reclaimed";
  preservedSolver: { directory: string };
  rankScratchPaths: string[];
  workingPathsSha256: string;
  plannedAllocatedBytes: number;
  remainingFiles: number;
  unlinkedAllocatedBytesThisRun?: number;
}

/** A post-close rank plan consumes only the completed ordinary retention
 * receipt. It never owns a preserved solver or changes that receipt. */
export interface ClosedPostCloseRankScratchResponse extends Omit<ClosedProgressiveReclaimResponse, "preservedSolver"> {
  version: 2;
  purpose: "closed-hz-post-close-rank-scratch-v1";
  status: "planned" | "reclaimed";
  ordinaryPlanSha256: string;
  rankScratchPaths: string[];
  workingPathsSha256: string;
  plannedAllocatedBytes: number;
  remainingFiles: number;
  unlinkedAllocatedBytesThisRun?: number;
}

export interface ClosedProgressiveBackend {
  restoreArchive?(job: string, manifest: ClosedProgressiveManifest, remote: ProgressiveEvidenceCustodyReceipt["remote"],
                  body: ReadableStream<Uint8Array>, signal: AbortSignal): Promise<VerifiedArchiveRestore>;
  reclaimClosedProgressiveFiles(
    jobId: string,
    manifests: ClosedProgressiveManifest[],
    expectedPlan?: string,
    readbacks?: ClosedProgressiveReadback[],
    signal?: AbortSignal,
    scope?: ClosedProgressiveReclaimScope,
  ): Promise<ClosedProgressiveReclaimResponse>;
  reclaimClosedTerminalRankScratch?(
    jobId: string,
    manifests: ClosedProgressiveManifest[],
    expectedPlan?: string,
    readbacks?: ClosedProgressiveReadback[],
    signal?: AbortSignal,
  ): Promise<ClosedTerminalRankScratchResponse>;
  reclaimClosedPostCloseRankScratch?(
    jobId: string,
    manifests: ClosedProgressiveManifest[],
    expectedPlan?: string,
    readbacks?: ClosedProgressiveReadback[],
    signal?: AbortSignal,
  ): Promise<ClosedPostCloseRankScratchResponse>;
}

type KeptImage = {
  currentImage?: MediaFile & { id: string; attemptId: string; legend: Record<string, unknown> | null };
  noncurrent?: true;
  regime?: "urans";
  // Omitted only for the original instantaneous-PNG contract. Keeping that
  // spelling preserves already-issued native plans and media receipts.
  kind?: "image" | "video";
  role?: "instantaneous" | "mean";
  mimeType?: "image/png" | "video/mp4";
  id: string;
  resultId: string;
  attemptId: string;
  slug: string;
  path: string;
  field: string;
  evidenceSha256: string;
  sha256: string;
  byteSize: number;
  rowSha256: string;
  engineUrl: string | null;
  legend: Record<string, unknown> | null;
};
type MediaFile = { path: string; sha256: string; byteSize: number };

function keptMediaType(row: KeptImage) {
  if (row.kind === undefined && row.role === undefined && row.mimeType === undefined)
    return { kind: "image", role: "instantaneous", mimeType: "image/png" } as const;
  if (row.kind === "image" && (row.role === "instantaneous" || row.role === "mean") && row.mimeType === "image/png")
    return { kind: row.kind, role: row.role, mimeType: row.mimeType };
  if (row.kind === "video" && row.role === "instantaneous" && row.mimeType === "video/mp4")
    return { kind: row.kind, role: row.role, mimeType: row.mimeType };
  throw Error("Unknown or incomplete retained media kind, role or MIME type");
}

function keptMediaName(row: KeptImage) {
  const media = keptMediaType(row);
  if (!/^[a-z][a-z0-9_]*$/.test(row.field)) throw Error("Invalid retained media field");
  return row.field + (media.kind === "video" ? ".mp4" : media.role === "mean" ? "_mean.png" : ".png");
}

function unaccountedMedia(media: readonly KeptImage[]) {
  return media.length
    ? sql`AND m.id NOT IN (${sql.join(
        media.map((m) => sql`${m.id}::uuid`),
        sql`,`,
      )})`
    : sql``;
}

/** Select exact media identities through the attempt and immediate job-path
 * indexes before joining back to the full result_media rows. UNION preserves
 * one row when both ownership sources identify the same media. */
export function registeredMediaIds(
  jobId: string,
  owned = sql`(SELECT id FROM result_attempts WHERE sim_job_id=${jobId}::uuid OR engine_job_id=${jobId})`,
) {
  const prefix = `jobs/${jobId}/`;
  return sql`(
    SELECT owned_m.id
    FROM result_media owned_m
    WHERE owned_m.result_attempt_id IN ${owned}
    UNION
    SELECT path_m.id
    FROM result_media path_m
    WHERE starts_with(path_m.storage_key,'jobs/')
      AND split_part(path_m.storage_key,'/',2)=${jobId}
      AND path_m.storage_key LIKE ${prefix + "%"}
  )`;
}

// A named keep-set covers both attempt-owned rows and paths below the job, including rows with broken ownership.
// The ordinary scanner never supplies an exemption.
async function registeredImages(
  db: DB,
  jobId: string,
  lock: boolean,
  checkPriorOwner: boolean,
): Promise<KeptImage[]> {
  const prefix = `jobs/${jobId}/`;
  const owned = sql`(SELECT id FROM result_attempts WHERE sim_job_id=${jobId}::uuid OR engine_job_id=${jobId})`;
  const selectedMediaIds = registeredMediaIds(jobId, owned);
  if (lock) {
    await db.execute(
      sql`SELECT r.id FROM results r WHERE r.id IN (SELECT result_id FROM result_attempts WHERE id IN ${owned}) ORDER BY r.id FOR UPDATE`,
    );
    await db.execute(
      sql`SELECT a.id FROM result_attempts a WHERE a.id IN ${owned} ORDER BY a.id FOR UPDATE`,
    );
    await db.execute(
      sql`SELECT m.id FROM ${selectedMediaIds} owned_ids
        JOIN result_media m ON m.id=owned_ids.id ORDER BY m.id FOR SHARE OF m`,
    );
    await db.execute(
      sql`SELECT s.id FROM field_color_scales s WHERE s.id IN
        (SELECT owned_m.color_scale_id FROM ${selectedMediaIds} owned_ids
          JOIN result_media owned_m ON owned_m.id=owned_ids.id)
        ORDER BY s.id FOR SHARE OF s`,
    );
  }
  // A superseded RANS point uses the same exact current-result challenge as URANS;
  // the original media row remains the keep-set entry and the selected row is only a separate proof.
  const rows =
    await db.execute(sql`SELECT m.id,m.result_id AS "resultId",m.result_attempt_id AS "attemptId",f.slug, m.engine_url AS "engineUrl",
    substring(m.storage_key from ${prefix.length + 1}::int) AS path,m.field,m.sha256,m.byte_size::float8 AS "byteSize",m.evidence_sha256 AS "evidenceSha256",
    encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') AS "rowSha256",
    CASE WHEN s.id IS NOT NULL THEN jsonb_build_object('mode','track','vmin',coalesce(m.scale_vmin,s.vmin),'vmax',coalesce(m.scale_vmax,s.vmax),
      'policy',coalesce(m.scale_policy,s.scale_policy),'version',coalesce(m.color_scale_version,s.version),'status',s.status) END AS legend,
    CASE WHEN shown.id IS NOT NULL THEN jsonb_build_object('id',shown.id,'attemptId',picked.id,
      'path',shown.storage_key,'sha256',shown.sha256,'byteSize',shown.byte_size,
      'legend',CASE WHEN ss.id IS NOT NULL THEN jsonb_build_object('mode','track','vmin',coalesce(shown.scale_vmin,ss.vmin),
        'vmax',coalesce(shown.scale_vmax,ss.vmax),'policy',coalesce(shown.scale_policy,ss.scale_policy),
        'version',coalesce(shown.color_scale_version,ss.version),'status',ss.status) END) END AS current_image,
    a.regime AS source_regime,m.kind AS source_kind,m.role AS source_role,m.mime_type AS source_mime,
    retained_custody.noncurrent,
    (a.sim_job_id=${jobId}::uuid AND a.engine_job_id=${jobId} AND a.result_id=m.result_id AND a.regime IN ('rans','urans')
     AND (r.current_result_attempt_id=a.id OR shown.id IS NOT NULL OR (retained_custody.noncurrent
       AND m.kind='image' AND m.role='instantaneous' AND m.mime_type='image/png'))
     AND m.storage_key LIKE ${prefix + "%"}
     AND ((m.kind='image' AND m.role IN ('instantaneous','mean') AND m.mime_type='image/png')
       OR (m.kind='video' AND m.role='instantaneous' AND m.mime_type='video/mp4'))
     AND m.sha256~'^[a-f0-9]{64}$' AND m.byte_size>0 AND m.evidence_sha256~'^[a-f0-9]{64}$' AND m.field IS NOT NULL AND f.slug IS NOT NULL
     AND NOT EXISTS(SELECT 1 FROM result_media_storage_bindings b WHERE b.result_media_id=m.id)
     AND NOT EXISTS(SELECT 1 FROM result_media_storage_uploads u WHERE u.result_media_id=m.id)) AS ok
    FROM ${selectedMediaIds} owned_ids JOIN result_media m ON m.id=owned_ids.id
    LEFT JOIN result_attempts a ON a.id=m.result_attempt_id LEFT JOIN results r ON r.id=m.result_id
    LEFT JOIN result_attempts picked ON ${checkPriorOwner}::boolean AND a.regime IN ('rans','urans') AND picked.id=r.current_result_attempt_id
      AND picked.result_id=m.result_id AND picked.airfoil_id=a.airfoil_id AND picked.sim_job_id<>a.sim_job_id
      AND picked.engine_job_id=picked.sim_job_id::text
    LEFT JOIN result_media shown ON m.kind='image' AND m.role='instantaneous' AND m.mime_type='image/png'
      AND shown.result_attempt_id=picked.id AND shown.result_id=picked.result_id AND shown.field=m.field
      AND shown.kind='image' AND shown.role='instantaneous' AND shown.mime_type='image/png' AND shown.byte_size BETWEEN 1 AND 134217728
      AND shown.sha256~'^[a-f0-9]{64}$' AND shown.storage_key LIKE 'jobs/'||picked.engine_job_id||'/%'
    LEFT JOIN field_color_scales ss ON ss.id=shown.color_scale_id
    LEFT JOIN airfoils f ON f.id=a.airfoil_id LEFT JOIN field_color_scales s ON s.id=m.color_scale_id
    LEFT JOIN LATERAL (SELECT ${noncurrentFastRansCustodySql(sql`a.id`)} AS noncurrent OFFSET 0) retained_custody ON true
    ORDER BY m.id LIMIT 257`);
  if (rows.length > 256) throw Error("The named job exceeds 256 registered media files");
  if (rows.some((r) => r.ok !== true) || new Set(rows.map((r) => r.id)).size !== rows.length)
    throw Error(
      "Keep-set requires a bounded inventory of exact current-job PNG/MP4 media rows",
    );
  return rows.map(({ ok, source_regime, source_kind, source_role, source_mime, current_image, noncurrent, ...r }) => ({
    ...r, ...(current_image ? { currentImage: current_image } : {}), ...(source_regime === "urans" ? { regime: "urans" } : {}),
    ...(noncurrent ? { noncurrent: true } : {}),
    ...(source_kind === "image" && source_role === "instantaneous" ? {} : {
      kind: source_kind, role: source_role, mimeType: source_mime,
    }),
  } as unknown as KeptImage));
}

export async function assertWorkingPathsUnreferenced(
  db: DB,
  id: string,
  paths: readonly string[],
  allowedFramePaths: readonly string[] = [],
) {
  if (!paths.length) return;
  if (
    paths.some(
      (p) =>
        !p.startsWith("cases/") ||
        p.split("/").some((s) => !s || s === "." || s === ".."),
    )
  )
    throw Error("Invalid candidate working paths");
  // One snapshot covers the entire signed plan, including a URANS window
  // with thousands of fields. Bind the path list once instead of expanding
  // four independent lists of SQL parameters.
  const keys = sql`(SELECT key FROM planned)`;
  const frameExclusion = allowedFramePaths.length
    ? sql`AND NOT (kind='frame_image' AND storage_key IN (${sql.join(
        allowedFramePaths.map((path) => sql`${"jobs/" + id + "/" + path}`),
        sql`, `,
      )}))`
    : sql``;
  const [row] =
    await db.execute(sql`WITH planned AS MATERIALIZED (
      SELECT ${"jobs/" + id + "/"}::text || path AS key FROM jsonb_array_elements_text(${JSON.stringify(paths)}::jsonb) AS files(path)
    ) SELECT EXISTS (SELECT 1 FROM result_media WHERE storage_key IN ${keys})
    OR EXISTS(SELECT 1 FROM solver_evidence_artifacts WHERE storage_key IN ${keys}
      ${frameExclusion})
    OR EXISTS(SELECT 1 FROM field_render_cache WHERE storage_key IN ${keys})
    OR EXISTS(SELECT 1 FROM remote_asset_references WHERE local_storage_key IN ${keys} OR cached_storage_key IN ${keys}) AS referenced`);
  if (row?.referenced !== false)
    throw Error(
      "A proposed working file still has a live artifact or media path reference",
    );
}

async function readStoredFile(
  url: URL,
  file: MediaFile,
  signal: AbortSignal,
  mime = "image/png",
) {
  const r = await fetch(url, {
    signal,
    redirect: "error",
    headers: { accept: mime || "*/*", "accept-encoding": "identity" },
  });
  if (
    !r.ok ||
    !r.body ||
    (mime && r.headers.get("content-type")?.split(";")[0] !== mime) ||
    r.headers.get("content-length") !== String(file.byteSize)
  ) {
    await r.body?.cancel();
    throw Error("File route did not return its stored identity");
  }
  let length = 0;
  const hash = createHash("sha256");
  for await (const bytes of r.body as unknown as AsyncIterable<Uint8Array>) {
    length += bytes.length;
    if (length > file.byteSize) throw Error("File exceeded its stored size");
    hash.update(bytes);
  }
  if (length !== file.byteSize || hash.digest("hex") !== file.sha256)
    throw Error("File route returned different bytes");
}

type DisplayedImages = Record<string, {
  kind?: string; url?: string; imageUrl?: string; meanUrl?: string; videoUrl?: string; scale?: unknown;
  id?: string; resultId?: string; resultAttemptId?: string; mimeType?: string; sha256?: string;
  byteSize?: number; evidenceSha256?: string; imageId?: string; meanId?: string; videoId?: string;
  imageMimeType?: string; meanMimeType?: string; videoMimeType?: string;
}>;

async function readImageDetail(api: string, m: KeptImage, signal: AbortSignal, priorAttempt = false) {
  const url = new URL(`/api/airfoils/${encodeURIComponent(m.slug)}/sim`, api);
  url.searchParams.set("resultId", m.resultId);
  if (priorAttempt) url.searchParams.set("resultAttemptId", m.attemptId);
  const r = await fetch(url, { signal, redirect: "error" });
  if (!r.ok && !(priorAttempt && r.status === 404)) {
    await r.body?.cancel();
    throw Error("Stored point detail is unavailable");
  }
  if (!r.body) throw Error("Stored point detail has no body");
  const parts: Uint8Array[] = [];
  let size = 0;
  for await (const part of r.body as unknown as AsyncIterable<Uint8Array>) {
    size += part.length;
    if (size > 2 * 1024 ** 2) throw Error("Stored point detail exceeded the media-proof byte bound");
    parts.push(part);
  }
  const detail = JSON.parse(Buffer.concat(parts).toString("utf8")) as {
    resultId?: string; media?: DisplayedImages; error?: string;
  };
  if (priorAttempt && r.status === 404 && detail.error === "no solved OpenFOAM result for this point")
    return null;
  if (!r.ok || detail.resultId !== m.resultId || !detail.media) throw Error("Stored point detail changed owner or lost media");
  return detail.media;
}

function checkDisplayedImage(shown: DisplayedImages, field: string, id: string, legend: KeptImage["legend"]) {
  const entry = shown[field];
  const stable = `/api/result-media/${id}`;
  if (!entry || entry.kind !== "image" || (entry.url !== stable && entry.imageUrl !== stable) ||
      canonicalAnalysisJson(entry.scale ?? null) !== canonicalAnalysisJson(legend))
    throw Error("Displayed media link or color legend changed");
}

function checkDisplayedPlayback(shown: DisplayedImages, rows: KeptImage[]) {
  const first = rows[0]!;
  const entry = shown[first.field];
  const image = rows.find(row => keptMediaType(row).kind === "image" && keptMediaType(row).role === "instantaneous");
  const mean = rows.find(row => keptMediaType(row).role === "mean");
  const video = rows.find(row => keptMediaType(row).kind === "video");
  const primary = video ?? image ?? mean!;
  if (!entry || entry.kind !== keptMediaType(primary).kind || entry.id !== primary.id ||
      entry.url !== `/api/result-media/${primary.id}` || entry.resultId !== primary.resultId ||
      entry.resultAttemptId !== primary.attemptId || entry.mimeType !== keptMediaType(primary).mimeType ||
      entry.sha256 !== primary.sha256 || entry.byteSize !== primary.byteSize || entry.evidenceSha256 !== primary.evidenceSha256 ||
      rows.some(row => canonicalAnalysisJson(entry.scale ?? null) !== canonicalAnalysisJson(row.legend)))
    throw Error("Displayed media link or color legend changed");
  for (const [url, id, mime, row] of [
    ["imageUrl", "imageId", "imageMimeType", image],
    ["meanUrl", "meanId", "meanMimeType", mean],
    ["videoUrl", "videoId", "videoMimeType", video],
  ] as const) {
    if (row ? entry[url] !== `/api/result-media/${row.id}` || entry[id] !== row.id ||
        entry[mime] !== keptMediaType(row).mimeType :
        entry[url] !== undefined || entry[id] !== undefined || entry[mime] !== undefined)
      throw Error("Displayed media link or color legend changed");
  }
}

async function readKeptMedia(
  id: string,
  media: KeptImage[],
  plan: ClosedProgressiveReclaimResponse,
  signal: AbortSignal,
  historical = false,
) {
  if (
    !Array.isArray(plan.mediaFiles) ||
    plan.mediaFiles.length > 512 ||
    (historical
      ? !/^[a-f0-9]{64}$/.test(plan.historicalPathsSha256 ?? "")
      : !Array.isArray(plan.workingPaths) ||
        plan.workingPaths.length !== plan.files)
  )
    throw Error(
      "Native peer omitted the protected media or working-file inventory",
    );
  const expectedPaths = new Map<string, string>();
  const nativeMedia = new Map<string, string>();
  const registered = new Set<string>();
  for (const row of media) {
    const type = keptMediaType(row);
    const suffix = "/evidence/scaled_media/";
    const prefixLength = row.path.lastIndexOf(suffix);
    const name = keptMediaName(row);
    const nativeSuffix = "/images/" + name;
    const base = prefixLength >= 0 ? row.path.slice(0, prefixLength) :
      row.path.endsWith(nativeSuffix) ? row.path.slice(0, -nativeSuffix.length) : null;
    if (!base || !row.path.endsWith("/" + name)) throw Error("Registered media is outside its signed point media directories");
    const native = base + nativeSuffix;
    if (expectedPaths.has(row.path) || expectedPaths.has(native)) throw Error("Overlapping registered point images");
    const identity = JSON.stringify([row.attemptId, row.field, type.kind, type.role]);
    if (registered.has(identity)) throw Error("Ambiguous registered point media role");
    registered.add(identity);
    expectedPaths.set(native, type.mimeType);
    expectedPaths.set(row.path, type.mimeType);
    nativeMedia.set(native, type.mimeType);
  }
  for (const file of plan.mediaFiles) {
    const previous = /^(cases\/.+)\/evidence\/scaled_media\/default_v1_zoom2\/v[0-9]+\/([^/]+)$/.exec(file.path);
    const mime = previous ? nativeMedia.get(previous[1] + "/images/" + previous[2]) : undefined;
    if (mime) expectedPaths.set(file.path, mime);
  }
  if (
    plan.mediaFiles.length !== expectedPaths.size ||
    plan.mediaFiles.some((file) => !expectedPaths.has(file.path)) ||
    (!historical &&
      (new Set(plan.workingPaths).size !== plan.files ||
        plan.workingPaths!.some((path) => expectedPaths.has(path))))
  )
    throw Error(
      "Protected image/working-file inventory is incomplete or overlaps",
    );
  const api = "http://node-api:4000";
  const engine = new URL(process.env.ENGINE_URL ?? "http://api:8000");
  const files = new Map<string, MediaFile>();
  let totalBytes = 0;
  for (const f of plan.mediaFiles) {
    if (
      files.has(f.path) ||
      !f.path.startsWith("cases/") ||
      f.path.split("/").some((s) => !s || s === "." || s === ".." || s.includes("\\")) ||
      !/^[a-f0-9]{64}$/.test(f.sha256) ||
      !Number.isSafeInteger(f.byteSize) ||
      f.byteSize <= 0
    )
      throw Error("Invalid protected native media identity");
    totalBytes += f.byteSize;
    if (totalBytes > 128 * 1024 ** 2) throw Error("Retained media inventory exceeds the bounded byte budget");
    files.set(f.path, f);
  }
  for (const f of plan.mediaFiles) {
    const path = f.path.split("/").map(encodeURIComponent).join("/");
    const mime = expectedPaths.get(f.path)!;
    await readStoredFile(new URL(`/jobs/${id}/files/${path}`, engine), f, signal, mime);
    await readStoredFile(new URL(`/api/media/jobs/${id}/${path}`, api), f, signal, mime);
  }
  const results = new Map<string, DisplayedImages>();
  const priorDetails = new Map<string, DisplayedImages | null>();
  const priorVisibility: Record<string, boolean> = {};
  if (media.reduce((bytes, row) => bytes + (row.currentImage?.byteSize ?? 0), 0) > 128 * 1024 ** 2)
    throw Error("Current image inventory exceeds the bounded byte budget");
  for (const m of media) {
    const file = files.get(m.path);
    if (!file || m.sha256 !== file.sha256 || m.byteSize !== file.byteSize)
      throw Error("Database and native image inventories differ");
    if (m.engineUrl) {
      const expected = new URL(
        `/jobs/${id}/files/${m.path.split("/").map(encodeURIComponent).join("/")}`,
        engine,
      );
      if (new URL(m.engineUrl).href !== expected.href)
        throw Error(
          "Stored engine media URL differs from the verified file path",
        );
    }
    const stable = `/api/result-media/${m.id}`;
    await readStoredFile(new URL(stable, api), file, signal, keptMediaType(m).mimeType);
    if (m.noncurrent) {
      // Like a superseded attempt, this exact retained attempt may have no
      // public detail. Authenticate its stable bytes above and pin the actual
      // diagnostic visibility; never require or manufacture a selected point.
      if (!priorDetails.has(m.attemptId)) {
        const prior = await readImageDetail(api, m, signal, true);
        priorDetails.set(m.attemptId, prior);
        priorVisibility[m.attemptId] = prior !== null;
      }
      const prior = priorDetails.get(m.attemptId);
      if (prior) checkDisplayedImage(prior, m.field, m.id, m.legend);
      continue;
    }
    let displayed = results.get(m.resultId);
    if (!displayed) {
      const current = await readImageDetail(api, m, signal);
      if (!current) throw Error("Stored point detail is unavailable");
      displayed = current;
      results.set(m.resultId, current);
    }
    const selected = m.currentImage ?? m;
    const siblings = media.filter(row => row.attemptId === m.attemptId && row.field === m.field);
    if (siblings.some(row => row.kind !== undefined)) {
      if (siblings.some(row => row.currentImage)) throw Error("Playback media is not the exact current attempt");
      checkDisplayedPlayback(displayed, siblings);
    } else checkDisplayedImage(displayed, m.field, selected.id, selected.legend);
    if (m.currentImage) {
      await readStoredFile(new URL(`/api/result-media/${m.currentImage.id}`, api), m.currentImage, signal);
      // Pin the old attempt's actual visibility even when the public campaign
      // no longer selects it. Its own stable image must always return exact bytes.
      if (!priorDetails.has(m.attemptId)) {
        const prior = await readImageDetail(api, m, signal, true);
        priorDetails.set(m.attemptId, prior);
        priorVisibility[m.attemptId] = prior !== null;
      }
      const prior = priorDetails.get(m.attemptId);
      if (prior) checkDisplayedImage(prior, m.field, m.id, m.legend);
    }
  }
  return createHash("sha256")
    .update(canonicalAnalysisJson({ media, files: plan.mediaFiles, ...(priorDetails.size ? { priorVisibility } : {}) }))
    .digest("hex");
}

async function assertClosedContinuation(db: DB, parent: string, directory: string, selection: string, lock: boolean) {
  const [child, destination, ...extra] = selection.split("/");
  if (!child || child === parent || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(child) ||
      !destination || !/^[a-zA-Z0-9_.-]+$/.test(destination) || [".",".."].includes(destination) || extra.length)
    throw Error("Invalid retained continuation owner");
  const caseSlug = directory.split("/")[1]!;
  const rows = await db.execute(sql`SELECT c.id FROM sim_jobs c JOIN sim_jobs source ON source.id=${parent}::uuid
    JOIN sync_sweep_promises p ON p.id::text=c.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id AND p.source_base_url=s.upstream_base_url
    WHERE c.id=${child}::uuid AND c.engine_job_id=c.id::text AND c.status IN ('cancelled','failed','done')
      AND c.engine_state IN ('cancelled','failed','completed') AND (c.ingest_lease_token IS NULL OR c.ingest_lease_expires_at<=clock_timestamp())
      AND c.airfoil_id=source.airfoil_id AND c.simulation_preset_revision_id=source.simulation_preset_revision_id
      AND c.request_payload->>'upstreamBaseUrl'=s.upstream_base_url AND p.status IN ('cancelled','expired')
      AND c.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${parent}
      AND c.request_payload#>>'{engineRequest,continue_from,case_slug}'=${caseSlug}
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=c.id AND a.outcome='running')
      AND NOT EXISTS (SELECT FROM sim_jobs next WHERE next.status IN ('pending','submitted','running','ingesting')
        AND(next.parent_job_id=c.id OR next.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=c.engine_job_id))
      ${lock ? sql`FOR SHARE OF c SKIP LOCKED` : sql``}`);
  if (rows.length !== 1) throw Error("The named linked continuation is busy or does not own this exact saved case");
}

function checkStartupScope(value: { startupOnly?: true }, startupOnly: boolean) {
  if (startupOnly ? value.startupOnly !== true : "startupOnly" in value)
    throw Error("Native startup-only scope differs from the explicit operation");
}

async function checkPreservedSolver(id: string, directory: string, plan: ClosedProgressiveReclaimResponse, signal: AbortSignal,
  startupOnly = false) {
  const kept = plan.preservedSolver;
  const sample = startupOnly ? kept?.startupWitness : kept?.sample;
  if (!kept || kept.directory !== directory || !/^[a-f0-9]{64}$/.test(kept.treeSha256) ||
      ![kept.entries, kept.files, kept.byteSize, kept.allocatedBytes].every(n => Number.isSafeInteger(n) && n >= 0) ||
      !kept.files || kept.entries < kept.files || !sample || !sample.path.startsWith(directory + "/") ||
      sample.path.split("/").some(c => !c || c === "." || c === "..") ||
      (startupOnly ? "sample" in kept || kept.linkedContinuation !== undefined ||
        sample.path !== directory + "/pressure-initialization.json" || sample.byteSize > 65536 ||
        Object.keys(sample).sort().join(",") !== "byteSize,path,sha256" :
        "startupWitness" in kept || "startupCase" in kept ||
        !/\/postProcessing\/.*\/(?:coefficient|forceCoeffs)(?:_[0-9]+)?\.dat$/.test(sample.path)) ||
      !Number.isSafeInteger(sample.byteSize) || sample.byteSize <= 0 || sample.byteSize > kept.byteSize ||
      !/^[a-f0-9]{64}$/.test(sample.sha256) || !Array.isArray(plan.workingPaths) ||
      plan.workingPaths.some(p => p === directory || p.startsWith(directory + "/")))
    throw Error("Unreported solver or signed sibling path inventory differs");
  if (startupOnly) {
    if (!Number.isSafeInteger(plan.plannedAllocatedBytes) || plan.plannedAllocatedBytes! < 0)
      throw Error("Startup sibling plan lacks its measured allocation");
    const adjacent = directory.replace(/\/transient_a([0-9]+)$/, "/a$1");
    const retainedCase = kept.startupCase;
    if ("startupCase" in kept && (!retainedCase || retainedCase.directory !== adjacent ||
        !/^[a-f0-9]{64}$/.test(retainedCase.treeSha256) ||
        ![retainedCase.entries, retainedCase.files, retainedCase.byteSize, retainedCase.allocatedBytes]
          .every(n => Number.isSafeInteger(n) && n >= 0) || retainedCase.entries < retainedCase.files ||
        Object.keys(retainedCase).sort().join(",") !== "allocatedBytes,byteSize,directory,entries,files,treeSha256"))
      throw Error("Unreported startup case tree differs from the named solver");
    const protectedPaths = [directory, ...(retainedCase ? [adjacent] : [])];
    if (plan.workingPaths!.some(p => protectedPaths.some(prefix =>
        p === prefix || p.startsWith(prefix + "/") || prefix.startsWith(p + "/"))))
      throw Error("Unreported startup tree overlaps the signed sibling path inventory");
  }
  const path = sample.path.split("/").map(encodeURIComponent).join("/");
  const engine = process.env.ENGINE_URL ?? "http://api:8000";
  await readStoredFile(new URL(`/jobs/${id}/files/${path}`, engine), sample, signal, "");
  await readStoredFile(new URL(`/api/media/jobs/${id}/${path}`, "http://node-api:4000"), sample, signal, "");
}

export type RegisteredStop = {
  baseUrl: string; solverId: string; promiseId: string; executionId: string;
  assignmentSignature: string; localEnvelopeSha256: string; stoppedReportSignature: string; receivedSequence: number;
  promiseState: "cancelled" | "expired"; jobState: string; engineState: string;
  cancelledPartial?: ProgressiveCancelledPartialAuthority;
};

/** A stopped worker need not receive another assignment poll after its hub cancels the promise. */
function terminalPromiseSha256(stop: RegisteredStop | undefined) {
  return stop ? createHash("sha256").update(canonicalAnalysisJson(stop)).digest("hex") : null;
}

async function registeredTerminalPromise(
  db: DB,
  id: string,
  signal?: AbortSignal,
  pin = false,
  cancelledPartial = false,
): Promise<RegisteredStop | undefined> {
  const [mirror] = await db.execute(sql`SELECT p.status,s.remote_solver_transfer_paused AS paused FROM sim_jobs j
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id AND p.source_base_url=s.upstream_base_url
    WHERE j.id=${id}::uuid AND j.engine_job_id=${id} AND j.status='cancelled'`);
  if (!pin && mirror?.status !== "active") return undefined;
  if (!mirror || mirror.paused !== false || !["active","cancelled","expired"].includes(String(mirror.status)))
    throw Error("Job has active ownership or registered transfer is paused");
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw Error("Job has active ownership");
  const { baseUrl, authToken, envelope } = await registeredWorkerArchiveOwner(db, id);
  const [stop] = await db.execute(sql`SELECT r.sequence,r.content_signature,r.assignment_signature,r.acknowledged_at,r.stopped_engine_job_id,
    encode(sha256(convert_to((j.request_payload->'remoteProgressiveExecution')::text,'UTF8')),'hex') AS local_envelope_sha
    FROM progressive_worker_reports r JOIN sim_jobs j ON j.id=r.sim_job_id AND j.request_payload->'remoteProgressiveExecution'=${JSON.stringify(envelope)}::jsonb
    WHERE r.sim_job_id=${id}::uuid ORDER BY r.sequence DESC LIMIT 1`);
  const sequence = Number(stop?.sequence);
  if (stop?.stopped_engine_job_id !== id || !stop.acknowledged_at || stop.assignment_signature !== envelope.contentSignature ||
      typeof stop.local_envelope_sha !== "string" || !/^[a-f0-9]{64}$/.test(stop.local_envelope_sha) ||
      typeof stop.content_signature !== "string" || !/^[a-f0-9]{64}$/.test(stop.content_signature) ||
      !Number.isSafeInteger(sequence) || sequence < 1)
    throw Error("Job has active ownership or lacks an exact acknowledged stop");
  const { readRegisteredArchive } = await import("@aerodb/core/registered-archive-read");
  const assignmentSignal = signal ?? AbortSignal.timeout(30_000);
  const observed = await readProgressiveAssignment(db, baseUrl, assignmentSignal, () => readRegisteredArchive(
    `${baseUrl}/progressive-executions/${id}${cancelledPartial ? "?cancelledPartial=1" : ""}`,
    authToken,
    assignmentSignal, "application/json"), async (r) => {
  if (r.status !== 200 || !r.body || r.headers.get("content-type")?.split(";")[0] !== "application/json") {
    await r.body?.cancel();
    throw Error(`Registered assignment read refused (HTTP ${r.status})`);
  }
  const declared = r.headers.get("content-length");
  if (declared !== null && (!/^[0-9]+$/.test(declared) || Number(declared) > 1024 ** 2)) {
    await r.body.cancel();
    throw Error("Registered assignment exceeds the owner proof bound");
  }
  let length = 0;
  const bytes: Buffer[] = [];
  for await (const chunk of r.body as unknown as AsyncIterable<Uint8Array>) {
    length += chunk.length;
    if (length > 1024 ** 2) throw Error("Registered assignment exceeds the owner proof bound");
    bytes.push(Buffer.from(chunk));
  }
  if (declared !== null && Number(declared) !== length) throw Error("Incomplete registered assignment");
  return JSON.parse(Buffer.concat(bytes).toString("utf8"));
  }, "background") as {
    assignment?: { envelope?: unknown; executionStopped?: boolean; receivedSequence?: number;
      terminalReceipt?: { reportSignature?: string; stopProofSignature?: string };
      promise?: { id?: string; status?: string }; job?: { status?: string; engineState?: string } };
    continuation?: { kind?: string };
    cancelledPartial?: ProgressiveCancelledPartialAuthority;
  };
  const a = observed?.assignment;
  verifyProgressiveRemoteExecution(a?.envelope, {
    solverId: envelope.solverId, promiseId: envelope.promiseId, executionId: id, contentSignature: envelope.contentSignature,
  });
  if (!a || a.promise?.id !== envelope.promiseId || a.executionStopped !== true || a.receivedSequence !== sequence ||
      observed.continuation?.kind !== "stop" || (a.promise.status !== "cancelled" && a.promise.status !== "expired") ||
      !a.job?.status || !["cancelled", "done", "failed"].includes(a.job.status) ||
      !a.job.engineState || !["cancelled", "completed", "failed"].includes(a.job.engineState))
    throw Error("Registered hub has active ownership or lacks the matching terminal job, promise and report");
  const partial = observed.cancelledPartial;
  if (cancelledPartial) {
    if (!partial || partial.version !== 1 || partial.executionId !== id ||
        partial.solverId !== envelope.solverId || partial.promiseId !== envelope.promiseId ||
        partial.assignmentSignature !== envelope.contentSignature ||
        partial.epochId !== envelope.scope.epochId || partial.generationId !== envelope.scope.generationId ||
        canonicalAnalysisJson(partial.scope) !== canonicalAnalysisJson(envelope.scope) ||
        canonicalAnalysisJson(partial.request) !== canonicalAnalysisJson(envelope.request) ||
        !partial.campaignId || !/^[a-f0-9-]{36}$/.test(partial.campaignId) ||
        !partial.planRevisionId || !/^[a-f0-9-]{36}$/.test(partial.planRevisionId) ||
        !partial.terminal || partial.terminal.sequence !== sequence ||
        partial.terminal.reportSignature !== stop.content_signature ||
        !/^[a-f0-9]{64}$/.test(partial.terminal.stopProofSignature) ||
        a.terminalReceipt?.reportSignature !== partial.terminal.reportSignature ||
        a.terminalReceipt?.stopProofSignature !== partial.terminal.stopProofSignature)
      throw Error("Registered hub has no complete cancelled partial authority");
  }
  return { baseUrl, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId: id,
    assignmentSignature: envelope.contentSignature, localEnvelopeSha256: stop.local_envelope_sha, stoppedReportSignature: stop.content_signature, receivedSequence: sequence,
    promiseState: a.promise.status, jobState: a.job.status, engineState: a.job.engineState,
    ...(cancelledPartial && partial ? { cancelledPartial: partial } : {}) };
}

const LIVE = sql`('pending','submitted','running','ingesting')`;

/** The retention eligibility proof includes the checkpoint custody predicate,
 * whose join graph has grown beyond the useful JIT/planner search budget. Keep
 * these controls local to the proof transaction so the statement deadline and
 * the caller's session settings remain unchanged. */
async function setClosedRetentionPlanningLimits(db: DB, timeoutMs: number, lockTimeout = true) {
  const lock = lockTimeout ? sql`set_config('lock_timeout','500ms',true),` : sql``;
  await db.execute(sql`SELECT set_config('statement_timeout',${String(timeoutMs)},true),${lock}
    set_config('jit','off',true),set_config('join_collapse_limit','1',true),set_config('from_collapse_limit','1',true)`);
}

function closedFileReceipt(historical = false, preserveSolver?: string) {
  const key = preserveSolver ? "closedProgressiveSiblingFiles" : historical ? "historicalRawFiles" : "closedProgressiveFiles";
  return sql`j.strip_report->${key}::text`;
}

function eligible(
  now: Date,
  ageMs: number,
  completedPlan?: string,
  media: KeptImage[] = [],
  historical = false,
  preserveSolver?: string,
  hubStop?: RegisteredStop,
  verifyingApplied = false,
  cancelledPartial = false,
) {
  if (cancelledPartial) {
    const authority = hubStop?.cancelledPartial;
    if (!hubStop || !authority) return sql`FALSE`;
    return sql`j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id=j.id::text
      AND j.request_payload ? 'remoteProgressiveExecution' AND j.request_payload->>'remoteSolver'='true'
      AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL AND j.stripped_at IS NULL
      AND j.total_cases > j.completed_cases AND j.completed_cases > 0
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND NOT (j.strip_report ?| ARRAY['closedProgressiveFiles','closedProgressiveSiblingFiles','historicalRawFiles',
        'closedWorkingFileRead','closedWorkingFileReverification','workerRetirement',
        'terminalRanks','postCloseRanks','closedProcessorFileRead'])
      AND (NOT (j.strip_report ? 'cancelledPartialRetirement') OR
        j.strip_report#>>'{cancelledPartialRetirement,state}'='authorized')
      AND EXISTS(SELECT FROM sync_sweep_promises p
        JOIN sync_api_settings s ON s.id=1
        WHERE p.id::text=j.request_payload->>'syncPromiseId'
          AND p.registered_solver_id::text=s.remote_solver_registered_id::text
          AND p.source_base_url=s.upstream_base_url
          AND p.status=${hubStop.promiseState} AND NOT s.remote_solver_transfer_paused
          AND p.id::text=${hubStop.promiseId}
          AND p.registered_solver_id::text=${hubStop.solverId}
          AND p.source_base_url=${hubStop.baseUrl})
      AND j.request_payload->>'upstreamBaseUrl'=${hubStop.baseUrl}
      AND j.request_payload#>>'{syncPromiseId}'=${hubStop.promiseId}
      AND j.request_payload#>>'{remoteProgressiveExecution,solverId}'=${hubStop.solverId}
      AND j.request_payload#>>'{remoteProgressiveExecution,promiseId}'=${hubStop.promiseId}
      AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${hubStop.assignmentSignature}
      AND j.request_payload#>>'{remoteProgressiveExecution,scope,epochId}'=${authority.epochId}
      AND j.request_payload#>>'{remoteProgressiveExecution,scope,generationId}'=${authority.generationId}
      AND encode(sha256(convert_to((j.request_payload->'remoteProgressiveExecution')::text,'UTF8')),'hex')=${hubStop.localEnvelopeSha256}
      -- The worker saves the signed assignment. Only the hub normally has
      -- a top-level progressive scope. A duplicate on HZ must still agree.
      AND j.request_payload#>'{remoteProgressiveExecution,scope}'=${JSON.stringify(authority.scope)}::jsonb
      AND (NOT (j.request_payload ? 'progressive')
        OR j.request_payload->'progressive'=j.request_payload#>'{remoteProgressiveExecution,scope}')
      AND (NOT (j.request_payload ? 'solverId')
        OR j.request_payload->'solverId'=j.request_payload#>'{remoteProgressiveExecution,solverId}')
      AND j.request_payload->'engineRequest'=${JSON.stringify(authority.request)}::jsonb
      AND EXISTS(SELECT FROM progressive_worker_reports stop
        WHERE stop.sim_job_id::text=j.id::text AND stop.stopped_engine_job_id=j.engine_job_id
          AND stop.acknowledged_at IS NOT NULL AND stop.sequence=${hubStop.receivedSequence}
          AND stop.content_signature=${hubStop.stoppedReportSignature}
          AND stop.assignment_signature=${hubStop.assignmentSignature}
          AND NOT EXISTS(SELECT FROM progressive_worker_reports later
            WHERE later.sim_job_id=stop.sim_job_id AND later.sequence>stop.sequence))
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.status IN ${LIVE} AND
        (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.engine_job_id))
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts ca WHERE ca.sim_job_id=j.id AND ca.outcome='running')
      AND NOT EXISTS(SELECT FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id AND wr.acknowledged_at IS NULL)
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c
        WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
      AND NOT EXISTS(SELECT FROM sync_remote_result_deliveries d
        WHERE d.sim_job_id=j.id AND d.state NOT IN ('delivered','superseded'))
      AND NOT EXISTS(SELECT FROM progressive_ingestion_ownership_recoveries recovery WHERE recovery.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_publication_recoveries recovery WHERE recovery.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.parent_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_urans_requests u JOIN results r ON r.id=u.continue_from_result_id
        WHERE u.state IN ${LIVE} AND r.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_precalc_obligation_attempts o JOIN sim_precalc_obligations v ON v.id=o.obligation_id
        JOIN result_attempts a ON a.id=o.result_attempt_id WHERE a.sim_job_id=j.id AND v.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue v JOIN result_attempts a ON a.id=v.latest_result_attempt_id
        WHERE a.sim_job_id=j.id AND v.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)`;
  }
  const saved = closedFileReceipt(historical, preserveSolver);
  return sql`j.status IN ('done','failed','cancelled') AND j.engine_job_id=j.id::text
    AND j.request_payload ? 'remoteProgressiveExecution'
    ${preserveSolver ? sql`AND j.status='cancelled' AND (j.strip_report->'closedProgressiveFiles'->>'complete') IS DISTINCT FROM 'true'
      AND EXISTS(SELECT FROM sync_sweep_promises p JOIN sync_api_settings s ON s.id=1
        WHERE p.id::text=j.request_payload->>'syncPromiseId' AND p.registered_solver_id=s.remote_solver_registered_id
          AND p.source_base_url=s.upstream_base_url AND NOT s.remote_solver_transfer_paused
          AND (p.status IN ('cancelled','expired') ${hubStop ? sql`OR (p.status='active' AND j.id=${hubStop.executionId}::uuid
            AND p.id=${hubStop.promiseId}::uuid AND p.registered_solver_id=${hubStop.solverId}::uuid AND p.source_base_url=${hubStop.baseUrl}
            AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${hubStop.assignmentSignature}
            AND encode(sha256(convert_to((j.request_payload->'remoteProgressiveExecution')::text,'UTF8')),'hex')=${hubStop.localEnvelopeSha256}
            AND EXISTS(SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=j.id AND r.sequence=${hubStop.receivedSequence}
              AND r.content_signature=${hubStop.stoppedReportSignature} AND r.assignment_signature=${hubStop.assignmentSignature}
              AND r.stopped_engine_job_id=j.engine_job_id AND r.acknowledged_at IS NOT NULL
              AND NOT EXISTS(SELECT FROM progressive_worker_reports later WHERE later.sim_job_id=j.id AND later.sequence>r.sequence)))` : sql``}))` : sql``}
    AND ${
      historical
        ? sql`j.status='cancelled' AND j."ingestedAt" IS NOT NULL
      AND EXISTS(SELECT FROM sync_sweep_promises hp JOIN sync_api_settings hs ON hs.id=1
        WHERE hp.id::text=j.request_payload->>'syncPromiseId' AND hp.registered_solver_id=hs.remote_solver_registered_id
          AND hp.source_base_url=hs.upstream_base_url AND hp.status IN ('expired','cancelled') AND NOT hs.remote_solver_transfer_paused)
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims hc WHERE hc.sim_job_id=j.id AND hc.claim_expires_at>now())`
        : sql`j.stripped_at IS NULL`
    }
    AND ${
      completedPlan === undefined
        ? sql`(${saved})->>'complete' IS DISTINCT FROM 'true' AND (${saved})#>>'{automaticVerification,state}' IS DISTINCT FROM 'awaiting-readback'`
        : sql`((${saved})->>'complete'='true' OR (${verifyingApplied} AND (${saved})#>>'{automaticVerification,state}'='awaiting-readback')) AND (${saved})->>'planSha256'=${completedPlan}`
    }
    AND coalesce(((${saved})->>'retryAfter')::timestamptz,'-infinity') <= clock_timestamp()
    AND coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt")<=${now.toISOString()}::timestamptz-(${ageMs}::float8*interval '1ms')
    AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
    AND NOT EXISTS(SELECT 1 FROM sim_jobs child WHERE child.status IN ${LIVE} AND
      (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.engine_job_id))
    AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
    AND NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts ca WHERE ca.sim_job_id=j.id AND ca.outcome='running')
    AND NOT EXISTS(SELECT 1 FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id AND wr.acknowledged_at IS NULL)
    AND EXISTS(SELECT 1 FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id AND wr.stopped_engine_job_id=j.engine_job_id)
    AND NOT EXISTS(SELECT 1 FROM sim_urans_requests u JOIN results r ON r.id=u.continue_from_result_id
      WHERE u.state IN ${LIVE} AND r.sim_job_id=j.id)
    AND NOT EXISTS(SELECT 1 FROM sim_precalc_obligation_attempts o JOIN sim_precalc_obligations p ON p.id=o.obligation_id
      JOIN result_attempts a ON a.id=o.result_attempt_id WHERE a.sim_job_id=j.id AND p.state IN ('pending','running'))
    AND NOT EXISTS(SELECT 1 FROM sim_urans_verify_queue v JOIN result_attempts a ON a.id=v.latest_result_attempt_id
      WHERE a.sim_job_id=j.id AND v.state IN ('pending','running') AND v.last_outcome IN ('continuation_pending','continuation_retry_wait'))
    AND ${historical ? sql`EXISTS(SELECT FROM progressive_worker_evidence_attempts a WHERE a.sim_job_id=j.id)` : sql`EXISTS(SELECT 1 FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=j.id)`}
    AND NOT EXISTS(SELECT 1 FROM progressive_worker_archive_receipts ar
      LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
      LEFT JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
      WHERE ar.sim_job_id=j.id AND (h.sim_job_id IS NULL OR r.completed_at IS NULL))
    AND NOT EXISTS(SELECT 1 FROM result_attempts a JOIN result_media m ON m.result_attempt_id=a.id
      LEFT JOIN result_media_storage_bindings b ON b.result_media_id=m.id
      LEFT JOIN result_media_blobs blob ON blob.id=b.blob_id AND blob.backend='gcs' AND blob."verifiedAt" IS NOT NULL
       AND b.local_storage_key=m.storage_key AND blob.sha256=m.sha256 AND blob.byte_size=m.byte_size AND blob.mime_type=m.mime_type
      WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id) AND blob.id IS NULL ${unaccountedMedia(media)})`;
}

/** Re-read the authenticated hub proof and the HZ-only side of the same
 * cancelled-partial eligibility predicate before a destructive phase. */
export async function assertCancelledPartialLocalAuthority(
  db: DB,
  id: string,
  stop: RegisteredStop,
) {
  if (!stop.cancelledPartial)
    throw Error("Cancelled partial retention has no complete hub authority");
  const [ready] = await db.execute(sql`SELECT j.id FROM sim_jobs j
    WHERE j.id=${id}::uuid AND ${eligible(new Date(),0,undefined,[],false,undefined,stop,false,true)}`);
  if (!ready)
    throw Error("Cancelled partial HZ ownership, retention hold or terminal state changed");
}

export async function assertCancelledPartialAuthority(
  db: DB,
  id: string,
  signal: AbortSignal,
  expectedTerminalSha256?: string,
) {
  const stop = await registeredTerminalPromise(db, id, signal, true, true);
  if (!stop?.cancelledPartial)
    throw Error("Cancelled partial retention has no complete hub authority");
  const actualTerminalSha256 = terminalPromiseSha256(stop);
  if (expectedTerminalSha256 !== undefined && actualTerminalSha256 !== expectedTerminalSha256)
    throw Error("Cancelled partial terminal ownership changed");
  await db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, 60_000, false);
    await assertCancelledPartialLocalAuthority(tx, id, stop);
  });
  return stop;
}

type ScientificPoint = {
  attemptId: string;
  resultId: string | null;
  canonicalAttemptId: string | null;
  canonicalResultId: string | null;
  pointSignature: string;
  payloadSha256: string;
  aoa: string | null;
  cl: string | null;
  cd: string | null;
  cm: string | null;
  status: string | null;
  regime: string | null;
};
type Archive = {
  point: ScientificPoint;
  manifest: ClosedProgressiveManifest;
  remote: ProgressiveEvidenceCustodyReceipt["remote"];
};
async function historicalCustody(db: DB, id: string, signal?: AbortSignal) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Historical reclaim requires the registered source worker");
  const { baseUrl, authToken, envelope } = await registeredWorkerArchiveOwner(
    db,
    id,
  );
  const { readRegisteredArchive } = await import("@aerodb/core/registered-archive-read");
  const res = await readRegisteredArchive(
    baseUrl +
      "/progressive-executions/" +
      id +
      "/historical-raw-archives/receipts",
    authToken,
    signal ?? AbortSignal.timeout(60_000),
    "application/json",
  );
  if (!res.ok || !res.body) {
    await res.body?.cancel();
    throw Error(
      "Registered hub historical receipts unavailable (" + res.status + ")",
    );
  }
  let size = 0;
  const parts: Buffer[] = [];
  for await (const raw of res.body as unknown as AsyncIterable<Uint8Array>) {
    size += raw.length;
    if (size > 512 * 1024) throw Error("Oversized receipt inventory");
    parts.push(Buffer.from(raw));
  }
  const rows = JSON.parse(Buffer.concat(parts).toString("utf8"))
    .receipts as HistoricalReceipt[];
  if (!Array.isArray(rows) || !rows.length || rows.length > 256)
    throw Error("No complete historical custody");
  const byPoint = new Map<string, HistoricalReceipt>();
  for (const c of rows) {
    if (
      c.sim_job_id !== id ||
      c.solver_id !== envelope.solverId ||
      c.promise_id !== envelope.promiseId ||
      c.assignment_signature !== envelope.contentSignature ||
      ![
        c.point_content_signature,
        c.report_signature,
        c.stored_sha256,
        c.tar_sha256,
        c.manifest_sha256,
        c.manifest_set_sha256,
        c.stop_signature,
      ].every((v) => typeof v === "string" && /^[0-9a-f]{64}$/.test(v)) ||
      ![
        c.sequence,
        c.stored_bytes,
        c.tar_bytes,
        c.manifest_bytes,
        c.bundled_file_count,
        c.zstd_level,
      ].every((v) => Number.isSafeInteger(v) && v > 0) ||
      !/^[1-9][0-9]{0,19}$/.test(c.generation) ||
      BigInt(c.generation) > 18446744073709551615n ||
      !c.bucket ||
      c.object_key !==
        `solver-evidence/v1/sha256/${c.stored_sha256.slice(0, 2)}/${c.stored_sha256}.tar.zst` ||
      byPoint.has(c.point_content_signature)
    )
      throw Error("Historical custody owner or identity conflict");
    byPoint.set(c.point_content_signature, c);
  }
  return byPoint;
}
function pointImages(
  media: KeptImage[],
  attempt: unknown,
  result: unknown,
  regime: unknown,
  directory: string,
  manifestSha: string,
) {
  const kept = media.filter((m) => m.attemptId === attempt);
  const nativeDirectory = directory.endsWith("/evidence")
    ? directory.slice(0, -"/evidence".length) + "/images/"
    : null;
  if (
    media.length &&
    ((!kept.length && regime !== "urans") ||
      kept.some(
        (m) =>
          m.resultId !== result ||
          m.evidenceSha256 !== manifestSha ||
          !(
            (m.path.startsWith(directory + "/scaled_media/") && m.path.endsWith("/" + keptMediaName(m))) ||
            (nativeDirectory !== null && m.path === nativeDirectory + keptMediaName(m))
          ),
      ))
  )
    throw Error("Kept images differ from the exact signed point owner");
  return kept;
}

/** Resolve the HZ frame catalog against separate immutable custody receipts.
 * Hub result rows are intentionally absent from this query: the HZ artifact,
 * its original manifest and the registered worker point are the source of
 * truth for a separately stored frame. */
async function frameImageProofs(
  db: DB,
  jobId: string,
  custody: FrameImageCustodyReceipt[] | undefined,
) {
  if (custody === undefined) return new Map<string, ClosedProgressiveFrameImage[]>();
  const rows = await db.execute(sql`SELECT artifact.id,artifact.result_attempt_id,artifact.storage_key,
    artifact.sha256,artifact.byte_size,artifact.mime_type,artifact.field,artifact.role,artifact.metadata,
    manifest.sha256 AS manifest_sha256
    FROM solver_evidence_artifacts artifact
    JOIN solver_evidence_artifacts manifest ON manifest.result_attempt_id=artifact.result_attempt_id
      AND manifest.result_id=artifact.result_id AND manifest.engine_job_id=${jobId} AND manifest.kind='manifest'
    WHERE artifact.engine_job_id=${jobId} AND artifact.kind='frame_image'
    ORDER BY artifact.result_attempt_id,artifact.id`);
  const receipts = new Map(custody.map((receipt) => [receipt.source.artifactId, receipt]));
  const used = new Set<string>();
  const grouped = new Map<string, ClosedProgressiveFrameImage[]>();
  const missing: { byteSize: number }[] = [];
  let bytes = 0;
  for (const row of rows) {
    const receipt = receipts.get(String(row.id));
    const metadata = row.metadata as Record<string, unknown> | null;
    const frameIndex = Number(metadata?.frameIndex);
    if (!receipt) {
      missing.push({ byteSize: Number(row.byte_size) });
      continue;
    }
    used.add(String(row.id));
    const source = frameImageSource(receipt.source);
    if (receipt.sourceSha256 !== analysisContentHash(source))
      throw Error(`registered-frame-protection-gap: frame image source receipt hash differs; artifact=${row.id}`);
    const expected = {
      executionId: jobId,
      artifactId: String(row.id),
      remoteAttemptId: String(row.result_attempt_id),
      path: String(row.storage_key),
      sha256: String(row.sha256),
      byteSize: Number(row.byte_size),
      mimeType: "image/png" as const,
      manifestSha256: String(row.manifest_sha256),
      field: String(row.field),
      frameIndex,
    };
    if (source.executionId !== expected.executionId || source.artifactId !== expected.artifactId ||
        source.remoteAttemptId !== expected.remoteAttemptId || source.path !== expected.path ||
        source.sha256 !== expected.sha256 || source.byteSize !== expected.byteSize ||
        source.mimeType !== expected.mimeType || source.manifestSha256 !== expected.manifestSha256 ||
        source.field !== expected.field || source.frameIndex !== expected.frameIndex ||
        row.mime_type !== "image/png" || row.role !== "frame_image")
      throw Error(`registered-frame-protection-gap: frame image custody identity differs; artifact=${row.id}`);
    if (receipt.object.sha256 !== source.sha256 || receipt.object.byteSize !== source.byteSize || receipt.object.mimeType !== "image/png")
      throw Error(`registered-frame-protection-gap: frame image cloud object differs; artifact=${row.id}`);
    const path = source.path.slice(`jobs/${jobId}/`.length);
    const compact: ClosedProgressiveFrameImage = {
      artifactId: source.artifactId,
      path,
      sha256: source.sha256,
      byteSize: source.byteSize,
      manifestSha256: source.manifestSha256,
      field: source.field,
      frameIndex: source.frameIndex,
      object: receipt.object,
    };
    bytes += compact.byteSize;
    if (bytes > 512 * 1024 * 1024) throw Error("registered-frame-protection-gap: frame custody exceeds the bounded per-job byte budget");
    const list = grouped.get(String(row.result_attempt_id)) ?? [];
    list.push(compact);
    grouped.set(String(row.result_attempt_id), list);
  }
  if (missing.length) {
    throw Error(`registered-frame-protection-gap: registered artifact is outside authenticated bundle members; ${JSON.stringify({
      version: 1,
      artifacts: missing.length,
      byteSize: missing.reduce((total, entry) => total + entry.byteSize, 0),
      kinds: { frame_image: missing.length },
      reasons: { "excluded-from-bundle": missing.length },
    })}`);
  }
  if (used.size !== receipts.size)
    throw Error("registered-frame-protection-gap: custody includes a frame artifact outside the exact HZ job");
  return grouped;
}

async function loadFrameImageCustodyReceipts(db: DB, jobId: string): Promise<FrameImageCustodyReceipt[]> {
  const rows = await db.execute(sql`SELECT source_sha256,source,object_identity
    FROM registered_worker_frame_images WHERE execution_id=${jobId}::uuid ORDER BY remote_frame_artifact_id`);
  return rows.map((row) => ({
    version: 1 as const,
    sourceSha256: String(row.source_sha256),
    source: frameImageSource(row.source),
    object: row.object_identity as FrameImageObject,
  }));
}

async function proofs(
  db: DB,
  jobId: string,
  media: KeptImage[] = [],
  historical?: Map<string, HistoricalReceipt>,
  inspectImages = false,
  automatic = false,
  frameCustody?: FrameImageCustodyReceipt[],
) {
  const prefix = `jobs/${jobId}/`;
  const [unprotected] = await db.execute(sql`SELECT EXISTS (
    SELECT 1 FROM result_media m LEFT JOIN result_media_storage_bindings b ON b.result_media_id=m.id AND b.local_storage_key=m.storage_key
    LEFT JOIN result_media_blobs blob ON blob.id=b.blob_id AND blob.backend='gcs' AND blob."verifiedAt" IS NOT NULL
      AND blob.sha256=m.sha256 AND blob.byte_size=m.byte_size AND blob.mime_type=m.mime_type
    WHERE m.storage_key LIKE ${prefix + "%"} AND blob.id IS NULL ${unaccountedMedia(media)}
  ) OR EXISTS(SELECT 1 FROM solver_evidence_incomplete_quarantines WHERE engine_job_id=${jobId})
    OR EXISTS(SELECT 1 FROM solver_evidence_orphan_quarantines WHERE engine_job_id=${jobId}) AS blocked`);
  if (unprotected?.blocked !== false)
    throw new Error("Job has unbound path-owned media or forensic custody");
  const [settings] =
    await db.execute(sql`SELECT s.remote_solver_registered_id AS solver,s.remote_solver_auth_token AS token,
    s.upstream_base_url AS base,p.id AS promise,s.instance_id FROM sync_api_settings s JOIN sim_jobs j ON j.id=${jobId}::uuid
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    WHERE s.id=1 AND p.source_base_url=s.upstream_base_url AND p.registered_solver_id=s.remote_solver_registered_id
      AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url`);
  if (
    !settings?.solver ||
    typeof settings.token !== "string" ||
    !settings.token ||
    typeof settings.base !== "string"
  )
    throw new Error("Closed job has no exact registered hub owner");
  const base = canonicalRemoteHubBaseUrl(settings.base);
  const rows = await db.execute(sql`WITH owner AS MATERIALIZED (
      SELECT id,result_id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,cl,cd,cm,status,regime,
        encode(sha256(convert_to(evidence_payload::text,'UTF8')),'hex') AS payload_sha FROM result_attempts WHERE sim_job_id=${jobId}::uuid OR engine_job_id=${jobId}
    ), staged AS MATERIALIZED (
      SELECT DISTINCT result_attempt_id,point_content_signature FROM progressive_worker_evidence_attempts WHERE sim_job_id=${jobId}::uuid
    ), pairs AS MATERIALIZED (
      SELECT * FROM staged
      UNION SELECT result_attempt_id,point_content_signature FROM progressive_worker_hub_receipts WHERE sim_job_id=${jobId}::uuid
    ) SELECT a.id,a.result_id,a.engine_case_slug,a.payload_sha,a.aoa_deg::text AS aoa,a.cl::text,a.cd::text,a.cm::text,
      a.status::text,a.regime::text,s.point_content_signature,ar.brokered_upload_id,ar.receipt,h.receipt AS hub,
      catalog.signature AS catalog_sha,b.storage_key,b.metadata,
      ${
        historical
          ? sql`b.sha256 AS archive_sha,b.byte_size AS archive_size,b.mime_type AS archive_mime,b.engine_job_id AS archive_job,
        b.engine_case_slug AS archive_case,b.result_id IS NOT DISTINCT FROM a.result_id AS same_local_result,`
          : sql``
      } mf.storage_key AS manifest_key,mf.sha256 AS manifest_sha,mf.byte_size AS manifest_size,ref.remote_download_url
    FROM owner a FULL JOIN pairs p ON p.result_attempt_id=a.id LEFT JOIN staged s ON s.result_attempt_id=p.result_attempt_id AND s.point_content_signature=p.point_content_signature
    LEFT JOIN progressive_worker_hub_receipts h ON h.sim_job_id=${jobId}::uuid AND h.result_attempt_id=a.id AND h.point_content_signature=s.point_content_signature
    LEFT JOIN progressive_worker_archive_reclaims r ON r.sim_job_id=h.sim_job_id AND r.point_content_signature=h.point_content_signature
    LEFT JOIN progressive_worker_archive_receipts ar ON ar.sim_job_id=r.sim_job_id AND ar.point_content_signature=r.point_content_signature
      AND r.completed_at IS NOT NULL AND a.sim_job_id=ar.sim_job_id AND a.engine_job_id=${jobId}
    LEFT JOIN solver_evidence_artifacts b ON b.result_attempt_id=a.id AND b.kind='engine_bundle'
    LEFT JOIN solver_evidence_artifacts mf ON mf.result_attempt_id=a.id AND mf.kind='manifest' AND ${historical ? sql`mf.result_id IS NOT DISTINCT FROM a.result_id` : sql`mf.result_id=a.result_id`} AND mf.engine_job_id=${jobId}
    LEFT JOIN LATERAL (
      SELECT CASE WHEN bool_and(valid) THEN encode(sha256(convert_to(string_agg(line,chr(10) ORDER BY line COLLATE "C"),'UTF8')),'hex') END AS signature
      FROM (SELECT DISTINCT (artifact.result_id IS NOT DISTINCT FROM a.result_id AND artifact.sha256 ~ '^[a-f0-9]{64}$'
          AND artifact.byte_size>=0 AND artifact.storage_key IS NOT NULL AND artifact.sha256 IS NOT NULL AND artifact.byte_size IS NOT NULL) AS valid,
        artifact.kind::text||chr(9)||artifact.storage_key||chr(9)||artifact.byte_size::text||chr(9)||artifact.sha256 AS line
        FROM solver_evidence_artifacts artifact WHERE artifact.result_attempt_id=a.id) inventory
    ) catalog ON true
    LEFT JOIN remote_asset_references ref ON ref.local_row_id=b.id AND ref.local_kind='evidence_artifact'
      AND ref.result_attempt_id=a.id AND ref.result_id=a.result_id AND b.result_id=a.result_id AND b.engine_job_id=${jobId}
      AND ref.local_storage_key=b.storage_key AND ref.sha256=b.sha256 AND ref.byte_size=b.byte_size AND ref.mime_type=b.mime_type
      AND ref.mime_type='application/zstd' AND ref.availability='remote_only' AND ref.metadata->>'generation'=ar.receipt#>>'{receipt,remote,generation}'
      AND ref.metadata->>'brokeredUploadId'=ar.brokered_upload_id::text AND ref.metadata->>'bucket'=ar.receipt#>>'{receipt,remote,bucket}' AND ref.metadata->>'objectKey'=ar.receipt#>>'{receipt,remote,objectKey}'
      AND ref.sha256=ar.receipt#>>'{receipt,remote,storedSha256}' AND ref.byte_size=(ar.receipt#>>'{receipt,remote,storedByteSize}')::bigint
      AND ref.remote_result_id=ar.receipt#>>'{receipt,canonical,resultId}' AND ref.remote_artifact_id=ar.receipt#>>'{receipt,canonical,artifactId}'
    ORDER BY a.id,s.point_content_signature LIMIT 257`);
  if (
    !rows.length ||
    rows.length > 256 ||
    new Set(rows.map((r) => r.id)).size !== rows.length
  )
    throw new Error("Incomplete or ambiguous job point inventory");
  // A deliberately empty set is meaningful only for a named URANS job.
  // The native peer checks every signed manifest, engine point and physical path.
  if (automatic) inspectImages = media.length > 0 || rows.every((r) => r.regime === "urans");
  if (inspectImages && !media.length && (historical || rows.some((r) => r.regime !== "urans")))
    throw Error("The named job has no registered instantaneous PNGs");
  const frameProofs = await frameImageProofs(db, jobId, frameCustody);
  const archives: Archive[] = rows.map((row) => {
    const signed = row.receipt as {
      receipt?: ProgressiveEvidenceCustodyReceipt;
      receiptHmac: string;
    } | null;
    const historic = historical?.get(String(row.point_content_signature));
    if (historic) {
      const c = historic,
        meta = row.metadata as Record<string, unknown> | null;
      const directory = `cases/${row.engine_case_slug}/${meta?.evidenceBase}`;
      if (
        !row.id ||
        row.same_local_result !== true ||
        signed?.receipt ||
        row.hub ||
        row.brokered_upload_id ||
        c.source_instance_id !== settings.instance_id ||
        !meta ||
        typeof meta.evidenceBase !== "string" ||
        directory
          .split("/")
          .some((s) => !s || s === "." || s === ".." || s.includes("\\")) ||
        row.archive_job !== jobId ||
        row.archive_case !== row.engine_case_slug ||
        row.archive_mime !== "application/zstd" ||
        row.storage_key !==
          `jobs/${jobId}/${directory}/engine_evidence.tar.zst` ||
        row.manifest_key !==
          `jobs/${jobId}/${directory}/evidence_manifest.json` ||
        row.archive_sha !== c.stored_sha256 ||
        Number(row.archive_size) !== c.stored_bytes ||
        row.manifest_sha !== c.manifest_sha256 ||
        Number(row.manifest_size) !== c.manifest_bytes ||
        meta.uncompressedTarSha256 !== c.tar_sha256 ||
        meta.uncompressedTarByteSize !== c.tar_bytes ||
        meta.bundledFileCount !== c.bundled_file_count ||
        meta.zstdLevel !== c.zstd_level ||
        typeof row.catalog_sha !== "string" ||
        typeof row.payload_sha !== "string" ||
        row.remote_download_url
      )
        throw Error("Historical local artifact and registered owner differ");
      const kept = pointImages(media, row.id, row.result_id, row.regime, directory, c.manifest_sha256);
      return {
        point: {
          attemptId: String(row.id),
          resultId: row.result_id === null ? null : String(row.result_id),
          canonicalAttemptId: null,
          canonicalResultId: null,
          pointSignature: c.point_content_signature,
          payloadSha256: row.payload_sha,
          aoa: row.aoa as string | null,
          cl: row.cl as string | null,
          cd: row.cd as string | null,
          cm: row.cm as string | null,
          status: row.status as string | null,
          regime: row.regime as string | null,
        },
        remote: {
          bucket: c.bucket,
          objectKey: c.object_key,
          generation: c.generation,
          crc32c: c.crc32c,
          storedSha256: c.stored_sha256,
          storedByteSize: c.stored_bytes,
          tarSha256: c.tar_sha256,
          tarByteSize: c.tar_bytes,
          manifestSha256: c.manifest_sha256,
          manifestByteSize: c.manifest_bytes,
          zstdLevel: c.zstd_level,
          bundledFileCount: c.bundled_file_count,
        },
        manifest: {
          directory,
          catalogSha256: row.catalog_sha,
          manifestSha256: c.manifest_sha256,
          manifestByteSize: c.manifest_bytes,
          generation: c.generation,
          historicalRaw: c,
          ...(row.regime === "urans" ? { regime: "urans" as const } : {}),
          ...(inspectImages ? { keepMedia: kept } : {}),
          ...(frameProofs.has(String(row.id)) ? { frameImages: frameProofs.get(String(row.id)) } : {}),
        },
      };
    }
    if (!row.id || !signed?.receipt)
      throw new Error("A job point lacks completed archive custody");
    const receipt = verifyProgressiveEvidenceCustodyReceipt(
      signed,
      settings.token as string,
      signed.receipt,
    );
    const hub = row.hub as {
      resultId?: string;
      resultAttemptId?: string;
    } | null;
    const metadata = row.metadata as { evidenceBase?: string } | null;
    const directory = `cases/${row.engine_case_slug}/${metadata?.evidenceBase}`;
    const url = new URL(
      `/api/sync/v1/evidence-uploads/${receipt.brokeredUploadId}/download`,
      base,
    ).toString();
    if (
      receipt.source.engineJobId !== jobId ||
      receipt.source.promiseId !== settings.promise ||
      receipt.source.solverId !== settings.solver ||
      receipt.source.remoteResultAttemptId !== row.id ||
      receipt.source.remoteResultId !== row.result_id ||
      receipt.source.engineCaseSlug !== row.engine_case_slug ||
      receipt.source.progressiveEvidence.pointContentSignature !==
        row.point_content_signature ||
      receipt.brokeredUploadId !== row.brokered_upload_id ||
      receipt.canonical.resultId !== hub?.resultId ||
      receipt.canonical.resultAttemptId !== hub?.resultAttemptId ||
      row.manifest_key !==
        `jobs/${jobId}/${directory}/evidence_manifest.json` ||
      receipt.remote.manifestSha256 !== row.manifest_sha ||
      receipt.remote.manifestByteSize !== Number(row.manifest_size) ||
      typeof row.catalog_sha !== "string" ||
      typeof row.payload_sha !== "string" ||
      !metadata?.evidenceBase ||
      directory
        .split("/")
        .some((p) => !p || p === "." || p === ".." || p.includes("\\")) ||
      row.storage_key !==
        `jobs/${jobId}/${directory}/engine_evidence.tar.zst` ||
      row.remote_download_url !== url
    )
      throw new Error(
        "Job point differs from its exact hub, manifest or archive owner",
      );
    const kept = pointImages(media, row.id, row.result_id, row.regime, directory, receipt.remote.manifestSha256);
    return {
      point: {
        attemptId: String(row.id),
        resultId: String(row.result_id),
        canonicalAttemptId: receipt.canonical.resultAttemptId,
        canonicalResultId: receipt.canonical.resultId,
        pointSignature:
          receipt.source.progressiveEvidence.pointContentSignature,
        payloadSha256: String(row.payload_sha),
        aoa: row.aoa as string | null,
        cl: row.cl as string | null,
        cd: row.cd as string | null,
        cm: row.cm as string | null,
        status: row.status as string | null,
        regime: row.regime as string | null,
      },
      remote: receipt.remote,
      manifest: {
        directory,
        catalogSha256: row.catalog_sha,
        ...(inspectImages ? { keepMedia: kept } : {}),
        ...(frameProofs.has(String(row.id)) ? { frameImages: frameProofs.get(String(row.id)) } : {}),
        ...(inspectImages && row.regime === "urans" ? { regime: "urans" as const } : {}),
        manifestSha256: receipt.remote.manifestSha256,
        manifestByteSize: receipt.remote.manifestByteSize,
        brokeredUploadId: receipt.brokeredUploadId,
        generation: receipt.remote.generation,
        receiptHmac: signed.receiptHmac,
      },
    };
  });
  if (
    new Set(archives.map((a) => a.manifest.directory)).size !== archives.length
  )
    throw new Error("Ambiguous job manifest ownership");
  if (
    archives.reduce((n, a) => n + (a.manifest.keepMedia?.length ?? 0), 0) !==
    media.length
  )
    throw Error("Kept media owner missing from archive set");
  if (historical) {
    const used = archives.filter((a) => a.manifest.historicalRaw);
    if (
      used.length !== historical.size ||
      new Set(used.map((a) => a.point.pointSignature)).size !== used.length
    )
      throw Error("Incomplete historical source coverage");
    const [match] =
      await db.execute(sql`SELECT count(*)::int AS n FROM jsonb_to_recordset(${JSON.stringify([...historical.values()])}::jsonb)
      c(sim_job_id uuid,sequence bigint,point_content_signature text,report_signature text,assignment_signature text)
      JOIN progressive_worker_reports r ON (r.sim_job_id,r.sequence,r.content_signature,r.assignment_signature)=(c.sim_job_id,c.sequence,c.report_signature,c.assignment_signature)
      WHERE r.acknowledged_at IS NOT NULL AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts x WHERE x.sim_job_id=r.sim_job_id AND x.sequence=r.sequence)
      AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=c.sim_job_id AND h.point_content_signature=c.point_content_signature)
      AND EXISTS(SELECT FROM progressive_worker_delivery_failures f
        JOIN progressive_worker_evidence_attempts a ON (a.sim_job_id,a.sequence,a.result_attempt_id,a.point_content_signature)=(f.sim_job_id,f.sequence,f.result_attempt_id,f.point_content_signature)
        WHERE f.sim_job_id=c.sim_job_id AND f.point_content_signature=c.point_content_signature AND f.state='conflict'
          AND f.last_http_status=409 AND f.remote_conflict_ids='[]'::jsonb AND f.last_error IN
          ('Progressive evidence delivery failed (409): progressive_scope_closed Obsolete or settled progressive CFD execution scope',
           'Stopped progressive storage delivery failed (409): Stopped storage requires closed ownership and its exact stop acknowledgement'))`);
    if (match?.n !== historical.size)
      throw Error("Historical worker report or original disposition changed");
  }
  if (historical) {
    const prefixes = archives
      .filter((a) => a.manifest.historicalRaw)
      .map((a) => ({
        dir: `jobs/${jobId}/${a.manifest.directory}/`,
        attempt: a.point.attemptId,
      }));
    // Source paths can have real artifact rows. Only the exact attempt's catalogue (checked against
    // the engine result and full manifest) may refer to the numeric files being offloaded.
    const [guard] =
      await db.execute(sql`WITH scopes AS MATERIALIZED(SELECT * FROM jsonb_to_recordset(${JSON.stringify(prefixes)}::jsonb) s(dir text,attempt uuid)),
      referenced AS MATERIALIZED (
        SELECT storage_key AS key,result_attempt_id AS owner,false AS other FROM solver_evidence_artifacts WHERE storage_key LIKE ${prefix + "%"}
        UNION ALL SELECT storage_key,NULL::uuid,true FROM result_media WHERE storage_key LIKE ${prefix + "%"}
        UNION ALL SELECT storage_key,NULL::uuid,true FROM field_render_cache WHERE storage_key LIKE ${prefix + "%"}
        UNION ALL SELECT local_storage_key,NULL::uuid,true FROM remote_asset_references WHERE local_storage_key LIKE ${prefix + "%"}
        UNION ALL SELECT cached_storage_key,NULL::uuid,true FROM remote_asset_references WHERE cached_storage_key LIKE ${prefix + "%"})
      SELECT EXISTS(SELECT FROM scopes s JOIN referenced a ON a.key=s.dir||'engine_evidence.tar.zst'
        OR starts_with(a.key,s.dir||'openfoam/') OR starts_with(a.key,s.dir||'time_directories/') OR starts_with(a.key,s.dir||'VTK/')
        WHERE a.other OR a.owner IS DISTINCT FROM s.attempt) AS conflict`);
    if (guard?.conflict !== false)
      throw Error(
        "Historical raw paths have foreign artifact, media, cache or proxy references",
      );
  }
  return { archives, base, token: settings.token, media, instance: String(settings.instance_id) };
}

function checkReceipt(
  r: Omit<ClosedProgressiveReclaimResponse, "preservedSolver">,
  id: string,
  state: "planned" | "reclaimed",
) {
  if (
    r.job_id !== id ||
    !Number.isSafeInteger(r.bytes) ||
    r.bytes < 0 ||
    !Number.isSafeInteger(r.files) ||
    r.files < 0 ||
    (r.replayed !== undefined && typeof r.replayed !== "boolean") ||
    (r.plannedAllocatedBytes !== undefined && (!Number.isSafeInteger(r.plannedAllocatedBytes) || r.plannedAllocatedBytes < 0)) ||
    (r.allocation != null && (!Number.isSafeInteger(r.allocation.fileAllocatedBytes) || r.allocation.fileAllocatedBytes < 0 ||
      (r.allocation.netAttributedAllocatedBytes !== undefined && !Number.isSafeInteger(r.allocation.netAttributedAllocatedBytes)) ||
      (r.allocation.filesystemFreeDelta !== undefined && !Number.isSafeInteger(r.allocation.filesystemFreeDelta)))) ||
    !(
      (r.state === state &&
        typeof r.plan === "string" &&
        /^[a-f0-9]{64}$/.test(r.plan)) ||
      (r.state === "absent" && r.plan === null && !r.bytes && !r.files)
    )
  )
    throw new Error("Invalid closed progressive engine receipt");
}

type CompletedScientificIdentity = {
  plan: string; scientific: string; owner: ClosedProgressiveNativeOwner; restore: string;
  media?: string; complete: boolean; files: number; bytes: number;
};

type CompletedSiblingScientificIdentity = {
  plan: string; scientific: string; media: string; complete: true; files: number; bytes: number;
  preservedSolver: PreservedSolver;
  registeredTerminalPromise?: RegisteredStop;
  registeredTerminalPromiseSha256?: string;
};

type CompletedScientificProof =
  | { kind: "automatic"; identity: CompletedScientificIdentity }
  | { kind: "signed-sibling"; identity: CompletedSiblingScientificIdentity }
  | { kind: "legacy-media"; identity: {
      plan: string; scientific: string; media: string; complete: true; files: number; bytes: number;
      receipt: CompletedOrdinaryFiles;
    } };

function sameScientificPointInventory(current: ScientificPoint[], replayed: ScientificPoint[], allowRecoveredPayload = false) {
  if (canonicalAnalysisJson(current) === canonicalAnalysisJson(replayed)) return true;
  if (!allowRecoveredPayload || current.length !== replayed.length ||
      !current.some((point, index) => point.payloadSha256 !== replayed[index]?.payloadSha256))
    return false;
  const withoutPayload = (points: ScientificPoint[]) =>
    points.map(({payloadSha256: _payload, ...point}) => point);
  return canonicalAnalysisJson(withoutPayload(current)) === canonicalAnalysisJson(withoutPayload(replayed));
}

export function isClosedProgressiveNativeOwner(value: unknown): value is ClosedProgressiveNativeOwner {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const owner = value as Record<string, unknown>;
  return ["jobs", "job", "lock"].every(key => Array.isArray(owner[key]) &&
    (owner[key] as unknown[]).length === 2 && (owner[key] as unknown[]).every(part => typeof part === "string"));
}

/** Recover only the payload identities that changed after this exact removal receipt.
 * Resolve full and packed native proofs before checking their owners and fingerprints. */
async function completedScientificPoints(
  db: DB, id: string, instance: string, points: ScientificPoint[], proof: CompletedScientificProof,
) {
  const expected = proof.identity;
  const automaticIdentity = proof.kind === "automatic" ? proof.identity : undefined;
  const siblingIdentity = proof.kind === "signed-sibling" ? proof.identity : undefined;
  const legacyIdentity = proof.kind === "legacy-media" ? proof.identity : undefined;
  const requested = sql.join(points.map((p, ordinal) => sql`(${ordinal}::int,${p.attemptId}::uuid,
    ${p.resultId}::uuid,${p.pointSignature}::text,${p.canonicalAttemptId}::uuid,
    ${p.canonicalResultId}::uuid,${p.payloadSha256}::text)`), sql`,`);
  const receipt = proof.kind === "automatic"
    ? sql`SELECT j.id,j.request_payload,j.strip_report->'closedProgressiveFiles' AS saved
      FROM sim_jobs j WHERE j.id=${id}::uuid AND j.stripped_at IS NULL
        AND j.strip_report->'closedProgressiveFiles' @> jsonb_build_object(
          'outcome','duplicate-files','complete',${expected.complete}::boolean,
          'planSha256',${expected.plan}::text,'scientificSha256',${expected.scientific}::text,
          'files',${expected.files}::int,'bytes',${expected.bytes}::bigint,'verifiedArchives',${points.length}::int,
          'automaticVerification',jsonb_build_object('state',${expected.complete ? "verified" : "awaiting-readback"}::text,
            'owner',${JSON.stringify(automaticIdentity!.owner)}::jsonb,'restoreSha256',${automaticIdentity!.restore}::text))
        AND j.strip_report#>'{closedProgressiveFiles,automaticVerification,owner}'=${JSON.stringify(automaticIdentity!.owner)}::jsonb
        AND j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' IS NOT DISTINCT FROM ${expected.media ?? null}::text
        AND jsonb_typeof(j.strip_report#>'{closedProgressiveFiles,checkedAt}')='string'`
    : legacyIdentity ? sql`SELECT j.id,j.request_payload,j.strip_report->'closedProgressiveFiles' AS saved
      FROM sim_jobs j WHERE j.id=${id}::uuid AND j.stripped_at IS NULL AND j.engine_state='completed'
        AND j.strip_report->'closedProgressiveFiles'=${JSON.stringify(legacyIdentity.receipt)}::jsonb
        AND NOT (j.strip_report->'closedProgressiveFiles' ? 'automaticVerification')
        AND jsonb_typeof(j.strip_report#>'{closedProgressiveFiles,checkedAt}')='string'`
    : sql`SELECT j.id,j.request_payload,j.strip_report->'closedProgressiveSiblingFiles' AS saved
      FROM sim_jobs j WHERE j.id=${id}::uuid AND j.stripped_at IS NULL
        AND j.strip_report->'closedProgressiveSiblingFiles' @> jsonb_build_object(
          'outcome','signed-sibling-working-files','complete',true,
          'planSha256',${expected.plan}::text,'scientificSha256',${expected.scientific}::text,
          'files',${expected.files}::int,'bytes',${expected.bytes}::bigint,'verifiedArchives',${points.length}::int,
          'mediaSha256',${siblingIdentity!.media}::text,
          'preservedSolver',${JSON.stringify(siblingIdentity!.preservedSolver)}::jsonb)
        AND j.strip_report#>'{closedProgressiveSiblingFiles,preservedSolver}'=${JSON.stringify(siblingIdentity!.preservedSolver)}::jsonb
        ${siblingIdentity!.registeredTerminalPromise
          ? sql`AND j.strip_report#>'{closedProgressiveSiblingFiles,registeredTerminalPromise}'=${JSON.stringify(siblingIdentity!.registeredTerminalPromise)}::jsonb
            AND j.strip_report#>>'{closedProgressiveSiblingFiles,registeredTerminalPromiseSha256}'=${siblingIdentity!.registeredTerminalPromiseSha256!}`
          : sql`AND NOT (j.strip_report->'closedProgressiveSiblingFiles' ? 'registeredTerminalPromise')
            AND NOT (j.strip_report->'closedProgressiveSiblingFiles' ? 'registeredTerminalPromiseSha256')`}
        AND jsonb_typeof(j.strip_report#>'{closedProgressiveSiblingFiles,checkedAt}')='string'`;
  const signedStopScope = siblingIdentity?.registeredTerminalPromise
    ? sql`AND e.verification#>'{dependencies,workerScope}' @> jsonb_build_object(
        'assignment',${siblingIdentity.registeredTerminalPromise.assignmentSignature}::text,
        'stopSequence',${siblingIdentity.registeredTerminalPromise.receivedSequence}::bigint,
        'stopReport',${siblingIdentity.registeredTerminalPromise.stoppedReportSignature}::text)`
    : sql``;
  const rows = await db.execute<{ attempt: string; source: string; pin: string }>(sql`
    WITH requested(ordinal,attempt,result,point,hub_attempt,hub_result,payload) AS (VALUES ${requested}),
    receipt AS MATERIALIZED (${receipt}), events AS MATERIALIZED (
      SELECT e.* FROM requested q JOIN result_attempts a ON a.id=q.attempt
      JOIN receipt r ON r.id=a.sim_job_id
      JOIN attempt_evidence_read_events e ON e.id=a.evidence_storage_event_id
        AND e.result_attempt_id=a.id AND e.archive_id=a.evidence_archive_id
        AND e.created_at>(r.saved->>'checkedAt')::timestamptz
    ), projections AS MATERIALIZED (
      SELECT p.* FROM requested q JOIN result_attempts a ON a.id=q.attempt
      JOIN receipt r ON r.id=a.sim_job_id
      JOIN attempt_evidence_read_projections p ON p.result_attempt_id=a.id AND p.archive_id=a.evidence_archive_id
        AND p.created_at>(r.saved->>'checkedAt')::timestamptz
    )
    SELECT a.id AS attempt,ar.source_sha256 AS source,
      encode(sha256(convert_to(jsonb_build_array(r.saved,ar,e.id,e.created_at,e.app_readback_at,
        e.verification,p.projection)::text,'UTF8')),'hex') AS pin
    FROM requested q JOIN receipt r ON true
    JOIN result_attempts a ON a.id=q.attempt AND a.result_id=q.result AND a.sim_job_id=r.id AND a.engine_job_id=r.id::text
    JOIN results result ON result.id=a.result_id
    JOIN sync_api_settings cfg ON cfg.id=1 AND cfg.instance_id::text=${instance}
    JOIN attempt_evidence_archives ar ON ar.id=a.evidence_archive_id AND ar.result_attempt_id=a.id
      AND ar.result_id=a.result_id AND ar.sim_job_id=r.id AND ar.source_instance=cfg.instance_id::text
    JOIN events e ON e.id=a.evidence_storage_event_id AND e.result_attempt_id=a.id AND e.archive_id=ar.id
      AND e.action='shorten' AND e.completed AND e.app_readback_at IS NOT NULL AND e.app_readback_at>=e.created_at
      AND e.created_at>(r.saved->>'checkedAt')::timestamptz
    JOIN projections p ON p.result_attempt_id=a.id AND p.archive_id=ar.id
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=r.id AND h.result_attempt_id=a.id AND h.point_content_signature=q.point
      AND h.receipt->>'resultAttemptId'=q.hub_attempt::text AND h.receipt->>'resultId'=q.hub_result::text
    WHERE ar.source_sha256 ~ '^[a-f0-9]{64}$' AND ar.source_byte_size BETWEEN 1 AND 8388608
      AND ar.stored_sha256 ~ '^[a-f0-9]{64}$' AND ar.stored_byte_size BETWEEN 1 AND 1048576
      AND ar.generation ~ '^[1-9][0-9]{0,19}$'
      AND jsonb_typeof(a.evidence_payload)='object'
      AND encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex')=q.payload
      AND p.projection @> jsonb_build_object('version',1,'attemptId',a.id,'archiveId',ar.id,
        'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,'compactSha256',q.payload,
        'removedLogicalBytes',ar.source_byte_size-octet_length(a.evidence_payload::text))
      AND ar.source_byte_size>octet_length(a.evidence_payload::text)
      AND jsonb_typeof(p.projection->'removedPaths')='array' AND jsonb_array_length(p.projection->'removedPaths')>0
      AND p.projection#>'{values,[]}' @> jsonb_build_object('path','[]'::jsonb,'present',true,'jsonType','object',
        'sourceSha256',ar.source_sha256,'byteSize',ar.source_byte_size)
      AND e.verification->'direct' @> jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'bucket',ar.bucket,
        'objectKey',ar.object_key,'generation',ar.generation,'storedSha256',ar.stored_sha256,
        'storedByteSize',ar.stored_byte_size,'crc32c',ar.crc32c,'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size)
      AND e.verification->'app' @> jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'forceArchive',true,
        'source','worker-volume','sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size)
      AND jsonb_typeof(e.verification#>'{direct,verifiedAt}')='string'
      AND jsonb_typeof(e.verification#>'{app,verifiedAt}')='string'
      AND e.verification->'dependencies' @> jsonb_build_object('contractVersion',1,'attemptId',a.id,'archiveId',ar.id,
        'verifier','server-consumers/hz-settled-receipt-v3','sourceSha256',ar.source_sha256,
        'classificationEquivalent',true,'readDependenciesSatisfied',true,'scientificEquivalent',true,'equalityEquivalent',true)
      AND e.verification#>>'{dependencies,applicationSha256}' ~ '^[a-f0-9]{64}$'
      AND e.verification#>>'{dependencies,jobDecisionsSha256}' ~ '^[a-f0-9]{64}$'
      AND e.verification#>'{dependencies,workerScope}' @> jsonb_build_object('contract','settled-receipt-v3',
        'job',r.id,'attempt',a.id,'result',a.result_id,'archive',ar.id,'instance',ar.source_instance,
        'solver',cfg.remote_solver_registered_id,'promise',r.request_payload->>'syncPromiseId',
        'assignment',r.request_payload#>>'{remoteProgressiveExecution,contentSignature}',
        'point',q.point,'hubAttempt',q.hub_attempt,'hubResult',q.hub_result)
      AND e.verification#>>'{dependencies,workerScope,selectionSha256}' ~ '^[a-f0-9]{64}$'
      AND e.verification#>'{dependencies,workerScope,storageOnly}'=h.receipt->'storageOnly'
      AND jsonb_typeof(h.receipt->'storageOnly')='boolean'
      ${signedStopScope}
      AND EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=r.id AND w.acknowledged_at IS NOT NULL
        AND to_jsonb(w.sequence)=e.verification#>'{dependencies,workerScope,sequence}' AND w.sequence=h.sequence
        AND w.content_signature=e.verification#>>'{dependencies,workerScope,report}'
        AND w.assignment_signature=e.verification#>>'{dependencies,workerScope,assignment}')
      AND EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=r.id AND w.acknowledged_at IS NOT NULL
        AND w.stopped_engine_job_id=r.id::text AND w.sequence>=h.sequence
        AND to_jsonb(w.sequence)=e.verification#>'{dependencies,workerScope,stopSequence}'
        AND w.content_signature=e.verification#>>'{dependencies,workerScope,stopReport}'
        AND w.assignment_signature=e.verification#>>'{dependencies,workerScope,assignment}')
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence cf WHERE cf.result_attempt_id=a.id)
    ORDER BY q.ordinal`);
  // A receipt may contain a mixed read: some points were compacted before the
  // receipt and some afterwards. Every returned replacement is exact; the
  // caller's complete scientific digest rejects any unmatched changed point.
  if (!rows.length || new Set(rows.map(r => r.attempt)).size !== rows.length)
    throw Error("Scientific point evidence differs from the pinned proof");
  const replacements = new Map(rows.map(r => [r.attempt, r.source]));
  return {
    points: points.map(p => replacements.has(p.attemptId) ? { ...p, payloadSha256: replacements.get(p.attemptId)! } : p),
    pins: rows.map(r => r.pin),
  };
}

async function record(
  db: DB,
  id: string,
  complete: boolean,
  outcome: string,
  bytes = 0,
  files = 0,
  planSha256: string | null = null,
  verifiedArchives = 0,
  scientificSha256: string | null = null,
  allocation: ClosedProgressiveReclaimResponse["allocation"] = null,
  mediaSha256?: string,
  historical = false,
  preserved?: PreservedSolver,
  hubStop?: RegisteredStop,
  automatic?: AutomaticVerification,
  startupOnly?: true,
) {
  const field = preserved ? "closedProgressiveSiblingFiles" : historical ? "historicalRawFiles" : "closedProgressiveFiles";
  await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(coalesce(strip_report,'{}'::jsonb),ARRAY[${field}::text],
    jsonb_build_object('checkedAt',clock_timestamp(),'complete',${complete}::boolean,'retryAfter',CASE WHEN ${complete || Boolean(automatic)}::boolean THEN NULL ELSE clock_timestamp()+interval '5 minutes' END,'outcome',${outcome}::text,'bytes',${bytes}::bigint,'files',${files}::int,'planSha256',${planSha256}::text,'verifiedArchives',${verifiedArchives}::int,'scientificSha256',${scientificSha256}::text,'allocation',${JSON.stringify(allocation ?? null)}::jsonb)
    || ${mediaSha256 ? sql`jsonb_build_object('mediaSha256',${mediaSha256}::text)` : sql`'{}'::jsonb`}
    || ${preserved ? sql`jsonb_build_object('preservedSolver',${JSON.stringify(preserved)}::jsonb)` : sql`'{}'::jsonb`}
    || ${startupOnly ? sql`jsonb_build_object('startupOnly',true)` : sql`'{}'::jsonb`}
    || ${hubStop ? sql`jsonb_build_object('registeredTerminalPromise',${JSON.stringify(hubStop)}::jsonb,'registeredTerminalPromiseSha256',${terminalPromiseSha256(hubStop)}::text)` : sql`'{}'::jsonb`}
    || ${automatic ? sql`jsonb_build_object('automaticVerification',${JSON.stringify(automatic)}::jsonb)` : sql`'{}'::jsonb`})
    WHERE id=${id}::uuid AND (${historical} OR stripped_at IS NULL) AND (strip_report->${field}::text)->>'complete' IS DISTINCT FROM 'true'
      AND (strip_report->${field}::text)#>>'{automaticVerification,state}' IS DISTINCT FROM 'awaiting-readback'`);
}

type ClosedProgressiveOptions = {
    now: Date;
    ageMs: number;
    timeoutMs: number;
    inspect?: boolean;
    verifyCompleted?: boolean;
    registerCompletedRead?: boolean;
    expectedScientificSha256?: string;
    automatic?: boolean;
    /** Internal first-attempt pin. Revalidate under the job lock and again on readback. */
    fastHandoff?: string;
    expectedNativeOwner?: ClosedProgressiveNativeOwner;
    expectedRestoreSha256?: string;
    expectedRegisteredStopSha256?: string | null;
    keepMedia?: boolean;
    historicalRaw?: boolean;
    preserveSolver?: string;
    startupOnly?: boolean;
    terminalRanks?: boolean;
    postCloseRanks?: boolean;
    ordinaryPlan?: string;
    standaloneSibling?: boolean;
    linkedContinuation?: string;
    expectedMediaSha256?: string;
    expectedPlan?: string;
    /** Manual operator proof for a cancelled job with a complete published
     * prefix and remaining unattempted cases. It never writes a strip receipt. */
    cancelledPartial?: boolean;
    signal?: AbortSignal;
    frameCustody?: FrameImageCustodyReceipt[];
    prepareFrameCustody?: (
      job: string,
      points: FrameImagePointBinding[],
      signal: AbortSignal,
    ) => Promise<FrameImageCustodyReceipt[]>;
};

type FrameImagePointBinding = {
  attemptId: string;
  resultId: string | null;
  pointSignature: string;
};

function matchesEvidencePins(options: ClosedProgressiveOptions, saved: {scientificSha256?: unknown; mediaSha256?: unknown}) {
  return (options.expectedScientificSha256 === undefined || options.expectedScientificSha256 === saved.scientificSha256) &&
    (options.expectedMediaSha256 === undefined || options.expectedMediaSha256 === saved.mediaSha256);
}

function isSha256(value: unknown): value is string {
  return typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
}

function hasSiblingIdentity(value: object) {
  return ["terminalRanks", "siblingPlanSha256", "preservedSolver", "linkedContinuation", "registeredTerminalPromise",
    "registeredTerminalPromiseSha256"].some(key => Object.hasOwn(value, key));
}

function hasPostCloseIdentity(value: object) {
  return Object.hasOwn(value, "postCloseRanks") || Object.hasOwn(value, "ordinaryPlanSha256") || Object.hasOwn(value, "workingReadSha256");
}

type CompletedSiblingFiles = {
  startupOnly?: true;
  allocation?: ClosedProgressiveReclaimResponse["allocation"];
  complete: true; outcome: string; planSha256: string; scientificSha256: string; mediaSha256: string;
  files: number; bytes: number; verifiedArchives: number; preservedSolver: PreservedSolver;
  registeredTerminalPromise?: RegisteredStop; registeredTerminalPromiseSha256?: string;
};
type TerminalRankJobResult = {
  terminalRanks: true; siblingPlanSha256: string; plan: ClosedTerminalRankScratchResponse;
  points: ScientificPoint[]; readbacks: ClosedProgressiveReadback[];
  scientificSha256: string; mediaSha256: string; keptMediaRows: KeptImage[];
  registeredTerminalPromise?: RegisteredStop; registeredTerminalPromiseSha256?: string;
  allocation?: ClosedProgressiveReclaimResponse["allocation"]; settled: boolean;
};

type PostCloseRankJobResult = {
  postCloseRanks: true; ordinaryPlanSha256: string; plan: ClosedPostCloseRankScratchResponse;
  points: ScientificPoint[]; readbacks: ClosedProgressiveReadback[];
  scientificSha256: string; mediaSha256: string; keptMediaRows: KeptImage[];
  allocation?: ClosedProgressiveReclaimResponse["allocation"]; settled: boolean;
};

function checkTerminalRankPlan(plan: ClosedTerminalRankScratchResponse, id: string, directory: string,
  manifests: ClosedProgressiveManifest[], state: "planned" | "reclaimed") {
  checkReceipt(plan, id, state);
  const solvers = new Set(manifests.map(m => m.directory.replace(/\/a([0-9]+)\/evidence$/, "/transient_a$1")));
  if ("startupOnly" in plan || plan.version !== 1 || plan.purpose !== "closed-hz-terminal-rank-scratch-v1" || plan.status !== state ||
      plan.state !== state || typeof plan.replayed !== "boolean" || hasPostCloseIdentity(plan) ||
      !plan.files || !plan.bytes || plan.files > 100_000 ||
      canonicalAnalysisJson(plan.preservedSolver) !== canonicalAnalysisJson({directory}) ||
      !/^[a-f0-9]{64}$/.test(plan.workingPathsSha256) ||
      !Number.isSafeInteger(plan.plannedAllocatedBytes) || plan.plannedAllocatedBytes < 0 ||
      !Number.isSafeInteger(plan.remainingFiles) || plan.remainingFiles < 0 || plan.remainingFiles > plan.files ||
      !Array.isArray(plan.rankScratchPaths) || !plan.rankScratchPaths.length || plan.rankScratchPaths.length > manifests.length * 16 ||
      (plan.unlinkedAllocatedBytesThisRun !== undefined && (!Number.isSafeInteger(plan.unlinkedAllocatedBytesThisRun) ||
        plan.unlinkedAllocatedBytesThisRun < 0 || plan.unlinkedAllocatedBytesThisRun > plan.plannedAllocatedBytes)))
    throw Error("Invalid terminal-rank scratch plan");
  let previous = "";
  for (const prefix of plan.rankScratchPaths) {
    const match = typeof prefix === "string" && /^(cases\/[A-Za-z0-9_.-]+\/transient_a(?:0|[1-9][0-9]*))\/processor(0|[1-9][0-9]?)\/$/.exec(prefix);
    if (!match || prefix <= previous || !solvers.has(match[1]!) || match[1] === directory || Number(match[2]) >= 16)
      throw Error("Terminal-rank paths differ from the signed ordinary siblings");
    previous = prefix;
  }
  if (plan.workingPaths !== undefined) {
    if (!Array.isArray(plan.workingPaths) || plan.workingPaths.length !== plan.files || plan.files > 128)
      throw Error("Incomplete terminal-rank path projection");
    previous = "";
    for (const path of plan.workingPaths) {
      if (typeof path !== "string" || path <= previous || path.includes("\\") ||
          path.split("/").some(p => !p || p === "." || p === "..") ||
          !plan.rankScratchPaths.some(prefix => path.startsWith(prefix)))
        throw Error("Invalid terminal-rank working path");
      previous = path;
    }
    if (createHash("sha256").update(JSON.stringify(plan.workingPaths)).digest("hex") !== plan.workingPathsSha256)
      throw Error("Terminal-rank path digest differs");
  } else if (plan.files <= 128) {
    throw Error("Small terminal-rank plan omitted its exact paths");
  }
  if (state === "reclaimed" && plan.remainingFiles !== 0)
    throw Error("Terminal-rank removal is incomplete");
}

function checkPostCloseRankPlan(plan: ClosedPostCloseRankScratchResponse, id: string,
  ordinaryPlan: string, manifests: ClosedProgressiveManifest[], state: "planned" | "reclaimed") {
  checkReceipt(plan, id, state);
  const solvers = new Set(manifests.map(m => m.directory.replace(/\/a([0-9]+)\/evidence$/, "/transient_a$1")));
  if (plan.version !== 2 || plan.purpose !== "closed-hz-post-close-rank-scratch-v1" || plan.status !== state ||
      plan.state !== state || typeof plan.replayed !== "boolean" || plan.ordinaryPlanSha256 !== ordinaryPlan ||
      !/^[a-f0-9]{64}$/.test(plan.ordinaryPlanSha256) ||
      hasSiblingIdentity(plan) ||
      !Number.isSafeInteger(plan.files) || plan.files < 0 || plan.files > 100_000 ||
      !Number.isSafeInteger(plan.bytes) || plan.bytes < 0 ||
      !/^[a-f0-9]{64}$/.test(plan.workingPathsSha256) ||
      !Number.isSafeInteger(plan.plannedAllocatedBytes) || plan.plannedAllocatedBytes < 0 ||
      !Number.isSafeInteger(plan.remainingFiles) || plan.remainingFiles < 0 || plan.remainingFiles > plan.files ||
      !Array.isArray(plan.rankScratchPaths) || plan.rankScratchPaths.length > manifests.length * 16 ||
      (plan.unlinkedAllocatedBytesThisRun !== undefined && (!Number.isSafeInteger(plan.unlinkedAllocatedBytesThisRun) ||
        plan.unlinkedAllocatedBytesThisRun < 0 || plan.unlinkedAllocatedBytesThisRun > plan.plannedAllocatedBytes)))
    throw Error("Invalid post-close rank scratch plan");
  let previous = "";
  for (const prefix of plan.rankScratchPaths) {
    const match = typeof prefix === "string" && /^(cases\/[A-Za-z0-9_.-]+\/transient_a(?:0|[1-9][0-9]*))\/processor(0|[1-9][0-9]?)\/$/.exec(prefix);
    if (!match || prefix <= previous || !solvers.has(match[1]!) || Number(match[2]) >= 16)
      throw Error("Post-close rank paths differ from the signed ordinary URANS family");
    previous = prefix;
  }
  if (plan.workingPaths !== undefined) {
    if (!Array.isArray(plan.workingPaths) || plan.workingPaths.length !== plan.files || plan.files > 128)
      throw Error("Incomplete post-close rank path projection");
    previous = "";
    for (const path of plan.workingPaths) {
      if (typeof path !== "string" || path <= previous || path.includes("\\") ||
          path.split("/").some(p => !p || p === "." || p === "..") ||
          !plan.rankScratchPaths.some(prefix => path.startsWith(prefix)))
        throw Error("Invalid post-close rank working path");
      previous = path;
    }
    if (createHash("sha256").update(JSON.stringify(plan.workingPaths)).digest("hex") !== plan.workingPathsSha256)
      throw Error("Post-close rank path digest differs");
  } else if (plan.files <= 128) {
    throw Error("Small post-close rank plan omitted its exact paths");
  }
  if (state === "reclaimed" && plan.remainingFiles !== 0)
    throw Error("Post-close rank removal is incomplete");
}

type RankReferenceArm = { where: SQL; index?: string; predicate?: string; wholeInventory?: boolean };
type RankReferenceRow = Record<string, unknown>;

/** These are proof budgets, never truncation/acceptance limits. A missing
 * reverse index may be checked on a small relation, but never by searching a
 * large relation and hoping its WHERE/LIMIT will stop the scan. Count a bounded
 * raw prefix BEFORE evaluating any unindexed predicate or fetching TOAST data.
 * Foreign registrations and noncanonical paths have their own narrow partial
 * indexes. An absent/invalid/different index still requires a proven-small
 * relation; neither LIMIT after a JSON predicate nor a timeout is a proof.
 */
function terminalRankReferenceReader(db: DB, lock: boolean) {
  const limit = 4096, byteLimit = 16 * 1024 * 1024;
  const catalogs = new Map<string, Array<{ name: string; key: string; predicate: string | null }>>();
  let totalRows = 0, totalBytes = 0;
  // Preserve string literals (including regexes, escapes and JSON paths).
  // These contracts use only scalar expressions and associative OR predicates;
  // no arbitrary predicate is allowed to borrow a partial index's proof.
  const normalized = normalizedTerminalRankIndexExpression;
  const small = async (table: string) => {
    const [count] = await db.execute(sql`SELECT count(*)::int AS n FROM
      (SELECT 1 FROM ${sql.identifier(table)} LIMIT ${limit + 1}) bounded_rank_catalog`);
    const n = Number(count?.n);
    if (!Number.isSafeInteger(n) || n < 0 || n > limit)
      throw Error(`Terminal-rank references cannot be proved within bounds: ${table} needs a reverse index for this read contract`);
  };
  return async (table: string, fields: Record<string, SQL>, arms: RankReferenceArm[], hold = lock) => {
    if (!arms.length) return [] as RankReferenceRow[];
    let indexes = catalogs.get(table);
    if (!indexes) {
      indexes = await db.execute<{ name: string; key: string; predicate: string | null }>(sql`SELECT c.relname AS name,
        pg_get_indexdef(i.indexrelid,1,true) AS key,pg_get_expr(i.indpred,i.indrelid) AS predicate
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
        WHERE i.indrelid=to_regclass(format('%I',${table}::text)) AND i.indisvalid AND i.indisready AND i.indislive AND am.amname='btree'`);
      catalogs.set(table, indexes);
    }
    const matches = (arm: RankReferenceArm) => indexes!.filter(index => arm.index &&
      normalized(index.key) === normalized(arm.index) &&
      (arm.predicate !== undefined
        ? index.predicate !== null && normalized(index.predicate) === normalized(arm.predicate)
        : index.predicate === null || normalized(index.predicate) === normalized(arm.index + " IS NOT NULL")));
    let boundedRelation = arms.some(arm => !matches(arm).length);
    if (boundedRelation) await small(table);
    const identify = async () => {
      const found = new Map<string, number>();
      for (const arm of arms) {
        // Request the reviewed key's order so a complete partial inventory can
        // stream from its index to LIMIT. An unordered read can instead choose
        // a filtered heap/bitmap path even when that index is present. The plan
        // check below still has to prove the actual access path in full.
        const query = sql`SELECT r.ctid::text AS tid,
          (${sql.join(Object.values(fields).map(field => sql`coalesce(pg_column_size(${field}),0)::float8`), sql` + `)}) AS bytes
          FROM ${sql.identifier(table)} r WHERE ${arm.where}
          ${arm.index ? sql`ORDER BY ${sql.raw(arm.index)}` : sql``} LIMIT ${limit + 1}`;
        if (!boundedRelation) {
          // A valid index's existence is not proof that this query uses it.
          // In particular a PK scan with a JSON Filter or a complete bitmap
          // construction would visit unbounded unrelated rows before LIMIT.
          const [planned] = await db.execute(sql`EXPLAIN (FORMAT JSON) ${query}`);
          const plan = (planned?.["QUERY PLAN"] as Array<{Plan?: Record<string,unknown>}> | undefined)?.[0]?.Plan;
          const allowed = new Set(matches(arm).map(index => index.name));
          // Only a whole, exact partial inventory can stream without a search
          // condition. Even a partial jobs/ path index needs the job equality.
          const scan = plan?.["Node Type"] === "Limit" && Array.isArray(plan.Plans) && plan.Plans.length === 1
            ? plan.Plans[0] as Record<string,unknown> | undefined : undefined;
          if (!scan || (scan["Node Type"] !== "Index Scan" && scan["Node Type"] !== "Index Only Scan") ||
              scan["Relation Name"] !== table || !allowed.has(String(scan["Index Name"])) ||
              scan.Filter !== undefined || scan.Plans !== undefined ||
              (!arm.wholeInventory && (typeof scan["Index Cond"] !== "string" || !scan["Index Cond"].trim()))) {
            await small(table);
            boundedRelation = true;
          }
        }
        const rows = await db.execute(query);
        for (const row of rows) found.set(String(row.tid), Number(row.bytes));
        if (rows.length > limit || found.size > limit)
          throw Error(`Terminal-rank references exceed the bounded ${table} inventory`);
      }
      return found;
    };
    const found = await identify();
    const storedBytes = [...found.values()].reduce((sum, size) => sum + size, 0);
    if (!Number.isSafeInteger(storedBytes) || storedBytes > byteLimit)
      throw Error(`Terminal-rank references exceed the bounded ${table} path evidence budget`);
    if (!found.size) return [] as RankReferenceRow[];
    const tids = [...found.keys()].sort();
    const selected = sql`r.ctid IN (${sql.join(tids.map(tid => sql`${tid}::tid`), sql`, `)})`;
    // pg_column_size is the stored/compressed size. Check the actual projected
    // size too before returning JSON to the client. Only the already bounded,
    // exact tuples enter this check; never detoast a relation to find owners.
    const [size] = await db.execute(sql`SELECT count(*)::int AS n,
      coalesce(sum(${sql.join(Object.values(fields).map(field => sql`coalesce(octet_length((${field})::text),0)::float8`), sql` + `)}),0)::float8 AS bytes
      FROM ${sql.identifier(table)} r WHERE ${selected}`);
    if (!size || Number(size.n) !== tids.length)
      throw Error(`Terminal-rank ${table} references changed during readback`);
    const bytes = Number(size.bytes);
    totalRows += found.size; totalBytes += bytes;
    if (!Number.isSafeInteger(bytes) || bytes > byteLimit || totalBytes > byteLimit * 4 || totalRows > limit * 8)
      throw Error(`Terminal-rank references exceed the bounded ${table} path evidence budget`);
    const rows = await db.execute(sql`SELECT r.ctid::text AS __rank_tid,
      ${sql.join(Object.entries(fields).map(([name, value]) => sql`${value} AS ${sql.identifier(name)}`), sql`, `)}
      FROM ${sql.identifier(table)} r WHERE ${selected}
      ORDER BY r.ctid ${hold ? sql`FOR UPDATE OF r NOWAIT` : sql``}`);
    if (rows.length !== tids.length || rows.some(row => !found.has(String(row.__rank_tid))))
      throw Error(`Terminal-rank ${table} references changed during readback`);
    if (hold) {
      // A predicate may change while its exact rows are being locked. Do not
      // accept a partially locked inventory or silently skip a new owner.
      const current = [...(await identify()).keys()].sort();
      if (canonicalAnalysisJson(current) !== canonicalAnalysisJson(tids))
        throw Error(`Terminal-rank ${table} references changed during lock recheck`);
    }
    return rows as RankReferenceRow[];
  };
}

/** Typed file references, including broken/foreign owners, are independent of
 * scientific eligibility. Never deserialize unrelated table rows as a proxy for
 * a path index. The unchanged ordinary proof authenticates cold projections,
 * receipts and archives; the reverse proof reads their exact owner keys only.
 */
async function terminalRankReferences(db: DB, id: string, prefixes: string[], lock = false,
  allowIndexedWorkingRead = false, timeoutMs = 4500, inTransaction = false) {
  if (lock || inTransaction) return inspectTerminalRankReferences(db,id,prefixes,lock,allowIndexedWorkingRead);
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, timeoutMs);
    await inspectTerminalRankReferences(tx,id,prefixes,false,allowIndexedWorkingRead);
  });
}

async function inspectTerminalRankReferences(db: DB, id: string, prefixes: string[], lock: boolean,
  allowIndexedWorkingRead: boolean) {
  // Partial inventories must stream at most 4097 index entries, rather than
  // construct a relation-wide bitmap or evaluate a JSON filter on a heap scan.
  // EXPLAIN below still proves the chosen access path; these transaction-local
  // planner preferences do not change a timeout or a proof budget.
  await db.execute(sql`SELECT set_config('enable_seqscan','off',true),set_config('enable_bitmapscan','off',true)`);
  if (lock) {
    // Row locks fence known owners, but cannot fence an inserted dangling URL
    // or a foreign row acquiring a local path. Hold the actual reader/source
    // relations through native removal and the final database recheck. NOWAIT
    // preserves the existing contention refusal rather than waiting on writers.
    const tables = [...new Set(["sim_jobs","results","result_attempts", ...terminalRankPathReaders.map(r => r.table),
      "solver_evidence_archives","solver_evidence_blobs","result_media_blobs","attempt_evidence_archives"])].sort();
    await db.execute(sql`LOCK TABLE ${sql.join(tables.map(table => sql.identifier(table)), sql`, `)} IN SHARE MODE NOWAIT`);
  }
  const read = terminalRankReferenceReader(db, lock);
  const scopedRead = read;
  const fields = (...names: string[]) => Object.fromEntries(names.map(name => [name, sql`r.${sql.identifier(name)}`]));
  const ids = (rows: RankReferenceRow[], key = "id") => [...new Set(rows.flatMap(row =>
    typeof row[key] === "string" ? [row[key] as string] : []))];
  const values = (items: string[]) => sql`SELECT value::uuid FROM jsonb_array_elements_text(${JSON.stringify(items)}::jsonb)`;
  const by = (column: string, items: string[]): RankReferenceArm[] => items.length
    ? [{where:sql`r.${sql.identifier(column)} IN (${sql.join([...new Set(items)].map(value => sql`${value}::uuid`),sql`, `)})`,index:column}] : [];
  const job = (column = "sim_job_id") => by(column, [id]);
  const engine = (column = "engine_job_id"): RankReferenceArm => ({where:sql`r.${sql.identifier(column)}=${id}`,index:column});
  const inventory = (table: string): RankReferenceArm => {
    const spec = terminalRankInventoryIndexes.find(index => index.table === table);
    if (!spec) throw Error(`Missing terminal-rank inventory contract for ${table}`);
    return {where:sql.raw(spec.predicate),index:spec.key,predicate:spec.predicate,wholeInventory:true};
  };
  const absolute = (column: string, disagreeingOwner = false): RankReferenceArm => ({
    where:sql`starts_with(r.${sql.identifier(column)},'jobs/') AND split_part(r.${sql.identifier(column)},'/',2)=${id}
      ${disagreeingOwner ? sql`AND r.engine_job_id IS DISTINCT FROM split_part(r.${sql.identifier(column)},'/',2)` : sql``}`,
    index:`split_part(${column},'/',2)`,
    predicate:`starts_with(${column},'jobs/')${disagreeingOwner ? ` AND engine_job_id IS DISTINCT FROM split_part(${column},'/',2)` : ""}`,
  });
  const root = `jobs/${id}/`;
  let visited = 0;
  const strings = function* (value: unknown, depth = 0): Generator<string> {
    if (++visited > 262144 || depth > 32) throw Error("Terminal-rank references exceed the bounded path structure");
    if (typeof value === "string") yield value;
    else if (Array.isArray(value)) for (const child of value) yield* strings(child, depth + 1);
    else if (value && typeof value === "object") for (const [key, child] of Object.entries(value)) {
      yield key; yield* strings(child, depth + 1);
    }
  };
  const mentions = (value: unknown, relative: boolean, caseSlug?: unknown) => {
    for (const raw of strings(value)) {
      let decoded = raw;
      // URL dispatch and the engine gateway may each decode once. Discover all
      // encoded aliases using the partial index, then resolve them within the
      // existing structural budget; an unresolved escape cannot authorize rm.
      for (let depth = 0; decoded.includes("%"); depth++) {
        if (depth >= 32) throw Error("Terminal-rank references contain an unresolved encoded path");
        try {
          const next = decodeURIComponent(decoded);
          if (next === decoded) break;
          decoded = next;
        } catch { throw Error("Terminal-rank references contain an unresolved encoded path"); }
      }
      const candidates = [decoded];
      // The volume and engine readers normalize dot segments. URL paths are
      // decoded before normalization as well, so /files/ and encoded aliases
      // cannot evade a prefix check on an already discovered row.
      // HTTP URL parsing also treats backslashes as separators. Keep the
      // original volume spelling and this conservative URL spelling. Remove
      // the URL suffix before normalization, so query values cannot move the
      // path's dot segments into or out of a protected directory.
      for (const spelling of new Set([decoded,decoded.replace(/\\/g,"/")])) {
        const path = spelling.split(/[?#]/,1)[0]!;
        if (path.includes("jobs/")) candidates.push(posix.normalize(path.slice(path.indexOf("jobs/"))));
        if (relative) {
          candidates.push(posix.normalize(path));
          if (typeof caseSlug === "string") candidates.push(posix.normalize(`cases/${caseSlug}/${path}`));
        }
      }
      for (const candidate of candidates) for (const prefix of prefixes) {
        const base = prefix.replace(/\/$/, "");
        if (candidate.includes(root + base + "/") || candidate.endsWith(root + base) ||
            candidate.includes(root + "files/" + base + "/") || candidate.endsWith(root + "files/" + base) ||
            (relative && (candidate === base || candidate.startsWith(base + "/")))) return true;
        // A report/archive may retain a case-relative file without exposing
        // its case slug in the row. Its job is known, but its case is not:
        // refuse the ambiguous rank reference rather than guess a sibling.
        if (relative && typeof caseSlug !== "string") {
          const suffix = base.split("/").slice(2).join("/");
          const processor = base.split("/").at(-1)!;
          if (candidate === suffix || candidate.startsWith(suffix + "/") ||
              candidate === processor || candidate.startsWith(processor + "/")) return true;
        }
      }
    }
    return false;
  };
  const check = (rows: RankReferenceRow[], columns: string[], owns: (row: RankReferenceRow) => boolean = () => true) => {
    for (const row of rows) if (columns.some(column => mentions(row[column], owns(row), row.engine_case_slug)))
      throw Error("Terminal-rank paths have media, evidence, archive or history references");
  };
  // Registration is serialized by the source job. The partial index discovers
  // foreign/malformed registrations without visiting unrelated sim_jobs or
  // projecting request_payload/error/whole-row JSON.
  const readers = await scopedRead("sim_jobs", {
    ...fields("id"), processor:sql`r.strip_report->'closedProcessorFileRead'`,
    working:sql`r.strip_report->'closedWorkingFileRead'`, registered:sql`r.strip_report->'processorRegistered'`,
  }, [...job("id"), inventory("sim_jobs")]);
  const nonempty = (value: unknown) => value != null && canonicalAnalysisJson(value) !== "{}";
  for (const row of readers) {
    const own = row.id === id;
    if ((own && (nonempty(row.processor) || (!allowIndexedWorkingRead && nonempty(row.working)) ||
          (row.registered != null && row.registered !== false))) ||
        (!own && [row.processor,row.working,row.registered].some(value => [...strings(value)].some(text => {
          for (let depth = 0; text.includes("%"); depth++) {
            if (depth >= 32) throw Error("Terminal-rank references contain an unresolved encoded registration");
            try { text = decodeURIComponent(text); }
            catch { throw Error("Terminal-rank references contain an unresolved encoded registration"); }
          }
          return text.includes(id);
        }))))
      throw Error("Terminal-rank paths have registered processor or shared reader references");
  }
  // The pre-download check has no native rank prefixes yet. It still must
  // prove every owner/read contract within bounds, including unknown FKs;
  // only path matching waits for the later unlocked and locked checks.

  // Separate UNION-equivalent arms retain each table's real leading index.
  // The artifact expression index covers only NULL/disagreeing engine owners;
  // the matching arm must use engine_job_id instead.
  const canonicalMedia = await scopedRead("result_media", fields("id","result_id","result_attempt_id","storage_key","engine_url"), [absolute("storage_key")]);
  check(canonicalMedia,["storage_key","engine_url"],() => false);
  const artifactFields = () => ({...fields("id","result_id","result_attempt_id","sim_job_id","engine_job_id","engine_case_slug","storage_key","engine_url"),
    evidence_base:sql`r.metadata->>'evidenceBase'`});
  const canonicalArtifacts = await scopedRead("solver_evidence_artifacts", artifactFields(),
    [engine(),absolute("storage_key",true)]);
  check(canonicalArtifacts,["storage_key","engine_url","evidence_base"],row => row.engine_job_id === id);
  for (const [table, columns] of [["field_render_cache",["storage_key","engine_url"]],
    ["remote_asset_references",["local_storage_key","cached_storage_key"]]] as const) {
    const rows = await scopedRead(table,fields(...columns),columns.filter(column => column !== "engine_url").map(column => absolute(column)));
    check(rows,[...columns],() => false);
  }

  const owners = await scopedRead("sim_jobs", {
    ...fields("id","engine_job_id","parent_job_id"),
    source:sql`r.request_payload#>'{engineRequest,continue_from}'`,
    remote_source:sql`r.request_payload#>'{remoteProgressiveExecution,request,continue_from}'`,
  }, [...job("id"),engine(),...job("parent_job_id"),
    ...terminalRankReferenceIndexes.filter(index => index.name.startsWith("sim_jobs_rank_continuation_")).map(index => ({
      where:sql`${sql.raw(index.key)}=${id}`,index:index.key,
    }))]);
  if (owners.some(row => row.id !== id || row.parent_job_id != null || row.source != null || row.remote_source != null))
    throw Error("Terminal-rank paths have shared engine, parent or continuation owner references");
  check(owners,["source","remote_source"]);
  let results = await scopedRead("results", fields("id","sim_job_id","engine_job_id","engine_case_slug","current_result_attempt_id"), [...job(),engine()]);
  let attempts = await scopedRead("result_attempts", fields("id","result_id","sim_job_id","engine_job_id","engine_case_slug","evidence_archive_id","evidence_storage_event_id"),
    [...job(),engine(),...by("result_id",ids(results)),...by("id",ids(results,"current_result_attempt_id"))]);
  results = await scopedRead("results", fields("id","sim_job_id","engine_job_id","engine_case_slug","current_result_attempt_id"),
    [...by("id",[...ids(results),...ids(attempts,"result_id")]),...by("current_result_attempt_id",ids(attempts))]);
  attempts = await scopedRead("result_attempts", fields("id","result_id","sim_job_id","engine_job_id","engine_case_slug","evidence_archive_id","evidence_storage_event_id"),
    [...by("id",[...ids(attempts),...ids(results,"current_result_attempt_id")]),...by("result_id",ids(results))]);
  const attemptIds = ids(attempts), resultIds = ids(results);
  const exact = (row: RankReferenceRow) => row.engine_job_id === id && row.sim_job_id === id;
  const attemptOwners = new Map(attempts.map(row => [row.id, row]));
  const resultOwners = new Map(results.map(row => [row.id, row]));
  const relativeOwner = (row: RankReferenceRow) => {
    if (row.result_attempt_id != null) {
      const attempt = attemptOwners.get(row.result_attempt_id);
      if (!attempt) return false;
      if (row.result_id != null && row.result_id !== attempt.result_id)
        throw Error("Terminal-rank references have a broken result/attempt owner chain");
      if (["sim_job_id","engine_job_id","engine_case_slug"].some(column => row[column] != null && row[column] !== attempt[column]))
        throw Error("Terminal-rank references have a broken evidence/attempt owner chain");
      return exact(attempt);
    }
    const result = resultOwners.get(row.result_id);
    return result !== undefined && exact(result);
  };
  for (const row of [...results,...attempts]) {
    if ((row.sim_job_id === id || row.engine_job_id === id) && !exact(row))
      throw Error("Terminal-rank references have a broken job/engine owner chain");
  }
  // Histories and raw attempt payloads are scientific evidence. Their actual
  // file links are the registered artifact rows; the unchanged ordinary proof
  // authenticates the inline/archived payload without a second path scan.
  const evidenceOwners = [...by("result_attempt_id",attemptIds),...by("result_id",resultIds)];
  const media = await scopedRead("result_media",fields("id","result_id","result_attempt_id","storage_key","engine_url"),
    [...evidenceOwners,...by("id",ids(canonicalMedia))]);
  check(media,["storage_key","engine_url"],relativeOwner);
  const artifacts = await scopedRead("solver_evidence_artifacts",artifactFields(),
    [...evidenceOwners,...job(),engine(),...by("id",ids(canonicalArtifacts))]);
  check(artifacts,["storage_key","engine_url","evidence_base"],row => relativeOwner(row) || row.engine_job_id === id);
  const archives = await scopedRead("solver_evidence_archives",fields("id","result_id","result_attempt_id","source_artifact_id","blob_id","superseded_by_archive_id"),
    [...evidenceOwners,...by("source_artifact_id",ids(artifacts))]);
  const bindings = await scopedRead("result_media_storage_bindings",fields("result_media_id","blob_id","local_storage_key"),by("result_media_id",ids(media)));
  const mediaOwners = new Map(media.map(row => [row.id,row]));
  check(bindings,["local_storage_key"],row => relativeOwner(mediaOwners.get(row.result_media_id) ?? {}));
  await scopedRead("result_media_blobs",fields("id"),by("id",ids(bindings,"blob_id")));
  const blobs = await scopedRead("solver_evidence_blobs",fields("id"),by("id",ids(archives,"blob_id")));
  await scopedRead("result_media_storage_uploads",fields("result_media_id"),by("result_media_id",ids(media)));
  const coldArchives = await scopedRead("attempt_evidence_archives",fields("id","result_id","result_attempt_id","sim_job_id"),
    [...by("result_attempt_id",attemptIds),...by("id",ids(attempts,"evidence_archive_id"))]);
  const scoped: Array<[string,string[],RankReferenceArm[]]> = [
    ["field_render_cache",["id","result_id","storage_key","engine_url"],by("result_id",resultIds)],
    ["remote_asset_references",["id","result_id","result_attempt_id","local_storage_key","cached_storage_key","remote_download_url","remote_render_url"],
      [...evidenceOwners,...by("local_row_id",ids(media)),...by("local_row_id",ids(artifacts))]],
    ["solver_evidence_orphan_quarantines",["id","sim_job_id","engine_job_id","engine_case_slug","evidence_path","blob_id"],
      [...job(),engine(),...by("source_artifact_id",ids(artifacts)),...by("blob_id",ids(blobs))]],
    ["solver_evidence_incomplete_quarantines",["id","sim_job_id","engine_job_id","engine_case_slug","evidence_path","blob_id"],
      [...job(),engine(),...by("blob_id",ids(blobs))]],
    ["attempt_evidence_storage_events",["id","result_attempt_id","archive_id"],
      [...by("id",ids(attempts,"evidence_storage_event_id")),...by("result_attempt_id",attemptIds),...by("archive_id",ids(coldArchives))]],
    ["attempt_evidence_history_projections",["result_attempt_id","archive_id"],by("result_attempt_id",attemptIds)],
  ];
  for (const [table,columns,arms] of scoped) {
    const rows = await scopedRead(table,fields(...columns),arms);
    check(rows,columns.filter(column => ["storage_key","engine_url","local_storage_key","cached_storage_key","remote_download_url",
      "remote_render_url","evidence_path"].includes(column)),
      row => row.result_attempt_id != null || row.result_id != null ? relativeOwner(row) : true);
  }
  // Every existing claim/FK owner is held by its actual typed key, including
  // notification/outbox rows. No payload from a worker report is needed for
  // these locks, and no unrelated report or evidence row is locked.
  const dependent: Array<[string,string[],RankReferenceArm[]]> = [
    ["progressive_worker_reports",["sim_job_id","sequence"],job()],
    ["progressive_worker_evidence_attempts",["sim_job_id","result_attempt_id"],[...job(),...by("result_attempt_id",attemptIds)]],
    ["progressive_worker_hub_receipts",["sim_job_id","result_attempt_id"],job()],
    ["progressive_worker_archive_receipts",["sim_job_id","point_content_signature"],job()],
    ["progressive_worker_archive_reclaims",["sim_job_id","point_content_signature"],job()],
    ["progressive_worker_archive_deliveries",["sim_job_id","point_content_signature"],job()],
    ["progressive_worker_delivery_failures",["sim_job_id","result_attempt_id"],job()],
    ["progressive_worker_delivery_points",["sim_job_id","point_content_signature"],job()],
    ["progressive_worker_delivery_order",["sim_job_id","result_attempt_id"],job()],
    ["progressive_worker_evidence_delivery_claims",["sim_job_id","result_attempt_id"],job()],
    ["progressive_cfd_attempts",["sim_job_id","unit_id"],job()],
    ["progressive_cfd_budget_extensions",["unit_id","source_result_attempt_id","source_engine_job_id"],
      [...by("source_result_attempt_id",attemptIds),engine("source_engine_job_id")]],
    ["sim_urans_requests",["id","sim_job_id","continue_from_result_id","continue_from_result_attempt_id"],
      [...job(),...by("continue_from_result_id",resultIds),...by("continue_from_result_attempt_id",attemptIds)]],
    ["sim_urans_verify_queue",["id","sim_job_id","precalc_result_id","verify_result_id","latest_result_attempt_id","precalc_result_attempt_id"],
      [...job(),...by("precalc_result_id",resultIds),...by("verify_result_id",resultIds),...by("latest_result_attempt_id",attemptIds),...by("precalc_result_attempt_id",attemptIds)]],
    ["sim_precalc_obligation_attempts",["id","obligation_id","sim_job_id","result_attempt_id"],[...job(),...by("result_attempt_id",attemptIds)]],
    ["result_media_repairs",["id","result_id","result_attempt_id"],evidenceOwners],
    ["result_interpretation_recovery_actions",["id","result_id","result_attempt_id","source_archive_id"],[...evidenceOwners,...by("source_archive_id",ids(archives))]],
    ["legacy_urans_archive_gap_recovery_actions",["id","result_id","result_attempt_id"],evidenceOwners],
    ["progressive_cfd_recovery_plans",["id","unit_id","parent_job_id","diagnostic_attempt_id"],[...job("parent_job_id"),...by("diagnostic_attempt_id",attemptIds)]],
  ];
  let obligations: RankReferenceRow[] = [], recovery: RankReferenceRow[] = [];
  for (const [table,columns,arms] of dependent) {
    const rows = await scopedRead(table,fields(...columns),arms);
    if (table === "sim_precalc_obligation_attempts") obligations = rows;
    if (table === "progressive_cfd_recovery_plans") recovery = rows;
  }
  await scopedRead("sim_precalc_obligations",fields("id"),by("id",ids(obligations,"obligation_id")));
  const units = await scopedRead("progressive_cfd_units",fields("id","work_id"),by("id",ids(recovery,"unit_id")));
  const work = await scopedRead("progressive_work",fields("id","generation_id"),by("id",ids(units,"work_id")));
  const generations = await scopedRead("progressive_generations",fields("id","epoch_id","campaign_id"),by("id",ids(work,"generation_id")));
  await scopedRead("calculation_epochs",fields("id"),by("id",ids(generations,"epoch_id")));
  await scopedRead("sim_campaigns",fields("id"),by("id",ids(generations,"campaign_id")));

  // A registered FK owner outside the enumerated contracts is uncertainty,
  // including new notification/claim tables added after this implementation.
  // Resolve actual relations (respecting this transaction's search_path), and
  // compare the complete FK tuple, not UUIDs found in unrelated columns.
  const targets = new Map<string,string[]>([
    ["sim_jobs",[id]],["results",resultIds],["result_attempts",attemptIds],
    ["result_media",ids(media)],["solver_evidence_artifacts",ids(artifacts)],
    ["solver_evidence_archives",ids(archives)],["solver_evidence_blobs",ids(blobs)],
    ["result_media_blobs",ids(bindings,"blob_id")],["attempt_evidence_archives",ids(coldArchives)],
  ]);
  const foreignKeys = await db.execute<{
    owner_schema: string; owner_table: string; target: string; local_keys: string[]; target_keys: string[];
  }>(sql`SELECT ns.nspname AS owner_schema,c.relname AS owner_table,target.name AS target,
      array_agg(local_attr.attname::text ORDER BY pair.ordinality) AS local_keys,
      array_agg(remote_attr.attname::text ORDER BY pair.ordinality) AS target_keys
    FROM jsonb_array_elements_text(${JSON.stringify([...targets.keys()])}::jsonb) target(name)
    JOIN pg_constraint fk ON fk.confrelid=to_regclass(target.name) AND fk.contype='f'
    JOIN pg_class c ON c.oid=fk.conrelid JOIN pg_namespace ns ON ns.oid=c.relnamespace
    CROSS JOIN LATERAL unnest(fk.conkey,fk.confkey) WITH ORDINALITY pair(local_key,remote_key,ordinality)
    JOIN pg_attribute local_attr ON local_attr.attrelid=fk.conrelid AND local_attr.attnum=pair.local_key
    JOIN pg_attribute remote_attr ON remote_attr.attrelid=fk.confrelid AND remote_attr.attnum=pair.remote_key
    GROUP BY fk.oid,ns.nspname,c.relname,target.name`);
  for (const fk of foreignKeys) {
    const selected = targets.get(fk.target)!;
    if (!selected.length) continue;
    // Never let an unqualified public FK bind to an unrelated temporary table.
    const [resolved] = await db.execute(sql`SELECT to_regclass(format('%I',${fk.owner_table}::text))=
      to_regclass(format('%I.%I',${fk.owner_schema}::text,${fk.owner_table}::text)) AS same`);
    if (resolved?.same !== true) throw Error(`Terminal-rank references have an unresolved foreign owner relation: ${fk.owner_schema}.${fk.owner_table}`);
    // A scientific/materialization FK is not local read authority. All known
    // tuples are classified explicitly; do not lock or fetch millions of inert
    // report, classification, fit, inventory or receipt owners. Real path and
    // custody sources above retain their exact locks and ordinary proof.
    if (knownTerminalRankForeignOwner(fk)) continue;
    const where = sql`EXISTS(SELECT FROM ${sql.identifier(fk.target)} source
      WHERE source.id IN (${values(selected)}) AND ${sql.join(fk.local_keys.map((key,i) =>
        sql`r.${sql.identifier(key)}=source.${sql.identifier(fk.target_keys[i]!)}`),sql` AND `)})`;
    // Unknown contracts get no speculative index proof. A bounded small
    // relation can prove absence; a large unknown relation refuses outright.
    const rows = await read(fk.owner_table,fields(...fk.local_keys),[{where}],false);
    if (rows.length) throw Error(`Terminal-rank paths have unclassified registered foreign owner references: ${fk.owner_table}`);
  }

  // Only actual scalar path readers need global reverse discovery. Every
  // absolute, normalized, escaped, relative or dangling processor alias must
  // contain 'processor' or '%'. The exact partial predicate is checked against
  // a valid/ready/live index before inspecting its bounded candidate tuples.
  for (const contract of terminalRankPathReaders) {
    const ownership = contract.table === "solver_evidence_artifacts"
      ? fields("id","result_id","result_attempt_id","sim_job_id","engine_job_id","engine_case_slug")
      : contract.table === "result_media" || contract.table === "remote_asset_references"
        ? fields("id","result_id","result_attempt_id")
        : contract.table === "field_render_cache" ? fields("id","result_id")
            : fields("id","sim_job_id","engine_job_id","engine_case_slug");
    const paths = Object.fromEntries(Object.entries(contract.paths).map(([name, expression]) => [name,sql.raw(expression)]));
    const rows = await scopedRead(contract.table,{...ownership,...paths},[inventory(contract.table)]);
    check(rows,Object.keys(paths),row => relativeOwner(row) || row.engine_job_id === id || exact(row));
  }
}

type CompletedOrdinaryFiles = {
  complete: true; outcome: "duplicate-files"; planSha256: string; scientificSha256: string;
  mediaSha256: string; files: number; bytes: number; verifiedArchives: number;
  automaticVerification?: AutomaticVerification;
};
type ClosedWorkingFileRead = {
  version: 1; plan: string; filesSha256: string; workerInstance: string; assignment: string;
  files: number; bytes: number;
  sources: Array<{upload: string; directory: string; generation: string; manifest: string}>;
};

function checkClosedWorkingFileRead(read: unknown, saved: CompletedOrdinaryFiles,
  archives: Archive[], ordinaryPlan: string) {
  if (!read || typeof read !== "object" || Array.isArray(read))
    throw Error("Post-close ranks require the prior indexed working-file read");
  const value = read as Partial<ClosedWorkingFileRead>;
  if (value.version !== 1 || value.plan !== ordinaryPlan || !/^[a-f0-9]{64}$/.test(value.filesSha256 ?? "") ||
      typeof value.workerInstance !== "string" || !value.workerInstance ||
      typeof value.assignment !== "string" || !/^[a-f0-9]{64}$/.test(value.assignment) ||
      !Number.isSafeInteger(value.files) || value.files !== saved.files ||
      !Number.isSafeInteger(value.bytes) || value.bytes !== saved.bytes ||
      !Array.isArray(value.sources) || value.sources.length !== archives.length ||
      value.sources.some(source => !source || typeof source !== "object" ||
        typeof source.upload !== "string" || !source.upload ||
        typeof source.directory !== "string" ||
        !/^cases\/[A-Za-z0-9_.-]+\/a(?:0|[1-9][0-9]*)\/evidence$/.test(source.directory) ||
        typeof source.generation !== "string" || !/^[1-9][0-9]{0,19}$/.test(source.generation) ||
        typeof source.manifest !== "string" || !/^[a-f0-9]{64}$/.test(source.manifest)))
    throw Error("Post-close indexed working-file read is incomplete or changed");
  const expected = archives.map(a => ({
    upload: a.manifest.brokeredUploadId,
    directory: a.manifest.directory,
    generation: a.remote.generation,
    manifest: a.manifest.manifestSha256,
  }));
  if (canonicalAnalysisJson(value.sources) !== canonicalAnalysisJson(expected))
    throw Error("Post-close indexed working-file sources differ from signed ordinary archives");
}

/** Explicit standalone operation only. Reuse the unchanged completed sibling
 * verifier, finish all remote reads, then fence and revalidate the native apply. */
async function closedTerminalRankScratch(db: DB, engine: ClosedProgressiveBackend, id: string,
  options: ClosedProgressiveOptions): Promise<TerminalRankJobResult> {
  const same = (a: unknown, b: unknown) => a === undefined || b === undefined ? a === b : canonicalAnalysisJson(a) === canonicalAnalysisJson(b);
  const directory = options.preserveSolver;
  if (options.terminalRanks !== true || options.standaloneSibling !== true || options.keepMedia !== true ||
      options.historicalRaw || options.linkedContinuation !== undefined || options.automatic || options.registerCompletedRead || "startupOnly" in options ||
      options.expectedNativeOwner !== undefined || options.expectedRestoreSha256 !== undefined ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id) ||
      !directory || !/^cases\/[A-Za-z0-9_.-]+\/transient_a[0-9]+$/.test(directory) ||
      directory.split("/").some(p => p === "." || p === "..") || !engine.reclaimClosedTerminalRankScratch)
    throw Error("Terminal ranks require an explicit standalone named ordinary sibling scope");
  if ((options.verifyCompleted && (!options.inspect || !isSha256(options.expectedPlan))) ||
      (!options.inspect && (!isSha256(options.expectedPlan) || !isSha256(options.expectedScientificSha256) || !isSha256(options.expectedMediaSha256))))
    throw Error("Terminal-rank removal or verification requires its exact pinned proof");
  const signal = options.signal ?? AbortSignal.timeout(20 * 60_000);
  const ownerIdentity = sql`encode(sha256(convert_to(jsonb_build_array(j.request_payload,to_jsonb(p),
    s.instance_id,s.remote_solver_registered_id,s.upstream_base_url,s.remote_solver_transfer_paused,s.remote_solver_auth_token)::text,'UTF8')),'hex')`;
  const [loaded] = await db.execute(sql`SELECT j.strip_report->'closedProgressiveSiblingFiles' AS sibling,
    j.strip_report->'closedTerminalRankScratch' AS ranks,${ownerIdentity} AS owner
    FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId' WHERE j.id=${id}::uuid`);
  const saved = loaded?.sibling as CompletedSiblingFiles | undefined;
  if (loaded?.ranks != null && (typeof loaded.ranks !== "object" || Array.isArray(loaded.ranks)))
    throw Error("Invalid existing terminal-rank receipt");
  if (!saved || "startupOnly" in saved || saved.complete !== true || saved.outcome !== "signed-sibling-working-files" || hasPostCloseIdentity(saved) ||
      !isSha256(saved.planSha256) || !isSha256(saved.scientificSha256) || !isSha256(saved.mediaSha256) ||
      !saved.preservedSolver || saved.preservedSolver.directory !== directory || saved.preservedSolver.linkedContinuation !== undefined ||
      ![saved.files,saved.bytes,saved.verifiedArchives].every(n => Number.isSafeInteger(n) && n > 0) ||
      (saved.registeredTerminalPromise === undefined ? saved.registeredTerminalPromiseSha256 !== undefined :
        !isSha256(saved.registeredTerminalPromiseSha256) || terminalPromiseSha256(saved.registeredTerminalPromise) !== saved.registeredTerminalPromiseSha256))
    throw Error("Terminal ranks require the intact exact completed ordinary sibling receipt");
  const stop = terminalPromiseSha256(saved.registeredTerminalPromise);
  if (!matchesEvidencePins(options, saved) ||
      (options.expectedRegisteredStopSha256 !== undefined && options.expectedRegisteredStopSha256 !== stop) ||
      (!options.inspect && stop && options.expectedRegisteredStopSha256 !== stop))
    throw Error("Terminal-rank scientific, media or terminal owner proof differs from the original sibling receipt");
  // Refuse an unprovable reader catalogue before downloading/replaying cold
  // archives. The later unlocked and locked checks still run in full.
  await terminalRankReferences(db,id,[],false,false,options.timeoutMs);
  const replay: {manifests?: ClosedProgressiveManifest[]} = {};
  const ordinary = await closedProgressiveJob(db, {
    async reclaimClosedProgressiveFiles(job, proofs, expected, readbacks, nativeSignal) {
      if (replay.manifests || job !== id || expected !== undefined || readbacks?.length)
        throw Error("Terminal-rank verification requires one read-only ordinary replay");
      replay.manifests = proofs;
      return engine.reclaimClosedProgressiveFiles(job, proofs, undefined, undefined, nativeSignal);
    },
  }, id, {now:options.now,ageMs:options.ageMs,timeoutMs:options.timeoutMs,signal,
    inspect:true,verifyCompleted:true,keepMedia:true,preserveSolver:directory,
    expectedPlan:saved.planSha256,expectedScientificSha256:saved.scientificSha256,
    expectedMediaSha256:saved.mediaSha256,expectedRegisteredStopSha256:stop});
  const manifests = replay.manifests;
  const ordinaryPreservedSolver = "preservedSolver" in ordinary.plan ? ordinary.plan.preservedSolver : undefined;
  const ordinaryRegisteredTerminalPromise = "registeredTerminalPromise" in ordinary ? ordinary.registeredTerminalPromise : undefined;
  if ("terminalRanks" in ordinary || "postCloseRanks" in ordinary || !manifests || ordinary.plan.replayed !== true ||
      ordinary.plan.files !== saved.files || ordinary.plan.bytes !== saved.bytes ||
      !same(ordinaryPreservedSolver, saved.preservedSolver) ||
      ordinary.readbacks.length !== saved.verifiedArchives || ordinary.readbacks.length !== manifests.length ||
      !ordinary.keptMediaRows || ordinary.mediaSha256 !== saved.mediaSha256 ||
      !same(ordinaryRegisteredTerminalPromise, saved.registeredTerminalPromise))
    throw Error("Original sibling custody, science, media or owner differs from its completed receipt");
  const signed = manifests;
  const source = await proofs(db, id, ordinary.keptMediaRows, undefined, true);
  const liveScientificSha256 = createHash("sha256").update(JSON.stringify(source.archives.map(a => a.point))).digest("hex");
  if (!same(source.archives.map(a => a.manifest), signed) ||
      !sameScientificPointInventory(source.archives.map(a => a.point), ordinary.points, liveScientificSha256 !== ordinary.scientificSha256) ||
      ordinary.readbacks.some((r, i) => r.brokeredUploadId !== signed[i]!.brokeredUploadId ||
        r.generation !== source.archives[i]!.remote.generation || r.storedSha256 !== source.archives[i]!.remote.storedSha256 ||
        r.storedByteSize !== source.archives[i]!.remote.storedByteSize))
    throw Error("Terminal-rank archives differ from the exact verified ordinary read");
  const completedProof: CompletedScientificProof = {kind:"signed-sibling", identity:{
    plan:saved.planSha256, scientific:saved.scientificSha256, media:saved.mediaSha256, complete:true,
    files:saved.files, bytes:saved.bytes, preservedSolver:saved.preservedSolver,
    ...(saved.registeredTerminalPromise ? {registeredTerminalPromise:saved.registeredTerminalPromise} : {}),
    ...(saved.registeredTerminalPromiseSha256 ? {registeredTerminalPromiseSha256:saved.registeredTerminalPromiseSha256} : {}),
  }};
  const checkpointOptions = {legacyAssignment:true};
  const checkpoint = await assertRegisteredCheckpointReleased(db, id, signal, checkpointOptions);
  const checkRemote = async () => {
    if (terminalPromiseSha256(await registeredTerminalPromise(db, id, signal, Boolean(stop))) !== stop ||
        await assertRegisteredCheckpointReleased(db, id, signal, checkpointOptions) !== checkpoint)
      throw Error("Registered terminal ownership or checkpoint release changed during terminal-rank proof");
  };
  const checkDatabase = async (tx: DB, rankPlan?: ClosedTerminalRankScratchResponse, lock = false) => {
    signal.throwIfAborted();
    if (lock) {
      const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
        JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId' WHERE j.id=${id}::uuid
        FOR UPDATE OF j SKIP LOCKED FOR SHARE OF s,p SKIP LOCKED`);
      if (locked.length !== 1) throw Error("Terminal-rank job or registered owner is busy");
    }
    const media = await registeredImages(tx, id, lock, true);
    const [ready] = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      WHERE j.id=${id}::uuid AND ${eligible(options.now,options.ageMs,saved.planSha256,media,false,directory,saved.registeredTerminalPromise)}
        AND j.strip_report->'closedProgressiveSiblingFiles'=${JSON.stringify(saved)}::jsonb AND ${ownerIdentity}=${loaded!.owner}
        AND j.strip_report->'closedTerminalRankScratch' IS NOT DISTINCT FROM
          ${loaded!.ranks == null ? sql`NULL::jsonb` : sql`${JSON.stringify(loaded!.ranks)}::jsonb`}
        AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
        AND NOT EXISTS(SELECT FROM sim_urans_requests u WHERE u.state IN ${LIVE} AND u.continue_from_result_id IN
          (SELECT result_id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id))
        AND NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND (repair.state IN ('pending','running','retry_wait') OR repair.claim_expires_at>clock_timestamp()))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions recovery WHERE recovery.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND recovery.requested_action='continue_exact_case' AND recovery.state IN ('pending','routing','routed','waiting','blocked'))
        AND NOT EXISTS(SELECT FROM legacy_urans_archive_gap_recovery_actions recovery WHERE recovery.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND recovery.state IN ('pending','routing'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans recovery
          JOIN progressive_cfd_units unit ON unit.id=recovery.unit_id JOIN progressive_work work ON work.id=unit.work_id
          JOIN progressive_generations generation ON generation.id=work.generation_id
          JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
          JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
          WHERE recovery.parent_job_id=j.id AND generation.status='active'
            AND generation.plan_revision_id=campaign.current_plan_revision_id AND campaign.status IN ('active','attention','paused')
            AND unit.state IN ('pending','running','gap','blocked'))`);
    if (!ready) throw Error("Terminal-rank ownership, completion, lease or recovery eligibility changed");
    const fresh = await proofs(tx, id, media, undefined, true);
    if (!same(media, source.media) || fresh.base !== source.base || fresh.token !== source.token || fresh.instance !== source.instance ||
        !same(fresh.archives, source.archives))
      throw Error("Terminal-rank scientific evidence, media or archive custody changed");
    if (liveScientificSha256 !== ordinary.scientificSha256) {
      const replayed = await completedScientificPoints(tx, id, fresh.instance, fresh.archives.map(a => a.point), completedProof);
      if (createHash("sha256").update(JSON.stringify(replayed.points)).digest("hex") !== ordinary.scientificSha256 ||
          canonicalAnalysisJson(replayed.points) !== canonicalAnalysisJson(ordinary.points))
        throw Error("Terminal-rank scientific point evidence changed during locked readback");
    }
    await terminalRankReferences(tx, id, rankPlan?.rankScratchPaths ?? [], lock, false, options.timeoutMs, true);
  };
  const checkDatabaseRead = async (rankPlan?: ClosedTerminalRankScratchResponse) => db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, options.timeoutMs, false);
    return checkDatabase(tx, rankPlan);
  });
  await checkRemote();
  await checkDatabaseRead();
  const plan = await engine.reclaimClosedTerminalRankScratch(id, signed, undefined, undefined, signal);
  checkTerminalRankPlan(plan, id, directory, signed, "planned");
  if (options.expectedPlan !== undefined && options.expectedPlan !== plan.plan)
    throw Error("Terminal-rank plan differs from the pinned proof");
  const identity = {planSha256:plan.plan,siblingPlanSha256:saved.planSha256,scientificSha256:ordinary.scientificSha256,
    mediaSha256:ordinary.mediaSha256,preservedSolver:{directory},files:plan.files,bytes:plan.bytes,
    verifiedArchives:ordinary.readbacks.length,workingPathsSha256:plan.workingPathsSha256,
    plannedAllocatedBytes:plan.plannedAllocatedBytes,rankScratchPaths:plan.rankScratchPaths,
    ...(saved.registeredTerminalPromise ? {registeredTerminalPromise:saved.registeredTerminalPromise,
      registeredTerminalPromiseSha256:stop!} : {})};
  const prior = loaded!.ranks as Record<string, unknown> | null;
  if (prior && (prior.complete !== true || prior.outcome !== "terminal-rank-scratch" || hasPostCloseIdentity(prior) ||
      Object.entries(identity).some(([key,value]) => !same(prior[key],value)) ||
      (!saved.registeredTerminalPromise && (prior.registeredTerminalPromise !== undefined || prior.registeredTerminalPromiseSha256 !== undefined))))
    throw Error("A different terminal-rank receipt already owns this job");
  if ((options.verifyCompleted || prior) && (!prior || plan.replayed !== true || plan.remainingFiles !== 0))
    throw Error("The exact terminal-rank completion receipt or native post-check is missing");
  await checkRemote();
  await checkDatabaseRead(plan);
  const result: TerminalRankJobResult = {terminalRanks:true,siblingPlanSha256:saved.planSha256,plan,
    points:ordinary.points,readbacks:ordinary.readbacks,scientificSha256:ordinary.scientificSha256,
    mediaSha256:ordinary.mediaSha256,keptMediaRows:ordinary.keptMediaRows,
    ...(saved.registeredTerminalPromise ? {registeredTerminalPromise:saved.registeredTerminalPromise,
      registeredTerminalPromiseSha256:stop!} : {}),settled:false};
  if (options.inspect) return result;
  // No archive, checkpoint-owner or media network read occurs under these locks.
  const applied = await db.transaction(async (raw: unknown) => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, options.timeoutMs);
    await checkDatabase(tx, plan, true);
    const done = await engine.reclaimClosedTerminalRankScratch!(id, signed, plan.plan!, ordinary.readbacks, signal);
    checkTerminalRankPlan(done, id, directory, signed, "reclaimed");
    if ((plan.replayed && !done.replayed) ||
        !same([done.plan,done.files,done.bytes,done.preservedSolver,done.rankScratchPaths,done.workingPathsSha256,done.plannedAllocatedBytes,done.workingPaths ?? null],
      [plan.plan,plan.files,plan.bytes,plan.preservedSolver,plan.rankScratchPaths,plan.workingPathsSha256,plan.plannedAllocatedBytes,plan.workingPaths ?? null]))
      throw Error("Terminal-rank removal differs from its exact preview");
    await checkDatabase(tx, plan);
    if (!prior) {
      const changed = await tx.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,ARRAY['closedTerminalRankScratch'],
        ${JSON.stringify({...identity,complete:true,outcome:"terminal-rank-scratch"})}::jsonb || jsonb_build_object('checkedAt',clock_timestamp()))
        WHERE id=${id}::uuid AND strip_report->'closedProgressiveSiblingFiles'=${JSON.stringify(saved)}::jsonb
          AND strip_report->'closedTerminalRankScratch' IS NULL RETURNING strip_report->'closedTerminalRankScratch' AS receipt`);
      if (changed.length !== 1 || changed[0]!.receipt === null)
        throw Error("Terminal-rank completion receipt was not recorded");
      const receipt = changed[0]!.receipt as Record<string, unknown>;
      if (receipt.complete !== true || Object.entries(identity).some(([key,value]) => !same(receipt[key],value)))
        throw Error("Terminal-rank stored completion receipt differs from the verified removal");
    }
    signal.throwIfAborted();
    return done;
  });
  return {...result,plan:applied,allocation:applied.allocation ?? null,settled:true};
}

/** Release only old post-close MPI rank fields after a completed ordinary
 * duplicate-file plan and its indexed read have been independently verified. */
async function closedPostCloseRankScratch(db: DB, engine: ClosedProgressiveBackend, id: string,
  options: ClosedProgressiveOptions): Promise<PostCloseRankJobResult> {
  const same = (a: unknown, b: unknown) => a === undefined || b === undefined ? a === b : canonicalAnalysisJson(a) === canonicalAnalysisJson(b);
  const ordinaryPlan = options.ordinaryPlan;
  if (options.postCloseRanks !== true || options.terminalRanks !== undefined || options.standaloneSibling !== undefined ||
      options.keepMedia !== true || Object.prototype.hasOwnProperty.call(options, "historicalRaw") ||
      options.preserveSolver !== undefined || options.linkedContinuation !== undefined ||
      Object.prototype.hasOwnProperty.call(options, "automatic") ||
      Object.prototype.hasOwnProperty.call(options, "registerCompletedRead") ||
      options.expectedRegisteredStopSha256 !== undefined || options.expectedNativeOwner !== undefined ||
      options.expectedRestoreSha256 !== undefined ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[0-9a-f]{12}$/.test(id) || !isSha256(ordinaryPlan) ||
      !engine.reclaimClosedPostCloseRankScratch)
    throw Error("Post-close ranks require one explicit keep-media ordinary plan scope");
  if ((options.verifyCompleted && (!options.inspect || !isSha256(options.expectedPlan))) ||
      (!options.inspect && (!isSha256(options.expectedPlan) || !isSha256(options.expectedScientificSha256) || !isSha256(options.expectedMediaSha256))))
    throw Error("Post-close rank removal or verification requires its exact pinned proof");
  const signal = options.signal ?? AbortSignal.timeout(20 * 60_000);
  const ownerIdentity = sql`encode(sha256(convert_to(jsonb_build_array(j.request_payload,to_jsonb(p),
    s.instance_id,s.remote_solver_registered_id,s.upstream_base_url,s.remote_solver_transfer_paused,s.remote_solver_auth_token)::text,'UTF8')),'hex')`;
  const [loaded] = await db.execute(sql`SELECT j.strip_report->'closedProgressiveFiles' AS ordinary,
    j.strip_report->'closedWorkingFileRead' AS working,
    j.strip_report->'closedPostCloseRankScratch' AS ranks,${ownerIdentity} AS owner
    FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId' WHERE j.id=${id}::uuid`);
  const saved = loaded?.ordinary as CompletedOrdinaryFiles | undefined;
  const indexed = loaded?.working;
  const automaticReceipt = saved?.automaticVerification;
  const automaticReceiptValid = automaticReceipt === undefined ||
    (automaticReceipt !== null && automaticReceipt.state === "verified" &&
      isClosedProgressiveNativeOwner(automaticReceipt.owner) &&
      /^[a-f0-9]{64}$/.test(automaticReceipt.restoreSha256) &&
      typeof automaticReceipt.verifiedAt === "string" && automaticReceipt.verifiedAt.length > 0);
  if (loaded?.ranks != null && (typeof loaded.ranks !== "object" || Array.isArray(loaded.ranks)))
    throw Error("Invalid existing post-close rank receipt");
  if (!saved || saved.complete !== true || saved.outcome !== "duplicate-files" || !validOrdinaryFilePins(saved) ||
      saved.planSha256 !== ordinaryPlan || !isSha256(saved.mediaSha256) || !automaticReceiptValid ||
      ![saved.files,saved.bytes,saved.verifiedArchives].every(n => Number.isSafeInteger(n) && n >= 0))
    throw Error("Post-close ranks require the intact exact completed ordinary receipt");
  if (!matchesEvidencePins(options, saved))
    throw Error("Post-close rank scientific or media proof differs from the original ordinary receipt");

  await terminalRankReferences(db,id,[],false,true,options.timeoutMs);
  const replay: {manifests?: ClosedProgressiveManifest[]} = {};
  const ordinary = await closedProgressiveJob(db, {
    ...(automaticReceipt ? {
      async restoreArchive(job: string, manifest: ClosedProgressiveManifest,
                            remote: ProgressiveEvidenceCustodyReceipt["remote"], body: ReadableStream<Uint8Array>,
                            nativeSignal: AbortSignal) {
        if (!engine.restoreArchive) throw Error("Post-close ranks require the verified native archive reader");
        return engine.restoreArchive(job, manifest, remote, body, nativeSignal);
      },
    } : {}),
    async reclaimClosedProgressiveFiles(job, proofs, expected, readbacks, nativeSignal) {
      if (replay.manifests || job !== id || expected !== undefined || readbacks?.length)
        throw Error("Post-close rank verification requires one read-only ordinary replay");
      replay.manifests = proofs;
      return engine.reclaimClosedProgressiveFiles(job, proofs, undefined, undefined, nativeSignal);
    },
  }, id, {now:options.now,ageMs:options.ageMs,timeoutMs:options.timeoutMs,signal,
    inspect:true,verifyCompleted:true,keepMedia:true,expectedPlan:saved.planSha256,
    expectedScientificSha256:saved.scientificSha256,expectedMediaSha256:saved.mediaSha256,
    ...(automaticReceipt ? {automatic:true,registerCompletedRead:true,expectedNativeOwner:automaticReceipt.owner,
      expectedRestoreSha256:automaticReceipt.restoreSha256} : {})});
  const manifests = replay.manifests;
  if ("terminalRanks" in ordinary || "postCloseRanks" in ordinary || !manifests || ordinary.plan.replayed !== true ||
      ordinary.plan.files !== saved.files || ordinary.plan.bytes !== saved.bytes ||
      hasSiblingIdentity(ordinary.plan) ||
      ordinary.readbacks.length !== saved.verifiedArchives || ordinary.readbacks.length !== manifests.length ||
      !ordinary.keptMediaRows || ordinary.mediaSha256 !== saved.mediaSha256)
    throw Error("Original ordinary custody, science, media or native post-check differs from its completed receipt");
  if (automaticReceipt) {
    const workingRead = "workingRead" in ordinary ? ordinary.workingRead : undefined;
    if (!workingRead || canonicalAnalysisJson(workingRead) !== canonicalAnalysisJson(indexed))
      throw Error("Post-close indexed working-file read differs from the exact native replay");
  }
  const failedUrans = (points: readonly ScientificPoint[]) => {
    if (points.some(point => point.regime !== "urans" || point.status !== "failed"))
      throw Error("Post-close ranks require every signed ordinary point to be a failed URANS result");
  };
  failedUrans(ordinary.points);
  const signed = manifests;
  const source = await proofs(db, id, ordinary.keptMediaRows, undefined, true);
  const liveScientificSha256 = createHash("sha256").update(JSON.stringify(source.archives.map(a => a.point))).digest("hex");
  if (!same(source.archives.map(a => a.manifest), signed) ||
      !sameScientificPointInventory(source.archives.map(a => a.point), ordinary.points, liveScientificSha256 !== ordinary.scientificSha256) ||
      ordinary.readbacks.some((r, i) => r.brokeredUploadId !== signed[i]!.brokeredUploadId ||
        r.generation !== source.archives[i]!.remote.generation || r.storedSha256 !== source.archives[i]!.remote.storedSha256 ||
        r.storedByteSize !== source.archives[i]!.remote.storedByteSize))
    throw Error("Post-close archives differ from the exact verified ordinary read");
  failedUrans(source.archives.map(a => a.point));
  const completedProof: CompletedScientificProof | undefined = automaticReceipt ? {kind:"automatic", identity:{
    plan:saved.planSha256, scientific:saved.scientificSha256, owner:automaticReceipt.owner,
    restore:automaticReceipt.restoreSha256, media:saved.mediaSha256, complete:true,
    files:saved.files, bytes:saved.bytes,
  }} : undefined;
  checkClosedWorkingFileRead(indexed, saved, source.archives, saved.planSha256);
  const workingReadSha256 = createHash("sha256").update(canonicalAnalysisJson(indexed)).digest("hex");
  const checkpointOptions = {legacyAssignment:true};
  const checkpoint = await assertRegisteredCheckpointReleased(db, id, signal, checkpointOptions);
  const checkRemote = async () => {
    if (await assertRegisteredCheckpointReleased(db, id, signal, checkpointOptions) !== checkpoint)
      throw Error("Registered checkpoint ownership changed during post-close rank proof");
  };
  const checkDatabase = async (tx: DB, rankPlan?: ClosedPostCloseRankScratchResponse, lock = false) => {
    signal.throwIfAborted();
    if (lock) {
      const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
        JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId' WHERE j.id=${id}::uuid
        FOR UPDATE OF j SKIP LOCKED FOR SHARE OF s,p SKIP LOCKED`);
      if (locked.length !== 1) throw Error("Post-close rank job or registered owner is busy");
    }
    const media = await registeredImages(tx, id, lock, true);
    const [ready] = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      WHERE j.id=${id}::uuid AND j.status='cancelled'
        AND ${eligible(options.now,options.ageMs,saved.planSha256,media,false,undefined,undefined)}
        AND j.strip_report->'closedProgressiveFiles'=${JSON.stringify(saved)}::jsonb
        AND j.strip_report->'closedWorkingFileRead'=${JSON.stringify(indexed)}::jsonb
        AND ${ownerIdentity}=${loaded!.owner}
        AND j.strip_report->'closedPostCloseRankScratch' IS NOT DISTINCT FROM
          ${loaded!.ranks == null ? sql`NULL::jsonb` : sql`${JSON.stringify(loaded!.ranks)}::jsonb`}
        AND NOT (j.strip_report ? 'closedProgressiveSiblingFiles')
        AND NOT (j.strip_report ? 'historicalRawFiles')
        AND NOT (j.request_payload ? 'preserveSolver')
        AND NOT (j.request_payload ? 'linkedContinuation')
        AND NOT (j.request_payload ? 'historicalRaw')
        AND NOT (j.request_payload ? 'automatic')
        AND NOT (j.request_payload ? 'autoselection')
        AND NOT (j.request_payload ? 'autoSelection')
        AND NOT (j.request_payload ? 'autoSelect')
        AND NOT EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id)
          AND (a.regime IS DISTINCT FROM 'urans' OR a.status IS DISTINCT FROM 'failed'))
        AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
        AND NOT EXISTS(SELECT FROM sim_urans_requests u WHERE u.state IN ${LIVE} AND u.continue_from_result_id IN
          (SELECT result_id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id))
        AND NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND (repair.state IN ('pending','running','retry_wait') OR repair.claim_expires_at>clock_timestamp()))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions recovery WHERE recovery.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND recovery.requested_action='continue_exact_case' AND recovery.state IN ('pending','routing','routed','waiting','blocked'))
        AND NOT EXISTS(SELECT FROM legacy_urans_archive_gap_recovery_actions recovery WHERE recovery.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)
          AND recovery.state IN ('pending','routing'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans recovery
          JOIN progressive_cfd_units unit ON unit.id=recovery.unit_id JOIN progressive_work work ON work.id=unit.work_id
          JOIN progressive_generations generation ON generation.id=work.generation_id
          JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
          JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
          WHERE recovery.parent_job_id=j.id AND generation.status='active'
            AND generation.plan_revision_id=campaign.current_plan_revision_id AND campaign.status IN ('active','attention','paused')
            AND unit.state IN ('pending','running','gap','blocked'))`);
    if (!ready) throw Error("Post-close rank ownership, completion, lease or recovery eligibility changed");
    const fresh = await proofs(tx, id, media, undefined, true);
    failedUrans(fresh.archives.map(a => a.point));
    if (!same(media, source.media) || fresh.base !== source.base || fresh.token !== source.token || fresh.instance !== source.instance ||
        !same(fresh.archives, source.archives))
      throw Error("Post-close scientific evidence, media or archive custody changed");
    if (completedProof && liveScientificSha256 !== ordinary.scientificSha256) {
      const replayed = await completedScientificPoints(tx, id, fresh.instance, fresh.archives.map(a => a.point), completedProof);
      if (createHash("sha256").update(JSON.stringify(replayed.points)).digest("hex") !== ordinary.scientificSha256 ||
          canonicalAnalysisJson(replayed.points) !== canonicalAnalysisJson(ordinary.points))
        throw Error("Post-close scientific point evidence changed during locked readback");
    }
    const [current] = await tx.execute(sql`SELECT strip_report->'closedWorkingFileRead' AS working FROM sim_jobs WHERE id=${id}::uuid`);
    checkClosedWorkingFileRead(current?.working, saved, fresh.archives, saved.planSha256);
    if (canonicalAnalysisJson(current?.working) !== canonicalAnalysisJson(indexed))
      throw Error("Post-close indexed working-file read changed");
    await terminalRankReferences(tx, id, rankPlan?.rankScratchPaths ?? [], lock, true, options.timeoutMs, true);
  };
  const checkDatabaseRead = async (rankPlan?: ClosedPostCloseRankScratchResponse) => db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, options.timeoutMs, false);
    return checkDatabase(tx, rankPlan);
  });
  await checkRemote();
  await checkDatabaseRead();
  const plan = await engine.reclaimClosedPostCloseRankScratch(id, signed, undefined, undefined, signal);
  checkPostCloseRankPlan(plan, id, saved.planSha256, signed, "planned");
  if (options.expectedPlan !== undefined && options.expectedPlan !== plan.plan)
    throw Error("Post-close rank plan differs from the pinned proof");
  const identity = {planSha256:plan.plan,ordinaryPlanSha256:saved.planSha256,scientificSha256:ordinary.scientificSha256,
    mediaSha256:ordinary.mediaSha256,files:plan.files,bytes:plan.bytes,verifiedArchives:ordinary.readbacks.length,
    workingPathsSha256:plan.workingPathsSha256,plannedAllocatedBytes:plan.plannedAllocatedBytes,
    rankScratchPaths:plan.rankScratchPaths,workingReadSha256,
  };
  const prior = loaded!.ranks as Record<string, unknown> | null;
  if (prior && (prior.complete !== true || prior.outcome !== "post-close-rank-scratch" ||
      hasSiblingIdentity(prior) ||
      Object.entries(identity).some(([key,value]) => !same(prior[key],value))))
    throw Error("A different post-close rank receipt already owns this job");
  if ((options.verifyCompleted || prior) && (!prior || plan.replayed !== true || plan.remainingFiles !== 0))
    throw Error("The exact post-close rank completion receipt or native post-check is missing");
  await checkRemote();
  await checkDatabaseRead(plan);
  const result: PostCloseRankJobResult = {postCloseRanks:true,ordinaryPlanSha256:saved.planSha256,plan,
    points:ordinary.points,readbacks:ordinary.readbacks,scientificSha256:ordinary.scientificSha256,
    mediaSha256:ordinary.mediaSha256,keptMediaRows:ordinary.keptMediaRows,settled:false};
  if (options.inspect) return result;
  const applied = await db.transaction(async (raw: unknown) => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, options.timeoutMs);
    await checkDatabase(tx, plan, true);
    const done = await engine.reclaimClosedPostCloseRankScratch!(id, signed, plan.plan!, ordinary.readbacks, signal);
    checkPostCloseRankPlan(done, id, saved.planSha256, signed, "reclaimed");
    if ((plan.replayed && !done.replayed) ||
        !same([done.plan,done.ordinaryPlanSha256,done.files,done.bytes,done.rankScratchPaths,done.workingPathsSha256,
      done.plannedAllocatedBytes,done.workingPaths ?? null],
      [plan.plan,plan.ordinaryPlanSha256,plan.files,plan.bytes,plan.rankScratchPaths,plan.workingPathsSha256,
        plan.plannedAllocatedBytes,plan.workingPaths ?? null]))
      throw Error("Post-close rank removal differs from its exact preview");
    await checkDatabase(tx, plan);
    if (!prior) {
      const changed = await tx.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,ARRAY['closedPostCloseRankScratch'],
        ${JSON.stringify({...identity,complete:true,outcome:"post-close-rank-scratch"})}::jsonb || jsonb_build_object('checkedAt',clock_timestamp()))
        WHERE id=${id}::uuid AND strip_report->'closedProgressiveFiles'=${JSON.stringify(saved)}::jsonb
          AND strip_report->'closedWorkingFileRead'=${JSON.stringify(indexed)}::jsonb
          AND strip_report->'closedPostCloseRankScratch' IS NULL
          AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${ordinaryPlan}
        RETURNING strip_report->'closedPostCloseRankScratch' AS receipt`);
      if (changed.length !== 1 || changed[0]!.receipt === null)
        throw Error("Post-close rank completion receipt was not recorded");
      const receipt = changed[0]!.receipt as Record<string, unknown>;
      if (receipt.complete !== true || Object.entries(identity).some(([key,value]) => !same(receipt[key],value)))
        throw Error("Post-close rank stored completion receipt differs from the verified removal");
    }
    signal.throwIfAborted();
    return done;
  });
  return {...result,plan:applied,allocation:applied.allocation ?? null,settled:true};
}

/** Reuse the signed scientific roster and exhaustive native restore without an
 * ordinary completion, strip write, or working-file registration. Admission and
 * final row fences belong to the explicit legacy retirement controller. */
export async function inspectLegacyClosedRansCustody(
  db: DB,
  engine: Pick<ClosedProgressiveBackend, "restoreArchive"> & {
    inspectLegacyClosedRans: import("./retention-files").RetentionFiles["inspectLegacyClosedRans"];
  },
  id: string,
  signal: AbortSignal,
) {
  if (!engine.restoreArchive) throw Error("Legacy adoption requires the native all-member reader");
  const load = async () => {
    // The explicit legacy controller binds the unchanged accepted/needs_urans
    // classifications. They do not change signed solver points or image proof.
    const media = await registeredImages(db,id,false,true);
    const source = await proofs(db,id,media,undefined,true,false);
    if (!source.archives.length || source.archives.length > 32 || source.archives.some(a =>
      a.point.regime !== "rans" || a.point.status !== "done" || a.manifest.historicalRaw ||
      a.manifest.regime !== undefined || a.manifest.keepMedia?.length !== 8))
      throw Error("Legacy adoption requires complete RANS attempts with eight original images");
    return source;
  };
  const source = await load();
  const assignment = await assertOrdinaryRegisteredCustody(db,id,signal);
  if (await assertRegisteredCheckpointReleased(db,id,signal) !== assignment)
    throw Error("Legacy checkpoint authority changed");
  const manifests = source.archives.map(a => a.manifest);
  const {scientificResult,...inventory} = await engine.inspectLegacyClosedRans(id,manifests,signal);
  if (!isClosedProgressiveNativeOwner(inventory.nativeOwner)) throw Error("Legacy native owner is incomplete");
  // The trusted scientific reader hashes the complete original point, including
  // its physical condition, coefficients, histories and evidence references.
  // Keep the full payload out of the adoption receipt; result.json itself is
  // pinned by the exact native file inventory and re-read before detach.
  const reported = progressiveReportedPointSources(scientificResult);
  const signedPoints = new Set(source.archives.map(a => a.point.pointSignature));
  if (reported.length !== signedPoints.size || reported.some(p => !signedPoints.has(p.contentSignature)))
    throw Error("Legacy native scientific points differ from signed custody");
  const readbacks: ClosedProgressiveReadback[] = [];
  for (const archive of source.archives) {
    signal.throwIfAborted();
    const url = new URL(`/api/sync/v1/evidence-uploads/${archive.manifest.brokeredUploadId}/download`,source.base);
    const body = await withClosedProgressiveArchiveAdmissionRetry(
      () => openProgressiveArchive(url.toString(), source.token, archive.remote, signal),
      signal,
    );
    let restored: VerifiedArchiveRestore;
    try { restored = await engine.restoreArchive(id,archive.manifest,archive.remote,body,signal); }
    finally { await body.cancel().catch(() => undefined); }
    readbacks.push({brokeredUploadId:archive.manifest.brokeredUploadId,generation:archive.remote.generation,
      storedSha256:archive.remote.storedSha256,storedByteSize:archive.remote.storedByteSize,
      verifiedAt:new Date().toISOString(),restored});
  }
  if (await assertOrdinaryRegisteredCustody(db,id,signal) !== assignment ||
      await assertRegisteredCheckpointReleased(db,id,signal) !== assignment)
    throw Error("Legacy registered owner changed during restore");
  const fresh = await load();
  if (canonicalAnalysisJson(fresh) !== canonicalAnalysisJson(source))
    throw Error("Legacy scientific custody changed during restore");
  const points = source.archives.map(a => a.point);
  return {assignment,manifests,inventory,readbacks,points,
    scientificSha256:createHash("sha256").update(canonicalAnalysisJson(points)).digest("hex")};
}

export async function closedProgressiveJob(
  db: DB,
  engine: ClosedProgressiveBackend,
  id: string,
  options: ClosedProgressiveOptions,
) {
  const startupOnly = options.startupOnly === true;
  const cancelledPartial = options.cancelledPartial === true;
  if (cancelledPartial && (options.automatic || options.historicalRaw || options.preserveSolver ||
      options.startupOnly || options.terminalRanks || options.postCloseRanks || options.ordinaryPlan ||
      options.registerCompletedRead || options.verifyCompleted || options.linkedContinuation !== undefined ||
      options.expectedPlan !== undefined))
    throw Error("Cancelled-partial adoption requires its isolated read-only scope");
  if ("startupOnly" in options && (!startupOnly || options.standaloneSibling !== true || options.keepMedia !== true ||
      options.historicalRaw || options.linkedContinuation !== undefined || "terminalRanks" in options ||
      "postCloseRanks" in options || "ordinaryPlan" in options ||
      options.automatic || options.registerCompletedRead || !options.preserveSolver ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id)))
    throw Error("Startup-only requires an explicit standalone named keep-media sibling scope");
  if (options.postCloseRanks !== undefined) {
    if (options.postCloseRanks !== true || options.terminalRanks !== undefined)
      throw Error("Invalid explicit post-close-rank scope");
    return closedPostCloseRankScratch(db, engine, id, options);
  }
  if (options.ordinaryPlan !== undefined)
    throw Error("An ordinary plan binding requires explicit post-close ranks");
  if (options.terminalRanks !== undefined) {
    if (options.terminalRanks !== true) throw Error("Invalid explicit terminal-rank scope");
    return closedTerminalRankScratch(db, engine, id, options);
  }
  const { now, timeoutMs, fastHandoff } = options;
  if (fastHandoff !== undefined && (!isSha256(fastHandoff) || !options.automatic ||
      configuredDeploymentRole() !== "remote-solver" || options.historicalRaw || options.preserveSolver))
    throw Error("Invalid automatic FAST handoff");
  const ageMs = fastHandoff ? 0 : options.ageMs;
  const handoff = fastHandoff ? sql`AND ${completedFastHandoff}
    AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${fastHandoff}` : sql``;
  let frameCustody = options.frameCustody;
  if (frameCustody === undefined && !options.prepareFrameCustody && options.automatic)
    frameCustody = await loadFrameImageCustodyReceipts(db, id);
  if (options.registerCompletedRead && (!options.inspect || !options.verifyCompleted || !options.expectedPlan))
    throw Error("Working-file registration requires an exact completed read-only replay");
  const verifyNative = options.automatic || options.registerCompletedRead || cancelledPartial;
  if (verifyNative && (!engine.restoreArchive || options.preserveSolver || options.historicalRaw))
    throw Error("Automatic retention requires its verified native archive reader");
  const inspectMedia = options.keepMedia || options.automatic || cancelledPartial;
  if (options.preserveSolver !== undefined &&
      (!options.keepMedia || options.historicalRaw || !/^cases\/[a-zA-Z0-9_.-]+\/transient_a[0-9]+$/.test(options.preserveSolver) ||
        options.preserveSolver.split("/").some(p => p === "." || p === "..")))
    throw Error("Invalid named solver preservation scope");
  if (options.preserveSolver && !options.inspect &&
      (!options.expectedPlan || !options.expectedScientificSha256 || !options.expectedMediaSha256))
    throw Error("Signed sibling removal requires the exact plan, scientific evidence and media proof");
  if (options.verifyCompleted && (!options.inspect || !options.expectedPlan))
    throw new Error("Completed-plan verification must be read-only and exact");
  const historical = options.historicalRaw
    ? await historicalCustody(db, id, options.signal)
    : undefined;
  if (options.linkedContinuation !== undefined && !options.preserveSolver) throw Error("Continuation links require a preserved solver");
  const hubStop = options.preserveSolver || cancelledPartial
    ? await registeredTerminalPromise(db, id, options.signal,
      cancelledPartial || Boolean(options.expectedRegisteredStopSha256), cancelledPartial)
    : undefined;
  const stopSha256 = terminalPromiseSha256(hubStop);
  if ((options.expectedRegisteredStopSha256 !== undefined && options.expectedRegisteredStopSha256 !== stopSha256) ||
      (!options.inspect && hubStop && !options.expectedRegisteredStopSha256))
    throw Error("Registered terminal source differs from the pinned read-only proof");
  const restoreSignal = options.signal ?? AbortSignal.timeout(20 * 60_000);
  const loadSource = async (frameProof: FrameImageCustodyReceipt[] | undefined) => db.transaction(async (raw) => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, timeoutMs);
    if (options.linkedContinuation !== undefined)
      await assertClosedContinuation(tx, id, options.preserveSolver!, options.linkedContinuation, false);
    const media = inspectMedia
      ? await registeredImages(tx, id, false, !historical)
      : [];
    const saved = closedFileReceipt(options.historicalRaw, options.preserveSolver);
    const [ready] = await tx.execute<{id: string; scientificSha256?: unknown; mediaSha256?: unknown}>(
      sql`SELECT j.id${options.verifyCompleted ? sql`,
        (${saved})->'scientificSha256' AS "scientificSha256", (${saved})->'mediaSha256' AS "mediaSha256"` : sql``}
        FROM sim_jobs j WHERE j.id=${id}::uuid AND ${eligible(now, ageMs, options.verifyCompleted ? options.expectedPlan : undefined, media, options.historicalRaw, options.preserveSolver, hubStop, options.automatic, cancelledPartial)} ${handoff}`,
    );
    if (!ready)
      throw new Error(
        "Job has active ownership, a retention refusal, unbound media or an existing completion",
      );
    if (options.verifyCompleted && !matchesEvidencePins(options, ready))
      throw Error("Completed scientific or media evidence differs from the pinned proof");
    let completedSibling: CompletedSiblingFiles | undefined;
    if (options.preserveSolver && options.verifyCompleted) {
      const [saved] = await tx.execute(sql`SELECT strip_report->'closedProgressiveSiblingFiles' AS receipt
        FROM sim_jobs WHERE id=${id}::uuid`);
      completedSibling = saved?.receipt as CompletedSiblingFiles | undefined;
      if (!completedSibling || completedSibling.complete !== true || completedSibling.planSha256 !== options.expectedPlan)
        throw Error("Completed sibling receipt differs from the exact replay");
      checkStartupScope(completedSibling, startupOnly);
      if (startupOnly && (completedSibling.outcome !== "signed-sibling-working-files" ||
          ![completedSibling.files, completedSibling.bytes, completedSibling.verifiedArchives].every(n => Number.isSafeInteger(n) && n > 0) ||
          !/^[a-f0-9]{64}$/.test(completedSibling.scientificSha256) || !/^[a-f0-9]{64}$/.test(completedSibling.mediaSha256) ||
          terminalPromiseSha256(completedSibling.registeredTerminalPromise) !== stopSha256 ||
          (completedSibling.registeredTerminalPromiseSha256 ?? null) !== stopSha256))
        throw Error("Completed startup sibling receipt differs from the signed evidence or owner");
    }
    return {...await proofs(tx, id, media, historical, options.keepMedia, options.automatic, frameProof), completedSibling};
  });
  // Frame images are separate from the engine bundle. The first pass binds the
  // exact signed point set without authorizing any local deletion. The worker
  // callback then validates the complete local frame inventory and transfers
  // only a serialized bounded window. A second proof pass adds the immutable
  // receipts before the native planner is allowed to inspect or remove files.
  let source = await loadSource(frameCustody);
  if (options.prepareFrameCustody && frameCustody === undefined) {
    frameCustody = await options.prepareFrameCustody(
      id,
      source.archives.map(({ point }) => ({
        attemptId: point.attemptId,
        resultId: point.resultId,
        pointSignature: point.pointSignature,
      })),
      restoreSignal,
    );
    source = await loadSource(frameCustody);
  }
  if (cancelledPartial) {
    const [state] = await db.execute(sql`SELECT status,engine_state,total_cases,completed_cases
      FROM sim_jobs WHERE id=${id}::uuid`);
    const points = source.archives.map((archive) => archive.point);
    const successful = points.filter((point) => point.status === "done").length;
    const mediaByAttempt = new Map<string, number>();
    for (const media of source.media)
      mediaByAttempt.set(String(media.attemptId), (mediaByAttempt.get(String(media.attemptId)) ?? 0) + 1);
    if (!hubStop || hubStop.promiseState === undefined || hubStop.jobState !== "cancelled" ||
        hubStop.engineState !== "cancelled" || state?.status !== "cancelled" || state?.engine_state !== "cancelled" ||
        !Number.isSafeInteger(Number(state.total_cases)) || !Number.isSafeInteger(Number(state.completed_cases)) ||
        Number(state.total_cases) <= Number(state.completed_cases) || Number(state.completed_cases) !== points.length ||
        !points.length || !successful || points.some((point) => point.regime !== "urans" || !["done", "failed"].includes(String(point.status))) ||
        points.some((point) => (point.status === "done" ? mediaByAttempt.get(point.attemptId) !== 8 : mediaByAttempt.has(point.attemptId))) ||
        source.media.length !== successful * 8)
      throw Error("Cancelled partial job is not a complete proven URANS prefix");
  }
  const ordinaryAssignment = verifyNative ? await assertOrdinaryRegisteredCustody(db,id,restoreSignal) : undefined;
  const checkpointOptions = { legacyAssignment: !verifyNative, historical: Boolean(options.historicalRaw) };
  const manifests = source.archives.map((a) => a.manifest);
  const nativeScope: ClosedProgressiveReclaimScope | undefined = startupOnly ? {startupOnly:true} : undefined;
  const plan = await engine.reclaimClosedProgressiveFiles(id, manifests, undefined, undefined, options.signal, nativeScope);
  checkReceipt(plan, id, "planned");
  checkStartupScope(plan, startupOnly);
  if (source.completedSibling && (canonicalAnalysisJson(source.completedSibling.preservedSolver) !== canonicalAnalysisJson(plan.preservedSolver) ||
      source.completedSibling.files !== plan.files || source.completedSibling.bytes !== plan.bytes ||
      startupOnly && source.completedSibling.allocation?.fileAllocatedBytes !== plan.plannedAllocatedBytes))
    throw Error("Completed sibling preservation proof changed during replay");
  const keptImages = manifests.some(m => m.keepMedia !== undefined);
  if (verifyNative) {
    if (!plan.plan || !plan.files || !plan.bytes) throw Error("No positive verified working file copies");
    if (!plan.nativeOwner || !Array.isArray(plan.workingPaths) || plan.workingPaths.length !== plan.files ||
        new Set(plan.workingPaths).size !== plan.files)
      throw Error("Incomplete native working path or owner inventory");
    if (options.expectedNativeOwner && canonicalAnalysisJson(options.expectedNativeOwner) !== canonicalAnalysisJson(plan.nativeOwner))
      throw Error("Native volume or worker lock changed after reclamation");
  }
  const linked = plan.preservedSolver?.linkedContinuation;
  if (options.linkedContinuation !== undefined ?
      !linked || `${linked.jobId}/${linked.caseSlug}` !== options.linkedContinuation ||
      !/^[a-f0-9]{64}$/.test(linked.pathSetSha256) || !Number.isSafeInteger(linked.sharedFiles) || linked.sharedFiles < 1 ||
      !Number.isSafeInteger(linked.otherLinks) || linked.otherLinks < linked.sharedFiles : linked !== undefined)
    throw Error("Native retained continuation links differ from the named owner");
  if (options.preserveSolver) {
    if (!plan.bytes || !plan.files) throw Error("Signed siblings have no positive exact duplicates");
    const caseDir = options.preserveSolver.slice(0, options.preserveSolver.lastIndexOf("/"));
    const owners = new Set(manifests.map(m => m.directory));
    if (!manifests.length || manifests.some(m => m.regime !== "urans" || m.historicalRaw) ||
        options.preserveSolver !== `${caseDir}/transient_a${manifests.length}` ||
        manifests.some((_, i) => !owners.has(`${caseDir}/a${i}/evidence`)))
      throw Error("Named solver is not the next unreported sibling");
    await checkPreservedSolver(id, options.preserveSolver, plan, options.signal ?? AbortSignal.timeout(120_000), startupOnly);
  } else if (plan.preservedSolver) {
    throw Error("Unexpected preserved solver proof");
  }
  if (options.expectedPlan !== undefined && options.expectedPlan !== plan.plan)
    throw new Error(
      "The requested canary plan differs from the current filesystem plan",
    );
  if (options.verifyCompleted && plan.replayed !== true)
    throw new Error("The native completion receipt is missing");
  let points = source.archives.map((a) => a.point);
  let scientificSha256 = createHash("sha256")
    .update(JSON.stringify(points))
    .digest("hex");
  let completedProof: CompletedScientificProof | undefined;
  let completedScience: Awaited<ReturnType<typeof completedScientificPoints>> | undefined;
  if (options.expectedScientificSha256 && options.expectedScientificSha256 !== scientificSha256 &&
      options.automatic && options.inspect && options.verifyCompleted && !historical && !options.preserveSolver &&
      options.expectedPlan && options.expectedNativeOwner && options.expectedRestoreSha256) {
    completedProof = {kind:"automatic", identity:{ plan: options.expectedPlan, scientific: options.expectedScientificSha256,
      owner: options.expectedNativeOwner, restore: options.expectedRestoreSha256, media: options.expectedMediaSha256,
      complete: Boolean(options.registerCompletedRead), files: plan.files, bytes: plan.bytes }};
    completedScience = await completedScientificPoints(db, id, source.instance, points, completedProof);
    points = completedScience.points;
    scientificSha256 = createHash("sha256").update(JSON.stringify(points)).digest("hex");
  } else if (options.expectedScientificSha256 && options.expectedScientificSha256 !== scientificSha256 &&
      options.registerCompletedRead && options.keepMedia && !options.automatic && !historical && !options.preserveSolver &&
      options.expectedPlan && options.expectedMediaSha256 &&
      points.every(p => p.regime === "urans" && (p.status === "done" || p.status === "failed")) &&
      points.some(p => p.status === "done") && source.media.length > 0) {
    // Historical ordinary removals have no automatic owner/restore receipt.
    // Recover only their exact pre-compaction payload identities; the full
    // native archive restore and fresh owner/checkpoint checks below still run.
    const [row] = await db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS saved
      FROM sim_jobs WHERE id=${id}::uuid AND stripped_at IS NULL AND engine_state='completed'`);
    const saved = row?.saved as CompletedOrdinaryFiles | undefined;
    if (!saved || saved.complete !== true || saved.outcome !== "duplicate-files" ||
        Object.hasOwn(saved,"automaticVerification") || !validOrdinaryFilePins(saved) ||
        saved.planSha256 !== options.expectedPlan || saved.scientificSha256 !== options.expectedScientificSha256 ||
        saved.mediaSha256 !== options.expectedMediaSha256 || saved.files !== plan.files || saved.bytes !== plan.bytes ||
        saved.verifiedArchives !== points.length)
      throw Error("Scientific point evidence differs from the pinned proof");
    completedProof = {kind:"legacy-media",identity:{plan:saved.planSha256,scientific:saved.scientificSha256,
      media:saved.mediaSha256,complete:true,files:saved.files,bytes:saved.bytes,receipt:saved}};
    completedScience = await completedScientificPoints(db, id, source.instance, points, completedProof);
    points = completedScience.points;
    scientificSha256 = createHash("sha256").update(JSON.stringify(points)).digest("hex");
  } else if (options.expectedScientificSha256 && options.expectedScientificSha256 !== scientificSha256 &&
      options.inspect && options.verifyCompleted && !historical && options.preserveSolver &&
      options.expectedPlan && options.expectedMediaSha256) {
    const [row] = await db.execute(sql`SELECT strip_report->'closedProgressiveSiblingFiles' AS saved
      FROM sim_jobs WHERE id=${id}::uuid AND stripped_at IS NULL`);
    const sibling = row?.saved as CompletedSiblingFiles | undefined;
    const stopSha = sibling?.registeredTerminalPromise ? terminalPromiseSha256(sibling.registeredTerminalPromise) : null;
    const stopValid = sibling?.registeredTerminalPromise === undefined
      ? sibling?.registeredTerminalPromiseSha256 === undefined
      : /^[a-f0-9]{64}$/.test(sibling.registeredTerminalPromiseSha256 ?? "") &&
        stopSha === sibling.registeredTerminalPromiseSha256;
    if (!sibling || sibling.complete !== true || sibling.outcome !== "signed-sibling-working-files" ||
        sibling.planSha256 !== options.expectedPlan || sibling.scientificSha256 !== options.expectedScientificSha256 ||
        sibling.mediaSha256 !== options.expectedMediaSha256 || sibling.preservedSolver?.directory !== options.preserveSolver ||
        sibling.preservedSolver.linkedContinuation !== undefined ||
        canonicalAnalysisJson(sibling.preservedSolver) !== canonicalAnalysisJson(plan.preservedSolver) || sibling.files !== plan.files ||
        sibling.bytes !== plan.bytes || sibling.verifiedArchives !== points.length || !stopValid)
      throw Error("Scientific point evidence differs from the pinned proof");
    completedProof = {kind:"signed-sibling", identity:{
      plan: sibling.planSha256, scientific: sibling.scientificSha256, media: sibling.mediaSha256, complete:true,
      files: sibling.files, bytes: sibling.bytes, preservedSolver: sibling.preservedSolver,
      ...(sibling.registeredTerminalPromise ? {registeredTerminalPromise:sibling.registeredTerminalPromise} : {}),
      ...(sibling.registeredTerminalPromiseSha256 ? {registeredTerminalPromiseSha256:sibling.registeredTerminalPromiseSha256} : {}),
    }};
    completedScience = await completedScientificPoints(db, id, source.instance, points, completedProof);
    points = completedScience.points;
    scientificSha256 = createHash("sha256").update(JSON.stringify(points)).digest("hex");
  }
  if (options.expectedScientificSha256 !== undefined && options.expectedScientificSha256 !== scientificSha256)
    throw new Error("Scientific point evidence differs from the pinned proof");
  if (startupOnly && source.completedSibling && source.completedSibling.scientificSha256 !== scientificSha256)
    throw Error("Completed startup sibling scientific evidence changed");
  let mediaSha256: string | undefined;
  if (!historical && (keptImages || verifyNative))
    await assertWorkingPathsUnreferenced(db, id, plan.workingPaths ?? [], frameCustody?.map((receipt) => receipt.source.path.slice(`jobs/${id}/`.length)) ?? []);
  if (keptImages) {
    mediaSha256 = await readKeptMedia(
      id,
      source.media,
      plan,
      options.signal ?? AbortSignal.timeout(120_000),
      Boolean(historical),
    );
  }
  if (options.expectedMediaSha256 !== undefined && options.expectedMediaSha256 !== mediaSha256)
    throw Error("Kept media differ from the pinned proof");
  const checkpointAssignment = await assertRegisteredCheckpointReleased(db, id, restoreSignal, checkpointOptions);
  if (startupOnly && source.completedSibling && source.completedSibling.mediaSha256 !== mediaSha256)
    throw Error("Completed startup sibling media evidence changed");
  const readbacks: ClosedProgressiveReadback[] = [];
  if (plan.state !== "absent" && plan.files) {
    const signal = options.signal ?? AbortSignal.timeout(20 * 60_000);
    for (const archive of source.archives) {
      const c = archive.manifest.historicalRaw;
      let verifiedMember: MediaFile | null = null;
      let restored: VerifiedArchiveRestore | undefined;
      if (c) {
        const target = new URL(
          "/jobs/" +
            id +
            "/files/" +
            archive.manifest.directory +
            "/engine_evidence.tar.zst",
          process.env.ENGINE_URL ?? "http://api:8000",
        );
        const headers: Record<string, string> = {
          accept: "application/zstd",
          "accept-encoding": "identity",
        };
        if (!options.verifyCompleted) {
          const token = configuredControlPlaneToken();
          if (!token) throw Error("Local engine authorization unavailable");
          headers.authorization = "Bearer " + token;
          headers["x-historical-raw-preflight"] = Buffer.from(
            JSON.stringify({
              version: 1,
              directory: archive.manifest.directory,
              receipt: c,
            }),
          ).toString("base64");
        }
        const result = await fetch(target, {
          redirect: "error",
          signal,
          headers,
        });
        if (
          result.headers.get("x-historical-raw-source") !== "registered-hub"
        ) {
          await result.body?.cancel();
          throw Error(
            "The actual engine file route did not reopen the registered historical generation (" +
              result.status +
              ")",
          );
        }
        await verifyProgressiveArchiveResponse(result, archive.remote);
        if (!plan.historicalSamples || !Object.hasOwn(plan.historicalSamples, c.point_content_signature))
          throw Error("Native historical member proof is missing");
        const sample = plan.historicalSamples[c.point_content_signature];
        if (sample) {
          if (
            !/^(openfoam|time_directories|VTK)\//.test(sample.path) ||
            sample.path
              .split("/")
              .some((p) => !p || p === "." || p === ".." || p.includes("\\")) ||
            !/^[a-f0-9]{64}$/.test(sample.sha256) ||
            !Number.isSafeInteger(sample.byteSize) ||
            sample.byteSize < 0
          )
            throw Error("Invalid historical member identity");
          const member = new URL(target);
          member.pathname =
            target.pathname.slice(0, target.pathname.lastIndexOf("/") + 1) +
            sample.path.split("/").map(encodeURIComponent).join("/");
          const response = await fetch(member, {
            redirect: "error",
            signal,
            headers,
          });
          if (
            response.headers.get("x-historical-raw-source") !== "registered-hub"
          ) {
            await response.body?.cancel();
            throw Error(
              "Original member route did not restore the pinned source",
            );
          }
          await verifyProgressiveArchiveResponse(
            response,
            {
              storedSha256: sample.sha256,
              storedByteSize: sample.byteSize,
              generation: c.generation,
            },
            false,
          );
          verifiedMember = sample;
        }
        if (options.verifyCompleted) {
          // This is the original HZ download link. Its local-first volume path is already absent.
          const file = sample ?? {
            path: "engine_evidence.tar.zst",
            byteSize: c.stored_bytes,
            sha256: c.stored_sha256,
          };
          const path = [archive.manifest.directory, file.path]
            .join("/")
            .split("/")
            .map(encodeURIComponent)
            .join("/");
          await readStoredFile(
            new URL(
              "/api/media/jobs/" + id + "/" + path,
              "http://node-api:4000",
            ),
            file,
            signal,
            sample ? "" : "application/zstd",
          );
        }
      } else {
        const url = new URL(
          `/api/sync/v1/evidence-uploads/${archive.manifest.brokeredUploadId}/download`,
          source.base,
        );
        if (verifyNative) {
          const body = await withClosedProgressiveArchiveAdmissionRetry(
            () => openProgressiveArchive(url.toString(), source.token, archive.remote, signal),
            signal,
          );
          try {
            restored = await engine.restoreArchive!(id, archive.manifest, archive.remote, body, signal);
          } finally {
            await body.cancel().catch(() => undefined);
          }
        } else {
          await preflightProgressiveArchive(url.toString(), source.token, archive.remote, signal);
        }
      }
      readbacks.push({
        ...(restored ? {restored} : {}),
        ...(c
          ? { historicalPointSignature: c.point_content_signature, verifiedMember }
          : { brokeredUploadId: archive.manifest.brokeredUploadId }),
        generation: archive.remote.generation,
        storedSha256: archive.remote.storedSha256,
        storedByteSize: archive.remote.storedByteSize,
        verifiedAt: new Date().toISOString(),
      });
    }
  }
  const automatic = options.automatic ? {
    state: "awaiting-readback" as const, owner: plan.nativeOwner!,
    restoreSha256: createHash("sha256").update(canonicalAnalysisJson(
      readbacks.map(({ verifiedAt: _at, ...identity }) => identity)
    )).digest("hex"),
  } : undefined;
  if (options.expectedRestoreSha256 && automatic?.restoreSha256 !== options.expectedRestoreSha256)
    throw Error("Post-removal archive membership or sample changed");
  if (startupOnly && source.completedSibling && source.completedSibling.verifiedArchives !== readbacks.length)
    throw Error("Completed startup sibling archive count changed");
  if (startupOnly)
    await checkPreservedSolver(id, options.preserveSolver!, plan, restoreSignal, true);
  if (options.inspect) {
    const proofForReadback = completedProof;
    const scienceForReadback = completedScience;
    if (proofForReadback && scienceForReadback) {
      // Ordinary proofs own the registered assignment. Sibling proof keeps its
      // original terminal authority and the legacy-compatible checkpoint owner.
      if (proofForReadback.kind !== "signed-sibling" &&
          await assertOrdinaryRegisteredCustody(db, id, restoreSignal) !== ordinaryAssignment)
        throw Error("Registered file owner changed during completed-plan verification");
      if (proofForReadback.kind === "signed-sibling" &&
          terminalPromiseSha256(await registeredTerminalPromise(db, id, restoreSignal,
            Boolean(proofForReadback.identity.registeredTerminalPromise))) !==
          terminalPromiseSha256(proofForReadback.identity.registeredTerminalPromise))
        throw Error("Registered terminal ownership changed during completed readback");
      if (await assertRegisteredCheckpointReleased(db, id, restoreSignal, checkpointOptions) !== checkpointAssignment)
        throw Error("Registered checkpoint ownership changed during completed readback");
      // Restoring every generation can take time. Recheck the live guards,
      // catalogue, active compact bytes and immutable proof before returning it.
      const freshScience = await db.transaction(async raw => {
        const tx = raw as unknown as DB;
        await setClosedRetentionPlanningLimits(tx, timeoutMs);
        const media = await registeredImages(tx, id, false, true);
        const [ready] = await tx.execute(sql`SELECT j.id FROM sim_jobs j WHERE j.id=${id}::uuid
          AND ${eligible(now, ageMs, options.expectedPlan, media, false, options.preserveSolver,
            options.preserveSolver ? hubStop : undefined, proofForReadback.kind === "automatic")} ${handoff}`);
        if (!ready) throw Error("Job has active ownership during completed scientific readback");
        const fresh = await proofs(tx, id, media, undefined, options.keepMedia, proofForReadback.kind === "automatic", frameCustody);
        if (fresh.base !== source.base || fresh.token !== source.token || fresh.instance !== source.instance ||
            JSON.stringify(fresh.archives) !== JSON.stringify(source.archives))
          throw Error("Closed job custody changed during completed scientific readback");
        await assertWorkingPathsUnreferenced(tx, id, plan.workingPaths!, frameCustody?.map((receipt) => receipt.source.path.slice(`jobs/${id}/`.length)) ?? []);
        return completedScientificPoints(tx, id, fresh.instance, fresh.archives.map(a => a.point), proofForReadback);
      });
      if (canonicalAnalysisJson(freshScience) !== canonicalAnalysisJson(scienceForReadback))
        throw Error("Scientific point evidence changed during completed readback");
    }
    // Only an exact completed native replay with every original restored can bind
    // the file-list digest. Older native peers continue to verify without a read index.
    const workingRead = verifyNative && options.verifyCompleted && plan.replayed &&
      !historical && !options.preserveSolver && typeof plan.workingFilesSha256 === "string" &&
      /^[a-f0-9]{64}$/.test(plan.workingFilesSha256) &&
      readbacks.length === source.archives.length && readbacks.every(r => r.restored)
      ? {
          version: 1, plan: plan.plan!, filesSha256: plan.workingFilesSha256,
          workerInstance: source.instance, assignment: ordinaryAssignment,
          files: plan.files, bytes: plan.bytes,
          sources: source.archives.map(a => ({
            upload: a.manifest.brokeredUploadId!, directory: a.manifest.directory,
            generation: a.remote.generation, manifest: a.manifest.manifestSha256,
          })),
        }
      : undefined;
    if (workingRead && !completedScience && await assertOrdinaryRegisteredCustody(db, id, restoreSignal) !== ordinaryAssignment)
      throw Error("Registered file owner changed during completed-plan verification");
    return {
      ...(startupOnly ? {startupOnly:true as const} : {}),
      plan,
      readbacks,
      points,
      workingRead,
      scientificSha256,
      ...(mediaSha256 ? { mediaSha256, keptMediaRows: source.media } : {}),
      ...(hubStop ? { registeredTerminalPromise: hubStop, registeredTerminalPromiseSha256: stopSha256! } : {}),
      settled: false,
    };
  }
  options.signal?.throwIfAborted();
  // All authenticated network reads finish before the write transaction starts.
  const confirmedStop = options.preserveSolver ? await registeredTerminalPromise(db, id, options.signal, Boolean(hubStop)) : undefined;
  if (terminalPromiseSha256(confirmedStop) !== stopSha256)
    throw Error("Registered terminal ownership changed during preflight");
  if (options.automatic && await assertOrdinaryRegisteredCustody(db,id,restoreSignal) !== ordinaryAssignment)
    throw Error("Registered retention assignment changed during restore");
  if (await assertRegisteredCheckpointReleased(db, id, restoreSignal, checkpointOptions) !== checkpointAssignment)
    throw Error("Registered checkpoint ownership changed during restore");
  const applied = await db.transaction(async (raw) => {
    const tx = raw as unknown as DB;
    await setClosedRetentionPlanningLimits(tx, timeoutMs, false);
    const [locked] = await tx.execute(
      sql`SELECT id FROM sim_jobs WHERE id=${id}::uuid FOR UPDATE SKIP LOCKED`,
    );
    if (!locked) return undefined;
    if (options.linkedContinuation !== undefined)
      await assertClosedContinuation(tx, id, options.preserveSolver!, options.linkedContinuation, true);
    const media = inspectMedia ? await registeredImages(tx, id, true, !historical) : [];
    const [ready] = await tx.execute(
      sql`SELECT j.id FROM sim_jobs j WHERE j.id=${id}::uuid AND ${eligible(now, ageMs, undefined, media, options.historicalRaw, options.preserveSolver, confirmedStop)} ${handoff}`,
    );
    if (!ready) return undefined;
    if (options.automatic) {
      const [local] = await tx.execute(sql`SELECT j.request_payload#>>'{remoteProgressiveExecution,contentSignature}' AS assignment,
        EXISTS(SELECT FROM progressive_historical_raw_archives c WHERE c.sim_job_id=j.id) AS historical FROM sim_jobs j WHERE j.id=${id}::uuid`);
      if (local?.historical !== false || local.assignment !== ordinaryAssignment)
        throw Error("Registered retention owner changed before removal");
    }
    const fresh = await proofs(tx, id, media, historical, options.keepMedia, options.automatic, frameCustody);
    if ((keptImages || options.automatic) && !historical)
      await assertWorkingPathsUnreferenced(tx, id, plan.workingPaths!, frameCustody?.map((receipt) => receipt.source.path.slice(`jobs/${id}/`.length)) ?? []);
    options.signal?.throwIfAborted();
    if (
      fresh.base !== source.base ||
      fresh.token !== source.token ||
      JSON.stringify(fresh.archives) !== JSON.stringify(source.archives)
    )
      throw new Error("Closed job custody changed during preflight");
    let completed: ClosedProgressiveReclaimResponse | undefined;
    if (plan.state !== "absent" && plan.files) {
      const done = await engine.reclaimClosedProgressiveFiles(
        id,
        manifests,
        plan.plan!,
        readbacks,
        options.signal,
        nativeScope,
      );
      checkReceipt(done, id, "reclaimed");
      checkStartupScope(done, startupOnly);
      if (options.preserveSolver && canonicalAnalysisJson(done.preservedSolver) !== canonicalAnalysisJson(plan.preservedSolver))
        throw Error("Unreported solver changed during signed sibling release");
      if (startupOnly)
        await checkPreservedSolver(id, options.preserveSolver!, done, restoreSignal, true);
      if (startupOnly && (done.plannedAllocatedBytes !== plan.plannedAllocatedBytes ||
          done.allocation?.fileAllocatedBytes !== plan.plannedAllocatedBytes))
        throw Error("Startup sibling allocation differs from its pinned plan");
      if (
        keptImages &&
        (canonicalAnalysisJson(done.mediaFiles) !==
          canonicalAnalysisJson(plan.mediaFiles) ||
          (historical
            ? done.historicalPathsSha256 !== plan.historicalPathsSha256
            : canonicalAnalysisJson(done.workingPaths) !==
              canonicalAnalysisJson(plan.workingPaths)))
      )
        throw Error("Native keep-set or removed paths changed");
      if (options.automatic && (!done.allocation || !done.nativeOwner || canonicalAnalysisJson(done.nativeOwner) !== canonicalAnalysisJson(plan.nativeOwner) ||
          canonicalAnalysisJson(done.workingPaths) !== canonicalAnalysisJson(plan.workingPaths)))
        throw Error("Automatic removal differs from the measured native working set");
      if (
        done.state !== "reclaimed" ||
        (plan.replayed && !done.replayed) ||
        (!options.preserveSolver && done.preservedSolver !== undefined) ||
        done.plan !== plan.plan ||
        done.plannedAllocatedBytes !== plan.plannedAllocatedBytes ||
        done.bytes !== plan.bytes ||
        done.files !== plan.files
      )
        throw new Error(
          "Closed progressive cleanup differs from verified plan",
        );
      completed = done;
    }
    await record(
      tx,
      id,
      !options.automatic,
      plan.state === "absent"
        ? "absent"
        : options.preserveSolver
          ? "signed-sibling-working-files"
          : options.historicalRaw
          ? "historical-raw-files"
          : "duplicate-files",
      plan.bytes,
      plan.files,
      plan.plan,
      readbacks.length,
      scientificSha256,
      completed?.allocation ?? null,
      mediaSha256,
      options.historicalRaw,
      plan.preservedSolver,
      confirmedStop,
      automatic,
      startupOnly ? true : undefined,
    );
    return {plan: completed ?? plan, allocation: completed?.allocation ?? null};
  });
  return {
    ...(startupOnly ? {startupOnly:true as const} : {}),
    plan: applied?.plan ?? plan,
    readbacks,
    points,
    scientificSha256,
    ...(mediaSha256 ? { mediaSha256, keptMediaRows: source.media } : {}),
    ...(confirmedStop ? { registeredTerminalPromise: confirmedStop, registeredTerminalPromiseSha256: stopSha256! } : {}),
    allocation: applied?.allocation ?? null,
    settled: applied !== undefined,
  };
}

export const DEFAULT_STRIP_MIN_AGE_MS = 30 * 60 * 1000;
const PAGE_SIZE = 64;
const CLOSED_STRIP_BUDGET_MS = 20 * 60_000;
// Spend at most one eighth of a full UUID page on new, potentially costly
// proofs. Bound the raw index walk too, including a long run without reclaims.
const FIRST_ATTEMPTS_PER_END = 4;
const FIRST_ATTEMPT_SCAN_LIMIT = 4096;

type AppliedFileReceipt = {
  complete: boolean;
  planSha256: string;
  scientificSha256: string;
  mediaSha256?: string;
  automaticVerification?: AutomaticVerification;
};

function validOrdinaryFilePins(saved: AppliedFileReceipt) {
  return isSha256(saved.planSha256) && isSha256(saved.scientificSha256) &&
    (saved.mediaSha256 === undefined || isSha256(saved.mediaSha256)) &&
    !hasSiblingIdentity(saved) && !hasPostCloseIdentity(saved);
}

// A queue hint only. The original signed assignment, exact point, media,
// archive, checkpoint and native proofs remain mandatory on both paths.
export const singleFastCompletion = sql`j.status='done' AND j.engine_state='completed'
  AND j.request_payload#>'{remoteProgressiveExecution,scope,stage}'='2'::jsonb
  AND j.request_payload#>'{remoteProgressiveExecution,scope,units,0}' IS NOT NULL
  AND j.request_payload#>'{remoteProgressiveExecution,scope,units,1}' IS NULL
  AND j.request_payload#>>'{remoteProgressiveExecution,scope,continuation}' IS NULL
  AND j.request_payload#>>'{remoteProgressiveExecution,request,continue_from}' IS NULL
  AND j.request_payload#>>'{remoteProgressiveExecution,request,solver,flow_solver_family}' IN ('simpleFoam','rhoSimpleFoam')`;

/** Custody only: the worker need not own the hub's scheme-witness catalogue.
 * Keep its exact noncurrent rejection; never select or reclassify an attempt.
 * Both callers still authenticate and fully restore the signed archive, prove
 * media/checkpoint custody and recheck the native plan before removing bytes. */
export function noncurrentFastRansCustodySql(attemptId: SQL) {
  return sql`EXISTS (
    SELECT FROM result_attempts retained JOIN (
      SELECT owner.id,owner.status,owner.engine_job_id,owner.request_payload,
        to_jsonb(owner)->>'engine_state' AS engine_state FROM sim_jobs owner
    ) j ON j.id=retained.sim_job_id
    JOIN results mirror ON mirror.id=retained.result_id
    -- Older custody readers use compact row projections. Missing metadata
    -- cannot authorize this branch. Current selections never expand payloads.
    CROSS JOIN LATERAL (SELECT
      CASE WHEN mirror.current_result_attempt_id IS NULL THEN to_jsonb(retained) END AS attempt,
      CASE WHEN mirror.current_result_attempt_id IS NULL THEN to_jsonb(mirror) END AS cell OFFSET 0) metadata
    WHERE retained.id=${attemptId} AND ${singleFastCompletion}
      AND retained.engine_job_id=j.engine_job_id AND j.engine_job_id=j.id::text
      AND retained.status='done' AND retained.regime='rans' AND metadata.attempt->'valid_for_polar'='true'::jsonb
      AND metadata.attempt->'converged'='true'::jsonb AND metadata.attempt->'stalled'='false'::jsonb
      AND metadata.attempt->'unsteady'='false'::jsonb AND metadata.attempt->'error'='null'::jsonb
      AND metadata.attempt->>'source'='solved' AND metadata.attempt->>'method_key'='openfoam.rans'
      AND mirror.current_result_attempt_id IS NULL
      AND metadata.cell->'current_result_interpretation_id'='null'::jsonb
      AND metadata.cell->'current_canonical_selection_id'='null'::jsonb
      AND metadata.cell->>'status'='failed' AND metadata.cell->>'source'='queued'
      AND metadata.cell->>'error'='solver evidence rejected: rans-unverified-momentum-scheme'
      AND mirror.sim_job_id=retained.sim_job_id AND mirror.engine_job_id=retained.engine_job_id
      AND mirror.engine_case_slug=retained.engine_case_slug
      AND metadata.cell->>'airfoil_id'=metadata.attempt->>'airfoil_id'
      AND metadata.cell->>'bc_id'=metadata.attempt->>'bc_id'
      AND metadata.cell->>'simulation_preset_revision_id'=metadata.attempt->>'simulation_preset_revision_id'
      AND metadata.cell->'aoa_deg'=metadata.attempt->'aoa_deg'
      AND metadata.cell->>'regime'='rans' AND metadata.cell->>'fidelity'='rans'
      AND NOT EXISTS(SELECT FROM results selected WHERE selected.current_result_attempt_id=retained.id)
      AND EXISTS(SELECT FROM result_classifications review WHERE review.result_attempt_id=retained.id)
      AND NOT EXISTS(SELECT FROM result_classifications review
        WHERE (review.result_attempt_id=retained.id OR review.result_id=retained.result_id)
          AND (review.state IS DISTINCT FROM 'rejected'
            -- HZ classifies the retained attempt and the empty result separately.
            -- Only the empty projection can carry these three absence reasons.
            OR NOT (
              (review.result_attempt_id IS NOT DISTINCT FROM retained.id AND review.result_id IS NULL
                AND to_jsonb(review)->'reasons' IS NOT DISTINCT FROM '["rans-unverified-momentum-scheme"]'::jsonb
                AND to_jsonb(review)->>'regime' IS NOT DISTINCT FROM 'rans')
              OR (review.result_id IS NOT DISTINCT FROM retained.result_id AND review.result_attempt_id IS NULL
                AND to_jsonb(review)->'reasons' IS NOT DISTINCT FROM '["not-solved","missing-coefficients","not-converged"]'::jsonb
                AND to_jsonb(review)->'regime' IS NOT DISTINCT FROM 'null'::jsonb))
            OR to_jsonb(review)->'airfoil_id' IS DISTINCT FROM metadata.attempt->'airfoil_id'
            OR to_jsonb(review)->'simulation_preset_revision_id' IS DISTINCT FROM metadata.attempt->'simulation_preset_revision_id'
            OR to_jsonb(review)->'aoa_deg' IS DISTINCT FROM metadata.attempt->'aoa_deg'
            OR to_jsonb(review)->'superseded_by_result_id' IS DISTINCT FROM 'null'::jsonb
            OR btrim(coalesce(to_jsonb(review)->>'classifier_version',''))=''))
      AND EXISTS(SELECT FROM progressive_worker_hub_receipts custody
        JOIN progressive_worker_archive_receipts archive USING(sim_job_id,point_content_signature)
        JOIN progressive_worker_archive_reclaims reclaimed USING(sim_job_id,point_content_signature)
        WHERE custody.sim_job_id=retained.sim_job_id AND custody.result_attempt_id=retained.id
          AND reclaimed.completed_at IS NOT NULL
          AND custody.receipt @> jsonb_build_object('kind','retained-progressive-attempt','version',1,
            'storageOnly',false,'executionId',j.id::text,'sequence',to_jsonb(custody)->'sequence',
            'pointContentSignature',custody.point_content_signature,
            'remoteResultAttemptId',retained.id::text,'remoteResultId',retained.result_id::text))
    LIMIT 1 OFFSET 0)`;
}

// Only advance the normal first attempt for a positively closed mirror. A
// stopped report, expired lease or reclaimed archive alone is insufficient.
// Report compaction changes tuple versions after ingestion, so bind the durable
// mirror to the immutable assignment and terminal report, never a current CTID.
const completedFastHandoff = sql`${singleFastCompletion}
  AND j.total_cases=1 AND j.completed_cases=1 AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
  AND j.request_payload->'remoteSolver'='true'::jsonb
  AND j.request_payload->'engineRequest'=j.request_payload#>'{remoteProgressiveExecution,request}'
  AND j.request_payload#>>'{remoteProgressiveExecution,scope,executionId}'=j.id::text
  AND NOT (coalesce(j.strip_report,'{}'::jsonb) ?| ARRAY['closedProgressiveSiblingFiles','historicalRawFiles',
    'closedProgressiveScan','closedWorkingFileRead','closedWorkingFileReverification',
    'terminalRanks','postCloseRanks','closedProcessorFileRead','workerRetirement','workerRetirementRetry','cancelledPartialRetirement'])
  AND EXISTS (
    SELECT FROM sync_sweep_promises p
    JOIN sync_api_settings s ON s.id=1 AND s.remote_solver_enabled AND NOT s.remote_solver_transfer_paused
      AND s.remote_solver_registered_id=p.registered_solver_id AND s.upstream_base_url=p.source_base_url
    CROSS JOIN LATERAL (SELECT sequence,content_signature,assignment_signature,stopped_engine_job_id
      FROM progressive_worker_reports WHERE sim_job_id=j.id ORDER BY sequence DESC LIMIT 1) last_report
    WHERE p.id=CASE WHEN j.request_payload->>'syncPromiseId' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                    THEN (j.request_payload->>'syncPromiseId')::uuid END
      AND p.status='cancelled' AND p."cancelledAt" IS NOT NULL
      AND coalesce(p.response_payload->'authoritativeLeaseLoss','false'::jsonb)='false'::jsonb
      AND NOT (p.response_payload ? 'remoteCancellation')
      AND NOT EXISTS (SELECT FROM sync_remote_promise_cancellations WHERE promise_id=p.id AND state<>'delivered')
      AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries WHERE (promise_id=p.id OR sim_job_id=j.id)
        AND state NOT IN ('delivered','superseded'))
      AND p.source_base_url=j.request_payload->>'upstreamBaseUrl'
      AND p.id::text=j.request_payload#>>'{remoteProgressiveExecution,promiseId}'
      AND p.registered_solver_id::text=j.request_payload#>>'{remoteProgressiveExecution,solverId}'
      AND p.request_payload->>'progressiveExecutionId'=j.id::text
      AND p.response_payload#>>'{registeredTerminalMirror,completedReportBinding}' ~ '^[a-f0-9]{64}$'
      AND p.response_payload#>>'{registeredTerminalMirror,stopProofSignature}' ~ '^[a-f0-9]{64}$'
      AND last_report.stopped_engine_job_id=j.engine_job_id
      AND last_report.assignment_signature=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
      AND p.response_payload->'registeredTerminalMirror' @> jsonb_build_object(
        'executionId',j.id::text,'engineJobId',j.engine_job_id,'solverId',p.registered_solver_id::text,
        'assignmentSignature',last_report.assignment_signature,'sequence',last_report.sequence,
        'reportSignature',last_report.content_signature)
    LIMIT 1 OFFSET 0)
  AND ${workerEvidenceDeliverySettled(sql`j.id`)}
  AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts WHERE sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_worker_staging_failures WHERE sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_worker_delivery_failures WHERE sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries WHERE sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=j.id
    AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp()))
  AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans WHERE parent_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_ingestion_ownership_recoveries WHERE sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_publication_recoveries WHERE sim_job_id=j.id)
  AND EXISTS (SELECT FROM progressive_worker_hub_receipts h
    JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
    JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=h.sim_job_id
    JOIN results cell ON cell.id=a.result_id
    WHERE h.sim_job_id=j.id AND r.completed_at IS NOT NULL
      AND h.receipt @> jsonb_build_object('kind','retained-progressive-attempt','version',1,'storageOnly',false,
        'executionId',j.id::text,'sequence',h.sequence,'pointContentSignature',h.point_content_signature,
        'remoteResultAttemptId',a.id::text,'remoteResultId',a.result_id::text)
      AND a.status='done' AND a.regime='rans' AND a.valid_for_polar AND a.converged AND NOT a.stalled
      AND NOT a.unsteady AND a.error IS NULL AND a.engine_job_id=j.engine_job_id
      AND a.source='solved' AND a.method_key='openfoam.rans'
      AND cell.sim_job_id=j.id AND cell.engine_job_id=j.engine_job_id AND cell.engine_case_slug=a.engine_case_slug
      AND ((cell.current_result_attempt_id=a.id AND cell.status='done') OR ${noncurrentFastRansCustodySql(sql`a.id`)})
    LIMIT 1 OFFSET 0)`;

function firstAttemptReady(now: Date, ageMs: number) {
  return sql`j.status IN ('done','failed','cancelled')
      AND coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt")<=${now.toISOString()}::timestamptz-(${ageMs}::float8*interval '1ms')
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND EXISTS(SELECT 1 FROM progressive_worker_archive_reclaims r
        WHERE r.sim_job_id=j.id AND r.completed_at IS NOT NULL LIMIT 1 OFFSET 0)`;
}

/** Selection only. Keep both directions on the 0268 partial index, including
 * SQL NULL reports. The UUID walk still reaches owners beyond either window. */
export function closedProgressiveFirstAttemptQuery(
  now: Date, ageMs: number, end: "newest" | "oldest" = "newest", count = 1,
) {
  if (!Number.isSafeInteger(count) || count < 1 || count > FIRST_ATTEMPTS_PER_END)
    throw Error("Invalid closed first-attempt page size");
  const direction = end === "oldest" ? sql`ASC` : sql`DESC`;
  const order = sql`"ingestedAt" ${direction},id ${direction}`;
  return sql`SELECT j.id,NULL::jsonb AS receipt,true AS ready FROM (
    SELECT id,status,"finishedAt","ingestedAt","updatedAt","createdAt",ingest_lease_token,ingest_lease_expires_at
    FROM sim_jobs WHERE ${sql.raw(CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE)}
    ORDER BY ${order} LIMIT ${FIRST_ATTEMPT_SCAN_LIMIT}
  ) j WHERE ${firstAttemptReady(now,ageMs)} ORDER BY ${order} LIMIT ${count}`;
}

export async function closedProgressiveFirstAttemptIndexesReady(db: DB) {
  const [indexes] = await db.execute(sql`SELECT count(*)::int=2 AS ready
    FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
    WHERE i.indisvalid AND i.indisready AND i.indislive AND i.indpred IS NOT NULL
      AND ((i.indrelid=to_regclass('sim_jobs') AND c.relname='sim_jobs_closed_progressive_first_attempt_idx'
        AND i.indnkeyatts=2 AND pg_get_indexdef(c.oid,1,true)='"ingestedAt"' AND pg_get_indexdef(c.oid,2,true)='id'
        AND pg_get_expr(i.indpred,i.indrelid)=${CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE})
      OR (i.indrelid=to_regclass('progressive_worker_archive_reclaims')
        AND c.relname='progressive_worker_archive_reclaims_completed_owner_idx'
        AND i.indnkeyatts=1 AND pg_get_indexdef(c.oid,1,true)='sim_job_id'
        AND pg_get_expr(i.indpred,i.indrelid)='(completed_at IS NOT NULL)'))`);
  return indexes?.ready === true;
}

async function claimClosedOwnerTurn(db: DB, timeoutMs: number) {
  // Commit before planning or proof I/O: a timeout, crash or proof rollback
  // consumes its turn rather than starving the unchanged UUID backfill.
  return db.transaction(async tx => {
    await setClosedRetentionPlanningLimits(tx as unknown as DB,timeoutMs,false);
    const [turn] = await tx.execute(sql`WITH current AS (
      SELECT id,closed_progressive_retention_prefer_first_attempt AS first
      FROM sweeper_state WHERE id=1 FOR UPDATE SKIP LOCKED
    ) UPDATE sweeper_state s SET closed_progressive_retention_prefer_first_attempt=NOT current.first
      FROM current WHERE s.id=current.id RETURNING current.first`);
    return turn ? turn.first === true : null;
  });
}

// Limit the arrival index first. Never inspect a historical backlog of request
// bodies or receipts to find a young job. Take the oldest ready owner within
// this small window, then let 0268 serve it normally once the minimum age passes.
function fastFirstAttempts(now: Date, count: number) {
  const cutoff = new Date(now.getTime() - DEFAULT_STRIP_MIN_AGE_MS).toISOString();
  return sql`SELECT j.id,NULL::jsonb AS receipt,true AS ready,
      j.request_payload#>>'{remoteProgressiveExecution,contentSignature}' AS fast_assignment
    FROM (
      SELECT id,status,engine_state,engine_job_id,"finishedAt","ingestedAt","updatedAt","createdAt",
        total_cases,completed_cases,ingest_lease_token,ingest_lease_expires_at,request_payload,strip_report
      FROM sim_jobs WHERE ${sql.raw(CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE)}
        AND "ingestedAt" BETWEEN ${cutoff}::timestamptz AND ${now.toISOString()}::timestamptz
      ORDER BY "ingestedAt" DESC,id DESC LIMIT ${PAGE_SIZE}
    ) j WHERE j."finishedAt">${cutoff}::timestamptz
      AND ${firstAttemptReady(now,0)} AND ${completedFastHandoff}
    ORDER BY "ingestedAt",id LIMIT ${count}`;
}

async function loadClosedFirstAttempts(
  db: DB, now: Date, ageMs: number, timeoutMs: number, limit: number, firstTurn: boolean, allowFast: boolean,
) {
  return db.transaction(async tx => {
    await setClosedRetentionPlanningLimits(tx as unknown as DB,timeoutMs,false);
    if (!await closedProgressiveFirstAttemptIndexesReady(tx as unknown as DB)) return null;
    // One bounded discovery per turn, no refills. Keep the two original
    // ends intact. A UUID turn only needs the independent arrival window.
    const recent = allowFast ? await tx.execute(fastFirstAttempts(now, Math.min(PAGE_SIZE,limit))) : [];
    if (!firstTurn) return { recent, owners: [] };
    const size = Math.min(limit, 2 * FIRST_ATTEMPTS_PER_END);
    const oldest = size > 1
      ? await tx.execute(closedProgressiveFirstAttemptQuery(now, ageMs, "oldest", Math.ceil(size / 2)))
      : [];
    const newest = await tx.execute(closedProgressiveFirstAttemptQuery(now, ageMs, "newest", Math.max(1, Math.floor(size / 2))));
    const selected = new Map<string, (typeof newest)[number]>();
    for (let i = 0; i < Math.max(oldest.length, newest.length); i++) {
      for (const owner of [oldest[i], newest[i]]) if (owner) selected.set(String(owner.id), owner);
    }
    return { recent, owners: [...selected.values()] };
  });
}

// Interleave small serial batches. On a UUID turn an eligible historical
// owner always goes first. Only the original UUID rows can advance its cursor.
function* closedOwnerOrder(
  owners: readonly Record<string,unknown>[], recent: readonly Record<string,unknown>[], firstAttempt: boolean, limit: number,
) {
  // Even a small configured page leaves room for an aged first attempt.
  const burst = Math.min(FIRST_ATTEMPTS_PER_END, Math.max(1, limit - 1));
  let index = 0;
  function* batch() {
    const end = Math.min(index + burst, recent.length);
    while (index < end) yield {row: recent[index++]!, fast: true};
  }
  if (firstAttempt) yield* batch();
  for (const row of owners) {
    yield {row, fast: false};
    if (row.ready === true) yield* batch();
  }
  while (index < recent.length) yield* batch();
}

async function loadClosedOwnerPage(db: DB, now: Date, ageMs: number, timeoutMs: number, automatic: boolean) {
  return db.transaction(async (tx) => {
    await setClosedRetentionPlanningLimits(tx as unknown as DB, timeoutMs, false);
    const [cursor] = await tx.execute(sql`SELECT closed_progressive_retention_after_id AS after
      FROM sweeper_state WHERE id=1`);
    if (!cursor) return null;
    const after = cursor.after ? String(cursor.after) : null;
    // The point reclaim primary key starts with sim_job_id. Distinct keys bound every
    // subsequent job, media and receipt lookup; an excluded page still advances.
    const owners = await tx.execute(sql`WITH page AS MATERIALIZED (
      SELECT DISTINCT sim_job_id AS id FROM progressive_worker_archive_reclaims
      WHERE completed_at IS NOT NULL ${after ? sql`AND sim_job_id>${after}::uuid` : sql``}
      ORDER BY sim_job_id LIMIT ${PAGE_SIZE}
    ) SELECT page.id,j.strip_report->'closedProgressiveFiles' AS receipt,
      (j.status IN ('done','failed','cancelled') AND j.stripped_at IS NULL AND j.engine_job_id=j.id::text
       AND j.request_payload?'remoteProgressiveExecution'
       AND coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt")<=${now.toISOString()}::timestamptz-(${ageMs}::float8*interval '1ms')
       AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
       AND j.strip_report#>>'{closedProgressiveFiles,complete}' IS DISTINCT FROM 'true'
       AND coalesce((j.strip_report#>>'{closedProgressiveFiles,retryAfter}')::timestamptz,'-infinity')<=clock_timestamp()
       AND coalesce((j.strip_report#>>'{closedProgressiveScan,retryAfter}')::timestamptz,'-infinity')<=clock_timestamp()
       ${automatic ? sql`` : sql`AND (${eligible(now,ageMs)})`}) AS ready
    FROM page LEFT JOIN sim_jobs j USING(id) ORDER BY page.id`);
    return { after, owners, firstAttempt: false };
  });
}

async function advanceClosedCursor(db: DB, after: string | null, next: string | null) {
  const changed = await db.execute(sql`WITH current AS (
    SELECT id FROM sweeper_state WHERE id=1 AND closed_progressive_retention_after_id IS NOT DISTINCT FROM ${after}::uuid
    FOR UPDATE SKIP LOCKED
  ) UPDATE sweeper_state s SET closed_progressive_retention_after_id=${next}::uuid FROM current
    WHERE s.id=current.id RETURNING s.id`);
  return changed.length === 1;
}

async function confirmAutomaticFiles(db: DB, engine: ClosedProgressiveBackend, id: string, saved: AppliedFileReceipt,
                                    now: Date, ageMs: number, timeoutMs: number, signal: AbortSignal, fastHandoff?: string) {
  const proof = saved.automaticVerification;
  if (saved.complete || !proof || proof.state !== "awaiting-readback") return false;
  if (!isSha256(proof.restoreSha256) || !validOrdinaryFilePins(saved) || !proof.owner)
    throw Error("Missing durable automatic restore identity");
  const after = await closedProgressiveJob(db,engine,id,{now,ageMs,timeoutMs,signal,automatic:true,inspect:true,fastHandoff,
    verifyCompleted:true,expectedPlan:saved.planSha256,expectedScientificSha256:saved.scientificSha256,
    expectedMediaSha256:saved.mediaSha256,expectedNativeOwner:proof.owner,expectedRestoreSha256:proof.restoreSha256});
  if (!after.plan.replayed || !after.readbacks.length || (after.mediaSha256 ?? null)!==(saved.mediaSha256 ?? null))
    throw Error("Post-removal source, media or native completion is missing");
  const workingRead = "workingRead" in after ? after.workingRead : undefined;
  const rows = await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report-'closedProgressiveScan',
    '{closedProgressiveFiles}', (strip_report->'closedProgressiveFiles') || jsonb_build_object(
      'complete',true,'automaticVerification', (strip_report#>'{closedProgressiveFiles,automaticVerification}') ||
      jsonb_build_object('state','verified','verifiedAt',clock_timestamp())))
    || ${workingRead ? sql`jsonb_build_object('closedWorkingFileRead',${JSON.stringify(workingRead)}::jsonb)` : sql`'{}'::jsonb`}
    WHERE id=${id}::uuid AND stripped_at IS NULL AND strip_report->'closedProgressiveFiles'=${JSON.stringify(saved)}::jsonb
      ${workingRead ? sql`AND (NOT strip_report ? 'closedWorkingFileRead'
        OR strip_report->'closedWorkingFileRead'=${JSON.stringify(workingRead)}::jsonb)` : sql``}
    RETURNING id`);
  return rows.length === 1;
}

/** Register a previously completed ordinary plan using the same full after-read as the stock sweeper. */
export async function registerClosedWorkingFileRead(
  db: DB, engine: ClosedProgressiveBackend, job: string, expectedPlan: string,
  signal: AbortSignal, preview = false, timeoutMs = 4500, retentionSql?: Sql,
) {
  if (!/^[a-f0-9]{64}$/.test(expectedPlan)) throw Error("Invalid completed working-file plan");
  return withClosedWorkerRetentionLease(retentionSql,job,signal,async () => {
    const [row] = await db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS saved
    FROM sim_jobs WHERE id=${job}::uuid AND stripped_at IS NULL
      AND strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
      AND strip_report#>>'{closedProgressiveFiles,complete}'='true'
      AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${expectedPlan}`);
    if (!row) throw Error("No matching completed ordinary working-file receipt");
    const saved = row.saved as AppliedFileReceipt;
    if (saved.planSha256 !== expectedPlan || !validOrdinaryFilePins(saved))
      throw Error("Incomplete ordinary working-file evidence identity");
    const native = saved.automaticVerification;
    const verified = await closedProgressiveJob(db, engine, job, {
      now: new Date(), ageMs: 0, timeoutMs, signal, inspect: true, verifyCompleted: true, registerCompletedRead: true,
      automatic: Boolean(native), keepMedia: Boolean(saved.mediaSha256),
      expectedPlan, expectedScientificSha256: saved.scientificSha256, expectedMediaSha256: saved.mediaSha256,
      expectedRestoreSha256: native?.restoreSha256, expectedNativeOwner: native?.owner,
    });
    if (!("workingRead" in verified) || !verified.workingRead || !verified.plan.replayed ||
        verified.mediaSha256 !== saved.mediaSha256 || verified.workingRead.sources.length === 0)
      throw Error("Native peer did not verify the completed working-file inventory");
    if (preview) return verified.workingRead;
    const body = JSON.stringify(verified.workingRead);
    // Compare-and-swap only the new read metadata. The original file receipt remains intact.
    const changed = await db.execute(sql`UPDATE sim_jobs SET strip_report =
      strip_report || jsonb_build_object('closedWorkingFileRead',${body}::jsonb)
    WHERE id=${job}::uuid AND stripped_at IS NULL AND strip_report->'closedProgressiveFiles'=${JSON.stringify(saved)}::jsonb
      AND (NOT strip_report ? 'closedWorkingFileRead' OR strip_report->'closedWorkingFileRead'=${body}::jsonb)
    RETURNING id`);
    if (changed.length !== 1) throw Error("Completed working-file authority changed during verification");
    return verified.workingRead;
  });
}

export type ClosedWorkingFileReverification = {
  version: 1;
  kind: "closed-working-file-reverification";
  ordinaryReceiptSha256: string;
  planSha256: string;
  scientificSha256: string;
  files: number;
  bytes: number;
  verifiedArchives: number;
  owner: ClosedProgressiveNativeOwner;
  restoreSha256: string;
  workingReadSha256: string;
  hub: Awaited<ReturnType<typeof affirmClosedWorkingFileEpoch>>;
  verifiedAt: string;
};

/** Fence new claims and references only for the short local commit/removal. */
export async function lockClosedWorkingFileReverification(tx: DB) {
  const tables = ["sim_jobs","sync_api_settings","sync_sweep_promises","result_attempts","results",
    "progressive_cfd_attempts","progressive_cfd_budget_extensions","progressive_cfd_evidence",
    "progressive_worker_reports","progressive_worker_evidence_attempts","progressive_worker_hub_receipts",
    "progressive_worker_archive_receipts","progressive_worker_archive_reclaims","progressive_worker_evidence_delivery_claims",
    "sim_urans_requests","sim_precalc_obligation_attempts","sim_precalc_obligations","sim_urans_verify_queue",
    "result_media","solver_evidence_artifacts","remote_asset_references","field_render_cache",
    "solver_evidence_incomplete_quarantines","solver_evidence_orphan_quarantines","progressive_historical_raw_archives",
    "result_media_repairs","result_interpretation_recovery_actions","legacy_urans_archive_gap_recovery_actions",
    "progressive_cfd_recovery_plans"].sort();
  await tx.execute(sql`LOCK TABLE ${sql.join(tables.map(table => sql.identifier(table)),sql`, `)} IN SHARE MODE NOWAIT`);
}

const RETENTION_FENCE_ACQUISITION_DEADLINE_MS = 24_000;

function nestedSqlState(error: unknown): string | undefined {
  let current = error;
  for (let depth = 0; depth < 8 && current && typeof current === "object"; depth += 1) {
    const value = current as { code?: unknown; sqlState?: unknown; cause?: unknown };
    for (const candidate of [value.code, value.sqlState])
      if (typeof candidate === "string" && /^[0-9A-Z]{5}$/.test(candidate)) return candidate;
    current = value.cause;
  }
  return undefined;
}

class InitialRetentionFenceLockConflict extends Error {
  constructor(cause: unknown) {
    super("Initial retention fence lock conflict", { cause });
  }
}

class InitialRetentionFenceDeadlineExceeded extends Error {
  constructor(cause?: unknown) {
    super("Initial retention fence acquisition deadline exceeded",
      cause === undefined ? undefined : { cause });
  }
}

function initialRetentionFenceDeadlineCause(error: unknown): unknown | undefined {
  let current = error;
  for (let depth = 0; depth < 8 && current && typeof current === "object"; depth += 1) {
    if (current instanceof InitialRetentionFenceDeadlineExceeded)
      return current.cause ?? current;
    current = (current as { cause?: unknown }).cause;
  }
  return undefined;
}

function initialRetentionFenceCause(error: unknown): unknown | undefined {
  let current = error;
  for (let depth = 0; depth < 8 && current && typeof current === "object"; depth += 1) {
    if (current instanceof InitialRetentionFenceLockConflict) return current.cause;
    current = (current as { cause?: unknown }).cause;
  }
  return undefined;
}

/** Retry only the initial table-fence acquisition. Each pass gets a fresh
 * transaction; the lock coverage, owner compare and mutation remain one
 * transaction once the fence is acquired. */
export async function withInitialRetentionFenceRetry<T>(
  db: DB,
  signal: AbortSignal,
  timeoutMs: number,
  acquire: (tx: DB) => Promise<void>,
  body: (tx: DB) => Promise<T>,
  configure?: (tx: DB) => Promise<void>,
): Promise<T> {
  const deadline = Date.now() + RETENTION_FENCE_ACQUISITION_DEADLINE_MS;
  let lastConflict: unknown;
  while (true) {
    signal.throwIfAborted();
    if (Date.now() >= deadline)
      throw lastConflict ?? new InitialRetentionFenceDeadlineExceeded();
    try {
      return await db.transaction(async (raw) => {
        signal.throwIfAborted();
        if (Date.now() >= deadline)
          throw new InitialRetentionFenceDeadlineExceeded(lastConflict);
        const tx = raw as unknown as DB;
        await tx.execute(sql`SELECT set_config('statement_timeout',${String(timeoutMs)},true),
          set_config('lock_timeout','500ms',true),set_config('jit','off',true)`);
        await configure?.(tx);
        signal.throwIfAborted();
        if (Date.now() >= deadline)
          throw new InitialRetentionFenceDeadlineExceeded(lastConflict);
        try {
          await acquire(tx);
        } catch (error) {
          if (nestedSqlState(error) !== "55P03") throw error;
          throw new InitialRetentionFenceLockConflict(error);
        }
        return body(tx);
      });
    } catch (error) {
      const deadlineCause = initialRetentionFenceDeadlineCause(error);
      if (deadlineCause !== undefined) throw deadlineCause;
      const cause = initialRetentionFenceCause(error);
      if (cause === undefined) throw error;
      lastConflict = cause;
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw cause;
      const waitMs = 250 + Math.floor(Math.random() * 251);
      await delay(Math.min(waitMs, remaining), undefined, { signal });
    }
  }
}

/** Historical manual removal is never relabelled automatic. Reopen every exact
 * remote generation, then atomically register only a separate read receipt.
 * This operation grants no unlink, retirement, continuation or CFD acceptance. */
export const CLOSED_WORKING_FILE_REVERIFICATION_OWNERS = [
  "workerRetirement",
  "closedWorkingFileRead",
  "closedWorkingFileReverification",
  "closedProgressiveSiblingFiles",
  "closedProcessorFileRead",
  "historicalRawFiles",
  "terminalRanks",
  "postCloseRanks",
  "cancelledRetirement",
  "cancelledPartialRetirement",
  "processorRegistered",
  "legacyClosedRansRetirement",
  "closedPostCloseRankScratch",
] as const;
const closedWorkingFileReverificationOwnersSql = sql.raw(
  CLOSED_WORKING_FILE_REVERIFICATION_OWNERS.map(key => `'${key}'`).join(", "),
);

export async function reverifyClosedWorkingFileRead(db: DB, engine: ClosedProgressiveBackend,
  job: string, expected: {plan:string;epochId:string;campaignId?:string}, signal: AbortSignal,
  preview = false, timeoutMs = 4500, strictCandidate = false,
) {
  const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" || !uuid.test(job) ||
      !uuid.test(expected.epochId) ||
      (expected.campaignId !== undefined && !uuid.test(expected.campaignId)) ||
      !isSha256(expected.plan) ||
      !engine.restoreArchive || !Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 120_000)
    throw Error("Invalid completed working-file re-verification scope");
  signal = AbortSignal.any([signal,AbortSignal.timeout(20 * 60_000)]);
  const hash = (value: unknown) => createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");
  const same = (a: unknown,b: unknown) => canonicalAnalysisJson(a) === canonicalAnalysisJson(b);
  const readState = async (tx: DB, lock = false) => {
    signal.throwIfAborted();
    await setClosedRetentionPlanningLimits(tx,timeoutMs);
    if (lock) {
      // Fence inserted claims/references too. No cloud I/O is performed while
      // these locks are held; contention leaves all previous receipts intact.
      await lockClosedWorkingFileReverification(tx);
    }
    const selectedMediaRows = sql`(${registeredMediaIds(job, sql`(SELECT id FROM result_attempts
      WHERE sim_job_id=j.id OR engine_job_id=j.engine_job_id)`)} selected_ids
      JOIN result_media m ON m.id=selected_ids.id)`;
    const [row] = await tx.execute(sql`SELECT j.request_payload,j.strip_report->'closedProgressiveFiles' AS saved,
      j.strip_report->'closedWorkingFileRead' AS indexed,
      j.strip_report->'closedWorkingFileReverification' AS reverification
      FROM sim_jobs j JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
        AND p.source_base_url=s.upstream_base_url AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
      WHERE j.id=${job}::uuid AND ${eligible(new Date(),0,expected.plan)}
        AND j.status='cancelled' AND j.engine_state='failed' AND j."ingestedAt" IS NOT NULL
        AND j.request_payload->>'remoteSolver'='true' AND p.status IN ('cancelled','expired')
        AND NOT s.remote_solver_transfer_paused
        AND NOT (j.strip_report ?| ARRAY['closedProgressiveSiblingFiles','closedProcessorFileRead',
          'historicalRawFiles','terminalRanks','postCloseRanks','workerRetirement','processorRegistered'])
        ${strictCandidate ? sql`AND NOT (j.strip_report ?| ARRAY[
          ${closedWorkingFileReverificationOwnersSql}])` : sql``}
        AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c
          WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
        AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
        AND NOT EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id)
          AND (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.engine_job_id
            OR a.status IS DISTINCT FROM 'failed' OR a.regime IS DISTINCT FROM 'urans' OR a.valid_for_polar IS DISTINCT FROM false))
        AND EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id)
        AND NOT EXISTS(SELECT FROM results r JOIN result_attempts a ON a.id=r.current_result_attempt_id WHERE a.sim_job_id=j.id)
        AND NOT EXISTS(SELECT FROM ${selectedMediaRows})
        AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.latest_result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','running'))
        AND NOT EXISTS(SELECT FROM result_media_repairs r WHERE r.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND
          (r.state IN ('pending','running','retry_wait') OR r.claim_expires_at>clock_timestamp()))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions r WHERE r.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND r.requested_action='continue_exact_case'
          AND r.state IN ('pending','routing','routed','waiting','blocked'))
        AND NOT EXISTS(SELECT FROM legacy_urans_archive_gap_recovery_actions r WHERE r.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND r.state IN ('pending','routing'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans r WHERE r.parent_job_id=j.id)`);
    const saved = row?.saved as AppliedFileReceipt & {outcome:string;files:number;bytes:number;verifiedArchives:number};
    if (!row || !saved || saved.complete !== true || saved.outcome !== "duplicate-files" ||
        !validOrdinaryFilePins(saved) || saved.planSha256 !== expected.plan ||
        Object.hasOwn(saved,"automaticVerification") || Object.hasOwn(saved,"mediaSha256") ||
        ![saved.files,saved.bytes,saved.verifiedArchives].every(n => Number.isSafeInteger(n) && n > 0) || saved.verifiedArchives > 256)
      throw Error("No eligible historical completed working-file receipt");
    const source = await proofs(tx,job);
    if (source.archives.length !== saved.verifiedArchives || source.archives.some(a =>
        a.point.regime !== "urans" || a.point.status !== "failed" || a.manifest.historicalRaw) ||
        createHash("sha256").update(JSON.stringify(source.archives.map(a => a.point))).digest("hex") !== saved.scientificSha256)
      throw Error("Historical working-file scientific or signed archive identity changed");
    return {saved,source,request:row.request_payload,indexed:row.indexed ?? null,reverification:row.reverification ?? null};
  };
  const initial = await db.transaction(raw => readState(raw as unknown as DB));
  const beforeHub = await affirmClosedWorkingFileEpoch(db,job,expected,signal);
  const replay = await closedProgressiveJob(db,engine,job,{now:new Date(),ageMs:0,timeoutMs,signal,
    inspect:true,verifyCompleted:true,registerCompletedRead:true,expectedPlan:expected.plan,
    expectedScientificSha256:initial.saved.scientificSha256});
  const read = "workingRead" in replay ? replay.workingRead : undefined;
  if (!read || !replay.plan.replayed || replay.plan.plan !== expected.plan ||
      replay.plan.files !== initial.saved.files || replay.plan.bytes !== initial.saved.bytes ||
      !isClosedProgressiveNativeOwner(replay.plan.nativeOwner) ||
      replay.readbacks.length !== initial.saved.verifiedArchives || replay.readbacks.some(r => !r.restored) ||
      replay.scientificSha256 !== initial.saved.scientificSha256 || replay.mediaSha256 !== undefined ||
      read.assignment !== beforeHub.assignmentSignature || read.workerInstance !== beforeHub.workerInstance)
    throw Error("Historical completed working-file replay is incomplete or changed");
  const restored = replay.readbacks.map(({verifiedAt: _at,...identity}) => identity);
  const native = await engine.reclaimClosedProgressiveFiles(job,initial.source.archives.map(a => a.manifest),undefined,undefined,signal);
  if (!native.replayed || native.plan !== replay.plan.plan || native.files !== replay.plan.files || native.bytes !== replay.plan.bytes ||
      !same(native.nativeOwner,replay.plan.nativeOwner) || !same(native.workingPaths,replay.plan.workingPaths) ||
      native.workingFilesSha256 !== replay.plan.workingFilesSha256)
    throw Error("Native completed working-file owner or inventory changed during restore");
  const afterHub = await affirmClosedWorkingFileEpoch(
    db,
    job,
    {epochId: expected.epochId, campaignId: beforeHub.campaignId},
    signal,
  );
  const hubIdentity = ({checkedAt: _at,...identity}: typeof beforeHub) => identity;
  if (!same(hubIdentity(beforeHub),hubIdentity(afterHub)))
    throw Error("Registered current epoch changed during working-file restore");
  const receipt: ClosedWorkingFileReverification = {version:1,kind:"closed-working-file-reverification",
    ordinaryReceiptSha256:hash(initial.saved),planSha256:expected.plan,scientificSha256:initial.saved.scientificSha256,
    files:initial.saved.files,bytes:initial.saved.bytes,verifiedArchives:initial.saved.verifiedArchives,
    owner:replay.plan.nativeOwner,restoreSha256:hash(restored),workingReadSha256:hash(read),
    hub:afterHub,verifiedAt:new Date().toISOString()};
  const finalize = async (tx: DB) => {
    // Preview keeps its historical read-only transaction and does not acquire
    // the registration fence. Registration retries only this initial lock
    // acquisition; the authority compare and optional write stay one pass.
    const fresh = await readState(tx,false);
    if (!same(fresh,initial)) throw Error("Historical working-file custody changed during re-verification");
    await assertWorkingPathsUnreferenced(tx,job,replay.plan.workingPaths ?? []);
    if (fresh.indexed !== null && !same(fresh.indexed,read)) throw Error("Existing working-file read changed");
    if (fresh.reverification !== null) {
      if (fresh.indexed === null) throw Error("Existing working-file re-verification lost its read index");
      const prior = fresh.reverification as ClosedWorkingFileReverification;
      const identity = ({verifiedAt: _at,hub,...rest}: ClosedWorkingFileReverification) => ({...rest,hub:hubIdentity(hub)});
      if (!same(identity(prior),identity(receipt))) throw Error("Existing working-file re-verification changed");
      return {read,receipt:prior,registered:!preview};
    }
    if (!preview) {
      signal.throwIfAborted();
      const changed = await tx.execute(sql`UPDATE sim_jobs SET strip_report=strip_report ||
        jsonb_build_object('closedWorkingFileRead',${JSON.stringify(read)}::jsonb,
          'closedWorkingFileReverification',${JSON.stringify(receipt)}::jsonb)
        WHERE id=${job}::uuid AND stripped_at IS NULL AND strip_report->'closedProgressiveFiles'=${JSON.stringify(initial.saved)}::jsonb
          AND NOT strip_report ? 'closedWorkingFileReverification'
          ${strictCandidate ? sql`AND NOT (strip_report ?| ARRAY[
            ${closedWorkingFileReverificationOwnersSql}])` : sql``}
        RETURNING id`);
      if (changed.length !== 1) throw Error("Historical working-file registration lost its authority");
    }
    return {read,receipt,registered:!preview};
  };
  if (preview)
    return db.transaction(raw => finalize(raw as unknown as DB));
  return withInitialRetentionFenceRetry(
    db,
    signal,
    timeoutMs,
    (tx) => lockClosedWorkingFileReverification(tx),
    finalize,
    (tx) => setClosedRetentionPlanningLimits(tx,timeoutMs),
  );
}

function holdReason(error: unknown) {
  const message = error instanceof Error ? error.message : "";
  if (error instanceof WorkerFrameImageTransferBudget) return "bounded frame image transfer";
  if (error instanceof ClosedWorkerRetentionBusy) return "worker-busy";
  if (message.startsWith("registered-frame-protection-gap:")) return "registered-frame-protection-gap";
  if (message.startsWith("registered-artifact-protection-gap:")) return "registered-artifact-protection-gap";
  if (error instanceof EngineError) return `engine-${error.status ?? "unavailable"}`;
  if (message === "Historical raw gateway owns this execution") return "historical-raw-owner";
  if (message.startsWith("Registered retention owner")) return "registered-owner-unavailable";
  if (message.startsWith("Job has active ownership")) return "ineligible-at-proof";
  if (/no positive|directory is absent/i.test(message)) return "no-verified-working-copies";
  if (/media|image|legend|PNG/.test(message)) return "media-ownership";
  if (/lock|EAGAIN|Resource temporarily unavailable/.test(message)) return "worker-busy";
  if (/unarchived|unreported|unowned/.test(message)) return "unresolved-source";
  if (/manifest|member|generation|CRC|restore|download|readback/i.test(message)) return "archive-restore";
  return "custody-proof-failed";
}

async function deferAutomaticFiles(
  db: DB,
  id: string,
  reason: string,
  progress?: { files: number; bytes: number },
  stillFirst = false,
) {
  const repeats = sql`CASE WHEN strip_report#>>'{closedProgressiveScan,reason}'=${reason}
    THEN least(7,coalesce((strip_report#>>'{closedProgressiveScan,attempts}')::int,0)+1) ELSE 1 END`;
  const retrySeconds = reason === "bounded frame image transfer"
    ? sql`60`
    : sql`least(21600,300*power(2,(${repeats})-1))`;
  await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(coalesce(strip_report,'{}'::jsonb),'{closedProgressiveScan}',
    jsonb_build_object('checkedAt',clock_timestamp(),'reason',${reason}::text,'attempts',${repeats},
      'retryAfter',clock_timestamp()+make_interval(secs=>${retrySeconds}::float8)
      ${progress ? sql`, 'progressFiles',${progress.files}::int,'progressBytes',${progress.bytes}::bigint` : sql``}))
    WHERE id=${id}::uuid AND stripped_at IS NULL AND strip_report#>>'{closedProgressiveFiles,complete}' IS DISTINCT FROM 'true'
      ${stillFirst ? sql`AND ${sql.raw(CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE)}` : sql``}`);
}

export async function stripClosedProgressiveJobs(
  db: DB, engine: ClosedProgressiveBackend, now: Date, ageMs: number, limit: number, timeoutMs: number,
  stop?: AbortSignal,
  prepareFrameCustody?: (
    job: string,
    points: FrameImagePointBinding[],
    signal: AbortSignal,
  ) => Promise<FrameImageCustodyReceipt[]>,
  retentionSql?: Sql,
  firstAttemptWindowMs = CLOSED_STRIP_BUDGET_MS,
  defaultAgePolicy = false,
) {
  if (limit <= 0 || stop?.aborted) return 0;
  const startUntil = performance.now() + firstAttemptWindowMs;
  const deadline = AbortSignal.timeout(CLOSED_STRIP_BUDGET_MS);
  const signal = stop ? AbortSignal.any([deadline, stop]) : deadline;
  const automatic = typeof engine.restoreArchive === "function";
  const first = automatic ? await claimClosedOwnerTurn(db,timeoutMs) : false;
  if (first === null) return 0;
  const allowFast = automatic && defaultAgePolicy && ageMs === DEFAULT_STRIP_MIN_AGE_MS &&
    !!retentionSql && configuredDeploymentRole() === "remote-solver";
  const offered = first || (allowFast && limit > 1)
    ? await loadClosedFirstAttempts(db,now,ageMs,timeoutMs,limit,first,allowFast).catch(error => {
        if (first || signal.aborted) throw error;
        // A failed priority lookup cannot consume the UUID turn.
        console.warn("[sweeper] FAST retention discovery deferred");
        return null;
      })
    : null;
  const recent = offered?.recent ?? [];
  const page = first && offered && (offered.owners.length || recent.length)
    ? {after:null, owners:offered.owners, firstAttempt:true}
    : await loadClosedOwnerPage(db,now,ageMs,timeoutMs,automatic);
  if (!page) return 0;
  let { after } = page;
  if (!page.owners.length && after !== null && !await advanceClosedCursor(db,after,null)) return 0;
  let completed = 0, attempted = 0, lastInspected = after, fastHeld = false;
  for (const {row,fast} of closedOwnerOrder(page.owners,recent,page.firstAttempt,limit)) {
    if (attempted >= limit || signal.aborted) break;
    // Never cut short an admitted restore, its receipt or its readback.
    if ((page.firstAttempt || recent.length) && attempted > 0 && performance.now() >= startUntil) break;
    if (fast && (fastHeld || performance.now() >= startUntil || !isSha256(row.fast_assignment))) continue;
    const firstAttempt = page.firstAttempt || fast;
    const id = String(row.id);
    if (!fast) lastInspected = id;
    if (row.ready !== true) continue;
    // Persist only the prefix actually reached. A process restart or a competing
    // sweeper cannot discard the unvisited suffix of this page.
    if (!firstAttempt) {
      if (!await advanceClosedCursor(db,after,id)) return completed;
      after = id;
    }
    attempted++;
    const receipt = row.receipt as AppliedFileReceipt | null;
    const before = completed;
    const fastHandoff = fast ? String(row.fast_assignment) : undefined;
    // A competing lease may already have saved a hold or progress since
    // discovery. Never replace that record on a failed lease or recheck.
    let awaitingFirstCheck = firstAttempt;
    try {
      const run = async () => {
        if (firstAttempt) {
          // A previous proof may have taken minutes. Recheck under this
          // owner's lease before touching any native or remote source.
          const current = await db.transaction(async tx => {
            await setClosedRetentionPlanningLimits(tx as unknown as DB,timeoutMs,false);
            return tx.execute(sql`SELECT j.id FROM sim_jobs j WHERE j.id=${id}::uuid
              AND ${sql.raw(CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE)} AND ${firstAttemptReady(now,fastHandoff ? 0 : ageMs)}
              ${fastHandoff ? sql`AND ${completedFastHandoff}
                AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${fastHandoff}` : sql``}`);
          });
          if (!current.length || signal.aborted || (attempted > 1 && performance.now() >= startUntil)) return;
          awaitingFirstCheck = false;
        }
        if (receipt?.automaticVerification?.state === "awaiting-readback") {
          if (automatic && await confirmAutomaticFiles(db,engine,id,receipt,now,ageMs,timeoutMs,signal)) completed++;
          return;
        }
        const result = await closedProgressiveJob(db,engine,id,{now,ageMs,timeoutMs,signal,automatic,fastHandoff,
          ...(prepareFrameCustody ? {prepareFrameCustody} : {})});
        if (!result.settled) {
          if (automatic) await deferAutomaticFiles(db,id,"owner-changed");
          return;
        }
        if (automatic) {
          const [row] = await db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS receipt FROM sim_jobs WHERE id=${id}::uuid`);
          if (row?.receipt && await confirmAutomaticFiles(db,engine,id,row.receipt as AppliedFileReceipt,now,ageMs,timeoutMs,signal,fastHandoff))
            completed++;
        } else completed++;
      };
      await (automatic && retentionSql
        ? withClosedWorkerRetentionLease(retentionSql,id,signal,run)
        : run());
    } catch (error) {
      if (fast) fastHeld = true;
      const reason = holdReason(error);
      if (automatic)
        await deferAutomaticFiles(
          db,
          id,
          reason,
          error instanceof WorkerFrameImageTransferBudget
            ? { files: error.successfulFiles, bytes: error.successfulBytes }
            : undefined,
          awaitingFirstCheck,
        );
      else await record(db,id,false,reason);
    } finally {
      // Only a fully verified readback earns another priority attempt.
      // Let the regular interval and existing per-owner holds pace stalls.
      if (fast && completed === before) fastHeld = true;
    }
  }
  if (!page.firstAttempt && lastInspected !== after) await advanceClosedCursor(db,after,lastInspected);
  return completed;
}
