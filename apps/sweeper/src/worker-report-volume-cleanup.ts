import type { DB } from "@aerodb/db/client";
import type { ProgressiveReportArchiveReadIdentity } from "@aerodb/db/progressive-report-archive";
import { reportTextIdentity } from "@aerodb/db/progressive-report-archive";
import { sql } from "drizzle-orm";
import { setTimeout as delay } from "node:timers/promises";
import { readLegacyWorkerReportFromHub } from "./legacy-worker-report-read";
import {
  readWorkerReportArchiveText,
  WorkerReportFetchDisabled,
} from "./report-archive-broker-client";
import { releaseVerifiedWorkerVolume, workerReportVolumeFiles, type WorkerVolumeIdentity } from "./worker-report-volume";

const MAX_FILES_PER_PASS = 32;
const MAX_PASS_DURATION_MS = 30_000;
const PASS_DELAY_MS = 60_000;
const FETCH_DENIED_BACKOFF_MS = 5 * 60_000;
const RELEASE_DELAY_MS = 1_000;

type WorkerVolumeFileSource = () => AsyncIterable<WorkerVolumeIdentity>;
type WorkerVolumeRelease = (
  db: DB,
  file: WorkerVolumeIdentity,
  signal: AbortSignal,
) => Promise<boolean>;

/** Injectable only so the cleanup loop can be exercised without weakening the
 * production release fence. The default path always uses the real scanner and
 * release function below. */
export interface WorkerVolumeCleanupOptions {
  files?: WorkerVolumeFileSource;
  release?: WorkerVolumeRelease;
  maxFilesPerPass?: number;
  maxPassDurationMs?: number;
  passDelayMs?: number;
  fetchDeniedBackoffMs?: number;
  releaseDelayMs?: number;
}

function fileKey(file: WorkerVolumeIdentity) {
  return file.storedSha256;
}

async function* fairFiles(
  source: WorkerVolumeFileSource,
  cursor: string | null,
  limit: number,
) {
  const beforeCursor: WorkerVolumeIdentity[] = [];
  let cursorSeen = cursor === null;
  let yielded = 0;
  const iterator = source()[Symbol.asyncIterator]();
  let done = false;
  try {
    while (yielded < limit) {
      const next = await iterator.next();
      if (next.done) {
        done = true;
        break;
      }
      const file = next.value;
      if (!cursorSeen) {
        if (fileKey(file) === cursor) {
          cursorSeen = true;
          continue;
        }
        // Keep only the bounded wraparound prefix. The scan never materializes
        // the complete volume inventory.
        if (beforeCursor.length < limit) beforeCursor.push(file);
        continue;
      }
      yield file;
      yielded++;
    }
    for (const file of beforeCursor) {
      if (yielded >= limit) return;
      yield file;
      yielded++;
    }
  } finally {
    if (!done) await iterator.return?.();
  }
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

function isFetchDenied(error: unknown) {
  return error instanceof WorkerReportFetchDisabled ||
    /fetch disabled for evidence_artifacts/i.test(errorMessage(error));
}

async function waitFor(ms: number, signal: AbortSignal) {
  try {
    await delay(ms, undefined, { signal });
    return true;
  } catch (error) {
    if (signal.aborted) return false;
    throw error;
  }
}

export async function releaseUpstreamReadableVolume(db:DB, file:WorkerVolumeIdentity,signal:AbortSignal) {
  return releaseVerifiedWorkerVolume(file,async()=>{
    const rows=await db.execute(sql`SELECT b.bucket,b.object_key,b.generation,b.mime_type,b.compression,b.archive_format,
        b.stored_sha256,b.stored_byte_size,b.crc32c,b.sim_job_id,m.sequence,m.member_kind,m.content_signature,m.report_sha256,m.report_byte_size
      FROM progressive_report_archive_bundles b LEFT JOIN LATERAL (
        SELECT * FROM progressive_report_archive_members item WHERE item.bundle_id=b.id
        ORDER BY item.sequence LIMIT 1
      ) m ON true WHERE b.source_kind='worker' AND b.stored_sha256=${file.storedSha256}
      AND b.stored_byte_size=${file.storedByteSize}
      AND NOT EXISTS (SELECT FROM progressive_worker_hub_report_links
        WHERE shared_result_object IS NOT NULL AND ARRAY[read_identity->>'storedSha256',shared_result_object#>>'{pin,sha256}']
          @> ARRAY[${file.storedSha256}::text]) ORDER BY b.id`);
    if (!rows.length) return false;
    for (const row of rows) {
      if (signal.aborted || !row.sequence || !["conflict","report"].includes(String(row.member_kind))) return false;
      const ref:ProgressiveReportArchiveReadIdentity & {signal:AbortSignal}={
        ...file,sourceKind:"worker",memberKind:row.member_kind as "report"|"conflict",
        executionId:String(row.sim_job_id),sequence:Number(row.sequence),signature:String(row.content_signature),
        bucket:String(row.bucket),objectKey:String(row.object_key),generation:String(row.generation),
        compression:String(row.compression),archiveFormat:String(row.archive_format),mimeType:String(row.mime_type),
        crc32c:String(row.crc32c), reportSha256:String(row.report_sha256),reportByteSize:Number(row.report_byte_size),signal
      };
      // Hub-origin JSONL is only readable through this worker volume.
      if(ref.archiveFormat==="jsonl" && ref.objectKey.endsWith(`/remote/${ref.executionId}/${ref.storedSha256}.jsonl.gz`)) return false;
      const raw=ref.archiveFormat==="legacy-jsonl" ? await readLegacyWorkerReportFromHub(db,ref)
        : await readWorkerReportArchiveText(db,ref,{upstreamOnly:true});
      const proof=reportTextIdentity(raw);
      if(proof.sha256!==ref.reportSha256 || proof.byteSize!==ref.reportByteSize) return false;
    }
    return !signal.aborted;
  });
}

export async function runWorkerVolumeCleanup(
  db: DB,
  signal: AbortSignal,
  options: WorkerVolumeCleanupOptions = {},
) {
  const files = options.files ?? (() => workerReportVolumeFiles());
  const release = options.release ?? releaseUpstreamReadableVolume;
  const maxFilesPerPass = Math.max(1, options.maxFilesPerPass ?? MAX_FILES_PER_PASS);
  const maxPassDurationMs = Math.max(1, options.maxPassDurationMs ?? MAX_PASS_DURATION_MS);
  const passDelayMs = Math.max(0, options.passDelayMs ?? PASS_DELAY_MS);
  const fetchDeniedBackoffMs = Math.max(
    1,
    options.fetchDeniedBackoffMs ?? FETCH_DENIED_BACKOFF_MS,
  );
  const releaseDelayMs = Math.max(0, options.releaseDelayMs ?? RELEASE_DELAY_MS);
  let cursor: string | null = null;
  let fetchDeniedUntil = 0;
  while(!signal.aborted) {
    const now = Date.now();
    if (fetchDeniedUntil > now) {
      if (!await waitFor(fetchDeniedUntil - now, signal)) return;
      continue;
    }
    const passStartedAt = Date.now();
    let fetchDenied = false;
    let failed = 0;
    let firstFailure: string | null = null;
    let processed = false;
    let nextCursor: string | null = null;
    try {
      for await (const file of fairFiles(files, cursor, maxFilesPerPass)) {
        processed = true;
        if (signal.aborted) return;
        if (Date.now() - passStartedAt >= maxPassDurationMs) {
          nextCursor = fileKey(file);
          break;
        }
        if (fetchDenied) {
          nextCursor ??= fileKey(file);
          continue;
        }
        try {
          if (await release(db, file, signal)) {
            console.info(JSON.stringify({component:"worker-report-volume-cleanup",releasedBytes:file.storedByteSize}));
            if (!await waitFor(releaseDelayMs, signal)) return;
          } else nextCursor ??= fileKey(file);
        } catch(error) {
          if (isFetchDenied(error)) {
            fetchDenied = true;
            fetchDeniedUntil = Date.now() + fetchDeniedBackoffMs;
            nextCursor ??= fileKey(file);
          } else {
            failed++;
            firstFailure ??= errorMessage(error);
            nextCursor ??= fileKey(file);
          }
        }
      }
    } catch(error) {
      if (signal.aborted) return;
      failed++;
      firstFailure ??= errorMessage(error);
    }
    if (!processed) {
      if (failed)
        console.info(`Worker report working copies retained: ${firstFailure}`);
      cursor = null;
      if (!await waitFor(passDelayMs, signal)) return;
      continue;
    }
    cursor = nextCursor;
    if (fetchDenied) {
      console.info(`Worker report working copies retained: ${new WorkerReportFetchDisabled().message}; retrying after backoff`);
    } else if (failed) {
      console.info(`Worker report working copies retained: ${firstFailure} (${failed} file${failed === 1 ? "" : "s"})`);
    }
    if (!signal.aborted && !await waitFor(fetchDenied ? fetchDeniedBackoffMs : passDelayMs, signal)) return;
  }
}
