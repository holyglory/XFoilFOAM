import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, realpath, statfs } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { isNativeError } from "node:util/types";
import { setTimeout as delay } from "node:timers/promises";
import { registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import type { DB, ProgressiveEvidenceCustodyReceipt } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
  EXTENDED_PROGRESSIVE_REPORT_READ_TIMEOUT_MS,
  progressiveReportReadTimeoutRetryEligible,
} from "./progressive-worker-read-timeout";

type ArchiveStep = "issue" | "verify" | "manifest" | "custody";

class ArchiveStepBusy extends Error {
  constructor(step: ArchiveStep, readonly retryAfterMs: number) {
    super(`Progressive archive ${step} deferred by hub admission (503)`);
  }
}

/** Only this response is emitted before the hub accepts the request body.
 * A gateway failure or a missing acknowledgement still needs normal replay. */
export async function checkArchiveAdmission(response: Response, step: ArchiveStep) {
  const retryAfterMs = await registeredArchiveAdmissionDelay(response);
  if (retryAfterMs === null) return;
  await response.body?.cancel();
  throw new ArchiveStepBusy(step, retryAfterMs);
}

/** One allowance shared by all hub requests for a single owned point.
 * Retry the refused step only. Never wrap the upload to object storage. */
export function archiveAdmissionRetry(lease: { signal: AbortSignal; throwIfFailed(): void }) {
  let retries = 0;
  return async function admitted<T>(request: () => Promise<T>): Promise<T> {
    for (;;) {
      lease.signal.throwIfAborted();
      lease.throwIfFailed();
      try {
        return await request();
      } catch (error) {
        if (!(error instanceof ArchiveStepBusy) || error.retryAfterMs > 5_000 || retries >= 2)
          throw error;
        retries++;
        // Stagger the four independent worker lanes after a common refusal.
        await delay(error.retryAfterMs + Math.floor(Math.random() * 500), undefined, {
          signal: lease.signal,
        });
      }
    }
  };
}

function archiveCandidates(waiting: boolean) {
  // Keep receipt bodies and classifications behind both filters. The first
  // stage needs only receipt headers; the second can use the manifest partial
  // index without detoasting failed attempts that have no archive to transfer.
  return sql`WITH pending_receipts AS MATERIALIZED (
    SELECT retained.sim_job_id, retained.point_content_signature, retained.result_attempt_id,
      retained.delivered_at, delivery.claim_expires_at, delivery.retry_after,
      delivery.attempt_count, delivery.last_error,
      CASE WHEN delivery.attempt_count > 0 OR delivery.claim_token IS NOT NULL THEN 0 ELSE 1 END AS transfer_priority,
      coalesce(delivery.retry_after, retained.delivered_at) AS due_at
    FROM progressive_worker_hub_receipts retained
    LEFT JOIN progressive_worker_archive_deliveries delivery ON delivery.sim_job_id = retained.sim_job_id
      AND delivery.point_content_signature = retained.point_content_signature
    WHERE NOT EXISTS (SELECT 1 FROM progressive_worker_archive_receipts custody
      WHERE custody.sim_job_id = retained.sim_job_id
        AND custody.point_content_signature = retained.point_content_signature)
      AND ${
        waiting
          ? sql`(delivery.claim_expires_at > clock_timestamp() OR delivery.retry_after > clock_timestamp())`
          : sql`(delivery.claim_expires_at IS NULL OR delivery.claim_expires_at <= clock_timestamp())
          AND (delivery.retry_after IS NULL OR delivery.retry_after <= clock_timestamp())`
      }
  ), manifest_candidates AS MATERIALIZED (
    SELECT pending.* FROM pending_receipts pending
    JOIN result_attempts attempt ON attempt.sim_job_id = pending.sim_job_id
      AND attempt.id = pending.result_attempt_id
    WHERE attempt.evidence_payload @> '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb
  )
    SELECT candidate.* FROM manifest_candidates candidate
    JOIN LATERAL (
      SELECT retained.receipt FROM progressive_worker_hub_receipts retained
      WHERE retained.sim_job_id = candidate.sim_job_id
        AND retained.point_content_signature = candidate.point_content_signature
        AND retained.result_attempt_id = candidate.result_attempt_id OFFSET 0
    ) retained ON true
    -- Bound the current-selection check to each surviving attempt instead of
    -- allowing either EXISTS branch to build a global classification hash.
    LEFT JOIN LATERAL (
      SELECT true AS accepted_current FROM result_classifications classification
      JOIN results selected ON selected.current_result_attempt_id = classification.result_attempt_id
      WHERE classification.result_attempt_id = candidate.result_attempt_id
        AND classification.state = 'accepted' LIMIT 1
    ) selected ON true
    WHERE (
        (
          retained.receipt->>'kind' = 'retained-progressive-attempt'
          AND retained.receipt->>'storageOnly' = 'true'
        )
        OR (
          retained.receipt->>'kind' = 'retained-progressive-attempt'
          AND retained.receipt->>'storageOnly' = 'false'
          AND selected.accepted_current
        )
        OR selected.accepted_current IS NULL
      )
    ORDER BY candidate.transfer_priority, candidate.due_at, candidate.delivered_at, candidate.sim_job_id, candidate.point_content_signature OFFSET 0`;
}

const archiveCandidateScope = sql`
      FROM progressive_worker_hub_receipts retained
      JOIN result_attempts attempt ON attempt.id = retained.result_attempt_id AND attempt.sim_job_id = retained.sim_job_id
        AND attempt.engine_job_id = retained.sim_job_id::text
      JOIN sim_jobs job ON job.id = retained.sim_job_id
      JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
      JOIN sync_api_settings settings ON settings.id = 1
      WHERE retained.sim_job_id = candidate.sim_job_id
        AND retained.point_content_signature = candidate.point_content_signature
        AND retained.result_attempt_id = candidate.result_attempt_id
        AND attempt.result_id IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM jsonb_array_elements(CASE
            WHEN jsonb_typeof(attempt.evidence_payload->'evidence_artifacts') = 'array'
              THEN attempt.evidence_payload->'evidence_artifacts' ELSE '[]'::jsonb END) artifact
          WHERE artifact->>'kind' = 'manifest'
        )
        AND NOT settings.remote_solver_transfer_paused
        AND settings.remote_solver_auth_token <> '' AND settings.upstream_base_url IS NOT NULL
        AND job.request_payload->>'remoteSolver' = 'true'
        AND job.request_payload->'remoteProgressiveExecution' IS NOT NULL
        AND promise.registered_solver_id = settings.remote_solver_registered_id
        AND promise.source_base_url = settings.upstream_base_url
        AND job.request_payload->>'upstreamBaseUrl' = settings.upstream_base_url
`;

export function progressiveArchiveSelectionSql() {
  return sql`SELECT candidate.sim_job_id, candidate.point_content_signature, candidate.result_attempt_id
    FROM (${archiveCandidates(false)}) candidate
    JOIN LATERAL (SELECT retained.sim_job_id ${archiveCandidateScope}
      FOR UPDATE OF retained SKIP LOCKED OFFSET 0) eligible ON true
    ORDER BY candidate.transfer_priority, candidate.due_at, candidate.delivered_at, candidate.sim_job_id, candidate.point_content_signature
    LIMIT 1`;
}

export function progressiveArchiveWakeSql() {
  return sql`
    SELECT min(greatest(candidate.claim_expires_at, candidate.retry_after)) AS wake_at
    FROM (${archiveCandidates(true)}) candidate
    JOIN LATERAL (SELECT retained.sim_job_id ${archiveCandidateScope} OFFSET 0) eligible ON true
  `;
}

export async function nextProgressiveArchiveWakeAt(
  db: DB,
): Promise<Date | null> {
  const [pending] = await db.execute(progressiveArchiveWakeSql());
  return pending?.wake_at == null
    ? null
    : pending.wake_at instanceof Date
      ? pending.wake_at
      : new Date(String(pending.wake_at));
}

export type ProgressiveArchiveClaim = {
  executionId: string;
  pointContentSignature: string;
  resultAttemptId: string;
  token: string;
  attemptCount: number;
  lastError: string | null;
};

export function progressiveArchiveClaimReadTimeout(claim: ProgressiveArchiveClaim) {
  return progressiveReportReadTimeoutRetryEligible(
    claim.attemptCount,
    claim.lastError,
  )
    ? EXTENDED_PROGRESSIVE_REPORT_READ_TIMEOUT_MS
    : undefined;
}

export async function claimProgressiveWorkerArchive(
  db: DB,
): Promise<ProgressiveArchiveClaim | null> {
  return db.transaction(async (transaction) => {
    const [source] = await transaction.execute(
      progressiveArchiveSelectionSql(),
    );
    if (!source) return null;
    const token = randomUUID();
    const acquired = await transaction.execute(sql`
      INSERT INTO progressive_worker_archive_deliveries(sim_job_id, point_content_signature, claim_token, claim_expires_at)
      VALUES (${source.sim_job_id}::uuid, ${source.point_content_signature}, ${token}::uuid, clock_timestamp() + interval '30 minutes')
      ON CONFLICT (sim_job_id, point_content_signature) DO UPDATE SET claim_token = EXCLUDED.claim_token,
        claim_expires_at = EXCLUDED.claim_expires_at, updated_at = clock_timestamp()
      WHERE (progressive_worker_archive_deliveries.claim_expires_at IS NULL OR progressive_worker_archive_deliveries.claim_expires_at <= clock_timestamp())
        AND (progressive_worker_archive_deliveries.retry_after IS NULL OR progressive_worker_archive_deliveries.retry_after <= clock_timestamp())
      RETURNING attempt_count,last_error
    `);
    if (acquired.length !== 1) return null;
    const row = acquired[0]!;
    return {
      executionId: String(source.sim_job_id),
      pointContentSignature: String(source.point_content_signature),
      resultAttemptId: String(source.result_attempt_id),
      token,
      attemptCount: Number(row.attempt_count ?? 0),
      lastError: row.last_error == null ? null : String(row.last_error),
    };
  });
}

export async function renewProgressiveWorkerArchiveClaim(
  db: DB,
  claim: ProgressiveArchiveClaim,
) {
  const updated = await db.execute(sql`
    UPDATE progressive_worker_archive_deliveries SET claim_expires_at = clock_timestamp() + interval '30 minutes', updated_at = clock_timestamp()
    WHERE sim_job_id = ${claim.executionId}::uuid AND point_content_signature = ${claim.pointContentSignature}
      AND claim_token = ${claim.token}::uuid AND claim_expires_at > clock_timestamp() RETURNING sim_job_id
  `);
  if (updated.length !== 1)
    throw new Error("Progressive archive delivery lost its source claim");
}

type ArchiveSource = ProgressiveEvidenceCustodyReceipt["source"];
const missingRetrySeconds = [300, 3600, 21600, 86400];

class MissingArchiveDirectory extends Error {
  constructor(readonly source: ArchiveSource, readonly identity: string, failure: Error) {
    super(failure.message, { cause: failure });
  }
}

function exactMissing(error: unknown, syscall: string, path: string) {
  if (!isNativeError(error)) return false;
  const failure = error as NodeJS.ErrnoException;
  return failure.code === "ENOENT" && failure.syscall === syscall && failure.path === path;
}

/** Only an owned, absent directory on a readable, stable jobs volume qualifies.
 * Missing members, dangling links and inaccessible mounts keep normal retries. */
export async function classifyArchiveSourceFailure(
  failure: Error, mediaRoot: string,
  source: ArchiveSource & Pick<ProgressiveEvidenceCustodyReceipt["remote"],
    "manifestSha256" | "manifestByteSize" | "storedSha256" | "storedByteSize">,
  evidenceBase: unknown, manifestKey: string, bundleKey: string,
): Promise<Error> {
  const { engineJobId, engineCaseSlug } = source;
  if (!isAbsolute(mediaRoot) || !/^[a-f0-9-]{36}$/.test(engineJobId) ||
      !engineCaseSlug || !/^[\w-]+$/.test(engineCaseSlug) ||
      typeof evidenceBase !== "string" || !/^(?:a\d+\/)?evidence$/.test(evidenceBase)) return failure;
  const prefix = `jobs/${engineJobId}/cases/${engineCaseSlug}/${evidenceBase}/`;
  if (manifestKey !== prefix + "evidence_manifest.json" || bundleKey !== prefix + "engine_evidence.tar.zst" ||
      ![manifestKey, bundleKey].some(key => exactMissing(failure.cause, "stat", resolve(mediaRoot, key))))
    return failure;
  const jobs = resolve(mediaRoot, "jobs");
  try {
    if (await realpath(jobs) !== jobs) return failure;
    const directory = await open(jobs, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
    try {
      const before = await directory.stat({ bigint: true });
      const job = join(jobs, engineJobId);
      try {
        await lstat(job);
        return failure;
      } catch (error) {
        if (!exactMissing(error, "lstat", job)) return failure;
      }
      const volume = await statfs(jobs);
      const after = await lstat(jobs, { bigint: true });
      if (!after.isDirectory() || after.dev !== before.dev || after.ino !== before.ino ||
          volume.blocks <= 0 || volume.bsize <= 0) return failure;
      const identity = createHash("sha256").update(JSON.stringify([source, manifestKey, bundleKey])).digest("hex");
      return new MissingArchiveDirectory(source, identity, failure);
    } finally {
      await directory.close();
    }
  } catch {
    return failure;
  }
}

export async function settleProgressiveWorkerArchiveClaim(
  db: DB,
  claim: ProgressiveArchiveClaim,
  error?: unknown,
) {
  if (error === undefined) {
    const removed = await db.execute(sql`
      DELETE FROM progressive_worker_archive_deliveries delivery
      WHERE delivery.sim_job_id = ${claim.executionId}::uuid AND delivery.point_content_signature = ${claim.pointContentSignature}
        AND delivery.claim_token = ${claim.token}::uuid
        AND EXISTS (SELECT 1 FROM progressive_worker_archive_receipts custody WHERE custody.sim_job_id = delivery.sim_job_id
          AND custody.point_content_signature = delivery.point_content_signature) RETURNING sim_job_id
    `);
    if (removed.length !== 1)
      throw new Error(
        "Progressive archive delivery has no owned custody receipt",
      );
    return;
  }
  const timeoutRetry = error instanceof Error &&
    error.message === ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT &&
    progressiveReportReadTimeoutRetryEligible(claim.attemptCount, claim.lastError);
  let retrySeconds = error instanceof ArchiveStepBusy
    ? sql`${(error.retryAfterMs + Math.floor(Math.random() * 500)) / 1000}::double precision`
    : timeoutRetry
      ? sql`300::double precision`
    : sql`least(60, power(2, least(attempt_count + 1, 6)))::double precision`;
  let diagnostic = sql`${String(error instanceof Error ? error.message : error).slice(0, 700)}`;
  let scope = sql``;
  if (error instanceof MissingArchiveDirectory) {
    // The total attempt count can include years of unrelated failures. Escalate
    // only consecutive verified misses of the very same source across restarts.
    const marker = (seconds: number) =>
      `[cancelled-storage ENOENT v1 ${error.identity} ${seconds}s] ${error.message}`.slice(0, 700);
    const previous = missingRetrySeconds.findIndex(seconds => claim.lastError === marker(seconds));
    const seconds = missingRetrySeconds[Math.min(previous + 1, missingRetrySeconds.length - 1)]!;
    const source = error.source;
    const receipt = {
      version: 1, kind: "retained-progressive-attempt", storageOnly: true,
      executionId: source.engineJobId, remoteResultId: source.remoteResultId,
      remoteResultAttemptId: source.remoteResultAttemptId, sequence: source.progressiveEvidence.sequence,
      pointContentSignature: source.progressiveEvidence.pointContentSignature,
    };
    scope = sql`FROM (SELECT EXISTS (
      SELECT FROM progressive_worker_hub_receipts retained
      JOIN sim_jobs job ON job.id = retained.sim_job_id
      WHERE job.id = ${claim.executionId}::uuid AND job.engine_job_id = job.id::text
        AND job.status = 'cancelled' AND job.engine_state = 'cancelled'
        AND job.request_payload->>'syncPromiseId' = ${source.promiseId}
        AND retained.point_content_signature = ${claim.pointContentSignature}
        AND retained.result_attempt_id = ${claim.resultAttemptId}::uuid
        AND retained.sequence = ${source.progressiveEvidence.sequence}
        AND retained.receipt @> ${JSON.stringify(receipt)}::jsonb
    ) AS eligible) missing`;
    retrySeconds = sql`CASE WHEN missing.eligible THEN ${seconds}::double precision ELSE ${retrySeconds} END`;
    diagnostic = sql`CASE WHEN missing.eligible THEN ${marker(seconds)} ELSE ${diagnostic} END`;
  }
  await db.execute(sql`
    UPDATE progressive_worker_archive_deliveries delivery SET claim_token = NULL, claim_expires_at = NULL,
      attempt_count = attempt_count + 1,
      retry_after = clock_timestamp() + make_interval(secs => ${retrySeconds}),
      last_error = ${diagnostic}, updated_at = clock_timestamp()
    ${scope}
    WHERE delivery.sim_job_id = ${claim.executionId}::uuid AND delivery.point_content_signature = ${claim.pointContentSignature}
      AND delivery.claim_token = ${claim.token}::uuid
      AND NOT EXISTS (SELECT 1 FROM progressive_worker_archive_receipts custody WHERE custody.sim_job_id = delivery.sim_job_id
        AND custody.point_content_signature = delivery.point_content_signature)
  `);
}
