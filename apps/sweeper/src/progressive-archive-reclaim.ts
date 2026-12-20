import { ArchiveAdmissionBusy, assertOrdinaryRegisteredCustody } from "./registered-retention-owner";
import { createHash, randomUUID } from "node:crypto";
import {
  analysisContentHash,
  remoteAssetReferences,
  solverEvidenceArtifacts,
  verifyProgressiveEvidenceCustodyReceipt,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { readRegisteredArchive, registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import {
  withProgressiveReportReadSignal,
  withLargeLocalProgressiveReportReadTimeout,
  withProgressiveReportReadTimeout,
} from "@aerodb/db/progressive-report-reader";
import { and, eq, sql } from "drizzle-orm";
import { configuredControlPlaneToken } from "./config";
import { recordProgressiveWorkerArchiveCustody } from "./progressive-worker-archive-custody";
import {
  ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
  EXTENDED_PROGRESSIVE_REPORT_READ_TIMEOUT_MS,
  LARGE_LOCAL_PROGRESSIVE_REPORT_BYTES,
  LARGE_LOCAL_PROGRESSIVE_REPORT_READ_TIMEOUT_MS,
  progressiveReportReadTimeoutRetryEligible,
} from "./progressive-worker-read-timeout";

type Settings = {
  upstreamBaseUrl: string | null;
  remoteSolverAuthToken: string;
  remoteSolverRegisteredId: string | null;
};
type Claim = {
  executionId: string;
  signature: string;
  token: string;
  attemptCount: number;
  lastError: string | null;
};

export function progressiveArchiveReclaimReadTimeout(
  claim: Pick<Claim, "attemptCount" | "lastError">,
  options: { largeLocalJsonl?: boolean } = {},
) {
  if (!progressiveReportReadTimeoutRetryEligible(
    claim.attemptCount,
    claim.lastError,
  )) return undefined;
  return options.largeLocalJsonl
    ? LARGE_LOCAL_PROGRESSIVE_REPORT_READ_TIMEOUT_MS
    : EXTENDED_PROGRESSIVE_REPORT_READ_TIMEOUT_MS;
}

export function withProgressiveArchiveReclaimReportRead<T>(
  claim: Pick<Claim, "attemptCount" | "lastError">,
  action: () => Promise<T>,
  options: { largeLocalJsonl?: boolean } = {},
) {
  const timeoutMs = progressiveArchiveReclaimReadTimeout(claim, options);
  return timeoutMs === undefined
    ? action()
    : timeoutMs === LARGE_LOCAL_PROGRESSIVE_REPORT_READ_TIMEOUT_MS
      ? withLargeLocalProgressiveReportReadTimeout(action)
      : withProgressiveReportReadTimeout(timeoutMs, action);
}

export async function runArchiveReclaimPass(
  legacy: (limit: number) => Promise<number>,
  progressive: (limit: number) => Promise<number>,
): Promise<number> {
  const results = await Promise.allSettled([
    Promise.resolve().then(() => legacy(4)),
    Promise.resolve().then(() => progressive(4)),
  ]);
  const errors = results.flatMap((result) =>
    result.status === "rejected" ? [result.reason] : [],
  );
  if (errors.length)
    throw new AggregateError(
      errors,
      "Archive reclamation pass failed after draining both queues",
    );
  return results.reduce(
    (total, result) =>
      total + (result.status === "fulfilled" ? result.value : 0),
    0,
  );
}



export async function preflightProgressiveArchive(
  url: string,
  token: string,
  remote: ProgressiveEvidenceCustodyReceipt["remote"],
  signal: AbortSignal,
): Promise<void> {
  const body = await openProgressiveArchive(url, token, remote, signal);
  await verifyArchiveBytes(body, remote);
}

export async function openProgressiveArchive(
  url: string,
  token: string,
  remote: ProgressiveEvidenceCustodyReceipt["remote"],
  signal: AbortSignal,
) {
  const response = await readRegisteredArchive(url, token, signal, "application/zstd");
  const busy = await registeredArchiveAdmissionDelay(response);
  if (busy !== null) {
    await response.body?.cancel();
    throw new ArchiveAdmissionBusy(busy);
  }
  return verifiedArchiveBody(response, remote);
}

export async function verifyProgressiveArchiveResponse(
  response: Response,
  remote: Pick<
    ProgressiveEvidenceCustodyReceipt["remote"],
    "storedSha256" | "storedByteSize" | "generation"
  >,
  archive = true,
): Promise<void> {
  const body = await verifiedArchiveBody(response, remote, archive);
  await verifyArchiveBytes(body, remote);
}

async function verifiedArchiveBody(
  response: Response,
  remote: Pick<
    ProgressiveEvidenceCustodyReceipt["remote"],
    "storedSha256" | "storedByteSize" | "generation"
  >,
  archive = true,
) {
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`Progressive archive readback returned HTTP ${response.status}`);
  }
  if (
    !response.body ||
    (archive &&
      response.headers.get("content-type")?.split(";", 1)[0] !==
        "application/zstd") ||
    Number(response.headers.get("content-length")) !== remote.storedByteSize ||
    response.headers.get("x-content-sha256") !== remote.storedSha256 ||
    response.headers.get("x-gcs-generation") !== remote.generation
  ) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(
      "Progressive archive readback changed its immutable headers",
    );
  }
  return response.body;
}

async function verifyArchiveBytes(body: ReadableStream<Uint8Array>, remote: Pick<ProgressiveEvidenceCustodyReceipt["remote"], "storedSha256" | "storedByteSize">) {
  const hash = createHash("sha256");
  let size = 0;
  for await (const bytes of body as unknown as AsyncIterable<Uint8Array>) {
    size += bytes.length;
    if (size > remote.storedByteSize)
      throw new Error("Progressive archive readback exceeds its signed size");
    hash.update(bytes);
  }
  if (
    size !== remote.storedByteSize ||
    hash.digest("hex") !== remote.storedSha256
  )
    throw new Error(
      "Progressive archive readback failed its complete byte proof",
    );
}

function progressiveArchiveReclaimSeedSql() {
  return sql`
    SELECT custody.sim_job_id,custody.point_content_signature
    FROM progressive_worker_archive_receipts custody
    JOIN progressive_worker_hub_receipts retained USING(sim_job_id,point_content_signature)
    WHERE NOT EXISTS (SELECT 1 FROM progressive_worker_archive_reclaims reclaim
      WHERE reclaim.sim_job_id=custody.sim_job_id AND reclaim.point_content_signature=custody.point_content_signature)
      AND NOT EXISTS (SELECT 1 FROM sync_remote_hub_binding_receipts legacy
        WHERE legacy.result_attempt_id=retained.result_attempt_id)
    ORDER BY custody.received_at,custody.sim_job_id,custody.point_content_signature
    LIMIT 100`;
}

function progressiveArchiveReclaimCandidateSql(lock: boolean) {
  return sql`
    SELECT reclaim.sim_job_id,reclaim.point_content_signature,
      reclaim.last_error AS previous_last_error
    FROM progressive_worker_archive_reclaims reclaim JOIN sim_jobs job ON job.id=reclaim.sim_job_id
    WHERE reclaim.completed_at IS NULL AND reclaim.retry_after<=clock_timestamp()
      AND EXISTS (SELECT 1 FROM sync_api_settings settings WHERE settings.id=1
        AND NOT settings.remote_solver_transfer_paused AND settings.remote_solver_auth_token<>''
        AND settings.upstream_base_url IS NOT NULL AND settings.remote_solver_registered_id IS NOT NULL)
      AND (reclaim.claim_expires_at IS NULL OR reclaim.claim_expires_at<=clock_timestamp())
      AND job.status IN ('done','failed','cancelled') AND job.engine_job_id=job.id::text
      AND job.request_payload ? 'remoteProgressiveExecution'
      AND NOT EXISTS (SELECT 1 FROM progressive_worker_hub_receipts retained
        JOIN sync_remote_hub_binding_receipts legacy ON legacy.result_attempt_id=retained.result_attempt_id
        WHERE retained.sim_job_id=reclaim.sim_job_id AND retained.point_content_signature=reclaim.point_content_signature)
      AND (job.ingest_lease_expires_at IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND EXISTS (SELECT 1 FROM progressive_worker_reports report
        WHERE report.sim_job_id=job.id AND report.stopped_engine_job_id=job.id::text)
      AND NOT EXISTS (SELECT 1 FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=job.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=job.id::text))
    ORDER BY reclaim.retry_after,reclaim.sim_job_id,reclaim.point_content_signature
    LIMIT 1 ${lock ? sql`FOR UPDATE OF reclaim SKIP LOCKED` : sql``}`;
}

async function progressiveArchiveReclaimWriteNeeded(db: DB): Promise<boolean> {
  const [row] = await db.execute(sql`
    WITH seed AS (${progressiveArchiveReclaimSeedSql()}),
    candidate AS (${progressiveArchiveReclaimCandidateSql(false)})
    SELECT EXISTS (SELECT 1 FROM seed) OR EXISTS (SELECT 1 FROM candidate) AS needed`);
  return row?.needed === true;
}

async function claimArchive(db: DB): Promise<Claim | null> {
  // Both writes below acquire a table writer lock even when their SELECT side
  // is empty. Keep the idle maintenance pass read-only; the transaction below
  // rechecks the exact predicates before seeding or claiming.
  if (!(await progressiveArchiveReclaimWriteNeeded(db))) return null;
  return db.transaction(async (transaction) => {
    await transaction.execute(sql`
      INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature)
      ${progressiveArchiveReclaimSeedSql()} ON CONFLICT DO NOTHING`);
    const token = randomUUID();
    const [claimed] = await transaction.execute(sql`
      WITH candidate AS (${progressiveArchiveReclaimCandidateSql(true)})
      UPDATE progressive_worker_archive_reclaims reclaim
        SET claim_token=${token}::uuid,claim_expires_at=clock_timestamp()+interval '30 minutes',
          attempt_count=attempt_count+1,last_error=NULL
        FROM candidate WHERE reclaim.sim_job_id=candidate.sim_job_id AND reclaim.point_content_signature=candidate.point_content_signature
        RETURNING reclaim.sim_job_id,reclaim.point_content_signature,
          reclaim.attempt_count,candidate.previous_last_error AS previous_last_error`);
    return claimed
      ? {
          executionId: String(claimed.sim_job_id),
          signature: String(claimed.point_content_signature),
          token,
          attemptCount: Number(claimed.attempt_count),
          lastError: claimed.previous_last_error == null
            ? null
            : String(claimed.previous_last_error),
        }
      : null;
  });
}

async function reclaimClaim(
  db: DB,
  settings: Settings,
  claim: Claim,
): Promise<number> {
  const abort = new AbortController();
  const signal = AbortSignal.any([
    abort.signal,
    AbortSignal.timeout(20 * 60_000),
  ]);
  let renewal: Promise<void> | null = null;
  const renew = async () => {
    const rows = await db.execute(sql`UPDATE progressive_worker_archive_reclaims
      SET claim_expires_at=clock_timestamp()+interval '30 minutes'
      WHERE sim_job_id=${claim.executionId}::uuid AND point_content_signature=${claim.signature}
        AND claim_token=${claim.token}::uuid AND claim_expires_at>clock_timestamp() AND completed_at IS NULL
        AND EXISTS (SELECT 1 FROM sync_api_settings settings WHERE settings.id=1
          AND settings.remote_solver_auth_token=${settings.remoteSolverAuthToken}
          AND settings.remote_solver_registered_id=${settings.remoteSolverRegisteredId}::uuid
          AND settings.upstream_base_url=${settings.upstreamBaseUrl}) RETURNING sim_job_id`);
    if (rows.length !== 1)
      throw new Error("Progressive archive reclaim lost its exact claim");
  };
  const timer = setInterval(() => {
    if (!renewal)
      renewal = renew()
        .catch((error) => abort.abort(error))
        .finally(() => {
          renewal = null;
        });
  }, 60_000);
  try {
    if (
      !settings.upstreamBaseUrl ||
      !settings.remoteSolverAuthToken ||
      !settings.remoteSolverRegisteredId
    )
      throw new Error(
        "Progressive archive reclaim requires its registered hub",
      );
    const [stored] =
      await db.execute(sql`SELECT custody.receipt,custody.brokered_upload_id,retained.result_attempt_id
      FROM progressive_worker_archive_receipts custody JOIN progressive_worker_hub_receipts retained USING(sim_job_id,point_content_signature)
      WHERE custody.sim_job_id=${claim.executionId}::uuid AND custody.point_content_signature=${claim.signature}`);
    const signed = stored?.receipt as
      | { receipt?: ProgressiveEvidenceCustodyReceipt; receiptHmac?: string }
      | undefined;
    const supplied = signed?.receipt;
    if (!supplied?.source || !supplied.remote)
      throw new Error("Progressive archive reclaim has no custody receipt");
    const receipt = verifyProgressiveEvidenceCustodyReceipt(
      signed,
      settings.remoteSolverAuthToken,
      supplied,
    );
    if (
      receipt.source.engineJobId !== claim.executionId ||
      receipt.source.progressiveEvidence.pointContentSignature !==
        claim.signature ||
      receipt.source.remoteResultAttemptId !== stored.result_attempt_id ||
      receipt.brokeredUploadId !== stored.brokered_upload_id ||
      receipt.source.solverId !== settings.remoteSolverRegisteredId ||
      !receipt.source.engineCaseSlug
    )
      throw new Error("Progressive archive reclaim changed source ownership");
    // A point can recur in many acknowledged reports. Only the exact report
    // recordProgressiveWorkerArchiveCustody will read can earn the longer clock.
    const evidence = receipt.source.progressiveEvidence;
    const largeLocalJsonl = claim.attemptCount >= 2 &&
      claim.lastError === ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT &&
      Number.isSafeInteger(evidence.sequence) && evidence.sequence > 0 &&
      /^[a-f0-9]{64}$/.test(evidence.reportContentSignature) &&
      (await db.execute(sql`
        SELECT bundle.id
        FROM progressive_worker_hub_receipts retained
        JOIN progressive_worker_evidence_attempts association
          ON association.sim_job_id=retained.sim_job_id
          AND association.sequence=retained.sequence
          AND association.result_attempt_id=retained.result_attempt_id
          AND association.point_content_signature=retained.point_content_signature
        JOIN progressive_worker_reports report
          ON report.sim_job_id=association.sim_job_id AND report.sequence=association.sequence
          AND report.content_signature=${evidence.reportContentSignature}
        JOIN public.progressive_report_archive_bundles bundle
          ON bundle.id=report.archive_bundle_id AND bundle.source_kind='worker'
          AND bundle.sim_job_id=report.sim_job_id
          AND report.sequence BETWEEN bundle.first_sequence AND bundle.last_sequence
        JOIN public.progressive_report_archive_members member
          ON member.bundle_id=bundle.id AND member.source_kind='worker'
          AND member.member_kind='report' AND member.sim_job_id=report.sim_job_id
          AND member.sequence=report.sequence AND member.content_signature=report.content_signature
        WHERE retained.sim_job_id=${claim.executionId}::uuid
          AND retained.point_content_signature=${claim.signature}
          AND retained.result_attempt_id=${receipt.source.remoteResultAttemptId}::uuid
          AND retained.sequence=${evidence.sequence}
          AND report.acknowledged_at IS NOT NULL AND report.archived_at IS NOT NULL
          AND bundle.verified_at IS NOT NULL AND bundle.archive_format='jsonl'
          AND bundle.object_key LIKE ${`%/worker/${claim.executionId}/`} || bundle.stored_sha256 || '.jsonl.gz'
          AND bundle.object_key NOT LIKE '%/remote/%'
          AND member.report_byte_size >= ${LARGE_LOCAL_PROGRESSIVE_REPORT_BYTES}
      `)).length === 1;
    await withProgressiveReportReadSignal(signal, () =>
      withProgressiveArchiveReclaimReportRead(claim, () =>
        recordProgressiveWorkerArchiveCustody(db, signed, receipt, { signal }),
        { largeLocalJsonl },
      ),
    );
    const bundles = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            receipt.source.remoteResultAttemptId,
          ),
          eq(solverEvidenceArtifacts.kind, "engine_bundle"),
        ),
      );
    if (bundles.length !== 1)
      throw new Error("Progressive archive reclaim requires one exact bundle");
    const bundle = bundles[0]!;
    const metadata = bundle.metadata;
    const remote = receipt.remote;
    const evidenceBase = metadata.evidenceBase;
    if (
      bundle.resultId !== receipt.source.remoteResultId ||
      bundle.engineJobId !== claim.executionId ||
      bundle.engineCaseSlug !== receipt.source.engineCaseSlug ||
      bundle.sha256 !== remote.storedSha256 ||
      bundle.byteSize !== remote.storedByteSize ||
      bundle.mimeType !== "application/zstd" ||
      metadata.uncompressedTarSha256 !== remote.tarSha256 ||
      Number(metadata.uncompressedTarByteSize) !== remote.tarByteSize ||
      Number(metadata.zstdLevel) !== remote.zstdLevel ||
      Number(metadata.bundledFileCount) !== remote.bundledFileCount ||
      typeof evidenceBase !== "string" ||
      evidenceBase.includes("\\") ||
      evidenceBase
        .split("/")
        .some((part) => !part || part === "." || part === "..")
    )
      throw new Error(
        "Progressive archive reclaim differs from the local bundle",
      );
    const hubBaseUrl = canonicalRemoteHubBaseUrl(settings.upstreamBaseUrl);
    const downloadUrl = new URL(
      `/api/sync/v1/evidence-uploads/${receipt.brokeredUploadId}/download`,
      hubBaseUrl,
    ).toString();
    const reference = {
      localKind: "evidence_artifact",
      localRowId: bundle.id,
      localStorageKey: bundle.storageKey,
      resultId: bundle.resultId,
      resultAttemptId: bundle.resultAttemptId,
      sourceInstanceId: null,
      sourceInstanceName: "authoritative remote solver hub",
      remoteResultId: receipt.canonical.resultId,
      remoteArtifactId: receipt.canonical.artifactId,
      remoteDownloadUrl: downloadUrl,
      remoteRenderUrl: null,
      sha256: remote.storedSha256,
      byteSize: remote.storedByteSize,
      mimeType: "application/zstd",
      availability: "remote_only" as const,
      cachedStorageKey: null,
      metadata: {
        source: "remote-solver-hub",
        authMode: "remote_solver_token",
        hubBaseUrl,
        registeredSolverId: settings.remoteSolverRegisteredId,
        brokeredUploadId: receipt.brokeredUploadId,
        bucket: remote.bucket,
        objectKey: remote.objectKey,
        generation: remote.generation,
        crc32c: remote.crc32c,
      },
    };
    await db.transaction(async (transaction) => {
      await transaction
        .insert(remoteAssetReferences)
        .values(reference)
        .onConflictDoNothing();
      const [existing] = await transaction
        .select()
        .from(remoteAssetReferences)
        .where(eq(remoteAssetReferences.localStorageKey, bundle.storageKey));
      const actual =
        existing &&
        Object.fromEntries(
          Object.keys(reference).map((key) => [
            key,
            existing[key as keyof typeof existing],
          ]),
        );
      if (
        !actual ||
        analysisContentHash(actual) !== analysisContentHash(reference)
      )
        throw new Error(
          "Progressive archive reclaim conflicts with a stored remote reference",
        );
    });
    const ordinaryAssignment = await assertOrdinaryRegisteredCustody(db, claim.executionId, signal);
    await preflightProgressiveArchive(
      downloadUrl,
      settings.remoteSolverAuthToken,
      remote,
      signal,
    );
    if (await assertOrdinaryRegisteredCustody(db, claim.executionId, signal) !== ordinaryAssignment)
      throw Error("Registered point-reclaim assignment changed during archive read");
    await renew();
    signal.throwIfAborted();
    const token = configuredControlPlaneToken();
    if (!token)
      throw new Error(
        "Progressive archive reclaim requires engine authorization",
      );
    const response = await fetch(
      `${(process.env.ENGINE_URL ?? "http://localhost:8000").replace(/\/+$/, "")}/internal/evidence-uploads/reclaim`,
      {
        method: "POST",
        redirect: "error",
        signal,
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          jobId: claim.executionId,
          caseSlug: receipt.source.engineCaseSlug,
          evidenceBase,
          receipt,
          receiptHmac: signed!.receiptHmac,
        }),
      },
    );
    const result = (await response.json().catch(() => null)) as {
      state?: string;
      evidence_base?: string;
      verification?: string;
      bytes_freed?: number;
    } | null;
    if (
      !response.ok ||
      !result ||
      result.evidence_base !== evidenceBase ||
      result.verification !==
        "hub-signed-progressive-custody+local-archive+intent" ||
      !["complete", "no_local_bytes"].includes(String(result.state)) ||
      !Number.isSafeInteger(result.bytes_freed) ||
      result.bytes_freed! < 0
    )
      throw new Error(
        `Progressive archive engine reclaim failed (${response.status})`,
      );
    signal.throwIfAborted();
    const settled =
      await db.execute(sql`UPDATE progressive_worker_archive_reclaims
      SET completed_at=clock_timestamp(),reclaimed_bytes=${result.bytes_freed!},claim_token=NULL,claim_expires_at=NULL,last_error=NULL
      WHERE sim_job_id=${claim.executionId}::uuid AND point_content_signature=${claim.signature} AND claim_token=${claim.token}::uuid
        AND claim_expires_at>clock_timestamp() AND completed_at IS NULL RETURNING sim_job_id`);
    if (settled.length !== 1)
      throw new Error("Progressive archive reclaim settlement lost its claim");
    return 1;
  } catch (error) {
    await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET claim_token=NULL,claim_expires_at=NULL,
      retry_after=clock_timestamp()+make_interval(secs=>${error instanceof ArchiveAdmissionBusy
        ? sql`${Math.max(30, error.retryAfterMs / 1000)}::double precision`
        : sql`least(21600,30*power(2,least(attempt_count,9)))::double precision`}),
      last_error=${String(error instanceof Error ? error.message : error).slice(0, 700)}
      WHERE sim_job_id=${claim.executionId}::uuid AND point_content_signature=${claim.signature}
        AND claim_token=${claim.token}::uuid AND completed_at IS NULL`);
    return 0;
  } finally {
    clearInterval(timer);
    await renewal;
  }
}

function completedProgressiveArchiveReclaimsSql(lock: boolean) {
  return sql`
    SELECT reclaim.sim_job_id,reclaim.point_content_signature,canonical.reclaimed_at
    FROM progressive_worker_archive_reclaims reclaim
    JOIN progressive_worker_hub_receipts retained USING(sim_job_id,point_content_signature)
    JOIN progressive_worker_archive_receipts custody USING(sim_job_id,point_content_signature)
    JOIN result_attempts attempt ON attempt.id=retained.result_attempt_id
      AND attempt.sim_job_id=reclaim.sim_job_id AND attempt.engine_job_id=reclaim.sim_job_id::text
    JOIN sync_remote_hub_binding_receipts canonical ON canonical.result_attempt_id=attempt.id
      AND canonical.result_id=attempt.result_id AND canonical.sim_job_id=reclaim.sim_job_id
      AND canonical.brokered_upload_id=custody.brokered_upload_id
    WHERE reclaim.completed_at IS NULL
      AND (reclaim.claim_token IS NULL OR reclaim.claim_expires_at<=clock_timestamp())
      AND canonical.reclaim_state='reclaimed' AND canonical.reclaimed_at IS NOT NULL
      AND canonical.reclaimed_bytes>=0
      AND canonical.promise_id::text=custody.receipt#>>'{receipt,source,promiseId}'
      AND canonical.receipt->>'engineJobId'=reclaim.sim_job_id::text
      AND canonical.receipt->'remote'=custody.receipt#>'{receipt,remote}'
    ORDER BY canonical.reclaimed_at,reclaim.sim_job_id,reclaim.point_content_signature
    LIMIT 128 ${lock ? sql`FOR UPDATE OF reclaim SKIP LOCKED` : sql``}`;
}

export async function reconcileCompletedProgressiveArchiveReclaims(
  db: DB,
): Promise<number> {
  const [admission] = await db.execute(sql`
    WITH completed AS (${completedProgressiveArchiveReclaimsSql(false)})
    SELECT EXISTS (SELECT 1 FROM completed) AS needed`);
  if (admission?.needed !== true) return 0;
  const rows = await db.execute(sql`
    WITH completed AS (${completedProgressiveArchiveReclaimsSql(true)})
    UPDATE progressive_worker_archive_reclaims reclaim SET completed_at=completed.reclaimed_at,
      reclaimed_bytes=0,claim_token=NULL,claim_expires_at=NULL,last_error=NULL
    FROM completed WHERE reclaim.sim_job_id=completed.sim_job_id
      AND reclaim.point_content_signature=completed.point_content_signature RETURNING reclaim.sim_job_id
  `);
  return rows.length;
}

export async function reclaimProgressiveArchives(
  db: DB,
  settings: Settings,
  limit = 8,
): Promise<number> {
  const alreadyReclaimed =
    await reconcileCompletedProgressiveArchiveReclaims(db);
  const claims: Claim[] = [];
  for (
    let index = 0;
    index < Math.min(8, Math.max(0, Math.trunc(limit)));
    index += 1
  ) {
    const claim = await claimArchive(db);
    if (!claim) break;
    claims.push(claim);
  }
  const results = await Promise.all(
    claims.map((claim) => reclaimClaim(db, settings, claim)),
  );
  return results.reduce((total, count) => total + count, alreadyReclaimed);
}
