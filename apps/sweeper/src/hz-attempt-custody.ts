import { canonicalSubtreeCandidateSql } from "@aerodb/db/result-history-subtrees";
import { readAttemptEventDependencies, readAttemptWorkerReplayScope } from "@aerodb/db/attempt-evidence-proof-reader";
import { exactId } from "./hz-attempt-wire";
export { exactId, ZERO_ID, packedBytes } from "./hz-attempt-wire";
import { limitSettledReportCandidates } from "./hz-settled-report-bounds";
import { HistoryOperationError } from "@aerodb/core/point-history-protocol";
import type { ConfirmTrace } from "./hz-attempt-confirmation";
import {
  checkHzTransferFence,
  withActiveHzTransfer,
  type HzWorkerOwner,
} from "./hz-attempt-transfer-fence";
import { ProgressiveWorkerReplayNeedsFinalReport, ProgressiveWorkerTransferPaused } from "./progressive-worker-outbox-replay";
import { readSettledWorkerPoint, settledWorkerScope, type HzSignedPointScope } from "./hz-settled-attempt-receipt";
import { replayProgressiveWorkerOutbox } from "./progressive-worker-outbox-replay";
import {
  loadAttemptSourcePins,
  prepareAttemptSources,
} from "@aerodb/db/attempt-receipt-source";
import {
  preparePublicationHistories,
  publicationHistoryJoin,
  publicationHistoryPayload,
} from "./attempt-publication-history";
import {
  createAttemptServerDependencyVerifier,
  storedJobDecisionSha256,
} from "@aerodb/db/attempt-evidence-dependency-verifier";
import { sql } from "drizzle-orm";
import type { DB } from "@aerodb/db/client";
import {
  findAttemptEvidenceArchive,
  getAttemptEvidenceArchive,
  registerAttemptEvidenceArchive,
  type AttemptEvidenceArchiveIdentity,
} from "@aerodb/db/attempt-evidence-catalog";
import {
  loadSettledAttemptEvidenceCopy,
  prepareAttemptEvidenceCopy,
} from "@aerodb/db/attempt-evidence-storage";
import {
  confirmAttemptEvidenceReadback,
  getAttemptEvidenceStorage,
  prepareAttemptEvidenceProjection,
  restoreAttemptEvidence,
  shortenAttemptEvidence,
  type AttemptEvidenceAppReadback,
  type AttemptEvidenceFreshVerification,
} from "@aerodb/db/attempt-evidence-projection";
import { readAttemptEvidenceText } from "@aerodb/db/attempt-evidence-reader";
import { readHzAttemptFromWorkerReport } from "./hz-attempt-report-reader";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import {
  readHzAttemptWorkingCopy,
  retainHzAttemptVolume,
} from "./hz-attempt-volume";
import { writeAttemptEvidenceCopy } from "./attempt-evidence-archive";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { readAttemptEvidenceCopy } from "./attempt-evidence-archive";
import { Readable } from "node:stream";
import { reportTextIdentity } from "@aerodb/db/progressive-report-archive";

export function sameArchive(
  a: AttemptEvidenceArchiveIdentity,
  b: AttemptEvidenceArchiveIdentity,
) {
  for (const k of [
    "sourceInstance",
    "attemptId",
    "resultId",
    "simJobId",
    "sourceSha256",
    "sourceByteSize",
    "storedSha256",
    "storedByteSize",
    "envelopeSha256",
    "envelopeByteSize",
    "crc32c",
    "generation",
    "objectKey",
    "bucket",
  ] as const)
    if (a[k] !== b[k]) throw Error("Registered HZ envelope identity differs");
}
export async function attemptPage(
  db: DB,
  after: string,
  high: string,
  limit: number,
  retained = false,
  settled = false,
  canonicalFields = false,
) {
  if (!Number.isInteger(limit) || limit < 1 || limit > 64)
    throw Error("Invalid page size");
  // Merge at most one page from each existing owner index. Include native
  // catalog keys even when the worker delivery failed before a point receipt.
  // The full native limiter still checks the chosen archive and signed source.
  const extra = settled ? sql`UNION (SELECT g.result_attempt_id AS id FROM attempt_evidence_archives g
    WHERE g.result_attempt_id>${exactId(after)}::uuid AND g.result_attempt_id<=${exactId(high)}::uuid
      AND (${canonicalFields} OR (SELECT to_jsonb(p)->>'tiny_histories_enabled'='true' FROM attempt_evidence_storage_policy p WHERE p.id=1))
    GROUP BY g.result_attempt_id ORDER BY g.result_attempt_id LIMIT ${limit})` : sql``;
  const rows = await db.execute(sql`WITH receipt_keys AS MATERIALIZED (
  SELECT DISTINCT a.id FROM progressive_worker_hub_receipts h JOIN result_attempts a ON a.id=h.result_attempt_id WHERE h.result_attempt_id>${exactId(after)}::uuid AND h.result_attempt_id<=${exactId(high)}::uuid
   AND ${retained ? sql`a.status IN ('done','failed') AND h.receipt->>'kind'='retained-progressive-attempt'` : sql`a.status='done' AND a.regime='rans'`} AND h.receipt->'storageOnly' IN ('true'::jsonb,${retained ? sql`'false'::jsonb` : sql`'true'::jsonb`})
  ORDER BY a.id LIMIT ${limit}), keys AS MATERIALIZED (SELECT id FROM receipt_keys ${extra} ORDER BY id LIMIT ${limit})
 SELECT k.id::text AS id,a.evidence_archive_id::text AS archive, e.app_readback_at IS NULL AND a.evidence_archive_id IS NOT NULL AS pending,
 ${canonicalSubtreeCandidateSql(sql`a`,canonicalFields)} AS canonical_fields,
 CASE WHEN a.evidence_archive_id IS NULL THEN ${workerAttemptLimiter(sql`k.id`, retained, settled)} END AS limiter,
 pg_column_size(a.evidence_payload) AS stored,CASE WHEN a.evidence_archive_id IS NULL AND pg_column_size(a.evidence_payload)<=${settled ? 8388608 : 262144} THEN octet_length(a.evidence_payload::text)-octet_length(attempt_evidence_compact(a.evidence_payload)::text) END AS logical
 FROM keys k JOIN result_attempts a ON a.id=k.id LEFT JOIN attempt_evidence_storage_events e ON e.id=a.evidence_storage_event_id ORDER BY k.id`);
  return settled ? limitSettledReportCandidates(db, rows) : rows;
}
export function workerAttemptLimiter(id: ReturnType<typeof sql>, retained: boolean, settled: boolean) {
  if (settled) return sql`attempt_evidence_hz_supported_limiter(${id})`;
  return retained ? sql`attempt_evidence_hz_retained_limiter(${id})` : sql`attempt_evidence_hz_limiter(${id})`;
}
/** The only worker mode enabled by this operator is the separately gated 0212 cohort. */
export async function enableHzCustody(db: DB, retained = false, settled = false) {
  const changed =
    await db.execute(sql`UPDATE attempt_evidence_storage_policy p SET hz_worker_only=true,shortening_enabled=true,consumer_contract_version=1
   WHERE id=1 AND NOT shortening_enabled AND NOT stopped_progressive_enabled AND progressive_source_scope='legacy'
   AND EXISTS(SELECT FROM sync_api_settings s WHERE s.id=1 AND s.remote_solver_registered_id IS NOT NULL AND s.upstream_base_url IS NOT NULL)
   RETURNING id`);
  if (!changed.length) {
    const [cfg] = await db.execute(
      sql`SELECT shortening_enabled AND hz_worker_only AND NOT stopped_progressive_enabled AND progressive_source_scope='legacy' AS ready FROM attempt_evidence_storage_policy WHERE id=1`,
    );
    if (cfg?.ready !== true)
      throw Error("A different attempt policy is active");
  }
  if (retained) {
    const [ready] =
      await db.execute(sql`UPDATE attempt_evidence_storage_policy SET hz_retained_enabled=true WHERE id=1 AND NOT hz_retained_enabled AND hz_worker_only AND shortening_enabled AND consumer_contract_version=1
      AND progressive_source_scope='legacy' AND EXISTS(SELECT FROM sync_api_settings WHERE id=1 AND remote_solver_enabled AND remote_solver_registered_id IS NOT NULL) RETURNING id`);
    if (!ready) {
      const [enabled] =
        await db.execute(sql`SELECT hz_retained_enabled AND hz_worker_only AND shortening_enabled AND consumer_contract_version=1 AND progressive_source_scope='legacy' AS ready
        FROM attempt_evidence_storage_policy WHERE id=1`);
      if (enabled?.ready !== true)
        throw Error("Worker retained-source policy unavailable");
    }
  }
  if (settled) {
    const [policy] = await db.execute(sql`UPDATE attempt_evidence_storage_policy SET hz_settled_receipts_enabled=true
      WHERE id=1 AND hz_retained_enabled AND NOT hz_settled_receipts_enabled RETURNING id`);
    if (!policy) {
      const [enabled] = await db.execute(sql`SELECT hz_settled_receipts_enabled AS ready FROM attempt_evidence_storage_policy WHERE id=1`);
      if (enabled?.ready !== true) throw Error("Worker settled-receipt policy unavailable");
    }
  }
}
export async function prepareHzEnvelope(db: DB, id: string, retained = false, settled = false) {
  const [pointer] = await db.execute(
    sql`SELECT evidence_archive_id AS archive,evidence_storage_event_id AS event FROM result_attempts WHERE id=${id}::uuid`,
  );
  if (!pointer) throw Error("Missing attempt");
  if (pointer.archive)
    return {
      archive: await getAttemptEvidenceArchive(db, String(pointer.archive)),
      cold: true,
      eventId: String(pointer.event),
    };
  const [condition] = await db.execute(
    sql`SELECT ${workerAttemptLimiter(sql`${id}::uuid`, retained, settled)} AS reason`,
  );
  if (condition?.reason !== null)
    return { limited: String(condition?.reason ?? "missing") };
  if (settled) {
    const scope = await settledWorkerScope(db, id);
    if (scope) {
      const { archive } = await readSettledWorkerPoint(db, scope, AbortSignal.timeout(30_000));
      return { archive, cold: false };
    }
  }
  const source = await loadSettledAttemptEvidenceCopy(db, id);
  const { payloadText, witness } = await readHzAttemptFromWorkerReport(
    db,
    id,
    AbortSignal.timeout(30000),
  );
  if (source.payloadText !== payloadText)
    throw Error("Worker report source differs");
  const existing = await findAttemptEvidenceArchive(
    db,
    witness.instance,
    source,
    witness.sha256,
  );
  if (existing) return { archive: existing, cold: false };
  return {
    instance: witness.instance,
    solver: witness.solver,
    ...(await packHzAttemptSource(source)),
    cold: false,
  };
}

/** The same native 0207 document is used by archive-only and shortening. */
export async function packHzAttemptSource(
  source: Awaited<ReturnType<typeof loadSettledAttemptEvidenceCopy>>,
) {
  const dir = await mkdtemp(join(tmpdir(), "hz-attempt-"));
  try {
    const path = join(dir, "original.gz"),
      proof = await writeAttemptEvidenceCopy(path, source);
    return { proof, packed: (await readFile(path)).toString("base64") };
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
export async function stageHzEnvelope(
  db: DB,
  identity: AttemptEvidenceArchiveIdentity,
  bytes: Buffer,
  expected?: HzWorkerOwner,
  enable?: { retained: boolean; settled?: boolean },
) {
  const original = await retainHzAttemptVolume(db, identity, bytes);
  const stored = await getAttemptEvidenceStorage(db, identity.attemptId);
  if (!stored) throw Error("Missing source");
  if (stored.state === "archived") {
    sameArchive(stored.archive, identity);
    return stored.archive;
  }
  if (stored.inlinePayloadText !== original.payloadText)
    throw Error("Fresh GCS generation differs from HZ SQL");
  const plan = prepareAttemptEvidenceCopy(original);
  return withActiveHzTransfer(db, expected, async (tx) => {
    const result = await registerAttemptEvidenceArchive(tx, identity, plan);
    sameArchive(result.archive, identity);
    if (enable) await enableHzCustody(tx, enable.retained, enable.settled);
    return result.archive;
  });
}
export async function hzScience(db: DB, id: string, archiveId: string) {
  const archive = await getAttemptEvidenceArchive(db, archiveId);
  const { payloadText } = await readHzAttemptWorkingCopy(archive);
  const verify = createAttemptServerDependencyVerifier(
    db,
    sweeperAttemptArchiveReader(),
    async (attempt, original) => {
      const [bound] = await db.execute(
        sql`SELECT attempt_evidence_hz_scope(${attempt}::uuid) AS scope`,
      );
      if (!bound?.scope) throw Error("Worker custody scope changed");
      const scope = bound.scope as Record<string, unknown>;
      const replay = scope.contract === "settled-receipt-v3" || scope.contract === "closed-undelivered-v1"
        ? await readSettledWorkerPoint(db, bound.scope as HzSignedPointScope, AbortSignal.timeout(30_000))
        : await readHzAttemptFromWorkerReport(db, attempt, AbortSignal.timeout(30_000));
      if (replay.payloadText !== original)
        throw Error("Signed worker report differs from original");
      return scope;
    },
  );
  return verify({
    attemptId: id,
    archive,
    originalPayloadText: payloadText,
    preview: await prepareAttemptEvidenceProjection(db, id, archive.id),
  });
}
export async function commitHzAttempt(
  db: DB,
  id: string,
  archiveId: string,
  proof: AttemptEvidenceFreshVerification,
) {
  return shortenAttemptEvidence(db, id, archiveId, proof);
}

/** This is a retry witness, never permission to shorten. The native writer must
 * accept a new complete proof after the live owner releases the original. */
export async function settledOwnerRetry(
  db: DB,
  id: string,
  archiveId: string,
  proof: AttemptEvidenceFreshVerification,
  requireFreshProof = true,
) {
  return settledOwnerWitness(db, id, archiveId, proof, requireFreshProof);
}

/** Reuse the pre-commit identity checks for a suspended 0224 readback.
 * The pending branch runs only under the confirmation transaction's locks.
 * It proves contention, never reconstructs an eligible scope for a write. */
async function settledOwnerWitness(
  db: DB,
  id: string,
  archiveId: string,
  proof: AttemptEvidenceFreshVerification,
  requireFreshProof: boolean,
  pending?: { eventId: string; compact: string },
) {
  const dependencies = proof?.dependencies as Record<string, any> | undefined;
  const scope = dependencies?.workerScope;
  if (dependencies?.contractVersion !== 1 || dependencies.verifier !== "server-consumers/hz-settled-receipt-v3" ||
      scope?.contract !== "settled-receipt-v3" || scope.attempt !== id || scope.archive !== archiveId ||
      typeof scope.storageOnly !== "boolean" || !/^[a-f0-9]{64}$/.test(dependencies.applicationSha256 ?? "") ||
      proof.direct?.attemptId !== id || proof.direct.archiveId !== archiveId ||
      dependencies.attemptId !== id || dependencies.archiveId !== archiveId ||
      dependencies.sourceSha256 !== proof.direct.sourceSha256 ||
      ["classificationEquivalent", "equalityEquivalent", "scientificEquivalent", "readDependenciesSatisfied"]
        .some(key => dependencies[key] !== true) ||
      proof.app?.source !== "worker-volume" || proof.app.forceArchive !== true ||
      proof.app.attemptId !== id || proof.app.archiveId !== archiveId ||
      proof.app.sourceSha256 !== proof.direct.sourceSha256 || proof.app.sourceByteSize !== proof.direct.sourceByteSize)
    return null;
  if (requireFreshProof) {
    const now = Date.now();
    if ([proof.direct.verifiedAt,proof.app.verifiedAt].some(value => {
      const age = now - new Date(value).getTime();
      return !Number.isFinite(age) || age < -5000 || age > 120000;
    })) return null;
  }
  const rows = await db.execute(sql`SELECT
    j.ingest_lease_token IS NOT NULL AND j.ingest_lease_expires_at>statement_timestamp() AS ingest,
    EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id
      AND c.claim_expires_at>statement_timestamp()) AS delivery
    FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.result_attempt_id=a.id
      AND ar.id=${archiveId}::uuid AND ar.result_id=a.result_id AND ar.sim_job_id=a.sim_job_id
    JOIN attempt_evidence_storage_policy policy ON policy.id=1 AND policy.hz_settled_receipts_enabled
      AND policy.hz_worker_only AND policy.shortening_enabled AND policy.consumer_contract_version=1
      AND (policy.canary_attempt_id IS NULL OR policy.canary_attempt_id=a.id)
      AND ar.history_byte_size>=policy.min_logical_bytes
      AND ar.source_byte_size-octet_length(attempt_evidence_compact(a.evidence_payload)::text)>=policy.min_logical_bytes
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.id=${scope.job}::uuid
    JOIN results r ON r.id=a.result_id AND r.id=${scope.result}::uuid
      AND r.airfoil_id=a.airfoil_id AND r.bc_id=a.bc_id AND r.aoa_deg=a.aoa_deg
      AND r.simulation_preset_revision_id=a.simulation_preset_revision_id
    JOIN sync_api_settings cfg ON cfg.id=1 AND cfg.remote_solver_enabled
      AND cfg.instance_id::text=${scope.instance} AND ar.source_instance=cfg.instance_id::text
      AND cfg.upstream_base_url=j.request_payload->>'upstreamBaseUrl'
    JOIN registered_remote_solvers worker ON worker.id=cfg.remote_solver_registered_id
      AND worker.id=${scope.solver}::uuid AND worker.instance_id=cfg.instance_id::text AND worker.revoked_at IS NULL
    JOIN sync_sweep_promises p ON p.id=${scope.promise}::uuid AND p.id::text=j.request_payload->>'syncPromiseId'
      AND p.registered_solver_id=worker.id AND p.source_base_url=cfg.upstream_base_url
      AND p.airfoil_id=a.airfoil_id AND p.simulation_preset_revision_id=a.simulation_preset_revision_id
      AND p.status IN ('expired','cancelled','fulfilled')
    JOIN progressive_worker_submission_intents intent ON intent.sim_job_id=j.id
      AND intent.assignment_signature=${scope.assignment}
      AND intent.authorization @> jsonb_build_object('kind','authorized','executionId',j.id,'contentSignature',intent.assignment_signature)
    JOIN progressive_worker_hub_receipts h ON h.result_attempt_id=a.id AND h.sim_job_id=j.id
      AND h.sequence=${scope.sequence} AND h.point_content_signature=${scope.point}
      AND h.receipt->>'resultId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND h.receipt->>'resultAttemptId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND h.receipt @> jsonb_build_object('version',1,'kind','retained-progressive-attempt',
        'remoteResultAttemptId',a.id,'remoteResultId',r.id,'executionId',j.id,'sequence',h.sequence,
        'pointContentSignature',h.point_content_signature,'resultId',${scope.hubResult}::text,
        'resultAttemptId',${scope.hubAttempt}::text,'storageOnly',${scope.storageOnly}::boolean)
    JOIN progressive_worker_evidence_attempts ea ON ea.sim_job_id=j.id AND ea.result_attempt_id=a.id
      AND ea.sequence=h.sequence AND ea.point_content_signature=h.point_content_signature
    JOIN progressive_worker_evidence_receipts er ON er.sim_job_id=j.id AND er.sequence=ea.sequence
    JOIN progressive_worker_reports w ON w.sim_job_id=j.id AND w.sequence=ea.sequence
      AND w.content_signature=er.content_signature AND w.content_signature=${scope.report}
      AND w.assignment_signature=intent.assignment_signature AND w.acknowledged_at IS NOT NULL
    JOIN LATERAL (SELECT z.sequence,z.content_signature,z.assignment_signature,z.acknowledged_at,z.stopped_engine_job_id
      FROM progressive_worker_reports z WHERE z.sim_job_id=j.id ORDER BY z.sequence DESC LIMIT 1) head
      ON head.sequence=${scope.stopSequence} AND head.content_signature=${scope.stopReport}
      AND head.assignment_signature=w.assignment_signature AND head.acknowledged_at IS NOT NULL AND head.stopped_engine_job_id=j.id::text
    WHERE a.id=${id}::uuid AND ${pending ? sql`a.evidence_archive_id=ar.id
      AND a.evidence_storage_event_id=${pending.eventId}::uuid
      AND a.evidence_payload::text=${pending.compact}
      AND ar.source_byte_size BETWEEN 1 AND 8388608
      AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts sibling
        WHERE sibling.sim_job_id=j.id AND sibling.result_attempt_id=a.id
          AND sibling.point_content_signature<>h.point_content_signature)
      AND jsonb_build_object('contract','settled-receipt-v3','instance',cfg.instance_id,
        'solver',worker.id,'promise',p.id,'job',j.id,'attempt',a.id,'result',r.id,
        'hubAttempt',h.receipt->>'resultAttemptId','hubResult',h.receipt->>'resultId','storageOnly',h.receipt->'storageOnly',
        'assignment',intent.assignment_signature,'sequence',w.sequence,'report',w.content_signature,
        'point',h.point_content_signature,'stopSequence',head.sequence,'stopReport',head.content_signature,
        'archive',ar.id,'selectionSha256',attempt_evidence_hz_selection_sha256(a.id))=${JSON.stringify(scope)}::jsonb
      AND (
        (j.status='ingesting' AND j.ingest_lease_token IS NOT NULL
         AND isfinite(j.ingest_lease_claimed_at) AND j.ingest_lease_claimed_at<=statement_timestamp()
         AND isfinite(j.ingest_lease_expires_at) AND j.ingest_lease_expires_at>statement_timestamp()
         AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id))
        OR
        (j.status IN ('done','failed','cancelled') AND j.ingest_lease_token IS NULL
         AND j.ingest_lease_previous_status IS NULL AND j.ingest_lease_claimed_at IS NULL AND j.ingest_lease_expires_at IS NULL
         AND (SELECT count(*) FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id)=1
         AND EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id
           AND c.result_attempt_id=a.id AND c.sequence=h.sequence AND c.point_content_signature=h.point_content_signature
           AND c.claim_token IS NOT NULL AND isfinite(c.claim_expires_at) AND c.claim_expires_at>statement_timestamp()
           FOR SHARE NOWAIT))
      )` : sql`a.evidence_archive_id IS NULL
      AND ar.source_byte_size BETWEEN 262145 AND 8388608
      AND ar.source_byte_size=octet_length(a.evidence_payload::text)
      AND ar.source_sha256=encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex')
      AND attempt_evidence_hz_supported_limiter(a.id,ar.id)='worker-shortening-source-byte-limit'`}
      AND ((a.status='done' AND a.source='solved') OR (a.status='failed' AND a.source='queued'))
      AND j.engine_job_id=j.id::text AND a.engine_job_id=j.engine_job_id
      AND j.airfoil_id=a.airfoil_id AND j.simulation_preset_revision_id=a.simulation_preset_revision_id AND j.bc_ids ? a.bc_id::text
      AND j.engine_state IN ('completed','failed','cancelled') AND j."ingestedAt" IS NOT NULL
      AND (j.status IN ('done','failed','cancelled') OR (j.status='ingesting' AND j.ingest_lease_previous_status IN ('done','failed','cancelled')))
      AND j.request_payload->>'remoteSolver'='true'
      AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=intent.assignment_signature
      AND j.request_payload#>>'{remoteProgressiveExecution,scope,executionId}'=j.id::text
      AND j.request_payload#>>'{remoteProgressiveExecution,promiseId}'=p.id::text
      AND j.request_payload#>>'{remoteProgressiveExecution,solverId}'=worker.id::text
      AND j.request_payload->'engineRequest'=j.request_payload#>'{remoteProgressiveExecution,request}'
      AND ar.stored_byte_size BETWEEN 1 AND 1048576
      AND ar.source_sha256=${proof.direct.sourceSha256} AND ar.source_byte_size=${proof.direct.sourceByteSize}
      AND ar.generation=${proof.direct.generation} AND ar.stored_sha256=${proof.direct.storedSha256}
      AND ar.stored_byte_size=${proof.direct.storedByteSize} AND ar.bucket=${proof.direct.bucket}
      AND ar.object_key=${proof.direct.objectKey} AND ar.crc32c=${proof.direct.crc32c}
      AND ar.object_key=concat('attempt-evidence/v1/',ar.source_instance,'/',a.id,'/',ar.source_sha256,'/',ar.stored_sha256,'.json.gz')
      AND attempt_evidence_hz_selection_sha256(a.id)=${scope.selectionSha256}
      AND attempt_evidence_hz_settled_scope(a.id,ar.id) IS NULL
      AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts q WHERE q.sim_job_id=j.id AND q.sequence IN(w.sequence,head.sequence))
      AND NOT EXISTS(SELECT FROM progressive_worker_delivery_failures q WHERE q.sim_job_id=j.id AND q.point_content_signature=h.point_content_signature)
      AND NOT EXISTS(SELECT FROM sync_remote_result_deliveries q WHERE (q.result_attempt_id=a.id OR q.sim_job_id=j.id) AND q.state NOT IN ('delivered','superseded','conflict'))
      AND NOT EXISTS(SELECT FROM result_media_repairs q WHERE q.result_attempt_id=a.id AND q.state='running' AND (q.claim_expires_at IS NULL OR q.claim_expires_at>statement_timestamp()))
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence q WHERE q.result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses q WHERE q.source_result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions q WHERE q.source_result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans q WHERE q.diagnostic_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM progressive_polar_model_evidence q WHERE q.result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM sim_urans_requests q WHERE q.continue_from_result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.precalc_result_attempt_id=a.id OR q.latest_result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM sim_precalc_obligation_attempts q WHERE q.result_attempt_id=a.id)
      AND NOT EXISTS(SELECT FROM sim_rans_polar_promotions q WHERE q.trigger_result_attempt_id=a.id)`);
  const [row] = rows;
  if (!row || (pending && rows.length !== 1) || (row.ingest !== true && row.delivery !== true)) return null;
  if (!pending && dependencies.jobDecisionsSha256 !== await storedJobDecisionSha256(db, id, true)) return null;
  return row.ingest === true ? "live_ingestion_lease" as const : "live_delivery_claim" as const;
}
export async function verifyHzOutboxReplay(db: DB, id: string) {
  const scope = await readAttemptWorkerReplayScope(db,id) as {
    contract?: string;
    stopSequence?: number;
    job: string;
    point: string;
    sequence: number;
    attempt: string;
  } | null;
  if (!scope || scope.attempt !== id)
    throw Error("Worker replay owner differs");
  const sequence = scope.contract === "closed-undelivered-v1" ? scope.stopSequence : scope.sequence;
  if (sequence === undefined) throw Error("Missing signed terminal sequence for failed worker delivery");
  const preview = await replayProgressiveWorkerOutbox(
    db,
    {
      executionId: scope.job,
      expectedCount: 1,
      points: [
        {
          sequence,
          resultAttemptId: id,
          pointContentSignature: scope.point,
        },
      ],
    },
    { apply: false },
  ).catch((error) => {
    if (error instanceof ProgressiveWorkerReplayNeedsFinalReport && scope.contract === "settled-receipt-v3"
        && Number(scope.stopSequence) > scope.sequence)
      return null;
    if (error instanceof ProgressiveWorkerTransferPaused)
      throw new HistoryOperationError(
        "worker_transfer_paused",
        "transfer_paused",
        true,
      );
    throw error;
  });
  // A previously delivered running snapshot is still ineligible for the
  // final-only requeue command. Its actual point and terminal signatures are
  // independently checked in the scientific source read.
  if (preview === null) return { replayDisposition: "nonfinal-already-received" };
  if (scope.contract === "closed-undelivered-v1" && preview.points.length === 1 && preview.points[0]?.outcome === "would_requeue")
    return { replayDisposition: "would_requeue" };
  if (
    preview.points.length !== 1 ||
    preview.points[0]?.outcome !== "already_delivered"
  )
    throw Error("Worker replay changed its delivery outcome");
  return { alreadyDelivered: true };
}
export async function confirmHzAttempt(
  db: DB,
  id: string,
  eventId: string,
  app: Omit<AttemptEvidenceAppReadback, "payloadText"> & { forceArchive?: boolean; verifiedAt?: string },
  expected?: HzWorkerOwner,
  trace: ConfirmTrace = { phase: "request" },
  supportsOwnerRetry = false,
) {
  trace.phase = "owner";
  const stored = await getAttemptEvidenceStorage(db, id);
  if (
    stored?.state !== "archived" ||
    stored.storageEventId !== eventId ||
    app.source !== "worker-volume" ||
    app.attemptId !== id ||
    app.archiveId !== stored.archive.id
  )
    throw Error("Changed HZ readback owner");
  trace.phase = "archive";
  const text = await readAttemptEvidenceText(
    db,
    sweeperAttemptArchiveReader(),
    id,
    {
      requireArchiveRead: true,
      archiveId: app.archiveId,
      signal: AbortSignal.timeout(30000),
    },
  );
  const actual = reportTextIdentity(text);
  if (
    app.sourceSha256 !== actual.sha256 ||
    app.sourceByteSize !== actual.byteSize
  )
    throw Error("Sweeper and API originals differ");
  // Exercise the receipt-bearing 0211 restart/fitting preparation and the
  // canonical repair SQL. Both must return the native HZ original.
  trace.phase = "pins";
  const pins = await loadAttemptSourcePins(db, [id]);
  const prepared = await prepareAttemptSources(
    db,
    sweeperAttemptArchiveReader(),
    [...pins.values()],
    { signal: AbortSignal.timeout(30000) },
  );
  if (prepared.get(id)?.payloadText !== text)
    throw Error("Pinned replay source differs");
  trace.phase = "publication";
  const docs = await preparePublicationHistories(db, sql`a.id=${id}::uuid`);
  const [published] =
    await db.execute(sql`SELECT (${publicationHistoryPayload(sql`a`)})::text AS original FROM result_attempts a
    ${publicationHistoryJoin(sql`a`, docs)} WHERE a.id=${id}::uuid`);
  if (published?.original !== text)
    throw Error("Canonical repair projection differs");
  trace.phase = "receipt";
  const deps = await readAttemptEventDependencies(db,eventId,id,app.archiveId) as
    | {
        verifier?: string;
        jobDecisionsSha256?: string;
        workerScope?: HzSignedPointScope | { selectionSha256?: string };
      }
    | undefined;
  const failedSource = deps?.verifier === "server-consumers/hz-closed-undelivered-v1";
  const signedSource = failedSource || deps?.verifier === "server-consumers/hz-settled-receipt-v3";
  if (deps && (deps.verifier === "server-consumers/hz-retained-original-v2" || signedSource)) {
    if (signedSource) {
      const source = deps.workerScope;
      if (!source || !("contract" in source) || source.contract !== (failedSource ? "closed-undelivered-v1" : "settled-receipt-v3"))
        throw Error("Missing sealed worker receipt");
      trace.phase = "signed_point";
      const signed = await readSettledWorkerPoint(db, source, AbortSignal.timeout(30_000));
      if (signed.payloadText !== text) throw Error("Stored attempt differs from the acknowledged signed point");
    }
    trace.phase = "fence";
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DB;
      await tx.execute(sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`);
      await tx.execute(sql`SET LOCAL statement_timeout='8s'`);
      await tx.execute(sql`SET LOCAL lock_timeout='1s'`);
      await checkHzTransferFence(tx, expected, true);
      trace.phase = "lock";
      await tx.execute(sql`SELECT attempt_evidence_lock_source(${id}::uuid)`);
      let missingScope = false;
      if (signedSource) {
        trace.phase = "scope";
        const scopeFunction = failedSource ? sql`attempt_evidence_hz_closed_failure_scope` : sql`attempt_evidence_hz_settled_scope`;
        const [unchanged] = await tx.execute(sql`SELECT ${scopeFunction}(${id}::uuid,${app.archiveId}::uuid)
          = ${JSON.stringify(deps.workerScope)}::jsonb AS verified`);
        missingScope = unchanged?.verified === null;
        if (unchanged?.verified !== true) {
          trace.phase = missingScope ? "scope_missing" : "scope_changed";
          if (!missingScope || failedSource || !supportsOwnerRetry || !expected)
            throw Error("Worker receipt, assignment or selected evidence changed");
        }
      }
      trace.phase = "selection";
      const [selection] = await tx.execute(
        sql`SELECT attempt_evidence_hz_selection_sha256(${id}::uuid) AS sha`,
      );
      if (selection?.sha !== deps.workerScope?.selectionSha256)
        throw Error("Stored worker selection changed");
      trace.phase = "decisions";
      if ((await storedJobDecisionSha256(tx, id, signedSource)) !== deps.jobDecisionsSha256)
        throw Error("Stored worker classification, interpretation or fit changed");
      if (missingScope) {
        // A NULL scope alone proves nothing. Lock the exact still-pending
        // event and compare its expanded before-proof with this post-read.
        // Never allow this branch to reach the confirmation UPDATE.
        trace.phase = "pending_event";
        const [event] = await tx.execute(sql`SELECT d.verification FROM attempt_evidence_storage_events e
          JOIN attempt_evidence_read_events d ON d.id=e.id
          WHERE e.id=${eventId}::uuid AND e.result_attempt_id=${id}::uuid AND e.archive_id=${app.archiveId}::uuid
            AND e.completed AND e.action='shorten' AND e.app_readback_at IS NULL
            AND d.verification->'dependencies'=${JSON.stringify(deps)}::jsonb FOR UPDATE OF e`);
        const proof = event?.verification as AttemptEvidenceFreshVerification | undefined;
        const age = Date.now() - Date.parse(app.verifiedAt ?? "");
        if (!proof || app.forceArchive !== false || !Number.isFinite(age) || age < -5000 || age > 120000 ||
            proof.direct?.sourceSha256 !== actual.sha256 || proof.direct.sourceByteSize !== actual.byteSize ||
            proof.dependencies.applicationSha256 !== prepared.get(id)?.pin.applicationSha256)
          throw Error("Pending worker proof differs from the original");
        trace.phase = "owner_proof";
        const owner = await settledOwnerWitness(tx, id, app.archiveId, proof, false,
          { eventId, compact: stored.compactPayloadText });
        if (owner)
          throw new HistoryOperationError(owner === "live_ingestion_lease" ?
            "attempt_confirm_ingest_active" : "attempt_confirm_delivery_active", "database_busy", true);
        trace.phase = "scope_missing";
        throw Error("Missing settled worker scope without a proven owner");
      }
      trace.phase = "readback";
      await tx.execute(
        sql`SELECT set_config('airfoilfoam.hz_retained_post_readback',${JSON.stringify({ event: eventId, source: app.sourceSha256, decisions: deps.jobDecisionsSha256, selection: selection.sha })},true)`,
      );
      await confirmAttemptEvidenceReadback(tx, eventId, {
        ...app,
        payloadText: text,
      });
    });
    return;
  }
  trace.phase = "readback";
  await withActiveHzTransfer(db, expected, (tx) =>
    confirmAttemptEvidenceReadback(tx, eventId, {
      ...app,
      payloadText: text,
    }),
  );
}
export async function restoreHzAttempt(
  db: DB,
  id: string,
  archiveId: string,
  eventId: string,
  identity: AttemptEvidenceArchiveIdentity,
  packed: Buffer,
  mode: "manual" | "automatic" | "legacy",
) {
  const archive = await getAttemptEvidenceArchive(db, archiveId);
  sameArchive(archive, identity);
  const original = await readAttemptEvidenceCopy(
    Readable.from([packed]),
    archive,
  );
  return db.transaction(async (tx) => {
    await tx.execute(sql`SET LOCAL lock_timeout='1s'`);
    await tx.execute(sql`SELECT attempt_evidence_lock_source(${id}::uuid)`);
    const [stored] = await tx.execute(
      sql`SELECT a.evidence_archive_id,a.evidence_storage_event_id,e.app_readback_at
        FROM result_attempts a JOIN attempt_evidence_storage_events e ON e.id=a.evidence_storage_event_id
          AND e.archive_id=a.evidence_archive_id AND e.result_attempt_id=a.id
        WHERE a.id=${id}::uuid AND e.action='shorten' AND e.completed FOR UPDATE OF e`,
    );
    if (
      stored?.evidence_archive_id !== archiveId ||
      stored.evidence_storage_event_id !== eventId
    )
      throw Error("Restore event changed");
    // Older clients used pending:false for both cold recovery and operator
    // restore. Only explicit manual intent can supersede a confirmed event.
    if (stored.app_readback_at !== null && mode !== "manual") {
      if (mode === "automatic") return { alreadyConfirmed: true };
      throw Error("Confirmed attempt requires explicit manual restore");
    }
    return restoreAttemptEvidence(
      tx as unknown as DB,
      id,
      archiveId,
      original.payloadText,
      "HZ operator restored verified original",
      mode === "manual" ? undefined : eventId,
    );
  });
}
