import { analysisContentHash } from "@aerodb/db/analysis-target";
import type { DB } from "@aerodb/db/client";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { sql } from "drizzle-orm";
import { Readable } from "node:stream";
import { isDeepStrictEqual } from "node:util";
import { configuredDeploymentRole } from "./config";
import { checkHzTransferFence, withActiveHzTransfer } from "./hz-attempt-transfer-fence";
import { readSettledWorkerPoint, type HzSettledReceiptScope } from "./hz-settled-attempt-receipt";
import {
  checkCloudRead,
  inspectNativeBundle,
  type NativeCloudRead,
  validateNativeSource,
  type NativeBundle,
  type NativeSource,
} from "./hz-native-report-proof";
import { reportHash, reportUuid, requireReportProof as check } from "./registered-worker-report-read";
import { registeredWorkerArchiveOwner } from "./report-archive-broker-client";
import { readWorkerReportVolume } from "./worker-report-volume";
import { workerReportVolumeCommand } from "./worker-report-volume-cli";

export async function nativeWorkerSource(db: DB, job: string): Promise<NativeSource> {
  check(configuredDeploymentRole() === "remote-solver" && reportUuid.test(job), "Expected worker job");
  await checkHzTransferFence(db);
  const candidates = await db.execute(sql`WITH originals AS MATERIALIZED (
    SELECT a.id FROM progressive_worker_hub_receipts h
    JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=h.sim_job_id
    WHERE h.sim_job_id=${job}::uuid AND a.evidence_archive_id IS NULL AND a.evidence_storage_event_id IS NULL
      AND EXISTS(SELECT FROM attempt_evidence_archives g WHERE g.result_attempt_id=a.id)
    ORDER BY a.id LIMIT 9)
    SELECT attempt_evidence_hz_settled_scope(id) AS scope FROM originals
    WHERE attempt_evidence_hz_supported_limiter(id) IS NULL ORDER BY id`);
  const points = candidates.map((row) => row.scope as HzSettledReceiptScope);
  const p = points[0];
  check(p?.job === job && points.length <= 3, "Missing eligible worker receipt");
  // Use the ordinary product reader's canonical upstream and authenticated
  // registration gate even in memory. Its credential never leaves this process.
  const { baseUrl, envelope, workerInstance } = await registeredWorkerArchiveOwner(db, job);
  check(
    workerInstance === p.instance &&
      envelope.solverId === p.solver &&
      envelope.promiseId === p.promise &&
      envelope.contentSignature === p.assignment,
    "Worker upstream owner differs",
  );
  const rows =
    await db.execute(sql`SELECT b.id,b.bucket,b.object_key,b.generation,b.mime_type,b.compression,b.archive_format,
      b.stored_sha256,b.stored_byte_size,b.crc32c,b.member_count,b.first_sequence,b.last_sequence,
      m.sequence,m.content_signature,m.report_sha256,m.report_byte_size
    FROM progressive_worker_reports w
    JOIN progressive_report_archive_bundles b ON b.id=w.archive_bundle_id AND b.sim_job_id=w.sim_job_id
      AND b.source_kind='worker' AND b.verified_at IS NOT NULL AND b.archive_format='jsonl'
    JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=w.sim_job_id
      AND m.source_kind='worker' AND m.member_kind='report' AND m.sequence=w.sequence AND m.content_signature=w.content_signature
    WHERE w.sim_job_id=${job}::uuid AND w.assignment_signature=${p.assignment}
      AND w.acknowledged_at IS NOT NULL AND w.archived_at IS NOT NULL
      AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts c WHERE c.sim_job_id=w.sim_job_id)
    ORDER BY w.sequence LIMIT 257`);
  const groups = new Map<string, NativeBundle>();
  for (const r of rows) {
    const id = String(r.id);
    if (!groups.has(id))
      groups.set(id, {
        id,
        bucket: String(r.bucket),
        objectKey: String(r.object_key),
        generation: String(r.generation),
        mimeType: String(r.mime_type),
        compression: String(r.compression),
        archiveFormat: String(r.archive_format),
        storedSha256: String(r.stored_sha256),
        storedByteSize: Number(r.stored_byte_size),
        crc32c: String(r.crc32c),
        memberCount: Number(r.member_count),
        firstSequence: Number(r.first_sequence),
        lastSequence: Number(r.last_sequence),
        members: [],
      });
    groups.get(id)!.members.push({
      sequence: Number(r.sequence),
      signature: String(r.content_signature),
      sha: String(r.report_sha256),
      size: Number(r.report_byte_size),
    });
  }
  const [state] =
    await db.execute(sql`SELECT j.status,j.engine_state,extract(epoch from j."ingestedAt")::text AS ingested,
      pr.status AS promise_state,policy.min_logical_bytes::text AS minimum FROM sim_jobs j
      JOIN sync_sweep_promises pr ON pr.id=${p.promise}::uuid AND pr.registered_solver_id=${p.solver}::uuid
      JOIN attempt_evidence_storage_policy policy ON policy.id=1 AND policy.hz_worker_only
        AND policy.shortening_enabled AND policy.hz_retained_enabled AND policy.hz_settled_receipts_enabled
        AND policy.consumer_contract_version=1 AND policy.progressive_source_scope='legacy'
        AND NOT policy.stopped_progressive_enabled
      WHERE j.id=${job}::uuid AND j."ingestedAt" IS NOT NULL`);
  check(state, "Missing worker, promise or active settled history policy");
  const source = {
    bundles: [...groups.values()],
    points,
    workerState: analysisContentHash({ baseUrl, state }),
  };
  validateNativeSource(source);
  return source;
}

async function volume(b: NativeBundle) {
  const stream = await readWorkerReportVolume(b);
  if (!stream) return null;
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of stream) {
    size += chunk.length;
    check(size <= b.storedByteSize, "Native copy exceeded bound");
    chunks.push(chunk);
  }
  check(size === b.storedByteSize, "Truncated native copy");
  return Buffer.concat(chunks);
}

// This runs only in the short-lived operator process. The archive registry
// still resolves every reference from SQL. Its only source here is the signed
// native member, including the independent stop when it is on another page.
async function proveWorkerBytes(db: DB, source: NativeSource, primary: Buffer, read: NativeCloudRead) {
  const p = validateNativeSource(source);
  const [job] = await db.execute(sql`SELECT request_payload->'remoteProgressiveExecution' AS envelope
    FROM sim_jobs WHERE id=${p.job}::uuid`);
  check(job, "Missing worker assignment");
  const texts = new Map<number, string>();
  for (const b of source.bundles) {
    const packed = b === source.bundles[0] ? primary : await volume(b);
    check(packed, "Independent stopped report is unavailable");
    for (const [seq, text] of await inspectNativeBundle(source, b, packed, job.envelope))
      texts.set(seq, text);
  }
  const stop = texts.get(p.stopSequence);
  check(
    stop && analysisContentHash(JSON.parse(stop).stopProof) === read.stopSha256,
    "Worker and hub stop differ",
  );
  installProgressiveReportArchiveReader({
    async read(ref) {
      const b = source.bundles.find((v) => v.storedSha256 === ref.storedSha256);
      const m = b?.members.find((v) => v.sequence === ref.sequence);
      const text = texts.get(ref.sequence);
      check(
        b &&
          m &&
          text &&
          ref.executionId === p.job &&
          ref.memberKind === "report" &&
          ref.sourceKind === "worker" &&
          ref.generation === b.generation &&
          ref.bucket === b.bucket &&
          ref.objectKey === b.objectKey &&
          ref.crc32c === b.crc32c &&
          ref.storedByteSize === b.storedByteSize &&
          ref.firstSequence === b.firstSequence &&
          ref.lastSequence === b.lastSequence &&
          ref.memberCount === b.memberCount &&
          ref.archiveFormat === b.archiveFormat &&
          ref.signature === m.signature &&
          ref.reportSha256 === m.sha &&
          ref.reportByteSize === m.size,
        "Unbound worker verification read",
      );
      return text;
    },
  });
  const originals = [];
  try {
    for (const point of source.points) {
      const { archive } = await readSettledWorkerPoint(db, point, AbortSignal.timeout(30_000));
      originals.push([
        archive.id,
        archive.generation,
        archive.sourceSha256,
        archive.sourceByteSize,
        archive.storedSha256,
      ]);
    }
  } finally {
    installProgressiveReportArchiveReader(null);
  }
  return analysisContentHash(originals);
}

export function nativeRepairPlan(
  source: NativeSource,
  read: NativeCloudRead,
  readerBuild: string,
  originalProof: string,
  presentBefore: boolean,
) {
  check(
    typeof originalProof === "string" && reportHash.test(originalProof) && typeof presentBefore === "boolean",
    "Invalid worker receipt",
  );
  const p = validateNativeSource(source),
    b = source.bundles[0]!;
  return {
    version: 1,
    job: p.job,
    bundle: b.id,
    storedSha256: b.storedSha256,
    storedByteSize: b.storedByteSize,
    crc32c: b.crc32c,
    generation: b.generation,
    members: b.memberCount,
    stopBundle: source.bundles.at(-1)!.id,
    stopSequence: p.stopSequence,
    attempts: source.points.map((v) => v.attempt),
    assignment: p.assignment,
    sourceProof: analysisContentHash(source),
    originalProof,
    hubProof: read.proof,
    stopProof: read.stopSha256,
    readerBuild,
    presentBefore,
  };
}

export async function verifyNativeRepair(
  db: DB,
  source: NativeSource,
  packed: Buffer,
  read: NativeCloudRead,
  readerBuild: string,
  expected?: string,
) {
  const fresh = () => checkCloudRead(source, readerBuild, read);
  fresh();
  const p = validateNativeSource(source),
    b = source.bundles[0]!;
  const recheck = async (tx: DB) =>
    check(isDeepStrictEqual(await nativeWorkerSource(tx, p.job), source), "Worker repair authority changed");
  await recheck(db);
  const existing = await volume(b);
  check(!existing || existing.equals(packed), "Existing worker copy differs");
  const originalProof = await proveWorkerBytes(db, source, packed, read);
  const plan = nativeRepairPlan(source, read, readerBuild, originalProof, existing !== null);
  const planSha256 = analysisContentHash(plan);
  if (expected === undefined) {
    await recheck(db);
    fresh();
    return { ...plan, planSha256, state: existing ? "already-present" : "preview" };
  }
  check(!existing && expected === planSha256, "Stale native repair plan");
  await withActiveHzTransfer(db, p, async (tx) => {
    await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_sweep_promises pr ON pr.id=${p.promise}::uuid
      JOIN attempt_evidence_storage_policy policy ON policy.id=1
      WHERE j.id=${p.job}::uuid FOR SHARE OF j,pr,policy NOWAIT`);
    await tx.execute(sql`SELECT id FROM result_attempts WHERE id IN
      (${sql.join(
        source.points.map((x) => sql`${x.attempt}::uuid`),
        sql`,`,
      )}) ORDER BY id FOR SHARE NOWAIT`);
    await recheck(tx);
    check((await volume(b)) === null, "Worker volume changed since preview");
    fresh();
    const ack = await workerReportVolumeCommand(
      ["store", b.storedSha256, String(b.storedByteSize)],
      Readable.from([packed]),
    );
    check(
      ack.verified && ack.storedSha256 === b.storedSha256 && ack.storedByteSize === b.storedByteSize,
      "Native store acknowledgement differs",
    );
  });
  const installed = await volume(b);
  check(
    installed?.equals(packed) && (await proveWorkerBytes(db, source, installed, read)) === originalProof,
    "Native worker readback differs",
  );
  await recheck(db);
  return { ...plan, planSha256, state: "installed-and-verified" };
}
