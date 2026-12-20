import { analysisContentHash } from "@aerodb/db/analysis-target";
import type { DB } from "@aerodb/db/client";
import {
  assertProgressiveReportArchiveIdentity,
  reportTextIdentity,
  visitVerifiedSignedReportArchive,
  type ProgressiveReportArchiveStoredIdentity,
} from "@aerodb/db/progressive-report-archive";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-cfd-settlement";
import { verifyProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import {
  isFinalProgressiveRemoteReport,
  validateProgressiveRemoteReport,
} from "@aerodb/db/progressive-remote-report";
import { sql } from "drizzle-orm";
import { Readable } from "node:stream";
import { configuredDeploymentRole } from "./config";
import { boundedHubBody, HubWorkloadGcs } from "./hub-workload-gcs";
import type { HzSettledReceiptScope } from "./hz-settled-attempt-receipt";
import { reportHash, reportUuid, requireReportProof as check } from "./registered-worker-report-read";

interface Member {
  sequence: number;
  signature: string;
  sha: string;
  size: number;
}
export interface NativeBundle extends ProgressiveReportArchiveStoredIdentity {
  id: string;
  memberCount: number;
  firstSequence: number;
  lastSequence: number;
  members: Member[];
}
export interface NativeSource {
  bundles: NativeBundle[];
  points: HzSettledReceiptScope[];
  workerState: string;
}

// One irreversible commitment per reviewed worker job. No IDs, data, account
// names or mutable operator setting. A second bundle proves only the stop.
// Adding a new owner or replacing any generation requires a reviewed release.
const reviewed = new Set([
  "27499ee9b5a64cf10c51491cf60236db59e2872f491e72b714a8c3805748237a",
  "4efc1f9ba43404781377d28199b06e9c32c77a1b73a88bc6954cf3486e54b407",
  "4beec98f8f80d410b7a5e6353b8331c5583044f95bfeaf38fe6fde23ac2dae0c",
  "3d290a3820685c04f2be01e20757bc8b4f550e49aecc41e5527513d5426209c8",
  "97c459994c8775e4f7e843559a0fcc91319ff4cb666f573fb22967ed7ebd4b16",
  "8dfefa911e330f3ede178d179303dd40045087d01bd9d4265cc0139ca841310b",
  "afa59dc05a972fc7f87474759b48db7379934fa0632b3febe67c1a4643f4acaa",
]);

export function nativeCommitment({ bundles, points }: NativeSource) {
  return analysisContentHash([
    bundles.map((b) => [
      b.id,
      b.generation,
      b.storedSha256,
      b.storedByteSize,
      b.crc32c,
      b.memberCount,
      b.firstSequence,
      b.lastSequence,
    ]),
    points.map((p) => [
      p.job,
      p.attempt,
      p.archive,
      p.sequence,
      p.report,
      p.point,
      p.stopSequence,
      p.stopReport,
      p.promise,
      p.assignment,
      p.instance,
      p.solver,
      p.hubAttempt,
      p.hubResult,
    ]),
  ]);
}

export function requireReviewed(source: NativeSource) {
  validateNativeSource(source);
  check(reviewed.has(nativeCommitment(source)), "Unreviewed worker report repair");
}

export function validateNativeSource({ bundles, points, workerState }: NativeSource) {
  check(
    reportHash.test(workerState) &&
      points.length >= 1 &&
      points.length <= 3 &&
      bundles.length >= 1 &&
      bundles.length <= 2,
    "Invalid native repair bounds",
  );
  const owner = points[0]!,
    first = bundles[0]!,
    last = bundles.at(-1)!;
  let next = 1;
  for (const b of bundles) {
    assertProgressiveReportArchiveIdentity(b);
    check(
      reportUuid.test(b.id) &&
        b.bucket === first.bucket &&
        b.objectKey === `progressive-reports/v1/worker/${owner.job}/${b.storedSha256}.jsonl.gz` &&
        b.archiveFormat === "jsonl" &&
        b.storedByteSize <= 1024 ** 2 &&
        b.firstSequence === next &&
        b.lastSequence === b.firstSequence + b.memberCount - 1 &&
        b.memberCount > 0 &&
        b.memberCount <= 128 &&
        b.members.length === b.memberCount,
      "Native worker catalog differs",
    );
    for (const m of b.members) {
      check(
        m.sequence === next++ &&
          reportHash.test(m.signature) &&
          reportHash.test(m.sha) &&
          Number.isSafeInteger(m.size) &&
          m.size > 0 &&
          m.size <= 2 * 1024 ** 2,
        "Native member differs",
      );
    }
  }
  const ids = new Set<string>();
  for (const p of points) {
    check(
      p.contract === "settled-receipt-v3" &&
        p.storageOnly === false &&
        [
          p.job,
          p.solver,
          p.promise,
          p.attempt,
          p.result,
          p.hubAttempt,
          p.hubResult,
          p.archive,
          p.instance,
        ].every((v) => reportUuid.test(v)) &&
        [p.assignment, p.point, p.report, p.stopReport, p.selectionSha256].every((v) => reportHash.test(v)) &&
        !ids.has(p.attempt) &&
        p.job === owner.job &&
        p.assignment === owner.assignment &&
        p.instance === owner.instance &&
        p.solver === owner.solver &&
        p.promise === owner.promise &&
        first.members[p.sequence - 1]?.signature === p.report &&
        last.lastSequence === p.stopSequence &&
        last.members.at(-1)?.signature === p.stopReport,
      "Unbound native point or stop",
    );
    ids.add(p.attempt);
  }
  return owner;
}

// The same signed, lossless visitor runs at both ends. Finish the stream,
// including members following the selected point, before returning any bytes.
export async function inspectNativeBundle(
  source: NativeSource,
  b: NativeBundle,
  packed: Buffer,
  envelope: unknown,
) {
  const p = validateNativeSource(source);
  const owner = {
    executionId: p.job,
    solverId: p.solver,
    promiseId: p.promise,
    assignmentSignature: p.assignment,
  };
  const execution = verifyProgressiveRemoteExecution(envelope, { ...owner, contentSignature: p.assignment });
  const selected = new Set([...source.points.map((point) => point.sequence), p.stopSequence]);
  const texts = new Map<number, string>();
  let index = 0;
  check(packed.length === b.storedByteSize, "Native packed length changed");
  await visitVerifiedSignedReportArchive(
    "worker",
    Readable.from([packed]),
    b,
    owner,
    (entry) => {
      const m = b.members[index++];
      const proof = reportTextIdentity(entry.reportText);
      check(
        m &&
          entry.kind === "report" &&
          entry.sequence === m.sequence &&
          entry.contentSignature === m.signature &&
          m.size === proof.byteSize &&
          m.sha === proof.sha256,
        "Signed native member differs from catalog",
      );
      if (selected.has(entry.sequence)) {
        const { report, contentSignature } = validateProgressiveRemoteReport(
          JSON.parse(entry.reportText),
          execution,
        );
        check(
          contentSignature === m.signature && report.sequence === m.sequence,
          "Signed native report changed",
        );
        if (entry.sequence === p.stopSequence)
          check(
            isFinalProgressiveRemoteReport(report) && report.stopProof?.execution_stopped === true,
            "Unproven native execution stop",
          );
        texts.set(m.sequence, entry.reportText);
      }
    },
    { maxMembers: 128, maxDecodedBytes: 16 * 1024 ** 2, maxReportBytes: 2 * 1024 ** 2 },
  );
  check(index === b.memberCount, "Incomplete native member verification");
  return texts;
}

export async function nativeHubOwner(db: DB, source: NativeSource) {
  const p = validateNativeSource(source);
  const rows = await db.execute(sql`SELECT d.envelope,s.proof,s.proof_signature,c.instance_id::text AS hub,
      jsonb_build_array(j.status,j.engine_state,extract(epoch from j."ingestedAt"),pr.status,
       extract(epoch from s.acknowledged_at)) AS state
    FROM progressive_remote_dispatches d JOIN registered_remote_solvers w ON w.id=d.solver_id
    JOIN sync_sweep_promises pr ON pr.id=d.promise_id AND pr.registered_solver_id=w.id
    JOIN sim_jobs j ON j.id=d.sim_job_id JOIN sync_api_settings c ON c.id=1
    JOIN progressive_cfd_execution_stops s ON s.sim_job_id=j.id AND s.engine_job_id=j.engine_job_id
    JOIN progressive_remote_reports t ON t.sim_job_id=j.id AND t.sequence=${p.stopSequence}
      AND t.content_signature=${p.stopReport} AND t.report->'stopProof'=s.proof
    WHERE j.id=${p.job}::uuid AND j.engine_job_id=j.id::text AND d.promise_id=${p.promise}::uuid
      AND w.id=${p.solver}::uuid AND w.instance_id::text=${p.instance} AND w.revoked_at IS NULL
      AND d.content_signature=${p.assignment} AND c.instance_id::text<>${p.instance}
      AND s.acknowledged_at IS NOT NULL AND pr.status='cancelled' AND j."ingestedAt" IS NOT NULL
      AND j.status IN ('done','failed') AND j.engine_state IN ('completed','failed')
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND NOT EXISTS (SELECT FROM progressive_remote_reports n WHERE n.sim_job_id=j.id AND n.sequence>t.sequence)
    LIMIT 2`);
  const r = rows[0];
  check(
    r &&
      rows.length === 1 &&
      typeof r.proof_signature === "string" &&
      analysisContentHash(r.proof) === r.proof_signature,
    "Hub stop owner changed",
  );
  const stop = r.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0];
  validateProgressiveExecutionStopProof(stop);
  check(stop.job_id === p.job, "Foreign hub stop");
  const reports = await db.execute(sql`SELECT sequence,content_signature FROM progressive_remote_reports
    WHERE sim_job_id=${p.job}::uuid ORDER BY sequence LIMIT 257`);
  const members = source.bundles.flatMap((b) => b.members);
  check(
    reports.length === members.length &&
      reports.every(
        (v, i) =>
          Number(v.sequence) === members[i]!.sequence && v.content_signature === members[i]!.signature,
      ),
    "Hub report inventory changed",
  );
  for (const x of source.points) {
    const ack = await db.execute(sql`SELECT 1 FROM progressive_remote_evidence_receipts h
      JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=h.sim_job_id
      WHERE h.sim_job_id=${x.job}::uuid AND h.sequence=${x.sequence} AND NOT h.storage_only
        AND h.point_content_signature=${x.point} AND h.remote_result_attempt_id=${x.attempt}::uuid
        AND h.remote_result_id=${x.result}::uuid AND a.id=${x.hubAttempt}::uuid AND a.result_id=${x.hubResult}::uuid LIMIT 2`);
    check(ack.length === 1, "Hub point receipt changed");
  }
  verifyProgressiveRemoteExecution(r.envelope, {
    solverId: p.solver,
    promiseId: p.promise,
    executionId: p.job,
    contentSignature: p.assignment,
  });
  check(typeof r.hub === "string" && reportUuid.test(r.hub), "Missing hub identity");
  return {
    envelope: r.envelope,
    hub: r.hub,
    hubState: analysisContentHash(r.state),
    stopSha256: r.proof_signature,
  };
}

// The trusted controller transports the receipt over authenticated SSH. Bind
// the same hub and acknowledged stop on both peers. Only readAt varies with
// each fresh generation read and therefore stays outside the reviewed plan.
export interface NativeCloudRead {
  hub: string;
  hubState: string;
  stopSha256: string;
  proof: string;
  readAt: number;
}

export function nativeCloudProof(
  source: NativeSource,
  readerBuild: string,
  { hub, hubState, stopSha256 }: Pick<NativeCloudRead, "hub" | "hubState" | "stopSha256">,
) {
  return analysisContentHash({ source, readerBuild, hub, hubState, stopSha256 });
}

export function checkCloudRead(source: NativeSource, readerBuild: string, read: NativeCloudRead) {
  const age = Date.now() - read.readAt;
  check(Number.isSafeInteger(read.readAt) && age >= -5000 && age <= 300000, "Fresh generation read required");
  check(
    reportUuid.test(read.hub) &&
      read.hub !== source.points[0]?.instance &&
      reportHash.test(read.hubState) &&
      reportHash.test(read.stopSha256) &&
      reportHash.test(readerBuild) &&
      read.proof === nativeCloudProof(source, readerBuild, read),
    "Hub read binding differs",
  );
}

export class NativeReportStore extends HubWorkloadGcs {
  async verify(source: NativeSource, envelope: unknown) {
    const p = validateNativeSource(source);
    let primary: Buffer | undefined;
    for (const b of source.bundles) {
      check(
        b.bucket === this.bucket && configuredDeploymentRole() === "hub",
        "Foreign report bucket or role",
      );
      const url = this.url(b.objectKey, b.generation);
      const meta = JSON.parse(
        (await boundedHubBody(await this.call(url.toString()), 65536)).toString("utf8"),
      );
      const m = meta.metadata;
      check(
        meta.bucket === this.bucket &&
          meta.name === b.objectKey &&
          meta.generation === b.generation &&
          meta.contentType === "application/gzip" &&
          !meta.contentEncoding &&
          !meta.timeDeleted &&
          meta.size === String(b.storedByteSize) &&
          meta.crc32c === b.crc32c &&
          m?.sha256 === b.storedSha256 &&
          m.byteSize === meta.size &&
          m.sourceKind === "worker" &&
          m.archiveFormat === "jsonl" &&
          m.executionId === p.job &&
          m.solverId === p.solver &&
          m.sourceInstanceId === p.instance,
        "Native generation identity changed",
      );
      url.searchParams.set("alt", "media");
      const bytes = await boundedHubBody(await this.call(url.toString()), b.storedByteSize);
      await inspectNativeBundle(source, b, bytes, envelope);
      primary ??= bytes;
    }
    return primary!;
  }
}
