import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream, existsSync } from "node:fs";
import { lstat, readdir } from "node:fs/promises";
import { isAbsolute, join, relative, resolve, sep } from "node:path";
import { Duplex } from "node:stream";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import {
  canonicalAnalysisJson,
  type DB,
  verifyProgressiveRemoteExecution,
  validateProgressiveRemoteReport,
} from "@aerodb/db";
import type { Sql } from "@aerodb/db/client";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import { sql } from "drizzle-orm";
import {
  closedProgressiveJob,
  singleFastCompletion,
  noncurrentFastRansCustodySql,
  ClosedWorkerRetentionBusy,
  type ClosedProgressiveManifest,
  type ClosedProgressiveNativeOwner,
  type ClosedProgressiveReadback,
  type ClosedWorkingFileReverification,
  lockClosedWorkingFileReverification,
  withClosedWorkerRetentionLease,
  withInitialRetentionFenceRetry,
  registeredMediaIds,
  assertWorkingPathsUnreferenced,
  isClosedProgressiveNativeOwner,
} from "./closed-progressive-retention";
import {
  allowsWorkerOriginalMediaPreparation,
  WorkerOriginalMediaTransferBudget,
  type WorkerRetirementMediaRow,
  type WorkerRetirementOriginalMedia,
} from "./worker-retirement-original-media";
import { prepareWorkerRetirementDualMedia } from "./worker-retirement-dual-media";
import {
  inRetirementPhase, retirementFailure, workerRetirementDiagnostic,
  unmeasuredRetention, workerRetentionTiming, type MeasureRetention,
} from "./worker-retirement-diagnostics";
import {
  readCurrentWorkerOriginalMediaCustody,
} from "./original-media-custody-client";
import { affirmClosedWorkingFileEpoch } from "./closed-working-file-epoch";
import {
  findNextClosedWorkingFileReverification,
  reverifyClosedWorkingFileCandidate,
  type ClosedWorkingFileReverificationReceipt,
} from "./closed-working-file-reverification-lane";
import {
  registerClosedWorkingFileCandidate,
  type ClosedWorkingFileReadReceipt,
} from "./closed-working-file-read-lane";
import { configuredDeploymentRole } from "./config";
import { assertRegisteredCheckpointReleased } from "./registered-retention-owner";
import { type FiniteDRetirement, FileRetentionHold, RetentionFiles } from "./retention-files";
import {
  prepareWorkerRetirementFrameImages,
  WorkerFrameImageTransferBudget,
  type WorkerRetirementFrameImageFile,
  type WorkerRetirementFrameImagePoint,
  type WorkerRetirementFrameImageRow,
} from "./frame-image-custody-client";

const sha = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const root = fileURLToPath(new URL("../../../src/", import.meta.url));
const main =
  "import sys; sys.path.insert(0,sys.argv.pop(1)); from airfoilfoam.worker_retirement import main; main()";
const installed = "/opt/airfoilfoam-retention/bin/python";
const live = sql`('pending','submitted','running','ingesting')`;
const boundedTransferRetryReason = "bounded original media transfer";
const boundedFrameTransferRetryReason = "bounded frame image transfer";
type WorkerRetirementQueueLane = "new" | "preparation" | "retry";

type Options = {
  action: "preview" | "apply" | "recover";
  signal: AbortSignal;
  volume: string;
  timeoutMs: number;
  plan?: string;
  ordinaryPlan?: string;
  queueLane?: WorkerRetirementQueueLane;
  retentionSql?: Sql;
};
type Receipt = {
  version: 1;
  job: string;
  status: "planned" | "removed";
  plan: string;
  files: number;
  allocatedBytes: number;
};
type Packet = {
  kind?: "ordinary-native-selected-media-v1";
  job: string;
  action: Options["action"];
  owner?: ClosedProgressiveNativeOwner;
  ordinaryPlan: string;
  plan?: string;
  files?: number;
  allocatedBytes?: number;
  manifests?: ClosedProgressiveManifest[];
  readbacks?: ClosedProgressiveReadback[];
  ransTimes?: Record<string, string>;
  finiteD?: FiniteDRetirement;
  originalMedia?: WorkerRetirementOriginalMedia[];
  selectedMedia?: WorkerRetirementOriginalMedia[];
  selectedMediaInventory?: {
    mediaId: string; path: string; sha256: string; byteSize: number; mimeType: string;
    remoteResultId: string; remoteAttemptId: string;
  }[];
};
type RecordState = {
  saved: {
    planSha256: string;
    scientificSha256: string;
    mediaSha256?: string;
    files: number;
    bytes: number;
    verifiedArchives: number;
    automaticVerification?: {
      owner: ClosedProgressiveNativeOwner;
      restoreSha256: string;
    };
  };
  indexed: { assignment: string; sources: unknown[] };
  reverification: ClosedWorkingFileReverification | null;
  media: WorkerRetirementMediaRow[];
  retirement:
    | null
    | (Receipt & {
        state: "authorized" | "removed";
        authority: string;
        authorizedAt: string;
        queueLane?: WorkerRetirementQueueLane;
        removedAt?: string;
        originalMedia?: WorkerRetirementOriginalMedia["receipt"][];
        selectedMedia?: WorkerRetirementOriginalMedia["receipt"][];
        originalMediaOwner?: ClosedProgressiveNativeOwner;
        originalMediaRestoreSha256?: string;
      });
  binding: string;
};

async function readClosedFrameImageFiles(
  volume: string,
  job: string,
  rows: WorkerRetirementFrameImageRow[],
  signal: AbortSignal,
): Promise<WorkerRetirementFrameImageFile[]> {
  const prefix = `jobs/${job}/`;
  const expected = new Map<string, { sha256: string; byteSize: number }>();
  for (const row of rows) {
    const path = row.storage_key.startsWith(prefix)
      ? row.storage_key.slice(prefix.length)
      : "";
    if (
      !path.startsWith("cases/") ||
      !path.includes("/frames/") ||
      path.split("/").some((part) => !part || part === "." || part === ".." || part.includes("\\")) ||
      !/^[a-f0-9]{64}$/.test(row.sha256) ||
      !Number.isSafeInteger(Number(row.byte_size)) ||
      Number(row.byte_size) <= 0 ||
      expected.has(path)
    )
      throw Error("Frame image inventory differs from its closed job source");
    expected.set(path, { sha256: row.sha256, byteSize: Number(row.byte_size) });
  }

  const rootPath = resolve(volume, "jobs", job);
  const root = await lstat(rootPath);
  if (!root.isDirectory() || root.isSymbolicLink())
    throw Error("Frame image inventory has no exact local job directory");

  const actual = new Map<string, WorkerRetirementFrameImageFile>();
  const hashFile = async (path: string, fullPath: string) => {
    const hash = createHash("sha256");
    let byteSize = 0;
    for await (const chunk of createReadStream(fullPath)) {
      signal.throwIfAborted();
      byteSize += chunk.length;
      hash.update(chunk);
    }
    actual.set(path, { path, sha256: hash.digest("hex"), byteSize });
  };
  const visit = async (directory: string, insideFrames: boolean): Promise<void> => {
    signal.throwIfAborted();
    const entries = await readdir(directory, { withFileTypes: true });
    for (const entry of entries) {
      signal.throwIfAborted();
      const fullPath = join(directory, entry.name);
      const stat = await lstat(fullPath);
      if (stat.isSymbolicLink()) {
        if (insideFrames) throw Error("Frame image inventory contains a symlink");
        continue;
      }
      const frameDirectory = insideFrames || entry.name === "frames";
      if (stat.isDirectory()) {
        await visit(fullPath, frameDirectory);
      } else if (frameDirectory) {
        if (!stat.isFile()) throw Error("Frame image inventory contains a non-file");
        const path = relative(rootPath, fullPath).split(sep).join("/");
        await hashFile(path, fullPath);
      }
    }
  };
  await visit(join(rootPath, "cases"), false);

  if (
    actual.size !== expected.size ||
    [...expected].some(([path, identity]) => {
      const file = actual.get(path);
      return !file || file.sha256 !== identity.sha256 || file.byteSize !== identity.byteSize;
    })
  )
    throw Error("Frame image inventory differs from native files");
  return [...actual.values()].sort((left, right) => left.path.localeCompare(right.path));
}

/** Prepare every separately stored HZ frame for the ordinary automatic
 * retention lane. A missing Hub frame row is acceptable; the local artifact,
 * its manifest and registered worker point are the exact source inventory. */
export async function prepareClosedFrameImageCustody(
  db: DB,
  job: string,
  volume: string,
  points: WorkerRetirementFrameImagePoint[],
  signal: AbortSignal,
) {
  const rows = await db.execute<WorkerRetirementFrameImageRow>(sql`SELECT id,result_id,result_attempt_id,
    storage_key,mime_type,sha256,byte_size,engine_case_slug,aoa_deg,field,role,metadata
    FROM solver_evidence_artifacts WHERE engine_job_id=${job} AND kind='frame_image' ORDER BY id`);
  if (!rows.length) return [];
  const files = await readClosedFrameImageFiles(volume, job, rows, signal);
  const prepared = await inRetirementPhase("frame-images", () => prepareWorkerRetirementFrameImages(db, job, {
    rows,
    files,
    points,
    transfer: {mediaRoot: volume},
    signal,
  }));
  return prepared.map((entry) => entry.receipt);
}

function authentic(value: Receipt, job: string) {
  return (
    value?.version === 1 &&
    value.job === job &&
    sha.test(value.plan) &&
    Number.isSafeInteger(value.files) &&
    value.files > 0 &&
    Number.isSafeInteger(value.allocatedBytes) &&
    value.allocatedBytes > 0
  );
}

export type WorkerDetachFence = (detach: (checkTransaction: () => Promise<void>) => Promise<void>) => Promise<void>;

/** The native peer holds the submission, execution and publication locks.
 * The database fence covers the last inventory check and rename only. Neither
 * hashing the archive nor removing the detached tree blocks live writers. */
async function guardNativeDetach(
  channel: Duplex, plan: string, fence: WorkerDetachFence, signal: AbortSignal,
) {
  const chunks = channel[Symbol.asyncIterator]();
  const expect = async (stage: string) => {
    const expected = Buffer.from(stage + " " + plan + "\n");
    let received = 0;
    while (received < expected.length) {
      const { value, done } = await chunks.next();
      if (done && received === 0 && stage === "ready") return false;
      if (done || !Buffer.isBuffer(value) || !value.length ||
          !value.equals(expected.subarray(received, received + value.length)))
        throw Error("Worker retirement peer changed its detachment proof");
      received += value.length;
    }
    return true;
  };
  if (!await expect("ready")) return false;
  let detached = false;
  await fence(async checkTransaction => {
    signal.throwIfAborted();
    if (detached) throw Error("Repeated worker retirement detachment");
    // Never hold shared database locks for an unresponsive native peer.
    const deadline = setTimeout(() => channel.destroy(Error("Worker detachment timed out")), 8_000);
    try {
      channel.write("detach " + plan + "\n");
      await expect("verified");
      await checkTransaction();
      signal.throwIfAborted();
      if (channel.destroyed) throw Error("Worker detachment expired");
      channel.write("rename " + plan + "\n");
      await expect("detached");
      detached = true;
    } finally {
      clearTimeout(deadline);
    }
  });
  signal.throwIfAborted();
  if (!detached) throw Error("Worker detachment was not authorized");
  channel.end("finish " + plan + "\n");
  return true;
}

// Never inherit the database URL, the registered hub token or cloud credentials in the remover.
export async function callNative(
  options: Pick<Options, "signal" | "volume">,
  packet: unknown,
  gate?: { plan: string; fence: WorkerDetachFence },
): Promise<unknown> {
  const { signal, volume } = options;
  signal.throwIfAborted();
  const python =
    process.env.AIRFOILFOAM_RETENTION_PYTHON ||
    (existsSync(installed) ? installed : resolve(root, "../.venv/bin/python"));
  if (gate && !sha.test(gate.plan)) throw Error("Invalid detachment plan");
  const body = JSON.stringify(gate ? { protocol: "fenced-detach-v1", packet } : packet);
  if (!isAbsolute(volume) || Buffer.byteLength(body) > 4 * 1024 ** 2)
    throw Error("Invalid retirement request");
  const child = spawn(python, ["-IB", "-c", main, root, volume], {
    stdio: ["pipe", "pipe", "ignore", gate ? "pipe" : "ignore"],
    env: { PATH: process.env.PATH },
    signal,
  });
  let message = "";
  const exited = new Promise<void>((complete, fail) => {
    child.once("error", fail);
    child.stdin!.once("error", fail);
    child.stdout!.on("data", (chunk: Buffer) => {
      if (message.length > 8192) return;
      message += chunk.toString("utf8");
      if (message.length > 8192) child.kill();
    });
    child.once("close", (code) => {
      if (code !== 0 || message.length > 8192)
        fail(Error("Worker retirement peer failed"));
      else complete();
    });
    child.stdin!.end(body);
  });
  let detached = false;
  if (gate) {
    const channel = child.stdio[3];
    const handoff = channel instanceof Duplex
      ? guardNativeDetach(channel, gate.plan, gate.fence, signal)
      : Promise.reject(Error("Missing worker retirement channel"));
    try {
      [, detached] = await Promise.all([exited, handoff]);
    } catch (error) {
      child.kill();
      await Promise.allSettled([exited, handoff]);
      throw error;
    }
  } else {
    await exited;
  }
  signal.throwIfAborted();
  const { refused, result } = JSON.parse(message);
  if (refused) throw new FileRetentionHold(String(refused));
  if (gate && !detached) throw Error("Worker retirement peer skipped the database fence");
  return result;
}

async function native(options: Options, packet: Packet, gate?: WorkerDetachFence): Promise<Receipt> {
  if (!isClosedProgressiveNativeOwner(packet.owner))
    throw retirementFailure("local-ownership", "local-ownership", "Missing exact retirement filesystem owner");
  if ((packet.action !== "preview") !== Boolean(gate))
    throw retirementFailure("local-ownership", "local-ownership", "Missing worker retirement fence");
  const result = (await inRetirementPhase(packet.action === "preview" ? "native-preview" : "native-release",
    () => callNative(options, packet, gate && { plan: packet.plan!, fence: gate }))) as Receipt;
  if (
    !authentic(result, packet.job) ||
    result.status !== (packet.action === "preview" ? "planned" : "removed") ||
    (packet.plan && packet.plan !== result.plan)
  )
    throw retirementFailure(packet.action === "preview" ? "native-preview" : "native-release", "protocol", "Invalid worker retirement receipt");
  return result;
}

const ordinaryTerminal = sql`((j.status='cancelled' AND j.engine_state='failed') OR
    (j.status IN ('done','failed','cancelled') AND j.engine_state='completed')) AND j.engine_job_id=j.id::text
    AND j."ingestedAt" IS NOT NULL AND j.stripped_at IS NULL`;
const ordinaryEligible = sql`${ordinaryTerminal}
    AND (j.engine_state='failed' OR j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' ~ '^[a-f0-9]{64}$')
    AND j.request_payload->>'remoteSolver'='true' AND j.request_payload ? 'remoteProgressiveExecution'
    AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
    AND j.strip_report#>>'{closedProgressiveFiles,complete}'='true'
    AND (j.strip_report#>>'{closedProgressiveFiles,automaticVerification,state}'='verified'
      OR (NOT (j.strip_report->'closedProgressiveFiles' ? 'automaticVerification')
        AND NOT (j.strip_report->'closedProgressiveFiles' ? 'mediaSha256')
        AND j.strip_report#>>'{closedWorkingFileReverification,version}'='1'
        AND j.strip_report#>>'{closedWorkingFileReverification,kind}'='closed-working-file-reverification')
      OR (NOT (j.strip_report->'closedProgressiveFiles' ? 'automaticVerification')
        AND j.engine_state='completed' AND j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' ~ '^[a-f0-9]{64}$'))
    AND NOT (j.strip_report ?| ARRAY['closedProgressiveSiblingFiles','closedProcessorFileRead',
        'historicalRawFiles','terminalRanks','postCloseRanks'])
    AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())`;
const eligible = sql`${ordinaryEligible} AND j.strip_report ? 'closedWorkingFileRead'`;

// Explicit legacy adoption is a different authority. Never admit it to the
// ordinary selector or manufacture an ordinary completion/read receipt.
const legacyRansEligible = sql`j.status='cancelled' AND j.engine_state='completed'
    AND j.engine_job_id=j.id::text AND j."ingestedAt" IS NOT NULL AND j.stripped_at IS NOT NULL
    AND j.request_payload->>'remoteSolver'='true' AND j.request_payload ? 'remoteProgressiveExecution'
    AND jsonb_typeof(j.strip_report)='object'
    AND j.strip_report->'no_op'='false'::jsonb AND j.strip_report->'kept_case_state'='false'::jsonb
    AND j.strip_report->>'marker_path' LIKE '%/jobs/'||j.id::text||'/.stripped.json'
    AND NOT (j.strip_report ?| ARRAY['closedProgressiveFiles','closedWorkingFileRead',
      'closedWorkingFileReverification','workerRetirement','closedProgressiveSiblingFiles',
      'closedProcessorFileRead','historicalRawFiles','terminalRanks','postCloseRanks'])
    AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())`;

export type LegacyClosedRansState = {
  originalStrip: { strippedAt: string; report: Record<string, unknown> };
  assignment: string;
  binding: string;
  media: WorkerRetirementMediaRow[];
  retirement: unknown;
};

// Use exact engine ids and signatures. A queue state, a count of points or an old disk receipt cannot
// grant authority. The outer job lock and attempt locks protect the final compare-and-swap.
async function readState(
  db: DB,
  job: string,
  locked = false,
  legacy = false,
): Promise<RecordState> {
  if (locked) {
    await db.execute(
      sql`SELECT id FROM sim_jobs WHERE id=${job}::uuid FOR UPDATE NOWAIT`,
    );
    await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}
      ORDER BY id FOR UPDATE NOWAIT`);
    const selectedMediaIds = registeredMediaIds(job);
    await db.execute(sql`SELECT m.id FROM ${selectedMediaIds} owned_ids
      JOIN result_media m ON m.id=owned_ids.id ORDER BY m.id FOR UPDATE OF m NOWAIT`);
    await db.execute(sql`SELECT r.id FROM results r WHERE r.id IN
      (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) ORDER BY r.id FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT c.id FROM result_classifications c WHERE c.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE (sim_job_id=${job}::uuid OR engine_job_id=${job}) AND regime='rans')
      OR c.result_id IN (SELECT result_id FROM result_attempts
        WHERE (sim_job_id=${job}::uuid OR engine_job_id=${job}) AND regime='rans') ORDER BY c.id FOR UPDATE NOWAIT`);
    if (legacy) {
      await db.execute(sql`SELECT point.id FROM sync_sweep_promise_points point
        JOIN result_attempts a ON a.airfoil_id=point.airfoil_id
          AND a.simulation_preset_revision_id=point.simulation_preset_revision_id AND a.aoa_deg=point.aoa_deg
        WHERE a.sim_job_id=${job}::uuid OR a.engine_job_id=${job}
        ORDER BY point.id FOR UPDATE OF point NOWAIT`);
      await db.execute(sql`SELECT p.id FROM sync_sweep_promises p WHERE p.id IN
        (SELECT point.promise_id FROM sync_sweep_promise_points point JOIN result_attempts a
          ON a.airfoil_id=point.airfoil_id AND a.simulation_preset_revision_id=point.simulation_preset_revision_id
            AND a.aoa_deg=point.aoa_deg WHERE a.sim_job_id=${job}::uuid OR a.engine_job_id=${job})
        ORDER BY p.id FOR UPDATE NOWAIT`);
    }
  }
  const selectedMediaIds = registeredMediaIds(job, sql`(SELECT id FROM owned)`);
  const selectedMediaRows = sql`(selected_media selected_ids JOIN result_media m ON m.id=selected_ids.id)`;
  const hasMedia = sql`EXISTS(SELECT FROM ${selectedMediaRows})`;
  const [row] = await db.execute<RecordState>(sql`WITH owned AS MATERIALIZED (
      SELECT a.id,a.result_id,a.sim_job_id,a.engine_job_id,a.regime,a.status,a.engine_case_slug,a.aoa_deg,a.cl,a.cd,a.cm,
        encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex') AS payload_sha
      FROM result_attempts a WHERE a.sim_job_id=${job}::uuid OR a.engine_job_id=${job}
    ), selected_media AS MATERIALIZED ${selectedMediaIds}, classified_pair AS MATERIALIZED (
      -- A result and its selected attempt can have separate classifications.
      -- Both records are locked and included in the binding below. A lone row,
      -- another owner or disagreement at either level must still prevent cleanup.
      -- Only explicit legacy adoption admits matching needs_urans pairs. The
      -- physical RANS, media and custody requirements below remain identical.
      SELECT a.id,bool_and(c.state='needs_urans') AS provisional FROM owned a
      JOIN result_attempts raw ON raw.id=a.id
      JOIN result_classifications c ON c.result_attempt_id=a.id OR c.result_id=a.result_id
      WHERE a.regime='rans'
      GROUP BY a.id
      HAVING count(*)=2
        AND count(*) FILTER (WHERE c.result_attempt_id=a.id AND c.result_id IS NULL)=1
        AND count(*) FILTER (WHERE c.result_id=a.result_id AND c.result_attempt_id IS NULL)=1
        AND count(DISTINCT c.state)=1
        AND count(*) FILTER (WHERE (c.state='accepted' OR (${legacy} AND c.state='needs_urans'))
          AND to_jsonb(c)->>'regime'='rans'
          AND to_jsonb(c)->>'airfoil_id'=to_jsonb(raw)->>'airfoil_id'
          AND to_jsonb(c)->>'simulation_preset_revision_id'=to_jsonb(raw)->>'simulation_preset_revision_id'
          AND (to_jsonb(c)->>'aoa_deg')::float8=a.aoa_deg
          AND to_jsonb(c)->>'superseded_by_result_id' IS NULL)=2
        AND count(DISTINCT to_jsonb(c)->>'classifier_version')=1
        AND count(to_jsonb(c)->>'classifier_version')=2
        AND (NOT ${legacy} OR bool_and(c.state<>'needs_urans') OR
          (bool_and(jsonb_typeof(to_jsonb(c)->'reasons')='array')
            AND bool_and(length(btrim(to_jsonb(c)->>'classifier_version'))>0)
            AND count(to_jsonb(c)->'reasons')=2 AND count(DISTINCT to_jsonb(c)->'reasons')=1))
    ), legacy_stale_mirror AS MATERIALIZED (
      -- releaseUnacceptedPromiseResults changes only status/source/error. An
      -- expired provisional mirror is separate from ordinary admission and
      -- never turns its immutable done attempt or classification into accepted.
      SELECT a.id FROM owned a JOIN result_attempts raw ON raw.id=a.id
      JOIN classified_pair pair ON pair.id=a.id AND pair.provisional
      JOIN results r ON r.id=a.result_id AND r.current_result_attempt_id=a.id
      JOIN sim_jobs owner ON owner.id=a.sim_job_id AND owner.engine_job_id=a.engine_job_id
      JOIN sync_sweep_promises expired ON expired.id::text=owner.request_payload->>'syncPromiseId'
      WHERE ${legacy} AND a.regime='rans' AND a.status='done'
        AND to_jsonb(r)->>'status'='stale' AND to_jsonb(r)->>'source'='queued'
        AND to_jsonb(r)->'error'='null'::jsonb AND expired.status='expired'
        AND to_jsonb(expired)->>'airfoil_id'=to_jsonb(raw)->>'airfoil_id'
        AND to_jsonb(expired)->>'simulation_preset_revision_id'=to_jsonb(raw)->>'simulation_preset_revision_id'
        AND to_jsonb(expired)#>>'{request_payload,progressiveExecutionId}'=owner.id::text
        AND to_jsonb(raw)->>'airfoil_id'=to_jsonb(owner)->>'airfoil_id'
        AND to_jsonb(raw)->>'simulation_preset_revision_id'=to_jsonb(owner)->>'simulation_preset_revision_id'
        AND (to_jsonb(owner)->'bc_ids') ? (to_jsonb(raw)->>'bc_id')
        AND r.sim_job_id=a.sim_job_id AND r.engine_job_id=a.engine_job_id AND r.engine_case_slug=a.engine_case_slug
        AND to_jsonb(r)->>'airfoil_id'=to_jsonb(raw)->>'airfoil_id'
        AND to_jsonb(r)->>'bc_id'=to_jsonb(raw)->>'bc_id'
        AND to_jsonb(r)->>'simulation_preset_revision_id'=to_jsonb(raw)->>'simulation_preset_revision_id'
        AND to_jsonb(r)->'aoa_deg'=to_jsonb(raw)->'aoa_deg'
        AND to_jsonb(r)->>'regime'='rans' AND to_jsonb(r)->>'fidelity'='rans'
        AND raw.evidence_payload->>'fidelity'='rans'
        AND to_jsonb(r)->'unsteady'='false'::jsonb AND to_jsonb(r)->'stalled'='false'::jsonb
        AND to_jsonb(r)->'converged'='true'::jsonb AND to_jsonb(r)->>'method_key'='openfoam.rans'
        AND to_jsonb(r)->'cl'=to_jsonb(raw)->'cl' AND to_jsonb(r)->'cd'=to_jsonb(raw)->'cd'
        AND to_jsonb(r)->'cm'=to_jsonb(raw)->'cm'
        AND a.cl>'-Infinity'::float8 AND a.cl<'Infinity'::float8
        AND a.cd>'-Infinity'::float8 AND a.cd<'Infinity'::float8
        AND a.cm>'-Infinity'::float8 AND a.cm<'Infinity'::float8
        AND NOT EXISTS(SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises active
          ON active.id=point.promise_id AND active.status='active'
          WHERE point.airfoil_id::text=to_jsonb(raw)->>'airfoil_id'
            AND point.simulation_preset_revision_id::text=to_jsonb(raw)->>'simulation_preset_revision_id'
            AND point.aoa_deg=raw.aoa_deg
            AND point.status='active')
    ), noncurrent_custody AS MATERIALIZED (
      SELECT a.id FROM owned a WHERE NOT ${legacy} AND ${noncurrentFastRansCustodySql(sql`a.id`)}
    ), original AS MATERIALIZED (
      SELECT ar.sim_job_id,ar.point_content_signature,ar.brokered_upload_id,h.result_attempt_id,ar.receipt,h.receipt AS hub,
        r.completed_at FROM progressive_worker_archive_receipts ar
      LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
      LEFT JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
      WHERE ar.sim_job_id=${job}::uuid
    ) SELECT j.strip_report->'closedProgressiveFiles' AS saved,
      j.strip_report->'closedWorkingFileRead' AS indexed,
      j.strip_report->${legacy ? 'legacyClosedRansRetirement' : 'workerRetirement'}::text AS retirement,
      j.strip_report->'closedWorkingFileReverification' AS reverification,
      ${legacy ? sql`jsonb_build_object('strippedAt',j.stripped_at::text,'report',j.strip_report-'legacyClosedRansRetirement') AS "originalStrip",
        j.request_payload#>>'{remoteProgressiveExecution,contentSignature}' AS assignment,` : sql``}
      COALESCE((SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM ${selectedMediaRows}),'[]'::jsonb) AS media,
      encode(sha256(convert_to((jsonb_build_array(j.request_payload,p.id,p.status,s.instance_id,p.registered_solver_id,
        s.upstream_base_url,(SELECT jsonb_agg(to_jsonb(o) ORDER BY o.id) FROM owned o),
        (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature) FROM original a),
        (SELECT jsonb_agg(jsonb_build_array(w.sequence,w.content_signature,w.assignment_signature,
          w.stopped_engine_job_id) ORDER BY w.sequence) FROM progressive_worker_reports w WHERE w.sim_job_id=j.id)
      ) || CASE WHEN ${hasMedia} THEN jsonb_build_array(
        (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM ${selectedMediaRows}),
        (SELECT jsonb_agg((jsonb_build_array(raw.id,to_jsonb(raw)->'valid_for_polar',to_jsonb(raw)->'converged',to_jsonb(raw)->'source')
          || CASE WHEN raw.regime='rans' THEN jsonb_build_array(to_jsonb(raw)->'method_key',to_jsonb(raw)->'stalled',
            to_jsonb(raw)->'unsteady',to_jsonb(raw)->'error',
            (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c
              WHERE c.result_attempt_id=raw.id OR c.result_id=raw.result_id)) ELSE '[]'::jsonb END) ORDER BY raw.id)
          FROM result_attempts raw WHERE raw.id IN (SELECT id FROM owned)),
        (SELECT jsonb_agg(jsonb_build_array(r.id,r.current_result_attempt_id,to_jsonb(r)->'status') ORDER BY r.id)
          FROM results r WHERE r.id IN (SELECT result_id FROM owned))) ELSE '[]'::jsonb END
        || CASE WHEN EXISTS(SELECT FROM legacy_stale_mirror) OR EXISTS(SELECT FROM noncurrent_custody) THEN jsonb_build_array(
          to_jsonb(j)->'airfoil_id',to_jsonb(j)->'simulation_preset_revision_id',to_jsonb(j)->'bc_ids',to_jsonb(p),
          (SELECT jsonb_agg(jsonb_build_array(raw.id,encode(sha256(convert_to(to_jsonb(raw)::text,'UTF8')),'hex')) ORDER BY raw.id)
            FROM result_attempts raw WHERE raw.id IN (SELECT id FROM owned)),
          (SELECT jsonb_agg(jsonb_build_array(r.id,encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex')) ORDER BY r.id)
            FROM results r WHERE r.id IN (SELECT result_id FROM owned)))
          ELSE '[]'::jsonb END)::text,'UTF8')),'hex') AS binding
    FROM sim_jobs j
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
      AND s.upstream_base_url=p.source_base_url AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
    WHERE j.id=${job}::uuid AND ${legacy ? legacyRansEligible : eligible} AND p.status IN ('cancelled','expired')
      AND NOT s.remote_solver_transfer_paused
      ${legacy ? sql`AND EXISTS(SELECT FROM owned)
        AND NOT EXISTS(SELECT FROM result_media_storage_bindings b JOIN ${selectedMediaRows} ON b.result_media_id=m.id)
        AND NOT EXISTS(SELECT FROM result_media_storage_uploads u JOIN ${selectedMediaRows} ON u.result_media_id=m.id)
        AND NOT EXISTS(SELECT FROM owned a WHERE a.regime IS DISTINCT FROM 'rans' OR a.status IS DISTINCT FROM 'done'
          OR (NOT EXISTS(SELECT FROM classified_pair p WHERE p.id=a.id)
            AND NOT EXISTS(SELECT FROM result_classifications c WHERE c.result_attempt_id=a.id
              AND c.result_id=a.result_id AND c.state='accepted'))
          OR (SELECT count(*) FROM result_media m WHERE m.result_attempt_id=a.id AND m.result_id=a.result_id)<>8
          OR (SELECT count(DISTINCT m.field) FROM result_media m WHERE m.result_attempt_id=a.id AND m.result_id=a.result_id)<>8)
        AND NOT EXISTS(SELECT FROM ${selectedMediaRows} WHERE
          (m.kind IS DISTINCT FROM 'image' OR m.role IS DISTINCT FROM 'instantaneous'
           OR m.mime_type IS DISTINCT FROM 'image/png'
           OR (m.storage_key LIKE '%/scaled_media/%' AND m.storage_key !~
             ('^jobs/'||j.id::text||'/cases/[^/]+/a[0-9]+/evidence/scaled_media/default_v1_zoom2/v8/[^/]+$'))
           OR m.field IS NULL OR m.field NOT IN ('vorticity','turbulent_viscosity','turbulent_kinetic_energy','velocity_x',
             'velocity_y','pressure','pressure_coefficient','velocity_magnitude')))` : sql``}
      AND NOT EXISTS(SELECT FROM owned a WHERE a.sim_job_id IS DISTINCT FROM j.id
        OR a.engine_job_id IS DISTINCT FROM j.engine_job_id
        OR (a.regime IS DISTINCT FROM 'urans' AND NOT (a.regime IS NOT DISTINCT FROM 'rans'
          AND ${hasMedia} AND a.status IS NOT DISTINCT FROM 'done'
          AND EXISTS(SELECT FROM result_attempts raw WHERE raw.id=a.id
            AND to_jsonb(raw)->'valid_for_polar'='true'::jsonb AND to_jsonb(raw)->'converged'='true'::jsonb
            AND to_jsonb(raw)->'source'='"solved"'::jsonb AND to_jsonb(raw)->'method_key'='"openfoam.rans"'::jsonb
            AND to_jsonb(raw)->'stalled'='false'::jsonb AND to_jsonb(raw)->'unsteady'='false'::jsonb
            AND to_jsonb(raw)->'error'='null'::jsonb)
          AND (EXISTS(SELECT FROM noncurrent_custody custody WHERE custody.id=a.id) OR (
          EXISTS(SELECT FROM results r WHERE r.id=a.result_id AND r.current_result_attempt_id=a.id
            AND r.sim_job_id=a.sim_job_id AND r.engine_job_id=a.engine_job_id AND r.engine_case_slug=a.engine_case_slug
            AND (to_jsonb(r)->>'status'='done' OR EXISTS(SELECT FROM legacy_stale_mirror mirror WHERE mirror.id=a.id)))
          AND (EXISTS(SELECT FROM classified_pair p WHERE p.id=a.id)
            OR NOT EXISTS(SELECT FROM result_classifications c WHERE (c.result_attempt_id=a.id OR c.result_id=a.result_id)
              AND (c.state IS DISTINCT FROM 'accepted' OR c.result_id IS DISTINCT FROM a.result_id
                OR c.result_attempt_id IS DISTINCT FROM a.id)))))))
        OR (a.status IS DISTINCT FROM 'failed' AND NOT (${hasMedia} AND a.status='done'
          AND EXISTS(SELECT FROM result_attempts raw WHERE raw.id=a.id AND to_jsonb(raw)->>'valid_for_polar'='true'
            AND to_jsonb(raw)->>'converged'='true' AND to_jsonb(raw)->>'source'='solved')
          AND (EXISTS(SELECT FROM noncurrent_custody custody WHERE custody.id=a.id)
            OR EXISTS(SELECT FROM results r WHERE r.id=a.result_id AND r.current_result_attempt_id=a.id
            AND (to_jsonb(r)->>'status'='done' OR EXISTS(SELECT FROM legacy_stale_mirror mirror WHERE mirror.id=a.id)))))))
      AND EXISTS(SELECT FROM owned)
      AND NOT EXISTS(SELECT FROM original WHERE hub IS NULL OR completed_at IS NULL)
      AND NOT EXISTS(SELECT FROM owned a FULL JOIN original b ON b.result_attempt_id=a.id
        WHERE b.result_attempt_id IS NULL OR a.id IS NULL)
      AND (SELECT count(*) FROM original)=(SELECT count(*) FROM owned)
      AND NOT EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id AND w.acknowledged_at IS NULL)
      AND EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id AND w.stopped_engine_job_id=j.engine_job_id)
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c
        WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.status IN ${live} AND
        (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.engine_job_id))
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts ca WHERE ca.sim_job_id=j.id AND ca.outcome='running')
      AND NOT EXISTS(SELECT FROM sim_urans_requests u JOIN results r ON r.id=u.continue_from_result_id
        WHERE u.state IN ${live} AND r.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_precalc_obligation_attempts o JOIN sim_precalc_obligations v ON v.id=o.obligation_id
        WHERE o.result_attempt_id IN (SELECT id FROM owned) AND v.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue v WHERE v.latest_result_attempt_id IN (SELECT id FROM owned)
        AND v.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM ${selectedMediaRows} WHERE NOT EXISTS
        (SELECT FROM owned a WHERE a.id=m.result_attempt_id AND a.result_id=m.result_id))
      AND (NOT ${hasMedia} OR (j.engine_state='completed'
        AND (${legacy} OR j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' ~ '^[a-f0-9]{64}$')
        AND EXISTS(SELECT FROM owned WHERE status='done')
        AND NOT EXISTS(SELECT FROM result_attempts raw WHERE raw.id IN (SELECT id FROM owned)
          AND raw.status='failed' AND to_jsonb(raw)->>'valid_for_polar' IS DISTINCT FROM 'false')
        AND NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_attempt_id IN (SELECT id FROM owned)
          AND (repair.state IN ('pending','running','retry_wait') OR repair.claim_expires_at>clock_timestamp()))
        AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id
          AND h.receipt->>'storageOnly' IS DISTINCT FROM 'false')))
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines WHERE engine_job_id=${job})
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines WHERE engine_job_id=${job})
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives WHERE sim_job_id=j.id)
      AND (j.strip_report->'closedProgressiveFiles' ? 'automaticVerification' OR (
        (${hasMedia} OR (NOT EXISTS(SELECT FROM owned a JOIN result_attempts raw ON raw.id=a.id WHERE raw.valid_for_polar IS DISTINCT FROM false)
          AND NOT EXISTS(SELECT FROM results r WHERE r.current_result_attempt_id IN (SELECT id FROM owned))))
        AND NOT EXISTS(SELECT FROM result_media_repairs r WHERE r.result_attempt_id IN (SELECT id FROM owned)
          AND (r.state IN ('pending','running','retry_wait') OR r.claim_expires_at>clock_timestamp()))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions r WHERE r.result_attempt_id IN (SELECT id FROM owned)
          AND r.requested_action='continue_exact_case' AND r.state IN ('pending','routing','routed','waiting','blocked'))
        AND NOT EXISTS(SELECT FROM legacy_urans_archive_gap_recovery_actions r WHERE r.result_attempt_id IN (SELECT id FROM owned)
          AND r.state IN ('pending','routing'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans r WHERE r.parent_job_id=j.id)))`);
  if (legacy) {
    if (!row || !sha.test(row.binding)) throw Error("No settled legacy RANS adoption authority");
    return row;
  }
  if (
    !row ||
    !sha.test(row.binding) ||
    !sha.test(row.saved?.planSha256) ||
    !sha.test(row.saved.scientificSha256) ||
    !row.indexed?.sources?.length ||
    row.indexed.sources.length !== row.saved.verifiedArchives ||
    !sha.test(row.indexed.assignment)
  )
    throw Error("No settled worker retirement authority");
  if (row.saved.automaticVerification) {
    if (
      !sha.test(row.saved.automaticVerification.restoreSha256) ||
      !row.saved.automaticVerification.owner
    )
      throw Error("No settled worker retirement authority");
  } else if (!row.media.length) {
    const r = row.reverification;
    const digest = (value: unknown) =>
      createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");
    if (
      !r ||
      r.version !== 1 ||
      r.kind !== "closed-working-file-reverification" ||
      r.ordinaryReceiptSha256 !== digest(row.saved) ||
      r.workingReadSha256 !== digest(row.indexed) ||
      r.planSha256 !== row.saved.planSha256 ||
      r.scientificSha256 !== row.saved.scientificSha256 ||
      r.files !== row.saved.files ||
      r.bytes !== row.saved.bytes ||
      r.verifiedArchives !== row.saved.verifiedArchives ||
      !sha.test(r.restoreSha256) ||
      !r.owner ||
      !["jobs", "job", "lock"].every((key) => {
        const value = r.owner[key as keyof ClosedProgressiveNativeOwner];
        return (
          Array.isArray(value) &&
          value.length === 2 &&
          value.every((part) => typeof part === "string")
        );
      }) ||
      !r.hub ||
      r.hub.version !== 1 ||
      r.hub.executionId !== job ||
      r.hub.assignmentSignature !== row.indexed.assignment ||
      ![
        r.hub.epochId,
        r.hub.campaignId,
        r.hub.generationId,
        r.hub.planRevisionId,
        r.hub.workerInstance,
        r.hub.solverId,
        r.hub.promiseId,
      ].every((value) => typeof value === "string" && uuid.test(value)) ||
      !Number.isFinite(Date.parse(r.verifiedAt)) ||
      !Number.isFinite(Date.parse(r.hub.checkedAt))
    )
      throw Error("No exact historical working-file re-verification authority");
  }
  return row;
}

function binding({ saved, indexed, binding, reverification }: RecordState) {
  return createHash("sha256")
    .update(
      canonicalAnalysisJson({
        saved,
        indexed,
        binding,
        ...(!saved.automaticVerification ? { reverification } : {}),
      }),
    )
    .digest("hex");
}

/** Target row and FK-parent locks only. No relation-wide locks or remote IO. */
export async function readLegacyClosedRansState(db: DB, job: string, locked = false): Promise<LegacyClosedRansState> {
  if (locked) {
    await readState(db, job, true, true);
    await db.execute(sql`SELECT id FROM sync_api_settings WHERE id=1 FOR SHARE NOWAIT`);
    await db.execute(sql`SELECT id FROM sync_sweep_promises WHERE id::text IN
      (SELECT request_payload->>'syncPromiseId' FROM sim_jobs WHERE id=${job}::uuid) FOR UPDATE NOWAIT`);
    for (const table of ["progressive_worker_reports", "progressive_worker_evidence_attempts",
      "progressive_worker_archive_receipts", "progressive_worker_archive_reclaims", "progressive_worker_hub_receipts",
      "progressive_worker_evidence_delivery_claims", "progressive_cfd_attempts", "progressive_historical_raw_archives"])
      await db.execute(sql`SELECT 1 FROM ${sql.identifier(table)} WHERE sim_job_id=${job}::uuid FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT id FROM sim_jobs WHERE parent_job_id=${job}::uuid
      OR request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${job} FOR UPDATE NOWAIT`);
    for (const table of ["solver_evidence_artifacts", "result_media_repairs", "result_interpretation_recovery_actions",
      "legacy_urans_archive_gap_recovery_actions"])
      await db.execute(sql`SELECT 1 FROM ${sql.identifier(table)} WHERE result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT id FROM field_render_cache WHERE result_id IN
      (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT id FROM remote_asset_references WHERE result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job})
      OR local_storage_key LIKE ${`jobs/${job}/%`} OR cached_storage_key LIKE ${`jobs/${job}/%`} FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM progressive_cfd_budget_extensions WHERE source_result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM progressive_cfd_evidence WHERE result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM sim_urans_requests WHERE continue_from_result_id IN
      (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM sim_precalc_obligation_attempts WHERE result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM sim_precalc_obligations WHERE id IN (SELECT obligation_id FROM sim_precalc_obligation_attempts
      WHERE result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job})) FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM sim_urans_verify_queue WHERE latest_result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}) FOR UPDATE NOWAIT`);
    for (const table of ["solver_evidence_incomplete_quarantines", "solver_evidence_orphan_quarantines"])
      await db.execute(sql`SELECT 1 FROM ${sql.identifier(table)} WHERE engine_job_id=${job} FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT 1 FROM progressive_cfd_recovery_plans WHERE parent_job_id=${job}::uuid FOR UPDATE NOWAIT`);
  }
  const raw = await readState(db, job, false, true) as unknown as LegacyClosedRansState;
  if (!raw.originalStrip || !raw.originalStrip.strippedAt || !raw.originalStrip.report ||
      !sha.test(raw.assignment) || raw.media.length < 8 || raw.media.length > 256)
    throw Error("No settled legacy RANS adoption authority");
  return {originalStrip:raw.originalStrip,assignment:raw.assignment,binding:raw.binding,
    media:raw.media,retirement:raw.retirement};
}

async function released(
  db: DB,
  job: string,
  snapshot: RecordState,
  signal: AbortSignal,
  prepareMissingOriginals = false,
) {
  const actual = await inRetirementPhase("checkpoint", () => assertRegisteredCheckpointReleased(db, job, signal));
  if (!actual || actual !== snapshot.indexed.assignment)
    throw retirementFailure("checkpoint", "checkpoint-held", "Checkpoint authority changed");
  if (snapshot.media.length) {
    // The hub applies current/retained campaign and epoch authority to the
    // original source, independently of display assets or a worker cache.
    try {
      await readCurrentWorkerOriginalMediaCustody(db, job, snapshot.media[0]!.id, signal);
    } catch (error) {
      // Only a new APPLY may reach the authoritative create-only upload gate.
      // Preview, replay and recovery still require existing acknowledgement.
      if (
        !prepareMissingOriginals ||
        !allowsWorkerOriginalMediaPreparation(error)
      )
        throw error;
    }
  } else if (!snapshot.saved.automaticVerification) {
    const previous = snapshot.reverification!.hub;
    const current = await inRetirementPhase("checkpoint", () => affirmClosedWorkingFileEpoch(
      db,
      job,
      previous,
      signal,
    ));
    const identity = ({ checkedAt: _at, ...value }: typeof current) => value;
    if (!isDeepStrictEqual(identity(current), identity(previous)))
      throw retirementFailure("checkpoint", "checkpoint-held", "Historical working-file epoch authority changed");
  }
}

async function fenced<T>(
  db: DB,
  job: string,
  prior: RecordState,
  timeout: number,
  signal: AbortSignal,
  mutate: (tx: DB) => Promise<T>,
) {
  return inRetirementPhase("authorization", () => withInitialRetentionFenceRetry(
    db,
    signal,
    timeout,
    async (tx) => {
      await lockClosedWorkingFileReverification(tx);
    },
    async (tx) => {
      const fresh = await readState(tx, job, true);
      if (!isDeepStrictEqual(fresh, prior))
        throw retirementFailure("authorization", "source-changed", "Worker custody or ownership changed");
      return mutate(tx);
    },
  ));
}

async function persist(
  tx: DB,
  job: string,
  value: NonNullable<RecordState["retirement"]>,
) {
  const rows = await tx.execute(sql`UPDATE sim_jobs SET strip_report =
    (strip_report - 'workerRetirementRetry') || jsonb_build_object('workerRetirement',${JSON.stringify(value)}::jsonb)
    WHERE id=${job}::uuid RETURNING id`);
  if (rows.length !== 1) throw Error("Worker retirement write lost its job");
}

/**
 * Restore each original through the registered hub. No SQL lock spans cloud I/O.
 * Commit the exact authority before the filesystem change. Recoveries can finish
 * an interrupted unlink, but cannot start another one without a fresh replay.
 */
async function retireClosedWorkerJobInternal(
  db: DB,
  job: string,
  options: Options,
  measure: MeasureRetention = unmeasuredRetention,
): Promise<Receipt> {
  const { action, signal, timeoutMs } = options;
  if (
    configuredDeploymentRole() !== "remote-solver" ||
    !uuid.test(job) ||
    !["preview", "apply", "recover"].includes(action) ||
    !isAbsolute(options.volume) ||
    !Number.isSafeInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > 120_000 ||
    (options.plan !== undefined && !sha.test(options.plan))
  )
    throw Error("Invalid worker retirement scope");
  signal.throwIfAborted();
  const prior = await measure("ownership", () => inRetirementPhase("local-ownership", () => db.transaction(async (raw) => {
    await raw.execute(
      sql`SELECT set_config('statement_timeout',${String(timeoutMs)},true),set_config('jit','off',true)`,
    );
    return readState(raw as unknown as DB, job);
  })));
  const { saved, indexed, retirement } = prior;
  if (
    options.ordinaryPlan !== undefined &&
    saved.planSha256 !== options.ordinaryPlan
  )
    throw Error("Ordinary receipt changed before retirement");
  const authority = binding(prior);
  if (
    retirement &&
    (!authentic(retirement, job) ||
      retirement.authority !== authority ||
      retirement.state !== "authorized" ||
      retirement.status !== "planned" ||
      (options.plan && retirement.plan !== options.plan))
  )
    throw Error("Retirement authority changed or already settled");
  const fileProof = saved.automaticVerification ?? prior.reverification;
  const packet: Packet = {
    job,
    action,
    owner: fileProof?.owner ?? retirement?.originalMediaOwner,
    ordinaryPlan: saved.planSha256,
    selectedMediaInventory: prior.media.filter(row => row.storage_key.includes("/scaled_media/")).map(row => ({
      mediaId: row.id, path: row.storage_key, sha256: row.sha256, byteSize: Number(row.byte_size),
      mimeType: row.mime_type, remoteResultId: row.result_id, remoteAttemptId: row.result_attempt_id,
    })),
  };
  // Old native readers reject an unknown kind before any detach, including on
  // recovery. They must never silently ignore the selected-rendition proofs.
  if (packet.selectedMediaInventory?.length) packet.kind = "ordinary-native-selected-media-v1";
  if (
    retirement &&
    prior.media.length &&
    (!retirement.originalMedia?.length ||
      !isClosedProgressiveNativeOwner(retirement.originalMediaOwner) ||
      !sha.test(retirement.originalMediaRestoreSha256 ?? ""))
  )
    throw Error("Missing original media retirement authority");
  let workingPaths: string[] | undefined;
  const prepareMissingOriginals = action === "apply" && !retirement;
  const checkRelease = (prepare = false) => measure("releaseCheck", () => released(db, job, prior, signal, prepare));
  await checkRelease(prepareMissingOriginals);
  let authorization = retirement;
  if (action === "recover") {
    if (!retirement || retirement.plan !== options.plan)
      throw Error("Missing durable retirement authorization");
    if (prior.media.length) {
      const prepared = await measure("media", () => inRetirementPhase("source", () => prepareWorkerRetirementDualMedia(
        db,
        job,
        { rows: prior.media, prior: retirement.originalMedia, selectedPrior: retirement.selectedMedia,
          aggregate: { planSha256: saved.planSha256, scientificSha256: saved.scientificSha256,
            mediaSha256: saved.mediaSha256! }, signal, measure },
      )));
      packet.originalMedia = prepared.originalMedia;
      packet.selectedMedia = prepared.selectedMedia;
    }
  } else {
    const peer = new RetentionFiles(options.volume, signal);
    const replay = await measure("archiveReplay", () => inRetirementPhase("archive-replay", () => closedProgressiveJob(
      db,
      {
        restoreArchive(id, manifest, remote, body, nativeSignal) {
          return peer.restoreArchive(id, manifest, remote, body, nativeSignal, encoded => {
            const upload = manifest.brokeredUploadId;
            const times = packet.ransTimes ??= {};
            if (id !== job || !upload || !uuid.test(upload) || times[upload] !== undefined)
              throw Error("Ambiguous archived steady time owner");
            times[upload] = encoded;
          }, proof => {
            if (id !== job || !uuid.test(proof.upload) || packet.finiteD)
              throw Error("Ambiguous finite D retirement owner");
            packet.finiteD = proof;
          });
        },
        async reclaimClosedProgressiveFiles(
          id,
          manifests,
          expected,
          reads,
          nativeSignal,
        ) {
          if (
            packet.manifests ||
            id !== job ||
            expected !== undefined ||
            reads?.length
          )
            throw Error("Retirement requires one read-only replay");
          packet.manifests = manifests;
          return peer.reclaimClosedProgressiveFiles(
            job,
            manifests,
            undefined,
            undefined,
            nativeSignal,
          );
        },
      },
      job,
      {
        now: new Date(),
        ageMs: 0,
        timeoutMs,
        signal,
        inspect: true,
        verifyCompleted: true,
        registerCompletedRead: true,
        automatic: Boolean(saved.automaticVerification),
        keepMedia: Boolean(saved.mediaSha256),
        expectedPlan: saved.planSha256,
        expectedScientificSha256: saved.scientificSha256,
        expectedMediaSha256: saved.mediaSha256,
        expectedNativeOwner: fileProof?.owner,
        expectedRestoreSha256: saved.automaticVerification?.restoreSha256,
        prepareFrameCustody: (id, points, frameSignal) =>
          prepareClosedFrameImageCustody(db, id, options.volume, points, frameSignal),
      },
    )));
    if (
      !("workingRead" in replay) ||
      !isDeepStrictEqual(replay.workingRead, indexed) ||
      replay.scientificSha256 !== saved.scientificSha256 ||
      replay.mediaSha256 !== saved.mediaSha256 ||
      !replay.plan.replayed ||
      replay.plan.plan !== saved.planSha256 ||
      replay.plan.files !== saved.files ||
      replay.plan.bytes !== saved.bytes ||
      (packet.owner !== undefined &&
        !isDeepStrictEqual(replay.plan.nativeOwner, packet.owner)) ||
      !isClosedProgressiveNativeOwner(replay.plan.nativeOwner) ||
      !packet.manifests ||
      packet.manifests.length !== saved.verifiedArchives ||
      replay.readbacks.length !== saved.verifiedArchives ||
      !replay.readbacks.every((r) => r.restored) ||
      replay.points.length !== saved.verifiedArchives ||
      (packet.finiteD && (replay.points.length !== 1 || replay.points[0]?.pointSignature !== packet.finiteD.pointSignature)) ||
      replay.points.some(
        (p) =>
          (!prior.media.length
            ? p.status !== "failed"
            : !["done", "failed"].includes(p.status ?? "")) ||
          (p.regime !== "urans" &&
            !(prior.media.length && p.regime === "rans" && p.status === "done")),
      ) ||
      (prior.media.length > 0 &&
        !replay.points.some((p) => p.status === "done"))
    )
      throw Error(
        "Completed archive or scientific identity differs from registered custody",
      );
    if (
      !saved.automaticVerification &&
      !prior.media.length &&
      createHash("sha256")
        .update(
          canonicalAnalysisJson(
            replay.readbacks.map(
              ({ verifiedAt: _at, ...identity }) => identity,
            ),
          ),
        )
        .digest("hex") !== fileProof!.restoreSha256
    )
      throw Error(
        "Historical working-file restore differs from its independent receipt",
      );
    packet.owner = replay.plan.nativeOwner;
    packet.readbacks = replay.readbacks;
    if (prior.media.length) {
      if (!replay.plan.mediaFiles)
        throw Error("Missing native original media inventory");
      const prepared = await measure("media", () => inRetirementPhase("source", () => prepareWorkerRetirementDualMedia(
        db,
        job,
        {
          rows: prior.media,
          files: replay.plan.mediaFiles,
          points: replay.points,
          prior: retirement?.originalMedia,
          selectedPrior: retirement?.selectedMedia,
          aggregate: { planSha256: saved.planSha256, scientificSha256: saved.scientificSha256,
            mediaSha256: saved.mediaSha256! },
          ...(prepareMissingOriginals
            ? { transfer: { mediaRoot: options.volume } }
            : {}),
          signal, measure,
        },
      )));
      packet.originalMedia = prepared.originalMedia;
      packet.selectedMedia = prepared.selectedMedia;
      const restored = createHash("sha256")
        .update(
          canonicalAnalysisJson(
            replay.readbacks.map(
              ({ verifiedAt: _at, ...identity }) => identity,
            ),
          ),
        )
        .digest("hex");
      if (
        retirement?.originalMediaRestoreSha256 &&
        retirement.originalMediaRestoreSha256 !== restored
      )
        throw Error(
          "Scientific archive restore differs from original media authority",
        );
    } else if (
      replay.plan.mediaFiles?.some((f) => !f.path.includes("/scaled_media/"))
    ) {
      throw Error("Original media has no exact worker row or custody receipt");
    }
    workingPaths = replay.plan.workingPaths;
    const preview = await measure("preview", () => native(options, { ...packet, action: "preview" }));
    if (
      (options.plan && preview.plan !== options.plan) ||
      (retirement &&
        (preview.plan !== retirement.plan ||
          preview.files !== retirement.files ||
          preview.allocatedBytes !== retirement.allocatedBytes))
    )
      throw Error("Physical retirement plan changed");
    await checkRelease();
    if (action === "preview") return preview;
    if (!authorization) {
      const intent = {
        ...preview,
        authority,
        state: "authorized" as const,
        authorizedAt: new Date().toISOString(),
        ...(options.queueLane ? { queueLane: options.queueLane } : {}),
        ...(packet.originalMedia
          ? {
              originalMedia: packet.originalMedia.map((p) => p.receipt),
              ...(packet.selectedMedia?.length ? {
                selectedMedia: packet.selectedMedia.map(p => p.receipt),
              } : {}),
              originalMediaOwner: packet.owner,
              originalMediaRestoreSha256: createHash("sha256")
                .update(
                  canonicalAnalysisJson(
                    replay.readbacks.map(
                      ({ verifiedAt: _at, ...identity }) => identity,
                    ),
                  ),
                )
                .digest("hex"),
            }
          : {}),
      };
      await measure("authorize", () => fenced(db, job, prior, timeoutMs, signal, (tx) => persist(tx, job, intent)));
      authorization = intent;
    }
  }
  if (!authorization) throw Error("Retirement has no durable authorization");
  const pinned = authorization;
  await checkRelease();
  const expected = { ...prior, retirement: pinned };
  const result = await measure("remove", () => native(options, {
    ...packet, plan: pinned.plan, files: pinned.files, allocatedBytes: pinned.allocatedBytes,
  }, detach => fenced(db, job, expected, timeoutMs, signal, async tx => {
    if ((!saved.automaticVerification || prior.media.length) && workingPaths)
      await assertWorkingPathsUnreferenced(tx, job, workingPaths);
    await detach(async () => { await tx.execute(sql`SELECT 1`); });
  })));
  if (result.files !== pinned.files || result.allocatedBytes !== pinned.allocatedBytes)
    throw Error("Retirement result does not match the authorized tree");
  // A lost reply leaves the durable authorization for recovery. Only a
  // verified native removal can turn it into a completed receipt.
  return fenced(db, job, expected, timeoutMs, signal, async tx => {
    await persist(tx, job, {
      ...pinned, ...result, state: "removed", removedAt: new Date().toISOString(),
    });
    return result;
  });
}

let workerRetentionTail: Promise<void> = Promise.resolve();

/** Serialize archive/native exchanges across every automatic and manual lane. */
async function withWorkerRetentionSlot<T>(
  signal: AbortSignal,
  task: () => Promise<T>,
): Promise<T> {
  const previous = workerRetentionTail;
  let release!: () => void;
  const turn = new Promise<void>((resolve) => {
    release = resolve;
  });
  workerRetentionTail = previous.then(() => turn);
  await previous;
  try {
    signal.throwIfAborted();
    return await task();
  } finally {
    release();
  }
}

export async function retireClosedWorkerJob(
  db: DB,
  job: string,
  options: Options,
): Promise<Receipt> {
  return withWorkerRetentionSlot(options.signal, () =>
    withClosedWorkerRetentionLease(
      options.retentionSql,
      job,
      options.signal,
      () => retireClosedWorkerJobInternal(db, job, options),
    ),
  );
}

type WorkerRetentionReceipt = Receipt | ClosedWorkingFileReverificationReceipt | ClosedWorkingFileReadReceipt;
type WorkerRetentionLane = "reverify" | "retire" | "read";
let nextWorkerRetentionLane: WorkerRetentionLane = "reverify";

/** Cheap ownership/settlement filters precede the registrar's full signed read. */
async function findNextClosedWorkingFileRead(db: DB) {
  const [candidate] = await db.transaction(async (tx) => {
    await tx.execute(sql`SELECT set_config('statement_timeout','8000',true),set_config('jit','off',true)`);
    // Extract the continuation key once per live job. With many closed
    // candidates a nested loop otherwise detoasts every live payload for each
    // candidate. The single-job ownership checks still run again before use.
    return tx.execute<{job: string; plan: string}>(sql`WITH live_edges AS MATERIALIZED (
        SELECT child.parent_job_id,child.request_payload#>>'{engineRequest,continue_from,engine_job_id}' AS previous_engine
        FROM sim_jobs child WHERE child.status IN ${live}
      ) SELECT j.id::text AS job,
        j.strip_report#>>'{closedProgressiveFiles,planSha256}' AS plan
      FROM sim_jobs j
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
        AND p.source_base_url=s.upstream_base_url AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
      WHERE ${ordinaryEligible} AND j.engine_state='completed'
        AND j.strip_report#>>'{closedProgressiveFiles,planSha256}' ~ '^[a-f0-9]{64}$'
        AND j.strip_report#>>'{closedProgressiveFiles,scientificSha256}' ~ '^[a-f0-9]{64}$'
        AND j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' ~ '^[a-f0-9]{64}$'
        AND NOT (j.strip_report ? 'closedWorkingFileRead')
        AND NOT (j.strip_report ? 'workerRetirement')
        AND p.status IN ('cancelled','expired') AND NOT s.remote_solver_transfer_paused
        AND (j.strip_report#>>'{closedWorkingFileReadRetry,plan}' IS DISTINCT FROM
          j.strip_report#>>'{closedProgressiveFiles,planSha256}'
          OR coalesce((j.strip_report#>>'{closedWorkingFileReadRetry,after}')::timestamptz,'-infinity')<=clock_timestamp())
        AND coalesce((j.strip_report#>>'{closedProgressiveFiles,retryAfter}')::timestamptz,'-infinity')<=clock_timestamp()
        AND NOT EXISTS(SELECT FROM live_edges e WHERE e.parent_job_id=j.id OR e.previous_engine=j.engine_job_id)
        AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
        AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
        AND NOT EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id AND w.acknowledged_at IS NULL)
        AND EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id AND w.stopped_engine_job_id=j.engine_job_id)
        AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
        AND EXISTS(SELECT FROM progressive_worker_archive_receipts a WHERE a.sim_job_id=j.id)
        AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts a
          LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
          LEFT JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
          WHERE a.sim_job_id=j.id AND (h.sim_job_id IS NULL OR r.completed_at IS NULL))
      ORDER BY CASE WHEN j.strip_report#>>'{closedWorkingFileReadRetry,plan}'=
          j.strip_report#>>'{closedProgressiveFiles,planSha256}'
        THEN coalesce((j.strip_report#>>'{closedWorkingFileReadRetry,attemptedAt}')::timestamptz,'-infinity')
        ELSE '-infinity'::timestamptz END,
        coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt") NULLS FIRST,j.id LIMIT 1`);
  });
  return candidate && uuid.test(candidate.job) && sha.test(candidate.plan) ? candidate : null;
}

async function findNextWorkerRetirement(db: DB) {
  return db.transaction(async (tx) => {
    await tx.execute(
      sql`SELECT set_config('statement_timeout','8000',true),set_config('jit','off',true)`,
    );
    return tx.execute<{
      id: string;
      authorization: string | null;
      ordinary: string;
      queueLane: WorkerRetirementQueueLane;
    }>(sql`WITH queued AS MATERIALIZED (
      -- Keep the durable turn, never spool a removed job's entire tree of
      -- original and selected receipts into both materialized queues.
      SELECT j.id,j.strip_report ? 'workerRetirement' AS has_retirement,
        j.strip_report#>>'{workerRetirement,state}' AS retirement_state,
        j.strip_report#>>'{workerRetirement,authorizedAt}' AS authorized_at,
        j.strip_report#>>'{workerRetirement,queueLane}' AS retirement_lane,
        j.strip_report#>>'{workerRetirement,plan}' AS "authorization",
        j.strip_report->'workerRetirementRetry' AS retry,
        j.strip_report#>>'{closedProgressiveFiles,planSha256}' AS ordinary,
        (j.strip_report#>>'{closedProgressiveFiles,bytes}')::bigint AS bytes,
        CASE WHEN ${singleFastCompletion}
          AND j.strip_report#>>'{closedProgressiveFiles,automaticVerification,state}'='verified'
          THEN j."ingestedAt" END AS fast_arrival
      -- Use the partial index and discard non-terminal or stripped rows
      -- before detoasting either payload. Keep full eligibility outside.
      FROM (SELECT id,status,engine_state,engine_job_id,"ingestedAt",stripped_at,
        request_payload || '{}'::jsonb AS request_payload,
        strip_report || '{}'::jsonb AS strip_report,ingest_lease_token,ingest_lease_expires_at
        FROM sim_jobs j WHERE strip_report ?| ARRAY['closedProcessorFileRead','closedWorkingFileRead','processorRegistered']
          AND ${ordinaryTerminal} OFFSET 0) j
      WHERE ${eligible}
    ), classified AS MATERIALIZED (
      SELECT *,CASE WHEN retry IS NULL THEN CASE WHEN fast_arrival IS NULL THEN 0 ELSE 3 END
        WHEN retry->>'reason' IN (${boundedTransferRetryReason},${boundedFrameTransferRetryReason})
          AND coalesce((retry->>'progressFiles')::bigint,0)>0
          AND coalesce((retry->>'progressBytes')::bigint,0)>0 THEN 1
        ELSE 2 END AS lane,
        (retry->>'attemptedAt')::timestamptz AS attempted,
        authorized_at::timestamptz AS authorized
      FROM queued
    ), recent AS MATERIALIZED (
      -- Reuse the same eligible-row snapshot, including not-yet-due retries
      -- and completed authorizations. Successful work must advance fairness
      -- too; a process restart must not reset it. No second job-table scan.
      SELECT id,greatest(attempted,authorized) AS stamp,
        retirement_state='removed' AND retry IS NULL AS removed,
        CASE WHEN attempted>coalesce(authorized,'-infinity') THEN
        CASE retry->>'queueLane' WHEN 'new' THEN CASE WHEN fast_arrival IS NULL THEN 0 ELSE 3 END
          WHEN 'preparation' THEN 1 WHEN 'retry' THEN 2
          ELSE CASE WHEN lane=1 THEN 1 ELSE 2 END END
        ELSE CASE retirement_lane WHEN 'preparation' THEN 1 WHEN 'retry' THEN 2
          ELSE CASE WHEN fast_arrival IS NULL THEN 0 ELSE 3 END END
        END AS lane
      FROM classified WHERE greatest(attempted,authorized) IS NOT NULL
      ORDER BY greatest(attempted,authorized) DESC,id LIMIT 4
    ), previous AS (
      -- One job per invocation. Only a completed FAST removal earns
      -- another preferred selection, for up to four successes in a row.
      SELECT lane, lane=3 AND removed AND
        (SELECT count(*) FROM recent WHERE lane=3 AND removed)<4 AS continue_fast
      FROM recent ORDER BY stamp DESC,id LIMIT 1
    ) SELECT id,"authorization",ordinary,
      CASE lane WHEN 1 THEN 'preparation' WHEN 2 THEN 'retry' ELSE 'new' END AS "queueLane"
      FROM classified
      WHERE COALESCE(retirement_state,'authorized')='authorized'
        AND COALESCE((retry->>'after')::timestamptz,'-infinity')<=now()
      -- Preserve recovery priority and the three historical turns. Give
      -- verified FAST first attempts a turn before the next largest-file
      -- selection. Any hold rejoins the normal paced retries.
      ORDER BY has_retirement DESC,
        CASE WHEN lane=3 AND (SELECT continue_fast FROM previous) THEN -1
          ELSE mod(lane-coalesce((SELECT lane FROM previous),2)+7,4) END,
        attempted ASC NULLS FIRST,CASE WHEN lane=3 THEN fast_arrival END,
        bytes DESC NULLS LAST,id LIMIT 1`);
  });
}

/** One authenticated transfer at a time. Alternate lanes when both have work;
 * a held candidate records its own retry and the next tick can choose another. */
export async function retireNextWorkerJob(
  db: DB,
  signal: AbortSignal,
  volume = process.env.MEDIA_DIR ?? "/data/airfoilfoam",
  retentionSql?: Sql,
  timing = workerRetentionTiming(),
): Promise<WorkerRetentionReceipt | null> {
  if (configuredDeploymentRole() !== "remote-solver" || signal.aborted)
    return null;
  return withWorkerRetentionSlot(signal, async () => {
    type LaneAttempt = {
      selected: boolean;
      receipt: WorkerRetentionReceipt | null;
    };
    const chooseReverification = async (): Promise<LaneAttempt> => {
      const candidate = await timing.measure("selectReverify", () => findNextClosedWorkingFileReverification(db));
      if (!candidate) return { selected: false, receipt: null };
      return {
        selected: true,
        receipt: await reverifyClosedWorkingFileCandidate(
          db,
          candidate,
          signal,
          volume,
        ),
      };
    };
    const chooseRetirement = async (): Promise<LaneAttempt> => {
      const [candidate] = await timing.measure("selectRetire", () => findNextWorkerRetirement(db));
      if (!candidate) return { selected: false, receipt: null };
      const job = candidate.id;
      const deadline = AbortSignal.any([
        signal,
        AbortSignal.timeout(30 * 60_000),
      ]);
      let receipt: Receipt | null = null;
      try {
        if (!uuid.test(job) || !sha.test(candidate.ordinary))
          throw Error("Invalid retirement candidate");
        const resume =
          candidate.authorization && !existsSync(resolve(volume, "jobs", job));
        receipt = await withClosedWorkerRetentionLease(
          retentionSql,
          job,
          deadline,
          () => retireClosedWorkerJobInternal(db, job, {
            action: resume ? "recover" : "apply",
            plan: candidate.authorization ?? undefined,
            ordinaryPlan: candidate.ordinary,
            queueLane: candidate.queueLane,
            volume,
            signal: deadline,
            timeoutMs: 30_000,
          }, timing.measure),
        );
      } catch (error) {
        if (signal.aborted) return { selected: true, receipt: null };
        const message = error instanceof Error ? error.message : "";
        const transferBudget =
          error instanceof WorkerOriginalMediaTransferBudget ||
          error instanceof WorkerFrameImageTransferBudget
            ? error
            : undefined;
        const boundedOriginalTransfer =
          transferBudget instanceof WorkerOriginalMediaTransferBudget;
        const boundedFrameTransfer =
          transferBudget instanceof WorkerFrameImageTransferBudget;
        const boundedTransferProgress =
          !candidate.authorization &&
          transferBudget !== undefined &&
          Number.isSafeInteger(transferBudget.successfulFiles) &&
          transferBudget.successfulFiles > 0 &&
          Number.isSafeInteger(transferBudget.successfulBytes) &&
          transferBudget.successfulBytes > 0;
        const reason = boundedTransferProgress
          ? boundedFrameTransfer
            ? boundedFrameTransferRetryReason
            : boundedTransferRetryReason
          : deadline.aborted
            ? "timeout"
            : error instanceof ClosedWorkerRetentionBusy
              ? "worker-busy"
              : error instanceof FileRetentionHold
              ? "local ownership or content"
              : /checkpoint|continuation|custody|authority/i.test(message)
                ? "custody or checkpoint"
                : "archive or database";
        const retryInterval = boundedTransferProgress
          ? sql`interval '1 minute'`
          : sql`interval '30 minutes'`;
        await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report ||
          jsonb_build_object('workerRetirementRetry',jsonb_build_object('reason',${reason}::text,
            'queueLane',${candidate.queueLane}::text,
            'after',clock_timestamp()+${retryInterval},'attemptedAt',clock_timestamp(),
            'progressFiles',${boundedTransferProgress ? transferBudget!.successfulFiles : null}::int,
            'progressBytes',${boundedTransferProgress ? transferBudget!.successfulBytes : null}::bigint))
          WHERE id=${job}::uuid AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.ordinary}
            AND strip_report#>>'{workerRetirement,state}' IS DISTINCT FROM 'removed'`);
        console.warn(
          JSON.stringify({
            component: "remote-workspace-retention",
            job,
            held: reason,
            diagnostic: workerRetirementDiagnostic(error),
            timing: timing.snapshot(),
          }),
        );
      }
      return { selected: true, receipt };
    };
    const chooseRead = async (): Promise<LaneAttempt> => {
      const candidate = await timing.measure("selectRead", () => findNextClosedWorkingFileRead(db));
      if (!candidate) return { selected: false, receipt: null };
      return { selected: true, receipt: await registerClosedWorkingFileCandidate(db, candidate, signal, volume, retentionSql) };
    };
    const lanes = { reverify: chooseReverification, retire: chooseRetirement, read: chooseRead };
    const order: WorkerRetentionLane[] = ["reverify", "retire", "read"];
    const start = order.indexOf(nextWorkerRetentionLane);
    for (let offset = 0; offset < order.length; offset++) {
      signal.throwIfAborted();
      // Advance before the lookup. If it times out, the next tick must
      // still service other work, especially jobs already safe to remove.
      const index = (start + offset) % order.length;
      nextWorkerRetentionLane = order[(index + 1) % order.length]!;
      const selected = await lanes[order[index]!]();
      if (selected.selected) return selected.receipt;
    }
    return null;
  });
}

type CancelledRow = {
  id: string;
  payload: Record<string, unknown>;
  hub: string;
  solver_id: string;
  promise_id: string;
  report: unknown;
  assignment_signature: string;
  content_signature: string;
};
type CancellationReceipt = {
  job: string;
  status: "absent" | "planned" | "removed" | "held";
  files: number;
  allocatedBytes: number;
};

function cancellationOwner(row: CancelledRow) {
  const envelope = verifyProgressiveRemoteExecution(
    row.payload.remoteProgressiveExecution,
    {
      executionId: row.id,
      solverId: row.solver_id,
      promiseId: row.promise_id,
      contentSignature: row.assignment_signature,
    },
  );
  const { report, contentSignature } = validateProgressiveRemoteReport(
    row.report,
    envelope,
  );
  const proof = report.stopProof;
  if (
    canonicalRemoteHubBaseUrl(row.hub) !== row.payload.upstreamBaseUrl ||
    canonicalAnalysisJson(row.payload.engineRequest) !==
      canonicalAnalysisJson(envelope.request) ||
    !envelope.request.expected_engine ||
    contentSignature !== row.content_signature ||
    report.sequence !== 1 ||
    report.result !== null ||
    report.status.state !== "cancelled" ||
    report.status.completed_cases !== 0 ||
    !proof ||
    proof.ownership_basis !== "never_started_cancellation_fence" ||
    proof.job_id !== row.id ||
    proof.fence !== "cancel_marker" ||
    proof.execution_stopped !== true ||
    proof.producer_stopped !== true ||
    proof.namespace_verified !== true ||
    !Array.isArray(proof.remaining) ||
    proof.remaining.length ||
    proof.error !== null
  )
    throw Error("Missing final never-started cancellation");
  return { job: row.id, engine: envelope.request.expected_engine };
}

function emptyCancelledResult(value: unknown) {
  if (value === null) return true;
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const result = value as Record<string, unknown>;
  return result.state === "cancelled" && Array.isArray(result.polars) && result.polars.length === 0 &&
    !result.points && !result.attempts && !result.evidence_artifacts;
}

/** Authenticate the registered execution namespace before allowing a started
 * cancellation to lose its local workspace. A zero completed-case count is
 * necessary but is not sufficient: the stop fence and signed empty result
 * must belong to this exact assignment. */
function startedCancellationOwner(row: CancelledRow) {
  const envelope = verifyProgressiveRemoteExecution(
    row.payload.remoteProgressiveExecution,
    {
      executionId: row.id,
      solverId: row.solver_id,
      promiseId: row.promise_id,
      contentSignature: row.assignment_signature,
    },
  );
  const { report, contentSignature } = validateProgressiveRemoteReport(
    row.report,
    envelope,
  );
  const proof = report.stopProof;
  if (
    canonicalRemoteHubBaseUrl(row.hub) !== row.payload.upstreamBaseUrl ||
    canonicalAnalysisJson(row.payload.engineRequest) !==
      canonicalAnalysisJson(envelope.request) ||
    !envelope.request.expected_engine ||
    contentSignature !== row.content_signature ||
    report.status.state !== "cancelled" ||
    report.status.total_cases !== envelope.scope.units.length ||
    report.status.completed_cases !== 0 ||
    !emptyCancelledResult(report.result) ||
    !proof ||
    proof.ownership_basis !== "recorded_execution_namespace" ||
    proof.job_id !== row.id ||
    proof.fence !== "cancel_marker" ||
    proof.execution_stopped !== true ||
    proof.producer_stopped !== true ||
    proof.namespace_verified !== true ||
    !Array.isArray(proof.remaining) ||
    proof.remaining.length ||
    proof.error !== null
  )
    throw Error("Missing final started zero-output cancellation");
  return { job: row.id, engine: envelope.request.expected_engine, assignmentSignature: envelope.contentSignature,
    published: { status: report.status, result: report.result } };
}

/** Retire only registered HZ executions that started, stopped, and produced no
 * output. The hub's current dispatch/checkpoint affirmation is obtained before
 * the native detach; the accepted and cancelled submission fences remain. */
export async function retireCancelledWorkers(
  db: DB,
  signal: AbortSignal,
  options: {
    preview?: boolean;
    volume?: string;
    limit?: number;
    job?: string;
  } = {},
): Promise<CancellationReceipt[]> {
  const {
    preview = false,
    volume = process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    limit = 16,
    job,
  } = options;
  if (
    configuredDeploymentRole() !== "remote-solver" ||
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit > 32 ||
    (job !== undefined && !uuid.test(job))
  )
    throw Error("Invalid started cancellation scope");
  signal.throwIfAborted();
  return db.transaction(async (tx) => {
    await tx.execute(sql`SELECT set_config('statement_timeout','12000',true),set_config('lock_timeout','500ms',true),
      set_config('jit','off',true)`);
    const rows = await tx.execute<CancelledRow>(sql`SELECT j.id, j.request_payload AS payload, s.upstream_base_url AS hub,
      p.registered_solver_id AS solver_id, p.id AS promise_id, r.report,
      r.assignment_signature, r.content_signature
    FROM sim_jobs j
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
    JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
    JOIN progressive_worker_reports r ON r.sim_job_id=j.id AND r.stopped_engine_job_id=j.id::text
      AND r.sequence=(SELECT max(last.sequence) FROM progressive_worker_reports last
        WHERE last.sim_job_id=j.id AND last.stopped_engine_job_id=j.id::text)
    WHERE ${job ? sql`j.id=${job}::uuid` : sql`j.id = ANY(ARRAY(
          -- Seed the scan with cheap columns before reading large job and report payloads.
          -- Keep the eligibility predicates on the locked row for concurrent updates.
          SELECT seed.id FROM sim_jobs seed
          WHERE seed.status='cancelled' AND seed.engine_state='cancelled'
            AND seed.engine_job_id=seed.id::text AND seed.total_cases>0 AND seed.completed_cases=0
            AND seed."finishedAt" IS NOT NULL AND seed."ingestedAt" IS NOT NULL
      ))`}
      AND j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id=j.id::text
      AND j.total_cases>0 AND j.completed_cases=0 AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND j.request_payload->>'remoteSolver'='true'
      AND j.request_payload ? 'remoteProgressiveExecution'
      AND p.source_base_url=j.request_payload->>'upstreamBaseUrl' AND p.status IN ('cancelled','expired')
      AND i.assignment_signature=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
      AND r.assignment_signature=i.assignment_signature AND r.acknowledged_at IS NOT NULL
      AND r.report#>>'{status,state}'='cancelled' AND r.report#>>'{status,completed_cases}'='0'
      AND r.report#>>'{stopProof,ownership_basis}'='recorded_execution_namespace'
      AND r.report#>>'{stopProof,fence}'='cancel_marker'
      AND (r.report->'result'='null'::jsonb OR
        (r.report#>>'{result,state}'='cancelled' AND r.report#>'{result,polars}'='[]'::jsonb
          AND NOT (r.report->'result' ? 'points') AND NOT (r.report->'result' ? 'attempts')))
      AND (SELECT count(*) FROM progressive_worker_reports stopped
        WHERE stopped.sim_job_id=j.id AND stopped.stopped_engine_job_id=j.id::text)=1
      AND NOT EXISTS (SELECT FROM progressive_worker_reports output
        WHERE output.sim_job_id=j.id AND
          (COALESCE(output.report#>'{result,polars}','[]'::jsonb)<>'[]'::jsonb
            OR output.report->'result' ? 'points' OR output.report->'result' ? 'attempts'))
      AND NOT EXISTS (SELECT FROM progressive_worker_reports pending
        WHERE pending.sim_job_id=j.id AND pending.acknowledged_at IS NULL)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts dispute WHERE dispute.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_submission_intents other
        WHERE other.sim_job_id=j.id AND other.assignment_signature IS DISTINCT FROM i.assignment_signature)
      AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM results actual WHERE actual.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM results actual WHERE actual.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM solver_evidence_artifacts evidence WHERE evidence.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts evidence WHERE evidence.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_science_proofs document WHERE document.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_result_anchors document WHERE document.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_hub_receipts receipt WHERE receipt.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_archive_receipts receipt WHERE receipt.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries delivery WHERE delivery.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims reclaim WHERE reclaim.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_points point WHERE point.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_order item WHERE item.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_failures failure WHERE failure.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_staging_failures failure WHERE failure.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims claim
        WHERE claim.sim_job_id=j.id AND claim.claim_expires_at>clock_timestamp())
      AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts receipt WHERE receipt.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads upload WHERE upload.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivery
        WHERE delivery.sim_job_id=j.id AND delivery.state NOT IN ('delivered','superseded'))
      AND NOT EXISTS (SELECT FROM sync_remote_hub_binding_receipts receipt WHERE receipt.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts attempt
        WHERE attempt.sim_job_id=j.id AND attempt.outcome='running')
      AND NOT EXISTS (SELECT FROM progressive_ingestion_ownership_recoveries recovery WHERE recovery.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans recovery WHERE recovery.parent_job_id=j.id)
      AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.id<>j.id AND child.parent_job_id=j.id)
      AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.id<>j.id AND child.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.id<>j.id
        -- Match the 0261 expression index. A longer value can never equal this UUID.
        AND (CASE WHEN octet_length(child.request_payload#>>'{engineRequest,continue_from,engine_job_id}') <= 36
                  THEN child.request_payload#>>'{engineRequest,continue_from,engine_job_id}' END)=j.id::text)
      AND j.strip_report->'cancelledRetirement' IS NULL
      AND COALESCE((j.strip_report#>>'{cancelledRetry,after}')::timestamptz,'-infinity')<=clock_timestamp()
    ORDER BY j.id LIMIT ${limit}
    ${preview ? sql`` : sql`FOR UPDATE OF j SKIP LOCKED FOR SHARE OF p,i,r SKIP LOCKED`}`);
    const owners: Array<ReturnType<typeof startedCancellationOwner>> = [];
    const receipts: CancellationReceipt[] = [];
    for (const row of rows) {
      try {
        const owner = startedCancellationOwner(row);
        const assignment = await assertRegisteredCheckpointReleased(tx as unknown as DB, row.id, signal,
          { workingFileReverification: true, cancelledZeroOutput: true });
        if (assignment !== owner.assignmentSignature) throw Error("Current hub dispatch changed");
        owners.push(owner);
      } catch (error) {
        if (signal.aborted) throw error;
        receipts.push({ job: row.id, status: "held", files: 0, allocatedBytes: 0 });
      }
    }
    if (owners.length) {
      const result = await callNative(
        { volume, signal },
        { action: "cancelled-zero-output", preview, owners },
      );
      if (
        !Array.isArray(result) ||
        result.length !== owners.length ||
        result.some(
          (item, index) =>
            item?.job !== owners[index]?.job ||
            !["absent", "held", "planned", preview ? "interrupted" : "removed"].includes(item.status) ||
            !Number.isSafeInteger(item.files) ||
            item.files < 0 ||
            !Number.isSafeInteger(item.allocatedBytes) ||
            item.allocatedBytes < 0,
        )
      )
        throw Error("Unexpected started cancellation receipt");
      receipts.push(...result as CancellationReceipt[]);
    }
    if (!preview && receipts.length) {
      signal.throwIfAborted();
      const saved = await tx.execute(sql`
        UPDATE sim_jobs j SET strip_report=(coalesce(j.strip_report,'{}'::jsonb)-'cancelledRetry') ||
          CASE WHEN entry->>'status'='held' THEN jsonb_build_object('cancelledRetry',
            jsonb_build_object('after',clock_timestamp()+interval '30 minutes'))
          ELSE jsonb_build_object('cancelledRetirement',entry || jsonb_build_object('checkedAt',clock_timestamp())) END
        FROM jsonb_array_elements(${JSON.stringify(receipts)}::jsonb) entry
        WHERE j.id=(entry->>'job')::uuid AND j.status='cancelled' AND j.engine_job_id=j.id::text
          AND j.strip_report->'cancelledRetirement' IS NULL RETURNING j.id`);
      if (saved.length !== receipts.length)
        throw Error("Started cancellation changed during cleanup");
    }
    return receipts;
  });
}

/** A cancellation may arrive before registration. There is deliberately no
 * request file in that case. Authenticate the single acknowledged zero-work
 * report, then check the surviving submission fence and both native locks. */
export async function retireUnstartedWorkers(
  db: DB,
  signal: AbortSignal,
  options: {
    preview?: boolean;
    volume?: string;
    limit?: number;
    job?: string;
  } = {},
): Promise<CancellationReceipt[]> {
  const {
    preview = false,
    volume = process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    limit = 16,
    job,
  } = options;
  if (
    configuredDeploymentRole() !== "remote-solver" ||
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit > 32 ||
    (job !== undefined && !uuid.test(job))
  )
    throw Error("Invalid cancellation scope");
  signal.throwIfAborted();
  return db.transaction(async (tx) => {
    await tx.execute(sql`SELECT set_config('statement_timeout','12000',true),set_config('lock_timeout','500ms',true),
      set_config('jit','off',true)`);
    const rows =
      await tx.execute<CancelledRow>(sql`SELECT j.id, j.request_payload AS payload, s.upstream_base_url AS hub,
      p.registered_solver_id AS solver_id, p.id AS promise_id, r.report,
      r.assignment_signature, r.content_signature
    FROM sim_jobs j
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
    JOIN progressive_worker_reports r ON r.sim_job_id=j.id AND r.sequence=1
    WHERE j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id IS NULL
      AND j.completed_cases=0 AND j.total_cases=0 AND j."ingestedAt" IS NOT NULL
      AND j.ingest_lease_token IS NULL AND j.request_payload->>'remoteSolver'='true'
      AND p.status IN ('cancelled','expired') AND p.source_base_url=j.request_payload->>'upstreamBaseUrl'
      AND r.assignment_signature=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
      AND r.stopped_engine_job_id=j.id::text AND r.acknowledged_at IS NOT NULL
      AND r.result_payload_hash IS NULL AND r.report->'result'='null'::jsonb
      AND r.report#>>'{status,state}'='cancelled' AND r.report#>>'{status,completed_cases}'='0'
      AND r.report#>>'{stopProof,ownership_basis}'='never_started_cancellation_fence'
      AND NOT EXISTS (SELECT FROM progressive_worker_reports other WHERE other.sim_job_id=j.id AND other.sequence<>1)
      AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts dispute WHERE dispute.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM results actual WHERE actual.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_points pub WHERE pub.sim_job_id=j.id)
      AND NOT EXISTS (SELECT FROM progressive_worker_submission_intents i WHERE i.sim_job_id=j.id
        AND i.assignment_signature IS DISTINCT FROM r.assignment_signature)
      AND j.strip_report->'unstartedRetirement' IS NULL
      AND COALESCE((j.strip_report#>>'{unstartedRetry,after}')::timestamptz,'-infinity') <= clock_timestamp()
      ${job ? sql`AND j.id=${job}::uuid` : sql``}
      ORDER BY j.id LIMIT ${limit}
      ${preview ? sql`` : sql`FOR UPDATE OF j SKIP LOCKED FOR SHARE OF p,r SKIP LOCKED`}`);
    const owners: ReturnType<typeof cancellationOwner>[] = [];
    const receipts: CancellationReceipt[] = [];
    for (const row of rows) {
      try {
        owners.push(cancellationOwner(row));
      } catch {
        receipts.push({
          job: row.id,
          status: "held",
          files: 0,
          allocatedBytes: 0,
        });
      }
    }
    if (owners.length) {
      const result = await callNative(
        { volume, signal },
        { action: "cancelled-before-start", preview, owners },
      );
      if (
        !Array.isArray(result) ||
        result.length !== owners.length ||
        result.some(
          (item, index) =>
            item?.job !== owners[index]?.job ||
            !["absent", "held", preview ? "planned" : "removed"].includes(
              item.status,
            ) ||
            !Number.isSafeInteger(item.files) ||
            item.files < 0 ||
            item.files > 5 ||
            !Number.isSafeInteger(item.allocatedBytes) ||
            item.allocatedBytes < 0,
        )
      )
        throw Error("Unexpected native cancellation receipt");
      receipts.push(...result);
    }
    if (!preview && receipts.length) {
      signal.throwIfAborted();
      const saved = await tx.execute(sql`
        UPDATE sim_jobs j SET strip_report=(coalesce(j.strip_report,'{}'::jsonb)-'unstartedRetry') ||
          CASE WHEN entry->>'status'='held' THEN jsonb_build_object('unstartedRetry',
            jsonb_build_object('after',clock_timestamp()+interval '30 minutes'))
          ELSE jsonb_build_object('unstartedRetirement',entry || jsonb_build_object('checkedAt',clock_timestamp())) END
        FROM jsonb_array_elements(${JSON.stringify(receipts)}::jsonb) entry
        WHERE j.id=(entry->>'job')::uuid AND j.status='cancelled' AND j.engine_job_id IS NULL
          AND j.strip_report->'unstartedRetirement' IS NULL RETURNING j.id`);
      if (saved.length !== receipts.length)
        throw Error("Cancellation changed during cleanup");
    }
    return receipts;
  });
}
