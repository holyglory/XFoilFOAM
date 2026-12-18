import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { canonicalAnalysisJson, type DB } from "@aerodb/db";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import { sql } from "drizzle-orm";
import {
  closedProgressiveJob, type ClosedProgressiveManifest, type ClosedProgressiveNativeOwner,
  type ClosedProgressiveReadback,
} from "./closed-progressive-retention";
import { configuredDeploymentRole } from "./config";
import { assertRegisteredCheckpointReleased } from "./registered-retention-owner";
import { FileRetentionHold, RetentionFiles } from "./retention-files";

const sha = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const root = fileURLToPath(new URL("../../../src/", import.meta.url));
const main = "import sys; sys.path.insert(0,sys.argv.pop(1)); from airfoilfoam.worker_retirement import main; main()";
const installed = "/opt/airfoilfoam-retention/bin/python";
const live = sql`('pending','submitted','running','ingesting')`;

type Options = {
  action: "preview" | "apply" | "recover";
  signal: AbortSignal;
  volume: string;
  timeoutMs: number;
  plan?: string;
  ordinaryPlan?: string;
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
  job: string;
  action: Options["action"];
  owner: ClosedProgressiveNativeOwner;
  ordinaryPlan: string;
  plan?: string;
  files?: number;
  allocatedBytes?: number;
  manifests?: ClosedProgressiveManifest[];
  readbacks?: ClosedProgressiveReadback[];
};
type RecordState = {
  saved: {
    planSha256: string;
    scientificSha256: string;
    mediaSha256?: string;
    files: number;
    bytes: number;
    verifiedArchives: number;
    automaticVerification: { owner: ClosedProgressiveNativeOwner; restoreSha256: string };
  };
  indexed: { assignment: string; sources: unknown[] };
  retirement: null | (Receipt & {
    state: "authorized" | "removed"; authority: string; authorizedAt: string; removedAt?: string;
  });
  binding: string;
};

function authentic(value: Receipt, job: string) {
  return value?.version === 1 && value.job === job && sha.test(value.plan) &&
    Number.isSafeInteger(value.files) && value.files > 0 &&
    Number.isSafeInteger(value.allocatedBytes) && value.allocatedBytes > 0;
}

// Never inherit the database URL, the registered hub token or cloud credentials in the remover.
async function native(options: Options, packet: Packet): Promise<Receipt> {
  const { signal, volume } = options;
  signal.throwIfAborted();
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON ||
    (existsSync(installed) ? installed : resolve(root, "../.venv/bin/python"));
  const body = JSON.stringify(packet);
  if (!isAbsolute(volume) || Buffer.byteLength(body) > 4 * 1024 ** 2) throw Error("Invalid retirement request");
  const child = spawn(python, ["-IB", "-c", main, root, volume], {
    stdio: ["pipe", "pipe", "ignore"], env: { PATH: process.env.PATH }, signal,
  });
  let message = "";
  await new Promise<void>((complete, fail) => {
    child.once("error", fail);
    child.stdin.once("error", fail);
    child.stdout.on("data", (chunk: Buffer) => {
      if (message.length > 8192) return;
      message += chunk.toString("utf8");
      if (message.length > 8192) child.kill();
    });
    child.once("close", code => {
      if (code !== 0 || message.length > 8192) fail(Error("Worker retirement peer failed"));
      else complete();
    });
    child.stdin.end(body);
  });
  signal.throwIfAborted();
  const { refused, result } = JSON.parse(message);
  if (refused) throw new FileRetentionHold(String(refused));
  if (!authentic(result, packet.job) || result.status !== (packet.action === "preview" ? "planned" : "removed") ||
      (packet.plan && packet.plan !== result.plan)) throw Error("Invalid worker retirement receipt");
  return result;
}

const eligible = sql`j.status='cancelled' AND j.engine_state='failed' AND j.engine_job_id=j.id::text
    AND j."ingestedAt" IS NOT NULL AND j.stripped_at IS NULL
    AND j.request_payload->>'remoteSolver'='true' AND j.request_payload ? 'remoteProgressiveExecution'
    AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
    AND j.strip_report#>>'{closedProgressiveFiles,complete}'='true'
    AND j.strip_report#>>'{closedProgressiveFiles,automaticVerification,state}'='verified'
    AND j.strip_report ? 'closedWorkingFileRead'
    AND NOT (j.strip_report ?| ARRAY['closedProgressiveSiblingFiles','closedProcessorFileRead',
        'historicalRawFiles','terminalRanks','postCloseRanks'])
    AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())`;

// Use exact engine ids and signatures. A queue state, a count of points or an old disk receipt cannot
// grant authority. The outer job lock and attempt locks protect the final compare-and-swap.
async function readState(db: DB, job: string, locked = false): Promise<RecordState> {
  if (locked) {
    await db.execute(sql`SELECT id FROM sim_jobs WHERE id=${job}::uuid FOR UPDATE NOWAIT`);
    await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}
      ORDER BY id FOR UPDATE NOWAIT`);
  }
  const [row] = await db.execute<RecordState>(sql`WITH owned AS MATERIALIZED (
      SELECT a.id,a.result_id,a.sim_job_id,a.engine_job_id,a.regime,a.status,a.engine_case_slug,a.aoa_deg,a.cl,a.cd,a.cm,
        encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex') AS payload_sha
      FROM result_attempts a WHERE a.sim_job_id=${job}::uuid OR a.engine_job_id=${job}
    ), original AS MATERIALIZED (
      SELECT ar.sim_job_id,ar.point_content_signature,ar.brokered_upload_id,h.result_attempt_id,ar.receipt,h.receipt AS hub,
        r.completed_at FROM progressive_worker_archive_receipts ar
      LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
      LEFT JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
      WHERE ar.sim_job_id=${job}::uuid
    ) SELECT j.strip_report->'closedProgressiveFiles' AS saved,
      j.strip_report->'closedWorkingFileRead' AS indexed,j.strip_report->'workerRetirement' AS retirement,
      encode(sha256(convert_to(jsonb_build_array(j.request_payload,p.id,p.status,s.instance_id,p.registered_solver_id,
        s.upstream_base_url,(SELECT jsonb_agg(to_jsonb(o) ORDER BY o.id) FROM owned o),
        (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature) FROM original a),
        (SELECT jsonb_agg(jsonb_build_array(w.sequence,w.content_signature,w.assignment_signature,
          w.stopped_engine_job_id) ORDER BY w.sequence) FROM progressive_worker_reports w WHERE w.sim_job_id=j.id)
      )::text,'UTF8')),'hex') AS binding
    FROM sim_jobs j
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
      AND s.upstream_base_url=p.source_base_url AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
    WHERE j.id=${job}::uuid AND ${eligible} AND p.status IN ('cancelled','expired')
      AND NOT s.remote_solver_transfer_paused
      AND NOT EXISTS(SELECT FROM owned a WHERE a.sim_job_id IS DISTINCT FROM j.id
        OR a.engine_job_id IS DISTINCT FROM j.engine_job_id OR a.regime IS DISTINCT FROM 'urans'
        OR a.status IS DISTINCT FROM 'failed')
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
      AND NOT EXISTS(SELECT FROM result_media m WHERE m.result_attempt_id IN (SELECT id FROM owned)
        OR m.storage_key LIKE ${`jobs/${job}/%`})
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines WHERE engine_job_id=${job})
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines WHERE engine_job_id=${job})
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives WHERE sim_job_id=j.id)`);
  if (!row || !sha.test(row.binding) || !sha.test(row.saved?.planSha256) || !sha.test(row.saved.scientificSha256) ||
      !sha.test(row.saved.automaticVerification?.restoreSha256) || !row.saved.automaticVerification.owner ||
      !row.indexed?.sources?.length || row.indexed.sources.length !== row.saved.verifiedArchives ||
      !sha.test(row.indexed.assignment)) throw Error("No settled worker retirement authority");
  return row;
}

function binding({ saved, indexed, binding }: RecordState) {
  return createHash("sha256").update(canonicalAnalysisJson({ saved, indexed, binding })).digest("hex");
}

async function released(db: DB, job: string, snapshot: RecordState, signal: AbortSignal) {
  const actual = await assertRegisteredCheckpointReleased(db, job, signal);
  if (!actual || actual !== snapshot.indexed.assignment) throw Error("Checkpoint authority changed");
}

async function fenced<T>(db: DB, job: string, prior: RecordState, timeout: number, mutate: (tx: DB) => Promise<T>) {
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SELECT set_config('statement_timeout',${String(timeout)},true),
      set_config('lock_timeout','500ms',true),set_config('jit','off',true)`);
    const fresh = await readState(tx, job, true);
    if (!isDeepStrictEqual(fresh, prior)) throw Error("Worker custody or ownership changed");
    return mutate(tx);
  });
}

async function persist(tx: DB, job: string, value: NonNullable<RecordState["retirement"]>) {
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
export async function retireClosedWorkerJob(db: DB, job: string, options: Options): Promise<Receipt> {
  const { action, signal, timeoutMs } = options;
  if (configuredDeploymentRole() !== "remote-solver" || !uuid.test(job) ||
      !["preview", "apply", "recover"].includes(action) || !isAbsolute(options.volume) ||
      !Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 120_000 ||
      (options.plan !== undefined && !sha.test(options.plan))) throw Error("Invalid worker retirement scope");
  signal.throwIfAborted();
  const prior = await db.transaction(async raw => {
    await raw.execute(sql`SELECT set_config('statement_timeout',${String(timeoutMs)},true),set_config('jit','off',true)`);
    return readState(raw as unknown as DB, job);
  });
  const { saved, indexed, retirement } = prior;
  if (options.ordinaryPlan !== undefined && saved.planSha256 !== options.ordinaryPlan)
    throw Error("Ordinary receipt changed before retirement");
  const authority = binding(prior);
  if (retirement && (!authentic(retirement, job) || retirement.authority !== authority ||
      retirement.state !== "authorized" || retirement.status !== "planned" ||
      (options.plan && retirement.plan !== options.plan))) throw Error("Retirement authority changed or already settled");
  const packet: Packet = { job, action, owner: saved.automaticVerification.owner, ordinaryPlan: saved.planSha256 };
  await released(db, job, prior, signal);
  let authorization = retirement;
  if (action === "recover") {
    if (!retirement || retirement.plan !== options.plan) throw Error("Missing durable retirement authorization");
  } else {
    const peer = new RetentionFiles(options.volume, signal);
    const replay = await closedProgressiveJob(db, {
      restoreArchive: peer.restoreArchive.bind(peer),
      async reclaimClosedProgressiveFiles(id, manifests, expected, reads, nativeSignal) {
        if (packet.manifests || id !== job || expected !== undefined || reads?.length)
          throw Error("Retirement requires one read-only replay");
        packet.manifests = manifests;
        return peer.reclaimClosedProgressiveFiles(job, manifests, undefined, undefined, nativeSignal);
      },
    }, job, {
      now: new Date(), ageMs: 0, timeoutMs, signal, inspect: true, verifyCompleted: true, registerCompletedRead: true,
      automatic: true, keepMedia: Boolean(saved.mediaSha256), expectedPlan: saved.planSha256,
      expectedScientificSha256: saved.scientificSha256, expectedMediaSha256: saved.mediaSha256,
      expectedNativeOwner: saved.automaticVerification.owner, expectedRestoreSha256: saved.automaticVerification.restoreSha256,
    });
    if (!("workingRead" in replay) || !isDeepStrictEqual(replay.workingRead, indexed) ||
        replay.scientificSha256 !== saved.scientificSha256 || replay.mediaSha256 !== saved.mediaSha256 ||
        !replay.plan.replayed || replay.plan.plan !== saved.planSha256 ||
        replay.plan.files !== saved.files || replay.plan.bytes !== saved.bytes ||
        !isDeepStrictEqual(replay.plan.nativeOwner, packet.owner) ||
        !packet.manifests || packet.manifests.length !== saved.verifiedArchives ||
        replay.readbacks.length !== saved.verifiedArchives || !replay.readbacks.every(r => r.restored) ||
        replay.points.length !== saved.verifiedArchives ||
        replay.points.some(p => p.status !== "failed" || p.regime !== "urans"))
      throw Error("Completed archive or scientific identity differs from registered custody");
    packet.readbacks = replay.readbacks;
    const preview = await native(options, { ...packet, action: "preview" });
    if ((options.plan && preview.plan !== options.plan) ||
        (retirement && (preview.plan !== retirement.plan || preview.files !== retirement.files ||
          preview.allocatedBytes !== retirement.allocatedBytes))) throw Error("Physical retirement plan changed");
    await released(db, job, prior, signal);
    if (action === "preview") return preview;
    if (!authorization) {
      const intent = { ...preview, authority, state: "authorized" as const, authorizedAt: new Date().toISOString() };
      await fenced(db, job, prior, timeoutMs, tx => persist(tx, job, intent));
      authorization = intent;
    }
  }
  if (!authorization) throw Error("Retirement has no durable authorization");
  const pinned = authorization;
  await released(db, job, prior, signal);
  return fenced(db, job, { ...prior, retirement: pinned }, timeoutMs, async tx => {
    const result = await native(options, { ...packet, plan: pinned.plan, files: pinned.files,
      allocatedBytes: pinned.allocatedBytes });
    if (result.files !== pinned.files || result.allocatedBytes !== pinned.allocatedBytes)
      throw Error("Retirement result does not match the authorized tree");
    await persist(tx, job, { ...pinned, ...result, state: "removed", removedAt: new Date().toISOString() });
    return result;
  });
}

/** One authenticated transfer at a time. Avoid head-of-line blocking behind a held checkpoint.
 * Incomplete native removals are always reconciled before new work. */
export async function retireNextWorkerJob(db: DB, signal: AbortSignal,
  volume = process.env.MEDIA_DIR ?? "/data/airfoilfoam"): Promise<Receipt | null> {
  if (configuredDeploymentRole() !== "remote-solver" || signal.aborted) return null;
  const [candidate] = await db.transaction(async tx => {
    await tx.execute(sql`SELECT set_config('statement_timeout','8000',true),set_config('jit','off',true)`);
    return tx.execute<{id:string; authorization:string|null; ordinary:string}>(sql`SELECT j.id,
      j.strip_report#>>'{workerRetirement,plan}' AS authorization,
      j.strip_report#>>'{closedProgressiveFiles,planSha256}' AS ordinary
      FROM sim_jobs j WHERE ${eligible}
        AND COALESCE(j.strip_report#>>'{workerRetirement,state}','authorized')='authorized'
        AND COALESCE((j.strip_report#>>'{workerRetirementRetry,after}')::timestamptz,'-infinity')<=now()
      ORDER BY (j.strip_report ? 'workerRetirement') DESC,
        (j.strip_report#>>'{closedProgressiveFiles,bytes}')::bigint DESC NULLS LAST,j.id LIMIT 1`);
  });
  if (!candidate || signal.aborted) return null;
  const job = candidate.id;
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(30 * 60_000)]);
  try {
    if (!uuid.test(job) || !sha.test(candidate.ordinary)) throw Error("Invalid retirement candidate");
    const resume = candidate.authorization && !existsSync(resolve(volume,"jobs",job));
    return await retireClosedWorkerJob(db, job, {
      action: resume ? "recover" : "apply", plan: candidate.authorization ?? undefined,
      ordinaryPlan: candidate.ordinary, volume, signal: deadline, timeoutMs: 30_000,
    });
  } catch (error) {
    if (signal.aborted) return null;
    const message = error instanceof Error ? error.message : "";
    const reason = deadline.aborted ? "timeout" :
      error instanceof FileRetentionHold ? "local ownership or content" :
      /checkpoint|continuation|custody|authority/i.test(message) ? "custody or checkpoint" : "archive or database";
    await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report ||
      jsonb_build_object('workerRetirementRetry',jsonb_build_object('reason',${reason}::text,
        'after',clock_timestamp()+interval '30 minutes'))
      WHERE id=${job}::uuid AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.ordinary}
        AND strip_report#>>'{workerRetirement,state}' IS DISTINCT FROM 'removed'`);
    console.warn(JSON.stringify({component:"remote-workspace-retention", job, held:reason}));
    return null;
  }
}
