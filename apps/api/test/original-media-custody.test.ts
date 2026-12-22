import Fastify from "fastify";
import type { FastifyInstance, FastifyRequest, FastifyReply } from "fastify";
import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { createReadStream } from "node:fs";
import {
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { analysisContentHash, createClient, type DB } from "@aerodb/db";
import {
  originalMediaSource,
  originalMediaSourceHeader,
  ORIGINAL_MEDIA_SOURCE_HEADER,
  originalMediaPointBinding,
  type OriginalMediaSource,
  type OriginalMediaCustodyReceipt,
} from "@aerodb/core/original-media-custody";
import {
  FRAME_IMAGE_SOURCE_HEADER,
  frameImageSourceHeader,
  type FrameImageCustodyReceipt,
  type FrameImageSource,
} from "@aerodb/core/frame-image-custody";
import {
  withArchiveFixture,
  archiveSnapshot,
  type ArchiveFixture,
} from "../../sweeper/test/progressive-report-archive-fixture";
import { retainedAttemptContourSourceFixture } from "../../../packages/db/test/retained-attempt-contours-fixture";
import { registerOriginalMediaCustodyRoutes } from "../src/original-media-custody-routes";
import { registerFrameImageCustodyRoutes } from "../src/frame-image-custody-routes";
import {
  ResultMediaObjectStore,
  type StoredResultMediaObject,
} from "../../sweeper/src/media-object-store";
import { originalMediaCloudFixture } from "./original-media-cloud-fixture";
import {
  putWorkerOriginalMediaCustody,
  verifyWorkerOriginalMediaCustody,
  readWorkerOriginalMediaCustody,
  readWorkerOriginalMediaCustodies,
  readCurrentWorkerOriginalMediaCustody,
} from "../../sweeper/src/original-media-custody-client";
import {
  putWorkerFrameImageCustody,
  readWorkerFrameImageCustody,
  verifyWorkerFrameImageCustody,
  prepareWorkerRetirementFrameImages,
  workerFrameImageSource,
} from "../../sweeper/src/frame-image-custody-client";
import { prepareWorkerRetirementDualMedia } from "../../sweeper/src/worker-retirement-dual-media";
import { prepareWorkerRetirementOriginalMedia } from "../../sweeper/src/worker-retirement-original-media";
import { nativeOriginalSource, putNativeOriginalMediaCustody, verifyNativeOriginalMediaCustody } from "../../sweeper/src/native-original-media-custody-client";
import { workerRetirementDiagnostic, workerRetirementFailureFields, inRetirementPhase, retirementFailure } from "../../sweeper/src/worker-retirement-diagnostics";
import {
  prepareClosedFrameImageCustody,
  retireNextWorkerJob,
} from "../../sweeper/src/worker-retirement";
import {
  verifyRetirementMediaConsumer,
  withResultMediaAnalyzeFence,
} from "./worker-retirement-media-consumer-fixture";
import { registerRetentionOwnerRead } from "../src/registered-retention-owner";
import { installSyncAdmission, syncRequestSignal } from "../src/sync-admission";
import { env } from "../src/env";
import { CRC32C } from "@google-cloud/storage";
import { archiveProgressiveReportBatch } from "../../sweeper/src/progressive-report-archive-service";
import {
  readProgressiveReportArchiveText,
  verifyProgressiveReportArchive,
  type ProgressiveReportArchiveReadIdentity,
} from "@aerodb/db/progressive-report-archive";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { prepareOriginalMediaCustody } from "@aerodb/db/original-media-custody";
import * as remoteReport from "@aerodb/db/progressive-remote-report";
import * as custody from "@aerodb/db/original-media-custody";

const client = createClient({ max: 1 });
const sha = (bytes: string | Buffer) =>
  createHash("sha256").update(bytes).digest("hex");

beforeAll(() =>
  expect(process.env.ORIGINAL_MEDIA_CUSTODY_DISPOSABLE_DB).toBe("1"),
);
afterAll(() => client.sql.end());
afterEach(() => {
  installProgressiveReportArchiveReader(null);
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

/** Real archive/compact-header SQL and decoder; only cloud transport is local. */
async function archivedCustodyReport(f: ArchiveFixture) {
  const objects = new Map<string, Buffer>();
  expect(
    await archiveProgressiveReportBatch(
      f.db,
      "remote",
      f.executionId,
      async (path, local) => {
        const bytes = await readFile(path);
        const crc = new CRC32C();
        crc.update(bytes);
        const identity = {
          bucket: "isolated-custody-reports",
          objectKey: local.sha256 + ".jsonl.gz",
          generation: "9007199254740993123",
          mimeType: "application/gzip",
          compression: "gzip",
          archiveFormat: "jsonl",
          storedSha256: local.sha256,
          storedByteSize: local.byteSize,
          crc32c: crc.toString(),
          verifiedAt: new Date(),
        };
        await verifyProgressiveReportArchive(Readable.from([bytes]), identity);
        objects.set(identity.objectKey, bytes);
        return identity;
      },
    ),
  ).toBe(f.reports.length);
  const state = {
    fail: false,
    delayMs: 0,
    gate: undefined as Promise<void> | undefined,
  };
  const entered = deferred();
  const read = vi.fn(async (identity: ProgressiveReportArchiveReadIdentity) => {
    entered.resolve();
    await state.gate;
    if (state.delayMs) await delay(state.delayMs);
    if (state.fail) throw Error("disposable cold report read failure");
    return readProgressiveReportArchiveText(
      Readable.from([objects.get(identity.objectKey)!]),
      identity,
    );
  });
  installProgressiveReportArchiveReader({ read }, { timeoutMs: 30_000 });
  return { read, state, entered };
}

async function fixture(
  f: ArchiveFixture,
  nativeWorkerIds = false,
  setup?: (app: FastifyInstance) => void,
  useDefaultOriginalStore = false,
) {
  const { db, executionId: job } = f;
  const report = f.reports[1]!;
  const body = JSON.parse(report.text);
  const [dispatch] = await db.execute(
    sql`SELECT envelope FROM progressive_remote_dispatches WHERE sim_job_id=${job}::uuid`,
  );
  const envelope = dispatch!.envelope as any;
  const [attempt] = await db.execute(
    sql`SELECT * FROM result_attempts WHERE id=${f.attemptId}::uuid`,
  );
  const [point] =
    await db.execute(sql`SELECT point_content_signature FROM progressive_remote_report_sources
    WHERE sim_job_id=${job}::uuid AND sequence=${report.sequence}`);
  const campaign = randomUUID(),
    revision = randomUUID(),
    work = randomUUID(),
    instance = randomUUID();
  const token = "disposable-original-media-worker";
  const remoteResult = nativeWorkerIds
      ? String(attempt!.result_id)
      : randomUUID(),
    remoteAttempt = nativeWorkerIds ? f.attemptId! : randomUUID();
  await db.execute(
    sql`UPDATE calculation_epochs SET current=false WHERE current`,
  );
  await db.execute(
    sql`UPDATE calculation_epochs SET current=true WHERE id=${envelope.scope.epochId}::uuid`,
  );
  await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
    VALUES(${campaign}::uuid,${campaign},'Original media custody fixture',${campaign},'completed')`);
  await db.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
    VALUES(${revision}::uuid,${campaign}::uuid,1,'initial','{}','{}')`);
  await db.execute(
    sql`UPDATE sim_campaigns SET current_plan_revision_id=${revision}::uuid WHERE id=${campaign}::uuid`,
  );
  await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
    VALUES(${envelope.scope.generationId}::uuid,${envelope.scope.epochId}::uuid,${campaign}::uuid,${revision}::uuid,${job},${"c".repeat(64)},2,'complete')`);
  await db.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
    VALUES(${envelope.scope.targetId},${attempt!.airfoil_id}::uuid,'{}') ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
    VALUES(${envelope.scope.generationId}::uuid,${envelope.scope.targetId},${attempt!.simulation_preset_revision_id}::uuid,
      ARRAY[${sql.join(envelope.scope.units.map((unit: any) => sql`${unit.alpha}`),sql`, `)}]::double precision[],'{}')`);
  await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
    VALUES(${work}::uuid,${envelope.scope.generationId}::uuid,${envelope.scope.targetId},2,'complete')`);
  for (const [ordinal, unit] of envelope.scope.units.entries()) {
    await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,state)
      VALUES(${unit.unitId}::uuid,${work}::uuid,${unit.alpha},${ordinal},'initial','{}','fixture','fixture',900,'complete')`);
    await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,sim_job_id)
      VALUES(${unit.token}::uuid,${unit.unitId}::uuid,'fixture',clock_timestamp(),'complete',${job}::uuid)`);
  }
  await db.execute(
    sql`UPDATE sim_jobs SET campaign_id=${campaign}::uuid WHERE id=${job}::uuid`,
  );
  await db.execute(
    sql`UPDATE registered_remote_solvers SET instance_id=${instance},auth_token_hash=${sha(token)} WHERE id=${body.solverId}::uuid`,
  );
  await db.execute(
    sql`UPDATE sync_sweep_promises SET source_instance_id=${instance} WHERE id=${f.promiseId}::uuid`,
  );
  await db.execute(sql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,sequence,point_content_signature,result_attempt_id,remote_result_id,remote_result_attempt_id)
    VALUES(${job}::uuid,${report.sequence},${point!.point_content_signature},${f.attemptId}::uuid,${remoteResult}::uuid,${remoteAttempt}::uuid)`);
  const originals = retainedAttemptContourSourceFixture({
    executionId: job,
    caseSlug: "archive-case",
    aoaDeg: 0,
    sourceInstanceId: instance,
    remoteResultId: remoteResult,
    remoteResultAttemptId: remoteAttempt,
  });
  const sources: OriginalMediaSource[] = originals.images.map((image) => ({
    version: 1,
    solverId: body.solverId,
    sourceInstanceId: instance,
    promiseId: f.promiseId,
    executionId: job,
    assignmentSignature: envelope.contentSignature,
    sequence: report.sequence,
    reportSignature: report.contentSignature,
    pointSignature: String(point!.point_content_signature),
    remoteResultId: remoteResult,
    remoteAttemptId: remoteAttempt,
    mediaId: image.remoteMediaId,
    caseSlug: "archive-case",
    aoaDeg: 0,
    path: image.originalPath,
    mimeType: image.mimeType,
    sha256: image.sha256,
    byteSize: image.byteSize,
  }));
  // The actual public projection has different scaled bytes and IDs. Custody
  // must not compare originals against these hashes or change these rows.
  for (const [index, image] of originals.images.entries()) {
    await db.execute(sql`INSERT INTO result_media(result_id,result_attempt_id,kind,field,role,storage_key,mime_type,sha256,byte_size)
      VALUES(${attempt!.result_id}::uuid,${f.attemptId}::uuid,'image',${image.field},'instantaneous',
        ${"sync/scaled/" + image.remoteMediaId + ".png"},'image/png',${sha("scaled:" + index)},123)`);
  }
  const cloud = originalMediaCloudFixture([
    "isolated-original-media",
    "isolated-frame-images",
  ]);
  const app = Fastify();
  setup?.(app);
  const state = { push: true, fetch: true };
  const authenticate = async (req: FastifyRequest, reply: FastifyReply) => {
    const header = req.headers["x-xfoilfoam-solver-token"];
    const credential = typeof header === "string" ? header : "";
    const [owner] =
      await db.execute(sql`SELECT id,instance_id,auth_token_hash FROM registered_remote_solvers
      WHERE id=${body.solverId}::uuid AND auth_token_hash=${sha(credential)} AND revoked_at IS NULL`);
    if (!owner) {
      reply.code(401).send({ error: "invalid registered worker" });
      return null;
    }
    return {
      id: String(owner.id),
      instanceId: String(owner.instance_id),
      authTokenHash: String(owner.auth_token_hash),
    };
  };
  const frameAuthenticate = async (req: FastifyRequest, reply: FastifyReply) => {
    const credential = req.headers["x-xfoilfoam-solver-token"];
    const [owner] = await db.execute(sql`SELECT id,instance_id,auth_token_hash FROM registered_remote_solvers
      WHERE id=${body.solverId}::uuid AND auth_token_hash=${sha(typeof credential === "string" ? credential : "")} AND revoked_at IS NULL`);
    if (!owner) {
      reply.code(401).send({ error: "invalid registered worker" });
      return null;
    }
    return {
      id: String(owner.id),
      instanceId: String(owner.instance_id),
      authTokenHash: String(owner.auth_token_hash),
    };
  };
  await registerOriginalMediaCustodyRoutes(app, {
    db,
    store: useDefaultOriginalStore
      ? undefined
      : new ResultMediaObjectStore(
          "isolated-original-media",
          "worker-original-media/v1",
          cloud.storage,
        ),
    permit: async (direction) => state[direction],
    authenticate,
  });
  await registerFrameImageCustodyRoutes(app, {
    db,
    store: new ResultMediaObjectStore(
      "isolated-frame-images",
      "worker-frame-images/v1",
      cloud.storage,
    ),
    permit: async (direction) => state[direction],
    authenticate: frameAuthenticate,
  });
  registerRetentionOwnerRead(app, db, authenticate);
  const base = await app.listen({ host: "127.0.0.1", port: 0 });
  const url = (s: OriginalMediaSource) =>
    `${base}/api/sync/v1/progressive-executions/${job}/original-media/${s.mediaId}`;
  const headers = { "x-xfoilfoam-solver-token": token };
  const frameHeaders = headers;
  const put = (
    s: OriginalMediaSource,
    bytes: Buffer,
    overrides: Record<string, string> = {},
  ) =>
    fetch(url(s), {
      method: "PUT",
      headers: {
        ...headers,
        "content-type": "application/octet-stream",
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(s),
        ...overrides,
      },
      body: bytes,
    });
  const verify = (
    r: OriginalMediaCustodyReceipt,
    overrides: Record<string, unknown> = {},
  ) =>
    fetch(url(r.source) + "/verify", {
      method: "POST",
      headers: { ...headers, "content-type": "application/json" },
      body: JSON.stringify({
        sourceSha256: r.sourceSha256,
        generation: r.object.generation,
        challengeId: randomUUID(),
        ...overrides,
      }),
    });
  const uploadReceipt = (
    s: OriginalMediaSource,
    overrides: Record<string, unknown> = {},
  ) =>
    fetch(url(s) + "/upload/receipt", {
      method: "POST",
      headers: {
        ...headers,
        "content-type": "application/json",
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(s),
      },
      body: JSON.stringify({
        sourceSha256: analysisContentHash(s),
        ...overrides,
      }),
    });
  const uploadVerify = (
    r: OriginalMediaCustodyReceipt,
    overrides: Record<string, unknown> = {},
  ) =>
    fetch(url(r.source) + "/upload/verify", {
      method: "POST",
      headers: {
        ...headers,
        "content-type": "application/json",
        [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(r.source),
      },
      body: JSON.stringify({
        sourceSha256: r.sourceSha256,
        generation: r.object.generation,
        challengeId: randomUUID(),
        ...overrides,
      }),
    });
  return {
    db,
    app,
    sources,
    originals,
    cloud,
    state,
    url,
    headers,
    frameHeaders,
    put,
    verify,
    uploadReceipt,
    uploadVerify,
    envelope,
    body,
    campaign,
    base,
    token,
    instance,
    report,
  };
}

async function configureWorker(
  x: Awaited<ReturnType<typeof fixture>>,
  sources: OriginalMediaSource[],
) {
  const source = sources[0]!;
  const base = x.base + "/api/sync/v1";
  await x.db
    .execute(sql`INSERT INTO sync_api_settings(id,instance_id,remote_solver_registered_id,upstream_base_url,remote_solver_auth_token,remote_solver_enabled)
  VALUES(1,${x.instance}::uuid,${source.solverId}::uuid,${base},${x.token},true)
  ON CONFLICT(id) DO UPDATE SET instance_id=excluded.instance_id,remote_solver_registered_id=excluded.remote_solver_registered_id,
    upstream_base_url=excluded.upstream_base_url,remote_solver_auth_token=excluded.remote_solver_auth_token,remote_solver_enabled=true`);
  await x.db.execute(
    sql`UPDATE sync_sweep_promises SET source_base_url=${base} WHERE id=${source.promiseId}::uuid`,
  );
  await x.db
    .execute(sql`UPDATE sim_jobs SET request_payload=request_payload||jsonb_build_object('remoteSolver',true,
  'syncPromiseId',${source.promiseId}::text,'remoteProgressiveExecution',${JSON.stringify(x.envelope)}::jsonb,
  'upstreamBaseUrl',${base}::text) WHERE id=${source.executionId}::uuid`);
  await x.db
    .execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
  VALUES(${source.executionId}::uuid,${source.sequence},${source.reportSignature},${x.report.text}::jsonb,clock_timestamp())`);
  await x.db
    .execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
  VALUES(${source.executionId}::uuid,${source.sequence},${source.reportSignature})`);
  await x.db
    .execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
  VALUES(${source.executionId}::uuid,${source.sequence},${source.remoteAttemptId}::uuid,${source.pointSignature})`);
  const localReceipt = {
    version: 1,
    kind: "retained-progressive-attempt",
    executionId: source.executionId,
    sequence: source.sequence,
    pointContentSignature: source.pointSignature,
    resultId: source.remoteResultId,
    resultAttemptId: source.remoteAttemptId,
    remoteResultId: source.remoteResultId,
    remoteResultAttemptId: source.remoteAttemptId,
    storageOnly: false,
    receivedAt: new Date().toISOString(),
  };
  await x.db
    .execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
  VALUES(${source.executionId}::uuid,${source.sequence},${source.remoteAttemptId}::uuid,${source.pointSignature},${JSON.stringify(localReceipt)}::jsonb)`);
  await x.db.execute(
    sql`DELETE FROM result_media WHERE result_attempt_id=${source.remoteAttemptId}::uuid`,
  );
  for (const [index, original] of sources.entries()) {
    await x.db
      .execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,kind,field,role,render_profile_key,storage_key,mime_type,sha256,byte_size)
      VALUES(${original.mediaId}::uuid,${original.remoteResultId}::uuid,${original.remoteAttemptId}::uuid,
        ${original.mimeType === "video/mp4" ? "video" : "image"},${x.originals.images[index % x.originals.images.length]?.field ?? "pressure"},'instantaneous',
        ${index < x.originals.images.length ? "default:v1:zoom2" : `lookup-fixture:${index}`},
        ${original.path},${original.mimeType},${original.sha256},${original.byteSize})`);
  }
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function pointMediaSources(x: Awaited<ReturnType<typeof fixture>>, f: ArchiveFixture, angle: number) {
  const report = f.reports[angle + 1]!;
  const [attempt] = await x.db.execute(sql`SELECT id,result_id,engine_case_slug FROM result_attempts
    WHERE sim_job_id=${f.executionId}::uuid AND aoa_deg=${angle}`);
  const [point] = await x.db.execute(sql`SELECT point_content_signature FROM progressive_remote_report_sources
    WHERE sim_job_id=${f.executionId}::uuid AND sequence=${report.sequence}`);
  const sources = x.sources.map(source => originalMediaSource({...source,
    sequence:report.sequence,reportSignature:report.contentSignature,pointSignature:String(point!.point_content_signature),
    remoteResultId:String(attempt!.result_id),remoteAttemptId:String(attempt!.id),aoaDeg:angle,
    caseSlug:String(attempt!.engine_case_slug),mediaId:randomUUID(),
    path:`jobs/${f.executionId}/cases/${attempt!.engine_case_slug}/a0/images/${source.path.split("/").at(-1)}`,
  }));
  if (angle) await x.db.execute(sql`INSERT INTO progressive_remote_evidence_receipts
    (sim_job_id,sequence,point_content_signature,result_attempt_id,remote_result_id,remote_result_attempt_id)
    VALUES(${f.executionId}::uuid,${report.sequence},${sources[0]!.pointSignature},${attempt!.id}::uuid,
      ${attempt!.result_id}::uuid,${attempt!.id}::uuid)`);
  return sources;
}

/** Contention needs committed owners visible to independent PostgreSQL sessions.
 * Only the governed graph's disposable DB may retain this fixture; its container
 * cleanup owns these rows. Route transactions use the real root DB, not the
 * ordinary fixture's savepoints or a mocked database. */
async function committedCustodyFixture(twoPoints = false) {
  expect(process.env.ORIGINAL_MEDIA_CUSTODY_DISPOSABLE_DB).toBe("1");
  let seeded: ArchiveFixture | undefined;
  const db = new Proxy(client.db, {
    get(target, property) {
      if (property === "transaction")
        return (run: Parameters<DB["transaction"]>[0]) =>
          target.transaction(async (tx) => {
            try {
              return await run(tx);
            } catch (error) {
              if (
                seeded &&
                error instanceof Error &&
                error.message ===
                  "Rollback disposable progressive report archive fixture"
              )
                return;
              throw error;
            }
          });
      return Reflect.get(target, property, target);
    },
  });
  await withArchiveFixture(
    { ...client, db },
    "remote",
    async (f) => {
      seeded = f;
    },
    { metadataOnlyDiagnostic: true, reportCount: twoPoints ? 3 : 2, historyRepeats: 1,
      ...(twoPoints ? { angles: [0, 1], scientificAngles: { 2: 0, 3: 1 } } : {}) },
  );
  const archiveFixture = { ...seeded!, db: client.db };
  return { ...await fixture(archiveFixture, twoPoints, installSyncAdmission), archiveFixture };
}

it("retries only rolled-back owner lock timeouts with fresh transactions, bounded waits and no cloud replay", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const priorEpochs =
    await client.sql`SELECT id FROM calculation_epochs WHERE current`;
  const x = await committedCustodyFixture();
  const blocker = createClient({ max: 1 }),
    observer = createClient({ max: 1 });
  const transaction = x.db.transaction.bind(x.db);
  const warnings = vi.spyOn(x.app.log, "warn");
  let release = deferred(),
    holding: Promise<unknown> | undefined;
  try {
    for (const [index, mode] of [
      "transient",
      "permanent",
      "changed",
      "deadline",
      "cancelled",
    ].entries()) {
      const source = x.sources[index]!;
      release = deferred();
      const ready = deferred();
      const txids: string[] = [],
        failures: string[] = [];
      const now = performance.now.bind(performance);
      let offset = 0,
        signal: AbortSignal | undefined;
      const clock = vi
        .spyOn(performance, "now")
        .mockImplementation(() => now() + offset);
      const stop = new AbortController();
      const reads = x.cloud.state.reads,
        uploads = x.cloud.state.uploads;
      x.cloud.state.afterRead = async () => {
        x.cloud.state.afterRead = undefined;
        holding = blocker.db.transaction(async (tx) => {
          if (mode === "transient")
            await tx.execute(sql`SELECT id FROM progressive_generations
              WHERE id=${x.envelope.scope.generationId}::uuid FOR NO KEY UPDATE`);
          else
            await tx.execute(sql`SELECT id FROM sim_campaigns
              WHERE id=${x.campaign}::uuid FOR NO KEY UPDATE`);
          ready.resolve();
          await release.promise;
          if (mode === "changed")
            await tx.execute(
              sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${x.campaign}::uuid`,
            );
        });
        await Promise.race([
          ready.promise,
          holding.then(() => {
            throw Error("Missing fixture lock");
          }),
        ]);
      };
      const transactions = vi
        .spyOn(x.db, "transaction")
        .mockImplementation(async (run) => {
          let pid = 0;
          try {
            return await transaction(async (tx) => {
              signal = syncRequestSignal();
              const [session] = await tx.execute(
                sql`SELECT pg_backend_pid() AS pid,txid_current()::text AS txid`,
              );
              pid = Number(session!.pid);
              txids.push(String(session!.txid));
              return run(tx);
            });
          } catch (error) {
            const code = (error as { code?: string }).code;
            if (code === "55P03") {
              failures.push(code);
              const [session] =
                await observer.sql`SELECT state,xact_start FROM pg_stat_activity WHERE pid=${pid}`;
              expect(session).toMatchObject({
                state: "idle",
                xact_start: null,
              });
              // Earlier ownership locks must have gone with the failed tx.
              await observer.db.transaction(async (tx) => {
                await tx.execute(
                  sql`SELECT id FROM registered_remote_solvers WHERE id=${source.solverId}::uuid FOR UPDATE NOWAIT`,
                );
              });
              if (mode === "deadline") offset = 8_001;
              if (mode === "cancelled") {
                stop.abort();
                await expect
                  .poll(() => signal?.aborted, { timeout: 2_000, interval: 5 })
                  .toBe(true);
              }
              if (mode !== "permanent") {
                release.resolve();
                await holding;
              }
            }
            throw error;
          }
        });
      const started = now();
      try {
        const request = fetch(x.url(source), {
          method: "PUT",
          signal: stop.signal,
          headers: {
            ...x.headers,
            "content-type": "application/octet-stream",
            [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
          },
          body: x.originals.bytes[index],
        });
        if (mode === "cancelled") {
          await expect(request).rejects.toThrow();
          await expect
            .poll(() => warnings.mock.lastCall?.[0], {
              timeout: 2_000,
              interval: 5,
            })
            .toMatchObject({
              event: "original_media_put_failed",
              stage: "locked",
            });
        } else {
          const response = await request;
          expect(response.status).toBe(
            mode === "transient" ? 200 : mode === "changed" ? 409 : 503,
          );
          const body = await response.json();
          if (mode === "transient")
            expect(body.sourceSha256).toBe(analysisContentHash(source));
          else
            expect(body).toEqual({
              error:
                "Original media custody or exact cloud verification failed",
            });
        }
        expect(now() - started).toBeLessThan(8_000);
        expect(txids).toHaveLength(
          mode === "permanent"
            ? 3
            : mode === "transient" || mode === "changed"
              ? 2
              : 1,
        );
        expect(new Set(txids).size).toBe(txids.length);
        expect(failures).toHaveLength(mode === "permanent" ? 3 : 1);
        expect(x.cloud.state.uploads - uploads).toBe(1);
        expect(x.cloud.state.reads - reads).toBe(1);
        const rows = await x.db
          .execute(sql`SELECT source_sha256 FROM registered_worker_original_media
          WHERE execution_id=${source.executionId}::uuid AND remote_media_id=${source.mediaId}::uuid`);
        expect(rows).toHaveLength(mode === "transient" ? 1 : 0);
        if (mode === "permanent")
          expect(warnings.mock.lastCall).toEqual([
            {
              event: "original_media_put_failed",
              stage: "locked",
              sqlState: "55P03",
            },
          ]);
      } finally {
        transactions.mockRestore();
        clock.mockRestore();
        release.resolve();
        await holding;
        x.cloud.state.afterRead = undefined;
        await x.db.execute(
          sql`UPDATE sim_campaigns SET status='completed' WHERE id=${x.campaign}::uuid`,
        );
      }
    }
    const source = x.sources[0]!;
    const [stored] = await x.db
      .execute(sql`SELECT source_sha256,source,object_identity FROM registered_worker_original_media
      WHERE execution_id=${source.executionId}::uuid AND remote_media_id=${source.mediaId}::uuid`);
    const receipt: OriginalMediaCustodyReceipt = {
      version: 1,
      sourceSha256: String(stored!.source_sha256),
      source: stored!.source as OriginalMediaSource,
      object: stored!.object_identity as OriginalMediaCustodyReceipt["object"],
    };
    for (const kind of [
      "uploadVerify",
      "verify",
      "uploadReceipt",
      "receipt",
    ] as const) {
      release = deferred();
      const ready = deferred();
      holding = blocker.db.transaction(async (tx) => {
        await tx.execute(
          sql`SELECT id FROM sim_campaigns WHERE id=${x.campaign}::uuid FOR NO KEY UPDATE`,
        );
        ready.resolve();
        await release.promise;
      });
      await Promise.race([
        ready.promise,
        holding.then(() => {
          throw Error("Missing fixture lock");
        }),
      ]);
      let attempts = 0;
      const transactions = vi
        .spyOn(x.db, "transaction")
        .mockImplementation(async (run) => {
          attempts++;
          try {
            return await transaction(run);
          } catch (error) {
            expect((error as { code?: string }).code).toBe("55P03");
            release.resolve();
            await holding;
            throw error;
          }
        });
      const challengeId = randomUUID(),
        reads = x.cloud.state.reads;
      try {
        const response =
          kind === "receipt"
            ? await fetch(x.url(source) + "/receipt", { headers: x.headers })
            : kind === "uploadReceipt"
              ? await x.uploadReceipt(source)
              : await x[kind](receipt, { challengeId });
        expect(response.status).toBe(200);
        const body = await response.json();
        expect(body.sourceSha256).toBe(receipt.sourceSha256);
        expect(body.object.generation).toBe(receipt.object.generation);
        const verifying = kind === "verify" || kind === "uploadVerify";
        if (verifying) expect(body.challengeId).toBe(challengeId);
        expect(x.cloud.state.reads - reads).toBe(verifying ? 1 : 0);
        expect(attempts).toBe(2);
      } finally {
        transactions.mockRestore();
        release.resolve();
        await holding;
      }
    }
  } finally {
    release.resolve();
    await holding;
    await x.app.close();
    await Promise.all([blocker.sql.end(), observer.sql.end()]);
    await client.sql`UPDATE calculation_epochs SET current=false WHERE current`;
    for (const epoch of priorEpochs)
      await client.sql`UPDATE calculation_epochs SET current=true WHERE id=${epoch.id}`;
  }
}, 60_000);

it("recovers a long campaign lock once per metadata request without replaying siblings or cloud proof", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const priorEpochs = await client.sql`SELECT id FROM calculation_epochs WHERE current`;
  const x = await committedCustodyFixture(true);
  const blocker = createClient({ max: 1 }), observer = createClient({ max: 1 });
  const transaction = x.db.transaction.bind(x.db);
  let release = deferred(), holding: Promise<unknown> | undefined;
  const holdCampaign = async () => {
    release = deferred();
    const ready = deferred();
    holding = blocker.db.transaction(async tx => {
      await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${x.campaign}::uuid FOR NO KEY UPDATE`);
      ready.resolve();
      await release.promise;
    });
    await Promise.race([ready.promise, holding.then(() => { throw Error("Missing campaign lock"); })]);
  };
  try {
    const archive = await archivedCustodyReport(x.archiveFixture);
    const other = await pointMediaSources(x, x.archiveFixture, 1);
    const sources = [x.sources[0]!, other[0]!, x.sources[1]!, other[1]!];
    const receipts: OriginalMediaCustodyReceipt[] = [];
    for (const [index, source] of sources.entries()) {
      const response = await x.put(source, x.originals.bytes[Math.floor(index / 2)]!);
      expect(response.status).toBe(200);
      receipts.push(await response.json() as OriginalMediaCustodyReceipt);
    }
    const snapshot = () => x.db.execute(sql`SELECT to_jsonb(m) AS item FROM registered_worker_original_media m
      WHERE execution_id=${sources[0]!.executionId}::uuid ORDER BY remote_media_id`);
    const before = await snapshot();
    const warnings = vi.spyOn(x.app.log, "warn");
    const rechecks = vi.spyOn(custody, "recheckOriginalMediaCustody");
    const uploads = x.cloud.state.uploads;
    for (const mode of ["collection", "verify", "rollback-failure", "cancel", "drift"] as const) {
      // Start with exact warm proofs. Discard evicts the shared cache on a
      // timeout. Only the original request's frozen proof survives for retry.
      for (const source of sources.slice(0, 2)) {
        const warm = await x.uploadReceipt(source);
        expect(warm.status).toBe(200);
        await warm.json();
      }
      rechecks.mockClear();
      archive.read.mockClear();
      warnings.mockClear();
      const reads = x.cloud.state.reads, txids: string[] = [];
      const initial = mode === "collection" ? 1 : 0;
      const stop = new AbortController();
      let failed = 0, priorLimitMs = 0, resumeMs = 0, pid = 0;
      const start = performance.now();
      const transactions = vi.spyOn(x.db, "transaction").mockImplementation(async run => {
        const index = txids.length - initial;
        if (index === 0 || (mode === "drift" && index === 4)) await holdCampaign();
        if (index === 3) {
          // Keep the campaign blocked beyond the old cutoff. Before any new
          // transaction, the single-connection pool and epoch must be free.
          resumeMs = performance.now() - start;
          const [idle] = await observer.sql`SELECT state,xact_start FROM pg_stat_activity WHERE pid=${pid}`;
          expect(idle).toMatchObject({ state: "idle", xact_start: null });
          await observer.db.transaction(async tx => {
            await tx.execute(sql`SELECT id FROM calculation_epochs WHERE id=${x.envelope.scope.epochId}::uuid FOR UPDATE NOWAIT`);
          });
          if (mode === "drift")
            await observer.db.execute(sql`UPDATE progressive_remote_reports SET report=report
              WHERE sim_job_id=${sources[0]!.executionId}::uuid AND sequence=${sources[0]!.sequence}`);
          release.resolve();
          await holding;
        }
        try {
          return await transaction(async tx => {
            const [session] = await tx.execute(sql`SELECT pg_backend_pid() AS pid,txid_current()::text AS txid`);
            pid = Number(session!.pid);
            txids.push(String(session!.txid));
            return run(tx);
          });
        } catch (error) {
          if (custody.originalMediaOwnerLockFailure(error) === "campaign-timeout") {
            failed++;
            if (mode === "rollback-failure") throw Object.assign(Error("connection failure"), { cause: error });
            if (failed === 3) {
              priorLimitMs = performance.now() - start;
              if (mode === "cancel") setImmediate(() => stop.abort());
            }
          }
          throw error;
        }
      });
      try {
        const challengeId = randomUUID();
        const request = mode === "verify" ? x.uploadVerify(receipts[0]!, { challengeId }) :
          fetch(`${x.base}/api/sync/v1/progressive-executions/${sources[0]!.executionId}/original-media/upload/receipts`, {
            method: "POST", signal: stop.signal, headers: { ...x.headers, "content-type": "application/json" },
            body: JSON.stringify({ sources: (mode === "cancel" || mode === "rollback-failure" ? sources.slice(0, 1) : sources)
              .map(source => ({ source, sourceSha256: analysisContentHash(source) })) }),
          });
        if (mode === "cancel") {
          await expect(request).rejects.toThrow();
          await expect.poll(() => warnings.mock.lastCall?.[0], { timeout: 2_000 })
            .toMatchObject({ event: "original_media_receipt_failed" });
        } else {
          const response = await request;
          expect(response.status).toBe(200);
          const body = await response.json();
          if (mode === "verify") {
            expect(body).toMatchObject({ challengeId, sourceSha256: receipts[0]!.sourceSha256,
              object: { generation: receipts[0]!.object.generation } });
          } else if (mode === "rollback-failure") {
            expect(body.items).toEqual([{ status: 503, sourceSha256: receipts[0]!.sourceSha256 }]);
          } else {
            // Drift loses its own proof. The second group cannot spend a
            // second long wait on this request, even under the same lock.
            expect(body.items).toEqual(receipts.map((receipt, index) => mode === "drift"
              ? { status: index % 2 ? 503 : 409, sourceSha256: receipt.sourceSha256 }
              : { status: 200, sourceSha256: receipt.sourceSha256, receipt }));
          }
        }
        expect(txids).toHaveLength({ collection: 5, verify: 4, "rollback-failure": 1, cancel: 3, drift: 7 }[mode]);
        expect(new Set(txids).size).toBe(txids.length);
        expect(rechecks).toHaveBeenCalledTimes(txids.length);
        expect(failed).toBe(mode === "rollback-failure" ? 1 : mode === "drift" ? 6 : 3);
        const calls = rechecks.mock.calls.slice(initial, initial + 4);
        expect(calls.every(call => call[3] === calls[0]![3] && call[2].sequence === sources[initial]!.sequence)).toBe(true);
        expect(archive.read).not.toHaveBeenCalled();
        expect(x.cloud.state.reads - reads).toBe(mode === "verify" ? 1 : 0);
        expect(x.cloud.state.uploads).toBe(uploads);
        if (mode === "collection" || mode === "verify") {
          expect(resumeMs - priorLimitMs).toBeGreaterThanOrEqual(4_450);
          expect(resumeMs).toBeLessThan(13_000);
          console.info("original-media campaign lock recovery", { mode, priorLimitMs: Math.round(priorLimitMs),
            resumeMs: Math.round(resumeMs), elapsedMs: Math.round(performance.now() - start),
            failed, reportReads: archive.read.mock.calls.length, objectReads: x.cloud.state.reads - reads });
        }
      } finally {
        transactions.mockRestore();
        release.resolve();
        await holding;
      }
      expect(await snapshot()).toEqual(before);
    }
  } finally {
    release.resolve();
    await holding;
    await x.app.close();
    await Promise.all([blocker.sql.end(), observer.sql.end()]);
    await client.sql`UPDATE calculation_epochs SET current=false WHERE current`;
    for (const epoch of priorEpochs)
      await client.sql`UPDATE calculation_epochs SET current=true WHERE id=${epoch.id}`;
  }
}, 90_000);

it("does not retry cloud failures, non-lock errors, conflicts, writes or an uncertain commit", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f),
        source = x.sources[0]!;
      const transaction = x.db.transaction.bind(x.db);
      const transactions = vi.spyOn(x.db, "transaction");
      try {
        const uploaded = await x.put(source, x.originals.bytes[0]);
        expect(uploaded.status).toBe(200);
        await uploaded.body?.cancel();
        transactions.mockClear();
        const sqlError = () =>
          Object.assign(Error("private SQL and credentials"), {
            code: "55P03",
          });
        const cloud = vi
          .spyOn(ResultMediaObjectStore.prototype, "verifyObject")
          .mockRejectedValueOnce(sqlError());
        expect((await x.put(source, x.originals.bytes[0])).status).toBe(503);
        expect(transactions).not.toHaveBeenCalled();
        cloud.mockRestore();
        const recheck = vi.spyOn(custody, "recheckOriginalMediaCustody");
        // A lookalike SQLSTATE or HTTP error chain is not a driver rollback.
        for (const error of [sqlError(), Object.assign(Error("busy"), { statusCode: 503, cause: sqlError() })]) {
          transactions.mockClear();
          recheck.mockRejectedValueOnce(error);
          const response = await x.uploadReceipt(source);
          expect(response.status).toBe(503);
          await response.body?.cancel();
          expect(transactions).toHaveBeenCalledTimes(1);
        }
        for (const error of [
          Error("55P03 is only text"),
          ...["57014", "40001", "08006"].map((code) =>
            Object.assign(Error("private"), { code }),
          ),
          Object.assign(new custody.OriginalMediaCustodyConflict("private"), {
            cause: sqlError(),
          }),
        ]) {
          transactions.mockClear();
          recheck.mockRejectedValueOnce(error);
          const response = await x.put(source, x.originals.bytes[0]);
          expect(response.status).toBe(
            error instanceof custody.OriginalMediaCustodyConflict ? 409 : 503,
          );
          await response.body?.cancel();
          expect(transactions).toHaveBeenCalledTimes(1);
        }
        recheck.mockRestore();
        transactions.mockClear();
        const record = vi
          .spyOn(custody, "recordOriginalMediaCustody")
          .mockRejectedValueOnce(sqlError());
        expect((await x.put(source, x.originals.bytes[0])).status).toBe(503);
        expect(transactions).toHaveBeenCalledTimes(1);
        record.mockRestore();
        transactions.mockClear();
        transactions.mockImplementationOnce(async (run) => {
          await transaction(run);
          throw sqlError(); // An acknowledgement lost after commit cannot be replayed.
        });
        const uncertain = await x.put(source, x.originals.bytes[0]);
        expect(uncertain.status).toBe(503);
        expect(await uncertain.json()).toEqual({
          error: "Original media custody or exact cloud verification failed",
        });
        expect(transactions).toHaveBeenCalledTimes(1);
        expect(x.cloud.state.uploads).toBe(1);
        transactions.mockClear();
        const rollback = vi
          .spyOn(custody, "recheckOriginalMediaCustody")
          .mockRejectedValueOnce(sqlError());
        transactions.mockImplementationOnce(async (run) => {
          try {
            return await transaction(run);
          } catch {
            throw sqlError();
          } // A different rollback/connection error is not proof of rollback.
        });
        const rollbackFailure = await x.put(source, x.originals.bytes[0]);
        expect(rollbackFailure.status).toBe(503);
        await rollbackFailure.body?.cancel();
        expect(transactions).toHaveBeenCalledTimes(1);
        rollback.mockRestore();
        transactions.mockClear();
        const now = performance.now.bind(performance);
        let offset = 0;
        const clock = vi
          .spyOn(performance, "now")
          .mockImplementation(() => now() + offset);
        let restoreSettings: unknown;
        const restore = vi
          .spyOn(custody, "recheckOriginalMediaCustody")
          .mockImplementationOnce(async (db) => {
            const [settings] =
              await db.execute(sql`SELECT current_setting('lock_timeout') AS lock,
            current_setting('statement_timeout') AS statement`);
            restoreSettings = settings;
            throw sqlError();
          });
        try {
          transactions.mockImplementationOnce((run) =>
            transaction(async (tx) => {
              offset = 8_001; // Pool wait must not change a restore's single-attempt limits.
              return run(tx);
            }),
          );
          const response = await fetch(x.url(source), { headers: x.headers });
          expect(response.status).toBe(503);
          await response.body?.cancel();
          expect(transactions).toHaveBeenCalledTimes(1);
          expect(restore).toHaveBeenCalledTimes(1);
          expect(restoreSettings).toEqual({ lock: "2s", statement: "15s" });
        } finally {
          restore.mockRestore();
          clock.mockRestore();
        }
      } finally {
        transactions.mockRestore();
        await x.app.close();
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
});

type OriginalMediaRequestKind = "receipt" | "verify" | "put" | "lookup";
function originalMediaRequestKind(
  url: string,
): OriginalMediaRequestKind | null {
  if (url.endsWith("/original-media/upload/receipts")) return "lookup";
  const match =
    /\/original-media\/[^/]+(?:\/(upload\/receipt|upload\/verify|receipt|verify))?$/.exec(
      url,
    );
  if (!match) return null;
  if (!match[1]) return "put";
  return match[1].endsWith("receipt") ? "receipt" : "verify";
}

// These rollback fixtures host worker and hub schemas in one process. A whole
// HTTP wave owns the simulated hub role; an early response must not restore it
// while another registered request is still in flight.
function workerHttp(request: typeof fetch = globalThis.fetch) {
  const nativeFetch = globalThis.fetch;
  let active = 0;
  let role: string | undefined;
  vi.stubGlobal(
    "fetch",
    async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
      if (active++ === 0) role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
      try {
        return await request(input, init);
      } finally {
        if (--active === 0) process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
      }
    },
  );
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
  return nativeFetch;
}

function retirementInventory(sources: OriginalMediaSource[]) {
  return {
    rows: sources.map((s) => ({
      id: s.mediaId,
      result_id: s.remoteResultId,
      result_attempt_id: s.remoteAttemptId,
      storage_key: s.path,
      mime_type: s.mimeType,
      sha256: s.sha256,
      byte_size: s.byteSize,
    })),
    files: sources.map((s) => ({
      path: s.path.slice(`jobs/${s.executionId}/`.length),
      sha256: s.sha256,
      byteSize: s.byteSize,
    })),
    points: sources.map((s) => ({
      attemptId: s.remoteAttemptId,
      resultId: s.remoteResultId,
      pointSignature: s.pointSignature,
    })),
  };
}

function mediaProbe(legacyLookup = false) {
  type Request = {
    kind: OriginalMediaRequestKind;
    mediaId: string;
    peers: string[];
  };
  const started: Request[] = [],
    finished: Request[] = [];
  const active = new Set<Request>();
  const idle: (() => void)[] = [];
  const requests = new WeakMap<FastifyRequest, Request>();
  const state = {
    peak: 0,
    legacyLookup,
    refusePuts: false,
    respond: undefined as
      | ((
          req: FastifyRequest,
          reply: FastifyReply,
          payload: string,
        ) => Promise<string | Readable>)
      | undefined,
  };
  return {
    started,
    finished,
    active,
    state,
    idle: () =>
      active.size
        ? new Promise<void>((done) => idle.push(done))
        : Promise.resolve(),
    reset() {
      started.length = finished.length = state.peak = 0;
    },
    setup(app: FastifyInstance) {
      installSyncAdmission(app);
      // Real admission lanes, with no fixture solver work behind these probes.
      app.get("/api/sync/v1/status", async () => ({ probe: true }));
      app.get("/api/sync/v1/progressive-executions", async () => ({ assignments: [] }));
      app.post(
        "/api/sync/v1/progressive-executions/:executionId/reports",
        async () => ({ probe: true }),
      );
      app.addHook("onRequest", async (req, reply) => {
        // Existing wave/stream tests also prove rolling compatibility with a
        // hub that exposes only the original single-source endpoints.
        if (state.legacyLookup && originalMediaRequestKind(req.url) === "lookup")
          return reply.code(404).send({ error: "legacy fixture route" });
        const match = /\/original-media\/([^/]+)/.exec(req.url);
        const kind = originalMediaRequestKind(req.url);
        if (!match || !kind) return;
        const request: Request = {
          kind,
          mediaId: match[1]!,
          peers: [...active].map((r) => r.mediaId).concat(match[1]!),
        };
        requests.set(req, request);
        started.push(request);
        active.add(request);
        state.peak = Math.max(state.peak, active.size);
        let closed = false;
        const finish = () => {
          if (closed) return;
          closed = true;
          finished.push(request);
          active.delete(request);
          if (!active.size) for (const done of idle.splice(0)) done();
        };
        reply.raw.once("finish", finish);
        reply.raw.once("close", finish);
        if (state.refusePuts && kind === "put")
          return reply.code(503).send({ error: "fixture peer pressure" });
      });
      app.addHook("onSend", async (req, reply, payload) => {
        if (!requests.has(req) || !state.respond) return payload;
        return state.respond(req, reply, String(payload));
      });
    },
  };
}

it.each([8, 64])("looks up %i originals in bounded signed-point groups and replays pins without rediscovery", async (size) => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(client, "remote", async f => {
    const probe = mediaProbe(), x = await fixture(f, true, probe.setup);
    const root = await mkdtemp(join(tmpdir(), "original-media-lookup-"));
    const release = deferred(), entered = deferred();
    let pending: ReturnType<typeof prepareWorkerRetirementOriginalMedia> | undefined;
    try {
      const sources = Array.from({ length: size }, (_, index) => {
        const source = x.sources[index % 8]!;
        return { ...source, mediaId: index < 8 ? source.mediaId : randomUUID(),
          path: source.path.replace(/\/evidence\/scaled_media\/default_v1_zoom2\/v16\//, "/images/")
            .replace(/\.png$/, `-${index}.png`) };
      });
      await configureWorker(x, sources);
      await archivedCustodyReport(f);
      for (const [index, source] of sources.entries()) {
        await mkdir(dirname(join(root, source.path)), { recursive: true });
        await writeFile(join(root, source.path), x.originals.bytes[index % 8]!);
        if (index === size - 1) continue;
        const put = await x.put(source, x.originals.bytes[index % 8]!);
        expect(put.status).toBe(200);
        await put.json();
      }
      const nativeFetch = workerHttp();
      x.state.fetch = false; // Only the incumbent registered-worker push authority.
      const inventory = retirementInventory(sources);
      const run = (prior?: OriginalMediaCustodyReceipt[], transfer = false, signal = AbortSignal.timeout(90_000)) =>
        prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
          ...inventory, prior, ...(transfer ? { transfer: { mediaRoot: root } } : {}), signal,
        });
      const tail = await readWorkerOriginalMediaCustodies(x.db, sources.slice(-4), AbortSignal.timeout(30_000));
      expect(tail!.slice(0, 3).every(value => !(value instanceof Error))).toBe(true);
      expect(tail![3]).toBeInstanceOf(Error);
      expect((tail![3] as Error).message).toContain("409");
      const beforeMissing = x.cloud.state.reads;
      await expect(run()).rejects.toThrow(/409/);
      expect(x.cloud.state.reads).toBe(beforeMissing); // No partial job is challenged.
      // One missing member uses the normal create-only path, not a bulk upload.
      await putWorkerOriginalMediaCustody(x.db, root, f.executionId, sources.at(-1)!.mediaId);
      const before = await archiveSnapshot(f);
      const immutableRows = async () => [...await x.db.execute(sql`
        SELECT to_jsonb(m)::text AS row FROM registered_worker_original_media m
        WHERE execution_id=${f.executionId}::uuid ORDER BY remote_media_id`)];
      const receiptsBefore = await immutableRows();
      let fault = "", hold = false;
      probe.state.respond = async (req, reply, payload) => {
        const kind = originalMediaRequestKind(req.url);
        if (kind === "receipt" || kind === "lookup") await delay(50);
        if (kind === "lookup" && hold) {
          hold = false;
          entered.resolve();
          await release.promise;
        }
        if (kind !== "lookup" || !fault) return payload;
        if (fault === "oversize") return " ".repeat(16 * 1024 + 1);
        const body = JSON.parse(payload);
        if (fault === "reorder") body.items.reverse();
        if (fault === "truncate") body.items.pop();
        if (fault === "identity") body.items[1].receipt.source.assignmentSignature = "f".repeat(64);
        if (fault === "generation") body.items[1].receipt.object.generation = "9007199254740993124";
        if (fault === "partial503") {
          body.items[0] = { sourceSha256: body.items[0].sourceSha256, status: 409 };
          body.items[1] = { sourceSha256: body.items[1].sourceSha256, status: 503 };
        }
        return JSON.stringify(body);
      };
      const currentCheck = custody.recheckOriginalMediaCustody;
      const checks = vi.spyOn(custody, "recheckOriginalMediaCustody");
      probe.state.legacyLookup = true;
      probe.reset();
      const baselineReads = x.cloud.state.reads, serialStart = performance.now();
      const baseline = await run();
      const legacyMs = performance.now() - serialStart;
      await probe.idle();
      expect(probe.started.filter(r => r.kind === "receipt")).toHaveLength(size);
      expect(probe.started.filter(r => r.kind === "verify")).toHaveLength(size);
      expect(x.cloud.state.reads - baselineReads).toBe(size);
      expect(checks).toHaveBeenCalledTimes(size * 2);
      checks.mockClear();
      probe.reset();
      probe.state.legacyLookup = false;
      const batchReads = x.cloud.state.reads, batchStart = performance.now();
      hold = true;
      pending = run();
      await Promise.race([entered.promise, pending.then(() => { throw Error("No bounded lookup"); })]);
      expect(probe.active.size).toBe(1);
      const traffic = await Promise.all([
        nativeFetch(x.base + "/api/sync/v1/status"),
        nativeFetch(x.base + "/api/sync/v1/progressive-executions"),
        nativeFetch(x.base + `/api/sync/v1/progressive-executions/${f.executionId}/reports`, { method: "POST" }),
      ]);
      for (const response of traffic) {
        expect(response.status).toBe(200);
        await response.json();
      }
      release.resolve();
      const batched = await pending, batchMs = performance.now() - batchStart;
      await probe.idle();
      expect(probe.started.filter(r => r.kind === "lookup")).toHaveLength(size / 4);
      expect(probe.started.filter(r => r.kind === "receipt")).toHaveLength(0);
      expect(probe.started.filter(r => r.kind === "verify")).toHaveLength(size);
      expect(checks).toHaveBeenCalledTimes(size + size / 4);
      expect(x.cloud.state.reads - batchReads).toBe(size);
      expect(batched.map(p => p.receipt)).toEqual(baseline.map(p => p.receipt));
      expect(new Set(batched.map(p => p.challengeId)).size).toBe(size);
      expect(probe.state.peak).toBeLessThanOrEqual(2);
      expect(batchMs).toBeLessThan(legacyMs * 0.9);
      probe.reset();
      checks.mockClear();
      const replayReads = x.cloud.state.reads, replayStart = performance.now();
      const replay = await run(batched.map(p => p.receipt));
      const replayMs = performance.now() - replayStart;
      await probe.idle();
      expect(probe.started).toHaveLength(size);
      expect(probe.started.every(r => r.kind === "verify")).toBe(true);
      expect(checks).toHaveBeenCalledTimes(size);
      expect(x.cloud.state.reads - replayReads).toBe(size);
      expect(replay.map(p => p.receipt)).toEqual(batched.map(p => p.receipt));
      expect(replay.every(p => p.readback.object.generation === x.cloud.generation)).toBe(true);
      console.info("original-media bounded lookup protocol", { size, legacyMs: Math.round(legacyMs),
        batchMs: Math.round(batchMs), replayMs: Math.round(replayMs), legacyDiscovery: size,
        batchDiscovery: size / 4, replayDiscovery: 0, freshReadsPerPass: size });
      // A late partial error must not trigger PUT, fallback, or a fresh challenge.
      for (const [mode, message] of [["partial503", /503/], ["oversize", /byte limit/],
        ["reorder", /exact source/], ["truncate", /exact inventory/], ["identity", /exact source/],
        ["generation", /409/]] as const) {
        fault = mode;
        probe.reset();
        const held = await run(undefined, true).catch(error => error);
        expect(held).toBeInstanceOf(Error);
        expect(held.message).toMatch(message);
        if (mode === "partial503") expect(workerRetirementDiagnostic(held)).toMatchObject({
          phase: "receipt", code: "receipt-item-held", httpStatus: 200, itemStatus: 503,
        });
        await probe.idle();
        expect(probe.started.some(r => r.kind === "put" || r.kind === "receipt")).toBe(false);
        if (mode !== "generation") expect(probe.started.some(r => r.kind === "verify")).toBe(false);
        expect(probe.active.size).toBe(0);
      }
      fault = "";
      // One altered source cannot inherit its siblings' shared signed proof.
      const changed = sources.slice(0, 4).map(s => ({ ...s }));
      changed[3]!.reportSignature = "f".repeat(64);
      const isolated = await readWorkerOriginalMediaCustodies(x.db, changed, AbortSignal.timeout(30_000));
      expect(isolated!.slice(0, 3).every(value => !(value instanceof Error))).toBe(true);
      expect(isolated![3]).toBeInstanceOf(Error);
      await x.db.execute(sql`UPDATE progressive_generations SET benchmark_only=true
        WHERE id=${x.envelope.scope.generationId}::uuid`);
      const obsolete = await readWorkerOriginalMediaCustodies(x.db, sources.slice(0, 4), AbortSignal.timeout(30_000));
      expect(obsolete!.every(value => value instanceof Error && value.message.includes("409"))).toBe(true);
      await x.db.execute(sql`UPDATE progressive_generations SET benchmark_only=false
        WHERE id=${x.envelope.scope.generationId}::uuid`);
      // Current authority is reacquired after preparing shared signed proof.
      checks.mockImplementationOnce(async (...args) => {
        await x.db.execute(sql`UPDATE progressive_generations SET benchmark_only=true
          WHERE id=${x.envelope.scope.generationId}::uuid`);
        return currentCheck(...args);
      });
      const changedDuring = await readWorkerOriginalMediaCustodies(x.db, sources.slice(0, 4), AbortSignal.timeout(30_000));
      expect(changedDuring!.every(value => value instanceof Error && value.message.includes("409"))).toBe(true);
      await x.db.execute(sql`UPDATE progressive_generations SET benchmark_only=false
        WHERE id=${x.envelope.scope.generationId}::uuid`);
      const collection = `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/original-media/upload/receipts`;
      for (const selected of [sources.slice(0, 5), [sources[0]!, sources[0]!]]) {
        const rejected = await fetch(collection, { method: "POST", headers: { ...x.headers, "content-type": "application/json" },
          body: JSON.stringify({ sources: selected.map(source => ({ source, sourceSha256: analysisContentHash(source) })) }) });
        expect(rejected.status).toBe(400);
        await rejected.body?.cancel();
      }
      x.state.push = false;
      await expect(readWorkerOriginalMediaCustodies(x.db, sources.slice(0, 4), AbortSignal.timeout(30_000))).rejects.toThrow(/403/);
      x.state.push = true;
      probe.reset();
      x.cloud.state.failTail = true;
      await expect(run(batched.map(p => p.receipt))).rejects.toThrow(/503/);
      await probe.idle();
      expect(probe.started.filter(r => r.kind === "verify")).toHaveLength(2);
      expect(probe.started).toHaveLength(2);
      x.cloud.state.failTail = false;
      expect(await archiveSnapshot(f)).toEqual(before);
      expect(await immutableRows()).toEqual(receiptsBefore);
      expect(x.cloud.pins.every(g => g === x.cloud.generation)).toBe(true);
      for (const [index, source] of sources.entries())
        expect(await readFile(join(root, source.path))).toEqual(x.originals.bytes[index % 8]!);
      // Long legal source paths reduce metadata grouping before transfer; the
      // 16-KiB request/response ceiling is never widened for a large inventory.
      if (size === 8) {
        const long = sources.slice(0, 4).map((source, index) => ({ ...source, mediaId: randomUUID(),
          path: `jobs/${source.executionId}/cases/${source.caseSlug}/${"metadata-segment/".repeat(110)}images/long-${index}.png` }));
        for (const [index, source] of long.entries()) {
          await x.db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,kind,field,role,render_profile_key,storage_key,mime_type,sha256,byte_size)
            VALUES(${source.mediaId}::uuid,${source.remoteResultId}::uuid,${source.remoteAttemptId}::uuid,
              'image','pressure','instantaneous',${`lookup-long:${index}`},${source.path},${source.mimeType},${source.sha256},${source.byteSize})`);
          const put = await x.put(source, x.originals.bytes[index]!);
          expect(put.status).toBe(200);
          await put.json();
        }
        probe.reset();
        const proof = await prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
          ...retirementInventory(long), signal: AbortSignal.timeout(30_000),
        });
        await probe.idle();
        expect(proof.map(p => p.receipt.source)).toEqual(long);
        expect(probe.started.filter(r => r.kind === "lookup")).toHaveLength(1);
        expect(probe.started.filter(r => r.kind === "receipt")).toHaveLength(1);
        expect(probe.started.filter(r => r.kind === "verify")).toHaveLength(4);
      }
    } finally {
      release.resolve();
      await pending?.catch(() => {});
      vi.unstubAllGlobals();
      await x.app.close();
      await rm(root, { recursive: true, force: true });
    }
  }, { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 });
}, 180_000);

function observeWorkerOwnerLoads(db: DB) {
  const execute = db.execute.bind(db), dialect = new PgDialect();
  let count = 0, sources = 0;
  const observer = vi.spyOn(db, "execute").mockImplementation((...args) => {
    const statement = dialect.sqlToQuery(args[0] as SQL).sql;
    if (statement.includes(" AS worker_instance")) count++;
    if (statement.includes("FROM result_media media") &&
        statement.includes("JOIN progressive_worker_hub_receipts retained")) sources++;
    return execute(...args);
  });
  return { get count() { return count; }, get sources() { return sources; },
    reset() { count = sources = 0; }, restore() { observer.mockRestore(); } };
}

it("groups interleaved eight-point receipt discovery without changing source order or fresh object reads", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const angles = Array.from({length:8},(_,index) => index);
  await withArchiveFixture(client,"remote",async f => {
    const probe = mediaProbe(), x = await fixture(f,true,probe.setup);
    const root = await mkdtemp(join(tmpdir(),"original-media-eight-point-"));
    const byPoint: OriginalMediaSource[][] = [];
    try {
      await archivedCustodyReport(f);
      for (const angle of angles) {
        const report = f.reports[angle+1]!;
        const sources = await pointMediaSources(x, f, angle);
        await configureWorker({...x,report},sources);
        for (const [index,source] of sources.entries()) {
          await mkdir(dirname(join(root,source.path)),{recursive:true});
          await writeFile(join(root,source.path),x.originals.bytes[index]!);
          const response = await x.put(source,x.originals.bytes[index]!);
          expect(response.status).toBe(200);
          await response.json();
        }
        byPoint.push(sources);
      }
      workerHttp();
      x.state.fetch = false;
      const interleaved = Array.from({length:8},(_,field) => byPoint.map(point => point[field]!)).flat();
      const checks = vi.spyOn(custody,"recheckOriginalMediaCustody");
      // Same existing collection route, with the old mixed-point request order.
      for (let index=0;index<interleaved.length;index+=4)
        expect((await readWorkerOriginalMediaCustodies(x.db,interleaved.slice(index,index+4),AbortSignal.timeout(30_000)))!
          .every(receipt => !(receipt instanceof Error))).toBe(true);
      expect(checks).toHaveBeenCalledTimes(64);
      const owners = observeWorkerOwnerLoads(x.db);
      try {
        for (const sources of [interleaved,[...interleaved].reverse(),[...interleaved.slice(13),...interleaved.slice(0,13)]]) {
          checks.mockClear();owners.reset();probe.reset();
          let lookups = 0;
          probe.state.respond = async (req,_reply,payload) => {
            if (originalMediaRequestKind(req.url) === "lookup") {
              const inputs = (req.body as {sources:{source:OriginalMediaSource}[]}).sources;
              expect(inputs).toHaveLength(4);
              expect(new Set(inputs.map(input => originalMediaPointBinding(input.source))).size).toBe(1);
              lookups++;
            }
            return payload;
          };
          const reads = x.cloud.state.reads;
          const proofs = await prepareWorkerRetirementOriginalMedia(x.db,f.executionId,{
            ...retirementInventory(sources),signal:AbortSignal.timeout(90_000),
          });
          await probe.idle();
          expect(lookups).toBe(16);
          expect(checks).toHaveBeenCalledTimes(16+64);
          // One initial inventory, 16 receipt owners, then fresh ownership
          // and exact source reads before AND after each object challenge.
          expect(owners.count).toBe(1+16+2*64);
          expect(owners.sources).toBe(1+2*64);
          expect(proofs.map(proof => proof.receipt.source)).toEqual(sources);
          expect(new Set(proofs.map(proof => proof.challengeId)).size).toBe(64);
          expect(x.cloud.state.reads-reads).toBe(64);
          expect(probe.state.peak).toBeLessThanOrEqual(2);
        }
        owners.reset();
        const source = interleaved[0]!;
        expect((await readCurrentWorkerOriginalMediaCustody(x.db,source.executionId,source.mediaId,AbortSignal.timeout(30_000))).source)
          .toEqual(source);
        expect(owners.count).toBe(1);
        expect(owners.sources).toBe(1);
        owners.reset();
        await putWorkerOriginalMediaCustody(x.db,root,source.executionId,source.mediaId);
        expect(owners.count).toBe(2);
        expect(owners.sources).toBe(2);
        console.info("eight-point receipt discovery SQL",{images:64,ungroupedReceiptChecks:64,
          groupedReceiptChecks:16,initialOwnerLoads:1,initialSourceJoins:1,workerOwnerLoadsPerVerification:2,singleReceiptOwnerLoads:1});
      } finally { owners.restore(); }
    } finally {
      vi.unstubAllGlobals();await x.app.close();await rm(root,{recursive:true,force:true});
    }
  },{metadataOnlyDiagnostic:true,reportCount:9,historyRepeats:1,angles,
    scientificAngles:Object.fromEntries(angles.map(angle => [angle+2,angle]))});
},240_000);

it("prepares 64 missing native PNGs with 64 retained selected PNGs through registered custody", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(client, "remote", async f => {
    const probe = mediaProbe();
    const x = await fixture(f, true, probe.setup);
    const root = await mkdtemp(join(tmpdir(), "dual-original-media-waves-"));
    const aggregate = {
      planSha256: sha("dual-wave-plan"),
      scientificSha256: sha("dual-wave-science"),
      mediaSha256: sha("dual-wave-media"),
    };
    const selectedBytes = Array.from({ length: x.originals.bytes.length }, (_, index) =>
      x.originals.bytes[index]!,
    );
    const nativeBytes = selectedBytes.map(bytes => execFileSync("ffmpeg", [
      "-nostdin", "-v", "error", "-f", "image2pipe", "-i", "pipe:0",
      "-vf", "scale=64:64", "-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "pipe:1",
    ], { input: bytes, maxBuffer: 8 * 1024 ** 2 }));
    expect(selectedBytes.every(bytes => bytes.length <= 256 * 1024)).toBe(true);
    expect(nativeBytes.every(bytes => bytes.length <= 256 * 1024)).toBe(true);
    const selected = Array.from({ length: 64 }, (_, index) => {
      const base = x.sources[index % x.sources.length]!;
      const bytes = selectedBytes[index % selectedBytes.length]!;
      const name = base.path.split("/").at(-1)!;
      return originalMediaSource({
        ...base,
        mediaId: randomUUID(),
        aoaDeg: base.aoaDeg,
        path: `jobs/${f.executionId}/cases/${base.caseSlug}/a${index}/evidence/scaled_media/default_v1_zoom2/v1/${name}`,
        sha256: sha(bytes),
        byteSize: bytes.length,
      });
    });
    const nativeFiles = selected.map((source, index) => {
      const name = source.path.split("/").at(-1)!;
      const bytes = nativeBytes[index % nativeBytes.length]!;
      return {
        path: `cases/${source.caseSlug}/a${index}/images/${name}`,
        sha256: sha(bytes),
        byteSize: bytes.length,
      };
    });
    const natives = selected.map((source, index) =>
      nativeOriginalSource(source, nativeFiles[index]!, aggregate),
    );
    try {
      await configureWorker(x, selected);
      await x.db.execute(sql`UPDATE sim_jobs SET strip_report=coalesce(strip_report,'{}'::jsonb) ||
        jsonb_build_object('closedProgressiveFiles',${JSON.stringify(aggregate)}::jsonb)
        WHERE id=${f.executionId}::uuid`);
      const [aggregateRow] = await x.db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS aggregate
        FROM sim_jobs WHERE id=${f.executionId}::uuid`);
      expect(aggregateRow!.aggregate).toEqual(aggregate);
      for (const [index, source] of selected.entries()) {
        const bytes = selectedBytes[index % selectedBytes.length]!;
        await mkdir(dirname(join(root, source.path)), { recursive: true });
        await writeFile(join(root, source.path), bytes);
        const response = await x.put(source, bytes);
        expect(response.status).toBe(200);
        await response.json();
      }
      for (const [index, source] of natives.entries()) {
        const bytes = nativeBytes[index % nativeBytes.length]!;
        await mkdir(dirname(join(root, source.path)), { recursive: true });
        await writeFile(join(root, source.path), bytes);
      }
      const rawFetch = globalThis.fetch;
      let activePuts = 0, maxPuts = 0, putCalls = 0;
      let nativeBusy = 2, nativeFault: "" | "verify" | "put" | "auth" = "";
      const nativeIds = new Set(natives.map(source => source.mediaId));
      const nativeRequests: { body: string; busy: boolean }[] = [];
      workerHttp(async (input, init) => {
        const isPut = init?.method === "PUT" && originalMediaRequestKind(String(input)) === "put";
        if (isPut) {
          putCalls++;
          activePuts++;
          maxPuts = Math.max(maxPuts, activePuts);
        }
        try {
          const native = Array.from(nativeIds).some(id => String(input).includes("/original-media/" + id));
          if (native && init?.method === "POST" && String(input).endsWith("/upload/verify")) {
            nativeRequests.push({ body: String(init.body), busy: nativeBusy > 0 });
            if (nativeBusy > 0) {
              nativeBusy--;
              const body = JSON.stringify({ code: "sync_capacity_busy", retryAfterMs: 1000 });
              return new Response(body, { status: 503, headers: { "content-type": "application/json",
                "content-length": String(Buffer.byteLength(body)), "retry-after": "1" } });
            }
            if (nativeFault === "verify" || nativeFault === "auth")
              return new Response("private failure must never be logged", { status: nativeFault === "auth" ? 403 : 503 });
          }
          if (native && isPut && nativeFault === "put")
            return new Response("private uncertain upload", { status: 503 });
          return await rawFetch(input, init);
        } finally {
          if (isPut) activePuts--;
        }
      });
      probe.reset();
      const prepared = await prepareWorkerRetirementDualMedia(x.db, f.executionId, {
        rows: selected.map(source => ({
          id: source.mediaId,
          result_id: source.remoteResultId,
          result_attempt_id: source.remoteAttemptId,
          storage_key: source.path,
          mime_type: source.mimeType,
          sha256: source.sha256,
          byte_size: source.byteSize,
        })),
        files: [
          ...selected.map(source => ({
            path: source.path.slice(`jobs/${f.executionId}/`.length),
            sha256: source.sha256,
            byteSize: source.byteSize,
          })),
          ...nativeFiles,
        ],
        points: selected.map(source => ({
          attemptId: source.remoteAttemptId,
          resultId: source.remoteResultId,
          pointSignature: source.pointSignature,
        })),
        aggregate,
        transfer: { mediaRoot: root },
        signal: AbortSignal.timeout(120_000),
      });
      await probe.idle();
      expect(putCalls).toBe(64);
      expect(maxPuts).toBe(1);
      expect(probe.started.filter(request => request.kind === "lookup")).toHaveLength(32);
      expect(probe.started.filter(request => request.kind === "verify")).toHaveLength(128);
      expect(prepared.originalMedia).toHaveLength(64);
      expect(prepared.selectedMedia).toHaveLength(64);
      expect(new Set(prepared.originalMedia.map(proof => proof.receipt.source.mediaId)).size).toBe(64);
      expect(new Set(prepared.selectedMedia.map(proof => proof.receipt.source.mediaId)).size).toBe(64);
      for (const rejected of nativeRequests.filter(request => request.busy))
        expect(nativeRequests.filter(request => request.body === rejected.body)).toHaveLength(2);
      const binding = { aggregate, representativeMediaId: selected[0]!.mediaId,
        file: nativeFiles[0]!, source: natives[0]! };
      const prior = prepared.originalMedia.find(proof => proof.receipt.source.mediaId === binding.source.mediaId)!.receipt;
      const owners = observeWorkerOwnerLoads(x.db);
      try {
        const reads = x.cloud.state.reads;
        await verifyNativeOriginalMediaCustody(x.db,binding,prior,AbortSignal.timeout(30_000));
        expect(owners.count).toBe(2);
        expect(x.cloud.state.reads-reads).toBe(1);
      } finally { owners.restore(); }
      for (const fault of ["verify", "auth"] as const) {
        nativeFault = fault;
        const before = nativeRequests.length;
        const error = await verifyNativeOriginalMediaCustody(x.db, binding, prior, AbortSignal.timeout(30_000)).catch(error => error);
        expect(error).toBeInstanceOf(Error);
        expect(workerRetirementDiagnostic(error)).toMatchObject({ phase: "fresh-verification",
          code: fault === "auth" ? "authentication" : "http-503", httpStatus: fault === "auth" ? 403 : 503,
          admissionReplays: 0, admissionWaitMs: 0 });
        const logged = workerRetirementFailureFields(error);
        expect(logged).toMatchObject({ reason: "custody check failed", failure: "verification",
          diagnostic: { phase: "fresh-verification", httpStatus: fault === "auth" ? 403 : 503 } });
        expect(JSON.stringify(logged)).not.toContain("private");
        expect(JSON.stringify(logged)).not.toContain(binding.source.path);
        expect(nativeRequests).toHaveLength(before + 1);
        expect(putCalls).toBe(64);
      }
      nativeFault = "put";
      const cloudUploads = x.cloud.state.uploads;
      const uploadError = await putNativeOriginalMediaCustody(x.db, root, binding).catch(error => error);
      expect(uploadError).toBeInstanceOf(Error);
      expect(workerRetirementDiagnostic(uploadError)).toMatchObject({ phase: "upload", code: "http-503", httpStatus: 503 });
      expect(putCalls).toBe(65); // One failed PUT, never replayed.
      expect(x.cloud.state.uploads).toBe(cloudUploads);
      nativeFault = "";
      const privateError = Object.assign(Error("private harmless looking secret"), {
        cause: Object.assign(Error("private query"), { code: "55P03", sql: "never-log-sql" }),
        headers: { authorization: "never-log-credential" }, path: root,
      });
      const databaseError = await inRetirementPhase("fresh-verification", () => Promise.reject(privateError)).catch(error => error);
      expect(databaseError).toBe(privateError);
      expect(workerRetirementFailureFields(databaseError)).toEqual({ reason: "custody check failed", failure: "verification",
        database: "55P03", diagnostic: { version: 1, phase: "fresh-verification", code: "database", database: "55P03" } });
      expect(workerRetirementDiagnostic(retirementFailure("source", "source-changed", "private"))).toEqual({
        version: 1, phase: "source", code: "source-changed" });
    } finally {
      vi.unstubAllGlobals();
      await x.app.close();
      await rm(root, { recursive: true, force: true });
    }
  }, { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 });
}, 180_000);

it("overlaps two small original readbacks in deterministic waves while keeping signed proof and sync fairness", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const probe = mediaProbe(true);
      const x = await fixture(f, true, probe.setup);
      const root = await mkdtemp(join(tmpdir(), "original-media-overlap-"));
      const sources = x.sources.map((s) => ({
        ...s,
        path: s.path.replace(
          /\/evidence\/scaled_media\/default_v1_zoom2\/v16\//,
          "/images/",
        ),
      }));
      const release = deferred(),
        overlapping = deferred();
      let pending:
        | ReturnType<typeof prepareWorkerRetirementOriginalMedia>
        | undefined;
      try {
        await configureWorker(x, sources);
        for (const [index, source] of sources.entries()) {
          await mkdir(dirname(join(root, source.path)), { recursive: true });
          await writeFile(join(root, source.path), x.originals.bytes[index]!);
        }
        const nativeFetch = workerHttp();
        const inventory = retirementInventory(sources);
        const run = (signal = AbortSignal.timeout(30_000)) =>
          prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
            ...inventory,
            transfer: { mediaRoot: root },
            signal,
          });
        const prepared = await run();
        expect(x.cloud.state.uploads).toBe(8);
        expect(prepared.map((p) => p.receipt.source)).toEqual(sources);
        probe.reset();
        let hold = false,
          fault = "",
          premature = false;
        const receiptDone = new Set<string>();
        probe.state.respond = async (req, reply, payload) => {
          const kind = originalMediaRequestKind(req.url),
            receipt = kind === "receipt",
            verify = kind === "verify";
          if (verify && receiptDone.size !== sources.length) premature = true;
          if (
            hold &&
            receipt &&
            probe.started.filter((r) => r.kind === "receipt").length === 2
          )
            overlapping.resolve();
          const id = /\/original-media\/([^/]+)/.exec(req.url)![1]!;
          const index = sources.findIndex((s) => s.mediaId === id);
          if (hold && receipt && index < 2) await release.promise;
          // The slow first member keeps its wave occupied after the second ends.
          const stop = new AbortController();
          const close = () => stop.abort();
          reply.raw.once("close", close);
          try {
            await delay(index % 2 ? 80 : 120, undefined, {
              signal: stop.signal,
            });
          } catch (error) {
            if (!stop.signal.aborted) throw error;
          } finally {
            reply.raw.off("close", close);
          }
          if (receipt) receiptDone.add(id);
          if (id !== sources[1]!.mediaId) return payload;
          if (fault === "busy" && receipt) {
            reply.code(503);
            return "{}";
          }
          if (fault === "oversize" && receipt) return " ".repeat(16 * 1024 + 1);
          const value = JSON.parse(payload);
          if (fault === "identity" && receipt)
            value.source.assignmentSignature = "f".repeat(64);
          if (fault === "challenge" && verify) value.challengeId = randomUUID();
          if (fault === "generation" && verify)
            value.object.generation = "9007199254740993124";
          if (fault === "stale" && verify)
            value.object.verifiedAt = new Date(0).toISOString();
          return JSON.stringify(value);
        };
        // Same production clients and delayed loopback endpoints, first serial,
        // then through the helper; include its full source-inventory validation.
        const serialStart = performance.now();
        const serialReceipts: OriginalMediaCustodyReceipt[] = [];
        for (const source of sources)
          serialReceipts.push(
            await readWorkerOriginalMediaCustody(x.db, source),
          );
        for (const receipt of serialReceipts)
          await verifyWorkerOriginalMediaCustody(x.db, receipt);
        const serialMs = performance.now() - serialStart;
        await probe.idle();
        probe.reset();
        receiptDone.clear();
        hold = true;
        const parallelStart = performance.now();
        pending = run();
        await Promise.race([
          overlapping.promise,
          pending.then(() => {
            throw Error("No HTTP overlap");
          }),
        ]);
        expect(probe.active.size).toBe(2);
        const traffic = await Promise.all([
          nativeFetch(x.base + "/api/sync/v1/status"),
          nativeFetch(
            x.base +
              `/api/sync/v1/progressive-executions/${f.executionId}/reports`,
            { method: "POST" },
          ),
        ]);
        for (const response of traffic) {
          expect(response.status).toBe(200);
          await response.json();
        }
        expect(probe.started).toHaveLength(2);
        release.resolve();
        const result = await pending;
        const parallelMs = performance.now() - parallelStart;
        await probe.idle();
        hold = false;
        expect(probe.state.peak).toBe(2);
        expect(premature).toBe(false);
        expect(result.map((p) => p.receipt.source)).toEqual(sources);
        expect(result.map((p) => p.readback.sourceSha256)).toEqual(
          prepared.map((p) => p.receipt.sourceSha256),
        );
        expect(new Set(result.map((p) => p.challengeId)).size).toBe(8);
        expect(
          result.every(
            (p) =>
              p.challengeId === p.readback.challengeId &&
              p.readback.object.generation === x.cloud.generation,
          ),
        ).toBe(true);
        expect(
          probe.finished
            .filter((r) => r.kind === "verify")
            .slice(0, 2)
            .map((r) => r.mediaId),
        ).toEqual([sources[1]!.mediaId, sources[0]!.mediaId]);
        expect(parallelMs).toBeLessThan(serialMs * 0.85);
        console.info("original-media delayed HTTP throughput", {
          serialMs: Math.round(serialMs),
          parallelMs: Math.round(parallelMs),
          peakRequests: probe.state.peak,
        });
        expect(x.cloud.state.uploads).toBe(8);
        // Admission refusal, bounded body parsing, source identity, generation,
        // freshness and challenge failures must cancel/drain the current wave.
        for (const [mode, message, kind] of [
          ["busy", /503/, "receipt"],
          ["oversize", /byte limit/, "receipt"],
          ["identity", /exact source/, "receipt"],
          ["challenge", /challenge/, "verify"],
          ["generation", /generation/, "verify"],
          ["stale", /fresh readback/, "verify"],
        ] as const) {
          fault = mode;
          probe.reset();
          receiptDone.clear();
          await expect(run()).rejects.toThrow(message);
          await probe.idle();
          expect(probe.started.filter((r) => r.kind === kind)).toHaveLength(2);
          expect(probe.started.some((r) => r.kind === "put")).toBe(false);
          if (kind === "receipt")
            expect(probe.started.some((r) => r.kind === "verify")).toBe(false);
          expect(probe.active.size).toBe(0);
          expect(probe.state.peak).toBeLessThanOrEqual(2);
        }
        fault = "";
        probe.reset();
        await expect(
          run(AbortSignal.abort(Error("already stopped"))),
        ).rejects.toThrow("already stopped");
        expect(probe.started).toHaveLength(0);
        const pinned = prepared.map((p) => structuredClone(p.receipt));
        pinned[1]!.object.generation = "9007199254740993124";
        probe.reset();
        await expect(
          prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
            rows: inventory.rows,
            prior: pinned,
            signal: AbortSignal.timeout(30_000),
          }),
        ).rejects.toThrow(/409/);
        expect(probe.started.filter((r) => r.kind === "verify")).toHaveLength(2);
      } finally {
        release.resolve();
        await pending?.catch(() => {});
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("advances closed-job frame custody past the 512-file window from immutable hub receipts", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f, true);
      const root = await mkdtemp(join(tmpdir(), "frame-image-window-test-"));
      const frameCount = 513;
      const frameRows: { id: string; path: string; bytes: Buffer }[] = [];
      try {
        await configureWorker(x, x.sources);
        const [attempt] = await x.db.execute(
          sql`SELECT result_id,airfoil_id FROM result_attempts WHERE id=${f.attemptId}::uuid`,
        );
        const point = x.sources[0]!;
        const manifestBytes = Buffer.from("immutable frame manifest");
        const manifestPath = `jobs/${f.executionId}/cases/archive-case/evidence/evidence_manifest.json`;
        await x.db.execute(sql`INSERT INTO solver_evidence_artifacts
          (id,result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,method_key,aoa_deg,kind,field,role,storage_key,mime_type,sha256,byte_size,metadata)
          VALUES(${randomUUID()}::uuid,${attempt!.result_id}::uuid,${f.attemptId}::uuid,${attempt!.airfoil_id}::uuid,${f.executionId}::uuid,${f.executionId},'archive-case','openfoam.urans',0,'manifest',NULL,NULL,${manifestPath},'application/json',${sha(manifestBytes)},${manifestBytes.length},'{}'::jsonb)`);
        for (let frameIndex = 0; frameIndex < frameCount; frameIndex++) {
          const id = randomUUID();
          const bytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, frameIndex >> 8, frameIndex & 0xff]);
          const path = `jobs/${f.executionId}/cases/archive-case/frames/pressure/f${String(frameIndex).padStart(4, "0")}.png`;
          await x.db.execute(sql`INSERT INTO solver_evidence_artifacts
            (id,result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,method_key,aoa_deg,kind,field,role,storage_key,mime_type,sha256,byte_size,metadata)
            VALUES(${id}::uuid,${attempt!.result_id}::uuid,${f.attemptId}::uuid,${attempt!.airfoil_id}::uuid,${f.executionId}::uuid,${f.executionId},'archive-case','openfoam.urans',0,'frame_image','pressure','frame_image',${path},'image/png',${sha(bytes)},${bytes.length},${JSON.stringify({ frameIndex })}::jsonb)`);
          frameRows.push({ id, path, bytes });
        }
        await mkdir(join(root, `jobs/${f.executionId}/cases/archive-case/frames/pressure`), { recursive: true });
        for (const row of frameRows) await writeFile(join(root, row.path), row.bytes);
        const points = [{
          attemptId: point.remoteAttemptId,
          resultId: point.remoteResultId,
          pointSignature: point.pointSignature,
        }];
        const nativeFetch = globalThis.fetch;
        let puts = 0;
        let activePuts = 0;
        let maxActivePuts = 0;
        workerHttp(async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
          if (init?.method !== "PUT") return nativeFetch(input, init);
          puts++;
          activePuts++;
          maxActivePuts = Math.max(maxActivePuts, activePuts);
          try {
            return await nativeFetch(input, init);
          } finally {
            activePuts--;
          }
        });
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
        const frameRoundTimeout = 300_000;
        const partialStarted = performance.now();
        await expect(
          prepareClosedFrameImageCustody(
            x.db,
            f.executionId,
            root,
            points,
            AbortSignal.timeout(frameRoundTimeout),
          ),
        ).rejects.toThrow(/transfer budget/);
        console.info("frame-image custody partial round", {
          elapsedMs: Math.round(performance.now() - partialStarted),
          puts,
        });
        expect(puts).toBe(512);
        expect(maxActivePuts).toBe(1);
        const [partial] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM registered_worker_frame_images WHERE execution_id=${f.executionId}::uuid`,
        );
        expect(partial!.n).toBe(512);
        await expect(readFile(join(root, frameRows[0]!.path))).resolves.toEqual(frameRows[0]!.bytes);
        await expect(readFile(join(root, frameRows.at(-1)!.path))).resolves.toEqual(frameRows.at(-1)!.bytes);

        const completeStarted = performance.now();
        const prepared = await prepareClosedFrameImageCustody(
          x.db,
          f.executionId,
          root,
          points,
          AbortSignal.timeout(frameRoundTimeout),
        );
        console.info("frame-image custody complete round", {
          elapsedMs: Math.round(performance.now() - completeStarted),
          puts,
        });
        expect(prepared).toHaveLength(frameCount);
        expect(puts).toBe(frameCount);
        expect(maxActivePuts).toBe(1);
        const [complete] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM registered_worker_frame_images WHERE execution_id=${f.executionId}::uuid`,
        );
        expect(complete!.n).toBe(frameCount);
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 900_000);

it("keeps videos, large images and PUTs exclusive, drains aborts and does not refill a blocked response body", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const probe = mediaProbe(true);
      const x = await fixture(f, true, probe.setup);
      const root = await mkdtemp(join(tmpdir(), "original-media-exclusive-"));
      const putReady = deferred(),
        putRelease = deferred();
      let pending:
        | ReturnType<typeof prepareWorkerRetirementOriginalMedia>
        | undefined;
      try {
        const largePath = join(root, "large.png"),
          videoPath = join(root, "small.mp4");
        execFileSync(
          "ffmpeg",
          [
            "-nostdin",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=1280x1280:rate=1,format=rgb24",
            "-frames:v",
            "1",
            "-threads",
            "1",
            "-compression_level",
            "0",
            largePath,
          ],
          { stdio: "pipe" },
        );
        execFileSync(
          "ffmpeg",
          [
            "-nostdin",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=16x16:rate=1",
            "-frames:v",
            "1",
            "-c:v",
            "mpeg4",
            videoPath,
          ],
          { stdio: "pipe" },
        );
        const bytes = [...x.originals.bytes];
        bytes[2] = await readFile(largePath);
        bytes[5] = await readFile(videoPath);
        expect(bytes[2]!.length).toBeGreaterThan(4 * 1024 ** 2);
        const sources = x.sources.map((s, index) => ({
          ...s,
          path: s.path
            .replace(
              /\/evidence\/scaled_media\/default_v1_zoom2\/v16\//,
              "/images/",
            )
            .replace(/\.png$/, index === 5 ? ".mp4" : ".png"),
          mimeType: index === 5 ? "video/mp4" : "image/png",
          sha256: sha(bytes[index]!),
          byteSize: bytes[index]!.length,
        }));
        await configureWorker(x, sources);
        for (const [index, source] of sources.entries()) {
          await mkdir(dirname(join(root, source.path)), { recursive: true });
          await writeFile(join(root, source.path), bytes[index]!);
        }
        workerHttp();
        const inventory = retirementInventory(sources);
        const run = (signal = AbortSignal.timeout(30_000)) =>
          prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
            ...inventory,
            transfer: { mediaRoot: root },
            signal,
          });
        let held = false;
        probe.state.respond = async (req, _reply, payload) => {
          if (req.method === "PUT" && !held) {
            held = true;
            putReady.resolve();
            await putRelease.promise;
          }
          return payload;
        };
        const abort = new AbortController();
        let settled = false;
        pending = run(abort.signal);
        void pending.then(
          () => {
            settled = true;
          },
          () => {
            settled = true;
          },
        );
        await Promise.race([
          putReady.promise,
          pending.then(() => {
            throw Error("No PUT");
          }),
        ]);
        abort.abort(Error("stop during PUT"));
        await delay(20);
        expect(settled).toBe(false);
        expect(probe.started.filter((r) => r.kind === "put")).toHaveLength(1);
        putRelease.resolve();
        await expect(pending).rejects.toThrow("stop during PUT");
        await probe.idle();
        expect(x.cloud.state.uploads).toBe(1);
        expect(probe.started.some((r) => r.kind === "verify")).toBe(false);
        probe.reset();
        probe.state.respond = async (_req, _reply, payload) => {
          await delay(25);
          return payload;
        };
        const result = await run();
        await probe.idle();
        expect(result.map((r) => r.receipt.source)).toEqual(sources);
        expect(x.cloud.state.uploads).toBe(8);
        expect(probe.state.peak).toBe(2);
        const exclusive = new Set([sources[2]!.mediaId, sources[5]!.mediaId]);
        for (const request of probe.started) {
          if (
            request.kind === "put" ||
            request.peers.some((id) => exclusive.has(id))
          )
            expect(request.peers).toHaveLength(1);
        }
        for (const kind of ["receipt", "verify"] as const)
          expect(
            probe.started.filter((r) => r.kind === kind).map((r) => r.mediaId),
          ).toEqual(sources.map((s) => s.mediaId));
        expect(x.cloud.pins.every((g) => g === x.cloud.generation)).toBe(true);
        // An incomplete JSON response keeps the wave occupied, even after its
        // peer finishes. Abort must close/drain it before returning to the owner.
        for (const kind of ["receipt", "verify"] as const) {
          const bodyReady = deferred(),
            bodyRelease = deferred(),
            bodyClosed = deferred(),
            peerFinished = deferred();
          probe.reset();
          probe.state.respond = async (req, reply, payload) => {
            const requestKind = originalMediaRequestKind(req.url);
            if (requestKind === kind && req.url.includes(sources[1]!.mediaId))
              reply.raw.once("finish", peerFinished.resolve);
            if (requestKind !== kind || !req.url.includes(sources[0]!.mediaId))
              return payload;
            reply.removeHeader("content-length");
            return Readable.from(
              (async function* () {
                const close = () => bodyClosed.resolve();
                reply.raw.once("close", close);
                try {
                  yield payload.slice(0, 10);
                  bodyReady.resolve();
                  await Promise.race([bodyRelease.promise, bodyClosed.promise]);
                  yield payload.slice(10);
                } finally {
                  reply.raw.off("close", close);
                  bodyClosed.resolve();
                }
              })(),
            );
          };
          const controller = new AbortController();
          pending = run(controller.signal);
          try {
            await Promise.race([
              bodyReady.promise,
              pending.then(() => {
                throw Error("No blocked body");
              }),
            ]);
            await Promise.race([
              peerFinished.promise,
              pending.then(() => {
                throw Error("No completed peer");
              }),
            ]);
            expect(probe.started.filter((r) => r.kind === kind)).toHaveLength(
              2,
            );
            expect(probe.active.size).toBe(1);
            controller.abort(Error(`stop ${kind} body`));
            await expect(pending).rejects.toThrow(`stop ${kind} body`);
            await bodyClosed.promise;
            await probe.idle();
            expect(probe.active.size).toBe(0);
            expect(probe.started.filter((r) => r.kind === kind)).toHaveLength(
              2,
            );
            expect(probe.started.some((r) => r.kind === "put")).toBe(false);
            if (kind === "receipt")
              expect(probe.started.some((r) => r.kind === "verify")).toBe(
                false,
              );
          } finally {
            controller.abort();
            bodyRelease.resolve();
            await pending.catch(() => {});
          }
        }
        // Every original and every row still exists; this helper grants no local
        // destructive authority, including after partially prepared/aborted work.
        for (const [index, source] of sources.entries())
          expect(await readFile(join(root, source.path))).toEqual(bytes[index]);
        const [count] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM result_media WHERE result_attempt_id=${sources[0]!.remoteAttemptId}::uuid`,
        );
        expect(count!.n).toBe(8);
      } finally {
        putRelease.resolve();
        await pending?.catch(() => {});
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("reserves the byte budget before dispatch and stops after a failed PUT without challenges", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const probe = mediaProbe(true);
      const x = await fixture(f, true, probe.setup);
      const root = await mkdtemp(join(tmpdir(), "original-media-byte-budget-"));
      try {
        const sources = x.sources.slice(0, 2).map((s, index) => ({
          ...s,
          path: s.path.replace(
            /\/evidence\/scaled_media\/default_v1_zoom2\/v16\//,
            "/images/",
          ),
          byteSize: index === 1 ? 1024 ** 3 : s.byteSize,
        }));
        await configureWorker(x, sources);
        const path = join(root, sources[0]!.path);
        await mkdir(dirname(path), { recursive: true });
        await writeFile(path, x.originals.bytes[0]!);
        workerHttp();
        const inventory = retirementInventory(sources);
        const run = () =>
          prepareWorkerRetirementOriginalMedia(x.db, f.executionId, {
            ...inventory,
            transfer: { mediaRoot: root },
            signal: AbortSignal.timeout(30_000),
          });
        probe.state.refusePuts = true;
        await expect(run()).rejects.toThrow(/503/);
        await probe.idle();
        expect(probe.started.filter((r) => r.kind === "put")).toHaveLength(1);
        expect(probe.started.some((r) => r.kind === "verify")).toBe(false);
        expect(x.cloud.state.uploads).toBe(0);
        // Refuse the failed PUT before effects, then use the real endpoint.
        // No GiB file is needed: its transfer budget must refuse before open.
        probe.state.refusePuts = false;
        probe.reset();
        await expect(run()).rejects.toThrow(/transfer budget/);
        await probe.idle();
        expect(
          probe.started.filter((r) => r.kind === "put").map((r) => r.mediaId),
        ).toEqual([sources[0]!.mediaId]);
        expect(probe.started.some((r) => r.kind === "verify")).toBe(false);
        expect(x.cloud.state.uploads).toBe(1);
        expect(x.cloud.objects.size).toBe(1);
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("coalesces one immutable report proof for eight originals, strictly replays, freshly verifies and restores without worker files", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f);
      const root = await mkdtemp(join(tmpdir(), "original-media-worker-test-"));
      try {
        const archive = await archivedCustodyReport(f);
        const validations = vi.spyOn(
          remoteReport,
          "validateStoredProgressiveReport",
        );
        const gate = deferred();
        archive.state.gate = gate.promise;
        const preparing = Promise.all(
          x.sources.map((s) =>
            prepareOriginalMediaCustody(
              x.db,
              {
                id: s.solverId,
                instanceId: x.instance,
                authTokenHash: sha(x.token),
              },
              s,
            ),
          ),
        );
        await archive.entered.promise;
        gate.resolve();
        const prepared = await preparing;
        expect(archive.read).toHaveBeenCalledTimes(1);
        expect(validations).toHaveBeenCalledTimes(1);
        for (const p of prepared) {
          expect(p.proof).toBe(prepared[0]!.proof);
          expect(Object.isFrozen(p.proof)).toBe(true);
          expect(Object.isFrozen(p.proof.report)).toBe(true);
          expect(Object.isFrozen(p.proof.storage.member!.identity)).toBe(true);
          expect(Object.keys(p.proof)).toEqual([
            "report",
            "signature",
            "storage",
          ]);
          expect(Object.keys(p.proof.report)).toEqual([
            "executionId",
            "sequence",
          ]);
          expect(Buffer.byteLength(JSON.stringify(p.proof))).toBeLessThan(8192);
        }
        const before = await archiveSnapshot(f);
        const publicBefore = [
          ...(await x.db
            .execute(sql`SELECT to_jsonb(m)::text AS row FROM result_media m
          WHERE m.result_attempt_id=${f.attemptId}::uuid ORDER BY m.id`)),
        ];
        const receipts: OriginalMediaCustodyReceipt[] = [];
        for (const [index, source] of x.sources.entries()) {
          const path = join(root, source.path);
          await mkdir(dirname(path), { recursive: true });
          await writeFile(path, x.originals.bytes[index]);
          const response = await fetch(x.url(source), {
            method: "PUT",
            headers: {
              ...x.headers,
              "content-type": "application/octet-stream",
              "content-length": String(source.byteSize),
              [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
            },
            body: createReadStream(path) as unknown as BodyInit,
            duplex: "half",
          } as RequestInit & { duplex: "half" });
          expect(
            await response.clone().text(),
            `original field ${index}`,
          ).not.toContain('"error"');
          expect(response.status).toBe(200);
          const receipt =
            (await response.json()) as OriginalMediaCustodyReceipt;
          expect(receipt.source).toEqual(source);
          expect(receipt.object.generation).toBe(x.cloud.generation);
          receipts.push(receipt);
          const acknowledged = await x.uploadReceipt(source);
          expect(acknowledged.status).toBe(200);
          expect((await acknowledged.json()).sourceSha256).toBe(
            receipt.sourceSha256,
          );
          const challengeId = randomUUID();
          const readback = await x.uploadVerify(receipt, { challengeId });
          expect(readback.status).toBe(200);
          expect((await readback.json()).challengeId).toBe(challengeId);
        }
        expect(archive.read).toHaveBeenCalledTimes(1);
        expect(validations).toHaveBeenCalledTimes(1);
        expect(x.cloud.state.reads).toBe(16); // PUT readback + fresh challenge for each original.
        expect(x.cloud.objects.size).toBe(8);
        await rm(root, { recursive: true, force: true });
        const first = receipts[0]!;
        const replay = await x.put(first.source, x.originals.bytes[0]);
        expect(replay.status).toBe(200);
        expect(
          ((await replay.json()) as OriginalMediaCustodyReceipt).object
            .generation,
        ).toBe(first.object.generation);
        expect(x.cloud.state.uploads).toBe(8);
        const reads = x.cloud.state.reads;
        const challengeId = randomUUID();
        const fresh = await x.verify(first, { challengeId });
        expect(fresh.status).toBe(200);
        expect(await fresh.json()).toMatchObject({
          challengeId,
          sourceSha256: first.sourceSha256,
          object: { generation: first.object.generation },
        });
        expect(x.cloud.state.reads).toBe(reads + 1);
        const restore = await fetch(x.url(first.source), {
          headers: x.headers,
        });
        expect(restore.status).toBe(200);
        expect(Buffer.from(await restore.arrayBuffer())).toEqual(
          x.originals.bytes[0],
        );
        expect(restore.headers.get("x-gcs-generation")).toBe(
          first.object.generation,
        );
        for (const patch of [
          { remoteAttemptId: randomUUID() },
          { remoteResultId: randomUUID() },
          { pointSignature: "f".repeat(64) },
          { reportSignature: "f".repeat(64) },
          { path: first.source.path + ".other" },
          { sha256: "f".repeat(64) },
          { mimeType: "image/jpeg" },
        ]) {
          const changed = await x.put(
            { ...first.source, ...patch },
            x.originals.bytes[0],
          );
          expect(changed.status).toBe(409);
          await changed.body?.cancel();
        }
        const foreign = await x.put(
          { ...first.source, sourceInstanceId: randomUUID() },
          x.originals.bytes[0],
        );
        expect(foreign.status).toBe(409);
        await foreign.body?.cancel();
        const unauthenticated = await x.put(
          first.source,
          x.originals.bytes[0],
          { "x-xfoilfoam-solver-token": "wrong-disposable-worker" },
        );
        expect(unauthenticated.status).toBe(401);
        await unauthenticated.body?.cancel();
        const bearerOnly = await fetch(x.url(first.source) + "/receipt", {
          headers: { authorization: `Bearer ${x.token}` },
          redirect: "error",
        });
        expect(bearerOnly.status).toBe(401);
        await bearerOnly.body?.cancel();
        x.state.push = false;
        const denied = await x.put(first.source, x.originals.bytes[0]);
        expect(denied.status).toBe(403);
        await denied.body?.cancel();
        x.state.push = true;
        const stale = await x.verify(first, {
          generation: "9007199254740993124",
        });
        expect(stale.status).toBe(409);
        await stale.body?.cancel();
        expect(await archiveSnapshot(f)).toEqual(before);
        expect([
          ...(await x.db
            .execute(sql`SELECT to_jsonb(m)::text AS row FROM result_media m
          WHERE m.result_attempt_id=${f.attemptId}::uuid ORDER BY m.id`)),
        ]).toEqual(publicBefore);
        const [count] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM registered_worker_original_media WHERE execution_id=${f.executionId}::uuid`,
        );
        expect(count!.n).toBe(8);
        expect(x.cloud.pins.every((g) => g === x.cloud.generation)).toBe(true);
        expect(archive.read).toHaveBeenCalledTimes(1);
        expect(validations).toHaveBeenCalledTimes(1);
      } finally {
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("expires proof, evicts failed preparations and refuses changed report storage and point sources", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f);
      try {
        const archive = await archivedCustodyReport(f);
        const source = x.sources[0]!;
        const uploaded = await x.put(source, x.originals.bytes[0]);
        expect(uploaded.status).toBe(200);
        await uploaded.body?.cancel();
        expect(archive.read).toHaveBeenCalledTimes(1);
        const check = async (status: number) => {
          const response = await x.uploadReceipt(source);
          expect(response.status).toBe(status);
          await response.body?.cancel();
        };
        await check(200);
        expect(archive.read).toHaveBeenCalledTimes(1);
        const now = performance.now.bind(performance);
        let offset = 120_001;
        vi.spyOn(performance, "now").mockImplementation(() => now() + offset);
        archive.state.fail = true;
        await check(503);
        expect(archive.read).toHaveBeenCalledTimes(2);
        archive.state.fail = false;
        await check(200);
        expect(archive.read).toHaveBeenCalledTimes(3);
        // Replacing even an identical header changes its physical row identity.
        await x.db
          .execute(sql`UPDATE progressive_remote_reports SET report=report
        WHERE sim_job_id=${source.executionId}::uuid AND sequence=${source.sequence}`);
        await check(409);
        expect(archive.read).toHaveBeenCalledTimes(3);
        await check(200);
        expect(archive.read).toHaveBeenCalledTimes(4);
        // A warm proof cannot replace the exact live point-source lookup.
        await x.db.execute(sql`DELETE FROM progressive_remote_report_sources
        WHERE sim_job_id=${source.executionId}::uuid AND sequence=${source.sequence}
          AND point_content_signature=${source.pointSignature}`);
        await x.db.execute(sql`INSERT INTO progressive_remote_report_sources
        (sim_job_id,sequence,point_content_signature,aoa_deg,case_slug)
        VALUES(${source.executionId}::uuid,${source.sequence},${source.pointSignature},${source.aoaDeg},'different-case')`);
        await check(409);
        expect(archive.read).toHaveBeenCalledTimes(4);
        await x.db.execute(sql`DELETE FROM progressive_remote_report_sources
        WHERE sim_job_id=${source.executionId}::uuid AND sequence=${source.sequence}
          AND point_content_signature=${source.pointSignature}`);
        await x.db.execute(sql`INSERT INTO progressive_remote_report_sources
        (sim_job_id,sequence,point_content_signature,aoa_deg,case_slug)
        VALUES(${source.executionId}::uuid,${source.sequence},${source.pointSignature},${source.aoaDeg},${source.caseSlug})`);
        await check(200);
        expect(archive.read).toHaveBeenCalledTimes(5);
        // Reuse is also scoped to this DB handle; a separate transaction prepares
        // its own proof, without storing authorization or decoded report bodies.
        await x.db.transaction(async (tx) => {
          await prepareOriginalMediaCustody(
            tx as unknown as DB,
            {
              id: source.solverId,
              instanceId: x.instance,
              authTokenHash: sha(x.token),
            },
            source,
          );
        });
        expect(archive.read).toHaveBeenCalledTimes(6);
        offset += 120_001;
        await check(200);
        expect(archive.read).toHaveBeenCalledTimes(7);
      } finally {
        await x.app.close();
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("lazily reuses the default original media store per route registration", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const previousBucket = env.evidenceBucket;
      const x = await fixture(f, false, undefined, true);
      const source = x.sources[0]!;
      const instances = new Set<ResultMediaObjectStore>();
      const verifiedAt = new Date("2026-12-19T13:00:00.000Z");
      const object: StoredResultMediaObject = {
        backend: "gcs",
        bucket: "isolated-original-media",
        objectKey: `worker-original-media/v1/sha256/${source.sha256.slice(0, 2)}/${source.sha256}`,
        generation: "9007199254740993123",
        mimeType: source.mimeType,
        sha256: source.sha256,
        byteSize: source.byteSize,
        crc32c: "AAAAAA==",
        verifiedAt,
      };
      const put = vi
        .spyOn(ResultMediaObjectStore.prototype, "putFile")
        .mockImplementation(function (this: ResultMediaObjectStore, input) {
          instances.add(this);
          expect(this.bucketName).toBe("isolated-original-media");
          expect(this.objectKey(input.sha256)).toBe(object.objectKey);
          expect(input.private).toBe(true);
          expect(input.signal).toBeInstanceOf(AbortSignal);
          return Promise.resolve(object);
        });
      const verify = vi
        .spyOn(ResultMediaObjectStore.prototype, "verifyObject")
        .mockImplementation(function (
          this: ResultMediaObjectStore,
          identity,
          _outputPath,
          signal,
        ) {
          instances.add(this);
          expect(this.bucketName).toBe("isolated-original-media");
          expect(this.objectKey(identity.sha256)).toBe(object.objectKey);
          expect(signal).toBeInstanceOf(AbortSignal);
          return Promise.resolve({ ...identity, verifiedAt });
        });
      try {
        env.evidenceBucket = null;
        const missing = await x.put(source, x.originals.bytes[0]!);
        expect(missing.status).toBe(503);
        await missing.body?.cancel();
        expect(put).not.toHaveBeenCalled();

        env.evidenceBucket = "isolated-original-media";
        const uploaded = await x.put(source, x.originals.bytes[0]!);
        expect(uploaded.status).toBe(200);
        const receipt = (await uploaded.json()) as OriginalMediaCustodyReceipt;
        const verified = await x.verify(receipt);
        expect(verified.status).toBe(200);
        await verified.body?.cancel();
        expect(put).toHaveBeenCalledTimes(1);
        expect(verify).toHaveBeenCalledTimes(1);
        expect(instances).toHaveLength(1);
      } finally {
        env.evidenceBucket = previousBucket;
        await x.app.close();
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
});

it("uploads and freshly verifies through the real worker client using only its existing sync authority", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f, true),
        source = x.sources[0]!;
      const root = await mkdtemp(join(tmpdir(), "original-media-client-test-"));
      try {
        await configureWorker(x, [source]);
        const archive = await archivedCustodyReport(f);
        const now = performance.now.bind(performance);
        let clockOffset = 0;
        vi.spyOn(performance, "now").mockImplementation(
          () => now() + clockOffset,
        );
        // Production HZ exposes the existing authenticated evidence push lane
        // to the registered worker, while fetch permission remains disabled.
        x.state.fetch = false;
        const path = join(root, source.path);
        await mkdir(dirname(path), { recursive: true });
        await writeFile(path, x.originals.bytes[0]);
        // The fixture hosts both schemas in one rollback transaction. Keep the
        // actual HTTP transport, switching only the two simulated process roles.
        const nativeFetch = globalThis.fetch;
        let busyRead: "receipt" | "verify" | "unclassified" | null = null,
          busyReadRejections = 0,
          busyRetryAfterSeconds = 1;
        const readBodies: string[] = [];
        let requests = 0,
          replaceChallenge = false,
          replaceLocalPath = false;
        vi.stubGlobal(
          "fetch",
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            requests++;
            if (init?.method === "POST" && typeof init.body === "string" &&
                /\/upload\/(receipt|verify)$/.test(String(input))) {
              readBodies.push(init.body);
              if (busyRead === "unclassified") {
                busyRead = null;
                busyReadRejections = 0;
                return new Response("cloud unavailable", { status: 503 });
              }
              if (busyRead && busyReadRejections > 0 &&
                  String(input).endsWith("/upload/" + busyRead)) {
                busyReadRejections--;
                if (busyReadRejections === 0) busyRead = null;
                const body = JSON.stringify({
                  code: "sync_capacity_busy",
                  retryAfterMs: busyRetryAfterSeconds * 1000,
                });
                return new Response(body, {
                  status: 503,
                  headers: { "content-type": "application/json", "retry-after": String(busyRetryAfterSeconds),
                    "content-length": String(Buffer.byteLength(body)) },
                });
              }
            }
            const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
            process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
            try {
              const response = await nativeFetch(input, init);
              if (replaceLocalPath && init?.method === "PUT" && response.ok) {
                // Replacing a parent directory leaves the open original file's
                // inode/timestamps intact while its named path owns new bytes.
                await rename(dirname(path), dirname(path) + ".previous");
                await mkdir(dirname(path));
                await writeFile(path, Buffer.alloc(source.byteSize));
              }
              if (
                replaceChallenge &&
                originalMediaRequestKind(String(input)) === "verify" &&
                response.ok
              ) {
                const body = (await response.json()) as any;
                return new Response(
                  JSON.stringify({ ...body, challengeId: randomUUID() }),
                  { headers: { "content-type": "application/json" } },
                );
              }
              return response;
            } finally {
              process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
            }
          },
        );
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
        const noPrior = await x.uploadReceipt(source);
        expect(noPrior.status).toBe(409);
        await noPrior.body?.cancel();
        expect(x.cloud.state.uploads).toBe(0);
        await expect(
          readWorkerOriginalMediaCustody(x.db, source),
        ).rejects.toThrow(/409/);
        const receipt = await putWorkerOriginalMediaCustody(
          x.db,
          root,
          source.executionId,
          source.mediaId,
        );
        expect(receipt.source).toEqual(source);
        const fetchReceipt = await fetch(x.url(source) + "/receipt", {
          headers: x.headers,
        });
        expect(fetchReceipt.status).toBe(403);
        await fetchReceipt.body?.cancel();
        const fetchVerify = await x.verify(receipt);
        expect(fetchVerify.status).toBe(403);
        await fetchVerify.body?.cancel();
        const fetchDownload = await fetch(x.url(source), {
          headers: x.headers,
        });
        expect(fetchDownload.status).toBe(403);
        await fetchDownload.body?.cancel();
        const missingSource = await fetch(x.url(source) + "/upload/receipt", {
          method: "POST",
          headers: { ...x.headers, "content-type": "application/json" },
          body: JSON.stringify({
            sourceSha256: analysisContentHash(source),
          }),
        });
        expect(missingSource.status).toBe(400);
        await missingSource.body?.cancel();
        const wrongDigest = await x.uploadReceipt(source, {
          sourceSha256: sha("wrong source digest"),
        });
        expect(wrongDigest.status).toBe(400);
        await wrongDigest.body?.cancel();
        const wrongIdentity = {
          ...source,
          path: source.path + ".different",
        };
        const identityMismatch = await x.uploadReceipt(wrongIdentity, {
          sourceSha256: analysisContentHash(wrongIdentity),
        });
        expect(identityMismatch.status).toBe(409);
        await identityMismatch.body?.cancel();
        const wrongGeneration = await x.uploadVerify(receipt, {
          generation: "9007199254740993124",
        });
        expect(wrongGeneration.status).toBe(409);
        await wrongGeneration.body?.cancel();
        x.cloud.state.failTail = true;
        const failedReadback = await x.uploadVerify(receipt);
        expect(failedReadback.status).toBe(503);
        await failedReadback.body?.cancel();
        x.cloud.state.failTail = false;
        const unauthorized = await fetch(x.url(source) + "/upload/receipt", {
          method: "POST",
          headers: {
            "x-xfoilfoam-solver-token": "wrong-disposable-worker",
            "content-type": "application/json",
            [ORIGINAL_MEDIA_SOURCE_HEADER]: originalMediaSourceHeader(source),
          },
          body: JSON.stringify({
            sourceSha256: analysisContentHash(source),
          }),
        });
        expect(unauthorized.status).toBe(401);
        await unauthorized.body?.cancel();
        // Expire only immutable proof reuse. A real slow cold archive read must
        // outlast the former ten-second receipt timeout and still succeed.
        clockOffset += 120_001;
        busyRead = "unclassified";
        const atCloudError = requests;
        await expect(readWorkerOriginalMediaCustody(x.db, source)).rejects.toThrow(/503/);
        expect(requests).toBe(atCloudError + 1);
        busyRead = "receipt";
        busyReadRejections = 4;
        const atReceipt = readBodies.length;
        archive.state.delayMs = 16_000;
        const receiptStarted = Date.now();
        const acknowledged = await readWorkerOriginalMediaCustody(
          x.db,
          source,
          AbortSignal.timeout(45_000),
        );
        const receiptBody = readBodies[atReceipt]!;
        expect(readBodies.slice(atReceipt)).toEqual(Array(5).fill(receiptBody));
        expect(Date.now() - receiptStarted).toBeGreaterThanOrEqual(19_500);
        archive.state.delayMs = 0;
        expect(acknowledged.sourceSha256).toBe(receipt.sourceSha256);
        busyRead = "receipt";
        busyReadRejections = 9;
        const atExhaustion = requests;
        const atExhaustionBody = readBodies.length;
        await expect(
          readWorkerOriginalMediaCustody(
            x.db,
            source,
            AbortSignal.timeout(45_000),
          ),
        ).rejects.toThrow(/503/);
        expect(requests).toBe(atExhaustion + 9);
        expect(readBodies.slice(atExhaustionBody)).toEqual(
          Array(9).fill(readBodies[atExhaustionBody]),
        );
        busyRetryAfterSeconds = 60;
        busyRead = "receipt";
        busyReadRejections = 1;
        const atOverBudget = requests;
        await expect(readWorkerOriginalMediaCustody(x.db, source)).rejects.toThrow(/503/);
        expect(requests).toBe(atOverBudget + 1);
        busyRetryAfterSeconds = 1;
        await expect(
          readWorkerOriginalMediaCustody(x.db, source, AbortSignal.abort()),
        ).rejects.toThrow();
        busyRead = "verify";
        busyReadRejections = 4;
        const atVerify = readBodies.length;
        const fresh = await verifyWorkerOriginalMediaCustody(x.db, receipt);
        expect(readBodies.slice(atVerify)).toEqual(
          Array(5).fill(readBodies[atVerify]),
        );
        expect(fresh.object.generation).toBe(receipt.object.generation);
        expect(fresh.challengeId).toMatch(/^[a-f0-9-]{36}$/);
        // The metadata deadline includes pool acquisition, not just row waits.
        // Advance only this fixture's monotonic clock while a real nested
        // transaction is acquired; no budget is enlarged and no cloud replay.
        const warmReceipt = await x.uploadReceipt(source);
        expect(warmReceipt.status).toBe(200);
        await warmReceipt.json();
        const receiptWarnings = vi.spyOn(x.app.log, "warn");
        const transact = x.db.transaction.bind(x.db);
        const waitingPool = vi.spyOn(x.db, "transaction").mockImplementation(async (run) => {
          clockOffset += 8_001;
          return transact(run);
        });
        const beforePoolReads = x.cloud.state.reads;
        try {
          const heldReceipt = await x.uploadReceipt(source);
          expect(heldReceipt.status).toBe(503);
          expect(await heldReceipt.json()).toEqual({ error: "Original media custody or exact cloud verification failed" });
          expect(receiptWarnings.mock.lastCall).toEqual([{ event: "original_media_receipt_failed", stage: "pool-acquire", failure: "timeout" }]);
          expect(waitingPool).toHaveBeenCalledTimes(1);
          expect(x.cloud.state.reads).toBe(beforePoolReads);
        } finally { waitingPool.mockRestore(); }
        const readsBeforePushOff = x.cloud.state.reads;
        x.state.push = false;
        const pushOffReceipt = await x.uploadReceipt(source);
        expect(pushOffReceipt.status).toBe(403);
        await pushOffReceipt.body?.cancel();
        const pushOffVerify = await x.uploadVerify(receipt);
        expect(pushOffVerify.status).toBe(403);
        await pushOffVerify.body?.cancel();
        expect(x.cloud.state.reads).toBe(readsBeforePushOff);
        x.state.push = true;
        const rows = [
          ...(await x.db.execute(
            sql`SELECT * FROM result_media WHERE id=${source.mediaId}::uuid`,
          )),
        ] as any[];
        const files = [
          {
            path: source.path.slice(`jobs/${source.executionId}/`.length),
            sha256: source.sha256,
            byteSize: source.byteSize,
          },
        ];
        const points = [
          {
            attemptId: source.remoteAttemptId,
            resultId: source.remoteResultId,
            pointSignature: source.pointSignature,
          },
        ];
        const originalProofs = await prepareWorkerRetirementOriginalMedia(
          x.db,
          source.executionId,
          { rows, files, points, signal: AbortSignal.timeout(30_000) },
        );
        expect(originalProofs).toHaveLength(1);
        expect(originalProofs[0]!.readback.challengeId).toBe(
          originalProofs[0]!.challengeId,
        );
        const prior = originalProofs.map((p) => p.receipt);
        expect(
          await prepareWorkerRetirementOriginalMedia(x.db, source.executionId, {
            rows,
            prior,
            signal: AbortSignal.timeout(30_000),
          }),
        ).toHaveLength(1);
        await expect(
          prepareWorkerRetirementOriginalMedia(x.db, source.executionId, {
            rows,
            files: [],
            points,
            signal: AbortSignal.timeout(30_000),
          }),
        ).rejects.toThrow(/inventory/);
        await expect(
          prepareWorkerRetirementOriginalMedia(x.db, source.executionId, {
            rows,
            files: [{ ...files[0]!, sha256: sha("scaled presentation") }],
            points,
            signal: AbortSignal.timeout(30_000),
          }),
        ).rejects.toThrow(/scientific source/);
        await expect(
          prepareWorkerRetirementOriginalMedia(x.db, source.executionId, {
            rows,
            files,
            points: [{ ...points[0]!, pointSignature: "f".repeat(64) }],
            signal: AbortSignal.timeout(30_000),
          }),
        ).rejects.toThrow(/scientific source/);
        await verifyRetirementMediaConsumer(x.db, source, root, (value) => {
          x.cloud.state.failTail = value;
        });
        replaceChallenge = true;
        await expect(
          verifyWorkerOriginalMediaCustody(x.db, receipt),
        ).rejects.toThrow(/challenge/);
        replaceChallenge = false;
        await writeFile(path, Buffer.alloc(source.byteSize));
        const calls = requests;
        await expect(
          putWorkerOriginalMediaCustody(
            x.db,
            root,
            source.executionId,
            source.mediaId,
          ),
        ).rejects.toThrow(/SHA-256/);
        expect(requests).toBe(calls);
        await writeFile(path, x.originals.bytes[0]);
        replaceLocalPath = true;
        await expect(
          putWorkerOriginalMediaCustody(
            x.db,
            root,
            source.executionId,
            source.mediaId,
          ),
        ).rejects.toThrow(/source changed/);
        // Both failure paths retain the local original row and file.
        const [row] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM result_media WHERE id=${source.mediaId}::uuid`,
        );
        expect(row!.n).toBe(1);
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it.each([
  { regime: "urans" as const, mixed: false, missingSelected: false, missingFirst: false },
  { regime: "rans" as const, mixed: true, missingSelected: false, missingFirst: false },
  { regime: "urans" as const, mixed: false, missingSelected: true, missingFirst: false },
  { regime: "rans" as const, mixed: false, missingSelected: true, missingFirst: false },
  { regime: "urans" as const, mixed: false, missingSelected: true, missingFirst: true },
  { regime: "rans" as const, mixed: false, missingSelected: true, missingFirst: true },
])("preserves independent originals and selected generations for $regime retirement (mixed=$mixed, missing=$missingSelected) first missing=$missingFirst", async ({ regime, mixed, missingSelected, missingFirst }) => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(client, "remote", async f => {
    const x = await fixture(f, true);
    const root = await mkdtemp(join(tmpdir(), "independent-retirement-media-"));
    const aggregate = { planSha256: sha("ordinary " + f.executionId),
      scientificSha256: sha("science " + f.executionId), mediaSha256: sha("media " + f.executionId) };
    const nativeBytes = x.originals.bytes.map(bytes => execFileSync("ffmpeg", [
      "-nostdin", "-v", "error", "-f", "image2pipe", "-i", "pipe:0", "-vf", "scale=992:662",
      "-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "pipe:1",
    ], { input: bytes, maxBuffer: 8 * 1024 ** 2 }));
    const registered = x.sources.map((source, index) => {
      const path = "jobs/" + f.executionId + "/cases/" + source.caseSlug + "/a1/" +
        (mixed && index < 4 ? "images/" : "evidence/scaled_media/default_v1_zoom2/v8/") +
        source.path.split("/").at(-1);
      const bytes = mixed && index < 4 ? nativeBytes[index]! : x.originals.bytes[index]!;
      return { ...source, path, sha256: sha(bytes), byteSize: bytes.length };
    });
    const natives = registered.map((source, index) => source.path.includes("/scaled_media/")
      ? nativeOriginalSource(source, {
        path: source.path.slice(("jobs/" + f.executionId + "/").length)
          .replace("/evidence/scaled_media/default_v1_zoom2/v8/", "/images/"),
        sha256: sha(nativeBytes[index]!), byteSize: nativeBytes[index]!.length,
      }, aggregate) : source);
    const selected = registered.filter(source => source.path.includes("/scaled_media/"));
    const acknowledgements: OriginalMediaCustodyReceipt[] = [];
    const replayCounter = { count: 0 };
    try {
      await configureWorker(x, registered);
      // released() probes the first UUID before scientific replay. Withhold
      // by the worker's actual order, independently of fixture insertion order.
      const ordered = await x.db.execute(sql`SELECT id FROM result_media
        WHERE result_attempt_id=${registered[0]!.remoteAttemptId}::uuid ORDER BY id`);
      expect(ordered).toHaveLength(8);
      const withheld = missingSelected ? ordered.at(missingFirst ? 0 : -1)!.id : undefined;
      if (missingSelected) expect(selected.some(s => s.mediaId === withheld)).toBe(true);
      for (const [index, source] of registered.entries()) {
        const bytes = mixed && index < 4 ? nativeBytes[index]! : x.originals.bytes[index]!;
        await mkdir(dirname(join(root, source.path)), { recursive: true });
        await writeFile(join(root, source.path), bytes);
        if (source.mediaId !== withheld) {
          const response = await x.put(source, bytes);
          expect(response.status).toBe(200);
          acknowledgements.push(await response.json() as OriginalMediaCustodyReceipt);
        }
        await mkdir(dirname(join(root, natives[index]!.path)), { recursive: true });
        await writeFile(join(root, natives[index]!.path), nativeBytes[index]!);
        if (selected.some(entry => entry.mediaId === source.mediaId)) {
          expect(natives[index]!.mediaId).not.toBe(source.mediaId);
          expect(natives[index]!.sha256).not.toBe(source.sha256);
        }
      }
      const older = selected[0]!, oldPath = older.path.replace("/v8/", "/v7/");
      const oldBytes = x.originals.bytes[registered.indexOf(older)]!;
      await mkdir(dirname(join(root, oldPath)), { recursive: true });
      await writeFile(join(root, oldPath), oldBytes);
      const nativeFetch = globalThis.fetch;
      let puts = 0, challenges = 0;
      const probes: { url: string; status: number }[] = [];
      workerHttp(async (input, init) => {
        if (init?.method === "PUT") puts++;
        const url = String(input);
        if (originalMediaRequestKind(url) === "verify") challenges++;
        const response = await nativeFetch(input, init);
        if (originalMediaRequestKind(url) === "receipt") probes.push({ url, status: response.status });
        return response;
      });
      await verifyRetirementMediaConsumer(x.db, registered[0]!, root, () => {}, {
        sources: natives, selectedSources: selected, regime,
        replayCounter,
        extraFiles: [{ path: oldPath.slice(("jobs/" + f.executionId + "/").length),
          sha256: sha(oldBytes), byteSize: oldBytes.length }],
        async exercise(run, plan, ordinary, capture) {
          const withReplays = async <T>(expected: number, operation: () => Promise<T>) => {
            const start = replayCounter.count;
            const result = await operation();
            expect(replayCounter.count - start).toBe(expected);
            return result;
          };
          const saved = async () => (await x.db.execute(sql`SELECT strip_report FROM sim_jobs
            WHERE id=${f.executionId}::uuid`))[0]!.strip_report as any;
          const rows = async () => await x.db.execute(sql`SELECT to_jsonb(m) AS row FROM result_media m
            WHERE result_attempt_id=${registered[0]!.remoteAttemptId}::uuid ORDER BY id`);
          const before = await rows();
          await withReplays(missingFirst ? 0 : 1, () => expect(run("preview")).rejects.toThrow(/409/));
          expect(probes[0]).toEqual({
            url: x.url(registered.find(s => s.mediaId === ordered[0]!.id)!) + "/upload/receipt",
            status: missingFirst ? 409 : 200,
          });
          if (missingFirst) expect(probes).toHaveLength(1);
          expect(puts).toBe(0);
          expect(challenges).toBe(0);
          expect((await saved()).workerRetirement).toBeUndefined();
          const last = plan.mediaFiles.find(file => file.path === natives.at(-1)!.path.slice(("jobs/" + f.executionId + "/").length))!;
          const originalHash = last.sha256;
          last.sha256 = sha("unrelated native bytes");
          await withReplays(1, () => expect(run("apply")).rejects.toThrow(/SHA-256|native|Native/));
          last.sha256 = originalHash;
          expect(puts).toBe(0);
          expect((await saved()).workerRetirement).toBeUndefined();
          await x.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${randomUUID()}::uuid WHERE id=1`);
          await withReplays(0, () => expect(run("apply")).rejects.toThrow(/No settled worker retirement authority/));
          await x.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${registered[0]!.solverId}::uuid WHERE id=1`);
          expect(puts).toBe(0);
          expect(await rows()).toEqual(before);
          await writeFile(join(root, "retirement-fail-apply"), "1");
          if (missingSelected) {
            // One selected rendition plus eight native originals share one
            // eight-file turn, with no intent or challenge for the missing tail.
            await withReplays(1, () => expect(run("apply")).rejects.toThrow(/transfer budget/));
            expect(puts).toBe(8);
            expect(challenges).toBe(0);
            expect((await saved()).workerRetirement).toBeUndefined();
            for (const original of natives)
              await expect(readFile(join(root, original.path))).resolves.toBeDefined();
          }
          await withReplays(1, () => withResultMediaAnalyzeFence(x.db, () =>
            expect(run("apply")).rejects.toThrow(/Original media proof refused/),
          ));
          expect(puts).toBe(selected.length + Number(missingSelected));
          expect(challenges).toBe(8 + selected.length);
          const authorized = (await saved()).workerRetirement;
          expect(authorized.state).toBe("authorized");
          expect(authorized.originalMedia).toHaveLength(8);
          expect(authorized.selectedMedia).toHaveLength(selected.length);
          expect((await saved()).closedProgressiveFiles).toEqual(ordinary.closedProgressiveFiles);
          const copied = puts;
          const selectedPin = authorized.selectedMedia[0] as OriginalMediaCustodyReceipt;
          const nativePin = authorized.originalMedia.find((receipt: OriginalMediaCustodyReceipt) =>
            !registered.some(row => row.mediaId === receipt.source.mediaId)) as OriginalMediaCustodyReceipt;
          for (const receipt of [nativePin, selectedPin]) {
            const object = x.cloud.objects.get(receipt.object.objectKey)!;
            const generation = object.metadata.generation;
            object.metadata.generation = "9007199254740993999";
            await withReplays(0, () => expect(run("recover", authorized.plan)).rejects.toThrow());
            expect((await saved()).workerRetirement).toEqual(authorized);
            object.metadata.generation = generation;
          }
          expect(puts).toBe(copied);
          await rm(join(root, "retirement-fail-apply"));
          expect((await withReplays(1, () => run("apply", authorized.plan))).status).toBe("removed");
          expect(await rows()).toEqual(before);
          const packet = JSON.parse((await readFile(capture, "utf8")).trim().split("\n").at(-1)!);
          expect(packet.originalMedia.map((proof: any) => proof.receipt.source.mediaId).sort())
            .toEqual(natives.map(source => source.mediaId).sort());
          expect(packet.selectedMedia.map((proof: any) => proof.receipt.source.mediaId).sort())
            .toEqual(selected.map(source => source.mediaId).sort());
          expect(new Set([...packet.originalMedia, ...packet.selectedMedia].map((proof: any) => proof.challengeId)).size)
            .toBe(8 + selected.length);
          for (const [index, original] of natives.entries()) {
            const response = await fetch(x.url(original), { headers: x.headers });
            expect(response.status).toBe(200);
            expect(Buffer.from(await response.arrayBuffer())).toEqual(nativeBytes[index]);
          }
          for (const source of selected) {
            const response = await fetch(x.url(source), { headers: x.headers });
            expect(response.status).toBe(200);
            expect(Buffer.from(await response.arrayBuffer())).toEqual(x.originals.bytes[registered.indexOf(source)]);
          }
          for (const receipt of acknowledgements) {
            const response = await x.uploadReceipt(receipt.source);
            expect(response.status).toBe(200);
            const retained = await response.json() as OriginalMediaCustodyReceipt;
            expect(retained.sourceSha256).toBe(receipt.sourceSha256);
            expect(retained.object).toEqual(receipt.object);
          }
          expect(puts).toBe(copied);
        },
      });
    } finally {
      vi.unstubAllGlobals();
      await x.app.close();
      await rm(root, { recursive: true, force: true });
    }
  }, { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 });
}, 120_000);

it("automatically prepares only missing originals on a new ordinary APPLY, resumes its bounded tail and keeps recovery read-only", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f, true);
      const root = await mkdtemp(
        join(tmpdir(), "original-media-preparation-test-"),
      );
      const sources = x.sources.map((s) => ({
        ...s,
        path: s.path.replace(
          /\/evidence\/scaled_media\/default_v1_zoom2\/v16\//,
          "/images/",
        ),
      }));
      const bytes = [...x.originals.bytes];
      try {
        const videoPath = join(root, "pressure.mp4");
        execFileSync(
          "ffmpeg",
          [
            "-nostdin",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=16x16:rate=1",
            "-frames:v",
            "1",
            "-c:v",
            "mpeg4",
            videoPath,
          ],
          { stdio: "pipe" },
        );
        const video = await readFile(videoPath);
        const pressure = sources.find((s) => s.path.endsWith("/pressure.png"))!;
        sources.push({
          ...pressure,
          mediaId: randomUUID(),
          path: pressure.path.replace(/\.png$/, ".mp4"),
          mimeType: "video/mp4",
          sha256: sha(video),
          byteSize: video.length,
        });
        bytes.push(video);
        await configureWorker(x, sources);
        for (const [index, original] of sources.entries()) {
          const path = join(root, original.path);
          await mkdir(dirname(path), { recursive: true });
          await writeFile(path, bytes[index]!);
        }
        const nativeFetch = globalThis.fetch;
        let puts = 0,
          verifies = 0,
          missingReceipt = false;
        workerHttp(
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            if (init?.method === "PUT") puts++;
            if (originalMediaRequestKind(String(input)) === "verify")
              verifies++;
            if (
              missingReceipt &&
              originalMediaRequestKind(String(input)) === "receipt"
            )
              return new Response("{}", {
                status: 409,
                headers: { "content-type": "application/json" },
              });
            return await nativeFetch(input, init);
          },
        );
        await verifyRetirementMediaConsumer(x.db, sources[0]!, root, () => {}, {
          sources,
          async exercise(run, plan, ordinary, capture) {
            const saved = async () =>
              (
                await x.db.execute(
                  sql`SELECT strip_report FROM sim_jobs WHERE id=${f.executionId}::uuid`,
                )
              )[0]!.strip_report as any;
            const rows = async () => [
              ...(await x.db.execute(
                sql`SELECT to_jsonb(m)::text AS row FROM result_media m WHERE result_attempt_id=${f.attemptId}::uuid ORDER BY id`,
              )),
            ];
            const before = await rows();
            await expect(run("preview")).rejects.toThrow(/409/);
            await expect(
              run("recover", sha("no authorization")),
            ).rejects.toThrow();
            expect(puts).toBe(0);
            // A late roster mismatch must be caught before the first upload.
            const last = plan.mediaFiles.at(-1)!;
            const digest = last.sha256;
            last.sha256 = sha("scaled or changed file");
            await expect(run("apply")).rejects.toThrow(/scientific source/);
            last.sha256 = digest;
            expect(puts).toBe(0);
            for (const [change, restore] of [
              [
                sql`UPDATE registered_remote_solvers SET instance_id=${randomUUID()} WHERE id=${sources[0]!.solverId}::uuid`,
                sql`UPDATE registered_remote_solvers SET instance_id=${sources[0]!.sourceInstanceId} WHERE id=${sources[0]!.solverId}::uuid`,
              ],
              [
                sql`UPDATE result_media SET sha256=${sha("changed provenance")} WHERE id=${sources[0]!.mediaId}::uuid`,
                sql`UPDATE result_media SET sha256=${sources[0]!.sha256} WHERE id=${sources[0]!.mediaId}::uuid`,
              ],
              [
                sql`UPDATE calculation_epochs SET current=false WHERE id=${x.envelope.scope.epochId}::uuid`,
                sql`UPDATE calculation_epochs SET current=true WHERE id=${x.envelope.scope.epochId}::uuid`,
              ],
              [
                sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${x.campaign}::uuid`,
                sql`UPDATE sim_campaigns SET status='completed' WHERE id=${x.campaign}::uuid`,
              ],
              [
                sql`UPDATE progressive_generations SET benchmark_only=true WHERE id=${x.envelope.scope.generationId}::uuid`,
                sql`UPDATE progressive_generations SET benchmark_only=false WHERE id=${x.envelope.scope.generationId}::uuid`,
              ],
              [
                sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${f.attemptId}::uuid`,
                sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${f.attemptId}::uuid`,
              ],
              [
                sql`UPDATE sim_jobs SET status='running' WHERE id=${f.executionId}::uuid`,
                sql`UPDATE sim_jobs SET status='done' WHERE id=${f.executionId}::uuid`,
              ],
            ]) {
              await x.db.execute(change!);
              try {
                await expect(run("apply")).rejects.toThrow();
              } finally {
                await x.db.execute(restore!);
              }
              expect(x.cloud.state.uploads).toBe(0);
              expect(await saved()).toEqual(ordinary);
            }
            // Real PNGs and MP4 cross the registered HTTP API; a ninth file is
            // deferred without writing local authority or re-reading cloud bytes.
            await expect(run("apply")).rejects.toThrow(/transfer budget/);
            expect(x.cloud.state.uploads).toBe(8);
            expect(x.cloud.objects.size).toBe(8);
            expect(verifies).toBe(0);
            expect(await saved()).toEqual(ordinary);
            const partialPuts = puts;
            await expect(run("preview")).rejects.toThrow(/409/);
            await expect(
              run("recover", sha("no authorization")),
            ).rejects.toThrow();
            expect(puts).toBe(partialPuts);
            // Finish the missing tail, then fail a genuinely late cloud read.
            // Every successful upload stays reusable; no retirement is authorized.
            x.cloud.state.afterRead = async () => {
              x.cloud.state.failTail = true;
            };
            try {
              await expect(run("apply")).rejects.toThrow();
            } finally {
              x.cloud.state.afterRead = undefined;
              x.cloud.state.failTail = false;
            }
            expect(x.cloud.state.uploads).toBe(9);
            expect(x.cloud.objects.size).toBe(9);
            expect(await saved()).toEqual(ordinary);
            for (const [index, original] of sources.entries()) {
              const object = x.cloud.objects.get(
                `worker-original-media/v1/sha256/${original.sha256.slice(0, 2)}/${original.sha256}`,
              )!;
              expect(object.bytes).toEqual(bytes[index]);
              expect(object.metadata.generation).toBe(x.cloud.generation);
              expect(await readFile(join(root, original.path))).toEqual(
                bytes[index],
              );
            }
            const completePuts = puts;
            // Before any durable authorization, a lost acknowledged generation
            // still blocks APPLY without replacing the object or deleting files.
            const acknowledged = x.cloud.objects.entries().next().value!;
            x.cloud.objects.delete(acknowledged[0]);
            try {
              await expect(run("apply")).rejects.toThrow();
              expect(x.cloud.objects.has(acknowledged[0])).toBe(false);
              expect(puts).toBe(completePuts);
              expect(x.cloud.state.uploads).toBe(9);
              expect(await saved()).toEqual(ordinary);
              for (const [index, original] of sources.entries())
                expect(await readFile(join(root, original.path))).toEqual(
                  bytes[index],
                );
            } finally {
              x.cloud.objects.set(...acknowledged);
            }
            expect((await run("preview")).status).toBe("planned");
            expect(puts).toBe(completePuts);
            expect(await saved()).toEqual(ordinary);
            await writeFile(join(root, "retirement-fail-apply"), "1");
            await withResultMediaAnalyzeFence(x.db, () =>
              expect(run("apply")).rejects.toThrow(
                /Original media proof refused/,
              ),
            );
            const authorized = (await saved()).workerRetirement;
            expect(authorized.state).toBe("authorized");
            expect(authorized.originalMedia).toHaveLength(9);
            expect((await saved()).closedProgressiveFiles).toEqual(
              ordinary.closedProgressiveFiles,
            );
            expect(puts).toBe(completePuts);
            // Existing authorizations and recovery may never prepare a missing
            // acknowledgement or replace a lost acknowledged generation.
            missingReceipt = true;
            for (const action of ["apply", "recover"] as const)
              await expect(run(action, authorized.plan)).rejects.toThrow(/409/);
            missingReceipt = false;
            const first = authorized
              .originalMedia[0] as OriginalMediaCustodyReceipt;
            const object = x.cloud.objects.get(first.object.objectKey)!;
            object.metadata.generation = "9007199254740993124";
            for (const action of ["apply", "recover"] as const)
              await expect(run(action, authorized.plan)).rejects.toThrow();
            object.metadata.generation = first.object.generation;
            expect(puts).toBe(completePuts);
            expect(x.cloud.state.uploads).toBe(9);
            expect((await saved()).workerRetirement).toEqual(authorized);
            await rm(join(root, "retirement-fail-apply"));
            const result = await run("apply", authorized.plan);
            expect(result.status).toBe("removed");
            expect((await saved()).workerRetirement.state).toBe("removed");
            expect(await rows()).toEqual(before);
            const packet = JSON.parse(
              (await readFile(capture, "utf8")).trim().split("\n").at(-1)!,
            );
            expect(packet.originalMedia).toHaveLength(9);
            expect(
              new Set(packet.originalMedia.map((p: any) => p.challengeId)).size,
            ).toBe(9);
            for (const [index, original] of sources.entries()) {
              await expect(
                readFile(join(root, original.path)),
              ).rejects.toMatchObject({ code: "ENOENT" });
              const response = await fetch(x.url(original), {
                headers: x.headers,
              });
              expect(response.status).toBe(200);
              expect(Buffer.from(await response.arrayBuffer())).toEqual(
                bytes[index],
              );
            }
            expect(puts).toBe(completePuts);
            expect(x.cloud.state.uploads).toBe(9);
          },
        });
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("gives only proven bounded transfer progress a short automatic retry and completes the held tail without preview transfer", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const heldLogs = vi.spyOn(console, "warn").mockImplementation(() => {});
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f, true);
      const root = await mkdtemp(
        join(tmpdir(), "original-media-automatic-retry-test-"),
      );
      const sources = x.sources.map((s) => ({
        ...s,
        path: s.path.replace(
          /\/evidence\/scaled_media\/default_v1_zoom2\/v16\//,
          "/images/",
        ),
      }));
      const extraBytes = Buffer.from(x.originals.bytes[0]!);
      extraBytes[0] = extraBytes[0]! ^ 0xff;
      const extra = {
        ...sources[0]!,
        mediaId: randomUUID(),
        path: sources[0]!.path.replace(/\.png$/, "-extra.png"),
        sha256: sha(extraBytes),
        byteSize: extraBytes.length,
      };
      sources.push(extra);
      x.originals.images.push({
        ...x.originals.images[0]!,
        field: "pressure-extra",
      });
      const bytes = [...x.originals.bytes, extraBytes];
      try {
        await configureWorker(x, sources);
        for (const [index, original] of sources.entries()) {
          const path = join(root, original.path);
          await mkdir(dirname(path), { recursive: true });
          await writeFile(path, bytes[index]!);
        }
        const nativeFetch = globalThis.fetch;
        let puts = 0,
          verifies = 0;
        workerHttp(
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            if (init?.method === "PUT") puts++;
            if (originalMediaRequestKind(String(input)) === "verify")
              verifies++;
            return await nativeFetch(input, init);
          },
        );
        await verifyRetirementMediaConsumer(x.db, sources[0]!, root, () => {}, {
          sources,
          async exercise(run, plan, ordinary, capture) {
            const saved = async () =>
              (
                await x.db.execute(
                  sql`SELECT strip_report FROM sim_jobs WHERE id=${f.executionId}::uuid`,
                )
              )[0]!.strip_report as any;
            const automatic = () =>
              retireNextWorkerJob(x.db, AbortSignal.timeout(45_000), root);
            await x.db.execute(
              sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${f.promiseId}::uuid`,
            );

            // Start the automatic lane from the fresh fixture. The neighboring
            // ordinary-APPLY journey preserves the manual CLI hold/message.
            expect(await automatic()).toBeNull();
            expect(puts).toBe(8);
            expect(verifies).toBe(0);
            expect(JSON.parse(heldLogs.mock.lastCall![0])).toMatchObject({
              held: "bounded original media transfer", diagnostic: { version: 1, phase: "upload", code: "bounded-transfer" },
            });
            expect(await saved()).toMatchObject({
              closedProgressiveFiles: ordinary.closedProgressiveFiles,
              workerRetirementRetry: {
                reason: "bounded original media transfer",
                progressFiles: 8,
                progressBytes: expect.any(Number),
              },
            });
            expect((await saved()).workerRetirement).toBeUndefined();
            const [shortRetry] = await x.db.execute(sql`SELECT
              (strip_report#>>'{workerRetirementRetry,after}')::timestamptz-
              (strip_report#>>'{workerRetirementRetry,attemptedAt}')::timestamptz BETWEEN interval '59 seconds' AND interval '61 seconds' AS bounded
              FROM sim_jobs WHERE id=${f.executionId}::uuid`);
            expect(shortRetry!.bounded).toBe(true);

            // Preview and recovery cannot turn a held partial into a transfer.
            const partialPuts = puts;
            await expect(run("preview")).rejects.toThrow(/409/);
            await expect(
              run("recover", sha("no authorization")),
            ).rejects.toThrow();
            expect(puts).toBe(partialPuts);

            // Restore the exact source identity and finish the bounded tail
            // through the real authenticated receipt and verifier path.
            await x.db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(
              strip_report,'{workerRetirementRetry,after}',
              to_jsonb((clock_timestamp()-interval '1 second')::text))
              WHERE id=${f.executionId}::uuid`);
            const result = await run("apply");
            expect(result).toMatchObject({
              job: f.executionId,
              status: "removed",
            });
            expect(puts).toBe(9);
            expect(verifies).toBe(9);
            expect(x.cloud.objects.size).toBe(9);
            expect((await saved()).workerRetirement.state).toBe("removed");
            expect((await saved()).workerRetirementRetry).toBeUndefined();
            const packet = JSON.parse(
              (await readFile(capture, "utf8")).trim().split("\n").at(-1)!,
            );
            expect(packet.originalMedia).toHaveLength(9);
            expect(
              new Set(packet.originalMedia.map((p: any) => p.challengeId)).size,
            ).toBe(9);
            for (const [index, original] of sources.entries()) {
              await expect(
                readFile(join(root, original.path)),
              ).rejects.toMatchObject({ code: "ENOENT" });
              const response = await fetch(x.url(original), {
                headers: x.headers,
              });
              expect(response.status).toBe(200);
              expect(Buffer.from(await response.arrayBuffer())).toEqual(
                bytes[index],
              );
            }
          },
        });
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("refuses obsolete epochs, late stream corruption, missing recorded generations and ownership changes during readback", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f),
        source = x.sources[0]!;
      try {
        const warnings = vi.spyOn(x.app.log, "warn");
        const logged = (stage: string, codes: Record<string, unknown> = {}) => {
          expect(warnings.mock.lastCall).toEqual([
            { event: "original_media_put_failed", stage, ...codes },
          ]);
        };
        await x.db.execute(
          sql`UPDATE calculation_epochs SET current=false WHERE id=${x.envelope.scope.epochId}::uuid`,
        );
        const old = await x.put(source, x.originals.bytes[0]);
        expect(old.status).toBe(409);
        await old.body?.cancel();
        logged("prepare");
        expect(x.cloud.state.uploads).toBe(0);
        await x.db.execute(
          sql`UPDATE calculation_epochs SET current=true WHERE id=${x.envelope.scope.epochId}::uuid`,
        );
        const corruptSource = await x.put(
          source,
          Buffer.alloc(source.byteSize),
        );
        expect(corruptSource.status).toBe(409);
        await corruptSource.body?.cancel();
        logged("body");
        const oversized = await fetch(x.url(source), {
          method: "PUT",
          headers: {
            ...x.headers,
            "content-type": "application/octet-stream",
            [ORIGINAL_MEDIA_SOURCE_HEADER]: Buffer.from(
              JSON.stringify({ ...source, byteSize: 1024 ** 3 + 1 }),
            ).toString("base64url"),
          },
          body: x.originals.bytes[0],
        });
        expect(oversized.status).toBe(400);
        await oversized.body?.cancel();
        expect(x.cloud.state.uploads).toBe(0);
        const uploaded = await x.put(source, x.originals.bytes[0]);
        expect(uploaded.status).toBe(200);
        const receipt = (await uploaded.json()) as OriginalMediaCustodyReceipt;
        const changed = await x.put(
          { ...source, path: source.path + ".different" },
          x.originals.bytes[0],
        );
        expect(changed.status).toBe(409);
        await changed.body?.cancel();
        logged("lookup");
        const storeRead = vi.spyOn(
          ResultMediaObjectStore.prototype,
          "verifyObject",
        );
        for (const [error, codes] of [
          [
            Object.assign(Error("private-message-and-secret"), {
              statusCode: 503,
              cause: Object.assign(Error("private-query"), { code: "57014" }),
              body: { token: "never-log-this" },
              objectKey: source.path,
            }),
            { sqlState: "57014", httpStatus: 503 },
          ],
          [
            Object.assign(Error("private-message-and-secret"), {
              code: "secret-not-a-code",
              statusCode: 418,
            }),
            {},
          ],
        ] as const) {
          storeRead.mockRejectedValueOnce(error);
          const failed = await x.put(source, x.originals.bytes[0]);
          expect(failed.status).toBe(503);
          expect(await failed.json()).toEqual({
            error: "Original media custody or exact cloud verification failed",
          });
          logged("store", codes);
          storeRead.mockRejectedValueOnce(error);
          const failedVerify = await x.verify(receipt);
          expect(failedVerify.status).toBe(503);
          expect(await failedVerify.json()).toEqual({ error: "Original media custody or exact cloud verification failed" });
          expect(warnings.mock.lastCall).toEqual([{ event: "original_media_verify_failed", stage: "cloud-readback",
            failure: "sqlState" in codes ? "database" : "verification", ...codes }]);
        }
        storeRead.mockRestore();
        for (const mode of ["failTail", "corrupt"] as const) {
          x.cloud.state[mode] = true;
          const invalid = await x.verify(receipt);
          expect(invalid.status).toBe(503);
          await invalid.body?.cancel();
          expect(warnings.mock.lastCall).toEqual([{ event: "original_media_verify_failed", stage: "cloud-readback", failure: "verification" }]);
          x.cloud.state[mode] = false;
        }
        const stored = x.cloud.objects.get(receipt.object.objectKey)!;
        stored.metadata.generation = "9007199254740993124";
        const lost = await x.put(source, x.originals.bytes[0]);
        expect(lost.status).toBe(503);
        await lost.body?.cancel();
        logged("store", { httpStatus: 404 });
        expect(x.cloud.state.uploads).toBe(1);
        stored.metadata.generation = receipt.object.generation;
        x.cloud.state.afterRead = async () => {
          await x.db.execute(
            sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${source.solverId}::uuid`,
          );
        };
        const revokedDuringRead = await x.verify(receipt);
        expect(revokedDuringRead.status).toBe(409);
        await revokedDuringRead.body?.cancel();
        expect(warnings.mock.lastCall).toEqual([{ event: "original_media_verify_failed", stage: "owner-recheck", failure: "source-conflict" }]);
        x.cloud.state.afterRead = undefined;
        await x.db.execute(
          sql`UPDATE registered_remote_solvers SET revoked_at=NULL WHERE id=${source.solverId}::uuid`,
        );
        x.cloud.state.afterRead = async () => {
          await x.db.execute(
            sql`UPDATE calculation_epochs SET current=false WHERE id=${x.envelope.scope.epochId}::uuid`,
          );
        };
        const changedDuringPut = await x.put(source, x.originals.bytes[0]);
        expect(changedDuringPut.status).toBe(409);
        await changedDuringPut.body?.cancel();
        logged("locked");
        x.cloud.state.afterRead = undefined;
        await x.db.execute(
          sql`UPDATE calculation_epochs SET current=true WHERE id=${x.envelope.scope.epochId}::uuid`,
        );
        const recovered = await x.verify(receipt);
        expect(recovered.status).toBe(200);
        await recovered.body?.cancel();
        // The registry itself is immutable, including direct application writes.
        await expect(
          x.db.transaction(async (tx) => {
            await tx.execute(
              sql`UPDATE registered_worker_original_media SET original_path=original_path||'.changed' WHERE execution_id=${f.executionId}::uuid`,
            );
          }),
        ).rejects.toThrow(/immutable/);
        const valid = await x.verify(receipt);
        expect(valid.status).toBe(200);
        await valid.body?.cancel();
      } finally {
        await x.app.close();
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

it("custodies frame_image originals through the separate GCS prefix and restores the exact PNG without Hub media rows", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f, true);
      const root = await mkdtemp(join(tmpdir(), "frame-image-custody-test-"));
      const frameId = randomUUID();
      const frameBytes = Buffer.from("\x89PNG\r\n\x1a\nframe-original");
      try {
        await configureWorker(x, x.sources);
        const [attempt] = await x.db.execute(
          sql`SELECT result_id,airfoil_id FROM result_attempts WHERE id=${f.attemptId}::uuid`,
        );
        const manifestBytes = Buffer.from("immutable frame manifest");
        const manifestPath = `jobs/${f.executionId}/cases/archive-case/evidence/evidence_manifest.json`;
        const framePath = `jobs/${f.executionId}/cases/archive-case/frames/pressure/f0000.png`;
        await x.db.execute(sql`INSERT INTO solver_evidence_artifacts
          (id,result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,method_key,aoa_deg,kind,field,role,storage_key,mime_type,sha256,byte_size,metadata)
          VALUES(${randomUUID()},${attempt!.result_id}::uuid,${f.attemptId}::uuid,${attempt!.airfoil_id}::uuid,${f.executionId}::uuid,${f.executionId},'archive-case','openfoam.urans',0,'manifest',NULL,NULL,${manifestPath},'application/json',${sha(manifestBytes)},${manifestBytes.length},'{}'::jsonb),
          (${frameId}::uuid,${attempt!.result_id}::uuid,${f.attemptId}::uuid,${attempt!.airfoil_id}::uuid,${f.executionId}::uuid,${f.executionId},'archive-case','openfoam.urans',0,'frame_image','pressure','frame_image',${framePath},'image/png',${sha(frameBytes)},${frameBytes.length},${JSON.stringify({ frameIndex: 0 })}::jsonb)`);
        const source: FrameImageSource = await workerFrameImageSource(
          x.db,
          f.executionId,
          frameId,
        );
        await mkdir(dirname(join(root, source.path)), { recursive: true });
        await writeFile(join(root, source.path), frameBytes);
        const mediaBefore = [
          ...(await x.db.execute(
            sql`SELECT to_jsonb(m)::text AS row FROM result_media m WHERE m.result_attempt_id=${f.attemptId}::uuid ORDER BY m.id`,
          )),
        ];
        const artifactsBefore = [
          ...(await x.db.execute(
            sql`SELECT to_jsonb(a)::text AS row FROM solver_evidence_artifacts a WHERE a.result_attempt_id=${f.attemptId}::uuid ORDER BY a.id`,
          )),
        ];
        const nativeFetch = globalThis.fetch;
        vi.stubGlobal(
          "fetch",
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            const previous = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
            process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
            try {
              return await nativeFetch(input, init);
            } finally {
              if (previous === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
              else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previous;
            }
          },
        );
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
        const points = [{
          attemptId: source.remoteAttemptId,
          resultId: source.remoteResultId,
          pointSignature: source.pointSignature,
        }];
        x.state.push = false;
        await expect(
          prepareClosedFrameImageCustody(
            x.db,
            f.executionId,
            root,
            points,
            AbortSignal.timeout(30_000),
          ),
        ).rejects.toThrow(/403/);
        await expect(readFile(join(root, source.path))).resolves.toEqual(frameBytes);
        const [notRegistered] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM registered_worker_frame_images WHERE execution_id=${f.executionId}::uuid`,
        );
        expect(notRegistered!.n).toBe(0);
        x.state.push = true;
        const prepared = await prepareClosedFrameImageCustody(
          x.db,
          f.executionId,
          root,
          points,
          AbortSignal.timeout(30_000),
        );
        expect(prepared).toHaveLength(1);
        const receipt = prepared[0]!;
        expect(receipt.source).toEqual(source);
        expect(receipt.object.objectKey).toBe(
          `worker-frame-images/v1/sha256/${source.sha256.slice(0, 2)}/${source.sha256}`,
        );
        expect(Array.from(x.cloud.objects.keys())).toContain(receipt.object.objectKey);
        expect((await readWorkerFrameImageCustody(x.db, source)).object).toEqual(receipt.object);
        const verified = await verifyWorkerFrameImageCustody(x.db, receipt);
        expect(verified.sourceSha256).toBe(receipt.sourceSha256);
        const frameBearerOnly = await nativeFetch(
          `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/frame-images/${frameId}`,
          {
            method: "PUT",
            headers: {
              authorization: `Bearer ${x.token}`,
              "content-type": "image/png",
              [FRAME_IMAGE_SOURCE_HEADER]: frameImageSourceHeader(source),
            },
            body: frameBytes,
          },
        );
        expect(frameBearerOnly.status).toBe(401);
        await frameBearerOnly.body?.cancel();
        x.state.fetch = false;
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
        expect((await readWorkerFrameImageCustody(x.db, source)).object).toEqual(receipt.object);
        expect((await verifyWorkerFrameImageCustody(x.db, receipt)).sourceSha256).toBe(receipt.sourceSha256);
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
        const readsBeforeDeniedFetch = x.cloud.state.reads;
        const pushOnlyReceipt = await nativeFetch(
          `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/frame-images/${frameId}/receipt`,
          { headers: x.frameHeaders },
        );
        expect(pushOnlyReceipt.status).toBe(403);
        await pushOnlyReceipt.body?.cancel();
        const pushOnlyVerify = await nativeFetch(
          `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/frame-images/${frameId}/verify`,
          {
            method: "POST",
            headers: { ...x.frameHeaders, "content-type": "application/json" },
            body: JSON.stringify({ sourceSha256: receipt.sourceSha256, generation: receipt.object.generation, challengeId: randomUUID() }),
          },
        );
        expect(pushOnlyVerify.status).toBe(403);
        await pushOnlyVerify.body?.cancel();
        const pushOnlyRestore = await nativeFetch(
          `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/frame-images/${frameId}`,
          { headers: x.frameHeaders },
        );
        expect(pushOnlyRestore.status).toBe(403);
        await pushOnlyRestore.body?.cancel();
        expect(x.cloud.state.reads).toBe(readsBeforeDeniedFetch);
        x.state.fetch = true;
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
        const retiredFrameProof = await prepareWorkerRetirementFrameImages(x.db, f.executionId, {
          rows: [{
            id: frameId,
            result_id: source.remoteResultId,
            result_attempt_id: source.remoteAttemptId,
            storage_key: source.path,
            mime_type: source.mimeType,
            sha256: source.sha256,
            byte_size: source.byteSize,
            engine_case_slug: source.caseSlug,
            aoa_deg: source.aoaDeg,
            field: source.field,
            role: source.role,
            metadata: { frameIndex: source.frameIndex },
          }],
          files: [{
            path: source.path.slice(`jobs/${f.executionId}/`.length),
            sha256: source.sha256,
            byteSize: source.byteSize,
          }],
          points: [{
            attemptId: source.remoteAttemptId,
            resultId: source.remoteResultId,
            pointSignature: source.pointSignature,
          }],
          prior: [receipt],
          signal: AbortSignal.timeout(30_000),
        });
        expect(retiredFrameProof).toHaveLength(1);
        expect(retiredFrameProof[0]!.readback.challengeId).toBe(retiredFrameProof[0]!.challengeId);
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
        const restored = await nativeFetch(
          `${x.base}/api/sync/v1/progressive-executions/${f.executionId}/frame-images/${frameId}`,
          { headers: x.frameHeaders },
        );
        expect(restored.status).toBe(200);
        expect(Buffer.from(await restored.arrayBuffer())).toEqual(frameBytes);
        expect(restored.headers.get("x-gcs-generation")).toBe(receipt.object.generation);
        expect(x.cloud.pins.every((generation) => generation === x.cloud.generation)).toBe(true);
        expect([
          ...(await x.db.execute(
            sql`SELECT to_jsonb(m)::text AS row FROM result_media m WHERE m.result_attempt_id=${f.attemptId}::uuid ORDER BY m.id`,
          )),
        ]).toEqual(mediaBefore);
        expect([
          ...(await x.db.execute(
            sql`SELECT to_jsonb(a)::text AS row FROM solver_evidence_artifacts a WHERE a.result_attempt_id=${f.attemptId}::uuid ORDER BY a.id`,
          )),
        ]).toEqual(artifactsBefore);
        const [custody] = await x.db.execute(
          sql`SELECT count(*)::int AS n FROM registered_worker_frame_images WHERE execution_id=${f.executionId}::uuid`,
        );
        expect(custody!.n).toBe(1);
        await expect(
          x.db.transaction(async (tx) => {
            await tx.execute(sql`UPDATE registered_worker_frame_images
              SET original_path=original_path||'.changed' WHERE execution_id=${f.executionId}::uuid`);
          }),
        ).rejects.toThrow(/immutable/);
      } finally {
        vi.unstubAllGlobals();
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);


it("locks the exact epoch then campaign before settlement rows and compares the complete owner again", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const priorEpochs =
    await client.sql`SELECT id FROM calculation_epochs WHERE current`;
  const x = await committedCustodyFixture();
  const blocker = createClient({ max: 1 }),
    observer = createClient({ max: 1 });
  const transaction = x.db.transaction.bind(x.db);
  let release = deferred(),
    holding: Promise<unknown> | undefined;
  try {
    const source = x.sources[0]!;
    const uploaded = await x.put(source, x.originals.bytes[0]);
    expect(uploaded.status).toBe(200);
    const receipt = (await uploaded.json()) as OriginalMediaCustodyReceipt;
    const snapshot = async () => [
      ...(await x.db.execute(sql`
      SELECT to_jsonb(m) AS row FROM registered_worker_original_media m
      WHERE execution_id=${source.executionId}::uuid ORDER BY remote_media_id
    `)),
    ];
    const original = await snapshot();
    for (const mode of [
      "epoch",
      "campaign",
      "changed",
      "epoch-changed",
      "deadline",
    ] as const) {
      for (const kind of [
        "uploadReceipt",
        "uploadVerify",
        "restore",
      ] as const) {
        const now = performance.now.bind(performance);
        let offset = 0;
        const clock =
          mode === "deadline"
            ? vi
                .spyOn(performance, "now")
                .mockImplementation(() => now() + offset)
            : undefined;
        release = deferred();
        const ready = deferred(),
          advance = deferred(),
          advanced = deferred();
        let blockerPid = 0,
          ownerPid = 0;
        holding = blocker.db.transaction(async (tx) => {
          await tx.execute(sql`SET LOCAL statement_timeout='5s'`);
          const [session] = await tx.execute(
            sql`SELECT pg_backend_pid() AS pid`,
          );
          blockerPid = Number(session!.pid);
          const epochFirst =
            mode === "epoch" || mode === "epoch-changed" || mode === "deadline";
          if (epochFirst)
            await tx.execute(sql`SELECT id FROM calculation_epochs
              WHERE id=${x.envelope.scope.epochId}::uuid FOR UPDATE`);
          else {
            await tx.execute(sql`SELECT id FROM calculation_epochs
              WHERE id=${x.envelope.scope.epochId}::uuid FOR SHARE`);
            await tx.execute(sql`SELECT id FROM sim_campaigns
              WHERE id=${x.campaign}::uuid FOR UPDATE`);
          }
          ready.resolve();
          await advance.promise;
          // NOWAIT makes the old inversion fail deterministically: a reader
          // waiting on either ancestor must own none of these descendant rows.
          if (epochFirst)
            await tx.execute(sql`SELECT id FROM sim_campaigns
              WHERE id=${x.campaign}::uuid FOR UPDATE NOWAIT`);
          await tx.execute(sql`
            SELECT attempt.token FROM progressive_cfd_attempts attempt
            JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
            JOIN progressive_work work ON work.id=unit.work_id
            JOIN progressive_generations generation ON generation.id=work.generation_id
            WHERE attempt.sim_job_id=${source.executionId}::uuid
            ORDER BY unit.ordinal,unit.id FOR UPDATE OF generation,work,unit,attempt NOWAIT
          `);
          await tx.execute(sql`SELECT id FROM sim_jobs
            WHERE id=${source.executionId}::uuid FOR UPDATE NOWAIT`);
          if (mode === "changed")
            await tx.execute(
              sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${x.campaign}::uuid`,
            );
          if (mode === "epoch-changed")
            await tx.execute(
              sql`UPDATE calculation_epochs SET current=false WHERE id=${x.envelope.scope.epochId}::uuid`,
            );
          advanced.resolve();
          await release.promise;
        });
        // Observe early fixture errors without leaving an unhandled rejection.
        void holding.catch(() => {});
        await Promise.race([
          ready.promise,
          holding.then(() => {
            throw Error("Missing ancestor lock");
          }),
        ]);
        const transactions = vi
          .spyOn(x.db, "transaction")
          .mockImplementation((run) =>
            transaction(async (tx) => {
              const [session] = await tx.execute(
                sql`SELECT pg_backend_pid() AS pid`,
              );
              ownerPid = Number(session!.pid);
              return run(tx);
            }),
          );
        const reads = x.cloud.state.reads,
          uploads = x.cloud.state.uploads;
        const request =
          kind === "uploadReceipt"
            ? x.uploadReceipt(source)
            : kind === "uploadVerify"
              ? x.uploadVerify(receipt)
              : fetch(x.url(source), { headers: x.headers });
        void request.catch(() => {});
        try {
          await expect
            .poll(
              async () => {
                if (!ownerPid) return [];
                const [row] =
                  await observer.sql`SELECT pg_blocking_pids(${ownerPid}) AS blockers`;
                return row!.blockers;
              },
              { timeout: 1_500, interval: 5 },
            )
            .toContain(blockerPid);
          advance.resolve();
          await Promise.race([
            advanced.promise,
            holding.then(() => {
              throw Error("Missing descendant locks");
            }),
          ]);
          if (mode === "deadline") offset = kind === "restore" ? 15_001 : 8_001;
          release.resolve();
          await holding;
          const response = await request;
          expect(response.status).toBe(
            mode === "changed" || mode === "epoch-changed"
              ? 409
              : mode === "deadline"
                ? 503
                : 200,
          );
          if (response.status === 200 && kind === "restore") {
            expect(Buffer.from(await response.arrayBuffer())).toEqual(
              x.originals.bytes[0],
            );
          } else {
            const body = await response.json();
            if (response.status === 200) {
              expect(body.sourceSha256).toBe(receipt.sourceSha256);
              expect(body.object.generation).toBe(receipt.object.generation);
            }
          }
          expect(transactions).toHaveBeenCalledTimes(1); // Authority drift is never replayed.
          expect(x.cloud.state.reads - reads).toBe(
            kind === "uploadReceipt" ? 0 : 1,
          );
          expect(x.cloud.state.uploads).toBe(uploads);
        } finally {
          advance.resolve();
          release.resolve();
          await Promise.allSettled([holding, request]);
          transactions.mockRestore();
          clock?.mockRestore();
          await x.db.execute(
            sql`UPDATE sim_campaigns SET status='completed' WHERE id=${x.campaign}::uuid`,
          );
          await x.db.execute(
            sql`UPDATE calculation_epochs SET current=true WHERE id=${x.envelope.scope.epochId}::uuid`,
          );
        }
        expect(await snapshot()).toEqual(original);
      }
    }
  } finally {
    release.resolve();
    await Promise.allSettled([holding]);
    await x.app.close();
    await Promise.all([blocker.sql.end(), observer.sql.end()]);
    await client.sql`UPDATE calculation_epochs SET current=false WHERE current`;
    for (const epoch of priorEpochs)
      await client.sql`UPDATE calculation_epochs SET current=true WHERE id=${epoch.id}`;
  }
}, 30_000);

it("replays only aborted pre-action PostgreSQL deadlock victims within the original retry bound", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const priorEpochs =
    await client.sql`SELECT id FROM calculation_epochs WHERE current`;
  const x = await committedCustodyFixture();
  const blocker = createClient({ max: 1 }),
    observer = createClient({ max: 1 });
  const transaction = x.db.transaction.bind(x.db);
  const recheckOwner = custody.recheckOriginalMediaCustody;
  let holding: Promise<unknown> | undefined;
  try {
    for (const [index, mode] of [
      "transient",
      "changed",
      "permanent",
    ].entries()) {
      const source = x.sources[index]!;
      const txids: string[] = [],
        failures: string[] = [];
      let attempts = 0;
      const recheck = vi
        .spyOn(custody, "recheckOriginalMediaCustody")
        .mockImplementation(async (...args) => {
          attempts++;
          if (attempts === 1 || mode === "permanent") {
            const db = args[0],
              ready = deferred();
            // Emulate an older caller that already owns a descendant. The real
            // PostgreSQL cycle must abort this owner check, not a protected write.
            await db.execute(sql`SET LOCAL deadlock_timeout='50ms'`);
            await db.execute(sql`SELECT id FROM registered_remote_solvers
            WHERE id=${source.solverId}::uuid FOR SHARE`);
            holding = blocker.db.transaction(async (tx) => {
              await tx.execute(sql`SET LOCAL deadlock_timeout='10s'`);
              await tx.execute(sql`SET LOCAL statement_timeout='5s'`);
              await tx.execute(sql`SELECT id FROM calculation_epochs
              WHERE id=${x.envelope.scope.epochId}::uuid FOR SHARE`);
              await tx.execute(
                sql`SELECT id FROM sim_campaigns WHERE id=${x.campaign}::uuid FOR UPDATE`,
              );
              ready.resolve();
              await tx.execute(sql`SELECT id FROM registered_remote_solvers
              WHERE id=${source.solverId}::uuid FOR UPDATE`);
              if (mode === "changed")
                await tx.execute(
                  sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${x.campaign}::uuid`,
                );
            });
            void holding.catch(() => {});
            await Promise.race([
              ready.promise,
              holding.then(() => {
                throw Error("Missing deadlock peer");
              }),
            ]);
          }
          return recheckOwner(...args);
        });
      const writes = vi.spyOn(custody, "recordOriginalMediaCustody");
      const transactions = vi
        .spyOn(x.db, "transaction")
        .mockImplementation(async (run) => {
          let pid = 0;
          try {
            return await transaction(async (tx) => {
              const [row] = await tx.execute(
                sql`SELECT pg_backend_pid() AS pid,txid_current()::text AS txid`,
              );
              pid = Number(row!.pid);
              txids.push(String(row!.txid));
              return run(tx);
            });
          } catch (error) {
            if ((error as { code?: string }).code === "40P01") {
              failures.push("40P01");
              const [session] =
                await observer.sql`SELECT state,xact_start FROM pg_stat_activity WHERE pid=${pid}`;
              expect(session).toMatchObject({
                state: "idle",
                xact_start: null,
              });
              await holding;
            }
            throw error;
          }
        });
      const reads = x.cloud.state.reads,
        uploads = x.cloud.state.uploads;
      const started = performance.now();
      try {
        const response = await x.put(source, x.originals.bytes[index]);
        expect(response.status).toBe(
          mode === "transient" ? 200 : mode === "changed" ? 409 : 503,
        );
        await response.body?.cancel();
        expect(performance.now() - started).toBeLessThan(8_000);
        expect(transactions).toHaveBeenCalledTimes(
          mode === "permanent" ? 3 : 2,
        );
        expect(new Set(txids).size).toBe(txids.length);
        expect(failures).toHaveLength(mode === "permanent" ? 3 : 1);
        expect(writes).toHaveBeenCalledTimes(mode === "transient" ? 1 : 0);
        expect(x.cloud.state.reads - reads).toBe(1);
        expect(x.cloud.state.uploads - uploads).toBe(1);
        const rows = await x.db
          .execute(sql`SELECT source_sha256 FROM registered_worker_original_media
          WHERE execution_id=${source.executionId}::uuid AND remote_media_id=${source.mediaId}::uuid`);
        expect(rows).toHaveLength(mode === "transient" ? 1 : 0);
      } finally {
        recheck.mockRestore();
        writes.mockRestore();
        transactions.mockRestore();
        await Promise.allSettled([holding]);
        await x.db.execute(
          sql`UPDATE sim_campaigns SET status='completed' WHERE id=${x.campaign}::uuid`,
        );
      }
    }
    const source = x.sources[0]!;
    for (const failure of ["write", "commit"] as const) {
      const error = Object.assign(
        Error("test deadlock-shaped action failure"),
        { code: "40P01" },
      );
      const transactions = vi.spyOn(x.db, "transaction");
      const write = vi.spyOn(custody, "recordOriginalMediaCustody");
      if (failure === "write") write.mockRejectedValueOnce(error);
      else
        transactions.mockImplementationOnce(async (run) => {
          await transaction(run);
          throw error; // An uncertain commit is never replayed, regardless of SQLSTATE.
        });
      try {
        const response = await x.put(source, x.originals.bytes[0]);
        expect(response.status).toBe(503);
        await response.body?.cancel();
        expect(transactions).toHaveBeenCalledTimes(1);
        expect(write).toHaveBeenCalledTimes(1);
      } finally {
        transactions.mockRestore();
        write.mockRestore();
      }
    }
  } finally {
    await Promise.allSettled([holding]);
    await x.app.close();
    await Promise.all([blocker.sql.end(), observer.sql.end()]);
    await client.sql`UPDATE calculation_epochs SET current=false WHERE current`;
    for (const epoch of priorEpochs)
      await client.sql`UPDATE calculation_epochs SET current=true WHERE id=${epoch.id}`;
  }
}, 30_000);
