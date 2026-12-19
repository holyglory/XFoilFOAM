import Fastify from "fastify";
import type { FastifyRequest, FastifyReply } from "fastify";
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
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { sql } from "drizzle-orm";
import { createClient, type DB } from "@aerodb/db";
import {
  originalMediaSourceHeader,
  ORIGINAL_MEDIA_SOURCE_HEADER,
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
import { ResultMediaObjectStore } from "../../sweeper/src/media-object-store";
import { originalMediaCloudFixture } from "./original-media-cloud-fixture";
import {
  putWorkerOriginalMediaCustody,
  verifyWorkerOriginalMediaCustody,
  readWorkerOriginalMediaCustody,
} from "../../sweeper/src/original-media-custody-client";
import {
  putWorkerFrameImageCustody,
  readWorkerFrameImageCustody,
  verifyWorkerFrameImageCustody,
  prepareWorkerRetirementFrameImages,
  workerFrameImageSource,
} from "../../sweeper/src/frame-image-custody-client";
import { prepareWorkerRetirementOriginalMedia } from "../../sweeper/src/worker-retirement-original-media";
import { verifyRetirementMediaConsumer } from "./worker-retirement-media-consumer-fixture";
import { registerRetentionOwnerRead } from "../src/registered-retention-owner";

const client = createClient({ max: 1 });
const sha = (bytes: string | Buffer) =>
  createHash("sha256").update(bytes).digest("hex");
beforeAll(() =>
  expect(process.env.ORIGINAL_MEDIA_CUSTODY_DISPOSABLE_DB).toBe("1"),
);
afterAll(() => client.sql.end());
afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

async function fixture(f: ArchiveFixture, nativeWorkerIds = false) {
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
    VALUES(${envelope.scope.generationId}::uuid,${envelope.scope.targetId},${attempt!.simulation_preset_revision_id}::uuid,ARRAY[0]::double precision[],'{}')`);
  await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
    VALUES(${work}::uuid,${envelope.scope.generationId}::uuid,${envelope.scope.targetId},2,'complete')`);
  const unit = envelope.scope.units[0];
  await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,state)
    VALUES(${unit.unitId}::uuid,${work}::uuid,0,0,'initial','{}','fixture','fixture',900,'complete')`);
  await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,sim_job_id)
    VALUES(${unit.token}::uuid,${unit.unitId}::uuid,'fixture',clock_timestamp(),'complete',${job}::uuid)`);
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
  const state = { push: true, fetch: true };
  const authenticate = async (req: FastifyRequest, reply: FastifyReply) => {
    const header = req.headers["x-xfoilfoam-solver-token"];
    const credential =
      req.headers.authorization?.replace(/^Bearer /, "") ??
      (typeof header === "string" ? header : "");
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
    store: new ResultMediaObjectStore(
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
  const headers = { authorization: `Bearer ${token}` };
  const frameHeaders = { "x-xfoilfoam-solver-token": token };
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
      .execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,kind,field,role,storage_key,mime_type,sha256,byte_size)
      VALUES(${original.mediaId}::uuid,${original.remoteResultId}::uuid,${original.remoteAttemptId}::uuid,
        ${original.mimeType === "video/mp4" ? "video" : "image"},${x.originals.images[index]?.field ?? "pressure"},'instantaneous',
        ${original.path},${original.mimeType},${original.sha256},${original.byteSize})`);
  }
}

it("keeps all eight original media separate from scaled public media, strictly replays, freshly verifies and restores without worker files", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f);
      const root = await mkdtemp(join(tmpdir(), "original-media-worker-test-"));
      try {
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
        }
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
          { authorization: "Bearer wrong-disposable-worker" },
        );
        expect(unauthenticated.status).toBe(401);
        await unauthenticated.body?.cancel();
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
      } finally {
        await x.app.close();
        await rm(root, { recursive: true, force: true });
      }
    },
    { metadataOnlyDiagnostic: true, reportCount: 2, historyRepeats: 1 },
  );
}, 120_000);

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
        const path = join(root, source.path);
        await mkdir(dirname(path), { recursive: true });
        await writeFile(path, x.originals.bytes[0]);
        // The fixture hosts both schemas in one rollback transaction. Keep the
        // actual HTTP transport, switching only the two simulated process roles.
        const nativeFetch = globalThis.fetch;
        let requests = 0,
          replaceChallenge = false,
          replaceLocalPath = false;
        vi.stubGlobal(
          "fetch",
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            requests++;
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
                String(input).endsWith("/verify") &&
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
        const acknowledged = await readWorkerOriginalMediaCustody(x.db, source);
        expect(acknowledged.sourceSha256).toBe(receipt.sourceSha256);
        const fresh = await verifyWorkerOriginalMediaCustody(x.db, receipt);
        expect(fresh.object.generation).toBe(receipt.object.generation);
        expect(fresh.challengeId).toMatch(/^[a-f0-9-]{36}$/);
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
        vi.stubGlobal(
          "fetch",
          async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
            const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
            process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
            try {
              if (init?.method === "PUT") puts++;
              if (String(input).endsWith("/verify")) verifies++;
              if (missingReceipt && String(input).endsWith("/receipt"))
                return new Response("{}", {
                  status: 409,
                  headers: { "content-type": "application/json" },
                });
              return await nativeFetch(input, init);
            } finally {
              process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
            }
          },
        );
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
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
            await expect(run("apply")).rejects.toThrow(
              /Original media proof refused/,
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

it("refuses obsolete epochs, late stream corruption, missing recorded generations and ownership changes during readback", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  await withArchiveFixture(
    client,
    "remote",
    async (f) => {
      const x = await fixture(f),
        source = x.sources[0]!;
      try {
        await x.db.execute(
          sql`UPDATE calculation_epochs SET current=false WHERE id=${x.envelope.scope.epochId}::uuid`,
        );
        const old = await x.put(source, x.originals.bytes[0]);
        expect(old.status).toBe(409);
        await old.body?.cancel();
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
        for (const mode of ["failTail", "corrupt"] as const) {
          x.cloud.state[mode] = true;
          const invalid = await x.verify(receipt);
          expect(invalid.status).toBe(503);
          await invalid.body?.cancel();
          x.cloud.state[mode] = false;
        }
        const stored = x.cloud.objects.get(receipt.object.objectKey)!;
        stored.metadata.generation = "9007199254740993124";
        const lost = await x.put(source, x.originals.bytes[0]);
        expect(lost.status).toBe(503);
        await lost.body?.cancel();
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
        x.cloud.state.afterRead = undefined;
        await x.db.execute(
          sql`UPDATE registered_remote_solvers SET revoked_at=NULL WHERE id=${source.solverId}::uuid`,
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
        const receipt = await putWorkerFrameImageCustody(
          x.db,
          root,
          f.executionId,
          frameId,
        );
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
        const prepared = await prepareWorkerRetirementFrameImages(x.db, f.executionId, {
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
        expect(prepared).toHaveLength(1);
        expect(prepared[0]!.readback.challengeId).toBe(prepared[0]!.challengeId);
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
