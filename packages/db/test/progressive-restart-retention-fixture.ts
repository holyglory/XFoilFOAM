import { sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { createServer } from "node:http";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import { EngineClient, type EngineCoveredStripJobResponse } from "../../engine-client/src";
import {
  readBoundProgressiveRawArchive,
  type ProgressiveEvidenceCustodyReceipt,
} from "../src/progressive-evidence-custody";
import {
  solverEvidenceArchives,
  solverEvidenceArtifactMembers,
  solverEvidenceArtifacts,
  solverEvidenceBlobs,
  syncBrokeredEvidenceUploads,
} from "../src/schema";
import type { ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { reclaimProgressiveRestartState } from "../../../apps/sweeper/src/progressive-restart-retention";
import { registeredWorkerArchiveOwner } from "../src/registered-worker-archive-owner";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "../src/progressive-checkpoint-authority";

export function brokeredRetentionMetadata(
  signed: { receipt: ProgressiveEvidenceCustodyReceipt; receiptHmac: string },
  evidenceBase: string,
): Record<string, string> {
  // Match evidence_runtime.py's actual writer and checksum serialization,
  // including Python float spelling and escaped Unicode, rather than a JS copy.
  return JSON.parse(
    execFileSync(
      "python3",
      [
        "-c",
        `
import hashlib, json, sys
data = json.load(sys.stdin)
signed = data['signed']
source = signed['receipt']['source']
auth = dict(schemaVersion=1, jobId=source['engineJobId'], caseSlug=source['engineCaseSlug'], evidenceBase=data['base'], **signed)
ack = dict(schemaVersion=1, state='hub_progressive_custody', authorization=auth, registeredAt='2026-11-17T00:00:00Z')
intent = dict(schemaVersion=1, kind='brokered-local-evidence-reclaim-intent', authorization=auth,
  paths=[dict(name='engine_evidence.tar.zst', kind='file', byteSize=500, entryCount=1, treeSha256='c'*64)], plannedPathCount=1, plannedBytes=500)
completed = dict(schemaVersion=1, state='complete', authorization=auth,
  intentSha256=hashlib.sha256(json.dumps(intent, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
  deletedPaths=['engine_evidence.tar.zst'], bytesDeleted=500)
print(json.dumps({name:json.dumps(value, sort_keys=True, indent=2)+'\\n' for name,value in [
  ('brokered_hub_binding.database.json',ack), ('brokered_local_reclaim.intent.json',intent), ('brokered_local_reclaim.json',completed)]}))
`,
      ],
      {
        input: JSON.stringify({ signed, base: evidenceBase }),
        encoding: "utf8",
      },
    ),
  );
}

export async function rawArchiveMemberFixture(
  db: DB,
  receipt: ProgressiveEvidenceCustodyReceipt,
) {
  // Transaction-local copies permit corrupt historical shapes without disabling
  // canonical ownership/immutability guards or changing persistent evidence.
  for (const name of [
    "solver_evidence_artifacts",
    "solver_evidence_artifact_members",
    "solver_evidence_archives",
    "solver_evidence_blobs",
    "sync_brokered_evidence_uploads",
  ]) {
    await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)} ON COMMIT DROP
      AS TABLE public.${sql.identifier(name)} WITH NO DATA`);
  }
  const canonical = {
    resultId: randomUUID(),
    resultAttemptId: randomUUID(),
    artifactId: randomUUID(),
    archiveId: randomUUID(),
  };
  const manifestId = randomUUID();
  const fileId = randomUUID();
  const blobId = randomUUID();
  const boundAt = new Date(receipt.boundAt);
  const { source, remote, brokeredUploadId } = receipt;
  const owner = {
    resultId: canonical.resultId,
    resultAttemptId: canonical.resultAttemptId,
    airfoilId: randomUUID(),
  };
  await db.insert(solverEvidenceArtifacts).values([
    { ...owner, id: canonical.artifactId, kind: "engine_bundle",
      storageKey: remote.objectKey, mimeType: "application/zstd",
      sha256: remote.storedSha256, byteSize: remote.storedByteSize },
    { ...owner, id: manifestId, kind: "manifest",
      storageKey: `${remote.objectKey}.manifest`, mimeType: "application/json",
      sha256: remote.manifestSha256, byteSize: remote.manifestByteSize },
    { ...owner, id: fileId, kind: "log",
      storageKey: `${remote.objectKey}.log`, mimeType: "text/plain",
      sha256: "a".repeat(64), byteSize: 64 },
  ]);
  await db.insert(solverEvidenceBlobs).values({
    id: blobId, backend: "gcs", compression: "zstd", mimeType: "application/zstd",
    bucket: remote.bucket, objectKey: remote.objectKey, generation: remote.generation,
    crc32c: remote.crc32c, sha256: remote.storedSha256, byteSize: remote.storedByteSize,
    uncompressedTarSha256: remote.tarSha256, uncompressedTarByteSize: remote.tarByteSize,
    verifiedAt: boundAt,
  });
  await db.insert(solverEvidenceArchives).values({
    id: canonical.archiveId, resultId: canonical.resultId,
    resultAttemptId: canonical.resultAttemptId, sourceArtifactId: canonical.artifactId,
    blobId, state: "current",
  });
  await db.insert(syncBrokeredEvidenceUploads).values({
    ...remote, id: brokeredUploadId, idempotencyKey: randomUUID(),
    promiseId: source.promiseId, promisePointId: randomUUID(), solverId: source.solverId,
    sourceInstanceId: "restart-retention-fixture", remoteResultId: source.remoteResultId,
    remoteResultAttemptId: source.remoteResultAttemptId, engineJobId: source.engineJobId,
    engineCaseSlug: source.engineCaseSlug, aoaDeg: source.aoaDeg,
    canonicalResultId: canonical.resultId, canonicalResultAttemptId: canonical.resultAttemptId,
    canonicalArtifactId: canonical.artifactId, state: "bound", boundAt, verifiedAt: boundAt,
  });
  await db.insert(solverEvidenceArtifactMembers).values([
    { archiveId: canonical.archiveId, artifactId: manifestId, memberPath: "evidence_manifest.json" },
    { archiveId: canonical.archiveId, artifactId: fileId, memberPath: "solver.log" },
  ]);
  const checkManifest = vi.fn((manifest: Pick<
    ProgressiveEvidenceCustodyReceipt["remote"],
    "manifestSha256" | "manifestByteSize"
  >) => {
    expect(manifest).toEqual({
      manifestSha256: remote.manifestSha256,
      manifestByteSize: remote.manifestByteSize,
    });
  });
  return {
    fileId, manifestId, canonical, checkManifest,
    expected: { remote, canonical, boundAt: boundAt.toISOString() },
    read: (connection: DB = db) => readBoundProgressiveRawArchive(
      connection, source, canonical, brokeredUploadId, checkManifest,
    ),
  };
}

export async function verifyProgressiveRestartRetention(
  db: DB,
  executionId: string,
) {
  const rollback = new Error("Restore isolated restart retention fixture");
  let restoreFetch: (() => void) | undefined;
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const owner = await registeredWorkerArchiveOwner(connection, executionId);
      let checkpointHeld = false;
      const originalFetch = globalThis.fetch;
      const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
        if (String(input) !== `${owner.baseUrl}/progressive-executions/${executionId}/historical-raw-archives/retention-owner?checkpoint=v1`)
          return originalFetch(input, init);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(owner.authToken);
        return Response.json(checkpointHeld ? { code: "progressive_checkpoint_retained" } : {
          version: 1, executionId, solverId: owner.envelope.solverId, promiseId: owner.envelope.promiseId,
          assignmentSignature: owner.envelope.contentSignature, historicalRaw: false,
        }, { status: checkpointHeld ? 409 : 200, headers: { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } });
      });
      restoreFetch = () => fetcher.mockRestore();
      const stripCoveredJob = vi.fn(async (): Promise<EngineCoveredStripJobResponse> => ({
        job_id: executionId,
        covered_strip_version: 1,
        unknown_entries: [],
        bytes_freed: 8192,
        files_removed: 3,
        kept_case_state: false,
      }));
      const before = await connection.execute(
        sql`SELECT sequence,content_signature FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`,
      );
      await connection.execute(
        sql`UPDATE sweeper_state SET disk_admission_blocked=false WHERE id=1`,
      );
      expect(
        await reclaimProgressiveRestartState(
          connection,
          { stripCoveredJob },
          executionId,
        ),
      ).toEqual({ stripped: 0, bytesFreed: 0 });
      expect(stripCoveredJob).not.toHaveBeenCalled();
      await connection.execute(
        sql`UPDATE sweeper_state SET disk_admission_blocked=true WHERE id=1`,
      );
      const [original] = await connection.execute(
        sql`SELECT status,engine_job_id FROM sim_jobs WHERE id=${executionId}::uuid`,
      );
      for (const state of ["pending", "submitted", "running", "ingesting"]) {
        await connection.execute(
          sql`UPDATE sim_jobs SET status=${state}::sim_job_status WHERE id=${executionId}::uuid`,
        );
        expect(
          await reclaimProgressiveRestartState(
            connection,
            { stripCoveredJob },
            executionId,
          ),
        ).toEqual({ stripped: 0, bytesFreed: 0 });
      }
      await connection.execute(
        sql`UPDATE sim_jobs SET status=${original.status}::sim_job_status,engine_job_id='foreign' WHERE id=${executionId}::uuid`,
      );
      expect(
        await reclaimProgressiveRestartState(
          connection,
          { stripCoveredJob },
          executionId,
        ),
      ).toEqual({ stripped: 0, bytesFreed: 0 });
      await connection.execute(
        sql`UPDATE sim_jobs SET engine_job_id=${original.engine_job_id},ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${executionId}::uuid`,
      );
      expect(
        await reclaimProgressiveRestartState(
          connection,
          { stripCoveredJob },
          executionId,
        ),
      ).toEqual({ stripped: 0, bytesFreed: 0 });
      expect(stripCoveredJob).not.toHaveBeenCalled();
      await connection.execute(
        sql`UPDATE sim_jobs SET ingest_lease_expires_at=NULL WHERE id=${executionId}::uuid`,
      );
      // The registered job is otherwise fully eligible and has a signed final report.
      // A source-bound plan owns native files even while its after-read is pending.
      const audit = { retainedReportSequence: String(before[before.length - 1].sequence) };
      for (const [field, plan] of [
        ["closedProgressiveFiles", { complete: true, outcome: "duplicate-files" }],
        ["closedProgressiveFiles", { complete: false, automaticVerification: { state: "awaiting-readback" } }],
        ["closedProgressiveSiblingFiles", { complete: true, preservedSolver: { directory: "cases/foil/transient_a1" } }],
        ["historicalRawFiles", { complete: true, outcome: "historical-raw-files" }],
      ] as const) {
        const inventory = { audit, [field]: plan };
        await connection.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(inventory)}::jsonb
          WHERE id=${executionId}::uuid`);
        expect(await reclaimProgressiveRestartState(connection, { stripCoveredJob }, executionId))
          .toEqual({ stripped: 0, bytesFreed: 0 });
        const [guarded] = await connection.execute(sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${executionId}::uuid`);
        expect(guarded).toMatchObject({ stripped_at: null, strip_report: inventory });
      }
      expect(stripCoveredJob).not.toHaveBeenCalled();
      const previousStrip = { audit, no_op: true, marker_path: "previous-engine-marker" };
      await connection.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(previousStrip)}::jsonb
        WHERE id=${executionId}::uuid`);
      checkpointHeld = true;
      expect(await reclaimProgressiveRestartState(connection, { stripCoveredJob }, executionId))
        .toMatchObject({ stripped: 0, bytesFreed: 0, error: expect.stringContaining("HTTP 409") });
      expect(stripCoveredJob).not.toHaveBeenCalled();
      checkpointHeld = false;
      expect(
        await reclaimProgressiveRestartState(
          connection,
          { stripCoveredJob },
          executionId,
        ),
      ).toEqual({ stripped: 1, bytesFreed: 8192 });
      expect(stripCoveredJob).toHaveBeenCalledOnce();
      expect(stripCoveredJob).toHaveBeenCalledWith(
        executionId,
        { keep_case_state: false },
        { timeoutMs: 30000 },
      );
      const [saved] = await connection.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${executionId}::uuid`);
      expect(saved.strip_report).toEqual({ audit, ...(await stripCoveredJob.mock.results[0].value) });
      expect(
        await reclaimProgressiveRestartState(
          connection,
          { stripCoveredJob },
          executionId,
        ),
      ).toEqual({ stripped: 0, bytesFreed: 0 });
      expect(stripCoveredJob).toHaveBeenCalledOnce();
      // Exercise the real selector, ownership checks, engine HTTP client and
      // database acknowledgement with the custody established by this fixture.
      await connection.execute(
        sql`UPDATE sim_jobs SET stripped_at=NULL WHERE id=${executionId}::uuid`,
      );
      const [custody] =
        await connection.execute(sql`SELECT receipt,point_content_signature FROM progressive_worker_archive_receipts
        WHERE sim_job_id=${executionId}::uuid`);
      const signed = custody.receipt as {
        receipt: ProgressiveEvidenceCustodyReceipt;
        receiptHmac: string;
      };
      const [latest] =
        await connection.execute(sql`SELECT public.resolve_progressive_report(to_jsonb(progressive_worker_reports.*)) AS report FROM progressive_worker_reports
        WHERE sim_job_id=${executionId}::uuid ORDER BY sequence DESC LIMIT 1`);
      const report = latest.report as unknown as ProgressiveRemoteReport;
      const point = report
        .result!.polars.flatMap((polar) => [
          ...polar.points,
          ...(polar.attempts ?? []),
        ])
        .find(
          (point) => point.case_slug === signed.receipt.source.engineCaseSlug,
        )!;
      const manifest = point.evidence_artifacts!.find(
        (artifact) => artifact.kind === "manifest",
      )!;
      const base = manifest.path.slice(0, -"/evidence_manifest.json".length);
      const directory = `cases/${point.case_slug}/${base}`;
      const files = brokeredRetentionMetadata(signed, base);
      const originalFiles = { ...files };
      const retainedReport = {
        job_id: executionId,
        covered_strip_version: 1,
        kept_case_state: false,
        bytes_freed: 0,
        files_removed: 0,
        unknown_entries: Object.keys(files).map(
          (name) => `${directory}/${name}`,
        ),
      } satisfies EngineCoveredStripJobResponse;
      const requests: string[] = [];
      const server = createServer(async (request, response) => {
        requests.push(`${request.method} ${request.url}`);
        response.setHeader("content-type", "application/json");
        if (
          request.method === "POST" &&
          request.url === `/jobs/${executionId}/strip-covered-v1`
        ) {
          const chunks = [];
          for await (const chunk of request) chunks.push(Buffer.from(chunk));
          if (
            Buffer.concat(chunks).toString() !==
            JSON.stringify({ keep_case_state: false })
          ) {
            response.statusCode = 400;
            response.end("{}");
          } else response.end(JSON.stringify(retainedReport));
          return;
        }
        const prefix = `/jobs/${executionId}/files/${directory}/`;
        const body =
          request.method === "GET" && request.url?.startsWith(prefix)
            ? files[request.url.slice(prefix.length)]
            : undefined;
        response.statusCode = body === undefined ? 404 : 200;
        response.end(body ?? "{}");
      });
      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
      const address = server.address() as { port: number };
      const engine = new EngineClient(`http://127.0.0.1:${address.port}`);
      const evidence = () =>
        connection.execute(sql`
        WITH retained AS (
        SELECT 'result' AS kind,to_jsonb(row) AS value FROM results row WHERE sim_job_id=${executionId}::uuid
        UNION ALL SELECT 'attempt',to_jsonb(row) FROM result_attempts row WHERE sim_job_id=${executionId}::uuid
        UNION ALL SELECT 'artifact',to_jsonb(row) FROM solver_evidence_artifacts row WHERE sim_job_id=${executionId}::uuid
        UNION ALL SELECT 'media',to_jsonb(row) FROM result_media row WHERE result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid))
        SELECT * FROM retained ORDER BY kind,value::text
      `);
      try {
        const retainedBefore = await evidence();
        expect(retainedBefore.length).toBeGreaterThan(0);
        await connection.execute(
          sql`DELETE FROM progressive_worker_archive_reclaims WHERE sim_job_id=${executionId}::uuid`,
        );
        expect(
          await reclaimProgressiveRestartState(connection, engine, executionId),
        ).toEqual({ stripped: 0, bytesFreed: 0 });
        await connection.execute(sql`INSERT INTO progressive_worker_archive_reclaims
          (sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
          VALUES (${executionId}::uuid,${custody.point_content_signature},clock_timestamp(),500)`);
        files["brokered_local_reclaim.json"] = originalFiles[
          "brokered_local_reclaim.json"
        ].replace(/"intentSha256": "[a-f0-9]+"/, '"intentSha256": "corrupt"');
        expect(
          await reclaimProgressiveRestartState(connection, engine, executionId),
        ).toEqual({ stripped: 0, bytesFreed: 0 });
        files["brokered_local_reclaim.json"] =
          originalFiles["brokered_local_reclaim.json"];
        expect(
          await reclaimProgressiveRestartState(connection, engine, executionId),
        ).toEqual({ stripped: 1, bytesFreed: 0 });
        const [saved] = await connection.execute(
          sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${executionId}::uuid`,
        );
        expect(saved.stripped_at).not.toBeNull();
        expect(saved.strip_report).toEqual({ ...retainedReport, audit });
        const calls = requests.length;
        expect(
          await reclaimProgressiveRestartState(connection, engine, executionId),
        ).toEqual({ stripped: 0, bytesFreed: 0 });
        expect(requests).toHaveLength(calls);
        expect(
          requests.filter((request) => request.startsWith("POST")),
        ).toEqual(Array(3).fill(`POST /jobs/${executionId}/strip-covered-v1`));
        expect(files).toEqual(originalFiles);
        expect(await evidence()).toEqual(retainedBefore);
      } finally {
        server.closeAllConnections();
        await new Promise<void>((resolve, reject) =>
          server.close((error) => (error ? reject(error) : resolve())),
        );
      }
      expect(
        await connection.execute(
          sql`SELECT sequence,content_signature FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`,
        ),
      ).toEqual(before);
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  } finally { restoreFetch?.(); }
}
