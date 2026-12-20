import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { crc32c } from "@aerodb/core/result-history-storage";
import { analysisContentHash } from "../src/analysis-target";
import { readProgressiveReportArchiveText, reportTextIdentity } from "../src/progressive-report-archive";
import type { EngineClient } from "../../engine-client/src";
import type { DB } from "../src/client";
import { solverEvidenceArtifacts } from "../src/schema";
import {
  signProgressiveEvidenceCustodyReceipt,
  type ProgressiveEvidenceCustodyReceipt,
} from "../src/progressive-evidence-custody";
import { progressiveArchiveManifestBytes } from "./progressive-archive-data";
import { deliverNextProgressiveWorkerArchive } from "../../../apps/sweeper/src/remote-solver";
import { reclaimProgressiveArchives } from "../../../apps/sweeper/src/progressive-archive-reclaim";
import { recheckDeferredProgressiveArchive } from "../../../apps/sweeper/src/progressive-archive-readback-retry";
import * as registeredArchive from "@aerodb/core/registered-archive-read";
import {
  CHECKPOINT_RETENTION_CAPABILITY,
  CHECKPOINT_RETENTION_HEADER,
} from "../src/progressive-checkpoint-authority";
import * as workerArchiveOwner from "../src/registered-worker-archive-owner";
import {
  currentProgressiveReportReadTimeoutMs,
  installProgressiveReportArchiveReader,
  workerReportDeliveryReadDatabase,
  type ProgressiveReportArchiveIdentity,
} from "../src/progressive-report-reader";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import * as archiveDelivery from "../../../apps/sweeper/src/progressive-worker-archive-delivery";
import { ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT } from "../../../apps/sweeper/src/progressive-worker-read-timeout";
import {
  claimProgressiveWorkerArchive,
  nextProgressiveArchiveWakeAt,
  renewProgressiveWorkerArchiveClaim,
  settleProgressiveWorkerArchiveClaim,
} from "../../../apps/sweeper/src/progressive-worker-archive-delivery";

function sanitizedRequestPath(input: unknown): string {
  const raw =
    typeof input === "string"
      ? input
      : input instanceof URL
        ? input.toString()
        : String(input);
  try {
    return new URL(raw).pathname;
  } catch {
    return "<invalid-url>";
  }
}

function fetchMockDiagnostic(
  input: unknown,
  assertion: string,
  error: unknown,
  secrets: readonly string[] = [],
): Error {
  let detail = error instanceof Error ? error.message : String(error);
  for (const secret of secrets)
    if (secret) detail = detail.replaceAll(secret, "[redacted]");
  return new Error(
    `progressive-worker-archive-delivery-fixture ${assertion} failed at ${sanitizedRequestPath(input)}: ${detail}`,
    { cause: new Error(detail) },
  );
}

// The same immutable point can appear in several signed reports. Exercise the
// automatic claim, custody lookup and reader together, including the inverse
// case where only the unrelated sibling is large.
async function verifyRepeatedReportReclaim(
  db: DB,
  settings: Parameters<typeof reclaimProgressiveArchives>[1],
  executionId: string,
  originalText: string,
  point: string,
) {
  const rollback = new Error("Rollback repeated report associations");
  await expect(db.transaction(async (tx) => {
    const connection = tx as unknown as DB;
    const [row] = await connection.execute(sql`
      SELECT receipt FROM progressive_worker_archive_receipts
      WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${point}`);
    const { receipt } = row.receipt as { receipt: ProgressiveEvidenceCustodyReceipt };
    // Only the private copies can vary between cases. The public signed rows
    // and immutable catalog guards remain in force.
    for (const name of ["progressive_worker_evidence_attempts", "progressive_worker_hub_receipts",
      "progressive_worker_archive_receipts"]) {
      await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)}
        (LIKE public.${sql.identifier(name)} INCLUDING ALL) ON COMMIT DROP`);
    }
    const original = JSON.parse(originalText);
    const members = [5400, 5401, 5402].map((sequence, index) => {
      const report = { ...original, sequence };
      // JSON whitespace changes measured bytes without altering any evidence.
      const text = JSON.stringify(report).replace("{", "{" + " ".repeat(index === 2 ? 0 : 8 * 1024 ** 2 + index * 301));
      const proof = reportTextIdentity(text);
      const metadata = { sourceKind: "worker", kind: "report", executionId, sequence,
        contentSignature: analysisContentHash(report), reportSha256: proof.sha256, reportByteSize: proof.byteSize };
      return { ...metadata, report, line: JSON.stringify(metadata).slice(0, -1) + ',"report":' + text + '}' };
    });
    const page = gzipSync(members.map(m => m.line + "\n").join(""));
    const hash = createHash("sha256").update(page).digest("hex");
    const id = randomUUID();
    await connection.execute(sql`INSERT INTO public.progressive_report_archive_bundles
      (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
       member_count,first_sequence,last_sequence,verified_at)
      VALUES (${id}::uuid,'worker',${executionId}::uuid,'report-reader-test',
        ${`progressive-reports/v1/worker/${executionId}/${hash}.jsonl.gz`},'7',${hash},${page.length},
        ${crc32c(page)},3,5400,5402,clock_timestamp())`);
    for (const m of members) {
      await connection.execute(sql`INSERT INTO public.progressive_report_archive_members
        (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
        VALUES (${id}::uuid,'worker',${executionId}::uuid,${m.sequence},'report',${m.contentSignature},
          ${m.reportSha256},${m.reportByteSize})`);
      await connection.execute(sql`INSERT INTO pg_temp.progressive_worker_reports
        (sim_job_id,sequence,report,content_signature,acknowledged_at,archived_at,archive_bundle_id)
        VALUES (${executionId}::uuid,${m.sequence},public.progressive_report_compact_header(${JSON.stringify(m.report)}::jsonb),
          ${m.contentSignature},clock_timestamp(),clock_timestamp(),${id}::uuid)`);
    }
    const observed: Array<[number,number]> = [];
    installProgressiveReportArchiveReader({ read: async (identity) => {
      observed.push([identity.sequence, currentProgressiveReportReadTimeoutMs()]);
      return readProgressiveReportArchiveText(Readable.from([page]), identity, identity.signal);
    } });
    const [large, other, small] = members;
    for (const { target, sibling, timeout, prior, wrongPin, wrongRetained } of [
      { target: large!, timeout: 90_000 },
      { target: large!, sibling: other!, timeout: 90_000 },
      { target: small!, sibling: large!, timeout: 30_000 },
      { target: large!, sibling: other!, timeout: 30_000, wrongPin: true },
      { target: large!, sibling: other!, timeout: 30_000, wrongRetained: true },
      { target: large!, sibling: other!, timeout: 15_000, prior: "Progressive archive readback returned HTTP 503" },
    ]) {
      await connection.execute(sql`DELETE FROM pg_temp.progressive_worker_evidence_attempts`);
      await connection.execute(sql`DELETE FROM pg_temp.progressive_worker_hub_receipts`);
      await connection.execute(sql`DELETE FROM pg_temp.progressive_worker_archive_receipts`);
      for (const member of [target, sibling]) if (member) {
        await connection.execute(sql`INSERT INTO pg_temp.progressive_worker_evidence_attempts
          (sim_job_id,sequence,result_attempt_id,point_content_signature)
          VALUES (${executionId}::uuid,${member.sequence},${receipt.source.remoteResultAttemptId}::uuid,${point})`);
      }
      const retained = wrongRetained ? sibling! : target;
      await connection.execute(sql`INSERT INTO pg_temp.progressive_worker_hub_receipts
        (sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        SELECT sim_job_id,${retained.sequence},result_attempt_id,point_content_signature,
          jsonb_set(receipt,'{sequence}',to_jsonb(${retained.sequence}::bigint))
        FROM public.progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${point}`);
      const signed = signProgressiveEvidenceCustodyReceipt({ ...receipt, source: { ...receipt.source,
        progressiveEvidence: { pointContentSignature: point, sequence: target.sequence,
          reportContentSignature: wrongPin ? sibling!.contentSignature : target.contentSignature } } },
        settings.remoteSolverAuthToken);
      await connection.execute(sql`INSERT INTO pg_temp.progressive_worker_archive_receipts
        (sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES (${executionId}::uuid,${point},${receipt.brokeredUploadId}::uuid,${JSON.stringify(signed)}::jsonb)`);
      await connection.execute(sql`UPDATE progressive_worker_archive_reclaims SET attempt_count=133,
        retry_after=clock_timestamp()-interval '1 second',last_error=${prior ?? ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT}
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${point}`);
      expect(await reclaimProgressiveArchives(connection, settings, 1)).toBe(0);
      expect(observed.splice(0)).toEqual([[target.sequence,timeout]]);
      const [held] = await connection.execute(sql`SELECT completed_at,last_error,attempt_count
        FROM progressive_worker_archive_reclaims WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${point}`);
      expect(held).toMatchObject({ completed_at: null, attempt_count: 134,
        last_error: expect.stringContaining(wrongPin ? "acknowledged source report" : "readback") });
    }
    throw rollback;
  })).rejects.toBe(rollback);
}

export async function verifyProgressiveWorkerArchiveDelivery(
  db: DB,
  executionId: string,
) {
  const [originalSettings] = await db.execute(
    sql`SELECT remote_solver_enabled, remote_solver_transfer_paused FROM sync_api_settings WHERE id = 1`,
  );
  const ownedClaims: Awaited<
    ReturnType<typeof claimProgressiveWorkerArchive>
  >[] = [];
  try {
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = true, remote_solver_transfer_paused = false WHERE id = 1`,
    );
    ownedClaims.push(
      ...(await Promise.all(
        Array.from({ length: 8 }, () => claimProgressiveWorkerArchive(db)),
      )),
    );
    expect(ownedClaims.filter(Boolean)).toHaveLength(1);
    expect(ownedClaims.find(Boolean)).toMatchObject({ executionId });
  } finally {
    for (const owned of ownedClaims)
      if (owned) {
        await db.execute(sql`DELETE FROM progressive_worker_archive_deliveries WHERE sim_job_id = ${owned.executionId}::uuid
        AND point_content_signature = ${owned.pointContentSignature} AND claim_token = ${owned.token}::uuid`);
      }
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled = ${originalSettings.remote_solver_enabled},
      remote_solver_transfer_paused = ${originalSettings.remote_solver_transfer_paused} WHERE id = 1`);
  }
  const rollback = new Error("Rollback isolated archive transport fixture");
  const fetcher = vi.spyOn(globalThis, "fetch");
  const owner = vi.spyOn(workerArchiveOwner, "registeredWorkerArchiveOwner");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_enabled = false, remote_solver_transfer_paused = false WHERE id = 1`,
      );
      const [source] = await connection.execute(sql`
        SELECT retained.sequence, retained.result_attempt_id, retained.receipt, retained.point_content_signature,
          settings.remote_solver_auth_token, settings.remote_solver_registered_id, settings.upstream_base_url
        FROM progressive_worker_hub_receipts retained JOIN sync_api_settings settings ON settings.id = 1
        WHERE retained.sim_job_id = ${executionId}::uuid LIMIT 1
      `);
      await connection.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
        SELECT * FROM public.progressive_worker_reports WHERE sim_job_id=${executionId}::uuid`);
      const archived = await archiveReportFixture(connection, "worker", executionId, Number(source.sequence));
      const readerScopes: Array<"wrapped-delivery" | "ordinary-reclaim"> = [];
      const ordinaryReadTimeouts: number[] = [];
      let revokeDuringRead = false;
      const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity, readerDb: DB,
        delivery?: { deadlineAtMs: number }) => {
        // The helper must preserve the same transaction in both scopes. Delivery
        // receives its cancellable prototype wrapper, while ordinary reclaim
        // deliberately receives the original transaction outside that scope.
        expect(
          readerDb === workerReportDeliveryReadDatabase(connection),
          "archive report reader must retain the transaction identity in its current scope",
        ).toBe(true);
        if (readerDb === connection) {
          readerScopes.push("ordinary-reclaim");
          ordinaryReadTimeouts.push(currentProgressiveReportReadTimeoutMs());
          if (delivery !== undefined)
            expect(delivery.deadlineAtMs, "ordinary reclaim reader deadline").toBeGreaterThan(Date.now());
        } else {
          readerScopes.push("wrapped-delivery");
          expect(
            Object.getPrototypeOf(readerDb) === connection,
            "wrapped archive report reader must retain the transaction identity",
          ).toBe(true);
          expect(delivery?.deadlineAtMs, "wrapped delivery reader deadline").toBeGreaterThan(Date.now());
        }
        expect(identity).toMatchObject({
          sourceKind: "worker", executionId, sequence: Number(source.sequence),
          signature: archived.contentSignature, generation: "7",
          reportSha256: archived.proof.sha256, reportByteSize: archived.proof.byteSize,
        });
        if (revokeDuringRead) {
          await connection.execute(sql`UPDATE pg_temp.progressive_worker_reports SET acknowledged_at=NULL
            WHERE sim_job_id=${executionId}::uuid AND sequence=${source.sequence}`);
        }
        return archived.text;
      });
      installProgressiveReportArchiveReader({ read });
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_transfer_paused = true WHERE id = 1`,
      );
      expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      expect(await nextProgressiveArchiveWakeAt(connection)).toBeNull();
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_transfer_paused = false, remote_solver_auth_token = '' WHERE id = 1`,
      );
      expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_auth_token = ${source.remote_solver_auth_token} WHERE id = 1`,
      );
      const schedulingRollback = new Error(
        "Rollback archive queue ordering fixture",
      );
      await expect(
        connection.transaction(async (ordering) => {
          const freshSignature = createHash("sha256")
            .update(`archive-queue-${executionId}`)
            .digest("hex");
          await ordering.execute(sql`
          INSERT INTO progressive_worker_hub_receipts(sim_job_id, sequence, result_attempt_id, point_content_signature, receipt, delivered_at)
          SELECT sim_job_id, sequence, result_attempt_id, ${freshSignature},
            jsonb_set(receipt, '{pointContentSignature}', to_jsonb(${freshSignature}::text)), clock_timestamp() - interval '2 days'
          FROM progressive_worker_hub_receipts WHERE sim_job_id = ${executionId}::uuid
            AND point_content_signature = ${source.point_content_signature}
        `);
          await ordering.execute(sql`
          INSERT INTO progressive_worker_archive_deliveries(sim_job_id, point_content_signature, attempt_count, retry_after)
          VALUES (${executionId}::uuid, ${source.point_content_signature}, 1, clock_timestamp() - interval '1 minute')
        `);
          const oldest = await claimProgressiveWorkerArchive(
            ordering as unknown as DB,
          );
          expect(oldest?.pointContentSignature).toBe(
            source.point_content_signature,
          );
          await ordering.execute(sql`
          UPDATE progressive_worker_archive_deliveries SET claim_token = NULL, claim_expires_at = NULL,
            retry_after = clock_timestamp() + interval '1 minute'
          WHERE sim_job_id = ${executionId}::uuid AND point_content_signature = ${source.point_content_signature}
        `);
          const fresh = await claimProgressiveWorkerArchive(
            ordering as unknown as DB,
          );
          expect(fresh?.pointContentSignature).toBe(freshSignature);
          throw schedulingRollback;
        }),
      ).rejects.toBe(schedulingRollback);
      const [originalAttempt] = await connection.execute(sql`
        SELECT evidence_payload FROM result_attempts WHERE id = ${source.result_attempt_id}::uuid
      `);
      for (const artifacts of [null, [], [{ kind: "log" }]]) {
        await connection.execute(sql`
          UPDATE result_attempts SET evidence_payload = jsonb_set(evidence_payload, '{evidence_artifacts}', ${JSON.stringify(artifacts)}::jsonb)
          WHERE id = ${source.result_attempt_id}::uuid
        `);
        expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      }
      await connection.execute(sql`
        UPDATE result_attempts SET evidence_payload = ${JSON.stringify(originalAttempt.evidence_payload)}::jsonb
        WHERE id = ${source.result_attempt_id}::uuid
      `);
      const claim = await claimProgressiveWorkerArchive(connection);
      expect(claim).toMatchObject({
        executionId,
        resultAttemptId: source.result_attempt_id,
      });
      const nextWake = await nextProgressiveArchiveWakeAt(connection);
      expect(nextWake?.getTime()).toBeGreaterThan(Date.now() + 29 * 60 * 1000);
      const [deadline] = await connection.execute(sql`
        SELECT claim_expires_at FROM progressive_worker_archive_deliveries
        WHERE sim_job_id = ${executionId}::uuid AND point_content_signature = ${source.point_content_signature}
      `);
      expect(nextWake?.getTime()).toBe(
        (deadline.claim_expires_at instanceof Date
          ? deadline.claim_expires_at
          : new Date(String(deadline.claim_expires_at))
        ).getTime(),
      );
      expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      await expect(
        settleProgressiveWorkerArchiveClaim(connection, claim!),
      ).rejects.toThrow("custody receipt");
      await connection.execute(sql`UPDATE progressive_worker_archive_deliveries SET claim_expires_at = clock_timestamp() - interval '1 second'
        WHERE sim_job_id = ${executionId}::uuid`);
      const replacement = await claimProgressiveWorkerArchive(connection);
      expect(replacement?.token).not.toBe(claim!.token);
      const replacementState = await connection.execute(sql`SELECT * FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`);
      await expect(
        renewProgressiveWorkerArchiveClaim(connection, claim!),
      ).rejects.toThrow("lost its source claim");
      await settleProgressiveWorkerArchiveClaim(
        connection,
        claim!,
        new Error("old failure"),
      );
      expect(await connection.execute(sql`SELECT * FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`))
        .toEqual(replacementState);
      await renewProgressiveWorkerArchiveClaim(connection, replacement!);
      await settleProgressiveWorkerArchiveClaim(
        connection,
        replacement!,
        new Error("isolated retry"),
      );
      expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      const makeDue = () =>
        connection.execute(sql`UPDATE progressive_worker_archive_deliveries
        SET retry_after = clock_timestamp() - interval '1 second' WHERE sim_job_id = ${executionId}::uuid`);
      await makeDue();
      const [manifest] = await connection
        .select()
        .from(solverEvidenceArtifacts)
        .where(
          and(
            eq(
              solverEvidenceArtifacts.resultAttemptId,
              String(source.result_attempt_id),
            ),
            eq(solverEvidenceArtifacts.kind, "manifest"),
          ),
        );
      const root = process.env.MEDIA_DIR!;
      expect(
        manifest,
        "The reported manifest must survive exact attempt ingestion",
      ).toBeDefined();
      expect(root).toContain("progressive-worker-media-");
      const manifestPath = join(root, manifest.storageKey);
      await mkdir(dirname(manifestPath), { recursive: true });
      await writeFile(manifestPath, progressiveArchiveManifestBytes);
      const bundleBytes = Buffer.from(
        "isolated transport bytes; GCS verification is a test boundary",
      );
      const bundleHash = createHash("sha256").update(bundleBytes).digest("hex");
      const bundleKey = `archive-transport-${randomUUID()}.tar.zst`;
      await writeFile(join(root, bundleKey), bundleBytes);
      await connection.insert(solverEvidenceArtifacts).values({
        ...manifest,
        id: randomUUID(),
        kind: "engine_bundle",
        storageKey: bundleKey,
        mimeType: "application/zstd",
        sha256: bundleHash,
        byteSize: bundleBytes.byteLength,
        metadata: {
          uncompressedTarSha256: "d".repeat(64),
          uncompressedTarByteSize: 1500,
          zstdLevel: 3,
          bundledFileCount: 1,
          evidenceBase: "isolated-case",
        },
      });
      const uploadId = randomUUID();
      const remote = {
        bucket: "isolated-progressive-worker",
        objectKey: `solver-evidence/v1/sha256/${bundleHash.slice(0, 2)}/${bundleHash}.tar.zst`,
        generation: "9007199254740993123",
        crc32c: "ImIEBA==",
      };
      const capability = `https://storage.googleapis.com/upload/storage/v1/b/${remote.bucket}/o?uploadType=resumable&upload_id=isolated&ifGenerationMatch=0&name=${encodeURIComponent(remote.objectKey)}`;
      const archiveHubBaseUrl = canonicalRemoteHubBaseUrl(
        String(source.upstream_base_url),
      );
      const archiveBrokerUrl = `${archiveHubBaseUrl}/evidence-uploads`;
      const archiveVerifyUrl = `${archiveBrokerUrl}/${uploadId}/verify`;
      const archiveCustodyUrl = `${archiveBrokerUrl}/${uploadId}/custody`;
      const archivePolarsUrl = `${archiveHubBaseUrl}/polars`;
      let brokerRequest: Record<string, unknown>;
      let brokerVerified = false;
      let rejectReceipt = true;
      let custodyStatus = 409;
      let custodyRequests = 0;
      let uploads = 0;
      let beforeArchiveReceipt: (() => Promise<void>) | undefined;
      const canonical = {
        resultId: (source.receipt as { resultId: string }).resultId,
        resultAttemptId: (source.receipt as { resultAttemptId: string })
          .resultAttemptId,
        artifactId: randomUUID(),
        archiveId: randomUUID(),
      };
      const boundAt = new Date().toISOString();
      const brokerRequests: unknown[] = [];
      const consume = async (body: unknown) => {
        const chunks: Buffer[] = [];
        for await (const chunk of body as AsyncIterable<Buffer | string>)
          chunks.push(Buffer.from(chunk));
        return Buffer.concat(chunks);
      };
      fetcher.mockImplementation(async (input, init) => {
        const url = String(input);
        try {
          expect(init?.signal, "archive delivery request must carry a signal").toBeDefined();
          if (url === archiveBrokerUrl) {
            brokerRequest = JSON.parse(String(init?.body));
            brokerRequests.push(brokerRequest);
            expect(brokerRequest).toMatchObject({
              engineJobId: executionId,
              remoteResultAttemptId: source.result_attempt_id,
              storedSha256: bundleHash,
              storedByteSize: bundleBytes.byteLength,
            });
            return Response.json(
              brokerVerified
                ? { id: uploadId, state: "verified", remote }
                : {
                    id: uploadId,
                    state: "issued",
                    bucket: remote.bucket,
                    objectKey: remote.objectKey,
                    uploadUrl: capability,
                  },
            );
          }
          if (url === capability) {
            uploads++;
            expect(init?.method).toBe("PUT");
            expect(
              new Headers(init?.headers).has("x-xfoilfoam-solver-token"),
            ).toBe(false);
            expect(await consume(init?.body)).toEqual(bundleBytes);
            return Response.json({ generation: remote.generation });
          }
          if (url === archiveVerifyUrl) {
            expect(JSON.parse(String(init?.body))).toEqual({
              generation: remote.generation,
            });
            brokerVerified = true;
            return Response.json({ id: uploadId, state: "verified", remote });
          }
          if (url === archiveCustodyUrl) {
            expect(init?.method).toBe("POST");
            expect(JSON.parse(String(init?.body))).toEqual({});
            expect(rejectReceipt).toBe(true);
            custodyRequests++;
            if (custodyStatus === 200) return Response.json({});
            return Response.json(
              { error: "exact bound progressive custody is unavailable" },
              { status: 409 },
            );
          }
          expect(url === archivePolarsUrl, "archive delivery manifest endpoint").toBe(true);
          const bytes = await consume(init?.body);
          expect(bytes.byteLength).toBe(
            Number(new Headers(init?.headers).get("content-length")),
          );
          const sections = bytes.toString().split("\r\n\r\n");
          const payload = JSON.parse(sections[1].split("\r\n--")[0]);
          expect(bytes.includes(progressiveArchiveManifestBytes)).toBe(true);
          expect(payload.results).toHaveLength(1);
          expect(payload.results[0]).not.toHaveProperty("cl");
          expect(payload.results[0]).not.toHaveProperty("converged");
          expect(payload.results[0].progressiveArchiveOnly).toBe(true);
          expect(
            payload.results[0].evidenceArtifacts[1].remoteEvidenceUploadId,
          ).toBe(uploadId);
          const receipt: ProgressiveEvidenceCustodyReceipt = {
            schemaVersion: 1,
            kind: "hub-progressive-evidence-custody",
            source: {
              solverId: String(source.remote_solver_registered_id),
              promiseId: payload.promiseId,
              engineJobId: executionId,
              aoaDeg: payload.results[0].aoaDeg,
              engineCaseSlug: payload.results[0].engineCaseSlug,
              remoteResultId: payload.results[0].remoteResultId,
              remoteResultAttemptId: payload.results[0].remoteResultAttemptId,
              progressiveEvidence: payload.results[0].progressiveEvidence,
            },
            brokeredUploadId: uploadId,
            remote: {
              ...remote,
              storedSha256: String(brokerRequest.storedSha256),
              storedByteSize: Number(brokerRequest.storedByteSize),
              tarSha256: String(brokerRequest.tarSha256),
              tarByteSize: Number(brokerRequest.tarByteSize),
              manifestSha256: String(brokerRequest.manifestSha256),
              manifestByteSize: Number(brokerRequest.manifestByteSize),
              zstdLevel: Number(brokerRequest.zstdLevel),
              bundledFileCount: Number(brokerRequest.bundledFileCount),
            },
            canonical,
            boundAt,
          };
          await beforeArchiveReceipt?.();
          return Response.json({
            fulfilledAoas: [],
            progressiveArchiveReceipts: rejectReceipt
              ? []
              : [
                  signProgressiveEvidenceCustodyReceipt(
                    receipt,
                    String(source.remote_solver_auth_token),
                  ),
                ],
          });
        } catch (error) {
          throw fetchMockDiagnostic(input, "archive delivery fetch mock", error, [
            String(source.remote_solver_auth_token),
            capability,
          ]);
        }
      });
      const engine = {} as EngineClient;
      const cancelled = new AbortController();
      cancelled.abort(new DOMException("fixture archive delivery cancelled", "AbortError"));
      const beforeCancellation = await connection.execute(sql`SELECT * FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid`);
      await expect(deliverNextProgressiveWorkerArchive(connection, engine, { signal: cancelled.signal }))
        .rejects.toBe(cancelled.signal.reason);
      expect(await connection.execute(sql`SELECT * FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid`)).toEqual(beforeCancellation);
      expect(read).not.toHaveBeenCalled();
      expect(fetcher).not.toHaveBeenCalled();
      // Both a refused request and a successful response without a receipt
      // must retain the original bundle until the next due delivery.
      for (const [status, attempts, error] of [
        [409, 2, "Progressive archive broker custody failed (409)"],
        [200, 3, "Progressive archive import did not return exact custody"],
      ] as const) {
        custodyStatus = status;
        const restores = read.mock.calls.length;
        const validations = owner.mock.calls.length;
        expect(await deliverNextProgressiveWorkerArchive(connection, engine)).toBe(false);
        expect(read).toHaveBeenCalledTimes(restores + 1);
        expect(owner.mock.calls.length - validations).toBeGreaterThanOrEqual(4);
        const [failed] = await connection.execute(sql`SELECT attempt_count, claim_token,
          retry_after > clock_timestamp() AS delayed, last_error
          FROM progressive_worker_archive_deliveries WHERE sim_job_id = ${executionId}::uuid`);
        expect(failed).toMatchObject({
          attempt_count: attempts,
          claim_token: null,
          delayed: true,
          last_error: error,
        });
        expect(custodyRequests).toBe(attempts - 1);
        expect(uploads).toBe(1);
        expect(await connection.execute(sql`SELECT 1 FROM progressive_worker_archive_receipts
          WHERE sim_job_id = ${executionId}::uuid AND point_content_signature = ${source.point_content_signature}`)).toHaveLength(0);
        expect(await readFile(join(root, bundleKey))).toEqual(bundleBytes);
        const calls = fetcher.mock.calls.length;
        expect(await deliverNextProgressiveWorkerArchive(connection, engine)).toBe(false);
        expect(fetcher).toHaveBeenCalledTimes(calls);
        expect(read).toHaveBeenCalledTimes(restores + 1);
        await makeDue();
      }
      await connection.execute(sql`UPDATE progressive_worker_archive_deliveries
        SET retry_after=clock_timestamp()-interval '1 second', attempt_count=2,
          last_error=${ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT}
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`);
      const extendedClaim = await claimProgressiveWorkerArchive(connection);
      expect(extendedClaim).toMatchObject({
        attemptCount: 2,
        lastError: ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
      });
      expect(archiveDelivery.progressiveArchiveClaimReadTimeout(extendedClaim!)).toBe(30_000);
      await settleProgressiveWorkerArchiveClaim(
        connection,
        extendedClaim!,
        new Error(ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT),
      );
      const [extendedRetry] = await connection.execute(sql`SELECT
        extract(epoch FROM retry_after-clock_timestamp())::double precision AS seconds,
        attempt_count FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`);
      expect(extendedRetry.attempt_count).toBe(3);
      expect(extendedRetry.seconds).toBeGreaterThan(295);
      expect(extendedRetry.seconds).toBeLessThan(305);
      await makeDue();
      rejectReceipt = false;
      // Interrupt after the real DELETE has succeeded. Custody and settlement
      // must both roll back, leaving the same verified upload retryable.
      const interruption = new Error("fixture archive settlement interrupted before commit");
      const settle = settleProgressiveWorkerArchiveClaim;
      const settlement = vi.spyOn(archiveDelivery, "settleProgressiveWorkerArchiveClaim")
        .mockImplementationOnce(async (database, owned, error) => {
          expect(error).toBeUndefined();
          await settle(database, owned);
          expect(await database.execute(sql`SELECT 1 FROM progressive_worker_archive_receipts
            WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`)).toHaveLength(1);
          expect(await database.execute(sql`SELECT 1 FROM progressive_worker_archive_deliveries
            WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`)).toHaveLength(0);
          throw interruption;
        });
      try {
        expect(await deliverNextProgressiveWorkerArchive(connection, engine)).toBe(false);
        expect(settlement).toHaveBeenCalledTimes(2);
        expect(
          settlement.mock.calls[0][0] !== connection,
          "archive settlement must first use its independent transaction",
        ).toBe(true);
        expect(
          settlement.mock.calls[1][0] === connection,
          "archive settlement retry must use the caller transaction",
        ).toBe(true);
        expect(settlement.mock.calls[1][2]).toBe(interruption);
        expect(await connection.execute(sql`SELECT 1 FROM progressive_worker_archive_receipts
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`)).toHaveLength(0);
        const [retry] = await connection.execute(sql`SELECT claim_token,attempt_count,last_error,
          retry_after > clock_timestamp() AS delayed FROM progressive_worker_archive_deliveries
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`);
        expect(retry).toMatchObject({
          claim_token: null, attempt_count: 4, delayed: true, last_error: interruption.message,
        });
        expect(uploads).toBe(1);
        expect(await readFile(join(root, bundleKey))).toEqual(bundleBytes);
      } finally {
        settlement.mockRestore();
      }
      await makeDue();
      // Another lane acquires the expired token before the first sender saves
      // custody. Neither success nor its error cleanup may touch the new owner.
      let replacementClaim: Awaited<ReturnType<typeof claimProgressiveWorkerArchive>> = null;
      let newerOwner: unknown;
      const deliveryState = sql`SELECT * FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`;
      beforeArchiveReceipt = async () => {
        const [previousOwner] = await connection.execute(deliveryState);
        await connection.execute(sql`UPDATE progressive_worker_archive_deliveries
          SET claim_expires_at=clock_timestamp()-interval '1 second'
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}
            AND claim_token=${previousOwner.claim_token}::uuid`);
        replacementClaim = await claimProgressiveWorkerArchive(connection);
        expect(replacementClaim).toMatchObject({
          executionId, resultAttemptId: source.result_attempt_id, pointContentSignature: source.point_content_signature,
        });
        expect(replacementClaim!.token).not.toBe(previousOwner.claim_token);
        newerOwner = await connection.execute(deliveryState);
      };
      try {
        expect(await deliverNextProgressiveWorkerArchive(connection, engine)).toBe(false);
        expect(await connection.execute(deliveryState)).toEqual(newerOwner);
        expect(await connection.execute(sql`SELECT 1 FROM progressive_worker_archive_receipts
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`)).toHaveLength(0);
        expect(await readFile(join(root, bundleKey))).toEqual(bundleBytes);
      } finally {
        beforeArchiveReceipt = undefined;
      }
      await settleProgressiveWorkerArchiveClaim(connection, replacementClaim!, new Error("fixture replacement retry"));
      await makeDue();
      const restores = read.mock.calls.length;
      const validations = owner.mock.calls.length;
      expect(
        await deliverNextProgressiveWorkerArchive(connection, engine),
      ).toBe(true);
      expect(read).toHaveBeenCalledTimes(restores + 1);
      expect(owner.mock.calls.length - validations).toBeGreaterThanOrEqual(4);
      expect(brokerRequests).toHaveLength(5);
      for (const request of brokerRequests) expect(request).toEqual(brokerRequests[0]);
      expect(custodyRequests).toBe(2);
      expect(uploads).toBe(1);
      expect(await connection.execute(sql`SELECT 1 FROM progressive_worker_archive_receipts
        WHERE sim_job_id = ${executionId}::uuid AND point_content_signature = ${source.point_content_signature}`)).toHaveLength(1);
      expect(await claimProgressiveWorkerArchive(connection)).toBeNull();
      const settledCalls = fetcher.mock.calls.length;
      expect(await deliverNextProgressiveWorkerArchive(connection, engine)).toBe(false);
      expect(fetcher).toHaveBeenCalledTimes(settledCalls);
      expect(read).toHaveBeenCalledTimes(restores + 1);
      expect(
        await connection.execute(
          sql`SELECT 1 FROM progressive_worker_archive_deliveries WHERE sim_job_id = ${executionId}::uuid`,
        ),
      ).toHaveLength(0);
      expect(await readFile(join(root, bundleKey))).toEqual(bundleBytes);
      const [state] = await connection.execute(sql`SELECT job.status,
        (SELECT count(*)::integer FROM sync_sweep_promise_points point WHERE point.promise_id::text = job.request_payload->>'syncPromiseId' AND point.status = 'fulfilled') AS fulfilled,
        (SELECT valid_for_polar FROM result_attempts WHERE id = ${source.result_attempt_id}::uuid) AS valid
        FROM sim_jobs job WHERE job.id = ${executionId}::uuid`);
      expect(state).toEqual({
        status: "cancelled",
        fulfilled: 0,
        valid: false,
      });
      const wrappedSendReadCount = readerScopes.length;
      expect(readerScopes.length, "wrapped archive send must read its report").toBeGreaterThan(0);
      expect(readerScopes.slice(0, wrappedSendReadCount).every((scope) => scope === "wrapped-delivery"),
        "archive send report reads must stay inside the delivery scope").toBe(true);
      const [settings] = await connection.execute(
        sql`SELECT upstream_base_url FROM sync_api_settings WHERE id=1`,
      );
      const reclaimSettings = {
        upstreamBaseUrl: String(settings.upstream_base_url),
        remoteSolverAuthToken: String(source.remote_solver_auth_token),
        remoteSolverRegisteredId: String(source.remote_solver_registered_id),
      };
      const reclaimHubBaseUrl = canonicalRemoteHubBaseUrl(
        reclaimSettings.upstreamBaseUrl,
      );
      const reclaimDownloadUrl = new URL(
        `/api/sync/v1/evidence-uploads/${uploadId}/download`,
        reclaimHubBaseUrl,
      ).toString();
      const engineControlPlaneToken =
        "isolated-progressive-reclaim-control";
      const engineReclaimUrl = `${(
        process.env.ENGINE_URL ?? "http://localhost:8000"
      ).replace(/\/+$/, "")}/internal/evidence-uploads/reclaim`;
      let corruptReadback = true;
      let stealClaim = false;
      let pauseOwnedClaim = false;
      let engineReclaims = 0;
      let historical = true;
      let registerDuringRead = false;
      const [assigned] = await connection.execute(sql`SELECT request_payload->'remoteProgressiveExecution' AS envelope
        FROM sim_jobs WHERE id=${executionId}::uuid`);
      const assignment = assigned.envelope as {contentSignature: string; solverId: string; promiseId: string};
      const [ownership] = await connection.execute(sql`
        SELECT settings.upstream_base_url AS settings_base,
          promise.source_base_url AS promise_base,
          job.request_payload->>'upstreamBaseUrl' AS job_base,
          promise.registered_solver_id::text AS promise_solver,
          job.request_payload#>>'{remoteProgressiveExecution,solverId}' AS envelope_solver,
          job.request_payload#>>'{remoteProgressiveExecution,promiseId}' AS envelope_promise,
          job.request_payload->>'syncPromiseId' AS job_promise,
          promise.id::text AS promise_id
        FROM sim_jobs job
        JOIN sync_sweep_promises promise ON promise.id::text=job.request_payload->>'syncPromiseId'
        JOIN sync_api_settings settings ON settings.id=1
        WHERE job.id=${executionId}::uuid
      `);
      expect(
        {
          settingsBase: ownership?.settings_base,
          promiseBase: ownership?.promise_base,
          jobBase: ownership?.job_base,
          promiseSolver: ownership?.promise_solver,
          envelopeSolver: ownership?.envelope_solver,
          envelopePromise: ownership?.envelope_promise,
          jobPromise: ownership?.job_promise,
          promiseId: ownership?.promise_id,
        },
        "progressive archive registered DB fallback identity",
      ).toEqual({
        settingsBase: reclaimSettings.upstreamBaseUrl,
        promiseBase: reclaimSettings.upstreamBaseUrl,
        jobBase: reclaimSettings.upstreamBaseUrl,
        promiseSolver: reclaimSettings.remoteSolverRegisteredId,
        envelopeSolver: assignment.solverId,
        envelopePromise: assignment.promiseId,
        jobPromise: assignment.promiseId,
          promiseId: assignment.promiseId,
      });
      const previousControlToken = process.env.ENGINE_CONTROL_PLANE_TOKEN;
      process.env.ENGINE_CONTROL_PLANE_TOKEN =
        "isolated-progressive-reclaim-control";
      fetcher.mockImplementation(async (input, init) => {
        const url = String(input);
        try {
          expect(init?.redirect, "registered archive request redirect policy").toBe("error");
          const retentionOwnerUrl = `${reclaimHubBaseUrl}/progressive-executions/${executionId}/historical-raw-archives/retention-owner`;
          const checkpointRetentionOwnerUrl = `${retentionOwnerUrl}?checkpoint=${CHECKPOINT_RETENTION_CAPABILITY}`;
          if (url === retentionOwnerUrl || url === checkpointRetentionOwnerUrl) {
            const headers = new Headers(init?.headers);
            expect(
              headers.get("x-xfoilfoam-solver-token") === reclaimSettings.remoteSolverAuthToken,
              "registered retention-owner authentication header",
            ).toBe(true);
            expect(headers.get("accept"), "registered retention-owner accept header").toBe("application/json");
            expect(headers.get("accept-encoding"), "registered retention-owner encoding header").toBe("identity");
            return Response.json({version:1,executionId,solverId:assignment.solverId,promiseId:assignment.promiseId,
              assignmentSignature:assignment.contentSignature,historicalRaw:historical}, {
              headers: url === checkpointRetentionOwnerUrl
                ? {[CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY}
                : undefined,
            });
          }
          if (url === reclaimDownloadUrl) {
            if (registerDuringRead) historical=true;
            if (pauseOwnedClaim) {
              await connection.execute(
                sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`,
              );
            }
            if (stealClaim) {
              await connection.execute(sql`UPDATE progressive_worker_archive_reclaims SET claim_token=${randomUUID()}::uuid,
                claim_expires_at=clock_timestamp()+interval '30 minutes' WHERE sim_job_id=${executionId}::uuid`);
            }
            const headers = new Headers(init?.headers);
            expect(
              headers.get("x-xfoilfoam-solver-token") === reclaimSettings.remoteSolverAuthToken,
              "registered archive download authentication header",
            ).toBe(true);
            expect(headers.get("accept"), "registered archive download accept header").toBe("application/zstd");
            expect(headers.get("accept-encoding"), "registered archive download encoding header").toBe("identity");
            return new Response(bundleBytes, {
              headers: {
                "content-type": "application/zstd",
                "content-length": String(bundleBytes.length),
                "x-content-sha256": bundleHash,
                "x-gcs-generation": corruptReadback ? "wrong" : remote.generation,
              },
            });
          }
          expect(url === engineReclaimUrl, "engine evidence reclaim endpoint").toBe(true);
          expect(init?.method, "engine evidence reclaim method").toBe("POST");
          expect(
            new Headers(init?.headers).get("authorization") === `Bearer ${engineControlPlaneToken}`,
            "engine evidence reclaim authorization header",
          ).toBe(true);
          const payload = JSON.parse(String(init?.body));
          expect(payload).toMatchObject({
            jobId: executionId,
            evidenceBase: "isolated-case",
            receipt: {
              kind: "hub-progressive-evidence-custody",
              source: { engineJobId: executionId },
            },
          });
          expect(payload.receipt).not.toHaveProperty("promisePointState");
          engineReclaims += 1;
          return Response.json({
            state: "complete",
            bytes_freed: 1234,
            evidence_base: "isolated-case",
            verification: "hub-signed-progressive-custody+local-archive+intent",
          });
        } catch (error) {
          throw fetchMockDiagnostic(input, "archive reclaim fetch mock", error, [
            reclaimSettings.remoteSolverAuthToken,
            engineControlPlaneToken,
          ]);
        }
      });
      try {
        await connection.execute(
          sql`UPDATE sim_jobs SET status='running' WHERE id=${executionId}::uuid`,
        );
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        expect(engineReclaims).toBe(0);
        await connection.execute(
          sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${executionId}::uuid`,
        );
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        const [protectedOriginal] = await connection.execute(sql`SELECT completed_at,last_error FROM progressive_worker_archive_reclaims
          WHERE sim_job_id=${executionId}::uuid`);
        expect(protectedOriginal).toMatchObject({completed_at:null,last_error:"Historical raw gateway owns this execution"});
        expect(readerScopes.slice(wrappedSendReadCount),
          "ordinary reclaim must restore its own report exactly once outside delivery").toEqual(["ordinary-reclaim"]);
        expect(ordinaryReadTimeouts).toEqual([15_000]);
        expect(engineReclaims).toBe(0);
        const due = () => connection.execute(sql`UPDATE progressive_worker_archive_reclaims SET retry_after=clock_timestamp()-interval '1 second'
          WHERE sim_job_id=${executionId}::uuid`);
        historical=false; corruptReadback=false; registerDuringRead=true;
        await due();
        expect(await reclaimProgressiveArchives(connection,reclaimSettings,1)).toBe(0);
        expect(engineReclaims).toBe(0);
        expect((await connection.execute(sql`SELECT completed_at,last_error FROM progressive_worker_archive_reclaims
          WHERE sim_job_id=${executionId}::uuid`))[0]).toMatchObject({completed_at:null,last_error:"Historical raw gateway owns this execution"});
        historical=false; registerDuringRead=false; corruptReadback=true;
        await due();
        expect(await reclaimProgressiveArchives(connection,reclaimSettings,1)).toBe(0);
        const [refused] = await connection.execute(
          sql`SELECT attempt_count,last_error,completed_at FROM progressive_worker_archive_reclaims WHERE sim_job_id=${executionId}::uuid`,
        );
        expect(refused).toMatchObject({
          attempt_count: 3,
          completed_at: null,
          last_error: expect.stringContaining("readback"),
        });
        expect(engineReclaims).toBe(0);
        await connection.execute(sql`UPDATE progressive_worker_archive_reclaims SET attempt_count=1,
          retry_after=clock_timestamp()-interval '1 second',last_error=${ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT}
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.point_content_signature}`);
        const beforeExtendedRead = ordinaryReadTimeouts.length;
        expect(await reclaimProgressiveArchives(connection,reclaimSettings,1)).toBe(0);
        expect(ordinaryReadTimeouts).toHaveLength(beforeExtendedRead + 1);
        expect(ordinaryReadTimeouts.at(-1)).toBe(30_000);
        try {
          await verifyRepeatedReportReclaim(connection, reclaimSettings, executionId, archived.text,
            String(source.point_content_signature));
        } finally {
          installProgressiveReportArchiveReader({ read });
        }
        expect(engineReclaims).toBe(0);
        let priorReads = fetcher.mock.calls.length;
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        expect(fetcher.mock.calls.length).toBe(priorReads);
        const target = {jobId:executionId,pointSignature:String(source.point_content_signature),uploadId,attemptCount:10};
        await connection.execute(sql`UPDATE progressive_worker_archive_reclaims SET attempt_count=10,
          retry_after=clock_timestamp()+interval '4 hours',last_error='Progressive archive readback returned HTTP 503'
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${target.pointSignature}`);
        corruptReadback = false;
        expect((await recheckDeferredProgressiveArchive(connection,target,AbortSignal.timeout(6000))).status).toBe("rescheduled");
        // Retry timing is exercised by the reader's HTTP suite. This database
        // fixture consumes its terminal, authenticated admission response.
        const message = JSON.stringify({code:"sync_capacity_busy", retryAfterMs:1000});
        const terminalBusy = vi.spyOn(registeredArchive, "readRegisteredArchive").mockResolvedValueOnce(
          new Response(message,{status:503,headers:{"content-type":"application/json","content-length":String(message.length),"retry-after":"1"}}));
        try {
          expect(await reclaimProgressiveArchives(connection,reclaimSettings,1)).toBe(0);
          expect(terminalBusy).toHaveBeenCalledOnce();
        } finally {
          terminalBusy.mockRestore();
        }
        const [capacity] = await connection.execute(sql`SELECT attempt_count,completed_at,last_error,claim_token,
          extract(epoch from retry_after-clock_timestamp())::float8 AS delay FROM progressive_worker_archive_reclaims
          WHERE sim_job_id=${executionId}::uuid`);
        expect(capacity).toMatchObject({attempt_count:11,completed_at:null,claim_token:null,last_error:"Registered archive admission remains busy (HTTP 503)"});
        expect(Number(capacity.delay)).toBeGreaterThan(20);
        expect(Number(capacity.delay)).toBeLessThanOrEqual(30);
        expect(engineReclaims).toBe(0);
        const [ack] = await connection.execute(sql`SELECT acknowledged_at::text AS stamp FROM pg_temp.progressive_worker_reports
          WHERE sim_job_id=${executionId}::uuid AND sequence=${source.sequence}`);
        expect(ack.stamp).toBeTruthy();
        const beforeRevocation = readerScopes.length;
        revokeDuringRead = true;
        await due();
        expect(await reclaimProgressiveArchives(connection, reclaimSettings, 1)).toBe(0);
        expect(readerScopes.slice(beforeRevocation)).toEqual(["ordinary-reclaim"]);
        expect((await connection.execute(sql`SELECT completed_at,last_error,claim_token FROM progressive_worker_archive_reclaims
          WHERE sim_job_id=${executionId}::uuid`))[0]).toMatchObject({
          completed_at: null, claim_token: null, last_error: "Progressive archive report association changed during verification",
        });
        expect(engineReclaims).toBe(0);
        revokeDuringRead = false;
        await connection.execute(sql`UPDATE pg_temp.progressive_worker_reports SET acknowledged_at=${ack.stamp}::timestamptz
          WHERE sim_job_id=${executionId}::uuid AND sequence=${source.sequence}`);
        priorReads = fetcher.mock.calls.length;
        await connection.execute(
          sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`,
        );
        await connection.execute(
          sql`UPDATE progressive_worker_archive_reclaims SET retry_after=clock_timestamp()-interval '1 second' WHERE sim_job_id=${executionId}::uuid`,
        );
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        expect(fetcher.mock.calls.length).toBe(priorReads);
        await connection.execute(
          sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false WHERE id=1`,
        );
        stealClaim = true;
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        expect(engineReclaims).toBe(0);
        const [stolen] = await connection.execute(
          sql`SELECT claim_token,completed_at FROM progressive_worker_archive_reclaims WHERE sim_job_id=${executionId}::uuid`,
        );
        expect(stolen.claim_token).not.toBeNull();
        expect(stolen.completed_at).toBeNull();
        stealClaim = false;
        pauseOwnedClaim = true;
        await connection.execute(
          sql`UPDATE progressive_worker_archive_reclaims SET claim_expires_at=clock_timestamp()-interval '1 second' WHERE sim_job_id=${executionId}::uuid`,
        );
        await connection.execute(
          sql`UPDATE progressive_worker_archive_reclaims SET retry_after=clock_timestamp()-interval '1 second' WHERE sim_job_id=${executionId}::uuid`,
        );
        const beforeSuccess = readerScopes.length;
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(1);
        expect(readerScopes.slice(beforeSuccess)).toEqual(["ordinary-reclaim"]);
        const [reclaimed] = await connection.execute(
          sql`SELECT completed_at IS NOT NULL AS complete,reclaimed_bytes,claim_token FROM progressive_worker_archive_reclaims WHERE sim_job_id=${executionId}::uuid`,
        );
        expect(reclaimed).toMatchObject({
          complete: true,
          reclaimed_bytes: "1234",
          claim_token: null,
        });
        expect(
          await reclaimProgressiveArchives(connection, reclaimSettings, 1),
        ).toBe(0);
        expect(engineReclaims).toBe(1);
        const [reference] = await connection.execute(
          sql`SELECT remote_download_url,availability,metadata FROM remote_asset_references WHERE local_storage_key=${bundleKey}`,
        );
        expect(reference, "stored remote archive reference identity").toMatchObject({
          remote_download_url: reclaimDownloadUrl,
          availability: "remote_only",
          metadata: {
            source: "remote-solver-hub",
            authMode: "remote_solver_token",
            hubBaseUrl: reclaimHubBaseUrl,
            registeredSolverId: reclaimSettings.remoteSolverRegisteredId,
            brokeredUploadId: uploadId,
            generation: remote.generation,
          },
        });
        expect(await readFile(join(root, bundleKey))).toEqual(bundleBytes);
      } finally {
        if (previousControlToken === undefined)
          delete process.env.ENGINE_CONTROL_PLANE_TOKEN;
        else process.env.ENGINE_CONTROL_PLANE_TOKEN = previousControlToken;
      }
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  } finally {
    installProgressiveReportArchiveReader(null);
    owner.mockRestore();
    fetcher.mockRestore();
  }
}
