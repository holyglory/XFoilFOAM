import { createHash, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import {
  signProgressiveEvidenceCustodyReceipt, syncBrokeredEvidenceUploads,
  type createClient, type DB, type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import { progressiveRemoteReportInventory } from "@aerodb/db/progressive-remote-inventory";
import { withArchiveFixture } from "../../sweeper/test/progressive-report-archive-fixture";

export const processorFixtureToken = "isolated-processor-registered-owner";
export const processorControlToken = "isolated-processor-engine-control";
export const fixtureSha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");

// Deliberately include a number JS cannot represent. This peer fixture tests
// the Node envelope only; native custody/provenance validation belongs to the
// real Python peer's integration suite, never to a JSON reserialization here.
export function processorFrame() {
  const components = [Buffer.from('{"scope":"exact native bytes"}\n'),
    Buffer.from('{"proofObject":{"generation":"18446744073709551615"}}\n'),
    Buffer.from('{"mtimeNs":1797480000123456789}\n'), Buffer.from([0x28, 0xb5, 0x2f, 0xfd, 0, 0xff, 0x80, 0x0a])];
  const prefix = Buffer.alloc(24);
  prefix.write("XFP1");
  for (let i = 0; i < 3; i++) prefix.writeUInt32BE(components[i]!.length, 4 + 4 * i);
  prefix.writeBigUInt64BE(BigInt(components[3]!.length), 16);
  return Buffer.concat([prefix, ...components]);
}

/** Extend the existing rejected-evidence fixture using migrated tables, FKs,
 * report triggers and acknowledged stops. The outer fixture rolls everything
 * back; no committed authority or scientific classification is changed. */
export async function withProcessorSourceFixture(
  client: ReturnType<typeof createClient>, role: "hub" | "remote-solver", upstream: string,
  run: (f: {
    db: DB; job: string; solver: string; promise: string; upload: string; attempt: string;
    assignment: string; report: { sequence: number; contentSignature: string };
    body: {
      source: { instanceId: string; solverId: string; engineJobId: string; planSha256: string;
        readbackSha256: string; scientificSha256: string; casePath: string };
      scopeSha256: string; receiptSha256: string; generation: string; proofGeneration: string;
    };
    headers: Record<string, string>;
    snapshot: () => Promise<unknown>;
  }) => Promise<void>,
) {
  await withArchiveFixture(client, role === "hub" ? "remote" : "worker", async f => {
    const db = f.db;
    const [job] = await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${f.executionId}::uuid`);
    const [dispatch] = await db.execute(sql`SELECT envelope FROM progressive_remote_dispatches WHERE sim_job_id=${f.executionId}::uuid`);
    const envelope = (role === "hub" ? dispatch.envelope :
      (job.request_payload as { remoteProgressiveExecution: Record<string, unknown> }).remoteProgressiveExecution) as Record<string, unknown>;
    const solver = String(envelope.solverId), assignment = String(envelope.contentSignature);
    const [settings] = await db.execute(sql`SELECT instance_id::text FROM sync_api_settings WHERE id=1`);
    const instance = role === "hub" ? randomUUID() : String(settings.instance_id);
    await db.execute(sql`UPDATE registered_remote_solvers SET instance_id=${instance},
      auth_token_hash=${fixtureSha(processorFixtureToken)} WHERE id=${solver}::uuid`);
    await db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${instance},source_base_url=${upstream}
      WHERE id=${f.promiseId}::uuid`);
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_registered_id=${solver}::uuid,
      remote_solver_auth_token=${processorFixtureToken},upstream_base_url=${upstream} WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type IN ('evidence_artifacts','sweeps')`);
    if (role === "remote-solver") await db.execute(sql`UPDATE sim_jobs SET
      request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${upstream}::text) WHERE id=${f.executionId}::uuid`);
    const [attempt] = await db.execute(sql`SELECT * FROM result_attempts WHERE id=${f.attemptId!}::uuid`);
    const report = f.reports[1]!;
    const point = progressiveRemoteReportInventory(JSON.parse(report.text)).sources[0]!.point_content_signature;
    const upload = randomUUID(), artifact = randomUUID(), manifestId = randomUUID(), promisePoint = randomUUID();
    const remote = { bucket: "isolated-processor-ordinary", objectKey: "solver-evidence/v1/sha256/11/" + "1".repeat(64) + ".tar.zst",
      generation: "18446744073709551614", storedSha256: "1".repeat(64), storedByteSize: 512,
      tarSha256: "2".repeat(64), tarByteSize: 8192, manifestSha256: "3".repeat(64), manifestByteSize: 512,
      zstdLevel: 10, bundledFileCount: 2, crc32c: "AAAAAA==" };
    const canonical = { resultId: String(attempt.result_id), resultAttemptId: String(attempt.id), artifactId: artifact, archiveId: randomUUID() };
    const receipt: ProgressiveEvidenceCustodyReceipt = {
      schemaVersion: 1, kind: "hub-progressive-evidence-custody", brokeredUploadId: upload,
      source: { solverId: solver, promiseId: f.promiseId, engineJobId: f.executionId,
        remoteResultId: String(attempt.result_id), remoteResultAttemptId: String(attempt.id),
        engineCaseSlug: String(attempt.engine_case_slug), aoaDeg: Number(attempt.aoa_deg),
        progressiveEvidence: { sequence: report.sequence, reportContentSignature: report.contentSignature, pointContentSignature: point } },
      remote, canonical, boundAt: "2026-12-16T00:00:00.000Z",
    };
    const ordinaryDirectory = "cases/" + attempt.engine_case_slug + "/a0/evidence";
    if (role === "hub") {
      // Establish the ordinary upload under the real active-lease and binding
      // triggers, then close that lease before exercising the read-only route.
      await db.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
        WHERE id=${f.promiseId}::uuid`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points(id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
        SELECT ${promisePoint}::uuid,id,airfoil_id,simulation_preset_revision_id,${Number(attempt.aoa_deg)},'active'
        FROM sync_sweep_promises WHERE id=${f.promiseId}::uuid`);
      await db.insert(syncBrokeredEvidenceUploads).values({ id: upload, idempotencyKey: randomUUID(), promiseId: f.promiseId, promisePointId: promisePoint,
        solverId: solver, sourceInstanceId: instance, remoteResultId: canonical.resultId, remoteResultAttemptId: canonical.resultAttemptId,
        aoaDeg: Number(attempt.aoa_deg), engineJobId: f.executionId, engineCaseSlug: String(attempt.engine_case_slug),
        ...remote, state: "verified", verifiedAt: new Date(),
        // A completed late retry retains its earlier revocation timestamp.
        // Registered bound reads must not confuse that history with revoking the solver.
        revokedAt: new Date("2026-01-01T00:00:00Z") });
    }
    const artifactMetadata = role === "hub" ? { remoteEvidenceUploadId: upload, storageBackend: "gcs",
      bucket: remote.bucket, objectKey: remote.objectKey, generation: remote.generation, crc32c: remote.crc32c,
      tarSha256: remote.tarSha256, tarByteSize: remote.tarByteSize, manifestSha256: remote.manifestSha256,
      manifestByteSize: remote.manifestByteSize } : {};
    await db.execute(sql`INSERT INTO solver_evidence_artifacts
      (id,result_id,result_attempt_id,sim_job_id,engine_job_id,engine_case_slug,airfoil_id,kind,storage_key,mime_type,sha256,byte_size,metadata)
      VALUES(${manifestId}::uuid,${canonical.resultId}::uuid,${canonical.resultAttemptId}::uuid,${f.executionId}::uuid,${f.executionId},
        ${String(attempt.engine_case_slug)},${String(attempt.airfoil_id)}::uuid,'manifest',
        ${"jobs/" + f.executionId + "/" + ordinaryDirectory + "/evidence_manifest.json"},'application/json',${remote.manifestSha256},${remote.manifestByteSize},'{}'::jsonb),
      (${artifact}::uuid,${canonical.resultId}::uuid,${canonical.resultAttemptId}::uuid,${f.executionId}::uuid,${f.executionId},
        ${String(attempt.engine_case_slug)},${String(attempt.airfoil_id)}::uuid,'engine_bundle',
        ${role === "hub" ? remote.objectKey : "jobs/" + f.executionId + "/" + ordinaryDirectory + "/engine_evidence.tar.zst"},
        'application/zstd',${remote.storedSha256},${remote.storedByteSize},${JSON.stringify(artifactMetadata)}::jsonb)`);
    if (role === "hub") {
      await db.execute(sql`UPDATE sync_brokered_evidence_uploads SET state='bound',bound_at=clock_timestamp(),
        canonical_result_id=${canonical.resultId}::uuid,canonical_result_attempt_id=${canonical.resultAttemptId}::uuid,
        canonical_artifact_id=${artifact}::uuid WHERE id=${upload}::uuid`);
      await db.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"='2026-01-01'::timestamptz WHERE id=${f.promiseId}::uuid`);
      await db.execute(sql`UPDATE sync_sweep_promise_points SET status='expired' WHERE id=${promisePoint}::uuid`);
    }
    if (role === "remote-solver") {
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${f.executionId}::uuid,${report.sequence},${canonical.resultAttemptId}::uuid,${point})`);
      await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${f.executionId}::uuid,${report.sequence},${canonical.resultAttemptId}::uuid,${point},${JSON.stringify(canonical)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES(${f.executionId}::uuid,${point},${upload}::uuid,${JSON.stringify(signProgressiveEvidenceCustodyReceipt(receipt, processorFixtureToken))}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
        VALUES(${f.executionId}::uuid,${point},clock_timestamp(),0)`);
    }
    const witness = { version: 1, plan: "4".repeat(64), filesSha256: "5".repeat(64), files: 2, bytes: 42,
      workerInstance: instance, assignment, sources: [{ upload, directory: ordinaryDirectory, generation: remote.generation, manifest: remote.manifestSha256 }] };
    const prior = { complete: true, outcome: "duplicate-files", planSha256: witness.plan,
      scientificSha256: "6".repeat(64), files: 2, bytes: 42, verifiedArchives: 1 };
    if (role === "remote-solver") await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify({ closedWorkingFileRead: witness, closedProgressiveFiles: prior })}::jsonb
      WHERE id=${f.executionId}::uuid`);
    // Compute the pin using the deployed PostgreSQL representation, never JS JSON.
    const [pin] = await db.execute(sql`SELECT encode(sha256(convert_to(${JSON.stringify(witness)}::jsonb::text,'UTF8')),'hex') AS sha`);
    const body = { source: { instanceId: instance, solverId: solver, engineJobId: f.executionId,
      planSha256: witness.plan, readbackSha256: String(pin.sha), scientificSha256: prior.scientificSha256,
      casePath: "cases/" + attempt.engine_case_slug + "/transient_a0" },
      scopeSha256: "7".repeat(64), receiptSha256: "8".repeat(64), generation: "18446744073709551614", proofGeneration: "18446744073709551615" };
    const headers = { "x-xfoilfoam-solver-token": processorFixtureToken, "x-xfoilfoam-processor-assignment-sha256": assignment,
      "x-xfoilfoam-processor-promise-id": f.promiseId, "x-xfoilfoam-processor-ordinary-upload-id": upload,
      "x-xfoilfoam-processor-ordinary-generation": remote.generation, "x-xfoilfoam-processor-ordinary-manifest-sha256": remote.manifestSha256 };
    const snapshot = async () => {
      const state: Record<string, unknown> = {};
      for (const table of ["sim_jobs", "result_attempts", "results", "progressive_worker_reports", "progressive_remote_reports",
        "progressive_worker_archive_receipts", "progressive_worker_archive_reclaims", "progressive_historical_raw_archives"]) {
        state[table] = await db.execute(sql`SELECT to_jsonb(r) AS row FROM ${sql.identifier(table)} r
          WHERE ${sql.identifier(table === "sim_jobs" ? "id" : "sim_job_id")}=${f.executionId}::uuid ORDER BY to_jsonb(r)::text`);
      }
      state.promise = await db.execute(sql`SELECT to_jsonb(p) FROM sync_sweep_promises p WHERE id=${f.promiseId}::uuid`);
      state.upload = await db.execute(sql`SELECT to_jsonb(u) FROM sync_brokered_evidence_uploads u WHERE id=${upload}::uuid`);
      return state;
    };
    await run({ db, job: f.executionId, solver, promise: f.promiseId, upload, attempt: canonical.resultAttemptId,
      assignment, report, body, headers, snapshot });
  });
}
