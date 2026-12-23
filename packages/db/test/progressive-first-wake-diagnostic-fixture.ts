import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { crc32c } from "../../core/src/result-history-storage";
import { analysisContentHash } from "../src/analysis-target";
import { FIRST_WAKE_POLICY } from "../src/progressive-first-wake";
import { activateFirstWake, disableFirstWake, FirstWakeRefused, previewFirstWake,
  type FirstWakeScope } from "../src/progressive-first-wake-policy";
import { observeFirstWake } from "../src/progressive-first-wake-observer";
import { issueProgressiveRemoteDiagnosticReceipts } from "../src/progressive-remote-diagnostic-receipts";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import type { ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { reportTextIdentity } from "../src/progressive-report-archive";
import { enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, previewRegisteredShortWorkOnly } from "../src/registered-short-work-only";
import { executeFirstWakeOperator, installFirstWakeOperatorReports, parseFirstWakeOperator }
  from "../../../apps/sweeper/src/first-wake-operator-cli";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

// Called only inside the isolated pilot rollback. Compact the actual signed
// ingestion output, then exercise the production verifier with a local SDK seam.
async function archive(db: DB, executionId: string) {
  const sources = await db.execute<{ sequence: number; content_signature: string; text: string }>(sql`
    SELECT sequence::int,content_signature,public.resolve_progressive_report(to_jsonb(r))::text AS text
    FROM progressive_remote_reports r WHERE r.sim_job_id=${executionId}::uuid ORDER BY sequence`);
  expect(sources.map(s => s.sequence)).toEqual([1, 2]);
  const members = sources.map(s => ({ ...s, ...reportTextIdentity(s.text) }));
  const bytes = gzipSync(members.map(m => JSON.stringify({ kind: "report", sourceKind: "remote", executionId,
    sequence: m.sequence, contentSignature: m.content_signature, reportSha256: m.sha256, reportByteSize: m.byteSize })
    .slice(0, -1) + ',"report":' + m.text + '}\n').join(""));
  const id = randomUUID(), bucket = "isolated-first-wake", key = "test/" + id + ".jsonl.gz";
  const generation = "9007199254740993";
  await db.execute(sql`INSERT INTO progressive_report_archive_bundles
    (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
      member_count,first_sequence,last_sequence,verified_at,archive_format)
    VALUES(${id}::uuid,'remote',${executionId}::uuid,${bucket},${key},${generation},
      ${createHash("sha256").update(bytes).digest("hex")},${bytes.length},${crc32c(bytes)},2,1,2,clock_timestamp(),'jsonl')`);
  await db.execute(sql`INSERT INTO progressive_report_archive_members
    (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
    VALUES ${sql.join(members.map(m => sql`(${id}::uuid,'remote',${executionId}::uuid,${m.sequence},'report',
      ${m.content_signature},${m.sha256},${m.byteSize})`), sql`,`)}`);
  await pilotFixture.shadow(db, "progressive_remote_reports");
  for (const m of members) await db.execute(sql`UPDATE progressive_remote_reports SET
    report=public.progressive_report_compact_header(${m.text}::jsonb),archive_bundle_id=${id}::uuid,
    archived_at=clock_timestamp(),result_payload_hash=NULL WHERE sim_job_id=${executionId}::uuid AND sequence=${m.sequence}`);
  let reads = 0, truncated = false;
  const storage = {
    bucket(name: string) {
      expect(name).toBe(bucket);
      return { file(objectKey: string, pin: { generation: string }) {
        expect([objectKey, pin.generation]).toEqual([key, generation]);
        const interceptors: { request: (options: { uri: string }) => { qs: { generation: string } } }[] = [];
        return { interceptors, createReadStream() {
          reads++;
          expect(interceptors[0].request({ uri: key }).qs.generation).toBe(generation);
          return Readable.from([truncated ? bytes.subarray(0, -1) : bytes]);
        } };
      } };
    },
  } as unknown as Parameters<typeof installFirstWakeOperatorReports>[0];
  return { id, bucket, storage, reads: () => reads, truncate: (value: boolean) => { truncated = value; } };
}

export async function verifyFirstWakeDiagnosticClosure(db: DB, envelope: ProgressiveRemoteExecutionEnvelope,
  digest: string, windowId: string, current: FirstWakeScope, next: FirstWakeScope, heartbeat: () => Promise<void>) {
  const { solverId, promiseId, scope: { executionId } } = envelope;
  const result = progressiveRemoteEvidenceResult(envelope);
  result.mesh_recovery_version = 3;
  result.state = "failed";
  const polar = result.polars[0], seconds = 12.460264451801777;
  polar.reynolds = polar.speed * polar.chord / envelope.request.fluid!.kinematic_viscosity!;
  Object.assign(polar.attempts![0], { case_slug: "c" + String(polar.chord).replace(".", "p") + "_u30",
    cl: null, cd: null, cm: null, method_key: "openfoam.rans", fidelity: "rans", error: "Isolated solver failure",
    failure_disposition: "hard_solver", solver_active_seconds: seconds, evidence_artifacts: [] });
  const first: ProgressiveRemoteReport = { version: 1, solverId, promiseId, executionId,
    assignmentSignature: envelope.contentSignature, sequence: 1, result: null, stopProof: null,
    status: { job_id: executionId, state: "running", phase: "solving_rans", message: "solving rans",
      completed_cases: 0, total_cases: 1, engine: result.engine } };
  const last: ProgressiveRemoteReport = { ...first, sequence: 2, result,
    status: { ...first.status, state: "failed", completed_cases: 1,
      solver_budget_progress: { version: 1, job_id: executionId, observed_at: new Date().toISOString(),
        cases: [{ aoa_deg: 0, speed: polar.speed, chord: polar.chord, solver_active_seconds: seconds,
          solver_running: false, limit_seconds: 900 }] } },
    stopProof: { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true, namespace_verified: true,
      remaining: [], observed_at: new Date().toISOString(), error: null, fence: "terminal_result",
      ownership_basis: "recorded_execution_namespace" } };
  await pilotFixture.deliver(db, envelope, [first, last]);
  expect(await issueProgressiveRemoteDiagnosticReceipts(db, executionId)).toMatchObject([
    { version: 2, failureKind: "hard_solver", sequence: 2, reportContentSignature: analysisContentHash(last) },
  ]);
  expect(await settleProgressiveRemoteJob(db, executionId)).toMatchObject({ kind: "settled", counts: { gaps: 1 } });
  const state = () => db.execute(sql`SELECT u.state,a.outcome,j.status,j.engine_state,p.status AS promise
    FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
    JOIN sim_jobs j ON j.id=a.sim_job_id JOIN sync_sweep_promises p ON p.id=${promiseId}::uuid
    WHERE a.sim_job_id=${executionId}::uuid`);
  const failed = { outcome: "failed", status: "failed", engine_state: "failed", promise: "cancelled" };
  expect(await state()).toEqual([{ state: "gap", ...failed }]);
  await disableFirstWake(db, digest, solverId);
  await heartbeat();
  await endRegisteredShortWorkOnly(db, solverId, windowId);
  const review = (tx = db) => previewFirstWake(tx, next, digest);
  const refuse = (p: Promise<unknown>) => expect(p).rejects.toBeInstanceOf(FirstWakeRefused);
  await refuse(review());
  const transport = await archive(db, executionId);
  await refuse(review());
  const priorEnv = process.env;
  const uninstall = await installFirstWakeOperatorReports(transport.storage);
  try {
    process.env = { ...priorEnv, AIRFOILFOAM_EVIDENCE_BUCKET: "foreign-bucket" };
    await refuse(review());
    expect(transport.reads()).toBe(0);
    process.env.AIRFOILFOAM_EVIDENCE_BUCKET = transport.bucket;
    transport.truncate(true);
    await refuse(review());
    transport.truncate(false);
    const protectedState = async () => analysisContentHash(await db.execute(sql`SELECT to_jsonb(a) AS attempt,to_jsonb(u) AS unit,
      to_jsonb(dr) AS receipt,to_jsonb(rp) AS observation,to_jsonb(c) AS claim
      FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_first_wake_claims c ON c.attempt_token=a.token
      JOIN progressive_cfd_runtime_progress rp ON rp.attempt_token=a.token
      JOIN progressive_remote_diagnostic_receipts dr ON dr.sim_job_id=a.sim_job_id WHERE a.sim_job_id=${executionId}::uuid`));
    const gap = await review();
    // The existing, separate completion-retry operator may already have
    // moved the gap to pending. A follow-up cannot change or spend that debt.
    await pilotFixture.pending(db, envelope, true);
    expect(await state()).toEqual([{ state: "pending", ...failed }]);
    await refuse(activateFirstWake(db, next, gap.reviewSha256, digest));
    const before = await protectedState();
    const compact = await review();
    // Exercise both representations produced by real report retention.
    const [settled] = await db.execute<{ status: unknown }>(sql`UPDATE progressive_remote_reports
      SET report=public.progressive_settled_status_header(report)
      WHERE sim_job_id=${executionId}::uuid AND sequence=1 RETURNING report->'status' AS status`);
    expect(settled.status).toEqual({ job_id: executionId, state: "running", total_cases: 1, completed_cases: 0 });
    await refuse(activateFirstWake(db, next, compact.reviewSha256, digest));
    transport.truncate(true);
    await refuse(review());
    transport.truncate(false);
    const reviewed = await review();
    expect(reviewed.reviewSha256).not.toBe(compact.reviewSha256);
    const command = parseFirstWakeOperator(["preview", "--scope-file", "private.json", "--predecessor-review-sha256", digest]);
    expect(await executeFirstWakeOperator(db, command, next)).toEqual(reviewed);
    expect(reviewed.review.predecessor).toMatchObject({ reviewSha256: digest, windowId, claimed: 1 });
    await refuse(previewFirstWake(db, current, digest));
    const activate = (tx = db) => activateFirstWake(tx, next, reviewed.reviewSha256, digest);
    await pilotFixture.rollback(db, "missing diagnostic", async tx => {
      await pilotFixture.shadow(tx, "progressive_remote_diagnostic_receipts");
      await tx.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
      await refuse(review(tx));
      await refuse(activate(tx));
    });
    await pilotFixture.rollback(db, "compact header contradicts restored report", async tx => {
      await tx.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,completed_cases}','1'::jsonb)
        WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "partial status matches neither approved header", async tx => {
      await tx.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,phase}','"solving_rans"'::jsonb)
        WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
      await refuse(review(tx));
      await refuse(activate(tx));
    });
    await pilotFixture.rollback(db, "terminal header cannot be reduced to the running fields", async tx => {
      await tx.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status}',jsonb_build_object(
        'job_id',${executionId}::text,'state','failed','total_cases',1,'completed_cases',1))
        WHERE sim_job_id=${executionId}::uuid AND sequence=2`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "signed receipt mismatch", async tx => {
      await pilotFixture.shadow(tx, "progressive_remote_diagnostic_receipts");
      await tx.execute(sql`UPDATE progressive_remote_diagnostic_receipts
        SET receipt=jsonb_set(receipt,'{reportContentSignature}',to_jsonb(${"b".repeat(64)}::text))`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "runtime forgery", async tx => {
      await pilotFixture.shadow(tx, "progressive_cfd_runtime_progress");
      await tx.execute(sql`UPDATE progressive_cfd_runtime_progress SET observation_signature=${"c".repeat(64)}`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "diagnostic receipt before stop", async tx => {
      await pilotFixture.shadow(tx, "progressive_remote_diagnostic_receipts");
      await tx.execute(sql`UPDATE progressive_remote_diagnostic_receipts SET receipt=
        jsonb_set(receipt,'{receivedAt}','"2001-01-01T00:00:00.000Z"'::jsonb)`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "earlier member changed", async tx => {
      await pilotFixture.shadow(tx, "progressive_report_archive_members");
      await tx.execute(sql`UPDATE progressive_report_archive_members SET report_byte_size=report_byte_size+1
        WHERE bundle_id=${transport.id}::uuid AND sequence=1`);
      await refuse(review(tx));
    });
    await pilotFixture.rollback(db, "generation replaced after preparation", async tx => {
      await pilotFixture.shadow(tx, "progressive_report_archive_bundles");
      const reads = transport.reads();
      const raced = pilotFixture.outerOperation(tx, async () => {
        expect(transport.reads()).toBe(reads + 1);
        await tx.execute(sql`UPDATE progressive_report_archive_bundles SET generation='9' WHERE id=${transport.id}::uuid`);
      });
      await refuse(activate(raced));
      expect(transport.reads()).toBe(reads + 1);
    });
    expect(await activate()).toMatchObject({ activated: true });
    expect(await activate()).toMatchObject({ activated: false });
    await heartbeat();
    const until = new Date(next.expiresAt), approvals = { firstWakeReviewSha256: reviewed.reviewSha256 };
    const plan = await previewRegisteredShortWorkOnly(db, solverId, until, FIRST_WAKE_POLICY, approvals);
    const open = () => enableRegisteredShortWorkOnly(db, solverId, until, plan.planSha256, FIRST_WAKE_POLICY, approvals);
    transport.truncate(true);
    await refuse(activate());
    await refuse(open());
    transport.truncate(false);
    expect(await open()).toMatchObject({ current: true });
    expect((await observeFirstWake(db, digest, solverId)).counts).toMatchObject({
      credited: 0, running: 0, claimed: 1, activeSeconds: seconds,
    });
    expect(await protectedState()).toBe(before);
    expect(await db.execute(sql`SELECT outcome,active_seconds FROM progressive_cfd_attempts a
      WHERE sim_job_id=${executionId}::uuid AND NOT EXISTS (SELECT FROM progressive_cfd_evidence WHERE attempt_token=a.token)
        AND NOT EXISTS (SELECT FROM results WHERE sim_job_id=a.sim_job_id)
        AND NOT EXISTS (SELECT FROM result_attempts WHERE sim_job_id=a.sim_job_id)`)).toEqual([{ outcome: "failed", active_seconds: seconds }]);
  } finally { uninstall(); process.env = priorEnv; }
}
