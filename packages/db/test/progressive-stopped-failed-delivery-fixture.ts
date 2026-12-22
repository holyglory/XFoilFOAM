import {sharedAnchorReaderFixture} from "../../../apps/sweeper/test-support/shared-anchor-reader-fixture";
import {memoryReportObjects} from "../../../apps/sweeper/test/shared-report-object-fixture";
import {readSharedReport} from "../../../apps/sweeper/src/shared-report-archive";
import { installProgressiveReportArchiveReader, resolveStoredProgressiveReport } from "../src/progressive-report-reader";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import { createHash, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { solverPointEvidencePayload, stalledForPoint, validForPolarPoint, type PolarPoint } from "../../engine-client/src";
import type { DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { progressiveReportedPointSources, type ProgressiveRemoteReport } from "../src/progressive-remote-report";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { progressiveRemotePointProjection } from "../src/progressive-remote-point-projection";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import { resolveProgressiveRemoteEvidence } from "../src/progressive-remote-evidence";
import { readProgressiveRemoteRetention } from "../src/progressive-remote-retention";
import { claimProgressivePolarFit } from "../src/progressive-polar-cache";
import { issueProgressiveRemoteDiagnosticReceipts, recordProgressiveRemoteDiagnosticReceipt } from "../src/progressive-remote-diagnostic-receipts";
import { readProgressiveDiagnosticRecoveryTrigger } from "../src/progressive-cfd-evidence";
import { settleProgressiveCfdExecution } from "../src/progressive-cfd-settlement";
import { recordProgressiveCfdRecoveryPlans, type ProgressiveRansPromotion } from "../src/progressive-cfd-numerical-recovery";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { acknowledgeProgressiveWorkerReport, enqueueProgressiveWorkerReport } from "../src/progressive-worker-reports";
import { resultAttempts, resultMedia, solverEvidenceArtifacts, syncBrokeredEvidenceUploads } from "../src/schema";
import { releaseResultClaimsForJob } from "../src/result-claim-lifecycle";
import { refreshPolarClassificationsForJob } from "../src/polar-cache";
import { steadySchemeStatusSql } from "../src/steady-scheme";
import { readStoppedAcceptedProgressivePublication } from "../src/progressive-stopped-publication";
import { registerRoutes } from "../../../apps/api/src/routes";
import { registerVerifiedBrokeredEvidenceArchive } from "../src/brokered-evidence-archive";
import { readProgressiveEvidenceCustodyReceipt, signProgressiveEvidenceCustodyReceipt } from "../src/progressive-evidence-custody";
import type { ProgressiveRemoteEvidenceDelivery } from "../src/progressive-remote-evidence-receipts";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";
import { bindSteadyArchive, progressiveArchiveManifestBytes, progressiveArchiveManifestSha256, progressiveArchiveMembers, type SteadyArchive } from "./progressive-archive-data";
import { verifyDiagnosticWorkerDrain } from "./progressive-diagnostic-worker-drain-fixture";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { verifyConvergedUransLateStopStorage } from "../../../apps/api/test/progressive-late-stop-storage-fixture";
import { applyProgressiveRemoteProgress } from "../../../apps/sweeper/src/progressive-remote-progress";
import { settleProgressiveRemoteJob, promoteRetainedProgressiveAttempts } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { progressiveSettlementJobsSql } from "../../../apps/sweeper/src/progressive-progress-selection";
import { buildProgressiveFitRequest } from "../../../apps/sweeper/src/progressive-fitting";
import { requeueExpiredProgressiveDeliveries } from "../../../apps/sweeper/src/progressive-expired-evidence-retry";
import { deliverNextProgressiveWorkerEvidence } from "../../../apps/sweeper/src/progressive-worker-evidence-delivery";
import { resolveEngineRuntimeBuild } from "../../../apps/api/src/engine-provenance";
import { retainedAttemptContourSourceFixture, retainedContourFixtureError, verifyRetainedAttemptContourInventory } from "./retained-attempt-contours-fixture";
import type { RetainedAttemptContourReceipt } from "../src/retained-attempt-contours";

// Roll back fixture writes without replacing the original API/guard/assertion
// failure with a second assertion about the rollback sentinel.
async function withRollbackFixture(db: DB, label: string, run: (connection: DB) => Promise<void>) {
  const rollback = new Error(label);
  try {
    await db.transaction(async (transaction) => {
      await run(transaction as unknown as DB);
      throw rollback;
    });
  } catch (error) {
    if (error === rollback) return;
    throw error;
  }
  throw new Error(`Fixture did not roll back: ${label}`);
}

async function verifyLegacyFailedAttemptAck(db: DB, executionId: string) {
  const [source] = await db.execute(sql`SELECT association.*,attempt.result_id,attempt.evidence_payload,original.token
    FROM progressive_worker_evidence_attempts association JOIN result_attempts attempt ON attempt.id=association.result_attempt_id
    JOIN progressive_cfd_units unit ON unit.aoa_deg=attempt.aoa_deg
    JOIN progressive_cfd_attempts original ON original.unit_id=unit.id AND original.sim_job_id=association.sim_job_id
    WHERE association.sim_job_id=${executionId}::uuid LIMIT 1`);
  await db.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_remote_evidence_receipts
    (sim_job_id,sequence,point_content_signature,result_attempt_id,remote_result_id,remote_result_attempt_id,storage_only)
    VALUES(${executionId}::uuid,${source.sequence},${source.point_content_signature},${source.result_attempt_id}::uuid,
      ${source.result_id}::uuid,${source.result_attempt_id}::uuid,false)`);
  await db.execute(sql`INSERT INTO progressive_cfd_evidence
    (attempt_token,result_attempt_id,evidence_signature,solver_active_seconds,budget_guard_exhausted)
    VALUES(${source.token}::uuid,${source.result_attempt_id}::uuid,${analysisContentHash(source.evidence_payload)},1,false)`);
  await db.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid`);
  expect(await issueProgressiveRemoteDiagnosticReceipts(db, executionId)).toHaveLength(0);
  await withProgressiveSyncApi(db, async (app) => {
    const fetcher: typeof fetch = async (url, options) => {
      const response = await app.inject({ method: "POST", url: new URL(String(url)).pathname,
        headers: Object.fromEntries(new Headers(options?.headers)), payload: JSON.parse(String(options?.body)) });
      return new Response(response.body, { status: response.statusCode, headers: { "content-type": "application/json" } });
    };
    expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(true);
    expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(false);
  });
  const [retained] = await db.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid`);
  expect(retained.receipt).toMatchObject({ kind: "retained-progressive-attempt", resultAttemptId: source.result_attempt_id });
  expect(await db.execute(sql`SELECT sim_job_id FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
}

async function retainStoppedArchive(
  db: DB,
  delivery: ProgressiveRemoteEvidenceDelivery,
  resultAttemptId: string,
  evidenceBase?: string,
  sourceManifest?: ReturnType<typeof retainedAttemptContourSourceFixture> | SteadyArchive,
  revokedRetry = false,
) {
  const [raw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, resultAttemptId));
  const [solver] = await db.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${delivery.solverId}::uuid`);
  const [promised] = await db.execute(sql`SELECT id FROM sync_sweep_promise_points
    WHERE promise_id=${delivery.promiseId}::uuid AND aoa_deg=${delivery.aoaDeg}`);
  const uploadId = randomUUID();
  const identity = {
    bucket: "isolated-stopped-failed-custody", objectKey: `solver-evidence/v1/sha256/cc/${"c".repeat(64)}.tar.zst`,
    generation: "9007199254740993123", crc32c: "ImIEBA==", storedSha256: "c".repeat(64), storedByteSize: 500,
    tarSha256: "d".repeat(64), tarByteSize: sourceManifest ? Math.ceil(sourceManifest.manifestBytes.byteLength / 512) * 512 + 4096 : 1500,
    manifestSha256: sourceManifest?.manifestSha256 ?? progressiveArchiveManifestSha256,
    manifestByteSize: (sourceManifest?.manifestBytes ?? progressiveArchiveManifestBytes).byteLength,
    zstdLevel: 3, bundledFileCount: (sourceManifest?.memberSet ?? progressiveArchiveMembers).length - 1, verifiedAt: new Date(),
  };
  await db.execute(sql`UPDATE sync_sweep_promises SET request_payload=coalesce(request_payload,'{}'::jsonb)||
    ${JSON.stringify({ solverId: delivery.solverId })}::jsonb WHERE id=${delivery.promiseId}::uuid`);
  await db.insert(syncBrokeredEvidenceUploads).values({
    ...identity, id: uploadId, idempotencyKey: randomUUID(), state: revokedRetry ? "revoked" : "verified", promiseId: delivery.promiseId,
    ...(revokedRetry ? { verifiedAt: null, revokedAt: new Date(identity.verifiedAt.getTime() - 1000),
      sessionCancellationAcknowledgedAt: new Date(identity.verifiedAt.getTime() - 500) } : {}),
    promisePointId: String(promised.id), solverId: delivery.solverId, sourceInstanceId: String(solver.instance_id),
    remoteResultId: delivery.remoteResultId, remoteResultAttemptId: delivery.remoteResultAttemptId,
    aoaDeg: delivery.aoaDeg, engineJobId: delivery.engineJobId, engineCaseSlug: delivery.engineCaseSlug,
  });
  if (revokedRetry) {
    const claimToken = randomUUID();
    await db.update(syncBrokeredEvidenceUploads).set({ state: "issuing", attemptCount: 1,
      claimToken, claimExpiresAt: new Date(Date.now() + 60_000),
      sessionCancellationAcknowledgedAt: null }).where(eq(syncBrokeredEvidenceUploads.id, uploadId));
    const verified = await db.update(syncBrokeredEvidenceUploads).set({ state: "verified", verifiedAt: identity.verifiedAt,
      claimToken: null, claimExpiresAt: null })
      .where(sql`id=${uploadId}::uuid AND state='issuing' AND claim_token=${claimToken}::uuid`)
      .returning({ id: syncBrokeredEvidenceUploads.id });
    expect(verified).toEqual([{ id: uploadId }]);
  }
  const owner = {
    resultId: raw.resultId!, resultAttemptId: raw.id, airfoilId: raw.airfoilId, simJobId: raw.simJobId,
    engineJobId: raw.engineJobId, engineCaseSlug: raw.engineCaseSlug, methodKey: raw.methodKey,
    solverImplementationId: raw.solverImplementationId, solverRuntimeBuildId: raw.solverRuntimeBuildId, aoaDeg: raw.aoaDeg,
  };
  const [bundle] = await db.insert(solverEvidenceArtifacts).values({
    ...owner, kind: "engine_bundle", storageKey: identity.objectKey, mimeType: "application/zstd",
    sha256: identity.storedSha256, byteSize: identity.storedByteSize,
    metadata: { remoteEvidenceUploadId: uploadId, storageBackend: "gcs", ...identity,
      ...(evidenceBase ? { evidenceBase } : {}) },
  }).returning();
  const [manifest] = await db.insert(solverEvidenceArtifacts).values({
    ...owner, kind: "manifest",
    // Both sides of the integration journey use one database. When the
    // receipt preserves the attempt ID, the worker and hub own the same row.
    storageKey: sourceManifest && "originalPaths" in sourceManifest && sourceManifest.originalPaths && owner.resultAttemptId === delivery.remoteResultAttemptId
      ? sourceManifest.originalPath : `${identity.objectKey}.manifest`,
    mimeType: "application/json",
    sha256: identity.manifestSha256, byteSize: identity.manifestByteSize,
  }).returning();
  await db.update(syncBrokeredEvidenceUploads).set({
    state: "bound", boundAt: new Date(), canonicalResultId: raw.resultId,
    canonicalResultAttemptId: raw.id, canonicalArtifactId: bundle.id,
  }).where(eq(syncBrokeredEvidenceUploads.id, uploadId));
  await registerVerifiedBrokeredEvidenceArchive(db, {
    resultId: raw.resultId!, resultAttemptId: raw.id, sourceArtifactId: bundle.id,
    manifestArtifactId: manifest.id, evidenceBase: "isolated-case", identity,
    memberSet: sourceManifest?.memberSet ?? progressiveArchiveMembers,
  });
  const custody = await readProgressiveEvidenceCustodyReceipt(db, delivery, uploadId);
  expect(custody.canonical.resultAttemptId).toBe(raw.id);
  return { custody, manifestArtifactId: manifest.id };
}

async function verifyDiagnosticOnlyRemoteSettlement(db: DB, envelope: ProgressiveRemoteExecutionEnvelope) {
  for (const failureKind of ["material_domain", "infrastructure", "hard_solver"] as const) {
    for (const state of ["completed", "failed", "cancelled"] as const) {
      for (const retired of failureKind === "infrastructure" && state === "completed"
        ? ["current", "gap", "leased"] as const : ["current"] as const) {
      const restore = new Error(`Restore diagnostic-only settlement ${failureKind}/${state}`);
      try {
        await db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        const executionId = envelope.scope.executionId;
        const result = progressiveRemoteEvidenceResult(envelope);
        const polar = result.polars[0];
        const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
          WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
        polar.reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
        const template = polar.attempts![0];
        polar.attempts = envelope.scope.units.map((unit) => ({
          ...template, aoa_deg: unit.alpha, case_slug: `diagnostic-${unit.alpha}`,
          cl: null, cd: null, cm: null, evidence_artifacts: [],
          failure_disposition: failureKind, error: "Retained terminal diagnostic only",
        }));
        result.state = state;
        const report: ProgressiveRemoteReport = {
          version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
          assignmentSignature: envelope.contentSignature, sequence: 1,
          status: { job_id: executionId, state, total_cases: envelope.scope.units.length,
            completed_cases: polar.attempts.length }, result,
          stopProof: { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
            namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
            fence: "terminal_result", ownership_basis: "recorded_execution_namespace" },
        };
        await storeProgressiveRemoteReport(connection, {
          executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report,
        });
        await applyProgressiveRemoteProgress(connection, executionId);
        await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
          WHERE sim_job_id=${executionId}::uuid`);
        await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
          WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
        if (retired !== "current") {
          for (const unit of envelope.scope.units) {
            const successor = randomUUID();
            await connection.execute(sql`INSERT INTO progressive_cfd_attempts
              (token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome,finished_at)
              SELECT ${successor}::uuid,unit_id,'successor diagnostic fixture',execution_recipe_id,
                started_at+interval '1 second',clock_timestamp()+interval '1 hour',
                ${retired === "leased" ? "running" : "failed"},
                ${retired === "leased" ? null : new Date().toISOString()}::timestamptz
              FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`);
            if (retired === "leased") await connection.execute(sql`UPDATE progressive_cfd_units
              SET state='leased',lease_token=${successor}::uuid,lease_owner='successor diagnostic fixture',
                lease_until=clock_timestamp()+interval '1 hour' WHERE id=${unit.unitId}::uuid`);
          }
        }
        const owners = await connection.execute(sql`SELECT * FROM progressive_cfd_attempts
          WHERE sim_job_id=${executionId}::uuid ORDER BY token`);
        await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
        if (retired !== "current") {
          const source = progressiveReportedPointSources(result)[0];
          const delivery = { solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
            aoaDeg: source.point.aoa_deg, engineCaseSlug: source.point.case_slug ?? null,
            progressiveEvidence: { sequence: report.sequence, reportContentSignature: analysisContentHash(report),
              pointContentSignature: source.contentSignature } };
          for (const changed of [
            { ...delivery, solverId: randomUUID() },
            { ...delivery, promiseId: randomUUID() },
            { ...delivery, engineCaseSlug: 'foreign-case' },
            { ...delivery, progressiveEvidence: { ...delivery.progressiveEvidence, reportContentSignature: "0".repeat(64) } },
            { ...delivery, progressiveEvidence: { ...delivery.progressiveEvidence, pointContentSignature: "0".repeat(64) } },
          ]) await expect(recordProgressiveRemoteDiagnosticReceipt(connection, changed)).rejects.toThrow();
          for (const mutation of [
            sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`,
            sql`UPDATE progressive_cfd_attempts SET finished_at=NULL WHERE sim_job_id=${executionId}::uuid`,
            sql`UPDATE progressive_cfd_attempts SET outcome='cancelled',finished_at=NULL WHERE sim_job_id=${executionId}::uuid`,
            sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`,
            sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,recipeId}', '"foreign-recipe"'::jsonb)
              WHERE id=${executionId}::uuid`,
          ]) await withRollbackFixture(connection, "Restore retired diagnostic refusal", async (scoped) => {
            await scoped.execute(mutation);
            await expect(recordProgressiveRemoteDiagnosticReceipt(scoped, delivery)).rejects.toThrow();
            expect(await scoped.execute(sql`SELECT receipt FROM progressive_remote_diagnostic_receipts
              WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
          });
        }
        const unitOwners = await connection.execute(sql`SELECT * FROM progressive_cfd_units
          WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid) ORDER BY id`);
        const successorOwners = await connection.execute(sql`SELECT * FROM progressive_cfd_attempts
          WHERE sim_job_id IS NULL AND unit_id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)
          ORDER BY token`);
        const diagnosticRetention = await readProgressiveRemoteRetention(connection, executionId);
        expect(diagnosticRetention).toMatchObject({ kind: "retained", sources: [] });
        const diagnosticSettlement = await settleProgressiveRemoteJob(connection, executionId);
        expect(diagnosticSettlement).toMatchObject({ kind: "settled", counts: { complete: 0 } });
        const [job] = await connection.execute(sql`SELECT status,"ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
        expect(job.status).toBe(state === "completed" ? "done" : state);
        expect(job.ingestedAt).not.toBeNull();
        expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        expect(await connection.execute(sql`SELECT result_attempt_id FROM progressive_remote_evidence_receipts
          WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        const receipts = await connection.execute(sql`SELECT point_content_signature,receipt FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=${executionId}::uuid`);
        expect(receipts).toHaveLength(polar.attempts.length);
        if (retired !== "current") {
          const source = progressiveReportedPointSources(result)[0];
          await expect(readProgressiveDiagnosticRecoveryTrigger(connection, executionId, {
            sequence: report.sequence, reportContentSignature: analysisContentHash(report),
            pointContentSignature: source.contentSignature,
          })).rejects.toThrow("Numerical recovery changed its exact diagnostic receipt or stop proof");
        }
        for (const source of progressiveReportedPointSources(result)) {
          const receipt = receipts.find((entry) => entry.point_content_signature === source.contentSignature);
          expect(receipt).toMatchObject({ point_content_signature: source.contentSignature,
            receipt: { kind: "retained-progressive-diagnostic", executionId,
              ...(retired !== "current" ? { version: 3, failureKind, custody: "terminal_history",
                attemptToken: envelope.scope.units.find((unit) => unit.alpha === source.point.aoa_deg)!.token }
                : failureKind === "material_domain" ? { version: 1 } : { version: 2, failureKind }) } });
        }
        expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
        expect(await connection.execute(sql`SELECT point_content_signature,receipt FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=${executionId}::uuid`)).toEqual(receipts);
        expect(await connection.execute(sql`SELECT * FROM progressive_cfd_attempts
          WHERE sim_job_id=${executionId}::uuid ORDER BY token`)).toEqual(owners);
        if (retired !== "current") {
          expect(await connection.execute(sql`SELECT * FROM progressive_cfd_units
            WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid) ORDER BY id`)).toEqual(unitOwners);
          expect(await connection.execute(sql`SELECT * FROM progressive_cfd_attempts
            WHERE sim_job_id IS NULL AND unit_id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)
            ORDER BY token`)).toEqual(successorOwners);
          expect(await connection.execute(sql`SELECT id FROM progressive_cfd_recovery_plans
            WHERE parent_job_id=${executionId}::uuid`)).toHaveLength(0);
          if (retired === "leased") await verifyDiagnosticWorkerDrain(connection, envelope, report);
        }
        const [stored] = await connection.execute(sql`SELECT public.resolve_progressive_report(to_jsonb(progressive_remote_reports.*)) AS report,content_signature FROM progressive_remote_reports
          WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
        expect(stored).toMatchObject({ content_signature: analysisContentHash(report) });
        expect(await resolveStoredProgressiveReport(connection, "remote", stored, executionId)).toEqual(report);
        throw restore;
        });
        throw new Error("Diagnostic-only settlement fixture did not reach its rollback sentinel");
      } catch (error) {
        if (error !== restore) throw error;
      }
      }
    }
  }
}

export async function verifyDiagnosticMixedPromotionRecovery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  options: { archivedEarlyReport?: boolean;sharedAnchors?:boolean } = {},
) {
  const restore = new Error("Restore remote promotion trigger custody");
  try {
    await db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const executionId = envelope.scope.executionId;
    const result = progressiveRemoteEvidenceResult(envelope);
    result.mesh_recovery_version = 3;
    const polar = result.polars[0];
    const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
      WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
    polar.reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
    const angles = [...(envelope.request.aoa?.angles ?? [])].sort((a, b) => a - b);
    expect(envelope.scope.stage).toBe(2);
    expect(envelope.request.solver?.rans_failure_policy).toBe("abort_for_precalc");
    expect(angles).toContain(0);
    expect(angles).toContain(1);
    const accepted = { ...polar.attempts![0], aoa_deg: 0, case_slug: "promotion-accepted-sibling",
      converged: true, stalled: false, cm: 0, error: null, fidelity: "rans" as const };
    delete accepted.failure_disposition;
    const steadyArchive = bindSteadyArchive(accepted, envelope.request.solver!);
    const trigger = { ...accepted, aoa_deg: 1, case_slug: "promotion-missing-trigger",
      cl: null, cd: null, cm: null, converged: false, evidence_artifacts: [],
      failure_disposition: "hard_solver" as const, error: "Exact reported RANS trigger without physical custody" };
    polar.points = [accepted];
    polar.attempts = [accepted, trigger];
    polar.rans_precalc_promotion = { trigger_aoa_deg: 1, failure_disposition: "hard_solver",
      attempted_aoas: [0, 1], intentionally_omitted_aoas: angles.filter((angle) => angle !== 0 && angle !== 1) };
    const early: ProgressiveRemoteReport = {
      version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
      assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: executionId, state: "running", total_cases: angles.length, completed_cases: 2 },
      result, stopProof: null,
    };
    const final = structuredClone(early);
    final.sequence = 2;
    final.status.state = "completed";
    final.result!.state = "completed";
    final.result!.polars[0].attempts = [];
    delete final.result!.polars[0].rans_precalc_promotion;
    final.stopProof = { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
      fence: "terminal_result", ownership_basis: "recorded_execution_namespace" };
    for (const report of [early, final]) {
      await storeProgressiveRemoteReport(connection, {
        executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report,
      });
      expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: report.sequence });
    }
    const token = "isolated-promotion-custody-credential";
    const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN('polars','sweeps')`);
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
      WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
      request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
      WHERE id=${envelope.promiseId}::uuid`);
    const sources = progressiveReportedPointSources(result);
    const siblingSource = sources.find((source) => source.point.aoa_deg === 0)!;
    const triggerSource = sources.find((source) => source.point.aoa_deg === 1)!;
    const delivery = {
      solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
      aoaDeg: accepted.aoa_deg, engineCaseSlug: accepted.case_slug,
      remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
      progressiveEvidence: { sequence: early.sequence, reportContentSignature: analysisContentHash(early),
        pointContentSignature: siblingSource.contentSignature },
    };
    await withProgressiveSyncApi(connection, async (app) => {
      const response = await app.inject({ method: "POST", url: "/api/sync/v1/polars",
        headers: { "x-xfoilfoam-solver-token": token },
        payload: { promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
          results: [{ ...delivery, fieldExtents: [], evidenceArtifacts: [], media: [] }] } });
      expect(response.statusCode, response.body).toBe(200);
      const receipt = response.json().progressiveEvidenceReceipts[0];
      expect(receipt.storageOnly).toBe(false);
      await retainStoppedArchive(connection, delivery, String(receipt.resultAttemptId), undefined, steadyArchive);
      expect(await connection.execute(sql`SELECT ${steadySchemeStatusSql(String(receipt.resultAttemptId))} AS scheme`))
        .toEqual([{ scheme: "matched" }]);
    });
    const promotionRetention = await readProgressiveRemoteRetention(connection, executionId);
    expect(promotionRetention).toMatchObject({
      kind: "retained", sources: [{ archived: true, storageOnly: false }],
    });
    const before = await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.state,unit.lease_token
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token`);
    const receipts = await connection.execute(sql`SELECT * FROM progressive_remote_evidence_receipts
      WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature`);
    const diagnostics = await connection.execute(sql`SELECT point_content_signature,receipt FROM progressive_remote_diagnostic_receipts
      WHERE sim_job_id=${executionId}::uuid`);
    expect(diagnostics).toHaveLength(1);
    expect(diagnostics[0]).toMatchObject({ point_content_signature: triggerSource.contentSignature,
      receipt: { kind: "retained-progressive-diagnostic", failureKind: "hard_solver" } });
    const diagnostic = await readProgressiveDiagnosticRecoveryTrigger(connection, executionId, {
      sequence: early.sequence, reportContentSignature: analysisContentHash(early), pointContentSignature: triggerSource.contentSignature,
    });
    expect(diagnostic).not.toBeNull();
    const promotion: ProgressiveRansPromotion = {
      revisionId: diagnostic!.revisionId, triggerDiagnosticReceipt: diagnostic!.reference, triggerAoaDeg: 1,
      attemptedAoas: [0, 1], intentionallyOmittedAoas: polar.rans_precalc_promotion!.intentionally_omitted_aoas,
    };
    const rejects = async (mutate: (scoped: DB) => Promise<unknown>, candidate: ProgressiveRansPromotion = promotion) => {
      await withRollbackFixture(connection, "Restore diagnostic recovery rejection probe", async (nested) => {
        const scoped = nested as unknown as DB;
        await mutate(scoped);
        await expect(recordProgressiveCfdRecoveryPlans(scoped, executionId, [candidate])).rejects.toThrow();
        expect(await scoped.execute(sql`SELECT id FROM progressive_cfd_recovery_plans WHERE parent_job_id=${executionId}::uuid`)).toHaveLength(0);
      });
    };
    // Shadow immutable rows only inside rollback probes. Production immutability
    // stays enforced; these probes exercise authentic retained-source validation.
    const shadow = async (scoped: DB, table: string) => {
      await scoped.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS SELECT * FROM public.${sql.identifier(table)}`);
    };
    for (const changed of [false, true]) {
      await rejects(async (scoped) => {
        await shadow(scoped, "progressive_remote_diagnostic_receipts");
        if (changed) await scoped.execute(sql`UPDATE progressive_remote_diagnostic_receipts
          SET receipt=jsonb_set(receipt,'{receivedAt}','"changed"'::jsonb) WHERE sim_job_id=${executionId}::uuid`);
        else await scoped.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
      });
      await rejects(async (scoped) => {
        await shadow(scoped, "progressive_remote_reports");
        if (changed) await scoped.execute(sql`UPDATE progressive_remote_reports
          SET report=jsonb_set(report,'{status,message}','"changed report bytes"'::jsonb)
          WHERE sim_job_id=${executionId}::uuid AND sequence=${early.sequence}`);
        else await scoped.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${executionId}::uuid AND sequence=${early.sequence}`);
      });
      await rejects(async (scoped) => {
        await shadow(scoped, "progressive_cfd_execution_stops");
        if (changed) await scoped.execute(sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${"0".repeat(64)} WHERE sim_job_id=${executionId}::uuid`);
        else await scoped.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`);
      });
    }
    await rejects(async (scoped) => {
      await shadow(scoped, "progressive_cfd_execution_stops");
      const invalid = { ...final.stopProof!, producer_stopped: false };
      await scoped.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(invalid)}::jsonb,
        proof_signature=${analysisContentHash(invalid)} WHERE sim_job_id=${executionId}::uuid`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "calculation_epochs");
      await scoped.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "sim_campaigns");
      await scoped.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}::uuid
        WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "progressive_cfd_units");
      await scoped.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid
        WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "progressive_cfd_units");
      await scoped.execute(sql`UPDATE progressive_cfd_units SET lease_owner='another-owner'
        WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
    });
    await rejects(async (scoped) => {
      const [parent] = await scoped.execute(sql`SELECT unit_id,execution_recipe_id,started_at
        FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY token LIMIT 1`);
      await scoped.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
        VALUES(${randomUUID()}::uuid,${parent.unit_id}::uuid,'newer-diagnostic-owner',${parent.execution_recipe_id},
          ${new Date(parent.started_at as string | Date).toISOString()}::timestamptz+interval '1 second',clock_timestamp(),'failed')`);
    });
    await rejects(async (scoped) => {
      await scoped.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`);
    });
    const untouched = async () => {};
    await rejects(untouched, { ...promotion, triggerDiagnosticReceipt: { ...diagnostic!.reference, pointContentSignature: siblingSource.contentSignature } });
    await rejects(untouched, { ...promotion, triggerDiagnosticReceipt: { ...diagnostic!.reference, receiptSignature: "0".repeat(64) } });
    await rejects(untouched, { ...promotion, triggerDiagnosticReceipt: { ...diagnostic!.reference, historySignature: "0".repeat(64) } });
    await rejects(untouched, { ...promotion, triggerDiagnosticReceipt: { ...diagnostic!.reference, reportContentSignature: "0".repeat(64) } });
    for (const triggerAoaDeg of [-1, 0, 6]) await rejects(untouched, { ...promotion, triggerAoaDeg });
    await rejects(untouched, { ...promotion, attemptedAoas: [0], intentionallyOmittedAoas: angles.filter((alpha) => alpha !== 0) });
    await rejects(untouched, { ...promotion,
      intentionallyOmittedAoas: promotion.intentionallyOmittedAoas.length ? [] : [promotion.triggerAoaDeg] });
    const sibling = String(receipts[0].result_attempt_id);
    await rejects(untouched, { revisionId: promotion.revisionId, triggerResultAttemptId: sibling, triggerAoaDeg: 1,
      attemptedAoas: promotion.attemptedAoas, intentionallyOmittedAoas: promotion.intentionallyOmittedAoas });
    // Runtime inputs must also respect the exclusive TypeScript contract.
    await rejects(untouched, { ...promotion, triggerResultAttemptId: sibling } as unknown as ProgressiveRansPromotion);
    await rejects(async (scoped) => {
      await shadow(scoped, "result_attempts");
      await scoped.execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{error}','"changed physical bytes"'::jsonb)
        WHERE id=${sibling}::uuid`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "progressive_cfd_evidence");
      await scoped.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${"0".repeat(64)} WHERE result_attempt_id=${sibling}::uuid`);
    });
    await rejects(async (scoped) => {
      await shadow(scoped, "progressive_remote_evidence_receipts");
      await scoped.execute(sql`DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id=${sibling}::uuid`);
    });
    expect(await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.state,unit.lease_token
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token`)).toEqual(before);
    if (options.archivedEarlyReport) {
      // Only the earlier report carries this transition; the terminal report
      // deliberately omits it. Missing polars in a header must not erase scope.
      await connection.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
        SELECT * FROM public.progressive_remote_reports WHERE sim_job_id=${executionId}::uuid`);
      const fixture=memoryReportObjects();
      const archived = options.sharedAnchors ? null : await archiveReportFixture(connection, "remote", executionId, early.sequence);
      if(options.sharedAnchors)await sharedAnchorReaderFixture(connection,fixture.store,executionId,[early.sequence,final.sequence]);
      try {
        installProgressiveReportArchiveReader(null);
        await expect(settleProgressiveRemoteJob(connection, executionId)).rejects.toThrow("not installed");
        expect(await connection.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`))
          .toEqual([{ ingestedAt: null }]);
        let reads = 0;
        installProgressiveReportArchiveReader({ read: async id => { reads++;return archived?archived.text:readSharedReport(fixture.store,id); } });
        if(options.sharedAnchors){
          // Only the early diagnostic anchor contains the whole-polar promotion.
          // A corrupt generation must not become an absent transition.
          const entry=[...fixture.files.entries()].find(([key])=>key.includes("/results/"))!;
          fixture.files.delete(entry[0]);
          await expect(settleProgressiveRemoteJob(connection,executionId)).rejects.toThrow();
          expect(await connection.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`)).toEqual([{ingestedAt:null}]);
          fixture.files.set(...entry);
        }
        expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
        expect(reads).toBeGreaterThan(0);
        const recovered = await connection.execute(sql`SELECT scope,diagnostic_point_content_signature
          FROM progressive_cfd_recovery_plans WHERE parent_job_id=${executionId}::uuid`);
        expect(recovered).toHaveLength(angles.length);
        expect(recovered.every((plan) => plan.scope === "original_sweep" &&
          plan.diagnostic_point_content_signature === triggerSource.contentSignature)).toBe(true);
      } finally {
        installProgressiveReportArchiveReader(null);
      }
      throw restore;
    }
    expect(await recordProgressiveCfdRecoveryPlans(connection, executionId, [promotion])).toBe(angles.length);
    expect(await recordProgressiveCfdRecoveryPlans(connection, executionId, [promotion])).toBe(0);
    const plans = await connection.execute(sql`SELECT plan.*,unit.aoa_deg,unit.recipe AS original_recipe
      FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_units unit ON unit.id=plan.unit_id
      WHERE plan.parent_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`);
    expect(plans.map((plan) => plan.aoa_deg)).toEqual(angles);
    for (const plan of plans) {
      expect(plan).toMatchObject({ ordinal: 1, scope: "original_sweep", reason: "hard_solver", diagnostic_attempt_id: null,
        diagnostic_point_content_signature: triggerSource.contentSignature, diagnostic_signature: analysisContentHash(diagnostic!.reference) });
      expect(plan.recipe).toMatchObject({ mesh: (plan.original_recipe as Record<string, unknown>).mesh, uransFidelity: "precalc" });
    }
    for (let replay = 0; replay < 2; replay += 1) {
      expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
      const [job] = await connection.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
      expect(job.ingestedAt).not.toBeNull();
      expect(await connection.execute(sql`SELECT plan.*,unit.aoa_deg,unit.recipe AS original_recipe
        FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_units unit ON unit.id=plan.unit_id
        WHERE plan.parent_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`)).toEqual(plans);
      expect(await connection.execute(sql`SELECT * FROM progressive_remote_evidence_receipts
        WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature`)).toEqual(receipts);
      expect(await connection.execute(sql`SELECT point_content_signature,receipt FROM progressive_remote_diagnostic_receipts
        WHERE sim_job_id=${executionId}::uuid`)).toEqual(diagnostics);
      const [published] = await connection.execute(sql`SELECT raw.aoa_deg,raw.valid_for_polar,classification.state
        FROM results result JOIN result_attempts raw ON raw.id=result.current_result_attempt_id
        JOIN result_classifications classification ON classification.result_attempt_id=raw.id
        WHERE raw.sim_job_id=${executionId}::uuid`);
      expect(published).toMatchObject({ aoa_deg: 0, valid_for_polar: true, state: "accepted" });
      expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(1);
    }
    expect(await connection.execute(sql`SELECT unit.id FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE attempt.sim_job_id=${executionId}::uuid AND unit.state<>'pending'`)).toHaveLength(0);
    expect(await connection.execute(sql`SELECT id FROM results WHERE sim_job_id=${executionId}::uuid AND aoa_deg<>0
      AND current_result_attempt_id IS NOT NULL`)).toHaveLength(0);
    const retry = await claimProgressiveCfdBatch(connection, {
      owner: "diagnostic-original-sweep-retry", leaseSeconds: 120, maximumUnits: angles.length,
      solverBudgetVersion: 2, remoteSolverId: envelope.solverId,
    });
    expect(retry.map((unit) => unit.alpha).sort((a, b) => a - b)).toEqual(angles);
    expect(retry.every((unit) => unit.recoveryParentJobId === executionId && unit.recoveryPlanId)).toBe(true);
    expect(await connection.execute(sql`SELECT raw.id FROM result_attempts raw WHERE raw.sim_job_id=${executionId}::uuid AND raw.aoa_deg<>0`)).toHaveLength(0);
    const [original] = await connection.execute(sql`SELECT public.resolve_progressive_report(to_jsonb(progressive_remote_reports.*)) AS report,content_signature FROM progressive_remote_reports
      WHERE sim_job_id=${executionId}::uuid AND sequence=${early.sequence}`);
    expect(original).toMatchObject({ content_signature: analysisContentHash(early) });
    expect(await resolveStoredProgressiveReport(connection, "remote", original, executionId)).toEqual(early);
    throw restore;
    });
    throw new Error("Promotion-custody fixture did not reach its rollback sentinel");
  } catch (error) {
    if (error !== restore) throw error;
  }
}

export async function verifyDiagnosticOnlyPromotionRecovery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  triggerAoaDeg: number,
  earlyState: "gap" | "pending" | null,
) {
  await withRollbackFixture(db, "Restore all-diagnostic original sweep recovery", async (transaction) => {
    const connection = transaction as unknown as DB;
    const executionId = envelope.scope.executionId;
    const originalUnits = await connection.execute(sql`SELECT unit.id,unit.recipe FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id WHERE attempt.sim_job_id=${executionId}::uuid`);
    const angles = [...(envelope.request.aoa?.angles ?? [])].sort((a, b) => a - b);
    expect(envelope.scope.stage).toBe(2);
    expect(envelope.request.solver?.rans_failure_policy).toBe("abort_for_precalc");
    const ordered = angles.includes(0)
      ? [0, ...angles.filter((angle) => angle > 0), ...angles.filter((angle) => angle < 0).reverse()]
      : angles;
    const attempted = ordered.slice(0, ordered.indexOf(triggerAoaDeg) + 1);
    const omitted = angles.filter((angle) => !attempted.includes(angle));
    const result = progressiveRemoteEvidenceResult(envelope);
    result.mesh_recovery_version = 3;
    const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
      WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
    const polar = result.polars[0];
    polar.reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
    const base = polar.attempts![0];
    polar.attempts = attempted.map((alpha) => ({ ...base, aoa_deg: alpha, case_slug: `diagnostic-only-${alpha}`,
      fidelity: "rans" as const, cl: null, cd: null, cm: null, evidence_artifacts: [], solver_active_seconds: 7 }));
    polar.points = [];
    polar.rans_precalc_promotion = { trigger_aoa_deg: triggerAoaDeg, failure_disposition: "hard_solver",
      attempted_aoas: attempted, intentionally_omitted_aoas: omitted };
    const partial: ProgressiveRemoteReport = {
      version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
      assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: executionId, state: "running", completed_cases: 1, total_cases: angles.length, engine: result.engine },
      result: { ...result, polars: [{ ...polar, attempts: polar.attempts.slice(0, 1), rans_precalc_promotion: undefined }] },
      stopProof: null,
    };
    const promotionReport: ProgressiveRemoteReport = {
      ...partial, sequence: 2,
      status: { ...partial.status, completed_cases: attempted.length },
      result,
      stopProof: null,
    };
    // The latest report deliberately has JSON null for its promotion. Recovery
    // must retain the actual original promotion, not require it in the last row.
    const final = structuredClone(promotionReport);
    final.sequence = 3;
    final.status.state = "completed";
    final.result!.state = "completed";
    final.result!.polars[0].attempts = [];
    final.result!.polars[0].rans_precalc_promotion = null;
    final.stopProof = { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
      fence: "terminal_result", ownership_basis: "recorded_execution_namespace" };
    const token = "isolated-all-diagnostic-recovery-credential";
    await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN ('polars','sweeps')`);
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
      WHERE id=${envelope.solverId}::uuid`);
    await withProgressiveSyncApi(connection, async (app) => {
      for (const report of [partial, promotionReport, final]) {
        const response = await app.inject({ method: "POST", url: `/api/sync/v1/progressive-executions/${executionId}/reports`,
          headers: { "x-xfoilfoam-solver-token": token }, payload: { promiseId: envelope.promiseId, report } });
        expect(response.statusCode, response.body).toBe(200);
        expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: report.sequence });
      }
      // A later report may not replace the terminal result. The promotion must
      // already exist in the running history before the one final stop fence.
      const changed = structuredClone(final);
      changed.sequence += 1;
      changed.result!.polars[0] = structuredClone(promotionReport.result!.polars[0]);
      const refused = await app.inject({ method: "POST", url: `/api/sync/v1/progressive-executions/${executionId}/reports`,
        headers: { "x-xfoilfoam-solver-token": token }, payload: { promiseId: envelope.promiseId, report: changed } });
      expect(refused.statusCode, refused.body).toBe(409);
      expect(refused.json().error).toBe("Final remote execution evidence cannot change after its stop fence");
    });
    const diagnostics = await issueProgressiveRemoteDiagnosticReceipts(connection, executionId);
    expect(diagnostics).toHaveLength(attempted.length);
    // The first attempted diagnostic is anchored to the earlier running report.
    expect(diagnostics.some((receipt) => receipt.sequence === 1)).toBe(true);
    const firstPoint = partial.result!.polars[0].attempts![0];
    const originalReceipt = diagnostics.find((receipt) => receipt.sequence === partial.sequence)!;
    const [repeatedReport] = await connection.execute(sql`SELECT content_signature FROM progressive_remote_reports
      WHERE sim_job_id=${executionId}::uuid AND sequence=${promotionReport.sequence}`);
    const repeatedDelivery = {
      solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
      aoaDeg: firstPoint.aoa_deg, engineCaseSlug: firstPoint.case_slug ?? null,
      progressiveEvidence: { sequence: promotionReport.sequence, reportContentSignature: String(repeatedReport.content_signature),
        pointContentSignature: originalReceipt.pointContentSignature },
    };
    const originalDelivery = { ...repeatedDelivery, progressiveEvidence: {
      sequence: originalReceipt.sequence, reportContentSignature: originalReceipt.reportContentSignature,
      pointContentSignature: originalReceipt.pointContentSignature,
    } };
    expect(originalReceipt.sequence).toBe(partial.sequence);
    expect(await recordProgressiveRemoteDiagnosticReceipt(connection, repeatedDelivery)).toEqual(originalReceipt);
    const originalSignedSource = await resolveProgressiveRemoteEvidence(connection, originalDelivery);
    const repeatedSignedSource = await resolveProgressiveRemoteEvidence(connection, repeatedDelivery);
    expect(originalSignedSource).not.toBeNull();
    expect(repeatedSignedSource).not.toBeNull();
    const repeatedSource = originalSignedSource!;
    const originalProjection = progressiveRemotePointProjection(originalSignedSource!);
    expect(progressiveRemotePointProjection(repeatedSignedSource!)).toEqual(originalProjection);
    expect(repeatedSignedSource!.point.engine).toEqual(repeatedSignedSource!.report.result!.engine);
    for (const changed of ["result.engine", "status.engine", "mesh_recovery_version"] as const) {
      await withRollbackFixture(connection, `Restore repeated diagnostic identity ${changed}`, async (scoped) => {
        const altered = structuredClone(repeatedSignedSource!.report);
        if (changed === "result.engine") altered.result!.engine = { ...altered.result!.engine!, build_id: "changed-report-engine" };
        else if (changed === "status.engine") altered.status.engine = { ...altered.status.engine!, build_id: "changed-status-engine" };
        else altered.result!.mesh_recovery_version = 4;
        const alteredSource = progressiveReportedPointSources(altered.result!).find((source) =>
          source.point.aoa_deg === repeatedSource.point.aoa_deg)!;
        expect(alteredSource.contentSignature).toBe(repeatedSource.contentSignature);
        // Construct the changed row while seeding the isolated table. A full
        // replacement body must not retain the original normalized-result hash.
        await scoped.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
          SELECT (jsonb_populate_record(NULL::public.progressive_remote_reports,
            to_jsonb(original) || CASE WHEN original.sequence=${altered.sequence}
              THEN jsonb_build_object('report',${JSON.stringify(altered)}::jsonb,
                'content_signature',${analysisContentHash(altered)}::text,'result_payload_hash',NULL)
              ELSE '{}'::jsonb END)).*
          FROM public.progressive_remote_reports original WHERE sim_job_id=${executionId}::uuid`);
        const alteredDelivery = { ...repeatedDelivery, progressiveEvidence: {
          ...repeatedDelivery.progressiveEvidence, reportContentSignature: analysisContentHash(altered),
        } };
        // Prove the changed report and unchanged point still authenticate;
        // rejection must come from the diagnostic replay identity guard.
        const authenticated = await resolveProgressiveRemoteEvidence(scoped, alteredDelivery);
        expect(authenticated?.report).toEqual(altered);
        const alteredProjection = progressiveRemotePointProjection(authenticated!);
        // The point-level override hides a result engine change from the
        // projection, and status.engine never enters that projection at all.
        if (changed !== "mesh_recovery_version") expect(alteredProjection).toEqual(originalProjection);
        else expect(alteredProjection.evidencePayload.mesh_recovery_version).toBe(4);
        await expect(recordProgressiveRemoteDiagnosticReceipt(scoped, alteredDelivery)).rejects.toThrow(
          "Diagnostic receipt replay changed its exact retained source identity");
        expect(await recordProgressiveRemoteDiagnosticReceipt(scoped, originalDelivery)).toEqual(originalReceipt);
      });
    }
    expect(await recordProgressiveRemoteDiagnosticReceipt(connection, repeatedDelivery)).toEqual(originalReceipt);
    if (earlyState) {
      await connection.execute(sql`UPDATE progressive_cfd_attempts attempt SET outcome='failed',finished_at=clock_timestamp(),
        active_seconds=CASE WHEN unit.aoa_deg IN (${sql.join(attempted.map((alpha) => sql`${alpha}`), sql`, `)}) THEN 7 ELSE 0 END
        FROM progressive_cfd_units unit WHERE unit.id=attempt.unit_id AND attempt.sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units unit SET state=${earlyState},
        active_seconds=attempt.active_seconds,lease_token=NULL,lease_owner=NULL,lease_until=NULL
        FROM progressive_cfd_attempts attempt WHERE attempt.unit_id=unit.id AND attempt.sim_job_id=${executionId}::uuid`);
      if (earlyState === "gap") await connection.execute(sql`UPDATE progressive_work SET state='gap'
        WHERE id IN (SELECT unit.work_id FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
          WHERE attempt.sim_job_id=${executionId}::uuid)`);
    }
    const triggerSource = progressiveReportedPointSources(result).find((source) => source.point.aoa_deg === triggerAoaDeg)!;
    const trigger = await readProgressiveDiagnosticRecoveryTrigger(connection, executionId, {
      sequence: promotionReport.sequence, reportContentSignature: analysisContentHash(promotionReport),
      pointContentSignature: triggerSource.contentSignature,
    });
    expect(trigger).not.toBeNull();
    const promotion: ProgressiveRansPromotion = { revisionId: trigger!.revisionId, triggerDiagnosticReceipt: trigger!.reference,
      triggerAoaDeg, attemptedAoas: attempted, intentionallyOmittedAoas: omitted };
    const probe = async (mutate: (scoped: DB) => Promise<unknown>) => {
      await withRollbackFixture(connection, "Restore all-diagnostic source probe", async (nested) => {
        const scoped = nested as unknown as DB;
        await mutate(scoped);
        await expect(recordProgressiveCfdRecoveryPlans(scoped, executionId, [promotion])).rejects.toThrow();
        expect(await scoped.execute(sql`SELECT id FROM progressive_cfd_recovery_plans WHERE parent_job_id=${executionId}::uuid`)).toHaveLength(0);
      });
    };
    await probe(async (scoped) => {
      await scoped.execute(sql`CREATE TEMP TABLE progressive_generation_cohorts ON COMMIT DROP AS SELECT * FROM public.progressive_generation_cohorts`);
      await scoped.execute(sql`UPDATE progressive_generation_cohorts SET stage=3 WHERE generation_id=${envelope.scope.generationId}::uuid`);
      await scoped.execute(sql`CREATE TEMP TABLE progressive_generations ON COMMIT DROP AS SELECT * FROM public.progressive_generations`);
      await scoped.execute(sql`UPDATE progressive_generations SET stage=3 WHERE id=${envelope.scope.generationId}::uuid`);
    });
    if (attempted.length > 1) {
      const earlier = diagnostics.find((receipt) => receipt.pointContentSignature !== triggerSource.contentSignature)!;
      for (const changed of [false, true]) await probe(async (scoped) => {
        await scoped.execute(sql`CREATE TEMP TABLE progressive_remote_diagnostic_receipts ON COMMIT DROP AS
          SELECT * FROM public.progressive_remote_diagnostic_receipts`);
        if (changed) await scoped.execute(sql`UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{receivedAt}','"changed earlier receipt"'::jsonb)
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${earlier.pointContentSignature}`);
        else await scoped.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${earlier.pointContentSignature}`);
      });
      await probe(async (scoped) => {
        await scoped.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS SELECT * FROM public.progressive_remote_reports`);
        await scoped.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,message}','"changed earlier report"'::jsonb)
          WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
      });
    }
    if (omitted.length) {
      for (const table of ["progressive_cfd_attempts", "progressive_cfd_units"]) await probe(async (scoped) => {
        await scoped.execute(sql`UPDATE ${sql.identifier(table)} SET active_seconds=1
          WHERE ${table === "progressive_cfd_attempts" ? sql`token` : sql`id`}=${table === "progressive_cfd_attempts"
            ? envelope.scope.units.find((unit) => unit.alpha === omitted[0])!.token
            : envelope.scope.units.find((unit) => unit.alpha === omitted[0])!.unitId}::uuid`);
      });
      await probe(async (scoped) => {
        await scoped.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS SELECT * FROM public.result_attempts`);
        await scoped.execute(sql`INSERT INTO result_attempts(id,sim_job_id,aoa_deg) VALUES(${randomUUID()}::uuid,${executionId}::uuid,${omitted[0]})`);
      });
      await probe(async (scoped) => {
        await scoped.execute(sql`CREATE TEMP TABLE progressive_cfd_runtime_progress ON COMMIT DROP AS SELECT * FROM public.progressive_cfd_runtime_progress`);
        await scoped.execute(sql`INSERT INTO progressive_cfd_runtime_progress(attempt_token,active_seconds)
          VALUES(${envelope.scope.units.find((unit) => unit.alpha === omitted[0])!.token}::uuid,1)`);
      });
    }
    expect(await recordProgressiveCfdRecoveryPlans(connection, executionId, [promotion])).toBe(angles.length);
    expect(await recordProgressiveCfdRecoveryPlans(connection, executionId, [promotion])).toBe(0);
    const plans = await connection.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${executionId}::uuid ORDER BY unit_id`);
    for (const plan of plans) expect(plan).toMatchObject({ ordinal: 1, scope: "original_sweep", reason: "hard_solver",
      diagnostic_attempt_id: null, diagnostic_point_content_signature: triggerSource.contentSignature,
      diagnostic_signature: analysisContentHash(trigger!.reference) });
    if (earlyState) for (const unit of envelope.scope.units) {
      await withRollbackFixture(connection, "Restore diagnostic settlement lease-owner probe", async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`UPDATE sim_jobs SET status='done',"ingestedAt"=clock_timestamp() WHERE id=${executionId}::uuid`);
        await scoped.execute(sql`UPDATE progressive_cfd_units SET lease_owner='foreign-diagnostic-recovery-owner'
          WHERE id=${unit.unitId}::uuid`);
        const ownership = sql`SELECT attempt.outcome,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until
          FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
          WHERE attempt.token=${unit.token}::uuid`;
        const before = await scoped.execute(ownership);
        for (let replay = 0; replay < 2; replay += 1) {
          await settleProgressiveCfdExecution(scoped, executionId);
          expect(await scoped.execute(ownership)).toEqual(before);
        }
      });
    }
    if (!omitted.length) {
      await withRollbackFixture(connection, "Restore exhausted diagnostic retry budgets", async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds
          WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
        await scoped.execute(sql`UPDATE sim_jobs SET status='done',"ingestedAt"=clock_timestamp() WHERE id=${executionId}::uuid`);
        const counts = await settleProgressiveCfdExecution(scoped, executionId);
        expect(counts).toMatchObject({ retry: 0, gaps: angles.length });
      });
    }
    if (triggerAoaDeg === 0 && earlyState === "gap") {
      // The first and last reports both lack the transition. Archiving only
      // the middle report must preserve its exact diagnostic and retry scope.
      await withRollbackFixture(connection, "Restore archived middle promotion", async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
          SELECT * FROM public.progressive_remote_reports WHERE sim_job_id=${executionId}::uuid`);
        const archived = await archiveReportFixture(scoped, "remote", executionId, promotionReport.sequence);
        try {
          installProgressiveReportArchiveReader(null);
          await expect(settleProgressiveRemoteJob(scoped, executionId)).rejects.toThrow("not installed");
          expect(await scoped.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`))
            .toEqual([{ ingestedAt: null }]);
          let reads = 0;
          installProgressiveReportArchiveReader({ read: async () => { reads++; return archived.text; } });
          expect(await settleProgressiveRemoteJob(scoped, executionId)).toMatchObject({ kind: "settled" });
          expect(reads).toBeGreaterThan(0);
          expect(await scoped.execute(sql`SELECT * FROM progressive_cfd_recovery_plans
            WHERE parent_job_id=${executionId}::uuid ORDER BY unit_id`)).toEqual(plans);
          expect(await scoped.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        } finally {
          installProgressiveReportArchiveReader(null);
        }
      });
    }
    for (let replay = 0; replay < 2; replay += 1) {
      expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
      expect(await connection.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${executionId}::uuid ORDER BY unit_id`)).toEqual(plans);
      expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT evidence.result_attempt_id FROM progressive_cfd_evidence evidence
        JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token WHERE attempt.sim_job_id=${executionId}::uuid`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT id FROM results WHERE sim_job_id=${executionId}::uuid AND current_result_attempt_id IS NOT NULL`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT unit.id FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
        WHERE attempt.sim_job_id=${executionId}::uuid AND (unit.state<>'pending' OR attempt.outcome<>'failed')`)).toHaveLength(0);
    }
    const retry = await claimProgressiveCfdBatch(connection, { owner: "diagnostic-only-bounded-retry", leaseSeconds: 120,
      maximumUnits: angles.length, solverBudgetVersion: 2, remoteSolverId: envelope.solverId });
    expect(retry.map((unit) => unit.alpha).sort((a, b) => a - b)).toEqual(angles);
    expect(retry.every((unit) => unit.recoveryParentJobId === executionId && unit.recoveryPlanId)).toBe(true);
    for (const unit of retry) {
      const original = envelope.scope.units.find((candidate) => candidate.alpha === unit.alpha)!;
      const [saved] = await connection.execute(sql`SELECT active_seconds FROM progressive_cfd_units WHERE id=${unit.id}::uuid`);
      expect(unit.remainingActiveSeconds).toBe(original.activeBudgetSeconds - Number(saved.active_seconds));
      const originalRecipe = originalUnits.find((candidate) => candidate.id === unit.id)!.recipe as Record<string, unknown>;
      expect(unit.recipe).toMatchObject({ mesh: originalRecipe.mesh, uransFidelity: "precalc" });
    }
    // The retry has a new owner. Replaying the old authenticated request cannot
    // mutate its plan or take the newly claimed units back.
    await expect(recordProgressiveCfdRecoveryPlans(connection, executionId, [promotion])).rejects.toThrow();
  });
}

export async function verifyCancelledAcceptedPublication(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, mode: "historical" | "mixed" | "incomplete" | "incomplete-urans" | "nonsteady-rans" = "historical") {
  const mixed = mode === "mixed";
  const fullUrans = mode === "incomplete-urans";
  const incomplete = mode === "incomplete" || fullUrans || mode === "nonsteady-rans";
  const variants = mode === "historical"
    ? (["urans_full", "urans_precalc"] as const).flatMap(incomingFidelity => [false, true].map(retired => ({ incomingFidelity, retired })))
    : [{ incomingFidelity: "urans_full" as const, retired: false }];
  for (const { incomingFidelity, retired } of variants) await withRollbackFixture(db, `Restore cancelled accepted publication (${incomingFidelity}/${retired})`, async (connection) => {
    const executionId = envelope.scope.executionId;
    expect(envelope.scope.stage).toBe(3);
    const [job] = await connection.execute(sql`SELECT job.airfoil_id,job.simulation_preset_revision_id,job.campaign_id,
      revision.snapshot,airfoil.slug FROM sim_jobs job JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
      JOIN airfoils airfoil ON airfoil.id=job.airfoil_id WHERE job.id=${executionId}::uuid`);
    const result = progressiveRemoteEvidenceResult(envelope);
    result.mesh_recovery_version = 3;
    const polar = result.polars[0];
    polar.reynolds = Number((job.snapshot as { derived: { reynolds: number } }).derived.reynolds);
    const accepted = { ...polar.attempts![0], aoa_deg: envelope.scope.units[mixed ? 1 : 0].alpha, case_slug: "cancelled-accepted",
      converged: true, unsteady: true, stalled: false, cl: 0.4, cd: 0.03, cm: 0, error: null, fidelity: incomingFidelity,
      force_history: { t: [0, 1, 2, 3], cl: [0.4, 0.4, 0.4, 0.4], cd: [0.03, 0.03, 0.03, 0.03], cm: [0, 0, 0, 0] },
      frame_track: {
        period_s: 1, periods_retained: 5, stationary: true, drift_frac: 0,
        window: { t_start: 0, t_end: 3 },
        stats: {
          cl: { mean: 0.4, std: 0, min: 0.4, max: 0.4 },
          cd: { mean: 0.03, std: 0, min: 0.03, max: 0.03 },
          cm: { mean: 0, std: 0, min: 0, max: 0 },
        },
        fields: ["U"], frames: [{ i: 0, t: 0, cl: 0.4, cd: 0.03, cm: 0 }],
        image_pattern: "frames/{field}/f{i04}.png",
      } };
    delete accepted.failure_disposition;
    const { force_history: _acceptedForceHistory, frame_track: _acceptedFrameTrack, ...acceptedWithoutHistory } = accepted;
    const rejected = { ...acceptedWithoutHistory, aoa_deg: envelope.scope.units[mixed ? 0 : 1].alpha, case_slug: "cancelled-rejected",
      converged: false, cl: null, cd: null, cm: null, error: "Retained rejected physical sibling", failure_disposition: "hard_solver" as const };
    const diagnostic = { ...rejected, aoa_deg: envelope.scope.units[2].alpha, case_slug: "cancelled-diagnostic",
      evidence_artifacts: [], failure_disposition: "infrastructure" as const };
    const second = { ...accepted, aoa_deg: envelope.scope.units[2].alpha, case_slug: "accepted-sibling" };
    polar.points = mixed ? [accepted, second, rejected] : [accepted];
    polar.attempts = mixed ? [] : [accepted, rejected, diagnostic];
    if (incomplete) {
      expect(envelope.request.solver).toMatchObject({
        flow_solver_family: mode === "incomplete" ? "rhoSimpleFoam" : "rhoPimpleFoam",
        force_transient: mode !== "incomplete",
      });
      polar.points = envelope.scope.units.slice(0, 5).map(({ alpha }) => ({
        ...(fullUrans ? accepted : acceptedWithoutHistory), aoa_deg: alpha, case_slug: `accepted-precise-${alpha}`,
        unsteady: fullUrans, fidelity: fullUrans ? "urans_full" : "rans",
      }));
      polar.attempts = [...polar.points];
    }
    const report: ProgressiveRemoteReport = { version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId,
      executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: executionId, state: "running", total_cases: envelope.scope.units.length, completed_cases: incomplete ? 5 : 3 }, result, stopProof: null };
    await storeProgressiveRemoteReport(connection, { executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report });
    await applyProgressiveRemoteProgress(connection, executionId);
    const token = "isolated-cancelled-publication";
    const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN('polars','sweeps')`);
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
      WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
      request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
      WHERE id=${envelope.promiseId}::uuid`);
    const ids: string[] = [];
    await withProgressiveSyncApi(connection, async (app, setConnection) => {
      for (const source of progressiveReportedPointSources(result).filter((entry) => entry.point.evidence_artifacts?.length)) {
        const delivery = { solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
          aoaDeg: source.point.aoa_deg, engineCaseSlug: source.point.case_slug!, remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
          progressiveEvidence: { sequence: 1, reportContentSignature: analysisContentHash(report), pointContentSignature: source.contentSignature } };
        if (fullUrans && ids.length === 0) {
          const [canonical] = await connection.execute(sql`SELECT id FROM results
            WHERE sim_job_id=${executionId}::uuid AND aoa_deg=${delivery.aoaDeg}`);
          expect(canonical).toBeDefined();
          const projection = progressiveRemotePointProjection({ ...source, envelope, report });
          await verifyConvergedUransLateStopStorage({
            db: connection, app, token, delivery, canonicalResultId: String(canonical.id), setConnection,
            payload: { promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
              results: [{ ...delivery, status: projection.status, source: projection.source,
                stalled: projection.stalled, unsteady: projection.unsteady, converged: projection.converged,
                firstOrderFallback: projection.firstOrderFallback,
                fieldExtents: [], evidenceArtifacts: [], media: [] }] },
          });
        }
        const response = await app.inject({ method: "POST", url: "/api/sync/v1/polars", headers: { "x-xfoilfoam-solver-token": token },
          payload: { promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
            results: [{ ...delivery, fieldExtents: [], evidenceArtifacts: [], media: [] }] } });
        expect(response.statusCode, response.body).toBe(200);
        const receipt = response.json().progressiveEvidenceReceipts[0];
        expect(receipt.storageOnly).toBe(false);
        ids.push(String(receipt.resultAttemptId));
        await retainStoppedArchive(connection, delivery, String(receipt.resultAttemptId), fullUrans ? "isolated-case" : undefined);
      }
    });
    const [raw] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, ids[0]));
    // Classify the two URANS points using media stored for each exact attempt.
    // In particular, the first point's video cannot qualify the second one.
    async function storeFixtureVideo(attemptId: string) {
      const [attempt] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, attemptId));
      await connection.insert(resultMedia).values({ resultId: attempt.resultId!, resultAttemptId: attempt.id,
        kind: "video", role: "instantaneous", field: "velocity", mimeType: "video/mp4", storageKey: `isolated/${attempt.id}.mp4`,
        sha256: "a".repeat(64), byteSize: 1 });
    }
    const classify = () => refreshPolarClassificationsForJob(connection, String(job.airfoil_id), String(job.simulation_preset_revision_id), executionId);
    if (fullUrans) { for (const id of ids) await storeFixtureVideo(id); }
    else if (!incomplete) await storeFixtureVideo(raw.id);
    await classify();
    if (mixed) {
      const [beforeVideo] = await connection.execute(sql`SELECT state,reasons FROM result_classifications WHERE result_attempt_id=${ids[1]}::uuid`);
      expect(beforeVideo.state).toBe("rejected");
      expect(beforeVideo.reasons).toContain("missing-urans-video");
      await storeFixtureVideo(ids[1]);
      await classify();
    }
    const acceptedIds = incomplete ? ids : mixed ? ids.slice(0, 2) : [raw.id];
    const classified = await connection.execute(sql`SELECT result_attempt_id AS id FROM result_classifications
      WHERE result_attempt_id IN (${sql.join(acceptedIds.map(id => sql`${id}::uuid`), sql`,`)}) AND state='accepted'`);
    expect(classified.map(row => row.id).sort()).toEqual([...acceptedIds].sort());
    const final = structuredClone(report);
    if (incomplete) {
      const finalPolar = final.result!.polars[0];
      const missing = { ...finalPolar.points[0], aoa_deg: 8, case_slug: "missing-accepted-8" };
      const missingRejected = { ...rejected, unsteady: false, fidelity: "rans" as const, aoa_deg: 9, case_slug: "missing-failed-9" };
      const noPhysical = { ...missingRejected, aoa_deg: 10, case_slug: "diagnostic-10", evidence_artifacts: [], failure_disposition: "material_domain" as const };
      finalPolar.points = [...finalPolar.points, missing, missingRejected];
      finalPolar.attempts = [...finalPolar.points, noPhysical];
      final.status.completed_cases = 8;
    }
    final.sequence = 2; final.status.state = mixed ? "cancelled" : "completed"; final.result!.state = final.status.state;
    final.stopProof = { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
      fence: mixed ? "cancel_marker" : "terminal_result", ownership_basis: "recorded_execution_namespace" };
    await storeProgressiveRemoteReport(connection, { executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report: final });
    await applyProgressiveRemoteProgress(connection, executionId);
    if (fullUrans) await verifyRestoredOriginalMediaRetry(connection, executionId, ids[0]);
    if (incomplete) {
      await verifyOriginalStoppedOwnerPublication(connection, envelope, ids, String(job.slug), mode !== "nonsteady-rans");
      await verifyIncompleteStoppedPublication(connection, envelope, ids);
      const { verifySelectedIncompleteUnitReuse } = await import("./progressive-current-evidence-reuse-fixture");
      await verifySelectedIncompleteUnitReuse(connection, envelope, ids, mode !== "nonsteady-rans");
      return;
    }
    if (mixed) {
      await verifyMixedStoppedPublication(connection, envelope, ids);
      return;
    }
    await connection.execute(sql`UPDATE sim_jobs SET status='cancelled',"ingestedAt"=NULL WHERE id=${executionId}::uuid`);
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${envelope.promiseId}::uuid`);
    await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='cancelled',finished_at=clock_timestamp() WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed' WHERE token=${envelope.scope.units[2].token}::uuid`);
    await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
    if (!retired) await connection.execute(sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${envelope.scope.units[0].unitId}::uuid`);
    for (const unit of [envelope.scope.units[2], ...(retired ? [envelope.scope.units[0]] : [])])
      await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome,finished_at)
        SELECT ${randomUUID()}::uuid,unit_id,'later terminal owner',execution_recipe_id,started_at+interval '1 second',clock_timestamp(),'cancelled',clock_timestamp()
        FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`);
    await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
    expect(await issueProgressiveRemoteDiagnosticReceipts(connection, executionId)).toMatchObject([{ version: 3, custody: "terminal_history" }]);
    await connection.execute(sql`UPDATE results SET current_result_attempt_id=NULL,sim_job_id=NULL,status='pending'
      WHERE id IN(SELECT result_id FROM result_attempts WHERE sim_job_id=${executionId}::uuid)`);
    const protectedState = async (scoped: DB) => {
      const state = [];
      for (const table of ["result_attempts", "progressive_remote_reports", "progressive_remote_evidence_receipts", "progressive_remote_diagnostic_receipts", "progressive_cfd_execution_stops", "progressive_cfd_recovery_plans"])
        state.push(await scoped.execute(sql`SELECT to_jsonb(row) AS row FROM ${sql.identifier(table)} row
          WHERE ${sql.identifier(table === "progressive_cfd_recovery_plans" ? "parent_job_id" : "sim_job_id")}=${executionId}::uuid ORDER BY to_jsonb(row)::text`));
      state.push(await scoped.execute(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(attempt) AS attempt FROM progressive_cfd_units unit
        JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id WHERE unit.id IN
        (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid) ORDER BY unit.id,attempt.token`));
      return analysisContentHash(state);
    };
    const before = await protectedState(connection);
    const shadow = async (scoped: DB, table: string) => scoped.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS SELECT * FROM public.${sql.identifier(table)}`);
    const refusals: Array<[string, (scoped: DB) => Promise<unknown>]> = [
      ["obsolete epoch", (scoped) => scoped.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`)],
      ["foreign plan", (scoped) => scoped.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=NULL WHERE id=${job.campaign_id}::uuid`)],
      ["foreign unit recipe", async (scoped) => { await shadow(scoped, "progressive_cfd_units"); return scoped.execute(sql`UPDATE progressive_cfd_units SET recipe=recipe||'{"foreign":true}'::jsonb WHERE id=${envelope.scope.units[0].unitId}::uuid`); }],
      ["revoked solver", (scoped) => scoped.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`)],
      ["missing archive", async (scoped) => { await shadow(scoped, "solver_evidence_archives"); return scoped.execute(sql`DELETE FROM solver_evidence_archives WHERE result_attempt_id=${raw.id}::uuid`); }],
      ["review exclude", (scoped) => scoped.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
        VALUES(${raw.resultId}::uuid,'exclude','isolated publication refusal')`)],
      ["review defer", (scoped) => scoped.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
        VALUES(${raw.resultId}::uuid,'defer','isolated publication refusal')`)],
      ["tampered report", async (scoped) => { await shadow(scoped, "progressive_remote_reports"); return scoped.execute(sql`UPDATE progressive_remote_reports
        SET report=jsonb_set(report,'{status,message}','"changed"'::jsonb) WHERE sim_job_id=${executionId}::uuid`); }],
      ["missing stop proof", async (scoped) => { await shadow(scoped, "progressive_cfd_execution_stops"); return scoped.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`); }],
      ["missing physical receipt", async (scoped) => { await shadow(scoped, "progressive_remote_evidence_receipts"); return scoped.execute(sql`DELETE FROM progressive_remote_evidence_receipts WHERE sim_job_id=${executionId}::uuid AND result_attempt_id=${raw.id}::uuid`); }],
      ["tampered raw coefficients", async (scoped) => { await shadow(scoped, "result_attempts"); return scoped.execute(sql`UPDATE result_attempts SET cl=cl+1 WHERE id=${raw.id}::uuid`); }],
      ["missing manifest", async (scoped) => { await shadow(scoped, "solver_evidence_artifacts"); return scoped.execute(sql`DELETE FROM solver_evidence_artifacts WHERE result_attempt_id=${raw.id}::uuid AND kind='manifest'`); }],
      ["foreign evidence token", async (scoped) => { await shadow(scoped, "progressive_cfd_evidence"); return scoped.execute(sql`UPDATE progressive_cfd_evidence SET attempt_token=${envelope.scope.units[1].token}::uuid WHERE result_attempt_id=${raw.id}::uuid`); }],
      ["live result owner", async (scoped) => {
        const owner = randomUUID();
        await scoped.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status)
          SELECT ${owner}::uuid,${owner},airfoil_id,bc_ids,reference_chord_m,'running' FROM sim_jobs WHERE id=${executionId}::uuid`);
        return scoped.execute(sql`UPDATE results SET sim_job_id=${owner}::uuid,status='running' WHERE id=${raw.resultId}::uuid`);
      }],
      ["live successor unit", async (scoped) => {
        const newer = randomUUID();
        await shadow(scoped, "progressive_cfd_attempts");
        await shadow(scoped, "progressive_cfd_units");
        await scoped.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
          SELECT ${newer}::uuid,unit_id,'live successor',execution_recipe_id,clock_timestamp(),clock_timestamp()+interval '1 hour','running'
          FROM progressive_cfd_attempts WHERE token=${envelope.scope.units[0].token}::uuid`);
        return scoped.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${newer}::uuid,
          lease_owner='live successor',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${envelope.scope.units[0].unitId}::uuid`);
      }],
    ];
    for (const [label, mutate] of refusals) await withRollbackFixture(connection, `Restore historical publication refusal: ${label}`, async (scoped) => {
      await mutate(scoped);
      try { await settleProgressiveRemoteJob(scoped, executionId); } catch (error) { expect(error).toBeInstanceOf(Error); }
      expect(await scoped.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`), label).toEqual([{ current_result_attempt_id: null }]);
    });
    // A distinct solve has its own job/attempt identity and registered archive;
    // it must not violate per-job/result/AoA/regime uniqueness or borrow custody.
    const selectedFixture = async (scoped: DB, fidelity: "urans_full" | "urans_precalc" | "rans") => {
      const id = randomUUID(), jobId = randomUUID();
      // Build steady evidence independently: the URANS template has stalled=true
      // after ingestion and carries unsteady history that does not belong to RANS.
      const point: PolarPoint = fidelity === "rans" ? {
        aoa_deg: raw.aoaDeg, case_slug: raw.engineCaseSlug,
        cl: raw.cl, cd: raw.cd, cm: raw.cm,
        converged: true, unsteady: false, first_order_fallback: false,
        images: {}, error: null, fidelity, engine: accepted.engine,
        evidence_artifacts: accepted.evidence_artifacts,
      } : { ...accepted, fidelity };
      const payload = JSON.parse(JSON.stringify(solverPointEvidencePayload(point, {
        fidelity, meshRecoveryVersion: result.mesh_recovery_version,
      })));
      await scoped.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,campaign_id,reference_chord_m,status,engine_state)
        SELECT ${jobId}::uuid,${jobId},airfoil_id,bc_ids,simulation_preset_revision_id,campaign_id,reference_chord_m,'done','completed'
        FROM sim_jobs WHERE id=${executionId}::uuid`);
      const [selected] = await scoped.insert(resultAttempts).values({
        ...raw, id, simJobId: jobId, engineJobId: jobId, solvedAt: new Date(), createdAt: new Date(),
        status: "done", source: "solved", regime: fidelity === "rans" ? "rans" : "urans",
        converged: point.converged, unsteady: point.unsteady, stalled: stalledForPoint(point),
        firstOrderFallback: point.first_order_fallback, validForPolar: validForPolarPoint(point),
        error: point.error ?? null, evidencePayload: payload,
      }).returning();
      const originalArtifacts = await scoped.select().from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.resultAttemptId, raw.id));
      const originalBundle = originalArtifacts.find((artifact) => artifact.kind === "engine_bundle")!;
      const originalManifest = originalArtifacts.find((artifact) => artifact.kind === "manifest")!;
      const { remoteEvidenceUploadId: _originalUpload, ...metadata } = originalBundle.metadata as Record<string, unknown>;
      const identity = { ...metadata, verifiedAt: new Date(String(metadata.verifiedAt)) } as unknown as
        Parameters<typeof registerVerifiedBrokeredEvidenceArchive>[1]["identity"];
      const artifacts = [];
      for (const artifact of [originalBundle, originalManifest]) artifacts.push((await scoped.insert(solverEvidenceArtifacts).values({
        ...artifact, id: randomUUID(), resultAttemptId: id, simJobId: jobId, engineJobId: jobId,
        metadata: artifact.kind === "engine_bundle" ? metadata : artifact.metadata,
      }).returning())[0]);
      await registerVerifiedBrokeredEvidenceArchive(scoped, {
        resultId: raw.resultId!, resultAttemptId: id, sourceArtifactId: artifacts[0].id,
        manifestArtifactId: artifacts[1].id, evidenceBase: "isolated-case", identity, memberSet: progressiveArchiveMembers,
      });
      await scoped.insert(resultMedia).values({ resultId: raw.resultId!, resultAttemptId: id,
        kind: "video", role: "instantaneous", field: "velocity", mimeType: "video/mp4",
        storageKey: `isolated/${id}.mp4`, sha256: "a".repeat(64), byteSize: 1 });
      await refreshPolarClassificationsForJob(scoped, String(job.airfoil_id), String(job.simulation_preset_revision_id), jobId);
      const classifications = await scoped.execute(sql`SELECT state,reasons FROM result_classifications WHERE result_attempt_id=${id}::uuid`);
      expect(classifications, `Selected fixture ${incomingFidelity}/${fidelity}/${retired}: ${JSON.stringify(classifications)}`)
        .toEqual([{ state: "accepted", reasons: [] }]);
      await scoped.execute(sql`UPDATE results SET current_result_attempt_id=${id}::uuid,sim_job_id=${jobId}::uuid,
        engine_job_id=${jobId},status='done',source='solved',regime=${selected.regime}::regime,
        cl=${selected.cl},cd=${selected.cd},cm=${selected.cm},fidelity=${fidelity}
        WHERE id=${raw.resultId}::uuid`);
      return { id, jobId };
    };
    const selectedState = async (scoped: DB, id: string, jobId: string) => {
      const state = [await protectedState(scoped)];
      for (const [table, column, value] of [
        ["results", "id", raw.resultId!], ["result_attempts", "id", id],
        ["sim_jobs", "id", jobId], ["result_classifications", "result_attempt_id", id],
        ["solver_evidence_archives", "result_attempt_id", id], ["solver_evidence_artifacts", "result_attempt_id", id],
      ]) state.push(analysisContentHash(await scoped.execute(sql`SELECT to_jsonb(row) row FROM ${sql.identifier(table)} row
        WHERE ${sql.identifier(column)}=${value}::uuid ORDER BY to_jsonb(row)::text`)));
      return analysisContentHash(state);
    };
    for (const fidelity of ["urans_full", "urans_precalc", "rans"] as const)
      await withRollbackFixture(connection, `Selected fidelity (${incomingFidelity}/${fidelity}/${retired})`, async (scoped) => {
        const selected = await selectedFixture(scoped, fidelity);
        const snapshot = await selectedState(scoped, selected.id, selected.jobId);
        const sufficient = fidelity === "urans_full" || (incomingFidelity === "urans_precalc" && fidelity === "urans_precalc");
        for (let replay = 0; replay < 2; replay++) {
          const outcome = await settleProgressiveRemoteJob(scoped, executionId);
          expect(outcome).toMatchObject(sufficient
            ? { kind: "settled", counts: { complete: 0 } }
            : { kind: "waiting", reason: "accepted_point_publication" });
          expect(await selectedState(scoped, selected.id, selected.jobId)).toBe(snapshot);
          const [retiredJob] = await scoped.execute(sql`SELECT "ingestedAt" IS NOT NULL ingested FROM sim_jobs WHERE id=${executionId}::uuid`);
          expect(retiredJob.ingested).toBe(sufficient);
          const pending = await scoped.execute(progressiveSettlementJobsSql([executionId]));
          expect(pending.map((row) => row.sim_job_id)).toEqual(sufficient ? [] : [executionId]);
          if (sufficient && replay === 0) {
            for (const reason of ["active promise", "blocked unit", "missing canonical"] as const)
              await withRollbackFixture(scoped, `Retain explicit settlement repair (${reason})`, async (repair) => {
                if (reason === "active promise") await repair.execute(sql`UPDATE sync_sweep_promises SET status='active'
                  WHERE id=${envelope.promiseId}::uuid`);
                else if (reason === "blocked unit") await repair.execute(sql`UPDATE progressive_cfd_units SET state='blocked'
                  WHERE id=${envelope.scope.units[1].unitId}::uuid`);
                else await repair.execute(sql`UPDATE results SET current_result_attempt_id=NULL WHERE id=${raw.resultId}::uuid`);
                expect((await repair.execute(progressiveSettlementJobsSql([executionId]))).map((row) => row.sim_job_id), reason)
                  .toEqual([executionId]);
              });
          }
        }
      });
    for (const guard of ["rejected", "missing classification", "missing selected raw", "wrong airfoil", "wrong revision", "wrong AoA",
      "selected archive missing", "selected manifest missing", "missing physical receipt", "missing archive",
      "live result owner", "live successor unit", "live ingest owner"] as const)
      await withRollbackFixture(connection, `Refuse selected canonical retirement (${guard}/${incomingFidelity}/${retired})`, async (scoped) => {
        const selected = await selectedFixture(scoped, "urans_full");
        if (guard === "rejected") await scoped.execute(sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${selected.id}::uuid`);
        else if (guard === "missing classification") await scoped.execute(sql`DELETE FROM result_classifications WHERE result_attempt_id=${selected.id}::uuid`);
        else if (guard === "missing selected raw") {
          await shadow(scoped, "result_attempts");
          await scoped.execute(sql`DELETE FROM result_attempts WHERE id=${selected.id}::uuid`);
        } else if (["wrong airfoil", "wrong revision", "wrong AoA"].includes(guard)) {
          await shadow(scoped, "result_attempts");
          const mutation = guard === "wrong airfoil" ? sql`airfoil_id=${randomUUID()}::uuid`
            : guard === "wrong revision" ? sql`simulation_preset_revision_id=${randomUUID()}::uuid` : sql`aoa_deg=aoa_deg+0.25`;
          await scoped.execute(sql`UPDATE result_attempts SET ${mutation} WHERE id=${selected.id}::uuid`);
        } else if (guard === "selected archive missing") {
          await shadow(scoped, "solver_evidence_archives");
          await scoped.execute(sql`DELETE FROM solver_evidence_archives WHERE result_attempt_id=${selected.id}::uuid`);
        } else if (guard === "selected manifest missing") {
          await shadow(scoped, "solver_evidence_artifacts");
          await scoped.execute(sql`DELETE FROM solver_evidence_artifacts WHERE result_attempt_id=${selected.id}::uuid AND kind='manifest'`);
        } else if (guard === "live ingest owner") {
          await scoped.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
            ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${selected.jobId}::uuid`);
        } else await refusals.find(([label]) => label === guard)![1](scoped);
        const snapshot = await selectedState(scoped, selected.id, selected.jobId);
        let outcome: Awaited<ReturnType<typeof settleProgressiveRemoteJob>> | undefined;
        try { outcome = await settleProgressiveRemoteJob(scoped, executionId); }
        catch (error) { expect(error, guard).toBeInstanceOf(Error); }
        expect(outcome?.kind === "settled" && !("evidencePending" in outcome && outcome.evidencePending), guard).toBe(false);
        expect(await selectedState(scoped, selected.id, selected.jobId), guard).toBe(snapshot);
        expect(await scoped.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`), guard).toEqual([{ ingestedAt: null }]);
      });
    for (const verdict of ["exclude", "defer"] as const)
      for (const occupied of [false, true])
        await withRollbackFixture(connection, `Retire reviewed history without publication (${verdict}/${occupied}/${incomingFidelity}/${retired})`, async (scoped) => {
          const selected = occupied ? await selectedFixture(scoped, "urans_full") : null;
          await scoped.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
            VALUES(${raw.resultId}::uuid,${verdict},'reviewed historical retirement')`);
          const canonicalBefore = await scoped.execute(sql`SELECT * FROM results WHERE id=${raw.resultId}::uuid`);
          const historyBefore = await protectedState(scoped);
          const selectedBefore = selected ? await selectedState(scoped, selected.id, selected.jobId) : null;
          // Review prevents publishing the old point, including into an empty
          // slot. Its complete retained custody still permits job retirement.
          expect((await readStoppedAcceptedProgressivePublication(scoped, executionId))?.attemptIds).toEqual([]);
          for (let replay = 0; replay < 2; replay++) {
            expect(await settleProgressiveRemoteJob(scoped, executionId))
              .toMatchObject({ kind: "settled", counts: { complete: 0 } });
            expect(await scoped.execute(sql`SELECT * FROM results WHERE id=${raw.resultId}::uuid`)).toEqual(canonicalBefore);
            expect(await protectedState(scoped)).toBe(historyBefore);
            if (selected) expect(await selectedState(scoped, selected.id, selected.jobId)).toBe(selectedBefore);
            expect(await scoped.execute(sql`SELECT "ingestedAt" IS NOT NULL ingested FROM sim_jobs WHERE id=${executionId}::uuid`))
              .toEqual([{ ingested: true }]);
            expect(await scoped.execute(progressiveSettlementJobsSql([executionId]))).toEqual([]);
          }
        });
    for (const change of ["classification", "review"] as const)
      await withRollbackFixture(connection, "Revalidate publication under cache locks", async (scoped) => {
        const publication = await readStoppedAcceptedProgressivePublication(scoped, executionId);
        expect(publication?.attemptIds).toEqual([raw.id]);
        if (change === "classification") await scoped.execute(sql`UPDATE result_classifications SET state='rejected'
          WHERE result_attempt_id=${raw.id}::uuid`);
        else await scoped.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
          VALUES(${raw.resultId}::uuid,'exclude','publication race fixture')`);
        await expect(promoteRetainedProgressiveAttempts(scoped, { ...publication!, stoppedPublication: true })).rejects.toThrow("Stopped accepted publication");
        expect(await scoped.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`)).toEqual([{ current_result_attempt_id: null }]);
      });
    expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled", counts: { complete: 0 } });
    expect(await connection.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`)).toEqual([{ current_result_attempt_id: raw.id }]);
    expect(await connection.execute(sql`SELECT id FROM results WHERE current_result_attempt_id=${ids[1]}::uuid`)).toHaveLength(0);
    const [cache] = await connection.execute(sql`SELECT accepted_point_count,evidence_signature FROM polar_fit_sets
      WHERE airfoil_id=${job.airfoil_id}::uuid AND simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid`);
    expect(cache).toMatchObject({ accepted_point_count: 1 });
    expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled", counts: { complete: 0 } });
    expect(await protectedState(connection)).toBe(before);
    expect(await connection.execute(sql`SELECT accepted_point_count,evidence_signature FROM polar_fit_sets
      WHERE airfoil_id=${job.airfoil_id}::uuid AND simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid`)).toEqual([cache]);
    await withProgressiveSyncApi(connection, async (app) => {
      await registerRoutes(app);
      const detail = await app.inject({ method: "GET", url: `/api/airfoils/${job.slug}?revisionId=${job.simulation_preset_revision_id}` });
      expect(detail.statusCode, detail.body).toBe(200);
      const points = detail.json().polars.flatMap((entry: { points: Array<{ resultId?: string }> }) => entry.points);
      expect(points.some((point: { resultId?: string }) => point.resultId === raw.resultId)).toBe(true);
      const sim = await app.inject({ method: "GET", url: `/api/airfoils/${job.slug}/sim?resultId=${raw.resultId}&resultAttemptId=${raw.id}` });
      expect(sim.statusCode, sim.body).toBe(200);
      expect(sim.json()).toMatchObject({ resultId: raw.resultId });
    });
    if (incomingFidelity === "urans_full" && !retired) {
      const { verifyCurrentPreciseEvidenceReuse } = await import("./progressive-current-evidence-reuse-fixture");
      await verifyCurrentPreciseEvidenceReuse(connection, envelope, raw.id);
    }
  });
}

async function verifyRestoredOriginalMediaRetry(db: DB, executionId: string, attemptId: string) {
  const { requeueRestoredProgressiveMediaRepair } = await import("../src/media-repair");
  await withRollbackFixture(db, "Restore stopped registered media recovery fixture", async tx => {
    const [source] = await tx.execute(sql`SELECT raw.result_id,raw.engine_case_slug,manifest.sha256,receipt.point_content_signature
      FROM result_attempts raw JOIN progressive_remote_evidence_receipts receipt ON receipt.result_attempt_id=raw.id AND NOT receipt.storage_only
      JOIN solver_evidence_artifacts manifest ON manifest.result_attempt_id=raw.id AND manifest.kind='manifest'
      WHERE raw.id=${attemptId}::uuid AND raw.sim_job_id=${executionId}::uuid`);
    const cell = String(source.result_id), signature = String(source.point_content_signature);
    const signal = await tx.execute(sql`SELECT raw.cl,raw.cd,raw.cm,raw.valid_for_polar,cell.current_result_attempt_id
      FROM result_attempts raw JOIN results cell ON cell.id=raw.result_id WHERE raw.id=${attemptId}::uuid`);
    const reason = `media-repair result ${cell} has no usable stored evidence manifest`;
    await tx.execute(sql`UPDATE sim_jobs SET status='done',"ingestedAt"=clock_timestamp(),ingest_lease_token=NULL,ingest_lease_expires_at=NULL
      WHERE id=${executionId}::uuid`);
    await tx.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE sim_job_id=${executionId}::uuid`);
    await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
    await tx.execute(sql`UPDATE results SET sim_job_id=NULL WHERE id=${cell}::uuid`);
    const [repair] = await tx.execute(sql`INSERT INTO result_media_repairs(result_id,result_attempt_id,state,evidence_signature,background_owner,
      attempt_count,max_attempts,last_error,"updatedAt") VALUES(${cell}::uuid,${attemptId}::uuid,'blocked',
      concat_ws(':',${executionId}::text,${String(source.engine_case_slug)}::text,${String(source.sha256)}::text),true,3,3,${reason},clock_timestamp())
      ON CONFLICT(result_id) DO UPDATE SET result_attempt_id=excluded.result_attempt_id,state=excluded.state,evidence_signature=excluded.evidence_signature,
        attempt_count=3,max_attempts=3,last_error=excluded.last_error,claim_token=NULL,claim_expires_at=NULL,"updatedAt"=excluded."updatedAt" RETURNING id`);
    const requeue = (target: DB, sig = signature) => requeueRestoredProgressiveMediaRepair(target, cell, attemptId, sig);
    expect(await requeue(tx)).toBe(false);
    await tx.execute(sql`INSERT INTO result_media(result_id,result_attempt_id,kind,field,role,storage_key,mime_type,
      evidence_sha256,sha256,byte_size,"createdAt") VALUES(${cell}::uuid,${attemptId}::uuid,'video','pressure','instantaneous',
      'isolated/restored-pressure.mp4','video/mp4',${String(source.sha256)},${"e".repeat(64)},300,clock_timestamp())`);
    expect(await requeue(tx,"0".repeat(64))).toBe(false);
    await withRollbackFixture(tx,"Refuse unrelated repair failures",async nested => {
      await nested.execute(sql`UPDATE result_media_repairs SET last_error='renderer returned incomplete frames' WHERE id=${repair.id}::uuid`);
      expect(await requeue(nested)).toBe(false);
    });
    expect(await requeue(tx)).toBe(true);
    expect(await requeue(tx)).toBe(false);
    expect(await tx.execute(sql`SELECT state,attempt_count,max_attempts FROM result_media_repairs WHERE id=${repair.id}::uuid`))
      .toEqual([{state:"pending",attempt_count:2,max_attempts:3}]);
    await tx.execute(sql`UPDATE result_media_repairs SET state='blocked',attempt_count=3,last_error=${reason},"updatedAt"=clock_timestamp() WHERE id=${repair.id}::uuid`);
    expect(await requeue(tx)).toBe(false);
    expect(await tx.execute(sql`SELECT raw.cl,raw.cd,raw.cm,raw.valid_for_polar,cell.current_result_attempt_id
      FROM result_attempts raw JOIN results cell ON cell.id=raw.result_id WHERE raw.id=${attemptId}::uuid`)).toEqual(signal);
  });
}

async function verifyOriginalStoppedOwnerPublication(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, ids: string[], slug: string, matchesRecipe: boolean) {
  const job = envelope.scope.executionId;
  await withRollbackFixture(db, "Restore wholly owned stopped final", async c => {
    await c.execute(sql`UPDATE sim_jobs SET status='ingesting',engine_state='completed',"ingestedAt"=NULL,
      ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${job}::uuid`);
    await c.execute(sql`UPDATE progressive_cfd_units u SET lease_until=clock_timestamp()-interval '2 minutes'
      FROM progressive_cfd_attempts a WHERE a.sim_job_id=${job}::uuid AND a.unit_id=u.id AND u.lease_token=a.token`);
    await c.execute(sql`UPDATE results SET status='queued',current_result_attempt_id=NULL,sim_job_id=${job}::uuid
      WHERE id IN (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid)`);
    const snapshot = (tx: DB) => tx.execute(sql`SELECT a.token,a.outcome,a.finished_at,u.id,u.state,u.lease_token,u.lease_owner,u.lease_until,
      a.active_seconds,u.active_budget_seconds,u.attempts FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      WHERE a.sim_job_id=${job}::uuid ORDER BY u.id`);
    const before = await snapshot(c);
    expect(before).toHaveLength(8);
    expect(before.every(r => r.outcome === "running" && r.finished_at == null && r.state === "leased" && r.token === r.lease_token)).toBe(true);
    const pointers = (tx: DB) => tx.execute(sql`SELECT cell.id,cell.current_result_attempt_id AS picked FROM result_attempts raw
      JOIN results cell ON cell.id=raw.result_id WHERE raw.sim_job_id=${job}::uuid AND cell.current_result_attempt_id IS NOT NULL ORDER BY cell.id`);
    await withRollbackFixture(c, "Preserve an unexpired original lease", async tx => {
      await tx.execute(sql`UPDATE progressive_cfd_units SET lease_until=clock_timestamp()+interval '1 hour'
        WHERE id=${envelope.scope.units[0].unitId}::uuid`);
      await settleProgressiveRemoteJob(tx, job);
      expect(await pointers(tx)).toHaveLength(0);
    });
    await withRollbackFixture(c, "Preserve live ingestion ownership", async tx => {
      await tx.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
        WHERE id=${job}::uuid`);
      await settleProgressiveRemoteJob(tx, job);
      expect(await pointers(tx)).toHaveLength(0);
    });
    expect(await settleProgressiveRemoteJob(c, job)).toMatchObject({ kind: "waiting" });
    const published = await pointers(c);
    expect(published.map(r => r.picked).sort()).toEqual(matchesRecipe ? [...ids].sort() : []);
    expect(await snapshot(c)).toEqual(before);
    expect(await c.execute(sql`SELECT j.status,j."ingestedAt",p.status AS promise FROM sim_jobs j JOIN sync_sweep_promises p
      ON p.id=${envelope.promiseId}::uuid WHERE j.id=${job}::uuid`)).toEqual([{status:"ingesting",ingestedAt:null,promise:"active"}]);
    expect(await settleProgressiveRemoteJob(c, job)).toMatchObject({ kind: "waiting" });
    expect(await pointers(c)).toEqual(published);
    await withProgressiveSyncApi(c, async app => {
      await registerRoutes(app);
      const [row] = await c.execute(sql`SELECT simulation_preset_revision_id AS revision FROM sim_jobs WHERE id=${job}::uuid`);
      const detail = await app.inject({method:"GET",url:`/api/airfoils/${slug}?revisionId=${row.revision}`});
      expect(detail.statusCode, detail.body).toBe(200);
      const points = detail.json().polars.flatMap((p: {points: Array<{resultId: string; classificationState: string}>}) => p.points);
      for (const r of published) expect(points).toContainEqual(expect.objectContaining({resultId:r.id,classificationState:"accepted"}));
    });
  });
}

// The signed final has eight cases. Five have individually authenticated accepted
// RANS receipts, two physical sources have not arrived and one is diagnostic only.
async function verifyIncompleteStoppedPublication(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, ids: string[]) {
  const job = envelope.scope.executionId;
  expect(ids).toHaveLength(5);
  await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='completed',"ingestedAt"=NULL
    WHERE id=${job}::uuid`);
  await db.execute(sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${envelope.promiseId}::uuid`);
  await db.execute(sql`UPDATE sync_sweep_promise_points SET status='expired' WHERE promise_id=${envelope.promiseId}::uuid AND status='active'`);
  await db.execute(sql`UPDATE progressive_cfd_attempts a SET outcome=CASE WHEN u.aoa_deg<8 THEN 'cancelled' ELSE 'failed' END,
      finished_at=clock_timestamp() FROM progressive_cfd_units u WHERE u.id=a.unit_id AND a.sim_job_id=${job}::uuid`);
  await db.execute(sql`UPDATE progressive_cfd_units SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${job}::uuid)`);
  await db.execute(sql`UPDATE results SET status='pending',sim_job_id=NULL,current_result_attempt_id=NULL
    WHERE id IN (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid)`);
  const selected = (c: DB) => c.execute(sql`SELECT cell.current_result_attempt_id AS id FROM result_attempts raw
    JOIN results cell ON cell.id=raw.result_id WHERE raw.sim_job_id=${job}::uuid AND cell.current_result_attempt_id IS NOT NULL ORDER BY cell.aoa_deg`);
  const history = async (c: DB) => analysisContentHash(await c.execute(sql`SELECT a.token,to_jsonb(a) AS attempt,to_jsonb(u) AS unit,
    to_jsonb(e) AS receipt,to_jsonb(raw) AS raw FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
    LEFT JOIN progressive_cfd_evidence e ON e.attempt_token=a.token LEFT JOIN result_attempts raw ON raw.id=e.result_attempt_id
    WHERE a.sim_job_id=${job}::uuid ORDER BY a.token,raw.id`));
  const incomplete = { kind: "waiting", reason: "raw_evidence", pendingCount: 2 };
  expect(await readProgressiveRemoteRetention(db, job)).toMatchObject(incomplete);
  expect(await selected(db)).toHaveLength(0);
  await withRollbackFixture(db, "an unrelated original lease cannot own its accepted peers", async c => {
    const last = envelope.scope.units[7];
    await c.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE token=${last.token}::uuid`);
    await c.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${last.token}::uuid,
      lease_owner=(SELECT owner FROM progressive_cfd_attempts WHERE token=${last.token}::uuid),lease_until=clock_timestamp()+interval '1 hour'
      WHERE id=${last.unitId}::uuid`);
    const publication = await readStoppedAcceptedProgressivePublication(c, job);
    expect([...(publication?.attemptIds ?? [])].sort()).toEqual([...ids].sort());
    expect(await promoteRetainedProgressiveAttempts(c, { ...publication!, stoppedPublication: true })).toBe(true);
    expect(await c.execute(sql`SELECT lease_token FROM progressive_cfd_units WHERE id=${last.unitId}::uuid`)).toEqual([{ lease_token:last.token }]);
  });
  // A later physical attempt can be finished and unleased when the old report
  // arrives. Its cell still belongs to that successor.
  await withRollbackFixture(db, "withhold reviewed and physically superseded peers", async c => {
    const prior = await readStoppedAcceptedProgressivePublication(c, job);
    expect([...(prior?.attemptIds ?? [])].sort()).toEqual([...ids].sort());
    const unit = envelope.scope.units[0];
    const next = randomUUID();
    await c.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status,"ingestedAt")
      SELECT ${next}::uuid,${next},airfoil_id,bc_ids,reference_chord_m,'failed',clock_timestamp() FROM sim_jobs WHERE id=${job}::uuid`);
    await c.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,outcome,finished_at,active_seconds)
      SELECT ${randomUUID()}::uuid,unit_id,'later physical execution',execution_recipe_id,${next}::uuid,clock_timestamp(),clock_timestamp(),'failed',clock_timestamp(),35
      FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`);
    await c.execute(sql`UPDATE progressive_cfd_units SET state='gap',attempts=attempts+1,active_seconds=active_seconds+35 WHERE id=${unit.unitId}::uuid`);
    await c.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
      SELECT result_id,'defer','stopped publication fixture' FROM result_attempts WHERE id=${ids[1]}::uuid`);
    const otherPromise = randomUUID();
    await c.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
      SELECT ${otherPromise}::uuid,${envelope.solverId}::uuid,airfoil_id,simulation_preset_revision_id,1,clock_timestamp()+interval '1 hour'
      FROM result_attempts WHERE id=${ids[2]}::uuid`);
    await c.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
      SELECT ${otherPromise}::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg FROM result_attempts WHERE id=${ids[2]}::uuid`);
    // The cache-write recheck must refuse the original list even when it was
    // eligible before the new execution and review appeared.
    await expect(promoteRetainedProgressiveAttempts(c, { ...prior!, stoppedPublication: true }))
      .rejects.toThrow("Stopped accepted publication");
    expect(await selected(c)).toEqual([]);
    const before = await history(c);
    await settleProgressiveRemoteJob(c,job);
    expect(await selected(c)).toEqual(ids.slice(3).map(id => ({ id })));
    expect(await history(c)).toBe(before);
  });
  const before = await history(db);
  for (let replay=0; replay<2; replay++) {
    await settleProgressiveRemoteJob(db,job);
    expect(await selected(db)).toEqual(ids.map(id => ({ id })));
    expect(await readProgressiveRemoteRetention(db, job)).toMatchObject(incomplete);
    expect(await db.execute(sql`SELECT status,"ingestedAt" FROM sim_jobs WHERE id=${job}::uuid`))
      .toEqual([{status:"cancelled",ingestedAt:null}]);
    expect(await db.execute(sql`SELECT accepted_point_count FROM polar_fit_sets WHERE is_current AND
      (airfoil_id,simulation_preset_revision_id)=(SELECT airfoil_id,simulation_preset_revision_id FROM sim_jobs WHERE id=${job}::uuid)`))
      .toEqual([{accepted_point_count:5}]);
    expect(await history(db)).toBe(before);
  }
}

async function verifyMixedStoppedPublication(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, ids: string[]) {
  const job = envelope.scope.executionId;
  expect(envelope.scope.units).toHaveLength(8);
  expect(ids).toHaveLength(3);
  const [acceptedA, acceptedB, rejected] = ids;
  const signedUnits = envelope.scope.units;
  const ended = sql.join(signedUnits.slice(3).map(u => sql`${u.token}::uuid`), sql`,`);
  await db.execute(sql`UPDATE sim_jobs SET status='ingesting', engine_state='cancelled', "ingestedAt"=NULL,
    ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${job}::uuid`);
  await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp(),
    error='terminal execution has no measured case evidence' WHERE token IN (${ended})`);
  await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE token IN (${ended}))`);
  await db.execute(sql`UPDATE progressive_cfd_units SET lease_until=clock_timestamp()-interval '2 minutes'
    WHERE lease_token IN (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${job}::uuid AND outcome='running')`);
  await db.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE id=${signedUnits[0].unitId}::uuid`);
  const pointers = (db: DB) => db.execute(sql`SELECT raw.id,cell.current_result_attempt_id AS selected
    FROM result_attempts raw JOIN results cell ON cell.id=raw.result_id WHERE raw.sim_job_id=${job}::uuid ORDER BY raw.id`);
  expect((await pointers(db)).every(row => row.selected == null)).toBe(true);
  const omitted = await db.execute(sql`SELECT token,outcome,active_seconds,finished_at FROM progressive_cfd_attempts WHERE token IN (${ended}) ORDER BY token`);
  async function competing(scoped: DB, index: number) {
    const successor = randomUUID();
    await scoped.execute(sql`UPDATE progressive_cfd_attempts SET outcome='cancelled', finished_at=clock_timestamp()
      WHERE token=${signedUnits[index].token}::uuid AND outcome='running'`);
    await scoped.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
      SELECT ${successor}::uuid,unit_id,'overlapping owner',execution_recipe_id,clock_timestamp(),clock_timestamp()+interval '1 hour','running'
      FROM progressive_cfd_attempts WHERE token=${signedUnits[index].token}::uuid`);
    await scoped.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${successor}::uuid,lease_owner='overlapping owner',
      lease_until=clock_timestamp()+interval '1 hour' WHERE id=${signedUnits[index].unitId}::uuid`);
    return successor;
  }
  await withRollbackFixture(db, "Current competing owner retains its cell", async scoped => {
    const other=await competing(scoped,1);
    expect((await readStoppedAcceptedProgressivePublication(scoped, job, false, "ingesting"))?.attemptIds)
      .toEqual([acceptedB]);
    const outcome=await settleProgressiveRemoteJob(scoped,job);
    expect(outcome).toMatchObject({kind:"waiting",reason:"accepted_point_publication"});
    const selected=await pointers(scoped);
    expect(selected.find(v=>v.id===acceptedA)?.selected).toBeNull();
    expect(selected.find(v=>v.id===acceptedB)?.selected).toBe(acceptedB);
    expect(selected.find(v=>v.id===rejected)?.selected).toBeNull();
    expect(await scoped.execute(sql`SELECT lease_token FROM progressive_cfd_units WHERE id=${signedUnits[1].unitId}::uuid`))
      .toEqual([{lease_token:other}]);
  });
  const unrelated=await competing(db,7);
  const result=await settleProgressiveRemoteJob(db,job);
  expect(result).toMatchObject({kind:"settled",counts:{complete:2}});
  const selected=await pointers(db);
  expect(selected.find(v=>v.id===acceptedA)?.selected).toBe(acceptedA);
  expect(selected.find(v=>v.id===acceptedB)?.selected).toBe(acceptedB);
  expect(selected.find(v=>v.id===rejected)?.selected).toBeNull();
  expect(await db.execute(sql`SELECT token,outcome,active_seconds,finished_at FROM progressive_cfd_attempts WHERE token IN (${ended}) ORDER BY token`)).toEqual(omitted);
  expect(await db.execute(sql`SELECT lease_token FROM progressive_cfd_units WHERE id=${signedUnits[7].unitId}::uuid`))
    .toEqual([{lease_token:unrelated}]);
  const [closed]=await db.execute(sql`SELECT status,"ingestedAt" AS ingested FROM sim_jobs WHERE id=${job}::uuid`);
  expect(closed.status).toBe("cancelled");
  expect(closed.ingested).not.toBeNull();
  const [cache]=await db.execute(sql`SELECT fitted.accepted_point_count FROM polar_fit_sets fitted JOIN sim_jobs j ON j.airfoil_id=fitted.airfoil_id
    AND j.simulation_preset_revision_id=fitted.simulation_preset_revision_id WHERE j.id=${job}::uuid AND fitted.is_current`);
  expect(cache.accepted_point_count).toBe(2);
}

export async function verifyPriorRawStoppedProgressiveSettlement(db: DB, envelope: ProgressiveRemoteExecutionEnvelope) {
  await verifyCancelledAcceptedPublication(db, envelope);
  const restore = new Error("Restore final progress with prior raw failures");
  await db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const executionId = envelope.scope.executionId;
    expect(envelope.scope.units).toHaveLength(7);
    const result = progressiveRemoteEvidenceResult(envelope);
    result.mesh_recovery_version = 3;
    const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
      WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
    result.polars[0].reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
    const base = result.polars[0].attempts![0];
    const reported = envelope.scope.units.slice(0, 3).map((unit, index) => ({
      ...base, aoa_deg: unit.alpha, case_slug: `prior-raw-case-${index}`,
      fidelity: "urans_full" as const,
      cl: null, cd: null, cm: null, converged: false,
      failure_disposition: index === 0 ? "hard_solver" as const : "infrastructure" as const,
      error: index === 0 ? "Retained nonconverged physical history" : "Retained infrastructure attempt",
      evidence_artifacts: index === 0 ? base.evidence_artifacts : [],
      ...(index === 0 ? { force_history: { t: [0, 0.1, 0.2, 0.3], cl: [0.4, 0.4, 0.4, 0.4],
        cd: [0.03, 0.03, 0.03, 0.03], cm: [0, 0, 0, 0], window_start: 0, source_start_time: 0 } } : {}),
    }));
    result.polars[0].attempts = reported;
    const early: ProgressiveRemoteReport = {
      version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
      assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: executionId, state: "failed", total_cases: 7, completed_cases: 2 }, result, stopProof: null,
    };
    await storeProgressiveRemoteReport(connection, {
      executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report: early,
    });
    expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: early.sequence });
    const token = "isolated-prior-raw-credential";
    const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN('polars','sweeps')`);
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
      WHERE id=${envelope.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
      request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
      WHERE id=${envelope.promiseId}::uuid`);
    const sources = progressiveReportedPointSources(result);
    await withProgressiveSyncApi(connection, async (app) => {
      for (const source of sources.slice(0, 2)) {
        const delivery = {
          solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
          aoaDeg: source.point.aoa_deg, engineCaseSlug: source.point.case_slug!,
          remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
          progressiveEvidence: { sequence: early.sequence, reportContentSignature: analysisContentHash(early), pointContentSignature: source.contentSignature },
        };
        const resolved = await resolveProgressiveRemoteEvidence(connection, delivery);
        expect(resolved).not.toBeNull();
        const response = await app.inject({ method: "POST", url: "/api/sync/v1/polars",
          headers: { "x-xfoilfoam-solver-token": token },
          payload: { promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
            results: [{ ...delivery, fieldExtents: [], evidenceArtifacts: [], media: [] }] } });
        expect(response.statusCode, response.body).toBe(200);
        const receipt = response.json().progressiveEvidenceReceipts[0];
        expect(receipt.storageOnly).toBe(false);
        if (source === sources[0]) await retainStoppedArchive(connection, delivery, String(receipt.resultAttemptId));
      }
    });
    const before = await connection.execute(sql`SELECT point_content_signature,result_attempt_id,storage_only
      FROM progressive_remote_evidence_receipts WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature`);
    expect(before).toHaveLength(2);
    const final = structuredClone(early);
    final.sequence = early.sequence + 1;
    final.result!.state = "failed";
    final.stopProof = { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
      fence: "terminal_result", ownership_basis: "recorded_execution_namespace" };
    await withProgressiveSyncApi(connection, async (app) => {
      const response = await app.inject({ method: "POST", url: `/api/sync/v1/progressive-executions/${executionId}/reports`,
        headers: { "x-xfoilfoam-solver-token": token }, payload: { promiseId: envelope.promiseId, report: final } });
      expect(response.statusCode, response.body).toBe(200);
      expect(response.json()).toMatchObject({ received: true, receipt: { sequence: final.sequence, contentSignature: analysisContentHash(final) } });
    });
    const remaining = envelope.scope.units.slice(2).map((unit) => unit.token);
    await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE token IN(${sql.join(remaining.map((token) => sql`${token}::uuid`), sql`, `)})`);
    await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE token IN(${sql.join(remaining.map((token) => sql`${token}::uuid`), sql`, `)}))`);
    const [stillOwned] = await connection.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid AND attempt.outcome='running' AND unit.state='leased' AND unit.lease_token=attempt.token`);
    expect(stillOwned.count).toBe(2);
    expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: final.sequence, stopped: true });
    expect(await connection.execute(sql`SELECT sequence::integer AS sequence FROM progressive_remote_progress_receipts
      WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`)).toEqual([{ sequence: early.sequence }, { sequence: final.sequence }]);
    expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({ kind: "retained", sources: [{}, {}] });
    expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
    const [finished] = await connection.execute(sql`SELECT status,"ingestedAt",completed_cases,total_cases FROM sim_jobs WHERE id=${executionId}::uuid`);
    expect(finished).toMatchObject({ status: "failed", completed_cases: 2, total_cases: 7 });
    expect(finished.ingestedAt).not.toBeNull();
    expect(await connection.execute(sql`SELECT point_content_signature,result_attempt_id,storage_only
      FROM progressive_remote_evidence_receipts WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature`)).toEqual(before);
    const diagnostics = await connection.execute(sql`SELECT point_content_signature,receipt FROM progressive_remote_diagnostic_receipts
      WHERE sim_job_id=${executionId}::uuid`);
    expect(diagnostics).toHaveLength(1);
    expect(diagnostics[0]).toMatchObject({ point_content_signature: sources[2].contentSignature,
      receipt: { kind: "retained-progressive-diagnostic", failureKind: "infrastructure" } });
    expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(2);
    expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid AND valid_for_polar`)).toHaveLength(0);
    expect(await connection.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid AND outcome='running'`)).toHaveLength(0);
    const [original] = await connection.execute(sql`SELECT content_signature FROM progressive_remote_reports
      WHERE sim_job_id=${executionId}::uuid AND sequence=${early.sequence}`);
    expect(original.content_signature).toBe(analysisContentHash(early));
    throw restore;
  }).catch((error) => {
    if (error !== restore) throw error;
  });
}

export async function verifyStoppedFailedProgressiveDelivery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  await verifyDiagnosticOnlyRemoteSettlement(db, envelope);
  for (const variant of ["physical", "running-leased", "running-blocked", "divergent", "nonphysical", "startup", "infrastructure", "hard_solver", "history-without-manifest"] as const) {
    const restore = new Error(`Restore stopped failed delivery ${variant}`);
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const executionId = envelope.scope.executionId;
      const result = progressiveRemoteEvidenceResult(envelope);
      result.mesh_recovery_version = 3;
      const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
        WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
      result.polars[0].reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
      const point = result.polars[0].attempts![0];
      point.cl = null;
      point.cd = null;
      point.cm = null;
      point.converged = false;
      point.failure_disposition = variant === "infrastructure" ? "infrastructure" : "hard_solver";
      point.error = "Isolated authentic terminal failed attempt";
      const physical = !["infrastructure", "hard_solver", "history-without-manifest"].includes(variant);
      if (physical || variant === "history-without-manifest") {
        const samples = Array.from({ length: 64 }, (_, index) => index);
        point.force_history = {
          t: samples.map((index) => index * (variant === "startup" ? 0.000001 : 0.1)),
          cl: samples.map(() => 0.4), cd: samples.map(() => variant === "nonphysical" ? -0.03 : 0.03),
          cm: samples.map(() => 0), samples: samples.length,
          window_start: 0, source_start_time: 0,
        };
      }
      if (variant === "divergent") point.error = "FOAM FATAL ERROR: isolated divergent history";
      if (!physical) point.evidence_artifacts = [];
      result.state = "completed";
      const report: ProgressiveRemoteReport = {
        version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId,
        executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
        status: { job_id: executionId, state: "completed", total_cases: envelope.scope.units.length, completed_cases: 1 },
        result,
        stopProof: {
          version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
          namespace_verified: true, remaining: [], observed_at: new Date().toISOString(),
          error: null, fence: "terminal_result", ownership_basis: "recorded_execution_namespace",
        },
      };
      await storeProgressiveRemoteReport(connection, {
        executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report,
      });
      await applyProgressiveRemoteProgress(connection, executionId);
      const selectedToken = envelope.scope.units[0].token;
      const running = variant === "running-leased" || variant === "running-blocked";
      await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
        WHERE sim_job_id=${executionId}::uuid AND (${!running} OR token<>${selectedToken}::uuid)`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
        WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid
          AND (${!running} OR token<>${selectedToken}::uuid))`);
      if (variant === "running-blocked")
        await connection.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_owner=NULL,lease_until=NULL
          WHERE id=(SELECT unit_id FROM progressive_cfd_attempts WHERE token=${selectedToken}::uuid)`);
      const before = await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.id`);
      if (running) {
        expect(before.find((unit) => unit.token === selectedToken)).toMatchObject({ outcome: "running",
          state: variant === "running-leased" ? "leased" : "blocked",
          lease_token: variant === "running-leased" ? selectedToken : null });
        expect(before.filter((unit) => unit.token !== selectedToken).every((unit) => unit.outcome === "failed" && unit.state === "gap")).toBe(true);
      }
      const source = progressiveReportedPointSources(result)[0];
      const reference = { sequence: 1, reportContentSignature: analysisContentHash(report), pointContentSignature: source.contentSignature };
      const delivery = {
        solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
        aoaDeg: point.aoa_deg, engineCaseSlug: point.case_slug!, progressiveEvidence: reference,
        remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
      };
      const retainedSource = await resolveProgressiveRemoteEvidence(connection, delivery);
      expect(retainedSource).not.toBeNull();
      const projection = progressiveRemotePointProjection(retainedSource!);
      expect(projection.status).toBe("failed");
      const token = "isolated-stopped-failed-credential";
      const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
      await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN('polars','sweeps')`);
      await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
        WHERE id=${envelope.solverId}::uuid`);
      await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
        request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
        WHERE id=${envelope.promiseId}::uuid`);
      await withProgressiveSyncApi(connection, async (app, setConnection) => {
        const headers = { "x-xfoilfoam-solver-token": token };
        const payload = {
          promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
          results: [{ ...delivery, progressiveEvidence: reference,
            fieldExtents: [], evidenceArtifacts: [], media: [] }],
        };
        const strict = await app.inject({ method: "POST", url: "/api/sync/v1/polars", headers, payload });
        expect(strict.statusCode, strict.body).toBe(409);
        if (physical) {
          if (variant === "physical" || running) {
            const [original] = await connection.execute(sql`SELECT token,unit_id,execution_recipe_id,started_at
              FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
              WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg=${point.aoa_deg}`);
            const guards = [
              sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`,
              sql`UPDATE sim_campaigns SET current_plan_revision_id=NULL
                WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid)`,
              sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`,
              sql`UPDATE sim_jobs SET ingest_lease_token='live-owner',ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${executionId}::uuid`,
              sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
                VALUES(${randomUUID()}::uuid,${original.unit_id}::uuid,'newer-owner',${original.execution_recipe_id},
                  ${new Date(original.started_at as string | Date).toISOString()}::timestamptz+interval '1 second',clock_timestamp(),'failed')`,
              sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,speeds}', '[999]'::jsonb)
                WHERE id=${executionId}::uuid`,
              sql`UPDATE progressive_cfd_units SET lease_token=${randomUUID()}::uuid
                WHERE id=${original.unit_id}::uuid`,
              sql`UPDATE progressive_cfd_units SET lease_owner='foreign-owner'
                WHERE id=${original.unit_id}::uuid`,
            ];
            for (const [guardIndex, mutation] of guards.entries()) {
              const rollback = new Error("Restore stopped failure refusal");
              try {
                await connection.transaction(async (nested) => {
                  setConnection(nested as unknown as DB);
                  await nested.execute(mutation);
                  const rejected = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
                  if (![409, 503].includes(rejected.statusCode))
                    throw new Error(`Stopped failure guard ${guardIndex} returned ${rejected.statusCode}: ${rejected.body}`);
                  expect([409, 503], rejected.body).toContain(rejected.statusCode);
                  throw rollback;
                }).catch((error) => {
                  if (error !== rollback) throw error;
                });
              } finally {
                setConnection(connection);
              }
            }
          }
          const response = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
          expect(response.statusCode, response.body).toBe(200);
          const receipt = response.json().progressiveEvidenceReceipts[0];
          expect(receipt).toMatchObject({ kind: "retained-progressive-attempt", storageOnly: true,
            executionId, pointContentSignature: source.contentSignature });
          const [raw] = await connection.execute(sql`SELECT status,valid_for_polar,evidence_payload FROM result_attempts WHERE id=${receipt.resultAttemptId}::uuid`);
          expect(raw.status).toBe("failed");
          expect(raw.valid_for_polar).toBe(false);
          expect(analysisContentHash(raw.evidence_payload)).toBe(analysisContentHash(projection.evidencePayload));
          const [linked] = await connection.execute(sql`SELECT evidence.attempt_token FROM progressive_cfd_evidence evidence
            JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
            WHERE evidence.result_attempt_id=${receipt.resultAttemptId}::uuid AND attempt.sim_job_id=${executionId}::uuid`);
          expect(linked).toBeDefined();
          const [prediction] = await connection.execute(sql`SELECT id FROM neuralfoil_predictions
            WHERE target_id=${envelope.scope.targetId} AND epoch_id=${envelope.scope.epochId}::uuid ORDER BY created_at DESC,id LIMIT 1`);
          const fit = await claimProgressivePolarFit(connection, {
            owner: "isolated-stopped-failed-fit", leaseSeconds: 120, predictionId: String(prediction.id),
            requireCfdEvidence: true, currentCampaignEvidenceOnly: true,
          });
          expect(fit?.source.evidence.some((entry) => entry.resultAttemptId === receipt.resultAttemptId &&
            analysisContentHash(entry.payload) === analysisContentHash(projection.evidencePayload))).toBe(true);
          const request = buildProgressiveFitRequest(fit!);
          const observation = [...request.observations, ...request.histories.map((history) => history.observation)]
            .find((entry) => entry.attempt_id === receipt.resultAttemptId)!;
          expect(observation.eligible).toBe(variant === "physical" || running);
          if (variant !== "physical" && !running) expect(observation.exclusion_reason).toBe(
            variant === "divergent" ? "divergent_or_fatal_solver_evidence"
              : variant === "nonphysical" ? "nonphysical_history_coefficients" : "startup_only_history",
          );
          expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({ kind: "waiting", reason: "archives" });
          expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "waiting", reason: "archives" });
          const replay = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
          expect(replay.statusCode, replay.body).toBe(200);
          expect(replay.json().progressiveEvidenceReceipts[0]).toEqual(receipt);
          const [canonical] = await connection.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${receipt.resultId}::uuid`);
          expect(canonical.current_result_attempt_id).toBeNull();
          if (variant === "physical") {
            try {
              await withRollbackFixture(connection, "Restore lost stopped-failure ACK after retry", async (nested) => {
                setConnection(nested);
                const [original] = await nested.execute(sql`SELECT attempt.unit_id,attempt.execution_recipe_id,attempt.started_at
                  FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
                  WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg=${point.aoa_deg}`);
                await nested.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
                  VALUES(${randomUUID()}::uuid,${original.unit_id}::uuid,'retry-after-ACK',${original.execution_recipe_id},
                    ${new Date(original.started_at as string | Date).toISOString()}::timestamptz+interval '1 second',clock_timestamp(),'failed')`);
                const retried = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
                expect(retried.statusCode, retried.body).toBe(200);
                expect(retried.json().progressiveEvidenceReceipts[0]).toEqual(receipt);
                const changed = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers,
                  payload: { ...payload, results: [{ ...payload.results[0], progressiveEvidence: { ...reference, pointContentSignature: "0".repeat(64) } }] } });
                expect(changed.statusCode, changed.body).toBe(409);
              });
            } finally {
              setConnection(connection);
            }
          }
          await retainStoppedArchive(connection, delivery, String(receipt.resultAttemptId));
          expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({ kind: "retained",
            sources: [{ resultAttemptId: receipt.resultAttemptId, archived: true, storageOnly: true }] });
        } else {
          const response = await app.inject({ method: "POST", url: `/api/sync/v1/progressive-executions/${executionId}/reports`, headers,
            payload: { promiseId: envelope.promiseId, report, diagnostic: { aoaDeg: point.aoa_deg,
              engineCaseSlug: point.case_slug, remoteResultId: delivery.remoteResultId,
              remoteResultAttemptId: delivery.remoteResultAttemptId, pointContentSignature: source.contentSignature } } });
          if (variant === "history-without-manifest") {
            expect(response.statusCode, response.body).toBe(409);
            const physical = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
            expect(physical.statusCode, physical.body).toBe(409);
          } else {
            expect(response.statusCode, response.body).toBe(200);
            expect(response.json().diagnosticReceipt).toMatchObject({ kind: "retained-progressive-diagnostic", failureKind: variant,
              executionId, pointContentSignature: source.contentSignature });
            expect(response.json().diagnosticReceipt).not.toHaveProperty("resultId");
            expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
          }
        }
      });
      expect(await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.id`)).toEqual(before);
      expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid AND valid_for_polar`)).toHaveLength(0);
      const [promise] = await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${envelope.promiseId}::uuid`);
      expect(promise.status).toBe("active");
      expect(await connection.execute(sql`SELECT point_content_signature FROM progressive_remote_diagnostic_receipts
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature<>${source.contentSignature}`)).toHaveLength(0);
      if (physical) {
        expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
        const [finished] = await connection.execute(sql`SELECT status,"ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
        expect(finished.status).toBe("done");
        expect(finished.ingestedAt).not.toBeNull();
        expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(1);
      } else if (variant !== "history-without-manifest") {
        await verifyDiagnosticWorkerDrain(connection, envelope, report);
        expect(await connection.execute(sql`SELECT evidence.result_attempt_id FROM progressive_cfd_evidence evidence
          JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
          WHERE attempt.sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        if (variant === "infrastructure") await verifyLegacyFailedAttemptAck(connection, executionId);
        expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "settled" });
      }
      throw restore;
    }).catch((error) => {
      if (error !== restore) throw error;
    });
  }
  await verifyLegacyClosedProgressiveStorage(db, envelope);
}

export async function verifyRetainedAttemptContourDelivery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  variant: "retained-contours" | "retained-original-contours" | "retained-scaled-contours",
) {
  try {
    await verifyLegacyClosedProgressiveStorage(db, envelope, [variant]);
  } catch (error) {
    throw retainedContourFixtureError(`closed-assignment contour delivery (${variant})`, error);
  }
}

async function verifyLegacyClosedProgressiveStorage(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  variants: readonly ("failed" | "untyped-failed" | "accepted" | "expired-unconverged" | "retained-contours" | "retained-original-contours" | "retained-scaled-contours")[] =
    ["failed", "untyped-failed", "accepted", "expired-unconverged"],
) {
  for (const variant of variants) {
    const contours = variant === "retained-contours" || variant === "retained-original-contours" || variant === "retained-scaled-contours";
    const accepted = variant === "accepted" || contours;
    const expired = variant === "expired-unconverged";
    const measured = accepted || expired;
    await withRollbackFixture(db, `Restore legacy closed storage ${variant}`, async (transaction) => {
      const connection = transaction as unknown as DB;
      const executionId = envelope.scope.executionId;
      const result = progressiveRemoteEvidenceResult(envelope);
      result.state = "completed";
      result.mesh_recovery_version = 3;
      const [job] = await connection.execute(sql`SELECT job.airfoil_id,job.bc_ids,job.simulation_preset_revision_id,revision.snapshot
        FROM sim_jobs job JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
        WHERE job.id=${executionId}::uuid`);
      result.polars[0].reynolds = Number((job.snapshot as { derived: { reynolds: number } }).derived.reynolds);
      const point = result.polars[0].attempts![0];
      const originalAttemptId = randomUUID();
      let contourSource: ReturnType<typeof retainedAttemptContourSourceFixture> | undefined;
      if (contours) {
        if (variant !== "retained-contours") {
          // HZ reports fractional Re and may leave Mach to the preset revision.
          result.polars[0].reynolds -= 0.25;
          delete result.polars[0].mach;
        }
        const [owner] = await connection.execute(sql`SELECT result.id,solver.instance_id
          FROM results result CROSS JOIN registered_remote_solvers solver
          WHERE result.airfoil_id=${job.airfoil_id}::uuid
            AND result.simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid
            AND result.aoa_deg=${point.aoa_deg} AND solver.id=${envelope.solverId}::uuid`);
        expect(owner).toBeDefined();
        contourSource = retainedAttemptContourSourceFixture({ executionId, caseSlug: point.case_slug!, aoaDeg: point.aoa_deg,
          sourceInstanceId: String(owner.instance_id), remoteResultId: String(owner.id), remoteResultAttemptId: originalAttemptId,
          ...(variant !== "retained-contours" ? { originalPaths: { speedMps: result.polars[0].speed,
            chordM: result.polars[0].chord, scaled: variant === "retained-scaled-contours" } } : {}) });
        point.fidelity = "urans_full";
        point.images = Object.fromEntries(contourSource.images.map(image => [image.field, image.originalPath]));
        point.evidence_artifacts = [{ kind: "manifest", path: contourSource.originalPath, mime_type: "application/json",
          sha256: contourSource.manifestSha256, byte_size: contourSource.manifestBytes.byteLength,
          metadata: { localEvidenceDisposition: "volume" } }];
      }
      point.cl = measured ? 0.4 : null;
      point.cd = measured ? 0.03 : null;
      point.cm = measured ? 0 : null;
      point.converged = accepted;
      point.error = measured ? null : "Retained physical failure from cancelled assignment";
      if (measured || variant === "untyped-failed") delete point.failure_disposition;
      if (expired) {
        point.solver_active_seconds = 371;
        point.force_history = {
          t: [0, 0.1, 0.2, 0.3], cl: [0.38, 0.41, 0.39, 0.4],
          cd: [0.029, 0.031, 0.03, 0.03], cm: [0, 0, 0, 0], samples: 4,
        };
      }
      const report: ProgressiveRemoteReport = {
        version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
        assignmentSignature: envelope.contentSignature, sequence: 1,
        status: { job_id: executionId, state: "completed", total_cases: envelope.scope.units.length, completed_cases: 1 },
        result, stopProof: { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
          namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
          fence: "terminal_result", ownership_basis: "recorded_execution_namespace" },
      };
      await storeProgressiveRemoteReport(connection, {
        executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report,
      });
      expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({
        kind: "applied", sequence: report.sequence, stopped: true,
      });
      await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='cancelled',finished_at=clock_timestamp()
        WHERE sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
        WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
      const newerToken = randomUUID();
      await connection.execute(sql`INSERT INTO progressive_cfd_attempts
        (token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
        SELECT ${newerToken}::uuid,attempt.unit_id,'newer-sibling-owner',attempt.execution_recipe_id,
          attempt.started_at+interval '1 second',clock_timestamp()+interval '1 hour','running'
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg<>${point.aoa_deg} ORDER BY unit.ordinal LIMIT 1`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${newerToken}::uuid,
        lease_owner='newer-sibling-owner',lease_until=clock_timestamp()+interval '1 hour'
        WHERE id=(SELECT unit_id FROM progressive_cfd_attempts WHERE token=${newerToken}::uuid)`);
      const ownership = sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE unit.id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid) ORDER BY unit.id,attempt.token`;
      const before = await connection.execute(ownership);
      expect(before.some((unit) => unit.token === newerToken && unit.outcome === "running")).toBe(true);
      const source = progressiveReportedPointSources(result)[0];
      const projection = progressiveRemotePointProjection({ ...source, envelope, report });
      expect(projection.status).toBe(measured ? "done" : "failed");
      if (variant === "untyped-failed") expect(projection.evidencePayload.failure_disposition ?? null).toBeNull();
      const token = "isolated-legacy-storage-credential";
      const baseUrl = "https://isolated-legacy-storage.invalid/api/sync/v1";
      const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_transfer_paused=false,
        instance_id=${solver.instance_id},remote_solver_registered_id=${envelope.solverId}::uuid,
        remote_solver_auth_token=${token},upstream_base_url=${baseUrl} WHERE id=1`);
      await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN('polars','sweeps')`);
      await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
        WHERE id=${envelope.solverId}::uuid`);
      await connection.execute(sql`UPDATE sync_sweep_promises SET status=${expired ? "expired" : "cancelled"}::sync_promise_status,
        "expiresAt"=CASE WHEN ${expired} THEN clock_timestamp()-interval '1 hour' ELSE "expiresAt" END,source_base_url=${baseUrl},
        source_instance_id=${solver.instance_id},
        request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
        WHERE id=${envelope.promiseId}::uuid`);
      await connection.execute(sql`UPDATE sim_jobs SET status='cancelled',ingest_lease_token=NULL,ingest_lease_expires_at=NULL,
        request_payload=request_payload||${JSON.stringify({ remoteSolver: true, syncPromiseId: envelope.promiseId,
          upstreamBaseUrl: baseUrl, remoteProgressiveExecution: envelope })}::jsonb WHERE id=${executionId}::uuid`);
      // Completed cancellation releases queued result ownership as well as the
      // execution. Retention must preserve the resulting unowned canonical row.
      await releaseResultClaimsForJob(connection, executionId, ["pending", "queued", "running", "stale", "failed"]);
      const [cell] = await connection.execute(sql`SELECT id,status,sim_job_id,current_result_attempt_id FROM results
        WHERE airfoil_id=${job.airfoil_id}::uuid AND simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid
          AND aoa_deg=${point.aoa_deg}`);
      expect(cell).toMatchObject({ status: "pending", sim_job_id: null, current_result_attempt_id: null });
      await connection.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
        VALUES(${executionId}::uuid,${randomUUID()}::uuid,${envelope.contentSignature},${JSON.stringify({
          kind: "authorized", executionId, contentSignature: envelope.contentSignature,
        })}::jsonb)`);
      const queued = await enqueueProgressiveWorkerReport(connection, { executionId, solverId: envelope.solverId,
        promiseId: envelope.promiseId, assignmentSignature: envelope.contentSignature,
        status: report.status, result, stopProof: report.stopProof });
      expect(queued.contentSignature).toBe(analysisContentHash(report));
      await acknowledgeProgressiveWorkerReport(connection, { executionId, solverId: envelope.solverId,
        sequence: queued.sequence, contentSignature: queued.contentSignature });
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts
        (sim_job_id,sequence,content_signature)
        VALUES(${executionId}::uuid,${queued.sequence},${queued.contentSignature})`);
      const runtime = await resolveEngineRuntimeBuild(connection, projection.engine);
      const [raw] = await connection.insert(resultAttempts).values({
        id: originalAttemptId,
        resultId: String(cell.id), airfoilId: String(job.airfoil_id), bcId: (job.bc_ids as string[])[0],
        simulationPresetRevisionId: String(job.simulation_preset_revision_id), simJobId: executionId,
        aoaDeg: projection.aoaDeg, status: projection.status, source: projection.source, regime: projection.regime,
        cl: projection.cl, cd: projection.cd, cm: projection.cm, converged: projection.converged,
        clCd: projection.clCd, clStd: projection.clStd, cdStd: projection.cdStd, cmStd: projection.cmStd,
        finalResidual: projection.finalResidual, iterations: projection.iterations,
        yPlusAvg: projection.yPlusAvg, yPlusMax: projection.yPlusMax, nCells: projection.nCells, strouhal: projection.strouhal,
        unsteady: projection.unsteady, error: projection.error, engineJobId: executionId,
        engineCaseSlug: projection.engineCaseSlug, evidencePayload: projection.evidencePayload,
        methodKey: projection.methodKey, solverImplementationId: runtime?.solverImplementationId ?? null,
        solverRuntimeBuildId: runtime?.solverRuntimeBuildId ?? null,
        qualityWarnings: projection.qualityWarnings, stalled: projection.stalled,
        firstOrderFallback: projection.firstOrderFallback,
        validForPolar: projection.status === "done" && projection.converged && !projection.error && Number(projection.cd ?? 0) > 0,
      }).returning();
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts
        (sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,${queued.sequence},${raw.id}::uuid,${source.contentSignature})`);
      const delivery = { solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
        aoaDeg: point.aoa_deg, engineCaseSlug: point.case_slug!, remoteResultId: String(cell.id), remoteResultAttemptId: raw.id,
        progressiveEvidence: { sequence: queued.sequence, reportContentSignature: queued.contentSignature,
          pointContentSignature: source.contentSignature } };
      await withProgressiveSyncApi(connection, async (app, setConnection) => {
        const headers = { "x-xfoilfoam-solver-token": token };
        const payload = { promiseId: envelope.promiseId, sourceInstanceId: String(solver.instance_id), fieldColorScales: [],
          results: [{ ...delivery, fieldExtents: [], evidenceArtifacts: [], media: [] }] };
        const paths: string[] = [];
        const fetcher: typeof fetch = async (url, options) => {
          const route = new URL(String(url)).pathname;
          paths.push(route);
          const response = await app.inject({ method: "POST", url: route,
            headers: Object.fromEntries(new Headers(options?.headers)), payload: JSON.parse(String(options?.body)) });
          return new Response(response.body, { status: response.statusCode, headers: { "content-type": "application/json" } });
        };
        try {
          await withRollbackFixture(connection, "Restore active promise refusal for cancelled original", async (nested) => {
            setConnection(nested);
            await nested.execute(sql`UPDATE sync_sweep_promises SET status='active',
              "expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${envelope.promiseId}::uuid`);
            if (variant === "untyped-failed") {
              await nested.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL
                WHERE sim_job_id=${executionId}::uuid AND token=${envelope.scope.units[0].token}::uuid`);
              await nested.execute(sql`UPDATE progressive_cfd_units SET state='blocked'
                WHERE id=(SELECT unit_id FROM progressive_cfd_attempts WHERE token=${envelope.scope.units[0].token}::uuid)`);
            }
            const rejected = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
            expect(rejected.statusCode, rejected.body).toBe(409);
            if (variant === "untyped-failed") {
              await expect(deliverNextProgressiveWorkerEvidence(nested as unknown as DB, fetcher)).rejects.toThrow("409");
              expect(paths).toEqual(["/api/sync/v1/polars"]);
              expect(await nested.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
                WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
            }
          });
        } finally {
          setConnection(connection);
        }
        for (const status of ["pending", "queued", "running", "stale"] as const) {
          try {
            await withRollbackFixture(connection, `Restore ${status} result ownership`, async (nested) => {
              setConnection(nested);
              await nested.execute(sql`UPDATE results SET status=${status}::result_status,sim_job_id=${executionId}::uuid
                WHERE id=${cell.id}::uuid`);
              const rejected = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
              expect(rejected.statusCode, rejected.body).toBe(409);
              expect(rejected.json()).toEqual({
                error: "Stopped storage requires closed ownership and its exact stop acknowledgement",
              });
              expect(await nested.execute(sql`SELECT result_attempt_id FROM progressive_remote_evidence_receipts
                WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
            });
          } finally {
            setConnection(connection);
          }
        }
        paths.length = 0;
        if (expired) {
          await connection.execute(sql`INSERT INTO progressive_worker_delivery_failures
            (sim_job_id,sequence,result_attempt_id,point_content_signature,state,attempt_count,last_http_status,last_error)
            VALUES(${executionId}::uuid,${queued.sequence},${raw.id}::uuid,${source.contentSignature},'conflict',1,409,
              'Progressive evidence delivery failed (409): progressive_scope_closed Obsolete or settled progressive CFD execution scope')`);
          expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(1);
          expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(0);
        }
        expect(await deliverNextProgressiveWorkerEvidence(connection, fetcher)).toBe(true);
        expect(paths).toEqual(["/api/sync/v1/polars", "/api/sync/v1/retained-progressive-evidence"]);
        const [stored] = await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.contentSignature}`);
        expect(stored.receipt).toMatchObject({ kind: "retained-progressive-attempt", storageOnly: true,
          remoteResultAttemptId: raw.id, pointContentSignature: source.contentSignature });
        const replay = await app.inject({ method: "POST", url: "/api/sync/v1/retained-progressive-evidence", headers, payload });
        expect(replay.statusCode, replay.body).toBe(200);
        expect(replay.json().progressiveEvidenceReceipts[0]).toEqual(stored.receipt);
        if (expired) {
          const [original] = await connection.execute(sql`SELECT status, valid_for_polar, converged, cl, cd, cm, evidence_payload
            FROM result_attempts WHERE id=${(stored.receipt as {resultAttemptId: string}).resultAttemptId}::uuid`);
          expect(original).toMatchObject({ status: "done", valid_for_polar: false, converged: false, cl: 0.4, cd: 0.03, cm: 0 });
          expect(original.evidence_payload).toMatchObject({ solver_active_seconds: 371, force_history: point.force_history });
        }
        expect(await connection.select().from(resultAttempts).where(eq(resultAttempts.id, raw.id))).toEqual([raw]);
        expect(await deliverNextProgressiveWorkerEvidence(connection, fetcher)).toBe(false);
        expect(await connection.execute(sql`SELECT evidence.result_attempt_id FROM progressive_cfd_evidence evidence
          JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
          WHERE attempt.sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        const archive = await retainStoppedArchive(connection, delivery,
          String((stored.receipt as { resultAttemptId: string }).resultAttemptId), undefined, contourSource, variant === "retained-scaled-contours");
        expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({ kind: "retained",
          sources: [{ archived: true, storageOnly: true }] });
        if (contourSource) {
          const receipt = stored.receipt as RetainedAttemptContourReceipt;
          if (contourSource.originalPaths) {
            await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='evidence_artifacts'`);
            // Only a remapped worker ID needs a distinct original manifest.
            if (receipt.resultAttemptId !== raw.id) await connection.insert(solverEvidenceArtifacts).values({ resultId: raw.resultId!, resultAttemptId: raw.id,
              airfoilId: raw.airfoilId, simJobId: raw.simJobId, engineJobId: raw.engineJobId,
              engineCaseSlug: raw.engineCaseSlug, aoaDeg: raw.aoaDeg, kind: "manifest",
              storageKey: contourSource.originalPath, mimeType: "application/json",
              sha256: contourSource.manifestSha256, byteSize: contourSource.manifestBytes.byteLength });
            const manifests = await connection.execute(sql`SELECT id, result_id, storage_key, sha256, byte_size::text AS size
              FROM solver_evidence_artifacts WHERE result_attempt_id=${raw.id}::uuid AND kind='manifest'`);
            expect([...manifests]).toEqual([{
              id: receipt.resultAttemptId === raw.id ? archive.manifestArtifactId : expect.any(String),
              result_id: raw.resultId, storage_key: contourSource.originalPath,
              sha256: contourSource.manifestSha256, size: String(contourSource.manifestBytes.byteLength),
            }]);
            await connection.insert(resultMedia).values(contourSource.images.map(image => ({ id: image.remoteMediaId,
              resultId: raw.resultId!, resultAttemptId: raw.id, kind: "image" as const, field: image.field,
              role: image.role, storageKey: image.originalPath, mimeType: image.mimeType, width: image.width, height: image.height,
              sha256: image.sha256, byteSize: image.byteSize, evidenceSha256: contourSource.manifestSha256,
              colorScaleVersion: variant === "retained-scaled-contours" ? 2 : null, renderProfileKey: "default:v1:zoom2" })));
            const media = await connection.execute(sql`SELECT (to_jsonb(m)-ARRAY[
              'id','result_id','result_attempt_id','storage_key','field','role','mime_type','sha256','byte_size','engine_url']) AS metadata,
              id FROM result_media m WHERE m.result_attempt_id=${raw.id}::uuid ORDER BY id`);
            for (const image of contourSource.images)
              image.metadata = media.find(row => row.id === image.remoteMediaId)!.metadata as Record<string, unknown>;
            await connection.execute(sql`INSERT INTO progressive_worker_archive_receipts
              (sim_job_id,point_content_signature,brokered_upload_id,receipt) VALUES(${executionId}::uuid,
              ${source.contentSignature},${archive.custody.brokeredUploadId}::uuid,
              ${JSON.stringify(signProgressiveEvidenceCustodyReceipt(archive.custody, token))}::jsonb)`);
          }
          await verifyRetainedAttemptContourInventory(connection, {
            scope: { campaignId: String((await connection.execute(sql`SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid`))[0].campaign_id),
              resultId: receipt.resultId, resultAttemptId: receipt.resultAttemptId,
              sourceInstanceId: String(solver.instance_id),
              executionToken: envelope.scope.units.find(unit => unit.alpha === point.aoa_deg)!.token,
              delivery, receipt, custody: archive.custody,
              sourceManifest: { artifactId: archive.manifestArtifactId, originalPath: contourSource.originalPath,
                sha256: contourSource.manifestSha256, byteSize: contourSource.manifestBytes.byteLength } },
            images: contourSource.images,
            provenance: { operationId: randomUUID(), actor: "retained-contour-fixture-operator", reason: "Preserve the exact original stopped no-shedding PNG inventory" },
          }, contourSource, async (body, sourceHeaders) => {
            const response = await app.inject({ method: "POST",
              url: `/api/sync/v1/progressive-executions/${executionId}/retained-contour-source`,
              headers: sourceHeaders ? Object.fromEntries(sourceHeaders) : headers, payload: body });
            expect(response.statusCode, response.body).toBe(200);
            expect(response.json()).toEqual({ version: 1, sourceSha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
            return response.json();
          });
        }
      });
      expect(await connection.execute(ownership)).toEqual(before);
      expect(await connection.execute(sql`SELECT id,status,sim_job_id,current_result_attempt_id FROM results WHERE id=${cell.id}::uuid`)).toEqual([cell]);
      expect(await connection.select().from(resultAttempts).where(eq(resultAttempts.id, raw.id))).toEqual([raw]);
      expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid AND valid_for_polar`)).toHaveLength(accepted ? 1 : 0);
      expect(await connection.execute(sql`SELECT classification.result_attempt_id FROM result_classifications classification
        JOIN result_attempts attempt ON attempt.id=classification.result_attempt_id
        WHERE attempt.sim_job_id=${executionId}::uuid AND classification.state='accepted'`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT result_id,result_attempt_id FROM sync_sweep_promise_points
        WHERE promise_id=${envelope.promiseId}::uuid AND (result_id IS NOT NULL OR result_attempt_id IS NOT NULL)`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${envelope.promiseId}::uuid`)).toEqual([{ status: expired ? "expired" : "cancelled" }]);
    });
  }
}
