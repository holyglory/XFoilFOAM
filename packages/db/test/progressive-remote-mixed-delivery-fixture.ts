import { createHash, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { createClient, type DB } from "../src/client";
import { databaseUrl } from "../src/env";
import { analysisContentHash } from "../src/analysis-target";
import { progressiveCfdAttempts, progressiveRemoteDispatches, resultAttempts, simJobs, solverEvidenceArtifacts, syncBrokeredEvidenceUploads, syncSweepPromises } from "../src/schema";
import { registerVerifiedBrokeredEvidenceArchive } from "../src/brokered-evidence-archive";
import { readProgressiveEvidenceCustodyReceipt } from "../src/progressive-evidence-custody";
import { archivedMomentumDictionary, progressiveArchiveManifestBytes } from "./progressive-archive-data";
import { parseEvidenceManifest } from "../src/evidence-archive-manifest";
import { steadySchemeStatusSql } from "../src/steady-scheme";
import { resolveEngineRuntimeBuild } from "../../../apps/api/src/engine-provenance";
import { assertProgressiveCfdEvidenceJob } from "../src/progressive-cfd-evidence";
import { sealProgressiveRemoteExecution, type ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { progressiveReportedPointSources, type ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { progressiveRemoteReportInventory } from "../src/progressive-remote-inventory";
import { progressiveRemotePointProjection } from "../src/progressive-remote-point-projection";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import { recordProgressiveRemoteEvidenceReceipt } from "../src/progressive-remote-evidence-receipts";
import {
  readProgressiveRemoteRetention,
  terminalReportNoPhysicalEvidenceSignatures,
} from "../src/progressive-remote-retention";
import {
  retainedSolverReportDownload,
  retainedSolverReports,
} from "../src/retained-solver-reports";
import {
  assertProgressivePolarImportScope,
  prepareProgressivePolarImport,
} from "../../../apps/api/src/progressive-polar-import";
import { applyProgressiveRemoteProgress, reconcileProgressiveRemoteProgress, selectProgressiveRemoteProgressJobs } from "../../../apps/sweeper/src/progressive-remote-progress";
import { refreshPolarClassificationsForJob } from "../src/polar-cache";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";
import { verifyDiagnosticWorkerDrain } from "./progressive-diagnostic-worker-drain-fixture";
import { recordProgressiveRemoteDiagnosticReceipt } from "../src/progressive-remote-diagnostic-receipts";
import { ProgressiveRemoteEvidenceConflict, resolveProgressiveRemoteEvidence } from "../src/progressive-remote-evidence";
import { acknowledgeProgressiveCfdExecutionStop } from "../src/progressive-cfd-settlement";
import { progressiveSettlementJobsSql } from "../../../apps/sweeper/src/progressive-progress-selection";

export async function verifyMixedProgressiveRemoteDelivery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  for (const sibling of ["material", "physical", "infrastructure", "hard_solver", "history", "omitted", "same-angle", "expired-storage"] as const)
    await exerciseMixedProgressiveRemoteDelivery(db, envelope, sibling);
  await verifySettledRemoteMaterialDiagnostics(db, envelope);
  await verifyConcurrentRemoteDiagnosticReceipts(db, envelope);
}

async function verifyConcurrentRemoteDiagnosticReceipts(db: DB, envelope: ProgressiveRemoteExecutionEnvelope) {
  const executionId = envelope.scope.executionId;
  const result = progressiveRemoteEvidenceResult(envelope);
  const [setup] = await db.execute(sql`SELECT revision.snapshot#>>'{derived,reynolds}' AS reynolds
    FROM sim_jobs job JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
    WHERE job.id=${executionId}::uuid`);
  result.polars[0].reynolds = Number(setup.reynolds);
  result.mesh_recovery_version = 1;
  const base = result.polars[0].attempts![0];
  result.polars[0].attempts = (["material_domain", "infrastructure", "hard_solver"] as const).map((failure) => ({
    ...base, case_slug: `concurrent-diagnostic-${failure}`, failure_disposition: failure,
    cl: null, cd: null, cm: null, evidence_artifacts: [],
  }));
  const first: ProgressiveRemoteReport = {
    version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId, executionId,
    assignmentSignature: envelope.contentSignature, sequence: 1,
    status: { job_id: executionId, state: "running", completed_cases: 1,
      total_cases: envelope.scope.units.length, engine: result.engine },
    result, stopProof: null,
  };
  const reports = [first, { ...structuredClone(first), sequence: 2 }];
  for (const changed of ["result.engine", "status.engine", "mesh_recovery_version"] as const) {
    const report = structuredClone(first);
    report.sequence = reports.length + 1;
    if (changed === "result.engine") report.result!.engine = { ...report.result!.engine!, build_id: "different-report-engine" };
    else if (changed === "status.engine") report.status.engine = { ...report.status.engine!, build_id: "different-status-engine" };
    else report.result!.mesh_recovery_version = 2;
    reports.push(report);
  }
  const final = structuredClone(first);
  final.sequence = reports.length + 1;
  final.status.state = "failed";
  final.result!.state = "failed";
  final.result!.polars[0].attempts = [];
  final.stopProof = { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
    namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null,
    fence: "terminal_result", ownership_basis: "recorded_execution_namespace" };
  for (const report of [...reports, final]) await storeProgressiveRemoteReport(db, {
    executionId, solverId: envelope.solverId, promiseId: envelope.promiseId, report,
  });
  expect(await applyProgressiveRemoteProgress(db, executionId)).toMatchObject({ kind: "applied", sequence: 1, stopped: false });
  await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: executionId, proof: final.stopProof });
  const signedReports = await db.execute(sql`SELECT * FROM progressive_remote_reports
    WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`);
  const [database] = await db.execute(sql`SELECT current_database() AS name`);
  const url = new URL(databaseUrl());
  url.pathname = `/${String(database.name)}`;
  const winner = createClient({ url: url.toString(), max: 1 });
  const contender = createClient({ url: url.toString(), max: 1 });
  type Receipt = Awaited<ReturnType<typeof recordProgressiveRemoteDiagnosticReceipt>>;
  try {
    const [contenderBackend] = await contender.db.execute(sql`SELECT pg_backend_pid() AS pid`);
    const sources = progressiveReportedPointSources(result);
    const race = async (failure: "material_domain" | "infrastructure" | "hard_solver", version: 1 | 2 | 3, reportIndex = 1, anchorIndex = 0) => {
      const source = sources.find((entry) => entry.point.failure_disposition === failure)!;
      const delivery = (report: ProgressiveRemoteReport) => ({
        solverId: envelope.solverId, promiseId: envelope.promiseId, engineJobId: executionId,
        aoaDeg: source.point.aoa_deg, engineCaseSlug: source.point.case_slug ?? null,
        progressiveEvidence: { sequence: report.sequence, reportContentSignature: analysisContentHash(report),
          pointContentSignature: source.contentSignature },
      });
      const repeated = delivery(reports[reportIndex]);
      // These changed reports are genuinely signed sources with the same raw
      // point. A point engine override hides result.engine from the projection.
      const authenticated = await resolveProgressiveRemoteEvidence(db, repeated);
      expect(authenticated?.report).toEqual(reports[reportIndex]);
      expect(authenticated?.contentSignature).toBe(source.contentSignature);
      const projected = progressiveRemotePointProjection({ ...source, envelope, report: first });
      if (reportIndex < 4) expect(progressiveRemotePointProjection(authenticated!)).toEqual(projected);
      else expect(progressiveRemotePointProjection(authenticated!).evidencePayload.mesh_recovery_version).toBe(2);
      await db.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.contentSignature}`);
      let release!: () => void;
      let retained!: (value: { receipt: Receipt; pid: number; row: unknown }) => void;
      const held = new Promise<void>((resolve) => { release = resolve; });
      const ready = new Promise<{ receipt: Receipt; pid: number; row: unknown }>((resolve) => { retained = resolve; });
      const winning = winner.db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        const [backend] = await connection.execute(sql`SELECT pg_backend_pid() AS pid`);
        const receipt = await recordProgressiveRemoteDiagnosticReceipt(connection, delivery(reports[anchorIndex]));
        const [row] = await connection.execute(sql`SELECT *,xmin::text AS row_version
          FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid
            AND point_content_signature=${source.contentSignature}`);
        retained({ receipt, pid: Number(backend.pid), row });
        await held;
        return receipt;
      }).then((receipt) => ({ receipt, error: null }), (error: unknown) => ({ receipt: null, error }));
      let losing: Promise<{ receipt: Receipt | null; error: unknown }> | undefined;
      try {
        const original = await Promise.race([ready, winning.then((outcome) => {
          throw outcome.error ?? new Error("Diagnostic winner exited before retaining its receipt");
        })]);
        expect(original.receipt.version).toBe(version);
        expect(original.receipt.sequence).toBe(reports[anchorIndex].sequence);
        losing = contender.db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`SET LOCAL lock_timeout='10s'`);
          return recordProgressiveRemoteDiagnosticReceipt(connection, repeated);
        }).then((receipt) => ({ receipt, error: null }), (error: unknown) => ({ receipt: null, error }));
        // The uncommitted winner is invisible to the contender's initial
        // lookup. Prove it passed first-issuance checks and reached the unique
        // insert, then commit the winner. Elapsed time is never success proof.
        await expect.poll(async () => {
          const [activity] = await db.execute(sql`SELECT wait_event_type='Lock' AND wait_event='transactionid'
            AND ${original.pid}::integer=ANY(pg_blocking_pids(pid))
            AND query LIKE '%INSERT INTO progressive_remote_diagnostic_receipts%' AS blocked
            FROM pg_stat_activity WHERE pid=${contenderBackend.pid}::integer`);
          return activity?.blocked === true;
        }, { timeout: 5000, interval: 10 }).toBe(true);
        release();
        expect((await winning).error).toBeNull();
        const outcome = await losing;
        if (reportIndex <= 1) {
          expect(outcome.error).toBeNull();
          expect(outcome.receipt).toEqual(original.receipt);
        } else {
          expect(outcome.error).toBeInstanceOf(ProgressiveRemoteEvidenceConflict);
          expect((outcome.error as Error).message).toBe("Diagnostic receipt replay changed its exact retained source identity");
        }
        expect(await db.execute(sql`SELECT *,xmin::text AS row_version FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.contentSignature}`)).toEqual([original.row]);
        expect(await recordProgressiveRemoteDiagnosticReceipt(db, delivery(reports[1]))).toEqual(original.receipt);
        if (reportIndex === 1) {
          const changed = version === 1
            ? { ...original.receipt, version: 2, failureKind: "hard_solver" }
            : { ...original.receipt, failureKind: failure === "hard_solver" ? "infrastructure" : "hard_solver" };
          const restore = new Error("Restore changed diagnostic receipt failure kind");
          await expect(db.transaction(async (transaction) => {
            const connection = transaction as unknown as DB;
            await connection.execute(sql`CREATE TEMP TABLE progressive_remote_diagnostic_receipts ON COMMIT DROP AS
              SELECT * FROM public.progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
            await connection.execute(sql`UPDATE progressive_remote_diagnostic_receipts SET receipt=${JSON.stringify(changed)}::jsonb
              WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${source.contentSignature}`);
            await expect(recordProgressiveRemoteDiagnosticReceipt(connection, delivery(reports[1]))).rejects.toThrow(
              "Diagnostic receipt replay changed its exact retained source identity");
            throw restore;
          })).rejects.toBe(restore);
        }
        return { receipt: original.receipt, delivery: delivery(reports[1]) };
      } finally {
        release();
        await winning;
        if (losing) await losing;
      }
    };
    const material = await race("material_domain", 1);
    await race("infrastructure", 2);
    await race("hard_solver", 2, 0);
    // The first acknowledgement also remains authoritative when it belongs to
    // the newer report and an older report loses the concurrent insert.
    await race("hard_solver", 2, 0, 1);
    let hard = await race("hard_solver", 2);
    for (const reportIndex of [2, 3, 4]) hard = await race("hard_solver", 2, reportIndex);
    const unit = envelope.scope.units[0];
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE token=${unit.token}::uuid AND sim_job_id=${executionId}::uuid`);
    await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome,finished_at)
      SELECT ${randomUUID()}::uuid,unit_id,'concurrent diagnostic successor',execution_recipe_id,
        started_at+interval '1 second',clock_timestamp(),'failed',clock_timestamp()
      FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id=${unit.unitId}::uuid`);
    let history = await race("infrastructure", 3);
    expect(history.receipt).toMatchObject({ custody: "terminal_history", attemptToken: unit.token, failureKind: "infrastructure" });
    for (const reportIndex of [2, 3, 4]) history = await race("infrastructure", 3, reportIndex);
    const restore = new Error("Restore cancelled diagnostic receipt replay");
    await expect(db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      await connection.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${envelope.scope.generationId}::uuid`);
      for (const retained of [material, hard, history]) {
        expect(await recordProgressiveRemoteDiagnosticReceipt(connection, retained.delivery)).toEqual(retained.receipt);
        await expect(recordProgressiveRemoteDiagnosticReceipt(connection, {
          ...retained.delivery, solverId: randomUUID(),
        })).rejects.toThrow("does not own this execution");
        await expect(recordProgressiveRemoteDiagnosticReceipt(connection, {
          ...retained.delivery, progressiveEvidence: { ...retained.delivery.progressiveEvidence,
            sequence: reports[2].sequence, reportContentSignature: analysisContentHash(reports[2]) },
        })).rejects.toThrow("Diagnostic receipt replay changed its exact retained source identity");
      }
      await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${material.receipt.pointContentSignature}`);
      await expect(recordProgressiveRemoteDiagnosticReceipt(connection, material.delivery)).rejects.toThrow(
        "Diagnostic receipt differs from the latest stopped material-failure ownership");
      throw restore;
    })).rejects.toBe(restore);
    expect(await db.execute(sql`SELECT * FROM progressive_remote_reports
      WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`)).toEqual(signedReports);
    expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
    expect(await db.execute(sql`SELECT result_attempt_id FROM progressive_remote_evidence_receipts
      WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
  } finally {
    await Promise.all([winner.sql.end(), contender.sql.end()]);
  }
}

async function verifySettledRemoteMaterialDiagnostics(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  const restore = new Error("Restore already-settled material diagnostics");
  await expect(db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const executionId = envelope.scope.executionId;
    const result = progressiveRemoteEvidenceResult(envelope);
    const [physicalSetup] = await connection.execute(sql`SELECT revision.snapshot#>>'{derived,reynolds}' AS reynolds
      FROM sim_jobs job JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
      WHERE job.id=${executionId}::uuid`);
    result.polars[0].reynolds = Number(physicalSetup.reynolds);
    const point = result.polars[0].attempts![0];
    result.state = "failed";
    result.polars[0].attempts = envelope.scope.units.map((unit) => ({
      ...point, aoa_deg: unit.alpha, case_slug: `isolated-settled-material-${unit.alpha}`,
      cl: null, cd: null, cm: null, evidence_artifacts: [],
      failure_disposition: "material_domain", error: "MaterialDomainError: retained terminal diagnostic",
    }));
    const report: ProgressiveRemoteReport = {
      version: 1, solverId: envelope.solverId, promiseId: envelope.promiseId,
      executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: executionId, state: "failed", total_cases: 2, completed_cases: 2 },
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
    await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
    const before = await connection.execute(sql`SELECT token,outcome FROM progressive_cfd_attempts
      WHERE sim_job_id=${executionId}::uuid ORDER BY token`);
    for (const previous of ["failed", "cancelled"] as const) {
      const rollback = new Error("Restore terminal diagnostic settlement");
      await expect(connection.transaction(async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`UPDATE sim_jobs SET status='ingesting',
          ingest_lease_previous_status=${previous}::sim_job_status,ingest_lease_token='expired-material-owner',
          ingest_lease_expires_at=clock_timestamp()-interval '1 minute' WHERE id=${executionId}::uuid`);
        expect(await settleProgressiveRemoteJob(scoped, executionId)).toMatchObject({ kind: "settled" });
        const [job] = await scoped.execute(sql`SELECT status,"ingestedAt",ingest_lease_token,ingest_lease_previous_status
          FROM sim_jobs WHERE id=${executionId}::uuid`);
        expect(job.status).toBe(previous);
        expect(job.ingestedAt).not.toBeNull();
        expect(job.ingest_lease_token).toBeNull();
        expect(job.ingest_lease_previous_status).toBeNull();
        expect(await scoped.execute(sql`SELECT point_content_signature FROM progressive_remote_diagnostic_receipts
          WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(envelope.scope.units.length);
        expect(await scoped.execute(sql`SELECT token,outcome FROM progressive_cfd_attempts
          WHERE sim_job_id=${executionId}::uuid ORDER BY token`)).toEqual(before);
        expect(await scoped.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
        const [stored] = await scoped.execute(sql`SELECT report,content_signature FROM progressive_remote_reports
          WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
        expect(stored.report).toEqual(report);
        expect(stored.content_signature).toBe(analysisContentHash(report));
        expect(await settleProgressiveRemoteJob(scoped, executionId)).toMatchObject({ kind: "settled" });
        throw rollback;
      })).rejects.toBe(rollback);
    }
    await verifyDiagnosticWorkerDrain(connection,envelope,report);
    throw restore;
  })).rejects.toBe(restore);
}

async function exerciseMixedProgressiveRemoteDelivery(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  sibling: "material" | "physical" | "infrastructure" | "hard_solver" | "history" | "omitted" | "same-angle" | "expired-storage",
) {
  const rollback = new Error("Restore isolated mixed remote delivery");
  const closedStorage = sibling === "expired-storage";
  await db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const executionId = envelope.scope.executionId;
    expect(envelope.scope.units).toHaveLength(2);
    const result = progressiveRemoteEvidenceResult(envelope);
    const [physicalSetup] = await connection.execute(sql`SELECT revision.snapshot#>>'{derived,reynolds}' AS reynolds
      FROM sim_jobs job JOIN simulation_preset_revisions revision ON revision.id=job.simulation_preset_revision_id
      WHERE job.id=${executionId}::uuid`);
    result.polars[0].reynolds = Number(physicalSetup.reynolds);
    const polar = result.polars[0];
    // Keep the reported manifest, brokered upload and executed final dictionary
    // identical. Storage-only failures retain their original inventory.
    const manifestBytes = closedStorage ? progressiveArchiveManifestBytes : Buffer.from(JSON.stringify({ files: [
      ...parseEvidenceManifest(progressiveArchiveManifestBytes).bundled,
      archivedMomentumDictionary(envelope.request.solver!),
    ] }));
    const manifestSha256 = createHash("sha256").update(manifestBytes).digest("hex");
    const archive = parseEvidenceManifest(manifestBytes);
    const physical = {
      ...polar.attempts![0], converged: !closedStorage, stalled: false,
      ...(!closedStorage && {
        method_key: "openfoam.rans", fidelity: "rans" as const,
        evidence_artifacts: polar.attempts![0].evidence_artifacts!.map(artifact =>
          artifact.kind === "manifest" ? { ...artifact, sha256: manifestSha256, byte_size: manifestBytes.byteLength } : artifact),
      }),
      error: closedStorage ? "Retained failed physical source" : null, cm: 0,
    };
    if (!closedStorage) delete physical.failure_disposition;
    const diagnostic = {
      ...physical,
      aoa_deg: sibling === "same-angle" ? physical.aoa_deg : envelope.scope.units[1].alpha,
      case_slug: "isolated-material-domain-diagnostic",
      cl: sibling === "physical" ? 0.1 : null,
      cd: null,
      cm: null,
      converged: false,
      failure_disposition: sibling === "infrastructure" || sibling === "history" || closedStorage ? "infrastructure" as const
        : sibling === "hard_solver" ? "hard_solver" as const : "material_domain" as const,
      error: "MaterialDomainError: isolated native temperature clamp",
      evidence_artifacts: [],
      ...(sibling === "history" ? { force_history: { t: [0, 1], cl: [0.1, 0.2], cd: [0.01, 0.02], cm: [0, 0] } } : {}),
    };
    polar.points = closedStorage ? [] : [physical];
    polar.attempts = sibling === "omitted" ? [] : closedStorage ? [physical, diagnostic] : [diagnostic];
    result.state = closedStorage ? "failed" : "completed";
    const report: ProgressiveRemoteReport = {
      version: 1,
      solverId: envelope.solverId,
      promiseId: envelope.promiseId,
      executionId,
      assignmentSignature: envelope.contentSignature,
      sequence: 1,
      status: {
        job_id: executionId,
        state: closedStorage ? "failed" : "completed",
        total_cases: 2,
        completed_cases: sibling === "omitted" ? 1 : 2,
      },
      result,
      stopProof: {
        version: 1,
        job_id: executionId,
        execution_stopped: true,
        producer_stopped: true,
        namespace_verified: true,
        remaining: [],
        observed_at: new Date().toISOString(),
        error: null,
        fence: "terminal_result",
        ownership_basis: "recorded_execution_namespace",
      },
    };
    const completedWithDiagnostic = structuredClone(report);
    const historyReport = structuredClone(report);
    historyReport.status.state = "running";
    historyReport.result!.state = "running";
    historyReport.stopProof = null;
    await storeProgressiveRemoteReport(connection, {
      executionId,
      solverId: envelope.solverId,
      promiseId: envelope.promiseId,
      report: historyReport,
    });
    report.sequence = 2;
    if (!closedStorage) report.result!.polars[0].attempts = [];
    await storeProgressiveRemoteReport(connection, {
      executionId,
      solverId: envelope.solverId,
      promiseId: envelope.promiseId,
      report,
    });
    for (const sequence of [1, 2])
      expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({
        kind: "applied", sequence, stopped: sequence === 2,
      });
    if (sibling !== "same-angle") await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE sim_job_id=${executionId}::uuid AND unit_id IN (
        SELECT id FROM progressive_cfd_units WHERE aoa_deg=${diagnostic.aoa_deg})`);
    if (sibling !== "same-angle") await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)
        AND aoa_deg=${diagnostic.aoa_deg}`);
    let before = await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`);
    const inventory = progressiveRemoteReportInventory(historyReport);
    if (sibling === "omitted") {
      expect(inventory.sources).toHaveLength(1);
      await expect(assertProgressiveCfdEvidenceJob(connection, executionId, executionId, [{
        alpha: physical.aoa_deg, speed: polar.speed, chord: polar.chord, solverActiveSeconds: physical.solver_active_seconds,
      }])).rejects.toThrow("Obsolete or settled progressive CFD execution scope");
      expect(await connection.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
      throw rollback;
    }
    const source = inventory.sources.find((entry) => entry.case_slug === physical.case_slug)!;
    const diagnosticSource = inventory.sources.find((entry) => entry.case_slug === diagnostic.case_slug)!;
    expect([...terminalReportNoPhysicalEvidenceSignatures(completedWithDiagnostic)]).toEqual(
      sibling !== "physical" && sibling !== "history" ? [diagnosticSource.point_content_signature] : [],
    );
    if (sibling === "material") for (const changed of [
      { ...diagnostic, cl: 0.1 },
      { ...diagnostic, evidence_artifacts: physical.evidence_artifacts },
      { ...diagnostic, failure_disposition: "deterministic_mesh" as const },
      { ...diagnostic, converged: true },
      { ...diagnostic, force_history: { t: [0, 1], cl: [0.1, 0.2], cd: [0.01, 0.02], cm: [0, 0] } },
      { ...diagnostic, images: { pressure: "/retained-pressure.png" } },
    ]) {
      const altered = structuredClone(completedWithDiagnostic);
      altered.result!.polars[0].attempts![0] = changed;
      expect(terminalReportNoPhysicalEvidenceSignatures(altered).size).toBe(0);
    }
    expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({
      kind: "waiting", reason: "raw_evidence", sourceCount: 2,
      pendingCount: sibling !== "physical" && sibling !== "history" ? 1 : 2,
    });
    const delivery = {
      solverId: envelope.solverId,
      promiseId: envelope.promiseId,
      engineJobId: executionId,
      aoaDeg: physical.aoa_deg,
      engineCaseSlug: physical.case_slug!,
      remoteResultId: randomUUID(),
      remoteResultAttemptId: randomUUID(),
      progressiveEvidence: {
        sequence: 1,
        reportContentSignature: inventory.reportContentSignature,
        pointContentSignature: source.point_content_signature,
      },
    };
    const payload = {
      promiseId: envelope.promiseId,
      results: [{ ...delivery }],
    };
    const prepared = await prepareProgressivePolarImport(connection, payload, envelope.solverId);
    if (sibling === "same-angle") {
      expect([...await assertProgressivePolarImportScope(connection,prepared)]).toEqual([physical.aoa_deg]);
      const receipt = await recordProgressiveRemoteDiagnosticReceipt(connection, {
        solverId: envelope.solverId,promiseId: envelope.promiseId,engineJobId: executionId,
        aoaDeg: diagnostic.aoa_deg,engineCaseSlug: diagnostic.case_slug,
        progressiveEvidence: { sequence: 1,reportContentSignature: inventory.reportContentSignature,
          pointContentSignature: diagnosticSource.point_content_signature },
      });
      expect(receipt).toMatchObject({ kind: "retained-progressive-diagnostic",pointContentSignature: diagnosticSource.point_content_signature });
      expect(await readProgressiveRemoteRetention(connection,executionId)).toMatchObject({
        kind: "waiting",reason: "raw_evidence",pendingCount: 1,
      });
      throw rollback;
    }
    if (sibling === "physical" || sibling === "history") {
      await expect(assertProgressivePolarImportScope(connection, prepared)).rejects.toThrow();
      expect(await connection.execute(sql`SELECT result_attempt_id FROM progressive_remote_evidence_receipts
        WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
      throw rollback;
    }
    expect([...await assertProgressivePolarImportScope(connection, prepared)]).toEqual([physical.aoa_deg]);
    await expect(assertProgressiveCfdEvidenceJob(connection, executionId, executionId)).rejects.toThrow(
      "Obsolete or settled progressive CFD execution scope",
    );
    const physicalCase = {
      alpha: physical.aoa_deg,
      speed: polar.speed,
      chord: polar.chord,
      solverActiveSeconds: physical.solver_active_seconds,
    };
    await expect(assertProgressiveCfdEvidenceJob(connection, executionId, executionId, [
      { ...physicalCase, alpha: diagnostic.aoa_deg },
    ])).rejects.toThrow();
    await expect(assertProgressiveCfdEvidenceJob(connection, executionId, executionId, [
      { ...physicalCase, speed: polar.speed + 1 },
    ])).rejects.toThrow("exact physical scope");
    for (const mutation of [
      sql`UPDATE progressive_cfd_units SET lease_token=${randomUUID()}::uuid
        WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)
          AND aoa_deg=${physical.aoa_deg}`,
      sql`UPDATE sim_campaigns SET status='cancelled'
        WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid)`,
      sql`UPDATE progressive_generations SET status='cancelled'
        WHERE id=${envelope.scope.generationId}::uuid`,
      sql`INSERT INTO progressive_cfd_attempts
        (token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
        SELECT ${randomUUID()}::uuid,attempt.unit_id,'isolated newer owner',attempt.execution_recipe_id,
          attempt.started_at+interval '1 second',clock_timestamp(),'failed'
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg=${physical.aoa_deg}`,
      sql`DELETE FROM progressive_remote_report_inventories
        WHERE sim_job_id=${executionId}::uuid AND sequence=1`,
      sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,tokens}',${JSON.stringify([randomUUID(), randomUUID()])}::jsonb)
        WHERE id=${executionId}::uuid`,
      sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`,
      sql`INSERT INTO progressive_cfd_attempts
        (token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
        SELECT ${randomUUID()}::uuid,attempt.unit_id,'newer diagnostic owner',attempt.execution_recipe_id,
          attempt.started_at+interval '1 second',clock_timestamp(),'failed'
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg=${diagnostic.aoa_deg}`,
      ...(sibling === "material" ? [] : [sql`UPDATE progressive_cfd_units SET lease_owner='foreign diagnostic owner'
        WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)
          AND aoa_deg=${diagnostic.aoa_deg}`]),
    ]) {
      const restore = new Error("Restore rejected mixed delivery owner");
      await connection.transaction(async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(mutation);
        await expect(assertProgressiveCfdEvidenceJob(scoped, executionId, executionId, [physicalCase])).rejects.toThrow();
        throw restore;
      }).catch((error) => { if (error !== restore) throw error; });
    }
    const entry = prepared.get(physical.aoa_deg)!;
    const projection = progressiveRemotePointProjection(entry.source);
    const runtime = await resolveEngineRuntimeBuild(connection, projection.engine);
    if (!runtime) throw new Error("Missing signed mixed-delivery engine runtime");
    const [job] = await connection.execute(sql`SELECT airfoil_id,bc_ids,simulation_preset_revision_id,campaign_id
      FROM sim_jobs WHERE id=${executionId}::uuid`);
    const [cell] = await connection.execute(sql`SELECT id FROM results
      WHERE airfoil_id=${job.airfoil_id}::uuid AND simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid
        AND aoa_deg=${physical.aoa_deg}`);
    const values: typeof resultAttempts.$inferInsert = {
      solverImplementationId: runtime.solverImplementationId,
      solverRuntimeBuildId: runtime.solverRuntimeBuildId,
      resultId: String(cell.id),
      airfoilId: String(job.airfoil_id),
      bcId: (job.bc_ids as string[])[0],
      simulationPresetRevisionId: String(job.simulation_preset_revision_id),
      simJobId: executionId,
      aoaDeg: projection.aoaDeg,
      status: projection.status,
      source: projection.source,
      regime: projection.regime,
      cl: projection.cl,
      cd: projection.cd,
      cm: projection.cm,
      clCd: projection.clCd,
      clStd: projection.clStd,
      cdStd: projection.cdStd,
      cmStd: projection.cmStd,
      stalled: projection.stalled,
      unsteady: projection.unsteady,
      converged: projection.converged,
      finalResidual: projection.finalResidual,
      iterations: projection.iterations,
      yPlusAvg: projection.yPlusAvg,
      yPlusMax: projection.yPlusMax,
      nCells: projection.nCells,
      firstOrderFallback: projection.firstOrderFallback,
      strouhal: projection.strouhal,
      error: projection.error,
      qualityWarnings: projection.qualityWarnings,
      methodKey: projection.methodKey,
      engineJobId: projection.engineJobId,
      engineCaseSlug: projection.engineCaseSlug,
      evidencePayload: projection.evidencePayload,
      validForPolar: !closedStorage,
    };
    for (const changed of [
      { cl: 99, validForPolar: false },
      projection.status === "failed"
        ? { status: "done" as const, source: "solved" as const, converged: true, validForPolar: true }
        : { status: "failed" as const, source: "queued" as const, converged: false, validForPolar: false },
    ]) {
      const [changedRaw] = await connection.insert(resultAttempts).values({ ...values, ...changed }).returning();
      await expect(recordProgressiveRemoteEvidenceReceipt(connection, {
        ...delivery, resultAttemptId: changedRaw.id,
      })).rejects.toThrow("reported source values");
      await connection.delete(resultAttempts).where(eq(resultAttempts.id,changedRaw.id));
    }
    const [raw] = await connection.insert(resultAttempts).values(values).returning();
    if (!raw.resultId) throw new Error("Mixed delivery requires its exact stored result");
    if (closedStorage) {
      await connection.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"=clock_timestamp()-interval '1 minute'
        WHERE id=${envelope.promiseId}::uuid`);
      await connection.execute(sql`UPDATE sim_jobs SET status='cancelled',"ingestedAt"=NULL,
        ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
        WHERE sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
        WHERE id IN(SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
      before = await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`);
      expect(await connection.execute(progressiveSettlementJobsSql([executionId]))).toEqual([]);
    }
    const retainedDelivery = { ...delivery, resultAttemptId: raw.id, storageOnly: closedStorage };
    const receipt = await recordProgressiveRemoteEvidenceReceipt(connection, retainedDelivery);
    expect(receipt).toMatchObject({
      executionId, resultAttemptId: raw.id, pointContentSignature: source.point_content_signature,
    });
    expect(await recordProgressiveRemoteEvidenceReceipt(connection, retainedDelivery)).toEqual(receipt);
    expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({
      kind: "waiting", reason: "archives", sourceCount: 2, pendingCount: 1,
    });
    const [association] = await connection.execute(sql`SELECT evidence.evidence_signature,attempt.sim_job_id,unit.aoa_deg
      FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE evidence.result_attempt_id=${raw.id}::uuid`);
    expect(association).toEqual(closedStorage ? undefined : {
      evidence_signature: analysisContentHash(raw.evidencePayload), sim_job_id: executionId, aoa_deg: physical.aoa_deg,
    });
    const history = await retainedSolverReports(connection, { campaignId: String(job.campaign_id), includeDelivered: true });
    const retained = history.items.find((item) => item.executionId === executionId && item.sequence === 1)!;
    expect(retained).toBeDefined();
    const downloaded = await retainedSolverReportDownload(connection, retained);
    expect(JSON.parse(downloaded.content).result.polars[0].attempts.find((point: { case_slug: string }) =>
      point.case_slug === diagnostic.case_slug)).toEqual(diagnostic);
    expect(analysisContentHash(JSON.parse(downloaded.content))).toBe(inventory.reportContentSignature);
    expect(await connection.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`)).toEqual(before);
    expect(await connection.execute(sql`SELECT id FROM result_attempts
      WHERE sim_job_id=${executionId}::uuid AND aoa_deg=${diagnostic.aoa_deg}`)).toHaveLength(0);
    const [promise] = await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${envelope.promiseId}::uuid`);
    expect(promise.status).toBe(closedStorage ? "expired" : "active");
    if (closedStorage) expect(await connection.execute(progressiveSettlementJobsSql([executionId]))).toEqual([]);
    else expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "waiting", reason: "archives" });
    const uploadId = randomUUID();
    const [solver] = await connection.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
    const [promised] = await connection.execute(sql`SELECT id FROM sync_sweep_promise_points
      WHERE promise_id=${envelope.promiseId}::uuid AND aoa_deg=${physical.aoa_deg}`);
    const identity = {
      bucket: "isolated-mixed-terminal-custody",
      objectKey: `solver-evidence/v1/sha256/cc/${"c".repeat(64)}.tar.zst`,
      generation: "9007199254740993123", crc32c: "ImIEBA==",
      storedSha256: "c".repeat(64), storedByteSize: 500,
      tarSha256: "d".repeat(64), tarByteSize: 1500,
      manifestSha256, manifestByteSize: manifestBytes.byteLength,
      zstdLevel: 3, bundledFileCount: archive.bundled.length, verifiedAt: new Date(),
    };
    await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
      request_payload=coalesce(request_payload,'{}'::jsonb)||${JSON.stringify({ solverId: envelope.solverId })}::jsonb
      WHERE id=${envelope.promiseId}::uuid`);
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update("isolated-mixed-terminal-credential").digest("hex")}
      WHERE id=${envelope.solverId}::uuid`);
    await connection.insert(syncBrokeredEvidenceUploads).values({
      ...identity, id: uploadId, idempotencyKey: randomUUID(), state: "verified",
      promiseId: envelope.promiseId, promisePointId: String(promised.id), solverId: envelope.solverId,
      sourceInstanceId: String(solver.instance_id), remoteResultId: delivery.remoteResultId,
      remoteResultAttemptId: delivery.remoteResultAttemptId, aoaDeg: physical.aoa_deg,
      engineJobId: executionId, engineCaseSlug: physical.case_slug,
    });
    const owner = {
      resultId: raw.resultId, resultAttemptId: raw.id, airfoilId: raw.airfoilId,
      simJobId: raw.simJobId, engineJobId: raw.engineJobId, engineCaseSlug: raw.engineCaseSlug,
      methodKey: raw.methodKey, solverImplementationId: raw.solverImplementationId,
      solverRuntimeBuildId: raw.solverRuntimeBuildId, aoaDeg: raw.aoaDeg,
    };
    const [bundle] = await connection.insert(solverEvidenceArtifacts).values({
      ...owner, kind: "engine_bundle", storageKey: identity.objectKey,
      mimeType: "application/zstd", sha256: identity.storedSha256, byteSize: identity.storedByteSize,
      metadata: { remoteEvidenceUploadId: uploadId, storageBackend: "gcs", ...identity },
    }).returning();
    const [manifest] = await connection.insert(solverEvidenceArtifacts).values({
      ...owner, kind: "manifest", storageKey: `${identity.objectKey}.manifest`,
      mimeType: "application/json", sha256: identity.manifestSha256, byteSize: identity.manifestByteSize,
    }).returning();
    const resultId = raw.resultId;
    const bind = (db: DB) => db.update(syncBrokeredEvidenceUploads).set({
      state: "bound", boundAt: new Date(), canonicalResultId: resultId,
      canonicalResultAttemptId: raw.id, canonicalArtifactId: bundle.id,
    }).where(eq(syncBrokeredEvidenceUploads.id, uploadId));
    const register = (db: DB) => registerVerifiedBrokeredEvidenceArchive(db, {
      resultId, resultAttemptId: raw.id, sourceArtifactId: bundle.id,
      manifestArtifactId: manifest.id, evidenceBase: "isolated-case", identity,
      memberSet: archive.memberSet,
    });
    if (closedStorage) {
      // The archive can be current before the broker has bound the upload.
      // A stopped expired owner with only gaps still owes its exact receipt.
      const restore = new Error("Restore unresolved cancelled archive review");
      await connection.transaction(async (nested) => {
        const scoped = nested as unknown as DB;
        await register(scoped);
        await scoped.execute(sql`UPDATE sim_jobs SET "finishedAt"=clock_timestamp() WHERE id=${executionId}::uuid`);
        await scoped.execute(sql`UPDATE results SET sim_job_id=NULL,status='pending',source='queued'
          WHERE sim_job_id=${executionId}::uuid`);
        const select = async (ids?: string[]) =>
          (await selectProgressiveRemoteProgressJobs(scoped, ids, 8, { automatic: true }))
            .terminalJobs.filter(row => row.sim_job_id === executionId);
        expect(await readProgressiveRemoteRetention(scoped, executionId)).toMatchObject({
          kind: "waiting", reason: "archives", pendingCount: 1,
        });
        expect(await select()).toMatchObject([{ historical_only: false }]);
        expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true }))
          .toMatchObject({ settled: 1, applied: 0, indexed: 0, stopped: 0, errors: [] });
        expect(await select()).toEqual([]);
        expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true }))
          .toMatchObject({ settled: 0, waiting: 0, errors: [] });
        expect(await select([executionId])).toHaveLength(1);
        expect(await scoped.execute(sql`SELECT status, "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`))
          .toEqual([{ status: "cancelled", ingestedAt: null }]);
        await bind(scoped);
        expect(await select()).toMatchObject([{ historical_only: false }]);
        expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true }))
          .toMatchObject({ settled: 1, waiting: 0, errors: [] });
        expect(await scoped.execute(sql`SELECT status, "ingestedAt" IS NOT NULL AS ingested
          FROM sim_jobs WHERE id=${executionId}::uuid`)).toEqual([{ status: "cancelled", ingested: true }]);
        expect(await scoped.execute(sql`SELECT attempt.token,attempt.outcome,unit.id,unit.state,unit.lease_token
          FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
          WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.aoa_deg`)).toEqual(before);
        throw restore;
      }).catch(error => { if (error !== restore) throw error; });
    }
    await bind(connection);
    await register(connection);
    await readProgressiveEvidenceCustodyReceipt(connection, delivery, uploadId);
    expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({
      kind: "retained", sources: [{ resultAttemptId: raw.id, archived: true, storageOnly: closedStorage }],
    });
    if (closedStorage) {
      // The campaign row can disappear with the job, signed receipt, archive
      // and stop still present. A real missing-owner wait must not hot-loop.
      const restore = new Error("Restore cancelled campaign owner");
      await connection.transaction(async nested => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`UPDATE sim_jobs SET campaign_id=NULL, "finishedAt"=clock_timestamp()
          WHERE id=${executionId}::uuid`);
        await scoped.execute(sql`UPDATE results SET sim_job_id=NULL,status='pending',source='queued'
          WHERE sim_job_id=${executionId}::uuid`);
        const auto = () => reconcileProgressiveRemoteProgress(scoped, { automatic: true });
        expect(await settleProgressiveRemoteJob(scoped, executionId)).toMatchObject({ kind: "waiting", reason: "campaign_lock" });
        expect(await auto()).toMatchObject({ settled: 0, waiting: 1, errors: [] });
        expect(await auto()).toMatchObject({ settled: 0, waiting: 0, errors: [] });
        expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true, jobIds: [executionId] }))
          .toMatchObject({ settled: 0, waiting: 1, errors: [] });
        expect(await auto()).toMatchObject({ settled: 0, waiting: 1, errors: [] });
        await scoped.execute(sql`UPDATE sim_jobs SET campaign_id=${job.campaign_id}::uuid WHERE id=${executionId}::uuid`);
        expect(await auto()).toMatchObject({ settled: 1, waiting: 0, errors: [] });
        throw restore;
      }).catch(error => { if (error !== restore) throw error; });
      expect(await connection.execute(progressiveSettlementJobsSql([executionId]))).toMatchObject([{ sim_job_id: executionId }]);
      for (const mutation of [
        sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,chord_lengths}','[999]'::jsonb)
          WHERE id=${executionId}::uuid`,
        sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`,
        sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${executionId}::uuid AND sequence=2`,
        sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET ingest_lease_token='live-storage-owner',ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
          WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET ingest_lease_token='indefinite-storage-owner',ingest_lease_expires_at=NULL
          WHERE id=${executionId}::uuid`,
      ]) {
        const restore = new Error("Restore closed storage selector guard");
        await connection.transaction(async (nested) => {
          const scoped = nested as unknown as DB;
          await scoped.execute(mutation);
          expect(await scoped.execute(progressiveSettlementJobsSql([executionId]))).toEqual([]);
          const [unchanged] = await scoped.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
          expect(unchanged.ingestedAt).toBeNull();
          throw restore;
        }).catch((error) => { if (error !== restore) throw error; });
      }
      const [sourceJob] = await connection.select().from(simJobs).where(eq(simJobs.id, executionId));
      const [sourcePromise] = await connection.select().from(syncSweepPromises).where(eq(syncSweepPromises.id, envelope.promiseId));
      const backlog = Array.from({ length: 129 }, () => {
        const unfinishedId = randomUUID();
        const units = envelope.scope.units.map((unit) => ({ ...unit, token: randomUUID() }));
        return sealProgressiveRemoteExecution({
          solverId: envelope.solverId, promiseId: randomUUID(),
          scope: { ...envelope.scope, executionId: unfinishedId, units, tokens: units.map((unit) => unit.token) },
          request: { ...envelope.request, execution_id: unfinishedId },
        });
      });
      const oldestPoll = new Date("2000-01-01T00:00:00Z");
      const liveLease = new Date(Date.now() + 3_600_000);
      await connection.insert(simJobs).values(backlog.map((unfinished) => ({
        ...sourceJob, id: unfinished.scope.executionId, engineJobId: unfinished.scope.executionId,
        status: "ingesting" as const, engineState: "failed", ingestedAt: null, finishedAt: null,
        polledAt: oldestPoll, ingestLeaseToken: unfinished.scope.executionId, ingestLeaseExpiresAt: liveLease,
        requestPayload: { ...sourceJob.requestPayload as Record<string, unknown>, progressive: unfinished.scope, engineRequest: unfinished.request },
      })));
      await connection.insert(syncSweepPromises).values(backlog.map((unfinished) => ({
        ...sourcePromise, id: unfinished.promiseId, status: "active" as const, expiresAt: liveLease,
        expiredAt: null, cancelledAt: null, fulfilledAt: null,
      })));
      await connection.insert(progressiveRemoteDispatches).values(backlog.map((unfinished) => ({
        simJobId: unfinished.scope.executionId, promiseId: unfinished.promiseId, solverId: unfinished.solverId,
        cpuSlots: 1, contentSignature: unfinished.contentSignature, envelope: { ...unfinished },
      })));
      await connection.insert(progressiveCfdAttempts).values(backlog.flatMap((unfinished) => unfinished.scope.units.map((unit) => ({
        token: unit.token, unitId: unit.unitId, owner: "unfinished historic ingestion", executionRecipeId: unfinished.scope.recipeId,
        simJobId: unfinished.scope.executionId, startedAt: oldestPoll, leaseUntil: oldestPoll, outcome: "expired",
      }))));
      const candidates = await connection.execute(progressiveSettlementJobsSql());
      expect(candidates).toHaveLength(128);
      expect(new Set(candidates.map((candidate) => candidate.sim_job_id)).size).toBe(128);
      expect(candidates[6].sim_job_id).toBe(executionId);
      const { terminalJobs: automaticCandidates } = await selectProgressiveRemoteProgressJobs(connection, undefined, 8, { automatic: true });
      expect(automaticCandidates).toHaveLength(128);
      expect(automaticCandidates[4]).toMatchObject({ sim_job_id: executionId, historical_only: false });
      expect(automaticCandidates.filter((candidate) => candidate.historical_only)).toEqual([]);
      const unfinishedIds = new Set(backlog.map((unfinished) => unfinished.scope.executionId));
      expect(candidates.filter((candidate) => unfinishedIds.has(String(candidate.sim_job_id)))).toHaveLength(127);
      for (const staleEpoch of [false, true]) {
        const replacementToken = randomUUID();
        const restore = new Error("Restore newer closed storage owner");
        await connection.transaction(async (nested) => {
          const scoped = nested as unknown as DB;
          if (staleEpoch) await scoped.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`);
          await scoped.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome)
            SELECT ${replacementToken}::uuid,unit_id,'newer unrelated solver owner',execution_recipe_id,
              clock_timestamp()+interval '1 second',clock_timestamp()+interval '1 hour','running'
            FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid AND token=${envelope.scope.units[0].token}::uuid`);
          await scoped.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${replacementToken}::uuid,
            lease_owner='newer unrelated solver owner',lease_until=clock_timestamp()+interval '1 hour'
            WHERE id=${envelope.scope.units[0].unitId}::uuid`);
          const ownerBefore = await scoped.execute(sql`SELECT * FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`);
          const pointersBefore = await scoped.execute(sql`SELECT id,current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`);
          expect(await reconcileProgressiveRemoteProgress(scoped, staleEpoch
            ? { jobIds: [executionId], automatic: true }
            : { automatic: true })).toMatchObject({ settled: 1, errors: [] });
          expect(await scoped.execute(sql`SELECT * FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`)).toEqual(ownerBefore);
          expect(await scoped.execute(sql`SELECT outcome FROM progressive_cfd_attempts WHERE token=${replacementToken}::uuid`)).toEqual([{ outcome: "running" }]);
          expect(await scoped.execute(sql`SELECT id,current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`)).toEqual(pointersBefore);
          throw restore;
        }).catch((error) => { if (error !== restore) throw error; });
      }
      expect(await reconcileProgressiveRemoteProgress(connection)).toMatchObject({ settled: 1, waiting: 7, errors: [] });
      const unfinished = await connection.execute(sql`SELECT id,status,"ingestedAt","polledAt",ingest_lease_token
        FROM sim_jobs WHERE id IN (${sql.join([...unfinishedIds].map((id) => sql`${id}::uuid`),sql`,`)})`);
      expect(unfinished).toHaveLength(129);
      expect(unfinished.filter((candidate) => new Date(String(candidate.polledAt)).getTime() > oldestPoll.getTime())).toHaveLength(7);
      expect(unfinished.every((candidate) => candidate.status === "ingesting" && candidate.ingestedAt === null && candidate.ingest_lease_token === candidate.id)).toBe(true);
      const [finished] = await connection.execute(sql`SELECT status,"ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
      expect(finished.status).toBe("cancelled");
      expect(finished.ingestedAt).not.toBeNull();
      expect(await connection.execute(progressiveSettlementJobsSql([executionId]))).toEqual([]);
      expect(await reconcileProgressiveRemoteProgress(connection, { jobIds: [executionId] })).toMatchObject({ settled: 0, errors: [] });
      const [preserved] = await connection.execute(sql`SELECT raw.status,raw.valid_for_polar,raw.evidence_payload,
        result.current_result_attempt_id FROM result_attempts raw JOIN results result ON result.id=raw.result_id WHERE raw.id=${raw.id}::uuid`);
      expect(preserved).toMatchObject({ status: "failed", valid_for_polar: false, current_result_attempt_id: null });
      expect(analysisContentHash(preserved.evidence_payload)).toBe(analysisContentHash(raw.evidencePayload));
      expect(await connection.execute(sql`SELECT result_attempt_id FROM progressive_cfd_evidence WHERE result_attempt_id=${raw.id}::uuid`)).toEqual([]);
      expect(await readProgressiveRemoteRetention(connection, executionId)).toMatchObject({ kind: "retained", sources: [{ archived: true, storageOnly: true }] });
      throw rollback;
    }
    expect(await connection.execute(sql`SELECT ${steadySchemeStatusSql(raw.id)} AS status`))
      .toEqual([{ status: "matched" }]);
    await refreshPolarClassificationsForJob(connection, String(job.airfoil_id), String(job.simulation_preset_revision_id), executionId);
    const [beforePublication] = await connection.execute(sql`SELECT result.current_result_attempt_id,classification.state
      FROM result_attempts attempt JOIN results result ON result.id=attempt.result_id
      JOIN result_classifications classification ON classification.result_attempt_id=attempt.id WHERE attempt.id=${raw.id}::uuid`);
    expect(beforePublication).toMatchObject({ current_result_attempt_id: null, state: "accepted" });
    if (sibling === "infrastructure") for (const verdict of ["exclude", "defer"] as const) {
      const restore = new Error(`Restore ${verdict} review publication guard`);
      await connection.transaction(async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
          VALUES(${raw.resultId}::uuid,${verdict},'isolated mixed diagnostic review')`);
        const reviewed = await reconcileProgressiveRemoteProgress(scoped, { jobIds: [executionId] });
        expect(reviewed.errors).toEqual([]);
        const [protectedResult] = await scoped.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`);
        expect(protectedResult.current_result_attempt_id).toBeNull();
        const [retainedRaw] = await scoped.execute(sql`SELECT evidence_payload FROM result_attempts WHERE id=${raw.id}::uuid`);
        expect(analysisContentHash(retainedRaw.evidence_payload)).toBe(analysisContentHash(raw.evidencePayload));
        throw restore;
      }).catch((error) => { if (error !== restore) throw error; });
    }
    expect(await reconcileProgressiveRemoteProgress(connection, { jobIds: [executionId] })).toMatchObject({
      settled: 1, waiting: 0, errors: [],
    });
    const [finished] = await connection.execute(sql`SELECT status,"ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
    expect(finished.status).toBe("done");
    expect(finished.ingestedAt).not.toBeNull();
    const [published] = await connection.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`);
    expect(published.current_result_attempt_id).toBe(raw.id);
    const [diagnosticState] = await connection.execute(sql`SELECT attempt.outcome,unit.state,unit.lease_token
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${executionId}::uuid AND unit.aoa_deg=${diagnostic.aoa_deg}`);
    expect(diagnosticState).toMatchObject({ outcome: "failed", state: "gap", lease_token: null });
    const [accepted] = await connection.execute(sql`SELECT count(*)::integer AS count FROM result_attempts
      WHERE sim_job_id=${executionId}::uuid AND aoa_deg=${diagnostic.aoa_deg} AND valid_for_polar`);
    expect(accepted.count).toBe(0);
    if (sibling === "infrastructure") {
      // Real retained evidence and a closed promise can owe classification
      // without changing on review. Keep raw evidence and its accepted pointer
      // intact, remove only the derived classification inside this rollback.
      // Unknown polls still receive a real automatic review. A recent unchanged
      // review then waits, while explicit reviews continue to work.
      const restore = new Error("Restore unchanged retained classification review");
      await expect(connection.transaction(async (nested) => {
        const scoped = nested as unknown as DB;
        await scoped.execute(sql`DELETE FROM result_classifications WHERE result_attempt_id=${raw.id}::uuid`);
        await scoped.execute(sql`UPDATE sim_jobs SET "polledAt"=NULL WHERE id=${executionId}::uuid`);
        const immutableBefore = await scoped.execute(sql`SELECT id,evidence_payload,status,valid_for_polar
          FROM result_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY id`);
        const { terminalJobs: unreviewed } = await selectProgressiveRemoteProgressJobs(scoped, undefined, 8, { automatic: true });
        expect(unreviewed.filter((candidate) => candidate.sim_job_id===executionId))
          .toMatchObject([{ sim_job_id: executionId, historical_only: false }]);
        expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true }))
          .toMatchObject({ applied: 0,indexed: 0,stopped: 0,settled: 1,historicalSettled: 0,errors: [] });
        for (let pass=0;pass<2;pass+=1) {
          const { terminalJobs: candidates } = await selectProgressiveRemoteProgressJobs(scoped, undefined, 8, { automatic: true });
          expect(candidates.filter((candidate) => candidate.sim_job_id===executionId)).toEqual([]);
          expect(await reconcileProgressiveRemoteProgress(scoped, { automatic: true }))
            .toMatchObject({ applied: 0,indexed: 0,stopped: 0,settled: 0,historicalSettled: 0,waiting: 0,errors: [] });
          const { terminalJobs: manual } = await selectProgressiveRemoteProgressJobs(scoped, [executionId], 8, { automatic: true });
          expect(manual.map((candidate) => candidate.sim_job_id)).toEqual([executionId]);
          expect(await reconcileProgressiveRemoteProgress(scoped, { jobIds: [executionId] }))
            .toMatchObject({ applied: 0,indexed: 0,stopped: 0,settled: 1,errors: [] });
          const [point] = await scoped.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${raw.resultId}::uuid`);
          expect(point.current_result_attempt_id).toBe(raw.id);
          expect(await scoped.execute(sql`SELECT id,evidence_payload,status,valid_for_polar
            FROM result_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY id`)).toEqual(immutableBefore);
        }
        throw restore;
      })).rejects.toBe(restore);
    }
    throw rollback;
  }).catch((error) => { if (error !== rollback) throw error; });
}
