import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { execFile, execFileSync } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import {
  acknowledgeProgressiveCfdExecutionStop,
  acknowledgeProgressiveWorkerReport,
  analysisContentHash,
  createClient,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  readProgressiveRemoteAssignment,
  resultAttempts,
  results,
  sealProgressiveRemoteExecution,
  signProgressiveEvidenceCustodyReceipt,
  simJobs,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteExecutionEnvelope,
  type ProgressiveRemoteReport,
  type ProgressiveEvidenceCustodyReceipt,
  type DB,
} from "@aerodb/db";
import { OPENCFD_2606_ENGINE, resolveSolverCaseAllocations, solverBudgetCaseKey, type EngineClient, type PolarPoint } from "@aerodb/engine-client";
import { storeProgressiveRemoteReport } from "@aerodb/db/progressive-remote-reports";
import { recordProgressiveRemoteDiagnosticReceipt, type ProgressiveRemoteDiagnosticReceipt } from "@aerodb/db/progressive-remote-diagnostic-receipts";
import { createMinimalSolverFixture } from "../../../packages/db/test/solver-fixture";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { withArchiveFixture } from "./progressive-report-archive-fixture";
import { verifyDiagnosticMirror, verifyDiagnosticRepeatChain } from "./progressive-terminal-diagnostic-fixture";
import { verifyCompletedResultMirror } from "./progressive-terminal-result-fixture";
import { persistClaimedRemotePromise } from "../src/remote-solver";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { reconcileTerminalMirrorBackgroundPass } from "../src/progressive-observation-service";
import { readCompleteTerminalDiagnostics, readExtendedTerminalDiagnostics, readLongTerminalDiagnostics, readTerminalDiagnostics } from "../src/progressive-terminal-diagnostic";
import { indexProgressiveRemoteReport } from "@aerodb/db/progressive-remote-inventory";
import { applyProgressiveRemoteProgress } from "../src/progressive-remote-progress";
import { settleProgressiveRemoteJob } from "../src/progressive-remote-settlement";
import { acknowledgeLatestProgressiveRemoteStop } from "../src/progressive-remote-stop-receipt";
import { recoverProgressiveCancelledRuntimeCharge, type CancelledRuntimeChargeSelection } from "@aerodb/db/progressive-cancelled-runtime-charge";
import { installProgressiveReportArchiveReader, resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import { ProgressivePriorStagingPriority } from "../src/progressive-prior-staging";
import { progressiveStagingSelectionSql, requestPriorPromiseStaging } from "../src/progressive-staging-selection";
import { stageNextProgressiveWorkerEvidence, stageProgressiveWorkerEvidence } from "../src/progressive-worker-evidence";
import { reusableProgressiveReportAttempts } from "../src/progressive-evidence-reuse";
import { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } from "@aerodb/db/polar-compatibility-cache";
import { refreshPolarCacheForRevision } from "@aerodb/db/polar-cache";
import { METHOD_COMPATIBILITY_HASH_VERSION } from "@aerodb/db/solver-implementations";
import { methodCompatibilityHashForSnapshot, type SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { recordProgressiveRemoteEvidenceReceipt, storedProgressivePointReceipt } from "@aerodb/db/progressive-remote-evidence-receipts";
import { installProgressiveRetentionReader, progressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import { readAttemptEvidenceText } from "@aerodb/db/attempt-evidence-reader";
import { archiveAttemptEvidence } from "../src/attempt-evidence-service";
import { createAttemptEvidenceSettlementDependencies, settleAttemptEvidenceHistory } from "../src/attempt-evidence-settlement";
import { setAttemptEvidenceStoragePolicy } from "@aerodb/db/attempt-evidence-projection";
import { createAttemptServerDependencyVerifier } from "@aerodb/db/attempt-evidence-dependency-verifier";
import { dumpRegisteredFixture, withRegisteredRoundDatabases } from "../../../packages/db/test/registered-replacement-db-fixture";
import { databaseUrl } from "../../../packages/db/src/env";
import { AttemptEvidenceStore } from "../src/attempt-evidence-store";
import { SettlementGcs } from "../test-support/attempt-settlement-fixture";
import { readTerminalRenderReceipts } from "../src/progressive-terminal-render";
import { sharedAnchorReaderFixture } from "../test-support/shared-anchor-reader-fixture";
import { memoryReportObjects } from "./shared-report-object-fixture";
import { readSharedReport } from "../src/shared-report-archive";

// Only the API's connection is redirected. Authentication, route parsing,
// signed reports, receipt verification and PostgreSQL selectors remain real.
const renderApiConnection = vi.hoisted(() => ({ db: null as DB | null }));
let failedRenderRun: Promise<void> | undefined;
vi.mock("../../api/src/db", async original => ({
  ...await original<typeof import("../../api/src/db")>(),
  get db() { return renderApiConnection.db; },
  get syncDb() { return renderApiConnection.db; },
}));

const client = createClient({ max: 1 });
afterAll(async () => {
  try { await failedRenderRun; }
  finally { await client.sql.end(); }
});
const url = "https://registered.invalid/api/sync/v1",
  token = "registered-worker-test-token";

// Restore only this fixture's role, including an inherited role stub. Global
// unstubAllEnvs() can tear down another fixture after a Vitest timeout.
async function withTerminalMirrorRole<T>(role: "hub" | "remote-solver", run: () => Promise<T>): Promise<T> {
  const previous = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
  try { return await run(); }
  finally {
    if (previous === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previous;
  }
}

/** Real migrated tables, report publication, runtime accounting and settlement.
 * Every fixture, including its reusable setup, rolls back with this transaction. */
async function withCancelledRuntime(
  run: (fixture: {
    db: DB;
    envelope: ProgressiveRemoteExecutionEnvelope;
    report: ProgressiveRemoteReport;
    publish: (report: ProgressiveRemoteReport, db?: DB) => ReturnType<typeof applyProgressiveRemoteProgress>;
    read: () => Promise<Record<string, unknown>[]>;
  }) => Promise<void>,
  options: { swapAttemptTokens?: boolean; angles?: number[]; unitBudgetSeconds?: number } = {},
) {
  const rollback = new Error("rollback cancelled runtime fixture");
  try {
    await client.db.transaction(async (transaction) => {
      const db = transaction as unknown as DB;
      const executionId = randomUUID(), campaignId = randomUUID(), planId = randomUUID();
      const generationId = randomUUID(), workId = randomUUID(), solverId = randomUUID(), promiseId = randomUUID();
      const setup = await createMinimalSolverFixture(db, `cancel-runtime-${executionId}`);
      // These cases exercise real value compatibility, unlike the intentionally
      // incomplete generic fixture. Insert a new immutable revision, not an edit.
      const [revision] = await db.execute(sql`INSERT INTO simulation_preset_revisions
        SELECT (jsonb_populate_record(NULL::simulation_preset_revisions,to_jsonb(r)||jsonb_build_object(
          'id',gen_random_uuid(),'revision_number',2,'signature_hash',${`cancel-runtime-${executionId}-compatible`}::text,
          'snapshot',r.snapshot||jsonb_build_object('derived',jsonb_build_object('reynolds',r.reynolds,'mach',r.mach),
            'engine',jsonb_build_object('implementationId',s.id,'key',s.key,'family',s.family,'distribution',s.distribution,
              'releaseVersion',s.release_version,'methodFamily',s.method_family,'numericsRevision',s.numerics_revision,
              'adapterContractVersion',s.adapter_contract_version))))).*
        FROM simulation_preset_revisions r JOIN solver_implementations s ON s.id=r.solver_implementation_id
        WHERE r.id=${setup.revisionId}::uuid RETURNING id`);
      setup.revisionId = String(revision.id);
      const [physical] = await db.execute(sql`SELECT airfoil.id,airfoil.slug,epoch.id AS epoch_id
        FROM airfoils airfoil CROSS JOIN calculation_epochs epoch WHERE epoch.current LIMIT 1`);
      if (!physical) throw new Error("Cancellation accounting requires the graph's seeded catalog and epoch");
      const targetId = analysisContentHash({ fixture: executionId, physical: physical.id });
      const recipeId = analysisContentHash({ revision: setup.revisionId, recipe: {} });
      const units = (options.angles ?? [0, 5]).map((alpha) => ({
        unitId: randomUUID(), token: randomUUID(), alpha, activeBudgetSeconds: 900,
      }));
      const envelope = sealProgressiveRemoteExecution({
        solverId, promiseId,
        scope: { executionContract: "progressive-cfd-v1", executionId, epochId: String(physical.epoch_id),
          generationId, targetId, stage: 2, recipeId, tokens: units.map((unit) => unit.token), units },
        request: { execution_id: executionId, airfoil: { name: String(physical.slug) },
          chord_lengths: [0.987654], speeds: [19.876543], aoa: { angles: units.map((unit) => unit.alpha) },
          expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: "cancel-runtime-fixture",
          expected_solver_budget_version: 2, expected_mesh_recovery_version: 1,
          solver: { warm_start: true }, resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } },
      });
      await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key)
        VALUES(${campaignId}::uuid,${executionId},'Cancellation runtime fixture',${executionId})`);
      await db.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
        VALUES(${planId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
      await db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid WHERE id=${campaignId}::uuid`);
      await db.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
        VALUES(${targetId},${physical.id}::uuid,'{}')`);
      await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage)
        VALUES(${generationId}::uuid,${physical.epoch_id}::uuid,${campaignId}::uuid,${planId}::uuid,${executionId},${targetId},2)`);
      await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
        VALUES(${generationId}::uuid,${targetId},${setup.revisionId}::uuid,
          ${`{${units.map(unit => unit.alpha).join(",")}}`}::double precision[],'{}')`);
      await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        VALUES(${workId}::uuid,${generationId}::uuid,${targetId},2)`);
      await db.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,execution_revision_id,recipe)
        VALUES(${recipeId},${setup.revisionId}::uuid,${setup.revisionId}::uuid,'{}')`);
      await db.insert(simJobs).values({ id: executionId, airfoilId: String(physical.id), bcIds: [setup.bcId],
        simulationPresetRevisionId: setup.revisionId, referenceChordM: 0.987654, campaignId,
        engineJobId: executionId, engineState: "running", status: "running", totalCases: units.length,
        requestPayload: { engineRequest: envelope.request, progressive: envelope.scope } });
      for (const [ordinal, unit] of units.entries()) {
        const token = options.swapAttemptTokens ? units[1 - ordinal].token : unit.token;
        await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
          active_budget_seconds,state,lease_token,lease_owner,lease_until,attempts)
          VALUES(${unit.unitId}::uuid,${workId}::uuid,${unit.alpha},${ordinal},'initial','{}','cancel runtime fixture',
            'cancel-runtime-fixture',${options.unitBudgetSeconds ?? 900},'leased',${token}::uuid,'cancel-runtime-owner',clock_timestamp()+interval '1 hour',1)`);
        await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id,sim_job_id)
          VALUES(${token}::uuid,${unit.unitId}::uuid,'cancel-runtime-owner',clock_timestamp()+interval '1 hour',
            ${recipeId},${executionId}::uuid)`);
      }
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
        VALUES(${solverId}::uuid,${executionId},'Cancellation runtime fixture')`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${physical.id}::uuid,${setup.revisionId}::uuid,${units.length},clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      const report: ProgressiveRemoteReport = {
        version: 1, solverId, promiseId, executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
        status: { job_id: executionId, state: "cancelled", total_cases: units.length, completed_cases: 0,
          solver_budget_progress: { version: 1, job_id: executionId, observed_at: "2026-09-07T07:00:02.000002Z",
            cases: units.map((unit, index) => ({ chord: 0.987654, speed: 19.876543, aoa_deg: unit.alpha,
              limit_seconds: 900, solver_active_seconds: [1.41, 163.125, 0][index]!, solver_running: false })) } },
        result: null,
        stopProof: { version: 1, job_id: executionId, execution_stopped: true, producer_stopped: true,
          namespace_verified: true, remaining: [], observed_at: "2026-09-07T07:00:03Z", error: null,
          fence: "cancel_marker", ownership_basis: "recorded_execution_namespace" },
      };
      const publish = async (value: ProgressiveRemoteReport, connection = db) => {
        await storeProgressiveRemoteReport(connection, { executionId, solverId, promiseId, report: value });
        return applyProgressiveRemoteProgress(connection, executionId);
      };
      const read = async () => [...await db.execute(sql`SELECT unit.aoa_deg,unit.active_seconds AS unit_seconds,
        attempt.active_seconds,attempt.outcome,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until,
        attempt.lease_until AS attempt_lease_until,runtime.active_seconds AS runtime_seconds,
        runtime.observed_at,runtime.solver_running,runtime.observation,runtime.observation_signature
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        LEFT JOIN progressive_cfd_runtime_progress runtime ON runtime.attempt_token=attempt.token
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.ordinal`)];
      await run({ db, envelope, report, publish, read });
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
}

describe("authenticated cancellation runtime ingestion", () => {
  it("charges two final measured angles with fractional seconds once before settlement and replay", async () => {
    await withCancelledRuntime(async ({ db, report, publish, read }) => {
      const before = await read();
      expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      expect(await read()).toMatchObject([
        { active_seconds: 1.41, unit_seconds: 1.41, runtime_seconds: 1.41, outcome: "running" },
        { active_seconds: 163.125, unit_seconds: 163.125, runtime_seconds: 163.125, outcome: "running" },
      ]);
      expect((await read()).map((row) => row.lease_until)).toEqual(before.map((row) => row.lease_until));
      expect(await settleProgressiveRemoteJob(db, report.executionId)).toMatchObject({ kind: "settled" });
      const settled = await read();
      expect(settled).toMatchObject([
        { active_seconds: 1.41, unit_seconds: 1.41, outcome: "failed", state: "gap" },
        { active_seconds: 163.125, unit_seconds: 163.125, outcome: "failed", state: "gap" },
      ]);
      expect(await publish(report)).toMatchObject({ kind: "idle" });
      expect(await settleProgressiveRemoteJob(db, report.executionId)).toMatchObject({ kind: "settled" });
      expect(await read()).toEqual(settled);
      const later = structuredClone(report);
      later.sequence = 2;
      later.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:04Z";
      later.status.solver_budget_progress!.cases[0].solver_active_seconds = 9;
      expect(await publish(later)).toMatchObject({ kind: "applied", stopped: true });
      expect(await read()).toEqual(settled);
      expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${report.executionId}::uuid`)).toHaveLength(0);
      expect(await db.execute(sql`SELECT attempt_token FROM progressive_cfd_evidence WHERE attempt_token IN
        (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${report.executionId}::uuid)`)).toHaveLength(0);
      expect(await db.execute(sql`SELECT sequence FROM progressive_remote_progress_receipts WHERE sim_job_id=${report.executionId}::uuid`)).toHaveLength(2);
    });
  });

  it.each(["first seen", "partly charged", "already charged"])(
    "settles after producer death with a historical running heartbeat (%s)", async (history) => {
      await withCancelledRuntime(async ({ db, report, publish, read }) => {
        const progress = report.status.solver_budget_progress!;
        progress.cases[1].solver_running = true;
        // The last runtime.json sample and the namespace check can share a millisecond.
        report.stopProof!.observed_at = "2026-09-07T07:00:02.000003+00:00";
        if (history !== "first seen") {
          const live = structuredClone(report);
          live.status.state = "running";
          live.stopProof = null;
          if (history === "partly charged") {
            live.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:01Z";
            live.status.solver_budget_progress!.cases[1].solver_active_seconds = 50.125;
          }
          expect(await publish(live)).toMatchObject({ kind: "applied", stopped: false });
          report.sequence = 2;
        }
        const before = await read();
        const signed = structuredClone(report);
        if (history === "partly charged") {
          const { executionId, solverId, promiseId } = report;
          await storeProgressiveRemoteReport(db, { executionId, solverId, promiseId, report });
          expect(await acknowledgeLatestProgressiveRemoteStop(db, executionId)).toBe(true);
        }
        expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
        const after = await read();
        const observation = { job_id: report.executionId, observed_at: progress.observed_at, case: progress.cases[1] };
        expect(after).toMatchObject([
          { unit_seconds: 1.41, active_seconds: 1.41, runtime_seconds: 1.41, solver_running: false },
          { unit_seconds: 163.125, active_seconds: 163.125, runtime_seconds: 163.125, solver_running: true,
            observation, observation_signature: analysisContentHash(observation) },
        ]);
        if (history === "already charged") expect(after).toEqual(before);
        for (const [index, row] of after.entries()) {
          expect(row.lease_until).toEqual(before[index].lease_until);
          expect(row.attempt_lease_until).toEqual(before[index].attempt_lease_until);
        }
        const [stored] = await db.execute(sql`SELECT resolve_progressive_report(to_jsonb(r.*)) AS report,
          r.content_signature,stopped.proof FROM progressive_remote_reports r
          JOIN progressive_cfd_execution_stops stopped USING(sim_job_id)
          WHERE r.sim_job_id=${report.executionId}::uuid AND r.sequence=${report.sequence}`);
        expect(stored).toEqual({ report: signed, content_signature: analysisContentHash(signed), proof: signed.stopProof });
        expect(await publish(report)).toMatchObject({ kind: "idle" });
        if (history === "first seen")
          await expect(publish({ ...report, sequence: 2 })).rejects.toThrow("stopped remote execution cannot resume");
        expect(await read()).toEqual(after);
        expect(await settleProgressiveRemoteJob(db, report.executionId)).toMatchObject({ kind: "settled" });
        expect(await read()).toMatchObject([
          { unit_seconds: 1.41, active_seconds: 1.41, outcome: "failed", state: "gap" },
          { unit_seconds: 163.125, active_seconds: 163.125, outcome: "failed", state: "gap" },
        ]);
      });
    },
  );

  it.each(["earlier stop", "never started"])("rejects a running heartbeat that contradicts a recorded %s", async (kind) => {
    await withCancelledRuntime(async ({ db, report, publish, read }) => {
      report.status.solver_budget_progress!.cases[1].solver_running = true;
      const proof = structuredClone(report.stopProof!);
      if (kind === "never started") proof.ownership_basis = "never_started_cancellation_fence";
      else proof.observed_at = "2026-09-07T07:00:02.000001Z";
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: report.executionId, proof });
      const before = await read();
      await expect(db.transaction((transaction) => publish(report, transaction as unknown as DB))).rejects.toThrow(
        kind === "never started" ? "conflicts with its recorded execution stop" : "contradicts its verified execution-stop proof",
      );
      expect(await read()).toEqual(before);
      expect(await db.execute(sql`SELECT sequence FROM progressive_remote_progress_receipts WHERE sim_job_id=${report.executionId}::uuid`)).toHaveLength(0);
    });
  });

  it.each(["blocked", "settled"])("charges a sibling after the time guard with the first angle already %s", async (state) => {
    await withCancelledRuntime(async ({ db, report, envelope, publish, read }) => {
      const running = structuredClone(report);
      running.status.state = "running";
      running.stopProof = null;
      running.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:01Z";
      running.status.solver_budget_progress!.cases[0].solver_active_seconds = 900;
      running.status.solver_budget_progress!.cases[1].solver_active_seconds = 0;
      expect(await publish(running)).toMatchObject({ kind: "applied" });
      if (state === "settled") {
        // Model the independently settled sibling; the second exact owner remains running.
        await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
          WHERE token=${envelope.scope.units[0].token}::uuid`);
        await db.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${envelope.scope.units[0].unitId}::uuid`);
      }
      const before = (await read())[0];
      report.sequence = 2;
      report.status.solver_budget_progress!.cases[0].solver_active_seconds = 901.41;
      if (state === "blocked") report.status.solver_budget_progress!.cases[1].solver_running = true;
      expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      const after = await read();
      expect(after[1]).toMatchObject({ active_seconds: 163.125, unit_seconds: 163.125, runtime_seconds: 163.125 });
      if (state === "settled") expect(after[0]).toEqual(before);
      else {
        expect(after[0]).toMatchObject({ active_seconds: 901.41, runtime_seconds: 901.41,
          state: "blocked", lease_token: null, lease_owner: null });
        expect(after[0].attempt_lease_until).toEqual(before.attempt_lease_until);
        expect(after[0].unit_seconds).toBeCloseTo(901.41, 10);
      }
      expect(await publish(report)).toMatchObject({ kind: "idle" });
      expect(await read()).toEqual(after);
      expect(await settleProgressiveRemoteJob(db, report.executionId)).toMatchObject({ kind: "settled" });
    });
  });

  it("preserves a zero sibling and permits a legacy report that omits its unstarted angle", async () => {
    await withCancelledRuntime(async ({ report, publish, read }) => {
      report.status.solver_budget_progress!.cases[1].solver_active_seconds = 0;
      await publish(report);
      expect(await read()).toMatchObject([{ active_seconds: 1.41 }, { active_seconds: 0, unit_seconds: 0 }]);
      report.sequence = 2;
      report.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:04Z";
      report.status.solver_budget_progress!.cases.pop();
      report.status.solver_budget_progress!.cases[0].solver_active_seconds = 2.75;
      await publish(report);
      expect(await read()).toMatchObject([{ active_seconds: 2.75 }, { active_seconds: 0, unit_seconds: 0 }]);
    });
  });

  it("waits for physical stop proof before charging the final measured cancellation", async () => {
    await withCancelledRuntime(async ({ report, publish, read }) => {
      report.status.solver_budget_progress!.cases[1].solver_running = true;
      const unproven = { ...report, stopProof: null };
      expect(await publish(unproven)).toMatchObject({ kind: "applied", stopped: false });
      expect(await read()).toMatchObject([{ active_seconds: 0, runtime_seconds: null }, { active_seconds: 0, runtime_seconds: null }]);
      expect(await publish({ ...report, sequence: 2 })).toMatchObject({ kind: "applied", stopped: true });
      expect(await read()).toMatchObject([{ active_seconds: 1.41 }, { active_seconds: 163.125 }]);
    });
  });

  it("charges stopped unowned blocked cases without restoring their expired leases", async () => {
    await withCancelledRuntime(async ({ db, envelope, report, publish, read }) => {
      await db.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_owner=NULL,lease_until=NULL
        WHERE id IN (${envelope.scope.units[0].unitId}::uuid,${envelope.scope.units[1].unitId}::uuid)`);
      await publish(report);
      expect(await read()).toMatchObject([
        { active_seconds: 1.41, state: "blocked", lease_token: null, lease_owner: null, lease_until: null },
        { active_seconds: 163.125, state: "blocked", lease_token: null, lease_owner: null, lease_until: null },
      ]);
      report.sequence = 2;
      report.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:04Z";
      report.status.solver_budget_progress!.cases[1].solver_active_seconds = 164.5;
      await publish(report);
      expect(await read()).toMatchObject([{ active_seconds: 1.41 }, { active_seconds: 164.5, lease_until: null }]);
    });
  });

  it.each(["zero", "missing", "legacy-proof", "never-started"])("retains %s cancellation handling without inferring work", async (kind) => {
    await withCancelledRuntime(async ({ report, publish, read }) => {
      if (kind === "missing") report.status.solver_budget_progress = null;
      else if (kind === "legacy-proof") delete report.stopProof!.ownership_basis;
      else for (const item of report.status.solver_budget_progress!.cases) item.solver_active_seconds = 0;
      if (kind === "never-started") {
        report.stopProof!.ownership_basis = "never_started_cancellation_fence";
        report.status.total_cases = 0;
      }
      expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      expect(await read()).toMatchObject([{ active_seconds: 0, runtime_seconds: null }, { active_seconds: 0, runtime_seconds: null }]);
      if (kind === "never-started") for (const row of await read()) expect(row.outcome).toBe("cancelled");
    });
  });

  it.each([
    ["running-at-stop", "contradicts its verified execution-stop proof"],
    ["running-after-stop", "contradicts its verified execution-stop proof"],
    ["running-unzoned-stop", "contradicts its verified execution-stop proof"],
    ["running-unzoned-sample", "contradicts its verified execution-stop proof"],
    ["running-legacy-proof", "contradicts its verified execution-stop proof"],
    ["running-never-started", "contradicts its verified execution-stop proof"],
    ["running-swapped-tokens", "conflicts with its assigned case and attempt"],
    ["never-started-work", "contradicts its verified execution-stop proof"],
    ["job", "malformed live solver accounting"],
    ["execution", "different or nonterminal execution"],
    ["unverified-proof", "exact verified execution-stop proof"],
    ["angle", "changes an owned physical case or measured budget"],
    ["allocation", "changes an owned physical case or measured budget"],
    ["owner", "no exact current case owner"],
    ["signature", "exact assigned execution and sequence"],
  ])(
    "refuses %s cancellation accounting without changing time or stop ownership", async (kind, message) => {
      await withCancelledRuntime(async ({ db, envelope, report, publish, read }) => {
        const before = await read();
        await expect(db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          if (kind.startsWith("running-")) {
            const progress = report.status.solver_budget_progress!;
            const stop = report.stopProof!;
            progress.cases[1].solver_running = true;
            if (kind === "running-at-stop") stop.observed_at = "2026-09-07T08:00:02.000002+01:00";
            if (kind === "running-after-stop") stop.observed_at = "2026-09-07T07:00:02.000001Z";
            if (kind === "running-unzoned-stop") stop.observed_at = "2026-09-07T07:00:03";
            if (kind === "running-unzoned-sample") progress.observed_at = "2026-09-07T07:00:02";
            if (kind === "running-legacy-proof") delete stop.ownership_basis;
            if (kind === "running-never-started") {
              stop.ownership_basis = "never_started_cancellation_fence";
              report.status.total_cases = 0;
              for (const item of progress.cases) item.solver_active_seconds = 0;
            }
          }
          if (kind === "never-started-work") report.stopProof!.ownership_basis = "never_started_cancellation_fence";
          if (kind === "job") report.status.solver_budget_progress!.job_id = randomUUID();
          if (kind === "execution") report.stopProof!.job_id = randomUUID();
          if (kind === "unverified-proof") report.stopProof!.namespace_verified = false;
          if (kind === "angle") report.status.solver_budget_progress!.cases[1].aoa_deg = 0.00001;
          if (kind === "allocation") report.status.solver_budget_progress!.cases[1].limit_seconds = 901;
          if (kind === "signature") report.assignmentSignature = "0".repeat(64);
          if (kind === "owner") await connection.execute(sql`UPDATE progressive_cfd_units SET lease_owner='another-owner'
            WHERE id=${envelope.scope.units[1].unitId}::uuid`);
          await publish(report, connection);
        })).rejects.toThrow(message);
        expect(await read()).toEqual(before);
        expect(await db.execute(sql`SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id=${report.executionId}::uuid`)).toHaveLength(0);
        expect(await db.execute(sql`SELECT sequence FROM progressive_remote_progress_receipts WHERE sim_job_id=${report.executionId}::uuid`)).toHaveLength(0);
      }, { swapAttemptTokens: kind === "running-swapped-tokens" });
    },
  );

  it("ignores a superseded sibling with new work while charging the still-owned angle", async () => {
    await withCancelledRuntime(async ({ db, envelope, report, publish, read }) => {
      const old = envelope.scope.units[0], successor = randomUUID();
      await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='expired',finished_at=clock_timestamp()
        WHERE token=${old.token}::uuid`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id,active_seconds,started_at)
        VALUES(${successor}::uuid,${old.unitId}::uuid,'successor',clock_timestamp()+interval '1 hour',
          ${envelope.scope.recipeId},20,clock_timestamp()+interval '1 second')`);
      await db.execute(sql`UPDATE progressive_cfd_units SET lease_token=${successor}::uuid,lease_owner='successor',
        active_seconds=20,attempts=2 WHERE id=${old.unitId}::uuid`);
      const before = (await read())[0];
      expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      const after = await read();
      expect(after[0]).toEqual(before);
      expect(after[1]).toMatchObject({ active_seconds: 163.125, unit_seconds: 163.125, runtime_seconds: 163.125 });
      const [next] = await db.execute(sql`SELECT active_seconds,outcome FROM progressive_cfd_attempts WHERE token=${successor}::uuid`);
      expect(next).toEqual({ active_seconds: 20, outcome: "running" });
    });
  });

  it.each(["plan", "generation", "expired"])("does not charge a terminal report after its %s scope closes", async (kind) => {
    await withCancelledRuntime(async ({ db, envelope, report, publish, read }) => {
      if (kind === "plan") {
        const [plan] = await db.execute(sql`INSERT INTO sim_campaign_plan_revisions(campaign_id,revision_number,kind,plan,summary)
          SELECT campaign_id,2,'edit','{}','{}' FROM progressive_generations WHERE id=${envelope.scope.generationId}::uuid RETURNING id,campaign_id`);
        await db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${plan.id}::uuid WHERE id=${plan.campaign_id}::uuid`);
      } else if (kind === "generation") {
        await db.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${envelope.scope.generationId}::uuid`);
      } else {
        await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='expired',finished_at=clock_timestamp()
          WHERE sim_job_id=${report.executionId}::uuid`);
        await db.execute(sql`UPDATE progressive_cfd_units SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL
          WHERE id IN (${envelope.scope.units[0].unitId}::uuid,${envelope.scope.units[1].unitId}::uuid)`);
      }
      const before = await read();
      expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      expect(await read()).toEqual(before);
    });
  });

  it.each(["stale", "same-time", "regressed"])("preserves monotone time for a %s final observation", async (kind) => {
    await withCancelledRuntime(async ({ db, report, publish, read }) => {
      const running = structuredClone(report);
      running.status.state = "running";
      running.stopProof = null;
      running.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:02.000002Z";
      running.status.solver_budget_progress!.cases[0].solver_active_seconds = 3;
      running.status.solver_budget_progress!.cases[1].solver_active_seconds = 5;
      await publish(running);
      const before = await read();
      report.sequence = 2;
      report.status.solver_budget_progress!.observed_at = kind === "stale" ? "2026-09-07T07:00:01Z"
        : kind === "regressed" ? "2026-09-07T07:00:03Z" : running.status.solver_budget_progress!.observed_at;
      if (kind === "stale") {
        expect(await publish(report)).toMatchObject({ kind: "applied", stopped: true });
      } else {
        await expect(db.transaction((transaction) => publish(report, transaction as unknown as DB))).rejects.toThrow(
          kind === "regressed" ? "time regressed" : "replay changed its observation",
        );
      }
      expect(await read()).toEqual(before);
    });
  });
});

type CancellationFixture = Parameters<Parameters<typeof withCancelledRuntime>[0]>[0];

/** Model the historical bug without replaying today's repaired ingestion:
 * a signed final report and its applied/stop receipts exist, but only the last
 * running heartbeat was charged. Everything stays in the rolled-back fixture. */
async function withHistoricalCancelledRuntime(
  run: (fixture: CancellationFixture & { chosen: CancelledRuntimeChargeSelection }) => Promise<void>,
  options: { billed?: number; measured?: number; unitBudgetSeconds?: number;
    change?: (report: ProgressiveRemoteReport) => void; corrupt?: boolean; pending?: boolean } = {},
) {
  await withCancelledRuntime(async fixture => {
    const { db,envelope,report,publish } = fixture;
    const live = structuredClone(report);
    live.status.state = "running";
    live.stopProof = null;
    live.status.solver_budget_progress!.observed_at = "2026-09-07T07:00:01.000001Z";
    live.status.solver_budget_progress!.cases[0].solver_active_seconds = 900;
    live.status.solver_budget_progress!.cases[1].solver_active_seconds = options.billed ?? 0;
    await publish(live);
    report.sequence = 2;
    report.status.solver_budget_progress!.cases[0].solver_active_seconds = 900;
    report.status.solver_budget_progress!.cases[1].solver_active_seconds = options.measured ?? 62.106587735936046;
    report.status.solver_budget_progress!.cases[1].solver_running = true;
    const originalStop = structuredClone(report.stopProof!);
    options.change?.(report);
    if (options.corrupt) {
      // Deliberately corrupt signed fixture bytes; bypass only publication's
      // validation so recovery must independently reject them.
      await db.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${report.executionId}::uuid,${report.sequence},${analysisContentHash(report)},${JSON.stringify(report)}::jsonb)`);
      await acknowledgeProgressiveCfdExecutionStop(db,{ simJobId:report.executionId,proof:originalStop });
    } else {
      await storeProgressiveRemoteReport(db,{ executionId:report.executionId,solverId:report.solverId,promiseId:report.promiseId,report });
      expect(await acknowledgeLatestProgressiveRemoteStop(db,report.executionId)).toBe(true);
    }
    await db.execute(sql`INSERT INTO progressive_remote_progress_receipts(sim_job_id,sequence,content_signature)
      VALUES(${report.executionId}::uuid,${report.sequence},${analysisContentHash(report)})`);
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp(),
      error=CASE WHEN active_seconds>=900 THEN 'active compute budget exhausted' ELSE 'terminal execution has no measured case evidence' END
      WHERE sim_job_id=${report.executionId}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL,
      error=CASE WHEN active_seconds>=900 THEN 'active compute budget exhausted' ELSE 'terminal execution has no measured case evidence' END
      WHERE work_id=(SELECT work_id FROM progressive_cfd_units WHERE id=${envelope.scope.units[1].unitId}::uuid)`);
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='cancelled',completed_cases=${report.status.completed_cases},"ingestedAt"=clock_timestamp(),
      "finishedAt"=clock_timestamp() WHERE id=${report.executionId}::uuid`);
    await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${report.promiseId}::uuid`);
    if (options.pending) {
      await db.execute(sql`UPDATE progressive_cfd_units SET state='pending',error='diagnosed infrastructure failure; bounded retry admitted'
        WHERE id=${envelope.scope.units[1].unitId}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_attempts SET error='diagnosed infrastructure failure; bounded retry admitted'
        WHERE token=${envelope.scope.units[1].token}::uuid`);
      await db.execute(sql`UPDATE progressive_work SET state='pending',error='retained retry metadata'
        WHERE id=(SELECT work_id FROM progressive_cfd_units WHERE id=${envelope.scope.units[1].unitId}::uuid)`);
    }
    const [job] = await db.execute(sql`SELECT campaign_id FROM sim_jobs WHERE id=${report.executionId}::uuid`);
    await run({ ...fixture,chosen:{ campaignId:String(job.campaign_id),unitId:envelope.scope.units[1].unitId,
      attemptToken:envelope.scope.units[1].token,executionId:report.executionId,operator:"historical-accounting-regression",
      reason:"Restore only authenticated missing cancellation seconds" } });
  },{ angles:[0,-4,8],unitBudgetSeconds:options.unitBudgetSeconds });
}

async function cancelledHistory(db: DB, id: string) {
  const [row] = await db.execute(sql`SELECT jsonb_build_object(
    'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.token) FROM progressive_cfd_attempts a WHERE a.sim_job_id=${id}::uuid),
    'units',(SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM progressive_cfd_units u WHERE u.id IN
      (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${id}::uuid)),
    'work',(SELECT jsonb_agg(to_jsonb(w) ORDER BY w.id) FROM progressive_work w WHERE w.id IN
      (SELECT u.work_id FROM progressive_cfd_units u JOIN progressive_cfd_attempts a ON a.unit_id=u.id WHERE a.sim_job_id=${id}::uuid)),
    'plans',(SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id) FROM progressive_cfd_recovery_plans p WHERE p.unit_id IN
      (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${id}::uuid)),
    'claims',(SELECT jsonb_agg(to_jsonb(c) ORDER BY c.attempt_token) FROM progressive_cfd_recovery_claims c WHERE c.attempt_token IN
      (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${id}::uuid)),
    'runtime',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.attempt_token) FROM progressive_cfd_runtime_progress r WHERE r.attempt_token IN
      (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${id}::uuid)),
    'reports',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_remote_reports r WHERE r.sim_job_id=${id}::uuid),
    'applied',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_remote_progress_receipts r WHERE r.sim_job_id=${id}::uuid),
    'stops',(SELECT to_jsonb(s) FROM progressive_cfd_execution_stops s WHERE s.sim_job_id=${id}::uuid),
    'job',(SELECT to_jsonb(j) FROM sim_jobs j WHERE j.id=${id}::uuid),
    'dispatch',(SELECT to_jsonb(d) FROM progressive_remote_dispatches d WHERE d.sim_job_id=${id}::uuid),
    'promise',(SELECT to_jsonb(p) FROM sync_sweep_promises p WHERE p.id=(SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${id}::uuid)),
    'raw',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_attempts r WHERE r.sim_job_id=${id}::uuid),
    'results',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=${id}::uuid),
    'classifications',(SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c WHERE c.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${id}::uuid)),
    'forces',(SELECT jsonb_agg(to_jsonb(f) ORDER BY f.id) FROM force_history f WHERE f.result_id IN
      (SELECT id FROM results WHERE sim_job_id=${id}::uuid)),
    'evidence',(SELECT jsonb_agg(to_jsonb(e) ORDER BY e.attempt_token) FROM progressive_cfd_evidence e WHERE e.attempt_token IN
      (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=${id}::uuid)),
    'artifacts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE a.sim_job_id=${id}::uuid)
  ) AS value`);
  return row.value as Record<string, any>;
}

/** Same supported compaction as the archive service. Substitute only the
 * registered object reader; its exact member-byte/signature checks remain real. */
async function archiveCancelledReport(db: DB, report: ProgressiveRemoteReport) {
  const [row] = await db.execute(sql`SELECT resolve_progressive_report(to_jsonb(r))::text AS text
    FROM progressive_remote_reports r WHERE r.sim_job_id=${report.executionId}::uuid AND r.sequence=${report.sequence}`);
  const text = String(row.text),bundleId = randomUUID();
  const sha = createHash("sha256").update(text).digest("hex");
  await db.execute(sql`INSERT INTO progressive_report_archive_bundles
    (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
      member_count,first_sequence,last_sequence,verified_at)
    VALUES(${bundleId}::uuid,'remote',${report.executionId}::uuid,'cancel-charge-test',${`reports/${bundleId}.gz`},
      '7',${"b".repeat(64)},23,'AAAAAA==',1,${report.sequence},${report.sequence},clock_timestamp())`);
  await db.execute(sql`INSERT INTO progressive_report_archive_members
    (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
    VALUES(${bundleId}::uuid,'remote',${report.executionId}::uuid,${report.sequence},'report',${analysisContentHash(report)},${sha},${Buffer.byteLength(text)})`);
  await db.execute(sql`UPDATE progressive_remote_reports SET report=progressive_report_compact_header(report),
    archive_bundle_id=${bundleId}::uuid,archived_at=clock_timestamp(),result_payload_hash=NULL
    WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
  return { text,bundleId,sha };
}

async function retainCancellationEvidence(db: DB,envelope: ProgressiveRemoteExecutionEnvelope,alpha: number) {
  const resultId = randomUUID(),attemptId = randomUUID();
  const payload = { solver_active_seconds:900,force_history:{ t:[0,1,2],cl:[0.2,0.3,0.4],cd:[0.02,0.03,0.04] },
    solver_budget:{ version:1,scope:"physical_case_v1",limit_seconds:900,exhausted:true } };
  await db.execute(sql`INSERT INTO results(id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source,sim_job_id,engine_job_id)
    SELECT ${resultId}::uuid,airfoil_id,(bc_ids->>0)::uuid,simulation_preset_revision_id,${alpha},'done','solved',id,id::text
    FROM sim_jobs WHERE id=${envelope.scope.executionId}::uuid`);
  await db.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
      sim_job_id,engine_job_id,engine_case_slug,status,source,regime,valid_for_polar,converged,cl,cd,evidence_payload)
    SELECT ${attemptId}::uuid,id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,sim_job_id,engine_job_id,'retained-case',
      'done','solved','rans',false,false,0.4,0.04,${JSON.stringify(payload)}::jsonb FROM results WHERE id=${resultId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds,budget_guard_exhausted)
    VALUES(${envelope.scope.units.find(u => u.alpha === alpha)!.token}::uuid,${attemptId}::uuid,${analysisContentHash(payload)},900,true)`);
  await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
    SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,'cancel-charge-fixture','rejected',ARRAY['budget guard exhausted']
    FROM result_attempts WHERE id=${attemptId}::uuid`);
  await db.execute(sql`INSERT INTO force_history(result_id,t,cl,cd) VALUES(${resultId}::uuid,'[0,1,2]','[0.2,0.3,0.4]','[0.02,0.03,0.04]')`);
  const blob = Buffer.from('retained raw solver fixture bytes');
  await db.execute(sql`INSERT INTO solver_evidence_artifacts(result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,
      aoa_deg,kind,storage_key,mime_type,sha256,byte_size)
    SELECT result_id,id,airfoil_id,sim_job_id,engine_job_id,aoa_deg,'openfoam_bundle',${`fixture/${attemptId}.tar.gz`},'application/gzip',
      ${createHash("sha256").update(blob).digest("hex")},${blob.length} FROM result_attempts WHERE id=${attemptId}::uuid`);
  return { resultId,attemptId };
}

/** An imported winner has no local job or progressive evidence/attempt entry. */
async function retainIndependentCanonical(fixture: CancellationFixture & { chosen: CancelledRuntimeChargeSelection },
  options: { revisionId?: string; accepted?: boolean; alpha?: number } = {}) {
  const { db,chosen } = fixture;
  const resultId = randomUUID(),attemptId = randomUUID(),accepted = options.accepted !== false;
  await db.execute(sql`INSERT INTO results(id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source)
    SELECT ${resultId}::uuid,j.airfoil_id,(j.bc_ids->>0)::uuid,
      ${options.revisionId ? sql`${options.revisionId}::uuid` : sql`j.simulation_preset_revision_id`},
      ${options.alpha ?? -4},'done','solved' FROM sim_jobs j WHERE j.id=${chosen.executionId}::uuid`);
  await db.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
    engine_job_id,status,source,regime,valid_for_polar,converged,cl,cd,"createdAt","solvedAt")
    SELECT ${attemptId}::uuid,id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
      ${`sync:cancel-charge:${attemptId}`},'done','solved','rans',${accepted},${accepted},0.4,0.04,
      clock_timestamp()-interval '10 days',clock_timestamp()-interval '10 days' FROM results WHERE id=${resultId}::uuid`);
  await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
    aoa_deg,regime,classifier_version,state,reasons) SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,
    'cancel-charge-fixture',${accepted ? "accepted" : "rejected"},ARRAY['independent canonical fixture']
    FROM result_attempts WHERE id=${attemptId}::uuid`);
  await db.execute(sql`UPDATE results SET current_result_attempt_id=${attemptId}::uuid WHERE id=${resultId}::uuid`);
  return { resultId,attemptId };
}

/** Distinct immutable revisions can share one method without owning results.
 * Registry, scheduling and output identities are deliberately not method keys. */
async function retainCanonicalRevisions(fixture: CancellationFixture & { chosen: CancelledRuntimeChargeSelection },
  count: number, differentMesh = false) {
  const { db,chosen } = fixture;
  const [source] = await db.execute(sql`SELECT r.snapshot FROM simulation_preset_revisions r
    JOIN sim_jobs j ON j.simulation_preset_revision_id=r.id WHERE j.id=${chosen.executionId}::uuid`);
  const snapshot = structuredClone(source.snapshot) as SimulationSetupSnapshot;
  if (differentMesh) snapshot.mesh = { ...snapshot.mesh,nSurface:999 };
  const hash = methodCompatibilityHashForSnapshot(snapshot),prefix = randomUUID();
  if (differentMesh) expect(hash).not.toBe(methodCompatibilityHashForSnapshot(source.snapshot as SimulationSetupSnapshot));
  // Populate each composite once before expanding its columns; direct .*
  // expansion repeats the JSON conversion for every column and generated row.
  const revisions = await db.execute<{ id: string }>(sql`WITH source AS MATERIALIZED (
      SELECT r.preset_id,to_jsonb(r) AS value FROM simulation_preset_revisions r JOIN sim_jobs j ON j.simulation_preset_revision_id=r.id
      WHERE j.id=${chosen.executionId}::uuid
    ), latest AS (SELECT max(revision_number) AS number FROM simulation_preset_revisions
      WHERE preset_id=(SELECT preset_id FROM source)), copies AS MATERIALIZED (
      SELECT jsonb_populate_record(NULL::simulation_preset_revisions,source.value||jsonb_build_object(
        'id',gen_random_uuid(),'revision_number',latest.number+ordinal.n,'signature_hash',${prefix}::text||ordinal.n,
        'method_compatibility_hash_version',${METHOD_COMPATIBILITY_HASH_VERSION}::int,'method_compatibility_hash',${hash}::text,
        'is_canonical_method',false,'is_canonical_physics',false,
        'snapshot',${JSON.stringify(snapshot)}::jsonb||jsonb_build_object('output',jsonb_build_object('name',${prefix}::text||ordinal.n)))) AS revision
      FROM source CROSS JOIN latest CROSS JOIN generate_series(1,${count}::int) ordinal(n)
    )
    INSERT INTO simulation_preset_revisions
    SELECT (revision).* FROM copies RETURNING id`);
  expect(revisions).toHaveLength(count);
  return revisions.map(r => r.id);
}

/** Use committed copies of only this fixture's rows for actual independent
 * transactions. The ordinary cases above retain all migrated public guards;
 * this schema carries the real charge constraints, indexes and trigger too. */
async function raceCancelledCharge(fixture: CancellationFixture & { chosen: CancelledRuntimeChargeSelection },
  admission: boolean | "publication" | "import" | "compatible publication" | "pointerless promotion" = false) {
  const { db,chosen,envelope } = fixture;
  const schema = `cancel_charge_${randomUUID().replaceAll("-","")}`;
  const racing = createClient({ max:3,connection:{ search_path:`${schema},pg_catalog,public` } });
  const table = (name: string) => sql`${sql.identifier(schema)}.${sql.identifier(name)}`;
  const jobId = envelope.scope.executionId;
  const tables: [string,SQL | null][] = [
    ["calculation_epochs",sql`id=${envelope.scope.epochId}::uuid`],
    ["sim_campaigns",sql`id=${chosen.campaignId}::uuid`],
    ["progressive_generations",sql`id=${envelope.scope.generationId}::uuid`],
    ["polar_analysis_targets",sql`id=${envelope.scope.targetId}`],
    ["progressive_generation_targets",sql`generation_id=${envelope.scope.generationId}::uuid`],
    ["progressive_work",sql`generation_id=${envelope.scope.generationId}::uuid`],
    ["progressive_cfd_units",sql`id IN (${sql.join(envelope.scope.units.map(u => sql`${u.unitId}::uuid`),sql`,`)})`],
    ["progressive_cfd_attempts",sql`sim_job_id=${jobId}::uuid`],
    ["sim_jobs",sql`id=${jobId}::uuid`],
    ["progressive_cfd_execution_stops",sql`sim_job_id=${jobId}::uuid`],
    ["progressive_remote_dispatches",sql`sim_job_id=${jobId}::uuid`],
    ["sync_sweep_promises",sql`id=${envelope.promiseId}::uuid`],
    ["registered_remote_solvers",sql`id=${envelope.solverId}::uuid`],
    ["progressive_cfd_execution_recipes",sql`id=${envelope.scope.recipeId}`],
    ["simulation_preset_revisions",sql`id IN (SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${jobId}::uuid)`],
    ["progressive_remote_reports",sql`sim_job_id=${jobId}::uuid`],
    ["progressive_remote_progress_receipts",sql`sim_job_id=${jobId}::uuid`],
    ["progressive_cfd_runtime_progress",sql`attempt_token IN (${sql.join(envelope.scope.tokens.map(t => sql`${t}::uuid`),sql`,`)})`],
    ...["progressive_cfd_budget_extensions","progressive_cfd_recovery_plans","progressive_cfd_recovery_claims",
      "progressive_cancelled_runtime_charges","progressive_unused_material_claims","progressive_cfd_evidence","result_attempts",
      "results","result_classifications","result_interpretations","solver_evidence_artifacts","sync_sweep_promise_points","sync_remote_promise_cancellations",
      "progressive_report_archive_bundles","progressive_report_archive_members"].map(name => [name,null] as [string,null]),
  ];
  try {
    await racing.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
    for (const [name,where] of tables) {
      await racing.db.execute(sql`CREATE TABLE ${table(name)} (LIKE public.${sql.identifier(name)} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)`);
      if (where) {
        const rows = await db.execute(sql`SELECT to_jsonb(f) AS value FROM ${sql.identifier(name)} f WHERE ${where}`);
        await racing.db.execute(sql`INSERT INTO ${table(name)} SELECT * FROM jsonb_populate_recordset(NULL::${table(name)},${JSON.stringify(rows.map(r => r.value))}::jsonb)`);
      }
    }
    const [guard] = await db.execute(sql`SELECT pg_get_functiondef('public.guard_progressive_cancelled_runtime_charge()'::regprocedure) AS definition`);
    const definition = String(guard.definition).replaceAll("public.guard_progressive_cancelled_runtime_charge",`${schema}.guard_progressive_cancelled_runtime_charge`)
      .replace(/SET search_path TO [^\n]*/,`SET search_path TO 'pg_catalog', '${schema}'`);
    await racing.db.execute(sql.raw(definition));
    await racing.db.execute(sql`CREATE TRIGGER progressive_cancelled_runtime_charge_guard BEFORE INSERT OR UPDATE OR DELETE
      ON ${table("progressive_cancelled_runtime_charges")} FOR EACH ROW EXECUTE FUNCTION ${sql.identifier(schema)}.guard_progressive_cancelled_runtime_charge()`);
    const pointerless = admission === "pointerless promotion"
      ? await retainIndependentCanonical({ ...fixture,db:racing.db },{
        revisionId:(await retainCanonicalRevisions({ ...fixture,db:racing.db },1))[0],accepted:false,
      }) : null;
    if (pointerless) await racing.db.execute(sql`UPDATE results SET current_result_attempt_id=NULL,status='failed'
      WHERE id=${pointerless.resultId}::uuid`);
    const { manifest } = await recoverProgressiveCancelledRuntimeCharge(racing.db,chosen);
    if (pointerless) {
      let held!: () => void,release!: () => void;
      const acquired = new Promise<void>(resolve => { held = resolve; });
      const resume = new Promise<void>(resolve => { release = resolve; });
      const writer = racing.db.transaction(async raw => {
        const tx = raw as unknown as DB;
        // Archive selection locks an existing pointerless failed cell directly.
        // It need not take the compatibility/revision publication mutexes.
        await tx.execute(sql`SELECT id FROM results WHERE id=${pointerless.resultId}::uuid FOR UPDATE`);
        held();await resume;
      });
      try {
        await Promise.race([acquired,writer.then(() => { throw new Error("row owner ended before acquiring its lock"); })]);
        await expect(recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest })).rejects.toThrow(/lock/);
        expect(await racing.db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges`)).toHaveLength(0);
        expect((await racing.db.transaction(tx => tx.execute(sql`SELECT pg_try_advisory_xact_lock(
          hashtextextended('progressive-cfd-admission',0)) AS acquired`)))[0]).toEqual({ acquired:true });
      } finally { release();await writer; }
      expect((await recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest })).outcome).toBe("recorded");
      return;
    }
    if (admission === "publication" || admission === "import" || admission === "compatible publication") {
      const [job] = await racing.db.execute(sql`SELECT airfoil_id,simulation_preset_revision_id FROM sim_jobs WHERE id=${jobId}::uuid`);
      // Start the real publication entry on a revision with no evidence, after
      // preview. Its aggregate lock must protect even an unseen compatible cell.
      const revisionId = admission === "compatible publication"
        ? (await retainCanonicalRevisions({ ...fixture,db:racing.db },1))[0] : String(job.simulation_preset_revision_id);
      const hash = await resolveRevisionMethodCompatibilityHash(racing.db,String(job.simulation_preset_revision_id));
      const key = admission === "publication"
        ? `polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${job.airfoil_id}:${hash}`
        : `sync-polar-cell:${job.airfoil_id}:${job.simulation_preset_revision_id}:-4`;
      let held!: () => void,release!: () => void;
      const acquired = new Promise<void>(resolve => { held = resolve; });
      const resume = new Promise<void>(resolve => { release = resolve; });
      const stopPublisher = new Error("stop real publisher after its ordered lock boundary");
      const writer = admission === "compatible publication"
        ? refreshPolarCacheForRevision(racing.db,String(job.airfoil_id),revisionId,{
          beforeEvidenceLoad:async () => { held();await resume;throw stopPublisher; },
        }).then(() => { throw new Error("Expected bounded publisher fixture to roll back"); },error => { expect(error).toBe(stopPublisher); })
        : racing.db.transaction(async raw => {
        const tx = raw as unknown as DB;
        await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended(${key},0))`);
        held();
        await resume;
        await retainIndependentCanonical({ ...fixture,db:tx });
      });
      try {
        await Promise.race([acquired,writer.then(() => { throw new Error("publisher ended before acquiring its lock"); })]);
        await expect(recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest }))
          .rejects.toThrow("canonical publication or import is busy");
        expect(await racing.db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges`)).toHaveLength(0);
        expect(await racing.db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token=${chosen.attemptToken}::uuid`))
          .toEqual([{ active_seconds:12.15 }]);
        expect((await racing.db.transaction(tx => tx.execute(sql`SELECT pg_try_advisory_xact_lock(
          hashtextextended('progressive-cfd-admission',0)) AS acquired`)))[0]).toEqual({ acquired:true });
      } finally { release();await writer; }
      if (admission === "compatible publication")
        await retainIndependentCanonical({ ...fixture,db:racing.db },{ revisionId });
      await expect(recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest }))
        .rejects.toThrow("accepted canonical result");
      return;
    }
    if (admission === true) {
      let held!: () => void,release!: () => void;
      const acquired = new Promise<void>(resolve => { held = resolve; });
      const resume = new Promise<void>(resolve => { release = resolve; });
      const token = randomUUID();
      // These are the same admission and unit locks taken by claimProgressiveCfdUnit.
      const writer = racing.db.transaction(async raw => {
        const tx = raw as unknown as DB;
        await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0))`);
        await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE id=${chosen.unitId}::uuid FOR UPDATE`);
        held();
        await resume;
        await tx.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${token}::uuid,
          lease_owner='racing-admission',lease_until=clock_timestamp()+interval '120 seconds',attempts=attempts+1
          WHERE id=${chosen.unitId}::uuid AND state='pending' AND lease_token IS NULL`);
        await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id)
          SELECT ${token}::uuid,id,'racing-admission',lease_until,${envelope.scope.recipeId}
          FROM progressive_cfd_units WHERE id=${chosen.unitId}::uuid AND lease_token=${token}::uuid`);
      });
      try {
        await Promise.race([acquired,writer.then(() => { throw new Error("admission ended before its lock was observed"); })]);
        await expect(recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest })).rejects.toThrow("admission is busy");
        expect(await racing.db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges`)).toHaveLength(0);
      } finally { release();await writer; }
      await expect(recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest })).rejects.toThrow();
      expect(await racing.db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token=${chosen.attemptToken}::uuid`))
        .toEqual([{ active_seconds:12.15 }]);
      expect(await racing.db.execute(sql`SELECT state,active_seconds,lease_token FROM progressive_cfd_units WHERE id=${chosen.unitId}::uuid`))
        .toEqual([{ state:"leased",active_seconds:12.15,lease_token:token }]);
      return;
    }
    const outcomes = await Promise.allSettled([1,2].map(() => recoverProgressiveCancelledRuntimeCharge(racing.db,chosen,{ apply:true,manifest })));
    expect(outcomes.filter(o => o.status === "fulfilled")).toHaveLength(1);
    expect(outcomes.filter(o => o.status === "rejected")).toHaveLength(1);
    expect(await racing.db.execute(sql`SELECT attempt_seconds_before,target_seconds,unit_seconds_after FROM progressive_cancelled_runtime_charges`))
      .toEqual([{ attempt_seconds_before:12.15,target_seconds:107.31075044162571,unit_seconds_after:12.15+(107.31075044162571-12.15) }]);
    expect(await racing.db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token=${chosen.attemptToken}::uuid`))
      .toEqual([{ active_seconds:107.31075044162571 }]);
  } finally {
    await racing.db.execute(sql`DROP SCHEMA IF EXISTS ${sql.identifier(schema)} CASCADE`);
    await racing.sql.end();
  }
}

describe("historical receipted cancellation accounting correction",() => {
  it.each([false,true])("bounds cell evidence despite 1010 empty compatible revisions and 1001 unrelated winners (winner=%s)",async winner => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const compatible = await retainCanonicalRevisions(fixture,1010);
      const unrelated = await retainCanonicalRevisions(fixture,1001,true);
      const unrelatedIds = `{${unrelated.join(",")}}`;
      await db.execute(sql`INSERT INTO results(airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source)
        SELECT j.airfoil_id,(j.bc_ids->>0)::uuid,r.id,-4,'done','solved' FROM simulation_preset_revisions r
        CROSS JOIN sim_jobs j WHERE j.id=${chosen.executionId}::uuid AND r.id=ANY(${unrelatedIds}::uuid[])`);
      await db.execute(sql`INSERT INTO result_attempts(result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
        engine_job_id,status,source,regime,valid_for_polar,converged,cl,cd)
        SELECT id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,${`unrelated-${chosen.executionId}`},
          'done','solved','rans',true,true,0.4,0.04 FROM results WHERE simulation_preset_revision_id=ANY(${unrelatedIds}::uuid[])`);
      await db.execute(sql`UPDATE results r SET current_result_attempt_id=a.id FROM result_attempts a
        WHERE a.result_id=r.id AND r.simulation_preset_revision_id=ANY(${unrelatedIds}::uuid[])`);
      const stored = await db.execute(sql`SELECT to_jsonb(r) AS value FROM results r
        WHERE simulation_preset_revision_id=ANY(${unrelatedIds}::uuid[]) ORDER BY id`);
      expect(stored).toHaveLength(1001);
      const before = await cancelledHistory(db,chosen.executionId);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      // A late winner at a different compatible revision must still refuse
      // apply; no truncation of the empty revision population may hide it.
      if (winner) {
        await retainIndependentCanonical(fixture,{ revisionId:compatible.at(-1)! });
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest }))
          .rejects.toThrow("accepted canonical result");
        expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges
          WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
      } else {
        const recorded = await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
        expect(recorded.outcome).toBe("recorded");
        expect(await db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token=${chosen.attemptToken}::uuid`))
          .toEqual([{ active_seconds:manifest.counters.attemptAfter }]);
      }
      expect(await db.execute(sql`SELECT to_jsonb(r) AS value FROM results r
        WHERE simulation_preset_revision_id=ANY(${unrelatedIds}::uuid[]) ORDER BY id`)).toEqual(stored);
    });
  },30_000);

  it.each(["exact","classification","same values","different mesh","rejected","other angle"])(
    "checks an older ledger-independent canonical winner (%s)",async kind => {
      await withHistoricalCancelledRuntime(async fixture => {
        const { db,chosen } = fixture;
        let revisionId: string | undefined;
        if (kind === "same values" || kind === "different mesh") {
          const meshPatch: Partial<SimulationSetupSnapshot["mesh"]> = kind === "different mesh"
            ? { nSurface:999 } : { id:randomUUID(),name:"same mesh values" };
          const [revision] = await db.execute(sql`INSERT INTO simulation_preset_revisions
            SELECT (jsonb_populate_record(NULL::simulation_preset_revisions,to_jsonb(r)||jsonb_build_object(
              'id',gen_random_uuid(),'revision_number',3,'signature_hash',${randomUUID()}::text,
              'method_compatibility_hash',NULL,'method_compatibility_hash_version',NULL,
              'is_canonical_method',false,'is_canonical_physics',false,
              'snapshot',r.snapshot||jsonb_build_object('scheduling',jsonb_build_object('cpuSlots',7),
                'output',jsonb_build_object('name','other presentation'),
                'mesh',(r.snapshot->'mesh')||${JSON.stringify(meshPatch)}::jsonb)))).*
            FROM simulation_preset_revisions r JOIN sim_jobs j ON j.simulation_preset_revision_id=r.id
            WHERE j.id=${chosen.executionId}::uuid RETURNING id`);
          revisionId = String(revision.id);
        }
        const { resultId,attemptId } = await retainIndependentCanonical(fixture,
          { revisionId,accepted:kind !== "rejected",alpha:kind === "other angle" ? 9 : -4 });
        if (kind === "classification") await db.execute(sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${attemptId}::uuid`);
        const before = await cancelledHistory(db,chosen.executionId);
        const [canonical] = await db.execute(sql`SELECT to_jsonb(r) AS value FROM results r WHERE id=${resultId}::uuid`);
        expect(await db.execute(sql`SELECT attempt_token FROM progressive_cfd_evidence WHERE result_attempt_id=${attemptId}::uuid`)).toHaveLength(0);
        if (kind === "exact" || kind === "classification" || kind === "same values") {
          await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow("accepted canonical result");
          expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
        } else {
          const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
          await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
        }
        expect((await db.execute(sql`SELECT to_jsonb(r) AS value FROM results r WHERE id=${resultId}::uuid`))[0]).toEqual(canonical);
      });
    });

  it.each(["current","stale","unresolved","missing revision"])("fails closed on a winner with %s setup identity",async kind => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const [revisionId] = await retainCanonicalRevisions(fixture,1);
      if (kind === "stale") await db.execute(sql`UPDATE simulation_preset_revisions
        SET method_compatibility_hash_version=${METHOD_COMPATIBILITY_HASH_VERSION+1},method_compatibility_hash=${"0".repeat(64)}
        WHERE id=${revisionId}::uuid`);
      if (kind === "unresolved") {
        // A separate immutable malformed legacy snapshot must not be assigned
        // today's method from its old cached hash or mutable setup rows.
        const [legacy] = await db.execute(sql`INSERT INTO simulation_preset_revisions
          SELECT (jsonb_populate_record(NULL::simulation_preset_revisions,to_jsonb(r)||jsonb_build_object(
            'id',gen_random_uuid(),'revision_number',r.revision_number+1,'signature_hash',${randomUUID()}::text,
            'snapshot','{}'::jsonb,'method_compatibility_hash',NULL,'method_compatibility_hash_version',NULL))).*
          FROM simulation_preset_revisions r WHERE id=${revisionId}::uuid RETURNING id`);
        const canonical = await retainIndependentCanonical(fixture,{ revisionId:String(legacy.id) });
        const before = await cancelledHistory(db,chosen.executionId);
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow("unresolved setup compatibility");
        expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${canonical.resultId}::uuid`))
          .toEqual([{ current_result_attempt_id:canonical.attemptId }]);
        return;
      }
      const canonical = await retainIndependentCanonical(fixture,{ revisionId });
      if (kind === "missing revision") await db.execute(sql`UPDATE results SET simulation_preset_revision_id=NULL
        WHERE id=${canonical.resultId}::uuid`);
      const before = await cancelledHistory(db,chosen.executionId);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow(
        kind === "missing revision" ? "no immutable setup identity" : "accepted canonical result");
      expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
      expect(await db.execute(sql`SELECT method_compatibility_hash_version,method_compatibility_hash
        FROM simulation_preset_revisions WHERE id=${revisionId}::uuid`)).toEqual([{
          method_compatibility_hash_version:kind === "stale" ? METHOD_COMPATIBILITY_HASH_VERSION+1 : METHOD_COMPATIBILITY_HASH_VERSION,
          method_compatibility_hash:kind === "stale" ? "0".repeat(64) : await resolveRevisionMethodCompatibilityHash(db,revisionId),
        }]);
    });
  });

  it.each(["staged import","older accepted attempt"])("retains %s evidence without treating it as the selected winner",async kind => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const { resultId,attemptId } = await retainIndependentCanonical(fixture);
      let selected: string | null = null;
      if (kind === "older accepted attempt") {
        selected = randomUUID();
        await db.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,
          aoa_deg,engine_job_id,status,source,regime,valid_for_polar,converged)
          SELECT ${selected}::uuid,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
            ${`rejected-${selected}`},'done','solved','rans',false,false FROM result_attempts WHERE id=${attemptId}::uuid`);
        // The old classification may retain its result owner; that does not
        // make its old attempt the newly selected canonical generation.
        await db.execute(sql`UPDATE result_classifications SET result_id=${resultId}::uuid WHERE result_attempt_id=${attemptId}::uuid`);
      }
      await db.execute(sql`UPDATE results SET current_result_attempt_id=${selected}::uuid,
        status=${kind === "staged import" ? "pending" : "done"}::result_status,
        source=${kind === "staged import" ? "queued" : "solved"}::data_source WHERE id=${resultId}::uuid`);
      const stored = await db.execute(sql`SELECT to_jsonb(a) AS value FROM result_attempts a WHERE result_id=${resultId}::uuid ORDER BY id`);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
      expect(await db.execute(sql`SELECT to_jsonb(a) AS value FROM result_attempts a WHERE result_id=${resultId}::uuid ORDER BY id`)).toEqual(stored);
      expect(await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${resultId}::uuid`))
        .toEqual([{ current_result_attempt_id:selected }]);
    });
  });

  it.each([false,true])("checks only the current interpretation of the selected attempt (selected=%s)",async selected => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const { resultId,attemptId } = await retainIndependentCanonical(fixture,{ accepted:false });
      const [reducer] = await db.execute(sql`INSERT INTO result_reducer_versions(reducer_key,reducer_version,build_id,policy_sha256)
        VALUES('cancel-charge-interpretation','1',${chosen.executionId},${analysisContentHash({ chosen })}) RETURNING id`);
      const [interpretation] = await db.execute(sql`INSERT INTO result_interpretations(result_id,result_attempt_id,reducer_version_id,
        source,input_evidence_signature,state,regime,cl,cd,cm)
        VALUES(${resultId}::uuid,${attemptId}::uuid,${reducer.id}::uuid,'engine_reported',${randomUUID()},
          'accepted','periodic',0.4,0.04,0.01) RETURNING id`);
      if (selected) {
        const [selection] = await db.execute(sql`INSERT INTO result_canonical_selections(result_id,result_attempt_id,result_interpretation_id,
          selection_namespace,reason) VALUES(${resultId}::uuid,${attemptId}::uuid,${interpretation.id}::uuid,
          'cancel-charge-fixture','exact current interpretation') RETURNING id`);
        await db.execute(sql`UPDATE results SET current_result_interpretation_id=${interpretation.id}::uuid,
          current_canonical_selection_id=${selection.id}::uuid WHERE id=${resultId}::uuid`);
      }
      const stored = await db.execute(sql`SELECT to_jsonb(i) AS value FROM result_interpretations i WHERE id=${interpretation.id}::uuid`);
      if (selected) await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow("accepted canonical result");
      else {
        const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
        await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
      }
      expect(await db.execute(sql`SELECT to_jsonb(i) AS value FROM result_interpretations i WHERE id=${interpretation.id}::uuid`)).toEqual(stored);
    });
  });

  it("pins the selected interpretation even when its acceptance state stays unchanged",async () => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const { resultId,attemptId } = await retainIndependentCanonical(fixture,{ accepted:false });
      const [reducer] = await db.execute(sql`INSERT INTO result_reducer_versions(reducer_key,reducer_version,build_id,policy_sha256)
        VALUES('cancel-charge-interpretation-pins','1',${chosen.executionId},${analysisContentHash({ chosen })}) RETURNING id`);
      const interpretations = await db.execute<{ id: string }>(sql`INSERT INTO result_interpretations
        (result_id,result_attempt_id,reducer_version_id,source,input_evidence_signature,state,regime)
        SELECT ${resultId}::uuid,${attemptId}::uuid,${reducer.id}::uuid,'engine_reported',
          ${chosen.executionId}::text||n,'legacy_uncertified','legacy_engine_reported' FROM generate_series(1,2) n RETURNING id`);
      const selectInterpretation = async (id: string) => {
        const [selection] = await db.execute(sql`INSERT INTO result_canonical_selections(result_id,result_attempt_id,result_interpretation_id,
          selection_namespace,reason) VALUES(${resultId}::uuid,${attemptId}::uuid,${id}::uuid,
          'cancel-charge-fixture','exact current interpretation') RETURNING id`);
        await db.execute(sql`UPDATE results SET current_result_interpretation_id=${id}::uuid,
          current_canonical_selection_id=${selection.id}::uuid WHERE id=${resultId}::uuid`);
      };
      await selectInterpretation(interpretations[0].id);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      await selectInterpretation(interpretations[1].id);
      const before = await cancelledHistory(db,chosen.executionId);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest })).rejects.toThrow("preview pins changed");
      expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
      expect(await db.execute(sql`SELECT current_result_interpretation_id FROM results WHERE id=${resultId}::uuid`))
        .toEqual([{ current_result_interpretation_id:interpretations[1].id }]);
      expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
    });
  });

  it("refuses canonical acceptance between the authenticated read and the final transaction",async () => {
    await withHistoricalCancelledRuntime(async fixture => {
      const { db,chosen } = fixture;
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      const before = await cancelledHistory(db,chosen.executionId);
      let transactions = 0;
      const connection = { execute:db.execute.bind(db),transaction:async (run: (tx: DB) => Promise<unknown>) => {
        if (++transactions === 2) await retainIndependentCanonical(fixture);
        return db.transaction(tx => run(tx as unknown as DB));
      } } as unknown as DB;
      await expect(recoverProgressiveCancelledRuntimeCharge(connection,chosen,{ apply:true,manifest }))
        .rejects.toThrow("accepted canonical result");
      expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
      expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
    });
  });

  it.each(["publication","import","compatible publication","pointerless promotion"] as const)("refuses a concurrent %s without waiting for its writer",async kind => {
    await withHistoricalCancelledRuntime(fixture => raceCancelledCharge(fixture,kind),{ billed:12.15 });
  });

  it.each([false,true])("serializes concurrent historical charges into one original-attempt receipt without double billing (pending=%s)",async pending => {
    await withHistoricalCancelledRuntime(raceCancelledCharge,{ billed:12.15,measured:107.31075044162571,pending });
  });

  it("refuses a pending correction while admission consumes its exact latest claim",async () => {
    await withHistoricalCancelledRuntime(fixture => raceCancelledCharge(fixture,true),
      { billed:12.15,measured:107.31075044162571,pending:true });
  });

  it.each([0,12.15])("corrects an unclaimed pending attempt with %s prior seconds and preserves every retry field",async billed => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      const before = await cancelledHistory(db,report.executionId);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
      const expected = structuredClone(before);
      expected.attempts.find((a: any) => a.token === chosen.attemptToken).active_seconds = manifest.counters.attemptAfter;
      expected.units.find((u: any) => u.id === chosen.unitId).active_seconds = manifest.counters.unitAfter;
      expect(await cancelledHistory(db,report.executionId)).toEqual(expected);
      expect(expected.units.find((u: any) => u.id === chosen.unitId)).toMatchObject({ state:"pending",attempts:1,
        lease_token:null,lease_owner:null,lease_until:null,error:"diagnosed infrastructure failure; bounded retry admitted" });
    },{ billed,pending:true });
  });

  it.each(["completed unit","completed attempt","leased unit","running attempt","running job"])(
    "excludes a %s from pending correction",async kind => {
      await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
        if (kind === "completed unit") await db.execute(sql`UPDATE progressive_cfd_units SET state='complete' WHERE id=${chosen.unitId}::uuid`);
        if (kind === "completed attempt") await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='complete' WHERE token=${chosen.attemptToken}::uuid`);
        if (kind === "leased unit") await db.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${chosen.attemptToken}::uuid,
          lease_owner='racing-owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${chosen.unitId}::uuid`);
        if (kind === "running attempt") await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE token=${chosen.attemptToken}::uuid`);
        if (kind === "running job") await db.execute(sql`UPDATE sim_jobs SET status='running',engine_state='running' WHERE id=${report.executionId}::uuid`);
        const before = await cancelledHistory(db,report.executionId);
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow();
        expect(await cancelledHistory(db,report.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
      },{ pending:true });
    },
  );

  it("retains rejected guard evidence, complete result bytes and raw histories while charging its omitted sibling",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,envelope,report }) => {
      const { attemptId } = await retainCancellationEvidence(db,envelope,0);
      const before = await cancelledHistory(db,report.executionId);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
      const after = await cancelledHistory(db,report.executionId);
      for (const key of ["raw","results","evidence","classifications","forces","artifacts","reports","runtime","stops"])
        expect(after[key],key).toEqual(before[key]);
      expect(await db.execute(sql`SELECT raw.valid_for_polar,classification.state FROM result_attempts raw
        JOIN result_classifications classification ON classification.result_attempt_id=raw.id WHERE raw.id=${attemptId}::uuid`))
        .toEqual([{ valid_for_polar:false,state:"rejected" }]);
      expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${report.executionId}::uuid AND valid_for_polar`)).toHaveLength(0);
    });
  });

  it("refuses an already evidenced case and preserves its rejected classification and full history",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,envelope,report }) => {
      await retainCancellationEvidence(db,envelope,-4);
      const before = await cancelledHistory(db,report.executionId);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow(/evidence/);
      expect(await cancelledHistory(db,report.executionId)).toEqual(before);
      expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${report.executionId}::uuid AND valid_for_polar`)).toHaveLength(0);
    });
  });

  it("refuses a retained unused-material permit without invalidating or consuming it",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      // Isolate this mutually exclusive recovery receipt. Its unrelated
      // material-recovery FK graph belongs to the existing material suite.
      await db.execute(sql`CREATE TEMP TABLE progressive_unused_material_claims
        (LIKE public.progressive_unused_material_claims INCLUDING ALL) ON COMMIT DROP`);
      await db.execute(sql`INSERT INTO progressive_unused_material_claims(unit_id,attempt_token,recovery_plan_id,
          source_execution_id,source_sequence,source_signature,source_runtime_sha256,source_identity,source_identity_sha256,
          preview_signature,proof,operator,reason)
        VALUES(${chosen.unitId}::uuid,${chosen.attemptToken}::uuid,gen_random_uuid(),${chosen.executionId}::uuid,2,
          ${analysisContentHash(report)},${"a".repeat(64)},'{}',${analysisContentHash({})},${"b".repeat(64)},'{}','fixture','retained permit')`);
      const before = await db.execute(sql`SELECT to_jsonb(p) AS value FROM progressive_unused_material_claims p`);
      const history = await cancelledHistory(db,report.executionId);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow("unused-material");
      expect(await db.execute(sql`SELECT to_jsonb(p) AS value FROM progressive_unused_material_claims p`)).toEqual(before);
      expect(await cancelledHistory(db,report.executionId)).toEqual(history);
    });
  });

  it("rolls back both derived counters and the receipt when the apply transaction fails after its insert",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      const before = await cancelledHistory(db,report.executionId);
      const failure = new Error("post-insert transaction failure");
      const dialect = new PgDialect();
      const connection = { execute:db.execute.bind(db),select:db.select.bind(db),transaction:(run: (tx: DB) => Promise<unknown>) => db.transaction(tx => run({
        execute:async (statement: SQL) => {
          const value = await tx.execute(statement);
          if (dialect.sqlToQuery(statement).sql.trim().startsWith("INSERT INTO progressive_cancelled_runtime_charges")) throw failure;
          return value;
        },select:tx.select.bind(tx),transaction:tx.transaction.bind(tx),
      } as unknown as DB)) } as unknown as DB;
      await expect(recoverProgressiveCancelledRuntimeCharge(connection,chosen,{ apply:true,manifest })).rejects.toBe(failure);
      expect(await cancelledHistory(db,report.executionId)).toEqual(before);
      expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
    });
  });

  it.each([
    ["report 607",0,62.106587735936046,false],
    ["M10 report 621",12.15,107.31075044162571,false],
    ["Falcon report 16 pending retry",3.36,62.838405886665,true],
  ] as const)("previews and charges only the original missing seconds for %s",async (_name,billed,measured,pending) => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,read,report }) => {
      const unitAfter = billed+(measured-billed);
      const before = await cancelledHistory(db,report.executionId);
      const preview = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      expect(preview).toMatchObject({ outcome:"eligible",manifest:{ counters:{ attemptBefore:billed,unitBefore:billed,
        attemptAfter:measured,unitAfter,addedSeconds:measured-billed } } });
      expect(await cancelledHistory(db,report.executionId)).toEqual(before);
      const result = await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest:preview.manifest });
      expect(result.outcome).toBe("recorded");
      const after = await cancelledHistory(db,report.executionId);
      const expected = structuredClone(before);
      expected.attempts.find((a: any) => a.token === chosen.attemptToken).active_seconds = measured;
      expected.units.find((u: any) => u.id === chosen.unitId).active_seconds = unitAfter;
      expect(after).toEqual(expected);
      expect(await read()).toMatchObject([
        { active_seconds:900,unit_seconds:900,outcome:"failed" },
        { active_seconds:measured,unit_seconds:unitAfter,outcome:"failed",state:pending ? "pending" : "gap" },
        { active_seconds:0,unit_seconds:0,outcome:"failed",state:"gap" },
      ]);
      const [receipt] = await db.execute(sql`SELECT * FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`);
      expect(Number(receipt.source_sequence)).toBe(report.sequence);
      expect(receipt).toMatchObject({ source_execution_id:report.executionId,
        source_signature:analysisContentHash(report),report_stop_signature:analysisContentHash(report.stopProof),
        attempt_seconds_before:billed,unit_seconds_before:billed,target_seconds:measured,attempt_seconds_after:measured,
        unit_seconds_after:unitAfter,preview_signature:preview.manifest.signature,proof:preview.manifest });
      // Consumers checking the original counter cannot mistake this for an
      // unstarted attempt, even when its old charge was exactly zero.
      expect(await db.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE token=${chosen.attemptToken}::uuid AND active_seconds=0`)).toHaveLength(0);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest:preview.manifest }))
        .rejects.toThrow("already has a charge receipt");
      expect(await cancelledHistory(db,report.executionId)).toEqual(after);
      expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(1);
      for (const statement of [sql`UPDATE progressive_cancelled_runtime_charges SET reason='edited' WHERE id=${receipt.id}::uuid`,
        sql`DELETE FROM progressive_cancelled_runtime_charges WHERE id=${receipt.id}::uuid`])
        await expect(db.transaction(tx => tx.execute(statement))).rejects.toThrow(/immutable/);
    },{ billed,measured,pending });
  });

  it.each((["heartbeat","operational telemetry"] as const).flatMap(kind =>
    (["after preview","before locked recheck"] as const).map(timing => ({ kind,timing }))))(
    "allows $kind to advance $timing without changing the approved charge",async ({ kind,timing }) => {
      await withHistoricalCancelledRuntime(async ({ db,chosen,envelope }) => {
        const before = await cancelledHistory(db,chosen.executionId);
        const preview = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
        let registration: unknown;
        const advance = async () => {
          const updates = [sql`last_heartbeat_at=coalesce(last_heartbeat_at,clock_timestamp())+interval '30 seconds'`,
            sql`"updatedAt"="updatedAt"+interval '30 seconds'`];
          if (kind === "operational telemetry") updates.push(
            sql`active_promise_count=active_promise_count+1`,sql`active_aoa_count=active_aoa_count+3`,
            sql`solved_count=solved_count+2`,sql`pushed_count=pushed_count+2`,sql`recent_error='unrelated delivery retry'`,
            sql`metadata=metadata||jsonb_build_object('health',jsonb_build_object('schemaVersion',1,
              'sampledAt',clock_timestamp(),'execution',jsonb_build_object('activeJobs',1,'reservedCpuSlots',2)),
              'progressiveExecutionObservedAt',clock_timestamp())`);
          const [row] = await db.execute(sql`UPDATE registered_remote_solvers s SET ${sql.join(updates,sql`,`)}
            WHERE id=${envelope.solverId}::uuid RETURNING to_jsonb(s) AS value`);
          registration = row.value;
        };
        if (timing === "after preview") {
          await advance();
          expect(await recoverProgressiveCancelledRuntimeCharge(db,chosen)).toEqual(preview);
        }
        let transactions = 0;
        const connection = { execute:db.execute.bind(db),transaction:async (run: (tx: DB) => Promise<unknown>) => {
          if (++transactions === 2 && timing === "before locked recheck") await advance();
          return db.transaction(tx => run(tx as unknown as DB));
        } } as unknown as DB;
        const result = await recoverProgressiveCancelledRuntimeCharge(connection,chosen,{ apply:true,manifest:preview.manifest });
        expect(result).toMatchObject({ outcome:"recorded",manifest:preview.manifest });
        expect(transactions).toBe(2);
        const expected = structuredClone(before);
        expected.attempts.find((a: any) => a.token === chosen.attemptToken).active_seconds = preview.manifest.counters.attemptAfter;
        expected.units.find((u: any) => u.id === chosen.unitId).active_seconds = preview.manifest.counters.unitAfter;
        expect(await cancelledHistory(db,chosen.executionId)).toEqual(expected);
        expect((await db.execute(sql`SELECT to_jsonb(s) AS value FROM registered_remote_solvers s
          WHERE id=${envelope.solverId}::uuid`))[0].value).toEqual(registration);
        expect(await db.execute(sql`SELECT preview_signature,proof FROM progressive_cancelled_runtime_charges
          WHERE attempt_token=${chosen.attemptToken}::uuid`)).toEqual([
          { preview_signature:preview.manifest.signature,proof:preview.manifest },
        ]);
      },{ billed:12.15 });
    },
  );

  it.each(([
    ["instance identity",sql`instance_id=instance_id||':changed'`],
    ["instance name",sql`instance_name=instance_name||' changed'`],
    ["public endpoint",sql`public_endpoint='https://changed-public.invalid'`],
    ["local endpoint",sql`local_endpoint='https://changed-local.invalid'`],
    ["CPU capacity",sql`cpu_capacity=cpu_capacity+1`],
    ["CPU budget",sql`cpu_budget=cpu_budget+1`],
    ["build version",sql`build_version='changed-fixture-build'`],
    ["credential digest",sql`auth_token_hash=repeat('a',64)`],
    ["credential version",sql`credential_version=credential_version+1`],
    ["revocation",sql`revoked_at=clock_timestamp()`],
    ["status",sql`status='disabled'`],
    ["lease policy",sql`max_active_polar_promises=max_active_polar_promises+1`],
    ["registration creation",sql`"createdAt"="createdAt"+interval '1 second'`],
    ["engine identity",sql`metadata=metadata||'{"engine":{"releaseVersion":"changed"}}'::jsonb`],
    ["capability version",sql`metadata=metadata||'{"progressiveExecution":{"version":2}}'::jsonb`],
    ["ownership metadata",sql`metadata=metadata||'{"source":"changed-owner"}'::jsonb`],
    ["unknown metadata",sql`metadata=metadata||'{"futurePolicy":true}'::jsonb`],
  ] satisfies [string,SQL][]).flatMap(([pin,update]) =>
    (["after preview","before locked recheck"] as const).map(timing => ({ pin,update,timing }))))(
    "refuses registration $pin drift $timing without altering historical accounting",async ({ update,timing }) => {
      await withHistoricalCancelledRuntime(async ({ db,chosen,envelope }) => {
        const before = await cancelledHistory(db,chosen.executionId);
        const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
        const change = () => db.execute(sql`UPDATE registered_remote_solvers SET ${update} WHERE id=${envelope.solverId}::uuid`);
        if (timing === "after preview") await change();
        let transactions = 0;
        const connection = { execute:db.execute.bind(db),transaction:async (run: (tx: DB) => Promise<unknown>) => {
          if (++transactions === 2 && timing === "before locked recheck") await change();
          return db.transaction(tx => run(tx as unknown as DB));
        } } as unknown as DB;
        await expect(recoverProgressiveCancelledRuntimeCharge(connection,chosen,{ apply:true,manifest }))
          .rejects.toThrow(/preview pins changed|database or archive pins changed|registered solver/);
        if (timing === "before locked recheck") expect(transactions).toBe(2);
        expect(await cancelledHistory(db,chosen.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges
          WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
      },{ billed:12.15 });
    },
  );

  it("conserves a prior attempt's cumulative charge while correcting the original cancellation",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,envelope }) => {
      const older = randomUUID(),olderJob = randomUUID();
      const scope = { ...envelope.scope,executionId:olderJob,tokens:[older],units:[{ ...envelope.scope.units[1],token:older,activeBudgetSeconds:100 }] };
      const request = { ...envelope.request,execution_id:olderJob,aoa:{ angles:[-4] },resources:{ case_concurrency:1,case_solver_budget_seconds:100 } };
      await db.execute(sql`INSERT INTO sim_jobs SELECT (jsonb_populate_record(NULL::sim_jobs,to_jsonb(j)||
        jsonb_build_object('id',${olderJob}::text,'engine_job_id',${olderJob}::text,'status','failed','engine_state','failed',
          'request_payload',${JSON.stringify({ progressive:scope,engineRequest:request })}::jsonb))).*
        FROM sim_jobs j WHERE j.id=${chosen.executionId}::uuid`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,active_seconds,finished_at,
        execution_recipe_id,sim_job_id,started_at) VALUES(${older}::uuid,${chosen.unitId}::uuid,'old-owner',clock_timestamp()-interval '1 day',
        'failed',100,clock_timestamp()-interval '1 day',${envelope.scope.recipeId},${olderJob}::uuid,clock_timestamp()-interval '2 days')`);
      const proof = { ...structuredClone((await db.execute(sql`SELECT proof FROM progressive_cfd_execution_stops WHERE sim_job_id=${chosen.executionId}::uuid`))[0].proof as object),job_id:olderJob };
      await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
        VALUES(${olderJob}::uuid,${olderJob},${envelope.scope.epochId}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},'2026-09-07T07:00:03Z')`);
      await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+100,attempts=2 WHERE id=${chosen.unitId}::uuid`);
      const [before] = await db.execute(sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a WHERE token=${older}::uuid`);
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      expect(manifest.counters).toEqual({ attemptBefore:12.15,unitBefore:112.15,attemptAfter:107.31075044162571,
        addedSeconds:107.31075044162571-12.15,unitAfter:112.15+(107.31075044162571-12.15) });
      await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest });
      expect((await db.execute(sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a WHERE token=${older}::uuid`))[0]).toEqual(before);
    },{ billed:12.15,measured:107.31075044162571,unitBudgetSeconds:1000 });
  });

  it.each(["unit","attempt","plan","ownership","report","applied","runtime","newer","signed case"])(
    "refuses %s drift after preview without altering historical accounting",async kind => {
      await withHistoricalCancelledRuntime(async ({ db,chosen,report,envelope }) => {
        const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
        if (kind === "unit") await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=1 WHERE id=${chosen.unitId}::uuid`);
        if (kind === "attempt") await db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${chosen.attemptToken}::uuid`);
        if (kind === "plan") await db.execute(sql`UPDATE sim_campaigns SET status='paused' WHERE id=${chosen.campaignId}::uuid`);
        if (kind === "ownership") await db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_claimed_at=clock_timestamp(),
          ingest_lease_expires_at=clock_timestamp()+interval '1 hour',ingest_lease_previous_status='cancelled' WHERE id=${report.executionId}::uuid`);
        if (kind === "report") {
          const later = structuredClone(report);
          later.sequence = 3;
          for (const item of later.status.solver_budget_progress!.cases) item.solver_running = false;
          await storeProgressiveRemoteReport(db,{ executionId:report.executionId,solverId:report.solverId,
            promiseId:report.promiseId,report:later });
        }
        if (kind === "applied") await db.execute(sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${report.executionId}::uuid AND sequence=2`);
        if (kind === "runtime") await db.execute(sql`UPDATE progressive_cfd_runtime_progress SET observation=observation||'{"edited":true}'::jsonb WHERE attempt_token=${chosen.attemptToken}::uuid`);
        if (kind === "newer") await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id)
          VALUES(gen_random_uuid(),${chosen.unitId}::uuid,'successor',clock_timestamp()+interval '1 hour',${envelope.scope.recipeId})`);
        if (kind === "signed case") {
          const altered = structuredClone(manifest);
          (altered.source.case as Record<string,unknown>).aoa_deg = 8;
          const { signature:_signature,...unsigned } = altered;
          altered.signature = analysisContentHash(unsigned);
          const before = await cancelledHistory(db,report.executionId);
          await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest:altered })).rejects.toThrow("pins changed");
          expect(await cancelledHistory(db,report.executionId)).toEqual(before);
          return;
        }
        const before = await cancelledHistory(db,report.executionId);
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest })).rejects.toThrow();
        expect(await cancelledHistory(db,report.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
      });
    },
  );

  it.each(["campaignId","unitId","attemptToken","executionId"] as const)("refuses a cross-identity %s selector",async key => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      const before = await cancelledHistory(db,report.executionId);
      await expect(recoverProgressiveCancelledRuntimeCharge(db,{ ...chosen,[key]:randomUUID() })).rejects.toThrow();
      expect(await cancelledHistory(db,report.executionId)).toEqual(before);
    });
  });

  it.each(["stale","same-time edited","at stop","after stop","not stopped","never started fence","wrong grant","duplicate case","zero shortfall"])(
    "refuses an authenticated but %s cancellation",async kind => {
      await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
        const before = await cancelledHistory(db,report.executionId);
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen)).rejects.toThrow();
        expect(await cancelledHistory(db,report.executionId)).toEqual(before);
      },{ billed:12.15,corrupt:true,change:report => {
        const progress = report.status.solver_budget_progress!;
        if (kind === "stale") progress.observed_at = "2026-09-07T07:00:01Z";
        if (kind === "same-time edited") progress.observed_at = "2026-09-07T07:00:01.000001Z";
        if (kind === "at stop") progress.observed_at = report.stopProof!.observed_at;
        if (kind === "after stop") progress.observed_at = "2026-09-07T07:00:03.000001Z";
        if (kind === "not stopped") report.stopProof = null;
        if (kind === "never started fence") report.stopProof!.ownership_basis = "never_started_cancellation_fence";
        if (kind === "wrong grant") progress.cases[1].limit_seconds = 899;
        if (kind === "duplicate case") progress.cases[2] = structuredClone(progress.cases[1]);
        if (kind === "zero shortfall") progress.cases[1].solver_active_seconds = 12.15;
      } });
    },
  );

  it("authenticates a current archived original outside the compare-and-swap and retains its exact proof",async () => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      const archived = await archiveCancelledReport(db,report);
      let transactions = 0;
      const connection = { execute:db.execute.bind(db),transaction:async (run: (tx: DB) => Promise<unknown>) => {
        transactions++;
        try { return await db.transaction(tx => run(tx as unknown as DB)); } finally { transactions--; }
      } } as unknown as DB;
      const read = vi.fn(async () => { expect(transactions).toBe(0); return archived.text; });
      installProgressiveReportArchiveReader({ read });
      try {
        const { manifest } = await recoverProgressiveCancelledRuntimeCharge(connection,chosen);
        expect(manifest.source.archive).toMatchObject({ bundleId:archived.bundleId,
          identity:{ generation:"7",reportSha256:archived.sha,signature:analysisContentHash(report) } });
        await recoverProgressiveCancelledRuntimeCharge(connection,chosen,{ apply:true,manifest });
        expect(read).toHaveBeenCalledTimes(2);
      } finally { installProgressiveReportArchiveReader(null); }
    });
  });

  it.each(["unavailable","edited bytes","replayed other case","stale inline preview"])("refuses %s archive data",async kind => {
    await withHistoricalCancelledRuntime(async ({ db,chosen,report }) => {
      const { manifest } = await recoverProgressiveCancelledRuntimeCharge(db,chosen);
      const archived = await archiveCancelledReport(db,report);
      if (kind !== "unavailable") installProgressiveReportArchiveReader({ read:async () => kind === "edited bytes"
        ? archived.text+" " : kind === "replayed other case" ? JSON.stringify({ ...report,executionId:randomUUID() }) : archived.text });
      try {
        const before = await cancelledHistory(db,report.executionId);
        await expect(recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply:true,manifest })).rejects.toThrow();
        expect(await cancelledHistory(db,report.executionId)).toEqual(before);
        expect(await db.execute(sql`SELECT id FROM progressive_cancelled_runtime_charges WHERE attempt_token=${chosen.attemptToken}::uuid`)).toHaveLength(0);
      } finally { installProgressiveReportArchiveReader(null); }
    });
  });
});

function persistReplacement(
  db: DB,
  old: NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>>,
  id: string,
) {
  return persistClaimedRemotePromise(db, {
    claim: { ...old.promise, id } as Parameters<
      typeof persistClaimedRemotePromise
    >[1]["claim"],
    sourceBaseUrl: url,
    solverId: old.envelope.solverId,
    airfoilId: old.promise.airfoil.id,
    simulationPresetRevisionId: old.promise.setupRevision.id,
    progressive: { executionId: randomUUID(), status: "active" },
  });
}

async function verifyUnstartedCancellation(
  db: DB,
  sourceJob: string,
  sourcePromise: string,
  withIntent: boolean,
) {
  const id = randomUUID(),
    promiseId = randomUUID();
  const [owner] =
    await db.execute(sql`SELECT request_payload->'remoteProgressiveExecution' envelope
    FROM sim_jobs WHERE id=${sourceJob}::uuid`);
  const template = owner!.envelope as ProgressiveRemoteExecutionEnvelope;
  const units = template.scope.units.map((u) => ({
    ...u,
    unitId: randomUUID(),
    token: randomUUID(),
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: template.solverId,
    promiseId,
    scope: {
      ...template.scope,
      executionId: id,
      units,
      tokens: units.map((u) => u.token),
    },
    request: { ...template.request, execution_id: id },
  });
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
    aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
    SELECT ${promiseId}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,'active',"expiresAt",
    source_base_url,request_payload||jsonb_build_object('progressiveExecutionId',${id}::text),'{"prior":"keep"}'::jsonb
    FROM sync_sweep_promises WHERE id=${sourcePromise}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
    status,engine_state,request_payload,total_cases,completed_cases)
    SELECT ${id}::uuid,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'cancelled','cancelled',
    jsonb_build_object('syncPromiseId',${promiseId}::text,'remoteSolver',true,'upstreamBaseUrl',${url}::text,
      'remoteProgressiveExecution',${JSON.stringify(envelope)}::jsonb,'engineRequest',${JSON.stringify(envelope.request)}::jsonb),
    0,0 FROM sim_jobs WHERE id=${sourceJob}::uuid`);
  if (withIntent)
    await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
      VALUES(${id}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized',
      'executionId',${id}::text,'contentSignature',${envelope.contentSignature}::text))`);
  await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
    SELECT id,airfoil_id,simulation_preset_revision_id,${units[0]!.alpha},'active' FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
  const stop = {
    version: 1,
    job_id: id,
    execution_stopped: true,
    producer_stopped: true,
    namespace_verified: true,
    remaining: [],
    observed_at: new Date().toISOString(),
    error: null,
    fence: "cancel_marker",
    ownership_basis: "never_started_cancellation_fence",
  };
  const { report, contentSignature } = validateProgressiveRemoteReport(
    {
      version: 1,
      solverId: envelope.solverId,
      promiseId,
      executionId: id,
      assignmentSignature: envelope.contentSignature,
      sequence: 1,
      status: {
        job_id: id,
        state: "cancelled",
        total_cases: 0,
        completed_cases: 0,
        active_pids: [],
        started_at: null,
      },
      result: null,
      stopProof: stop,
    },
    envelope,
  );
  await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
    VALUES(${id}::uuid,1,${contentSignature},${JSON.stringify(report)}::jsonb)`);
  await acknowledgeProgressiveWorkerReport(db, {
    executionId: id,
    solverId: envelope.solverId,
    sequence: 1,
    contentSignature,
  });
  const rollback = new Error("roll back independent hub or worker snapshot");
  async function fork(operation: (forked: DB) => Promise<void>) {
    try {
      await db.transaction(async (tx) => {
        await operation(tx as unknown as DB);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  }
  let remote!: NonNullable<
    Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>
  >;
  await fork(async (hub) => {
    await hub.execute(
      sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`,
    );
    await hub.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${id}::uuid,${promiseId}::uuid,${envelope.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    await hub.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
      VALUES(${id}::uuid,1,${contentSignature},${JSON.stringify(report)}::jsonb)`);
    await hub.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${id}::uuid,${id},${envelope.scope.epochId}::uuid,${JSON.stringify(stop)}::jsonb,${analysisContentHash(stop)},${stop.observed_at}::timestamptz)`);
    remote = (await readProgressiveRemoteAssignment(hub, {
      solverId: envelope.solverId,
      executionId: id,
    }))!;
  });
  const run = (
    conn: DB,
    remoteOwner: unknown,
    preview = false,
    named = true,
    beforeReply?: () => Promise<void>,
  ) =>
    reconcileTerminalProgressiveMirror(conn, {
      ...(named ? { promiseId } : {}),
      preview,
      fetcher: async (input, init) => {
        expect(String(input)).toBe(url + "/progressive-executions/" + id);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(
          token,
        );
        await beforeReply?.();
        return Response.json({ assignment: remoteOwner });
      },
    });
  expect(remote.terminalReceipt).toEqual({
    reportSignature: contentSignature,
    stopProofSignature: analysisContentHash(stop),
  });
  expect(await run(db, remote, true)).toMatchObject({
    outcome: "eligible",
    reports: 1,
    provedResults: 0,
  });
  const replacement = randomUUID();
  await expect(persistReplacement(db, remote, replacement)).rejects.toThrow(
    "requires registered terminal reconciliation",
  );
  for (const invalid of [
    null,
    { ...remote.terminalReceipt, reportSignature: "0".repeat(64) },
    { ...remote.terminalReceipt, stopProofSignature: "1".repeat(64) },
  ])
    expect(
      (await run(db, { ...remote, terminalReceipt: invalid })).outcome,
    ).toBe("no-terminal-proof");
  await fork(async (conn) => {
    await conn.execute(
      sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=now()+interval '10 minutes' WHERE id=${id}::uuid`,
    );
    expect((await run(conn, remote)).outcome).toBe("no-candidate");
  });
  await fork(async (conn) => {
    const changed = await run(conn, remote, false, true, async () => {
      if (withIntent) {
        await conn.execute(
          sql`UPDATE sim_jobs SET engine_job_id=id::text WHERE id=${id}::uuid`,
        );
      } else {
        await conn.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
          VALUES(${id}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized',
          'executionId',${id}::text,'contentSignature',${envelope.contentSignature}::text))`);
      }
    });
    expect(changed.outcome).toBe("changed");
    expect(
      (
        await conn.execute(
          sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`,
        )
      )[0]?.status,
    ).toBe("active");
  });
  await fork(async (conn) => {
    const other = validateProgressiveRemoteReport(
      {
        ...report,
        status: { ...report.status, message: "different observation" },
      },
      envelope,
    );
    await conn.execute(sql`INSERT INTO progressive_worker_report_conflicts(sim_job_id,sequence,content_signature,report,reason)
      VALUES(${id}::uuid,1,${other.contentSignature},${JSON.stringify(other.report)}::jsonb,'changed remote report')`);
    expect((await run(conn, remote)).outcome).toBe("unsettled");
  });
  // A named background retry preserves the already verified report scan when
  // the hub refuses the final read. Nothing is released by the failed HTTP call.
  const dialect = new PgDialect();
  let pages = 0;
  const counted = new Proxy(db, {
    get(target, property) {
      if (property === "execute")
        return (statement: SQL) => {
          if (
            dialect
              .sqlToQuery(statement)
              .sql.includes("WITH page AS MATERIALIZED")
          )
            pages += 1;
          return target.execute(statement);
        };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  let reads = 0;
  let release!: () => void;
  const fetcher: typeof fetch = async () => {
    if (++reads === 1) return Response.json({ assignment: remote });
    if (reads === 2) {
      await new Promise<void>((resolve) => {
        release = resolve;
      });
      return new Response(null, { status: 403 });
    }
    return Response.json({ assignment: remote });
  };
  const bounded = reconcileTerminalProgressiveMirror(counted, {
    promiseId,
    bounded: true,
    preview: true,
    fetcher,
  });
  await vi.waitFor(() => expect(reads).toBe(2));
  expect(
    await reconcileTerminalProgressiveMirror(counted, {
      promiseId,
      bounded: true,
      fetcher,
    }),
  ).toEqual({ outcome: "busy" });
  release();
  expect(await bounded).toMatchObject({
    outcome: "no-terminal-proof",
    httpStatus: 403,
  });
  expect(pages).toBe(1);
  expect(
    await reconcileTerminalProgressiveMirror(counted, {
      promiseId,
      bounded: true,
      preview: true,
      fetcher,
    }),
  ).toMatchObject({ outcome: "eligible", reports: 1, provedResults: 0 });
  expect(pages).toBe(1);
  await expect(persistReplacement(db, remote, replacement)).rejects.toThrow(
    "requires registered terminal reconciliation",
  );
  // The controller must retain this exact object until its own lease has expired.
  await db.execute(
    sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=now()-interval '1 minute' WHERE id=${id}::uuid`,
  );
  expect((await run(db, remote, false, false)).outcome).toBe("reconciled");
  const [done] =
    await db.execute(sql`SELECT p.status,p.response_payload->>'prior' AS prior,j.engine_job_id,
    j.ingest_lease_token IS NOT NULL AS original_ingest_token,j."ingestedAt",
    (SELECT count(*)::int FROM progressive_worker_submission_intents WHERE sim_job_id=j.id) AS intents,
    (SELECT count(*)::int FROM result_attempts WHERE sim_job_id=j.id) AS attempts,
    (SELECT content_signature FROM progressive_worker_reports WHERE sim_job_id=j.id AND sequence=1) AS original_report,
    (SELECT status FROM sync_sweep_promise_points WHERE promise_id=p.id) AS claim,
    p.response_payload#>>'{registeredTerminalMirror,stopProofSignature}' AS stop
    FROM sync_sweep_promises p JOIN sim_jobs j ON j.id=${id}::uuid WHERE p.id=${promiseId}::uuid`);
  expect(done).toEqual({
    status: "cancelled",
    prior: "keep",
    engine_job_id: null,
    original_ingest_token: true,
    ingestedAt: null,
    intents: withIntent ? 1 : 0,
    attempts: 0,
    original_report: contentSignature,
    claim: "cancelled",
    stop: analysisContentHash(stop),
  });
  expect((await run(db, remote)).outcome).toBe("no-candidate");
  await fork(async (conn) => {
    await persistReplacement(conn, remote, replacement);
    expect(
      (
        await conn.execute(
          sql`SELECT status FROM sync_sweep_promise_points WHERE promise_id=${replacement}::uuid`,
        )
      )[0]?.status,
    ).toBe("active");
  });
}

/** A repeat chain owns independent result cells, even when it repeats the
 * archive fixture's zero-degree angle. Its template attempt has no result row:
 * only the chain creates canonical rows for this new immutable revision. */
async function verifyIndependentDiagnosticRepeatChain(
  ...args: [...Parameters<typeof verifyDiagnosticRepeatChain>, verify?: typeof verifyDiagnosticRepeatChain]
) {
  const [db, template, templateAttempt, runningText, stoppedText, base, authToken, shape, verify = verifyDiagnosticRepeatChain] = args;
  const revisionId = randomUUID(), executionId = randomUUID(), promiseId = randomUUID(), attemptId = randomUUID();
  const units = template.scope.units.map((unit) => ({
    ...unit, unitId: randomUUID(), token: randomUUID(),
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: template.solverId,
    promiseId,
    scope: { ...template.scope, executionId, generationId: randomUUID(), units, tokens: units.map(unit => unit.token) },
    request: { ...template.request, execution_id: executionId },
  });
  await db.execute(sql`INSERT INTO simulation_preset_revisions
    SELECT (jsonb_populate_record(NULL::simulation_preset_revisions,to_jsonb(r)||jsonb_build_object(
      'id',${revisionId}::text,'revision_number',r.revision_number+1,'signature_hash',${`terminal-chain-${revisionId}`}::text,
      'is_canonical_method',false,'is_canonical_physics',false,
      'snapshot',r.snapshot||jsonb_build_object('output',coalesce(r.snapshot->'output','{}'::jsonb)||
        jsonb_build_object('name',${`terminal-chain-${revisionId}`}::text))))).*
    FROM simulation_preset_revisions r JOIN result_attempts a ON a.simulation_preset_revision_id=r.id
    WHERE a.id=${templateAttempt}::uuid`);
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
      aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
    SELECT ${promiseId}::uuid,registered_solver_id,airfoil_id,${revisionId}::uuid,aoa_count,'active',"expiresAt",source_base_url,
      request_payload||jsonb_build_object('progressiveExecutionId',${executionId}::text),'{}'::jsonb
    FROM sync_sweep_promises WHERE id=${template.promiseId}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
      status,engine_state,total_cases,completed_cases,"ingestedAt",request_payload)
    SELECT ${executionId}::uuid,${executionId},airfoil_id,bc_ids,${revisionId}::uuid,reference_chord_m,
      status,engine_state,total_cases,completed_cases,clock_timestamp(),request_payload||jsonb_build_object(
        'syncPromiseId',${promiseId}::text,'remoteProgressiveExecution',${JSON.stringify(envelope)}::jsonb,
        'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
    FROM sim_jobs WHERE id=${template.scope.executionId}::uuid`);
  await db.execute(sql`INSERT INTO result_attempts
    SELECT (jsonb_populate_record(NULL::result_attempts,to_jsonb(a)||jsonb_build_object(
      'id',${attemptId}::text,'result_id',NULL,'simulation_preset_revision_id',${revisionId}::text,
      'sim_job_id',${executionId}::text,'engine_job_id',${executionId}::text))).*
    FROM result_attempts a WHERE a.id=${templateAttempt}::uuid`);
  const reassign = (text: string) => {
    const report = structuredClone(validateProgressiveRemoteReport(JSON.parse(text), template).report);
    report.executionId = executionId;
    report.promiseId = promiseId;
    report.assignmentSignature = envelope.contentSignature;
    report.status.job_id = executionId;
    if (report.status.solver_budget_progress) report.status.solver_budget_progress.job_id = executionId;
    if (report.result) report.result.job_id = executionId;
    if (report.stopProof) report.stopProof.job_id = executionId;
    return JSON.stringify(validateProgressiveRemoteReport(report, envelope).report);
  };
  await verify(db, envelope, attemptId, reassign(runningText), reassign(stoppedText),
    base, authToken, shape);
}

type DiagnosticChainHistory = {
  extended?: boolean;
  complete?: boolean;
  originals?: number[];
  deliveries?: number[];
  repeats?: number[];
  raw?: boolean;
  adjacentFailure?: "quiet" | "active-solver" | "active-pids" | "running-budget";
};

/** Use the existing isolated revision and real database constraints. Each report
 * is signed once: cumulative failed attempts alternate with empty heartbeats. */
async function verifyLongDiagnosticRepeatChain(
  options: DiagnosticChainHistory,
  ...args: Parameters<typeof verifyDiagnosticRepeatChain>
) {
  const [db, template, templateAttempt, runningText, stoppedText, base, authToken, shape] = args;
  const mode = options.complete ? { completeDiagnosticChain: true }
    : options.extended ? { extendedDiagnosticChain: true } : { longDiagnosticChain: true };
  const readMaintenance = options.complete ? readCompleteTerminalDiagnostics
    : options.extended ? readExtendedTerminalDiagnostics : readLongTerminalDiagnostics;
  const maxDistance = options.complete ? 63 : options.extended ? 32 : 16;
  const unacknowledged = new Set(options.extended && shape.points === 8 && shape.gap === 21
    ? [2, shape.first + 8, shape.first + 17] : []);
  const executionId = randomUUID(), promiseId = randomUUID();
  const caseCount = shape.points + Number(Boolean(options.raw));
  const units = Array.from({ length: caseCount }, (_, alpha) => ({
    ...template.scope.units[0]!, alpha, unitId: randomUUID(), token: randomUUID(),
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: template.solverId, promiseId,
    scope: { ...template.scope, executionId, generationId: randomUUID(), units, tokens: units.map(unit => unit.token) },
    request: { ...template.request, execution_id: executionId, aoa: { angles: units.map(unit => unit.alpha) } },
  });
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
      aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
    SELECT ${promiseId}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,${caseCount},'active',"expiresAt",
      source_base_url,request_payload||jsonb_build_object('progressiveExecutionId',${executionId}::text),'{}'::jsonb
    FROM sync_sweep_promises WHERE id=${template.promiseId}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
      status,engine_state,total_cases,completed_cases,"ingestedAt",request_payload)
    SELECT ${executionId}::uuid,${executionId},airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
      'failed','failed',${caseCount},${caseCount},clock_timestamp(),request_payload||jsonb_build_object(
        'syncPromiseId',${promiseId}::text,'remoteProgressiveExecution',${JSON.stringify(envelope)}::jsonb,
        'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
    FROM sim_jobs WHERE id=${template.scope.executionId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    VALUES(${executionId}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized',
      'executionId',${executionId}::text,'contentSignature',${envelope.contentSignature}::text))`);
  const running = validateProgressiveRemoteReport(JSON.parse(runningText), template).report;
  const stopped = validateProgressiveRemoteReport(JSON.parse(stoppedText), template).report;
  const firstPoint = running.result!.polars[0]!.attempts![0]!;
  const points = units.slice(0, shape.points).map(unit => ({ ...firstPoint, aoa_deg: unit.alpha, case_slug: `long-diagnostic-${unit.alpha}` }));
  // The mixed history retains a real raw-evidence source, its stored force
  // history and signed custody beside the six metadata-only failures. It stays
  // rejected throughout reconciliation; releasing ownership cannot accept it.
  const rawBytes = Buffer.from("retained extended terminal raw evidence fixture");
  const raw = options.raw ? { ...firstPoint, aoa_deg: shape.points, case_slug: "retained-raw-case",
    cl: 0.4, cd: 0.04, cm: -0.02, failure_disposition: "hard_solver" as const, solver_active_seconds: 48,
    force_history: { t: [0, 1, 2], cl: [0.2, 0.3, 0.4], cd: [0.02, 0.03, 0.04], cm: [-0.01, -0.02, -0.02] },
    evidence_artifacts: [
      { kind: "manifest", path: "evidence/evidence_manifest.json", mime_type: "application/json",
        sha256: analysisContentHash({ executionId, fixture: "raw-manifest" }), byte_size: 123 },
      { kind: "engine_bundle", path: "evidence/engine_evidence.tar.zst", mime_type: "application/zstd",
        sha256: createHash("sha256").update(rawBytes).digest("hex"), byte_size: rawBytes.length },
    ],
  } : null;
  const attemptIds: string[] = [];
  for (const point of [...points, ...(raw ? [raw] : [])]) {
    const attemptId = randomUUID(), resultId = randomUUID();
    attemptIds.push(attemptId);
    await db.execute(sql`INSERT INTO results(id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,sim_job_id,engine_job_id,
        engine_case_slug,status,source,regime,converged)
      SELECT ${resultId}::uuid,airfoil_id,bc_id,simulation_preset_revision_id,${point.aoa_deg},${executionId}::uuid,${executionId},
        ${point.case_slug},'failed','solved','rans',false FROM result_attempts WHERE id=${templateAttempt}::uuid`);
    await db.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
        sim_job_id,engine_job_id,engine_case_slug,status,source,regime,converged,valid_for_polar,error)
      SELECT ${attemptId}::uuid,${resultId}::uuid,airfoil_id,bc_id,simulation_preset_revision_id,${point.aoa_deg},
        ${executionId}::uuid,${executionId},${point.case_slug},'failed','solved','rans',false,false,${point.error}
      FROM result_attempts WHERE id=${templateAttempt}::uuid`);
    await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
      SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,${point.aoa_deg},
        ${point === raw ? "fulfilled" : "active"}::sync_promise_status
      FROM result_attempts WHERE id=${attemptId}::uuid`);
  }
  const stop = { ...stopped.stopProof!, job_id: executionId };
  await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
    VALUES(${executionId}::uuid,${executionId},${envelope.scope.epochId}::uuid,${JSON.stringify(stop)}::jsonb,
      ${analysisContentHash(stop)},${stop.observed_at}::timestamptz)`);
  // GOE63 repeats eight failures from sequence 8. GOE415 first observes its
  // three failures separately at 3/4/5, then delivers them together at 8.
  const originals = options.originals ?? points.map((_, index) => shape.first + (shape.points === 3 ? index : 0));
  expect(originals).toHaveLength(points.length);
  expect(Math.min(...originals)).toBe(shape.first);
  const lastSequence = shape.first + shape.gap;
  const deliveries = options.deliveries ?? points.map(() => shape.delivery);
  expect(deliveries).toHaveLength(points.length);
  const occurrences = new Set([...originals, ...deliveries, lastSequence,
    ...(options.repeats ?? (shape.first === 8 ? [9, 10, 13, 16, 18] : [8, 10, 12, 15, 16]))]);
  const physicalCase = { chord: envelope.request.chord_lengths![0]!, speed: envelope.request.speeds![0]!, aoa_deg: units[0]!.alpha };
  const budget = options.adjacentFailure ? resolveSolverCaseAllocations(envelope.request.resources,
    units.map(unit => ({ ...physicalCase, aoa_deg: unit.alpha })), 2).get(solverBudgetCaseKey(physicalCase)) : undefined;
  const reports: ReturnType<typeof validateProgressiveRemoteReport>[] = [];
  for (let sequence = 1; sequence <= lastSequence; sequence++) {
    const final = sequence === lastSequence;
    const failed = final || Boolean(options.adjacentFailure && sequence === lastSequence - 1);
    const count = originals.filter(first => first <= sequence).length;
    const sealed = validateProgressiveRemoteReport({
      ...running, executionId, promiseId, assignmentSignature: envelope.contentSignature, sequence,
      status: { ...running.status, job_id: executionId, total_cases: caseCount, completed_cases: count + Number(Boolean(raw)),
        started_at: "2026-11-10T10:00:00Z", state: failed ? "failed" : "running",
        ...(options.adjacentFailure && failed ? {
          active_solver: options.adjacentFailure === "active-solver" ? "simpleFoam" : null,
          active_pids: options.adjacentFailure === "active-pids" ? [12345] : [],
          solver_budget_progress: { version: 1, job_id: executionId, observed_at: "2026-11-10T10:30:00Z",
            cases: [{ ...physicalCase, solver_active_seconds: 1, limit_seconds: budget!,
              solver_running: options.adjacentFailure === "running-budget" }] },
        } : {}) },
      result: (raw && sequence === 1) || (count && occurrences.has(sequence)) ? {
        ...running.result!, job_id: executionId, state: failed ? "failed" : "running",
        polars: [{ ...running.result!.polars[0]!, points: [], attempts: [...points.slice(0, count), ...(raw ? [raw] : [])] }],
      } : null,
      stopProof: final ? stop : null,
    }, envelope);
    reports.push(sealed);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
      VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb,
        ${unacknowledged.has(sequence) ? sql`NULL` : sql`clock_timestamp()`})`);
    if (!sealed.report.result) continue;
    await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
      VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature})`);
    for (const source of progressiveReportedPointSources(sealed.report.result))
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,${sequence},${attemptIds[source.point.aoa_deg]}::uuid,${source.contentSignature})`);
  }
  const receipts: ProgressiveRemoteDiagnosticReceipt[] = [];
  for (const [index, original] of originals.entries()) {
    const first = reports[original - 1]!;
    const source = progressiveReportedPointSources(first.report.result!).find(source => source.point.aoa_deg === index)!;
    const receipt = { kind: "retained-progressive-diagnostic", version: 2, failureKind: "infrastructure",
      executionId, sequence: original, pointContentSignature: source.contentSignature,
      reportContentSignature: first.contentSignature, receivedAt: "2026-11-10T10:01:00Z" } satisfies ProgressiveRemoteDiagnosticReceipt;
    receipts.push(receipt);
    const payload = progressiveRemotePointProjection({ ...source, envelope, report: first.report }).evidencePayload;
    await db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb WHERE id=${attemptIds[index]}::uuid`);
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${executionId}::uuid,${deliveries[index]!},${attemptIds[index]}::uuid,${source.contentSignature},${JSON.stringify(receipt)}::jsonb)`);
  }
  if (raw) {
    const first = reports[0]!;
    const source = progressiveReportedPointSources(first.report.result!)[0]!;
    expect(source.point.aoa_deg).toBe(raw.aoa_deg);
    const attempt = attemptIds[shape.points]!;
    const [row] = await db.execute(sql`SELECT result_id FROM result_attempts WHERE id=${attempt}::uuid`);
    const result = String(row!.result_id), brokeredUploadId = randomUUID();
    const canonical = { resultId: randomUUID(), resultAttemptId: randomUUID(), artifactId: randomUUID(), archiveId: randomUUID() };
    const payload = progressiveRemotePointProjection({ ...source, envelope, report: first.report }).evidencePayload;
    await db.execute(sql`UPDATE result_attempts SET cl=${raw.cl},cd=${raw.cd},cm=${raw.cm},evidence_payload=${JSON.stringify(payload)}::jsonb
      WHERE id=${attempt}::uuid`);
    await db.execute(sql`INSERT INTO force_history(result_id,result_attempt_id,t,cl,cd,cm)
      VALUES(${result}::uuid,${attempt}::uuid,${JSON.stringify(raw.force_history.t)}::jsonb,
        ${JSON.stringify(raw.force_history.cl)}::jsonb,${JSON.stringify(raw.force_history.cd)}::jsonb,${JSON.stringify(raw.force_history.cm)}::jsonb)`);
    for (const artifact of raw.evidence_artifacts)
      await db.execute(sql`INSERT INTO solver_evidence_artifacts
        (result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,kind,storage_key,mime_type,sha256,byte_size)
        SELECT ${result}::uuid,id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,${artifact.kind},
          ${`jobs/${executionId}/cases/${raw.case_slug}/${artifact.path}`},${artifact.mime_type},${artifact.sha256},${artifact.byte_size}
        FROM result_attempts WHERE id=${attempt}::uuid`);
    const receipt = { kind: "retained-progressive-attempt", version: 1, executionId, sequence: 1,
      pointContentSignature: source.contentSignature, resultId: canonical.resultId, resultAttemptId: canonical.resultAttemptId,
      remoteResultId: result, remoteResultAttemptId: attempt, storageOnly: true, receivedAt: "2026-11-10T10:01:00Z" };
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${executionId}::uuid,1,${attempt}::uuid,${source.contentSignature},${JSON.stringify(receipt)}::jsonb)`);
    const custody: ProgressiveEvidenceCustodyReceipt = {
      schemaVersion: 1, kind: "hub-progressive-evidence-custody", brokeredUploadId, canonical, boundAt: receipt.receivedAt,
      source: { solverId: envelope.solverId, promiseId, engineJobId: executionId, aoaDeg: raw.aoa_deg,
        engineCaseSlug: raw.case_slug, remoteResultId: result, remoteResultAttemptId: attempt,
        progressiveEvidence: { sequence: 1, reportContentSignature: first.contentSignature, pointContentSignature: source.contentSignature } },
      remote: { bucket: "fixture-bucket", objectKey: `${executionId}/raw`, generation: "123456", crc32c: "AAAAAA==",
        storedSha256: raw.evidence_artifacts[1]!.sha256, storedByteSize: rawBytes.length,
        tarSha256: "e".repeat(64), tarByteSize: 1024, manifestSha256: raw.evidence_artifacts[0]!.sha256,
        manifestByteSize: 123, zstdLevel: 3, bundledFileCount: 2 },
    };
    await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
      VALUES(${executionId}::uuid,${source.contentSignature},${brokeredUploadId}::uuid,
        ${JSON.stringify(signProgressiveEvidenceCustodyReceipt(custody, authToken))}::jsonb)`);
  }
  const last = reports.at(-1)!;
  const terminal = { sequence: lastSequence, signature: last.contentSignature, stopSignature: analysisContentHash(stop) };
  const rollback = new Error("restore independent long diagnostic snapshot");
  const fork = async (operation: (connection: DB) => Promise<void>) => {
    try {
      await db.transaction(async transaction => {
        await operation(transaction as unknown as DB);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  };
  const snapshot = () => db.execute(sql`SELECT to_jsonb(p) AS promise,to_jsonb(j) AS job,
    (SELECT jsonb_agg(to_jsonb(i)) FROM progressive_worker_submission_intents i WHERE i.sim_job_id=j.id) AS intent,
    (SELECT jsonb_agg(to_jsonb(s)) FROM progressive_cfd_execution_stops s WHERE s.sim_job_id=j.id) AS stop,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=j.id) AS attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=j.id) AS results,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_worker_reports r WHERE r.sim_job_id=j.id) AS reports,
    (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.sequence) FROM progressive_worker_evidence_receipts e WHERE e.sim_job_id=j.id) AS staging,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.sequence,a.result_attempt_id) FROM progressive_worker_evidence_attempts a WHERE a.sim_job_id=j.id) AS links,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id) AS receipts,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE a.sim_job_id=j.id) AS artifacts,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.id) FROM force_history h JOIN result_attempts a ON a.id=h.result_attempt_id WHERE a.sim_job_id=j.id) AS histories,
    (SELECT jsonb_agg(to_jsonb(ar) ORDER BY ar.point_content_signature) FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=j.id) AS custody,
    (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.aoa_deg) FROM sync_sweep_promise_points point WHERE point.promise_id=p.id) AS points
    FROM sync_sweep_promises p JOIN sim_jobs j ON j.id=${executionId}::uuid WHERE p.id=${promiseId}::uuid`);
  const noFetch = async () => { throw new Error("Unproved diagnostics must block before the hub read"); };
  // Start pending, then use the real acknowledgement path. Acknowledgements
  // are immutable once written, including at the two joins and the prefix.
  for (const sequence of unacknowledged) {
    const pending = await snapshot();
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode, fetcher: noFetch })).outcome).toBe("unsettled");
    expect(await snapshot()).toEqual(pending);
    await acknowledgeProgressiveWorkerReport(db, { executionId, solverId: envelope.solverId,
      sequence, contentSignature: reports[sequence - 1]!.contentSignature });
  }
  const before = await snapshot();
  if (options.adjacentFailure) {
    expect(reports[7]!.report.status).toMatchObject({ state: "running", completed_cases: 7, total_cases: 8 });
    const [observed] = await db.execute(sql`SELECT
      early.report->'status'=last.report->'status' AS same_status,
      early.report->'result'=last.report->'result' AS same_result,
      early.stopped_engine_job_id IS NULL AND early.report->'stopProof'='null'::jsonb AS not_stopped,
      last.stopped_engine_job_id=${executionId} AND last.report#>>'{stopProof,fence}'='terminal_result' AS real_stop,
      early.acknowledged_at IS NOT NULL AND last.acknowledged_at IS NOT NULL
        AND staged_early.content_signature=early.content_signature AND staged_last.content_signature=last.content_signature AS staged,
      (SELECT count(*)::int FROM progressive_worker_evidence_attempts link
        WHERE link.sim_job_id=early.sim_job_id AND link.sequence=early.sequence) AS early_points,
      (SELECT count(*)::int FROM progressive_worker_evidence_attempts link
        WHERE link.sim_job_id=last.sim_job_id AND link.sequence=last.sequence) AS last_points,
      (SELECT jsonb_agg(jsonb_build_array(link.result_attempt_id,link.point_content_signature) ORDER BY link.result_attempt_id)
        FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=early.sim_job_id AND link.sequence=early.sequence)=
      (SELECT jsonb_agg(jsonb_build_array(link.result_attempt_id,link.point_content_signature) ORDER BY link.result_attempt_id)
        FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=last.sim_job_id AND link.sequence=last.sequence) AS same_points
      FROM progressive_worker_reports early JOIN progressive_worker_reports last ON last.sim_job_id=early.sim_job_id
      JOIN progressive_worker_evidence_receipts staged_early ON (staged_early.sim_job_id,staged_early.sequence)=(early.sim_job_id,early.sequence)
      JOIN progressive_worker_evidence_receipts staged_last ON (staged_last.sim_job_id,staged_last.sequence)=(last.sim_job_id,last.sequence)
      WHERE early.sim_job_id=${executionId}::uuid AND early.sequence=${lastSequence - 1} AND last.sequence=${lastSequence}`);
    expect(observed).toEqual({ same_status: true, same_result: true, not_stopped: true, real_stop: true,
      staged: true, early_points: 8, last_points: 8, same_points: true });
    expect(reports[lastSequence - 2]!.report.status).toMatchObject({ state: "failed", completed_cases: 8, total_cases: 8 });
  }
  const unchangedOwnership = async (connection: DB) => {
    const [current] = await connection.execute(sql`SELECT to_jsonb(p) AS promise,
      (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.aoa_deg) FROM sync_sweep_promise_points point WHERE point.promise_id=p.id) AS points
      FROM sync_sweep_promises p WHERE p.id=${promiseId}::uuid`);
    expect(current).toEqual({ promise: before[0]!.promise, points: before[0]!.points });
  };
  const firstOccurrenceOnly = deliveries.every((delivery, index) => delivery === originals[index]);
  const online = await readTerminalDiagnostics(db, executionId, envelope, terminal);
  if (options.complete) {
    // Mixed first/delivered sequences must preserve the exact eligibility of
    // every existing lane, including their different first-occurrence rules.
    for (const [proof, limit, throughStop, priorMode] of [
      [online, 8, false, {}],
      [await readLongTerminalDiagnostics(db, executionId, envelope, terminal, promiseId), 16, false, { longDiagnosticChain: true }],
      [await readExtendedTerminalDiagnostics(db, executionId, envelope, terminal, promiseId), 32, true, { extendedDiagnosticChain: true }],
    ] as const) {
      const expected = attemptIds.slice(0, points.length).filter((_, index) => !options.adjacentFailure &&
        deliveries[index]! - originals[index]! <= limit &&
        ((!throughStop && deliveries[index] === originals[index]) || lastSequence - originals[index]! <= limit));
      expect(proof.pins.map(pin => pin.attempt).sort()).toEqual([...expected].sort());
      if (expected.length !== points.length) {
        expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...priorMode, fetcher: noFetch })).outcome)
          .toBe("unsettled");
        expect(await snapshot()).toEqual(before);
      }
    }
  } else if (firstOccurrenceOnly) expect(online.pins).toHaveLength(points.length);
  else {
    expect(online).toEqual({ pins: [], signature: null });
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, fetcher: noFetch })).outcome).toBe("unsettled");
  }
  if (options.extended && shape.gap > 16 && !firstOccurrenceOnly) {
    expect(await readLongTerminalDiagnostics(db, executionId, envelope, terminal, promiseId))
      .toEqual({ pins: [], signature: null });
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, longDiagnosticChain: true, fetcher: noFetch })).outcome)
      .toBe("unsettled");
  }
  if (options.adjacentFailure && options.adjacentFailure !== "quiet") {
    // Both reports really carry the same status/result, but an active process
    // or live measured solver must independently reject the exception.
    expect(await readMaintenance(db, executionId, envelope, terminal, promiseId)).toEqual({ pins: [], signature: null });
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode, fetcher: noFetch })).outcome).toBe("unsettled");
    expect(await snapshot()).toEqual(before);
    return;
  }
  if (shape.gap > maxDistance) {
    let reads = 0;
    const dialect = new PgDialect();
    const counted = new Proxy(db, { get(target, property) {
      if (property === "execute") return (query: SQL) => {
        if (dialect.sqlToQuery(query).sql.includes(" AS original")) reads++;
        return target.execute(query);
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    expect(await readMaintenance(counted, executionId, envelope, terminal, promiseId)).toEqual({ pins: [], signature: null });
    expect(reads).toBe(shape.delivery - shape.first > maxDistance ? 0 : new Set([...originals, ...deliveries]).size);
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode, fetcher: noFetch })).outcome).toBe("unsettled");
    expect(await snapshot()).toEqual(before);
    return;
  }
  let hub!: NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>>;
  await fork(async connection => {
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${executionId}::uuid,${promiseId}::uuid,${envelope.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    for (const sealed of reports) {
      await connection.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${executionId}::uuid,${sealed.report.sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb)`);
      await indexProgressiveRemoteReport(connection, { report: sealed.report, reportContentSignature: sealed.contentSignature });
    }
    for (const receipt of receipts)
      await connection.execute(sql`INSERT INTO progressive_remote_diagnostic_receipts(sim_job_id,sequence,point_content_signature,receipt)
        VALUES(${executionId}::uuid,${receipt.sequence},${receipt.pointContentSignature},${JSON.stringify(receipt)}::jsonb)`);
    hub = (await readProgressiveRemoteAssignment(connection, { solverId: envelope.solverId, executionId }))!;
  });
  const run = (connection = db, preview = false, remote: unknown = hub, beforeReply?: () => Promise<void>) =>
    reconcileTerminalProgressiveMirror(connection, { promiseId, ...mode, preview,
      fetcher: async (input, init) => {
        expect(String(input)).toBe(base + "/progressive-executions/" + executionId);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(authToken);
        await beforeReply?.();
        return Response.json({ assignment: remote });
      } });
  const dialect = new PgDialect();
  const sequences = new Set<number>();
  let proofReads = 0;
  const counted = new Proxy(db, { get(target, property) {
    if (property === "execute") return (query: SQL) => {
      const statement = dialect.sqlToQuery(query);
      if (statement.sql.includes(" AS original")) {
        proofReads++;
        const sequence = statement.params.find(value => typeof value === "number");
        if (typeof sequence !== "number") throw new Error("Diagnostic report query must identify its sequence");
        sequences.add(sequence);
      }
      return target.execute(query);
    };
    const value = Reflect.get(target, property);
    return typeof value === "function" ? value.bind(target) : value;
  } });
  const proved = await readMaintenance(counted, executionId, envelope, terminal, promiseId);
  expect(proved.pins).toHaveLength(points.length);
  expect(proved.signature).toBe(hub.terminalReceipt?.diagnosticReceiptSetSignature);
  expect(proofReads).toBe(lastSequence - shape.first + 1);
  expect(proofReads).toBe(sequences.size);
  expect(proofReads).toBeLessThanOrEqual(64);
  for (const pin of proved.pins) {
    const receipt = receipts.find(receipt => receipt.pointContentSignature === pin.point);
    if (!receipt) throw new Error("Diagnostic proof must match an expected receipt");
    expect(pin.receipt).toEqual(receipt);
    const original = receipt.sequence;
    expect(pin.reports.map(report => report.sequence)).toEqual(Array.from({ length: lastSequence - original + 1 }, (_, index) => original + index));
  }
  expect(await run(db, true)).toMatchObject({ outcome: "eligible", reports: lastSequence, diagnosticReceipts: points.length,
    assignmentSignature: envelope.contentSignature, reportSignature: last.contentSignature, stopProofSignature: terminal.stopSignature });
  expect(await snapshot()).toEqual(before);
  if (firstOccurrenceOnly) {
    // The operator lane validates through the stop for direct deliveries too.
    // The existing lanes deliberately keep their original first-occurrence rule.
    expect((await readLongTerminalDiagnostics(db, executionId, envelope, terminal, promiseId)).pins).toHaveLength(points.length);
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, preview: true,
      fetcher: async () => Response.json({ assignment: hub }) })).outcome).toBe("eligible");
    for (const sequence of [shape.first + 8, shape.first + 9, lastSequence]) {
      const altered = new Proxy(db, { get(target, property) {
        if (property === "execute") return async (query: SQL) => {
          const rows = await target.execute(query);
          if (!dialect.sqlToQuery(query).sql.includes(" AS original")) return rows;
          return rows.map(row => (row.original as ProgressiveRemoteReport).sequence === sequence
            ? { ...row, content_signature: "0".repeat(64) } : row);
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      expect(await readMaintenance(altered, executionId, envelope, terminal, promiseId)).toEqual({ pins: [], signature: null });
      expect((await reconcileTerminalProgressiveMirror(altered, { promiseId, ...mode, fetcher: noFetch })).outcome).toBe("unsettled");
    }
  }
  if ((shape.first === 3 && shape.gap === 13) || (options.extended && shape.gap === 21 && shape.points === 8) ||
    (options.complete && options.originals && shape.points === 8 && !options.adjacentFailure)) {
    // Admission cannot turn either an ordinary or a named background pass into
    // the operator lane. A mismatched local identity also fails before reads.
    await expect(reconcileTerminalProgressiveMirror(db, { ...mode, fetcher: noFetch }))
      .rejects.toThrow("one explicit maintenance promise ID");
    await expect(reconcileTerminalProgressiveMirror(db, { promiseId, bounded: true, ...mode, fetcher: noFetch }))
      .rejects.toThrow("outside background passes");
    if (options.extended || options.complete) {
      const combinations = [
        { longDiagnosticChain: true, extendedDiagnosticChain: true },
        ...(options.complete ? [
          { longDiagnosticChain: true, completeDiagnosticChain: true },
          { extendedDiagnosticChain: true, completeDiagnosticChain: true },
          { longDiagnosticChain: true, extendedDiagnosticChain: true, completeDiagnosticChain: true },
        ] : []),
      ];
      for (const preview of [true, false]) {
        for (const combination of combinations)
          await expect(reconcileTerminalProgressiveMirror(db, { promiseId, preview, ...combination, fetcher: noFetch }))
            .rejects.toThrow("cannot be combined");
        if (options.complete) {
          await expect(reconcileTerminalProgressiveMirror(db, { preview, ...mode, fetcher: noFetch }))
            .rejects.toThrow("one explicit maintenance promise ID");
          await expect(reconcileTerminalProgressiveMirror(db, { promiseId, preview, bounded: true, ...mode, fetcher: noFetch }))
            .rejects.toThrow("outside background passes");
        }
      }
      await expect(reconcileTerminalProgressiveMirror(db, { promiseId: "arbitrary-job-name", ...mode, fetcher: noFetch }))
        .rejects.toThrow("Invalid progressive promise ID");
    }
    await expect(readMaintenance(db, executionId, envelope, terminal, randomUUID()))
      .rejects.toThrow("exact local promise and execution");
    await expect(readMaintenance(db, randomUUID(), envelope, terminal, promiseId))
      .rejects.toThrow("exact local promise and execution");
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId: randomUUID(), ...mode, fetcher: noFetch })).outcome)
      .toBe("no-candidate");
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, bounded: true,
      fetcher: async () => Response.json({ assignment: hub }) })).outcome).toBe("unsettled");
    for (const invalid of [
      { ...terminal, sequence: terminal.sequence + 1 },
      { ...terminal, signature: "0".repeat(64) },
      { ...terminal, stopSignature: "0".repeat(64) },
    ]) expect((await readMaintenance(db, executionId, envelope, invalid, promiseId)).pins).toHaveLength(0);
    for (const remote of [
      { ...hub, executionStopped: false },
      { ...hub, receivedSequence: hub.receivedSequence + 1 },
      { ...hub, promise: { ...hub.promise, id: randomUUID() } },
      { ...hub, terminalReceipt: { ...hub.terminalReceipt, reportSignature: "0".repeat(64) } },
      { ...hub, terminalReceipt: { ...hub.terminalReceipt, stopProofSignature: "0".repeat(64) } },
      { ...hub, terminalReceipt: { ...hub.terminalReceipt, diagnosticReceiptSetSignature: "0".repeat(64) } },
    ]) expect((await run(db, false, remote)).outcome).toBe("no-terminal-proof");
    for (const status of [403, 404, 503])
      expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode,
        fetcher: async () => new Response(null, { status }) })).outcome).toBe("no-terminal-proof");
    if (options.extended || options.complete) {
      for (const afterProof of [false, true]) await fork(async connection => {
        const claim = () => connection.execute(sql`INSERT INTO sync_remote_result_deliveries
          (promise_id,sim_job_id,result_id,result_attempt_id,aoa_deg,generation_key,state,claim_token,claimed_at,claim_expires_at)
          SELECT ${promiseId}::uuid,${executionId}::uuid,result_id,id,aoa_deg,${randomUUID()},'pushing',gen_random_uuid(),
            clock_timestamp(),clock_timestamp()+interval '1 hour' FROM result_attempts WHERE id=${attemptIds[0]}::uuid`);
        if (!afterProof) await claim();
        expect((await run(connection, false, hub, afterProof ? async () => { await claim(); } : undefined)).outcome)
          .toBe(afterProof ? "changed" : "unsettled");
        await unchangedOwnership(connection);
      });
      for (const change of [
        sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`,
        sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
          WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${executionId}::uuid`,
      ]) await fork(async connection => {
        await connection.execute(change);
        expect((await run(connection)).outcome).toBe("no-candidate");
        await unchangedOwnership(connection);
      });
    }
    // Every sequence on both sides of the eight-step boundary must be read and
    // authenticated. Fault injection changes only returned reads, never the
    // immutable source rows or constraints used by the acceptance transaction.
    // Exercise the new mixed history at its original/delivery joins and stop
    // without multiplying the full existing fault matrix by 43 reports.
    const completeFaults = new Map<number, readonly string[]>(options.complete ? [
      [shape.first, ["signature", "association"]],
      [shape.first + 8, ["missing", "body"]],
      [originals[3]!, ["payload", "assignment"]],
      [deliveries[3]!, ["staging", "projection"]],
      [deliveries[3]! + 1, ["progress", "status engine"]],
      [originals[6]!, ["restart", "result job"]],
      [lastSequence, ["missing", "signature", "association"]],
    ] : []);
    const faultSequences = options.complete ? [...completeFaults.keys()] : options.extended
      ? [shape.first, ...[8, 16].flatMap(offset => [offset - 1, offset, offset + 1].map(n => shape.first + n)), lastSequence - 1, lastSequence]
      : Array.from({ length: lastSequence - shape.first + 1 }, (_, index) => shape.first + index);
    for (const sequence of faultSequences) {
      for (const fault of ["missing", "body", "signature", "staging", "progress", "restart",
        "projection", "status engine", "mesh projection", ...(options.extended || options.complete
          ? ["assignment", "execution", "promise", "solver", "status job", "result job", "association", "payload"] as const
          : [])] as const) {
        if (options.complete && !completeFaults.get(sequence)!.includes(fault)) continue;
        if (fault === "progress" && sequence === shape.first) continue;
        if ((fault === "projection" || fault === "mesh projection") && !reports[sequence - 1]!.report.result) continue;
        if (["result job", "association", "payload"].includes(fault) && !reports[sequence - 1]!.report.result) continue;
        const altered = new Proxy(db, { get(target, property) {
          if (property === "execute") return async (query: SQL) => {
            const rows = await target.execute(query);
            if (!dialect.sqlToQuery(query).sql.includes(" AS original")) return rows;
            return rows.flatMap(row => {
              const original = row.original as ProgressiveRemoteReport;
              if (original.sequence !== sequence) return [row];
              if (fault === "missing") return [];
              if (fault === "signature") return [{ ...row, content_signature: "0".repeat(64) }];
              if (fault === "staging") return [{ ...row, staged_signature: "0".repeat(64) }];
              if (fault === "association") return [{ ...row, associations: [] }];
              const changed = structuredClone(original);
              if (fault === "body") {
                changed.status.message = "changed original signed bytes";
                return [{ ...row, original: changed }];
              }
              if (fault === "progress") changed.status.completed_cases = 0;
              else if (fault === "assignment") changed.assignmentSignature = "0".repeat(64);
              else if (fault === "execution") changed.executionId = randomUUID();
              else if (fault === "promise") changed.promiseId = randomUUID();
              else if (fault === "solver") changed.solverId = randomUUID();
              else if (fault === "status job") changed.status.job_id = randomUUID();
              else if (fault === "result job") changed.result!.job_id = randomUUID();
              else if (fault === "payload") changed.result!.polars[0]!.attempts![0]!.error = "changed repeated evidence";
              else if (fault === "projection") changed.result!.engine = { ...changed.result!.engine!, source_revision: "different-source" };
              else if (fault === "status engine") changed.status.engine = { ...changed.status.engine!, source_revision: "different-status-source" };
              else if (fault === "mesh projection") changed.result!.mesh_recovery_version = (changed.result!.mesh_recovery_version ?? 0) + 1;
              else changed.status.started_at = "2026-11-10T11:00:00Z";
              const signature = analysisContentHash(changed);
              return [{ ...row, original: changed, content_signature: signature,
                staged_signature: row.staged_signature == null ? null : signature }];
            });
          };
          const value = Reflect.get(target, property);
          return typeof value === "function" ? value.bind(target) : value;
        } });
        expect((await reconcileTerminalProgressiveMirror(altered, { promiseId, ...mode, fetcher: noFetch })).outcome)
          .toBe("unsettled");
      }
      await fork(async connection => {
        expect((await run(connection, false, hub, async () => {
          await connection.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=acknowledged_at
            WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
        })).outcome).toBe("changed");
        await unchangedOwnership(connection);
      });
    }
    // Staging must remain identical in physical generation, including the
    // unstaged empty heartbeat at the join and the repeat after that join.
    for (const sequence of (options.complete
      ? [shape.first + 8, shape.first + 9, deliveries[3]!, deliveries[3]! + 1, lastSequence]
      : options.extended
      ? [shape.first + 8, shape.first + 9, shape.first + 16, shape.first + 17]
      : [shape.first + 8, shape.first + 9])) {
      const sealed = reports[sequence - 1]!;
      if (!sealed.report.result) {
        await fork(async connection => {
          expect((await run(connection, false, hub, async () => {
            await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
              VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature})`);
          })).outcome).toBe("changed");
          await unchangedOwnership(connection);
        });
      } else for (const table of ["progressive_worker_evidence_receipts", "progressive_worker_evidence_attempts"] as const) {
        await fork(async connection => {
          const change = async () => {
            const staging = await connection.execute(sql`SELECT * FROM progressive_worker_evidence_receipts
              WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
            const links = await connection.execute(sql`SELECT * FROM progressive_worker_evidence_attempts
              WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
            await connection.execute(sql`DELETE FROM ${sql.identifier(table)} WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
            if (table === "progressive_worker_evidence_receipts")
              await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts
                SELECT * FROM jsonb_populate_recordset(NULL::progressive_worker_evidence_receipts,${JSON.stringify(staging)}::jsonb)`);
            await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts
              SELECT * FROM jsonb_populate_recordset(NULL::progressive_worker_evidence_attempts,${JSON.stringify(links)}::jsonb)`);
          };
          expect((await run(connection, false, hub, change)).outcome).toBe("changed");
          await unchangedOwnership(connection);
        });
      }
    }
    await fork(async connection => {
      await connection.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${executionId}::uuid
        AND sequence=${lastSequence} AND result_attempt_id=${attemptIds[0]}::uuid`);
      expect((await run(connection)).outcome).toBe("unsettled");
      await unchangedOwnership(connection);
    });
    await fork(async connection => {
      // 0122 forbids changing this token. Keep that real database guarantee
      // separate from the reconciler's stale-observation rejection below.
      await expect(connection.transaction(async transaction => {
        await transaction.execute(sql`UPDATE progressive_worker_submission_intents SET token=gen_random_uuid()
          WHERE sim_job_id=${executionId}::uuid`);
      })).rejects.toMatchObject({ code: "P0001", message: "progressive artifacts and sealed scope are immutable" });
      await unchangedOwnership(connection);
    });
    await fork(async connection => {
      // Rebind a stale token only at the final ownership write, after the real
      // preflight and hub read. All database rows and other predicates stay real.
      const intentToken = (before[0]!.intent as Array<{ token: string }>)[0]!.token;
      let bindingChecks = 0, hubReads = 0;
      const altered = new Proxy(connection, { get(target, property) {
        if (property === "transaction") return (operation: (transaction: DB) => Promise<unknown>) =>
          target.transaction(transaction => operation(new Proxy(transaction, { get(tx, key) {
            if (key === "execute") return (query: SQL) => {
              const statement = dialect.sqlToQuery(query);
              if (!statement.sql.includes("UPDATE sync_sweep_promises")) return tx.execute(query);
              const binding = /i\.token IS NOT DISTINCT FROM \$(\d+)::uuid/.exec(statement.sql);
              if (!binding) throw new Error("Ownership write must bind the observed submission token");
              const index = Number(binding[1]) - 1;
              expect(statement.params[index]).toBe(intentToken);
              const parameters = [...statement.params];
              parameters[index] = randomUUID();
              bindingChecks++;
              const rebound = sql.join(statement.sql.split(/(\$\d+)/).map(part => {
                const parameter = /^\$(\d+)$/.exec(part);
                return parameter ? sql`${parameters[Number(parameter[1]) - 1]}` : sql.raw(part);
              }), sql``);
              expect(dialect.sqlToQuery(rebound)).toEqual({ ...statement, params: parameters });
              return tx.execute(rebound);
            };
            const value = Reflect.get(tx, key);
            return typeof value === "function" ? value.bind(tx) : value;
          } }) as unknown as DB));
        const value = Reflect.get(target, property);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      expect((await run(altered, false, hub, async () => { hubReads++; })).outcome).toBe("changed");
      expect(hubReads).toBe(1);
      expect(bindingChecks).toBe(1);
      await unchangedOwnership(connection);
    });
    // The global read budget is shared even when many different anchors are
    // absent. A null result still consumes one of the 64 unique reads.
    let reads = 0;
    const exhausted = new Proxy(db, { get(target, property) {
      if (property === "execute") return async (query: SQL) => {
        const text = dialect.sqlToQuery(query).sql;
        if (text.includes(" AS original")) reads++;
        const rows = await target.execute(query);
        if (!text.includes(" AS receipt_sha")) return rows;
        return Array.from({ length: 65 }, (_, index) => ({ ...rows[0]!, sequence: 1000 + index,
          receipt: { ...receipts[0], sequence: 1000 + index } }));
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    expect(await readMaintenance(exhausted, executionId, envelope, terminal, promiseId)).toEqual({ pins: [], signature: null });
    expect(reads).toBe(64);
    // Crash between the two ownership updates must roll back both. Retrying
    // starts from signed sources again; no durable cursor or partial proof.
    const failure = new Error("interrupted before point ownership update");
    const interrupted = new Proxy(db, { get(target, property) {
      if (property === "transaction") return (operation: (transaction: DB) => Promise<unknown>) =>
        target.transaction(transaction => operation(new Proxy(transaction, { get(tx, key) {
          if (key === "execute") return (query: SQL) => {
            if (dialect.sqlToQuery(query).sql.includes("UPDATE sync_sweep_promise_points")) throw failure;
            return tx.execute(query);
          };
          const value = Reflect.get(tx, key);
          return typeof value === "function" ? value.bind(tx) : value;
        } }) as unknown as DB));
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    await expect(run(interrupted)).rejects.toBe(failure);
    expect(await snapshot()).toEqual(before);
  }
  if (options.adjacentFailure === "quiet") {
    const penultimate = lastSequence - 1;
    // Keep the real sealed rows and constraints intact. Authenticate modified
    // read observations so a refusal cannot depend solely on a stale checksum.
    for (const [sequence, fault] of [
      [penultimate, "missing"], [lastSequence, "missing"],
      [penultimate, "staging"], [lastSequence, "staging"],
      [penultimate, "association"], [lastSequence, "association"],
      [penultimate, "stop"], [penultimate - 1, "earlier-terminal"],
      [penultimate, "cancelled"], [penultimate, "running-result"],
      [penultimate, "progress"], [penultimate, "time"],
      [penultimate, "status-engine"], [penultimate, "result-engine"],
      [penultimate, "result-order"], [penultimate, "stopped-marker"],
      [lastSequence, "no-stop"], [lastSequence, "cancel-fence"],
    ] as const) {
      let alteredTerminal = terminal;
      const altered = new Proxy(db, { get(target, property) {
        if (property === "execute") return async (query: SQL) => {
          const rows = await target.execute(query);
          if (!dialect.sqlToQuery(query).sql.includes(" AS original")) return rows;
          return rows.flatMap(row => {
            const original = row.original as ProgressiveRemoteReport;
            if (original.sequence !== sequence) return [row];
            if (fault === "missing") return [];
            if (fault === "staging") return [{ ...row, staged_signature: null, staged_version: null }];
            if (fault === "association") return [{ ...row, associations: [] }];
            if (fault === "stopped-marker") return [{ ...row, stopped_engine_job_id: executionId }];
            const changed = structuredClone(original);
            if (fault === "stop") changed.stopProof = stop;
            else if (fault === "earlier-terminal") {
              changed.status.state = "failed";
              changed.result!.state = "failed";
              changed.status.completed_cases = caseCount;
            } else if (fault === "cancelled") {
              changed.status.state = "cancelled";
              changed.result!.state = "cancelled";
            } else if (fault === "running-result") changed.result!.state = "running";
            else if (fault === "progress") changed.status.completed_cases--;
            else if (fault === "time") changed.status.updated_at = "2026-11-10T12:59:59Z";
            else if (fault === "status-engine") changed.status.engine = { ...changed.status.engine!, source_revision: "different-status" };
            else if (fault === "result-engine") changed.result!.engine = { ...changed.result!.engine!, source_revision: "different-result" };
            else if (fault === "result-order") changed.result!.polars[0]!.attempts!.reverse();
            else if (fault === "no-stop") changed.stopProof = null;
            else changed.stopProof = { ...changed.stopProof!, fence: "cancel_marker" };
            const signature = analysisContentHash(changed);
            if (sequence === lastSequence) alteredTerminal = {
              ...terminal, signature, stopSignature: analysisContentHash(changed.stopProof),
            };
            return [{ ...row, original: changed, content_signature: signature,
              staged_signature: row.staged_signature == null ? null : signature }];
          });
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      // Read once to obtain a self-consistent changed final signature where
      // applicable, then require the fully authenticated variant to fail too.
      // An earlier failure leaves only the last point's shorter chain proved;
      // the complete mirror must still decline without changing ownership.
      const expectedPins = fault === "earlier-terminal" ? 1 : 0;
      expect((await readMaintenance(altered, executionId, envelope, terminal, promiseId)).pins).toHaveLength(expectedPins);
      expect((await readMaintenance(altered, executionId, envelope, alteredTerminal, promiseId)).pins).toHaveLength(expectedPins);
      expect((await reconcileTerminalProgressiveMirror(altered, { promiseId, ...mode, fetcher: noFetch })).outcome).toBe("unsettled");
      expect(await snapshot()).toEqual(before);
    }
    for (const sequence of [penultimate, lastSequence]) await fork(async connection => {
      expect((await run(connection, false, hub, async () => {
        await connection.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=acknowledged_at
          WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
      })).outcome).toBe("changed");
      await unchangedOwnership(connection);
    });
    for (const sequence of [penultimate, lastSequence]) await fork(async connection => {
      expect((await run(connection, false, hub, async () => {
        const tables = ["progressive_worker_evidence_receipts", "progressive_worker_evidence_attempts", "progressive_worker_hub_receipts"] as const;
        const rows: unknown[][] = [];
        for (const table of tables) rows.push((await connection.execute(sql`SELECT to_jsonb(stored) AS row
          FROM ${sql.identifier(table)} stored WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`)).map(row => row.row));
        await connection.execute(sql`DELETE FROM progressive_worker_evidence_receipts
          WHERE sim_job_id=${executionId}::uuid AND sequence=${sequence}`);
        for (const [index, table] of tables.entries())
          await connection.execute(sql`INSERT INTO ${sql.identifier(table)}
            SELECT * FROM jsonb_populate_recordset(NULL::${sql.identifier(table)},${JSON.stringify(rows[index])}::jsonb)`);
        // All stored values and receipts are conserved. Only the immutable
        // physical staging/association generations changed after the hub read.
        expect(await snapshot()).toEqual(before);
      })).outcome).toBe("changed");
      await unchangedOwnership(connection);
    });
  }
  if (raw) {
    expect(before[0]!.artifacts).toHaveLength(2);
    expect(before[0]!.histories).toHaveLength(1);
    expect(before[0]!.custody).toHaveLength(1);
    for (const afterProof of [false, true]) await fork(async connection => {
      const removeCustody = () => connection.execute(sql`DELETE FROM progressive_worker_archive_receipts
        WHERE sim_job_id=${executionId}::uuid`);
      if (!afterProof) await removeCustody();
      expect((await run(connection, false, hub, afterProof ? async () => { await removeCustody(); } : undefined)).outcome)
        .toBe(afterProof ? "changed" : "unsettled");
      await unchangedOwnership(connection);
    });
  }
  expect(await snapshot()).toEqual(before);
  const applied = await run();
  expect(applied).toMatchObject({ outcome: "reconciled", reports: lastSequence, diagnosticReceipts: points.length });
  const [after] = await snapshot();
  const { promise: priorPromise, points: priorPoints, ...priorScience } = before[0]!;
  const { promise: nextPromise, points: nextPoints, ...nextScience } = after!;
  expect(nextScience).toEqual(priorScience);
  expect(nextPromise).toMatchObject({ status: "cancelled", expiresAt: (priorPromise as Record<string, unknown>).expiresAt,
    lastHeartbeatAt: (priorPromise as Record<string, unknown>).lastHeartbeatAt });
  expect(nextPoints).toHaveLength(caseCount);
  expect((nextPoints as Array<Record<string, unknown>>).map(point => point.status))
    .toEqual([...points.map(() => "cancelled"), ...(raw ? ["fulfilled"] : [])]);
  expect(priorPoints).toHaveLength(caseCount);
  const keptAttempts = priorScience.attempts as Array<Record<string, unknown>>;
  expect(keptAttempts).toHaveLength(caseCount);
  expect(priorScience.results).toHaveLength(caseCount);
  expect(keptAttempts.map(attempt => Number(attempt.aoa_deg)).sort((a, b) => a - b)).toEqual(units.map(unit => unit.alpha));
  expect(keptAttempts.every(attempt => attempt.status === "failed" && attempt.valid_for_polar === false && attempt.converged === false)).toBe(true);
  const keptDiagnostics = keptAttempts.filter(attempt => Number(attempt.aoa_deg) < shape.points);
  expect(keptDiagnostics).toHaveLength(points.length);
  expect(keptDiagnostics.every(attempt => attempt.cl === null && attempt.cd === null && attempt.cm === null)).toBe(true);
  if (raw) expect(keptAttempts.find(attempt => Number(attempt.aoa_deg) === raw.aoa_deg))
    .toMatchObject({ cl: raw.cl, cd: raw.cd, cm: raw.cm, valid_for_polar: false, converged: false });
  expect((await run()).outcome).toBe("no-candidate");
}

async function verifySkippedSnapshotStaging(db: DB, parentExecutionId: string, parentPromiseId: string) {
  // Reuse the two independently delivered, accepted cases from the existing
  // completed-result scenario. No solver/evidence fixture is replaced or mocked.
  const jobs = await db.execute(sql`SELECT job.id,job.request_payload->'remoteProgressiveExecution' envelope
    FROM sim_jobs job WHERE job.id<>${parentExecutionId}::uuid AND job.simulation_preset_revision_id=
      (SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${parentExecutionId}::uuid)`);
  expect(jobs).toHaveLength(1);
  const executionId = String(jobs[0].id), envelope = jobs[0].envelope as ProgressiveRemoteExecutionEnvelope;
  const promiseId = envelope.promiseId;
  await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${parentPromiseId}::uuid`);
  await db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseId}::uuid`);
  const originals = await db.execute(sql`SELECT sequence,content_signature,resolve_progressive_report(to_jsonb(r.*)) report
    FROM progressive_worker_reports r WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`);
  const first = await resolveStoredProgressiveReport(db,"worker",originals[0],executionId);
  const terminal = await resolveStoredProgressiveReport(db,"worker",originals[1],executionId);
  let intermediate!: ProgressiveRemoteReport;
  for (let sequence=3;sequence<=63;sequence++) {
    const report = structuredClone(sequence===63 ? terminal : first);
    report.sequence=sequence;
    if (sequence===15) {
      report.result!.polars[0].points.reverse();
      intermediate=report;
    } else if (sequence!==63) report.result=null; // Genuine status-only heartbeats.
    const valid = validateProgressiveRemoteReport(report,envelope);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,created_at)
      VALUES(${executionId}::uuid,${sequence},${valid.contentSignature},${JSON.stringify(valid.report)}::jsonb,clock_timestamp())`);
    await acknowledgeProgressiveWorkerReport(db,{ executionId,solverId:envelope.solverId,sequence,contentSignature:valid.contentSignature });
  }
  const noEngine = new Proxy({}, { get() { throw new Error("Native snapshot reuse must not call the engine"); } }) as EngineClient;
  const scientificState = () => db.execute(sql`SELECT
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=${executionId}::uuid) attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=${executionId}::uuid) results,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE a.sim_job_id=${executionId}::uuid) artifacts,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${executionId}::uuid) hub,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature) FROM progressive_worker_archive_receipts a WHERE a.sim_job_id=${executionId}::uuid) custody`);
  const before = await scientificState();
  const reusable = await reusableProgressiveReportAttempts(db,intermediate,envelope);
  expect(reusable?.complete).toBe(true);
  expect(reusable?.bySignature.size).toBe(2);
  const stopped = await stageProgressiveWorkerEvidence(db,noEngine,executionId,{ reportSequence:63 });
  expect(stopped).toMatchObject({ kind:"staged",sequence:63,reusedEvidence:true });
  if (stopped.kind!=="staged") throw new Error("The genuine terminal report was not staged");
  expect([...stopped.resultAttemptIds].sort()).toEqual([...reusable!.bySignature.values()].sort());
  const rollback = new Error("restore registered hub snapshot");
  const fork = async (operation: (connection: DB) => Promise<void>) => {
    try {
      await db.transaction(async transaction => {
        await operation(transaction as unknown as DB);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  };
  let hub!: NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>>;
  await fork(async connection => {
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${executionId}::uuid,${promiseId}::uuid,${envelope.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    await connection.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
      SELECT sim_job_id,sequence,content_signature,resolve_progressive_report(to_jsonb(r.*)) FROM progressive_worker_reports r WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${executionId}::uuid,${executionId},${envelope.scope.epochId}::uuid,${JSON.stringify(terminal.stopProof)}::jsonb,
        ${analysisContentHash(terminal.stopProof)},${terminal.stopProof!.observed_at}::timestamptz)`);
    hub = (await readProgressiveRemoteAssignment(connection,{ solverId:envelope.solverId,executionId }))!;
  });
  expect(hub).toMatchObject({ receivedSequence:63,executionStopped:true });
  const run = (connection=db) => reconcileTerminalProgressiveMirror(connection,{ promiseId,fetcher:async () => Response.json({ assignment:hub }) });
  const receipt = await run();
  expect(receipt).toMatchObject({ outcome:"unsettled-reports",promiseId,executionId,sequence:63 });
  const priority = new ProgressivePriorStagingPriority(), progressed = vi.fn();
  await requestPriorPromiseStaging(db,priority,{ promiseId,executionId,sequence:63 },progressed);
  const [parent] = await db.execute(sql`SELECT request_payload->'remoteProgressiveExecution' envelope
    FROM sim_jobs WHERE id=${parentExecutionId}::uuid`);
  const parentEnvelope = parent.envelope as ProgressiveRemoteExecutionEnvelope;
  expect(parentEnvelope.promiseId).toBe(parentPromiseId);
  const streamId = randomUUID(),streamPromise = randomUUID();
  const units = parentEnvelope.scope.units.map(unit => ({ ...unit,unitId:randomUUID(),token:randomUUID() }));
  const stream = sealProgressiveRemoteExecution({
    solverId:parentEnvelope.solverId,promiseId:streamPromise,
    scope:{ ...parentEnvelope.scope,executionId:streamId,units,tokens:units.map(unit => unit.token) },
    request:{ ...parentEnvelope.request,execution_id:streamId },
  });
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
    aoa_count,status,"expiresAt",source_base_url,request_payload)
    SELECT ${streamPromise}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,'active',"expiresAt",source_base_url,
      request_payload||jsonb_build_object('progressiveExecutionId',${streamId}::text)
    FROM sync_sweep_promises WHERE id=${parentPromiseId}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,status,engine_state,request_payload)
    SELECT ${streamId}::uuid,${streamId},airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'running','running',
      jsonb_build_object('syncPromiseId',${streamPromise}::text,'remoteSolver',true,'upstreamBaseUrl',${url}::text,
        'engineRequest',${JSON.stringify(stream.request)}::jsonb,'remoteProgressiveExecution',${JSON.stringify(stream)}::jsonb)
    FROM sim_jobs WHERE id=${parentExecutionId}::uuid`);
  const [parentStored] = await db.execute(sql`SELECT content_signature,resolve_progressive_report(to_jsonb(r.*)) report
    FROM progressive_worker_reports r WHERE sim_job_id=${parentExecutionId}::uuid AND sequence=2`);
  const parentReport = await resolveStoredProgressiveReport(db,"worker",parentStored,parentExecutionId);
  for (let turn=0;turn<3;turn++) {
    const report = structuredClone(parentReport);
    report.executionId=streamId;
    report.promiseId=streamPromise;
    report.assignmentSignature=stream.contentSignature;
    report.status.job_id=streamId;
    if (report.status.solver_budget_progress) report.status.solver_budget_progress.job_id=streamId;
    report.result!.job_id=streamId;
    report.sequence=turn+1;
    const valid = validateProgressiveRemoteReport(report,stream);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,created_at)
      VALUES(${streamId}::uuid,${report.sequence},${valid.contentSignature},${JSON.stringify(valid.report)}::jsonb,clock_timestamp())`);
    await acknowledgeProgressiveWorkerReport(db,{ executionId:streamId,solverId:stream.solverId,
      sequence:report.sequence,contentSignature:valid.contentSignature });
    expect(priority.next(true)).toBeUndefined();
    const [selected] = await db.execute(progressiveStagingSelectionSql(true));
    expect(selected?.sim_job_id).toBe(streamId);
    // The raw PostgreSQL bigint comes back as decimal text. Compare exactly.
    expect(String(selected.sequence)).toBe(String(report.sequence));
    expect(priority.next(false)).toBeUndefined();
    expect((await db.execute(progressiveStagingSelectionSql(false)))[0].sim_job_id).not.toBe(executionId);
  }
  const claimed = vi.fn();
  expect(await stageNextProgressiveWorkerEvidence(db,noEngine,{ priorStaging:priority,afterEvidenceClaimed:async id => { claimed(id); } })).toBe(true);
  expect(claimed).toHaveBeenCalledOnce();
  expect(claimed).toHaveBeenCalledWith(executionId);
  expect(progressed).toHaveBeenCalledOnce();
  expect(await scientificState()).toEqual(before);
  expect(await db.execute(sql`SELECT result_attempt_id FROM progressive_worker_evidence_attempts
    WHERE sim_job_id=${executionId}::uuid AND sequence=15 ORDER BY result_attempt_id`))
    .toEqual([...reusable!.bySignature.values()].sort().map(result_attempt_id => ({ result_attempt_id })));
  expect((await db.execute(sql`SELECT status,ingest_lease_token FROM sim_jobs WHERE id=${executionId}::uuid`))[0])
    .toEqual({ status:"done",ingest_lease_token:null });
  await fork(async connection => {
    await connection.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${executionId}::uuid
      AND sequence=15 AND result_attempt_id=${[...reusable!.bySignature.values()][0]}::uuid`);
    expect((await run(connection)).outcome).toBe("unsettled-reports");
    expect((await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0].status).toBe("active");
  });
  await fork(async connection => {
    await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid
      AND result_attempt_id=${[...reusable!.bySignature.values()][0]}::uuid`);
    expect((await run(connection)).outcome).toBe("unsettled");
    expect((await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0].status).toBe("active");
  });
  expect(await run()).toMatchObject({ outcome:"reconciled",reports:63,distinctResults:3,provedResults:3,completedResultReceipts:2 });
  expect((await db.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0].status).toBe("cancelled");
  expect(await scientificState()).toEqual(before);
}

// Keep a real, committed scratch table visible throughout discovery and
// locking. This deterministically exposes inheritance without racing a DROP.
async function installMirrorScratch(source: typeof client, scratch: string) {
  await source.sql.begin(async tx => {
    await tx`CREATE SCHEMA ${tx(scratch)}`;
    await tx`CREATE TABLE ${tx(scratch)}.fixture_owner (id text PRIMARY KEY)`;
    await tx`INSERT INTO ${tx(scratch)}.fixture_owner VALUES (${scratch})`;
  });
}

async function mirrorCopyInventory(source: typeof client, scratch: string) {
  const [inventory] = await source.sql`SELECT
    to_regnamespace(${scratch}) IS NULL AS isolated,
    'public.sim_jobs'::regclass::text AS jobs,
    ARRAY(SELECT hash FROM drizzle.__drizzle_migrations ORDER BY id) AS migrations,
    ARRAY(SELECT extname || ':' || extversion FROM pg_extension ORDER BY extname) AS extensions`;
  expect(inventory!.isolated).toBe(true);
  return inventory;
}

/** The archive release suite shares its seeded aerodb database. Give the
 * two-server fixture its own committed source, using the same lossless
 * pg_dump/psql copy path as withRegisteredRoundDatabases. Never terminate
 * shared connections or change the registered fixture's disposal guards. */
async function withFailedRenderDatabases(run: Parameters<typeof withRegisteredRoundDatabases>[1]) {
  const [source] = await client.sql`SELECT current_database() AS name`;
  const origin = String(source?.name), sourceUrl = new URL(databaseUrl());
  if (/^(enrollment_|dc2_case_)[0-9a-f]{32}$/.test(origin)) {
    await withRegisteredRoundDatabases(client.db, run);
    return;
  }
  if (process.env.NODE_ENV !== "test" || process.env.PROGRESSIVE_REPORT_ARCHIVE_DISPOSABLE_DB !== "1" ||
    origin !== "aerodb" || sourceUrl.pathname !== "/aerodb" ||
    !["localhost", "127.0.0.1", "[::1]"].includes(sourceUrl.hostname) ||
    !sourceUrl.port || ["5432", "5544"].includes(sourceUrl.port))
    throw new Error("Rejected-render integration requires the governed disposable archive-suite database");
  const name = "enrollment_" + randomUUID().replaceAll("-", "");
  const adminUrl = new URL(sourceUrl), isolatedUrl = new URL(sourceUrl);
  adminUrl.pathname = "/postgres";
  isolatedUrl.pathname = "/" + name;
  const admin = createClient({ url: adminUrl.href, max: 1 });
  const isolated = createClient({ url: isolatedUrl.href, max: 1 });
  const pgEnv = { ...process.env, PGHOST: sourceUrl.hostname, PGPORT: sourceUrl.port,
    PGUSER: decodeURIComponent(sourceUrl.username), PGPASSWORD: decodeURIComponent(sourceUrl.password) };
  let created = false;
  try {
    const scratch = "attempt_settle_" + randomUUID().replaceAll("-", "");
    const expected = await mirrorCopyInventory(client, scratch);
    await installMirrorScratch(client, scratch);
    let dump: string;
    try {
      dump = dumpRegisteredFixture(origin, pgEnv);
      expect(await client.sql`SELECT id FROM ${client.sql(scratch)}.fixture_owner`).toEqual([{ id: scratch }]);
    } finally {
      await client.sql`DROP SCHEMA ${client.sql(scratch)} CASCADE`;
    }
    await admin.sql`CREATE DATABASE ${admin.sql(name)}`;
    created = true;
    execFileSync("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "--dbname", name], {
      env: pgEnv, input: dump, stdio: ["pipe", "ignore", "pipe"], timeout: 90_000,
    });
    expect(await mirrorCopyInventory(isolated, scratch)).toEqual(expected);

    // Exercise the independent registered copy too. A similar-looking
    // namespace in our private source must survive both restores intact.
    const kept = scratch + "_keep";
    await installMirrorScratch(isolated, scratch);
    await installMirrorScratch(isolated, kept);
    await withRegisteredRoundDatabases(isolated.db, async (hub, worker, base, requests) => {
      for (const copy of [hub, worker]) {
        expect(await mirrorCopyInventory(copy, scratch)).toEqual(expected);
        expect(await copy.sql`SELECT id FROM ${copy.sql(kept)}.fixture_owner`).toEqual([{ id: kept }]);
      }
      expect(await isolated.sql`SELECT id FROM ${isolated.sql(scratch)}.fixture_owner`).toEqual([{ id: scratch }]);
      await run(hub, worker, base, requests);
    });
  } finally {
    try { await isolated.sql.end(); }
    finally {
      try { if (created) await admin.sql`DROP DATABASE ${admin.sql(name)}`; }
      finally { await admin.sql.end(); }
    }
  }
}

async function failedRenderAssignmentResponse(response: Response) {
  const payload: unknown = await response.json();
  if (payload === null || typeof payload !== "object" || Array.isArray(payload) || !("assignment" in payload))
    throw new Error("Authenticated assignment response must be an object containing assignment");
  return payload;
}

type FailedRenderShape = {
  mixed: boolean;
  releasedRender?: "heartbeat" | "advanced" | "changed-point";
  ordinaryReceipt?: boolean;
  cold?: boolean;
  reports?: number;
  first?: number;
  extraPosition?: boolean;
  diagnosticOnly?: boolean;
  continuation?: "c0p1_u90" | "c0p05_u90" | "c0p5_u90" | "c0p5_u30";
  continuationPoint?: Partial<PolarPoint> | ((identity: {
    executionId: string; predecessorId: string; caseBase: string;
  }) => Partial<PolarPoint>);
  continuationStatus?: Partial<ProgressiveRemoteReport["status"]>;
  coldReport?: boolean;
};

const failedRenderErrorMessages = {
  ARCHIVED_SCIENCE_LOCKED: "Archived attempt scientific metadata is immutable; restore the exact original first",
  PROGRESSIVE_LINK_LOCKED: "Restore the exact archived attempt before linking progressive CFD evidence",
  ATTEMPT_HISTORY_CUSTODY_REQUIRED: "Attempt history arrays require exact archive custody before omission",
  ATTEMPT_SOURCE_ARCHIVE_UNAVAILABLE: "Attempt evidence source archive is unavailable on this solver",
} as const;

/** Separate committed PostgreSQL databases let the hub authenticate originals
 * outside worker transactions. The standard two-server fixture owns disposal;
 * these tests never touch the shared catalog or leave campaign/profile rows. */
async function withFailedRenderMirror(
  hosts: { hub: DB; worker: DB; base: string; workerUrl: string },
  shape: FailedRenderShape,
  verify: (fixture: {
    db: DB;
    hub: DB;
    envelope: ProgressiveRemoteExecutionEnvelope;
    reports: ReturnType<typeof validateProgressiveRemoteReport>[];
    rawReceipts: ReturnType<typeof storedProgressivePointReceipt>[];
    diagnostics: ProgressiveRemoteDiagnosticReceipt[];
    attempts: Array<{ id: string; result: string; first: number; raw: boolean; point: string }>;
    assignment: NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>>;
    fork: (operation: (connection: DB) => Promise<void>) => Promise<void>;
    snapshot: (connection?: DB) => Promise<unknown>;
    fetcher: typeof fetch;
    readHub: () => ReturnType<typeof readProgressiveRemoteAssignment>;
    memory: SettlementGcs;
    reportObjects: ReturnType<typeof memoryReportObjects>;
    cli: (action: string, extra?: string[]) => Promise<unknown>;
  }) => Promise<void>,
) {
  const { hub, worker: db, base } = hosts;
  const executionId = randomUUID(), promiseId = randomUUID(), instanceId = randomUUID(), solverId = randomUUID();
  // The predecessor is a distinct immutable engine identity. It intentionally
  // has no local job/worker row: a continuation may originate on another host.
  const predecessorId = randomUUID();
  const continuation = shape.continuation;
  const stage = continuation ? 3 : 2;
  const chord = continuation ? continuation.startsWith("c0p05_") ? 0.05 : continuation.startsWith("c0p1_") ? 0.1 : 0.5 : 0.987654;
  const speed = continuation ? continuation.endsWith("_u30") ? 30 : 90 : 19.876543;
  const budget = continuation ? 43_200 : 900;
  const token = randomUUID() + randomUUID();
  const campaignId = randomUUID(), planId = randomUUID(), generationId = randomUUID(), workId = randomUUID();
  const hubSetup = await createMinimalSolverFixture(hub, `render-hub-${executionId}`);
  const workerSetup = await createMinimalSolverFixture(db, `render-worker-${executionId}`);
  // Retain each original fixture revision and add the physical derived state
  // required by the normal signed-source verifier, as in cancellation tests.
  for (const [connection, setup] of [[hub, hubSetup], [db, workerSetup]] as const) {
    const [revision] = await connection.execute(sql`INSERT INTO simulation_preset_revisions
      SELECT (jsonb_populate_record(NULL::simulation_preset_revisions,to_jsonb(r)||jsonb_build_object(
        'id',gen_random_uuid(),'revision_number',2,'signature_hash',${randomUUID()}::text,
        'snapshot',jsonb_set(jsonb_set(r.snapshot,'{flowState,speedMps}',to_jsonb(${speed}::double precision)),
          '{referenceGeometry,referenceLengthM}',to_jsonb(${chord}::double precision))||
          jsonb_build_object('derived',jsonb_build_object('reynolds',r.reynolds,'mach',r.mach))))).*
      FROM simulation_preset_revisions r WHERE r.id=${setup.revisionId}::uuid RETURNING id`);
    setup.revisionId = String(revision.id);
  }
  const [physical] = await hub.execute(sql`SELECT airfoil.id,airfoil.slug,epoch.id AS epoch_id
    FROM airfoils airfoil CROSS JOIN calculation_epochs epoch WHERE epoch.current LIMIT 1`);
  if (!physical) throw new Error("Rejected-render integration requires the seeded real catalog and epoch");
  const first = shape.first ?? (continuation ? 1 : shape.mixed ? 18 : 4);
  const rawAngles = shape.releasedRender ? [5] : shape.diagnosticOnly ? [] : continuation ? [-5] : shape.mixed ? [0, 1, 2] : [-5, 7];
  const rawStarts = shape.releasedRender ? [shape.releasedRender === "changed-point" ? 5 : 4] :
    shape.diagnosticOnly ? [] : continuation ? [first] : shape.mixed ? [first, first + 17, first + 34] : [first, first + 4];
  const diagnosticAngles = shape.releasedRender ? [-2] : shape.mixed ? [-1, -2, -3, -4, -5, ...(shape.extraPosition ? [-6] : [])] : [];
  const angles = [...rawAngles, ...diagnosticAngles];
  const starts = [...rawStarts, ...diagnosticAngles.map((_, index) =>
    shape.releasedRender ? 2 : (rawStarts.at(-1) ?? first - 1) + index + 1)];
  const count = shape.releasedRender ? rawStarts[0]! : shape.reports ?? (continuation ? 1 : shape.mixed ? 70 : 9);
  const targetId = analysisContentHash({ executionId, physical: physical.id });
  const recipeId = analysisContentHash({ revision: hubSetup.revisionId, recipe: {} });
  const units = angles.map(alpha => ({ alpha, unitId: randomUUID(), token: randomUUID(), activeBudgetSeconds: budget }));
  const envelope = sealProgressiveRemoteExecution({
    solverId, promiseId,
    scope: { executionContract: "progressive-cfd-v1", executionId, epochId: String(physical.epoch_id), generationId,
      targetId, recipeId, stage, units, tokens: units.map(unit => unit.token),
      ...(continuation ? { continuation: { extensionId: units[0]!.unitId, sourceResultAttemptId: randomUUID(),
        engineJobId: predecessorId, engineCaseSlug: continuation, extensionSeconds: budget } } : {}) },
    request: { execution_id: executionId, airfoil: { name: String(physical.slug) }, chord_lengths: [chord],
      speeds: [speed], aoa: { angles }, expected_engine: OPENCFD_2606_ENGINE,
      expected_execution_pool: "rejected-render-fixture", expected_solver_budget_version: 2, expected_mesh_recovery_version: continuation ? 3 : 1,
      ...(continuation ? { continue_from: { engine_job_id: predecessorId, case_slug: continuation },
        budget_override_s: budget, expected_urans_recovery_version: 2 } : {}),
      solver: { warm_start: true, ...(continuation ? { force_transient: true, urans_fidelity: "full" as const } : {}) },
      resources: { case_concurrency: 1, case_solver_budget_seconds: budget } },
  });
  for (const [connection, setup, remote] of [[hub, hubSetup, false], [db, workerSetup, true]] as const) {
    await connection.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,auth_token_hash)
      VALUES(${solverId}::uuid,${instanceId},'Rejected render integration',${createHash("sha256").update(token).digest("hex")})`);
    await connection.execute(sql`INSERT INTO sync_api_settings(id) VALUES(1) ON CONFLICT DO NOTHING`);
    await connection.execute(sql`UPDATE sync_api_settings SET enabled=true,instance_id=${instanceId}::uuid,
      upstream_base_url=${base},remote_solver_enabled=${remote},remote_solver_transfer_paused=false,
      remote_solver_registered_id=${solverId}::uuid,remote_solver_auth_token=${token} WHERE id=1`);
    await connection.execute(sql`INSERT INTO sync_api_permissions(data_type,can_fetch,can_push) VALUES('sweeps',true,true)
      ON CONFLICT(data_type) DO UPDATE SET can_fetch=true,can_push=true`);
    await connection.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,source_instance_id,airfoil_id,simulation_preset_revision_id,
        aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
      VALUES(${promiseId}::uuid,${solverId}::uuid,${instanceId},${physical.id}::uuid,${setup.revisionId}::uuid,${angles.length},
        ${remote || shape.ordinaryReceipt ? "active" : "cancelled"}::sync_promise_status,clock_timestamp()+interval '3 hours',${base},
        ${JSON.stringify(remote ? { executionContract: "progressive-cfd-v1", remoteSolver: true, solverId,
          upstreamBaseUrl: base, progressiveExecutionId: executionId } : {})}::jsonb,'{"existing":true}'::jsonb)`);
    await connection.insert(simJobs).values({ id: executionId, engineJobId: executionId, airfoilId: String(physical.id),
      bcIds: [setup.bcId], simulationPresetRevisionId: setup.revisionId, referenceChordM: chord,
      status: !remote && shape.ordinaryReceipt ? "running" : "failed",
      engineState: !remote && shape.ordinaryReceipt ? "running" : "failed", totalCases: angles.length, completedCases: angles.length,
      ingestedAt: ((!remote && shape.ordinaryReceipt) || (continuation && remote)) ? null : new Date(),
      requestPayload: remote ? { remoteSolver: true, syncPromiseId: promiseId, upstreamBaseUrl: base,
        remoteProgressiveExecution: envelope, engineRequest: envelope.request }
        : { engineRequest: envelope.request, progressive: envelope.scope } });
    for (const [index, alpha] of angles.entries())
      await connection.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
        VALUES(${promiseId}::uuid,${physical.id}::uuid,${setup.revisionId}::uuid,${alpha},
          ${remote ? continuation || shape.releasedRender ? "active" : index < rawAngles.length ? "fulfilled" : "active" : shape.ordinaryReceipt ? "active" : "cancelled"}::sync_promise_status)`);
  }
  // Genuine settled campaign ownership on the independent hub. Diagnostic
  // positions have metadata receipts and no invented result-attempt rows.
  await hub.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key)
    VALUES(${campaignId}::uuid,${executionId},'Rejected render custody integration',${executionId})`);
  await hub.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
    VALUES(${planId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
  await hub.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid,status='active' WHERE id=${campaignId}::uuid`);
  await hub.execute(sql`UPDATE sim_jobs SET campaign_id=${campaignId}::uuid WHERE id=${executionId}::uuid`);
  await hub.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical) VALUES(${targetId},${physical.id}::uuid,'{}')`);
  await hub.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage)
    VALUES(${generationId}::uuid,${physical.epoch_id}::uuid,${campaignId}::uuid,${planId}::uuid,${executionId},${targetId},${stage})`);
  await hub.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
    VALUES(${generationId}::uuid,${targetId},${hubSetup.revisionId}::uuid,${`{${angles.join(",")}}`}::double precision[],'{}')`);
  await hub.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage) VALUES(${workId}::uuid,${generationId}::uuid,${targetId},${stage})`);
  await hub.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,execution_revision_id,recipe)
    VALUES(${recipeId},${hubSetup.revisionId}::uuid,${hubSetup.revisionId}::uuid,'{}')`);
  for (const [ordinal, unit] of units.entries()) {
    await hub.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
        active_budget_seconds,state,attempts) VALUES(${unit.unitId}::uuid,${workId}::uuid,${unit.alpha},${ordinal},'initial','{}',
        'rejected render fixture','rejected-render-fixture',${budget},'pending',1)`);
    await hub.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id,sim_job_id,outcome,finished_at)
      VALUES(${unit.token}::uuid,${unit.unitId}::uuid,'rejected-render-fixture',
        clock_timestamp()+${shape.ordinaryReceipt ? "1 hour" : "-1 hour"}::interval,
        ${recipeId},${executionId}::uuid,${shape.ordinaryReceipt ? "running" : "failed"},
        ${shape.ordinaryReceipt ? sql`NULL` : sql`clock_timestamp()`})`);
    if (shape.ordinaryReceipt)
      await hub.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${unit.token}::uuid,
        lease_owner='rejected-render-fixture',lease_until=clock_timestamp()+interval '1 hour'
        WHERE id=${unit.unitId}::uuid`);
  }
  await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    VALUES(${executionId}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized',
      'executionId',${executionId}::text,'contentSignature',${envelope.contentSignature}::text))`);
  await hub.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
    VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
  const runtime = { ...OPENCFD_2606_ENGINE, build_id: "rejected-render-fixture", application_source_sha256: analysisContentHash({ executionId }) };
  // The canonical cells still belong to an independently sealed failed run.
  // This later execution only owns its two quarantined history entries.
  const otherId = randomUUID();
  if (shape.releasedRender) {
    const previousUnits = units.map(unit => ({ ...unit, token: randomUUID() }));
    const previous = sealProgressiveRemoteExecution({ solverId, promiseId: randomUUID(),
      scope: { ...envelope.scope, executionId: otherId, units: previousUnits, tokens: previousUnits.map(unit => unit.token) },
      request: { ...envelope.request, execution_id: otherId } });
    await db.insert(simJobs).values({ id: otherId, engineJobId: otherId, airfoilId: String(physical.id),
      bcIds: [workerSetup.bcId], simulationPresetRevisionId: workerSetup.revisionId, referenceChordM: chord,
      status: "cancelled", engineState: "failed", totalCases: angles.length, completedCases: angles.length, ingestedAt: new Date(),
      requestPayload: { remoteSolver: true, syncPromiseId: previous.promiseId, upstreamBaseUrl: base,
        remoteProgressiveExecution: previous, engineRequest: previous.request } });
    await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
      VALUES(${otherId}::uuid,gen_random_uuid(),${previous.contentSignature},jsonb_build_object('kind','authorized',
        'executionId',${otherId}::text,'contentSignature',${previous.contentSignature}::text))`);
  }
  const points: PolarPoint[] = angles.map((alpha, index) => continuation ? ({
    aoa_deg: alpha, case_slug: `${continuation}_am5`, fidelity: "rans" as const, method_key: "openfoam.urans",
    unsteady: false, converged: false, first_order_fallback: false, images: {}, mean_images: {}, video: {},
    cl: 0.051137342382, cd: 0.061788947496, cm: -0.045873004646, cl_cd: 0.8276130999854052,
    n_cells: 30400, solver_active_seconds: 0, mesh_recovery_version: 3, engine: runtime,
    solver_budget: { version: 1 as const, scope: "physical_case_v1" as const, limit_seconds: budget, exhausted: false },
    failure_disposition: "infrastructure" as const, evidence_artifacts: [],
    quality_warnings: ["Continuation startup did not run the solver"],
    error: `FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${executionId}/cases/${continuation}_am5/transient'`,
    ...(typeof shape.continuationPoint === "function"
      ? shape.continuationPoint({ executionId, predecessorId, caseBase: continuation }) : shape.continuationPoint),
  }) : ({
    aoa_deg: alpha, case_slug: `rejected-render-${index}`, fidelity: "rans" as const, unsteady: false,
    converged: false, first_order_fallback: false, images: {}, solver_active_seconds: 48, engine: runtime,
    ...(shape.releasedRender ? { method_key: "openfoam.rans", quality_warnings: ["source warning", "second warning"] } : {}),
    ...(index < rawAngles.length ? {
      cl: 0.3 + index / 10, cd: 0.03 + index / 100, cm: -0.02, failure_disposition: "infrastructure" as const,
      error: "ValueError: z array must not contain non-finite values within the triangulation",
      steady_history: { iterations: Array.from({ length: 1500 }, (_, sample) => sample + 1),
        cl: Array.from({ length: 1500 }, (_, sample) => 0.3 + index / 10 + sample / 1000000),
        cd: Array.from({ length: 1500 }, (_, sample) => 0.03 + index / 100 + sample / 10000000),
        cm: Array.from({ length: 1500 }, () => -0.02), window: { start_iter: 1001, end_iter: 1500 },
        mean_stable: false, note: "retained rejected RANS history" },
    } : { cl: null, cd: null, cm: null, failure_disposition: "hard_solver" as const,
      error: "RuntimeError: OpenFOAM simpleFoam exited with code 136" }),
  }));
  const stop = { version: 1 as const, job_id: executionId, execution_stopped: true as const, producer_stopped: true as const,
    namespace_verified: true as const, remaining: [],
    observed_at: shape.ordinaryReceipt ? new Date(Date.now() - 1000).toISOString() : "2026-12-10T01:00:00.000Z", error: null,
    fence: "terminal_result" as const, ownership_basis: "recorded_execution_namespace" as const };
  const reports: ReturnType<typeof validateProgressiveRemoteReport>[] = [];
  for (let sequence = 1; sequence <= count; sequence++) {
    const final = sequence === count;
    const heartbeat = shape.releasedRender && sequence === 3;
    const visible = heartbeat ? [] : points.filter((_, index) => starts[index]! <= sequence);
    const sealed = validateProgressiveRemoteReport({ version: 1, solverId, promiseId, executionId,
      assignmentSignature: envelope.contentSignature, sequence,
      status: { job_id: executionId, state: final ? "failed" : "running", engine: runtime,
        total_cases: angles.length, completed_cases: heartbeat ? (shape.releasedRender === "advanced" ? 2 : 1) : visible.length,
        ...shape.continuationStatus },
      result: visible.length ? { job_id: executionId, state: final ? "failed" : "running", engine: runtime,
        execution_pool: envelope.request.expected_execution_pool, mesh_recovery_version: continuation ? 3 : 1,
        polars: [{ chord, speed, reynolds: 1_234_567, mach: 0.06, points: [], attempts: visible }] } : null,
      stopProof: final ? stop : null }, envelope);
    reports.push(sealed);
  }
  // Commit both independent histories before any cross-server proof. Keep the
  // real indexer, acknowledgements and triggers, without a disk commit for
  // every individual fixture row in each of the seven report histories.
  await hub.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    for (const original of reports) {
      const sequence = original.report.sequence;
      // Independently signed hub history with the same final head but a
      // different earlier point must not acquire a joint receipt.
      const sealed = shape.releasedRender === "changed-point" && sequence === 4
        ? validateProgressiveRemoteReport({ ...original.report, result: { ...original.report.result!,
          polars: original.report.result!.polars.map(polar => ({ ...polar,
            attempts: polar.attempts!.map(point => ({ ...point, quality_warnings: ["changed"] })) })) } }, envelope)
        : original;
      await connection.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb)`);
      await indexProgressiveRemoteReport(connection, { report: sealed.report, reportContentSignature: sealed.contentSignature });
      await connection.execute(sql`INSERT INTO progressive_remote_progress_receipts(sim_job_id,sequence,content_signature)
        VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature})`);
    }
  });
  await db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    for (const sealed of reports) {
      const sequence = sealed.report.sequence;
      await connection.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb)`);
      await acknowledgeProgressiveWorkerReport(connection, { executionId, solverId, sequence, contentSignature: sealed.contentSignature });
    }
  });
  for (const connection of [hub, db])
    await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${executionId}::uuid,${executionId},${envelope.scope.epochId}::uuid,${JSON.stringify(stop)}::jsonb,
        ${analysisContentHash(stop)},${stop.observed_at}::timestamptz)`);
  const attempts: Array<{ id: string; result: string; first: number; raw: boolean; point: string }> = [];
  async function insertAttempt(connection: DB, index: number) {
    const setup = connection === hub ? hubSetup : workerSetup;
    const original = reports[starts[index]! - 1]!;
    const source = progressiveReportedPointSources(original.report.result!).find(source => source.point.aoa_deg === angles[index])!;
    const projection = progressiveRemotePointProjection({ ...source, report: original.report, envelope });
    const id = randomUUID(), result = randomUUID();
    const identity = { airfoilId: String(physical.id), bcId: setup.bcId, simulationPresetRevisionId: setup.revisionId, simJobId: executionId };
    const released = shape.releasedRender && connection === db;
    await connection.insert(results).values({ ...projection, ...identity, id: result, reynolds: Math.round(projection.reynolds),
      ...(released ? { simJobId: otherId, engineJobId: otherId } : {}),
      ...(continuation && connection === hub && !shape.ordinaryReceipt ? { status: "pending" as const } : {}) });
    await connection.insert(resultAttempts).values({ ...projection, ...identity, id, resultId: result, validForPolar: false,
      ...(released ? { qualityWarnings: [...projection.qualityWarnings!,
        "released-cell failure quarantined: cell was failed under another job at ingest; canonical row not changed"] } : {}) });
    await connection.execute(sql`INSERT INTO result_classifications(result_id,result_attempt_id,airfoil_id,
        simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
      VALUES(${result}::uuid,${id}::uuid,${identity.airfoilId}::uuid,${setup.revisionId}::uuid,${angles[index]!},
        'rans','rejected-render-fixture','rejected',ARRAY['failed RANS attempt']::text[])`);
    return { id, result, first: starts[index]!, raw: index < rawAngles.length, point: source.contentSignature };
  }
  const rawReceipts: ReturnType<typeof storedProgressivePointReceipt>[] = [];
  const diagnostics: ProgressiveRemoteDiagnosticReceipt[] = [];
  const memory = new SettlementGcs();
  const reportObjects = memoryReportObjects();
  const store = new AttemptEvidenceStore(memory as unknown as ConstructorParameters<typeof AttemptEvidenceStore>[0]);
  const priorReader = progressiveRetentionReader();
  const { env } = await import("../../api/src/env");
  const priorBucket = env.evidenceBucket;
  const { apiAttemptEvidenceReader, readApiAttemptEvidenceForApp } = await import("../../api/src/attempt-evidence-reader");
  const archiveRead = vi.spyOn(apiAttemptEvidenceReader, "read").mockImplementation((identity, signal) => store.read(identity, signal));
  const requireApi = createRequire(new URL("../../api/package.json", import.meta.url));
  const app: Awaited<ReturnType<typeof import("../../api/src/server").buildServer>> = requireApi("fastify")({ logger: false });
  try {
    installProgressiveRetentionReader(store);
    env.evidenceBucket = "rejected-render-fixture";
    for (let index = 0; index < angles.length; index++) {
      const attempt = await insertAttempt(db, index);
      attempts.push(attempt);
      const original = reports[attempt.first - 1]!;
      if (attempt.raw) {
        const canonical = await insertAttempt(hub, index);
        const receipt = await recordProgressiveRemoteEvidenceReceipt(hub, {
          solverId, promiseId, engineJobId: executionId, aoaDeg: angles[index]!, engineCaseSlug: points[index]!.case_slug ?? null,
          remoteResultId: attempt.result, remoteResultAttemptId: attempt.id, resultAttemptId: canonical.id,
          storageOnly: !shape.ordinaryReceipt,
          progressiveEvidence: { sequence: attempt.first, reportContentSignature: original.contentSignature, pointContentSignature: attempt.point } });
        rawReceipts.push(receipt);
      } else {
        const receipt = await recordProgressiveRemoteDiagnosticReceipt(hub, { solverId, promiseId, engineJobId: executionId,
          aoaDeg: angles[index]!, engineCaseSlug: points[index]!.case_slug ?? null,
          progressiveEvidence: { sequence: attempt.first, reportContentSignature: original.contentSignature, pointContentSignature: attempt.point } });
        expect(receipt).toMatchObject({ version: 2, failureKind: "hard_solver", sequence: attempt.first });
        diagnostics.push(receipt);
      }
    }
    if (shape.ordinaryReceipt) {
      // The real ordinary receipt writer records the progressive evidence and
      // measured time under the hub's live attempt lease. Only then settle
      // ownership, as the controller does after a terminal report. The worker
      // deliberately receives no progressive_cfd_attempts/evidence mirror.
      await hub.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
        WHERE sim_job_id=${executionId}::uuid`);
      await hub.execute(sql`UPDATE progressive_cfd_units SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL
        WHERE work_id=${workId}::uuid`);
      await hub.execute(sql`UPDATE sim_jobs SET status='failed',engine_state='failed',"ingestedAt"=clock_timestamp()
        WHERE id=${executionId}::uuid`);
      await hub.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
      await hub.execute(sql`UPDATE sync_sweep_promise_points SET status='cancelled' WHERE promise_id=${promiseId}::uuid`);
    }
    // An ordinary receipt is admitted under its live hub lease. Archive only
    // after terminal ingestion settles that ownership; the production copy
    // guard must continue to reject an active source.
    if (shape.cold) for (const { resultAttemptId } of rawReceipts) {
      await withTerminalMirrorRole("hub", async () => {
        const { archive } = await archiveAttemptEvidence(hub, store, { attemptId: resultAttemptId, bucket: env.evidenceBucket!, sourceInstance: "hub" });
        await setAttemptEvidenceStoragePolicy(hub, { enabled: true, consumerContractVersion: 1, receiptBearing: true, canaryAttemptId: resultAttemptId });
        const originalText = await readAttemptEvidenceText(hub, store, resultAttemptId);
        const deps = createAttemptEvidenceSettlementDependencies(hub, request => readApiAttemptEvidenceForApp(hub, request), store);
        // The factory's dependency verifier uses the configured sweeper
        // reader independently of its store argument. Exercise the real
        // server verifier against this fixture's generation-pinned store too.
        deps.verifyDependencies = createAttemptServerDependencyVerifier(hub, store);
        await settleAttemptEvidenceHistory(hub, deps, { attemptId: resultAttemptId, archiveId: archive.id });
        const [current] = await hub.execute(sql`SELECT evidence_archive_id,evidence_payload FROM result_attempts WHERE id=${resultAttemptId}::uuid`);
        expect(current.evidence_archive_id).toBe(archive.id);
        expect(current.evidence_payload).not.toHaveProperty("steady_history.cl");
        expect(await readAttemptEvidenceText(hub, store, resultAttemptId, { requireArchiveRead: true })).toBe(originalText);
      });
    }
    await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      for (const sealed of reports) {
        if (!sealed.report.result) continue;
        const sequence = sealed.report.sequence;
        await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
          VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature})`);
        for (const source of progressiveReportedPointSources(sealed.report.result)) {
          const attempt = attempts.find(attempt => attempt.point === source.contentSignature)!;
          await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            VALUES(${executionId}::uuid,${sequence},${attempt.id}::uuid,${source.contentSignature})`);
        }
      }
      // Hub receipts reference the exact staged (job, sequence, attempt) row.
      // Preserve that immediate FK, as in the diagnostic/result fixtures.
      for (const attempt of attempts) {
        const receipt = (attempt.raw ? rawReceipts : diagnostics)
          .find(receipt => receipt.pointContentSignature === attempt.point);
        expect(receipt, "Every staged attempt has its independently retained hub receipt").toBeDefined();
        await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
          VALUES(${executionId}::uuid,${attempt.first},${attempt.id}::uuid,${attempt.point},${JSON.stringify(receipt)}::jsonb)`);
      }
    });
    const rollback = new Error("rollback independent rejected-render worker mutation");
    async function fork(operation: (connection: DB) => Promise<void>) {
      try { await db.transaction(async transaction => { await operation(transaction as unknown as DB); throw rollback; }); }
      catch (error) { if (error !== rollback) throw error; }
    }
    renderApiConnection.db = hub;
    const { registerSyncRoutes } = await import("../../api/src/sync-routes");
    await registerSyncRoutes(app);
    if (shape.coldReport) {
      await sharedAnchorReaderFixture(hub, reportObjects.store, executionId, reports.map(entry => entry.report.sequence));
      installProgressiveReportArchiveReader({ read: identity => readSharedReport(reportObjects.store, identity, identity.signal) });
    }
    const proofOptions = continuation ? { failedContinuationReceipts: true } : { failedRenderReceipts: true };
    const queryName = continuation ? "failedContinuationReceipts" : "failedRenderReceipts";
    const readHub = () => readProgressiveRemoteAssignment(hub, { solverId, executionId, ...proofOptions });
    const beforeHub = await failedRenderState(hub, executionId, promiseId);
    const normal = await readProgressiveRemoteAssignment(hub, { solverId, executionId });
    expect(normal?.terminalReceipt).not.toHaveProperty("failedRenderSetSignature");
    expect(normal?.terminalReceipt).not.toHaveProperty("failedContinuationSetSignature");
    const assignment = (await readHub())!;
    const route = `/api/sync/v1/progressive-executions/${executionId}`;
    const authenticated = { "x-xfoilfoam-solver-token": token };
    const fetcher: typeof fetch = async (input, init) => {
      expect(String(input)).toBe(base + "/progressive-executions/" + executionId + "?" + queryName + "=1");
      expect(init?.method ?? "GET").toBe("GET");
      expect(init?.redirect).toBe("error");
      expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      // The warm journey uses the fixture's real separate HTTP process. The
      // cold journey uses the same authenticated handler with the installed
      // in-process object transport, preserving all production archive checks.
      if (!shape.cold && !shape.coldReport) return fetch(input, init);
      const response = await app.inject({ method: "GET", url: new URL(String(input)).pathname + new URL(String(input)).search,
        headers: Object.fromEntries(new Headers(init?.headers)) });
      return new Response(response.body, { status: response.statusCode, headers: { "content-type": "application/json" } });
    };
    await withTerminalMirrorRole("remote-solver", async () => {
      const response = await fetcher(base + "/progressive-executions/" + executionId + "?" + queryName + "=1", { headers: authenticated, redirect: "error" });
      expect(response.status, await response.clone().text()).toBe(200);
      expect((await failedRenderAssignmentResponse(response)).assignment).toEqual(assignment);
      expect((await app.inject({ method: "GET", url: route, headers: authenticated })).json().assignment).toEqual(normal);
      expect((await app.inject({ method: "GET", url: route + "?" + queryName + "=1" })).statusCode).toBe(401);
      for (const query of ["0", "true", "01", "1&" + queryName + "=1"])
        expect((await app.inject({ method: "GET", url: route + "?" + queryName + "=" + query, headers: authenticated })).statusCode).toBe(400);
      if (continuation)
        expect((await app.inject({ method: "GET", url: route + "?failedContinuationReceipts=1&failedRenderReceipts=1", headers: authenticated })).statusCode).toBe(400);
        for (const name of ["failedRenderReceipts", "failedContinuationReceipts"]) {
          expect((await app.inject({ method: "GET",
            url: route + "?" + name + "=1&lateStopStorageSequences=1", headers: authenticated })).statusCode).toBe(400);
        }
      await hub.execute(sql`UPDATE sync_api_permissions SET can_fetch=false WHERE data_type='sweeps'`);
      try { expect((await app.inject({ method: "GET", url: route + "?" + queryName + "=1", headers: authenticated })).statusCode).toBe(403); }
      finally { await hub.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`); }
      expect(await failedRenderState(hub, executionId, promiseId)).toEqual(beforeHub);
      const cli = async (action: string, extra: string[] = []) => {
        const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx",
          fileURLToPath(new URL("../src/reconcile-terminal-mirror.ts", import.meta.url)),
          promiseId, action, continuation ? "--failed-continuation-receipts" : "--failed-render-receipts", ...extra], {
          cwd: fileURLToPath(new URL("../", import.meta.url)),
          env: { ...process.env, DATABASE_URL: hosts.workerUrl, AIRFOILFOAM_DEPLOYMENT_ROLE: "remote-solver" },
          timeout: 45_000, maxBuffer: 1024 * 1024, encoding: "utf8",
        });
        return JSON.parse(stdout.trim()) as unknown;
      };
      await verify({ db, hub, envelope, reports, rawReceipts, diagnostics, attempts, assignment, fork,
        snapshot: (connection = db) => failedRenderState(connection, executionId, promiseId), fetcher, readHub, memory, reportObjects, cli });
      expect(await failedRenderState(hub, executionId, promiseId)).toEqual(beforeHub);
    });
  } finally {
    if (shape.coldReport) installProgressiveReportArchiveReader(null);
    renderApiConnection.db = null;
    installProgressiveRetentionReader(priorReader ?? apiAttemptEvidenceReader);
    archiveRead.mockRestore();
    env.evidenceBucket = priorBucket;
    await app.close();
  }
}

async function failedRenderState(db: DB, executionId: string, promiseId: string) {
  // Hash every column of every ordered report row, including full original
  // histories. Equality still covers the complete persisted evidence, without
  // repeatedly transferring and comparing the same large JSON bodies in JS.
  return db.execute(sql`SELECT to_jsonb(p) AS promise,to_jsonb(j) AS job,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=j.id) AS attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=j.id) AS results,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM attempt_evidence_archives r WHERE r.sim_job_id=j.id) AS attempt_archives,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.result_attempt_id,r.archive_id) FROM attempt_evidence_history_projections r
      JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS attempt_projections,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM attempt_evidence_storage_events r
      JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS attempt_storage_events,
    (SELECT encode(sha256(convert_to(jsonb_agg(to_jsonb(r) ORDER BY r.sequence)::text,'UTF8')),'hex')
      FROM progressive_worker_reports r WHERE r.sim_job_id=j.id) AS reports,
    (SELECT encode(sha256(convert_to(jsonb_agg(to_jsonb(r) ORDER BY r.sequence)::text,'UTF8')),'hex')
      FROM progressive_remote_reports r WHERE r.sim_job_id=j.id) AS hub_reports,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_remote_evidence_receipts r WHERE r.sim_job_id=j.id) AS hub_receipts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_remote_diagnostic_receipts r WHERE r.sim_job_id=j.id) AS hub_diagnostics,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_worker_evidence_receipts r WHERE r.sim_job_id=j.id) AS staging,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence,r.result_attempt_id) FROM progressive_worker_evidence_attempts r WHERE r.sim_job_id=j.id) AS links,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_hub_receipts r WHERE r.sim_job_id=j.id) AS receipts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_delivery_points r WHERE r.sim_job_id=j.id) AS delivery_points,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence,r.result_attempt_id) FROM progressive_worker_delivery_order r WHERE r.sim_job_id=j.id) AS delivery_order,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.result_attempt_id) FROM progressive_worker_delivery_diagnostics r
      JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS delivery_diagnostics,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_receipts r WHERE r.sim_job_id=j.id) AS archives,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_reclaims r WHERE r.sim_job_id=j.id) AS cleanup,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM solver_evidence_artifacts r WHERE r.sim_job_id=j.id) AS artifacts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM sync_brokered_evidence_uploads r WHERE r.promise_id=p.id) AS uploads,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_media r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS media,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_media_repairs r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS media_repairs,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_classifications r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS classifications,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_interpretations r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS interpretations,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM result_canonical_selections r JOIN result_attempts a
      ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS canonical_selections,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.token) FROM progressive_cfd_attempts r WHERE r.sim_job_id=j.id) AS cfd_attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM progressive_cfd_units r WHERE r.id IN
      (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=j.id)) AS cfd_units,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.attempt_token) FROM progressive_cfd_evidence r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS cfd_evidence,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM polar_fit_sets r WHERE r.airfoil_id=j.airfoil_id
      AND r.simulation_preset_revision_id=j.simulation_preset_revision_id) AS polars,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM force_history r JOIN result_attempts a ON a.id=r.result_attempt_id WHERE a.sim_job_id=j.id) AS force_histories,
    (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.aoa_deg) FROM sync_sweep_promise_points point WHERE point.promise_id=p.id) AS points
    FROM sync_sweep_promises p JOIN sim_jobs j ON j.id=${executionId}::uuid WHERE p.id=${promiseId}::uuid`);
}

type FailedRenderFixture = Parameters<typeof withFailedRenderMirror>[2] extends (fixture: infer F) => Promise<void> ? F : never;

async function verifyFailedContinuationJourney(fixture: FailedRenderFixture, full: boolean, cold: boolean) {
  const { db, hub, envelope, reports, attempts, rawReceipts, diagnostics, assignment, fork, snapshot, fetcher } = fixture;
  const executionId = envelope.scope.executionId, promiseId = envelope.promiseId;
  const last = reports.at(-1)!;
  const raw = attempts[0]!, receipt = rawReceipts[0]!;
  const expected = analysisContentHash({ version: 1, kind: "failed-continuation-receipts", executionId, promiseId,
    solverId: envelope.solverId, assignmentSignature: envelope.contentSignature, sequence: last.report.sequence,
    reportSignature: last.contentSignature, stopProofSignature: analysisContentHash(last.report.stopProof),
    continuation: envelope.scope.continuation, receipts: [receipt] });
  const renderDomain = analysisContentHash({ version: 1, kind: "rejected-render-receipts", executionId, promiseId,
    solverId: envelope.solverId, assignmentSignature: envelope.contentSignature, sequence: last.report.sequence,
    reportSignature: last.contentSignature, stopProofSignature: analysisContentHash(last.report.stopProof), receipts: [receipt] });
  expect(reports).toHaveLength(1);
  expect(attempts).toHaveLength(1);
  expect(rawReceipts).toHaveLength(1);
  expect(diagnostics).toHaveLength(0);
  expect(envelope.request.continue_from?.engine_job_id).not.toBe(executionId);
  expect(envelope.request.continue_from?.case_slug).not.toContain("_am5");
  expect(envelope.request).toMatchObject({ aoa: { angles: [-5] }, budget_override_s: 43_200,
    solver: { force_transient: true, urans_fidelity: "full" } });
  expect(receipt).toMatchObject({ version: 1, kind: "retained-progressive-attempt", executionId,
    sequence: 1, remoteResultId: raw.result, remoteResultAttemptId: raw.id, pointContentSignature: raw.point, storageOnly: true });
  expect(receipt.resultAttemptId).not.toBe(raw.id);
  expect(assignment.terminalReceipt?.failedContinuationSetSignature).toBe(expected);
  expect(assignment.terminalReceipt).not.toHaveProperty("failedRenderSetSignature");
  expect(expected).not.toBe(renderDomain);
  const source = progressiveReportedPointSources(last.report.result!)[0]!;
  expect(source.point).toMatchObject({ aoa_deg: -5, cl: 0.051137342382, cd: 0.061788947496, cm: -0.045873004646,
    converged: false, unsteady: false, fidelity: "rans", method_key: "openfoam.urans", solver_active_seconds: 0,
    failure_disposition: "infrastructure", evidence_artifacts: [], images: {}, mean_images: {}, video: {} });
  expect(source.point.force_history ?? null).toBeNull();
  expect(source.point.steady_history ?? null).toBeNull();
  expect(source.point.error).toBe(`FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${executionId}/cases/${source.point.case_slug}/transient'`);
  const before = await snapshot();
  const [original] = before as Record<string, unknown>[];
  expect(original!.job).toMatchObject({ status: "failed", engine_state: "failed", ingestedAt: null, ingest_lease_token: null });
  expect(original!.results).toEqual([expect.objectContaining({ status: "failed", source: "queued", current_result_attempt_id: null })]);
  const [canonical] = await snapshot(hub) as Record<string, unknown>[];
  expect(canonical!.results).toEqual([expect.objectContaining({ status: "pending", source: "queued", current_result_attempt_id: null })]);
  const noFetch = vi.fn(async () => { throw new Error("Unproved continuation must refuse before fetching the hub"); });
  const run = (connection = db, preview = false, transport: typeof fetch = fetcher) => reconcileTerminalProgressiveMirror(connection, {
    promiseId, failedContinuationReceipts: true, preview, fetcher: transport });
  for (const mode of [{}, { longDiagnosticChain: true }, { extendedDiagnosticChain: true }, { completeDiagnosticChain: true },
    { failedRenderReceipts: true }]) {
    const outcome = await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode, fetcher: noFetch });
    expect(["unsettled", "unsettled-reports"]).toContain(outcome.outcome);
  }
  for (const mode of [{ longDiagnosticChain: true }, { extendedDiagnosticChain: true }, { completeDiagnosticChain: true },
    { failedRenderReceipts: true }, { bounded: true }])
    await expect(reconcileTerminalProgressiveMirror(db, { promiseId, failedContinuationReceipts: true, ...mode, fetcher: noFetch }))
      .rejects.toThrow(/combined|explicit|maintenance|background/i);
  await expect(reconcileTerminalProgressiveMirror(db, { failedContinuationReceipts: true, fetcher: noFetch }))
    .rejects.toThrow(/explicit|maintenance|promise/i);
  expect(await run(db, true)).toMatchObject({ outcome: "eligible", reports: 1,
    failedContinuationReceipts: 1, failedContinuationSetSignature: expected });
  expect(await snapshot()).toEqual(before);

  if (full) {
    expect(await fixture.cli("--preview")).toMatchObject({ outcome: "eligible", failedContinuationSetSignature: expected });
    for (const [action, extra] of [["--recover", []], ["--preview", ["--failed-render-receipts"]],
      ["--preview", ["--long-diagnostic-chain"]], ["--preview", ["--extended-diagnostic-chain"]],
      ["--preview", ["--complete-diagnostic-chain"]], ["--preview", ["--bounded"]]] as const)
      await expect(fixture.cli(action, [...extra])).rejects.toMatchObject({ code: 1 });

    for (const mutation of [
      { ...assignment, receivedSequence: 0 }, { ...assignment, executionStopped: false },
      { ...assignment, promise: { ...assignment.promise, status: "active" } },
      { ...assignment, envelope: { ...assignment.envelope, solverId: randomUUID() } },
      ...[undefined, "0".repeat(64), renderDomain].map(signature => ({ ...assignment,
        terminalReceipt: { ...assignment.terminalReceipt, failedContinuationSetSignature: signature } })),
      { ...assignment, terminalReceipt: { ...assignment.terminalReceipt, failedContinuationSetSignature: undefined, failedRenderSetSignature: expected } },
      { ...assignment, terminalReceipt: { ...assignment.terminalReceipt, reportSignature: "0".repeat(64) } },
      { ...assignment, terminalReceipt: { ...assignment.terminalReceipt, stopProofSignature: "0".repeat(64) } },
    ]) {
      const tampered: typeof fetch = async (input, init) => {
        const response = await fetcher(input, init);
        expect(response.status).toBe(200);
        return Response.json({ ...await failedRenderAssignmentResponse(response), assignment: mutation });
      };
      expect((await run(db, false, tampered)).outcome).toBe("no-terminal-proof");
      expect(await snapshot()).toEqual(before);
    }
    for (const [query, outcome] of [
      [sql`UPDATE result_attempts SET cl=cl+0.001 WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET converged=true,status='done' WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET source='solved' WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET engine_case_slug='c0p5_u30_am5' WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET engine_job_id=${envelope.request.continue_from!.engine_job_id} WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{solver_active_seconds}','1'::jsonb) WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{solver_active_seconds}','null'::jsonb) WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{cl}','0.999'::jsonb) WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{steady_history}','{}'::jsonb) WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`UPDATE results SET status='done' WHERE id=${raw.result}::uuid`, "unsettled"],
      [sql`INSERT INTO force_history(result_id,result_attempt_id,t,cl,cd,cm)
        VALUES(${raw.result}::uuid,${raw.id}::uuid,'[0,1]'::jsonb,'[0.2,0.3]'::jsonb,'[0.03,0.03]'::jsonb,'[-0.02,-0.02]'::jsonb)`, "unsettled-reports"],
      [sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id=${executionId}::uuid`, "unsettled-reports"],
      [sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${executionId}::uuid`, "unsettled-reports"],
      [sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid`, "unsettled-reports"],
      [sql`UPDATE sim_jobs SET status='running' WHERE id=${executionId}::uuid`, "no-candidate"],
      [sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
        WHERE id=${executionId}::uuid`, "no-candidate"],
      [sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()-interval '1 hour'
        WHERE id=${executionId}::uuid`, "unsettled"],
      [sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,status,request_payload)
        SELECT gen_random_uuid(),airfoil_id,bc_ids,reference_chord_m,'failed',jsonb_build_object('syncPromiseId',${promiseId}::text)
        FROM sim_jobs WHERE id=${executionId}::uuid`, "no-candidate"],
      [sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,status,parent_job_id,request_payload)
        SELECT gen_random_uuid(),airfoil_id,bc_ids,reference_chord_m,'failed',id,'{}'::jsonb
        FROM sim_jobs WHERE id=${executionId}::uuid`, "unsettled"],
      [sql`INSERT INTO result_attempts SELECT (jsonb_populate_record(NULL::result_attempts,to_jsonb(a)||
        jsonb_build_object('id',gen_random_uuid(),'sim_job_id',NULL,'engine_job_id',NULL,'status','done',
          'valid_for_polar',true,'converged',true))).* FROM result_attempts a WHERE a.id=${raw.id}::uuid`, "unsettled"],
      [sql`INSERT INTO progressive_worker_archive_deliveries(sim_job_id,point_content_signature)
        VALUES(${executionId}::uuid,${raw.point})`, "unsettled"],
      [sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
        VALUES(${executionId}::uuid,1,${raw.id}::uuid,${raw.point},gen_random_uuid(),clock_timestamp()+interval '1 hour')`, "unsettled"],
      [sql`INSERT INTO solver_evidence_artifacts(result_id,result_attempt_id,airfoil_id,sim_job_id,kind,storage_key,mime_type,sha256,byte_size)
        SELECT result_id,id,airfoil_id,sim_job_id,'manifest',${`continuation/${executionId}/manifest`},'application/json',${"c".repeat(64)},128
        FROM result_attempts WHERE id=${raw.id}::uuid`, "unsettled-reports"],
      [sql`INSERT INTO result_media(result_id,result_attempt_id,kind,role,storage_key,mime_type)
        VALUES(${raw.result}::uuid,${raw.id}::uuid,'image','instantaneous',${`continuation/${executionId}/image`},'image/png')`, "unsettled-reports"],
      [sql`INSERT INTO result_media_repairs(result_id,result_attempt_id,evidence_signature)
        VALUES(${raw.result}::uuid,${raw.id}::uuid,${raw.point})`, "unsettled-reports"],
    ] as Array<[SQL, string]>) await fork(async connection => {
      await connection.execute(query);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe(outcome);
      expect(await snapshot(connection)).toEqual(changed);
    });
    // Keep the native upload guard active: this is an owned, requested transfer
    // with a canonical object key, not completed archive custody or a fake result.
    await fork(async connection => {
      const uploads = await connection.execute(sql`INSERT INTO sync_brokered_evidence_uploads(idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,
          remote_result_id,remote_result_attempt_id,aoa_deg,engine_job_id,engine_case_slug,bucket,object_key,
          stored_sha256,stored_byte_size,tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,zstd_level,bundled_file_count)
        SELECT gen_random_uuid(),p.promise_id,p.id,${envelope.solverId}::uuid,s.instance_id,${raw.result}::uuid,${raw.id}::uuid,
          -5,${executionId},${source.point.case_slug},'continuation-fixture',${`solver-evidence/v1/sha256/cc/${"c".repeat(64)}.tar.zst`},
          ${"c".repeat(64)},128,${"d".repeat(64)},256,${"e".repeat(64)},64,3,1
        FROM sync_sweep_promise_points p CROSS JOIN registered_remote_solvers s
        WHERE p.promise_id=${promiseId}::uuid AND s.id=${envelope.solverId}::uuid
        RETURNING state,canonical_result_id,canonical_result_attempt_id,canonical_artifact_id`);
      expect(uploads).toEqual([expect.objectContaining({ state: "requested", canonical_result_id: null,
        canonical_result_attempt_id: null, canonical_artifact_id: null })]);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe("unsettled");
      expect(await snapshot(connection)).toEqual(changed);
    });
    for (const bad of [
      { ...receipt, version: 2 }, { ...receipt, executionId: promiseId }, { ...receipt, sequence: "1" },
      { ...receipt, kind: "retained-progressive-diagnostic" },
      { ...receipt, sequence: 0 }, { ...receipt, sequence: 2 }, { ...receipt, remoteResultId: randomUUID() },
      { ...receipt, remoteResultAttemptId: randomUUID() }, { ...receipt, pointContentSignature: "0".repeat(64) },
      { ...receipt, receivedAt: "invalid" }, { ...receipt, extra: true },
      Object.fromEntries(Object.entries(receipt).filter(([key]) => key !== "receivedAt")),
    ]) await fork(async connection => {
      await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${executionId}::uuid,1,${raw.id}::uuid,${raw.point},${JSON.stringify(bad)}::jsonb)`);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
      expect(await snapshot(connection)).toEqual(changed);
    });
    // Read copies preserve production's immutable acknowledgement/report
    // triggers while exercising unacknowledged, unsigned and unstopped input.
    for (const [query, outcome] of [
      [sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`, "no-candidate"],
      [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{result,polars,0,attempts,0,cl}','0.999'::jsonb)`, "unsettled-reports"],
      [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof,execution_stopped}','false'::jsonb)`, "no-candidate"],
    ] as Array<[SQL, string]>) await fork(async connection => {
      await connection.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
        SELECT * FROM public.progressive_worker_reports WHERE sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`SET LOCAL search_path=pg_temp,public`);
      await connection.execute(query);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe(outcome);
      expect(await snapshot(connection)).toEqual(changed);
    });
    // Structurally valid receipt changes require the independently computed
    // hub aggregate, including its exact source row IDs and received timestamp.
    for (const bad of [{ ...receipt, resultId: randomUUID() }, { ...receipt, resultAttemptId: randomUUID() },
      { ...receipt, storageOnly: false },
      { ...receipt, receivedAt: new Date(Date.parse(receipt.receivedAt) + 1000).toISOString() }]) await fork(async connection => {
      await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${executionId}::uuid,1,${raw.id}::uuid,${raw.point},${JSON.stringify(bad)}::jsonb)`);
      const changed = await snapshot(connection);
      expect((await run(connection)).outcome).toBe("no-terminal-proof");
      expect(await snapshot(connection)).toEqual(changed);
    });
    for (const [query, restore] of [
      [sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
        WHERE id=${executionId}::uuid`, sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${executionId}::uuid`],
      [sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${receipt.resultAttemptId}::uuid`,
        sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${receipt.resultAttemptId}::uuid`],
      [sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`,
        sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`],
      [sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE sim_job_id=${executionId}::uuid`,
        sql`UPDATE progressive_cfd_attempts SET active_seconds=0 WHERE sim_job_id=${executionId}::uuid`],
      [sql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),lease_owner='stale-continuation-owner',
          lease_until=clock_timestamp()-interval '1 hour' WHERE id=${envelope.scope.units[0]!.unitId}::uuid`,
        sql`UPDATE progressive_cfd_units SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${envelope.scope.units[0]!.unitId}::uuid`],
    ]) {
      await hub.execute(query);
      try {
        expect((await fixture.readHub())?.terminalReceipt).not.toHaveProperty("failedContinuationSetSignature");
        expect((await run()).outcome).toBe("no-terminal-proof");
        expect(await snapshot()).toEqual(before);
      } finally { await hub.execute(restore); }
    }
    const [originalHubAttempt] = await hub.execute(sql`SELECT evidence_payload FROM result_attempts WHERE id=${receipt.resultAttemptId}::uuid`);
    await hub.execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{cl}','0.999'::jsonb)
      WHERE id=${receipt.resultAttemptId}::uuid`);
    try { await expect(fixture.readHub()).rejects.toThrow(/differs|signed|source|original/i); }
    finally { await hub.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(originalHubAttempt.evidence_payload)}::jsonb
      WHERE id=${receipt.resultAttemptId}::uuid`); }
    for (const query of [
      sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{cl}','0.999'::jsonb) WHERE id=${raw.id}::uuid`,
      sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
        VALUES(${executionId}::uuid,1,${raw.id}::uuid,${raw.point},gen_random_uuid(),clock_timestamp()+interval '1 hour')`,
    ]) await fork(async connection => {
      const racing: typeof fetch = async (input, init) => { const response = await fetcher(input, init); await connection.execute(query); return response; };
      expect((await run(connection, false, racing)).outcome).toBe("changed");
      expect((await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0].status).toBe("active");
    });
  }
  if (cold) {
    // Only signed report storage is cold. No physical or attempt archive is
    // invented to make this zero-activity failure eligible for closure.
    const saved = new Map(fixture.reportObjects.files);
    expect(saved.size).toBeGreaterThan(0);
    for (const fault of ["missing", "corrupt"] as const) {
      const [key, object] = [...saved][0]!;
      if (fault === "missing") fixture.reportObjects.files.delete(key);
      else fixture.reportObjects.files.set(key, { ...object, bytes: Buffer.from("corrupt signed report fixture") });
      try { await expect(fixture.readHub()).rejects.toThrow(/Missing|corrupt|generation|archive|signature|report/i); }
      finally {
        fixture.reportObjects.files.clear();
        for (const [savedKey, savedObject] of saved) fixture.reportObjects.files.set(savedKey, savedObject);
      }
      expect((await fixture.readHub())?.terminalReceipt?.failedContinuationSetSignature).toBe(expected);
    }
  }
  expect(noFetch).not.toHaveBeenCalled();
  expect(await snapshot()).toEqual(before);
  const applied = full ? await fixture.cli("--apply") : await run();
  expect(applied).toMatchObject({ outcome: "reconciled", reports: 1,
    failedContinuationReceipts: 1, failedContinuationSetSignature: expected });
  const [after] = await snapshot() as Record<string, unknown>[];
  const { promise: _oldPromise, points: _oldPoints, ...originalEvidence } = original!;
  const { promise: _newPromise, points: _newPoints, ...retainedEvidence } = after!;
  expect(retainedEvidence).toEqual(originalEvidence);
  expect(after!.promise).toMatchObject({ status: "cancelled", response_payload: { existing: true,
    registeredTerminalMirror: { executionId, solverId: envelope.solverId, sequence: 1, failedContinuationSetSignature: expected } } });
  expect(after!.points).toEqual([expect.objectContaining({ status: "cancelled", aoa_deg: -5 })]);
  expect(after!.attempts).toEqual([expect.objectContaining({ id: raw.id, status: "failed", source: "queued", stalled: true,
    cl: source.point.cl, cd: source.point.cd, cm: source.point.cm, valid_for_polar: false,
    converged: false, unsteady: false, method_key: "openfoam.urans", evidence_archive_id: null,
    evidence_payload: expect.objectContaining({ fidelity: "rans", solver_active_seconds: 0 }) })]);
  for (const key of ["attempt_archives", "attempt_projections", "attempt_storage_events", "archives", "cleanup", "artifacts", "uploads", "media", "media_repairs", "force_histories", "cfd_evidence", "polars"])
    expect(after![key], key).toBeNull();
  expect((await run()).outcome).toBe("no-candidate");
}

async function verifyFailedRenderJourney(fixture: FailedRenderFixture, mixed: boolean) {
  const { db, envelope, reports, attempts, rawReceipts, diagnostics, assignment, fork, snapshot, fetcher } = fixture;
  const executionId = envelope.scope.executionId, promiseId = envelope.promiseId;
  const last = reports.at(-1)!;
  const head = { sequence: last.report.sequence, signature: last.contentSignature, stopSignature: analysisContentHash(last.report.stopProof) };
  const expected = analysisContentHash({ version: 1, kind: "rejected-render-receipts", executionId, promiseId,
    solverId: envelope.solverId, assignmentSignature: envelope.contentSignature, sequence: head.sequence,
    reportSignature: head.signature, stopProofSignature: head.stopSignature,
    receipts: [...rawReceipts].sort((a, b) => a.pointContentSignature < b.pointContentSignature ? -1 : a.pointContentSignature > b.pointContentSignature ? 1 : 0) });
  expect(reports).toHaveLength(mixed ? 70 : 9);
  expect(reports.slice(0, mixed ? 17 : 3).every(entry => entry.report.result === null)).toBe(true);
  expect(attempts.filter(attempt => attempt.raw).map(attempt => attempt.first)).toEqual(mixed ? [18, 35, 52] : [4, 8]);
  expect(rawReceipts).toHaveLength(mixed ? 3 : 2);
  expect(diagnostics).toHaveLength(mixed ? 5 : 0);
  for (const receipt of rawReceipts) {
    expect(Object.keys(receipt).sort()).toEqual(["version", "kind", "executionId", "sequence", "pointContentSignature",
      "resultId", "resultAttemptId", "remoteResultId", "remoteResultAttemptId", "storageOnly", "receivedAt"].sort());
    expect(receipt.receivedAt).toBe(new Date(receipt.receivedAt).toISOString());
    expect(receipt.resultAttemptId).not.toBe(receipt.remoteResultAttemptId);
  }
  expect(assignment.terminalReceipt?.failedRenderSetSignature).toBe(expected);
  const diagnosed = await readCompleteTerminalDiagnostics(db, executionId, envelope, head, promiseId);
  expect(diagnosed.pins).toHaveLength(diagnostics.length);
  expect(diagnosed.signature ?? undefined).toBe(assignment.terminalReceipt?.diagnosticReceiptSetSignature);
  const sequences: number[] = [];
  const dialect = new PgDialect();
  const counted = new Proxy(db, { get(target, property) {
    if (property === "execute") return (query: SQL) => {
      const statement = dialect.sqlToQuery(query);
      if (statement.sql.includes(" AS original")) {
        const sequence = statement.params.find(value => typeof value === "number");
        if (typeof sequence !== "number") throw new Error("Original proof must name one exact report sequence");
        sequences.push(sequence);
      }
      return target.execute(query);
    };
    const value = Reflect.get(target, property);
    return typeof value === "function" ? value.bind(target) : value;
  } });
  const independentlyProved = await readTerminalRenderReceipts(counted, executionId, envelope, head, promiseId, diagnosed);
  expect(independentlyProved?.signature).toBe(expected);
  expect(independentlyProved?.pins).toHaveLength(rawReceipts.length);
  expect(sequences).toEqual(Array.from({ length: reports.length - attempts[0]!.first + 1 }, (_, index) => attempts[0]!.first + index));
  expect(sequences.length).toBeLessThanOrEqual(64);
  expect(new Set(sequences).size).toBe(sequences.length);
  const before = await snapshot();
  const noFetch = async () => { throw new Error("Unproved local evidence must refuse before fetching the hub"); };
  const run = (connection = db, preview = false, transport = fetcher) => reconcileTerminalProgressiveMirror(connection, {
    promiseId, failedRenderReceipts: true, preview, fetcher: transport });
  // The new exception is opt-in. The existing online and every maintenance
  // diagnostic lane still require ordinary archive custody for these RAWs.
  for (const mode of [{}, { longDiagnosticChain: true }, { extendedDiagnosticChain: true }, { completeDiagnosticChain: true }, { failedContinuationReceipts: true }]) {
    expect((await reconcileTerminalProgressiveMirror(db, { promiseId, ...mode, fetcher: noFetch })).outcome)
      .toBe(mode.failedContinuationReceipts ? "unsettled-reports" : "unsettled");
    expect(await snapshot()).toEqual(before);
  }
  for (const mode of [{ longDiagnosticChain: true }, { extendedDiagnosticChain: true }, { completeDiagnosticChain: true }, { failedContinuationReceipts: true }, { bounded: true }])
    await expect(reconcileTerminalProgressiveMirror(db, { promiseId, failedRenderReceipts: true, ...mode, fetcher: noFetch }))
      .rejects.toThrow(/combined|explicit|maintenance|background/i);
  await expect(reconcileTerminalProgressiveMirror(db, { failedRenderReceipts: true, fetcher: noFetch }))
    .rejects.toThrow(/explicit|maintenance|promise/i);
  const preview = await run(db, true);
  expect(preview).toMatchObject({ outcome: "eligible", reports: reports.length, failedRenderReceipts: rawReceipts.length,
    failedRenderSetSignature: expected });
  expect(preview).not.toHaveProperty("reasonCode");
  const mismatchedPreviewHub: typeof fetch = async (input, init) => {
    const response = await fetcher(input, init);
    expect(response.status).toBe(200);
    return Response.json({
      ...await failedRenderAssignmentResponse(response),
      assignment: {
        ...assignment,
        terminalReceipt: { ...assignment.terminalReceipt, failedRenderSetSignature: "0".repeat(64) },
      },
    });
  };
  expect(await run(db, true, mismatchedPreviewHub)).toMatchObject({
    outcome: "no-terminal-proof",
    reasonCode: "hub_failed_receipt_proof_unavailable",
  });
  expect(await run(db, false, mismatchedPreviewHub)).not.toHaveProperty("reasonCode");
  if (!mixed) {
    expect(await fixture.cli("--preview")).toMatchObject({ outcome: "eligible", failedRenderSetSignature: expected });
    for (const [action, extra] of [["--recover", []], ["--preview", ["--complete-diagnostic-chain"]],
      ["--preview", ["--bounded"]]] as const)
      await expect(fixture.cli(action, [...extra])).rejects.toMatchObject({ code: 1 });
  }
  expect(await snapshot()).toEqual(before);

  // Authentication of the terminal head, diagnostics and the extra RAW set
  // are cumulative. A valid RAW signature never substitutes for another gate.
  for (const mutation of [
    { ...assignment, receivedSequence: assignment.receivedSequence - 1 },
    { ...assignment, executionStopped: false },
    { ...assignment, promise: { ...assignment.promise, status: "active" } },
    { ...assignment, envelope: { ...assignment.envelope, solverId: randomUUID() } },
    ...[undefined, "0".repeat(64)].map(signature => ({ ...assignment,
      terminalReceipt: { ...assignment.terminalReceipt, failedRenderSetSignature: signature } })),
    { ...assignment, terminalReceipt: { ...assignment.terminalReceipt, reportSignature: "0".repeat(64) } },
    { ...assignment, terminalReceipt: { ...assignment.terminalReceipt, stopProofSignature: "0".repeat(64) } },
    ...(mixed ? [{ ...assignment, terminalReceipt: { ...assignment.terminalReceipt, diagnosticReceiptSetSignature: "0".repeat(64) } }] : []),
  ]) {
    const tampered: typeof fetch = async (input, init) => {
      // Still traverse the actual authenticated upstream route. Corrupt only
      // the response to prove that the worker independently authenticates it.
      const response = await fetcher(input, init);
      expect(response.status).toBe(200);
      return Response.json({ ...await failedRenderAssignmentResponse(response), assignment: mutation });
    };
    expect((await run(db, false, tampered)).outcome).toBe("no-terminal-proof");
    expect(await snapshot()).toEqual(before);
  }
  const raw = attempts.find(attempt => attempt.raw)!;
  const receipt = rawReceipts.find(receipt => receipt.remoteResultAttemptId === raw.id)!;
  // The producer has its own ownership and acceptance checks. Exercise them
  // on the separate committed hub, so refusal cannot be caused merely by
  // passing a caller-owned transaction to the proof reader.
  await fixture.hub.execute(sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),
    ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${executionId}::uuid`);
  try { expect((await fixture.readHub())?.terminalReceipt).not.toHaveProperty("failedRenderSetSignature"); }
  finally { await fixture.hub.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${executionId}::uuid`); }
  if (mixed) {
    const diagnostic = diagnostics[0]!;
    const [stored] = await fixture.hub.execute(sql`SELECT to_jsonb(d) AS row FROM progressive_remote_diagnostic_receipts d
      WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${diagnostic.pointContentSignature}`);
    await fixture.hub.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts
      WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${diagnostic.pointContentSignature}`);
    try { expect((await fixture.readHub())?.terminalReceipt).not.toHaveProperty("failedRenderSetSignature"); }
    finally { await fixture.hub.execute(sql`INSERT INTO progressive_remote_diagnostic_receipts
      SELECT (jsonb_populate_record(NULL::progressive_remote_diagnostic_receipts,${JSON.stringify(stored.row)}::jsonb)).*`); }
    // Both missing and corrupt cold originals must fail the genuine archive
    // resolver before a hub signature can be issued. Keep the exact blobs.
    const saved = new Map(fixture.memory.objects);
    const originals = [...saved.values()].map(object => Buffer.from(object.bytes));
    for (const fault of ["missing", "changed"] as const) {
      if (fault === "missing") fixture.memory.objects.delete(saved.keys().next().value!);
      fixture.memory.failReads = fault === "changed";
      try { await expect(fixture.readHub()).rejects.toThrow(/archive|original|unavailable|verification|gzip|copy/i); }
      finally {
        fixture.memory.failReads = false;
        fixture.memory.objects.clear();
        for (const [key, object] of saved) fixture.memory.objects.set(key, object);
      }
      expect([...fixture.memory.objects.values()].map(object => object.bytes)).toEqual(originals);
    }
  } else {
    await fixture.hub.execute(sql`UPDATE result_classifications SET state='accepted'
      WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`);
    try { expect((await fixture.readHub())?.terminalReceipt).not.toHaveProperty("failedRenderSetSignature"); }
    finally { await fixture.hub.execute(sql`UPDATE result_classifications SET state='rejected'
      WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`); }
    const [original] = await fixture.hub.execute(sql`SELECT evidence_payload FROM result_attempts WHERE id=${receipt.resultAttemptId}::uuid`);
    await fixture.hub.execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{steady_history,cl,1}','0.999'::jsonb)
      WHERE id=${receipt.resultAttemptId}::uuid`);
    try { await expect(fixture.readHub()).rejects.toThrow(/differs|history|source|original/i); }
    finally { await fixture.hub.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(original.evidence_payload)}::jsonb
      WHERE id=${receipt.resultAttemptId}::uuid`); }
  }
  async function replaceReceipt(connection: DB, value: unknown) {
    await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${raw.point}`);
    await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${executionId}::uuid,${raw.first},${raw.id}::uuid,${raw.point},${JSON.stringify(value)}::jsonb)`);
  }
  for (const bad of [
    { ...receipt, version: 2 }, { ...receipt, executionId: promiseId }, { ...receipt, sequence: String(receipt.sequence) },
    { ...receipt, sequence: receipt.sequence - 1 }, { ...receipt, sequence: reports.length + 1 },
    { ...receipt, remoteResultId: randomUUID() }, { ...receipt, remoteResultAttemptId: randomUUID() },
    { ...receipt, pointContentSignature: "0".repeat(64) },
    { ...receipt, receivedAt: "invalid" }, { ...receipt, extra: true },
    Object.fromEntries(Object.entries(receipt).filter(([key]) => key !== "receivedAt")),
  ]) await fork(async connection => {
    await replaceReceipt(connection, bad);
    const changed = await snapshot(connection);
    expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
    expect(await snapshot(connection)).toEqual(changed);
  });
  for (const bad of [{ ...receipt, resultId: randomUUID() }, { ...receipt, resultAttemptId: randomUUID() },
    { ...receipt, storageOnly: false },
    { ...receipt, receivedAt: new Date(Date.parse(receipt.receivedAt) + 1000).toISOString() }]) await fork(async connection => {
    await replaceReceipt(connection, bad);
    const changed = await snapshot(connection);
    expect((await run(connection)).outcome).toBe("no-terminal-proof");
    expect(await snapshot(connection)).toEqual(changed);
  });
  await fork(async connection => {
    const other = rawReceipts.find(other => other.pointContentSignature !== receipt.pointContentSignature)!;
    await replaceReceipt(connection, { ...receipt, resultId: other.resultId, resultAttemptId: other.resultAttemptId });
    const changed = await snapshot(connection);
    expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
    expect(await snapshot(connection)).toEqual(changed);
  });
  // 0227's native transition guard refuses to omit inline history arrays.
  // Require that exact refusal and a full rollback, instead of assuming this
  // invalid source can reach the terminal proof reader.
  await expect(fork(async connection => {
    await connection.execute(sql`UPDATE result_attempts SET evidence_payload=evidence_payload-'steady_history'
      WHERE id=${raw.id}::uuid`);
  })).rejects.toMatchObject({ code: "P0001", message: failedRenderErrorMessages.ATTEMPT_HISTORY_CUSTODY_REQUIRED });
  expect(await snapshot()).toEqual(before);
  const rejects: Array<[SQL, string]> = [
    [sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{steady_history,cl,1}','0.999'::jsonb)
      WHERE id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`UPDATE result_attempts SET converged=true,status='done' WHERE id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`UPDATE result_attempts SET error='another infrastructure error' WHERE id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`UPDATE result_attempts SET cd='NaN'::double precision WHERE id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`INSERT INTO force_history(result_id,result_attempt_id,t,cl,cd,cm)
      VALUES(${raw.result}::uuid,${raw.id}::uuid,'[0,1]'::jsonb,'[0.2,0.3]'::jsonb,'[0.03,0.03]'::jsonb,'[-0.02,-0.02]'::jsonb)`, "unsettled-reports"],
    [sql`DELETE FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid AND sequence=${raw.first - 1}`, "unsettled-reports"],
    [sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id=${executionId}::uuid AND sequence=${reports.length}`, "unsettled-reports"],
    [sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${executionId}::uuid AND sequence=${reports.length}
      AND result_attempt_id=${raw.id}::uuid`, "unsettled-reports"],
    [sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${raw.point}`, "unsettled-reports"],
    [sql`UPDATE sim_jobs SET status='running' WHERE id=${executionId}::uuid`, "no-candidate"],
    [sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
      WHERE id=${executionId}::uuid`, "no-candidate"],
    [sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`, "no-candidate"],
    [sql`INSERT INTO progressive_worker_archive_deliveries(sim_job_id,point_content_signature)
      VALUES(${executionId}::uuid,${raw.point})`, "unsettled"],
    [sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
      VALUES(${executionId}::uuid,${raw.first},${raw.id}::uuid,${raw.point},gen_random_uuid(),clock_timestamp()+interval '1 hour')`, "unsettled"],
    [sql`INSERT INTO sync_remote_promise_cancellations(promise_id,state) VALUES(${promiseId}::uuid,'retry_wait')`, "unsettled"],
    [sql`INSERT INTO sync_remote_result_deliveries(promise_id,sim_job_id,result_id,result_attempt_id,aoa_deg,generation_key,state)
      SELECT ${promiseId}::uuid,${executionId}::uuid,result_id,id,aoa_deg,${randomUUID()},'pending'
      FROM result_attempts WHERE id=${raw.id}::uuid`, "unsettled"],
    [sql`INSERT INTO progressive_worker_report_conflicts(sim_job_id,sequence,content_signature,report,reason)
      VALUES(${executionId}::uuid,${raw.first},${reports[raw.first - 1]!.contentSignature},'{"conflicting":true}'::jsonb,'rejected-render fixture')`, "unsettled"],
  ];
  for (const [query, outcome] of rejects) await fork(async connection => {
    await connection.execute(query);
    const changed = await snapshot(connection);
    expect((await run(connection, false, noFetch)).outcome).toBe(outcome);
    expect(await snapshot(connection)).toEqual(changed);
  });
  // Acknowledgements are write-once. A rollback-only read copy models an old
  // unacknowledged prefix without disabling the product's immutable trigger.
  await fork(async connection => {
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_reports
      ON COMMIT DROP AS SELECT * FROM public.progressive_worker_reports WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`SET LOCAL search_path=pg_temp,public`);
    await connection.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence=1`);
    const changed = await snapshot(connection);
    expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
    expect(await snapshot(connection)).toEqual(changed);
  });
  // Do not stop checking at an original receipt: a newly declared manifest
  // in the actual next terminal report makes this a physical-archive incident.
  for (const alpha of [envelope.scope.units[0]!.alpha, ...(mixed ? [envelope.scope.units[3]!.alpha] : [])]) await fork(async connection => {
    const later = validateProgressiveRemoteReport({ ...last.report, sequence: last.report.sequence + 1,
      result: { ...last.report.result!, polars: last.report.result!.polars.map(polar => ({ ...polar,
        attempts: polar.attempts!.map(point => point.aoa_deg === alpha ? { ...point,
          evidence_artifacts: [{ kind: "manifest", path: "evidence/evidence_manifest.json", mime_type: "application/json",
            sha256: analysisContentHash({ executionId, later: true }), byte_size: 128 }] } : point) })) } }, envelope);
    await connection.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
      VALUES(${executionId}::uuid,${later.report.sequence},${later.contentSignature},${JSON.stringify(later.report)}::jsonb)`);
    await acknowledgeProgressiveWorkerReport(connection, { executionId, solverId: envelope.solverId,
      sequence: later.report.sequence, contentSignature: later.contentSignature });
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
      VALUES(${executionId}::uuid,${later.report.sequence},${later.contentSignature})`);
    for (const source of progressiveReportedPointSources(later.report.result!)) {
      const attempt = attempts[envelope.scope.units.findIndex(unit => unit.alpha === source.point.aoa_deg)]!;
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,${later.report.sequence},${attempt.id}::uuid,${source.contentSignature})`);
    }
    const changed = await snapshot(connection);
    expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
    expect(await snapshot(connection)).toEqual(changed);
  });
  if (mixed) {
    const diagnostic = attempts.find(attempt => !attempt.raw)!;
    await fork(async connection => {
      await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${diagnostic.point}`);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
      expect(await snapshot(connection)).toEqual(changed);
    });
  }
  // A transfer acquired while the hub responds must win the final locked
  // recheck. The same applies to a changed full original or staging binding.
  for (const query of [
    sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{steady_history,cd,1}','0.5'::jsonb) WHERE id=${raw.id}::uuid`,
    sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
      VALUES(${executionId}::uuid,${raw.first},${raw.id}::uuid,${raw.point},gen_random_uuid(),clock_timestamp()+interval '1 hour')`,
  ]) await fork(async connection => {
    const racing: typeof fetch = async (input, init) => { const response = await fetcher(input, init); await connection.execute(query); return response; };
    expect((await run(connection, false, racing)).outcome).toBe("changed");
    const [promise] = await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
    expect(promise.status).toBe("active");
  });
  expect(await snapshot()).toEqual(before);
  const applied = mixed ? await run() : await fixture.cli("--apply");
  expect(applied).toMatchObject({ outcome: "reconciled", reports: reports.length,
    failedRenderReceipts: rawReceipts.length, failedRenderSetSignature: expected });
  const [after] = await failedRenderState(db, executionId, promiseId);
  const [original] = before as Record<string, unknown>[];
  const { promise: _oldPromise, points: _oldPoints, ...originalEvidence } = original!;
  const { promise: _newPromise, points: _newPoints, ...retainedEvidence } = after!;
  expect(retainedEvidence).toEqual(originalEvidence);
  expect(after!.promise).toMatchObject({ status: "cancelled", response_payload: { existing: true,
    registeredTerminalMirror: { executionId, solverId: envelope.solverId, sequence: reports.length, failedRenderSetSignature: expected } } });
  expect(after!.archives).toBeNull();
  expect(after!.cleanup).toBeNull();
  expect(after!.artifacts).toBeNull();
  expect(after!.media).toBeNull();
  expect(after!.force_histories).toBeNull();
  const kept = after!.attempts as Record<string, unknown>[];
  expect(kept).toHaveLength(attempts.length);
  expect(kept.every(attempt => attempt.status === "failed" && attempt.valid_for_polar === false && attempt.converged === false)).toBe(true);
  expect((after!.classifications as Record<string, unknown>[]).map(verdict => verdict.state)).toEqual(attempts.map(() => "rejected"));
  for (const attempt of kept.filter(attempt => attempts.some(raw => raw.raw && raw.id === attempt.id))) {
    expect(attempt.evidence_archive_id).toBeNull();
    expect((attempt.evidence_payload as { steady_history: { iterations: number[] } }).steady_history.iterations).toHaveLength(1500);
  }
  expect((await run()).outcome).toBe("no-candidate");
}

/** Ordinary attempt receipts retain a different proof from storage-only
 * receipts. Model the measured cross-host topology: progressive ownership and
 * evidence live only on the hub; the worker owns its distinct result identity. */
async function verifyReleasedRenderJourney(fixture: FailedRenderFixture) {
  const { db, envelope, attempts, fork, snapshot, fetcher } = fixture;
  const { promiseId, scope: { executionId } } = envelope;
  const raw = attempts.find(attempt => attempt.raw)!;
  const before = await snapshot();
  const run = (connection: DB, transport: typeof fetch, preview = false) =>
    reconcileTerminalProgressiveMirror(connection, { promiseId, failedRenderReceipts: true, preview, fetcher: transport });
  const noFetch = vi.fn(async () => { throw new Error("Unproved local render should refuse before the hub read"); });
  expect((await reconcileTerminalProgressiveMirror(db, { promiseId, preview: true, fetcher: noFetch })).outcome).toBe("unsettled");
  expect(await run(db, fetcher, true)).toMatchObject({ outcome: "eligible", sequence: 4, reports: 4,
    diagnosticReceipts: 1, failedRenderReceipts: 1 });
  const ownerState = (connection: DB) => connection.execute(sql`SELECT to_jsonb(cell) AS cell,to_jsonb(other) AS owner
    FROM results cell JOIN sim_jobs other ON other.id=cell.sim_job_id WHERE cell.id=${raw.result}::uuid`);
  const owner = await ownerState(db);
  expect(owner[0].cell).toMatchObject({ status: "failed", current_result_attempt_id: null });
  const ownerId = (owner[0].owner as { id: string }).id;
  expect(ownerId).not.toBe(executionId);
  for (const change of [
    sql`UPDATE results SET sim_job_id=${executionId}::uuid,engine_job_id=${executionId} WHERE id=${raw.result}::uuid`,
    sql`UPDATE results SET status='pending' WHERE id=${raw.result}::uuid`,
    sql`UPDATE results SET current_result_attempt_id=${raw.id}::uuid WHERE id=${raw.result}::uuid`,
    sql`UPDATE sim_jobs SET engine_state='completed' WHERE id=${ownerId}::uuid`,
    sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,scope,units,0,token}',
      to_jsonb(${randomUUID()}::text)) WHERE id=${ownerId}::uuid`,
    sql`UPDATE result_attempts SET quality_warnings[1]='changed prefix' WHERE id=${raw.id}::uuid`,
    sql`UPDATE result_attempts SET quality_warnings[3]='released-cell failure quarantined: wrong suffix' WHERE id=${raw.id}::uuid`,
    sql`UPDATE result_attempts SET quality_warnings=array_append(quality_warnings,'extra') WHERE id=${raw.id}::uuid`,
    sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{quality_warnings,0}','"changed"') WHERE id=${raw.id}::uuid`,
    sql`UPDATE result_attempts SET cd=cd+0.001 WHERE id=${raw.id}::uuid`,
    sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
      SELECT sim_job_id,sequence,content_signature FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid AND sequence=3`,
  ]) await fork(async connection => {
    await connection.execute(change);
    const changed = await snapshot(connection);
    expect((await run(connection, noFetch)).outcome).toBe("unsettled-reports");
    expect(await snapshot(connection)).toEqual(changed);
  });
  expect(noFetch).not.toHaveBeenCalled();
  await fork(async connection => {
    const racing: typeof fetch = async (input, init) => {
      const response = await fetcher(input, init);
      await connection.execute(sql`UPDATE sim_jobs SET engine_state='completed' WHERE id=${ownerId}::uuid`);
      return response;
    };
    expect((await run(connection, racing)).outcome).toBe("changed");
  });
  expect(await snapshot()).toEqual(before);
  await verifyOrdinaryFailedReceiptJourney(fixture, false, true, true);
  expect(await ownerState(db)).toEqual(owner);
}

async function verifyOrdinaryFailedReceiptJourney(fixture: FailedRenderFixture, full: boolean, cold: boolean, released = false) {
  const { db, hub, envelope, reports, attempts, rawReceipts, assignment, fork, snapshot, fetcher } = fixture;
  const executionId = envelope.scope.executionId, promiseId = envelope.promiseId;
  const continuation = envelope.scope.continuation !== undefined;
  const kind = continuation ? "failed-continuation-receipts" : "rejected-render-receipts";
  const signatureKey = continuation ? "failedContinuationSetSignature" : "failedRenderSetSignature";
  const proofOptions = continuation ? { failedContinuationReceipts: true } : { failedRenderReceipts: true };
  const last = reports.at(-1)!;
  const receipts = [...rawReceipts].sort((a, b) => a.pointContentSignature < b.pointContentSignature ? -1 : 1);
  const originals = receipts.map(receipt => {
    const report = reports[receipt.sequence - 1]!.report;
    const source = progressiveReportedPointSources(report.result!).find(source => source.contentSignature === receipt.pointContentSignature)!;
    const projection = progressiveRemotePointProjection({ ...source, report, envelope });
    return { receipt, source, projection, proof: {
      pointContentSignature: receipt.pointContentSignature,
      attemptToken: envelope.scope.units.find(unit => unit.alpha === source.point.aoa_deg)!.token,
      evidenceSignature: analysisContentHash(projection.evidencePayload),
      solverActiveSeconds: source.point.solver_active_seconds!,
      receivedAt: receipt.receivedAt,
    } };
  });
  const hashInput = { version: 1, kind, executionId, promiseId, solverId: envelope.solverId,
    assignmentSignature: envelope.contentSignature, sequence: last.report.sequence, reportSignature: last.contentSignature,
    stopProofSignature: analysisContentHash(last.report.stopProof),
    ...(continuation ? { continuation: envelope.scope.continuation } : {}), receipts };
  const expected = analysisContentHash({ ...hashInput, ordinaryProofs: originals.map(entry => entry.proof) });
  expect(rawReceipts).toHaveLength(continuation || released ? 1 : fixture.diagnostics.length ? 3 : 2);
  expect(assignment.terminalReceipt?.[signatureKey]).toBe(expected);
  expect(expected).not.toBe(analysisContentHash(hashInput));
  const before = await snapshot();
  const [workerState] = before as Record<string, unknown>[];
  const hubBefore = await snapshot(hub);
  const [hubState] = hubBefore as Record<string, unknown>[];
  const [workerOwnership] = await db.execute(sql`SELECT
    (SELECT count(*)::integer FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid) AS attempts,
    (SELECT count(*)::integer FROM progressive_cfd_evidence evidence JOIN result_attempts attempt
      ON attempt.id=evidence.result_attempt_id WHERE attempt.sim_job_id=${executionId}::uuid) AS evidence`);
  expect(workerOwnership).toEqual({ attempts: 0, evidence: 0 });
  expect(workerState!.cfd_attempts).toBeNull();
  expect(workerState!.cfd_units).toBeNull();
  expect(workerState!.cfd_evidence).toBeNull();
  expect(workerState!.canonical_selections).toBeNull();
  expect(hubState!.canonical_selections).toBeNull();
  expect((hubState!.cfd_evidence as unknown[])).toHaveLength(receipts.length);
  for (const unit of hubState!.cfd_units as Record<string, unknown>[])
    expect(unit).toMatchObject({ state: "pending", lease_token: null, lease_owner: null, lease_until: null });
  for (const { receipt, projection, proof } of originals) {
    const local = attempts.find(attempt => attempt.id === receipt.remoteResultAttemptId)!;
    expect(receipt).toMatchObject({ version: 1, kind: "retained-progressive-attempt", executionId,
      remoteResultId: local.result, remoteResultAttemptId: local.id, storageOnly: false });
    expect(receipt.resultId).not.toBe(local.result);
    expect(receipt.resultAttemptId).not.toBe(local.id);
    expect(receipt.receivedAt).toBe(new Date(receipt.receivedAt).toISOString());
    // Transport arrives after the physical stop, under its separate attempt
    // lease. These timestamps must never be treated as the same event.
    expect(Date.parse(receipt.receivedAt)).toBeGreaterThan(Date.parse(last.report.stopProof!.observed_at));
    expect(proof.evidenceSignature).not.toBe(receipt.pointContentSignature);
    const [bound] = await hub.execute(sql`SELECT evidence.attempt_token,evidence.evidence_signature,
      evidence.solver_active_seconds,evidence.budget_guard_exhausted,attempt.active_seconds,attempt.outcome,
      attempt.sim_job_id,(attempt.finished_at IS NOT NULL) AS finished,
      (receipt.received_at<=attempt.lease_until) AS within_lease,receipt.received_at,
      cell.id AS result_id,cell.status,cell.current_result_attempt_id,cell.current_result_interpretation_id,
      cell.current_canonical_selection_id,raw.valid_for_polar,raw.converged,raw.unsteady,raw.regime,raw.source,
      raw.evidence_archive_id,raw.evidence_storage_event_id
      FROM progressive_remote_evidence_receipts receipt JOIN result_attempts raw ON raw.id=receipt.result_attempt_id
      JOIN results cell ON cell.id=raw.result_id
      JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
      WHERE raw.id=${receipt.resultAttemptId}::uuid`);
    expect(bound).toMatchObject({ attempt_token: proof.attemptToken, evidence_signature: proof.evidenceSignature,
      solver_active_seconds: continuation ? 0 : 48, budget_guard_exhausted: false, active_seconds: continuation ? 0 : 48,
      outcome: "failed", sim_job_id: executionId, finished: true, within_lease: true, result_id: receipt.resultId,
      status: "failed", current_result_attempt_id: null, current_result_interpretation_id: null,
      current_canonical_selection_id: null, valid_for_polar: false, converged: false, unsteady: false, regime: "rans", source: "queued" });
    // PostgreSQL retains microseconds; the immutable wire receipt uses the
    // same millisecond ISO projection as the production receipt writer.
    expect((bound.received_at instanceof Date ? bound.received_at : new Date(String(bound.received_at))).toISOString()).toBe(receipt.receivedAt);
    expect(Boolean(bound.evidence_archive_id)).toBe(cold);
    expect(Boolean(bound.evidence_storage_event_id)).toBe(cold);
    const retained = JSON.parse(await readAttemptEvidenceText(hub, progressiveRetentionReader()!, receipt.resultAttemptId,
      { requireArchiveRead: cold }));
    expect(retained).toEqual(projection.evidencePayload);
    if (!continuation) expect(retained.steady_history.cl).toHaveLength(1500);
  }
  if (continuation) {
    expect(hubState!.attempt_archives).toBeNull();
    expect(hubState!.attempt_storage_events).toBeNull();
  } else if (cold) {
    expect(hubState!.attempt_archives as unknown[]).toHaveLength(receipts.length);
    expect(hubState!.attempt_projections as unknown[]).toHaveLength(receipts.length);
  }
  const run = (connection = db, preview = false, transport: typeof fetch = fetcher) =>
    reconcileTerminalProgressiveMirror(connection, { promiseId, ...proofOptions, preview, fetcher: transport });
  const noFetch = vi.fn(async () => { throw new Error("Changed local ordinary custody must refuse before fetching the hub"); });
  expect(await run(db, true)).toMatchObject({ outcome: "eligible", reports: reports.length, [signatureKey]: expected });
  expect(await snapshot()).toEqual(before);

  if (full) {
    const { receipt, proof } = originals[0]!;
    const raw = attempts.find(attempt => attempt.id === receipt.remoteResultAttemptId)!;
    const [stored] = await hub.execute(sql`SELECT to_jsonb(evidence) AS evidence,to_jsonb(attempt) AS attempt
      FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
      WHERE evidence.result_attempt_id=${receipt.resultAttemptId}::uuid`);
    const attemptRow = stored.attempt as Record<string, unknown>;
    const evidenceRow = stored.evidence as Record<string, unknown>;
    const restoreEvidence = sql`INSERT INTO progressive_cfd_evidence
      SELECT (jsonb_populate_record(NULL::progressive_cfd_evidence,${JSON.stringify(evidenceRow)}::jsonb)).*`;
    const restoreAttempt = sql`UPDATE progressive_cfd_attempts SET sim_job_id=${executionId}::uuid,
      active_seconds=${proof.solverActiveSeconds},outcome='failed',
      finished_at=${String(attemptRow.finished_at)}::timestamptz,lease_until=${String(attemptRow.lease_until)}::timestamptz
      WHERE token=${proof.attemptToken}::uuid`;
    const hubDrift: Array<[string, SQL[], SQL[]]> = [
      ["missing progressive evidence", [sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`], [restoreEvidence]],
      ["changed measured duration", [sql`UPDATE progressive_cfd_attempts SET active_seconds=active_seconds+1
        WHERE token=${proof.attemptToken}::uuid`], [restoreAttempt]],
      ["changed progressive job binding", [sql`UPDATE progressive_cfd_attempts SET sim_job_id=NULL
        WHERE token=${proof.attemptToken}::uuid`], [restoreAttempt]],
      ["changed terminal outcome", [sql`UPDATE progressive_cfd_attempts SET outcome='cancelled'
        WHERE token=${proof.attemptToken}::uuid`], [restoreAttempt]],
      ["missing terminal finish", [sql`UPDATE progressive_cfd_attempts SET finished_at=NULL
        WHERE token=${proof.attemptToken}::uuid`], [restoreAttempt]],
      // One microsecond outside the lease must fail even when JavaScript
      // would project receipt and lease to the same millisecond.
      ["receipt outside original lease", [sql`UPDATE progressive_cfd_attempts SET lease_until=(
        SELECT received_at-interval '1 microsecond' FROM progressive_remote_evidence_receipts
        WHERE result_attempt_id=${receipt.resultAttemptId}::uuid) WHERE token=${proof.attemptToken}::uuid`], [restoreAttempt]],
      ["accepted hub classification", [sql`UPDATE result_classifications SET state='accepted'
        WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`], [sql`UPDATE result_classifications SET state='rejected'
        WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`]],
    ];
    const changeEligibility = sql`UPDATE result_attempts SET valid_for_polar=true
      WHERE id=${receipt.resultAttemptId}::uuid`;
    if (cold) {
      // Migration 0227 forbids changing scientific metadata after archival.
      // The inline sibling still exercises the same drift through the API.
      await expect(hub.execute(changeEligibility)).rejects.toMatchObject({
        code: "P0001", message: failedRenderErrorMessages.ARCHIVED_SCIENCE_LOCKED,
      });
      expect(await snapshot(hub)).toEqual(hubBefore);
    } else {
      hubDrift.push(["polar eligibility changed", [changeEligibility], [sql`UPDATE result_attempts
        SET valid_for_polar=false WHERE id=${receipt.resultAttemptId}::uuid`]]);
    }
    if (!cold) for (const [label, patch] of [
      ["point hash substituted for evidence digest", { evidence_signature: receipt.pointContentSignature }],
      ["changed evidence duration", { solver_active_seconds: proof.solverActiveSeconds + 1 }],
      ["exhausted evidence guard", { budget_guard_exhausted: true }],
    ] as const) hubDrift.push([label, [
      sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`,
      sql`INSERT INTO progressive_cfd_evidence SELECT (jsonb_populate_record(NULL::progressive_cfd_evidence,
        ${JSON.stringify({ ...evidenceRow, ...patch })}::jsonb)).*`,
    ], [sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`, restoreEvidence]]);
    for (const [label, mutations, restores] of hubDrift) {
      try {
        for (const query of mutations) await hub.execute(query);
        expect((await fixture.readHub())?.terminalReceipt, label).not.toHaveProperty(signatureKey);
        expect((await run()).outcome, label).toBe("no-terminal-proof");
        expect(await snapshot(), label).toEqual(before);
      } finally { for (const query of restores) await hub.execute(query); }
      expect((await fixture.readHub())?.terminalReceipt?.[signatureKey], label).toBe(expected);
    }
    async function replaceReceipt(connection: DB, value: unknown) {
      await connection.execute(sql`DELETE FROM progressive_worker_hub_receipts
        WHERE sim_job_id=${executionId}::uuid AND point_content_signature=${raw.point}`);
      await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${executionId}::uuid,${raw.first},${raw.id}::uuid,${raw.point},${JSON.stringify(value)}::jsonb)`);
    }
    for (const value of [
      { ...receipt, storageOnly: true }, { ...receipt, resultId: randomUUID() }, { ...receipt, resultAttemptId: randomUUID() },
      { ...receipt, receivedAt: new Date(Date.parse(receipt.receivedAt) + 1).toISOString() },
    ]) await fork(async connection => {
      await replaceReceipt(connection, value);
      const changed = await snapshot(connection);
      expect((await run(connection)).outcome).toBe("no-terminal-proof");
      expect(await snapshot(connection)).toEqual(changed);
    });
    await fork(async connection => {
      await replaceReceipt(connection, { ...receipt, receivedAt: receipt.receivedAt.replace("Z", "+00:00") });
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
      expect(await snapshot(connection)).toEqual(changed);
    });
    for (const query of [
      sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{solver_active_seconds}',
        to_jsonb(${proof.solverActiveSeconds + 1}::double precision)) WHERE id=${raw.id}::uuid`,
      sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${raw.id}::uuid`,
      sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${raw.id}::uuid`,
    ]) await fork(async connection => {
      await connection.execute(query);
      const changed = await snapshot(connection);
      expect((await run(connection, false, noFetch)).outcome).toBe("unsettled-reports");
      expect(await snapshot(connection)).toEqual(changed);
    });
    for (const query of [
      sql`UPDATE results SET status='pending' WHERE id=${raw.result}::uuid`,
      sql`UPDATE sync_sweep_promises SET request_payload=jsonb_set(request_payload,'{progressiveExecutionId}',
        to_jsonb(${randomUUID()}::text)) WHERE id=${promiseId}::uuid`,
      sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`,
      sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,scope,units,0,token}',
        to_jsonb(${randomUUID()}::text)) WHERE id=${executionId}::uuid`,
    ]) await fork(async connection => {
      const racing: typeof fetch = async (input, init) => { const response = await fetcher(input, init); await connection.execute(query); return response; };
      expect((await run(connection, false, racing)).outcome).toBe("changed");
      expect((await connection.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0].status).toBe("active");
    });
  }
  if (cold) {
    const saved = new Map(fixture.memory.objects);
    expect(saved.size).toBeGreaterThan(0);
    for (const fault of ["missing", "corrupt"] as const) {
      try {
        if (fault === "missing") fixture.memory.objects.delete(saved.keys().next().value!);
        else fixture.memory.failReads = true;
        await expect(fixture.readHub()).rejects.toThrow(/archive|original|unavailable|verification|gzip|copy/i);
      } finally {
        fixture.memory.failReads = false;
        fixture.memory.objects.clear();
        for (const [key, object] of saved) fixture.memory.objects.set(key, object);
      }
      expect((await fixture.readHub())?.terminalReceipt?.[signatureKey]).toBe(expected);
    }
  }
  if ((continuation || released) && fixture.reportObjects.files.size) {
    const saved = new Map(fixture.reportObjects.files);
    for (const fault of ["missing", "corrupt"] as const) {
      const [key, object] = [...saved][0]!;
      try {
        if (fault === "missing") fixture.reportObjects.files.delete(key);
        else fixture.reportObjects.files.set(key, { ...object, bytes: Buffer.from("corrupt ordinary continuation report fixture") });
        await expect(fixture.readHub()).rejects.toThrow(/Missing|corrupt|generation|archive|signature|report/i);
      } finally {
        fixture.reportObjects.files.clear();
        for (const [savedKey, savedObject] of saved) fixture.reportObjects.files.set(savedKey, savedObject);
      }
      expect((await fixture.readHub())?.terminalReceipt?.[signatureKey]).toBe(expected);
    }
  }
  expect(noFetch).not.toHaveBeenCalled();
  expect(await snapshot()).toEqual(before);
  expect(await snapshot(hub)).toEqual(hubBefore);
  expect(await run()).toMatchObject({ outcome: "reconciled", reports: reports.length, [signatureKey]: expected });
  const [after] = await snapshot() as Record<string, unknown>[];
  const { promise: _oldPromise, points: _oldPoints, ...originalEvidence } = workerState!;
  const { promise: _newPromise, points: _newPoints, ...retainedEvidence } = after!;
  expect(retainedEvidence).toEqual(originalEvidence);
  expect(after!.promise).toMatchObject({ status: "cancelled", response_payload: { existing: true,
    registeredTerminalMirror: { executionId, solverId: envelope.solverId, sequence: reports.length, [signatureKey]: expected } } });
  expect((after!.points as Record<string, unknown>[]).every(point => point.status !== "active")).toBe(true);
  expect((after!.attempts as Record<string, unknown>[]).every(attempt => attempt.status === "failed" &&
    attempt.valid_for_polar === false && attempt.source === "queued" && attempt.converged === false && attempt.unsteady === false)).toBe(true);
  for (const key of ["attempt_archives", "attempt_projections", "attempt_storage_events", "archives", "cleanup", "artifacts", "uploads",
    "media", "media_repairs", "force_histories", "cfd_attempts", "cfd_units", "cfd_evidence", "canonical_selections", "polars"])
    expect(after![key], key).toBeNull();
  expect(await snapshot(hub)).toEqual(hubBefore);
  expect((await run()).outcome).toBe("no-candidate");
}

/** Messages, SQL parameters, child-process output and object assertions may
 * contain credentials or scientific payloads. Emit only diagnostic metadata;
 * fixed fixture labels and repository source frames identify the failing check.
 * Flatten it into the aggregate message because Vitest omits nested errors. */
function failedRenderFailure(label: string, cause: unknown): Error {
  const scalar = (value: unknown): string => {
    if (value === null || value === undefined || typeof value === "boolean" || typeof value === "number")
      return String(value);
    if (typeof value === "string") {
      if (["eligible", "reconciled", "no-candidate", "unsettled", "unsettled-reports", "no-terminal-proof", "changed",
        "inactive-role", "recently-inspected", "checking", "busy",
        "failed", "rejected", "accepted", "done", "rans", "hard_solver", "infrastructure"].includes(value))
        return JSON.stringify(value);
      return `string(length=${value.length}, contents redacted)`;
    }
    if (Array.isArray(value)) return `array(length=${value.length}, contents redacted)`;
    if (typeof value === "object") {
      const object = value as Record<string, unknown>;
      const checks = ["outcome", "reports", "failedRenderReceipts"].flatMap(key =>
        Object.hasOwn(object, key) && (object[key] === null || ["undefined", "string", "boolean", "number"].includes(typeof object[key]))
          ? [`${key}=${scalar(object[key])}`] : []);
      return `object(${checks.length ? checks.join(", ") + "; " : ""}contents redacted)`;
    }
    return `${typeof value}(redacted)`;
  };
  const databaseErrors: Record<string, string> = {
    "23502": "not-null violation", "23503": "foreign-key violation", "23505": "unique violation",
    "23514": "check violation", "22P02": "invalid input syntax", "42703": "undefined column",
    "42P01": "undefined table", "42601": "syntax error", "42804": "datatype mismatch", "25P02": "transaction already failed",
    "P0001": "raised exception",
  };
  const details: string[] = [];
  const seen = new Set<unknown>();
  let current = cause;
  for (let depth = 0; current !== undefined && depth < 4 && !seen.has(current); depth++) {
    seen.add(current);
    if (current === null || typeof current !== "object") {
      details.push(`${depth ? "caused by " : ""}non-Error throw: ${scalar(current)}`);
      current = undefined;
      break;
    }
    const error = current as Record<string, unknown>;
    const name = typeof error.name === "string" &&
      ["Error", "AssertionError", "AggregateError", "TypeError", "RangeError", "SyntaxError", "PostgresError"].includes(error.name)
      ? error.name : "Error";
    const fields = [name];
    const knownFailure = Object.entries(failedRenderErrorMessages).find(([, message]) => message === error.message);
    if (knownFailure) fields.push(`contract=${knownFailure[0]}`);
    if (typeof error.code === "string" && /^[0-9A-Z]{5}$/.test(error.code))
      fields.push(`SQLSTATE=${error.code}${databaseErrors[error.code] ? ` (${databaseErrors[error.code]})` : ""}`);
    else if (typeof error.code === "number") fields.push(`exit=${error.code}`);
    // Positions and PostgreSQL source identifiers locate parser failures without
    // disclosing the statement, parameters, detail, hint or internal query.
    for (const key of ["position", "internal_position", "line"])
      if ((typeof error[key] === "string" || typeof error[key] === "number") &&
        /^[1-9][0-9]{0,9}$/.test(String(error[key])))
        fields.push(`${key}=${error[key]}`);
    if (typeof error.file === "string" && /^[a-zA-Z_][a-zA-Z0-9_]{0,95}\.[cly]$/.test(error.file))
      fields.push(`file=${error.file}`);
    if (typeof error.routine === "string" && /^[a-zA-Z_][a-zA-Z0-9_]{0,95}$/.test(error.routine))
      fields.push(`routine=${error.routine}`);
    for (const key of ["table_name", "column_name", "constraint_name"])
      if (typeof error[key] === "string" && /^[a-z][a-z0-9_]{0,95}$/.test(error[key]))
        fields.push(`${key}=${error[key]}`);
    for (const key of ["actual", "expected"])
      if (Object.hasOwn(error, key)) fields.push(`${key}=${scalar(error[key])}`);
    if (fields.length === 1) fields.push("message redacted");
    details.push(`${depth ? "caused by " : ""}${fields.join("; ")}`);
    const frames = typeof error.stack === "string" ? error.stack.slice(-16_384).split("\n")
      .filter(line => /^\s*at\s/.test(line))
      .map(line => line.match(/((?:(?:apps\/(?:api|sweeper)|packages\/db)\/)?(?:src|test|test-support)\/[a-zA-Z0-9_./-]+\.[cm]?[jt]sx?:\d+:\d+)(?:\)|$)/)?.[1])
      .filter((frame): frame is string => frame !== undefined) : [];
    for (const frame of [...new Set(frames)].slice(0, 3)) details.push(`  at ${frame.slice(0, 180)}`);
    current = error.cause;
  }
  if (!details.length) details.push("non-Error throw: undefined");
  if (current !== undefined) details.push("[cause chain truncated]");
  return new Error(`${label.slice(0, 160)}\n${details.join("\n")}`.slice(0, 4096));
}

function failedRenderAggregate(failures: Error[]) {
  return new AggregateError(failures, `Rejected-render custody integration failed (${failures.length} scenarios)\n` +
    failures.map(failure => failure.message).join("\n\n"));
}

describe("named rejected-render receipt custody over authenticated PostgreSQL integration", () => {
  // Vitest's test deadline does not cancel the callback. Drain its fixture and
  // database/server teardown before any sibling can borrow process-wide state.
  // A deadline remains a failure even if the late callback eventually passes.
  beforeEach(async () => { await failedRenderRun; }, 300_000);
  afterEach(async () => { await failedRenderRun; }, 300_000);

  it("keeps bounded scenario labels, causes, scalar checks and source frames without private error data", () => {
    const privateText = "private-render-fixture-sentinel";
    const databaseError = Object.assign(new Error(`postgresql://fixture:${privateText}@database.invalid/aerodb`), {
      name: "PostgresError", code: "23503", table_name: "progressive_worker_hub_receipts",
      constraint_name: "progressive_worker_hub_receipts_source_fk", detail: privateText,
      stack: `PostgresError: ${privateText}\n    at insert (packages/db/src/progressive-remote-evidence-receipts.ts:45:9)`,
    });
    const queryError = new Error(`Failed query: INSERT ${privateText}\nparams: ${privateText}`, { cause: databaseError });
    const assertionError = Object.assign(new Error(privateText), {
      name: "AssertionError", actual: "unsettled-reports", expected: "eligible",
      stack: `AssertionError: ${privateText}\n    at verify (apps/sweeper/test/progressive-terminal-mirror.test.ts:3200:3)`,
    });
    const syntaxError = Object.assign(new Error(privateText), {
      name: "PostgresError", code: "42601", position: "1234", internal_position: 56,
      file: "scan.l", line: "1244", routine: "scanner_yyerror",
      detail: privateText, hint: privateText, where: privateText,
      query: privateText, internal_query: privateText, parameters: [privateText],
    });
    const failures = [failedRenderFailure("warm GOE29B custody", queryError),
      failedRenderFailure("cold mixed GOE369 custody", assertionError),
      failedRenderFailure("ordinary continuation SQL syntax", syntaxError),
      failedRenderFailure("redacted object check", Object.assign(new Error(privateText), {
        actual: { outcome: "unsettled-reports", reports: 70, authorization: privateText, report: privateText }, expected: privateText,
      }))];
    const aggregate = failedRenderAggregate(failures);
    expect(aggregate.message).toContain("warm GOE29B custody");
    expect(aggregate.message).toContain("cold mixed GOE369 custody");
    expect(aggregate.message).toContain("caused by PostgresError; SQLSTATE=23503 (foreign-key violation)");
    expect(aggregate.message).toContain("PostgresError; SQLSTATE=42601 (syntax error); position=1234; internal_position=56; line=1244; file=scan.l; routine=scanner_yyerror");
    expect(aggregate.message).toContain("table_name=progressive_worker_hub_receipts");
    expect(aggregate.message).toContain('actual="unsettled-reports"; expected="eligible"');
    expect(aggregate.message).toContain('actual=object(outcome="unsettled-reports", reports=70; contents redacted)');
    expect(aggregate.message).toContain("packages/db/src/progressive-remote-evidence-receipts.ts:45:9");
    expect(aggregate.message).toContain("apps/sweeper/test/progressive-terminal-mirror.test.ts:3200:3");
    for (const error of [aggregate, ...aggregate.errors]) {
      expect(error.message).not.toContain(privateText);
      expect(error.message).not.toContain("postgresql://");
      expect(error).not.toHaveProperty("cause");
    }
    for (const invalid of [privateText, "1 " + privateText, -1, 0, 1.5, "1e3", "9".repeat(11)]) {
      const redacted = failedRenderFailure("unsafe PostgreSQL diagnostics", Object.assign(new Error(privateText), {
        position: invalid, internal_position: invalid, line: invalid,
        file: "/private/" + privateText + ".c", routine: privateText,
      }));
      for (const field of ["position=", "internal_position=", "line=", "file=", "routine=", privateText])
        expect(redacted.message).not.toContain(field);
    }
    const cyclic = Object.assign(new Error(privateText), { cause: null as unknown, actual: [privateText] });
    cyclic.cause = cyclic;
    const bounded = failedRenderFailure("bounded cause", cyclic);
    expect(bounded.message).toContain("actual=array(length=1, contents redacted)");
    expect(bounded.message).toContain("[cause chain truncated]");
    expect(bounded.message.length).toBeLessThanOrEqual(4096);
    let deep: Error = databaseError;
    for (let depth = 0; depth < 8; depth++) deep = new Error(privateText, { cause: deep });
    const truncated = failedRenderFailure("bounded depth", deep);
    expect(truncated.message).toContain("[cause chain truncated]");
    expect(truncated.message).not.toContain(privateText);
    expect(truncated.message.length).toBeLessThanOrEqual(4096);
    for (const [contract, message] of Object.entries(failedRenderErrorMessages)) {
      const known = failedRenderFailure("known custody failure", Object.assign(new Error(message), {
        detail: privateText, query: privateText,
      }));
      expect(known.message).toContain(`contract=${contract}`);
      expect(known.message).not.toContain(message);
      expect(known.message).not.toContain(privateText);
      const unknown = failedRenderFailure("unrecognized custody failure", new Error(message + privateText));
      expect(unknown.message).not.toContain(`contract=${contract}`);
      expect(unknown.message).not.toContain(privateText);
    }
  });

  describe.sequential("preserves warm GOE29B and cold mixed GOE369 failures, enforces both independent proofs and all bounded maintenance controls", () => {
    let hosts: Parameters<typeof withFailedRenderMirror>[0];
    let databaseRun: Promise<void> | undefined;
    let releaseDatabases!: () => void;
    const released = new Promise<void>(resolve => { releaseDatabases = resolve; });

    // Keep the existing three database copies (isolated source, hub, worker)
    // once for all ten cases, rather than copying the same source per test.
    beforeAll(async () => {
      let markReady!: () => void;
      const ready = new Promise<void>(resolve => { markReady = resolve; });
      databaseRun = withFailedRenderDatabases(async (hub, worker, base) => {
        const [database] = await worker.sql`SELECT current_database() AS name`;
        const workerUrl = new URL(databaseUrl());
        workerUrl.pathname = "/" + String(database.name);
        hosts = { hub: hub.db, worker: worker.db, base, workerUrl: workerUrl.href };
        markReady();
        await released;
      });
      // Fixture setup failures reject the hook instead of leaving it waiting
      // for readiness. The original promise also stays owned by afterAll.
      await Promise.race([ready, databaseRun]);
    }, 300_000);

    afterAll(async () => {
      try { await failedRenderRun; }
      finally {
        releaseDatabases();
        await databaseRun;
      }
    }, 300_000);

    const scenarios: Array<{
      label: string;
      shape: FailedRenderShape;
      verify: (fixture: FailedRenderFixture) => Promise<void>;
    }> = [
      { label: "warm GOE29B custody", shape: { mixed: false },
        verify: fixture => verifyFailedRenderJourney(fixture, false) },
      { label: "cold mixed GOE369 custody", shape: { mixed: true, cold: true },
        verify: fixture => verifyFailedRenderJourney(fixture, true) },
      { label: "ordinary warm render receipts with hub-only progressive evidence", shape: { mixed: false, ordinaryReceipt: true },
        verify: fixture => verifyOrdinaryFailedReceiptJourney(fixture, true, false) },
      { label: "ordinary render receipts with archived hub histories", shape: { mixed: true, cold: true, ordinaryReceipt: true },
        verify: fixture => verifyOrdinaryFailedReceiptJourney(fixture, true, true) },
      { label: "quarantined ordinary render after a signed running heartbeat", shape: {
        mixed: true, ordinaryReceipt: true, releasedRender: "heartbeat", cold: true, coldReport: true },
        verify: verifyReleasedRenderJourney },
      ...(["advanced", "changed-point"] as const).map(releasedRender => ({
        label: `reject render heartbeat history with ${releasedRender}`,
        shape: { mixed: true, ordinaryReceipt: true, releasedRender },
        verify: async (fixture: FailedRenderFixture) => {
          expect(fixture.assignment.terminalReceipt).not.toHaveProperty("failedRenderSetSignature");
          const before = await fixture.snapshot();
          expect((await reconcileTerminalProgressiveMirror(fixture.db, { promiseId: fixture.envelope.promiseId,
            failedRenderReceipts: true, fetcher: fixture.fetcher })).outcome)
            .toBe(releasedRender === "advanced" ? "unsettled-reports" : "no-terminal-proof");
          expect(await fixture.snapshot()).toEqual(before);
        },
      })),
      ...[
        { mixed: true, diagnosticOnly: true },
        { mixed: true, extraPosition: true },
        { mixed: true, first: 66, reports: 129 },
        { mixed: true, first: 66, reports: 129, ordinaryReceipt: true },
        { mixed: true, reports: 82 },
      ].map(shape => ({
        label: `proof cap ${JSON.stringify(shape)}`, shape,
        verify: async (fixture: FailedRenderFixture) => {
          expect(fixture.assignment.terminalReceipt).not.toHaveProperty("failedRenderSetSignature");
          const before = await fixture.snapshot();
          const unexpected = async () => { throw new Error("Over-cap proof must refuse before the hub fetch"); };
          expect((await reconcileTerminalProgressiveMirror(fixture.db, { promiseId: fixture.envelope.promiseId,
            failedRenderReceipts: true, preview: true, fetcher: unexpected })).outcome).toBe("unsettled-reports");
          expect(await fixture.snapshot()).toEqual(before);
        },
      })),
      // Both independent limits are inclusive: 128 headers with exactly 64
      // post-source originals remain valid without reading the 64 empty prefix.
      { label: "inclusive 128-header / 64-original boundary", shape: { mixed: true, first: 65, reports: 128 },
        verify: async fixture => {
          const before = await fixture.snapshot();
          expect(fixture.assignment.terminalReceipt?.failedRenderSetSignature).toMatch(/^[a-f0-9]{64}$/);
          const preview = await reconcileTerminalProgressiveMirror(fixture.db, { promiseId: fixture.envelope.promiseId,
            failedRenderReceipts: true, preview: true, fetcher: fixture.fetcher });
          expect(preview).toMatchObject({ outcome: "eligible", reports: 128, failedRenderReceipts: 3,
            failedRenderSetSignature: fixture.assignment.terminalReceipt?.failedRenderSetSignature });
          expect(await fixture.snapshot()).toEqual(before);
        },
      },
    ];

    // Each original scenario gets its own unchanged 600-second test bound.
    // The governed suite still owns the same 1200-second outer deadline.
    for (const { label, shape, verify } of scenarios) {
      it(label, async () => {
        failedRenderRun = (async () => {
          const failures: Error[] = [];
          const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
          const started = Date.now();
          console.info(JSON.stringify({ fixture: "rejected-render", scenario: label, phase: "started" }));
          try { await withFailedRenderMirror(hosts, shape, verify); }
          catch (cause) { failures.push(failedRenderFailure(label, cause)); }
          finally {
            try { expect(process.env.AIRFOILFOAM_DEPLOYMENT_ROLE).toBe(previousRole); }
            catch (cause) { failures.push(failedRenderFailure(`${label} role restoration`, cause)); }
            console.info(JSON.stringify({ fixture: "rejected-render", scenario: label, phase: "finished", elapsedMs: Date.now() - started }));
          }
          if (failures.length) throw failedRenderAggregate(failures);
        })();
        try { await failedRenderRun; }
        finally { failedRenderRun = undefined; }
      }, 600_000);
    }
  });

  it("closes only the four exact stopped continuation startup mirrors with independent authenticated retained receipts", async () => {
    failedRenderRun = withFailedRenderDatabases(async (hub, worker, base) => {
      const [database] = await worker.sql`SELECT current_database() AS name`;
      const workerUrl = new URL(databaseUrl());
      workerUrl.pathname = "/" + String(database.name);
      const hosts = { hub: hub.db, worker: worker.db, base, workerUrl: workerUrl.href };
      const failures: Error[] = [];
      const scenario = async (label: string, operation: () => Promise<void>) => {
        const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
        try { await operation(); }
        catch (cause) { failures.push(failedRenderFailure(label, cause)); }
        finally {
          try { expect(process.env.AIRFOILFOAM_DEPLOYMENT_ROLE).toBe(previousRole); }
          catch (cause) { failures.push(failedRenderFailure(`${label} role restoration`, cause)); }
        }
      };
      for (const [index, continuation] of (["c0p1_u90", "c0p05_u90", "c0p5_u90", "c0p5_u30"] as const).entries()) {
        const coldReport = index === 1;
        await scenario(`continuation ${continuation}${coldReport ? " cold signed report" : ""}`, () =>
          withFailedRenderMirror(hosts, { mixed: false, continuation, coldReport }, fixture =>
            verifyFailedContinuationJourney(fixture, index === 0, coldReport)));
        await scenario(`ordinary continuation ${continuation}${coldReport ? " cold signed report" : ""}`, () =>
          withFailedRenderMirror(hosts, { mixed: false, continuation, coldReport, ordinaryReceipt: true }, fixture =>
            verifyOrdinaryFailedReceiptJourney(fixture, index === 0, false)));
      }
      const signedMismatches: Array<[string, NonNullable<FailedRenderShape["continuationPoint"]>]> = [
        ["nonzero activation", { solver_active_seconds: 1 }],
        ["different case", { case_slug: "c0p5_u30_am5" }],
        ["source job substituted in error path", ({ predecessorId, caseBase }) => ({
          error: `FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${predecessorId}/cases/${caseBase}_am5/transient'` })],
        ["case path variation", ({ executionId, caseBase }) => ({
          error: `FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${executionId}/cases/${caseBase}_am5/Transient'` })],
        ["render error substituted", { error: "ValueError: z array must not contain non-finite values within the triangulation" }],
        ["another failure disposition", { failure_disposition: "hard_solver" }],
        ["another method", { method_key: "openfoam.rans" }],
        ["first order fallback", { first_order_fallback: true }],
        ["unknown startup shape", { cl_std: 0.001 }],
        ["retained steady history", { steady_history: { iterations: [1, 2], cl: [0.05, 0.051], cd: [0.06, 0.061],
          cm: [-0.045, -0.046], window: { start_iter: 1, end_iter: 2 }, mean_stable: false, note: "fixture retained history" } }],
        ["declared media", { images: { pressure: "media/pressure.png" } }],
        ["declared archive", { evidence_artifacts: [{ kind: "manifest", path: "evidence/evidence_manifest.json",
          mime_type: "application/json", sha256: "c".repeat(64), byte_size: 128 }] }],
      ];
      for (const [label, continuationPoint] of signedMismatches) await scenario(`signed continuation refusal: ${label}`, () =>
        withFailedRenderMirror(hosts, { mixed: false, continuation: "c0p1_u90", continuationPoint }, async fixture => {
          expect(fixture.assignment.terminalReceipt).not.toHaveProperty("failedContinuationSetSignature");
          const before = await fixture.snapshot();
          const noFetch = vi.fn(async () => { throw new Error("A signed source outside this startup class must refuse locally"); });
          expect((await reconcileTerminalProgressiveMirror(fixture.db, { promiseId: fixture.envelope.promiseId,
            failedContinuationReceipts: true, preview: true, fetcher: noFetch })).outcome).toBe("unsettled-reports");
          expect(noFetch).not.toHaveBeenCalled();
          expect(await fixture.snapshot()).toEqual(before);
        }));
      for (const [label, continuationStatus] of [
        ["CPU tokens held", { cpu_tokens_held: 1 }],
        ["CPU tokens waiting", { cpu_tokens_waiting: 1 }],
        ["live solver", { active_solver: "pimpleFoam" }],
        ["live child process", { active_pids: [12345] }],
      ] as Array<[string, NonNullable<FailedRenderShape["continuationStatus"]>]>) await scenario(`signed continuation refusal: ${label}`, () =>
        withFailedRenderMirror(hosts, { mixed: false, continuation: "c0p1_u90", continuationStatus }, async fixture => {
          expect(fixture.assignment.terminalReceipt).not.toHaveProperty("failedContinuationSetSignature");
          const before = await fixture.snapshot();
          const noFetch = vi.fn(async () => { throw new Error("Unstopped startup reports cannot reach the hub"); });
          expect((await reconcileTerminalProgressiveMirror(fixture.db, { promiseId: fixture.envelope.promiseId,
            failedContinuationReceipts: true, preview: true, fetcher: noFetch })).outcome).toBe("unsettled-reports");
          expect(noFetch).not.toHaveBeenCalled();
          expect(await fixture.snapshot()).toEqual(before);
        }));
      if (failures.length) throw failedRenderAggregate(failures);
    });
    try { await failedRenderRun; }
    finally { failedRenderRun = undefined; }
  }, 600_000);
});

describe("registered terminal progressive mirror reconciliation", () => {
  // If even the drain hook expires, fail a bounded hook instead of entering a
  // sibling's role scope while the older fixture still owns the process.
  beforeEach(async () => { await failedRenderRun; }, 300_000);

  type MirrorScenario =
    | { kind: "base" }
    | ({ kind: "diagnostic-repeat"; shape: Parameters<typeof verifyDiagnosticRepeatChain>[7]; maintenance?: boolean } & DiagnosticChainHistory)
    | { kind: "completed-result"; count: 1 | 2 | 3 };

  // Every named case owns the same real worker transaction and role teardown.
  // Only the independent scenario changes; no fixture state crosses cases.
  async function verifyMirror(
    normalized: boolean,
    metadataOnlyDiagnostic: boolean,
    scenario: MirrorScenario = { kind: "base" },
  ) {
      const reportCount = normalized ? 6 : 130;
      return withTerminalMirrorRole("remote-solver", async () => {
        await withArchiveFixture(
          client,
          "worker",
          async (fixture) => {
            const { db, executionId, promiseId, attemptId } = fixture;
            const [j] = await db.execute(
              sql`SELECT request_payload->'remoteProgressiveExecution' AS envelope FROM sim_jobs WHERE id=${executionId}::uuid`,
            );
            const envelope = j!.envelope as {
              solverId: string;
              contentSignature: string;
              request: unknown;
            };
            const { solverId, contentSignature } = envelope;
            const instanceId = randomUUID();
            await db.execute(
              sql`UPDATE registered_remote_solvers SET instance_id=${instanceId} WHERE id=${solverId}::uuid`,
            );
            await db.execute(
              sql`INSERT INTO sync_api_settings(id) VALUES(1) ON CONFLICT DO NOTHING`,
            );
            await db.execute(sql`UPDATE sync_api_settings SET instance_id=${instanceId}::uuid,
        upstream_base_url=${url},remote_solver_enabled=true,remote_solver_transfer_paused=false,remote_solver_registered_id=${solverId}::uuid,remote_solver_auth_token=${token}
        WHERE id=1`);
            await db.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '3 hours',source_base_url=${url},
        request_payload=jsonb_build_object('executionContract','progressive-cfd-v1','remoteSolver',true,'solverId',${solverId}::text,
        'upstreamBaseUrl',${url}::text,'progressiveExecutionId',${executionId}::text),response_payload='{"existing":true}'
        WHERE id=${promiseId}::uuid`);
            await db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL,request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${url}::text,'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
        WHERE id=${executionId}::uuid`);
            await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
        VALUES(${executionId}::uuid,gen_random_uuid(),${contentSignature},jsonb_build_object('kind','authorized','executionId',${executionId}::text,'contentSignature',${contentSignature}::text))`);
            await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
        SELECT p.id,p.airfoil_id,p.simulation_preset_revision_id,a,s::sync_promise_status FROM sync_sweep_promises p
        CROSS JOIN(VALUES(0,'fulfilled'),(1,'active')) points(a,s) WHERE p.id=${promiseId}::uuid`);
            const rollback = new Error("rollback independent fixture state");
            const fork = async (operation: (db: DB) => Promise<void>) => {
              try {
                await db.transaction(async (tx) => {
                  await operation(tx as unknown as DB);
                  throw rollback;
                });
              } catch (error) {
                if (error !== rollback) throw error;
              }
            };
            // Render an actual registered hub assignment from migrated dispatch,
            // stop and report rows, then restore the worker's independent DB view.
            let assignment:
              | NonNullable<
                  Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>
                >
              | undefined;
            await fork(async (hub) => {
              await hub.execute(
                sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`,
              );
              await hub.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
          VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${contentSignature},${JSON.stringify(envelope)}::jsonb)`);
              const last = fixture.reports.at(-1)!;
              await hub.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
          VALUES(${executionId}::uuid,${last.sequence},${last.contentSignature},${last.text}::jsonb)`);
              assignment = (await readProgressiveRemoteAssignment(hub, {
                solverId,
                executionId,
              }))!;
              await hub.execute(
                sql`UPDATE sync_sweep_promises SET registered_solver_id=NULL WHERE id=${promiseId}::uuid`,
              );
              expect(
                await readProgressiveRemoteAssignment(hub, {
                  solverId,
                  executionId,
                }),
              ).toBeNull();
            });
            expect(assignment).toMatchObject({
              executionStopped: true,
              receivedSequence: reportCount,
              promise: { id: promiseId, status: "cancelled" },
            });
            const upstream = assignment!;
            const http = (
              data: unknown = upstream,
              status = 200,
              hook?: () => Promise<void>,
            ): typeof fetch => {
              let calls = 0;
              return async (input, init) => {
                expect(input).toBe(
                  url + "/progressive-executions/" + executionId,
                );
                expect(init?.method ?? "GET").toBe("GET");
                expect(init?.redirect).toBe("error");
                expect(
                  new Headers(init?.headers).get("x-xfoilfoam-solver-token"),
                ).toBe(token);
                if (++calls === 1 && hook) await hook();
                return Response.json({ assignment: data }, { status });
              };
            };
            const run = (c = db, fetcher = http(), preview = false) =>
              reconcileTerminalProgressiveMirror(c, {
                promiseId,
                fetcher,
                preview,
              });
            const promise = (c = db) =>
              c.execute(
                sql`SELECT status,"expiresAt","lastHeartbeatAt",response_payload FROM sync_sweep_promises WHERE id=${promiseId}::uuid`,
              );
            const before = (await promise())[0]!;
            const reject = async (q: SQL, outcome: string) => {
              await fork(async (c) => {
                await c.execute(q);
                expect((await run(c)).outcome).toBe(outcome);
                expect((await promise(c))[0]).toEqual(before);
              });
            };
            await db.execute(
              sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${executionId}::uuid AND sequence<>2`,
            );
            expect((await run()).outcome).toBe("unsettled");
            await db.execute(
              sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${executionId}::uuid AND sequence=2`,
            );
            const stage = (seq: number) =>
              db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
        SELECT sim_job_id,sequence,content_signature FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid AND sequence=${seq}`);
            await stage(2);
            const point = progressiveReportedPointSources(
              JSON.parse(fixture.reports[1]!.text).result,
            )[0]!.contentSignature;
            await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,2,${attemptId}::uuid,${point})`);
            expect((await run()).outcome).toBe("unsettled");
            if (scenario.kind === "diagnostic-repeat") {
              await fork((c) => verifyIndependentDiagnosticRepeatChain(c,
                  envelope as ProgressiveRemoteExecutionEnvelope, attemptId!, fixture.reports[1]!.text,
                  fixture.reports.at(-1)!.text, url, token, scenario.shape,
                  (scenario.maintenance || scenario.extended || scenario.complete)
                    ? (...args) => verifyLongDiagnosticRepeatChain(scenario, ...args)
                    : verifyDiagnosticRepeatChain));
              return;
            }
            if (scenario.kind === "completed-result") {
              const { count } = scenario;
              await fork(async (c) => {
                  if (count===2) {
                    // The native staging path needs the preset's physical
                    // boundary identity. Retain the original immutable revision.
                    const [revision] = await c.execute(sql`INSERT INTO simulation_preset_revisions
                      (preset_id,revision_number,signature_hash,reynolds,mach,reference_length_m,solver_implementation_id,snapshot)
                      SELECT r.preset_id,r.revision_number+1,${randomUUID()},r.reynolds,r.mach,r.reference_length_m,r.solver_implementation_id,
                        r.snapshot||jsonb_build_object('preset',jsonb_build_object('legacyBoundaryConditionId',j.bc_ids->>0))
                      FROM simulation_preset_revisions r JOIN sim_jobs j ON j.simulation_preset_revision_id=r.id
                      WHERE j.id=${executionId}::uuid RETURNING id`);
                    for (const table of ["sim_jobs","results","result_attempts","sync_sweep_promises"])
                      await c.execute(sql`UPDATE ${sql.identifier(table)} SET simulation_preset_revision_id=${revision.id}::uuid
                        WHERE ${table==="sim_jobs" ? sql`id=${executionId}::uuid` : table==="sync_sweep_promises" ? sql`id=${promiseId}::uuid` : sql`sim_job_id=${executionId}::uuid`}`);
                  }
                  await verifyCompletedResultMirror(
                    { ...fixture, db: c },
                    envelope as ProgressiveRemoteExecutionEnvelope,
                    url,
                    token,
                    count,
                  );
                  if (count===2) await verifySkippedSnapshotStaging(c,executionId,promiseId);
                });
              return;
            }
            if (normalized)
              await fork((c) =>
                verifyDiagnosticMirror(
                  c,
                  envelope as ProgressiveRemoteExecutionEnvelope,
                  attemptId!,
                  fixture.reports[1]!.text,
                  fixture.reports.at(-1)!.text,
                  url,
                  token,
                ),
              );
            if (metadataOnlyDiagnostic)
              for (const repeat of [true, "running"] as const)
                await fork((c) =>
                  verifyDiagnosticMirror(
                    c,
                    envelope as ProgressiveRemoteExecutionEnvelope,
                    attemptId!,
                    fixture.reports.at(repeat === "running" ? -3 : -2)!.text,
                    fixture.reports.at(-1)!.text,
                    url,
                    token,
                    repeat,
                  ),
                );
            await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${executionId}::uuid,2,${attemptId}::uuid,${point},'{}')`);
            // The still-unclaimed archive is an obligation even with an empty outbox.
            expect((await run()).outcome).toBe("unsettled");
            await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES(${executionId}::uuid,${point},gen_random_uuid(),'{}')`);
            // The final result differs from the staged running result.
            expect((await run()).outcome).toBe("unsettled-reports");
            await stage(reportCount);
            // A stage receipt without all of its actual point generations is incomplete.
            expect((await run()).outcome).toBe("unsettled-reports");
            await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
              VALUES(${executionId}::uuid,${reportCount},${attemptId}::uuid,${point})`);
            for (const body of [
              {
                ...upstream,
                promise: { ...upstream.promise, status: "active" },
              },
              {
                ...upstream,
                promise: { ...upstream.promise, id: randomUUID() },
              },
              { ...upstream, executionStopped: false },
              { ...upstream, receivedSequence: 3 },
              {
                ...upstream,
                job: { status: "running", engineState: "running" },
              },
              {
                ...upstream,
                envelope: { ...envelope, solverId: randomUUID() },
              },
              { ...upstream, envelope: { ...envelope, request: {} } },
            ])
              expect((await run(db, http(body))).outcome).toBe(
                "no-terminal-proof",
              );
            for (const denied of [403, 404])
              expect((await run(db, http(null, denied))).outcome).toBe(
                "no-terminal-proof",
              );
            await reject(
              sql`UPDATE sim_jobs SET status='running' WHERE id=${executionId}::uuid`,
              "no-candidate",
            );
            await reject(
              sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`,
              "no-candidate",
            );
            await reject(
              sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${executionId}::uuid`,
              "no-candidate",
            );
            await reject(
              sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,status,request_payload)
        SELECT gen_random_uuid(),airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'failed',request_payload FROM sim_jobs WHERE id=${executionId}::uuid`,
              "no-candidate",
            );
            await reject(
              sql`INSERT INTO progressive_worker_archive_deliveries(sim_job_id,point_content_signature) VALUES(${executionId}::uuid,${point})`,
              "unsettled",
            );
            await reject(
              sql`INSERT INTO progressive_worker_staging_failures(sim_job_id,sequence,attempt_count,retry_after,last_error)
        VALUES(${executionId}::uuid,3,1,now(),'fixture')`,
              "unsettled",
            );
            await reject(
              sql`INSERT INTO sync_remote_promise_cancellations(promise_id,state) VALUES(${promiseId}::uuid,'retry_wait')`,
              "unsettled",
            );
            await reject(
              sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
              VALUES(${executionId}::uuid,2,${attemptId}::uuid,${point},gen_random_uuid(),clock_timestamp()+interval '10 minutes')`,
              "unsettled",
            );
            await reject(
              sql`UPDATE results SET status='running' WHERE sim_job_id=${executionId}::uuid`,
              "unsettled",
            );
            const pending = (
              state: string,
            ) => sql`INSERT INTO sync_remote_result_deliveries(promise_id,sim_job_id,result_id,result_attempt_id,aoa_deg,generation_key,state,claim_token,claimed_at,claim_expires_at)
               SELECT ${promiseId}::uuid,${executionId}::uuid,result_id,id,aoa_deg,${randomUUID()},${state},
                 CASE WHEN ${state}::text='pushing' THEN gen_random_uuid() END,
                 CASE WHEN ${state}::text='pushing' THEN clock_timestamp() END,
                 CASE WHEN ${state}::text='pushing' THEN clock_timestamp()+interval '1 hour' END FROM result_attempts WHERE id=${attemptId}::uuid`;
            for (const state of ["pending", "pushing", "retry_wait", "blocked"])
              await reject(pending(state), "unsettled");
            if (normalized)
              await fork(async (c) => {
                // The replacement overlaps the old active claim at one degree.
                await c.execute(pending("pushing"));
                const replacement = {
                  ...upstream,
                  promise: { ...upstream.promise, aoas: [1] },
                };
                await expect(
                  persistReplacement(c, replacement, randomUUID()),
                ).rejects.toThrow(
                  "requires registered terminal reconciliation",
                );
                expect(
                  (
                    await c.execute(sql`SELECT state,claim_token IS NOT NULL AS claimed FROM sync_remote_result_deliveries
                WHERE promise_id=${promiseId}::uuid`)
                  )[0],
                ).toEqual({ state: "pushing", claimed: true });
                expect((await promise(c))[0]).toEqual(before);
              });
            await fork(async (c) => {
              expect(
                (
                  await run(
                    c,
                    http(upstream, 200, async () => {
                      await c.execute(pending("pending"));
                    }),
                  )
                ).outcome,
              ).toBe("changed");
              expect((await promise(c))[0]).toEqual(before);
            });
            await withTerminalMirrorRole("hub", async () => {
              expect((await run()).outcome).toBe("inactive-role");
            });
            expect((await run(db, http(), true)).outcome).toBe("eligible");
            if (normalized) {
              let probes = 0;
              const registered = http();
              const capacityProbe: typeof fetch = (request, init) =>
                ++probes <= 3
                  ? Promise.resolve(
                      new Response(null, {
                        status: 503,
                        headers: { "retry-after": "0" },
                      }),
                    )
                  : registered(request, init);
              expect(
                (
                  await reconcileTerminalProgressiveMirror(db, {
                    promiseId,
                    preview: true,
                    waitForCapacity: true,
                    fetcher: capacityProbe,
                  })
                ).outcome,
              ).toBe("eligible");
              expect(probes).toBe(4);
            }
            expect((await promise())[0]).toEqual(before);
            if (scenario.kind === "base")
              await fork(async (c) => {
                const sweep = () => reconcileTerminalMirrorBackgroundPass(c, http());
                const intake = () => reconcileTerminalProgressiveMirror(c, {
                  promiseId, bounded: true, fetcher: http(),
                });
                // Intake loses this poll while the background check owns the
                // flight. The next background poll cannot win the race again.
                const [background, collision] = await Promise.all([sweep(), intake()]);
                expect(collision).toEqual({ outcome: "busy", retryNextPass: true });
                expect(background.outcome).toBe(
                  normalized ? "reconciled" : "checking",
                );
                if (normalized)
                  expect(background).toMatchObject({ settled: true });
                expect(await sweep()).toEqual({ outcome: "busy" });
                const [next, backgroundCollision] = await Promise.all([intake(), sweep()]);
                expect(backgroundCollision).toEqual({ outcome: "busy" });
                expect(next.outcome).toBe(normalized ? "no-candidate" : "recently-inspected");
                // Also yield in reverse. An absent peer cannot hold the lane
                // past two poll intervals, even when it never tries again.
                expect(await intake()).toEqual({ outcome: "busy", retryNextPass: true });
                const now = performance.now();
                const later = vi.spyOn(performance, "now").mockReturnValue(now + 10_001);
                try {
                  expect((await intake()).outcome).toBe(next.outcome);
                } finally {
                  later.mockRestore();
                }
              });
            const normal = () =>
              reconcileTerminalProgressiveMirror(db, {
                promiseId,
                bounded: true,
                fetcher: http(),
              });
            if (!normalized) expect((await normal()).outcome).toBe("checking");
            expect((await normal()).outcome).toBe("reconciled");
            expect((await promise())[0]).toMatchObject({
              status: "cancelled",
              expiresAt: before.expiresAt,
              lastHeartbeatAt: before.lastHeartbeatAt,
              response_payload: {
                existing: true,
                registeredTerminalMirror: {
                  executionId,
                  solverId,
                  sequence: reportCount,
                },
              },
            });
            const points = await db.execute(
              sql`SELECT status FROM sync_sweep_promise_points WHERE promise_id=${promiseId}::uuid ORDER BY aoa_deg`,
            );
            expect(points.map((x) => x.status)).toEqual([
              "fulfilled",
              "cancelled",
            ]);
            const [unchanged] =
              await db.execute(sql`SELECT j.status,j.engine_state,j."ingestedAt",
        (SELECT count(*)::int FROM progressive_worker_evidence_receipts WHERE sim_job_id=j.id) AS staged,
        (SELECT count(*)::int FROM progressive_worker_reports WHERE sim_job_id=j.id) AS reports
        FROM sim_jobs j WHERE j.id=${executionId}::uuid`);
            expect(unchanged).toEqual({
              status: "failed",
              engine_state: "failed",
              ingestedAt: null,
              staged: 2,
              reports: reportCount,
            });
            expect((await run()).outcome).toBe("no-candidate");
            if (normalized) {
              for (const withIntent of [false, true])
                await verifyUnstartedCancellation(
                  db,
                  executionId,
                  promiseId,
                  withIntent,
                );
            }
          },
          {
            normalized,
            settled: false,
            reportCount,
            historyRepeats: 1,
            metadataOnlyDiagnostic,
          },
        );
      });
  }

  it.each([
    [true, true],
    [false, false],
    [false, true],
  ])(
    "closes only cutoff-matched, stopped, delivery-settled local ownership (normalized %s, diagnostic %s)",
    (normalized, metadataOnlyDiagnostic) => verifyMirror(normalized, metadataOnlyDiagnostic),
    120_000,
  );

  for (const { name, shape } of [
    // Production HZ: receipt 9, delivered repeat 10, empty signed
    // heartbeat 11, and all eight diagnostics plus stop at 12.
    { name: "eight-point heartbeat", shape: { points: 8, first: 9, delivery: 10, heartbeat: 11, gap: 3 } },
    { name: "five-step gap", shape: { points: 1, first: 2, delivery: 7, gap: 5 } },
    { name: "heartbeat join", shape: { points: 1, first: 2, delivery: 6, heartbeat: 4, gap: 5 } },
    { name: "eight-step boundary", shape: { points: 1, first: 2, delivery: 10, gap: 8 } },
    { name: "nine-step delivery refusal", shape: { points: 1, first: 2, delivery: 11, gap: 9, overBound: true } },
    { name: "nine-step tail refusal", shape: { points: 1, first: 2, delivery: 3, gap: 9, overBound: true } },
  ]) {
    it(
      `settles independent short diagnostic repeats (${name})`,
      () => verifyMirror(true, true, { kind: "diagnostic-repeat", shape }),
      120_000,
    );
  }

  for (const { name, shape } of [
    { name: "eight points, ten-step gap", shape: { points: 8, first: 8, delivery: 9, gap: 10 } },
    { name: "three points, thirteen-step gap", shape: { points: 3, first: 3, delivery: 8, gap: 13 } },
    { name: "three points, sixteen-step boundary", shape: { points: 3, first: 3, delivery: 8, gap: 16 } },
    { name: "one point, seventeen-step refusal", shape: { points: 1, first: 3, delivery: 8, gap: 17 } },
    { name: "seventeen-step delivery refusal", shape: { points: 1, first: 8, delivery: 25, gap: 17 } },
  ]) {
    it(
      `settles independent maintenance diagnostic repeats (${name})`,
      () => verifyMirror(true, true, { kind: "diagnostic-repeat", shape, maintenance: true }),
      120_000,
    );
  }

  for (const { name, shape, ...history } of [
    { name: "MRC20-700, 26 reports and eight diagnostics", shape: { points: 8, first: 5, delivery: 7, gap: 21 },
      deliveries: [7, 7, 7, 23, 23, 23, 26, 26], repeats: [5, 7, 10, 14, 20, 23, 26] },
    { name: "older mixed history, 86 reports and six diagnostics", shape: { points: 6, first: 60, delivery: 62, gap: 26 },
      deliveries: [62, 62, 70, 70, 86, 86], repeats: [60, 62, 68, 76, 84, 86], raw: true },
    { name: "direct delivery with a repeated eighteen-step tail", shape: { points: 1, first: 5, delivery: 5, gap: 18 }, repeats: [5, 13, 14, 21, 23] },
    { name: "direct delivery with a thirty-three-step tail refusal", shape: { points: 1, first: 5, delivery: 5, gap: 33 }, repeats: [5, 13, 21, 29, 38] },
    { name: "thirty-two-step boundary", shape: { points: 1, first: 5, delivery: 37, gap: 32 }, repeats: [5, 13, 21, 29, 37] },
    { name: "thirty-three-step tail refusal", shape: { points: 1, first: 5, delivery: 7, gap: 33 }, repeats: [5, 7, 13, 21, 29, 38] },
    { name: "thirty-three-step delivery refusal", shape: { points: 1, first: 5, delivery: 38, gap: 33 }, repeats: [5, 13, 21, 29, 38] },
  ]) {
    it(
      `settles independent extended maintenance diagnostic repeats (${name})`,
      () => verifyMirror(true, true, { kind: "diagnostic-repeat", shape, extended: true, ...history }),
      120_000,
    );
  }

  for (const { name, shape, ...history } of [
    { name: "FX79W660A, 43 reports with mixed first and late deliveries", shape: { points: 8, first: 5, delivery: 5, gap: 38 },
      originals: [5, 11, 16, 22, 27, 32, 37, 43], deliveries: [5, 11, 16, 32, 32, 32, 37, 43],
      repeats: [5, 11, 16, 22, 27, 32, 37, 43], raw: true },
    { name: "direct delivery with a sixty-three-step tail", shape: { points: 1, first: 1, delivery: 1, gap: 63 },
      repeats: [1, 9, 17, 25, 33, 41, 49, 57, 64] },
    { name: "eight points share sixty-four reads at distance sixty-three", shape: { points: 8, first: 1, delivery: 64, gap: 63 },
      repeats: [1, 9, 17, 25, 33, 41, 49, 57, 64] },
    { name: "direct delivery with a sixty-four-step tail refusal", shape: { points: 1, first: 1, delivery: 1, gap: 64 },
      repeats: [1, 9, 17, 25, 33, 41, 49, 57, 65] },
    { name: "sixty-four-step delivery refusal", shape: { points: 1, first: 1, delivery: 65, gap: 64 },
      repeats: [1, 9, 17, 25, 33, 41, 49, 57, 65] },
  ]) {
    it(
      `settles independent complete maintenance diagnostic repeats (${name})`,
      () => verifyMirror(true, true, { kind: "diagnostic-repeat", shape, complete: true, ...history }),
      120_000,
    );
  }

  for (const adjacentFailure of ["quiet", "active-solver", "active-pids", "running-budget"] as const) {
    it(
      `authenticates one adjacent failed observation before the real stop (${adjacentFailure})`,
      () => verifyMirror(true, true, { kind: "diagnostic-repeat", complete: true, adjacentFailure,
        shape: { points: 8, first: 1, delivery: 10, gap: 9 },
        originals: [1, 2, 3, 4, 5, 6, 8, 9], deliveries: Array(8).fill(10),
        repeats: [1, 2, 3, 4, 5, 6, 8, 9, 10] }),
      120_000,
    );
  }

  it.each([1, 2, 3] as const)(
    "settles independent completed-result snapshots and staging (results %s)",
    (count) => verifyMirror(true, true, { kind: "completed-result", count }),
    120_000,
  );
});
