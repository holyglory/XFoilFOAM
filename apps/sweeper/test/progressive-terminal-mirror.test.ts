import { afterAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import {
  acknowledgeProgressiveCfdExecutionStop,
  acknowledgeProgressiveWorkerReport,
  analysisContentHash,
  createClient,
  progressiveReportedPointSources,
  readProgressiveRemoteAssignment,
  sealProgressiveRemoteExecution,
  simJobs,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteExecutionEnvelope,
  type ProgressiveRemoteReport,
  type DB,
} from "@aerodb/db";
import { OPENCFD_2606_ENGINE } from "@aerodb/engine-client";
import { storeProgressiveRemoteReport } from "@aerodb/db/progressive-remote-reports";
import { createMinimalSolverFixture } from "../../../packages/db/test/solver-fixture";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { withArchiveFixture } from "./progressive-report-archive-fixture";
import { verifyDiagnosticMirror } from "./progressive-terminal-diagnostic-fixture";
import { verifyCompletedResultMirror } from "./progressive-terminal-result-fixture";
import { persistClaimedRemotePromise } from "../src/remote-solver";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { applyProgressiveRemoteProgress } from "../src/progressive-remote-progress";
import { settleProgressiveRemoteJob } from "../src/progressive-remote-settlement";
import { acknowledgeLatestProgressiveRemoteStop } from "../src/progressive-remote-stop-receipt";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());
const url = "https://registered.invalid/api/sync/v1",
  token = "registered-worker-test-token";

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
  options: { swapAttemptTokens?: boolean } = {},
) {
  const rollback = new Error("rollback cancelled runtime fixture");
  try {
    await client.db.transaction(async (transaction) => {
      const db = transaction as unknown as DB;
      const executionId = randomUUID(), campaignId = randomUUID(), planId = randomUUID();
      const generationId = randomUUID(), workId = randomUUID(), solverId = randomUUID(), promiseId = randomUUID();
      const setup = await createMinimalSolverFixture(db, `cancel-runtime-${executionId}`);
      const [physical] = await db.execute(sql`SELECT airfoil.id,airfoil.slug,epoch.id AS epoch_id
        FROM airfoils airfoil CROSS JOIN calculation_epochs epoch WHERE epoch.current LIMIT 1`);
      if (!physical) throw new Error("Cancellation accounting requires the graph's seeded catalog and epoch");
      const targetId = analysisContentHash({ fixture: executionId, physical: physical.id });
      const recipeId = analysisContentHash({ revision: setup.revisionId, recipe: {} });
      const units = [0, 5].map((alpha) => ({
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
        VALUES(${generationId}::uuid,${targetId},${setup.revisionId}::uuid,ARRAY[0,5]::double precision[],'{}')`);
      await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        VALUES(${workId}::uuid,${generationId}::uuid,${targetId},2)`);
      await db.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,execution_revision_id,recipe)
        VALUES(${recipeId},${setup.revisionId}::uuid,${setup.revisionId}::uuid,'{}')`);
      await db.insert(simJobs).values({ id: executionId, airfoilId: String(physical.id), bcIds: [setup.bcId],
        simulationPresetRevisionId: setup.revisionId, referenceChordM: 0.987654, campaignId,
        engineJobId: executionId, engineState: "running", status: "running", totalCases: 2,
        requestPayload: { engineRequest: envelope.request, progressive: envelope.scope } });
      for (const [ordinal, unit] of units.entries()) {
        const token = options.swapAttemptTokens ? units[1 - ordinal].token : unit.token;
        await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
          active_budget_seconds,state,lease_token,lease_owner,lease_until,attempts)
          VALUES(${unit.unitId}::uuid,${workId}::uuid,${unit.alpha},${ordinal},'initial','{}','cancel runtime fixture',
            'cancel-runtime-fixture',900,'leased',${token}::uuid,'cancel-runtime-owner',clock_timestamp()+interval '1 hour',1)`);
        await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,execution_recipe_id,sim_job_id)
          VALUES(${token}::uuid,${unit.unitId}::uuid,'cancel-runtime-owner',clock_timestamp()+interval '1 hour',
            ${recipeId},${executionId}::uuid)`);
      }
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
        VALUES(${solverId}::uuid,${executionId},'Cancellation runtime fixture')`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${physical.id}::uuid,${setup.revisionId}::uuid,2,clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      const report: ProgressiveRemoteReport = {
        version: 1, solverId, promiseId, executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
        status: { job_id: executionId, state: "cancelled", total_cases: 2, completed_cases: 0,
          solver_budget_progress: { version: 1, job_id: executionId, observed_at: "2026-09-07T07:00:02.000002Z",
            cases: units.map((unit, index) => ({ chord: 0.987654, speed: 19.876543, aoa_deg: unit.alpha,
              limit_seconds: 900, solver_active_seconds: [1.41, 163.125][index]!, solver_running: false })) } },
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

describe("registered terminal progressive mirror reconciliation", () => {
  it.each([
    [true, true],
    [false, false],
    [false, true],
  ])(
    "closes only cutoff-matched, stopped, delivery-settled local ownership (normalized %s, diagnostic %s)",
    async (normalized, metadataOnlyDiagnostic) => {
      const reportCount = normalized ? 6 : 130;
      vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
      try {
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
            if (normalized)
              for (const count of [2, 3] as const)
                await fork((c) =>
                  verifyCompletedResultMirror(
                    { ...fixture, db: c },
                    envelope as ProgressiveRemoteExecutionEnvelope,
                    url,
                    token,
                    count,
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
            vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
            expect((await run()).outcome).toBe("inactive-role");
            vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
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
      } finally {
        vi.unstubAllEnvs();
      }
    },
    // The full transaction includes both normalized and diagnostic replays.
    // Give it the integration suite's budget so its role teardown finishes
    // before the next fixture takes ownership of the process environment.
    120_000,
  );
});
