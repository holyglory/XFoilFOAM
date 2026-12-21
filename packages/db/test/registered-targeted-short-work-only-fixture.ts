import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { expect, vi } from "vitest";
import { PROGRESSIVE_COMPUTE_POLICY, type ProgressiveSolverFamily } from "@aerodb/core";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { createClient, type DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { claimProgressiveCfdBatch, initializeProgressiveCfdWork, progressiveCfdUnitRecipeSql, type ProgressiveCfdLease } from "../src/progressive-cfd";
import { REGISTERED_STEADY_MAINTENANCE as MAINTENANCE } from "../src/registered-steady-maintenance";
import { progressiveCfdEffectiveBudgetSql } from "../src/progressive-cfd-budget-extension";
import { recordProgressiveCfdEvidence } from "../src/progressive-cfd-evidence";
import { claimProgressivePolarFit, failProgressivePolarFit } from "../src/progressive-polar-cache";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import { recordProgressiveCfdRecoveryPlans } from "../src/progressive-cfd-numerical-recovery";
import { acknowledgeProgressiveCfdExecutionStop, settleProgressiveCfdExecution } from "../src/progressive-cfd-settlement";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import { sealProgressiveRemoteExecution, verifyProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { releaseResultClaimsForJob } from "../src/result-claim-lifecycle";
import {
  activeRegisteredShortWorkOnly, assertRegisteredShortWorkOnlyDispatch, enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly,
  previewRegisteredShortWorkOnly, registeredShortWorkOnlyCandidateSql, registeredShortWorkOnlyStatus,
  REGISTERED_SHORT_WORK_ONLY_TARGETED_RHO_POLICY as TARGETED_RHO,
} from "../src/registered-short-work-only";
import { adoptProgressiveSubsonicPriority, effectiveProgressiveStageSql } from "../src/progressive-execution-policy";
import { engineIdentityForSetup } from "../../../apps/sweeper/src/build-request";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { retireSettledProgressivePromise } from "../../../apps/sweeper/src/progressive-remote-lease-retirement";
import { enableShortWork, previewShortWork } from "../../../apps/sweeper/src/short-work-window";
import type { SimulationSetupSnapshot } from "../src/simulation-setup";
import {
  isolatedRegisteredShortWorkGroup as isolatedGroup,
  rollbackRegisteredShortWork as rollback,
} from "./registered-short-work-only-fixture";

const TARGETED = "subsonic-fast-targeted-only-v1" as const;
const V1 = "subsonic-fast-whole-group-v1" as const;
export const registeredTargetedShortWorkScenarios = [
  "signed policy and transitions", "complete groups and limits", "claim and dispatch rechecks",
  "claim and dispatch rechecks (rho only)", "activation races",
  "steady maintenance admissions",
] as const;
type Scenario = typeof registeredTargetedShortWorkScenarios[number];
type Scope = { campaignId: string; generationId: string; poolId: string };
const ids = (values: string[]) => sql.join(values.map(id => sql`${id}::uuid`), sql`, `);
const units = (db: DB, workId: string) => db.execute(sql`
  SELECT to_jsonb(unit) AS value FROM progressive_cfd_units unit WHERE work_id=${workId}::uuid ORDER BY ordinal,id`);

async function promiseFor(db: DB, solverId: string, jobId: string, leases: ProgressiveCfdLease[]) {
  const promiseId = randomUUID();
  await db.execute(sql`INSERT INTO sync_sweep_promises
    (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
    SELECT ${promiseId}::uuid,${solverId}::uuid,airfoil_id,simulation_preset_revision_id,${leases.length},
      clock_timestamp()+interval '1 hour' FROM sim_jobs WHERE id=${jobId}::uuid`);
  for (const lease of leases) await db.execute(sql`INSERT INTO sync_sweep_promise_points
    (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
    SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,${lease.alpha}
    FROM sim_jobs WHERE id=${jobId}::uuid`);
  return promiseId;
}

const claimOptions = (solverId: string) => ({
  owner: "registered-targeted-short-work-fixture", leaseSeconds: 120, remoteSolverId: solverId,
  solverBudgetVersion: 2, localTimeStepVersion: 1, allowPhysicalTime: true,
});
const composition = (solverId: string) => ({
  cpuSlots: 96, remoteSolverId: solverId, solverBudgetVersion: 2, localTimeStepVersion: 1,
  meshRecoveryVersion: 1, uransRecoveryVersion: 14,
});

type ClaimSample = "legacy" | "targeted" | "targeted-rho" | "maintenance" | "ordinary-settlement";
export function reportClaimPlan(sample: ClaimSample | "maintenance-backlog" | "fast-campaign" | "fast-selection" | "fast-frontier", row: Record<string, unknown>) {
  const [plan] = row["QUERY PLAN"] as Array<{
    "Planning Time": number; "Execution Time": number;
    Plan: Record<string, number>; JIT?: { Timing?: { Total: number } };
  }>;
  if (!plan) throw new Error("Missing campaign admission plan");
  if (sample === "targeted" || sample === "targeted-rho" || sample === "maintenance" || sample === "maintenance-backlog")
    expect(plan.JIT).toBeUndefined();
  console.info("CFD admission fixture", {
    sample, planningMs: plan["Planning Time"], executionMs: plan["Execution Time"],
    cost: plan.Plan["Total Cost"], jitMs: plan.JIT?.Timing?.Total ?? 0, tempWrittenBlocks: plan.Plan["Temp Written Blocks"],
  });
}

const claimSettings = async (db: DB) => (await db.execute(sql`SELECT current_setting('jit') AS jit,
  current_setting('statement_timeout') AS deadline, current_setting('lock_timeout') AS lock_wait`))[0];

// Measure an empty maintenance offer at both fixture and backlog scale.
// The temporary rows are unrelated scheduling keys only. Roll back the
// relation, statistics and locks before the unmodified claim sees them.
async function sampleMaintenanceBacklog(db: DB, statement: SQL) {
  await rollback(db, async tx => {
    await tx.execute(sql`CREATE TEMP TABLE progressive_cfd_units
      (LIKE public.progressive_cfd_units INCLUDING ALL) ON COMMIT DROP`);
    await tx.execute(sql`SET LOCAL search_path=pg_temp,public`);
    await tx.execute(sql`INSERT INTO pg_temp.progressive_cfd_units SELECT * FROM public.progressive_cfd_units`);
    await tx.execute(sql`WITH other AS MATERIALIZED (SELECT gen_random_uuid() AS work_id FROM generate_series(1,17000))
      INSERT INTO pg_temp.progressive_cfd_units
        (work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds)
      SELECT work_id,idx,idx,'initial','{}','unrelated scheduling keys',${PROGRESSIVE_COMPUTE_POLICY.version},
        ${PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds} FROM other CROSS JOIN generate_series(0,1) idx`);
    await tx.execute(sql`ANALYZE pg_temp.progressive_cfd_units`);
    const [row] = await tx.execute(sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement}`);
    reportClaimPlan("maintenance-backlog", row);
    type Node = { "Actual Rows": number; "Actual Loops": number; "Rows Removed by Filter"?: number;
      "Relation Name"?: string; Plans?: Node[] };
    const [{ Plan: root }] = row["QUERY PLAN"] as { Plan: Node }[];
    const unitRows = (node: Node): number =>
      (node["Relation Name"] === "progressive_cfd_units"
        ? node["Actual Loops"] * (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)) : 0)
      + (node.Plans ?? []).reduce((sum, child) => sum + unitRows(child), 0);
    console.info("Maintenance backlog unit rows", unitRows(root));
    expect(root["Actual Rows"]).toBe(0);
  });
}

// Sample the first campaign SELECT or the exact unit read during settlement.
// Roll back FOR UPDATE locks before the real claim. Never log plans or bindings.
function sampleCampaign(db: DB, sample: ClaimSample, failLookup = false): DB {
  let measured = false;
  const capture = (connection: DB): DB => ({
    transaction: (run: (tx: DB) => Promise<unknown>) =>
      connection.transaction(tx => run(capture(tx as unknown as DB))),
    execute: async (statement: SQL) => {
      if (sample === "ordinary-settlement") {
        const rows = await connection.execute(statement);
        if (rows[0] && "compact_claim" in rows[0]) {
          expect((await claimSettings(connection)).jit).toBe("off");
          if (failLookup) return connection.execute(sql`SELECT 1/0`);
          const [row] = await connection.execute(sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement}`);
          reportClaimPlan(sample, row);
          type Node = { "Relation Name"?: string; Plans?: Node[] };
          const [{ Plan, JIT }] = row["QUERY PLAN"] as { Plan: Node; JIT?: unknown }[];
          const reads = (node: Node, name: string): boolean =>
            node["Relation Name"] === name || !!node.Plans?.some(child => reads(child, name));
          expect(JIT).toBeUndefined();
          expect(reads(Plan, "progressive_fast_rho_rollout_members")).toBe(true);
          expect(reads(Plan, "progressive_fast_rho_rollouts")).toBe(false);
        }
        return rows;
      }
      const query = new PgDialect().sqlToQuery(statement).sql;
      const campaign = query.includes("AS all_stage3");
      if (campaign || query.includes("AS remaining_active_seconds")) {
        expect((await claimSettings(connection)).jit).toBe(campaign && sample !== "legacy" ? "off" : "on");
      }
      if (!measured && campaign) {
        measured = true;
        if (failLookup) return connection.execute(sql`SELECT 1/0`);
        if (sample === "maintenance") {
          // Inspect the caller's original plan without executing that plan
          // or extending the live statement deadline.
          await rollback(connection, async tx => {
            await tx.execute(sql`SET LOCAL jit=on`);
            const [row] = await tx.execute(sql`EXPLAIN (FORMAT JSON) ${statement}`);
            const [plan] = row["QUERY PLAN"] as { Plan: Record<string, number>; JIT?: unknown }[];
            const [settings] = await tx.execute(sql`SELECT current_setting('jit_above_cost') AS threshold`);
            console.info("Maintenance caller plan", { cost: plan.Plan["Total Cost"], threshold: settings.threshold, jit: !!plan.JIT });
          });
          await sampleMaintenanceBacklog(connection, statement);
        }
        const [row] = await rollback(connection, async tx => {
          // Cross the compilation thresholds even on a small test fixture.
          // Only the rolled-back EXPLAIN sees these costs. Keep the real deadline.
          if (sample !== "legacy") await tx.execute(sql`SET LOCAL jit_above_cost = 0;
            SET LOCAL jit_inline_above_cost = 0; SET LOCAL jit_optimize_above_cost = 0`);
          return tx.execute(sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement}`);
        });
        reportClaimPlan(sample, row!);
      }
      return connection.execute(statement);
    },
  }) as unknown as DB;
  return capture(db);
}

async function verifySettlementSettings(db: DB, jobId: string) {
  const settle = async (tx: DB, jit: "on" | "off") => {
    const before = await claimSettings(tx);
    expect(before.jit).toBe(jit);
    // Fail during the read, before explicit restoration. The settlement
    // savepoint must restore the original settings and preserve the error.
    await expect(settleProgressiveCfdExecution(sampleCampaign(tx, "ordinary-settlement", true), jobId))
      .rejects.toMatchObject({ code: "22012" });
    expect(await claimSettings(tx)).toEqual(before);
    const result = await settleProgressiveCfdExecution(sampleCampaign(tx, "ordinary-settlement"), jobId);
    expect(await claimSettings(tx)).toEqual(before);
    return result;
  };
  const off = await rollback(db, async tx => {
    await tx.execute(sql`SET LOCAL jit = off`);
    return settle(tx, "off");
  });
  const on = await settle(db, "on");
  expect(on).toEqual(off);
  return on;
}

// Snapshot the whole affected scheduling/evidence boundary, not just row counts:
// refusal must not consume a claim, replace a plan, or manufacture a result.
async function retained(db: DB, campaignId: string, solverId: string) {
  const [snapshot] = await db.execute(sql`WITH own_units AS (
    SELECT unit.* FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    WHERE generation.campaign_id=${campaignId}::uuid
  ), own_jobs AS (SELECT * FROM sim_jobs WHERE campaign_id=${campaignId}::uuid), own_results AS (
    SELECT id FROM results WHERE sim_job_id IN(SELECT id FROM own_jobs)
    UNION SELECT result_id FROM result_attempts WHERE sim_job_id IN(SELECT id FROM own_jobs)
  )
  SELECT
    (SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM own_units u) AS units,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.token) FROM progressive_cfd_attempts a WHERE a.unit_id IN(SELECT id FROM own_units)) AS attempts,
    (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id) FROM progressive_cfd_recovery_plans p WHERE p.unit_id IN(SELECT id FROM own_units)) AS plans,
    (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.attempt_token) FROM progressive_cfd_recovery_claims c
      JOIN progressive_cfd_recovery_plans p ON p.id=c.recovery_plan_id WHERE p.unit_id IN(SELECT id FROM own_units)) AS claims,
    (SELECT jsonb_agg(to_jsonb(j) ORDER BY j.id) FROM own_jobs j) AS jobs,
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id IN(SELECT id FROM own_jobs)) AS raw,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.id IN(SELECT id FROM own_results)) AS results,
    (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.attempt_token,e.result_attempt_id) FROM progressive_cfd_evidence e
      WHERE e.attempt_token IN(SELECT a.token FROM progressive_cfd_attempts a WHERE a.unit_id IN(SELECT id FROM own_units))) AS evidence,
    (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.sim_job_id) FROM progressive_cfd_execution_stops s WHERE s.sim_job_id IN(SELECT id FROM own_jobs)) AS stops,
    (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.sim_job_id) FROM progressive_remote_dispatches d WHERE d.solver_id=${solverId}::uuid) AS dispatches,
    (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id) FROM sync_sweep_promises p WHERE p.registered_solver_id=${solverId}::uuid) AS promises,
    (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.id) FROM sync_sweep_promise_points point
      JOIN sync_sweep_promises promise ON promise.id=point.promise_id WHERE promise.registered_solver_id=${solverId}::uuid) AS promise_points,
    (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.unit_id) FROM progressive_cfd_budget_extensions e WHERE e.unit_id IN(SELECT id FROM own_units)) AS extensions`);
  return snapshot;
}

/** A genuine registered execution envelope and stopped parent, followed by the
 * ordinary evidence linker, recovery planner and settlement. All raw rows are
 * explicitly rejected fixture evidence; none is accepted or published. */
async function targetedGroup(db: DB, scope: Scope, sourceWorkId: string, solverId: string,
  remaining = [450, 450], variant: { ordinarySibling?: boolean; separateParents?: boolean; sampleLegacy?: boolean } = {}) {
  // Preferred-work admission requires 0 < Mach < 1. Build real stopped
  // recovery history from the supported source; probe excluded Mach separately.
  expect(remaining.every(seconds => Number.isFinite(seconds) && seconds > 0
    && seconds <= PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds)).toBe(true);
  const budgetSeconds = Math.min(PROGRESSIVE_COMPUTE_POLICY.fastAnchorActiveSeconds, Math.max(...remaining) + 1);
  const isolated = await isolatedGroup(db, sourceWorkId, {
    caseCount: remaining.length, budgetSeconds,
  });
  const leases = await claimProgressiveCfdBatch(variant.sampleLegacy ? sampleCampaign(db, "legacy") : db, {
    ...claimOptions(solverId), preferredWorkId: isolated.workId,
    maximumUnits: remaining.length });
  expect(leases).toHaveLength(remaining.length);
  const stopParent = async (parentLeases: ProgressiveCfdLease[]) => {
    const composed = await composeProgressiveCfdJob(db, parentLeases, composition(solverId));
    const promiseId = await promiseFor(db, solverId, composed.jobId, parentLeases);
    const { envelope } = await bindProgressiveRemoteDispatch(db, { solverId, simJobId: composed.jobId, promiseId });
    expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId, executionId: composed.jobId,
      contentSignature: envelope.contentSignature })).toEqual(envelope);
    expect(envelope.scope.units.map(unit => unit.unitId)).toEqual(parentLeases.map(lease => lease.id));
    expect(["simpleFoam", "rhoSimpleFoam", "rhoCentralFoam"]).toContain(composed.request.solver?.flow_solver_family);
    await db.execute(sql`UPDATE sim_jobs SET status='running',engine_job_id=id::text,engine_state='running'
      WHERE id=${composed.jobId}::uuid`);
    const evidenceIds: string[] = [];
    for (const lease of parentLeases) {
      const index = leases.indexOf(lease);
      // A stopped failure with zero measured active time retains the full FAST
      // allocation. Even that boundary parent must obey the execution's 900s cap.
      const spent = budgetSeconds - remaining[index]!;
      const [raw] = await db.execute(sql`INSERT INTO result_attempts
        (result_id,airfoil_id,bc_id,simulation_preset_revision_id,sim_job_id,engine_job_id,aoa_deg,
          regime,status,source,valid_for_polar,converged,evidence_payload)
        SELECT cell.id,cell.airfoil_id,cell.bc_id,cell.simulation_preset_revision_id,${composed.jobId}::uuid,
          ${composed.jobId},cell.aoa_deg,'rans','failed','queued',false,false,
          ${JSON.stringify({ solver_active_seconds: spent, failure_disposition: variant.ordinarySibling && index === leases.length - 1 ? "infrastructure" : "hard_solver",
            error: "isolated rejected registered targeted-recovery fixture" })}::jsonb
        FROM results cell WHERE cell.sim_job_id=${composed.jobId}::uuid AND cell.aoa_deg=${lease.alpha} RETURNING id`);
      expect(raw).toBeDefined();
      evidenceIds.push(String(raw.id));
    }
    expect(await recordProgressiveCfdEvidence(db, { simJobId: composed.jobId, engineJobId: composed.jobId,
      resultAttemptIds: evidenceIds })).toMatchObject({ progressive: true, linked: parentLeases.length });
    const evidence = () => db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(link) AS evidence
      FROM result_attempts raw JOIN progressive_cfd_evidence link ON link.result_attempt_id=raw.id
      WHERE raw.id IN (${ids(evidenceIds)}) ORDER BY raw.id`);
    const beforeEvidence = await evidence();
    expect(beforeEvidence).toHaveLength(parentLeases.length);
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: composed.jobId, proof: {
      version: 1, job_id: composed.jobId, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: new Date().toISOString(), error: null, fence: "terminal_result",
    } });
    await db.execute(sql`UPDATE sim_jobs SET status='failed',engine_state='failed',"ingestedAt"=clock_timestamp()
      WHERE id=${composed.jobId}::uuid`);
    const expectedPlans = parentLeases.filter(lease => !variant.ordinarySibling || lease !== leases[leases.length - 1]).length;
    expect(await recordProgressiveCfdRecoveryPlans(db, composed.jobId)).toBe(expectedPlans);
    // Follow terminal remote settlement: a real stop releases both result-cell
    // ownership and active promise points. Cancelling only the promise header
    // leaves the point-only unique index occupied for every later dispatch.
    expect(await releaseResultClaimsForJob(db, composed.jobId, ["queued", "running"])).toBe(parentLeases.length);
    expect(await retireSettledProgressivePromise(db, composed.jobId)).toBe(1);
    expect(await db.execute(sql`SELECT aoa_deg,status,result_id,result_attempt_id FROM sync_sweep_promise_points
      WHERE promise_id=${promiseId}::uuid ORDER BY aoa_deg`)).toEqual(parentLeases.map(lease => ({
      aoa_deg: lease.alpha, status: "cancelled", result_id: null, result_attempt_id: null,
    })));
    const settled = variant.sampleLegacy
      ? await verifySettlementSettings(db, composed.jobId)
      : await settleProgressiveCfdExecution(db, composed.jobId);
    if (variant.ordinarySibling) {
      // Only the targeted angle can retry immediately. The ordinary angle
      // first waits for a fit of the rejected evidence at this exact target.
      expect(settled).toEqual({ retry: parentLeases.length - 1, complete: 0, waiting: 1, gaps: 0, cancelled: 0 });
      const [fit] = await db.execute(sql`SELECT fit.prediction_id, fit.state FROM progressive_polar_fit_work fit
        JOIN neuralfoil_predictions prediction ON prediction.id = fit.prediction_id
        JOIN progressive_generations generation ON generation.epoch_id = prediction.epoch_id
        WHERE generation.id = ${isolated.generationId}::uuid AND prediction.target_id = ${isolated.targetId}
        ORDER BY prediction.created_at DESC, prediction.id DESC LIMIT 1`);
      expect(fit.state).toBe("pending");
      // Exhaust only the fixture's fit attempts via the real lease API. There
      // are no usable coefficients here and no model should be manufactured.
      for (let attempt = 0; attempt < 3; attempt++) {
        const lease = await claimProgressivePolarFit(db, {
          predictionId: String(fit.prediction_id), owner: "short-work-only-rejected-fit", leaseSeconds: 30,
        });
        if (!lease) break;
        expect(await failProgressivePolarFit(db, lease, "Rejected fixture evidence has no coefficients")).toBe(true);
      }
      const [finished] = await db.execute(sql`SELECT state FROM progressive_polar_fit_work WHERE prediction_id=${fit.prediction_id}`);
      expect(finished.state).toBe("gap");
      const resumed = await settleProgressiveCfdExecution(db, composed.jobId);
      expect(resumed).toEqual({ retry: 1, complete: 0, waiting: 0, gaps: 0, cancelled: 0 });
      expect(settled.retry + resumed.retry).toBe(parentLeases.length);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE work_id=${isolated.workId}::uuid
        AND state='pending' AND lease_owner IS NULL AND lease_token IS NULL`)).toHaveLength(parentLeases.length);
    } else {
      expect(settled).toMatchObject({ retry: parentLeases.length, complete: 0 });
    }
    expect(await evidence()).toEqual(beforeEvidence);
    return { leases: parentLeases, composed, promiseId, envelope, evidenceIds };
  };
  const parents: Awaited<ReturnType<typeof stopParent>>[] = [];
  for (const parentLeases of variant.separateParents ? leases.map(lease => [lease]) : [leases])
    parents.push(await stopParent(parentLeases));
  const { composed, promiseId, envelope } = parents[0]!;
  const evidenceIds = parents.flatMap(parent => parent.evidenceIds);
  const expectedPlans = leases.length - (variant.ordinarySibling ? 1 : 0);
  await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL WHERE work_id=${isolated.workId}::uuid`);
  const plans = await db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE unit_id IN (${ids(leases.map(lease => lease.id))}) ORDER BY unit_id,ordinal`);
  expect(plans).toHaveLength(expectedPlans);
  expect(plans.every(plan => plan.scope === "targeted" && parents.some(parent => parent.composed.jobId === plan.parent_job_id
    && parent.evidenceIds.includes(String(plan.diagnostic_attempt_id))
    && parent.leases.some(lease => lease.id === plan.unit_id && lease.token === plan.parent_attempt_token)))).toBe(true);
  expect(await db.execute(sql`SELECT active_budget_seconds-active_seconds AS remaining FROM progressive_cfd_units
    WHERE work_id=${isolated.workId}::uuid ORDER BY ordinal`)).toEqual(remaining.map(value => ({ remaining: value })));
  const reference = variant.ordinarySibling || variant.separateParents ? null : await rollback(db, async connection => {
    const recovery = await claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), preferredWorkId: isolated.workId,
      maximumUnits: remaining.length });
    expect(recovery.map(lease => lease.id)).toEqual(leases.map(lease => lease.id));
    return (await composeProgressiveCfdJob(connection, recovery, composition(solverId))).request;
  });
  return { ...isolated, leases, composed, promiseId, envelope, evidenceIds, plans, reference, parents };
}

type Group = Awaited<ReturnType<typeof targetedGroup>>;
type Activate = (db: DB, policy?: typeof TARGETED | typeof TARGETED_RHO | typeof V1) => Promise<NonNullable<Awaited<ReturnType<typeof enableRegisteredShortWorkOnly>>>>;

// A current worker observation belongs to each control, not the fixture's start.
// Keep the advertised contract intact; deliberate stale/changed controls are not
// refreshed by the rejection assertions.
async function refreshSolverObservation(db: DB, solverId: string) {
  await db.execute(sql`UPDATE registered_remote_solvers SET last_heartbeat_at=clock_timestamp(),
    metadata=metadata||jsonb_build_object('progressiveExecutionObservedAt',clock_timestamp())
    WHERE id=${solverId}::uuid`);
}

async function assertWaiting(db: DB, scope: Scope, solverId: string, label: string) {
  const before = await retained(db, scope.campaignId, solverId);
  const result = await prepareProgressiveRemoteDispatch(db, solverId);
  expect(result.kind, label).toBe("waiting");
  expect(await retained(db, scope.campaignId, solverId), label).toEqual(before);
}

// Query-local projections exercise impossible budget values without creating an
// invalid signed parent or changing any sealed unit, plan or evidence row.
async function targetedEligible(db: DB, group: Group, solverId: string, remaining?: number[], onlyUnitId?: string,
  policy: typeof TARGETED | typeof TARGETED_RHO = TARGETED) {
  if (remaining) expect(remaining).toHaveLength(group.leases.length);
  if (onlyUnitId) expect(group.leases.map(lease => lease.id)).toContain(onlyUnitId);
  const projection = remaining ? sql`
    SELECT (jsonb_populate_record(NULL::public.progressive_cfd_units,
      to_jsonb(stored) || jsonb_build_object('active_budget_seconds',stored.active_seconds+projected.seconds))).*
    FROM public.progressive_cfd_units stored
    JOIN (VALUES ${sql.join(group.leases.map((lease, index) => sql`(${lease.id}::uuid,${remaining[index]}::double precision)`), sql`, `)})
      projected(unit_id,seconds) ON projected.unit_id=stored.id
    WHERE stored.work_id=${group.workId}::uuid
  ` : sql`SELECT * FROM public.progressive_cfd_units WHERE work_id=${group.workId}::uuid`;
  // A one-member projection checks the real parent/evidence/history for that
  // unit before testing the separate whole-group parent-identity requirement.
  const members = onlyUnitId ? sql`SELECT * FROM (${projection}) member WHERE member.id=${onlyUnitId}::uuid` : projection;
  const [row] = await db.execute(sql`WITH progressive_cfd_units AS (${members})
    SELECT ${registeredShortWorkOnlyCandidateSql({
      policy, solverId, maximumCases: 4,
      recipe: progressiveCfdUnitRecipeSql(), budget: progressiveCfdEffectiveBudgetSql(sql`unit`),
      recoveryParent: sql`(SELECT parent_job_id FROM progressive_cfd_recovery_plans
        WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1)`,
      eligibleUnit: sql`unit.purpose='initial' AND unit.attempts BETWEEN 1 AND 3
        AND (unit.retry_after IS NULL OR unit.retry_after<=clock_timestamp())
        AND unit.lease_owner IS NULL AND unit.lease_token IS NULL AND unit.lease_until IS NULL`,
      allowClaimed: sql`false`,
    })} AS eligible FROM progressive_work work
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_cfd_units unit ON unit.work_id=work.id
    WHERE work.id=${group.workId}::uuid ORDER BY unit.ordinal LIMIT 1`);
  expect(row).toBeDefined();
  return row!.eligible;
}

async function assertPrepared(db: DB, solverId: string, group: Group, remaining: number[]) {
  const beforePlans = await db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${group.composed.jobId}::uuid ORDER BY unit_id,ordinal`);
  const beforeEvidence = await db.execute(sql`SELECT to_jsonb(a) AS raw,to_jsonb(e) AS evidence
    FROM result_attempts a JOIN progressive_cfd_evidence e ON e.result_attempt_id=a.id
    WHERE a.sim_job_id=${group.composed.jobId}::uuid ORDER BY a.id`);
  await refreshSolverObservation(db, solverId);
  const prepared = await prepareProgressiveRemoteDispatch(db, solverId);
  if (prepared.kind !== "prepared") throw new Error(prepared.reason);
  const { envelope } = prepared;
  expect(envelope.scope.stage).toBe(2);
  expect(envelope.scope.generationId).toBe(group.generationId);
  expect(envelope.scope.targetId).toBe(group.targetId);
  expect(envelope.scope.units.map(unit => unit.unitId)).toEqual(group.leases.map(lease => lease.id));
  expect(envelope.scope.units.map(unit => unit.activeBudgetSeconds)).toEqual(remaining);
  expect(envelope.scope.units.reduce((total, unit) => total + unit.activeBudgetSeconds, 0)).toBeLessThanOrEqual(3600);
  expect(envelope.scope.continuation ?? null).toBeNull();
  expect(envelope.request.continue_from ?? null).toBeNull();
  expect(envelope.request.aoa?.angles).toEqual([...group.leases.map(lease => lease.alpha)].sort((a, b) => a - b));
  expect(envelope.scope.units.every(unit => unit.activeBudgetSeconds > 0)).toBe(true);
  expect(group.reference).not.toBeNull();
  expect({ ...envelope.request, execution_id: group.reference!.execution_id }).toEqual(group.reference);
  expect(envelope.request.resources).toMatchObject({ case_concurrency: 1 });
  expect(envelope.request.expected_solver_budget_version).toBe(2);
  const claims = await db.execute(sql`SELECT claim.recovery_plan_id,plan.unit_id,plan.parent_job_id,plan.recipe,
    attempt.token,attempt.sim_job_id,attempt.active_seconds
    FROM progressive_cfd_recovery_claims claim JOIN progressive_cfd_recovery_plans plan ON plan.id=claim.recovery_plan_id
    JOIN progressive_cfd_attempts attempt ON attempt.token=claim.attempt_token WHERE attempt.sim_job_id=${envelope.scope.executionId}::uuid
    ORDER BY plan.unit_id`);
  expect(claims).toHaveLength(remaining.length);
  expect(claims.map(claim => claim.recovery_plan_id).sort()).toEqual(group.plans.map(plan => plan.id).sort());
  expect(claims.every(claim => claim.parent_job_id === group.composed.jobId && Number(claim.active_seconds) === 0)).toBe(true);
  expect(new Set(claims.map(claim => analysisContentHash(claim.recipe))).size).toBe(1);
  expect((await bindProgressiveRemoteDispatch(db, { solverId, simJobId: envelope.scope.executionId,
    promiseId: envelope.promiseId })).envelope).toEqual(envelope);
  expect(await db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${group.composed.jobId}::uuid ORDER BY unit_id,ordinal`)).toEqual(beforePlans);
  expect(await db.execute(sql`SELECT to_jsonb(a) AS raw,to_jsonb(e) AS evidence
    FROM result_attempts a JOIN progressive_cfd_evidence e ON e.result_attempt_id=a.id
    WHERE a.sim_job_id=${group.composed.jobId}::uuid ORDER BY a.id`)).toEqual(beforeEvidence);
  expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id=${envelope.scope.executionId}::uuid`)).toEqual([]);
  return prepared;
}

async function policyAndTransitions(db: DB, scope: Scope, solverId: string, until: Date, activate: Activate,
  cli: (args: string[]) => Promise<unknown>) {
  const ordinary = await previewRegisteredShortWorkOnly(db, solverId, until);
  const [solver] = await db.execute(sql`SELECT instance_id,instance_name,credential_version,build_version,
    cpu_capacity,cpu_budget,max_active_polar_promises FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
  const legacyPlan = {
    version: 1, policy: V1, solverId, workerInstanceId: String(solver.instance_id), workerName: String(solver.instance_name),
    credentialVersion: Number(solver.credential_version), workerBuild: solver.build_version == null ? null : String(solver.build_version),
    cpuCapacity: Number(solver.cpu_capacity), cpuBudget: Number(solver.cpu_budget),
    maxActivePolarPromises: Number(solver.max_active_polar_promises), expiresAt: until.toISOString(),
    maxActiveSeconds: 3600, maxCases: 4,
  };
  expect(ordinary.plan).toEqual(legacyPlan);
  expect(ordinary.planSha256).toBe(analysisContentHash(legacyPlan));
  expect(ordinary.planSha256).toBe(analysisContentHash(ordinary.plan));
  expect(await previewRegisteredShortWorkOnly(db, solverId, until, V1)).toEqual(ordinary);
  expect(TARGETED_RHO).toBe("subsonic-fast-targeted-rho-only-v1");
  const rho = await previewRegisteredShortWorkOnly(db, solverId, until, TARGETED_RHO);
  expect(rho.plan).toEqual({ ...ordinary.plan, policy: TARGETED_RHO });
  expect(rho.planSha256).toBe(analysisContentHash(rho.plan));
  const targeted = await previewRegisteredShortWorkOnly(db, solverId, until, TARGETED);
  expect(targeted.plan).toEqual({ ...ordinary.plan, policy: TARGETED });
  expect(targeted.planSha256).toBe(analysisContentHash(targeted.plan));
  expect(targeted.planSha256).not.toBe(ordinary.planSha256);
  expect(new Set([ordinary.planSha256, targeted.planSha256, rho.planSha256]).size).toBe(3);
  for (const [digest, policy] of [
    [ordinary.planSha256, TARGETED_RHO], [targeted.planSha256, TARGETED_RHO],
    [rho.planSha256, V1], [rho.planSha256, TARGETED],
  ] as const) await expect(enableRegisteredShortWorkOnly(db, solverId, until, digest, policy))
    .rejects.toThrow(/preview changed/i);
  expect(await cli(["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED_RHO])).toEqual(rho);
  expect(await cli(["preview", "--solver", solverId, "--until", until.toISOString()])).toEqual(ordinary);
  expect(await cli(["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED])).toEqual(targeted);
  for (const policy of ["", "targeted", "subsonic-fast-targeted-only-v2", "subsonic-fast-targeted-rho-only-v2", null, {}, true]) {
    await expect(previewRegisteredShortWorkOnly(db, solverId, until, policy as never)).rejects.toThrow(/policy|mode/i);
  }
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, ordinary.planSha256, TARGETED)).rejects.toThrow(/preview changed/i);
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, targeted.planSha256)).rejects.toThrow(/preview changed/i);
  for (const args of [
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", "unknown"],
    ["status", "--solver", solverId, "--policy", TARGETED],
    ["end", "--solver", solverId, "--window", randomUUID(), "--policy", TARGETED],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--work", randomUUID()],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--max-seconds", "7200"],
    ["enable", "--solver", solverId, "--until", until.toISOString(), "--expect-sha256", ordinary.planSha256, "--policy", TARGETED],
    ["enable", "--solver", solverId, "--until", until.toISOString(), "--expect-sha256", targeted.planSha256],
    ["enable", "--solver", solverId, "--until", until.toISOString(), "--expect-sha256", targeted.planSha256, "--policy", TARGETED_RHO],
    ["enable", "--solver", solverId, "--until", until.toISOString(), "--expect-sha256", rho.planSha256, "--policy", TARGETED],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--window", randomUUID()],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--expect-sha256", targeted.planSha256],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--solver", randomUUID()],
    ["enable", "--solver", solverId, "--until", until.toISOString(), "--policy", TARGETED, "--window", randomUUID(), "--expect-sha256", targeted.planSha256],
    ["preview", "--solver", solverId, "--until", until.toISOString(), "--policy", V1, "--policy", TARGETED],
  ]) await expect(cli(args), args.join(" ")).rejects.toThrow();
  for (const change of [
    sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${solverId}::uuid`,
    sql`UPDATE registered_remote_solvers SET auth_token_hash=NULL WHERE id=${solverId}::uuid`,
    sql`UPDATE registered_remote_solvers SET credential_version=0 WHERE id=${solverId}::uuid`,
    sql`UPDATE registered_remote_solvers SET last_heartbeat_at=clock_timestamp()-interval '3 minutes' WHERE id=${solverId}::uuid`,
    sql`UPDATE sync_api_settings SET enabled=false WHERE id=1`,
    sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=1`,
  ]) await rollback(db, async tx => {
    await tx.execute(change);
    await expect(previewRegisteredShortWorkOnly(tx, solverId, until, TARGETED)).rejects.toThrow(/authenticated hub registration/i);
  });
  const [head] = await db.execute(sql`SELECT work.id,pool.routing_key FROM progressive_work work
    JOIN solver_execution_pools pool ON pool.id=${scope.poolId}::uuid
    WHERE work.generation_id=${scope.generationId}::uuid AND work.stage=2 ORDER BY work.id LIMIT 1`);
  const preference = { solverId, workId: String(head.id), pool: String(head.routing_key), maxActiveSeconds: 3600 };
  // The existing one-shot preview requires an already materialized recipe.
  // Match its registered E2E setup, retiring only these unsubmitted fixture
  // claims; retain the genuine execution revision and all source unit values.
  const materialization = await claimProgressiveCfdBatch(db, { ...claimOptions(solverId), preferredWorkId: preference.workId });
  expect(materialization.length).toBeGreaterThan(0);
  await materializeProgressiveCfdExecution(db, materialization[0]!);
  await db.transaction(async tx => {
    for (const lease of materialization) {
      await tx.execute(sql`DELETE FROM progressive_cfd_attempts WHERE token=${lease.token}::uuid AND unit_id=${lease.id}::uuid AND sim_job_id IS NULL`);
      await tx.execute(sql`UPDATE progressive_cfd_units SET state='pending',attempts=attempts-1,
        lease_owner=NULL,lease_token=NULL,lease_until=NULL WHERE id=${lease.id}::uuid AND lease_token=${lease.token}::uuid`);
    }
  });
  await refreshSolverObservation(db, solverId);
  const preferred = await previewShortWork(db, preference);
  expect(preferred).not.toBeNull();
  await rollback(db, async tx => {
    await enableShortWork(tx, preference, analysisContentHash(preferred), new Date(Date.now() + 1800_000));
    await expect(previewRegisteredShortWorkOnly(tx, solverId, until, TARGETED)).rejects.toThrow(/other short-work preference/i);
  });
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
    await expect(previewRegisteredShortWorkOnly(db, solverId, until, TARGETED)).rejects.toThrow(/hub role/i);
  } finally { process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub"; }
  const old = await enableRegisteredShortWorkOnly(db, solverId, until, ordinary.planSha256);
  expect(old).toMatchObject({ current: true, plan: ordinary.plan, plan_sha256: ordinary.planSha256 });
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, targeted.planSha256, TARGETED)).rejects.toThrow(/already has/i);
  await endRegisteredShortWorkOnly(db, solverId, String(old!.id));
  const historical = await db.execute(sql`SELECT * FROM registered_short_work_only_windows WHERE id=${String(old!.id)}::uuid`);
  expect(await enableRegisteredShortWorkOnly(db, solverId, until, ordinary.planSha256)).toMatchObject({ id: old!.id, current: false });
  const opened = await cli(["enable", "--solver", solverId, "--until", until.toISOString(),
    "--expect-sha256", targeted.planSha256, "--policy", TARGETED]) as NonNullable<Awaited<ReturnType<typeof enableRegisteredShortWorkOnly>>>;
  expect(opened).toMatchObject({ current: true, plan: { policy: TARGETED, maxCases: 4, maxActiveSeconds: 3600 } });
  expect(await activeRegisteredShortWorkOnly(db, solverId)).toMatchObject({ id: opened.id, plan: opened.plan });
  await assertWaiting(db, scope, solverId, "targeted mode never falls through to untouched ordinary FAST work");
  await expect(enableShortWork(db, preference, analysisContentHash(preferred), new Date(Date.now() + 1800_000)))
    .rejects.toThrow(/short-work-only mode/i);
  expect(await db.execute(sql`SELECT * FROM registered_short_work_only_windows WHERE id=${String(old!.id)}::uuid`)).toEqual(historical);
  await endRegisteredShortWorkOnly(db, solverId, String(opened.id));
  expect(await enableRegisteredShortWorkOnly(db, solverId, new Date(String((opened.plan as { expiresAt: string }).expiresAt)),
    String(opened.plan_sha256), TARGETED)).toMatchObject({ id: opened.id, current: false });

  const rhoOpened = await cli(["enable", "--solver", solverId, "--until", until.toISOString(),
    "--expect-sha256", rho.planSha256, "--policy", TARGETED_RHO]) as NonNullable<Awaited<ReturnType<typeof enableRegisteredShortWorkOnly>>>;
  expect(rhoOpened).toMatchObject({ current: true, plan: rho.plan, plan_sha256: rho.planSha256 });
  expect(await activeRegisteredShortWorkOnly(db, solverId)).toMatchObject({ id: rhoOpened.id, plan: rho.plan });
  await assertWaiting(db, scope, solverId, "rho-only mode never falls through to untouched ordinary FAST work");
  await endRegisteredShortWorkOnly(db, solverId, String(rhoOpened.id));
  expect(await enableRegisteredShortWorkOnly(db, solverId, until, rho.planSha256, TARGETED_RHO))
    .toMatchObject({ id: rhoOpened.id, current: false });
  expect(await db.execute(sql`SELECT * FROM registered_short_work_only_windows WHERE id=${String(old!.id)}::uuid`)).toEqual(historical);

  // Existing assignment replay and end/expiry preserve the exact signed job.
  for (const policy of [TARGETED, TARGETED_RHO]) await rollback(db, async tx => {
    await refreshSolverObservation(tx, solverId);
    const prior = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (prior.kind !== "prepared") throw new Error(prior.reason);
    const before = await retained(tx, scope.campaignId, solverId);
    const window = await activate(tx, policy);
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
    expect((await bindProgressiveRemoteDispatch(tx, { solverId, simJobId: prior.envelope.scope.executionId,
      promiseId: prior.envelope.promiseId })).envelope).toEqual(prior.envelope);
    await endRegisteredShortWorkOnly(tx, solverId, String(window.id));
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
  });
  for (const policy of [TARGETED, TARGETED_RHO]) await rollback(db, async tx => {
    const window = await activate(tx, policy);
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET opened_at=clock_timestamp()-interval '2 minutes',
      expires_at=clock_timestamp()-interval '1 second' WHERE id=${String(window.id)}::uuid`);
    expect((await registeredShortWorkOnlyStatus(tx, solverId))?.current).toBe(false);
    const normal = await prepareProgressiveRemoteDispatch(tx, solverId);
    expect(normal.kind).toBe("prepared");
  });
}

async function groupLimits(db: DB, scope: Scope, solverId: string, sourceWorkId: string, activate: Activate,
  policy: typeof TARGETED | typeof TARGETED_RHO = TARGETED) {
  for (const remaining of [[900], [450, 400], [300, 250, 100], [900, 900, 900, 900]]) await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId, remaining);
    await activate(tx);
    await assertPrepared(tx, solverId, group, remaining);
  });
  for (const remaining of [[100, 100, 100, 100, 100]]) await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId, remaining);
    await activate(tx);
    const before = await units(tx, group.workId);
    await assertWaiting(tx, scope, solverId, `whole group with allocations ${remaining.join(",")}`);
    expect(await units(tx, group.workId)).toEqual(before);
  });
  await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    const before = await retained(tx, scope.campaignId, solverId);
    expect(await targetedEligible(tx, group, solverId, undefined, undefined, policy)).toBe(true);
    for (const remaining of [[900.001, 450], [1800, 1800.001]]) {
      expect(await targetedEligible(tx, group, solverId, remaining, undefined, policy), `over-limit allocations ${remaining.join(",")}`).toBe(false);
      expect(() => validateProgressiveExecutionScope(group.envelope.request, {
        ...group.envelope.scope,
        units: group.envelope.scope.units.map((unit, index) => ({ ...unit, activeBudgetSeconds: remaining[index] })),
      })).toThrow("Progressive execution contains an invalid or unbounded unit");
    }
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
    await activate(tx);
    await assertPrepared(tx, solverId, group, [450, 450]);
  });
  await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId, [400, 400]);
    const before = await retained(tx, scope.campaignId, solverId);
    const targetBefore = await tx.execute(sql`SELECT to_jsonb(target) AS value
      FROM polar_analysis_targets target WHERE id=${group.targetId}`);
    // Isolate the Mach predicate using a query-local target projection. The
    // parent, units, plans, budgets, owner and history are the genuine fixture
    // rows above. Preferred-work admission would refuse Mach 0 and >=1 before
    // this guard is exercised. Do not invent execution history for those states
    // or let a separate campaign-stage barrier mask the Mach boundary.
    for (const mach of [null, -0.001, 0, 0.999, 1, 1.001, 3]) {
      const [row] = await tx.execute(sql`WITH polar_analysis_targets AS (
        SELECT id,${mach}::double precision AS mach FROM public.polar_analysis_targets
        WHERE id=${group.targetId}
      ) SELECT ${registeredShortWorkOnlyCandidateSql({
        policy, solverId, maximumCases: 4,
        recipe: progressiveCfdUnitRecipeSql(), budget: progressiveCfdEffectiveBudgetSql(sql`unit`),
        recoveryParent: sql`(SELECT parent_job_id FROM progressive_cfd_recovery_plans
          WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1)`,
        eligibleUnit: sql`unit.purpose='initial' AND unit.attempts BETWEEN 1 AND 3
          AND (unit.retry_after IS NULL OR unit.retry_after<=clock_timestamp())
          AND unit.lease_owner IS NULL AND unit.lease_token IS NULL AND unit.lease_until IS NULL`,
        allowClaimed: sql`false`,
      })} AS eligible FROM progressive_work work
      JOIN progressive_generations generation ON generation.id=work.generation_id
      JOIN progressive_cfd_units unit ON unit.work_id=work.id
      WHERE work.id=${group.workId}::uuid ORDER BY unit.ordinal LIMIT 1`);
      expect(row).toBeDefined();
      expect(row.eligible, `Mach ${mach}`).toBe(mach !== null && mach >= 0 && mach < 1);
    }
    expect(await tx.execute(sql`SELECT to_jsonb(target) AS value
      FROM polar_analysis_targets target WHERE id=${group.targetId}`)).toEqual(targetBefore);
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
    await activate(tx);
    await assertPrepared(tx, solverId, group, [400, 400]);
  });
}

async function appendPlan(db: DB, group: Group, options: {
  differentRecipe?: boolean; solverFamily?: ProgressiveSolverFamily; unitId?: string;
} = {}) {
  const head = group.leases.find(lease => lease.id === (options.unitId ?? group.leases[0]!.id))!;
  expect(head).toBeDefined();
  const recipe = options.solverFamily
    ? sql`jsonb_set(jsonb_set(current.recipe,'{selection,solver}',to_jsonb(${options.solverFamily}::text)),
        '{selection,pressureKind}',to_jsonb(${options.solverFamily.startsWith("rho") ? "absolute" : "kinematic"}::text))`
    : options.differentRecipe ? sql`jsonb_set(current.recipe,'{solver,transientMaxCourant}','0.125'::jsonb)` : sql`current.recipe`;
  const [plan] = await db.execute(sql`INSERT INTO progressive_cfd_recovery_plans
    (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
    SELECT current.unit_id,2,current.parent_attempt_token,current.parent_job_id,current.diagnostic_attempt_id,
      current.diagnostic_signature,'targeted','accepted_precalc',
      ${recipe}
    FROM progressive_cfd_recovery_plans current
    WHERE current.unit_id=${head.id}::uuid AND current.ordinal=1 RETURNING *`);
  expect(plan).toBeDefined();
  return plan;
}

/** All parent attempts and stop/owner proofs come from the normal rejected-
 * evidence fixture. Alternate immutable plans are adversarial inputs, never
 * replacements for that evidence or policy-driven solver conversions. */
async function rhoOnlySolverFamilies(db: DB, scope: Scope, solverId: string, sourceWorkId: string, activate: Activate) {
  await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    expect(group.leases[0]!.physical.derived.mach).toBeGreaterThanOrEqual(PROGRESSIVE_COMPUTE_POLICY.incompressibleMachLimit);
    expect(group.leases[0]!.physical.derived.mach).toBeLessThan(1);
    expect(group.plans.every(plan => (plan.recipe as { selection: { solver: string } }).selection.solver === "rhoPimpleFoam")).toBe(true);
    expect(group.reference!.solver?.flow_solver_family).toBe("rhoPimpleFoam");
    expect(await targetedEligible(tx, group, solverId, undefined, undefined, TARGETED_RHO)).toBe(true);
    await rollback(tx, async connection => {
      await activate(connection, TARGETED_RHO);
      const prepared = await assertPrepared(connection, solverId, group, [450, 450]);
      expect(prepared.envelope.request.solver?.flow_solver_family).toBe("rhoPimpleFoam");
      expect(verifyProgressiveRemoteExecution(prepared.envelope, { solverId, promiseId: prepared.envelope.promiseId,
        executionId: prepared.envelope.scope.executionId, contentSignature: prepared.envelope.contentSignature }))
        .toEqual(prepared.envelope);
    });
    await rollback(tx, async connection => {
      await activate(connection, TARGETED_RHO);
      const leases = await claimProgressiveCfdBatch(connection, claimOptions(solverId));
      expect(leases.map(lease => lease.id)).toEqual(group.leases.map(lease => lease.id));
      const composed = await composeProgressiveCfdJob(connection, leases, composition(solverId));
      const promiseId = await promiseFor(connection, solverId, composed.jobId, leases);
      const [job] = await connection.execute<{ request: PolarRequest; scope: unknown }>(sql`
        SELECT request_payload->'engineRequest' AS request,request_payload->'progressive' AS scope
        FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
      expect(job).toBeDefined();
      // Seal the persisted JSON used by binding; optional undefined fields in
      // the local composition are omitted when the request is stored.
      const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request: job!.request, scope: job!.scope });
      expect(envelope.request.solver?.flow_solver_family).toBe("rhoPimpleFoam");
      expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId, executionId: composed.jobId,
        contentSignature: envelope.contentSignature })).toEqual(envelope);
      // A late plan change on either already claimed member must refuse the
      // entire execution, even when the other member still selects rho.
      for (const lease of leases) await rollback(connection, async recheck => {
        await appendPlan(recheck, group, { solverFamily: "pimpleFoam", unitId: lease.id });
        const before = await retained(recheck, scope.campaignId, solverId);
        await expect(assertRegisteredShortWorkOnlyDispatch(recheck, envelope), lease.id)
          .rejects.toThrow(/short.work.only/i);
        await expect(bindProgressiveRemoteDispatch(recheck, { solverId, simJobId: composed.jobId, promiseId }), lease.id)
          .rejects.toThrow(/short.work.only/i);
        expect(await retained(recheck, scope.campaignId, solverId)).toEqual(before);
      });
      expect((await bindProgressiveRemoteDispatch(connection, { solverId, simJobId: composed.jobId, promiseId })).envelope).toEqual(envelope);
    });
    for (const solverFamily of ["simpleFoam", "pimpleFoam", "rhoSimpleFoam", "rhoCentralFoam"] as const)
      await rollback(tx, async connection => {
        for (const lease of group.leases) await appendPlan(connection, group, { solverFamily, unitId: lease.id });
        // Both policies see identical real parent, history, budget and plan rows.
        // The general policy must remain eligible, so another refusal cannot
        // hide the rho-only solver restriction.
        expect(await targetedEligible(connection, group, solverId), solverFamily).toBe(true);
        expect(await targetedEligible(connection, group, solverId, undefined, undefined, TARGETED_RHO), solverFamily).toBe(false);
        await rollback(connection, async admission => {
          await activate(admission, TARGETED_RHO);
          const before = await retained(admission, scope.campaignId, solverId);
          expect(await claimProgressiveCfdBatch(admission, claimOptions(solverId)), solverFamily).toEqual([]);
          await assertWaiting(admission, scope, solverId, `${solverFamily} cannot fall through to ordinary work`);
          expect(await retained(admission, scope.campaignId, solverId)).toEqual(before);
        });
        // Claim and compose before activation, then compare the same unbound
        // signed execution under the general and the explicit rho-only modes.
        const leases = await claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), preferredWorkId: group.workId });
        expect(leases.map(lease => lease.id)).toEqual(group.leases.map(lease => lease.id));
        expect(leases.every(lease => (lease.recipe.selection as { solver: string }).solver === solverFamily)).toBe(true);
        const composed = await composeProgressiveCfdJob(connection, leases, composition(solverId));
        expect(composed.request.solver?.flow_solver_family).toBe(solverFamily);
        const promiseId = await promiseFor(connection, solverId, composed.jobId, leases);
        const [job] = await connection.execute<{ request: PolarRequest; scope: unknown }>(sql`
          SELECT request_payload->'engineRequest' AS request,request_payload->'progressive' AS scope
          FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
        expect(job).toBeDefined();
        const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request: job!.request, scope: job!.scope });
        expect(envelope.request.solver?.flow_solver_family).toBe(solverFamily);
        expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId, executionId: composed.jobId,
          contentSignature: envelope.contentSignature })).toEqual(envelope);
        await rollback(connection, async general => {
          await activate(general, TARGETED);
          await expect(assertRegisteredShortWorkOnlyDispatch(general, envelope)).resolves.toBeUndefined();
          expect((await bindProgressiveRemoteDispatch(general, { solverId, simJobId: composed.jobId, promiseId })).envelope).toEqual(envelope);
        });
        await activate(connection, TARGETED_RHO);
        const before = await retained(connection, scope.campaignId, solverId);
        await expect(assertRegisteredShortWorkOnlyDispatch(connection, envelope), `${solverFamily}: late activation`)
          .rejects.toThrow(/short.work.only|rhoPimpleFoam/i);
        await expect(bindProgressiveRemoteDispatch(connection, { solverId, simJobId: composed.jobId, promiseId }), solverFamily)
          .rejects.toThrow(/short.work.only|rhoPimpleFoam/i);
        expect(await retained(connection, scope.campaignId, solverId)).toEqual(before);
      });
    // Refused alternatives did not replace any immutable plan or raw evidence.
    await activate(tx, TARGETED_RHO);
    await assertPrepared(tx, solverId, group, [450, 450]);
  });
}

async function stageRechecks(db: DB, scope: Scope, solverId: string, sourceWorkId: string, activate: Activate) {
  for (const cohorts of [false, true]) await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    if (cohorts) await adoptProgressiveSubsonicPriority(tx, scope.campaignId);
    const currentStage = async (connection: DB) => {
      const [row] = await connection.execute(sql`SELECT ${effectiveProgressiveStageSql()} AS stage
        FROM progressive_work work JOIN progressive_generations generation ON generation.id=work.generation_id
        WHERE work.id=${group.workId}::uuid`);
      expect(row).toBeDefined();
      return Number(row!.stage);
    };
    const advance = cohorts
      ? sql`UPDATE progressive_generation_cohorts cursor SET stage=3
          FROM progressive_generation_cohort_targets membership
          WHERE membership.generation_id=${group.generationId}::uuid AND membership.target_id=${group.targetId}
            AND cursor.generation_id=membership.generation_id AND cursor.cohort=membership.cohort`
      : sql`UPDATE progressive_generations SET stage=3 WHERE id=${group.generationId}::uuid`;
    expect(await currentStage(tx)).toBe(2);
    if (cohorts) {
      // A stale generation summary must not replace this target's cohort cursor.
      await tx.execute(sql`UPDATE progressive_generations SET stage=3 WHERE id=${group.generationId}::uuid`);
      expect(await currentStage(tx)).toBe(2);
      expect(await targetedEligible(tx, group, solverId)).toBe(true);
    }
    for (const activateBeforeChange of [false, true]) await rollback(tx, async connection => {
      if (activateBeforeChange) await activate(connection);
      await connection.execute(advance);
      expect(await currentStage(connection)).toBe(3);
      if (!activateBeforeChange) await activate(connection);
      expect(await currentStage(connection)).toBe(3);
      expect(await targetedEligible(connection, group, solverId)).toBe(false);
      await assertWaiting(connection, scope, solverId,
        `${cohorts ? "cohort" : "generation"} stage advanced ${activateBeforeChange ? "after" : "before"} activation`);
    });
    await rollback(tx, async connection => {
      const leases = await claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), preferredWorkId: group.workId });
      expect(leases).toHaveLength(group.leases.length);
      const composed = await composeProgressiveCfdJob(connection, leases, composition(solverId));
      const promiseId = await promiseFor(connection, solverId, composed.jobId, leases);
      const [job] = await connection.execute<{ request: PolarRequest; scope: unknown }>(sql`
        SELECT request_payload->'engineRequest' AS request,request_payload->'progressive' AS scope
        FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
      expect(job).toBeDefined();
      const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request: job!.request, scope: job!.scope });
      expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId, executionId: composed.jobId,
        contentSignature: envelope.contentSignature })).toEqual(envelope);
      await rollback(connection, async validation => {
        await activate(validation);
        await expect(assertRegisteredShortWorkOnlyDispatch(validation, envelope)).resolves.toBeUndefined();
        expect((await bindProgressiveRemoteDispatch(validation, { solverId, simJobId: composed.jobId, promiseId })).envelope).toEqual(envelope);
      });
      await connection.execute(advance);
      expect(await currentStage(connection)).toBe(3);
      await activate(connection);
      const before = await retained(connection, scope.campaignId, solverId);
      // Exercise the policy guard directly so the binder's independent current-
      // campaign check cannot mask a missing effective-stage restriction.
      await expect(assertRegisteredShortWorkOnlyDispatch(connection, envelope))
        .rejects.toThrow(/targeted short-work-only mode/i);
      await expect(bindProgressiveRemoteDispatch(connection, { solverId, simJobId: composed.jobId, promiseId }))
        .rejects.toThrow("Remote dispatch no longer owns the current campaign execution attempts");
      expect(await retained(connection, scope.campaignId, solverId)).toEqual(before);
    });
    expect(await currentStage(tx)).toBe(2);
    await activate(tx);
    await assertPrepared(tx, solverId, group, [450, 450]);
  });
}

async function dispatchRechecks(db: DB, scope: Scope, solverId: string, sourceWorkId: string, activate: Activate) {
  await stageRechecks(db, scope, solverId, sourceWorkId, activate);
  await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    expect(await targetedEligible(tx, group, solverId)).toBe(true);
    await activate(tx);
    const head = group.leases[0]!;
    const changes: Array<[string, SQL]> = [
      ["exhausted targeted gap", sql`UPDATE progressive_cfd_units SET state='gap',active_seconds=active_budget_seconds WHERE id=${head.id}::uuid`],
      ["blocked sibling", sql`UPDATE progressive_cfd_units SET state='blocked',error='isolated blocked targeted sibling' WHERE id=${head.id}::uuid`],
      ["deferred sibling", sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${head.id}::uuid`],
      ["retry ceiling", sql`UPDATE progressive_cfd_units SET attempts=5 WHERE id=${head.id}::uuid`],
      ["missing retry history", sql`UPDATE progressive_cfd_units SET attempts=2 WHERE id=${head.id}::uuid`],
      ["zero remaining budget", sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${head.id}::uuid`],
      ["negative remaining budget", sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds+1 WHERE id=${head.id}::uuid`],
      ["foreign lease", sql`UPDATE progressive_cfd_units SET state='leased',lease_owner='foreign-targeted-fixture',
        lease_token=${randomUUID()}::uuid,lease_until=clock_timestamp()+interval '1 hour' WHERE id=${head.id}::uuid`],
      ["parent still running", sql`UPDATE sim_jobs SET status='running',engine_state='running' WHERE id=${group.composed.jobId}::uuid`],
      ["wrong stopped engine identity", sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${group.composed.jobId}::uuid`],
      ["changed registered credentials", sql`UPDATE registered_remote_solvers SET credential_version=credential_version+1 WHERE id=${solverId}::uuid`],
      ["later campaign stage", sql`UPDATE progressive_generations SET stage=3 WHERE id=${group.generationId}::uuid`],
    ];
    for (const [label, change] of changes) await rollback(tx, async connection => {
      await connection.execute(change);
      await assertWaiting(connection, scope, solverId, label);
    });
    await rollback(tx, async connection => {
      const before = await retained(connection, scope.campaignId, solverId);
      await connection.execute(sql`SET LOCAL jit = on`);
      const settings = await claimSettings(connection);
      expect(await claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), maximumUnits: 1 })).toEqual([]);
      expect(await claimSettings(connection)).toEqual(settings);
      expect(await claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), allowPhysicalTime: false })).toEqual([]);
      await expect(claimProgressiveCfdBatch(connection, { ...claimOptions(solverId), preferredWorkId: group.workId }))
        .rejects.toThrow(/work preference/i);
      expect(await retained(connection, scope.campaignId, solverId)).toEqual(before);
    });
    await rollback(tx, async connection => {
      await appendPlan(connection, group, { differentRecipe: true });
      await assertWaiting(connection, scope, solverId, "mixed effective recipes refuse the complete group");
    });
    for (const state of ["pending", "claimed", "consumed"] as const) await rollback(tx, async connection => {
      // Adversarial scheduling metadata: the exclusion must hold even when the
      // extension's remaining allowance would still fit the short-work cap.
      await connection.execute(sql`INSERT INTO progressive_cfd_budget_extensions
        (unit_id,source_attempt_token,source_result_attempt_id,source_evidence_signature,source_engine_job_id,
          source_engine_case_slug,extension_seconds,policy_version,state,claim_attempt_token,claimed_at,consumed_at)
        SELECT unit_id,parent_attempt_token,diagnostic_attempt_id,diagnostic_signature,parent_job_id::text,
          'isolated-unavailable-checkpoint',1,'progressive-fast-budget-extension-v1',${state},
          ${state === "pending" ? sql`NULL` : sql`parent_attempt_token`},
          ${state === "pending" ? sql`NULL` : sql`clock_timestamp()`},
          ${state === "consumed" ? sql`clock_timestamp()` : sql`NULL`}
        FROM progressive_cfd_recovery_plans WHERE unit_id=${head.id}::uuid AND ordinal=1`);
      await assertWaiting(connection, scope, solverId, `checkpoint extension ${state}`);
    });
    // Final binding must pin the plan claim, even when a new current plan has
    // byte-identical recipe/parent values and only its immutable identity differs.
    await rollback(tx, async connection => {
      await connection.execute(sql`SET LOCAL jit = off`);
      const settings = await claimSettings(connection);
      const leases = await claimProgressiveCfdBatch(connection, claimOptions(solverId));
      expect(await claimSettings(connection)).toEqual(settings);
      expect(leases).toHaveLength(2);
      const composed = await composeProgressiveCfdJob(connection, leases, composition(solverId));
      const promiseId = await promiseFor(connection, solverId, composed.jobId, leases);
      await appendPlan(connection, group);
      const before = await retained(connection, scope.campaignId, solverId);
      await expect(bindProgressiveRemoteDispatch(connection, { solverId, simJobId: composed.jobId, promiseId }))
        .rejects.toThrow(/short.work.only|whole|targeted|unchanged/i);
      expect(await retained(connection, scope.campaignId, solverId)).toEqual(before);
    });
  });
  await rollback(db, async tx => {
    // Two genuine single-angle parents own different members of one work
    // group. Copying another work's plan would instead fail per-unit provenance
    // and could conceal a missing whole-group parent-identity restriction.
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId, [450, 450], { separateParents: true });
    expect(group.parents).toHaveLength(2);
    expect(new Set(group.plans.map(plan => plan.parent_job_id)).size).toBe(2);
    expect(new Set(group.plans.map(plan => analysisContentHash(plan.recipe))).size).toBe(1);
    for (const lease of group.leases)
      expect(await targetedEligible(tx, group, solverId, undefined, lease.id), "each parent has eligible exact unit provenance").toBe(true);
    expect(await targetedEligible(tx, group, solverId), "only the mixed parent identities disqualify the whole group").toBe(false);
    await activate(tx);
    await assertWaiting(tx, scope, solverId, "mixed current parent identities refuse the entire group");
  });
  await rollback(db, async tx => {
    await tx.execute(sql`SET LOCAL jit = on`);
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId, [450, 450], { sampleLegacy: true });
    const window = await activate(tx);
    const sample = (window.plan as { policy: string }).policy === TARGETED_RHO ? "targeted-rho" : "targeted";
    const settings = await claimSettings(tx);
    // A real failed statement aborts the nested savepoint. Preserve the error
    // and prove the same caller can still claim the whole group afterwards.
    await expect(claimProgressiveCfdBatch(sampleCampaign(tx, sample, true), claimOptions(solverId)))
      .rejects.toMatchObject({ code: "22012" });
    expect(await claimSettings(tx)).toEqual(settings);
    const leases = await claimProgressiveCfdBatch(sampleCampaign(tx, sample), claimOptions(solverId));
    expect(await claimSettings(tx)).toEqual(settings);
    expect(leases).toHaveLength(2);
    const composed = await composeProgressiveCfdJob(tx, leases, composition(solverId));
    const promiseId = await promiseFor(tx, solverId, composed.jobId, leases);
    const [job] = await tx.execute<{ request: PolarRequest; scope: unknown }>(sql`
      SELECT request_payload->'engineRequest' AS request,request_payload->'progressive' AS scope
      FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
    expect(job).toBeDefined();
    const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request: job!.request, scope: job!.scope });
    expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId, executionId: composed.jobId,
      contentSignature: envelope.contentSignature })).toEqual(envelope);
    const policyRefusal = "Targeted short-work-only mode requires the unchanged whole ready targeted FAST recovery group and registered parent owner";
    const changes: Array<[string, SQL, string]> = [
      ["post-claim retry deferral", sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${leases[0]!.id}::uuid`, policyRefusal],
      // The exact allocation check precedes the final policy check in binding.
      // Exercise both guards explicitly rather than matching an unrelated error.
      ["post-claim exhaustion", sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${leases[0]!.id}::uuid`,
        "Remote dispatch changed an owned physical unit or remaining allocation"],
      ["post-claim parent restart", sql`UPDATE sim_jobs SET status='running',engine_state='running' WHERE id=${group.composed.jobId}::uuid`, policyRefusal],
      ["post-claim registration rotation", sql`UPDATE registered_remote_solvers SET credential_version=credential_version+1 WHERE id=${solverId}::uuid`, policyRefusal],
    ];
    for (const [label, change, refusal] of changes) await rollback(tx, async connection => {
      await connection.execute(change);
      const before = await retained(connection, scope.campaignId, solverId);
      await expect(assertRegisteredShortWorkOnlyDispatch(connection, envelope), label).rejects.toThrow(policyRefusal);
      await expect(bindProgressiveRemoteDispatch(connection, { solverId, simJobId: composed.jobId, promiseId }), label)
        .rejects.toThrow(refusal);
      expect(await retained(connection, scope.campaignId, solverId), label).toEqual(before);
    });
    // The exact unchanged candidate is still dispatchable after every refused
    // race is rolled back; negative cases cannot mask an invalid base fixture.
    const bound = await bindProgressiveRemoteDispatch(tx, { solverId, simJobId: composed.jobId, promiseId });
    expect(bound.envelope).toEqual(envelope);
    expect(bound.envelope.scope.units.map(unit => unit.unitId)).toEqual(group.leases.map(lease => lease.id));
  });
  await rollback(db, async tx => {
    await targetedGroup(tx, scope, sourceWorkId, solverId, [450, 450], { ordinarySibling: true });
    await activate(tx);
    await assertWaiting(tx, scope, solverId, "a targeted plan and ordinary retry cannot form a shortened group");
  });
  // A claimant used before activation can compose a subset. The last binder
  // must refuse the missing pending sibling and also an omitted blocked sibling.
  for (const blocked of [false, true]) await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    if (blocked) await tx.execute(sql`UPDATE progressive_cfd_units SET state='blocked' WHERE id=${group.leases[1]!.id}::uuid`);
    const leases = await claimProgressiveCfdBatch(tx, { ...claimOptions(solverId), preferredWorkId: group.workId, maximumUnits: 1 });
    expect(leases).toHaveLength(1);
    const composed = await composeProgressiveCfdJob(tx, leases, composition(solverId));
    const promiseId = await promiseFor(tx, solverId, composed.jobId, leases);
    await activate(tx);
    const before = await retained(tx, scope.campaignId, solverId);
    await expect(bindProgressiveRemoteDispatch(tx, { solverId, simJobId: composed.jobId, promiseId }))
      .rejects.toThrow(/short.work.only|whole|targeted|unchanged/i);
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
  });
}

async function activationRaces(db: DB, observer: DB, scope: Scope, solverId: string, sourceWorkId: string,
  activate: Activate) {
  // Activation is invisible to the claimant until commit. The final owner lock
  // must see it and roll back every ordinary claim, job and promise atomically.
  await refreshSolverObservation(db, solverId);
  const [actor] = await observer.execute(sql`SELECT pg_backend_pid() AS pid`);
  const before = await retained(db, scope.campaignId, solverId);
  let dispatch: ReturnType<typeof prepareProgressiveRemoteDispatch> | undefined;
  let windowId: string | undefined;
  try {
    await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      windowId = String((await activate(tx)).id);
      const [holder] = await tx.execute(sql`SELECT pg_backend_pid() AS pid`);
      dispatch = rollback(observer, connection => prepareProgressiveRemoteDispatch(connection, solverId));
      void dispatch.catch(() => {});
      await vi.waitFor(async () => {
        const [blocked] = await db.execute(sql`SELECT ${Number(holder.pid)}::int=ANY(pg_blocking_pids(${Number(actor.pid)}::int)) AS held`);
        expect(blocked.held).toBe(true);
      }, { timeout: 8000, interval: 25 });
    });
    expect((await dispatch)?.kind).toBe("waiting");
    expect(await retained(db, scope.campaignId, solverId)).toEqual(before);
  } finally {
    try { if (dispatch) await dispatch; }
    finally { if (windowId) await endRegisteredShortWorkOnly(db, solverId, windowId); }
  }
  // An old repeatable-read snapshot cannot bind a newly disallowed ordinary
  // execution after activation, even when registration values are unchanged.
  windowId = undefined;
  await refreshSolverObservation(db, solverId);
  try {
    await expect(observer.transaction(async raw => {
      const tx = raw as unknown as DB;
      await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      windowId = String((await activate(db)).id);
      await prepareProgressiveRemoteDispatch(tx, solverId);
    }, { isolationLevel: "repeatable read" })).rejects.toThrow(/serialize/i);
    expect(await retained(db, scope.campaignId, solverId)).toEqual(before);
  } finally { if (windowId) await endRegisteredShortWorkOnly(db, solverId, windowId); }

  // Lock one real member from a separate connection. SKIP LOCKED must not turn
  // the remainder into a shortened targeted group.
  const group = await targetedGroup(db, scope, sourceWorkId, solverId);
  for (const policy of [TARGETED, TARGETED_RHO]) {
    await refreshSolverObservation(db, solverId);
    const window = await activate(db, policy);
    try {
      await db.transaction(async holder => {
        await holder.execute(sql`SELECT id FROM progressive_cfd_units WHERE id=${group.leases[0]!.id}::uuid FOR UPDATE`);
        await rollback(observer, async connection => {
          const beforeClaim = await retained(connection, scope.campaignId, solverId);
          expect(await claimProgressiveCfdBatch(connection, claimOptions(solverId)),
            `${policy}: the claimant must not return a partial targeted group after SKIP LOCKED`).toEqual([]);
          expect(await retained(connection, scope.campaignId, solverId)).toEqual(beforeClaim);
        });
        await assertWaiting(observer, scope, solverId, `${policy}: locked sibling cannot be trimmed at claim time`);
      });
      await rollback(db, tx => assertPrepared(tx, solverId, group, [450, 450]));
    } finally { await endRegisteredShortWorkOnly(db, solverId, String(window.id)); }
  }
}

async function steadyMaintenanceAdmissions(db: DB, scope: Scope, solverId: string, sourceWorkId: string,
  cli: (args: string[]) => Promise<unknown>) {
  const [clock] = await db.execute(sql`SELECT clock_timestamp() AS at`);
  const now = new Date(clock.at as Date | string).getTime();
  const until = new Date(now + 30 * 60_000);
  const args = ["--solver", solverId, "--policy", MAINTENANCE, "--until", until.toISOString()];
  const preview = await previewRegisteredShortWorkOnly(db, solverId, until, MAINTENANCE);
  expect(preview.plan).toMatchObject({ version: 2, policy: "subsonic-steady-maintenance-v2", solverId,
    maxCases: 4, maxWindowSeconds: 86400, fastCaseMaxActiveSeconds: 900, preciseCaseMaxActiveSeconds: 43200,
    workerCapabilitiesSha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
  expect(preview.plan).not.toHaveProperty("maxActiveSeconds");
  expect(preview.planSha256).toBe(analysisContentHash(preview.plan));
  expect(await cli(["preview", ...args])).toEqual(preview);
  await expect(cli(["preview", ...args, "--policy", TARGETED])).rejects.toThrow();
  await expect(previewRegisteredShortWorkOnly(db, solverId, new Date(now+25*3600_000), MAINTENANCE)).rejects.toThrow(/24 hours/);
  for (const policy of [V1, TARGETED, TARGETED_RHO]) {
    const fast = await previewRegisteredShortWorkOnly(db, solverId, until, policy);
    expect(fast.plan).toMatchObject({ version: 1, policy, maxActiveSeconds: 3600, maxCases: 4 });
    await expect(enableRegisteredShortWorkOnly(db, solverId, until, fast.planSha256, MAINTENANCE)).rejects.toThrow(/preview changed/);
    await expect(enableRegisteredShortWorkOnly(db, solverId, until, preview.planSha256, policy)).rejects.toThrow(/preview changed/);
  }
  await rollback(db, async tx => {
    await tx.execute(sql`UPDATE registered_remote_solvers SET cpu_budget=95 WHERE id=${solverId}::uuid`);
    await expect(enableRegisteredShortWorkOnly(tx, solverId, until, preview.planSha256, MAINTENANCE)).rejects.toThrow(/preview changed/);
  });
  const window = await cli(["enable", ...args, "--expect-sha256", preview.planSha256]) as { id: string };
  expect(await cli(["status", "--solver", solverId])).toMatchObject({ id: window.id, current: true, plan: preview.plan });
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, preview.planSha256)).rejects.toThrow(/policy mismatch/);
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, "0".repeat(64), TARGETED)).rejects.toThrow(/already has/);
  await cli(["end", "--solver", solverId, "--window", window.id]);
  expect(await enableRegisteredShortWorkOnly(db, solverId, until, preview.planSha256, MAINTENANCE))
    .toMatchObject({ current: false, id: window.id });

  const open = async (tx: DB) => {
    await refreshSolverObservation(tx, solverId);
    const expiry = new Date(until.getTime()+1000);
    const reviewed = await previewRegisteredShortWorkOnly(tx, solverId, expiry, MAINTENANCE);
    const current = await enableRegisteredShortWorkOnly(tx, solverId, expiry, reviewed.planSha256, MAINTENANCE);
    expect(current).toMatchObject({ current: true, plan: reviewed.plan });
    return String(current!.id);
  };
  const prepare = async (tx: DB) => {
    const outcome = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (outcome.kind !== "prepared") throw new Error(outcome.reason);
    const { envelope } = outcome;
    expect(verifyProgressiveRemoteExecution(envelope, { solverId, promiseId: envelope.promiseId,
      executionId: envelope.scope.executionId, contentSignature: envelope.contentSignature })).toEqual(envelope);
    return envelope;
  };
  const deferOriginal = (tx: DB) => tx.execute(sql`UPDATE progressive_cfd_units u
    SET retry_after=clock_timestamp()+interval '1 hour' FROM progressive_work w
    WHERE w.id=u.work_id AND w.generation_id=${scope.generationId}::uuid`);
  for (const mach of [null, -0.01, 1, 1.1]) await rollback(db, async tx => {
    await deferOriginal(tx);
    await isolatedGroup(tx, sourceWorkId, { mach });
    await open(tx);
    if (mach === null) await tx.execute(sql`SET LOCAL jit=on`);
    const settings = await claimSettings(tx);
    expect(await claimProgressiveCfdBatch(mach === null ? sampleCampaign(tx, "maintenance") : tx,
      claimOptions(solverId))).toEqual([]);
    expect(await claimSettings(tx)).toEqual(settings);
    await assertWaiting(tx, scope, solverId, `excludes Mach ${mach}`);
  });

  await rollback(db, async tx => {
    await adoptProgressiveSubsonicPriority(tx, scope.campaignId);
    const group = await isolatedGroup(tx, sourceWorkId, { caseCount: 5 });
    // This older target has settled FAST gaps. Its precise work overlaps
    // untouched FAST in the other generation under the normal stage policy.
    await tx.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE work_id=${group.workId}::uuid`);
    const [work] = await tx.execute(sql`INSERT INTO progressive_work(generation_id,target_id,stage)
      VALUES(${group.generationId}::uuid,${group.targetId},3) RETURNING id`);
    await initializeProgressiveCfdWork(tx, scope.campaignId);
    const precise = await units(tx, String(work.id));
    expect(precise).toHaveLength(5);
    const turns = () => tx.execute(sql`SELECT * FROM progressive_cfd_claim_turns WHERE campaign_id=${scope.campaignId}::uuid`);
    const beforeTurns = await turns();
    await rollback(tx, async first => {
      await open(first);
      const fast = await prepare(first);
      expect(fast.scope.stage).toBe(2);
      expect(fast.request.solver).toMatchObject({ flow_solver_family: "simpleFoam", force_transient: false, transient_fallback: false });
      expect(fast.scope.units.every(unit => unit.activeBudgetSeconds === 900)).toBe(true);
    });
    await deferOriginal(tx);
    const reference = await rollback(tx, async ordinary => {
      const leases = await claimProgressiveCfdBatch(ordinary, { ...claimOptions(solverId), maximumUnits: 4 });
      expect(leases).toHaveLength(4);
      const { request } = await composeProgressiveCfdJob(ordinary, leases, composition(solverId));
      return { ids: leases.map(lease => lease.id), request };
    });
    const windowId = await open(tx);
    const before = await retained(tx, scope.campaignId, solverId);
    await rollback(tx, async check => {
      await check.execute(sql`UPDATE progressive_cfd_units SET state='blocked' WHERE work_id=${group.workId}::uuid AND ordinal=0`);
      await assertWaiting(check, scope, solverId, "a precise unit can exist before its FAST prerequisite is settled");
    });
    await rollback(tx, async check => {
      // Even inconsistent counters cannot hide another failed attempt.
      await check.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,finished_at)
        SELECT gen_random_uuid(),id,'earlier',clock_timestamp(),'failed',clock_timestamp()
        FROM progressive_cfd_units WHERE work_id=${work.id}::uuid AND ordinal=1`);
      await check.execute(sql`UPDATE progressive_cfd_units SET active_seconds=1 WHERE work_id=${work.id}::uuid AND ordinal=2`);
      await check.execute(sql`UPDATE progressive_cfd_units SET attempts=1 WHERE work_id=${work.id}::uuid AND ordinal=3`);
      const assigned = await prepare(check);
      expect(assigned.scope.units.map(unit => unit.unitId).sort()).toEqual([precise[0], precise[4]]
        .map(row => (row!.value as { id: string }).id).sort());
    });
    const stale = sql`UPDATE registered_remote_solvers SET metadata=metadata||jsonb_build_object('progressiveExecutionObservedAt',clock_timestamp()-interval '2 minutes')
        WHERE id=${solverId}::uuid`;
    for (const mutation of [
      stale,
      sql`UPDATE registered_remote_solvers SET credential_version=credential_version+1 WHERE id=${solverId}::uuid`,
      sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{progressiveExecution,meshRecoveryVersion}','2') WHERE id=${solverId}::uuid`,
      sql`UPDATE registered_short_work_only_windows SET plan=jsonb_set(plan,'{maxCases}','5') WHERE id=${windowId}::uuid`,
      sql`UPDATE registered_short_work_only_windows SET opened_at=clock_timestamp()-interval '26 hours' WHERE id=${windowId}::uuid`,
    ]) await rollback(tx, async check => {
      await check.execute(mutation);
      if (mutation === stale) expect(await activeRegisteredShortWorkOnly(check, solverId)).toMatchObject({ id: windowId });
      await expect(claimProgressiveCfdBatch(check, claimOptions(solverId))).rejects.toThrow(/maintenance/i);
      await assertWaiting(check, scope, solverId, "stale or changed authorization must fail closed");
    });
    expect(await retained(tx, scope.campaignId, solverId)).toEqual(before);
    const assigned = await prepare(tx);
    expect(assigned.scope).toMatchObject({ stage: 3, generationId: group.generationId, targetId: group.targetId });
    expect(assigned.scope.units.map(unit => unit.unitId)).toEqual(reference.ids);
    expect(assigned.scope.units.map(unit => unit.activeBudgetSeconds)).toEqual([43200,43200,43200,43200]);
    expect({ ...assigned.request, execution_id: reference.request.execution_id }).toEqual(reference.request);
    expect(assigned.request.solver).toMatchObject({ flow_solver_family: "rhoSimpleFoam", transient_fallback: false, force_transient: false });
    expect((await units(tx, String(work.id)))[4]).toEqual(precise[4]);
    expect(await turns()).toEqual(beforeTurns);
    await assertRegisteredShortWorkOnlyDispatch(tx, assigned, windowId);
    await expect(assertRegisteredShortWorkOnlyDispatch(tx, assigned, randomUUID())).rejects.toThrow(/maintenance/i);
    await expect(assertRegisteredShortWorkOnlyDispatch(tx, assigned)).rejects.toThrow(/maintenance/i);
    await rollback(tx, async check => {
      await check.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${randomUUID()} WHERE id=${assigned.promiseId}::uuid`);
      await expect(assertRegisteredShortWorkOnlyDispatch(check, assigned, windowId)).rejects.toThrow(/maintenance/i);
    });
    for (const change of [{ force_transient: true }, { transient_fallback: true }, { transient_fallback: undefined },
      { flow_solver_family: "rhoPimpleFoam" as const }, { flow_solver_family: "simpleFoam" as const }]) {
      await expect(assertRegisteredShortWorkOnlyDispatch(tx, { ...assigned, request: {
        ...assigned.request, solver: { ...assigned.request.solver, ...change },
      } }, windowId)).rejects.toThrow(/maintenance/i);
    }
    await rollback(tx, async check => {
      await check.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '2 minutes'
        WHERE id=${assigned.scope.units[3]!.unitId}::uuid`);
      await expect(assertRegisteredShortWorkOnlyDispatch(check, assigned, windowId)).rejects.toThrow(/maintenance/i);
    });
    await rollback(tx, async check => {
      await check.execute(sql`UPDATE progressive_cfd_units SET state='blocked' WHERE work_id=${group.workId}::uuid AND ordinal=0`);
      await expect(assertRegisteredShortWorkOnlyDispatch(check, assigned, windowId)).rejects.toThrow(/maintenance/i);
    });
    await endRegisteredShortWorkOnly(tx, solverId, windowId);
    await expect(assertRegisteredShortWorkOnlyDispatch(tx, assigned, windowId)).rejects.toThrow(/maintenance/i);
    expect(await bindProgressiveRemoteDispatch(tx, { solverId, simJobId: assigned.scope.executionId, promiseId: assigned.promiseId }))
      .toEqual({ replayed: true, envelope: assigned });
  });
  await rollback(db, async tx => {
    const group = await targetedGroup(tx, scope, sourceWorkId, solverId);
    await deferOriginal(tx);
    const windowId = await open(tx);
    await assertWaiting(tx, scope, solverId, "the only remaining offer is an owned transient recovery");
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET opened_at=clock_timestamp()-interval '2 minutes',
      expires_at=clock_timestamp()-interval '1 minute' WHERE id=${windowId}::uuid`);
    expect(await activeRegisteredShortWorkOnly(tx, solverId)).toBeNull();
    const ordinary = await prepare(tx);
    expect(ordinary.scope.units.map(unit => unit.unitId)).toEqual(group.leases.map(lease => lease.id));
    expect(ordinary.request.solver?.force_transient).toBe(true);
  });
}

/** Runs inside the existing isolated campaign/registered-admission E2E suite.
 * It uses that suite's campaign cleanup; no profiles, grants or solver evidence
 * outside its own campaign are changed. Execution belongs to the parent run. */
export async function verifyRegisteredTargetedShortWorkOnly(db: DB, scope: Scope, databaseUrl: string,
  scenario: Scenario) {
  const solverId = randomUUID();
  const observer = createClient({ url: databaseUrl, max: 1 });
  const [setting] = await db.execute(sql`SELECT enabled FROM sync_api_settings WHERE id=1`);
  const [permission] = await db.execute(sql`SELECT can_fetch FROM sync_api_permissions WHERE data_type='sweeps'`);
  const [source] = await db.execute(sql`SELECT work.id,revision.snapshot,pool.routing_key
    FROM progressive_work work JOIN progressive_generation_targets target
      ON target.generation_id=work.generation_id AND target.target_id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=target.revision_id
    JOIN solver_execution_pools pool ON pool.id=${scope.poolId}::uuid
    WHERE work.generation_id=${scope.generationId}::uuid AND work.stage=2 ORDER BY work.id LIMIT 1`);
  if (!source) throw new Error("Missing registered targeted-admission source scope");
  const sourceWorkId = String(source.id);
  const sourceUnits = await units(db, sourceWorkId);
  const [clock] = await db.execute(sql`SELECT clock_timestamp() AS at`);
  const until = new Date(new Date(clock.at as Date | string).getTime() + 6 * 86400_000);
  let sequence = 0;
  const activate: Activate = async (connection, policy = TARGETED) => {
    const expiry = new Date(until.getTime() + ++sequence);
    const preview = await previewRegisteredShortWorkOnly(connection, solverId, expiry, policy);
    const window = await enableRegisteredShortWorkOnly(connection, solverId, expiry, preview.planSha256, policy);
    expect(window).toMatchObject({ current: true, plan: preview.plan, plan_sha256: preview.planSha256 });
    return window!;
  };
  // Races use bare activation: changing registration after an observer snapshot
  // would supply an unrelated reason for a serialization failure.
  const activateFresh: Activate = async (connection, policy = TARGETED) => {
    await refreshSolverObservation(connection, solverId);
    return activate(connection, policy);
  };
  const capability = {
    version: 1, meshRecoveryVersion: 1, solverBudgetVersion: 2, uransRecoveryVersion: 14, localTimeStepVersion: 1,
    executionPools: [String(source.routing_key)], engine: engineIdentityForSetup(source.snapshot as SimulationSetupSnapshot),
  };
  const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
  const cli = async (args: string[]): Promise<unknown> => {
    const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx",
      fileURLToPath(new URL("../src/registered-short-work-only-cli.ts", import.meta.url)), ...args], {
      cwd: fileURLToPath(new URL("../../../", import.meta.url)), timeout: 20_000,
      env: { ...process.env, DATABASE_URL: databaseUrl, AIRFOILFOAM_DEPLOYMENT_ROLE: "hub" },
    });
    return JSON.parse(stdout);
  };
  try {
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await db.execute(sql`INSERT INTO sync_api_permissions(data_type,can_fetch) VALUES('sweeps',true)
      ON CONFLICT(data_type) DO UPDATE SET can_fetch=true`);
    await db.execute(sql`INSERT INTO registered_remote_solvers
      (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,
        auth_token_hash,credential_version,last_heartbeat_at,metadata)
      VALUES(${solverId}::uuid,${solverId},'registered targeted short-work fixture',96,96,96,
        ${"e".repeat(64)},1,clock_timestamp(),jsonb_build_object('progressiveExecution',${JSON.stringify(capability)}::jsonb,
          'progressiveExecutionObservedAt',clock_timestamp()))`);
    switch (scenario) {
      case "steady maintenance admissions": await steadyMaintenanceAdmissions(db, scope, solverId, sourceWorkId, cli); break;
      case "signed policy and transitions": await policyAndTransitions(db, scope, solverId, until, activateFresh, cli); break;
      case "complete groups and limits": {
        await groupLimits(db, scope, solverId, sourceWorkId, activateFresh);
        await groupLimits(db, scope, solverId, sourceWorkId, (connection, policy = TARGETED_RHO) => activateFresh(connection, policy), TARGETED_RHO);
        await rhoOnlySolverFamilies(db, scope, solverId, sourceWorkId, activateFresh);
        break;
      }
      case "claim and dispatch rechecks (rho only)": {
        await dispatchRechecks(db, scope, solverId, sourceWorkId, (connection, policy = TARGETED_RHO) => activateFresh(connection, policy));
        break;
      }
      case "claim and dispatch rechecks": {
        await dispatchRechecks(db, scope, solverId, sourceWorkId, activateFresh);
        // The foreign owner and its peer both use the original targeted policy.
        await rollback(db, async tx => {
          const peer = randomUUID();
          await tx.execute(sql`INSERT INTO registered_remote_solvers
            (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,
              auth_token_hash,credential_version,last_heartbeat_at,metadata)
            SELECT ${peer}::uuid,${peer},'other targeted execution owner',cpu_capacity,cpu_budget,max_active_polar_promises,
              ${"f".repeat(64)},credential_version,clock_timestamp(),
              metadata||jsonb_build_object('progressiveExecutionObservedAt',clock_timestamp())
            FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
          const foreign = await targetedGroup(tx, scope, sourceWorkId, peer);
          await activateFresh(tx);
          await assertWaiting(tx, scope, solverId, "a current targeted plan retains its foreign execution owner");
          const peerUntil = new Date(until.getTime() + 1000);
          const preview = await previewRegisteredShortWorkOnly(tx, peer, peerUntil, TARGETED);
          await enableRegisteredShortWorkOnly(tx, peer, peerUntil, preview.planSha256, TARGETED);
          await assertPrepared(tx, peer, foreign, [450, 450]);
        });
        break;
      }
      case "activation races": await activationRaces(db, observer.db, scope, solverId, sourceWorkId, activate); break;
    }
    expect(await units(db, sourceWorkId)).toEqual(sourceUnits);
  } finally {
    try {
      const current = await registeredShortWorkOnlyStatus(db, solverId);
      if (current?.current) await endRegisteredShortWorkOnly(db, solverId, String(current.id));
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE solver_id=${solverId}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE registered_solver_id=${solverId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=${Boolean(setting.enabled)} WHERE id=1`);
      if (permission) await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=${Boolean(permission.can_fetch)} WHERE data_type='sweeps'`);
      else await db.execute(sql`DELETE FROM sync_api_permissions WHERE data_type='sweeps'`);
    } finally {
      if (role === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
      await observer.sql.end();
    }
  }
}
