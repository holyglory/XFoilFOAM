import { randomUUID } from "node:crypto";
import { verifyLegacyCheckpointRecovery, legacyScenarios, readCheckpointRearmSettings } from "./progressive-legacy-checkpoint-rearm-fixture";
import { sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { OPENCFD_2606_ENGINE } from "../../engine-client/src/engine-identity";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash } from "../src/analysis-target";
import type { AttemptEvidenceArchiveIdentity } from "../src/attempt-evidence-catalog";
import { projectAttemptEvidenceForConsumers } from "../src/attempt-evidence-consumers";
import type { AttemptEvidenceProjection } from "../src/attempt-evidence-projection";
import type { AttemptEvidenceArchiveReader } from "../src/attempt-evidence-reader";
import { MAX_ATTEMPT_EVIDENCE_BYTES, prepareAttemptEvidenceCopy, type AttemptEvidenceCopySource } from "../src/attempt-evidence-storage";
import { canonicalReportJson, parseReportJson, reportTextIdentity } from "../src/progressive-report-archive";
import { createClient, type DB } from "../src/client";
import { progressiveCheckpointOwnerSql, progressiveCheckpointRetentionHoldSql } from "../src/progressive-checkpoint-authority";
import { progressiveCfdEffectiveBudgetSql, recoverProgressivePreciseBudgetExtensions } from "../src/progressive-cfd-budget-extension";
import { claimProgressiveCfdUnit } from "../src/progressive-cfd";
import { progressiveContinuationExecutionRecipe } from "../src/progressive-cfd-continuation-recipe";
import { recoverProgressivePreciseSource, type PreciseSourceRecoverySelection } from "../src/progressive-precise-source-recovery";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import {
  rearmUnusedProgressiveCheckpoint,
  type SavedCheckpointConfirmation,
  type UnusedCheckpointSelection,
} from "../src/progressive-unused-checkpoint-rearm";

// Dedicated operational DB boundary coverage. Existing campaign enrollment and
// checkpoint-authority integration fixtures cover normal claim/composition;
// this isolated schema adds genuine concurrent recovery transactions without
// changing their shared campaign fixtures or any public/canonical rows.
const schema = `unused_checkpoint_${randomUUID().replace(/-/g, "")}`;
const admin = createClient({ max: 1 });
const client = createClient({ max: 3, connection: { search_path: `${schema},pg_catalog` } });
const tables = [
  "calculation_epochs", "sim_campaigns", "progressive_generations", "progressive_work",
  "progressive_cfd_units", "progressive_cfd_attempts", "sim_jobs", "progressive_cfd_budget_extensions",
  "progressive_remote_dispatches", "sync_sweep_promises", "registered_remote_solvers",
  "progressive_cfd_execution_stops", "progressive_remote_reports", "result_attempts",
  "progressive_cfd_evidence", "progressive_cfd_execution_recipes", "progressive_generation_targets",
  "progressive_cfd_runtime_progress", "result_classifications", "result_review_verdicts", "results",
  "campaign_progressive_execution_policies", "progressive_generation_cohorts", "progressive_generation_cohort_targets",
  "attempt_evidence_storage_events", "attempt_evidence_archives", "attempt_evidence_history_projections",
  "progressive_cfd_recovery_plans", "progressive_cfd_recovery_claims", "progressive_publication_recoveries",
  "progressive_publication_recovery_claims", "campaign_local_step_policies", "progressive_cfd_local_step_claims",
  "progressive_scope_requests", "progressive_cfd_claim_turns", "polar_analysis_targets",
  "sync_brokered_evidence_uploads", "solver_evidence_artifacts", "solver_evidence_archives", "solver_evidence_blobs", "force_history",
  "simulation_preset_revisions",
  "solver_evidence_incomplete_quarantines", "solver_evidence_orphan_quarantines",
  "progressive_worker_report_conflicts", "progressive_report_archive_members",
] as const;
const id = Object.fromEntries(["campaign", "plan", "epoch", "generation", "work", "unit", "revision",
  "executionRevision", "airfoil", "older", "source", "failed", "sourceJob", "failedJob", "raw", "solver", "otherSolver", "promise"]
  .map(key => [key, randomUUID()])) as Record<string, string>;
const target = "a".repeat(64);
const recipe = { selection: { solver: "rhoPimpleFoam", reason: "bounded_material_domain_recovery" },
  solver: { forceTransient: true, momentumScheme: "upwind", transientMaxCourant: 0.2 } };
const recipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe });
const evidence = { fidelity: "urans_full", continuation_transient_subdir: "transient_a5", force_history: { t: [0, 1, 2] } };
const evidenceSignature = analysisContentHash(evidence);
const error = "continuation failed: continuation_source_permanent: continuation source case directory not found";
const chosen: UnusedCheckpointSelection = { campaignId: id.campaign, unitId: id.unit,
  sourceAttemptToken: id.source, sourceResultAttemptId: id.raw, failedAttemptToken: id.failed,
  failedJobId: id.failedJob, expectedExtensionSeconds: 43200 };
const confirmation: SavedCheckpointConfirmation = {
  kind: "operator-verified-local-checkpoint-v1", operator: "isolated-test-operator",
  evidenceRef: "test:separate-local-engine-readback", evidenceSha256: "b".repeat(64),
  checkedAt: new Date().toISOString(), readerBuildId: "isolated-test-reader",
  sourceJobId: id.sourceJob, sourceResultAttemptId: id.raw, sourceEvidenceSignature: evidenceSignature,
  sourceSolverId: null, engineCaseSlug: "c1_u90", transientSubdir: "transient_a5",
};
function stop(jobId: string) {
  return { version: 1, job_id: jobId, execution_stopped: true, producer_stopped: true,
    namespace_verified: true, remaining: [], error: null, fence: "terminal_result",
    ownership_basis: "recorded_execution_namespace", observed_at: "2026-01-07T00:00:00.000Z" };
}
function request(jobId: string, remaining: number, continuation = false): PolarRequest {
  return { execution_id: jobId, airfoil: { name: "isolated-checkpoint-test" },
    chord_lengths: [1], speeds: [90], aoa: { angles: [0] },
    solver: { warm_start: true, force_transient: true, transient_fallback: true,
      flow_solver_family: "rhoPimpleFoam", urans_fidelity: "full" },
    expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: "isolated-test-pool",
    expected_solver_budget_version: 2, expected_mesh_recovery_version: 1, expected_urans_recovery_version: 14,
    resources: { case_concurrency: 1, case_solver_allocations: [{ chord: 1, speed: 90, aoa_deg: 0, limit_seconds: remaining }] },
    ...(continuation ? { continue_from: { engine_job_id: id.sourceJob, case_slug: "c1_u90" }, budget_override_s: 43200 } : {}),
  } as PolarRequest;
}
function scope(jobId: string, token: string, remaining: number, continuation = false) {
  return { executionContract: "progressive-cfd-v1", executionId: jobId, epochId: id.epoch,
    generationId: id.generation, targetId: target, stage: 3, recipeId, tokens: [token],
    units: [{ unitId: id.unit, alpha: 0, token, activeBudgetSeconds: remaining }],
    ...(continuation ? { continuation: { extensionId: id.unit, sourceResultAttemptId: id.raw,
      engineJobId: id.sourceJob, engineCaseSlug: "c1_u90", extensionSeconds: 43200 } } : {}),
  };
}
async function insert(table: string, row: Record<string, unknown>, db: DB = client.db) {
  const entries = Object.entries(row);
  await db.execute(sql`INSERT INTO ${sql.identifier(table)} (${sql.join(entries.map(([key]) => sql.identifier(key)), sql`,`)})
    VALUES (${sql.join(entries.map(([, value]) => value !== null && typeof value === "object"
      ? sql`${JSON.stringify(value)}::jsonb` : sql`${value}`), sql`,`)})`);
}
async function snapshot() {
  return Promise.all(["progressive_cfd_attempts", "sim_jobs", "progressive_cfd_evidence", "result_attempts",
    "progressive_remote_dispatches", "progressive_remote_reports", "progressive_cfd_execution_stops", "progressive_cfd_execution_recipes"]
    .map(table => client.db.execute(sql`SELECT to_jsonb(fixture_row) AS row FROM ${sql.identifier(table)} fixture_row ORDER BY to_jsonb(fixture_row)::text`)));
}
async function fixture() {
  await insert("polar_analysis_targets", { id: target, airfoil_id: id.airfoil, mach: 0.2,
    physical: { derived: { mach: 0.2 } } });
  await insert("calculation_epochs", { id: id.epoch, current: true });
  await insert("sim_campaigns", { id: id.campaign, status: "paused", current_plan_revision_id: id.plan });
  await insert("progressive_generations", { id: id.generation, campaign_id: id.campaign, epoch_id: id.epoch,
    plan_revision_id: id.plan, status: "active", stage: 3, benchmark_only: false });
  await insert("progressive_work", { id: id.work, generation_id: id.generation, target_id: target,
    stage: 3, state: "gap", error: "terminal execution has no measured case evidence" });
  await insert("progressive_cfd_units", { id: id.unit, work_id: id.work, purpose: "precise", aoa_deg: 0,
    attempts: 3, state: "gap", active_budget_seconds: 43200, active_seconds: 43202, recipe,
    error: "terminal execution has no measured case evidence" });
  for (const [token, jobId, seconds, day] of [
    [id.older, null, 2, 1], [id.source, id.sourceJob, 43200, 3], [id.failed, id.failedJob, 0, 5],
  ] as const) await insert("progressive_cfd_attempts", { token, unit_id: id.unit, sim_job_id: jobId,
    outcome: "failed", active_seconds: seconds, execution_recipe_id: recipeId,
    started_at: `2026-01-0${day}T00:00:00Z`, finished_at: `2026-01-0${day + 1}T00:00:00Z` });
  for (const [jobId, token, remaining, continuation] of [
    [id.sourceJob, id.source, 43200, false], [id.failedJob, id.failed, 43198, true],
  ] as const) {
    await insert("sim_jobs", { id: jobId, engine_job_id: jobId, campaign_id: id.campaign,
      parent_job_id: continuation ? id.sourceJob : null, airfoil_id: id.airfoil,
      simulation_preset_revision_id: id.executionRevision, status: "failed", engine_state: "failed",
      ingestedAt: "2026-01-07T00:00:00Z", completed_cases: 0, error: continuation ? error : "wall-clock budget guard",
      request_payload: { engineRequest: request(jobId, remaining, continuation), progressive: scope(jobId, token, remaining, continuation) } });
    const proof = stop(jobId);
    await insert("progressive_cfd_execution_stops", { sim_job_id: jobId, engine_job_id: jobId,
      epoch_id: id.epoch, proof, proof_signature: analysisContentHash(proof) });
  }
  await insert("progressive_cfd_execution_recipes", { id: recipeId, source_revision_id: id.revision,
    execution_revision_id: id.executionRevision, recipe });
  await insert("progressive_generation_targets", { generation_id: id.generation, target_id: target, revision_id: id.revision });
  await insert("result_attempts", { id: id.raw, sim_job_id: id.sourceJob, engine_job_id: id.sourceJob,
    airfoil_id: id.airfoil, simulation_preset_revision_id: id.executionRevision, engine_case_slug: "c1_u90", aoa_deg: 0,
    status: "failed", regime: "urans", valid_for_polar: false, error: "stopped by the wall-clock budget guard", evidence_payload: evidence });
  await insert("progressive_cfd_evidence", { attempt_token: id.source, result_attempt_id: id.raw, evidence_signature: evidenceSignature });
  await insert("progressive_cfd_budget_extensions", { unit_id: id.unit, source_attempt_token: id.source,
    source_result_attempt_id: id.raw, source_evidence_signature: evidenceSignature, source_engine_job_id: id.sourceJob,
    source_engine_case_slug: "c1_u90", extension_seconds: 43200, policy_version: "progressive-precise-budget-extension-v1",
    state: "exhausted", claim_attempt_token: id.failed, claimed_at: "2026-01-05T00:00:00Z", consumed_at: "2026-01-07T00:00:00Z" });
  await insert("registered_remote_solvers", { id: id.solver });
  await insert("sync_sweep_promises", { id: id.promise, registered_solver_id: id.solver, status: "cancelled" });
  const envelope = sealProgressiveRemoteExecution({ solverId: id.solver, promiseId: id.promise,
    request: request(id.failedJob, 43198, true), scope: scope(id.failedJob, id.failed, 43198, true) });
  await insert("progressive_remote_dispatches", { sim_job_id: id.failedJob, solver_id: id.solver,
    promise_id: id.promise, envelope, content_signature: envelope.contentSignature });
  const report = { version: 1, solverId: id.solver, promiseId: id.promise, executionId: id.failedJob,
    assignmentSignature: envelope.contentSignature, sequence: 1,
    status: { job_id: id.failedJob, state: "failed", total_cases: 1, completed_cases: 0,
      continuation_failure_kind: "permanent", message: error },
    result: { job_id: id.failedJob, state: "failed", polars: [] }, stopProof: stop(id.failedJob) };
  await insert("progressive_remote_reports", { sim_job_id: id.failedJob, sequence: 1, report,
    content_signature: analysisContentHash(report) });
}

beforeAll(async () => {
  await admin.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
  for (const table of tables) {
    // Clone current column types. The allocation also carries the real pending /
    // claimed / exhausted constraints and uniqueness from the migrated DB.
    await admin.db.execute(table === "progressive_cfd_budget_extensions"
      ? sql`CREATE TABLE ${sql.identifier(schema)}.${sql.identifier(table)}
          (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)`
      : sql`CREATE TABLE ${sql.identifier(schema)}.${sql.identifier(table)} AS
          SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
  }
  await client.db.execute(sql`ALTER TABLE progressive_cfd_attempts
    ALTER COLUMN outcome SET DEFAULT 'running', ALTER COLUMN active_seconds SET DEFAULT 0,
    ALTER COLUMN started_at SET DEFAULT clock_timestamp()`);
});
beforeEach(async () => {
  await client.db.execute(sql`TRUNCATE ${sql.join(tables.map(table => sql.identifier(table)), sql`,`)}`);
  await fixture();
  confirmation.checkedAt = new Date().toISOString();
});
afterAll(async () => {
  await client.sql.end();
  await admin.db.execute(sql`DROP SCHEMA IF EXISTS ${sql.identifier(schema)} CASCADE`);
  await admin.sql.end();
});

describe("explicit unused cross-host checkpoint recovery", () => {
  it("previews read-only, then reuses exactly the original allocation and preserves all evidence and billing", async () => {
    const before = await snapshot();
    const preview = await client.db.transaction(async raw => {
      await raw.execute(sql`SET LOCAL transaction_read_only=on`);
      const db = raw as unknown as DB;
      const settings = await readCheckpointRearmSettings(db);
      const result = await rearmUnusedProgressiveCheckpoint(db, chosen);
      expect(await readCheckpointRearmSettings(db)).toEqual(settings);
      return result;
    });
    expect(preview).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false,
      sourceSolverId: null, remainingActiveSeconds: 43198 });
    expect(await snapshot()).toEqual(before);
    const applied = await rearmUnusedProgressiveCheckpoint(client.db, chosen,
      { apply: true, manifest: preview.manifest, checkpoint: confirmation });
    expect(applied).toMatchObject({ outcome: "rearmed", priorAllocation: { state: "exhausted", claim_attempt_token: id.failed } });
    expect(await snapshot()).toEqual(before);
    const [state] = await client.db.execute(sql`SELECT unit.state,unit.attempts,unit.active_seconds,
      unit.active_budget_seconds,${progressiveCfdEffectiveBudgetSql(sql`unit`)}-unit.active_seconds AS remaining,
      ${progressiveCheckpointOwnerSql()} AS native_owner,${progressiveCheckpointOwnerSql(id.solver)} AS wrong_owner,
      ${progressiveCheckpointRetentionHoldSql(sql`${id.sourceJob}`, sql`${id.sourceJob}`)} AS held
      FROM progressive_cfd_units unit`);
    expect(state).toMatchObject({ state: "pending", attempts: 3, active_seconds: 43202,
      active_budget_seconds: 43200, remaining: 43198, native_owner: true, wrong_owner: false, held: true });
    expect(await client.db.execute(sql`SELECT state,claim_attempt_token,claimed_at,consumed_at FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "pending", claim_attempt_token: null, claimed_at: null, consumed_at: null }]);
    expect((await rearmUnusedProgressiveCheckpoint(client.db, chosen,
      { apply: true, manifest: preview.manifest, checkpoint: confirmation })).outcome).toBe("already_rearmed");
  });

  it("keeps stricter caller limits during recovery and restores settings after preview, refusal, apply and replay", async () => {
    const poolSettings = await readCheckpointRearmSettings(admin.db);
    const rollback = new Error("rollback recovery settings fixture");
    await expect(admin.db.transaction(async raw => {
      const db = raw as unknown as DB;
      await db.execute(sql`SET LOCAL search_path=${sql.raw(`${schema},pg_catalog`)}`);
      await db.execute(sql`SET LOCAL statement_timeout='12s'`);
      await db.execute(sql`SET LOCAL lock_timeout='1750ms'`);
      await db.execute(sql`SET LOCAL jit=on`);
      await db.execute(sql`SET LOCAL join_collapse_limit=7`);
      await db.execute(sql`SET LOCAL from_collapse_limit=6`);
      const callerSettings = await readCheckpointRearmSettings(db);
      await db.execute(sql`CREATE FUNCTION assert_rearm_settings() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF current_setting('statement_timeout') <> '12s' OR current_setting('lock_timeout') <> '1750ms'
            OR current_setting('jit') <> 'off' OR current_setting('join_collapse_limit') <> '1'
            OR current_setting('from_collapse_limit') <> '1' THEN
            RAISE EXCEPTION 'checkpoint recovery changed its bounded settings';
          END IF;
          RETURN NEW;
        END $$`);
      await db.execute(sql`CREATE TRIGGER assert_rearm_settings BEFORE UPDATE ON progressive_cfd_budget_extensions
        FOR EACH ROW EXECUTE FUNCTION assert_rearm_settings()`);
      const preview = await rearmUnusedProgressiveCheckpoint(db, chosen);
      expect(preview.outcome).toBe("eligible");
      expect(await readCheckpointRearmSettings(db)).toEqual(callerSettings);
      await expect(rearmUnusedProgressiveCheckpoint(db, chosen, { apply: true, manifest: preview.manifest,
        checkpoint: { ...confirmation, sourceEvidenceSignature: "0".repeat(64) } })).rejects.toThrow(/separately prove/);
      expect(await readCheckpointRearmSettings(db)).toEqual(callerSettings);
      const apply = () => rearmUnusedProgressiveCheckpoint(db, chosen,
        { apply: true, manifest: preview.manifest, checkpoint: confirmation });
      expect((await apply()).outcome).toBe("rearmed");
      expect(await readCheckpointRearmSettings(db)).toEqual(callerSettings);
      expect((await apply()).outcome).toBe("already_rearmed");
      expect(await readCheckpointRearmSettings(db)).toEqual(callerSettings);
      throw rollback;
    })).rejects.toBe(rollback);
    expect(await readCheckpointRearmSettings(admin.db)).toEqual(poolSettings);
    expect(await client.db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
  });

  it("serializes concurrent explicit uses into one rearm and one exact replay", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    const settled = await Promise.allSettled([1, 2].map(() => rearmUnusedProgressiveCheckpoint(client.db, chosen,
      { apply: true, manifest, checkpoint: confirmation })));
    expect(settled.every(r => r.status === "fulfilled")).toBe(true);
    const results = settled.map(r => { if (r.status === "rejected") throw r.reason; return r.value; });
    expect(results.map(r => r.outcome).sort()).toEqual(["already_rearmed", "rearmed"]);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 1 }]);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_attempts`)).toEqual([{ count: 3 }]);
  });

  it("uses the normal stage-three claim on the original host with a fresh token and the same remaining allowance", async () => {
    // GOE184's original checkpoint came from the already-consumed material
    // fallback. The existing material-plan gate permits only that checkpoint's
    // pending original allowance, never another general material retry.
    const recoveryPlan = randomUUID();
    await insert("progressive_cfd_recovery_plans", { id: recoveryPlan, unit_id: id.unit, ordinal: 1,
      parent_job_id: id.sourceJob, reason: "material_domain", recipe });
    await insert("progressive_cfd_recovery_claims", { attempt_token: id.source, recovery_plan_id: recoveryPlan });
    await client.db.execute(sql`UPDATE progressive_cfd_units SET recipe=${JSON.stringify({ ...recipe,
      selection: { solver: "rhoSimpleFoam" } })}::jsonb`);
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation });
    await client.db.execute(sql`UPDATE sim_campaigns SET status='active'`);
    const fastWork = randomUUID();
    await insert("progressive_work", { id: fastWork, generation_id: id.generation, target_id: target, stage: 2, state: "complete" });
    await insert("progressive_cfd_units", { id: randomUUID(), work_id: fastWork, purpose: "initial",
      aoa_deg: 0, attempts: 0, active_seconds: 0, active_budget_seconds: 900, state: "complete", recipe });
    const input = { owner: "isolated-explicit-rearm", leaseSeconds: 120, solverBudgetVersion: 2, localTimeStepVersion: 1 };
    const before = await snapshot();
    expect(await claimProgressiveCfdUnit(client.db, { ...input, remoteSolverId: id.solver })).toBeNull();
    expect(await snapshot()).toEqual(before);
    const lease = await claimProgressiveCfdUnit(client.db, input);
    expect(lease).toMatchObject({ id: id.unit, stage: 3, remainingActiveSeconds: 43198,
      recipe,
      budgetExtension: { id: id.unit, sourceResultAttemptId: id.raw, engineJobId: id.sourceJob, extensionSeconds: 43200 } });
    expect([id.older, id.source, id.failed]).not.toContain(lease!.token);
    expect(await client.db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
      .toEqual([{ attempts: 4, active_seconds: 43202, active_budget_seconds: 43200 }]);
    expect(await client.db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "claimed", claim_attempt_token: lease!.token }]);
    expect(await client.db.execute(sql`SELECT token,outcome,active_seconds FROM progressive_cfd_attempts
      WHERE token IN (${id.source}::uuid,${id.failed}::uuid) ORDER BY active_seconds`))
      .toEqual([{ token: id.failed, outcome: "failed", active_seconds: 0 }, { token: id.source, outcome: "failed", active_seconds: 43200 }]);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation }))
      .rejects.toThrow(/unleased/);
  });

  it("derives remote source authority from the original verified source rather than the failed child's host", async () => {
    await client.db.execute(sql`DELETE FROM progressive_remote_reports`);
    await client.db.execute(sql`DELETE FROM progressive_remote_dispatches`);
    const promiseId = randomUUID();
    await insert("sync_sweep_promises", { id: promiseId, registered_solver_id: id.solver, status: "cancelled" });
    const envelope = sealProgressiveRemoteExecution({ solverId: id.solver, promiseId,
      request: request(id.sourceJob, 43200), scope: scope(id.sourceJob, id.source, 43200) });
    await insert("progressive_remote_dispatches", { sim_job_id: id.sourceJob, solver_id: id.solver, promise_id: promiseId,
      envelope, content_signature: envelope.contentSignature });
    const preview = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    expect(preview.sourceSolverId).toBe(id.solver);
    await rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest: preview.manifest,
      checkpoint: { ...confirmation, sourceSolverId: id.solver } });
    const [owners] = await client.db.execute(sql`SELECT ${progressiveCheckpointOwnerSql()} AS native,
      ${progressiveCheckpointOwnerSql(id.solver)} AS original FROM progressive_cfd_units unit`);
    expect(owners).toEqual({ native: false, original: true });
  });

  it("rolls back the allocation and unit together if reopening the work fails", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await client.db.execute(sql`CREATE FUNCTION refuse_rearm_work() RETURNS trigger LANGUAGE plpgsql AS
      $$ BEGIN RAISE EXCEPTION 'isolated work update failure'; END $$`);
    await client.db.execute(sql`CREATE TRIGGER refuse_rearm_work BEFORE UPDATE ON progressive_work
      FOR EACH ROW EXECUTE FUNCTION refuse_rearm_work()`);
    try {
      await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation }))
        .rejects.toThrow(/isolated work update failure/);
      expect(await client.db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
        .toEqual([{ state: "exhausted", claim_attempt_token: id.failed }]);
      expect(await client.db.execute(sql`SELECT state,attempts,active_seconds FROM progressive_cfd_units`))
        .toEqual([{ state: "gap", attempts: 3, active_seconds: 43202 }]);
    } finally {
      await client.db.execute(sql`DROP TRIGGER refuse_rearm_work ON progressive_work`);
      await client.db.execute(sql`DROP FUNCTION refuse_rearm_work()`);
    }
  });

  it("requires a separately retained local usability check and refuses an archive-only assertion", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest }))
      .rejects.toThrow(/separately verified/);
    for (const checkpoint of [
      { ...confirmation, kind: "archive-only" }, { ...confirmation, sourceSolverId: id.solver },
      { ...confirmation, sourceEvidenceSignature: "c".repeat(64) }, { ...confirmation, transientSubdir: "transient_a6" },
      { ...confirmation, checkedAt: "2026-01-01T00:00:00Z" },
    ]) await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen,
      { apply: true, manifest, checkpoint: checkpoint as SavedCheckpointConfirmation })).rejects.toThrow(/separately prove/);
  });

  it("pins the reviewed preview and refuses scope drift without any partial rearm", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await client.db.execute(sql`UPDATE progressive_cfd_units SET error='changed after preview'`);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation }))
      .rejects.toThrow(/preview drifted/);
    expect(await client.db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "exhausted", claim_attempt_token: id.failed }]);
  });

  it("refuses an old usability check even when its source identity remains exact", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest,
      checkpoint: { ...confirmation, checkedAt: new Date(Date.now() - 16 * 60 * 1000).toISOString() } }))
      .rejects.toThrow(/refreshed within 15 minutes/);
  });

  it("authenticates an archived original while still requiring separate local checkpoint usability", async () => {
    const archiveId = randomUUID(), eventId = randomUUID(), storedSha = "e".repeat(64);
    await insert("attempt_evidence_archives", { id: archiveId, result_attempt_id: id.raw,
      sim_job_id: id.sourceJob, source_sha256: storedSha, source_byte_size: 123 });
    await insert("attempt_evidence_storage_events", { id: eventId, result_attempt_id: id.raw,
      archive_id: archiveId, completed: true, action: "shorten", verification: { dependencies: {
        verifier: "server-consumers/receipt-bearing-urans-v1", sourceSha256: storedSha, applicationSha256: evidenceSignature,
      } } });
    await insert("attempt_evidence_history_projections", { result_attempt_id: id.raw, archive_id: archiveId,
      projection: { sourceSha256: storedSha, sourceByteSize: 123 } });
    await client.db.execute(sql`UPDATE result_attempts SET evidence_archive_id=${archiveId}::uuid,
      evidence_storage_event_id=${eventId}::uuid,
      evidence_payload=${JSON.stringify({ fidelity: "urans_full", continuation_transient_subdir: "transient_a5" })}::jsonb`);
    expect(analysisContentHash({ fidelity: "urans_full", continuation_transient_subdir: "transient_a5" })).not.toBe(evidenceSignature);
    const before = await snapshot();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest }))
      .rejects.toThrow(/separately verified/);
    expect((await rearmUnusedProgressiveCheckpoint(client.db, chosen,
      { apply: true, manifest, checkpoint: confirmation })).outcome).toBe("rearmed");
    expect(await snapshot()).toEqual(before);
  });

  it("refuses a correctly signed earlier work report even when the last report and persisted accounting say zero", async () => {
    const [row] = await client.db.execute(sql`SELECT report FROM progressive_remote_reports`);
    const terminal = { ...(row.report as Record<string, unknown>), sequence: 2 };
    await client.db.execute(sql`UPDATE progressive_remote_reports SET sequence=2,
      report=${JSON.stringify(terminal)}::jsonb,content_signature=${analysisContentHash(terminal)}`);
    const earlier = { ...terminal, sequence: 1, result: null, stopProof: null,
      status: { job_id: id.failedJob, state: "running", total_cases: 1, completed_cases: 0,
        solver_budget_progress: { version: 1, job_id: id.failedJob, observed_at: "2026-01-05T00:00:00Z",
          cases: [{ chord: 1, speed: 90, aoa_deg: 0, solver_active_seconds: 1, limit_seconds: 43198, solver_running: false }] } } };
    await insert("progressive_remote_reports", { sim_job_id: id.failedJob, sequence: 1, report: earlier,
      content_signature: analysisContentHash(earlier) });
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen)).rejects.toThrow(/history contains work/);
  });

  const refusals: Array<[string, SQL]> = [
    ["historical epoch", sql`UPDATE calculation_epochs SET current=false`],
    ["changed plan", sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}::uuid`],
    ["FAST claim stage", sql`UPDATE progressive_work SET stage=2`],
    ["completed unit", sql`UPDATE progressive_cfd_units SET state='complete'`],
    ["existing precise attempt ceiling", sql`UPDATE progressive_cfd_units SET attempts=5`],
    ["leased unit", sql`UPDATE progressive_cfd_units SET lease_token=${randomUUID()}::uuid,lease_owner='other'`],
    ["billed work", sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${id.failed}::uuid`],
    ["unreconciled billing", sql`UPDATE progressive_cfd_units SET active_seconds=43203`],
    ["changed budget", sql`UPDATE progressive_cfd_units SET active_budget_seconds=43199`],
    ["missing source stop", sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${id.sourceJob}::uuid`],
    ["missing child stop", sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${id.failedJob}::uuid`],
    ["tampered source evidence", sql`UPDATE result_attempts SET evidence_payload='{}'::jsonb`],
    ["changed revision", sql`UPDATE progressive_generation_targets SET revision_id=${randomUUID()}::uuid`],
    ["changed target airfoil", sql`UPDATE polar_analysis_targets SET airfoil_id=${randomUUID()}::uuid`],
    ["changed next numerical recipe", sql`UPDATE progressive_cfd_units SET recipe=jsonb_set(recipe,'{solver,transientMaxCourant}','0.1'::jsonb)`],
    ["child result evidence", sql`UPDATE result_attempts SET sim_job_id=${id.failedJob}::uuid`],
    ["accepted source", sql`UPDATE result_attempts SET valid_for_polar=true`],
    ["active promise", sql`UPDATE sync_sweep_promises SET status='active'`],
    ["unverifiable remote assignment", sql`UPDATE progressive_remote_dispatches SET content_signature=${"d".repeat(64)}`],
    ["same native host", sql`DELETE FROM progressive_remote_dispatches`],
    ["wrong source host", sql`UPDATE sim_jobs SET request_payload=request_payload || '{"remoteProgressiveExecution":{}}'::jsonb WHERE id=${id.sourceJob}::uuid`],
    ["changed signed report", sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,completed_cases}','1'::jsonb)`],
    ["archive-only child report", sql`UPDATE progressive_remote_reports SET archive_bundle_id=${randomUUID()}::uuid`],
    ["missing archived custody", sql`UPDATE result_attempts SET evidence_archive_id=${randomUUID()}::uuid`],
  ];
  it.each(refusals)("refuses %s", async (_name, mutation) => {
    await client.db.execute(mutation);
    const before = await snapshot();
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen)).rejects.toThrow();
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
  });

  it("refuses later claims before or after a prior explicit recovery, even when the later claim failed unused", async () => {
    const { manifest } = await rearmUnusedProgressiveCheckpoint(client.db, chosen);
    await rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation });
    const later = randomUUID();
    await insert("progressive_cfd_attempts", { token: later, unit_id: id.unit, sim_job_id: id.failedJob, active_seconds: 0, outcome: "failed",
      started_at: "2026-01-09T00:00:00Z", finished_at: "2026-01-10T00:00:00Z" });
    await client.db.execute(sql`UPDATE progressive_cfd_units SET attempts=4,state='gap'`);
    await client.db.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='exhausted',claim_attempt_token=${later}::uuid,
      claimed_at='2026-01-09',consumed_at='2026-01-10'`);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, chosen, { apply: true, manifest, checkpoint: confirmation }))
      .rejects.toThrow(/latest stopped/);
    await expect(rearmUnusedProgressiveCheckpoint(client.db, { ...chosen, failedAttemptToken: later }))
      .rejects.toThrow(/latest stopped|another continuation/);
  });
});

// Separate legacy fixture extends this nearest operational suite and keeps all
// original cross-host cases intact. Real immutable archive catalog rows are
// rolled back; no trigger or public fixture cleanup exception is introduced.
it.each(legacyScenarios)("authenticated legacy destination recovery: %s", async scenario => {
  const rollback = new Error("rollback isolated legacy checkpoint fixture");
  await expect(client.db.transaction(async raw => {
    await verifyLegacyCheckpointRecovery(raw as unknown as DB,
      { id, chosen, confirmation, recipe, target, request, scope, stop, insert }, scenario);
    throw rollback;
  })).rejects.toBe(rollback);
});

describe("exact stopped-source precise extension", () => {
  const history = { t: [0, 0.1, 0.2, 0.3], cl: [0.1, 0.11, 0.1, 0.11],
    cd: [0.02, 0.021, 0.02, 0.021], cm: [0, 0, 0, 0] };
  const payload = { ...evidence, case_slug: "c1_u90", aoa_deg: 0, force_history: history };
  const signature = analysisContentHash(payload);
  const selected: PreciseSourceRecoverySelection = { campaignId: id.campaign, generationId: id.generation,
    planRevisionId: id.plan, epochId: id.epoch, sourceJobId: id.sourceJob, sourceSolverId: null,
    units: [{ unitId: id.unit, alpha: 0, sourceAttemptToken: id.source,
      sourceResultAttemptId: id.raw, sourceEvidenceSignature: signature }] };
  const inspected = (): SavedCheckpointConfirmation => ({ ...confirmation, sourceEvidenceSignature: signature,
    checkedAt: new Date().toISOString() });

  beforeEach(async () => {
    await client.db.execute(sql`DELETE FROM progressive_remote_reports`);
    await client.db.execute(sql`DELETE FROM progressive_remote_dispatches`);
    await client.db.execute(sql`DELETE FROM progressive_cfd_budget_extensions`);
    await client.db.execute(sql`DELETE FROM progressive_cfd_attempts WHERE token=${id.failed}::uuid`);
    await client.db.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${id.failedJob}::uuid`);
    await client.db.execute(sql`DELETE FROM sim_jobs WHERE id=${id.failedJob}::uuid`);
    await client.db.execute(sql`UPDATE progressive_cfd_units SET attempts=2,active_seconds=40002,error='precise evidence remains unresolved'`);
    await client.db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=40000 WHERE token=${id.source}::uuid`);
    await client.db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb`);
    await client.db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${signature},solver_active_seconds=40000`);
  });

  async function secondAngle() {
    const next = { unit: randomUUID(), older: randomUUID(), source: randomUUID(), raw: randomUUID() };
    const [existingJob] = await client.db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${id.sourceJob}::uuid`);
    const original = (existingJob.request_payload as { engineRequest: PolarRequest }).engineRequest;
    const originalScope = (existingJob.request_payload as { progressive: ReturnType<typeof scope> }).progressive;
    const alpha = originalScope.units.length;
    const nextPayload = { ...payload, aoa_deg: alpha, continuation_transient_subdir: `transient_a${5 + alpha}` };
    const nextSignature = analysisContentHash(nextPayload);
    const copy = async (table: string, key: string, value: string, patch: Record<string, unknown>) => {
      const [row] = await client.db.execute(sql`SELECT * FROM ${sql.identifier(table)} WHERE ${sql.identifier(key)}=${value}`);
      await insert(table, { ...row, ...patch });
    };
    await copy("progressive_cfd_units", "id", id.unit, { id: next.unit, aoa_deg: alpha });
    await copy("progressive_cfd_attempts", "token", id.older, { token: next.older, unit_id: next.unit });
    await copy("progressive_cfd_attempts", "token", id.source, { token: next.source, unit_id: next.unit });
    await copy("result_attempts", "id", id.raw, { id: next.raw, aoa_deg: alpha, evidence_payload: nextPayload });
    await copy("progressive_cfd_evidence", "attempt_token", id.source,
      { attempt_token: next.source, result_attempt_id: next.raw, evidence_signature: nextSignature });
    const expandedRequest = { ...original, aoa: { angles: [...originalScope.units.map(u => u.alpha), alpha] }, resources: { ...original.resources,
      case_solver_allocations: [...original.resources!.case_solver_allocations!, { chord: 1, speed: 90, aoa_deg: alpha, limit_seconds: 43200 }] } };
    const expandedScope = { ...originalScope, tokens: [...originalScope.tokens, next.source],
      units: [...originalScope.units, { unitId: next.unit, alpha, token: next.source, activeBudgetSeconds: 43200 }] };
    await client.db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({ engineRequest: expandedRequest,
      progressive: expandedScope })}::jsonb WHERE id=${id.sourceJob}::uuid`);
    return { next, selection: { ...selected, units: [...selected.units, { unitId: next.unit, alpha,
      sourceAttemptToken: next.source, sourceResultAttemptId: next.raw, sourceEvidenceSignature: nextSignature }] },
      checkpoints: [inspected(), { ...inspected(), sourceResultAttemptId: next.raw,
        sourceEvidenceSignature: nextSignature, transientSubdir: nextPayload.continuation_transient_subdir }] };
  }

  async function registeredSource() {
    const envelope = sealProgressiveRemoteExecution({ solverId: id.solver, promiseId: id.promise,
      request: request(id.sourceJob, 43200), scope: scope(id.sourceJob, id.source, 43200) });
    await insert("progressive_remote_dispatches", { sim_job_id: id.sourceJob, solver_id: id.solver,
      promise_id: id.promise, envelope, content_signature: envelope.contentSignature });
    return { ...selected, sourceSolverId: id.solver };
  }

  // Extend this real DB preview/apply fixture with the same original-text,
  // catalog, scientific receipt and compact projection boundary as production.
  // Only the object transport is in memory; the normal reader authenticates it.
  async function archivedSources(input = selected, options: { metadataBytes?: number;
    changeOriginal?: (point: Record<string, any>) => void } = {}) {
    const sources = new Map<string, AttemptEvidenceCopySource>();
    const catalog = new Map<string, { archiveId: string; generation: string; sha256: string }>();
    const units: PreciseSourceRecoverySelection["units"] = [];
    const checkpoints: SavedCheckpointConfirmation[] = [];
    for (const unit of input.units) {
      const [row] = await client.db.execute(sql`SELECT * FROM result_attempts WHERE id=${unit.sourceResultAttemptId}::uuid`);
      const point = row.evidence_payload as Record<string, any>;
      point.force_history = { samples: 400,
        t: Array.from({ length: 400 }, (_, i) => i / 10),
        cl: Array.from({ length: 400 }, (_, i) => 0.1 + (i % 2) / 100),
        cd: Array.from({ length: 400 }, (_, i) => 0.02 + (i % 2) / 1000),
        cm: Array.from({ length: 400 }, () => 0) };
      if (options.metadataBytes) point.originalDetail = "x".repeat(options.metadataBytes);
      options.changeOriginal?.(point);
      const digest = analysisContentHash(point);
      await client.db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(point)}::jsonb WHERE id=${row.id}::uuid`);
      const [original] = await client.db.execute(sql`SELECT evidence_payload::text AS text FROM result_attempts WHERE id=${row.id}::uuid`);
      const source: AttemptEvidenceCopySource = { attemptId: String(row.id), resultId: row.result_id as string | null,
        simJobId: row.sim_job_id as string, payloadText: String(original.text) };
      const plan = prepareAttemptEvidenceCopy(source);
      const compact = projectAttemptEvidenceForConsumers(source.payloadText).projectionText;
      const archiveId = randomUUID(), eventId = randomUUID(), generation = "18446744073709551615";
      const removedBytes = plan.historySeries.reduce((sum, entry) => sum + entry.byteSize, 0);
      const projection: AttemptEvidenceProjection = { version: 1, attemptId: source.attemptId, archiveId,
        sourceSha256: plan.sourceSha256, sourceByteSize: plan.sourceByteSize,
        sourceSemanticSha256: reportTextIdentity(canonicalReportJson(parseReportJson(source.payloadText))).sha256,
        compactSha256: reportTextIdentity(compact).sha256,
        compactSemanticSha256: reportTextIdentity(canonicalReportJson(parseReportJson(compact))).sha256,
        removedPaths: plan.historySeries.map(entry => entry.path), removedLogicalBytes: removedBytes, values: {} };
      await insert("attempt_evidence_archives", { id: archiveId, source_instance: "isolated-precise-source",
        result_attempt_id: source.attemptId, result_id: source.resultId, sim_job_id: source.simJobId,
        source_sha256: plan.sourceSha256, source_byte_size: plan.sourceByteSize,
        history_series: plan.historySeries, history_byte_size: removedBytes,
        envelope_sha256: "d".repeat(64), envelope_byte_size: plan.sourceByteSize + 1024,
        stored_sha256: "e".repeat(64), stored_byte_size: plan.sourceByteSize,
        crc32c: "AAAAAA==", bucket: "fixture-evidence",
        object_key: `attempt-evidence/v1/isolated-precise-source/${source.attemptId}/${plan.sourceSha256}.json.gz`,
        generation, verified_at: new Date().toISOString() });
      await insert("attempt_evidence_storage_events", { id: eventId, result_attempt_id: source.attemptId,
        archive_id: archiveId, completed: true, action: "shorten", verification: { dependencies: {
          verifier: "server-consumers/receipt-bearing-urans-v1", sourceSha256: plan.sourceSha256, applicationSha256: digest,
          progressiveScope: { scientific: { attemptToken: unit.sourceAttemptToken, applicationSha256: digest } } } } });
      await insert("attempt_evidence_history_projections", { result_attempt_id: source.attemptId, archive_id: archiveId, projection });
      await client.db.execute(sql`UPDATE result_attempts SET evidence_payload=${compact}::jsonb,
        evidence_archive_id=${archiveId}::uuid,evidence_storage_event_id=${eventId}::uuid WHERE id=${source.attemptId}::uuid`);
      // The reader fingerprints PostgreSQL text, whose whitespace is canonical
      // for jsonb and may differ from the pure projection's encoding.
      await client.db.execute(sql`UPDATE attempt_evidence_history_projections SET projection=jsonb_set(projection,'{compactSha256}',
        to_jsonb(encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex')))
        FROM result_attempts raw WHERE raw.id=${source.attemptId}::uuid AND result_attempt_id=raw.id`);
      await client.db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${digest} WHERE result_attempt_id=${source.attemptId}::uuid`);
      sources.set(source.attemptId, source);
      catalog.set(source.attemptId, { archiveId, generation, sha256: plan.sourceSha256 });
      units.push({ ...unit, sourceEvidenceSignature: digest });
      checkpoints.push({ ...inspected(), sourceResultAttemptId: source.attemptId, sourceEvidenceSignature: digest,
        sourceSolverId: input.sourceSolverId, engineCaseSlug: String(row.engine_case_slug),
        transientSubdir: String(point.continuation_transient_subdir) });
    }
    const read = vi.fn(async (identity: AttemptEvidenceArchiveIdentity, signal?: AbortSignal) => {
      signal?.throwIfAborted();
      const pin = catalog.get(identity.attemptId);
      expect(identity).toMatchObject({ generation: pin?.generation, sourceSha256: pin?.sha256 });
      const source = sources.get(identity.attemptId);
      if (!source) throw new Error("Missing exact fixture archive");
      return { ...source };
    });
    return { selection: { ...input, units }, checkpoints, sources, catalog, reader: { read }, read };
  }

  async function completedRegisteredSource() {
    const remote = await registeredSource();
    await client.db.execute(sql`UPDATE sim_jobs SET status='done',engine_state='completed' WHERE id=${id.sourceJob}::uuid`);
    return archivedSources(remote);
  }

  it("previews read-only and reopens only the reviewed origin with unchanged charges, source evidence and the existing allowance", async () => {
    const sibling = await secondAngle();
    const otherJob = randomUUID();
    const [originalJob] = await client.db.execute(sql`SELECT * FROM sim_jobs WHERE id=${id.sourceJob}::uuid`);
    const otherRequest = { ...request(otherJob, 43200), aoa: { angles: [1] }, resources: {
      ...request(otherJob, 43200).resources, case_solver_allocations: [{ chord: 1, speed: 90, aoa_deg: 1, limit_seconds: 43200 }] } };
    const otherScope = { ...scope(otherJob, sibling.next.source, 43200), tokens: [sibling.next.source],
      units: [{ unitId: sibling.next.unit, alpha: 1, token: sibling.next.source, activeBudgetSeconds: 43200 }] };
    await insert("sim_jobs", { ...originalJob, id: otherJob, engine_job_id: otherJob,
      request_payload: { engineRequest: otherRequest, progressive: otherScope } });
    const proof = stop(otherJob);
    await insert("progressive_cfd_execution_stops", { sim_job_id: otherJob, engine_job_id: otherJob,
      epoch_id: id.epoch, proof, proof_signature: analysisContentHash(proof) });
    await client.db.execute(sql`UPDATE progressive_cfd_attempts SET sim_job_id=${otherJob}::uuid WHERE token=${sibling.next.source}::uuid`);
    await client.db.execute(sql`UPDATE result_attempts SET sim_job_id=${otherJob}::uuid,engine_job_id=${otherJob} WHERE id=${sibling.next.raw}::uuid`);
    await client.db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({ engineRequest: request(id.sourceJob,43200),
      progressive: scope(id.sourceJob,id.source,43200) })}::jsonb WHERE id=${id.sourceJob}::uuid`);
    const before = await snapshot();
    const preview = await client.db.transaction(async tx => {
      await tx.execute(sql`SET LOCAL transaction_read_only=on`);
      return recoverProgressivePreciseSource(tx as unknown as DB, selected);
    });
    expect(preview).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false,
      candidates: [{ unitId: id.unit, activeSeconds: 40002, remainingActiveSeconds: 43200 }] });
    expect(await snapshot()).toEqual(before);
    const applied = await recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest: preview.manifest, checkpoints: [inspected()] });
    expect(applied.outcome).toBe("reopened");
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT id,state,attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units ORDER BY aoa_deg`))
      .toEqual([{ id: id.unit, state: "pending", attempts: 2, active_seconds: 40002, active_budget_seconds: 43200 },
        { id: sibling.next.unit, state: "gap", attempts: 2, active_seconds: 40002, active_budget_seconds: 43200 }]);
    expect(await client.db.execute(sql`SELECT unit_id,source_attempt_token,source_result_attempt_id,extension_seconds,policy_version,state
      FROM progressive_cfd_budget_extensions`)).toEqual([{ unit_id: id.unit, source_attempt_token: id.source,
      source_result_attempt_id: id.raw, extension_seconds: 43200, policy_version: "progressive-precise-budget-legacy-recovery-v1", state: "pending" }]);
    const [hold] = await client.db.execute(sql`SELECT ${progressiveCheckpointRetentionHoldSql(sql`${id.sourceJob}`, sql`${id.sourceJob}`)} AS held`);
    expect(hold.held).toBe(true);
    await expect(recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest: preview.manifest, checkpoints: [inspected()] })).rejects.toThrow();
  });

  it.each([{ remote: false, archived: false }, { remote: true, archived: false },
    { remote: false, archived: true }, { remote: true, archived: true }])(
    "uses the real claim and continuation recipe on only the original owner (registered=$remote archived=$archived)", async ({ remote, archived }) => {
    const original = remote ? await registeredSource() : selected;
    const cold = archived ? await archivedSources(original) : undefined;
    const selection = cold?.selection ?? original;
    const checkpoints = cold?.checkpoints ?? [{ ...inspected(), sourceSolverId: selection.sourceSolverId }];
    const options = { archiveReader: cold?.reader };
    const { manifest } = await recoverProgressivePreciseSource(client.db, selection, options);
    await recoverProgressivePreciseSource(client.db, selection, { ...options, apply: true, manifest, checkpoints });
    await client.db.execute(sql`UPDATE sim_campaigns SET status='active'`);
    const fastWork = randomUUID();
    await insert("progressive_work", { id: fastWork, generation_id: id.generation, target_id: target, stage: 2, state: "complete" });
    await insert("progressive_cfd_units", { id: randomUUID(), work_id: fastWork, purpose: "initial", aoa_deg: 0,
      attempts: 0, active_seconds: 0, active_budget_seconds: 900, state: "complete", recipe });
    const claim = { owner: "isolated-source-recovery", leaseSeconds: 120, solverBudgetVersion: 2, localTimeStepVersion: 1 };
    expect(await claimProgressiveCfdUnit(client.db, { ...claim, ...(remote ? {} : { remoteSolverId: id.solver }) })).toBeNull();
    const lease = await claimProgressiveCfdUnit(client.db, { ...claim, ...(remote ? { remoteSolverId: id.solver } : {}) });
    expect(lease).toMatchObject({ id: id.unit, stage: 3, remainingActiveSeconds: 43200,
      budgetExtension: { sourceResultAttemptId: id.raw, engineJobId: id.sourceJob, engineCaseSlug: "c1_u90", extensionSeconds: 43200 } });
    const execution = await progressiveContinuationExecutionRecipe(client.db, lease!);
    expect(execution.recipe).toEqual(recipe);
    expect(execution.continuationRequest).toEqual(request(id.sourceJob, 43200));
    expect(await client.db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
      .toEqual([{ attempts: 3, active_seconds: 40002, active_budget_seconds: 43200 }]);
    expect(await client.db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "claimed", claim_attempt_token: lease!.token }]);
  });

  it("serializes concurrent explicit uses into one extension without a duplicate or lost charge", async () => {
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    const results = await Promise.allSettled([1, 2].map(() => recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [inspected()] })));
    expect(results.filter(result => result.status === "fulfilled")).toHaveLength(1);
    expect(results.filter(result => result.status === "rejected")).toHaveLength(1);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 1 }]);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count,sum(active_seconds)::float8 AS active FROM progressive_cfd_attempts`))
      .toEqual([{ count: 2, active: 40002 }]);
  });

  it("admits at most sixteen explicitly reviewed angles from one stopped source", async () => {
    const units = [...selected.units];
    const checkpoints = [inspected()];
    for (let index = 1; index < 16; index++) {
      const fixture = await secondAngle();
      units.push(fixture.selection.units[1]);
      checkpoints.push(fixture.checkpoints[1]);
    }
    const selection = { ...selected, units };
    const preview = await recoverProgressivePreciseSource(client.db, selection);
    expect(preview.candidates).toHaveLength(16);
    await recoverProgressivePreciseSource(client.db, selection, { apply: true, manifest: preview.manifest, checkpoints });
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 16 }]);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_units WHERE state='pending' AND attempts=2 AND active_seconds=40002`))
      .toEqual([{ count: 16 }]);
  });

  it("refuses a source with seventeen eligible angles even when only sixteen are listed", async () => {
    const units = [...selected.units];
    for (let index = 1; index < 17; index++) {
      const fixture = await secondAngle();
      if (index < 16) units.push(fixture.selection.units[1]);
    }
    await expect(recoverProgressivePreciseSource(client.db, { ...selected, units })).rejects.toThrow(/exceeds sixteen/);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("uses the existing source-only legacy solver compatibility without rewriting a stored recipe", async () => {
    const legacyRecipe = { ...recipe, selection: { ...recipe.selection, solver: "rhoSimpleFoam" } };
    const legacyRecipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe: legacyRecipe });
    await client.db.execute(sql`UPDATE progressive_cfd_units SET recipe=${JSON.stringify(legacyRecipe)}::jsonb`);
    await client.db.execute(sql`UPDATE progressive_cfd_execution_recipes SET id=${legacyRecipeId},recipe=${JSON.stringify(legacyRecipe)}::jsonb`);
    await client.db.execute(sql`UPDATE progressive_cfd_attempts SET execution_recipe_id=${legacyRecipeId}`);
    await client.db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,recipeId}',${JSON.stringify(legacyRecipeId)}::jsonb)`);
    const before = await snapshot();
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    await recoverProgressivePreciseSource(client.db, selected, { apply: true, manifest, checkpoints: [inspected()] });
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT recipe FROM progressive_cfd_units`)).toEqual([{ recipe: legacyRecipe }]);
  });

  it.each(["inline", "archived"] as const)("rolls back every selected angle when a later insert fails (%s)", async storage => {
    const fixture = await secondAngle();
    const cold = storage === "archived" ? await archivedSources(fixture.selection) : undefined;
    const selection = cold?.selection ?? fixture.selection;
    const checkpoints = cold?.checkpoints ?? fixture.checkpoints;
    const options = { archiveReader: cold?.reader };
    const { manifest } = await recoverProgressivePreciseSource(client.db, selection, options);
    const last = fixture.selection.units.map(u => u.unitId).sort().at(-1)!;
    // The UUID is generated by this fixture; function bodies cannot bind SQL parameters.
    await client.db.execute(sql.raw(`CREATE FUNCTION refuse_precise_source() RETURNS trigger LANGUAGE plpgsql AS
      $$ BEGIN IF NEW.unit_id='${last}'::uuid THEN RAISE EXCEPTION 'isolated source insert refusal'; END IF; RETURN NEW; END $$`));
    await client.db.execute(sql`CREATE TRIGGER refuse_precise_source BEFORE INSERT ON progressive_cfd_budget_extensions
      FOR EACH ROW EXECUTE FUNCTION refuse_precise_source()`);
    const before = await snapshot();
    try {
      await expect(recoverProgressivePreciseSource(client.db, selection,
        { ...options, apply: true, manifest, checkpoints })).rejects.toThrow(/isolated source insert refusal/);
      expect(await snapshot()).toEqual(before);
      expect(await client.db.execute(sql`SELECT state,attempts,active_seconds FROM progressive_cfd_units ORDER BY aoa_deg`))
        .toEqual([{ state: "gap", attempts: 2, active_seconds: 40002 }, { state: "gap", attempts: 2, active_seconds: 40002 }]);
      expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
    } finally {
      await client.db.execute(sql`DROP TRIGGER refuse_precise_source ON progressive_cfd_budget_extensions`);
      await client.db.execute(sql`DROP FUNCTION refuse_precise_source()`);
    }
  });

  it("keeps the original campaign-wide 512 ceiling and rejects empty, duplicate, mixed and over-16 source selections", async () => {
    await expect(recoverProgressivePreciseBudgetExtensions(client.db, { campaignId: id.campaign, expectedCount: 513 })).rejects.toThrow(/bounded expected count/);
    for (const units of [[], [selected.units[0], selected.units[0]], Array.from({ length: 17 }, (_, alpha) => ({
      ...selected.units[0], alpha, unitId: randomUUID(), sourceAttemptToken: randomUUID(), sourceResultAttemptId: randomUUID() }))])
      await expect(recoverProgressivePreciseSource(client.db, { ...selected, units })).rejects.toThrow();
    const mixed = await secondAngle();
    await client.db.execute(sql`UPDATE progressive_cfd_attempts SET sim_job_id=${id.failedJob}::uuid WHERE token=${mixed.next.source}::uuid`);
    await expect(recoverProgressivePreciseSource(client.db, mixed.selection)).rejects.toThrow();
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("requires fresh exact source inspection without manufacturing on-host usability", async () => {
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    await expect(recoverProgressivePreciseSource(client.db, selected, { apply: true, manifest })).rejects.toThrow(/separate saved-source/);
    for (const checkpoint of [
      { ...inspected(), sourceSolverId: id.solver }, { ...inspected(), sourceResultAttemptId: randomUUID() },
      { ...inspected(), transientSubdir: "transient_other" }, { ...inspected(), kind: "archive-only" },
      { ...inspected(), evidenceSha256: "" }, { ...inspected(), checkedAt: new Date(Date.now() - 16 * 60 * 1000).toISOString() },
    ]) await expect(recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [checkpoint as SavedCheckpointConfirmation] })).rejects.toThrow(/separately inspect/);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("refuses changed current runtime proof even when old force evidence is retained", async () => {
    const observation = { job_id: id.sourceJob, observed_at: "2026-01-04T00:00:00.000Z",
      case: { aoa_deg: 0, solver_active_seconds: 40000, limit_seconds: 43200, solver_running: false } };
    await insert("progressive_cfd_runtime_progress", { attempt_token: id.source, engine_job_id: id.sourceJob,
      observed_at: observation.observed_at, active_seconds: 40000, limit_seconds: 43200, solver_running: false,
      observation, observation_signature: analysisContentHash(observation) });
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    await client.db.execute(sql`UPDATE progressive_cfd_runtime_progress SET observation_signature=${"c".repeat(64)}`);
    await expect(recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [inspected()] })).rejects.toThrow(/runtime is still running, stale/);
  });

  it.each([0, 3 * 1024 ** 2])("reads original 400-sample archived history before locks, preserving compact metadata and charges (%i metadata bytes)", async metadataBytes => {
    const fixture = await archivedSources(selected, { metadataBytes });
    const { selection, checkpoints } = fixture;
    await expect(recoverProgressivePreciseSource(client.db, selection)).rejects.toThrow(/canonical sweeper archive reader/);
    const [compact] = await client.db.execute(sql`SELECT evidence_payload,octet_length(evidence_payload::text) AS bytes FROM result_attempts`);
    expect(compact.evidence_payload).toMatchObject({ force_history: { samples: 400 } });
    for (const key of ["t", "cl", "cd", "cm"]) expect((compact.evidence_payload as typeof payload).force_history[key as keyof typeof history]).toBeUndefined();
    if (metadataBytes) expect(compact.bytes).toBeGreaterThan(2 * 1024 ** 2);
    const archiveReader: AttemptEvidenceArchiveReader = { read: async (identity, signal) => {
      // A separate connection must still acquire the actual admission and row
      // locks during every read, including apply. No cloud call may hold them.
      await client.db.transaction(async tx => {
        const [lock] = await tx.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) AS held`);
        expect(lock.held).toBe(true);
        await tx.execute(sql`SELECT id FROM result_attempts WHERE id=${identity.attemptId}::uuid FOR UPDATE NOWAIT`);
        await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${id.campaign}::uuid FOR UPDATE NOWAIT`);
        await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE id=${id.unit}::uuid FOR UPDATE NOWAIT`);
      });
      return fixture.reader.read(identity, signal);
    } };
    const before = await snapshot();
    const first = await recoverProgressivePreciseSource(client.db, selection, { archiveReader });
    expect(first).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false,
      candidates: [{ activeSeconds: 40002, remainingActiveSeconds: 43200 }] });
    expect(await snapshot()).toEqual(before);
    await client.db.execute(sql`UPDATE attempt_evidence_storage_events SET completed=false`);
    await expect(recoverProgressivePreciseSource(client.db, selection,
      { archiveReader, apply: true, manifest: first.manifest, checkpoints })).rejects.toThrow(/original digest/);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
    await client.db.execute(sql`UPDATE attempt_evidence_storage_events SET completed=true`);
    const applied = await recoverProgressivePreciseSource(client.db, selection,
      { archiveReader, apply: true, manifest: first.manifest, checkpoints });
    expect(applied.outcome).toBe("reopened");
    expect(fixture.read).toHaveBeenCalledTimes(2);
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units`))
      .toEqual([{ attempts: 2, active_seconds: 40002, active_budget_seconds: 43200 }]);
    expect(await client.db.execute(sql`SELECT state,source_evidence_signature FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "pending", source_evidence_signature: selection.units[0].sourceEvidenceSignature }]);
  });

  it("recovers a terminal done/completed registered execution with archived budget-stopped URANS evidence", async () => {
    const fixture = await completedRegisteredSource();
    const before = await snapshot();
    const preview = await recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader });
    expect(preview).toMatchObject({ outcome: "eligible", sourceIdentity: { sourceSolverId: id.solver },
      checkpointUsabilityVerified: false, candidates: [{ sourceResultAttemptId: id.raw, activeSeconds: 40002 }] });
    expect(await snapshot()).toEqual(before);
    const applied = await recoverProgressivePreciseSource(client.db, fixture.selection,
      { archiveReader: fixture.reader, apply: true, manifest: preview.manifest, checkpoints: fixture.checkpoints });
    expect(applied.outcome).toBe("reopened");
    expect(fixture.read).toHaveBeenCalledTimes(2);
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT state,attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units`))
      .toEqual([{ state: "pending", attempts: 2, active_seconds: 40002, active_budget_seconds: 43200 }]);
    expect(await client.db.execute(sql`SELECT status,regime,valid_for_polar FROM result_attempts`))
      .toEqual([{ status: "failed", regime: "urans", valid_for_polar: false }]);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 1 }]);
  });

  it.each([
    ["missing ingestion", sql`UPDATE sim_jobs SET "ingestedAt"=NULL`],
    ["ingest token", sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid`],
    ["unexpired ingest lease", sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()+interval '1 hour'`],
    ["missing exact stop", sql`DELETE FROM progressive_cfd_execution_stops`],
    ["changed stop signature", sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${"f".repeat(64)}`],
  ] as const)("keeps terminal completed-source ingestion, lease and stop guards (%s)", async (_name, mutation) => {
    const fixture = await completedRegisteredSource();
    const { manifest } = await recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader });
    await client.db.execute(mutation);
    const before = await snapshot();
    await expect(recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader })).rejects.toThrow();
    await expect(recoverProgressivePreciseSource(client.db, fixture.selection,
      { archiveReader: fixture.reader, apply: true, manifest, checkpoints: fixture.checkpoints })).rejects.toThrow();
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it.each(["missing", "corrupt", "wrong owner"] as const)("refuses an unavailable or unauthenticated original archive (%s)", async fault => {
    const fixture = await archivedSources();
    const { manifest } = await recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader });
    const archiveReader: AttemptEvidenceArchiveReader = { read: async () => {
      if (fault === "missing") throw new Error("fixture archive unavailable");
      const source = fixture.sources.get(id.raw)!;
      return fault === "corrupt" ? { ...source, payloadText: `${source.payloadText} ` }
        : { ...source, simJobId: randomUUID() };
    } };
    const before = await snapshot();
    await expect(recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader })).rejects.toThrow();
    await expect(recoverProgressivePreciseSource(client.db, fixture.selection,
      { archiveReader, apply: true, manifest, checkpoints: fixture.checkpoints })).rejects.toThrow();
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("fails closed when the archive transport ignores cancellation", async () => {
    const fixture = await archivedSources();
    const { manifest } = await recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader });
    const controller = new AbortController();
    const archiveReader: AttemptEvidenceArchiveReader = { read: () => {
      controller.abort();
      return new Promise<AttemptEvidenceCopySource>(() => {});
    } };
    const before = await snapshot();
    await expect(recoverProgressivePreciseSource(client.db, fixture.selection,
      { archiveReader, signal: controller.signal, apply: true, manifest, checkpoints: fixture.checkpoints })).rejects.toThrow(/timed out or was cancelled/);
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("refuses archived reads within a caller transaction while preserving DB-only transaction callers", async () => {
    const fixture = await archivedSources();
    await expect(client.db.transaction(tx => recoverProgressivePreciseSource(tx as unknown as DB,
      fixture.selection, { archiveReader: fixture.reader }))).rejects.toThrow(/outside a caller transaction/);
    expect(fixture.read).not.toHaveBeenCalled();
  });

  const archiveDrifts: Array<[string, SQL]> = [
    ["archive pointer", sql`UPDATE result_attempts SET evidence_archive_id=${randomUUID()}::uuid`],
    ["storage event pointer", sql`UPDATE result_attempts SET evidence_storage_event_id=${randomUUID()}::uuid`],
    ["original generation", sql`UPDATE attempt_evidence_archives SET generation='2'`],
    ["original digest", sql`UPDATE attempt_evidence_archives SET source_sha256=${"f".repeat(64)}`],
    ["stored digest", sql`UPDATE attempt_evidence_archives SET stored_sha256=${"f".repeat(64)}`],
    ["archive owner", sql`UPDATE attempt_evidence_archives SET sim_job_id=${randomUUID()}::uuid`],
    ["scientific receipt", sql`UPDATE progressive_cfd_evidence SET evidence_signature=${"f".repeat(64)}`],
    ["storage proof", sql`UPDATE attempt_evidence_storage_events SET verification=verification || '{"changed":true}'::jsonb`],
    ["projection", sql`UPDATE attempt_evidence_history_projections SET projection=jsonb_set(projection,'{compactSha256}',${JSON.stringify("f".repeat(64))}::jsonb)`],
    ["compact metadata", sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{force_history,samples}','401'::jsonb)`],
  ];
  it.each(archiveDrifts)("rechecks %s inside admission after original preparation", async (_name, mutation) => {
    const fixture = await archivedSources();
    const { manifest } = await recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader });
    let before: Awaited<ReturnType<typeof snapshot>> | undefined;
    // Introduce drift only after hydration has returned, at the exact write
    // transaction boundary. A reader-only recheck would miss these changes.
    const driftDb = { execute: client.db.execute.bind(client.db), transaction: async (callback: Parameters<DB["transaction"]>[0]) => {
      await client.db.execute(mutation);
      before = await snapshot();
      return client.db.transaction(callback);
    } } as unknown as DB;
    await expect(recoverProgressivePreciseSource(driftDb, fixture.selection,
      { archiveReader: fixture.reader, apply: true, manifest, checkpoints: fixture.checkpoints })).rejects.toThrow();
    expect(before).toBeDefined();
    expect(fixture.read).toHaveBeenCalledTimes(2);
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it.each(["scalar only", "missing channel", "mismatched lengths", "unordered time", "nonfinite coefficient"])(
    "requires strictly valid full archived history even with matching original digests (%s)", async fault => {
      const fixture = await archivedSources(selected, { changeOriginal: point => {
        if (fault === "scalar only") point.force_history = { samples: 400 };
        if (fault === "missing channel") delete point.force_history.cm;
        if (fault === "mismatched lengths") point.force_history.cd.pop();
        if (fault === "unordered time") point.force_history.t[2] = point.force_history.t[1];
        if (fault === "nonfinite coefficient") point.force_history.cl[2] = null;
      } });
      const before = await snapshot();
      await expect(recoverProgressivePreciseSource(client.db, fixture.selection,
        { archiveReader: fixture.reader })).rejects.toThrow(fault === "scalar only" ? /history inventory/ : /Retained source history/);
      expect(await snapshot()).toEqual(before);
      expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
    });

  it("keeps the finite 2 MiB inline guard even when the inline history and receipt are valid", async () => {
    const original = { ...payload, originalDetail: "x".repeat(2 * 1024 ** 2) };
    const digest = analysisContentHash(original);
    await client.db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(original)}::jsonb`);
    await client.db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${digest}`);
    const before = await snapshot();
    await expect(recoverProgressivePreciseSource(client.db, { ...selected,
      units: [{ ...selected.units[0], sourceEvidenceSignature: digest }] })).rejects.toThrow(/Retained source history/);
    expect(await snapshot()).toEqual(before);
  });

  it("checks per-original and total archive byte limits before any object read", async () => {
    const units = [...selected.units];
    for (let i = 0; i < 2; i++) units.push((await secondAngle()).selection.units[1]);
    const fixture = await archivedSources({ ...selected, units });
    for (const [bytes, reason] of [[MAX_ATTEMPT_EVIDENCE_BYTES + 1, /bounded byte size/],
      [24 * 1024 ** 2, /64 MiB total byte limit/]] as const) {
      await client.db.execute(sql`UPDATE attempt_evidence_archives SET source_byte_size=${bytes}`);
      await client.db.execute(sql`UPDATE attempt_evidence_history_projections SET projection=jsonb_set(projection,'{sourceByteSize}',${JSON.stringify(bytes)}::jsonb)`);
      await expect(recoverProgressivePreciseSource(client.db, fixture.selection, { archiveReader: fixture.reader })).rejects.toThrow(reason);
      expect(fixture.read).not.toHaveBeenCalled();
    }
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("rejects a reservation racing after the reviewed preview under the normal admission lock", async () => {
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    let release!: () => void, entered!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const ready = new Promise<void>(resolve => { entered = resolve; });
    const reservation = client.db.transaction(async tx => {
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0))`);
      await tx.execute(sql`UPDATE progressive_cfd_units SET lease_owner='racing normal claimant' WHERE id=${id.unit}::uuid`);
      entered();
      await held;
    });
    await ready;
    const apply = recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [inspected()] });
    release();
    await reservation;
    await expect(apply).rejects.toThrow();
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
    expect(await client.db.execute(sql`SELECT attempts,active_seconds FROM progressive_cfd_units`)).toEqual([{ attempts: 2, active_seconds: 40002 }]);
  });

  it("refuses preview drift and a later zero-work reservation before applying any allowance", async () => {
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    await client.db.execute(sql`UPDATE progressive_work SET error='changed after source inspection'`);
    await expect(recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [inspected()] })).rejects.toThrow(/preview drifted/);
    await insert("progressive_cfd_attempts", { token: randomUUID(), unit_id: id.unit,
      active_seconds: 0, outcome: "running", started_at: new Date().toISOString() });
    await client.db.execute(sql`UPDATE progressive_cfd_units SET attempts=3`);
    await expect(recoverProgressivePreciseSource(client.db, selected)).rejects.toThrow(/latest settled|eligible set changed/);
  });

  it("refuses an omitted eligible angle and a source set that changed after preview", async () => {
    const { manifest } = await recoverProgressivePreciseSource(client.db, selected);
    await secondAngle();
    await expect(recoverProgressivePreciseSource(client.db, selected)).rejects.toThrow(/eligible set changed/);
    await expect(recoverProgressivePreciseSource(client.db, selected,
      { apply: true, manifest, checkpoints: [inspected()] })).rejects.toThrow(/eligible set changed/);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  const refusals: Array<[string, SQL]> = [
    ["stale epoch", sql`UPDATE calculation_epochs SET current=false`],
    ["changed plan", sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}::uuid`],
    ["inactive generation", sql`UPDATE progressive_generations SET status='complete'`],
    ["different angle", sql`UPDATE progressive_cfd_units SET aoa_deg=2`],
    ["point case identity differs from raw columns", sql`UPDATE result_attempts SET engine_case_slug='c_other_u90'`],
    ["point angle identity differs from raw columns", sql`UPDATE result_attempts SET aoa_deg=2`],
    ["leased unit", sql`UPDATE progressive_cfd_units SET lease_owner='competing owner'`],
    ["changed true charge", sql`UPDATE progressive_cfd_units SET active_seconds=40003`],
    ["zero-work source", sql`UPDATE progressive_cfd_attempts SET active_seconds=0 WHERE token=${id.source}::uuid`],
    ["unsettled source", sql`UPDATE sim_jobs SET "ingestedAt"=NULL`],
    ["source ingest reservation", sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid`],
    ["missing source stop", sql`DELETE FROM progressive_cfd_execution_stops`],
    ["tampered stop", sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${"c".repeat(64)}`],
    ["changed executed recipe", sql`UPDATE progressive_cfd_execution_recipes SET recipe='{}'::jsonb`],
    ["changed target revision", sql`UPDATE progressive_generation_targets SET revision_id=${randomUUID()}::uuid`],
    ["stale evidence receipt", sql`UPDATE progressive_cfd_evidence SET evidence_signature=${"c".repeat(64)}`],
    ["archived evidence without original custody", sql`UPDATE result_attempts SET evidence_archive_id=${randomUUID()}::uuid`],
    ["fenced archive event", sql`UPDATE result_attempts SET evidence_storage_event_id=${randomUUID()}::uuid,evidence_archive_id=${randomUUID()}::uuid`],
    ["conflicting acceptance", sql`UPDATE result_attempts SET valid_for_polar=true`],
    ["incomplete quarantine", sql`INSERT INTO solver_evidence_incomplete_quarantines(engine_job_id) VALUES (${id.sourceJob})`],
    ["orphan quarantine", sql`INSERT INTO solver_evidence_orphan_quarantines(engine_job_id) VALUES (${id.sourceJob})`],
    ["quarantined worker report", sql`INSERT INTO progressive_worker_report_conflicts(sim_job_id) VALUES (${id.sourceJob}::uuid)`],
    ["archived quarantined report", sql`INSERT INTO progressive_report_archive_members(sim_job_id,member_kind) VALUES (${id.sourceJob}::uuid,'conflict')`],
    ["ambiguous local owner", sql`UPDATE sim_jobs SET request_payload=request_payload || '{"remoteProgressiveExecution":{}}'::jsonb`],
  ];
  it.each(refusals)("refuses %s without reopening or changing original evidence", async (_name, mutation) => {
    await client.db.execute(mutation);
    const before = await snapshot();
    await expect(recoverProgressivePreciseSource(client.db, selected)).rejects.toThrow();
    expect(await snapshot()).toEqual(before);
    expect(await client.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 0 }]);
  });

  it("refuses empty or fabricated history even when its receipt digest matches", async () => {
    const empty = { ...payload, force_history: {} };
    await client.db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(empty)}::jsonb`);
    await client.db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${analysisContentHash(empty)}`);
    await expect(recoverProgressivePreciseSource(client.db, { ...selected,
      units: [{ ...selected.units[0], sourceEvidenceSignature: analysisContentHash(empty) }] })).rejects.toThrow(/Retained source history/);
  });

  it("refuses active, revoked, wrong and tampered registered source ownership", async () => {
    const remote = await registeredSource();
    await expect(recoverProgressivePreciseSource(client.db, selected)).rejects.toThrow(/reviewed owner/);
    await client.db.execute(sql`UPDATE sync_sweep_promises SET status='active'`);
    await expect(recoverProgressivePreciseSource(client.db, remote)).rejects.toThrow(/remains reserved/);
    await client.db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled'`);
    await client.db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`);
    await expect(recoverProgressivePreciseSource(client.db, remote)).rejects.toThrow(/revoked/);
    await client.db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=NULL`);
    await client.db.execute(sql`UPDATE progressive_remote_dispatches SET content_signature=${"c".repeat(64)}`);
    await expect(recoverProgressivePreciseSource(client.db, remote)).rejects.toThrow();
  });
});
