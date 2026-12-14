import { randomUUID } from "node:crypto";
import { verifyLegacyCheckpointRecovery, legacyScenarios } from "./progressive-legacy-checkpoint-rearm-fixture";
import { sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { OPENCFD_2606_ENGINE } from "../../engine-client/src/engine-identity";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash } from "../src/analysis-target";
import { createClient, type DB } from "../src/client";
import { progressiveCheckpointOwnerSql, progressiveCheckpointRetentionHoldSql } from "../src/progressive-checkpoint-authority";
import { progressiveCfdEffectiveBudgetSql } from "../src/progressive-cfd-budget-extension";
import { claimProgressiveCfdUnit } from "../src/progressive-cfd";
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
      return rearmUnusedProgressiveCheckpoint(raw as unknown as DB, chosen);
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
