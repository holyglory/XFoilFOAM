import { randomUUID, createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { readFileSync } from "node:fs";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { verifyLegacyCheckpointRecovery, legacyScenarios, readCheckpointRearmSettings } from "./progressive-legacy-checkpoint-rearm-fixture";
import { is, sql, type SQL } from "drizzle-orm";
import { PgDialect, PgTransaction } from "drizzle-orm/pg-core";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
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
import { progressiveUnsteadyRecipe } from "../src/progressive-cfd-numerical-recovery";
import { recoverProgressivePreciseSource, type PreciseSourceRecoverySelection } from "../src/progressive-precise-source-recovery";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { crc32c } from "../../core/src/result-history-storage";
import { projectSignedProgressivePoint } from "../src/progressive-remote-point-projection";
import { readProgressiveReportArchiveText } from "../src/progressive-report-archive";
import { installProgressiveReportArchiveReader, type ProgressiveReportArchiveIdentity } from "../src/progressive-report-reader";
import { PRECISE_SAME_OWNER_CHECKPOINT_REARM, LEGACY_CHECKPOINT_REARM,
  type CanonicalCheckpointDeployment, type LegacyCheckpointLiveRequest } from "../src/progressive-legacy-checkpoint-rearm";
import {
  rearmUnusedProgressiveCheckpoint,
  type SavedCheckpointConfirmation,
  type UnusedCheckpointSelection,
} from "../src/progressive-unused-checkpoint-rearm";
import { recoverUnusedProgressiveStartExtension,
  type UnusedStartExtensionSelection } from "../src/progressive-unused-start-extension";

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
  // Registered claims read this policy even when no short-work-only window is active.
  "registered_short_work_only_windows",
  "progressive_cfd_execution_stops", "progressive_remote_reports", "result_attempts",
  // Retry and terminal-recovery guards join diagnostic receipts to report inventories and sources.
  "progressive_remote_diagnostic_receipts", "progressive_remote_report_inventories",
  "progressive_remote_report_sources", "progressive_diagnostic_retry_reviews",
  "progressive_cfd_evidence", "progressive_cfd_execution_recipes", "progressive_generation_targets",
  "progressive_cfd_runtime_progress", "result_classifications", "result_review_verdicts", "results",
  "campaign_progressive_execution_policies", "progressive_generation_cohorts", "progressive_generation_cohort_targets",
  "attempt_evidence_storage_events", "attempt_evidence_archives", "attempt_evidence_history_projections",
  "progressive_cfd_recovery_plans", "progressive_cfd_recovery_claims", "progressive_publication_recoveries",
  "progressive_publication_recovery_claims", "campaign_local_step_policies", "progressive_cfd_local_step_claims",
  "progressive_scope_requests", "progressive_cfd_claim_turns", "polar_analysis_targets",
  "sync_brokered_evidence_uploads", "solver_evidence_artifacts", "solver_evidence_archives", "solver_evidence_blobs", "force_history",
  "simulation_preset_revisions",
  "progressive_remote_evidence_receipts",
  "solver_evidence_incomplete_quarantines", "solver_evidence_orphan_quarantines",
  "progressive_worker_report_conflicts", "progressive_report_archive_members", "progressive_report_archive_bundles",
  "progressive_unused_material_claims",
  "progressive_worker_submission_intents", "sync_sweep_promise_points", "sync_remote_promise_cancellations", "progressive_cancelled_runtime_charges",
] as const;

// Stay silent (and never open an observer connection) for fast fixtures. The
// independent, read-only client can still observe waits when either test pool
// is occupied. Only server-classified verbs and allowlisted relation names
// leave PostgreSQL; query text, parameters and error details never do.
function watchFixtureDelay(suite: string, test: string | null, initialPhase: string) {
  const started = performance.now();
  let phase = initialPhase, stopped = false;
  let observer: ReturnType<typeof createClient> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let pending = Promise.resolve();
  const sample = async () => {
    const observedPhase = phase, elapsedMs = Math.round(performance.now() - started);
    let observations: Array<Record<string, unknown>> | null = null;
    try {
      observer ??= createClient({ max: 1, connection: {
        application_name: "unused-checkpoint-fixture-diagnostics", default_transaction_read_only: "on",
        statement_timeout: "2000", lock_timeout: "1000",
      } });
      observations = await observer.db.execute(sql`
        WITH observed AS (
          SELECT activity.state, activity.wait_event_type, activity.wait_event,
            cardinality(pg_catalog.pg_blocking_pids(activity.pid)) > 0 AS blocked,
            CASE WHEN upper(substring(activity.query FROM '^[[:space:]]*([[:alpha:]]+)')) IN
              ('SELECT','WITH','INSERT','UPDATE','DELETE','TRUNCATE','CREATE','ALTER','DROP','SET','SHOW','BEGIN','COMMIT','ROLLBACK')
              THEN upper(substring(activity.query FROM '^[[:space:]]*([[:alpha:]]+)')) ELSE 'other' END AS query_verb,
            ARRAY(SELECT DISTINCT relation.relname::text
              FROM pg_catalog.pg_locks locks
              JOIN pg_catalog.pg_class relation ON relation.oid=locks.relation
              JOIN pg_catalog.pg_namespace namespace ON namespace.oid=relation.relnamespace
              WHERE locks.pid=activity.pid AND locks.database=activity.datid
                AND namespace.nspname IN (${schema}, 'public')
                AND relation.relname IN (${sql.join(tables.map(table => sql`${table}`), sql`,`)})
              ORDER BY relation.relname::text) AS tables,
            extract(epoch FROM clock_timestamp()-activity.query_start)*1000 AS query_elapsed_ms
          FROM pg_catalog.pg_stat_activity activity
          WHERE activity.datname=current_database() AND activity.pid<>pg_backend_pid()
            AND activity.backend_type='client backend' AND activity.state IS DISTINCT FROM 'idle'
        )
        SELECT state, wait_event_type, wait_event, query_verb, tables,
          count(*)::int AS backends, count(*) FILTER (WHERE blocked)::int AS blocked,
          round(max(query_elapsed_ms))::double precision AS longest_query_ms
        FROM observed GROUP BY state, wait_event_type, wait_event, query_verb, tables
        ORDER BY blocked DESC, longest_query_ms DESC NULLS LAST, state, query_verb, tables
      `);
    } catch {
      // Observation must never replace a test failure or print driver/SQL details.
    }
    if (!stopped) console.warn("[unused-checkpoint fixture delay]", JSON.stringify({
      suite, test, phase: observedPhase, elapsedMs, scope: "current_test_database", observations,
      observationError: observations === null ? "wait observation unavailable" : null,
    }));
  };
  const tick = () => {
    pending = sample().finally(() => {
      if (!stopped) timer = setTimeout(tick, 20_000).unref();
    });
  };
  timer = setTimeout(tick, 4_000).unref();
  return {
    setPhase(next: string) { phase = next; },
    async stop() {
      stopped = true;
      clearTimeout(timer);
      // Bound observer shutdown too, including a connection/query still pending.
      // Settling both promises keeps diagnostic errors from masking test errors.
      await Promise.allSettled([pending, observer?.sql.end({ timeout: 1 })]);
    },
  };
}
let activeFixtureDiagnostics: ReturnType<typeof watchFixtureDelay> | undefined;
let suiteSetupDiagnostics: ReturnType<typeof watchFixtureDelay> | undefined;
async function observeSuiteFixture(initialPhase: string,
  run: (setPhase: (phase: string) => void) => Promise<void>) {
  const diagnostics = watchFixtureDelay("progressive-unused-checkpoint-rearm", null, initialPhase);
  suiteSetupDiagnostics = diagnostics;
  try { await run(diagnostics.setPhase); }
  finally {
    await diagnostics.stop();
    if (suiteSetupDiagnostics === diagnostics) suiteSetupDiagnostics = undefined;
  }
}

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
    "progressive_remote_dispatches", "progressive_remote_reports", "progressive_cfd_execution_stops", "progressive_cfd_execution_recipes",
    "progressive_unused_material_claims"]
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

beforeAll(() => observeSuiteFixture("beforeAll: create isolated schema", async setPhase => {
  await admin.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
  for (const table of tables) {
    if (table === "progressive_unused_material_claims" || table === "progressive_diagnostic_retry_reviews") continue;
    setPhase(`beforeAll: clone ${table}`);
    // Clone current column types. The allocation also carries the real pending /
    // claimed / exhausted constraints and uniqueness from the migrated DB.
    await admin.db.execute(table === "progressive_cfd_budget_extensions"
      ? sql`CREATE TABLE ${sql.identifier(schema)}.${sql.identifier(table)}
          (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)`
      : sql`CREATE TABLE ${sql.identifier(schema)}.${sql.identifier(table)} AS
          SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
  }
  // Install the real receipt validation and admission guards in this schema.
  // Its foreign keys need the parent keys omitted by the column-only clones.
  for (const [table, columns] of [
    ["progressive_cfd_units", ["id"]],
    ["progressive_cfd_recovery_claims", ["attempt_token"]],
    ["progressive_cfd_recovery_plans", ["id"]],
    ["sim_jobs", ["id"]],
    ["progressive_remote_reports", ["sim_job_id", "sequence"]],
  ] as const) {
    setPhase(`beforeAll: primary key for ${table}`);
    await client.db.execute(sql`ALTER TABLE ${sql.identifier(table)}
      ADD PRIMARY KEY (${sql.join(columns.map(column => sql.identifier(column)), sql`,`)})`);
  }
  for (const migrationName of [
    "0245_progressive_unused_material_claim.sql",
    "0255_progressive_diagnostic_retry_reviews.sql",
  ]) {
    setPhase(`beforeAll: install ${migrationName}`);
    const migration = readFileSync(new URL(`../migrations/${migrationName}`, import.meta.url), "utf8");
    for (const statement of migration.split("--> statement-breakpoint")) {
      await client.db.execute(sql.raw(statement
        .replaceAll("public.", `"${schema}".`)
        .replaceAll("search_path = pg_catalog, public", `search_path = pg_catalog, "${schema}"`)
        // The canonical notifier only publishes a notification; every table
        // and the diagnostic requeue trigger remain in the isolated schema.
        .replaceAll("EXECUTE FUNCTION notify_progressive_work_changed()",
          "EXECUTE FUNCTION public.notify_progressive_work_changed()")));
    }
  }
  setPhase("beforeAll: attempt defaults");
  await client.db.execute(sql`ALTER TABLE progressive_cfd_attempts
    ALTER COLUMN outcome SET DEFAULT 'running', ALTER COLUMN active_seconds SET DEFAULT 0,
    ALTER COLUMN started_at SET DEFAULT clock_timestamp()`);
}));
beforeEach(async context => {
  const diagnostics = watchFixtureDelay(context.task.suite?.name ?? "progressive-unused-checkpoint-rearm",
    context.task.name, "beforeEach: truncate isolated tables");
  activeFixtureDiagnostics = diagnostics;
  context.onTestFinished(async () => {
    await diagnostics.stop();
    if (activeFixtureDiagnostics === diagnostics) activeFixtureDiagnostics = undefined;
  });
  await client.db.execute(sql`TRUNCATE ${sql.join(tables.map(table => sql.identifier(table)), sql`,`)}`);
  diagnostics.setPhase("beforeEach: seed checkpoint fixture");
  await fixture();
  confirmation.checkedAt = new Date().toISOString();
  diagnostics.setPhase("test body");
});
afterAll(async () => {
  // Vitest can time out a setup hook without unwinding its pending promise.
  // Close its observer here as well, before waiting for the fixture pools.
  await suiteSetupDiagnostics?.stop();
  await activeFixtureDiagnostics?.stop();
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

describe("archived unused cross-host checkpoint recovery", () => {
  type Row = Record<string, any>;
  const transactionDepth = new AsyncLocalStorage<number>();
  let readContexts: Array<{ depth: number; callerTransaction: boolean }> = [];
  beforeEach(() => { readContexts = []; });
  afterEach(() => {
    installProgressiveReportArchiveReader(null);
    expect(readContexts.every(c => c.depth === 0 && !c.callerTransaction),
      "Every cold object read must finish outside a recovery/caller transaction").toBe(true);
  });

  // The production reader deliberately qualifies its immutable archive catalog
  // with public. Route only those two relations to this suite's existing
  // isolated schema. Queries, parameters, real connections and transaction
  // identity remain intact; no public archive history is written or unsealed.
  function isolatedCatalogDb(connection: DB, beforeTransaction?: () => Promise<void>): DB {
    return new Proxy(connection, {
      get(db, key, receiver) {
        if (key === "execute") return (query: Parameters<DB["execute"]>[0]) => {
          const compiled = new PgDialect().sqlToQuery(typeof query === "string" ? sql.raw(query) : query.getSQL());
          const rewritten = compiled.sql.replace(/\bpublic\.(progressive_report_archive_bundles|progressive_report_archive_members)\b/g,
            `"${schema}".$1`);
          if (rewritten === compiled.sql) return db.execute(query);
          const chunks: SQL[] = [];
          let cursor = 0;
          for (const match of rewritten.matchAll(/\$(\d+)/g)) {
            const position = match.index!;
            chunks.push(sql.raw(rewritten.slice(cursor, position)), sql`${compiled.params[Number(match[1]) - 1]}`);
            cursor = position + match[0].length;
          }
          chunks.push(sql.raw(rewritten.slice(cursor)));
          return db.execute(sql.join(chunks, sql.raw("")));
        };
        if (key === "transaction") return (run: Parameters<DB["transaction"]>[0], config?: Parameters<DB["transaction"]>[1]) => {
          const enter = async () => {
            await beforeTransaction?.();
            return db.transaction(raw => transactionDepth.run((transactionDepth.getStore() ?? 0) + 1,
              () => run(isolatedCatalogDb(raw as unknown as DB) as Parameters<typeof run>[0])), config);
          };
          return enter();
        };
        return Reflect.get(db, key, receiver);
      },
    });
  }

  async function archiveReport(db: DB, report: Row, archived = true) {
    const signature = analysisContentHash(report);
    await db.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,report,content_signature)
      VALUES(${report.executionId}::uuid,${report.sequence},${JSON.stringify(report)}::jsonb,${signature})
      ON CONFLICT(sim_job_id,sequence) DO UPDATE SET report=EXCLUDED.report,content_signature=EXCLUDED.content_signature,
        archive_bundle_id=NULL,archived_at=NULL,result_payload_hash=NULL`);
    if (!archived) return null;
    const [original] = await db.execute<Row>(sql`SELECT report::text AS body FROM progressive_remote_reports
      WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
    const text = String(original.body), proof = reportTextIdentity(text), bundleId = randomUUID();
    const key = `isolated-cross-host/${bundleId}.jsonl.gz`;
    const metadata = { kind: "report", sourceKind: "remote", executionId: report.executionId,
      sequence: report.sequence, contentSignature: signature, reportSha256: proof.sha256, reportByteSize: proof.byteSize };
    const bytes = gzipSync(JSON.stringify(metadata).slice(0, -1) + ',"report":' + text + "}\n");
    await insert("progressive_report_archive_bundles", { id: bundleId, source_kind: "remote", sim_job_id: report.executionId,
      bucket: "isolated-cross-host", object_key: key, generation: "12345678901234567", mime_type: "application/gzip",
      archive_format: "jsonl", compression: "gzip", stored_sha256: createHash("sha256").update(bytes).digest("hex"),
      stored_byte_size: bytes.length, crc32c: crc32c(bytes), member_count: 1,
      first_sequence: report.sequence, last_sequence: report.sequence, verified_at: new Date().toISOString() }, db);
    await insert("progressive_report_archive_members", { bundle_id: bundleId, source_kind: "remote",
      sim_job_id: report.executionId, sequence: report.sequence, member_kind: "report", content_signature: signature,
      report_sha256: proof.sha256, report_byte_size: proof.byteSize }, db);
    await db.execute(sql`UPDATE progressive_remote_reports SET report=public.progressive_report_compact_header(report),
      archive_bundle_id=${bundleId}::uuid,archived_at=clock_timestamp(),result_payload_hash=NULL
      WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
    return { text, bytes, key, bundleId, proof };
  }

  async function compactSource(db: DB) {
    const archiveId = randomUUID(), eventId = randomUUID();
    const [original] = await db.execute<Row>(sql`SELECT evidence_payload::text AS body FROM result_attempts WHERE id=${id.raw}::uuid`);
    const proof = reportTextIdentity(original.body);
    await insert("attempt_evidence_archives", { id: archiveId, result_attempt_id: id.raw, sim_job_id: id.sourceJob,
      source_sha256: proof.sha256, source_byte_size: proof.byteSize }, db);
    await insert("attempt_evidence_storage_events", { id: eventId, result_attempt_id: id.raw, archive_id: archiveId,
      completed: true, action: "shorten", verification: { dependencies: {
        verifier: "server-consumers/receipt-bearing-urans-v1", sourceSha256: proof.sha256, applicationSha256: evidenceSignature,
      } } }, db);
    await insert("attempt_evidence_history_projections", { result_attempt_id: id.raw, archive_id: archiveId,
      projection: { sourceSha256: proof.sha256, sourceByteSize: proof.byteSize } }, db);
    await db.execute(sql`UPDATE result_attempts SET evidence_archive_id=${archiveId}::uuid,evidence_storage_event_id=${eventId}::uuid,
      evidence_payload=${JSON.stringify({ fidelity: "urans_full", continuation_transient_subdir: "transient_a5" })}::jsonb
      WHERE id=${id.raw}::uuid`);
  }

  async function archivedFixture(alpha = 0, emptyPolar = false) {
    const db = isolatedCatalogDb(client.db);
    // Reproduce GOE184's eight-angle hub-source / one-angle wrong-host shape.
    // These are isolated test cells and UUIDs, not imported production evidence.
    const angles = emptyPolar ? [-5, -4, -3, -2, -1, 0, 1, 2] : [-5, -4, -3, -2, -1, 0, 5, 7];
    const sourceRequest = request(id.sourceJob, 43200);
    const fluid = { kinematic_viscosity: 90 / 6136793.691486922 };
    if (emptyPolar) sourceRequest.fluid = fluid;
    sourceRequest.aoa = { angles };
    sourceRequest.resources!.case_solver_allocations = angles.map(aoa_deg => ({ chord: 1, speed: 90, aoa_deg, limit_seconds: 43200 }));
    const sourceScope = scope(id.sourceJob, id.source, 43200);
    sourceScope.units = angles.map(aoa => ({ unitId: aoa === alpha ? id.unit : randomUUID(),
      alpha: aoa, token: aoa === alpha ? id.source : randomUUID(), activeBudgetSeconds: 43200 }));
    sourceScope.tokens = sourceScope.units.map(unit => unit.token);
    await db.execute(sql`UPDATE sim_jobs SET total_cases=8,completed_cases=8,
      request_payload=${JSON.stringify({ engineRequest: sourceRequest, progressive: sourceScope })}::jsonb WHERE id=${id.sourceJob}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET aoa_deg=${alpha} WHERE id=${id.unit}::uuid`);
    await db.execute(sql`UPDATE result_attempts SET aoa_deg=${alpha} WHERE id=${id.raw}::uuid`);
    const childRequest = request(id.failedJob, 43198, true), childScope = scope(id.failedJob, id.failed, 43198, true);
    if (emptyPolar) childRequest.fluid = fluid;
    childRequest.aoa = { angles: [alpha] };
    childRequest.resources!.case_solver_allocations![0].aoa_deg = alpha;
    childScope.units[0].alpha = alpha;
    const envelope = sealProgressiveRemoteExecution({ solverId: id.solver, promiseId: id.promise, request: childRequest, scope: childScope });
    await db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({ engineRequest: childRequest, progressive: childScope })}::jsonb
      WHERE id=${id.failedJob}::uuid`);
    await db.execute(sql`UPDATE progressive_remote_dispatches SET envelope=${JSON.stringify(envelope)}::jsonb,
      content_signature=${envelope.contentSignature} WHERE sim_job_id=${id.failedJob}::uuid`);
    const report: Row = { version: 1, solverId: id.solver, promiseId: id.promise, executionId: id.failedJob,
      assignmentSignature: envelope.contentSignature, sequence: 1,
      status: { job_id: id.failedJob, state: "failed", total_cases: 1, completed_cases: 0,
        continuation_failure_kind: "permanent", message: error,
        solver_budget_progress: { version: 1, job_id: id.failedJob, observed_at: "2026-01-07T00:00:00Z",
          cases: [{ chord: 1, speed: 90, aoa_deg: alpha, solver_active_seconds: 0, limit_seconds: 43198, solver_running: false }] } },
      result: { job_id: id.failedJob, state: "failed", ...(emptyPolar ? {
        engine: { ...OPENCFD_2606_ENGINE, build_id: "isolated-cross-host", application_source_sha256: "a".repeat(64) },
      } : {}), polars: emptyPolar ? [{ attempts: [], points: [], chord: 1, mach: null,
        rans_precalc_promotion: null, reynolds: 90 / fluid.kinematic_viscosity, speed: 90 }] : [] }, stopProof: stop(id.failedJob) };
    const archived = (await archiveReport(db, report))!;
    const objects = new Map([[archived.key, archived.bytes]]);
    await compactSource(db);
    const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity, readerDb: DB) => {
      readContexts.push({ depth: transactionDepth.getStore() ?? 0, callerTransaction: is(readerDb, PgTransaction) });
      const bytes = objects.get(identity.objectKey);
      if (!bytes) throw new Error("Isolated archived original is unavailable");
      return readProgressiveReportArchiveText(Readable.from([bytes]), identity);
    });
    installProgressiveReportArchiveReader({ read });
    const save = async (value: Row, cold = true) => {
      const stored = await archiveReport(db, value, cold);
      if (stored) objects.set(stored.key, stored.bytes);
      return stored;
    };
    return { db, report, archived, read, objects, save, checkpoint: { ...confirmation, checkedAt: new Date().toISOString() } };
  }

  async function coldEvidenceSnapshot() {
    return [await snapshot(), await Promise.all(["progressive_report_archive_bundles", "progressive_report_archive_members",
      "attempt_evidence_archives", "attempt_evidence_storage_events", "attempt_evidence_history_projections",
      "progressive_cfd_runtime_progress", "sync_sweep_promises", "registered_remote_solvers", "results", "result_classifications"]
      .map(table => client.db.execute(sql`SELECT to_jsonb(fixture_row) AS row FROM ${sql.identifier(table)} fixture_row ORDER BY to_jsonb(fixture_row)::text`)))];
  }
  async function coldRecoverySnapshot() {
    return [await coldEvidenceSnapshot(), await Promise.all(["progressive_cfd_units", "progressive_work", "progressive_cfd_budget_extensions"]
      .map(table => client.db.execute(sql`SELECT to_jsonb(fixture_row) AS row FROM ${sql.identifier(table)} fixture_row ORDER BY to_jsonb(fixture_row)::text`)))];
  }

  it.each([
    ...[-5, 0, 5].map(alpha => ({ alpha, emptyPolar: false })),
    ...[0, 1, 2].map(alpha => ({ alpha, emptyPolar: true })),
  ])("authenticates the cold zero-work child for only the selected $alpha-degree hub cell, without changing history or allowance (empty polar=$emptyPolar)", async ({ alpha, emptyPolar }) => {
    const f = await archivedFixture(alpha, emptyPolar);
    const [{ report, archive_bundle_id, result_payload_hash, bytes }] = await f.db.execute<Row>(sql`
      SELECT report,archive_bundle_id,result_payload_hash,octet_length(report::text) AS bytes FROM progressive_remote_reports`);
    expect(archive_bundle_id).toBe(f.archived.bundleId);
    expect(result_payload_hash).toBeNull();
    expect(bytes).toBeLessThan(4096);
    expect(report.status.solver_budget_progress).toBeUndefined();
    expect(analysisContentHash(report)).not.toBe(analysisContentHash(f.report));
    expect(await f.db.execute(sql`SELECT evidence_payload FROM result_attempts WHERE id=${id.raw}::uuid`))
      .toEqual([{ evidence_payload: { fidelity: "urans_full", continuation_transient_subdir: "transient_a5" } }]);
    // Independent connections can take the real admission and row locks during
    // every cloud read. The reader also records actual transaction identity.
    installProgressiveReportArchiveReader({ read: async (identity, readerDb) => {
      await client.db.transaction(async tx => {
        const [lock] = await tx.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) AS held`);
        expect(lock.held).toBe(true);
        await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${id.campaign}::uuid FOR UPDATE NOWAIT`);
        await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE id=${id.unit}::uuid FOR UPDATE NOWAIT`);
        await tx.execute(sql`SELECT id FROM result_attempts WHERE id=${id.raw}::uuid FOR UPDATE NOWAIT`);
        await tx.execute(sql`SELECT sequence FROM progressive_remote_reports WHERE sim_job_id=${id.failedJob}::uuid FOR UPDATE NOWAIT`);
      });
      return f.read(identity, readerDb);
    } });
    const before = await coldRecoverySnapshot(), evidenceBefore = await coldEvidenceSnapshot();
    const readOnlyClient = createClient({ max: 1, connection: { search_path: `${schema},pg_catalog`, default_transaction_read_only: "on" } });
    const preview = await (async () => {
      try { return await rearmUnusedProgressiveCheckpoint(isolatedCatalogDb(readOnlyClient.db), chosen); }
      finally { await readOnlyClient.sql.end(); }
    })();
    expect(preview).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false,
      sourceSolverId: null, remainingActiveSeconds: 43198 });
    expect(await coldRecoverySnapshot()).toEqual(before);
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen, { apply: true, manifest: preview.manifest }))
      .rejects.toThrow(/separately verified/);
    expect(await coldRecoverySnapshot()).toEqual(before);
    const apply = () => rearmUnusedProgressiveCheckpoint(f.db, chosen,
      { apply: true, manifest: preview.manifest, checkpoint: f.checkpoint });
    expect((await apply()).outcome).toBe("rearmed");
    expect((await apply()).outcome).toBe("already_rearmed");
    expect(await coldEvidenceSnapshot()).toEqual(evidenceBefore);
    expect(await f.db.execute(sql`SELECT state,attempts,active_seconds,active_budget_seconds,recipe FROM progressive_cfd_units`))
      .toEqual([{ state: "pending", attempts: 3, active_seconds: 43202, active_budget_seconds: 43200, recipe }]);
    expect(await f.db.execute(sql`SELECT state,claim_attempt_token,claimed_at,consumed_at,extension_seconds,
      source_attempt_token,source_result_attempt_id,source_evidence_signature FROM progressive_cfd_budget_extensions`))
      .toEqual([{ state: "pending", claim_attempt_token: null, claimed_at: null, consumed_at: null, extension_seconds: 43200,
        source_attempt_token: id.source, source_result_attempt_id: id.raw, source_evidence_signature: evidenceSignature }]);
    const [owners] = await f.db.execute(sql`SELECT ${progressiveCheckpointOwnerSql()} AS native,
      ${progressiveCheckpointOwnerSql(id.solver)} AS wrong_host,
      ${progressiveCheckpointRetentionHoldSql(sql`${id.sourceJob}`, sql`${id.sourceJob}`)} AS retained
      FROM progressive_cfd_units unit WHERE unit.id=${id.unit}::uuid`);
    expect(owners).toEqual({ native: true, wrong_host: false, retained: true });
    expect(f.read).toHaveBeenCalled();
    for (const [identity] of f.read.mock.calls) expect(identity).toMatchObject({ sourceKind: "remote", memberKind: "report",
      executionId: id.failedJob, sequence: 1, generation: "12345678901234567",
      reportSha256: f.archived.proof.sha256, reportByteSize: f.archived.proof.byteSize });
  });

  const shellRefusals: Array<[string, (report: Row) => void, RegExp]> = [
    ["unknown polar field", r => { r.result.polars[0].unknown = []; }, /history contains work/],
    ["missing points", r => { delete r.result.polars[0].points; }, /assigned polar scope/],
    ["missing attempts", r => { delete r.result.polars[0].attempts; }, /history contains work/],
    ["null attempts", r => { r.result.polars[0].attempts = null; }, /history contains work/],
    ["mismatched chord", r => { r.result.polars[0].chord = 2; }, /assigned polar scope/],
    ["mismatched speed", r => { r.result.polars[0].speed = 91; }, /assigned polar scope/],
    ["mismatched Reynolds", r => { r.result.polars[0].reynolds += 1; }, /history contains work/],
    ["unknown Reynolds", r => { r.result.polars[0].reynolds = null; }, /history contains work/],
    ["nonempty Mach", r => { r.result.polars[0].mach = 0.2; }, /history contains work/],
    ["promotion evidence", r => { r.result.polars[0].rans_precalc_promotion = {
      trigger_aoa_deg: 0, failure_disposition: "hard_solver", attempted_aoas: [0], intentionally_omitted_aoas: [],
    }; }, /history contains work/],
    ...(["points", "attempts"] as const).map(field => [
      `stored ${field}`, (r: Row) => { r.result.polars[0][field] = [{ aoa_deg: 0, cl: null, cd: null, cm: null,
        converged: false, unsteady: true, solver_active_seconds: 0, engine: r.result.engine }]; }, /history contains work/,
    ] as [string, (report: Row) => void, RegExp]),
    ["missing measured accounting", r => { delete r.status.solver_budget_progress; }, /history contains work/],
    ["empty measured accounting", r => { r.status.solver_budget_progress.cases = []; }, /history contains work/],
    ["different accounted angle", r => { r.status.solver_budget_progress.cases[0].aoa_deg = 1; }, /owned physical case/],
    ["paid solver work", r => { r.status.solver_budget_progress.cases[0].solver_active_seconds = 1; }, /history contains work/],
    ["running solver", r => { r.status.solver_budget_progress.cases[0].solver_running = true; }, /history contains work/],
    ["completed case", r => { r.status.completed_cases = 1; }, /history contains work/],
    ["completed result", r => { r.result.state = "completed"; }, /history contains work/],
    ["missing runtime provenance", r => { delete r.result.engine; }, /runtime provenance/],
  ];
  it.each(shellRefusals)("refuses an authenticated empty polar shell with %s in preview and apply", async (_name, mutate, reason) => {
    const f = await archivedFixture(0, true);
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    const report = structuredClone(f.report);
    mutate(report);
    await f.save(report);
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow(reason);
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen,
      { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow(reason);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each(["inline shell", "additional signed report"] as const)(
    "keeps the empty-shell exception confined to one archived original (%s)", async fault => {
    const f = await archivedFixture(0, true);
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    if (fault === "inline shell") await f.save(f.report, false);
    else await f.save({ ...f.report, sequence: 2 });
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow(/history contains work/);
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen,
      { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow(/history contains work/);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each([
    ["active promise", sql`UPDATE sync_sweep_promises SET status='active'`, /settled cross-host/],
    ["billed attempt", sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${id.failed}::uuid`, /latest stopped zero-work/],
    ["accepted source", sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${id.raw}::uuid`, /scientific identity/],
    ["missing terminal stop", sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${id.failedJob}::uuid`, /terminal stop/],
    ["ambiguous native owner", sql`UPDATE sim_jobs SET request_payload=request_payload||'{"remoteProgressiveExecution":{}}'::jsonb
      WHERE id=${id.sourceJob}::uuid`, /authority is ambiguous/],
  ] as Array<[string, SQL, RegExp]>)("retains downstream %s rejection for the archived empty shell", async (_name, mutation, reason) => {
    const f = await archivedFixture(0, true);
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    await f.db.execute(mutation);
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow(reason);
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen,
      { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow(reason);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it("refuses cold preparation in a caller transaction before any storage access", async () => {
    const f = await archivedFixture(), before = await coldRecoverySnapshot();
    await expect(f.db.transaction(tx => rearmUnusedProgressiveCheckpoint(tx as unknown as DB, chosen)))
      .rejects.toThrow(/outside.*caller transaction|caller transaction.*archive/i);
    expect(f.read).not.toHaveBeenCalled();
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it("requires the installed authenticated reader for both preview and apply, even when the compact header says zero work", async () => {
    const f = await archivedFixture();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    installProgressiveReportArchiveReader(null);
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow(/reader.*installed/);
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen, { apply: true, manifest, checkpoint: f.checkpoint }))
      .rejects.toThrow(/reader.*installed/);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each(["missing object", "truncated gzip", "changed member bytes", "compact header", "wrong execution"] as const)(
    "refuses an unavailable or unauthenticated cold original (%s)", async fault => {
    const f = await archivedFixture();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    installProgressiveReportArchiveReader({ read: async (identity, readerDb) => {
      readContexts.push({ depth: transactionDepth.getStore() ?? 0, callerTransaction: is(readerDb, PgTransaction) });
      if (fault === "missing object") throw new Error("Isolated archived original is unavailable");
      if (fault === "changed member bytes") return f.archived.text + " ";
      if (fault === "compact header") {
        const [header] = await f.db.execute<Row>(sql`SELECT report::text AS body FROM progressive_remote_reports`);
        return header.body as string;
      }
      return readProgressiveReportArchiveText(Readable.from([fault === "truncated gzip"
        ? f.archived.bytes.subarray(0, f.archived.bytes.length - 1) : f.archived.bytes]),
      fault === "wrong execution" ? { ...identity, executionId: randomUUID() } : identity);
    } });
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen, { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow();
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each(["solverId", "promiseId", "assignmentSignature"] as const)("refuses a correctly hashed cold report with a different %s", async field => {
    const f = await archivedFixture();
    await f.save({ ...f.report, [field]: field === "assignmentSignature" ? "f".repeat(64) : randomUUID() });
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow();
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each(["active seconds", "running solver", "completed case", "missing sequence"] as const)(
    "keeps the complete signed history guard after compaction (%s)", async fault => {
    const f = await archivedFixture();
    const earlier = { ...f.report, result: null, stopProof: null, status: { ...f.report.status, state: "running",
      completed_cases: fault === "completed case" ? 1 : 0,
      solver_budget_progress: { ...f.report.status.solver_budget_progress, cases: [{ ...f.report.status.solver_budget_progress.cases[0],
        solver_active_seconds: fault === "active seconds" ? 1 : 0, solver_running: fault === "running solver" }] } } };
    await f.save(earlier);
    await f.save({ ...f.report, sequence: fault === "missing sequence" ? 3 : 2 });
    const [header] = await f.db.execute<Row>(sql`SELECT report FROM progressive_remote_reports WHERE sequence=1`);
    expect(header.report.status.solver_budget_progress).toBeUndefined();
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow(/history contains work|missing sequences/);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it.each(["full original bytes", "report count"] as const)("keeps the existing finite %s limit before object I/O", async bound => {
    const f = await archivedFixture();
    if (bound === "full original bytes") {
      // The short warm representation cannot substitute for the original's
      // declared size when deciding whether it is safe to authenticate.
      await f.db.execute(sql`UPDATE progressive_report_archive_members SET report_byte_size=1048577`);
    } else {
      for (let sequence = 1; sequence < 65; sequence++) await f.save({ ...f.report, sequence,
        status: { ...f.report.status, state: "running" }, result: null, stopProof: null }, false);
      await f.save({ ...f.report, sequence: 65 });
    }
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen)).rejects.toThrow();
    expect(f.read).not.toHaveBeenCalled();
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it("times out a slow original transport that ignores cancellation without changing the allocation", async () => {
    const f = await archivedFixture();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    const read = vi.fn((_identity: ProgressiveReportArchiveIdentity, readerDb: DB) => {
      readContexts.push({ depth: transactionDepth.getStore() ?? 0, callerTransaction: is(readerDb, PgTransaction) });
      return new Promise<string>(() => {});
    });
    installProgressiveReportArchiveReader({ read }, { timeoutMs: 25 });
    const before = await coldRecoverySnapshot();
    await expect(rearmUnusedProgressiveCheckpoint(f.db, chosen, { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow();
    expect(read).toHaveBeenCalledOnce();
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  type ColdFixture = Awaited<ReturnType<typeof archivedFixture>>;
  const coldDrifts: Array<[string, (f: ColdFixture) => Promise<unknown>]> = [
    ["report representation", f => f.db.execute(sql`UPDATE progressive_remote_reports
      SET report=jsonb_set(report,'{status,total_cases}','2'::jsonb) WHERE sim_job_id=${id.failedJob}::uuid`)],
    ["archive pointer", f => f.db.execute(sql`UPDATE progressive_remote_reports SET archive_bundle_id=${randomUUID()}::uuid`)],
    ["archive timestamp", f => f.db.execute(sql`UPDATE progressive_remote_reports SET archived_at=archived_at+interval '1 second'`)],
    ["archive generation", f => f.db.execute(sql`UPDATE progressive_report_archive_bundles SET generation='9'`)],
    ["member digest", f => f.db.execute(sql`UPDATE progressive_report_archive_members SET report_sha256=${"f".repeat(64)}`)],
    ["result representation pointer", f => f.db.execute(sql`UPDATE progressive_remote_reports SET result_payload_hash=${"f".repeat(64)}`)],
    ["source archive pointer", f => f.db.execute(sql`UPDATE result_attempts SET evidence_archive_id=${randomUUID()}::uuid WHERE id=${id.raw}::uuid`)],
    ["source event pointer", f => f.db.execute(sql`UPDATE result_attempts SET evidence_storage_event_id=${randomUUID()}::uuid WHERE id=${id.raw}::uuid`)],
    ["source scalar representation", f => f.db.execute(sql`UPDATE result_attempts SET evidence_payload=evidence_payload||'{"changed":true}'::jsonb
      WHERE id=${id.raw}::uuid`)],
    ["settled owner", f => f.db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${id.promise}::uuid`)],
    ["later signed zero-work report", f => f.save({ ...f.report, sequence: 2 }, false)],
  ];
  it.each(coldDrifts)("rechecks %s in the current transaction after authenticating the original", async (_name, mutate) => {
    const f = await archivedFixture();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    const priorReads = f.read.mock.calls.length;
    let injected = false, before: Awaited<ReturnType<typeof coldRecoverySnapshot>> | undefined;
    const drifting = isolatedCatalogDb(client.db, async () => {
      if (injected || f.read.mock.calls.length <= priorReads) return;
      injected = true;
      await mutate(f);
      before = await coldRecoverySnapshot();
    });
    await expect(rearmUnusedProgressiveCheckpoint(drifting, chosen,
      { apply: true, manifest, checkpoint: f.checkpoint })).rejects.toThrow();
    expect(injected, "Drift must occur after cold preparation and immediately before the write transaction").toBe(true);
    expect(await coldRecoverySnapshot()).toEqual(before);
  });

  it("serializes two cold applies into one rearm and one exact replay with no extra claim or budget", async () => {
    const f = await archivedFixture();
    const { manifest } = await rearmUnusedProgressiveCheckpoint(f.db, chosen);
    const settled = await Promise.allSettled([1, 2].map(() => rearmUnusedProgressiveCheckpoint(f.db, chosen,
      { apply: true, manifest, checkpoint: f.checkpoint })));
    expect(settled.every(r => r.status === "fulfilled")).toBe(true);
    const results = settled.map(r => { if (r.status === "rejected") throw r.reason; return r.value; });
    expect(results.map(r => r.outcome).sort()).toEqual(["already_rearmed", "rearmed"]);
    expect(await f.db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_attempts`)).toEqual([{ count: 3 }]);
    expect(await f.db.execute(sql`SELECT count(*)::int AS count,min(extension_seconds)::int AS seconds
      FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 1, seconds: 43200 }]);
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

describe("reviewed precise same-owner source-reader recovery", () => {
  type Row = Record<string, any>;
  const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value));
  const cohorts = [
    { name: "DAE11", firstSeconds: 711.2762767858803, remaining: 43198.11047645658,
      valid: false, classification: "rejected", disposition: "hard_solver", reason: "hard_solver" },
    { name: "E336", firstSeconds: 749.5361632686108, remaining: 43196.743547523394,
      valid: true, classification: "needs_urans", disposition: "none", reason: "needs_urans" },
  ] as const;
  // Isolated signed examples of the independently authenticated failed-source
  // shapes. Each two-angle example keeps the complete ultimate source, even
  // when the selected cell is not the first angle in the request.
  const failedSources = [
    { name: "GOE474 -5", alpha: -5, angles: [-5], firstSeconds: 1159.25, sourceSeconds: 42042.5 },
    { name: "GOE488 -5", alpha: -5, angles: [-5, -4], firstSeconds: 1030, sourceSeconds: 42172.75 },
    { name: "GOE488 -4 reversed source", alpha: -4, angles: [-4, -5], firstSeconds: 1030, sourceSeconds: 42172.75 },
  ] as const;
  type FailedSource = { name: string; alpha: number; angles: readonly number[]; firstSeconds: number; sourceSeconds: number };
  type FixtureOptions = { cohort?: (typeof cohorts)[number]; firstChange?: Row; sourceChange?: Row;
    grantChange?: number; compact?: boolean; unusedStart?: boolean; failedSource?: FailedSource;
    selectedAlpha?: number; originalAngles?: readonly number[] };

  async function compactAttempt(db: DB, raw: Row, signature: string, complete = false) {
    const archive = randomUUID(), event = randomUUID();
    const [original] = await db.execute<Row>(sql`SELECT evidence_payload::text AS body FROM result_attempts WHERE id=${raw.id}::uuid`);
    const { sha256, byteSize } = reportTextIdentity(original.body);
    const { projectionText, arrayFacts } = projectAttemptEvidenceForConsumers(original.body);
    const source: AttemptEvidenceCopySource = { attemptId: raw.id,resultId: raw.result_id,simJobId: raw.sim_job_id,payloadText: original.body };
    const plan = prepareAttemptEvidenceCopy(source);
    expect(arrayFacts.length).toBeGreaterThan(0);
    await insert("attempt_evidence_archives", { id: archive, result_attempt_id: raw.id, result_id: raw.result_id,
      sim_job_id: raw.sim_job_id, source_sha256: sha256, source_byte_size: byteSize, generation: "12345678901234567",
      ...(complete ? { source_instance: "isolated-unused-start",history_series: plan.historySeries,
        history_byte_size: plan.historySeries.reduce((sum,entry) => sum+entry.byteSize,0),
        envelope_sha256: "d".repeat(64),envelope_byte_size: byteSize+1024,stored_sha256: "e".repeat(64),stored_byte_size: byteSize,
        crc32c: "AAAAAA==",bucket: "isolated-attempt-evidence",verified_at: new Date().toISOString(),
        object_key: `attempt-evidence/v1/isolated-unused-start/${raw.id}/${sha256}.json.gz` } : {}) }, db);
    await insert("attempt_evidence_storage_events", { id: event, result_attempt_id: raw.id, archive_id: archive,
      action: "shorten", completed: true, verification: { dependencies: {
        verifier: `server-consumers/receipt-bearing-${raw.regime}-v1`, sourceSha256: sha256, applicationSha256: signature,
        ...(complete ? { progressiveScope: { scientific: { attemptToken: id.source,applicationSha256: signature } } } : {}) } } }, db);
    const [stored] = await db.execute<Row>(sql`UPDATE result_attempts SET evidence_payload=${projectionText}::jsonb,
      evidence_archive_id=${archive}::uuid,evidence_storage_event_id=${event}::uuid WHERE id=${raw.id}::uuid
      RETURNING evidence_payload::text AS body`);
    await insert("attempt_evidence_history_projections", { result_attempt_id: raw.id, archive_id: archive,
      projection: { sourceSha256: sha256, sourceByteSize: byteSize, compactSha256: reportTextIdentity(stored.body).sha256,
        removedPaths: arrayFacts.map(entry => entry.path),
        ...(complete ? { version: 1,attemptId: raw.id,archiveId: archive,
          sourceSemanticSha256: reportTextIdentity(canonicalReportJson(parseReportJson(original.body))).sha256,
          compactSemanticSha256: reportTextIdentity(canonicalReportJson(parseReportJson(stored.body))).sha256,
          removedLogicalBytes: plan.historySeries.reduce((sum,entry) => sum+entry.byteSize,0),values: {} } : {}) } }, db);
    return { source,archiveId: archive,sha256 };
  }

  async function sameOwnerFixture(db: DB, { cohort = cohorts[0], firstChange, sourceChange, grantChange = 0, compact,
    unusedStart, failedSource, selectedAlpha, originalAngles }: FixtureOptions = {}) {
    const put = (table: string, value: Row) => insert(table, value, db);
    const firstJob = randomUUID(), firstRaw = randomUUID(), firstRevision = randomUUID(), instance = randomUUID();
    const firstRecipe = { selection: { solver: "rhoSimpleFoam", reason: "compressible_rans" } };
    const firstRecipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe: firstRecipe });
    const sourceRecipe = { ...progressiveUnsteadyRecipe(firstRecipe, cohort.reason)!, uransFidelity: "full" };
    const sourceRecipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe: sourceRecipe });
    const firstSeconds = failedSource?.firstSeconds ?? (unusedStart ? 590.54 : cohort.firstSeconds);
    const totalSeconds = failedSource ? firstSeconds + failedSource.sourceSeconds : 86400 - (unusedStart ? 43197.79 : cohort.remaining);
    const remaining = failedSource ? 86400 - totalSeconds : unusedStart ? 43197.79 : cohort.remaining;
    const sourceSeconds = totalSeconds - firstSeconds;
    const alpha = selectedAlpha ?? failedSource?.alpha ?? (unusedStart ? -3 : -5);
    const sourceLimit = 43200 - firstSeconds + grantChange;
    const caseSlug = "c0p1_u166", transient = "transient_a0";
    const message = `continuation failed: continuation_source_permanent: continuation source is not restartable (saved transient ${caseSlug}/${transient} is missing required constant dictionaries transportProperties; not restartable); immutable evidence restore is unavailable`;
    const runtime = { ...OPENCFD_2606_ENGINE, build_id: "isolated-source-reader", application_source_sha256: "c".repeat(64) };
    const deployment: CanonicalCheckpointDeployment = { sourceRevision: "d".repeat(40), sourceIdentitySha256: "e".repeat(64),
      workerContainerId: "f".repeat(64), workerImageId: "sha256:" + "a".repeat(64), workerStartedAt: "2026-01-01T00:00:00Z", engine: runtime };
    const chord = 0.1, speed = 166;
    const setup = { solver: { flowSolverFamily: "rhoPimpleFoam", forceTransient: true },
      flowState: { speedMps: speed }, referenceGeometry: { referenceLengthM: chord }, engine: OPENCFD_2606_ENGINE };
    await db.execute(sql`UPDATE registered_remote_solvers SET instance_id=${instance} WHERE id=${id.solver}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET aoa_deg=${alpha},active_seconds=${totalSeconds},recipe=${JSON.stringify(firstRecipe)}::jsonb`);
    await db.execute(sql`UPDATE progressive_cfd_execution_recipes SET id=${sourceRecipeId},recipe=${JSON.stringify(sourceRecipe)}::jsonb`);
    await db.execute(sql`DELETE FROM progressive_remote_dispatches`);
    await db.execute(sql`DELETE FROM progressive_remote_reports`);
    await put("simulation_preset_revisions", { id: id.executionRevision, signature_hash: "isolated-source-setup", snapshot: setup });
    await put("progressive_cfd_execution_recipes", { id: firstRecipeId, source_revision_id: id.revision,
      execution_revision_id: firstRevision, recipe: firstRecipe });
    const points: Row[] = [
      { aoa_deg: alpha, case_slug: caseSlug, cl: -0.3, cd: 0.02, cm: -0.01, fidelity: "rans", unsteady: false,
        converged: cohort.valid, first_order_fallback: false, failure_disposition: cohort.disposition,
        steady_history: { iterations: [1, 2], cl: [-0.29, -0.3], cd: [0.021, 0.02], cm: [-0.01, -0.01],
          window: { start_iter: 1, end_iter: 2 }, mean_stable: cohort.valid, note: "isolated RANS history" },
        solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: 43200, exhausted: false },
        solver_active_seconds: firstSeconds, method_key: "openfoam.rans", engine: runtime, images: {}, video: {}, quality_warnings: [],
        ...firstChange },
      { aoa_deg: alpha, case_slug: caseSlug, cl: 0.1, cd: 0.02, cm: -0.01, fidelity: "urans_full", unsteady: true,
        converged: false, first_order_fallback: false, error: "URANS integration stopped by the wall-clock budget guard",
        failure_disposition: "hard_solver", solver_active_seconds: sourceSeconds, method_key: "openfoam.urans", engine: runtime,
        continuation_transient_subdir: transient, images: {}, video: {}, quality_warnings: [],
        solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: sourceLimit, exhausted: true },
        force_history: { t: [0, 0.1, 0.2], cl: [0.1, 0.11, 0.1], cd: [0.02, 0.02, 0.02], cm: [-0.01, -0.01, -0.01], samples: 3 },
        ...sourceChange },
    ];
    const jobs = [firstJob, id.sourceJob, id.failedJob], tokens = [id.older, id.source, id.failed];
    const envelopes: ReturnType<typeof sealProgressiveRemoteExecution>[] = [];
    const terminals: Row[] = [], deliveries: Row[] = [], objects = new Map<string, Buffer>();
    const deliveredIds: Array<{ remote_result_id: string; remote_result_attempt_id: string }> = [];
    const sourceOriginals = new Map<string, AttemptEvidenceCopySource>();
    const archiveReport = async (report: Row) => {
      const signature = analysisContentHash(report);
      await put("progressive_remote_reports", { sim_job_id: report.executionId, sequence: report.sequence,
        content_signature: signature, report });
      const [stored] = await db.execute<Row>(sql`SELECT report::text AS value FROM progressive_remote_reports
        WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
      const text = String(stored.value), proof = reportTextIdentity(text), bundle = randomUUID(), key = `isolated/${bundle}.jsonl.gz`;
      const metadata = { kind: "report", sourceKind: "remote", executionId: report.executionId, sequence: report.sequence,
        contentSignature: signature, reportSha256: proof.sha256, reportByteSize: proof.byteSize };
      const bytes = gzipSync(JSON.stringify(metadata).slice(0, -1) + ',"report":' + text + "}\n");
      objects.set(key, bytes);
      await db.execute(sql`INSERT INTO public.progressive_report_archive_bundles
        (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,member_count,first_sequence,last_sequence,verified_at)
        VALUES (${bundle}::uuid,'remote',${report.executionId}::uuid,'isolated-same-owner',${key},'12345678901234567',
          ${createHash("sha256").update(bytes).digest("hex")},${bytes.length},${crc32c(bytes)},1,${report.sequence},${report.sequence},clock_timestamp())`);
      await db.execute(sql`INSERT INTO public.progressive_report_archive_members
        (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
        VALUES (${bundle}::uuid,'remote',${report.executionId}::uuid,${report.sequence},'report',${signature},${proof.sha256},${proof.byteSize})`);
      await db.execute(sql`UPDATE progressive_remote_reports SET report=public.progressive_report_compact_header(report),
        archive_bundle_id=${bundle}::uuid,archived_at=clock_timestamp()
        WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
    };
    const replaceReport = async (report: Row) => {
      // Re-sign only the isolated inline row. Archive members are immutable
      // and have a unique execution/sequence key even across bundles.
      await db.execute(sql`UPDATE progressive_remote_reports SET report=${JSON.stringify(report)}::jsonb,
        content_signature=${analysisContentHash(report)},archive_bundle_id=NULL,archived_at=NULL
        WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
    };
    const replaceAssignment = async (index: number, mutate: (envelope: ReturnType<typeof sealProgressiveRemoteExecution>) => void) => {
      const changed = clone(envelopes[index]);
      mutate(changed);
      const envelope = sealProgressiveRemoteExecution(changed);
      envelopes[index] = envelope;
      await db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({ engineRequest: envelope.request, progressive: envelope.scope })}::jsonb
        WHERE id=${jobs[index]}::uuid`);
      await db.execute(sql`UPDATE progressive_remote_dispatches SET envelope=${JSON.stringify(envelope)}::jsonb,
        content_signature=${envelope.contentSignature} WHERE sim_job_id=${jobs[index]}::uuid`);
      for (const original of [terminals[index], deliveries[index]].filter(Boolean)) {
        const report = clone(original);
        report.assignmentSignature = envelope.contentSignature;
        await replaceReport(report);
      }
    };
    for (let index = 0; index < 3; index++) {
      const angles = index === 0 ? [...(originalAngles ?? (failedSource ? [-5, -4, -3, -2, -1, 0, 1, 2] : [alpha, 0, 5, 7, 9, 11, 13, 15]))]
        : index === 1 ? [...(failedSource?.angles ?? [alpha, 0, 5])] : [alpha];
      const completedCases = index === 0 ? 8 : index === 1 ? failedSource ? angles.length : 1 : 0;
      const seconds = index === 0 ? firstSeconds : index === 1 ? sourceSeconds : 0;
      const limit = index === 0 ? 43200 : index === 1 ? sourceLimit : remaining;
      const req = request(jobs[index], limit, index === 2);
      req.speeds = [speed];
      req.chord_lengths = [chord];
      req.aoa = { angles };
      req.solver = { ...req.solver, flow_solver_family: index === 0 ? "rhoSimpleFoam" : "rhoPimpleFoam", force_transient: index !== 0 };
      req.resources = { ...req.resources, case_solver_allocations: angles.map(aoa_deg => ({ chord, speed, aoa_deg, limit_seconds: limit })) };
      if (index === 0) delete req.solver.urans_fidelity;
      if (index === 2) req.continue_from = { engine_job_id: id.sourceJob, case_slug: caseSlug };
      const units = angles.map(ownedAlpha => ({ unitId: ownedAlpha === alpha ? id.unit :
        failedSource && index > 0 ? envelopes[0].scope.units.find(u => u.alpha === ownedAlpha)?.unitId ?? randomUUID() : randomUUID(),
        alpha: ownedAlpha, token: ownedAlpha === alpha ? tokens[index] : randomUUID(), activeBudgetSeconds: limit }));
      const owned = { ...scope(jobs[index], tokens[index], limit, index === 2),
        recipeId: index === 0 ? firstRecipeId : sourceRecipeId, units, tokens: units.map(u => u.token) };
      if (index === 2) owned.continuation!.engineCaseSlug = caseSlug;
      const promiseId = randomUUID();
      await put("sync_sweep_promises", { id: promiseId, registered_solver_id: id.solver, status: "cancelled" });
      const envelope = sealProgressiveRemoteExecution({ solverId: id.solver, promiseId, request: req, scope: owned });
      envelopes.push(envelope);
      const state = ["completed", failedSource ? "failed" : "cancelled", unusedStart ? "cancelled" : "failed"][index],
        proof = { ...stop(jobs[index]), fence: index === 1 && !failedSource || unusedStart && index === 2 ? "cancel_marker" : "terminal_result",
          ...(unusedStart && index === 2 ? { ownership_basis: "never_started_cancellation_fence" } : {}) };
      const job = { id: jobs[index], engine_job_id: jobs[index], campaign_id: id.campaign,
        parent_job_id: index ? jobs[index - 1] : null, airfoil_id: id.airfoil,
        simulation_preset_revision_id: index === 0 ? firstRevision : id.executionRevision,
        status: index === 0 ? "done" : state, engine_state: state, ingestedAt: "2026-01-07T00:00:00Z",
        total_cases: angles.length, completed_cases: completedCases, error: index === 2 ? message : null,
        request_payload: { engineRequest: req, progressive: owned } };
      if (index === 0) await put("sim_jobs", job);
      else await db.execute(sql`UPDATE sim_jobs SET parent_job_id=${job.parent_job_id}::uuid,status=${job.status},engine_state=${state},
        completed_cases=${job.completed_cases},total_cases=${angles.length},error=${job.error},request_payload=${JSON.stringify(job.request_payload)}::jsonb WHERE id=${job.id}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_attempts SET sim_job_id=${jobs[index]}::uuid,active_seconds=${seconds},
        outcome=${unusedStart && index === 2 ? "cancelled" : "failed"},execution_recipe_id=${owned.recipeId} WHERE token=${tokens[index]}::uuid`);
      if (index === 0) await put("progressive_cfd_execution_stops", { sim_job_id: jobs[index], engine_job_id: jobs[index],
        epoch_id: id.epoch, proof, proof_signature: analysisContentHash(proof) });
      else await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(proof)}::jsonb,
        proof_signature=${analysisContentHash(proof)} WHERE sim_job_id=${jobs[index]}::uuid`);
      await put("progressive_remote_dispatches", { sim_job_id: jobs[index], solver_id: id.solver, promise_id: promiseId,
        envelope, content_signature: envelope.contentSignature });
      const completed = index === 0 ? angles.map(aoa_deg => aoa_deg === alpha ? points[0] :
        { ...points[0], aoa_deg, cl: 0.2, cd: 0.02, converged: true, failure_disposition: "none", error: null })
        : index === 1 ? failedSource ? angles.map(aoa_deg => ({ ...points[1], aoa_deg })) : [points[1]] : [];
      const polar = { chord, speed, reynolds: 1000000, mach: 0.2, points: completed, attempts: completed };
      const terminal: Row = { version: 1, solverId: id.solver, promiseId, executionId: jobs[index], assignmentSignature: envelope.contentSignature,
        sequence: index === 2 ? 1 : 7, status: { job_id: jobs[index], state, total_cases: angles.length,
          completed_cases: completedCases, engine: runtime, ...(index === 2 ? { message, continuation_failure_kind: "permanent",
            solver_budget_progress: { version: 1, job_id: jobs[index], observed_at: "2026-01-07T00:00:00Z",
              cases: [{ chord, speed, aoa_deg: alpha, solver_active_seconds: 0, limit_seconds: remaining, solver_running: false }] } } : {}) },
        result: { job_id: jobs[index], state, engine: runtime, mesh_recovery_version: 3, polars: [polar] }, stopProof: proof };
      if (unusedStart && index === 2) {
        terminal.status = { job_id: jobs[index],state: "cancelled",total_cases: 0,completed_cases: 0 };
        terminal.result = null;
      }
      terminals.push(terminal);
      if (index < 2) {
        const projected = projectSignedProgressivePoint(points[index] as any, polar, envelope, runtime, 3);
        const signature = analysisContentHash(projected.evidencePayload), rawId = index === 0 ? firstRaw : id.raw;
        const raw = { id: rawId, result_id: rawId, sim_job_id: jobs[index], engine_job_id: jobs[index], airfoil_id: id.airfoil,
          simulation_preset_revision_id: job.simulation_preset_revision_id, engine_case_slug: caseSlug, aoa_deg: alpha,
          status: projected.status, valid_for_polar: index === 0 && cohort.valid, regime: projected.regime,
          error: projected.error, evidence_payload: projected.evidencePayload };
        if (index === 0) {
          await put("result_attempts", raw);
          await put("result_classifications", { id: randomUUID(), result_attempt_id: firstRaw, state: cohort.classification });
          await put("progressive_cfd_evidence", { attempt_token: id.older, result_attempt_id: rawId,
            evidence_signature: signature, solver_active_seconds: seconds, budget_guard_exhausted: false });
        } else {
          await db.execute(sql`UPDATE result_attempts SET result_id=${rawId}::uuid,engine_case_slug=${caseSlug},aoa_deg=${alpha},
            error=${raw.error},evidence_payload=${JSON.stringify(projected.evidencePayload)}::jsonb WHERE id=${rawId}::uuid`);
          await db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${signature},solver_active_seconds=${seconds},
            budget_guard_exhausted=true WHERE attempt_token=${id.source}::uuid`);
          await db.execute(sql`UPDATE progressive_cfd_budget_extensions SET source_evidence_signature=${signature},source_engine_case_slug=${caseSlug}`);
          const firstSignature = analysisContentHash(projectSignedProgressivePoint(points[0] as any,
            terminals[0].result.polars[0], envelopes[0], runtime, 3).evidencePayload);
          const plan = randomUUID();
          await put("progressive_cfd_recovery_plans", { id: plan, unit_id: id.unit, ordinal: 1, reason: cohort.reason, scope: "targeted",
            parent_job_id: firstJob, parent_attempt_token: id.older, diagnostic_attempt_id: firstRaw,
            diagnostic_signature: firstSignature, recipe: sourceRecipe });
          await put("progressive_cfd_recovery_claims", { attempt_token: id.source, recovery_plan_id: plan });
        }
        if (compact || unusedStart && index === 1) {
          const cold = await compactAttempt(db, raw, signature, unusedStart && index === 1);
          if (unusedStart && index === 1) sourceOriginals.set(raw.id,cold.source);
        }
        const delivery = { ...clone(terminal), sequence: 3, status: { ...clone(terminal.status), state: "running", completed_cases: 1 },
          result: { ...clone(terminal.result), state: "running",
            polars: [{ ...polar, points: [points[index]], attempts: [points[index]] }] }, stopProof: null };
        deliveries.push(delivery);
        await archiveReport(delivery);
        const pointSignature = analysisContentHash({ kind: "progressive-reported-point-v1", executionId: jobs[index],
          chord, speed, reynolds: 1000000, mach: 0.2, point: points[index] });
        deliveredIds.push({ remote_result_id: randomUUID(), remote_result_attempt_id: randomUUID() });
        await put("progressive_remote_evidence_receipts", { sim_job_id: jobs[index], sequence: 3,
          point_content_signature: pointSignature, result_attempt_id: rawId, ...deliveredIds[index] });
      }
      await archiveReport(terminal);
    }
    const upload = randomUUID(), artifact = randomUUID(), archive = randomUUID(), blob = randomUUID();
    const cloud = { bucket: "isolated-ordinary", object_key: "solver-evidence/v1/sha256/aa/" + "a".repeat(64) + ".tar.zst",
      generation: "1793123873666597", crc32c: "AAAAAA==" };
    await put("solver_evidence_artifacts", { id: artifact, result_attempt_id: id.raw, result_id: id.raw, sim_job_id: id.sourceJob,
      engine_job_id: id.sourceJob, engine_case_slug: caseSlug, kind: "engine_bundle", mime_type: "application/zstd", sha256: "a".repeat(64), byte_size: 123,
      metadata: { evidenceBase: "a0/evidence", manifestSha256: "b".repeat(64), manifestByteSize: 456 } });
    await put("solver_evidence_blobs", { id: blob, ...cloud, backend: "gcs", compression: "zstd", mime_type: "application/zstd",
      sha256: "a".repeat(64), byte_size: 123, uncompressed_tar_sha256: "c".repeat(64), uncompressed_tar_byte_size: 789, verifiedAt: "2026-01-07T00:00:00Z" });
    await put("solver_evidence_archives", { id: archive, result_attempt_id: id.raw, result_id: id.raw,
      source_artifact_id: artifact, blob_id: blob, state: "current" });
    await put("sync_brokered_evidence_uploads", { id: upload, ...cloud, solver_id: id.solver, source_instance_id: instance,
      promise_id: envelopes[1].promiseId, engine_job_id: id.sourceJob, engine_case_slug: caseSlug, ...deliveredIds[1],
      canonical_result_id: id.raw, canonical_result_attempt_id: id.raw, canonical_artifact_id: artifact,
      state: "bound", stored_sha256: "a".repeat(64), stored_byte_size: 123, tar_sha256: "c".repeat(64), tar_byte_size: 789,
      manifest_sha256: "b".repeat(64), manifest_byte_size: 456, bundled_file_count: 3,
      verified_at: "2026-01-07T00:00:00Z", bound_at: "2026-01-07T00:00:00Z" });
    const selection: UnusedCheckpointSelection = { ...chosen, recoveryKind: PRECISE_SAME_OWNER_CHECKPOINT_REARM,
      expectedDeployment: deployment, expectedOrdinaryMemberSetSha256: "9".repeat(64) };
    const [allocation] = await db.execute<Row>(sql`SELECT source_evidence_signature FROM progressive_cfd_budget_extensions`);
    const checkpoint = { ...confirmation, sourceSolverId: id.solver, readerBuildId: runtime.build_id, engineCaseSlug: caseSlug,
      transientSubdir: transient, sourceEvidenceSignature: allocation.source_evidence_signature, checkedAt: new Date().toISOString() };
    const released: string[] = [];
    const verifier = vi.fn(async (q: LegacyCheckpointLiveRequest) => ({
      proof: { version: 1, kind: "ordinary-archive-local-usability", state: "already-present", nonce: q.nonce,
        checkedAt: new Date().toISOString(), deployment: q.expectedDeployment, archive: q.ordinaryArchive,
        source: { solverId: id.solver, jobId: id.sourceJob, resultAttemptId: q.ordinaryArchive.sourceResultAttemptId,
          canonicalResultAttemptId: id.raw, sourceInstanceId: instance, setupRevisionId: randomUUID(), canonicalSetup: q.canonicalSetup,
          setupSnapshotSha256: analysisContentHash(setup), assignmentSignature: envelopes[1].contentSignature, caseSlug,
          evidenceBase: "a0/evidence", transientSubdir: transient,
          restoredArchivePath: `/data/airfoilfoam/jobs/${id.sourceJob}/cases/${caseSlug}/a0/evidence/engine_evidence.tar.zst`,
          manifestPostPath: `/data/airfoilfoam/jobs/${id.sourceJob}/cases/${caseSlug}/${transient}` },
        verification: { ...q.ordinaryArchive, checkpointReader: "stage_continuation_case", stagedTransientSubdir: "transient",
          ranCfd: false, missingMemberCount: 0, authenticatedMemberCount: q.ordinaryArchive.bundledFileCount + 1,
          sourceRequestSha256: analysisContentHash(envelopes[1].request), sourceRequestFileSha256: "7".repeat(64), transientStart: 0, resumeFrom: 0.2 },
        owner: { jobs: { device: 1, inode: 10 }, job: { device: 1, inode: 11 }, lock: { device: 1, inode: 12 } } },
      assertActive() {}, release: async (outcome: string) => { released.push(outcome); },
    }));
    const read = vi.fn(async (identity: Parameters<typeof readProgressiveReportArchiveText>[1]) =>
      readProgressiveReportArchiveText(Readable.from([objects.get(identity.objectKey)!]), identity));
    installProgressiveReportArchiveReader({ read });
    const startSelection: UnusedStartExtensionSelection = { campaignId: id.campaign,generationId: id.generation,
      planRevisionId: id.plan,epochId: id.epoch,unitId: id.unit,alpha,sourceSolverId: id.solver,sourceJobId: id.sourceJob,
      sourceAttemptToken: id.source,sourceResultAttemptId: id.raw,sourceEvidenceSignature: allocation.source_evidence_signature,
      failedAttemptToken: id.failed,failedJobId: id.failedJob,expectedExtensionSeconds: 43200,
      expectedDeployment: deployment,expectedOrdinaryMemberSetSha256: "9".repeat(64),operator: checkpoint.operator,
      reason: "Retry the exact original-owner extension cancelled before start authorization" };
    const archiveRead = vi.fn(async (identity: AttemptEvidenceArchiveIdentity, signal?: AbortSignal) => {
      signal?.throwIfAborted();
      expect(identity).toMatchObject({ attemptId: id.raw,simJobId: id.sourceJob,generation: "12345678901234567" });
      const original = sourceOriginals.get(identity.attemptId);
      if (!original) throw new Error("Missing exact archived source attempt");
      return { ...original };
    });
    return { selection, checkpoint, verifier, released, read, objects, terminals, deliveries, points, firstRaw, firstJob,
      totalSeconds, remaining, archiveReport, replaceReport, replaceAssignment, envelopes,startSelection,archiveReader: { read: archiveRead },archiveRead,sourceOriginals };
  }

  type Fixture = Awaited<ReturnType<typeof sameOwnerFixture>>;
  async function withSameOwner(action: (db: DB, f: Fixture) => Promise<void>, options?: FixtureOptions) {
    const rollback = new Error("rollback isolated precise same-owner fixture");
    try {
      await client.db.transaction(async raw => {
        const db = raw as unknown as DB;
        if (options?.unusedStart) {
          // Install the actual append-only receipt only inside this rollback
          // boundary. beforeEach must never truncate sealed public history.
          await db.execute(sql`ALTER TABLE progressive_cfd_attempts ADD PRIMARY KEY (token)`);
          const migration = readFileSync(new URL("../migrations/0250_unused_start_extension_receipts.sql", import.meta.url), "utf8");
          for (const statement of migration.split("--> statement-breakpoint")) {
            await db.execute(sql.raw(statement
              .replaceAll("public.", `"${schema}".`)
              .replaceAll("search_path = pg_catalog, public", `search_path = pg_catalog, "${schema}"`)));
          }
        }
        const f = await sameOwnerFixture(db, options);
        try { await action(db, f); }
        finally { installProgressiveReportArchiveReader(null); }
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  }

  it.each(cohorts.flatMap(cohort => [false, true].map(compact => ({ cohort, compact, name: cohort.name }))))(
    "reuses only the reviewed $name allowance with archived delivery/final reports (compact=$compact)", async ({ cohort, compact }) => {
    await withSameOwner(async (db, f) => {
      expect(f.points[0]).not.toHaveProperty("error");
      expect(f.points[1].solver_active_seconds - f.points[1].solver_budget.limit_seconds)
        .toBeCloseTo(cohort.name === "DAE11" ? 1.89 : 3.26, 2);
      expect(await db.execute(sql`SELECT a.status,a.valid_for_polar,c.state,p.reason FROM result_attempts a
        JOIN result_classifications c ON c.result_attempt_id=a.id JOIN progressive_cfd_recovery_plans p
          ON p.diagnostic_attempt_id=a.id WHERE a.id=${f.firstRaw}::uuid`))
        .toEqual([{ status: "done", valid_for_polar: cohort.valid, state: cohort.classification, reason: cohort.reason }]);
      const before = await snapshotIn(db);
      const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
      expect(preview).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false, remainingActiveSeconds: f.remaining });
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.read).toHaveBeenCalledTimes(5);
      const apply = () => rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
        checkpoint: f.checkpoint, verifyLegacyCheckpoint: f.verifier });
      expect((await apply()).outcome).toBe("rearmed");
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.released).toEqual(["committed"]);
      expect((await apply()).outcome).toBe("already_rearmed");
      expect(await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds,state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ attempts: 3, active_seconds: f.totalSeconds, active_budget_seconds: 43200, state: "pending" }]);
      expect(await db.execute(sql`SELECT state,claim_attempt_token,claimed_at,consumed_at FROM progressive_cfd_budget_extensions`))
        .toEqual([{ state: "pending", claim_attempt_token: null, claimed_at: null, consumed_at: null }]);
      await db.execute(sql`UPDATE sim_campaigns SET status='active'`);
      const fast = randomUUID();
      await insert("progressive_work", { id: fast, generation_id: id.generation, target_id: target, stage: 2, state: "complete" }, db);
      await insert("progressive_cfd_units", { id: randomUUID(), work_id: fast, state: "complete", purpose: "initial", aoa_deg: 0 }, db);
      const input = { owner: "isolated-precise-source-reader", leaseSeconds: 120, solverBudgetVersion: 2, localTimeStepVersion: 1 };
      expect(await claimProgressiveCfdUnit(db, input)).toBeNull();
      expect(await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.otherSolver })).toBeNull();
      expect(await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.solver,
        allowCheckpointContinuations: false })).toBeNull();
      const lease = await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.solver,
        allowCheckpointContinuations: true });
      expect(lease).toMatchObject({ id: id.unit, remainingActiveSeconds: f.remaining,
        budgetExtension: { sourceResultAttemptId: id.raw, engineJobId: id.sourceJob, engineCaseSlug: "c0p1_u166", extensionSeconds: 43200 } });
      expect(lease!.token).not.toBe(id.failed);
      expect((await progressiveContinuationExecutionRecipe(db, lease!)).continuationRequest).toEqual(f.envelopes[1].request);
      await expect(apply()).rejects.toThrow();
    }, { cohort, compact });
  });

  it("refuses the old failed-raw shape even with matching signed reports, receipt and plan", async () => {
    await withSameOwner(async (db, f) => {
      expect(await db.execute(sql`SELECT status FROM result_attempts WHERE id=${f.firstRaw}::uuid`)).toEqual([{ status: "failed" }]);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow(/completed RANS/);
    }, { firstChange: { error: "RANS solver failed", cl: null, cd: null, cm: null } });
  });

  it.each(failedSources.flatMap(failedSource => [false, true].map(compact => ({ failedSource, compact, name: failedSource.name }))))(
    "reuses the signed failed-source $name allocation and normally reclaims it (compact=$compact)", async ({ failedSource, compact }) => {
    await withSameOwner(async (db, f) => {
      expect(f.envelopes[0].request.aoa.angles).toEqual([-5, -4, -3, -2, -1, 0, 1, 2]);
      expect(f.envelopes[1].request.aoa.angles).toEqual([...failedSource.angles]);
      expect(f.terminals.map(r => [r.status.total_cases, r.status.completed_cases]))
        .toEqual([[8, 8], [failedSource.angles.length, failedSource.angles.length], [1, 0]]);
      expect(f.terminals.map(r => r.stopProof.fence)).toEqual(["terminal_result", "terminal_result", "terminal_result"]);
      expect(f.points[1].solver_active_seconds).toBe(failedSource.sourceSeconds);
      expect(f.totalSeconds).toBeGreaterThan(43200);
      expect(f.points[1].solver_active_seconds).toBeGreaterThan(f.points[1].solver_budget.limit_seconds);
      expect(await db.execute(sql`SELECT a.status,a.valid_for_polar,c.state,p.reason FROM result_attempts a
        JOIN result_classifications c ON c.result_attempt_id=a.id JOIN progressive_cfd_recovery_plans p
          ON p.diagnostic_attempt_id=a.id WHERE a.id=${f.firstRaw}::uuid`))
        .toEqual([{ status: "done", valid_for_polar: false, state: "rejected", reason: "hard_solver" }]);
      const before = await snapshotIn(db);
      const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
      expect(preview).toMatchObject({ outcome: "eligible", checkpointUsabilityVerified: false, remainingActiveSeconds: f.remaining });
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.verifier).not.toHaveBeenCalled();
      const apply = () => rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
        checkpoint: f.checkpoint, verifyLegacyCheckpoint: f.verifier });
      expect((await apply()).outcome).toBe("rearmed");
      expect((await apply()).outcome).toBe("already_rearmed");
      expect(await snapshotIn(db)).toEqual(before);
      expect(await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds,state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ attempts: 3, active_seconds: f.totalSeconds, active_budget_seconds: 43200, state: "pending" }]);
      expect(await db.execute(sql`SELECT extension_seconds,state,claim_attempt_token,claimed_at,consumed_at FROM progressive_cfd_budget_extensions`))
        .toEqual([{ extension_seconds: 43200, state: "pending", claim_attempt_token: null, claimed_at: null, consumed_at: null }]);
      await db.execute(sql`UPDATE sim_campaigns SET status='active'`);
      const fast = randomUUID();
      await insert("progressive_work", { id: fast, generation_id: id.generation, target_id: target, stage: 2, state: "complete" }, db);
      await insert("progressive_cfd_units", { id: randomUUID(), work_id: fast, state: "complete", purpose: "initial", aoa_deg: 0 }, db);
      const input = { owner: "isolated-failed-source-reader", leaseSeconds: 120, solverBudgetVersion: 2, localTimeStepVersion: 1 };
      expect(await claimProgressiveCfdUnit(db, input)).toBeNull();
      expect(await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.otherSolver })).toBeNull();
      expect(await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.solver, allowCheckpointContinuations: false })).toBeNull();
      const lease = await claimProgressiveCfdUnit(db, { ...input, remoteSolverId: id.solver, allowCheckpointContinuations: true });
      expect(lease).toMatchObject({ id: id.unit, alpha: failedSource.alpha, remainingActiveSeconds: f.remaining,
        budgetExtension: { sourceResultAttemptId: id.raw, engineJobId: id.sourceJob, extensionSeconds: 43200 } });
      expect(lease!.token).not.toBe(id.failed);
      expect((await progressiveContinuationExecutionRecipe(db, lease!)).continuationRequest).toEqual(f.envelopes[1].request);
      await expect(apply()).rejects.toThrow();
    }, { failedSource, compact });
  });

  it.each([
    { name: "a failed singleton -4 source", failedSource: { ...failedSources[2], angles: [-4] } },
    { name: "an additional failed-source angle", failedSource: { ...failedSources[1], angles: [-5, -3] } },
    { name: "a third failed-source angle", failedSource: { ...failedSources[1], angles: [-5, -4, -3] } },
    { name: "a different original eight-angle request", failedSource: failedSources[1], originalAngles: [-5, -4, -3, -2, -1, 0, 1, 3] },
    { name: "-4 in the old cancelled-source path", selectedAlpha: -4 },
    { name: "a provisional RANS diagnosis on a failed source", failedSource: failedSources[0], cohort: cohorts[1] },
    { name: "missing signed RANS diagnostics", failedSource: failedSources[0], firstChange: { steady_history: null } },
    { name: "empty signed RANS diagnostics", failedSource: failedSources[0], firstChange: { steady_history: { iterations: [], cl: [], cd: [], cm: [] } } },
    { name: "mismatched signed RANS diagnostic channels", failedSource: failedSources[0], firstChange: {
      steady_history: { iterations: [1, 2], cl: [-0.3], cd: [0.02, 0.02], cm: [-0.01, -0.01] } } },
    { name: "missing signed URANS history", failedSource: failedSources[0], sourceChange: { force_history: null } },
    { name: "unordered signed URANS history", failedSource: failedSources[0], sourceChange: {
      force_history: { t: [0.2, 0.1], cl: [0.1, 0.1], cd: [0.02, 0.02], cm: [-0.01, -0.01] } } },
    { name: "an initial RANS guard marked exhausted", failedSource: failedSources[0], firstChange: {
      solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: 43200, exhausted: true } } },
    { name: "a source guard not exhausted in the signed point", failedSource: failedSources[0], sourceChange: {
      solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: 42040.75, exhausted: false } } },
    { name: "a failed-source grant that ignores RANS spend", failedSource: failedSources[0], grantChange: 1 },
  ])("refuses $name with otherwise signed source and delivery records", async options => {
    await withSameOwner(async (db, f) => {
      const before = await snapshotIn(db);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow();
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.verifier).not.toHaveBeenCalled();
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
    }, options);
  });

  it("retains genuine signed sibling attempt history while rearming only the selected failed-source cell", async () => {
    await withSameOwner(async (db, f) => {
      const report = clone(f.terminals[1]), polar = report.result.polars[0];
      polar.attempts.push({ ...clone(polar.attempts.find((p: Row) => p.aoa_deg === -4)), cl: 0.09 });
      await f.replaceReport(report);
      const before = await snapshotIn(db);
      const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
      expect(preview).toMatchObject({ outcome: "eligible", remainingActiveSeconds: f.remaining, checkpointUsabilityVerified: false });
      expect((await rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
        checkpoint: f.checkpoint, verifyLegacyCheckpoint: f.verifier })).outcome).toBe("rearmed");
      expect(await snapshotIn(db)).toEqual(before);
      expect(await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds,state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ attempts: 3, active_seconds: f.totalSeconds, active_budget_seconds: 43200, state: "pending" }]);
    }, { failedSource: failedSources[1], compact: true });
  });

  it.each([...cohorts])("rejects mixed $name diagnoses even when the changed point is fully signed", async cohort => {
    await withSameOwner(async (db, f) => {
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow(/classification and recovery plan/);
    }, { cohort, firstChange: { failure_disposition: cohort.valid ? "hard_solver" : "none" } });
  });

  it("refuses a signed overrun against a grant that did not subtract the actual RANS spend", async () => {
    await withSameOwner(async (db, f) => {
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow(/remaining original precise allowance/);
    }, { grantChange: 1 });
  });

  it.each(["rans", "urans"])("refuses changed compact %s metadata despite intact original receipts", async regime => {
    await withSameOwner(async (db, f) => {
      await db.execute(sql`UPDATE result_attempts SET evidence_payload=evidence_payload || '{"solver_active_seconds":1}'::jsonb
        WHERE regime=${regime}`);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow(/stored point metadata/);
    }, { compact: true });
  });

  const refusals: Array<[string, (db: DB, f: Fixture) => Promise<unknown>]> = [
    ["FAST scope", db => db.execute(sql`UPDATE progressive_work SET stage=2`)],
    ["another angle", db => db.execute(sql`UPDATE progressive_cfd_units SET aoa_deg=0`)],
    ["changed plan", db => db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}::uuid`)],
    ["later claim", db => db.execute(sql`UPDATE progressive_cfd_units SET attempts=4`)],
    ["billed child work", db => db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${id.failed}::uuid`)],
    ["active promise", db => db.execute(sql`UPDATE sync_sweep_promises SET status='active'`)],
    ["revoked owner", db => db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`)],
    ["missing RANS classification", db => db.execute(sql`DELETE FROM result_classifications`)],
    ["accepted RANS", db => db.execute(sql`UPDATE result_classifications SET state='accepted'`)],
    ["accepted result", (db, f) => insert("result_classifications", { id: randomUUID(), result_id: f.firstRaw, state: "accepted" }, db)],
    ["mixed RANS classification", db => db.execute(sql`UPDATE result_classifications SET state='needs_urans'`)],
    ["mixed RANS validity", (db, f) => db.execute(sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${f.firstRaw}::uuid`)],
    ["changed RANS plan reason", db => db.execute(sql`UPDATE progressive_cfd_recovery_plans SET reason='needs_urans'`)],
    ["changed diagnostic signature", db => db.execute(sql`UPDATE progressive_cfd_recovery_plans SET diagnostic_signature=${"0".repeat(64)}`)],
    ["changed RANS point receipt", (db, f) => db.execute(sql`UPDATE progressive_remote_evidence_receipts
      SET point_content_signature=${"0".repeat(64)} WHERE result_attempt_id=${f.firstRaw}::uuid`)],
    ["child evidence", db => insert("result_attempts", { id: randomUUID(), sim_job_id: id.failedJob }, db)],
    ["child artifacts", db => insert("solver_evidence_artifacts", { id: randomUUID(), sim_job_id: id.failedJob }, db)],
    ["accepted source", db => db.execute(sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${id.raw}::uuid`)],
    ["missing source receipt", db => db.execute(sql`DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id=${id.raw}::uuid`)],
    ["changed point signature", db => db.execute(sql`UPDATE progressive_remote_evidence_receipts SET point_content_signature=${"0".repeat(64)} WHERE result_attempt_id=${id.raw}::uuid`)],
    ["changed worker identity", db => db.execute(sql`UPDATE sync_brokered_evidence_uploads SET remote_result_attempt_id=${randomUUID()}::uuid`)],
    ["missing ordinary custody", db => db.execute(sql`DELETE FROM solver_evidence_archives`)],
    ["missing child stop", db => db.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${id.failedJob}::uuid`)],
    ["missing deployed source pin", async (_db, f) => { f.selection.expectedDeployment = undefined; }],
    ["missing reviewed member set", async (_db, f) => { f.selection.expectedOrdinaryMemberSetSha256 = undefined; }],
    ["zero total cases", async (_db, f) => {
      const report = clone(f.terminals[2]); report.status.total_cases = 0;
      await f.replaceReport(report);
    }],
    ["null child result", async (_db, f) => {
      const report = clone(f.terminals[2]); report.result = null;
      await f.replaceReport(report);
    }],
    ["zero child polars", async (_db, f) => {
      const report = clone(f.terminals[2]); report.result.polars = [];
      await f.replaceReport(report);
    }],
    ["child point", async (_db, f) => {
      const report = clone(f.terminals[2]); report.result.polars[0].points = [clone(f.points[0])];
      await f.replaceReport(report);
    }],
    ["another child report", async (_db, f) => {
      await f.archiveReport({ ...clone(f.terminals[2]), sequence: 2 });
    }],
    ["child running progress", async (_db, f) => {
      const report = clone(f.terminals[2]); report.status.solver_budget_progress.cases[0].solver_running = true;
      await f.replaceReport(report);
    }],
    ["different missing dictionary", async (db, f) => {
      const report = clone(f.terminals[2]); report.status.message = report.status.message.replace("transportProperties", "thermophysicalProperties");
      await db.execute(sql`UPDATE sim_jobs SET error=${report.status.message} WHERE id=${id.failedJob}::uuid`);
      await f.replaceReport(report);
    }],
    ["changed terminal source point", async (_db, f) => {
      const report = clone(f.terminals[1]);
      report.result.polars[0].points[0].cl = report.result.polars[0].attempts[0].cl = 0.9;
      await f.replaceReport(report);
    }],
    ["changed original delivery point", async (_db, f) => {
      const report = clone(f.deliveries[1]);
      report.result.polars[0].points[0].cl = report.result.polars[0].attempts[0].cl = 0.9;
      await f.replaceReport(report);
    }],
    ["competing source point and attempt", async (_db, f) => {
      const report = clone(f.terminals[1]); report.result.polars[0].attempts[0].cl = 0.9;
      await f.replaceReport(report);
    }],
    ["corrupt original archive", async (_db, f) => {
      for (const [key, bytes] of f.objects) f.objects.set(key, bytes.subarray(0, bytes.length - 1));
    }],
    ["source terminal-result fence", async (db, f) => {
      const report = clone(f.terminals[1]); report.stopProof.fence = "terminal_result";
      await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(report.stopProof)}::jsonb,
        proof_signature=${analysisContentHash(report.stopProof)} WHERE sim_job_id=${id.sourceJob}::uuid`);
      await f.replaceReport(report);
    }],
    ["child cancellation fence", async (db, f) => {
      const report = clone(f.terminals[2]); report.stopProof.fence = "cancel_marker";
      await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(report.stopProof)}::jsonb,
        proof_signature=${analysisContentHash(report.stopProof)} WHERE sim_job_id=${id.failedJob}::uuid`);
      await f.replaceReport(report);
    }],
  ];
  it.each(refusals)("refuses %s without reopening or changing evidence", async (_name, mutate) => {
    await withSameOwner(async (db, f) => {
      await mutate(db, f);
      const before = await snapshotIn(db);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow();
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.verifier).not.toHaveBeenCalled();
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`)).toEqual([{ state: "gap" }]);
    });
  });

  const failedSourceRefusals: typeof refusals = [
    // The earlier cancelled-source fence test is retained above. A terminal
    // result is required for this separate failed-source shape instead.
    ...refusals.filter(([name]) => name !== "source terminal-result fence"),
    ["failed source with a signed cancellation fence", async (db, f) => {
      const report = clone(f.terminals[1]); report.stopProof.fence = "cancel_marker";
      await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(report.stopProof)}::jsonb,
        proof_signature=${analysisContentHash(report.stopProof)} WHERE sim_job_id=${id.sourceJob}::uuid`);
      await f.replaceReport(report);
    }],
    ["cancelled job with failed engine and signed source", db => db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id.sourceJob}::uuid`)],
    ["failed job with cancelled source engine", db => db.execute(sql`UPDATE sim_jobs SET engine_state='cancelled' WHERE id=${id.sourceJob}::uuid`)],
    ["signed cancelled source status", async (_db, f) => {
      const report = clone(f.terminals[1]); report.status.state = "cancelled";
      await f.replaceReport(report);
    }],
    ["signed cancelled source result", async (_db, f) => {
      const report = clone(f.terminals[1]); report.result.state = "cancelled";
      await f.replaceReport(report);
    }],
    ["stored source total inconsistent with the complete request", db => db.execute(sql`UPDATE sim_jobs SET total_cases=1 WHERE id=${id.sourceJob}::uuid`)],
    ["signed incomplete source counter with matching stored counter", async (db, f) => {
      const report = clone(f.terminals[1]); report.status.completed_cases = 1;
      await db.execute(sql`UPDATE sim_jobs SET completed_cases=1 WHERE id=${id.sourceJob}::uuid`);
      await f.replaceReport(report);
    }],
    ["signed missing sibling hidden behind a complete counter", async (_db, f) => {
      const report = clone(f.terminals[1]), polar = report.result.polars[0];
      polar.points = polar.points.filter((p: Row) => p.aoa_deg === -5);
      polar.attempts = polar.attempts.filter((p: Row) => p.aoa_deg === -5);
      await f.replaceReport(report);
    }],
    ["signed sibling with an unowned angle", async (_db, f) => {
      const report = clone(f.terminals[1]), polar = report.result.polars[0];
      for (const point of [...polar.points, ...polar.attempts]) if (point.aoa_deg === -4) point.aoa_deg = -3;
      await f.replaceReport(report);
    }],
    ["signed sibling with negative measured runtime", async (_db, f) => {
      const report = clone(f.terminals[1]); report.result.polars[0].attempts.find((p: Row) => p.aoa_deg === -4).solver_active_seconds = -1;
      await f.replaceReport(report);
    }],
    ["signed sibling with a different physical-case budget", async (_db, f) => {
      const report = clone(f.terminals[1]); report.result.polars[0].attempts.find((p: Row) => p.aoa_deg === -4).solver_budget.limit_seconds += 1;
      await f.replaceReport(report);
    }],
    ["signed sibling with a different runtime engine", async (_db, f) => {
      const report = clone(f.terminals[1]); report.result.polars[0].attempts.find((p: Row) => p.aoa_deg === -4).engine.version = "different";
      await f.replaceReport(report);
    }],
    ["signed source sibling with changed original unit ownership", async (_db, f) => {
      await f.replaceAssignment(1, envelope => { envelope.scope.units.find(u => u.alpha === -4)!.unitId = randomUUID(); });
    }],
    ["selected source receipt with changed measured billing", db => db.execute(sql`UPDATE progressive_cfd_evidence
      SET solver_active_seconds=solver_active_seconds+1 WHERE attempt_token=${id.source}::uuid`)],
    ["signed child with measured work", async (_db, f) => {
      const report = clone(f.terminals[2]); report.status.solver_budget_progress.cases[0].solver_active_seconds = 0.1;
      await f.replaceReport(report);
    }],
    ["signed child without progress", async (_db, f) => {
      const report = clone(f.terminals[2]); delete report.status.solver_budget_progress;
      await f.replaceReport(report);
    }],
    ["signed child progress with a different angle", async (_db, f) => {
      const report = clone(f.terminals[2]); report.status.solver_budget_progress.cases[0].aoa_deg = -4;
      await f.replaceReport(report);
    }],
    ["signed child progress with a different remaining allowance", async (_db, f) => {
      const report = clone(f.terminals[2]); report.status.solver_budget_progress.cases[0].limit_seconds += 1;
      await f.replaceReport(report);
    }],
  ];
  it.each(failedSourceRefusals)("failed source refuses %s without changing evidence, billing or allocation", async (_name, mutate) => {
    await withSameOwner(async (db, f) => {
      await mutate(db, f);
      const before = await snapshotIn(db), allocation = await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      const units = await db.execute(sql`SELECT * FROM progressive_cfd_units ORDER BY id`);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection)).rejects.toThrow();
      expect(await snapshotIn(db)).toEqual(before);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`)).toEqual(allocation);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_units ORDER BY id`)).toEqual(units);
      expect(f.verifier).not.toHaveBeenCalled();
    }, { failedSource: failedSources[1], compact: true });
  });

  it("keeps both old recovery modes closed to this cancelled-source/empty-polar shape", async () => {
    await withSameOwner(async (db, f) => {
      const { recoveryKind: _kind, expectedDeployment: _deployment, expectedOrdinaryMemberSetSha256: _members, ...original } = f.selection;
      await expect(rearmUnusedProgressiveCheckpoint(db, original)).rejects.toThrow();
      await expect(rearmUnusedProgressiveCheckpoint(db, { ...f.selection, recoveryKind: LEGACY_CHECKPOINT_REARM })).rejects.toThrow();
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
    });
  });

  it("keeps the existing cross-host recovery modes closed to the failed-source shape", async () => {
    await withSameOwner(async (db, f) => {
      const { recoveryKind: _kind, expectedDeployment: _deployment, expectedOrdinaryMemberSetSha256: _members, ...original } = f.selection;
      const before = await snapshotIn(db);
      await expect(rearmUnusedProgressiveCheckpoint(db, original)).rejects.toThrow();
      await expect(rearmUnusedProgressiveCheckpoint(db, { ...f.selection, recoveryKind: LEGACY_CHECKPOINT_REARM })).rejects.toThrow();
      expect(await snapshotIn(db)).toEqual(before);
      expect(f.verifier).not.toHaveBeenCalled();
    }, { failedSource: failedSources[1], compact: true });
  });

  it.each(["missing live proof", "replayed proof", "different deployment", "unrestored source", "lost lease",
    "delivery drift", "new terminal", "changed sibling", "changed RANS classification", "new charge"])(
    "failed source refuses %s during apply without changing its original allocation", async fault => {
    await withSameOwner(async (db, f) => {
      const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
      const before = await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      const realVerifier = f.verifier.getMockImplementation()!;
      f.verifier.mockImplementationOnce(async q => {
        const lease = await realVerifier(q);
        if (fault === "replayed proof") lease.proof.nonce = randomUUID();
        if (fault === "different deployment") lease.proof.deployment = { ...q.expectedDeployment, sourceIdentitySha256: "0".repeat(64) };
        if (fault === "unrestored source") lease.proof.state = "verified-only";
        if (fault === "lost lease") lease.assertActive = () => { throw new Error("lost native proof lease"); };
        if (fault === "delivery drift") await db.execute(sql`UPDATE progressive_remote_evidence_receipts
          SET remote_result_attempt_id=${randomUUID()}::uuid WHERE result_attempt_id=${id.raw}::uuid`);
        if (fault === "new terminal") await f.archiveReport({ ...clone(f.terminals[1]), sequence: 8 });
        if (fault === "changed sibling") {
          const report = clone(f.terminals[1]), polar = report.result.polars[0];
          // Both versions of the unselected -5 point still agree with each
          // other. The changed canonical header must invalidate cached reads.
          for (const point of [...polar.points, ...polar.attempts]) if (point.aoa_deg === -5) point.cl = 0.9;
          await f.replaceReport(report);
        }
        if (fault === "changed RANS classification") await db.execute(sql`UPDATE result_classifications
          SET state='needs_urans' WHERE result_attempt_id=${f.firstRaw}::uuid`);
        if (fault === "new charge") await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1 WHERE id=${id.unit}::uuid`);
        return lease;
      });
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
        checkpoint: f.checkpoint, ...(fault === "missing live proof" ? {} : { verifyLegacyCheckpoint: f.verifier }) })).rejects.toThrow();
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`)).toEqual(before);
      expect(await db.execute(sql`SELECT state,attempts,active_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ state: "gap", attempts: 3, active_seconds: f.totalSeconds + (fault === "new charge" ? 1 : 0) }]);
      expect(f.released).toEqual(fault === "missing live proof" ? [] : ["refused"]);
    }, { failedSource: failedSources[2], compact: true });
  });

  it.each(["missing live proof", "replayed proof", "different deployment", "unrestored source", "lost lease",
    "delivery drift", "new terminal", "accepted provisional RANS", "altered compact RANS"])(
    "refuses %s between preview and apply", async fault => {
      await withSameOwner(async (db, f) => {
        const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
        const realVerifier = f.verifier.getMockImplementation()!;
        f.verifier.mockImplementationOnce(async q => {
          const lease = await realVerifier(q);
          if (fault === "replayed proof") lease.proof.nonce = randomUUID();
          if (fault === "different deployment") lease.proof.deployment = { ...q.expectedDeployment, sourceIdentitySha256: "0".repeat(64) };
          if (fault === "unrestored source") lease.proof.state = "verified-only";
          if (fault === "lost lease") lease.assertActive = () => { throw new Error("lost native proof lease"); };
          if (fault === "delivery drift") await db.execute(sql`UPDATE progressive_remote_evidence_receipts
            SET remote_result_attempt_id=${randomUUID()}::uuid WHERE result_attempt_id=${id.raw}::uuid`);
          if (fault === "new terminal") await f.archiveReport({ ...clone(f.terminals[1]), sequence: 8 });
          if (fault === "accepted provisional RANS") await db.execute(sql`UPDATE result_classifications
            SET state='accepted' WHERE result_attempt_id=${f.firstRaw}::uuid`);
          if (fault === "altered compact RANS") await db.execute(sql`UPDATE result_attempts
            SET evidence_payload=evidence_payload - 'failure_disposition' WHERE id=${f.firstRaw}::uuid`);
          return lease;
        });
        await expect(rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
          checkpoint: f.checkpoint, ...(fault === "missing live proof" ? {} : { verifyLegacyCheckpoint: f.verifier }) })).rejects.toThrow();
        expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{ state: "exhausted" }]);
        expect(await db.execute(sql`SELECT state,attempts,active_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
          .toEqual([{ state: "gap", attempts: 3, active_seconds: f.totalSeconds }]);
        expect(f.released).toEqual(fault === "missing live proof" ? [] : ["refused"]);
      }, { cohort: cohorts[1], compact: true });
    });

  it("rolls back the original allocation and unit together when reopening work fails", async () => {
    await withSameOwner(async (db, f) => {
      const preview = await rearmUnusedProgressiveCheckpoint(db, f.selection);
      await db.execute(sql`CREATE FUNCTION refuse_precise_source_rearm() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'precise source rollback proof'; END $$`);
      await db.execute(sql`CREATE TRIGGER refuse_precise_source_rearm BEFORE UPDATE ON progressive_work
        FOR EACH ROW EXECUTE FUNCTION refuse_precise_source_rearm()`);
      await expect(rearmUnusedProgressiveCheckpoint(db, f.selection, { apply: true, manifest: preview.manifest,
        checkpoint: f.checkpoint, verifyLegacyCheckpoint: f.verifier })).rejects.toThrow(/precise source rollback proof/);
      expect(await db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
        .toEqual([{ state: "exhausted", claim_attempt_token: id.failed }]);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`)).toEqual([{ state: "gap" }]);
      expect(f.released).toEqual(["refused"]);
    });
  });

  async function startEvidenceSnapshot(db: DB) {
    // Include the complete submitted requests: operational recovery must not
    // hide any request mutation from the evidence-conservation assertion.
    return snapshotIn(db);
  }

  it.each([...cohorts])("rearms only the never-started FX049915-shaped extension and really reclaims it ($reason)", async cohort => {
    await withSameOwner(async (db,f) => {
      const selected = f.startSelection, before = await startEvidenceSnapshot(db);
      const requestBefore = await db.execute(sql`SELECT request_payload::text AS request FROM sim_jobs WHERE id=${id.failedJob}::uuid`);
      await expect(rearmUnusedProgressiveCheckpoint(db,f.selection)).rejects.toThrow();
      const allocationBefore = await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      const unitBefore = await db.execute(sql`SELECT * FROM progressive_cfd_units WHERE id=${id.unit}::uuid`);
      const workBefore = await db.execute(sql`SELECT * FROM progressive_work WHERE id=${id.work}::uuid`);
      const preview = await recoverUnusedProgressiveStartExtension(db,selected,{ archiveReader: f.archiveReader });
      expect(preview).toMatchObject({ outcome: "eligible",remainingActiveSeconds: f.remaining,checkpointUsabilityVerified: false });
      expect(f.points[0].solver_active_seconds).toBe(590.54);
      expect(f.points[1].solver_active_seconds).toBeCloseTo(42611.67,6);
      expect(f.points[1].solver_budget.exhausted).toBe(true);
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`)).toEqual(allocationBefore);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_units WHERE id=${id.unit}::uuid`)).toEqual(unitBefore);
      expect(await db.execute(sql`SELECT * FROM progressive_work WHERE id=${id.work}::uuid`)).toEqual(workBefore);
      expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_unused_start_extension_receipts`)).toEqual([{ count: 0 }]);
      expect(f.verifier).not.toHaveBeenCalled();
      expect(f.archiveRead).toHaveBeenCalledTimes(1);
      expect(f.read).toHaveBeenCalledTimes(5);
      const apply = () => recoverUnusedProgressiveStartExtension(db,selected,{ apply: true,manifest: preview.manifest,
        checkpoint: f.checkpoint,archiveReader: f.archiveReader,verifyCheckpoint: f.verifier });
      const applied = await apply();
      if (applied.outcome !== "rearmed") throw new Error("Expected the unused-start fixture to rearm its original allocation");
      expect(applied).toMatchObject({ outcome: "rearmed",remainingActiveSeconds: f.remaining,
        receipt: { kind: "progressive-unused-start-extension-v1",manifest: preview.manifest,checkpoint: f.checkpoint,
          prior: { extension: { state: "exhausted",claim_attempt_token: id.failed },unit: { state: "gap" } } } });
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT unit_id,failed_attempt_token,failed_job_id,receipt FROM progressive_unused_start_extension_receipts`))
        .toEqual([{ unit_id: id.unit,failed_attempt_token: id.failed,failed_job_id: id.failedJob,receipt: applied.receipt }]);
      expect(await db.execute(sql`SELECT request_payload::text AS request FROM sim_jobs WHERE id=${id.failedJob}::uuid`)).toEqual(requestBefore);
      expect(await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds,state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ attempts: 3,active_seconds: f.totalSeconds,active_budget_seconds: 43200,state: "pending" }]);
      expect(await db.execute(sql`SELECT state,claim_attempt_token,claimed_at,consumed_at FROM progressive_cfd_budget_extensions`))
        .toEqual([{ state: "pending",claim_attempt_token: null,claimed_at: null,consumed_at: null }]);
      expect((await apply()).outcome).toBe("already_rearmed");
      expect(f.verifier).toHaveBeenCalledTimes(1);
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_unused_start_extension_receipts`)).toEqual([{ count: 1 }]);
      expect(f.released).toEqual(["committed"]);

      await db.execute(sql`UPDATE sim_campaigns SET status='active'`);
      const fast = randomUUID();
      await insert("progressive_work",{ id: fast,generation_id: id.generation,target_id: target,stage: 2,state: "complete" },db);
      await insert("progressive_cfd_units",{ id: randomUUID(),work_id: fast,state: "complete",purpose: "initial",aoa_deg: 0 },db);
      const input = { owner: "isolated-unused-start-extension",leaseSeconds: 120,solverBudgetVersion: 2,localTimeStepVersion: 1 };
      expect(await claimProgressiveCfdUnit(db,input)).toBeNull();
      expect(await claimProgressiveCfdUnit(db,{ ...input,remoteSolverId: id.otherSolver })).toBeNull();
      expect(await claimProgressiveCfdUnit(db,{ ...input,remoteSolverId: id.solver,allowCheckpointContinuations: false })).toBeNull();
      const claimed = await claimProgressiveCfdUnit(db,{ ...input,remoteSolverId: id.solver,allowCheckpointContinuations: true });
      expect(claimed).toMatchObject({ id: id.unit,remainingActiveSeconds: f.remaining,
        budgetExtension: { id: id.unit,sourceResultAttemptId: id.raw,engineJobId: id.sourceJob,extensionSeconds: 43200 } });
      expect(claimed!.token).not.toBe(id.failed);
      expect((await progressiveContinuationExecutionRecipe(db,claimed!)).continuationRequest).toEqual(f.envelopes[1].request);
      await expect(apply()).rejects.toThrow();
      expect(await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{ attempts: 4,active_seconds: f.totalSeconds,active_budget_seconds: 43200 }]);
      expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_budget_extensions`)).toEqual([{ count: 1 }]);
      expect(await db.execute(sql`SELECT receipt FROM progressive_unused_start_extension_receipts WHERE unit_id=${id.unit}::uuid`))
        .toEqual([{ receipt: applied.receipt }]);
      expect(await db.execute(sql`SELECT request_payload::text AS request FROM sim_jobs WHERE id=${id.failedJob}::uuid`)).toEqual(requestBefore);
    },{ unusedStart: true,cohort });
  });

  const unusedStartRefusals: Array<[string,(db: DB,f: Fixture) => Promise<unknown>]> = [
    ["no receipted guard (the unguarded subfamily stays closed)",db => db.execute(sql`UPDATE progressive_cfd_evidence SET budget_guard_exhausted=false WHERE attempt_token=${id.source}::uuid`)],
    ["another solver owner",db => db.execute(sql`UPDATE progressive_remote_dispatches SET solver_id=${id.otherSolver}::uuid WHERE sim_job_id=${id.failedJob}::uuid`)],
    ["revoked original owner",db => db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${id.solver}::uuid`)],
    ["start authorization",db => db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload || '{"remoteStartAuthorization":{"kind":"authorized"}}'::jsonb WHERE id=${id.failedJob}::uuid`)],
    ["submission intent",db => insert("progressive_worker_submission_intents",{ sim_job_id: id.failedJob,token: randomUUID(),
      assignment_signature: "a".repeat(64),authorization: {kind:"authorized"} },db)],
    ["zero runtime observation",db => insert("progressive_cfd_runtime_progress",{ attempt_token: id.failed,engine_job_id: id.failedJob,active_seconds: 0 },db)],
    ["positive runtime charge",db => db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${id.failed}::uuid`)],
    ["a separate runtime charge receipt",db => insert("progressive_cancelled_runtime_charges",{ id:randomUUID(),unit_id:id.unit,attempt_token:id.failed },db)],
    ["new accumulated charge",db => db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1 WHERE id=${id.unit}::uuid`)],
    ["no positive residual",db => db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=86400 WHERE id=${id.unit}::uuid`)],
    ["later unsubmitted claim",db => insert("progressive_cfd_attempts",{ token: randomUUID(),unit_id: id.unit,
      outcome: "failed",active_seconds: 0,started_at: "2026-01-08T00:00:00Z",finished_at: "2026-01-09T00:00:00Z" },db)],
    ["claim ceiling",db => db.execute(sql`UPDATE progressive_cfd_units SET attempts=5 WHERE id=${id.unit}::uuid`)],
    ["accepted original diagnosis",(db,f) => db.execute(sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${f.firstRaw}::uuid`)],
    ["child evidence",db => insert("result_attempts",{ id: randomUUID(),sim_job_id: id.failedJob,engine_job_id: id.failedJob },db)],
    ["material recovery conflict",db => db.execute(sql`UPDATE progressive_cfd_recovery_plans SET reason='material_domain' WHERE unit_id=${id.unit}::uuid`)],
    ["newer plan",db => insert("progressive_cfd_recovery_plans",{ id: randomUUID(),unit_id: id.unit,ordinal: 2,reason: "needs_urans" },db)],
    ["missing ordinary archive",db => db.execute(sql`DELETE FROM solver_evidence_archives WHERE result_attempt_id=${id.raw}::uuid`)],
    ["missing source archive",db => db.execute(sql`UPDATE result_attempts SET evidence_archive_id=NULL,evidence_storage_event_id=NULL WHERE id=${id.raw}::uuid`)],
    ["tampered compact source",db => db.execute(sql`UPDATE result_attempts SET evidence_payload=evidence_payload || '{"solver_active_seconds":0}'::jsonb WHERE id=${id.raw}::uuid`)],
    ["another signed child report",async (_db,f) => f.archiveReport({ ...clone(f.terminals[2]),sequence: 2 })],
    ["a terminal namespace instead of a never-started fence",async (db,f) => {
      const report = clone(f.terminals[2]); report.stopProof.ownership_basis="recorded_execution_namespace";
      await f.replaceReport(report);
      return db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(report.stopProof)}::jsonb,
        proof_signature=${analysisContentHash(report.stopProof)} WHERE sim_job_id=${id.failedJob}::uuid`);
    }],
  ];
  it.each(unusedStartRefusals)("unused-start extension refuses %s without changing evidence or allocation",async (_name,mutate) => {
    await withSameOwner(async (db,f) => {
      await mutate(db,f);
      const before = await startEvidenceSnapshot(db), allocation = await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,{ archiveReader: f.archiveReader })).rejects.toThrow();
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`)).toEqual(allocation);
      expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_unused_start_extension_receipts`)).toEqual([{ count: 0 }]);
      expect(f.verifier).not.toHaveBeenCalled();
    },{ unusedStart: true });
  });

  it("unused-start extension requires dry-run pins and fresh authenticated physical readiness",async () => {
    await withSameOwner(async (db,f) => {
      const selected=f.startSelection, archiveReader=f.archiveReader;
      await expect(recoverUnusedProgressiveStartExtension(db,selected,{ apply:true,archiveReader })).rejects.toThrow(/reviewed preview/);
      const preview=await recoverUnusedProgressiveStartExtension(db,selected,{archiveReader});
      const base={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader};
      const before=await startEvidenceSnapshot(db);
      await expect(recoverUnusedProgressiveStartExtension(db,selected,base)).rejects.toThrow(/authenticated live checkpoint/);
      await expect(recoverUnusedProgressiveStartExtension(db,selected,{...base,verifyCheckpoint:f.verifier,
        checkpoint:{...f.checkpoint,checkedAt:new Date(Date.now()-16*60*1000).toISOString()}})).rejects.toThrow(/fresh separate/);
      const real=f.verifier.getMockImplementation()!;
      for (const fault of ["nonce","deployment","archive","reader","lease"] as const) {
        f.verifier.mockImplementationOnce(async q => {
          const lease=await real(q);
          if(fault==="nonce") lease.proof.nonce=randomUUID();
          if(fault==="deployment") lease.proof.deployment={...q.expectedDeployment,sourceIdentitySha256:"0".repeat(64)};
          if(fault==="archive") lease.proof.verification.authenticatedMemberCount--;
          if(fault==="reader") lease.proof.verification.checkpointReader="archive-exists-only";
          if(fault==="lease") lease.assertActive=()=>{throw new Error("native checkpoint lock lost");};
          return lease;
        });
        await expect(recoverUnusedProgressiveStartExtension(db,selected,{...base,verifyCheckpoint:f.verifier})).rejects.toThrow();
        expect(await startEvidenceSnapshot(db)).toEqual(before);
        expect(await db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
          .toEqual([{state:"exhausted",claim_attempt_token:id.failed}]);
      }
      expect(f.released).toEqual(Array(5).fill("refused"));
    },{unusedStart:true});
  });

  it.each(["manifest","rehashed manifest","selection","source bytes","report bytes","new charge during read",
    "new work during live proof","ordinary custody during live proof","receipt append rollback"])(
    "unused-start extension refuses %s at the real preparation/application boundary",async fault => {
      await withSameOwner(async (db,f) => {
        const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
        const before=await startEvidenceSnapshot(db);
        const manifest=clone(preview.manifest), selected=clone(f.startSelection);
        if(fault==="manifest") manifest.stateSignature="0".repeat(64);
        if(fault==="rehashed manifest") {
          manifest.stateSignature="0".repeat(64);
          const {signature: _signature,...unsigned}=manifest;
          manifest.signature=analysisContentHash(unsigned);
        }
        if(fault==="selection") selected.alpha=0;
        if(fault==="source bytes") f.archiveRead.mockImplementationOnce(async () => ({...f.sourceOriginals.get(id.raw)!,payloadText:'{"fidelity":"urans_full"}'}));
        if(fault==="report bytes") {
          const key=[...f.objects.keys()][0]; f.objects.set(key,gzipSync("corrupt archive"));
        }
        if(fault==="new charge during read") {
          const read=f.archiveRead.getMockImplementation()!;
          f.archiveRead.mockImplementationOnce(async (identity,signal) => {
            const bytes=await read(identity,signal);
            await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1 WHERE id=${id.unit}::uuid`);
            return bytes;
          });
        }
        if(fault==="new work during live proof" || fault==="ordinary custody during live proof") {
          const real=f.verifier.getMockImplementation()!;
          f.verifier.mockImplementationOnce(async q => {
            const lease=await real(q);
            if(fault==="new work during live proof")
              await insert("progressive_cfd_attempts",{token:randomUUID(),unit_id:id.unit,outcome:"failed",active_seconds:0,
                started_at:"2026-01-08T00:00:00Z",finished_at:"2026-01-09T00:00:00Z"},db);
            else await db.execute(sql`UPDATE sync_brokered_evidence_uploads SET generation='2' WHERE canonical_result_attempt_id=${id.raw}::uuid`);
            return lease;
          });
        }
        if(fault==="receipt append rollback") {
          await db.execute(sql`CREATE FUNCTION refuse_unused_start_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'unused start atomic rollback'; END $$`);
          await db.execute(sql`CREATE TRIGGER refuse_unused_start_work BEFORE UPDATE ON progressive_work
            FOR EACH ROW EXECUTE FUNCTION refuse_unused_start_work()`);
        }
        await expect(recoverUnusedProgressiveStartExtension(db,selected,{apply:true,manifest,checkpoint:f.checkpoint,
          archiveReader:f.archiveReader,verifyCheckpoint:f.verifier})).rejects.toThrow();
        expect(await db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions`))
          .toEqual([{state:"exhausted",claim_attempt_token:id.failed}]);
        expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_unused_start_extension_receipts`))
          .toEqual([{count:0}]);
        if(!["new charge during read","new work during live proof","ordinary custody during live proof"].includes(fault))
          expect(await startEvidenceSnapshot(db)).toEqual(before);
      },{unusedStart:true});
    });

  it("unused-start extension authenticates source, report and physical readiness before taking admission locks",async () => {
    await withSameOwner(async (db,f) => {
      const unlocked=async () => {
        const [row]=await db.execute(sql`SELECT NOT EXISTS(SELECT 1 FROM pg_locks
          WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted) AS value`);
        expect(row.value).toBe(true);
      };
      const archiveRead=f.archiveRead.getMockImplementation()!, reportRead=f.read.getMockImplementation()!, verifier=f.verifier.getMockImplementation()!;
      f.archiveRead.mockImplementation(async (identity,signal) => {await unlocked();return archiveRead(identity,signal);});
      f.read.mockImplementation(async identity => {await unlocked();return reportRead(identity);});
      f.verifier.mockImplementation(async request => {await unlocked();return verifier(request);});
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      expect((await recoverUnusedProgressiveStartExtension(db,f.startSelection,{apply:true,manifest:preview.manifest,
        checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier})).outcome).toBe("rearmed");
      expect(f.archiveRead).toHaveBeenCalledTimes(2);
      expect(f.verifier).toHaveBeenCalledTimes(1);
    },{unusedStart:true});
  });

  it("unused-start replay also refuses a charge arriving during authenticated source preparation",async () => {
    await withSameOwner(async (db,f) => {
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      const options={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier};
      await recoverUnusedProgressiveStartExtension(db,f.startSelection,options);
      const read=f.archiveRead.getMockImplementation()!;
      f.archiveRead.mockImplementationOnce(async (identity,signal) => {
        const original=await read(identity,signal);
        await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1 WHERE id=${id.unit}::uuid`);
        return original;
      });
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).rejects.toThrow();
      expect(f.verifier).toHaveBeenCalledTimes(1);
    },{unusedStart:true});
  });

  it("unused-start extension seals its receipt against update, delete, truncate and replacement",async () => {
    await withSameOwner(async (db,f) => {
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      const options={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier};
      const applied=await recoverUnusedProgressiveStartExtension(db,f.startSelection,options);
      const before=await db.execute(sql`SELECT to_jsonb(r) AS row FROM progressive_unused_start_extension_receipts r`);
      for (const statement of [
        sql`UPDATE progressive_unused_start_extension_receipts SET receipt=receipt WHERE unit_id=${id.unit}::uuid`,
        sql`UPDATE progressive_unused_start_extension_receipts SET receipt=jsonb_set(receipt,
          '{liveProofSha256}',to_jsonb(${'0'.repeat(64)}::text)) WHERE unit_id=${id.unit}::uuid`,
        sql`DELETE FROM progressive_unused_start_extension_receipts WHERE unit_id=${id.unit}::uuid`,
        sql`TRUNCATE progressive_unused_start_extension_receipts`,
      ]) {
        await expect(db.transaction(tx => tx.execute(statement))).rejects.toThrow(/receipts are immutable/);
        expect(await db.execute(sql`SELECT to_jsonb(r) AS row FROM progressive_unused_start_extension_receipts r`)).toEqual(before);
      }
      // Restoring the old mutable allocation cannot refresh the once-only key.
      await expect(db.transaction(async tx => {
        await tx.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='exhausted',claim_attempt_token=${id.failed}::uuid,
          claimed_at=clock_timestamp(),consumed_at=clock_timestamp() WHERE unit_id=${id.unit}::uuid`);
        await tx.execute(sql`INSERT INTO progressive_unused_start_extension_receipts
          (unit_id,failed_attempt_token,failed_job_id,receipt)
          SELECT unit_id,failed_attempt_token,failed_job_id,receipt FROM progressive_unused_start_extension_receipts`);
      })).rejects.toThrow(/duplicate key/);
      for (const statement of [
        sql`DELETE FROM progressive_cfd_budget_extensions WHERE unit_id=${id.unit}::uuid`,
        sql`DELETE FROM progressive_cfd_units WHERE id=${id.unit}::uuid`,
        sql`DELETE FROM progressive_cfd_attempts WHERE token=${id.failed}::uuid`,
        sql`DELETE FROM sim_jobs WHERE id=${id.failedJob}::uuid`,
      ]) await expect(db.transaction(tx => tx.execute(statement))).rejects.toThrow(/foreign key constraint/);
      expect(await db.execute(sql`SELECT to_jsonb(r) AS row FROM progressive_unused_start_extension_receipts r`)).toEqual(before);
      expect((await recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).outcome).toBe("already_rearmed");
      expect(f.verifier).toHaveBeenCalledTimes(1);
      expect(applied.outcome).toBe("rearmed");
    },{unusedStart:true});
  });

  it("unused-start replay requires identical reviewed pins and checkpoint confirmation",async () => {
    await withSameOwner(async (db,f) => {
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      const options={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier};
      await recoverUnusedProgressiveStartExtension(db,f.startSelection,options);
      const before=await startEvidenceSnapshot(db), receipt=await db.execute(sql`SELECT * FROM progressive_unused_start_extension_receipts`);
      for (const checkpoint of [
        { ...f.checkpoint,evidenceRef: f.checkpoint.evidenceRef+":different" },
        { ...f.checkpoint,evidenceSha256: "0".repeat(64) },
        { ...f.checkpoint,checkedAt: new Date(Date.parse(f.checkpoint.checkedAt)+1).toISOString() },
      ]) await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,{...options,checkpoint}))
        .rejects.toThrow(/prior rearm receipt/);
      const selected={...f.startSelection,reason:"A different recovery request cannot replace the original receipt"};
      const unsigned={kind:preview.manifest.kind,selection:selected,stateSignature:preview.manifest.stateSignature};
      await expect(recoverUnusedProgressiveStartExtension(db,selected,{...options,
        manifest:{...unsigned,signature:analysisContentHash(unsigned)}})).rejects.toThrow(/prior rearm receipt/);
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT * FROM progressive_unused_start_extension_receipts`)).toEqual(receipt);
      expect(f.verifier).toHaveBeenCalledTimes(1);
    },{unusedStart:true});
  });

  it("unused-start extension cannot refresh its grant after mutable recovery markers are lost",async () => {
    await withSameOwner(async (db,f) => {
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      const options={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier};
      const applied=await recoverUnusedProgressiveStartExtension(db,f.startSelection,options);
      if (applied.outcome !== "rearmed") throw new Error("Expected the original unused-start grant");
      const receipt=await db.execute(sql`SELECT * FROM progressive_unused_start_extension_receipts`);
      await db.execute(sql`UPDATE progressive_cfd_units SET error=NULL WHERE id=${id.unit}::uuid`);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).rejects.toThrow(/prior rearm receipt/);
      const prior=applied.receipt.prior;
      await db.execute(sql`UPDATE progressive_cfd_budget_extensions SET state=${prior.extension.state},
        claim_attempt_token=${prior.extension.claim_attempt_token}::uuid,claimed_at=${prior.extension.claimed_at}::timestamptz,
        consumed_at=${prior.extension.consumed_at}::timestamptz WHERE unit_id=${id.unit}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_units SET state=${prior.unit.state},error=${prior.unit.error},
        retry_after=${prior.unit.retry_after}::timestamptz WHERE id=${id.unit}::uuid`);
      await db.execute(sql`UPDATE progressive_work SET state=${prior.work.state},error=${prior.work.error},
        completed_at=${prior.work.completed_at}::timestamptz WHERE id=${id.work}::uuid`);
      const allocation=await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).rejects.toThrow(/prior rearm receipt/);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader})).rejects.toThrow(/prior rearm receipt/);
      // Even if a scheduler later settles another zero-work claim, its fourth
      // record cannot enter this exact three-attempt exception again.
      const laterToken=randomUUID(), laterJob=randomUUID();
      await insert("sim_jobs",{id:laterJob,engine_job_id:laterJob,parent_job_id:id.failedJob},db);
      await insert("progressive_cfd_attempts",{token:laterToken,unit_id:id.unit,sim_job_id:laterJob,
        outcome:"cancelled",active_seconds:0,started_at:"2026-01-08T00:00:00Z",finished_at:"2026-01-09T00:00:00Z"},db);
      await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',attempts=4 WHERE id=${id.unit}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='exhausted',claim_attempt_token=${laterToken}::uuid,
        claimed_at=clock_timestamp(),consumed_at=clock_timestamp() WHERE unit_id=${id.unit}::uuid`);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).rejects.toThrow(/three unleased precise/);
      await expect(recoverUnusedProgressiveStartExtension(db,{...f.startSelection,failedAttemptToken:laterToken,failedJobId:laterJob},
        {archiveReader:f.archiveReader})).rejects.toThrow(/three unleased precise/);
      expect(await db.execute(sql`SELECT * FROM progressive_unused_start_extension_receipts`)).toEqual(receipt);
      expect(await db.execute(sql`SELECT extension_seconds FROM progressive_cfd_budget_extensions`))
        .toEqual(allocation.map(row => ({extension_seconds:row.extension_seconds})));
      expect(f.verifier).toHaveBeenCalledTimes(1);
      expect(applied.receipt.prior.extension.claim_attempt_token).toBe(id.failed);
    },{unusedStart:true});
  });

  it("unused-start extension refuses corrupt persisted receipt metadata without a second application",async () => {
    await withSameOwner(async (db,f) => {
      const preview=await recoverUnusedProgressiveStartExtension(db,f.startSelection,{archiveReader:f.archiveReader});
      const options={apply:true,manifest:preview.manifest,checkpoint:f.checkpoint,archiveReader:f.archiveReader,verifyCheckpoint:f.verifier};
      const rollback=new Error("rollback candidate receipt before corruption fixture");
      const captured: { receipt?: Row } = {};
      await expect(db.transaction(async tx => {
        const applied=await recoverUnusedProgressiveStartExtension(tx as unknown as DB,f.startSelection,options);
        if (applied.outcome !== "rearmed") throw new Error("Expected an authentic candidate receipt");
        captured.receipt=clone(applied.receipt);
        throw rollback;
      })).rejects.toBe(rollback);
      const receipt=captured.receipt;
      if (!receipt) throw new Error("Missing candidate receipt for persisted-corruption fixture");
      // Insert corrupt fixture bytes under the genuine guards; never disable a
      // trigger or mutate/delete the previously sealed row to construct it.
      receipt.liveProofSha256="0".repeat(64);
      await db.execute(sql`INSERT INTO progressive_unused_start_extension_receipts
        (unit_id,failed_attempt_token,failed_job_id,receipt)
        VALUES (${id.unit}::uuid,${id.failed}::uuid,${id.failedJob}::uuid,${JSON.stringify(receipt)}::jsonb)`);
      const before=await startEvidenceSnapshot(db), allocation=await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`);
      await expect(recoverUnusedProgressiveStartExtension(db,f.startSelection,options)).rejects.toThrow(/prior rearm receipt/);
      expect(await startEvidenceSnapshot(db)).toEqual(before);
      expect(await db.execute(sql`SELECT * FROM progressive_cfd_budget_extensions`)).toEqual(allocation);
      expect(f.verifier).toHaveBeenCalledTimes(1);
    },{unusedStart:true});
  });

  async function snapshotIn(db: DB) {
    return Promise.all(["progressive_cfd_attempts", "sim_jobs", "progressive_cfd_evidence", "result_attempts",
      "result_classifications", "progressive_cfd_recovery_plans", "attempt_evidence_history_projections",
      "progressive_remote_dispatches", "progressive_remote_reports", "progressive_cfd_execution_stops",
      "progressive_cfd_execution_recipes", "progressive_remote_evidence_receipts", "solver_evidence_archives",
      "solver_evidence_artifacts", "solver_evidence_blobs", "sync_brokered_evidence_uploads"]
      .map(table => db.execute(sql`SELECT to_jsonb(e) AS row FROM ${sql.identifier(table)} e ORDER BY to_jsonb(e)::text`)));
  }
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
    activeFixtureDiagnostics?.setPhase("beforeEach: prepare exact stopped source");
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
    activeFixtureDiagnostics?.setPhase("test body");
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
    try {
      activeFixtureDiagnostics?.setPhase("test body: wait for holding transaction readiness");
      await Promise.race([ready, reservation]);
      activeFixtureDiagnostics?.setPhase("test body: apply recovery against reservation");
      const apply = recoverProgressivePreciseSource(client.db, selected,
        { apply: true, manifest, checkpoints: [inspected()] });
      release();
      await Promise.all([reservation, expect(apply).rejects.toThrow()]);
    } finally {
      activeFixtureDiagnostics?.setPhase("test body: settle holding transaction");
      release();
      await reservation.catch(() => {});
    }
    activeFixtureDiagnostics?.setPhase("test body");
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
