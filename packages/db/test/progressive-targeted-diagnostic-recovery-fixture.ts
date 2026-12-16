import { createHash, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { claimProgressiveCfdBatch, type ProgressiveCfdLease } from "../src/progressive-cfd";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import { progressiveMaterialDomainRecipe, progressiveUnsteadyRecipe } from "../src/progressive-cfd-numerical-recovery";
import { requeueProgressiveCompletionRetries } from "../src/progressive-completion-retry";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { progressiveReportedPointSources, type ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { issueProgressiveRemoteDiagnosticReceipts } from "../src/progressive-remote-diagnostic-receipts";
import * as reportProtocol from "../src/progressive-remote-report";
import { installProgressiveReportArchiveReader } from "../src/progressive-report-reader";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import { recoverTargetedDiagnosticRetries } from "../src/progressive-targeted-diagnostic-recovery";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { applyProgressiveRemoteProgress } from "../../../apps/sweeper/src/progressive-remote-progress";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION } from "../../../apps/sweeper/src/build-request";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";

type Failure = "hard_solver" | "material_domain" | "infrastructure" | "deterministic_mesh";
type Envelope = ProgressiveRemoteExecutionEnvelope;

async function rollback(db: DB, label: string, run: (connection: DB) => Promise<void>) {
  const sentinel = new Error(label);
  try {
    await db.transaction(async transaction => {
      await run(transaction as unknown as DB);
      throw sentinel;
    });
  } catch (error) {
    if (error === sentinel) return;
    throw error;
  }
  throw new Error(`Fixture did not roll back: ${label}`);
}

// Keep real PostgreSQL and nested transactions, while exposing the independent
// outer-operation preparation path to the product. This is the same boundary
// used by the registered current-evidence-reuse fixture.
function outerOperation(db: DB, beforeTransaction?: () => Promise<void>, statements?: string[]): DB {
  return new Proxy({} as DB, { get(_target, property) {
    if (property === "constructor") return Object;
    if (property === "execute") return (query: Parameters<DB["execute"]>[0]) => {
      if (statements) {
        const compiled = typeof query === "string" ? query : new PgDialect().sqlToQuery(query.getSQL()).sql;
        statements.push(compiled.toLowerCase());
      }
      return db.execute(query);
    };
    if (property === "transaction") return async (run: (transaction: DB) => Promise<unknown>) => {
      await beforeTransaction?.();
      return db.transaction(transaction => run(outerOperation(transaction as unknown as DB, undefined, statements)));
    };
    const value = Reflect.get(db, property, db);
    return typeof value === "function" ? value.bind(db) : value;
  } });
}

async function shadow(db: DB, table: string) {
  await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS SELECT * FROM public.${sql.identifier(table)}`);
}

function unitIds(envelope: Envelope) {
  return sql.join(envelope.scope.units.map(unit => sql`${unit.unitId}::uuid`), sql`,`);
}

async function plans(db: DB, envelope: Envelope) {
  return db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans
    WHERE unit_id IN (${unitIds(envelope)}) ORDER BY unit_id,ordinal`);
}

// A recovery operation may insert its plan and nothing else. Include prior
// attempts, all report versions, canonical selections and immutable setup rows.
async function protectedState(db: DB, envelope: Envelope) {
  const units = unitIds(envelope);
  const jobs = sql`SELECT sim_job_id FROM progressive_cfd_attempts WHERE unit_id IN (${units})`;
  const state: unknown[] = [];
  for (const table of ["sim_jobs", "result_attempts", "results", "progressive_remote_reports",
    "progressive_remote_report_sources", "progressive_remote_diagnostic_receipts",
    "progressive_remote_evidence_receipts", "progressive_remote_report_obligations",
    "progressive_cfd_execution_stops", "progressive_remote_dispatches", "solver_evidence_artifacts"]) {
    state.push(await db.execute(sql`SELECT to_jsonb(row) AS row FROM ${sql.identifier(table)} row
      WHERE ${sql.identifier(table === "sim_jobs" ? "id" : "sim_job_id")} IN (${jobs}) ORDER BY to_jsonb(row)::text`));
  }
  for (const table of ["progressive_cfd_units", "progressive_cfd_attempts", "progressive_cfd_runtime_progress",
    "progressive_cfd_evidence", "progressive_cfd_recovery_claims", "progressive_cfd_budget_extensions"]) {
    const selector = table === "progressive_cfd_units" ? sql`id IN (${units})`
      : table === "progressive_cfd_attempts" || table === "progressive_cfd_budget_extensions" ? sql`unit_id IN (${units})`
      : sql`attempt_token IN (SELECT token FROM progressive_cfd_attempts WHERE unit_id IN (${units}))`;
    state.push(await db.execute(sql`SELECT to_jsonb(row) AS row FROM ${sql.identifier(table)} row
      WHERE ${selector} ORDER BY to_jsonb(row)::text`));
  }
  state.push(await db.execute(sql`SELECT to_jsonb(work) AS work,to_jsonb(scope) AS scope,to_jsonb(target) AS target,
      to_jsonb(generation) AS generation,to_jsonb(campaign) AS campaign
    FROM progressive_work work JOIN progressive_generation_targets scope
      ON scope.generation_id=work.generation_id AND scope.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
    WHERE work.id IN (SELECT work_id FROM progressive_cfd_units WHERE id IN (${units})) ORDER BY work.id`));
  state.push(await db.execute(sql`SELECT to_jsonb(recipe) AS recipe,to_jsonb(revision) AS revision
    FROM progressive_cfd_execution_recipes recipe JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
    WHERE recipe.id IN (SELECT execution_recipe_id FROM progressive_cfd_attempts WHERE unit_id IN (${units})) ORDER BY recipe.id`));
  state.push(await db.execute(sql`SELECT to_jsonb(classification) AS classification FROM result_classifications classification
    WHERE result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id IN (${jobs}))
      OR result_id IN (SELECT id FROM results WHERE sim_job_id IN (${jobs})) ORDER BY classification.id`));
  state.push(await db.execute(sql`SELECT to_jsonb(model) AS model FROM progressive_polar_models model
    JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
    WHERE prediction.target_id=${envelope.scope.targetId} ORDER BY model.id`));
  state.push(await db.execute(sql`SELECT to_jsonb(conflict) AS conflict FROM sync_import_conflicts conflict
    WHERE incoming_payload->>'engineJobId' IN (SELECT sim_job_id::text FROM progressive_cfd_attempts WHERE unit_id IN (${units}))
    ORDER BY id`));
  return state;
}

async function assertNoDiagnosticPublication(db: DB, envelope: Envelope) {
  const jobs = sql`SELECT sim_job_id FROM progressive_cfd_attempts WHERE unit_id IN (${unitIds(envelope)})`;
  expect(await db.execute(sql`SELECT id FROM result_attempts WHERE sim_job_id IN (${jobs})`)).toEqual([]);
  expect(await db.execute(sql`SELECT evidence.* FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt
    ON attempt.token=evidence.attempt_token WHERE attempt.unit_id IN (${unitIds(envelope)})`)).toEqual([]);
  expect(await db.execute(sql`SELECT id FROM results WHERE sim_job_id IN (${jobs})
    AND (current_result_attempt_id IS NOT NULL OR status='done')`)).toEqual([]);
}

async function compose(db: DB, envelope: Envelope, leases: ProgressiveCfdLease[]) {
  const execution = await materializeProgressiveCfdExecution(db, leases[0]);
  const [pool] = await db.execute(sql`SELECT id,enabled FROM solver_execution_pools
    WHERE solver_implementation_id=${execution.revision.solverImplementationId} ORDER BY id LIMIT 1`);
  expect(pool).toBeTruthy();
  await db.execute(sql`UPDATE solver_execution_pools SET enabled=true WHERE id=${pool.id}::uuid`);
  try {
    return await composeProgressiveCfdJob(db, leases, {
      cpuSlots: 1, meshRecoveryVersion: 3, solverBudgetVersion: 2, localTimeStepVersion: 1,
      uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION, remoteSolverId: envelope.solverId,
    });
  } finally {
    await db.execute(sql`UPDATE solver_execution_pools SET enabled=${pool.enabled} WHERE id=${pool.id}::uuid`);
  }
}

async function bindNext(db: DB, previous: Envelope, leases: ProgressiveCfdLease[]) {
  const composed = await compose(db, previous, leases);
  const promiseId = randomUUID();
  await db.execute(sql`INSERT INTO sync_sweep_promises
    (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
    SELECT ${promiseId}::uuid,${previous.solverId}::uuid,airfoil_id,simulation_preset_revision_id,${leases.length},clock_timestamp()+interval '1 hour'
    FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
  for (const lease of leases) await db.execute(sql`INSERT INTO sync_sweep_promise_points
    (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
    SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,${lease.alpha}
    FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
  return (await bindProgressiveRemoteDispatch(db, {
    simJobId: composed.jobId,solverId: previous.solverId,promiseId,
  })).envelope;
}

async function deliver(db: DB, envelope: Envelope, reports: ProgressiveRemoteReport[]) {
  const token = "isolated-targeted-diagnostic-recovery";
  await db.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
  await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN ('polars','sweeps')`);
  await db.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
    WHERE id=${envelope.solverId}::uuid`);
  await withProgressiveSyncApi(db, async app => {
    for (const report of reports) {
      const response = await app.inject({ method: "POST",
        url: `/api/sync/v1/progressive-executions/${envelope.scope.executionId}/reports`,
        headers: { "x-xfoilfoam-solver-token": token },payload: { promiseId: envelope.promiseId,report } });
      expect(response.statusCode,response.body).toBe(200);
      expect(await applyProgressiveRemoteProgress(db,envelope.scope.executionId))
        .toMatchObject({ kind: "applied",sequence: report.sequence });
    }
  });
}

async function diagnosticParent(db: DB, envelope: Envelope, failure: Failure,
  options: { originalSweep?: boolean; omitLast?: boolean; unstructured?: boolean; omitTerminal?: boolean } = {}) {
  const { originalSweep = false } = options;
  const executionId = envelope.scope.executionId;
  const result = progressiveRemoteEvidenceResult(envelope);
  result.mesh_recovery_version = 3;
  const [revision] = await db.execute(sql`SELECT snapshot FROM simulation_preset_revisions
    WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
  const polar = result.polars[0];
  polar.reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
  const base = polar.attempts![0];
  const attempted = originalSweep ? envelope.scope.units.filter(unit => unit.alpha === 0)
    : options.omitLast ? envelope.scope.units.slice(0,-1) : envelope.scope.units;
  polar.points = [];
  polar.attempts = attempted.map(unit => ({ ...base,aoa_deg: unit.alpha,case_slug: `targeted-diagnostic-${unit.alpha}`,
    fidelity: "rans" as const,cl: null,cd: null,cm: null,converged: false,unsteady: false,
    error: options.unstructured ? "Isolated FOAM FATAL ERROR simpleFoam hard_solver text" : "Isolated signed diagnostic fixture",
    failure_disposition: options.unstructured ? undefined : failure,evidence_artifacts: [],solver_active_seconds: 7 }));
  if (originalSweep) polar.rans_precalc_promotion = { trigger_aoa_deg: 0,failure_disposition: "hard_solver",
    attempted_aoas: [0],intentionally_omitted_aoas: envelope.scope.units.filter(unit => unit.alpha !== 0).map(unit => unit.alpha) };
  const earlier: ProgressiveRemoteReport = {
    version: 1,solverId: envelope.solverId,promiseId: envelope.promiseId,executionId,
    assignmentSignature: envelope.contentSignature,sequence: 1,
    status: { job_id: executionId,state: "running",completed_cases: attempted.length,total_cases: envelope.scope.units.length,engine: result.engine,
      solver_budget_progress: { version: 1,job_id: executionId,observed_at: new Date().toISOString(),
        cases: attempted.map(unit => ({ chord: polar.chord,speed: polar.speed,aoa_deg: unit.alpha,
          solver_active_seconds: 7,limit_seconds: unit.activeBudgetSeconds,solver_running: false })) } },
    result,stopProof: null,
  };
  // The receipt anchors the earlier signed running report. The terminal report
  // repeats that exact point; an omitted or changed final point is ineligible.
  const final = structuredClone(earlier);
  final.sequence = 2;
  final.status.state = "completed";
  final.result!.state = "completed";
  if (options.omitTerminal) final.result!.polars[0].attempts = [];
  final.result!.polars[0].rans_precalc_promotion = null;
  final.stopProof = { version: 1,job_id: executionId,execution_stopped: true,producer_stopped: true,
    namespace_verified: true,remaining: [],observed_at: new Date().toISOString(),error: null,
    fence: "terminal_result",ownership_basis: "recorded_execution_namespace" };
  await deliver(db,envelope,[earlier,final]);
  // The repeated signed observation charges each physical attempt once. An
  // omitted angle has neither measured runtime nor a diagnostic point.
  const charged = await db.execute(sql`SELECT unit_id,active_seconds FROM progressive_cfd_attempts
    WHERE sim_job_id=${executionId}::uuid ORDER BY unit_id`);
  expect(charged).toEqual(envelope.scope.units.map(unit => ({ unit_id: unit.unitId,
    active_seconds: attempted.some(source => source.unitId === unit.unitId) ? 7 : 0 }))
    .sort((left,right) => left.unit_id.localeCompare(right.unit_id)));
  const runtime = await db.execute(sql`SELECT progress.attempt_token,progress.active_seconds,progress.limit_seconds,progress.solver_running
    FROM progressive_cfd_runtime_progress progress JOIN progressive_cfd_attempts attempt ON attempt.token=progress.attempt_token
    WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY progress.attempt_token`);
  expect(runtime).toEqual(attempted.map(unit => ({ attempt_token: unit.token,active_seconds: 7,
    limit_seconds: unit.activeBudgetSeconds,solver_running: false }))
    .sort((left,right) => left.attempt_token.localeCompare(right.attempt_token)));
  const receipts = await issueProgressiveRemoteDiagnosticReceipts(db,executionId);
  expect(receipts).toHaveLength(failure === "deterministic_mesh" || options.unstructured ? 0 : attempted.length);
  for (const receipt of receipts) expect(receipt).toMatchObject({
    version: failure === "material_domain" ? 1 : 2,sequence: 1,reportContentSignature: analysisContentHash(earlier),
    ...(failure === "material_domain" ? {} : { failureKind: failure }),
  });
  const settled = await settleProgressiveRemoteJob(db,executionId);
  if (failure === "deterministic_mesh" || options.unstructured) {
    // These sources cannot mint a metadata-only diagnostic receipt. Preserve
    // their unresolved retention rather than invent a receipt or physical row.
    expect(settled).toMatchObject({ kind: "waiting" });
  } else {
    expect(settled).toMatchObject({ kind: "settled" });
    expect(await db.execute(sql`SELECT id FROM sim_jobs WHERE id=${executionId}::uuid
      AND status IN ('done','failed','cancelled') AND "ingestedAt" IS NOT NULL
      AND ingest_lease_token IS NULL AND ingest_lease_expires_at IS NULL`)).toEqual([{ id: executionId }]);
  }
  return { envelope,earlier,final,receipts,settled: settled.kind === "settled" };
}

async function pending(db: DB, envelope: Envelope) {
  const [job] = await db.execute(sql`SELECT campaign_id FROM sim_jobs WHERE id=${envelope.scope.executionId}::uuid`);
  expect(await requeueProgressiveCompletionRetries(db, {
    campaignId: String(job.campaign_id),expectedCount: envelope.scope.units.length,
    unitIds: envelope.scope.units.map(unit => unit.unitId),
  })).toEqual({ requeued: envelope.scope.units.length });
}

async function claim(db: DB, envelope: Envelope, recoveryOnly = false) {
  const [unit] = await db.execute(sql`SELECT work_id FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`);
  return claimProgressiveCfdBatch(db, {
    owner: "targeted-diagnostic-acceptance",leaseSeconds: 120,maximumUnits: envelope.scope.units.length,
    preferredWorkId: String(unit.work_id),solverBudgetVersion: 2,localTimeStepVersion: 1,remoteSolverId: envelope.solverId,
    ...(recoveryOnly ? { allowedSolverFamilies: ["pimpleFoam","rhoPimpleFoam"] as const } : {}),
  });
}

async function cancelNeverStarted(db: DB, envelope: Envelope) {
  const report: ProgressiveRemoteReport = {
    version: 1,solverId: envelope.solverId,promiseId: envelope.promiseId,executionId: envelope.scope.executionId,
    assignmentSignature: envelope.contentSignature,sequence: 1,
    status: { job_id: envelope.scope.executionId,state: "cancelled",completed_cases: 0,total_cases: 0 },
    result: null,stopProof: { version: 1,job_id: envelope.scope.executionId,execution_stopped: true,producer_stopped: true,
      namespace_verified: true,remaining: [],observed_at: new Date().toISOString(),error: null,
      fence: "cancel_marker",ownership_basis: "never_started_cancellation_fence" },
  };
  await deliver(db,envelope,[report]);
  expect(await settleProgressiveRemoteJob(db,envelope.scope.executionId)).toMatchObject({ kind: "settled" });
  expect(await db.execute(sql`SELECT active_seconds,outcome FROM progressive_cfd_attempts
    WHERE sim_job_id=${envelope.scope.executionId}::uuid ORDER BY unit_id`))
    .toEqual(envelope.scope.units.map(() => ({ active_seconds: 0,outcome: "cancelled" })));
}

// A semantic refusal or an empty eligible set is valid for an ineligible scope.
// PostgreSQL/setup errors and assertion failures are never accepted as refusals.
async function expectNoAdmission(db: DB, envelope: Envelope) {
  const before = await protectedState(db,envelope);
  const existing = await plans(db,envelope);
  let result: Awaited<ReturnType<typeof recoverTargetedDiagnosticRetries>> | undefined;
  try {
    result = await recoverTargetedDiagnosticRetries(outerOperation(db), { simJobId: envelope.scope.executionId,mode: "dry-run" });
  } catch (error) {
    expect(error).toBeInstanceOf(Error);
    if ((error as { code?: unknown }).code || (error as Error).name === "AssertionError") throw error;
    expect((error as Error).message).toMatch(/diagnostic|recovery|source|scope|report|signature|ownership|history|receipt|budget|attempt|pending|stage|solver|execution|identity|conflict/i);
  }
  if (result) expect(result).toMatchObject({ eligible: 0,inserted: 0,scopeSignature: expect.any(String) });
  expect(await protectedState(db,envelope)).toEqual(before);
  expect(await plans(db,envelope)).toEqual(existing);
  if (result) {
    expect(await recoverTargetedDiagnosticRetries(outerOperation(db), {
      simJobId: envelope.scope.executionId,mode: "apply",expectedSignature: result.scopeSignature,
    })).toMatchObject({ eligible: 0,inserted: 0 });
    expect(await protectedState(db,envelope)).toEqual(before);
    expect(await plans(db,envelope)).toEqual(existing);
  }
}

export async function verifyTargetedDiagnosticRetries(
  db: DB,
  initial: Envelope,
  options: { failure: "hard_solver" | "material_domain"; physicalFailures?: 1 | 2; trailingNoStart?: boolean;
    secondNoStart?: boolean; expectIneligible?: boolean; guards?: boolean; omitLast?: boolean },
) {
  await rollback(db,"Restore targeted diagnostic retry journey",async connection => {
    expect(initial.scope.stage).toBe(2);
    const originalRecipes = await connection.execute(sql`SELECT id,recipe FROM progressive_cfd_units WHERE id IN (${unitIds(initial)}) ORDER BY id`);
    let parent = await diagnosticParent(connection,initial,options.failure,options);
    await pending(connection,parent.envelope);
    if (options.physicalFailures === 2) {
      const unchanged = await claim(connection,parent.envelope);
      expect(unchanged).toHaveLength(initial.scope.units.length);
      for (const lease of unchanged) expect(lease.recipe).toEqual(originalRecipes.find(unit => unit.id === lease.id)!.recipe);
      parent = await diagnosticParent(connection,await bindNext(connection,parent.envelope,unchanged),options.failure);
      await pending(connection,parent.envelope);
      // The exact earlier parent has been superseded by a later physical solve.
      await expectNoAdmission(connection,initial);
    }
    if (options.trailingNoStart) {
      const unstarted = await claim(connection,parent.envelope);
      expect(unstarted).toHaveLength(initial.scope.units.length);
      const cancelled = await bindNext(connection,parent.envelope,unstarted);
      await cancelNeverStarted(connection,cancelled);
      expect(await connection.execute(sql`SELECT state FROM progressive_cfd_units WHERE id IN (${unitIds(initial)})`))
        .toEqual(initial.scope.units.map(() => ({ state: "pending" })));
      if (!options.secondNoStart) await verifyNoStartGuards(connection,parent.envelope,cancelled);
      if (options.secondNoStart) {
        const second = await claim(connection,parent.envelope);
        expect(second).toHaveLength(initial.scope.units.length);
        await cancelNeverStarted(connection,await bindNext(connection,parent.envelope,second));
        expect(await connection.execute(sql`SELECT state FROM progressive_cfd_units WHERE id IN (${unitIds(initial)})`))
          .toEqual(initial.scope.units.map(() => ({ state: "gap" })));
        // Reproduce a historically requeued pending row without erasing its
        // exact two zero-work cancellations or granting any new allowance.
        await connection.execute(sql`UPDATE progressive_cfd_units SET state='pending' WHERE id IN (${unitIds(initial)})`);
      }
    }
    const envelope = parent.envelope;
    if (options.expectIneligible) {
      await expectNoAdmission(connection,envelope);
      if (options.secondNoStart) expect(await claim(connection,envelope)).toEqual([]);
      await assertNoDiagnosticPublication(connection,envelope);
      return;
    }
    const eligibleUnits = options.omitLast ? envelope.scope.units.slice(0,-1) : envelope.scope.units;
    const expectedEligible = eligibleUnits.length;
    const operation = { simJobId: envelope.scope.executionId,mode: "dry-run" as const };
    const before = await protectedState(connection,envelope);
    expect(await plans(connection,envelope)).toEqual([]);
    const preview = await recoverTargetedDiagnosticRetries(outerOperation(connection),operation);
    expect(preview).toMatchObject({ eligible: expectedEligible,inserted: 0,scopeSignature: expect.stringMatching(/^[a-f0-9]{64}$/) });
    expect(await recoverTargetedDiagnosticRetries(outerOperation(connection),operation)).toEqual(preview);
    expect(await protectedState(connection,envelope)).toEqual(before);
    expect(await plans(connection,envelope)).toEqual([]);
    for (const expectedSignature of [undefined,"0".repeat(64)]) {
      await expect(recoverTargetedDiagnosticRetries(outerOperation(connection), {
        ...operation,mode: "apply",...(expectedSignature === undefined ? {} : { expectedSignature }),
      })).rejects.toThrow();
      expect(await protectedState(connection,envelope)).toEqual(before);
      expect(await plans(connection,envelope)).toEqual([]);
    }
    if (options.guards) {
      await verifyGuards(connection,parent,preview.scopeSignature);
      await verifyArchivedPreparation(connection,parent);
    } else if (options.trailingNoStart) {
      await verifyArchivedPreparation(connection,parent);
    }
    const applied = await recoverTargetedDiagnosticRetries(outerOperation(connection), {
      ...operation,mode: "apply",expectedSignature: preview.scopeSignature,
    });
    expect(applied).toMatchObject({ eligible: expectedEligible,inserted: expectedEligible,scopeSignature: preview.scopeSignature });
    expect(await protectedState(connection,envelope)).toEqual(before);
    const created = await plans(connection,envelope);
    expect(created).toHaveLength(expectedEligible);
    expect(created.map(plan => plan.unit_id).sort()).toEqual(eligibleUnits.map(unit => unit.unitId).sort());
    const [stop] = await connection.execute(sql`SELECT proof,proof_signature FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${envelope.scope.executionId}::uuid`);
    expect(stop.proof_signature).toBe(analysisContentHash(stop.proof));
    for (const plan of created) {
      const original = originalRecipes.find(unit => unit.id === plan.unit_id)!;
      const source = envelope.scope.units.find(unit => unit.unitId === plan.unit_id)!;
      const point = progressiveReportedPointSources(parent.earlier.result!).find(point => point.point.aoa_deg === source.alpha)!;
      expect(plan).toMatchObject({ ordinal: 1,parent_job_id: envelope.scope.executionId,parent_attempt_token: source.token,
        scope: "targeted",reason: options.failure,diagnostic_attempt_id: null,
        diagnostic_point_content_signature: point.contentSignature,diagnostic_signature: expect.stringMatching(/^[a-f0-9]{64}$/) });
      const receipt = parent.receipts.find(receipt => receipt.pointContentSignature === point.contentSignature)!;
      const receiptSignature = analysisContentHash(receipt);
      const expectedSignature = analysisContentHash({
        attemptToken: source.token,executionId: envelope.scope.executionId,
        pointContentSignature: point.contentSignature,receiptSignature,failureKind: options.failure,recipe: original.recipe,
        reference: {
          kind: options.failure === "material_domain" ? "material_diagnostic" : "failure_diagnostic",
          failureKind: options.failure,executionId: envelope.scope.executionId,sequence: parent.earlier.sequence,
          reportContentSignature: analysisContentHash(parent.earlier),pointContentSignature: point.contentSignature,
          aoaDeg: source.alpha,engineCaseSlug: point.point.case_slug ?? null,
        },
        receipt,assignmentSignature: envelope.contentSignature,stopSignature: stop.proof_signature,
      });
      expect(plan.diagnostic_signature).toBe(expectedSignature);
      expect(plan.diagnostic_signature).not.toBe(receiptSignature);
      expect(plan.recipe).toEqual(options.failure === "material_domain"
        ? progressiveMaterialDomainRecipe(original.recipe as Record<string,unknown>,2)
        : { ...progressiveUnsteadyRecipe(original.recipe as Record<string,unknown>,"hard_solver"),uransFidelity: "precalc" });
    }
    const replayPreview = await recoverTargetedDiagnosticRetries(outerOperation(connection),operation);
    expect(replayPreview.inserted).toBe(0);
    expect(await recoverTargetedDiagnosticRetries(outerOperation(connection), {
      ...operation,mode: "apply",expectedSignature: replayPreview.scopeSignature,
    })).toMatchObject({ inserted: 0 });
    expect(await plans(connection,envelope)).toEqual(created);
    expect(await protectedState(connection,envelope)).toEqual(before);
    const leases = await claim(connection,envelope,true);
    expect(leases).toHaveLength(expectedEligible);
    expect(leases.map(lease => lease.id).sort()).toEqual(eligibleUnits.map(unit => unit.unitId).sort());
    for (const lease of leases) {
      const plan = created.find(plan => plan.unit_id === lease.id)!;
      expect(lease).toMatchObject({ recoveryPlanId: plan.id,recoveryParentJobId: envelope.scope.executionId,recipe: plan.recipe });
      const [unit] = await connection.execute(sql`SELECT active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id=${lease.id}::uuid`);
      expect(Number(unit.active_seconds)).toBe(7 * (options.physicalFailures ?? 1));
      expect(lease.remainingActiveSeconds).toBe(Number(unit.active_budget_seconds)-Number(unit.active_seconds));
      expect(lease.physical).toEqual(leases[0].physical);
    }
    const composed = await compose(connection,envelope,leases);
    expect(composed.request.solver).toMatchObject({
      flow_solver_family: initial.request.solver!.flow_solver_family === "simpleFoam" ? "pimpleFoam" : "rhoPimpleFoam",
      force_transient: true,
      urans_fidelity: "precalc",
    });
    expect(composed.request.speeds).toEqual(initial.request.speeds);
    expect(composed.request.chord_lengths).toEqual(initial.request.chord_lengths);
    expect(composed.request.fluid).toEqual(initial.request.fluid);
    expect(composed.request.flow_state).toEqual(initial.request.flow_state);
    expect(composed.request.roughness).toEqual(initial.request.roughness);
    expect(composed.request.aoa?.angles).toEqual(leases.map(unit => unit.alpha).sort((a,b) => a-b));
    expect(composed.request.resources?.case_solver_budget_seconds).toBe(leases[0].remainingActiveSeconds);
    if (options.omitLast) expect(await connection.execute(sql`SELECT state,active_seconds,lease_owner,lease_token,lease_until
      FROM progressive_cfd_units WHERE id=${envelope.scope.units.at(-1)!.unitId}::uuid`))
      .toEqual([{ state: "pending",active_seconds: 0,lease_owner: null,lease_token: null,lease_until: null }]);
    expect(await connection.execute(sql`SELECT id,recipe FROM progressive_cfd_units WHERE id IN (${unitIds(initial)}) ORDER BY id`)).toEqual(originalRecipes);
    expect(await plans(connection,envelope)).toEqual(created);
    await assertNoDiagnosticPublication(connection,envelope);
    // The preview predates the new live owner. It must not be usable again.
    const claimed = await protectedState(connection,envelope);
    await expect(recoverTargetedDiagnosticRetries(outerOperation(connection), {
      ...operation,mode: "apply",expectedSignature: preview.scopeSignature,
    })).rejects.toThrow();
    expect(await protectedState(connection,envelope)).toEqual(claimed);
  });
}

async function verifyGuards(db: DB, parent: Awaited<ReturnType<typeof diagnosticParent>>, signature: string) {
  const envelope = parent.envelope;
  const executionId = envelope.scope.executionId;
  const unitId = envelope.scope.units[0].unitId;
  const immutable = await protectedState(db,envelope);
  // The real table must reject scope changes. Use a savepoint so that expected
  // PostgreSQL rejection cannot abort the surrounding acceptance journey.
  await expect(db.transaction(async transaction => {
    await transaction.execute(sql`UPDATE public.progressive_cfd_units SET purpose='precise' WHERE id IN (${unitIds(envelope)})`);
  })).rejects.toThrow("CFD unit scope and numerical recipe are immutable");
  expect(await protectedState(db,envelope)).toEqual(immutable);
  const probes: Array<[string,(db: DB) => Promise<unknown>]> = [
    ["unit no longer pending",db => db.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id IN (${unitIds(envelope)})`)],
    ["work no longer pending",db => db.execute(sql`UPDATE progressive_work SET state='gap'
      WHERE id=(SELECT work_id FROM progressive_cfd_units WHERE id=${unitId}::uuid)`)],
    ["live lease owner",db => db.execute(sql`UPDATE progressive_cfd_units SET lease_owner='new-owner' WHERE id IN (${unitIds(envelope)})`)],
    ["deferred retry",db => db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id IN (${unitIds(envelope)})`)],
    ["remaining allocation exhausted",db => db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id IN (${unitIds(envelope)})`)],
    ["diagnostic time exceeds charged attempt",db => db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=6 WHERE sim_job_id=${executionId}::uuid`)],
    ["hard attempt ceiling",db => db.execute(sql`UPDATE progressive_cfd_units SET attempts=4 WHERE id IN (${unitIds(envelope)})`)],
    ["unknown missing attempt history",db => db.execute(sql`UPDATE progressive_cfd_units SET attempts=attempts+1 WHERE id IN (${unitIds(envelope)})`)],
    ["precise work",async db => {
      // The generation already owns a stage-3 row. Isolate this deliberately
      // inconsistent read model so the refusal reaches the stage guard.
      await shadow(db,"progressive_work");
      await db.execute(sql`UPDATE progressive_work SET stage=3 WHERE id=(SELECT work_id FROM progressive_cfd_units WHERE id=${unitId}::uuid)`);
    }],
    ["precise unit purpose",async db => {
      // Exercise the application refusal on an isolated read model while the
      // production scope and recipe immutability trigger remains enforced.
      await shadow(db,"progressive_cfd_units");
      await db.execute(sql`UPDATE progressive_cfd_units SET purpose='precise' WHERE id IN (${unitIds(envelope)})`);
    }],
    ["parent not settled",db => db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${executionId}::uuid`)],
    ["new ingestion owner",db => db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
      ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${executionId}::uuid`)],
    ["foreign engine identity",db => db.execute(sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${executionId}::uuid`)],
    ["retired generation",db => db.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${envelope.scope.generationId}::uuid`)],
    ["replaced campaign plan",db => db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=NULL
      WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid)`)],
    ["obsolete epoch",db => db.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`)],
    ["revoked solver",db => db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`)],
    ["no stop proof",db => db.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`)],
    ["pending report",async db => {
      await shadow(db,"progressive_remote_report_obligations");
      await db.execute(sql`INSERT INTO progressive_remote_report_obligations(sim_job_id) VALUES(${executionId}::uuid)`);
    }],
    ["unresolved import conflict",db => db.execute(sql`INSERT INTO sync_import_conflicts(data_type,natural_key,incoming_payload)
      VALUES('polars',${`targeted-diagnostic-${executionId}`},${JSON.stringify({ engineJobId: executionId })}::jsonb)`)],
    ["missing diagnostic receipt",async db => {
      await shadow(db,"progressive_remote_diagnostic_receipts");
      await db.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${executionId}::uuid`);
    }],
    ["invalid report bytes",async db => {
      await shadow(db,"progressive_remote_reports");
      await db.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,message}','"changed bytes"'::jsonb)
        WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
    }],
    ["foreign receipt identity",async db => {
      await shadow(db,"progressive_remote_diagnostic_receipts");
      await db.execute(sql`UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{executionId}',to_jsonb(${randomUUID()}::text))
        WHERE sim_job_id=${executionId}::uuid`);
    }],
    ["conflicting failure kind",async db => {
      await shadow(db,"progressive_remote_diagnostic_receipts");
      await db.execute(sql`UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{failureKind}','"infrastructure"'::jsonb)
        WHERE sim_job_id=${executionId}::uuid`);
    }],
  ];
  for (const [label,mutate] of probes) await rollback(db,`Restore targeted refusal: ${label}`,async scoped => {
    await mutate(scoped);
    await expectNoAdmission(scoped,envelope);
    const before = await protectedState(scoped,envelope);
    await expect(recoverTargetedDiagnosticRetries(outerOperation(scoped), {
      simJobId: executionId,mode: "apply",expectedSignature: signature,
    }),label).rejects.toThrow();
    expect(await protectedState(scoped,envelope),label).toEqual(before);
    expect(await plans(scoped,envelope),label).toEqual([]);
  });
  for (const signatureKind of ["foreign","receipt-only"] as const)
    await rollback(db,`Restore incompatible prior targeted plans: ${signatureKind}`,async scoped => {
      for (const unit of envelope.scope.units) {
        const point = progressiveReportedPointSources(parent.earlier.result!).find(source => source.point.aoa_deg === unit.alpha)!;
        const [original] = await scoped.execute(sql`SELECT recipe FROM progressive_cfd_units WHERE id=${unit.unitId}::uuid`);
        const recipe = { ...progressiveUnsteadyRecipe(original.recipe as Record<string,unknown>,"hard_solver"),uransFidelity: "precalc" };
        const receipt = parent.receipts.find(receipt => receipt.pointContentSignature === point.contentSignature)!;
        const diagnosticSignature = signatureKind === "receipt-only" ? analysisContentHash(receipt) : "f".repeat(64);
        await scoped.execute(sql`INSERT INTO progressive_cfd_recovery_plans
          (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_point_content_signature,diagnostic_signature,scope,reason,recipe)
          VALUES(${unit.unitId}::uuid,1,${unit.token}::uuid,${executionId}::uuid,${point.contentSignature},${diagnosticSignature},
            'targeted','hard_solver',${JSON.stringify(recipe)}::jsonb)`);
      }
      const existing = await plans(scoped,envelope);
      await expectNoAdmission(scoped,envelope);
      expect(await plans(scoped,envelope)).toEqual(existing);
    });
  for (const accepted of [false,true]) await rollback(db,`Restore ${accepted ? "accepted" : "rejected"} raw history`,async scoped => {
    // Deliberately conflicting isolated read models. A diagnostic receipt
    // cannot acquire physical-attempt authority, accepted or rejected.
    await shadow(scoped,"result_attempts");
    await shadow(scoped,"progressive_cfd_evidence");
    await shadow(scoped,"result_classifications");
    for (const unit of envelope.scope.units) {
      const rawId = randomUUID();
      await scoped.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,aoa_deg,status,valid_for_polar,converged)
        VALUES(${rawId}::uuid,${executionId}::uuid,${executionId},${unit.alpha},${accepted ? "done" : "failed"},${accepted},${accepted})`);
      await scoped.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
        VALUES(${unit.token}::uuid,${rawId}::uuid,${"d".repeat(64)},7)`);
      await scoped.execute(sql`INSERT INTO result_classifications(id,result_attempt_id,state)
        VALUES(${randomUUID()}::uuid,${rawId}::uuid,${accepted ? "accepted" : "rejected"})`);
    }
    await expectNoAdmission(scoped,envelope);
  });
  for (const context of ["result.engine","status.engine","mesh_recovery_version"] as const)
    await rollback(db,`Restore changed diagnostic replay context: ${context}`,async scoped => {
      for (const table of ["progressive_remote_reports","progressive_remote_report_inventories","progressive_remote_progress_receipts"])
        await shadow(scoped,table);
      const changed = structuredClone(parent.final);
      if (context === "result.engine") changed.result!.engine = { ...changed.result!.engine!,build_id: "changed-final-engine" };
      else if (context === "status.engine") changed.status.engine = { ...changed.status.engine!,build_id: "changed-status-engine" };
      else changed.result!.mesh_recovery_version = 4;
      expect(progressiveReportedPointSources(changed.result!).map(source => source.contentSignature))
        .toEqual(progressiveReportedPointSources(parent.final.result!).map(source => source.contentSignature));
      const digest = analysisContentHash(changed);
      expect(reportProtocol.validateProgressiveRemoteReport(changed,envelope).contentSignature).toBe(digest);
      // These replacement bytes have a valid new report signature. The point
      // engine override masks result.engine, so point hashes alone cannot
      // detect this forbidden replay-context change.
      await scoped.execute(sql`UPDATE progressive_remote_reports SET report=${JSON.stringify(changed)}::jsonb,
        content_signature=${digest},result_payload_hash=NULL WHERE sim_job_id=${executionId}::uuid AND sequence=${changed.sequence}`);
      await scoped.execute(sql`UPDATE progressive_remote_report_inventories SET report_content_signature=${digest}
        WHERE sim_job_id=${executionId}::uuid AND sequence=${changed.sequence}`);
      await scoped.execute(sql`UPDATE progressive_remote_progress_receipts SET content_signature=${digest}
        WHERE sim_job_id=${executionId}::uuid AND sequence=${changed.sequence}`);
      await expectNoAdmission(scoped,envelope);
    });
  // Change a grouped sibling after preparation and before the fresh transaction.
  // Every real SQL statement still executes; the operation must not insert the
  // otherwise eligible prefix or silently recompute a new grant.
  for (const change of ["grouped unit","source bytes","ownership"] as const)
    await rollback(db,`Restore change after preparation: ${change}`,async scoped => {
      if (change === "source bytes") await shadow(scoped,"progressive_remote_reports");
      const preview = await recoverTargetedDiagnosticRetries(outerOperation(scoped),{ simJobId: executionId,mode: "dry-run" });
      let transactions = 0;
      let changed = false;
      const operation = outerOperation(scoped,async () => {
        // The first transaction only inventories the immutable sources.
        // The second is the sole fresh admission/CAS after full preparation.
        transactions += 1;
        if (transactions !== 2) return;
        changed = true;
        if (change === "source bytes") await scoped.execute(sql`UPDATE progressive_remote_reports
          SET report=jsonb_set(report,'{status,message}','"changed after preparation"'::jsonb)
          WHERE sim_job_id=${executionId}::uuid AND sequence=1`);
        else if (change === "ownership") await scoped.execute(sql`UPDATE progressive_cfd_units SET lease_owner='late-owner'
          WHERE id=${envelope.scope.units.at(-1)!.unitId}::uuid`);
        else await scoped.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1
          WHERE id=${envelope.scope.units.at(-1)!.unitId}::uuid`);
      });
      await expect(recoverTargetedDiagnosticRetries(operation, {
        simJobId: executionId,mode: "apply",expectedSignature: preview.scopeSignature,
      })).rejects.toThrow();
      expect(changed).toBe(true);
      expect(transactions).toBe(2);
      expect(await plans(scoped,envelope)).toEqual([]);
    });
}

async function verifyArchivedPreparation(db: DB,parent: Awaited<ReturnType<typeof diagnosticParent>>) {
  const envelope = parent.envelope;
  for (const variant of ["retained","missing","invalid bytes"] as const)
    await rollback(db,`Restore archived diagnostic preparation: ${variant}`,async scoped => {
      await shadow(scoped,"progressive_remote_reports");
      const reports = await scoped.execute(sql`SELECT sim_job_id,sequence FROM progressive_remote_reports
        WHERE sim_job_id IN (SELECT sim_job_id FROM progressive_cfd_attempts WHERE unit_id IN (${unitIds(envelope)}))
        ORDER BY sim_job_id,sequence`);
      const texts = new Map<string,string>();
      for (const report of reports) {
        const executionId = String(report.sim_job_id);
        const sequence = Number(report.sequence);
        const archived = await archiveReportFixture(scoped,"remote",executionId,sequence);
        texts.set(`${executionId}:${sequence}`,archived.text);
      }
      const statements: string[] = [];
      const admissionHeld = () => statements.some(statement =>
        statement.includes("advisory") && statement.includes("progressive-cfd-admission"));
      const read = vi.fn(async (identity: { executionId: string; sequence: number }) => {
        expect(admissionHeld(),"archive transfer must precede the fresh admission lock").toBe(false);
        expect(reports.some(report => report.sim_job_id === identity.executionId)).toBe(true);
        if (variant === "missing") throw new Error("Archived diagnostic report is unavailable");
        const text = texts.get(`${identity.executionId}:${identity.sequence}`);
        if (!text) throw new Error("Unexpected archived diagnostic source");
        return variant === "invalid bytes" ? text + " " : text;
      });
      const validateOriginal = reportProtocol.validateProgressiveRemoteReport;
      const validate = vi.spyOn(reportProtocol,"validateProgressiveRemoteReport").mockImplementation((...args) => {
        expect(admissionHeld(),"full report validation must precede admission").toBe(false);
        return validateOriginal(...args);
      });
      const pointsOriginal = reportProtocol.progressiveReportedPointSources;
      const points = vi.spyOn(reportProtocol,"progressiveReportedPointSources").mockImplementation((...args) => {
        expect(admissionHeld(),"report-wide point hashing must precede admission").toBe(false);
        return pointsOriginal(...args);
      });
      installProgressiveReportArchiveReader({ read });
      try {
        const operation = { simJobId: envelope.scope.executionId,mode: "dry-run" as const };
        if (variant === "retained") {
          const protectedBefore = await protectedState(scoped,envelope);
          const preview = await recoverTargetedDiagnosticRetries(outerOperation(scoped,undefined,statements),operation);
          expect(preview).toMatchObject({ eligible: envelope.scope.units.length,inserted: 0 });
          expect(await plans(scoped,envelope)).toEqual([]);
          expect(await protectedState(scoped,envelope)).toEqual(protectedBefore);
          statements.length = 0;
          expect(await recoverTargetedDiagnosticRetries(outerOperation(scoped,undefined,statements), {
            ...operation,mode: "apply",expectedSignature: preview.scopeSignature,
          })).toMatchObject({ eligible: envelope.scope.units.length,inserted: envelope.scope.units.length });
          expect(admissionHeld()).toBe(true);
          expect(await protectedState(scoped,envelope)).toEqual(protectedBefore);
          expect(validate).toHaveBeenCalled();
        } else {
          const before = await protectedState(scoped,envelope);
          await expect(recoverTargetedDiagnosticRetries(outerOperation(scoped,undefined,statements),operation)).rejects.toThrow();
          expect(await protectedState(scoped,envelope)).toEqual(before);
          expect(await plans(scoped,envelope)).toEqual([]);
        }
        expect(read).toHaveBeenCalled();
      } finally {
        points.mockRestore();
        validate.mockRestore();
        installProgressiveReportArchiveReader(null);
      }
    });
}

async function verifyNoStartGuards(db: DB,parent: Envelope,cancelled: Envelope) {
  const executionId = cancelled.scope.executionId;
  for (const change of ["measured work","missing report","unproven fence","evidence-bearing cancellation"] as const)
    await rollback(db,`Restore invalid trailing no-start: ${change}`,async scoped => {
      if (change === "measured work") {
        await scoped.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE sim_job_id=${executionId}::uuid`);
        await scoped.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1 WHERE id IN (${unitIds(parent)})`);
      } else if (change === "missing report") {
        await shadow(scoped,"progressive_remote_reports");
        await scoped.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${executionId}::uuid`);
      } else if (change === "unproven fence") {
        await shadow(scoped,"progressive_cfd_execution_stops");
        await scoped.execute(sql`UPDATE progressive_cfd_execution_stops SET proof=proof-'ownership_basis'
          WHERE sim_job_id=${executionId}::uuid`);
        const [stop] = await scoped.execute(sql`SELECT proof FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`);
        await scoped.execute(sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${analysisContentHash(stop.proof)}
          WHERE sim_job_id=${executionId}::uuid`);
      } else {
        await shadow(scoped,"result_attempts");
        for (const unit of cancelled.scope.units) await scoped.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,aoa_deg,status,valid_for_polar)
          VALUES(${randomUUID()}::uuid,${executionId}::uuid,${executionId},${unit.alpha},'failed',false)`);
      }
      await expectNoAdmission(scoped,parent);
    });
}

export async function verifyTargetedDiagnosticRefusal(
  db: DB,envelope: Envelope,options: { failure: Failure; originalSweep?: boolean; unstructured?: boolean; omitTerminal?: boolean },
) {
  await rollback(db,"Restore ineligible diagnostic retry journey",async connection => {
    const parent = await diagnosticParent(connection,envelope,options.failure,options);
    if (!options.originalSweep && parent.settled) {
      // Infrastructure already has its ordinary pending retry; mesh failures
      // remain gaps. Neither is an authenticated physical RANS diagnosis.
      const [state] = await connection.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`);
      if (state.state === "gap") await pending(connection,envelope);
    }
    const existing = await plans(connection,envelope);
    if (options.originalSweep) {
      expect(existing).toHaveLength(envelope.scope.units.length);
      expect(existing.every(plan => plan.scope === "original_sweep")).toBe(true);
    }
    await expectNoAdmission(connection,envelope);
    expect(await plans(connection,envelope)).toEqual(existing);
    await assertNoDiagnosticPublication(connection,envelope);
  });
}
